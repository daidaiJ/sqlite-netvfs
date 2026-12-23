#!/usr/bin/env python3
"""Offline copy of an OpenClaw SQLite data directory to a new PVC/location.

Usage:
  openclaw_migrate.py --src /old/.openclaw --dst /new/.openclaw [options]

For every *.db found under --src:
  1. open the source offline (Gateway/CLI writers must be stopped),
  2. checkpoint WAL (TRUNCATE) and run quick_check/integrity_check,
  3. copy with the SQLite online backup API into a temp file on the target fs,
  4. force a clean single-file journal mode (default: DELETE),
  5. fsync the file, atomic rename, fsync the target directory,
  6. verify integrity and table row counts against the source.

A manifest.json with sha256 hashes and verification data is written under --dst.
"""
from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import os
import sqlite3
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from openclaw_common import classify, detect_fs, recommendation  # noqa: E402

TOOL_VERSION = "1.0"


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def quote_ident(name):
    return '"' + name.replace('"', '""') + '"'


def table_counts(conn):
    tables = [r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
    ).fetchall()]
    out = {}
    for t in tables:
        try:
            out[t] = conn.execute(f"SELECT count(*) FROM {quote_ident(t)}").fetchone()[0]
        except sqlite3.Error as exc:
            out[t] = f"error:{exc}"
    return out


def inspect_source(path, full_integrity):
    conn = sqlite3.connect(path, timeout=60)
    info = {}
    try:
        jm = conn.execute("PRAGMA journal_mode").fetchone()[0]
        info["source_journal_mode"] = jm
        if jm == "wal":
            conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
        pragma = "integrity_check" if full_integrity else "quick_check"
        res = [r[0] for r in conn.execute(f"PRAGMA {pragma}").fetchall()]
        if res != ["ok"]:
            raise RuntimeError(f"source {pragma} failed: {res}")
        info["source_check"] = pragma
        info["page_size"] = conn.execute("PRAGMA page_size").fetchone()[0]
        info["page_count"] = conn.execute("PRAGMA page_count").fetchone()[0]
        info["user_version"] = conn.execute("PRAGMA user_version").fetchone()[0]
        info["tables"] = table_counts(conn)
    finally:
        conn.close()
    return info


def migrate_one(src, dst, args):
    os.makedirs(os.path.dirname(dst), exist_ok=True)
    if os.path.exists(dst) and not args.overwrite:
        raise RuntimeError(f"destination exists (use --overwrite): {dst}")
    info = inspect_source(src, args.full_integrity)
    tmp = dst + f".tmp-{os.getpid()}"
    if os.path.exists(tmp):
        os.unlink(tmp)
    src_conn = sqlite3.connect(src, timeout=60)
    dst_conn = sqlite3.connect(tmp, timeout=60)
    try:
        src_conn.backup(dst_conn)
    finally:
        dst_conn.close()
        src_conn.close()

    conn = sqlite3.connect(tmp, timeout=60)
    try:
        if args.target_journal != "keep":
            actual = conn.execute(f"PRAGMA journal_mode={args.target_journal.upper()}").fetchone()[0]
            if actual.lower() != args.target_journal.lower():
                raise RuntimeError(f"could not set target journal_mode={args.target_journal}, got {actual}")
        conn.execute("PRAGMA synchronous=FULL")
        pragma = "integrity_check" if args.full_integrity else "quick_check"
        res = [r[0] for r in conn.execute(f"PRAGMA {pragma}").fetchall()]
        if res != ["ok"]:
            raise RuntimeError(f"target {pragma} failed: {res}")
        dst_tables = table_counts(conn)
        dst_info = {
            "target_journal_mode": conn.execute("PRAGMA journal_mode").fetchone()[0],
            "page_size": conn.execute("PRAGMA page_size").fetchone()[0],
            "page_count": conn.execute("PRAGMA page_count").fetchone()[0],
        }
    finally:
        conn.close()

    if dst_tables != info["tables"]:
        raise RuntimeError(f"row count mismatch: source={info['tables']} target={dst_tables}")

    fd = os.open(tmp, os.O_RDWR | getattr(os, "O_BINARY", 0)) if os.name == "nt" else os.open(tmp, os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp, dst)
    if os.name == "posix":
        dfd = os.open(os.path.dirname(dst) or ".", os.O_RDONLY)
        try:
            os.fsync(dfd)
        finally:
            os.close(dfd)

    # Best-effort cleanup of sidecars at the target (single-file snapshot).
    for suffix in ("-wal", "-shm", "-journal"):
        side = dst + suffix
        if os.path.exists(side) and os.path.getsize(side) == 0:
            os.unlink(side)

    record = {
        "src": src,
        "dst": dst,
        "size_bytes": os.path.getsize(dst),
        "sha256": sha256_file(dst),
        "row_counts": dst_tables,
        **{k: info[k] for k in ("source_journal_mode", "source_check", "page_size", "page_count")},
        **dst_info,
    }
    return record


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--src", required=True, help="existing OpenClaw data directory (offline)")
    ap.add_argument("--dst", required=True, help="target directory on the new PVC/disk")
    ap.add_argument("--target-journal", default="delete",
                    choices=["keep", "delete", "persist", "truncate", "wal"],
                    help="journal_mode of the published single-file snapshot (default: delete)")
    ap.add_argument("--full-integrity", action="store_true",
                    help="use integrity_check instead of quick_check")
    ap.add_argument("--overwrite", action="store_true", help="replace existing target .db files")
    ap.add_argument("--dry-run", action="store_true", help="list planned copies only")
    args = ap.parse_args()

    src_root = os.path.abspath(args.src)
    dst_root = os.path.abspath(args.dst)
    if not os.path.isdir(src_root):
        print(f"source directory not found: {src_root}", file=sys.stderr)
        return 2

    fstype = detect_fs(dst_root if os.path.exists(dst_root) else (os.path.dirname(dst_root) or "."))
    rec = recommendation(fstype)
    kind = classify(fstype)

    src_dbs = []
    for root, _dirs, files in os.walk(src_root):
        for name in sorted(files):
            if name.endswith(".db"):
                full = os.path.join(root, name)
                rel = os.path.relpath(full, src_root)
                src_dbs.append((full, rel))
    src_dbs.sort(key=lambda x: x[1])

    if not src_dbs:
        print(f"no .db files found under {src_root}", file=sys.stderr)
        return 2

    print(f"target filesystem: {fstype} (kind={kind}, recommended_journal_mode={rec['recommended_journal_mode']})")
    print(rec["advice"])
    print(f"databases to migrate: {len(src_dbs)}")
    for full, rel in src_dbs:
        print(f"  {rel} ({os.path.getsize(full)} bytes)")
    if args.dry_run:
        return 0

    os.makedirs(dst_root, exist_ok=True)
    manifest = {
        "tool": "openclaw_migrate.py",
        "tool_version": TOOL_VERSION,
        "created_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "src": src_root,
        "dst": dst_root,
        "target_fstype": fstype,
        "target_storage_kind": kind,
        "recommendation": rec,
        "files": [],
    }
    failed = False
    for full, rel in src_dbs:
        dst = os.path.join(dst_root, rel)
        t0 = time.perf_counter()
        try:
            rec_file = migrate_one(full, dst, args)
            rec_file["src_rel"] = rel
            manifest["files"].append(rec_file)
            print(f"OK {rel}: {rec_file['size_bytes']}B "
                  f"sha256={rec_file['sha256'][:16]}.. {rec_file['target_journal_mode']} "
                  f"({(time.perf_counter()-t0)*1000:.0f} ms)")
        except Exception as exc:  # noqa: BLE001
            failed = True
            print(f"FAIL {rel}: {exc}", file=sys.stderr)

    manifest["ok"] = not failed
    mpath = os.path.join(dst_root, "openclaw-migration-manifest.json")
    with open(mpath, "w", encoding="utf-8") as fh:
        json.dump(manifest, fh, indent=2)
    print(f"manifest: {mpath}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
