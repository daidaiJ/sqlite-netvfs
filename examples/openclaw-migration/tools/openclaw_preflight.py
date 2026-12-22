#!/usr/bin/env python3
"""Offline preflight for OpenClaw's SQLite databases on a PVC/filesystem.

Usage:
  openclaw_preflight.py /data/openclaw [--full] [--json]

Checks every *.db under the given paths (or the files given directly):
  * target filesystem type and whether SQLite over it needs WAL/DELETE/PERSIST
  * journal_mode, page_size, page_count, sidecar (-wal/-shm) presence
  * quick_check (or full integrity_check with --full)
Exit code 1 if any database fails integrity checks or SSHFS is detected.
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from openclaw_common import classify, detect_fs, recommendation  # noqa: E402


def find_dbs(paths):
    out = []
    for p in paths:
        if os.path.isdir(p):
            for root, _dirs, files in os.walk(p):
                for name in sorted(files):
                    if name.endswith(".db"):
                        out.append(os.path.join(root, name))
        elif os.path.isfile(p):
            out.append(p)
        else:
            raise FileNotFoundError(p)
    return sorted(set(out))


def inspect_db(path, full):
    info = {
        "path": path,
        "size_bytes": os.path.getsize(path) if os.path.exists(path) else None,
        "wal_bytes": os.path.getsize(path + "-wal") if os.path.exists(path + "-wal") else 0,
        "shm_bytes": os.path.getsize(path + "-shm") if os.path.exists(path + "-shm") else 0,
        "journal_bytes": os.path.getsize(path + "-journal") if os.path.exists(path + "-journal") else 0,
        "exists": os.path.exists(path),
    }
    fstype = detect_fs(path) if info["exists"] else None
    if fstype:
        info["fstype"] = fstype
        info["storage_kind"] = classify(fstype)
        info["recommendation"] = recommendation(fstype)
    if not info["exists"]:
        info["error"] = "file does not exist"
        return info
    conn = None
    try:
        conn = sqlite3.connect(path, timeout=30)
        info["journal_mode"] = conn.execute("PRAGMA journal_mode").fetchone()[0]
        info["page_size"] = conn.execute("PRAGMA page_size").fetchone()[0]
        info["page_count"] = conn.execute("PRAGMA page_count").fetchone()[0]
        info["freelist_count"] = conn.execute("PRAGMA freelist_count").fetchone()[0]
        info["user_version"] = conn.execute("PRAGMA user_version").fetchone()[0]
        pragma = "integrity_check" if full else "quick_check"
        rows = [r[0] for r in conn.execute(f"PRAGMA {pragma}").fetchall()]
        info["check"] = pragma
        info["check_result"] = rows if len(rows) <= 10 else rows[:10] + ["..."]
        info["check_ok"] = rows == ["ok"]
    except Exception as exc:  # noqa: BLE001
        info["error"] = repr(exc)
        info["check_ok"] = False
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass
    return info


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("paths", nargs="+", help="OpenClaw data directory or .db files")
    ap.add_argument("--full", action="store_true", help="run full integrity_check")
    ap.add_argument("--json", action="store_true", help="emit JSON only")
    args = ap.parse_args()

    dbs = find_dbs(args.paths)
    fs_cache = {}
    results = []
    for db in dbs:
        info = inspect_db(db, args.full)
        fs = info.get("fstype")
        if fs and fs not in fs_cache:
            fs_cache[fs] = recommendation(fs)
        results.append(info)

    ok = bool(results)
    for info in results:
        rec = info.get("recommendation")
        if not info.get("check_ok", False) or (rec and rec["kind"] == "unsupported"):
            ok = False

    if args.json:
        print(json.dumps({"ok": ok, "databases": results,
                          "filesystems": fs_cache}, indent=2))
    else:
        print(f"databases found: {len(results)}")
        for fs, rec in fs_cache.items():
            print(f"filesystem {fs}: kind={rec['kind']} recommended_journal_mode={rec['recommended_journal_mode']}")
            print(f"  advice: {rec['advice']}")
        for info in results:
            status = "OK" if info.get("check_ok") else "FAIL"
            print(f"[{status}] {info['path']}")
            if "error" in info:
                print(f"    error: {info['error']}")
            print(f"    fs={info.get('fstype')} journal={info.get('journal_mode')} "
                  f"page_size={info.get('page_size')} pages={info.get('page_count')} "
                  f"freelist={info.get('freelist_count')} "
                  f"wal={info['wal_bytes']}B shm={info['shm_bytes']}B journal={info['journal_bytes']}B")
            print(f"    {info.get('check', 'check')}: {info.get('check_result')}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
