#!/usr/bin/env python3
"""End-to-end benchmark for the netvfs extension hot paths.

Measures SQLite throughput through netvfs with page checksums disabled
(plain) vs enabled (reserve_bytes=8: CRC32C + NFCK stored on every full page
write, verified on every full page read), each with timing histograms on/off.

Per round (fresh WAL database, synchronous=NORMAL):
  1. insert  - N rows in explicit transactions (payload 800 bytes)
  2. ckpt    - PRAGMA wal_checkpoint(TRUNCATE)
  3. scan    - full-table reads from a fresh connection (checksum verify path)
  4. update  - N/2 updates in explicit transactions

Usage:
  python3 scripts/bench_extension_perf.py [--rows 2000] [--rounds 3]
      [--json-out FILE]
"""
from __future__ import annotations

import json
import os
import sqlite3
import statistics
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "python"))
import sqlite_netvfs as nv  # noqa: E402

SO = os.environ.get("NETVFS_SO", os.path.join(ROOT, "netvfs.so"))
PAYLOAD = b"p" * 800
BATCH = 250

# (name, checksum_enabled, timing_enabled)
MODES = [
    ("plain_t1", False, 1),
    ("checksum_t1", True, 1),
    ("plain_t0", False, 0),
    ("checksum_t0", True, 0),
]


def parse_args(argv):
    args = {"rows": 2000, "rounds": 3, "json_out": None}
    i = 0
    while i < len(argv):
        a = argv[i]
        if a == "--rows":
            i += 1
            args["rows"] = max(100, int(argv[i]))
        elif a == "--rounds":
            i += 1
            args["rounds"] = max(1, int(argv[i]))
        elif a == "--json-out":
            i += 1
            args["json_out"] = argv[i]
        else:
            raise SystemExit(f"unknown argument: {a}")
        i += 1
    return args


def make_cfg(timing):
    cfg = dict(nv.ZERO_CFG)
    cfg["timing"] = timing
    cfg["page_checksum"] = 1
    return cfg


def open_plain(path, timing):
    return nv.connect(path, SO, cfg=make_cfg(timing), isolation_level=None)


def open_checksum(path, timing):
    c = open_plain(path, timing)
    c.execute("SELECT count(*) FROM sqlite_master").fetchone()
    c.execute("SELECT netvfs_reserve_bytes('main')").fetchone()
    return c


def run_workload(path, checksum, timing, rows):
    open_db = open_checksum if checksum else open_plain
    cfg = make_cfg(timing)

    c = open_db(path, timing)
    nv.reset_stats(c)
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("PRAGMA synchronous=NORMAL")
    c.execute("CREATE TABLE kv(id INTEGER PRIMARY KEY, v BLOB NOT NULL)")

    t0 = time.perf_counter()
    for base in range(1, rows + 1, BATCH):
        hi = min(rows, base + BATCH - 1)
        c.execute("BEGIN IMMEDIATE")
        c.executemany("INSERT INTO kv VALUES(?, ?)", [(i, PAYLOAD) for i in range(base, hi + 1)])
        c.execute("COMMIT")
    insert_ms = (time.perf_counter() - t0) * 1000.0

    t0 = time.perf_counter()
    c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    checkpoint_ms = (time.perf_counter() - t0) * 1000.0
    written = nv.stats(c)["cnt"]["page_checks_written"]
    c.close()

    c2 = nv.connect(path, SO, cfg=cfg, isolation_level=None)
    nv.reset_stats(c2)
    t0 = time.perf_counter()
    for _ in range(3):
        n, total = c2.execute("SELECT count(*), sum(length(v)) FROM kv").fetchone()
        assert n == rows and total == rows * len(PAYLOAD), (n, total)
    scan_ms = (time.perf_counter() - t0) * 1000.0
    cnt = nv.stats(c2)["cnt"]
    ok = c2.execute("PRAGMA integrity_check").fetchone()[0]
    assert ok == "ok", ok
    c2.close()

    c3 = open_db(path, timing)
    t0 = time.perf_counter()
    for base in range(1, rows + 1, BATCH):
        hi = min(rows, base + BATCH - 1)
        c3.execute("BEGIN IMMEDIATE")
        c3.executemany(
            "UPDATE kv SET v = ? WHERE id = ?",
            [(PAYLOAD[::-1], i) for i in range(base, hi + 1)],
        )
        c3.execute("COMMIT")
    update_ms = (time.perf_counter() - t0) * 1000.0
    c3.close()

    return {
        "insert_ms": insert_ms,
        "insert_rows_per_sec": rows / (insert_ms / 1000.0),
        "checkpoint_ms": checkpoint_ms,
        "scan_ms": scan_ms,
        "update_ms": update_ms,
        "page_checks_written": written,
        "page_checks_verified": cnt["page_checks_verified"],
        "page_checks_mismatch": cnt["page_checks_mismatch"],
    }


def median_fields(runs):
    keys = [k for k in runs[0] if k.endswith(("_ms", "_per_sec"))]
    med = {k: statistics.median(r[k] for r in runs) for k in keys}
    med["page_checks_written"] = runs[0]["page_checks_written"]
    med["page_checks_verified"] = runs[0]["page_checks_verified"]
    med["page_checks_mismatch"] = runs[0]["page_checks_mismatch"]
    return med


def main():
    args = parse_args(sys.argv[1:])
    rows = args["rows"]
    rounds = args["rounds"]
    per_mode = {name: [] for name, _, _ in MODES}

    with tempfile.TemporaryDirectory(prefix="netvfs-perf-") as tmp:
        for round_idx in range(rounds):
            order = MODES[round_idx % len(MODES):] + MODES[: round_idx % len(MODES)]
            for name, checksum, timing in order:
                db = os.path.join(tmp, f"{name}-r{round_idx}.db")
                per_mode[name].append(run_workload(db, checksum, timing, rows))

    summary = {name: median_fields(per_mode[name]) for name in per_mode}
    out = {
        "env": {"rows": rows, "rounds": rounds, "sqlite": sqlite3.sqlite_version, "so": SO},
        "modes": summary,
    }
    text = json.dumps(out, indent=2) + "\n"
    if args["json_out"]:
        os.makedirs(os.path.dirname(os.path.abspath(args["json_out"])), exist_ok=True)
        with open(args["json_out"], "w", encoding="utf-8") as f:
            f.write(text)

    print(f"netvfs extension perf (rows={rows}, rounds={rounds}, sqlite={sqlite3.sqlite_version})")
    print("mode          insert_ms  rows/s   ckpt_ms  scan_ms  update_ms  cksum_w  cksum_v")
    for name, _, _ in MODES:
        m = summary[name]
        print(
            f"{name:<13} {m['insert_ms']:9.1f} {m['insert_rows_per_sec']:8.0f} "
            f"{m['checkpoint_ms']:8.1f} {m['scan_ms']:8.1f} {m['update_ms']:9.1f} "
            f"{m['page_checks_written']:8d} {m['page_checks_verified']:8d}"
        )
    for plain, ck in (("plain_t1", "checksum_t1"), ("plain_t0", "checksum_t0")):
        p, q = summary[plain], summary[ck]
        print(
            f"checksum overhead ({ck} vs {plain}): insert {(q['insert_ms'] / p['insert_ms'] - 1) * 100:+.1f}% "
            f"scan {(q['scan_ms'] / p['scan_ms'] - 1) * 100:+.1f}% "
            f"update {(q['update_ms'] / p['update_ms'] - 1) * 100:+.1f}%"
        )
    if args["json_out"]:
        print(f"wrote {args['json_out']}")


if __name__ == "__main__":
    main()
