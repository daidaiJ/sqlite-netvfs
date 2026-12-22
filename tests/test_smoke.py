#!/usr/bin/env python3
"""Smoke test for netvfs.so: load, counters, grouping, crash safety basics."""
import os
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "python"))
import sqlite_netvfs as nv  # noqa: E402

SO = os.environ.get("NETVFS_SO", os.path.join(ROOT, "netvfs.so"))


def test_basic_roundtrip(tmp):
    db = os.path.join(tmp, "basic.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), preset="rwx_nfs_single_writer")
    c.execute("CREATE TABLE kv(id INTEGER PRIMARY KEY, v BLOB)")
    nv.reset_stats(c)
    for i in range(5):
        c.execute("INSERT INTO kv(id, v) VALUES(?, ?)", (i, b"x" * 64))
    st = nv.stats(c)
    assert st["cnt"]["writes"] > 0, st
    assert st["cnt"]["syncs"] > 0, st
    rows = c.execute("SELECT count(*) FROM kv").fetchone()[0]
    assert rows == 5, rows
    assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    c.close()


def test_latency_injection(tmp):
    db = os.path.join(tmp, "lat.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG, sync_us=1000))
    c.execute("CREATE TABLE kv(id INTEGER PRIMARY KEY, v BLOB)")
    c.execute("PRAGMA journal_mode=PERSIST")
    c.execute("PRAGMA synchronous=FULL")
    import time
    t0 = time.perf_counter_ns()
    c.execute("INSERT INTO kv(v) VALUES(?)", (b"x" * 64,))
    dt_ms = (time.perf_counter_ns() - t0) / 1e6
    assert dt_ms >= 3.0, dt_ms  # PERSIST+FULL does at least 3 syncs here
    nv.configure(c, sync_us=0)
    c.close()


def test_group_commit(tmp):
    db1 = os.path.join(tmp, "g1.db")
    db2 = os.path.join(tmp, "g2.db")
    cfg = dict(nv.ZERO_CFG, group=1, window_us=200)
    c1 = nv.connect(db1, SO, cfg=cfg)
    c2 = nv.connect(db2, SO, cfg=cfg)
    for c in (c1, c2):
        c.execute("CREATE TABLE kv(id INTEGER PRIMARY KEY, v BLOB)")
        c.execute("PRAGMA journal_mode=PERSIST")
        c.execute("PRAGMA synchronous=FULL")
    nv.reset_stats(c1)
    for i in range(20):
        c1.execute("INSERT INTO kv(v) VALUES(?)", (b"a" * 64,))
        c2.execute("INSERT INTO kv(v) VALUES(?)", (b"b" * 64,))
    st = nv.stats(c1)
    assert st["cnt"]["syncs"] >= 40, st
    assert st["cnt"]["sync_syncfs"] > 0, st
    assert st["cnt"]["sync_fsync"] == 0, st
    assert c1.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert c2.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    nv.configure(c1, group=0)
    c1.close()
    c2.close()


def main():
    with tempfile.TemporaryDirectory(prefix="netvfs-test-") as tmp:
        test_basic_roundtrip(tmp)
        test_latency_injection(tmp)
        test_group_commit(tmp)
    print(f"OK (sqlite {__import__('sqlite3').sqlite_version}, so {SO})")


if __name__ == "__main__":
    main()
