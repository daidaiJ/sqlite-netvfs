#!/usr/bin/env python3
"""Feature tests for the netvfs.so P0 capabilities:
  * per-op latency histograms (netvfs_hist / timing config)
  * fault injection (netvfs_fault: eio / enospc / short_read / short_write / torn_write)
  * page checksums (reserve_bytes=8, CRC32C + magic in the last 8 bytes/page)

Usage:
  python3 tests/test_vfs_features.py
"""
from __future__ import annotations

import json
import os
import sqlite3
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "python"))
import sqlite_netvfs as nv  # noqa: E402

SO = os.environ.get("NETVFS_SO", os.path.join(ROOT, "netvfs.so"))


def hist(conn: sqlite3.Connection) -> dict:
    return json.loads(conn.execute("SELECT netvfs_hist()").fetchone()[0])


def fault_status(conn: sqlite3.Connection) -> dict:
    return json.loads(conn.execute("SELECT netvfs_fault('status')").fetchone()[0])


def test_timing_histogram(tmp):
    db = os.path.join(tmp, "hist.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), preset="rwx_nfs_single_writer")
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
    c.execute("BEGIN IMMEDIATE")
    c.executemany("INSERT INTO t VALUES(?, ?)", [(i, b"x" * 100) for i in range(50)])
    c.execute("COMMIT")
    assert nv.stats(c)["cfg"]["timing"] == 1
    assert nv.stats(c)["cfg"]["page_checksum"] == 1

    nv.reset_stats(c)
    nv.configure(c, sync_us=1000)
    c.execute("INSERT INTO t VALUES(1000, ?)", (b"y" * 100,))
    c.execute("SELECT count(*) FROM t").fetchone()
    h = hist(c)
    for op in ("read", "write", "sync", "lock", "open"):
        st = h["ops"][op]
        assert st["count"] > 0, (op, st)
        assert len(st["buckets"]) == 32, (op, st)
        assert sum(st["buckets"]) == st["count"], (op, st)
        assert st["min_ns"] <= st["max_ns"], (op, st)
        assert st["min_ns"] <= st["p50_ns"] <= st["p99_ns"], (op, st)
        assert st["sum_ns"] >= st["min_ns"] * st["count"], (op, st)
    assert h["ops"]["sync"]["max_ns"] >= 1_000_000, h["ops"]["sync"]

    nv.configure(c, sync_us=0)
    nv.reset_stats(c)
    h2 = hist(c)
    assert all(op["count"] == 0 for op in h2["ops"].values()), h2
    assert nv.stats(c)["cnt"]["reads"] == 0

    nv.configure(c, timing=0)
    c.execute("INSERT INTO t VALUES(1001, ?)", (b"z" * 100,))
    h3 = hist(c)
    assert all(op["count"] == 0 for op in h3["ops"].values()), h3
    nv.configure(c, timing=1)
    c.close()


def test_config_keys(tmp):
    c = nv.connect(os.path.join(tmp, "cfg.db"), SO, cfg=dict(nv.ZERO_CFG))
    assert c.execute("SELECT netvfs_config('timing')").fetchone()[0] == 1
    assert c.execute("SELECT netvfs_config('page_checksum')").fetchone()[0] == 1
    c.execute("SELECT netvfs_config('page_checksum', 0)").fetchone()
    assert c.execute("SELECT netvfs_config('page_checksum')").fetchone()[0] == 0
    c.execute("SELECT netvfs_config('page_checksum', 1)").fetchone()
    c.close()


def test_fault_write_eio(tmp):
    db = os.path.join(tmp, "fault-eio.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
    c.execute("INSERT INTO t VALUES(1, zeroblob(64))")

    c.execute("SELECT netvfs_fault('write', 0, 'eio', 1, '.db')").fetchone()
    failed = False
    try:
        c.execute("BEGIN IMMEDIATE")
        c.execute("INSERT INTO t VALUES(2, zeroblob(64))")
        c.execute("COMMIT")
    except sqlite3.DatabaseError:
        failed = True
    assert failed, "expected injected write EIO"
    try:
        c.execute("ROLLBACK")
    except sqlite3.DatabaseError:
        pass
    f_armed = nv.stats(c)["fault"]
    assert f_armed["enabled"] == 1 and f_armed["op"] == "write", f_armed
    assert f_armed["kind"] == "eio" and f_armed["injected"] == 1, f_armed
    c.execute("SELECT netvfs_fault('off')").fetchone()

    st = nv.stats(c)
    f = st["fault"]
    assert f["enabled"] == 0 and f["injected"] == 1 and f["seen"] >= 1, f

    c.execute("INSERT INTO t VALUES(3, zeroblob(64))")
    assert c.execute("SELECT id FROM t ORDER BY id").fetchall() == [(1,), (3,)]
    assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    c.close()


def test_fault_after_and_suffix_filter(tmp):
    db = os.path.join(tmp, "fault-after.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    c.execute("CREATE TABLE big(id INTEGER PRIMARY KEY, v BLOB)")
    c.execute("BEGIN IMMEDIATE")
    c.executemany("INSERT INTO big VALUES(?, ?)", [(i, b"a" * 700) for i in range(120)])
    c.execute("COMMIT")
    c.close()

    c2 = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    # Skip one read, then fail the next one. Suffix ".db" excludes -journal/-wal.
    c2.execute("SELECT netvfs_fault('read', 1, 'eio', 1, '.db')").fetchone()
    failed = False
    try:
        c2.execute("SELECT sum(length(v)) FROM big").fetchone()
    except sqlite3.DatabaseError:
        failed = True
    assert failed, "expected injected read EIO after one skip"
    c2.execute("SELECT netvfs_fault('off')").fetchone()
    f = fault_status(c2)
    assert f["injected"] == 1 and f["seen"] >= 2, f
    assert c2.execute("SELECT count(*) FROM big").fetchone()[0] == 120
    assert c2.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    c2.close()


def test_fault_sync_enospc(tmp):
    db = os.path.join(tmp, "fault-enospc.db")
    c = nv.connect(
        db, SO, cfg=dict(nv.ZERO_CFG), preset="rwx_nfs_single_writer", isolation_level=None
    )
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    c.execute("INSERT INTO t VALUES(1, 'base')")

    c.execute("SELECT netvfs_fault('sync', 0, 'enospc', 1, '.db')").fetchone()
    failed = False
    try:
        c.execute("INSERT INTO t VALUES(2, 'lost')")
        c.execute("COMMIT")
    except sqlite3.DatabaseError:
        failed = True
    assert failed, "expected injected ENOSPC on sync"
    try:
        c.execute("ROLLBACK")
    except sqlite3.DatabaseError:
        pass
    c.execute("SELECT netvfs_fault('off')").fetchone()
    assert nv.stats(c)["fault"]["injected"] == 1
    assert c.execute("SELECT id, v FROM t ORDER BY id").fetchall() == [(1, "base")]
    assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    c.execute("INSERT INTO t VALUES(3, 'ok')")
    c.close()


def test_fault_short_read(tmp):
    db = os.path.join(tmp, "fault-short-read.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
    c.execute("BEGIN IMMEDIATE")
    c.executemany("INSERT INTO t VALUES(?, ?)", [(i, b"a" * 200) for i in range(50)])
    c.execute("COMMIT")
    c.close()

    c2 = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    c2.execute("SELECT netvfs_fault('read', 0, 'short_read', 1, '.db')").fetchone()
    failed = False
    try:
        c2.execute("SELECT count(*) FROM t").fetchone()
    except sqlite3.DatabaseError:
        failed = True
    assert failed, "expected injected short read"
    c2.execute("SELECT netvfs_fault('off')").fetchone()
    assert nv.stats(c2)["fault"]["injected"] == 1
    c2.close()
    c3 = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    assert c3.execute("SELECT count(*) FROM t").fetchone()[0] == 50
    assert c3.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    c3.close()


def test_fault_torn_write_recovery(tmp):
    db = os.path.join(tmp, "fault-torn.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    c.execute("PRAGMA journal_mode=DELETE")
    c.execute("PRAGMA synchronous=FULL")
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
    c.execute("BEGIN IMMEDIATE")
    c.executemany("INSERT INTO t VALUES(?, ?)", [(i, b"b" * 1000) for i in range(40)])
    c.execute("COMMIT")
    assert c.execute("SELECT count(*) FROM t").fetchone()[0] == 40

    c.execute("SELECT netvfs_fault('write', 0, 'torn_write', 1, '.db')").fetchone()
    failed = False
    c.execute("BEGIN IMMEDIATE")
    c.execute("INSERT INTO t VALUES(999, ?)", (b"c" * 4000,))
    c.execute("DELETE FROM t WHERE id < 10")
    try:
        c.execute("COMMIT")
    except sqlite3.DatabaseError:
        failed = True
    assert failed, "expected torn write failure"
    f = nv.stats(c)["fault"]
    assert f["enabled"] == 1 and f["injected"] == 1 and f["kind"] == "torn_write", f
    c.execute("SELECT netvfs_fault('off')").fetchone()

    try:
        c.execute("ROLLBACK")
    except sqlite3.DatabaseError:
        pass
    assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    assert c.execute("SELECT count(*) FROM t").fetchone()[0] == 40
    c.execute("INSERT INTO t VALUES(1000, 'after')")
    c.close()

    raw = sqlite3.connect(db)
    assert raw.execute("SELECT count(*) FROM t").fetchone()[0] == 41
    assert raw.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    raw.close()


def test_page_checksums(tmp):
    db = os.path.join(tmp, "cksum.db")
    nv.ensure_vfs(SO)
    c = sqlite3.connect(f"file:{db}?vfs=netvfs", uri=True)
    c.enable_load_extension(True)
    c.load_extension(SO)
    c.enable_load_extension(False)
    nv.configure(c, **nv.ZERO_CFG)
    # Force the main btree open, then request 8 reserved bytes before writes.
    c.execute("SELECT count(*) FROM sqlite_master").fetchone()
    assert c.execute("SELECT netvfs_reserve_bytes('main')").fetchone()[0] == 8
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
    c.execute("BEGIN IMMEDIATE")
    c.executemany(
        "INSERT INTO t VALUES(?, ?)", [(i, bytes([i % 251]) * 1500) for i in range(80)]
    )
    c.execute("COMMIT")
    c.close()

    with open(db, "rb") as f:
        header = f.read(100)
    assert header[:16] == b"SQLite format 3\x00", header[:16]
    assert header[20] == 8, header[20]

    c2 = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG))
    st = nv.stats(c2)
    assert st["cnt"]["page_checks_written"] > 0, st["cnt"]
    nv.reset_stats(c2)
    assert c2.execute("SELECT count(*) FROM t").fetchone()[0] == 80
    st = nv.stats(c2)
    assert st["cnt"]["page_checks_verified"] > 0, st["cnt"]
    assert st["cnt"]["page_checks_mismatch"] == 0, st["cnt"]
    c2.close()

    # Plain SQLite (no netvfs) must still read the checksummed database.
    raw = sqlite3.connect(db)
    assert raw.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    raw.close()

    # Corrupt a data byte inside the last page; verification must reject it.
    size = os.path.getsize(db)
    page_size = 4096
    assert size > page_size * 4, size
    off = size - page_size + 1000
    with open(db, "r+b") as f:
        f.seek(off)
        b = f.read(1)
        f.seek(off)
        f.write(bytes([b[0] ^ 0xFF]))

    c3 = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    nv.reset_stats(c3)
    failed = False
    try:
        c3.execute("SELECT count(*) FROM t").fetchone()
    except sqlite3.DatabaseError:
        failed = True
    assert failed, "expected checksum mismatch failure"
    cnt = nv.stats(c3)["cnt"]
    assert cnt["page_checks_mismatch"] >= 1, cnt
    assert cnt["page_checks_verified"] >= 1, cnt
    c3.close()

    # Verification can be disabled for forensic reads.
    c4 = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG, page_checksum=0))
    assert c4.execute("SELECT count(*) FROM t").fetchone()[0] == 80
    c4.close()

    # Non-checksummed databases stay on the skipped path and remain healthy.
    plain_db = os.path.join(tmp, "plain.db")
    c5 = nv.connect(plain_db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    c5.execute("PRAGMA journal_mode=WAL")
    c5.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    c5.execute("INSERT INTO t VALUES(1, 'plain')")
    c5.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    c5.close()
    c6 = nv.connect(plain_db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    nv.reset_stats(c6)
    assert c6.execute("SELECT * FROM t").fetchall() == [(1, "plain")]
    assert c6.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    st6 = nv.stats(c6)
    assert st6["cnt"]["page_checks_mismatch"] == 0, st6["cnt"]
    assert st6["cnt"]["page_checks_written"] == 0, st6["cnt"]
    assert st6["cnt"]["page_checks_skipped"] > 0, st6["cnt"]
    c6.close()


def test_page_checksums_wal_mode(tmp):
    db = os.path.join(tmp, "cksum-wal.db")
    nv.ensure_vfs(SO)
    c = sqlite3.connect(f"file:{db}?vfs=netvfs", uri=True)
    c.enable_load_extension(True)
    c.load_extension(SO)
    c.enable_load_extension(False)
    nv.configure(c, **nv.ZERO_CFG)
    c.execute("SELECT count(*) FROM sqlite_master").fetchone()
    c.execute("SELECT netvfs_reserve_bytes('main')").fetchone()
    c.execute("PRAGMA journal_mode=WAL")
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
    c.execute("BEGIN IMMEDIATE")
    c.executemany("INSERT INTO t VALUES(?, ?)", [(i, b"w" * 900) for i in range(60)])
    c.execute("COMMIT")
    assert c.execute("SELECT count(*) FROM t").fetchone()[0] == 60
    c.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    assert c.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    nv.reset_stats(c)
    assert c.execute("SELECT count(*) FROM t").fetchone()[0] == 60
    st = nv.stats(c)
    assert st["cnt"]["page_checks_mismatch"] == 0, st["cnt"]
    c.close()

    with open(db, "rb") as f:
        assert f.read(100)[20] == 8


def main():
    with tempfile.TemporaryDirectory(prefix="netvfs-features-") as tmp:
        test_timing_histogram(tmp)
        test_config_keys(tmp)
        test_fault_write_eio(tmp)
        test_fault_after_and_suffix_filter(tmp)
        test_fault_sync_enospc(tmp)
        test_fault_short_read(tmp)
        test_fault_torn_write_recovery(tmp)
        test_page_checksums(tmp)
        test_page_checksums_wal_mode(tmp)
    print(f"OK (sqlite {sqlite3.sqlite_version}, so {SO})")


if __name__ == "__main__":
    main()
