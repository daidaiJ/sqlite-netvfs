#!/usr/bin/env python3
"""Classic SQLite behavior and data-guarantee suite run through netvfs.so.

Covers:
  * ACID: explicit commit/rollback, savepoints, constraint violation atomicity
  * journal modes: DELETE / TRUNCATE / PERSIST / WAL + WAL checkpoint truncate
  * integrity: integrity_check, quick_check, foreign_key_check, corruption detection
  * maintenance: online backup/restore, concurrent online backup, VACUUM,
    VACUUM INTO, page_size setup
  * concurrency: lock contention + busy_timeout, EXCLUSIVE guard, group commit
  * recovery: kill -9 process-crash recovery for DELETE/PERSIST/WAL/group modes

Usage:
  python3 tests/test_classic.py [--json-out path]
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import traceback

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "python"))
import sqlite_netvfs as nv  # noqa: E402

SO = os.environ.get("NETVFS_SO", os.path.join(ROOT, "netvfs.so"))
TESTS = []


def test(fn):
    TESTS.append(fn)
    return fn


def jm_set(conn, mode, sync="FULL"):
    actual = conn.execute(f"PRAGMA journal_mode={mode}").fetchone()[0]
    assert actual.lower() == mode.lower(), (mode, actual)
    conn.execute(f"PRAGMA synchronous={sync}")


def check_integrity(conn, quick=False):
    pragma = "quick_check" if quick else "integrity_check"
    rows = [r[0] for r in conn.execute(f"PRAGMA {pragma}").fetchall()]
    assert rows == ["ok"], (pragma, rows)


@test
def test_acid_commit_rollback(tmp):
    for jm in ("DELETE", "PERSIST", "WAL"):
        db = os.path.join(tmp, f"acid_{jm.lower()}.db")
        c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
        jm_set(c, jm)
        c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        c.execute("BEGIN IMMEDIATE")
        c.executemany("INSERT INTO t VALUES(?, ?)", [(i, "rolled-back") for i in range(1, 101)])
        c.execute("ROLLBACK")
        assert c.execute("SELECT count(*) FROM t").fetchone()[0] == 0
        check_integrity(c)
        c.execute("BEGIN IMMEDIATE")
        c.executemany("INSERT INTO t VALUES(?, ?)", [(1000 + i, "committed") for i in range(10)])
        c.execute("COMMIT")
        c.close()
        # reopen with the stock system VFS to prove cross-VFS compatibility
        raw = sqlite3.connect(db)
        assert raw.execute("SELECT count(*) FROM t").fetchone()[0] == 10
        check_integrity(raw)
        raw.close()


@test
def test_savepoints_and_constraints(tmp):
    db = os.path.join(tmp, "constraints.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    jm_set(c, "PERSIST")
    c.execute("PRAGMA foreign_keys=ON")
    c.execute("CREATE TABLE parent(id INTEGER PRIMARY KEY)")
    c.execute("""CREATE TABLE child(
        id INTEGER PRIMARY KEY,
        parent_id INTEGER REFERENCES parent(id),
        name TEXT UNIQUE,
        qty INTEGER CHECK(qty > 0))""")
    c.execute("BEGIN IMMEDIATE")
    c.execute("INSERT INTO parent VALUES(1)")
    c.execute("INSERT INTO child VALUES(1, 1, 'a', 5)")
    c.execute("SAVEPOINT sp1")
    c.execute("INSERT INTO child VALUES(2, 1, 'b', 7)")
    c.execute("ROLLBACK TO sp1")
    c.execute("RELEASE sp1")
    try:
        c.execute("INSERT INTO child VALUES(3, 1, 'a', 2)")  # UNIQUE violation
        raise AssertionError("expected UNIQUE constraint failure")
    except sqlite3.IntegrityError:
        pass
    try:
        c.execute("INSERT INTO child VALUES(4, 1, 'c', -1)")  # CHECK violation
        raise AssertionError("expected CHECK constraint failure")
    except sqlite3.IntegrityError:
        pass
    try:
        c.execute("INSERT INTO child VALUES(5, 999, 'd', 1)")  # FK violation
        raise AssertionError("expected FOREIGN KEY failure (FK enforcement)")
    except sqlite3.IntegrityError:
        pass
    c.execute("COMMIT")
    assert c.execute("SELECT count(*) FROM child").fetchone()[0] == 1
    assert c.execute("SELECT count(*) FROM parent").fetchone()[0] == 1
    assert [r[0] for r in c.execute("PRAGMA foreign_key_check").fetchall()] == []
    check_integrity(c)
    c.close()


@test
def test_backup_restore(tmp):
    db = os.path.join(tmp, "source.db")
    snap = os.path.join(tmp, "snapshot.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG))
    jm_set(c, "WAL", "NORMAL")
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    c.executemany("INSERT INTO t VALUES(?, ?)", [(i, f"v{i}") for i in range(500)])
    dst = sqlite3.connect(snap)
    c.backup(dst)
    dst.close()
    c.execute("UPDATE t SET v='changed' WHERE id < 100")
    c.execute("DELETE FROM t WHERE id >= 400")
    c.execute("INSERT INTO t VALUES(1000, 'new')")
    assert c.execute("SELECT count(*) FROM t").fetchone()[0] == 401
    c.close()
    s = sqlite3.connect(snap)
    assert s.execute("SELECT count(*) FROM t").fetchone()[0] == 500
    assert s.execute("SELECT count(*) FROM t WHERE v='changed'").fetchone()[0] == 0
    check_integrity(s)
    s.close()


@test
def test_online_backup_concurrent_writer(tmp):
    db = os.path.join(tmp, "hot.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG))
    jm_set(c, "WAL", "NORMAL")
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
    stop = threading.Event()
    state = {"inserted": 0, "error": None}

    def writer():
        wc = None
        try:
            wc = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG))
            wc.execute("PRAGMA busy_timeout=60000")
            i = 1
            while not stop.is_set():
                wc.execute("INSERT INTO t VALUES(?, ?)", (i, b"x" * 128))
                i += 1
                state["inserted"] = i - 1
        except Exception as exc:  # noqa: BLE001
            state["error"] = repr(exc)
        finally:
            if wc is not None:
                wc.close()

    th = threading.Thread(target=writer)
    th.start()
    rows = []
    for k in range(4):
        time.sleep(0.02)
        out = os.path.join(tmp, f"snap-{k}.db")
        w = sqlite3.connect(db, timeout=5)
        d = sqlite3.connect(out)
        w.backup(d)
        d.close()
        w.close()
        s = sqlite3.connect(out)
        ic = [r[0] for r in s.execute("PRAGMA integrity_check").fetchall()]
        cnt = s.execute("SELECT count(*) FROM t").fetchone()[0]
        s.close()
        assert ic == ["ok"], ic
        rows.append(cnt)
    stop.set()
    th.join()
    if state["error"]:
        raise AssertionError(state["error"])
    assert rows == sorted(rows), rows
    assert rows[-1] <= state["inserted"], (rows, state["inserted"])
    c.close()


@test
def test_vacuum_and_page_size(tmp):
    db = os.path.join(tmp, "vac.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    jm_set(c, "DELETE")
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    c.execute("BEGIN")
    c.executemany("INSERT INTO t VALUES(?, ?)", [(i, "payload-" * 20) for i in range(400)])
    c.execute("COMMIT")
    c.execute("DELETE FROM t WHERE id % 2 = 0")
    before = c.execute("SELECT count(*) FROM t").fetchone()[0]
    c.execute("VACUUM")
    assert c.execute("SELECT count(*) FROM t").fetchone()[0] == before
    check_integrity(c)
    out = os.path.join(tmp, "vacuumed.db")
    c.execute(f"VACUUM INTO '{out}'")
    c.close()
    v = sqlite3.connect(out)
    assert v.execute("SELECT count(*) FROM t").fetchone()[0] == before
    check_integrity(v)
    v.close()

    ps_db = os.path.join(tmp, "ps8k.db")
    p = nv.connect(ps_db, SO, cfg=dict(nv.ZERO_CFG))
    p.execute("PRAGMA page_size=8192")
    p.execute("CREATE TABLE t(x INTEGER)")
    p.executemany("INSERT INTO t VALUES(?)", [(i,) for i in range(50)])
    assert p.execute("PRAGMA page_size").fetchone()[0] == 8192
    check_integrity(p)
    p.close()


@test
def test_journal_modes_and_checkpoint(tmp):
    for jm in ("DELETE", "TRUNCATE", "PERSIST", "WAL"):
        db = os.path.join(tmp, f"jm_{jm.lower()}.db")
        c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
        jm_set(c, jm)
        c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
        for i in range(20):
            c.execute("INSERT INTO t VALUES(?, ?)", (i, "x"))
        if jm == "WAL":
            row = c.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
            assert row[0] == 0, row
        check_integrity(c)
        c.close()
        raw = sqlite3.connect(db)
        assert raw.execute("SELECT count(*) FROM t").fetchone()[0] == 20
        check_integrity(raw)
        raw.close()


@test
def test_corruption_detection(tmp):
    db = os.path.join(tmp, "clean.db")
    c = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    jm_set(c, "DELETE")
    c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    c.execute("BEGIN")
    c.executemany("INSERT INTO t VALUES(?, ?)",
                  [(i, f"row-{i}-" + "abcdefghij" * 20) for i in range(1500)])
    c.execute("COMMIT")
    check_integrity(c)
    c.close()
    size = os.path.getsize(db)
    page_size = 4096
    assert size > page_size * 4, size
    detected = False
    for page_idx in (2, 1, 3, size // page_size - 2):
        bad = os.path.join(tmp, f"corrupt-{page_idx}.db")
        with open(db, "rb") as src, open(bad, "wb") as dst:
            dst.write(src.read())
        off = page_idx * page_size + 128
        with open(bad, "r+b") as fh:
            fh.seek(off)
            chunk = bytearray(fh.read(96))
            for i in range(len(chunk)):
                chunk[i] ^= 0xFF
            fh.seek(off)
            fh.write(chunk)
        try:
            conn = sqlite3.connect(bad)
            res = [r[0] for r in conn.execute("PRAGMA integrity_check").fetchall()]
            conn.close()
        except sqlite3.DatabaseError as exc:
            res = [repr(exc)]
        if res != ["ok"]:
            detected = True
            break
    assert detected, "integrity_check failed to detect any corrupted page"


@test
def test_lock_contention_busy_timeout(tmp):
    db = os.path.join(tmp, "locks.db")
    c1 = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    jm_set(c1, "DELETE")
    c1.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    c2 = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    c2.execute("PRAGMA busy_timeout=150")
    c1.execute("BEGIN IMMEDIATE")
    c1.execute("INSERT INTO t VALUES(1, 'a')")
    t0 = time.perf_counter()
    try:
        c2.execute("INSERT INTO t VALUES(2, 'b')")
        raise AssertionError("expected database is locked")
    except sqlite3.OperationalError as exc:
        assert "locked" in str(exc).lower() or "busy" in str(exc).lower(), exc
    assert time.perf_counter() - t0 >= 0.1
    c1.execute("COMMIT")
    c2.execute("INSERT INTO t VALUES(2, 'b')")
    assert c2.execute("SELECT count(*) FROM t").fetchone()[0] == 2
    check_integrity(c1)
    c1.close()
    c2.close()


@test
def test_exclusive_guard(tmp):
    db = os.path.join(tmp, "excl.db")
    c1 = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    jm_set(c1, "PERSIST")
    c1.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)")
    c1.execute("PRAGMA locking_mode=EXCLUSIVE")
    c1.execute("INSERT INTO t VALUES(1, 'holder')")
    c2 = nv.connect(db, SO, cfg=dict(nv.ZERO_CFG), isolation_level=None)
    c2.execute("PRAGMA busy_timeout=150")
    try:
        c2.execute("INSERT INTO t VALUES(2, 'second')")
        raise AssertionError("expected EXCLUSIVE holder to block second writer")
    except sqlite3.OperationalError as exc:
        assert "locked" in str(exc).lower() or "busy" in str(exc).lower(), exc
    c1.close()
    c2.execute("INSERT INTO t VALUES(2, 'second')")
    assert c2.execute("SELECT count(*) FROM t").fetchone()[0] == 2
    check_integrity(c2)
    c2.close()


@test
def test_group_commit_multithread(tmp):
    threads_n = 4
    dbs = [os.path.join(tmp, f"g{i}.db") for i in range(threads_n)]
    cfg = dict(nv.ZERO_CFG, group=1, window_us=200)
    for db in dbs:
        c = nv.connect(db, SO, cfg=cfg, isolation_level=None)
        jm_set(c, "PERSIST")
        c.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v BLOB)")
        c.execute("PRAGMA busy_timeout=60000")
        c.close()
    boot = sqlite3.connect(":memory:")
    boot.enable_load_extension(True)
    boot.load_extension(SO)
    nv.configure(boot, **cfg)
    boot.execute("SELECT netvfs_reset()").fetchone()
    barrier = threading.Barrier(threads_n)
    errors = []

    def worker(idx):
        conn = None
        try:
            conn = nv.connect(dbs[idx], SO, cfg=cfg, isolation_level=None)
            conn.execute("PRAGMA busy_timeout=60000")
            jm_set(conn, "PERSIST")
            barrier.wait()
            for j in range(40):
                conn.execute("INSERT INTO t(v) VALUES(?)", (b"x" * 128,))
        except Exception as exc:  # noqa: BLE001
            errors.append(f"{idx}:{exc!r}")
        finally:
            if conn is not None:
                conn.close()

    ths = [threading.Thread(target=worker, args=(i,)) for i in range(threads_n)]
    for th in ths:
        th.start()
    for th in ths:
        th.join()
    st = json.loads(boot.execute("SELECT netvfs_stats()").fetchone()[0])
    boot.close()
    if errors:
        raise AssertionError(errors)
    assert st["cnt"]["sync_syncfs"] > 0, st
    assert st["cnt"]["sync_fsync"] == 0, st
    assert st["cnt"]["syncs"] >= threads_n * 40, st
    for db in dbs:
        c = sqlite3.connect(db)
        assert c.execute("SELECT count(*) FROM t").fetchone()[0] == 40
        check_integrity(c)
        c.close()


# -------- kill -9 process-crash recovery worker --------

CRASH_MODES = [
    # name, journal, sync, group
    ("delete_full", "DELETE", "FULL", 0),
    ("persist_full", "PERSIST", "FULL", 0),
    ("wal_normal", "WAL", "NORMAL", 0),
    ("persist_full_group", "PERSIST", "FULL", 1),
]


def crash_worker(db, journal, sync, group, start_id):
    cfg = dict(nv.ZERO_CFG, group=int(group))
    conn = nv.connect(db, SO, cfg=cfg, isolation_level=None)
    if int(group):
        conn.execute("SELECT netvfs_config('group', 1)").fetchone()
    jm_set(conn, journal, sync)
    conn.execute("PRAGMA busy_timeout=60000")
    conn.execute("CREATE TABLE IF NOT EXISTS t(id INTEGER PRIMARY KEY, v BLOB)")
    i = int(start_id)
    while True:
        conn.execute("INSERT INTO t VALUES(?, ?)", (i, b"y" * 256))
        print(f"ACK {i}", flush=True)
        i += 1


@test
def test_process_crash_recovery(tmp):
    rounds = 2
    modes_report = []
    for name, jm, sync, group in CRASH_MODES:
        db = os.path.join(tmp, f"crash_{name}.db")
        next_id = 1
        for r in range(rounds):
            proc = subprocess.Popen(
                [sys.executable, os.path.abspath(__file__), "--crash-worker",
                 db, jm, sync, str(group), str(next_id)],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
            )
            last = [next_id - 1]

            def reader(p=proc, box=last):
                for line in p.stdout:
                    if line.startswith("ACK "):
                        box[0] = int(line.split()[1])

            th = threading.Thread(target=reader, daemon=True)
            th.start()
            time.sleep(0.25)
            proc.kill()
            proc.wait(timeout=10)
            th.join(timeout=2)
            err = proc.stderr.read()
            acked = last[0]
            c = sqlite3.connect(db, timeout=30)
            ic = [x[0] for x in c.execute("PRAGMA integrity_check").fetchall()]
            cnt, mx = c.execute("SELECT count(*), coalesce(max(id),0) FROM t").fetchone()
            c.close()
            assert ic == ["ok"], (name, r, ic, err)
            assert cnt == mx, (name, r, cnt, mx)
            # acked rows must survive; at most one row acked after commit print race
            assert acked <= mx <= acked + 1, (name, r, acked, mx, err)
            next_id = mx + 1
        modes_report.append(name)
    return {"modes": modes_report, "rounds": rounds}


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "--crash-worker":
        crash_worker(*sys.argv[2:])
        return 0
    ap = argparse.ArgumentParser()
    ap.add_argument("--json-out", default=None)
    args = ap.parse_args()
    results = []
    failed = 0
    with tempfile.TemporaryDirectory(prefix="netvfs-classic-") as base:
        for fn in TESTS:
            sub = os.path.join(base, fn.__name__)
            os.makedirs(sub)
            t0 = time.perf_counter()
            rec = {"name": fn.__name__, "ok": True}
            try:
                extra = fn(sub)
                if extra:
                    rec["detail"] = extra
            except Exception as exc:  # noqa: BLE001
                failed += 1
                rec["ok"] = False
                rec["error"] = f"{type(exc).__name__}: {exc}"
                rec["traceback"] = traceback.format_exc()
            rec["ms"] = round((time.perf_counter() - t0) * 1000, 1)
            results.append(rec)
            print(f"[{'PASS' if rec['ok'] else 'FAIL'}] {fn.__name__} ({rec['ms']} ms)"
                  + ("" if rec["ok"] else f" :: {rec['error']}"), flush=True)
    report = {
        "tool": "tests/test_classic.py",
        "python": sys.version.split()[0],
        "sqlite": sqlite3.sqlite_version,
        "netvfs_so": SO,
        "netvfs_so_sha256": hashlib.sha256(open(SO, "rb").read()).hexdigest(),
        "platform": sys.platform,
        "total": len(results),
        "passed": len(results) - failed,
        "failed": failed,
        "tests": results,
    }
    if args.json_out:
        with open(args.json_out, "w", encoding="utf-8") as fh:
            json.dump(report, fh, indent=2)
        print("wrote", args.json_out)
    print(f"SUMMARY passed={report['passed']}/{report['total']} failed={failed}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
