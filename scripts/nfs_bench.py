#!/usr/bin/env python3
"""Real NFSv4.2 benchmark suite for SQLite / netvfs.so.

Runs inside a privileged client container with the export mounted at
/mnt/nfs and /work bind-mounted read-write. Usage:
  nfs_bench.py single
  nfs_bench.py raw
  nfs_bench.py multi
"""
import ctypes
import json
import os
import shutil
import sqlite3
import statistics
import sys
import threading
import time

SO = os.environ.get("NETVFS_SO", "/work/netvfs.so")
BASE = os.environ.get("NFS_BASE", "/mnt/nfs")
RESULTS = os.environ.get("NETVFS_RESULTS", "/work/results")
PAYLOAD = b"x" * 256


def ensure_vfs():
    c = sqlite3.connect(":memory:")
    c.enable_load_extension(True)
    c.load_extension(SO)
    c.close()


def set_cfg(conn, cfg):
    for k, v in cfg.items():
        conn.execute("SELECT netvfs_config(?, ?)", (k, int(v))).fetchone()


ZERO_CFG = {
    "sync_us": 0, "meta_us": 0, "write_us": 0, "lock_us": 0,
    "window_us": 500, "group": 0, "serialize": 0,
}


def connect(dbpath, vfs, cfg=None):
    if vfs:
        conn = sqlite3.connect(f"file:{dbpath}?vfs={vfs}", uri=True, timeout=60)
        conn.enable_load_extension(True)
        conn.load_extension(SO)
        conn.enable_load_extension(False)
        set_cfg(conn, cfg or ZERO_CFG)
    else:
        conn = sqlite3.connect(dbpath, timeout=60)
    conn.isolation_level = None
    return conn


def pct(vals, p):
    if not vals:
        return 0.0
    k = (len(vals) - 1) * p
    f = int(k)
    c = min(f + 1, len(vals) - 1)
    return vals[f] + (vals[c] - vals[f]) * (k - f)


def fresh_dir(path):
    if os.path.isdir(path):
        shutil.rmtree(path)
    os.makedirs(path, exist_ok=True)


def run_single(name, vfs, journal, sync, exclusive, batch, page_size, commits):
    d = os.path.join(BASE, "single", name)
    fresh_dir(d)
    db = os.path.join(d, "bench.db")
    conn = None
    try:
        conn = connect(db, vfs)
        if page_size:
            conn.execute(f"PRAGMA page_size={page_size}")
        jm = conn.execute(f"PRAGMA journal_mode={journal}").fetchone()[0]
        conn.execute(f"PRAGMA synchronous={sync}")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA cache_size=-65536")
        if exclusive:
            conn.execute("PRAGMA locking_mode=EXCLUSIVE").fetchone()
        conn.execute("CREATE TABLE kv(id INTEGER PRIMARY KEY, k TEXT, v BLOB)")
        conn.execute("COMMIT") if conn.in_transaction else None

        if batch <= 1:
            if exclusive:
                conn.execute("INSERT INTO kv(k,v) VALUES(?,?)", (-1, PAYLOAD))
            if vfs:
                conn.execute("SELECT netvfs_reset()").fetchone()
                before = json.loads(conn.execute("SELECT netvfs_stats()").fetchone()[0])
            else:
                before = None
            lat = []
            t_wall0 = time.perf_counter_ns()
            for i in range(commits):
                t0 = time.perf_counter_ns()
                conn.execute("INSERT INTO kv(k,v) VALUES(?,?)", (i, PAYLOAD))
                lat.append(time.perf_counter_ns() - t0)
            total_rows = commits + (1 if exclusive else 0)
        else:
            if vfs:
                conn.execute("SELECT netvfs_reset()").fetchone()
                before = json.loads(conn.execute("SELECT netvfs_stats()").fetchone()[0])
            else:
                before = None
            lat = []
            row = 0
            t_wall0 = time.perf_counter_ns()
            for b in range(commits):
                t0 = time.perf_counter_ns()
                conn.execute("BEGIN IMMEDIATE")
                conn.executemany(
                    "INSERT INTO kv(k,v) VALUES(?,?)",
                    [(row + j, PAYLOAD) for j in range(batch)],
                )
                conn.execute("COMMIT")
                lat.append(time.perf_counter_ns() - t0)
                row += batch
            total_rows = row
        t_wall = (time.perf_counter_ns() - t_wall0) / 1e9
        ncommits = len(lat)
        actual = {
            "journal_mode": conn.execute("PRAGMA journal_mode").fetchone()[0],
            "synchronous": conn.execute("PRAGMA synchronous").fetchone()[0],
            "page_size": conn.execute("PRAGMA page_size").fetchone()[0],
            "locking_mode": conn.execute("PRAGMA locking_mode").fetchone()[0],
        }
        if vfs:
            after = json.loads(conn.execute("SELECT netvfs_stats()").fetchone()[0])
            delta = {k: after["cnt"][k] - before["cnt"][k] for k in after["cnt"]}
        else:
            delta = None
        lat_ms = sorted(x / 1e6 for x in lat)
        return {
            "name": name, "vfs": vfs or "unix(default)",
            "requested": {"journal": journal, "sync": sync, "exclusive": exclusive,
                          "batch": batch, "page_size": page_size, "commits": ncommits},
            "actual": actual, "total_rows": total_rows,
            "wall_s": round(t_wall, 4),
            "tps": round(ncommits / t_wall, 1),
            "rows_per_s": round(total_rows / t_wall, 1),
            "commit_ms": {
                "mean": round(statistics.mean(lat_ms), 3),
                "p50": round(pct(lat_ms, 0.50), 3),
                "p95": round(pct(lat_ms, 0.95), 3),
                "p99": round(pct(lat_ms, 0.99), 3),
                "max": round(lat_ms[-1], 3),
            },
            "stats_delta": delta,
            "stats_per_commit": (
                {k: round(v / ncommits, 2) for k, v in delta.items()} if delta else None),
        }
    except Exception as e:  # noqa
        return {"name": name, "vfs": vfs or "unix(default)",
                "requested": {"journal": journal, "sync": sync, "exclusive": exclusive,
                              "batch": batch, "page_size": page_size},
                "error": repr(e)}
    finally:
        if conn is not None:
            try:
                conn.close()
            except Exception:
                pass


def cmd_single():
    ensure_vfs()
    specs = [
        ("nfs_delete_full_auto", "netvfs", "DELETE", "FULL", 0, 1, None, 100),
        ("nfs_delete_normal_auto", "netvfs", "DELETE", "NORMAL", 0, 1, None, 100),
        ("nfs_persist_full_auto", "netvfs", "PERSIST", "FULL", 0, 1, None, 100),
        ("nfs_persist_normal_auto", "netvfs", "PERSIST", "NORMAL", 0, 1, None, 100),
        ("nfs_persist_full_excl_auto", "netvfs", "PERSIST", "FULL", 1, 1, None, 100),
        ("nfs_delete_full_excl_auto", "netvfs", "DELETE", "FULL", 1, 1, None, 100),
        ("nfs_delete_full_batch100", "netvfs", "DELETE", "FULL", 0, 100, None, 60),
        ("nfs_persist_full_excl_batch100", "netvfs", "PERSIST", "FULL", 1, 100, None, 60),
        ("nfs_wal_normal_auto", "netvfs", "WAL", "NORMAL", 0, 1, None, 100),
        ("nfs_wal_full_auto", "netvfs", "WAL", "FULL", 0, 1, None, 100),
        ("nfs_wal_normal_excl_auto", "netvfs", "WAL", "NORMAL", 1, 1, None, 100),
        ("nfs_wal_normal_excl_batch100", "netvfs", "WAL", "NORMAL", 1, 100, None, 60),
        ("nfs_persist_full_excl_auto_ps64k", "netvfs", "PERSIST", "FULL", 1, 1, 65536, 100),
        ("nfs_persist_full_excl_batch100_ps64k", "netvfs", "PERSIST", "FULL", 1, 100, 65536, 60),
        ("unix_delete_full_auto", None, "DELETE", "FULL", 0, 1, None, 100),
        ("unix_delete_full_batch100", None, "DELETE", "FULL", 0, 100, None, 60),
        ("unix_wal_normal_auto", None, "WAL", "NORMAL", 0, 1, None, 100),
    ]
    out = []
    for s in specs:
        r = run_single(*s)
        out.append(r)
        if "error" in r:
            print(f"{r['name']:42s} ERROR {r['error']}", flush=True)
        else:
            print(f"{r['name']:42s} tps={r['tps']:9.1f} p50={r['commit_ms']['p50']:7.2f}ms "
                  f"p99={r['commit_ms']['p99']:7.2f}ms jm={r['actual']['journal_mode']}",
                  flush=True)
    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, "nfs_single.json"), "w") as f:
        json.dump(out, f, indent=2)
    print("wrote nfs_single.json")


def timeit(fn, n=100):
    ts = []
    for _ in range(n):
        t0 = time.perf_counter_ns()
        fn()
        ts.append((time.perf_counter_ns() - t0) / 1e6)
    ts.sort()
    return {"p50_ms": round(pct(ts, 0.5), 3), "p95_ms": round(pct(ts, 0.95), 3),
            "mean_ms": round(statistics.mean(ts), 3)}


def cmd_raw():
    d = os.path.join(BASE, "raw")
    fresh_dir(d)
    p = os.path.join(d, "bench.bin")
    fd = os.open(p, os.O_CREAT | os.O_TRUNC | os.O_RDWR, 0o600)
    os.pwrite(fd, b"x" * 4096, 0)
    os.fsync(fd)
    libc = ctypes.CDLL("libc.so.6", use_errno=True)
    libc.syncfs.argtypes = [ctypes.c_int]
    libc.syncfs.restype = ctypes.c_int
    res = {}

    def w4():
        os.pwrite(fd, b"x" * 4096, 0)

    res["fsync_4k"] = timeit(lambda: (w4(), os.fsync(fd)), 100)
    res["fdatasync_4k"] = timeit(lambda: (w4(), os.fdatasync(fd)), 100)
    res["syncfs"] = timeit(lambda: (w4(), libc.syncfs(fd)), 100)

    def create_cycle():
        q = os.path.join(d, "tmpfile")
        f = os.open(q, os.O_CREAT | os.O_TRUNC | os.O_RDWR, 0o600)
        os.pwrite(f, b"y" * 4096, 0)
        os.fsync(f)
        os.close(f)
        os.unlink(q)

    res["create_4k_fsync_unlink"] = timeit(create_cycle, 60)
    os.close(fd)
    os.unlink(p)
    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, "nfs_raw.json"), "w") as f:
        json.dump(res, f, indent=2)
    print(json.dumps(res, indent=2))


def cmd_multi():
    ensure_vfs()
    threads = 8
    commits_per_thread = 80
    specs = [
        ("nfs_multi_persist_full_g0", "PERSIST", "FULL", 0),
        ("nfs_multi_persist_full_g1", "PERSIST", "FULL", 1),
        ("nfs_multi_delete_full_g0", "DELETE", "FULL", 0),
        ("nfs_multi_delete_full_g1", "DELETE", "FULL", 1),
        ("nfs_multi_wal_normal_g0", "WAL", "NORMAL", 0),
        ("nfs_multi_wal_normal_g1", "WAL", "NORMAL", 1),
    ]
    out = []
    for name, journal, sync, group in specs:
        d = os.path.join(BASE, "multi", name)
        fresh_dir(d)
        dbs = []
        init_err = None
        try:
            for i in range(threads):
                p = os.path.join(d, f"agent{i}.db")
                c = sqlite3.connect(p, timeout=60)
                c.execute(f"PRAGMA journal_mode={journal}")
                c.execute(f"PRAGMA synchronous={sync}")
                c.execute("CREATE TABLE kv(id INTEGER PRIMARY KEY, k TEXT, v BLOB)")
                c.commit()
                c.close()
                dbs.append(p)
        except Exception as e:  # noqa
            init_err = repr(e)
        if init_err:
            out.append({"name": name, "error": init_err})
            print(f"{name:32s} ERROR {init_err}", flush=True)
            continue

        boot = sqlite3.connect(":memory:")
        boot.enable_load_extension(True)
        boot.load_extension(SO)
        cfg = dict(ZERO_CFG, group=group)
        set_cfg(boot, cfg)
        boot.execute("SELECT netvfs_reset()").fetchone()
        before = json.loads(boot.execute("SELECT netvfs_stats()").fetchone()[0])

        barrier = threading.Barrier(threads + 1)
        lats = [[] for _ in range(threads)]
        errors = []

        def worker(idx):
            conn = None
            try:
                conn = connect(dbs[idx], "netvfs", cfg)
                conn.execute("PRAGMA busy_timeout=60000")
                if journal == "WAL":
                    conn.execute("PRAGMA journal_mode=WAL")
                conn.execute(f"PRAGMA synchronous={sync}")
                conn.execute("PRAGMA temp_store=MEMORY")
                conn.execute("PRAGMA cache_size=-8192")
                barrier.wait()
                for j in range(commits_per_thread):
                    t0 = time.perf_counter_ns()
                    conn.execute("INSERT INTO kv(k,v) VALUES(?,?)", (j, PAYLOAD))
                    lats[idx].append((time.perf_counter_ns() - t0) / 1e6)
            except Exception as e:  # noqa
                errors.append(f"{idx}:{e!r}")
                try:
                    barrier.wait()
                except Exception:
                    pass
            finally:
                if conn is not None:
                    try:
                        conn.close()
                    except Exception:
                        pass

        ths = [threading.Thread(target=worker, args=(i,)) for i in range(threads)]
        for t in ths:
            t.start()
        barrier.wait()
        t0 = time.perf_counter()
        for t in ths:
            t.join()
        wall = time.perf_counter() - t0

        after = json.loads(boot.execute("SELECT netvfs_stats()").fetchone()[0])
        delta = {k: after["cnt"][k] - before["cnt"][k] for k in after["cnt"]}
        boot.close()
        all_lat = sorted(x for l in lats for x in l)
        ncommits = sum(len(l) for l in lats)
        res = {
            "name": name, "journal": journal, "sync": sync, "group": group,
            "threads": threads, "commits_per_thread": commits_per_thread,
            "total_commits": ncommits, "wall_s": round(wall, 4),
            "tps": round(ncommits / wall, 1) if wall > 0 else 0,
            "commit_ms": {
                "mean": round(statistics.mean(all_lat), 3) if all_lat else 0,
                "p50": round(pct(all_lat, 0.50), 3),
                "p95": round(pct(all_lat, 0.95), 3),
                "p99": round(pct(all_lat, 0.99), 3),
                "max": round(all_lat[-1], 3) if all_lat else 0,
            },
            "stats_delta": delta,
            "stats_per_commit": {k: round(v / ncommits, 3) for k, v in delta.items()},
            "underlying_sync_per_commit": round(
                (delta["sync_fsync"] + delta["sync_syncfs"]) / ncommits, 3),
            "errors": errors,
        }
        out.append(res)
        print(f"{name:32s} tps={res['tps']:9.1f} p50={res['commit_ms']['p50']:7.2f}ms "
              f"sync/commit={res['underlying_sync_per_commit']:.2f} "
              f"errors={len(errors)}", flush=True)
    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, "nfs_multi.json"), "w") as f:
        json.dump(out, f, indent=2)
    print("wrote nfs_multi.json")


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else "single"
    {"single": cmd_single, "raw": cmd_raw, "multi": cmd_multi}[cmd]()
