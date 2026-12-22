#!/usr/bin/env python3
"""Benchmark matrix for the netvfs SQLite VFS extension.

Runs on a single host; network-storage latency is injected by netvfs.so
(sync_us/meta_us/lock_us/write_us). Results are written to JSON.
"""
import json
import os
import shutil
import sqlite3
import statistics
import sys
import threading
import time

HOME = os.environ.get("NETVFS_HOME", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SO = os.environ.get("NETVFS_SO", os.path.join(HOME, "netvfs.so"))
RESULTS = os.environ.get("NETVFS_RESULTS", os.path.join(HOME, "benchmarks", "results"))
WORK = os.environ.get("NETVFS_WORK", os.path.join(HOME, "work", "bench"))
PAYLOAD = b"x" * 256

PROFILE = {
    "sync_us": 5000,
    "meta_us": 1000,
    "write_us": 10,
    "lock_us": 200,
    "window_us": 500,
    "group": 0,
    "serialize": 0,
}


def bootstrap_ext():
    c = sqlite3.connect(":memory:")
    c.enable_load_extension(True)
    c.load_extension(SO)
    c.close()


def set_cfg(conn, cfg):
    for k, v in cfg.items():
        conn.execute("SELECT netvfs_config(?, ?)", (k, int(v))).fetchone()


def connect(dbpath, vfs, cfg):
    if vfs:
        conn = sqlite3.connect(f"file:{dbpath}?vfs={vfs}", uri=True, timeout=60)
        conn.enable_load_extension(True)
        conn.load_extension(SO)
        conn.enable_load_extension(False)
        set_cfg(conn, cfg)
    else:
        conn = sqlite3.connect(dbpath, timeout=60)
    conn.isolation_level = None
    return conn


def pct(sorted_vals, p):
    if not sorted_vals:
        return 0.0
    k = (len(sorted_vals) - 1) * p
    f = int(k)
    c = min(f + 1, len(sorted_vals) - 1)
    return sorted_vals[f] + (sorted_vals[c] - sorted_vals[f]) * (k - f)


def stats_of(conn):
    return json.loads(conn.execute("SELECT netvfs_stats()").fetchone()[0])


def fresh_dir(path):
    if os.path.isdir(path):
        shutil.rmtree(path)
    os.makedirs(path, exist_ok=True)


def run_single(name, vfs, journal, sync, exclusive, batch, page_size, commits,
               cfg, use_uri_only=False):
    d = os.path.join(WORK, name)
    fresh_dir(d)
    db = os.path.join(d, "bench.db")
    conn = connect(db, vfs, cfg)
    try:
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
        conn.commit()
        if vfs:
            conn.execute("SELECT netvfs_reset()").fetchone()
            before = stats_of(conn)
        else:
            before = None
        lat = []
        row = 0
        t_wall0 = time.perf_counter_ns()
        if batch <= 1:
            if exclusive:
                # take the exclusive lock once before timing steady-state commits
                conn.execute("INSERT INTO kv(k,v) VALUES(?,?)", (-1, PAYLOAD))
                conn.commit()
                if vfs:
                    conn.execute("SELECT netvfs_reset()").fetchone()
                    before = stats_of(conn)
                t_wall0 = time.perf_counter_ns()
            for i in range(commits):
                t0 = time.perf_counter_ns()
                conn.execute("INSERT INTO kv(k,v) VALUES(?,?)", (i, PAYLOAD))
                lat.append(time.perf_counter_ns() - t0)
            total_rows = commits + (1 if exclusive else 0)
        else:
            nbatches = commits
            for b in range(nbatches):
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
            after = stats_of(conn)
            delta = {k: after["cnt"][k] - before["cnt"][k] for k in after["cnt"]}
        else:
            delta = None
        lat_ms = sorted(x / 1e6 for x in lat)
        res = {
            "name": name,
            "vfs": vfs or "unix(default)",
            "cfg": cfg if vfs else None,
            "requested": {
                "journal": journal, "sync": sync, "exclusive": exclusive,
                "batch": batch, "page_size": page_size, "commits": ncommits,
            },
            "actual": actual,
            "total_rows": total_rows,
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
                {k: round(v / ncommits, 2) for k, v in delta.items()}
                if delta else None
            ),
        }
        return res
    finally:
        conn.close()


def run_multi(name, cfg, threads=8, commits_per_thread=40, journal="PERSIST",
              sync="FULL"):
    d = os.path.join(WORK, name)
    fresh_dir(d)
    # create schema for each db up-front with a plain connection (not counted)
    dbs = []
    for i in range(threads):
        p = os.path.join(d, f"agent{i}.db")
        c = sqlite3.connect(p)
        c.execute(f"PRAGMA journal_mode={journal}")
        c.execute(f"PRAGMA synchronous={sync}")
        c.execute("PRAGMA busy_timeout=60000")
        c.execute("CREATE TABLE kv(id INTEGER PRIMARY KEY, k TEXT, v BLOB)")
        c.commit()
        c.close()
        dbs.append(p)

    # configure globals on a bootstrap connection
    boot = sqlite3.connect(":memory:")
    boot.enable_load_extension(True)
    boot.load_extension(SO)
    set_cfg(boot, cfg)
    boot.execute("SELECT netvfs_reset()").fetchone()
    before = json.loads(boot.execute("SELECT netvfs_stats()").fetchone()[0])

    barrier = threading.Barrier(threads + 1)
    lats = [[] for _ in range(threads)]
    errors = []

    def worker(idx):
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
            conn.close()
        except Exception as e:  # noqa
            errors.append(repr(e))
            try:
                barrier.wait()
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
    return {
        "name": name,
        "cfg": cfg,
        "journal": journal,
        "sync": sync,
        "threads": threads,
        "commits_per_thread": commits_per_thread,
        "total_commits": ncommits,
        "wall_s": round(wall, 4),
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


def main():
    os.makedirs(RESULTS, exist_ok=True)
    bootstrap_ext()
    base = dict(PROFILE)

    single_specs = [
        # name, vfs, journal, sync, excl, batch, page_size, commits
        ("local_wal_normal_auto", None, "WAL", "NORMAL", 0, 1, None, 300),
        ("local_delete_full_auto", None, "DELETE", "FULL", 0, 1, None, 300),
        ("local_wal_normal_batch100", None, "WAL", "NORMAL", 0, 100, None, 60),
        ("net_delete_full_auto", "netvfs", "DELETE", "FULL", 0, 1, None, 120),
        ("net_delete_normal_auto", "netvfs", "DELETE", "NORMAL", 0, 1, None, 120),
        ("net_persist_full_auto", "netvfs", "PERSIST", "FULL", 0, 1, None, 120),
        ("net_persist_normal_auto", "netvfs", "PERSIST", "NORMAL", 0, 1, None, 120),
        ("net_persist_full_excl_auto", "netvfs", "PERSIST", "FULL", 1, 1, None, 120),
        ("net_delete_full_excl_auto", "netvfs", "DELETE", "FULL", 1, 1, None, 120),
        ("net_delete_full_batch100", "netvfs", "DELETE", "FULL", 0, 100, None, 60),
        ("net_persist_full_excl_batch100", "netvfs", "PERSIST", "FULL", 1, 100, None, 60),
        ("net_wal_normal_auto", "netvfs", "WAL", "NORMAL", 0, 1, None, 120),
        ("net_wal_full_auto", "netvfs", "WAL", "FULL", 0, 1, None, 120),
        ("net_wal_normal_excl_auto", "netvfs", "WAL", "NORMAL", 1, 1, None, 120),
        ("net_wal_normal_excl_batch100", "netvfs", "WAL", "NORMAL", 1, 100, None, 60),
        ("net_persist_full_excl_auto_ps64k", "netvfs", "PERSIST", "FULL", 1, 1, 65536, 120),
        ("net_persist_full_excl_batch100_ps64k", "netvfs", "PERSIST", "FULL", 1, 100, 65536, 60),
    ]
    single = []
    for (name, vfs, jm, sync, excl, batch, ps, commits) in single_specs:
        r = run_single(name, vfs, jm, sync, excl, batch, ps, commits, base)
        single.append(r)
        print(f"{name:42s} tps={r['tps']:8.1f} p50={r['commit_ms']['p50']:8.2f}ms "
              f"p99={r['commit_ms']['p99']:8.2f}ms", flush=True)

    multi_specs = [
        ("multi_persist_full_g0_s0", dict(base, group=0, serialize=0), "PERSIST", "FULL"),
        ("multi_persist_full_g0_s1", dict(base, group=0, serialize=1), "PERSIST", "FULL"),
        ("multi_persist_full_g1_s0", dict(base, group=1, serialize=0), "PERSIST", "FULL"),
        ("multi_persist_full_g1_s1", dict(base, group=1, serialize=1), "PERSIST", "FULL"),
        ("multi_delete_full_g0_s1", dict(base, group=0, serialize=1), "DELETE", "FULL"),
        ("multi_delete_full_g1_s1", dict(base, group=1, serialize=1), "DELETE", "FULL"),
        ("multi_wal_normal_g0_s1", dict(base, group=0, serialize=1), "WAL", "NORMAL"),
        ("multi_wal_normal_g1_s1", dict(base, group=1, serialize=1), "WAL", "NORMAL"),
    ]
    multi = []
    for (name, cfg, jm, sync) in multi_specs:
        r = run_multi(name, cfg, journal=jm, sync=sync)
        multi.append(r)
        print(f"{name:32s} tps={r['tps']:8.1f} p50={r['commit_ms']['p50']:7.2f}ms "
              f"sync/commit={r['underlying_sync_per_commit']:.2f} "
              f"errors={len(r['errors'])}", flush=True)

    env = {
        "python": sys.version.split()[0],
        "sqlite": sqlite3.sqlite_version,
        "host": os.uname().nodename,
        "uname": " ".join(os.uname()),
        "profile": base,
    }
    with open(os.path.join(RESULTS, "bench.json"), "w") as f:
        json.dump({"env": env, "single": single, "multi": multi}, f, indent=2)
    print("wrote", os.path.join(RESULTS, "bench.json"))


if __name__ == "__main__":
    main()
