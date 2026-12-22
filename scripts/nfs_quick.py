#!/usr/bin/env python3
"""Quick real-NFS subset benchmark used for mount-option comparison (H14)."""
import json
import os
import shutil
import sqlite3
import statistics
import sys
import time

SO = os.environ.get("NETVFS_SO", "/work/netvfs.so")
BASE = os.environ.get("NFS_BASE", "/mnt/nfs")
RESULTS = os.environ.get("NETVFS_RESULTS", "/work/results")
PAYLOAD = b"q" * 256

SCENARIOS = [
    # name, journal, sync, excl, batch, commits
    ("delete_full_auto", "DELETE", "FULL", 0, 1, 60),
    ("persist_full_excl_auto", "PERSIST", "FULL", 1, 1, 60),
    ("delete_full_batch100", "DELETE", "FULL", 0, 100, 30),
    ("wal_normal_auto", "WAL", "NORMAL", 0, 1, 60),
]


def pct(vals, p):
    if not vals:
        return 0.0
    k = (len(vals) - 1) * p
    f = int(k)
    c = min(f + 1, len(vals) - 1)
    return vals[f] + (vals[c] - vals[f]) * (k - f)


def one(label, name, journal, sync, excl, batch, commits, rep):
    boot = sqlite3.connect(":memory:")
    boot.enable_load_extension(True)
    boot.load_extension(SO)
    boot.close()
    d = os.path.join(BASE, "quick", f"{label}-{name}-{rep}")
    if os.path.isdir(d):
        shutil.rmtree(d)
    os.makedirs(d, exist_ok=True)
    db = os.path.join(d, "bench.db")
    c = sqlite3.connect(f"file:{db}?vfs=netvfs", uri=True, timeout=60)
    c.enable_load_extension(True)
    c.load_extension(SO)
    c.enable_load_extension(False)
    c.isolation_level = None
    for k, v in [("sync_us", 0), ("meta_us", 0), ("write_us", 0),
                 ("lock_us", 0), ("group", 0), ("serialize", 0)]:
        c.execute("SELECT netvfs_config(?, ?)", (k, v)).fetchone()
    try:
        c.execute(f"PRAGMA journal_mode={journal}")
        c.execute(f"PRAGMA synchronous={sync}")
        c.execute("PRAGMA busy_timeout=30000")
        c.execute("PRAGMA temp_store=MEMORY")
        c.execute("PRAGMA cache_size=-65536")
        if excl:
            c.execute("PRAGMA locking_mode=EXCLUSIVE").fetchone()
        c.execute("CREATE TABLE kv(id INTEGER PRIMARY KEY, k TEXT, v BLOB)")
        if excl:
            c.execute("INSERT INTO kv(k,v) VALUES(?,?)", (-1, PAYLOAD))
        c.execute("SELECT netvfs_reset()").fetchone()
        before = json.loads(c.execute("SELECT netvfs_stats()").fetchone()[0])
        lat = []
        row = 0
        t0 = time.perf_counter_ns()
        if batch <= 1:
            for i in range(commits):
                s = time.perf_counter_ns()
                c.execute("INSERT INTO kv(k,v) VALUES(?,?)", (i, PAYLOAD))
                lat.append((time.perf_counter_ns() - s) / 1e6)
        else:
            for b in range(commits):
                s = time.perf_counter_ns()
                c.execute("BEGIN IMMEDIATE")
                c.executemany("INSERT INTO kv(k,v) VALUES(?,?)",
                              [(row + j, PAYLOAD) for j in range(batch)])
                c.execute("COMMIT")
                lat.append((time.perf_counter_ns() - s) / 1e6)
                row += batch
        wall = (time.perf_counter_ns() - t0) / 1e9
        after = json.loads(c.execute("SELECT netvfs_stats()").fetchone()[0])
        delta = {k: after["cnt"][k] - before["cnt"][k] for k in after["cnt"]}
        n = len(lat)
        lat.sort()
        return {
            "scenario": name, "rep": rep, "journal": journal, "sync": sync,
            "exclusive": excl, "batch": batch,
            "tps": round(n / wall, 1),
            "rows_per_s": round((n * batch) / wall, 1),
            "p50_ms": round(pct(lat, 0.5), 3),
            "p95_ms": round(pct(lat, 0.95), 3),
            "syncs_per_commit": round(delta["syncs"] / n, 2),
            "fsync_per_commit": round(delta["sync_fsync"] / n, 2),
        }
    except Exception as e:  # noqa
        return {"scenario": name, "rep": rep, "error": repr(e)}
    finally:
        try:
            c.close()
        except Exception:
            pass


def main():
    label = sys.argv[1] if len(sys.argv) > 1 else "default"
    reps = int(sys.argv[2]) if len(sys.argv) > 2 else 1
    mounts = [l.strip() for l in open("/proc/mounts") if f" {BASE} " in l]
    res = []
    for (name, journal, sync, excl, batch, commits) in SCENARIOS:
        for r in range(reps):
            x = one(label, name, journal, sync, excl, batch, commits, r)
            res.append(x)
            if "error" in x:
                print(f"{label:10s} {name:24s} rep{r} ERROR {x['error']}", flush=True)
            else:
                print(f"{label:10s} {name:24s} rep{r} tps={x['tps']:9.1f} "
                      f"p50={x['p50_ms']:7.2f}ms sync/commit={x['syncs_per_commit']}",
                      flush=True)
    summary = {}
    for (name, *_rest) in SCENARIOS:
        vals = [x for x in res if x.get("scenario") == name and "error" not in x]
        if vals:
            summary[name] = {
                "reps": len(vals),
                "tps_median": round(statistics.median(x["tps"] for x in vals), 1),
                "p50_ms_median": round(statistics.median(x["p50_ms"] for x in vals), 3),
                "rows_per_s_median": round(
                    statistics.median(x["rows_per_s"] for x in vals), 1),
            }
        else:
            summary[name] = {"reps": 0, "errors": [x.get("error") for x in res
                                                   if x.get("scenario") == name]}
    out = {"label": label, "mounts": mounts, "reps": res, "summary": summary}
    os.makedirs(RESULTS, exist_ok=True)
    with open(os.path.join(RESULTS, f"nfs_quick_{label}.json"), "w") as f:
        json.dump(out, f, indent=2)
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
