#!/usr/bin/env python3
"""kill -9 crash test for multi-DB group-commit (syncfs) mode.

One process, 8 threads, 8 independent SQLite DBs on the same filesystem.
Each thread commits sequentially and prints ACK <db> <id>. The parent kills
the whole process, then verifies every DB with the stock unix VFS.
"""
import json
import os
import random
import shutil
import sqlite3
import subprocess
import sys
import threading
import time

HOME = os.environ.get("NETVFS_HOME", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SO = os.environ.get("NETVFS_SO", os.path.join(HOME, "netvfs.so"))
RESULTS = os.environ.get("NETVFS_RESULTS", os.path.join(HOME, "benchmarks", "results"))
WORK = os.environ.get("NETVFS_WORK", os.path.join(HOME, "work", "crash_multi"))
PAYLOAD = b"m" * 256
THREADS = 8

PROFILE = {
    "sync_us": 5000, "meta_us": 1000, "write_us": 10,
    "lock_us": 200, "window_us": 500,
}

MODES = [
    ("mm_persist_full_nogroup", "PERSIST", "FULL", 0, 0),
    ("mm_persist_full_group", "PERSIST", "FULL", 1, 0),
    ("mm_persist_full_group_s1", "PERSIST", "FULL", 1, 1),
    ("mm_wal_normal_group", "WAL", "NORMAL", 1, 0),
]


def child_main(args):
    dbdir, journal, sync, group, serialize, starts = args
    starts = [int(x) for x in starts.split(",")]
    boot = sqlite3.connect(":memory:")
    boot.enable_load_extension(True)
    boot.load_extension(SO)
    boot.close()
    out_lock = threading.Lock()
    cfg = dict(PROFILE, group=int(group), serialize=int(serialize))

    def worker(idx):
        db = os.path.join(dbdir, f"agent{idx}.db")
        conn = sqlite3.connect(f"file:{db}?vfs=netvfs", uri=True, timeout=60)
        conn.enable_load_extension(True)
        conn.load_extension(SO)
        conn.enable_load_extension(False)
        for k, v in cfg.items():
            conn.execute("SELECT netvfs_config(?, ?)", (k, int(v))).fetchone()
        conn.execute(f"PRAGMA journal_mode={journal}")
        conn.execute(f"PRAGMA synchronous={sync}")
        conn.execute("PRAGMA busy_timeout=60000")
        conn.execute("PRAGMA temp_store=MEMORY")
        conn.execute("PRAGMA cache_size=-8192")
        conn.execute("CREATE TABLE IF NOT EXISTS kv(id INTEGER PRIMARY KEY, v BLOB)")
        conn.commit()
        i = starts[idx]
        while True:
            conn.execute("INSERT INTO kv(id,v) VALUES(?,?)", (i, PAYLOAD))
            conn.commit()
            with out_lock:
                print(f"ACK {idx} {i}", flush=True)
            i += 1

    ths = [threading.Thread(target=worker, args=(i,), daemon=True)
           for i in range(THREADS)]
    for t in ths:
        t.start()
    for t in ths:
        t.join()


def run_mode(name, journal, sync, group, serialize, rounds=3):
    d = os.path.join(WORK, name)
    if os.path.isdir(d):
        shutil.rmtree(d)
    os.makedirs(d, exist_ok=True)
    starts = [1] * THREADS
    results = []
    for r in range(rounds):
        proc = subprocess.Popen(
            [sys.executable, os.path.abspath(__file__), "child", d, journal,
             sync, str(group), str(serialize), ",".join(map(str, starts))],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        acked = [s - 1 for s in starts]

        def reader():
            for line in proc.stdout:
                if line.startswith("ACK "):
                    _, idx, val = line.split()
                    acked[int(idx)] = int(val)

        th = threading.Thread(target=reader, daemon=True)
        th.start()
        time.sleep(random.uniform(0.7, 1.1))
        proc.kill()
        proc.wait(timeout=10)
        th.join(timeout=3)
        err = proc.stderr.read()
        per_db = []
        ok_all = True
        new_starts = []
        for idx in range(THREADS):
            db = os.path.join(d, f"agent{idx}.db")
            c = sqlite3.connect(db, timeout=30)
            integrity = [x[0] for x in c.execute("PRAGMA integrity_check").fetchall()]
            cnt, mx = c.execute("SELECT count(*), coalesce(max(id),0) FROM kv").fetchone()
            c.close()
            ok = (integrity == ["ok"] and cnt == mx and mx >= acked[idx]
                  and mx <= acked[idx] + 1)
            per_db.append({
                "db": idx, "acked": acked[idx], "rows": cnt, "max_id": mx,
                "integrity": integrity, "pass": ok,
            })
            ok_all = ok_all and ok
            new_starts.append(mx + 1)
        results.append({
            "round": r, "pass": ok_all, "acked": acked,
            "dbs": per_db, "stderr_tail": err[-200:] if err else "",
        })
        starts = new_starts
    passed = sum(1 for x in results if x["pass"])
    return {
        "name": name, "journal": journal, "sync": sync, "group": group,
        "serialize": serialize, "rounds": rounds, "passed": passed,
        "failed": rounds - passed, "details": results,
    }


def main():
    os.makedirs(RESULTS, exist_ok=True)
    all_res = []
    for m in MODES:
        r = run_mode(*m)
        all_res.append(r)
        print(f"{m[0]:28s} passed={r['passed']}/{r['rounds']}", flush=True)
    with open(os.path.join(RESULTS, "crash_multi.json"), "w") as f:
        json.dump(all_res, f, indent=2)
    print("wrote", os.path.join(RESULTS, "crash_multi.json"))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "child":
        child_main(sys.argv[2:])
    else:
        main()
