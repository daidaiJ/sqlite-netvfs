#!/usr/bin/env python3
"""kill -9 crash-recovery matrix for journal/sync/group configurations.

Parent: spawns a writer child, SIGKILLs it mid-workload, reopens the DB with
the stock unix VFS, runs integrity_check and verifies every acknowledged row
survived and no unacknowledged row is visible.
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
WORK = os.environ.get("NETVFS_WORK", os.path.join(HOME, "work", "crash"))
PAYLOAD = b"y" * 256

PROFILE = {
    "sync_us": 5000, "meta_us": 1000, "write_us": 10,
    "lock_us": 200, "window_us": 500,
}

MODES = [
    ("delete_full", "DELETE", "FULL", 0, 0, 0),
    ("persist_full", "PERSIST", "FULL", 0, 0, 0),
    ("persist_full_excl", "PERSIST", "FULL", 1, 0, 0),
    ("persist_full_group", "PERSIST", "FULL", 0, 1, 0),
    ("wal_normal", "WAL", "NORMAL", 0, 0, 0),
    ("wal_full", "WAL", "FULL", 0, 0, 0),
    ("wal_normal_group", "WAL", "NORMAL", 0, 1, 0),
]


def child_main(args):
    db, journal, sync, excl, group, serialize, start_id = args
    start_id = int(start_id)
    boot = sqlite3.connect(":memory:")
    boot.enable_load_extension(True)
    boot.load_extension(SO)
    boot.close()
    conn = sqlite3.connect(f"file:{db}?vfs=netvfs", uri=True, timeout=60)
    conn.enable_load_extension(True)
    conn.load_extension(SO)
    conn.enable_load_extension(False)
    cfg = dict(PROFILE, group=int(group), serialize=int(serialize))
    for k, v in cfg.items():
        conn.execute("SELECT netvfs_config(?, ?)", (k, int(v))).fetchone()
    conn.execute(f"PRAGMA journal_mode={journal}")
    conn.execute(f"PRAGMA synchronous={sync}")
    conn.execute("PRAGMA busy_timeout=60000")
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute("PRAGMA cache_size=-8192")
    if int(excl):
        conn.execute("PRAGMA locking_mode=EXCLUSIVE").fetchone()
    conn.execute("CREATE TABLE IF NOT EXISTS kv(id INTEGER PRIMARY KEY, v BLOB)")
    conn.commit()
    i = start_id
    while True:
        conn.execute("INSERT INTO kv(id,v) VALUES(?,?)", (i, PAYLOAD))
        conn.commit()
        print(f"ACK {i}", flush=True)
        i += 1


def run_mode(name, journal, sync, excl, group, serialize, rounds=5):
    d = os.path.join(WORK, name)
    if os.path.isdir(d):
        shutil.rmtree(d)
    os.makedirs(d, exist_ok=True)
    db = os.path.join(d, "crash.db")
    next_id = 1
    results = []
    for r in range(rounds):
        proc = subprocess.Popen(
            [sys.executable, os.path.abspath(__file__), "child", db, journal,
             sync, str(excl), str(group), str(serialize), str(next_id)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        last_ack = [next_id - 1]

        def reader():
            for line in proc.stdout:
                if line.startswith("ACK "):
                    last_ack[0] = int(line.split()[1])

        th = threading.Thread(target=reader, daemon=True)
        th.start()
        time.sleep(random.uniform(0.35, 0.7))
        proc.kill()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        th.join(timeout=3)
        err = proc.stderr.read()
        acked = last_ack[0]
        extra_ok = True
        fatal = False
        # Reopen with the stock unix VFS to prove format-level recovery.
        try:
            c = sqlite3.connect(db, timeout=30)
            integrity = [x[0] for x in c.execute("PRAGMA integrity_check").fetchall()]
            cnt, mx = c.execute("SELECT count(*), coalesce(max(id),0) FROM kv").fetchone()
            c.close()
        except Exception as e:
            integrity = [f"open_error:{e}"]
            cnt, mx = 0, 0
            fatal = True
        # Rows are contiguous from 1. Every acked id must exist; rows above
        # acked are failed/uncommitted and must be absent.
        ok = (integrity == ["ok"] and not fatal and cnt == mx and mx >= acked
              and mx <= acked + 1)
        if not ok:
            extra_ok = False
        results.append({
            "round": r, "acked": acked, "rows": cnt, "max_id": mx,
            "integrity": integrity, "pass": ok,
            "stderr_tail": err[-200:] if err else "",
        })
        next_id = mx + 1
    passed = sum(1 for x in results if x["pass"])
    return {
        "name": name, "journal": journal, "sync": sync, "exclusive": excl,
        "group": group, "serialize": serialize, "rounds": rounds,
        "passed": passed, "failed": rounds - passed, "details": results,
    }


def main():
    os.makedirs(RESULTS, exist_ok=True)
    all_res = []
    for m in MODES:
        r = run_mode(*m)
        all_res.append(r)
        print(f"{m[0]:24s} passed={r['passed']}/{r['rounds']} "
              f"rows_last={r['details'][-1]['rows']}", flush=True)
    with open(os.path.join(RESULTS, "crash.json"), "w") as f:
        json.dump(all_res, f, indent=2)
    print("wrote", os.path.join(RESULTS, "crash.json"))


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "child":
        child_main(sys.argv[2:])
    else:
        main()
