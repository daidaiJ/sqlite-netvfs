#!/usr/bin/env python3
"""kill -9 crash-recovery matrix with the database on a real NFSv4.2 mount."""
import json
import os
import random
import shutil
import sqlite3
import subprocess
import sys
import threading
import time

SO = os.environ.get("NETVFS_SO", "/work/netvfs.so")
BASE = os.environ.get("NFS_CRASH_BASE", os.path.join(os.environ.get("NFS_BASE", "/mnt/nfs"), "crash"))
RESULTS = os.environ.get("NETVFS_RESULTS", "/work/results")
PAYLOAD = b"y" * 256

MODES = [
    # name, journal, sync, excl, group, vfs
    ("nfs_delete_full", "DELETE", "FULL", 0, 0, None),
    ("nfs_persist_full", "PERSIST", "FULL", 0, 0, None),
    ("nfs_persist_full_excl", "PERSIST", "FULL", 1, 0, None),
    ("nfs_wal_normal", "WAL", "NORMAL", 0, 0, None),
    ("nfs_wal_full", "WAL", "FULL", 0, 0, None),
    ("nfs_persist_full_group", "PERSIST", "FULL", 0, 1, "netvfs"),
    ("nfs_wal_normal_group", "WAL", "NORMAL", 0, 1, "netvfs"),
]


def child_main(args):
    db, journal, sync, excl, group, vfs, start_id = args
    start_id = int(start_id)
    if vfs:
        boot = sqlite3.connect(":memory:")
        boot.enable_load_extension(True)
        boot.load_extension(SO)
        boot.close()
        conn = sqlite3.connect(f"file:{db}?vfs={vfs}", uri=True, timeout=60)
        conn.enable_load_extension(True)
        conn.load_extension(SO)
        conn.enable_load_extension(False)
        for k, v in [("sync_us", 0), ("meta_us", 0), ("write_us", 0),
                     ("lock_us", 0), ("window_us", 500),
                     ("group", int(group)), ("serialize", 0)]:
            conn.execute("SELECT netvfs_config(?, ?)", (k, v)).fetchone()
    else:
        conn = sqlite3.connect(db, timeout=60)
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


def run_mode(name, journal, sync, excl, group, vfs, rounds=4):
    d = os.path.join(BASE, name)
    if os.path.isdir(d):
        shutil.rmtree(d)
    os.makedirs(d, exist_ok=True)
    db = os.path.join(d, "crash.db")
    next_id = 1
    results = []
    for r in range(rounds):
        proc = subprocess.Popen(
            [sys.executable, os.path.abspath(__file__), "child", db, journal,
             sync, str(excl), str(group), vfs or "unix", str(next_id)],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
        )
        last_ack = [next_id - 1]

        def reader():
            for line in proc.stdout:
                if line.startswith("ACK "):
                    last_ack[0] = int(line.split()[1])

        th = threading.Thread(target=reader, daemon=True)
        th.start()
        time.sleep(random.uniform(0.25, 0.5))
        proc.kill()
        try:
            proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            proc.kill()
        th.join(timeout=3)
        err = proc.stderr.read()
        acked = last_ack[0]
        try:
            c = sqlite3.connect(db, timeout=30)
            integrity = [x[0] for x in c.execute("PRAGMA integrity_check").fetchall()]
            cnt, mx = c.execute("SELECT count(*), coalesce(max(id),0) FROM kv").fetchone()
            c.close()
        except Exception as e:  # noqa
            integrity = [f"open_error:{e}"]
            cnt, mx = 0, 0
        ok = (integrity == ["ok"] and cnt == mx and mx >= acked
              and mx <= acked + 1)
        results.append({"round": r, "acked": acked, "rows": cnt, "max_id": mx,
                        "integrity": integrity, "pass": ok,
                        "stderr_tail": err[-200:] if err else ""})
        next_id = mx + 1
    passed = sum(1 for x in results if x["pass"])
    return {"name": name, "journal": journal, "sync": sync, "exclusive": excl,
            "group": group, "vfs": vfs or "unix", "rounds": rounds,
            "passed": passed, "failed": rounds - passed, "details": results}


def main():
    os.makedirs(RESULTS, exist_ok=True)
    all_res = []
    for m in MODES:
        r = run_mode(*m)
        all_res.append(r)
        print(f"{m[0]:26s} passed={r['passed']}/{r['rounds']} "
              f"rows_last={r['details'][-1]['rows']}", flush=True)
    with open(os.path.join(RESULTS, "nfs_crash.json"), "w") as f:
        json.dump(all_res, f, indent=2)
    print("wrote nfs_crash.json")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "child":
        child_main(sys.argv[2:])
    else:
        main()
