#!/usr/bin/env python3
"""H10-style check: local hot DB (WAL) + online snapshot publish.

Measures writer throughput without/with periodic snapshots (SQLite backup API
to temp file -> fsync -> atomic rename -> fsync dir) and verifies snapshots.
"""
import json
import os
import shutil
import sqlite3
import threading
import time

HOME = os.environ.get("NETVFS_HOME", os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
RESULTS = os.environ.get("NETVFS_RESULTS", os.path.join(HOME, "benchmarks", "results"))
WORK = os.environ.get("NETVFS_WORK", os.path.join(HOME, "work", "snapshot"))
PAYLOAD = b"z" * 256


def writer_loop(db, stop_evt, state):
    conn = sqlite3.connect(db, timeout=60)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA busy_timeout=60000")
    conn.execute("PRAGMA temp_store=MEMORY")
    conn.execute("CREATE TABLE IF NOT EXISTS kv(id INTEGER PRIMARY KEY, v BLOB)")
    conn.commit()
    i = state["next_id"]
    while not stop_evt.is_set():
        conn.execute("INSERT INTO kv(id,v) VALUES(?,?)", (i, PAYLOAD))
        conn.commit()
        i += 1
        state["commits"] += 1
    state["next_id"] = i
    conn.close()


def snapshot_once(db, out_dir, tag):
    tmp = os.path.join(out_dir, f".tmp-{tag}.db")
    final = os.path.join(out_dir, f"snapshot-{tag}.db")
    t0 = time.perf_counter()
    src = sqlite3.connect(db, timeout=30)
    dst = sqlite3.connect(tmp)
    src.backup(dst)
    dst.commit()
    dst.close()
    src.close()
    fd = os.open(tmp, os.O_RDONLY)
    os.fsync(fd)
    os.close(fd)
    os.replace(tmp, final)
    dfd = os.open(out_dir, os.O_RDONLY)
    os.fsync(dfd)
    os.close(dfd)
    dt = (time.perf_counter() - t0) * 1000
    return dt, final


def phase(with_snapshots, seconds=2.0):
    d = os.path.join(WORK, "local")
    if os.path.isdir(d):
        shutil.rmtree(d)
    os.makedirs(d, exist_ok=True)
    snaps = os.path.join(d, "snapshots")
    os.makedirs(snaps, exist_ok=True)
    db = os.path.join(d, "hot.db")
    conn = sqlite3.connect(db)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("CREATE TABLE kv(id INTEGER PRIMARY KEY, v BLOB)")
    conn.commit()
    conn.close()
    stop = threading.Event()
    state = {"commits": 0, "next_id": 1}
    wt = threading.Thread(target=writer_loop, args=(db, stop, state))
    snap_times = []
    snap_rows = []
    final_snap = [None]

    def snap_loop():
        k = 0
        while not stop.is_set():
            try:
                dt, path = snapshot_once(db, snaps, f"{k:04d}")
                snap_times.append(dt)
                c = sqlite3.connect(path)
                snap_rows.append(c.execute("SELECT count(*) FROM kv").fetchone()[0])
                c.close()
                final_snap[0] = path
                k += 1
            except Exception as e:
                snap_times.append(f"err:{e}")
            stop.wait(0.25)

    wt.start()
    st = None
    if with_snapshots:
        st = threading.Thread(target=snap_loop)
        st.start()
    t0 = time.perf_counter()
    time.sleep(seconds)
    if st:
        stop.set()
        st.join()
    else:
        stop.set()
    dt = time.perf_counter() - t0
    wt.join()
    result = {
        "with_snapshots": with_snapshots,
        "seconds": round(dt, 3),
        "writer_commits": state["commits"],
        "writer_tps": round(state["commits"] / dt, 1),
        "snapshots": len([x for x in snap_times if isinstance(x, float)]),
        "snapshot_ms_mean": round(sum(x for x in snap_times if isinstance(x, float)) /
                                  max(1, len([x for x in snap_times if isinstance(x, float)])), 2),
        "snapshot_ms_max": round(max([x for x in snap_times if isinstance(x, float)] or [0]), 2),
        "snapshot_rows_last": snap_rows[-1] if snap_rows else None,
    }
    if final_snap[0]:
        c = sqlite3.connect(final_snap[0])
        ic = [x[0] for x in c.execute("PRAGMA integrity_check").fetchall()]
        rows = c.execute("SELECT count(*) FROM kv").fetchone()[0]
        c.close()
        result["last_snapshot_integrity"] = ic
        result["last_snapshot_rows"] = rows
        result["last_snapshot_lag_rows"] = state["commits"] - rows
    return result


def main():
    os.makedirs(WORK, exist_ok=True)
    os.makedirs(RESULTS, exist_ok=True)
    res = {
        "no_snapshot": phase(False, 2.0),
        "with_snapshot": phase(True, 2.0),
    }
    with open(os.path.join(RESULTS, "snapshot.json"), "w") as f:
        json.dump(res, f, indent=2)
    print(json.dumps(res, indent=2))


if __name__ == "__main__":
    main()
