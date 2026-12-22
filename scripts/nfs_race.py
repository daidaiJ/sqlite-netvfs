#!/usr/bin/env python3
"""Two-NFS-client race/guard test helpers (run inside different containers)."""
import json
import os
import sqlite3
import sys
import time

SO = os.environ.get("NETVFS_SO", "/work/netvfs.so")
PAYLOAD = b"z" * 256


def init(db, journal, sync, group=0):
    d = os.path.dirname(db)
    os.makedirs(d, exist_ok=True)
    c = sqlite3.connect(db, timeout=60)
    c.execute(f"PRAGMA journal_mode={journal}")
    c.execute(f"PRAGMA synchronous={sync}")
    c.execute("PRAGMA busy_timeout=10000")
    c.execute("CREATE TABLE IF NOT EXISTS kv(id INTEGER PRIMARY KEY, tag TEXT, v BLOB)")
    c.commit()
    actual = c.execute("PRAGMA journal_mode").fetchone()[0]
    c.close()
    print(json.dumps({"role": "init", "db": db, "actual_journal": actual}))


def writer(db, journal, sync, excl, start, end, tag, busy_ms, delay_ms,
           use_group=0):
    if use_group:
        boot = sqlite3.connect(":memory:")
        boot.enable_load_extension(True)
        boot.load_extension(SO)
        boot.close()
        c = sqlite3.connect(f"file:{db}?vfs=netvfs", uri=True, timeout=60)
        c.enable_load_extension(True)
        c.load_extension(SO)
        c.enable_load_extension(False)
        for k, v in [("sync_us", 0), ("meta_us", 0), ("write_us", 0),
                     ("lock_us", 0), ("group", 1), ("serialize", 0),
                     ("window_us", 500)]:
            c.execute("SELECT netvfs_config(?, ?)", (k, v)).fetchone()
    else:
        c = sqlite3.connect(db, timeout=60)
    c.execute("PRAGMA busy_timeout=%d" % int(busy_ms))
    if journal:
        c.execute(f"PRAGMA journal_mode={journal}")
    if sync:
        c.execute(f"PRAGMA synchronous={sync}")
    if int(excl):
        c.execute("PRAGMA locking_mode=EXCLUSIVE").fetchone()
    ok = 0
    errors = []
    for i in range(int(start), int(end) + 1):
        try:
            c.execute("INSERT INTO kv(id,tag,v) VALUES(?,?,?)", (i, tag, PAYLOAD))
            c.execute("COMMIT") if c.in_transaction else None
            ok += 1
        except Exception as e:  # noqa
            errors.append(f"{i}:{type(e).__name__}:{e}")
            try:
                c.execute("ROLLBACK")
            except Exception:
                pass
        if int(delay_ms) > 0:
            time.sleep(int(delay_ms) / 1000.0)
    c.close()
    print(json.dumps({"role": "writer", "tag": tag, "ok": ok,
                      "attempted": int(end) - int(start) + 1,
                      "errors": errors[:10], "n_errors": len(errors)}))


def hold(db, journal, sync, seconds):
    c = sqlite3.connect(db, timeout=60)
    c.execute(f"PRAGMA journal_mode={journal}")
    c.execute(f"PRAGMA synchronous={sync}")
    c.execute("PRAGMA locking_mode=EXCLUSIVE").fetchone()
    c.execute("PRAGMA busy_timeout=10000")
    c.execute("INSERT INTO kv(id,tag,v) VALUES(?,?,?)", (100000, "hold", PAYLOAD))
    c.commit()
    print("READY", flush=True)
    time.sleep(float(seconds))
    c.close()


def check(db, label=""):
    try:
        c = sqlite3.connect(db, timeout=30)
        ic = [x[0] for x in c.execute("PRAGMA integrity_check").fetchall()]
        qc = [x[0] for x in c.execute("PRAGMA quick_check").fetchall()]
        total = c.execute("SELECT count(*) FROM kv").fetchone()[0]
        tags = dict(c.execute("SELECT tag, count(*) FROM kv GROUP BY tag").fetchall())
        c.close()
        print(json.dumps({"role": "check", "label": label, "db": db,
                          "integrity": ic, "quick_check": qc,
                          "rows": total, "tags": tags}))
    except Exception as e:  # noqa
        print(json.dumps({"role": "check", "label": label, "db": db,
                          "error": repr(e)}))


if __name__ == "__main__":
    role = sys.argv[1]
    a = sys.argv[2:]
    try:
        if role == "init":
            init(a[0], a[1], a[2])
        elif role == "writer":
            # db journal sync excl start end tag busy_ms delay_ms [group]
            writer(a[0], a[1], a[2], int(a[3]), a[4], a[5], a[6], int(a[7]),
                   int(a[8]), int(a[9]) if len(a) > 9 else 0)
        elif role == "hold":
            hold(a[0], a[1], a[2], a[3])
        elif role == "check":
            check(a[0], a[1] if len(a) > 1 else "")
    except Exception as exc:  # keep output valid JSON for evidence collection
        out = {"role": role, "fatal": f"{type(exc).__name__}: {exc}"}
        if role == "writer" and len(a) >= 7:
            out.update({"tag": a[6], "ok": 0,
                        "attempted": int(a[5]) - int(a[4]) + 1,
                        "errors": out["fatal"], "n_errors": 0})
        print(json.dumps(out))
        sys.exit(1)
