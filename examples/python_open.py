#!/usr/bin/env python3
"""Open a SQLite database through netvfs.so and print per-transaction counters.

Run from the repository root after `make` (or use the prebuilt netvfs.so):

    python3 examples/python_open.py /tmp/demo.db
"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(ROOT, "python"))
import sqlite_netvfs as nv  # noqa: E402

DB = sys.argv[1] if len(sys.argv) > 1 else "/tmp/netvfs-demo.db"
SO = os.environ.get("NETVFS_SO", os.path.join(ROOT, "netvfs.so"))

conn = nv.connect(DB, SO, preset="rwx_nfs_single_writer")
conn.execute("CREATE TABLE IF NOT EXISTS kv(id INTEGER PRIMARY KEY, v BLOB)")
nv.reset_stats(conn)
for i in range(100):
    conn.execute("INSERT OR REPLACE INTO kv(id, v) VALUES(?, ?)", (i, b"x" * 256))
stats = nv.stats(conn)
cnt = stats["cnt"]
print("rows:", conn.execute("SELECT count(*) FROM kv").fetchone()[0])
print("integrity:", conn.execute("PRAGMA integrity_check").fetchone()[0])
print("writes:", cnt["writes"], "syncs/100 txns:", cnt["syncs"], "bytes:", cnt["write_bytes"])
conn.close()
