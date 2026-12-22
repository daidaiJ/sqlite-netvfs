"""Small loader/helper for the netvfs.so SQLite VFS extension.

The extension wraps the stock "unix" VFS and adds:
  * optional latency injection (for staging benchmarks),
  * VFS operation/byte counters (netvfs_stats / netvfs_reset),
  * optional syncfs() group commit across databases in one process.
"""
from __future__ import annotations

import json
import os
import sqlite3

DEFAULT_SO = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "netvfs.so"
)

ZERO_CFG = {
    "sync_us": 0,
    "meta_us": 0,
    "write_us": 0,
    "lock_us": 0,
    "window_us": 500,
    "group": 0,
    "serialize": 0,
}

# Starting pragmas per deployment pattern. Validate on the target storage.
PRAGMA_PRESETS = {
    "local_hot": [
        "PRAGMA journal_mode=WAL",
        "PRAGMA synchronous=NORMAL",
        "PRAGMA busy_timeout=30000",
        "PRAGMA temp_store=MEMORY",
        "PRAGMA cache_size=-65536",
    ],
    "rwo_block": [
        "PRAGMA journal_mode=WAL",
        "PRAGMA synchronous=NORMAL",
        "PRAGMA busy_timeout=30000",
        "PRAGMA temp_store=MEMORY",
        "PRAGMA cache_size=-65536",
    ],
    "rwx_nfs_single_writer": [
        "PRAGMA journal_mode=PERSIST",
        "PRAGMA synchronous=FULL",
        "PRAGMA busy_timeout=30000",
        "PRAGMA temp_store=MEMORY",
        "PRAGMA cache_size=-65536",
    ],
}


def ensure_vfs(so_path: str = DEFAULT_SO) -> None:
    """Register the netvfs VFS once per process.

    netvfs.so is linked with -Wl,-z,nodelete, so the VFS stays valid after
    this bootstrap connection is closed.
    """
    boot = sqlite3.connect(":memory:")
    try:
        boot.enable_load_extension(True)
        boot.load_extension(so_path)
    finally:
        boot.close()


def configure(conn: sqlite3.Connection, **cfg) -> None:
    """Set process-global netvfs config keys through the connection."""
    for key, value in cfg.items():
        conn.execute("SELECT netvfs_config(?, ?)", (key, int(value))).fetchone()


def connect(
    db_path: str,
    so_path: str = DEFAULT_SO,
    preset: str | None = None,
    cfg: dict | None = None,
    isolation_level: str | None = None,
) -> sqlite3.Connection:
    """Open a database through netvfs.

    isolation_level=None gives true autocommit; use explicit BEGIN/COMMIT for
    batched writes.
    """
    ensure_vfs(so_path)
    conn = sqlite3.connect(f"file:{db_path}?vfs=netvfs", uri=True, timeout=60)
    conn.enable_load_extension(True)
    conn.load_extension(so_path)
    conn.enable_load_extension(False)
    conn.isolation_level = isolation_level
    configure(conn, **(cfg or ZERO_CFG))
    if preset:
        for stmt in PRAGMA_PRESETS[preset]:
            conn.execute(stmt)
    return conn


def stats(conn: sqlite3.Connection) -> dict:
    return json.loads(conn.execute("SELECT netvfs_stats()").fetchone()[0])


def reset_stats(conn: sqlite3.Connection) -> None:
    conn.execute("SELECT netvfs_reset()").fetchone()
