#!/usr/bin/env python3
"""Shared Linux filesystem/type classification for the OpenClaw PVC tools."""
from __future__ import annotations

import os
import subprocess

SHARED_FS_PREFIXES = (
    "nfs", "cifs", "smb", "smb2", "smb3", "9p", "virtiofs",
    "ceph", "gluster", "fuse.glusterfs", "fuse.ceph",
)


def _unescape_mount(path: str) -> str:
    return (path.replace("\\040", " ").replace("\\011", "\t")
                .replace("\\012", "\n").replace("\\134", "\\"))


def detect_fs(path: str) -> str:
    """Return the fstype for the filesystem containing path.

    Uses /proc/self/mountinfo (longest mountpoint prefix), then falls back to
    `stat -f -c %T`. Returns "unknown" when neither is available.
    """
    target = os.path.realpath(path if os.path.exists(path) else (os.path.dirname(path) or "."))
    best_mp = -1
    best_fs = None
    try:
        with open("/proc/self/mountinfo", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                if " - " not in line:
                    continue
                left, right = line.split(" - ", 1)
                parts = left.split()
                if len(parts) < 5:
                    continue
                mp = _unescape_mount(parts[4])
                fstype = right.split()[0]
                if target == mp or target.startswith(mp.rstrip("/") + "/"):
                    if len(mp) > best_mp:
                        best_mp = len(mp)
                        best_fs = fstype
    except OSError:
        pass
    if best_fs:
        return best_fs
    try:
        out = subprocess.check_output(
            ["stat", "-f", "-c", "%T", target], stderr=subprocess.DEVNULL
        ).decode().strip()
        if out:
            return out
    except Exception:
        pass
    return "unknown"


def classify(fstype: str) -> str:
    f = fstype.lower()
    if "sshfs" in f:
        return "unsupported"
    if any(f.startswith(p) for p in SHARED_FS_PREFIXES):
        return "shared_network"
    return "local"


def recommendation(fstype: str) -> dict:
    kind = classify(fstype)
    if kind == "unsupported":
        return {
            "kind": kind,
            "recommended_journal_mode": None,
            "advice": "SSHFS/FUSE SSHFS is refused by OpenClaw and unsafe for SQLite; use local-hot + snapshot or a supported PVC.",
        }
    if kind == "shared_network":
        return {
            "kind": kind,
            "recommended_journal_mode": "persist",
            "advice": (
                "Single writer only. OpenClaw defaults to DELETE on network filesystems; "
                "measured NFSv4.2 data shows PERSIST is ~1.5x faster than DELETE. "
                "Keep synchronous=FULL, batch transactions, never use WAL here. "
                "Preferred alternative: local hot DB + snapshot to the PVC."
            ),
        }
    return {
        "kind": kind,
        "recommended_journal_mode": "wal",
        "advice": "Local filesystem: WAL + synchronous=NORMAL (or FULL) with single writer is appropriate.",
    }
