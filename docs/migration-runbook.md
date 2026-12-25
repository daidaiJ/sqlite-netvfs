# Migration / switch / rollback runbook

**English** | [简体中文](zh-CN/migration-runbook.md)

Use this checklist when changing how SQLite talks to a network-backed PVC, or when moving an existing database between local disk, PVCs, or page sizes. Two cases:

- **Configuration switch**: same database files; change journal/synchronous/locking/extension/batching.
- **Storage migration**: move database files to a new PVC/filesystem (possibly rebuild with a new `page_size`).

Keep a verified backup and a rollback point for both.

## Stage 0 — Preflight

```bash
# Where does the database actually live?
findmnt -T /data/app.db -o TARGET,SOURCE,FSTYPE,OPTIONS
stat -f -c 'f_type=0x%t f_bsize=%S' /data/app.db
mount | grep -Ei 'nfs|cifs|smb|fuse|ceph'

# SQLite version/runtime and extension support (must have ENABLE_LOAD_EXTENSION for netvfs)
python3 - <<'EOF'
import sqlite3
c = sqlite3.connect(":memory:")
print("sqlite", sqlite3.sqlite_version, "load_ext", hasattr(c, "enable_load_extension"))
EOF

# Existing databases: size, journal mode, quick/integrity check, sidecars
python3 examples/openclaw-migration/tools/openclaw_preflight.py /data/app.db --full

# Free space: >= 2x DB size + snapshot retention
df -h /data /backup
```

Record:

- Storage kind and mount options (`vers`, `hard/soft`, `timeo/retrans`, caching, `noac`, `nolock`).
- Single-writer proof: K8s `replicas: 1` + `strategy: Recreate`; no CronJob/doctor/CLI writes at runtime; drain old pod before new one starts.
- Baseline metrics: commit p50/p95/p99, TPS, busy/IO errors, sidecar/journals peak, disk bytes; `netvfs_stats()` per-transaction `syncs`/`opens`/`deletes`/`write_bytes` if instrumented.
- Rollback plan: backup path, sha256, restore commands, allowed maintenance window, acceptance thresholds.

Note: for local-hot + snapshots, size the RPO as snapshot interval + snapshot copy time (measured 250 ms + 43.5 ms mean / 56.6 ms max, ≤307 ms worst observed), not the interval alone.

## Stage 1 — Staging validation

1. Copy a production snapshot to the target filesystem/configuration (see Stage 2 for creating a consistent copy).
2. Verify the extension on the target runtime:
   ```bash
   sha256sum netvfs.so   # expected 5908c528b6854ca769ac15734f08b47b93521d9abcaef0617bdd8795d7fa3bca
   make test
   ```
3. Measure on the target storage, not just with injected latency:
   - `scripts/bench.py` — simulated matrix when no real endpoint is available;
   - `scripts/nfs_bench.py` / `scripts/nfs_quick.py` — run inside an NFS client container with `/mnt/nfs` mounted (see `nfs-lab.md`);
   - `scripts/crash.py`, `scripts/crash_multi.py`, `scripts/nfs_crash.py` — process crash recovery;
   - `scripts/snapshot.py` — local-hot + online snapshot prototype.
4. Pick pragmas/batching from `pvc-guide.md` based on data; record the chosen configuration and expected numbers.
5. For OpenClaw, also run the version-specific checks in `examples/openclaw-migration/README.md` (`openclaw doctor --full-integrity-check`, preflight).

## Stage 2 — Data migration (when moving files/storage)

1. **Quiesce**: stop the application/Gateway and all writers (scale to 0 / stop service; stop CLI/doctor/cron). Confirm no open handles:
   ```bash
   fuser -v /data/app.db /data/app.db-wal /data/app.db-shm 2>/dev/null || true
   ```
2. **Clean shutdown state**:
   ```sql
   PRAGMA wal_checkpoint(TRUNCATE);   -- if WAL
   PRAGMA integrity_check;            -- must return ok before copying
   ```
3. **Consistent backup / target copy**:
   - Single-file backup:
     ```sql
     VACUUM INTO '/backup/app-YYYYMMDD.db';
     ```
     `VACUUM INTO` requires SQLite ≥3.27, works from a live connection, and writes a single file without sidecars. Check the target with `PRAGMA integrity_check`.
   - Offline backup-API copy (recommended for batch migration):
     ```bash
     python3 examples/openclaw-migration/tools/openclaw_migrate.py \
       --src /data --dst /mnt/new-pvc/data --full-integrity
     ```
     This checkpoints, verifies, copies via the online backup API into a temp file on the target, sets a clean single-file journal mode, `fsync`s, atomically renames, fsyncs the directory, re-verifies integrity and per-table row counts, and writes a sha256 manifest.
   - **Do not** manually copy `-wal`/`-shm` files or copy a live database without a checkpoint/backup step.
4. **Page size change** (only if benchmarks justify it): create a fresh empty target DB, set `PRAGMA page_size=...` *before* creating schema, migrate with `VACUUM INTO` or the backup API. Do not change page size in place on an existing WAL DB.
5. **Publish atomically on the target filesystem**:
   - write to a temp path in the same directory,
   - `fsync` the temp file,
   - `rename` to the final name,
   - `fsync` the containing directory,
   - ensure no stale target `-wal`/`-shm`/`-journal` sidecars remain.
6. **Validate target**:
   ```sql
   PRAGMA integrity_check;  -- ok
   PRAGMA quick_check;      -- ok
   PRAGMA journal_mode;     -- matches plan
   PRAGMA page_size;
   -- compare table row counts / key aggregates against source
   ```
   Then start the app once against the target and perform a write/read/delete smoke test.

## Stage 3 — Cutover

1. Stop old instance; start new instance (single writer only).
2. First 10–30 minutes, watch:
   - App: commit p50/p95/p99, TPS, retries/errors (`SQLITE_BUSY`, `SQLITE_IOERR`);
   - netvfs (if enabled): `netvfs_stats()` deltas per transaction (`syncs`, `sync_fsync`, `sync_syncfs`, `opens`, `deletes`, `write_bytes`) — compare with Stage 0/1 expectations;
   - System: disk space, NFS/RBD latency, journal/WAL peak size, checkpoint duration, snapshot job success/lag;
   - Data: smoke read/write, optional `PRAGMA integrity_check` on a snapshot copy.
3. Rollout rules:
   - RWX/NFS: never scale replicas >1 or use RollingUpdate against the same DB.
   - RWO: fence/stop the old node fully before the new one mounts; verify volume detach.
   - If any acceptance threshold fails (integrity error, error rate increase, p99 regression, snapshot failure) → rollback.

### Native bare DB <-> SnapshotApply deployment switch

`SnapshotApply` can adopt the native `/pvc/state/state.db` directly with `durableDbPath: "../state.db"` and keeps its sidecar metadata in `/pvc/state/.snapshot-apply`. Switch rules:

- **Single replica + Recreate**: keep `replicas: 1` and `strategy.type: Recreate` on the Deployment so the old Pod exits before the new writer starts; native and SnapshotApply must never run together (native SQLite does not read `owner.json`). Change the code path in the same Deployment template and apply, or scale the old Deployment to 0 and wait for termination first.
- **Clean exit**: `openOpenClawSnapshotApplyDatabaseSync` enables `shutdownSignals` by default; on `SIGTERM`/`SIGINT` it synchronously calls `close()`, flushing pending patches, advancing `state.json`, writing the alignment marker, and releasing the lease. Keep a `terminationGracePeriodSeconds` (30s in the example) and call `close()` explicitly in custom entrypoints.
- **Verify before switching back to native**: call `assertCleanSnapshotApplyHandoff({ durableDir: "/pvc/state/.snapshot-apply", durableDbPath: "../state.db" })`. Pending patches, an active lease, SQLite sidecars (`-wal`/`-shm`/`-journal`), or a durable snapshot whose content identity differs from `state.json` throw `ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF`; do not start native until SnapshotApply recovers or a backup is restored. Use it as an initContainer/Job for the native mode.
- **Crash and conflict**: when SnapshotApply restarts with pending patches and the snapshot content identity differs from `state.json` (native writes or recovered SQLite sidecars), it throws `ERR_DURABLE_SNAPSHOT_MODIFIED` and refuses to replay. With no pending patches it refreshes the identity and adopts native writes normally. See `examples/k8s/snapshot-apply-switch.yaml` for a minimal Deployment template.

## Stage 4 — Rollback

1. Stop the new instance (prevent dual writers).
2. Restore from the Stage 0/2 backup to the original location using temp + `fsync` + atomic `rename` + directory `fsync`; remove stale sidecars if restoring a single-file snapshot.
   - For **configuration-only** switches, revert pragmas/config/extension loading and restart.
   - For **storage migrations**, restore target data entered since the cutover if it must be kept, or accept data loss within the migration window.
3. Start old configuration, run `PRAGMA integrity_check`, row counts/aggregates, business smoke test.
4. Record RPO/RTO actually observed and why rollback happened.

## Stage 5 — Steady-state verification

- Monitor: commit latency, busy/IO errors, `netvfs_stats()` per-txn sync count/write amplification, journal/WAL peak size, checkpoint duration, snapshot age/size, free space.
- Periodic checks: `PRAGMA integrity_check` on a snapshot copy at low peak; periodic restore drills.
- Change discipline: `page_size` only through a migration; changing `journal_mode`/`synchronous`/`locking_mode`/`group`/`window_us` requires staging benchmarks + crash tests; any multi-writer change requires fencing proof first.
