# sqlite-netvfs-driver (TypeScript)

**English** | [简体中文](README.zh-CN.md)

An optional TypeScript SQLite driver layer for OpenClaw-style `node:sqlite` (`DatabaseSync`) workloads on network-backed PVCs. It combines three independent capabilities:

1. **OpenClaw-compatible synchronous facade** — `openOpenClawDatabaseSync()` applies the same filesystem policy as OpenClaw (local → `WAL+NORMAL`, shared filesystem → `DELETE` or `PERSIST` + `FULL`, SSHFS refused) and returns a `DatabaseSync`-shaped object.
2. **Inline `netvfs.so` integration** — with the `netvfs` option it opens `file:<path>?vfs=netvfs`, loads the C extension in the same connection, and exposes its counters and optional `group=1` configuration via SQL.
3. **Driver-level group commit** — `openOpenClawGroupCommitDatabase()` / `GroupCommitDatabase` folds concurrent `write()`/`transaction()` callbacks into one SQLite transaction and one `COMMIT` (one fsync group under `synchronous=FULL`).

No external runtime dependencies: it uses Node's built-in `node:sqlite` (Node 24+; tested on Node 24.14.0, SQLite 3.51.2). Source is erasable TypeScript and runs directly with Node 24's type stripping (older Node 22.6+ can run it with `--experimental-strip-types`).

## Quick start

```ts
import {
  GroupCommitDatabase,
  openOpenClawDatabaseSync,
  openOpenClawGroupCommitDatabase,
} from "../../src/index.ts";

// 1) Synchronous drop-in for OpenClaw's new DatabaseSync(path) call sites:
const db = openOpenClawDatabaseSync("/data/openclaw/state.db");
db.prepare("INSERT INTO kv(id, v) VALUES(?, ?)").run(1, "x");
db.close();

// 2) Same facade with the bundled C extension loaded through vfs=netvfs:
const nv = openOpenClawDatabaseSync("/mnt/nfs/state.db", {
  storageKind: "shared_network",
  networkJournalMode: "PERSIST",      // measured +52% vs DELETE on NFSv4.2
  netvfs: { soPath: "/opt/sqlite-netvfs/netvfs.so", group: 0 },
});
console.log(nv.netvfsStats().cnt);    // VFS counters: syncs, writes, bytes, ...
nv.close();

// 3) Driver-level group commit (async call sites):
const gc = openOpenClawGroupCommitDatabase("/mnt/nfs/state.db", {
  storageKind: "shared_network",
  networkJournalMode: "PERSIST",
  windowMs: 2,
  maxBatch: 64,
  netvfs: { soPath: "/opt/sqlite-netvfs/netvfs.so", group: 0 },
});
await Promise.all([
  gc.write((tx) => tx.run("INSERT INTO kv(id, v) VALUES(?, ?)", 1, "a")),
  gc.write((tx) => tx.run("INSERT INTO kv(id, v) VALUES(?, ?)", 2, "b")),
]);
await gc.flush();
console.log(gc.stats());              // { batches, commits, ops, avgBatchSize, ... }
await gc.close();
```

## Options and OpenClaw policy

`OpenClawAdapterOptions`:

| Option | Default | Meaning |
|---|---|---|
| `storageKind` | auto-detect from `/proc/self/mountinfo` / `statfs` | `local` → `WAL`, `shared_network` → `DELETE`/`PERSIST`, `unsupported` (SSHFS) → throw |
| `networkJournalMode` | `"DELETE"` (stock OpenClaw) | use `"PERSIST"` for single-writer NFS; measured 145.8 vs 95.8 txn/s on NFSv4.2 |
| `synchronous` | `NORMAL` for WAL, `FULL` otherwise | SQLite synchronous mode |
| `busyTimeoutMs` | `30000` | `PRAGMA busy_timeout` |
| `cacheSizeKiB` | `65536` | negative `PRAGMA cache_size` |
| `tempStore` | `"MEMORY"` | `PRAGMA temp_store` |
| `foreignKeys` | `true` | `PRAGMA foreign_keys` |
| `netvfs` | none | `{ soPath, syncUs?, metaUs?, writeUs?, lockUs?, windowUs?, group?, serialize? }`; values are applied via `netvfs_config()` SQL (the extension reads no env vars) |
| `windowMs` / `maxBatch` | `2` / `64` | group-commit coalescing window and batch cap |
| `driverOptions` | `{}` | extra node:sqlite `DatabaseSync` options (`readOnly`, `timeout`, ...) |

`detectStorageKind()` recognizes NFS/NFSv4, CIFS/SMB, 9p, virtiofs, Ceph/Gluster, WebDAV and SSHFS. SSHFS/FUSE SSH is refused, matching OpenClaw. `SqliteDriver` mirrors the `DatabaseSync` methods OpenClaw uses (`prepare`, `exec`, `function`, `aggregate`, `location`, `isOpen`, `isTransaction`, `enableLoadExtension`, `loadExtension`, session/changeset helpers).

## Group-commit semantics

- `write(fn)` and `transaction(fn)` are aliases; `read(fn)` is queued in the same order so it observes previous writes. Callbacks are **synchronous** and receive a `TransactionContext` (`run/get/all/exec/prepare` with a prepared-statement cache).
- The first queued operation starts a `windowMs` timer (or flushes immediately at `maxBatch`). All operations collected before the timer fires run in one `BEGIN IMMEDIATE ... COMMIT` on a single writer connection.
- Every callback runs inside its own `SAVEPOINT`. If a callback throws, its savepoint is rolled back and only that caller's promise rejects; other callbacks still commit together. If `COMMIT` itself fails, every successful caller in that batch receives the error.
- Operations in the same batch share one transaction and can see each other's writes (read-your-own-batch); use separate `GroupCommitDatabase` instances if batches need isolation.
- `netvfs group=1` and driver-level group commit are different layers: `group=1` only coalesces VFS `xSync` calls with `syncfs(2)` across database files in one process; the TS driver merges multiple SQL callbacks into one SQLite transaction/commit. Use `group=0` with the driver's group commit.

## Benchmarks

Run:

```bash
node bench/bench.ts --rounds 100 --writers 8 --window-ms 2 --max-batch 64 \
  --netvfs-so /path/to/netvfs.so --json bench/results/nfs-v42.json
```

Method: each mode uses a fresh database; operations are single-row `INSERT`s (`totalOps = rounds × writers`); `native_autocommit` is one synchronous connection doing autocommit; `native_batch_writers` is one synchronous connection with 8 inserts per explicit transaction; `driver_group_commit` is 8 concurrent async writers calling `db.write(tx => tx.run(...))` with `windowMs=2`; `driver_group_commit_netvfs` repeats that with `vfs=netvfs` and `netvfs group=0`; every scenario ends with `PRAGMA integrity_check` and a row-count check.

### Real NFSv4.2 loopback (Node 24.14.0, SQLite 3.51.2, 800 ops)

Source: `bench/results/nfs-v42.json`.

| Mode | native autocommit | manual batch of 8 | driver group commit | netvfs inline + driver group | fsync/op (group) |
|---|---|---|---|---|---|
| DELETE+FULL | 91.1 ops/s | 714.5 ops/s | **567.2 ops/s** (p50 13.8 ms) | 584.8 ops/s | 0.375 (300 fsync / 800 ops) |
| PERSIST+FULL | 126.9 ops/s | 1,054.2 ops/s | **718.4 ops/s** (p50 9.3 ms) | 656.1 ops/s | 0.50 (400 fsync / 800 ops) |
| WAL+NORMAL | 271.0 ops/s | 2,185.6 ops/s | **1,448.1 ops/s** (p50 4.75 ms) | 1,384.5 ops/s | 0 (page cache) |

### Local ext4 (Node 24.14.0, SQLite 3.51.2, 1,600 ops)

Source: `bench/results/linux-ext4.json`.

| Mode | native autocommit | manual batch of 8 | driver group commit | fsync/op (group) |
|---|---|---|---|---|
| DELETE+FULL | 156.6 ops/s | 1,183.5 ops/s | 963.1 ops/s | 0.375 |
| PERSIST+FULL | 117.6 ops/s | 842.9 ops/s | 739.8 ops/s | 0.50 |
| WAL+NORMAL | 16,698.5 ops/s | 375,606.2 ops/s | 3,663.8 ops/s | 0 |

Interpretation:

- Across 8 concurrent async writers, group commit removes 94–100% of per-operation fsyncs and improves NFS throughput **5.3–6.2×** over autocommit.
- Manual batching of 8 writes is still faster than the driver in this microbenchmark because the driver pays a `SAVEPOINT`/`RELEASE` per callback and a 2 ms timer wait; under WAL the 2 ms window caps throughput near `batchSize / windowMs`. On fsync-heavy paths (DELETE/PERSIST) the gap is small, and the driver batches automatically without changing application batching logic.
- On fast local WAL, keep `windowMs` low (for example 0–1 ms) or batch larger logical transactions; on NFS PERSIST/DELETE, 2 ms is small relative to a 6–10 ms commit.
- `driver_group_commit_netvfs` matches the plain driver within noise; the extension counters confirm `fsync` calls scale with batches (3/batch for DELETE, 4/batch for PERSIST), not with operations.

## OpenClaw-like end-to-end workload

`bench/openclaw-e2e.ts` models the OpenClaw SQLite mode on the real NFSv4.2 loopback: a shared `state.db` (`sessions`, `messages`, `meta`) plus 4 per-agent DBs (`memory`, `agent_state`), seeded with 600 sessions × 20 messages. Timed phases: startup (open 5 DBs + `quick_check`), history read (100× recent-session list + last 50 messages), 120 agent turns (each turn = 4 state statements + 2 agent statements), and 15 history-delete operations (5 sessions + their messages per transaction). The local-hot scenario runs a separate snapshot sidecar that snapshots all 5 DBs to NFS with `VACUUM INTO` every 250 ms. All scenarios finish with `integrity_check=ok` and exact row-count checks.

Source: `bench/results/openclaw-e2e-nfs.json` and `-run2.json` (Node 24.14.0, SQLite 3.51.2, container NFSv4.2 loopback; ranges show two runs):

| Scenario | Startup (ms) | History read p50 (ms) | Turns/s (p50 ms) | Delete 5-session txn mean (ms) |
|---|---|---|---|---|
| Stock NFS: DELETE+FULL, sync `DatabaseSync` | 5.2–5.6 | 0.09–0.10 | 14.8–15.0 (64–66) | 13.7–16.7 |
| Ported NFS: PERSIST+FULL, sync | 19.1–23.8 | 2.3–2.5 | 19.8–22.6 (43–48) | 10.9–12.4 |
| Ported NFS: PERSIST+FULL + driver group commit | 21.8–22.6 | 2.2–2.6 | **173.4–173.8** (45) | 12.5–14.3 |
| Ported local hot (WAL+NORMAL) + snapshot sidecar to NFS | 5.5–5.8 | 0.07–0.09 | **1,790–2,070** (0.11–0.17) | 0.24–0.25 |
| Local WAL reference (no snapshot, RWO shape) | 5.6–5.7 | 0.07 | 1,693–1,811 (0.10–0.17) | 0.23–0.29 |

Observations:

- PERSIST on NFS improves turns by ~34–51% and deletes by ~15–25%, but startup and read-only queries pay extra NFS metadata checks (startup +14–18 ms for 5 DBs; read p50 +2.2 ms vs DELETE). For read-heavy workloads, shape A (local hot) avoids that penalty.
- Driver group commit raises turn throughput **7.7–11.6× vs stock** (8 concurrent turns → 15 state batches of 8 ops + 15 agent batches of 2 ops for 120 turns) while keeping PERSIST write policy. Sequential delete operations are slightly slower than plain PERSIST because each waits a 2 ms window.
- The snapshot sidecar measured **88–98 ms mean / 97–106 ms max per cycle** for all 5 DBs on NFS; the latest snapshot verified `integrity_check=ok`. With a 250 ms cycle this implies a pod-loss RPO of roughly 250 ms + cycle time (~350 ms) for multi-DB deployments, compared with ~307 ms for the single-DB snapshot prototype.
- This is workload emulation, not the OpenClaw binary; the real `openclaw doctor`/Gateway end-to-end path remains H12.

## Tests

```bash
node --test test/*.test.ts                       # Node 24
NETVFS_SO=/path/to/netvfs.so node --test test/*.test.ts   # also runs netvfs tests (Linux)
```

Covers: `DatabaseSync` surface compatibility, OpenClaw policy/pragma application and SSHFS rejection, group-commit batching and row integrity, savepoint error isolation, async-callback rejection, clean close/reopen integrity, WAL checkpoint, adapter behavior, inline netvfs counters, and inline `netvfs group=1` syncfs path.

## Files

```
drivers/ts-sqlite/
├─ src/sqlite-driver.ts      # DatabaseSync-compatible wrapper + netvfs VFS/extension loading
├─ src/group-commit.ts       # single-writer group-commit queue with per-callback savepoints
├─ src/openclaw-adapter.ts   # storage detection, OpenClaw policy, sync + group-commit factories
├─ src/index.ts              # exports
├─ test/driver.test.ts       # node:test suite
├─ bench/bench.ts            # reproducible microbenchmark script
├─ bench/openclaw-e2e.ts     # OpenClaw-like end-to-end workload (startup/read/turns/delete/snapshot)
└─ bench/results/            # raw JSON (linux-ext4, nfs-v42, openclaw-e2e-nfs*)
```

## Limits

- OpenClaw's `sqlite-wal.ts` uses a synchronous `DatabaseSync` API; the group-commit driver requires changing write call sites to `await db.write(tx => ...)` (the synchronous facade remains available for a drop-in swap without group commit).
- `node:sqlite` is still marked experimental by Node; validate against your Node/OpenClaw version.
- Group commit is single-process and single-writer. It does not make multi-writer network filesystems safe; keep `replicas: 1`, `Recreate`, and the single-writer constraints from `../../docs/pvc-guide.md`.
- Payloads here are small single-row inserts. Multi-statement callbacks work but each batch is still bounded by `maxBatch` and one commit; measure your workload before choosing `windowMs`.
