# Data guarantees: what is verified, and what is not

**English** | [简体中文](zh-CN/data-guarantees.md)

This project is a VFS wrapper and validation toolkit; **data safety comes from SQLite's journal/WAL semantics plus storage behavior**. This page defines exactly which guarantees have been exercised by the included tests, and which ones still require validation in your environment.

## Model and assumptions

- One writer process/connection group per database (single-writer). RWX/NFS deployments must enforce `replicas: 1` and `strategy: Recreate`, plus fencing at the platform level; never rely on NFS locks to coordinate multiple writers.
- Storage honors the POSIX file operations SQLite uses (atomic rename within a directory, fsync, advisory locks where required). SSHFS and similar FUSE filesystems without proper lock semantics are rejected.
- `netvfs.so` wraps the stock `unix` VFS and forwards all file operations; it does not alter SQLite's page format, journal format or locking rules. The semantic additions are latency injection (staging only), optional `syncfs()` group commit (`group=1`), which still issues a real sync before acknowledging `xSync`, and `journal_cache=1`, an in-process cache of cold retained `-journal` headers for single-writer `PERSIST` workloads. `locking_mode=EXCLUSIVE` is a native SQLite setting and requires one connection per DB.

## Per-scenario data-loss window (RPO, millisecond view) and bad/dirty-page risk

> Convention: values are in **milliseconds (ms)**. “0 ms” in this table means **0 acknowledged transactions missing after recovery in the verified process-crash (`kill -9`) model**; cells without power-loss/storage-fault injection say “not tested” and give no number, and must not be treated as a promise. “Bad/dirty pages” = `PRAGMA integrity_check` failure or failure to recover due to a residual journal; within the tested scope (simulated 7 modes × 5 rounds + multi-DB 4×3 rounds + NFS 7 modes × 4 rounds + classic suite) all observed **0 pages**.

| Scenario | Config | Process crash `kill -9` data loss | Power loss / node or storage failure data loss | Bad / dirty page observations |
|---|---|---|---|---|
| Shape A: local hot DB + online snapshot to PVC | hot WAL+NORMAL; every 250 ms backup→fsync→atomic rename→dir fsync | **0 ms** (local WAL+NORMAL 5/5 rounds pass) | Pod/node loss or `emptyDir` wipe: loses writes after the last published snapshot, **RPO ≤ 307 ms** single-DB prototype (worst measured; the loop waits 250 ms after publish then copies, copy mean 43.5 ms / max 56.6 ms; last published snapshot lags 8,049 rows ≈250 ms of writes); 5-DB OpenClaw-style E2E snapshot cycle (cross-node k3s) 34.6–76.6 ms mean / 36.7–120.2 ms max in the 1+1+1 stack (33.6–119.2 / 36.0–120.4 in sync local-hot), bound ≈250 ms + one cycle (median ~305 ms, worst observed ~370 ms); power loss not tested | Last snapshot `integrity_check=ok`; concurrent online backup 4/4 `ok`; **0** bad pages; publish uses fsync+rename, no half-written files |
| Shape C: RWO block single writer, WAL+FULL | WAL, synchronous=FULL | **0 ms** (WAL+FULL 5/5 rounds pass) | Not tested (no power-loss injection; depends on block device honoring flush) | **0 pages** (simulated + NFS crash tests) |
| Shape C: local/RWO, WAL+NORMAL | WAL, synchronous=NORMAL | **0 ms** (simulated WAL+NORMAL 5/5; NFS loopback 4/4, single client only) | Not tested; SQLite semantics: recent committed transactions may be lost on power loss (DB stays intact), window depends on OS writeback/checkpoint, **no ms bound can be given** | **0 pages** within tests |
| Shape B: NFS single writer PERSIST+FULL | PERSIST, synchronous=FULL, single connection | **0 ms** (NFS `kill -9` 4/4 pass; acked rows intact) | Not tested (no power-loss/server-restart injection); expected not to lose with export `sync` + client fsync; validate on target environment | **0 pages**; NFS 7 modes × 4 rounds `integrity_check=ok`, no dirty residual journal |
| Shape B: NFS single writer DELETE+FULL | DELETE, synchronous=FULL | **0 ms** (NFS 4/4 pass) | Not tested | **0 pages** |
| Shape B: NFS single writer PERSIST+FULL+EXCLUSIVE | single connection exclusive | **0 ms** (NFS 4/4 pass) | Not tested; note other connections are rejected while held (`database is locked`) | **0 pages** |
| NFS single-client WAL+NORMAL (**not recommended for RWX**) | WAL, NORMAL | **0 ms** (NFS 4/4 pass, single-client experiment only) | **No millisecond promise**: measured `WAL+NORMAL` issues 0 fsync/txn, writing only the NFS client page cache; power loss/node disconnect may lose unflushed transactions, window depends on writeback and checkpoint (can reach seconds); `WAL+NORMAL+EXCLUSIVE` at 132k txn/s is likewise page-cache speed | Single client **0 pages**; **two clients**: second client fails at `PRAGMA journal_mode=WAL` with `disk I/O error` |
| Group commit `group=1` (PERSIST/FULL, single/multi-DB) | netvfs syncfs group commit | **0 ms** (NFS 4/4, simulated multi-DB 3/3 pass; ACK after batch syncfs returns) | Not tested; batch acknowledgement order under power loss unverified | **0 pages** |
| Two independent clients writing the same DB (**forbidden**) | DELETE or WAL | Unsupported: DELETE scenario B showed 2/200 `disk I/O error` (transactions rejected, no silent row loss); WAL second client fails | Unusable | `integrity_check=ok` in this small test, but multi-writer risks corruption and must not be relied on |
| Deliberate corruption (detection capability) | flip 96 bytes in a data page | — | — | `PRAGMA integrity_check` detects corruption (test passes); does not cover all free pages/subtle bit flips; self-check, not cryptographic guarantee |
| `synchronous=OFF` / power loss under OFF | — | Not tested | Not tested; SQLite docs: power loss may corrupt the DB (rollback mode) or lose transactions | Not tested; not recommended for PVCs |

Note: all `kill -9` tests rely on SQLite's automatic rollback/recovery; none left bad pages requiring manual cleanup or residual dirty pages that blocked opening. ACK row IDs are printed after commit, so a crash can expose at most one row that was committed but not printed as ACKed (the tests accept `acked ≤ max_id ≤ acked+1`); this is one extra row, not loss of acknowledged data.

Comparison (async WAL segment replication vs this project's snapshot mode): the companion design document `openclaw-sqlite-hot-nfs-s3-io-optimization-design.md` (`daidaiJ/agent-teams-docs`) uses a local hot DB + collecting and uploading WAL segments every 100 ms (`walIntervalMs=100`) + 2 s snapshots. Its measured SIGKILL loss window is 83.7 ms / 90.5 ms (~84–91 ms, burst writes, tail loss). That is a **measured window**, not a hard “at most 100 ms” cap: the document also notes that the window widens when peak write throughput exceeds upload throughput, requiring backpressure or synchronous ACK. Shape A here is the **snapshot-only** prototype of that idea, so RPO = snapshot interval + snapshot copy time (worst measured ≈307 ms in this prototype). Reducing RPO below 100 ms requires asynchronous WAL segment replication, or a 100 ms snapshot interval re-measured on the target storage.

## Verified guarantees

| Property | How it is verified | Result / evidence |
|---|---|---|
| Atomic commit/rollback | `tests/test_classic.py::test_acid_commit_rollback` across DELETE/PERSIST/WAL, reopen with stock `unix` VFS | pass |
| Savepoints and constraint violations leave consistent state (UNIQUE, CHECK, FOREIGN KEY) | `test_savepoints_and_constraints` with `PRAGMA foreign_keys=ON` + `foreign_key_check` | pass |
| Journal modes and WAL checkpoint | `test_journal_modes_and_checkpoint` sets DELETE/TRUNCATE/PERSIST/WAL, inserts, `wal_checkpoint(TRUNCATE)`, reopens with stock VFS | pass |
| Integrity self-check detects corruption | `test_corruption_detection` flips bytes in data pages of a copy; `PRAGMA integrity_check` must fail | pass |
| Online backup produces a consistent, restorable snapshot | `test_backup_restore` (backup API, mutate source, verify snapshot) and `test_online_backup_concurrent_writer` (backup while writing; every snapshot integrity ok, row counts monotonically increase) | pass |
| VACUUM / VACUUM INTO / page-size setup | `test_vacuum_and_page_size` (row counts preserved, integrity ok, 8K page DB) | pass |
| Lock contention honors `busy_timeout` | `test_lock_contention_busy_timeout` (second writer fails busy/locked after timeout, succeeds after commit) | pass |
| `locking_mode=EXCLUSIVE` blocks a second connection | `test_exclusive_guard` (second writer locked out while holder alive; works after release) | pass |
| Multi-threaded group commit correctness | `test_group_commit_multithread` (4 DBs × 40 commits, group=1: `sync_syncfs>0`, `sync_fsync==0`, row counts and integrity ok) | pass |
| TS driver options `lockingMode` and `netvfs.journalCache` | `drivers/ts-sqlite/test/driver.test.ts` (Node 24, `NETVFS_SO=... node --test test/*.test.ts`) | pass (10/10 on Ubuntu 24.04 with rebuilt extension) |
| Process-crash recovery (`kill -9`) | `test_classic.py::test_process_crash_recovery` (DELETE/PERSIST/WAL/group, 2 rounds each); plus full harnesses `scripts/crash.py` (7 modes × 5 rounds), `scripts/crash_multi.py` (4 multi-DB modes × 3 rounds), `scripts/nfs_crash.py` (7 modes × 4 rounds on real NFSv4.2 loopback) | all pass |
| Crash acceptance criteria | After SIGKILL, reopen with stock VFS: `integrity_check=ok`, row ids contiguous, every ACKed row present, at most one unacknowledged row visible (ACK print happens after commit) | pass |
| Acknowledged transaction durability under process crash | Verified by the crash tests above with server-side `sync` export on NFS and local ext4; acked rows survive | pass |
| Two-client hazard detection | Real NFS tests (`race_*.json`): concurrent DELETE writers produced `disk I/O error` on one client; WAL second client failed at journal_mode; EXCLUSIVE holder rejected second client with `database is locked` | demonstrates single-writer requirement |
| Snapshot RPO / consistency | `scripts/snapshot.py`: WAL writer + SQLite backup every ~250 ms → fsync → atomic rename → directory fsync; snapshots `integrity_check=ok`, lag ≈ 250 ms of writes (8,049 rows); measured snapshot time 43.5 ms mean / 56.6 ms max, RPO ≤307 ms worst observed (250 ms wait + 56.6 ms max copy) | prototype verified |

Raw evidence: `benchmarks/results/{crash,crash_multi,nfs_crash,snapshot,race_*}.json` and `benchmarks/results/test_classic.json` (generated by `make test-classic`).

## Not verified / residual risks

1. **Power-loss durability** is not tested. `kill -9` only kills processes; the OS page cache and storage cache still flush. With `synchronous=NORMAL` (WAL or rollback) recent committed transactions can be lost on power loss; storage with volatile write caches needs correct barriers/flushes or `synchronous=FULL`. Group commit ordering under power loss was not tested.
2. **NFS server restart, network partition, and cross-host RTT** were not exercised. The real NFS endpoint was same-host Docker loopback (`hard,timeo=600,retrans=2`). `soft` mounts, reconnects, stale file handles, and `nolock` behavior need target-environment testing.
3. **Multi-writer / multi-pod** is explicitly unsupported on shared filesystems. NFS locks may reduce conflicts but do not make multi-writer safe (observed `disk I/O error`).
4. **Copy without stopping writers** is not made safe by this project. Always stop writers or use SQLite backup API/snapshot from a consistent source; never copy live `.db` with `-wal`/`-journal` pending.
5. **OpenClaw end-to-end** (`openclaw doctor --fix`, `--full-integrity-check`, `--session-sqlite`, app behavior on NFS) was not run; only the SQLite/storage layer was validated. Use the staging checklist in `examples/openclaw-migration/README.md`.
6. **RWO block devices (Ceph RBD/Longhorn)** were not measured; their fsync/syncfs cost and `group=1` benefit may differ from both simulation and loopback NFS.
7. **Multi-DB snapshot cycle**: the OpenClaw-style E2E sidecar measured 34.6–76.6 ms mean / 36.7–120.2 ms max per cycle across 5 DBs (state + 4 agents) in the cross-node 1+1+1 stack (33.6–119.2 / 36.0–120.4 in sync local-hot, 8 runs), so its pod-loss RPO bound is roughly 250 ms + one cycle (median ~305 ms, worst observed ~370 ms), versus ~307 ms for the single-DB prototype.
8. **`syncfs` side effects**: `group=1` calls `syncfs` on the filesystem, flushing unrelated dirty files on that mount. It is off by default.
9. **Corruption detection limits**: `integrity_check` detects many but not all forms of corruption in unused/free pages or subtle bit flips; it is a self-check, not a cryptographic guarantee.
10. **`journal_cache` and `lockingMode=EXCLUSIVE` limits**: both assume a single writer (`EXCLUSIVE` also one connection per DB). A fresh process performs one real hot-journal probe per DB before the in-process cache takes effect. `journal_cache` only caches state observed by this VFS; multiple writers or external journal manipulation invalidate the assumption. A child-process `kill -9` probe with a hot journal rolled back cleanly (`integrity_check=ok`), but crash recovery with the cache enabled is not part of the repeatable harness yet.

## Operator checklist for data guarantees

- [ ] Single-writer enforced (workload/pod fencing; `Recreate`; old pod stopped before new mounts).
- [ ] Correct journal mode for storage class: WAL only on local/RWO single writer; PERSIST/DELETE on single-writer shared mounts; never WAL on RWX.
- [ ] `synchronous` chosen explicitly: FULL for stricter durability, NORMAL only when losing recent commits after power loss is acceptable.
- [ ] If enabling `locking_mode=EXCLUSIVE`, verify exactly one connection per DB and stop snapshot sidecars; if enabling `netvfs journal_cache=1`, confirm a single writer and budget one real hot-journal probe per DB after restart.
- [ ] Backups/snapshots: SQLite backup API or `VACUUM INTO`, `fsync` + atomic rename + dir `fsync`, manifest with sha256, tested restore.
- [ ] `PRAGMA integrity_check` passes before/after migration; `quick_check` periodically on snapshot copies.
- [ ] Crash test (process kill) repeated in staging on the target storage before cutover; power-loss test if the storage contract requires it.
- [ ] Rollback backup exists and restore has been rehearsed; RPO window documented.
