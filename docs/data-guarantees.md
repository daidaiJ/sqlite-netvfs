# Data guarantees: what is verified, and what is not

**English** | [简体中文](zh-CN/data-guarantees.md)

This project is a VFS wrapper and validation toolkit; **data safety comes from SQLite's journal/WAL semantics plus storage behavior**. This page defines exactly which guarantees have been exercised by the included tests, and which ones still require validation in your environment.

## Model and assumptions

- One writer process/connection group per database (single-writer). RWX/NFS deployments must enforce `replicas: 1` and `strategy: Recreate`, plus fencing at the platform level; never rely on NFS locks to coordinate multiple writers.
- Storage honors the POSIX file operations SQLite uses (atomic rename within a directory, fsync, advisory locks where required). SSHFS and similar FUSE filesystems without proper lock semantics are rejected.
- `netvfs.so` wraps the stock `unix` VFS and forwards all file operations; it does not alter SQLite's page format, journal format or locking rules. The only semantic additions are latency injection (staging only) and optional `syncfs()` group commit (`group=1`), which still issues a real sync before acknowledging `xSync`.

## 按场景的数据损失窗口（RPO，毫秒级）与坏页/脏页风险

> 口径：以**毫秒（ms）**为单位。表中 “0 ms” 仅指**已验证的进程崩溃（`kill -9`）模型**下，已 ACK 事务在恢复后缺失 0 条（损失窗口 0 ms）；未做断电/存储故障注入的格子标“未测”，不给数字，也不能当作承诺值。“坏页/脏页” = `PRAGMA integrity_check` 失败或残留 journal 导致恢复失败；测试范围内（模拟 7 模式×5 轮 + 多库 4×3 轮 + NFS 7 模式×4 轮 + 经典测试）均为 **0 页**。

| 场景 | 配置 | 进程崩溃 `kill -9` 数据损失 | 断电 / 节点或存储故障数据损失 | 坏页 / 脏页观测 |
|---|---|---|---|---|
| 形态 A：本地热库 + 在线快照到 PVC | 热库 WAL+NORMAL；每 250 ms backup→fsync→原子 rename→目录 fsync | **0 ms**（本地 WAL+NORMAL 5/5 轮通过） | Pod/节点丢失或 `emptyDir` 清空：丢失最后一份已发布快照之后的写入，**RPO ≤ 307 ms**（实测最坏；快照循环为发布后等待 250 ms 再拷贝，拷贝耗时 mean 43.5 ms / max 56.6 ms；最后一份已发布快照滞后 8,049 行 ≈250 ms 的写入量）；断电未测 | 最后一份快照 `integrity_check=ok`；并发在线备份 4/4 快照 `ok`；**0 页**坏页；发布用 fsync+rename，无半写文件 |
| 形态 C：RWO 块设备单写者，WAL+FULL | WAL，synchronous=FULL | **0 ms**（WAL+FULL 5/5 轮通过） | 未测（无断电注入；取决于块设备是否真正遵守 flush） | **0 页**（模拟+NFS 崩溃测试） |
| 形态 C：本地/RWO，WAL+NORMAL | WAL，synchronous=NORMAL | **0 ms**（模拟 WAL+NORMAL 5/5；NFS 回环 4/4，仅单客户端） | 未测；SQLite 语义：断电可能丢失最近已提交事务（WAL 不会因此损坏库），窗口取决于 OS 回写/checkpoint，**无法给出毫秒级上界** | 测试范围内 **0 页** |
| 形态 B：NFS 单写者 PERSIST+FULL | PERSIST，synchronous=FULL，单连接 | **0 ms**（NFS `kill -9` 4/4 通过；已 ACK 行完整） | 未测（无断电/服务端重启注入）；export `sync` + 客户端 fsync 下期望不丢，需目标环境验证 | **0 页**；NFS 7 种模式 ×4 轮 `integrity_check=ok`，无残留脏 journal |
| 形态 B：NFS 单写者 DELETE+FULL | DELETE，synchronous=FULL | **0 ms**（NFS 4/4 通过） | 未测 | **0 页** |
| 形态 B：NFS 单写者 PERSIST+FULL+EXCLUSIVE | 单连接独占 | **0 ms**（NFS 4/4 通过） | 未测；注意持锁期间其他连接被拒（`database is locked`） | **0 页** |
| NFS 单客户端 WAL+NORMAL（**不推荐用于 RWX**） | WAL，NORMAL | **0 ms**（NFS 4/4 通过，仅单客户端实验） | **不可按毫秒承诺**：实测 `WAL+NORMAL` 每事务 0 次 fsync，只写 NFS 客户端页缓存；断电/节点失联可丢失未回写事务，窗口由回写与 checkpoint 决定（可达秒级）；`WAL+NORMAL+EXCLUSIVE` 13.2 万 txn/s 同样只是页缓存速度 | 单客户端 **0 页**；**双客户端**：第二客户端在 `PRAGMA journal_mode=WAL` 报 `disk I/O error` |
| 组提交 `group=1`（PERSIST/FULL，单/多库） | netvfs syncfs 组提交 | **0 ms**（NFS 4/4、模拟多库 3/3 通过；ACK 在批内 syncfs 返回后） | 未测；断电下批确认顺序未验证 | **0 页** |
| 两个独立客户端并发写同一库（**禁止**） | DELETE 或 WAL | 不支持：DELETE 场景 B 出现 2/200 次 `disk I/O error`（事务被拒，未静默丢行）；WAL 第二客户端失败 | 不可用 | 该小规模测试中 `integrity_check=ok`，但多写者存在损坏风险，不可依赖 |
| 故意破坏副本（检测能力） | 翻转数据页 96 字节 | — | — | `PRAGMA integrity_check` 检出损坏（测试通过）；未覆盖所有空闲页/细微位翻转，属自检而非密码学保证 |
| `synchronous=OFF` / `OFF` 下断电 | — | 未测试 | 未测试；SQLite 文档：断电可能损坏数据库（rollback 模式）或丢事务 | 未测试，不建议用于 PVC |

补充：所有 `kill -9` 测试的回滚/恢复由 SQLite 自动完成，未出现需要人工清理的坏页或残留脏页导致打开失败；ACK 行号打印在提交之后，因此崩溃时最多可能看到 1 条未打印 ACK 但已提交的行（测试接受 `acked ≤ max_id ≤ acked+1`），这属于多出 1 行，不是已 ACK 数据丢失。

口径对比（异步 WAL 段复制 vs 本项目的快照模式）：配套设计文档 `openclaw-sqlite-hot-nfs-s3-io-optimization-design.md`（`daidaiJ/agent-teams-docs`）采用“本地热库 + 每 100 ms 采集并上传 WAL 段（`walIntervalMs=100`）+ 2 s 快照”。其 SIGKILL 实测丢失窗口为 83.7 ms / 90.5 ms（约 84–91 ms，突发写入、尾部丢失），这是**实测窗口**而非“最多 100 ms”的硬上限：文档同时注明峰值写入超过上传吞吐时窗口会拉大，需背压或同步 ACK。本项目形态 A 是该思路的 **仅快照（snapshot-only）** 原型，因此 RPO = 快照间隔 + 快照拷贝耗时（本原型实测最坏 ≈307 ms）。若要把 RPO 压到 100 ms 以内，需要引入异步 WAL 段复制，或把快照间隔降到 100 ms 并在目标存储上重新测量。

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
7. **Multi-DB snapshot cycle**: the OpenClaw-style E2E sidecar measured 88–98 ms mean / 97–106 ms max per cycle across 5 DBs (state + 4 agents), so its pod-loss RPO bound is roughly 250 ms + one cycle (~350 ms), versus ~307 ms for the single-DB prototype.
8. **`syncfs` side effects**: `group=1` calls `syncfs` on the filesystem, flushing unrelated dirty files on that mount. It is off by default.
9. **Corruption detection limits**: `integrity_check` detects many but not all forms of corruption in unused/free pages or subtle bit flips; it is a self-check, not a cryptographic guarantee.

## Operator checklist for data guarantees

- [ ] Single-writer enforced (workload/pod fencing; `Recreate`; old pod stopped before new mounts).
- [ ] Correct journal mode for storage class: WAL only on local/RWO single writer; PERSIST/DELETE on single-writer shared mounts; never WAL on RWX.
- [ ] `synchronous` chosen explicitly: FULL for stricter durability, NORMAL only when losing recent commits after power loss is acceptable.
- [ ] Backups/snapshots: SQLite backup API or `VACUUM INTO`, `fsync` + atomic rename + dir `fsync`, manifest with sha256, tested restore.
- [ ] `PRAGMA integrity_check` passes before/after migration; `quick_check` periodically on snapshot copies.
- [ ] Crash test (process kill) repeated in staging on the target storage before cutover; power-loss test if the storage contract requires it.
- [ ] Rollback backup exists and restore has been rehearsed; RPO window documented.
