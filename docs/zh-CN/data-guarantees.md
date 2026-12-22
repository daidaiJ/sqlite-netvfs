# 数据保证：已验证与未验证的内容

[English](../data-guarantees.md) | **简体中文**

本项目是 VFS 包装器与验证工具集；**数据安全来自 SQLite 的 journal/WAL 语义加上存储行为**。本页明确列出随仓库测试已覆盖的保证，以及仍需在你的环境中验证的部分。

## 模型与假设

- 每个数据库只有一个写者进程/连接组（单写者）。RWX/NFS 部署必须强制 `replicas: 1` 和 `strategy: Recreate`，并在平台层做 fencing；绝不要依赖 NFS 锁协调多个写者。
- 存储遵守 SQLite 使用的 POSIX 文件操作（同目录内原子 rename、fsync、必要的 advisory lock）。SSHFS 以及缺少正确锁语义的 FUSE 文件系统会被拒绝。
- `netvfs.so` 包装标准 `unix` VFS 并转发所有文件操作；它不改变 SQLite 页格式、journal 格式或锁规则。语义上增加延迟注入（仅预发）、可选的 `syncfs()` 组提交（`group=1`，在确认 `xSync` 前仍会发出真实同步），以及面向单写者 `PERSIST` 负载的进程内冷 `-journal` 头缓存（`journal_cache=1`）。`locking_mode=EXCLUSIVE` 是 SQLite 原生设置，要求每库单连接。

## 按场景的数据损失窗口（RPO，毫秒级）与坏页/脏页风险

> 口径：以**毫秒（ms）**为单位。表中 “0 ms” 仅指**已验证的进程崩溃（`kill -9`）模型**下，已 ACK 事务在恢复后缺失 0 条（损失窗口 0 ms）；未做断电/存储故障注入的格子标“未测”，不给数字，也不能当作承诺值。“坏页/脏页” = `PRAGMA integrity_check` 失败或残留 journal 导致恢复失败；测试范围内（模拟 7 模式×5 轮 + 多库 4×3 轮 + NFS 7 模式×4 轮 + 经典测试）均为 **0 页**。

| 场景 | 配置 | 进程崩溃 `kill -9` 数据损失 | 断电 / 节点或存储故障数据损失 | 坏页 / 脏页观测 |
|---|---|---|---|---|
| 形态 A：本地热库 + 在线快照到 PVC | 热库 WAL+NORMAL；每轮等待 250 ms 后 backup→fsync→原子 rename→目录 fsync | **0 ms**（本地 WAL+NORMAL 5/5 轮通过） | Pod/节点丢失或 `emptyDir` 清空：丢失最后一份已发布快照之后的写入，单库原型最坏 **RPO ≤ 307 ms**（快照循环为发布后等待 250 ms 再拷贝，拷贝耗时 mean 43.5 ms / max 56.6 ms；最后一份已发布快照滞后 8,049 行 ≈250 ms 的写入量）；5 库 OpenClaw 风格 E2E 快照周期（跨节点 k3s）在 1+1+1 组合下均值 34.6–76.6 ms / 最大 36.7–120.2 ms（同步本地热库为 33.6–119.2 / 36.0–120.4），上界 ≈250 ms + 单轮（中位约 305 ms，最坏观测约 370 ms）；断电未测 | 最后一份快照 `integrity_check=ok`；并发在线备份 4/4 快照 `ok`；**0 页**坏页；发布用 fsync+rename，无半写文件 |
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

## 已验证的保证

| 性质 | 验证方式 | 结果 / 证据 |
|---|---|---|
| 原子提交/回滚 | `tests/test_classic.py::test_acid_commit_rollback` 覆盖 DELETE/PERSIST/WAL，并用原生 `unix` VFS 重开 | pass |
| savepoint 与约束冲突后状态一致（UNIQUE、CHECK、FOREIGN KEY） | `test_savepoints_and_constraints`，开启 `PRAGMA foreign_keys=ON` 并做 `foreign_key_check` | pass |
| journal 模式与 WAL checkpoint | `test_journal_modes_and_checkpoint` 设置 DELETE/TRUNCATE/PERSIST/WAL、插入、`wal_checkpoint(TRUNCATE)`、用原生 VFS 重开 | pass |
| 完整性自检能发现损坏 | `test_corruption_detection` 翻转副本数据页字节，`PRAGMA integrity_check` 必须失败 | pass |
| 在线备份生成一致且可恢复的快照 | `test_backup_restore`（backup API，修改源库后验证快照）与 `test_online_backup_concurrent_writer`（写入同时备份；每个快照完整性 ok，行数单调增加） | pass |
| VACUUM / VACUUM INTO / 页大小设置 | `test_vacuum_and_page_size`（行数保持、完整性 ok、8K 页库） | pass |
| 锁竞争遵守 `busy_timeout` | `test_lock_contention_busy_timeout`（第二写者超时后 busy/locked，提交后成功） | pass |
| `locking_mode=EXCLUSIVE` 阻止第二连接 | `test_exclusive_guard`（持有者存活时第二写者被锁；释放后可用） | pass |
| 多线程组提交正确性 | `test_group_commit_multithread`（4 库 × 40 commits，group=1：`sync_syncfs>0`、`sync_fsync==0`，行数与完整性 ok） | pass |
| TS 驱动选项 `lockingMode` 与 `netvfs.journalCache` | `drivers/ts-sqlite/test/driver.test.ts`（Node 24，`NETVFS_SO=... node --test test/*.test.ts`） | pass（Ubuntu 24.04 重建扩展后 10/10） |
| 进程崩溃恢复（`kill -9`） | `test_classic.py::test_process_crash_recovery`（DELETE/PERSIST/WAL/group，各 2 轮）；以及完整脚本 `scripts/crash.py`（7 模式 × 5 轮）、`scripts/crash_multi.py`（4 多库模式 × 3 轮）、`scripts/nfs_crash.py`（真实 NFSv4.2 回环 7 模式 × 4 轮） | 全部通过 |
| 崩溃验收标准 | SIGKILL 后用原生 VFS 重开：`integrity_check=ok`、行 id 连续、所有已 ACK 行存在、最多可见 1 条未 ACK 行（ACK 在提交后打印） | pass |
| 进程崩溃下已确认事务的持久性 | 上述崩溃测试验证（NFS 服务端 export `sync`、本地 ext4）；已 ACK 行存活 | pass |
| 双客户端危险检测 | 真实 NFS 测试（`race_*.json`）：并发 DELETE 写者一方出现 `disk I/O error`；WAL 第二客户端在 journal_mode 失败；EXCLUSIVE 持有者以 `database is locked` 拒绝第二客户端 | 证明必须单写者 |
| 快照 RPO / 一致性 | `scripts/snapshot.py`：WAL 写者 + 每轮等待 250 ms 后 SQLite backup → fsync → 原子 rename → 目录 fsync；快照 `integrity_check=ok`，滞后 ≈250 ms 写入量（8,049 行）；快照耗时 mean 43.5 ms / max 56.6 ms，RPO 最坏观测 ≤307 ms（250 ms 等待 + 最大 56.6 ms 拷贝） | 原型已验证 |

原始证据：`benchmarks/results/{crash,crash_multi,nfs_crash,snapshot,race_*}.json` 和 `benchmarks/results/test_classic.json`（由 `make test-classic` 生成）。

## 未验证 / 残余风险

1. **断电持久性**未测试。`kill -9` 只杀进程，OS 页缓存与存储缓存仍会刷盘。`synchronous=NORMAL`（WAL 或 rollback）在断电时可能丢失最近提交；带易失写缓存的存储需要正确的 barrier/flush 或 `synchronous=FULL`。组提交在断电下的顺序未测试。
2. **NFS 服务端重启、网络分区、跨主机 RTT** 未演练。真实 NFS 端点是同主机 Docker 回环（`hard,timeo=600,retrans=2`）。`soft` 挂载、重连、stale file handle、`nolock` 行为需在目标环境测试。
3. **多写者 / 多 Pod** 在共享文件系统上明确不支持。NFS 锁可能减少冲突，但不能让多写者安全（已观测 `disk I/O error`）。
4. **不停止写者的拷贝**不会因本项目而变安全。始终停写，或用 SQLite backup API/一致性快照；绝不要在 `-wal`/`-journal` 未清理时复制 live `.db`。
5. **OpenClaw 端到端**（`openclaw doctor --fix`、`--full-integrity-check`、`--session-sqlite`、NFS 上的应用行为）未运行；只验证了 SQLite/存储层。请使用 `examples/openclaw-migration/README.md` 中的预发清单。
6. **RWO 块设备（Ceph RBD/Longhorn）** 未测量；其 fsync/syncfs 成本与 `group=1` 收益可能与模拟和回环 NFS 都不同。
7. **多库快照周期**：OpenClaw 风格 E2E sidecar 对 5 个库（state + 4 个 agent）跨节点 1+1+1 组合一轮快照实测 mean 34.6–76.6 ms / max 36.7–120.2 ms（同步本地热库 33.6–119.2 / 36.0–120.4，8 次运行），因此 Pod 丢失 RPO 上界约为 250 ms + 单轮耗时（中位约 305 ms，最坏观测约 370 ms），高于单库原型的 ~307 ms。
8. **`syncfs` 副作用**：`group=1` 会对整个文件系统调用 `syncfs`，刷出该挂载上无关的脏文件。默认关闭。
9. **损坏检测限制**：`integrity_check` 能发现多数但非全部损坏（空闲页或细微位翻转）；它是自检，不是密码学保证。
10. **`journal_cache` 与 `lockingMode=EXCLUSIVE` 限制**：两者都假设单写者（`EXCLUSIVE` 还要求每库单连接）。新进程在内存缓存生效前对每个库执行一次真实热 journal 探测。`journal_cache` 只缓存本 VFS 观察到的状态；多写者或外部改写 journal 会使该假设失效。子进程持热 journal 被 `kill -9` 的探针可正常回滚（`integrity_check=ok`），但开启缓存后的崩溃恢复尚未纳入可重复测试脚本。

## 运维数据保证清单

- [ ] 强制单写者（工作负载/Pod fencing；`Recreate`；新 Pod 挂载前旧 Pod 已停止）。
- [ ] 按存储类别选对 journal 模式：WAL 只用于本地/RWO 单写者；PERSIST/DELETE 用于单写者共享挂载；RWX 绝不用 WAL。
- [ ] 明确选择 `synchronous`：FULL 持久性更严格；只有可接受断电丢失最近提交时才用 NORMAL。
- [ ] 启用 `locking_mode=EXCLUSIVE` 前确认每库只有一个连接并停止快照 sidecar；启用 `netvfs journal_cache=1` 前确认单写者，并为重启后每库一次真实热 journal 探测留出预算。
- [ ] 备份/快照：SQLite backup API 或 `VACUUM INTO`、`fsync` + 原子 rename + 目录 `fsync`、带 sha256 的 manifest、测试过恢复。
- [ ] 迁移前后 `PRAGMA integrity_check` 通过；定期对快照副本做 `quick_check`。
- [ ] 切换前在目标存储的预发环境重复崩溃测试（进程 kill）；若存储契约要求则补断电测试。
- [ ] 存在回滚备份且已演练恢复；记录 RPO 窗口。
