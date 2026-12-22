# OpenClaw PVC 优化的验证结果摘录

**简体中文** | [English](openclaw-pvc-validation.en.md)

本文件把 `../../../benchmarks/results/` 的实测结果映射到 OpenClaw 新版本 SQLite 的迁移决策。环境：Ubuntu 24.04 / 16 vCPU / ext4；SQLite 3.45.1；真实 NFSv4.2 端点为同主机 Docker 容器内的 `nfs-server` + 独立 netns 客户端（`vers=4.2,hard,timeo=600,retrans=2`，export `sync`），非跨物理机网络。OpenClaw 进程本身未在该实验中运行（其二进制/doctor 全链路为 H12 未验证项）。

## 1. 关键数据（来源：benchmarks/results/nfs_single.json、nfs_quick_v42.json、snapshot.json）

| 配置/场景 | txn/s | 行/s | p50 ms | 每事务 fsync | 结论 |
|---|---|---|---|---|---|
| NFS DELETE+FULL autocommit（OpenClaw 当前 NFS 默认路径） | 95.8（3 次中位 90.0） | 95.8 | 10.18 | 3 | 基线 |
| NFS PERSIST+FULL autocommit | 145.8 | 145.8 | 6.77 | 4 | 比 DELETE +52% |
| NFS PERSIST+FULL+EXCLUSIVE autocommit | 315.1 | 318.3 | 2.63 | 4 | 单连接独占，2.2× |
| NFS DELETE+FULL batch100 | 84.9 commits/s | 8,494 | 11.29 | 3 | 批处理提高行吞吐 |
| NFS PERSIST+FULL+EXCLUSIVE batch100 | 129.2 commits/s | 12,918 | 7.43 | 4 | 约 41× 单行行吞吐 |
| NFS WAL+NORMAL autocommit（单客户端，不推荐生产） | 324.9 | 324.9 | 2.28 | 0 | 依赖页缓存；双客户端失败 |
| 本地热库 WAL+NORMAL（无快照/有快照循环） | 26,369 / 32,381 | 同左 | — | — | 本地速度；快照 43.5 ms 均值/56.6 ms 最大；RPO 最坏观测 ≈307 ms |

原始操作延迟（NFSv4.2）：`fsync` p50 0.33ms、`syncfs` p50 1.38ms、`create+write4K+fsync+unlink` p50 5.61ms。后一项是 DELETE 在 NFS 上昂贵的直接原因。

## 2. 崩溃与并发安全

| 场景 | 结果 | 证据文件 |
|---|---|---|
| 真实 NFS 单库 `kill -9`：DELETE/PERSIST/EXCLUSIVE/WAL/组提交共 7 种 × 4 轮 | 全部 4/4 通过；`integrity_check=ok` | `nfs_crash.json` |
| 本地多库 8 线程 8 库（含组提交）× 3 轮 | 全部通过 | `crash_multi.json` |
| 延迟注入模拟 7 模式 × 5 轮 | 全部通过 | `crash.json` |
| 两个独立 NFS 客户端写同一 DELETE 库 | A 200/200，B 198/200（2 次 `disk I/O error`）；integrity ok | `race_rb_*.json` |
| 两个独立 NFS 客户端写同一 WAL 库 | 第二客户端在 `PRAGMA journal_mode=WAL` 报 `disk I/O error` | `race_wal_*.json` |
| EXCLUSIVE 持锁时第二客户端写入 | `database is locked`；integrity ok | `race_excl_*.json` |

## 3. 挂载参数与组提交

- `vers=4.1` vs `4.2`：DELETE+FULL 中位 96.2 vs 90.0 txn/s，差异在波动内。
- `noac`：DELETE+FULL 39.9 txn/s、batch100 2,398 行/s、WAL 132.8 txn/s（默认的 0.4–0.7×）→ 不开启。
- 8 线程 × 8 库 `group=1`（`syncfs`）：PERSIST 116→144 txn/s（+24%，p50 60.8→55.4 ms、p99 160.7→81.8 ms）、DELETE 150.7→135（-10%）、WAL 1144.7→885.8（-23%），sync/事务仅 3.0→2.3 → NFS 上保持 `group=0`。它只合并 VFS 层 `xSync`，不合并 SQLite 事务。
- TypeScript 驱动组提交（`drivers/ts-sqlite/bench/results/nfs-v42.json`，Node 24.14.0 / SQLite 3.51.2 / 8 并发写者 / `windowMs=2`）：DELETE+FULL 91.1→567.2 ops/s（6.2×）、PERSIST+FULL 126.9→718.4 ops/s（5.7×）、WAL+NORMAL 271→1,448.1 ops/s（5.3×）；内联 `netvfs.so group=0` 时 584.8/656.1/1,384.5 ops/s，扩展计数器记录 300/400 fsync（100 批）。

## 4. 经典 SQLite 行为与数据保证

`tests/test_classic.py` 覆盖并通过：ACID 提交/回滚、savepoint 与约束原子性、DELETE/TRUNCATE/PERSIST/WAL 模式与 WAL checkpoint、`integrity_check`/`quick_check`/`foreign_key_check`、损坏页检测、在线备份/恢复与并发快照一致性、`VACUUM`/`VACUUM INTO`/8K 页、锁竞争与 `busy_timeout`、`EXCLUSIVE` 第二连接拒绝、多线程组提交正确性、`kill -9` 崩溃恢复（DELETE/PERSIST/WAL/组提交）。

结果文件：`benchmarks/results/test_classic.json`（由 `make test-classic` 生成；应保持全部 PASS）。

## 5. 端到端负载对比（OpenClaw SQLite 模式模拟）

`drivers/ts-sqlite/bench/openclaw-e2e.ts`，真实 NFSv4.2 回环，两次运行范围（`drivers/ts-sqlite/bench/results/openclaw-e2e-nfs.json`、`-run2.json`）；负载：state.db + 4 个 agent DB、600 会话×20 消息、100 次历史读取、120 turns、15 次 5 会话删除；本地热库形态含 250 ms 周期的独立快照 sidecar。

| 场景 | 启动 ms | 历史读取 p50 ms | Turns/s（p50 ms） | 删除事务均值 ms |
|---|---|---|---|---|
| 原版 NFS DELETE+FULL 同步 | 5.2–5.6 | 0.09–0.10 | 14.8–15.0（64–66） | 13.7–16.7 |
| 移植 NFS PERSIST+FULL 同步 | 19.1–23.8 | 2.3–2.5 | 19.8–22.6（43–48） | 10.9–12.4 |
| 移植 NFS PERSIST+FULL + 驱动组提交 | 21.8–22.6 | 2.2–2.6 | **173.4–173.8**（45） | 12.5–14.3 |
| 本地热库 WAL+NORMAL + 快照 sidecar | 5.5–5.8 | 0.07–0.09 | **1,790–2,070**（0.11–0.17） | 0.24–0.25 |
| 本地 WAL 参考（RWO） | 5.6–5.7 | 0.07 | 1,693–1,811（0.10–0.17） | 0.23–0.29 |

快照 sidecar（5 库全量）：均值 88–98 ms / 最大 97–106 ms 每轮；最新快照 `integrity_check=ok`。

## 6. 仍未验证（上线前在目标环境补测）

1. OpenClaw 版本实测：`openclaw doctor --fix`、`--full-integrity-check`、`--session-sqlite`、快照/恢复在目标 NFS/PVC 上全链路。
2. 真实跨物理机 NFS/CephFS：网络分区、服务端重启/迁移、`hard` 卡死恢复、`nolock`。
3. 掉电持久性：`synchronous=NORMAL` 的丢事务边界与组提交在断电下的行为（需要 `dm-flakey`/虚机强制断电）。
4. RWO 块设备（Ceph RBD/Longhorn）真实 fsync/syncfs 延迟与 `group=1` 收益。
