# OpenClaw PVC 优化的验证结果摘录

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
| 本地热库 WAL+NORMAL（无快照/有 250ms 快照） | 26,369 / 32,381 | 同左 | — | — | 本地速度；快照 43.5ms 均值/56.6ms 最大 |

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
- 8 线程 × 8 库 `group=1`（`syncfs`）：PERSIST 116→144 txn/s（+24%）、DELETE 150.7→135（-10%）、WAL 1144.7→885.8（-23%），sync/事务仅 3.0→2.3 → NFS 上保持 `group=0`。

## 4. 经典 SQLite 行为与数据保证

`tests/test_classic.py` 覆盖并通过：ACID 提交/回滚、savepoint 与约束原子性、DELETE/TRUNCATE/PERSIST/WAL 模式与 WAL checkpoint、`integrity_check`/`quick_check`/`foreign_key_check`、损坏页检测、在线备份/恢复与并发快照一致性、`VACUUM`/`VACUUM INTO`/8K 页、锁竞争与 `busy_timeout`、`EXCLUSIVE` 第二连接拒绝、多线程组提交正确性、`kill -9` 崩溃恢复（DELETE/PERSIST/WAL/组提交）。

结果文件：`benchmarks/results/test_classic.json`（由 `make test-classic` 生成；应保持全部 PASS）。

## 5. 仍未验证（上线前在目标环境补测）

1. OpenClaw 版本实测：`openclaw doctor --fix`、`--full-integrity-check`、`--session-sqlite`、快照/恢复在目标 NFS/PVC 上全链路。
2. 真实跨物理机 NFS/CephFS：网络分区、服务端重启/迁移、`hard` 卡死恢复、`nolock`。
3. 掉电持久性：`synchronous=NORMAL` 的丢事务边界与组提交在断电下的行为（需要 `dm-flakey`/虚机强制断电）。
4. RWO 块设备（Ceph RBD/Longhorn）真实 fsync/syncfs 延迟与 `group=1` 收益。
