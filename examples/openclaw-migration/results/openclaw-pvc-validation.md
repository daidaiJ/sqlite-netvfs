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

`drivers/ts-sqlite/bench/openclaw-e2e.ts`，真实 NFSv4.2 回环，三次顺序运行（`drivers/ts-sqlite/bench/results/openclaw-e2e-nfs-opt1.json`…`-opt3.json`）；负载：state.db + 4 个 agent DB、800 会话×20 消息、100 次历史读取、120 turns、15 次 5 会话删除；本地热库形态含 250 ms 周期的独立快照 sidecar。所有场景以 `integrity_check=ok` 与精确行数校验结束（725 会话 / 14,590 消息）。

“原版 OpenClaw NFS 基线”指沿用 OpenClaw 对网络文件系统的默认策略：`journal_mode=DELETE`、`synchronous=FULL`，使用同步 `DatabaseSync`，不启用驱动组提交，也不加载 `netvfs.so`；它是本表同一 E2E 单连接同步负载的对照。单连接 NFS 基准（`benchmarks/results/nfs_single.json`）单独记录原生 sqlite3 单连接 autocommit 的 `txn/s`。

| 场景 | 启动 ms | 历史读取 p50 ms | Turns/s（p50 ms） | 删除事务均值 ms |
|---|---|---|---|---|
| 原版 OpenClaw NFS 基线：DELETE+FULL，同步 `DatabaseSync`（无组提交/扩展） | 6.1–8.7 | 0.089–0.159 | 13.6–14.8（66–70） | 13.0–14.6 |
| 移植 NFS：PERSIST+FULL 同步 | 22.5–26.9 | 2.277–2.413 | 18.5–20.4（47–52） | 11.0–13.2 |
| 移植 NFS：PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache`（同步） | 6.6–9.4 | 0.061–0.110 | 32.0–36.2（26–29） | 8.1–10.8 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 | 21.9–26.7 | 2.422–2.542 | 168.8–175.9（44–45） | 13.7–16.5 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 + EXCLUSIVE | 21.2–22.6 | 0.064–0.116 | 222.0–258.2（29–32） | 9.2–12.0 |
| 移植 NFS 1+1+1：PERSIST+FULL + 驱动组提交 + EXCLUSIVE + netvfs `journal_cache` | 6.5–7.1 | 0.060–0.063 | **245.0–261.6**（30–32） | 10.2–14.4 |
| 本地热库 WAL+NORMAL + 快照 sidecar | 6.2–6.7 | 0.065–0.070 | **1,817.8–1,975.5**（0.09） | 0.24–0.25 |
| 本地 WAL 参考（RWO） | 6.2–7.1 | 0.065–0.079 | 2,284.3–2,776.8（0.08–0.09） | 0.24–0.36 |

- 读/启动回退根因与修复：PERSIST 保留的 `-journal` 触发每读事务/打开连接的 NFS 热 journal 探测（探针：读取 p50 DELETE 0.010 ms vs PERSIST 1.037 ms；同一连接删除 journal 后 1.025 → 0.010 ms）。适配层集成 `lockingMode: "EXCLUSIVE"` 后同步版启动 6.6–9.4 ms、读 p50 0.061–0.110 ms；扩展 `netvfs journal_cache=1` 缓存已观察到的冷 journal 头（`journal_skips` 同步版每轮 10 次），把启动恢复到 6.5–9.4 ms、读 p50 0.060–0.063 ms。三层 1+1+1 组合 turns 245.0–261.6/s（原版 13.6–14.8/s，容器回环下约 17–19×；k3s 复测约 9×，见下）、删除 10.2–14.4 ms，各阶段达到或超过原版并保持 NFS FULL 持久性。
- `lockingMode=EXCLUSIVE` 仅限每库单连接，会阻塞其他连接/进程（含快照 sidecar）；`journal_cache` 依赖单写者并在进程内缓存 journal 头状态，新进程对每个库仍需一次真实探测。多连接、多主机或外部改写 journal 时不要启用；选项用法见 [`drivers/ts-sqlite/README.zh-CN.md`](../../../drivers/ts-sqlite/README.zh-CN.md)。
- 快照 sidecar（5 库全量）：三次运行周期均值 88.9–113.1 ms / 最大 90.7–133.9 ms；最新快照 `integrity_check=ok`；250 ms 间隔下多库 Pod 丢失 RPO 约 250 ms + 单轮（~340–400 ms）。
- 这是访问模式模拟，不是 OpenClaw 二进制实测；H12 仍需在目标环境验证。
- **k3s NFS PVC 复测**：在现有 k3s 集群上以 CentOS worker + NFSv4.2 静态 PV 连续运行三次（`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-nfs-opt{1,2,3}.json`）：原版 OpenClaw NFS 基线 19.7–20.8 turns/s、1+1+1 179.1–193.9 turns/s（约 9×）；PERSIST+FULL 同步读取 p50 0.158–0.171 ms，`journal_cache` 未显示额外增益。NFS 服务端与客户端同机、无物理网络 RTT；与 WSL tmpfs 实验的单行/混合 `tps` 及 hotstore 143k tps 不可直接横比（详见验证报告 §12）。

## 6. 仍未验证（上线前在目标环境补测）

1. OpenClaw 版本实测：`openclaw doctor --fix`、`--full-integrity-check`、`--session-sqlite`、快照/恢复在目标 NFS/PVC 上全链路。
2. 真实跨物理机 NFS/CephFS：网络分区、服务端重启/迁移、`hard` 卡死恢复、`nolock`。
3. 掉电持久性：`synchronous=NORMAL` 的丢事务边界与组提交在断电下的行为（需要 `dm-flakey`/虚机强制断电）。
4. RWO 块设备（Ceph RBD/Longhorn）真实 fsync/syncfs 延迟与 `group=1` 收益。
5. 新增优化在真实调用点与其他 NFS 实现上的表现：`lockingMode: "EXCLUSIVE"` 要求每库单连接，`journal_cache` 依赖单写者且新进程对每库首次探测；需核对 OpenClaw 实际连接模型并复测。
