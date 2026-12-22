# 采纳指南：分层收益与组合选型

`sqlite-netvfs` 是一套 SQLite 访问栈，包含四个可独立采纳的层：OpenClaw 适配层、TypeScript 驱动、可加载 VFS 扩展，以及本地热库拓扑。每一层消除不同的成本；它们的收益**不是简单相乘**，合适的组合取决于持久性目标、连接模型，以及写入调用点能否改造。

以下主要数字来自跨节点 k3s NFSv4.2 PVC 验证（`docs/zh-CN/validation-report.md` §12）：现有 k3s v1.30.5 集群；NFS 服务端运行在 Ubuntu server 节点（`10.254.254.105`）的特权 host-network 容器中，PV/PVC 由 CentOS Stream 9 worker `k3s-103`（`10.254.254.103`）通过 NFSv4.2 挂载，Pod 固定调度到该 worker；Node 24.14.0、SQLite 3.51.2、800 会话×20 消息负载；**连续 8 次运行**（`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`，全部 `integrity_check=ok`）。NFS 流量经 `10.254.254.0/24` 跨两台节点。不同运行吞吐有波动，因此表格同时给出最小–最大范围和（必要时）中位数，不挑选最快一次。

## 四个层

| 层 | 组件 / 入口 | 改变什么 | 约束 / 默认 |
|---|---|---|---|
| **L1 适配层** | `drivers/ts-sqlite/src/openclaw-adapter.ts` 的 `openOpenClawDatabaseSync()` 与 `lockingMode` | 检测存储（本地 / NFS / SSHFS）、套用 OpenClaw journal 策略、切换 `PERSIST`、`synchronous=FULL`、可选 `locking_mode=EXCLUSIVE`，并可内联加载扩展 | `EXCLUSIVE` 要求每库单连接，会阻塞其他连接和快照 sidecar；不做提交合并 |
| **L2 定制驱动** | `openOpenClawGroupCommitDatabase()` / `GroupCommitDatabase` | 把并发的 `write(tx => ...)` 回调合并进一个 SQLite 事务/一次 COMMIT，每个回调带独立 `SAVEPOINT` 做错误隔离 | 写入调用点必须走 `write()`；进程内单写者/每库；基准使用 8 个并发异步写者 |
| **L3 VFS 扩展** | `netvfs.so`（`netvfs` 选项） | VFS 包装、操作计数器、延迟注入、可选 `journal_cache=1`（冷 `-journal` 缓存）以及实验性 `group=1` `syncfs` | `journal_cache` 假设单写者，新进程对每库仍需一次真实探测；`group=1` 默认关闭 |
| **L4 本地热库拓扑** | 适配层本地策略 + 本地 `WAL`/`NORMAL` 库 + 250 ms 快照 sidecar 到 PVC | 把热提交路径移出 NFS，并把一致性快照发布到 PVC | 当前场景使用同步 `DatabaseSync` + 快照 sidecar；热库位于 Pod 本地 `emptyDir`/本地 PV；RPO = 快照间隔 + 单轮快照周期；需要验证恢复流程 |

## 实测组合矩阵（跨节点 k3s NFSv4.2 PVC，8 次运行）

基线：原版 OpenClaw NFS 策略（`DELETE+FULL`、同步 `DatabaseSync`、无组提交、无扩展）。吞吐单位为 turns/s；中位数取 8 次运行的中位。`1+1+1` 表示全部优化项累加后的最终组合：适配层策略（`PERSIST+FULL` + `EXCLUSIVE`）+ 驱动组提交 + `netvfs.so`（`journal_cache=1`）。

| 采纳组合 | 包含层 | Turns/s（最小–最大，中位） | 相对基线（中位） | 主要效果与约束 |
|---|---|---:|---:|---|
| 原版 OpenClaw NFS 策略 | 基线 | 35.4–57.2（56.8） | 1× | 对照；严格 NFS `FULL` 持久性；有一次 35.4 的噪声运行 |
| `PERSIST+FULL`，同步 | L1 | 37.9–61.8（59.4） | 约 1.05× | 仅策略切换；在磁盘型 NFS 上增益有限 |
| `PERSIST+FULL` + `EXCLUSIVE` + `journal_cache`，同步 | L1 + L3 | 73.0–126.1（75.9） | 约 1.3× | 读取 p50 稳定在 0.062–0.116 ms；吞吐仍远低于组提交 |
| `PERSIST+FULL` + 驱动组提交 | L1 + L2 | 143.1–745.4（635.5） | 约 11× | 直连 NFS 主要收益；写入需改走 `write()`；运行间波动大 |
| 组提交 + `EXCLUSIVE` | L1 + L2 | 280.8–1069.0（908.5） | 约 16× | `EXCLUSIVE` 把读取 p50 降到 0.061–0.066 ms；直连路径中中位最佳 |
| `PERSIST+FULL` + 组提交 + `EXCLUSIVE` + `journal_cache`（1+1+1） | L1 + L2 + L3 | 221.7–995.5（507.1） | 约 8.9× | 该路径上相对组提交 + `EXCLUSIVE` 无稳定增量；提交合并后 VFS 包装成本可能超过缓存收益 |
| 本地热库 `WAL+NORMAL` + 250 ms 快照 sidecar | L1 + L4（同步驱动） | **1,801.3–2,291.3（2,076.2）** | **约 37×** | 数量级提升来自把 NFS fsync 移出提交路径；RPO ≈ 250 ms + 单轮快照周期 |
| 本地 `WAL+NORMAL` 无快照（RWO 参考） | L1 + 本地 | 2,506.3–3,656.9（3,022.0） | 约 53× | 仅参考；没有 PVC 快照，不能直接当作 RWX 方案 |

跨节点 k3s 运行中快照 sidecar：5 库一轮均值 42.8–283.2 ms（中位 98.6 ms），最大 43.4–338.6 ms（中位 107.7 ms）。最坏单轮最大耗时把 Pod 丢失 RPO 上界推到约 250 ms + 339 ms ≈ 590 ms；中位上界约 250 + 108 ms ≈ 360 ms。

## 如何解读各层归因

- **适配层（L1）：中位约 1.0–1.3×，最佳一次 `PERSIST+EXCLUSIVE+journal_cache` 同步运行约 1.8×。** 它是策略与安全层：选择 journal 模式和 `lockingMode`、检测存储、启用内联 `netvfs`。更大的价值是让其他层安全、可移植地接入。
- **驱动组提交（L2）：中位约 11×，运行间跨度约 2.5–21×。** 这是直连 NFS 的主要收益，因为它把多个并发提交合并为一次。同一跨节点 PVC 上单行 autocommit 诊断（3 次运行中位）：`DELETE+FULL` 675 txn/s（p50 1.42 ms）→ `PERSIST+FULL` 856 txn/s（1.15 ms）→ `PERSIST+FULL+EXCLUSIVE` 1,728 txn/s（0.57 ms）→ `PERSIST+NORMAL+EXCLUSIVE` 2,168 txn/s（0.45 ms）。组提交需要并发写者才有收益。
- **扩展缓存（L3）：依赖环境；启用组提交后没有稳定增量吞吐。** 在跨节点路径上，`journal_cache` + `EXCLUSIVE` 对同步路径帮助明显（中位 56.8 → 75.9 turns/s），但 1+1+1 组提交中位（507.1）低于组提交 + `EXCLUSIVE`（908.5），VFS 包装成本和运行波动占主导。在容器回环环境中，同样 1+1+1 相对 PERSIST 同步帮助明显，因为那里 PERSIST 热 journal 读惩罚大得多。启用前务必在目标 NFS 实现上测量。
- **本地热库拓扑（L4）：相对原版中位约 37×，相对最佳直连 NFS 中位约 2.3×。** 它把 NFS fsync 移出提交关键路径。代价是持久性契约变弱：已确认写入在发布下一份快照前只存在于 Pod 本地热库，Pod 丢失 RPO ≈ 250 ms + 单轮快照周期（中位约 360 ms；最坏观测上界约 590 ms）。
- **组合非线性。** 每层消除不同瓶颈。启用组提交后，重复热 journal 探测不再主要限制吞吐，L3 可能增加开销而不再提升吞吐。使用本地热库后，NFS 延迟不再约束提交，L2 的边际效果需要重新测量，不能照搬。本地热库 + 组提交组合尚未单独压测。

## 按部署目标选择组合

| 需求 | 建议起点 | 预期结果 |
|---|---|---|
| 严格逐事务 NFS `FULL`，调用点只能同步写 | L1（`PERSIST+FULL`；每库单连接时加 `EXCLUSIVE` + L3） | 该跨节点 k3s PVC 上中位约 1.3×；修复 PERSIST 读/启动回退；持久性接近原版 |
| 严格 NFS `FULL`，单进程内有并发异步写者 | L1 + L2（`openOpenClawGroupCommitDatabase`，写入改走 `write()`） | 跨节点 k3s NFS PVC 中位约 11×；保持单写者纪律；在目标 NFS 上测运行波动 |
| 多连接、多主机或滚动 Pod 共享 RWX PVC | 原版单写者策略，或 L1 + 外部写入 fencing；SQLite 不支持多主机并发写 | 没有安全的多写者直连 NFS 模式；使用 `replicas=1`、`Recreate` 或租约/fencing |
| RWX PVC，可接受毫秒级 RPO，Pod 有本地存储 | L4 本地热库 + 快照 sidecar（L1 本地策略） | 相对原版中位约 37×；RPO ≈ 250 ms + 快照周期（中位约 360 ms；最坏观测约 590 ms）；需测试快照恢复与陈旧快照处理 |
| RWO 块设备（Ceph RBD / Longhorn） | L1 + `WAL+FULL` 或 `WAL+NORMAL`，在目标块设备上压测 | 无 NFS 元数据开销；需单独验证 fsync/断电行为 |
| 更高性能且更低 RPO | L4 + 异步 WAL 段复制（WSL 设计） | 本仓库尚未实现；需与本地热库快照路径一起评估 |

## 复现

```bash
cd drivers/ts-sqlite
node bench/openclaw-e2e.ts \
  --nfs-dir /mnt/pvc --local-dir /tmp/local-hot \
  --netvfs-so ../../netvfs.so \
  --json /tmp/openclaw-e2e.json
```

E2E 脚本会生成全部 8 个场景；加载 `netvfs.so` 的场景需要 `--netvfs-so`。容器回环 NFS 数据见 `drivers/ts-sqlite/README.zh-CN.md` 与 `drivers/ts-sqlite/bench/results/openclaw-e2e-nfs-opt1.json`…`-opt3.json`；跨节点 k3s PVC 数据见 `drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json` 与 `docs/zh-CN/validation-report.md` §12。
