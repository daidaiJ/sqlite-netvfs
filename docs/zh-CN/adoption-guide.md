# 采纳指南：分层收益与组合选型

`sqlite-netvfs` 是一套 SQLite 访问栈，包含四个可独立采纳的层：OpenClaw 适配层、TypeScript 驱动、可加载 VFS 扩展，以及本地热库拓扑。每一层消除不同的成本；它们的收益**不是简单相乘**，合适的组合取决于持久性目标、连接模型，以及写入调用点能否改造。

以下主要数字来自跨节点 k3s NFSv4.2 PVC 验证（`docs/zh-CN/validation-report.md` §12）：现有 k3s v1.30.5 集群；NFS 服务端运行在 Ubuntu server 节点（`10.254.254.105`）的特权 host-network 容器中，PV/PVC 由 CentOS Stream 9 worker `k3s-103`（`10.254.254.103`）通过 NFSv4.2 挂载，Pod 固定调度到该 worker；Node 24.14.0、SQLite 3.51.2、800 会话×20 消息负载；**连续 8 次运行**（`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`，全部 `integrity_check=ok`）。NFS 流量经 `10.254.254.0/24` 跨两台节点。不同运行吞吐有波动，因此表格同时给出最小–最大范围和中位数，不挑选最快一次。

`1+1+1` 是全部优化项累加的最终组合：适配层本地策略 + TS 驱动组提交 + `netvfs.so` + 本地热库快照拓扑。该组合不启用 `EXCLUSIVE`（它会阻塞快照 sidecar 读连接）；`journal_cache` 会随扩展加载，但 WAL 下没有冷 `-journal` 可缓存，因此不产生增益。本地存储下组提交使用 `windowMs=0`；默认的 2 ms 窗口面向 NFS，在快速本地提交上会引入额外延迟。

## 四个层

| 层 | 组件 / 入口 | 改变什么 | 约束 / 默认 |
|---|---|---|---|
| **L1 适配层** | `drivers/ts-sqlite/src/openclaw-adapter.ts` 的 `openOpenClawDatabaseSync()` 与 `lockingMode` | 检测存储（本地 / NFS / SSHFS）、套用 OpenClaw journal 策略、切换 `PERSIST`、`synchronous=FULL`、可选 `locking_mode=EXCLUSIVE`，并可内联加载扩展 | `EXCLUSIVE` 要求每库单连接，会阻塞其他连接和快照 sidecar；不做提交合并 |
| **L2 定制驱动** | `openOpenClawGroupCommitDatabase()` / `GroupCommitDatabase` | 把并发的 `write(tx => ...)` 回调合并进一个 SQLite 事务/一次 COMMIT，每个回调带独立 `SAVEPOINT` 做错误隔离 | 写入调用点必须走 `write()`；进程内单写者/每库；基准使用 8 个并发异步写者；本地存储 `windowMs=0`，NFS 为 2 ms |
| **L3 VFS 扩展** | `netvfs.so`（`netvfs` 选项） | VFS 包装、操作计数器、延迟注入、可选 `journal_cache=1`（冷 `-journal` 缓存）以及实验性 `group=1` `syncfs` | `journal_cache` 假设单写者，新进程对每库仍需一次真实探测；`group=1` 默认关闭；本地热库 WAL 下无收益 |
| **L4 本地热库拓扑** | 适配层本地策略 + 本地 `WAL`/`NORMAL` 库 + 250 ms 快照 sidecar 到 PVC | 把热提交路径移出 NFS，并把一致性快照发布到 PVC | 热库位于 Pod 本地 `emptyDir`/本地 PV；RPO = 快照间隔 + 单轮快照周期；需要验证恢复流程 |

## 实测组合矩阵（跨节点 k3s NFSv4.2 PVC，8 次运行）

基线：原版 OpenClaw NFS 策略（`DELETE+FULL`、同步 `DatabaseSync`、无组提交、无扩展）。吞吐单位为 turns/s；中位数取 8 次运行的中位；倍率以基线中位（本组 8 次为 80.3 turns/s）为分母。原版基线波动较大（34.3–114.6），倍率应视为近似值并结合范围阅读。

| 采纳组合 | 包含层 | Turns/s（最小–最大，中位） | 相对基线（中位） | 主要效果与约束 |
|---|---|---:|---:|---|
| 原版 OpenClaw NFS 策略 | 基线 | 34.3–114.6（80.3） | 1× | 对照；严格 NFS `FULL` 持久性；运行间波动大 |
| `PERSIST+FULL`，同步 | L1 | 42.5–77.2（51.1） | ~0.64× | 仅策略切换；该路径无吞吐增益，但消除 DELETE churn |
| `PERSIST+FULL` + `EXCLUSIVE` + `journal_cache`，同步 | L1 + L3 | 87.7–130.2（102.2） | ~1.3× | 读取 p50 回到 0.061–0.097 ms；吞吐仍远低于组提交 |
| `PERSIST+FULL` + 驱动组提交 | L1 + L2 | 161.9–688.5（465.2） | ~5.8× | 直连 NFS 主要收益；写入需改走 `write()`；运行间波动大 |
| 组提交 + `EXCLUSIVE` | L1 + L2 | 425.7–1090.6（687.1） | ~8.6× | `EXCLUSIVE` 把读取 p50 降到 0.061–0.116 ms；直连路径中中位最佳 |
| 直连 NFS 全优化：`PERSIST+FULL` + 组提交 + `EXCLUSIVE` + `journal_cache` | L1 + L2 + L3 | 425.3–1000.5（603.5） | ~7.5× | 相对组提交 + `EXCLUSIVE` 无稳定增量；依赖环境 |
| 本地热库 `WAL+NORMAL` + 250 ms 快照 sidecar（同步驱动） | L1 + L4 | 1,706.8–2,357.6（2,102.2） | ~26× | 把 NFS fsync 移出提交路径；RPO ≈ 250 ms + 单轮快照周期 |
| **`1+1+1` 全优化叠加：本地热库 `WAL+NORMAL` + 组提交（`windowMs=0`）+ `netvfs.so` + 250 ms 快照 sidecar** | **L1 + L2 + L3 + L4** | **2,332.2–2,765.9（2,518.2）** | **~31×** | **本仓库实测的最终累加组合**；约为仅本地热库的 1.2×；RPO ≈ 250 ms + 单轮快照周期 |
| 本地 `WAL+NORMAL` 无快照（RWO 参考） | L1 + 本地 | 1,496.3–3,525.9（3,418.6） | ~43× | 仅参考；没有 PVC 快照，不能直接当作 RWX 方案 |

`1+1+1` 跨节点运行中的快照 sidecar：5 库一轮均值 34.6–76.6 ms（中位 50.8 ms），最大 36.7–120.2 ms（中位 54.7 ms）。最坏单轮最大耗时把 Pod 丢失 RPO 上界推到约 250 ms + 120 ms ≈ 370 ms；中位上界约 250 + 55 ms ≈ 305 ms。仅本地热库同步场景的快照周期相近：均值 33.6–119.2 ms（中位 49.0），最大 36.0–120.4 ms（中位 51.5）。

## 如何解读各层归因

- **适配层（L1）：策略与安全层，不是吞吐倍增器。** 仅 `PERSIST+FULL` 中位 51.1（约 0.64×，在主机波动范围内）；它消除 DELETE churn，并带来读/启动回退，由 L3 修复。加 `EXCLUSIVE` + `journal_cache` 后读取 p50 回到 0.061–0.097 ms，中位 102.2（约 1.3×）。
- **驱动组提交（L2）：直连 NFS 的主要收益。** 中位 465.2 turns/s（约 5.8×），组提交 + `EXCLUSIVE` 中位 687.1（约 8.6×）。它把多个并发提交合并为一次；同一跨节点 PVC 上单行 autocommit 诊断（3 次运行中位）：`DELETE+FULL` 675 txn/s（p50 1.42 ms）→ `PERSIST+FULL` 856 txn/s（1.15 ms）→ `PERSIST+FULL+EXCLUSIVE` 1,728 txn/s（0.57 ms）→ `PERSIST+NORMAL+EXCLUSIVE` 2,168 txn/s（0.45 ms）。组提交需要并发写者才有收益。
- **扩展（L3）：依赖环境。** `journal_cache` 对同步 PERSIST 路径有帮助并减少读取探测，但启用组提交后直连 NFS 全优化中位（603.5）低于组提交 + `EXCLUSIVE`（687.1）。在 `1+1+1` 本地热库组合中扩展虽已加载，但 WAL 下没有冷 rollback journal，测不出增益。启用前务必在目标 NFS 实现上测量。
- **本地热库拓扑（L4）：相对原版中位约 26×。** 它把 NFS fsync 移出提交关键路径。叠加 `windowMs=0` 的驱动组提交后，`1+1+1` 中位达到 2,518.2 turns/s（约 31×，约为仅本地热库的 1.2×）。代价是持久性契约变弱：已确认写入在发布下一份快照前只存在于 Pod 本地热库，Pod 丢失 RPO ≈ 250 ms + 单轮快照周期（中位约 305 ms；最坏观测上界约 370 ms）。
- **组合非线性。** 每层消除不同瓶颈。直连 NFS 启用组提交后，重复热 journal 探测不再主要限制吞吐，L3 可能增加开销而不再提升吞吐。使用本地热库后，NFS 延迟不再约束提交，组提交的边际收益缩小（约 1.2×），且默认 2 ms 窗口必须降到 0；扩展在 WAL 上没有收益。

## 按部署目标选择组合

| 需求 | 建议起点 | 预期结果 |
|---|---|---|
| 严格逐事务 NFS `FULL`，调用点只能同步写 | L1（`PERSIST+FULL`；每库单连接时加 `EXCLUSIVE` + L3） | 该跨节点 k3s PVC 上中位约 1.3×；修复 PERSIST 读/启动回退；持久性接近原版 |
| 严格 NFS `FULL`，单进程内有并发异步写者 | L1 + L2（`openOpenClawGroupCommitDatabase`，写入改走 `write()`） | 跨节点 k3s NFS PVC 中位约 5.8–8.6×；保持单写者纪律；在目标 NFS 上测运行波动 |
| 多连接、多主机或滚动 Pod 共享 RWX PVC | 原版单写者策略，或 L1 + 外部写入 fencing；SQLite 不支持多主机并发写 | 没有安全的多写者直连 NFS 模式；使用 `replicas=1`、`Recreate` 或租约/fencing |
| RWX PVC，可接受毫秒级 RPO，Pod 有本地存储 | L4 本地热库 + 快照 sidecar（L1 本地策略） | 相对原版中位约 26×；RPO ≈ 250 ms + 快照周期（中位约 305 ms；最坏观测约 370 ms）；需测试快照恢复与陈旧快照处理 |
| 追求最高吞吐且接受快照式 RPO | L1 + L2（windowMs=0）+ L3 + L4 = `1+1+1` 全优化叠加 | 相对原版中位约 31×（2,518.2 turns/s）；RPO ≈ 250 ms + 单轮；需把写入改走 `write()` 并演练快照恢复 |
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

E2E 脚本会生成全部 9 个场景；加载 `netvfs.so` 的场景需要 `--netvfs-so`。`1+1+1` 本地热库场景内部使用 `windowMs=0`。容器回环 NFS 数据见 `drivers/ts-sqlite/README.zh-CN.md` 与 `drivers/ts-sqlite/bench/results/openclaw-e2e-nfs-opt1.json`…`-opt3.json`；跨节点 k3s PVC 数据见 `drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json` 与 `docs/zh-CN/validation-report.md` §12。
