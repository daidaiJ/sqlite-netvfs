# sqlite-netvfs-driver（TypeScript）

[English](README.md) | **简体中文**

面向 OpenClaw 风格 `node:sqlite`（`DatabaseSync`）负载的可选 TypeScript SQLite 驱动层，用于网络存储 PVC。它组合三项相互独立的能力：

1. **兼容 OpenClaw 的同步门面**：`openOpenClawDatabaseSync()` 按与 OpenClaw 相同的文件系统策略配置连接（本地 → `WAL+NORMAL`，共享文件系统 → `DELETE` 或 `PERSIST` + `FULL`，SSHFS 直接拒绝），返回与 `DatabaseSync` 同形的对象。
2. **内联 `netvfs.so`**：传入 `netvfs` 选项后以 `file:<path>?vfs=netvfs` 打开，在同一连接内加载 C 扩展，并通过 SQL 暴露计数器与可选的 `group=1` 配置。
3. **驱动层组提交**：`openOpenClawGroupCommitDatabase()` / `GroupCommitDatabase` 把并发的 `write()`/`transaction()` 回调合并进一个 SQLite 事务、一次 `COMMIT`（`synchronous=FULL` 下合并为一组 fsync）。

无外部运行时依赖：使用 Node 内置 `node:sqlite`（Node 24+；已在 Node 24.14.0、SQLite 3.51.2 验证）。源码是可擦除 TypeScript，Node 24 可直接运行（更老的 Node 22.6+ 可加 `--experimental-strip-types`）。

## 快速开始

```ts
import {
  GroupCommitDatabase,
  openOpenClawDatabaseSync,
  openOpenClawGroupCommitDatabase,
} from "../../src/index.ts";

// 1) 同步 drop-in，替换 OpenClaw 的 new DatabaseSync(path):
const db = openOpenClawDatabaseSync("/data/openclaw/state.db");
db.prepare("INSERT INTO kv(id, v) VALUES(?, ?)").run(1, "x");
db.close();

// 2) 同一门面内联加载 C 扩展（vfs=netvfs）:
const nv = openOpenClawDatabaseSync("/mnt/nfs/state.db", {
  storageKind: "shared_network",
  networkJournalMode: "PERSIST",      // 真实 NFSv4.2 比 DELETE +52%
  netvfs: { soPath: "/opt/sqlite-netvfs/netvfs.so", group: 0 },
});
console.log(nv.netvfsStats().cnt);    // VFS 计数器：syncs、writes、bytes...
nv.close();

// 3) 驱动层组提交（异步调用点）:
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

## 选项与 OpenClaw 策略

| 选项 | 默认值 | 含义 |
|---|---|---|
| `storageKind` | 从 `/proc/self/mountinfo` / `statfs` 自动检测 | `local` → `WAL`，`shared_network` → `DELETE`/`PERSIST`，`unsupported`（SSHFS）→ 抛错 |
| `networkJournalMode` | `"DELETE"`（OpenClaw 原行为） | 单写者 NFS 建议 `"PERSIST"`；真实 NFSv4.2 实测 145.8 vs 95.8 txn/s |
| `synchronous` | WAL 默认 `NORMAL`，其余 `FULL` | SQLite synchronous 级别 |
| `busyTimeoutMs` | `30000` | `PRAGMA busy_timeout` |
| `cacheSizeKiB` | `65536` | 取负设置 `PRAGMA cache_size` |
| `tempStore` | `"MEMORY"` | `PRAGMA temp_store` |
| `foreignKeys` | `true` | `PRAGMA foreign_keys` |
| `netvfs` | 无 | `{ soPath, syncUs?, metaUs?, writeUs?, lockUs?, windowUs?, group?, serialize? }`；参数全部通过 SQL `netvfs_config()` 设置（扩展不读环境变量） |
| `windowMs` / `maxBatch` | `2` / `64` | 组提交聚合窗口与单批上限 |
| `driverOptions` | `{}` | 透传 node:sqlite `DatabaseSync` 选项（`readOnly`、`timeout` 等） |

`detectStorageKind()` 能识别 NFS/NFSv4、CIFS/SMB、9p、virtiofs、Ceph/Gluster、WebDAV 与 SSHFS；SSHFS 会被拒绝，与 OpenClaw 一致。`SqliteDriver` 覆盖 OpenClaw 使用的 `DatabaseSync` 方法（`prepare`、`exec`、`function`、`aggregate`、`location`、`isOpen`、`isTransaction`、`enableLoadExtension`、`loadExtension` 以及 session/changeset 辅助方法）。

## 组提交语义

- `write(fn)` 与 `transaction(fn)` 等价；`read(fn)` 按同一队列排序，能看到之前的写入。回调必须**同步**，参数为 `TransactionContext`（`run/get/all/exec/prepare`，带预编译语句缓存）。
- 第一个入队操作启动 `windowMs` 定时器（或达到 `maxBatch` 立即冲刷）。定时器触发前入队的操作在单个写连接上执行一个 `BEGIN IMMEDIATE ... COMMIT`。
- 每个回调在自己的 `SAVEPOINT` 中运行。回调抛错只回滚该 savepoint，并只拒绝该调用者的 Promise；其余回调仍一起提交。若 `COMMIT` 本身失败，该批所有成功调用者都收到错误。
- 同一批的操作共享一个事务，彼此可见对方的写入；若需要批次隔离，请使用独立的 `GroupCommitDatabase` 实例。
- `netvfs group=1` 与驱动层组提交处于不同层：`group=1` 只在 VFS 层用 `syncfs(2)` 合并进程内多个数据库文件的 `xSync`；TS 驱动把多个 SQL 回调合并成一个 SQLite 事务/提交。两者同时使用时保持 `group=0`。

## 压测

```bash
node bench/bench.ts --rounds 100 --writers 8 --window-ms 2 --max-batch 64 \
  --netvfs-so /path/to/netvfs.so --json bench/results/nfs-v42.json
```

方法：每种模式使用全新数据库；操作均为单行 `INSERT`（`totalOps = rounds × writers`）；`native_autocommit` 为单同步连接逐条自动提交；`native_batch_writers` 为单同步连接每事务 8 行；`driver_group_commit` 为 8 个并发异步写者调用 `db.write(tx => tx.run(...))`（`windowMs=2`）；`driver_group_commit_netvfs` 在其上增加 `vfs=netvfs` 与 `netvfs group=0`；每种场景结束都执行 `PRAGMA integrity_check` 与行数校验。

### 真实 NFSv4.2 回环（Node 24.14.0，SQLite 3.51.2，800 次操作）

来源：`bench/results/nfs-v42.json`。

| 模式 | 原生 autocommit | 手动 8 行批处理 | 驱动组提交 | netvfs 内联 + 驱动组提交 | fsync/操作（组提交） |
|---|---|---|---|---|---|
| DELETE+FULL | 91.1 ops/s | 714.5 ops/s | **567.2 ops/s**（p50 13.8 ms） | 584.8 ops/s | 0.375（300 fsync / 800 操作） |
| PERSIST+FULL | 126.9 ops/s | 1,054.2 ops/s | **718.4 ops/s**（p50 9.3 ms） | 656.1 ops/s | 0.50（400 fsync / 800 操作） |
| WAL+NORMAL | 271.0 ops/s | 2,185.6 ops/s | **1,448.1 ops/s**（p50 4.75 ms） | 1,384.5 ops/s | 0（页缓存） |

### 本地 ext4（Node 24.14.0，SQLite 3.51.2，1,600 次操作）

来源：`bench/results/linux-ext4.json`。

| 模式 | 原生 autocommit | 手动 8 行批处理 | 驱动组提交 | fsync/操作（组提交） |
|---|---|---|---|---|
| DELETE+FULL | 156.6 ops/s | 1,183.5 ops/s | 963.1 ops/s | 0.375 |
| PERSIST+FULL | 117.6 ops/s | 842.9 ops/s | 739.8 ops/s | 0.50 |
| WAL+NORMAL | 16,698.5 ops/s | 375,606.2 ops/s | 3,663.8 ops/s | 0 |

结果解读：

- 8 个并发异步写者下，组提交消除了 94–100% 的单操作 fsync，真实 NFS 吞吐相对 autocommit 提升 **5.3–6.2×**。
- 这个微基准里手动 8 行批处理仍快于驱动：驱动每个回调多付 `SAVEPOINT`/`RELEASE`，并等待 2 ms 窗口；WAL 下 2 ms 窗口把吞吐限制在约 `batchSize / windowMs`。在 fsync 昂贵的 DELETE/PERSIST 路径上差距较小，而驱动无需改写业务批处理逻辑即可自动合并。
- 本地高速 WAL 建议把 `windowMs` 调低（如 0–1 ms）或增大逻辑事务；NFS PERSIST/DELETE 单次提交 6–10 ms，2 ms 窗口占比很小。
- `driver_group_commit_netvfs` 与不加载扩展在噪声范围内一致；扩展计数器确认 `fsync` 次数随批次数增长（DELETE 每批 3 次、PERSIST 每批 4 次），而不随操作数增长。

## OpenClaw 风格端到端负载

`bench/openclaw-e2e.ts` 在真实 NFSv4.2 回环上模拟 OpenClaw SQLite 模式：共享 `state.db`（`sessions`、`messages`、`meta`）+ 4 个 per-agent DB（`memory`、`agent_state`），初始 600 个会话 × 20 条消息。计时阶段：启动（打开 5 个库 + `quick_check`）、历史读取（100 次最近会话列表 + 最近 50 条消息）、120 个 agent turn（每 turn 4 条 state 语句 + 2 条 agent 语句）、15 次历史删除（每事务删 5 个会话及其消息）。本地热库场景额外启动独立快照 sidecar 进程，每 250 ms 用 `VACUUM INTO` 把 5 个库快照到 NFS。全部场景以 `integrity_check=ok` 与精确行数校验结束。

来源：`bench/results/openclaw-e2e-nfs.json` 与 `-run2.json`（Node 24.14.0、SQLite 3.51.2、容器内 NFSv4.2 回环；范围为两次运行）：

| 场景 | 启动 (ms) | 历史读取 p50 (ms) | Turns/s（p50 ms） | 删除 5 会话事务均值 (ms) |
|---|---|---|---|---|
| 原版 NFS：DELETE+FULL，同步 `DatabaseSync` | 5.2–5.6 | 0.09–0.10 | 14.8–15.0（64–66） | 13.7–16.7 |
| 移植 NFS：PERSIST+FULL，同步 | 19.1–23.8 | 2.3–2.5 | 19.8–22.6（43–48） | 10.9–12.4 |
| 移植 NFS：PERSIST+FULL + 驱动组提交 | 21.8–22.6 | 2.2–2.6 | **173.4–173.8**（45） | 12.5–14.3 |
| 移植本地热库（WAL+NORMAL）+ 快照 sidecar 到 NFS | 5.5–5.8 | 0.07–0.09 | **1,790–2,070**（0.11–0.17） | 0.24–0.25 |
| 本地 WAL 参考（无快照，RWO 形态） | 5.6–5.7 | 0.07 | 1,693–1,811（0.10–0.17） | 0.23–0.29 |

观察：

- NFS 上 PERSIST 让 turns 提升约 34–51%、删除提升约 15–25%，但启动与只读查询要付额外的 NFS 元数据检查（5 个库启动 +14–18 ms；读取 p50 比 DELETE 多约 2.2 ms）。读多写少的负载优先用形态 A（本地热库）。
- 驱动组提交把 turn 吞吐提升到原版的 **7.7–11.6×**（8 并发 turn → 120 turn 产生 15 个 state 批次×8 操作 + 15 个 agent 批次×2 操作），同时保持 PERSIST 写策略。顺序删除操作比纯 PERSIST 略慢，因为每个操作要等 2 ms 窗口。
- 快照 sidecar 对全部 5 个库的一轮快照在 NFS 上实测 **均值 88–98 ms / 最大 97–106 ms**；最新快照 `integrity_check=ok`。250 ms 间隔下，多库部署的 Pod 丢失 RPO 约为 250 ms + 单轮快照耗时（~350 ms），单库原型为 ~307 ms。
- 这是负载模拟，不是 OpenClaw 二进制实测；真实 `openclaw doctor`/Gateway 全链路仍属 H12。

## 测试

```bash
node --test test/*.test.ts                       # Node 24
NETVFS_SO=/path/to/netvfs.so node --test test/*.test.ts   # 额外运行 netvfs 测试（Linux）
```

覆盖：`DatabaseSync` 接口兼容、OpenClaw 策略/PRAGMA 应用与 SSHFS 拒绝、组提交聚合与行完整性、savepoint 错误隔离、异步回调拒绝、关闭/重开完整性、WAL checkpoint、适配器行为、内联 netvfs 计数器，以及内联 `netvfs group=1` syncfs 路径。

## 目录

```
drivers/ts-sqlite/
├─ src/sqlite-driver.ts      # DatabaseSync 兼容包装 + netvfs VFS/扩展加载
├─ src/group-commit.ts       # 单写者组提交队列与逐回调 savepoint
├─ src/openclaw-adapter.ts   # 存储检测、OpenClaw 策略、同步与组提交工厂
├─ src/index.ts              # 导出
├─ test/driver.test.ts       # node:test 测试
├─ bench/bench.ts            # 可复现微基准脚本
├─ bench/openclaw-e2e.ts     # OpenClaw 风格端到端负载（启动/读取/turn/删除/快照）
└─ bench/results/            # 原始 JSON（linux-ext4、nfs-v42、openclaw-e2e-nfs*）
```

## 限制

- OpenClaw 的 `sqlite-wal.ts` 使用同步 `DatabaseSync` 接口；启用驱动组提交需要把写调用点改为 `await db.write(tx => ...)`（同步门面仍可直接替换，只是不含组提交）。
- `node:sqlite` 在 Node 中仍标记为实验特性；请在你的 Node/OpenClaw 版本上复测。
- 组提交限定单进程、单写者，不会让多写者网络文件系统变安全；继续遵守 `replicas: 1`、`Recreate` 与 `../../docs/zh-CN/pvc-guide.md` 中的单写者约束。
- 压测负载为小行单条插入；多语句回调可用，但每批仍受 `maxBatch` 与一次提交约束，请按实际负载选择 `windowMs`。
