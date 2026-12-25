# 迁移 / 切换 / 回滚手册

[English](../migration-runbook.md) | **简体中文**

当你改变 SQLite 访问网络存储 PVC 的方式，或在本地盘、PVC、不同页大小之间迁移现有数据库时，按本清单执行。分两种情况：

- **配置切换**：数据库文件不变；只改 journal/synchronous/locking/扩展/批处理。
- **存储迁移**：把数据库文件搬到新的 PVC/文件系统（可能用新 `page_size` 重建）。

两种情况都要保留经过验证的备份和回滚点。

## 阶段 0 — 预检

```bash
# 数据库实际位于哪里？
findmnt -T /data/app.db -o TARGET,SOURCE,FSTYPE,OPTIONS
stat -f -c 'f_type=0x%t f_bsize=%S' /data/app.db
mount | grep -Ei 'nfs|cifs|smb|fuse|ceph'

# SQLite 版本/运行时与扩展支持（netvfs 要求 ENABLE_LOAD_EXTENSION）
python3 - <<'PY'
import sqlite3
c = sqlite3.connect(":memory:")
print("sqlite", sqlite3.sqlite_version, "load_ext", hasattr(c, "enable_load_extension"))
PY

# 现有数据库：大小、journal 模式、quick/integrity 检查、旁文件
python3 examples/openclaw-migration/tools/openclaw_preflight.py /data/app.db --full

# 空闲空间：>= 2× 数据库大小 + 快照留存
df -h /data /backup
```

记录：

- 存储类型与挂载参数（`vers`、`hard/soft`、`timeo/retrans`、缓存、`noac`、`nolock`）。
- 单写者证明：K8s `replicas: 1` + `strategy: Recreate`；运行时没有 CronJob/doctor/CLI 写入；新 Pod 启动前先排空旧 Pod。
- 基线指标：commit p50/p95/p99、TPS、busy/IO 错误、旁文件/journal 峰值、磁盘字节数；若已接入 netvfs，记录 `netvfs_stats()` 的每事务 `syncs`/`opens`/`deletes`/`write_bytes`。
- 回滚方案：备份路径、sha256、恢复命令、允许的维护窗口、验收阈值。

注意：本地热库 + 快照方案的 RPO 要按“快照间隔 + 快照拷贝耗时”估算（实测 250 ms 等待 + 均值 43.5 ms / 最大 56.6 ms，最坏观测 ≤307 ms），不能只算间隔。

## 阶段 1 — 预发验证

1. 把生产快照复制到目标文件系统/配置（一致性副本的制作见阶段 2）。
2. 在目标运行时验证扩展：
   ```bash
   sha256sum netvfs.so   # 期望 5908c528b6854ca769ac15734f08b47b93521d9abcaef0617bdd8795d7fa3bca
   make test
   ```
3. 在目标存储上实测，不要只依赖注入延迟：
   - `scripts/bench.py` — 没有真实端点时的模拟矩阵；
   - `scripts/nfs_bench.py` / `scripts/nfs_quick.py` — 在挂载了 `/mnt/nfs` 的 NFS 客户端容器内运行（见 `nfs-lab.md`）；
   - `scripts/crash.py`、`scripts/crash_multi.py`、`scripts/nfs_crash.py` — 进程崩溃恢复；
   - `scripts/snapshot.py` — 本地热库 + 在线快照原型。
4. 根据数据从 `pvc-guide.md` 选择 PRAGMA/批处理；记录选定配置和预期数值。
5. 对 OpenClaw，还要运行 `examples/openclaw-migration/README.md` 中对应版本的检查（`openclaw doctor --full-integrity-check`、预检）。

## 阶段 2 — 数据迁移（搬迁文件/存储时）

1. **停写**：停止应用/Gateway 与所有写入者（缩到 0 / 停服务；停掉 CLI/doctor/cron）。确认没有打开的句柄：
   ```bash
   fuser -v /data/app.db /data/app.db-wal /data/app.db-shm 2>/dev/null || true
   ```
2. **干净的关闭状态**：
   ```sql
   PRAGMA wal_checkpoint(TRUNCATE);   -- 如果是 WAL
   PRAGMA integrity_check;            -- 拷贝前必须返回 ok
   ```
3. **一致性备份 / 目标副本**：
   - 单文件备份：
     ```sql
     VACUUM INTO '/backup/app-YYYYMMDD.db';
     ```
     `VACUUM INTO` 要求 SQLite ≥3.27，可在 live 连接上执行，生成不带旁文件的单文件。对目标执行 `PRAGMA integrity_check`。
   - 离线 backup-API 拷贝（推荐用于批量迁移）：
     ```bash
     python3 examples/openclaw-migration/tools/openclaw_migrate.py \
       --src /data --dst /mnt/new-pvc/data --full-integrity
     ```
     该工具执行 checkpoint、校验、用在线 backup API 写入目标临时文件、设为干净的单文件 journal 模式、`fsync`、原子 rename、对目录 `fsync`、再次校验完整性与逐表行数，并写 sha256 manifest。
   - **不要**手工复制 `-wal`/`-shm`，也不要跳过 checkpoint/backup 直接复制 live 数据库。
4. **修改页大小**（仅当压测证明值得）：新建空目标库，在创建 schema **之前**设置 `PRAGMA page_size=...`，再用 `VACUUM INTO` 或 backup API 迁移。不要在已有 WAL 库上原地改页大小。
5. **在目标文件系统上原子发布**：
   - 写入同目录临时路径，
   - `fsync` 临时文件，
   - `rename` 到最终文件名，
   - `fsync` 所在目录，
   - 确认没有残留的目标 `-wal`/`-shm`/`-journal` 旁文件。
6. **校验目标**：
   ```sql
   PRAGMA integrity_check;  -- ok
   PRAGMA quick_check;      -- ok
   PRAGMA journal_mode;     -- 与计划一致
   PRAGMA page_size;
   -- 对比源库的表行数 / 关键聚合值
   ```
   然后用应用对目标做一次写/读/删冒烟测试。

## 阶段 3 — 切换

1. 停旧实例，启动新实例（仅单写者）。
2. 前 10–30 分钟观察：
   - 应用：commit p50/p95/p99、TPS、重试/错误（`SQLITE_BUSY`、`SQLITE_IOERR`）；
   - netvfs（若启用）：每事务的 `netvfs_stats()` 增量（`syncs`、`sync_fsync`、`sync_syncfs`、`opens`、`deletes`、`write_bytes`），与阶段 0/1 预期对比；
   - 系统：磁盘空间、NFS/RBD 延迟、journal/WAL 峰值、checkpoint 耗时、快照任务成功与滞后；
   - 数据：读写冒烟，可选对快照副本执行 `PRAGMA integrity_check`。
3. 上线规则：
   - RWX/NFS：绝不让 replicas >1，也不要对同一数据库用 RollingUpdate。
   - RWO：新节点挂载前必须完全 fencing/停止旧节点；确认卷已卸载。
   - 任一验收阈值失败（完整性错误、错误率上升、p99 退化、快照失败）→ 回滚。

### 原生裸库 ↔ SnapshotApply 部署切换

`SnapshotApply` 边车模式使用 `durableDbPath: "../state.db"` 直接接管原生 `/pvc/state/state.db`，sidecar 元数据写入 `/pvc/state/.snapshot-apply`。切换约束：

- **单副本 + Recreate**：同一 Deployment 始终 `replicas: 1`、`strategy.type: Recreate`，旧 Pod 完全退出后才允许新 Pod 写入；原生与 SnapshotApply 不能同时运行（原生进程不读取 `owner.json`）。切换代码路径时改同一 Deployment 模板并 apply，或先把旧 Deployment 缩到 0 并等待 Pod 彻底终止。
- **干净退出**：`openOpenClawSnapshotApplyDatabaseSync` 默认开启 `shutdownSignals`，收到 `SIGTERM`/`SIGINT` 时同步 `close()`：冲刷剩余 patch、更新 `state.json`、写对齐标记并释放租约；设置 `terminationGracePeriodSeconds`（示例 30s）留出时间。自定义启动流程时确保退出前显式调用 `close()`。
- **切回原生前校验**：运行 `assertCleanSnapshotApplyHandoff({ durableDir: "/pvc/state/.snapshot-apply", durableDbPath: "../state.db" })`。存在 pending patch、活跃租约、SQLite sidecar（`-wal`/`-shm`/`-journal`），或快照内容身份与 `state.json` 不一致时都会抛 `ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF`；此时不要启动原生，先重启 SnapshotApply 完成恢复或从备份恢复。可把它放进原生模式的 initContainer/Job。
- **崩溃与冲突**：SnapshotApply 带 pending patch 重启时，如果快照内容身份与 `state.json` 记录不一致（原生写入或需要恢复的 SQLite sidecar），会抛 `ERR_DURABLE_SNAPSHOT_MODIFIED` 并拒绝重放；无 pending patch 时正常刷新身份并接管原生写入。`examples/k8s/snapshot-apply-switch.yaml` 给出最小 Deployment 模板。

## 阶段 4 — 回滚

1. 停止新实例（防止双写）。
2. 用阶段 0/2 的备份恢复到原位置：临时文件 + `fsync` + 原子 `rename` + 目录 `fsync`；恢复单文件快照时删除残留旁文件。
   - **仅配置切换**：回退 PRAGMA/配置/扩展加载并重启。
   - **存储迁移**：如需保留切换后写入新库的数据，先恢复这部分；否则接受迁移窗口内的数据丢失。
3. 启动旧配置，执行 `PRAGMA integrity_check`、行数/聚合对比、业务冒烟测试。
4. 记录实际观测到的 RPO/RTO 与回滚原因。

## 阶段 5 — 稳态验证

- 监控：commit 延迟、busy/IO 错误、`netvfs_stats()` 每事务 sync 次数/写放大、journal/WAL 峰值、checkpoint 耗时、快照年龄/大小、空闲空间。
- 定期检查：低峰时在快照副本上执行 `PRAGMA integrity_check`；定期做恢复演练。
- 变更纪律：`page_size` 只能通过迁移修改；修改 `journal_mode`/`synchronous`/`locking_mode`/`group`/`window_us` 需要预发压测 + 崩溃测试；任何多写者改动都必须先证明 fencing。
