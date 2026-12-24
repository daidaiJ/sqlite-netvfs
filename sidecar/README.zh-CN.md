# netvfs-sidecar（Rust 发布 sidecar）

sqlite-netvfs SnapshotApply 增量同步的原生发布 sidecar（[`docs/zh-CN/incremental-sync-pod-integration.md`](../docs/zh-CN/incremental-sync-pod-integration.md) §1.3 的形态 B）。它不依赖 Node.js，写出的磁盘协议与 TypeScript 驱动（`drivers/ts-sqlite/src/deltastream/`）逐字节一致：

- 应用继续写本地热 SQLite 库（`WAL`，通常放 `emptyDir`）；
- sidecar 独占租约与 PVC 上的 `durableDir`，tail `<db>-wal`，把增量应用到 `snapshot.db` 并推进 `state.json`；
- sidecar 在应用运行期间不改动本地热库，应用不需要包装器或 N-API addon。

## Rust 版本与构建

| 项目 | 取值 |
|---|---|
| Edition | 2021 |
| MSRV | `Cargo.toml` 中 `rust-version = "1.71"`（依赖链 `serde_json` → `zmij` 要求 1.71；`Cargo.lock` 为 v3 格式） |
| 已验证工具链 | `rustc 1.71.0`（MSRV，Ubuntu 24.04 + vendored 依赖）、`rustc 1.94.0`（本地 Windows）、`rustc 1.98.0`（远程 Ubuntu 24.04） |
| 依赖 | 仅 `serde 1` + `serde_json 1`（提交 `Cargo.lock`） |
| Release 二进制 | `netvfs-sidecar 0.1.0`，Ubuntu 24.04 x86_64 glibc（≥ 2.34）约 1.1 MiB。Release `v0.2.5` 及之后以 `netvfs-sidecar-0.1.0-linux-x86_64` 资产发布（发布流程先跑 `cargo test --locked` 再构建）；也可用 `cargo build --release` 或 `docker build` 本地构建。 |

```bash
cd sidecar
cargo test                 # Windows 40 项，Linux 51 项（unix socket/SIGTERM 测试仅 cfg(unix)）
cargo build --release      # target/release/netvfs-sidecar
docker build -t netvfs-sidecar:0.1.0 .   # rust:1.98-slim-bookworm 构建 → debian:bookworm-slim 运行
cd .. && node sidecar/test/node-interop.ts   # 需先执行 cargo build（debug 二进制）
```

Node 24 互通结果：`{"ok":true,"flow":"sidecar-node-interop","seq":5,"db_size":16384,"page_size":4096,"patch_files":["patch-00000005.dsp"],"lease_released":true,"checkpoints_verified":5}`。

测试构成：`tests/golden.rs`（7，跨语言 fixtures，`testdata/` 由 TS 实现生成）、`tests/lease.rs`（7 Windows / 8 Linux）、`tests/publisher.rs`（14）、`tests/control_tcp.rs`（2）、`tests/control_unix.rs`（0 Windows / 2 Linux）、`tests/restore.rs`（2）、`tests/ctl_cli.rs`（5 Windows / 6 Linux）、`tests/shutdown.rs`（0 Windows / 5 Linux：`ctl stop` 最终 flush 并释放租约、SIGTERM 最终 flush、SIGTERM + drain-timeout、`ctl drain` quiet 与 timeout）、`tests/wal_unlink.rs`（0 Windows / 2 Linux），另加 3 项库单元测试。

Dockerfile 在 `rust:1.98-slim-bookworm` 中执行 `cargo build --release --locked`，运行镜像为 `debian:bookworm-slim`，只包含 `/usr/local/bin/netvfs-sidecar`；`ENTRYPOINT ["/usr/local/bin/netvfs-sidecar"]`，Kubernetes `args` 直接写子命令（`run`、`ctl` 等）。`.dockerignore` 排除 `target/`、测试与 fixtures。

## 磁盘协议（与 TS 驱动逐字节兼容）

```text
durableDir/
├─ snapshot.db                 物化 SQLite 快照（单文件）
├─ patches/patch-NNNNNNNN.dsp  页增量，每次发布后只保留最新 1 个
├─ state.json                  {"seq", "db_size", "page_size", "updated_at"}
├─ policy.json                 {"schema":1, "updated_at", "reason", "policy":{...}}
├─ owner.json                  租约属主（token, epoch, hostname, pid, boot_id, pid_ns, 时间）
└─ leases/claim-<epoch>        独占创建的纪元声明（token + 换行，fsync）
```

- **`.dsp` 布局**：32 字节头（`DSDELTA1`、u32 LE version=1、page_size、page_count、reserved=0、u64 LE db_size），按 pgno 升序的 `u32 LE pgno + page[page_size]`，末尾 u32 LE **CRC-32（IEEE 802.3 / zlib）**，覆盖前面所有字节。注意这是 IEEE CRC-32，与 `netvfs.so` 页校验使用的 CRC32C 不是同一个算法。
- **发布顺序**：`verifyFence` → 原子写 `patch-NNNNNNNN.dsp` → 应用到 `snapshot.db`（`pwrite`、`set_len(db_size)`、`fsync`）→ 原子写 `state.json`（字段序 `seq, db_size, page_size, updated_at`）→ 清理旧 patch（保留最新 1 个）→ 清空 staged。原子写 = 临时文件 + fsync + rename + 父目录 fsync。
- **租约**：`owner.json` + `leases/claim-<epoch>`；`epoch` 跳过所有已存在的 claim/manifest/rev/owner epoch。同一进程域（hostname + boot_id + pid_ns）内死 PID 立即回收；跨域需等租约到期（`--wait-lease-ms` 默认 `ttl + 2000`）或用 `--takeover` 接管。续期间隔 `max(200, ttl/3)` ms；只有 token + epoch 都匹配才删除 `owner.json`。fence 原因：`owner_missing`、`owner_changed`、`lease_expired`。
- **WAL 捕获**：复刻 TS `captureWalChanges`——pending 帧跨提交保留，只有完整提交帧进入发布集，limits 在提交边界检查，salt 变化重置链（`chain_resets`），硬扫描上限 16,000,000 帧。启动时从当前 WAL 起始位置重新扫描。
- **进程正常退出时 WAL 被删除（Node/SQLite 关闭）**：Unix 上 sidecar 在两次 tick 之间保持 `-wal` 文件描述符打开。最后一个 SQLite 连接关闭时会把 WAL checkpoint 进主库并 unlink `-wal`；sidecar 发现路径消失或 inode（`dev`/`ino`）变化后，先把已打开但已 unlink 的 inode 中剩余已提交帧全部读出并暂存，再释放该 fd；随后同路径新建的 WAL 因 salt 不同按 chain reset 处理。非 Unix 平台仍是每次 tick 重新 open，两次 tick 之间被提交又删除的帧可能丢失。
- **恢复**：`run`（及 `restore`）开始前把 `seq > state.seq` 的 `patch-NNNNNNNN.dsp` 重放到 `snapshot.db` 并清理旧 patch。
- **策略**：`DEFAULT ← 持久化 policy.json ← CLI 参数`。`local_storage_limit_bytes` 为协议兼容而持久化并在 `policy.json`/`status` 中展示，sidecar 本身不强制执行（本地卷由应用侧负责）。

## CLI

```text
netvfs-sidecar seed --durable-dir DIR --snapshot FILE [--page-size N] [--flush-interval-ms N --max-pages N --max-bytes N --local-limit N]

netvfs-sidecar run --durable-dir DIR --wal-path FILE [options]
  --snapshot-path FILE --patches-dir DIR --state-path FILE
  --control ADDR            默认 tcp:127.0.0.1:0（或 unix:/path）
  --ttl-ms N                默认 10000（最小 1000）
  --wait-lease-ms N         默认 ttl + 2000
  --lease-token TOKEN --takeover --no-recover
  --tick-interval-ms N      默认 20（最小 5） --no-auto
  --drain-timeout-ms N      Unix SIGTERM/SIGINT 后继续发布的上限 ms，供应用写完；
                            0 = 只做最终 flush（默认 0）
  --drain-quiet-ms N        WAL 缺失/0 字节且 N ms 无活动后提前结束排空（默认 1000）
  --finish-timeout-ms N     排空后最终 flush/回复/租约释放的收尾预算（默认 5000）
  --flush-interval-ms N --max-pages N --max-bytes N --local-limit N

netvfs-sidecar restore --durable-dir DIR --target FILE [--ttl-ms N --wait-lease-ms N --lease-token TOKEN --takeover --no-recover]

netvfs-sidecar ctl --control ADDR [--timeout-ms N] [--expect-unfenced]
  [--drain-timeout-ms N --drain-quiet-ms N --finish-timeout-ms N] [COMMAND]
```

典型流程：

```bash
# 0. 先 checkpoint 数据库（无写入进程），再 seed 到 durableDir
netvfs-sidecar seed --snapshot /hot/state/agents/main/agent/openclaw-agent.sqlite \
  --durable-dir /pvc/agent-durable --page-size 4096

# 1. 启动 sidecar（独立容器或 exec），再启动应用
netvfs-sidecar run --durable-dir /pvc/agent-durable \
  --wal-path /hot/state/agents/main/agent/openclaw-agent.sqlite-wal \
  --control unix:/var/run/nv/sidecar.sock --ttl-ms 10000 --flush-interval-ms 100

# 2. 观测与控制
netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock --expect-unfenced status
netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock flush
netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock stop   # 最终排空/flush + 释放租约
netvfs-sidecar ctl --control unix:/var/run/nv/sidecar.sock --drain-timeout-ms=12000 \
  --drain-quiet-ms=1000 --finish-timeout-ms=5000 drain            # 有界等待应用关闭

# 3. 冷恢复（先停应用）
netvfs-sidecar restore --durable-dir /pvc/agent-durable \
  --target /hot/state/agents/main/agent/openclaw-agent.sqlite
```

`seed` 在源库有非空 `-wal` 时会告警（缺页）；先 checkpoint。`restore` 校验快照大小与 `state.json` 一致、文件头是 SQLite，原子复制到 `--target`，删除 `<target>-wal` 与 `<target>-shm`，并释放租约。`ctl` 发送一行 JSON 命令并打印回复：`ok=true` 退出 0（带 `--expect-unfenced` 时还要求 `fenced!=true`），回复失败退出 1，用法/传输错误退出 2。

`stop` 与 `drain` 只在 sidecar 排空并 flush 全部已提交 WAL 帧且释放租约后才回复；回复包含 `flushed`、`final_flush_ok`、`released`、`fenced`、`state`，以及可选的 `last`/`error`。`drain` 会持续发布，直到 `--drain-timeout-ms` 到期，或 WAL 缺失/为空且连续 `--drain-quiet-ms` 无变化，然后收尾。对 `ctl drain`，请求默认 `--drain-timeout-ms=15000`、`--drain-quiet-ms=1000`；`--finish-timeout-ms` 会加到客户端等待时间上（默认客户端超时 = drain + finish + 2000 ms），服务端的收尾预算来自 `run`。最终 flush 会执行到底，不会被预算中途截断；硬边界是 `terminationGracePeriodSeconds`。Unix 上 SIGTERM/SIGINT 触发同样的收尾；`run` 的 `--drain-timeout-ms`（默认 0）可让信号路径先继续发布一段时间。

## 控制面

`tcp:host:port`（默认 `127.0.0.1:0` 随机端口，stdout 打印 `control_listening tcp:127.0.0.1:<port>`）或 `unix:/path`（Linux）上的按行 JSON 协议。命令：`status`、`ping`、`flush`、`pause`、`resume`、`stop`、`drain`，每个请求返回一行 JSON。`run` 在 stderr 输出事件 JSON（`ready`、`recovered`、`publish_failed`、`renew_failed`、`signal`、`drain_complete`、`stopped`）。`status` 包含 `state`（`seq`、`db_size`、`page_size`、`updated_at`）、`fenced`/`fenced_reason`、`paused`、`draining`、`staged_*`、`counters`、`policy`、`wal_bytes`、`lease`（`epoch`、`expires_at_ms`、`ttl_ms`）与 `now_ms`。`drain_complete` 含 `reason`（`quiet` 或 `timeout`）、`seq`、`wal_bytes`、`elapsed_ms`；`stopped` 含 `seq`、`fenced`、`flushed`、`final_flush_ok`、`released` 与 `counters`。

## Kubernetes 部署（形态 B）

- `replicas: 1` + `Recreate`；只有 sidecar 挂载 PVC，应用与 sidecar 共享 `/hot` `emptyDir`；禁止第二个写者（驱动 facade、sidecar、doctor、CLI）访问同一 `durableDir`。
- 优先使用 Kubernetes 1.29+ 原生 sidecar（`initContainers` 且 `restartPolicy: Always`）。原生 sidecar 在所有主容器结束后才终止，因此应用会先完成优雅关闭期间的写入，sidecar 随后收到 SIGTERM；Unix 上 SIGTERM/SIGINT 会执行最终 WAL 排空、flush 与租约释放。
- 普通容器会同时收到 SIGTERM。仅在 `preStop` 调 `ctl stop` 可能让 sidecar 在应用仍处于优雅关闭写入期时提前退出，这些 WAL 帧会随 `emptyDir` 丢失（验证报告 §22.4 已复现）。普通容器需给 `run` 配 `--drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000`，并在 `preStop` 用相同预算调 `ctl ... drain`；`terminationGracePeriodSeconds` 必须大于 drain 超时 + 收尾预算 + 余量（例如 30 s）。`ctl stop` 现在无论是 `preStop` 还是手动调用都会同步完成最终排空/flush 与租约释放；完全不调用时租约在 `ttl`（默认 10 s）后过期。
- 生产环境建议等 sidecar 监听并就绪后再放量给应用（或接受 sidecar 启动前应用写入的 WAL 在 sidecar 启动后被补采）。
- 恢复顺序：停应用 → 确认 sidecar 已停或调用 `ctl stop`（同步完成最终排空/flush 与租约释放）→ `restore` → 启动应用。Pod 重启后 `/hot` 为空：从 durable `restore`，或用可信快照重新 `seed`；新的 `seed` 会令 `seq=0` 并覆盖 `snapshot.db`。

```yaml
spec:
  replicas: 1
  strategy: { type: Recreate }
  template:
    spec:
      terminationGracePeriodSeconds: 30          # ≥ 租约 ttl(10s) + flush 余量
      initContainers:
        - name: netvfs-sidecar                   # K8s 1.29+ 原生 sidecar：先启动、最后终止
          image: registry.example/netvfs-sidecar:0.1.0
          restartPolicy: Always
          args:
            - run
            - --durable-dir=/pvc/agent-durable
            - --wal-path=/hot/state/agents/main/agent/openclaw-agent.sqlite-wal
            - --control=unix:/var/run/nv/sidecar.sock
            - --ttl-ms=10000
            - --tick-interval-ms=20
            - --flush-interval-ms=100
          resources:
            requests: { cpu: 50m, memory: 64Mi }   # 典型起始值，见下表
            limits: { cpu: "500m", memory: 256Mi }
          volumeMounts:
            - { name: hot, mountPath: /hot }
            - { name: hot-ctl, mountPath: /var/run/nv }
            - { name: durable, mountPath: /pvc }
          startupProbe:
            exec:
              command: ["/usr/local/bin/netvfs-sidecar", "ctl", "--control=unix:/var/run/nv/sidecar.sock", "--expect-unfenced", "--timeout-ms=2000", "status"]
            periodSeconds: 1
            failureThreshold: 30
          readinessProbe:
            exec:
              command: ["/usr/local/bin/netvfs-sidecar", "ctl", "--control=unix:/var/run/nv/sidecar.sock", "--expect-unfenced", "--timeout-ms=2000", "status"]
            periodSeconds: 2
            failureThreshold: 3
          livenessProbe:
            exec:
              command: ["/usr/local/bin/netvfs-sidecar", "ctl", "--control=unix:/var/run/nv/sidecar.sock", "--expect-unfenced", "--timeout-ms=2000", "status"]
            periodSeconds: 10
            failureThreshold: 3
      containers:
        - name: app
          command: ["openclaw", "gateway", "run", "--allow-unconfigured"]
          env:
            - { name: HOME, value: /hot/home }
            - { name: OPENCLAW_STATE_DIR, value: /hot/state }
          volumeMounts:
            - { name: hot, mountPath: /hot }
          readinessProbe:                        # 应用自己的探针，不要打开 durableDir
            httpGet: { path: /healthz/ready, port: 8080 }
      volumes:
        - name: hot
          emptyDir: { sizeLimit: 512Mi }       # ≥ 本地库 + -wal/-shm 余量
        - name: hot-ctl
          emptyDir: { medium: Memory, sizeLimit: 4Mi }
        - name: durable
          persistentVolumeClaim: { claimName: openclaw-durable-pvc }
```

普通容器 fallback（沿用同样的 volumes 与探针，把 `netvfs-sidecar` 放回 `containers`）：

```yaml
      terminationGracePeriodSeconds: 30          # > drain-timeout + 收尾预算 + 余量
      containers:
        - name: app
          # ...
        - name: netvfs-sidecar
          args:
            - run
            - --durable-dir=/pvc/agent-durable
            - --wal-path=/hot/state/agents/main/agent/openclaw-agent.sqlite-wal
            - --control=unix:/var/run/nv/sidecar.sock
            - --ttl-ms=10000 --tick-interval-ms=20 --flush-interval-ms=100
            - --drain-timeout-ms=12000           # > 实测 OpenClaw 关闭窗口（约 10.5 s）
            - --drain-quiet-ms=1000
            - --finish-timeout-ms=5000
          lifecycle:
            preStop:
              exec:
                command:
                  - /usr/local/bin/netvfs-sidecar
                  - ctl
                  - --control=unix:/var/run/nv/sidecar.sock
                  - --drain-timeout-ms=12000
                  - --drain-quiet-ms=1000
                  - --finish-timeout-ms=5000
                  - --timeout-ms=20000
                  - drain
```

资源声明典型值（默认策略 `max_delta_bytes=1 MiB`、`max_delta_pages=256`、20 ms tick、100 ms flush 的起始值）：

| 资源 | Request | Limit | 取值依据 |
|---|---|---|---|
| CPU | `50m` | `500m` | 大部分时间空闲；突发来自页合并、patch 编码与 flush 时的 NFS `fsync` |
| 内存 | `64Mi` | `256Mi` | 二进制约 1 MiB，staged 帧/页按 flush 有界；上调 `--max-bytes` 时按 ≥ 4× `max_delta_bytes` + 64 MiB 估算（例如 16 MiB delta 配 512 MiB 限制） |
| 临时存储 | — | `4Mi`（socket 用内存 emptyDir） | sidecar 除控制 socket 外不写本地数据 |
| PVC 容量 | — | ≥ 实时库大小 × 2.2 | 稳态 ≈ 实时库 + 最新 patch；`seed` 复制时会在同目录写临时副本，需约 2× 瞬时空间（421 MB 库 → 约 843 MB 峰值） |

## 本仓库验证

- Rust 测试：Ubuntu 24.04（rustc 1.98.0）51/51 通过；MSRV 1.71.0 工具链（vendored 依赖）同样完成构建并通过 51/51；Windows（rustc 1.94.0）40/40 通过。
- Node 24 互通（`sidecar/test/node-interop.ts`）：捕获 5 次提交，发布 `patch-00000005.dsp`，校验 `state.json` 与 `snapshot.db`，租约已释放。
- k3s 上真实 OpenClaw `2026.10.9` 端到端（2026-12-24）：`seed` 421,224,448 B agent 库耗时 1.6 s；Gateway 通过 WS 返回 `health`/`sessions.list`/`chat.history`；`chat.send` 追加第二条 user 消息；sidecar 发布 8 个 patch（清理 7 个，`seq=8`，`snapshot.db` 421,228,544 B）；`restore` 耗时 1.7 s 且 SHA-256 与快照一致；Gateway 从恢复后的本地库重启，WS 探针仍返回两条消息。见 [`../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`](../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json) 与 [`../docs/zh-CN/validation-report.md`](../docs/zh-CN/validation-report.md) §22。
- k3s 上用 `v0.2.5` 发布二进制复跑（2026-12-24）：发布的 `netvfs-sidecar-0.1.0-linux-x86_64` 捕获 12 次提交并写成 9 个 patch（`seq=10`、`db_size=421,240,832`）；Gateway SIGTERM 后 durable 快照与正常关闭的本地库逐字节一致（`SHA-256 9b429fbd…ab4d66f5`，0 页不同）；`restore` 耗时 1.0 s，冷重启后的 WS 探针 5/5 通过且历史完整。同一 Pod 内确定性的 Node 24 `node:sqlite` 测试在下一个 2 s tick 前由 `DatabaseSync.close()` 删除 `-wal`/`-shm`，sidecar 从已 unlink 的 inode 排空提交，发布 `seq=2`，`restore` 返回 `seed`/`row1`/`row2` 且 `integrity_check=ok`。见 [`../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`](../examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json) 与 §22.3。
- k3s 上 Pod 终止顺序验证（2026-12-24；`v0.2.5` 之后工作树二进制，SHA-256 `0933f4a3…a95076`）：Node 24 `node:sqlite` WAL+NORMAL 应用在 SIGTERM 后约 4.6 s 内写入 24 条 shutdown 行。基线（普通容器 + `preStop: ctl stop`）的 sidecar 比应用早 4.59 s 退出，24 条中丢 23 条（`seq=2`）；原生 sidecar（K8s 1.29+）与普通容器 fallback（`--drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000` + `preStop: ctl drain`）均持久化 24/24 条（`seq=25`，restore `integrity_check=ok` 且恢复库 SHA-256 与快照一致）。见 [`../examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json`](../examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json) 与 §22.4。
- 上述 e2e 的范围：同步的是 OpenClaw agent 库（`agents/main/agent/openclaw-agent.sqlite`），较小的 state 库留在本地 `/hot`；Pod 终止矩阵用的是合成应用。未覆盖持续模型 turn 负载、SIGKILL/宽限期超时与掉电测试。

## 限制与边界

**OpenClaw/SQLite-on-NFS 基线问题（没有本仓库时同样存在）**：SQLite 在 NFS 上的锁与 WAL 兼容性、把活动 WAL 模式库直接拷到 NFS 导致 `database is locked`、多句柄并发打开、NFS `hard` 挂载阻塞系统调用、Kubernetes PID 1/终止语义。sidecar 不解决这些问题，应用仍写本地 SQLite。

**sidecar 自身约束**：

- 首次必须先 `seed`（源库已 checkpoint）。每个 `durableDir` 只允许一个 sidecar，PVC 只由 sidecar 写入。
- sidecar 必须在应用写满并 checkpoint/截断 WAL 之前采到提交。WAL 游标在内存中；重启后从当前 WAL 起始位置重扫，仍在 WAL 中的提交可以恢复，但 sidecar 停机期间发生的 WAL 重置/截断会丢失已被 checkpoint 掉的帧。在 Unix 上 sidecar 存活期间的正常关闭（删除 `-wal`）通过排空已打开未链接 inode 处理（见上文「进程正常退出时 WAL 被删除」）。
- 没有进程内写门禁：与形态 A 不同，应用无法在 `ERR_FENCED`/`ERR_SYNC_STALE` 时拒绝写入；需依赖 `ctl status`/`--expect-unfenced`、告警与 Kubernetes 探针；sidecar 不强制执行 `local_storage_limit_bytes`。
- 优雅关闭预算：Unix 上 SIGTERM/SIGINT 与 `ctl stop`/`ctl drain` 都会执行最终 WAL 排空、flush 与租约释放。`--drain-timeout-ms`（`run` 默认 0，`ctl drain` 默认 15000）在信号后保留一段有界发布窗口；`--drain-quiet-ms`（默认 1000）在 WAL 缺失/为空且无变化后提前结束排空；`--finish-timeout-ms`（默认 5000）用于排空后的收尾/回复等待预算。最终 flush 会执行到底，不会被中途截断，因此 `terminationGracePeriodSeconds` 必须大于 drain 超时 + 收尾预算 + 余量。SIGKILL/掉电仍会丢失未发布 WAL 帧。普通 Kubernetes 容器并发收 SIGTERM 时，应使用有界 `drain` 或原生 sidecar 的顺序保证；仅 `preStop: ctl stop` 可能在应用写完优雅关闭数据前退出（验证报告 §22.4）。
- `restore` 要求先停应用，不能对存活数据库执行。
- 形态 C（SQLite owner/broker sidecar）与形态 A 的进程内 handle broker 仍未实现；sidecar 是发布/恢复组件，不是数据库代理。
- 仅在 Linux glibc 与 Windows 测试环境验证；尚未提供 musl 静态构建，也未做故障注入或掉电验证。
