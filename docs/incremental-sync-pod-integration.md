# Incremental Sync Pod Deployment Preconditions and Integration Schema

**English** | [简体中文](zh-CN/incremental-sync-pod-integration.md)

This page documents the deployment preconditions for incremental sync (`SnapshotApplySyncDatabase`, `SnapshotApplyDatabase`, `DeltaStreamDatabase`) in a Kubernetes pod, the shape-B native Rust publisher sidecar, and the recommended integration schema (config, file layout, API shape, lifecycle, probes, and error handling) for OpenClaw or other services. For performance and validation data see [`validation-report.md`](validation-report.md) §19–§22.

## 1. Summary and scope

- Incremental sync has two implemented deployment shapes:
  - **Shape A**: a library embedded in the owner process (single-writer lease, `LeaseHeartbeat`, `PublisherWorkerHost` share the owner's lifecycle).
  - **Shape B**: a native Rust publisher sidecar (`sidecar/`, `netvfs-sidecar 0.1.0`) that owns the lease, `durableDir` on the PVC, WAL tailing, publication and restore while the app keeps writing a plain local SQLite DB. See §1.3 and [`sidecar/README.md`](../sidecar/README.md).
  Shape C (SQLite owner/broker sidecar) and a process-wide handle broker for shape A remain unimplemented.
- In shape A the owner process is normally the container main process (**PID 1**), so this precondition cannot be bypassed there:

  > **One pod, one owner process (PID 1) exclusively owns `durableDir` and `localPath`; every database access in the pod (main thread, worker threads, child processes) must go through the same facade instance in that owner process and reuse its handles; if PID 1 exits or blocks, the in-process workers exit or stall with it, and the lease TTL + fencing + probe restart provide the fallback.**

- Shape B moves the lease/publication/restore lifecycle into its own container: the app writes a plain local SQLite DB (`WAL` on `emptyDir`), the sidecar is the only writer of `durableDir` on the PVC, and the sidecar never modifies the local DB while the app runs. The app is not the lease owner and may keep opening SQLite from multiple threads/child processes (as the real OpenClaw binary does). Shape B is verified end to end in §1.3 and [`validation-report.md`](validation-report.md) §22.
- Shape A is suitable for: a single-writer pod (for example the OpenClaw Gateway main process or another service main process) using a local hot DB (`WAL+NORMAL`) plus a materialized `snapshot.db` on a PVC.
- Shape A is not suitable for: multiple processes writing the same `localPath`/`durableDir`; a separate process performing WAL capture/publication; or the real OpenClaw shape where several worker threads/child processes open the state DB directly (§18.3, the P0 handle-broker gap in [`extension-capabilities.md`](extension-capabilities.md) §3). Shape B is the current answer for that last case when the app can write a local DB without the SnapshotApply facade.

### 1.1 The three deployment shapes (choose first)

| Shape | Data-plane ownership | Stability benefit | Cost / status | When to use |
|---|---|---|---|---|
| **A. Embedded in the owner process (current implementation, verified)** | Main thread writes the local hot DB; in-process `LeaseHeartbeat` + `PublisherWorkerHost` handle renewal and publication | No IPC, lowest latency; covered by driver tests and the stability harness | Shares the owner process's (usually PID 1) fate; direct SQLite opens from multiple threads/child processes in the pod still race (§6) | Single-writer pod with one process, or all DB access funnelled through one facade; default choice |
| **B. Publisher sidecar (implemented in Rust, verified)** | App writes the local hot DB (`emptyDir`) with stock SQLite; the sidecar exclusively owns `durableDir`, the lease, restore, and publication | App container restarts/upgrades do not churn the lease or redo restore; only the sidecar mounts the PVC; the app may use multiple threads/processes/handles; the sidecar needs no Node runtime; the HTTP sync gate aggregates across DBs | A separate process to deploy and observe; the sidecar must be alive to capture WAL commits before SQLite checkpoints/truncates the WAL; no in-process write gate in the app (the gate only affects readiness/Service); sidecar shares the NFS-hang limit | Lifecycle decoupling is needed, or the app opens SQLite from many threads/child processes (e.g. OpenClaw); see §1.3 |
| **C. Owner/broker sidecar (not implemented; redesign-scale)** | Sidecar owns SQLite entirely; the app talks through synchronous IPC | Eliminates concurrent multi-handle opens; fully isolates the lease owner from the business process | Per-statement synchronous RPC latency and `DatabaseSync` transaction semantics; reads need a separate read replica/page-sharing path | Must keep SQLite owned by one broker process over synchronous RPC |

**Decision order**: if all DB access can go through one in-process facade, choose A. If lifecycle decoupling is needed, or the app must keep stock SQLite with multiple handles/threads (real OpenClaw), choose B (`sidecar/`, verified in §1.3). Shape C and the in-process handle broker remain future work; benefit claims for C still require implementation and measurement with the same stability harness.

**Shape B implementation**: Rust (`sidecar/`, `netvfs-sidecar 0.1.0`), edition 2021, `rust-version = "1.71"` (`serde_json` → `zmij` requires 1.71; `Cargo.lock` format v3), dependencies `serde` + `serde_json` only; verified with rustc 1.71.0 (MSRV), 1.94.0 (local Windows) and 1.98.0 (Ubuntu 24.04). It writes the same on-disk protocol as the TS driver: `.dsp` (`DSDELTA1` + IEEE CRC-32 trailer, layout in `drivers/ts-sqlite/src/deltastream/wal.ts`; IEEE CRC-32 is distinct from the CRC32C page checksum in `netvfs.so`), `state.json`, `owner.json`/`leases/`, `policy.json`, and atomic write + fsync + rename semantics. A `sidecar/Dockerfile` builds the release binary in `rust:1.98-slim-bookworm` (`--locked`) and ships it on `debian:bookworm-slim` with `ENTRYPOINT ["/usr/local/bin/netvfs-sidecar"]`. Control plane: newline-delimited JSON over `tcp:127.0.0.1:<port>` or `unix:/path` (`status|ping|gate|flush|pause|resume|stop|drain`); `--gate-listen` serves HTTP `/ready` (200/503) and `/live` (always 200), and `ping`/`gate`/HTTP read lock-free snapshots. Multi-agent mode (`--agents-root/--durable-root`) recursively discovers DBs under `agents/` (including subagent DBs created dynamically at runtime), auto-seeds/restores them, and aggregates the gate. On Unix, SIGTERM/SIGINT run a final WAL drain/flush and lease release; `--drain-timeout-ms`, `--drain-quiet-ms`, and `--finish-timeout-ms` bound the post-signal drain window and finalize/reply tail. `stop` and `drain` reply only after final flush and lease release; `drain` keeps publishing until the timeout or a quiet WAL window. A `netvfs-sidecar ctl` client serves probes and `preStop`. In shape B the app write path never crosses this control plane.

### 1.2 Minimal landing path and verification checklist (shape A)

1. **Config**: pass `localPath` (`emptyDir`) and `durableDir` (PVC) per §4.1; run one pod with `replicas: 1` + `Recreate`, started via exec so the service is PID 1. For the production performance path set `runtimeOps: false` and `metrics: false` (see [`validation-report.md`](validation-report.md) §21.2); enable `runtimeOps` when diagnosing. To match `openOpenClawDatabaseSync` pragmas, pass `busyTimeoutMs: 30000`, `cacheSizeKiB: 65536`, and `foreignKeys: true` explicitly (facade defaults are in §4.1).
2. **Handle convergence**: route every read/write and read-only access from the main thread, worker threads, and child processes through the owner singleton in §5.3; never open SQLite directly.
3. **Lifecycle**: Open → readiness is `db.isOpen && db.syncStatus().healthy && !db.fenced`; SIGTERM → stop writes → `flush()` → `close()` → exit.
4. **Failure handling**: `ERR_SYNC_STALE` clears after the target recovers and `flush()` succeeds; `ERR_FENCED` / `ERR_SYNC_WORKER_EXIT` require restarting the owner process; `SQLITE_IOERR_DATA` stops serving that DB and restores from durable.
5. **Verification commands and evidence (passing in this repo)**:
   - `cd drivers/ts-sqlite && npm run typecheck`: pass
   - `node --test test/*.test.ts`: 72 tests, 68 pass, 4 skipped (need native `.so`), 0 fail
   - `node bench/incremental-sync-stability.ts --out bench/results/incremental-stability-local.json`: 14/14; the k3s `/hot` and `/pvc` records are also 14/14
   - Performance-mode evidence: `bench/results/metrics-overhead-{before,after}.json` ([`validation-report.md`](validation-report.md) §21.2)
   - Not verified yet: shape C, the cross-process handle broker for embedded shape-A facades. Shape B is verified — see §1.3.

### 1.3 Shape B deployment: native Rust publisher sidecar (verified)

```text
Pod (replicas=1, strategy=Recreate)
├─ app container (container PID 1, e.g. OpenClaw Gateway, stock SQLite)
│   └─ writes /hot/state/.../openclaw-agent.sqlite (+ -wal/-shm) directly; may open many handles/threads
├─ netvfs-sidecar container (container PID 1, Rust, only PVC writer)
│   ├─ lease owner (owner.json + leases/claim-<epoch>), renews every max(200, ttl/3) ms
│   ├─ ticks every 20 ms by default: WAL capture → staged pages → patch journal → snapshot.db → state.json → prune
│   ├─ multi-agent mode (--agents-root/--durable-root): recursive discovery (incl. dynamic subagent DBs) + global state/openclaw.sqlite → auto seed/restore → aggregate gate
│   ├─ control plane: unix:/var/run/nv/sidecar.sock (or tcp:127.0.0.1:<port>) — status/ping/gate/flush/pause/resume/stop/drain
│   ├─ HTTP gate (--gate-listen): GET /ready (200/503), GET /live (200)
│   └─ Unix SIGTERM/SIGINT: bounded drain (`--drain-timeout-ms`, `--drain-quiet-ms`) → final WAL flush → lease release (reply/finalize budget `--finish-timeout-ms`)
├─ /hot     (emptyDir, shared by app + sidecar) : local hot DB + -wal/-shm, control socket dir
└─ /pvc     (PVC/NFS, mounted in sidecar only)  : durableDir (snapshot.db, patches/, state.json, policy.json, owner.json, leases/; multi-agent uses <id>/, .dbs/<relative-path>/ and .state/openclaw.sqlite/)
```

Minimal landing sequence (OpenClaw should use multi-agent mode; for single-DB mode replace `--agents-root/--durable-root` with `--durable-dir/--wal-path`):

1. **Multi-agent mode**: `netvfs-sidecar run --agents-root /hot/state/agents --durable-root /pvc/agent-durable --control unix:/var/run/nv/sidecar.sock --gate-listen 0.0.0.0:19090 --sync-stall-timeout-ms 30000 --discover-interval-ms 200`. On startup it automatically restores durable DBs missing locally; for a newly discovered local DB it copies the primary DB to `snapshot.db` (`seq=0`) and starts capturing from the WAL head; at runtime it rescans every `--discover-interval-ms` for new DBs (including the global `state/openclaw.sqlite`, `codex-home/*.sqlite` created by `openclaw agents add`, and `openclaw-agent.sqlite`/`thread_history_1.sqlite` created on the first `chat.send`). When `--agents-root` is named `agents`, the global DB defaults to `<agents-root>/../state/openclaw.sqlite` and maps to `<durable-root>/.state/openclaw.sqlite`; use `--state-db PATH` to override or `--no-state-db` to disable. For single-DB mode, `run --durable-dir ... --wal-path <db>-wal` auto-bootstraps an empty durable root from the local DB (default derived by stripping `-wal`, overridable with `--local-db`) before acquiring the lease, then captures WAL frames; the local DB must exist when single-DB `run` starts, otherwise use multi-agent mode or restart the sidecar after the DB appears. An explicit checkpoint + `seed` remains available for pre-seeded/trusted snapshots.
2. **Start order**: the sidecar recovers pending patches, acquires the lease, starts the control plane and HTTP gate, prints `control_listening <endpoint>` and `gate_listening <endpoint>` on stdout, and emits JSON events on stderr (multi-agent mode includes `seeded_new_agent_db`/`db_added`/`restored_missing_local`/`discover_failed`). With a K8s 1.29+ native sidecar the default `--drain-timeout-ms=0` suffices because main containers terminate before the sidecar; for ordinary containers add `--drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000` and stop it via `preStop: ctl drain` (below).
3. **Run the app** against the local hot DB with stock SQLite; it never opens the PVC files.
4. **Operate/probe**: point the main container readiness at the sidecar `--gate-listen` `/ready`; use `/live` (always 200) or `ctl --require-gate ping` for the sidecar's own readiness/liveness; `ping`/`gate`/HTTP read lock-free snapshots without taking the publisher lock, while `status` takes the `Shared.dbs` lock and is for troubleshooting only. `ctl --expect-unfenced status` checks `fenced!=true`; `ctl --require-gate ping` additionally requires `gate_open=true`; `... flush` for an explicit barrier; `... stop` for a synchronous final drain/flush + lease release; `... --drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000 drain` keeps publishing while the app shuts down. `status` reports `state.seq/db_size`, `fenced`/`fenced_reason`, `staged_*`, `counters`, `policy`, `wal_bytes`, `lease.epoch/expires_at_ms`; multi-agent mode adds `db_count`, `databases[]`, and the aggregate `gate`.
5. **Cold recovery**: stop the app → confirm the sidecar is stopped or call `netvfs-sidecar ctl ... stop` (synchronous final drain/flush + lease release) → multi-agent mode auto-restores missing local DBs on the next start; single-DB mode runs `netvfs-sidecar restore --durable-dir /pvc/agent-durable --target /hot/state/agents/main/agent/openclaw-agent.sqlite` (recovers pending patches, validates size/header, atomically copies `snapshot.db`, removes stale `-wal`/`-shm`, releases the lease) → start the app. After an emptyDir is recreated, alternatively `seed` from a trusted snapshot (resets `seq=0`).
6. **Sync gate**: per-DB `pending_bytes = max(live unread WAL bytes, last capture hint) + staged estimate`; unread WAL reads the frame header at the cursor and ignores stale tail frames whose `pgno==0` or whose frame salt differs from the WAL header salt (real OpenClaw WAL is not truncated after checkpoint). The aggregate gate closes when `pending_bytes>0` lasts longer than `--sync-stall-timeout-ms` or the sidecar is `fenced`/`stopping`; zero DBs/zero writes keep it open. The gate only makes the main container NotReady and removes it from Service endpoints; it never blocks local writes in the app process.

Kubernetes sketch (full manifest in [`examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml`](../examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml) and [`sidecar/README.md`](../sidecar/README.md)):

```yaml
spec:
  replicas: 1
  strategy: { type: Recreate }
  template:
    spec:
      terminationGracePeriodSeconds: 30          # >= lease ttl (10s) + flush margin
      initContainers:
        - name: netvfs-sidecar                   # K8s 1.29+ native sidecar: terminates after app containers
          image: registry.example/netvfs-sidecar:0.1.0
          restartPolicy: Always
          args:
            - run
            - --agents-root=/hot/state/agents
            - --durable-root=/pvc/agent-durable
            - --control=unix:/var/run/nv/sidecar.sock
            - --gate-listen=0.0.0.0:19090
            - --sync-stall-timeout-ms=30000
            - --ttl-ms=10000 --tick-interval-ms=20 --discover-interval-ms=200 --flush-interval-ms=100
          ports: [{ name: gate, containerPort: 19090 }]
          resources:
            requests: { cpu: 50m, memory: 64Mi }
            limits: { cpu: "500m", memory: 256Mi }
          volumeMounts:
            - { name: hot, mountPath: /hot }
            - { name: hot-ctl, mountPath: /var/run/nv }   # emptyDir medium: Memory, sizeLimit 4Mi (socket)
            - { name: durable, mountPath: /pvc }
          readinessProbe:
            httpGet: { path: /live, port: 19090 }
            periodSeconds: 2
            failureThreshold: 3
          livenessProbe:
            httpGet: { path: /live, port: 19090 }         # do not use ctl status (takes the publisher lock)
            periodSeconds: 10
            failureThreshold: 3
      containers:
        - name: app                              # stock SQLite on /hot, no PVC mount
          volumeMounts: [{ name: hot, mountPath: /hot }]
          readinessProbe:                        # points at the sidecar sync gate
            httpGet: { path: /ready, port: 19090 }
            periodSeconds: 1
            timeoutSeconds: 2
            failureThreshold: 1
            successThreshold: 1
      volumes:
        - name: hot
          emptyDir: { sizeLimit: 2Gi }           # >= local DB + WAL headroom
        - name: hot-ctl
          emptyDir: { medium: Memory, sizeLimit: 4Mi }
        - name: durable
          persistentVolumeClaim: { claimName: openclaw-durable-pvc }
```

Ordinary-container fallback (all containers receive SIGTERM concurrently; without bounded drain a `preStop: ctl stop` can finish while the app is still writing, §22.4):

```yaml
      terminationGracePeriodSeconds: 30          # > drain-timeout + finish budget + margin
      containers:
        - name: app
          # ...
        - name: netvfs-sidecar
          args:
            - run
            - --agents-root=/hot/state/agents
            - --durable-root=/pvc/agent-durable
            - --control=unix:/var/run/nv/sidecar.sock
            - --gate-listen=0.0.0.0:19090
            - --sync-stall-timeout-ms=30000
            - --ttl-ms=10000 --tick-interval-ms=20 --discover-interval-ms=200 --flush-interval-ms=100
            - --drain-timeout-ms=12000           # > observed OpenClaw shutdown window (~10.5 s)
            - --drain-quiet-ms=1000
            - --finish-timeout-ms=5000
          lifecycle:
            preStop:
              exec:
                command: ["/usr/local/bin/netvfs-sidecar", "ctl", "--control=unix:/var/run/nv/sidecar.sock", "--drain-timeout-ms=12000", "--drain-quiet-ms=1000", "--finish-timeout-ms=5000", "--timeout-ms=20000", "drain"]
```

Typical sidecar resource declarations (starting values for default policy `max_delta_bytes=1 MiB`, `max_delta_pages=256`):

| Resource | Request | Limit | Basis |
|---|---|---|---|
| CPU | `50m` | `500m` | mostly idle; bursts are page coalescing/encoding + NFS `fsync` on flush |
| Memory | `64Mi` | `256Mi` | binary ~1 MiB; staged frames/pages bounded per flush. When raising `--max-bytes`, keep the limit >= 4x `max_delta_bytes` + 64 MiB (e.g. 16 MiB deltas → 512 MiB) |
| Ephemeral storage | — | `4Mi` (memory emptyDir) | sidecar writes only the control socket locally |
| PVC capacity | — | >= 2.2x live DB size | steady state ≈ live DB + newest patch; `seed` writes a temp copy in the same directory, so allow ~2x transient (421 MB DB → ~843 MB) |

Shape-B specifics and limits:

- Only the sidecar writes `durableDir`; the app must not mount or write the PVC in this shape. `replicas: 1` + `Recreate` still applies to the pod.
- The sidecar needs no `shareProcessNamespace`; it is its own PID 1. The app does not receive fence/stall exceptions; the sidecar exposes sync state through the HTTP `/ready` gate and `ctl gate`/`ping`/`--require-gate` for main-container readiness, Service endpoint removal, and alerts. The gate does not prevent the unmodified app from continuing to write its local DB; `local_storage_limit_bytes` is recorded but not enforced by the sidecar, so cap the app `emptyDir` instead. `status` takes the publisher lock and must not be used for liveness; `ping`/`gate`/HTTP do not take that lock.
- Multi-agent mode (`--agents-root/--durable-root`) recursively discovers all `.sqlite`/`.db` files under `agents/` (depth <= 8, SQLite header validated); legacy `agents/<id>/agent/openclaw-agent.sqlite` maps to `<durable>/<id>`, other nested paths map to `<durable>/.dbs/<relative-path>`, and the global `state/openclaw.sqlite` maps to `<durable>/.state/openclaw.sqlite`. The global DB is auto-detected when `--agents-root` is named `agents`, can be overridden with `--state-db PATH`, or disabled with `--no-state-db`. It auto-restores durable DBs missing locally on startup, auto-seeds new DBs at runtime per `--discover-interval-ms`, and includes them in the aggregate gate; config files such as `openclaw.json` are not synchronized. Single-DB mode auto-bootstraps an empty durable root from a local DB present at startup (`--local-db` overrides the path derived from `--wal-path`) and fails without leaving a lease when the local DB is missing or invalid.
- Sidecar shutdown: on Unix, SIGTERM/SIGINT and `ctl stop`/`ctl drain` drain committed WAL frames, flush and release the lease before exit/replying. `--drain-timeout-ms` (default 0 on `run`, 15000 on `ctl drain`), `--drain-quiet-ms` (default 1000) and `--finish-timeout-ms` (default 5000) bound the post-signal drain window and finalize/reply wait; the final flush runs to completion and `terminationGracePeriodSeconds` is the hard bound. Use a K8s 1.29+ native sidecar (terminates last), or for ordinary containers set those budgets and `preStop: ctl drain`; plain `preStop: ctl stop` in ordinary containers can exit before the app finishes graceful writes (§22.4). Without a stop call the lease expires after `ttl` (10 s) and a new sidecar waits `ttl + 2000 ms`; across container restarts `pid_ns` changes, so the old lease is not reclaimed immediately.
- WAL capture requires the sidecar to be running before SQLite checkpoints/truncates WAL frames. Its WAL cursor is in memory; a restart rescans the current WAL, but WAL resets while the sidecar was down lose frames already checkpointed away. On Unix the sidecar keeps the `-wal` file descriptor open between ticks: when the last SQLite connection closes, checkpoints and unlinks `-wal` (the Node exit path), the sidecar drains remaining committed frames from the unlinked inode before switching to a new WAL; a recreated WAL with a new salt is a chain reset. Non-Unix platforms re-open per tick and can miss frames deleted between ticks. After `PASSIVE`/`RESTART` checkpoint the WAL file is not truncated and keeps stale frames with an old salt at its tail; the gate classifies frames by header salt and ignores those stale tail frames.
- `restore` must run with the app stopped; never run it against a live DB.
- Validation: Rust suite 66/66 on Ubuntu 24.04 (rustc 1.98.0); 55/55 on Windows (rustc 1.94.0; Unix-only shutdown/wal_unlink tests skipped); the MSRV 1.71.0 full suite was not rerun this round. `sidecar/Dockerfile` built and `--version` smoke-tested on Ubuntu Docker 29.6.1 (image 115 MB); Node 24 interop (`sidecar/test/node-interop.ts`) verified 5 commits / `patch-00000005.dsp` / lease release; real OpenClaw 2026.10.9 on k3s (agent DB 421,224,448 B) seeded in 1.6 s, served WS `health`/`sessions.list`/`chat.history`, persisted a `chat.send` follow-up, published 8 patches (`seq=8`), restored in 1.7 s with matching SHA-256, and passed the WS probe after restarting the Gateway from the restored local DB ([`validation-report.md`](validation-report.md) §22, `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`). That early run covered the agent DB only (the state DB stayed local); no model-provider creds were present in the lab (user message persisted, no assistant reply); sustained turn load and power loss were not exercised. A rerun with the published `v0.2.5` release binary additionally verified a byte-identical durable snapshot after Gateway clean close and a deterministic Node 24 `DatabaseSync.close()` WAL-unlink drain ([`validation-report.md`](validation-report.md) §22.3, `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`). The pod-termination ordering e2e ([`validation-report.md`](validation-report.md) §22.4, `examples/openclaw-migration/results/pod-termination-sidecar-k3s-20261224.json`) reproduced 23/24 lost shutdown rows for ordinary containers with `preStop: ctl stop`, and persisted 24/24 with a K8s 1.29+ native sidecar and with the bounded-drain fallback (`--drain-timeout-ms=12000 --drain-quiet-ms=1000 --finish-timeout-ms=5000`); it used a synthetic Node 24 app. The 2026-12-25 multi-agent gate validation covered 22 DBs (including subagent/codex-home DBs dynamically created at runtime by `openclaw agents add sub2` and `chat.send`), the five gate scenarios, the stale-WAL-tail fix, and `integrity_check=ok`/SHA-256 verification on 4 restored samples ([`validation-report.md`](validation-report.md) §22.5, `examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`). The 2026-12-26 fresh-Pod real-image run ([`validation-report.md`](validation-report.md) §25, `examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json`) started the sidecar against empty `/hot` and empty durable, dynamically discovered and seeded `state/openclaw.sqlite` before the first chat plus `main` and 6 `codex-home` DBs after chat (8 DBs; state `seq=29`, main `seq=7`), and restored all 8 from durable into a fresh `/hot` (state and main SHA-256 matched); Gateway history survived and a second chat advanced main `seq` to 20 and state `seq` to 41 (50/50 assertions).

## 2. Preconditions (verify before deployment)

The table is written for shape A (the app process owns the lease). Shape-B mapping:

- **#1** applies to `durableDir`: only the sidecar writes the PVC; `replicas: 1` + `Recreate` still applies to the pod.
- **#2** applies to the sidecar container's main process (`owner.json` records PID 1 inside the sidecar container); the app is not the lease owner.
- **#3** applies to shape A facades only. In shape B the app uses stock SQLite on the local volume; the sidecar never opens the local DB while the app runs (only `restore` does, with the app stopped).
- **#4** applies to the app (graceful stop of its own local DB) and to the sidecar (Unix SIGTERM/SIGINT or `ctl stop`/`ctl drain` performs final WAL drain/flush and lease release; use native sidecar ordering or bounded drain budgets for ordinary containers).
- **#5** and **#6** apply to the sidecar process and lease unchanged.
- **#7**: the local storage budget is enforced by the shape-A driver. The shape-B sidecar only records `local_storage_limit_bytes` and reports `staged_bytes`/`wal_bytes`, so cap the app `emptyDir` and alert on those counters.
- **#8** (write gate/watchdog) applies to shape A; shape B has no in-process write gate, but the sidecar provides an HTTP sync gate (`/ready`), `ctl gate`/`ping`/`--require-gate` as main-container readiness and alert signals that do not block in-app writes; use `ctl status` (`fenced`, counters) for troubleshooting.

| # | Precondition | Notes and failure mode |
|---|---|---|
| 1 | Single-writer pod | `replicas: 1` + `strategy: Recreate`; no CronJob, doctor, CLI, sidecar, or other container writing the same `durableDir`/`localPath`. A second writer gets `ERR_LEASE_HELD` (same process domain and live PID) or waits for the old lease to expire before takeover. |
| 2 | Owner process is the container main process (PID 1) | Start the service itself as the main process (exec-form entrypoint; do not let a shell wrapper swallow SIGTERM). Inside the container `owner.json` records `pid: 1`. |
| 3 | One in-process instance + handle reuse | Create one facade instance per `(localPath, durableDir)`; route reads, writes, read-only handles, worker threads, and child processes through it (`prepare/exec` or IPC/RPC). Opening `new DatabaseSync(localPath)` directly in another thread/process races with restore and triggers `quick_check`/`disk I/O error` (the real OpenClaw root cause). Read-only connections must also be allowed to hold a non-empty WAL, otherwise the clean-close alignment marker is invalidated and every open performs a full restore. |
| 4 | Process lifecycle and graceful shutdown | PID 1 traps SIGTERM/SIGINT: stop accepting writes, wait for in-flight transactions, `flush()` + `close()` (publish pending patches, release `owner.json`, stop heartbeat and publisher workers), then exit. Use `terminationGracePeriodSeconds ≥ 30` (default lease TTL 10 s plus publication margin). The shape-B sidecar's Unix SIGTERM/SIGINT handler likewise performs the final WAL drain/flush and lease release; its drain/finish budgets plus `terminationGracePeriodSeconds` bound the tail. |
| 5 | Blocking boundary | If an NFS syscall blocks uninterruptibly inside PID 1, the main thread, heartbeat worker, and publisher worker cannot renew or publish; after lease expiry write entry rejects with `ERR_FENCED`. Pair this with a liveness probe restart and bounded NFS mount options such as `hard,timeo=600,retrans=2`. |
| 6 | Lease reclaim semantics | `owner.json` records `hostname`/`pid`/`boot_id`/`pid_ns`. Within one process domain only PID 1 itself holds the lease and container PID 1 is never reused. After a pod/container restart `hostname` or `pid_ns` changes, so a new process does not reclaim the old lease immediately; it waits for expiry (`leaseWaitMs` defaults to `leaseTtlMs + 2000`) or takes over with `takeover: true` after an operator confirms the old pod is gone. Do not mix in a writer sidecar when using `shareProcessNamespace: true`. |
| 7 | Local volume and budget | Put `localPath` on pod-local storage (`emptyDir`) and `durableDir` on the PVC/NFS. Default `local_storage_limit_bytes=64 MiB`; high water triggers checkpoint/backpressure, exhaustion throws `ERR_LOCAL_STORAGE_LIMIT`. Raise the policy or batch commits for large DBs/transactions. |
| 8 | Fail-closed and recovery | Default `syncStallTimeoutMs=30000`: past the threshold write entry throws `ERR_SYNC_STALE` and fires `onSyncError` once; reads remain available. Once the target recovers, a successful `flush()` clears the stall. `ERR_FENCED` cannot be retried in place — restart the owner process/instance to reacquire a lease. |
| 9 | Not implemented yet | Shape C (SQLite owner/broker sidecar); a cross-thread/cross-process handle broker for shape A (P0, see [`extension-capabilities.md`](extension-capabilities.md) §3); multiple writers; moving `DeltaStreamDatabase` uploads off the main thread (its delta uploads still depend on main-thread metrics/manifest); shape-B app-side fence feedback. |

## 3. Topology and file schema

Shape A topology is below; the shape-B topology is in §1.3. Both shapes use the same `durableDir` file schema.

```text
Pod (replicas=1, strategy=Recreate)
├─ PID 1  owner process (service main process, e.g. OpenClaw Gateway / node service)
│   ├─ main thread      : facade instance (sync or async API)
│   ├─ heartbeat thread : LeaseHeartbeat, renews owner.json every max(100ms, ttl/3)
│   ├─ publisher thread : WAL capture → patch journal → snapshot.db → state.json → prune
│   └─ other threads / child processes : route DB calls to the main owner via MessagePort/IPC; never open SQLite directly
├─ /hot  (emptyDir)     : localPath hot DB (WAL+NORMAL) + -wal/-shm + align marker
└─ /pvc  (PVC / NFS)    : durableDir
    ├─ snapshot.db                single-file materialized SQLite snapshot
    ├─ patches/patch-NNNNNNNN.dsp page deltas (DSDELTA1 + IEEE CRC-32 trailer)
    ├─ state.json                 published sequence and DB size
    ├─ policy.json                policy snapshot (adaptive batching)
    ├─ owner.json                 current lease / fencing owner
    └─ leases/claim-<epoch>       epoch claim (prevents concurrent takeover)
```

### 3.1 `state.json` (atomically advanced by the publisher)

```json
{
  "seq": 12,
  "db_size": 7340032,
  "page_size": 4096,
  "updated_at": "2026-12-24T02:00:00.000Z"
}
```

### 3.2 `owner.json` (lease / fencing)

```json
{
  "token": "8b0e4d2c-7a1f-4d0e-9f4b-2c1a6e8d9f00",
  "epoch": 17,
  "hostname": "openclaw-0",
  "pid": 1,
  "boot_id": "0f6c9a1e-...",
  "pid_ns": "pid:[4026539999]",
  "acquired_at_ms": 1798000000000,
  "expires_at_ms": 1798000010000,
  "ttl_ms": 10000
}
```

`boot_id`/`pid_ns` are collected automatically on Linux; within the same process domain a dead PID is reclaimed immediately, while across pods/containers takeover waits for expiry (or explicit `takeover`).

### 3.3 `policy.json`

```json
{
  "schema": 1,
  "updated_at": "2026-12-24T02:00:00.000Z",
  "reason": "startup",
  "policy": {
    "version": 1,
    "delta_flush_interval_ms": 100,
    "max_delta_bytes": 1048576,
    "max_delta_pages": 256,
    "local_storage_limit_bytes": 67108864,
    "local_high_water_ratio": 0.8,
    "local_low_water_ratio": 0.5
  }
}
```

The full `policy` shape is `PolicyConfig` / `DEFAULT_POLICY` in `drivers/ts-sqlite/src/deltastream/types.ts`; startup merges `DEFAULT_POLICY ← persisted policy.json ← caller opts.policy`, and `updatePolicy()` updates it and pushes it to the publisher worker at runtime.

### 3.4 Local files

- `localPath`: local hot DB in `WAL + NORMAL`, with `-wal` / `-shm` sidecars.
- `.<basename>.netvfs-align.json`: written by a clean `close()` (`schema: 1`; records durable `state`/`snapshot` stats and local stats). The next open skips the full copy and `quick_check` only when durable state is unchanged, no pending patch exists, and no un-checkpointed local WAL/journal exists. Any change, fence, or crash falls back to a full restore.

## 4. Integration config schema

### 4.1 Driver options (recommended service `incrementalSync` block)

```ts
interface IncrementalSyncPodConfig {
  localPath: string;            // required: /hot/.../hot.db (emptyDir)
  durableDir: string;           // required: /pvc/.../state (PVC/NFS)
  leaseTtlMs?: number;          // default 10000 (min 1000)
  leaseWaitMs?: number;         // default leaseTtlMs + 2000; 0 fails immediately
  takeover?: boolean;           // default false; use true only for an orchestrated cutover
  leaseToken?: string;          // default random UUID
  autoStart?: boolean;          // default true (publisher worker auto tick)
  tickIntervalMs?: number;      // default 20
  verifyRestore?: boolean;      // default true (PRAGMA quick_check after restore)
  syncStallTimeoutMs?: number;  // default 30000; 0 disables the watchdog
  onSyncError?: (err: SyncStaleError, status: SyncHealthSnapshot) => void;
  fastLocalPath?: boolean;      // keep snapshot-apply even when durableDir is local POSIX
  busyTimeoutMs?: number;       // default 30000
  cacheSizeKiB?: number;        // facade default 16384; pass 65536 explicitly to match openOpenClawDatabaseSync
  foreignKeys?: boolean;        // unset by default (SQLite default OFF); pass true explicitly to match the OpenClaw adapter
  runtimeOps?: false | { enabled?: boolean; dbPath?: string; dbName?: string; traceId?: string; exportPath?: string | null; flushThreshold?: number }; // enabled by default (writes local runtime-ops.db); set false for the performance path
  metrics?: boolean | SqliteMetricsOptions; // default false
  policy?: Partial<PolicyConfig>;
}
```

### 4.2 Example config / env mapping

```json
{
  "incrementalSync": {
    "localPath": "/hot/state/hot.db",
    "durableDir": "/pvc/incremental-state",
    "leaseTtlMs": 10000,
    "leaseWaitMs": 12000,
    "syncStallTimeoutMs": 30000,
    "verifyRestore": true,
    "runtimeOps": false,
    "metrics": false,
    "policy": {
      "delta_flush_interval_ms": 100,
      "max_delta_pages": 256,
      "max_delta_bytes": 1048576,
      "local_storage_limit_bytes": 67108864
    }
  }
}
```

### 4.3 Pod deployment constraints (Kubernetes)

```yaml
spec:
  replicas: 1
  strategy: { type: Recreate }
  template:
    spec:
      terminationGracePeriodSeconds: 30   # >= ttl + flush/close margin
      # do not co-locate a writer sidecar under shareProcessNamespace
      containers:
        - name: service
          # exec-form so the service becomes PID 1 and receives SIGTERM
          command: ["node", "service.mjs"]
          env:
            - { name: LOCAL_PATH, value: /hot/state/hot.db }
            - { name: DURABLE_DIR, value: /pvc/incremental-state }
            - { name: SYNC_STALL_TIMEOUT_MS, value: "30000" }
          volumeMounts:
            - { name: hot, mountPath: /hot }
            - { name: durable, mountPath: /pvc }
          readinessProbe:
            httpGet: { path: /healthz/ready, port: 8080 }   # reads in-memory state only; never opens SQLite/durable files
            periodSeconds: 2
          livenessProbe:
            httpGet: { path: /healthz/live, port: 8080 }
            periodSeconds: 5
            failureThreshold: 3
      volumes:
        - { name: hot, emptyDir: {} }
        - name: durable
          persistentVolumeClaim: { claimName: durable-pvc }
```

Probe contract: `/healthz/ready` checks `db.isOpen && db.syncStatus().healthy && !db.fenced`; `/healthz/live` checks that the heartbeat is alive (`lastError`/`fenced`/`sync.stalled` from `db.stats()`) and the event loop is responsive. Probes must **not** open SQLite or read durable files themselves.

## 5. Integration API shapes

### 5.1 OpenClaw synchronous adapter (DatabaseSync-compatible)

```ts
import { openOpenClawSnapshotApplyDatabaseSync } from "sqlite-netvfs-driver";

const db = openOpenClawSnapshotApplyDatabaseSync(
  "/hot/state/hot.db",
  "/pvc/incremental-state",
  {
    leaseTtlMs: 10000,
    syncStallTimeoutMs: 30000,
    onSyncError(err, status) { markNotReady(err, status); },
    policy: { max_delta_pages: 256, max_delta_bytes: 1 << 20 },
  },
);
```

- Compatible with synchronous `prepare()/exec()` and statement `run()/get()/all()/iterate()`;
- Lifecycle/observability surface: `flush()`, `getState()`, `stats()`, `syncStatus()`, `assertSyncHealthy()`, `updatePolicy()`, `metricsSnapshot()`, `close()`;
- Keep a singleton registry keyed by `(resolve(localPath), resolve(durableDir))` inside the process; worker threads/child processes call that singleton over IPC and must **not** open their own instance.

### 5.2 Generic async adapter (transactions/batched writes)

```ts
import { openSnapshotApplyDatabase } from "sqlite-netvfs-driver";

const db = await openSnapshotApplyDatabase({
  localPath: "/hot/state/hot.db",
  durableDir: "/pvc/incremental-state",
  leaseTtlMs: 10000,
  syncStallTimeoutMs: 30000,
});
await db.write((tx) => tx.run("INSERT INTO messages(...) VALUES(...)", payload), {
  op_group: "turn_write",
  op_name: "insert_message",
});
await db.flush();   // force publication; throws ERR_FENCED/ERR_SYNC_STALE on failure
await db.close();   // stop workers and release the lease; call from the PID 1 SIGTERM handler
```

### 5.3 Single-writer handle broker pattern (required for multi-thread/child-process services)

```ts
// Inside the owner process (PID 1): one instance per durable directory
const owners = new Map<string, SnapshotApplySyncDatabase>();
export function ownerFor(cfg: IncrementalSyncPodConfig) {
  const key = `${path.resolve(cfg.localPath)}|${path.resolve(cfg.durableDir)}`;
  let db = owners.get(key);
  if (!db || !db.isOpen) {
    db = openSnapshotApplyDatabaseSync(cfg);
    owners.set(key, db);
  }
  return db;
}

// worker_threads / child_process: forward requests only; never open SQLite directly
// port.on("message", ({ sql, args, method }) => reply(ownerFor(cfg)[method](sql, ...args)));
```

### 5.4 Lifecycle sequence

1. **Open**: `acquireLease()` (`owner.json` + `leases/claim-<epoch>`) → start `LeaseHeartbeat` → restore/verify the local hot DB (pending patch replay or full copy) → start publisher worker and watchdog.
2. **Ready**: Open returned, `syncStatus().healthy === true`, `!fenced`.
3. **Steady**: traffic reads/writes through the facade; the publisher worker captures WAL and publishes; use `flush()` for explicit barriers; monitor `stats()` / `syncStatus()` / `getState().seq`.
4. **Degrade/fail**: on `onSyncError` mark NotReady; reject writes by error code; after the target recovers `flush()` clears the stall; `ERR_FENCED` requires restarting the owner process.
5. **Shutdown**: stop accepting writes → drain in-flight transactions → `close()` (publish + stop workers + release lease) → exit within `terminationGracePeriodSeconds`.

### 5.5 Error and health semantics

| Error code / field | Where | Meaning | Action |
|---|---|---|---|
| `ERR_LEASE_HELD` | open / acquire | another live writer holds the lease | wait for the old pod; use `takeover: true` only after confirming no writer exists |
| `ERR_FENCED` (`reason`: `owner_changed` / `lease_expired` / `owner_missing` / `renew_failed` / `fenced`) | write entry / flush | lease lost or stolen | stop writes and restart the owner process; do not retry around it |
| `ERR_SYNC_STALE` | write entry (watchdog) | incremental publication stalled past `syncStallTimeoutMs` | fix the durable target and recover with `flush()`; mark NotReady from the probe |
| `ERR_LOCAL_STORAGE_LIMIT` | write entry | hot + WAL + staged exceeds the local budget | trigger checkpoint/flush or raise `local_storage_limit_bytes` / batch commits |
| `ERR_SYNC_WORKER_EXIT` / `ERR_PUBLISHER_COMMAND` | `flush()` / command | publisher worker exited unexpectedly | restart the owner process |
| `SQLITE_IOERR_DATA` | read (netvfs `page_checksum=1`) | page CRC32C mismatch | quarantine/restore from durable; stop serving that DB |
| `stats().fenced` / `sync.stalled` / `sync.pendingMs` | observability | fencing / stall / unsynced duration | map to readiness and alerts |

## 6. Current boundary with OpenClaw

- **Verified**: OpenClaw-shaped workloads in single-owner-process form (sync/async facades, crash recovery, lease, watchdog, publisher worker) pass driver tests and the stability harness; the real OpenClaw binary passes WebSocket `health`, `sessions.list`, `chat.history`, and cold restart on native SQLite over local XFS and an NFSv4.2 PVC ([`validation-report.md`](validation-report.md) §18). In shape B, the unmodified real OpenClaw `2026.10.9` Gateway ran on the local `/hot` agent DB while the Rust sidecar published to the NFS PVC: WS probes passed before and after a `chat.send` follow-up (two user messages in `chat.history`), the sidecar reached `seq=8` with 8 patches written (7 pruned), and after `restore` + Gateway restart the WS probe still returned both messages ([`validation-report.md`](validation-report.md) §22, `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`). Scope: the agent DB was synced; the small state DB stayed on local `/hot`; no model-provider credentials existed in the lab (the user message persisted, no assistant reply); sustained turn load and power loss were not tested. The `v0.2.5` release-binary rerun added a page-identical snapshot comparison after clean shutdown and an explicit Node 24 WAL-unlink drain ([`validation-report.md`](validation-report.md) §22.3, `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`). The 2026-12-25 multi-agent mode validation covered 22 DBs under `agents/` (including subagent/codex-home DBs dynamically created by `openclaw agents add sub2` and `chat.send`), the five sync gate scenarios (no DB yet/no writes/publish stall/capture stall/normal writes), the stale-WAL-tail fix, and `integrity_check=ok` on 4 legacy/nested restored samples ([`validation-report.md`](validation-report.md) §22.5, `examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`). The 2026-12-26 fresh-Pod real-image run covered the global `state/openclaw.sqlite` (auto-detected, seeded before the first chat, restored into a fresh `/hot`) together with the dynamically created `agents/` DBs; it left Gateway config files (for example `openclaw.json`), sustained model-turn load, SIGKILL/power loss, multi-replica writers and single-DB sidecar-before-local-DB waiting unverified ([`validation-report.md`](validation-report.md) §25, `examples/openclaw-migration/results/openclaw-real-image-fresh-pod-sidecar-e2e-20261226.json`).
- **Not yet passing**: routing real OpenClaw into embedded SnapshotApply through a preload still fails (§18.3) because it opens the state DB from several worker threads/child processes at once and keeps read-only `DatabaseSync` connections. Shape B avoids that by leaving the app on stock SQLite; embedded shape A integration still requires precondition #3 first: either implement the process-wide handle broker / read-only proxy (P0 in [`extension-capabilities.md`](extension-capabilities.md) §3), or route every OpenClaw DB access through the owner process over IPC. Shape B's sync gate only affects readiness/Service and alerts; it does not replace shape A's in-process write gate or the handle-broker work.

## 7. References

- [`sidecar/README.md`](../sidecar/README.md): Rust publisher sidecar (shape B) protocol, CLI, control plane, Kubernetes manifest, resources, and limits
- [`sidecar/README.zh-CN.md`](../sidecar/README.zh-CN.md): 中文说明
- [`drivers/ts-sqlite/README.md`](../drivers/ts-sqlite/README.md): facade API, test matrix, and limits
- [`extension-capabilities.md`](extension-capabilities.md) §3: multi-handle single-writer P0 gap and follow-up capabilities
- [`validation-report.md`](validation-report.md) §18–§22: real OpenClaw, stability, worker, performance, and sidecar end-to-end validation
- `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224.json`: sidecar OpenClaw k3s e2e evidence (WS probes, publish counters, restore hashes)
- `examples/openclaw-migration/results/openclaw-sidecar-k3s-20261224-v3.json`: v0.2.5 release-binary rerun, clean-close page comparison, and Node 24 WAL-unlink evidence
- `examples/openclaw-migration/results/openclaw-sidecar-gate-k3s-20261225.json`: multi-agent dynamic DB creation, five-scenario sync gate, stale-WAL-tail fix, and restore verification evidence
- `examples/openclaw-migration/k8s/openclaw-sidecar-gate.yaml`: multi-agent sidecar + HTTP gate probe manifest
