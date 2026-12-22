# Adoption guide: layer-by-layer gains and combinations

`sqlite-netvfs` is one SQLite access stack with four independently adoptable layers: an OpenClaw adapter, a TypeScript driver, a loadable VFS extension, and a local-hot topology. Each layer removes a different cost. Their gains do **not** multiply mechanically, and the right combination depends on the durability target, connection model, and whether write call sites can be refactored.

The primary numbers below come from the cross-node k3s NFSv4.2 PVC validation (`docs/validation-report.md` §12): existing k3s v1.30.5 cluster; NFS server in a privileged host-network container on the Ubuntu server node (`10.254.254.105`), PV/PVC mounted over NFSv4.2 by the CentOS Stream 9 worker `k3s-103` (`10.254.254.103`) with the pod pinned there; Node 24.14.0, SQLite 3.51.2, 800-session × 20-message workload; **8 sequential runs** (`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`, all `integrity_check=ok`). NFS traffic crosses the two nodes over `10.254.254.0/24`. Throughput varied between runs, so tables show min–max and (where useful) the median; do not cherry-pick the fastest run.

## The four layers

| Layer | Component / entry point | What it changes | Constraint / default |
|---|---|---|---|
| **L1 Adapter** | `openOpenClawDatabaseSync()` and `lockingMode` in `drivers/ts-sqlite/src/openclaw-adapter.ts` | Detects storage (local / NFS / SSHFS), applies OpenClaw's journal policy, switches to `PERSIST`, `synchronous=FULL`, optional `locking_mode=EXCLUSIVE`, and can load the inline extension | `EXCLUSIVE` requires one connection per DB; it blocks other connections and snapshot sidecars; no commit batching |
| **L2 Driver** | `openOpenClawGroupCommitDatabase()` / `GroupCommitDatabase` | Combines concurrent `write(tx => ...)` callbacks into one SQLite transaction/COMMIT, with a per-callback `SAVEPOINT` for error isolation | Call sites must route writes through `write()`; process-local single writer per DB; benchmarked with 8 concurrent async writers |
| **L3 Extension** | `netvfs.so` (`netvfs` option) | VFS wrapper with operation counters, delay injection, optional `journal_cache=1` (cold `-journal` cache), and experimental `group=1` `syncfs` | `journal_cache` assumes a single writer and one real probe per DB per new process; `group=1` defaults off |
| **L4 Local-hot topology** | Adapter local policy + `WAL`/`NORMAL` local DB + 250 ms snapshot sidecar to PVC | Moves the hot commit path off NFS and publishes consistent snapshots to the PVC | Current scenario uses synchronous `DatabaseSync` plus snapshot sidecar; pod-local `emptyDir`/local PV; RPO is the snapshot interval plus one snapshot cycle; restore must be exercised |

## Measured combination matrix (cross-node k3s NFSv4.2 PVC, 8 runs)

Baseline: stock OpenClaw NFS policy (`DELETE+FULL`, synchronous `DatabaseSync`, no group commit, no extension). Throughput is turns/s; `median` is the median of the 8 run values. `1+1+1` is the cumulative stack of all optimisation components: adapter policy (`PERSIST+FULL` + `EXCLUSIVE`), driver group commit, and `netvfs.so` with `journal_cache=1`.

| Adopted combination | Layers | Turns/s (min–max, median) | vs baseline (median) | Main effect and constraints |
|---|---|---:|---:|---|
| Stock OpenClaw NFS policy | baseline | 35.4–57.2 (56.8) | 1× | Reference; strict NFS `FULL` durability; one noisy run at 35.4 |
| `PERSIST+FULL`, sync | L1 | 37.9–61.8 (59.4) | ~1.05× | Policy switch alone; little gain on this disk-backed NFS |
| `PERSIST+FULL` + `EXCLUSIVE` + `journal_cache`, sync | L1 + L3 | 73.0–126.1 (75.9) | ~1.3× | Steady read p50 0.062–0.116 ms; throughput still far below group commit |
| `PERSIST+FULL` + driver group commit | L1 + L2 | 143.1–745.4 (635.5) | ~11× | Main direct-NFS gain; requires routing writes through `write()`; high run-to-run variance |
| Group commit + `EXCLUSIVE` | L1 + L2 | 280.8–1069.0 (908.5) | ~16× | `EXCLUSIVE` cuts read p50 to 0.061–0.066 ms; best median of the direct-NFS options |
| `PERSIST+FULL` + group commit + `EXCLUSIVE` + `journal_cache` (1+1+1) | L1 + L2 + L3 | 221.7–995.5 (507.1) | ~8.9× | No stable incremental gain over group commit + `EXCLUSIVE` on this path; the VFS wrapper may cost more than the cache saves once commits are batched |
| Local-hot `WAL+NORMAL` + 250 ms snapshot sidecar | L1 + L4 (sync driver) | **1,801.3–2,291.3 (2,076.2)** | **~37×** | Quantity change comes from removing NFS fsync from the commit path; RPO ≈ 250 ms + one snapshot cycle |
| Local `WAL+NORMAL` without snapshot (RWO reference) | L1 + local | 2,506.3–3,656.9 (3,022.0) | ~53× | Reference only; no PVC snapshot, so not a drop-in RWX solution |

Snapshot sidecar in the cross-node k3s run: 5-DB cycle mean 42.8–283.2 ms (median 98.6 ms), max 43.4–338.6 ms (median 107.7 ms). The one-cycle max drives the worst observed pod-loss RPO bound to roughly 250 ms + 339 ms ≈ 590 ms; the median bound is roughly 250 + 108 ms ≈ 360 ms.

## How to read the attribution

- **Adapter (L1): about 1.0–1.3× median, up to ~1.8× on the best `PERSIST+EXCLUSIVE+journal_cache` sync run.** It is a policy and safety layer: it selects the journal mode and `lockingMode`, detects storage, and enables inline `netvfs`. Its larger value is making the other layers safe and portable.
- **Driver group commit (L2): about 11× median, with 2.5–21× spread across runs.** This is the main gain on direct NFS because it collapses many concurrent commits into one. Single-row autocommit diagnostic on the same cross-node PVC (3 runs, medians): `DELETE+FULL` 675 txn/s (p50 1.42 ms) → `PERSIST+FULL` 856 txn/s (1.15 ms) → `PERSIST+FULL+EXCLUSIVE` 1,728 txn/s (0.57 ms) → `PERSIST+NORMAL+EXCLUSIVE` 2,168 txn/s (0.45 ms). Group commit needs concurrent writers to pay off.
- **Extension cache (L3): environment-dependent, and no stable incremental throughput once group commit is enabled.** On this cross-node path, `journal_cache` with `EXCLUSIVE` helps the synchronous path (median 56.8 → 75.9 turns/s) but the 1+1+1 group-commit median (507.1) is below group commit + `EXCLUSIVE` (908.5); the VFS wrapper and run variance dominate. In the container-loopback run the same 1+1+1 combination did help relative to PERSIST sync because the PERSIST hot-journal read penalty was much larger there. Measure the target NFS implementation before enabling it.
- **Local-hot topology (L4): about 37× median over stock, about 2.3× over the best direct-NFS median.** It removes NFS fsync from the commit critical path. The price is a weaker durability contract: acknowledged writes live in the pod-local hot DB until the next published snapshot, so pod loss gives RPO ≈ 250 ms + one snapshot cycle (median ~360 ms; worst observed bound ~590 ms).
- **Composition is non-additive.** Each layer removes a different bottleneck. Once group commit is enabled, repeated hot-journal probes are no longer the main limit, so L3 can add overhead instead of throughput. Once local hot storage is used, NFS latency no longer constrains commits, so L2's marginal effect should be re-measured rather than assumed. A local-hot + group-commit combination has not been separately benchmarked yet.

## Choose a path for your deployment

| Requirement | Start with | Expected result |
|---|---|---|
| Strict per-transaction NFS `FULL`, synchronous call sites only | L1 (`PERSIST+FULL`; add `EXCLUSIVE` + L3 for one connection per DB) | ~1.3× median vs stock on this cross-node k3s PVC; fixes the PERSIST read/startup regression; stays close to stock durability |
| Strict NFS `FULL`, one process with concurrent async writers | L1 + L2 (`openOpenClawGroupCommitDatabase`, route writes through `write()`) | ~11× median on cross-node k3s NFS PVC; keep single-writer discipline; measure run variance on your NFS |
| Multi-connection, multi-host, or rolling pods sharing an RWX PVC | Stock single-writer policy or L1 with external write fencing; SQLite does not support concurrent multi-host writers | No safe multi-writer direct NFS mode; use `replicas=1`, `Recreate`, or a lease/fencing layer |
| RWX PVC, ms-scale RPO acceptable, pod-local storage available | L4 local-hot + snapshot sidecar (L1 local policy) | ~37× median over stock; RPO ≈ 250 ms + snapshot cycle (median ~360 ms; worst observed ~590 ms); test snapshot restore and stale-snapshot handling |
| RWO block device (Ceph RBD / Longhorn) | L1 with `WAL+FULL` or `WAL+NORMAL`; benchmark on the target block device | No NFS metadata penalty; validate fsync/power-loss behavior separately |
| Highest performance with lower RPO | L4 + asynchronous WAL segment replication (WSL design) | Not implemented in this repository; evaluate alongside the local-hot snapshot path |

## Reproduce

```bash
cd drivers/ts-sqlite
node bench/openclaw-e2e.ts \
  --nfs-dir /mnt/pvc --local-dir /tmp/local-hot \
  --netvfs-so ../../netvfs.so \
  --json /tmp/openclaw-e2e.json
```

The E2E harness creates all eight scenarios; scenarios that load `netvfs.so` require `--netvfs-so`. For the container-loopback NFS numbers see `drivers/ts-sqlite/README.md` and `drivers/ts-sqlite/bench/results/openclaw-e2e-nfs-opt1.json`…`-opt3.json`; for the cross-node k3s PVC numbers see `drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json` and `docs/validation-report.md` §12.
