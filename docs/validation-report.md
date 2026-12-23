# Validation report

**English** | [简体中文](zh-CN/validation-report.md)

All numbers come from the scripts in `scripts/` and raw JSON in `benchmarks/results/`. Two environments:

1. **Latency-injection profile** (single host, `netvfs` injects per-op latency): `sync_us=5000`, `meta_us=1000`, `write_us=10`, `lock_us=200`, `window_us=500`.
2. **Real NFSv4.2 loopback** (Ubuntu host, Docker containers sharing host kernel): `nfs-server` exporting `/export` (`rw,sync,no_subtree_check,fsid=0,no_root_squash,insecure`) + clients mounted with `vers=4.2,hard,timeo=600,retrans=2`, separate netns per client. Same-host loopback, not cross-machine network.

Host: Ubuntu 24.04, kernel 6.17.0-14-generic, 16 vCPU Xeon Gold 5320, 62 GiB RAM, `/dev/sda2` ext4; Python 3.12.3 bundled SQLite 3.45.1; gcc 13.3.0. Prebuilt `netvfs.so` sha256 `5908c528b6854ca769ac15734f08b47b93521d9abcaef0617bdd8795d7fa3bca`.

## 1. Real NFSv4.2 operation latency (`nfs_raw.json`)

| Operation (4KB) | p50 ms | p95 ms | mean ms |
|---|---|---|---|
| pwrite + fsync | 0.330 | 2.967 | 0.720 |
| pwrite + fdatasync | 0.342 | 2.964 | 0.662 |
| pwrite + syncfs | 1.380 | 3.938 | 1.941 |
| create + write + fsync + unlink | **5.607** | 10.189 | 6.572 |

`create+fsync+unlink` is ~17× the cost of a single fsync; `syncfs` is ~4.2× fsync. This explains why avoiding journal create/delete (`PERSIST`) matters on NFS and why `syncfs` group commit is expensive here.

## 2. Single connection — latency-injection profile (`bench.json`)

| Scenario | txn/s | p50 ms | p99 ms | syncs/txn | Notes |
|---|---|---|---|---|---|
| Local unix WAL+NORMAL autocommit | 88,331 | 0.01 | 0.04 | — | reference |
| Local unix DELETE+FULL autocommit | 236.1 | 4.27 | 8.23 | — | reference |
| netvfs DELETE+FULL autocommit (baseline) | 39.4 | 24.56 | 32.90 | 3.0 | open 1, delete 1, access 2, lock 3, unlock 2, 10.07 writes, 17.2KB |
| netvfs DELETE+NORMAL autocommit | 48.8 | 19.16 | 43.52 | 2.0 | |
| netvfs PERSIST+FULL autocommit | 29.7 | 29.99 | 140.24 | 4.0 | slower than DELETE under this profile (4 syncs) |
| netvfs PERSIST+NORMAL autocommit | 40.6 | 23.94 | 29.29 | 3.0 | |
| netvfs PERSIST+FULL+EXCLUSIVE autocommit | 44.0 | 22.16 | 30.52 | 4.0 | writes 7.34, 9.6KB |
| netvfs DELETE+FULL+EXCLUSIVE autocommit | 43.8 | 22.33 | 27.24 | 4.0 | |
| netvfs DELETE+FULL batch100 | 36.3 commits/s (3,633 rows/s) | 26.79 | 33.46 | 3.0 | |
| netvfs PERSIST+FULL+EXCLUSIVE batch100 | 37.5 commits/s (3,752 rows/s) | 25.64 | 30.96 | 4.0 | |
| netvfs WAL+NORMAL autocommit | 5,659 | 0.16 | 0.46 | 0.0 | reference only; not for shared mounts |
| netvfs WAL+FULL autocommit | 135.9 | 7.02 | 11.51 | 1.0 | |
| netvfs PERSIST+FULL+EXCLUSIVE ps=64K autocommit | 40.9 | 23.83 | 28.74 | 4.0 | write bytes 131.6KB/txn |
| netvfs PERSIST+FULL+EXCLUSIVE ps=64K batch100 | 38.6 commits/s | 24.74 | 31.95 | 4.0 | write bytes 261.6KB/txn |

Zero-delay wrapper overhead on local disk: DELETE+FULL 248→269 txn/s (noise), WAL+NORMAL 96.8k→88.3k txn/s (~−9%).

## 3. Single connection — real NFSv4.2 (`nfs_single.json`)

`netvfs` latency knobs all zero (counters only) unless noted.

| Scenario | vfs | txn/s | rows/s | p50 ms | p95 ms | p99 ms | syncs/txn | Notes |
|---|---|---|---|---|---|---|---|---|
| DELETE+FULL autocommit | netvfs | 95.8 | 95.8 | 10.18 | 15.79 | 17.13 | 3.0 | open 1, delete 1, access 2, lock 3, unlock 2, 10.07 writes, 17.2KB |
| DELETE+NORMAL autocommit | netvfs | 101.0 | 101.0 | 9.66 | 13.42 | 17.78 | 2.0 | |
| PERSIST+FULL autocommit | netvfs | 145.8 | 145.8 | 6.77 | 9.80 | 11.20 | 4.0 | open 2, access 2, 11.07 writes, 17.2KB; no delete |
| PERSIST+NORMAL autocommit | netvfs | 127.0 | 127.0 | 7.25 | 11.30 | 29.82 | 3.0 | |
| PERSIST+FULL+EXCLUSIVE autocommit | netvfs | 315.1 | 318.3 | 2.63 | 5.09 | 6.13 | 4.0 | write 7.31, 9.5KB; no lock/access calls |
| DELETE+FULL+EXCLUSIVE autocommit | netvfs | 259.6 | 262.2 | 3.81 | 7.98 | 8.96 | 4.0 | |
| DELETE+FULL batch100 | netvfs | 84.9 commits/s | 8,494 | 11.29 | 15.33 | 17.24 | 3.0 | |
| PERSIST+FULL+EXCLUSIVE batch100 | netvfs | 129.2 commits/s | 12,918 | 7.43 | 11.25 | 11.78 | 4.0 | |
| WAL+NORMAL autocommit | netvfs | 324.9 | 324.9 | 2.28 | 5.37 | 6.44 | 0.0 | 2.26 writes, no fsync (NFS page cache) |
| WAL+FULL autocommit | netvfs | 180.1 | 180.1 | 5.51 | 8.92 | 9.68 | 1.0 | |
| WAL+NORMAL+EXCLUSIVE autocommit | netvfs | 131,896 | 133,216 | 0.006 | 0.015 | 0.019 | 0.0 | pure page cache; not durable |
| WAL+NORMAL+EXCLUSIVE batch100 | netvfs | 5,480 commits/s | 548,014 | 0.18 | 0.23 | 0.27 | 0.0 | |
| PERSIST+FULL+EXCL autocommit ps=64K | netvfs | 213.7 | 215.9 | 5.16 | 6.86 | 7.93 | 4.0 | 32% slower than 4K |
| PERSIST+FULL+EXCL batch100 ps=64K | netvfs | 152.8 commits/s | 15,281 | 6.07 | 10.18 | 11.77 | 4.0 | +18% rows vs 4K but much larger writes |
| DELETE+FULL autocommit | unix | 81.5 | 81.5 | 10.59 | 15.36 | 52.89 | — | native VFS reference |
| DELETE+FULL batch100 | unix | 79.5 commits/s | 7,951 | 11.55 | 18.77 | 27.03 | — | native VFS reference |
| WAL+NORMAL autocommit | unix | 280.7 | 280.7 | 2.34 | 7.50 | 8.10 | — | native VFS reference |

### Repeatability check (`nfs_quick_v42.json`, 3 reps medians)

| Scenario | txn/s median (range) | p50 ms median | rows/s median |
|---|---|---|---|
| DELETE+FULL autocommit | 90.0 (77.0–94.8) | 10.38 | 90.0 |
| PERSIST+FULL+EXCLUSIVE autocommit | 223.4 (191.9–283.9) | 4.39 | 223.4 |
| DELETE+FULL batch100 | 80.5 (74.4–88.9) | 11.83 | 8,049.6 |
| WAL+NORMAL autocommit | 263.6 (202.9–329.7) | 4.13 | 263.6 |

## 4. Multi-database concurrency and group commit (`nfs_multi.json`, 8 threads × 8 DBs × 80 commits)

| Scenario | group | txn/s | p50 ms | p99 ms | syncs total | fsync | syncfs | batches | syncs/txn |
|---|---|---|---|---|---|---|---|---|---|
| PERSIST+FULL | 0 | 116.0 | 60.78 | 160.72 | 1,920 | 1,920 | 0 | 0 | 3.00 |
| PERSIST+FULL | 1 | 144.3 | 55.39 | 81.75 | 1,920 | 0 | 1,479 | 1,479 | 2.31 |
| DELETE+FULL | 0 | 150.7 | 52.03 | 82.26 | 1,920 | 1,920 | 0 | 0 | 3.00 |
| DELETE+FULL | 1 | 135.0 | 58.62 | 92.13 | 1,920 | 0 | 1,518 | 1,518 | 2.37 |
| WAL+NORMAL | 0 | 1,144.7 | 5.23 | 11.67 | 24 | 24 | 0 | 0 | 0.04 |
| WAL+NORMAL | 1 | 885.8 | 6.07 | 17.32 | 24 | 0 | 16 | 16 | 0.03 |

Simulated multi-DB group commit (`bench.json`, 8 threads × 8 DBs): group=0 serialize=1 65.2 txn/s; group=1 serialize=1 150.4 txn/s; syncs/txn 3.00→0.49. On real NFS loopback the 500 µs window coalesces far less (2.3 syncfs/txn) and `syncfs` itself costs 4.2× `fsync`, so gains are inconsistent → default `group=0`.

Scope of group commit here: `netvfs` `group=1` only coalesces `xSync` calls at the VFS layer via `syncfs(2)`; it still runs one SQLite transaction, journal write/delete, and lock sequence per commit. A driver-level group commit (e.g. liustack/sqlite merging concurrent autocommit statements into one transaction) also removes per-transaction journal and lock round trips, which is why its measured gains are larger. In this NFS run PERSIST improved (116→144.3 txn/s, p50 60.8→55.4 ms, p99 160.7→81.8 ms), while DELETE and WAL regressed.

## 5. Crash recovery

- Simulated local single DB (`crash.json`): DELETE+FULL, PERSIST+FULL, PERSIST+FULL+EXCL, PERSIST+FULL group, WAL+NORMAL, WAL+FULL, WAL+NORMAL group: **5/5 rounds each**.
- Simulated local multi DB (`crash_multi.json`): 8 threads × 8 DBs, PERSIST FULL no-group, PERSIST FULL group, group+serialize, WAL NORMAL group: **3/3 rounds each**.
- Real NFSv4.2 (`nfs_crash.json`): DELETE, PERSIST, PERSIST+EXCL, WAL NORMAL, WAL FULL, PERSIST group, WAL group: **4/4 rounds each**.
- Acceptance: `PRAGMA integrity_check = ok`, rows contiguous from 1, every ACKed row present, at most one unacknowledged row visible (ACK print race). Process crash only; power-loss not covered.

## 6. Two independent NFS clients (`race_*.json`)

| Scenario | Result | Integrity |
|---|---|---|
| DELETE+FULL, two clients × 200 rows concurrent | A 200/200; B 198/200 (ids 1000,1001: `OperationalError: disk I/O error`) | `ok`, 398 rows |
| WAL+NORMAL, two clients × 150 rows concurrent | A 150/150; B failed at `PRAGMA journal_mode=WAL` with `disk I/O error` | `ok`, 150 rows |
| PERSIST+FULL + EXCLUSIVE holder (6s), second client write | second client rejected at `PRAGMA journal_mode=PERSIST`: `database is locked` | `ok`, 1 row |

## 7. Mount option variants (`nfs_quick_v41.json`, `nfs_quick_noac.json`)

| Scenario (median) | 4.2 default (3 reps) | 4.1 (2 reps) | 4.2 + `noac` (2 reps) |
|---|---|---|---|
| DELETE+FULL autocommit txn/s | 90.0 | 96.2 | 39.9 |
| PERSIST+FULL+EXCLUSIVE autocommit txn/s | 223.4 | 251.6 | 159.1 |
| DELETE+FULL batch100 rows/s | 8,049.6 | 8,761.0 | 2,397.6 |
| WAL+NORMAL autocommit txn/s | 263.6 | 220.5 | 132.8 |

`vers=4.1` ≈ `4.2`; `noac` is 0.4–0.7× default throughput. `nolock` not tested (rejected as unsafe).

## 8. Local hot DB + online snapshot (`snapshot.json`)

| Metric (2s window) | No snapshots | Snapshot loop (250 ms wait + copy) |
|---|---|---|
| Writer commits | 52,741 (26,369 txn/s) | 64,770 (32,381 txn/s) |
| Snapshots | 0 | 7 |
| Snapshot time mean / max | — | 43.5 / 56.6 ms |
| Last snapshot integrity | — | `ok` |
| Snapshot lag | — | 8,049 rows ≈ 250 ms of writes; RPO ≤307 ms worst observed (250 ms wait + 56.6 ms max copy) |

The throughput difference is run-to-run noise (disk/scheduling); the point is writer stays at local-disk speed while snapshots are published with RPO ≈ interval + copy time (250 ms + 43.5 ms mean / 56.6 ms max; ≤307 ms worst observed).

## 9. Classic SQLite behavior suite (`test_classic.json`)

`tests/test_classic.py` covers ACID commit/rollback, savepoints and constraint atomicity, foreign keys, journal modes (DELETE/TRUNCATE/PERSIST/WAL) and WAL CHECKPOINT(TRUNCATE), integrity/quick check, corrupted-page detection, online backup/restore, concurrent backup consistency, `VACUUM`/`VACUUM INTO`/8K pages, lock contention with `busy_timeout`, EXCLUSIVE guard, multi-threaded group commit correctness, and `kill -9` recovery across DELETE/PERSIST/WAL/group modes. Expect all PASS; raw report in `benchmarks/results/test_classic.json`.

## 10. H1–H14 coverage

| ID | Item | Status | Evidence |
|---|---|---|---|
| H1 | NFS baseline & policy | simulated + real NFS | DELETE FULL 39.4 (sim) / 95.8 (NFS); 3 fsync + journal + locks per txn |
| H2 | Forced WAL boundary | simulated + real NFS | single-client works (NFS WAL+NORMAL 324.9 txn/s, 0 fsync); two-client WAL fails; not for RWX |
| H3 | synchronous levels | simulated + real NFS | FULL/NORMAL compared; power-loss not tested |
| H4 | batching / group commit | verified | batch rows +92× (sim) / +41× (NFS); group benefits simulation only; NFS keep off |
| H5 | checkpoint / journal strategy | simulated + real NFS | PERSIST slower in sim, faster on NFS (+52% vs DELETE); checkpoint scan not exhaustive |
| H6 | locking_mode=EXCLUSIVE | verified + integrated | sim +48%; NFS PERSIST 145.8→315.1 (2.2×), DELETE 95.8→259.6; adapter option + E2E group commit 168.8–175.9→222.0–258.2 turns/s |
| H7 | page_size | simulated + real NFS | 64K no win for small txns, write amplification |
| H8 | cache/mmap/temp_store | not A/B'd | fixed cache_size/temp_store in benchmarks; mmap disabled for shared mounts |
| H9 | busy_timeout / tx modes / multi-writer | partial + two-client race | single-writer and conflicts tested; full concurrent app workload not benchmarked |
| H10 | local hot + snapshot | prototype verified | 26k–32k txn/s local, snapshot 43.5 ms mean / 56.6 ms max, integrity ok, RPO ≤307 ms worst observed (250 ms interval + copy); Litestream sidecar not deployed |
| H11 | page-frame log / group commit prototype | **implemented + measured (TS)** | `syncfs` group commit done; §14 adds page-level delta streaming (`DSDELTA1`), incremental group commit + timed sync, incremental compaction, virtual shard planning and bounded page-cache reference; C `shardvfs` extension not built |
| H12 | OpenClaw doctor paths | **not verified** | no OpenClaw binary; needs staging test |
| H13 | multi-client failure modes | real NFS two-client | DELETE I/O errors; WAL second client fails; EXCLUSIVE blocks; SSHFS refusal from OpenClaw |
| H14 | NFS mount options | partial real NFS | 4.1≈4.2, `noac` slow; `nolock` untested/rejected |

## 11. OpenClaw-style end-to-end workload (container-loopback reference)

`drivers/ts-sqlite/bench/openclaw-e2e.ts` (real NFSv4.2 loopback, three sequential runs, sources `drivers/ts-sqlite/bench/results/openclaw-e2e-nfs-opt1.json`…`-opt3.json`): shared state DB + 4 per-agent DBs, 800 sessions × 20 messages; timed startup (open 5 DBs + `quick_check`), history read (recent sessions + last 50 messages × 100), 120 turns (4 state + 2 agent statements each, 8 concurrent async), and 15 history deletes (5 sessions + messages per transaction). Archived loopback result labels call the direct-NFS full-stack scenario “Ported 1+1+1 on NFS”; in the current terminology `1+1+1` is reserved for the cumulative all-layer stack in §12. The local-hot shape adds a separate snapshot sidecar that snapshots all 5 DBs to NFS every 250 ms.

“Stock OpenClaw NFS baseline” means OpenClaw's default network-filesystem policy: `journal_mode=DELETE`, `synchronous=FULL`, synchronous `DatabaseSync`, with no driver group commit and no `netvfs.so` loaded. It is the control for this same single-connection sync E2E workload; the single-connection NFS benchmark (`benchmarks/results/nfs_single.json`) separately reports native sqlite3 single-connection autocommit `txn/s`.

| Scenario | Startup ms | History read p50 ms | Turns/s (p50 ms) | Delete txn mean ms |
|---|---|---|---|---|
| Stock OpenClaw NFS baseline: DELETE+FULL, sync `DatabaseSync` (no group commit/extension) | 6.1–8.7 | 0.089–0.159 | 13.6–14.8 (66–70) | 13.0–14.6 |
| Ported NFS: PERSIST+FULL sync | 22.5–26.9 | 2.277–2.413 | 18.5–20.4 (47–52) | 11.0–13.2 |
| Ported NFS: PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache` sync | 6.6–9.4 | 0.061–0.110 | 32.0–36.2 (26–29) | 8.1–10.8 |
| Ported NFS: PERSIST+FULL + TS driver group commit | 21.9–26.7 | 2.422–2.542 | 168.8–175.9 (44–45) | 13.7–16.5 |
| Ported NFS: PERSIST+FULL + group commit + EXCLUSIVE | 21.2–22.6 | 0.064–0.116 | 222.0–258.2 (29–32) | 9.2–12.0 |
| Ported direct-NFS full stack: PERSIST+FULL + group commit + EXCLUSIVE + netvfs `journal_cache` | 6.5–7.1 | 0.060–0.063 | **245.0–261.6** (30–32) | 10.2–14.4 |
| Local hot WAL+NORMAL + snapshot sidecar to NFS | 6.2–6.7 | 0.065–0.070 | **1,817.8–1,975.5** (0.09) | 0.24–0.25 |
| Local WAL reference (RWO) | 6.2–7.1 | 0.065–0.079 | 2,284.3–2,776.8 (0.08–0.09) | 0.24–0.36 |

- Root cause of the PERSIST read penalty: PERSIST retains a zeroed `-journal`, so SQLite opens and reads its header to check for a hot journal on each read transaction/connection open. Probe: read p50 DELETE 0.010 ms vs PERSIST 1.037 ms; unlinking the journal on the same connection dropped 1.025 → 0.010 ms; open + `quick_check` averaged 0.27 vs 2.7 ms per DB.
- Fixes in the ported stack: `lockingMode: "EXCLUSIVE"` (adapter pragma; holds the lock across transactions) cuts sync turns to 32.0–36.2 and group turns to 222.0–258.2 and read p50 to 0.06–0.12 ms, but startup still probes each DB once (21–23 ms). `netvfs journal_cache=1` caches observed cold journal headers and skips `xAccess` probes (counters: 10 skips sync, 20 skips group per run), restoring startup to 6.5–9.4 ms and read p50 to 0.06 ms. The direct-NFS full stack matches or beats stock on every phase (turns 245.0–261.6/s, ≈17–19× stock in this container loopback; the cross-node k3s PVC in §12 is different: driver group commit reaches a 465.2 median, group commit + `EXCLUSIVE` 687.1 (~8.6×), and the direct-NFS full stack 603.5 (~7.5×); the cumulative local-hot 1+1+1 stack reaches 2,518.2 (~31×)) while retaining NFS FULL durability in the direct-NFS path.
- Both optimisations assume one writer and one connection per DB; a fresh process still performs one real hot-journal probe per DB before caching. No hot journal was masked in a child-process `kill -9` test (hot journal rolled back, `integrity_check=ok`).
- Snapshot sidecar (all 5 DBs, three runs): 88.9–113.1 ms mean / 90.7–133.9 ms max per cycle; latest snapshot `integrity_check=ok`. With a 250 ms interval the multi-DB pod-loss RPO bound is roughly 250 ms + one cycle (~340–400 ms). This is workload emulation of the access pattern, not the OpenClaw binary.

## 12. Cross-node k3s NFS PVC validation (Ubuntu server + CentOS worker)

A second validation ran the same `openclaw-e2e.ts` workload across two k3s nodes: k3s v1.30.5 server on Ubuntu 24.04 (`10.254.254.105`) and CentOS Stream 9 worker `k3s-103` (`10.254.254.103`). The NFS server was a privileged host-network container on the Ubuntu node (`itsthenetwork/nfs-server-alpine`, export `/shared`, `fsid=0`, `sync`, `no_root_squash`); a static PV/PVC mounted NFSv4.2 (`10.254.254.105:/`, `vers=4.2,hard,timeo=600,retrans=2`) into a pod pinned to the CentOS worker. The pod's `/proc/mounts` confirmed `nfs4 ... clientaddr=10.254.254.103 ... addr=10.254.254.105`. Node 24.14.0, SQLite 3.51.2, 800 sessions × 20 messages; **8 sequential runs** (`drivers/ts-sqlite/bench/results/openclaw-e2e-k3s-crossnode-nfs-opt1.json`…`-opt8.json`). All scenarios ended with `integrity_check=ok` and 725 sessions / 14,590 messages. Throughput varied across runs (host/network jitter), so the table reports min–max and median across the 8 runs; multipliers use the baseline median (80.3 turns/s) from this set. `1+1+1` denotes the cumulative all-layer stack: local-hot `WAL+NORMAL` + driver group commit (`windowMs=0`) + `netvfs.so` + 250 ms snapshot sidecar (all compatible optimisations; `EXCLUSIVE` is omitted because it blocks the snapshot reader).

| Scenario | Startup ms | History read p50 ms | Turns/s (min–max; median) | vs baseline (median) | Delete txn mean ms |
|---|---|---|---|---|---|
| Stock OpenClaw NFS baseline: DELETE+FULL, sync `DatabaseSync` (no group commit/extension) | 5.8–8.8 | 0.091–0.164 | 34.3–114.6; 80.3 | 1× | 2.2–7.3 |
| Ported NFS: PERSIST+FULL sync | 7.3–20.7 | 0.161–0.270 | 42.5–77.2; 51.1 | ~0.64× | 2.1–3.3 |
| Ported NFS: PERSIST+FULL + EXCLUSIVE + netvfs `journal_cache` sync | 6.3–10.2 | 0.061–0.097 | 87.7–130.2; 102.2 | ~1.3× | 1.4–5.9 |
| Ported NFS: PERSIST+FULL + TS driver group commit | 7.4–15.1 | 0.160–0.230 | 161.9–688.5; 465.2 | ~5.8× | 4.3–14.3 |
| Ported NFS: PERSIST+FULL + group commit + EXCLUSIVE | 6.4–10.1 | 0.061–0.116 | 425.7–1090.6; 687.1 | ~8.6× | 3.7–6.7 |
| Ported direct-NFS full stack: PERSIST+FULL + group commit + EXCLUSIVE + netvfs `journal_cache` | 6.5–10.7 | 0.059–0.110 | 425.3–1000.5; 603.5 | ~7.5× | 3.8–6.4 |
| Local hot WAL+NORMAL + 250 ms snapshot sidecar to NFS (sync driver) | 6.1–8.9 | 0.067–0.078 | 1,706.8–2,357.6; 2,102.2 | ~26× | 0.2–0.4 |
| **Ported 1+1+1 all-layer: local hot WAL+NORMAL + group commit (`windowMs=0`) + netvfs extension + 250 ms snapshot sidecar** | **6.8–7.2** | **0.067–0.071** | **2,332.2–2,765.9; 2,518.2** | **~31×** | **1.4–1.6** |
| Local WAL reference (RWO) | 6.3–7.8 | 0.069–0.083 | 1,496.3–3,525.9; 3,418.6 | ~43× | 0.2–0.3 |

- Run-to-run variance is large on this path. The stock baseline itself spanned 34.3–114.6 turns/s (median 80.3), so median-based multipliers are approximate. Group commit + `EXCLUSIVE` reached a 687.1 turns/s median (425.7–1090.6); the direct-NFS full stack reached 603.5 (425.3–1000.5), so `journal_cache` gave no stable incremental throughput once group commit was enabled in this environment.
- Synchronous `PERSIST+FULL` read p50 was 0.161–0.270 ms (stock 0.091–0.164 ms) with startup 7.3–20.7 ms. Adding `EXCLUSIVE` + `journal_cache` restored read p50 to 0.061–0.097 ms and raised the median to 102.2 turns/s (~1.3×); PERSIST alone did not help throughput.
- Driver group commit was the main direct-NFS gain: median 465.2 turns/s (~5.8× stock); group commit + `EXCLUSIVE` median 687.1 (~8.6×). The container-loopback direct-NFS full-stack result (245–261.6 turns/s vs stock 13.6–14.8, ≈17–19×) does not transfer as a universal multiplier.
- Local-hot + snapshot reached 1,706.8–2,357.6 turns/s (median 2,102.2, ~26× stock median). Snapshot sidecar 5-DB cycle: 33.6–119.2 ms mean / 36.0–120.4 ms max (medians 49.0 / 51.5 ms). Pod-loss RPO ≈ 250 ms + one cycle: median bound ~300 ms, worst observed bound ~370 ms.
- The cumulative `1+1+1` stack (local-hot + group commit `windowMs=0` + `netvfs.so` + snapshot) reached 2,332.2–2,765.9 turns/s (median 2,518.2, ~31× stock median; ~1.2× over local-hot alone). Snapshot sidecar cycle: 34.6–76.6 ms mean / 36.7–120.2 ms max (medians 50.8 / 54.7 ms); pod-loss RPO median bound ~305 ms, worst observed bound ~370 ms. With the default 2 ms group-commit window the same local stack was slower (~1,585 turns/s median in a separate 8-run set), so local storage uses `windowMs=0`. `EXCLUSIVE` is not compatible with the snapshot sidecar reader, and `journal_cache` is inert under WAL.
- Local WAL without snapshot (RWO reference) was 1,496.3–3,525.9 turns/s (median 3,418.6, ~43×), but has no PVC snapshot.
- Equivalent single-connection Node `DatabaseSync` autocommit diagnostic on the same cross-node PVC (100 row commits, 3 runs, medians): DELETE+FULL 675 txn/s (p50 1.42 ms), PERSIST+FULL 856 (1.15 ms), PERSIST+FULL+EXCLUSIVE 1,728 (0.57 ms), PERSIST+NORMAL+EXCLUSIVE 2,168 (0.45 ms). Absolute numbers remain environment-specific.
- These numbers are still not directly comparable with the WSL design document (`openclaw-sqlite-hot-nfs-s3-io-optimization-design.md`), which uses a tmpfs NFS export over veth and reports single-row/mixed-ops `tps` for `nfs_direct_*` (its hotstore numbers come from a local-hot + async WAL architecture). This repository implements direct-NFS optimizations and a local-hot snapshot prototype; §14 adds an incremental delta-stream runtime in the TS driver (local-filesystem validated; this run does not cover NFS).

## 13. Future validation items

- **LSM / log-structured session storage**: candidate follow-up (not implemented or measured). Hypothesis: append-heavy session/message writes avoid per-turn B-tree page updates and rollback journal churn via memtable + WAL + background compaction; this may raise raw session-write throughput. Must validate: compaction write amplification and fsync bursts on NFS, p50/p99 commit vs SQLite PERSIST/group commit, startup/recovery time, recent-session/history range scans (secondary index), delete/tombstone space reclamation, snapshot/backup consistency, and NFS single-writer/locking behavior. Benchmark with the same `openclaw-e2e.ts` phases (startup, history read, turns, deletes) against SQLite PERSIST/group commit and local-hot snapshot.
- **Real OpenClaw binary end-to-end**: run `openclaw doctor --fix`, `--full-integrity-check`, `--session-sqlite`, Gateway concurrent sessions, and snapshot restore on the target NFS/PVC (H12).
- **Route OpenClaw write call sites through the TS group-commit driver**: patch the actual Kysely/sqlite wrapper, verify transaction semantics, and re-run the E2E harness.
- **Power-loss / NFS server restart / cross-host network** (dm-flakey, server reboot, network partition), RWO block devices (Ceph RBD/Longhorn) latency and `group=1` behavior.
- **DeltaStream C extension pushdown / large-DB cold load**: compile and test `shardvfs` (on-demand page VFS with bounded cache, hot/cold admission, startup prefetch) and the extension-side WAL capture path so stock SQLite drivers need no custom wrapper; validate background hydration, zstd cold-shard compression, block-level sharding, and RPO/crash-tail replay on a real NFS PVC (§14, `deltastream.md` §4/§6).
- **Read-side journal overhead**: root cause confirmed and mitigated in the ported stack (`lockingMode: "EXCLUSIVE"` + `netvfs journal_cache=1`; see §11). Remaining: first hot-journal probe per DB after a process restart still requires one real NFS probe (cache is in-process); validate the optimisation against the real OpenClaw call sites and other NFS server/client implementations.

## 14. DeltaStream incremental group commit + timed delta sync (implemented and measured)

`drivers/ts-sqlite/src/deltastream/` replaces the periodic full snapshot with local WAL page capture → coalesced page delta (`DSDELTA1`) → immutable manifest/LATEST on the shared dir, plus stats-table-driven virtual sharding/prefetch and incremental compaction. Full design, pushdown-to-extension plan and community options are in [`deltastream.md`](deltastream.md); raw JSON is `drivers/ts-sqlite/bench/results/deltastream-bench.json` (2026-12-22, Node v24.22.2, SQLite 3.53.4, Windows local disk; byte counts are filesystem-independent, latency is local-FS only).

Workload: OpenClaw-shaped `sessions` + `messages` (240 sessions, 1400 rows × 2.6 KB text, 2 secondary indexes; baseline DB 6,070,272 B); 5 sync windows × 3 group-commit waves × 8 concurrent turn transactions (15 commits, 120 turn writes). The old shape publishes one full `VACUUM INTO` snapshot per window.

| Optimization | Before | After | Gain |
|---|---:|---:|---:|
| Durable bytes written (workload) | 29,986,816 B (full snapshots) | **468,865 B** (5 deltas + 5 manifests) | **63.96× fewer bytes** |
| Write amplification vs logical workload bytes (194,396 B) | 154.26× | **2.41×** | 64.0× lower |
| Coalescing: per-commit uploads vs group commit + timed window (12 tx) | 12 uploads / 443,286 B | **3 uploads / 145,231 B** | **4× fewer uploads; 3.05× fewer bytes** |
| Page coalescing within delta windows | 71 WAL frames → 71 pages | 43 frames → **27 pages** | **1.59×** (1.94× in the 5-round workload) |
| Metadata atomic rewrites (5 windows) | 5 snapshot publishes | 15 (delta + manifest + LATEST each) | **3× more metadata ops** (tradeoff) |
| Incremental compaction (after workload) | full DB 6.07 MB rewrite | 9 / 47 shards, 1,089,860 B | 5.6× less than full rewrite |
| Restore bytes after compaction | 6,310,040 B (base + 410 KB chain) | 6,071,964 B | 238 KB less; 240.5→133.3 ms local |
| Cold-load reference (201 page accesses) | full restore 6,070,272 B | on-demand 430–856 KB with 64 KB–1 MB cache | 7–14× fewer remote bytes |
| Prefetch hit rate at 1 MB cache | 47.8% (no prefetch) | **76.6%** (2 hot shards, 256 KB) | +28.8 pp; bytes +5.7% due to unused prefetched pages |
| Adaptive policy under low pressure | fixed 2 ms / 64 / 100 ms | 6.104 ms / 195 / 305 ms over 5 windows | bytes 470,144 vs 468,865 (+0.27%, no regression) |
| Cold compression (synthetic text) | raw | zstd shard 10.62×, per-page 5.02× (0.032 ms/page decompress) | optional cold-tier strategy only |

- Key caveats: full restore from 47 verified shard files was slower than copying one snapshot file on this host (240.5 vs 128.8 ms); avoid full restore for large DBs and use sharded on-demand reads/background hydration. The cold-cache experiment is a TS page-level reference (not the compiled C VFS); compression ratios use repetitive synthetic text and are upper bounds. C `shardvfs` + extension-side write capture, background hydration, cold compression and block-level sharding are design options for later validation, including the “stock driver + loadable extension” pushdown path in `deltastream.md` §6.
- Tests: `node --test drivers/ts-sqlite/test/deltastream.test.ts` covers codecs, WAL parsing/torn tails/oversized transactions, full restore, group commit/coalescing, checkpoint, compaction reuse, lease fencing/GC/corruption, virtual shard plan, reference page cache, policy coupling and local-storage backpressure. `node bench/deltastream-bench.ts` reproduces the numbers above.

## 15. Cross-node k3s NFS golden case: DeltaStream incremental sync, bounded local storage and cold start (2026-12-23)

Raw JSON: `drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`; harness: `drivers/ts-sqlite/bench/deltastream-nfs-e2e.ts` (`npm run bench:nfs-e2e`); lab manifest: `examples/k8s/deltastream-golden-lab.yaml`.

Environment: k3s v1.30.5; Ubuntu 24.04 control-plane `10.254.254.105` runs the NFSv4.2 server (`itsthenetwork/nfs-server-alpine`, privileged host-network container exporting `/`); CentOS Stream 9 worker `k3s-103` (`10.254.254.103`) mounts the PV. Pod is pinned to `k3s-103` (`node:24-bookworm`); `/pvc` is the NFS mount and `/hot` is an `emptyDir`. Mount line: `10.254.254.105:/ /pvc nfs4 rw,relatime,vers=4.2,rsize=1048576,wsize=1048576,namlen=255,hard,proto=tcp,timeo=600,retrans=2,sec=sys,clientaddr=10.254.254.103,local_lock=none`; Node v24.24.0, SQLite 3.54.1.

Workload: OpenClaw-shaped `sessions` + `messages` (240 sessions; 1,400 baseline messages × 2.6 KB; seed DB 5.9 MB), 48 rounds × 2 waves × 8 concurrent `turn` transactions × 3 messages = 768 turns / 2,304 inserted messages; logical payload 1.244 MB. Each round waits 140 ms (timed delta window). Golden config: local hot WAL+NORMAL; group commit window 5 ms / maxBatch 64; delta flush 100 ms; max_delta_pages 256; max_delta_bytes 1 MiB; compact_delta_count 16; compact_delta_bytes 8 MiB; local budget 10 MiB with `adaptive_batching=1`; read path bypasses the write window and write transaction.

| Metric (48 rounds) | Full snapshot | Delta fixed (compact 16) | Delta golden (adaptive, 10 MiB) | Delta no compaction |
|---|---:|---:|---:|---:|
| Durable bytes written in workload | 309.51 MB | 10.40 MB | **10.58 MB** | 5.06 MB |
| Total durable bytes incl. base import | 315.41 MB | 16.30 MB | 16.49 MB | 10.96 MB |
| Write amp vs workload logical bytes | 248.8× | 8.36× | **8.50×** | 4.07× |
| Round write phase mean (16 turns over 2 waves) | 11.30 ms | 11.42 ms | **8.14 ms** | 12.61 ms |
| Delta uploads / compaction | 49 snapshots / 0 | 49 / 3 | 50 / 3 | 58 / 0 |
| Delta / compacted bytes uploaded | — | 3.72 / 6.22 MB | 3.76 / 6.38 MB | 4.25 / 0 MB |
| Final delta chain | — | 1 delta / 0.09 MB | 10 deltas / 0.85 MB | 58 deltas / 4.25 MB |
| Peak local pressure (10.5 MiB budget) | — | 0.845 | 0.858 | 0.858 |
| Backpressure / write errors | — | 0 / 0 | 0 / 0 | 0 / 0 |
| Cold restore bytes read from NFS | 7.0 MB (single file copy) | 7.05 MB | 7.61 MB | 10.14 MB |
| Cold restore internal time | 19.41 ms copy + 10.40 ms open/check | **66.94 ms** | 80.14 ms | 144.89 ms |
| Cold process wall (incl. Node startup) | 162.11 ms | 247.84 ms | 259.72 ms | 321.24 ms |
| History read p50 (recent / last-50 msgs) | 0.064 / 0.122 ms | 0.062 / 0.106 ms | **0.058 / 0.096 ms** | 0.070 / 0.123 ms |

- **Same-workload group commit comparison (8 rounds, 128 turn transactions)**: per-commit uploads = 128 uploads / 3.272 MB / 15.23 MB durable workload / 285.12 ms round write mean; group commit + 100 ms window = 16 batches/commits, 8 uploads / 0.537 MB / 0.60 MB durable workload / 11.4 ms write mean. Upload count **16×**, delta bytes **6.1×**, durable workload **25.4×**, write-phase latency **25×**; WAL frames→pages coalescing 1.57× (1.0× per commit).
- **Read-path finding and fix**: `GroupCommitDatabase.read()` previously joined the write group-commit queue (waiting `windowMs` and committing a `BEGIN IMMEDIATE` transaction). With a 5 ms window, history reads measured ~5.3 ms p50 even on local hot disk. It now executes immediately when no write is queued (still ordered after pending writes), dropping history reads to **0.06–0.11 ms p50** (~80×) and removing reads from group-commit stats; regression test added in `drivers/ts-sqlite/test/driver.test.ts`.
- **Compaction tradeoff**: 48 deltas without compaction cost 5.06 MB durable bytes but cold restore reads 10.14 MB / 144.89 ms; compacting at 16 keeps the chain bounded (7.05 MB / 66.94 ms) for +5.3 MB of compaction writes. Compaction is required for bounded cold start under long accumulation.
- **Cold start reality check**: at 7 MB, full DeltaStream restore (27 shard files + delta + verification) is ~3.4× slower internally than copying one snapshot file (66.94 vs 19.41 ms), and process wall includes ~120 ms Node startup. Snapshot wins small-DB cold start but writes **29× more** durable bytes (309.5 vs 10.58 MB). For large/long-lived DBs the golden path is on-demand page/shard-index VFS (`shardvfs`) so restart reads only schema/index/hot pages; see `docs/runtime-ops-and-index-layer.md`.

### Raw SQLite operation latencies on the same cross-node NFS PVC (p50 ms)

Stock `node:sqlite` `DatabaseSync` with OpenClaw schema; fresh connection per config; warm SQLite page cache for op rows (OS/NFS client cache not dropped). `quick_check`/`integrity_check` run after reopening.

| Operation | NFS DELETE+FULL | NFS PERSIST+FULL | NFS PERSIST+FULL+EXCLUSIVE | NFS WAL+NORMAL (unsafe reference) | Local WAL+NORMAL reference |
|---|---:|---:|---:|---:|---:|
| Single-row insert (autocommit) | 1.584 | 1.720 | 7.936 | 0.509 | 0.018 |
| Batched 100 rows / txn | 2.856 (34.5k rows/s) | 2.626 (36.9k rows/s) | 2.081 (48.8k rows/s) | 1.077 (77.8k rows/s) | 0.499 (177.6k rows/s) |
| Update session (autocommit) | 1.456 | 1.640 | 0.809 | 0.481 | 0.013 |
| OpenClaw turn tx (3 inserts + 1 update) | 1.786 (534 tx/s) | 1.969 (487 tx/s) | 1.047 (748 tx/s) | 0.578 (1,468 tx/s) | 0.038 (23.4k tx/s) |
| Delete session + messages tx | 1.472 | 1.989 | 0.857 | 0.461 | 0.025 |
| Recent sessions query (warm) | 0.050 | 0.331 | 0.040 | 0.053 | 0.042 |
| Session last-50 messages query (warm) | 0.103 | 0.373 | 0.090 | 0.107 | 0.094 |
| Cold connection: recent sessions | 0.10 | 0.47 | 1.44 | 0.13 | 0.16 |
| Cold connection: last-50 messages | 0.18 | 0.59 | 0.23 | 0.21 | 0.30 |
| `quick_check` / `integrity_check` | 3.62 / 2.03 | 3.96 / 8.33 | 3.80 / 2.02 | 3.74 / 2.12 | 5.16 / 3.21 |

- PERSIST+FULL without EXCLUSIVE pays a hot-journal probe on reads: history queries are **3.6–6.6×** slower than DELETE+FULL (0.331/0.373 ms vs 0.050/0.103 ms); EXCLUSIVE recovers read speed (~0.04/0.09 ms).
- NFS direct OpenClaw turn writes are ~**47×** slower than local WAL (1.786 vs 0.038 ms); the local-hot + group-commit golden path amortizes 8 concurrent turns into one ~0.5 ms batch commit.
- NFS WAL+NORMAL is listed only as a reference; it is unsafe for shared/multi-writer mounts.

Limitations: synthetic workload (no real OpenClaw binary); OS/NFS page cache was not dropped for raw cold-query rows; single writer pod; NFS server not restarted and network not partitioned; local budget in full-restore mode (10 MiB) triggers checkpoints/adaptive batching but requires the C `shardvfs` path for DBs larger than the local budget; 48 rounds is a bounded proxy for long accumulation.


### 15.1 Snapshot-apply path: incremental page deltas applied to a materialized PVC snapshot

The write amp seen in §15 (`compaction` 6.38 MB + shard/manifest rewrites) comes from the fork's durable layout: immutable base shards + delta chain + manifest JSON, which needs `compactDeltaChain` to bound the chain and rebuilds shards on restore. It is not inherent to an incremental commit stream. The intended layout instead materializes a valid SQLite file on the PVC and applies page deltas directly to it:

- Durable files: `snapshot.db` (latest valid SQLite snapshot), `patches/patch-NNNNNNNN.dsp` (page images, `DSDELTA1` + CRC), `state.json` (`seq`, `db_size`, `page_size`). Single writer; applied patches are pruned (keep 1).
- Write path: capture committed local WAL frames → write patch to PVC (fsync + rename) → `pwrite` changed pages into `snapshot.db` at page offsets + `ftruncate`/`fsync` → atomically advance `state.json`. Crash between patch write and apply is recovered idempotently by replaying patches with `seq > state.seq`.
- Cold start: replay any pending patches, then copy the single snapshot file to `/hot` and open it; no shard reassembly, no compaction, no manifest chain.

Same 48-round cross-node NFS workload (harness adds `snapshot_apply` and `snapshot_apply_crash` scenarios):

| Metric | Full snapshot | Delta shard golden (compact 16) | **Snapshot-apply** | Snapshot-apply crash variant |
|---|---:|---:|---:|---:|
| Workload durable bytes written | 309.51 MB | 10.58 MB | **7.33 MB** | 7.24 MB (last apply deferred) |
| Breakdown | 49 full files | 3.76 MB delta + 6.38 MB compact + meta | 3.663 MB journal + 3.658 MB apply + 5 KB state | 3.663 MB journal + 3.568 MB apply |
| Write amp vs workload logical | 248.8× | 8.50× | **5.89×** | 5.82× |
| Compaction / merge rewrites | 0 | 3 compactions, 6.38 MB | **0** | **0** |
| Final durable tree | 2 snapshots (~14 MB) | 16.49 MB / 156 files | **7.07 MB / 3 files** | 7.14 MB / 4 files before recovery |
| Write phase mean (16 turns) | 11.30 ms | 8.14 ms | 11.47 ms | 11.49 ms |
| Patches / pages / frames | 49 snapshots | 50 patches / 917 pages / 1476 frames | 48 / 893 / 1476 (1.65× coalescing) | 48 / 893 / 1476 |
| History read p50 (recent / last-50) | 0.064 / 0.122 ms | 0.058 / 0.096 ms | 0.080 / 0.121 ms | 0.076 / 0.130 ms |
| Cold restore internal | 29.88 ms | 80.14 ms | **28.48 ms** (copy 15.72 + open/check 10.90 + recovery 1.45) | 31.82 ms (recovered 1 patch / 22 pages / 90,112 B in 7.63 ms) |
| Cold process wall | 162.11 ms | 259.72 ms | **166.61 ms** | 174.10 ms |
| Cold integrity / row count | ok / 3704 | ok / 3704 | ok / 3704 | **ok / 3704** (after pending-patch replay) |

- This removes merge/compaction write amp entirely while keeping the cold-start cost of a single snapshot copy (166.61 ms process wall vs 259.72 ms for shard restore). Final durable storage stays at 3 files instead of 156.
- Residual write amp is bounded and explainable: patch-ahead journal + applied pages = ~2× changed page bytes (3.663 + 3.658 MB), plus SQLite's own page/index granularity; there is no periodic full snapshot and no shard rewrite. Cutting the journal copy further requires a storage primitive that makes multi-page apply atomic on NFS, which is not assumed here.
- Cold start is still O(DB size) because the whole snapshot file is copied; for large DBs the page/shard on-demand index layer remains the next step (`docs/runtime-ops-and-index-layer.md`).

### 15.2 SnapshotApplyDatabase strategy, OpenClaw-shaped e2e and runtime-ops root-cause tracing

`drivers/ts-sqlite/src/deltastream/snapshot-apply.ts` turns the §15.1 protocol into a reusable driver strategy: `SnapshotApplyDatabase` / `openSnapshotApplyDatabase()` combines a local hot WAL DB, a patch-ahead journal, in-place page writes to a materialized `snapshot.db` on the PVC, single-writer lease fencing (`owner.json` + `leases/`), idempotent pending-patch replay, local budget/backpressure, and driver-internal runtime ops statistics. The harness adds `snapshot_apply_driver_openclaw` and `snapshot_apply_driver_openclaw_crash`, which exercise the strategy API against the same OpenClaw-shaped workload (48 rounds, 768 turn transactions, 2,304 messages) and cold-restore in a fresh process by opening the strategy again on the same durable directory. Cold-restore runs 20 recent-session queries and 20 last-50 message queries with `SnapshotApplyOpMeta` labels, then verifies `integrity_check=ok` and exact row counts.

| Metric (48 rounds) | Inline snapshot-apply (§15.1) | **SnapshotApplyDatabase (OpenClaw e2e)** | Driver crash variant |
|---|---:|---:|---:|
| Durable workload bytes | 7.33 MB | **7.76 MB** | 7.84 MB |
| Breakdown | 3.663 MB journal + 3.658 MB apply + 5 KB state | 3.880 MB journal + 3.875 MB apply + 5.4 KB state | 3.922 MB + 3.916 MB + 5.6 KB |
| Write amp vs logical payload | 5.89× | **6.24×** | 6.30× |
| Compaction / merge rewrites | 0 | **0** | **0** |
| Patches / pages / frames (coalescing) | 48 / 893 / 1476 (1.65×) | **52 / 946 / 1476 (1.56×)** | 53 / 956 / 1486 (1.55×) |
| Checkpoints (local WAL) | — | 4 | 4 |
| History read p50 in worker (recent / last-50) | 0.073 / 0.113 ms | **0.072 / 0.119 ms** | 0.102 / 0.157 ms |
| Cold restore internal (strategy `restoreInfo.elapsed_ms`) | 28.48–34.97 ms | **33.00 ms** | 45.79 ms (1 pending patch / 10 pages / 40,960 B) |
| Cold start op incl. lease + policy (`cold_start`) | n/a | 64.85 ms | 52.74 ms |
| Cold queries p50 after restore (recent / last-50) | 0.046 / 0.079 ms | **0.076 / 0.115 ms** | 0.067 / 0.105 ms |
| Cold integrity / rows | ok / 3704 | **ok / 3704** | **ok / 3707** (240 sessions; 3 extra messages replayed) |

The driver `round_write_ms_mean` is 27.48 ms because the strategy's `flush()` includes WAL capture and the NFS patch apply; the inline scenario times only SQLite write commits before capture. Durable byte growth over the inline path (+0.43 MB) comes from extra captures at the 20 ms tick boundary and 4 local checkpoints; compaction remains zero. The driver cold-restore child's `total_ms` (174.96 ms) and process wall (321.95 ms) also include lease release, a full `integrity_check`, 40 measured history queries, and runtime-ops SQLite flush/export; the strategy's own restore path is the 33.00 ms `restoreInfo` value.

#### Runtime-ops root-cause trace (driver tables)

Every strategy operation writes `runtime_ops` plus `runtime_op_spans`; cold-start phases also write `cold_start_phases`, and unique SQL statements are classified through `EXPLAIN QUERY PLAN` into `query_plan_stats`. Worker run (`52` patch applies, `768` turns, `144`+`144` history reads):

| Op | n | avg ms | p95 ms | Dominant bottleneck (share) | Remaining |
|---|---:|---:|---:|---|---|
| `turn_write` | 768 | 5.477 | 6.728 | `local_fsync` 100% | group-commit WAL commit |
| `patch_apply` | 52 | 13.745 | 25.313 | `nfs_write` 69.4% | `metadata_rpc` 24.8%, `local_io` 5.8% |
| `local_checkpoint` | 4 | 34.062 | 42.291 | `local_fsync` 100% | WAL truncate |
| `cold_start` (bootstrap import) | 1 | 31.438 | — | `nfs_write` 81.7% | `metadata_rpc` 14.2% |
| `query_session_last50` | 144 | 0.125 | 0.193 | `sql_table_lookup` 100% | non-covering `(session_id, ts)` index → content lookup |
| `query_recent_sessions` | 144 | 0.085 | 0.143 | `temp_sort` 100% | covering index scan + `USE TEMP B-TREE FOR ORDER BY` |

Cold-restore phases recorded by the strategy:

| Phase | Normal cold restore ms | Crash-variant cold restore ms | Bytes / notes |
|---|---:|---:|---|
| `lease_acquire` | 27.74 | 6.36 | NFS metadata + `owner.json`/lease claim |
| `policy_load` | 4.03 | 0.52 | `policy.json` read |
| `recover_patches` | 2.63 | 9.86 | crash variant replays 1 pending patch / 10 pages / 40,960 B |
| `local_copy` | 21.86 | 27.88 | 6,983,680 / 6,987,776 B `snapshot.db` → `/hot` |
| `db_open` | 1.30 | 1.19 | local WAL connection |
| `quick_check` | 6.14 | 6.06 | full snapshot verification |

Root-cause conclusions from the tables:

- **Cold start** is dominated by NFS metadata (`metadata_rpc` 54.0%, mostly lease acquisition) and snapshot copy (`nfs_read` 34.3%), with `verify_cpu` (`quick_check`) at 9.6% and local open at 2.0%. In the crash variant the copy dominates (`nfs_read` 72.8%) because lease acquisition was faster on that run (6.36 vs 27.74 ms); cross-node NFS metadata RPC latency is the high-variance term, so shortening/relaxing the lease and caching metadata is the first cold-start win. The snapshot copy is still O(DB size) and remains the next structural bottleneck for large DBs.
- **History reads** are now attributed by query plan: `query_recent_sessions` scans the `(agent, updated_at)` covering index and sorts with a temp B-tree (`temp_sort`), confirming the missing `(updated_at DESC)` index; `query_session_last50` searches `(session_id, ts)` but must fetch 2.6 KB `content` rows from the table (`sql_table_lookup`). Both are sub-millisecond on the local hot DB; the table points to index/covering-index changes as the next lever, rather than NFS.
- **Writes** split into local commit fsync (`turn_write`, `local_fsync`) and durable patch apply (`patch_apply`, `nfs_write` + metadata RPC). There is no compaction bucket; the remaining ~2× changed-page bytes is the journal + in-place apply cost.
- **Crash recovery** on the real cross-node NFS PVC replayed one pending patch, advanced `state.seq`, restored all rows, and passed `integrity_check` with 3707 messages.

Raw artifacts: `drivers/ts-sqlite/bench/results/openclaw-deltastream-k3s-crossnode-nfs.json`; runtime-ops exports `openclaw-snapshot-apply-driver-runtime-ops.json`, `openclaw-snapshot-apply-driver-cold-runtime-ops.json`, `openclaw-snapshot-apply-driver-crash-cold-runtime-ops.json`. Repro: `node bench/deltastream-nfs-e2e.ts all ...` (scenarios `snapshot_apply_driver_openclaw` / `snapshot_apply_driver_openclaw_crash`). Unit tests: `test/snapshot-apply.test.ts`, `test/runtime-ops.test.ts`.

### 15.3 Synchronous SnapshotApply facade for OpenClaw's `node:sqlite` (`DatabaseSync`) and k3s cross-node run

OpenClaw calls `node:sqlite` synchronously (`new DatabaseSync(path)`, `prepare().run/all/get`, `exec("BEGIN IMMEDIATE")`/`exec("COMMIT")`), while `SnapshotApplyDatabase` (§15.2) is async (`write(tx => ...)` / `await`). `drivers/ts-sqlite/src/deltastream/snapshot-apply-sync.ts` adds `SnapshotApplySyncDatabase` / `openSnapshotApplyDatabaseSync()`, and `src/openclaw-adapter.ts` adds `openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, options)`. The facade wraps `SqliteDriver` directly, performs lease/policy/bootstrap/patch replay/`quick_check` in the constructor (cold restore is synchronous), and exposes the `DatabaseSync` surface (`prepare`, `exec`, `function`, `aggregate`, `location`, `isOpen`, `isTransaction`, ...). Prepared-statement results are proxied so `run/get/all/iterate` are classified into semantic ops and query plans automatically; `exec()` records `COMMIT`/`ROLLBACK`. A background timer (default 20 ms tick, 50 ms delta flush) captures committed WAL frames and applies patches; `flush()` forces capture/apply and `close()` flushes before releasing the lease. Timer ticks and patch apply run on the main thread.

Harness: new scenario `ported_snapshot_apply_sync` in `bench/openclaw-e2e.ts` (sync `DatabaseSync` call sites; 5 DBs; 800 sessions × 20 messages; 120 turns of 4 state + 2 agent statements; 100 history reads; 15 deletes). Local hot DBs live in `/hot`, durable dirs in `/pvc`; after seeding the local hot directory is removed so startup measures a true cold restore from NFS. Raw: `drivers/ts-sqlite/bench/results/openclaw-snapshot-apply-sync-k3s-crossnode-nfs.json`; same k3s cross-node NFSv4.2 environment as §15, Node 24.24.0 / SQLite 3.54.1, one sequential run of the 7 scenarios that do not require `netvfs.so` (single run; §12 medians across 8 runs still apply to the older scenarios).

| Scenario (same run) | Startup ms | History p50 ms | Turns/s | Turn p50/p95 ms | Delete p50 ms |
|---|---:|---:|---:|---:|---:|
| Stock OpenClaw NFS baseline: DELETE+FULL, sync `DatabaseSync` | 5.66 | 0.095 | 68.4 | 10.223 / 47.073 | 2.569 |
| Ported NFS: PERSIST+FULL, sync | 26.63 | 0.737 | 53.8 | 11.334 / 74.903 | 2.301 |
| Ported NFS: PERSIST+FULL + driver group commit | 9.82 | 0.550 | 681.6 | 11.333 / 15.249 | 4.729 |
| Ported NFS: PERSIST+FULL + group commit + EXCLUSIVE | 9.71 | 0.065 | 386.2 | 19.076 / 41.644 | 5.693 |
| Local hot WAL+NORMAL + 250 ms snapshot sidecar (sync) | 5.78 | 0.074 | 2,188.1 | 0.105 / 0.207 | 0.232 |
| Local WAL reference (RWO shape) | 5.67 | 0.072 | 3,471.7 | 0.100 / 0.212 | 0.227 |
| **SnapshotApply sync facade: `/hot` WAL+NORMAL + page deltas → `/pvc` snapshot.db** | **253.69** | **0.099** | **948.1** | **0.133 / 0.314** | **0.304** |

- Startup comparability: the non-snapshot scenarios open DB files that already exist (no restore); `ported_snapshot_apply_sync` deletes `/hot` after seeding and restores all 5 DBs from `/pvc`. Its 253.69 ms covers 5 × (`runtimeOps` recorder SQLite schema init + lease + snapshot copy + `quick_check` + counts). The state DB's own restore path (`restoreInfo.elapsed_ms`) is **23.25 ms** for a 2,011,136 B snapshot, and the state `cold_start` op including lease/policy/recovery is **27.21 ms**; each agent restores in ~7–10 ms.
- Turn writes: sync turn latency p50 0.133 ms / p95 0.314 ms (13.9× the stock 68.4 turns/s). Patch application is off the turn path in the timer: state DB wrote 4 patches (205,144 B journal + 204,800 B applied + 408 B state; 50 pages; 1,089 WAL frames; 480 commits; 0 checkpoints; 1 chain reset; 4 patches pruned), each agent wrote 4 patches (94,444 B journal + 94,208 B applied; 23 pages; 127 frames; 60 commits). Zero compaction.
- Durable verification after `close()`: all 5 `snapshot.db` files pass `PRAGMA integrity_check` (`ok`); state snapshot matches the final counts exactly (725 sessions / 14,590 messages; `sessionsCountMismatch=0`), final state `snapshot.db` 2,027,520 B, agent snapshots 360,448 B total, `state.seq=6`, agent `seq=5`, agent memory rows 4,120.
- Cold restore phases (state DB): `lease_acquire` 3.593 ms, `policy_load` 0.327, `recover_patches` 0.994 (no pending patches), `local_copy` 15.715 (2,011,136 B `snapshot.db` → `/hot`), `db_open` 0.487, `quick_check` 4.878.

#### Runtime-ops root-cause trace from the sync facade (table-driven)

Every proxied `prepare().run/get/all/iterate` and `exec()` records an op; unique read SQL is classified through `EXPLAIN QUERY PLAN`. State DB run (`112` warm + `3` cold `query_recent_sessions`, `98` warm + `2` cold `query_session_last50`):

| Op | n | avg ms | p50 / p95 ms | Dominant bottleneck (share) | Notes |
|---|---:|---:|---:|---|---|
| `cold_start` | 1 | 27.209 | — | `nfs_read` 60.5% | `metadata_rpc` 18.9% (lease/policy/recover), `verify_cpu` 18.8% (`quick_check` 4.88 ms), `local_io` 1.9% |
| `patch_apply` | 4 | 6.069 | 5.944 / 6.626 | `nfs_write` 50.7% | `local_io` 34.1% (WAL capture + delta encode), `metadata_rpc` 15.1% |
| `insert_message` | 240 | 0.030 | 0.021 / 0.058 | `local_io` 100% | local WAL commit statement |
| `update_session` | 120 | 0.017 | 0.016 / 0.025 | `local_io` 100% | — |
| `insert_meta` | 120 | 0.014 | 0.011 / 0.020 | `local_io` 100% | — |
| `commit` | 15 | 0.089 | 0.071 / 0.329 | `local_io` 100% | delete transactions |
| `query_recent_sessions` (warm) | 112 | 0.025 | 0.024 / 0.033 | `sql_table_lookup` 86.0% | `temp_sort` 14.0%; plan `SCAN sessions USING INDEX idx_sessions_updated` (needs table for `id/title/message_count`) |
| `query_session_last50` (warm) | 98 | 0.038 | 0.035 / 0.046 | `sql_table_lookup` 100% | plan `SEARCH messages USING INDEX idx_messages_session (session_id=?)`; content requires table fetch |
| `delete_message` | 15 | 0.094 | 0.093 / 0.135 | `local_io` 100% | — |
| `delete_session` | 15 | 0.019 | 0.017 / 0.033 | `local_io` 100% | — |
| `count_sessions` | 3 | 0.311 | 0.015 / 0.908 | `sql_index_lookup` 100% | plan `SCAN sessions USING COVERING INDEX idx_sessions_updated` (one outlier) |
| `count_messages` | 2 | 0.027 | 0.017 / 0.036 | `sql_index_lookup` 100% | plan `SCAN messages USING COVERING INDEX idx_messages_session` |

The delete-candidate query (`SELECT id FROM sessions ORDER BY updated_at ASC, id ASC LIMIT ?`) has plan `SCAN sessions USING INDEX idx_sessions_updated` + `USE TEMP B-TREE FOR LAST TERM OF ORDER BY`; its SQL also matches the `query_recent_sessions` classifier, which is why that op count is 115 rather than 100. Conclusions mirror §15.2: cold restore is dominated by snapshot copy (`nfs_read`) with lease metadata second and `quick_check` third; history reads are local hot table lookups (sub-0.05 ms) where the next lever is a covering index for the recent-session list, not NFS; durable write cost sits in `patch_apply` (`nfs_write` ~51%, local capture/encode ~34%).

Limitations of the sync facade: `ported_snapshot_apply_sync` is a single run; the timer applies patches synchronously on the main thread (~6 ms per apply here), so a turn loop that never yields to the event loop defers patches until `flush()`/`close()`; OpenClaw's async agent turns provide natural gaps, and a worker thread/sidecar would remove event-loop blocking (not implemented). Startup includes 5 runtime-ops schema initialisations, and `quick_check` runs synchronously inside the constructor. No power-loss injection was performed.

Unit tests: `test/snapshot-apply-sync.test.ts` (sync `prepare/exec`, cold restore, crash replay, lease, runtime-ops attribution, OpenClaw adapter) in addition to `test/snapshot-apply.test.ts` and `test/runtime-ops.test.ts`. Local suite: 32 pass / 0 fail / 4 skipped (netvfs-only on Windows).

## Limits

- The NFSv4.2 loopback lab (§1–§11) uses same-host Docker containers; it exercises the kernel NFS server/client and real protocol path, but has no physical network RTT, server restart, or network partition.
- No power-loss injection (`dm-flakey`, VM power cut) was performed; `synchronous=NORMAL` durability under power loss and group commit ordering under power loss remain unverified.
- No RWO block device (Ceph RBD / Longhorn) benchmark; no OpenClaw binary or real workload trace; no Litestream sidecar benchmark.
- The k3s validation (§12) is cross-node: the NFSv4.2 server runs in a privileged container on the Ubuntu server node `10.254.254.105`, while the PV is mounted by the CentOS Stream 9 worker `10.254.254.103` and the pod is pinned there, so traffic crosses the physical `10.254.254.0/24` network. It covers the PV/PVC and pod-mount path with the kernel NFS client, a single container NFS server, and a single-writer pod; server restart, network partition, power loss, and external storage remain unverified.
- All absolute throughput numbers depend on this host/disk and are not capacity planning figures for production storage.
