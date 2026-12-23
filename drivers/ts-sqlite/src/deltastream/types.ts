/**
 * Shared constants and types for the deltastream replication layer.
 *
 * Remote layout (under durableDir on the shared NFS/PVC directory):
 *   LATEST                              atomic pointer for the current manifest
 *   manifests/rev-<revision>.json       immutable manifests
 *   shards/s-<sha256>.bin               immutable content-addressed base shards
 *   deltas/e<epoch>/d-<seq>.bin         immutable page-delta segments
 *   leases/claim-<epoch>                writer epoch claims
 *   owner.json                          active lease/fencing owner
 *   heat.json                           persisted shard/session heat snapshot
 *   policy.json                         last recommended adaptive policy
 *
 * The base shards and delta segments use fixed binary headers so the
 * shardvfs C extension can fetch single pages without parsing JSON.
 */

export const DELTASTREAM_SCHEMA = 1;
export const DELTASTREAM_MANIFEST_KIND = "deltastream-manifest";

export const DELTA_MAGIC = "DSDELTA1";
export const SHARD_MAGIC = "DSSHARD1";
export const BINARY_VERSION = 1;

export const DELTA_HEADER_BYTES = 32;
export const SHARD_HEADER_BYTES = 32;
export const CRC_BYTES = 4;

export type DeltaStreamMode = "auto" | "full" | "sharded";

export interface ShardRef {
  /** Content-addressed path relative to durableDir: shards/s-<sha256>.bin */
  file: string;
  sha256: string;
  bytes: number;
  pages: number;
}

export interface DeltaEntry {
  /** Monotonic sequence within this durable store (never reused). */
  seq: number;
  epoch: number;
  /** Path relative to durableDir. */
  file: string;
  sha256: string;
  bytes: number;
  pages: number;
  commits: number;
  db_size: number;
}

export interface Manifest {
  schema: number;
  kind: string;
  revision: number;
  generation: number;
  epoch: number;
  created_at: string;
  page_size: number;
  pages_per_shard: number;
  /** Logical database size in bytes at the revision commit point. */
  db_size: number;
  shards: ShardRef[];
  deltas: DeltaEntry[];
  /** Highest delta sequence ever assigned in this durable store (monotonic). */
  last_delta_seq: number;
  prev_revision: number | null;
  prev_manifest: string | null;
  writer: {
    token: string;
    hostname: string;
    pid: number;
  };
}

export interface LatestPointer {
  schema: number;
  revision: number;
  epoch: number;
  manifest: string;
  sha256: string;
  committed_at: string;
}

export interface Lease {
  token: string;
  epoch: number;
  hostname: string;
  pid: number;
  /** Kernel boot id and PID namespace of the owner (Linux); used to prove a dead same-host owner. */
  boot_id?: string;
  pid_ns?: string;
  acquired_at_ms: number;
  expires_at_ms: number;
  ttl_ms: number;
}

export interface ShardHeat {
  /** Accesses (reads + writes) touching this physical shard. */
  accesses: number;
  reads: number;
  writes: number;
  fetches: number;
  cache_hits: number;
  bytes: number;
  last_access_ms: number;
  /** Persisted by the VFS in the previous run. */
  prefetched?: number;
  preload_used?: number;
}

export interface PolicyConfig {
  version: number;
  /** Incremental group-commit batching (concurrent callbacks per SQLite commit). */
  group_commit_window_ms: number;
  group_commit_max_batch: number;
  /** Delta-stream group commit: coalesce modified pages before uploading. */
  delta_flush_interval_ms: number;
  max_delta_bytes: number;
  max_delta_pages: number;
  /** Compaction folds the delta chain into new base shards. */
  compact_delta_count: number;
  compact_delta_bytes: number;
  /** Local container storage budget (hot/cache + WAL + staged deltas). */
  local_storage_limit_bytes: number;
  local_high_water_ratio: number;
  local_low_water_ratio: number;
  /** Local page-cache budget used by shardvfs (clean pages can be evicted). */
  cache_high_water_bytes: number;
  /** Startup shard prefetch budget. */
  prefetch_budget_bytes: number;
  prefetch_max_shards: number;
  /** Virtual hot/cold shard tiering thresholds. */
  hot_tier_coverage: number;
  cold_tier_after_ms: number;
  /** DB larger than this prefers the sharded/on-demand local layout. */
  lazy_threshold_bytes: number;
  /** WAL backpressure threshold before forced upload + checkpoint. */
  wal_backpressure_bytes: number;
  /** Optional RSS guard (used by policy recommendations). */
  rss_limit_bytes: number;
  /** Keep this many manifests (and their referenced files) for concurrent restores. */
  retain_revisions: number;
  /** Enables the policy controller's adaptive batching. */
  adaptive_batching: number;
  /** Shard file layout. */
  pages_per_shard: number;
}

export const DEFAULT_POLICY: Readonly<PolicyConfig> = Object.freeze({
  version: 1,
  group_commit_window_ms: 2,
  group_commit_max_batch: 64,
  delta_flush_interval_ms: 100,
  max_delta_bytes: 1024 * 1024,
  max_delta_pages: 256,
  compact_delta_count: 32,
  compact_delta_bytes: 8 * 1024 * 1024,
  local_storage_limit_bytes: 64 * 1024 * 1024,
  local_high_water_ratio: 0.8,
  local_low_water_ratio: 0.5,
  cache_high_water_bytes: 32 * 1024 * 1024,
  prefetch_budget_bytes: 512 * 1024,
  prefetch_max_shards: 32,
  hot_tier_coverage: 0.8,
  cold_tier_after_ms: 6 * 60 * 60 * 1000,
  lazy_threshold_bytes: 4 * 1024 * 1024,
  wal_backpressure_bytes: 16 * 1024 * 1024,
  rss_limit_bytes: 256 * 1024 * 1024,
  retain_revisions: 2,
  adaptive_batching: 1,
  /** Shard file layout: 64 x 4 KiB pages = 256 KiB per base shard. */
  pages_per_shard: 64,
});

export interface WindowRow {
  window_start_ms: number;
  window_ms: number;
  commits: number;
  commit_p50_ms: number;
  commit_p95_ms: number;
  commit_max_ms: number;
  reads: number;
  read_p95_ms: number;
  session_opens: number;
  session_hits: number;
  session_misses: number;
  open_p50_ms: number;
  open_p95_ms: number;
  cold_load_p50_ms: number;
  shard_accesses: number;
  shard_fetches: number;
  shard_hits: number;
  wal_lag_ms_max: number;
  wal_lag_bytes_max: number;
  pending_delta_bytes_max: number;
  pending_uploads_max: number;
  delta_flush_ms: number;
  delta_bytes: number;
  delta_chain_count: number;
  snapshot_compaction_ms: number;
  compacted_shards: number;
  restore_ms: number;
  restore_bytes: number;
  db_bytes: number;
  local_used_bytes: number;
  local_limit_bytes: number;
  local_pressure: number;
  rss_bytes: number;
  preloaded_shards: number;
  preloaded_bytes: number;
  preload_wasted: number;
  preload_used: number;
}

export interface PolicyDecision {
  policy: PolicyConfig;
  changes: Array<{ key: keyof PolicyConfig; from: number; to: number; reason: string }>;
  pressure: number;
  /** Suggested action flags for the runtime. */
  actions: {
    flushNow: boolean;
    checkpointNow: boolean;
    compactNow: boolean;
    trimCache: boolean;
    backpressure: boolean;
    heavyBatching: boolean;
  };
}

export function round3(x: number): number {
  return Math.round(x * 1000) / 1000;
}
