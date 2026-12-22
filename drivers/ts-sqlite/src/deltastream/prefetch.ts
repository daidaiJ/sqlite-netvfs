/**
 * Hot/cold virtual sharding and startup shard prefetch planning.
 *
 * Physical shards are immutable page-range files in the durable store. The
 * stats tables (session + shard hotness) classify those physical shards into
 * virtual hot/cold tiers without moving or rewriting data:
 *
 *   - hot tier: shards that active OpenClaw sessions touch (sidebar/read
 *     queries, recent transcript tail, schema/index pages, plus write-active
 *     append pages) and that fit the startup prefetch + local cache budget;
 *   - cold tier: historical shards fetched on demand through the bounded
 *     local page cache and evicted by LRU when the cache is full.
 *
 * OpenClaw workload weighting:
 *   reads  - session history/sidebar queries (score weight 1.0 per access)
 *   writes - event/tool inserts and index updates (weight 2.0: write-active
 *            pages are reused by the next checkpoint/compaction and keep the
 *            hot B-tree right edge warm)
 *   recency - exponential half-life (`cold_tier_after_ms`), so a shard that
 *            stops being read drifts back to cold automatically
 *   prefetch outcome - previously prefetched shards that were never used are
 *            penalized; used prefetches get a small boost.
 */
import type { Manifest, PolicyConfig, ShardHeat } from "./types.ts";

export interface PrefetchItem {
  shard: number;
  bytes: number;
  pages: number;
  score: number;
  reason: string;
}

export interface VirtualShardGroup {
  tier: "hot" | "cold";
  shards: number[];
  bytes: number;
  score: number;
}

export interface VirtualPlan {
  generated_at_ms: number;
  page_size: number;
  pages_per_shard: number;
  total_shards: number;
  hot_shards: number[];
  cold_shards: number[];
  groups: VirtualShardGroup[];
  prefetch_shards: PrefetchItem[];
  prefetch_bytes: number;
  hot_bytes: number;
  cold_bytes: number;
}

export interface ShardScore {
  shard: number;
  pages: number;
  bytes: number;
  score: number;
  age_ms: number;
  reads: number;
  writes: number;
  fetches: number;
}

export interface BuildPlanOptions {
  manifest: Pick<Manifest, "db_size" | "page_size" | "pages_per_shard" | "shards">;
  heat: Map<number, ShardHeat> | Record<string, ShardHeat>;
  policy: PolicyConfig;
  now?: number;
  /** Extra page size fallback when a manifest has not yet materialized base shards. */
  pageSize?: number;
}

function heatGet(heat: Map<number, ShardHeat> | Record<string, ShardHeat>, shard: number): ShardHeat | undefined {
  if (heat instanceof Map) return heat.get(shard);
  return heat[String(shard)];
}

export function scoreShard(
  shard: number,
  bytes: number,
  pages: number,
  heat: ShardHeat | undefined,
  policy: PolicyConfig,
  now: number,
): ShardScore {
  const h = heat || {
    accesses: 0,
    reads: 0,
    writes: 0,
    fetches: 0,
    cache_hits: 0,
    bytes: 0,
    last_access_ms: 0,
  };
  const age = h.last_access_ms > 0 ? Math.max(0, now - h.last_access_ms) : Number.POSITIVE_INFINITY;
  const halfLife = Math.max(60 * 1000, policy.cold_tier_after_ms);
  const decay = Number.isFinite(age) ? Math.pow(0.5, age / halfLife) : 0;
  const base = h.reads * 1.0 + h.writes * 2.0 + h.accesses * 0.1 + 0.1;
  let score = base * decay;
  if (h.preload_used) score *= 1.1;
  if ((h.prefetched || 0) > 0 && !h.preload_used) score *= 0.8;
  if (shard === 0) {
    // Page 1 holds the SQLite header and sqlite_schema root; always keep it hot.
    score += 1000;
  }
  return {
    shard,
    pages,
    bytes,
    score,
    age_ms: Number.isFinite(age) ? age : 0,
    reads: h.reads,
    writes: h.writes,
    fetches: h.fetches,
  };
}

export function buildVirtualShardPlan(opts: BuildPlanOptions): VirtualPlan {
  const now = opts.now ?? Date.now();
  const { manifest, policy } = opts;
  const pageSize = opts.pageSize || manifest.page_size || 4096;
  const pps = Math.max(1, manifest.pages_per_shard || policy.pages_per_shard || 64);
  const dbPages = Math.ceil(manifest.db_size / pageSize);
  const shardCount = Math.max(manifest.shards.length, Math.ceil(dbPages / pps));
  const scores: ShardScore[] = [];

  for (let shard = 0; shard < shardCount; shard++) {
    const ref = manifest.shards[shard];
    const pages = ref
      ? ref.pages
      : Math.max(0, Math.min(pps, dbPages - shard * pps));
    const bytes = ref ? ref.bytes : pages * pageSize;
    scores.push(scoreShard(shard, bytes, pages, heatGet(opts.heat, shard), policy, now));
  }

  const totalScore = scores.reduce((acc, s) => acc + s.score, 0);
  const byScore = [...scores].sort((a, b) => b.score - a.score || a.shard - b.shard);
  const hotSet = new Set<number>();
  if (shardCount > 0) hotSet.add(0);
  if (totalScore > 0) {
    const coverage = Math.max(0.05, Math.min(1, policy.hot_tier_coverage || 0.8));
    let acc = 0;
    for (const s of byScore) {
      if (s.score <= 0) break;
      hotSet.add(s.shard);
      acc += s.score;
      if (acc >= totalScore * coverage) break;
    }
  }
  // Recent active shards stay hot even if the coverage cut fell earlier.
  const recentCutoff = now - Math.max(60 * 1000, policy.cold_tier_after_ms);
  for (const s of scores) {
    const h = heatGet(opts.heat, s.shard);
    if (h && h.last_access_ms >= recentCutoff && (h.reads > 0 || h.writes > 0)) hotSet.add(s.shard);
  }

  const hotShards = [...hotSet].sort((a, b) => a - b);
  const coldShards = scores.map((s) => s.shard).filter((id) => !hotSet.has(id));
  const scoreById = new Map(scores.map((s) => [s.shard, s]));

  // Startup prefetch: shard 0 first (schema/header), then highest score/byte
  // value within the byte and shard-count budgets.
  const budget = Math.max(1, policy.prefetch_budget_bytes || 32 * 1024);
  const maxShards = Math.max(1, policy.prefetch_max_shards || 1);
  const candidates = scores
    .filter((s) => hotSet.has(s.shard) && s.bytes > 0)
    .sort((a, b) => {
      if (a.shard === 0) return -1;
      if (b.shard === 0) return 1;
      const va = a.score / Math.max(1, a.bytes);
      const vb = b.score / Math.max(1, b.bytes);
      return vb - va || a.shard - b.shard;
    });
  const prefetch: PrefetchItem[] = [];
  let usedBytes = 0;
  for (const c of candidates) {
    if (prefetch.length >= maxShards) break;
    if (c.shard !== 0 && usedBytes + c.bytes > budget) continue;
    prefetch.push({
      shard: c.shard,
      bytes: c.bytes,
      pages: c.pages,
      score: c.score,
      reason:
        c.shard === 0
          ? "page1/schema header shard"
          : c.writes >= c.reads && c.writes > 0
            ? "write-active shard"
            : "read-hot shard",
    });
    usedBytes += c.bytes;
    if (usedBytes >= budget && prefetch.length > 0) break;
  }

  const groups: VirtualShardGroup[] = [
    {
      tier: "hot",
      shards: hotShards,
      bytes: hotShards.reduce((n, id) => n + (scoreById.get(id)?.bytes || 0), 0),
      score: hotShards.reduce((n, id) => n + (scoreById.get(id)?.score || 0), 0),
    },
    {
      tier: "cold",
      shards: coldShards,
      bytes: coldShards.reduce((n, id) => n + (scoreById.get(id)?.bytes || 0), 0),
      score: coldShards.reduce((n, id) => n + (scoreById.get(id)?.score || 0), 0),
    },
  ];

  return {
    generated_at_ms: now,
    page_size: pageSize,
    pages_per_shard: pps,
    total_shards: shardCount,
    hot_shards: hotShards,
    cold_shards: coldShards,
    groups,
    prefetch_shards: prefetch,
    prefetch_bytes: usedBytes,
    hot_bytes: groups[0].bytes,
    cold_bytes: groups[1].bytes,
  };
}

export function applyVirtualPlanToHeatMap(
  heat: Map<number, ShardHeat & { tier?: string }>,
  plan: VirtualPlan,
): void {
  const hot = new Set(plan.hot_shards);
  for (const [shard, h] of heat) {
    h.tier = hot.has(shard) ? "hot" : "cold";
  }
}

export function preloadShardIds(plan: VirtualPlan): number[] {
  return plan.prefetch_shards.map((p) => p.shard);
}
