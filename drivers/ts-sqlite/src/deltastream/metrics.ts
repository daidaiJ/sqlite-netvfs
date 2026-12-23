/**
 * Lightweight statistics tables and adaptive policy controller.
 *
 * These tables are the persistence used by the hot/cold virtual-shard planner
 * and the adaptive incremental-group-commit + local-budget controller. They
 * live in a small local metrics SQLite database (never on NFS) and are
 * periodically rolled into rows, copied to the durable directory as compact
 * JSON snapshots, and read again on the next pod start:
 *
 *   deltastream_metrics_window   - one bounded row per aggregation window
 *   deltastream_session_hotness  - per-session opens/hits/misses/recent opens
 *   deltastream_shard_hotness    - per-physical-shard read/write/fetch heat
 *   deltastream_policy           - current adaptive policy + virtual plan
 *
 * Memory is bounded: latency samples use fixed rings, session and shard maps
 * have hard caps, and each flush writes only dirty rows in one transaction.
 */
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

import {
  DEFAULT_POLICY,
  round3,
  type PolicyConfig,
  type PolicyDecision,
  type ShardHeat,
  type WindowRow,
} from "./types.ts";

const SAMPLE_CAP = 2048;
const round2 = (x: number) => Math.round(x * 100) / 100;

export interface SessionHeat {
  opens: number;
  hits: number;
  misses: number;
  last_access_ms: number;
  bytes: number;
  total_open_ms: number;
  preload_count: number;
  preloaded_at_ms: number;
  preloaded_used: number;
  recent_opens: number;
}

export interface ShardHeatState extends ShardHeat {
  preload_count: number;
  preloaded_at_ms: number;
  preloaded_used: number;
  tier: "hot" | "cold";
}

class LatencyRing {
  cap: number;
  buf: Float64Array;
  n = 0;
  total = 0;
  max = 0;
  cursor = 0;
  constructor(cap = SAMPLE_CAP) {
    this.cap = cap;
    this.buf = new Float64Array(cap);
  }
  add(ms: number): void {
    this.total += ms;
    if (ms > this.max) this.max = ms;
    if (this.n < this.cap) {
      this.buf[this.n++] = ms;
    } else {
      this.buf[this.cursor++ % this.cap] = ms;
    }
  }
  summary(): { n: number; p50: number; p95: number; max: number; mean: number } {
    if (!this.n) return { n: 0, p50: 0, p95: 0, max: 0, mean: 0 };
    const arr = Array.from(this.buf.subarray(0, this.n)).sort((a, b) => a - b);
    const pick = (q: number) => arr[Math.min(arr.length - 1, Math.max(0, Math.ceil(arr.length * q) - 1))];
    return {
      n: this.n,
      p50: round3(pick(0.5)),
      p95: round3(pick(0.95)),
      max: round3(arr[arr.length - 1]),
      mean: round3(this.total / this.n),
    };
  }
  reset(): void {
    this.n = 0;
    this.total = 0;
    this.max = 0;
    this.cursor = 0;
  }
}

export function openMetricsDb(dbPath: string): DatabaseSync {
  fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new DatabaseSync(dbPath);
  db.exec("PRAGMA busy_timeout=5000");
  db.exec(`
    CREATE TABLE IF NOT EXISTS deltastream_metrics_window (
      window_start_ms INTEGER PRIMARY KEY,
      window_ms INTEGER NOT NULL,
      commits INTEGER NOT NULL,
      commit_p50_ms REAL, commit_p95_ms REAL, commit_max_ms REAL,
      reads INTEGER NOT NULL, read_p95_ms REAL,
      session_opens INTEGER NOT NULL, session_hits INTEGER NOT NULL, session_misses INTEGER NOT NULL,
      open_p50_ms REAL, open_p95_ms REAL, cold_load_p50_ms REAL,
      shard_accesses INTEGER NOT NULL, shard_fetches INTEGER NOT NULL, shard_hits INTEGER NOT NULL,
      wal_lag_ms_max REAL, wal_lag_bytes_max INTEGER,
      pending_delta_bytes_max INTEGER, pending_uploads_max INTEGER,
      delta_flush_ms REAL, delta_bytes INTEGER, delta_chain_count INTEGER NOT NULL DEFAULT 0,
      snapshot_compaction_ms REAL, compacted_shards INTEGER,
      restore_ms REAL, restore_bytes INTEGER,
      db_bytes INTEGER, local_used_bytes INTEGER, local_limit_bytes INTEGER, local_pressure REAL,
      rss_bytes INTEGER,
      preloaded_shards INTEGER, preloaded_bytes INTEGER, preload_wasted INTEGER, preload_used INTEGER
    );
    CREATE TABLE IF NOT EXISTS deltastream_session_hotness (
      session_id TEXT PRIMARY KEY,
      opens INTEGER NOT NULL,
      hits INTEGER NOT NULL,
      misses INTEGER NOT NULL,
      last_access_ms INTEGER NOT NULL,
      bytes INTEGER NOT NULL,
      total_open_ms REAL NOT NULL,
      preload_count INTEGER NOT NULL DEFAULT 0,
      preloaded_at_ms INTEGER,
      preloaded_used INTEGER NOT NULL DEFAULT 0,
      recent_opens INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS deltastream_shard_hotness (
      shard_id INTEGER PRIMARY KEY,
      accesses INTEGER NOT NULL,
      reads INTEGER NOT NULL,
      writes INTEGER NOT NULL,
      fetches INTEGER NOT NULL,
      cache_hits INTEGER NOT NULL,
      bytes INTEGER NOT NULL,
      last_access_ms INTEGER NOT NULL,
      preload_count INTEGER NOT NULL DEFAULT 0,
      preloaded_at_ms INTEGER,
      preloaded_used INTEGER NOT NULL DEFAULT 0,
      tier TEXT NOT NULL DEFAULT 'cold'
    );
    CREATE TABLE IF NOT EXISTS deltastream_policy (
      id INTEGER PRIMARY KEY CHECK (id = 1),
      version INTEGER NOT NULL,
      updated_at_ms INTEGER NOT NULL,
      reason TEXT NOT NULL,
      config_json TEXT NOT NULL,
      virtual_plan_json TEXT
    );
  `);
  return db;
}

export interface HotMetricsOptions {
  maxSessions?: number;
  maxShards?: number;
  windowMs?: number;
}

export class HotMetrics {
  maxSessions: number;
  maxShards: number;
  windowMs: number;
  windowStart: number;
  hotness: Map<string, SessionHeat> = new Map();
  shardHeat: Map<number, ShardHeatState> = new Map();
  dirtySessions: Set<string> = new Set();
  dirtyShards: Set<number> = new Set();
  private commitRing = new LatencyRing();
  private readRing = new LatencyRing();
  private openRing = new LatencyRing();
  private coldOpenRing = new LatencyRing();
  private windowOpens: Map<string, number> = new Map();
  private preloadWindow: Map<number, { bytes: number; used: boolean }> = new Map();
  private counters = this.freshCounters();

  constructor({ maxSessions = 4096, maxShards = 65536, windowMs = 1000 }: HotMetricsOptions = {}) {
    this.maxSessions = maxSessions;
    this.maxShards = maxShards;
    this.windowMs = windowMs;
    this.windowStart = Date.now();
  }

  private freshCounters() {
    return {
      reads: 0,
      sessionOpens: 0,
      sessionHits: 0,
      sessionMisses: 0,
      shardAccesses: 0,
      shardFetches: 0,
      shardHits: 0,
      walLagMsMax: 0,
      walLagBytesMax: 0,
      pendingDeltaBytesMax: 0,
      pendingMax: 0,
      deltaFlushMs: 0,
      deltaBytes: 0,
      deltaChainCount: 0,
      compactionMs: 0,
      compactedShards: 0,
      restoreMs: 0,
      restoreBytes: 0,
      dbBytes: 0,
      localUsedBytes: 0,
      localLimitBytes: 0,
      rssBytes: 0,
      preloadedShards: 0,
      preloadedBytes: 0,
      preloadWasted: 0,
      preloadUsed: 0,
    };
  }

  recordCommit(ms: number): void {
    this.commitRing.add(ms);
  }
  recordRead(ms: number): void {
    this.counters.reads++;
    this.readRing.add(ms);
  }

  private touchSession(id: string, now: number): SessionHeat {
    let s = this.hotness.get(id);
    if (!s) {
      if (this.hotness.size >= this.maxSessions) {
        let oldestId: string | null = null;
        let oldest = Infinity;
        for (const [k, v] of this.hotness) {
          if (v.last_access_ms < oldest) {
            oldest = v.last_access_ms;
            oldestId = k;
          }
        }
        if (oldestId !== null) {
          this.hotness.delete(oldestId);
          this.dirtySessions.delete(oldestId);
        }
      }
      s = {
        opens: 0,
        hits: 0,
        misses: 0,
        last_access_ms: 0,
        bytes: 0,
        total_open_ms: 0,
        preload_count: 0,
        preloaded_at_ms: 0,
        preloaded_used: 0,
        recent_opens: 0,
      };
      this.hotness.set(id, s);
    }
    s.last_access_ms = now;
    this.dirtySessions.add(id);
    return s;
  }

  recordSessionOpen(
    id: string,
    { bytes = 0, ms = 0, cacheHit = false, now = Date.now() } = {},
  ): void {
    this.counters.sessionOpens++;
    this.windowOpens.set(id, (this.windowOpens.get(id) || 0) + 1);
    if (cacheHit) this.counters.sessionHits++;
    else this.counters.sessionMisses++;
    this.openRing.add(ms);
    if (!cacheHit) this.coldOpenRing.add(ms);
    const s = this.touchSession(id, now);
    s.opens++;
    if (cacheHit) s.hits++;
    else s.misses++;
    s.bytes = Math.max(s.bytes, bytes);
    s.total_open_ms += ms;
    s.recent_opens++;
  }

  private touchShard(shardId: number, now: number): ShardHeatState {
    let s = this.shardHeat.get(shardId);
    if (!s) {
      if (this.shardHeat.size >= this.maxShards) {
        // Evict the coldest entry; a zeroed shard can be re-learned later.
        let coldestId: number | null = null;
        let oldest = Infinity;
        for (const [k, v] of this.shardHeat) {
          if (v.last_access_ms < oldest) {
            oldest = v.last_access_ms;
            coldestId = k;
          }
        }
        if (coldestId !== null) {
          this.shardHeat.delete(coldestId);
          this.dirtyShards.delete(coldestId);
        }
      }
      s = {
        accesses: 0,
        reads: 0,
        writes: 0,
        fetches: 0,
        cache_hits: 0,
        bytes: 0,
        last_access_ms: 0,
        prefetched: 0,
        preload_used: 0,
        preload_count: 0,
        preloaded_at_ms: 0,
        preloaded_used: 0,
        tier: "cold",
      };
      this.shardHeat.set(shardId, s);
    }
    s.last_access_ms = now;
    this.dirtyShards.add(shardId);
    return s;
  }

  /**
   * Record one shard access. `accesses` counts every page access; `fetches`
   * counts page-cache misses that hit the remote shard store. Writes are
   * weighted by the policy planner to keep active append/right-edge shards hot.
   */
  recordShardAccess(
    shardId: number,
    {
      reads = 0,
      writes = 0,
      fetches = 0,
      cacheHits = 0,
      accesses = reads + writes,
      bytes = 0,
      now = Date.now(),
    }: {
      reads?: number;
      writes?: number;
      fetches?: number;
      cacheHits?: number;
      accesses?: number;
      bytes?: number;
      now?: number;
    } = {},
  ): void {
    const s = this.touchShard(shardId, now);
    s.accesses += accesses;
    s.reads += reads;
    s.writes += writes;
    s.fetches += fetches;
    s.cache_hits += cacheHits;
    s.bytes = Math.max(s.bytes, bytes);
    this.counters.shardAccesses += accesses;
    this.counters.shardFetches += fetches;
    this.counters.shardHits += cacheHits;
    const pre = this.preloadWindow.get(shardId);
    if (pre) {
      pre.used = true;
    }
  }

  /**
   * Merge absolute VFS counters (shardvfs dsvfs_heat()) into the stats map.
   * `lastSeen` holds the previous absolute values so only increments are
   * added, preserving accumulated history across VFS restarts and compactions.
   */
  mergeVfsShardHeat(
    absolute: Record<number, { accesses: number; reads: number; writes: number; fetches: number; cache_hits: number; bytes: number; last_access_ms: number }>,
    lastSeen: Map<number, { accesses: number; reads: number; writes: number; fetches: number; cache_hits: number }>,
    now = Date.now(),
  ): void {
    for (const [key, cur] of Object.entries(absolute)) {
      const shardId = Number(key);
      const prev = lastSeen.get(shardId) || { accesses: 0, reads: 0, writes: 0, fetches: 0, cache_hits: 0 };
      const dReads = Math.max(0, cur.reads - prev.reads);
      const dWrites = Math.max(0, cur.writes - prev.writes);
      const dFetches = Math.max(0, cur.fetches - prev.fetches);
      const dHits = Math.max(0, cur.cache_hits - prev.cache_hits);
      const dAccess = Math.max(0, cur.accesses - prev.accesses);
      if (dAccess || dFetches || dHits || dReads || dWrites) {
        const s = this.touchShard(shardId, cur.last_access_ms || now);
        s.accesses += dAccess;
        s.reads += dReads;
        s.writes += dWrites;
        s.fetches += dFetches;
        s.cache_hits += dHits;
        s.bytes = Math.max(s.bytes, cur.bytes || 0);
        s.last_access_ms = Math.max(s.last_access_ms, cur.last_access_ms || 0);
        this.counters.shardAccesses += dAccess;
        this.counters.shardFetches += dFetches;
        this.counters.shardHits += dHits;
        const pre = this.preloadWindow.get(shardId);
        if (pre) pre.used = true;
      }
      lastSeen.set(shardId, {
        accesses: cur.accesses,
        reads: cur.reads,
        writes: cur.writes,
        fetches: cur.fetches,
        cache_hits: cur.cache_hits,
      });
    }
  }

  recordPreloadShard(shardId: number, bytes: number, now = Date.now()): void {
    this.counters.preloadedShards++;
    this.counters.preloadedBytes += bytes;
    this.preloadWindow.set(shardId, { bytes, used: false });
    const s = this.touchShard(shardId, now);
    s.preload_count++;
    s.preloaded_at_ms = now;
    s.prefetched = (s.prefetched || 0) + 1;
  }

  private finalizePreloadWindow(): void {
    for (const [id, p] of this.preloadWindow) {
      if (!p.used) {
        this.counters.preloadWasted++;
        const s = this.shardHeat.get(id);
        if (s) s.preloaded_used = 0;
      } else {
        this.counters.preloadUsed++;
        const s = this.shardHeat.get(id);
        if (s) {
          s.preloaded_used = 1;
          s.preload_used = (s.preload_used || 0) + 1;
        }
      }
    }
    this.preloadWindow.clear();
  }

  recordWalLag(lagMs: number, lagBytes: number, pendingDeltaBytes: number, pendingUploads: number): void {
    if (lagMs > this.counters.walLagMsMax) this.counters.walLagMsMax = lagMs;
    if (lagBytes > this.counters.walLagBytesMax) this.counters.walLagBytesMax = lagBytes;
    if (pendingDeltaBytes > this.counters.pendingDeltaBytesMax) {
      this.counters.pendingDeltaBytesMax = pendingDeltaBytes;
    }
    if (pendingUploads > this.counters.pendingMax) this.counters.pendingMax = pendingUploads;
  }

  recordDeltaFlush(ms: number, bytes: number, chainCount: number): void {
    this.counters.deltaFlushMs = ms;
    this.counters.deltaBytes = bytes;
    this.counters.deltaChainCount = chainCount;
  }

  recordCompaction(ms: number, shards: number): void {
    this.counters.compactionMs = ms;
    this.counters.compactedShards = shards;
  }

  recordRestore(ms: number, bytes: number): void {
    this.counters.restoreMs = ms;
    this.counters.restoreBytes = bytes;
  }

  setDbBytes(n: number): void {
    this.counters.dbBytes = n;
  }
  setLocalUsage(used: number, limit: number): void {
    this.counters.localUsedBytes = used;
    this.counters.localLimitBytes = limit;
  }
  setRssBytes(n: number): void {
    this.counters.rssBytes = n;
  }

  rollWindow(now = Date.now()): WindowRow {
    this.finalizePreloadWindow();
    const c = this.commitRing.summary();
    const r = this.readRing.summary();
    const o = this.openRing.summary();
    const cold = this.coldOpenRing.summary();
    const k = this.counters;
    const row: WindowRow = {
      window_start_ms: this.windowStart,
      window_ms: now - this.windowStart,
      commits: c.n,
      commit_p50_ms: c.p50,
      commit_p95_ms: c.p95,
      commit_max_ms: c.max,
      reads: k.reads,
      read_p95_ms: r.p95,
      session_opens: k.sessionOpens,
      session_hits: k.sessionHits,
      session_misses: k.sessionMisses,
      open_p50_ms: o.p50,
      open_p95_ms: o.p95,
      cold_load_p50_ms: cold.p50,
      shard_accesses: k.shardAccesses,
      shard_fetches: k.shardFetches,
      shard_hits: k.shardHits,
      wal_lag_ms_max: round3(k.walLagMsMax),
      wal_lag_bytes_max: k.walLagBytesMax,
      pending_delta_bytes_max: k.pendingDeltaBytesMax,
      pending_uploads_max: k.pendingMax,
      delta_flush_ms: round3(k.deltaFlushMs),
      delta_bytes: k.deltaBytes,
      delta_chain_count: k.deltaChainCount,
      snapshot_compaction_ms: round3(k.compactionMs),
      compacted_shards: k.compactedShards,
      restore_ms: round3(k.restoreMs),
      restore_bytes: k.restoreBytes,
      db_bytes: k.dbBytes,
      local_used_bytes: k.localUsedBytes,
      local_limit_bytes: k.localLimitBytes,
      local_pressure: k.localLimitBytes > 0 ? round3(k.localUsedBytes / k.localLimitBytes) : 0,
      rss_bytes: k.rssBytes,
      preloaded_shards: k.preloadedShards,
      preloaded_bytes: k.preloadedBytes,
      preload_wasted: k.preloadWasted,
      preload_used: k.preloadUsed,
    };
    this.windowStart = now;
    this.commitRing.reset();
    this.readRing.reset();
    this.openRing.reset();
    this.coldOpenRing.reset();
    this.counters = this.freshCounters();
    return row;
  }

  /** Persist one window row, dirty hotness rows and the policy in one transaction. */
  flushToDb(
    db: DatabaseSync,
    row: WindowRow,
    policy: PolicyConfig,
    reason: string,
    virtualPlan: unknown = null,
  ): void {
    const insRow = db.prepare(`
      INSERT INTO deltastream_metrics_window (
        window_start_ms, window_ms, commits, commit_p50_ms, commit_p95_ms, commit_max_ms,
        reads, read_p95_ms, session_opens, session_hits, session_misses,
        open_p50_ms, open_p95_ms, cold_load_p50_ms, shard_accesses, shard_fetches, shard_hits,
        wal_lag_ms_max, wal_lag_bytes_max, pending_delta_bytes_max, pending_uploads_max,
        delta_flush_ms, delta_bytes, delta_chain_count, snapshot_compaction_ms, compacted_shards,
        restore_ms, restore_bytes, db_bytes, local_used_bytes, local_limit_bytes, local_pressure,
        rss_bytes, preloaded_shards, preloaded_bytes, preload_wasted, preload_used
      ) VALUES (
        ?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?
      )
      ON CONFLICT(window_start_ms) DO UPDATE SET
        window_ms=excluded.window_ms, commits=excluded.commits,
        commit_p50_ms=excluded.commit_p50_ms, commit_p95_ms=excluded.commit_p95_ms,
        commit_max_ms=excluded.commit_max_ms, reads=excluded.reads,
        read_p95_ms=excluded.read_p95_ms, session_opens=excluded.session_opens,
        session_hits=excluded.session_hits, session_misses=excluded.session_misses,
        open_p50_ms=excluded.open_p50_ms, open_p95_ms=excluded.open_p95_ms,
        cold_load_p50_ms=excluded.cold_load_p50_ms, shard_accesses=excluded.shard_accesses,
        shard_fetches=excluded.shard_fetches, shard_hits=excluded.shard_hits,
        wal_lag_ms_max=excluded.wal_lag_ms_max, wal_lag_bytes_max=excluded.wal_lag_bytes_max,
        pending_delta_bytes_max=excluded.pending_delta_bytes_max,
        pending_uploads_max=excluded.pending_uploads_max, delta_flush_ms=excluded.delta_flush_ms,
        delta_bytes=excluded.delta_bytes, delta_chain_count=excluded.delta_chain_count,
        snapshot_compaction_ms=excluded.snapshot_compaction_ms,
        compacted_shards=excluded.compacted_shards, restore_ms=excluded.restore_ms,
        restore_bytes=excluded.restore_bytes, db_bytes=excluded.db_bytes,
        local_used_bytes=excluded.local_used_bytes, local_limit_bytes=excluded.local_limit_bytes,
        local_pressure=excluded.local_pressure, rss_bytes=excluded.rss_bytes,
        preloaded_shards=excluded.preloaded_shards, preloaded_bytes=excluded.preloaded_bytes,
        preload_wasted=excluded.preload_wasted, preload_used=excluded.preload_used
    `);
    const insSession = db.prepare(`
      INSERT INTO deltastream_session_hotness (
        session_id, opens, hits, misses, last_access_ms, bytes, total_open_ms,
        preload_count, preloaded_at_ms, preloaded_used, recent_opens
      ) VALUES (?,?,?,?,?,?,?,?,?,?,?)
      ON CONFLICT(session_id) DO UPDATE SET
        opens=excluded.opens, hits=excluded.hits, misses=excluded.misses,
        last_access_ms=excluded.last_access_ms, bytes=excluded.bytes,
        total_open_ms=excluded.total_open_ms, preload_count=excluded.preload_count,
        preloaded_at_ms=excluded.preloaded_at_ms, preloaded_used=excluded.preloaded_used,
        recent_opens=excluded.recent_opens
    `);
    const insShard = db.prepare(`
      INSERT INTO deltastream_shard_hotness (
        shard_id, accesses, reads, writes, fetches, cache_hits, bytes, last_access_ms,
        preload_count, preloaded_at_ms, preloaded_used, tier
      ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
      ON CONFLICT(shard_id) DO UPDATE SET
        accesses=excluded.accesses, reads=excluded.reads, writes=excluded.writes,
        fetches=excluded.fetches, cache_hits=excluded.cache_hits, bytes=excluded.bytes,
        last_access_ms=excluded.last_access_ms, preload_count=excluded.preload_count,
        preloaded_at_ms=excluded.preloaded_at_ms, preloaded_used=excluded.preloaded_used,
        tier=excluded.tier
    `);
    const upsertPolicy = db.prepare(`
      INSERT INTO deltastream_policy (id, version, updated_at_ms, reason, config_json, virtual_plan_json)
      VALUES (1, ?, ?, ?, ?, ?)
      ON CONFLICT(id) DO UPDATE SET
        version=excluded.version, updated_at_ms=excluded.updated_at_ms,
        reason=excluded.reason, config_json=excluded.config_json,
        virtual_plan_json=excluded.virtual_plan_json
    `);
    db.exec("BEGIN IMMEDIATE");
    try {
      insRow.run(
        row.window_start_ms, row.window_ms, row.commits, row.commit_p50_ms, row.commit_p95_ms,
        row.commit_max_ms, row.reads, row.read_p95_ms, row.session_opens, row.session_hits,
        row.session_misses, row.open_p50_ms, row.open_p95_ms, row.cold_load_p50_ms,
        row.shard_accesses, row.shard_fetches, row.shard_hits, row.wal_lag_ms_max,
        row.wal_lag_bytes_max, row.pending_delta_bytes_max, row.pending_uploads_max,
        row.delta_flush_ms, row.delta_bytes, row.delta_chain_count, row.snapshot_compaction_ms,
        row.compacted_shards, row.restore_ms, row.restore_bytes, row.db_bytes,
        row.local_used_bytes, row.local_limit_bytes, row.local_pressure, row.rss_bytes,
        row.preloaded_shards, row.preloaded_bytes, row.preload_wasted, row.preload_used,
      );
      for (const id of this.dirtySessions) {
        const s = this.hotness.get(id);
        if (!s) continue;
        insSession.run(
          id, s.opens, s.hits, s.misses, s.last_access_ms, s.bytes, s.total_open_ms,
          s.preload_count, s.preloaded_at_ms ?? null, s.preloaded_used, this.windowOpens.get(id) || 0,
        );
      }
      this.dirtySessions.clear();
      this.windowOpens.clear();
      for (const id of this.dirtyShards) {
        const s = this.shardHeat.get(id);
        if (!s) continue;
        insShard.run(
          id, s.accesses, s.reads, s.writes, s.fetches, s.cache_hits, s.bytes, s.last_access_ms,
          s.preload_count, s.preloaded_at_ms || null, s.preloaded_used, s.tier,
        );
      }
      this.dirtyShards.clear();
      upsertPolicy.run(
        policy.version, Date.now(), reason, JSON.stringify(policy),
        virtualPlan ? JSON.stringify(virtualPlan) : null,
      );
      db.exec("COMMIT");
    } catch (e) {
      try {
        db.exec("ROLLBACK");
      } catch {
        // ignore rollback failure
      }
      throw e;
    }
  }
}

export function loadMetricsState(db: DatabaseSync): {
  hotness: Map<string, SessionHeat>;
  shardHeat: Map<number, ShardHeatState>;
  policy: PolicyConfig;
  virtualPlan: any;
} {
  const hotness = new Map<string, SessionHeat>();
  for (const r of db.prepare("SELECT * FROM deltastream_session_hotness").all() as any[]) {
    hotness.set(String(r.session_id), {
      opens: r.opens,
      hits: r.hits,
      misses: r.misses,
      last_access_ms: r.last_access_ms,
      bytes: r.bytes,
      total_open_ms: r.total_open_ms,
      preload_count: r.preload_count,
      preloaded_at_ms: r.preloaded_at_ms || 0,
      preloaded_used: r.preloaded_used,
      recent_opens: r.recent_opens || 0,
    });
  }
  const shardHeat = new Map<number, ShardHeatState>();
  for (const r of db.prepare("SELECT * FROM deltastream_shard_hotness").all() as any[]) {
    shardHeat.set(Number(r.shard_id), {
      accesses: r.accesses,
      reads: r.reads,
      writes: r.writes,
      fetches: r.fetches,
      cache_hits: r.cache_hits,
      bytes: r.bytes,
      last_access_ms: r.last_access_ms,
      preload_count: r.preload_count || 0,
      preloaded_at_ms: r.preloaded_at_ms || 0,
      preloaded_used: r.preloaded_used || 0,
      prefetched: r.preload_count || 0,
      preload_used: r.preloaded_used || 0,
      tier: r.tier === "hot" ? "hot" : "cold",
    });
  }
  let policy: PolicyConfig = { ...DEFAULT_POLICY };
  let virtualPlan: any = null;
  const row = db.prepare("SELECT config_json, virtual_plan_json FROM deltastream_policy WHERE id=1").get() as
    | { config_json: string; virtual_plan_json: string | null }
    | undefined;
  if (row) {
    policy = { ...DEFAULT_POLICY, ...JSON.parse(row.config_json) };
    virtualPlan = row.virtual_plan_json ? JSON.parse(row.virtual_plan_json) : null;
  }
  return { hotness, shardHeat, policy, virtualPlan };
}

/**
 * Deterministic policy controller: one bounded adjustment per signal per
 * window. The key coupling is between incremental batching (group commit +
 * delta-stream coalescing) and the local container storage budget:
 *
 *  - Low local pressure: grow the group-commit window/batch and delta
 *    coalescing interval so concurrent writes share transactions and repeated
 *    page images collapse into fewer delta bytes (lower write amplification),
 *    at the cost of a slightly larger transient dirty/staged footprint.
 *  - High local pressure: cap batching latency and shrink delta coalescing so
 *    the runtime can flush deltas, checkpoint+TRUNCATE the WAL, mark pages
 *    clean and evict cold cache pages before the local budget is exhausted.
 *  - Critical pressure: signal backpressure until a flush/checkpoint/trim
 *    brings usage back under the low-water mark (hysteresis in the runtime).
 */
export function recommendPolicy(
  policy: PolicyConfig,
  row: WindowRow,
  { now = Date.now() }: { now?: number } = {},
): PolicyDecision {
  const next: PolicyConfig = { ...policy };
  const changes: PolicyDecision["changes"] = [];
  const set = (key: keyof PolicyConfig, value: number, reason: string) => {
    value = Math.round(value * 1000) / 1000;
    if (next[key] === value) return;
    changes.push({ key, from: next[key], to: value, reason });
    next[key] = value;
  };

  const limit = policy.local_storage_limit_bytes;
  const pressure = limit > 0 ? row.local_used_bytes / limit : 0;
  const high = policy.local_high_water_ratio;
  const low = policy.local_low_water_ratio;
  const actions: PolicyDecision["actions"] = {
    flushNow: false,
    checkpointNow: false,
    compactNow: false,
    trimCache: false,
    backpressure: false,
    heavyBatching: false,
  };

  // Clamp coarsening/compaction thresholds to sane bounds regardless of input.
  const clamp = (x: number, lo: number, hi: number) => Math.max(lo, Math.min(hi, x));
  const maxDeltaCeiling = Math.min(4 * 1024 * 1024, Math.max(64 * 1024, limit > 0 ? Math.floor(limit / 8) : 4 * 1024 * 1024));

  if (policy.adaptive_batching) {
    if (pressure >= high || row.wal_lag_bytes_max > policy.wal_backpressure_bytes) {
      // High local pressure: bound in-flight work, drain deltas quickly.
      set(
        "group_commit_window_ms",
        clamp(policy.group_commit_window_ms * 0.5, 0.5, 8),
        `local_pressure=${round2(pressure)} -> cap group-commit window to bound dirty footprint`,
      );
      set(
        "group_commit_max_batch",
        clamp(Math.floor(policy.group_commit_max_batch * 0.5), 8, 256),
        "local budget tight -> smaller commit batches for timely flush/checkpoint",
      );
      set(
        "delta_flush_interval_ms",
        clamp(policy.delta_flush_interval_ms * 0.5, 25, 1000),
        "local budget tight -> drain staged delta pages sooner",
      );
      set(
        "max_delta_bytes",
        clamp(policy.max_delta_bytes * 0.5, 64 * 1024, maxDeltaCeiling),
        "local budget tight -> cap pending delta bytes",
      );
      set(
        "max_delta_pages",
        clamp(Math.floor(policy.max_delta_pages * 0.5), 16, 4096),
        "local budget tight -> cap pending delta pages",
      );
      actions.flushNow = true;
      actions.compactNow = row.delta_chain_count >= Math.max(4, Math.floor(policy.compact_delta_count / 2));
      if (pressure >= high) actions.checkpointNow = true;
      actions.trimCache = true;
      if (row.wal_lag_bytes_max > policy.wal_backpressure_bytes) {
        set(
          "wal_backpressure_bytes",
          clamp(policy.wal_backpressure_bytes * 0.75, 256 * 1024, 64 * 1024 * 1024),
          "WAL lag exceeded backpressure threshold",
        );
      }
      if (pressure >= 0.95) actions.backpressure = true;
    } else if (
      pressure <= low &&
      row.pending_uploads_max <= 1 &&
      (row.commits > 0 || row.reads > 0 || row.shard_accesses > 0 || row.session_opens > 0)
    ) {
      // Plenty of local budget and real workload activity: coalesce more
      // aggressively to cut write amplification (fewer commits, fewer duplicate
      // page frames, fewer manifest writes) while keeping RPO bounded by the
      // flush interval. Idle windows leave the policy unchanged.
      set(
        "group_commit_window_ms",
        clamp(policy.group_commit_window_ms * 1.25, 0.5, 8),
        `local_pressure=${round2(pressure)} -> grow group-commit window for page coalescing`,
      );
      set(
        "group_commit_max_batch",
        clamp(Math.floor(policy.group_commit_max_batch * 1.25), 8, 256),
        "local budget available -> larger commit batches reduce per-transaction overhead",
      );
      actions.heavyBatching = true;
      const nextInterval = clamp(policy.delta_flush_interval_ms * 1.25, 25, 1000);
      // Cap the delta flush interval so staged pages stay far below the budget
      // and RPO stays in the ~1s window even under light write load.
      set(
        "delta_flush_interval_ms",
        nextInterval,
        "local budget available -> coalesce delta pages across commits",
      );
      set(
        "max_delta_bytes",
        clamp(policy.max_delta_bytes * 1.25, 64 * 1024, maxDeltaCeiling),
        "local budget available -> allow larger delta segments (fewer NFS manifests)",
      );
      set(
        "max_delta_pages",
        clamp(Math.floor(policy.max_delta_pages * 1.25), 16, 4096),
        "local budget available -> larger delta page batches",
      );
    }
  }

  // Startup prefetch / OpenClaw session read feedback.
  const opens = row.session_opens;
  const hitRate = opens > 0 ? row.session_hits / opens : 1;
  const preloaded = row.preloaded_shards;
  const wastedRatio = preloaded > 0 ? row.preload_wasted / preloaded : 0;
  const maxPrefetchByCache = Math.max(64 * 1024, Math.floor(policy.cache_high_water_bytes / 4));
  if (opens >= 4 && (row.open_p95_ms > 1.5 || hitRate < 0.8) && wastedRatio <= 0.35) {
    set(
      "prefetch_budget_bytes",
      clamp(Math.max(policy.prefetch_budget_bytes, 256 * 1024) * 2, 0, Math.min(maxPrefetchByCache, 16 * 1024 * 1024)),
      `open_p95=${round2(row.open_p95_ms)}ms hitRate=${round2(hitRate)} -> prefetch more hot shards`,
    );
    set(
      "prefetch_max_shards",
      clamp(Math.max(8, policy.prefetch_max_shards) * 2, 0, 256),
      "raise prefetch shard cap with hot read pressure",
    );
  } else if (wastedRatio > 0.5 && preloaded >= 4) {
    const half = Math.floor(policy.prefetch_budget_bytes / 2);
    set(
      "prefetch_budget_bytes",
      half < 64 * 1024 ? 0 : half,
      `preload waste=${round2(wastedRatio)} -> shrink prefetch budget`,
    );
    const halfShards = Math.floor(policy.prefetch_max_shards / 2);
    set("prefetch_max_shards", halfShards < 4 ? 0 : halfShards, "preload waste -> fewer prefetched shards");
  }

  // Memory guard: shrink local cache + prefetch when RSS crosses its limit.
  if (row.rss_bytes > policy.rss_limit_bytes) {
    const smaller = clamp(Math.floor(policy.cache_high_water_bytes * 0.75), 512 * 1024, 512 * 1024 * 1024);
    set("cache_high_water_bytes", smaller, `rss=${row.rss_bytes} > rss_limit=${policy.rss_limit_bytes}`);
    if (next.prefetch_budget_bytes > Math.floor(smaller / 4)) {
      set("prefetch_budget_bytes", Math.floor(smaller / 4), "cap prefetch budget by cache high water");
    }
    actions.trimCache = true;
  }

  // Local cache budget must stay below the local storage limit.
  if (limit > 0 && policy.cache_high_water_bytes > Math.floor(limit * 0.5)) {
    set(
      "cache_high_water_bytes",
      Math.max(512 * 1024, Math.floor(limit * 0.5)),
      "cache high-water exceeds half of local storage budget",
    );
  }

  if (row.delta_chain_count >= policy.compact_delta_count || row.compacted_shards === 0 && row.snapshot_compaction_ms > 100) {
    if (row.delta_chain_count >= policy.compact_delta_count) actions.compactNow = true;
  }

  return { policy: next, changes, pressure: round3(pressure), actions };
}
