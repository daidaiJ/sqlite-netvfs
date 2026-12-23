/**
 * Lightweight optional in-memory metrics for the SQLite driver facades.
 *
 * Unlike runtime_ops tables (which persist per-op rows into a separate SQLite
 * database), this collector keeps only fixed-size counters + a log-bucket
 * histogram per category in memory, with an optional synchronous event sink.
 * It is off by default and touches only a few integers per operation when on.
 */
import { performance } from "node:perf_hooks";

export type SqliteMetricCategory = "cold_start" | "query" | "write" | "commit" | "maintenance";

export interface SqliteMetricEvent {
  category: SqliteMetricCategory;
  op: string;
  durationMs: number;
  ok: boolean;
  timestampMs: number;
  rows?: number;
  bytes?: number;
  error?: string;
  sql?: string;
  /** Phase timings for a cold-start event. */
  phases?: Record<string, number>;
}

export interface SqliteMetricsOptions {
  /** Called synchronously for every recorded event; keep it fast. */
  onEvent?: (event: SqliteMetricEvent) => void;
  /** Keep the last N events for snapshot().recent (default 64, 0 disables). */
  recentLimit?: number;
  /** Include up to N characters of the SQL text in events (default 0 = omitted). */
  sqlLength?: number;
}

export interface SqliteMetricStat {
  count: number;
  errors: number;
  totalMs: number;
  avgMs: number;
  minMs: number;
  maxMs: number;
  /** Upper-bound approximations from a fixed log-bucket histogram. */
  p50Ms: number;
  p95Ms: number;
  p99Ms: number;
}

export interface SqliteMetricsSnapshot {
  enabled: true;
  startedAt: string;
  uptimeMs: number;
  cold_start: SqliteMetricStat & { lastPhases?: Record<string, number> };
  query: SqliteMetricStat;
  write: SqliteMetricStat;
  commit: SqliteMetricStat;
  maintenance: SqliteMetricStat;
  total: { count: number; errors: number; totalMs: number };
  byOp: Record<
    string,
    { category: SqliteMetricCategory; op: string; count: number; totalMs: number; avgMs: number; maxMs: number }
  >;
  recent: SqliteMetricEvent[];
}

const CATEGORIES: SqliteMetricCategory[] = ["cold_start", "query", "write", "commit", "maintenance"];
const CATEGORY_INDEX: Record<SqliteMetricCategory, number> = {
  cold_start: 0,
  query: 1,
  write: 2,
  commit: 3,
  maintenance: 4,
};
const BUCKETS = [
  0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000,
];

class Acc {
  count = 0;
  errors = 0;
  totalMs = 0;
  minMs = 0;
  maxMs = 0;
  buckets: number[];

  constructor(bucketCount: number) {
    this.buckets = new Array(bucketCount + 1).fill(0);
  }

  add(durationMs: number, ok: boolean): void {
    this.count++;
    if (!ok) this.errors++;
    this.totalMs += durationMs;
    if (this.count === 1 || durationMs < this.minMs) this.minMs = durationMs;
    if (durationMs > this.maxMs) this.maxMs = durationMs;
    let lo = 0;
    let hi = BUCKETS.length;
    while (lo < hi) {
      const mid = (lo + hi) >> 1;
      if (durationMs > BUCKETS[mid]) lo = mid + 1;
      else hi = mid;
    }
    this.buckets[lo]++;
  }

  percentile(p: number): number {
    if (this.count === 0) return 0;
    const rank = Math.max(1, Math.ceil((p / 100) * this.count));
    let seen = 0;
    for (let i = 0; i < this.buckets.length; i++) {
      seen += this.buckets[i];
      if (seen >= rank) return i < BUCKETS.length ? BUCKETS[i] : this.maxMs;
    }
    return this.maxMs;
  }

  stat(): SqliteMetricStat {
    const n = this.count;
    return {
      count: n,
      errors: this.errors,
      totalMs: this.totalMs,
      avgMs: n ? this.totalMs / n : 0,
      minMs: n ? this.minMs : 0,
      maxMs: this.maxMs,
      p50Ms: this.percentile(50),
      p95Ms: this.percentile(95),
      p99Ms: this.percentile(99),
    };
  }

  reset(): void {
    this.count = 0;
    this.errors = 0;
    this.totalMs = 0;
    this.minMs = 0;
    this.maxMs = 0;
    this.buckets.fill(0);
  }
}

interface OpAcc {
  category: SqliteMetricCategory;
  count: number;
  totalMs: number;
  maxMs: number;
}

export interface SqliteMetricRecordExtra {
  ok?: boolean;
  rows?: number;
  bytes?: number;
  error?: string;
  sql?: string;
  phases?: Record<string, number>;
}

export class SqliteMetrics {
  private readonly opts: SqliteMetricsOptions;
  private cats: Acc[] = [];
  private opAcc: Array<Map<string, OpAcc>> = [];
  private recentBuf: Array<SqliteMetricEvent | undefined> = [];
  private recentHead = 0;
  private recentCount = 0;
  private recentLimit: number;
  startedAtMs: number;
  private lastColdPhases?: Record<string, number>;

  constructor(options: SqliteMetricsOptions = {}) {
    this.opts = options;
    this.recentLimit = Math.max(0, Math.floor(options.recentLimit ?? 64));
    this.startedAtMs = performance.now();
    this.reset();
  }

  record(
    category: SqliteMetricCategory,
    op: string,
    durationMs: number,
    extra: SqliteMetricRecordExtra = {},
  ): void {
    const d = Number.isFinite(durationMs) && durationMs > 0 ? durationMs : 0;
    const ok = extra.ok !== false;
    const ci = CATEGORY_INDEX[category];
    const acc = this.cats[ci];
    acc.add(d, ok);

    let ops = this.opAcc[ci];
    let oa = ops.get(op);
    if (!oa) {
      oa = { category, count: 0, totalMs: 0, maxMs: 0 };
      ops.set(op, oa);
    }
    oa.count++;
    oa.totalMs += d;
    if (d > oa.maxMs) oa.maxMs = d;

    if (category === "cold_start" && extra.phases) this.lastColdPhases = { ...extra.phases };

    if (!this.opts.onEvent && this.recentLimit === 0 && !this.opts.sqlLength) return;

    const event: SqliteMetricEvent = {
      category,
      op,
      durationMs: d,
      ok,
      timestampMs: Date.now(),
    };
    if (extra.rows !== undefined) event.rows = extra.rows;
    if (extra.bytes !== undefined) event.bytes = extra.bytes;
    if (!ok && extra.error) event.error = extra.error;
    if (extra.sql && this.opts.sqlLength && this.opts.sqlLength > 0) {
      event.sql = extra.sql.length > this.opts.sqlLength ? extra.sql.slice(0, this.opts.sqlLength) : extra.sql;
    }
    if (extra.phases) event.phases = { ...extra.phases };

    if (this.recentLimit > 0) {
      if (this.recentCount < this.recentLimit) {
        this.recentBuf[this.recentCount++] = event;
      } else {
        this.recentBuf[this.recentHead] = event;
        this.recentHead = (this.recentHead + 1) % this.recentLimit;
      }
    }
    if (this.opts.onEvent) {
      try {
        this.opts.onEvent(event);
      } catch {
        // metrics must never break database operations
      }
    }
  }

  snapshot(): SqliteMetricsSnapshot {
    const stat = (category: SqliteMetricCategory): SqliteMetricStat => this.cats[CATEGORY_INDEX[category]].stat();
    const byOp: SqliteMetricsSnapshot["byOp"] = {};
    let totalCount = 0;
    let totalErrors = 0;
    let totalMs = 0;
    for (let ci = 0; ci < CATEGORIES.length; ci++) {
      const category = CATEGORIES[ci];
      const acc = this.cats[ci];
      totalCount += acc.count;
      totalErrors += acc.errors;
      totalMs += acc.totalMs;
      for (const [op, oa] of this.opAcc[ci]) {
        byOp[`${category}:${op}`] = {
          category,
          op,
          count: oa.count,
          totalMs: oa.totalMs,
          avgMs: oa.count ? oa.totalMs / oa.count : 0,
          maxMs: oa.maxMs,
        };
      }
    }
    const cold = stat("cold_start");
    return {
      enabled: true,
      startedAt: new Date(Date.now() - (performance.now() - this.startedAtMs)).toISOString(),
      uptimeMs: performance.now() - this.startedAtMs,
      cold_start: this.lastColdPhases ? { ...cold, lastPhases: { ...this.lastColdPhases } } : cold,
      query: stat("query"),
      write: stat("write"),
      commit: stat("commit"),
      maintenance: stat("maintenance"),
      total: { count: totalCount, errors: totalErrors, totalMs },
      byOp,
      recent: this.recentEvents(),
    };
  }

  private recentEvents(): SqliteMetricEvent[] {
    const out: SqliteMetricEvent[] = [];
    for (let i = 0; i < this.recentCount; i++) {
      const ev = this.recentBuf[(this.recentHead + i) % this.recentLimit];
      if (ev) out.push(ev);
    }
    return out;
  }

  reset(): void {
    if (this.cats.length === 0) {
      for (let i = 0; i < CATEGORIES.length; i++) {
        this.cats.push(new Acc(BUCKETS.length));
        this.opAcc.push(new Map());
      }
    } else {
      for (const acc of this.cats) acc.reset();
      for (const ops of this.opAcc) ops.clear();
    }
    this.recentBuf = [];
    this.recentHead = 0;
    this.recentCount = 0;
    this.lastColdPhases = undefined;
    this.startedAtMs = performance.now();
  }
}

export function createSqliteMetrics(
  option?: boolean | SqliteMetrics | SqliteMetricsOptions,
): SqliteMetrics | null {
  if (!option) return null;
  if (option instanceof SqliteMetrics) return option;
  if (option === true) return new SqliteMetrics();
  return new SqliteMetrics(option);
}
