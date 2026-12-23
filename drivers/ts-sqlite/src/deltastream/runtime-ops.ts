/**
 * Runtime ops statistics tables and root-cause analysis.
 *
 * Rows are buffered in memory and batch-written to a container-local metrics
 * SQLite database (never on NFS). Every semantic operation records an
 * `runtime_ops` row; sub-steps record `runtime_op_spans` rows carrying the
 * bottleneck class; cold starts also write `cold_start_phases`; repeated SQL
 * statements are de-duplicated into `query_plan_stats` via EXPLAIN QUERY PLAN.
 */
import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

import { atomicWriteFile } from "./durable.ts";

export type RuntimePhase = "cold_start" | "warm" | "steady";

export type RuntimeBottleneck =
  | "nfs_read"
  | "nfs_write"
  | "metadata_rpc"
  | "local_fsync"
  | "local_io"
  | "sql_scan"
  | "sql_table_lookup"
  | "sql_index_lookup"
  | "temp_sort"
  | "cache_miss"
  | "verify_cpu"
  | "lock_wait";

export interface RuntimeOpInput {
  trace_id?: string | null;
  parent_op_id?: number | null;
  phase: RuntimePhase;
  op_group: string;
  op_name: string;
  db_name?: string | null;
  duration_ms: number;
  sql_text?: string | null;
  rows_returned?: number;
  rows_scanned?: number;
  bytes_read?: number;
  bytes_written?: number;
  pages_read?: number;
  pages_missed?: number;
  cache_hits?: number;
  cache_misses?: number;
  nfs_reads?: number;
  nfs_writes?: number;
  nfs_bytes?: number;
  fsyncs?: number;
  cpu_verify_ms?: number;
  lock_wait_ms?: number;
  status?: string;
  error?: string | null;
}

export interface RuntimeSpanInput {
  span_kind: string;
  source?: string | null;
  bytes?: number;
  duration_ms: number;
  bottleneck?: RuntimeBottleneck | null;
  note?: string | null;
}

export interface ColdPhaseInput {
  boot_id: string;
  phase: string;
  db_name?: string | null;
  duration_ms: number;
  bytes?: number;
  files?: number;
  pages?: number;
  cache_misses?: number;
  nfs_reads?: number;
  note?: string | null;
}

export interface RuntimeOpsOptions {
  dbPath?: string;
  dbName?: string;
  traceId?: string;
  /** Export a compact JSON summary here on flushSummary/close. */
  exportPath?: string | null;
  /** Flush the in-memory buffers when this many ops are pending. */
  flushThreshold?: number;
}

const SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS runtime_ops (
  op_id          INTEGER PRIMARY KEY,
  trace_id       TEXT,
  parent_op_id   INTEGER,
  ts_ms          INTEGER NOT NULL,
  pod            TEXT,
  pid            INTEGER,
  phase          TEXT NOT NULL,
  op_group       TEXT NOT NULL,
  op_name        TEXT NOT NULL,
  db_name        TEXT,
  duration_ms    REAL NOT NULL,
  sql_text       TEXT,
  rows_returned  INTEGER DEFAULT 0,
  rows_scanned   INTEGER DEFAULT 0,
  bytes_read     INTEGER DEFAULT 0,
  bytes_written  INTEGER DEFAULT 0,
  pages_read     INTEGER DEFAULT 0,
  pages_missed   INTEGER DEFAULT 0,
  cache_hits     INTEGER DEFAULT 0,
  cache_misses   INTEGER DEFAULT 0,
  nfs_reads      INTEGER DEFAULT 0,
  nfs_writes     INTEGER DEFAULT 0,
  nfs_bytes      INTEGER DEFAULT 0,
  fsyncs         INTEGER DEFAULT 0,
  cpu_verify_ms  REAL DEFAULT 0,
  lock_wait_ms   REAL DEFAULT 0,
  status         TEXT DEFAULT 'ok',
  error          TEXT
);
CREATE INDEX IF NOT EXISTS idx_runtime_ops_group_time ON runtime_ops(op_group, phase, ts_ms);

CREATE TABLE IF NOT EXISTS runtime_op_spans (
  span_id        INTEGER PRIMARY KEY AUTOINCREMENT,
  op_id          INTEGER NOT NULL,
  span_kind      TEXT NOT NULL,
  source         TEXT,
  bytes          INTEGER,
  duration_ms    REAL,
  bottleneck     TEXT,
  note           TEXT
);
CREATE INDEX IF NOT EXISTS idx_runtime_op_spans_op ON runtime_op_spans(op_id);

CREATE TABLE IF NOT EXISTS cold_start_phases (
  id            INTEGER PRIMARY KEY AUTOINCREMENT,
  ts_ms         INTEGER NOT NULL,
  pod           TEXT,
  boot_id       TEXT NOT NULL,
  phase         TEXT NOT NULL,
  db_name       TEXT,
  duration_ms   REAL,
  bytes         INTEGER,
  files         INTEGER,
  pages         INTEGER,
  cache_misses  INTEGER,
  nfs_reads     INTEGER,
  note          TEXT
);
CREATE INDEX IF NOT EXISTS idx_cold_start_phases_boot ON cold_start_phases(boot_id, id);

CREATE TABLE IF NOT EXISTS query_plan_stats (
  plan_id       INTEGER PRIMARY KEY AUTOINCREMENT,
  sql_hash      TEXT UNIQUE,
  sql_text      TEXT,
  explain_plan  TEXT,
  uses_index    INTEGER,
  seen_count    INTEGER,
  total_rows    INTEGER,
  total_ms      REAL,
  max_ms        REAL
);
`;

function round3(x: number): number {
  return Math.round(x * 1000) / 1000;
}

function percentile(sorted: number[], q: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil(sorted.length * q) - 1));
  return sorted[idx];
}

/** Classify an EXPLAIN QUERY PLAN result into 0=scan, 1=index, 2=covering index. */
export function classifyQueryPlan(rows: any[]): { uses_index: number; explain_plan: string } {
  const lines = rows.map((r) => {
    const values = Object.values(r ?? {});
    return String(values.length ? values[values.length - 1] : "");
  });
  const explain = lines.filter(Boolean).join("\n");
  const upper = explain.toUpperCase();
  const hasCovering = upper.includes("USING COVERING INDEX");
  const hasIndex = upper.includes("USING INDEX") || upper.includes("USING INTEGER PRIMARY KEY") || upper.includes("SEARCH ");
  const hasScan = /(^|\n)SCAN /.test(upper) || upper.startsWith("SCAN ");
  const hasTempSort = upper.includes("TEMP B-TREE");
  let uses = 0;
  if (hasCovering) uses = 2;
  else if (hasIndex) uses = 1;
  else if (hasScan) uses = 0;
  if (hasTempSort && uses > 0) {
    // Keep the index classification; the plan text carries the temp-sort detail.
  }
  return { uses_index: uses, explain_plan: explain };
}

/** Query EXPLAIN QUERY PLAN for a SQL statement; returns null when unsupported. */
export function explainQueryPlan(
  db: DatabaseSync,
  sql: string,
  params: any[] = [],
): { uses_index: number; explain_plan: string } | null {
  try {
    let rows: any[];
    if (params.length > 0) {
      rows = db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...params);
    } else {
      rows = db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all();
    }
    return classifyQueryPlan(rows);
  } catch {
    return null;
  }
}

export class RuntimeOpsRecorder {
  readonly dbPath: string;
  readonly bootId: string;
  private db: DatabaseSync;
  private traceId: string | null;
  private dbName: string | null;
  private exportPath: string | null;
  private flushThreshold: number;
  private nextOpId: number;
  private closed = false;
  private opBuffer: Array<{ id: number; ts_ms: number; input: RuntimeOpInput }> = [];
  private spanBuffer: Array<{ opId: number; input: RuntimeSpanInput }> = [];
  private coldBuffer: ColdPhaseInput[] = [];
  private plans = new Map<
    string,
    { sql_text: string; explain_plan: string; uses_index: number; seen_count: number; total_rows: number; total_ms: number; max_ms: number }
  >();

  constructor(options: RuntimeOpsOptions = {}) {
    const dbPath = options.dbPath || path.join(process.cwd(), "runtime-ops.db");
    fs.mkdirSync(path.dirname(dbPath), { recursive: true });
    this.dbPath = dbPath;
    this.db = new DatabaseSync(dbPath);
    this.db.exec("PRAGMA busy_timeout=5000");
    this.db.exec(SCHEMA_SQL);
    this.nextOpId = this.readMaxOpId() + 1;
    this.traceId = options.traceId ?? null;
    this.dbName = options.dbName ?? null;
    this.exportPath = options.exportPath ?? null;
    this.flushThreshold = Math.max(16, options.flushThreshold ?? 4096);
    this.bootId = crypto.randomUUID();
  }

  private readMaxOpId(): number {
    try {
      const row = this.db.prepare("SELECT COALESCE(MAX(op_id), 0) AS m FROM runtime_ops").get() as any;
      return Number(row?.m ?? 0);
    } catch {
      return 0;
    }
  }

  setTraceId(traceId: string): void {
    this.traceId = traceId;
  }

  recordOp(input: RuntimeOpInput): number {
    const id = this.nextOpId++;
    this.opBuffer.push({ id, ts_ms: Date.now(), input });
    if (this.opBuffer.length >= this.flushThreshold) this.flush();
    return id;
  }

  recordSpan(opId: number, input: RuntimeSpanInput): void {
    if (!Number.isFinite(opId)) return;
    this.spanBuffer.push({ opId, input });
    if (this.spanBuffer.length >= this.flushThreshold) this.flush();
  }

  recordColdPhase(input: ColdPhaseInput): void {
    this.coldBuffer.push(input);
  }

  recordQueryPlan(sql: string, rows: any[], rowsReturned: number, durationMs: number): void {
    this.recordQueryPlanResult(sql, classifyQueryPlan(rows), rowsReturned, durationMs);
  }

  recordQueryPlanResult(
    sql: string,
    classified: { uses_index: number; explain_plan: string },
    rowsReturned: number,
    durationMs: number,
  ): void {
    const hash = crypto.createHash("sha1").update(sql).digest("hex");
    const prev = this.plans.get(hash);
    if (!prev) {
      this.plans.set(hash, {
        sql_text: sql,
        explain_plan: classified.explain_plan,
        uses_index: classified.uses_index,
        seen_count: 1,
        total_rows: rowsReturned,
        total_ms: durationMs,
        max_ms: durationMs,
      });
    } else {
      prev.seen_count++;
      prev.total_rows += rowsReturned;
      prev.total_ms += durationMs;
      if (durationMs > prev.max_ms) prev.max_ms = durationMs;
    }
  }

  flush(): void {
    if (this.closed) return;
    if (
      this.opBuffer.length === 0 &&
      this.spanBuffer.length === 0 &&
      this.coldBuffer.length === 0 &&
      this.plans.size === 0
    ) {
      return;
    }
    const pf = this.plans;
    this.plans = new Map();
    const ops = this.opBuffer;
    const spans = this.spanBuffer;
    const colds = this.coldBuffer;
    this.opBuffer = [];
    this.spanBuffer = [];
    this.coldBuffer = [];
    this.db.exec("BEGIN IMMEDIATE");
    try {
      if (ops.length) {
        const stmt = this.db.prepare(
          `INSERT INTO runtime_ops(
            op_id, trace_id, parent_op_id, ts_ms, pod, pid, phase, op_group, op_name, db_name,
            duration_ms, sql_text, rows_returned, rows_scanned, bytes_read, bytes_written,
            pages_read, pages_missed, cache_hits, cache_misses, nfs_reads, nfs_writes,
            nfs_bytes, fsyncs, cpu_verify_ms, lock_wait_ms, status, error
          ) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`,
        );
        for (const { id, ts_ms, input } of ops) {
          stmt.run(
            id,
            input.trace_id ?? this.traceId,
            input.parent_op_id ?? null,
            ts_ms,
            process.env.HOSTNAME ?? null,
            process.pid,
            input.phase,
            input.op_group,
            input.op_name,
            input.db_name ?? this.dbName,
            round3(input.duration_ms),
            input.sql_text ?? null,
            Math.round(input.rows_returned ?? 0),
            Math.round(input.rows_scanned ?? 0),
            Math.round(input.bytes_read ?? 0),
            Math.round(input.bytes_written ?? 0),
            Math.round(input.pages_read ?? 0),
            Math.round(input.pages_missed ?? 0),
            Math.round(input.cache_hits ?? 0),
            Math.round(input.cache_misses ?? 0),
            Math.round(input.nfs_reads ?? 0),
            Math.round(input.nfs_writes ?? 0),
            Math.round(input.nfs_bytes ?? 0),
            Math.round(input.fsyncs ?? 0),
            round3(input.cpu_verify_ms ?? 0),
            round3(input.lock_wait_ms ?? 0),
            input.status ?? "ok",
            input.error ?? null,
          );
        }
      }
      if (spans.length) {
        const stmt = this.db.prepare(
          `INSERT INTO runtime_op_spans(op_id, span_kind, source, bytes, duration_ms, bottleneck, note)
           VALUES(?,?,?,?,?,?,?)`,
        );
        for (const { opId, input } of spans) {
          stmt.run(
            opId,
            input.span_kind,
            input.source ?? null,
            input.bytes === undefined ? null : Math.round(input.bytes),
            round3(input.duration_ms),
            input.bottleneck ?? null,
            input.note ?? null,
          );
        }
      }
      if (colds.length) {
        const stmt = this.db.prepare(
          `INSERT INTO cold_start_phases(ts_ms, pod, boot_id, phase, db_name, duration_ms, bytes, files, pages, cache_misses, nfs_reads, note)
           VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
        );
        const now = Date.now();
        for (const c of colds) {
          stmt.run(
            now,
            process.env.HOSTNAME ?? null,
            c.boot_id,
            c.phase,
            c.db_name ?? this.dbName,
            round3(c.duration_ms),
            c.bytes === undefined ? null : Math.round(c.bytes),
            c.files === undefined ? null : Math.round(c.files),
            c.pages === undefined ? null : Math.round(c.pages),
            c.cache_misses === undefined ? null : Math.round(c.cache_misses),
            c.nfs_reads === undefined ? null : Math.round(c.nfs_reads),
            c.note ?? null,
          );
        }
      }
      for (const plan of pf.values()) {
        this.db
          .prepare(
            `INSERT INTO query_plan_stats(sql_hash, sql_text, explain_plan, uses_index, seen_count, total_rows, total_ms, max_ms)
             VALUES(?,?,?,?,?,?,?,?)
             ON CONFLICT(sql_hash) DO UPDATE SET
               seen_count = seen_count + excluded.seen_count,
               total_rows = total_rows + excluded.total_rows,
               total_ms = total_ms + excluded.total_ms,
               max_ms = MAX(max_ms, excluded.max_ms),
               explain_plan = excluded.explain_plan,
               uses_index = excluded.uses_index`,
          )
          .run(
            crypto.createHash("sha1").update(plan.sql_text).digest("hex"),
            plan.sql_text,
            plan.explain_plan,
            plan.uses_index,
            plan.seen_count,
            plan.total_rows,
            round3(plan.total_ms),
            round3(plan.max_ms),
          );
      }
      this.db.exec("COMMIT");
    } catch (e) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        // ignore rollback failure
      }
      throw e;
    }
  }

  /** Aggregate and attribute recorded operations by bottleneck. */
  summary(): RuntimeOpsSummary {
    this.flush();
    const opRows = this.db
      .prepare(
        `SELECT op_group, phase, op_name, duration_ms, rows_returned, rows_scanned,
                bytes_read, bytes_written, pages_read, pages_missed, nfs_reads, nfs_writes,
                nfs_bytes, fsyncs, cpu_verify_ms, lock_wait_ms
         FROM runtime_ops ORDER BY op_id`,
      )
      .all() as any[];
    const grouped = new Map<string, any[]>();
    for (const row of opRows) {
      const key = `${row.op_group}|${row.phase}|${row.op_name}`;
      const list = grouped.get(key);
      if (list) list.push(row);
      else grouped.set(key, [row]);
    }
    const ops = [...grouped.entries()].map(([key, rows]) => {
      const [op_group, phase, op_name] = key.split("|");
      const durations = rows.map((r) => Number(r.duration_ms)).sort((a, b) => a - b);
      const sum = (field: string) => rows.reduce((acc, r) => acc + Number(r[field] ?? 0), 0);
      const total = sum("duration_ms");
      return {
        op_group,
        phase,
        op_name,
        n: rows.length,
        total_ms: round3(total),
        avg_ms: round3(total / rows.length),
        p50_ms: round3(percentile(durations, 0.5)),
        p95_ms: round3(percentile(durations, 0.95)),
        max_ms: round3(durations[durations.length - 1] ?? 0),
        rows_returned: Math.round(sum("rows_returned") / rows.length),
        rows_scanned: Math.round(sum("rows_scanned") / rows.length),
        bytes_read: Math.round(sum("bytes_read") / rows.length),
        bytes_written: Math.round(sum("bytes_written") / rows.length),
        pages_read: Math.round(sum("pages_read") / rows.length),
        pages_missed: Math.round(sum("pages_missed") / rows.length),
        nfs_reads: Math.round(sum("nfs_reads") / rows.length),
        nfs_writes: Math.round(sum("nfs_writes") / rows.length),
        nfs_bytes: Math.round(sum("nfs_bytes") / rows.length),
        fsyncs: Math.round(sum("fsyncs") / rows.length),
        cpu_verify_ms: round3(sum("cpu_verify_ms") / rows.length),
        lock_wait_ms: round3(sum("lock_wait_ms") / rows.length),
      };
    });
    ops.sort((a, b) => b.total_ms - a.total_ms);

    const spanRows = this.db
      .prepare(
        `SELECT o.op_group, o.phase, o.op_name, s.span_kind, s.bottleneck,
                COUNT(*) n, SUM(s.duration_ms) total_ms, SUM(COALESCE(s.bytes, 0)) bytes
         FROM runtime_op_spans s JOIN runtime_ops o ON o.op_id = s.op_id
         GROUP BY o.op_group, o.phase, o.op_name, s.span_kind, s.bottleneck
         ORDER BY total_ms DESC`,
      )
      .all() as any[];
    const spanTotals = new Map<string, number>();
    for (const r of spanRows) {
      const key = `${r.op_group}|${r.phase}|${r.op_name}`;
      spanTotals.set(key, (spanTotals.get(key) ?? 0) + Number(r.total_ms ?? 0));
    }
    const bottlenecks = spanRows.map((r) => {
      const key = `${r.op_group}|${r.phase}|${r.op_name}`;
      const total = spanTotals.get(key) ?? 0;
      return {
        op_group: r.op_group,
        phase: r.phase,
        op_name: r.op_name,
        span_kind: r.span_kind,
        bottleneck: r.bottleneck ?? "unattributed",
        n: Number(r.n),
        total_ms: round3(Number(r.total_ms ?? 0)),
        bytes: Math.round(Number(r.bytes ?? 0)),
        pct: round3(total > 0 ? (Number(r.total_ms ?? 0) / total) * 100 : 0),
      };
    });

    const coldRows = this.db
      .prepare(
        `SELECT boot_id, phase, db_name, duration_ms, bytes, files, pages, cache_misses, nfs_reads, note
         FROM cold_start_phases ORDER BY id`,
      )
      .all() as any[];
    const cold_start = coldRows.map((r) => ({
      boot_id: r.boot_id,
      phase: r.phase,
      db_name: r.db_name,
      duration_ms: round3(Number(r.duration_ms ?? 0)),
      bytes: r.bytes === null ? null : Number(r.bytes),
      files: r.files === null ? null : Number(r.files),
      pages: r.pages === null ? null : Number(r.pages),
      cache_misses: r.cache_misses === null ? null : Number(r.cache_misses),
      nfs_reads: r.nfs_reads === null ? null : Number(r.nfs_reads),
      note: r.note,
    }));

    const planRows = this.db
      .prepare("SELECT sql_text, explain_plan, uses_index, seen_count, total_rows, total_ms, max_ms FROM query_plan_stats ORDER BY total_ms DESC")
      .all() as any[];
    const query_plans = planRows.map((r) => ({
      sql_text: r.sql_text,
      explain_plan: r.explain_plan,
      uses_index: Number(r.uses_index ?? 0),
      seen_count: Number(r.seen_count ?? 0),
      total_rows: Number(r.total_rows ?? 0),
      total_ms: round3(Number(r.total_ms ?? 0)),
      max_ms: round3(Number(r.max_ms ?? 0)),
    }));

    return {
      db_path: this.dbPath,
      boot_id: this.bootId,
      ops,
      bottlenecks,
      cold_start,
      query_plans,
      history_reads: ops.filter((o) => o.op_group === "history_read"),
      slowest: ops.slice(0, 10),
      root_causes: this.rootCausesFrom(ops, bottlenecks),
    };
  }

  /** Trace the dominant bottleneck for one op name (optionally a phase). */
  rootCause(opName: string, phase?: string): {
    op_name: string;
    phase: string | null;
    samples: number;
    total_ms: number;
    dominant: string | null;
    breakdown: Array<{ bottleneck: string; span_kind: string; total_ms: number; pct: number; n: number }>;
  } {
    this.flush();
    const summary = this.summary();
    const matching = summary.ops.filter(
      (o) => o.op_name === opName && (phase === undefined || o.phase === phase),
    );
    const breakdown = summary.bottlenecks
      .filter((b) => b.op_name === opName && (phase === undefined || b.phase === phase))
      .map((b) => ({
        bottleneck: b.bottleneck,
        span_kind: b.span_kind,
        total_ms: b.total_ms,
        pct: b.pct,
        n: b.n,
      }));
    const merged = new Map<string, { bottleneck: string; span_kind: string; total_ms: number; n: number }>();
    for (const b of breakdown) {
      const prev = merged.get(b.bottleneck);
      if (prev) {
        prev.total_ms += b.total_ms;
        prev.n += b.n;
        if (b.span_kind !== prev.span_kind) prev.span_kind = `${prev.span_kind}+${b.span_kind}`;
      } else {
        merged.set(b.bottleneck, { bottleneck: b.bottleneck, span_kind: b.span_kind, total_ms: b.total_ms, n: b.n });
      }
    }
    const totalSpan = [...merged.values()].reduce((a, b) => a + b.total_ms, 0);
    const list = [...merged.values()]
      .map((m) => ({ ...m, total_ms: round3(m.total_ms), pct: round3(totalSpan > 0 ? (m.total_ms / totalSpan) * 100 : 0) }))
      .sort((a, b) => b.total_ms - a.total_ms);
    return {
      op_name: opName,
      phase: phase ?? null,
      samples: matching.reduce((a, o) => a + o.n, 0),
      total_ms: round3(matching.reduce((a, o) => a + o.total_ms, 0)),
      dominant: list[0]?.bottleneck ?? null,
      breakdown: list,
    };
  }

  private rootCausesFrom(ops: RuntimeOpsSummary["ops"], bottlenecks: RuntimeOpsSummary["bottlenecks"]) {
    const byKey = new Map<string, RuntimeOpsSummary["bottlenecks"]>();
    for (const b of bottlenecks) {
      const key = `${b.op_group}|${b.phase}|${b.op_name}`;
      const list = byKey.get(key) ?? [];
      list.push(b);
      byKey.set(key, list);
    }
    return ops.map((o) => {
      const key = `${o.op_group}|${o.phase}|${o.op_name}`;
      const list = byKey.get(key) ?? [];
      const merged = new Map<string, number>();
      for (const b of list) merged.set(b.bottleneck, (merged.get(b.bottleneck) ?? 0) + b.total_ms);
      const total = [...merged.values()].reduce((a, b) => a + b, 0);
      const ranked = [...merged.entries()]
        .map(([bottleneck, total_ms]) => ({ bottleneck, total_ms: round3(total_ms), pct: round3(total > 0 ? (total_ms / total) * 100 : 0) }))
        .sort((a, b) => b.total_ms - a.total_ms);
      return {
        op_group: o.op_group,
        phase: o.phase,
        op_name: o.op_name,
        n: o.n,
        avg_ms: o.avg_ms,
        p95_ms: o.p95_ms,
        dominant: ranked[0]?.bottleneck ?? null,
        breakdown: ranked,
      };
    });
  }

  exportSummary(file?: string | null): RuntimeOpsSummary {
    const summary = this.summary();
    const dest = file ?? this.exportPath;
    if (dest) atomicWriteFile(dest, JSON.stringify(summary, null, 2) + "\n");
    return summary;
  }

  close(): void {
    if (this.closed) return;
    try {
      if (this.exportPath) this.exportSummary(this.exportPath);
      else this.flush();
    } finally {
      this.closed = true;
      try {
        this.db.close();
      } catch {
        // ignore close failure
      }
    }
  }
}

export interface RuntimeOpsSummary {
  db_path: string;
  boot_id: string;
  ops: Array<{
    op_group: string;
    phase: string;
    op_name: string;
    n: number;
    total_ms: number;
    avg_ms: number;
    p50_ms: number;
    p95_ms: number;
    max_ms: number;
    rows_returned: number;
    rows_scanned: number;
    bytes_read: number;
    bytes_written: number;
    pages_read: number;
    pages_missed: number;
    nfs_reads: number;
    nfs_writes: number;
    nfs_bytes: number;
    fsyncs: number;
    cpu_verify_ms: number;
    lock_wait_ms: number;
  }>;
  bottlenecks: Array<{
    op_group: string;
    phase: string;
    op_name: string;
    span_kind: string;
    bottleneck: string;
    n: number;
    total_ms: number;
    bytes: number;
    pct: number;
  }>;
  cold_start: Array<{
    boot_id: string;
    phase: string;
    db_name: string | null;
    duration_ms: number;
    bytes: number | null;
    files: number | null;
    pages: number | null;
    cache_misses: number | null;
    nfs_reads: number | null;
    note: string | null;
  }>;
  query_plans: Array<{
    sql_text: string;
    explain_plan: string;
    uses_index: number;
    seen_count: number;
    total_rows: number;
    total_ms: number;
    max_ms: number;
  }>;
  history_reads: RuntimeOpsSummary["ops"];
  slowest: RuntimeOpsSummary["ops"];
  root_causes: Array<{
    op_group: string;
    phase: string;
    op_name: string;
    n: number;
    avg_ms: number;
    p95_ms: number;
    dominant: string | null;
    breakdown: Array<{ bottleneck: string; total_ms: number; pct: number }>;
  }>;
}

/** Open a recorder pre-configured with a trace id and optional export path. */
export function openRuntimeOpsRecorder(options: RuntimeOpsOptions = {}): RuntimeOpsRecorder {
  return new RuntimeOpsRecorder(options);
}

