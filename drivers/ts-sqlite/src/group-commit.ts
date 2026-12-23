import { performance } from "node:perf_hooks";
import { SqliteDriver, type SqliteDriverOptions } from "./sqlite-driver.ts";

export interface GroupPragmas {
  journalMode?: "DELETE" | "TRUNCATE" | "PERSIST" | "WAL";
  synchronous?: "OFF" | "NORMAL" | "FULL" | "EXTRA";
  busyTimeoutMs?: number;
  tempStore?: "MEMORY" | "FILE" | "DEFAULT";
  cacheSizeKiB?: number;
  foreignKeys?: boolean;
  mmapSizeBytes?: number;
  journalSizeLimitBytes?: number;
  /** SQLite locking_mode; EXCLUSIVE suits a single connection/process, single writer. */
  lockingMode?: "NORMAL" | "EXCLUSIVE";
  extra?: string[];
}

export interface GroupCommitOptions {
  /** How long to collect concurrent writes before committing (default 2 ms). */
  windowMs?: number;
  /** Maximum operations per transaction (default 64). */
  maxBatch?: number;
  pragmas?: GroupPragmas;
  driverOptions?: SqliteDriverOptions;
}

export interface GroupCommitStats {
  batches: number;
  commits: number;
  ops: number;
  failedOps: number;
  failedBatches: number;
  maxBatchObserved: number;
  avgBatchSize: number;
  batchLatencyMsMean: number;
  batchLatencyMsMax: number;
  batchLatencyMsTotal: number;
}

type Task<T> = {
  fn: (tx: TransactionContext) => T;
  resolve: (value: T) => void;
  reject: (error: unknown) => void;
};

type QueuedTask = Task<any>;

const MAX_CACHED_STATEMENTS = 256;

/**
 * Transaction context handed to write()/read() callbacks. It is only valid
 * inside the callback; all operations run on the single writer connection.
 */
export class TransactionContext {
  #db: SqliteDriver;
  #statements: Map<string, any>;

  constructor(db: SqliteDriver, statements: Map<string, any>) {
    this.#db = db;
    this.#statements = statements;
  }

  #statement(sql: string): any {
    const cached = this.#statements.get(sql);
    if (cached) {
      this.#statements.delete(sql);
      this.#statements.set(sql, cached);
      return cached;
    }
    const stmt = this.#db.prepare(sql);
    if (this.#statements.size >= MAX_CACHED_STATEMENTS) {
      const oldest = this.#statements.keys().next().value;
      if (oldest !== undefined) this.#statements.delete(oldest);
    }
    this.#statements.set(sql, stmt);
    return stmt;
  }

  exec(sql: string): void {
    this.#db.exec(sql);
  }

  prepare(sql: string): any {
    return this.#statement(sql);
  }

  run(sql: string, ...params: any[]): any {
    return this.#statement(sql).run(...params);
  }

  get(sql: string, ...params: any[]): any {
    return this.#statement(sql).get(...params);
  }

  all(sql: string, ...params: any[]): any[] {
    return this.#statement(sql).all(...params);
  }
}

/**
 * Single-writer driver that folds concurrent write()/read() callbacks into
 * one SQLite transaction and one COMMIT (one fsync under synchronous=FULL).
 *
 * Each callback runs inside its own SAVEPOINT. If a callback throws, its
 * savepoint is rolled back and only that caller receives the error; the other
 * operations still commit together. If COMMIT itself fails, every successful
 * callback in the batch receives the commit error.
 *
 * Callbacks MUST be synchronous; they cannot await inside the batch.
 */
export class GroupCommitDatabase {
  #driver: SqliteDriver;
  #statements = new Map<string, any>();
  #savepoints = new Map<number, { begin: any; release: any; rollback: any }>();
  #tx: TransactionContext;
  #queue: QueuedTask[] = [];
  #timer: ReturnType<typeof setTimeout> | null = null;
  #draining = false;
  #closing = false;
  #closed = false;
  #waiters: Array<{ resolve: () => void; reject: (error: unknown) => void }> = [];
  #paused = false;
  #windowMs: number;
  #maxBatch: number;
  #stats: GroupCommitStats = {
    batches: 0,
    commits: 0,
    ops: 0,
    failedOps: 0,
    failedBatches: 0,
    maxBatchObserved: 0,
    avgBatchSize: 0,
    batchLatencyMsMean: 0,
    batchLatencyMsMax: 0,
    batchLatencyMsTotal: 0,
  };

  constructor(path: string, options: GroupCommitOptions = {}) {
    this.#windowMs = Math.max(0, options.windowMs ?? 2);
    this.#maxBatch = Math.max(1, Math.floor(options.maxBatch ?? 64));
    this.#driver = new SqliteDriver(path, options.driverOptions ?? {});
    this.#tx = new TransactionContext(this.#driver, this.#statements);
    this.#applyPragmas(options.pragmas ?? {});
  }

  get windowMs(): number {
    return this.#windowMs;
  }

  get maxBatch(): number {
    return this.#maxBatch;
  }

  /**
   * Update batching limits at runtime. Used by the adaptive policy controller
   * to trade coalescing (fewer commits / less page write amplification) against
   * flush latency when local storage pressure rises.
   */
  updateBatching(next: { windowMs?: number; maxBatch?: number }): void {
    if (next.windowMs !== undefined) this.#windowMs = Math.max(0, next.windowMs);
    if (next.maxBatch !== undefined) this.#maxBatch = Math.max(1, Math.floor(next.maxBatch));
    if (this.#paused) return;
    if (this.#queue.length >= this.#maxBatch) {
      this.#kick();
    } else if (this.#queue.length > 0 && !this.#timer && !this.#draining) {
      this.#timer = setTimeout(() => {
        this.#timer = null;
        this.#kick();
      }, this.#windowMs);
    }
  }

  /**
   * Run a synchronous maintenance callback with all queued business writes
   * drained and new writes temporarily held in the queue. Because the callback
   * is synchronous, no JS task can interleave with it (useful for a WAL
   * checkpoint + cache mark-clean sequence).
   */
  async exclusive<T>(fn: () => T): Promise<T> {
    if (this.#closing || this.#closed) throw new Error("GroupCommitDatabase is closed");
    this.#paused = true;
    try {
      this.#kick();
      return fn();
    } finally {
      this.#paused = false;
      this.#kick();
    }
  }

  get driver(): SqliteDriver {
    return this.#driver;
  }

  #applyPragmas(p: GroupPragmas): void {
    this.#driver.exec(`PRAGMA busy_timeout = ${Math.max(0, Math.floor(p.busyTimeoutMs ?? 30000))};`);
    if (p.foreignKeys !== undefined) {
      this.#driver.exec(`PRAGMA foreign_keys = ${p.foreignKeys ? "ON" : "OFF"};`);
    }
    if (p.tempStore) this.#driver.exec(`PRAGMA temp_store = ${p.tempStore};`);
    if (p.cacheSizeKiB !== undefined) {
      this.#driver.exec(`PRAGMA cache_size = -${Math.max(1, Math.floor(p.cacheSizeKiB))};`);
    }
    if (p.mmapSizeBytes !== undefined) {
      this.#driver.exec(`PRAGMA mmap_size = ${Math.max(0, Math.floor(p.mmapSizeBytes))};`);
    }
    if (p.journalMode) {
      const row = this.#driver.prepare(`PRAGMA journal_mode = ${p.journalMode};`).get();
      const actual = String(row?.journal_mode ?? Object.values(row ?? {})[0] ?? "").toLowerCase();
      if (actual !== p.journalMode.toLowerCase()) {
        throw new Error(`requested journal_mode=${p.journalMode} but SQLite kept ${actual || "unknown"}`);
      }
    }
    if (p.lockingMode) this.#driver.exec(`PRAGMA locking_mode = ${p.lockingMode};`);
    if (p.synchronous) this.#driver.exec(`PRAGMA synchronous = ${p.synchronous};`);
    if (p.journalSizeLimitBytes !== undefined) {
      this.#driver.exec(`PRAGMA journal_size_limit = ${Math.max(0, Math.floor(p.journalSizeLimitBytes))};`);
    }
    for (const sql of p.extra ?? []) this.#driver.exec(sql);
  }

  write<T>(fn: (tx: TransactionContext) => T): Promise<T> {
    return this.#enqueue(fn);
  }

  /** Alias for write(); useful when a logical transaction spans several statements. */
  transaction<T>(fn: (tx: TransactionContext) => T): Promise<T> {
    return this.#enqueue(fn);
  }

  /**
   * Read path; ordered after previously submitted writes and before later ones.
   * Executes immediately when no work is queued, avoiding group-commit window
   * latency and an unnecessary write transaction on hot history reads.
   */
  read<T>(fn: (tx: TransactionContext) => T): Promise<T> {
    if (this.#closing || this.#closed) {
      return Promise.reject(new Error("GroupCommitDatabase is closed"));
    }
    if (this.#paused || this.#draining || this.#queue.length > 0) {
      const pending = this.#enqueue(fn);
      if (!this.#paused) this.#kick();
      return pending;
    }
    try {
      return Promise.resolve(fn(this.#tx));
    } catch (error) {
      return Promise.reject(error);
    }
  }

  #enqueue<T>(fn: (tx: TransactionContext) => T): Promise<T> {
    if (this.#closing || this.#closed) {
      return Promise.reject(new Error("GroupCommitDatabase is closed"));
    }
    return new Promise<T>((resolve, reject) => {
      this.#queue.push({ fn, resolve, reject });
      if (this.#paused) return;
      if (this.#queue.length >= this.#maxBatch) {
        this.#kick();
      } else if (!this.#timer && !this.#draining) {
        this.#timer = setTimeout(() => {
          this.#timer = null;
          this.#kick();
        }, this.#windowMs);
      }
    });
  }

  #kick(): void {
    if (this.#timer) {
      clearTimeout(this.#timer);
      this.#timer = null;
    }
    if (this.#draining || this.#queue.length === 0) {
      this.#settleWaiters();
      return;
    }
    this.#draining = true;
    try {
      while (this.#queue.length > 0) {
        const batch = this.#queue.splice(0, this.#maxBatch);
        this.#runBatch(batch);
      }
    } finally {
      this.#draining = false;
      this.#settleWaiters();
      if (this.#queue.length > 0 && !this.#paused) this.#kick();
    }
  }

  #control(sql: string): any {
    let stmt = this.#statements.get(sql);
    if (!stmt) {
      stmt = this.#driver.prepare(sql);
      this.#statements.set(sql, stmt);
    }
    return stmt;
  }

  #savepoint(index: number): { begin: any; release: any; rollback: any } {
    let entry = this.#savepoints.get(index);
    if (!entry) {
      const name = `gc_sp_${index}`;
      entry = {
        begin: this.#control(`SAVEPOINT ${name}`),
        release: this.#control(`RELEASE ${name}`),
        rollback: this.#control(`ROLLBACK TO ${name}`),
      };
      this.#savepoints.set(index, entry);
    }
    return entry;
  }

  #runBatch(batch: QueuedTask[]): void {
    const started = performance.now();
    this.#stats.batches++;
    if (batch.length > this.#stats.maxBatchObserved) this.#stats.maxBatchObserved = batch.length;
    try {
      this.#control("BEGIN IMMEDIATE").run();
    } catch (error) {
      this.#stats.failedBatches++;
      for (const task of batch) task.reject(error);
      return;
    }

    const succeeded: Array<{ task: QueuedTask; value: any }> = [];
    for (let i = 0; i < batch.length; i++) {
      const task = batch[i];
      const sp = this.#savepoint(i);
      try {
        sp.begin.run();
        const value = task.fn(this.#tx);
        if (value && typeof (value as any).then === "function") {
          throw new Error("GroupCommitDatabase callbacks must be synchronous");
        }
        sp.release.run();
        succeeded.push({ task, value });
      } catch (error) {
        try {
          sp.rollback.run();
          sp.release.run();
        } catch {
          // If the savepoint is already unusable, COMMIT below will fail and
          // reject every task in the batch.
        }
        this.#stats.failedOps++;
        task.reject(error);
      }
    }

    if (succeeded.length === 0) {
      try {
        this.#control("ROLLBACK").run();
      } catch {
        // ignore rollback failure
      }
      this.#recordLatency(batch.length, started);
      return;
    }

    try {
      this.#control("COMMIT").run();
    } catch (error) {
      try {
        this.#control("ROLLBACK").run();
      } catch {
        // ignore rollback failure
      }
      this.#stats.failedBatches++;
      this.#stats.failedOps += succeeded.length;
      for (const { task } of succeeded) task.reject(error);
      this.#recordLatency(batch.length, started);
      return;
    }

    this.#stats.commits++;
    this.#stats.ops += succeeded.length;
    for (const { task, value } of succeeded) task.resolve(value);
    this.#recordLatency(batch.length, started);
  }

  #recordLatency(batchSize: number, started: number): void {
    const elapsed = performance.now() - started;
    const total = this.#stats.batches;
    this.#stats.batchLatencyMsTotal += elapsed;
    this.#stats.batchLatencyMsMean = this.#stats.batchLatencyMsTotal / Math.max(1, total);
    if (elapsed > this.#stats.batchLatencyMsMax) this.#stats.batchLatencyMsMax = elapsed;
    this.#stats.avgBatchSize = this.#stats.ops > 0 ? this.#stats.ops / Math.max(1, this.#stats.commits) : 0;
    void batchSize;
  }

  #settleWaiters(): void {
    if (this.#draining || this.#queue.length > 0 || this.#waiters.length === 0) return;
    const waiters = this.#waiters.splice(0);
    for (const waiter of waiters) waiter.resolve();
  }

  /** Trigger an immediate flush and wait until all queued work has committed. */
  flush(): Promise<void> {
    if (this.#closed) return Promise.resolve();
    return new Promise<void>((resolve, reject) => {
      this.#waiters.push({ resolve, reject });
      this.#kick();
    });
  }

  stats(): GroupCommitStats {
    return { ...this.#stats };
  }

  journalMode(): string {
    const row = this.#driver.prepare("PRAGMA journal_mode;").get();
    return String(row?.journal_mode ?? Object.values(row ?? {})[0] ?? "").toLowerCase();
  }

  async checkpoint(mode: "PASSIVE" | "FULL" | "RESTART" | "TRUNCATE" = "TRUNCATE"): Promise<any> {
    await this.flush();
    return this.#driver.prepare(`PRAGMA wal_checkpoint(${mode});`).get();
  }

  async close(): Promise<void> {
    if (this.#closed) return;
    if (this.#closing) {
      await this.flush().catch(() => undefined);
      return;
    }
    this.#closing = true;
    await this.flush();
    this.#closed = true;
    this.#statements.clear();
    this.#savepoints.clear();
    this.#driver.close();
  }
}
