/**
 * Incremental-sync stability harness for the OpenClaw-style stores.
 *
 * Exercises realistic workloads (chat turns, history reads, deletes, large
 * payloads, a long import transaction, burst/idle, read-heavy traffic and a
 * durable-write fault) against both incremental implementations:
 *   - SnapshotApplySyncDatabase (synchronous OpenClaw facade)
 *   - DeltaStreamDatabase (async delta stream)
 *
 * For every scenario it records sync health (stalls, failures, pending time),
 * closes and reopens from the durable copy, then compares row counts, content
 * digest and PRAGMA integrity_check.
 *
 * Usage:
 *   node bench/incremental-sync-stability.ts --out bench/results/incremental-stability-local.json
 *   node bench/incremental-sync-stability.ts --kind delta-stream --root /pvc/oc-stability --out ... --stall-ms 1000
 */

import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import {
  openDeltaStreamDatabase,
  openSnapshotApplyDatabaseSync,
  type DeltaStreamDatabase,
  type SnapshotApplySyncDatabase,
  type SyncHealthSnapshot,
  type SyncStaleError,
} from "../src/index.ts";

type AnyRow = Record<string, any>;

interface Tx {
  exec(sql: string): void;
  run(sql: string, ...params: any[]): any;
  get(sql: string, ...params: any[]): AnyRow | undefined;
  all(sql: string, ...params: any[]): AnyRow[];
}

interface StoreAdapter {
  kind: string;
  durableDir: string;
  localPath: string;
  faultTarget: string;
  stallTimeoutMs: number;
  errors: SyncStaleError[];
  writeTx<T>(fn: (tx: Tx) => T): Promise<T>;
  readTx<T>(fn: (tx: Tx) => T): Promise<T>;
  flush(): Promise<void>;
  close(): Promise<void>;
  status(): SyncHealthSnapshot;
  stats(): any;
  integrityCheck(): string;
  counters(): { transactions: number; writes: number; reads: number };
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function makeTx(
  raw: { exec(s: string): void; run(s: string, ...p: any[]): any; get(s: string, ...p: any[]): any; all(s: string, ...p: any[]): any[] },
  counters: { writes: number; reads: number },
  kind: "write" | "read",
): Tx {
  return {
    exec(sql: string): void {
      if (kind === "write") counters.writes++;
      raw.exec(sql);
    },
    run(sql: string, ...params: any[]): any {
      counters.writes++;
      return raw.run(sql, ...params);
    },
    get(sql: string, ...params: any[]): AnyRow | undefined {
      counters.reads++;
      return raw.get(sql, ...params);
    },
    all(sql: string, ...params: any[]): AnyRow[] {
      counters.reads++;
      return raw.all(sql, ...params);
    },
  };
}

class SyncAdapter implements StoreAdapter {
  readonly kind = "snapshot-apply-sync";
  db: SnapshotApplySyncDatabase;
  readonly countersState = { transactions: 0, writes: 0, reads: 0 };
  errors: SyncStaleError[] = [];
  readonly stallTimeoutMs: number;

  constructor(db: SnapshotApplySyncDatabase, errors: SyncStaleError[], stallTimeoutMs: number) {
    this.db = db;
    this.errors = errors;
    this.stallTimeoutMs = stallTimeoutMs;
  }

  get durableDir(): string {
    return this.db.durableDir;
  }
  get localPath(): string {
    return this.db.localPath;
  }
  get faultTarget(): string {
    return this.db.patchesDir;
  }

  async writeTx<T>(fn: (tx: Tx) => T): Promise<T> {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const res = fn(makeTx(
        {
          exec: (s) => this.db.exec(s),
          run: (s, ...p) => this.db.prepare(s).run(...p),
          get: (s, ...p) => this.db.prepare(s).get(...p) as AnyRow | undefined,
          all: (s, ...p) => this.db.prepare(s).all(...p) as AnyRow[],
        },
        this.countersState,
        "write",
      ));
      this.db.exec("COMMIT");
      this.countersState.transactions++;
      return res;
    } catch (e) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        // ignore rollback failure
      }
      throw e;
    }
  }

  async readTx<T>(fn: (tx: Tx) => T): Promise<T> {
    return fn(makeTx(
      {
        exec: (s) => this.db.exec(s),
        run: (s, ...p) => this.db.prepare(s).run(...p),
        get: (s, ...p) => this.db.prepare(s).get(...p) as AnyRow | undefined,
        all: (s, ...p) => this.db.prepare(s).all(...p) as AnyRow[],
      },
      this.countersState,
      "read",
    ));
  }

  async flush(): Promise<void> {
    this.db.flush();
  }
  async close(): Promise<void> {
    this.db.close();
  }
  status(): SyncHealthSnapshot {
    return this.db.syncStatus();
  }
  stats(): any {
    return this.db.stats();
  }
  integrityCheck(): string {
    const row = this.db.prepare("PRAGMA integrity_check").get() as AnyRow;
    return String(Object.values(row ?? {})[0] ?? "");
  }
  counters() {
    return { ...this.countersState };
  }
}

class DeltaAdapter implements StoreAdapter {
  readonly kind = "delta-stream";
  ds: DeltaStreamDatabase;
  readonly countersState = { transactions: 0, writes: 0, reads: 0 };
  errors: SyncStaleError[] = [];
  readonly stallTimeoutMs: number;

  constructor(ds: DeltaStreamDatabase, errors: SyncStaleError[], stallTimeoutMs: number) {
    this.ds = ds;
    this.errors = errors;
    this.stallTimeoutMs = stallTimeoutMs;
  }

  get durableDir(): string {
    return this.ds.durableDir;
  }
  get localPath(): string {
    return this.ds.localPath;
  }
  get faultTarget(): string {
    return path.join(this.ds.durableDir, "deltas");
  }

  async writeTx<T>(fn: (tx: Tx) => T): Promise<T> {
    const res = await this.ds.write((raw: any) => {
      this.countersState.transactions++;
      return fn(makeTx(
        {
          exec: (s) => raw.exec(s),
          run: (s, ...p) => raw.run(s, ...p),
          get: (s, ...p) => raw.get(s, ...p),
          all: (s, ...p) => raw.all(s, ...p),
        },
        this.countersState,
        "write",
      ));
    });
    return res as T;
  }

  async readTx<T>(fn: (tx: Tx) => T): Promise<T> {
    return (await this.ds.read((raw: any) => fn(makeTx(
      {
        exec: (s) => raw.exec(s),
        run: (s, ...p) => raw.run(s, ...p),
        get: (s, ...p) => raw.get(s, ...p),
        all: (s, ...p) => raw.all(s, ...p),
      },
      this.countersState,
      "read",
    )))) as T;
  }

  async flush(): Promise<void> {
    await this.ds.flush();
  }
  async close(): Promise<void> {
    await this.ds.close();
  }
  status(): SyncHealthSnapshot {
    return this.ds.syncStatus();
  }
  stats(): any {
    return this.ds.stats();
  }
  integrityCheck(): string {
    const row = this.ds.database.driver.prepare("PRAGMA integrity_check").get() as AnyRow;
    return String(Object.values(row ?? {})[0] ?? "");
  }
  counters() {
    return { ...this.countersState };
  }
}

interface OpenOptions {
  kind: string;
  localPath: string;
  durableDir: string;
  stallMs: number;
  basePolicy?: Record<string, number>;
}

async function openStore(opts: OpenOptions): Promise<StoreAdapter> {
  const errors: SyncStaleError[] = [];
  if (opts.kind === "snapshot-apply-sync") {
    const db = openSnapshotApplyDatabaseSync({
      localPath: opts.localPath,
      durableDir: opts.durableDir,
      fastLocalPath: true,
      autoStart: true,
      tickIntervalMs: 10,
      leaseTtlMs: 5000,
      syncStallTimeoutMs: opts.stallMs,
      onSyncError: (err) => errors.push(err),
      policy: { delta_flush_interval_ms: 20, ...(opts.basePolicy ?? {}) },
    });
    return new SyncAdapter(db, errors, opts.stallMs);
  }
  if (opts.kind === "delta-stream") {
    const ds = await openDeltaStreamDatabase({
      localPath: opts.localPath,
      durableDir: opts.durableDir,
      autoStart: true,
      tickIntervalMs: 10,
      leaseTtlMs: 5000,
      syncStallTimeoutMs: opts.stallMs,
      onSyncError: (err) => errors.push(err),
      policy: { delta_flush_interval_ms: 20, ...(opts.basePolicy ?? {}) },
    });
    return new DeltaAdapter(ds, errors, opts.stallMs);
  }
  throw new Error(`unknown store kind: ${opts.kind}`);
}

async function reopenVerify(kind: string, durableDir: string, localPath: string) {
  if (kind === "snapshot-apply-sync") {
    const db = openSnapshotApplyDatabaseSync({
      localPath,
      durableDir,
      fastLocalPath: true,
      autoStart: false,
      leaseTtlMs: 5000,
    });
    try {
      return { restoreSource: db.restoreInfo.source, ...(await readDigest(new SyncAdapter(db, [], 0))), integrity: String(Object.values((db.prepare("PRAGMA integrity_check").get() as AnyRow) ?? {})[0] ?? "") };
    } finally {
      db.close();
    }
  }
  const ds = await openDeltaStreamDatabase({
    localPath,
    durableDir,
    autoStart: false,
    leaseTtlMs: 5000,
  });
  try {
    const adapter = new DeltaAdapter(ds, [], 0);
    return { restoreSource: ds.restoreInfo.source, ...(await readDigest(adapter)), integrity: adapter.integrityCheck() };
  } finally {
    await ds.close();
  }
}

interface Digest {
  sessions: number;
  messages: number;
  meta: number;
  contentBytes: number;
  sha256: string;
}

async function readDigest(a: StoreAdapter): Promise<Digest> {
  return a.readTx((tx) => {
    const sessions = tx.all("SELECT id, key, display_name, updated_at FROM sessions ORDER BY id");
    const messages = tx.all("SELECT id, session_id, role, content, ts FROM messages ORDER BY id");
    const meta = tx.all("SELECT key, value FROM meta ORDER BY key");
    const hash = crypto.createHash("sha256");
    for (const s of sessions) hash.update(JSON.stringify([s.id, s.key, s.display_name, s.updated_at]));
    for (const m of messages) hash.update(JSON.stringify([m.id, m.session_id, m.role, m.content, m.ts]));
    for (const r of meta) hash.update(JSON.stringify([r.key, r.value]));
    let contentBytes = 0;
    for (const m of messages) contentBytes += Buffer.byteLength(String(m.content));
    return {
      sessions: sessions.length,
      messages: messages.length,
      meta: meta.length,
      contentBytes,
      sha256: hash.digest("hex"),
    };
  });
}

const SCHEMA = [
  "CREATE TABLE sessions(id INTEGER PRIMARY KEY, key TEXT UNIQUE NOT NULL, display_name TEXT, updated_at INTEGER NOT NULL)",
  "CREATE TABLE messages(id INTEGER PRIMARY KEY AUTOINCREMENT, session_id INTEGER NOT NULL, role TEXT NOT NULL, content TEXT NOT NULL, ts INTEGER NOT NULL)",
  "CREATE INDEX idx_messages_session ON messages(session_id, ts)",
  "CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT NOT NULL)",
];

async function initSchema(a: StoreAdapter): Promise<void> {
  await a.writeTx((tx) => {
    for (const sql of SCHEMA) tx.exec(sql);
  });
  await a.flush();
}

function createSession(tx: Tx, id: number, now: number): void {
  tx.run("INSERT INTO sessions(id, key, display_name, updated_at) VALUES(?, ?, ?, ?)", id, `agent:main:s${id}`, `Session ${id}`, now);
}

function insertTurn(tx: Tx, sessionId: number, turn: number, now: number): void {
  tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, ?, ?, ?)", sessionId, "user", `question ${sessionId}-${turn}`, now);
  tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, ?, ?, ?)", sessionId, "assistant", `answer ${sessionId}-${turn}`, now + 1);
  tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, ?, ?, ?)", sessionId, "tool", `tool result ${sessionId}-${turn}`, now + 2);
  tx.run("UPDATE sessions SET updated_at = ?, display_name = ? WHERE id = ?", now + 2, `Session ${sessionId} turn ${turn}`, sessionId);
}

function recentSessions(tx: Tx): AnyRow[] {
  return tx.all("SELECT id, key, display_name, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20");
}

function historyFor(tx: Tx, sessionId: number): AnyRow[] {
  return tx.all("SELECT id, role, content, ts FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50", sessionId);
}

interface ScenarioResult {
  name: string;
  ok: boolean;
  durationMs: number;
  error: string | null;
  expected?: Record<string, any>;
  live?: Record<string, any>;
  restored?: Record<string, any>;
  sync: Record<string, any>;
  counters?: Record<string, any>;
  stats?: Record<string, any>;
  checks?: Record<string, boolean>;
}

interface Scenario {
  name: string;
  expectStall?: boolean;
  run(a: StoreAdapter, ctx: { stallMs: number; maxPending: { value: number } }): Promise<{ sessions: number; messages: number; meta: number; extra?: Record<string, any> }>;
}

const scenarios: Scenario[] = [
  {
    name: "session_chat_lifecycle",
    async run(a, ctx) {
      await initSchema(a);
      let now = 1_800_000_000_000;
      for (let s = 1; s <= 40; s++) {
        await a.writeTx((tx) => createSession(tx, s, now++));
      }
      for (let turn = 1; turn <= 3; turn++) {
        for (let s = 1; s <= 40; s++) {
          await a.writeTx((tx) => insertTurn(tx, s, turn, (now += 10)));
          ctx.maxPending.value = Math.max(ctx.maxPending.value, a.status().pendingMs);
        }
        await a.readTx((tx) => {
          const recent = recentSessions(tx);
          if (recent.length !== 20) throw new Error(`recent sessions expected 20, got ${recent.length}`);
          const hist = historyFor(tx, (turn % 40) + 1);
          if (hist.length === 0) throw new Error("history empty");
        });
      }
      for (let s = 1; s <= 8; s++) {
        await a.writeTx((tx) => {
          tx.run("DELETE FROM messages WHERE session_id = ?", s);
          tx.run("DELETE FROM sessions WHERE id = ?", s);
        });
      }
      await a.writeTx((tx) => tx.run("INSERT INTO meta(key, value) VALUES('lifecycle', 'done')"));
      return { sessions: 32, messages: 288, meta: 1 };
    },
  },
  {
    name: "burst_turns",
    async run(a, ctx) {
      await initSchema(a);
      let now = 1_800_100_000_000;
      await a.writeTx((tx) => {
        for (let s = 1; s <= 25; s++) createSession(tx, s, now++);
      });
      for (let i = 0; i < 200; i++) {
        const sessionId = (i % 25) + 1;
        await a.writeTx((tx) => {
          tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'user', ?, ?)", sessionId, `burst q ${i}`, now);
          tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'assistant', ?, ?)", sessionId, `burst a ${i}`, now + 1);
          tx.run("UPDATE sessions SET updated_at = ? WHERE id = ?", now + 1, sessionId);
        });
        now += 5;
        if (i % 10 === 0) {
          await a.readTx((tx) => {
            recentSessions(tx);
            historyFor(tx, sessionId);
          });
        }
        if (i % 5 === 0) ctx.maxPending.value = Math.max(ctx.maxPending.value, a.status().pendingMs);
      }
      return { sessions: 25, messages: 400, meta: 0 };
    },
  },
  {
    name: "large_payload_messages",
    async run(a, ctx) {
      await initSchema(a);
      let now = 1_800_200_000_000;
      const block = "x".repeat(48 * 1024);
      await a.writeTx((tx) => createSession(tx, 1, now++));
      let contentBytes = 0;
      for (let i = 0; i < 24; i++) {
        const content = `large-${i}-${block}`;
        contentBytes += Buffer.byteLength(content);
        await a.writeTx((tx) => {
          tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(1, 'user', ?, ?)", content, (now += 10));
          tx.run("UPDATE sessions SET updated_at = ? WHERE id = 1", now);
        });
        if (i % 6 === 5) {
          const row = await a.readTx((tx) => tx.get("SELECT content FROM messages WHERE session_id = 1 ORDER BY id DESC LIMIT 1"));
          if (!String(row?.content ?? "").startsWith(`large-${i}-`)) throw new Error("large payload read mismatch");
        }
        ctx.maxPending.value = Math.max(ctx.maxPending.value, a.status().pendingMs);
      }
      await a.writeTx((tx) => tx.run("INSERT INTO meta(key, value) VALUES('large_bytes', ?)", String(contentBytes)));
      return { sessions: 1, messages: 24, meta: 1, extra: { contentBytes } };
    },
  },
  {
    name: "long_import_transaction",
    async run(a, ctx) {
      await initSchema(a);
      let now = 1_800_300_000_000;
      await a.writeTx((tx) => {
        for (let s = 1; s <= 150; s++) {
          createSession(tx, s, now++);
          for (let t = 1; t <= 4; t++) {
            tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'user', ?, ?)", s, `import q ${s}-${t}`, now++);
            tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'assistant', ?, ?)", s, `import a ${s}-${t}`, now++);
          }
        }
        tx.run("INSERT INTO meta(key, value) VALUES('import', 'single-tx')");
      });
      ctx.maxPending.value = Math.max(ctx.maxPending.value, a.status().pendingMs);
      for (let s = 1; s <= 30; s++) {
        await a.writeTx((tx) => insertTurn(tx, s, 9, now++));
      }
      return { sessions: 150, messages: 1290, meta: 1 };
    },
  },
  {
    name: "burst_idle_resume",
    async run(a, ctx) {
      await initSchema(a);
      let now = 1_800_400_000_000;
      await a.writeTx((tx) => {
        for (let s = 1; s <= 5; s++) createSession(tx, s, now++);
      });
      for (let i = 0; i < 50; i++) {
        const sessionId = (i % 5) + 1;
        await a.writeTx((tx) => {
          tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'user', ?, ?)", sessionId, `before idle ${i}`, now++);
          tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'assistant', ?, ?)", sessionId, `before idle reply ${i}`, now++);
        });
      }
      await a.flush();
      await sleep(Math.round(ctx.stallMs * 1.3));
      const idleStatus = a.status();
      if (idleStatus.stalled || !idleStatus.healthy || idleStatus.pendingMs !== 0) {
        throw new Error(`idle false stall: ${JSON.stringify(idleStatus)}`);
      }
      for (let i = 0; i < 50; i++) {
        const sessionId = (i % 5) + 1;
        await a.writeTx((tx) => {
          tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'user', ?, ?)", sessionId, `after idle ${i}`, now++);
          tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'assistant', ?, ?)", sessionId, `after idle reply ${i}`, now++);
        });
      }
      return { sessions: 5, messages: 200, meta: 0 };
    },
  },
  {
    name: "read_heavy_dashboard",
    async run(a, ctx) {
      await initSchema(a);
      let now = 1_800_500_000_000;
      await a.writeTx((tx) => {
        for (let s = 1; s <= 50; s++) {
          createSession(tx, s, now++);
          for (let m = 0; m < 8; m++) {
            tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, ?, ?, ?)", s, m % 2 ? "assistant" : "user", `seed ${s}-${m}`, now++);
          }
        }
      });
      await a.flush();
      for (let i = 0; i < 300; i++) {
        await a.readTx((tx) => {
          recentSessions(tx);
          historyFor(tx, (i % 50) + 1);
          tx.get("SELECT COUNT(*) AS n FROM messages");
        });
        if (i % 30 === 0) {
          await a.writeTx((tx) => {
            const sessionId = (i % 50) + 1;
            tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'user', ?, ?)", sessionId, `dashboard ${i}`, now++);
          });
        }
      }
      return { sessions: 50, messages: 410, meta: 0 };
    },
  },
  {
    name: "durable_fault_stall_recovery",
    expectStall: true,
    async run(a, ctx) {
      await initSchema(a);
      let now = 1_800_600_000_000;
      await a.writeTx((tx) => {
        for (let s = 1; s <= 10; s++) {
          createSession(tx, s, now++);
          for (let m = 0; m < 4; m++) {
            tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'user', ?, ?)", s, `base ${s}-${m}`, now++);
          }
        }
        tx.run("INSERT INTO meta(key, value) VALUES('fault', 'base')");
      });
      await a.flush();
      if (!a.status().healthy || a.status().stalled) throw new Error("baseline not healthy");

      const faultTarget = a.faultTarget;
      const backup = `${faultTarget}.fault-bak-${process.pid}`;
      fs.renameSync(faultTarget, backup);
      fs.writeFileSync(faultTarget, "fault-injection");
      let restored = false;
      try {
        for (let i = 0; i < 3; i++) {
          await a.writeTx((tx) => {
            createSession(tx, 1000 + i, now++);
            for (let m = 0; m < 4; m++) {
              tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'user', ?, ?)", 1000 + i, `fault write ${i}-${m}`, now++);
            }
          });
        }
        const deadline = Date.now() + a.stallTimeoutMs + 4000;
        while (!a.errors.length && Date.now() < deadline) {
          ctx.maxPending.value = Math.max(ctx.maxPending.value, a.status().pendingMs);
          await sleep(25);
        }
        if (!a.errors.length) throw new Error("onSyncError was not called for stalled sync");
        const err = a.errors[0];
        if (err.code !== "ERR_SYNC_STALE") throw new Error(`unexpected error code ${err.code}`);
        const stalledStatus = a.status();
        if (!stalledStatus.stalled || stalledStatus.healthy) throw new Error("watchdog did not report stalled");

        let blockedCode: string | null = null;
        try {
          await a.writeTx((tx) => {
            createSession(tx, 2000, now++);
            tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(2000, 'user', 'should be blocked', ?)", now++);
          });
        } catch (e: any) {
          blockedCode = e?.code ?? "unknown";
        }
        if (blockedCode !== "ERR_SYNC_STALE") throw new Error(`blocked write expected ERR_SYNC_STALE, got ${blockedCode}`);

        const during = await readDigest(a);
        if (during.sessions !== 13 || during.messages !== 52) {
          throw new Error(`blocked write changed local data: ${JSON.stringify(during)}`);
        }
      } finally {
        // Remove the injected target; a background publisher thread may recreate
        // the patches directory as soon as the path is writable, which already
        // restores the target. On Windows the concurrent path probe can surface
        // as transient EPERM/EBUSY/EISDIR, so retry until the target is usable.
        for (let attempt = 0; attempt < 100; attempt++) {
          try {
            if (fs.existsSync(faultTarget) && !fs.statSync(faultTarget).isDirectory()) {
              fs.rmSync(faultTarget, { force: true });
            }
            if (!fs.existsSync(faultTarget) && fs.existsSync(backup)) {
              try {
                fs.renameSync(backup, faultTarget);
              } catch (e: any) {
                if (!fs.existsSync(faultTarget)) throw e;
              }
            }
            if (fs.existsSync(backup)) fs.rmSync(backup, { recursive: true, force: true });
            restored = fs.existsSync(faultTarget);
            if (restored) break;
          } catch (e: any) {
            if (attempt === 99) throw e;
            await sleep(10);
          }
        }
        if (!restored) throw new Error("fault target was not restored");
      }
      if (!restored) throw new Error("fault target not restored");

      await a.flush();
      if (a.status().stalled || !a.status().healthy) {
        throw new Error(`watchdog did not recover after durable target restored: ${JSON.stringify(a.status())}`);
      }
      for (let i = 3; i < 5; i++) {
        await a.writeTx((tx) => {
          createSession(tx, 1000 + i, now++);
          for (let m = 0; m < 4; m++) {
            tx.run("INSERT INTO messages(session_id, role, content, ts) VALUES(?, 'user', ?, ?)", 1000 + i, `fault write ${i}-${m}`, now++);
          }
        });
      }
      await a.flush();
      if (a.errors.length < 1) throw new Error("expected at least one sync error event");
      return { sessions: 15, messages: 60, meta: 1, extra: { blockedCode: "ERR_SYNC_STALE", errorCode: a.errors[0].code } };
    },
  },
];

function scenarioDir(root: string, kind: string, name: string): { local: string; durable: string } {
  const dir = path.join(root, `${kind}-${name}-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`);
  return { local: path.join(dir, "local", "hot.db"), durable: path.join(dir, "durable") };
}

function slimStats(st: any): Record<string, any> {
  if (!st) return {};
  const out: Record<string, any> = {};
  if (st.counters) out.counters = st.counters;
  if (st.state) out.state = st.state;
  if (st.revision !== undefined) {
    out.revision = st.revision;
    out.deltaCount = st.deltaCount;
    out.deltaBytes = st.deltaBytes;
    out.lastDeltaSeq = st.lastDeltaSeq;
  }
  if (st.sync) out.sync = st.sync;
  return out;
}

async function runScenario(kind: string, scenario: Scenario, root: string, stallMs: number): Promise<ScenarioResult> {
  const { local, durable } = scenarioDir(root, kind, scenario.name);
  const started = Date.now();
  let adapter: StoreAdapter | null = null;
  const sampler = { timer: null as ReturnType<typeof setInterval> | null };
  const maxPending = { value: 0 };
  let result: ScenarioResult;
  try {
    adapter = await openStore({ kind, localPath: local, durableDir: durable, stallMs });
    sampler.timer = setInterval(() => {
      try {
        maxPending.value = Math.max(maxPending.value, adapter!.status().pendingMs);
      } catch {
        // ignore sampling errors during close
      }
    }, 20);
    (sampler.timer as any).unref?.();
    const expected = await scenario.run(adapter, { stallMs, maxPending });
    await adapter.flush();
    const finalStatus = adapter.status();
    const live = await readDigest(adapter);
    const liveIntegrity = adapter.integrityCheck();
    const counters = adapter.counters();
    const stats = slimStats(adapter.stats());
    const errorEvents = [...adapter.errors];
    await adapter.close();
    adapter = null;
    if (sampler.timer) {
      clearInterval(sampler.timer);
      sampler.timer = null;
    }

    const reopenLocal = path.join(path.dirname(local), "reopen.db");
    const restored = await reopenVerify(kind, durable, reopenLocal);

    const checks: Record<string, boolean> = {
      "expected counts": live.sessions === expected.sessions && live.messages === expected.messages && live.meta === expected.meta,
      "restored digest matches live": restored.sha256 === live.sha256 && restored.sessions === live.sessions && restored.messages === live.messages && restored.meta === live.meta,
      "live integrity ok": liveIntegrity === "ok",
      "restored integrity ok": restored.integrity === "ok",
      "restored from durable": restored.restoreSource === "durable",
      "live status healthy": finalStatus.healthy && !finalStatus.stalled,
    };
    if (expected.extra?.contentBytes !== undefined) {
      checks["content bytes match"] = live.contentBytes === expected.extra.contentBytes;
    }
    if (scenario.expectStall) {
      checks["stall event recorded"] = errorEvents.length >= 1;
      checks["expected stall event code"] = errorEvents[0]?.code === "ERR_SYNC_STALE";
    } else {
      checks["no stall events"] = errorEvents.length === 0 && finalStatus.stalls === 0;
      checks["all checks passed"] = Object.values(checks).every(Boolean);
    }
    const ok = Object.entries(checks).every(([k, v]) => (scenario.expectStall && k === "all checks passed" ? true : v));
    result = {
      name: scenario.name,
      ok,
      durationMs: Date.now() - started,
      error: null,
      expected: { sessions: expected.sessions, messages: expected.messages, meta: expected.meta, ...(expected.extra ?? {}) },
      live: { ...live, integrity: liveIntegrity },
      restored,
      sync: {
        stalls: finalStatus.stalls,
        healthy: finalStatus.healthy,
        stalled: finalStatus.stalled,
        lastError: finalStatus.lastError,
        consecutiveFailures: finalStatus.consecutiveFailures,
        callbackEvents: errorEvents.length,
        callbackCodes: errorEvents.map((e) => e.code),
        maxObservedPendingMs: maxPending.value,
      },
      counters,
      stats,
      checks,
    };
  } catch (e: any) {
    result = {
      name: scenario.name,
      ok: false,
      durationMs: Date.now() - started,
      error: `${e?.code || e?.name || "Error"}: ${e?.message || e}`,
      sync: {
        stalls: adapter ? adapter.status().stalls : null,
        maxObservedPendingMs: maxPending.value,
      },
    };
  } finally {
    if (sampler.timer) clearInterval(sampler.timer);
    if (adapter) {
      try {
        await adapter.close();
      } catch {
        // ignore close failure on error path
      }
    }
    try {
      fs.rmSync(path.dirname(path.dirname(local)), { recursive: true, force: true });
    } catch {
      // best effort
    }
  }
  return result;
}

async function main(): Promise<void> {
  const args = process.argv.slice(2);
  let kinds = ["snapshot-apply-sync", "delta-stream"];
  let root = fs.mkdtempSync(path.join(os.tmpdir(), "nv-incremental-stability-"));
  let outFile: string | null = null;
  let stallMs = 1000;
  let only: string[] | null = null;
  let keep = false;
  for (let i = 0; i < args.length; i++) {
    const a = args[i];
    if (a === "--kind") {
      const v = args[++i];
      kinds = v === "all" ? ["snapshot-apply-sync", "delta-stream"] : [v];
    } else if (a === "--root") root = path.resolve(args[++i]);
    else if (a === "--out") outFile = path.resolve(args[++i]);
    else if (a === "--stall-ms") stallMs = Number(args[++i]);
    else if (a === "--scenarios") only = args[++i].split(",");
    else if (a === "--keep") keep = true;
    else throw new Error(`unknown argument: ${a}`);
  }
  for (const k of kinds) {
    if (k !== "snapshot-apply-sync" && k !== "delta-stream") throw new Error(`unknown kind: ${k}`);
  }
  if (!Number.isFinite(stallMs) || stallMs < 50) throw new Error("--stall-ms must be >= 50");
  fs.mkdirSync(root, { recursive: true });

  const report: any = {
    generatedAt: new Date().toISOString(),
    host: os.hostname(),
    platform: `${os.platform()} ${os.release()}`,
    node: process.version,
    root,
    stallTimeoutMs: stallMs,
    runs: [] as any[],
  };

  for (const kind of kinds) {
    for (const scenario of scenarios) {
      if (only && !only.includes(scenario.name)) continue;
      const res = await runScenario(kind, scenario, root, stallMs);
      report.runs.push({ kind, ...res });
      console.log(`${kind} ${res.name}: ${res.ok ? "PASS" : "FAIL"} (${res.durationMs} ms)${res.error ? ` ${res.error}` : ""}`);
    }
  }

  // The scenario adapter's error array lives inside runScenario; expose the
  // assertions from checks for the fault scenario instead of the global hook.
  const all = report.runs as any[];
  const summary = {
    runs: all.length,
    passed: all.filter((r) => r.ok).length,
    failed: all.filter((r) => !r.ok).length,
    totalStallEvents: all.reduce((n, r) => n + Number(r.sync?.callbackEvents ?? 0), 0),
    allIntegrityOk: all.every((r) => !r.live || r.live.integrity === "ok"),
    allRestoredDigestsMatch: all.every(
      (r) => !r.restored || !r.live || r.restored.sha256 === r.live.sha256,
    ),
  };
  report.summary = summary;
  const text = JSON.stringify(report, null, 2) + "\n";
  if (outFile) {
    fs.mkdirSync(path.dirname(outFile), { recursive: true });
    fs.writeFileSync(outFile, text);
    console.log(`written ${outFile}`);
  } else {
    console.log(text);
  }
  if (!keep) {
    try {
      fs.rmSync(root, { recursive: true, force: true });
    } catch {
      // best effort
    }
  }
  if (summary.failed > 0) process.exit(1);
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
