import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";

import {
  GroupCommitDatabase,
  SnapshotApplySyncDatabase,
  openOpenClawDatabaseSync,
  openOpenClawGroupCommitDatabase,
  openOpenClawSnapshotApplyDatabaseSync,
  type SqliteDriver,
} from "../src/index.ts";

interface Args {
  nfsDir: string;
  localDir: string;
  agents: number;
  sessions: number;
  messagesPerSession: number;
  turns: number;
  turnsConcurrency: number;
  reads: number;
  deletes: number;
  deleteBatch: number;
  windowMs: number;
  maxBatch: number;
  snapshotIntervalMs: number;
  jsonOut: string | null;
  keep: boolean;
  netvfsSo: string | null;
  only: string[];
}

function parseArgs(argv: string[]): Args {
  const args: Args = {
    nfsDir: "",
    localDir: "",
    agents: 4,
    sessions: 800,
    messagesPerSession: 20,
    turns: 120,
    turnsConcurrency: 8,
    reads: 100,
    deletes: 15,
    deleteBatch: 5,
    windowMs: 2,
    maxBatch: 64,
    snapshotIntervalMs: 250,
    jsonOut: null,
    keep: false,
    netvfsSo: null,
    only: [],
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const next = () => argv[++i];
    if (a === "--nfs-dir") args.nfsDir = next();
    else if (a === "--local-dir") args.localDir = next();
    else if (a === "--agents") args.agents = Number(next());
    else if (a === "--sessions") args.sessions = Number(next());
    else if (a === "--messages-per-session") args.messagesPerSession = Number(next());
    else if (a === "--turns") args.turns = Number(next());
    else if (a === "--turns-concurrency") args.turnsConcurrency = Number(next());
    else if (a === "--reads") args.reads = Number(next());
    else if (a === "--deletes") args.deletes = Number(next());
    else if (a === "--delete-batch") args.deleteBatch = Number(next());
    else if (a === "--window-ms") args.windowMs = Number(next());
    else if (a === "--max-batch") args.maxBatch = Number(next());
    else if (a === "--snapshot-interval-ms") args.snapshotIntervalMs = Number(next());
    else if (a === "--json") args.jsonOut = next();
    else if (a === "--netvfs-so") args.netvfsSo = next();
    else if (a === "--only") args.only = next().split(",").map((s) => s.trim()).filter(Boolean);
    else if (a === "--keep") args.keep = true;
    else if (a === "--help" || a === "-h") {
      console.log(
        "usage: node bench/openclaw-e2e.ts --nfs-dir DIR --local-dir DIR [--netvfs-so FILE] [--agents N] [--sessions N] [--messages-per-session N] [--turns N] [--turns-concurrency N] [--reads N] [--deletes N] [--delete-batch N] [--window-ms N] [--max-batch N] [--snapshot-interval-ms N] [--json FILE] [--only name1,name2] [--keep]",
      );
      process.exit(0);
    } else {
      throw new Error(`unknown argument: ${a}`);
    }
  }
  if (!args.nfsDir) args.nfsDir = fs.mkdtempSync(path.join(os.tmpdir(), "oc-e2e-nfs-"));
  if (!args.localDir) args.localDir = fs.mkdtempSync(path.join(os.tmpdir(), "oc-e2e-local-"));
  fs.mkdirSync(args.nfsDir, { recursive: true });
  fs.mkdirSync(args.localDir, { recursive: true });
  return args;
}

// ---------------------------------------------------------------------------
// Snapshot sidecar (child process): online single-file snapshots to NFS.
// ---------------------------------------------------------------------------
interface SnapshotSpec {
  dbPaths: string[];
  outDir: string;
  intervalMs: number;
}

function fsyncPath(p: string): void {
  let fd: number;
  try {
    fd = fs.openSync(p, "r+");
  } catch {
    fd = fs.openSync(p, "r");
  }
  try {
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
}

function fsyncDir(dir: string): void {
  try {
    const fd = fs.openSync(dir, "r");
    try {
      fs.fsyncSync(fd);
    } finally {
      fs.closeSync(fd);
    }
  } catch {
    // Directory fsync is unsupported on some platforms; target is Linux.
  }
}

async function runSnapshotWorker(spec: SnapshotSpec): Promise<void> {
  fs.mkdirSync(spec.outDir, { recursive: true });
  const dbs = spec.dbPaths.map((p) => {
    const db = new DatabaseSync(p, { readOnly: true });
    db.exec("PRAGMA busy_timeout = 5000;");
    return { path: p, name: path.basename(p, ".db"), db };
  });
  let seq = 0;
  let cycles = 0;
  let stopped = false;
  const latencies: number[] = [];
  const errors: string[] = [];
  const snapshotOnce = (): void => {
    const started = performance.now();
    try {
      for (const item of dbs) {
        const tmp = path.join(spec.outDir, `.tmp-${item.name}-${seq}.db`);
        const final = path.join(spec.outDir, `${item.name}-${String(seq).padStart(6, "0")}.db`);
        fs.rmSync(tmp, { force: true });
        item.db.prepare("VACUUM INTO ?").run(tmp);
        fsyncPath(tmp);
        fs.renameSync(tmp, final);
      }
      fsyncDir(spec.outDir);
      cycles++;
      latencies.push(performance.now() - started);
    } catch (error) {
      errors.push(String(error));
    }
    seq++;
  };
  let timer: ReturnType<typeof setInterval> | null = null;
  if (spec.intervalMs > 0) {
    snapshotOnce();
    timer = setInterval(() => {
      if (!stopped) snapshotOnce();
    }, spec.intervalMs);
  }
  let finished = false;
  const finish = (): void => {
    if (finished) return;
    finished = true;
    stopped = true;
    if (timer) clearInterval(timer);
    snapshotOnce();
    for (const item of dbs) item.db.close();
    const sorted = [...latencies].sort((a, b) => a - b);
    const output = {
      cycles,
      snapshots: cycles * dbs.length,
      meanMs: latencies.length ? latencies.reduce((a, b) => a + b, 0) / latencies.length : 0,
      maxMs: sorted.length ? sorted[sorted.length - 1] : 0,
      errors,
    };
    process.stdout.write(JSON.stringify(output) + "\n");
    process.exit(0);
  };
  process.on("message", (message) => {
    if (message === "snapshot") snapshotOnce();
    else if (message === "stop") finish();
  });
  process.on("SIGTERM", finish);
  process.stdout.write("READY\n");
  // Keep the child alive until SIGTERM.
  setInterval(() => undefined, 1000);
}

if (process.argv[2] === "--snapshot-worker") {
  await runSnapshotWorker(JSON.parse(process.argv[3]) as SnapshotSpec);
  await new Promise<void>(() => undefined);
}

// ---------------------------------------------------------------------------
// Workload schema (OpenClaw-like: shared state DB + one DB per agent).
// ---------------------------------------------------------------------------
const STATE_SCHEMA = `
CREATE TABLE IF NOT EXISTS meta(key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sessions(
  id TEXT PRIMARY KEY,
  agent_id TEXT NOT NULL,
  title TEXT NOT NULL,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL,
  message_count INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_sessions_updated ON sessions(updated_at DESC);
CREATE TABLE IF NOT EXISTS messages(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL REFERENCES sessions(id) ON DELETE CASCADE,
  role TEXT NOT NULL,
  content TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_messages_session ON messages(session_id, id);
`;

const AGENT_SCHEMA = `
CREATE TABLE IF NOT EXISTS memory(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  content TEXT NOT NULL,
  created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_memory_session ON memory(session_id);
CREATE TABLE IF NOT EXISTS agent_state(key TEXT PRIMARY KEY, value TEXT NOT NULL);
`;

type AnyDb = SqliteDriver | GroupCommitDatabase | SnapshotApplySyncDatabase;
type RawDb = SqliteDriver | SnapshotApplySyncDatabase;

function rawDriver(db: AnyDb): RawDb {
  return db instanceof GroupCommitDatabase ? db.driver : db;
}

function openDb(
  dbPath: string,
  kind: "local" | "shared_network",
  scenario: Scenario,
  args: Args,
  durableDir?: string,
): AnyDb {
  if (scenario.netvfs && !args.netvfsSo) {
    throw new Error(`${scenario.name}: --netvfs-so is required`);
  }
  if (scenario.mode === "snapshot-sync") {
    if (!durableDir) throw new Error(`${scenario.name}: snapshot-sync requires a durableDir`);
    const localRoot = path.dirname(dbPath);
    return openOpenClawSnapshotApplyDatabaseSync(dbPath, durableDir, {
      storageKind: kind,
      fastLocalPath: true,
      busyTimeoutMs: 30000,
      cacheSizeKiB: 32768,
      tickIntervalMs: scenario.tickIntervalMs ?? 20,
      policy: {
        delta_flush_interval_ms: scenario.deltaFlushMs ?? 50,
        max_delta_pages: 256,
        max_delta_bytes: 4 * 1024 * 1024,
        local_storage_limit_bytes: 192 * 1024 * 1024,
      },
      runtimeOps: {
        dbPath: path.join(localRoot, `runtime-ops-${path.basename(dbPath, ".db")}.db`),
      },
    });
  }
  const base = {
    storageKind: kind,
    networkJournalMode: scenario.journalMode === "PERSIST" ? ("PERSIST" as const) : ("DELETE" as const),
    synchronous: scenario.synchronous,
    busyTimeoutMs: 30000,
    lockingMode: scenario.lockingMode,
    ...(scenario.netvfs
      ? {
          netvfs: {
            soPath: args.netvfsSo!,
            group: 0 as const,
            journalCache: scenario.netvfs.journalCache ?? 0,
            syncUs: 0,
            metaUs: 0,
            writeUs: 0,
            lockUs: 0,
            windowUs: 500,
            serialize: 0 as const,
          },
        }
      : {}),
  };
  if (scenario.mode === "group") {
    return openOpenClawGroupCommitDatabase(dbPath, {
      ...base,
      windowMs: scenario.windowMs ?? args.windowMs,
      maxBatch: args.maxBatch,
    });
  }
  return openOpenClawDatabaseSync(dbPath, base);
}

interface Scenario {
  name: string;
  label: string;
  store: "nfs" | "local";
  journalMode: "DELETE" | "PERSIST" | "WAL";
  synchronous: "FULL" | "NORMAL";
  mode: "sync" | "group" | "snapshot-sync";
  snapshot: boolean;
  lockingMode?: "NORMAL" | "EXCLUSIVE";
  netvfs?: { journalCache?: 0 | 1 };
  /** Override group-commit collection window for this scenario (local storage uses 0 ms). */
  windowMs?: number;
  deltaFlushMs?: number;
  tickIntervalMs?: number;
}

const SCENARIOS: Scenario[] = [
  {
    name: "stock_nfs_delete_full",
    label: "Stock OpenClaw on NFS: network policy DELETE + FULL, sync DatabaseSync",
    store: "nfs",
    journalMode: "DELETE",
    synchronous: "FULL",
    mode: "sync",
    snapshot: false,
  },
  {
    name: "ported_nfs_persist_full",
    label: "Ported policy on NFS: PERSIST + FULL, sync DatabaseSync",
    store: "nfs",
    journalMode: "PERSIST",
    synchronous: "FULL",
    mode: "sync",
    snapshot: false,
  },
  {
    name: "ported_nfs_persist_full_optimized",
    label: "Ported on NFS: PERSIST + FULL + EXCLUSIVE + netvfs journal_cache (sync)",
    store: "nfs",
    journalMode: "PERSIST",
    synchronous: "FULL",
    mode: "sync",
    snapshot: false,
    lockingMode: "EXCLUSIVE",
    netvfs: { journalCache: 1 },
  },
  {
    name: "ported_nfs_persist_group_commit",
    label: "Ported on NFS: PERSIST + FULL + TS driver group commit",
    store: "nfs",
    journalMode: "PERSIST",
    synchronous: "FULL",
    mode: "group",
    snapshot: false,
  },
  {
    name: "ported_nfs_persist_group_commit_exclusive",
    label: "Ported on NFS: PERSIST + FULL + TS driver group commit + locking_mode=EXCLUSIVE",
    store: "nfs",
    journalMode: "PERSIST",
    synchronous: "FULL",
    mode: "group",
    snapshot: false,
    lockingMode: "EXCLUSIVE",
  },
  {
    name: "ported_nfs_persist_group_commit_full",
    label: "Ported direct-NFS full stack: PERSIST + FULL + group commit + EXCLUSIVE + netvfs journal_cache",
    store: "nfs",
    journalMode: "PERSIST",
    synchronous: "FULL",
    mode: "group",
    snapshot: false,
    lockingMode: "EXCLUSIVE",
    netvfs: { journalCache: 1 },
  },
  {
    name: "ported_local_hot_snapshot",
    label: "Ported shape A: local hot WAL+NORMAL + 250 ms snapshot sidecar to NFS",
    store: "local",
    journalMode: "WAL",
    synchronous: "NORMAL",
    mode: "sync",
    snapshot: true,
  },
  {
    name: "ported_local_hot_snapshot_group_full",
    label: "Ported 1+1+1 all-layer: local hot WAL+NORMAL + TS driver group commit (windowMs=0) + netvfs extension + 250 ms snapshot sidecar to NFS",
    store: "local",
    journalMode: "WAL",
    synchronous: "NORMAL",
    mode: "group",
    snapshot: true,
    netvfs: { journalCache: 1 },
    windowMs: 0,
  },
  {
    name: "ported_local_rwo_wal",
    label: "Reference RWO/local WAL+NORMAL without snapshot",
    store: "local",
    journalMode: "WAL",
    synchronous: "NORMAL",
    mode: "sync",
    snapshot: false,
  },
  {
    name: "ported_snapshot_apply_sync",
    label: "Ported SnapshotApply (sync DatabaseSync): local hot WAL+NORMAL + incremental page deltas applied to NFS snapshot.db",
    store: "local",
    journalMode: "WAL",
    synchronous: "NORMAL",
    mode: "snapshot-sync",
    snapshot: false,
  },
];

function percentile(values: number[], p: number): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1))];
}

function round(v: number, digits = 3): number {
  const f = 10 ** digits;
  return Math.round(v * f) / f;
}

function summarizeLatency(values: number[]): Record<string, number> {
  const sorted = [...values].sort((a, b) => a - b);
  const mean = values.length ? values.reduce((a, b) => a + b, 0) / values.length : 0;
  return {
    count: values.length,
    meanMs: round(mean),
    p50Ms: round(percentile(sorted, 50)),
    p95Ms: round(percentile(sorted, 95)),
    p99Ms: round(percentile(sorted, 99)),
    maxMs: round(sorted.length ? sorted[sorted.length - 1] : 0),
  };
}

type Seedable = { prepare(sql: string): any; exec(sql: string): void };

function seedDatabases(state: Seedable, agents: Seedable[], args: Args): void {
  const now = 1_700_000_000_000;
  state.exec(STATE_SCHEMA);
  for (const agent of agents) agent.exec(AGENT_SCHEMA);

  state.exec("BEGIN IMMEDIATE");
  try {
    const insSession = state.prepare(
      "INSERT INTO sessions(id, agent_id, title, created_at, updated_at, message_count) VALUES(?, ?, ?, ?, ?, ?)",
    );
    const insMessage = state.prepare(
      "INSERT INTO messages(session_id, role, content, created_at) VALUES(?, ?, ?, ?)",
    );
    state.prepare("INSERT OR REPLACE INTO meta(key, value) VALUES('schema_version', '1')").run();
    for (let s = 0; s < args.sessions; s++) {
      const sessionId = `s-${String(s).padStart(6, "0")}`;
      const agentId = Math.floor(s % args.agents);
      insSession.run(sessionId, `agent-${agentId}`, `session ${s}`, now + s, now + s, args.messagesPerSession);
      for (let m = 0; m < args.messagesPerSession; m++) {
        insMessage.run(
          sessionId,
          m % 2 === 0 ? "user" : "assistant",
          `seed message ${m} for session ${s} ` + "x".repeat(32),
          now + s * 100 + m,
        );
      }
    }
    state.exec("COMMIT");
  } catch (error) {
    try {
      state.exec("ROLLBACK");
    } catch {
      // ignore
    }
    throw error;
  }

  agents.forEach((agent, ai) => {
    agent.exec("BEGIN IMMEDIATE");
    try {
      const insMem = agent.prepare(
        "INSERT INTO memory(session_id, kind, content, created_at) VALUES(?, ?, ?, ?)",
      );
      for (let m = 0; m < 1000; m++) {
        insMem.run(`s-${String(m % args.sessions).padStart(6, "0")}`, "seed", `memory ${ai}/${m}`, now + m);
      }
      agent.prepare("INSERT OR REPLACE INTO agent_state(key, value) VALUES('boot', 'ok')").run();
      agent.exec("COMMIT");
    } catch (error) {
      try {
        agent.exec("ROLLBACK");
      } catch {
        // ignore
      }
      throw error;
    }
  });
}

function durableBaseFor(scenario: Scenario, args: Args): string | null {
  if (scenario.mode !== "snapshot-sync") return null;
  return path.join(args.nfsDir, `oc-e2e-${scenario.name}-${process.pid}-durable`);
}

function openAll(
  dbDir: string,
  kind: "local" | "shared_network",
  scenario: Scenario,
  args: Args,
  durableBase: string | null,
): { state: AnyDb; agents: AnyDb[]; statePath: string; agentPaths: string[]; durableBase: string | null } {
  fs.mkdirSync(dbDir, { recursive: true });
  const statePath = path.join(dbDir, "state.db");
  const agentPaths = Array.from({ length: args.agents }, (_, i) => path.join(dbDir, `agent-${i}.db`));
  const durableFor = (p: string) => (durableBase ? path.join(durableBase, path.basename(p, ".db")) : undefined);
  return {
    state: openDb(statePath, kind, scenario, args, durableFor(statePath)),
    agents: agentPaths.map((p) => openDb(p, kind, scenario, args, durableFor(p))),
    statePath,
    agentPaths,
    durableBase,
  };
}

function seedAll(rawState: Seedable, rawAgents: Seedable[], args: Args): void {
  seedDatabases(rawState, rawAgents, args);
}

async function runScenario(scenario: Scenario, args: Args, sqliteVersion: string): Promise<Record<string, unknown>> {
  const storeRoot = scenario.store === "nfs" ? args.nfsDir : args.localDir;
  const scenarioRoot = path.join(storeRoot, `oc-e2e-${scenario.name}-${process.pid}`);
  const dbDir = path.join(scenarioRoot, "data");
  const snapDir = path.join(scenario.store === "nfs" ? args.nfsDir : args.nfsDir, `snapshots-${scenario.name}-${process.pid}`);
  const durableBase = durableBaseFor(scenario, args);
  fs.rmSync(scenarioRoot, { force: true, recursive: true });
  fs.rmSync(snapDir, { force: true, recursive: true });
  if (durableBase) fs.rmSync(durableBase, { force: true, recursive: true });

  // Seed via the same driver but before timings; seeding is one transaction per DB.
  const kind = scenario.store === "nfs" ? "shared_network" : "local";
  const seedHandle = openAll(dbDir, kind, scenario, args, durableBase);
  const seedStart = performance.now();
  seedAll(rawDriver(seedHandle.state), seedHandle.agents.map(rawDriver), args);
  const seedMs = performance.now() - seedStart;
  await closeAll(seedHandle.state, seedHandle.agents);
  if (scenario.mode === "snapshot-sync") {
    // Cold start must restore from the durable snapshot, so drop the seeded local hot DBs.
    fs.rmSync(dbDir, { force: true, recursive: true });
  }

  const result: Record<string, unknown> = {
    name: scenario.name,
    label: scenario.label,
    storage: scenario.store === "nfs" ? "nfs" : "local",
    journalMode: scenario.journalMode,
    synchronous: scenario.synchronous,
    mode: scenario.mode,
    seedMs: round(seedMs),
  };

  // ---- Startup: open DBs + policy pragmas + quick_check + counts ----
  const startupStart = performance.now();
  const handle = openAll(dbDir, kind, scenario, args, durableBase);
  const rawState = rawDriver(handle.state);
  const rawAgents = handle.agents.map(rawDriver);
  if (scenario.mode === "snapshot-sync") {
    const stateFacade = handle.state as SnapshotApplySyncDatabase;
    result.snapshotApplyRestore = {
      source: stateFacade.restoreInfo.source,
      bytes: stateFacade.restoreInfo.bytes,
      patches: stateFacade.restoreInfo.patches,
      recoveredPatches: stateFacade.restoreInfo.recovered_patches,
      elapsedMs: round(stateFacade.restoreInfo.elapsed_ms),
      agentSources: (handle.agents as SnapshotApplySyncDatabase[]).map((a) => a.restoreInfo.source),
    };
  }
  let sessions = 0;
  let messages = 0;
  for (const db of [rawState, ...rawAgents]) {
    const check = Object.values(db.prepare("PRAGMA quick_check").get() as Record<string, unknown>)[0];
    if (String(check) !== "ok") throw new Error(`${scenario.name}: quick_check failed: ${String(check)}`);
  }
  sessions = Number((rawState.prepare("SELECT COUNT(*) AS n FROM sessions").get() as any).n);
  messages = Number((rawState.prepare("SELECT COUNT(*) AS n FROM messages").get() as any).n);
  result.startup = {
    openAndQuickCheckMs: round(performance.now() - startupStart),
    databases: 1 + handle.agents.length,
    sessions,
    messages,
  };
  result.journalModeActual = String(rawState.prepare("PRAGMA journal_mode").get().journal_mode);
  result.synchronousActual = Number(rawState.prepare("PRAGMA synchronous").get().synchronous);
  result.lockingModeActual = String(rawState.prepare("PRAGMA locking_mode").get().locking_mode);

  // ---- History read: list recent sessions + load one session's last 50 messages ----
  const readLatencies: number[] = [];
  for (let r = 0; r < args.reads; r++) {
    const t0 = performance.now();
    const recent = rawState
      .prepare("SELECT id, title, updated_at, message_count FROM sessions ORDER BY updated_at DESC LIMIT 20")
      .all();
    const picked = recent[r % recent.length] as { id: string };
    const history = rawState
      .prepare("SELECT id, role, content, created_at FROM messages WHERE session_id = ? ORDER BY id DESC LIMIT 50")
      .all(picked.id);
    if (history.length === 0) throw new Error("history read returned no rows");
    readLatencies.push(performance.now() - t0);
  }
  result.historyRead = summarizeLatency(readLatencies);

  // ---- Snapshot sidecar for shape A ----
  let snapshotChild: ReturnType<typeof spawn> | null = null;
  let snapshotDone: Promise<any> | null = null;
  if (scenario.snapshot) {
    const spec: SnapshotSpec = {
      dbPaths: [handle.statePath, ...handle.agentPaths],
      outDir: snapDir,
      intervalMs: args.snapshotIntervalMs,
    };
    snapshotChild = spawn(process.execPath, [fileURLToPath(import.meta.url), "--snapshot-worker", JSON.stringify(spec)], {
      stdio: ["ignore", "pipe", "inherit", "ipc"],
    });
    let out = "";
    let markReady: (() => void) | null = null;
    const ready = new Promise<void>((resolve) => {
      markReady = resolve;
    });
    snapshotChild.stdout!.on("data", (chunk) => {
      out += String(chunk);
      if (out.includes("READY\n")) markReady?.();
    });
    snapshotDone = new Promise((resolve) => {
      snapshotChild!.on("exit", () => {
        const last = out.trim().split("\n").filter((line) => line && line !== "READY").pop();
        try {
          resolve(JSON.parse(last || "{}"));
        } catch {
          resolve({ error: out });
        }
      });
    });
    await Promise.race([
      ready,
      new Promise<void>((_, reject) => setTimeout(() => reject(new Error("snapshot sidecar did not become ready")), 15000)),
    ]);
  }

  // ---- Turn writes: each turn = 4 state statements + 2 agent statements ----
  const turnLatencies: number[] = [];
  const writeStart = performance.now();
  const syncStateStatements = {
    insUser: rawState.prepare("INSERT INTO messages(session_id, role, content, created_at) VALUES(?, 'user', ?, ?)"),
    insAssistant: rawState.prepare("INSERT INTO messages(session_id, role, content, created_at) VALUES(?, 'assistant', ?, ?)"),
    updSession: rawState.prepare("UPDATE sessions SET updated_at = ?, message_count = message_count + 2 WHERE id = ?"),
    updMeta: rawState.prepare(
      "INSERT INTO meta(key, value) VALUES('last_turn', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    ),
  };
  const syncAgentStatements = rawAgents.map((agent) => ({
    insMemory: agent.prepare("INSERT INTO memory(session_id, kind, content, created_at) VALUES(?, 'turn', ?, ?)"),
    updState: agent.prepare(
      "INSERT INTO agent_state(key, value) VALUES('last_turn', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    ),
  }));
  const runSyncTurn = (turn: number): number => {
    const t0 = performance.now();
    const sessionId = `s-${String(turn % Math.min(args.sessions, 200)).padStart(6, "0")}`;
    const agentIndex = turn % rawAgents.length;
    const now = 1_700_000_000_000 + turn;
    syncStateStatements.insUser.run(sessionId, `turn ${turn} user ` + "y".repeat(24), now);
    syncStateStatements.insAssistant.run(sessionId, `turn ${turn} assistant ` + "z".repeat(24), now + 1);
    syncStateStatements.updSession.run(now + 1, sessionId);
    syncStateStatements.updMeta.run(String(turn));
    const agent = syncAgentStatements[agentIndex];
    agent.insMemory.run(sessionId, `memory turn ${turn}`, now);
    agent.updState.run(String(turn));
    return performance.now() - t0;
  };

  if (scenario.mode === "group") {
    const stateDb = handle.state as GroupCommitDatabase;
    const agentDbs = handle.agents as GroupCommitDatabase[];
    const workers = Math.max(1, args.turnsConcurrency);
    let nextTurn = 0;
    const worker = async () => {
      for (;;) {
        const turn = nextTurn++;
        if (turn >= args.turns) return;
        const t0 = performance.now();
        const sessionId = `s-${String(turn % Math.min(args.sessions, 200)).padStart(6, "0")}`;
        const agentDb = agentDbs[turn % agentDbs.length];
        const now = 1_700_000_000_000 + turn;
        await stateDb.write((tx) => {
          tx.run(
            "INSERT INTO messages(session_id, role, content, created_at) VALUES(?, 'user', ?, ?)",
            sessionId,
            `turn ${turn} user ` + "y".repeat(24),
            now,
          );
          tx.run(
            "INSERT INTO messages(session_id, role, content, created_at) VALUES(?, 'assistant', ?, ?)",
            sessionId,
            `turn ${turn} assistant ` + "z".repeat(24),
            now + 1,
          );
          tx.run("UPDATE sessions SET updated_at = ?, message_count = message_count + 2 WHERE id = ?", now + 1, sessionId);
          tx.run(
            "INSERT INTO meta(key, value) VALUES('last_turn', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            String(turn),
          );
        });
        await agentDb.write((tx) => {
          tx.run(
            "INSERT INTO memory(session_id, kind, content, created_at) VALUES(?, 'turn', ?, ?)",
            sessionId,
            `memory turn ${turn}`,
            now,
          );
          tx.run(
            "INSERT INTO agent_state(key, value) VALUES('last_turn', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            String(turn),
          );
        });
        turnLatencies.push(performance.now() - t0);
      }
    };
    await Promise.all(Array.from({ length: workers }, () => worker()));
    await Promise.all([stateDb.flush(), ...agentDbs.map((d) => d.flush())]);
  } else {
    const snapshotFacades =
      scenario.mode === "snapshot-sync"
        ? ([handle.state, ...handle.agents] as SnapshotApplySyncDatabase[])
        : [];
    for (let turn = 0; turn < args.turns; turn++) {
      turnLatencies.push(runSyncTurn(turn));
      if (scenario.mode === "snapshot-sync" && turn % 8 === 7) {
        // Yield so the background patch-apply timer can run between turns.
        await new Promise((resolve) => setTimeout(resolve, 0));
        if (turn % 32 === 31) for (const f of snapshotFacades) f.flush();
      } else if (scenario.snapshot && turn % 8 === 7) {
        // Yield so the snapshot sidecar can run (real deployment uses a separate container).
        await new Promise((resolve) => setTimeout(resolve, 0));
      }
    }
    if (scenario.mode === "snapshot-sync") for (const f of snapshotFacades) f.flush();
  }
  const writesWallMs = performance.now() - writeStart;
  result.turnWrite = {
    wallMs: round(writesWallMs),
    turns: args.turns,
    statementsPerTurn: 6,
    turnsPerSec: round(args.turns / (writesWallMs / 1000), 1),
    statementsPerSec: round((args.turns * 6) / (writesWallMs / 1000), 1),
    latency: summarizeLatency(turnLatencies),
    groupStats:
      scenario.mode === "group"
        ? {
            state: (handle.state as GroupCommitDatabase).stats(),
            agents: (handle.agents as GroupCommitDatabase[]).map((d) => d.stats()),
          }
        : undefined,
  };

  // Stop snapshot sidecar and collect stats.
  if (snapshotChild) {
    if (snapshotChild.connected) snapshotChild.send("stop");
    else snapshotChild.kill("SIGTERM");
    result.snapshot = await snapshotDone;
  }

  // ---- Delete historical sessions (transactional) ----
  const deleteLatencies: number[] = [];
  let removedSessions = 0;
  let removedMessages = 0;
  if (scenario.mode === "group") {
    const stateDb = handle.state as GroupCommitDatabase;
    for (let d = 0; d < args.deletes; d++) {
      const t0 = performance.now();
      await stateDb.write((tx) => {
        const ids = (tx
          .all("SELECT id FROM sessions ORDER BY updated_at ASC, id ASC LIMIT ?", args.deleteBatch) as Array<{ id: string }>)
          .map((r) => r.id);
        if (ids.length === 0) return;
        const placeholders = ids.map(() => "?").join(",");
        const msgInfo = tx.run(`DELETE FROM messages WHERE session_id IN (${placeholders})`, ...ids);
        const sesInfo = tx.run(`DELETE FROM sessions WHERE id IN (${placeholders})`, ...ids);
        removedMessages += Number(msgInfo.changes);
        removedSessions += Number(sesInfo.changes);
      });
      deleteLatencies.push(performance.now() - t0);
    }
  } else {
    for (let d = 0; d < args.deletes; d++) {
      const t0 = performance.now();
      rawState.exec("BEGIN IMMEDIATE");
      try {
        const ids = (rawState
          .prepare("SELECT id FROM sessions ORDER BY updated_at ASC, id ASC LIMIT ?")
          .all(args.deleteBatch) as Array<{ id: string }>).map((r) => r.id);
        if (ids.length > 0) {
          const placeholders = ids.map(() => "?").join(",");
          const msgInfo = rawState.prepare(`DELETE FROM messages WHERE session_id IN (${placeholders})`).run(...ids);
          const sesInfo = rawState.prepare(`DELETE FROM sessions WHERE id IN (${placeholders})`).run(...ids);
          removedMessages += Number(msgInfo.changes);
          removedSessions += Number(sesInfo.changes);
        }
        rawState.exec("COMMIT");
      } catch (error) {
        try {
          rawState.exec("ROLLBACK");
        } catch {
          // ignore
        }
        throw error;
      }
      deleteLatencies.push(performance.now() - t0);
    }
  }
  result.deleteHistory = {
    ...summarizeLatency(deleteLatencies),
    operations: args.deletes,
    batchSize: args.deleteBatch,
    removedSessions,
    removedMessages,
    sessionsPerSec: round(removedSessions / (deleteLatencies.reduce((a, b) => a + b, 0) / 1000 || 1), 1),
  };

  // ---- Final integrity + counts ----
  for (const db of [rawState, ...rawAgents]) {
    const check = Object.values(db.prepare("PRAGMA integrity_check").get() as Record<string, unknown>)[0];
    if (String(check) !== "ok") throw new Error(`${scenario.name}: integrity_check failed: ${String(check)}`);
  }
  const finalSessions = Number((rawState.prepare("SELECT COUNT(*) AS n FROM sessions").get() as any).n);
  const finalMessages = Number((rawState.prepare("SELECT COUNT(*) AS n FROM messages").get() as any).n);
  const uncommitted = rawState.prepare("SELECT COUNT(*) AS n FROM sessions WHERE message_count != (SELECT COUNT(*) FROM messages WHERE messages.session_id = sessions.id)").get() as any;
  result.final = {
    integrity: "ok",
    sessions: finalSessions,
    messages: finalMessages,
    sessionsCountMismatch: Number(uncommitted.n),
    expectedSessions: sessions - removedSessions,
    expectedMessages: messages + args.turns * 2 - removedMessages,
  };
  if (
    finalSessions !== sessions - removedSessions ||
    finalMessages !== messages + args.turns * 2 - removedMessages
  ) {
    throw new Error(`${scenario.name}: count mismatch at end`);
  }
  if (rawState.netvfs) result.netvfs = rawState.netvfsStats();
  if (scenario.mode === "snapshot-sync") {
    const stateFacade = handle.state as SnapshotApplySyncDatabase;
    const agentFacades = handle.agents as SnapshotApplySyncDatabase[];
    result.snapshotApply = {
      state: {
        stats: stateFacade.stats(),
        runtimeOps: stateFacade.runtimeOpsSummary(),
      },
      agents: agentFacades.map((a) => ({
        stats: a.stats(),
        runtimeOps: a.runtimeOpsSummary(),
      })),
    };
  }
  await closeAll(handle.state, handle.agents);
  if (scenario.snapshot) {
    result.snapshotVerify = verifyLatestSnapshot(snapDir);
  }
  if (scenario.mode === "snapshot-sync" && durableBase) {
    const verify = verifySnapshotApplyDurable(durableBase, args.agents, {
      sessions: finalSessions,
      messages: finalMessages,
    });
    result.snapshotApplyVerify = verify;
    if (verify.integrity !== "ok") throw new Error(`${scenario.name}: durable snapshot integrity failed`);
    if (verify.sessions !== finalSessions || verify.messages !== finalMessages) {
      throw new Error(
        `${scenario.name}: durable snapshot count mismatch (${verify.sessions}/${verify.messages} vs ${finalSessions}/${finalMessages})`,
      );
    }
  }
  if (!args.keep) {
    fs.rmSync(scenarioRoot, { recursive: true, force: true });
    fs.rmSync(snapDir, { recursive: true, force: true });
    if (durableBase) fs.rmSync(durableBase, { recursive: true, force: true });
  }
  void sqliteVersion;
  return result;
}

function verifySnapshotApplyDurable(
  durableBase: string,
  agentCount: number,
  expected: { sessions: number; messages: number },
): Record<string, unknown> & { integrity: string; sessions: number; messages: number } {
  const checkDb = (dir: string) => {
    const snapshot = path.join(dir, "snapshot.db");
    const db = new DatabaseSync(snapshot, { readOnly: true });
    try {
      const integrity = String(
        Object.values(db.prepare("PRAGMA integrity_check").get() as Record<string, unknown>)[0],
      );
      const state = JSON.parse(fs.readFileSync(path.join(dir, "state.json"), "utf8"));
      const tables = (db.prepare("SELECT name FROM sqlite_master WHERE type='table'").all() as any[])
        .map((r) => String(r.name))
        .filter((t) => !t.startsWith("sqlite_"));
      const counts: Record<string, number> = {};
      for (const t of tables) {
        counts[t] = Number((db.prepare(`SELECT COUNT(*) AS n FROM "${t}"`).get() as any).n);
      }
      return { integrity, seq: Number(state.seq), snapshotBytes: fs.statSync(snapshot).size, counts };
    } finally {
      db.close();
    }
  };
  const stateRes = checkDb(path.join(durableBase, "state"));
  const agents = Array.from({ length: agentCount }, (_, i) => checkDb(path.join(durableBase, `agent-${i}`)));
  const all = [stateRes, ...agents];
  return {
    integrity: all.every((r) => r.integrity === "ok") ? "ok" : "failed",
    sessions: stateRes.counts.sessions ?? 0,
    messages: stateRes.counts.messages ?? 0,
    expected,
    agentMemory: agents.reduce((sum, a) => sum + (a.counts.memory ?? 0), 0),
    seq: { state: stateRes.seq, agents: agents.map((a) => a.seq) },
    snapshotBytes: {
      state: stateRes.snapshotBytes,
      agents: agents.reduce((sum, a) => sum + a.snapshotBytes, 0),
    },
  };
}

function verifyLatestSnapshot(snapDir: string): Record<string, unknown> | null {
  if (!fs.existsSync(snapDir)) return null;
  const files = fs.readdirSync(snapDir).filter((f) => f.endsWith(".db") && !f.startsWith(".tmp-"));
  if (files.length === 0) return null;
  const stateFiles = files.filter((f) => f.startsWith("state-") && !f.startsWith("agent-"));
  const stateFilesNewest = [...stateFiles].sort();
  const latest = path.join(snapDir, stateFilesNewest[stateFilesNewest.length - 1]);
  const db = new DatabaseSync(latest, { readOnly: true });
  try {
    const check = Object.values(db.prepare("PRAGMA integrity_check").get() as Record<string, unknown>)[0];
    const rows = Number((db.prepare("SELECT COUNT(*) AS n FROM sessions").get() as any).n);
    return { files: files.length, latestState: path.basename(latest), integrity: String(check), sessions: rows };
  } finally {
    db.close();
  }
}

async function closeAll(state: AnyDb, agents: AnyDb[]): Promise<void> {
  for (const db of [state, ...agents]) {
    if (db instanceof GroupCommitDatabase) await db.close();
    else db.close();
  }
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const probe = new DatabaseSync(":memory:");
  const sqliteVersion = String((probe.prepare("SELECT sqlite_version() AS v").get() as any).v);
  probe.close();
  const env = {
    tool: "drivers/ts-sqlite/bench/openclaw-e2e.ts",
    node: process.version,
    platform: `${process.platform}-${process.arch}`,
    sqlite: sqliteVersion,
    params: {
      agents: args.agents,
      sessions: args.sessions,
      messagesPerSession: args.messagesPerSession,
      turns: args.turns,
      turnsConcurrency: args.turnsConcurrency,
      reads: args.reads,
      deletes: args.deletes,
      deleteBatch: args.deleteBatch,
      windowMs: args.windowMs,
      maxBatch: args.maxBatch,
      snapshotIntervalMs: args.snapshotIntervalMs,
    },
    note:
      "OpenClaw-like workload emulation (shared state DB + per-agent DBs; sync DatabaseSync turns vs TS group-commit adapter). The OpenClaw binary itself was not run.",
    scenarios: [] as unknown[],
  };
  const scenarios = SCENARIOS.filter(
    (s) =>
      (!s.netvfs || args.netvfsSo) &&
      (args.only.length === 0 || args.only.some((needle) => s.name.includes(needle))),
  );
  for (const scenario of scenarios) {
    const entry = await runScenario(scenario, args, sqliteVersion);
    (env.scenarios as unknown[]).push(entry);
    console.error(`done ${scenario.name}`);
  }
  const text = JSON.stringify(env, null, 2);
  if (args.jsonOut) {
    fs.mkdirSync(path.dirname(path.resolve(args.jsonOut)), { recursive: true });
    fs.writeFileSync(args.jsonOut, text + "\n");
    console.log(`wrote ${args.jsonOut}`);
  } else {
    console.log(text);
  }
}

await main();
