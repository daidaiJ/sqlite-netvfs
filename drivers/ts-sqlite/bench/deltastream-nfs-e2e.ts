/**
 * Cross-node NFS PVC validation for DeltaStream:
 *   - periodic full snapshot (local hot DB + snapshots to NFS) baseline
 *   - per-commit delta uploads vs incremental group commit + timed delta sync
 *   - long accumulation under a bounded local budget + compaction
 *   - cold start in a fresh process with an empty local hot directory
 *
 * Designed to run inside a pod pinned to a different node than the NFS server,
 * with the PVC mounted at --root (durable) and an emptyDir at --local-root.
 *
 * Usage (all scenarios):
 *   node bench/deltastream-nfs-e2e.ts all --root /pvc/dsvfs-lab --local-root /hot/dsvfs-lab --out /pvc/dsvfs-lab/results/openclaw-deltastream-k3s-crossnode-nfs.json
 */
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";

import { GroupCommitDatabase } from "../src/group-commit.ts";
import { DeltaStreamDatabase, openDeltaStreamDatabase } from "../src/deltastream/delta-stream.ts";
import { readLatestManifest } from "../src/deltastream/durable.ts";
import {
  SnapshotApplyDatabase,
  openSnapshotApplyDatabase,
} from "../src/deltastream/snapshot-apply.ts";
import { DEFAULT_POLICY, type PolicyConfig } from "../src/deltastream/types.ts";
import {
  captureWalChanges,
  decodeDeltaSegment,
  emptyWalState,
  encodeDeltaSegment,
  type WalCaptureState,
} from "../src/deltastream/wal.ts";

const SELF_PATH = fileURLToPath(import.meta.url);

// ---------------------------------------------------------------------------
// CLI

interface Args {
  mode: string;
  root: string;
  localRoot: string;
  scenario: string;
  out: string | null;
  rounds: number;
  waves: number;
  turns: number;
  flushWaitMs: number;
  windowMs: number;
  maxBatch: number;
  deltaFlushMs: number;
  maxDeltaPages: number;
  maxDeltaBytes: number;
  compactDeltas: number;
  compactBytes: number;
  localLimitMb: number;
  adaptive: boolean;
  snapshotKeep: number;
  durableDir: string;
  localPath: string;
  snapshotPath: string;
}

function parseArgs(argvIn: string[]): Args {
  const argv = [...argvIn];
  const args: Args = {
    mode: "all",
    root: "/pvc/dsvfs-lab",
    localRoot: "/hot/dsvfs-lab",
    scenario: "golden",
    out: null,
    rounds: 48,
    waves: 2,
    turns: 8,
    flushWaitMs: -1,
    windowMs: 5,
    maxBatch: 64,
    deltaFlushMs: 100,
    maxDeltaPages: 256,
    maxDeltaBytes: 1024 * 1024,
    compactDeltas: 16,
    compactBytes: 8 * 1024 * 1024,
    localLimitMb: 16,
    adaptive: false,
    snapshotKeep: 2,
    durableDir: "",
    localPath: "",
    snapshotPath: "",
  };
  if (argv.length > 0 && !argv[0].startsWith("-")) {
    args.mode = argv.shift()!;
  }
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const next = () => argv[++i];
    if (a === "--mode") args.mode = next();
    else if (a === "--root") args.root = next();
    else if (a === "--local-root") args.localRoot = next();
    else if (a === "--scenario") args.scenario = next();
    else if (a === "--out") args.out = next();
    else if (a === "--rounds") args.rounds = Number(next());
    else if (a === "--waves") args.waves = Number(next());
    else if (a === "--turns") args.turns = Number(next());
    else if (a === "--flush-wait-ms") args.flushWaitMs = Number(next());
    else if (a === "--window-ms") args.windowMs = Number(next());
    else if (a === "--max-batch") args.maxBatch = Number(next());
    else if (a === "--delta-flush-ms") args.deltaFlushMs = Number(next());
    else if (a === "--max-delta-pages") args.maxDeltaPages = Number(next());
    else if (a === "--max-delta-bytes") args.maxDeltaBytes = Number(next());
    else if (a === "--compact-deltas") args.compactDeltas = Number(next());
    else if (a === "--compact-bytes") args.compactBytes = Number(next());
    else if (a === "--local-limit-mb") args.localLimitMb = Number(next());
    else if (a === "--adaptive") args.adaptive = next() !== "0";
    else if (a === "--snapshot-keep") args.snapshotKeep = Number(next());
    else if (a === "--durable-dir") args.durableDir = next();
    else if (a === "--local-path") args.localPath = next();
    else if (a === "--snapshot-path") args.snapshotPath = next();
    else if (a === "--help" || a === "-h") {
      console.log(
        "usage: node bench/deltastream-nfs-e2e.ts [all|scenario|restore-delta|restore-baseline] --root DIR --local-root DIR [--out FILE]",
      );
      process.exit(0);
    } else {
      throw new Error(`unknown argument: ${a}`);
    }
  }
  if (args.flushWaitMs < 0) args.flushWaitMs = Math.max(0, args.deltaFlushMs + 40);
  return args;
}

// ---------------------------------------------------------------------------
// Deterministic workload (same shape as bench/deltastream-bench.ts)

const SCHEMA = `
CREATE TABLE sessions(
  id INTEGER PRIMARY KEY,
  agent TEXT NOT NULL,
  updated_at INTEGER NOT NULL,
  summary TEXT
);
CREATE TABLE messages(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  session_id INTEGER NOT NULL,
  ts INTEGER NOT NULL,
  role TEXT NOT NULL,
  content TEXT NOT NULL
);
CREATE INDEX idx_messages_session_ts ON messages(session_id, ts);
CREATE INDEX idx_sessions_agent_updated ON sessions(agent, updated_at);
`;

const BASELINE_SESSIONS = 240;
const BASELINE_MESSAGES = 1400;
const MESSAGE_BYTES = 2600;
const MESSAGES_PER_TURN = 3;

const WORDS = [
  "session", "tool", "assistant", "workspace", "compact", "memory",
  "snapshot", "replica", "container", "pod", "openclaw", "history",
  "message", "summary", "agent", "channel", "update", "storage",
  "local", "remote", "network", "buffer", "index", "checkpoint",
];

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

function makeText(rng: () => number, targetBytes: number): string {
  const parts: string[] = [];
  let len = 0;
  while (len < targetBytes) {
    const w = WORDS[Math.floor(rng() * WORDS.length)];
    const n = 1 + Math.floor(rng() * 900);
    const s = `{"k":"${w}","n":${n},"text":"${WORDS[Math.floor(rng() * WORDS.length)]} ${WORDS[Math.floor(rng() * WORDS.length)]} ${w} message body ${n}"}`;
    parts.push(s);
    len += s.length + 1;
  }
  return parts.join("\n").slice(0, targetBytes);
}

const rng = mulberry32(20261222);
const baselineMessages = Array.from({ length: 24 }, () => makeText(rng, MESSAGE_BYTES));
const sessionSummaries = Array.from({ length: 16 }, () => makeText(rng, 360));

function roundMessageText(roundNo: number, turn: number, k: number): string {
  const r = mulberry32(1000 + roundNo * 100 + turn * 10 + k);
  return makeText(r, 420);
}

function populateBaseline(tx: any): void {
  for (let i = 1; i <= BASELINE_SESSIONS; i++) {
    tx.run(
      "INSERT INTO sessions(id, agent, updated_at, summary) VALUES(?, ?, ?, ?)",
      i,
      `agent-${i % 8}`,
      1000 + i,
      sessionSummaries[i % sessionSummaries.length],
    );
  }
  for (let m = 1; m <= BASELINE_MESSAGES; m++) {
    tx.run(
      "INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)",
      (m % 48) + 1,
      2000 + m,
      m % 2 === 0 ? "user" : "assistant",
      baselineMessages[m % baselineMessages.length],
    );
  }
}

function roundTurns(roundNo: number, waves: number, turns: number): Array<{ sessionId: number; turn: number }> {
  void waves;
  return Array.from({ length: turns }, (_, turn) => ({
    sessionId: ((roundNo * turns + turn) % 8) + 1,
    turn,
  }));
}

function turnTx(roundNo: number, sessionId: number, turn: number, ts: number) {
  return (tx: any) => {
    for (let k = 0; k < MESSAGES_PER_TURN; k++) {
      tx.run(
        "INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)",
        sessionId,
        ts + k,
        k % 2 === 0 ? "user" : "assistant",
        roundMessageText(roundNo, turn, k),
      );
    }
    tx.run(
      "UPDATE sessions SET updated_at = ?, summary = ? WHERE id = ?",
      ts + MESSAGES_PER_TURN,
      sessionSummaries[(roundNo + turn) % sessionSummaries.length],
      sessionId,
    );
  };
}

function workloadStats(rounds: number, waves: number, turns: number) {
  let logicalBytes = 0;
  for (let r = 0; r < rounds; r++) {
    for (let w = 0; w < waves; w++) {
      for (let t = 0; t < turns; t++) {
        for (let k = 0; k < MESSAGES_PER_TURN; k++) {
          logicalBytes += Buffer.byteLength(roundMessageText(r * 10 + w, t, k));
        }
        logicalBytes += Buffer.byteLength(sessionSummaries[(r + t + w) % sessionSummaries.length]);
      }
    }
  }
  return {
    rounds,
    waves_per_round: waves,
    turns_per_round: turns,
    transactions: rounds * waves * turns,
    messages_inserted: rounds * waves * turns * MESSAGES_PER_TURN,
    logical_bytes: logicalBytes,
    final_sessions: BASELINE_SESSIONS,
    final_messages: BASELINE_MESSAGES + rounds * waves * turns * MESSAGES_PER_TURN,
  };
}

// ---------------------------------------------------------------------------
// Filesystem helpers

function removeDir(dir: string): void {
  try {
    fs.rmSync(dir, { recursive: true, force: true });
  } catch {
    // best effort
  }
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
    // Directory fsync is unsupported on some platforms.
  }
}

function treeStats(dir: string): { bytes: number; files: number } {
  let bytes = 0;
  let files = 0;
  const stack = [dir];
  while (stack.length) {
    const cur = stack.pop()!;
    let entries: fs.Dirent[] = [];
    try {
      entries = fs.readdirSync(cur, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const e of entries) {
      const p = path.join(cur, e.name);
      if (e.isDirectory()) stack.push(p);
      else if (e.isFile()) {
        bytes += fs.statSync(p).size;
        files++;
      }
    }
  }
  return { bytes, files };
}

/** Counts bytes for new files and in-place metadata rewrites (size or mtime change). */
class DurableAccounting {
  private seen = new Map<string, { size: number; mtimeMs: number }>();
  totalBytes = 0;
  newFiles = 0;
  rewrites = 0;
  snapshots: Array<{ t: number; bytes: number; files: number }> = [];

  scan(dir: string, label?: string): void {
    let newBytes = 0;
    let newFiles = 0;
    let rewriteBytes = 0;
    const stack = [dir];
    while (stack.length) {
      const cur = stack.pop()!;
      let entries: fs.Dirent[] = [];
      try {
        entries = fs.readdirSync(cur, { withFileTypes: true });
      } catch {
        continue;
      }
      for (const e of entries) {
        const p = path.join(cur, e.name);
        if (e.isDirectory()) {
          stack.push(p);
        } else if (e.isFile()) {
          const st = fs.statSync(p);
          const prev = this.seen.get(p);
          if (!prev) {
            newBytes += st.size;
            newFiles++;
            this.totalBytes += st.size;
            this.newFiles++;
            this.seen.set(p, { size: st.size, mtimeMs: st.mtimeMs });
          } else if (prev.size !== st.size || prev.mtimeMs !== st.mtimeMs) {
            rewriteBytes += st.size;
            this.totalBytes += st.size;
            this.rewrites++;
            this.seen.set(p, { size: st.size, mtimeMs: st.mtimeMs });
          }
        }
      }
    }
    if (label) {
      this.snapshots.push({
        t: this.snapshots.length,
        bytes: newBytes + rewriteBytes,
        files: newFiles,
      });
      void label;
    }
  }
}

function round(x: number, digits = 2): number {
  const f = 10 ** digits;
  return Math.round(x * f) / f;
}

function percentile(values: number[], p: number): number {
  if (values.length === 0) return 0;
  const arr = [...values].sort((a, b) => a - b);
  return arr[Math.min(arr.length - 1, Math.max(0, Math.ceil(arr.length * p) - 1))];
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function mountInfoFor(p: string): string {
  try {
    const mounts = fs.readFileSync("/proc/mounts", "utf8").split("\n");
    const abs = path.resolve(p);
    let best = "";
    for (const line of mounts) {
      const parts = line.split(" ");
      if (!parts[1]) continue;
      const mp = parts[1].replace(/\\040/g, " ");
      if ((abs === mp || abs.startsWith(mp.endsWith("/") ? mp : mp + "/")) && mp.length > best.length) {
        best = mp;
      }
    }
    return mounts.find((l) => l.startsWith(best + " ")) || best;
  } catch {
    return "";
  }
}

function envInfo(root: string, localRoot: string) {
  let sqliteVersion = "";
  try {
    const db = new DatabaseSync(":memory:");
    sqliteVersion = String(Object.values(db.prepare("SELECT sqlite_version() AS v").get() as any)[0]);
    db.close();
  } catch {
    // ignore
  }
  return {
    hostname: os.hostname(),
    node: process.version,
    sqlite_version: sqliteVersion,
    platform: `${process.platform}-${process.arch}`,
    cpus: os.cpus().length,
    total_mem_bytes: os.totalmem(),
    root,
    local_root: localRoot,
    durable_mount: mountInfoFor(root),
    local_mount: mountInfoFor(localRoot),
    pid: process.pid,
  };
}

/** Create a deterministic baseline DB at localPath (single file, WAL checkpointed). */
async function makeSeedDb(localPath: string): Promise<{ bytes: number }> {
  fs.mkdirSync(path.dirname(localPath), { recursive: true });
  for (const suffix of ["", "-wal", "-shm", "-journal"]) {
    try {
      fs.rmSync(localPath + suffix, { force: true });
    } catch {
      // ignore
    }
  }
  const db = new GroupCommitDatabase(localPath, {
    windowMs: 0,
    maxBatch: 1,
    pragmas: {
      journalMode: "WAL",
      synchronous: "NORMAL",
      busyTimeoutMs: 30000,
      tempStore: "MEMORY",
      extra: ["PRAGMA wal_autocheckpoint = 0;"],
    },
  });
  try {
    await db.write((tx) => {
      tx.exec(SCHEMA);
      populateBaseline(tx);
    });
    await db.flush();
    await db.checkpoint("TRUNCATE");
    await db.close();
  } catch (e) {
    await db.close().catch(() => undefined);
    throw e;
  }
  fsyncPath(localPath);
  return { bytes: fs.statSync(localPath).size };
}

function copySeed(seedPath: string, destPath: string): void {
  fs.mkdirSync(path.dirname(destPath), { recursive: true });
  for (const suffix of ["", "-wal", "-shm", "-journal"]) {
    try {
      fs.rmSync(destPath + suffix, { force: true });
    } catch {
      // ignore
    }
  }
  fs.copyFileSync(seedPath, destPath);
  fsyncPath(destPath);
}

function writeJson(outPath: string | null, value: any): void {
  const text = JSON.stringify(value, null, 2) + "\n";
  if (outPath) {
    fs.mkdirSync(path.dirname(outPath), { recursive: true });
    const tmp = `${outPath}.tmp-${process.pid}`;
    fs.writeFileSync(tmp, text);
    fsyncPath(tmp);
    fs.renameSync(tmp, outPath);
    fsyncDir(path.dirname(outPath));
  } else {
    process.stdout.write(text);
  }
}

function printMarker(value: any): void {
  process.stdout.write(`\n__DSVFS_JSON__${JSON.stringify(value)}__END__\n`);
}

function readMarker(stdout: string): any | null {
  const m = stdout.match(/__DSVFS_JSON__([\s\S]*?)__END__/);
  if (!m) return null;
  return JSON.parse(m[1]);
}

// ---------------------------------------------------------------------------
// Scenario execution (child process)

interface ScenarioSpec {
  name: string;
  kind: "baseline" | "delta" | "snapshot_apply" | "snapshot_apply_driver";
  rounds: number;
  waves: number;
  turns: number;
  windowMs: number;
  maxBatch: number;
  deltaFlushMs: number;
  maxDeltaPages: number;
  maxDeltaBytes: number;
  compactDeltas: number;
  compactBytes: number;
  localLimitMb: number;
  adaptive: boolean;
  flushWaitMs: number;
  perCommit?: boolean;
  leaveLastPending?: boolean;
}

function scenarioSpecs(args: Args): ScenarioSpec[] {
  const base = {
    rounds: args.rounds,
    waves: args.waves,
    turns: args.turns,
    windowMs: args.windowMs,
    maxBatch: args.maxBatch,
    deltaFlushMs: args.deltaFlushMs,
    maxDeltaPages: args.maxDeltaPages,
    maxDeltaBytes: args.maxDeltaBytes,
    compactDeltas: args.compactDeltas,
    compactBytes: args.compactBytes,
    localLimitMb: args.localLimitMb,
    adaptive: args.adaptive,
    flushWaitMs: args.flushWaitMs,
  };
  return [
    {
      ...base,
      name: "baseline_full_snapshot",
      kind: "baseline",
      compactDeltas: 0,
      compactBytes: 0,
    },
    {
      ...base,
      name: "delta_per_commit",
      kind: "delta",
      rounds: Math.min(args.rounds, 8),
      windowMs: 0,
      maxBatch: 1,
      deltaFlushMs: 0,
      adaptive: false,
      perCommit: true,
      flushWaitMs: 0,
    },
    {
      ...base,
      name: "delta_group_timed_short",
      kind: "delta",
      rounds: Math.min(args.rounds, 8),
      adaptive: false,
    },
    {
      ...base,
      name: "delta_group_timed",
      kind: "delta",
      adaptive: false,
    },
    {
      ...base,
      name: "delta_group_timed_compact_off",
      kind: "delta",
      compactDeltas: 100000,
      compactBytes: 1024 * 1024 * 1024,
      adaptive: false,
    },
    {
      ...base,
      name: "golden_adaptive_limited",
      kind: "delta",
      adaptive: true,
    },
    {
      ...base,
      name: "snapshot_apply",
      kind: "snapshot_apply",
      adaptive: false,
    },
    {
      ...base,
      name: "snapshot_apply_crash",
      kind: "snapshot_apply",
      adaptive: false,
      leaveLastPending: true,
    },
    {
      ...base,
      name: "snapshot_apply_driver_openclaw",
      kind: "snapshot_apply_driver",
      adaptive: false,
    },
    {
      ...base,
      name: "snapshot_apply_driver_openclaw_crash",
      kind: "snapshot_apply_driver",
      adaptive: false,
      leaveLastPending: true,
    },
  ];
}

async function runBaselineScenario(args: Args, spec: ScenarioSpec): Promise<any> {
  const durableDir = path.join(args.root, spec.name, "snapshots");
  const localDir = path.join(args.localRoot, spec.name);
  removeDir(path.join(args.root, spec.name));
  removeDir(localDir);
  fs.mkdirSync(durableDir, { recursive: true });
  fs.mkdirSync(localDir, { recursive: true });
  const seedPath = path.join(localDir, "seed.db");
  const seedInfo = await makeSeedDb(seedPath);
  const localPath = path.join(localDir, "hot.db");
  copySeed(seedPath, localPath);

  const accounting = new DurableAccounting();
  const db = new GroupCommitDatabase(localPath, {
    windowMs: spec.windowMs,
    maxBatch: spec.maxBatch,
    pragmas: {
      journalMode: "WAL",
      synchronous: "NORMAL",
      busyTimeoutMs: 30000,
      tempStore: "MEMORY",
      cacheSizeKiB: 16384,
      foreignKeys: true,
      extra: ["PRAGMA wal_autocheckpoint = 0;"],
    },
  });

  const stats = workloadStats(spec.rounds, spec.waves, spec.turns);
  const snapshotMs: number[] = [];
  const roundWriteMs: number[] = [];
  const roundLoopMs: number[] = [];
  const historyReadMs: number[] = [];
  const sessionReadMs: number[] = [];
  const snapshots: Array<{ file: string; bytes: number }> = [];

  const snapshotOnce = (seq: number): void => {
    const tmp = path.join(durableDir, `.tmp-${process.pid}-${seq}.db`);
    const final = path.join(durableDir, `full-${String(seq).padStart(8, "0")}.db`);
    const t0 = performance.now();
    const reader = new DatabaseSync(localPath, { readOnly: true });
    try {
      reader.exec("PRAGMA busy_timeout = 5000;");
      fs.rmSync(tmp, { force: true });
      reader.prepare("VACUUM INTO ?").run(tmp);
    } finally {
      reader.close();
    }
    fsyncPath(tmp);
    fs.renameSync(tmp, final);
    fsyncDir(durableDir);
    snapshotMs.push(performance.now() - t0);
    const bytes = fs.statSync(final).size;
    snapshots.push({ file: final, bytes });
    for (const old of snapshots.slice(0, Math.max(0, snapshots.length - args.snapshotKeep))) {
      try {
        fs.rmSync(old.file, { force: true });
      } catch {
        // ignore
      }
    }
    accounting.scan(durableDir);
  };

  try {
    // The local-hot snapshot pattern publishes the initial base before serving writes.
    snapshotOnce(0);
    const tLoop = performance.now();
    for (let r = 0; r < spec.rounds; r++) {
      const tw = performance.now();
      for (let w = 0; w < spec.waves; w++) {
        const groupOffset = r * spec.waves + w;
        await Promise.all(
          roundTurns(groupOffset, spec.waves, spec.turns).map(({ sessionId, turn }) =>
            db.write(turnTx(r * 10 + w, sessionId, turn, 10_000 + groupOffset * 1000 + turn * 10)),
          ),
        );
      }
      await db.flush();
      roundWriteMs.push(performance.now() - tw);
      for (let q = 0; q < 3; q++) {
        const tq = performance.now();
        await db.read((tx) => tx.all("SELECT id, agent, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20"));
        historyReadMs.push(performance.now() - tq);
        const tq2 = performance.now();
        await db.read((tx) =>
          tx.all(
            "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50",
            ((r * 3 + q) % 8) + 1,
          ),
        );
        sessionReadMs.push(performance.now() - tq2);
      }
      snapshotOnce(r + 1);
      roundLoopMs.push(performance.now() - tw);
    }
    const loopMs = performance.now() - tLoop;
    const gs = db.stats();
    const finalSnap = snapshots[snapshots.length - 1];
    const seedBytes = seedInfo.bytes;
    const logicalTotal = seedBytes + stats.logical_bytes;
    await db.close();

    const out: any = {
      scenario: spec.name,
      kind: "baseline_full_snapshot",
      policy_note: "local hot WAL+NORMAL + one full VACUUM INTO snapshot per round to NFS, keep last " + args.snapshotKeep,
      workload: stats,
      seed_db_bytes: seedBytes,
      durable_bytes_total: accounting.totalBytes,
      durable_bytes_workload: accounting.totalBytes - seedBytes,
      durable_files_created: accounting.newFiles,
      durable_metadata_rewrites: accounting.rewrites,
      write_amplification_vs_logical: round(accounting.totalBytes / Math.max(1, logicalTotal)),
      snapshots: {
        count: snapshots.length,
        bytes: accounting.totalBytes,
        ms: {
          mean: round(snapshotMs.reduce((a, b) => a + b, 0) / Math.max(1, snapshotMs.length)),
          p50: round(percentile(snapshotMs, 0.5)),
          p95: round(percentile(snapshotMs, 0.95)),
          max: round(Math.max(...snapshotMs)),
        },
      },
      loop_ms: round(loopMs),
      round_write_ms_mean: round(roundWriteMs.reduce((a, b) => a + b, 0) / Math.max(1, roundWriteMs.length)),
      round_loop_ms_mean: round(roundLoopMs.reduce((a, b) => a + b, 0) / Math.max(1, roundLoopMs.length)),
      history_reads: {
        recent_sessions: summarize(historyReadMs),
        session_last50_messages: summarize(sessionReadMs),
      },
      writer: {
        ops: gs.ops,
        commits: gs.commits,
        batches: gs.batches,
        avg_batch_size: round(gs.avgBatchSize),
        max_batch_observed: gs.maxBatchObserved,
      },
      latest_snapshot: {
        file: finalSnap.file,
        bytes: finalSnap.bytes,
      },
      local_db_final_bytes: fs.statSync(localPath).size,
    };
    return out;
  } finally {
    await db.close().catch(() => undefined);
  }
}

async function runDeltaScenario(args: Args, spec: ScenarioSpec): Promise<any> {
  const scenarioRoot = path.join(args.root, spec.name);
  const durableDir = path.join(scenarioRoot, "durable");
  const localDir = path.join(args.localRoot, spec.name);
  removeDir(scenarioRoot);
  removeDir(localDir);
  fs.mkdirSync(durableDir, { recursive: true });
  fs.mkdirSync(localDir, { recursive: true });
  const seedPath = path.join(localDir, "seed.db");
  const seedInfo = await makeSeedDb(seedPath);
  const localPath = path.join(localDir, "hot.db");
  copySeed(seedPath, localPath);

  const accounting = new DurableAccounting();
  accounting.scan(durableDir);
  const stats = workloadStats(spec.rounds, spec.waves, spec.turns);
  const policy: Partial<PolicyConfig> = {
    group_commit_window_ms: spec.windowMs,
    group_commit_max_batch: spec.maxBatch,
    delta_flush_interval_ms: spec.deltaFlushMs,
    max_delta_pages: spec.maxDeltaPages,
    max_delta_bytes: spec.maxDeltaBytes,
    compact_delta_count: spec.compactDeltas,
    compact_delta_bytes: spec.compactBytes,
    local_storage_limit_bytes: Math.max(1, Math.floor(spec.localLimitMb * 1024 * 1024)),
    adaptive_batching: spec.adaptive ? 1 : 0,
    retain_revisions: 2,
  };

  const openStart = performance.now();
  const ds = await openDeltaStreamDatabase({
    localPath,
    durableDir,
    autoStart: !spec.perCommit,
    tickIntervalMs: 20,
    verifyRestore: true,
    policy,
  });
  const openMs = performance.now() - openStart;
  accounting.scan(durableDir);
  const baseImportBytes = accounting.totalBytes;
  const baseImportFiles = accounting.newFiles;
  const countersStart = { ...ds.stats().counters };
  const manifestStart = ds.getManifest();
  const baseShardBytes = manifestStart.shards.reduce((n, s) => n + s.bytes, 0);

  const roundWriteMs: number[] = [];
  const roundWaitMs: number[] = [];
  const roundLoopMs: number[] = [];
  const historyReadMs: number[] = [];
  const sessionReadMs: number[] = [];
  const usageSamples: Array<{ round: number; pressure: number; used: number; wal: number; staged: number; db: number }> = [];
  const chainSamples: Array<{ round: number; revision: number; deltas: number; delta_bytes: number; db_size: number; compactions: number }> = [];
  const policySamples: Array<any> = [];
  const policyChangesLog: Array<{ round: number; changes: any[]; actions: any }> = [];
  let peakPressure = 0;
  let pressureHighEvents = 0;
  let backpressureEvents = 0;
  let writeErrors: Array<{ round: number; message: string }> = [];

  const sample = (roundNo: number) => {
    const s = ds.stats();
    const m = ds.getManifest();
    const deltaBytes = m.deltas.reduce((n, d) => n + d.bytes, 0);
    chainSamples.push({
      round: roundNo,
      revision: m.revision,
      deltas: m.deltas.length,
      delta_bytes: deltaBytes,
      db_size: m.db_size,
      compactions: s.counters.compactions,
    });
    usageSamples.push({
      round: roundNo,
      pressure: round(s.usage.pressure, 4),
      used: s.usage.usedBytes,
      wal: s.usage.walBytes,
      staged: s.usage.stagedBytes,
      db: s.usage.dbLogicalBytes,
    });
    if (s.usage.pressure > peakPressure) peakPressure = s.usage.pressure;
    if (s.usage.pressure >= 0.8) pressureHighEvents++;
    if (s.backpressured) backpressureEvents++;
    if (s.lastDecision) {
      policySamples.push({
        round: roundNo,
        pressure: round(s.lastDecision.pressure, 4),
        changes: s.lastDecision.changes?.length || 0,
        actions: s.lastDecision.actions,
        group_commit_window_ms: s.policy.group_commit_window_ms,
        group_commit_max_batch: s.policy.group_commit_max_batch,
        delta_flush_interval_ms: s.policy.delta_flush_interval_ms,
        max_delta_pages: s.policy.max_delta_pages,
        max_delta_bytes: s.policy.max_delta_bytes,
      });
      if ((s.lastDecision.changes?.length || 0) > 0) {
        const prev = policyChangesLog[policyChangesLog.length - 1];
        if (!prev || prev.round !== roundNo) {
          policyChangesLog.push({ round: roundNo, changes: s.lastDecision.changes, actions: s.lastDecision.actions });
        }
      }
    }
  };

  const tLoop = performance.now();
  for (let r = 0; r < spec.rounds; r++) {
    const tw = performance.now();
    if (spec.perCommit) {
      // Per-commit upload path: one write callback, then capture+upload immediately.
      for (let w = 0; w < spec.waves; w++) {
        const groupOffset = r * spec.waves + w;
        for (const { sessionId, turn } of roundTurns(groupOffset, spec.waves, spec.turns)) {
          try {
            await ds.write(turnTx(r * 10 + w, sessionId, turn, 10_000 + groupOffset * 1000 + turn * 10));
            await ds.flush();
          } catch (e: any) {
            writeErrors.push({ round: r, message: `${e?.code || e?.name || "Error"}: ${e?.message || e}` });
          }
        }
      }
    } else {
      const waveResults: Promise<any>[] = [];
      for (let w = 0; w < spec.waves; w++) {
        const groupOffset = r * spec.waves + w;
        waveResults.push(
          ...roundTurns(groupOffset, spec.waves, spec.turns).map(({ sessionId, turn }) =>
            ds.write(turnTx(r * 10 + w, sessionId, turn, 10_000 + groupOffset * 1000 + turn * 10)),
          ),
        );
        // Let concurrent callbacks of this wave collapse into one group-commit batch.
        await Promise.all(waveResults.splice(0));
      }
    }
    roundWriteMs.push(performance.now() - tw);
    for (let q = 0; q < 3; q++) {
      const tq = performance.now();
      await ds.read((tx: any) => tx.all("SELECT id, agent, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20"));
      historyReadMs.push(performance.now() - tq);
      const tq2 = performance.now();
      await ds.read((tx: any) =>
        tx.all(
          "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50",
          ((r * 3 + q) % 8) + 1,
        ),
      );
      sessionReadMs.push(performance.now() - tq2);
    }
    const tWait = performance.now();
    if (spec.perCommit) {
      await ds.tick();
    } else {
      await sleep(spec.flushWaitMs);
      await ds.tick();
    }
    roundWaitMs.push(performance.now() - tWait);
    accounting.scan(durableDir);
    sample(r + 1);
    roundLoopMs.push(performance.now() - tw);
  }
  if (!spec.perCommit) {
    await ds.flush();
    await sleep(50);
    await ds.tick();
  }
  const loopMs = performance.now() - tLoop;

  // Capture stats before close (close does final flush/heat/policy writes).
  const preCloseStats = ds.stats();
  const manifestBeforeClose = ds.getManifest();
  const countersPreClose = { ...preCloseStats.counters };
  const closingStart = performance.now();
  await ds.close();
  const closeMs = performance.now() - closingStart;
  accounting.scan(durableDir);
  const latestAfter = readLatestManifest(durableDir);

  const finalManifest = latestAfter?.manifest || manifestBeforeClose;
  const finalManifestBytes = finalManifest.shards.reduce((n, s) => n + s.bytes, 0);
  const finalDeltaChainBytes = finalManifest.deltas.reduce((n, d) => n + d.bytes, 0);
  const tree = treeStats(durableDir);
  const logicalTotal = seedInfo.bytes + stats.logical_bytes;
  const durableBytesTotal = accounting.totalBytes;
  const workloadDurableBytes = durableBytesTotal - baseImportBytes;
  const uploads = countersPreClose.uploads;
  const deltaBytesUploaded = countersPreClose.deltaBytesUploaded;
  const compactions = countersPreClose.compactions;

  const out: any = {
    scenario: spec.name,
    kind: "deltastream",
    open_ms: round(openMs),
    setup: {
      seed_db_bytes: seedInfo.bytes,
      base_import_bytes: baseImportBytes,
      base_import_files: baseImportFiles,
      base_shard_bytes: baseShardBytes,
      base_shards: manifestStart.shards.length,
      pages_per_shard: manifestStart.pages_per_shard,
    },
    workload: stats,
    policy_config: policy,
    adaptive: spec.adaptive,
    per_commit: !!spec.perCommit,
    loop_ms: round(loopMs),
    close_ms: round(closeMs),
    round_write_ms_mean: round(roundWriteMs.reduce((a, b) => a + b, 0) / Math.max(1, roundWriteMs.length)),
    round_wait_ms_mean: round(roundWaitMs.reduce((a, b) => a + b, 0) / Math.max(1, roundWaitMs.length)),
    round_loop_ms_mean: round(roundLoopMs.reduce((a, b) => a + b, 0) / Math.max(1, roundLoopMs.length)),
    history_reads: {
      recent_sessions: summarize(historyReadMs),
      session_last50_messages: summarize(sessionReadMs),
    },
    durable_bytes_total: durableBytesTotal,
    durable_bytes_workload: workloadDurableBytes,
    durable_files_total: accounting.newFiles,
    durable_metadata_rewrites: accounting.rewrites,
    write_amplification_vs_logical: round(durableBytesTotal / Math.max(1, logicalTotal)),
    workload_write_amp_vs_logical: round(workloadDurableBytes / Math.max(1, stats.logical_bytes)),
    delta_uploads: uploads,
    delta_bytes_uploaded: deltaBytesUploaded,
    delta_pages_uploaded: countersPreClose.deltaPagesUploaded,
    wal_frames_captured: countersPreClose.walFramesCaptured,
    captured_commits: countersPreClose.capturedCommits,
    page_coalescing: round(
      countersPreClose.walFramesCaptured / Math.max(1, countersPreClose.deltaPagesUploaded),
    ),
    compactions,
    compacted_bytes_uploaded: countersPreClose.compactedBytesUploaded,
    compacted_shards_written: countersPreClose.compactedShardsWritten,
    compacted_shards_reused: countersPreClose.compactedShardsReused,
    checkpoints: countersPreClose.checkpoints,
    policy_changes: countersPreClose.policyChanges,
    chain_resets: countersPreClose.chainResets,
    group_commit: preCloseStats.groupCommit,
    local_budget: {
      limit_bytes: Math.floor(spec.localLimitMb * 1024 * 1024),
      peak_pressure: round(peakPressure, 4),
      pressure_high_samples: pressureHighEvents,
      backpressure_samples: backpressureEvents,
      write_errors: writeErrors,
      final_usage: preCloseStats.usage,
      usage_samples: usageSamples,
    },
    chain_samples: chainSamples,
    policy_samples: policySamples,
    policy_changes_log: policyChangesLog,
    final_policy: preCloseStats.policy,
    manifest: {
      revision: finalManifest.revision,
      db_size: finalManifest.db_size,
      shards: finalManifest.shards.length,
      shard_bytes: finalManifestBytes,
      deltas: finalManifest.deltas.length,
      delta_chain_bytes: finalDeltaChainBytes,
      last_delta_seq: finalManifest.last_delta_seq,
    },
    durable_tree: tree,
  };
  return out;
}

function expectedCounts(rounds: number, waves: number, turns: number) {
  return {
    sessions: BASELINE_SESSIONS,
    messages: BASELINE_MESSAGES + rounds * waves * turns * MESSAGES_PER_TURN,
  };
}

function restoreBaseline(args: Args): any {
  const snapshotPath = args.snapshotPath;
  const localPath = args.localPath;
  fs.mkdirSync(path.dirname(localPath), { recursive: true });
  for (const suffix of ["", "-wal", "-shm", "-journal"]) {
    try {
      fs.rmSync(localPath + suffix, { force: true });
    } catch {
      // ignore
    }
  }
  const t0 = performance.now();
  fs.copyFileSync(snapshotPath, localPath);
  fsyncPath(localPath);
  const copyMs = performance.now() - t0;
  const t1 = performance.now();
  const db = new DatabaseSync(localPath, { readOnly: true });
  let integrity = "";
  let sessions = 0;
  let messages = 0;
  let queries: any = null;
  try {
    integrity = String(Object.values(db.prepare("PRAGMA integrity_check").get() as any)[0]);
    sessions = (db.prepare("SELECT COUNT(*) AS n FROM sessions").get() as any).n;
    messages = (db.prepare("SELECT COUNT(*) AS n FROM messages").get() as any).n;
    const cache = new Map<string, any>();
    queries = measureOpenClawQueries((sql, ...params) => {
      let st = cache.get(sql);
      if (!st) {
        st = db.prepare(sql);
        cache.set(sql, st);
      }
      return st.all(...params);
    });
  } finally {
    db.close();
  }
  const openMs = performance.now() - t1;
  return {
    mode: "restore-baseline",
    source: snapshotPath,
    bytes_read: fs.statSync(snapshotPath).size,
    copy_ms: round(copyMs),
    open_check_ms: round(openMs),
    total_ms: round(performance.now() - t0),
    sessions,
    messages,
    integrity,
    queries,
  };
}

async function restoreDelta(args: Args): Promise<any> {
  const localPath = args.localPath;
  fs.mkdirSync(path.dirname(localPath), { recursive: true });
  for (const suffix of ["", "-wal", "-shm", "-journal", ".dscatalog"]) {
    try {
      fs.rmSync(localPath + suffix, { force: true });
    } catch {
      // ignore
    }
  }
  const t0 = performance.now();
  const ds = await openDeltaStreamDatabase({
    localPath,
    durableDir: args.durableDir,
    autoStart: false,
    verifyRestore: true,
  });
  const openMs = performance.now() - t0;
  const manifest = ds.getManifest();
  const restore = ds.restoreInfo;
  let integrity = "";
  let sessions = 0;
  let messages = 0;
  let queries: any = null;
  try {
    const driver = ds.database.driver;
    const ic = driver.prepare("PRAGMA integrity_check").get() as any;
    const s = driver.prepare("SELECT COUNT(*) AS n FROM sessions").get() as any;
    const m = driver.prepare("SELECT COUNT(*) AS n FROM messages").get() as any;
    integrity = String(Object.values(ic ?? {})[0]);
    sessions = Number(s?.n ?? 0);
    messages = Number(m?.n ?? 0);
    const cache = new Map<string, any>();
    queries = measureOpenClawQueries((sql, ...params) => {
      let st = cache.get(sql);
      if (!st) {
        st = driver.prepare(sql);
        cache.set(sql, st);
      }
      return st.all(...params);
    });
  } finally {
    await ds.close();
  }
  const baseBytes = manifest.shards.reduce((n, s) => n + s.bytes, 0);
  const chainBytes = manifest.deltas.reduce((n, d) => n + d.bytes, 0);
  return {
    mode: "restore-delta",
    local_path: localPath,
    durable_dir: args.durableDir,
    restore_info: restore,
    open_ms: round(openMs),
    total_ms: round(performance.now() - t0),
    manifest: {
      revision: manifest.revision,
      db_size: manifest.db_size,
      shards: manifest.shards.length,
      base_bytes: baseBytes,
      deltas: manifest.deltas.length,
      delta_chain_bytes: chainBytes,
      remote_read_bytes: baseBytes + chainBytes,
    },
    sessions,
    messages,
    integrity,
    queries,
    local_db_bytes: fs.existsSync(localPath) ? fs.statSync(localPath).size : 0,
  };
}



// ---------------------------------------------------------------------------
// Snapshot-apply incremental commit stream: apply page deltas to a durable
// SQLite snapshot materialized on the PVC (no shard/delta rebuild, no compaction).

interface SnapshotState {
  seq: number;
  db_size: number;
  page_size: number;
  updated_at: string;
}

function writeAtomicJson(file: string, value: any): number {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const text = JSON.stringify(value, null, 2) + "\n";
  const tmp = `${file}.tmp-${process.pid}-${Math.random().toString(16).slice(2)}`;
  fs.writeFileSync(tmp, text);
  fsyncPath(tmp);
  fs.renameSync(tmp, file);
  fsyncDir(path.dirname(file));
  return Buffer.byteLength(text);
}

function writeAllFdSync(fd: number, buf: Buffer, position: number): void {
  let off = 0;
  while (off < buf.length) {
    const n = fs.writeSync(fd, buf, off, buf.length - off, position + off);
    if (n <= 0) throw new Error("short write applying patch");
    off += n;
  }
}

function patchFileName(seq: number): string {
  return `patch-${String(seq).padStart(8, "0")}.dsp`;
}

function listPatchFiles(patchesDir: string): Array<{ seq: number; file: string; bytes: number }> {
  let names: string[] = [];
  try {
    names = fs.readdirSync(patchesDir);
  } catch {
    return [];
  }
  const out: Array<{ seq: number; file: string; bytes: number }> = [];
  for (const name of names) {
    const m = /^patch-(\d+)\.dsp$/.exec(name);
    if (!m) continue;
    const file = path.join(patchesDir, name);
    out.push({ seq: Number(m[1]), file, bytes: fs.statSync(file).size });
  }
  out.sort((a, b) => a.seq - b.seq);
  return out;
}

function pruneAppliedPatches(patchesDir: string, appliedSeq: number, keep = 1): number {
  const patches = listPatchFiles(patchesDir).filter((p) => p.seq <= appliedSeq);
  let deleted = 0;
  const toDelete = patches.slice(0, Math.max(0, patches.length - keep));
  for (const p of toDelete) {
    try {
      fs.rmSync(p.file, { force: true });
      deleted++;
    } catch {
      // ignore
    }
  }
  if (deleted > 0) fsyncDir(patchesDir);
  return deleted;
}

function applyPagesToSnapshot(
  snapshotPath: string,
  dbSize: number,
  pages: Map<number, Buffer>,
  pageSize: number,
): { applyBytes: number } {
  const fd = fs.openSync(snapshotPath, "r+");
  try {
    for (const [pgno, page] of pages) {
      writeAllFdSync(fd, page, (pgno - 1) * pageSize);
    }
    const st = fs.fstatSync(fd);
    if (st.size !== dbSize) fs.ftruncateSync(fd, dbSize);
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  return { applyBytes: pages.size * pageSize };
}

function readSnapshotState(durableDir: string): SnapshotState {
  return JSON.parse(fs.readFileSync(path.join(durableDir, "state.json"), "utf8"));
}

/** Replay patch-ahead journal entries newer than state.seq onto snapshot.db (idempotent). */
function recoverSnapshotApply(durableDir: string): {
  recovered_patches: number;
  recovered_pages: number;
  recovered_bytes: number;
  recovery_ms: number;
  state: SnapshotState;
  pruned_patches: number;
} {
  const t0 = performance.now();
  const statePath = path.join(durableDir, "state.json");
  const patchesDir = path.join(durableDir, "patches");
  const snapshotPath = path.join(durableDir, "snapshot.db");
  const state = fs.existsSync(statePath)
    ? readSnapshotState(durableDir)
    : { seq: 0, db_size: fs.existsSync(snapshotPath) ? fs.statSync(snapshotPath).size : 0, page_size: 4096, updated_at: "" };
  let recoveredPatches = 0;
  let recoveredPages = 0;
  let recoveredBytes = 0;
  for (const p of listPatchFiles(patchesDir)) {
    if (p.seq <= state.seq) continue;
    const buf = fs.readFileSync(p.file);
    const dec = decodeDeltaSegment(buf, state.page_size);
    applyPagesToSnapshot(snapshotPath, dec.meta.dbSize, dec.pages, dec.meta.pageSize);
    recoveredPatches++;
    recoveredPages += dec.meta.pageCount;
    recoveredBytes += dec.meta.pageCount * dec.meta.pageSize;
    state.seq = p.seq;
    state.db_size = dec.meta.dbSize;
    state.page_size = dec.meta.pageSize;
    state.updated_at = new Date().toISOString();
    writeAtomicJson(statePath, state);
  }
  const pruned = pruneAppliedPatches(patchesDir, state.seq, 1);
  return {
    recovered_patches: recoveredPatches,
    recovered_pages: recoveredPages,
    recovered_bytes: recoveredBytes,
    recovery_ms: performance.now() - t0,
    state,
    pruned_patches: pruned,
  };
}

async function runSnapshotApplyScenario(args: Args, spec: ScenarioSpec): Promise<any> {
  const scenarioRoot = path.join(args.root, spec.name);
  const durableDir = path.join(scenarioRoot, "durable");
  const patchesDir = path.join(durableDir, "patches");
  const snapshotPath = path.join(durableDir, "snapshot.db");
  const statePath = path.join(durableDir, "state.json");
  const localDir = path.join(args.localRoot, spec.name);
  removeDir(scenarioRoot);
  removeDir(localDir);
  fs.mkdirSync(patchesDir, { recursive: true });
  fs.mkdirSync(localDir, { recursive: true });

  const seedPath = path.join(localDir, "seed.db");
  const seedInfo = await makeSeedDb(seedPath);
  const localPath = path.join(localDir, "hot.db");
  copySeed(seedPath, localPath);

  // Materialize the base SQLite snapshot on the PVC (single file).
  const snapTmp = `${snapshotPath}.tmp-${process.pid}`;
  fs.copyFileSync(seedPath, snapTmp);
  fsyncPath(snapTmp);
  fs.renameSync(snapTmp, snapshotPath);
  fsyncDir(durableDir);

  const db = new GroupCommitDatabase(localPath, {
    windowMs: spec.windowMs,
    maxBatch: spec.maxBatch,
    pragmas: {
      journalMode: "WAL",
      synchronous: "NORMAL",
      busyTimeoutMs: 30000,
      tempStore: "MEMORY",
      cacheSizeKiB: 16384,
      foreignKeys: true,
      extra: ["PRAGMA wal_autocheckpoint = 0;"],
    },
  });
  const pageRow = db.driver.prepare("PRAGMA page_size").get() as any;
  const pageSize = Number(pageRow?.page_size ?? Object.values(pageRow ?? {})[0] ?? 4096);
  const state: SnapshotState = {
    seq: 0,
    db_size: seedInfo.bytes,
    page_size: pageSize,
    updated_at: new Date().toISOString(),
  };
  let metadataBytes = writeAtomicJson(statePath, state);
  const walPath = `${localPath}-wal`;
  let walState: WalCaptureState = emptyWalState();

  const stats = workloadStats(spec.rounds, spec.waves, spec.turns);
  const roundWriteMs: number[] = [];
  const roundLoopMs: number[] = [];
  const historyReadMs: number[] = [];
  const sessionReadMs: number[] = [];
  const patchSizes: number[] = [];
  let patchJournalBytes = 0;
  let snapshotApplyBytes = 0;
  let patchesWritten = 0;
  let pagesApplied = 0;
  let framesCaptured = 0;
  let commitsCaptured = 0;
  let chainResets = 0;
  let checkpoints = 0;
  let prunedPatches = 0;
  let stagedPages = new Map<number, Buffer>();
  let stagedDbSize = state.db_size;
  let stagedCommits = 0;
  let stagedFrames = 0;

  const flushPatch = (skipApply = false): boolean => {
    if (stagedPages.size === 0 && stagedDbSize === state.db_size) return false;
    if (stagedPages.size === 0) return false;
    const seq = state.seq + 1;
    const buf = encodeDeltaSegment(pageSize, stagedDbSize, stagedPages);
    const file = path.join(patchesDir, patchFileName(seq));
    const tmp = `${file}.tmp-${process.pid}`;
    fs.writeFileSync(tmp, buf);
    fsyncPath(tmp);
    fs.renameSync(tmp, file);
    fsyncDir(patchesDir);
    patchesWritten++;
    patchJournalBytes += buf.length;
    patchSizes.push(buf.length);
    pagesApplied += stagedPages.size;
    if (!skipApply) {
      const applied = applyPagesToSnapshot(snapshotPath, stagedDbSize, stagedPages, pageSize);
      snapshotApplyBytes += applied.applyBytes;
      const nextState: SnapshotState = {
        seq,
        db_size: stagedDbSize,
        page_size: pageSize,
        updated_at: new Date().toISOString(),
      };
      metadataBytes += writeAtomicJson(statePath, nextState);
      Object.assign(state, nextState);
      prunedPatches += pruneAppliedPatches(patchesDir, state.seq, 1);
    } else {
      // Simulate a crash after the patch-ahead journal write, before snapshot apply/state advance.
      metadataBytes += 0;
    }
    stagedPages = new Map();
    stagedCommits = 0;
    stagedFrames = 0;
    return true;
  };

  const captureAvailable = (): void => {
    const maxPages = Math.max(1, spec.maxDeltaPages);
    const maxBytes = Math.max(pageSize, Math.min(spec.maxDeltaBytes, spec.localLimitMb * 1024 * 1024));
    for (let iter = 0; iter < 16; iter++) {
      const remainingPages = Math.max(1, maxPages - stagedPages.size);
      const remainingBytes = Math.max(pageSize, maxBytes - stagedPages.size * pageSize);
      const res = captureWalChanges(walPath, walState, { maxPages: remainingPages, maxBytes: remainingBytes });
      walState = res.state;
      if (res.chainReset) chainResets++;
      if (res.pages.size === 0 && res.dbSizeBytes === 0 && res.commits === 0) break;
      for (const [pgno, page] of res.pages) stagedPages.set(pgno, page);
      stagedCommits += res.commits;
      stagedFrames += res.frames;
      framesCaptured += res.frames;
      commitsCaptured += res.commits;
      if (res.dbSizeBytes > 0) stagedDbSize = res.dbSizeBytes;
      if (stagedPages.size >= maxPages || stagedPages.size * pageSize >= maxBytes) {
        flushPatch(false);
      }
    }
  };

  const tLoop = performance.now();
  for (let r = 0; r < spec.rounds; r++) {
    const tw = performance.now();
    for (let w = 0; w < spec.waves; w++) {
      const groupOffset = r * spec.waves + w;
      await Promise.all(
        roundTurns(groupOffset, spec.waves, spec.turns).map(({ sessionId, turn }) =>
          db.write(turnTx(r * 10 + w, sessionId, turn, 10_000 + groupOffset * 1000 + turn * 10)),
        ),
      );
    }
    await db.flush();
    roundWriteMs.push(performance.now() - tw);
    for (let q = 0; q < 3; q++) {
      const tq = performance.now();
      await db.read((tx) => tx.all("SELECT id, agent, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20"));
      historyReadMs.push(performance.now() - tq);
      const tq2 = performance.now();
      await db.read((tx) =>
        tx.all(
          "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50",
          ((r * 3 + q) % 8) + 1,
        ),
      );
      sessionReadMs.push(performance.now() - tq2);
    }
    await sleep(spec.flushWaitMs);
    // Timed window: capture committed WAL frames and apply them as one page patch to the PVC snapshot.
    const isLast = r === spec.rounds - 1;
    if (isLast && spec.leaveLastPending) {
      captureAvailable();
      if (stagedPages.size > 0) flushPatch(true);
    } else {
      captureAvailable();
      flushPatch(false);
    }
    if ((r + 1) % 16 === 0 && !(r === spec.rounds - 1 && spec.leaveLastPending)) {
      await db.checkpoint("TRUNCATE");
      checkpoints++;
    }
    roundLoopMs.push(performance.now() - tw);
  }
  const loopMs = performance.now() - tLoop;
  const gs = db.stats();
  await db.close();

  const tree = treeStats(durableDir);
  const snapshotBytes = fs.statSync(snapshotPath).size;
  const durableWorkloadBytes = patchJournalBytes + snapshotApplyBytes + metadataBytes - 0;
  const durableTotalBytes = seedInfo.bytes + durableWorkloadBytes;
  const logicalTotal = seedInfo.bytes + stats.logical_bytes;
  const patchesRetained = listPatchFiles(patchesDir);
  return {
    scenario: spec.name,
    kind: "snapshot_apply",
    policy_note:
      "materialized SQLite snapshot on PVC + patch-ahead journal; page deltas applied in place (pwrite+fsync), no shard rebuild, no compaction",
    workload: stats,
    setup: {
      seed_db_bytes: seedInfo.bytes,
      base_snapshot_bytes: seedInfo.bytes,
      page_size: pageSize,
    },
    leave_last_pending: !!spec.leaveLastPending,
    loop_ms: round(loopMs),
    close_ms: 0,
    round_write_ms_mean: round(roundWriteMs.reduce((a, b) => a + b, 0) / Math.max(1, roundWriteMs.length)),
    round_loop_ms_mean: round(roundLoopMs.reduce((a, b) => a + b, 0) / Math.max(1, roundLoopMs.length)),
    history_reads: {
      recent_sessions: summarize(historyReadMs),
      session_last50_messages: summarize(sessionReadMs),
    },
    durable_bytes_total: durableTotalBytes,
    durable_bytes_workload: durableWorkloadBytes,
    write_amplification_vs_logical: round(durableTotalBytes / Math.max(1, logicalTotal)),
    workload_write_amp_vs_logical: round(durableWorkloadBytes / Math.max(1, stats.logical_bytes)),
    patch_journal_bytes: patchJournalBytes,
    snapshot_apply_bytes: snapshotApplyBytes,
    metadata_bytes: metadataBytes,
    patches_written: patchesWritten,
    patches_retained: patchesRetained.length,
    pages_applied: pagesApplied,
    wal_frames_captured: framesCaptured,
    captured_commits: commitsCaptured,
    page_coalescing: round(framesCaptured / Math.max(1, pagesApplied)),
    checkpoints,
    chain_resets: chainResets,
    pruned_patches: prunedPatches,
    group_commit: gs,
    snapshot: {
      file: "snapshot.db",
      bytes: snapshotBytes,
      state_seq: state.seq,
      db_size: state.db_size,
    },
    durable_tree: tree,
  };
}

const RECENT_SESSIONS_SQL =
  "SELECT id, agent, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20";
const SESSION_LAST50_SQL =
  "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50";

function compactRuntimeSummary(summary: any): any {
  return {
    db_path: summary.db_path,
    boot_id: summary.boot_id,
    ops: summary.ops,
    bottlenecks: summary.bottlenecks,
    cold_start: summary.cold_start,
    query_plans: summary.query_plans,
    history_reads: summary.history_reads,
    root_causes: summary.root_causes,
  };
}

async function runSnapshotApplyDriverScenario(args: Args, spec: ScenarioSpec): Promise<any> {
  const scenarioRoot = path.join(args.root, spec.name);
  const durableDir = path.join(scenarioRoot, "durable");
  const localDir = path.join(args.localRoot, spec.name);
  removeDir(scenarioRoot);
  removeDir(localDir);
  fs.mkdirSync(localDir, { recursive: true });

  const seedPath = path.join(localDir, "seed.db");
  const seedInfo = await makeSeedDb(seedPath);
  const localPath = path.join(localDir, "hot.db");
  copySeed(seedPath, localPath);

  const runtimeOpsPath = path.join(localDir, "runtime-ops.db");
  const runtimeExportPath = path.join(scenarioRoot, "runtime-ops-summary.json");
  const db = await openSnapshotApplyDatabase({
    localPath,
    durableDir,
    fastLocalPath: true,
    policy: {
      group_commit_window_ms: spec.windowMs,
      group_commit_max_batch: spec.maxBatch,
      delta_flush_interval_ms: spec.deltaFlushMs,
      max_delta_pages: spec.maxDeltaPages,
      max_delta_bytes: spec.maxDeltaBytes,
      local_storage_limit_bytes: spec.localLimitMb * 1024 * 1024,
    },
    autoStart: true,
    tickIntervalMs: 20,
    foreignKeys: true,
    runtimeOps: {
      dbPath: runtimeOpsPath,
      exportPath: runtimeExportPath,
      dbName: "hot.db",
      traceId: `run-${spec.name}`,
    },
  });

  const pageSize = db.pageSize;
  const stats = workloadStats(spec.rounds, spec.waves, spec.turns);
  const roundWriteMs: number[] = [];
  const roundLoopMs: number[] = [];
  const historyReadMs: number[] = [];
  const sessionReadMs: number[] = [];
  const tLoop = performance.now();

  for (let r = 0; r < spec.rounds; r++) {
    const tw = performance.now();
    for (let w = 0; w < spec.waves; w++) {
      const groupOffset = r * spec.waves + w;
      await Promise.all(
        roundTurns(groupOffset, spec.waves, spec.turns).map(({ sessionId, turn }) =>
          db.write(turnTx(r * 10 + w, sessionId, turn, 10_000 + groupOffset * 1000 + turn * 10), {
            phase: "steady",
            op_group: "turn_write",
            op_name: "turn_write",
          }),
        ),
      );
    }
    await db.flush();
    roundWriteMs.push(performance.now() - tw);
    for (let q = 0; q < 3; q++) {
      const tq = performance.now();
      await db.read((tx) => tx.all(RECENT_SESSIONS_SQL), {
        phase: "steady",
        op_group: "history_read",
        op_name: "query_recent_sessions",
        sql_text: RECENT_SESSIONS_SQL,
      });
      historyReadMs.push(performance.now() - tq);
      const tq2 = performance.now();
      await db.read(
        (tx) => tx.all(SESSION_LAST50_SQL, ((r * 3 + q) % 8) + 1),
        {
          phase: "steady",
          op_group: "history_read",
          op_name: "query_session_last50",
          sql_text: SESSION_LAST50_SQL,
        },
      );
      sessionReadMs.push(performance.now() - tq2);
    }
    roundLoopMs.push(performance.now() - tw);
  }
  const loopMs = performance.now() - tLoop;

  let savedSnapshot = "";
  let savedState = "";
  if (spec.leaveLastPending) {
    // Save the pre-commit durable image, then commit one extra turn and flush a patch.
    savedSnapshot = path.join(scenarioRoot, "prepending-snapshot.db");
    savedState = path.join(scenarioRoot, "prepending-state.json");
    fs.copyFileSync(db.snapshotPath, savedSnapshot);
    fs.copyFileSync(db.statePath, savedState);
    await db.write(turnTx(9000, 1, 0, 900_000), {
      phase: "steady",
      op_group: "turn_write",
      op_name: "turn_write",
    });
    await db.flush();
  }

  const liveStats = db.stats();
  const restoreInfo = { ...db.restoreInfo };
  const runtimeSummary = db.runtimeOpsSummary();
  await db.close();

  if (spec.leaveLastPending) {
    // Simulate a crash after the patch-ahead journal write but before apply/state advance.
    fs.copyFileSync(savedSnapshot, db.snapshotPath);
    fs.copyFileSync(savedState, db.statePath);
  }

  const state = JSON.parse(fs.readFileSync(db.statePath, "utf8"));
  const tree = treeStats(durableDir);
  const snapshotBytes = fs.statSync(db.snapshotPath).size;
  const counters = liveStats.counters;
  const durableWorkloadBytes =
    counters.patchJournalBytes + counters.snapshotApplyBytes + counters.metadataBytes;
  const durableTotalBytes = seedInfo.bytes + durableWorkloadBytes;
  const logicalTotal = seedInfo.bytes + stats.logical_bytes;

  return {
    scenario: spec.name,
    kind: "snapshot_apply_driver",
    policy_note:
      "SnapshotApplyDatabase strategy: local hot WAL + patch-ahead journal + in-place pwrite to durable snapshot.db; no shard rebuild, no compaction; runtime_ops table recorded in driver",
    workload: stats,
    setup: {
      seed_db_bytes: seedInfo.bytes,
      page_size: pageSize,
      runtime_ops_db: runtimeOpsPath,
    },
    leave_last_pending: !!spec.leaveLastPending,
    loop_ms: round(loopMs),
    round_write_ms_mean: round(roundWriteMs.reduce((a, b) => a + b, 0) / Math.max(1, roundWriteMs.length)),
    round_loop_ms_mean: round(roundLoopMs.reduce((a, b) => a + b, 0) / Math.max(1, roundLoopMs.length)),
    history_reads: {
      recent_sessions: summarize(historyReadMs),
      session_last50_messages: summarize(sessionReadMs),
    },
    durable_bytes_total: durableTotalBytes,
    durable_bytes_workload: durableWorkloadBytes,
    write_amplification_vs_logical: round(durableTotalBytes / Math.max(1, logicalTotal)),
    workload_write_amp_vs_logical: round(durableWorkloadBytes / Math.max(1, stats.logical_bytes)),
    patch_journal_bytes: counters.patchJournalBytes,
    snapshot_apply_bytes: counters.snapshotApplyBytes,
    metadata_bytes: counters.metadataBytes,
    patches_written: counters.patchesWritten,
    patches_retained: listPatchFiles(path.join(durableDir, "patches")).length,
    pages_applied: counters.pagesApplied,
    wal_frames_captured: counters.walFramesCaptured,
    captured_commits: counters.capturedCommits,
    page_coalescing: round(counters.walFramesCaptured / Math.max(1, counters.pagesApplied)),
    checkpoints: counters.checkpoints,
    chain_resets: counters.chainResets,
    pruned_patches: counters.prunedPatches,
    group_commit: liveStats.groupCommit,
    restore_info: restoreInfo,
    snapshot: {
      file: "snapshot.db",
      bytes: snapshotBytes,
      state_seq: state.seq,
      db_size: state.db_size,
      pending_patch: spec.leaveLastPending
        ? listPatchFiles(path.join(durableDir, "patches")).map((f) => f.seq)
        : [],
    },
    runtime_ops: compactRuntimeSummary(runtimeSummary),
    runtime_ops_export: runtimeExportPath,
    durable_tree: tree,
  };
}

async function restoreSnapshotApplyDriverChild(args: Args): Promise<any> {
  const t0 = performance.now();
  const localPath = args.localPath;
  fs.mkdirSync(path.dirname(localPath), { recursive: true });
  for (const suffix of ["", "-wal", "-shm", "-journal"]) {
    try {
      fs.rmSync(localPath + suffix, { force: true });
    } catch {
      // ignore
    }
  }
  const runtimeOpsPath = path.join(path.dirname(localPath), "runtime-ops.db");
  const runtimeExportPath = path.resolve(args.durableDir, "..", "runtime-ops-cold-summary.json");
  const db = await openSnapshotApplyDatabase({
    localPath,
    durableDir: args.durableDir,
    fastLocalPath: true,
    autoStart: false,
    runtimeOps: {
      dbPath: runtimeOpsPath,
      exportPath: runtimeExportPath,
      dbName: "hot.db",
      traceId: "cold-restore",
    },
  });
  const restoreInfo = { ...db.restoreInfo };
  const valsRecent: number[] = [];
  const valsMsgs: number[] = [];
  let recentRows = 0;
  let msgRows = 0;
  try {
    for (let i = 0; i < 20; i++) {
      const phase = i < 5 ? "cold_start" : "warm";
      let tq = performance.now();
      const recent = await db.read((tx) => tx.all(RECENT_SESSIONS_SQL), {
        phase,
        op_group: "history_read",
        op_name: "query_recent_sessions",
        sql_text: RECENT_SESSIONS_SQL,
      });
      recentRows = (recent as any[]).length;
      valsRecent.push(performance.now() - tq);
      tq = performance.now();
      const msgs = await db.read(
        (tx) => tx.all(SESSION_LAST50_SQL, (i % 8) + 1),
        {
          phase,
          op_group: "history_read",
          op_name: "query_session_last50",
          sql_text: SESSION_LAST50_SQL,
        },
      );
      msgRows = (msgs as any[]).length;
      valsMsgs.push(performance.now() - tq);
    }
    const sessions = Number(
      ((await db.read((tx) => tx.get("SELECT COUNT(*) AS n FROM sessions"), {
        phase: "warm",
        op_group: "history_read",
        op_name: "count_sessions",
        sql_text: "SELECT COUNT(*) AS n FROM sessions",
      })) as any)?.n ?? 0,
    );
    const messages = Number(
      ((await db.read((tx) => tx.get("SELECT COUNT(*) AS n FROM messages"), {
        phase: "warm",
        op_group: "history_read",
        op_name: "count_messages",
        sql_text: "SELECT COUNT(*) AS n FROM messages",
      })) as any)?.n ?? 0,
    );
    const integrityRow = db.db.driver.prepare("PRAGMA integrity_check").get() as any;
    const integrity = String(Object.values(integrityRow ?? {})[0] ?? "");
    const runtimeSummary = db.runtimeOpsSummary();
    const coldRoot = runtimeSummary.root_causes.filter(
      (r) => r.phase === "cold_start" || r.op_name === "cold_start",
    );
    const warmRoot = runtimeSummary.root_causes.filter((r) => r.phase === "warm");
    await db.close();
    return {
      mode: "restore-snapshot-apply-driver",
      duplicate_of: "snapshot-apply-driver",
      restore: restoreInfo,
      bytes_read: restoreInfo.bytes,
      total_ms: round(performance.now() - t0),
      sessions,
      messages,
      messages_returned_in_query: msgRows,
      recent_sessions_returned: recentRows,
      integrity,
      queries: {
        recent_sessions: summarize(valsRecent),
        session_last50_messages: summarize(valsMsgs),
      },
      runtime_ops: compactRuntimeSummary(runtimeSummary),
      runtime_ops_root_causes: { cold_start: coldRoot, warm: warmRoot },
      runtime_ops_export: runtimeExportPath,
    };
  } catch (e) {
    await db.close().catch(() => undefined);
    throw e;
  }
}

function restoreSnapshotApplyChild(args: Args): any {
  const t0 = performance.now();
  const recovery = recoverSnapshotApply(args.durableDir);
  const snapshotPath = path.join(args.durableDir, "snapshot.db");
  const localPath = args.localPath;
  fs.mkdirSync(path.dirname(localPath), { recursive: true });
  for (const suffix of ["", "-wal", "-shm", "-journal"]) {
    try {
      fs.rmSync(localPath + suffix, { force: true });
    } catch {
      // ignore
    }
  }
  const tCopy = performance.now();
  fs.copyFileSync(snapshotPath, localPath);
  fsyncPath(localPath);
  const copyMs = performance.now() - tCopy;
  const tOpen = performance.now();
  const db = new DatabaseSync(localPath, { readOnly: true });
  let integrity = "";
  let sessions = 0;
  let messages = 0;
  let queries: any = null;
  try {
    integrity = String(Object.values(db.prepare("PRAGMA integrity_check").get() as any)[0]);
    sessions = Number((db.prepare("SELECT COUNT(*) AS n FROM sessions").get() as any).n);
    messages = Number((db.prepare("SELECT COUNT(*) AS n FROM messages").get() as any).n);
    const cache = new Map<string, any>();
    queries = measureOpenClawQueries((sql, ...params) => {
      let st = cache.get(sql);
      if (!st) {
        st = db.prepare(sql);
        cache.set(sql, st);
      }
      return st.all(...params);
    });
  } finally {
    db.close();
  }
  const openMs = performance.now() - tOpen;
  return {
    mode: "restore-snapshot-apply",
    duplicate_of: "snapshot-apply",
    recovered_patches: recovery.recovered_patches,
    recovered_pages: recovery.recovered_pages,
    recovered_bytes: recovery.recovered_bytes,
    recovery_ms: round(recovery.recovery_ms),
    bytes_read: fs.statSync(snapshotPath).size,
    copy_ms: round(copyMs),
    open_check_ms: round(openMs),
    total_ms: round(performance.now() - t0),
    sessions,
    messages,
    integrity,
    queries,
    state: recovery.state,
  };
}

// ---------------------------------------------------------------------------
// Raw SQLite operation-level microbench on the cross-node NFS PVC

interface RawConfig {
  name: string;
  where: "nfs" | "local";
  journalMode: "DELETE" | "PERSIST" | "WAL";
  synchronous: "FULL" | "NORMAL";
  lockingMode?: "EXCLUSIVE";
}

interface SampleStats {
  count: number;
  total_ms: number;
  mean_ms: number;
  p50_ms: number;
  p95_ms: number;
  max_ms: number;
  rate_per_sec: number;
}

function summarize(values: number[]): SampleStats {
  const total = values.reduce((a, b) => a + b, 0);
  return {
    count: values.length,
    total_ms: round(total),
    mean_ms: round(total / Math.max(1, values.length), 3),
    p50_ms: round(percentile(values, 0.5), 3),
    p95_ms: round(percentile(values, 0.95), 3),
    max_ms: round(Math.max(...values), 3),
    rate_per_sec: round(1000 / Math.max(1e-6, total / Math.max(1, values.length))),
  };
}

function openRawDb(dbPath: string, cfg: RawConfig): any {
  const db = new DatabaseSync(dbPath);
  db.exec("PRAGMA busy_timeout = 30000;");
  db.exec("PRAGMA cache_size = -16384;");
  db.exec("PRAGMA temp_store = MEMORY;");
  const row = db.prepare(`PRAGMA journal_mode = ${cfg.journalMode};`).get() as any;
  const actual = String(Object.values(row ?? {})[0] ?? "").toLowerCase();
  if (actual !== cfg.journalMode.toLowerCase()) {
    throw new Error(`${cfg.name}: requested journal_mode=${cfg.journalMode}, kept ${actual}`);
  }
  if (cfg.lockingMode) db.exec(`PRAGMA locking_mode = ${cfg.lockingMode};`);
  db.exec(`PRAGMA synchronous = ${cfg.synchronous};`);
  return db;
}

function rawSqliteScenario(args: Args, cfg: RawConfig): any {
  const baseDir = cfg.where === "nfs" ? path.join(args.root, "raw_sqlite_nfs", cfg.name) : path.join(args.localRoot, "raw_sqlite_nfs", cfg.name);
  removeDir(baseDir);
  fs.mkdirSync(baseDir, { recursive: true });
  const dbPath = path.join(baseDir, "raw.db");
  const tOpen0 = performance.now();
  const db = openRawDb(dbPath, cfg);
  const openMs = performance.now() - tOpen0;

  const results: Record<string, any> = {};
  const runTimed = (n: number, fn: (i: number) => void): SampleStats => {
    const values: number[] = [];
    for (let i = 0; i < n; i++) {
      const t0 = performance.now();
      fn(i);
      values.push(performance.now() - t0);
    }
    return summarize(values);
  };

  // Schema + initial OpenClaw-shaped baseline (outside op timings).
  let seedMs = 0;
  try {
    const tSeed = performance.now();
    db.exec(SCHEMA);
    db.exec("BEGIN IMMEDIATE");
    const insS = db.prepare("INSERT INTO sessions(id, agent, updated_at, summary) VALUES(?, ?, ?, ?)");
    for (let i = 1; i <= BASELINE_SESSIONS; i++) {
      insS.run(i, `agent-${i % 8}`, 1000 + i, sessionSummaries[i % sessionSummaries.length]);
    }
    const insM = db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)");
    for (let m = 1; m <= BASELINE_MESSAGES; m++) {
      insM.run((m % 48) + 1, 2000 + m, m % 2 === 0 ? "user" : "assistant", baselineMessages[m % baselineMessages.length]);
    }
    db.exec("COMMIT");
    seedMs = performance.now() - tSeed;

    const insSingle = db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)");
    results.insert_single_row_autocommit = runTimed(100, (i) => {
      insSingle.run((i % 48) + 1, 100_000 + i, "user", roundMessageText(0, 0, i % 3));
    });

    const batchMs: number[] = [];
    const insBatch = db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)");
    for (let b = 0; b < 10; b++) {
      const t0 = performance.now();
      db.exec("BEGIN IMMEDIATE");
      for (let i = 0; i < 100; i++) {
        insBatch.run(((b * 100 + i) % 48) + 1, 110_000 + b * 100 + i, "assistant", roundMessageText(1, b, i % 3));
      }
      db.exec("COMMIT");
      batchMs.push(performance.now() - t0);
    }
    const batchTotal = batchMs.reduce((a, b) => a + b, 0);
    results.insert_batch_100_per_txn = {
      ...summarize(batchMs),
      rows: 1000,
      rows_per_sec: round(1000 / (batchTotal / 1000)),
    };

    const upd = db.prepare("UPDATE sessions SET updated_at = ?, summary = ? WHERE id = ?");
    results.update_session_autocommit = runTimed(50, (i) => {
      upd.run(120_000 + i, sessionSummaries[i % sessionSummaries.length], (i % BASELINE_SESSIONS) + 1);
    });

    const turnMs: number[] = [];
    const insTurn = db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)");
    const updTurn = db.prepare("UPDATE sessions SET updated_at = ?, summary = ? WHERE id = ?");
    for (let t = 0; t < 50; t++) {
      const t0 = performance.now();
      db.exec("BEGIN IMMEDIATE");
      for (let k = 0; k < MESSAGES_PER_TURN; k++) {
        insTurn.run((t % 8) + 1, 130_000 + t * 10 + k, k % 2 === 0 ? "user" : "assistant", roundMessageText(2, t, k));
      }
      updTurn.run(130_009 + t * 10, sessionSummaries[t % sessionSummaries.length], (t % 8) + 1);
      db.exec("COMMIT");
      turnMs.push(performance.now() - t0);
    }
    results.openclaw_turn_tx = summarize(turnMs);

    const recentStmt = db.prepare(
      "SELECT id, agent, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20",
    );
    results.query_recent_sessions = (() => {
      let rows = 0;
      const st = runTimed(100, () => {
        rows = (recentStmt.all() as any[]).length;
      });
      return { ...st, rows_returned: rows };
    })();

    const msgStmt = db.prepare(
      "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50",
    );
    results.query_session_last50_messages = (() => {
      let rows = 0;
      const st = runTimed(100, (i) => {
        rows = (msgStmt.all((i % 48) + 1) as any[]).length;
      });
      return { ...st, rows_returned: rows };
    })();

    const delMsg = db.prepare("DELETE FROM messages WHERE session_id = ?");
    const delSess = db.prepare("DELETE FROM sessions WHERE id = ?");
    const delMs: number[] = [];
    for (let d = 0; d < 10; d++) {
      const t0 = performance.now();
      db.exec("BEGIN IMMEDIATE");
      delMsg.run(200 + d);
      delSess.run(200 + d);
      db.exec("COMMIT");
      delMs.push(performance.now() - t0);
    }
    results.delete_session_tx = summarize(delMs);

    // Startup path on a fresh connection with an empty SQLite page cache.
    db.close();
    const tColdOpen = performance.now();
    const db2 = openRawDb(dbPath, cfg);
    const coldOpenMs = performance.now() - tColdOpen;

    const tColdRecent = performance.now();
    db2.prepare("SELECT id, agent, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20").all();
    const coldRecentMs = performance.now() - tColdRecent;

    const tColdMessages = performance.now();
    db2
      .prepare("SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50")
      .all(1);
    const coldMessagesMs = performance.now() - tColdMessages;

    const tQuick = performance.now();
    const qc = db2.prepare("PRAGMA quick_check").get() as any;
    const quickCheckMs = performance.now() - tQuick;

    const tIntegrity = performance.now();
    const ic = db2.prepare("PRAGMA integrity_check").get() as any;
    const integrityMs = performance.now() - tIntegrity;
    const sessions = Number((db2.prepare("SELECT COUNT(*) AS n FROM sessions").get() as any).n);
    const messages = Number((db2.prepare("SELECT COUNT(*) AS n FROM messages").get() as any).n);
    db2.close();

    return {
      scenario: "raw_sqlite_nfs_ops",
      config: cfg.name,
      where: cfg.where,
      db_path: dbPath,
      pragmas: {
        journal_mode: cfg.journalMode,
        synchronous: cfg.synchronous,
        locking_mode: cfg.lockingMode || "NORMAL",
        cache_size_kib: 16384,
      },
      open_ms: round(openMs),
      seed_ms: round(seedMs),
      seed_db_bytes: fs.existsSync(dbPath) ? fs.statSync(dbPath).size : 0,
      ops: results,
      cold_open_ms: round(coldOpenMs),
      cold_recent_sessions_ms: round(coldRecentMs),
      cold_session_last50_messages_ms: round(coldMessagesMs),
      quick_check_ms: round(quickCheckMs),
      cold_open_quick_check_first_read_ms: round(coldOpenMs + coldRecentMs + coldMessagesMs + quickCheckMs),
      integrity_check_ms: round(integrityMs),
      quick_check: String(Object.values(qc ?? {})[0]),
      integrity_check: String(Object.values(ic ?? {})[0]),
      sessions,
      messages,
    };
  } finally {
    try {
      db.close();
    } catch {
      // already closed
    }
  }
}

function runRawSqliteSuite(args: Args): any {
  const configs: RawConfig[] = [
    { name: "nfs_delete_full", where: "nfs", journalMode: "DELETE", synchronous: "FULL" },
    { name: "nfs_persist_full", where: "nfs", journalMode: "PERSIST", synchronous: "FULL" },
    {
      name: "nfs_persist_full_exclusive",
      where: "nfs",
      journalMode: "PERSIST",
      synchronous: "FULL",
      lockingMode: "EXCLUSIVE",
    },
    { name: "nfs_wal_normal", where: "nfs", journalMode: "WAL", synchronous: "NORMAL" },
    { name: "local_wal_normal", where: "local", journalMode: "WAL", synchronous: "NORMAL" },
  ];
  const out: Record<string, any> = {};
  for (const cfg of configs) {
    process.stderr.write(`[dsvfs-lab] raw sqlite ops: ${cfg.name}...\n`);
    try {
      out[cfg.name] = rawSqliteScenario(args, cfg);
    } catch (e: any) {
      out[cfg.name] = { scenario: "raw_sqlite_nfs_ops", config: cfg.name, error: `${e?.code || e?.name || "Error"}: ${e?.message || e}` };
    }
  }
  return {
    kind: "raw_sqlite_ops_crossnode_nfs",
    note:
      "Stock node:sqlite DatabaseSync on the cross-node NFS PVC (or emptyDir local reference). OpenClaw schema and baseline; operations are separate autocommit/tx samples.",
    configs: out,
  };
}

// Add OpenClaw query timings after cold restore (works on both restore modes).
function measureOpenClawQueries(query: (sql: string, ...params: any[]) => any[]): any {
  const valsRecent: number[] = [];
  const valsMsgs: number[] = [];
  let recentRows = 0;
  let msgRows = 0;
  for (let i = 0; i < 20; i++) {
    let t0 = performance.now();
    recentRows = query("SELECT id, agent, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20").length;
    valsRecent.push(performance.now() - t0);
    t0 = performance.now();
    msgRows = query("SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50", (i % 8) + 1).length;
    valsMsgs.push(performance.now() - t0);
  }
  return {
    recent_sessions: { ...summarize(valsRecent), rows_returned: recentRows },
    session_last50_messages: { ...summarize(valsMsgs), rows_returned: msgRows },
  };
}

// ---------------------------------------------------------------------------
// Orchestrator

function childArgs(args: Args, spec: ScenarioSpec): string[] {
  return [
    SELF_PATH,
    "--mode", "scenario",
    "--root", args.root,
    "--local-root", args.localRoot,
    "--scenario", spec.name,
    "--rounds", String(spec.rounds),
    "--waves", String(spec.waves),
    "--turns", String(spec.turns),
    "--window-ms", String(spec.windowMs),
    "--max-batch", String(spec.maxBatch),
    "--delta-flush-ms", String(spec.deltaFlushMs),
    "--max-delta-pages", String(spec.maxDeltaPages),
    "--max-delta-bytes", String(spec.maxDeltaBytes),
    "--compact-deltas", String(spec.compactDeltas),
    "--compact-bytes", String(spec.compactBytes),
    "--local-limit-mb", String(spec.localLimitMb),
    "--adaptive", spec.adaptive ? "1" : "0",
    "--flush-wait-ms", String(spec.flushWaitMs),
  ];
}

function spawnScenario(args: Args, spec: ScenarioSpec): any {
  const res = spawnSync(process.execPath, childArgs(args, spec), {
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
  });
  if (res.status !== 0) {
    throw new Error(
      `scenario ${spec.name} failed (status=${res.status}):\n${res.stderr || res.stdout}`,
    );
  }
  const parsed = readMarker(res.stdout || "");
  if (!parsed) throw new Error(`scenario ${spec.name}: no JSON marker\n${res.stdout}\n${res.stderr}`);
  return parsed;
}

function spawnRestore(
  args: Args,
  mode:
    | "restore-delta"
    | "restore-baseline"
    | "restore-snapshot-apply"
    | "restore-snapshot-apply-driver",
  opts: {
  durableDir?: string;
  localPath: string;
  snapshotPath?: string;
}): { result: any; processWallMs: number } {
  const argv = [
    SELF_PATH,
    "--mode", mode,
    "--local-path", opts.localPath,
  ];
  if (opts.durableDir) argv.push("--durable-dir", opts.durableDir);
  if (opts.snapshotPath) argv.push("--snapshot-path", opts.snapshotPath);
  const t0 = performance.now();
  const res = spawnSync(process.execPath, argv, {
    encoding: "utf8",
    maxBuffer: 32 * 1024 * 1024,
  });
  const processWallMs = performance.now() - t0;
  if (res.status !== 0) {
    throw new Error(`restore ${mode} failed (status=${res.status}):\n${res.stderr || res.stdout}`);
  }
  const parsed = readMarker(res.stdout || "");
  if (!parsed) throw new Error(`restore ${mode}: no JSON marker\n${res.stdout}\n${res.stderr}`);
  return { result: parsed, processWallMs: round(processWallMs) };
}

async function runAll(args: Args): Promise<any> {
  const specs = scenarioSpecs(args);
  const env = envInfo(args.root, args.localRoot);
  const results: Record<string, any> = {};
  const rawOps = runRawSqliteSuite(args);
  for (const spec of specs) {
    process.stderr.write(`[dsvfs-lab] running ${spec.name} (rounds=${spec.rounds}, waves=${spec.waves}, turns=${spec.turns})...\n`);
    const res = spawnScenario(args, spec);
    results[spec.name] = res;

    // Cold start in a fresh process with an empty local hot directory.
    const localCold = path.join(args.localRoot, `${spec.name}-cold`, "hot.db");
    if (spec.kind === "baseline") {
      const snap = res.latest_snapshot.file as string;
      const cold = spawnRestore(args, "restore-baseline", {
        localPath: localCold,
        snapshotPath: snap,
      });
      results[spec.name].cold_start = {
        ...cold.result,
        process_wall_ms: cold.processWallMs,
        expected: expectedCounts(spec.rounds, spec.waves, spec.turns),
      };
    } else if (spec.kind === "snapshot_apply") {
      const durableDir = path.join(args.root, spec.name, "durable");
      const cold = spawnRestore(args, "restore-snapshot-apply", {
        localPath: localCold,
        durableDir,
      });
      results[spec.name].cold_start = {
        ...cold.result,
        process_wall_ms: cold.processWallMs,
        expected: expectedCounts(spec.rounds, spec.waves, spec.turns),
      };
    } else if (spec.kind === "snapshot_apply_driver") {
      const durableDir = path.join(args.root, spec.name, "durable");
      const cold = spawnRestore(args, "restore-snapshot-apply-driver", {
        localPath: localCold,
        durableDir,
      });
      const expected = expectedCounts(spec.rounds, spec.waves, spec.turns);
      if (spec.leaveLastPending) expected.messages += MESSAGES_PER_TURN;
      results[spec.name].cold_start = {
        ...cold.result,
        process_wall_ms: cold.processWallMs,
        expected,
      };
    } else {
      const durableDir = path.join(args.root, spec.name, "durable");
      const cold = spawnRestore(args, "restore-delta", {
        localPath: localCold,
        durableDir,
      });
      results[spec.name].cold_start = {
        ...cold.result,
        process_wall_ms: cold.processWallMs,
        expected: expectedCounts(spec.rounds, spec.waves, spec.turns),
      };
    }
  }
  return {
    schema: 1,
    kind: "openclaw-deltastream-k3s-crossnode-nfs",
    generated_at: new Date().toISOString(),
    env,
    workload_defaults: {
      rounds: args.rounds,
      waves_per_round: args.waves,
      turns_per_round: args.turns,
      delta_flush_interval_ms: args.deltaFlushMs,
      group_commit_window_ms: args.windowMs,
      local_limit_mb: args.localLimitMb,
      compact_delta_count: args.compactDeltas,
    },
    raw_sqlite_ops: rawOps,
    scenarios: results,
  };
}

// ---------------------------------------------------------------------------
// Main

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  if (args.mode === "all") {
    const result = await runAll(args);
    writeJson(args.out, result);
    process.stdout.write(`[dsvfs-lab] complete; wrote ${args.out || "stdout"}\n`);
    return;
  }
  if (args.mode === "scenario") {
    fs.mkdirSync(args.root, { recursive: true });
    fs.mkdirSync(args.localRoot, { recursive: true });
    const specs = scenarioSpecs(args);
    const spec = specs.find((s) => s.name === args.scenario) || {
      name: args.scenario,
      kind: "delta" as const,
      rounds: args.rounds,
      waves: args.waves,
      turns: args.turns,
      windowMs: args.windowMs,
      maxBatch: args.maxBatch,
      deltaFlushMs: args.deltaFlushMs,
      maxDeltaPages: args.maxDeltaPages,
      maxDeltaBytes: args.maxDeltaBytes,
      compactDeltas: args.compactDeltas,
      compactBytes: args.compactBytes,
      localLimitMb: args.localLimitMb,
      adaptive: args.adaptive,
      flushWaitMs: args.flushWaitMs,
    };
    const result =
      spec.kind === "baseline"
        ? await runBaselineScenario(args, spec)
        : spec.kind === "snapshot_apply"
          ? await runSnapshotApplyScenario(args, spec)
          : spec.kind === "snapshot_apply_driver"
            ? await runSnapshotApplyDriverScenario(args, spec)
            : await runDeltaScenario(args, spec);
    result.env = envInfo(args.root, args.localRoot);
    result.workload = result.workload;
    if (args.out) writeJson(args.out, result);
    printMarker(result);
    return;
  }
  if (args.mode === "restore-baseline") {
    const result = restoreBaseline(args);
    printMarker(result);
    return;
  }
  if (args.mode === "restore-delta") {
    const result = await restoreDelta(args);
    printMarker(result);
    return;
  }
  if (args.mode === "restore-snapshot-apply") {
    const result = restoreSnapshotApplyChild(args);
    printMarker(result);
    return;
  }
  if (args.mode === "restore-snapshot-apply-driver") {
    const result = await restoreSnapshotApplyDriverChild(args);
    printMarker(result);
    return;
  }
  throw new Error(`unknown mode: ${args.mode}`);
}

main().catch((error) => {
  process.stderr.write(`${error?.stack || error}\n`);
  process.exit(1);
});

// Keep the policy type import used in stricter TS configs.
void DEFAULT_POLICY;
