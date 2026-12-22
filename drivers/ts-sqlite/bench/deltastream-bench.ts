/**
 * DeltaStream benchmark: incremental group-commit + timed incremental sync
 * versus the previous local-hot + periodic full-snapshot design.
 *
 * Measures, on the same deterministic OpenClaw-shaped workload:
 *   - durable bytes written / write amplification (the main target)
 *   - delta upload count and metadata amplification
 *   - group-commit batching and page coalescing
 *   - full snapshot restore vs delta-stream restore
 *   - compaction cost vs cold-restore bytes saved
 *   - small local cache / cold-load strategies (reference simulation)
 *   - cold shard compression options (gzip / zstd / brotli)
 *
 * Run: node bench/deltastream-bench.ts [--out FILE]
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import zlib from "node:zlib";
import { performance } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";

import { GroupCommitDatabase } from "../src/group-commit.ts";
import { DeltaStreamDatabase, openDeltaStreamDatabase } from "../src/deltastream/delta-stream.ts";
import { readLatestManifest } from "../src/deltastream/durable.ts";
import { buildVirtualShardPlan } from "../src/deltastream/prefetch.ts";
import { BoundedPageCache, restoreDatabaseFromManifest } from "../src/deltastream/shard-store.ts";
import { DEFAULT_POLICY, type ShardHeat } from "../src/deltastream/types.ts";

const args = process.argv.slice(2);
function argValue(flag: string): string | null {
  const i = args.indexOf(flag);
  return i >= 0 && i + 1 < args.length ? args[i + 1] : null;
}

function removeDir(dir: string): void {
  try {
    fs.rmSync(dir, { recursive: true, force: true });
  } catch {
    // best effort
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

function fileSize(p: string): number {
  try {
    return fs.statSync(p).size;
  } catch {
    return 0;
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
    // ignore unsupported directory fsync (Windows)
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

// Deterministic PRNG so old/new scenarios drive identical workloads.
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

const WORDS = [
  "session",
  "tool",
  "assistant",
  "workspace",
  "compact",
  "memory",
  "snapshot",
  "replica",
  "container",
  "pod",
  "openclaw",
  "history",
  "message",
  "summary",
  "agent",
  "channel",
  "update",
  "storage",
  "local",
  "remote",
  "network",
  "buffer",
  "index",
  "checkpoint",
];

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
const ROUNDS = 5;
const TURNS_PER_ROUND = 8;
const MESSAGES_PER_TURN = 3;
/** Multiple group-commit transactions per delta/snapshot interval. */
const WAVES_PER_ROUND = 3;

const rng = mulberry32(20261222);
const baselineMessages: string[] = Array.from({ length: 24 }, () => makeText(rng, MESSAGE_BYTES));
const roundMessageText = (roundNo: number, turn: number, k: number): string => {
  const r = mulberry32(1000 + roundNo * 100 + turn * 10 + k);
  return makeText(r, 420);
};
const sessionSummaries: string[] = Array.from({ length: 16 }, () => makeText(rng, 360));

function populateBaseline(tx: any): void {
  const s = tx.prepare?.("INSERT INTO sessions(id, agent, updated_at, summary) VALUES(?, ?, ?, ?)") ?? null;
  const insSession = s || null;
  for (let i = 1; i <= BASELINE_SESSIONS; i++) {
    if (insSession) insSession.run(i, `agent-${i % 8}`, 1000 + i, sessionSummaries[i % sessionSummaries.length]);
    else tx.run("INSERT INTO sessions(id, agent, updated_at, summary) VALUES(?, ?, ?, ?)", i, `agent-${i % 8}`, 1000 + i, sessionSummaries[i % sessionSummaries.length]);
  }
  for (let m = 1; m <= BASELINE_MESSAGES; m++) {
    const content = baselineMessages[m % baselineMessages.length];
    tx.run(
      "INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)",
      (m % 48) + 1,
      2000 + m,
      m % 2 === 0 ? "user" : "assistant",
      content,
    );
  }
}

function roundTurns(roundNo: number): Array<{ sessionId: number; turn: number }> {
  return Array.from({ length: TURNS_PER_ROUND }, (_, turn) => ({
    sessionId: ((roundNo * TURNS_PER_ROUND + turn) % 8) + 1,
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

function logicalWorkloadBytes(): number {
  let bytes = 0;
  for (let r = 0; r < ROUNDS; r++) {
    for (let w = 0; w < WAVES_PER_ROUND; w++) {
      for (let t = 0; t < TURNS_PER_ROUND; t++) {
        for (let k = 0; k < MESSAGES_PER_TURN; k++) bytes += Buffer.byteLength(roundMessageText(r * 10 + w, t, k));
        bytes += Buffer.byteLength(sessionSummaries[(r + t + w) % sessionSummaries.length]);
      }
    }
  }
  return bytes;
}

async function runWave(
  write: (fn: (tx: any) => void) => Promise<any>,
  roundNo: number,
  wave: number,
  baseTs: number,
): Promise<number> {
  const t0 = performance.now();
  const groupOffset = roundNo * WAVES_PER_ROUND + wave;
  await Promise.all(
    roundTurns(groupOffset).map(({ sessionId, turn }) =>
      write(turnTx(roundNo * 10 + wave, sessionId, turn, baseTs + groupOffset * 1000 + turn * 10)),
    ),
  );
  return performance.now() - t0;
}

async function runInterval(
  write: (fn: (tx: any) => void) => Promise<any>,
  roundNo: number,
  baseTs: number,
): Promise<number> {
  let total = 0;
  for (let w = 0; w < WAVES_PER_ROUND; w++) {
    total += await runWave(write, roundNo, w, baseTs);
  }
  return total;
}

function makeDeferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((r) => (resolve = r));
  return { promise, resolve };
}

// ---------------------------------------------------------------------------
// Workload: previous local-hot + periodic full snapshot

async function runFullSnapshotScenario(root: string) {
  const dir = path.join(root, "full-snapshot");
  fs.mkdirSync(path.join(dir, "snapshots"), { recursive: true });
  const dbPath = path.join(dir, "hot.db");
  const snapDir = path.join(dir, "snapshots");
  const db = new GroupCommitDatabase(dbPath, {
    windowMs: 2,
    maxBatch: 64,
    pragmas: {
      journalMode: "WAL",
      synchronous: "NORMAL",
      extra: ["PRAGMA wal_autocheckpoint = 0;"],
    },
  });
  try {
    await db.write((tx) => {
      tx.exec(SCHEMA);
      populateBaseline(tx);
    });
    await db.flush();
    const logicalBytes = logicalWorkloadBytes();
    let snapshotBytes = 0;
    let snapshots = 0;
    const snapshotMs: number[] = [];
    const roundWriteMs: number[] = [];
    let lastSnapPath = "";
    for (let r = 0; r < ROUNDS; r++) {
      roundWriteMs.push(await runInterval((fn) => db.write(fn), r, 10_000));
      await db.flush();
      const t0 = performance.now();
      const tmp = path.join(snapDir, `.tmp-${r}.db`);
      const final = path.join(snapDir, `snapshot-${String(r).padStart(4, "0")}.db`);
      const reader = new DatabaseSync(dbPath, { readOnly: true });
      try {
        reader.exec("PRAGMA busy_timeout = 5000;");
        reader.prepare("VACUUM INTO ?").run(tmp);
      } finally {
        reader.close();
      }
      fsyncPath(tmp);
      fs.renameSync(tmp, final);
      fsyncDir(snapDir);
      snapshotMs.push(performance.now() - t0);
      snapshotBytes += fs.statSync(final).size;
      lastSnapPath = final;
      snapshots++;
    }

    // Restore = copy the latest snapshot to a fresh local file and open it.
    const restoreStart = performance.now();
    const restoredPath = path.join(dir, "restored.db");
    fs.copyFileSync(lastSnapPath, restoredPath);
    fsyncPath(restoredPath);
    const restored = new DatabaseSync(restoredPath);
    let integrity = "";
    let rows = 0;
    try {
      integrity = String(Object.values(restored.prepare("PRAGMA integrity_check").get() as any)[0]);
      rows = (restored.prepare("SELECT COUNT(*) AS n FROM messages").get() as any).n;
    } finally {
      restored.close();
    }
    const restoreMs = performance.now() - restoreStart;
    const lastSize = fs.statSync(lastSnapPath).size;
    const gs = db.stats();
    return {
      scenario: "local_hot_full_snapshot",
      baseline_db_bytes: lastSize,
      snapshot_interval: "one full snapshot per workload round (250 ms interval surrogate)",
      snapshots,
      snapshot_ms_mean: round(snapshotMs.reduce((a, b) => a + b, 0) / snapshotMs.length),
      snapshot_ms_max: round(Math.max(...snapshotMs)),
      durable_bytes_written: snapshotBytes,
      durable_files_created: snapshots,
      metadata_rewrites: snapshots,
      logical_workload_bytes: logicalBytes,
      write_amplification_vs_logical: round(snapshotBytes / logicalBytes),
      bytes_per_round: Math.round(snapshotBytes / ROUNDS),
      round_write_ms_mean: round(roundWriteMs.reduce((a, b) => a + b, 0) / roundWriteMs.length),
      writer: {
        ops: gs.ops,
        commits: gs.commits,
        batches: gs.batches,
        avg_batch_size: round(gs.avgBatchSize),
      },
      restore: {
        source: "latest full snapshot",
        bytes_read: lastSize,
        elapsed_ms: round(restoreMs),
        rows,
        integrity,
      },
    };
  } finally {
    await db.close();
  }
}

// ---------------------------------------------------------------------------
// Workload: DeltaStream (incremental group commit + timed delta sync)

interface DeltaScenarioOptions {
  name: string;
  policy?: Partial<typeof DEFAULT_POLICY>;
  adaptive?: boolean;
  rounds?: number;
  turnsPerRound?: number;
}

async function runDeltaFullScenario(root: string, opts: DeltaScenarioOptions) {
  const dir = path.join(root, opts.name);
  fs.mkdirSync(dir, { recursive: true });
  const localPath = path.join(dir, "local", "hot.db");
  const durableDir = path.join(dir, "durable");
  const rounds = opts.rounds ?? ROUNDS;
  const turns = opts.turnsPerRound ?? TURNS_PER_ROUND;
  const ds = await openDeltaStreamDatabase({
    localPath,
    durableDir,
    autoStart: false,
    policy: {
      pages_per_shard: 32,
      group_commit_window_ms: 2,
      group_commit_max_batch: 64,
      delta_flush_interval_ms: 100,
      adaptive_batching: 0,
      ...(opts.policy || {}),
    },
  });
  try {
    const setupStart = performance.now();
    await ds.write((tx) => {
      tx.exec(SCHEMA);
      populateBaseline(tx);
    });
    await ds.flush();
    const compactStart = performance.now();
    const compactRes = await ds.compact();
    const compactMs = performance.now() - compactStart;
    const setupMs = performance.now() - setupStart;
    const before = treeStats(durableDir);
    const countersBefore = { ...ds.stats().counters };
    const baseRevision = ds.getManifest().revision;
    const roundWriteMs: number[] = [];
    const roundFlushMs: number[] = [];
    const policyHistory: any[] = [];
    const manifestAfterEachRound: any[] = [];
    for (let r = 0; r < rounds; r++) {
      const rw = await runInterval(
        (fn) => (ds as any).write(fn),
        r,
        10_000,
      );
      // Support rounds > ROUNDS by scaling timestamps; turnTx uses round-specific text.
      roundWriteMs.push(rw);
      const f0 = performance.now();
      await ds.flush();
      roundFlushMs.push(performance.now() - f0);
      const m = ds.getManifest();
      const chainBytes = m.deltas.reduce((n, d) => n + d.bytes, 0);
      manifestAfterEachRound.push({
        revision: m.revision,
        deltas: m.deltas.length,
        delta_chain_bytes: chainBytes,
        db_size: m.db_size,
      });
      if (opts.adaptive) {
        await ds.applyPolicyNow();
        policyHistory.push({
          revision: m.revision,
          group_commit_window_ms: ds.policy.group_commit_window_ms,
          group_commit_max_batch: ds.policy.group_commit_max_batch,
          delta_flush_interval_ms: ds.policy.delta_flush_interval_ms,
          max_delta_bytes: ds.policy.max_delta_bytes,
          max_delta_pages: ds.policy.max_delta_pages,
        });
      }
    }
    const after = treeStats(durableDir);
    const countersAfter = { ...ds.stats().counters };
    const manifest = ds.getManifest();
    const lastPolicy = ds.stats().policy;
    const logicalBytes =
      logicalWorkloadBytes() * (rounds / ROUNDS) * (turns / TURNS_PER_ROUND);

    // Restore (full mode) from the current manifest before closing/pruning.
    const restoredLocal = path.join(dir, "restored.db");
    const tRestore = performance.now();
    const restoreRes = restoreDatabaseFromManifest({
      durableDir,
      manifest,
      targetPath: restoredLocal,
      verify: true,
    });
    const restoreMs = performance.now() - tRestore;
    const ro = new DatabaseSync(restoredLocal);
    let integrity = "";
    let rows = 0;
    try {
      integrity = String(Object.values(ro.prepare("PRAGMA integrity_check").get() as any)[0]);
      rows = (ro.prepare("SELECT COUNT(*) AS n FROM messages").get() as any).n;
    } finally {
      ro.close();
    }

    // Cold-load read volume for the current (possibly delta-chained) manifest.
    const chainReadBytes = manifest.deltas.reduce((n, d) => n + d.bytes, 0);
    const baseReadBytes = manifest.shards.reduce((n, s) => n + s.bytes, 0);
    const chainRestoreReadBytes = baseReadBytes + chainReadBytes;

    // Compaction: cost vs cold-restore bytes saved.
    let compact2: any = null;
    let restoreAfterCompact: any = null;
    if (manifest.deltas.length > 0) {
      const c0 = performance.now();
      compact2 = await ds.compact();
      const compactElapsed = performance.now() - c0;
      const m2 = ds.getManifest();
      const restored2 = path.join(dir, "restored-after-compact.db");
      const r2Start = performance.now();
      const rr = restoreDatabaseFromManifest({
        durableDir,
        manifest: m2,
        targetPath: restored2,
        verify: true,
      });
      restoreAfterCompact = {
        elapsed_ms: round(performance.now() - r2Start),
        remote_read_bytes: m2.shards.reduce((n, s) => n + s.bytes, 0),
        local_write_bytes: rr.bytes,
        deltas: m2.deltas.length,
        shards: m2.shards.length,
        compact_elapsed_ms: round(compactElapsed),
        compact_bytes_uploaded: compact2?.bytes_uploaded ?? 0,
        compact_written_shards: compact2?.written_shards ?? 0,
        compact_reused_shards: compact2?.reused_shards ?? 0,
      };
      void m2;
    }

    const dsStats = ds.stats();
    const durableBytesWorkload = after.bytes - before.bytes;
    const durableFilesWorkload = after.files - before.files;
    const deltaBytesUploaded = countersAfter.deltaBytesUploaded - countersBefore.deltaBytesUploaded;
    const uploads = countersAfter.uploads - countersBefore.uploads;

    // Close writer so the durable store is stable for cold-load research.
    await ds.close();
    const finalManifest = readLatestManifest(durableDir);
    return {
      scenario: opts.name,
      baseline_db_bytes: manifest.db_size,
      base_shards: manifest.shards.length,
      pages_per_shard: manifest.pages_per_shard,
      shard_bytes: manifest.shards[0]?.bytes ?? 0,
      setup_ms: round(setupMs),
      compaction_ms: round(compactMs),
      compaction_bytes_uploaded: compactRes?.bytes_uploaded ?? 0,
      workload_rounds: rounds,
      logical_workload_bytes: logicalBytes,
      delta_uploads: uploads,
      delta_bytes_uploaded: deltaBytesUploaded,
      durable_bytes_written: durableBytesWorkload,
      durable_files_created: durableFilesWorkload,
      metadata_rewrites: uploads * 3,
      write_amplification_vs_logical: round(durableBytesWorkload / Math.max(1, logicalBytes)),
      bytes_per_round: Math.round(durableBytesWorkload / rounds),
      round_write_ms_mean: round(roundWriteMs.reduce((a, b) => a + b, 0) / roundWriteMs.length),
      round_flush_ms_mean: round(roundFlushMs.reduce((a, b) => a + b, 0) / roundFlushMs.length),
      manifest_chain_after_rounds: manifestAfterEachRound,
      writer: {
        ops: dsStats.groupCommit.ops,
        commits: dsStats.groupCommit.commits,
        batches: dsStats.groupCommit.batches,
        avg_batch_size: round(dsStats.groupCommit.avgBatchSize ?? 0),
        wal_frames_captured: countersAfter.walFramesCaptured - countersBefore.walFramesCaptured,
        delta_pages_uploaded: countersAfter.deltaPagesUploaded - countersBefore.deltaPagesUploaded,
        captured_commits: countersAfter.capturedCommits - countersBefore.capturedCommits,
        compactions: countersAfter.compactions,
      },
      policy: opts.adaptive
        ? {
            initial: { ...DEFAULT_POLICY, pages_per_shard: 32, group_commit_window_ms: 2, group_commit_max_batch: 64, delta_flush_interval_ms: 100, adaptive_batching: 0, ...(opts.policy || {}) },
            final: lastPolicy,
            history: policyHistory,
          }
        : { final: lastPolicy },
      restore: {
        source: "durable shards + delta chain",
        local_write_bytes: restoreRes.bytes,
        remote_read_bytes: chainRestoreReadBytes,
        base_bytes: baseReadBytes,
        delta_chain_bytes: chainReadBytes,
        elapsed_ms: round(restoreMs),
        rows,
        integrity,
      },
      restore_after_compaction: restoreAfterCompact,
      durable: {
        final_tree: finalManifest ? treeStats(durableDir) : null,
      },
    };
  } finally {
    try {
      await ds.close();
    } catch {
      // already closed
    }
  }
}

// ---------------------------------------------------------------------------
// Per-commit delta vs incremental group-commit delta (smaller, faster check)

async function runCoalescingExperiment(root: string): Promise<any> {
  const dir = path.join(root, "coalescing");
  fs.mkdirSync(dir, { recursive: true });
  const rounds = 3;
  const opsPerRound = 2;
  const wavesPerRound = 2;
  const run = async (name: string, batched: boolean) => {
    const localPath = path.join(dir, name, "hot.db");
    const durableDir = path.join(dir, name, "durable");
    const ds = await openDeltaStreamDatabase({
      localPath,
      durableDir,
      autoStart: false,
      policy: {
        pages_per_shard: 32,
        adaptive_batching: 0,
        group_commit_window_ms: batched ? 5 : 0,
        group_commit_max_batch: batched ? 64 : 1,
        delta_flush_interval_ms: 0,
      },
    });
    try {
      await ds.write((tx) => {
        tx.exec(SCHEMA);
        populateBaseline(tx);
      });
      await ds.flush();
      await ds.compact();
      const before = treeStats(durableDir);
      const cBefore = { ...ds.stats().counters };
      for (let r = 0; r < rounds; r++) {
        for (let w = 0; w < wavesPerRound; w++) {
          const txs = Array.from({ length: opsPerRound }, (_, i) => {
            const sessionId = (i % 8) + 1;
            return turnTx(r * 10 + w, sessionId, i, 20_000 + r * 1000 + w * 100 + i);
          });
          if (batched) {
            await Promise.all(txs.map((fn) => ds.write(fn)));
          } else {
            for (const fn of txs) {
              await ds.write(fn);
              await ds.flush();
            }
          }
        }
        if (batched) await ds.flush();
      }
      const after = treeStats(durableDir);
      const cAfter = ds.stats().counters;
      const result = {
        scenario: name,
        rounds,
        ops_per_round: opsPerRound * wavesPerRound,
        waves_per_round: wavesPerRound,
        total_tx: rounds * opsPerRound * wavesPerRound,
        delta_uploads: cAfter.uploads - cBefore.uploads,
        delta_bytes_uploaded: cAfter.deltaBytesUploaded - cBefore.deltaBytesUploaded,
        durable_bytes_written: after.bytes - before.bytes,
        durable_files_created: after.files - before.files,
        metadata_rewrites: (cAfter.uploads - cBefore.uploads) * 3,
        wal_frames_captured: cAfter.walFramesCaptured - cBefore.walFramesCaptured,
        delta_pages_uploaded: cAfter.deltaPagesUploaded - cBefore.deltaPagesUploaded,
        group_commit: ds.stats().groupCommit,
      };
      await ds.close();
      return result;
    } finally {
      try {
        await ds.close();
      } catch {
        // closed
      }
    }
  };
  const batched = await run("delta_group_commit_timed", true);
  const perCommit = await run("delta_per_commit", false);
  return {
    batched,
    per_commit: perCommit,
    upload_reduction: round(perCommit.delta_uploads / Math.max(1, batched.delta_uploads)),
    byte_reduction: round(perCommit.durable_bytes_written / Math.max(1, batched.durable_bytes_written)),
    page_coalescing: round(
      batched.wal_frames_captured / Math.max(1, batched.delta_pages_uploaded),
      3,
    ),
  };
}

// ---------------------------------------------------------------------------
// Cold-load research: small local cache, virtual shard prefetch, compression

class PageLevelRemoteSource {
  durableDir: string;
  manifest: any;
  pageSize: number;
  pagesPerShard: number;
  headerBytesRead = 0;
  pageBytesRead = 0;
  private fds = new Map<number, { fd: number; pageCount: number; firstPgno: number }>();

  constructor(durableDir: string, manifest: any) {
    this.durableDir = durableDir;
    this.manifest = manifest;
    this.pageSize = manifest.page_size;
    this.pagesPerShard = manifest.pages_per_shard;
  }

  get dbPages(): number {
    return Math.ceil(this.manifest.db_size / this.pageSize);
  }

  private shardInfo(shardIdx: number) {
    let info = this.fds.get(shardIdx);
    if (info) return info;
    const ref = this.manifest.shards[shardIdx];
    if (!ref) return null;
    const file = path.resolve(this.durableDir, ref.file);
    const fd = fs.openSync(file, "r");
    const hdr = Buffer.alloc(32);
    const n = fs.readSync(fd, hdr, 0, 32, 0);
    if (n < 32 || hdr.toString("ascii", 0, 8) !== "DSSHARD1") {
      fs.closeSync(fd);
      throw new Error(`bad shard header ${ref.file}`);
    }
    const pageSize = hdr.readUInt32LE(12);
    if (pageSize !== this.pageSize) {
      fs.closeSync(fd);
      throw new Error(`page size mismatch in ${ref.file}`);
    }
    info = {
      fd,
      pageCount: hdr.readUInt32LE(16),
      firstPgno: Number(hdr.readBigUInt64LE(24)),
    };
    this.headerBytesRead += 32;
    this.fds.set(shardIdx, info);
    return info;
  }

  readPage(pgno: number): Buffer | null {
    if (pgno < 1 || pgno > this.dbPages) return null;
    const shardIdx = Math.floor((pgno - 1) / this.pagesPerShard);
    const info = this.shardInfo(shardIdx);
    if (!info) return null;
    const offset = (pgno - 1) % this.pagesPerShard;
    if (offset >= info.pageCount) return Buffer.alloc(this.pageSize);
    const buf = Buffer.allocUnsafe(this.pageSize);
    const n = fs.readSync(info.fd, buf, 0, this.pageSize, 32 + offset * this.pageSize);
    this.pageBytesRead += n;
    if (n < this.pageSize) buf.fill(0, n);
    return buf;
  }

  readShard(shardIdx: number): { pgno: number; page: Buffer }[] {
    const start = shardIdx * this.pagesPerShard + 1;
    const end = Math.min(this.dbPages, start + this.pagesPerShard - 1);
    const out: { pgno: number; page: Buffer }[] = [];
    for (let p = start; p <= end; p++) {
      const page = this.readPage(p);
      if (page) out.push({ pgno: p, page });
    }
    return out;
  }

  close(): void {
    for (const info of this.fds.values()) {
      try {
        fs.closeSync(info.fd);
      } catch {
        // ignore
      }
    }
    this.fds.clear();
  }
}

function generateAccessTrace(totalPages: number, shardCount: number, pps: number): number[] {
  const rng2 = mulberry32(9090);
  const trace: number[] = [];
  // Startup: header page, sqlite_schema, hot session/index roots.
  trace.push(1);
  const hotShards = [0, 1];
  const warmShards = [2, 3, 4, 5];
  const coldShards: number[] = [];
  for (let s = 6; s < shardCount; s++) coldShards.push(s);
  for (let i = 0; i < 200; i++) {
    // 70% hot working set, 20% warm history, 10% cold deep history.
    const u = rng2();
    const pool = u < 0.7 ? hotShards : u < 0.9 ? warmShards : coldShards;
    const shard = pool[Math.floor(rng2() * pool.length)];
    if (shard === undefined) continue;
    const pg = shard * pps + 1 + Math.floor(rng2() * pps);
    if (pg >= 1 && pg <= totalPages) trace.push(pg);
  }
  return trace;
}

function runCacheStrategies(durableDir: string, manifest: any, cacheBytes: number, prefetchBudget: number) {
  const pageSize = manifest.page_size;
  const pps = manifest.pages_per_shard;
  const totalPages = Math.ceil(manifest.db_size / pageSize);
  const shardCount = manifest.shards.length;
  const trace = generateAccessTrace(totalPages, shardCount, pps);
  const hotShards = [0, 1];
  const heat = new Map<number, ShardHeat>();
  for (const s of hotShards) {
    heat.set(s, {
      accesses: 100,
      reads: 100,
      writes: 0,
      fetches: 0,
      cache_hits: 0,
      bytes: manifest.shards[s]?.bytes ?? 0,
      last_access_ms: Date.now(),
    });
  }

  const simulate = (prefetch: boolean) => {
    const source = new PageLevelRemoteSource(durableDir, manifest);
    const cache = new BoundedPageCache(source as any, cacheBytes);
    let prefetchBytes = 0;
    let prefetchedPages = 0;
    let prefetchShards = 0;
    if (prefetch) {
      const plan = buildVirtualShardPlan({
        manifest,
        heat,
        policy: {
          ...DEFAULT_POLICY,
          pages_per_shard: pps,
          prefetch_budget_bytes: prefetchBudget,
          prefetch_max_shards: 16,
          cold_tier_after_ms: 6 * 60 * 60 * 1000,
        },
        pageSize,
      });
      for (const item of plan.prefetch_shards) {
        const n = cache.prefetchShard(item.shard);
        prefetchedPages += n;
        prefetchShards++;
      }
      prefetchBytes = source.headerBytesRead + source.pageBytesRead;
      // Evict down to budget; prefetch is only useful if it stays resident.
      cache.enforceLimit();
    }
    const t0 = performance.now();
    for (const pg of trace) cache.getPage(pg);
    const elapsed = performance.now() - t0;
    const traceBytes = source.pageBytesRead;
    const totalRemoteBytes = traceBytes; // cumulative incl. prefetch reads
    const result = {
      cache_bytes: cacheBytes,
      prefetch: prefetch,
      prefetch_shards: prefetchShards,
      prefetched_pages: prefetchedPages,
      prefetch_bytes: prefetchBytes,
      trace_accesses: trace.length,
      trace_pages_fetched: cache.stats.fetches,
      trace_cache_hits: cache.stats.hits,
      hit_rate: round(cache.stats.hits / Math.max(1, trace.length), 3),
      remote_bytes_fetched: totalRemoteBytes,
      remote_fetches_total: Math.ceil(prefetchBytes / pageSize) + cache.stats.fetches,
      evictions: cache.stats.evictions,
      elapsed_ms: round(elapsed, 3),
      resident_pages_end: cache.pages.size,
      est_remote_ms_at_0_33ms_per_fetch: round((prefetchBytes + cache.stats.fetches * pageSize) / pageSize * 0.33, 2),
    };
    source.close();
    return result;
  };

  return {
    trace_accesses: trace.length,
    full_restore_bytes: manifest.db_size,
    prefetch_budget_bytes: prefetchBudget,
    strategies: [simulate(false), simulate(true)],
  };
}

function runCompressionExperiment(dbPath: string, shardBytes: Buffer, pageSize: number) {
  const db = fs.readFileSync(dbPath);
  const tGzip = performance.now();
  const gzip = zlib.gzipSync(db, { level: 6 });
  const gzipMs = performance.now() - tGzip;
  const tZstd = performance.now();
  const zstd = zlib.zstdCompressSync(db);
  const zstdMs = performance.now() - tZstd;
  const tBrotli = performance.now();
  const brotli = zlib.brotliCompressSync(db);
  const brotliMs = performance.now() - tBrotli;
  const tZstdD = performance.now();
  zlib.zstdDecompressSync(zstd);
  const zstdDecMs = performance.now() - tZstdD;
  const tGzipD = performance.now();
  zlib.gunzipSync(gzip);
  const gzipDecMs = performance.now() - tGzipD;

  // Per-page compression (cold page fetch can decompress one page at a time).
  const pages = Math.min(200, Math.floor(db.length / pageSize));
  const perPageZstd: Buffer[] = [];
  const tPc = performance.now();
  for (let i = 0; i < pages; i++) {
    perPageZstd.push(zlib.zstdCompressSync(db.subarray(i * pageSize, (i + 1) * pageSize)));
  }
  const perPageCompressMs = performance.now() - tPc;
  const tPd = performance.now();
  for (const p of perPageZstd) zlib.zstdDecompressSync(p);
  const perPageDecompressMs = performance.now() - tPd;

  return {
    db_bytes: db.length,
    sample_shard_bytes: shardBytes.length,
    sample_shard: {
      gzip_ratio: round(shardBytes.length / Math.max(1, zlib.gzipSync(shardBytes).length)),
      zstd_ratio: round(shardBytes.length / Math.max(1, zlib.zstdCompressSync(shardBytes).length)),
      zstd_decompress_ms: round((() => {
        const z = zlib.zstdCompressSync(shardBytes);
        const t = performance.now();
        zlib.zstdDecompressSync(z);
        return performance.now() - t;
      })()),
    },
    whole_db: {
      gzip: { bytes: gzip.length, ratio: round(db.length / gzip.length), compress_ms: round(gzipMs), decompress_ms: round(gzipDecMs) },
      zstd: { bytes: zstd.length, ratio: round(db.length / zstd.length), compress_ms: round(zstdMs), decompress_ms: round(zstdDecMs) },
      brotli: { bytes: brotli.length, ratio: round(db.length / brotli.length), compress_ms: round(brotliMs) },
    },
    per_page_zstd: {
      pages_sampled: pages,
      avg_compressed_bytes: Math.round(perPageZstd.reduce((n, b) => n + b.length, 0) / Math.max(1, pages)),
      ratio: round((pages * pageSize) / Math.max(1, perPageZstd.reduce((n, b) => n + b.length, 0))),
      compress_ms_per_page: round(perPageCompressMs / Math.max(1, pages), 4),
      decompress_ms_per_page: round(perPageDecompressMs / Math.max(1, pages), 4),
    },
    sample_shard_bytes: shardBytes.length,
    sample_gzip_ratio: round(shardBytes.length / Math.max(1, zlib.gzipSync(shardBytes).length)),
  };
}

// ---------------------------------------------------------------------------
// Main

const root = fs.mkdtempSync(path.join(os.tmpdir(), "ds-bench-"));
const startedAt = new Date().toISOString();
const tAll = performance.now();
try {
  const sqliteVersion = (() => {
    const d = new DatabaseSync(":memory:");
    try {
      return String((d.prepare("SELECT sqlite_version() AS v").get() as any).v);
    } finally {
      d.close();
    }
  })();

  console.log("[1/4] full snapshot baseline...");
  const fullSnapshot = await runFullSnapshotScenario(root);

  console.log("[2/4] deltastream fixed policy...");
  const deltaFixed = await runDeltaFullScenario(root, {
    name: "deltastream_fixed",
    policy: { adaptive_batching: 0 },
  });

  console.log("[3/4] deltastream adaptive policy...");
  const deltaAdaptive = await runDeltaFullScenario(root, {
    name: "deltastream_adaptive",
    policy: { adaptive_batching: 1 },
    adaptive: true,
  });

  console.log("[4/4] coalescing + cold-load research...");
  const coalescing = await runCoalescingExperiment(root);
  const durableDir = path.join(root, "deltastream_fixed", "durable");
  const latest = readLatestManifest(durableDir);
  if (!latest) throw new Error("missing manifest for cold-load research");
  const manifest = latest.manifest;
  const coldCache: any[] = [];
  for (const cap of [64 * 1024, 256 * 1024, 1024 * 1024, 4 * 1024 * 1024]) {
    const prefetchBudget = Math.min(512 * 1024, Math.max(64 * 1024, Math.floor(cap / 2)));
    coldCache.push(runCacheStrategies(durableDir, manifest, cap, prefetchBudget));
  }
  const shardRef = manifest.shards[0];
  const shardBytes = fs.readFileSync(path.resolve(durableDir, shardRef.file));
  const restoredDbPath = path.join(root, "deltastream_fixed", "restored-after-compact.db");
  const compression = runCompressionExperiment(restoredDbPath, shardBytes, manifest.page_size);

  const writeReduction = round(fullSnapshot.durable_bytes_written / Math.max(1, deltaFixed.durable_bytes_written));
  const output = {
    meta: {
      started_at: startedAt,
      finished_at: new Date().toISOString(),
      duration_ms: Math.round(performance.now() - tAll),
      node: process.version,
      sqlite_version: sqliteVersion,
      platform: process.platform,
      arch: process.arch,
      cpus: os.cpus().length,
      storage_note:
        "Measures deterministic write bytes / metadata ops locally; latency numbers are local-FS, not an NFS mount. NFS write-byte ratios are filesystem-independent; use benchmarks/results/nfs_single.json for NFS latency baselines.",
      workload: {
        schema: "OpenClaw-shaped sessions + messages(id, session_id, ts, role, content) + 2 indexes",
        baseline_sessions: BASELINE_SESSIONS,
        baseline_messages: BASELINE_MESSAGES,
        message_bytes: MESSAGE_BYTES,
        rounds: ROUNDS,
        turns_per_round: TURNS_PER_ROUND,
        waves_per_round: WAVES_PER_ROUND,
        messages_per_turn: MESSAGES_PER_TURN,
        logical_workload_bytes: logicalWorkloadBytes(),
      },
    },
    summary: {
      full_snapshot_durable_bytes: fullSnapshot.durable_bytes_written,
      deltastream_durable_bytes: deltaFixed.durable_bytes_written,
      durable_write_reduction_factor: writeReduction,
      full_snapshot_write_amplification: fullSnapshot.write_amplification_vs_logical,
      deltastream_write_amplification: deltaFixed.write_amplification_vs_logical,
      full_snapshot_metadata_rewrites: fullSnapshot.metadata_rewrites,
      deltastream_metadata_rewrites: deltaFixed.metadata_rewrites,
      coalescing_upload_reduction: coalescing.upload_reduction,
      coalescing_byte_reduction: coalescing.byte_reduction,
      restore_ms_full_snapshot: fullSnapshot.restore.elapsed_ms,
      restore_ms_deltastream: deltaFixed.restore.elapsed_ms,
    },
    write_amplification: {
      full_snapshot: fullSnapshot,
      deltastream_fixed: deltaFixed,
      deltastream_adaptive: deltaAdaptive,
    },
    coalescing,
    cold_load_reference: {
      note: "Reference simulation with page-level remote reads and bounded LRU cache, mirroring the planned shardvfs read path; not the compiled C VFS.",
      manifest: {
        db_bytes: manifest.db_size,
        page_size: manifest.page_size,
        pages_per_shard: manifest.pages_per_shard,
        shards: manifest.shards.length,
        deltas: manifest.deltas.length,
        shard_bytes: shardBytes.length,
      },
      cache_experiments: coldCache,
    },
    compression,
  };

  const outFile = argValue("--out");
  if (outFile) {
    fs.mkdirSync(path.dirname(path.resolve(outFile)), { recursive: true });
    fs.writeFileSync(path.resolve(outFile), JSON.stringify(output, null, 2) + "\n");
  } else {
    console.log(JSON.stringify(output.summary, null, 2));
  }
  console.log(
    `\nDurable write reduction (deltastream vs full snapshot): ${writeReduction}x; ` +
      `WA ${fullSnapshot.write_amplification_vs_logical}x -> ${deltaFixed.write_amplification_vs_logical}x; ` +
      `restore ${fullSnapshot.restore.elapsed_ms}ms -> ${deltaFixed.restore.elapsed_ms}ms`,
  );
  if (outFile) console.log(`wrote ${outFile}`);
} finally {
  removeDir(root);
}
