/**
 * Microbenchmark for the optional lightweight SQLite metrics switch.
 *
 * Compares SnapshotApplySyncDatabase statement throughput with:
 *   off         - no metrics object (default)
 *   on          - metrics: true (aggregates + 64 recent events, no event sink)
 *   on_min      - metrics: { recentLimit: 0 } (aggregates only, no event allocation)
 *   on_callback - metrics: { onEvent, sqlLength: 80 } (sink + SQL snippet)
 *
 * Timed phases: autocommit writes, indexed point queries, explicit BEGIN/COMMIT
 * transactions. Cold open and close()/flush are measured separately so NFS
 * patch application does not distort per-statement latency.
 *
 * Usage:
 *   node bench/metrics-overhead.ts [--ops 12000] [--rounds 3]
 *     [--durable-root /pvc/dir] [--local-root /hot/dir] [--runtime-ops]
 *     [--out FILE] [--keep]
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";

import { openSnapshotApplyDatabaseSync } from "../src/index.ts";

interface Args {
  ops: number;
  rounds: number;
  durableRoot: string | null;
  localRoot: string | null;
  runtimeOps: boolean;
  out: string | null;
  keep: boolean;
}

function parseArgs(argv: string[]): Args {
  const args: Args = {
    ops: 12000,
    rounds: 3,
    durableRoot: null,
    localRoot: null,
    runtimeOps: false,
    out: null,
    keep: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const next = () => {
      const v = argv[++i];
      if (v === undefined) throw new Error(`missing value for ${a}`);
      return v;
    };
    if (a === "--ops") args.ops = Math.max(100, Math.floor(Number(next())));
    else if (a === "--rounds") args.rounds = Math.max(1, Math.floor(Number(next())));
    else if (a === "--durable-root") args.durableRoot = path.resolve(next());
    else if (a === "--local-root") args.localRoot = path.resolve(next());
    else if (a === "--runtime-ops") args.runtimeOps = true;
    else if (a === "--out") args.out = path.resolve(next());
    else if (a === "--keep") args.keep = true;
    else throw new Error(`unknown argument: ${a}`);
  }
  return args;
}

type ModeName = "off" | "on" | "on_min" | "on_callback";
const MODES: ModeName[] = ["off", "on", "on_min", "on_callback"];

const PAYLOAD = "x".repeat(64);

interface PhaseResult {
  usPerOp: number;
  opsPerSec: number;
}

interface RoundResult {
  openMs: number;
  write: PhaseResult;
  txWrite: PhaseResult;
  query: PhaseResult;
  commit: PhaseResult;
  closeMs: number;
  snapshotUs: number | null;
  recordedOps: number | null;
}

function median(values: number[]): number {
  const sorted = values.slice().sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
}

function runOne(mode: ModeName, args: Args, round: number): RoundResult {
  const root = args.durableRoot ?? os.tmpdir();
  const localRoot = args.localRoot ?? os.tmpdir();
  const dirName = `nv-metrics-overhead-${process.pid}-r${round}-${mode}`;
  const localDir = path.join(localRoot, dirName);
  const durableDir = path.join(root, dirName, "durable");
  fs.mkdirSync(localDir, { recursive: true });

  const metricsOption =
    mode === "off"
      ? undefined
      : mode === "on"
        ? true
        : mode === "on_min"
          ? { recentLimit: 0 }
          : { onEvent: () => undefined, recentLimit: 0, sqlLength: 80 };

  const tOpen = performance.now();
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(localDir, "hot.db"),
    durableDir,
    fastLocalPath: true,
    leaseTtlMs: 10000,
    autoStart: false,
    policy: {
      max_delta_pages: 256,
      max_delta_bytes: 4 * 1024 * 1024,
      local_storage_limit_bytes: 512 * 1024 * 1024,
    },
    runtimeOps: args.runtimeOps
      ? { dbPath: path.join(localDir, "runtime-ops.db"), flushThreshold: 16384 }
      : false,
    metrics: metricsOption as any,
  });
  const openMs = performance.now() - tOpen;

  try {
    db.exec("CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
    const ins = db.prepare("INSERT INTO kv(id, v) VALUES(?, ?)");
    const sel = db.prepare("SELECT v FROM kv WHERE id = ?");
    const upd = db.prepare("UPDATE kv SET v = ? WHERE id = ?");

    // Warm up JIT/statement caches outside the timed loops.
    for (let i = -500; i < 0; i++) ins.run(i, PAYLOAD);
    for (let i = -500; i < 0; i++) sel.get(i);
    db.exec("BEGIN IMMEDIATE");
    upd.run(PAYLOAD, -1);
    db.exec("COMMIT");

    const tWrite = performance.now();
    for (let i = 1; i <= args.ops; i++) ins.run(i, PAYLOAD);
    const writeMs = performance.now() - tWrite;

    // In-transaction writes isolate CPU/proxy/metrics overhead from autocommit fsync.
    const txBase = args.ops + 1000;
    const tTxWrite = performance.now();
    db.exec("BEGIN IMMEDIATE");
    for (let i = 0; i < args.ops; i++) ins.run(txBase + i, PAYLOAD);
    db.exec("COMMIT");
    const txWriteMs = performance.now() - tTxWrite;

    const tQuery = performance.now();
    for (let i = 1; i <= args.ops; i++) sel.get(i);
    const queryMs = performance.now() - tQuery;

    const txCount = Math.max(1, Math.floor(args.ops / 20));
    const tCommit = performance.now();
    for (let i = 0; i < txCount; i++) {
      db.exec("BEGIN IMMEDIATE");
      upd.run(PAYLOAD, (i % args.ops) + 1);
      db.exec("COMMIT");
    }
    const commitMs = performance.now() - tCommit;

    let snapshotUs: number | null = null;
    let recordedOps: number | null = null;
    if (db.metricsSnapshot) {
      const snap = db.metricsSnapshot();
      if (snap) {
        recordedOps = snap.total.count;
        const tSnap = performance.now();
        for (let i = 0; i < 200; i++) db.metricsSnapshot();
        snapshotUs = ((performance.now() - tSnap) * 1000) / 200;
      }
    }

    const tClose = performance.now();
    db.close();
    const closeMs = performance.now() - tClose;

    const phase = (elapsedMs: number, ops: number): PhaseResult => ({
      usPerOp: (elapsedMs * 1000) / ops,
      opsPerSec: elapsedMs > 0 ? (ops * 1000) / elapsedMs : 0,
    });
    return {
      openMs,
      write: phase(writeMs, args.ops),
      txWrite: phase(txWriteMs, args.ops),
      query: phase(queryMs, args.ops),
      commit: phase(commitMs, txCount),
      closeMs,
      snapshotUs,
      recordedOps,
    };
  } finally {
    try {
      db.close();
    } catch {
      // already closed
    }
    if (!args.keep) {
      fs.rmSync(localDir, { recursive: true, force: true });
      fs.rmSync(path.join(root, dirName), { recursive: true, force: true });
    }
  }
}

function aggregate(rounds: RoundResult[]): Record<string, any> {
  const med = (fn: (r: RoundResult) => number) => median(rounds.map(fn));
  return {
    openMs: med((r) => r.openMs),
    writeUsPerOp: med((r) => r.write.usPerOp),
    writeOpsPerSec: med((r) => r.write.opsPerSec),
    txWriteUsPerOp: med((r) => r.txWrite.usPerOp),
    txWriteOpsPerSec: med((r) => r.txWrite.opsPerSec),
    queryUsPerOp: med((r) => r.query.usPerOp),
    queryOpsPerSec: med((r) => r.query.opsPerSec),
    commitUsPerOp: med((r) => r.commit.usPerOp),
    commitOpsPerSec: med((r) => r.commit.opsPerSec),
    closeMs: med((r) => r.closeMs),
    snapshotUs: rounds.every((r) => r.snapshotUs !== null) ? med((r) => r.snapshotUs as number) : null,
    recordedOps: rounds[0].recordedOps,
  };
}

function pct(on: number, off: number): number {
  return off > 0 ? ((on - off) / off) * 100 : 0;
}

function main(): void {
  const args = parseArgs(process.argv.slice(2));
  const perMode: Record<string, RoundResult[]> = {};
  for (const mode of MODES) perMode[mode] = [];

  // Rotate mode order each round to spread warmup/host drift.
  for (let round = 0; round < args.rounds; round++) {
    const order = MODES.map((_, i) => MODES[(i + round) % MODES.length]);
    for (const mode of order) {
      perMode[mode].push(runOne(mode, args, round));
    }
  }

  const modes: Record<string, any> = {};
  for (const mode of MODES) modes[mode] = aggregate(perMode[mode]);
  const off = modes.off;
  const delta: Record<string, any> = {};
  for (const mode of MODES) {
    if (mode === "off") continue;
    const m = modes[mode];
    delta[mode] = {
      writeUsPerOpPct: pct(m.writeUsPerOp, off.writeUsPerOp),
      txWriteUsPerOpPct: pct(m.txWriteUsPerOp, off.txWriteUsPerOp),
      queryUsPerOpPct: pct(m.queryUsPerOp, off.queryUsPerOp),
      commitUsPerOpPct: pct(m.commitUsPerOp, off.commitUsPerOp),
      writeOpsPerSecPct: pct(m.writeOpsPerSec, off.writeOpsPerSec),
    };
  }

  let sqliteVersion = "unknown";
  try {
    const raw = new DatabaseSync(":memory:");
    sqliteVersion = String((raw.prepare("SELECT sqlite_version() AS v").get() as any).v);
    raw.close();
  } catch {
    // ignore
  }

  const out = {
    env: {
      node: process.version,
      sqlite: sqliteVersion,
      platform: process.platform,
      durableRoot: args.durableRoot,
      localRoot: args.localRoot,
      runtimeOps: args.runtimeOps,
      opsPerPhase: args.ops,
      txPerPhase: Math.max(1, Math.floor(args.ops / 20)),
      rounds: args.rounds,
    },
    modes,
    delta,
  };
  const text = JSON.stringify(out, null, 2) + "\n";
  if (args.out) {
    fs.mkdirSync(path.dirname(args.out), { recursive: true });
    fs.writeFileSync(args.out, text);
  }
  console.log(
    `metrics overhead (ops=${args.ops}, rounds=${args.rounds}, runtimeOps=${args.runtimeOps}, durable=${args.durableRoot ?? "tmp"}, local=${args.localRoot ?? "tmp"})`,
  );
  for (const mode of MODES) {
    const m = modes[mode];
    console.log(
      `${mode.padEnd(12)} write ${m.writeUsPerOp.toFixed(3)} us/op | txWrite ${m.txWriteUsPerOp.toFixed(3)} us/op | query ${m.queryUsPerOp.toFixed(3)} us/op | commit ${m.commitUsPerOp.toFixed(2)} us/tx | open ${m.openMs.toFixed(2)} ms | snapshot ${m.snapshotUs === null ? "-" : m.snapshotUs.toFixed(2) + " us"}`,
    );
  }
  for (const mode of ["on", "on_min", "on_callback"] as ModeName[]) {
    const d = delta[mode];
    console.log(
      `delta vs off  ${mode.padEnd(11)} write ${d.writeUsPerOpPct.toFixed(2)}% | txWrite ${d.txWriteUsPerOpPct.toFixed(2)}% | query ${d.queryUsPerOpPct.toFixed(2)}% | commit ${d.commitUsPerOpPct.toFixed(2)}%`,
    );
  }
  if (args.out) console.log(`wrote ${args.out}`);
}

main();
