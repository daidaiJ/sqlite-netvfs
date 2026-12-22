import { DatabaseSync } from "node:sqlite";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";

import { GroupCommitDatabase, type GroupPragmas } from "../src/index.ts";

interface Args {
  dir: string;
  rounds: number;
  writers: number;
  windowMs: number;
  maxBatch: number;
  jsonOut: string | null;
  netvfsSo: string | null;
  cleanup: boolean;
}

function parseArgs(argv: string[]): Args {
  const args: Args = {
    dir: "",
    rounds: 200,
    writers: 8,
    windowMs: 2,
    maxBatch: 64,
    jsonOut: null,
    netvfsSo: null,
    cleanup: true,
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const next = () => argv[++i];
    if (a === "--dir") args.dir = next();
    else if (a === "--rounds") args.rounds = Number(next());
    else if (a === "--writers") args.writers = Number(next());
    else if (a === "--window-ms") args.windowMs = Number(next());
    else if (a === "--max-batch") args.maxBatch = Number(next());
    else if (a === "--json") args.jsonOut = next();
    else if (a === "--netvfs-so") args.netvfsSo = next();
    else if (a === "--no-cleanup") args.cleanup = false;
    else if (a === "--help" || a === "-h") {
      console.log(
        "usage: node bench/bench.ts [--dir DIR] [--rounds N] [--writers N] [--window-ms N] [--max-batch N] [--json FILE] [--netvfs-so SO] [--no-cleanup]",
      );
      process.exit(0);
    } else throw new Error(`unknown argument: ${a}`);
  }
  if (!args.dir) args.dir = fs.mkdtempSync(path.join(os.tmpdir(), "sqlite-driver-bench-"));
  fs.mkdirSync(args.dir, { recursive: true });
  return args;
}

type ScenarioMode = {
  label: string;
  journalMode: "DELETE" | "PERSIST" | "WAL";
  synchronous: "FULL" | "NORMAL";
};

const MODES: ScenarioMode[] = [
  { label: "delete_full", journalMode: "DELETE", synchronous: "FULL" },
  { label: "persist_full", journalMode: "PERSIST", synchronous: "FULL" },
  { label: "wal_normal", journalMode: "WAL", synchronous: "NORMAL" },
];

function pragmaList(mode: ScenarioMode): string[] {
  return [
    `PRAGMA busy_timeout = 30000;`,
    `PRAGMA temp_store = MEMORY;`,
    `PRAGMA cache_size = -65536;`,
    `PRAGMA foreign_keys = ON;`,
    `PRAGMA journal_mode = ${mode.journalMode};`,
    `PRAGMA synchronous = ${mode.synchronous};`,
  ];
}

function removeDbFiles(dbPath: string): void {
  for (const suffix of ["", "-journal", "-wal", "-shm"]) {
    fs.rmSync(dbPath + suffix, { force: true });
  }
}

function percentile(values: number[], p: number): number {
  if (values.length === 0) return 0;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return sorted[idx];
}

function round(value: number, digits = 3): number {
  const factor = 10 ** digits;
  return Math.round(value * factor) / factor;
}

function verifyDb(dbPath: string, expectedRows: number): { rows: number; integrity: string } {
  const db = new DatabaseSync(dbPath);
  try {
    const rows = Number((db.prepare("SELECT COUNT(*) AS n FROM bench").get() as any).n);
    const integrity = String(Object.values(db.prepare("PRAGMA integrity_check").get() as any)[0]);
    if (rows !== expectedRows) throw new Error(`row count mismatch: ${rows} != ${expectedRows}`);
    if (integrity !== "ok") throw new Error(`integrity_check failed: ${integrity}`);
    return { rows, integrity };
  } finally {
    db.close();
  }
}

function nativeScenario(
  dbPath: string,
  mode: ScenarioMode,
  totalOps: number,
  batchSize: number | null,
): Record<string, unknown> {
  removeDbFiles(dbPath);
  const db = new DatabaseSync(dbPath);
  try {
    for (const sql of pragmaList(mode)) db.exec(sql);
    db.exec("CREATE TABLE bench(id INTEGER PRIMARY KEY AUTOINCREMENT, w INTEGER, s INTEGER)");
    const insertSql = "INSERT INTO bench(w, s) VALUES(?, ?)";
    const stmt = db.prepare(insertSql);
    const started = performance.now();
    if (batchSize === null) {
      let k = 0;
      for (let w = 0; w < totalOps; w++) {
        stmt.run(w, k++);
      }
    } else {
      const begin = db.prepare("BEGIN IMMEDIATE");
      const commit = db.prepare("COMMIT");
      let done = 0;
      while (done < totalOps) {
        const count = Math.min(batchSize, totalOps - done);
        begin.run();
        for (let i = 0; i < count; i++) stmt.run(done, done % 1000);
        commit.run();
        done += count;
      }
    }
    const wallMs = performance.now() - started;
    return {
      wallMs: round(wallMs),
      opsPerSec: round(totalOps / (wallMs / 1000), 1),
      ops: totalOps,
      commits: batchSize === null ? totalOps : Math.ceil(totalOps / batchSize),
    };
  } finally {
    db.close();
  }
}

async function driverGroupScenario(
  dbPath: string,
  mode: ScenarioMode,
  totalOps: number,
  args: Args,
  netvfsSo: string | null,
): Promise<Record<string, unknown>> {
  removeDbFiles(dbPath);
  const pragmas: GroupPragmas = {
    journalMode: mode.journalMode,
    synchronous: mode.synchronous,
    busyTimeoutMs: 30000,
    tempStore: "MEMORY",
    cacheSizeKiB: 65536,
    foreignKeys: true,
  };
  const db = new GroupCommitDatabase(dbPath, {
    windowMs: args.windowMs,
    maxBatch: args.maxBatch,
    pragmas,
    driverOptions: netvfsSo
      ? { netvfs: { soPath: netvfsSo, syncUs: 0, metaUs: 0, writeUs: 0, lockUs: 0, windowUs: 500, group: 0 } }
      : {},
  });
  try {
    db.driver.exec("CREATE TABLE bench(id INTEGER PRIMARY KEY AUTOINCREMENT, w INTEGER, s INTEGER)");
    if (netvfsSo) db.driver.resetNetVfsStats();
    const latencies: number[] = [];
    const rounds = Math.ceil(totalOps / args.writers);
    const started = performance.now();
    const workers: Promise<void>[] = [];
    for (let w = 0; w < args.writers; w++) {
      workers.push(
        (async () => {
          for (let s = 0; s < rounds; s++) {
            const t0 = performance.now();
            await db.write((tx) => tx.run("INSERT INTO bench(w, s) VALUES(?, ?)", w, s));
            latencies.push(performance.now() - t0);
          }
        })(),
      );
    }
    await Promise.all(workers);
    await db.flush();
    const wallMs = performance.now() - started;
    const stats = db.stats();
    const netvfs = netvfsSo ? db.driver.netvfsStats() : null;
    return {
      wallMs: round(wallMs),
      opsPerSec: round(stats.ops / (wallMs / 1000), 1),
      ops: stats.ops,
      batches: stats.batches,
      commits: stats.commits,
      failedOps: stats.failedOps,
      avgBatchSize: round(stats.avgBatchSize, 2),
      maxBatchObserved: stats.maxBatchObserved,
      batchLatencyMsMean: round(stats.batchLatencyMsMean),
      batchLatencyMsMax: round(stats.batchLatencyMsMax),
      opLatencyMsP50: round(percentile(latencies, 50)),
      opLatencyMsP95: round(percentile(latencies, 95)),
      opLatencyMsP99: round(percentile(latencies, 99)),
      netvfs: netvfs
        ? {
            cfg: netvfs.cfg,
            cnt: netvfs.cnt,
            fsyncPerOp: round(netvfs.cnt.sync_fsync / Math.max(1, stats.ops)),
          }
        : undefined,
    };
  } finally {
    await db.close();
  }
}

async function main(): Promise<void> {
  const args = parseArgs(process.argv.slice(2));
  const probe = new DatabaseSync(":memory:");
  const sqliteVersion = String((probe.prepare("SELECT sqlite_version() AS v").get() as any).v);
  probe.close();

  const results: Record<string, unknown> = {
    tool: "drivers/ts-sqlite/bench/bench.ts",
    node: process.version,
    platform: `${process.platform}-${process.arch}`,
    sqlite: sqliteVersion,
    params: {
      rounds: args.rounds,
      writers: args.writers,
      totalOps: args.rounds * args.writers,
      windowMs: args.windowMs,
      maxBatch: args.maxBatch,
      stream: args.netvfsSo ? "netvfs" : "unix",
    },
    scenarios: {},
  };

  const scenarios = results.scenarios as Record<string, unknown>;
  for (const mode of MODES) {
    const totalOps = args.rounds * args.writers;
    const key = mode.label;
    const entry: Record<string, unknown> = {};
    const dbPath = path.join(args.dir, `bench-${key}.db`);
    entry.native_autocommit = nativeScenario(dbPath, mode, totalOps, null);
    verifyDb(dbPath, totalOps);
    entry.native_batch_writers = nativeScenario(dbPath, mode, totalOps, args.writers);
    verifyDb(dbPath, totalOps);
    entry.driver_group_commit = await driverGroupScenario(dbPath, mode, totalOps, args, null);
    entry.verify = verifyDb(dbPath, totalOps);
    if (args.netvfsSo) {
      entry.driver_group_commit_netvfs = await driverGroupScenario(dbPath, mode, totalOps, args, args.netvfsSo);
      entry.verify = verifyDb(dbPath, totalOps);
    }
    scenarios[key] = entry;
  }

  const text = JSON.stringify(results, null, 2);
  if (args.jsonOut) {
    fs.mkdirSync(path.dirname(path.resolve(args.jsonOut)), { recursive: true });
    fs.writeFileSync(args.jsonOut, text + "\n");
    console.log(`wrote ${args.jsonOut}`);
  } else {
    console.log(text);
  }
  if (args.cleanup) fs.rmSync(args.dir, { recursive: true, force: true });
}

await main();
