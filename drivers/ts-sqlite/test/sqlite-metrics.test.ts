import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
  SqliteMetrics,
  openSnapshotApplyDatabase,
  openSnapshotApplyDatabaseSync,
  type SqliteMetricEvent,
} from "../src/index.ts";

function tempDir(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function removeDir(dir: string): void {
  try {
    fs.rmSync(dir, { recursive: true, force: true });
  } catch {
    // best effort on Windows
  }
}

test("SqliteMetrics aggregates categories, histograms, callbacks and recent events", () => {
  const events: SqliteMetricEvent[] = [];
  const metrics = new SqliteMetrics({ onEvent: (e) => events.push(e), recentLimit: 3, sqlLength: 12 });
  metrics.record("query", "select", 0.08, { rows: 2, sql: "SELECT * FROM sessions WHERE id = ?" });
  metrics.record("write", "insert_message", 0.2, { rows: 1, sql: "INSERT INTO messages VALUES(?, ?)" });
  metrics.record("commit", "commit", 0.5);
  metrics.record("write", "insert_message", 0.3, { ok: false, error: "SQLITE_CONSTRAINT" });
  metrics.record("cold_start", "cold_start", 12.5, { bytes: 4096, phases: { lease_acquire: 2, local_copy: 10.5 } });

  const snap = metrics.snapshot();
  assert.equal(snap.enabled, true);
  assert.equal(snap.query.count, 1);
  assert.equal(snap.write.count, 2);
  assert.equal(snap.write.errors, 1);
  assert.equal(snap.commit.count, 1);
  assert.equal(snap.cold_start.count, 1);
  assert.deepEqual(snap.cold_start.lastPhases, { lease_acquire: 2, local_copy: 10.5 });
  assert.equal(snap.byOp["query:select"].count, 1);
  assert.equal(snap.byOp["write:insert_message"].count, 2);
  assert.equal(snap.total.count, 5);
  assert.equal(snap.total.errors, 1);
  assert.equal(snap.recent.length, 3);
  assert.equal(snap.recent[0].category, "commit");
  assert.equal(snap.recent[1].ok, false);
  assert.equal(snap.recent[2].category, "cold_start");
  assert.equal(events.length, 5);
  assert.equal(events[0].sql, "SELECT * FRO");
  assert.ok(events[0].sql!.length <= 12);
  assert.equal(snap.query.p50Ms >= 0.05, true);
  assert.equal(snap.query.maxMs, 0.08);

  metrics.reset();
  const reset = metrics.snapshot();
  assert.equal(reset.total.count, 0);
  assert.equal(reset.cold_start.count, 0);
  assert.equal(reset.recent.length, 0);
});

test("SnapshotApplySync optional metrics observe cold start, query, write, commit and maintenance", () => {
  const dir = tempDir("nv-metrics-sync-");
  const durableDir = path.join(dir, "durable");
  const localPath = path.join(dir, "hot", "hot.db");
  const seen: SqliteMetricEvent[] = [];
  const db = openSnapshotApplyDatabaseSync({
    localPath,
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: { onEvent: (e) => seen.push(e), recentLimit: 32, sqlLength: 60 },
  });
  try {
    assert.ok(db.metricsSnapshot());
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    const ins = db.prepare("INSERT INTO t(id, v) VALUES(?, ?)");
    ins.run(1, "one");
    db.exec("BEGIN IMMEDIATE");
    ins.run(2, "two");
    db.exec("COMMIT");
    const row = db.prepare("SELECT v FROM t WHERE id = ?").get(1) as any;
    assert.equal(row.v, "one");
    const rows = db.prepare("SELECT v FROM t ORDER BY id").all() as any[];
    assert.equal(rows.length, 2);
    assert.throws(() => ins.run(1, "duplicate"));
    db.flush();

    const snap = db.metricsSnapshot()!;
    assert.equal(snap.cold_start.count, 1);
    assert.ok(snap.cold_start.avgMs >= 0);
    assert.ok(snap.cold_start.lastPhases && "lease_acquire" in snap.cold_start.lastPhases);
    assert.ok(snap.write.count >= 3, "create + two inserts + failed duplicate");
    assert.ok(snap.write.errors >= 1);
    assert.ok(snap.query.count >= 2);
    assert.ok(snap.commit.count >= 1);
    assert.ok(snap.byOp["write:insert_t"]);
    assert.ok(snap.byOp["query:select"]);
    assert.ok(snap.byOp["commit:commit"]);
    assert.ok(snap.byOp["maintenance:patch_apply"], "flush applied a patch");
    assert.equal(snap.total.count, snap.cold_start.count + snap.query.count + snap.write.count + snap.commit.count + snap.maintenance.count);
    assert.ok(seen.some((e) => e.category === "commit"));
    assert.ok(seen.some((e) => e.category === "write"));
    assert.ok(seen.some((e) => e.category === "query" && e.sql));
    assert.ok(seen.some((e) => e.category === "maintenance" && e.op === "patch_apply"));

    db.resetMetrics();
    assert.equal(db.metricsSnapshot()!.total.count, 0);
  } finally {
    db.close();
  }

  const off = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "hot2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(off.metricsSnapshot(), null);
    off.prepare("SELECT COUNT(*) AS n FROM t").get();
    off.resetMetrics();
  } finally {
    off.close();
  }
  removeDir(dir);
});

test("SnapshotApplyDatabase async optional metrics observe init, read and write", async () => {
  const dir = tempDir("nv-metrics-async-");
  const durableDir = path.join(dir, "durable");
  const db = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "hot", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: true,
  });
  try {
    await db.write(
      (tx) => {
        tx.exec("CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT)");
        tx.prepare("INSERT INTO kv(k, v) VALUES(?, ?)").run("a", "1");
      },
      { op_name: "init_schema", op_group: "turn_write", sql_text: "INSERT INTO kv" },
    );
    const value = await db.read((tx) => tx.prepare("SELECT v FROM kv WHERE k = ?").get("a"), {
      op_name: "query_kv",
      sql_text: "SELECT v FROM kv WHERE k = ?",
    });
    assert.equal((value as any).v, "1");

    const snap = db.metricsSnapshot()!;
    assert.equal(snap.cold_start.count, 1);
    assert.ok(snap.cold_start.lastPhases && Object.keys(snap.cold_start.lastPhases).length > 0);
    assert.equal(snap.write.count, 1);
    assert.equal(snap.byOp["write:init_schema"].count, 1);
    assert.equal(snap.query.count, 1);
    assert.equal(snap.byOp["query:query_kv"].count, 1);
  } finally {
    await db.close();
  }
  removeDir(dir);
});
