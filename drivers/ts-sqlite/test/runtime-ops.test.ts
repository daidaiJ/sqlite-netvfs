import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import { openSnapshotApplyDatabase, RuntimeOpsRecorder } from "../src/index.ts";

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

test("SnapshotApply records table-driven runtime ops and attributes cold-start and history-read bottlenecks", async () => {
  const dir = tempDir("nv-runtime-ops-");
  const durableDir = path.join(dir, "durable");
  const exportPath = path.join(dir, "runtime-ops-summary.json");
  const localPath = path.join(dir, "local", "hot.db");
  const db = await openSnapshotApplyDatabase({
    localPath,
    fastLocalPath: true,
    durableDir,
    autoStart: false,
    leaseTtlMs: 5000,
    runtimeOps: { dbPath: path.join(dir, "local", "runtime-ops.db"), exportPath },
  });
  let firstSeq = 0;
  try {
    await db.write((tx: any) => {
      tx.exec("CREATE TABLE sessions(id INTEGER PRIMARY KEY, agent TEXT, updated_at INTEGER, summary TEXT)");
      tx.exec("CREATE TABLE messages(id INTEGER PRIMARY KEY AUTOINCREMENT, session_id INTEGER, ts INTEGER, role TEXT, content TEXT)");
      tx.exec("CREATE INDEX idx_messages_session_ts ON messages(session_id, ts)");
      for (let i = 1; i <= 20; i++) {
        tx.run("INSERT INTO sessions(id, agent, updated_at, summary) VALUES(?, ?, ?, ?)", i, `agent-${i % 4}`, 1000 + i, `summary ${i}`);
      }
      for (let m = 1; m <= 120; m++) {
        tx.run(
          "INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)",
          (m % 20) + 1,
          2000 + m,
          m % 2 ? "user" : "assistant",
          `message body ${m} `.repeat(5),
        );
      }
    });
    await db.flush();
    firstSeq = db.getState().seq;
    assert.ok(firstSeq >= 1);

    const recentSql = "SELECT id, agent, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20";
    await db.read((tx: any) => tx.all(recentSql), {
      phase: "warm",
      op_group: "history_read",
      op_name: "query_recent_sessions",
      sql_text: recentSql,
    });
    const msgSql = "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50";
    await db.read((tx: any) => tx.all(msgSql, 1), {
      phase: "warm",
      op_group: "history_read",
      op_name: "query_session_last50",
      sql_text: msgSql,
    });
    const coveringSql = "SELECT session_id, ts FROM messages WHERE session_id = ? ORDER BY ts LIMIT 10";
    await db.read((tx: any) => tx.all(coveringSql, 1), {
      phase: "warm",
      op_group: "history_read",
      op_name: "query_session_ts_covering",
      sql_text: coveringSql,
    });

    const summary = db.runtimeOpsSummary();
    assert.ok(summary.ops.some((o) => o.op_name === "cold_start" && o.phase === "cold_start"));
    assert.ok(summary.cold_start.some((p) => p.phase === "lease_acquire"));
    assert.ok(
      summary.cold_start.some((p) => p.phase === "import_snapshot" || p.phase === "local_copy"),
    );
    assert.equal(summary.cold_start.some((p) => p.phase === "db_open"), true);
    assert.ok(summary.history_reads.some((o) => o.op_name === "query_session_last50"));
    assert.ok(summary.query_plans.length >= 2);
    const recentPlan = summary.query_plans.find((p) => p.sql_text === recentSql);
    assert.ok(recentPlan, "query plan recorded for recent sessions");
    assert.equal(recentPlan!.uses_index, 0, "ORDER BY updated_at without index is a scan");
    const msgPlan = summary.query_plans.find((p) => p.sql_text === msgSql);
    assert.ok(msgPlan);
    assert.equal(msgPlan!.uses_index, 1, "(session_id, ts) index requires table lookup for content");

    const recentCause = db.runtimeOpsRootCause("query_recent_sessions");
    assert.equal(recentCause.dominant, "sql_scan");
    assert.ok(recentCause.breakdown[0].pct > 50);
    const msgCause = db.runtimeOpsRootCause("query_session_last50");
    assert.equal(msgCause.dominant, "sql_table_lookup");
    const coveringCause = db.runtimeOpsRootCause("query_session_ts_covering");
    assert.equal(coveringCause.dominant, "sql_index_lookup");
    const coldCause = db.runtimeOpsRootCause("cold_start");
    assert.ok(
      ["nfs_write", "nfs_read", "metadata_rpc", "local_io", "local_fsync", "verify_cpu"].includes(
        coldCause.dominant || "",
      ),
    );
  } finally {
    await db.close();
  }

  assert.equal(fs.existsSync(exportPath), true, "summary exported on close");
  const exported = JSON.parse(fs.readFileSync(exportPath, "utf8"));
  assert.ok(Array.isArray(exported.root_causes));
  assert.ok(
    exported.root_causes.some(
      (r: any) =>
        r.op_name === "patch_apply" && ["nfs_write", "local_io", "metadata_rpc"].includes(r.dominant),
    ),
  );
  const patchApply = exported.root_causes.find((r: any) => r.op_name === "patch_apply");
  assert.ok(patchApply.breakdown.some((b: any) => b.bottleneck === "nfs_write" && b.pct > 0));

  // Cold restore in a fresh local directory records recover/local copy/quick_check phases.
  const restored = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "local-cold", "hot.db"),
    fastLocalPath: true,
    durableDir,
    autoStart: false,
    leaseTtlMs: 5000,
    runtimeOps: { dbPath: path.join(dir, "local-cold", "runtime-ops.db") },
  });
  try {
    assert.equal(restored.restoreInfo.source, "durable");
    const coldSql = "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50";
    await restored.read((tx: any) => tx.all(coldSql, 1), {
      phase: "cold_start",
      op_group: "history_read",
      op_name: "query_session_last50",
      sql_text: coldSql,
    });
    const coldSummary = restored.runtimeOpsSummary();
    const phases = coldSummary.cold_start.map((p) => p.phase);
    assert.ok(phases.includes("recover_patches"));
    assert.ok(phases.includes("local_copy"));
    assert.ok(phases.includes("quick_check"));
    const copyPhase = coldSummary.cold_start.find((p) => p.phase === "local_copy")!;
    assert.ok((copyPhase.bytes ?? 0) > 0);
    assert.ok(coldSummary.root_causes.some((r) => r.op_name === "cold_start" && r.dominant !== null));
    const coldQuery = coldSummary.root_causes.find(
      (r) => r.op_name === "query_session_last50" && r.phase === "cold_start",
    );
    assert.equal(coldQuery?.dominant, "sql_table_lookup");
  } finally {
    await restored.close();
  }
  removeDir(dir);
});

test("RuntimeOpsRecorder buffers ops and exports root-cause breakdown", () => {
  const dir = tempDir("nv-runtime-rec-");
  const recorder = new RuntimeOpsRecorder({ dbPath: path.join(dir, "ops.db"), traceId: "t1" });
  try {
    const id = recorder.recordOp({
      phase: "warm",
      op_group: "history_read",
      op_name: "query_demo",
      duration_ms: 3.5,
      rows_returned: 10,
    });
    recorder.recordSpan(id, { span_kind: "sql_exec", duration_ms: 2.5, bottleneck: "sql_scan" });
    recorder.recordSpan(id, { span_kind: "page_fetch", duration_ms: 1.0, bottleneck: "cache_miss" });
    const cause = recorder.rootCause("query_demo");
    assert.equal(cause.samples, 1);
    assert.equal(cause.dominant, "sql_scan");
    assert.equal(cause.breakdown[0].pct, 71.429);
    const summary = recorder.exportSummary();
    assert.equal(summary.ops[0].op_name, "query_demo");
    assert.equal(summary.root_causes[0].dominant, "sql_scan");
  } finally {
    recorder.close();
    removeDir(dir);
  }
});
