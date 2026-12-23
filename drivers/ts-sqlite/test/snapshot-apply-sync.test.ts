import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import {
  listPatchFiles,
  openOpenClawSnapshotApplyDatabaseSync,
  openSnapshotApplyDatabaseSync,
  type SnapshotApplySyncDatabase,
} from "../src/index.ts";

function tempDir(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function removeDir(dir: string): void {
  try {
    fs.rmSync(dir, { recursive: true, force: true });
  } catch {
    // best effort on Windows when handles are still unwinding
  }
}

function quickCheck(file: string): string {
  const db = new DatabaseSync(file, { readOnly: true });
  try {
    const row = db.prepare("PRAGMA quick_check").get();
    return String((row as any)?.quick_check ?? Object.values(row ?? {})[0] ?? "");
  } finally {
    db.close();
  }
}

function snapshotRows(file: string, sql: string): any[] {
  const db = new DatabaseSync(file, { readOnly: true });
  try {
    return db.prepare(sql).all() as any[];
  } finally {
    db.close();
  }
}

function openDb(dir: string, name: string, extra: Record<string, any> = {}): SnapshotApplySyncDatabase {
  return openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, `${name}-local`, "hot.db"),
    fastLocalPath: true,
    durableDir: path.join(dir, `${name}-durable`),
    leaseTtlMs: 5000,
    tickIntervalMs: 10,
    autoStart: false,
    policy: {
      delta_flush_interval_ms: 20,
      max_delta_pages: 256,
      max_delta_bytes: 1024 * 1024,
      local_storage_limit_bytes: 64 * 1024 * 1024,
    },
    ...extra,
  });
}

test("SnapshotApplySync exposes DatabaseSync prepare/exec and restores on cold open", () => {
  const dir = tempDir("nv-snapsync-basic-");
  const durableDir = path.join(dir, "basic-durable");
  const db = openDb(dir, "basic");
  try {
    assert.equal(db.isOpen, true);
    assert.equal(db.restoreInfo.source, "empty");

    db.exec("CREATE TABLE sessions(id INTEGER PRIMARY KEY, title TEXT NOT NULL)");
    db.exec("CREATE TABLE messages(id INTEGER PRIMARY KEY AUTOINCREMENT, session_id INTEGER, body TEXT)");
    const insSession = db.prepare("INSERT INTO sessions(id, title) VALUES(?, ?)");
    insSession.run(1, "hello");
    const info = db.prepare("INSERT INTO messages(session_id, body) VALUES(?, ?)").run(1, "world");
    assert.equal(Number(info.changes), 1);
    db.exec("BEGIN IMMEDIATE");
    db.prepare("INSERT INTO messages(session_id, body) VALUES(?, ?)").run(1, "second");
    db.exec("COMMIT");
    db.flush();

    assert.ok(db.getState().seq >= 1, "state seq advanced after flush");
    assert.ok(listPatchFiles(db.patchesDir).length <= 1, "applied patches are pruned");
    assert.equal(quickCheck(db.snapshotPath), "ok");
    const rows = snapshotRows(db.snapshotPath, "SELECT body FROM messages ORDER BY id");
    assert.deepEqual(
      rows.map((r) => r.body),
      ["world", "second"],
    );
  } finally {
    db.close();
  }

  const restored = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "basic-local-2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  try {
    assert.equal(restored.restoreInfo.source, "durable");
    assert.equal(restored.isOpen, true);
    const row = restored.prepare("SELECT body FROM messages ORDER BY id LIMIT 1").get() as any;
    assert.equal(row.body, "world");
    const all = restored.prepare("SELECT body FROM messages ORDER BY id").all() as any[];
    assert.deepEqual(
      all.map((r) => r.body),
      ["world", "second"],
    );
    const count = restored.prepare("SELECT COUNT(*) AS n FROM sessions").get() as any;
    assert.equal(Number(count.n), 1);
    const stmt = restored.prepare("SELECT body FROM messages WHERE session_id = ?");
    assert.deepEqual(
      stmt.all(1).map((r: any) => r.body),
      ["world", "second"],
    );
  } finally {
    restored.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync replays a pending patch after a simulated crash before apply/state advance", () => {
  const dir = tempDir("nv-snapsync-recover-");
  const durableDir = path.join(dir, "recover-durable");
  const localPath = path.join(dir, "recover-local", "hot.db");
  const db = openSnapshotApplyDatabaseSync({
    localPath,
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  let backupSnapshot: string;
  let backupState: string;
  try {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
    db.prepare("INSERT INTO t(id, v) VALUES(1, 'one')").run();
    db.flush();
    const stateAfterFirst = db.getState();
    assert.ok(stateAfterFirst.seq >= 1);
    backupSnapshot = path.join(dir, "backup.db");
    backupState = path.join(dir, "backup-state.json");
    fs.copyFileSync(db.snapshotPath, backupSnapshot);
    fs.copyFileSync(db.statePath, backupState);

    db.prepare("INSERT INTO t(id, v) VALUES(2, 'two')").run();
    db.flush();
    assert.ok(db.getState().seq > stateAfterFirst.seq);
  } finally {
    db.close();
  }

  const patches = listPatchFiles(path.join(durableDir, "patches"));
  assert.equal(patches.length, 1, "only the latest applied patch is retained");
  assert.ok(patches[0].seq > JSON.parse(fs.readFileSync(backupState, "utf8")).seq);

  // Roll the durable snapshot back to the pre-patch image, keeping the newer patch file.
  fs.copyFileSync(backupSnapshot, path.join(durableDir, "snapshot.db"));
  fs.copyFileSync(backupState, path.join(durableDir, "state.json"));

  const recovered = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "recover-local-2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  try {
    assert.equal(recovered.restoreInfo.source, "durable");
    assert.equal(recovered.restoreInfo.recovered_patches, 1);
    assert.ok(recovered.restoreInfo.recovered_pages > 0);
    const rows = recovered.prepare("SELECT id, v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => [r.id, r.v]),
      [
        [1, "one"],
        [2, "two"],
      ],
    );
    assert.equal(recovered.getState().seq, patches[0].seq);
    assert.equal(quickCheck(recovered.snapshotPath), "ok");
  } finally {
    recovered.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync enforces the single-writer lease and allows reopen after close", () => {
  const dir = tempDir("nv-snapsync-lease-");
  const durableDir = path.join(dir, "lease-durable");
  const first = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "lease-local-1", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  try {
    first.exec("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    first.flush();
    assert.throws(
      () =>
        openSnapshotApplyDatabaseSync({
          localPath: path.join(dir, "lease-local-2", "hot.db"),
          fastLocalPath: true,
          durableDir,
          leaseTtlMs: 5000,
          autoStart: false,
        }),
      (e: any) => e?.code === "ERR_LEASE_HELD",
    );
  } finally {
    first.close();
  }

  const second = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "lease-local-2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  try {
    second.prepare("INSERT INTO t(id) VALUES(1)").run();
    second.flush();
    assert.equal(second.fenced, false);
    assert.equal(second.getState().seq >= 1, true);
    assert.equal(quickCheck(second.snapshotPath), "ok");
  } finally {
    second.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync records runtime ops, query plans and bottleneck attribution from sync queries", () => {
  const dir = tempDir("nv-snapsync-ops-");
  const durableDir = path.join(dir, "ops-durable");
  const exportPath = path.join(dir, "ops-summary.json");
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "ops-local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: { dbPath: path.join(dir, "ops-local", "runtime-ops.db"), exportPath },
  });
  try {
    db.exec("CREATE TABLE sessions(id INTEGER PRIMARY KEY, agent TEXT, updated_at INTEGER, summary TEXT)");
    db.exec(
      "CREATE TABLE messages(id INTEGER PRIMARY KEY AUTOINCREMENT, session_id INTEGER, ts INTEGER, role TEXT, content TEXT)",
    );
    db.exec("CREATE INDEX idx_messages_session_ts ON messages(session_id, ts)");
    db.exec("BEGIN IMMEDIATE");
    const insSession = db.prepare("INSERT INTO sessions(id, agent, updated_at, summary) VALUES(?, ?, ?, ?)");
    const insMessage = db.prepare("INSERT INTO messages(session_id, ts, role, content) VALUES(?, ?, ?, ?)");
    for (let i = 1; i <= 20; i++) {
      insSession.run(i, `agent-${i % 4}`, 1000 + i, `summary ${i}`);
    }
    for (let m = 1; m <= 120; m++) {
      insMessage.run(
        (m % 20) + 1,
        2000 + m,
        m % 2 ? "user" : "assistant",
        `message body ${m} `.repeat(5),
      );
    }
    db.exec("COMMIT");
    db.flush();

    const recentSql = "SELECT id, agent, updated_at FROM sessions ORDER BY updated_at DESC LIMIT 20";
    const recent = db.prepare(recentSql).all() as any[];
    assert.equal(recent.length, 20);

    const msgSql = "SELECT id, ts, role, content FROM messages WHERE session_id = ? ORDER BY ts DESC LIMIT 50";
    const history = db.prepare(msgSql).all(1) as any[];
    assert.ok(history.length > 0);

    const summary = db.runtimeOpsSummary();
    assert.ok(summary.ops.some((o) => o.op_name === "cold_start" && o.phase === "cold_start"));
    assert.ok(summary.cold_start.some((p) => p.phase === "lease_acquire"));
    assert.ok(summary.cold_start.some((p) => p.phase === "import_snapshot"));
    assert.ok(summary.ops.some((o) => o.op_name === "insert_session" && o.op_group === "turn_write"));
    assert.ok(summary.ops.some((o) => o.op_name === "insert_message"));
    assert.ok(summary.ops.some((o) => o.op_name === "patch_apply" && o.op_group === "maintenance"));
    assert.ok(summary.history_reads.some((o) => o.op_name === "query_recent_sessions"));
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
    const msgCause = db.runtimeOpsRootCause("query_session_last50");
    assert.equal(msgCause.dominant, "sql_table_lookup");
    const coldCause = db.runtimeOpsRootCause("cold_start");
    assert.ok(
      ["nfs_write", "metadata_rpc", "nfs_read", "local_io", "local_fsync", "verify_cpu"].includes(
        coldCause.dominant || "",
      ),
    );
  } finally {
    db.close();
  }

  assert.equal(fs.existsSync(exportPath), true, "summary exported on close");
  const exported = JSON.parse(fs.readFileSync(exportPath, "utf8"));
  const patchApply = exported.root_causes.find((r: any) => r.op_name === "patch_apply");
  assert.ok(patchApply);
  assert.ok(["nfs_write", "local_io", "metadata_rpc"].includes(patchApply.dominant));
  assert.ok(patchApply.breakdown.some((b: any) => b.bottleneck === "nfs_write" && b.pct > 0));
  removeDir(dir);
});

test("OpenClaw sync SnapshotApply adapter rejects unsupported storage and uses local WAL", () => {
  const dir = tempDir("nv-snapsync-adapter-");
  assert.throws(
    () =>
      openOpenClawSnapshotApplyDatabaseSync(
        path.join(dir, "local", "hot.db"),
        path.join(dir, "durable"),
        { storageKind: "unsupported", autoStart: false, leaseTtlMs: 5000 },
      ),
    /SSHFS/,
  );
  const db = openOpenClawSnapshotApplyDatabaseSync(
    path.join(dir, "local", "hot.db"),
    path.join(dir, "durable"),
    { storageKind: "shared_network", fastLocalPath: true, autoStart: false, leaseTtlMs: 5000, tickIntervalMs: 10 },
  );
  try {
    db.exec("CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    db.prepare("INSERT INTO kv(k, v) VALUES('boot', 'ok')").run();
    const journal = db.prepare("PRAGMA journal_mode").get() as any;
    assert.equal(String(journal.journal_mode).toLowerCase(), "wal");
    db.flush();
    assert.equal(quickCheck(db.snapshotPath), "ok");
    const rows = snapshotRows(db.snapshotPath, "SELECT v FROM kv WHERE k = 'boot'");
    assert.equal(rows[0].v, "ok");
    assert.equal(db.fenced, false);
  } finally {
    db.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync defaults to direct SQLite on a local durable path", () => {
  const dir = tempDir("nv-snapsync-direct-");
  const localPath = path.join(dir, "local", "hot.db");
  const durableDir = path.join(dir, "durable");
  const db = openSnapshotApplyDatabaseSync({
    localPath,
    durableDir,
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(db.mode, "direct");
    assert.equal(db.restoreInfo.mode, "direct");
    assert.equal(db.restoreInfo.source, "empty");
    assert.equal(fs.existsSync(path.dirname(localPath)), false, "local hot dir is untouched");
    assert.equal(fs.existsSync(db.patchesDir), false);
    assert.equal(fs.existsSync(db.statePath), false);
    assert.equal(fs.existsSync(path.join(durableDir, "owner.json")), false);
    assert.equal(fs.existsSync(db.snapshotPath), true, "database is written directly at durableDir/snapshot.db");

    const journal = db.prepare("PRAGMA journal_mode").get() as any;
    assert.equal(String(journal.journal_mode).toLowerCase(), "wal");
    db.exec("CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    db.prepare("INSERT INTO kv(k, v) VALUES('boot', 'ok')").run();
    db.flush();
    assert.equal(quickCheck(db.snapshotPath), "ok");
    assert.deepEqual(
      snapshotRows(db.snapshotPath, "SELECT v FROM kv WHERE k = 'boot'").map((r) => r.v),
      ["ok"],
    );
    assert.equal(db.getState().seq, 0);
  } finally {
    db.close();
  }

  const restored = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "other", "hot.db"),
    durableDir,
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(restored.mode, "direct");
    assert.equal(restored.restoreInfo.source, "durable");
    const row = restored.prepare("SELECT v FROM kv WHERE k = 'boot'").get() as any;
    assert.equal(row.v, "ok");
  } finally {
    restored.close();
  }
  removeDir(dir);
});

test("SnapshotApplySync fastLocalPath keeps the local-hot layout on a local durable path", () => {
  const dir = tempDir("nv-snapsync-fastlocal-");
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "local", "hot.db"),
    durableDir: path.join(dir, "durable"),
    fastLocalPath: true,
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(db.mode, "snapshot-apply");
    assert.equal(db.restoreInfo.mode, "snapshot-apply");
    assert.equal(fs.existsSync(db.statePath), true);
    assert.equal(fs.existsSync(db.patchesDir), true);
  } finally {
    db.close();
  }
  removeDir(dir);
});

test("OpenClaw sync SnapshotApply adapter defaults to direct writes on a local durable path", () => {
  const dir = tempDir("nv-snapsync-adapter-direct-");
  const localPath = path.join(dir, "local", "hot.db");
  const durableDir = path.join(dir, "durable");
  const db = openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, {
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(db.mode, "direct");
    assert.equal(db.restoreInfo.mode, "direct");
    assert.equal(fs.existsSync(path.dirname(localPath)), false);
    db.exec("CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT NOT NULL)");
    db.prepare("INSERT INTO kv(k, v) VALUES('a', '1')").run();
    db.flush();
    assert.equal(quickCheck(db.snapshotPath), "ok");
  } finally {
    db.close();
  }
  removeDir(dir);
});
