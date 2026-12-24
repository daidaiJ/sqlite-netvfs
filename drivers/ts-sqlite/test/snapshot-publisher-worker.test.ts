import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import { openSnapshotApplyDatabase, openSnapshotApplyDatabaseSync } from "../src/index.ts";

function tempDir(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function removeDir(dir: string): void {
  try {
    fs.rmSync(dir, { recursive: true, force: true });
  } catch {
    // best effort on Windows while worker handles unwind
  }
}

/** Block the main JS thread so no timers or event-loop callbacks can run. */
function blockMainThread(ms: number): void {
  const signal = new Int32Array(new SharedArrayBuffer(4));
  Atomics.wait(signal, 0, 0, ms);
}

async function waitFor(predicate: () => boolean, message: string, timeoutMs = 5000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
  throw new Error(message);
}

function snapshotRows(file: string, sql: string): any[] {
  const db = new DatabaseSync(file, { readOnly: true });
  try {
    return db.prepare(sql).all() as any[];
  } finally {
    db.close();
  }
}

function stealOwner(durableDir: string): void {
  const now = Date.now();
  fs.writeFileSync(
    path.join(durableDir, "owner.json"),
    JSON.stringify(
      {
        token: "other-pod-token",
        epoch: 901,
        hostname: "other-openclaw-pod",
        pid: 1,
        boot_id: "other-boot",
        pid_ns: "pid:[4026539999]",
        acquired_at_ms: now,
        expires_at_ms: now + 60_000,
        ttl_ms: 60_000,
      },
      null,
      2,
    ) + "\n",
  );
}

test("SnapshotApplySync worker publishes incremental patches while the main thread is blocked", async () => {
  const dir = tempDir("nv-publisher-worker-");
  const durableDir = path.join(dir, "durable");
  const localPath = path.join(dir, "local", "hot.db");
  const db = openSnapshotApplyDatabaseSync({
    localPath,
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: true,
    tickIntervalMs: 5,
    syncStallTimeoutMs: 5000,
    runtimeOps: false,
    metrics: false,
    policy: { delta_flush_interval_ms: 5 },
  });
  try {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    db.prepare("INSERT INTO t(v) VALUES(?)").run("before-block");
    await waitFor(() => db.getState().seq >= 1, "worker did not publish initial write");
    const beforeSeq = db.getState().seq;
    const beforePatches = db.stats().counters.patchesWritten;

    db.prepare("INSERT INTO t(v) VALUES(?)").run("during-block");
    // Hold the main thread with no event-loop turns until the worker publishes.
    // Windows fsync can take a few hundred ms under parallel test load, so the
    // blocking window is extended synchronously instead of using a fixed sleep.
    blockMainThread(300);
    const deadline = Date.now() + 5000;
    while (db.getState().seq <= beforeSeq && Date.now() < deadline) {
      blockMainThread(20);
    }

    const state = db.getState();
    assert.ok(
      state.seq > beforeSeq,
      `worker should advance durable seq while blocked (before=${beforeSeq}, after=${state.seq})`,
    );
    const rows = snapshotRows(path.join(durableDir, "snapshot.db"), "SELECT v FROM t ORDER BY id");
    assert.deepEqual(
      rows.map((r) => r.v),
      ["before-block", "during-block"],
    );
    const stats = db.stats();
    assert.ok(stats.counters.patchesWritten > beforePatches, "worker patch counter is merged");
    assert.ok(stats.counters.pagesApplied >= 1, "worker page counter is merged");
    assert.ok(stats.counters.snapshotApplyBytes > 0, "worker apply bytes are merged");
    assert.equal(db.syncStatus().stalled, false);
  } finally {
    db.close();
    removeDir(dir);
  }
});

test("SnapshotApplySync worker keeps the watchdog healthy while the main thread is blocked", async () => {
  const dir = tempDir("nv-publisher-watchdog-");
  const durableDir = path.join(dir, "durable");
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: true,
    tickIntervalMs: 5,
    syncStallTimeoutMs: 100,
    runtimeOps: false,
    metrics: false,
    policy: { delta_flush_interval_ms: 5 },
  });
  try {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    db.prepare("INSERT INTO t(v) VALUES(?)").run("one");
    await waitFor(
      () => db.syncStatus().pendingSinceMs === null && db.getState().seq >= 1,
      "worker did not publish initial write",
    );

    db.prepare("INSERT INTO t(v) VALUES(?)").run("two");
    blockMainThread(300);
    const deadline = Date.now() + 5000;
    while (db.syncStatus().pendingSinceMs !== null && Date.now() < deadline) {
      blockMainThread(20);
    }

    // The worker kept durable publication moving during the block, so the
    // pending-write watchdog must observe that success on the next write.
    db.prepare("INSERT INTO t(v) VALUES(?)").run("three");
    db.flush();
    assert.equal(db.syncStatus().stalled, false);
    assert.equal(db.syncStatus().stalls, 0);
    const rows = snapshotRows(path.join(durableDir, "snapshot.db"), "SELECT v FROM t ORDER BY id");
    assert.deepEqual(
      rows.map((r) => r.v),
      ["one", "two", "three"],
    );
  } finally {
    db.close();
    removeDir(dir);
  }
});

test("SnapshotApply worker publishes incremental patches while the main thread is blocked", async () => {
  const dir = tempDir("nv-async-publisher-worker-");
  const durableDir = path.join(dir, "durable");
  const localPath = path.join(dir, "local", "hot.db");
  const db = await openSnapshotApplyDatabase({
    localPath,
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: true,
    tickIntervalMs: 5,
    syncStallTimeoutMs: 5000,
    runtimeOps: false,
    metrics: false,
    policy: { delta_flush_interval_ms: 5 },
  });
  try {
    await db.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      tx.run("INSERT INTO t(v) VALUES(?)", "before-block");
    });
    await waitFor(() => db.getState().seq >= 1, "worker did not publish initial write");
    const beforeSeq = db.getState().seq;
    const beforePatches = db.stats().counters.patchesWritten;

    await db.write((tx: any) => tx.run("INSERT INTO t(v) VALUES(?)", "during-block"));
    blockMainThread(300);
    const deadline = Date.now() + 5000;
    while (db.getState().seq <= beforeSeq && Date.now() < deadline) {
      blockMainThread(20);
    }

    const state = db.getState();
    assert.ok(
      state.seq > beforeSeq,
      `worker should advance durable seq while blocked (before=${beforeSeq}, after=${state.seq})`,
    );
    const rows = snapshotRows(path.join(durableDir, "snapshot.db"), "SELECT v FROM t ORDER BY id");
    assert.deepEqual(
      rows.map((r) => r.v),
      ["before-block", "during-block"],
    );
    const stats = db.stats();
    assert.ok(stats.counters.patchesWritten > beforePatches, "worker patch counter is merged");
    assert.ok(stats.counters.pagesApplied >= 1, "worker page counter is merged");
    assert.ok(stats.counters.snapshotApplyBytes > 0, "worker apply bytes are merged");
    assert.equal(db.syncStatus().stalled, false);
  } finally {
    await db.close();
  }

  const restored = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "restored", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    assert.equal(restored.restoreInfo.source, "durable");
    const rows = await restored.read((tx: any) => tx.all("SELECT id, v FROM t ORDER BY id"));
    assert.deepEqual(
      (rows as any[]).map((r) => [r.id, r.v]),
      [
        [1, "before-block"],
        [2, "during-block"],
      ],
    );
  } finally {
    await restored.close();
    removeDir(dir);
  }
});

test("SnapshotApply worker keeps the watchdog healthy while the main thread is blocked", async () => {
  const dir = tempDir("nv-async-publisher-watchdog-");
  const durableDir = path.join(dir, "durable");
  const db = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: true,
    tickIntervalMs: 5,
    syncStallTimeoutMs: 100,
    runtimeOps: false,
    metrics: false,
    policy: { delta_flush_interval_ms: 5 },
  });
  try {
    await db.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      tx.run("INSERT INTO t(v) VALUES(?)", "one");
    });
    await waitFor(
      () => db.syncStatus().pendingSinceMs === null && db.getState().seq >= 1,
      "worker did not publish initial write",
    );

    await db.write((tx: any) => tx.run("INSERT INTO t(v) VALUES(?)", "two"));
    blockMainThread(300);
    const deadline = Date.now() + 5000;
    while (db.syncStatus().pendingSinceMs !== null && Date.now() < deadline) {
      blockMainThread(20);
    }

    await db.write((tx: any) => tx.run("INSERT INTO t(v) VALUES(?)", "three"));
    await db.flush();
    assert.equal(db.syncStatus().stalled, false);
    assert.equal(db.syncStatus().stalls, 0);
    const rows = snapshotRows(path.join(durableDir, "snapshot.db"), "SELECT v FROM t ORDER BY id");
    assert.deepEqual(
      rows.map((r) => r.v),
      ["one", "two", "three"],
    );
  } finally {
    await db.close();
    removeDir(dir);
  }
});

test("SnapshotApply worker fences durable publication when the lease is stolen", async () => {
  const dir = tempDir("nv-async-publisher-fence-");
  const durableDir = path.join(dir, "durable");
  const db = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
    policy: { delta_flush_interval_ms: 20 },
  });
  try {
    await db.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      tx.run("INSERT INTO t(v) VALUES(?)", "stolen");
    });
    stealOwner(durableDir);

    await assert.rejects(
      db.flush(),
      (e: any) => e?.code === "ERR_FENCED" && e?.reason === "owner_changed",
    );
    assert.equal(db.stats().fenced, true);
    assert.match(String(db.stats().lastError ?? ""), /ERR_FENCED/);
    await assert.rejects(
      db.write((tx: any) => tx.run("INSERT INTO t(v) VALUES(?)", "blocked")),
      (e: any) => e?.code === "ERR_FENCED",
    );
    const state = JSON.parse(fs.readFileSync(path.join(durableDir, "state.json"), "utf8"));
    assert.equal(state.seq, 0, "fenced worker must not advance durable state");
  } finally {
    await db.close();
    removeDir(dir);
  }
});

test("SnapshotApplySync worker fences durable publication when the lease is stolen", () => {
  const dir = tempDir("nv-publisher-fence-");
  const durableDir = path.join(dir, "durable");
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
    policy: { delta_flush_interval_ms: 20 },
  });
  try {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    db.prepare("INSERT INTO t(v) VALUES(?)").run("stolen");
    stealOwner(durableDir);

    assert.throws(
      () => db.flush(),
      (e: any) => e?.code === "ERR_FENCED" && e?.reason === "owner_changed",
    );
    assert.equal(db.stats().fenced, true);
    assert.match(String(db.stats().lastError ?? ""), /ERR_FENCED/);
    assert.throws(
      () => db.prepare("INSERT INTO t(v) VALUES(?)").run("blocked"),
      (e: any) => e?.code === "ERR_FENCED",
    );
    const state = JSON.parse(fs.readFileSync(path.join(durableDir, "state.json"), "utf8"));
    assert.equal(state.seq, 0, "fenced worker must not advance durable state");
  } finally {
    db.close();
    removeDir(dir);
  }
});
