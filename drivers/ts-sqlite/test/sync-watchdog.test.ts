import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
  SyncWatchdog,
  openDeltaStreamDatabase,
  openSnapshotApplyDatabase,
  openSnapshotApplyDatabaseSync,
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

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

test("SyncWatchdog notifies once at the threshold and reopens after success", () => {
  let now = 1_000;
  const errors: Array<{ code: string; message: string; stalled: boolean }> = [];
  const watchdog = new SyncWatchdog({
    maxStalenessMs: 100,
    now: () => now,
    onSyncError: (err, status) => errors.push({ code: err.code, message: err.message, stalled: status.stalled }),
  });

  watchdog.notePending();
  assert.equal(watchdog.check(), null);
  now = 1_099;
  assert.equal(watchdog.check(), null);

  now = 1_100;
  const err = watchdog.check();
  assert.ok(err);
  assert.equal(err.code, "ERR_SYNC_STALE");
  assert.equal(err.thresholdMs, 100);
  assert.equal(err.stalledMs, 100);
  assert.equal(errors.length, 1);
  assert.equal(errors[0].code, "ERR_SYNC_STALE");
  assert.equal(errors[0].stalled, true);

  assert.throws(
    () => watchdog.assertHealthy(),
    (e: any) => e?.code === "ERR_SYNC_STALE" && e?.thresholdMs === 100,
  );
  assert.equal(errors.length, 1, "callback must not repeat while stalled");
  assert.equal(watchdog.status().stalled, true);
  assert.equal(watchdog.status().healthy, false);

  now = 1_250;
  watchdog.noteSuccess();
  assert.equal(watchdog.status().stalled, false);
  assert.equal(watchdog.status().healthy, true);
  assert.equal(watchdog.status().lastSuccessAtMs, 1_250);
  watchdog.assertHealthy();
});

test("SyncWatchdog records failed sync attempts and times out them without a success", () => {
  let now = 5_000;
  const events: string[] = [];
  const watchdog = new SyncWatchdog({
    maxStalenessMs: 50,
    now: () => now,
    onSyncError: (err) => events.push(`${err.code}:${err.lastError}`),
  });

  watchdog.noteFailure(new Error("EIO: nfs down"));
  const before = watchdog.status();
  assert.equal(before.pendingSinceMs, 5_000);
  assert.equal(before.consecutiveFailures, 1);
  assert.match(before.lastError ?? "", /nfs down/);

  now = 5_049;
  assert.equal(watchdog.check(), null);
  now = 5_050;
  const err = watchdog.check();
  assert.ok(err);
  assert.equal(err.code, "ERR_SYNC_STALE");
  assert.match(err.lastError ?? "", /nfs down/);
  assert.equal(events.length, 1);
  assert.match(events[0], /^ERR_SYNC_STALE:.*nfs down/);
});

test("SyncWatchdog with maxStalenessMs=0 never blocks writes", () => {
  let now = 1_000;
  let calls = 0;
  const watchdog = new SyncWatchdog({
    maxStalenessMs: 0,
    now: () => now,
    onSyncError: () => calls++,
  });
  watchdog.notePending();
  now = 1_000_000;
  assert.equal(watchdog.check(), null);
  watchdog.assertHealthy();
  assert.equal(calls, 0);
  assert.equal(watchdog.status().enabled, false);
});

test("SnapshotApplySync fails closed with ERR_SYNC_STALE and recovers via flush", async () => {
  const dir = tempDir("nv-sync-stall-sync-");
  const errors: Array<{ code: string; pendingSinceMs: number | null }> = [];
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "hot.db"),
    fastLocalPath: true,
    durableDir: path.join(dir, "durable"),
    leaseTtlMs: 5000,
    autoStart: false,
    syncStallTimeoutMs: 40,
    onSyncError: (err, status) => errors.push({ code: err.code, pendingSinceMs: status.pendingSinceMs }),
    policy: { delta_flush_interval_ms: 20 },
  });
  try {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    await sleep(70);

    assert.throws(
      () => db.prepare("INSERT INTO t(v) VALUES(?)").run("blocked"),
      (e: any) => e?.code === "ERR_SYNC_STALE",
    );
    assert.equal(errors.length, 1);
    assert.equal(errors[0].code, "ERR_SYNC_STALE");
    assert.notEqual(errors[0].pendingSinceMs, null);
    assert.equal(db.syncStatus().stalled, true);
    assert.equal(db.stats().sync.stalled, true);

    // Read paths stay available while writes are fenced by the stall watchdog.
    assert.equal(db.prepare("SELECT COUNT(*) AS n FROM t").get()?.n, 0);

    db.flush();
    assert.equal(db.syncStatus().stalled, false);
    db.prepare("INSERT INTO t(v) VALUES(?)").run("allowed");
    db.flush();
    assert.equal(db.prepare("SELECT COUNT(*) AS n FROM t").get()?.n, 1);
  } finally {
    db.close();
    removeDir(dir);
  }
});

test("SnapshotApply async write fails closed with ERR_SYNC_STALE and recovers via flush", async () => {
  const dir = tempDir("nv-sync-stall-async-");
  const errors: string[] = [];
  const db = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "hot.db"),
    fastLocalPath: true,
    durableDir: path.join(dir, "durable"),
    leaseTtlMs: 5000,
    autoStart: false,
    syncStallTimeoutMs: 40,
    onSyncError: (err) => errors.push(err.code),
    policy: { delta_flush_interval_ms: 20 },
  });
  try {
    await db.write((tx: any) => tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"));
    await sleep(70);

    await assert.rejects(
      async () => db.write((tx: any) => tx.run("INSERT INTO t(v) VALUES('blocked')")),
      (e: any) => e?.code === "ERR_SYNC_STALE",
    );
    assert.equal(errors.length, 1);
    assert.equal(db.syncStatus().stalled, true);

    await db.flush();
    assert.equal(db.syncStatus().stalled, false);
    await db.write((tx: any) => tx.run("INSERT INTO t(v) VALUES('allowed')"));
    await db.flush();
    const row = await db.read((tx: any) => tx.get("SELECT COUNT(*) AS n FROM t"));
    assert.equal(Number(row.n), 1);
  } finally {
    await db.close();
    removeDir(dir);
  }
});

test("DeltaStream write fails closed with ERR_SYNC_STALE and recovers via flush", async () => {
  const dir = tempDir("nv-sync-stall-delta-");
  const errors: string[] = [];
  const ds = await openDeltaStreamDatabase({
    localPath: path.join(dir, "hot.db"),
    durableDir: path.join(dir, "durable"),
    autoStart: false,
    syncStallTimeoutMs: 40,
    onSyncError: (err) => errors.push(err.code),
    policy: { delta_flush_interval_ms: 20 },
  });
  try {
    await ds.write((tx: any) => tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)"));
    await sleep(70);

    await assert.rejects(
      async () => ds.write((tx: any) => tx.run("INSERT INTO t(v) VALUES('blocked')")),
      (e: any) => e?.code === "ERR_SYNC_STALE",
    );
    assert.equal(errors.length, 1);
    assert.equal(ds.syncStatus().stalled, true);
    assert.equal(ds.stats().sync.stalled, true);

    await ds.flush();
    assert.equal(ds.syncStatus().stalled, false);
    await ds.write((tx: any) => tx.run("INSERT INTO t(v) VALUES('allowed')"));
    await ds.flush();
    const rows = await ds.read((tx: any) => tx.all("SELECT v FROM t"));
    assert.deepEqual(rows.map((r: any) => r.v), ["allowed"]);
  } finally {
    await ds.close();
    removeDir(dir);
  }
});
