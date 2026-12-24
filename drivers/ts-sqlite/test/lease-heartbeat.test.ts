import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
  openDeltaStreamDatabase,
  openSnapshotApplyDatabase,
  openSnapshotApplyDatabaseSync,
} from "../src/index.ts";

const LEASE_TTL_MS = 2000;
const STARVATION_BLOCK_MS = 2800;
const LOSS_BLOCK_MS = 1500;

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

/** Block the main JS thread with no timers or event-loop callbacks running. */
function blockMainThread(ms: number): void {
  const signal = new Int32Array(new SharedArrayBuffer(4));
  Atomics.wait(signal, 0, 0, ms);
}

function readOwner(durableDir: string): any {
  return JSON.parse(fs.readFileSync(path.join(durableDir, "owner.json"), "utf8"));
}

function stealOwner(durableDir: string): any {
  const now = Date.now();
  const other = {
    token: "other-pod-token",
    epoch: 901,
    hostname: "other-openclaw-pod",
    pid: 1,
    boot_id: "other-boot",
    pid_ns: "pid:[4026539999]",
    acquired_at_ms: now,
    expires_at_ms: now + 60_000,
    ttl_ms: 60_000,
  };
  fs.writeFileSync(path.join(durableDir, "owner.json"), JSON.stringify(other, null, 2) + "\n");
  return other;
}

/** Wait until the worker has renewed once, so the next check lands within one interval. */
async function waitForHeartbeatRenewal(durableDir: string, timeoutMs = 6000): Promise<any> {
  const initial = readOwner(durableDir).expires_at_ms;
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const owner = readOwner(durableDir);
    if (owner.expires_at_ms > initial) return owner;
    await sleep(20);
  }
  throw new Error("lease heartbeat worker did not renew within timeout");
}

test("SnapshotApplySync heartbeat renews the lease while the main thread is blocked", async () => {
  const dir = tempDir("nv-heartbeat-sync-");
  const durableDir = path.join(dir, "durable");
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: LEASE_TTL_MS,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    db.prepare("INSERT INTO t(v) VALUES('before-block')").run();
    db.flush();
    const before = await waitForHeartbeatRenewal(durableDir);

    blockMainThread(STARVATION_BLOCK_MS);
    const unblockedAt = Date.now();
    const after = readOwner(durableDir);
    assert.equal(after.token, before.token);
    assert.equal(after.epoch, before.epoch);
    assert.ok(
      after.expires_at_ms > unblockedAt,
      `worker heartbeat must keep the lease alive: expires=${after.expires_at_ms} now=${unblockedAt}`,
    );

    assert.throws(
      () =>
        openSnapshotApplyDatabaseSync({
          localPath: path.join(dir, "contender", "hot.db"),
          fastLocalPath: true,
          durableDir,
          leaseTtlMs: LEASE_TTL_MS,
          leaseWaitMs: 0,
          autoStart: false,
          runtimeOps: false,
          metrics: false,
        }),
      (e: any) => e?.code === "ERR_LEASE_HELD",
    );

    db.prepare("INSERT INTO t(v) VALUES('after-block')").run();
    db.flush();
    const row = db.prepare("SELECT COUNT(*) AS n FROM t").get() as any;
    assert.equal(Number(row.n), 2);
  } finally {
    db.close();
  }
  assert.equal(fs.existsSync(path.join(durableDir, "owner.json")), false, "close releases the lease");
  await sleep(500);
  assert.equal(
    fs.existsSync(path.join(durableDir, "owner.json")),
    false,
    "stopped heartbeat must not resurrect owner.json after close",
  );
  removeDir(dir);
});

test("SnapshotApply async heartbeat renews the lease while the main thread is blocked", async () => {
  const dir = tempDir("nv-heartbeat-async-");
  const durableDir = path.join(dir, "durable");
  const db = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: LEASE_TTL_MS,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    await db.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      tx.run("INSERT INTO t(v) VALUES('before-block')");
    });
    await db.flush();
    const before = await waitForHeartbeatRenewal(durableDir);

    blockMainThread(STARVATION_BLOCK_MS);
    const unblockedAt = Date.now();
    const after = readOwner(durableDir);
    assert.equal(after.token, before.token);
    assert.ok(
      after.expires_at_ms > unblockedAt,
      `worker heartbeat must keep the lease alive: expires=${after.expires_at_ms} now=${unblockedAt}`,
    );

    await assert.rejects(
      async () =>
        openSnapshotApplyDatabase({
          localPath: path.join(dir, "contender", "hot.db"),
          fastLocalPath: true,
          durableDir,
          leaseTtlMs: LEASE_TTL_MS,
          leaseWaitMs: 0,
          autoStart: false,
          runtimeOps: false,
          metrics: false,
        }),
      (e: any) => e?.code === "ERR_LEASE_HELD",
    );

    await db.write((tx: any) => tx.run("INSERT INTO t(v) VALUES('after-block')"));
    await db.flush();
    const row = await db.read((tx: any) => tx.get("SELECT COUNT(*) AS n FROM t"));
    assert.equal(Number(row.n), 2);
  } finally {
    await db.close();
  }
  assert.equal(fs.existsSync(path.join(durableDir, "owner.json")), false, "close releases the lease");
  await sleep(500);
  assert.equal(
    fs.existsSync(path.join(durableDir, "owner.json")),
    false,
    "stopped heartbeat must not resurrect owner.json after close",
  );
  removeDir(dir);
});

test("DeltaStream heartbeat renews the lease while the main thread is blocked", async () => {
  const dir = tempDir("nv-heartbeat-delta-");
  const durableDir = path.join(dir, "durable");
  const ds = await openDeltaStreamDatabase({
    localPath: path.join(dir, "local", "hot.db"),
    durableDir,
    leaseTtlMs: LEASE_TTL_MS,
    autoStart: false,
  });
  try {
    await ds.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      tx.run("INSERT INTO t(v) VALUES('before-block')");
    });
    await ds.flush();
    const before = await waitForHeartbeatRenewal(durableDir);

    blockMainThread(STARVATION_BLOCK_MS);
    const unblockedAt = Date.now();
    const after = readOwner(durableDir);
    assert.equal(after.token, before.token);
    assert.ok(
      after.expires_at_ms > unblockedAt,
      `worker heartbeat must keep the lease alive: expires=${after.expires_at_ms} now=${unblockedAt}`,
    );

    await assert.rejects(
      async () =>
        openDeltaStreamDatabase({
          localPath: path.join(dir, "contender", "hot.db"),
          durableDir,
          leaseTtlMs: LEASE_TTL_MS,
          autoStart: false,
        }),
      (e: any) => e?.code === "ERR_LEASE_HELD",
    );

    await ds.write((tx: any) => tx.run("INSERT INTO t(v) VALUES('after-block')"));
    await ds.flush();
    const row = await ds.read((tx: any) => tx.get("SELECT COUNT(*) AS n FROM t"));
    assert.equal(Number(row.n), 2);
  } finally {
    await ds.close();
  }
  assert.equal(fs.existsSync(path.join(durableDir, "owner.json")), false, "close releases the lease");
  await sleep(500);
  assert.equal(
    fs.existsSync(path.join(durableDir, "owner.json")),
    false,
    "stopped heartbeat must not resurrect owner.json after close",
  );
  removeDir(dir);
});

test("SnapshotApplySync fails the next write with ERR_FENCED after synchronous lease loss", async () => {
  const dir = tempDir("nv-heartbeat-lost-sync-");
  const durableDir = path.join(dir, "durable");
  const db = openSnapshotApplyDatabaseSync({
    localPath: path.join(dir, "local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: LEASE_TTL_MS,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    db.prepare("INSERT INTO t(v) VALUES('seed')").run();
    db.flush();
    await waitForHeartbeatRenewal(durableDir);

    const other = stealOwner(durableDir);
    // Let the worker detect owner_changed and set the shared lost flag while
    // the main thread stays blocked, so no message callback can have run.
    blockMainThread(LOSS_BLOCK_MS);

    assert.throws(
      () => db.prepare("INSERT INTO t(v) VALUES('stale')").run(),
      (e: any) => e?.code === "ERR_FENCED" && e?.reason === "owner_changed",
    );
    assert.equal(Number((db.prepare("SELECT COUNT(*) AS n FROM t").get() as any).n), 1);
    assert.equal(readOwner(durableDir).token, other.token, "worker must not overwrite the new owner");
  } finally {
    db.close();
  }
  assert.equal(readOwner(durableDir).token, "other-pod-token", "closing a fenced writer keeps the new owner");
  const ownerExpiry = readOwner(durableDir).expires_at_ms;
  await sleep(500);
  assert.equal(readOwner(durableDir).expires_at_ms, ownerExpiry, "stopped worker must not renew the new owner");
  removeDir(dir);
});

test("SnapshotApply async fails the next write with ERR_FENCED after synchronous lease loss", async () => {
  const dir = tempDir("nv-heartbeat-lost-async-");
  const durableDir = path.join(dir, "durable");
  const db = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "local", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: LEASE_TTL_MS,
    autoStart: false,
    runtimeOps: false,
    metrics: false,
  });
  try {
    await db.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      tx.run("INSERT INTO t(v) VALUES('seed')");
    });
    await db.flush();
    await waitForHeartbeatRenewal(durableDir);

    const other = stealOwner(durableDir);
    blockMainThread(LOSS_BLOCK_MS);

    await assert.rejects(
      async () => db.write((tx: any) => tx.run("INSERT INTO t(v) VALUES('stale')")),
      (e: any) => e?.code === "ERR_FENCED" && e?.reason === "owner_changed",
    );
    const row = await db.read((tx: any) => tx.get("SELECT COUNT(*) AS n FROM t"));
    assert.equal(Number(row.n), 1);
    assert.equal(readOwner(durableDir).token, other.token, "worker must not overwrite the new owner");

    await sleep(50);
    assert.equal(db.stats().fenced, true);
    assert.match(String(db.stats().lastError ?? ""), /ERR_FENCED/);
  } finally {
    await db.close();
  }
  assert.equal(readOwner(durableDir).token, "other-pod-token", "closing a fenced writer keeps the new owner");
  const ownerExpiry = readOwner(durableDir).expires_at_ms;
  await sleep(500);
  assert.equal(readOwner(durableDir).expires_at_ms, ownerExpiry, "stopped worker must not renew the new owner");
  removeDir(dir);
});

test("DeltaStream fails the next write with ERR_FENCED after synchronous lease loss", async () => {
  const dir = tempDir("nv-heartbeat-lost-delta-");
  const durableDir = path.join(dir, "durable");
  const ds = await openDeltaStreamDatabase({
    localPath: path.join(dir, "local", "hot.db"),
    durableDir,
    leaseTtlMs: LEASE_TTL_MS,
    autoStart: false,
  });
  try {
    await ds.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      tx.run("INSERT INTO t(v) VALUES('seed')");
    });
    await ds.flush();
    await waitForHeartbeatRenewal(durableDir);

    const other = stealOwner(durableDir);
    blockMainThread(LOSS_BLOCK_MS);

    await assert.rejects(
      async () => ds.write((tx: any) => tx.run("INSERT INTO t(v) VALUES('stale')")),
      (e: any) => e?.code === "ERR_FENCED" && e?.reason === "owner_changed",
    );
    const row = await ds.read((tx: any) => tx.get("SELECT COUNT(*) AS n FROM t"));
    assert.equal(Number(row.n), 1);
    assert.equal(readOwner(durableDir).token, other.token, "worker must not overwrite the new owner");

    await sleep(50);
    assert.equal(ds.stats().fenced, true);
    assert.match(String(ds.stats().lastError ?? ""), /ERR_FENCED/);
  } finally {
    await ds.close();
  }
  assert.equal(readOwner(durableDir).token, "other-pod-token", "closing a fenced writer keeps the new owner");
  const ownerExpiry = readOwner(durableDir).expires_at_ms;
  await sleep(500);
  assert.equal(readOwner(durableDir).expires_at_ms, ownerExpiry, "stopped worker must not renew the new owner");
  removeDir(dir);
});
