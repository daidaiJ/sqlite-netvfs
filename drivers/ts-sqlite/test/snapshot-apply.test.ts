import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import {
  SnapshotApplyDatabase,
  listPatchFiles,
  localAlignMarkerPath,
  openSnapshotApplyDatabase,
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

async function openDb(dir: string, name: string, extra: Record<string, any> = {}) {
  const db = await openSnapshotApplyDatabase({
    localPath: path.join(dir, `${name}-local`, "hot.db"),
    fastLocalPath: true,
    durableDir: path.join(dir, `${name}-durable`),
    leaseTtlMs: 5000,
    tickIntervalMs: 10,
    policy: {
      group_commit_window_ms: 2,
      group_commit_max_batch: 32,
      delta_flush_interval_ms: 20,
      max_delta_pages: 256,
      max_delta_bytes: 1024 * 1024,
      local_storage_limit_bytes: 64 * 1024 * 1024,
    },
    ...extra,
  });
  return db;
}

test("SnapshotApply applies committed pages to snapshot.db and restores on cold open", async () => {
  const dir = tempDir("nv-snap-basic-");
  const durableDir = path.join(dir, "basic-durable");
  const db = await openDb(dir, "basic");
  try {
    assert.equal(db.restoreInfo.source, "empty");
    await db.write((tx: any) => {
      tx.exec("CREATE TABLE sessions(id INTEGER PRIMARY KEY, title TEXT NOT NULL)");
      tx.exec("CREATE TABLE messages(id INTEGER PRIMARY KEY, session_id INTEGER, body TEXT)");
      tx.run("INSERT INTO sessions(id, title) VALUES(1, 'hello')");
    });
    await db.write((tx: any) => tx.run("INSERT INTO messages(session_id, body) VALUES(1, 'world')"));
    await db.flush();

    assert.ok(db.getState().seq >= 1, "state seq advanced after flush");
    assert.ok(listPatchFiles(db.patchesDir).length <= 1, "applied patches are pruned");
    assert.equal(quickCheck(db.snapshotPath), "ok");

    const snapshotDb = new DatabaseSync(db.snapshotPath, { readOnly: true });
    try {
      const rows = snapshotDb.prepare("SELECT body FROM messages").all() as any[];
      assert.deepEqual(rows.map((r) => r.body), ["world"]);
    } finally {
      snapshotDb.close();
    }
  } finally {
    await db.close();
  }

  const restored = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "basic-local-2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  try {
    assert.equal(restored.restoreInfo.source, "durable");
    const row = await restored.read((tx: any) => tx.get("SELECT body FROM messages LIMIT 1"));
    assert.equal((row as any).body, "world");
    const count = (await restored.read((tx: any) => tx.get("SELECT COUNT(*) AS n FROM sessions"))) as any;
    assert.equal(Number(count.n), 1);
  } finally {
    await restored.close();
  }
});

test("SnapshotApply replays a pending patch after a simulated crash before apply/state advance", async () => {
  const dir = tempDir("nv-snap-recover-");
  const durableDir = path.join(dir, "recover-durable");
  const localPath = path.join(dir, "recover-local", "hot.db");
  const db = await openSnapshotApplyDatabase({
    localPath,
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  let backupSnapshot: string;
  let backupState: string;
  try {
    await db.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
      tx.run("INSERT INTO t(id, v) VALUES(1, 'one')");
    });
    await db.flush();
    const stateAfterFirst = db.getState();
    assert.ok(stateAfterFirst.seq >= 1);
    backupSnapshot = `${path.join(dir, "backup.db")}`;
    backupState = `${path.join(dir, "backup-state.json")}`;
    fs.copyFileSync(db.snapshotPath, backupSnapshot);
    fs.copyFileSync(db.statePath, backupState);

    await db.write((tx: any) => tx.run("INSERT INTO t(id, v) VALUES(2, 'two')"));
    await db.flush();
    assert.ok(db.getState().seq > stateAfterFirst.seq);
  } finally {
    await db.close();
  }

  const patches = listPatchFiles(path.join(durableDir, "patches"));
  assert.equal(patches.length, 1, "only the latest applied patch is retained");
  assert.ok(patches[0].seq > JSON.parse(fs.readFileSync(backupState, "utf8")).seq);

  // Roll the durable snapshot back to the pre-patch image, keeping the newer patch file.
  fs.copyFileSync(backupSnapshot, path.join(durableDir, "snapshot.db"));
  fs.copyFileSync(backupState, path.join(durableDir, "state.json"));

  const recovered = await openSnapshotApplyDatabase({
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
    const rows = await recovered.read((tx: any) => tx.all("SELECT id, v FROM t ORDER BY id"));
    assert.deepEqual(
      (rows as any[]).map((r) => [r.id, r.v]),
      [
        [1, "one"],
        [2, "two"],
      ],
    );
    assert.equal(recovered.getState().seq, patches[0].seq);
    assert.equal(quickCheck(recovered.snapshotPath), "ok");
  } finally {
    await recovered.close();
  }
  removeDir(dir);
});

test("SnapshotApply enforces the single-writer lease and fences a takeover", async () => {
  const dir = tempDir("nv-snap-lease-");
  const durableDir = path.join(dir, "lease-durable");
  const first = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "lease-local-1", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  let second: SnapshotApplyDatabase | null = null;
  try {
    await first.write((tx: any) => tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY)"));
    await first.flush();
    await assert.rejects(
      openSnapshotApplyDatabase({
        localPath: path.join(dir, "lease-local-2", "hot.db"),
        fastLocalPath: true,
        durableDir,
        leaseTtlMs: 5000,
        autoStart: false,
      }),
      (e: any) => e?.code === "ERR_LEASE_HELD",
    );
  } finally {
    await first.close();
  }

  second = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "lease-local-2", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 5000,
    autoStart: false,
  });
  try {
    await second.write((tx: any) => tx.run("INSERT INTO t(id) VALUES(1)"));
    await second.flush();
    assert.equal(second.fenced, false);
    assert.equal(second.getState().seq >= 1, true);
  } finally {
    await second.close();
  }
  removeDir(dir);
});

test("SnapshotApply defaults to direct SQLite on a local durable path", async () => {
  const dir = tempDir("nv-snap-direct-");
  const localPath = path.join(dir, "local", "hot.db");
  const durableDir = path.join(dir, "durable");
  const db = await openSnapshotApplyDatabase({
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

    await db.write((tx: any) => {
      tx.exec("CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT NOT NULL)");
      tx.run("INSERT INTO kv(k, v) VALUES('boot', 'ok')");
    });
    await db.flush();
    assert.equal(quickCheck(db.snapshotPath), "ok");
    const value = await db.read((tx: any) => tx.get("SELECT v FROM kv WHERE k = 'boot'"));
    assert.equal((value as any).v, "ok");
    assert.equal(db.getState().seq, 0);
  } finally {
    await db.close();
  }

  const restored = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "other", "hot.db"),
    durableDir,
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(restored.mode, "direct");
    assert.equal(restored.restoreInfo.source, "durable");
    const value = await restored.read((tx: any) => tx.get("SELECT v FROM kv WHERE k = 'boot'"));
    assert.equal((value as any).v, "ok");
  } finally {
    await restored.close();
  }
  removeDir(dir);
});

test("SnapshotApply fastLocalPath keeps the local-hot layout on a local durable path", async () => {
  const dir = tempDir("nv-snap-fastlocal-");
  const db = await openSnapshotApplyDatabase({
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
    await db.close();
  }
  removeDir(dir);
});

test("SnapshotApply cold restore preserves local file identity on the async path", async () => {
  const dir = tempDir("nv-snap-identity-");
  const localPath = path.join(dir, "identity-local", "hot.db");
  const durableDir = path.join(dir, "identity-durable");
  const open = () =>
    openSnapshotApplyDatabase({
      localPath,
      fastLocalPath: true,
      durableDir,
      leaseTtlMs: 5000,
      autoStart: false,
      runtimeOps: false,
    });
  const db = await open();
  try {
    await db.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      tx.run("INSERT INTO t(id, v) VALUES(1, 'async')");
    });
    await db.flush();
  } finally {
    await db.close();
  }
  const before = fs.statSync(localPath, { bigint: true });
  const restored = await open();
  try {
    assert.equal(restored.restoreInfo.source, "durable");
    assert.equal(restored.restoreInfo.local_identity_preserved, true);
    const during = fs.statSync(localPath, { bigint: true });
    assert.equal(during.dev, before.dev);
    assert.equal(during.ino, before.ino);
  } finally {
    await restored.close();
  }
  removeDir(dir);
});

test("SnapshotApply skips cold restore after a clean close and restores after external local changes", async () => {
  const dir = tempDir("nv-snap-align-");
  const localPath = path.join(dir, "align-local", "hot.db");
  const durableDir = path.join(dir, "align-durable");
  const open = () =>
    openSnapshotApplyDatabase({
      localPath,
      fastLocalPath: true,
      durableDir,
      leaseTtlMs: 5000,
      autoStart: false,
      runtimeOps: false,
    });

  const seed = await open();
  try {
    await seed.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      tx.run("INSERT INTO t(id, v) VALUES(1, 'async-base')");
    });
    await seed.flush();
  } finally {
    await seed.close();
  }
  assert.equal(fs.existsSync(localAlignMarkerPath(localPath)), true);

  const fast = await open();
  try {
    assert.equal(fast.restoreInfo.restore_skipped, true);
    assert.equal(fast.restoreInfo.source, "durable");
    assert.equal(fast.restoreInfo.bytes, 0);
    assert.equal(fast.restoreInfo.local_identity_preserved, true);
    assert.equal(fs.existsSync(localAlignMarkerPath(localPath)), false);
    const value = await fast.read((tx: any) => tx.get("SELECT v FROM t WHERE id = 1"));
    assert.equal((value as any).v, "async-base");
  } finally {
    await fast.close();
  }

  const raw = new DatabaseSync(localPath);
  try {
    raw.exec("INSERT INTO t(id, v) VALUES(2, 'external')");
  } finally {
    raw.close();
  }
  const restored = await open();
  try {
    assert.equal(restored.restoreInfo.restore_skipped, undefined);
    assert.equal(restored.restoreInfo.source, "durable");
    assert.ok(restored.restoreInfo.bytes > 0);
    assert.equal(restored.restoreInfo.local_identity_preserved, true);
    const rows = await restored.read((tx: any) => tx.all("SELECT v FROM t ORDER BY id"));
    assert.deepEqual((rows as any[]).map((r) => r.v), ["async-base"]);
  } finally {
    await restored.close();
  }
  removeDir(dir);
});
