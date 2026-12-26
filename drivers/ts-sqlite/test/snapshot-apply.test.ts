import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";

import {
  SnapshotApplyDatabase,
  assertCleanSnapshotApplyHandoff,
  inspectSnapshotApplyHandoff,
  listPatchFiles,
  localAlignMarkerPath,
  openSnapshotApplyDatabase,
  readSnapshotFileIdentity,
} from "../src/index.ts";
import { inspectLocalAlignMarker } from "../src/deltastream/snapshot-apply.ts";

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

test("SnapshotApply adopts an existing snapshot.db without state.json instead of overwriting it", async () => {
  const dir = tempDir("nv-snap-adopt-default-");
  const durableDir = path.join(dir, "adopt-durable");
  fs.mkdirSync(durableDir, { recursive: true });
  const snapshotPath = path.join(durableDir, "snapshot.db");
  const bare = new DatabaseSync(snapshotPath);
  try {
    bare.exec(
      "PRAGMA journal_mode=DELETE; CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1, 'bare');",
    );
  } finally {
    bare.close();
  }
  const db = await openSnapshotApplyDatabase({
    localPath: path.join(dir, "adopt-hot", "hot.db"),
    fastLocalPath: true,
    durableDir,
    leaseTtlMs: 300000,
    leaseWaitMs: 0,
    autoStart: false,
    runtimeOps: false,
  });
  try {
    assert.equal(db.restoreInfo.source, "durable");
    assert.equal(db.getState().seq, 0);
    assert.equal(db.getState().page_size, 4096);
    const rows = await db.read((tx: any) => tx.all("SELECT id, v FROM t ORDER BY id"));
    assert.deepEqual(
      (rows as any[]).map((r) => [r.id, r.v]),
      [[1, "bare"]],
    );
    await db.write((tx: any) => tx.run("INSERT INTO t(id, v) VALUES(2, 'sidecar')"));
    await db.flush();
    assert.ok(db.getState().seq >= 1);
  } finally {
    await db.close();
  }
  const check = new DatabaseSync(snapshotPath);
  try {
    assert.equal((check.prepare("PRAGMA integrity_check").get() as any).integrity_check, "ok");
    const rows = check.prepare("SELECT id, v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => [r.id, r.v]),
      [
        [1, "bare"],
        [2, "sidecar"],
      ],
    );
  } finally {
    check.close();
  }
  removeDir(dir);
});

test("SnapshotApply adopts durableDbPath state.db across repeated native/SnapshotApply switches", async () => {
  const dir = tempDir("nv-snap-toggle-");
  const durableDir = path.join(dir, "pvc-state");
  fs.mkdirSync(durableDir, { recursive: true });
  const durableDb = path.join(durableDir, "state.db");
  const localPath = path.join(dir, "hot", "state.db");
  const nativeWrite = (journal: "DELETE" | "PERSIST", sql: string) => {
    const native = new DatabaseSync(durableDb);
    try {
      native.exec(`PRAGMA journal_mode=${journal}; PRAGMA synchronous=FULL;`);
      native.exec(sql);
    } finally {
      native.close();
    }
  };
  const openSidecar = () =>
    openSnapshotApplyDatabase({
      localPath,
      durableDir,
      durableDbPath: "state.db",
      fastLocalPath: true,
      leaseTtlMs: 300000,
      leaseWaitMs: 0,
      autoStart: false,
      runtimeOps: false,
    });

  nativeWrite("DELETE", "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1, 'native-1');");

  let db = await openSidecar();
  try {
    assert.equal(db.snapshotPath, durableDb);
    assert.equal(db.restoreInfo.source, "durable");
    assert.equal(db.getState().seq, 0);
    await db.write((tx: any) => tx.run("INSERT INTO t(id, v) VALUES(2, 'sidecar-1')"));
    await db.flush();
  } finally {
    await db.close();
  }

  nativeWrite("PERSIST", "INSERT INTO t VALUES(3, 'native-2'); DELETE FROM t WHERE id = 2;");

  db = await openSidecar();
  try {
    assert.equal(db.restoreInfo.source, "durable");
    assert.equal(fs.existsSync(`${durableDb}-journal`), false, "native journal sidecar cleaned on adoption");
    assert.equal(db.getState().db_size, fs.statSync(durableDb).size);
    const rows = await db.read((tx: any) => tx.all("SELECT id, v FROM t ORDER BY id"));
    assert.deepEqual(
      (rows as any[]).map((r) => [r.id, r.v]),
      [
        [1, "native-1"],
        [3, "native-2"],
      ],
    );
    await db.write((tx: any) => tx.run("INSERT INTO t(id, v) VALUES(4, 'sidecar-2')"));
    await db.flush();
  } finally {
    await db.close();
  }

  nativeWrite("DELETE", "INSERT INTO t VALUES(5, 'native-3')");

  db = await openSidecar();
  try {
    assert.equal(db.restoreInfo.source, "durable");
    const rows = await db.read((tx: any) => tx.all("SELECT id, v FROM t ORDER BY id"));
    assert.deepEqual(
      (rows as any[]).map((r) => [r.id, r.v]),
      [
        [1, "native-1"],
        [3, "native-2"],
        [4, "sidecar-2"],
        [5, "native-3"],
      ],
    );
    await db.write((tx: any) => tx.run("INSERT INTO t(id, v) VALUES(6, 'sidecar-3')"));
    await db.flush();
  } finally {
    await db.close();
  }

  const final = new DatabaseSync(durableDb);
  try {
    assert.equal((final.prepare("PRAGMA integrity_check").get() as any).integrity_check, "ok");
    const rows = final.prepare("SELECT id, v FROM t ORDER BY id").all() as any[];
    assert.deepEqual(
      rows.map((r) => [r.id, r.v]),
      [
        [1, "native-1"],
        [3, "native-2"],
        [4, "sidecar-2"],
        [5, "native-3"],
        [6, "sidecar-3"],
      ],
    );
  } finally {
    final.close();
  }
  removeDir(dir);
});

test("SnapshotApply refuses to adopt an existing snapshot when orphan patches remain", async () => {
  const dir = tempDir("nv-snap-orphan-");
  const durableDir = path.join(dir, "orphan-durable");
  fs.mkdirSync(path.join(durableDir, "patches"), { recursive: true });
  const snapshotPath = path.join(durableDir, "snapshot.db");
  const bare = new DatabaseSync(snapshotPath);
  try {
    bare.exec("CREATE TABLE t(id INTEGER PRIMARY KEY); INSERT INTO t VALUES(1);");
  } finally {
    bare.close();
  }
  fs.writeFileSync(path.join(durableDir, "patches", "patch-00000001.dsp"), Buffer.from("orphan"));
  await assert.rejects(
    openSnapshotApplyDatabase({
      localPath: path.join(dir, "orphan-hot", "hot.db"),
      fastLocalPath: true,
      durableDir,
      leaseTtlMs: 300000,
      leaseWaitMs: 0,
      autoStart: false,
      runtimeOps: false,
    }),
    (e: any) => e?.code === "ERR_DURABLE_ORPHAN_PATCHES",
  );
  const check = new DatabaseSync(snapshotPath);
  try {
    const rows = check.prepare("SELECT id FROM t").all() as any[];
    assert.deepEqual(rows.map((r) => r.id), [1]);
  } finally {
    check.close();
  }
  removeDir(dir);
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
    leaseTtlMs: 300000,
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
        leaseTtlMs: 300000,
        leaseWaitMs: 0,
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
    leaseTtlMs: 300000,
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

test("SnapshotApply records state.json identity and rejects same-size native updates even with forged marker stats", async () => {
  const dir = tempDir("nv-snap-identity-");
  const durableDir = path.join(dir, "pvc-state");
  fs.mkdirSync(durableDir, { recursive: true });
  const durableDb = path.join(durableDir, "state.db");
  const localPath = path.join(dir, "hot", "state.db");
  const patchesDir = path.join(durableDir, "patches");
  const statePath = path.join(durableDir, "state.json");
  const nativeWrite = (journal: "DELETE" | "PERSIST", sql: string) => {
    const native = new DatabaseSync(durableDb);
    try {
      native.exec(`PRAGMA journal_mode=${journal}; PRAGMA synchronous=FULL;`);
      native.exec(sql);
    } finally {
      native.close();
    }
  };
  const open = () =>
    openSnapshotApplyDatabase({
      localPath,
      durableDir,
      durableDbPath: "state.db",
      fastLocalPath: true,
      leaseTtlMs: 300000,
      leaseWaitMs: 0,
      autoStart: false,
      runtimeOps: false,
      metrics: false,
    });

  nativeWrite("DELETE", "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1, 'aaaa');");
  let db = await open();
  let stateBeforeNative: any;
  try {
    const adopted = JSON.parse(fs.readFileSync(statePath, "utf8"));
    assert.deepEqual(adopted.snapshot, readSnapshotFileIdentity(durableDb));
    await db.write((tx: any) => tx.run("UPDATE t SET v = 'bbbb' WHERE id = 1"));
    await db.flush();
    const afterFlush = JSON.parse(fs.readFileSync(statePath, "utf8"));
    assert.equal(afterFlush.seq, 1);
    assert.deepEqual(afterFlush.snapshot, readSnapshotFileIdentity(durableDb));
    assert.equal(afterFlush.snapshot.size, fs.statSync(durableDb).size);
    stateBeforeNative = afterFlush;
  } finally {
    await db.close();
  }

  const markerPath = localAlignMarkerPath(localPath);
  const marker = JSON.parse(fs.readFileSync(markerPath, "utf8"));
  assert.equal(marker.schema, 2);
  assert.equal(marker.durable.snapshot_change_counter, stateBeforeNative.snapshot.change_counter);
  assert.ok(marker.durable.snapshot_header_sha256);
  assert.ok(marker.local_header_sha256);

  const sizeBefore = fs.statSync(durableDb).size;
  nativeWrite("DELETE", "UPDATE t SET v = 'cccc' WHERE id = 1");
  assert.equal(fs.statSync(durableDb).size, sizeBefore, "native update keeps the database size unchanged");
  assert.notEqual(
    readSnapshotFileIdentity(durableDb).header_sha256,
    stateBeforeNative.snapshot.header_sha256,
    "same-size native commit changes the SQLite header change counter",
  );

  // Simulate a coarse-timestamp filesystem where the marker's stat fields appear identical.
  const stNow = fs.statSync(durableDb, { bigint: true });
  const forged = {
    ...marker,
    durable: {
      ...marker.durable,
      snapshot: {
        dev: String(stNow.dev),
        ino: String(stNow.ino),
        size: String(stNow.size),
        mtime_ns: String(stNow.mtimeNs),
        ctime_ns: String(stNow.ctimeNs),
      },
    },
  };
  fs.writeFileSync(markerPath, JSON.stringify(forged, null, 2) + "\n");
  const check = inspectLocalAlignMarker(localPath, durableDb, statePath, patchesDir);
  assert.equal(check.aligned, false);
  assert.equal(check.reason, "durable snapshot content changed");

  // Reopen end-to-end: same-size update must force a restore, not trust the marker.
  db = await open();
  try {
    assert.equal(db.restoreInfo.restore_skipped, undefined);
    assert.equal(db.restoreInfo.source, "durable");
    const row = await db.read((tx: any) => tx.get("SELECT v FROM t WHERE id = 1"));
    assert.equal((row as any).v, "cccc");
    const refreshed = JSON.parse(fs.readFileSync(statePath, "utf8"));
    assert.deepEqual(refreshed.snapshot, readSnapshotFileIdentity(durableDb));
  } finally {
    await db.close();
  }
  removeDir(dir);
});

test("SnapshotApply refuses pending patch replay after a native write changes the durable snapshot", async () => {
  const dir = tempDir("nv-snap-pending-native-");
  const durableDir = path.join(dir, "pvc-state");
  const patchesDir = path.join(durableDir, "patches");
  const statePath = path.join(durableDir, "state.json");
  fs.mkdirSync(durableDir, { recursive: true });
  const durableDb = path.join(durableDir, "state.db");
  const localPath = path.join(dir, "hot", "state.db");
  const nativeWrite = (journal: "DELETE" | "PERSIST", sql: string) => {
    const native = new DatabaseSync(durableDb);
    try {
      native.exec(`PRAGMA journal_mode=${journal}; PRAGMA synchronous=FULL;`);
      native.exec(sql);
    } finally {
      native.close();
    }
  };
  const open = (hotPath = localPath) =>
    openSnapshotApplyDatabase({
      localPath: hotPath,
      durableDir,
      durableDbPath: "state.db",
      fastLocalPath: true,
      leaseTtlMs: 300000,
      leaseWaitMs: 0,
      autoStart: false,
      runtimeOps: false,
      metrics: false,
    });

  nativeWrite("DELETE", "CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1, 'seed');");
  let db = await open();
  try {
    await db.write((tx: any) => tx.run("INSERT INTO t(id, v) VALUES(2, 'sidecar')"));
    await db.flush();
  } finally {
    await db.close();
  }
  const patches = listPatchFiles(patchesDir);
  assert.equal(patches.length, 1);
  const pending = path.join(patchesDir, `patch-${String(patches[0].seq + 1).padStart(8, "0")}.dsp`);
  fs.copyFileSync(patches[0].file, pending);

  nativeWrite("DELETE", "UPDATE t SET v = 'native' WHERE id = 2;");
  await assert.rejects(
    open(path.join(dir, "hot-2", "state.db")),
    (e: any) => e?.code === "ERR_DURABLE_SNAPSHOT_MODIFIED" && e?.pending_patches === 1,
  );
  const afterReject = new DatabaseSync(durableDb, { readOnly: true });
  try {
    const row = afterReject.prepare("SELECT v FROM t WHERE id = 2").get() as any;
    assert.equal(row.v, "native", "native write is not overwritten by the pending patch");
  } finally {
    afterReject.close();
  }
  assert.equal(fs.existsSync(pending), true, "pending patch remains for manual recovery");

  const rawState = JSON.parse(fs.readFileSync(statePath, "utf8"));
  delete rawState.snapshot;
  fs.writeFileSync(statePath, JSON.stringify(rawState, null, 2) + "\n");
  fs.copyFileSync(patches[0].file, pending);
  await assert.rejects(
    open(path.join(dir, "hot-3", "state.db")),
    (e: any) => e?.code === "ERR_DURABLE_SNAPSHOT_IDENTITY_MISSING" && e?.pending_patches === 1,
  );
  removeDir(dir);
});

test("SnapshotApply refuses pending patch replay after an identity-neutral native WAL commit leaves a sidecar", async () => {
  const dir = tempDir("nv-snap-pending-wal-");
  const durableDir = path.join(dir, "pvc-state");
  const patchesDir = path.join(durableDir, "patches");
  const statePath = path.join(durableDir, "state.json");
  const durableDb = path.join(durableDir, "state.db");
  fs.mkdirSync(durableDir, { recursive: true });
  const open = (hotPath: string) =>
    openSnapshotApplyDatabase({
      localPath: hotPath,
      durableDir,
      durableDbPath: "state.db",
      fastLocalPath: true,
      leaseTtlMs: 300000,
      leaseWaitMs: 0,
      autoStart: false,
      runtimeOps: false,
      metrics: false,
    });

  let db = await open(path.join(dir, "hot-1", "state.db"));
  try {
    await db.write((tx: any) => {
      tx.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)");
      tx.run("INSERT INTO t(id, v) VALUES(1, ?)", "a".repeat(3000));
    });
    await db.flush();
  } finally {
    await db.close();
  }
  db = await open(path.join(dir, "hot-2", "state.db"));
  try {
    await db.write((tx: any) => tx.run("INSERT INTO t(id, v) VALUES(2, ?)", "c".repeat(3000)));
    await db.flush();
  } finally {
    await db.close();
  }

  const patches = listPatchFiles(patchesDir);
  assert.equal(patches.length, 1);
  const pending = path.join(patchesDir, `patch-${String(patches[0].seq + 1).padStart(8, "0")}.dsp`);
  fs.copyFileSync(patches[0].file, pending);

  const recorded = JSON.parse(fs.readFileSync(statePath, "utf8")).snapshot;
  const beforeNative = readSnapshotFileIdentity(durableDb);
  assert.equal(beforeNative.size, recorded.size);
  assert.equal(beforeNative.change_counter, recorded.change_counter);
  assert.equal(beforeNative.header_sha256, recorded.header_sha256);

  // The durable DB is already in WAL mode. A killed native writer commits an
  // update to existing pages, leaving the main DB size, change counter and
  // header unchanged; only state.db-wal/-shm sidecars carry the commit.
  const childScript = path.join(dir, "native-wal-child.cjs");
  fs.writeFileSync(
    childScript,
    `const { DatabaseSync } = require("node:sqlite");
const db = new DatabaseSync(process.argv[2]);
db.exec("PRAGMA wal_autocheckpoint=0;");
db.prepare("UPDATE t SET v = ? WHERE id = 1").run(${JSON.stringify("b".repeat(3000))});
process.kill(process.pid, "SIGKILL");
`,
  );
  spawnSync(process.execPath, [childScript, durableDb], { encoding: "utf8" });
  assert.equal(fs.existsSync(`${durableDb}-wal`), true, "killed native writer leaves a non-empty WAL");
  assert.ok(fs.statSync(`${durableDb}-wal`).size > 0);
  const afterNative = readSnapshotFileIdentity(durableDb);
  assert.equal(afterNative.size, beforeNative.size, "native WAL commit does not grow the main DB");
  assert.equal(afterNative.change_counter, beforeNative.change_counter, "main DB change counter stays unchanged");
  assert.equal(afterNative.header_sha256, beforeNative.header_sha256, "main DB header stays unchanged");

  await assert.rejects(
    open(path.join(dir, "hot-3", "state.db")),
    (e: any) => e?.code === "ERR_DURABLE_SNAPSHOT_MODIFIED" && e?.pending_patches === 1,
  );
  const check = new DatabaseSync(durableDb, { readOnly: true });
  try {
    const row = check.prepare("SELECT v FROM t WHERE id = 1").get() as any;
    assert.equal(row.v, "b".repeat(3000), "native WAL commit is preserved and not overwritten by the pending patch");
  } finally {
    check.close();
  }
  assert.equal(fs.existsSync(pending), true, "pending patch remains for manual recovery");
  removeDir(dir);
});

test("SnapshotApply handoff check accepts a clean close and rejects active lease, pending patches, and content drift", async () => {
  const dir = tempDir("nv-snap-handoff-");
  const durableDir = path.join(dir, "pvc-state");
  const patchesDir = path.join(durableDir, "patches");
  fs.mkdirSync(durableDir, { recursive: true });
  const durableDb = path.join(durableDir, "state.db");
  const localPath = path.join(dir, "hot", "state.db");
  const nativeWrite = (sql: string) => {
    const native = new DatabaseSync(durableDb);
    try {
      native.exec("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;");
      native.exec(sql);
    } finally {
      native.close();
    }
  };
  const open = () =>
    openSnapshotApplyDatabase({
      localPath,
      durableDir,
      durableDbPath: "state.db",
      fastLocalPath: true,
      leaseTtlMs: 300000,
      leaseWaitMs: 0,
      autoStart: false,
      runtimeOps: false,
      metrics: false,
    });
  const opts = { durableDir, durableDbPath: "state.db" };

  nativeWrite("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT); INSERT INTO t VALUES(1, 'aaaa');");
  let db = await open();
  try {
    await db.write((tx: any) => tx.run("UPDATE t SET v = 'bbbb' WHERE id = 1"));
    await db.flush();
  } finally {
    await db.close();
  }

  const clean = inspectSnapshotApplyHandoff(opts);
  assert.equal(clean.ok, true);
  assert.equal(clean.pending_patches, 0);
  assert.equal(assertCleanSnapshotApplyHandoff(opts).ok, true);

  db = await open();
  try {
    const active = inspectSnapshotApplyHandoff(opts);
    assert.equal(active.ok, false);
    assert.equal(active.code, "ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF");
    assert.equal(active.lease_active, true);
  } finally {
    await db.close();
  }

  const patches = listPatchFiles(patchesDir);
  assert.equal(patches.length, 1);
  const pending = path.join(patchesDir, `patch-${String(patches[0].seq + 1).padStart(8, "0")}.dsp`);
  fs.copyFileSync(patches[0].file, pending);
  const pendingStatus = inspectSnapshotApplyHandoff(opts);
  assert.equal(pendingStatus.ok, false);
  assert.equal(pendingStatus.code, "ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF");
  assert.equal(pendingStatus.pending_patches, 1);
  assert.throws(
    () => assertCleanSnapshotApplyHandoff(opts),
    (e: any) => e?.code === "ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF" && e?.handoff?.pending_patches === 1,
  );
  fs.unlinkSync(pending);

  nativeWrite("UPDATE t SET v = 'cccc' WHERE id = 1");
  const drifted = inspectSnapshotApplyHandoff(opts);
  assert.equal(drifted.ok, false);
  assert.equal(drifted.code, "ERR_UNCLEAN_SNAPSHOT_APPLY_HANDOFF");
  assert.match(drifted.reason, /content differs/);
  removeDir(dir);
});
