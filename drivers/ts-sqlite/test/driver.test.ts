import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
  GroupCommitDatabase,
  SqliteDriver,
  detectStorageKind,
  openOpenClawDatabaseSync,
  openOpenClawGroupCommitDatabase,
  readNetVfsStats,
  resolveOpenClawJournalPolicy,
} from "../src/index.ts";

function tempDir(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

test("SqliteDriver keeps the node:sqlite DatabaseSync surface", () => {
  const dir = tempDir("nv-driver-sync-");
  const dbPath = path.join(dir, "state.db");
  const db = new SqliteDriver(dbPath);
  try {
    db.exec("CREATE TABLE kv(id INTEGER PRIMARY KEY, v TEXT NOT NULL UNIQUE)");
    const insert = db.prepare("INSERT INTO kv(id, v) VALUES(?, ?)");
    const info = insert.run(1, "alpha");
    assert.equal(Number(info.changes), 1);
    assert.equal(db.prepare("SELECT v FROM kv WHERE id = ?").get(1)?.v, "alpha");
    assert.deepEqual(db.prepare("SELECT id FROM kv ORDER BY id").all().map((r: any) => r.id), [1]);
    assert.equal(db.location(), dbPath);
    assert.throws(() => insert.run(2, "alpha"), /UNIQUE/);
    const integrity = db.prepare("PRAGMA integrity_check").get();
    assert.equal(Object.values(integrity)[0], "ok");
  } finally {
    db.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("OpenClaw adapter applies filesystem journal policy and rejects SSHFS", () => {
  const dir = tempDir("nv-driver-oc-");
  try {
    const local = openOpenClawDatabaseSync(path.join(dir, "local.db"), { storageKind: "local" });
    try {
      assert.equal(local.prepare("PRAGMA journal_mode").get().journal_mode, "wal");
      assert.equal(Number(local.prepare("PRAGMA synchronous").get().synchronous), 1);
      assert.equal(Number(local.prepare("PRAGMA busy_timeout").get().timeout), 30000);
      assert.equal(Number(local.prepare("PRAGMA foreign_keys").get().foreign_keys), 1);
    } finally {
      local.close();
    }

    const deleteDb = openOpenClawDatabaseSync(path.join(dir, "net-delete.db"), {
      storageKind: "shared_network",
    });
    try {
      assert.equal(deleteDb.prepare("PRAGMA journal_mode").get().journal_mode, "delete");
      assert.equal(Number(deleteDb.prepare("PRAGMA synchronous").get().synchronous), 2);
    } finally {
      deleteDb.close();
    }

    const persistDb = openOpenClawDatabaseSync(path.join(dir, "net-persist.db"), {
      storageKind: "shared_network",
      networkJournalMode: "PERSIST",
    });
    try {
      assert.equal(persistDb.prepare("PRAGMA journal_mode").get().journal_mode, "persist");
      assert.equal(Number(persistDb.prepare("PRAGMA synchronous").get().synchronous), 2);
    } finally {
      persistDb.close();
    }

    assert.throws(() => resolveOpenClawJournalPolicy("unsupported"), /SSHFS/);
    assert.equal(resolveOpenClawJournalPolicy("local"), "WAL");
    assert.equal(resolveOpenClawJournalPolicy("shared_network"), "DELETE");
    assert.equal(resolveOpenClawJournalPolicy("shared_network", { networkJournalMode: "PERSIST" }), "PERSIST");
    assert.equal(detectStorageKind(dir), "local");
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("GroupCommitDatabase batches concurrent writes into fewer commits and keeps all rows", async () => {
  const dir = tempDir("nv-driver-gc-");
  const dbPath = path.join(dir, "gc.db");
  const db = new GroupCommitDatabase(dbPath, {
    windowMs: 2,
    maxBatch: 32,
    pragmas: { journalMode: "PERSIST", synchronous: "FULL", busyTimeoutMs: 30000 },
  });
  try {
    db.driver.exec("CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, writer INTEGER, seq INTEGER)");
    const writers = 8;
    const rounds = 25;
    const pending: Promise<any>[] = [];
    for (let writer = 0; writer < writers; writer++) {
      pending.push(
        (async () => {
          for (let seq = 0; seq < rounds; seq++) {
            await db.write((tx) => tx.run("INSERT INTO t(writer, seq) VALUES(?, ?)", writer, seq));
          }
        })(),
      );
    }
    await Promise.all(pending);
    await db.flush();
    const stats = db.stats();
    assert.equal(stats.ops, writers * rounds);
    assert.ok(stats.batches < stats.ops / 2, `expected batching, got ${stats.batches} batches for ${stats.ops} ops`);
    assert.ok(stats.commits <= stats.batches);
    assert.equal(stats.failedOps, 0);
    const count = db.driver.prepare("SELECT COUNT(*) AS n FROM t").get() as { n: number };
    assert.equal(count.n, writers * rounds);
    assert.equal(db.journalMode(), "persist");
  } finally {
    await db.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("GroupCommitDatabase reads bypass the write batching window and stay ordered after pending writes", async () => {
  const dir = tempDir("nv-driver-read-");
  const db = new GroupCommitDatabase(path.join(dir, "read.db"), {
    windowMs: 200,
    maxBatch: 64,
    pragmas: { journalMode: "WAL", synchronous: "NORMAL" },
  });
  try {
    db.driver.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    await db.write((tx) => tx.run("INSERT INTO t(id, v) VALUES(1, 'a')"));

    const t0 = performance.now();
    const row = await db.read((tx) => tx.get("SELECT v FROM t WHERE id = 1"));
    const elapsed = performance.now() - t0;
    assert.equal((row as any).v, "a");
    assert.ok(elapsed < 100, `read waited ${elapsed.toFixed(1)}ms under a 200ms batching window`);

    const pendingWrite = db.write((tx) => tx.run("INSERT INTO t(id, v) VALUES(2, 'b')"));
    const ordered = await db.read((tx) => tx.get("SELECT v FROM t WHERE id = 2"));
    assert.equal((ordered as any).v, "b");
    await pendingWrite;
    await db.flush();
  } finally {
    await db.close().catch(() => undefined);
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("GroupCommitDatabase isolates failing callbacks and reverts only their savepoint", async () => {
  const dir = tempDir("nv-driver-iso-");
  const db = new GroupCommitDatabase(path.join(dir, "iso.db"), {
    windowMs: 5,
    maxBatch: 16,
    pragmas: { journalMode: "WAL", synchronous: "FULL" },
  });
  try {
    db.driver.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT UNIQUE)");
    const results = await Promise.allSettled([
      db.write((tx) => tx.run("INSERT INTO t(id, v) VALUES(1, 'ok1')")),
      db.write((tx) => {
        tx.run("INSERT INTO t(id, v) VALUES(2, 'will-rollback')");
        throw new Error("callback failed after write");
      }),
      db.write((tx) => tx.run("INSERT INTO t(id, v) VALUES(3, 'ok2')")),
      db.write((tx) => tx.run("INSERT INTO t(id, v) VALUES(4, 'ok1')")),
    ]);
    assert.equal(results[0].status, "fulfilled");
    assert.equal(results[1].status, "rejected");
    assert.equal(results[2].status, "fulfilled");
    assert.equal(results[3].status, "rejected");
    await db.flush();
    const rows = db.driver.prepare("SELECT id FROM t ORDER BY id").all().map((r: any) => r.id);
    assert.deepEqual(rows, [1, 3]);
    assert.equal(db.stats().failedOps, 2);
  } finally {
    await db.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("GroupCommitDatabase rejects async callbacks and closes cleanly", async () => {
  const dir = tempDir("nv-driver-async-");
  const dbPath = path.join(dir, "async.db");
  const db = new GroupCommitDatabase(dbPath, {
    windowMs: 1,
    pragmas: { journalMode: "DELETE", synchronous: "FULL" },
  });
  try {
    db.driver.exec("CREATE TABLE t(id INTEGER PRIMARY KEY)");
    await assert.rejects(
      db.write((async (tx: any) => {
        tx.run("INSERT INTO t(id) VALUES(1)");
        return 1;
      }) as any),
      /must be synchronous/,
    );
    await db.flush();
    assert.equal((db.driver.prepare("SELECT COUNT(*) AS n FROM t").get() as any).n, 0);
  } finally {
    await db.close();
  }
  await assert.rejects(db.write(() => 1), /closed/);

  const reopened = new SqliteDriver(dbPath);
  try {
    const integrity = reopened.prepare("PRAGMA integrity_check").get();
    assert.equal(Object.values(integrity)[0], "ok");
  } finally {
    reopened.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test("OpenClaw group-commit adapter uses WAL locally and preserves data", async () => {
  const dir = tempDir("nv-driver-ocgc-");
  const dbPath = path.join(dir, "oc.db");
  const db = openOpenClawGroupCommitDatabase(dbPath, { storageKind: "local", windowMs: 2, maxBatch: 16 });
  try {
    db.driver.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    await Promise.all(
      Array.from({ length: 20 }, (_, id) => db.write((tx) => tx.run("INSERT INTO t(id, v) VALUES(?, ?)", id, `v${id}`))),
    );
    await db.flush();
    assert.equal(db.journalMode(), "wal");
    assert.equal((db.driver.prepare("SELECT COUNT(*) AS n FROM t").get() as any).n, 20);
    const cp = await db.checkpoint("TRUNCATE");
    assert.equal(cp.busy, 0);
  } finally {
    await db.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

const netvfsSo = process.env.NETVFS_SO;
test(
  "inline netvfs integration loads the VFS extension and exposes counters",
  { skip: !netvfsSo || !fs.existsSync(netvfsSo) },
  async () => {
    const dir = tempDir("nv-driver-netvfs-");
    const dbPath = path.join(dir, "nfs.db");
    const db = openOpenClawDatabaseSync(dbPath, {
      storageKind: "shared_network",
      networkJournalMode: "PERSIST",
      netvfs: { soPath: netvfsSo!, group: 0, syncUs: 0, metaUs: 0, writeUs: 0, lockUs: 0, windowUs: 500 },
    });
    try {
      db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      db.resetNetVfsStats();
      db.prepare("INSERT INTO t(id, v) VALUES(?, ?)").run(1, "x");
      const stats = db.netvfsStats();
      assert.equal(stats.cfg.group, 0);
      assert.ok(stats.cnt.syncs > 0, "netvfs counters should see fsync calls");
      const direct = readNetVfsStats(db);
      assert.ok(direct.cnt.writes > 0);
      assert.equal(db.prepare("PRAGMA journal_mode").get().journal_mode, "persist");
    } finally {
      db.close();
    }

    const grouped = openOpenClawGroupCommitDatabase(dbPath, {
      storageKind: "shared_network",
      networkJournalMode: "PERSIST",
      windowMs: 2,
      maxBatch: 32,
      netvfs: { soPath: netvfsSo!, group: 0 },
    });
    try {
      const before = grouped.driver.netvfsStats().cnt.syncs;
      const pending: Promise<any>[] = [];
      for (let id = 2; id <= 17; id++) {
        pending.push(grouped.write((tx) => tx.run("INSERT INTO t(id, v) VALUES(?, ?)", id, `v${id}`)));
      }
      await Promise.all(pending);
      await grouped.flush();
      const after = grouped.driver.netvfsStats().cnt.syncs;
      const stats = grouped.stats();
      assert.equal(stats.ops, 16);
      assert.ok(after > before);
      assert.ok(after - before <= stats.batches * 4, "fsyncs should scale with batches, not with operations");
      assert.equal((grouped.driver.prepare("SELECT COUNT(*) AS n FROM t").get() as any).n, 17);
    } finally {
      await grouped.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  },
);

test(
  "netvfs inline group=1 can be enabled through the TS driver",
  { skip: !netvfsSo || !fs.existsSync(netvfsSo) },
  async () => {
    const dir = tempDir("nv-driver-inline-");
    const db = new GroupCommitDatabase(path.join(dir, "inline.db"), {
      windowMs: 1,
      pragmas: { journalMode: "PERSIST", synchronous: "FULL" },
      driverOptions: { netvfs: { soPath: netvfsSo!, group: 1, windowUs: 200 } },
    });
    try {
      db.driver.exec("CREATE TABLE t(id INTEGER PRIMARY KEY)");
      db.driver.resetNetVfsStats();
      await db.write((tx) => tx.run("INSERT INTO t(id) VALUES(1)"));
      await db.flush();
      const stats = db.driver.netvfsStats();
      assert.equal(stats.cfg.group, 1);
      assert.ok(stats.cnt.sync_syncfs >= 1, "expected syncfs group commit in the C extension");
      assert.equal(stats.cnt.sync_fsync, 0);
      assert.equal((db.driver.prepare("SELECT COUNT(*) AS n FROM t").get() as any).n, 1);
    } finally {
      await db.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  },
);

test("OpenClaw adapter can enable locking_mode=EXCLUSIVE", () => {
  const dir = tempDir("nv-driver-excl-");
  const db = openOpenClawDatabaseSync(path.join(dir, "excl.db"), {
    storageKind: "shared_network",
    networkJournalMode: "PERSIST",
    lockingMode: "EXCLUSIVE",
  });
  try {
    db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
    db.prepare("INSERT INTO t(id, v) VALUES(1, 'x')").run();
    assert.equal(String(db.prepare("PRAGMA locking_mode").get().locking_mode), "exclusive");
    assert.equal(db.prepare("SELECT v FROM t WHERE id = 1").get().v, "x");
    assert.equal(Object.values(db.prepare("PRAGMA integrity_check").get())[0], "ok");
  } finally {
    db.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test(
  "netvfs journal_cache answers cold PERSIST journal probes without hitting the VFS",
  { skip: !netvfsSo || !fs.existsSync(netvfsSo) },
  () => {
    const dir = tempDir("nv-driver-jcache-");
    const dbPath = path.join(dir, "jcache.db");
    const db = openOpenClawDatabaseSync(dbPath, {
      storageKind: "shared_network",
      networkJournalMode: "PERSIST",
      netvfs: { soPath: netvfsSo!, group: 0, journalCache: 1 },
    });
    try {
      db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT)");
      db.prepare("INSERT INTO t(id, v) VALUES(1, 'x')").run();
      assert.ok(fs.existsSync(`${dbPath}-journal`), "PERSIST should keep the journal file");
      const before = db.netvfsStats();
      assert.equal(before.cfg.journal_cache, 1);
      assert.ok(before.cnt.journal_marks > 0, "expected journal header observations");
      db.resetNetVfsStats();
      for (let i = 0; i < 20; i++) {
        assert.equal((db.prepare("SELECT v FROM t WHERE id = 1").get() as any).v, "x");
      }
      const stats = db.netvfsStats();
      assert.ok(stats.cnt.journal_skips > 0, "expected cached cold journal probes to be skipped");
      assert.equal(Object.values(db.prepare("PRAGMA integrity_check").get())[0], "ok");
    } finally {
      db.close();
      fs.rmSync(dir, { recursive: true, force: true });
    }
  },
);
