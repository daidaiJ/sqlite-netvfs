/**
 * End-to-end interop test: Node 24 (node:sqlite app + TS deltastream code)
 * against the native Rust sidecar binary.
 *
 * Prerequisites:
 *   cargo build --manifest-path sidecar/Cargo.toml
 *   node sidecar/test/node-interop.ts
 */
import assert from "node:assert/strict";
import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import readline from "node:readline";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";

import { decodeDeltaSegment } from "../../drivers/ts-sqlite/src/deltastream/wal.ts";
import { openSnapshotApplyDatabaseSync } from "../../drivers/ts-sqlite/src/index.ts";

const here = path.dirname(fileURLToPath(import.meta.url));
const bin =
  process.env.NETVFS_SIDECAR_BIN ||
  path.resolve(here, "..", "target", "debug", process.platform === "win32" ? "netvfs-sidecar.exe" : "netvfs-sidecar");
assert.ok(fs.existsSync(bin), `sidecar binary not found at ${bin}; run cargo build first`);

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), "nv-sidecar-interop-"));
const durable = path.join(tmp, "durable");
const hotPath = path.join(tmp, "hot.db");
const pageSize = 4096;
let app: DatabaseSync | null = null;
let child: ReturnType<typeof spawn> | null = null;
let stderrBuf = "";
let child2: ReturnType<typeof spawn> | null = null;

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function patchName(seq: number): string {
  return `patch-${String(seq).padStart(8, "0")}.dsp`;
}

function readState(durableDir: string): any {
  return JSON.parse(fs.readFileSync(path.join(durableDir, "state.json"), "utf8"));
}

function patchFiles(): string[] {
  return fs
    .readdirSync(path.join(durable, "patches"))
    .filter((n) => /^patch-\d+\.dsp$/.test(n))
    .sort();
}

function copyAndVerify(source: string, name: string): DatabaseSync {
  const dest = path.join(tmp, name);
  fs.copyFileSync(source, dest);
  const db = new DatabaseSync(dest);
  const integrity = db.prepare("PRAGMA integrity_check").get() as any;
  assert.equal(String(integrity?.integrity_check ?? Object.values(integrity)[0]), "ok");
  return db;
}

function messageBodies(db: DatabaseSync): string[] {
  return (db.prepare("SELECT body FROM messages ORDER BY id").all() as any[]).map((r) => String(r.body));
}

function startSidecar(args: string[]): Promise<{ proc: ReturnType<typeof spawn>; port: number }> {
  const proc = spawn(bin, args, { stdio: ["ignore", "pipe", "pipe"] });
  let err = "";
  proc.stderr?.on("data", (d) => {
    err += d.toString("utf8");
    stderrBuf += d.toString("utf8");
  });
  return new Promise((resolve, reject) => {
    const rl = readline.createInterface({ input: proc.stdout! });
    const timer = setTimeout(() => {
      rl.close();
      reject(new Error(`sidecar did not report control_listening in time\nstderr:\n${err}`));
    }, 15000);
    rl.on("line", (line) => {
      const m = /^control_listening tcp:127\.0\.0\.1:(\d+)$/.exec(line.trim());
      if (m) {
        clearTimeout(timer);
        resolve({ proc, port: Number(m[1]) });
      }
    });
    proc.on("exit", (code) => {
      clearTimeout(timer);
      rl.close();
      reject(new Error(`sidecar exited early code=${code}\nstderr:\n${err}`));
    });
    proc.on("error", (e) => {
      clearTimeout(timer);
      reject(e);
    });
  });
}

function control(port: number, request: Record<string, unknown>): Promise<any> {
  return new Promise((resolve, reject) => {
    const sock = net.connect({ host: "127.0.0.1", port });
    let buf = "";
    const timer = setTimeout(() => {
      sock.destroy();
      reject(new Error(`control timeout for ${JSON.stringify(request)}`));
    }, 10000);
    sock.on("connect", () => sock.write(JSON.stringify(request) + "\n"));
    sock.on("data", (d) => {
      buf += d.toString("utf8");
      const idx = buf.indexOf("\n");
      if (idx >= 0) {
        clearTimeout(timer);
        sock.end();
        try {
          resolve(JSON.parse(buf.slice(0, idx)));
        } catch (e) {
          reject(e);
        }
      }
    });
    sock.on("error", (e) => {
      clearTimeout(timer);
      reject(e);
    });
  });
}

function waitForExit(proc: ReturnType<typeof spawn>, timeoutMs: number): Promise<number | null> {
  return new Promise((resolve, reject) => {
    if (proc.exitCode !== null) {
      resolve(proc.exitCode);
      return;
    }
    const timer = setTimeout(() => {
      proc.kill();
      reject(new Error(`sidecar did not exit in ${timeoutMs}ms\nstderr:\n${stderrBuf}`));
    }, timeoutMs);
    proc.once("exit", (code) => {
      clearTimeout(timer);
      resolve(code);
    });
  });
}

async function waitForStateSeq(target: number, timeoutMs: number): Promise<number> {
  const deadline = Date.now() + timeoutMs;
  let last = -1;
  while (Date.now() < deadline) {
    try {
      const st = readState(durable);
      last = Number(st.seq);
      if (last >= target) return last;
    } catch {
      // atomic rename in flight
    }
    await sleep(15);
  }
  throw new Error(`state.json seq did not reach ${target} within ${timeoutMs}ms (last=${last})\nstderr:\n${stderrBuf}`);
}

function applyDecodedPatch(base: Buffer, decoded: ReturnType<typeof decodeDeltaSegment>): Buffer {
  const out = Buffer.alloc(Number(decoded.meta.dbSize));
  base.copy(out, 0, 0, Math.min(base.length, out.length));
  for (const [pgno, page] of decoded.pages) {
    page.copy(out, (pgno - 1) * decoded.meta.pageSize);
  }
  return out;
}

async function main(): Promise<void> {
  // 1. Seed source DB (checkpointed, WAL truncated).
  const seedPath = path.join(tmp, "seed.db");
  {
    const db = new DatabaseSync(seedPath);
    db.exec("PRAGMA page_size = 4096;");
    db.exec("PRAGMA journal_mode = WAL;");
    db.exec("PRAGMA wal_autocheckpoint = 0;");
    db.exec("CREATE TABLE sessions(id INTEGER PRIMARY KEY, title TEXT NOT NULL);");
    db.exec("CREATE TABLE messages(id INTEGER PRIMARY KEY AUTOINCREMENT, session_id INTEGER NOT NULL, body TEXT NOT NULL);");
    db.exec("INSERT INTO sessions(id, title) VALUES (1, 'history');");
    db.exec("INSERT INTO messages(session_id, body) VALUES (1, 'hello'), (1, 'world');");
    db.exec("PRAGMA wal_checkpoint(TRUNCATE);");
    db.close();
  }

  // 2. Native seed command copies snapshot + writes state.json/policy.json.
  const seeded = spawnSync(bin, ["seed", "--durable-dir", durable, "--snapshot", seedPath], {
    encoding: "utf8",
  });
  assert.equal(seeded.status, 0, `seed failed: ${seeded.stderr}`);
  const seedInfo = JSON.parse(seeded.stdout.trim().split(/\r?\n/).pop()!);
  assert.equal(seedInfo.ok, true);
  assert.equal(seedInfo.page_size, pageSize);
  const initialState = readState(durable);
  assert.equal(initialState.seq, 0);
  assert.equal(initialState.page_size, pageSize);
  assert.equal(initialState.db_size, fs.statSync(seedPath).size);
  assert.ok(
    fs.readFileSync(path.join(durable, "snapshot.db")).equals(fs.readFileSync(seedPath)),
    "seeded snapshot differs from source",
  );
  const policyFile = JSON.parse(fs.readFileSync(path.join(durable, "policy.json"), "utf8"));
  assert.equal(policyFile.schema, 1);
  assert.equal(policyFile.policy.max_delta_pages, 256);

  // 3. App hot DB restored from durable snapshot, WAL mode, no autocheckpoint.
  fs.copyFileSync(path.join(durable, "snapshot.db"), hotPath);
  app = new DatabaseSync(hotPath);
  app.exec("PRAGMA journal_mode = WAL;");
  app.exec("PRAGMA wal_autocheckpoint = 0;");
  app.exec("PRAGMA synchronous = NORMAL;");
  const walPath = `${hotPath}-wal`;

  // 4. Start the sidecar publisher.
  const first = await startSidecar([
    "run",
    "--durable-dir",
    durable,
    "--wal-path",
    walPath,
    "--control",
    "tcp:127.0.0.1:0",
    "--tick-interval-ms",
    "10",
    "--flush-interval-ms",
    "40",
    "--max-pages",
    "64",
    "--ttl-ms",
    "5000",
    "--lease-token",
    "interop-sidecar",
  ]);
  child = first.proc;
  const port = first.port;
  const status0 = await control(port, { cmd: "status" });
  assert.equal(status0.ok, true);
  assert.equal(status0.state.seq, 0);
  assert.equal(status0.fenced, false);
  assert.equal(status0.lease.epoch, 1);

  // 5. App commits two transactions; explicit flush publishes them.
  app.exec("BEGIN IMMEDIATE; INSERT INTO messages(session_id, body) VALUES (1, 'from-sidecar-1'); COMMIT;");
  app.exec("BEGIN IMMEDIATE; INSERT INTO messages(session_id, body) VALUES (1, 'from-sidecar-2'); UPDATE sessions SET title = 'history-v2' WHERE id = 1; COMMIT;");
  const flush1 = await control(port, { cmd: "flush" });
  assert.equal(flush1.ok, true, JSON.stringify(flush1));
  const seq1 = Number(flush1.state.seq);
  assert.ok(seq1 >= 1, `expected seq >= 1, got ${seq1}`);
  assert.equal(readState(durable).seq, seq1);
  const patches1 = patchFiles();
  assert.deepEqual(patches1, [patchName(seq1)]);
  const decoded1 = decodeDeltaSegment(
    fs.readFileSync(path.join(durable, "patches", patches1[0])),
    pageSize,
  );
  assert.equal(decoded1.meta.dbSize, Number(flush1.state.db_size));
  assert.ok(decoded1.pages.size > 0);
  {
    const verify = copyAndVerify(path.join(durable, "snapshot.db"), "verify-1.db");
    try {
      assert.deepEqual(messageBodies(verify), ["hello", "world", "from-sidecar-1", "from-sidecar-2"]);
      const title = verify.prepare("SELECT title FROM sessions WHERE id = 1").get() as any;
      assert.equal(title.title, "history-v2");
    } finally {
      verify.close();
    }
  }

  // 6. Pause blocks publication; resume resets WAL state; flush picks up the write.
  const pause = await control(port, { cmd: "pause" });
  assert.equal(pause.ok, true);
  assert.equal(pause.paused, true);
  const seqAtPause = Number((await control(port, { cmd: "status" })).state.seq);
  const prevSnapshot = fs.readFileSync(path.join(durable, "snapshot.db"));
  app.exec("BEGIN IMMEDIATE; INSERT INTO messages(session_id, body) VALUES (1, 'paused-write'); COMMIT;");
  await sleep(150);
  const pausedStatus = await control(port, { cmd: "status" });
  assert.equal(pausedStatus.paused, true);
  assert.equal(pausedStatus.state.seq, seqAtPause, "publication advanced while paused");
  const resume = await control(port, { cmd: "resume" });
  assert.equal(resume.paused, false);
  const flush2 = await control(port, { cmd: "flush" });
  assert.equal(flush2.ok, true, JSON.stringify(flush2));
  const seq2 = Number(flush2.state.seq);
  assert.equal(seq2, seqAtPause + 1);
  assert.equal(readState(durable).seq, seq2);
  assert.deepEqual(patchFiles(), [patchName(seq2)]);
  {
    // Cross-language delta check: decoded TS patch applied to the previous
    // snapshot must byte-equal the durable snapshot the sidecar produced.
    const decoded = decodeDeltaSegment(
      fs.readFileSync(path.join(durable, "patches", patchName(seq2))),
      pageSize,
    );
    const rebuilt = applyDecodedPatch(prevSnapshot, decoded);
    assert.ok(rebuilt.equals(fs.readFileSync(path.join(durable, "snapshot.db"))));
    assert.equal(decoded.meta.dbSize, Number(flush2.state.db_size));
  }
  {
    const verify = copyAndVerify(path.join(durable, "snapshot.db"), "verify-2.db");
    try {
      assert.deepEqual(messageBodies(verify), [
        "hello",
        "world",
        "from-sidecar-1",
        "from-sidecar-2",
        "paused-write",
      ]);
    } finally {
      verify.close();
    }
  }

  // 7. Auto tick publishes without an explicit flush.
  app.exec("BEGIN IMMEDIATE; INSERT INTO messages(session_id, body) VALUES (1, 'auto-tick'); COMMIT;");
  const seq3 = await waitForStateSeq(seq2 + 1, 5000);
  assert.equal(readState(durable).seq, seq3);
  assert.deepEqual(patchFiles(), [patchName(seq3)]);
  const decoded3 = decodeDeltaSegment(
    fs.readFileSync(path.join(durable, "patches", patchName(seq3))),
    pageSize,
  );
  assert.equal(decoded3.meta.dbSize, Number(readState(durable).db_size));
  {
    const verify = copyAndVerify(path.join(durable, "snapshot.db"), "verify-3.db");
    try {
      assert.ok(messageBodies(verify).includes("auto-tick"));
    } finally {
      verify.close();
    }
  }

  // 8. Stop through control; lease is released.
  const stop = await control(port, { cmd: "stop" });
  assert.equal(stop.ok, true);
  const code = await waitForExit(child, 5000);
  child = null;
  assert.equal(code, 0, `sidecar exit=${code}\nstderr:\n${stderrBuf}`);
  assert.equal(fs.existsSync(path.join(durable, "owner.json")), false, "owner.json not released");
  assert.ok(fs.existsSync(path.join(durable, "leases", "claim-1")));

  // 9. TS facade takes over the same durable dir: restore, write, flush, close.
  const local2 = path.join(tmp, "handoff-hot.db");
  const db2 = openSnapshotApplyDatabaseSync({
    localPath: local2,
    durableDir: durable,
    fastLocalPath: true,
    leaseTtlMs: 5000,
    tickIntervalMs: 10,
    autoStart: false,
    runtimeOps: false,
    policy: {
      delta_flush_interval_ms: 20,
      max_delta_pages: 256,
      max_delta_bytes: 1 << 20,
    },
  });
  let seq4: number;
  try {
    assert.equal(db2.isOpen, true);
    assert.equal(db2.restoreInfo.source, "durable");
    const count = db2.prepare("SELECT COUNT(*) AS n FROM messages").get() as any;
    assert.equal(Number(count.n), 6);
    const title = db2.prepare("SELECT title FROM sessions WHERE id = 1").get() as any;
    assert.equal(title.title, "history-v2");
    db2.exec("INSERT INTO messages(session_id, body) VALUES (1, 'from-ts-facade')");
    db2.flush();
    seq4 = Number(db2.getState().seq);
    assert.equal(seq4, seq3 + 1);
    assert.equal(readState(durable).seq, seq4);
  } finally {
    db2.close();
  }
  assert.equal(fs.existsSync(path.join(durable, "owner.json")), false);
  {
    const verify = copyAndVerify(path.join(durable, "snapshot.db"), "verify-4.db");
    try {
      assert.deepEqual(messageBodies(verify), [
        "hello",
        "world",
        "from-sidecar-1",
        "from-sidecar-2",
        "paused-write",
        "auto-tick",
        "from-ts-facade",
      ]);
    } finally {
      verify.close();
    }
  }
  {
    const decoded = decodeDeltaSegment(
      fs.readFileSync(path.join(durable, "patches", patchName(seq4))),
      pageSize,
    );
    assert.equal(decoded.meta.dbSize, readState(durable).db_size);
  }

  // 10. Sidecar resumes from the state the TS facade published.
  const app2 = new DatabaseSync(local2);
  try {
    app2.exec("PRAGMA journal_mode = WAL;");
    app2.exec("PRAGMA wal_autocheckpoint = 0;");
    app2.exec("PRAGMA synchronous = NORMAL;");
    const second = await startSidecar([
      "run",
      "--durable-dir",
      durable,
      "--wal-path",
      `${local2}-wal`,
      "--control",
      "tcp:127.0.0.1:0",
      "--tick-interval-ms",
      "10",
      "--flush-interval-ms",
      "30",
      "--ttl-ms",
      "5000",
      "--lease-token",
      "interop-sidecar-2",
    ]);
    child2 = second.proc;
    const status = await control(second.port, { cmd: "status" });
    assert.equal(status.ok, true);
    assert.equal(status.state.seq, seq4);
    assert.ok(Number(status.lease.epoch) >= 2, `epoch=${status.lease.epoch}`);
    app2.exec("BEGIN IMMEDIATE; INSERT INTO messages(session_id, body) VALUES (1, 'after-ts-handoff'); COMMIT;");
    const seq5 = await waitForStateSeq(seq4 + 1, 5000);
    assert.equal(readState(durable).seq, seq5);
    const decoded5 = decodeDeltaSegment(
      fs.readFileSync(path.join(durable, "patches", patchName(seq5))),
      pageSize,
    );
    assert.equal(decoded5.meta.dbSize, readState(durable).db_size);
    const stop2 = await control(second.port, { cmd: "stop" });
    assert.equal(stop2.ok, true);
    const code2 = await waitForExit(child2, 5000);
    child2 = null;
    assert.equal(code2, 0, `second sidecar exit=${code2}\nstderr:\n${stderrBuf}`);
    assert.equal(fs.existsSync(path.join(durable, "owner.json")), false);
  } finally {
    app2.close();
  }
  {
    const verify = copyAndVerify(path.join(durable, "snapshot.db"), "verify-5.db");
    try {
      const bodies = messageBodies(verify);
      assert.equal(bodies.length, 8);
      assert.equal(bodies[bodies.length - 1], "after-ts-handoff");
    } finally {
      verify.close();
    }
  }

  const finalState = readState(durable);
  console.log(
    JSON.stringify({
      ok: true,
      flow: "sidecar-node-interop",
      seq: finalState.seq,
      db_size: finalState.db_size,
      page_size: finalState.page_size,
      patch_files: patchFiles(),
      lease_released: !fs.existsSync(path.join(durable, "owner.json")),
      checkpoints_verified: 5,
    }),
  );
}

try {
  await main();
} catch (err) {
  console.error(err);
  console.error("--- sidecar stderr ---\n" + stderrBuf);
  process.exitCode = 1;
} finally {
  try {
    app?.close();
  } catch {
    // ignore
  }
  for (const proc of [child, child2]) {
    if (proc && proc.exitCode === null) {
      try {
        proc.kill();
      } catch {
        // ignore
      }
    }
  }
  if (!process.env.KEEP_INTEROP_TMP) {
    try {
      fs.rmSync(tmp, { recursive: true, force: true });
    } catch {
      // best effort on Windows when handles are still unwinding
    }
  }
}
