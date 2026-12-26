#!/usr/bin/env node
// Minimal WebSocket app for validating the native SQLite <-> SnapshotApply
// Deployment switch on a shared RWX PVC. Runs as a single-writer Pod:
//   MODE=native          node:sqlite DatabaseSync on DB_PATH
//   MODE=snapshot-apply  openOpenClawSnapshotApplyDatabaseSync on LOCAL_DB_PATH
//                        with durableDbPath="../state.db" (DURABLE_DIR/../state.db)
import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

function required(name) {
  const value = process.env[name];
  if (!value) throw new Error(`missing required env ${name}`);
  return value;
}

const MODE = required("MODE");
const DB_PATH = required("DB_PATH");
const LOCAL_DB_PATH = process.env.LOCAL_DB_PATH || "/hot/state.db";
const DURABLE_DIR = process.env.DURABLE_DIR || path.join(path.dirname(DB_PATH), ".snapshot-apply");
const DRIVER_ENTRY = process.env.DRIVER_ENTRY || "";
const PORT = Number(process.env.PORT || 18820);
const LISTEN_HOST = process.env.LISTEN_HOST || "0.0.0.0";
const NATIVE_JOURNAL_MODE = (process.env.NATIVE_JOURNAL_MODE || "PERSIST").toUpperCase();
const LEASE_TTL_MS = Number(process.env.LEASE_TTL_MS || 15000);
const TICK_INTERVAL_MS = Number(process.env.TICK_INTERVAL_MS || 10);

if (MODE !== "native" && MODE !== "snapshot-apply") {
  throw new Error(`MODE must be native or snapshot-apply, got ${MODE}`);
}

const startedAt = new Date().toISOString();
let db;
let restoreInfo = null;
let snapshotState = null;

if (MODE === "native") {
  fs.mkdirSync(path.dirname(DB_PATH), { recursive: true });
  const { DatabaseSync } = await import("node:sqlite");
  db = new DatabaseSync(DB_PATH);
  db.exec(`PRAGMA journal_mode = ${NATIVE_JOURNAL_MODE};`);
  db.exec("PRAGMA synchronous = FULL;");
} else {
  if (!DRIVER_ENTRY) throw new Error("DRIVER_ENTRY is required in snapshot-apply mode");
  const mod = await import(pathToFileURL(DRIVER_ENTRY).href);
  if (typeof mod.openOpenClawSnapshotApplyDatabaseSync !== "function") {
    throw new Error(`driver entry ${DRIVER_ENTRY} does not export openOpenClawSnapshotApplyDatabaseSync`);
  }
  db = mod.openOpenClawSnapshotApplyDatabaseSync(LOCAL_DB_PATH, DURABLE_DIR, {
    durableDbPath: "../state.db",
    fastLocalPath: true,
    leaseTtlMs: LEASE_TTL_MS,
    tickIntervalMs: TICK_INTERVAL_MS,
    leaseWaitMs: Math.max(10000, LEASE_TTL_MS + 5000),
    shutdownSignals: true,
    runtimeOps: false,
    metrics: false,
  });
  restoreInfo = db.restoreInfo ?? null;
}

db.exec(`
  CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    role TEXT NOT NULL,
    body TEXT NOT NULL,
    created_at TEXT NOT NULL
  );
  CREATE TABLE IF NOT EXISTS idempotency (
    key TEXT PRIMARY KEY,
    message_id INTEGER NOT NULL,
    created_at TEXT NOT NULL
  );
`);
if (MODE === "snapshot-apply") db.flush();

function sidecarsFor(filePath) {
  return ["-wal", "-shm", "-journal"].map((suffix) => ({
    suffix,
    exists: fs.existsSync(filePath + suffix),
    size: fs.existsSync(filePath + suffix) ? fs.statSync(filePath + suffix).size : 0,
  }));
}

function readState() {
  if (typeof db.getState !== "function") return null;
  snapshotState = db.getState();
  return snapshotState;
}

function messageCount() {
  const row = db.prepare("SELECT COUNT(*) AS n FROM messages").get();
  return Number(row?.n ?? 0);
}

function readMessages(limit) {
  return db
    .prepare("SELECT id, role, body, created_at FROM messages ORDER BY id ASC LIMIT ?")
    .all(limit)
    .map((row) => ({
      id: Number(row.id),
      role: String(row.role),
      body: String(row.body),
      createdAt: String(row.created_at),
    }));
}

function journalMode() {
  const row = db.prepare("PRAGMA journal_mode").get();
  return String(row?.journal_mode ?? Object.values(row ?? {})[0] ?? "");
}

function health() {
  return {
    ok: true,
    mode: MODE,
    pid: process.pid,
    hostname: os.hostname(),
    node: process.version,
    sqliteVersion: (() => {
      const row = db.prepare("SELECT sqlite_version() AS v").get();
      return String(row?.v ?? Object.values(row ?? {})[0] ?? "");
    })(),
    startedAt,
    dbPath: DB_PATH,
    durableDir: MODE === "snapshot-apply" ? DURABLE_DIR : null,
    localDbPath: MODE === "snapshot-apply" ? LOCAL_DB_PATH : null,
    journalMode: journalMode(),
    messageCount: messageCount(),
    restoreInfo,
    state: readState(),
    leasePresent: MODE === "snapshot-apply" ? fs.existsSync(path.join(DURABLE_DIR, "owner.json")) : false,
    durableSidecars: MODE === "snapshot-apply" ? sidecarsFor(DB_PATH) : sidecarsFor(DB_PATH),
    localSidecars: MODE === "snapshot-apply" ? sidecarsFor(LOCAL_DB_PATH) : [],
    alignmentMarker: MODE === "snapshot-apply" ? fs.existsSync(path.join(path.dirname(LOCAL_DB_PATH), `.${path.basename(LOCAL_DB_PATH)}.netvfs-align.json`)) : false,
  };
}

function chatSend(params = {}) {
  const message = String(params.message ?? "");
  if (!message) throw new Error("params.message is required");
  const key = params.idempotencyKey ? String(params.idempotencyKey) : null;
  let messageSeq = null;
  let duplicate = false;
  if (key) {
    const existing = db.prepare("SELECT message_id FROM idempotency WHERE key = ?").get(key);
    if (existing) {
      duplicate = true;
      messageSeq = Number(existing.message_id);
    }
  }
  if (!duplicate) {
    const now = new Date().toISOString();
    db.exec("BEGIN IMMEDIATE");
    try {
      const info = db.prepare("INSERT INTO messages(role, body, created_at) VALUES('user', ?, ?)").run(message, now);
      messageSeq = Number(info.lastInsertRowid);
      if (key) {
        db.prepare("INSERT INTO idempotency(key, message_id, created_at) VALUES(?, ?, ?)").run(key, messageSeq, now);
      }
      db.exec("COMMIT");
    } catch (error) {
      try {
        db.exec("ROLLBACK");
      } catch {
        // ignore rollback failure
      }
      throw error;
    }
  }
  if (typeof db.flush === "function") db.flush();
  return {
    ok: true,
    mode: MODE,
    messageSeq,
    duplicate,
    count: messageCount(),
    state: readState(),
    restoreInfo,
  };
}

function chatHistory(params = {}) {
  const limit = Math.min(1000, Math.max(1, Number(params.limit || 100)));
  const messages = readMessages(limit);
  return {
    ok: true,
    mode: MODE,
    count: messageCount(),
    messages,
    state: readState(),
    restoreInfo,
  };
}

function handleRequest(message) {
  const id = message?.id ?? null;
  try {
    const method = String(message?.method ?? "");
    const params = message?.params ?? {};
    let result;
    switch (method) {
      case "health":
      case "ping":
        result = method === "ping" ? { ok: true, pong: true } : health();
        break;
      case "chat.send":
        result = chatSend(params);
        break;
      case "chat.history":
        result = chatHistory(params);
        break;
      case "flush":
        if (typeof db.flush === "function") db.flush();
        result = { ok: true, mode: MODE, state: readState() };
        break;
      default:
        return { id, ok: false, error: { code: "METHOD_NOT_FOUND", message: `unknown method ${method}` } };
    }
    return { id, ok: true, result };
  } catch (error) {
    return {
      id,
      ok: false,
      error: { code: error?.code || error?.name || "ERROR", message: String(error?.message ?? error) },
    };
  }
}

function encodeFrame(text, opcode = 0x1) {
  const payload = Buffer.from(text, "utf8");
  let header;
  if (payload.length < 126) {
    header = Buffer.from([0x80 | opcode, payload.length]);
  } else if (payload.length <= 0xffff) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(payload.length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(payload.length), 2);
  }
  return Buffer.concat([header, payload]);
}

function sendJson(socket, value) {
  if (!socket.destroyed) socket.write(encodeFrame(JSON.stringify(value), 0x1));
}

function parseFrames(state, socket, onText) {
  while (true) {
    const buf = state.buffer;
    if (buf.length < 2) return;
    const first = buf[0];
    const second = buf[1];
    const fin = (first & 0x80) !== 0;
    const opcode = first & 0x0f;
    const masked = (second & 0x80) !== 0;
    let length = second & 0x7f;
    let offset = 2;
    if (length === 126) {
      if (buf.length < offset + 2) return;
      length = buf.readUInt16BE(offset);
      offset += 2;
    } else if (length === 127) {
      if (buf.length < offset + 8) return;
      const big = buf.readBigUInt64BE(offset);
      if (big > 16n * 1024n * 1024n) {
        socket.destroy();
        return;
      }
      length = Number(big);
      offset += 8;
    }
    if (length > 4 * 1024 * 1024) {
      socket.destroy();
      return;
    }
    let maskKey = null;
    if (masked) {
      if (buf.length < offset + 4) return;
      maskKey = buf.subarray(offset, offset + 4);
      offset += 4;
    }
    if (buf.length < offset + length) return;
    const payload = Buffer.from(buf.subarray(offset, offset + length));
    state.buffer = buf.subarray(offset + length);
    if (masked && maskKey) {
      for (let i = 0; i < payload.length; i++) payload[i] ^= maskKey[i & 3];
    }
    if (opcode === 0x8) {
      if (!socket.destroyed) {
        socket.write(encodeFrame("", 0x8));
        socket.end();
      }
      return;
    }
    if (opcode === 0x9) {
      if (!socket.destroyed) socket.write(encodeFrame(payload.toString("utf8"), 0xa));
      continue;
    }
    if (opcode === 0xa) continue;
    if (opcode === 0x1 || opcode === 0x2) {
      state.fragments = fin ? payload : Buffer.concat([state.fragments || Buffer.alloc(0), payload]);
      if (!fin) continue;
      const text = state.fragments.toString("utf8");
      state.fragments = null;
      onText(text);
      continue;
    }
    if (opcode === 0x0 && state.fragments) {
      state.fragments = Buffer.concat([state.fragments, payload]);
      if (fin) {
        const text = state.fragments.toString("utf8");
        state.fragments = null;
        onText(text);
      }
    }
  }
}

const server = http.createServer((req, res) => {
  if (req.url === "/healthz" || req.url === "/ready") {
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ ok: true, mode: MODE, hostname: os.hostname() }));
    return;
  }
  res.writeHead(404, { "content-type": "application/json" });
  res.end(JSON.stringify({ ok: false, error: "not found" }));
});

server.on("upgrade", (req, socket) => {
  const key = req.headers["sec-websocket-key"];
  if (!key || String(req.headers.upgrade || "").toLowerCase() !== "websocket") {
    socket.write("HTTP/1.1 400 Bad Request\r\n\r\n");
    socket.destroy();
    return;
  }
  const accept = crypto
    .createHash("sha1")
    .update(`${key}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
    .digest("base64");
  socket.write(
    "HTTP/1.1 101 Switching Protocols\r\n" +
      "Upgrade: websocket\r\n" +
      "Connection: Upgrade\r\n" +
      `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
  );
  const state = { buffer: Buffer.alloc(0), fragments: null };
  socket.on("data", (chunk) => {
    state.buffer = Buffer.concat([state.buffer, chunk]);
    parseFrames(state, socket, (text) => {
      let message;
      try {
        message = JSON.parse(text);
      } catch (error) {
        sendJson(socket, { id: null, ok: false, error: { code: "BAD_JSON", message: String(error?.message ?? error) } });
        return;
      }
      const requests = Array.isArray(message) ? message : [message];
      for (const request of requests) sendJson(socket, handleRequest(request));
    });
  });
  socket.on("error", () => {});
});

server.listen(PORT, LISTEN_HOST, () => {
  console.log(
    JSON.stringify({
      event: "listening",
      mode: MODE,
      host: LISTEN_HOST,
      port: PORT,
      pid: process.pid,
      hostname: os.hostname(),
      dbPath: DB_PATH,
      durableDir: MODE === "snapshot-apply" ? DURABLE_DIR : null,
      localDbPath: MODE === "snapshot-apply" ? LOCAL_DB_PATH : null,
      restoreInfo,
      state: readState(),
      startedAt,
    }),
  );
});
