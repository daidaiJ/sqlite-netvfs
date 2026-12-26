#!/usr/bin/env node
// Real OpenClaw image end-to-end test for the native <-> SnapshotApply handoff
// with a pending patch and an identity-neutral native WAL sidecar commit.
//
// Steps:
//   1. Native OpenClaw Gateway baseline chat in the durable state dir.
//   2. SnapshotApply adopts the agent DB, inserts a probe row, flushes, closes.
//   3. Copy the latest applied patch ahead to create a pending patch; a native
//      Gateway sends a chat message and is SIGKILLed while the commit lives
//      only in openclaw-agent.sqlite-wal.
//   4. A new local path opens SnapshotApply: recovery checkpoints the native
//      WAL, then startup rejects with ERR_DURABLE_SNAPSHOT_MODIFIED and leaves
//      the pending patch in place.
//   5. Quarantine the pending patch; SnapshotApply adopts the refreshed native
//      identity without replaying anything.
//   6. Native Gateway restart verifies chat history, sends one final message,
//      closes cleanly, and the durable DB passes PRAGMA integrity_check.
//
// The token is never written to stdout or the result file.

import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn, spawnSync } from "node:child_process";
import { DatabaseSync } from "node:sqlite";
import { pathToFileURL } from "node:url";
import { performance } from "node:perf_hooks";
import { zstdDecompressSync } from "node:zlib";

const USAGE = `Usage: openclaw_native_handoff_e2e.mjs [options]

  --work-dir <dir>          Empty directory for state, hot copies, logs, result
  --result <file>           Result JSON path (default: <work-dir>/result.json)
  --driver <file>           Built TS driver entry (default: /opt/nv/driver/dist/index.js)
  --openclaw <bin>          openclaw executable (default: openclaw)
  --port <n>                Gateway port (default: 18835)
  --ready-timeout-ms <ms>   Wait for "[gateway] ready" (default: 120000)
  --command-timeout-ms <ms> Chat send/history retry budget (default: 60000)
  --image-label <text>      Container image label recorded in the result
  --image-id <text>         Derived image ID recorded in the result
  --base-image <text>       Base image label/digest recorded in the result
  --host-label <text>       Host label recorded in the result
  --container-init          Record that the container ran with an init process
  -h, --help                Show this help
`;

const DEFAULT_DRIVER = "/opt/nv/driver/dist/index.js";
const SESSION_KEY = "agent:main:main";
const DURABLE_DB_REL = "../agents/main/agent/openclaw-agent.sqlite";
const SIDECAR_SUFFIXES = ["-wal", "-shm", "-journal"];

let token = "";

function redact(text) {
  const value = String(text ?? "");
  return token ? value.split(token).join("<redacted>") : value;
}

function parseArgv(argv) {
  const opts = {
    driver: process.env.NETVFS_DRIVER_ENTRY || DEFAULT_DRIVER,
    openclaw: "openclaw",
    port: 18835,
    readyTimeoutMs: 120000,
    commandTimeoutMs: 60000,
    imageLabel: process.env.NV_E2E_IMAGE || null,
    imageId: process.env.NV_E2E_IMAGE_ID || null,
    baseImage: process.env.NV_E2E_BASE_IMAGE || null,
    hostLabel: process.env.NV_E2E_HOST || null,
    containerInit: false,
  };
  const valueFor = (flag, i) => {
    const value = argv[i + 1];
    if (value === undefined || value.startsWith("--")) throw new Error(`missing value for ${flag}`);
    return value;
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "-h" || arg === "--help") {
      process.stdout.write(USAGE);
      process.exit(0);
    }
    switch (arg) {
      case "--work-dir": opts.workDir = valueFor(arg, i++); break;
      case "--result": opts.resultPath = valueFor(arg, i++); break;
      case "--driver": opts.driver = valueFor(arg, i++); break;
      case "--openclaw": opts.openclaw = valueFor(arg, i++); break;
      case "--port": opts.port = Number(valueFor(arg, i++)); break;
      case "--ready-timeout-ms": opts.readyTimeoutMs = Number(valueFor(arg, i++)); break;
      case "--command-timeout-ms": opts.commandTimeoutMs = Number(valueFor(arg, i++)); break;
      case "--image-label": opts.imageLabel = valueFor(arg, i++); break;
      case "--image-id": opts.imageId = valueFor(arg, i++); break;
      case "--base-image": opts.baseImage = valueFor(arg, i++); break;
      case "--host-label": opts.hostLabel = valueFor(arg, i++); break;
      case "--container-init": opts.containerInit = true; break;
      default: throw new Error(`unknown argument: ${arg}`);
    }
  }
  if (!opts.workDir) throw new Error("--work-dir is required");
  opts.workDir = path.resolve(opts.workDir);
  opts.resultPath = path.resolve(opts.resultPath || path.join(opts.workDir, "result.json"));
  opts.driver = path.resolve(opts.driver);
  if (!Number.isInteger(opts.port) || opts.port < 1 || opts.port > 65535) throw new Error("--port must be 1-65535");
  for (const key of ["readyTimeoutMs", "commandTimeoutMs"]) {
    if (!Number.isInteger(opts[key]) || opts[key] < 1000) throw new Error(`--${key} must be >= 1000`);
  }
  return opts;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function writeStdout(text) {
  const buf = Buffer.from(text);
  let offset = 0;
  while (offset < buf.length) {
    offset += fs.writeSync(1, buf, offset, buf.length - offset);
  }
}

function waitWithTimeout(promise, timeoutMs) {
  return new Promise((resolve) => {
    let settled = false;
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      resolve({ timedOut: true });
    }, timeoutMs);
    promise.then(
      (value) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve({ timedOut: false, value });
      },
      (error) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve({ timedOut: false, error });
      },
    );
  });
}

function parseJsonLoose(text, method) {
  const trimmed = String(text ?? "").trim();
  if (!trimmed) throw new Error(`${method}: empty stdout`);
  try {
    return JSON.parse(trimmed);
  } catch {}
  const start = trimmed.search(/[[{]/);
  const end = Math.max(trimmed.lastIndexOf("}"), trimmed.lastIndexOf("]"));
  if (start !== -1 && end > start) {
    try {
      return JSON.parse(trimmed.slice(start, end + 1));
    } catch {}
  }
  throw new Error(`${method}: stdout is not JSON: ${redact(trimmed).slice(0, 300)}`);
}

function readJson(file) {
  return JSON.parse(fs.readFileSync(file, "utf8"));
}

function writeJsonAtomic(file, value) {
  fs.mkdirSync(path.dirname(file), { recursive: true });
  const tmp = `${file}.tmp.${process.pid}`;
  fs.writeFileSync(tmp, JSON.stringify(value, null, 2) + "\n");
  fs.renameSync(tmp, file);
}

function sha256File(file) {
  return crypto.createHash("sha256").update(fs.readFileSync(file)).digest("hex");
}

function fileSizeOrZero(file) {
  try {
    return fs.statSync(file).size;
  } catch {
    return 0;
  }
}

function fileIdentity(file) {
  const st = fs.statSync(file, { bigint: true });
  const header = Buffer.alloc(100);
  const fd = fs.openSync(file, "r");
  let read = 0;
  try {
    read = fs.readSync(fd, header, 0, header.length, 0);
  } finally {
    fs.closeSync(fd);
  }
  if (read < 100) throw new Error(`${file} is smaller than a SQLite header`);
  if (header.subarray(0, 16).toString("latin1") !== "SQLite format 3\u0000") {
    throw new Error(`${file} is not a SQLite database`);
  }
  const rawPageSize = header.readUInt16BE(16);
  return {
    dev: String(st.dev),
    ino: String(st.ino),
    size: Number(st.size),
    mtime_ns: String(st.mtimeNs),
    ctime_ns: String(st.ctimeNs),
    page_size: rawPageSize === 1 ? 65536 : rawPageSize,
    write_version: header[18],
    read_version: header[19],
    change_counter: header.readUInt32BE(24),
    header_sha256: crypto.createHash("sha256").update(header.subarray(0, 100)).digest("hex"),
  };
}

function identityCore(identity) {
  if (!identity) return null;
  return {
    size: identity.size,
    change_counter: identity.change_counter,
    header_sha256: identity.header_sha256,
  };
}

function snapshotCore(snapshot) {
  if (!snapshot) return null;
  return {
    size: snapshot.size,
    change_counter: snapshot.change_counter,
    header_sha256: snapshot.header_sha256,
  };
}

function sameCore(a, b) {
  return (
    !!a &&
    !!b &&
    a.size === b.size &&
    a.change_counter === b.change_counter &&
    a.header_sha256 === b.header_sha256
  );
}

function sameSnapshotIdentity(snapshot, identity) {
  return (
    !!snapshot &&
    !!identity &&
    snapshot.dev === identity.dev &&
    snapshot.ino === identity.ino &&
    Number(snapshot.size) === Number(identity.size) &&
    snapshot.mtime_ns === identity.mtime_ns &&
    snapshot.ctime_ns === identity.ctime_ns &&
    snapshot.change_counter === identity.change_counter &&
    snapshot.header_sha256 === identity.header_sha256
  );
}

function sidecarInfo(file) {
  const info = {};
  for (const suffix of SIDECAR_SUFFIXES) {
    const p = `${file}${suffix}`;
    let exists = false;
    let size = 0;
    try {
      size = fs.statSync(p).size;
      exists = true;
    } catch {}
    info[suffix.slice(1)] = { exists, size };
  }
  return info;
}

function noSidecars(sidecars) {
  return !sidecars.wal.exists && !sidecars.shm.exists && !sidecars.journal.exists;
}

function parseWal(walPath) {
  if (!fs.existsSync(walPath)) return null;
  const size = fs.statSync(walPath).size;
  const info = { size, header: null, frames: 0, commitFrames: 0, maxDbSize: 0 };
  if (size < 32) return { ...info, note: "shorter than a WAL header" };
  const buf = fs.readFileSync(walPath);
  const magic = buf.readUInt32BE(0);
  const pageSize = buf.readUInt32BE(8);
  info.header = {
    magic: `0x${magic.toString(16)}`,
    pageSize,
    checkpointSeq: buf.readUInt32BE(12),
  };
  if (magic !== 0x377f0682 && magic !== 0x377f0683) {
    return { ...info, note: "unexpected WAL magic" };
  }
  if (pageSize < 512 || pageSize > 65536) {
    return { ...info, note: "invalid WAL page size" };
  }
  const frameSize = 24 + pageSize;
  let offset = 32;
  while (offset + frameSize <= size) {
    const pageNo = buf.readUInt32BE(offset);
    const dbSize = buf.readUInt32BE(offset + 4);
    if (pageNo === 0 || pageNo > 0x7fffffff) break;
    info.frames++;
    if (dbSize > 0) {
      info.commitFrames++;
      info.maxDbSize = Math.max(info.maxDbSize, dbSize);
    }
    offset += frameSize;
  }
  info.frameBytesScanned = offset;
  return info;
}

function listPatches(patchesDir) {
  let names = [];
  try {
    names = fs.readdirSync(patchesDir);
  } catch {
    return [];
  }
  const out = [];
  for (const name of names) {
    const match = /^patch-(\d+)\.dsp$/.exec(name);
    if (!match) continue;
    const file = path.join(patchesDir, name);
    out.push({ seq: Number(match[1]), name, file, bytes: fs.statSync(file).size, sha256: sha256File(file) });
  }
  out.sort((a, b) => a.seq - b.seq);
  return out;
}

function decodeTranscriptRow(row) {
  if (row?.event_json) return String(row.event_json);
  if (row?.event_zstd) {
    try {
      return zstdDecompressSync(row.event_zstd).toString("utf8");
    } catch {
      return "";
    }
  }
  return "";
}

function countTranscriptMarkers(db, markers) {
  const rows = db.prepare("SELECT event_json, event_zstd FROM transcript_events").all();
  const counts = { totalEvents: rows.length };
  for (const name of Object.keys(markers)) counts[name] = 0;
  for (const row of rows) {
    const text = decodeTranscriptRow(row);
    for (const [name, marker] of Object.entries(markers)) {
      if (text.includes(marker)) counts[name]++;
    }
  }
  return counts;
}

// Inspect a consistent copy so read-only opens never create or checkpoint
// sidecars next to the real durable DB.
function copyInspectDb(file, { probeTable = false, markers = {} } = {}) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nv-e2e-copy-"));
  const copy = path.join(dir, "copy.sqlite");
  try {
    fs.copyFileSync(file, copy);
    const copiedSidecars = [];
    for (const suffix of SIDECAR_SUFFIXES) {
      const src = `${file}${suffix}`;
      if (fs.existsSync(src)) {
        fs.copyFileSync(src, `${copy}${suffix}`);
        copiedSidecars.push(suffix);
      }
    }
    const db = new DatabaseSync(copy);
    try {
      const integrityRow = db.prepare("PRAGMA integrity_check").get();
      const integrity = String(integrityRow?.integrity_check ?? Object.values(integrityRow ?? {})[0] ?? "");
      let transcript = null;
      if (Object.keys(markers).length > 0) {
        try {
          transcript = countTranscriptMarkers(db, markers);
        } catch (error) {
          transcript = { error: redact(error?.message ?? error) };
        }
      }
      let probes = null;
      if (probeTable) {
        probes = {};
        try {
          const rows = db.prepare("SELECT marker FROM nv_handoff_probe ORDER BY id").all();
          for (const row of rows) {
            const key = String(row.marker);
            probes[key] = (probes[key] ?? 0) + 1;
          }
        } catch (error) {
          probes.error = redact(error?.message ?? error);
        }
      }
      return { integrity, copiedSidecars, transcript, probes };
    } finally {
      db.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

function gatewayLogTail(logPath, maxLines = 60) {
  try {
    const text = fs.readFileSync(logPath, "utf8");
    const lines = text.split(/\r?\n/).filter(Boolean);
    return redact(lines.slice(-maxLines).join("\n")).slice(0, 12000);
  } catch {
    return "";
  }
}

function writeOpenClawConfig(stateDir, homeDir, port) {
  const workspace = path.join(homeDir, "workspace");
  fs.mkdirSync(stateDir, { recursive: true });
  fs.mkdirSync(workspace, { recursive: true });
  const config = {
    gateway: { mode: "local", port, auth: { mode: "token", token } },
    agents: {
      entries: {
        main: {
          name: "main",
          workspace,
          identity: { name: "main" },
        },
      },
      defaults: { workspace },
    },
    plugins: {
      entries: {
        anthropic: { config: { sessionCatalog: { enabled: false } } },
        codex: { config: { sessionCatalog: { enabled: false } } },
      },
    },
  };
  fs.writeFileSync(path.join(stateDir, "openclaw.json"), JSON.stringify(config, null, 2) + "\n", { mode: 0o600 });
}

function startGateway({ openclaw, stateDir, homeDir, logPath, port }) {
  fs.mkdirSync(homeDir, { recursive: true });
  fs.mkdirSync(path.dirname(logPath), { recursive: true });
  const logFd = fs.openSync(logPath, "w");
  const startedAt = performance.now();
  let child;
  try {
    child = spawn(openclaw, ["gateway", "run", "--allow-unconfigured", "--port", String(port)], {
      cwd: homeDir,
      env: { ...process.env, HOME: homeDir, OPENCLAW_STATE_DIR: stateDir },
      detached: true,
      stdio: ["ignore", logFd, logFd],
    });
  } finally {
    fs.closeSync(logFd);
  }
  const gw = { child, logPath, stateDir, homeDir, port, startedAt, exited: null, exitPromise: null };
  gw.exitPromise = new Promise((resolve) => {
    child.once("exit", (code, signal) => {
      if (!gw.exited) gw.exited = { code, signal, atMs: Math.round(performance.now() - startedAt) };
      resolve(gw.exited);
    });
    child.once("error", (error) => {
      if (!gw.exited) {
        gw.exited = { error: redact(error?.message ?? error), atMs: Math.round(performance.now() - startedAt) };
      }
      resolve(gw.exited);
    });
  });
  return gw;
}

async function signalGateway(gw, signal, group = true) {
  if (!gw.child?.pid) return;
  try {
    if (group) process.kill(-gw.child.pid, signal);
    else process.kill(gw.child.pid, signal);
  } catch (error) {
    if (error?.code !== "ESRCH") {
      try {
        gw.child.kill(signal);
      } catch {}
    }
  }
}

async function stopGateway(gw, graceMs = 60000) {
  if (gw.exited) {
    return { requestedSignal: "SIGTERM", elapsedMs: 0, graceful: true, forcedKill: false, exit: gw.exited };
  }
  const started = performance.now();
  // Signal only the Gateway process so its own child cleanup can run; the
  // whole process group is reserved for the forced SIGKILL path.
  await signalGateway(gw, "SIGTERM", false);
  let result = await waitWithTimeout(gw.exitPromise, graceMs);
  let forcedKill = false;
  if (result.timedOut) {
    forcedKill = true;
    await signalGateway(gw, "SIGKILL", true);
    result = await waitWithTimeout(gw.exitPromise, 5000);
  }
  return {
    requestedSignal: "SIGTERM",
    elapsedMs: Math.round(performance.now() - started),
    graceful: !forcedKill && !!gw.exited,
    forcedKill,
    timedOut: result.timedOut,
    exit: gw.exited ?? null,
  };
}

async function killGateway(gw, waitMs = 5000) {
  if (gw.exited) {
    return { signal: "SIGKILL", elapsedMs: 0, exited: true, timedOut: false, exit: gw.exited };
  }
  const started = performance.now();
  await signalGateway(gw, "SIGKILL", true);
  const result = await waitWithTimeout(gw.exitPromise, waitMs);
  return {
    signal: "SIGKILL",
    elapsedMs: Math.round(performance.now() - started),
    exited: !!gw.exited,
    timedOut: result.timedOut,
    exit: gw.exited ?? null,
  };
}

async function waitForReady(gw, timeoutMs) {
  const started = Date.now();
  while (Date.now() - started < timeoutMs) {
    if (gw.exited) {
      throw new Error(`gateway exited before ready: ${JSON.stringify(gw.exited)}\n${gatewayLogTail(gw.logPath)}`);
    }
    let log = "";
    try {
      log = fs.readFileSync(gw.logPath, "utf8");
    } catch {}
    const match = /.*\[gateway\]\s*ready.*/i.exec(log);
    if (match) {
      return { readyMs: Date.now() - started, readyLine: redact(match[0].trim()).slice(0, 200) };
    }
    await sleep(200);
  }
  throw new Error(`gateway was not ready after ${timeoutMs} ms\n${gatewayLogTail(gw.logPath)}`);
}

function gatewayCall(gw, openclaw, method, params, commandTimeoutMs) {
  const args = [
    "gateway",
    "call",
    method,
    "--url",
    `ws://127.0.0.1:${gw.port}`,
    "--token",
    token,
    "--json",
  ];
  if (params !== undefined) args.push("--params", JSON.stringify(params));
  const result = spawnSync(openclaw, args, {
    encoding: "utf8",
    timeout: commandTimeoutMs,
    maxBuffer: 16 * 1024 * 1024,
    cwd: gw.homeDir,
    env: { ...process.env, HOME: gw.homeDir, OPENCLAW_STATE_DIR: gw.stateDir },
  });
  if (result.error) throw new Error(`${method}: ${redact(result.error.message)}`);
  if (result.status !== 0) {
    const detail = redact((result.stderr || result.stdout || "").trim()).slice(0, 400);
    throw new Error(`${method}: openclaw exited ${result.status}: ${detail}`);
  }
  return parseJsonLoose(result.stdout, method);
}

function sanitizeChatSend(response) {
  if (!response || typeof response !== "object") return { response: response ?? null };
  const out = {};
  for (const key of ["ok", "status", "messageSeq", "runId"]) {
    if (key in response) out[key] = response[key];
  }
  if (Object.keys(out).length === 0) out.responseKeys = Object.keys(response);
  return out;
}

async function sendChat(gw, openclaw, label, message, timeoutMs) {
  const params = {
    sessionKey: SESSION_KEY,
    message,
    idempotencyKey: `nv-e2e-${label}-${crypto.randomBytes(4).toString("hex")}`,
  };
  const started = Date.now();
  let attempts = 0;
  let lastError = null;
  while (Date.now() - started < timeoutMs) {
    attempts++;
    try {
      const response = gatewayCall(gw, openclaw, "chat.send", params, Math.min(timeoutMs, 30000));
      if (response && response.ok === false) {
        lastError = redact(JSON.stringify(response)).slice(0, 300);
      } else {
        return {
          attempts,
          elapsedMs: Date.now() - started,
          response: sanitizeChatSend(response),
        };
      }
    } catch (error) {
      lastError = redact(error?.message ?? error);
    }
    await sleep(1000);
  }
  throw new Error(`chat.send(${label}) failed after ${attempts} attempts: ${lastError}`);
}

function summarizeHistory(history) {
  const messages = Array.isArray(history?.messages) ? history.messages : [];
  return {
    sessionKey: history?.sessionKey ?? null,
    sessionId: history?.sessionId ?? null,
    totalMessages: history?.totalMessages ?? null,
    messages: messages.map((message) => ({
      role: message?.role ?? null,
      content:
        typeof message?.content === "string"
          ? message.content.slice(0, 200)
          : JSON.stringify(message?.content ?? null).slice(0, 200),
      timestamp: message?.timestamp ?? null,
    })),
  };
}

function historyContains(summary, marker) {
  return (summary?.messages ?? []).some((message) => String(message.content ?? "").includes(marker));
}

async function waitForHistory(gw, openclaw, markers, timeoutMs) {
  const started = Date.now();
  let attempts = 0;
  let lastError = null;
  while (Date.now() - started < timeoutMs) {
    attempts++;
    try {
      const history = gatewayCall(gw, openclaw, "chat.history", { sessionKey: SESSION_KEY, limit: 50 }, 30000);
      if (history && history.ok === false) {
        lastError = redact(JSON.stringify(history)).slice(0, 300);
      } else {
        const summary = summarizeHistory(history);
        if (markers.every((marker) => historyContains(summary, marker))) {
          return { attempts, elapsedMs: Date.now() - started, history: summary };
        }
        lastError = `missing marker(s); messages=${summary.messages.length}`;
      }
    } catch (error) {
      lastError = redact(error?.message ?? error);
    }
    await sleep(500);
  }
  throw new Error(`chat.history missing marker(s) after ${attempts} attempts: ${lastError}`);
}

function makeCheck(result) {
  return function check(phase, name, ok, expected, actual) {
    const entry = { phase, name, ok: Boolean(ok), expected, actual };
    result.checks.push(entry);
    if (!ok) {
      throw new Error(`check failed [${phase}] ${name}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`);
    }
  };
}

async function main() {
  const opts = parseArgv(process.argv.slice(2));
  token = crypto.randomBytes(24).toString("hex");
  const runId = `${Date.now().toString(36)}-${crypto.randomBytes(3).toString("hex")}`;
  const markers = {
    baseline: `nv-handoff-baseline-${runId}`,
    probe: `nv-handoff-probe-${runId}`,
    bypass: `nv-handoff-bypass-${runId}`,
    final: `nv-handoff-final-${runId}`,
  };
  const result = {
    test: "openclaw-real-image-native-handoff-e2e",
    generatedAt: new Date().toISOString(),
    runId,
    ok: false,
    environment: {
      platform: process.platform,
      arch: process.arch,
      release: os.release(),
      hostname: os.hostname(),
      container: fs.existsSync("/.dockerenv"),
      containerInit: opts.containerInit,
      hostLabel: opts.hostLabel,
      node: process.version,
      nodeSqlite: process.versions.sqlite ?? null,
      imageLabel: opts.imageLabel,
      imageId: opts.imageId,
      baseImage: opts.baseImage,
      driverEntry: opts.driver,
      driverVersion: null,
      openclaw: null,
      workDir: opts.workDir,
      port: opts.port,
    },
    markers,
    checks: [],
    steps: {},
  };
  const check = makeCheck(result);
  let activeGateway = null;
  let lastGatewayLogPath = null;

  try {
    if (fs.existsSync(opts.workDir) && fs.readdirSync(opts.workDir).length > 0) {
      throw new Error(`--work-dir must be empty: ${opts.workDir}`);
    }
    fs.mkdirSync(opts.workDir, { recursive: true });
    if (!fs.existsSync(opts.driver)) throw new Error(`driver entry not found: ${opts.driver}`);

    const versionResult = spawnSync(opts.openclaw, ["--version"], { encoding: "utf8", timeout: 20000 });
    if (versionResult.status === 0) {
      result.environment.openclaw = (versionResult.stdout || "").trim().split(/\r?\n/)[0] || null;
    }

    const driver = await import(pathToFileURL(opts.driver).href);
    if (typeof driver.openOpenClawSnapshotApplyDatabaseSync !== "function") {
      throw new Error(`${opts.driver} does not export openOpenClawSnapshotApplyDatabaseSync`);
    }
    try {
      const pkg = JSON.parse(
        fs.readFileSync(path.resolve(path.dirname(opts.driver), "..", "package.json"), "utf8"),
      );
      result.environment.driverVersion = pkg.version ?? null;
    } catch {}

    const stateDir = path.join(opts.workDir, "durable-state");
    const homeDir = path.join(opts.workDir, "home");
    const logsDir = path.join(opts.workDir, "logs");
    const hotRoot = path.join(opts.workDir, "hot");
    const durableDir = path.join(stateDir, ".snapshot-apply");
    const patchesDir = path.join(durableDir, "patches");
    const statePath = path.join(durableDir, "state.json");
    const durableDb = path.resolve(durableDir, DURABLE_DB_REL);
    const expectedAgentDb = path.join(stateDir, "agents", "main", "agent", "openclaw-agent.sqlite");
    if (durableDb !== expectedAgentDb) throw new Error(`unexpected durable DB path resolution: ${durableDb}`);
    result.paths = {
      stateDir,
      homeDir,
      durableDir,
      durableDbPath: DURABLE_DB_REL,
      durableDb,
      patchesDir,
      statePath,
    };

    writeOpenClawConfig(stateDir, homeDir, opts.port);
    const snapshotOptions = {
      durableDbPath: DURABLE_DB_REL,
      fastLocalPath: true,
      runtimeOps: false,
      metrics: false,
      shutdownSignals: false,
      leaseTtlMs: 300000,
      leaseWaitMs: 0,
      autoStart: false,
    };
    const localPathFor = (phase) =>
      path.join(hotRoot, phase, "agents", "main", "agent", "openclaw-agent.sqlite");

    // 1. Native OpenClaw baseline.
    {
      const phase = "1_native_baseline";
      const logPath = path.join(logsDir, "gateway-baseline.log");
      lastGatewayLogPath = logPath;
      const gw = startGateway({
        openclaw: opts.openclaw,
        stateDir,
        homeDir,
        logPath,
        port: opts.port,
      });
      activeGateway = gw;
      const ready = await waitForReady(gw, opts.readyTimeoutMs);
      const send = await sendChat(gw, opts.openclaw, "baseline", markers.baseline, opts.commandTimeoutMs);
      const history = await waitForHistory(gw, opts.openclaw, [markers.baseline], opts.commandTimeoutMs);
      const shutdown = await stopGateway(gw, 60000);
      activeGateway = null;
      const sidecars = sidecarInfo(durableDb);
      const dbExists = fs.existsSync(durableDb);
      let identity = null;
      let copyInspect = null;
      if (dbExists) {
        identity = fileIdentity(durableDb);
        copyInspect = copyInspectDb(durableDb, { markers: { baseline: markers.baseline } });
      }
      result.steps[phase] = {
        ready,
        chat: { send, history },
        shutdown,
        sidecars,
        durableDb: { exists: dbExists, identity, copyInspect },
      };
      check(phase, "OpenClaw Gateway reached [gateway] ready", true, true, true);
      check(phase, "native Gateway stopped by SIGTERM without forced kill", shutdown.graceful, true, shutdown.graceful);
      check(phase, "agent database exists after baseline chat", dbExists, true, dbExists);
      check(phase, "baseline message persisted in durable agent DB", (copyInspect?.transcript?.baseline ?? 0) >= 1, ">=1", copyInspect?.transcript ?? null);
      check(phase, "baseline durable DB integrity_check", copyInspect?.integrity === "ok", "ok", copyInspect?.integrity ?? null);
      check(
        phase,
        "clean baseline shutdown leaves no non-empty WAL sidecar",
        !sidecars.wal.exists || sidecars.wal.size === 0,
        "absent or empty",
        sidecars.wal,
      );
    }

    // 2. SnapshotApply takeover, probe write, flush, close, and pending patch.
    let patchesAfterClose;
    let stateAfterClose;
    let durableIdentityAfterClose;
    let pending;
    {
      const phase = "2_snapshot_apply_takeover";
      const localPath = localPathFor("phase2-takeover");
      let db = null;
      let restoreInfo = null;
      let stateOpen = null;
      let probeCountWhileOpen = null;
      let integrityWhileOpen = null;
      let insertChanges = null;
      let stateAfterFlush = null;
      let closeError = null;
      let openError = null;
      const adoptIdentity = fileIdentity(durableDb);
      try {
        db = driver.openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, snapshotOptions);
        restoreInfo = db.restoreInfo ?? null;
        stateOpen = db.getState();
        db.exec(
          "CREATE TABLE IF NOT EXISTS nv_handoff_probe (id INTEGER PRIMARY KEY, marker TEXT NOT NULL, created_at TEXT NOT NULL)",
        );
        const insert = db
          .prepare("INSERT INTO nv_handoff_probe(marker, created_at) VALUES(?, ?)")
          .run(markers.probe, new Date().toISOString());
        insertChanges = Number(insert?.changes ?? -1);
        db.flush();
        stateAfterFlush = db.getState();
        const probeRow = db
          .prepare("SELECT COUNT(*) AS n FROM nv_handoff_probe WHERE marker = ?")
          .get(markers.probe);
        probeCountWhileOpen = Number(probeRow?.n ?? -1);
        const integrityRow = db.prepare("PRAGMA integrity_check").get();
        integrityWhileOpen = String(integrityRow?.integrity_check ?? Object.values(integrityRow ?? {})[0] ?? "");
      } catch (error) {
        openError = redact(error?.message ?? error);
      } finally {
        if (db) {
          try {
            db.close();
          } catch (error) {
            closeError = redact(error?.message ?? error);
          }
        }
      }
      if (openError) throw new Error(`SnapshotApply takeover failed: ${openError}`);

      stateAfterClose = readJson(statePath);
      durableIdentityAfterClose = fileIdentity(durableDb);
      patchesAfterClose = listPatches(patchesDir);
      const sidecarsAfterClose = sidecarInfo(durableDb);
      const latest = patchesAfterClose[patchesAfterClose.length - 1];
      if (latest) {
        const pendingSeq = latest.seq + 1;
        const pendingName = `patch-${String(pendingSeq).padStart(8, "0")}.dsp`;
        const pendingPath = path.join(patchesDir, pendingName);
        fs.copyFileSync(latest.file, pendingPath);
        pending = {
          seq: pendingSeq,
          name: pendingName,
          path: pendingPath,
          bytes: fs.statSync(pendingPath).size,
          sha256: sha256File(pendingPath),
          sourcePatch: { seq: latest.seq, name: latest.name, bytes: latest.bytes, sha256: latest.sha256 },
        };
      }
      result.steps[phase] = {
        localPath,
        open: { restoreInfo, state: stateOpen, adoptIdentity, openError },
        write: { marker: markers.probe, insertChanges, probeCountWhileOpen, integrityWhileOpen, stateAfterFlush },
        close: { closeError, state: stateAfterClose, durableIdentity: durableIdentityAfterClose, sidecars: sidecarsAfterClose },
        patchesAfterClose,
        pending,
        statePathSha256: sha256File(statePath),
      };
      check(phase, "takeover opened without error", openError === null, null, openError);
      check(phase, "takeover restored from durable bare DB", restoreInfo?.source === "durable", "durable", restoreInfo?.source ?? null);
      check(phase, "takeover adopted state at seq 0", stateOpen?.seq === 0, 0, stateOpen?.seq ?? null);
      check(phase, "probe row inserted and committed", insertChanges === 1 && probeCountWhileOpen === 1, 1, probeCountWhileOpen);
      check(phase, "durable integrity_check after flush", integrityWhileOpen === "ok", "ok", integrityWhileOpen);
      check(phase, "flush advanced state seq", (stateAfterFlush?.seq ?? 0) >= 1, ">=1", stateAfterFlush?.seq ?? null);
      check(phase, "latest applied patch retained", patchesAfterClose.length === 1, 1, patchesAfterClose.length);
      check(
        phase,
        "state.json snapshot identity matches durable DB after close",
        sameSnapshotIdentity(stateAfterClose?.snapshot, durableIdentityAfterClose),
        snapshotCore(stateAfterClose?.snapshot),
        identityCore(durableIdentityAfterClose),
      );
      check(phase, "SnapshotApply close wrote no durable sidecars", noSidecars(sidecarsAfterClose), "all absent", sidecarsAfterClose);
      check(phase, "pending patch copied ahead of state seq", pending?.seq === (stateAfterClose?.seq ?? -1) + 1, (stateAfterClose?.seq ?? -1) + 1, pending?.seq ?? null);
    }

    // 3. Native OpenClaw bypass write: identity-neutral WAL-only commit + SIGKILL.
    let identityAfterKill;
    let sidecarsAfterKill;
    let stateBeforeReject;
    {
      const phase = "3_native_bypass_wal_commit";
      const identityBeforeNative = fileIdentity(durableDb);
      const logPath = path.join(logsDir, "gateway-bypass.log");
      lastGatewayLogPath = logPath;
      const gw = startGateway({
        openclaw: opts.openclaw,
        stateDir,
        homeDir,
        logPath,
        port: opts.port,
      });
      activeGateway = gw;
      const ready = await waitForReady(gw, opts.readyTimeoutMs);
      const identityAfterReady = fileIdentity(durableDb);
      const send = await sendChat(gw, opts.openclaw, "bypass", markers.bypass, opts.commandTimeoutMs);
      const history = await waitForHistory(
        gw,
        opts.openclaw,
        [markers.baseline, markers.bypass],
        opts.commandTimeoutMs,
      );
      const identityAfterSend = fileIdentity(durableDb);
      const walBeforeKill = parseWal(`${durableDb}-wal`);
      const kill = await killGateway(gw);
      activeGateway = null;
      identityAfterKill = fileIdentity(durableDb);
      sidecarsAfterKill = sidecarInfo(durableDb);
      const walAfterKill = parseWal(`${durableDb}-wal`);
      const copyInspect = copyInspectDb(durableDb, {
        probeTable: true,
        markers: { baseline: markers.baseline, bypass: markers.bypass },
      });
      stateBeforeReject = readJson(statePath);
      result.steps[phase] = {
        ready,
        chat: { send, history },
        kill,
        identityBeforeNative,
        identityAfterReady,
        identityAfterSend,
        identityAfterKill,
        sidecarsAfterKill,
        walBeforeKill,
        walAfterKill,
        walOnlyCopyInspect: copyInspect,
      };
      check(phase, "bypass Gateway reached [gateway] ready", true, true, true);
      check(phase, "chat.history shows baseline + bypass messages", historyContains(history.history, markers.baseline) && historyContains(history.history, markers.bypass), [markers.baseline, markers.bypass], history.history.messages);
      check(phase, "bypass Gateway was SIGKILLed", kill.exited, true, kill.exited);
      check(
        phase,
        "main DB size/change counter/header stay unchanged across native bypass",
        sameCore(identityBeforeNative, identityAfterReady) &&
          sameCore(identityBeforeNative, identityAfterSend) &&
          sameCore(identityBeforeNative, identityAfterKill),
        identityCore(identityBeforeNative),
        identityCore(identityAfterKill),
      );
      check(
        phase,
        "bypass chat leaves the main DB file untouched (mtime/ctime unchanged from ready to kill)",
        identityAfterReady.mtime_ns === identityAfterSend.mtime_ns &&
          identityAfterReady.ctime_ns === identityAfterSend.ctime_ns &&
          identityAfterReady.mtime_ns === identityAfterKill.mtime_ns &&
          identityAfterReady.ctime_ns === identityAfterKill.ctime_ns,
        { mtime_ns: identityAfterReady.mtime_ns, ctime_ns: identityAfterReady.ctime_ns },
        { mtime_ns: identityAfterKill.mtime_ns, ctime_ns: identityAfterKill.ctime_ns },
      );
      check(
        phase,
        "killed native writer leaves a non-empty WAL sidecar",
        sidecarsAfterKill.wal.exists && sidecarsAfterKill.wal.size > 0,
        true,
        sidecarsAfterKill.wal,
      );
      check(
        phase,
        "WAL contains committed native frames",
        (walAfterKill?.commitFrames ?? 0) >= 1 && (walAfterKill?.frames ?? 0) >= 1,
        ">=1 commit frame",
        walAfterKill,
      );
      check(
        phase,
        "copy of main DB + WAL preserves bypass, baseline and probe row",
        copyInspect.integrity === "ok" &&
          (copyInspect.transcript?.baseline ?? 0) >= 1 &&
          (copyInspect.transcript?.bypass ?? 0) >= 1 &&
          (copyInspect.probes?.[markers.probe] ?? 0) >= 1,
        "integrity ok and all markers present",
        copyInspect,
      );
    }

    // 4. New local path + pending patch -> reject and recover the native WAL.
    let identityAfterReject;
    let sidecarsAfterReject;
    {
      const phase = "4_snapshot_apply_pending_patch_rejected";
      const rejectLocalPath = localPathFor("phase4-reject");
      const stateShaBefore = sha256File(statePath);
      const pendingShaBefore = sha256File(pending.path);
      let error = null;
      let unexpectedDb = null;
      try {
        unexpectedDb = driver.openOpenClawSnapshotApplyDatabaseSync(rejectLocalPath, durableDir, snapshotOptions);
      } catch (caught) {
        error = caught;
      }
      let unexpectedOpenState = null;
      if (unexpectedDb) {
        try {
          unexpectedOpenState = unexpectedDb.getState();
          unexpectedDb.close();
        } catch {}
      }
      const stateShaAfter = sha256File(statePath);
      const pendingExists = fs.existsSync(pending.path);
      const pendingShaAfter = pendingExists ? sha256File(pending.path) : null;
      const sidecars = sidecarInfo(durableDb);
      const identity = fileIdentity(durableDb);
      identityAfterReject = identity;
      sidecarsAfterReject = sidecars;
      const stateAfter = readJson(statePath);
      const patchesAfter = listPatches(patchesDir);
      const pendingAhead = patchesAfter.filter((patch) => patch.seq > (stateAfter?.seq ?? 0));
      const rejectLocalExists = fs.existsSync(rejectLocalPath);
      const copyInspect = copyInspectDb(durableDb, {
        probeTable: true,
        markers: { baseline: markers.baseline, bypass: markers.bypass },
      });
      const errorInfo = error
        ? {
            name: error.name,
            code: error.code ?? null,
            pending_patches: error.pending_patches ?? null,
            message: redact(error.message ?? error),
            recorded_identity: error.recorded_identity ?? null,
            current_identity: error.current_identity ?? null,
          }
        : null;
      const contentIdentityNeutralAfterCheckpoint = sameCore(identityAfterKill, identity);
      const statIdentityChangedByRecovery =
        identityAfterKill.mtime_ns !== identity.mtime_ns ||
        identityAfterKill.ctime_ns !== identity.ctime_ns;
      result.steps[phase] = {
        rejectLocalPath,
        unexpectedOpenState,
        error: errorInfo,
        stateShaBefore,
        stateShaAfter,
        pending: {
          exists: pendingExists,
          shaBefore: pendingShaBefore,
          shaAfter: pendingShaAfter,
          shaUnchanged: pendingShaBefore === pendingShaAfter,
        },
        stateAfter,
        patchesAfter,
        pendingAheadCount: pendingAhead.length,
        durableIdentityAfterRecovery: identity,
        contentIdentityNeutralAfterCheckpoint,
        statIdentityChangedByRecovery,
        sidecarsAfterRecovery: sidecars,
        rejectLocalExists,
        copyInspect,
      };
      check(phase, "open threw", error !== null, true, errorInfo);
      check(
        phase,
        "pending patch with identity-neutral native WAL throws ERR_DURABLE_SNAPSHOT_MODIFIED",
        errorInfo?.code === "ERR_DURABLE_SNAPSHOT_MODIFIED" && errorInfo?.pending_patches === 1,
        { code: "ERR_DURABLE_SNAPSHOT_MODIFIED", pending_patches: 1 },
        { code: errorInfo?.code ?? null, pending_patches: errorInfo?.pending_patches ?? null },
      );
      check(
        phase,
        "error recorded identity equals pre-native state snapshot",
        sameSnapshotIdentity(errorInfo?.recorded_identity, stateBeforeReject?.snapshot),
        snapshotCore(stateBeforeReject?.snapshot),
        snapshotCore(errorInfo?.recorded_identity),
      );
      check(
        phase,
        "error current identity equals post-recovery durable DB",
        sameSnapshotIdentity(errorInfo?.current_identity, identity),
        snapshotCore(identity),
        snapshotCore(errorInfo?.current_identity),
      );
      check(phase, "failed open did not create a new local hot DB", !rejectLocalExists, false, rejectLocalExists);
      check(phase, "recovery removed all durable sidecars", noSidecars(sidecars), "all absent", sidecars);
      check(
        phase,
        "recovery wrote the native WAL commit into the main DB (stat/content identity changed)",
        statIdentityChangedByRecovery || !contentIdentityNeutralAfterCheckpoint,
        { mtime_ns: identityAfterKill.mtime_ns, ctime_ns: identityAfterKill.ctime_ns, core: identityCore(identityAfterKill) },
        { mtime_ns: identity.mtime_ns, ctime_ns: identity.ctime_ns, core: identityCore(identity) },
      );
      check(phase, "pending patch remains untouched after rejection", pendingExists && pendingShaAfter === pendingShaBefore, pendingShaBefore, pendingShaAfter);
      check(phase, "state.json untouched after rejection", stateShaBefore === stateShaAfter, stateShaBefore, stateShaAfter);
      check(phase, "pending patch still counted ahead of state seq", pendingAhead.length === 1, 1, pendingAhead.length);
      check(
        phase,
        "durable DB integrity and all markers preserved after recovery",
        copyInspect.integrity === "ok" &&
          (copyInspect.transcript?.baseline ?? 0) >= 1 &&
          (copyInspect.transcript?.bypass ?? 0) >= 1 &&
          (copyInspect.probes?.[markers.probe] ?? 0) >= 1,
        "integrity ok and all markers present",
        copyInspect,
      );
    }

    // 5. Quarantine pending patch; SnapshotApply refreshes native identity.
    let quarantinedPath;
    let stateAfterReconcile;
    {
      const phase = "5_reconcile_native_identity_without_pending";
      const quarantineDir = path.join(durableDir, "quarantine");
      fs.mkdirSync(quarantineDir, { recursive: true });
      quarantinedPath = path.join(quarantineDir, pending.name);
      fs.renameSync(pending.path, quarantinedPath);
      const stateBefore = readJson(statePath);
      const localPath = localPathFor("phase5-reconcile");
      let db = null;
      let restoreInfo = null;
      let stateOpen = null;
      let integrity = null;
      let probeCount = null;
      const transcript = {};
      let closeError = null;
      let openError = null;
      try {
        db = driver.openOpenClawSnapshotApplyDatabaseSync(localPath, durableDir, snapshotOptions);
        restoreInfo = db.restoreInfo ?? null;
        stateOpen = db.getState();
        const integrityRow = db.prepare("PRAGMA integrity_check").get();
        integrity = String(integrityRow?.integrity_check ?? Object.values(integrityRow ?? {})[0] ?? "");
        probeCount = Number(
          db.prepare("SELECT COUNT(*) AS n FROM nv_handoff_probe WHERE marker = ?").get(markers.probe)?.n ?? -1,
        );
        const transcriptCounts = countTranscriptMarkers(db, {
          baseline: markers.baseline,
          bypass: markers.bypass,
        });
        transcript.totalEvents = transcriptCounts.totalEvents;
        transcript.baseline = transcriptCounts.baseline;
        transcript.bypass = transcriptCounts.bypass;
      } catch (error) {
        openError = redact(error?.message ?? error);
      } finally {
        if (db) {
          try {
            db.close();
          } catch (error) {
            closeError = redact(error?.message ?? error);
          }
        }
      }
      if (openError) throw new Error(`SnapshotApply reconcile open failed: ${openError}`);
      stateAfterReconcile = readJson(statePath);
      const durableIdentityAfter = fileIdentity(durableDb);
      const patchesAfter = listPatches(patchesDir);
      const pendingStillInPatches = patchesAfter.some((patch) => patch.seq === pending.seq);
      result.steps[phase] = {
        localPath,
        quarantine: {
          quarantinedPath,
          exists: fs.existsSync(quarantinedPath),
          sha256: fs.existsSync(quarantinedPath) ? sha256File(quarantinedPath) : null,
        },
        stateBefore,
        open: { restoreInfo, state: stateOpen, integrity, probeCount, transcript },
        close: { closeError, state: stateAfterReconcile, durableIdentity: durableIdentityAfter, patches: patchesAfter },
        pendingStillInPatches,
      };
      check(phase, "reconcile open succeeded without pending patch", openError === null, null, openError);
      check(phase, "reconcile restored from durable DB", restoreInfo?.source === "durable", "durable", restoreInfo?.source ?? null);
      check(phase, "reconcile replayed no pending patches", restoreInfo?.recovered_patches === 0, 0, restoreInfo?.recovered_patches ?? null);
      check(phase, "state seq did not advance", stateOpen?.seq === stateBefore?.seq, stateBefore?.seq ?? null, stateOpen?.seq ?? null);
      check(
        phase,
        "state.json snapshot refreshed to native-changed durable identity",
        sameSnapshotIdentity(stateAfterReconcile?.snapshot, durableIdentityAfter) &&
          sameCore(stateAfterReconcile?.snapshot, identityAfterReject),
        { core: snapshotCore(stateAfterReconcile?.snapshot), matchesRecovered: true },
        { core: identityCore(durableIdentityAfter), matchesRecovered: sameCore(stateAfterReconcile?.snapshot, identityAfterReject) },
      );
      check(
        phase,
        "state.json stat identity refreshed after native WAL recovery",
        stateAfterReconcile?.snapshot?.mtime_ns !== stateBefore?.snapshot?.mtime_ns ||
          stateAfterReconcile?.snapshot?.ctime_ns !== stateBefore?.snapshot?.ctime_ns,
        { mtime_ns: stateBefore?.snapshot?.mtime_ns ?? null, ctime_ns: stateBefore?.snapshot?.ctime_ns ?? null },
        { mtime_ns: stateAfterReconcile?.snapshot?.mtime_ns ?? null, ctime_ns: stateAfterReconcile?.snapshot?.ctime_ns ?? null },
      );
      check(
        phase,
        "restored local DB keeps baseline, bypass and probe row",
        integrity === "ok" && (transcript.baseline ?? 0) >= 1 && (transcript.bypass ?? 0) >= 1 && probeCount === 1,
        "integrity ok and all markers present",
        { integrity, transcript, probeCount },
      );
      check(phase, "state.json still matches durable DB after clean close", sameSnapshotIdentity(stateAfterReconcile?.snapshot, durableIdentityAfter), snapshotCore(stateAfterReconcile?.snapshot), identityCore(durableIdentityAfter));
      check(phase, "pending patch remains quarantined outside patches dir", !pendingStillInPatches && fs.existsSync(quarantinedPath), true, !pendingStillInPatches);
    }

    // 6. Native Gateway restart after reconcile, final chat, integrity check.
    {
      const phase = "6_native_restart_after_reconcile";
      const stateBeforeFinal = readJson(statePath);
      const logPath = path.join(logsDir, "gateway-final.log");
      lastGatewayLogPath = logPath;
      const gw = startGateway({
        openclaw: opts.openclaw,
        stateDir,
        homeDir,
        logPath,
        port: opts.port,
      });
      activeGateway = gw;
      const ready = await waitForReady(gw, opts.readyTimeoutMs);
      const historyBeforeSend = await waitForHistory(
        gw,
        opts.openclaw,
        [markers.baseline, markers.bypass],
        opts.commandTimeoutMs,
      );
      const send = await sendChat(gw, opts.openclaw, "final", markers.final, opts.commandTimeoutMs);
      const historyAfterSend = await waitForHistory(
        gw,
        opts.openclaw,
        [markers.baseline, markers.bypass, markers.final],
        opts.commandTimeoutMs,
      );
      const shutdown = await stopGateway(gw, 60000);
      activeGateway = null;
      const sidecars = sidecarInfo(durableDb);
      const identityAfterFinal = fileIdentity(durableDb);
      const stateAfterFinal = readJson(statePath);
      const copyInspect = copyInspectDb(durableDb, {
        probeTable: true,
        markers: {
          baseline: markers.baseline,
          bypass: markers.bypass,
          final: markers.final,
        },
      });
      const patchesAtEnd = listPatches(patchesDir);
      result.steps[phase] = {
        ready,
        historyBeforeSend,
        chat: { send, history: historyAfterSend },
        shutdown,
        sidecars,
        durableIdentityAfterFinal: identityAfterFinal,
        stateAfterFinal,
        copyInspect,
        patchesAtEnd,
        quarantinedPatchExists: fs.existsSync(quarantinedPath),
      };
      check(phase, "final native Gateway reached [gateway] ready", true, true, true);
      check(
        phase,
        "chat.history after reconcile shows baseline + bypass before final write",
        historyContains(historyBeforeSend.history, markers.baseline) && historyContains(historyBeforeSend.history, markers.bypass),
        [markers.baseline, markers.bypass],
        historyBeforeSend.history.messages,
      );
      check(
        phase,
        "chat.history shows baseline + bypass + final after final write",
        [markers.baseline, markers.bypass, markers.final].every((marker) => historyContains(historyAfterSend.history, marker)),
        [markers.baseline, markers.bypass, markers.final],
        historyAfterSend.history.messages,
      );
      check(phase, "final native Gateway stopped by SIGTERM without forced kill", shutdown.graceful, true, shutdown.graceful);
      check(phase, "final clean shutdown leaves no non-empty WAL sidecar", !sidecars.wal.exists || sidecars.wal.size === 0, "absent or empty", sidecars.wal);
      check(
        phase,
        "final durable DB integrity_check",
        copyInspect.integrity === "ok",
        "ok",
        copyInspect.integrity ?? null,
      );
      check(
        phase,
        "final durable DB keeps baseline, bypass, final and probe row",
        (copyInspect.transcript?.baseline ?? 0) >= 1 &&
          (copyInspect.transcript?.bypass ?? 0) >= 1 &&
          (copyInspect.transcript?.final ?? 0) >= 1 &&
          (copyInspect.probes?.[markers.probe] ?? 0) >= 1,
        "all markers >= 1",
        { transcript: copyInspect.transcript, probes: copyInspect.probes },
      );
      check(phase, "state seq unchanged by native restart", stateAfterFinal?.seq === stateBeforeFinal?.seq, stateBeforeFinal?.seq ?? null, stateAfterFinal?.seq ?? null);
      check(
        phase,
        "state snapshot unchanged by native restart",
        sameCore(stateAfterFinal?.snapshot, stateBeforeFinal?.snapshot),
        snapshotCore(stateBeforeFinal?.snapshot),
        snapshotCore(stateAfterFinal?.snapshot),
      );
      check(phase, "quarantined pending patch still exists at end", fs.existsSync(quarantinedPath), true, fs.existsSync(quarantinedPath));
    }

    result.ok = result.checks.length > 0 && result.checks.every((entry) => entry.ok);
  } catch (error) {
    result.ok = false;
    result.error = {
      message: redact(error?.message ?? error),
      stack: redact(error?.stack ?? "").split(/\r?\n/).slice(0, 8).join("\n"),
    };
    if (activeGateway) {
      try {
        result.failureGatewayKill = await killGateway(activeGateway, 5000);
      } catch {}
    }
    if (lastGatewayLogPath) {
      result.failureLogTail = gatewayLogTail(lastGatewayLogPath);
    }
  }

  result.finishedAt = new Date().toISOString();
  result.summary = {
    checks: result.checks.length,
    passed: result.checks.filter((entry) => entry.ok).length,
    failed: result.checks.filter((entry) => !entry.ok).length,
  };
  writeJsonAtomic(opts.resultPath, result);
  writeStdout(`NV_E2E_RESULT_BEGIN\n${JSON.stringify(result, null, 2)}\nNV_E2E_RESULT_END\n`);
  process.exit(result.ok ? 0 : 1);
}

main().catch((error) => {
  const payload = {
    test: "openclaw-real-image-native-handoff-e2e",
    ok: false,
    fatal: redact(error?.message ?? error),
    stack: redact(error?.stack ?? "").split(/\r?\n/).slice(0, 8).join("\n"),
  };
  writeStdout(`NV_E2E_RESULT_BEGIN\n${JSON.stringify(payload, null, 2)}\nNV_E2E_RESULT_END\n`);
  process.exit(1);
});
