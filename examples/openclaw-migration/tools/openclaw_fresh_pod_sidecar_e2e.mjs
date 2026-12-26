#!/usr/bin/env node
// Real OpenClaw image end-to-end test for a fresh Pod with an empty durable PVC.
//
// Steps:
//   1. Start netvfs-sidecar in multi-agent mode with an empty /hot and an empty
//      durable root. The global state/openclaw.sqlite does not exist yet.
//   2. Start the real OpenClaw Gateway. It creates state/openclaw.sqlite and
//      later agents/main/agent/openclaw-agent.sqlite on the first chat.
//   3. Verify the sidecar discovers both databases dynamically, seeds durable
//      layouts, publishes WAL commits, and keeps the sync gate open.
//   4. Stop the Pod and start a new one with a fresh /hot directory but the
//      same durable root. Verify both databases are restored automatically,
//      Gateway history survives, and new writes publish again.
//
// Run this on a Docker host (Linux) where the OpenClaw and sidecar images are
// available. The token is never written to stdout or the result file.

import crypto from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";

const USAGE = `Usage: openclaw_fresh_pod_sidecar_e2e.mjs [options]

  --work-dir <dir>             Empty directory for hot/durable/result files
  --sidecar-bin <file>         Linux netvfs-sidecar binary on this host
  --image <image>              Real OpenClaw image
  --sidecar-image <image>      Sidecar container base image (default: node:24-bookworm)
  --inspect-image <image>      Helper Node image with node:sqlite (default: node:24-bookworm)
  --result <file>              Result JSON path (default: <work-dir>/result.json)
  --gateway-port <n>           Gateway port inside the container (default: 18835)
  --gate-host-port-1 <n>       Host port for phase 1 /ready (default: 19190)
  --gate-host-port-2 <n>       Host port for phase 2 /ready (default: 19191)
  --ready-timeout-ms <ms>      Gateway/sidecar ready budget (default: 120000)
  --command-timeout-ms <ms>    Chat call retry budget (default: 60000)
  --host-label <text>          Host label recorded in the result
  --image-label <text>         Image label recorded in the result
  --base-image <text>          Base image label/digest recorded in the result
  --container-init             Record that containers used --init
  -h, --help                   Show this help
`;

let token = "";

function redact(text) {
  const value = String(text ?? "");
  return token ? value.split(token).join("<redacted>") : value;
}

function parseArgv(argv) {
  const opts = {
    sidecarImage: "node:24-bookworm",
    inspectImage: "node:24-bookworm",
    gatewayPort: 18835,
    gateHostPort1: 19190,
    gateHostPort2: 19191,
    readyTimeoutMs: 120000,
    commandTimeoutMs: 60000,
    imageLabel: null,
    baseImage: null,
    hostLabel: null,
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
      case "--sidecar-bin": opts.sidecarBin = valueFor(arg, i++); break;
      case "--image": opts.image = valueFor(arg, i++); break;
      case "--sidecar-image": opts.sidecarImage = valueFor(arg, i++); break;
      case "--inspect-image": opts.inspectImage = valueFor(arg, i++); break;
      case "--result": opts.resultPath = valueFor(arg, i++); break;
      case "--gateway-port": opts.gatewayPort = Number(valueFor(arg, i++)); break;
      case "--gate-host-port-1": opts.gateHostPort1 = Number(valueFor(arg, i++)); break;
      case "--gate-host-port-2": opts.gateHostPort2 = Number(valueFor(arg, i++)); break;
      case "--ready-timeout-ms": opts.readyTimeoutMs = Number(valueFor(arg, i++)); break;
      case "--command-timeout-ms": opts.commandTimeoutMs = Number(valueFor(arg, i++)); break;
      case "--host-label": opts.hostLabel = valueFor(arg, i++); break;
      case "--image-label": opts.imageLabel = valueFor(arg, i++); break;
      case "--base-image": opts.baseImage = valueFor(arg, i++); break;
      case "--container-init": opts.containerInit = true; break;
      default: throw new Error(`unknown argument: ${arg}`);
    }
  }
  for (const key of ["workDir", "sidecarBin", "image"]) {
    if (!opts[key]) throw new Error(`--${key} is required`);
  }
  opts.workDir = path.resolve(opts.workDir);
  opts.sidecarBin = path.resolve(opts.sidecarBin);
  opts.resultPath = path.resolve(opts.resultPath || path.join(opts.workDir, "result.json"));
  if (!fs.existsSync(opts.sidecarBin)) throw new Error(`--sidecar-bin not found: ${opts.sidecarBin}`);
  for (const key of ["gatewayPort", "gateHostPort1", "gateHostPort2"]) {
    if (!Number.isInteger(opts[key]) || opts[key] < 1 || opts[key] > 65535) {
      throw new Error(`--${key} must be 1-65535`);
    }
  }
  if (opts.gateHostPort1 === opts.gateHostPort2) {
    throw new Error("--gate-host-port-1 and --gate-host-port-2 must differ");
  }
  for (const key of ["readyTimeoutMs", "commandTimeoutMs"]) {
    if (!Number.isInteger(opts[key]) || opts[key] < 1000) throw new Error(`--${key} must be >= 1000`);
  }
  return opts;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function sha256File(file) {
  return crypto.createHash("sha256").update(fs.readFileSync(file)).digest("hex");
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
  throw new Error(`${method}: invalid JSON: ${redact(trimmed).slice(0, 300)}`);
}

function docker(args, { timeout = 120000, allowFail = false } = {}) {
  const res = spawnSync("docker", args, {
    encoding: "utf8",
    timeout,
    maxBuffer: 32 * 1024 * 1024,
  });
  if (res.error) {
    if (res.error.code === "ETIMEDOUT") {
      throw new Error(`docker ${args[0]} timed out after ${timeout} ms: ${redact(res.error.message)}`);
    }
    throw new Error(`docker ${args[0]} failed to start: ${redact(res.error.message)}`);
  }
  const stdout = String(res.stdout ?? "").trim();
  const stderr = String(res.stderr ?? "").trim();
  if (!allowFail && res.status !== 0) {
    throw new Error(
      `docker ${args.slice(0, 4).join(" ")} exited ${res.status}: ${redact(stderr || stdout).slice(0, 2000)}`,
    );
  }
  return { status: res.status ?? 1, stdout, stderr };
}

function containerLogs(name, tail = null) {
  const args = ["logs"];
  if (tail) args.push("--tail", String(tail));
  args.push(name);
  const res = docker(args, { allowFail: true, timeout: 30000 });
  return redact(`${res.stdout}\n${res.stderr}`).trim();
}

function inspectContainer(name) {
  const res = docker(["inspect", name, "--format", "{{json .State}}"], { allowFail: true, timeout: 30000 });
  if (res.status !== 0) return null;
  try {
    return JSON.parse(res.stdout);
  } catch {
    return null;
  }
}

function parseEvents(logText) {
  const events = [];
  for (const line of String(logText ?? "").split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed.startsWith("{")) continue;
    try {
      const value = JSON.parse(trimmed);
      if (value && typeof value === "object" && typeof value.event === "string") events.push(value);
    } catch {}
  }
  return events;
}

function httpGet(port, requestPath) {
  return new Promise((resolve) => {
    const req = http.get(
      { host: "127.0.0.1", port, path: requestPath, timeout: 5000 },
      (res) => {
        let body = "";
        res.setEncoding("utf8");
        res.on("data", (chunk) => { body += chunk; });
        res.on("end", () => {
          let json = null;
          try { json = JSON.parse(body); } catch {}
          resolve({ status: res.statusCode ?? null, json, body: redact(body).slice(0, 2000) });
        });
      },
    );
    req.on("timeout", () => req.destroy(new Error("timeout")));
    req.on("error", (error) => resolve({ status: null, json: null, error: redact(error?.message ?? error) }));
  });
}

async function waitFor(description, timeoutMs, pollMs, fn) {
  const started = Date.now();
  let last = null;
  while (Date.now() - started < timeoutMs) {
    try {
      const value = await fn();
      last = value;
      if (value && value.ok) {
        return { elapsedMs: Date.now() - started, ...value };
      }
    } catch (error) {
      last = { ok: false, error: redact(error?.message ?? error) };
    }
    await sleep(pollMs);
  }
  throw new Error(
    `timeout after ${timeoutMs} ms waiting for ${description}; last=${JSON.stringify(last).slice(0, 3000)}`,
  );
}

function makeCheck(result) {
  return function check(phase, name, ok, expected, actual) {
    const entry = { phase, name, ok: Boolean(ok), expected, actual };
    result.checks.push(entry);
    if (!ok) {
      throw new Error(
        `check failed [${phase}] ${name}: expected ${JSON.stringify(expected)}, got ${JSON.stringify(actual)}`,
      );
    }
  };
}

const INSPECT_HELPER = `import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { zstdDecompressSync } from "node:zlib";

const req = JSON.parse(process.argv[2] || "{}");
const out = { files: {}, dirs: {} };

function inspectSqlite(file, markers) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "nv-inspect-"));
  const copy = path.join(dir, "copy.sqlite");
  try {
    fs.copyFileSync(file, copy);
    const db = new DatabaseSync(copy);
    try {
      const integrityRow = db.prepare("PRAGMA integrity_check").get();
      const integrity = String(
        integrityRow?.integrity_check ?? Object.values(integrityRow || {})[0] ?? "",
      );
      const tables = db
        .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .all()
        .map((row) => String(row.name));
      const markerHits = { total: 0 };
      for (const name of Object.keys(markers)) markerHits[name] = 0;
      for (const table of tables) {
        let rows;
        try {
          const quoted = table.replace(/"/g, '""');
          rows = db.prepare(\`SELECT * FROM "\${quoted}"\`).all();
        } catch {
          continue;
        }
        for (const row of rows) {
          for (const [column, value] of Object.entries(row)) {
            const texts = [];
            if (typeof value === "string") texts.push(value);
            else if (value instanceof Uint8Array) {
              texts.push(Buffer.from(value).toString("utf8"));
              if (table === "transcript_events" && column === "event_zstd") {
                try { texts.push(zstdDecompressSync(Buffer.from(value)).toString("utf8")); } catch {}
              }
            }
            for (const text of texts) {
              for (const [name, marker] of Object.entries(markers)) {
                if (marker && text.includes(marker)) {
                  markerHits[name] += 1;
                  markerHits.total += 1;
                }
              }
            }
          }
        }
      }
      return { integrity, tables, markerHits };
    } finally {
      db.close();
    }
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
}

for (const spec of req.files || []) {
  const entry = { exists: false };
  try {
    const st = fs.statSync(spec.path);
    entry.exists = st.isFile();
    entry.size = st.size;
    if (entry.exists) {
      if (spec.sha256) {
        entry.sha256 = crypto.createHash("sha256").update(fs.readFileSync(spec.path)).digest("hex");
      }
      if (spec.readText) entry.text = fs.readFileSync(spec.path, "utf8");
      if (spec.sqlite) entry.sqlite = inspectSqlite(spec.path, req.markers || {});
    }
  } catch (error) {
    entry.error = String(error && error.message ? error.message : error);
  }
  out.files[spec.label] = entry;
}

for (const spec of req.dirs || []) {
  const entry = { exists: false };
  try {
    const st = fs.statSync(spec.path);
    entry.exists = st.isDirectory();
    if (entry.exists) {
      entry.entries = fs.readdirSync(spec.path).sort();
    }
  } catch (error) {
    entry.error = String(error && error.message ? error.message : error);
  }
  out.dirs[spec.label] = entry;
}

process.stdout.write(JSON.stringify(out));
`;

function writeOpenClawConfig(hotDir, port, authToken) {
  const stateDir = path.join(hotDir, "state");
  const workspace = "/hot/home/workspace";
  fs.mkdirSync(path.join(hotDir, "home", "workspace"), { recursive: true });
  fs.mkdirSync(stateDir, { recursive: true });
  const config = {
    gateway: { mode: "local", port, auth: { mode: "token", token: authToken } },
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
  fs.writeFileSync(path.join(stateDir, "openclaw.json"), JSON.stringify(config, null, 2) + "\n", {
    mode: 0o600,
  });
}

async function main() {
  const opts = parseArgv(process.argv.slice(2));
  token = crypto.randomBytes(24).toString("hex");
  const runId = `${Date.now().toString(36)}-${crypto.randomBytes(2).toString("hex")}`;
  const markers = {
    baseline: `nv-fresh-pod-baseline-${runId}`,
    second: `nv-fresh-pod-second-${runId}`,
  };
  const result = {
    test: "openclaw-fresh-pod-sidecar-e2e",
    generatedAt: new Date().toISOString(),
    runId,
    ok: false,
    environment: {
      platform: process.platform,
      arch: process.arch,
      release: os.release(),
      hostname: os.hostname(),
      hostLabel: opts.hostLabel,
      node: process.version,
      docker: null,
      image: opts.image,
      imageLabel: opts.imageLabel || opts.image,
      baseImage: opts.baseImage || opts.image,
      imageId: null,
      sidecarBin: opts.sidecarBin,
      sidecarSha256: sha256File(opts.sidecarBin),
      sidecarImage: opts.sidecarImage,
      gatewayPort: opts.gatewayPort,
      gateHostPorts: [opts.gateHostPort1, opts.gateHostPort2],
      workDir: opts.workDir,
      containerInit: opts.containerInit,
    },
    markers,
    checks: [],
    phases: {},
  };
  const check = makeCheck(result);
  const containers = new Map();
  const logs = {};

  const dockerVersion = docker(["version", "--format", "{{.Server.Version}}"], { allowFail: true });
  if (dockerVersion.status === 0) result.environment.docker = dockerVersion.stdout || null;
  const imageInspect = docker(["image", "inspect", opts.image, "--format", "{{.Id}}"], {
    allowFail: true,
  });
  if (imageInspect.status === 0) result.environment.imageId = imageInspect.stdout || null;

  fs.mkdirSync(opts.workDir, { recursive: true });
  if (fs.readdirSync(opts.workDir).length > 0) {
    throw new Error(`--work-dir must be empty: ${opts.workDir}`);
  }
  fs.writeFileSync(path.join(opts.workDir, ".nv-inspect.mjs"), INSPECT_HELPER);

  const root = opts.workDir;
  const durableRoot = path.join(root, "durable");
  const hot1 = path.join(root, "hot1");
  const hot2 = path.join(root, "hot2");
  const ctl1 = path.join(root, "ctl1");
  const ctl2 = path.join(root, "ctl2");
  for (const dir of [durableRoot, hot1, hot2, ctl1, ctl2]) fs.mkdirSync(dir, { recursive: true });
  writeOpenClawConfig(hot1, opts.gatewayPort, token);
  writeOpenClawConfig(hot2, opts.gatewayPort, token);

  const inspectCase = (files, dirs) => {
    const payload = {
      markers,
      files: files.map((spec) => ({
        ...spec,
        path: `/case/${spec.path.split("/").join("/")}`,
      })),
      dirs: dirs.map((spec) => ({
        ...spec,
        path: `/case/${spec.path.split("/").join("/")}`,
      })),
    };
    const res = docker(
      [
        "run", "--rm", "--entrypoint", "node",
        "-v", `${root}:/case:ro`,
        opts.inspectImage,
        "/case/.nv-inspect.mjs",
        JSON.stringify(payload),
      ],
      { timeout: 120000 },
    );
    return JSON.parse(res.stdout);
  };

  const durableStateRel = "durable/.state/openclaw.sqlite";
  const durableMainRel = "durable/main";
  const durableSpecs = (hotRel, includeLocal) => {
    const files = [
      { label: "durable_state_json", path: `${durableStateRel}/state.json`, readText: true },
      { label: "durable_state_snapshot", path: `${durableStateRel}/snapshot.db`, sqlite: true, sha256: true },
      { label: "durable_main_json", path: `${durableMainRel}/state.json`, readText: true },
      { label: "durable_main_snapshot", path: `${durableMainRel}/snapshot.db`, sqlite: true, sha256: true },
    ];
    const dirs = [
      { label: "durable_root", path: "durable" },
      { label: "durable_state_dir", path: durableStateRel },
      { label: "durable_main_dir", path: durableMainRel },
      { label: `hot_state_db_dir`, path: `${hotRel}/state/state` },
      { label: `hot_agents_dir`, path: `${hotRel}/state/agents` },
    ];
    if (includeLocal) {
      files.push(
        { label: "hot_state_db", path: `${hotRel}/state/state/openclaw.sqlite`, sqlite: true, sha256: true },
        { label: "hot_agent_db", path: `${hotRel}/state/agents/main/agent/openclaw-agent.sqlite`, sqlite: true, sha256: true },
      );
    }
    return { files, dirs };
  };

  const startSidecar = (name, hotDir, ctlDir, gateHostPort) => {
    containers.set(name, true);
    docker([
      "run", "-d", "--name", name,
      "--entrypoint", "/usr/local/bin/netvfs-sidecar",
      "-v", `${opts.sidecarBin}:/usr/local/bin/netvfs-sidecar:ro`,
      "-v", `${hotDir}:/hot`,
      "-v", `${durableRoot}:/pvc/agent-durable`,
      "-v", `${ctlDir}:/run/nv`,
      "-p", `127.0.0.1:${gateHostPort}:19090`,
      opts.sidecarImage,
      "run",
      "--agents-root=/hot/state/agents",
      "--durable-root=/pvc/agent-durable",
      "--control=unix:/run/nv/sidecar.sock",
      "--gate-listen=0.0.0.0:19090",
      "--sync-stall-timeout-ms=30000",
      "--ttl-ms=10000",
      "--tick-interval-ms=20",
      "--discover-interval-ms=100",
      "--flush-interval-ms=100",
    ]);
  };

  const ctl = (name, command) => {
    const res = docker(
      [
        "exec", name,
        "/usr/local/bin/netvfs-sidecar",
        "ctl", "--control", "unix:/run/nv/sidecar.sock", "--timeout-ms", "10000",
        command,
      ],
      { timeout: 30000 },
    );
    return parseJsonLoose(res.stdout, `ctl ${command}`);
  };

  const ctlStatusAllowFail = (name) => {
    const res = docker(
      [
        "exec", name,
        "/usr/local/bin/netvfs-sidecar",
        "ctl", "--control", "unix:/run/nv/sidecar.sock", "--timeout-ms", "10000",
        "status",
      ],
      { timeout: 30000, allowFail: true },
    );
    if (res.status !== 0) return null;
    try {
      return parseJsonLoose(res.stdout, "ctl status");
    } catch {
      return null;
    }
  };

  const waitSidecarReady = (name, gatePort) =>
    waitFor(`sidecar ${name} ready`, opts.readyTimeoutMs, 200, async () => {
      const state = inspectContainer(name);
      if (!state?.Running) {
        return { ok: false, dead: true, logs: containerLogs(name, 80).slice(-4000) };
      }
      const events = parseEvents(containerLogs(name, 200));
      const ready = events.find((event) => event.event === "ready");
      if (!ready) return { ok: false, events: events.map((event) => event.event) };
      const live = await httpGet(gatePort, "/live");
      const readyHttp = await httpGet(gatePort, "/ready");
      return {
        ok: live.status === 200 && readyHttp.status !== null,
        ready,
        live,
        readyHttp,
      };
    });

  const waitGateReady = (phaseName, name, gatePort, requiredIds, minSeq = {}) =>
    waitFor(`${phaseName} gate ready`, opts.readyTimeoutMs, 250, async () => {
      const state = inspectContainer(name);
      if (!state?.Running) {
        return { ok: false, dead: true, logs: containerLogs(name, 80).slice(-4000) };
      }
      const status = ctlStatusAllowFail(name);
      if (!status || status.ok !== true) return { ok: false, status };
      const readyHttp = await httpGet(gatePort, "/ready");
      const liveHttp = await httpGet(gatePort, "/live");
      const dbs = Array.isArray(status.databases) ? status.databases : [];
      const missing = [];
      for (const id of requiredIds) {
        const db = dbs.find((item) => item.id === id);
        if (!db) {
          missing.push(id);
          continue;
        }
        const seq = Number(db.state?.seq ?? 0);
        if (seq < (minSeq[id] ?? 0)) missing.push(`${id}:seq>=${minSeq[id] ?? 0}(got ${seq})`);
        if (db.gate?.open !== true || Number(db.pending_bytes ?? 0) !== 0) {
          missing.push(`${id}:pending=${db.pending_bytes}`);
        }
      }
      const gate = status.gate || {};
      const ok =
        missing.length === 0 &&
        status.gate_open === true &&
        gate.open === true &&
        Number(gate.pending_bytes ?? 0) === 0 &&
        Number(gate.wal_unread_bytes ?? 0) === 0 &&
        Number(gate.staged_bytes ?? 0) === 0 &&
        readyHttp.status === 200 &&
        readyHttp.json?.ready === true &&
        liveHttp.status === 200;
      return { ok, status, readyHttp, liveHttp, missing };
    });

  const dbStatus = (status, id) => {
    const dbs = Array.isArray(status?.databases) ? status.databases : [];
    return dbs.find((item) => item.id === id) || null;
  };

  const startGateway = (name, hotDir) => {
    containers.set(name, true);
    docker([
      "run", "-d", "--name", name, "--init",
      "--entrypoint", "openclaw",
      "-v", `${hotDir}:/hot`,
      "-e", "HOME=/hot/home",
      "-e", "OPENCLAW_STATE_DIR=/hot/state",
      opts.image,
      "gateway", "run", "--allow-unconfigured", "--port", String(opts.gatewayPort),
    ]);
  };

  const waitGatewayReady = (name) =>
    waitFor(`gateway ${name} ready`, opts.readyTimeoutMs, 250, async () => {
      const state = inspectContainer(name);
      if (!state?.Running) {
        return { ok: false, dead: true, exitCode: state?.ExitCode ?? null, logs: containerLogs(name, 100).slice(-6000) };
      }
      const log = containerLogs(name, 300);
      const match = /.*\[gateway\]\s*ready.*/i.exec(log);
      return { ok: Boolean(match), readyLine: match ? redact(match[0].trim()).slice(0, 240) : null };
    });

  const gatewayCall = (name, method, params, timeoutMs) => {
    const args = [
      "exec", "-e", "HOME=/hot/home", "-e", "OPENCLAW_STATE_DIR=/hot/state",
      name, "openclaw", "gateway", "call", method,
      "--url", `ws://127.0.0.1:${opts.gatewayPort}`,
      "--token", token,
      "--json",
    ];
    if (params !== undefined) args.push("--params", JSON.stringify(params));
    const res = docker(args, { timeout: timeoutMs, allowFail: true });
    if (res.status !== 0) {
      throw new Error(`${method}: openclaw exited ${res.status}: ${redact(res.stderr || res.stdout).slice(0, 500)}`);
    }
    return parseJsonLoose(res.stdout, method);
  };

  const sendChat = async (name, label, message) => {
    const params = {
      sessionKey: "agent:main:main",
      message,
      idempotencyKey: `nv-fresh-${runId}-${label}-${crypto.randomBytes(3).toString("hex")}`,
    };
    const started = Date.now();
    let attempts = 0;
    let lastError = null;
    while (Date.now() - started < opts.commandTimeoutMs) {
      attempts++;
      try {
        const response = gatewayCall(name, "chat.send", params, Math.min(opts.commandTimeoutMs, 30000));
        if (response && response.ok === false) {
          lastError = redact(JSON.stringify(response)).slice(0, 300);
        } else {
          return {
            attempts,
            elapsedMs: Date.now() - started,
            response: {
              ok: response?.ok ?? null,
              status: response?.status ?? null,
              messageSeq: response?.messageSeq ?? null,
            },
          };
        }
      } catch (error) {
        lastError = redact(error?.message ?? error);
      }
      await sleep(1000);
    }
    throw new Error(`chat.send(${label}) failed after ${attempts} attempts: ${lastError}`);
  };

  const summarizeHistory = (history) => {
    const messages = Array.isArray(history?.messages) ? history.messages : [];
    return {
      sessionKey: history?.sessionKey ?? null,
      totalMessages: history?.totalMessages ?? null,
      messages: messages.map((message) => ({
        role: message?.role ?? null,
        content: typeof message?.content === "string"
          ? message.content.slice(0, 300)
          : JSON.stringify(message?.content ?? null).slice(0, 300),
        timestamp: message?.timestamp ?? null,
      })),
    };
  };

  const historyContains = (summary, marker) =>
    (summary?.messages ?? []).some((message) => String(message.content ?? "").includes(marker));

  const waitHistory = async (name, labels, markersToFind) => {
    const started = Date.now();
    let attempts = 0;
    let last = null;
    while (Date.now() - started < opts.commandTimeoutMs) {
      attempts++;
      try {
        const history = gatewayCall(name, "chat.history", { sessionKey: "agent:main:main", limit: 50 }, 30000);
        if (history && history.ok !== false) {
          const summary = summarizeHistory(history);
          if (markersToFind.every((marker) => historyContains(summary, marker))) {
            return { attempts, elapsedMs: Date.now() - started, history: summary };
          }
          last = `history messages=${summary.messages.length}`;
        } else {
          last = redact(JSON.stringify(history)).slice(0, 300);
        }
      } catch (error) {
        last = redact(error?.message ?? error);
      }
      await sleep(500);
    }
    throw new Error(`${labels} history missing marker(s) after ${attempts} attempts: ${last}`);
  };

  const stopGateway = (name) => {
    const started = Date.now();
    const res = docker(["stop", "-t", "60", name], { timeout: 75000, allowFail: true });
    const state = inspectContainer(name);
    return {
      requestedSignal: "SIGTERM",
      stopExit: res.status,
      elapsedMs: Date.now() - started,
      graceful: state ? state.ExitCode === 0 && !state.OOMKilled : false,
      exitCode: state?.ExitCode ?? null,
      oomKilled: state?.OOMKilled ?? null,
    };
  };

  const stopSidecar = (name) => {
    let ctlStop = null;
    try {
      ctlStop = ctl(name, "stop");
    } catch (error) {
      ctlStop = { ok: false, error: redact(error?.message ?? error) };
    }
    const started = Date.now();
    let state = null;
    while (Date.now() - started < 15000) {
      state = inspectContainer(name);
      if (!state?.Running) break;
      spawnSync("sleep", ["0.2"]);
    }
    return { ctlStop, elapsedMs: Date.now() - started, exitCode: state?.ExitCode ?? null, running: state?.Running ?? false };
  };

  const assertNoFailureEvents = (phase, name) => {
    const events = parseEvents(containerLogs(name));
    const failed = events.filter(
      (event) => event.event === "publish_failed" || event.event === "discover_failed" || event.event === "renew_failed",
    );
    check(phase, `${name} emitted no publish/discover/renew failures`, failed.length === 0, 0, failed);
    return events;
  };

  let activeGateName = null;
  let activeGatePort = null;

  try {
    if (opts.workDir === root && fs.existsSync(path.join(root, ".nv-inspect.mjs")) === false) {
      throw new Error("failed to create inspection helper");
    }

    // Phase 1: fresh Pod, empty durable, sidecar first, Gateway second.
    const sc1 = `nv-fp-${runId}-sc1`;
    const gw1 = `nv-fp-${runId}-gw1`;
    const sc2 = `nv-fp-${runId}-sc2`;
    const gw2 = `nv-fp-${runId}-gw2`;
    activeGateName = sc1;
    activeGatePort = opts.gateHostPort1;
    startSidecar(sc1, hot1, ctl1, opts.gateHostPort1);
    const sc1Ready = await waitSidecarReady(sc1, opts.gateHostPort1);
    const sc1Initial = await waitGateReady("phase1_bootstrap", sc1, opts.gateHostPort1, []);
    const initialDurable = inspectCase(
      [{ label: "durable_root_dir", path: "durable" }],
      [{ label: "durable_root", path: "durable" }, { label: "hot_state_dir", path: "hot1/state" }],
    );
    result.phases["1_fresh_pod_sidecar_before_gateway"] = {
      sidecarReady: sc1Ready,
      status: sc1Initial.status,
      readyHttp: sc1Initial.readyHttp,
      liveHttp: sc1Initial.liveHttp,
      durable: initialDurable,
    };
    check("phase1", "sidecar starts with an empty durable root", sc1Ready.ok, true, sc1Ready.ok);
    check("phase1", "sidecar reports zero managed databases before Gateway writes", sc1Initial.status.db_count === 0, 0, sc1Initial.status.db_count);
    check("phase1", "empty durable root has no seeded objects", (initialDurable.dirs.durable_root?.entries ?? []).length === 0, [], initialDurable.dirs.durable_root?.entries ?? null);
    check("phase1", "/ready returns 200 with zero databases", sc1Initial.readyHttp.status === 200, 200, sc1Initial.readyHttp.status);
    check("phase1", "/live returns 200", sc1Initial.liveHttp.status === 200, 200, sc1Initial.liveHttp.status);
    const sc1ReadyEvent = sc1Ready.ready;
    check(
      "phase1",
      "sidecar auto-detects the OpenClaw global state DB path",
      String(sc1ReadyEvent.state_db || "").endsWith("/state/state/openclaw.sqlite"),
      "/hot/state/state/openclaw.sqlite",
      sc1ReadyEvent.state_db,
    );

    startGateway(gw1, hot1);
    const gw1Ready = await waitGatewayReady(gw1);
    result.phases["1_fresh_pod_gateway_started"] = { ready: gw1Ready };
    check("phase1", "real OpenClaw Gateway reaches [gateway] ready", gw1Ready.ok, true, gw1Ready.ok);

    const stateDbDiscovered = await waitGateReady(
      "phase1_state_db_discovered",
      sc1,
      opts.gateHostPort1,
      ["state/openclaw.sqlite"],
    );
    const stateDbStatus = dbStatus(stateDbDiscovered.status, "state/openclaw.sqlite");
    const beforeChat = inspectCase(
      [
        { label: "durable_state_json", path: `${durableStateRel}/state.json`, readText: true },
        { label: "durable_state_snapshot", path: `${durableStateRel}/snapshot.db`, sqlite: true, sha256: true },
      ],
      [
        { label: "durable_root", path: "durable" },
        { label: "durable_state_dir", path: durableStateRel },
        { label: "hot_agents_dir", path: "hot1/state/agents" },
      ],
    );
    result.phases["1_state_db_discovered_before_chat"] = {
      status: stateDbStatus,
      durable: beforeChat,
    };
    check(
      "phase1",
      "global state/openclaw.sqlite is discovered and seeded dynamically",
      stateDbStatus?.durable_dir?.endsWith("/.state/openclaw.sqlite") === true,
      "<durable>/.state/openclaw.sqlite",
      stateDbStatus?.durable_dir ?? null,
    );
    check(
      "phase1",
      "durable state snapshot is created and passes integrity_check",
      beforeChat.files.durable_state_snapshot?.exists === true &&
        beforeChat.files.durable_state_snapshot.sqlite?.integrity === "ok",
      "ok",
      beforeChat.files.durable_state_snapshot?.sqlite?.integrity ?? null,
    );
    check(
      "phase1",
      "seeded durable state snapshot matches state.json size",
      beforeChat.files.durable_state_json?.exists === true &&
        beforeChat.files.durable_state_snapshot?.size ===
          JSON.parse(beforeChat.files.durable_state_json.text).db_size,
      "snapshot size == state.db_size",
      {
        snapshot: beforeChat.files.durable_state_snapshot?.size ?? null,
        state: beforeChat.files.durable_state_json?.exists
          ? JSON.parse(beforeChat.files.durable_state_json.text).db_size
          : null,
      },
    );

    const chat1 = await sendChat(gw1, "baseline", markers.baseline);
    const history1 = await waitHistory(gw1, "baseline", [markers.baseline]);
    result.phases["1_chat_baseline"] = { send: chat1, history: history1 };
    check("phase1", "Gateway chat.send succeeds", chat1.response.ok !== false, "ok", chat1.response);
    check("phase1", "chat history contains the baseline marker", true, true, true);

    const bothSynced = await waitGateReady(
      "phase1_both_dbs_synced",
      sc1,
      opts.gateHostPort1,
      ["state/openclaw.sqlite", "main"],
    );
    const mainStatus = dbStatus(bothSynced.status, "main");
    check(
      "phase1",
      "new agent database agents/main/agent/openclaw-agent.sqlite is discovered",
      mainStatus?.durable_dir?.endsWith("/main") === true,
      "<durable>/main",
      mainStatus?.durable_dir ?? null,
    );
    check("phase1", "both managed databases keep the sync gate open", bothSynced.status.gate_open === true, true, bothSynced.status.gate_open);

    const gw1Stop = stopGateway(gw1);
    containers.delete(gw1);
    logs.gateway1 = containerLogs(gw1).slice(-12000);
    docker(["rm", "-f", gw1], { allowFail: true, timeout: 30000 });
    result.phases["1_gateway_stopped"] = gw1Stop;
    check("phase1", "Gateway stops cleanly on SIGTERM", gw1Stop.graceful === true, "exitCode 0, not OOM", gw1Stop);

    const afterGw1 = await waitGateReady(
      "phase1_final_gate",
      sc1,
      opts.gateHostPort1,
      ["state/openclaw.sqlite", "main"],
    );
    const sc1Status = ctl(sc1, "status");
    const sc1Stop = stopSidecar(sc1);
    containers.delete(sc1);
    logs.sidecar1 = containerLogs(sc1).slice(-20000);
    const sc1Events = assertNoFailureEvents("phase1", sc1);
    docker(["rm", "-f", sc1], { allowFail: true, timeout: 30000 });
    check("phase1", "sidecar ctl stop flushes and releases every lease", sc1Stop.ctlStop?.ok === true && sc1Stop.ctlStop?.released === true, "ok=true, released=true", sc1Stop.ctlStop);
    check("phase1", "sidecar exits after ctl stop", sc1Stop.running === false, false, sc1Stop);

    const afterPhase1 = inspectCase(
      durableSpecs("hot1", false).files,
      durableSpecs("hot1", false).dirs,
    );
    const durableState1 = JSON.parse(afterPhase1.files.durable_state_json.text);
    const durableMain1 = JSON.parse(afterPhase1.files.durable_main_json.text);
    result.phases["1_final_durable"] = {
      gateStatus: afterGw1.status,
      ctlStatus: sc1Status,
      sidecarStop: sc1Stop,
      events: sc1Events.map((event) => ({
        event: event.event,
        db: event.db ?? null,
        dynamic: event.dynamic ?? null,
        seq: event.seq ?? null,
      })),
      durable: afterPhase1,
    };
    check("phase1", "durable state.json seq matches sidecar final status", durableState1.seq === Number(dbStatus(sc1Status, "state/openclaw.sqlite")?.state?.seq), dbStatus(sc1Status, "state/openclaw.sqlite")?.state?.seq, durableState1.seq);
    check("phase1", "durable main state.json seq matches sidecar final status", durableMain1.seq === Number(dbStatus(sc1Status, "main")?.state?.seq), dbStatus(sc1Status, "main")?.state?.seq, durableMain1.seq);
    check("phase1", "durable state snapshot integrity_check", afterPhase1.files.durable_state_snapshot.sqlite?.integrity === "ok", "ok", afterPhase1.files.durable_state_snapshot.sqlite?.integrity ?? null);
    check("phase1", "durable main snapshot integrity_check", afterPhase1.files.durable_main_snapshot.sqlite?.integrity === "ok", "ok", afterPhase1.files.durable_main_snapshot.sqlite?.integrity ?? null);
    check("phase1", "durable state snapshot size matches state.json", afterPhase1.files.durable_state_snapshot.size === durableState1.db_size, durableState1.db_size, afterPhase1.files.durable_state_snapshot.size);
    check("phase1", "durable main snapshot size matches state.json", afterPhase1.files.durable_main_snapshot.size === durableMain1.db_size, durableMain1.db_size, afterPhase1.files.durable_main_snapshot.size);
    check(
      "phase1",
      "durable main snapshot contains the baseline chat marker",
      (afterPhase1.files.durable_main_snapshot.sqlite?.markerHits?.baseline ?? 0) >= 1,
      ">=1",
      afterPhase1.files.durable_main_snapshot.sqlite?.markerHits ?? null,
    );
    check("phase1", "main durable db advanced past seq 0", durableMain1.seq >= 1, ">=1", durableMain1.seq);
    check("phase1", "durable state db advanced past seq 0 or holds seeded state", durableState1.seq >= 0, ">=0", durableState1.seq);
    check(
      "phase1",
      "sidecar seeded the global state DB dynamically",
      sc1Events.some((event) => event.event === "seeded_new_agent_db" && event.db === "state/openclaw.sqlite"),
      true,
      sc1Events.filter((event) => event.event === "seeded_new_agent_db").map((event) => event.db),
    );
    check(
      "phase1",
      "durable main dir holds patches",
      (afterPhase1.dirs.durable_main_dir?.entries ?? []).includes("patches"),
      "patches",
      afterPhase1.dirs.durable_main_dir?.entries ?? null,
    );
    check(
      "phase1",
      "no durable owner.json remains after sidecar stop",
      !(afterPhase1.dirs.durable_state_dir?.entries ?? []).includes("owner.json") &&
        !(afterPhase1.dirs.durable_main_dir?.entries ?? []).includes("owner.json"),
      "no owner.json",
      {
        state: afterPhase1.dirs.durable_state_dir?.entries ?? null,
        main: afterPhase1.dirs.durable_main_dir?.entries ?? null,
      },
    );

    // Phase 2: new Pod with an empty /hot and the same durable PVC.
    activeGateName = sc2;
    activeGatePort = opts.gateHostPort2;
    startSidecar(sc2, hot2, ctl2, opts.gateHostPort2);
    const sc2Ready = await waitSidecarReady(sc2, opts.gateHostPort2);
    const sc2Restored = await waitGateReady(
      "phase2_restored_sidecar",
      sc2,
      opts.gateHostPort2,
      ["state/openclaw.sqlite", "main"],
    );
    const restoredFiles = inspectCase(
      [
        { label: "durable_state_json", path: `${durableStateRel}/state.json`, readText: true },
        { label: "durable_state_snapshot", path: `${durableStateRel}/snapshot.db`, sqlite: true, sha256: true },
        { label: "durable_main_json", path: `${durableMainRel}/state.json`, readText: true },
        { label: "durable_main_snapshot", path: `${durableMainRel}/snapshot.db`, sqlite: true, sha256: true },
        { label: "hot_state_db", path: "hot2/state/state/openclaw.sqlite", sqlite: true, sha256: true },
        { label: "hot_agent_db", path: "hot2/state/agents/main/agent/openclaw-agent.sqlite", sqlite: true, sha256: true },
      ],
      [
        { label: "hot_state_db_dir", path: "hot2/state/state" },
        { label: "hot_agents_dir", path: "hot2/state/agents" },
      ],
    );
    result.phases["2_fresh_pod_restore"] = {
      sidecarReady: sc2Ready,
      status: sc2Restored.status,
      readyHttp: sc2Restored.readyHttp,
      restored: restoredFiles,
    };
    const sc2Events = parseEvents(containerLogs(sc2));
    const restoredEvents = sc2Events.filter((event) => event.event === "restored_missing_local");
    const phase1DbIds = (sc1Status.databases || []).map((db) => db.id).sort();
    const phase2DbIds = (sc2Restored.status.databases || []).map((db) => db.id).sort();
    check(
      "phase2",
      "restarted sidecar restores every database from the durable root",
      sc2Restored.status.db_count >= 2 &&
        sc2Restored.status.db_count === sc1Status.db_count &&
        phase2DbIds.includes("state/openclaw.sqlite") &&
        phase2DbIds.includes("main"),
      phase1DbIds,
      phase2DbIds,
    );
    check(
      "phase2",
      "sidecar restores state/openclaw.sqlite into the fresh hot dir",
      restoredFiles.files.hot_state_db?.exists === true &&
        restoredFiles.files.hot_state_db.sha256 === restoredFiles.files.durable_state_snapshot?.sha256,
      "local == durable snapshot",
      {
        exists: restoredFiles.files.hot_state_db?.exists ?? null,
        localSha: restoredFiles.files.hot_state_db?.sha256 ?? null,
      },
    );
    check(
      "phase2",
      "sidecar restores agents/main/agent/openclaw-agent.sqlite into the fresh hot dir",
      restoredFiles.files.hot_agent_db?.exists === true &&
        restoredFiles.files.hot_agent_db.sha256 === restoredFiles.files.durable_main_snapshot?.sha256 &&
        restoredFiles.files.hot_agent_db.sqlite?.integrity === "ok",
      "local == durable snapshot, integrity ok",
      {
        exists: restoredFiles.files.hot_agent_db?.exists ?? null,
        localSha: restoredFiles.files.hot_agent_db?.sha256 ?? null,
        durableSha: restoredFiles.files.durable_main_snapshot?.sha256 ?? null,
        integrity: restoredFiles.files.hot_agent_db?.sqlite?.integrity ?? null,
      },
    );
    check(
      "phase2",
      "restored hot state DB passes integrity_check",
      restoredFiles.files.hot_state_db?.sqlite?.integrity === "ok",
      "ok",
      restoredFiles.files.hot_state_db?.sqlite?.integrity ?? null,
    );
    check(
      "phase2",
      "restored main snapshot still contains the baseline marker",
      (restoredFiles.files.hot_agent_db?.sqlite?.markerHits?.baseline ?? 0) >= 1,
      ">=1",
      restoredFiles.files.hot_agent_db?.sqlite?.markerHits ?? null,
    );
    check(
      "phase2",
      "restore events cover both global state and main agent DBs",
      restoredEvents.some((event) => event.db === "state/openclaw.sqlite") &&
        restoredEvents.some((event) => event.db === "main"),
      ["state/openclaw.sqlite", "main"],
      restoredEvents.map((event) => event.db),
    );
    check("phase2", "/ready returns 200 after restore", sc2Restored.readyHttp.status === 200, 200, sc2Restored.readyHttp.status);

    startGateway(gw2, hot2);
    const gw2Ready = await waitGatewayReady(gw2);
    const historyAfterRestore = await waitHistory(gw2, "baseline-after-restore", [markers.baseline]);
    const chat2 = await sendChat(gw2, "second", markers.second);
    const history2 = await waitHistory(gw2, "both-after-restore", [markers.baseline, markers.second]);
    result.phases["2_restored_gateway"] = {
      ready: gw2Ready,
      historyAfterRestore,
      chat2,
      history2,
    };
    check("phase2", "Gateway restarts from restored hot DBs and reaches ready", gw2Ready.ok, true, gw2Ready.ok);
    check("phase2", "baseline chat marker survives the fresh-Pod restore", true, true, true);
    check("phase2", "second chat after restore succeeds", chat2.response.ok !== false, "ok", chat2.response);

    const seqBefore = {
      main: Number(dbStatus(sc2Restored.status, "main")?.state?.seq ?? 0),
    };
    const resynced = await waitGateReady(
      "phase2_resynced",
      sc2,
      opts.gateHostPort2,
      ["state/openclaw.sqlite", "main"],
      { main: seqBefore.main + 1 },
    );
    const gw2Stop = stopGateway(gw2);
    containers.delete(gw2);
    logs.gateway2 = containerLogs(gw2).slice(-12000);
    docker(["rm", "-f", gw2], { allowFail: true, timeout: 30000 });
    check("phase2", "restored Gateway stops cleanly on SIGTERM", gw2Stop.graceful === true, "exitCode 0, not OOM", gw2Stop);

    const sc2FinalGate = await waitGateReady(
      "phase2_final_gate",
      sc2,
      opts.gateHostPort2,
      ["state/openclaw.sqlite", "main"],
      { main: seqBefore.main + 1 },
    );
    const sc2Status = ctl(sc2, "status");
    const sc2Stop = stopSidecar(sc2);
    containers.delete(sc2);
    logs.sidecar2 = containerLogs(sc2).slice(-20000);
    const sc2EventsFinal = assertNoFailureEvents("phase2", sc2);
    docker(["rm", "-f", sc2], { allowFail: true, timeout: 30000 });
    check("phase2", "restarted sidecar ctl stop releases every lease", sc2Stop.ctlStop?.ok === true && sc2Stop.ctlStop?.released === true, "ok=true, released=true", sc2Stop.ctlStop);

    const afterPhase2 = inspectCase(
      durableSpecs("hot2", false).files,
      durableSpecs("hot2", false).dirs,
    );
    const durableState2 = JSON.parse(afterPhase2.files.durable_state_json.text);
    const durableMain2 = JSON.parse(afterPhase2.files.durable_main_json.text);
    result.phases["2_final_durable"] = {
      gateStatus: sc2FinalGate.status,
      ctlStatus: sc2Status,
      sidecarStop: sc2Stop,
      gatewayStop: gw2Stop,
      events: sc2EventsFinal.map((event) => ({
        event: event.event,
        db: event.db ?? null,
        dynamic: event.dynamic ?? null,
        seq: event.seq ?? null,
      })),
      durable: afterPhase2,
    };
    check("phase2", "main durable seq advanced after the second chat", durableMain2.seq > seqBefore.main, `>${seqBefore.main}`, durableMain2.seq);
    check("phase2", "final durable state snapshot integrity_check", afterPhase2.files.durable_state_snapshot.sqlite?.integrity === "ok", "ok", afterPhase2.files.durable_state_snapshot.sqlite?.integrity ?? null);
    check("phase2", "final durable main snapshot integrity_check", afterPhase2.files.durable_main_snapshot.sqlite?.integrity === "ok", "ok", afterPhase2.files.durable_main_snapshot.sqlite?.integrity ?? null);
    check(
      "phase2",
      "final durable main snapshot contains both chat markers",
      (afterPhase2.files.durable_main_snapshot.sqlite?.markerHits?.baseline ?? 0) >= 1 &&
        (afterPhase2.files.durable_main_snapshot.sqlite?.markerHits?.second ?? 0) >= 1,
      { baseline: ">=1", second: ">=1" },
      afterPhase2.files.durable_main_snapshot.sqlite?.markerHits ?? null,
    );
    check(
      "phase2",
      "durable main snapshot size matches state.json after final flush",
      afterPhase2.files.durable_main_snapshot.size === durableMain2.db_size,
      durableMain2.db_size,
      afterPhase2.files.durable_main_snapshot.size,
    );
    check(
      "phase2",
      "durable state snapshot size matches state.json after final flush",
      afterPhase2.files.durable_state_snapshot.size === durableState2.db_size,
      durableState2.db_size,
      afterPhase2.files.durable_state_snapshot.size,
    );
    check(
      "phase2",
      "final sync gate is open with zero pending bytes",
      sc2FinalGate.status.gate_open === true &&
        Number(sc2FinalGate.status.gate?.pending_bytes ?? -1) === 0,
      { gate_open: true, pending_bytes: 0 },
      { gate_open: sc2FinalGate.status.gate_open, pending_bytes: sc2FinalGate.status.gate?.pending_bytes },
    );

    result.logs = logs;
    result.ok = true;
  } catch (error) {
    result.ok = false;
    result.error = redact(error?.stack ?? error?.message ?? error).slice(0, 12000);
    if (activeGateName) {
      try { logs.activeSidecar = containerLogs(activeGateName).slice(-20000); } catch {}
    }
    try {
      for (const name of containers.keys()) {
        logs[`failed_${name}`] = containerLogs(name, 200).slice(-12000);
      }
    } catch {}
    result.logs = logs;
  } finally {
    for (const name of containers.keys()) {
      docker(["rm", "-f", name], { allowFail: true, timeout: 45000 });
    }
    fs.writeFileSync(opts.resultPath, JSON.stringify(result, null, 2) + "\n");
  }

  if (result.ok) {
    process.stdout.write(
      `NV_FRESH_POD_E2E_OK checks=${result.checks.length} result=${opts.resultPath}\n`,
    );
    process.exit(0);
  }
  process.stderr.write(`NV_FRESH_POD_E2E_FAILED: ${result.error?.slice(0, 1000)}\n`);
  process.exit(1);
}

main().catch((error) => {
  process.stderr.write(`NV_FRESH_POD_E2E_FATAL: ${redact(error?.stack ?? error)}\n`);
  process.exit(1);
});
