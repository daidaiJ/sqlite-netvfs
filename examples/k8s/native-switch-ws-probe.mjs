#!/usr/bin/env node
// WebSocket probe/client for native-switch-ws-app.mjs. Uses Node 24's global
// WebSocket client, sends JSON RPCs over one ws:// connection, and checks the
// observed deployment mode, persisted message bodies, restore metadata and
// SnapshotApply state identity.
import fs from "node:fs";

const USAGE = `Usage: node native-switch-ws-probe.mjs --url <ws://host:port> [options]

Options:
  --label <name>                 Label recorded in the output JSON
  --send <message>               Append a user message with chat.send before chat.history
  --idempotency-key <key>        Idempotency key for --send (default: derived from label/message)
  --expect-mode <mode>           Require health.result.mode (native | snapshot-apply)
  --expect-bodies <json-array>   Require exact ordered chat.history message bodies
  --expect-restore-source <src>  Require health.result.restoreInfo.source
  --expect-snapshot-identity     Require health.result.state.snapshot (SnapshotApply)
  --expect-seq-min <n>           Require health.result.state.seq >= n
  --expect-lease-present <bool>  Require health.result.leasePresent
  --limit <n>                    chat.history limit (default 100)
  --out <file>                   Write the probe summary JSON to a file
  --timeout-ms <n>               Per-request timeout (default 10000)
`;

function parseArgs(argv) {
  const opts = { url: null, label: null, send: null, idempotencyKey: null, limit: 100, timeoutMs: 10000 };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--help" || arg === "-h") {
      console.log(USAGE);
      process.exit(0);
    }
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`missing value for ${arg}`);
      return argv[++i];
    };
    switch (arg) {
      case "--url":
        opts.url = next();
        break;
      case "--label":
        opts.label = next();
        break;
      case "--send":
        opts.send = next();
        break;
      case "--idempotency-key":
        opts.idempotencyKey = next();
        break;
      case "--expect-mode":
        opts.expectMode = next();
        break;
      case "--expect-bodies":
        opts.expectBodies = JSON.parse(next());
        break;
      case "--expect-restore-source":
        opts.expectRestoreSource = next();
        break;
      case "--expect-snapshot-identity":
        opts.expectSnapshotIdentity = true;
        break;
      case "--expect-seq-min":
        opts.expectSeqMin = Number(next());
        break;
      case "--expect-lease-present":
        opts.expectLeasePresent = next() === "true";
        break;
      case "--limit":
        opts.limit = Number(next());
        break;
      case "--out":
        opts.out = next();
        break;
      case "--timeout-ms":
        opts.timeoutMs = Number(next());
        break;
      default:
        throw new Error(`unknown argument ${arg}`);
    }
  }
  if (!opts.url) throw new Error("--url is required");
  return opts;
}

function nowMs() {
  return Number(process.hrtime.bigint() / 1000n) / 1000;
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  const checks = [];
  const check = (name, ok, expected, actual) => {
    checks.push({ name, ok: Boolean(ok), expected, actual });
  };
  const startedAt = new Date().toISOString();
  const ws = new WebSocket(opts.url);
  const pending = new Map();
  let nextId = 1;

  const opened = new Promise((resolve, reject) => {
    ws.addEventListener("open", () => resolve(), { once: true });
    ws.addEventListener("error", (event) => reject(new Error(`websocket error: ${event?.message ?? "connect failed"}`)), { once: true });
  });

  ws.addEventListener("message", (event) => {
    let message;
    try {
      message = JSON.parse(String(event.data));
    } catch (error) {
      return;
    }
    const entry = pending.get(message.id);
    if (!entry) return;
    pending.delete(message.id);
    clearTimeout(entry.timer);
    if (message.ok) entry.resolve(message.result);
    else entry.reject(new Error(`${message.error?.code || "ERROR"}: ${message.error?.message || "request failed"}`));
  });

  const rpc = async (method, params = {}) => {
    const id = nextId++;
    const started = nowMs();
    const result = await new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        pending.delete(id);
        reject(new Error(`timeout waiting for ${method}`));
      }, opts.timeoutMs);
      pending.set(id, { resolve, reject, timer });
      ws.send(JSON.stringify({ id, method, params }));
    });
    return { result, elapsedMs: Math.round((nowMs() - started) * 10) / 10 };
  };

  let summary;
  try {
    await opened;
    const healthCall = await rpc("health");
    const health = healthCall.result;
    check("health.ok", health?.ok === true, true, health?.ok ?? null);
    if (opts.expectMode) {
      check("health.mode", health?.mode === opts.expectMode, opts.expectMode, health?.mode ?? null);
    }
    if (opts.expectRestoreSource) {
      const actual = health?.restoreInfo?.source ?? null;
      check("health.restoreInfo.source", actual === opts.expectRestoreSource, opts.expectRestoreSource, actual);
    }
    if (opts.expectSnapshotIdentity) {
      const shot = health?.state?.snapshot;
      const ok = Boolean(shot && shot.header_sha256 && shot.ino && shot.size !== undefined);
      check("health.state.snapshot", ok, "identity object", shot ?? null);
    }
    if (opts.expectSeqMin !== undefined) {
      const seq = Number(health?.state?.seq ?? -1);
      check("health.state.seq>=" + opts.expectSeqMin, seq >= opts.expectSeqMin, `>=${opts.expectSeqMin}`, seq);
    }
    if (opts.expectLeasePresent !== undefined) {
      check("health.leasePresent", Boolean(health?.leasePresent) === opts.expectLeasePresent, opts.expectLeasePresent, Boolean(health?.leasePresent));
    }

    let sendCall = null;
    if (opts.send !== null) {
      const key = opts.idempotencyKey || `probe-${opts.label || "send"}-${Date.now()}`;
      const call = await rpc("chat.send", { message: opts.send, idempotencyKey: key });
      sendCall = { ...call, idempotencyKey: key };
      check("chat.send.ok", call.result?.ok === true && Number(call.result?.messageSeq) > 0, "messageSeq>0", call.result?.messageSeq ?? null);
    }

    const historyCall = await rpc("chat.history", { limit: opts.limit });
    const history = historyCall.result;
    const bodies = (history?.messages ?? []).map((m) => m.body);
    check("chat.history.ok", history?.ok === true, true, history?.ok ?? null);
    if (opts.expectBodies) {
      check(
        "chat.history.bodies",
        JSON.stringify(bodies) === JSON.stringify(opts.expectBodies),
        opts.expectBodies,
        bodies,
      );
    }
    const state = history?.state ?? health?.state ?? null;
    summary = {
      probe: "native-switch-ws",
      generatedAt: new Date().toISOString(),
      label: opts.label ?? null,
      url: opts.url,
      startedAt,
      ok: checks.every((c) => c.ok),
      elapsedMs: {
        connectionAndHealth: healthCall.elapsedMs,
        send: sendCall ? sendCall.elapsedMs : null,
        history: historyCall.elapsedMs,
      },
      health,
      send: sendCall ? { idempotencyKey: sendCall.idempotencyKey, elapsedMs: sendCall.elapsedMs, result: sendCall.result } : null,
      history: {
        elapsedMs: historyCall.elapsedMs,
        count: history?.count ?? null,
        messages: history?.messages ?? [],
      },
      finalState: state,
      checks,
    };
  } catch (error) {
    summary = {
      probe: "native-switch-ws",
      generatedAt: new Date().toISOString(),
      label: opts.label ?? null,
      url: opts.url,
      startedAt,
      ok: false,
      error: String(error?.message ?? error),
      checks,
    };
  } finally {
    try {
      ws.close();
    } catch {
      // ignore
    }
  }
  const text = JSON.stringify(summary, null, 2) + "\n";
  if (opts.out) fs.writeFileSync(opts.out, text);
  process.stdout.write(text);
  process.exit(summary.ok ? 0 : 1);
}

main().catch((error) => {
  console.error(String(error?.stack ?? error));
  process.exit(2);
});
