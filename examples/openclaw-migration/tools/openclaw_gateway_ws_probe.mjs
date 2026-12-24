#!/usr/bin/env node
// Probe a running OpenClaw Gateway over WebSocket through `openclaw gateway call`.
// Collects health, sessions.list and chat.history, writes raw responses + a summary,
// and fails (exit 1) when the summary contradicts the supplied expectations.
//
// Usage:
//   node openclaw_gateway_ws_probe.mjs --state-dir /pvc/state --out-dir /tmp/probe \
//     --expect-session-id <uuid> --expect-content hi
//
// The token is never written to stdout or output files.

import { spawnSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';

const USAGE = `Usage: openclaw_gateway_ws_probe.mjs [options]

  --state-dir <dir>           OpenClaw state dir; reads gateway.port/token from openclaw.json
  --url <ws://host:port>      Gateway WebSocket URL (default: derived from --state-dir, else env)
  --token <token>             Gateway token (default: from --state-dir, else OPENCLAW_GATEWAY_TOKEN)
  --session-key <key>         Session for chat.history (default: first key from sessions.list)
  --limit <n>                 sessions.list limit and chat.history message limit (default: 5)
  --out-dir <dir>             Write raw health/sessions.list/chat.history JSON + probe-summary.json
  --summary <file>            Write the summary JSON to this file as well
  --expect-session-id <id>    Require the session id in sessions.list and chat.history to match
  --expect-content <text>     Require the first message content in chat.history to match
  --timeout-ms <ms>           Per-command timeout (default: 30000)
  --openclaw <bin>            openclaw executable (default: openclaw)
  -h, --help                  Show this help

Exit codes: 0 all checks passed, 1 expectation failed, 2 usage/runtime error.
`;

function die(msg, code = 2) {
  console.error(`error: ${msg}`);
  process.exit(code);
}

function parseArgv(argv) {
  const opts = { limit: 5, timeoutMs: 30000, openclaw: 'openclaw' };
  const valueFor = (flag, i) => {
    const v = argv[i + 1];
    if (v === undefined || v.startsWith('--')) die(`missing value for ${flag}`);
    return v;
  };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === '-h' || a === '--help') {
      console.log(USAGE);
      process.exit(0);
    }
    switch (a) {
      case '--state-dir': opts.stateDir = valueFor(a, i++); break;
      case '--url': opts.url = valueFor(a, i++); break;
      case '--token': opts.token = valueFor(a, i++); break;
      case '--session-key': opts.sessionKey = valueFor(a, i++); break;
      case '--out-dir': opts.outDir = valueFor(a, i++); break;
      case '--summary': opts.summary = valueFor(a, i++); break;
      case '--expect-session-id': opts.expectSessionId = valueFor(a, i++); break;
      case '--expect-content': opts.expectContent = valueFor(a, i++); break;
      case '--openclaw': opts.openclaw = valueFor(a, i++); break;
      case '--limit': opts.limit = Number(valueFor(a, i++)); break;
      case '--timeout-ms': opts.timeoutMs = Number(valueFor(a, i++)); break;
      default: die(`unknown argument: ${a}`);
    }
  }
  if (!Number.isInteger(opts.limit) || opts.limit < 1) die('--limit must be a positive integer');
  if (!Number.isInteger(opts.timeoutMs) || opts.timeoutMs < 1) die('--timeout-ms must be a positive integer');
  return opts;
}

function readStateConfig(stateDir) {
  const configPath = path.join(stateDir, 'openclaw.json');
  let raw;
  try {
    raw = fs.readFileSync(configPath, 'utf8');
  } catch (err) {
    die(`cannot read ${configPath}: ${err.message}`);
  }
  try {
    return JSON.parse(raw);
  } catch (err) {
    die(`invalid JSON in ${configPath}: ${err.message}`);
  }
}

function scrub(text, token) {
  if (!text) return '';
  return token ? String(text).split(token).join('<redacted>') : String(text);
}

function parseJsonLoose(text, method, token) {
  const trimmed = text.trim();
  if (!trimmed) throw new Error(`${method}: empty stdout`);
  try {
    return JSON.parse(trimmed);
  } catch {}
  const start = trimmed.search(/[\[{]/);
  const end = Math.max(trimmed.lastIndexOf('}'), trimmed.lastIndexOf(']'));
  if (start !== -1 && end > start) {
    try {
      return JSON.parse(trimmed.slice(start, end + 1));
    } catch {}
  }
  throw new Error(`${method}: stdout is not JSON: ${scrub(trimmed, token).slice(0, 300)}`);
}

function round1(ms) {
  return Math.round(ms * 10) / 10;
}

function main() {
  const opts = parseArgv(process.argv.slice(2));
  let config = null;
  let configToken = null;
  if (opts.stateDir) {
    config = readStateConfig(opts.stateDir);
    configToken = config?.gateway?.auth?.token || null;
  }
  const url = opts.url
    || process.env.OPENCLAW_GATEWAY_URL
    || (config ? `ws://127.0.0.1:${config?.gateway?.port ?? 18789}` : null);
  const token = opts.token || process.env.OPENCLAW_GATEWAY_TOKEN || configToken;
  if (!url) die('no Gateway URL: pass --url or --state-dir');
  if (!token) die('no Gateway token: pass --token, set OPENCLAW_GATEWAY_TOKEN, or pass --state-dir');
  const redact = (text) => scrub(text, token);

  function gatewayCall(method, params) {
    const args = ['gateway', 'call', method, '--url', url, '--token', token, '--json'];
    if (params !== undefined) args.push('--params', JSON.stringify(params));
    const started = process.hrtime.bigint();
    const res = spawnSync(opts.openclaw, args, {
      encoding: 'utf8',
      timeout: opts.timeoutMs,
      maxBuffer: 64 * 1024 * 1024,
    });
    const elapsedMs = round1(Number(process.hrtime.bigint() - started) / 1e6);
    if (res.error) throw new Error(`${method}: cannot run ${opts.openclaw}: ${redact(res.error.message)}`);
    if (res.status !== 0) {
      const detail = redact((res.stderr || res.stdout || '').trim()).slice(0, 500);
      throw new Error(`${method}: ${opts.openclaw} exited ${res.status}: ${detail}`);
    }
    return { raw: parseJsonLoose(res.stdout, method, token), elapsedMs };
  }

  let version = null;
  try {
    const out = spawnSync(opts.openclaw, ['--version'], { encoding: 'utf8', timeout: 10000 });
    if (out.status === 0) {
      version = redact((out.stdout || '').trim().split(/\r?\n/)[0] || '') || null;
    }
  } catch {}

  let healthRes;
  let sessionsRes;
  try {
    healthRes = gatewayCall('health');
    sessionsRes = gatewayCall('sessions.list', { limit: opts.limit });
  } catch (err) {
    die(redact(err.message));
  }

  const health = healthRes.raw;
  const sessions = sessionsRes.raw;
  const firstSession = Array.isArray(sessions?.sessions) ? sessions.sessions[0] ?? null : null;
  const sessionKey = opts.sessionKey || firstSession?.key || null;
  if (!sessionKey) die('sessions.list returned no sessions and --session-key was not provided');

  let historyRes;
  try {
    historyRes = gatewayCall('chat.history', { sessionKey, limit: opts.limit });
  } catch (err) {
    die(redact(err.message));
  }
  const history = historyRes.raw;
  const firstMessage = Array.isArray(history?.messages) ? history.messages[0] ?? null : null;

  const checks = [];
  const check = (name, ok, expected, actual) => checks.push({ name, ok: Boolean(ok), expected, actual });

  check('health.ok', health?.ok === true, true, health?.ok ?? null);
  if (opts.expectSessionId) {
    check('sessions.list.first.sessionId', firstSession?.sessionId === opts.expectSessionId, opts.expectSessionId, firstSession?.sessionId ?? null);
    check('chat.history.sessionId', history?.sessionId === opts.expectSessionId, opts.expectSessionId, history?.sessionId ?? null);
  }
  if (opts.expectContent !== undefined) {
    check('chat.history.first.content', firstMessage?.content === opts.expectContent, opts.expectContent, firstMessage?.content ?? null);
  }
  check('chat.history.sessionKey', history?.sessionKey === sessionKey, sessionKey, history?.sessionKey ?? null);

  const summary = {
    probe: 'openclaw-gateway-ws',
    generatedAt: new Date().toISOString(),
    openclawVersion: version,
    url,
    stateDir: opts.stateDir || null,
    requested: { sessionKey, limit: opts.limit },
    health: {
      elapsedMs: healthRes.elapsedMs,
      ok: health?.ok ?? null,
      durationMs: health?.durationMs ?? null,
      pluginsLoaded: Array.isArray(health?.plugins?.loaded) ? health.plugins.loaded.length : null,
      pluginErrors: Array.isArray(health?.plugins?.errors) ? health.plugins.errors.length : null,
    },
    sessions: {
      elapsedMs: sessionsRes.elapsedMs,
      path: sessions?.path ?? null,
      count: sessions?.count ?? null,
      totalCount: sessions?.totalCount ?? null,
      hasMore: sessions?.hasMore ?? null,
      first: firstSession
        ? {
            key: firstSession.key ?? null,
            sessionId: firstSession.sessionId ?? null,
            displayName: firstSession.displayName ?? null,
            updatedAt: firstSession.updatedAt ?? null,
          }
        : null,
    },
    history: {
      elapsedMs: historyRes.elapsedMs,
      sessionKey: history?.sessionKey ?? null,
      sessionId: history?.sessionId ?? null,
      totalMessages: history?.totalMessages ?? null,
      hasMore: history?.hasMore ?? null,
      first: firstMessage
        ? {
            role: firstMessage.role ?? null,
            content: firstMessage.content ?? null,
            timestamp: firstMessage.timestamp ?? null,
          }
        : null,
    },
    checks,
    ok: checks.every((c) => c.ok),
  };

  if (opts.outDir) {
    try {
      fs.mkdirSync(opts.outDir, { recursive: true });
      fs.writeFileSync(path.join(opts.outDir, 'health.json'), JSON.stringify(health, null, 2) + '\n');
      fs.writeFileSync(path.join(opts.outDir, 'sessions.list.json'), JSON.stringify(sessions, null, 2) + '\n');
      fs.writeFileSync(path.join(opts.outDir, 'chat.history.json'), JSON.stringify(history, null, 2) + '\n');
      fs.writeFileSync(path.join(opts.outDir, 'probe-summary.json'), JSON.stringify(summary, null, 2) + '\n');
    } catch (err) {
      die(`cannot write --out-dir ${opts.outDir}: ${err.message}`);
    }
  }

  const summaryText = redact(JSON.stringify(summary, null, 2));
  if (opts.summary) {
    try {
      fs.mkdirSync(path.dirname(path.resolve(opts.summary)), { recursive: true });
      fs.writeFileSync(opts.summary, summaryText + '\n');
    } catch (err) {
      die(`cannot write --summary ${opts.summary}: ${err.message}`);
    }
  }
  console.log(summaryText);
  process.exit(summary.ok ? 0 : 1);
}

main();
