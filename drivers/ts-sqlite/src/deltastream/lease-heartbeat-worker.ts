/**
 * Lease heartbeat worker. Runs renewLease on its own thread so a busy main
 * thread (for example a synchronous OpenClaw Gateway loop) cannot starve lease
 * renewal until expiry. Control uses a small SharedArrayBuffer:
 *   [0] stop request, [1] done, [2] lost flag, [3] lost reason code.
 */
import { parentPort, workerData } from "node:worker_threads";

import { renewLease } from "./durable.ts";
import type { Lease } from "./types.ts";

const STOP = 0;
const DONE = 1;
const LOST = 2;
const LOST_REASON = 3;

const REASON_CODES: Record<string, number> = {
  owner_missing: 1,
  owner_changed: 2,
  lease_expired: 3,
  renew_failed: 4,
};

interface HeartbeatWorkerData {
  durableDir: string;
  lease: Lease;
  ttlMs: number;
  intervalMs: number;
  ctrl: SharedArrayBuffer;
}

const { durableDir, lease, ttlMs, intervalMs, ctrl } = workerData as HeartbeatWorkerData;
const flags = new Int32Array(ctrl);
const leaseCopy: Lease = { ...lease };

function notify(message: Record<string, unknown>): void {
  try {
    parentPort?.postMessage(message);
  } catch {
    // port closed while shutting down
  }
}

function waitForStop(ms: number): boolean {
  const deadline = Date.now() + ms;
  for (;;) {
    if (Atomics.load(flags, STOP) === 1) return true;
    const left = deadline - Date.now();
    if (left <= 0) return Atomics.load(flags, STOP) === 1;
    const r = Atomics.wait(flags, STOP, 0, left);
    if (r === "not-equal") return true;
    if (r === "timed-out") return Atomics.load(flags, STOP) === 1;
  }
}

try {
  while (!waitForStop(intervalMs)) {
    const now = Date.now();
    try {
      const res = renewLease(durableDir, leaseCopy, ttlMs, now);
      if (!res.ok) {
        const reason = res.reason ?? "renew_failed";
        Atomics.store(flags, LOST_REASON, REASON_CODES[reason] ?? 4);
        Atomics.store(flags, LOST, 1);
        notify({ type: "lost", reason, at: now });
        break;
      }
      notify({ type: "renewed", expiresAtMs: leaseCopy.expires_at_ms, at: now });
    } catch (e: any) {
      notify({
        type: "error",
        code: e?.code ?? null,
        message: `${e?.code || e?.name || "Error"}: ${e?.message || e}`,
        at: now,
      });
    }
  }
} finally {
  Atomics.store(flags, DONE, 1);
  Atomics.notify(flags, DONE);
  try {
    parentPort?.close();
  } catch {
    // ignore close failure
  }
}
