/**
 * Main-thread controller for the lease heartbeat worker.
 *
 * Starting the heartbeat is best-effort: if worker_threads cannot start (for
 * example a restricted runtime), callers keep their timer-based renewal path.
 * Lost detection is exposed synchronously through the shared flags so write
 * paths can fence without waiting for a message from the event loop.
 */
import path from "node:path";
import { fileURLToPath } from "node:url";
import { Worker } from "node:worker_threads";

import type { Lease } from "./types.ts";

export interface LeaseHeartbeatOptions {
  durableDir: string;
  lease: Lease;
  ttlMs: number;
  intervalMs?: number;
  onLost?: (reason: string) => void;
  onRenewed?: (expiresAtMs: number) => void;
  onError?: (message: string) => void;
}

const STOP = 0;
const DONE = 1;
const LOST = 2;
const LOST_REASON = 3;

const REASON_NAMES: Record<number, string> = {
  1: "owner_missing",
  2: "owner_changed",
  3: "lease_expired",
  4: "renew_failed",
};

export class LeaseHeartbeat {
  private readonly opts: LeaseHeartbeatOptions;
  private worker: Worker | null = null;
  private ctrl: Int32Array | null = null;
  private finished = false;
  private stopped = false;
  private lastProblem: string | null = null;
  readonly intervalMs: number;

  constructor(opts: LeaseHeartbeatOptions) {
    this.opts = opts;
    this.intervalMs = Math.max(50, Math.floor(opts.intervalMs ?? Math.max(100, Math.floor(opts.ttlMs / 3))));
  }

  get active(): boolean {
    return this.worker !== null && !this.stopped;
  }

  start(): boolean {
    if (this.worker || this.stopped) return this.worker !== null;
    try {
      const here = fileURLToPath(import.meta.url);
      const ext = path.extname(here) || ".js";
      const workerUrl = new URL(`./lease-heartbeat-worker${ext}`, import.meta.url);
      const ctrlBuf = new SharedArrayBuffer(16);
      const ctrl = new Int32Array(ctrlBuf);
      const worker = new Worker(workerUrl, {
        workerData: {
          durableDir: this.opts.durableDir,
          lease: { ...this.opts.lease },
          ttlMs: this.opts.ttlMs,
          intervalMs: this.intervalMs,
          ctrl: ctrlBuf,
        },
      });
      worker.unref?.();
      worker.on("message", (msg: any) => {
        if (msg?.type === "lost") {
          const reason = String(msg.reason ?? "renew_failed");
          this.lastProblem = `lease lost: ${reason}`;
          try {
            this.opts.onLost?.(reason);
          } catch {
            // callback errors must not break the heartbeat
          }
        } else if (msg?.type === "renewed") {
          try {
            this.opts.onRenewed?.(Number(msg.expiresAtMs));
          } catch {
            // ignore callback errors
          }
        } else if (msg?.type === "error") {
          this.lastProblem = String(msg.message ?? "lease heartbeat error");
          try {
            this.opts.onError?.(this.lastProblem);
          } catch {
            // ignore callback errors
          }
        }
      });
      worker.on("error", (err: any) => {
        this.lastProblem = `${err?.code || err?.name || "Error"}: ${err?.message || err}`;
        try {
          this.opts.onError?.(this.lastProblem);
        } catch {
          // ignore callback errors
        }
      });
      worker.on("exit", () => {
        this.finished = true;
        Atomics.store(ctrl, DONE, 1);
        Atomics.notify(ctrl, DONE);
      });
      this.worker = worker;
      this.ctrl = ctrl;
      return true;
    } catch (e: any) {
      this.lastProblem = `worker start failed: ${e?.code || e?.name || "Error"}: ${e?.message || e}`;
      this.worker = null;
      this.ctrl = null;
      try {
        this.opts.onError?.(this.lastProblem);
      } catch {
        // ignore callback errors
      }
      return false;
    }
  }

  /** Synchronous check: the worker reported that the lease can no longer be renewed. */
  lost(): boolean {
    if (this.ctrl && Atomics.load(this.ctrl, LOST) === 1) return true;
    return this.ctrl ? false : this.lastProblem?.startsWith("lease lost:") ?? false;
  }

  lostReason(): string {
    if (this.ctrl) {
      const code = Atomics.load(this.ctrl, LOST_REASON);
      if (code) return REASON_NAMES[code] ?? "renew_failed";
    }
    if (this.lastProblem?.startsWith("lease lost: ")) return this.lastProblem.slice("lease lost: ".length);
    return "lease_lost";
  }

  lastError(): string | null {
    return this.lastProblem;
  }

  /**
   * Ask the worker to stop and wait briefly for an in-flight renewal to finish.
   * Returns true when it is safe for the caller to release owner.json.
   */
  stop(timeoutMs = 2000): boolean {
    if (this.stopped) return true;
    this.stopped = true;
    const worker = this.worker;
    const ctrl = this.ctrl;
    if (!worker || !ctrl) return true;
    Atomics.store(ctrl, STOP, 1);
    Atomics.notify(ctrl, STOP);
    const deadline = Date.now() + timeoutMs;
    let done = this.finished || Atomics.load(ctrl, DONE) === 1;
    while (!done) {
      const remaining = deadline - Date.now();
      if (remaining <= 0) break;
      Atomics.wait(ctrl, DONE, 0, Math.min(remaining, 50));
      done = this.finished || Atomics.load(ctrl, DONE) === 1;
    }
    void worker.terminate().catch(() => undefined);
    return done;
  }
}
