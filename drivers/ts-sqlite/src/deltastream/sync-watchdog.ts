/**
 * Incremental sync watchdog.
 *
 * The snapshot-apply and delta-stream drivers keep writes local and publish
 * incremental patches/deltas on a background tick. If durable publication
 * stops succeeding, local writes keep succeeding while the recovery window
 * grows. This watchdog measures how long local data (or a failed sync attempt)
 * has stayed unsynced and, once the configured threshold is crossed:
 *
 *   1. notifies the upper layer through `onSyncError` once, and
 *   2. makes `assertHealthy()` throw `SyncStaleError` (ERR_SYNC_STALE) so write
 *      paths fail closed instead of extending the data-loss window.
 *
 * A later successful sync (`noteSuccess`) clears the stall and re-enables
 * writes. `maxStalenessMs <= 0` disables the watchdog.
 */

export const DEFAULT_SYNC_STALL_TIMEOUT_MS = 30_000;

export interface SyncStallOptions {
  /** Max time unsynced data may persist before writes fail. 0 disables. Default 30s. */
  maxStalenessMs?: number;
  /** Called once when the threshold is crossed (never throws into the tick loop). */
  onSyncError?: (error: SyncStaleError, status: SyncHealthSnapshot) => void;
  /** Internal: force-disabled (e.g. direct mode without an incremental stream). */
  disabled?: boolean;
  /** Test hook; defaults to Date.now. */
  now?: () => number;
}

export interface SyncHealthSnapshot {
  enabled: boolean;
  healthy: boolean;
  stalled: boolean;
  thresholdMs: number;
  /** Time unsynced data has been waiting (0 when nothing is pending). */
  pendingMs: number;
  pendingSinceMs: number | null;
  stalledSinceMs: number | null;
  lastSuccessAtMs: number | null;
  lastFailureAtMs: number | null;
  lastError: string | null;
  consecutiveFailures: number;
  /** Number of times the stall threshold has been crossed. */
  stalls: number;
}

export class SyncStaleError extends Error {
  readonly code = "ERR_SYNC_STALE";
  readonly stalledMs: number;
  readonly thresholdMs: number;
  readonly lastError: string | null;
  readonly pendingSinceMs: number | null;

  constructor(opts: {
    stalledMs: number;
    thresholdMs: number;
    lastError: string | null;
    pendingSinceMs: number | null;
  }) {
    super(
      `incremental sync stalled for ${opts.stalledMs}ms ` +
        `(threshold ${opts.thresholdMs}ms): ${opts.lastError ?? "no successful durable sync"}`,
    );
    this.name = "SyncStaleError";
    this.stalledMs = opts.stalledMs;
    this.thresholdMs = opts.thresholdMs;
    this.lastError = opts.lastError;
    this.pendingSinceMs = opts.pendingSinceMs;
  }
}

export function formatSyncError(error: unknown): string {
  if (error && typeof error === "object") {
    const e = error as { code?: unknown; name?: unknown; message?: unknown };
    const prefix = String(e.code || e.name || "Error");
    const message = e.message !== undefined ? String(e.message) : String(error);
    return `${prefix}: ${message}`;
  }
  return String(error);
}

export class SyncWatchdog {
  readonly thresholdMs: number;
  private readonly enabled: boolean;
  private readonly onSyncError?: (error: SyncStaleError, status: SyncHealthSnapshot) => void;
  private readonly now: () => number;

  private pendingSinceMs: number | null = null;
  private stalledSinceMs: number | null = null;
  private stalled = false;
  private lastSuccessAtMs: number | null = null;
  private lastFailureAtMs: number | null = null;
  private lastError: string | null = null;
  private consecutiveFailures = 0;
  private stalls = 0;

  constructor(opts: SyncStallOptions = {}) {
    const raw = opts.maxStalenessMs;
    const threshold = raw === undefined ? DEFAULT_SYNC_STALL_TIMEOUT_MS : Number(raw);
    this.thresholdMs = Number.isFinite(threshold) ? Math.max(0, threshold) : DEFAULT_SYNC_STALL_TIMEOUT_MS;
    this.enabled = !opts.disabled && this.thresholdMs > 0;
    this.onSyncError = opts.onSyncError;
    this.now = opts.now ?? (() => Date.now());
  }

  /** Record that local writes exist that have not yet reached the durable side. */
  notePending(now = this.now()): void {
    if (this.pendingSinceMs === null) this.pendingSinceMs = now;
  }

  /** Record a fully successful durable sync; clears pending state and any stall. */
  noteSuccess(now = this.now()): void {
    this.lastSuccessAtMs = now;
    this.pendingSinceMs = null;
    this.stalledSinceMs = null;
    this.stalled = false;
    this.lastError = null;
    this.consecutiveFailures = 0;
  }

  /** Clear pending/stalled state only when `now` is newer than the last known success. */
  noteSuccessIfNewer(now: number): boolean {
    if (now <= 0) return false;
    if (this.pendingSinceMs === null && !this.stalled) return false;
    if ((this.lastSuccessAtMs ?? 0) >= now) return false;
    this.noteSuccess(now);
    return true;
  }

  /** Record a failed sync attempt. Marks pending data and evaluates the threshold. */
  noteFailure(error: unknown, now = this.now()): void {
    this.lastError = formatSyncError(error);
    this.lastFailureAtMs = now;
    this.consecutiveFailures++;
    if (this.pendingSinceMs === null) this.pendingSinceMs = now;
    this.check(now);
  }

  /** Evaluate the stall threshold; returns the error when stalled. */
  check(now = this.now()): SyncStaleError | null {
    if (!this.enabled || this.pendingSinceMs === null) return null;
    if (this.stalled) return this.buildError(now);
    const pendingMs = Math.max(0, now - this.pendingSinceMs);
    if (pendingMs < this.thresholdMs) return null;
    this.stalled = true;
    this.stalledSinceMs = now;
    this.stalls++;
    const error = this.buildError(now);
    if (this.onSyncError) {
      try {
        this.onSyncError(error, this.status(now));
      } catch {
        // Upper-layer callbacks must not break the sync loop.
      }
    }
    return error;
  }

  /** Throw ERR_SYNC_STALE once the threshold has been crossed. */
  assertHealthy(now = this.now()): void {
    const error = this.check(now);
    if (error) throw error;
  }

  status(now = this.now()): SyncHealthSnapshot {
    return {
      enabled: this.enabled,
      healthy: !this.stalled,
      stalled: this.stalled,
      thresholdMs: this.thresholdMs,
      pendingMs: this.pendingSinceMs === null ? 0 : Math.max(0, now - this.pendingSinceMs),
      pendingSinceMs: this.pendingSinceMs,
      stalledSinceMs: this.stalledSinceMs,
      lastSuccessAtMs: this.lastSuccessAtMs,
      lastFailureAtMs: this.lastFailureAtMs,
      lastError: this.lastError,
      consecutiveFailures: this.consecutiveFailures,
      stalls: this.stalls,
    };
  }

  private buildError(now = this.now()): SyncStaleError {
    const stalledMs = this.pendingSinceMs === null ? 0 : Math.max(0, now - this.pendingSinceMs);
    return new SyncStaleError({
      stalledMs,
      thresholdMs: this.thresholdMs,
      lastError: this.lastError,
      pendingSinceMs: this.pendingSinceMs,
    });
  }
}
