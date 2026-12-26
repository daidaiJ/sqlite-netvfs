import { GroupCommitDatabase, type GroupCommitOptions, type GroupPragmas } from "./group-commit.ts";
import { SqliteDriver, type NetVfsOptions, type SqliteDriverOptions } from "./sqlite-driver.ts";
import {
  SnapshotApplySyncDatabase,
  openSnapshotApplyDatabaseSync,
  type SnapshotApplySyncOptions,
} from "./deltastream/snapshot-apply-sync.ts";
import type { PolicyConfig } from "./deltastream/types.ts";
import type { SqliteMetrics, SqliteMetricsOptions } from "./sqlite-metrics.ts";

import { detectStorageKind, type StorageKind } from "./storage.ts";
export { detectStorageKind, type StorageKind };
export type OpenClawJournalPolicy = "WAL" | "DELETE" | "PERSIST";

export interface OpenClawAdapterOptions {
  storageKind?: StorageKind;
  /** Stock OpenClaw uses DELETE on network filesystems; PERSIST measured +52% on NFSv4.2. */
  networkJournalMode?: "DELETE" | "PERSIST";
  synchronous?: "FULL" | "NORMAL";
  /** Single-connection/single-writer optimisation; holds the database lock across transactions. */
  lockingMode?: "NORMAL" | "EXCLUSIVE";
  busyTimeoutMs?: number;
  cacheSizeKiB?: number;
  tempStore?: "MEMORY" | "FILE" | "DEFAULT";
  foreignKeys?: boolean;
  netvfs?: NetVfsOptions;
  driverOptions?: Omit<SqliteDriverOptions, "netvfs" | "allowExtension">;
  /** Group-commit adapter options (ignored by the synchronous adapter). */
  windowMs?: number;
  maxBatch?: number;
}

export function resolveOpenClawJournalPolicy(
  storageKind: StorageKind,
  options: Pick<OpenClawAdapterOptions, "networkJournalMode"> = {},
): OpenClawJournalPolicy {
  if (storageKind === "unsupported") {
    throw new Error(
      "SSHFS/FUSE filesystem cannot safely coordinate SQLite writes across mounts; refusing to open the database",
    );
  }
  if (storageKind === "local") return "WAL";
  return options.networkJournalMode === "PERSIST" ? "PERSIST" : "DELETE";
}

function buildOpenClawPragmas(
  target: string,
  storageKind: StorageKind,
  options: OpenClawAdapterOptions,
): GroupPragmas {
  const policy = resolveOpenClawJournalPolicy(storageKind, options);
  const pragmas: GroupPragmas = {
    busyTimeoutMs: options.busyTimeoutMs ?? 30000,
    tempStore: options.tempStore ?? "MEMORY",
    cacheSizeKiB: options.cacheSizeKiB ?? 65536,
    foreignKeys: options.foreignKeys ?? true,
  };
  if (target !== ":memory:") {
    pragmas.journalMode = policy;
    pragmas.synchronous = options.synchronous ?? (policy === "WAL" ? "NORMAL" : "FULL");
    if (options.lockingMode) pragmas.lockingMode = options.lockingMode;
  }
  return pragmas;
}

function applyPragmasExec(db: SqliteDriver, pragmas: GroupPragmas): void {
  db.exec(`PRAGMA busy_timeout = ${Math.max(0, Math.floor(pragmas.busyTimeoutMs ?? 30000))};`);
  if (pragmas.foreignKeys !== undefined) {
    db.exec(`PRAGMA foreign_keys = ${pragmas.foreignKeys ? "ON" : "OFF"};`);
  }
  if (pragmas.tempStore) db.exec(`PRAGMA temp_store = ${pragmas.tempStore};`);
  if (pragmas.cacheSizeKiB !== undefined) {
    db.exec(`PRAGMA cache_size = -${Math.max(1, Math.floor(pragmas.cacheSizeKiB))};`);
  }
  if (pragmas.journalMode) {
    const row = db.prepare(`PRAGMA journal_mode = ${pragmas.journalMode};`).get();
    const actual = String(row?.journal_mode ?? Object.values(row ?? {})[0] ?? "").toLowerCase();
    if (actual !== pragmas.journalMode.toLowerCase()) {
      throw new Error(
        `OpenClaw policy requested journal_mode=${pragmas.journalMode} but SQLite kept ${actual || "unknown"}`,
      );
    }
  }
  if (pragmas.lockingMode) db.exec(`PRAGMA locking_mode = ${pragmas.lockingMode};`);
  if (pragmas.synchronous) db.exec(`PRAGMA synchronous = ${pragmas.synchronous};`);
}

/**
 * Drop-in synchronous factory for OpenClaw's DatabaseSync call sites.
 * Applies OpenClaw's filesystem policy and optional netvfs integration while
 * keeping the node:sqlite DatabaseSync method surface.
 */
export function openOpenClawDatabaseSync(path: string, options: OpenClawAdapterOptions = {}): SqliteDriver {
  const kind = options.storageKind ?? detectStorageKind(path);
  const pragmas = buildOpenClawPragmas(path, kind, options);
  const driverOptions: SqliteDriverOptions = { ...(options.driverOptions ?? {}) };
  if (options.netvfs) driverOptions.netvfs = options.netvfs;
  const db = new SqliteDriver(path, driverOptions);
  try {
    applyPragmasExec(db, pragmas);
  } catch (error) {
    db.close();
    throw error;
  }
  return db;
}

/**
 * Async single-writer group-commit factory for OpenClaw call sites that can
 * route writes through `db.write(tx => ...)` / `db.transaction(tx => ...)`.
 */
export function openOpenClawGroupCommitDatabase(
  path: string,
  options: OpenClawAdapterOptions = {},
): GroupCommitDatabase {
  const kind = options.storageKind ?? detectStorageKind(path);
  const pragmas = buildOpenClawPragmas(path, kind, options);
  const driverOptions: SqliteDriverOptions = { ...(options.driverOptions ?? {}) };
  if (options.netvfs) driverOptions.netvfs = options.netvfs;
  const groupOptions: GroupCommitOptions = {
    windowMs: options.windowMs,
    maxBatch: options.maxBatch,
    pragmas,
    driverOptions,
  };
  return new GroupCommitDatabase(path, groupOptions);
}

export type OpenClawSnapshotApplyAdapterOptions = Omit<OpenClawAdapterOptions, "driverOptions"> & {
  policy?: Partial<PolicyConfig>;
  leaseTtlMs?: number;
  leaseToken?: string;
  /** Durable SQLite snapshot path (default <durableDir>/snapshot.db); relative to durableDir. */
  durableDbPath?: SnapshotApplySyncOptions["durableDbPath"];
  /** Auto-close on process signals before exit; defaults to true for this drop-in adapter. */
  shutdownSignals?: SnapshotApplySyncOptions["shutdownSignals"];
  takeover?: boolean;
  /** Max time to wait for another pod's lease to expire before failing. */
  leaseWaitMs?: number;
  autoStart?: boolean;
  tickIntervalMs?: number;
  verifyRestore?: boolean;
  /** Force the local-hot snapshot-apply path when durableDir is a local POSIX filesystem. */
  fastLocalPath?: boolean;
  runtimeOps?: SnapshotApplySyncOptions["runtimeOps"];
  metrics?: boolean | SqliteMetrics | SqliteMetricsOptions;
  /** Max time unsynced incremental data may persist before writes fail with ERR_SYNC_STALE. */
  syncStallTimeoutMs?: number;
  /** Called once when the sync stall threshold is crossed. */
  onSyncError?: SnapshotApplySyncOptions["onSyncError"];
  driverOptions?: Partial<SqliteDriverOptions>;
};

/**
 * Drop-in synchronous SnapshotApply factory for OpenClaw's DatabaseSync call
 * sites. The hot DB stays local (WAL+NORMAL); committed WAL frames are applied
 * as page deltas to durableDir/snapshot.db and restored on cold start.
 */
export function openOpenClawSnapshotApplyDatabaseSync(
  localPath: string,
  durableDir: string,
  options: OpenClawSnapshotApplyAdapterOptions = {},
): SnapshotApplySyncDatabase {
  const kind = options.storageKind ?? detectStorageKind(localPath);
  if (kind === "unsupported") {
    resolveOpenClawJournalPolicy(kind, options);
  }
  return openSnapshotApplyDatabaseSync({
    localPath,
    durableDir,
    durableDbPath: options.durableDbPath,
    shutdownSignals: options.shutdownSignals ?? true,
    policy: options.policy,
    leaseTtlMs: options.leaseTtlMs,
    leaseToken: options.leaseToken,
    takeover: options.takeover,
    leaseWaitMs: options.leaseWaitMs,
    autoStart: options.autoStart,
    tickIntervalMs: options.tickIntervalMs,
    verifyRestore: options.verifyRestore,
    fastLocalPath: options.fastLocalPath,
    busyTimeoutMs: options.busyTimeoutMs,
    cacheSizeKiB: options.cacheSizeKiB,
    foreignKeys: options.foreignKeys,
    driverOptions: options.driverOptions,
    runtimeOps: options.runtimeOps,
    metrics: options.metrics,
    syncStallTimeoutMs: options.syncStallTimeoutMs,
    onSyncError: options.onSyncError,
  });
}
