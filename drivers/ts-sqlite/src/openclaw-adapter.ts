import fs from "node:fs";
import path from "node:path";
import { GroupCommitDatabase, type GroupCommitOptions, type GroupPragmas } from "./group-commit.ts";
import { SqliteDriver, type NetVfsOptions, type SqliteDriverOptions } from "./sqlite-driver.ts";
import {
  SnapshotApplySyncDatabase,
  openSnapshotApplyDatabaseSync,
  type SnapshotApplySyncOptions,
} from "./deltastream/snapshot-apply-sync.ts";
import type { PolicyConfig } from "./deltastream/types.ts";
import type { SqliteMetrics, SqliteMetricsOptions } from "./sqlite-metrics.ts";

export type StorageKind = "local" | "shared_network" | "unsupported";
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

const SSHFS_TYPES = new Set(["fuse.sshfs", "sshfs"]);
const NETWORK_TYPES = new Set([
  "nfs",
  "nfs4",
  "cifs",
  "smb3",
  "smb",
  "9p",
  "virtiofs",
  "ceph",
  "fuse.ceph",
  "glusterfs",
  "fuse.glusterfs",
  "davfs",
  "fuse.davfs",
  "webdav",
  "fuse.webdav",
]);

function decodeMountInfoPath(value: string): string {
  return value.replace(/\\([0-7]{3})/g, (_, oct: string) => String.fromCharCode(parseInt(oct, 8)));
}

function classifyFsType(fsType: string): StorageKind {
  const type = fsType.toLowerCase();
  if (SSHFS_TYPES.has(type) || type.startsWith("fuse.sshfs")) return "unsupported";
  if (NETWORK_TYPES.has(type) || type.startsWith("nfs") || type.startsWith("cifs")) return "shared_network";
  return "local";
}

function nearestExistingPath(target: string): string {
  let current = path.resolve(target);
  while (!fs.existsSync(current)) {
    const parent = path.dirname(current);
    if (parent === current) break;
    current = parent;
  }
  return current;
}

function detectViaMountInfo(target: string): StorageKind | undefined {
  if (process.platform !== "linux") return undefined;
  let mountInfo: string;
  try {
    mountInfo = fs.readFileSync("/proc/self/mountinfo", "utf8");
  } catch {
    return undefined;
  }
  const resolved = nearestExistingPath(target);
  let bestMatch = "";
  let bestType = "";
  for (const line of mountInfo.split("\n")) {
    if (!line.trim()) continue;
    const separator = line.indexOf(" - ");
    if (separator < 0) continue;
    const left = line.slice(0, separator).split(" ");
    const right = line.slice(separator + 3).split(" ");
    if (left.length < 6 || right.length < 1) continue;
    const mountPoint = decodeMountInfoPath(left[4]);
    const fsType = right[0];
    const matches =
      resolved === mountPoint ||
      (mountPoint === "/" && resolved.startsWith("/")) ||
      resolved.startsWith(mountPoint.endsWith("/") ? mountPoint : `${mountPoint}/`);
    if (matches && mountPoint.length >= bestMatch.length) {
      bestMatch = mountPoint;
      bestType = fsType;
    }
  }
  return bestType ? classifyFsType(bestType) : undefined;
}

function detectViaStatfs(target: string): StorageKind | undefined {
  const statfs = (fs as any).statfsSync;
  if (typeof statfs !== "function") return undefined;
  try {
    const info = statfs(nearestExistingPath(target));
    const type = Number(info.type) >>> 0;
    if (type === 0x6969) return "shared_network";
    if (type === 0x517b || type === 0xff534d42) return "shared_network";
    if (type === 0x65735546) return "local"; // FUSE cannot be classified reliably here
    return "local";
  } catch {
    return undefined;
  }
}

export function detectStorageKind(target: string): StorageKind {
  if (target === ":memory:" || target === "") return "local";
  return detectViaMountInfo(target) ?? detectViaStatfs(target) ?? "local";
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
  takeover?: boolean;
  autoStart?: boolean;
  tickIntervalMs?: number;
  verifyRestore?: boolean;
  runtimeOps?: SnapshotApplySyncOptions["runtimeOps"];
  metrics?: boolean | SqliteMetrics | SqliteMetricsOptions;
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
    policy: options.policy,
    leaseTtlMs: options.leaseTtlMs,
    leaseToken: options.leaseToken,
    takeover: options.takeover,
    autoStart: options.autoStart,
    tickIntervalMs: options.tickIntervalMs,
    verifyRestore: options.verifyRestore,
    busyTimeoutMs: options.busyTimeoutMs,
    cacheSizeKiB: options.cacheSizeKiB,
    foreignKeys: options.foreignKeys,
    driverOptions: options.driverOptions,
    runtimeOps: options.runtimeOps,
    metrics: options.metrics,
  });
}
