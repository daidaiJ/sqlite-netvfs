/**
 * DeltaStreamDatabase: local hot SQLite + page-level delta streaming to a
 * shared durable directory (NFS PVC), replacing the periodic full-snapshot
 * sidecar of the local-hot pattern.
 *
 * Write path
 *   - SQLite runs locally in WAL+NORMAL with wal_autocheckpoint=0.
 *   - A streaming cursor parses committed WAL frames (checksum-validated, only
 *     up to the last commit frame), coalesces modified pages across commits
 *     ("incremental delta group commit"), encodes one DS delta segment and
 *     publishes it through an atomic manifest revision on the durable dir.
 *   - Delta uploads and group-commit batching are coupled to the local storage
 *     budget by the stats-table policy controller (metrics.ts).
 *   - When the delta chain grows past its thresholds, only the base shards
 *     touched by the chain are rewritten (content-addressed reuse for the rest).
 *
 * Read/startup path
 *   - Small DB or full mode: restore base shards + deltas into the local hot DB.
 *   - Large DB / sharded mode: do not download the whole DB. Write a catalog
 *     for the shardvfs C extension with a heat-driven prefetch shard list;
 *     shardvfs fetches missing pages on demand from base shards/deltas and
 *     keeps a bounded, admission-filtered local page cache.
 *   - Cold evictions are re-fetched from the PVC on demand: NFS reads are far
 *     cheaper than synchronous write commits, and the write path stays in the
 *     local hot DB.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { performance } from "node:perf_hooks";
import { DatabaseSync } from "node:sqlite";

import { GroupCommitDatabase, type GroupCommitStats } from "../group-commit.ts";
import { bootstrapExtension, type SqliteDriverOptions } from "../sqlite-driver.ts";
import {
  acquireLease,
  deltaRelPath,
  makeBaseManifest,
  manifestRelPath,
  maxRevision,
  pruneDurable,
  publishManifest,
  readHeat,
  readJsonFile,
  readLatestManifest,
  releaseLease,
  renewLease,
  verifyFence,
  writeCatalog,
  writeDeltaFile,
  writeHeat,
  writePolicySnapshot,
  writeShardFile,
} from "./durable.ts";
import {
  HotMetrics,
  loadMetricsState,
  openMetricsDb,
  recommendPolicy,
} from "./metrics.ts";
import {
  applyVirtualPlanToHeatMap,
  buildVirtualShardPlan,
  type VirtualPlan,
} from "./prefetch.ts";
import { compactDeltaChain, restoreDatabaseFromManifest } from "./shard-store.ts";
import {
  DEFAULT_POLICY,
  DELTA_HEADER_BYTES,
  CRC_BYTES,
  type DeltaStreamMode,
  type Lease,
  type Manifest,
  type PolicyConfig,
  type PolicyDecision,
  type ShardHeat,
} from "./types.ts";
import {
  captureWalChanges,
  emptyWalState,
  encodeDeltaSegment,
  encodeShardFile,
  type WalCaptureState,
} from "./wal.ts";
import {
  SyncWatchdog,
  type SyncHealthSnapshot,
  type SyncStaleError,
} from "./sync-watchdog.ts";
import { LeaseHeartbeat } from "./lease-heartbeat.ts";

export interface DeltaStreamOptions {
  /** Container-local hot DB path (tmpfs/emptyDir/local NVMe). */
  localPath: string;
  /** Shared durable directory on the NFS/PVC mount. */
  durableDir: string;
  /** auto: sharded when DB exceeds lazy threshold and shardvfs is provided. */
  mode?: DeltaStreamMode;
  /** Path to the compiled shardvfs C extension (required for sharded mode). */
  shardvfsSo?: string;
  policy?: Partial<PolicyConfig>;
  leaseTtlMs?: number;
  leaseToken?: string;
  takeover?: boolean;
  /** Background tick loop (default true; timer is unref'd). */
  autoStart?: boolean;
  tickIntervalMs?: number;
  /** Startup shard prefetch (sharded mode only; default true). */
  prefetch?: boolean;
  verifyRestore?: boolean;
  metricsDbPath?: string;
  busyTimeoutMs?: number;
  cacheSizeKiB?: number;
  foreignKeys?: boolean;
  driverOptions?: Partial<SqliteDriverOptions>;
  /** Force page size for brand-new stores before SQLite reports it. */
  pageSize?: number;
  /**
   * Max time (ms) local committed data may stay unsynced before write paths
   * fail with ERR_SYNC_STALE. Default 30000; 0 disables the stall watchdog.
   */
  syncStallTimeoutMs?: number;
  /** Called once when the sync stall threshold is crossed. */
  onSyncError?: (error: SyncStaleError, status: SyncHealthSnapshot) => void;
}

export interface LocalUsage {
  hotBytes: number;
  walBytes: number;
  stagedBytes: number;
  usedBytes: number;
  limitBytes: number;
  pressure: number;
  dbLogicalBytes: number;
}

export interface VfsStats {
  cached_pages?: number;
  cached_bytes?: number;
  dirty_pages?: number;
  dirty_bytes?: number;
  hits?: number;
  misses?: number;
  fetches?: number;
  prefetches?: number;
  prefetch_pages?: number;
  prefetch_shards?: number;
  prefetch_ms?: number;
  evictions?: number;
  evicted_bytes?: number;
  admission_rejected?: number;
  ghost_hits?: number;
  ghost_entries?: number;
  writes?: number;
  reads?: number;
  cache_limit_bytes?: number;
  [key: string]: unknown;
}

export interface RestoreInfo {
  mode: "full" | "fresh" | "sharded";
  source: "durable" | "local-import" | "empty";
  bytes: number;
  shards: number;
  deltas: number;
  delta_pages: number;
  elapsed_ms: number;
  prefetch_shards: number;
  prefetch_pages: number;
  prefetch_bytes: number;
  prefetch_ms: number;
}

function fileSize(p: string): number {
  try {
    return fs.statSync(p).size;
  } catch (e: any) {
    if (e?.code === "ENOENT") return 0;
    throw e;
  }
}

function fileAllocatedBytes(p: string): number {
  try {
    const st = fs.statSync(p);
    const blocks = (st as any).blocks;
    if (typeof blocks === "number" && blocks > 0) return blocks * 512;
    return st.size;
  } catch (e: any) {
    if (e?.code === "ENOENT") return 0;
    throw e;
  }
}

function unlinkQuiet(p: string): void {
  try {
    fs.unlinkSync(p);
  } catch (e: any) {
    if (e?.code !== "ENOENT") throw e;
  }
}

function estimatedDeltaBytes(pageCount: number, pageSize: number): number {
  if (pageCount === 0) return 0;
  return DELTA_HEADER_BYTES + pageCount * (4 + pageSize) + CRC_BYTES;
}

export class DeltaStreamDatabase {
  readonly localPath: string;
  readonly durableDir: string;
  readonly catalogPath: string;
  readonly walPath: string;
  readonly metricsDbPath: string;

  db!: GroupCommitDatabase;
  metrics!: HotMetrics;
  metricsDb!: DatabaseSync;
  lease!: Lease;
  currentManifest!: Manifest;
  mode: "full" | "sharded" = "full";
  usingVfs = false;
  pageSize = 4096;

  policy: PolicyConfig;
  virtualPlan: VirtualPlan | null = null;
  restoreInfo!: RestoreInfo;
  usage: LocalUsage = {
    hotBytes: 0,
    walBytes: 0,
    stagedBytes: 0,
    usedBytes: 0,
    limitBytes: 0,
    pressure: 0,
    dbLogicalBytes: 0,
  };

  vfsStats: VfsStats | null = null;
  backpressured = false;
  fenced = false;
  lastError: string | null = null;
  lastDecision: PolicyDecision | null = null;
  lastCheckpoint: any = null;

  statsCounter = {
    uploads: 0,
    deltaBytesUploaded: 0,
    deltaPagesUploaded: 0,
    capturedCommits: 0,
    walFramesCaptured: 0,
    checkpoints: 0,
    compactions: 0,
    compactedShardsWritten: 0,
    compactedShardsReused: 0,
    compactedBytesUploaded: 0,
    chainResets: 0,
    policyChanges: 0,
    admissionRejected: 0,
    ghostHits: 0,
  };

  private opts: DeltaStreamOptions;
  private readonly watchdog: SyncWatchdog;
  private heartbeat: LeaseHeartbeat | null = null;
  private timer: ReturnType<typeof setInterval> | null = null;
  private tickBusy = false;
  private closed = false;
  private closing = false;
  private lastLeaseRenewAt = 0;
  private leaseTtlMs: number;
  private shardvfsSo: string | null = null;
  private prefetchEnabled: boolean;
  private walState: WalCaptureState = emptyWalState();
  private stagedPages = new Map<number, Buffer>();
  private stagedCommits = 0;
  private stagedDbSize = 0;
  private stagedFirstCaptureAt = 0;
  private lastGroupStats: GroupCommitStats | null = null;
  private vfsHeatSeen = new Map<
    number,
    { accesses: number; reads: number; writes: number; fetches: number; cache_hits: number }
  >();
  private prefetchShardIds: number[] = [];
  private lastPolicyPersistAt = 0;

  constructor(opts: DeltaStreamOptions) {
    if (!opts || !opts.localPath) throw new Error("DeltaStreamDatabase requires localPath");
    if (!opts.durableDir) throw new Error("DeltaStreamDatabase requires durableDir");
    this.opts = opts;
    this.localPath = path.resolve(opts.localPath);
    this.durableDir = path.resolve(opts.durableDir);
    this.catalogPath = `${this.localPath}.dscatalog`;
    this.walPath = `${this.localPath}-wal`;
    this.metricsDbPath =
      opts.metricsDbPath ||
      path.join(path.dirname(this.localPath), `${path.basename(this.localPath)}.metrics.db`);
    this.leaseTtlMs = opts.leaseTtlMs ?? 10000;
    this.shardvfsSo = opts.shardvfsSo ? path.resolve(opts.shardvfsSo) : null;
    this.prefetchEnabled = opts.prefetch !== false;
    this.policy = { ...DEFAULT_POLICY, ...(opts.policy || {}) };
    this.watchdog = new SyncWatchdog({
      maxStalenessMs: opts.syncStallTimeoutMs,
      onSyncError: opts.onSyncError,
    });
  }

  static async open(opts: DeltaStreamOptions): Promise<DeltaStreamDatabase> {
    const instance = new DeltaStreamDatabase(opts);
    await instance.init();
    return instance;
  }

  get database(): GroupCommitDatabase {
    return this.db;
  }

  getManifest(): Manifest {
    return this.currentManifest;
  }

  async init(): Promise<void> {
    fs.mkdirSync(path.dirname(this.localPath), { recursive: true });
    fs.mkdirSync(this.durableDir, { recursive: true });
    if (this.shardvfsSo && !fs.existsSync(this.shardvfsSo)) {
      throw new Error(`shardvfsSo not found: ${this.shardvfsSo}`);
    }
    try {
      this.lease = acquireLease(this.durableDir, {
        token: this.opts.leaseToken,
        ttlMs: this.leaseTtlMs,
        takeover: !!this.opts.takeover,
      });
      this.lastLeaseRenewAt = Date.now();
      this.startLeaseHeartbeat();

      // Load policy overrides persisted from the previous run + explicit opts.
      let durablePolicy: Partial<PolicyConfig> | null = null;
      try {
        const snap = readJsonFile<{ policy?: Partial<PolicyConfig> }>(
          path.join(this.durableDir, "policy.json"),
        );
        if (snap?.policy) durablePolicy = snap.policy;
      } catch (e: any) {
        if (e?.code !== "ENOENT") throw e;
      }
      this.policy = {
        ...DEFAULT_POLICY,
        ...(durablePolicy || {}),
        ...(this.opts.policy || {}),
      };

      this.metricsDb = openMetricsDb(this.metricsDbPath);
      this.metrics = new HotMetrics({ maxSessions: 4096, maxShards: 65536, windowMs: 1000 });
      const loaded = loadMetricsState(this.metricsDb);
      for (const [id, s] of loaded.hotness) this.metrics.hotness.set(id, s);
      for (const [id, s] of loaded.shardHeat) this.metrics.shardHeat.set(id, s);

      // Merge durable heat snapshot (portable across pods) into local heat.
      try {
        const durableHeat = readHeat(this.durableDir);
        for (const [key, h] of Object.entries(durableHeat.shards)) {
          const id = Number(key);
          if (!Number.isFinite(id)) continue;
          const cur = this.metrics.shardHeat.get(id);
          if (!cur) {
            this.metrics.shardHeat.set(id, {
              ...h,
              preload_count: 0,
              preloaded_at_ms: 0,
              preloaded_used: h.preload_used || 0,
              tier: "cold",
            });
          } else {
            cur.accesses = Math.max(cur.accesses, h.accesses || 0);
            cur.reads = Math.max(cur.reads, h.reads || 0);
            cur.writes = Math.max(cur.writes, h.writes || 0);
            cur.fetches = Math.max(cur.fetches, h.fetches || 0);
            cur.cache_hits = Math.max(cur.cache_hits, h.cache_hits || 0);
            cur.last_access_ms = Math.max(cur.last_access_ms, h.last_access_ms || 0);
            cur.preload_used = Math.max(cur.preload_used || 0, h.preload_used || 0);
            cur.tier = cur.tier || "cold";
          }
        }
      } catch (e: any) {
        if (e?.code !== "ENOENT") throw e;
      }

      const latest = readLatestManifest(this.durableDir);
      if (!latest) {
        await this.bootstrapWithoutRemote();
      } else {
        this.currentManifest = latest.manifest;
        this.pageSize = latest.manifest.page_size || this.opts.pageSize || 4096;
        const requested = this.opts.mode || "auto";
        let chosen: "full" | "sharded";
        if (requested === "sharded") {
          if (!this.shardvfsSo) {
            throw new Error("sharded mode requires shardvfsSo (the shardvfs C extension)");
          }
          chosen = "sharded";
        } else if (requested === "full") {
          chosen = "full";
        } else {
          const largeDb =
            this.currentManifest.db_size > this.policy.lazy_threshold_bytes ||
            this.currentManifest.db_size > this.policy.local_storage_limit_bytes;
          chosen = this.shardvfsSo && largeDb ? "sharded" : "full";
        }
        if (chosen === "sharded") {
          this.bootstrapShardedCache();
        } else {
          this.bootstrapFullRestore();
        }
      }

      this.stagedDbSize = this.currentManifest.db_size;
      this.openDatabaseConnection();

      if (this.mode === "sharded") {
        this.refreshVfsObservability(true);
        this.restoreInfo.elapsed_ms = performance.now() - this.openStartedAt;
        this.restoreInfo.prefetch_ms = this.vfsStats?.prefetch_ms || 0;
        this.restoreInfo.prefetch_pages = this.vfsStats?.prefetch_pages || 0;
        this.restoreInfo.prefetch_shards = this.vfsStats?.prefetch_shards || 0;
        this.restoreInfo.prefetch_bytes =
          this.prefetchShardIds.reduce((n, id) => {
            const ref = this.currentManifest.shards[id];
            return n + (ref ? ref.bytes : 0);
          }, 0) || this.vfsStats?.cached_bytes || 0;
        this.metrics.recordRestore(this.restoreInfo.elapsed_ms, this.restoreInfo.prefetch_bytes);
        for (const id of this.prefetchShardIds) {
          const ref = this.currentManifest.shards[id];
          if (ref) this.metrics.recordPreloadShard(id, ref.bytes, Date.now());
        }
      }

      this.updateLocalUsage();
      this.syncGroupCommitMetrics();
      this.lastGroupStats = this.db.stats();

      if (this.opts.autoStart !== false) this.start();
    } catch (e) {
      try {
        if (this.metricsDb) this.metricsDb.close();
      } catch {
        // ignore
      }
      try {
        if (this.db) await this.db.close().catch(() => undefined);
      } catch {
        // ignore
      }
      try {
        const leaseSafe = this.stopLeaseHeartbeat();
        if (this.lease && leaseSafe) releaseLease(this.durableDir, this.lease);
      } catch {
        // best-effort cleanup
      }
      throw e;
    }
  }

  private openStartedAt = 0;

  private async bootstrapWithoutRemote(): Promise<void> {
    const now = Date.now();
    const pageSize = this.opts.pageSize || 4096;
    this.pageSize = pageSize;
    let manifest: Manifest | null = null;
    if (fs.existsSync(this.localPath) && fs.statSync(this.localPath).size > 0) {
      manifest = this.importLocalBase(pageSize);
    } else {
      manifest = makeBaseManifest(this.lease, pageSize, this.policy.pages_per_shard, maxRevision(this.durableDir) + 1);
      publishManifest(this.durableDir, manifest, this.lease);
      this.restoreInfo = {
        mode: "fresh",
        source: "empty",
        bytes: 0,
        shards: 0,
        deltas: 0,
        delta_pages: 0,
        elapsed_ms: 0,
        prefetch_shards: 0,
        prefetch_pages: 0,
        prefetch_bytes: 0,
        prefetch_ms: 0,
      };
    }
    this.currentManifest = manifest;
    this.pageSize = manifest.page_size || pageSize;
    this.mode = "full";
    this.prefetchShardIds = [];
    this.virtualPlan = buildVirtualShardPlan({
      manifest: this.currentManifest,
      heat: this.metrics.shardHeat,
      policy: this.policy,
      pageSize: this.pageSize,
    });
    // A fresh/imported local DB already exists; restore_info already set for
    // import. For a brand-new empty DB, SQLite creates the file on open.
    void now;
  }

  private importLocalBase(pageSizeHint: number): Manifest {
    const db = new DatabaseSync(this.localPath);
    let pageSize = pageSizeHint;
    try {
      db.exec("PRAGMA busy_timeout=5000");
      db.prepare("PRAGMA wal_checkpoint(TRUNCATE)").get();
      const row = db.prepare("PRAGMA page_size").get() as any;
      const ps = Number(row?.page_size ?? Object.values(row ?? {})[0] ?? pageSizeHint);
      if (ps >= 512) pageSize = ps;
    } finally {
      db.close();
    }
    const size = fs.statSync(this.localPath).size;
    const pps = this.policy.pages_per_shard;
    const totalPages = Math.ceil(size / pageSize);
    const shards = [];
    const fd = fs.openSync(this.localPath, "r");
    try {
      for (let s = 0; s * pps < totalPages; s++) {
        const first = s * pps + 1;
        const count = Math.min(pps, totalPages - s * pps);
        const pages: Buffer[] = [];
        for (let k = 0; k < count; k++) {
          const buf = Buffer.alloc(pageSize);
          const pgno = first + k;
          const pos = (pgno - 1) * pageSize;
          const n = fs.readSync(fd, buf, 0, pageSize, pos);
          if (n < pageSize) buf.fill(0, n);
          pages.push(buf);
        }
        const shardBuf = encodeShardFile(first, pageSize, pages);
        const ref = writeShardFile(this.durableDir, shardBuf, count);
        shards.push({ file: ref.file, sha256: ref.sha256, bytes: ref.bytes, pages: ref.pages });
      }
    } finally {
      fs.closeSync(fd);
    }
    const manifest: Manifest = {
      schema: 1,
      kind: "deltastream-manifest",
      revision: maxRevision(this.durableDir) + 1,
      generation: 1,
      epoch: this.lease.epoch,
      created_at: new Date().toISOString(),
      page_size: pageSize,
      pages_per_shard: pps,
      db_size: size,
      shards,
      deltas: [],
      last_delta_seq: 0,
      prev_revision: null,
      prev_manifest: null,
      writer: { token: this.lease.token, hostname: os.hostname(), pid: process.pid },
    };
    publishManifest(this.durableDir, manifest, this.lease);
    this.restoreInfo = {
      mode: "full",
      source: "local-import",
      bytes: size,
      shards: shards.length,
      deltas: 0,
      delta_pages: 0,
      elapsed_ms: 0,
      prefetch_shards: 0,
      prefetch_pages: 0,
      prefetch_bytes: 0,
      prefetch_ms: 0,
    };
    return manifest;
  }

  private bootstrapFullRestore(): void {
    this.mode = "full";
    this.usingVfs = false;
    this.prefetchShardIds = [];
    const res = restoreDatabaseFromManifest({
      durableDir: this.durableDir,
      manifest: this.currentManifest,
      targetPath: this.localPath,
      verify: this.opts.verifyRestore !== false,
    });
    this.restoreInfo = {
      mode: "full",
      source: "durable",
      bytes: res.bytes,
      shards: res.shards,
      deltas: res.deltas,
      delta_pages: res.deltaPages,
      elapsed_ms: res.elapsed_ms,
      prefetch_shards: res.shards,
      prefetch_pages: Math.ceil(res.bytes / this.currentManifest.page_size),
      prefetch_bytes: res.bytes,
      prefetch_ms: 0,
    };
    this.metrics.recordRestore(res.elapsed_ms, res.bytes);
    this.virtualPlan = buildVirtualShardPlan({
      manifest: this.currentManifest,
      heat: this.metrics.shardHeat,
      policy: this.policy,
      pageSize: this.currentManifest.page_size,
    });
    applyVirtualPlanToHeatMap(this.metrics.shardHeat, this.virtualPlan);
  }

  private bootstrapShardedCache(): void {
    if (!this.shardvfsSo) throw new Error("sharded mode requires shardvfsSo");
    this.mode = "sharded";
    this.usingVfs = true;
    // The local cache file is disposable; remote durable is the source of truth.
    for (const suffix of ["", "-wal", "-shm", "-journal"]) unlinkQuiet(this.localPath + suffix);
    unlinkQuiet(this.catalogPath);

    const pageSize = this.currentManifest.page_size || this.pageSize;
    this.pageSize = pageSize;
    this.virtualPlan = buildVirtualShardPlan({
      manifest: this.currentManifest,
      heat: this.metrics.shardHeat,
      policy: this.policy,
      pageSize,
    });
    applyVirtualPlanToHeatMap(this.metrics.shardHeat, this.virtualPlan);
    this.prefetchShardIds = this.prefetchEnabled
      ? this.virtualPlan.prefetch_shards.map((p) => p.shard)
      : [];
    const cacheLimit = Math.max(
      pageSize * 4,
      Math.min(this.policy.cache_high_water_bytes, this.policy.local_storage_limit_bytes || this.policy.cache_high_water_bytes),
    );
    writeCatalog(this.catalogPath, {
      durableDir: this.durableDir,
      manifest: this.currentManifest,
      pageSize,
      pagesPerShard: this.currentManifest.pages_per_shard,
      cacheLimitBytes: cacheLimit,
      prefetchBudgetBytes: this.policy.prefetch_budget_bytes,
      prefetchShards: this.prefetchShardIds,
      hotShards: this.virtualPlan?.hot_shards ?? [],
    });
    bootstrapExtension(this.shardvfsSo);
    this.openStartedAt = performance.now();
    this.restoreInfo = {
      mode: "sharded",
      source: "durable",
      bytes: 0,
      shards: 0,
      deltas: 0,
      delta_pages: 0,
      elapsed_ms: 0,
      prefetch_shards: 0,
      prefetch_pages: 0,
      prefetch_bytes: 0,
      prefetch_ms: 0,
    };
  }

  private openDatabaseConnection(): void {
    const driverOptions: SqliteDriverOptions = {
      ...(this.opts.driverOptions || {}),
    };
    if (this.mode === "sharded") {
      driverOptions.vfs = "shardvfs";
      driverOptions.allowExtension = true;
      driverOptions.extensionPaths = this.shardvfsSo
        ? [this.shardvfsSo, ...(this.opts.driverOptions?.extensionPaths || [])]
        : this.opts.driverOptions?.extensionPaths;
    }
    this.db = new GroupCommitDatabase(this.localPath, {
      windowMs: this.policy.group_commit_window_ms,
      maxBatch: this.policy.group_commit_max_batch,
      pragmas: {
        journalMode: "WAL",
        synchronous: "NORMAL",
        busyTimeoutMs: this.opts.busyTimeoutMs ?? 30000,
        tempStore: "MEMORY",
        cacheSizeKiB: this.opts.cacheSizeKiB ?? 16384,
        foreignKeys: this.opts.foreignKeys ?? true,
        extra: ["PRAGMA wal_autocheckpoint = 0;"],
      },
      driverOptions,
    });
  }

  // -------------------------------------------------------------------------
  // WAL capture and delta publication

  private hasStaged(): boolean {
    return this.stagedPages.size > 0 || this.stagedDbSize !== this.currentManifest.db_size;
  }

  private stagedEstimatedBytes(): number {
    return estimatedDeltaBytes(this.stagedPages.size, this.pageSize);
  }

  private captureOnce(): boolean {
    if (this.closed || this.fencingCheckNeeded()) return false;
    const remainingPages = Math.max(1, this.policy.max_delta_pages - this.stagedPages.size);
    const res = captureWalChanges(this.walPath, this.walState, {
      maxPages: remainingPages,
      maxBytes: this.policy.max_delta_bytes,
    });
    this.walState = res.state;
    if (res.chainReset) this.statsCounter.chainResets++;
    if (res.pages.size === 0 && res.dbSizeBytes === 0 && res.commits === 0) return false;
    if (this.stagedFirstCaptureAt === 0) this.stagedFirstCaptureAt = Date.now();
    for (const [pgno, page] of res.pages) this.stagedPages.set(pgno, page);
    this.stagedCommits += res.commits;
    if (res.dbSizeBytes > 0) this.stagedDbSize = res.dbSizeBytes;
    this.statsCounter.capturedCommits += res.commits;
    this.statsCounter.walFramesCaptured += res.frames;
    return true;
  }

  private fencingCheckNeeded(): boolean {
    return this.fenced;
  }

  private startLeaseHeartbeat(): void {
    this.heartbeat = new LeaseHeartbeat({
      durableDir: this.durableDir,
      lease: this.lease,
      ttlMs: this.leaseTtlMs,
      onLost: (reason) => {
        this.fenced = true;
        const err: any = new Error(`lease lost: ${reason}`);
        err.code = "ERR_FENCED";
        err.reason = reason;
        this.lastError = `${err.code}: ${err.message}`;
        this.watchdog.noteFailure(err);
      },
      onRenewed: (expiresAtMs) => {
        this.lastLeaseRenewAt = Date.now();
        if (this.lease) this.lease.expires_at_ms = expiresAtMs;
      },
    });
    if (!this.heartbeat.start()) {
      this.heartbeat = null;
    }
  }

  private stopLeaseHeartbeat(): boolean {
    if (!this.heartbeat) return true;
    const stopped = this.heartbeat.stop();
    if (!stopped) {
      this.lastError = "lease heartbeat did not stop in time; skipping owner.json release";
    }
    return stopped;
  }

  private assertLeaseForWrite(): void {
    if (this.fenced) {
      const err: any = new Error("writer is fenced");
      err.code = "ERR_FENCED";
      err.reason = "fenced";
      throw err;
    }
    if (this.heartbeat?.lost()) {
      const reason = this.heartbeat.lostReason();
      this.fenced = true;
      const err: any = new Error(`lease lost: ${reason}`);
      err.code = "ERR_FENCED";
      err.reason = reason;
      throw err;
    }
    this.renewLeaseIfNeeded();
  }

  private renewLeaseIfNeeded(force = false): void {
    if (!this.lease) return;
    if (this.heartbeat?.lost()) {
      const reason = this.heartbeat.lostReason();
      this.fenced = true;
      const err = new Error(`lease lost: ${reason}`);
      (err as any).code = "ERR_FENCED";
      (err as any).reason = reason;
      throw err;
    }
    const now = Date.now();
    if (!force && now - this.lastLeaseRenewAt < Math.max(200, Math.floor(this.leaseTtlMs / 3))) return;
    const res = renewLease(this.durableDir, this.lease, this.leaseTtlMs);
    if (!res.ok) {
      this.fenced = true;
      const err = new Error(`lease lost: ${res.reason}`);
      (err as any).code = "ERR_FENCED";
      (err as any).reason = res.reason;
      throw err;
    }
    this.lastLeaseRenewAt = now;
  }

  private uploadStaged(): boolean {
    if (!this.hasStaged()) return false;
    this.renewLeaseIfNeeded(true);
    const t0 = performance.now();
    const now = Date.now();
    const pendingBytesBefore = this.stagedEstimatedBytes();
    const lagMs = this.stagedFirstCaptureAt ? now - this.stagedFirstCaptureAt : 0;
    const buf = encodeDeltaSegment(this.pageSize, this.stagedDbSize, this.stagedPages);
    const seq = this.currentManifest.last_delta_seq + 1;
    const entry = writeDeltaFile(this.durableDir, this.lease.epoch, seq, buf, {
      pages: this.stagedPages.size,
      commits: this.stagedCommits,
      db_size: this.stagedDbSize,
    });
    const prevRev = this.currentManifest.revision;
    const next: Manifest = {
      ...this.currentManifest,
      revision: prevRev + 1,
      epoch: this.lease.epoch,
      created_at: new Date().toISOString(),
      db_size: this.stagedDbSize,
      deltas: [...this.currentManifest.deltas, entry],
      last_delta_seq: seq,
      prev_revision: prevRev,
      prev_manifest: manifestRelPath(prevRev, this.currentManifest.epoch),
      writer: { token: this.lease.token, hostname: os.hostname(), pid: process.pid },
    };
    publishManifest(this.durableDir, next, this.lease);
    this.currentManifest = next;

    const elapsed = performance.now() - t0;
    this.statsCounter.uploads++;
    this.statsCounter.deltaBytesUploaded += buf.length;
    this.statsCounter.deltaPagesUploaded += this.stagedPages.size;
    this.metrics.recordDeltaFlush(elapsed, buf.length, next.deltas.length);
    this.metrics.recordWalLag(lagMs, this.stagedEstimatedBytes(), pendingBytesBefore, 1);

    if (!this.usingVfs) {
      // Without a VFS page-access counter, derive write heat from delta pages.
      const pps = Math.max(1, next.pages_per_shard || this.policy.pages_per_shard);
      const touched = new Map<number, number>();
      for (const pgno of this.stagedPages.keys()) {
        const shard = Math.floor((pgno - 1) / pps);
        touched.set(shard, (touched.get(shard) || 0) + 1);
      }
      for (const [shard, n] of touched) {
        this.metrics.recordShardAccess(shard, {
          writes: n,
          accesses: n,
          bytes: n * this.pageSize,
          now,
        });
      }
    }

    this.stagedPages = new Map();
    this.stagedCommits = 0;
    this.stagedFirstCaptureAt = 0;
    this.stagedDbSize = next.db_size;

    if (this.usingVfs) {
      this.updateCatalogAndRefresh();
    }
    return true;
  }

  /** Synchronously capture all WAL commits and upload them as bounded deltas. */
  private flushWALSync(forceUpload = true): number {
    let uploaded = 0;
    for (let rounds = 0; rounds < 100000; rounds++) {
      const stagedBytes = this.stagedEstimatedBytes();
      if (
        this.stagedPages.size >= this.policy.max_delta_pages ||
        stagedBytes >= this.policy.max_delta_bytes
      ) {
        if (this.uploadStaged()) uploaded++;
        continue;
      }
      const progressed = this.captureOnce();
      if (!progressed) break;
      const afterBytes = this.stagedEstimatedBytes();
      if (
        this.stagedPages.size >= this.policy.max_delta_pages ||
        afterBytes >= this.policy.max_delta_bytes
      ) {
        if (this.uploadStaged()) uploaded++;
      }
    }
    if (forceUpload && this.hasStaged()) {
      if (this.uploadStaged()) uploaded++;
    }
    return uploaded;
  }

  async flush(): Promise<void> {
    if (this.closed || this.closing) return;
    try {
      await this.db.flush();
      this.syncGroupCommitMetrics();
      this.flushWALSync(true);
      this.updateLocalUsage();
      if (!this.hasStaged()) this.watchdog.noteSuccess();
      else this.watchdog.notePending();
      this.watchdog.check();
    } catch (e) {
      this.watchdog.noteFailure(e);
      throw e;
    }
  }

  // -------------------------------------------------------------------------
  // Local usage, VFS observability, policy and maintenance

  private localUsageNow(): LocalUsage {
    const walBytes = fileSize(this.walPath);
    const stagedBytes = this.stagedEstimatedBytes();
    let hotBytes: number;
    if (this.usingVfs) {
      hotBytes = Number(this.vfsStats?.cached_bytes || 0);
    } else {
      hotBytes = fileAllocatedBytes(this.localPath);
    }
    const usedBytes = hotBytes + walBytes + stagedBytes;
    const limitBytes = this.policy.local_storage_limit_bytes;
    return {
      hotBytes,
      walBytes,
      stagedBytes,
      usedBytes,
      limitBytes,
      pressure: limitBytes > 0 ? usedBytes / limitBytes : 0,
      dbLogicalBytes: this.currentManifest.db_size,
    };
  }

  private updateLocalUsage(): void {
    this.usage = this.localUsageNow();
    this.metrics.setLocalUsage(this.usage.usedBytes, this.usage.limitBytes);
    this.metrics.setDbBytes(this.currentManifest.db_size);
    this.metrics.setRssBytes(process.memoryUsage().rss);
    this.metrics.recordWalLag(0, this.usage.walBytes, this.usage.stagedBytes, this.hasStaged() ? 1 : 0);
  }

  private syncGroupCommitMetrics(): void {
    if (!this.db) return;
    const gs = this.db.stats();
    const prev = this.lastGroupStats;
    if (prev) {
      const dBatches = gs.batches - prev.batches;
      const dTotal = gs.batchLatencyMsTotal - prev.batchLatencyMsTotal;
      if (dBatches > 0 && dTotal >= 0) {
        const mean = dTotal / dBatches;
        const samples = Math.min(dBatches, 32);
        for (let i = 0; i < samples; i++) this.metrics.recordCommit(mean);
      }
    }
    this.lastGroupStats = gs;
  }

  private sqlJson(sql: string, ...params: any[]): any | null {
    if (!this.db) return null;
    try {
      const row = this.db.driver.prepare(sql).get(...params) as any;
      if (!row) return null;
      const value = Object.values(row)[0];
      return typeof value === "string" ? JSON.parse(value) : value;
    } catch (e: any) {
      if (
        e?.message &&
        (e.message.includes("no such function") || e.message.includes("dsvfs_"))
      ) {
        return null;
      }
      throw e;
    }
  }

  private refreshVfsObservability(initial = false): void {
    if (!this.usingVfs) return;
    const stats = this.sqlJson("SELECT dsvfs_stats() AS s");
    if (stats) {
      this.vfsStats = stats;
      if (initial) {
        this.statsCounter.admissionRejected += Number(stats.admission_rejected || 0);
        this.statsCounter.ghostHits += Number(stats.ghost_hits || 0);
      } else {
        this.statsCounter.admissionRejected = Number(stats.admission_rejected || 0);
        this.statsCounter.ghostHits = Number(stats.ghost_hits || 0);
      }
    }
    const heat = this.sqlJson("SELECT dsvfs_heat() AS h");
    if (heat && typeof heat === "object") {
      this.metrics.mergeVfsShardHeat(heat, this.vfsHeatSeen);
    }
  }

  private setVfsCacheLimit(bytes: number): void {
    if (!this.usingVfs) return;
    this.sqlJson("SELECT dsvfs_set_cache_limit(?) AS r", Math.max(0, Math.floor(bytes)));
  }

  private trimVfsCache(bytes: number): number {
    if (!this.usingVfs) return 0;
    const r = this.sqlJson("SELECT dsvfs_trim(?) AS r", Math.max(0, Math.floor(bytes)));
    return Number(r || 0);
  }

  private updateCatalogAndRefresh(): void {
    if (!this.usingVfs) return;
    const cacheLimit = Math.max(
      this.pageSize * 4,
      Math.min(
        this.policy.cache_high_water_bytes,
        this.policy.local_storage_limit_bytes || this.policy.cache_high_water_bytes,
      ),
    );
    writeCatalog(this.catalogPath, {
      durableDir: this.durableDir,
      manifest: this.currentManifest,
      pageSize: this.pageSize,
      pagesPerShard: this.currentManifest.pages_per_shard,
      cacheLimitBytes: cacheLimit,
      prefetchBudgetBytes: this.policy.prefetch_budget_bytes,
      prefetchShards: this.prefetchShardIds,
      hotShards: this.virtualPlan?.hot_shards ?? [],
    });
    this.sqlJson("SELECT dsvfs_refresh() AS r");
    this.setVfsCacheLimit(cacheLimit);
  }

  private rebuildVirtualPlan(now = Date.now()): VirtualPlan {
    const heatMap = new Map<number, ShardHeat>();
    for (const [id, h] of this.metrics.shardHeat) heatMap.set(id, h);
    const plan = buildVirtualShardPlan({
      manifest: this.currentManifest,
      heat: heatMap,
      policy: this.policy,
      now,
      pageSize: this.pageSize,
    });
    applyVirtualPlanToHeatMap(this.metrics.shardHeat, plan);
    this.virtualPlan = plan;
    return plan;
  }

  private shouldCompact(): boolean {
    const deltas = this.currentManifest.deltas;
    if (deltas.length === 0) return false;
    if (deltas.length >= this.policy.compact_delta_count) return true;
    const bytes = deltas.reduce((n, d) => n + d.bytes, 0);
    return bytes >= this.policy.compact_delta_bytes;
  }

  /** Flush WAL deltas, then checkpoint+TRUNCATE locally and mark cache pages clean. */
  async checkpoint(): Promise<void> {
    if (this.closed || this.closing) return;
    await this.flush();
    await this.checkpointAndClean();
    this.updateLocalUsage();
  }

  async compact(): Promise<any | null> {
    if (this.closed || this.closing) return null;
    // Make sure all captured/pending WAL is uploaded so the delta chain is
    // complete before folding it into base shards.
    await this.flush();
    if (this.currentManifest.deltas.length === 0) return null;
    const res = compactDeltaChain({
      durableDir: this.durableDir,
      manifest: this.currentManifest,
      lease: this.lease,
      verify: this.opts.verifyRestore !== false,
    });
    if (!res) return null;
    this.currentManifest = res.manifest;
    this.statsCounter.compactions++;
    this.statsCounter.compactedShardsWritten += res.result.written_shards;
    this.statsCounter.compactedShardsReused += res.result.reused_shards;
    this.statsCounter.compactedBytesUploaded += res.result.bytes_uploaded;
    this.metrics.recordCompaction(
      res.result.elapsed_ms,
      res.result.written_shards + res.result.reused_shards,
    );
    this.rebuildVirtualPlan();
    if (this.usingVfs) {
      this.prefetchShardIds = this.virtualPlan
        ? this.virtualPlan.prefetch_shards.map((p) => p.shard)
        : [];
      this.updateCatalogAndRefresh();
    }
    this.updateLocalUsage();
    return res.result;
  }

  private async checkpointAndClean(): Promise<void> {
    let row: any = null;
    const t0 = performance.now();
    await this.db.exclusive(() => {
      // Drain WAL commits into durable deltas first; only then checkpoint so
      // every page written to the local main DB is already durable remotely.
      this.flushWALSync(true);
      row = this.db.driver.prepare("PRAGMA wal_checkpoint(TRUNCATE)").get();
      if (this.usingVfs) {
        this.db.driver.prepare("SELECT dsvfs_mark_clean() AS n").get();
      }
    });
    this.lastCheckpoint = row;
    this.statsCounter.checkpoints++;
    this.walState = emptyWalState();
    void t0;
  }

  private async handleLocalPressure(decision?: PolicyDecision): Promise<void> {
    this.updateLocalUsage();
    await this.flush();
    // Checkpoint when WAL is a meaningful part of the budget or a policy
    // action requested it (this is where group-commit flushing and the local
    // size cap are coupled).
    const high = this.policy.local_high_water_ratio;
    if (
      this.policy.local_storage_limit_bytes > 0 &&
      this.usage.pressure >= high &&
      (this.usage.walBytes > 0 || decision?.actions.checkpointNow)
    ) {
      await this.checkpointAndClean();
    } else if (decision?.actions.checkpointNow) {
      await this.checkpointAndClean();
    }
    if (this.usingVfs) {
      const lowCap = Math.max(
        this.pageSize * 4,
        Math.floor(this.policy.local_storage_limit_bytes * this.policy.local_low_water_ratio),
      );
      const cap = Math.min(this.policy.cache_high_water_bytes, lowCap);
      this.setVfsCacheLimit(cap);
      if (decision?.actions.trimCache || this.usage.pressure >= high) this.trimVfsCache(cap);
      this.refreshVfsObservability();
    }
    if (this.shouldCompact() || decision?.actions.compactNow) {
      await this.compact();
      if (this.usingVfs) this.refreshVfsObservability();
    }
    this.updateLocalUsage();
    if (this.usage.pressure <= this.policy.local_low_water_ratio) this.backpressured = false;
    else if (this.usage.pressure >= 0.95) this.backpressured = true;
  }

  private async processPolicyWindow(): Promise<PolicyDecision | null> {
    this.syncGroupCommitMetrics();
    this.updateLocalUsage();
    this.refreshVfsObservability();
    const row = this.metrics.rollWindow();
    const decision = recommendPolicy(this.policy, row);
    this.lastDecision = decision;
    this.policy = decision.policy;
    if (decision.changes.length > 0) this.statsCounter.policyChanges += decision.changes.length;

    this.db.updateBatching({
      windowMs: this.policy.group_commit_window_ms,
      maxBatch: this.policy.group_commit_max_batch,
    });
    if (this.usingVfs) {
      const cap = Math.max(
        this.pageSize * 4,
        Math.min(this.policy.cache_high_water_bytes, this.policy.local_storage_limit_bytes),
      );
      this.setVfsCacheLimit(cap);
      if (decision.actions.trimCache) this.trimVfsCache(cap);
    }
    const plan = this.rebuildVirtualPlan();
    const reason =
      decision.changes.length > 0
        ? decision.changes.map((c) => `${c.key}: ${c.reason}`).join("; ")
        : "steady";
    try {
      this.metrics.flushToDb(this.metricsDb, row, this.policy, reason, plan);
    } catch (e: any) {
      this.lastError = `metrics flush: ${e.message}`;
    }
    const now = Date.now();
    if (decision.changes.length > 0 || now - this.lastPolicyPersistAt > 60_000) {
      try {
        writePolicySnapshot(this.durableDir, this.policy, reason);
        this.lastPolicyPersistAt = now;
      } catch (e: any) {
        this.lastError = `policy persist: ${e.message}`;
      }
    }
    await this.handleLocalPressure(decision);
    return decision;
  }

  /** Public hook for tests / manual control: roll a metrics window now. */
  async applyPolicyNow(): Promise<PolicyDecision | null> {
    return this.processPolicyWindow();
  }

  private persistHeatSnapshot(): void {
    const shards: Record<string, ShardHeat> = {};
    for (const [id, h] of this.metrics.shardHeat) {
      shards[String(id)] = {
        accesses: h.accesses,
        reads: h.reads,
        writes: h.writes,
        fetches: h.fetches,
        cache_hits: h.cache_hits,
        bytes: h.bytes,
        last_access_ms: h.last_access_ms,
        prefetched: h.prefetched,
        preload_used: h.preload_used,
      };
    }
    try {
      writeHeat(this.durableDir, {
        schema: 1,
        updated_at_ms: Date.now(),
        shards,
      });
    } catch (e: any) {
      this.lastError = `heat persist: ${e.message}`;
    }
  }

  async tick(): Promise<void> {
    if (this.closed || this.closing || this.tickBusy) return;
    this.tickBusy = true;
    try {
      if (this.fenced) {
        this.watchdog.check();
        return;
      }
      this.renewLeaseIfNeeded();
      const now = Date.now();
      let drained = false;
      for (let i = 0; i < 16; i++) {
        if (
          this.stagedPages.size >= this.policy.max_delta_pages ||
          this.stagedEstimatedBytes() >= this.policy.max_delta_bytes
        ) {
          break;
        }
        if (!this.captureOnce()) {
          drained = true;
          break;
        }
      }
      if (this.hasStaged()) {
        const elapsed = this.stagedFirstCaptureAt ? now - this.stagedFirstCaptureAt : 0;
        const bytes = this.stagedEstimatedBytes();
        const pressure =
          this.policy.local_storage_limit_bytes > 0
            ? this.localUsageNow().usedBytes / this.policy.local_storage_limit_bytes
            : 0;
        if (
          bytes >= this.policy.max_delta_bytes ||
          this.stagedPages.size >= this.policy.max_delta_pages ||
          elapsed >= this.policy.delta_flush_interval_ms ||
          pressure >= this.policy.local_high_water_ratio
        ) {
          this.uploadStaged();
        }
      }
      this.refreshVfsObservability();
      this.updateLocalUsage();
      this.syncGroupCommitMetrics();

      if (Date.now() - this.metrics.windowStart >= this.metrics.windowMs) {
        await this.processPolicyWindow();
      }
      if (this.backpressured) {
        await this.handleLocalPressure();
      }
      if (this.shouldCompact()) {
        await this.compact();
      }
      if (drained && !this.hasStaged()) this.watchdog.noteSuccess();
      else if (this.hasStaged()) this.watchdog.notePending();
      this.watchdog.check();
    } catch (e: any) {
      this.lastError = `${e?.code || e?.name || "Error"}: ${e?.message || e}`;
      this.watchdog.noteFailure(e);
      if (e?.code === "ERR_FENCED") {
        this.fenced = true;
        if (this.timer) {
          clearInterval(this.timer);
          this.timer = null;
        }
        return;
      }
      throw e;
    } finally {
      this.tickBusy = false;
    }
  }

  start(): void {
    if (this.timer || this.closed) return;
    const interval = Math.max(5, this.opts.tickIntervalMs ?? 20);
    this.timer = setInterval(() => {
      void this.tick().catch((e: any) => {
        this.lastError = `${e?.code || e?.name || "Error"}: ${e?.message || e}`;
      });
    }, interval);
    (this.timer as any).unref?.();
  }

  stop(): void {
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  // -------------------------------------------------------------------------
  // Public workload/metrics hooks

  /** Write through the single-writer group-commit queue with budget backpressure. */
  async write<T>(fn: (tx: any) => T): Promise<T> {
    if (this.closed || this.closing) throw new Error("DeltaStreamDatabase is closed");
    this.assertLeaseForWrite();
    this.watchdog.assertHealthy();
    if (this.backpressured) {
      await this.drainLocalPressure();
    }
    const res = await this.db.write(fn);
    this.watchdog.notePending();
    return res;
  }

  async read<T>(fn: (tx: any) => T): Promise<T> {
    return this.db.read(fn);
  }

  private async drainLocalPressure(): Promise<void> {
    await this.handleLocalPressure();
    await this.flush();
    if (this.usage.pressure >= 0.95) {
      const err = new Error(
        `local storage budget exhausted (used=${this.usage.usedBytes} limit=${this.usage.limitBytes}, ` +
          `mode=${this.mode}). Use sharded mode with a bounded local cache for large databases.`,
      );
      (err as any).code = "ERR_LOCAL_STORAGE_LIMIT";
      throw err;
    }
    this.backpressured = false;
  }

  recordSessionOpen(id: string, opts: { bytes?: number; ms?: number; cacheHit?: boolean } = {}): void {
    this.metrics.recordSessionOpen(id, opts);
  }

  recordRead(ms: number): void {
    this.metrics.recordRead(ms);
  }

  /** Simulate/report a read-back fill from remote (updates cache miss counters). */
  recordShardAccess(
    shardId: number,
    opts: { reads?: number; writes?: number; fetches?: number; cacheHits?: number; bytes?: number } = {},
  ): void {
    this.metrics.recordShardAccess(shardId, opts);
  }

  /** Incremental sync health (stall watchdog state). */
  syncStatus(): SyncHealthSnapshot {
    return this.watchdog.status();
  }

  /** Throw ERR_SYNC_STALE when incremental syncing has stalled past the threshold. */
  assertSyncHealthy(): void {
    this.watchdog.assertHealthy();
  }

  stats(): any {
    const deltas = this.currentManifest?.deltas || [];
    const deltaBytes = deltas.reduce((n, d) => n + d.bytes, 0);
    const gs = this.db ? this.db.stats() : null;
    return {
      mode: this.mode,
      usingVfs: this.usingVfs,
      localPath: this.localPath,
      durableDir: this.durableDir,
      pageSize: this.pageSize,
      dbSize: this.currentManifest?.db_size || 0,
      revision: this.currentManifest?.revision || 0,
      generation: this.currentManifest?.generation || 0,
      shards: this.currentManifest?.shards?.length || 0,
      deltaCount: deltas.length,
      deltaBytes,
      lastDeltaSeq: this.currentManifest?.last_delta_seq || 0,
      restore: this.restoreInfo,
      usage: this.usage,
      backpressured: this.backpressured,
      fenced: this.fenced,
      lastError: this.lastError,
      sync: this.watchdog.status(),
      policy: this.policy,
      virtualPlan: this.virtualPlan
        ? {
            total_shards: this.virtualPlan.total_shards,
            hot_shards: this.virtualPlan.hot_shards.length,
            cold_shards: this.virtualPlan.cold_shards.length,
            prefetch_shards: this.virtualPlan.prefetch_shards.map((p) => p.shard),
            prefetch_bytes: this.virtualPlan.prefetch_bytes,
            hot_bytes: this.virtualPlan.hot_bytes,
            cold_bytes: this.virtualPlan.cold_bytes,
          }
        : null,
      vfs: this.vfsStats,
      groupCommit: gs
        ? {
            windowMs: this.db.windowMs,
            maxBatch: this.db.maxBatch,
            batches: gs.batches,
            commits: gs.commits,
            ops: gs.ops,
            maxBatchObserved: gs.maxBatchObserved,
            avgBatchSize: gs.avgBatchSize,
            batchLatencyMsMean: gs.batchLatencyMsMean,
            batchLatencyMsMax: gs.batchLatencyMsMax,
          }
        : null,
      counters: { ...this.statsCounter },
      lastCheckpoint: this.lastCheckpoint,
      lastDecision: this.lastDecision
        ? {
            pressure: this.lastDecision.pressure,
            changes: this.lastDecision.changes,
            actions: this.lastDecision.actions,
          }
        : null,
      pid: process.pid,
    };
  }

  async close(): Promise<void> {
    if (this.closed || this.closing) return;
    this.closing = true;
    this.stop();
    try {
      if (this.db) {
        await this.db.flush();
        this.syncGroupCommitMetrics();
        this.flushWALSync(true);
        if (!this.hasStaged()) this.watchdog.noteSuccess();
        if (this.usingVfs) {
          await this.db.exclusive(() => {
            try {
              this.db.driver.prepare("SELECT dsvfs_mark_clean() AS n").get();
            } catch {
              // best effort on shutdown
            }
          });
          this.refreshVfsObservability();
        }
        this.updateLocalUsage();
        if (this.metricsDb) {
          try {
            const row = this.metrics.rollWindow();
            const plan = this.rebuildVirtualPlan();
            this.metrics.flushToDb(this.metricsDb, row, this.policy, "close", plan);
          } catch (e: any) {
            this.lastError = `metrics close flush: ${e.message}`;
          }
        }
        this.persistHeatSnapshot();
        try {
          writePolicySnapshot(this.durableDir, this.policy, "close");
        } catch (e: any) {
          this.lastError = `policy close persist: ${e.message}`;
        }
        await this.db.close();
      }
      try {
        pruneDurable(this.durableDir, { keepRevisions: this.policy.retain_revisions });
      } catch {
        // best effort
      }
    } finally {
      try {
        if (this.metricsDb) this.metricsDb.close();
      } catch {
        // ignore
      }
      try {
        const leaseSafe = this.stopLeaseHeartbeat();
        if (this.lease && leaseSafe) releaseLease(this.durableDir, this.lease);
      } catch {
        // ignore
      }
      this.closed = true;
      this.closing = false;
    }
  }
}

export async function openDeltaStreamDatabase(
  opts: DeltaStreamOptions,
): Promise<DeltaStreamDatabase> {
  return DeltaStreamDatabase.open(opts);
}

// Re-exported for callers that build a catalog themselves.
export { deltaRelPath, verifyFence };
