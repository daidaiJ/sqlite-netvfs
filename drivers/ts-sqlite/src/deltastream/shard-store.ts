/**
 * Remote shard/delta operations shared by the TS runtime and reference tests.
 *
 * - restoreDatabaseFromManifest: full restore (shards + ordered delta segments)
 *   used for small DBs / full-local mode or during migration.
 * - compactDeltaChain: fold deltas into only the affected base shards
 *   (unchanged shards stay content-addressed and are reused without upload).
 * - RemotePageStore/PageCache: a TS reference implementation of the sharded
 *   on-demand page fetch and bounded LRU cache that the C shardvfs extension
 *   mirrors on the hot path.
 */
import fs from "node:fs";
import path from "node:path";

import {
  atomicWriteFile,
  publishManifest,
  readShardFile,
  resolveDurablePath,
  writeShardFile,
  fsyncDir,
  pruneDurable,
} from "./durable.ts";
import type { DeltaEntry, Lease, Manifest, ShardRef } from "./types.ts";
import {
  decodeDeltaSegment,
  decodeShardFile,
  encodeShardFile,
  lookupDeltaPage,
  sha256Hex,
} from "./wal.ts";

export interface RestoreOptions {
  durableDir: string;
  manifest: Manifest;
  targetPath: string;
  verify?: boolean;
  /** Optional progress callback (bytes written). */
  onProgress?: (bytes: number) => void;
}

export interface RestoreResult {
  bytes: number;
  shards: number;
  deltas: number;
  deltaPages: number;
  elapsed_ms: number;
}

export function restoreDatabaseFromManifest(opts: RestoreOptions): RestoreResult {
  const t0 = performance.now();
  const { durableDir, manifest, targetPath } = opts;
  const verify = opts.verify !== false;
  const pageSize = manifest.page_size;
  fs.mkdirSync(path.dirname(targetPath), { recursive: true });
  const tmp = `${targetPath}.restore.${process.pid}.${Math.random().toString(16).slice(2)}`;
  let fd: number | null = null;
  let bytesWritten = 0;
  let deltaPages = 0;
  try {
    fd = fs.openSync(tmp, "w+", 0o644);
    fs.ftruncateSync(fd, manifest.db_size);

    // Base shards are placed at their page offsets.
    for (let i = 0; i < manifest.shards.length; i++) {
      const ref = manifest.shards[i];
      if (ref.pages <= 0) continue;
      const buf = readShardFile(durableDir, ref, { verify });
      const shard = decodeShardFile(buf, pageSize);
      const firstPgno = i * manifest.pages_per_shard + 1;
      if (shard.firstPgno !== firstPgno) {
        throw new Error(`shard ${i} first page ${shard.firstPgno} != ${firstPgno}`);
      }
      const offset = (firstPgno - 1) * pageSize;
      writeAll(fd, buf.subarray(32, 32 + shard.pageCount * pageSize), offset);
      bytesWritten += shard.pageCount * pageSize;
      opts.onProgress?.(bytesWritten);
    }

    // Replay delta segments in commit order. Each segment carries coalesced
    // latest page images for one or more commits, so applying pages directly is
    // equivalent to WAL replay for the committed state.
    for (const d of manifest.deltas) {
      const buf = fs.readFileSync(resolveDurablePath(durableDir, d.file));
      if (verify) {
        const got = sha256Hex(buf);
        if (got !== d.sha256) {
          throw new Error(`delta sha256 mismatch for ${d.file}: expected ${d.sha256}, got ${got}`);
        }
      }
      const delta = decodeDeltaSegment(buf, pageSize);
      for (const [pgno, page] of delta.pages) {
        writeAll(fd, page, (pgno - 1) * pageSize);
        bytesWritten += page.length;
      }
      deltaPages += delta.meta.pageCount;
      fs.ftruncateSync(fd, delta.meta.dbSize);
      opts.onProgress?.(bytesWritten);
    }

    fs.ftruncateSync(fd, manifest.db_size);
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = null;
    for (const suffix of ["-wal", "-shm", "-journal"]) {
      try {
        fs.unlinkSync(targetPath + suffix);
      } catch (e: any) {
        if (e?.code !== "ENOENT") throw e;
      }
    }
    fs.renameSync(tmp, targetPath);
    fsyncDir(path.dirname(targetPath));
    return {
      bytes: manifest.db_size,
      shards: manifest.shards.length,
      deltas: manifest.deltas.length,
      deltaPages,
      elapsed_ms: performance.now() - t0,
    };
  } catch (e) {
    if (fd !== null) {
      try {
        fs.closeSync(fd);
      } catch {
        // ignore
      }
    }
    try {
      fs.unlinkSync(tmp);
    } catch {
      // ignore
    }
    throw e;
  }
}

function writeAll(fd: number, buf: Buffer, position: number): void {
  let off = 0;
  while (off < buf.length) {
    const n = fs.writeSync(fd, buf, off, buf.length - off, position + off);
    if (n <= 0) throw new Error("short write");
    off += n;
  }
}

export interface CompactResult {
  revision: number;
  generation: number;
  affected_shards: number;
  written_shards: number;
  reused_shards: number;
  delta_pages: number;
  bytes_uploaded: number;
  elapsed_ms: number;
}

/**
 * Fold the manifest's delta chain into new base shards. Only shards touched by
 * delta pages (or whose page count changes) are rewritten; unaffected shards
 * stay referenced by content hash and are not re-uploaded.
 */
export function compactDeltaChain({
  durableDir,
  manifest,
  lease,
  verify = true,
}: {
  durableDir: string;
  manifest: Manifest;
  lease: Lease;
  verify?: boolean;
}): { manifest: Manifest; result: CompactResult } | null {
  if (manifest.deltas.length === 0) return null;
  const t0 = performance.now();
  let uploadedBytes = 0;
  const pageSize = manifest.page_size;
  const pps = manifest.pages_per_shard;
  const lastDelta = manifest.deltas[manifest.deltas.length - 1];
  const newDbSize = lastDelta.db_size;
  const newDbPages = Math.ceil(newDbSize / pageSize);
  const newShardCount = Math.ceil(newDbPages / pps);
  const oldShardCount = manifest.shards.length;

  const overlays = new Map<number, Map<number, Buffer>>();
  let deltaPages = 0;
  for (const d of manifest.deltas) {
    const buf = fs.readFileSync(resolveDurablePath(durableDir, d.file));
    if (verify) {
      const got = sha256Hex(buf);
      if (got !== d.sha256) throw new Error(`delta sha256 mismatch for ${d.file}`);
    }
    const delta = decodeDeltaSegment(buf, pageSize);
    deltaPages += delta.meta.pageCount;
    for (const [pgno, page] of delta.pages) {
      const shardIdx = Math.floor((pgno - 1) / pps);
      let m = overlays.get(shardIdx);
      if (!m) {
        m = new Map();
        overlays.set(shardIdx, m);
      }
      m.set(pgno, page);
    }
  }

  const affected = new Set<number>(overlays.keys());
  if (newShardCount > oldShardCount) {
    for (let i = oldShardCount; i < newShardCount; i++) affected.add(i);
  }
  if (newShardCount < oldShardCount) {
    for (let i = newShardCount; i < oldShardCount; i++) affected.add(i);
  }
  // If db_size changed and the last shard page count changed, rewrite it.
  for (const idx of [oldShardCount - 1, newShardCount - 1]) {
    if (idx >= 0) {
      const oldPages = idx < oldShardCount ? manifest.shards[idx].pages : 0;
      const newPages = idx < newShardCount ? Math.min(pps, newDbPages - idx * pps) : 0;
      if (oldPages !== newPages) affected.add(idx);
    }
  }

  const newShards: ShardRef[] = [];
  for (let i = 0; i < newShardCount; i++) {
    if (!affected.has(i) && i < oldShardCount && manifest.shards[i]) {
      newShards.push(manifest.shards[i]);
      continue;
    }
    if (i >= newShardCount) continue;
    const firstPgno = i * pps + 1;
    const pagesInShard = Math.max(0, Math.min(pps, newDbPages - i * pps));
    const pages: Buffer[] = new Array(pagesInShard);
    if (i < oldShardCount && manifest.shards[i]?.pages > 0) {
      const oldBuf = readShardFile(durableDir, manifest.shards[i], { verify });
      const oldShard = decodeShardFile(oldBuf, pageSize);
      for (let k = 0; k < pagesInShard; k++) {
        if (k < oldShard.pageCount) pages[k] = oldShard.pages[k];
      }
    }
    const ov = overlays.get(i);
    if (ov) {
      for (const [pgno, page] of ov) {
        const k = pgno - firstPgno;
        if (k >= 0 && k < pagesInShard) pages[k] = page;
      }
    }
    for (let k = 0; k < pagesInShard; k++) {
      if (!pages[k]) pages[k] = Buffer.alloc(pageSize);
    }
    const shardBuf = encodeShardFile(firstPgno, pageSize, pages);
    const written = writeShardFile(durableDir, shardBuf, pagesInShard);
    newShards[i] = {
      file: written.file,
      sha256: written.sha256,
      bytes: written.bytes,
      pages: written.pages,
    };
    if (!written.reused) uploadedBytes += written.bytes;
  }

  const newManifest: Manifest = {
    ...manifest,
    revision: manifest.revision + 1,
    generation: manifest.generation + 1,
    epoch: lease.epoch,
    created_at: new Date().toISOString(),
    page_size: pageSize,
    pages_per_shard: pps,
    db_size: newDbSize,
    shards: newShards,
    deltas: [],
    last_delta_seq: manifest.last_delta_seq,
    prev_revision: manifest.revision,
    prev_manifest: `manifests/rev-${String(manifest.revision).padStart(6, "0")}-e${manifest.epoch}.json`,
    writer: { token: lease.token, hostname: manifest.writer?.hostname || "", pid: process.pid },
  };
  publishManifest(durableDir, newManifest, lease);
  pruneDurable(durableDir, { keepRevisions: 2 });
  let affectedCount = 0;
  let reusedCount = 0;
  for (const i of affected) {
    if (i >= newShardCount) continue;
    affectedCount++;
    if (newShards[i] && manifest.shards[i] && newShards[i].sha256 === manifest.shards[i].sha256) reusedCount++;
  }
  return {
    manifest: newManifest,
    result: {
      revision: newManifest.revision,
      generation: newManifest.generation,
      affected_shards: affectedCount,
      written_shards: Math.max(0, affectedCount - reusedCount),
      reused_shards: reusedCount,
      delta_pages: deltaPages,
      bytes_uploaded: uploadedBytes,
      elapsed_ms: performance.now() - t0,
    },
  };
}

/**
 * Reference remote page resolver matching the C shardvfs lookup order:
 * newest delta first (binary search within each segment), then base shard.
 */
export class RemotePageStore {
  durableDir: string;
  manifest: Manifest;
  pageSize: number;
  private shardBuffers = new Map<number, Buffer[]>();
  private deltaBuffers = new Map<string, Buffer>();

  constructor(durableDir: string, manifest: Manifest) {
    this.durableDir = durableDir;
    this.manifest = manifest;
    this.pageSize = manifest.page_size;
  }

  get dbPages(): number {
    return Math.ceil(this.manifest.db_size / this.pageSize);
  }

  get shardCount(): number {
    return Math.max(this.manifest.shards.length, Math.ceil(this.dbPages / this.manifest.pages_per_shard));
  }

  readPage(pgno: number): Buffer | null {
    if (pgno < 1 || pgno > this.dbPages) return null;
    // Newest deltas first.
    for (let i = this.manifest.deltas.length - 1; i >= 0; i--) {
      const d = this.manifest.deltas[i];
      let buf = this.deltaBuffers.get(d.file);
      if (!buf) {
        buf = fs.readFileSync(resolveDurablePath(this.durableDir, d.file));
        if (sha256Hex(buf) !== d.sha256) throw new Error(`delta sha256 mismatch for ${d.file}`);
        this.deltaBuffers.set(d.file, buf);
      }
      const hit = lookupDeltaPage(buf, pgno, this.pageSize);
      if (hit) return hit;
    }
    const shardIdx = Math.floor((pgno - 1) / this.manifest.pages_per_shard);
    const ref = this.manifest.shards[shardIdx];
    if (!ref) return null;
    let pages = this.shardBuffers.get(shardIdx);
    if (!pages) {
      const buf = readShardFile(this.durableDir, ref, { verify: true });
      const shard = decodeShardFile(buf, this.pageSize);
      pages = shard.pages;
      this.shardBuffers.set(shardIdx, pages);
    }
    const offsetInShard = (pgno - 1) % this.manifest.pages_per_shard;
    const page = pages[offsetInShard];
    return page ? Buffer.from(page) : null;
  }

  /** Returns only page numbers actually fetched from a delta segment. */
  readPageWithSource(pgno: number): { page: Buffer | null; source: "delta" | "shard" | "missing" } {
    if (pgno < 1 || pgno > this.dbPages) return { page: null, source: "missing" };
    for (let i = this.manifest.deltas.length - 1; i >= 0; i--) {
      const d = this.manifest.deltas[i];
      let buf = this.deltaBuffers.get(d.file);
      if (!buf) {
        buf = fs.readFileSync(resolveDurablePath(this.durableDir, d.file));
        if (sha256Hex(buf) !== d.sha256) throw new Error(`delta sha256 mismatch for ${d.file}`);
        this.deltaBuffers.set(d.file, buf);
      }
      const hit = lookupDeltaPage(buf, pgno, this.pageSize);
      if (hit) return { page: hit, source: "delta" };
    }
    const shardIdx = Math.floor((pgno - 1) / this.manifest.pages_per_shard);
    const ref = this.manifest.shards[shardIdx];
    if (!ref) return { page: null, source: "missing" };
    let pages = this.shardBuffers.get(shardIdx);
    if (!pages) {
      const buf = readShardFile(this.durableDir, ref, { verify: true });
      const shard = decodeShardFile(buf, this.pageSize);
      pages = shard.pages;
      this.shardBuffers.set(shardIdx, pages);
    }
    const offsetInShard = (pgno - 1) % this.manifest.pages_per_shard;
    const page = pages[offsetInShard];
    return { page: page ? Buffer.from(page) : null, source: page ? "shard" : "missing" };
  }

  /** Fetch all pages of a shard (used for startup prefetch accounting). */
  readShard(shardIdx: number): { pgno: number; page: Buffer }[] {
    if (shardIdx < 0 || shardIdx >= this.shardCount) return [];
    const pps = this.manifest.pages_per_shard;
    const start = shardIdx * pps + 1;
    const end = Math.min(this.dbPages, start + pps - 1);
    const out: { pgno: number; page: Buffer }[] = [];
    for (let p = start; p <= end; p++) {
      const r = this.readPageWithSource(p);
      if (r.page) out.push({ pgno: p, page: r.page });
    }
    return out;
  }
}

export interface PageCacheStats {
  hits: number;
  misses: number;
  fetches: number;
  evictions: number;
  present_pages: number;
  cached_bytes: number;
  prefetched_shards: number;
  prefetched_pages: number;
}

/**
 * TS reference of the bounded page cache (the live SQLite path uses the C
 * shardvfs extension, which implements the same semantics). Useful for unit
 * tests and for verifying prefetch/eviction policy without Linux VFS support.
 */
export class BoundedPageCache {
  store: RemotePageStore;
  capacityBytes: number;
  pageSize: number;
  pages = new Map<number, { data: Buffer; dirty: boolean; accessed: number }>();
  tick = 0;
  stats: PageCacheStats = {
    hits: 0,
    misses: 0,
    fetches: 0,
    evictions: 0,
    present_pages: 0,
    cached_bytes: 0,
    prefetched_shards: 0,
    prefetched_pages: 0,
  };

  constructor(store: RemotePageStore, capacityBytes: number) {
    this.store = store;
    this.capacityBytes = capacityBytes;
    this.pageSize = store.pageSize;
  }

  get dbPages(): number {
    return this.store.dbPages;
  }

  getPage(pgno: number): Buffer | null {
    const entry = this.pages.get(pgno);
    if (entry) {
      entry.accessed = ++this.tick;
      this.stats.hits++;
      return entry.data;
    }
    this.stats.misses++;
    const page = this.store.readPage(pgno);
    if (!page) return null;
    this.stats.fetches++;
    this.pages.set(pgno, { data: page, dirty: false, accessed: ++this.tick });
    this.updateStats();
    this.enforceLimit();
    return page;
  }

  putPage(pgno: number, data: Buffer, dirty = true): void {
    if (data.length !== this.pageSize) throw new Error("bad page size");
    this.pages.set(pgno, { data, dirty, accessed: ++this.tick });
    this.updateStats();
    this.enforceLimit();
  }

  markAllClean(): number {
    let n = 0;
    for (const p of this.pages.values()) {
      if (p.dirty) {
        p.dirty = false;
        n++;
      }
    }
    return n;
  }

  prefetchShard(shardIdx: number): number {
    const items = this.store.readShard(shardIdx);
    for (const { pgno, page } of items) {
      this.pages.set(pgno, { data: page, dirty: false, accessed: ++this.tick });
    }
    this.stats.prefetched_shards++;
    this.stats.prefetched_pages += items.length;
    this.updateStats();
    this.enforceLimit();
    return items.length;
  }

  enforceLimit(): void {
    const limitPages = Math.max(1, Math.floor(this.capacityBytes / this.pageSize));
    while (this.pages.size > limitPages) {
      let victim: number | null = null;
      let oldest = Infinity;
      for (const [pgno, e] of this.pages) {
        if (e.dirty) continue;
        if (e.accessed < oldest) {
          oldest = e.accessed;
          victim = pgno;
        }
      }
      if (victim === null) break; // all dirty; runtime must flush/checkpoint
      this.pages.delete(victim);
      this.stats.evictions++;
    }
    this.updateStats();
  }

  private updateStats(): void {
    this.stats.present_pages = this.pages.size;
    this.stats.cached_bytes = this.pages.size * this.pageSize;
  }
}

// Keep a tiny helper exported for tests that want to force a delta record
// without re-encoding a full segment.
export function deltaEntriesBytes(entries: DeltaEntry[]): number {
  return entries.reduce((n, d) => n + d.bytes, 0);
}

// Re-export for tests needing atomic write semantics.
export { atomicWriteFile };
