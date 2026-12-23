/**
 * Durable-store primitives for deltastream on a shared directory (NFS PVC).
 *
 * Every published file is written through a temporary name, fsync'd, renamed,
 * and the parent directory fsync'd. SQLite itself never runs against this
 * directory: only closed, verified files are copied/published here, which
 * keeps NFS locks, silly-rename cleanup and mmap WAL semantics off the shared
 * filesystem.
 */
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import {
  DELTASTREAM_MANIFEST_KIND,
  DELTASTREAM_SCHEMA,
  type DeltaEntry,
  type LatestPointer,
  type Lease,
  type Manifest,
  type PolicyConfig,
  type ShardHeat,
  type ShardRef,
} from "./types.ts";
import { sha256Hex } from "./wal.ts";

export function pad(n: number, width = 6): string {
  return String(n).padStart(width, "0");
}

export function fsyncDir(dir: string): void {
  let fd: number | undefined;
  try {
    fd = fs.openSync(dir, "r");
    fs.fsyncSync(fd);
  } catch (e: any) {
    // Some filesystems reject fsync on directories; surface only real surprises.
    if (e?.code !== "EINVAL" && e?.code !== "EISDIR" && e?.code !== "EPERM") throw e;
  } finally {
    if (fd !== undefined) fs.closeSync(fd);
  }
}

export function atomicWriteFile(dest: string, data: Buffer | string, { fsync = true } = {}): void {
  const dir = path.dirname(dest);
  fs.mkdirSync(dir, { recursive: true });
  const tmp = `${dest}.tmp.${process.pid}.${crypto.randomBytes(4).toString("hex")}`;
  const fd = fs.openSync(tmp, "w", 0o644);
  try {
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    let off = 0;
    while (off < buf.length) off += fs.writeSync(fd, buf, off, buf.length - off);
    if (fsync) fs.fsyncSync(fd);
  } catch (e) {
    try {
      fs.closeSync(fd);
    } catch {
      // ignore close failure while unwinding
    }
    try {
      fs.unlinkSync(tmp);
    } catch {
      // ignore cleanup failure
    }
    throw e;
  }
  fs.closeSync(fd);
  fs.renameSync(tmp, dest);
  if (fsync) fsyncDir(dir);
}

export function sha256File(file: string): string {
  const hash = crypto.createHash("sha256");
  const fd = fs.openSync(file, "r");
  const buf = Buffer.allocUnsafe(1024 * 1024);
  try {
    while (true) {
      const n = fs.readSync(fd, buf, 0, buf.length, null);
      if (n <= 0) break;
      hash.update(buf.subarray(0, n));
    }
  } finally {
    fs.closeSync(fd);
  }
  return hash.digest("hex");
}

export function readJsonFile<T = any>(file: string): T {
  return JSON.parse(fs.readFileSync(file, "utf8")) as T;
}

export function resolveDurablePath(durableDir: string, rel: string): string {
  const root = path.resolve(durableDir);
  const full = path.resolve(root, rel);
  if (full !== root && !full.startsWith(root + path.sep)) {
    throw new Error(`path escapes durable dir: ${rel}`);
  }
  return full;
}

// ---------------------------------------------------------------------------
// Leases and fencing (single writer per durable store)

export function ownerFile(durableDir: string): string {
  return path.join(durableDir, "owner.json");
}

export function readOwner(durableDir: string): Lease | null {
  try {
    const owner = readJsonFile<Partial<Lease>>(ownerFile(durableDir));
    if (
      !owner ||
      typeof owner !== "object" ||
      typeof owner.token !== "string" ||
      typeof owner.epoch !== "number" ||
      !Number.isFinite(owner.epoch) ||
      typeof owner.expires_at_ms !== "number" ||
      !Number.isFinite(owner.expires_at_ms)
    ) {
      return null;
    }
    return owner as Lease;
  } catch (e: any) {
    if (e?.code === "ENOENT" || e instanceof SyntaxError) return null;
    throw e;
  }
}

interface ProcessDomain {
  hostname: string;
  boot_id?: string;
  pid_ns?: string;
}

let cachedProcessDomain: ProcessDomain | undefined;

function readProcessDomain(): ProcessDomain {
  if (cachedProcessDomain) return cachedProcessDomain;
  const domain: ProcessDomain = { hostname: os.hostname() };
  if (process.platform === "linux") {
    try {
      const bootId = fs.readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim();
      if (bootId) domain.boot_id = bootId;
    } catch {
      // best effort
    }
    try {
      domain.pid_ns = fs.readlinkSync("/proc/self/ns/pid");
    } catch {
      // best effort
    }
  }
  cachedProcessDomain = domain;
  return domain;
}

function sameProcessDomain(owner: Lease, domain: ProcessDomain): boolean {
  if (!owner.hostname || owner.hostname !== domain.hostname) return false;
  if (domain.boot_id || owner.boot_id) {
    if (!owner.boot_id || owner.boot_id !== domain.boot_id) return false;
  }
  if (domain.pid_ns || owner.pid_ns) {
    if (!owner.pid_ns || owner.pid_ns !== domain.pid_ns) return false;
  }
  return true;
}

function isProcessAlive(pid: number): boolean {
  if (!Number.isInteger(pid) || pid <= 0) return false;
  try {
    process.kill(pid, 0);
    return true;
  } catch (e: any) {
    return e?.code === "EPERM";
  }
}

function sleepSync(ms: number): void {
  if (ms <= 0) return;
  const signal = new Int32Array(new SharedArrayBuffer(4));
  Atomics.wait(signal, 0, 0, ms);
}

function leaseHeldError(owner: Lease): Error {
  const err = new Error(
    `durable replica is leased by ${owner.hostname || "?"} pid=${owner.pid} token=${owner.token}`,
  );
  (err as any).code = "ERR_LEASE_HELD";
  return err;
}

export function maxEpoch(durableDir: string): number {
  let max = 0;
  for (const dirName of ["leases", "manifests"]) {
    const p = path.join(durableDir, dirName);
    let names: string[] = [];
    try {
      names = fs.readdirSync(p);
    } catch (e: any) {
      if (e?.code !== "ENOENT") throw e;
    }
    for (const name of names) {
      let m = /^claim-(\d+)$/.exec(name);
      if (m) max = Math.max(max, Number(m[1]));
      m = /^rev-\d+-e(\d+)\.json$/.exec(name);
      if (m) max = Math.max(max, Number(m[1]));
      m = /^manifest-\d+-epoch-(\d+)\.json$/.exec(name);
      if (m) max = Math.max(max, Number(m[1]));
    }
  }
  const owner = readOwner(durableDir);
  if (owner && Number.isFinite(owner.epoch)) max = Math.max(max, owner.epoch);
  return max;
}

export function maxRevision(durableDir: string): number {
  let max = 0;
  const dir = path.join(durableDir, "manifests");
  let names: string[] = [];
  try {
    names = fs.readdirSync(dir);
  } catch (e: any) {
    if (e?.code !== "ENOENT") throw e;
  }
  for (const name of names) {
    const m = /^rev-(\d+)-e\d+\.json$/.exec(name);
    if (m) max = Math.max(max, Number(m[1]));
  }
  try {
    const latest = readJsonFile<LatestPointer>(path.join(durableDir, "LATEST"));
    max = Math.max(max, Number(latest.revision) || 0);
  } catch {
    // no LATEST yet
  }
  return max;
}

export function acquireLease(
  durableDir: string,
  {
    token,
    ttlMs = 10000,
    takeover = false,
    now,
    force = false,
    waitMs = 0,
    retryMs,
  }: {
    token?: string;
    ttlMs?: number;
    takeover?: boolean;
    now?: number;
    force?: boolean;
    waitMs?: number;
    retryMs?: number;
  } = {},
): Lease {
  fs.mkdirSync(path.join(durableDir, "leases"), { recursive: true });
  const myToken = token || crypto.randomUUID();
  const domain = readProcessDomain();
  const deadline = now === undefined ? Date.now() + Math.max(0, waitMs) : 0;
  const pollMs = Math.max(5, Math.floor(retryMs ?? Math.min(100, Math.max(10, Math.floor(ttlMs / 10)))));

  for (;;) {
    const currentNow = now ?? Date.now();
    const owner = readOwner(durableDir);
    if (owner && owner.token !== myToken && owner.expires_at_ms > currentNow && !takeover && !force) {
      let reclaim = false;
      if (sameProcessDomain(owner, domain)) {
        if (isProcessAlive(owner.pid)) throw leaseHeldError(owner);
        // Same host + boot + PID namespace and the PID is gone: the old
        // process crashed or was killed without releasing its lease.
        reclaim = true;
      }
      if (!reclaim) {
        if (now === undefined && waitMs > 0) {
          const remaining = deadline - Date.now();
          if (remaining <= 0) throw leaseHeldError(owner);
          const untilExpiry = owner.expires_at_ms - Date.now();
          const sleepFor = Math.max(1, Math.min(remaining, Math.max(pollMs, untilExpiry + 5)));
          sleepSync(sleepFor);
          continue;
        }
        throw leaseHeldError(owner);
      }
    }

    for (let attempt = 0; attempt < 64; attempt++) {
      const epoch = maxEpoch(durableDir) + 1;
      const claim = path.join(durableDir, "leases", `claim-${epoch}`);
      let fd: number;
      try {
        fd = fs.openSync(claim, "wx", 0o644);
      } catch (e: any) {
        if (e?.code === "EEXIST") continue;
        throw e;
      }
      try {
        fs.writeSync(fd, `${myToken}\n`);
        fs.fsyncSync(fd);
      } finally {
        fs.closeSync(fd);
      }
      const acquiredAt = now ?? Date.now();
      const lease: Lease = {
        token: myToken,
        epoch,
        hostname: domain.hostname,
        pid: process.pid,
        ...(domain.boot_id ? { boot_id: domain.boot_id } : {}),
        ...(domain.pid_ns ? { pid_ns: domain.pid_ns } : {}),
        acquired_at_ms: acquiredAt,
        expires_at_ms: acquiredAt + ttlMs,
        ttl_ms: ttlMs,
      };
      atomicWriteFile(ownerFile(durableDir), JSON.stringify(lease, null, 2) + "\n");
      const verify = readOwner(durableDir);
      if (verify && verify.token === myToken && verify.epoch === epoch) return lease;
      // A concurrent process overwrote owner.json; retry at a new epoch.
    }
    const err = new Error("could not acquire durable lease after 64 attempts");
    (err as any).code = "ERR_LEASE_RACE";
    throw err;
  }
}

export function verifyFence(
  durableDir: string,
  lease: Lease,
  now = Date.now(),
): { ok: boolean; reason?: string; owner?: Lease } {
  const owner = readOwner(durableDir);
  if (!owner) return { ok: false, reason: "owner_missing" };
  if (owner.token !== lease.token || owner.epoch !== lease.epoch) {
    return { ok: false, reason: "owner_changed", owner };
  }
  if (owner.expires_at_ms <= now) return { ok: false, reason: "lease_expired", owner };
  return { ok: true, owner };
}

export function renewLease(
  durableDir: string,
  lease: Lease,
  ttlMs: number,
  now = Date.now(),
): { ok: boolean; reason?: string; owner?: Lease } {
  const chk = verifyFence(durableDir, lease, now);
  if (!chk.ok) return { ok: false, reason: chk.reason };
  const next: Lease = {
    ...(chk.owner as Lease),
    expires_at_ms: now + (ttlMs || chk.owner?.ttl_ms || lease.ttl_ms),
    ttl_ms: ttlMs || chk.owner?.ttl_ms || lease.ttl_ms,
  };
  atomicWriteFile(ownerFile(durableDir), JSON.stringify(next, null, 2) + "\n");
  lease.expires_at_ms = next.expires_at_ms;
  return { ok: true, owner: next };
}

export function releaseLease(durableDir: string, lease: Lease): void {
  const owner = readOwner(durableDir);
  if (owner && owner.token === lease.token && owner.epoch === lease.epoch) {
    try {
      fs.unlinkSync(ownerFile(durableDir));
      fsyncDir(durableDir);
    } catch (e: any) {
      if (e?.code !== "ENOENT") throw e;
    }
  }
}

// ---------------------------------------------------------------------------
// Manifests

export function manifestRelPath(revision: number, epoch: number): string {
  return `manifests/rev-${pad(revision)}-e${epoch}.json`;
}

export function makeBaseManifest(
  lease: Lease,
  pageSize: number,
  pagesPerShard: number,
  revision: number,
): Manifest {
  return {
    schema: DELTASTREAM_SCHEMA,
    kind: DELTASTREAM_MANIFEST_KIND,
    revision,
    generation: 0,
    epoch: lease.epoch,
    created_at: new Date().toISOString(),
    page_size: pageSize,
    pages_per_shard: pagesPerShard,
    db_size: 0,
    shards: [],
    deltas: [],
    last_delta_seq: 0,
    prev_revision: null,
    prev_manifest: null,
    writer: { token: lease.token, hostname: os.hostname(), pid: process.pid },
  };
}

export function readLatestManifest(durableDir: string): {
  pointer: LatestPointer;
  manifest: Manifest;
  manifestSha256: string;
} | null {
  const latestPath = path.join(durableDir, "LATEST");
  let pointer: LatestPointer;
  try {
    pointer = readJsonFile<LatestPointer>(latestPath);
  } catch (e: any) {
    if (e?.code === "ENOENT") return null;
    throw e;
  }
  const manifestAbs = resolveDurablePath(durableDir, pointer.manifest);
  const bytes = fs.readFileSync(manifestAbs);
  const calc = sha256Hex(bytes);
  if (calc !== pointer.sha256) {
    const err = new Error(`LATEST manifest sha256 mismatch for ${pointer.manifest}`);
    (err as any).code = "ERR_MANIFEST_SHA";
    throw err;
  }
  const manifest = JSON.parse(bytes.toString("utf8")) as Manifest;
  if (manifest.revision !== pointer.revision || manifest.epoch !== pointer.epoch) {
    const err = new Error("LATEST pointer revision/epoch does not match manifest");
    (err as any).code = "ERR_MANIFEST_POINTER";
    throw err;
  }
  return { pointer, manifest, manifestSha256: calc };
}

export function publishManifest(
  durableDir: string,
  manifest: Manifest,
  lease: Lease,
  { verifyLease = true } = {},
): { pointer: LatestPointer; manifestSha256: string } {
  if (verifyLease) {
    const fence = verifyFence(durableDir, lease);
    if (!fence.ok) {
      const err = new Error(`writer is fenced before manifest commit: ${fence.reason}`);
      (err as any).code = "ERR_FENCED";
      (err as any).reason = fence.reason;
      throw err;
    }
  }
  const rel = manifestRelPath(manifest.revision, manifest.epoch);
  const bytes = Buffer.from(JSON.stringify(manifest, null, 2) + "\n");
  atomicWriteFile(resolveDurablePath(durableDir, rel), bytes);
  const manifestSha = sha256Hex(bytes);
  const pointer: LatestPointer = {
    schema: DELTASTREAM_SCHEMA,
    revision: manifest.revision,
    epoch: manifest.epoch,
    manifest: rel,
    sha256: manifestSha,
    committed_at: new Date().toISOString(),
  };
  // LATEST rename is the commit point.
  atomicWriteFile(path.join(durableDir, "LATEST"), JSON.stringify(pointer, null, 2) + "\n");
  return { pointer, manifestSha256: manifestSha };
}

// ---------------------------------------------------------------------------
// Shards and deltas

export function shardRelPath(sha256: string): string {
  return `shards/s-${sha256}.bin`;
}

export function writeShardFile(
  durableDir: string,
  buf: Buffer,
  pages: number,
): ShardRef & { reused: boolean } {
  const sha256 = sha256Hex(buf);
  const rel = shardRelPath(sha256);
  const abs = resolveDurablePath(durableDir, rel);
  if (fs.existsSync(abs)) {
    const st = fs.statSync(abs);
    if (st.size !== buf.length) {
      throw new Error(`content-addressed shard collision for ${rel}`);
    }
    return { file: rel, sha256, bytes: buf.length, pages, reused: true };
  }
  atomicWriteFile(abs, buf);
  return { file: rel, sha256, bytes: buf.length, pages, reused: false };
}

export function readShardFile(
  durableDir: string,
  ref: Pick<ShardRef, "file" | "sha256">,
  { verify = true } = {},
): Buffer {
  const buf = fs.readFileSync(resolveDurablePath(durableDir, ref.file));
  if (verify) {
    const got = sha256Hex(buf);
    if (got !== ref.sha256) {
      const err = new Error(`shard sha256 mismatch for ${ref.file}: expected ${ref.sha256}, got ${got}`);
      (err as any).code = "ERR_SHARD_SHA";
      throw err;
    }
  }
  return buf;
}

export function deltaRelPath(epoch: number, seq: number): string {
  return `deltas/e${epoch}/d-${pad(seq, 10)}.bin`;
}

export function writeDeltaFile(
  durableDir: string,
  epoch: number,
  seq: number,
  buf: Buffer,
  meta: { pages: number; commits: number; db_size: number },
): DeltaEntry {
  const rel = deltaRelPath(epoch, seq);
  const abs = resolveDurablePath(durableDir, rel);
  if (fs.existsSync(abs)) {
    const err = new Error(`delta sequence ${seq} already exists at ${rel}`);
    (err as any).code = "ERR_DELTA_EXISTS";
    throw err;
  }
  const sha256 = sha256Hex(buf);
  atomicWriteFile(abs, buf);
  return {
    seq,
    epoch,
    file: rel,
    sha256,
    bytes: buf.length,
    pages: meta.pages,
    commits: meta.commits,
    db_size: meta.db_size,
  };
}

// ---------------------------------------------------------------------------
// Garbage collection: keep newest revisions and only files they reference.

export function pruneDurable(
  durableDir: string,
  { keepRevisions = 2 } = {},
): { manifests: number; shards: number; deltas: number; bytes: number } {
  const manifestsDir = path.join(durableDir, "manifests");
  const removed = { manifests: 0, shards: 0, deltas: 0, bytes: 0 };
  const unlinkCounted = (file: string): boolean => {
    try {
      const st = fs.statSync(file);
      fs.unlinkSync(file);
      removed.bytes += st.size;
      return true;
    } catch (e: any) {
      if (e?.code === "ENOENT") return false;
      throw e;
    }
  };

  let names: string[] = [];
  try {
    names = fs.readdirSync(manifestsDir);
  } catch (e: any) {
    if (e?.code !== "ENOENT") throw e;
  }
  const entries: Array<{ name: string; revision: number; manifest: Manifest | null }> = [];
  for (const name of names) {
    const m = /^rev-(\d+)-e\d+\.json$/.exec(name);
    if (!m) continue;
    let manifest: Manifest | null = null;
    try {
      manifest = readJsonFile<Manifest>(path.join(manifestsDir, name));
    } catch {
      // Corrupt old manifest is simply eligible for deletion.
    }
    entries.push({ name, revision: Number(m[1]), manifest });
  }
  entries.sort((a, b) => b.revision - a.revision);
  let latestRev = -1;
  try {
    latestRev = Number(readJsonFile<LatestPointer>(path.join(durableDir, "LATEST")).revision) || -1;
  } catch {
    // no LATEST
  }
  const keep = new Set<string>();
  for (const e of entries) {
    if (keep.size < Math.max(1, keepRevisions) || e.revision === latestRev) keep.add(e.name);
  }
  const keepShards = new Set<string>();
  const keepDeltas = new Set<string>();
  for (const e of entries) {
    if (!keep.has(e.name) || !e.manifest) continue;
    for (const s of e.manifest.shards) keepShards.add(s.file);
    for (const d of e.manifest.deltas) keepDeltas.add(d.file);
  }
  for (const e of entries) {
    if (keep.has(e.name)) continue;
    if (unlinkCounted(path.join(manifestsDir, e.name))) removed.manifests++;
  }
  const shardsDir = path.join(durableDir, "shards");
  let shardNames: string[] = [];
  try {
    shardNames = fs.readdirSync(shardsDir);
  } catch (e: any) {
    if (e?.code !== "ENOENT") throw e;
  }
  for (const n of shardNames) {
    if (!/^s-[0-9a-f]+\.bin$/.test(n)) continue;
    if (keepShards.has(`shards/${n}`)) continue;
    if (unlinkCounted(path.join(shardsDir, n))) removed.shards++;
  }
  const deltasRoot = path.join(durableDir, "deltas");
  let epochDirs: string[] = [];
  try {
    epochDirs = fs.readdirSync(deltasRoot);
  } catch (e: any) {
    if (e?.code !== "ENOENT") throw e;
  }
  for (const dirName of epochDirs) {
    if (!/^e\d+$/.test(dirName)) continue;
    const dir = path.join(deltasRoot, dirName);
    let files: string[] = [];
    try {
      files = fs.readdirSync(dir);
    } catch (e: any) {
      if (e?.code !== "ENOENT") continue;
      throw e;
    }
    for (const f of files) {
      if (!/^d-\d+\.bin$/.test(f)) continue;
      if (keepDeltas.has(`deltas/${dirName}/${f}`)) continue;
      if (unlinkCounted(path.join(dir, f))) removed.deltas++;
    }
    try {
      if (fs.readdirSync(dir).length === 0) fs.rmdirSync(dir);
    } catch {
      // ignore empty-dir cleanup race
    }
  }
  return removed;
}

// ---------------------------------------------------------------------------
// Catalog consumed by the shardvfs C extension

export interface CatalogInput {
  durableDir: string;
  manifest: Manifest;
  pageSize: number;
  pagesPerShard: number;
  cacheLimitBytes: number;
  prefetchBudgetBytes: number;
  prefetchShards: number[];
  /** Physical shards in the virtual hot tier (admission/cache priority). */
  hotShards?: number[];
}

/**
 * Write the line-oriented catalog next to the local DB file. The format is
 * intentionally trivial to parse in C (fixed keywords, paths last on line):
 *   DSLT1
 *   remote_dir <absolute durable dir>
 *   generation <n>
 *   revision <n>
 *   page_size <n>
 *   db_size <bytes>
 *   pages_per_shard <n>
 *   cache_limit_bytes <n>
 *   prefetch_budget_bytes <n>
 *   shard <index> <pages> <sha256> <relative path>
 *   delta <db_size> <pages> <relative path>      (chronological)
 *   prefetch <shard index>                        (priority order)
 */
export function writeCatalog(catalogPath: string, input: CatalogInput): void {
  const { manifest } = input;
  const lines: string[] = [];
  lines.push("DSLT1");
  lines.push(`remote_dir ${path.resolve(input.durableDir)}`);
  lines.push(`generation ${manifest.generation}`);
  lines.push(`revision ${manifest.revision}`);
  lines.push(`page_size ${input.pageSize}`);
  lines.push(`db_size ${manifest.db_size}`);
  lines.push(`pages_per_shard ${input.pagesPerShard}`);
  lines.push(`cache_limit_bytes ${Math.max(0, Math.floor(input.cacheLimitBytes))}`);
  lines.push(`prefetch_budget_bytes ${Math.max(0, Math.floor(input.prefetchBudgetBytes))}`);
  for (let i = 0; i < manifest.shards.length; i++) {
    const s = manifest.shards[i];
    lines.push(`shard ${i} ${s.pages} ${s.sha256} ${s.file}`);
  }
  for (const d of manifest.deltas) {
    lines.push(`delta ${d.db_size} ${d.pages} ${d.file}`);
  }
  for (const idx of input.hotShards || []) {
    lines.push(`hot ${idx}`);
  }
  for (const idx of input.prefetchShards) {
    lines.push(`prefetch ${idx}`);
  }
  lines.push("");
  atomicWriteFile(catalogPath, lines.join("\n"));
}

// ---------------------------------------------------------------------------
// Heat and policy snapshots on durable (small JSON files)

export interface HeatSnapshot {
  schema: number;
  updated_at_ms: number;
  shards: Record<string, ShardHeat>;
}

export function readHeat(durableDir: string): HeatSnapshot {
  try {
    return readJsonFile<HeatSnapshot>(path.join(durableDir, "heat.json"));
  } catch (e: any) {
    if (e?.code === "ENOENT") return { schema: 1, updated_at_ms: 0, shards: {} };
    throw e;
  }
}

export function writeHeat(durableDir: string, snapshot: HeatSnapshot): void {
  atomicWriteFile(path.join(durableDir, "heat.json"), JSON.stringify(snapshot, null, 2) + "\n");
}

export function writePolicySnapshot(
  durableDir: string,
  policy: PolicyConfig,
  reason: string,
): void {
  atomicWriteFile(
    path.join(durableDir, "policy.json"),
    JSON.stringify({ schema: 1, updated_at: new Date().toISOString(), reason, policy }, null, 2) + "\n",
  );
}
