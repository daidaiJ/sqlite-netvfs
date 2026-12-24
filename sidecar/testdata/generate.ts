/**
 * Generates golden fixtures for the Rust sidecar tests from the TypeScript
 * reference implementation (`drivers/ts-sqlite/src/deltastream/wal.ts`).
 *
 * Run locally with Node >= 24 (needs node:sqlite and TS type stripping):
 *   node sidecar/testdata/generate.ts
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { fileURLToPath } from "node:url";

import {
  captureWalChanges,
  emptyWalState,
  encodeDeltaSegment,
  walChecksum,
  type WalCaptureState,
} from "../../drivers/ts-sqlite/src/deltastream/wal.ts";

const outDir = path.dirname(fileURLToPath(import.meta.url));
const workDir = fs.mkdtempSync(path.join(os.tmpdir(), "nv-sidecar-fixture-"));

function write(name: string, data: string | Buffer): void {
  fs.writeFileSync(path.join(outDir, name), data);
}

function pageOf(seed: number, pageSize = 4096): Buffer {
  const buf = Buffer.alloc(pageSize);
  for (let i = 0; i < pageSize; i++) buf[i] = (seed * 31 + i * 7) & 0xff;
  return buf;
}

// ---------------------------------------------------------------------------
// Delta segment fixtures

{
  const pageSize = 4096;
  const pages = new Map<number, Buffer>([
    [1, pageOf(1, pageSize)],
    [2, pageOf(2, pageSize)],
    [5, pageOf(5, pageSize)],
  ]);
  const dbSize = pageSize * 8;
  write("delta-basic.dsp", encodeDeltaSegment(pageSize, dbSize, pages));
  write(
    "delta-basic.json",
    JSON.stringify(
      {
        page_size: pageSize,
        db_size: dbSize,
        pages: Object.fromEntries(
          [...pages.entries()].sort((a, b) => a[0] - b[0]).map(([pg, b]) => [String(pg), b.toString("hex")]),
        ),
      },
      null,
      2,
    ) + "\n",
  );
}

{
  const pageSize = 4096;
  const dbSize = pageSize * 2;
  write("delta-empty.dsp", encodeDeltaSegment(pageSize, dbSize, new Map()));
  write(
    "delta-empty.json",
    JSON.stringify({ page_size: pageSize, db_size: dbSize, pages: {} }, null, 2) + "\n",
  );
}

// ---------------------------------------------------------------------------
// JSON format fixtures

write(
  "state.json",
  JSON.stringify(
    {
      seq: 12,
      db_size: 7340032,
      page_size: 4096,
      updated_at: "2026-12-24T02:00:00.000Z",
    },
    null,
    2,
  ) + "\n",
);

write(
  "owner.json",
  JSON.stringify(
    {
      token: "8b0e4d2c-7a1f-4d0e-9f4b-2c1a6e8d9f00",
      epoch: 17,
      hostname: "openclaw-0",
      pid: 1,
      boot_id: "0f6c9a1e-6e7e-4c55-9a51-2d1f3d4c5b6a",
      pid_ns: "pid:[4026539999]",
      acquired_at_ms: 1798000000000,
      expires_at_ms: 1798000010000,
      ttl_ms: 10000,
    },
    null,
    2,
  ) + "\n",
);

write("owner-invalid-token.json", JSON.stringify({ epoch: 1, expires_at_ms: 1 }, null, 2) + "\n");
write("owner-malformed.json", "{not json\n");

write(
  "policy.json",
  JSON.stringify(
    {
      schema: 1,
      updated_at: "2026-12-24T02:00:00.000Z",
      reason: "fixture",
      policy: {
        version: 1,
        delta_flush_interval_ms: 100,
        max_delta_bytes: 1048576,
        max_delta_pages: 256,
        local_storage_limit_bytes: 67108864,
      },
    },
    null,
    2,
  ) + "\n",
);

write(
  "policy-override.json",
  JSON.stringify(
    {
      schema: 1,
      updated_at: "2026-12-24T02:00:00.000Z",
      reason: "fixture",
      policy: {
        version: 1,
        delta_flush_interval_ms: 25,
        max_delta_bytes: 65536,
        max_delta_pages: 4,
        local_storage_limit_bytes: 1048576,
      },
    },
    null,
    2,
  ) + "\n",
);

// ---------------------------------------------------------------------------
// Synthetic WAL builder (matches the real SQLite WAL frame layout)

const PAGE_SIZE = 4096;
const SALT = Buffer.from("0011223344556677", "hex");

interface FrameSpec {
  pgno: number;
  dbSize: number;
  page: Buffer;
}

function buildWal(magic: number, salt: Buffer, frames: FrameSpec[], pageSize = PAGE_SIZE): Buffer {
  const be = (magic & 1) === 1;
  const hdr = Buffer.alloc(32);
  hdr.writeUInt32BE(magic, 0);
  hdr.writeUInt32BE(3007000, 4);
  hdr.writeUInt32BE(pageSize, 8);
  hdr.writeUInt32BE(1, 12);
  salt.copy(hdr, 16);
  let cks = walChecksum(hdr.subarray(0, 24), null, be);
  hdr.writeUInt32BE(cks[0], 24);
  hdr.writeUInt32BE(cks[1], 28);
  const chunks: Buffer[] = [hdr];
  for (const f of frames) {
    const frame = Buffer.alloc(24 + pageSize);
    frame.writeUInt32BE(f.pgno, 0);
    frame.writeUInt32BE(f.dbSize, 4);
    salt.copy(frame, 8);
    cks = walChecksum(frame.subarray(0, 8), cks, be);
    cks = walChecksum(f.page, cks, be);
    frame.writeUInt32BE(cks[0], 16);
    frame.writeUInt32BE(cks[1], 20);
    f.page.copy(frame, 24, 0, pageSize);
    chunks.push(frame);
  }
  return Buffer.concat(chunks);
}

const twoCommits = buildWal(0x377f0682, SALT, [
  { pgno: 1, dbSize: 4, page: pageOf(11) },
  { pgno: 2, dbSize: 0, page: pageOf(12) },
  { pgno: 3, dbSize: 5, page: pageOf(13) },
]);
write("wal-two-commits.wal", twoCommits);

const threeCommits = buildWal(0x377f0682, SALT, [
  { pgno: 1, dbSize: 4, page: pageOf(21) },
  { pgno: 2, dbSize: 5, page: pageOf(22) },
  { pgno: 3, dbSize: 6, page: pageOf(23) },
]);
write("wal-three-commits.wal", threeCommits);

write(
  "wal-pending.wal",
  buildWal(0x377f0682, SALT, [
    { pgno: 2, dbSize: 0, page: pageOf(31) },
    { pgno: 3, dbSize: 0, page: pageOf(32) },
    { pgno: 1, dbSize: 4, page: pageOf(33) },
  ]),
);

write(
  "wal-trailing-uncommitted.wal",
  buildWal(0x377f0682, SALT, [
    { pgno: 1, dbSize: 4, page: pageOf(41) },
    { pgno: 2, dbSize: 0, page: pageOf(42) },
    { pgno: 3, dbSize: 0, page: pageOf(43) },
  ]),
);

write("wal-be-magic.wal", buildWal(0x377f0683, SALT, [
  { pgno: 1, dbSize: 2, page: pageOf(51) },
  { pgno: 2, dbSize: 2, page: pageOf(52) },
]));

{
  // Flip one byte inside the page payload of frame 2 -> checksum fails there.
  const bad = Buffer.from(twoCommits);
  bad[32 + (24 + PAGE_SIZE) + 24 + 10] ^= 0xff;
  write("wal-badcrc.wal", bad);
}

{
  // Header + full frame 1 + 10 bytes of frame 2 (torn frame).
  const truncated = twoCommits.subarray(0, 32 + (24 + PAGE_SIZE) + 10);
  write("wal-truncated.wal", truncated);
}

write("wal-short.wal", Buffer.from("shortwal!"));

{
  const badHeader = Buffer.alloc(32);
  badHeader.writeUInt32BE(0x12345678, 0);
  write("wal-badheader.wal", badHeader);
}

// ---------------------------------------------------------------------------
// Real SQLite WAL from node:sqlite

const dbPath = path.join(workDir, "wal.db");
const db = new DatabaseSync(dbPath);
db.exec("PRAGMA page_size = 4096;");
db.exec("PRAGMA journal_mode = WAL;");
db.exec("PRAGMA wal_autocheckpoint = 0;");
db.exec("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT);");
db.exec("INSERT INTO t(id, v) VALUES (1, 'alpha'), (2, 'beta');");
db.exec("UPDATE t SET v = 'alpha-2' WHERE id = 1;");
const walPath = `${dbPath}-wal`;
fs.copyFileSync(walPath, path.join(outDir, "wal-real-1.wal"));

const wal1Res = captureWalChanges(path.join(outDir, "wal-real-1.wal"), emptyWalState(), {});

db.exec("INSERT INTO t(id, v) VALUES (3, 'gamma'), (4, 'delta');");
db.exec("UPDATE t SET v = 'beta-2' WHERE id = 2;");
db.exec("DELETE FROM t WHERE id = 3;");
fs.copyFileSync(walPath, path.join(outDir, "wal-real-2.wal"));
db.close();
fs.rmSync(workDir, { recursive: true, force: true });

// ---------------------------------------------------------------------------
// WAL capture cases

interface WalCase {
  name: string;
  wal: string;
  prev_state: ReturnType<typeof stateToJson> | null;
  limits: { max_pages: number | null; max_bytes: number | null };
  expected: {
    chain_reset: boolean;
    db_size_bytes: number;
    commits: number;
    frames: number;
    wal_size: number;
    state: ReturnType<typeof stateToJson>;
    pages: Record<string, string>;
  };
}

function stateToJson(s: WalCaptureState) {
  return {
    valid: s.valid,
    offset: s.offset,
    salt_hex: s.saltHex,
    magic: s.magic,
    page_size: s.pageSize,
    be: s.be,
    checksum: [s.checksum[0], s.checksum[1]] as [number, number],
    frame_index: s.frameIndex,
  };
}

function pagesToHex(pages: Map<number, Buffer>): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [pg, buf] of [...pages.entries()].sort((a, b) => a[0] - b[0])) {
    out[String(pg)] = buf.toString("hex");
  }
  return out;
}

const cases: WalCase[] = [];

function addCase(
  name: string,
  wal: string,
  prevState: WalCaptureState | null,
  limits: { maxPages?: number; maxBytes?: number } = {},
  expectedOverride?: Partial<WalCase["expected"]>,
): ReturnType<typeof captureWalChanges> {
  const res = captureWalChanges(
    path.join(outDir, wal),
    prevState ?? emptyWalState(),
    { maxPages: limits.maxPages, maxBytes: limits.maxBytes },
  );
  cases.push({
    name,
    wal,
    prev_state: prevState ? stateToJson(prevState) : null,
    limits: { max_pages: limits.maxPages ?? null, max_bytes: limits.maxBytes ?? null },
    expected: {
      chain_reset: res.chainReset,
      db_size_bytes: res.dbSizeBytes,
      commits: res.commits,
      frames: res.frames,
      wal_size: res.walSize,
      state: stateToJson(res.state),
      pages: pagesToHex(res.pages),
      ...expectedOverride,
    },
  });
  return res;
}

// Synthetic protocol cases.
const pending = addCase("pending-merges-at-commit", "wal-pending.wal", null);
if (pending.commits !== 1 || pending.pages.size !== 3) {
  throw new Error("pending fixture did not behave as expected");
}

addCase("two-commits-full", "wal-two-commits.wal", null);
const firstCommit = addCase("two-commits-max-pages-1", "wal-two-commits.wal", null, { maxPages: 1 });
if (firstCommit.commits !== 1 || firstCommit.pages.size !== 1) {
  throw new Error("maxPages bound did not stop at the first commit");
}
addCase("two-commits-continuation", "wal-two-commits.wal", firstCommit.state);
addCase("three-commits-max-bytes", "wal-three-commits.wal", null, { maxBytes: PAGE_SIZE });
addCase("three-commits-max-pages-2", "wal-three-commits.wal", null, { maxPages: 2 });
addCase("be-magic-checksum", "wal-be-magic.wal", null);
addCase("trailing-uncommitted", "wal-trailing-uncommitted.wal", null);
{
  const st = captureWalChanges(path.join(outDir, "wal-trailing-uncommitted.wal"), emptyWalState(), {});
  addCase("trailing-uncommitted-no-new", "wal-trailing-uncommitted.wal", st.state);
}
addCase("bad-frame-crc", "wal-badcrc.wal", null);
addCase("truncated-torn-frame", "wal-truncated.wal", null);
addCase("short-wal", "wal-short.wal", null);
addCase("bad-header", "wal-badheader.wal", null);

{
  const prev = emptyWalState();
  const stale: WalCaptureState = {
    ...prev,
    valid: true,
    offset: 32 + (24 + PAGE_SIZE),
    saltHex: "0000000000000000",
    magic: 0x377f0682,
    pageSize: PAGE_SIZE,
    be: false,
    checksum: [1, 2],
    frameIndex: 1,
  };
  addCase("chain-reset-salt", "wal-two-commits.wal", stale);
}
addCase("missing-wal", "does-not-exist.wal", emptyWalState());

// Real SQLite WAL cases.
const real1 = addCase("real-initial", "wal-real-1.wal", null);
if (real1.commits === 0 || real1.pages.size === 0) {
  throw new Error("real WAL fixture had no committed frames");
}
addCase("real-incremental", "wal-real-2.wal", real1.state);
{
  const incremental = cases[cases.length - 1];
  if (incremental.expected.commits === 0) {
    throw new Error("real WAL incremental capture saw no new commits");
  }
}

write(
  "wal_cases.json",
  JSON.stringify(
    {
      generated_by: "sidecar/testdata/generate.ts",
      page_size: PAGE_SIZE,
      wal_real_1_state: stateToJson(wal1Res.state),
      cases,
    },
    null,
    2,
  ) + "\n",
);

console.log(`wrote ${cases.length} WAL cases and delta/JSON fixtures to ${outDir}`);
