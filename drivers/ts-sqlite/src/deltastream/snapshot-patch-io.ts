/**
 * Pure file-level helpers for SnapshotApply patch-ahead journals and snapshot
 * page files. Kept separate from the SQLite facades so the background
 * publisher worker can load them without pulling in node:sqlite.
 */
import fs from "node:fs";
import path from "node:path";

import { fsyncDir } from "./durable.ts";

const PATCH_HEADER_BYTES = 32;
const CRC_BYTES = 4;

export function patchFileName(seq: number): string {
  return `patch-${String(seq).padStart(8, "0")}.dsp`;
}

export function writeAllSync(fd: number, buf: Buffer, position: number): void {
  let off = 0;
  while (off < buf.length) {
    const n = fs.writeSync(fd, buf, off, buf.length - off, position + off);
    if (n <= 0) throw new Error("short write applying snapshot patch");
    off += n;
  }
}

export function applyPagesToSnapshot(
  snapshotPath: string,
  dbSize: number,
  pages: Map<number, Buffer>,
  pageSize: number,
): number {
  const fd = fs.openSync(snapshotPath, "r+");
  try {
    for (const [pgno, page] of pages) writeAllSync(fd, page, (pgno - 1) * pageSize);
    const st = fs.fstatSync(fd);
    if (st.size !== dbSize) fs.ftruncateSync(fd, dbSize);
    fs.fsyncSync(fd);
  } finally {
    fs.closeSync(fd);
  }
  return pages.size * pageSize;
}

export function estimatePatchBytes(pageCount: number, pageSize: number): number {
  if (pageCount === 0) return 0;
  return PATCH_HEADER_BYTES + pageCount * (4 + pageSize) + CRC_BYTES;
}

function fileSize(p: string): number {
  try {
    return fs.statSync(p).size;
  } catch (e: any) {
    if (e?.code === "ENOENT") return 0;
    throw e;
  }
}

export function listPatchFiles(patchesDir: string): Array<{ seq: number; file: string; bytes: number }> {
  let names: string[] = [];
  try {
    names = fs.readdirSync(patchesDir);
  } catch {
    return [];
  }
  const out: Array<{ seq: number; file: string; bytes: number }> = [];
  for (const name of names) {
    const m = /^patch-(\d+)\.dsp$/.exec(name);
    if (!m) continue;
    const file = path.join(patchesDir, name);
    out.push({ seq: Number(m[1]), file, bytes: fileSize(file) });
  }
  out.sort((a, b) => a.seq - b.seq);
  return out;
}

export function pruneAppliedPatches(patchesDir: string, appliedSeq: number, keep = 1): number {
  const applied = listPatchFiles(patchesDir).filter((p) => p.seq <= appliedSeq);
  let deleted = 0;
  for (const p of applied.slice(0, Math.max(0, applied.length - keep))) {
    try {
      fs.rmSync(p.file, { force: true });
      deleted++;
    } catch {
      // ignore
    }
  }
  if (deleted > 0) fsyncDir(patchesDir);
  return deleted;
}
