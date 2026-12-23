import fs from "node:fs";
import path from "node:path";

export type StorageKind = "local" | "shared_network" | "unsupported";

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
    if (type === 0x65735546) return "local";
    return "local";
  } catch {
    return undefined;
  }
}

export function detectStorageKind(target: string): StorageKind {
  if (target === ":memory:" || target === "") return "local";
  return detectViaMountInfo(target) ?? detectViaStatfs(target) ?? "local";
}
