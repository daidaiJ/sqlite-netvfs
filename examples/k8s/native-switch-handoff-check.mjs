#!/usr/bin/env node
// initContainer/Job preflight for switching from SnapshotApply back to native
// SQLite. Set DRIVER_ENTRY to the built driver index.js, DURABLE_DIR to the
// SnapshotApply metadata dir, and optionally DB_PATH (default: DURABLE_DIR/../state.db).
import path from "node:path";
import { pathToFileURL } from "node:url";

const driverEntry = process.env.DRIVER_ENTRY;
if (!driverEntry) {
  console.error(JSON.stringify({ ok: false, error: "missing DRIVER_ENTRY" }));
  process.exit(2);
}
const { assertCleanSnapshotApplyHandoff } = await import(pathToFileURL(driverEntry).href);
const durableDir = process.env.DURABLE_DIR || "/pvc/state/.snapshot-apply";
const dbPath = process.env.DB_PATH || path.resolve(durableDir, "..", "state.db");

try {
  const status = assertCleanSnapshotApplyHandoff({
    durableDir,
    durableDbPath: path.relative(durableDir, dbPath),
  });
  console.log(JSON.stringify({ ok: true, durableDir, dbPath, status }, null, 2));
} catch (error) {
  console.log(
    JSON.stringify(
      {
        ok: false,
        durableDir,
        dbPath,
        code: error?.code ?? "ERROR",
        message: String(error?.message ?? error),
        handoff: error?.handoff ?? null,
      },
      null,
      2,
    ),
  );
  process.exit(1);
}
