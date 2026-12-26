export {
  SqliteDriver,
  configureNetVfs,
  readNetVfsStats,
  resetNetVfsStats,
  type NetVfsOptions,
  type SqliteDriverOptions,
} from "./sqlite-driver.ts";
export {
  GroupCommitDatabase,
  TransactionContext,
  type GroupCommitOptions,
  type GroupCommitStats,
  type GroupPragmas,
} from "./group-commit.ts";
export { bootstrapExtension } from "./sqlite-driver.ts";
export {
  DeltaStreamDatabase,
  openDeltaStreamDatabase,
  type DeltaStreamOptions,
  type LocalUsage,
  type RestoreInfo,
  type VfsStats,
} from "./deltastream/delta-stream.ts";
export {
  SnapshotApplyDatabase,
  openSnapshotApplyDatabase,
  assertCleanSnapshotApplyHandoff,
  inspectSnapshotApplyHandoff,
  listPatchFiles,
  localAlignMarkerPath,
  pruneAppliedPatches,
  readSnapshotFileIdentity,
  resolveSnapshotApplyMode,
  sameSnapshotContentIdentity,
  type SnapshotApplyHandoffOptions,
  type SnapshotApplyHandoffStatus,
  type SnapshotApplyMode,
  type SnapshotApplyOptions,
  type SnapshotApplyOpMeta,
  type SnapshotApplyRuntimeOpsOptions,
  type SnapshotApplyState,
  type SnapshotApplyRestoreInfo,
  type SnapshotApplyUsage,
  type SnapshotFileIdentity,
} from "./deltastream/snapshot-apply.ts";
export {
  SnapshotApplySyncDatabase,
  installSnapshotApplyShutdownHandlers,
  openSnapshotApplyDatabaseSync,
  type SnapshotApplySyncOptions,
} from "./deltastream/snapshot-apply-sync.ts";
export {
  SyncWatchdog,
  SyncStaleError,
  formatSyncError,
  DEFAULT_SYNC_STALL_TIMEOUT_MS,
  type SyncStallOptions,
  type SyncHealthSnapshot,
} from "./deltastream/sync-watchdog.ts";
export {
  SqliteMetrics,
  createSqliteMetrics,
  type SqliteMetricCategory,
  type SqliteMetricEvent,
  type SqliteMetricRecordExtra,
  type SqliteMetricStat,
  type SqliteMetricsOptions,
  type SqliteMetricsSnapshot,
} from "./sqlite-metrics.ts";
export {
  RuntimeOpsRecorder,
  openRuntimeOpsRecorder,
  classifyQueryPlan,
  explainQueryPlan,
  type ColdPhaseInput,
  type RuntimeBottleneck,
  type RuntimeOpInput,
  type RuntimeOpsOptions,
  type RuntimeOpsSummary,
  type RuntimePhase,
  type RuntimeSpanInput,
} from "./deltastream/runtime-ops.ts";
export {
  DEFAULT_POLICY,
  type DeltaStreamMode,
  type Manifest,
  type PolicyConfig,
  type PolicyDecision,
  type WindowRow,
} from "./deltastream/types.ts";
export {
  HotMetrics,
  openMetricsDb,
  loadMetricsState,
  recommendPolicy,
} from "./deltastream/metrics.ts";
export {
  buildVirtualShardPlan,
  applyVirtualPlanToHeatMap,
  scoreShard,
  type VirtualPlan,
  type PrefetchItem,
} from "./deltastream/prefetch.ts";
export {
  detectStorageKind,
  resolveOpenClawJournalPolicy,
  openOpenClawDatabaseSync,
  openOpenClawGroupCommitDatabase,
  openOpenClawSnapshotApplyDatabaseSync,
  type OpenClawAdapterOptions,
  type OpenClawSnapshotApplyAdapterOptions,
  type OpenClawJournalPolicy,
  type StorageKind,
} from "./openclaw-adapter.ts";
