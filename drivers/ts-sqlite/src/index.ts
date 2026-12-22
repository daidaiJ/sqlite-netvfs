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
  type OpenClawAdapterOptions,
  type OpenClawJournalPolicy,
  type StorageKind,
} from "./openclaw-adapter.ts";
