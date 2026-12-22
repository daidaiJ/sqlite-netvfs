import { DatabaseSync } from "node:sqlite";

export type SqlValue = null | number | bigint | string | Uint8Array;
export type RunResult = { changes: number | bigint; lastInsertRowid: number | bigint };

export interface NetVfsOptions {
  /** Absolute path to the compiled netvfs.so (Linux). */
  soPath: string;
  syncUs?: number;
  metaUs?: number;
  writeUs?: number;
  lockUs?: number;
  windowUs?: number;
  group?: 0 | 1;
  serialize?: 0 | 1;
  /** Single-writer journal-header cache (netvfs extension); 0 = off. */
  journalCache?: 0 | 1;
}

export interface SqliteDriverOptions {
  allowExtension?: boolean;
  readOnly?: boolean;
  timeout?: number;
  enableForeignKeyConstraints?: boolean;
  enableDoubleQuotedStringLiterals?: boolean;
  defensive?: boolean;
  netvfs?: NetVfsOptions;
  [key: string]: unknown;
}

const NETVFS_KEYS: Array<[string, keyof Omit<NetVfsOptions, "soPath">]> = [
  ["sync_us", "syncUs"],
  ["meta_us", "metaUs"],
  ["write_us", "writeUs"],
  ["lock_us", "lockUs"],
  ["window_us", "windowUs"],
  ["group", "group"],
  ["serialize", "serialize"],
  ["journal_cache", "journalCache"],
];

function toVfsUri(path: string): string {
  if (path === ":memory:" || path === "") return path;
  const escaped = path.replace(/\?/g, "%3F").replace(/#/g, "%23");
  const base = path.startsWith("file:") ? escaped : `file:${escaped}`;
  if (base.includes("vfs=")) return base;
  return `${base}${base.includes("?") ? "&" : "?"}vfs=netvfs`;
}

function rawDatabaseSync(): typeof DatabaseSync {
  return DatabaseSync;
}

/**
 * Load netvfs.so once so its process-wide "netvfs" VFS is registered. The
 * extension must be linked with -Wl,-z,nodelete or closing the bootstrap
 * connection would unregister the VFS.
 */
function bootstrapNetVfs(soPath: string): void {
  const db = new DatabaseSync(":memory:", { allowExtension: true });
  try {
    db.enableLoadExtension(true);
    db.loadExtension(soPath);
  } finally {
    db.close();
  }
}

/** Apply netvfs configuration through SQL (the extension reads no env vars). */
export function configureNetVfs(db: { prepare: (sql: string) => any }, options: NetVfsOptions): void {
  const defaults: Record<string, number> = {
    sync_us: 0,
    meta_us: 0,
    write_us: 0,
    lock_us: 0,
    window_us: 500,
    group: 0,
    serialize: 0,
    journal_cache: 0,
  };
  for (const [sqlKey, prop] of NETVFS_KEYS) {
    const value = options[prop] ?? defaults[sqlKey];
    db.prepare("SELECT netvfs_config(?, ?)").get(sqlKey, value);
  }
}

export function readNetVfsStats(db: { prepare: (sql: string) => any }): any {
  const row = db.prepare("SELECT netvfs_stats() AS s").get();
  return JSON.parse(String(row.s));
}

export function resetNetVfsStats(db: { prepare: (sql: string) => any }): void {
  db.prepare("SELECT netvfs_reset()").get();
}

/**
 * DatabaseSync-compatible synchronous wrapper around node:sqlite.
 * It can open the database through netvfs (URI vfs=netvfs) and load the
 * extension in the same connection, so netvfs SQL functions/counters work.
 */
export class SqliteDriver {
  #db: any;
  #closed = false;
  readonly netvfs: boolean;
  readonly locationPath: string;

  constructor(path: string, options: SqliteDriverOptions = {}) {
    const { netvfs, ...rest } = options;
    const openPath = netvfs ? toVfsUri(String(path)) : path;
    const openOptions: Record<string, unknown> = { ...rest };
    if (netvfs) openOptions.allowExtension = true;
    if (netvfs) bootstrapNetVfs(netvfs.soPath);
    const db = new DatabaseSync(openPath as any, openOptions as any);
    if (netvfs) {
      db.enableLoadExtension(true);
      db.loadExtension(netvfs.soPath);
      configureNetVfs(db as any, netvfs);
      this.netvfs = true;
    } else {
      this.netvfs = false;
    }
    this.#db = db;
    this.locationPath = path;
  }

  get raw(): any {
    return this.#db;
  }

  get isOpen(): boolean {
    return Boolean(this.#db.isOpen);
  }

  get isTransaction(): boolean {
    return Boolean(this.#db.isTransaction);
  }

  open(): void {
    if (this.#closed) {
      this.#db.open();
      this.#closed = false;
    }
  }

  close(): void {
    if (!this.#closed) {
      this.#db.close();
      this.#closed = true;
    }
  }

  exec(sql: string): void {
    this.#db.exec(sql);
  }

  prepare(sql: string): any {
    return this.#db.prepare(sql);
  }

  function(...args: any[]): any {
    return (this.#db.function as any)(...args);
  }

  aggregate(...args: any[]): any {
    return (this.#db.aggregate as any)(...args);
  }

  createTagStore(...args: any[]): any {
    return (this.#db.createTagStore as any)(...args);
  }

  location(...args: any[]): any {
    return (this.#db.location as any)(...args);
  }

  createSession(...args: any[]): any {
    return (this.#db.createSession as any)(...args);
  }

  applyChangeset(...args: any[]): any {
    return (this.#db.applyChangeset as any)(...args);
  }

  enableLoadExtension(enable: boolean): void {
    this.#db.enableLoadExtension(enable);
  }

  enableDefensive(enable: boolean): void {
    this.#db.enableDefensive(enable);
  }

  loadExtension(path: string, ...args: any[]): void {
    this.#db.loadExtension(path, ...args);
  }

  setAuthorizer(...args: any[]): any {
    return (this.#db.setAuthorizer as any)(...args);
  }

  configureNetVfs(options: NetVfsOptions): void {
    if (!this.netvfs) throw new Error("database was not opened with netvfs options");
    configureNetVfs(this.#db, options);
  }

  netvfsStats(): any {
    if (!this.netvfs) throw new Error("database was not opened with netvfs options");
    return readNetVfsStats(this.#db);
  }

  resetNetVfsStats(): void {
    if (!this.netvfs) throw new Error("database was not opened with netvfs options");
    resetNetVfsStats(this.#db);
  }
}

export { rawDatabaseSync };
