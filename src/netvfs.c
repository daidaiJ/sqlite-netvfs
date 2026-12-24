/*
** netvfs.so - SQLite loadable VFS extension for validating SQLite I/O
** optimization on non-local storage.
**
** Features:
**   1. Wraps the stock "unix" VFS and injects configurable per-op latency
**      (sync/meta/write/lock) to emulate a network-backed volume on a
**      single host without an NFS/RBD endpoint.
**   2. Counts VFS operations (opens, deletes, reads, writes, bytes, syncs)
**      so write amplification / RPC counts per transaction can be measured.
**   3. Optional group-commit mode: concurrent xSync() calls from multiple
**      databases on the same filesystem are coalesced into a single
**      syncfs(2) per filesystem per batch, cutting sync round trips.
**   4. Optional journal-cache mode (journal_cache=1): under rollback modes
**      that keep a persistent journal file (PERSIST/TRUNCATE), remember
**      whether the journal header is zeroed after commit and answer the
**      per-read hot-journal existence probe locally. Safe only with a
**      single-writer deployment; a fresh process performs one real probe
**      per database before the cache is populated.
**
** SQL functions registered on every connection that loads the extension:
**   netvfs_stats()            -> JSON text with config + counters + fault
**   netvfs_reset()            -> zero counters/histograms, disarm faults
**   netvfs_config(key, val)   -> set config key, returns new value
**   netvfs_config(key)        -> read config key
**   netvfs_hist()             -> JSON per-op latency histogram (fixed buckets)
**   netvfs_fault('off')       -> disarm fault injection
**   netvfs_fault('status')    -> JSON fault-injection state
**   netvfs_fault(op, after, kind [, count [, path_suffix]])
**                             -> skip `after` matching ops, then inject `count`
**   netvfs_reserve_bytes([schema]) -> set reserve_bytes=8 for page checksums
** Config keys: sync_us, meta_us, write_us, lock_us, window_us, group,
**              serialize, journal_cache, timing, page_checksum
**
** Page checksums: when a database has a reserve-bytes value of 8 (see
** netvfs_reserve_bytes), every full page written stores a CRC32C + "NFCK"
** magic in its last 8 bytes. Full-page reads verify it when page_checksum=1,
** returning SQLITE_IOERR_DATA on mismatch. Non-checksum databases are
** counted as skipped and unaffected.
*/
#define _GNU_SOURCE
#include "sqlite3.h"
#include "sqlite3ext.h"
SQLITE_EXTENSION_INIT1

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <pthread.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

typedef struct NetFile NetFile;

typedef struct NetCfg {
  long long sync_us;
  long long meta_us;
  long long write_us;
  long long lock_us;
  long long window_us;
  long long group;
  long long serialize;
  long long journal_cache;
  long long timing;
  long long page_checksum;
} NetCfg;

static NetCfg g_cfg = { 0, 0, 0, 0, 500, 0, 0, 0, 1, 1 };

static struct {
  unsigned long long opens;
  unsigned long long deletes;
  unsigned long long accesses;
  unsigned long long reads;
  unsigned long long writes;
  unsigned long long write_bytes;
  unsigned long long truncates;
  unsigned long long locks;
  unsigned long long unlocks;
  unsigned long long syncs;        /* logical xSync calls */
  unsigned long long sync_fsync;   /* underlying fsync-style sync calls */
  unsigned long long sync_syncfs;  /* underlying syncfs calls (group mode) */
  unsigned long long group_batches;
  unsigned long long journal_skips; /* cold-journal probes answered from cache */
  unsigned long long journal_marks; /* journal header state observations */
  unsigned long long page_checks_written;
  unsigned long long page_checks_verified;
  unsigned long long page_checks_mismatch;
  unsigned long long page_checks_skipped;
} g_cnt;

#define CNT_ADD(field, v) \
  __atomic_fetch_add(&g_cnt.field, (unsigned long long)(v), __ATOMIC_RELAXED)
#define CNT_GET(field) __atomic_load_n(&g_cnt.field, __ATOMIC_RELAXED)
#define CFG_GET(field) __atomic_load_n(&g_cfg.field, __ATOMIC_RELAXED)
#define CFG_SET(field, v) __atomic_store_n(&g_cfg.field, (v), __ATOMIC_RELAXED)

/* ---------------- fixed-bucket latency histograms ---------------- */

typedef enum {
  H_OPEN = 0,
  H_READ,
  H_WRITE,
  H_SYNC,
  H_LOCK,
  H_UNLOCK,
  H_TRUNCATE,
  H_DELETE,
  H_ACCESS,
  H_NUM
} HistOp;

#define HIST_BUCKETS 32

typedef struct HistStat {
  unsigned long long count;
  unsigned long long sum_ns;
  unsigned long long min_ns; /* 0 means unset */
  unsigned long long max_ns;
  unsigned long long buckets[HIST_BUCKETS];
} HistStat;

static HistStat g_hist[H_NUM];

static unsigned long long mono_ns(void) {
  struct timespec ts;
  clock_gettime(CLOCK_MONOTONIC, &ts);
  return (unsigned long long)ts.tv_sec * 1000000000ULL +
         (unsigned long long)ts.tv_nsec;
}

static void hist_record(HistOp op, unsigned long long ns) {
  HistStat *h = &g_hist[op];
  unsigned long long cur;
  int b = 0;
  __atomic_fetch_add(&h->count, 1, __ATOMIC_RELAXED);
  __atomic_fetch_add(&h->sum_ns, ns, __ATOMIC_RELAXED);
  cur = __atomic_load_n(&h->min_ns, __ATOMIC_RELAXED);
  while (cur == 0 || ns < cur) {
    if (__atomic_compare_exchange_n(&h->min_ns, &cur, ns, 0,
                                    __ATOMIC_RELAXED, __ATOMIC_RELAXED)) break;
  }
  cur = __atomic_load_n(&h->max_ns, __ATOMIC_RELAXED);
  while (ns > cur) {
    if (__atomic_compare_exchange_n(&h->max_ns, &cur, ns, 0,
                                    __ATOMIC_RELAXED, __ATOMIC_RELAXED)) break;
  }
  if (ns == 0) {
    b = 0;
  } else {
#if defined(__GNUC__) || defined(__clang__)
    {
      int lg = 63 - __builtin_clzll(ns);
      b = lg >= HIST_BUCKETS ? HIST_BUCKETS - 1 : lg;
    }
#else
    while (b < HIST_BUCKETS - 1 && (ns >> (b + 1)) != 0) b++;
#endif
  }
  __atomic_fetch_add(&h->buckets[b], 1, __ATOMIC_RELAXED);
}

static unsigned long long hist_percentile(const HistStat *h, unsigned pct) {
  unsigned long long count = __atomic_load_n(&h->count, __ATOMIC_RELAXED);
  unsigned long long rank, acc = 0;
  int b;
  if (count == 0) return 0;
  rank = (count * (unsigned long long)pct + 99) / 100;
  if (rank == 0) rank = 1;
  for (b = 0; b < HIST_BUCKETS; b++) {
    acc += __atomic_load_n(&h->buckets[b], __ATOMIC_RELAXED);
    if (acc >= rank) return (1ULL << (b + 1)) - 1;
  }
  return __atomic_load_n(&h->max_ns, __ATOMIC_RELAXED);
}

static const char *hist_op_name(int op) {
  switch (op) {
    case H_OPEN: return "open";
    case H_READ: return "read";
    case H_WRITE: return "write";
    case H_SYNC: return "sync";
    case H_LOCK: return "lock";
    case H_UNLOCK: return "unlock";
    case H_TRUNCATE: return "truncate";
    case H_DELETE: return "delete";
    case H_ACCESS: return "access";
    default: return "?";
  }
}

/* Small growable JSON builder for SQL result text. */
typedef struct JsonBuf {
  char *p;
  size_t len;
  size_t cap;
  int oom;
} JsonBuf;

static void jb_appendf(JsonBuf *jb, const char *fmt, ...) {
  char tmp[512];
  va_list ap;
  int n;
  if (jb->oom) return;
  va_start(ap, fmt);
  n = vsnprintf(tmp, sizeof(tmp), fmt, ap);
  va_end(ap);
  if (n < 0) {
    jb->oom = 1;
    return;
  }
  if ((size_t)n >= sizeof(tmp)) n = (int)sizeof(tmp) - 1;
  if (jb->len + (size_t)n + 1 > jb->cap) {
    size_t ncap = jb->cap ? jb->cap : 4096;
    char *np;
    while (ncap < jb->len + (size_t)n + 1) ncap *= 2;
    np = (char *)realloc(jb->p, ncap);
    if (!np) {
      jb->oom = 1;
      return;
    }
    jb->p = np;
    jb->cap = ncap;
  }
  memcpy(jb->p + jb->len, tmp, (size_t)n);
  jb->len += (size_t)n;
  jb->p[jb->len] = 0;
}

/* ---------------- fault injection ---------------- */

enum FaultOp {
  FO_OPEN = 1,
  FO_READ,
  FO_WRITE,
  FO_SYNC,
  FO_LOCK,
  FO_UNLOCK,
  FO_TRUNCATE,
  FO_DELETE,
  FO_ACCESS
};

enum FaultKind {
  FK_EIO = 1,
  FK_ENOSPC,
  FK_SHORT_READ,
  FK_SHORT_WRITE,
  FK_TORN_WRITE
};

typedef struct FaultState {
  int enabled;
  int op;
  int kind;
  long long after;
  long long count;
  long long seen;
  long long injected;
  char suffix[256];
} FaultState;

static FaultState g_fault;
static pthread_mutex_t g_fmu = PTHREAD_MUTEX_INITIALIZER;

static const char *fault_op_name(int op) {
  switch (op) {
    case FO_OPEN: return "open";
    case FO_READ: return "read";
    case FO_WRITE: return "write";
    case FO_SYNC: return "sync";
    case FO_LOCK: return "lock";
    case FO_UNLOCK: return "unlock";
    case FO_TRUNCATE: return "truncate";
    case FO_DELETE: return "delete";
    case FO_ACCESS: return "access";
    default: return "";
  }
}

static int fault_op_code(const char *name) {
  int op;
  for (op = FO_OPEN; op <= FO_ACCESS; op++) {
    if (strcmp(name, fault_op_name(op)) == 0) return op;
  }
  return 0;
}

static const char *fault_kind_name(int kind) {
  switch (kind) {
    case FK_EIO: return "eio";
    case FK_ENOSPC: return "enospc";
    case FK_SHORT_READ: return "short_read";
    case FK_SHORT_WRITE: return "short_write";
    case FK_TORN_WRITE: return "torn_write";
    default: return "";
  }
}

static int fault_kind_code(const char *name) {
  if (strcmp(name, "eio") == 0) return FK_EIO;
  if (strcmp(name, "enospc") == 0) return FK_ENOSPC;
  if (strcmp(name, "short_read") == 0) return FK_SHORT_READ;
  if (strcmp(name, "short_write") == 0) return FK_SHORT_WRITE;
  if (strcmp(name, "torn_write") == 0) return FK_TORN_WRITE;
  return 0;
}

static int path_has_suffix(const char *path, const char *suffix) {
  size_t np, ns;
  if (!suffix || !suffix[0]) return 1;
  if (!path) return 0;
  np = strlen(path);
  ns = strlen(suffix);
  return np >= ns && strcmp(path + np - ns, suffix) == 0;
}

/* Called before each VFS operation; returns a non-zero FaultKind to inject. */
static int fault_check(int op, const char *path) {
  int kind = 0;
  if (!__atomic_load_n(&g_fault.enabled, __ATOMIC_ACQUIRE)) return 0;
  pthread_mutex_lock(&g_fmu);
  if (g_fault.enabled && g_fault.op == op && path_has_suffix(path, g_fault.suffix)) {
    long long idx = g_fault.seen++;
    if (idx >= g_fault.after && idx < g_fault.after + g_fault.count) {
      kind = g_fault.kind;
      g_fault.injected++;
    }
  }
  pthread_mutex_unlock(&g_fmu);
  return kind;
}

static int fault_error_code(int op, int kind) {
  if (kind == FK_ENOSPC) return SQLITE_FULL;
  switch (op) {
    case FO_OPEN: return SQLITE_CANTOPEN;
    case FO_READ: return SQLITE_IOERR_READ;
    case FO_WRITE: return SQLITE_IOERR_WRITE;
    case FO_SYNC: return SQLITE_IOERR_FSYNC;
    case FO_LOCK:
    case FO_UNLOCK: return SQLITE_IOERR_LOCK;
    case FO_TRUNCATE: return SQLITE_IOERR_TRUNCATE;
    case FO_DELETE: return SQLITE_IOERR_DELETE;
    case FO_ACCESS: return SQLITE_IOERR_ACCESS;
    default: return SQLITE_IOERR;
  }
}

static void format_fault_json(char *z, size_t n) {
  char suffix[512];
  size_t i, j = 0;
  int enabled, op, kind;
  long long after, count, seen, injected;
  pthread_mutex_lock(&g_fmu);
  enabled = g_fault.enabled;
  op = g_fault.op;
  kind = g_fault.kind;
  after = g_fault.after;
  count = g_fault.count;
  seen = g_fault.seen;
  injected = g_fault.injected;
  for (i = 0; g_fault.suffix[i] && j + 2 < sizeof(suffix); i++) {
    char c = g_fault.suffix[i];
    if (c == '"' || c == '\\') suffix[j++] = '\\';
    suffix[j++] = c;
  }
  suffix[j] = 0;
  pthread_mutex_unlock(&g_fmu);
  snprintf(z, n,
           "{\"enabled\":%d,\"op\":\"%s\",\"kind\":\"%s\",\"after\":%lld,"
           "\"count\":%lld,\"seen\":%lld,\"injected\":%lld,\"suffix\":\"%s\"}",
           enabled, fault_op_name(op), fault_kind_name(kind), after, count,
           seen, injected, suffix);
}

/* ---------------- page checksums (CRC32C + magic) ---------------- */

#define PAGE_CKSUM_BYTES 8
#define CRC32C_POLY 0x82F63B78u

/* Slice-by-8 tables: eight independent lookups per 8 bytes shorten the serial
** CRC dependency chain compared with the classic byte-at-a-time loop. */
static uint32_t g_crc32c_table[8][256];
static uint32_t (*g_crc32c_impl)(const unsigned char *p, size_t n);
static pthread_once_t g_crc32c_once = PTHREAD_ONCE_INIT;

static void crc32c_init_table(void) {
  unsigned i;
  int k;
  for (i = 0; i < 256; i++) {
    uint32_t c = i;
    for (k = 0; k < 8; k++) {
      c = (c & 1) ? (CRC32C_POLY ^ (c >> 1)) : (c >> 1);
    }
    g_crc32c_table[0][i] = c;
  }
  for (k = 1; k < 8; k++) {
    for (i = 0; i < 256; i++) {
      uint32_t c = g_crc32c_table[k - 1][i];
      g_crc32c_table[k][i] = (c >> 8) ^ g_crc32c_table[0][c & 0xff];
    }
  }
}

static uint32_t crc32c_slice8(const unsigned char *p, size_t n) {
  uint32_t crc = 0xffffffffu;
  while (n >= 8) {
    uint64_t v = (uint64_t)p[0] | ((uint64_t)p[1] << 8) |
                 ((uint64_t)p[2] << 16) | ((uint64_t)p[3] << 24) |
                 ((uint64_t)p[4] << 32) | ((uint64_t)p[5] << 40) |
                 ((uint64_t)p[6] << 48) | ((uint64_t)p[7] << 56);
    crc ^= (uint32_t)v;
    crc = g_crc32c_table[7][crc & 0xff] ^
          g_crc32c_table[6][(crc >> 8) & 0xff] ^
          g_crc32c_table[5][(crc >> 16) & 0xff] ^
          g_crc32c_table[4][(crc >> 24) & 0xff] ^
          g_crc32c_table[3][(uint32_t)(v >> 32) & 0xff] ^
          g_crc32c_table[2][(uint32_t)(v >> 40) & 0xff] ^
          g_crc32c_table[1][(uint32_t)(v >> 48) & 0xff] ^
          g_crc32c_table[0][(uint32_t)(v >> 56) & 0xff];
    p += 8;
    n -= 8;
  }
  while (n--) crc = g_crc32c_table[0][(crc ^ *p++) & 0xff] ^ (crc >> 8);
  return crc ^ 0xffffffffu;
}

#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
/* SSE4.2 CRC32 instruction, selected at runtime so the extension still loads
** on CPUs without the feature. */
__attribute__((target("sse4.2")))
static uint32_t crc32c_x86_sse42(const unsigned char *p, size_t n) {
  uint64_t crc = 0xffffffffu;
  while (n >= 8) {
    uint64_t v = (uint64_t)p[0] | ((uint64_t)p[1] << 8) |
                 ((uint64_t)p[2] << 16) | ((uint64_t)p[3] << 24) |
                 ((uint64_t)p[4] << 32) | ((uint64_t)p[5] << 40) |
                 ((uint64_t)p[6] << 48) | ((uint64_t)p[7] << 56);
    __asm__("crc32q %1, %0" : "+r"(crc) : "r"(v));
    p += 8;
    n -= 8;
  }
  if (n >= 4) {
    uint32_t v = (uint32_t)p[0] | ((uint32_t)p[1] << 8) |
                 ((uint32_t)p[2] << 16) | ((uint32_t)p[3] << 24);
    __asm__("crc32l %1, %k0" : "+r"(crc) : "r"(v));
    p += 4;
    n -= 4;
  }
  while (n--) {
    unsigned char b = *p++;
    __asm__("crc32b %b1, %k0" : "+r"(crc) : "r"(b));
  }
  return (uint32_t)crc ^ 0xffffffffu;
}
#endif

static void crc32c_init_dispatch(void) {
  crc32c_init_table();
#if defined(__x86_64__) && (defined(__GNUC__) || defined(__clang__))
  if (__builtin_cpu_supports("sse4.2")) {
    g_crc32c_impl = crc32c_x86_sse42;
    return;
  }
#endif
  g_crc32c_impl = crc32c_slice8;
}

static uint32_t crc32c_bytes(const unsigned char *p, size_t n) {
  pthread_once(&g_crc32c_once, crc32c_init_dispatch);
  return g_crc32c_impl(p, n);
}

static int cksum_page_eligible(int iAmt) {
  return iAmt >= 512 && iAmt <= 65536 && (iAmt & (iAmt - 1)) == 0;
}

static int is_sqlite_header_page(const void *zBuf, int iAmt, sqlite3_int64 iOfst) {
  return iOfst == 0 && iAmt >= 100 &&
         memcmp(zBuf, "SQLite format 3", 16) == 0;
}

static void page_checksum_store(unsigned char *page, int n) {
  uint32_t crc = crc32c_bytes(page, (size_t)(n - PAGE_CKSUM_BYTES));
  page[n - 8] = (unsigned char)(crc & 0xff);
  page[n - 7] = (unsigned char)((crc >> 8) & 0xff);
  page[n - 6] = (unsigned char)((crc >> 16) & 0xff);
  page[n - 5] = (unsigned char)((crc >> 24) & 0xff);
  page[n - 4] = 'N';
  page[n - 3] = 'F';
  page[n - 2] = 'C';
  page[n - 1] = 'K';
}

static int page_checksum_verify(const unsigned char *page, int n) {
  uint32_t stored, crc;
  if (page[n - 4] != 'N' || page[n - 3] != 'F' ||
      page[n - 2] != 'C' || page[n - 1] != 'K') {
    return 0;
  }
  stored = (uint32_t)page[n - 8] | ((uint32_t)page[n - 7] << 8) |
           ((uint32_t)page[n - 6] << 16) | ((uint32_t)page[n - 5] << 24);
  crc = crc32c_bytes(page, (size_t)(n - PAGE_CKSUM_BYTES));
  return crc == stored;
}

static pthread_mutex_t g_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t g_cv = PTHREAD_COND_INITIALIZER;
static pthread_mutex_t g_srv_mu = PTHREAD_MUTEX_INITIALIZER;
static int g_leader = 0;
static unsigned long long g_epoch = 0;
static NetFile *g_files = NULL;

/*
** Per-process rollback-journal header cache. Entry cold=1 means the file
** exists but its first byte is zero (safe to treat as not hot). Entries are
** populated by observing journal reads/writes through this VFS, so a fresh
** process always performs at least one real probe per database.
*/
typedef struct JournalEntry {
  char *path;
  int cold;
  struct JournalEntry *next;
} JournalEntry;

static JournalEntry *g_journals = NULL;
static int g_journal_count = 0;
static pthread_mutex_t g_jmu = PTHREAD_MUTEX_INITIALIZER;
#define JOURNAL_CACHE_MAX 256

static int is_journal_path(const char *z) {
  size_t n;
  if (!z) return 0;
  n = strlen(z);
  return n >= 8 && strcmp(z + n - 8, "-journal") == 0;
}

static int journal_is_cached_cold(const char *zPath) {
  JournalEntry *e;
  int cold = 0;
  if (!zPath || !CFG_GET(journal_cache)) return 0;
  pthread_mutex_lock(&g_jmu);
  for (e = g_journals; e; e = e->next) {
    if (strcmp(e->path, zPath) == 0) {
      cold = e->cold;
      break;
    }
  }
  pthread_mutex_unlock(&g_jmu);
  return cold;
}

static void journal_note_state(const char *zPath, int cold) {
  JournalEntry *e, **pp;
  if (!zPath || !CFG_GET(journal_cache)) return;
  pthread_mutex_lock(&g_jmu);
  for (e = g_journals; e; e = e->next) {
    if (strcmp(e->path, zPath) == 0) break;
  }
  if (!e) {
    if (g_journal_count >= JOURNAL_CACHE_MAX) {
      /* Drop the oldest (tail) entry to keep the cache bounded. */
      pp = &g_journals;
      while (*pp && (*pp)->next) pp = &(*pp)->next;
      if (*pp) {
        free((*pp)->path);
        free(*pp);
        *pp = NULL;
        g_journal_count--;
      }
    }
    e = (JournalEntry *)calloc(1, sizeof(JournalEntry));
    if (!e) {
      pthread_mutex_unlock(&g_jmu);
      return;
    }
    e->path = strdup(zPath);
    if (!e->path) {
      free(e);
      pthread_mutex_unlock(&g_jmu);
      return;
    }
    e->next = g_journals;
    g_journals = e;
    g_journal_count++;
  }
  e->cold = cold ? 1 : 0;
  CNT_ADD(journal_marks, 1);
  pthread_mutex_unlock(&g_jmu);
}

static void journal_forget(const char *zPath) {
  JournalEntry *e, **pp;
  if (!zPath) return;
  pthread_mutex_lock(&g_jmu);
  pp = &g_journals;
  while (*pp) {
    e = *pp;
    if (strcmp(e->path, zPath) == 0) {
      *pp = e->next;
      free(e->path);
      free(e);
      g_journal_count--;
      break;
    }
    pp = &e->next;
  }
  pthread_mutex_unlock(&g_jmu);
}

/* Offset of the wrapped file object inside the allocation given by SQLite. */
#define NET_OFFSET ((sizeof(NetFile) + 15) & ~(size_t)15)

struct NetFile {
  sqlite3_file base;
  sqlite3_file *real;
  char *path;
  unsigned long long writes;
  unsigned long long durable;
  int last_rc;
  int sync_ref;
  int in_list;
  int sfd;
  dev_t dev;
  int have_dev;
  int cksm; /* 1 when the database header reserves 8 checksum bytes/page */
  int is_journal; /* cached basename suffix check for journal hot paths */
  NetFile *prev;
  NetFile *next;
};

static void sleep_us(long long us) {
  struct timespec ts;
  if (us <= 0) return;
  ts.tv_sec = (time_t)(us / 1000000);
  ts.tv_nsec = (long)((us % 1000000) * 1000);
  while (nanosleep(&ts, &ts) == -1 && errno == EINTR) {}
}

static void sync_delay(void) {
  long long us = CFG_GET(sync_us);
  if (us <= 0) return;
  if (CFG_GET(serialize)) {
    pthread_mutex_lock(&g_srv_mu);
    sleep_us(us);
    pthread_mutex_unlock(&g_srv_mu);
  } else {
    sleep_us(us);
  }
}

static int real_sync(NetFile *nf, int flags) {
  if (!nf->real || !nf->real->pMethods || !nf->real->pMethods->xSync) {
    return SQLITE_IOERR_FSYNC;
  }
  CNT_ADD(sync_fsync, 1);
  sync_delay();
  return nf->real->pMethods->xSync(nf->real, flags);
}

/* Open (lazily) an independent read-only fd on the same file so the leader
** can issue syncfs(2). Caller must hold g_mu. */
static int ensure_sfd(NetFile *nf) {
  int fd;
  struct stat st;
  if (nf->have_dev) return nf->sfd;
  if (!nf->path) return -1;
  fd = open(nf->path, O_RDONLY | O_CLOEXEC);
  if (fd < 0) return -1;
  if (fstat(fd, &st) != 0) {
    close(fd);
    return -1;
  }
  nf->sfd = fd;
  nf->dev = st.st_dev;
  nf->have_dev = 1;
  return fd;
}

typedef struct Target {
  NetFile *nf;
  unsigned long long target;
  dev_t dev;
} Target;

typedef struct DevEntry {
  dev_t dev;
  int fd;
} DevEntry;

/* Called with g_mu held and g_leader set. May drop and re-acquire g_mu. */
static void run_group_batch(NetFile *leader_nf) {
  struct timespec dl, now;
  long long win = CFG_GET(window_us);
  Target *tg = NULL;
  int nt = 0, cap = 0;
  DevEntry *dv = NULL;
  int nd = 0, dvcap = 0;
  int *drc = NULL;
  NetFile *f;
  int i, j;

  clock_gettime(CLOCK_REALTIME, &dl);
  if (win < 0) win = 0;
  dl.tv_sec += (time_t)(win / 1000000);
  dl.tv_nsec += (long)((win % 1000000) * 1000);
  if (dl.tv_nsec >= 1000000000L) {
    dl.tv_sec++;
    dl.tv_nsec -= 1000000000L;
  }
  for (;;) {
    clock_gettime(CLOCK_REALTIME, &now);
    if (now.tv_sec > dl.tv_sec ||
        (now.tv_sec == dl.tv_sec && now.tv_nsec >= dl.tv_nsec)) {
      break;
    }
    if (pthread_cond_timedwait(&g_cv, &g_mu, &dl) == ETIMEDOUT) break;
  }

  for (f = g_files; f; f = f->next) {
    unsigned long long fw = __atomic_load_n(&f->writes, __ATOMIC_ACQUIRE);
    if (fw > f->durable && ensure_sfd(f) >= 0) {
      if (nt == cap) {
        int ncap = cap ? cap * 2 : 16;
        Target *ntg = realloc(tg, (size_t)ncap * sizeof(Target));
        if (!ntg) break;
        tg = ntg;
        cap = ncap;
      }
      tg[nt].nf = f;
      tg[nt].target = fw;
      tg[nt].dev = f->dev;
      f->sync_ref++;
      nt++;
    }
  }

  /* If the leader's own file could not be captured (e.g. no path), fall back
  ** to a direct fsync for it so it never spins. */
  if (nt == 0 && leader_nf &&
      __atomic_load_n(&leader_nf->writes, __ATOMIC_ACQUIRE) > leader_nf->durable) {
    unsigned long long lw;
    pthread_mutex_unlock(&g_mu);
    i = real_sync(leader_nf, 0);
    lw = __atomic_load_n(&leader_nf->writes, __ATOMIC_ACQUIRE);
    pthread_mutex_lock(&g_mu);
    if (leader_nf->in_list && lw > leader_nf->durable) {
      leader_nf->durable = lw;
      leader_nf->last_rc = i;
    }
    g_leader = 0;
    g_epoch++;
    pthread_cond_broadcast(&g_cv);
    free(tg);
    return;
  }

  for (i = 0; i < nt; i++) {
    int found = 0;
    for (j = 0; j < nd; j++) {
      if (dv[j].dev == tg[i].dev) {
        found = 1;
        break;
      }
    }
    if (!found) {
      if (nd == dvcap) {
        int ncap = dvcap ? dvcap * 2 : 8;
        DevEntry *ndv = realloc(dv, (size_t)ncap * sizeof(DevEntry));
        if (!ndv) continue;
        dv = ndv;
        dvcap = ncap;
      }
      dv[nd].dev = tg[i].dev;
      dv[nd].fd = tg[i].nf->sfd;
      nd++;
    }
  }
  drc = calloc((size_t)(nd ? nd : 1), sizeof(int));

  pthread_mutex_unlock(&g_mu);

  for (j = 0; j < nd; j++) {
    long r;
    sync_delay();
    CNT_ADD(sync_syncfs, 1);
    r = syscall(SYS_syncfs, dv[j].fd);
    if (drc) drc[j] = (r == 0) ? SQLITE_OK : SQLITE_IOERR_FSYNC;
  }
  CNT_ADD(group_batches, 1);

  pthread_mutex_lock(&g_mu);
  for (i = 0; i < nt; i++) {
    int rc = SQLITE_OK;
    for (j = 0; j < nd; j++) {
      if (dv[j].dev == tg[i].dev) {
        rc = drc ? drc[j] : SQLITE_OK;
        break;
      }
    }
    if (tg[i].nf->in_list) {
      if (tg[i].target > tg[i].nf->durable) {
        tg[i].nf->durable = tg[i].target;
      }
      tg[i].nf->last_rc = rc;
    }
    tg[i].nf->sync_ref--;
  }
  g_leader = 0;
  g_epoch++;
  pthread_cond_broadcast(&g_cv);
  free(tg);
  free(dv);
  free(drc);
}

static int net_sync(NetFile *nf, int flags) {
  unsigned long long need;
  int rc = SQLITE_OK;

  CNT_ADD(syncs, 1);
  if (!CFG_GET(group)) return real_sync(nf, flags);

  pthread_mutex_lock(&g_mu);
  if (!nf->in_list) {
    pthread_mutex_unlock(&g_mu);
    return real_sync(nf, flags);
  }
  need = __atomic_load_n(&nf->writes, __ATOMIC_ACQUIRE);
  if (need == 0 || need <= nf->durable) {
    rc = (need <= nf->durable && need != 0) ? nf->last_rc : SQLITE_OK;
    if (need == 0) {
      rc = SQLITE_OK;
      pthread_mutex_unlock(&g_mu);
      return real_sync(nf, flags);
    }
    pthread_mutex_unlock(&g_mu);
    return rc;
  }
  if (ensure_sfd(nf) < 0) {
    pthread_mutex_unlock(&g_mu);
    return real_sync(nf, flags);
  }
  for (;;) {
    if (nf->durable >= need) {
      rc = nf->last_rc;
      break;
    }
    if (!g_leader) {
      g_leader = 1;
      run_group_batch(nf);
    } else {
      pthread_cond_wait(&g_cv, &g_mu);
    }
  }
  pthread_mutex_unlock(&g_mu);
  return rc;
}

/* ---------------- sqlite3_io_methods wrappers ---------------- */

static int nxClose(sqlite3_file *pFile) {
  NetFile *nf = (NetFile *)pFile;
  int rc = SQLITE_OK;
  pthread_mutex_lock(&g_mu);
  while (nf->sync_ref > 0) pthread_cond_wait(&g_cv, &g_mu);
  if (nf->in_list) {
    if (nf->prev) nf->prev->next = nf->next;
    else g_files = nf->next;
    if (nf->next) nf->next->prev = nf->prev;
    nf->in_list = 0;
  }
  pthread_mutex_unlock(&g_mu);
  if (nf->real && nf->real->pMethods && nf->real->pMethods->xClose) {
    rc = nf->real->pMethods->xClose(nf->real);
  }
  if (nf->sfd >= 0) close(nf->sfd);
  free(nf->path);
  nf->path = NULL;
  return rc;
}

static int nxRead(sqlite3_file *pFile, void *zBuf, int iAmt, sqlite3_int64 iOfst) {
  NetFile *nf = (NetFile *)pFile;
  int rc;
  int timed = CFG_GET(timing) != 0;
  unsigned long long t0 = timed ? mono_ns() : 0;
  int kind;
  CNT_ADD(reads, 1);
  kind = fault_check(FO_READ, nf->path);
  if (kind == FK_SHORT_READ) {
    int half = iAmt / 2;
    if (half < 1) half = 1;
    rc = nf->real->pMethods->xRead(nf->real, zBuf, half, iOfst);
    if (rc == SQLITE_OK || rc == SQLITE_IOERR_SHORT_READ) {
      memset((char *)zBuf + half, 0, (size_t)(iAmt - half));
      rc = SQLITE_IOERR_SHORT_READ;
    }
  } else if (kind) {
    rc = fault_error_code(FO_READ, kind);
  } else {
    rc = nf->real->pMethods->xRead(nf->real, zBuf, iAmt, iOfst);
  }
  if (rc == SQLITE_OK) {
    if (is_sqlite_header_page(zBuf, iAmt, iOfst)) {
      nf->cksm = (((const unsigned char *)zBuf)[20] == PAGE_CKSUM_BYTES) ? 1 : 0;
    }
    if (cksum_page_eligible(iAmt)) {
      if (nf->cksm) {
        if (CFG_GET(page_checksum)) {
          CNT_ADD(page_checks_verified, 1);
          if (!page_checksum_verify((const unsigned char *)zBuf, iAmt)) {
            CNT_ADD(page_checks_mismatch, 1);
            sqlite3_log(SQLITE_IOERR_DATA,
                        "netvfs checksum mismatch at offset %lld of \"%s\"",
                        (long long)iOfst, nf->path ? nf->path : "?");
            rc = SQLITE_IOERR_DATA;
          }
        }
      } else {
        CNT_ADD(page_checks_skipped, 1);
      }
    }
  }
  if (nf->is_journal && iOfst == 0 && iAmt >= 1) {
    if (rc == SQLITE_OK) {
      journal_note_state(nf->path, ((const unsigned char *)zBuf)[0] == 0);
    } else if (rc == SQLITE_IOERR_SHORT_READ) {
      journal_note_state(nf->path, 1);
    }
  }
  if (timed) hist_record(H_READ, mono_ns() - t0);
  return rc;
}

static int raw_write(NetFile *nf, const void *zBuf, int iAmt, sqlite3_int64 iOfst) {
  return nf->real->pMethods->xWrite(nf->real, zBuf, iAmt, iOfst);
}

static int nxWrite(sqlite3_file *pFile, const void *zBuf, int iAmt,
                   sqlite3_int64 iOfst) {
  NetFile *nf = (NetFile *)pFile;
  long long wu = CFG_GET(write_us);
  int timed = CFG_GET(timing) != 0;
  unsigned long long t0 = timed ? mono_ns() : 0;
  int kind;
  int rc;
  if (wu > 0) sleep_us(wu);
  if (is_sqlite_header_page(zBuf, iAmt, iOfst)) {
    nf->cksm = (((const unsigned char *)zBuf)[20] == PAGE_CKSUM_BYTES) ? 1 : 0;
  }
  if (nf->cksm && cksum_page_eligible(iAmt)) {
    page_checksum_store((unsigned char *)zBuf, iAmt);
    CNT_ADD(page_checks_written, 1);
  }
  kind = fault_check(FO_WRITE, nf->path);
  if (kind == FK_SHORT_WRITE || kind == FK_TORN_WRITE) {
    int half = iAmt / 2;
    if (half < 1) half = 1;
    rc = raw_write(nf, zBuf, half, iOfst);
    if (rc == SQLITE_OK && kind == FK_TORN_WRITE) {
      char *zeros = (char *)calloc(1, (size_t)(iAmt - half));
      if (zeros) {
        rc = raw_write(nf, zeros, iAmt - half, iOfst + half);
        free(zeros);
      } else {
        rc = SQLITE_NOMEM;
      }
    }
    if (rc == SQLITE_OK) rc = SQLITE_IOERR_WRITE;
  } else if (kind) {
    rc = fault_error_code(FO_WRITE, kind);
  } else {
    rc = raw_write(nf, zBuf, iAmt, iOfst);
  }
  CNT_ADD(writes, 1);
  CNT_ADD(write_bytes, (unsigned long long)iAmt);
  if (rc == SQLITE_OK) {
    __atomic_fetch_add(&nf->writes, 1, __ATOMIC_RELEASE);
    if (nf->is_journal) {
      int cold = iOfst == 0 && iAmt >= 1 && ((const unsigned char *)zBuf)[0] == 0;
      journal_note_state(nf->path, cold);
    }
  }
  if (timed) hist_record(H_WRITE, mono_ns() - t0);
  return rc;
}

static int nxTruncate(sqlite3_file *pFile, sqlite3_int64 size) {
  NetFile *nf = (NetFile *)pFile;
  int timed = CFG_GET(timing) != 0;
  unsigned long long t0 = timed ? mono_ns() : 0;
  int kind;
  int rc;
  CNT_ADD(truncates, 1);
  kind = fault_check(FO_TRUNCATE, nf->path);
  if (kind) rc = fault_error_code(FO_TRUNCATE, kind);
  else rc = nf->real->pMethods->xTruncate(nf->real, size);
  if (rc == SQLITE_OK) {
    __atomic_fetch_add(&nf->writes, 1, __ATOMIC_RELEASE);
    if (size == 0) nf->cksm = 0;
    if (nf->is_journal) {
      if (size == 0) journal_note_state(nf->path, 1);
      else journal_forget(nf->path);
    }
  }
  if (timed) hist_record(H_TRUNCATE, mono_ns() - t0);
  return rc;
}

static int nxSync(sqlite3_file *pFile, int flags) {
  NetFile *nf = (NetFile *)pFile;
  int timed = CFG_GET(timing) != 0;
  unsigned long long t0 = timed ? mono_ns() : 0;
  int kind = fault_check(FO_SYNC, nf->path);
  int rc;
  if (kind) {
    CNT_ADD(syncs, 1);
    rc = fault_error_code(FO_SYNC, kind);
  } else {
    rc = net_sync(nf, flags);
  }
  if (timed) hist_record(H_SYNC, mono_ns() - t0);
  return rc;
}

static int nxFileSize(sqlite3_file *pFile, sqlite3_int64 *pSize) {
  NetFile *nf = (NetFile *)pFile;
  return nf->real->pMethods->xFileSize(nf->real, pSize);
}

static int nxLock(sqlite3_file *pFile, int eLock) {
  NetFile *nf = (NetFile *)pFile;
  long long lu = CFG_GET(lock_us);
  int timed = CFG_GET(timing) != 0;
  unsigned long long t0 = timed ? mono_ns() : 0;
  int kind;
  int rc;
  CNT_ADD(locks, 1);
  if (lu > 0) sleep_us(lu);
  kind = fault_check(FO_LOCK, nf->path);
  if (kind) rc = fault_error_code(FO_LOCK, kind);
  else rc = nf->real->pMethods->xLock(nf->real, eLock);
  if (timed) hist_record(H_LOCK, mono_ns() - t0);
  return rc;
}

static int nxUnlock(sqlite3_file *pFile, int eLock) {
  NetFile *nf = (NetFile *)pFile;
  long long lu = CFG_GET(lock_us);
  int timed = CFG_GET(timing) != 0;
  unsigned long long t0 = timed ? mono_ns() : 0;
  int kind;
  int rc;
  CNT_ADD(unlocks, 1);
  if (lu > 0) sleep_us(lu);
  kind = fault_check(FO_UNLOCK, nf->path);
  if (kind) rc = fault_error_code(FO_UNLOCK, kind);
  else rc = nf->real->pMethods->xUnlock(nf->real, eLock);
  if (timed) hist_record(H_UNLOCK, mono_ns() - t0);
  return rc;
}

static int nxCheckReservedLock(sqlite3_file *pFile, int *pResOut) {
  NetFile *nf = (NetFile *)pFile;
  return nf->real->pMethods->xCheckReservedLock(nf->real, pResOut);
}

static int nxFileControl(sqlite3_file *pFile, int op, void *pArg) {
  NetFile *nf = (NetFile *)pFile;
  return nf->real->pMethods->xFileControl(nf->real, op, pArg);
}

static int nxSectorSize(sqlite3_file *pFile) {
  NetFile *nf = (NetFile *)pFile;
  return nf->real->pMethods->xSectorSize(nf->real);
}

static int nxDeviceCharacteristics(sqlite3_file *pFile) {
  NetFile *nf = (NetFile *)pFile;
  return nf->real->pMethods->xDeviceCharacteristics(nf->real);
}

static int nxShmMap(sqlite3_file *pFile, int iPg, int pgsz, int bExtend,
                    void volatile **pp) {
  NetFile *nf = (NetFile *)pFile;
  if (!nf->real->pMethods->xShmMap) return SQLITE_IOERR_SHMMAP;
  return nf->real->pMethods->xShmMap(nf->real, iPg, pgsz, bExtend, pp);
}

static int nxShmLock(sqlite3_file *pFile, int offset, int n, int flags) {
  NetFile *nf = (NetFile *)pFile;
  if (!nf->real->pMethods->xShmLock) return SQLITE_IOERR_SHMLOCK;
  return nf->real->pMethods->xShmLock(nf->real, offset, n, flags);
}

static void nxShmBarrier(sqlite3_file *pFile) {
  NetFile *nf = (NetFile *)pFile;
  if (nf->real->pMethods->xShmBarrier) nf->real->pMethods->xShmBarrier(nf->real);
}

static int nxShmUnmap(sqlite3_file *pFile, int deleteFlag) {
  NetFile *nf = (NetFile *)pFile;
  if (!nf->real->pMethods->xShmUnmap) return SQLITE_OK;
  return nf->real->pMethods->xShmUnmap(nf->real, deleteFlag);
}

static int nxFetch(sqlite3_file *pFile, sqlite3_int64 iOfst, int iAmt,
                   void **pp) {
  NetFile *nf = (NetFile *)pFile;
  if (!nf->real->pMethods->xFetch) return SQLITE_OK;
  return nf->real->pMethods->xFetch(nf->real, iOfst, iAmt, pp);
}

static int nxUnfetch(sqlite3_file *pFile, sqlite3_int64 iOfst, void *p) {
  NetFile *nf = (NetFile *)pFile;
  if (!nf->real->pMethods->xUnfetch) return SQLITE_OK;
  return nf->real->pMethods->xUnfetch(nf->real, iOfst, p);
}

static const sqlite3_io_methods g_io_methods = {
  3,              /* iVersion */
  nxClose,
  nxRead,
  nxWrite,
  nxTruncate,
  nxSync,
  nxFileSize,
  nxLock,
  nxUnlock,
  nxCheckReservedLock,
  nxFileControl,
  nxSectorSize,
  nxDeviceCharacteristics,
  nxShmMap,
  nxShmLock,
  nxShmBarrier,
  nxShmUnmap,
  nxFetch,
  nxUnfetch
};

/* ---------------- sqlite3_vfs wrappers ---------------- */

static int nxOpen(sqlite3_vfs *pVfs, const char *zName, sqlite3_file *pFile,
                  int flags, int *pOutFlags) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  NetFile *nf = (NetFile *)pFile;
  int timed = CFG_GET(timing) != 0;
  unsigned long long t0 = timed ? mono_ns() : 0;
  int kind;
  int rc;
  long long mu = CFG_GET(meta_us);
  CNT_ADD(opens, 1);
  if (mu > 0) sleep_us(mu);
  kind = fault_check(FO_OPEN, zName);
  if (kind) {
    rc = fault_error_code(FO_OPEN, kind);
  } else {
    memset(nf, 0, sizeof(NetFile));
    nf->real = (sqlite3_file *)((char *)pFile + NET_OFFSET);
    nf->sfd = -1;
    nf->last_rc = SQLITE_OK;
    nf->is_journal = is_journal_path(zName);
    rc = realv->xOpen(realv, zName, nf->real, flags, pOutFlags);
    if (rc == SQLITE_OK) {
      nf->base.pMethods = &g_io_methods;
      if (zName) nf->path = strdup(zName);
      pthread_mutex_lock(&g_mu);
      nf->in_list = 1;
      nf->next = g_files;
      nf->prev = NULL;
      if (g_files) g_files->prev = nf;
      g_files = nf;
      pthread_mutex_unlock(&g_mu);
    }
  }
  if (timed) hist_record(H_OPEN, mono_ns() - t0);
  return rc;
}

static int nxDelete(sqlite3_vfs *pVfs, const char *zName, int syncDir) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  long long mu = CFG_GET(meta_us);
  int timed = CFG_GET(timing) != 0;
  unsigned long long t0 = timed ? mono_ns() : 0;
  int kind;
  int rc;
  CNT_ADD(deletes, 1);
  if (mu > 0) sleep_us(mu);
  if (is_journal_path(zName)) journal_forget(zName);
  kind = fault_check(FO_DELETE, zName);
  if (kind) rc = fault_error_code(FO_DELETE, kind);
  else rc = realv->xDelete(realv, zName, syncDir);
  if (timed) hist_record(H_DELETE, mono_ns() - t0);
  return rc;
}

static int nxAccess(sqlite3_vfs *pVfs, const char *zName, int flags, int *pResOut) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  long long mu = CFG_GET(meta_us);
  int timed = CFG_GET(timing) != 0;
  unsigned long long t0 = timed ? mono_ns() : 0;
  int kind;
  int rc;
  CNT_ADD(accesses, 1);
  if (flags == SQLITE_ACCESS_EXISTS && is_journal_path(zName) &&
      journal_is_cached_cold(zName)) {
    CNT_ADD(journal_skips, 1);
    *pResOut = 0;
    if (timed) hist_record(H_ACCESS, mono_ns() - t0);
    return SQLITE_OK;
  }
  if (mu > 0) sleep_us(mu);
  kind = fault_check(FO_ACCESS, zName);
  if (kind) rc = fault_error_code(FO_ACCESS, kind);
  else rc = realv->xAccess(realv, zName, flags, pResOut);
  if (timed) hist_record(H_ACCESS, mono_ns() - t0);
  return rc;
}

static int nxFullPathname(sqlite3_vfs *pVfs, const char *zName, int nOut, char *zOut) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  return realv->xFullPathname(realv, zName, nOut, zOut);
}

static void *nxDlOpen(sqlite3_vfs *pVfs, const char *zFilename) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  return realv->xDlOpen ? realv->xDlOpen(realv, zFilename) : NULL;
}

static void nxDlError(sqlite3_vfs *pVfs, int nByte, char *zErrMsg) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  if (realv->xDlError) realv->xDlError(realv, nByte, zErrMsg);
  else if (nByte > 0) zErrMsg[0] = 0;
}

static void (*nxDlSym(sqlite3_vfs *pVfs, void *p, const char *zSymbol))(void) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  if (!realv->xDlSym) return NULL;
  return realv->xDlSym(realv, p, zSymbol);
}

static void nxDlClose(sqlite3_vfs *pVfs, void *p) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  if (realv->xDlClose) realv->xDlClose(realv, p);
}

static int nxRandomness(sqlite3_vfs *pVfs, int nByte, char *zOut) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  return realv->xRandomness(realv, nByte, zOut);
}

static int nxSleep(sqlite3_vfs *pVfs, int microseconds) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  return realv->xSleep(realv, microseconds);
}

static int nxCurrentTime(sqlite3_vfs *pVfs, double *pTime) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  return realv->xCurrentTime(realv, pTime);
}

static int nxGetLastError(sqlite3_vfs *pVfs, int nByte, char *zErrMsg) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  if (!realv->xGetLastError) return 0;
  return realv->xGetLastError(realv, nByte, zErrMsg);
}

static int nxCurrentTimeInt64(sqlite3_vfs *pVfs, sqlite3_int64 *pTime) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  if (realv->xCurrentTimeInt64) return realv->xCurrentTimeInt64(realv, pTime);
  return SQLITE_OK;
}

static int nxSetSystemCall(sqlite3_vfs *pVfs, const char *zName,
                           sqlite3_syscall_ptr pCall) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  if (!realv->xSetSystemCall) return SQLITE_OK;
  return realv->xSetSystemCall(realv, zName, pCall);
}

static sqlite3_syscall_ptr nxGetSystemCall(sqlite3_vfs *pVfs, const char *zName) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  if (!realv->xGetSystemCall) return NULL;
  return realv->xGetSystemCall(realv, zName);
}

static const char *nxNextSystemCall(sqlite3_vfs *pVfs, const char *zName) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  if (!realv->xNextSystemCall) return NULL;
  return realv->xNextSystemCall(realv, zName);
}

static sqlite3_vfs g_vfs;
static int g_vfs_registered = 0;
static pthread_mutex_t g_reg_mu = PTHREAD_MUTEX_INITIALIZER;

static void ensure_vfs(void) {
  sqlite3_vfs *realv;
  pthread_mutex_lock(&g_reg_mu);
  if (g_vfs_registered) {
    pthread_mutex_unlock(&g_reg_mu);
    return;
  }
  realv = sqlite3_vfs_find("unix");
  if (!realv) realv = sqlite3_vfs_find(NULL);
  memset(&g_vfs, 0, sizeof(g_vfs));
  g_vfs.iVersion = 3;
  g_vfs.szOsFile = realv->szOsFile + (int)NET_OFFSET;
  g_vfs.mxPathname = realv->mxPathname;
  g_vfs.zName = "netvfs";
  g_vfs.pAppData = realv;
  g_vfs.xOpen = nxOpen;
  g_vfs.xDelete = nxDelete;
  g_vfs.xAccess = nxAccess;
  g_vfs.xFullPathname = nxFullPathname;
  g_vfs.xDlOpen = nxDlOpen;
  g_vfs.xDlError = nxDlError;
  g_vfs.xDlSym = nxDlSym;
  g_vfs.xDlClose = nxDlClose;
  g_vfs.xRandomness = nxRandomness;
  g_vfs.xSleep = nxSleep;
  g_vfs.xCurrentTime = nxCurrentTime;
  g_vfs.xGetLastError = nxGetLastError;
  g_vfs.xCurrentTimeInt64 = nxCurrentTimeInt64;
  g_vfs.xSetSystemCall = nxSetSystemCall;
  g_vfs.xGetSystemCall = nxGetSystemCall;
  g_vfs.xNextSystemCall = nxNextSystemCall;
  sqlite3_vfs_register(&g_vfs, 0);
  g_vfs_registered = 1;
  pthread_mutex_unlock(&g_reg_mu);
}

/* ---------------- SQL functions ---------------- */

static void fn_stats(sqlite3_context *ctx, int argc, sqlite3_value **argv) {
  char *z;
  char faultJson[1024];
  (void)argc;
  (void)argv;
  format_fault_json(faultJson, sizeof(faultJson));
  z = sqlite3_mprintf(
      "{\"cfg\":{\"sync_us\":%lld,\"meta_us\":%lld,\"write_us\":%lld,"
      "\"lock_us\":%lld,\"window_us\":%lld,\"group\":%lld,\"serialize\":%lld,"
      "\"journal_cache\":%lld,\"timing\":%lld,\"page_checksum\":%lld},"
      "\"cnt\":{\"opens\":%llu,\"deletes\":%llu,\"accesses\":%llu,"
      "\"reads\":%llu,\"writes\":%llu,\"write_bytes\":%llu,"
      "\"truncates\":%llu,\"locks\":%llu,\"unlocks\":%llu,"
      "\"syncs\":%llu,\"sync_fsync\":%llu,\"sync_syncfs\":%llu,"
      "\"group_batches\":%llu,\"journal_skips\":%llu,"
      "\"journal_marks\":%llu,\"page_checks_written\":%llu,"
      "\"page_checks_verified\":%llu,\"page_checks_mismatch\":%llu,"
      "\"page_checks_skipped\":%llu},"
      "\"fault\":%s}",
      CFG_GET(sync_us), CFG_GET(meta_us), CFG_GET(write_us),
      CFG_GET(lock_us), CFG_GET(window_us), CFG_GET(group),
      CFG_GET(serialize), CFG_GET(journal_cache), CFG_GET(timing),
      CFG_GET(page_checksum),
      CNT_GET(opens), CNT_GET(deletes), CNT_GET(accesses),
      CNT_GET(reads), CNT_GET(writes), CNT_GET(write_bytes),
      CNT_GET(truncates), CNT_GET(locks), CNT_GET(unlocks),
      CNT_GET(syncs), CNT_GET(sync_fsync), CNT_GET(sync_syncfs),
      CNT_GET(group_batches), CNT_GET(journal_skips),
      CNT_GET(journal_marks), CNT_GET(page_checks_written),
      CNT_GET(page_checks_verified), CNT_GET(page_checks_mismatch),
      CNT_GET(page_checks_skipped), faultJson);
  sqlite3_result_text(ctx, z, -1, sqlite3_free);
}

static void fn_reset(sqlite3_context *ctx, int argc, sqlite3_value **argv) {
  (void)argc;
  (void)argv;
  g_cnt.opens = 0;
  g_cnt.deletes = 0;
  g_cnt.accesses = 0;
  g_cnt.reads = 0;
  g_cnt.writes = 0;
  g_cnt.write_bytes = 0;
  g_cnt.truncates = 0;
  g_cnt.locks = 0;
  g_cnt.unlocks = 0;
  g_cnt.syncs = 0;
  g_cnt.sync_fsync = 0;
  g_cnt.sync_syncfs = 0;
  g_cnt.group_batches = 0;
  g_cnt.journal_skips = 0;
  g_cnt.journal_marks = 0;
  g_cnt.page_checks_written = 0;
  g_cnt.page_checks_verified = 0;
  g_cnt.page_checks_mismatch = 0;
  g_cnt.page_checks_skipped = 0;
  memset(g_hist, 0, sizeof(g_hist));
  pthread_mutex_lock(&g_fmu);
  __atomic_store_n(&g_fault.enabled, 0, __ATOMIC_RELEASE);
  g_fault.op = 0;
  g_fault.kind = 0;
  g_fault.after = 0;
  g_fault.count = 0;
  g_fault.seen = 0;
  g_fault.injected = 0;
  g_fault.suffix[0] = 0;
  pthread_mutex_unlock(&g_fmu);
  sqlite3_result_int(ctx, 1);
}

static void fn_hist(sqlite3_context *ctx, int argc, sqlite3_value **argv) {
  JsonBuf jb = { NULL, 0, 0, 0 };
  int op, b;
  (void)argc;
  (void)argv;
  jb_appendf(&jb, "{\"ops\":{");
  for (op = 0; op < H_NUM; op++) {
    const HistStat *h = &g_hist[op];
    unsigned long long count = __atomic_load_n(&h->count, __ATOMIC_RELAXED);
    if (op) jb_appendf(&jb, ",");
    jb_appendf(
        &jb,
        "\"%s\":{\"count\":%llu,\"min_ns\":%llu,\"max_ns\":%llu,"
        "\"sum_ns\":%llu,\"p50_ns\":%llu,\"p90_ns\":%llu,\"p99_ns\":%llu,"
        "\"buckets\":[",
        hist_op_name(op), count,
        count ? __atomic_load_n(&h->min_ns, __ATOMIC_RELAXED) : 0ULL,
        count ? __atomic_load_n(&h->max_ns, __ATOMIC_RELAXED) : 0ULL,
        __atomic_load_n(&h->sum_ns, __ATOMIC_RELAXED),
        hist_percentile(h, 50), hist_percentile(h, 90),
        hist_percentile(h, 99));
    for (b = 0; b < HIST_BUCKETS; b++) {
      jb_appendf(&jb, b ? ",%llu" : "%llu",
                 __atomic_load_n(&h->buckets[b], __ATOMIC_RELAXED));
    }
    jb_appendf(&jb, "]}");
  }
  jb_appendf(&jb, "}}");
  if (jb.oom || !jb.p) {
    free(jb.p);
    sqlite3_result_error_nomem(ctx);
    return;
  }
  sqlite3_result_text(ctx, jb.p, (int)jb.len, SQLITE_TRANSIENT);
  free(jb.p);
}

static void fn_fault(sqlite3_context *ctx, int argc, sqlite3_value **argv) {
  const char *cmd;
  if (argc == 0) {
    char z[1024];
    format_fault_json(z, sizeof(z));
    sqlite3_result_text(ctx, z, -1, SQLITE_TRANSIENT);
    return;
  }
  cmd = sqlite3_value_type(argv[0]) == SQLITE_TEXT
            ? (const char *)sqlite3_value_text(argv[0])
            : NULL;
  if (argc == 1 && cmd && strcmp(cmd, "status") == 0) {
    char z[1024];
    format_fault_json(z, sizeof(z));
    sqlite3_result_text(ctx, z, -1, SQLITE_TRANSIENT);
    return;
  }
  if (argc == 1 && cmd) {
    if (strcmp(cmd, "off") == 0 || strcmp(cmd, "none") == 0 ||
        strcmp(cmd, "reset") == 0) {
      pthread_mutex_lock(&g_fmu);
      __atomic_store_n(&g_fault.enabled, 0, __ATOMIC_RELEASE);
      g_fault.op = 0;
      g_fault.kind = 0;
      g_fault.after = 0;
      g_fault.count = 0;
      g_fault.suffix[0] = 0;
      pthread_mutex_unlock(&g_fmu);
      sqlite3_result_int(ctx, 1);
      return;
    }
    sqlite3_result_error(
        ctx,
        "usage: netvfs_fault(op, after, kind[, count[, path_suffix]]) | 'off' | 'status'",
        -1);
    return;
  }
  if (argc < 3 || argc > 5 || sqlite3_value_type(argv[0]) != SQLITE_TEXT ||
      sqlite3_value_type(argv[2]) != SQLITE_TEXT) {
    sqlite3_result_error(
        ctx,
        "usage: netvfs_fault(op, after, kind[, count[, path_suffix]])",
        -1);
    return;
  }
  {
    int op = fault_op_code((const char *)sqlite3_value_text(argv[0]));
    int kind = fault_kind_code((const char *)sqlite3_value_text(argv[2]));
    long long after = sqlite3_value_int64(argv[1]);
    long long count = argc >= 4 ? sqlite3_value_int64(argv[3]) : 1;
    const char *suffix = NULL;
    if (!op) {
      sqlite3_result_error(ctx, "netvfs_fault: unknown op", -1);
      return;
    }
    if (!kind) {
      sqlite3_result_error(ctx, "netvfs_fault: unknown kind", -1);
      return;
    }
    if (after < 0) after = 0;
    if (count < 1) count = 1;
    if (argc >= 5 && sqlite3_value_type(argv[4]) == SQLITE_TEXT) {
      suffix = (const char *)sqlite3_value_text(argv[4]);
    }
    pthread_mutex_lock(&g_fmu);
    g_fault.op = op;
    g_fault.kind = kind;
    g_fault.after = after;
    g_fault.count = count;
    g_fault.seen = 0;
    g_fault.injected = 0;
    if (suffix && suffix[0]) {
      snprintf(g_fault.suffix, sizeof(g_fault.suffix), "%s", suffix);
    } else {
      g_fault.suffix[0] = 0;
    }
    __atomic_store_n(&g_fault.enabled, 1, __ATOMIC_RELEASE);
    pthread_mutex_unlock(&g_fmu);
    sqlite3_result_int(ctx, 1);
  }
}

static void fn_reserve_bytes(sqlite3_context *ctx, int argc, sqlite3_value **argv) {
  sqlite3 *db = sqlite3_context_db_handle(ctx);
  const char *schema = "main";
  int nByte = PAGE_CKSUM_BYTES;
  int rc;
  if (argc >= 1 && sqlite3_value_type(argv[0]) == SQLITE_TEXT) {
    schema = (const char *)sqlite3_value_text(argv[0]);
  }
  rc = sqlite3_file_control(db, schema, SQLITE_FCNTL_RESERVE_BYTES, &nByte);
  if (rc != SQLITE_OK) {
    sqlite3_result_error_code(ctx, rc);
    return;
  }
  sqlite3_result_int(ctx, PAGE_CKSUM_BYTES);
}

static void fn_config(sqlite3_context *ctx, int argc, sqlite3_value **argv) {
  const char *k;
  long long v;
  if (argc < 1 || argc > 2 || sqlite3_value_type(argv[0]) != SQLITE_TEXT) {
    sqlite3_result_error(ctx, "usage: netvfs_config(key [, value])", -1);
    return;
  }
  k = (const char *)sqlite3_value_text(argv[0]);
  if (argc == 2) {
    v = sqlite3_value_int64(argv[1]);
    if (strcmp(k, "sync_us") == 0) CFG_SET(sync_us, v);
    else if (strcmp(k, "meta_us") == 0) CFG_SET(meta_us, v);
    else if (strcmp(k, "write_us") == 0) CFG_SET(write_us, v);
    else if (strcmp(k, "lock_us") == 0) CFG_SET(lock_us, v);
    else if (strcmp(k, "window_us") == 0) CFG_SET(window_us, v);
    else if (strcmp(k, "group") == 0) CFG_SET(group, v ? 1 : 0);
    else if (strcmp(k, "serialize") == 0) CFG_SET(serialize, v ? 1 : 0);
    else if (strcmp(k, "journal_cache") == 0) CFG_SET(journal_cache, v ? 1 : 0);
    else if (strcmp(k, "timing") == 0) CFG_SET(timing, v ? 1 : 0);
    else if (strcmp(k, "page_checksum") == 0) CFG_SET(page_checksum, v ? 1 : 0);
    else {
      sqlite3_result_error(ctx, "unknown netvfs config key", -1);
      return;
    }
  }
  if (strcmp(k, "sync_us") == 0) v = CFG_GET(sync_us);
  else if (strcmp(k, "meta_us") == 0) v = CFG_GET(meta_us);
  else if (strcmp(k, "write_us") == 0) v = CFG_GET(write_us);
  else if (strcmp(k, "lock_us") == 0) v = CFG_GET(lock_us);
  else if (strcmp(k, "window_us") == 0) v = CFG_GET(window_us);
  else if (strcmp(k, "group") == 0) v = CFG_GET(group);
  else if (strcmp(k, "serialize") == 0) v = CFG_GET(serialize);
  else if (strcmp(k, "journal_cache") == 0) v = CFG_GET(journal_cache);
  else if (strcmp(k, "timing") == 0) v = CFG_GET(timing);
  else if (strcmp(k, "page_checksum") == 0) v = CFG_GET(page_checksum);
  else {
    sqlite3_result_error(ctx, "unknown netvfs config key", -1);
    return;
  }
  sqlite3_result_int64(ctx, v);
}

#ifdef _WIN32
__declspec(dllexport)
#endif
int sqlite3_netvfs_init(sqlite3 *db, char **pzErrMsg,
                        const sqlite3_api_routines *pApi) {
  int rc;
  (void)pzErrMsg;
  SQLITE_EXTENSION_INIT2(pApi);
  ensure_vfs();
  rc = sqlite3_create_function(db, "netvfs_stats", 0,
                               SQLITE_UTF8 | SQLITE_DETERMINISTIC, 0,
                               fn_stats, 0, 0);
  if (rc == SQLITE_OK) {
    rc = sqlite3_create_function(db, "netvfs_reset", 0, SQLITE_UTF8, 0,
                                 fn_reset, 0, 0);
  }
  if (rc == SQLITE_OK) {
    rc = sqlite3_create_function(db, "netvfs_config", -1, SQLITE_UTF8, 0,
                                 fn_config, 0, 0);
  }
  if (rc == SQLITE_OK) {
    rc = sqlite3_create_function(db, "netvfs_hist", 0, SQLITE_UTF8, 0,
                                 fn_hist, 0, 0);
  }
  if (rc == SQLITE_OK) {
    rc = sqlite3_create_function(db, "netvfs_fault", -1, SQLITE_UTF8, 0,
                                 fn_fault, 0, 0);
  }
  if (rc == SQLITE_OK) {
    rc = sqlite3_create_function(db, "netvfs_reserve_bytes", -1, SQLITE_UTF8, 0,
                                 fn_reserve_bytes, 0, 0);
  }
  return rc;
}
