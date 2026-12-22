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
**   netvfs_stats()            -> JSON text with config + counters
**   netvfs_reset()            -> zero counters, returns 1
**   netvfs_config(key, val)   -> set config key, returns new value
**   netvfs_config(key)        -> read config key
** Config keys: sync_us, meta_us, write_us, lock_us, window_us, group,
**              serialize, journal_cache
*/
#define _GNU_SOURCE
#include "sqlite3.h"
#include "sqlite3ext.h"
SQLITE_EXTENSION_INIT1

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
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
} NetCfg;

static NetCfg g_cfg = { 0, 0, 0, 0, 500, 0, 0, 0 };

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
} g_cnt;

#define CNT_ADD(field, v) \
  __atomic_fetch_add(&g_cnt.field, (unsigned long long)(v), __ATOMIC_RELAXED)
#define CNT_GET(field) __atomic_load_n(&g_cnt.field, __ATOMIC_RELAXED)
#define CFG_GET(field) __atomic_load_n(&g_cfg.field, __ATOMIC_RELAXED)
#define CFG_SET(field, v) __atomic_store_n(&g_cfg.field, (v), __ATOMIC_RELAXED)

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
    if (f->writes > f->durable && ensure_sfd(f) >= 0) {
      if (nt == cap) {
        int ncap = cap ? cap * 2 : 16;
        Target *ntg = realloc(tg, (size_t)ncap * sizeof(Target));
        if (!ntg) break;
        tg = ntg;
        cap = ncap;
      }
      tg[nt].nf = f;
      tg[nt].target = f->writes;
      tg[nt].dev = f->dev;
      f->sync_ref++;
      nt++;
    }
  }

  /* If the leader's own file could not be captured (e.g. no path), fall back
  ** to a direct fsync for it so it never spins. */
  if (nt == 0 && leader_nf && leader_nf->writes > leader_nf->durable) {
    pthread_mutex_unlock(&g_mu);
    i = real_sync(leader_nf, 0);
    pthread_mutex_lock(&g_mu);
    if (leader_nf->in_list && leader_nf->writes > leader_nf->durable) {
      leader_nf->durable = leader_nf->writes;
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
  need = nf->writes;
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
  CNT_ADD(reads, 1);
  rc = nf->real->pMethods->xRead(nf->real, zBuf, iAmt, iOfst);
  if (is_journal_path(nf->path) && iOfst == 0 && iAmt >= 1) {
    if (rc == SQLITE_OK) {
      journal_note_state(nf->path, ((const unsigned char *)zBuf)[0] == 0);
    } else if (rc == SQLITE_IOERR_SHORT_READ) {
      journal_note_state(nf->path, 1);
    }
  }
  return rc;
}

static int nxWrite(sqlite3_file *pFile, const void *zBuf, int iAmt,
                   sqlite3_int64 iOfst) {
  NetFile *nf = (NetFile *)pFile;
  long long wu = CFG_GET(write_us);
  int rc;
  if (wu > 0) sleep_us(wu);
  rc = nf->real->pMethods->xWrite(nf->real, zBuf, iAmt, iOfst);
  CNT_ADD(writes, 1);
  CNT_ADD(write_bytes, (unsigned long long)iAmt);
  if (rc == SQLITE_OK) {
    pthread_mutex_lock(&g_mu);
    nf->writes++;
    pthread_mutex_unlock(&g_mu);
    if (is_journal_path(nf->path)) {
      int cold = iOfst == 0 && iAmt >= 1 && ((const unsigned char *)zBuf)[0] == 0;
      journal_note_state(nf->path, cold);
    }
  }
  return rc;
}

static int nxTruncate(sqlite3_file *pFile, sqlite3_int64 size) {
  NetFile *nf = (NetFile *)pFile;
  int rc;
  CNT_ADD(truncates, 1);
  rc = nf->real->pMethods->xTruncate(nf->real, size);
  if (rc == SQLITE_OK) {
    pthread_mutex_lock(&g_mu);
    nf->writes++;
    pthread_mutex_unlock(&g_mu);
    if (is_journal_path(nf->path)) {
      if (size == 0) journal_note_state(nf->path, 1);
      else journal_forget(nf->path);
    }
  }
  return rc;
}

static int nxSync(sqlite3_file *pFile, int flags) {
  return net_sync((NetFile *)pFile, flags);
}

static int nxFileSize(sqlite3_file *pFile, sqlite3_int64 *pSize) {
  NetFile *nf = (NetFile *)pFile;
  return nf->real->pMethods->xFileSize(nf->real, pSize);
}

static int nxLock(sqlite3_file *pFile, int eLock) {
  NetFile *nf = (NetFile *)pFile;
  long long lu = CFG_GET(lock_us);
  CNT_ADD(locks, 1);
  if (lu > 0) sleep_us(lu);
  return nf->real->pMethods->xLock(nf->real, eLock);
}

static int nxUnlock(sqlite3_file *pFile, int eLock) {
  NetFile *nf = (NetFile *)pFile;
  long long lu = CFG_GET(lock_us);
  CNT_ADD(unlocks, 1);
  if (lu > 0) sleep_us(lu);
  return nf->real->pMethods->xUnlock(nf->real, eLock);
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
  int rc;
  long long mu = CFG_GET(meta_us);
  CNT_ADD(opens, 1);
  if (mu > 0) sleep_us(mu);
  memset(nf, 0, sizeof(NetFile));
  nf->real = (sqlite3_file *)((char *)pFile + NET_OFFSET);
  nf->sfd = -1;
  nf->last_rc = SQLITE_OK;
  rc = realv->xOpen(realv, zName, nf->real, flags, pOutFlags);
  if (rc != SQLITE_OK) return rc;
  nf->base.pMethods = &g_io_methods;
  if (zName) nf->path = strdup(zName);
  pthread_mutex_lock(&g_mu);
  nf->in_list = 1;
  nf->next = g_files;
  nf->prev = NULL;
  if (g_files) g_files->prev = nf;
  g_files = nf;
  pthread_mutex_unlock(&g_mu);
  return SQLITE_OK;
}

static int nxDelete(sqlite3_vfs *pVfs, const char *zName, int syncDir) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  long long mu = CFG_GET(meta_us);
  CNT_ADD(deletes, 1);
  if (mu > 0) sleep_us(mu);
  if (is_journal_path(zName)) journal_forget(zName);
  return realv->xDelete(realv, zName, syncDir);
}

static int nxAccess(sqlite3_vfs *pVfs, const char *zName, int flags, int *pResOut) {
  sqlite3_vfs *realv = (sqlite3_vfs *)pVfs->pAppData;
  long long mu = CFG_GET(meta_us);
  CNT_ADD(accesses, 1);
  if (flags == SQLITE_ACCESS_EXISTS && is_journal_path(zName) &&
      journal_is_cached_cold(zName)) {
    CNT_ADD(journal_skips, 1);
    *pResOut = 0;
    return SQLITE_OK;
  }
  if (mu > 0) sleep_us(mu);
  return realv->xAccess(realv, zName, flags, pResOut);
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
  int n;
  (void)argc;
  (void)argv;
  z = sqlite3_mprintf(
      "{\"cfg\":{\"sync_us\":%lld,\"meta_us\":%lld,\"write_us\":%lld,"
      "\"lock_us\":%lld,\"window_us\":%lld,\"group\":%lld,\"serialize\":%lld,"
      "\"journal_cache\":%lld},"
      "\"cnt\":{\"opens\":%llu,\"deletes\":%llu,\"accesses\":%llu,"
      "\"reads\":%llu,\"writes\":%llu,\"write_bytes\":%llu,"
      "\"truncates\":%llu,\"locks\":%llu,\"unlocks\":%llu,"
      "\"syncs\":%llu,\"sync_fsync\":%llu,\"sync_syncfs\":%llu,"
      "\"group_batches\":%llu,\"journal_skips\":%llu,"
      "\"journal_marks\":%llu}}",
      CFG_GET(sync_us), CFG_GET(meta_us), CFG_GET(write_us),
      CFG_GET(lock_us), CFG_GET(window_us), CFG_GET(group),
      CFG_GET(serialize), CFG_GET(journal_cache),
      CNT_GET(opens), CNT_GET(deletes), CNT_GET(accesses),
      CNT_GET(reads), CNT_GET(writes), CNT_GET(write_bytes),
      CNT_GET(truncates), CNT_GET(locks), CNT_GET(unlocks),
      CNT_GET(syncs), CNT_GET(sync_fsync), CNT_GET(sync_syncfs),
      CNT_GET(group_batches), CNT_GET(journal_skips),
      CNT_GET(journal_marks));
  n = (int)strlen(z ? z : "");
  sqlite3_result_text(ctx, z, n, sqlite3_free);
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
  sqlite3_result_int(ctx, 1);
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
  return rc;
}
