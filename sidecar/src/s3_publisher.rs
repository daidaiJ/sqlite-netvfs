//! S3 durable publisher: WAL capture on the main tick thread, serialized
//! upload/CAS/GC work on a dedicated worker thread.
//!
//! `state.json` is the only commit point. `lease_generation` plus `If-Match`
//! fencing protect writers; every ambiguous conditional write is reconciled by
//! reading the object before retrying.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::mpsc::{
    self, Receiver, RecvTimeoutError, Sender, TryRecvError,
};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::Duration;

use serde_json::{json, Value};

use crate::format::{encode_delta_segment, estimate_patch_bytes};
use crate::managed::{GatePublisherState, PublisherState};
use crate::publisher::{Counters, DrainOutcome, FlushOutcome, PublishError};
use crate::resync::{resync_from_local_db, ResyncResult};
use crate::s3_gc::gc_once;
use crate::s3_io::{
    apply_patch_to_cache, backoff_delay, cache_meta_from_state, cache_paths,
    check_sqlite_file_header, get_with_retry, load_and_materialize, prepare_state_write,
    read_remote_state, stat_with_retry, upload_file_create_verified, write_cache_meta,
};
use crate::s3_lease::{
    check_lease, LeaseCheck, S3LeaseClient,
};
use crate::s3_state::{
    lock_page_number, patch_object_key, sha256_file, sha256_hex, snapshot_object_key, state_json,
    state_object_key, S3BaseRef, S3PatchRef, S3Policy, S3RetiredRef, S3State,
};
use crate::store::{DurableStore, StoreError};
use crate::time::{iso8601_utc, now_ms};
use crate::wal::{CaptureLimits, WalCaptureState, WalFollower};

pub const ERR_LEASE_UNCERTAIN: &str = "ERR_LEASE_UNCERTAIN";
pub const ERR_S3_STATE: &str = "ERR_S3_STATE";
pub const ERR_S3_RELOAD: &str = "ERR_S3_RELOAD";
pub const ERR_S3_UPLOAD: &str = "ERR_S3_UPLOAD";
pub const ERR_S3_CACHE: &str = "ERR_S3_CACHE";
pub const ERR_SNAPSHOT_UPLOAD: &str = "ERR_SNAPSHOT_UPLOAD";
pub const ERR_S3_CONFLICT: &str = "ERR_S3_CONFLICT";
pub const ERR_S3_WORKER: &str = "ERR_S3_WORKER";

pub struct S3PublisherOptions {
    pub store: Arc<dyn DurableStore>,
    pub db_prefix: String,
    pub location: String,
    pub cache_dir: PathBuf,
    pub cache_stem: String,
    pub wal_path: PathBuf,
    pub local_db_path: Option<PathBuf>,
    pub policy: S3Policy,
    pub lease: Arc<S3LeaseClient>,
    pub owns_lease: bool,
    pub max_retries: u64,
    pub now_ms: u64,
    pub counters: Counters,
}

#[derive(Debug, Clone)]
pub struct UploadErrorInfo {
    pub code: String,
    pub message: String,
    pub reason: Option<String>,
    pub at_ms: u64,
}

#[derive(Debug, Clone, Default)]
struct UploadStats {
    patches_uploaded: u64,
    patch_bytes_uploaded: u64,
    state_writes: u64,
    base_renewals: u64,
    retries: u64,
    failures: u64,
    last_success_ms: Option<u64>,
    last_error: Option<UploadErrorInfo>,
    last_etag: Option<String>,
    last_patch_seq: Option<u64>,
}

#[derive(Debug, Clone, Default)]
struct GcStats {
    runs: u64,
    last_run_ms: Option<u64>,
    deleted_retired: u64,
    deleted_orphans: u64,
    last_errors: Vec<String>,
}

struct Shared {
    state: S3State,
    etag: String,
    cache_valid: bool,
    reload_required: Option<String>,
    counters: Counters,
    upload: UploadStats,
    gc: GcStats,
}

struct PreparedPatch {
    bytes: Vec<u8>,
    sha256: String,
    pages_count: usize,
    pages: BTreeMap<u32, Vec<u8>>,
    db_size: u64,
}

struct PendingRetry {
    patch: PreparedPatch,
    attempts: u32,
    next_at_ms: u64,
}

struct InFlight {
    job_id: u64,
    patch_bytes: u64,
    submitted_at_ms: u64,
}

enum WorkerJob {
    Flush { job_id: u64, patch: PreparedPatch },
    Shutdown,
}

enum FailureKind {
    Lease,
    Retryable,
    Fatal,
    Conflict,
}

struct WorkerFailure {
    kind: FailureKind,
    code: String,
    message: String,
    reason: Option<String>,
    patch: Option<PreparedPatch>,
}

struct FlushSuccess {
    seq: u64,
    pages: usize,
    patch_bytes: usize,
    apply_bytes: u64,
    state_bytes: usize,
}

struct WorkerResult {
    job_id: u64,
    outcome: Result<FlushSuccess, WorkerFailure>,
}

struct WorkerCtx {
    store: Arc<dyn DurableStore>,
    db_prefix: String,
    cache_dir: PathBuf,
    cache_stem: String,
    cache_db_path: PathBuf,
    cache_meta_path: PathBuf,
    policy: S3Policy,
    lease: Arc<S3LeaseClient>,
    shared: Arc<Mutex<Shared>>,
    cache_lock: Arc<Mutex<()>>,
    max_retries: u64,
    page_size: u32,
    gc_interval_ms: u64,
}

enum Completion {
    Flush(FlushOutcome),
    Leased(PublishError),
    Retryable(PublishError),
    Conflict(PublishError),
}

enum CasOutcome {
    Committed { state: S3State, raw: Vec<u8>, etag: String },
    Conflict { message: String },
}

#[derive(Debug, Clone, Copy)]
enum MetadataCommitKind {
    BaseRenewal,
    Gc,
}

fn lock_mutex<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn lease_publish_error(code: &str, reason: &str) -> PublishError {
    if code == ERR_LEASE_UNCERTAIN {
        PublishError {
            code: ERR_LEASE_UNCERTAIN.into(),
            message: format!("lease uncertain: {}", reason),
            reason: Some(reason.to_string()),
        }
    } else {
        PublishError::fenced(reason)
    }
}

fn lease_failure(code: &str, reason: &str) -> WorkerFailure {
    let err = lease_publish_error(code, reason);
    WorkerFailure {
        kind: FailureKind::Lease,
        code: err.code,
        message: err.message,
        reason: err.reason,
        patch: None,
    }
}

fn retryable_failure(code: &str, message: impl Into<String>) -> WorkerFailure {
    WorkerFailure {
        kind: FailureKind::Retryable,
        code: code.to_string(),
        message: message.into(),
        reason: None,
        patch: None,
    }
}

fn fatal_failure(code: &str, message: impl Into<String>) -> WorkerFailure {
    WorkerFailure {
        kind: FailureKind::Fatal,
        code: code.to_string(),
        message: message.into(),
        reason: None,
        patch: None,
    }
}

fn conflict_failure(message: impl Into<String>) -> WorkerFailure {
    WorkerFailure {
        kind: FailureKind::Conflict,
        code: ERR_S3_CONFLICT.to_string(),
        message: message.into(),
        reason: None,
        patch: None,
    }
}

fn failure_to_error(f: &WorkerFailure) -> PublishError {
    PublishError {
        code: f.code.clone(),
        message: f.message.clone(),
        reason: f.reason.clone(),
    }
}

fn summarize_etag(etag: &str) -> String {
    let cleaned = etag.trim_matches('"');
    let mut out: String = cleaned.chars().take(24).collect();
    if cleaned.chars().count() > 24 {
        out.push('…');
    }
    out
}

fn same_db_content(a: &S3State, b: &S3State) -> bool {
    if a.db_size != b.db_size
        || a.page_size != b.page_size
        || a.seq != b.seq
        || a.base.seq != b.base.seq
        || a.base.key != b.base.key
        || a.base.sha256 != b.base.sha256
        || a.base.size != b.base.size
        || a.patches.len() != b.patches.len()
    {
        return false;
    }
    a.patches.iter().zip(b.patches.iter()).all(|(x, y)| {
        x.seq == y.seq && x.key == y.key && x.sha256 == y.sha256 && x.size == y.size && x.pages == y.pages
    })
}

fn same_state_identity(a: &S3State, b: &S3State) -> bool {
    same_db_content(a, b)
        && a.revision == b.revision
        && a.lease_generation == b.lease_generation
}

fn cas_retryable(e: &StoreError) -> bool {
    matches!(
        e,
        StoreError::PreconditionFailed { .. }
            | StoreError::Ambiguous { .. }
            | StoreError::Retryable { .. }
            | StoreError::NotFound
    )
}

fn local_db_from_wal(wal_path: &Path) -> Option<PathBuf> {
    let raw = wal_path.as_os_str().to_string_lossy();
    raw.strip_suffix("-wal").map(PathBuf::from)
}

fn reload_cache_and_shared(
    store: &Arc<dyn DurableStore>,
    db_prefix: &str,
    cache_dir: &Path,
    cache_stem: &str,
    policy: &S3Policy,
    shared: &Arc<Mutex<Shared>>,
    cache_lock: &Arc<Mutex<()>>,
) -> Result<bool, String> {
    let load = {
        let _guard = lock_mutex(cache_lock);
        load_and_materialize(&**store, db_prefix, cache_dir, cache_stem, policy)?
    };
    let mut sh = lock_mutex(shared);
    sh.state = load.state;
    sh.etag = load.etag;
    sh.cache_valid = true;
    sh.reload_required = None;
    Ok(load.rebuilt)
}

fn resolve_state_etag(
    store: &dyn DurableStore,
    db_prefix: &str,
    policy: &S3Policy,
    meta_etag: Option<String>,
    target: &S3State,
    body: &[u8],
) -> Result<String, PublishError> {
    if let Some(etag) = meta_etag {
        if !etag.is_empty() {
            return Ok(etag);
        }
    }
    let key = state_object_key(db_prefix);
    if let Ok(meta) = stat_with_retry(store, &key) {
        if let Some(etag) = meta.etag {
            if !etag.is_empty() {
                return Ok(etag);
            }
        }
    }
    match read_remote_state(store, db_prefix, policy) {
        Ok(Some(remote)) if remote.raw == body => Ok(remote.etag),
        Ok(Some(remote)) if remote.state.revision == target.revision
            && remote.state.seq == target.seq
            && remote.state.lease_generation == target.lease_generation =>
        {
            Ok(remote.etag)
        }
        Ok(Some(_)) => Err(PublishError::new(
            ERR_S3_STATE,
            "state.json changed while resolving its ETag",
        )),
        Ok(None) => Err(PublishError::new(
            ERR_S3_STATE,
            "state.json disappeared while resolving its ETag",
        )),
        Err(e) => Err(PublishError::new(
            ERR_S3_STATE,
            format!("read state.json ETag: {}", e),
        )),
    }
}

fn update_cache_meta_same_content(
    cache_meta_path: &Path,
    state: &S3State,
    raw: &[u8],
) -> Result<(), String> {
    write_cache_meta(cache_meta_path, &cache_meta_from_state(state, raw))
}

fn ensure_generation_barrier(
    store: &Arc<dyn DurableStore>,
    db_prefix: &str,
    cache_dir: &Path,
    cache_stem: &str,
    policy: &S3Policy,
    shared: &Arc<Mutex<Shared>>,
    cache_lock: &Arc<Mutex<()>>,
    lease: &Arc<S3LeaseClient>,
    max_retries: u64,
    now: u64,
) -> Result<(), PublishError> {
    let attempts = max_retries.max(1) + 1;
    let (_cache_db_path, cache_meta_path) = cache_paths(cache_dir, cache_stem);
    let state_key = state_object_key(db_prefix);
    let mut attempt = 0u64;
    loop {
        attempt += 1;
        let cur_now = now_ms().max(now);
        if let Err((code, reason)) = lease.check_ready(cur_now) {
            return Err(lease_publish_error(&code, &reason));
        }
        let (state, etag) = {
            let sh = lock_mutex(shared);
            (sh.state.clone(), sh.etag.clone())
        };
        let generation = lease.generation();
        if state.lease_generation == generation {
            return Ok(());
        }
        if state.lease_generation > generation {
            return Err(PublishError::fenced("lease_generation_ahead"));
        }
        let mut next = state.clone();
        next.lease_generation = generation;
        next.revision = next.revision.saturating_add(1);
        next.updated_at = iso8601_utc(cur_now);
        let body = prepare_state_write(&mut next)
            .map_err(|e| PublishError::new(ERR_S3_STATE, e))?;
        match store.put_if_match(&state_key, body.as_bytes(), &etag) {
            Ok(meta) => {
                let new_etag = match resolve_state_etag(
                    &**store,
                    db_prefix,
                    policy,
                    meta.etag,
                    &next,
                    body.as_bytes(),
                ) {
                    Ok(e) => e,
                    Err(e) => {
                        if attempt >= attempts {
                            return Err(e);
                        }
                        std::thread::sleep(backoff_delay(attempt));
                        continue;
                    }
                };
                let cache_ok = {
                    let _guard = lock_mutex(cache_lock);
                    update_cache_meta_same_content(&cache_meta_path, &next, body.as_bytes()).is_ok()
                };
                {
                    let mut sh = lock_mutex(shared);
                    sh.state = next;
                    sh.etag = new_etag;
                    sh.cache_valid = cache_ok;
                    if !cache_ok {
                        sh.reload_required = Some("cache_meta_write_failed".into());
                    }
                }
                return Ok(());
            }
            Err(e) if cas_retryable(&e) => {
                let lease_snap = lease.current_lease();
                match check_lease(&**store, &lease_snap, now_ms()) {
                    Ok(LeaseCheck::Valid { .. }) => {}
                    Ok(LeaseCheck::Missing) => return Err(PublishError::fenced("owner_missing")),
                    Ok(LeaseCheck::OwnerChanged { .. }) => {
                        return Err(PublishError::fenced("owner_changed"))
                    }
                    Ok(LeaseCheck::Expired { .. }) => {
                        return Err(lease_publish_error(ERR_LEASE_UNCERTAIN, "lease_expired"))
                    }
                    Err(lease_err) if lease_err.is_transient() => {
                        if attempt >= attempts {
                            return Err(PublishError::new(
                                ERR_S3_STATE,
                                format!("barrier lease check failed: {}", lease_err),
                            ));
                        }
                        std::thread::sleep(backoff_delay(attempt));
                        continue;
                    }
                    Err(lease_err) => {
                        return Err(PublishError::new(ERR_S3_STATE, format!("lease check: {}", lease_err)));
                    }
                }
                match read_remote_state(&**store, db_prefix, policy) {
                    Ok(Some(remote)) => {
                        if remote.state.lease_generation == generation {
                            if same_db_content(&state, &remote.state) {
                                let cache_ok = {
                                    let _guard = lock_mutex(cache_lock);
                                    update_cache_meta_same_content(
                                        &cache_meta_path,
                                        &remote.state,
                                        &remote.raw,
                                    )
                                    .is_ok()
                                };
                                let mut sh = lock_mutex(shared);
                                sh.state = remote.state;
                                sh.etag = remote.etag;
                                sh.cache_valid = cache_ok;
                                if !cache_ok {
                                    sh.reload_required =
                                        Some("cache_meta_write_failed".into());
                                }
                                return Ok(());
                            }
                            reload_cache_and_shared(
                                store,
                                db_prefix,
                                cache_dir,
                                cache_stem,
                                policy,
                                shared,
                                cache_lock,
                            )
                            .map_err(|e| PublishError::new(ERR_S3_RELOAD, e))?;
                            return Ok(());
                        }
                        if remote.state.lease_generation > generation {
                            return Err(PublishError::fenced("lease_generation_ahead"));
                        }
                        if !same_db_content(&state, &remote.state) {
                            reload_cache_and_shared(
                                store,
                                db_prefix,
                                cache_dir,
                                cache_stem,
                                policy,
                                shared,
                                cache_lock,
                            )
                            .map_err(|e| PublishError::new(ERR_S3_RELOAD, e))?;
                        }
                        if attempt >= attempts {
                            return Err(PublishError::new(
                                ERR_S3_STATE,
                                "could not write lease generation barrier",
                            ));
                        }
                        std::thread::sleep(backoff_delay(attempt));
                    }
                    Ok(None) => {
                        return Err(PublishError::new(
                            ERR_S3_STATE,
                            "state.json disappeared during lease generation barrier",
                        ))
                    }
                    Err(read_err) => {
                        if attempt >= attempts {
                            return Err(PublishError::new(ERR_S3_STATE, read_err));
                        }
                        std::thread::sleep(backoff_delay(attempt));
                    }
                }
            }
            Err(e) => {
                return Err(PublishError::new(
                    ERR_S3_STATE,
                    format!("write {}: {}", state_key, e),
                ))
            }
        }
    }
}

fn check_lease_ready(ctx: &WorkerCtx, now: u64) -> Result<(), WorkerFailure> {
    match ctx.lease.check_ready(now) {
        Ok(()) => Ok(()),
        Err((code, reason)) => Err(lease_failure(&code, &reason)),
    }
}

fn verify_remote_lease_owned(ctx: &WorkerCtx, now: u64) -> Result<(), WorkerFailure> {
    check_lease_ready(ctx, now)?;
    let snap = ctx.lease.current_lease();
    match check_lease(&*ctx.store, &snap, now) {
        Ok(LeaseCheck::Valid { .. }) => Ok(()),
        Ok(LeaseCheck::Missing) => Err(lease_failure("ERR_FENCED", "owner_missing")),
        Ok(LeaseCheck::OwnerChanged { .. }) => {
            Err(lease_failure("ERR_FENCED", "owner_changed"))
        }
        Ok(LeaseCheck::Expired { .. }) => {
            Err(lease_failure(ERR_LEASE_UNCERTAIN, "lease_expired"))
        }
        Err(e) => Err(retryable_failure(
            "ERR_LEASE_IO",
            format!("read lease.json: {}", e),
        )),
    }
}

fn cas_state_write(
    ctx: &WorkerCtx,
    old_state: &S3State,
    old_etag: &str,
    target: &S3State,
    body: &[u8],
    now: u64,
) -> Result<CasOutcome, WorkerFailure> {
    let attempts = ctx.max_retries.max(1) + 1;
    let key = state_object_key(&ctx.db_prefix);
    let mut current_etag = old_etag.to_string();
    let mut attempt = 0u64;
    loop {
        attempt += 1;
        check_lease_ready(ctx, now_ms().max(now))?;
        match ctx.store.put_if_match(&key, body, &current_etag) {
            Ok(meta) => match resolve_state_etag(
                &*ctx.store,
                &ctx.db_prefix,
                &ctx.policy,
                meta.etag,
                target,
                body,
            ) {
                Ok(etag) => {
                    return Ok(CasOutcome::Committed {
                        state: target.clone(),
                        raw: body.to_vec(),
                        etag,
                    })
                }
                Err(_e) if attempt < attempts => {
                    std::thread::sleep(backoff_delay(attempt));
                    continue;
                }
                Err(e) => {
                    return Err(retryable_failure(
                        ERR_S3_STATE,
                        format!("{}: {}", e.code, e.message),
                    ))
                }
            },
            Err(e) if cas_retryable(&e) => {
                verify_remote_lease_owned(ctx, now_ms().max(now))?;
                match read_remote_state(&*ctx.store, &ctx.db_prefix, &ctx.policy) {
                    Ok(Some(remote)) => {
                        if remote.raw == body {
                            return Ok(CasOutcome::Committed {
                                state: target.clone(),
                                raw: body.to_vec(),
                                etag: remote.etag,
                            });
                        }
                        if same_state_identity(&remote.state, old_state) {
                            if attempt >= attempts {
                                return Err(retryable_failure(
                                    ERR_S3_STATE,
                                    format!(
                                        "state CAS not confirmed after {} attempts: {}",
                                        attempt, e
                                    ),
                                ));
                            }
                            current_etag = remote.etag;
                            std::thread::sleep(backoff_delay(attempt));
                            continue;
                        }
                        return Ok(CasOutcome::Conflict {
                            message: format!(
                                "state.json advanced concurrently (revision {} -> {})",
                                old_state.revision, remote.state.revision
                            ),
                        });
                    }
                    Ok(None) => {
                        return Ok(CasOutcome::Conflict {
                            message: "state.json disappeared".into(),
                        })
                    }
                    Err(read_err) => {
                        if attempt >= attempts {
                            return Err(retryable_failure(
                                ERR_S3_STATE,
                                format!(
                                    "state CAS failed: {}; reconcile read failed: {}",
                                    e, read_err
                                ),
                            ));
                        }
                        std::thread::sleep(backoff_delay(attempt));
                        // The CAS may or may not have committed; retrying with
                        // the same ETag is safe and reconciles on 412.
                        continue;
                    }
                }
            }
            Err(e) => {
                return Err(fatal_failure(
                    ERR_S3_STATE,
                    format!("write {}: {}", key, e),
                ))
            }
        }
    }
}

fn verify_existing_patch(
    ctx: &WorkerCtx,
    key: &str,
    bytes: &[u8],
    sha256: &str,
) -> Result<(), WorkerFailure> {
    match get_with_retry(&*ctx.store, key) {
        Ok(existing) => {
            if existing.len() == bytes.len() && sha256_hex(&existing) == sha256 {
                Ok(())
            } else {
                Err(fatal_failure(
                    ERR_S3_UPLOAD,
                    format!("existing object {} does not match patch hash/size", key),
                ))
            }
        }
        Err(StoreError::NotFound) => Err(retryable_failure(
            ERR_S3_UPLOAD,
            format!("object {} vanished during verification", key),
        )),
        Err(e) if e.is_transient() => Err(retryable_failure(
            ERR_S3_UPLOAD,
            format!("verify {}: {}", key, e),
        )),
        Err(e) => Err(fatal_failure(
            ERR_S3_UPLOAD,
            format!("verify {}: {}", key, e),
        )),
    }
}

fn upload_patch_object(
    ctx: &WorkerCtx,
    key: &str,
    bytes: &[u8],
    sha256: &str,
) -> Result<(), WorkerFailure> {
    let attempts = ctx.max_retries.max(1) + 1;
    let mut attempt = 0u64;
    loop {
        attempt += 1;
        check_lease_ready(ctx, now_ms())?;
        match ctx.store.put_create(key, bytes) {
            Ok(meta) if meta.size == bytes.len() as u64 => return Ok(()),
            Ok(meta) => {
                return Err(fatal_failure(
                    ERR_S3_UPLOAD,
                    format!(
                        "uploaded object {} has size {}, expected {}",
                        key,
                        meta.size,
                        bytes.len()
                    ),
                ))
            }
            Err(StoreError::PreconditionFailed { .. }) => {
                match verify_existing_patch(ctx, key, bytes, sha256) {
                    Ok(()) => return Ok(()),
                    Err(f) if attempt < attempts && matches!(f.kind, FailureKind::Retryable) => {
                        std::thread::sleep(backoff_delay(attempt));
                        continue;
                    }
                    Err(f) => return Err(f),
                }
            }
            Err(e) if e.is_transient() => {
                // Reconcile before retrying: the upload may have committed.
                match ctx.store.stat(key) {
                    Ok(meta) if meta.size == bytes.len() as u64 => {
                        match verify_existing_patch(ctx, key, bytes, sha256) {
                            Ok(()) => return Ok(()),
                            Err(f)
                                if attempt < attempts
                                    && matches!(f.kind, FailureKind::Retryable) =>
                            {
                                std::thread::sleep(backoff_delay(attempt));
                                continue;
                            }
                            Err(f) => return Err(f),
                        }
                    }
                    Ok(meta) => {
                        return Err(fatal_failure(
                            ERR_S3_UPLOAD,
                            format!(
                                "object {} exists with size {}, expected {}",
                                key,
                                meta.size,
                                bytes.len()
                            ),
                        ))
                    }
                    Err(StoreError::NotFound) => {
                        if attempt >= attempts {
                            return Err(retryable_failure(
                                ERR_S3_UPLOAD,
                                format!("upload {}: {}", key, e),
                            ));
                        }
                        std::thread::sleep(backoff_delay(attempt));
                        continue;
                    }
                    Err(stat_err) => {
                        if attempt >= attempts {
                            return Err(retryable_failure(
                                ERR_S3_UPLOAD,
                                format!("upload {}: {}; stat: {}", key, e, stat_err),
                            ));
                        }
                        std::thread::sleep(backoff_delay(attempt));
                        continue;
                    }
                }
            }
            Err(e) => {
                return Err(fatal_failure(
                    ERR_S3_UPLOAD,
                    format!("upload {}: {}", key, e),
                ))
            }
        }
    }
}

fn needs_base_renewal(state: &S3State, policy: &S3Policy, now: u64) -> bool {
    let chain_bytes: u64 = state.patches.iter().map(|p| p.size).sum();
    let age = state
        .base
        .created_at_ms
        .map(|created| now.saturating_sub(created))
        .unwrap_or(0);
    state.patches.len() >= policy.max_chain_patches.max(1)
        || chain_bytes >= policy.max_chain_bytes
        || (policy.snapshot_max_age_ms > 0 && age >= policy.snapshot_max_age_ms)
}

fn update_metadata_state_commit(
    ctx: &WorkerCtx,
    next: &S3State,
    raw: &[u8],
    new_etag: &str,
    kind: MetadataCommitKind,
) -> Result<(), WorkerFailure> {
    let cache_ok = {
        let _guard = lock_mutex(&ctx.cache_lock);
        update_cache_meta_same_content(&ctx.cache_meta_path, next, raw).is_ok()
    };
    let mut sh = lock_mutex(&ctx.shared);
    sh.state = next.clone();
    sh.etag = new_etag.to_string();
    sh.cache_valid = cache_ok;
    if !cache_ok {
        sh.reload_required = Some("cache_meta_write_failed".into());
    }
    sh.counters.metadata_bytes += raw.len() as u64;
    sh.upload.state_writes += 1;
    sh.upload.last_etag = Some(summarize_etag(new_etag));
    if matches!(kind, MetadataCommitKind::BaseRenewal) {
        sh.upload.base_renewals += 1;
    }
    Ok(())
}

fn renew_base_inner(
    ctx: &WorkerCtx,
    state: &mut S3State,
    etag: &mut String,
    now: u64,
) -> Result<(), WorkerFailure> {
    let (sha, size) = sha256_file(&ctx.cache_db_path)
        .map_err(|e| conflict_failure(format!("cache snapshot hash failed: {}", e)))?;
    if size != state.db_size {
        return Err(conflict_failure(format!(
            "cache size {} does not match state.db_size {}",
            size, state.db_size
        )));
    }
    if let Err(e) = check_sqlite_file_header(&ctx.cache_db_path, state.page_size) {
        return Err(conflict_failure(format!("cache header invalid: {}", e)));
    }
    let key = snapshot_object_key(&ctx.db_prefix, state.seq, &sha);
    upload_file_create_verified(
        &*ctx.store,
        &key,
        &ctx.cache_db_path,
        size,
        &sha,
        ctx.max_retries.max(1) + 1,
    )
    .map_err(|e| retryable_failure(ERR_SNAPSHOT_UPLOAD, e))?;

    let mut next = state.clone();
    next.revision = next.revision.saturating_add(1);
    next.updated_at = iso8601_utc(now);
    next.lease_generation = ctx.lease.generation();
    let eligible_after_ms = now.saturating_add(ctx.policy.gc_grace_ms);
    let mut retired = next.retired.clone();
    if state.base.key != key && !retired.iter().any(|r| r.key == state.base.key) {
        retired.push(S3RetiredRef {
            key: state.base.key.clone(),
            sha256: state.base.sha256.clone(),
            size: state.base.size,
            eligible_after_ms,
        });
    }
    for patch in &state.patches {
        if patch.key == key || retired.iter().any(|r| r.key == patch.key) {
            continue;
        }
        retired.push(S3RetiredRef {
            key: patch.key.clone(),
            sha256: patch.sha256.clone(),
            size: patch.size,
            eligible_after_ms,
        });
    }
    next.retired = retired;
    next.base = S3BaseRef {
        seq: state.seq,
        key: key.clone(),
        sha256: sha.clone(),
        size,
        created_at_ms: Some(now),
    };
    next.patches.clear();
    let body = prepare_state_write(&mut next)
        .map_err(|e| fatal_failure(ERR_S3_STATE, e))?;
    match cas_state_write(ctx, state, etag, &next, body.as_bytes(), now)? {
        CasOutcome::Committed {
            state: committed,
            raw,
            etag: new_etag,
        } => {
            let raw_for_meta: &[u8] = if raw == body.as_bytes() {
                &raw
            } else {
                body.as_bytes()
            };
            update_metadata_state_commit(
                ctx,
                &committed,
                raw_for_meta,
                &new_etag,
                MetadataCommitKind::BaseRenewal,
            )?;
            *state = committed;
            *etag = new_etag;
            Ok(())
        }
        CasOutcome::Conflict { message } => Err(conflict_failure(message)),
    }
}

fn commit_flush_success(
    ctx: &WorkerCtx,
    next: &S3State,
    body: &[u8],
    new_etag: &str,
    patch: &PreparedPatch,
    now: u64,
) -> Result<FlushSuccess, WorkerFailure> {
    let (apply_ok, apply_bytes, apply_err) = {
        let _guard = lock_mutex(&ctx.cache_lock);
        match apply_patch_to_cache(&ctx.cache_db_path, patch.db_size, &patch.pages, ctx.page_size) {
            Ok(bytes) => match write_cache_meta(
                &ctx.cache_meta_path,
                &cache_meta_from_state(next, body),
            ) {
                Ok(()) => (true, bytes, None),
                Err(e) => (false, bytes, Some(format!("write cache meta: {}", e))),
            },
            Err(e) => (false, 0, Some(e)),
        }
    };
    {
        let mut sh = lock_mutex(&ctx.shared);
        sh.state = next.clone();
        sh.etag = new_etag.to_string();
        sh.cache_valid = apply_ok;
        if !apply_ok {
            sh.reload_required = Some(format!(
                "cache_apply_failed: {}",
                apply_err.unwrap_or_else(|| "unknown".into())
            ));
        }
        sh.counters.patches_written += 1;
        sh.counters.patch_journal_bytes += patch.bytes.len() as u64;
        sh.counters.pages_applied += patch.pages_count as u64;
        sh.counters.metadata_bytes += body.len() as u64;
        sh.counters.snapshot_apply_bytes += apply_bytes;
        sh.upload.patches_uploaded += 1;
        sh.upload.patch_bytes_uploaded += patch.bytes.len() as u64;
        sh.upload.state_writes += 1;
        sh.upload.last_success_ms = Some(now);
        sh.upload.last_error = None;
        sh.upload.last_etag = Some(summarize_etag(new_etag));
        sh.upload.last_patch_seq = Some(next.seq);
    }
    Ok(FlushSuccess {
        seq: next.seq,
        pages: patch.pages_count,
        patch_bytes: patch.bytes.len(),
        apply_bytes,
        state_bytes: body.len(),
    })
}

fn flush_job_inner(ctx: &WorkerCtx, patch: &PreparedPatch) -> Result<FlushSuccess, WorkerFailure> {
    let now = now_ms();
    check_lease_ready(ctx, now)?;
    let generation = ctx.lease.generation();
    let (mut state, mut etag) = {
        let sh = lock_mutex(&ctx.shared);
        if !sh.cache_valid {
            return Err(conflict_failure("local cache is not valid"));
        }
        (sh.state.clone(), sh.etag.clone())
    };
    if state.lease_generation > generation {
        return Err(lease_failure("ERR_FENCED", "lease_generation_ahead"));
    }
    if state.lease_generation < generation {
        ensure_generation_barrier(
            &ctx.store,
            &ctx.db_prefix,
            &ctx.cache_dir,
            &ctx.cache_stem,
            &ctx.policy,
            &ctx.shared,
            &ctx.cache_lock,
            &ctx.lease,
            ctx.max_retries,
            now,
        )
        .map_err(|e| WorkerFailure {
            kind: if e.code == ERR_LEASE_UNCERTAIN || e.code == "ERR_FENCED" {
                FailureKind::Lease
            } else {
                FailureKind::Retryable
            },
            code: e.code,
            message: e.message,
            reason: e.reason,
            patch: None,
        })?;
        let pair = {
            let sh = lock_mutex(&ctx.shared);
            (sh.state.clone(), sh.etag.clone())
        };
        state = pair.0;
        etag = pair.1;
    }
    if needs_base_renewal(&state, &ctx.policy, now) {
        renew_base_inner(ctx, &mut state, &mut etag, now)?;
    }
    if patch.pages_count == 0 {
        return Err(fatal_failure(ERR_S3_STATE, "refusing to commit an empty patch"));
    }
    let seq = state.seq.saturating_add(1);
    let key = patch_object_key(&ctx.db_prefix, seq, &patch.sha256);
    upload_patch_object(ctx, &key, &patch.bytes, &patch.sha256)?;

    let mut next = state.clone();
    next.revision = next.revision.saturating_add(1);
    next.seq = seq;
    next.db_size = patch.db_size;
    next.updated_at = iso8601_utc(now);
    next.lease_generation = generation;
    next.patches.push(S3PatchRef {
        seq,
        key: key.clone(),
        sha256: patch.sha256.clone(),
        size: patch.bytes.len() as u64,
        pages: patch.pages_count as u64,
    });
    let body = prepare_state_write(&mut next)
        .map_err(|e| fatal_failure(ERR_S3_STATE, e))?;
    match cas_state_write(ctx, &state, &etag, &next, body.as_bytes(), now)? {
        CasOutcome::Committed {
            state: committed,
            raw,
            etag: new_etag,
        } => {
            let body_for_meta: &[u8] = if raw == body.as_bytes() {
                &raw
            } else {
                body.as_bytes()
            };
            commit_flush_success(ctx, &committed, body_for_meta, &new_etag, patch, now)
        }
        CasOutcome::Conflict { message } => Err(conflict_failure(message)),
    }
}

fn worker_main(ctx: WorkerCtx, job_rx: Receiver<WorkerJob>, result_tx: Sender<WorkerResult>) {
    let mut last_gc_ms = now_ms();
    loop {
        match job_rx.recv_timeout(Duration::from_millis(150)) {
            Ok(WorkerJob::Shutdown) => break,
            Ok(WorkerJob::Flush { job_id, patch }) => {
                let outcome = match flush_job_inner(&ctx, &patch) {
                    Ok(success) => Ok(success),
                    Err(mut fail) => {
                        if matches!(fail.kind, FailureKind::Retryable | FailureKind::Fatal) {
                            fail.patch = Some(patch);
                        }
                        Err(fail)
                    }
                };
                if result_tx.send(WorkerResult { job_id, outcome }).is_err() {
                    break;
                }
            }
            Err(RecvTimeoutError::Timeout) => {
                maybe_gc(&ctx, &mut last_gc_ms);
            }
            Err(RecvTimeoutError::Disconnected) => break,
        }
    }
}

fn maybe_gc(ctx: &WorkerCtx, last_gc_ms: &mut u64) {
    if ctx.gc_interval_ms == 0 {
        return;
    }
    let now = now_ms();
    if now.saturating_sub(*last_gc_ms) < ctx.gc_interval_ms {
        return;
    }
    *last_gc_ms = now;
    // GC is destructive: confirm with the remote lease record that this
    // process still owns the root lease, not just the local lease cache.
    if verify_remote_lease_owned(ctx, now).is_err() {
        return;
    }
    let (state, etag) = {
        let sh = lock_mutex(&ctx.shared);
        (sh.state.clone(), sh.etag.clone())
    };
    let outcome = gc_once(
        &*ctx.store,
        &ctx.db_prefix,
        &state,
        &etag,
        &ctx.policy,
        now,
    );
    {
        let mut sh = lock_mutex(&ctx.shared);
        sh.gc.runs += 1;
        sh.gc.last_run_ms = Some(now);
        sh.gc.deleted_retired += outcome.deleted_retired;
        sh.gc.deleted_orphans += outcome.deleted_orphans;
        if !outcome.errors.is_empty() {
            sh.gc.last_errors = outcome.errors.clone();
        } else {
            sh.gc.last_errors.clear();
        }
    }
    if let Some((next, new_etag)) = outcome.state_updated {
        let raw = state_json(&next);
        let _ = update_metadata_state_commit(
            ctx,
            &next,
            raw.as_bytes(),
            &new_etag,
            MetadataCommitKind::Gc,
        );
    }
}

pub struct S3Publisher {
    store: Arc<dyn DurableStore>,
    db_prefix: String,
    location: String,
    cache_dir: PathBuf,
    cache_stem: String,
    cache_db_path: PathBuf,
    wal_path: PathBuf,
    local_db_path: Option<PathBuf>,
    page_size: u32,
    policy: S3Policy,
    lease: Arc<S3LeaseClient>,
    owns_lease: bool,
    max_retries: u64,
    cache_lock: Arc<Mutex<()>>,
    shared: Arc<Mutex<Shared>>,
    job_tx: Option<Sender<WorkerJob>>,
    result_rx: Receiver<WorkerResult>,
    worker_join: Option<JoinHandle<()>>,
    wal_follower: WalFollower,
    wal_state: WalCaptureState,
    staged: BTreeMap<u32, Vec<u8>>,
    staged_commits: u64,
    staged_db_size: u64,
    staged_first_capture_at: u64,
    initial_resync_done: bool,
    resync_pending: bool,
    paused: bool,
    fenced: bool,
    fenced_reason: Option<String>,
    lease_uncertain: bool,
    lease_uncertain_reason: Option<String>,
    pending_lease_event: Option<PublishError>,
    in_flight: Option<InFlight>,
    upload_retry: Option<PendingRetry>,
    next_job_id: u64,
    cache_rebuilds: u64,
    retry_attempts: u32,
}

impl S3Publisher {
    pub fn open(opts: S3PublisherOptions) -> Result<Self, String> {
        let store = Arc::clone(&opts.store);
        let wal_path = opts.wal_path.clone();
        let wal_follower = WalFollower::new(&wal_path);
        let load = load_and_materialize(
            &*store,
            &opts.db_prefix,
            &opts.cache_dir,
            &opts.cache_stem,
            &opts.policy,
        )
        .map_err(|e| format!("load state/cache: {}", e))?;
        let page_size = if load.state.page_size > 0 {
            load.state.page_size
        } else {
            4096
        };
        let initial_rebuilt = load.rebuilt;
        let shared = Arc::new(Mutex::new(Shared {
            state: load.state,
            etag: load.etag,
            cache_valid: true,
            reload_required: None,
            counters: opts.counters,
            upload: UploadStats::default(),
            gc: GcStats::default(),
        }));
        let cache_lock = Arc::new(Mutex::new(()));
        let (cache_db_path, cache_meta_path) = cache_paths(&opts.cache_dir, &opts.cache_stem);
        ensure_generation_barrier(
            &store,
            &opts.db_prefix,
            &opts.cache_dir,
            &opts.cache_stem,
            &opts.policy,
            &shared,
            &cache_lock,
            &opts.lease,
            opts.max_retries,
            opts.now_ms,
        )
        .map_err(|e| format!("{}: {}", e.code, e.message))?;
        let page_size = {
            let sh = lock_mutex(&shared);
            if sh.state.page_size > 0 {
                sh.state.page_size
            } else {
                page_size
            }
        };
        let local_db_path = opts
            .local_db_path
            .or_else(|| local_db_from_wal(&opts.wal_path));
        let (job_tx, job_rx) = mpsc::channel::<WorkerJob>();
        let (result_tx, result_rx) = mpsc::channel::<WorkerResult>();
        let gc_interval_ms = opts.policy.gc_interval_ms;
        let ctx = WorkerCtx {
            store: Arc::clone(&store),
            db_prefix: opts.db_prefix.clone(),
            cache_dir: opts.cache_dir.clone(),
            cache_stem: opts.cache_stem.clone(),
            cache_db_path: cache_db_path.clone(),
            cache_meta_path: cache_meta_path.clone(),
            policy: opts.policy.clone(),
            lease: Arc::clone(&opts.lease),
            shared: Arc::clone(&shared),
            cache_lock: Arc::clone(&cache_lock),
            max_retries: opts.max_retries,
            page_size,
            gc_interval_ms,
        };
        let worker_name = format!("s3-upload-{}", summarize_etag(&opts.db_prefix).replace('/', "_"));
        let worker_join = std::thread::Builder::new()
            .name(worker_name)
            .spawn(move || worker_main(ctx, job_rx, result_tx))
            .map_err(|e| format!("spawn upload worker: {}", e))?;
        Ok(Self {
            store,
            db_prefix: opts.db_prefix.clone(),
            location: opts.location,
            cache_dir: opts.cache_dir.clone(),
            cache_stem: opts.cache_stem.clone(),
            cache_db_path,
            wal_path,
            local_db_path,
            page_size,
            policy: opts.policy,
            lease: opts.lease,
            owns_lease: opts.owns_lease,
            max_retries: opts.max_retries,
            cache_lock,
            shared,
            job_tx: Some(job_tx),
            result_rx,
            worker_join: Some(worker_join),
            wal_follower,
            wal_state: WalCaptureState::empty(),
            staged: BTreeMap::new(),
            staged_commits: 0,
            staged_db_size: 0,
            staged_first_capture_at: 0,
            initial_resync_done: false,
            resync_pending: false,
            paused: false,
            fenced: false,
            fenced_reason: None,
            lease_uncertain: false,
            lease_uncertain_reason: None,
            pending_lease_event: None,
            in_flight: None,
            upload_retry: None,
            next_job_id: 1,
            cache_rebuilds: if initial_rebuilt { 1 } else { 0 },
            retry_attempts: 0,
        })
    }

    pub fn location(&self) -> &str {
        &self.location
    }

    pub fn wal_path(&self) -> &Path {
        &self.wal_path
    }

    pub fn wal_bytes(&self) -> u64 {
        fs::metadata(&self.wal_path).map(|m| m.len()).unwrap_or(0)
    }

    pub fn pending_wal_bytes(&self) -> u64 {
        self.wal_follower.unread_bytes(&self.wal_state)
    }

    pub fn staged_estimated_bytes(&self) -> u64 {
        estimate_patch_bytes(self.staged.len(), self.page_size)
    }

    pub fn staged_pages(&self) -> usize {
        self.staged.len()
    }

    pub fn staged_commits(&self) -> u64 {
        self.staged_commits
    }

    pub fn resync_pending(&self) -> bool {
        self.resync_pending
    }

    pub fn paused(&self) -> bool {
        self.paused
    }

    pub fn pending_inflight_bytes(&self) -> u64 {
        let in_flight = self
            .in_flight
            .as_ref()
            .map(|f| f.patch_bytes)
            .unwrap_or(0);
        let retry = self
            .upload_retry
            .as_ref()
            .map(|r| r.patch.bytes.len() as u64)
            .unwrap_or(0);
        let reload = {
            let sh = lock_mutex(&self.shared);
            if sh.reload_required.is_some() {
                self.page_size as u64
            } else {
                0
            }
        };
        in_flight.saturating_add(retry).saturating_add(reload)
    }

    pub fn pending_bytes(&self) -> u64 {
        let resync = if self.resync_pending {
            self.page_size as u64
        } else {
            0
        };
        self.pending_wal_bytes()
            .saturating_add(self.staged_estimated_bytes())
            .saturating_add(resync)
            .saturating_add(self.pending_inflight_bytes())
    }

    pub fn refresh_lease(&mut self, now: u64) {
        let status = self.lease.status();
        if let Some(reason) = status.fenced {
            if !self.fenced {
                self.fenced = true;
                self.fenced_reason = Some(reason.clone());
                self.pending_lease_event = Some(PublishError::fenced(&reason));
            }
        }
        if let Some(unc) = status.uncertainty {
            if !self.lease_uncertain {
                self.lease_uncertain = true;
                self.lease_uncertain_reason = Some(unc.clone());
                self.pending_lease_event = Some(PublishError {
                    code: ERR_LEASE_UNCERTAIN.into(),
                    message: format!("lease uncertain: {}", unc),
                    reason: Some(unc),
                });
            }
        }
        match self.lease.check_ready(now) {
            Ok(()) => {}
            Err((code, reason)) => {
                if code == ERR_LEASE_UNCERTAIN {
                    if !self.lease_uncertain {
                        self.lease_uncertain = true;
                        self.lease_uncertain_reason = Some(reason.clone());
                        self.pending_lease_event = Some(PublishError {
                            code: ERR_LEASE_UNCERTAIN.into(),
                            message: format!("lease uncertain: {}", reason),
                            reason: Some(reason),
                        });
                    }
                } else if reason != "lease_released" && !self.fenced {
                    self.fenced = true;
                    self.fenced_reason = Some(reason.clone());
                    self.pending_lease_event = Some(PublishError::fenced(&reason));
                }
            }
        }
    }

    fn lease_block_error(&self) -> Option<PublishError> {
        if self.lease.status().released {
            return Some(PublishError::fenced("lease_released"));
        }
        if self.fenced || self.lease.status().fenced.is_some() {
            let reason = self
                .fenced_reason
                .clone()
                .or_else(|| self.lease.status().fenced)
                .unwrap_or_else(|| "fenced".into());
            return Some(PublishError::fenced(&reason));
        }
        if self.lease_uncertain || self.lease.status().uncertainty.is_some() {
            let reason = self
                .lease_uncertain_reason
                .clone()
                .or_else(|| self.lease.status().uncertainty)
                .unwrap_or_else(|| "lease_uncertain".into());
            return Some(PublishError {
                code: ERR_LEASE_UNCERTAIN.into(),
                message: format!("lease uncertain: {}", reason),
                reason: Some(reason),
            });
        }
        None
    }

    pub fn fenced(&self) -> bool {
        self.fenced || self.lease.status().fenced.is_some()
    }

    pub fn fenced_reason(&self) -> Option<String> {
        self.fenced_reason
            .clone()
            .or_else(|| self.lease.status().fenced)
    }

    pub fn lease_uncertain(&self) -> bool {
        self.lease_uncertain || self.lease.status().uncertainty.is_some()
    }

    pub fn state_snapshot(&self) -> PublisherState {
        let state = {
            let sh = lock_mutex(&self.shared);
            sh.state.clone()
        };
        PublisherState {
            seq: state.seq,
            db_size: state.db_size,
            page_size: state.page_size,
            updated_at: state.updated_at,
            revision: Some(state.revision),
            lease_generation: Some(state.lease_generation),
        }
    }

    pub fn counters(&self) -> Counters {
        lock_mutex(&self.shared).counters.clone()
    }

    pub fn counters_value(&self) -> Value {
        serde_json::to_value(self.counters()).unwrap_or_else(|_| json!({}))
    }

    pub fn gate_state(&self) -> GatePublisherState {
        let (state, reload_pending) = {
            let sh = lock_mutex(&self.shared);
            (sh.state.clone(), sh.reload_required.is_some())
        };
        GatePublisherState {
            wal_state: self.wal_state.clone(),
            pending_wal_bytes: self.pending_wal_bytes(),
            staged_estimated_bytes: self.staged_estimated_bytes(),
            inflight_bytes: self.pending_inflight_bytes(),
            resync_pending: self.resync_pending || reload_pending,
            page_size: self.page_size,
            seq: state.seq,
            db_size: state.db_size,
            fenced: self.fenced(),
            paused: self.paused,
            lease_uncertain: self.lease_uncertain(),
        }
    }

    fn has_reload_pending(&self) -> bool {
        lock_mutex(&self.shared).reload_required.is_some()
    }

    fn has_staged_work(&self) -> bool {
        if !self.staged.is_empty() {
            return true;
        }
        if self.staged_db_size == 0 {
            return false;
        }
        let committed_db_size = lock_mutex(&self.shared).state.db_size;
        self.staged_db_size != committed_db_size
    }

    fn staging_full(&self) -> bool {
        let max_pages = self.policy.max_pages.max(1);
        let max_bytes = self.policy.max_bytes.max(self.page_size as u64);
        self.staged.len() as u64 >= max_pages || self.staged_estimated_bytes() >= max_bytes
    }

    fn should_flush_staged(&self, now: u64) -> bool {
        if !self.has_staged_work() {
            return false;
        }
        let max_pages = self.policy.max_pages.max(1);
        let max_bytes = self.policy.max_bytes.max(self.page_size as u64);
        let elapsed = if self.staged_first_capture_at > 0 {
            now.saturating_sub(self.staged_first_capture_at)
        } else {
            0
        };
        self.staged.len() as u64 >= max_pages
            || self.staged_estimated_bytes() >= max_bytes
            || elapsed >= self.policy.flush_interval_ms
    }

    fn reset_staged(&mut self) {
        self.staged.clear();
        self.staged_commits = 0;
        self.staged_db_size = 0;
        self.staged_first_capture_at = 0;
    }

    pub fn capture_once(&mut self, now: u64) -> Result<bool, PublishError> {
        if self.fenced || self.lease_uncertain || self.has_reload_pending() {
            return Ok(false);
        }
        let max_pages = self.policy.max_pages.max(1);
        let max_bytes = self.policy.max_bytes.max(self.page_size as u64);
        let remaining_pages = max_pages.saturating_sub(self.staged.len() as u64).max(1);
        let remaining_bytes = max_bytes
            .saturating_sub(self.staged_estimated_bytes())
            .max(self.page_size as u64);
        let limits = CaptureLimits {
            max_pages: Some(remaining_pages),
            max_bytes: Some(remaining_bytes),
            max_frames: None,
        };
        let prev_state = self.wal_state.clone();
        let res = self
            .wal_follower
            .capture(&prev_state, &limits)
            .map_err(|m| PublishError::new("ERR_WAL_CAPTURE", m))?;

        let need_resync = !self.initial_resync_done
            || self.resync_pending
            || ((res.chain_reset || res.unlinked) && prev_state.valid);
        let mut resync_out = None;
        let mut counter_resyncs = 0u64;
        let mut counter_resync_pages = 0u64;
        if need_resync {
            let outcome = match self.local_db_path.clone() {
                Some(local_db) => {
                    let _guard = lock_mutex(&self.cache_lock);
                    resync_from_local_db(&local_db, &self.cache_db_path, self.page_size)
                }
                None => Ok(ResyncResult::Skipped),
            };
            match outcome {
                Ok(ResyncResult::Done(out)) => {
                    self.resync_pending = false;
                    self.initial_resync_done = true;
                    counter_resyncs = 1;
                    counter_resync_pages = out.pages.len() as u64;
                    resync_out = Some(out);
                }
                Ok(ResyncResult::Skipped) => {
                    self.resync_pending = false;
                    self.initial_resync_done = true;
                }
                Ok(ResyncResult::Unstable) => {
                    self.resync_pending = true;
                    self.apply_capture_counters(counter_resyncs, counter_resync_pages, 0, 0, 0);
                    return Ok(false);
                }
                Err(m) => return Err(PublishError::new("ERR_RESYNC", m)),
            }
        }

        let gap_without_new_header = prev_state.valid
            && (res.unlinked
                || (res.chain_reset
                    && res.commits == 0
                    && res.state.valid
                    && res.state.salt_hex == prev_state.salt_hex
                    && res.state.magic == prev_state.magic
                    && res.state.page_size == prev_state.page_size));
        self.wal_state = if gap_without_new_header {
            WalCaptureState::empty()
        } else {
            res.state
        };
        let chain_reset_inc = if res.chain_reset { 1 } else { 0 };

        let lock_pgno = lock_page_number(self.page_size);
        let mut progressed = false;
        if let Some(out) = resync_out {
            let max_page =
                ((out.db_size + self.page_size as u64 - 1) / self.page_size as u64) as u32;
            self.staged.retain(|pgno, _| *pgno <= max_page);
            let new_size = out.db_size != self.committed_db_size();
            let had_new_pages = out.pages.keys().any(|pgno| *pgno != 0 && *pgno != lock_pgno);
            for (pgno, page) in out.pages {
                if pgno != 0 && pgno != lock_pgno {
                    self.staged.insert(pgno, page);
                }
            }
            self.staged_db_size = if new_size { out.db_size } else { 0 };
            if self.staged_first_capture_at == 0 && self.has_staged_work() {
                self.staged_first_capture_at = now;
            }
            progressed |= had_new_pages || new_size;
        }

        let commits_inc = res.commits;
        let frames_inc = res.frames;
        let captured_bytes = res.pages.len();
        let frames_processed = captured_bytes > 0 || res.db_size_bytes > 0 || res.commits > 0;
        if frames_processed {
            if self.staged_first_capture_at == 0 {
                self.staged_first_capture_at = now;
            }
            for (pgno, page) in res.pages {
                if pgno != 0 && pgno != lock_pgno {
                    self.staged.insert(pgno, page);
                }
            }
            self.staged_commits += res.commits;
            if res.db_size_bytes > 0 {
                self.staged_db_size = res.db_size_bytes;
            }
            progressed = true;
        }
        self.apply_capture_counters(
            counter_resyncs,
            counter_resync_pages,
            commits_inc,
            frames_inc,
            chain_reset_inc,
        );
        if !frames_processed {
            return Ok(progressed);
        }
        Ok(progressed)
    }

    fn committed_db_size(&self) -> u64 {
        lock_mutex(&self.shared).state.db_size
    }

    fn apply_capture_counters(
        &mut self,
        resyncs: u64,
        resync_pages: u64,
        commits: u64,
        frames: u64,
        chain_resets: u64,
    ) {
        if resyncs == 0 && resync_pages == 0 && commits == 0 && frames == 0 && chain_resets == 0 {
            return;
        }
        let mut sh = lock_mutex(&self.shared);
        sh.counters.resyncs += resyncs;
        sh.counters.resync_pages += resync_pages;
        sh.counters.captured_commits += commits;
        sh.counters.wal_frames += frames;
        sh.counters.chain_resets += chain_resets;
    }

    fn prepare_patch(&mut self, _now: u64) -> Result<Option<PreparedPatch>, PublishError> {
        let committed_db_size = self.committed_db_size();
        if self.staged.is_empty() {
            if self.staged_db_size == 0 || self.staged_db_size == committed_db_size {
                self.reset_staged();
                return Ok(None);
            }
            let size = self.staged_db_size;
            self.reset_staged();
            self.staged_db_size = size;
            return Err(PublishError::new(
                "ERR_DELTA_ENCODE",
                "database size changed without any page changes",
            ));
        }
        let pages = std::mem::take(&mut self.staged);
        let staged_db_size = self.staged_db_size;
        let staged_commits = self.staged_commits;
        self.staged_commits = 0;
        self.staged_db_size = 0;
        self.staged_first_capture_at = 0;
        let db_size = if staged_db_size > 0 {
            staged_db_size
        } else {
            committed_db_size
        };
        let mut pages = pages;
        let lock_pgno = lock_page_number(self.page_size);
        pages.remove(&lock_pgno);
        if pages.is_empty() {
            if db_size == committed_db_size {
                return Ok(None);
            }
            self.staged_db_size = staged_db_size;
            self.staged_commits = staged_commits;
            return Err(PublishError::new(
                "ERR_DELTA_ENCODE",
                "database size changed without non-lock page changes",
            ));
        }
        let pages_count = pages.len();
        let buf = match encode_delta_segment(self.page_size, db_size, &pages) {
            Ok(b) => b,
            Err(e) => {
                self.staged = pages;
                self.staged_commits = staged_commits;
                self.staged_db_size = staged_db_size;
                return Err(PublishError::new("ERR_DELTA_ENCODE", e));
            }
        };
        let sha256 = sha256_hex(&buf);
        Ok(Some(PreparedPatch {
            bytes: buf,
            sha256,
            pages_count,
            pages,
            db_size,
        }))
    }

    fn submit_prepared_patch(
        &mut self,
        patch: PreparedPatch,
        now: u64,
    ) -> Result<(), PublishError> {
        if self.in_flight.is_some() {
            return Err(PublishError::new(
                ERR_S3_WORKER,
                "upload worker already has an in-flight job",
            ));
        }
        let job_id = self.next_job_id;
        self.next_job_id = self.next_job_id.wrapping_add(1);
        let patch_bytes = patch.bytes.len() as u64;
        let tx = self
            .job_tx
            .as_ref()
            .ok_or_else(|| PublishError::new(ERR_S3_WORKER, "upload worker is stopped"))?;
        tx.send(WorkerJob::Flush { job_id, patch })
            .map_err(|_| PublishError::new(ERR_S3_WORKER, "upload worker exited"))?;
        self.in_flight = Some(InFlight {
            job_id,
            patch_bytes,
            submitted_at_ms: now,
        });
        Ok(())
    }

    fn submit_next_job(&mut self, now: u64, force_staged: bool) -> Result<bool, PublishError> {
        if self.in_flight.is_some() || self.has_reload_pending() {
            return Ok(false);
        }
        if let Some(retry) = &self.upload_retry {
            if now < retry.next_at_ms {
                return Ok(false);
            }
            let retry = self.upload_retry.take().expect("checked above");
            self.submit_prepared_patch(retry.patch, now)?;
            return Ok(true);
        }
        if !self.has_staged_work() {
            return Ok(false);
        }
        if !force_staged && !self.should_flush_staged(now) {
            return Ok(false);
        }
        match self.prepare_patch(now)? {
            Some(patch) => {
                self.submit_prepared_patch(patch, now)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    fn consume_result(&mut self, res: WorkerResult, now: u64) -> Completion {
        match res.outcome {
            Ok(success) => {
                self.retry_attempts = 0;
                Completion::Flush(FlushOutcome {
                    seq: success.seq,
                    pages: success.pages,
                    patch_bytes: success.patch_bytes,
                    apply_bytes: success.apply_bytes,
                    state_bytes: success.state_bytes,
                    pruned: 0,
                })
            }
            Err(mut fail) => {
                let err = failure_to_error(&fail);
                {
                    let mut sh = lock_mutex(&self.shared);
                    sh.upload.failures += 1;
                    sh.upload.last_error = Some(UploadErrorInfo {
                        code: err.code.clone(),
                        message: err.message.clone(),
                        reason: err.reason.clone(),
                        at_ms: now,
                    });
                }
                match fail.kind {
                    FailureKind::Lease => {
                        if err.code == ERR_LEASE_UNCERTAIN {
                            self.lease_uncertain = true;
                            self.lease_uncertain_reason = err.reason.clone();
                        } else {
                            self.fenced = true;
                            self.fenced_reason = err
                                .reason
                                .clone()
                                .or_else(|| Some(err.message.clone()));
                        }
                        Completion::Leased(err)
                    }
                    FailureKind::Conflict => {
                        let reason = format!("conflict: {}", err.message);
                        let mut sh = lock_mutex(&self.shared);
                        if sh.reload_required.is_none() {
                            sh.reload_required = Some(reason);
                        }
                        Completion::Conflict(err)
                    }
                    FailureKind::Retryable | FailureKind::Fatal => {
                        if let Some(patch) = fail.patch.take() {
                            self.retry_attempts = self.retry_attempts.saturating_add(1);
                            let delay = backoff_delay(self.retry_attempts as u64);
                            let delay_ms = delay.as_millis() as u64;
                            self.upload_retry = Some(PendingRetry {
                                patch,
                                attempts: self.retry_attempts,
                                next_at_ms: now.saturating_add(delay_ms),
                            });
                            let mut sh = lock_mutex(&self.shared);
                            sh.upload.retries += 1;
                        }
                        Completion::Retryable(err)
                    }
                }
            }
        }
    }

    fn poll_single_completion(
        &mut self,
        now: u64,
        timeout: Option<Duration>,
    ) -> Result<Option<Completion>, PublishError> {
        let received = match timeout {
            Some(wait) => match self.result_rx.recv_timeout(wait) {
                Ok(res) => Some(res),
                Err(RecvTimeoutError::Timeout) => None,
                Err(RecvTimeoutError::Disconnected) => {
                    if self.in_flight.is_some() {
                        return Err(PublishError::new(
                            ERR_S3_WORKER,
                            "upload worker exited with an in-flight job",
                        ));
                    }
                    None
                }
            },
            None => match self.result_rx.try_recv() {
                Ok(res) => Some(res),
                Err(TryRecvError::Empty) => None,
                Err(TryRecvError::Disconnected) => {
                    if self.in_flight.is_some() {
                        return Err(PublishError::new(
                            ERR_S3_WORKER,
                            "upload worker exited with an in-flight job",
                        ));
                    }
                    None
                }
            },
        };
        let Some(res) = received else {
            return Ok(None);
        };
        let matches_in_flight = self
            .in_flight
            .as_ref()
            .map(|f| f.job_id == res.job_id)
            .unwrap_or(false);
        if !matches_in_flight {
            return Ok(None);
        }
        self.in_flight = None;
        Ok(Some(self.consume_result(res, now)))
    }

    fn service_reload_if_needed(&mut self) -> Result<bool, PublishError> {
        if self.in_flight.is_some() {
            return Ok(false);
        }
        let pending = lock_mutex(&self.shared).reload_required.is_some();
        if !pending {
            return Ok(false);
        }
        self.upload_retry = None;
        self.reset_staged();
        self.initial_resync_done = false;
        self.resync_pending = true;
        self.retry_attempts = 0;
        match reload_cache_and_shared(
            &self.store,
            &self.db_prefix,
            &self.cache_dir,
            &self.cache_stem,
            &self.policy,
            &self.shared,
            &self.cache_lock,
        ) {
            Ok(rebuilt) => {
                if rebuilt {
                    self.cache_rebuilds += 1;
                }
                let page_size = lock_mutex(&self.shared).state.page_size;
                if page_size > 0 {
                    self.page_size = page_size;
                }
                Ok(true)
            }
            Err(e) => Err(PublishError::new(ERR_S3_RELOAD, e)),
        }
    }

    pub fn maybe_renew(&mut self, now: u64) -> Result<(), PublishError> {
        self.refresh_lease(now);
        if let Some(err) = self.pending_lease_event.take() {
            return Err(err);
        }
        match self.poll_single_completion(now, None)? {
            Some(Completion::Flush(_)) => Ok(()),
            Some(Completion::Leased(e)) => Err(e),
            Some(Completion::Retryable(e)) | Some(Completion::Conflict(e)) => Err(e),
            None => Ok(()),
        }
    }

    pub fn poll_worker(&mut self, now: u64) -> Result<(), PublishError> {
        self.refresh_lease(now);
        if let Some(err) = self.pending_lease_event.take() {
            return Err(err);
        }
        match self.poll_single_completion(now, None)? {
            Some(Completion::Flush(_)) => Ok(()),
            Some(Completion::Leased(e)) => Err(e),
            Some(Completion::Retryable(e)) | Some(Completion::Conflict(e)) => Err(e),
            None => Ok(()),
        }
    }

    pub fn auto_tick(&mut self, now: u64) -> Result<(), PublishError> {
        self.refresh_lease(now);
        if let Some(err) = self.pending_lease_event.take() {
            return Err(err);
        }
        if let Some(comp) = self.poll_single_completion(now, None)? {
            match comp {
                Completion::Flush(_) => {}
                Completion::Leased(e) => return Err(e),
                Completion::Conflict(e) | Completion::Retryable(e) => {
                    let _ = self.service_reload_if_needed();
                    return Err(e);
                }
            }
        }
        if self.fenced || self.lease_uncertain {
            return Ok(());
        }
        if self.paused {
            return Ok(());
        }
        self.service_reload_if_needed()?;
        if self.fenced || self.lease_uncertain {
            return Ok(());
        }
        for _ in 0..16 {
            if self.in_flight.is_none() {
                self.submit_next_job(now, false)?;
            }
            if self.staging_full() {
                break;
            }
            let progressed = self.capture_once(now)?;
            if self.in_flight.is_none() {
                self.submit_next_job(now, false)?;
            }
            if !progressed {
                break;
            }
        }
        if self.in_flight.is_none() && !self.paused {
            self.submit_next_job(now, false)?;
        }
        Ok(())
    }

    pub fn drain_all_and_flush(&mut self, now: u64) -> Result<DrainOutcome, PublishError> {
        self.refresh_lease(now);
        if let Some(err) = self.lease_block_error() {
            return Err(err);
        }
        let max_failures = self.max_retries.max(1) as u32;
        let mut outcome = DrainOutcome::default();
        let mut retry_failures = 0u32;
        let mut resync_stalls = 0u32;
        let mut pending_comp: Option<Completion> = None;
        loop {
            let cur_now = now_ms().max(now);
            self.refresh_lease(cur_now);
            if let Some(err) = self.lease_block_error() {
                return Err(err);
            }
            let comp = if let Some(c) = pending_comp.take() {
                Some(c)
            } else {
                self.poll_single_completion(cur_now, None)?
            };
            if let Some(comp) = comp {
                match comp {
                    Completion::Flush(f) => {
                        outcome.flushed += 1;
                        outcome.last = Some(f);
                        retry_failures = 0;
                    }
                    Completion::Leased(e) => return Err(e),
                    Completion::Conflict(_) => {
                        retry_failures = 0;
                    }
                    Completion::Retryable(e) => {
                        retry_failures += 1;
                        if retry_failures > max_failures {
                            return Err(e);
                        }
                    }
                }
            }
            if self.in_flight.is_none() {
                self.service_reload_if_needed()?;
            }
            if self.in_flight.is_none() && !self.has_reload_pending() {
                if self.submit_next_job(cur_now, true)? {
                    continue;
                }
            }
            let mut captured = false;
            if !self.has_reload_pending() && !self.staging_full() {
                for _ in 0..10000 {
                    if self.staging_full() {
                        break;
                    }
                    if self.capture_once(cur_now)? {
                        captured = true;
                    } else {
                        break;
                    }
                }
                if self.in_flight.is_none()
                    && !self.has_reload_pending()
                    && self.has_staged_work()
                {
                    if self.submit_next_job(cur_now, true)? {
                        continue;
                    }
                }
            }
            if self.in_flight.is_some() {
                if let Some(comp) =
                    self.poll_single_completion(now_ms().max(now), Some(Duration::from_millis(50)))?
                {
                    pending_comp = Some(comp);
                }
                continue;
            }
            if self.upload_retry.is_some() {
                let next_at = self
                    .upload_retry
                    .as_ref()
                    .map(|r| r.next_at_ms)
                    .unwrap_or(0);
                let now2 = now_ms().max(now);
                if now2 < next_at {
                    let wait = (next_at - now2).min(50).max(1);
                    std::thread::sleep(Duration::from_millis(wait));
                }
                continue;
            }
            if self.has_reload_pending() {
                // service_reload_if_needed at the top of the next iteration
                // either clears this or returns an error.
                continue;
            }
            if !captured
                && !self.has_staged_work()
                && !self.resync_pending
                && self.initial_resync_done
                && self.in_flight.is_none()
                && self.upload_retry.is_none()
            {
                break;
            }
            if self.resync_pending && !captured {
                resync_stalls = resync_stalls.saturating_add(1);
                if resync_stalls > 256 {
                    return Err(PublishError::new(
                        "ERR_RESYNC",
                        "local database kept changing during resync",
                    ));
                }
            } else {
                resync_stalls = 0;
            }
            if !captured
                && !self.has_staged_work()
                && self.in_flight.is_none()
                && self.upload_retry.is_none()
            {
                std::thread::yield_now();
            }
        }
        Ok(outcome)
    }

    pub fn pause(&mut self) {
        self.paused = true;
    }

    pub fn resume(&mut self) {
        self.paused = false;
        self.upload_retry = None;
        self.retry_attempts = 0;
        self.reset_staged();
        self.wal_state = WalCaptureState::empty();
        self.initial_resync_done = false;
        self.resync_pending = false;
    }

    pub fn release_lease(&self, _now: u64) -> Result<(), String> {
        if self.owns_lease {
            self.lease.release()
        } else {
            Ok(())
        }
    }

    pub fn status_json(&self, now: u64) -> Value {
        let (state, cache_valid, reload_required, counters, upload, gc) = {
            let sh = lock_mutex(&self.shared);
            (
                sh.state.clone(),
                sh.cache_valid,
                sh.reload_required.clone(),
                sh.counters.clone(),
                sh.upload.clone(),
                sh.gc.clone(),
            )
        };
        let lease_status = self.lease.status();
        let chain_bytes: u64 = state.patches.iter().map(|p| p.size).sum();
        let cache_size = fs::metadata(&self.cache_db_path).map(|m| m.len()).unwrap_or(0);
        let last_error = upload.last_error.as_ref().map(|e| {
            json!({
                "code": e.code,
                "message": e.message,
                "reason": e.reason,
                "at_ms": e.at_ms,
            })
        });
        let retry = self.upload_retry.as_ref().map(|r| {
            json!({
                "attempts": r.attempts,
                "next_at_ms": r.next_at_ms,
                "bytes": r.patch.bytes.len(),
            })
        });
        json!({
            "backend": "s3",
            "s3_url": self.location,
            "db_prefix": self.db_prefix,
            "location": self.location,
            "state": {
                "revision": state.revision,
                "seq": state.seq,
                "db_size": state.db_size,
                "page_size": state.page_size,
                "updated_at": state.updated_at,
                "lease_generation": state.lease_generation,
                "base_seq": state.base.seq,
                "patch_count": state.patches.len(),
                "patch_bytes": chain_bytes,
                "retired_count": state.retired.len(),
            },
            "fenced": self.fenced(),
            "fenced_reason": self.fenced_reason(),
            "lease_uncertain": self.lease_uncertain(),
            "lease_uncertain_reason": self.lease_uncertain_reason,
            "paused": self.paused,
            "resync_pending": self.resync_pending,
            "staged_pages": self.staged.len(),
            "staged_bytes": self.staged_estimated_bytes(),
            "staged_commits": self.staged_commits,
            "inflight_bytes": self.pending_inflight_bytes(),
            "in_flight_age_ms": self
                .in_flight
                .as_ref()
                .map(|f| now.saturating_sub(f.submitted_at_ms)),
            "pending_bytes": self.pending_bytes(),
            "counters": counters,
            "policy": {
                "delta_flush_interval_ms": self.policy.flush_interval_ms,
                "max_delta_bytes": self.policy.max_bytes,
                "max_delta_pages": self.policy.max_pages,
                "local_storage_limit_bytes": self.policy.local_storage_limit_bytes,
                "max_chain_patches": self.policy.max_chain_patches,
                "max_chain_bytes": self.policy.max_chain_bytes,
                "snapshot_max_age_ms": self.policy.snapshot_max_age_ms,
                "gc_grace_ms": self.policy.gc_grace_ms,
                "orphan_grace_ms": self.policy.orphan_grace_ms,
                "ttl_ms": self.lease.ttl_ms(),
                "gc_interval_ms": self.policy.gc_interval_ms,
            },
            "wal_bytes": self.wal_bytes(),
            "lease": {
                "generation": lease_status.generation,
                "expires_at_ms": lease_status.expires_at_ms,
                "ttl_ms": lease_status.ttl_ms,
                "uncertainty": lease_status.uncertainty,
                "fenced": lease_status.fenced,
                "released": lease_status.released,
                "renewals": lease_status.renewals,
                "renew_failures": lease_status.renew_failures,
                "last_error": lease_status.last_error,
            },
            "upload": {
                "busy": self.in_flight.is_some() || self.upload_retry.is_some(),
                "in_flight": self.in_flight.is_some(),
                "queue_bytes": self.pending_inflight_bytes(),
                "retry_pending": self.upload_retry.is_some(),
                "retry": retry,
                "patches_uploaded": upload.patches_uploaded,
                "patch_bytes_uploaded": upload.patch_bytes_uploaded,
                "state_writes": upload.state_writes,
                "base_renewals": upload.base_renewals,
                "retries": upload.retries,
                "failures": upload.failures,
                "last_success_ms": upload.last_success_ms,
                "last_patch_seq": upload.last_patch_seq,
                "last_etag": upload.last_etag,
                "last_error": last_error,
            },
            "cache": {
                "dir": self.cache_dir.display().to_string(),
                "path": self.cache_db_path.display().to_string(),
                "stem": self.cache_stem,
                "valid": cache_valid,
                "size": cache_size,
                "rebuilds": self.cache_rebuilds,
                "reload_required": reload_required,
                "owns_lease": self.owns_lease,
            },
            "gc": {
                "runs": gc.runs,
                "last_run_ms": gc.last_run_ms,
                "deleted_retired": gc.deleted_retired,
                "deleted_orphans": gc.deleted_orphans,
                "last_errors": gc.last_errors,
            },
            "now_ms": now,
        })
    }
}

impl Drop for S3Publisher {
    fn drop(&mut self) {
        if let Some(tx) = self.job_tx.take() {
            let _ = tx.send(WorkerJob::Shutdown);
        }
        if let Some(join) = self.worker_join.take() {
            let _ = join.join();
        }
    }
}
