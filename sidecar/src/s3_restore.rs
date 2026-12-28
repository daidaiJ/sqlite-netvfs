//! S3 `seed` and `restore` operations.
//!
//! Restore downloads the base + patch chain into a temp file, verifies every
//! hash and the SQLite header, optionally runs `quick_check`/`integrity_check`,
//! and only then atomically renames the result into place.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use crate::format::{decode_delta_segment, fsync_dir, PolicyOverrides};
use crate::s3_io::{
    check_sqlite_file_header, download_to_file, download_to_vec, prepare_state_write,
    read_remote_state, sqlite_page_size, upload_file_create_verified,
};
use crate::s3_lease::{acquire_lease, check_lease, release_lease, LeaseCheck, S3AcquireOptions, S3Lease};
use crate::s3_state::{
    is_lock_page, lock_page_number, policy_object_key, sha256_file, snapshot_object_key,
    state_object_key, S3BaseRef, S3Policy, S3RetiredRef, S3State, S3_BACKEND, S3_STATE_SCHEMA,
};
use crate::store::{DurableStore, StoreError};
use crate::time::iso8601_utc;

pub fn read_remote_policy(
    store: &dyn DurableStore,
    db_prefix: &str,
) -> Result<PolicyOverrides, String> {
    let key = policy_object_key(db_prefix);
    let raw = match crate::s3_io::get_with_retry(store, &key) {
        Ok(raw) => raw,
        Err(StoreError::NotFound) => return Ok(PolicyOverrides::default()),
        Err(e) => return Err(format!("read {}: {}", key, e)),
    };
    let value: Value = serde_json::from_slice(&raw)
        .map_err(|e| format!("parse {}: {}", key, e))?;
    let Some(policy) = value.get("policy") else {
        return Ok(PolicyOverrides::default());
    };
    serde_json::from_value::<PolicyOverrides>(policy.clone())
        .map_err(|e| format!("parse policy in {}: {}", key, e))
}

pub fn write_remote_policy(
    store: &dyn DurableStore,
    db_prefix: &str,
    policy: &S3Policy,
    reason: &str,
    updated_at: &str,
) -> Result<(), String> {
    let body = json!({
        "schema": 1,
        "updated_at": updated_at,
        "reason": reason,
        "policy": {
            "version": 1,
            "delta_flush_interval_ms": policy.flush_interval_ms,
            "max_delta_bytes": policy.max_bytes,
            "max_delta_pages": policy.max_pages,
            "local_storage_limit_bytes": policy.local_storage_limit_bytes,
        }
    });
    let mut text = serde_json::to_string_pretty(&body).map_err(|e| e.to_string())?;
    text.push('\n');
    let key = policy_object_key(db_prefix);
    store
        .put(&key, text.as_bytes())
        .map_err(|e| format!("write {}: {}", key, e))?;
    Ok(())
}

#[derive(Debug, Clone)]
pub struct SeedOutcome {
    pub state: S3State,
    pub etag: String,
    pub snapshot_bytes: u64,
    pub snapshot_sha256: String,
    pub page_size: u32,
    pub overwritten: bool,
}

/// Seed a database from a local SQLite snapshot. Acquires and releases the
/// root lease.
pub fn seed_s3(
    store: &dyn DurableStore,
    db_prefix: &str,
    snapshot_path: &Path,
    page_size: u32,
    force: bool,
    policy: &S3Policy,
    opts: &S3AcquireOptions,
    now: u64,
) -> Result<SeedOutcome, String> {
    let (lease, _etag) = acquire_lease(store, opts).map_err(|e| e.to_string())?;
    let result = seed_with_lease(
        store,
        db_prefix,
        snapshot_path,
        page_size,
        force,
        policy,
        lease.generation,
        now,
    );
    let _ = release_lease(store, &lease);
    result
}

/// Seed while the caller already holds the root lease (multi-agent startup
/// or runtime discovery).
pub fn seed_with_lease(
    store: &dyn DurableStore,
    db_prefix: &str,
    snapshot_path: &Path,
    page_size: u32,
    force: bool,
    policy: &S3Policy,
    lease_generation: u64,
    now: u64,
) -> Result<SeedOutcome, String> {
    let detected = sqlite_page_size(snapshot_path)?;
    let page_size = if page_size > 0 { page_size } else { detected };
    if detected != page_size {
        return Err(format!(
            "page size override {} does not match {} (header page size {})",
            page_size,
            snapshot_path.display(),
            detected
        ));
    }
    let (sha256, size) = sha256_file(snapshot_path)?;
    if size == 0 || size % page_size as u64 != 0 {
        return Err(format!(
            "snapshot size {} is not a positive multiple of page size {}",
            size, page_size
        ));
    }
    let existing = read_remote_state(store, db_prefix, policy)?;
    if existing.is_some() && !force {
        return Err(format!(
            "{} already exists (use --force to overwrite)",
            state_object_key(db_prefix)
        ));
    }
    if let Some(remote) = &existing {
        if remote.state.lease_generation > lease_generation {
            return Err(format!(
                "lease generation {} is behind state.json lease_generation {}; refusing to seed from a stale lease",
                lease_generation, remote.state.lease_generation
            ));
        }
    }
    let key = snapshot_object_key(db_prefix, 0, &sha256);
    upload_file_create_verified(store, &key, snapshot_path, size, &sha256, 4)?;

    let mut retired: Vec<S3RetiredRef> = Vec::new();
    let revision = match &existing {
        Some(remote) => {
            let eligible = now.saturating_add(policy.gc_grace_ms);
            retired.extend(remote.state.retired.iter().cloned());
            retired.push(S3RetiredRef {
                key: remote.state.base.key.clone(),
                sha256: remote.state.base.sha256.clone(),
                size: remote.state.base.size,
                eligible_after_ms: eligible,
            });
            for patch in &remote.state.patches {
                retired.push(S3RetiredRef {
                    key: patch.key.clone(),
                    sha256: patch.sha256.clone(),
                    size: patch.size,
                    eligible_after_ms: eligible,
                });
            }
            remote.state.revision.saturating_add(1)
        }
        None => 1,
    };
    let mut state = S3State {
        schema: S3_STATE_SCHEMA,
        backend: S3_BACKEND.to_string(),
        revision,
        seq: 0,
        db_size: size,
        page_size,
        updated_at: iso8601_utc(now),
        lease_generation,
        base: S3BaseRef {
            seq: 0,
            key: key.clone(),
            sha256: sha256.clone(),
            size,
            created_at_ms: Some(now),
        },
        patches: Vec::new(),
        retired,
    };
    let body = prepare_state_write(&mut state)?;
    let state_key = state_object_key(db_prefix);
    let etag = match &existing {
        Some(remote) => match store.put_if_match(&state_key, body.as_bytes(), &remote.etag) {
            Ok(meta) => match meta.etag.filter(|e| !e.is_empty()) {
                Some(etag) => etag,
                None => {
                    let check = read_remote_state(store, db_prefix, policy)?
                        .ok_or_else(|| "state.json vanished after seed".to_string())?;
                    if check.state.seq == 0
                        && check.state.base.key == key
                        && check.state.base.sha256 == sha256
                        && check.state.lease_generation == lease_generation
                    {
                        check.etag
                    } else {
                        return Err(
                            "state.json write returned no ETag and read-back does not match seed"
                                .into(),
                        );
                    }
                }
            },
            Err(StoreError::PreconditionFailed { .. })
            | Err(StoreError::Ambiguous { .. })
            | Err(StoreError::Retryable { .. }) => {
                let check = read_remote_state(store, db_prefix, policy)?
                    .ok_or_else(|| "state.json vanished during seed".to_string())?;
                if check.state.seq == 0
                    && check.state.base.key == key
                    && check.state.base.sha256 == sha256
                    && check.state.lease_generation == lease_generation
                {
                    check.etag
                } else {
                    return Err(format!("{} changed concurrently during seed", state_key));
                }
            }
            Err(e) => return Err(format!("write {}: {}", state_key, e)),
        },
        None => match store.put_create(&state_key, body.as_bytes()) {
            Ok(meta) => match meta.etag.filter(|e| !e.is_empty()) {
                Some(etag) => etag,
                None => {
                    let check = read_remote_state(store, db_prefix, policy)?
                        .ok_or_else(|| "state.json vanished after seed".to_string())?;
                    if check.state.seq == 0
                        && check.state.base.key == key
                        && check.state.base.sha256 == sha256
                        && check.state.lease_generation == lease_generation
                    {
                        check.etag
                    } else {
                        return Err(
                            "state.json create returned no ETag and read-back does not match seed"
                                .into(),
                        );
                    }
                }
            },
            Err(StoreError::PreconditionFailed { .. }) => {
                return Err(format!("{} was created concurrently", state_key));
            }
            Err(e) if e.is_transient() => {
                let check = read_remote_state(store, db_prefix, policy)?;
                match check {
                    Some(check)
                        if check.state.seq == 0
                            && check.state.base.key == key
                            && check.state.base.sha256 == sha256
                            && check.state.lease_generation == lease_generation =>
                    {
                        check.etag
                    }
                    _ => return Err(format!("write {}: {}", state_key, e)),
                }
            }
            Err(e) => return Err(format!("write {}: {}", state_key, e)),
        },
    };
    write_remote_policy(store, db_prefix, policy, "netvfs-sidecar seed", &iso8601_utc(now))?;
    Ok(SeedOutcome {
        state,
        etag,
        snapshot_bytes: size,
        snapshot_sha256: sha256,
        page_size,
        overwritten: existing.is_some(),
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IntegrityCheck {
    None,
    Quick,
    Full,
}

impl IntegrityCheck {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Quick => "quick",
            Self::Full => "full",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value.to_ascii_lowercase().as_str() {
            "none" | "off" => Ok(Self::None),
            "quick" => Ok(Self::Quick),
            "full" => Ok(Self::Full),
            other => Err(format!(
                "invalid --integrity-check '{}': expected none, quick, or full",
                other
            )),
        }
    }
}

#[derive(Debug, Clone)]
pub struct S3RestoreOptions {
    pub ttl_ms: u64,
    pub wait_lease_ms: u64,
    pub takeover: bool,
    pub lease_token: Option<String>,
    pub force: bool,
    pub dry_run: bool,
    pub integrity_check: IntegrityCheck,
}

impl Default for S3RestoreOptions {
    fn default() -> Self {
        Self {
            ttl_ms: crate::s3_state::DEFAULT_S3_TTL_MS,
            wait_lease_ms: 32_000,
            takeover: false,
            lease_token: None,
            force: false,
            dry_run: false,
            integrity_check: IntegrityCheck::None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct S3RestoreOutcome {
    pub state: S3State,
    pub bytes: u64,
    pub patches_applied: usize,
    pub removed_sidecars: Vec<String>,
    pub dry_run: bool,
    pub integrity_check: &'static str,
    pub plan: Option<Value>,
}

fn sidecar_paths(target: &Path) -> Vec<(PathBuf, &'static str)> {
    vec![
        (PathBuf::from(format!("{}-wal", target.display())), "-wal"),
        (PathBuf::from(format!("{}-shm", target.display())), "-shm"),
        (
            PathBuf::from(format!("{}-journal", target.display())),
            "-journal",
        ),
    ]
}

fn verify_temp_integrity(path: &Path, check: IntegrityCheck) -> Result<(), String> {
    let pragma = match check {
        IntegrityCheck::None => return Ok(()),
        IntegrityCheck::Quick => "PRAGMA quick_check",
        IntegrityCheck::Full => "PRAGMA integrity_check",
    };
    let conn = rusqlite::Connection::open_with_flags(
        path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(|e| format!("open {} for integrity check: {}", path.display(), e))?;
    let mut stmt = conn
        .prepare(pragma)
        .map_err(|e| format!("prepare {}: {}", pragma, e))?;
    let rows = stmt
        .query_map([], |row| row.get::<_, String>(0))
        .map_err(|e| format!("run {}: {}", pragma, e))?;
    let mut lines = 0usize;
    for row in rows {
        let line = row.map_err(|e| format!("read {}: {}", pragma, e))?;
        lines += 1;
        if line != "ok" {
            return Err(format!("integrity check failed: {}", line));
        }
    }
    if lines == 0 {
        return Err("integrity check returned no rows".into());
    }
    Ok(())
}

struct TempGuard {
    path: PathBuf,
    armed: bool,
}

impl TempGuard {
    fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = fs::remove_file(&self.path);
        }
    }
}

pub fn restore_s3(
    store: &dyn DurableStore,
    db_prefix: &str,
    target: &Path,
    policy: &S3Policy,
    opts: &S3RestoreOptions,
    now: u64,
    lease: Option<&S3Lease>,
) -> Result<S3RestoreOutcome, String> {
    if let Some(borrowed) = lease {
        // A caller sharing the root lease (multi-agent startup restore) must
        // still verify that the lease is active before reading from S3.
        match check_lease(store, borrowed, crate::time::now_ms()).map_err(|e| e.to_string())? {
            LeaseCheck::Valid { .. } => {}
            LeaseCheck::Missing => return Err("root lease is missing".into()),
            LeaseCheck::OwnerChanged { .. } => return Err("root lease owner changed".into()),
            LeaseCheck::Expired { .. } => return Err("root lease expired".into()),
        }
    }
    let owned_lease = if lease.is_none() {
        let (lease, _etag) = acquire_lease(
            store,
            &S3AcquireOptions {
                token: opts.lease_token.clone(),
                ttl_ms: Some(opts.ttl_ms),
                takeover: opts.takeover,
                wait_ms: Some(opts.wait_lease_ms),
                now_ms: None,
            },
        )
        .map_err(|e| e.to_string())?;
        Some(lease)
    } else {
        None
    };
    let result = restore_inner(store, db_prefix, target, policy, opts, now);
    if let Some(l) = &owned_lease {
        let _ = release_lease(store, l);
    }
    result
}

fn restore_inner(
    store: &dyn DurableStore,
    db_prefix: &str,
    target: &Path,
    policy: &S3Policy,
    opts: &S3RestoreOptions,
    _now: u64,
) -> Result<S3RestoreOutcome, String> {
    let remote = read_remote_state(store, db_prefix, policy)?
        .ok_or_else(|| format!("state.json is missing under '{}'", db_prefix))?;
    let state = remote.state;
    if opts.dry_run {
        let patches: Vec<Value> = state
            .patches
            .iter()
            .map(|p| {
                json!({
                    "seq": p.seq,
                    "key": p.key,
                    "size": p.size,
                    "sha256": p.sha256,
                    "pages": p.pages,
                })
            })
            .collect();
        let plan = json!({
            "base": {
                "seq": state.base.seq,
                "key": state.base.key,
                "size": state.base.size,
                "sha256": state.base.sha256,
            },
            "patches": patches,
            "state": {
                "revision": state.revision,
                "seq": state.seq,
                "db_size": state.db_size,
                "page_size": state.page_size,
                "updated_at": state.updated_at,
            },
            "target": target.display().to_string(),
        });
        return Ok(S3RestoreOutcome {
            state,
            bytes: 0,
            patches_applied: 0,
            removed_sidecars: Vec::new(),
            dry_run: true,
            integrity_check: opts.integrity_check.as_str(),
            plan: Some(plan),
        });
    }

    let mut target_exists_empty = false;
    if let Ok(meta) = fs::metadata(target) {
        if meta.is_dir() {
            return Err(format!("target {} is a directory", target.display()));
        }
        if meta.len() > 0 && !opts.force {
            return Err(format!(
                "target {} already exists and is non-empty (use --force to overwrite)",
                target.display()
            ));
        }
        target_exists_empty = meta.len() == 0;
    }
    for (path, suffix) in sidecar_paths(target) {
        if path.exists() && !opts.force {
            return Err(format!(
                "target sidecar {}{} exists (stop the database and remove it or use --force)",
                target.display(),
                suffix
            ));
        }
    }
    let parent = target
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("."));
    fs::create_dir_all(&parent).map_err(|e| format!("mkdir {}: {}", parent.display(), e))?;
    let tmp_path = PathBuf::from(format!(
        "{}.restore-{}-{}.tmp",
        target.display(),
        std::process::id(),
        crate::time::now_ms()
    ));
    let _ = fs::remove_file(&tmp_path);
    let mut guard = TempGuard::new(tmp_path.clone());

    download_to_file(
        store,
        &state.base.key,
        &tmp_path,
        state.base.size,
        &state.base.sha256,
    )?;
    check_sqlite_file_header(&tmp_path, state.page_size)?;
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&tmp_path)
        .map_err(|e| format!("open {}: {}", tmp_path.display(), e))?;
    let mut patches_applied = 0usize;
    for patch in &state.patches {
        let buf = download_to_vec(store, &patch.key, patch.size, &patch.sha256)?;
        let (meta, mut pages) = decode_delta_segment(&buf, Some(state.page_size))?;
        if meta.page_count as u64 != patch.pages {
            return Err(format!(
                "patch seq {} page count {} != state {}",
                patch.seq, meta.page_count, patch.pages
            ));
        }
        let lock_pgno = lock_page_number(state.page_size);
        pages.remove(&lock_pgno);
        write_pages(&mut file, meta.db_size, &pages, state.page_size)?;
        patches_applied += 1;
    }
    let len = file
        .metadata()
        .map_err(|e| format!("stat {}: {}", tmp_path.display(), e))?
        .len();
    if len != state.db_size {
        return Err(format!(
            "restored size {} != state.db_size {}",
            len, state.db_size
        ));
    }
    file.sync_all()
        .map_err(|e| format!("fsync {}: {}", tmp_path.display(), e))?;
    drop(file);
    verify_temp_integrity(&tmp_path, opts.integrity_check)?;
    check_sqlite_file_header(&tmp_path, state.page_size)?;
    if let Ok(meta) = fs::metadata(target) {
        if meta.is_dir() {
            return Err(format!("target {} is a directory", target.display()));
        }
    }
    if let Err(e) = fs::rename(&tmp_path, target) {
        if cfg!(windows) && target.exists() && (opts.force || target_exists_empty) {
            fs::remove_file(target)
                .map_err(|re| format!("replace {}: {} (rename: {})", target.display(), re, e))?;
            fs::rename(&tmp_path, target)
                .map_err(|e2| format!("rename {} -> {}: {}", tmp_path.display(), target.display(), e2))?;
        } else {
            return Err(format!(
                "rename {} -> {}: {}",
                tmp_path.display(),
                target.display(),
                e
            ));
        }
    }
    guard.disarm();
    let mut removed_sidecars = Vec::new();
    if let Some(parent) = target.parent().filter(|p| !p.as_os_str().is_empty()) {
        fsync_dir(parent);
    }
    for (path, _suffix) in sidecar_paths(target) {
        match fs::remove_file(&path) {
            Ok(()) => removed_sidecars.push(path.display().to_string()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(format!("remove {}: {}", path.display(), e)),
        }
    }
    Ok(S3RestoreOutcome {
        state,
        bytes: len,
        patches_applied,
        removed_sidecars,
        dry_run: false,
        integrity_check: opts.integrity_check.as_str(),
        plan: None,
    })
}

fn write_pages(
    file: &mut File,
    db_size: u64,
    pages: &BTreeMap<u32, Vec<u8>>,
    page_size: u32,
) -> Result<(), String> {
    for (&pgno, page) in pages {
        if pgno == 0 || is_lock_page(pgno, page_size) {
            continue;
        }
        if page.len() != page_size as usize {
            return Err(format!(
                "page {} has {} bytes, expected {}",
                pgno,
                page.len(),
                page_size
            ));
        }
        let offset = (pgno as u64 - 1) * page_size as u64;
        file.seek(SeekFrom::Start(offset))
            .map_err(|e| e.to_string())?;
        file.write_all(page).map_err(|e| e.to_string())?;
    }
    let len = file.metadata().map_err(|e| e.to_string())?.len();
    if len != db_size {
        file.set_len(db_size).map_err(|e| e.to_string())?;
    }
    Ok(())
}
