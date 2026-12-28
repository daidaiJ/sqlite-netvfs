//! S3 backend I/O helpers: verified downloads, resumable range reads, remote
//! state loading, and local cache materialization.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::format::{atomic_write_file, decode_delta_segment, fsync_dir, valid_page_size};
use crate::s3_state::{
    bound_state, is_lock_page, parse_state, sha256_hex, state_json, state_object_key, S3Policy,
    S3State,
};
use crate::store::{DurableStore, StoreError};

pub const DOWNLOAD_CHUNK_BYTES: u64 = 4 * 1024 * 1024;
pub const MAX_IO_ATTEMPTS: u64 = 5;

pub fn backoff_delay(attempt: u64) -> Duration {
    let shift = attempt.min(6) as u32;
    let ms = 250u64.saturating_mul(1u64 << shift).min(30_000);
    Duration::from_millis(ms)
}

pub fn hex_digest(digest: &[u8]) -> String {
    let mut out = String::with_capacity(digest.len() * 2);
    for byte in digest {
        out.push_str(&format!("{:02x}", byte));
    }
    out
}

pub fn get_with_retry(store: &dyn DurableStore, key: &str) -> Result<Vec<u8>, StoreError> {
    let mut attempt = 0u64;
    loop {
        attempt += 1;
        match store.get(key) {
            Ok(data) => return Ok(data),
            Err(e) if e.is_transient() && attempt < MAX_IO_ATTEMPTS => {
                std::thread::sleep(backoff_delay(attempt));
            }
            Err(e) => return Err(e),
        }
    }
}

pub fn stat_with_retry(
    store: &dyn DurableStore,
    key: &str,
) -> Result<crate::store::ObjectMeta, StoreError> {
    let mut attempt = 0u64;
    loop {
        attempt += 1;
        match store.stat(key) {
            Ok(meta) => return Ok(meta),
            Err(e) if e.is_transient() && attempt < MAX_IO_ATTEMPTS => {
                std::thread::sleep(backoff_delay(attempt));
            }
            Err(e) => return Err(e),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RemoteState {
    pub state: S3State,
    pub etag: String,
    pub raw: Vec<u8>,
}

/// Read and validate `state.json`. `Ok(None)` means the object does not exist.
pub fn read_remote_state(
    store: &dyn DurableStore,
    db_prefix: &str,
    policy: &S3Policy,
) -> Result<Option<RemoteState>, String> {
    let key = state_object_key(db_prefix);
    let mut attempt = 0u64;
    loop {
        attempt += 1;
        match store.get_with_meta(&key) {
            Ok((raw, meta)) => {
                let state = parse_state(&raw, db_prefix, policy)?;
                let etag = meta
                    .etag
                    .ok_or_else(|| format!("{} has no ETag", key))?;
                return Ok(Some(RemoteState { state, etag, raw }));
            }
            Err(StoreError::NotFound) => return Ok(None),
            Err(e) if e.is_transient() && attempt < MAX_IO_ATTEMPTS => {
                std::thread::sleep(backoff_delay(attempt));
            }
            Err(e) => return Err(format!("read {}: {}", key, e)),
        }
    }
}

/// Download an object in resumable range chunks and verify size plus SHA-256.
pub fn download_to_file(
    store: &dyn DurableStore,
    key: &str,
    dest: &Path,
    expected_size: u64,
    expected_sha256: &str,
) -> Result<u64, String> {
    let mut file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(dest)
        .map_err(|e| format!("create {}: {}", dest.display(), e))?;
    let mut hasher = Sha256::new();
    let mut offset = 0u64;
    while offset < expected_size {
        let end = (offset + DOWNLOAD_CHUNK_BYTES).min(expected_size);
        let want = (end - offset) as usize;
        let mut attempt = 0u64;
        let chunk = loop {
            attempt += 1;
            match store.get_range(key, offset, end) {
                Ok(data) if !data.is_empty() && data.len() <= want => break data,
                Ok(_) => {
                    if attempt >= MAX_IO_ATTEMPTS {
                        return Err(format!(
                            "short read on {} at offset {} after {} attempts",
                            key, offset, attempt
                        ));
                    }
                    std::thread::sleep(backoff_delay(attempt));
                }
                Err(e) if e.is_transient() => {
                    if attempt >= MAX_IO_ATTEMPTS {
                        return Err(format!("download {} at {}: {}", key, offset, e));
                    }
                    std::thread::sleep(backoff_delay(attempt));
                }
                Err(StoreError::NotFound) => {
                    return Err(format!("object {} disappeared during download", key));
                }
                Err(e) => return Err(format!("download {}: {}", key, e)),
            }
        };
        file.write_all(&chunk)
            .map_err(|e| format!("write {}: {}", dest.display(), e))?;
        hasher.update(&chunk);
        offset += chunk.len() as u64;
    }
    if offset != expected_size {
        return Err(format!(
            "downloaded {} bytes from {}, expected {}",
            offset, key, expected_size
        ));
    }
    file.sync_all()
        .map_err(|e| format!("fsync {}: {}", dest.display(), e))?;
    let digest = hex_digest(&hasher.finalize());
    if digest != expected_sha256 {
        return Err(format!(
            "sha256 mismatch for {}: got {}, expected {}",
            key, digest, expected_sha256
        ));
    }
    Ok(offset)
}

pub fn download_to_vec(
    store: &dyn DurableStore,
    key: &str,
    expected_size: u64,
    expected_sha256: &str,
) -> Result<Vec<u8>, String> {
    let data = get_with_retry(store, key).map_err(|e| format!("download {}: {}", key, e))?;
    if data.len() as u64 != expected_size {
        return Err(format!(
            "object {} size {} != expected {}",
            key,
            data.len(),
            expected_size
        ));
    }
    let digest = sha256_hex(&data);
    if digest != expected_sha256 {
        return Err(format!(
            "sha256 mismatch for {}: got {}, expected {}",
            key, digest, expected_sha256
        ));
    }
    Ok(data)
}


/// Verify a remote object's size and SHA-256 by streaming range reads.
pub fn verify_remote_sha256(
    store: &dyn DurableStore,
    key: &str,
    expected_size: u64,
    expected_sha256: &str,
) -> Result<(), String> {
    let mut hasher = Sha256::new();
    let mut offset = 0u64;
    while offset < expected_size {
        let end = (offset + DOWNLOAD_CHUNK_BYTES).min(expected_size);
        let want = (end - offset) as usize;
        let mut attempt = 0u64;
        let chunk = loop {
            attempt += 1;
            match store.get_range(key, offset, end) {
                Ok(data) if data.len() == want => break data,
                Ok(_) if attempt >= MAX_IO_ATTEMPTS => {
                    return Err(format!(
                        "short read while verifying {} at offset {}",
                        key, offset
                    ));
                }
                Ok(_) => std::thread::sleep(backoff_delay(attempt)),
                Err(e) if e.is_transient() && attempt < MAX_IO_ATTEMPTS => {
                    std::thread::sleep(backoff_delay(attempt));
                }
                Err(e) => return Err(format!("verify {} at {}: {}", key, offset, e)),
            }
        };
        hasher.update(&chunk);
        offset += chunk.len() as u64;
    }
    let digest = hex_digest(&hasher.finalize());
    if digest != expected_sha256 {
        return Err(format!(
            "sha256 mismatch for {}: got {}, expected {}",
            key, digest, expected_sha256
        ));
    }
    Ok(())
}

/// Ensure an immutable file object exists and matches its content hash.
pub fn upload_file_create_verified(
    store: &dyn DurableStore,
    key: &str,
    path: &Path,
    expected_size: u64,
    expected_sha256: &str,
    max_attempts: u64,
) -> Result<(), String> {
    match store.stat(key) {
        Ok(meta) => {
            if meta.size != expected_size {
                return Err(format!(
                    "object {} already exists with size {}, expected {}",
                    key, meta.size, expected_size
                ));
            }
            return verify_remote_sha256(store, key, expected_size, expected_sha256);
        }
        Err(StoreError::NotFound) => {}
        Err(e) if e.is_transient() => {}
        Err(e) => return Err(format!("stat {}: {}", key, e)),
    }
    let attempts = max_attempts.max(1);
    let mut attempt = 0u64;
    loop {
        attempt += 1;
        match store.put_file_create(key, path) {
            Ok(meta) if meta.size == expected_size => return Ok(()),
            Ok(meta) => {
                return Err(format!(
                    "uploaded object {} has size {}, expected {}",
                    key, meta.size, expected_size
                ));
            }
            Err(StoreError::PreconditionFailed { .. }) => {
                let meta = stat_with_retry(store, key)
                    .map_err(|e| format!("stat {}: {}", key, e))?;
                if meta.size != expected_size {
                    return Err(format!(
                        "object {} already exists with size {}, expected {}",
                        key, meta.size, expected_size
                    ));
                }
                return verify_remote_sha256(store, key, expected_size, expected_sha256);
            }
            Err(e) if e.is_transient() && attempt < attempts => {
                // Reconcile before retrying the immutable create.
                if let Ok(meta) = store.stat(key) {
                    if meta.size != expected_size {
                        return Err(format!(
                            "object {} already exists with size {}, expected {}",
                            key, meta.size, expected_size
                        ));
                    }
                    return verify_remote_sha256(store, key, expected_size, expected_sha256);
                }
                std::thread::sleep(backoff_delay(attempt));
            }
            Err(e) => return Err(format!("upload {}: {}", key, e)),
        }
    }
}

pub fn sqlite_page_size(path: &Path) -> Result<u32, String> {
    let mut file = File::open(path).map_err(|e| format!("open {}: {}", path.display(), e))?;
    let mut header = [0u8; 100];
    file.read_exact(&mut header)
        .map_err(|e| format!("read header {}: {}", path.display(), e))?;
    if &header[0..16] != b"SQLite format 3\0" {
        return Err(format!("{} is not a SQLite database", path.display()));
    }
    let raw = u16::from_be_bytes([header[16], header[17]]);
    let page_size = if raw == 1 { 65536 } else { raw as u32 };
    if !valid_page_size(page_size as u64) {
        return Err(format!(
            "{} has unsupported SQLite page size {}",
            path.display(),
            page_size
        ));
    }
    Ok(page_size)
}

pub fn check_sqlite_file_header(path: &Path, expected_page_size: u32) -> Result<(), String> {
    let mut file = File::open(path).map_err(|e| format!("open {}: {}", path.display(), e))?;
    let mut header = [0u8; 100];
    file.read_exact(&mut header)
        .map_err(|e| format!("read header {}: {}", path.display(), e))?;
    if &header[0..16] != b"SQLite format 3\0" {
        return Err(format!("{} is not a SQLite database", path.display()));
    }
    let raw = u16::from_be_bytes([header[16], header[17]]);
    let page_size = if raw == 1 { 65536 } else { raw as u32 };
    if !valid_page_size(page_size as u64) {
        return Err(format!(
            "{} has invalid SQLite page size {}",
            path.display(),
            page_size
        ));
    }
    if page_size != expected_page_size {
        return Err(format!(
            "{} page size {} != expected {}",
            path.display(),
            page_size,
            expected_page_size
        ));
    }
    Ok(())
}

fn apply_pages_no_sync(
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

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub struct CacheMeta {
    #[serde(default)]
    pub state_revision: u64,
    #[serde(default)]
    pub state_sha256: String,
    #[serde(default)]
    pub seq: u64,
    #[serde(default)]
    pub db_size: u64,
    #[serde(default)]
    pub page_size: u32,
}

pub fn cache_paths(cache_dir: &Path, cache_stem: &str) -> (PathBuf, PathBuf) {
    (
        cache_dir.join(format!("{}.db", cache_stem)),
        cache_dir.join(format!("{}.meta.json", cache_stem)),
    )
}

pub fn cache_meta_from_state(state: &S3State, raw_state: &[u8]) -> CacheMeta {
    CacheMeta {
        state_revision: state.revision,
        state_sha256: sha256_hex(raw_state),
        seq: state.seq,
        db_size: state.db_size,
        page_size: state.page_size,
    }
}

pub fn write_cache_meta(meta_path: &Path, meta: &CacheMeta) -> Result<(), String> {
    let mut text = serde_json::to_string_pretty(meta).map_err(|e| e.to_string())?;
    text.push('\n');
    atomic_write_file(meta_path, text.as_bytes(), true)
        .map_err(|e| format!("write {}: {}", meta_path.display(), e))
}

pub fn read_cache_meta(meta_path: &Path) -> Option<CacheMeta> {
    let text = fs::read_to_string(meta_path).ok()?;
    serde_json::from_str(&text).ok()
}

fn cache_is_valid(db_path: &Path, meta_path: &Path, remote: &RemoteState) -> bool {
    let Some(meta) = read_cache_meta(meta_path) else {
        return false;
    };
    let expected = cache_meta_from_state(&remote.state, &remote.raw);
    if meta != expected {
        return false;
    }
    let Ok(file_meta) = fs::metadata(db_path) else {
        return false;
    };
    if file_meta.len() != remote.state.db_size {
        return false;
    }
    check_sqlite_file_header(db_path, remote.state.page_size).is_ok()
}

pub struct CacheLoad {
    pub state: S3State,
    pub etag: String,
    pub rebuilt: bool,
}

/// Load the committed state and ensure the local materialized cache matches
/// it. Rebuilds the cache from the base snapshot plus patch chain if needed.
pub fn load_and_materialize(
    store: &dyn DurableStore,
    db_prefix: &str,
    cache_dir: &Path,
    cache_stem: &str,
    policy: &S3Policy,
) -> Result<CacheLoad, String> {
    fs::create_dir_all(cache_dir)
        .map_err(|e| format!("mkdir {}: {}", cache_dir.display(), e))?;
    let remote = read_remote_state(store, db_prefix, policy)?
        .ok_or_else(|| format!("state.json is missing under '{}'; run seed first", db_prefix))?;
    let (db_path, meta_path) = cache_paths(cache_dir, cache_stem);
    if cache_is_valid(&db_path, &meta_path, &remote) {
        return Ok(CacheLoad {
            state: remote.state,
            etag: remote.etag,
            rebuilt: false,
        });
    }

    let tmp_path = cache_dir.join(format!(
        "{}.db.rebuild.{}.{}",
        cache_stem,
        std::process::id(),
        crate::time::now_ms()
    ));
    let _ = fs::remove_file(&tmp_path);
    let state = &remote.state;
    let build = (|| -> Result<(), String> {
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
        for patch in &state.patches {
            let buf = download_to_vec(store, &patch.key, patch.size, &patch.sha256)?;
            let (meta, mut pages) = decode_delta_segment(&buf, Some(state.page_size))?;
            if meta.page_count as u64 != patch.pages {
                return Err(format!(
                    "patch seq {} page count {} != state {}",
                    patch.seq, meta.page_count, patch.pages
                ));
            }
            let lock_pgno = crate::s3_state::lock_page_number(state.page_size);
            pages.remove(&lock_pgno);
            apply_pages_no_sync(&mut file, meta.db_size, &pages, state.page_size)?;
        }
        let len = file.metadata().map_err(|e| e.to_string())?.len();
        if len != state.db_size {
            return Err(format!(
                "materialized cache size {} != state.db_size {}",
                len, state.db_size
            ));
        }
        file.sync_all().map_err(|e| e.to_string())?;
        drop(file);
        check_sqlite_file_header(&tmp_path, state.page_size)?;
        fs::rename(&tmp_path, &db_path)
            .map_err(|e| format!("rename {} -> {}: {}", tmp_path.display(), db_path.display(), e))?;
        fsync_dir(cache_dir);
        let meta = cache_meta_from_state(state, &remote.raw);
        write_cache_meta(&meta_path, &meta)?;
        Ok(())
    })();
    if build.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    build?;
    Ok(CacheLoad {
        state: remote.state,
        etag: remote.etag,
        rebuilt: true,
    })
}

/// Serialize the current state and apply the size bounds before CAS.
pub fn prepare_state_write(state: &mut S3State) -> Result<String, String> {
    bound_state(state)?;
    Ok(state_json(state))
}

/// Apply a decoded patch to the local materialized cache and fsync it.
pub fn apply_patch_to_cache(
    db_path: &Path,
    db_size: u64,
    pages: &BTreeMap<u32, Vec<u8>>,
    page_size: u32,
) -> Result<u64, String> {
    let mut file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(db_path)
        .map_err(|e| format!("open {}: {}", db_path.display(), e))?;
    let written = pages
        .keys()
        .filter(|pgno| **pgno != 0 && !is_lock_page(**pgno, page_size))
        .count() as u64
        * page_size as u64;
    apply_pages_no_sync(&mut file, db_size, pages, page_size)?;
    file.sync_all()
        .map_err(|e| format!("fsync {}: {}", db_path.display(), e))?;
    Ok(written)
}
