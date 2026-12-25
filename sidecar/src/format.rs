//! File and JSON formats shared with drivers/ts-sqlite/src/deltastream/.
//!
//! Formats intentionally byte-match the TypeScript implementation:
//! - `.dsp` delta segments (`DSDELTA1`, little-endian, trailer CRC-32 IEEE)
//! - `state.json`, `owner.json`, `policy.json` (2-space pretty JSON + newline)
//! - atomic write = temp file + fsync + rename + parent-dir fsync

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use serde::{Deserialize, Serialize};

use crate::crc32::crc32;
use crate::time::{iso8601_utc, now_ms};

pub const DELTA_MAGIC: &[u8; 8] = b"DSDELTA1";
pub const DELTA_HEADER_BYTES: usize = 32;
pub const DELTA_VERSION: u32 = 1;
pub const CRC_BYTES: usize = 4;
pub const PATCH_HEADER_BYTES: u64 = 32;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

pub fn now_iso() -> String {
    iso8601_utc(now_ms())
}

// ---------------------------------------------------------------------------
// Delta segment (`patch-NNNNNNNN.dsp`)

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DeltaMeta {
    pub page_size: u32,
    pub page_count: u32,
    pub db_size: u64,
}

pub fn valid_page_size(page_size: u64) -> bool {
    (512..=65536).contains(&page_size) && (page_size & (page_size - 1)) == 0
}

pub fn estimate_patch_bytes(page_count: usize, page_size: u32) -> u64 {
    if page_count == 0 {
        return 0;
    }
    PATCH_HEADER_BYTES + page_count as u64 * (4 + page_size as u64) + CRC_BYTES as u64
}

pub fn encode_delta_segment(
    page_size: u32,
    db_size: u64,
    pages: &BTreeMap<u32, Vec<u8>>,
) -> Result<Vec<u8>, String> {
    if !valid_page_size(page_size as u64) {
        return Err(format!("bad delta page size {}", page_size));
    }
    let total = estimate_patch_bytes(pages.len(), page_size) as usize;
    let mut out = Vec::with_capacity(total);
    out.extend_from_slice(DELTA_MAGIC);
    out.extend_from_slice(&DELTA_VERSION.to_le_bytes());
    out.extend_from_slice(&page_size.to_le_bytes());
    out.extend_from_slice(&(pages.len() as u32).to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&db_size.to_le_bytes());
    let mut prev = 0u32;
    for (&pgno, data) in pages {
        if pgno == 0 || pgno <= prev {
            return Err(format!(
                "invalid page number {} (not strictly ascending)",
                pgno
            ));
        }
        if data.len() != page_size as usize {
            return Err(format!(
                "page {} has {} bytes, expected {}",
                pgno,
                data.len(),
                page_size
            ));
        }
        out.extend_from_slice(&pgno.to_le_bytes());
        out.extend_from_slice(data);
        prev = pgno;
    }
    let crc = crc32(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    Ok(out)
}

pub fn decode_delta_segment(
    buf: &[u8],
    expected_page_size: Option<u32>,
) -> Result<(DeltaMeta, BTreeMap<u32, Vec<u8>>), String> {
    if buf.len() < DELTA_HEADER_BYTES + CRC_BYTES {
        return Err("delta segment too short".into());
    }
    if &buf[0..8] != DELTA_MAGIC {
        return Err("bad delta magic".into());
    }
    let version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
    if version != DELTA_VERSION {
        return Err(format!("unsupported delta version {}", version));
    }
    let page_size = u32::from_le_bytes(buf[12..16].try_into().unwrap());
    let page_count = u32::from_le_bytes(buf[16..20].try_into().unwrap());
    let db_size = u64::from_le_bytes(buf[24..32].try_into().unwrap());
    if let Some(expected) = expected_page_size {
        if page_size != expected {
            return Err(format!(
                "delta page size {} != expected {}",
                page_size, expected
            ));
        }
    }
    if !valid_page_size(page_size as u64) {
        return Err(format!("bad delta page size {}", page_size));
    }
    let expected_len =
        DELTA_HEADER_BYTES as u64 + page_count as u64 * (4 + page_size as u64) + CRC_BYTES as u64;
    if buf.len() as u64 != expected_len {
        return Err(format!(
            "delta length {} != expected {}",
            buf.len(),
            expected_len
        ));
    }
    let stored_crc = u32::from_le_bytes(buf[buf.len() - CRC_BYTES..].try_into().unwrap());
    let calc_crc = crc32(&buf[..buf.len() - CRC_BYTES]);
    if stored_crc != calc_crc {
        return Err("delta crc32 mismatch".into());
    }
    let mut pages = BTreeMap::new();
    let mut off = DELTA_HEADER_BYTES;
    let mut prev = 0u32;
    for _ in 0..page_count {
        let pgno = u32::from_le_bytes(buf[off..off + 4].try_into().unwrap());
        if pgno <= prev {
            return Err(format!("delta pages not strictly sorted at {}", pgno));
        }
        prev = pgno;
        let page = buf[off + 4..off + 4 + page_size as usize].to_vec();
        pages.insert(pgno, page);
        off += 4 + page_size as usize;
    }
    Ok((
        DeltaMeta {
            page_size,
            page_count,
            db_size,
        },
        pages,
    ))
}

pub fn patch_file_name(seq: u64) -> String {
    format!("patch-{:08}.dsp", seq)
}

#[derive(Debug, Clone)]
pub struct PatchFile {
    pub seq: u64,
    pub path: PathBuf,
    pub bytes: u64,
}

pub fn list_patch_files(patches_dir: &Path) -> Vec<PatchFile> {
    let mut out = Vec::new();
    let rd = match fs::read_dir(patches_dir) {
        Ok(rd) => rd,
        Err(_) => return out,
    };
    for entry in rd.flatten() {
        let name = match entry.file_name().into_string() {
            Ok(n) => n,
            Err(_) => continue,
        };
        let rest = match name
            .strip_prefix("patch-")
            .and_then(|s| s.strip_suffix(".dsp"))
        {
            Some(r) => r,
            None => continue,
        };
        if rest.is_empty() || !rest.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        let seq: u64 = match rest.parse() {
            Ok(s) => s,
            Err(_) => continue,
        };
        let path = entry.path();
        let bytes = entry.metadata().map(|m| m.len()).unwrap_or(0);
        out.push(PatchFile { seq, path, bytes });
    }
    out.sort_by_key(|p| p.seq);
    out
}

pub fn prune_applied_patches(patches_dir: &Path, applied_seq: u64, keep: usize) -> u64 {
    let applied: Vec<PatchFile> = list_patch_files(patches_dir)
        .into_iter()
        .filter(|p| p.seq <= applied_seq)
        .collect();
    if applied.len() <= keep {
        return 0;
    }
    let mut deleted = 0u64;
    for p in &applied[..applied.len() - keep] {
        if fs::remove_file(&p.path).is_ok() {
            deleted += 1;
        }
    }
    if deleted > 0 {
        fsync_dir(patches_dir);
    }
    deleted
}

// ---------------------------------------------------------------------------
// Atomic file primitives

pub fn fsync_dir(dir: &Path) {
    // Directory fsync is best-effort: some filesystems reject it.
    if let Ok(f) = File::open(dir) {
        let _ = f.sync_all();
    }
}

pub fn atomic_write_file(dest: &Path, data: &[u8], fsync: bool) -> io::Result<()> {
    if let Some(parent) = dest.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let n = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut tmp_name = dest.as_os_str().to_os_string();
    tmp_name.push(format!(".tmp.{}.{}", std::process::id(), n));
    let tmp = PathBuf::from(tmp_name);
    let result = (|| -> io::Result<()> {
        let mut f = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        f.write_all(data)?;
        if fsync {
            f.sync_all()?;
        }
        drop(f);
        fs::rename(&tmp, dest)?;
        if fsync {
            if let Some(parent) = dest.parent() {
                if !parent.as_os_str().is_empty() {
                    fsync_dir(parent);
                }
            }
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

pub fn atomic_copy_file(src: &Path, dest: &Path, fsync: bool) -> io::Result<u64> {
    if let Some(parent) = dest.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let n = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut tmp_name = dest.as_os_str().to_os_string();
    tmp_name.push(format!(".tmp.{}.{}", std::process::id(), n));
    let tmp = PathBuf::from(tmp_name);
    let result = (|| -> io::Result<u64> {
        let mut source = File::open(src)?;
        let mut out = OpenOptions::new().create_new(true).write(true).open(&tmp)?;
        let bytes = io::copy(&mut source, &mut out)?;
        if fsync {
            out.sync_all()?;
        }
        drop(out);
        fs::rename(&tmp, dest)?;
        if fsync {
            if let Some(parent) = dest.parent() {
                if !parent.as_os_str().is_empty() {
                    fsync_dir(parent);
                }
            }
        }
        Ok(bytes)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

pub fn apply_pages_to_snapshot(
    snapshot_path: &Path,
    db_size: u64,
    pages: &BTreeMap<u32, Vec<u8>>,
    page_size: u32,
) -> Result<u64, String> {
    let mut f = OpenOptions::new()
        .read(true)
        .write(true)
        .open(snapshot_path)
        .map_err(|e| format!("open {}: {}", snapshot_path.display(), e))?;
    for (&pgno, page) in pages {
        if pgno == 0 {
            return Err("invalid page number 0".into());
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
        f.seek(SeekFrom::Start(offset)).map_err(|e| e.to_string())?;
        f.write_all(page).map_err(|e| e.to_string())?;
    }
    let len = f.metadata().map_err(|e| e.to_string())?.len();
    if len != db_size {
        f.set_len(db_size).map_err(|e| e.to_string())?;
    }
    f.sync_all().map_err(|e| e.to_string())?;
    Ok(pages.len() as u64 * page_size as u64)
}

pub fn read_exact_at(f: &mut File, offset: u64, len: usize) -> io::Result<Vec<u8>> {
    f.seek(SeekFrom::Start(offset))?;
    let mut buf = vec![0u8; len];
    f.read_exact(&mut buf)?;
    Ok(buf)
}

// ---------------------------------------------------------------------------
// state.json

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotApplyState {
    pub seq: u64,
    pub db_size: u64,
    pub page_size: u32,
    pub updated_at: String,
}

pub fn state_json(state: &SnapshotApplyState) -> String {
    let mut s = serde_json::to_string_pretty(state).expect("serialize state");
    s.push('\n');
    s
}

pub fn read_state(state_path: &Path) -> Result<SnapshotApplyState, String> {
    let text = fs::read_to_string(state_path)
        .map_err(|e| format!("read {}: {}", state_path.display(), e))?;
    serde_json::from_str(&text).map_err(|e| format!("parse {}: {}", state_path.display(), e))
}

// ---------------------------------------------------------------------------
// owner.json (lease)

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct Lease {
    pub token: String,
    pub epoch: u64,
    #[serde(default)]
    pub hostname: String,
    #[serde(default)]
    pub pid: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid_ns: Option<String>,
    #[serde(default)]
    pub acquired_at_ms: u64,
    pub expires_at_ms: u64,
    #[serde(default)]
    pub ttl_ms: u64,
}

pub fn lease_json(lease: &Lease) -> String {
    let mut s = serde_json::to_string_pretty(lease).expect("serialize lease");
    s.push('\n');
    s
}

pub fn owner_file(durable_dir: &Path) -> PathBuf {
    durable_dir.join("owner.json")
}

/// TS `readOwner`: a missing, malformed or schema-invalid owner.json is `None`.
pub fn read_owner(durable_dir: &Path) -> Result<Option<Lease>, String> {
    let path = owner_file(durable_dir);
    let text = match fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(format!("read {}: {}", path.display(), e)),
    };
    let value: serde_json::Value = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(_) => return Ok(None),
    };
    let obj = match value.as_object() {
        Some(o) => o,
        None => return Ok(None),
    };
    if !obj.get("token").map(|v| v.is_string()).unwrap_or(false)
        || !obj.get("epoch").map(|v| v.is_u64()).unwrap_or(false)
        || !obj
            .get("expires_at_ms")
            .map(|v| v.is_u64())
            .unwrap_or(false)
    {
        return Ok(None);
    }
    match serde_json::from_value::<Lease>(value) {
        Ok(l) => Ok(Some(l)),
        Err(_) => Ok(None),
    }
}

// ---------------------------------------------------------------------------
// policy.json

pub const DEFAULT_DELTA_FLUSH_INTERVAL_MS: u64 = 100;
pub const DEFAULT_MAX_DELTA_BYTES: u64 = 1024 * 1024;
pub const DEFAULT_MAX_DELTA_PAGES: u64 = 256;
pub const DEFAULT_LOCAL_STORAGE_LIMIT_BYTES: u64 = 64 * 1024 * 1024;

#[derive(Debug, Clone, Copy, Default, Deserialize)]
pub struct PolicyOverrides {
    #[serde(default)]
    pub delta_flush_interval_ms: Option<u64>,
    #[serde(default)]
    pub max_delta_bytes: Option<u64>,
    #[serde(default)]
    pub max_delta_pages: Option<u64>,
    #[serde(default)]
    pub local_storage_limit_bytes: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PublisherPolicy {
    pub max_pages: u64,
    pub max_bytes: u64,
    pub flush_interval_ms: u64,
    pub local_storage_limit_bytes: u64,
}

impl Default for PublisherPolicy {
    fn default() -> Self {
        Self {
            max_pages: DEFAULT_MAX_DELTA_PAGES,
            max_bytes: DEFAULT_MAX_DELTA_BYTES,
            flush_interval_ms: DEFAULT_DELTA_FLUSH_INTERVAL_MS,
            local_storage_limit_bytes: DEFAULT_LOCAL_STORAGE_LIMIT_BYTES,
        }
    }
}

impl PublisherPolicy {
    pub fn apply(&mut self, overrides: &PolicyOverrides) {
        if let Some(v) = overrides.max_delta_pages {
            if v > 0 {
                self.max_pages = v;
            }
        }
        if let Some(v) = overrides.max_delta_bytes {
            if v > 0 {
                self.max_bytes = v;
            }
        }
        if let Some(v) = overrides.delta_flush_interval_ms {
            self.flush_interval_ms = v;
        }
        if let Some(v) = overrides.local_storage_limit_bytes {
            self.local_storage_limit_bytes = v;
        }
    }
}

#[derive(Debug, Default, Deserialize)]
struct PolicyFile {
    #[serde(default)]
    policy: Option<PolicyOverrides>,
}

pub fn read_durable_policy(durable_dir: &Path) -> Result<PolicyOverrides, String> {
    let path = durable_dir.join("policy.json");
    let text = match fs::read_to_string(&path) {
        Ok(t) => t,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(PolicyOverrides::default()),
        Err(e) => return Err(format!("read {}: {}", path.display(), e)),
    };
    let file: PolicyFile =
        serde_json::from_str(&text).map_err(|e| format!("parse {}: {}", path.display(), e))?;
    Ok(file.policy.unwrap_or_default())
}

#[derive(Serialize)]
struct PolicyValues {
    version: u32,
    delta_flush_interval_ms: u64,
    max_delta_bytes: u64,
    max_delta_pages: u64,
    local_storage_limit_bytes: u64,
}

#[derive(Serialize)]
struct PolicySnapshotOut {
    schema: u32,
    updated_at: String,
    reason: String,
    policy: PolicyValues,
}

pub fn write_policy_snapshot(
    durable_dir: &Path,
    policy: &PublisherPolicy,
    reason: &str,
    updated_at: &str,
) -> Result<(), String> {
    let out = PolicySnapshotOut {
        schema: 1,
        updated_at: updated_at.to_string(),
        reason: reason.to_string(),
        policy: PolicyValues {
            version: 1,
            delta_flush_interval_ms: policy.flush_interval_ms,
            max_delta_bytes: policy.max_bytes,
            max_delta_pages: policy.max_pages,
            local_storage_limit_bytes: policy.local_storage_limit_bytes,
        },
    };
    let mut text = serde_json::to_string_pretty(&out).map_err(|e| e.to_string())?;
    text.push('\n');
    atomic_write_file(&durable_dir.join("policy.json"), text.as_bytes(), true)
        .map_err(|e| format!("write policy.json: {}", e))
}
