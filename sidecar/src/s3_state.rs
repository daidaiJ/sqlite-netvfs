//! Schema-2 `state.json`, object keys, and hashing for the S3 backend.

use std::fs::File;
use std::io::Read;
use std::path::Path;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::format::{valid_page_size, PolicyOverrides};

pub const S3_STATE_SCHEMA: u32 = 2;
pub const S3_STATE_MAX_BYTES: usize = 64 * 1024;
pub const S3_BACKEND: &str = "s3";
pub const LEASE_KEY: &str = "lease.json";
pub const ROOT_POLICY_KEY: &str = "policy.json";
pub const MAX_RETIRED_REFS: usize = 128;
pub const MAX_DB_KEY_BYTES: usize = 255;

pub const DEFAULT_S3_FLUSH_INTERVAL_MS: u64 = 1000;
pub const DEFAULT_MAX_CHAIN_PATCHES: usize = 64;
pub const DEFAULT_MAX_CHAIN_BYTES: u64 = 64 * 1024 * 1024;
pub const DEFAULT_SNAPSHOT_MAX_AGE_MS: u64 = 24 * 60 * 60 * 1000;
pub const DEFAULT_GC_GRACE_MS: u64 = 60 * 60 * 1000;
pub const DEFAULT_ORPHAN_GRACE_MS: u64 = 24 * 60 * 60 * 1000;
pub const DEFAULT_S3_TTL_MS: u64 = 30_000;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct S3BaseRef {
    pub seq: u64,
    pub key: String,
    pub sha256: String,
    pub size: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct S3PatchRef {
    pub seq: u64,
    pub key: String,
    pub sha256: String,
    pub size: u64,
    pub pages: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct S3RetiredRef {
    pub key: String,
    pub sha256: String,
    pub size: u64,
    pub eligible_after_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct S3State {
    pub schema: u32,
    pub backend: String,
    pub revision: u64,
    pub seq: u64,
    pub db_size: u64,
    pub page_size: u32,
    pub updated_at: String,
    #[serde(default)]
    pub lease_generation: u64,
    pub base: S3BaseRef,
    #[serde(default)]
    pub patches: Vec<S3PatchRef>,
    #[serde(default)]
    pub retired: Vec<S3RetiredRef>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Policy {
    pub max_pages: u64,
    pub max_bytes: u64,
    pub flush_interval_ms: u64,
    pub max_chain_patches: usize,
    pub max_chain_bytes: u64,
    pub snapshot_max_age_ms: u64,
    pub gc_grace_ms: u64,
    pub orphan_grace_ms: u64,
    pub ttl_ms: u64,
    pub gc_interval_ms: u64,
    pub local_storage_limit_bytes: u64,
}

impl Default for S3Policy {
    fn default() -> Self {
        Self {
            max_pages: 256,
            max_bytes: 1024 * 1024,
            flush_interval_ms: DEFAULT_S3_FLUSH_INTERVAL_MS,
            max_chain_patches: DEFAULT_MAX_CHAIN_PATCHES,
            max_chain_bytes: DEFAULT_MAX_CHAIN_BYTES,
            snapshot_max_age_ms: DEFAULT_SNAPSHOT_MAX_AGE_MS,
            gc_grace_ms: DEFAULT_GC_GRACE_MS,
            orphan_grace_ms: DEFAULT_ORPHAN_GRACE_MS,
            ttl_ms: DEFAULT_S3_TTL_MS,
            gc_interval_ms: 60_000,
            local_storage_limit_bytes: crate::format::DEFAULT_LOCAL_STORAGE_LIMIT_BYTES,
        }
    }
}

impl S3Policy {
    pub fn apply_overrides(&mut self, overrides: &PolicyOverrides) {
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

pub fn sha256_hex(data: &[u8]) -> String {
    let digest = Sha256::digest(data);
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{:02x}", byte));
    }
    out
}

pub fn sha256_file(path: &Path) -> Result<(String, u64), String> {
    let mut file =
        File::open(path).map_err(|e| format!("open {}: {}", path.display(), e))?;
    let mut hasher = Sha256::new();
    let mut buf = vec![0u8; 1024 * 1024];
    let mut total = 0u64;
    loop {
        let n = file
            .read(&mut buf)
            .map_err(|e| format!("read {}: {}", path.display(), e))?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    let digest = hasher.finalize();
    let mut out = String::with_capacity(64);
    for byte in digest {
        out.push_str(&format!("{:02x}", byte));
    }
    Ok((out, total))
}

pub fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

pub fn state_json(state: &S3State) -> String {
    let mut text = serde_json::to_string_pretty(state).expect("serialize s3 state");
    text.push('\n');
    text
}

/// Bound `retired` so `state.json` stays comfortably under the 64 KiB cap.
/// Dropped entries become ordinary unreferenced objects cleaned up by the
/// orphan pass after `orphan_grace_ms`.
pub fn bound_state(state: &mut S3State) -> Result<(), String> {
    while state.retired.len() > MAX_RETIRED_REFS {
        state.retired.remove(0);
    }
    loop {
        let text = state_json(state);
        if text.len() <= S3_STATE_MAX_BYTES {
            return Ok(());
        }
        if state.retired.is_empty() {
            return Err(format!(
                "state.json is {} bytes, exceeding the {} byte limit",
                text.len(),
                S3_STATE_MAX_BYTES
            ));
        }
        let drop_n = (state.retired.len() / 4).max(1).min(state.retired.len());
        state.retired.drain(0..drop_n);
    }
}

pub fn parse_state(bytes: &[u8], db_prefix: &str, policy: &S3Policy) -> Result<S3State, String> {
    if bytes.len() > S3_STATE_MAX_BYTES {
        return Err(format!(
            "state.json is {} bytes, exceeding the {} byte limit",
            bytes.len(),
            S3_STATE_MAX_BYTES
        ));
    }
    let state: S3State =
        serde_json::from_slice(bytes).map_err(|e| format!("parse state.json: {}", e))?;
    validate_state(&state, db_prefix, policy)?;
    Ok(state)
}

pub fn validate_state(state: &S3State, db_prefix: &str, policy: &S3Policy) -> Result<(), String> {
    if state.schema != S3_STATE_SCHEMA {
        return Err(format!(
            "unsupported state schema {} (expected {})",
            state.schema, S3_STATE_SCHEMA
        ));
    }
    if state.backend != S3_BACKEND {
        return Err(format!(
            "state backend '{}' does not match s3",
            state.backend
        ));
    }
    if !valid_page_size(state.page_size as u64) {
        return Err(format!("invalid page_size {}", state.page_size));
    }
    if state.db_size == 0 || state.db_size % state.page_size as u64 != 0 {
        return Err(format!(
            "db_size {} is not a positive multiple of page_size {}",
            state.db_size, state.page_size
        ));
    }
    validate_object_key(&state.base.key, db_prefix, "snapshots")?;
    if !is_sha256_hex(&state.base.sha256) {
        return Err("base.sha256 is not 64 lowercase hex characters".into());
    }
    if state.base.size == 0 || state.base.size % state.page_size as u64 != 0 {
        return Err(format!("invalid base.size {}", state.base.size));
    }
    if state.base.seq > state.seq {
        return Err(format!(
            "base.seq {} is ahead of seq {}",
            state.base.seq, state.seq
        ));
    }
    if state.patches.len() > policy.max_chain_patches {
        return Err(format!(
            "patch chain has {} entries (limit {})",
            state.patches.len(),
            policy.max_chain_patches
        ));
    }
    let mut expected_seq = state.base.seq + 1;
    for patch in &state.patches {
        if patch.seq != expected_seq {
            return Err(format!(
                "patch seq {} is not the expected contiguous seq {}",
                patch.seq, expected_seq
            ));
        }
        validate_object_key(&patch.key, db_prefix, "patches")?;
        if !is_sha256_hex(&patch.sha256) {
            return Err(format!("patch seq {} has invalid sha256", patch.seq));
        }
        if patch.pages == 0 {
            return Err(format!("patch seq {} has zero pages", patch.seq));
        }
        if patch.size == 0 {
            return Err(format!("patch seq {} has zero size", patch.seq));
        }
        expected_seq += 1;
    }
    if state.seq.saturating_add(1) != expected_seq {
        return Err(format!(
            "patch chain ends at {} but state.seq is {}",
            expected_seq.saturating_sub(1),
            state.seq
        ));
    }
    if state.retired.len() > MAX_RETIRED_REFS {
        return Err(format!(
            "retired list has {} entries (limit {})",
            state.retired.len(),
            MAX_RETIRED_REFS
        ));
    }
    for retired in &state.retired {
        if !is_sha256_hex(&retired.sha256) {
            return Err("retired entry has invalid sha256".into());
        }
        if retired.key.starts_with(&subdir_prefix(db_prefix, "snapshots")) {
            validate_object_key(&retired.key, db_prefix, "snapshots")?;
        } else {
            validate_object_key(&retired.key, db_prefix, "patches")?;
        }
        if retired.size == 0 {
            return Err("retired entry has zero size".into());
        }
    }
    let serialized = state_json(state);
    if serialized.len() > S3_STATE_MAX_BYTES {
        return Err(format!(
            "state.json serializes to {} bytes (limit {})",
            serialized.len(),
            S3_STATE_MAX_BYTES
        ));
    }
    Ok(())
}

pub fn join_prefix(db_prefix: &str, tail: &str) -> String {
    let prefix = db_prefix.trim_matches('/');
    if prefix.is_empty() {
        tail.to_string()
    } else {
        format!("{}/{}", prefix, tail)
    }
}

fn subdir_prefix(db_prefix: &str, subdir: &str) -> String {
    join_prefix(db_prefix, &format!("{}/", subdir))
}

pub fn state_object_key(db_prefix: &str) -> String {
    join_prefix(db_prefix, "state.json")
}

pub fn policy_object_key(db_prefix: &str) -> String {
    join_prefix(db_prefix, "policy.json")
}

pub fn patch_object_key(db_prefix: &str, seq: u64, sha256: &str) -> String {
    join_prefix(
        db_prefix,
        &format!("patches/p-{:016}-{}.dsp", seq, sha256),
    )
}

pub fn snapshot_object_key(db_prefix: &str, seq: u64, sha256: &str) -> String {
    join_prefix(db_prefix, &format!("snapshots/s-{:016}-{}.db", seq, sha256))
}

pub fn validate_object_key(key: &str, db_prefix: &str, subdir: &str) -> Result<(), String> {
    if key.is_empty()
        || key.starts_with('/')
        || key.contains('\\')
        || key.contains("//")
        || key.contains('\0')
    {
        return Err(format!("invalid object key '{}'", key));
    }
    for seg in key.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(format!("invalid object key segment in '{}'", key));
        }
    }
    let prefix = db_prefix.trim_matches('/');
    let relative = if prefix.is_empty() {
        key
    } else {
        let expected = format!("{}/", prefix);
        key.strip_prefix(&expected)
            .ok_or_else(|| format!("key '{}' escapes database prefix '{}'", key, prefix))?
    };
    let sub_prefix = format!("{}/", subdir);
    let name = relative
        .strip_prefix(&sub_prefix)
        .ok_or_else(|| format!("key '{}' is not under {}/", key, subdir))?;
    if name.is_empty() || name.contains('/') {
        return Err(format!("key '{}' is not a direct {}/ object", key, subdir));
    }
    Ok(())
}

/// UTF-8 percent encoding used for multi-agent `db-key` path segments:
/// `[A-Za-z0-9_-]` is kept, everything else (including `.`) becomes `%XX`.
pub fn percent_encode_db_key(id: &str) -> Result<String, String> {
    if id.is_empty() {
        return Err("database id is empty".into());
    }
    if id.len() > MAX_DB_KEY_BYTES {
        return Err(format!(
            "database id is {} bytes (limit {})",
            id.len(),
            MAX_DB_KEY_BYTES
        ));
    }
    if id.chars().any(|c| c.is_control()) {
        return Err("database id contains control characters".into());
    }
    let mut out = String::with_capacity(id.len());
    for byte in id.as_bytes() {
        let b = *byte;
        if b.is_ascii_alphanumeric() || b == b'_' || b == b'-' {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{:02X}", b));
        }
    }
    Ok(out)
}

pub fn percent_decode_db_key(encoded: &str) -> Result<String, String> {
    let bytes = encoded.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(format!("truncated percent escape in '{}'", encoded));
            }
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3])
                .map_err(|_| format!("invalid percent escape in '{}'", encoded))?;
            let value =
                u8::from_str_radix(hex, 16).map_err(|_| format!("invalid percent escape in '{}'", encoded))?;
            out.push(value);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).map_err(|_| format!("db-key '{}' is not valid UTF-8", encoded))
}

/// SQLite lock page (`PENDING_BYTE / page_size + 1`) for any supported page size.
pub fn lock_page_number(page_size: u32) -> u32 {
    (0x4000_0000u64 / page_size as u64 + 1) as u32
}

pub fn is_lock_page(pgno: u32, page_size: u32) -> bool {
    pgno == lock_page_number(page_size)
}

pub fn now_iso(now_ms: u64) -> String {
    crate::time::iso8601_utc(now_ms)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn percent_encoding_round_trip() {
        let encoded = percent_encode_db_key("state/openclaw.sqlite").expect("encode");
        assert_eq!(encoded, "state%2Fopenclaw.sqlite");
        assert_eq!(
            percent_decode_db_key(&encoded).expect("decode"),
            "state/openclaw.sqlite"
        );
        assert!(percent_encode_db_key("..").expect("encode").starts_with('%'));
        assert!(percent_encode_db_key("").is_err());
    }

    #[test]
    fn lock_page_numbers_match_sqlite() {
        assert_eq!(lock_page_number(4096), 262145);
        assert_eq!(lock_page_number(8192), 131073);
        assert_eq!(lock_page_number(16384), 65537);
        assert_eq!(lock_page_number(32768), 32769);
        assert!(is_lock_page(262145, 4096));
        assert!(!is_lock_page(2, 4096));
    }

    #[test]
    fn rejects_discontinuous_patch_chain() {
        let policy = S3Policy::default();
        let state = S3State {
            schema: 2,
            backend: "s3".into(),
            revision: 1,
            seq: 2,
            db_size: 8192,
            page_size: 4096,
            updated_at: "2026-01-01T00:00:00.000Z".into(),
            lease_generation: 1,
            base: S3BaseRef {
                seq: 0,
                key: "snapshots/s-0000000000000000-abcd.db".into(),
                sha256: "a".repeat(64),
                size: 4096,
                created_at_ms: None,
            },
            patches: vec![S3PatchRef {
                seq: 2,
                key: "patches/p-0000000000000002-abcd.dsp".into(),
                sha256: "b".repeat(64),
                size: 100,
                pages: 1,
            }],
            retired: vec![],
        };
        assert!(validate_state(&state, "", &policy).is_err());
    }
}
