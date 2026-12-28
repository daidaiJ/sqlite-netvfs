//! Durable object-store abstraction shared by the optional S3 backend.
//!
//! Object stores cannot mutate pages in place or rename files, so the S3
//! backend publishes immutable objects and uses conditional writes as its
//! commit point. This module defines the small synchronous interface and an
//! in-memory implementation used by unit tests.

use std::collections::BTreeMap;
use std::fmt;
use std::path::Path;
use std::sync::Mutex;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectMeta {
    pub size: u64,
    pub etag: Option<String>,
    pub last_modified_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListEntry {
    pub key: String,
    pub size: u64,
    pub etag: Option<String>,
    pub last_modified_ms: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    PreconditionFailed { current_etag: Option<String> },
    NotFound,
    /// The request may have committed but no definitive response arrived
    /// (timeout, disconnect, 5xx). Never equivalent to a failed condition.
    Ambiguous { cause: String },
    Retryable { cause: String },
    Unsupported { capability: String },
    Permanent { cause: String },
}

impl StoreError {
    pub fn ambiguous(cause: impl Into<String>) -> Self {
        Self::Ambiguous {
            cause: cause.into(),
        }
    }

    pub fn retryable(cause: impl Into<String>) -> Self {
        Self::Retryable {
            cause: cause.into(),
        }
    }

    pub fn permanent(cause: impl Into<String>) -> Self {
        Self::Permanent {
            cause: cause.into(),
        }
    }

    pub fn unsupported(capability: impl Into<String>) -> Self {
        Self::Unsupported {
            capability: capability.into(),
        }
    }

    pub fn is_ambiguous(&self) -> bool {
        matches!(self, Self::Ambiguous { .. })
    }

    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Ambiguous { .. } | Self::Retryable { .. })
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PreconditionFailed { current_etag } => match current_etag {
                Some(etag) => write!(f, "precondition failed (current etag {})", etag),
                None => write!(f, "precondition failed"),
            },
            Self::NotFound => write!(f, "not found"),
            Self::Ambiguous { cause } => write!(f, "ambiguous outcome: {}", cause),
            Self::Retryable { cause } => write!(f, "retryable error: {}", cause),
            Self::Unsupported { capability } => write!(f, "unsupported capability: {}", capability),
            Self::Permanent { cause } => write!(f, "permanent error: {}", cause),
        }
    }
}

impl std::error::Error for StoreError {}

/// Synchronous object-store operations. Implementations are safe to share
/// across the upload and lease threads.
pub trait DurableStore: Send + Sync {
    fn get(&self, key: &str) -> Result<Vec<u8>, StoreError>;

    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Vec<u8>, StoreError>;

    fn stat(&self, key: &str) -> Result<ObjectMeta, StoreError>;

    /// Create an immutable object with `If-None-Match: *`.
    fn put_create(&self, key: &str, data: &[u8]) -> Result<ObjectMeta, StoreError>;

    /// Overwrite only when the current ETag matches (`If-Match`).
    fn put_if_match(&self, key: &str, data: &[u8], etag: &str) -> Result<ObjectMeta, StoreError>;

    /// Unconditional overwrite (used only for advisory `policy.json`).
    fn put(&self, key: &str, data: &[u8]) -> Result<ObjectMeta, StoreError>;

    /// Stream a local file to an immutable snapshot object.
    fn put_file_create(&self, key: &str, path: &Path) -> Result<ObjectMeta, StoreError>;

    /// List every object whose key starts with `prefix` (recursive).
    fn list(&self, prefix: &str) -> Result<Vec<ListEntry>, StoreError>;

    fn delete(&self, key: &str) -> Result<(), StoreError>;

    /// Read bytes and metadata. Implementations may override this to make the
    /// read conditional on the stat ETag.
    fn get_with_meta(&self, key: &str) -> Result<(Vec<u8>, ObjectMeta), StoreError> {
        let meta = self.stat(key)?;
        let data = self.get(key)?;
        Ok((data, meta))
    }
}

#[derive(Debug, Clone)]
struct MemoryObject {
    data: Vec<u8>,
    etag: String,
    last_modified_ms: u64,
}

/// In-memory store for unit tests. Not durable; never used at runtime.
#[derive(Default)]
pub struct MemoryStore {
    inner: Mutex<MemoryState>,
}

#[derive(Default)]
struct MemoryState {
    objects: BTreeMap<String, MemoryObject>,
    etag_counter: u64,
}

impl MemoryStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, key: &str, data: &[u8], now_ms: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.etag_counter += 1;
        let etag = format!("\"mem-{}\"", inner.etag_counter);
        inner.objects.insert(
            key.to_string(),
            MemoryObject {
                data: data.to_vec(),
                etag,
                last_modified_ms: now_ms,
            },
        );
    }

    pub fn set_last_modified(&self, key: &str, last_modified_ms: u64) {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(obj) = inner.objects.get_mut(key) {
            obj.last_modified_ms = last_modified_ms;
        }
    }

    pub fn keys(&self) -> Vec<String> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.objects.keys().cloned().collect()
    }

    pub fn contains(&self, key: &str) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.objects.contains_key(key)
    }

    fn next_etag(inner: &mut MemoryState) -> String {
        inner.etag_counter += 1;
        format!("\"mem-{}\"", inner.etag_counter)
    }
}

impl DurableStore for MemoryStore {
    fn get(&self, key: &str) -> Result<Vec<u8>, StoreError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .objects
            .get(key)
            .map(|o| o.data.clone())
            .ok_or(StoreError::NotFound)
    }

    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<Vec<u8>, StoreError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let obj = inner.objects.get(key).ok_or(StoreError::NotFound)?;
        if start > end || end > obj.data.len() as u64 {
            return Err(StoreError::permanent(format!(
                "range {}..{} out of bounds for {} bytes",
                start,
                end,
                obj.data.len()
            )));
        }
        Ok(obj.data[start as usize..end as usize].to_vec())
    }

    fn stat(&self, key: &str) -> Result<ObjectMeta, StoreError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner
            .objects
            .get(key)
            .map(|o| ObjectMeta {
                size: o.data.len() as u64,
                etag: Some(o.etag.clone()),
                last_modified_ms: Some(o.last_modified_ms),
            })
            .ok_or(StoreError::NotFound)
    }

    fn put_create(&self, key: &str, data: &[u8]) -> Result<ObjectMeta, StoreError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(existing) = inner.objects.get(key) {
            return Err(StoreError::PreconditionFailed {
                current_etag: Some(existing.etag.clone()),
            });
        }
        let etag = Self::next_etag(&mut inner);
        inner.objects.insert(
            key.to_string(),
            MemoryObject {
                data: data.to_vec(),
                etag: etag.clone(),
                last_modified_ms: 0,
            },
        );
        Ok(ObjectMeta {
            size: data.len() as u64,
            etag: Some(etag),
            last_modified_ms: Some(0),
        })
    }

    fn put_if_match(&self, key: &str, data: &[u8], etag: &str) -> Result<ObjectMeta, StoreError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let existing = inner.objects.get(key).ok_or(StoreError::NotFound)?;
        if existing.etag != etag {
            return Err(StoreError::PreconditionFailed {
                current_etag: Some(existing.etag.clone()),
            });
        }
        let next_etag = Self::next_etag(&mut inner);
        inner.objects.insert(
            key.to_string(),
            MemoryObject {
                data: data.to_vec(),
                etag: next_etag.clone(),
                last_modified_ms: 0,
            },
        );
        Ok(ObjectMeta {
            size: data.len() as u64,
            etag: Some(next_etag),
            last_modified_ms: Some(0),
        })
    }

    fn put(&self, key: &str, data: &[u8]) -> Result<ObjectMeta, StoreError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let etag = Self::next_etag(&mut inner);
        inner.objects.insert(
            key.to_string(),
            MemoryObject {
                data: data.to_vec(),
                etag: etag.clone(),
                last_modified_ms: 0,
            },
        );
        Ok(ObjectMeta {
            size: data.len() as u64,
            etag: Some(etag),
            last_modified_ms: Some(0),
        })
    }

    fn put_file_create(&self, key: &str, path: &Path) -> Result<ObjectMeta, StoreError> {
        let data = std::fs::read(path)
            .map_err(|e| StoreError::permanent(format!("read {}: {}", path.display(), e)))?;
        self.put_create(key, &data)
    }

    fn list(&self, prefix: &str) -> Result<Vec<ListEntry>, StoreError> {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        Ok(inner
            .objects
            .iter()
            .filter(|(key, _)| key.starts_with(prefix))
            .map(|(key, obj)| ListEntry {
                key: key.clone(),
                size: obj.data.len() as u64,
                etag: Some(obj.etag.clone()),
                last_modified_ms: Some(obj.last_modified_ms),
            })
            .collect())
    }

    fn delete(&self, key: &str) -> Result<(), StoreError> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        inner.objects.remove(key);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_store_conditional_writes() {
        let store = MemoryStore::new();
        let meta = store.put_create("k", b"one").expect("create");
        let etag = meta.etag.expect("etag");
        assert!(matches!(
            store.put_create("k", b"two"),
            Err(StoreError::PreconditionFailed { .. })
        ));
        assert!(matches!(
            store.put_if_match("k", b"two", "\"wrong\""),
            Err(StoreError::PreconditionFailed { .. })
        ));
        store.put_if_match("k", b"two", &etag).expect("cas");
        assert_eq!(store.get("k").expect("get"), b"two");
    }
}
