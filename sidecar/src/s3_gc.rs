//! Reference-protected garbage collection for the S3 backend.
//!
//! Only objects that are no longer referenced by the current state and are
//! past their grace period are deleted. The state CAS that drops `retired`
//! entries happens before deleting those objects, so a concurrent update can
//! never make an object disappear while the committed state still references
//! it. Unreferenced objects (failed CAS leftovers, dropped `retired` entries)
//! are removed only when the server's `Last-Modified` is older than
//! `orphan_grace_ms`.

use std::collections::HashSet;

use serde_json::{json, Value};

use crate::s3_io::prepare_state_write;
use crate::s3_state::{join_prefix, state_object_key, S3Policy, S3State};
use crate::store::{DurableStore, StoreError};
use crate::time::iso8601_utc;

#[derive(Debug, Clone, Default)]
pub struct GcOutcome {
    pub deleted_retired: u64,
    pub deleted_orphans: u64,
    pub state_updated: Option<(S3State, String)>,
    pub errors: Vec<String>,
}

impl GcOutcome {
    pub fn to_json(&self) -> Value {
        json!({
            "deleted_retired": self.deleted_retired,
            "deleted_orphans": self.deleted_orphans,
            "state_updated": self.state_updated.is_some(),
            "errors": self.errors,
        })
    }
}

pub fn gc_once(
    store: &dyn DurableStore,
    db_prefix: &str,
    state: &S3State,
    state_etag: &str,
    policy: &S3Policy,
    now: u64,
) -> GcOutcome {
    let mut outcome = GcOutcome::default();
    let active: HashSet<String> = std::iter::once(state.base.key.clone())
        .chain(state.patches.iter().map(|p| p.key.clone()))
        .collect();

    let mut eligible = Vec::new();
    let mut retained_retired = Vec::new();
    for retired in &state.retired {
        if retired.eligible_after_ms <= now && !active.contains(&retired.key) {
            eligible.push(retired.key.clone());
        } else {
            retained_retired.push(retired.clone());
        }
    }

    let mut effective = state.clone();
    if !eligible.is_empty() {
        let mut next = state.clone();
        next.revision = next.revision.saturating_add(1);
        next.updated_at = iso8601_utc(now);
        next.retired = retained_retired;
        match prepare_state_write(&mut next) {
            Ok(body) => {
                let key = state_object_key(db_prefix);
                match store.put_if_match(&key, body.as_bytes(), state_etag) {
                    Ok(meta) => {
                        let etag = meta.etag.unwrap_or_else(|| state_etag.to_string());
                        // The state no longer references these objects. Delete
                        // them now; failures leave protected orphans that the
                        // grace-period pass below can retry later.
                        for key in &eligible {
                            match store.delete(key) {
                                Ok(()) => outcome.deleted_retired += 1,
                                Err(StoreError::NotFound) => {
                                    outcome.deleted_retired += 1;
                                }
                                Err(e) => outcome
                                    .errors
                                    .push(format!("delete retired {}: {}", key, e)),
                            }
                        }
                        effective = next.clone();
                        outcome.state_updated = Some((next, etag));
                    }
                    Err(e) => {
                        outcome.errors.push(format!("update state after GC: {}", e));
                        // The committed state may have advanced (or the write
                        // outcome is ambiguous); do not run the orphan pass
                        // against a stale reference set.
                        return outcome;
                    }
                }
            }
            Err(e) => outcome.errors.push(e),
        }
    }

    let mut referenced: HashSet<String> = std::iter::once(effective.base.key.clone())
        .chain(effective.patches.iter().map(|p| p.key.clone()))
        .chain(effective.retired.iter().map(|r| r.key.clone()))
        .collect();
    referenced.extend(active.iter().cloned());

    for subdir in ["snapshots", "patches"] {
        let prefix = join_prefix(db_prefix, &format!("{}/", subdir));
        let entries = match store.list(&prefix) {
            Ok(entries) => entries,
            Err(e) => {
                outcome.errors.push(format!("list {}: {}", prefix, e));
                continue;
            }
        };
        for entry in entries {
            if referenced.contains(&entry.key) {
                continue;
            }
            let Some(last_modified) = entry.last_modified_ms else {
                continue;
            };
            if last_modified.saturating_add(policy.orphan_grace_ms) > now {
                continue;
            }
            match store.delete(&entry.key) {
                Ok(()) => outcome.deleted_orphans += 1,
                Err(StoreError::NotFound) => {}
                Err(e) => outcome
                    .errors
                    .push(format!("delete orphan {}: {}", entry.key, e)),
            }
        }
    }
    outcome
}
