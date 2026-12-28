//! Unified publisher facade over the PVC (`Publisher`) and optional S3
//! (`S3Publisher`) backends. The control plane, gate and main loop only talk
//! to this type; the FS path forwards directly to the existing implementation.

use std::path::Path;

use serde_json::{json, Value};

use crate::publisher::{
    Counters, DrainOutcome, PublishError, Publisher,
};
use crate::wal::WalCaptureState;

#[cfg(feature = "s3")]
use crate::s3_publisher::S3Publisher;

#[derive(Debug, Clone)]
pub struct PublisherState {
    pub seq: u64,
    pub db_size: u64,
    pub page_size: u32,
    pub updated_at: String,
    pub revision: Option<u64>,
    pub lease_generation: Option<u64>,
}

impl PublisherState {
    pub fn to_json(&self) -> Value {
        let mut out = json!({
            "seq": self.seq,
            "db_size": self.db_size,
            "page_size": self.page_size,
            "updated_at": self.updated_at,
        });
        if let Some(revision) = self.revision {
            out["revision"] = json!(revision);
        }
        if let Some(generation) = self.lease_generation {
            out["lease_generation"] = json!(generation);
        }
        out
    }
}

#[derive(Debug, Clone)]
pub struct GatePublisherState {
    pub wal_state: WalCaptureState,
    pub pending_wal_bytes: u64,
    pub staged_estimated_bytes: u64,
    pub inflight_bytes: u64,
    pub resync_pending: bool,
    pub page_size: u32,
    pub seq: u64,
    pub db_size: u64,
    pub fenced: bool,
    pub paused: bool,
    pub lease_uncertain: bool,
}

pub enum ManagedPublisher {
    Fs(Publisher),
    #[cfg(feature = "s3")]
    S3(S3Publisher),
}

impl ManagedPublisher {
    pub fn backend(&self) -> &'static str {
        match self {
            Self::Fs(_) => "fs",
            #[cfg(feature = "s3")]
            Self::S3(_) => "s3",
        }
    }

    pub fn location(&self) -> String {
        match self {
            Self::Fs(p) => p.durable_dir.display().to_string(),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.location().to_string(),
        }
    }

    pub fn wal_path(&self) -> &Path {
        match self {
            Self::Fs(p) => &p.wal_path,
            #[cfg(feature = "s3")]
            Self::S3(p) => p.wal_path(),
        }
    }

    pub fn state_snapshot(&self) -> PublisherState {
        match self {
            Self::Fs(p) => PublisherState {
                seq: p.state.seq,
                db_size: p.state.db_size,
                page_size: p.state.page_size,
                updated_at: p.state.updated_at.clone(),
                revision: None,
                lease_generation: None,
            },
            #[cfg(feature = "s3")]
            Self::S3(p) => p.state_snapshot(),
        }
    }

    pub fn state_value(&self) -> Value {
        self.state_snapshot().to_json()
    }

    pub fn counters_value(&self) -> Value {
        match self {
            Self::Fs(p) => serde_json::to_value(&p.counters).unwrap_or_else(|_| json!({})),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.counters_value(),
        }
    }

    pub fn counters(&self) -> Counters {
        match self {
            Self::Fs(p) => p.counters.clone(),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.counters(),
        }
    }

    pub fn gate_state(&self) -> GatePublisherState {
        match self {
            Self::Fs(p) => GatePublisherState {
                wal_state: p.wal_state.clone(),
                pending_wal_bytes: p.pending_wal_bytes(),
                staged_estimated_bytes: p.staged_estimated_bytes(),
                inflight_bytes: 0,
                resync_pending: p.resync_pending,
                page_size: p.page_size,
                seq: p.state.seq,
                db_size: p.state.db_size,
                fenced: p.fenced,
                paused: p.paused,
                lease_uncertain: false,
            },
            #[cfg(feature = "s3")]
            Self::S3(p) => p.gate_state(),
        }
    }

    pub fn paused(&self) -> bool {
        match self {
            Self::Fs(p) => p.paused,
            #[cfg(feature = "s3")]
            Self::S3(p) => p.paused(),
        }
    }

    pub fn fenced(&self) -> bool {
        match self {
            Self::Fs(p) => p.fenced,
            #[cfg(feature = "s3")]
            Self::S3(p) => p.fenced(),
        }
    }

    pub fn fenced_reason(&self) -> Option<String> {
        match self {
            Self::Fs(p) => p.fenced_reason.clone(),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.fenced_reason(),
        }
    }

    pub fn lease_uncertain(&self) -> bool {
        match self {
            Self::Fs(_) => false,
            #[cfg(feature = "s3")]
            Self::S3(p) => p.lease_uncertain(),
        }
    }

    pub fn resync_pending(&self) -> bool {
        match self {
            Self::Fs(p) => p.resync_pending,
            #[cfg(feature = "s3")]
            Self::S3(p) => p.resync_pending(),
        }
    }

    pub fn pending_wal_bytes(&self) -> u64 {
        match self {
            Self::Fs(p) => p.pending_wal_bytes(),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.pending_wal_bytes(),
        }
    }

    pub fn staged_estimated_bytes(&self) -> u64 {
        match self {
            Self::Fs(p) => p.staged_estimated_bytes(),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.staged_estimated_bytes(),
        }
    }

    pub fn pending_inflight_bytes(&self) -> u64 {
        match self {
            Self::Fs(_) => 0,
            #[cfg(feature = "s3")]
            Self::S3(p) => p.pending_inflight_bytes(),
        }
    }

    pub fn pending_bytes(&self) -> u64 {
        match self {
            Self::Fs(p) => p.pending_bytes(),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.pending_bytes(),
        }
    }

    pub fn wal_bytes(&self) -> u64 {
        match self {
            Self::Fs(p) => p.wal_bytes(),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.wal_bytes(),
        }
    }

    pub fn staged_pages(&self) -> usize {
        match self {
            Self::Fs(p) => p.staged.len(),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.staged_pages(),
        }
    }

    pub fn staged_commits(&self) -> u64 {
        match self {
            Self::Fs(p) => p.staged_commits,
            #[cfg(feature = "s3")]
            Self::S3(p) => p.staged_commits(),
        }
    }

    pub fn auto_tick(&mut self, now: u64) -> Result<(), PublishError> {
        match self {
            Self::Fs(p) => p.auto_tick(now),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.auto_tick(now),
        }
    }

    pub fn maybe_renew(&mut self, now: u64) -> Result<(), PublishError> {
        match self {
            Self::Fs(p) => p.maybe_renew(now),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.maybe_renew(now),
        }
    }

    pub fn drain_all_and_flush(&mut self, now: u64) -> Result<DrainOutcome, PublishError> {
        match self {
            Self::Fs(p) => p.drain_all_and_flush(now),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.drain_all_and_flush(now),
        }
    }

    pub fn pause(&mut self) {
        match self {
            Self::Fs(p) => p.pause(),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.pause(),
        }
    }

    pub fn resume(&mut self) {
        match self {
            Self::Fs(p) => p.resume(),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.resume(),
        }
    }

    pub fn release_lease(&self, now: u64) -> Result<(), String> {
        #[cfg(not(feature = "s3"))]
        let _ = now;
        match self {
            Self::Fs(p) => crate::lease::release_lease(&p.durable_dir, &p.lease),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.release_lease(now),
        }
    }

    pub fn status_json(&self, now: u64) -> Value {
        match self {
            Self::Fs(p) => p.status_json(now),
            #[cfg(feature = "s3")]
            Self::S3(p) => p.status_json(now),
        }
    }
}
