#![allow(dead_code)]

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use netvfs_sidecar::format::{atomic_write_file, state_json, PublisherPolicy, SnapshotApplyState};
use netvfs_sidecar::lease::{acquire_lease, AcquireOptions};
use netvfs_sidecar::publisher::{Counters, Publisher, PublisherOptions};
use netvfs_sidecar::wal::wal_checksum;

static COUNTER: AtomicU64 = AtomicU64::new(0);

pub fn real_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

pub struct TempDir {
    pub path: PathBuf,
}

impl TempDir {
    pub fn new(label: &str) -> Self {
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("nv-sidecar-{}-{}-{}", label, std::process::id(), n));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

pub fn page_bytes(seed: u8, size: usize) -> Vec<u8> {
    (0..size)
        .map(|i| {
            seed.wrapping_mul(31)
                .wrapping_add((i as u8).wrapping_mul(7))
        })
        .collect()
}

pub const TEST_SALT: [u8; 8] = [0x00, 0x11, 0x22, 0x33, 0x44, 0x55, 0x66, 0x77];

/// Build a valid SQLite WAL image (magic 0x377f0682, little-endian checksum
/// words, big-endian header/frame integers).
pub fn make_wal(page_size: u32, salt: [u8; 8], frames: &[(u32, u32, Vec<u8>)]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut hdr = vec![0u8; 32];
    hdr[0..4].copy_from_slice(&0x377f_0682u32.to_be_bytes());
    hdr[4..8].copy_from_slice(&3007000u32.to_be_bytes());
    hdr[8..12].copy_from_slice(&page_size.to_be_bytes());
    hdr[12..16].copy_from_slice(&1u32.to_be_bytes());
    hdr[16..24].copy_from_slice(&salt);
    let mut cks = wal_checksum(&hdr[0..24], None, false).expect("header checksum");
    hdr[24..28].copy_from_slice(&cks.0.to_be_bytes());
    hdr[28..32].copy_from_slice(&cks.1.to_be_bytes());
    out.extend_from_slice(&hdr);
    for (pgno, db_size, page) in frames {
        assert_eq!(
            page.len(),
            page_size as usize,
            "bad page length in test WAL"
        );
        let mut frame = vec![0u8; 24 + page_size as usize];
        frame[0..4].copy_from_slice(&pgno.to_be_bytes());
        frame[4..8].copy_from_slice(&db_size.to_be_bytes());
        frame[8..16].copy_from_slice(&salt);
        frame[24..].copy_from_slice(page);
        let c1 = wal_checksum(&frame[0..8], Some(cks), false).expect("frame header checksum");
        cks = wal_checksum(&frame[24..], Some(c1), false).expect("frame page checksum");
        frame[16..20].copy_from_slice(&cks.0.to_be_bytes());
        frame[20..24].copy_from_slice(&cks.1.to_be_bytes());
        out.extend_from_slice(&frame);
    }
    out
}

pub fn write_file(path: &Path, data: &[u8]) {
    atomic_write_file(path, data, false).expect("write test file");
}

/// Create durable layout: snapshot.db (from `pages`), state.json (seq 0),
/// patches/ and leases/ directories.
pub fn init_durable(durable: &Path, page_size: u32, pages: &[Vec<u8>]) -> SnapshotApplyState {
    fs::create_dir_all(durable.join("patches")).expect("mkdir patches");
    fs::create_dir_all(durable.join("leases")).expect("mkdir leases");
    let mut snapshot = Vec::new();
    for p in pages {
        assert_eq!(p.len(), page_size as usize);
        snapshot.extend_from_slice(p);
    }
    write_file(&durable.join("snapshot.db"), &snapshot);
    let state = SnapshotApplyState {
        seq: 0,
        db_size: snapshot.len() as u64,
        page_size,
        updated_at: "2026-12-24T00:00:00.000Z".to_string(),
    };
    write_file(&durable.join("state.json"), state_json(&state).as_bytes());
    state
}

pub fn make_publisher(
    durable: &Path,
    wal_path: &Path,
    policy: PublisherPolicy,
    ttl_ms: u64,
    now: u64,
) -> Publisher {
    let lease = acquire_lease(
        durable,
        &AcquireOptions {
            token: Some("test-token".to_string()),
            ttl_ms: Some(ttl_ms),
            takeover: false,
            wait_ms: Some(0),
            now_ms: Some(now),
        },
    )
    .expect("acquire test lease");
    let state = netvfs_sidecar::format::read_state(&durable.join("state.json")).expect("state");
    Publisher::new(PublisherOptions {
        durable_dir: durable.to_path_buf(),
        snapshot_path: durable.join("snapshot.db"),
        patches_dir: durable.join("patches"),
        state_path: durable.join("state.json"),
        wal_path: wal_path.to_path_buf(),
        policy,
        lease,
        ttl_ms,
        state,
        counters: Counters::default(),
        now_ms: now,
    })
}
