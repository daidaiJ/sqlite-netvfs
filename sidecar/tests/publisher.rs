mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use common::{init_durable, make_publisher, make_wal, page_bytes, write_file, TempDir, TEST_SALT};
use netvfs_sidecar::format::{
    decode_delta_segment, encode_delta_segment, lease_json, list_patch_files, patch_file_name,
    read_owner, read_state, state_json, PublisherPolicy, SnapshotApplyState,
};
use netvfs_sidecar::publisher::recover_pending_patches;
use netvfs_sidecar::time::iso8601_utc;
use netvfs_sidecar::wal::WalCaptureState;

const PS: u32 = 4096;

fn setup(label: &str, page_count: usize) -> (TempDir, PathBuf, PathBuf) {
    let dir = TempDir::new(label);
    let durable = dir.path.join("durable");
    let pages: Vec<Vec<u8>> = (1..=page_count)
        .map(|i| page_bytes(i as u8, PS as usize))
        .collect();
    init_durable(&durable, PS, &pages);
    let wal = dir.path.join("hot.db-wal");
    (dir, durable, wal)
}

#[test]
fn capture_flush_applies_pages_and_advances_state() {
    let (_dir, durable, wal) = setup("pub-basic", 4);
    let mut p = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        1_000_000,
    );

    // Missing WAL file is a clean no-op.
    assert!(!p.capture_once(1_000_000).unwrap());
    assert!(p.flush_patch(1_000_000).unwrap().is_none());

    let new2 = page_bytes(20, PS as usize);
    let new4 = page_bytes(40, PS as usize);
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(2, 4, new2.clone()), (4, 4, new4.clone())]),
    );
    assert!(p.capture_once(1_000_000).unwrap());
    assert_eq!(p.staged.len(), 2);
    assert!(!p.should_flush(1_000_000));

    let out = p.flush_patch(1_000_500).unwrap().expect("flushed patch");
    assert_eq!(out.seq, 1);
    assert_eq!(out.pages, 2);
    assert_eq!(out.pruned, 0);

    let state = read_state(&durable.join("state.json")).unwrap();
    assert_eq!(
        state,
        SnapshotApplyState {
            seq: 1,
            db_size: 4 * PS as u64,
            page_size: PS,
            updated_at: iso8601_utc(1_000_500),
        }
    );
    assert_eq!(
        fs::read_to_string(durable.join("state.json")).unwrap(),
        state_json(&state)
    );

    let patch_path = durable.join("patches").join(patch_file_name(1));
    let buf = fs::read(&patch_path).unwrap();
    let (meta, pages) = decode_delta_segment(&buf, Some(PS)).unwrap();
    assert_eq!(meta.page_size, PS);
    assert_eq!(meta.page_count, 2);
    assert_eq!(meta.db_size, 4 * PS as u64);
    assert_eq!(pages[&2], new2);
    assert_eq!(pages[&4], new4);

    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(snapshot.len(), 4 * PS as usize);
    assert_eq!(
        &snapshot[0..PS as usize],
        page_bytes(1, PS as usize).as_slice()
    );
    assert_eq!(&snapshot[PS as usize..2 * PS as usize], new2.as_slice());
    assert_eq!(
        &snapshot[2 * PS as usize..3 * PS as usize],
        page_bytes(3, PS as usize).as_slice()
    );
    assert_eq!(&snapshot[3 * PS as usize..4 * PS as usize], new4.as_slice());

    let c = &p.counters;
    assert_eq!(c.patches_written, 1);
    assert_eq!(c.patch_journal_bytes, buf.len() as u64);
    assert_eq!(c.pages_applied, 2);
    assert_eq!(c.snapshot_apply_bytes, 2 * PS as u64);
    assert_eq!(c.metadata_bytes, state_json(&state).len() as u64);
    assert_eq!(c.captured_commits, 2);
    assert_eq!(c.wal_frames, 2);
    assert_eq!(c.chain_resets, 1);

    // Nothing new -> no extra patch, seq holds.
    assert!(!p.capture_once(1_000_600).unwrap());
    assert!(p.flush_patch(1_000_600).unwrap().is_none());
    assert_eq!(read_state(&durable.join("state.json")).unwrap().seq, 1);
    assert_eq!(list_patch_files(&durable.join("patches")).len(), 1);
}

#[test]
fn snapshot_grows_and_truncates_with_db_size() {
    let (_dir, durable, wal) = setup("pub-grow", 4);
    let mut p = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        1_000_000,
    );

    let p6 = page_bytes(60, PS as usize);
    write_file(&wal, &make_wal(PS, TEST_SALT, &[(6, 6, p6.clone())]));
    assert!(p.capture_once(1_000_000).unwrap());
    p.flush_patch(1_000_000).unwrap().unwrap();
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(snapshot.len(), 6 * PS as usize);
    assert_eq!(&snapshot[5 * PS as usize..], p6.as_slice());

    // New WAL generation (different salt) shrinks the DB to 2 pages.
    let p1 = page_bytes(70, PS as usize);
    write_file(&wal, &make_wal(PS, [9u8; 8], &[(1, 2, p1.clone())]));
    assert!(p.capture_once(1_000_100).unwrap());
    assert_eq!(p.counters.chain_resets, 2);
    let out = p.flush_patch(1_000_100).unwrap().unwrap();
    assert_eq!(out.seq, 2);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(snapshot.len(), 2 * PS as usize);
    assert_eq!(&snapshot[0..PS as usize], p1.as_slice());
    assert_eq!(p.state.db_size, 2 * PS as u64);
}

#[test]
fn auto_tick_flushes_when_max_pages_reached() {
    let (_dir, durable, wal) = setup("pub-autotick", 4);
    let policy = PublisherPolicy {
        max_pages: 2,
        ..PublisherPolicy::default()
    };
    let mut p = make_publisher(&durable, &wal, policy, 10_000, 1_000_000);
    let a = page_bytes(11, PS as usize);
    let b = page_bytes(12, PS as usize);
    // Two separate commits, each one page.
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(1, 4, a.clone()), (2, 4, b.clone())]),
    );
    p.auto_tick(1_000_000).unwrap();
    assert_eq!(p.state.seq, 1);
    assert!(p.staged.is_empty());
    assert_eq!(p.counters.captured_commits, 2);
    assert_eq!(p.counters.patches_written, 1);
    let buf = fs::read(durable.join("patches").join(patch_file_name(1))).unwrap();
    let (meta, pages) = decode_delta_segment(&buf, Some(PS)).unwrap();
    assert_eq!(meta.page_count, 2);
    assert_eq!(pages[&1], a);
    assert_eq!(pages[&2], b);
}

#[test]
fn chunked_capture_across_flushes_preserves_order_and_prunes() {
    let (_dir, durable, wal) = setup("pub-chunk", 4);
    let policy = PublisherPolicy {
        max_pages: 1,
        ..PublisherPolicy::default()
    };
    let mut p = make_publisher(&durable, &wal, policy, 10_000, 1_000_000);
    let a = page_bytes(11, PS as usize);
    let b = page_bytes(12, PS as usize);
    let c = page_bytes(13, PS as usize);
    write_file(
        &wal,
        &make_wal(
            PS,
            TEST_SALT,
            &[(1, 4, a.clone()), (2, 5, b.clone()), (3, 6, c.clone())],
        ),
    );
    for (i, expected_seq) in [1u64, 2, 3].into_iter().enumerate() {
        let now = 1_000_000 + i as u64 * 100;
        assert!(p.capture_once(now).unwrap());
        assert_eq!(p.staged.len(), 1);
        let out = p.flush_patch(now).unwrap().expect("flush");
        assert_eq!(out.seq, expected_seq);
    }
    assert_eq!(p.state.seq, 3);
    assert_eq!(p.state.db_size, 6 * PS as u64);
    assert_eq!(p.counters.pruned_patches, 2);
    let patches = list_patch_files(&durable.join("patches"));
    assert_eq!(patches.len(), 1);
    assert_eq!(patches[0].seq, 3);
    let buf = fs::read(&patches[0].path).unwrap();
    let (meta, pages) = decode_delta_segment(&buf, Some(PS)).unwrap();
    assert_eq!(meta.db_size, 6 * PS as u64);
    assert_eq!(pages.len(), 1);
    assert_eq!(pages[&3], c);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(snapshot.len(), 6 * PS as usize);
    assert_eq!(&snapshot[0..PS as usize], a.as_slice());
    assert_eq!(&snapshot[PS as usize..2 * PS as usize], b.as_slice());
    assert_eq!(&snapshot[2 * PS as usize..3 * PS as usize], c.as_slice());
    assert!(!p.capture_once(2_000_000).unwrap());
}

#[test]
fn flush_interval_triggers_flush_on_auto_tick() {
    let (_dir, durable, wal) = setup("pub-interval", 4);
    let policy = PublisherPolicy {
        flush_interval_ms: 100,
        ..PublisherPolicy::default()
    };
    let mut p = make_publisher(&durable, &wal, policy, 10_000, 1_000_000);
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(1, 4, page_bytes(11, PS as usize))]),
    );
    assert!(p.capture_once(1_000_000).unwrap());
    assert!(!p.should_flush(1_000_099));
    assert!(p.should_flush(1_000_100));
    // auto_tick sees no new frames but flushes staged pages once the interval elapsed.
    assert!(!p.capture_once(1_000_100).unwrap());
    p.auto_tick(1_000_100).unwrap();
    assert_eq!(p.state.seq, 1);
    assert!(p.staged.is_empty());
}

#[test]
fn max_bytes_triggers_flush() {
    let (_dir, durable, wal) = setup("pub-bytes", 4);
    let estimated = 32 + 2 * (4 + PS as u64) + 4;
    let policy = PublisherPolicy {
        max_bytes: estimated,
        ..PublisherPolicy::default()
    };
    let mut p = make_publisher(&durable, &wal, policy, 10_000, 1_000_000);
    write_file(
        &wal,
        &make_wal(
            PS,
            TEST_SALT,
            &[
                (2, 4, page_bytes(20, PS as usize)),
                (4, 4, page_bytes(40, PS as usize)),
            ],
        ),
    );
    assert!(p.capture_once(1_000_000).unwrap());
    assert_eq!(p.staged_estimated_bytes(), estimated);
    assert!(p.should_flush(1_000_000));
    p.flush_patch(1_000_000).unwrap().unwrap();
    assert_eq!(p.state.seq, 1);
    assert_eq!(p.counters.pages_applied, 2);
}

#[test]
fn pause_and_resume_reset_wal_state_and_staged_pages() {
    let (_dir, durable, wal) = setup("pub-pause", 4);
    let policy = PublisherPolicy {
        max_pages: 1,
        ..PublisherPolicy::default()
    };
    let mut p = make_publisher(&durable, &wal, policy, 10_000, 1_000_000);
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(2, 4, page_bytes(20, PS as usize))]),
    );
    assert!(p.capture_once(1_000_000).unwrap());
    assert_eq!(p.staged.len(), 1);
    p.pause();
    p.auto_tick(1_000_000).unwrap();
    assert_eq!(p.state.seq, 0);
    assert_eq!(p.staged.len(), 1);
    assert_eq!(p.counters.chain_resets, 1);
    p.resume();
    assert!(!p.paused);
    assert!(p.staged.is_empty());
    assert!(!p.wal_state.valid);
    p.auto_tick(1_000_000).unwrap();
    assert_eq!(p.state.seq, 1);
    assert_eq!(p.counters.chain_resets, 2);
    assert_eq!(p.counters.captured_commits, 2);
}

#[test]
fn fenced_on_owner_change() {
    let (_dir, durable, wal) = setup("pub-fence-change", 4);
    let mut p = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        1_000_000,
    );
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(2, 4, page_bytes(20, PS as usize))]),
    );
    assert!(p.capture_once(1_000_000).unwrap());
    let mut owner = read_owner(&durable).unwrap().unwrap();
    owner.token = "intruder".into();
    owner.epoch += 1;
    owner.expires_at_ms = 2_000_000;
    write_file(&durable.join("owner.json"), lease_json(&owner).as_bytes());

    let err = p.flush_patch(1_000_500).unwrap_err();
    assert_eq!(err.code, "ERR_FENCED");
    assert_eq!(err.reason.as_deref(), Some("owner_changed"));
    assert!(p.fenced);
    assert_eq!(p.fenced_reason.as_deref(), Some("owner_changed"));
    assert!(!durable.join("patches").join(patch_file_name(1)).exists());
    assert_eq!(p.staged.len(), 1);
    assert_eq!(p.state.seq, 0);

    let err = p.drain_all_and_flush(1_000_600).unwrap_err();
    assert_eq!(err.code, "ERR_FENCED");
    assert_eq!(err.reason.as_deref(), Some("owner_changed"));
    let status = p.status_json(1_000_600);
    assert_eq!(status["fenced"], true);
    assert_eq!(status["fenced_reason"], "owner_changed");
    assert_eq!(status["staged_pages"], 1);
    assert_eq!(status["state"]["seq"], 0);
}

#[test]
fn fenced_when_owner_missing_or_expired() {
    let (_dir, durable, wal) = setup("pub-fence-missing", 4);
    let mut p = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        1_000_000,
    );
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(2, 4, page_bytes(20, PS as usize))]),
    );
    assert!(p.capture_once(1_000_000).unwrap());
    fs::remove_file(durable.join("owner.json")).unwrap();
    let err = p.flush_patch(1_000_500).unwrap_err();
    assert_eq!(err.code, "ERR_FENCED");
    assert_eq!(err.reason.as_deref(), Some("owner_missing"));

    let (_dir2, durable2, wal2) = setup("pub-fence-expired", 4);
    let mut p2 = make_publisher(
        &durable2,
        &wal2,
        PublisherPolicy::default(),
        10_000,
        1_000_000,
    );
    write_file(
        &wal2,
        &make_wal(PS, TEST_SALT, &[(2, 4, page_bytes(20, PS as usize))]),
    );
    assert!(p2.capture_once(1_000_000).unwrap());
    let err = p2.flush_patch(1_010_000).unwrap_err();
    assert_eq!(err.code, "ERR_FENCED");
    assert_eq!(err.reason.as_deref(), Some("lease_expired"));
    assert!(p2.fenced);
}

#[test]
fn renew_extends_lease_and_fences_after_expiry() {
    let (_dir, durable, wal) = setup("pub-renew", 4);
    let mut p = make_publisher(&durable, &wal, PublisherPolicy::default(), 9_000, 1_000_000);
    p.maybe_renew(1_002_999).unwrap();
    assert_eq!(
        read_owner(&durable).unwrap().unwrap().expires_at_ms,
        1_009_000
    );
    p.maybe_renew(1_003_000).unwrap();
    let owner = read_owner(&durable).unwrap().unwrap();
    assert_eq!(owner.expires_at_ms, 1_012_000);
    assert_eq!(owner.ttl_ms, 9_000);
    assert_eq!(owner.token, "test-token");
    assert_eq!(p.lease.expires_at_ms, 1_012_000);
    assert!(!p.fenced);

    let err = p.maybe_renew(1_012_000).unwrap_err();
    assert_eq!(err.code, "ERR_FENCED");
    assert_eq!(err.reason.as_deref(), Some("lease_expired"));
    assert!(p.fenced);
    assert_eq!(p.fenced_reason.as_deref(), Some("lease_expired"));
}

#[test]
fn drain_all_flushes_multiple_batches() {
    let (_dir, durable, wal) = setup("pub-drain", 4);
    let policy = PublisherPolicy {
        max_pages: 2,
        ..PublisherPolicy::default()
    };
    let mut p = make_publisher(&durable, &wal, policy, 10_000, 1_000_000);
    let pages: Vec<Vec<u8>> = (1..=5)
        .map(|i| page_bytes(100 + i as u8, PS as usize))
        .collect();
    let frames: Vec<(u32, u32, Vec<u8>)> = pages
        .iter()
        .enumerate()
        .map(|(i, page)| ((i + 1) as u32, 5u32, page.clone()))
        .collect();
    write_file(&wal, &make_wal(PS, TEST_SALT, &frames));
    let out = p.drain_all_and_flush(1_000_000).unwrap();
    assert_eq!(out.flushed, 3);
    assert_eq!(out.last.as_ref().unwrap().seq, 3);
    assert_eq!(out.last.as_ref().unwrap().pages, 1);
    assert_eq!(p.state.seq, 3);
    assert_eq!(p.state.db_size, 5 * PS as u64);
    assert_eq!(p.staged.len(), 0);
    assert_eq!(p.counters.pruned_patches, 2);
    let patches = list_patch_files(&durable.join("patches"));
    assert_eq!(patches.len(), 1);
    assert_eq!(patches[0].seq, 3);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(snapshot.len(), 5 * PS as usize);
    for (i, page) in pages.iter().enumerate() {
        assert_eq!(
            &snapshot[i * PS as usize..(i + 1) * PS as usize],
            page.as_slice(),
            "page {}",
            i + 1
        );
    }
    // Nothing further to drain.
    let again = p.drain_all_and_flush(1_000_100).unwrap();
    assert_eq!(again.flushed, 0);
    assert!(again.last.is_none());
}

#[test]
fn recover_pending_patches_replays_and_prunes() {
    let dir = TempDir::new("pub-recover");
    let durable = dir.path.join("durable");
    let initial: Vec<Vec<u8>> = (1..=4).map(|i| page_bytes(i as u8, PS as usize)).collect();
    init_durable(&durable, PS, &initial);
    let patches = durable.join("patches");

    let new2 = page_bytes(20, PS as usize);
    let newer2 = page_bytes(21, PS as usize);
    let new4 = page_bytes(40, PS as usize);
    let mut pages0 = BTreeMap::new();
    pages0.insert(1u32, page_bytes(99, PS as usize));
    write_file(
        &patches.join(patch_file_name(0)),
        &encode_delta_segment(PS, 4 * PS as u64, &pages0).unwrap(),
    );
    let mut pages1 = BTreeMap::new();
    pages1.insert(2u32, new2.clone());
    write_file(
        &patches.join(patch_file_name(1)),
        &encode_delta_segment(PS, 4 * PS as u64, &pages1).unwrap(),
    );
    let mut pages2 = BTreeMap::new();
    pages2.insert(2u32, newer2.clone());
    pages2.insert(4u32, new4.clone());
    write_file(
        &patches.join(patch_file_name(2)),
        &encode_delta_segment(PS, 5 * PS as u64, &pages2).unwrap(),
    );

    let out = recover_pending_patches(&durable, 1_000_000).unwrap();
    assert_eq!(out.state.seq, 2);
    assert_eq!(out.state.db_size, 5 * PS as u64);
    assert_eq!(out.state.page_size, PS);
    assert_eq!(out.state.updated_at, iso8601_utc(1_000_000));
    assert_eq!(out.recovered_patches, 2);
    assert_eq!(out.recovered_pages, 3);
    assert_eq!(out.recovered_bytes, 3 * PS as u64);
    assert_eq!(out.pruned_patches, 2);
    assert_eq!(
        list_patch_files(&patches)
            .iter()
            .map(|p| p.seq)
            .collect::<Vec<_>>(),
        vec![2]
    );
    assert_eq!(read_state(&durable.join("state.json")).unwrap(), out.state);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(snapshot.len(), 5 * PS as usize);
    assert_eq!(
        &snapshot[0..PS as usize],
        page_bytes(1, PS as usize).as_slice()
    );
    assert_eq!(&snapshot[PS as usize..2 * PS as usize], newer2.as_slice());
    assert_eq!(
        &snapshot[2 * PS as usize..3 * PS as usize],
        page_bytes(3, PS as usize).as_slice()
    );
    assert_eq!(&snapshot[3 * PS as usize..4 * PS as usize], new4.as_slice());
    assert_eq!(
        &snapshot[4 * PS as usize..5 * PS as usize],
        vec![0u8; PS as usize].as_slice()
    );

    let again = recover_pending_patches(&durable, 1_000_100).unwrap();
    assert_eq!(again.recovered_patches, 0);
    assert_eq!(again.pruned_patches, 0);
    assert_eq!(again.state, out.state);
}

#[test]
fn recover_rejects_corrupt_patch() {
    let dir = TempDir::new("pub-recover-bad");
    let durable = dir.path.join("durable");
    let initial: Vec<Vec<u8>> = (1..=4).map(|i| page_bytes(i as u8, PS as usize)).collect();
    init_durable(&durable, PS, &initial);
    let mut pages = BTreeMap::new();
    pages.insert(2u32, page_bytes(20, PS as usize));
    let mut buf = encode_delta_segment(PS, 4 * PS as u64, &pages).unwrap();
    let last = buf.len();
    buf[last - 1] ^= 0x01;
    write_file(&durable.join("patches").join(patch_file_name(1)), &buf);
    let err = recover_pending_patches(&durable, 1_000_000).unwrap_err();
    assert!(err.contains("crc"), "unexpected error: {}", err);
    assert_eq!(read_state(&durable.join("state.json")).unwrap().seq, 0);
    assert_eq!(
        fs::read(durable.join("snapshot.db")).unwrap(),
        initial.concat()
    );
}

#[test]
fn wal_state_default_round_trip() {
    let state = WalCaptureState::empty();
    assert!(!state.valid);
    assert_eq!(state.offset, 32);
    assert_eq!(state.frame_index, 0);
}
