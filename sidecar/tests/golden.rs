mod common;

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use common::TempDir;
use netvfs_sidecar::crc32::crc32;
use netvfs_sidecar::format::{
    decode_delta_segment, encode_delta_segment, lease_json, read_durable_policy, read_owner,
    read_state, state_json, write_policy_snapshot, PolicyOverrides, PublisherPolicy,
};
use netvfs_sidecar::wal::{capture_wal_changes, hex_encode, CaptureLimits, WalCaptureState};
use serde::Deserialize;

fn testdata(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("testdata")
        .join(name)
}

fn hex_decode(s: &str) -> Vec<u8> {
    assert!(s.len() % 2 == 0, "odd hex length");
    (0..s.len() / 2)
        .map(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).expect("hex"))
        .collect()
}

#[derive(Deserialize)]
struct DeltaJson {
    page_size: u32,
    db_size: u64,
    pages: BTreeMap<String, String>,
}

fn check_delta_fixture(stem: &str) -> (Vec<u8>, BTreeMap<u32, Vec<u8>>) {
    let dsp = fs::read(testdata(&format!("{}.dsp", stem))).expect("read dsp");
    let meta_json: DeltaJson =
        serde_json::from_str(&fs::read_to_string(testdata(&format!("{}.json", stem))).unwrap())
            .expect("parse delta json");
    let mut expected: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    for (k, v) in &meta_json.pages {
        expected.insert(k.parse().expect("pgno"), hex_decode(v));
    }
    let (meta, pages) = decode_delta_segment(&dsp, Some(meta_json.page_size)).expect("decode");
    assert_eq!(meta.page_size, meta_json.page_size);
    assert_eq!(meta.db_size, meta_json.db_size);
    assert_eq!(meta.page_count as usize, expected.len());
    assert_eq!(pages, expected);
    // Encoder output must be byte-identical to the TS encoder.
    let re = encode_delta_segment(meta_json.page_size, meta_json.db_size, &pages).expect("encode");
    assert_eq!(re, dsp, "rust encoder differs from TS fixture {}", stem);
    // Trailer is IEEE CRC-32 over all preceding bytes.
    let stored = u32::from_le_bytes(dsp[dsp.len() - 4..].try_into().unwrap());
    assert_eq!(stored, crc32(&dsp[..dsp.len() - 4]));
    (dsp, pages)
}

#[test]
fn delta_segment_matches_typescript_fixture() {
    let (dsp, pages) = check_delta_fixture("delta-basic");
    assert_eq!(pages.len(), 3);
    assert_eq!(&pages[&1], &common::page_bytes(1, 4096));
    assert_eq!(&pages[&2], &common::page_bytes(2, 4096));
    assert_eq!(&pages[&5], &common::page_bytes(5, 4096));
    assert_eq!(dsp.len(), 32 + 3 * (4 + 4096) + 4);

    let (empty, pages) = check_delta_fixture("delta-empty");
    assert!(pages.is_empty());
    assert_eq!(empty.len(), 32 + 4);
}

#[test]
fn delta_decode_rejects_corruption() {
    let mut buf = fs::read(testdata("delta-basic.dsp")).unwrap();
    let last = buf.len();
    buf[last - 1] ^= 0x01;
    let err = decode_delta_segment(&buf, Some(4096)).unwrap_err();
    assert!(err.contains("crc"), "unexpected error: {}", err);

    let mut bad = fs::read(testdata("delta-basic.dsp")).unwrap();
    bad[0] = b'X';
    assert!(decode_delta_segment(&bad, Some(4096)).is_err());
    assert!(
        decode_delta_segment(&fs::read(testdata("delta-basic.dsp")).unwrap(), Some(8192)).is_err()
    );
}

#[test]
fn state_json_round_trips_byte_for_byte() {
    let text = fs::read_to_string(testdata("state.json")).unwrap();
    let state = read_state(&testdata("state.json")).expect("read state");
    assert_eq!(state.seq, 12);
    assert_eq!(state.db_size, 7_340_032);
    assert_eq!(state.page_size, 4096);
    assert_eq!(state.updated_at, "2026-12-24T02:00:00.000Z");
    assert_eq!(state_json(&state), text);
}

#[test]
fn owner_json_round_trips_and_invalid_owners_are_none() {
    let text = fs::read_to_string(testdata("owner.json")).unwrap();
    let dir = TempDir::new("owner");
    fs::write(dir.path.join("owner.json"), &text).unwrap();
    let lease = read_owner(&dir.path).unwrap().expect("valid owner");
    assert_eq!(lease.token, "8b0e4d2c-7a1f-4d0e-9f4b-2c1a6e8d9f00");
    assert_eq!(lease.epoch, 17);
    assert_eq!(lease.hostname, "openclaw-0");
    assert_eq!(lease.pid, 1);
    assert_eq!(
        lease.boot_id.as_deref(),
        Some("0f6c9a1e-6e7e-4c55-9a51-2d1f3d4c5b6a")
    );
    assert_eq!(lease.pid_ns.as_deref(), Some("pid:[4026539999]"));
    assert_eq!(lease.ttl_ms, 10_000);
    assert_eq!(lease_json(&lease), text);

    // Optional fields omitted -> None (and skipped on serialization).
    let minimal = "{\"token\":\"t\",\"epoch\":1,\"expires_at_ms\":5}\n";
    fs::write(dir.path.join("owner.json"), minimal).unwrap();
    let lease = read_owner(&dir.path).unwrap().expect("minimal owner");
    assert!(lease.boot_id.is_none() && lease.pid_ns.is_none());
    assert!(!lease_json(&lease).contains("boot_id"));

    fs::write(
        dir.path.join("owner.json"),
        fs::read(testdata("owner-invalid-token.json")).unwrap(),
    )
    .unwrap();
    assert!(read_owner(&dir.path).unwrap().is_none());

    fs::write(
        dir.path.join("owner.json"),
        fs::read(testdata("owner-malformed.json")).unwrap(),
    )
    .unwrap();
    assert!(read_owner(&dir.path).unwrap().is_none());

    fs::remove_file(dir.path.join("owner.json")).unwrap();
    assert!(read_owner(&dir.path).unwrap().is_none());
}

#[test]
fn policy_file_reads_overrides_and_writes_snapshot() {
    let dir = TempDir::new("policy");
    let default = read_durable_policy(&dir.path).unwrap();
    assert_eq!(default.max_delta_pages, None);
    assert_eq!(default.delta_flush_interval_ms, None);

    fs::write(
        dir.path.join("policy.json"),
        fs::read(testdata("policy.json")).unwrap(),
    )
    .unwrap();
    let parsed = read_durable_policy(&dir.path).unwrap();
    assert_eq!(parsed.delta_flush_interval_ms, Some(100));
    assert_eq!(parsed.max_delta_bytes, Some(1_048_576));
    assert_eq!(parsed.max_delta_pages, Some(256));
    assert_eq!(parsed.local_storage_limit_bytes, Some(67_108_864));

    let mut policy = PublisherPolicy::default();
    policy.apply(&PolicyOverrides {
        delta_flush_interval_ms: Some(25),
        max_delta_bytes: Some(65_536),
        max_delta_pages: Some(4),
        local_storage_limit_bytes: Some(1_048_576),
    });
    write_policy_snapshot(&dir.path, &policy, "unit", "2026-12-24T02:00:00.000Z").unwrap();
    let text = fs::read_to_string(dir.path.join("policy.json")).unwrap();
    let value: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(value["schema"], 1);
    assert_eq!(value["reason"], "unit");
    assert_eq!(value["policy"]["version"], 1);
    assert_eq!(value["policy"]["delta_flush_interval_ms"], 25);
    assert_eq!(value["policy"]["max_delta_bytes"], 65_536);
    assert_eq!(value["policy"]["max_delta_pages"], 4);
    assert_eq!(value["policy"]["local_storage_limit_bytes"], 1_048_576);
    assert!(text.ends_with("}\n"));
    let round = read_durable_policy(&dir.path).unwrap();
    assert_eq!(round.max_delta_pages, Some(4));
    assert_eq!(round.delta_flush_interval_ms, Some(25));
}

#[derive(Deserialize)]
struct WalCaseFile {
    cases: Vec<WalCase>,
}

#[derive(Deserialize)]
struct WalCase {
    name: String,
    wal: String,
    prev_state: Option<WalCaptureState>,
    limits: WalLimits,
    expected: WalExpected,
}

#[derive(Deserialize)]
struct WalLimits {
    max_pages: Option<u64>,
    max_bytes: Option<u64>,
}

#[derive(Deserialize)]
struct WalExpected {
    chain_reset: bool,
    db_size_bytes: u64,
    commits: u64,
    frames: u64,
    wal_size: u64,
    state: WalCaptureState,
    pages: BTreeMap<String, String>,
}

#[test]
fn wal_capture_matches_typescript_fixtures() {
    let file: WalCaseFile =
        serde_json::from_str(&fs::read_to_string(testdata("wal_cases.json")).unwrap())
            .expect("parse wal_cases.json");
    assert!(file.cases.len() >= 15);
    let empty_state = WalCaptureState::empty();
    for case in &file.cases {
        let prev = case.prev_state.as_ref().unwrap_or(&empty_state);
        let limits = CaptureLimits {
            max_pages: case.limits.max_pages,
            max_bytes: case.limits.max_bytes,
            max_frames: None,
        };
        let res = capture_wal_changes(&testdata(&case.wal), prev, &limits)
            .unwrap_or_else(|e| panic!("{}: {}", case.name, e));
        let expected = &case.expected;
        assert_eq!(
            res.chain_reset, expected.chain_reset,
            "{} chain_reset",
            case.name
        );
        assert_eq!(
            res.db_size_bytes, expected.db_size_bytes,
            "{} db_size",
            case.name
        );
        assert_eq!(res.commits, expected.commits, "{} commits", case.name);
        assert_eq!(res.frames, expected.frames, "{} frames", case.name);
        assert_eq!(res.wal_size, expected.wal_size, "{} wal_size", case.name);
        assert_eq!(res.state, expected.state, "{} state", case.name);
        let got_pages: BTreeMap<String, String> = res
            .pages
            .iter()
            .map(|(k, v)| (k.to_string(), hex_encode(v)))
            .collect();
        assert_eq!(got_pages, expected.pages, "{} pages", case.name);
    }
}

#[test]
fn wal_case_coverage_checks() {
    let file: WalCaseFile =
        serde_json::from_str(&fs::read_to_string(testdata("wal_cases.json")).unwrap()).unwrap();
    let by_name = |name: &str| file.cases.iter().find(|c| c.name == name).expect(name);
    assert!(by_name("pending-merges-at-commit").expected.pages.len() == 3);
    assert_eq!(by_name("two-commits-max-pages-1").expected.commits, 1);
    assert!(by_name("chain-reset-salt").expected.chain_reset);
    assert!(by_name("bad-frame-crc").expected.commits >= 1);
    assert_eq!(by_name("short-wal").expected.commits, 0);
    assert_eq!(by_name("missing-wal").expected.wal_size, 0);
    assert_eq!(by_name("missing-wal").expected.state.valid, false);
    assert!(by_name("real-initial").expected.commits > 0);
    assert!(by_name("real-incremental").expected.commits > 0);
}
