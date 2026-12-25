use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;
use std::process::Command;

use netvfs_sidecar::format::{encode_delta_segment, patch_file_name, read_owner};
use serde_json::Value;

mod common;
use common::TempDir;

const PS: u32 = 4096;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_netvfs-sidecar")
}

fn run(args: &[&str]) -> (i32, String, String) {
    let out = Command::new(bin())
        .args(args)
        .output()
        .expect("spawn sidecar");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

fn write_sqlite_snapshot(path: &PathBuf, pages: u32, fill: u8) {
    let mut data = vec![0u8; (pages * PS) as usize];
    data[..16].copy_from_slice(b"SQLite format 3\0");
    for (i, b) in data.iter_mut().enumerate().skip(16) {
        *b = fill.wrapping_add((i % 251) as u8);
    }
    fs::write(path, data).unwrap();
}

#[test]
fn restore_recovers_pending_patch_replaces_target_and_drops_wal_shm() {
    let dir = TempDir::new("restore");
    let durable = dir.path.join("durable");
    let source = dir.path.join("source.db");
    let target = dir.path.join("hot/hot.db");
    write_sqlite_snapshot(&source, 4, 7);

    let durable_s = durable.to_string_lossy().to_string();
    let source_s = source.to_string_lossy().to_string();
    let (code, out, err) = run(&[
        "seed",
        "--snapshot",
        &source_s,
        "--durable-dir",
        &durable_s,
        "--page-size",
        "4096",
    ]);
    assert_eq!(code, 0, "seed failed: {err}");
    let seed_json: Value = serde_json::from_str(out.trim()).expect("seed json");
    assert_eq!(seed_json["ok"], true);

    let new_page = vec![0xABu8; PS as usize];
    let changed_page = vec![0xCDu8; PS as usize];
    let mut pages: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    pages.insert(2, changed_page.clone());
    pages.insert(5, new_page.clone());
    let patch = encode_delta_segment(PS, 5 * PS as u64, &pages).unwrap();
    let patches_dir = durable.join("patches");
    fs::write(patches_dir.join(patch_file_name(1)), &patch).unwrap();

    fs::create_dir_all(target.parent().unwrap()).unwrap();
    fs::write(&target, vec![1u8; (2 * PS) as usize]).unwrap();
    let target_wal = PathBuf::from(format!("{}-wal", target.display()));
    let target_shm = PathBuf::from(format!("{}-shm", target.display()));
    fs::write(&target_wal, b"stale-wal").unwrap();
    fs::write(&target_shm, b"stale-shm").unwrap();

    let target_s = target.to_string_lossy().to_string();
    let (code, out, err) = run(&[
        "restore",
        "--durable-dir",
        &durable_s,
        "--target",
        &target_s,
        "--lease-token",
        "restore-test",
    ]);
    assert_eq!(code, 0, "restore failed: {err}");
    let json: Value = serde_json::from_str(out.trim()).expect("restore json");
    assert_eq!(json["ok"], true);
    assert_eq!(json["recovered_patches"], 1);
    assert_eq!(json["state"]["seq"], 1);
    assert_eq!(json["state"]["db_size"], 5 * PS as u64);
    assert_eq!(json["removed_sidecars"].as_array().unwrap().len(), 2);

    let target_bytes = fs::read(&target).unwrap();
    assert_eq!(target_bytes.len(), (5 * PS) as usize);
    assert_eq!(&target_bytes[..16], b"SQLite format 3\0");
    assert_eq!(
        &target_bytes[PS as usize..2 * PS as usize],
        &changed_page[..]
    );
    assert_eq!(
        &target_bytes[4 * PS as usize..5 * PS as usize],
        &new_page[..]
    );
    assert!(!target_wal.exists());
    assert!(!target_shm.exists());
    assert!(
        read_owner(&durable).unwrap().is_none(),
        "lease must be released"
    );
}

#[test]
fn restore_rejects_snapshot_size_mismatch_without_touching_target() {
    let dir = TempDir::new("restore-mismatch");
    let durable = dir.path.join("durable");
    let source = dir.path.join("source.db");
    let target = dir.path.join("hot.db");
    write_sqlite_snapshot(&source, 4, 3);

    let durable_s = durable.to_string_lossy().to_string();
    let source_s = source.to_string_lossy().to_string();
    let (code, _, err) = run(&[
        "seed",
        "--snapshot",
        &source_s,
        "--durable-dir",
        &durable_s,
        "--page-size",
        "4096",
    ]);
    assert_eq!(code, 0, "seed failed: {err}");

    fs::write(durable.join("snapshot.db"), b"short").unwrap();
    fs::write(&target, b"keep-me").unwrap();
    let target_s = target.to_string_lossy().to_string();
    let (code, out, err) = run(&[
        "restore",
        "--durable-dir",
        &durable_s,
        "--target",
        &target_s,
        "--no-recover",
    ]);
    assert_eq!(code, 2, "expected failure, stdout={out}");
    assert!(err.contains("does not match state.db_size"), "stderr={err}");
    assert_eq!(fs::read(&target).unwrap(), b"keep-me");
    assert!(
        read_owner(&durable).unwrap().is_none(),
        "lease must be released"
    );
}
