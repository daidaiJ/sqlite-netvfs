mod common;

use std::fs;
use std::time::{SystemTime, UNIX_EPOCH};

use common::TempDir;
use netvfs_sidecar::format::{lease_json, read_owner, Lease};
use netvfs_sidecar::lease::{
    acquire_lease, max_epoch, read_process_domain, release_lease, renew_lease, verify_fence,
    AcquireOptions,
};

fn real_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn write_owner(dir: &std::path::Path, lease: &Lease) {
    fs::write(dir.join("owner.json"), lease_json(lease)).unwrap();
}

#[test]
fn acquire_release_roundtrip_and_epochs_advance() {
    let dir = TempDir::new("lease-roundtrip");
    let opts = |token: &str| AcquireOptions {
        token: Some(token.to_string()),
        ttl_ms: Some(5000),
        takeover: false,
        wait_ms: Some(0),
        now_ms: Some(1_000_000),
    };
    let lease = acquire_lease(&dir.path, &opts("tok-1")).unwrap();
    assert_eq!(lease.token, "tok-1");
    assert_eq!(lease.epoch, 1);
    assert!(!lease.hostname.is_empty());
    assert_eq!(lease.pid, std::process::id() as i64);
    assert_eq!(lease.acquired_at_ms, 1_000_000);
    assert_eq!(lease.expires_at_ms, 1_005_000);
    assert_eq!(lease.ttl_ms, 5000);
    assert_eq!(
        fs::read_to_string(dir.path.join("leases").join("claim-1")).unwrap(),
        "tok-1\n"
    );
    assert_eq!(read_owner(&dir.path).unwrap().unwrap(), lease);
    assert_eq!(
        fs::read_to_string(dir.path.join("owner.json")).unwrap(),
        lease_json(&lease)
    );

    assert!(verify_fence(&dir.path, &lease, 1_004_999).unwrap().ok);
    let expired = verify_fence(&dir.path, &lease, 1_005_000).unwrap();
    assert!(!expired.ok);
    assert_eq!(expired.reason.as_deref(), Some("lease_expired"));

    release_lease(&dir.path, &lease).unwrap();
    assert!(read_owner(&dir.path).unwrap().is_none());
    release_lease(&dir.path, &lease).unwrap();

    let second = acquire_lease(&dir.path, &opts("tok-2")).unwrap();
    assert_eq!(second.epoch, 2);
    // Releasing with a stale token/epoch must not drop the current owner.
    release_lease(&dir.path, &lease).unwrap();
    assert!(read_owner(&dir.path).unwrap().is_some());
    release_lease(&dir.path, &second).unwrap();
    assert!(read_owner(&dir.path).unwrap().is_none());

    let third = acquire_lease(&dir.path, &opts("tok-3")).unwrap();
    assert_eq!(third.epoch, 3);
}

#[test]
fn ttl_floor_and_lease_held_error() {
    let dir = TempDir::new("lease-ttl");
    let owner = Lease {
        token: "other".into(),
        epoch: 5,
        hostname: "remote-host".into(),
        pid: 1234,
        boot_id: None,
        pid_ns: None,
        acquired_at_ms: 1_000_000,
        expires_at_ms: 2_000_000,
        ttl_ms: 10_000,
    };
    write_owner(&dir.path, &owner);
    let err = acquire_lease(
        &dir.path,
        &AcquireOptions {
            token: Some("mine".into()),
            ttl_ms: Some(10),
            takeover: false,
            wait_ms: Some(5000),
            now_ms: Some(1_000_000),
        },
    )
    .unwrap_err();
    assert_eq!(err.code, "ERR_LEASE_HELD");
    assert!(
        err.message.contains("remote-host") && err.message.contains("token=other"),
        "unexpected message: {}",
        err.message
    );

    // takeover forces a new epoch even though the owner has not expired.
    let forced = acquire_lease(
        &dir.path,
        &AcquireOptions {
            token: Some("mine".into()),
            ttl_ms: Some(10),
            takeover: true,
            wait_ms: Some(0),
            now_ms: Some(1_000_000),
        },
    )
    .unwrap();
    assert_eq!(forced.epoch, 6);
    assert_eq!(forced.ttl_ms, 1000);
    assert_eq!(forced.expires_at_ms, 1_001_000);
    assert_eq!(forced.token, "mine");
}

#[test]
fn same_domain_live_pid_is_held() {
    let dir = TempDir::new("lease-live");
    let domain = read_process_domain();
    let owner = Lease {
        token: "other".into(),
        epoch: 5,
        hostname: domain.hostname.clone(),
        pid: std::process::id() as i64,
        boot_id: domain.boot_id.clone(),
        pid_ns: domain.pid_ns.clone(),
        acquired_at_ms: 1_000_000,
        expires_at_ms: 2_000_000,
        ttl_ms: 10_000,
    };
    write_owner(&dir.path, &owner);
    let err = acquire_lease(
        &dir.path,
        &AcquireOptions {
            token: Some("mine".into()),
            ttl_ms: Some(5000),
            takeover: false,
            wait_ms: Some(0),
            now_ms: Some(1_000_000),
        },
    )
    .unwrap_err();
    assert_eq!(err.code, "ERR_LEASE_HELD");
}

#[cfg(target_os = "linux")]
#[test]
fn dead_pid_in_same_domain_is_reclaimed_immediately() {
    let dir = TempDir::new("lease-dead");
    let domain = read_process_domain();
    let owner = Lease {
        token: "dead".into(),
        epoch: 4,
        hostname: domain.hostname.clone(),
        pid: 999_999_999,
        boot_id: domain.boot_id.clone(),
        pid_ns: domain.pid_ns.clone(),
        acquired_at_ms: 1_000_000,
        expires_at_ms: 2_000_000,
        ttl_ms: 10_000,
    };
    write_owner(&dir.path, &owner);
    let lease = acquire_lease(
        &dir.path,
        &AcquireOptions {
            token: Some("mine".into()),
            ttl_ms: Some(5000),
            takeover: false,
            wait_ms: Some(0),
            now_ms: Some(1_000_000),
        },
    )
    .unwrap();
    assert_eq!(lease.epoch, 5);
    assert_eq!(lease.token, "mine");
}

#[test]
fn acquire_waits_for_expiry_across_domains() {
    let dir = TempDir::new("lease-wait");
    let start = real_now_ms();
    let owner = Lease {
        token: "other".into(),
        epoch: 1,
        hostname: "other-pod".into(),
        pid: 7,
        boot_id: None,
        pid_ns: None,
        acquired_at_ms: start,
        expires_at_ms: start + 150,
        ttl_ms: 150,
    };
    write_owner(&dir.path, &owner);
    let lease = acquire_lease(
        &dir.path,
        &AcquireOptions {
            token: Some("mine".into()),
            ttl_ms: Some(1000),
            takeover: false,
            wait_ms: Some(3000),
            now_ms: None,
        },
    )
    .unwrap();
    let elapsed = real_now_ms().saturating_sub(start);
    assert!(elapsed >= 100, "returned before expiry: {}ms", elapsed);
    assert!(elapsed < 2500, "waited too long: {}ms", elapsed);
    assert_eq!(lease.epoch, 2);
    assert_eq!(lease.token, "mine");
}

#[test]
fn acquire_wait_timeout_returns_held() {
    let dir = TempDir::new("lease-timeout");
    let start = real_now_ms();
    let owner = Lease {
        token: "other".into(),
        epoch: 1,
        hostname: "other-pod".into(),
        pid: 7,
        boot_id: None,
        pid_ns: None,
        acquired_at_ms: start,
        expires_at_ms: start + 60_000,
        ttl_ms: 60_000,
    };
    write_owner(&dir.path, &owner);
    let t0 = real_now_ms();
    let err = acquire_lease(
        &dir.path,
        &AcquireOptions {
            token: Some("mine".into()),
            ttl_ms: Some(1000),
            takeover: false,
            wait_ms: Some(120),
            now_ms: None,
        },
    )
    .unwrap_err();
    let elapsed = real_now_ms().saturating_sub(t0);
    assert_eq!(err.code, "ERR_LEASE_HELD");
    assert!(elapsed >= 100, "did not wait: {}ms", elapsed);
    assert_eq!(read_owner(&dir.path).unwrap().unwrap().token, "other");
}

#[test]
fn max_epoch_scans_claims_manifests_and_owner() {
    let dir = TempDir::new("lease-epoch");
    fs::create_dir_all(dir.path.join("leases")).unwrap();
    fs::create_dir_all(dir.path.join("manifests")).unwrap();
    fs::write(dir.path.join("leases").join("claim-3"), "x\n").unwrap();
    fs::write(dir.path.join("leases").join("claim-7"), "x\n").unwrap();
    fs::write(dir.path.join("leases").join("claim-abc"), "x\n").unwrap();
    fs::write(dir.path.join("manifests").join("rev-000012-e9.json"), "{}").unwrap();
    fs::write(
        dir.path.join("manifests").join("manifest-4-epoch-11.json"),
        "{}",
    )
    .unwrap();
    fs::write(dir.path.join("manifests").join("rev-000099-e2.json"), "{}").unwrap();
    assert_eq!(max_epoch(&dir.path).unwrap(), 11);

    let owner = Lease {
        token: "tok".into(),
        epoch: 20,
        hostname: "h".into(),
        pid: 1,
        boot_id: None,
        pid_ns: None,
        acquired_at_ms: 0,
        expires_at_ms: 100,
        ttl_ms: 100,
    };
    write_owner(&dir.path, &owner);
    assert_eq!(max_epoch(&dir.path).unwrap(), 20);

    let lease = acquire_lease(
        &dir.path,
        &AcquireOptions {
            token: Some("tok2".into()),
            ttl_ms: Some(5000),
            takeover: true,
            wait_ms: Some(0),
            now_ms: Some(1),
        },
    )
    .unwrap();
    assert_eq!(lease.epoch, 21);
}

#[test]
fn renew_updates_owner_and_reports_fence_reasons() {
    let dir = TempDir::new("lease-renew");
    let mut lease = acquire_lease(
        &dir.path,
        &AcquireOptions {
            token: Some("tok".into()),
            ttl_ms: Some(5000),
            takeover: false,
            wait_ms: Some(0),
            now_ms: Some(1_000_000),
        },
    )
    .unwrap();
    assert_eq!(lease.expires_at_ms, 1_005_000);

    let res = renew_lease(&dir.path, &mut lease, 5000, 1_004_000).unwrap();
    assert!(res.ok);
    assert_eq!(lease.expires_at_ms, 1_009_000);
    assert_eq!(
        read_owner(&dir.path).unwrap().unwrap().expires_at_ms,
        1_009_000
    );

    // ttl 0 keeps the recorded TTL.
    let res = renew_lease(&dir.path, &mut lease, 0, 1_005_000).unwrap();
    assert!(res.ok);
    assert_eq!(lease.expires_at_ms, 1_010_000);
    assert_eq!(lease.ttl_ms, 5000);

    // Expired -> lease_expired (no owner rewrite).
    let res = renew_lease(&dir.path, &mut lease, 5000, 1_010_000).unwrap();
    assert!(!res.ok);
    assert_eq!(res.reason.as_deref(), Some("lease_expired"));
    assert_eq!(
        read_owner(&dir.path).unwrap().unwrap().expires_at_ms,
        1_010_000
    );

    // Owner changed -> owner_changed.
    let mut owner = read_owner(&dir.path).unwrap().unwrap();
    owner.token = "intruder".into();
    owner.epoch += 1;
    owner.expires_at_ms = 9_000_000;
    write_owner(&dir.path, &owner);
    let res = renew_lease(&dir.path, &mut lease, 5000, 1_006_000).unwrap();
    assert!(!res.ok);
    assert_eq!(res.reason.as_deref(), Some("owner_changed"));

    // Owner removed -> owner_missing.
    fs::remove_file(dir.path.join("owner.json")).unwrap();
    let res = renew_lease(&dir.path, &mut lease, 5000, 1_006_000).unwrap();
    assert!(!res.ok);
    assert_eq!(res.reason.as_deref(), Some("owner_missing"));
}
