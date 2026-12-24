//! Single-writer lease / fencing compatible with durable.ts in the TS driver:
//! owner.json (`Lease`), leases/claim-<epoch>, same-process-domain reclaim,
//! verifyFence and renewLease semantics.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::format::{
    atomic_write_file, fsync_dir, lease_json, owner_file, read_owner, Lease,
};

static TOKEN_COUNTER: AtomicU64 = AtomicU64::new(0);

#[derive(Debug, Clone)]
pub struct LeaseError {
    pub code: String,
    pub message: String,
    pub reason: Option<String>,
}

impl std::fmt::Display for LeaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for LeaseError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessDomain {
    pub hostname: String,
    pub boot_id: Option<String>,
    pub pid_ns: Option<String>,
}

fn read_trimmed(path: &str) -> Option<String> {
    fs::read_to_string(path)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

pub fn read_process_domain() -> ProcessDomain {
    let hostname = if cfg!(windows) {
        std::env::var("COMPUTERNAME")
            .or_else(|_| std::env::var("HOSTNAME"))
            .unwrap_or_else(|_| "unknown".to_string())
    } else {
        read_trimmed("/proc/sys/kernel/hostname")
            .or_else(|| std::env::var("HOSTNAME").ok().filter(|s| !s.is_empty()))
            .unwrap_or_else(|| "unknown".to_string())
    };
    let boot_id = if cfg!(target_os = "linux") {
        read_trimmed("/proc/sys/kernel/random/boot_id")
    } else {
        None
    };
    let pid_ns = if cfg!(target_os = "linux") {
        fs::read_link("/proc/self/ns/pid")
            .ok()
            .map(|p| p.to_string_lossy().to_string())
            .filter(|s| !s.is_empty())
    } else {
        None
    };
    ProcessDomain {
        hostname,
        boot_id,
        pid_ns,
    }
}

fn same_process_domain(owner: &Lease, domain: &ProcessDomain) -> bool {
    if owner.hostname.is_empty() || owner.hostname != domain.hostname {
        return false;
    }
    if domain.boot_id.is_some() || owner.boot_id.is_some() {
        if owner.boot_id.is_none() || owner.boot_id != domain.boot_id {
            return false;
        }
    }
    if domain.pid_ns.is_some() || owner.pid_ns.is_some() {
        if owner.pid_ns.is_none() || owner.pid_ns != domain.pid_ns {
            return false;
        }
    }
    true
}

fn is_process_alive(pid: i64) -> bool {
    if pid <= 0 {
        return false;
    }
    if cfg!(target_os = "linux") {
        Path::new("/proc").join(pid.to_string()).exists()
    } else {
        // Conservative: without a portable liveness probe, never reclaim.
        true
    }
}

fn random_token() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let n = TOKEN_COUNTER.fetch_add(1, Ordering::Relaxed);
    let stack = &n as *const u64 as u64;
    format!(
        "sidecar-{}-{:x}-{:x}-{:x}",
        std::process::id(),
        nanos,
        n,
        stack
    )
}

pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

fn held_error(owner: &Lease) -> LeaseError {
    LeaseError {
        code: "ERR_LEASE_HELD".into(),
        message: format!(
            "durable replica is leased by {} pid={} token={}",
            if owner.hostname.is_empty() {
                "?"
            } else {
                &owner.hostname
            },
            owner.pid,
            owner.token
        ),
        reason: None,
    }
}

fn parse_digits(s: &str) -> Option<u64> {
    if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse().ok()
}

fn epoch_from_rev(name: &str) -> Option<u64> {
    let mid = name.strip_prefix("rev-")?.strip_suffix(".json")?;
    let (rev, epoch) = mid.split_once("-e")?;
    parse_digits(rev)?;
    parse_digits(epoch)
}

fn epoch_from_manifest(name: &str) -> Option<u64> {
    let mid = name.strip_prefix("manifest-")?.strip_suffix(".json")?;
    let (seq, epoch) = mid.split_once("-epoch-")?;
    parse_digits(seq)?;
    parse_digits(epoch)
}

pub fn max_epoch(durable_dir: &Path) -> Result<u64, String> {
    let mut max = 0u64;
    let leases = durable_dir.join("leases");
    match fs::read_dir(&leases) {
        Ok(rd) => {
            for entry in rd.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if let Some(rest) = name.strip_prefix("claim-") {
                        if let Some(n) = parse_digits(rest) {
                            max = max.max(n);
                        }
                    }
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("read {}: {}", leases.display(), e)),
    }
    let manifests = durable_dir.join("manifests");
    match fs::read_dir(&manifests) {
        Ok(rd) => {
            for entry in rd.flatten() {
                if let Some(name) = entry.file_name().to_str() {
                    if let Some(n) = epoch_from_rev(name) {
                        max = max.max(n);
                    }
                    if let Some(n) = epoch_from_manifest(name) {
                        max = max.max(n);
                    }
                }
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(format!("read {}: {}", manifests.display(), e)),
    }
    if let Some(owner) = read_owner(durable_dir)? {
        max = max.max(owner.epoch);
    }
    Ok(max)
}

#[derive(Debug, Clone, Default)]
pub struct AcquireOptions {
    pub token: Option<String>,
    pub ttl_ms: Option<u64>,
    pub takeover: bool,
    pub wait_ms: Option<u64>,
    /// Fixed clock for deterministic tests (also disables lease waiting like TS `now`).
    pub now_ms: Option<u64>,
}

pub fn acquire_lease(durable_dir: &Path, opts: &AcquireOptions) -> Result<Lease, LeaseError> {
    let ttl_ms = opts.ttl_ms.unwrap_or(10_000).max(1000);
    let my_token = opts.token.clone().unwrap_or_else(random_token);
    let domain = read_process_domain();
    let fs_err = |what: &str, e: std::io::Error| LeaseError {
        code: "ERR_LEASE_IO".into(),
        message: format!("{}: {}", what, e),
        reason: None,
    };
    fs::create_dir_all(durable_dir.join("leases")).map_err(|e| fs_err("mkdir leases", e))?;
    let manual_now = opts.now_ms.is_some();
    let wait_ms = opts.wait_ms.unwrap_or(0);
    let deadline = now_ms().saturating_add(wait_ms);
    let poll_ms = 5u64.max(100u64.min(10u64.max(ttl_ms / 10)));

    loop {
        let current_now = opts.now_ms.unwrap_or_else(now_ms);
        let owner = read_owner(durable_dir).map_err(|m| LeaseError {
            code: "ERR_LEASE_IO".into(),
            message: m,
            reason: None,
        })?;
        if let Some(owner) = owner {
            if owner.token != my_token && owner.expires_at_ms > current_now && !opts.takeover {
                let mut reclaim = false;
                if same_process_domain(&owner, &domain) {
                    if is_process_alive(owner.pid) {
                        return Err(held_error(&owner));
                    }
                    reclaim = true;
                }
                if !reclaim {
                    if !manual_now && wait_ms > 0 {
                        let now = now_ms();
                        if now >= deadline {
                            return Err(held_error(&owner));
                        }
                        let remaining = deadline - now;
                        let until_expiry = owner.expires_at_ms.saturating_sub(now);
                        let sleep_for = remaining
                            .min(poll_ms.max(until_expiry.saturating_add(5)))
                            .max(1);
                        std::thread::sleep(std::time::Duration::from_millis(sleep_for));
                        continue;
                    }
                    return Err(held_error(&owner));
                }
            }
        }

        for _ in 0..64 {
            let epoch = max_epoch(durable_dir)
                .map_err(|m| LeaseError {
                    code: "ERR_LEASE_IO".into(),
                    message: m,
                    reason: None,
                })?
                + 1;
            let claim = durable_dir
                .join("leases")
                .join(format!("claim-{}", epoch));
            let mut f = match OpenOptions::new().create_new(true).write(true).open(&claim) {
                Ok(f) => f,
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(fs_err("create lease claim", e)),
            };
            f.write_all(format!("{}\n", my_token).as_bytes())
                .and_then(|_| f.sync_all())
                .map_err(|e| fs_err("write lease claim", e))?;
            drop(f);
            let acquired_at = opts.now_ms.unwrap_or_else(now_ms);
            let lease = Lease {
                token: my_token.clone(),
                epoch,
                hostname: domain.hostname.clone(),
                pid: std::process::id() as i64,
                boot_id: domain.boot_id.clone(),
                pid_ns: domain.pid_ns.clone(),
                acquired_at_ms: acquired_at,
                expires_at_ms: acquired_at.saturating_add(ttl_ms),
                ttl_ms,
            };
            atomic_write_file(&owner_file(durable_dir), lease_json(&lease).as_bytes(), true)
                .map_err(|e| fs_err("write owner.json", e))?;
            let verify = read_owner(durable_dir).map_err(|m| LeaseError {
                code: "ERR_LEASE_IO".into(),
                message: m,
                reason: None,
            })?;
            if let Some(v) = verify {
                if v.token == my_token && v.epoch == epoch {
                    return Ok(lease);
                }
            }
        }
        return Err(LeaseError {
            code: "ERR_LEASE_RACE".into(),
            message: "could not acquire durable lease after 64 attempts".into(),
            reason: None,
        });
    }
}

#[derive(Debug, Clone)]
pub struct FenceResult {
    pub ok: bool,
    pub reason: Option<String>,
    pub owner: Option<Lease>,
}

pub fn verify_fence(
    durable_dir: &Path,
    lease: &Lease,
    now_ms_value: u64,
) -> Result<FenceResult, String> {
    let owner = read_owner(durable_dir)?;
    let owner = match owner {
        Some(o) => o,
        None => {
            return Ok(FenceResult {
                ok: false,
                reason: Some("owner_missing".into()),
                owner: None,
            })
        }
    };
    if owner.token != lease.token || owner.epoch != lease.epoch {
        return Ok(FenceResult {
            ok: false,
            reason: Some("owner_changed".into()),
            owner: Some(owner),
        });
    }
    if owner.expires_at_ms <= now_ms_value {
        return Ok(FenceResult {
            ok: false,
            reason: Some("lease_expired".into()),
            owner: Some(owner),
        });
    }
    Ok(FenceResult {
        ok: true,
        reason: None,
        owner: Some(owner),
    })
}

/// Mirrors TS `renewLease`: verifies the fence, extends `owner.json`, and
/// updates `lease.expires_at_ms`.
pub fn renew_lease(
    durable_dir: &Path,
    lease: &mut Lease,
    ttl_ms: u64,
    now_ms_value: u64,
) -> Result<FenceResult, String> {
    let chk = verify_fence(durable_dir, lease, now_ms_value)?;
    if !chk.ok {
        return Ok(chk);
    }
    let owner = chk.owner.clone().unwrap();
    let ttl = if ttl_ms > 0 {
        ttl_ms
    } else if owner.ttl_ms > 0 {
        owner.ttl_ms
    } else {
        lease.ttl_ms
    };
    let next = Lease {
        token: owner.token,
        epoch: owner.epoch,
        hostname: owner.hostname,
        pid: owner.pid,
        boot_id: owner.boot_id,
        pid_ns: owner.pid_ns,
        acquired_at_ms: owner.acquired_at_ms,
        expires_at_ms: now_ms_value.saturating_add(ttl),
        ttl_ms: ttl,
    };
    atomic_write_file(&owner_file(durable_dir), lease_json(&next).as_bytes(), true)
        .map_err(|e| format!("write owner.json: {}", e))?;
    lease.expires_at_ms = next.expires_at_ms;
    Ok(FenceResult {
        ok: true,
        reason: None,
        owner: Some(next),
    })
}

pub fn release_lease(durable_dir: &Path, lease: &Lease) -> Result<(), String> {
    if let Some(owner) = read_owner(durable_dir)? {
        if owner.token == lease.token && owner.epoch == lease.epoch {
            let path = owner_file(durable_dir);
            match fs::remove_file(&path) {
                Ok(()) => fsync_dir(durable_dir),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(format!("remove {}: {}", path.display(), e)),
            }
        }
    }
    Ok(())
}
