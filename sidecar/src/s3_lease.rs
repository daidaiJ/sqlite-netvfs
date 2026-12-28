//! Conditional-write lease for the S3 backend.
//!
//! Mirrors Litestream's `s3lease`: `If-None-Match: *` acquisition, `If-Match`
//! takeover/renewal, and release via a conditional PUT of an already-expired
//! record (some S3-compatible stores ignore `If-Match` on DELETE). Storage
//! fencing still comes from the `state.json` CAS and `lease_generation`.

use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::s3_io::backoff_delay;
use crate::s3_state::{LEASE_KEY, DEFAULT_S3_TTL_MS};
use crate::store::{DurableStore, StoreError};
use crate::time::now_ms;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct S3Lease {
    pub schema: u32,
    pub token: String,
    #[serde(default)]
    pub generation: u64,
    #[serde(default)]
    pub owner: String,
    #[serde(default)]
    pub hostname: String,
    #[serde(default)]
    pub pid: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub boot_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pid_namespace: Option<String>,
    #[serde(default)]
    pub acquired_at_ms: u64,
    pub expires_at_ms: u64,
    #[serde(default)]
    pub ttl_ms: u64,
}

#[derive(Debug, Clone)]
pub struct S3LeaseError {
    pub code: String,
    pub message: String,
}

impl std::fmt::Display for S3LeaseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for S3LeaseError {}

pub fn lease_json(lease: &S3Lease) -> String {
    let mut text = serde_json::to_string_pretty(lease).expect("serialize s3 lease");
    text.push('\n');
    text
}

pub fn parse_lease(bytes: &[u8]) -> Result<S3Lease, String> {
    let lease: S3Lease =
        serde_json::from_slice(bytes).map_err(|e| format!("parse lease.json: {}", e))?;
    if lease.schema != 1 {
        return Err(format!("unsupported lease schema {}", lease.schema));
    }
    if lease.token.is_empty() {
        return Err("lease token is empty".into());
    }
    Ok(lease)
}

pub fn read_lease(store: &dyn DurableStore) -> Result<Option<(S3Lease, String)>, StoreError> {
    match store.get_with_meta(LEASE_KEY) {
        Ok((raw, meta)) => {
            let lease = parse_lease(&raw).map_err(StoreError::permanent)?;
            let etag = meta
                .etag
                .ok_or_else(|| StoreError::permanent("lease.json has no ETag"))?;
            Ok(Some((lease, etag)))
        }
        Err(StoreError::NotFound) => Ok(None),
        Err(e) => Err(e),
    }
}

#[derive(Debug, Clone, Default)]
pub struct S3AcquireOptions {
    pub token: Option<String>,
    pub ttl_ms: Option<u64>,
    pub takeover: bool,
    pub wait_ms: Option<u64>,
    /// Fixed clock for deterministic tests.
    pub now_ms: Option<u64>,
}

fn new_lease(
    token: String,
    generation: u64,
    acquired_at_ms: u64,
    ttl_ms: u64,
) -> S3Lease {
    let domain = crate::lease::read_process_domain();
    let pid = std::process::id() as i64;
    S3Lease {
        schema: 1,
        token,
        generation,
        owner: format!("{}:{}", domain.hostname, pid),
        hostname: domain.hostname,
        pid,
        boot_id: domain.boot_id,
        pid_namespace: domain.pid_ns,
        acquired_at_ms,
        expires_at_ms: acquired_at_ms.saturating_add(ttl_ms),
        ttl_ms,
    }
}

fn held_error(lease: &S3Lease) -> S3LeaseError {
    S3LeaseError {
        code: "ERR_LEASE_HELD".into(),
        message: format!(
            "durable replica is leased by {} generation {} token {}",
            if lease.hostname.is_empty() {
                "?"
            } else {
                &lease.hostname
            },
            lease.generation,
            lease.token
        ),
    }
}

fn io_error(message: impl Into<String>) -> S3LeaseError {
    S3LeaseError {
        code: "ERR_LEASE_IO".into(),
        message: message.into(),
    }
}

/// Acquire the root lease. Returns the lease and the ETag of `lease.json`.
pub fn acquire_lease(
    store: &dyn DurableStore,
    opts: &S3AcquireOptions,
) -> Result<(S3Lease, String), S3LeaseError> {
    let ttl_ms = opts.ttl_ms.unwrap_or(DEFAULT_S3_TTL_MS).max(1000);
    let token = opts.token.clone().unwrap_or_else(crate::lease::random_token);
    let manual_now = opts.now_ms.is_some();
    let wait_ms = opts.wait_ms.unwrap_or(0);
    let deadline = now_ms().saturating_add(wait_ms);
    let mut attempts = 0u64;

    loop {
        attempts += 1;
        if manual_now && attempts > 64 {
            return Err(S3LeaseError {
                code: "ERR_LEASE_RACE".into(),
                message: "could not acquire s3 lease after 64 attempts".into(),
            });
        }
        let now = opts.now_ms.unwrap_or_else(now_ms);
        let current = match read_lease(store) {
            Ok(v) => v,
            Err(e) if e.is_transient() => {
                if !wait_or_retry(manual_now, deadline, attempts) {
                    return Err(io_error(format!("read lease.json: {}", e)));
                }
                continue;
            }
            Err(e) => return Err(io_error(format!("read lease.json: {}", e))),
        };
        match current {
            Some((cur, etag)) => {
                if cur.token == token && cur.expires_at_ms > now {
                    return Ok((cur, etag));
                }
                if cur.expires_at_ms > now && !opts.takeover && cur.token != token {
                    if !wait_or_retry(manual_now, deadline, attempts) {
                        return Err(held_error(&cur));
                    }
                    continue;
                }
                let generation = cur.generation.saturating_add(1).max(1);
                let lease = new_lease(token.clone(), generation, now, ttl_ms);
                let body = lease_json(&lease);
                match store.put_if_match(LEASE_KEY, body.as_bytes(), &etag) {
                    Ok(meta) => {
                        let new_etag = match meta.etag {
                            Some(e) => e,
                            None => match read_lease(store) {
                                Ok(Some((l, e)))
                                    if l.token == token && l.generation == generation =>
                                {
                                    e
                                }
                                _ => {
                                    return Err(io_error(
                                        "lease.json write returned no ETag and could not be read back",
                                    ))
                                }
                            },
                        };
                        return Ok((lease, new_etag));
                    }
                    Err(StoreError::PreconditionFailed { .. })
                    | Err(StoreError::NotFound) => continue,
                    Err(e) if e.is_transient() => {
                        // Reconcile before retrying: the write may have committed.
                        match read_lease(store) {
                            Ok(Some((l, e))) if l.token == token && l.generation == generation => {
                                return Ok((l, e));
                            }
                            Ok(_) => {
                                if !wait_or_retry(manual_now, deadline, attempts) {
                                    return Err(io_error(format!("acquire lease: {}", e)));
                                }
                                continue;
                            }
                            Err(re) => return Err(io_error(format!("read lease.json: {}", re))),
                        }
                    }
                    Err(e) => return Err(io_error(format!("write lease.json: {}", e))),
                }
            }
            None => {
                let lease = new_lease(token.clone(), 1, now, ttl_ms);
                let body = lease_json(&lease);
                match store.put_create(LEASE_KEY, body.as_bytes()) {
                    Ok(meta) => {
                        let new_etag = match meta.etag {
                            Some(e) => e,
                            None => match read_lease(store) {
                                Ok(Some((l, e))) if l.token == token && l.generation == 1 => e,
                                _ => {
                                    return Err(io_error(
                                        "lease.json create returned no ETag and could not be read back",
                                    ))
                                }
                            },
                        };
                        return Ok((lease, new_etag));
                    }
                    Err(StoreError::PreconditionFailed { .. }) => continue,
                    Err(e) if e.is_transient() => match read_lease(store) {
                        Ok(Some((l, e))) if l.token == token && l.generation == 1 => {
                            return Ok((l, e));
                        }
                        Ok(_) => {
                            if !wait_or_retry(manual_now, deadline, attempts) {
                                return Err(io_error(format!("create lease.json: {}", e)));
                            }
                            continue;
                        }
                        Err(re) => return Err(io_error(format!("read lease.json: {}", re))),
                    },
                    Err(e) => return Err(io_error(format!("create lease.json: {}", e))),
                }
            }
        }
    }
}

fn wait_or_retry(manual_now: bool, deadline: u64, attempt: u64) -> bool {
    if manual_now {
        std::thread::sleep(backoff_delay(attempt.min(3)));
        return true;
    }
    let now = now_ms();
    if now >= deadline {
        return false;
    }
    let remaining = deadline.saturating_sub(now);
    let delay = backoff_delay(attempt).as_millis() as u64;
    std::thread::sleep(Duration::from_millis(delay.min(remaining).min(500)));
    true
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LeaseCheck {
    Valid { etag: String },
    Missing,
    OwnerChanged { owner: Option<S3Lease> },
    Expired { owner: S3Lease },
}

pub fn check_lease(
    store: &dyn DurableStore,
    lease: &S3Lease,
    now: u64,
) -> Result<LeaseCheck, StoreError> {
    match read_lease(store)? {
        None => Ok(LeaseCheck::Missing),
        Some((cur, etag)) => {
            if cur.token != lease.token || cur.generation != lease.generation {
                return Ok(LeaseCheck::OwnerChanged { owner: Some(cur) });
            }
            if cur.expires_at_ms <= now {
                return Ok(LeaseCheck::Expired { owner: cur });
            }
            Ok(LeaseCheck::Valid { etag })
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RenewOutcome {
    Renewed { lease: S3Lease, etag: String },
    OwnerChanged { reason: String, owner: Option<S3Lease> },
    Expired { owner: S3Lease },
    Missing,
}

pub fn renew_lease_once(
    store: &dyn DurableStore,
    lease: &S3Lease,
    etag: &str,
    ttl_ms: u64,
    now: u64,
) -> Result<RenewOutcome, StoreError> {
    let ttl_ms = ttl_ms.max(1000);
    let target_expires = now.saturating_add(ttl_ms);
    let mut current_etag = etag.to_string();
    for attempt in 1..=3u64 {
        let mut next = lease.clone();
        next.ttl_ms = ttl_ms;
        next.expires_at_ms = target_expires;
        let body = lease_json(&next);
        match store.put_if_match(LEASE_KEY, body.as_bytes(), &current_etag) {
            Ok(meta) => {
                let new_etag = match meta.etag {
                    Some(etag) if !etag.is_empty() => etag,
                    _ => match read_lease(store) {
                        Ok(Some((cur, etag)))
                            if cur.token == next.token && cur.generation == next.generation =>
                        {
                            etag
                        }
                        _ => {
                            return Err(StoreError::permanent(
                                "lease.json write returned no ETag and could not be read back",
                            ))
                        }
                    },
                };
                return Ok(RenewOutcome::Renewed {
                    lease: next,
                    etag: new_etag,
                });
            }
            Err(StoreError::PreconditionFailed { .. })
            | Err(StoreError::NotFound)
            | Err(StoreError::Ambiguous { .. })
            | Err(StoreError::Retryable { .. }) => {
                let current = match read_lease(store) {
                    Ok(v) => v,
                    Err(e) if e.is_transient() && attempt < 3 => {
                        std::thread::sleep(backoff_delay(attempt));
                        continue;
                    }
                    Err(e) => return Err(e),
                };
                let Some((cur, cur_etag)) = current else {
                    return Ok(RenewOutcome::Missing);
                };
                if cur.token != lease.token || cur.generation != lease.generation {
                    return Ok(RenewOutcome::OwnerChanged {
                        reason: "owner_changed".into(),
                        owner: Some(cur),
                    });
                }
                if cur.expires_at_ms >= target_expires {
                    return Ok(RenewOutcome::Renewed {
                        lease: cur,
                        etag: cur_etag,
                    });
                }
                if cur.expires_at_ms <= now {
                    return Ok(RenewOutcome::Expired { owner: cur });
                }
                current_etag = cur_etag;
                if attempt < 3 {
                    std::thread::sleep(backoff_delay(attempt));
                }
            }
            Err(e) => return Err(e),
        }
    }
    Err(StoreError::ambiguous(
        "lease renewal could not be confirmed after retries",
    ))
}

/// Release by conditionally writing an already-expired record. Never clobbers
/// a successor's lease.
pub fn release_lease(store: &dyn DurableStore, lease: &S3Lease) -> Result<(), String> {
    for attempt in 1..=5u64 {
        let current = match read_lease(store) {
            Ok(v) => v,
            Err(e) if e.is_transient() && attempt < 5 => {
                std::thread::sleep(backoff_delay(attempt));
                continue;
            }
            Err(e) => return Err(format!("read lease.json: {}", e)),
        };
        let Some((cur, etag)) = current else {
            return Ok(());
        };
        if cur.token != lease.token || cur.generation != lease.generation {
            return Ok(());
        }
        let mut expired = cur;
        expired.expires_at_ms = 0;
        match store.put_if_match(LEASE_KEY, lease_json(&expired).as_bytes(), &etag) {
            Ok(_) => return Ok(()),
            Err(StoreError::PreconditionFailed { .. })
            | Err(StoreError::NotFound)
            | Err(StoreError::Ambiguous { .. })
            | Err(StoreError::Retryable { .. }) => {
                std::thread::sleep(backoff_delay(attempt));
            }
            Err(e) => return Err(format!("release lease: {}", e)),
        }
    }
    Err("release lease: could not confirm after retries".into())
}

struct LeaseInner {
    lease: S3Lease,
    etag: String,
    last_renew_ms: u64,
    renew_in_flight: bool,
    retry_soon: bool,
    fenced: Option<String>,
    uncertain: bool,
    released: bool,
    stop: bool,
    last_error: Option<String>,
    renewals: u64,
    failures: u64,
}

/// Shared root-lease holder with a background renewal thread. One client
/// covers every managed database in the process.
pub struct S3LeaseClient {
    store: Arc<dyn DurableStore>,
    ttl_ms: u64,
    inner: Mutex<LeaseInner>,
    ops_lock: Mutex<()>,
    wake_cv: Condvar,
}

#[derive(Debug, Clone)]
pub struct LeaseStatus {
    pub generation: u64,
    pub expires_at_ms: u64,
    pub ttl_ms: u64,
    pub uncertainty: Option<String>,
    pub fenced: Option<String>,
    pub released: bool,
    pub renewals: u64,
    pub renew_failures: u64,
    pub last_error: Option<String>,
}

impl S3LeaseClient {
    pub fn new(
        store: Arc<dyn DurableStore>,
        lease: S3Lease,
        etag: String,
        ttl_ms: u64,
        now: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            ttl_ms: ttl_ms.max(1000),
            inner: Mutex::new(LeaseInner {
                lease,
                etag,
                last_renew_ms: now,
                renew_in_flight: false,
                retry_soon: false,
                fenced: None,
                uncertain: false,
                released: false,
                stop: false,
                last_error: None,
                renewals: 0,
                failures: 0,
            }),
            ops_lock: Mutex::new(()),
            wake_cv: Condvar::new(),
        })
    }

    pub fn start(self: &Arc<Self>) {
        let client = Arc::clone(self);
        let _ = std::thread::Builder::new()
            .name("s3-lease-renew".into())
            .spawn(move || client.renew_loop());
    }

    fn renew_interval(&self) -> u64 {
        (self.ttl_ms / 3).max(1000)
    }

    fn renew_loop(&self) {
        loop {
            let action = {
                let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if inner.stop || inner.released {
                    break;
                }
                if inner.fenced.is_some() || inner.uncertain {
                    let _ = self
                        .wake_cv
                        .wait_timeout(inner, Duration::from_millis(500))
                        .unwrap_or_else(|e| e.into_inner());
                    continue;
                }
                let now = now_ms();
                let interval = if inner.retry_soon {
                    1_000.min(self.renew_interval())
                } else {
                    self.renew_interval()
                };
                let next_due = inner.last_renew_ms.saturating_add(interval);
                if inner.renew_in_flight || now < next_due {
                    let wait = if now < next_due {
                        (next_due - now).min(500).max(10)
                    } else {
                        100
                    };
                    let _ = self
                        .wake_cv
                        .wait_timeout(inner, Duration::from_millis(wait))
                        .unwrap_or_else(|e| e.into_inner());
                    continue;
                }
                inner.renew_in_flight = true;
                Some((inner.lease.clone(), inner.etag.clone(), now))
            };
            let Some((lease, etag, started)) = action else {
                continue;
            };
            let outcome = {
                let _ops = self.ops_lock.lock().unwrap_or_else(|e| e.into_inner());
                let skip = {
                    let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                    inner.stop || inner.released || inner.fenced.is_some() || inner.uncertain
                };
                if skip {
                    None
                } else {
                    Some(renew_lease_once(
                        &*self.store,
                        &lease,
                        &etag,
                        self.ttl_ms,
                        started,
                    ))
                }
            };
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.renew_in_flight = false;
            inner.last_renew_ms = now_ms();
            if inner.stop || inner.released {
                continue;
            }
            match outcome {
                None => {}
                Some(Ok(RenewOutcome::Renewed { lease, etag })) => {
                    inner.lease = lease;
                    inner.etag = etag;
                    inner.renewals += 1;
                    inner.last_error = None;
                    inner.retry_soon = false;
                }
                Some(Ok(RenewOutcome::OwnerChanged { reason, .. })) => {
                    inner.fenced = Some(reason);
                }
                Some(Ok(RenewOutcome::Expired { .. })) => {
                    inner.fenced = Some("lease_expired".into());
                }
                Some(Ok(RenewOutcome::Missing)) => {
                    inner.fenced = Some("owner_missing".into());
                }
                Some(Err(e)) => {
                    // Retry transient renewal failures quickly so a short
                    // outage does not race past the local safety margin.
                    inner.failures += 1;
                    inner.last_error = Some(e.to_string());
                    inner.retry_soon = true;
                }
            }
        }
    }

    pub fn generation(&self) -> u64 {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .lease
            .generation
    }

    pub fn token(&self) -> String {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .lease
            .token
            .clone()
    }

    pub fn current_lease(&self) -> S3Lease {
        self.inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .lease
            .clone()
    }

    pub fn ttl_ms(&self) -> u64 {
        self.ttl_ms
    }

    /// Returns `Err((code, reason))` when publishing must stop.
    pub fn check_ready(&self, now: u64) -> Result<(), (String, String)> {
        let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if inner.released || inner.stop {
            return Err(("ERR_FENCED".into(), "lease_released".into()));
        }
        if let Some(reason) = &inner.fenced {
            return Err(("ERR_FENCED".into(), reason.clone()));
        }
        if inner.uncertain {
            return Err(("ERR_LEASE_UNCERTAIN".into(), "lease_uncertain".into()));
        }
        if inner.lease.expires_at_ms <= now {
            inner.uncertain = true;
            return Err(("ERR_LEASE_UNCERTAIN".into(), "lease_expired".into()));
        }
        let safety = self.ttl_ms / 3;
        if now.saturating_add(safety) >= inner.lease.expires_at_ms {
            inner.uncertain = true;
            return Err(("ERR_LEASE_UNCERTAIN".into(), "lease_uncertain".into()));
        }
        Ok(())
    }

    pub fn status(&self) -> LeaseStatus {
        let inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        LeaseStatus {
            generation: inner.lease.generation,
            expires_at_ms: inner.lease.expires_at_ms,
            ttl_ms: self.ttl_ms,
            uncertainty: if inner.uncertain {
                Some(inner.last_error.clone().unwrap_or_else(|| "lease_uncertain".into()))
            } else {
                None
            },
            fenced: inner.fenced.clone(),
            released: inner.released,
            renewals: inner.renewals,
            renew_failures: inner.failures,
            last_error: inner.last_error.clone(),
        }
    }

    pub fn release(&self) -> Result<(), String> {
        {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if inner.released {
                return Ok(());
            }
            inner.stop = true;
            self.wake_cv.notify_all();
        }
        let _ops = self.ops_lock.lock().unwrap_or_else(|e| e.into_inner());
        let lease = self
            .inner
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .lease
            .clone();
        let result = release_lease(&*self.store, &lease);
        if result.is_ok() {
            let mut inner = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            inner.released = true;
        }
        result
    }
}
