//! Line-delimited JSON control plane for the native publisher sidecar.
//!
//! Commands: status | flush | pause | resume | stop | drain
//! Transport: `tcp:host:port` (default `tcp:127.0.0.1:0`) or `unix:/path`
//! (supported on Unix targets). Every request gets one JSON line reply.
//! `stop` and `drain` reply only after the final WAL drain/flush and lease
//! release have completed.

use std::io::{BufRead, BufReader, Write};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use serde::Serialize;
use serde_json::{json, Value};

use crate::lease::release_lease;
use crate::publisher::{FlushOutcome, PublishError, Publisher};
use crate::time::now_ms;

#[derive(Debug, Clone)]
pub struct DrainRequest {
    pub started_ms: u64,
    pub deadline_ms: u64,
    pub quiet_ms: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct FinishRecord {
    pub flushed: u64,
    pub last: Option<FlushOutcome>,
    pub seq: u64,
    pub db_size: u64,
    pub page_size: u32,
    pub updated_at: String,
    pub fenced: bool,
    pub released: bool,
    pub final_flush_ok: bool,
    pub error: Option<Value>,
}

#[derive(Default)]
struct ControlState {
    stop_requested: bool,
    drain: Option<DrainRequest>,
    finish: Option<FinishRecord>,
}

pub struct Shared {
    pub publisher: Mutex<Publisher>,
    pub auto: bool,
    pub finish_timeout_ms: u64,
    state: Mutex<ControlState>,
    state_cv: Condvar,
    finish_lock: Mutex<()>,
    pending_replies: Mutex<u32>,
    reply_cv: Condvar,
}

/// Keeps the run loop alive until the control reply for `stop`/`drain` has
/// been written and flushed to the client.
pub struct FinalReplyGuard<'a> {
    shared: &'a Shared,
}

impl Drop for FinalReplyGuard<'_> {
    fn drop(&mut self) {
        let mut pending = self
            .shared
            .pending_replies
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *pending = pending.saturating_sub(1);
        self.shared.reply_cv.notify_all();
    }
}

impl Shared {
    pub fn new(publisher: Publisher, auto: bool) -> Arc<Self> {
        Self::new_with_finish_timeout(publisher, auto, 5_000)
    }

    /// `finish_timeout_ms` budgets the time after draining for the final
    /// flush/reply/lease-release tail.
    pub fn new_with_finish_timeout(
        publisher: Publisher,
        auto: bool,
        finish_timeout_ms: u64,
    ) -> Arc<Self> {
        Arc::new(Self {
            publisher: Mutex::new(publisher),
            auto,
            finish_timeout_ms: finish_timeout_ms.max(1),
            state: Mutex::new(ControlState::default()),
            state_cv: Condvar::new(),
            finish_lock: Mutex::new(()),
            pending_replies: Mutex::new(0),
            reply_cv: Condvar::new(),
        })
    }

    fn begin_final_reply(&self) -> FinalReplyGuard<'_> {
        let mut pending = self
            .pending_replies
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *pending += 1;
        FinalReplyGuard { shared: self }
    }

    /// Wait until every in-flight `stop`/`drain` reply has been sent.
    pub fn wait_for_final_replies(&self, timeout_ms: u64) -> bool {
        let pending = self
            .pending_replies
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (pending, _) = self
            .reply_cv
            .wait_timeout_while(pending, Duration::from_millis(timeout_ms.max(1)), |n| {
                *n > 0
            })
            .unwrap_or_else(|e| e.into_inner());
        *pending == 0
    }

    pub fn request_stop(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.stop_requested = true;
        self.state_cv.notify_all();
    }

    /// Wait up to `timeout_ms`; returns true when a stop was requested or the
    /// sidecar was already finalized.
    pub fn wait_for_stop(&self, timeout_ms: u64) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let (state, _) = self
            .state_cv
            .wait_timeout_while(state, Duration::from_millis(timeout_ms), |s| {
                !s.stop_requested && s.finish.is_none()
            })
            .unwrap_or_else(|e| e.into_inner());
        state.stop_requested || state.finish.is_some()
    }

    /// Sleep until notified (stop, drain start, finalize) or timeout.
    pub fn wait_for_wake(&self, timeout_ms: u64) {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let _ = self
            .state_cv
            .wait_timeout(state, Duration::from_millis(timeout_ms.max(1)))
            .unwrap_or_else(|e| e.into_inner());
    }

    pub fn is_stopping(&self) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.stop_requested || state.finish.is_some()
    }

    /// Keep the publisher running for at most `timeout_ms` while the app
    /// finishes writing. Ends early once the WAL looks closed (absent or
    /// empty) and has shown no activity for `quiet_ms`.
    pub fn start_drain(&self, now: u64, timeout_ms: u64, quiet_ms: u64) -> Result<DrainRequest, String> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(rec) = &state.finish {
            return Err(format!("sidecar already finalized at seq={}", rec.seq));
        }
        if state.stop_requested {
            return Err("sidecar is already stopping".into());
        }
        if let Some(active) = &state.drain {
            return Err(format!(
                "drain already active (deadline_ms={}, quiet_ms={})",
                active.deadline_ms, active.quiet_ms
            ));
        }
        let request = DrainRequest {
            started_ms: now,
            deadline_ms: now.saturating_add(timeout_ms.max(1)),
            quiet_ms: quiet_ms.max(1),
        };
        state.drain = Some(request.clone());
        self.state_cv.notify_all();
        Ok(request)
    }

    pub fn drain_request(&self) -> Option<DrainRequest> {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain
            .clone()
    }

    pub fn is_draining(&self) -> bool {
        self.state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain
            .is_some()
    }

    pub fn wait_finalized(&self, timeout_ms: u64) -> Option<FinishRecord> {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let (state, _) = self
            .state_cv
            .wait_timeout_while(state, Duration::from_millis(timeout_ms.max(1)), |s| {
                s.finish.is_none()
            })
            .unwrap_or_else(|e| e.into_inner());
        state.finish.clone()
    }

    /// Finalize exactly once: capture and flush every committed WAL frame,
    /// apply staged pages, then release the lease. The run loop and control
    /// threads may call this concurrently; only one performs the work.
    pub fn finalize(&self, now: u64) -> FinishRecord {
        let _finish_guard = self.finish_lock.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(record) = self
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .finish
            .clone()
        {
            return record;
        }
        let record = {
            let mut publisher = self
                .publisher
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let (flushed, last, error) = match publisher.drain_all_and_flush(now) {
                Ok(outcome) => (outcome.flushed, outcome.last, None),
                Err(e) => (0, None, Some(publish_error_json(&e))),
            };
            let released = match release_lease(&publisher.durable_dir, &publisher.lease) {
                Ok(()) => true,
                Err(message) => {
                    eprintln!(
                        "{}",
                        json!({"event": "release_failed", "message": message})
                    );
                    false
                }
            };
            if let Some(err) = &error {
                eprintln!(
                    "{}",
                    json!({"event": "final_flush_failed", "error": err})
                );
            }
            FinishRecord {
                flushed,
                last,
                seq: publisher.state.seq,
                db_size: publisher.state.db_size,
                page_size: publisher.state.page_size,
                updated_at: publisher.state.updated_at.clone(),
                fenced: publisher.fenced,
                released,
                final_flush_ok: error.is_none(),
                error,
            }
        };
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.finish = Some(record.clone());
        state.stop_requested = true;
        self.state_cv.notify_all();
        record
    }
}

fn publish_error_json(e: &PublishError) -> Value {
    let mut value = json!({
        "code": e.code,
        "message": e.message,
    });
    if let Some(reason) = &e.reason {
        value["reason"] = Value::String(reason.clone());
    }
    value
}

fn error_json(cmd: &str, e: &PublishError) -> String {
    let mut value = publish_error_json(e);
    value["ok"] = Value::Bool(false);
    value["cmd"] = Value::String(cmd.to_string());
    value.to_string()
}

fn bad_request(code: &str, message: &str) -> String {
    json!({"ok": false, "code": code, "message": message}).to_string()
}

fn finish_json(cmd: &str, record: &FinishRecord, now: u64) -> Value {
    let mut out = json!({
        "ok": true,
        "cmd": cmd,
        "flushed": record.flushed,
        "released": record.released,
        "final_flush_ok": record.final_flush_ok,
        "fenced": record.fenced,
        "state": {
            "seq": record.seq,
            "db_size": record.db_size,
            "page_size": record.page_size,
            "updated_at": record.updated_at,
        },
        "now_ms": now,
    });
    if let Some(last) = &record.last {
        out["last"] = json!(last);
    }
    if let Some(err) = &record.error {
        out["error"] = err.clone();
    }
    out
}

fn value_u64(value: &Value, keys: &[&str]) -> Option<u64> {
    keys.iter()
        .find_map(|key| value.get(*key).and_then(|v| v.as_u64()))
}

/// Handle one request line. Returns the single-line JSON reply, whether the
/// caller should request process stop after writing the reply, and an optional
/// guard that delays run-loop exit until the reply is flushed.
pub fn handle_command<'a>(
    shared: &'a Shared,
    line: &str,
    now: u64,
) -> (String, bool, Option<FinalReplyGuard<'a>>) {
    let value: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(e) => {
            return (
                bad_request("ERR_BAD_REQUEST", &format!("bad json: {}", e)),
                false,
                None,
            )
        }
    };
    let cmd = value
        .get("cmd")
        .or_else(|| value.get("command"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if cmd.is_empty() {
        return (bad_request("ERR_BAD_REQUEST", "missing cmd"), false, None);
    }
    match cmd.as_str() {
        "status" | "ping" => {
            let draining = shared.is_draining();
            let publisher = shared
                .publisher
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let mut out = json!({"ok": true, "cmd": cmd, "draining": draining});
            if let Value::Object(map) = publisher.status_json(now) {
                for (k, v) in map {
                    out[k] = v;
                }
            }
            (out.to_string(), false, None)
        }
        "flush" => {
            let mut publisher = shared
                .publisher
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            match publisher.drain_all_and_flush(now) {
                Ok(res) => {
                    let mut out = json!({
                        "ok": true,
                        "cmd": "flush",
                        "flushed": res.flushed,
                        "state": {
                            "seq": publisher.state.seq,
                            "db_size": publisher.state.db_size,
                            "page_size": publisher.state.page_size,
                            "updated_at": publisher.state.updated_at,
                        },
                        "counters": &publisher.counters,
                        "fenced": publisher.fenced,
                    });
                    if let Some(last) = res.last {
                        out["last"] = json!({
                            "seq": last.seq,
                            "pages": last.pages,
                            "patch_bytes": last.patch_bytes,
                            "apply_bytes": last.apply_bytes,
                            "state_bytes": last.state_bytes,
                            "pruned": last.pruned,
                        });
                    }
                    (out.to_string(), false, None)
                }
                Err(e) => (error_json("flush", &e), false, None),
            }
        }
        "pause" => {
            let mut publisher = shared
                .publisher
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            publisher.pause();
            (
                json!({"ok": true, "cmd": "pause", "paused": true, "state": state_value(&publisher)})
                    .to_string(),
                false,
                None,
            )
        }
        "resume" => {
            let mut publisher = shared
                .publisher
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            publisher.resume();
            (
                json!({"ok": true, "cmd": "resume", "paused": false, "state": state_value(&publisher)})
                    .to_string(),
                false,
                None,
            )
        }
        "stop" => {
            let reply_guard = shared.begin_final_reply();
            shared.request_stop();
            let record = shared.finalize(now);
            (
                finish_json("stop", &record, now).to_string(),
                true,
                Some(reply_guard),
            )
        }
        "drain" => {
            let timeout_ms = value_u64(&value, &["timeout_ms", "timeoutMs"])
                .unwrap_or(15_000)
                .max(1);
            let quiet_ms = value_u64(&value, &["quiet_ms", "quietMs"])
                .unwrap_or(1_000)
                .max(1);
            let reply_guard = shared.begin_final_reply();
            match shared.start_drain(now, timeout_ms, quiet_ms) {
                Err(message) => {
                    drop(reply_guard);
                    (bad_request("ERR_DRAIN", &message), false, None)
                }
                Ok(_) => match shared.wait_finalized(timeout_ms.saturating_add(shared.finish_timeout_ms)) {
                    Some(record) => {
                        let mut out = finish_json("drain", &record, now_ms());
                        out["timeout_ms"] = json!(timeout_ms);
                        out["quiet_ms"] = json!(quiet_ms);
                        out["finish_timeout_ms"] = json!(shared.finish_timeout_ms);
                        (out.to_string(), true, Some(reply_guard))
                    }
                    None => (
                        bad_request(
                            "ERR_DRAIN_TIMEOUT",
                            "drain did not finalize before the control timeout",
                        ),
                        false,
                        Some(reply_guard),
                    ),
                },
            }
        }
        other => (
            bad_request("ERR_BAD_COMMAND", &format!("unknown command: {}", other)),
            false,
            None,
        ),
    }
}

fn state_value(publisher: &Publisher) -> Value {
    json!({
        "seq": publisher.state.seq,
        "db_size": publisher.state.db_size,
        "page_size": publisher.state.page_size,
        "updated_at": publisher.state.updated_at,
    })
}

enum ControlAddr {
    Tcp(String),
    #[cfg(unix)]
    Unix(String),
}

fn parse_control_addr(spec: &str) -> Result<ControlAddr, String> {
    let spec = spec.trim();
    if let Some(rest) = spec.strip_prefix("tcp:") {
        return Ok(ControlAddr::Tcp(rest.to_string()));
    }
    #[cfg(unix)]
    if let Some(rest) = spec.strip_prefix("unix:") {
        if rest.is_empty() {
            return Err("unix control address needs a path".into());
        }
        return Ok(ControlAddr::Unix(rest.to_string()));
    }
    if spec.starts_with("unix:") {
        return Err("unix sockets are not supported on this platform".into());
    }
    // Bare host:port is treated as TCP.
    if spec.contains(':') {
        return Ok(ControlAddr::Tcp(spec.to_string()));
    }
    Err(format!(
        "unsupported control address '{}': use tcp:host:port or unix:/path",
        spec
    ))
}

fn handle_stream<R: BufRead, W: Write>(reader: &mut R, writer: &mut W, shared: &Arc<Shared>) {
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break,
            Ok(_) => {}
            Err(_) => break,
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let (reply, stop_after, reply_guard) = handle_command(shared, trimmed, now_ms());
        let written = writer.write_all(reply.as_bytes()).is_ok()
            && writer.write_all(b"\n").is_ok()
            && writer.flush().is_ok();
        // Release the run loop only after the reply reached the client.
        drop(reply_guard);
        if !written {
            break;
        }
        if stop_after {
            shared.request_stop();
            break;
        }
    }
}

/// Start the control listener in a background thread. Returns the bound
/// endpoint string (for example `tcp:127.0.0.1:41234` or `unix:/path`).
pub fn start_control_server(shared: &Arc<Shared>, spec: &str) -> Result<String, String> {
    match parse_control_addr(spec)? {
        ControlAddr::Tcp(addr) => {
            let listener = std::net::TcpListener::bind(&addr)
                .map_err(|e| format!("bind tcp:{}: {}", addr, e))?;
            let local = listener
                .local_addr()
                .map_err(|e| format!("tcp local_addr: {}", e))?;
            let endpoint = format!("tcp:{}", local);
            let shared = Arc::clone(shared);
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let stream = match stream {
                        Ok(s) => s,
                        Err(_) => continue,
                    };
                    let shared = Arc::clone(&shared);
                    std::thread::spawn(move || {
                        let Ok(writer) = stream.try_clone() else {
                            return;
                        };
                        let mut reader = BufReader::new(stream);
                        let mut writer = writer;
                        handle_stream(&mut reader, &mut writer, &shared);
                    });
                }
            });
            Ok(endpoint)
        }
        #[cfg(unix)]
        ControlAddr::Unix(path) => {
            use std::os::unix::net::UnixListener;
            let p = std::path::Path::new(&path);
            if p.exists() {
                let _ = std::fs::remove_file(p);
            }
            if let Some(parent) = p.parent() {
                if !parent.as_os_str().is_empty() {
                    std::fs::create_dir_all(parent)
                        .map_err(|e| format!("mkdir {}: {}", parent.display(), e))?;
                }
            }
            let listener =
                UnixListener::bind(p).map_err(|e| format!("bind unix:{}: {}", path, e))?;
            let endpoint = format!("unix:{}", path);
            let shared = Arc::clone(shared);
            std::thread::spawn(move || {
                for stream in listener.incoming() {
                    let stream = match stream {
                        Ok(s) => s,
                        Err(_) => continue,
                    };
                    let shared = Arc::clone(&shared);
                    std::thread::spawn(move || {
                        let Ok(writer) = stream.try_clone() else {
                            return;
                        };
                        let mut reader = BufReader::new(stream);
                        let mut writer = writer;
                        handle_stream(&mut reader, &mut writer, &shared);
                    });
                }
            });
            Ok(endpoint)
        }
    }
}
