//! Line-delimited JSON control plane for the native publisher sidecar.
//!
//! Commands: status | flush | pause | resume | stop
//! Transport: `tcp:host:port` (default `tcp:127.0.0.1:0`) or `unix:/path`
//! (supported on Unix targets). Every request gets one JSON line reply.

use std::io::{BufRead, BufReader, Write};
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use serde_json::{json, Value};

use crate::publisher::{PublishError, Publisher};
use crate::time::now_ms;

pub struct Shared {
    pub publisher: Mutex<Publisher>,
    pub auto: bool,
    stop_requested: Mutex<bool>,
    stop_cv: Condvar,
}

impl Shared {
    pub fn new(publisher: Publisher, auto: bool) -> Arc<Self> {
        Arc::new(Self {
            publisher: Mutex::new(publisher),
            auto,
            stop_requested: Mutex::new(false),
            stop_cv: Condvar::new(),
        })
    }

    pub fn request_stop(&self) {
        let mut guard = self
            .stop_requested
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *guard = true;
        self.stop_cv.notify_all();
    }

    /// Wait up to `timeout_ms`; returns true when a stop was requested.
    pub fn wait_for_stop(&self, timeout_ms: u64) -> bool {
        let guard = self
            .stop_requested
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let (guard, _) = self
            .stop_cv
            .wait_timeout_while(guard, Duration::from_millis(timeout_ms), |s| !*s)
            .unwrap_or_else(|e| e.into_inner());
        *guard
    }
}

fn error_json(cmd: &str, e: &PublishError) -> String {
    let mut value = json!({
        "ok": false,
        "cmd": cmd,
        "code": e.code,
        "message": e.message,
    });
    if let Some(reason) = &e.reason {
        value["reason"] = Value::String(reason.clone());
    }
    value.to_string()
}

fn bad_request(code: &str, message: &str) -> String {
    json!({"ok": false, "code": code, "message": message}).to_string()
}

/// Handle one request line. Returns the single-line JSON reply and whether the
/// caller should request process stop after writing the reply.
pub fn handle_command(shared: &Shared, line: &str, now: u64) -> (String, bool) {
    let value: Value = match serde_json::from_str(line) {
        Ok(v) => v,
        Err(e) => return (bad_request("ERR_BAD_REQUEST", &format!("bad json: {}", e)), false),
    };
    let cmd = value
        .get("cmd")
        .or_else(|| value.get("command"))
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if cmd.is_empty() {
        return (bad_request("ERR_BAD_REQUEST", "missing cmd"), false);
    }
    let mut publisher = shared
        .publisher
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    match cmd.as_str() {
        "status" | "ping" => {
            let mut out = json!({"ok": true, "cmd": cmd});
            if let Value::Object(map) = publisher.status_json(now) {
                for (k, v) in map {
                    out[k] = v;
                }
            }
            (out.to_string(), false)
        }
        "flush" => match publisher.drain_all_and_flush(now) {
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
                (out.to_string(), false)
            }
            Err(e) => (error_json("flush", &e), false),
        },
        "pause" => {
            publisher.pause();
            (
                json!({"ok": true, "cmd": "pause", "paused": true, "state": state_value(&publisher)})
                    .to_string(),
                false,
            )
        }
        "resume" => {
            publisher.resume();
            (
                json!({"ok": true, "cmd": "resume", "paused": false, "state": state_value(&publisher)})
                    .to_string(),
                false,
            )
        }
        "stop" => (json!({"ok": true, "cmd": "stop"}).to_string(), true),
        other => (
            bad_request("ERR_BAD_COMMAND", &format!("unknown command: {}", other)),
            false,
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
        let (reply, stop_after) = handle_command(shared, trimmed, now_ms());
        if writer.write_all(reply.as_bytes()).is_err()
            || writer.write_all(b"\n").is_err()
            || writer.flush().is_err()
        {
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
