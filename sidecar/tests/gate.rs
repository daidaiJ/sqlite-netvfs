mod common;

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use common::{
    init_durable, make_publisher, make_wal, page_bytes, real_now_ms, write_file, TempDir, TEST_SALT,
};
use netvfs_sidecar::control::{handle_command, start_control_server, start_gate_http, Shared};
use netvfs_sidecar::format::PublisherPolicy;
use serde_json::Value;

const PS: u32 = 4096;

fn setup(label: &str, timeout_ms: u64) -> (TempDir, Arc<Shared>, std::path::PathBuf) {
    let dir = TempDir::new(label);
    let durable = dir.path.join("durable");
    let pages: Vec<Vec<u8>> = (1..=4).map(|i| page_bytes(i as u8, PS as usize)).collect();
    init_durable(&durable, PS, &pages);
    let wal = dir.path.join("hot.db-wal");
    let publisher = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        60_000,
        real_now_ms(),
    );
    let shared = Shared::new_single_with_timeout(publisher, false, 5_000, timeout_ms);
    (dir, shared, wal)
}

fn cmd_json(shared: &Shared, cmd: &str, now: u64) -> Value {
    let line = format!("{{\"cmd\":\"{}\"}}", cmd);
    let (reply, _, _) = handle_command(shared, &line, now);
    serde_json::from_str(&reply).expect("json reply")
}

fn http_get(endpoint: &str, path: &str) -> (u16, Value) {
    let addr = endpoint.strip_prefix("http://").unwrap_or(endpoint);
    let mut stream = TcpStream::connect(addr).expect("connect gate http");
    stream
        .set_read_timeout(Some(Duration::from_secs(3)))
        .unwrap();
    let request = format!(
        "GET {} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
        path
    );
    stream.write_all(request.as_bytes()).unwrap();
    let mut raw = String::new();
    stream.read_to_string(&mut raw).unwrap();
    let status = raw
        .lines()
        .next()
        .and_then(|line| line.split_whitespace().nth(1))
        .and_then(|code| code.parse::<u16>().ok())
        .unwrap_or(0);
    let body = raw.split_once("\r\n\r\n").map(|(_, b)| b).unwrap_or("");
    let value: Value = serde_json::from_str(body).unwrap_or(Value::Null);
    (status, value)
}

#[test]
fn gate_is_open_when_no_database_or_no_writes_exist() {
    let now = real_now_ms();
    let empty = Shared::new_multi(vec![], false, 5_000, 100);
    let gate = cmd_json(&empty, "gate", now);
    assert_eq!(gate["gate_open"], true);
    assert_eq!(gate["gate"]["reason"], "ok");
    assert_eq!(gate["gate"]["pending_bytes"], 0);

    let (_dir, shared, _wal) = setup("gate-no-writes", 100);
    let ping = cmd_json(&shared, "ping", now);
    assert_eq!(ping["ok"], true);
    assert_eq!(ping["gate_open"], true);
    let gate = cmd_json(&shared, "gate", now + 5_000);
    assert_eq!(gate["gate_open"], true);
    assert_eq!(gate["gate"]["reason"], "ok");
}

#[test]
fn gate_closes_after_window_on_unread_wal_and_reopens_after_flush() {
    let (_dir, shared, wal) = setup("gate-wal-window", 1_000);
    let t0 = real_now_ms();
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(2, 4, page_bytes(20, PS as usize))]),
    );

    let before = cmd_json(&shared, "gate", t0);
    assert_eq!(before["gate_open"], true);
    assert_eq!(before["gate"]["reason"], "pending");
    assert!(before["pending_bytes"].as_u64().unwrap() > 0);

    let inside = cmd_json(&shared, "gate", t0 + 500);
    assert_eq!(inside["gate_open"], true);
    assert_eq!(inside["gate"]["reason"], "pending");

    let expired = cmd_json(&shared, "gate", t0 + 1_000);
    assert_eq!(expired["gate_open"], false);
    assert_eq!(expired["gate"]["reason"], "sync_stalled");
    assert_eq!(expired["gate"]["databases"][0]["reason"], "sync_stalled");

    let flush = cmd_json(&shared, "flush", t0 + 1_100);
    assert_eq!(flush["ok"], true);
    assert_eq!(flush["flushed"], 1);
    let after = cmd_json(&shared, "gate", t0 + 1_100);
    assert_eq!(after["gate_open"], true);
    assert_eq!(after["gate"]["reason"], "ok");
    assert_eq!(after["gate"]["pending_bytes"], 0);
}

#[test]
fn gate_counts_staged_pages_when_publication_stalls() {
    let dir = TempDir::new("gate-staged");
    let durable = dir.path.join("durable");
    let pages: Vec<Vec<u8>> = (1..=4).map(|i| page_bytes(i as u8, PS as usize)).collect();
    init_durable(&durable, PS, &pages);
    let wal = dir.path.join("hot.db-wal");
    let now = real_now_ms();
    let mut publisher = make_publisher(&durable, &wal, PublisherPolicy::default(), 60_000, now);
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(2, 4, page_bytes(21, PS as usize))]),
    );
    // Capture into staged pages without flushing: WAL is fully read but the
    // patch/snapshot publication has not happened.
    assert!(publisher.capture_once(now).unwrap());
    assert!(publisher.staged_estimated_bytes() > 0);
    assert_eq!(publisher.pending_wal_bytes(), 0);
    let shared = Shared::new_single_with_timeout(publisher, false, 5_000, 500);

    let first = cmd_json(&shared, "gate", now);
    assert_eq!(first["gate_open"], true);
    assert_eq!(first["gate"]["reason"], "pending");
    assert_eq!(first["gate"]["wal_unread_bytes"], 0);
    assert!(first["gate"]["staged_bytes"].as_u64().unwrap() > 0);

    let expired = cmd_json(&shared, "gate", now + 500);
    assert_eq!(expired["gate_open"], false);
    assert_eq!(expired["gate"]["reason"], "sync_stalled");

    let flush = cmd_json(&shared, "flush", now + 600);
    assert_eq!(flush["ok"], true);
    assert_eq!(flush["flushed"], 1);
    assert_eq!(cmd_json(&shared, "gate", now + 600)["gate_open"], true);
}

#[test]
fn gate_aggregates_pending_across_multiple_databases() {
    let dir = TempDir::new("gate-multi");
    let now = real_now_ms();
    let pages: Vec<Vec<u8>> = (1..=4).map(|i| page_bytes(i as u8, PS as usize)).collect();
    let mut publishers = Vec::new();
    let mut wals = Vec::new();
    for id in ["main", "subagent-1"] {
        let durable = dir.path.join(format!("durable-{}", id));
        init_durable(&durable, PS, &pages);
        let wal = dir.path.join(format!("{}.db-wal", id));
        let publisher = make_publisher(&durable, &wal, PublisherPolicy::default(), 60_000, now);
        publishers.push((id.to_string(), publisher));
        wals.push(wal);
    }
    let shared = Shared::new_multi(publishers, false, 5_000, 300);
    write_file(
        &wals[1],
        &make_wal(PS, TEST_SALT, &[(3, 4, page_bytes(31, PS as usize))]),
    );

    let first = cmd_json(&shared, "gate", now);
    assert_eq!(first["gate_open"], true);
    assert_eq!(first["gate"]["pending_bytes"].as_u64().unwrap() > 0, true);
    assert_eq!(first["gate"]["databases"][0]["reason"], "ok");
    assert_eq!(first["gate"]["databases"][1]["reason"], "pending");

    let expired = cmd_json(&shared, "gate", now + 300);
    assert_eq!(expired["gate_open"], false);
    assert_eq!(expired["gate"]["reason"], "sync_stalled");
    assert_eq!(expired["gate"]["databases"][0]["reason"], "ok");
    assert_eq!(expired["gate"]["databases"][1]["reason"], "sync_stalled");

    let flush = cmd_json(&shared, "flush", now + 350);
    assert_eq!(flush["ok"], true);
    assert_eq!(flush["flushed"], 1);
    let after = cmd_json(&shared, "gate", now + 350);
    assert_eq!(after["gate_open"], true);
    assert_eq!(after["gate"]["reason"], "ok");
}

#[test]
fn gate_ignores_stale_wal_tail_and_detects_reused_frame_slots() {
    let dir = TempDir::new("gate-stale-tail");
    let durable = dir.path.join("durable");
    let pages: Vec<Vec<u8>> = (1..=4).map(|i| page_bytes(i as u8, PS as usize)).collect();
    init_durable(&durable, PS, &pages);
    let wal = dir.path.join("hot.db-wal");
    let now = real_now_ms();
    let publisher = make_publisher(&durable, &wal, PublisherPolicy::default(), 60_000, now);

    // SQLite reused a large WAL file after a passive/restart checkpoint: the
    // current generation has one committed frame followed by stale frames
    // from the previous generation.
    let current = [3u8; 8];
    let stale = [4u8; 8];
    let mut wal_bytes = make_wal(PS, current, &[(2, 4, page_bytes(50, PS as usize))]);
    let stale_part = make_wal(
        PS,
        stale,
        &[
            (2, 4, page_bytes(51, PS as usize)),
            (3, 4, page_bytes(52, PS as usize)),
        ],
    );
    let stale_tail = &stale_part[32..];
    wal_bytes.extend_from_slice(stale_tail);
    write_file(&wal, &wal_bytes);

    let shared = Shared::new_single_with_timeout(publisher, false, 5_000, 500);
    let first = cmd_json(&shared, "gate", now);
    assert_eq!(first["gate_open"], true);
    assert_eq!(first["gate"]["reason"], "pending");
    assert!(first["gate"]["pending_bytes"].as_u64().unwrap() > 0);

    let flush = cmd_json(&shared, "flush", now + 50);
    assert_eq!(flush["ok"], true);
    assert_eq!(flush["flushed"], 1);

    // The stale tail remains on disk but is not unread WAL data; the gate
    // must stay open past the stall window.
    let after = cmd_json(&shared, "gate", now + 2_000);
    assert_eq!(after["gate_open"], true);
    assert_eq!(after["gate"]["reason"], "ok");
    assert_eq!(after["gate"]["pending_bytes"], 0);
    assert_eq!(after["gate"]["wal_unread_bytes"], 0);

    // SQLite then overwrites the first stale frame slot with a new frame of
    // the current generation. The gate must detect it and close after window.
    let mut next = make_wal(
        PS,
        current,
        &[
            (2, 4, page_bytes(50, PS as usize)),
            (3, 4, page_bytes(53, PS as usize)),
        ],
    );
    next.extend_from_slice(&stale_tail[(24 + PS as usize)..]);
    assert_eq!(next.len(), wal_bytes.len());
    write_file(&wal, &next);

    let pending = cmd_json(&shared, "gate", now + 2_100);
    assert_eq!(pending["gate_open"], true);
    assert_eq!(pending["gate"]["reason"], "pending");
    assert!(pending["gate"]["pending_bytes"].as_u64().unwrap() > 0);

    let expired = cmd_json(&shared, "gate", now + 2_600);
    assert_eq!(expired["gate_open"], false);
    assert_eq!(expired["gate"]["reason"], "sync_stalled");

    let flush = cmd_json(&shared, "flush", now + 2_700);
    assert_eq!(flush["ok"], true);
    assert_eq!(flush["flushed"], 1);
    let reopened = cmd_json(&shared, "gate", now + 2_700);
    assert_eq!(reopened["gate_open"], true);
    assert_eq!(reopened["gate"]["reason"], "ok");
    assert_eq!(reopened["gate"]["pending_bytes"], 0);
}

#[test]
fn gate_closes_on_fence() {
    let (dir, shared, wal) = setup("gate-fenced", 1_000);
    let t0 = real_now_ms();
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(2, 4, page_bytes(22, PS as usize))]),
    );
    fs::remove_file(dir.path.join("durable").join("owner.json")).unwrap();
    let flush = cmd_json(&shared, "flush", t0);
    assert_eq!(flush["ok"], false);
    assert_eq!(flush["code"], "ERR_FENCED");

    let gate = cmd_json(&shared, "gate", t0);
    assert_eq!(gate["gate_open"], false);
    assert_eq!(gate["gate"]["reason"], "fenced");
    assert_eq!(gate["fenced"], true);
}

#[test]
fn stalled_capture_keeps_ping_and_live_responsive_and_ready_tracks_gate() {
    let (_dir, shared, wal) = setup("gate-stalled", 400);
    let control = start_control_server(&shared, "tcp:127.0.0.1:0").unwrap();
    let gate_http = start_gate_http(&shared, "127.0.0.1:0").unwrap();

    // Establish a captured WAL generation so the cursor sits at the end of a
    // full frame. A replacement WAL of the same length with a new salt must
    // still be detected as pending while capture is stalled.
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(2, 4, page_bytes(23, PS as usize))]),
    );
    let flush = cmd_json(&shared, "flush", real_now_ms());
    assert_eq!(flush["ok"], true);
    assert_eq!(flush["flushed"], 1);
    let cursor_after_flush = fs::metadata(&wal).unwrap().len();
    assert_eq!(cursor_after_flush, 32 + 24 + PS as u64);

    let (locked_tx, locked_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let holder = {
        let shared = Arc::clone(&shared);
        thread::spawn(move || {
            let _guard = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
            locked_tx.send(()).unwrap();
            let _ = release_rx.recv_timeout(Duration::from_secs(10));
        })
    };
    locked_rx.recv_timeout(Duration::from_secs(2)).unwrap();

    write_file(
        &wal,
        &make_wal(PS, [9u8; 8], &[(3, 4, page_bytes(24, PS as usize))]),
    );
    assert_eq!(fs::metadata(&wal).unwrap().len(), cursor_after_flush);

    // ping (control TCP), /live, and /ready must all answer without waiting
    // for the stalled publisher lock.
    let started = Instant::now();
    let mut stream = TcpStream::connect(control.strip_prefix("tcp:").unwrap()).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_millis(500)))
        .unwrap();
    stream.write_all(b"{\"cmd\":\"ping\"}\n").unwrap();
    stream.flush().unwrap();
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    reader.read_line(&mut line).unwrap();
    assert!(started.elapsed() < Duration::from_millis(300));
    let ping: Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(ping["ok"], true);
    assert_eq!(ping["gate_open"], true);
    assert!(ping["gate"]["pending_bytes"].as_u64().unwrap() > 0);
    assert_eq!(ping["gate"]["databases"][0]["id"], "main");

    let (live_status, _) = http_get(&gate_http, "/live");
    assert_eq!(live_status, 200);
    let (ready_status, ready_body) = http_get(&gate_http, "/ready");
    assert_eq!(ready_status, 200);
    assert_eq!(ready_body["gate"]["reason"], "pending");

    thread::sleep(Duration::from_millis(550));
    let started = Instant::now();
    let (live_status, _) = http_get(&gate_http, "/live");
    assert_eq!(live_status, 200);
    assert!(started.elapsed() < Duration::from_millis(300));
    let (ready_status, ready_body) = http_get(&gate_http, "/ready");
    assert_eq!(ready_status, 503);
    assert_eq!(ready_body["ready"], false);
    assert_eq!(ready_body["gate"]["reason"], "sync_stalled");

    let started = Instant::now();
    let ping = cmd_json(&shared, "ping", real_now_ms());
    assert!(started.elapsed() < Duration::from_millis(300));
    assert_eq!(ping["ok"], true);
    assert_eq!(ping["gate_open"], false);
    assert_eq!(ping["gate"]["reason"], "sync_stalled");

    release_tx.send(()).unwrap();
    holder.join().unwrap();
}
