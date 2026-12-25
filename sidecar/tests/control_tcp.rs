mod common;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::Instant;

use common::{
    init_durable, make_publisher, make_wal, page_bytes, real_now_ms, write_file, TempDir, TEST_SALT,
};
use netvfs_sidecar::control::{start_control_server, Shared};
use netvfs_sidecar::format::{patch_file_name, read_state, PublisherPolicy};
use serde_json::{json, Value};

const PS: u32 = 4096;

fn setup(label: &str) -> (TempDir, PathBuf, PathBuf) {
    let dir = TempDir::new(label);
    let durable = dir.path.join("durable");
    let pages: Vec<Vec<u8>> = (1..=4).map(|i| page_bytes(i as u8, PS as usize)).collect();
    init_durable(&durable, PS, &pages);
    let wal = dir.path.join("hot.db-wal");
    (dir, durable, wal)
}

struct Client {
    reader: BufReader<TcpStream>,
    writer: TcpStream,
}

impl Client {
    fn connect(endpoint: &str) -> Self {
        let addr = endpoint.strip_prefix("tcp:").expect("tcp endpoint");
        let stream = TcpStream::connect(addr).expect("connect control");
        let writer = stream.try_clone().expect("clone stream");
        Self {
            reader: BufReader::new(stream),
            writer,
        }
    }

    fn send(&mut self, line: &str) -> Value {
        self.writer.write_all(line.as_bytes()).unwrap();
        self.writer.write_all(b"\n").unwrap();
        self.writer.flush().unwrap();
        let mut buf = String::new();
        let n = self.reader.read_line(&mut buf).expect("read reply");
        assert!(n > 0, "control connection closed without reply");
        serde_json::from_str(buf.trim()).expect("reply json")
    }

    fn cmd(&mut self, cmd: &str) -> Value {
        self.send(&json!({ "cmd": cmd }).to_string())
    }
}

#[test]
fn control_tcp_lifecycle_status_flush_pause_resume_stop() {
    let (_dir, durable, wal) = setup("ctl-tcp");
    let publisher = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        real_now_ms(),
    );
    let shared = Shared::new(publisher, false);
    let endpoint = start_control_server(&shared, "tcp:127.0.0.1:0").expect("start control");
    assert!(
        endpoint.starts_with("tcp:127.0.0.1:"),
        "endpoint={}",
        endpoint
    );

    let mut c = Client::connect(&endpoint);
    let st = c.cmd("status");
    assert_eq!(st["ok"], true);
    assert_eq!(st["cmd"], "status");
    assert_eq!(st["state"]["seq"], 0);
    assert_eq!(st["state"]["page_size"], PS);
    assert_eq!(st["fenced"], false);
    assert_eq!(st["paused"], false);
    assert_eq!(st["staged_pages"], 0);
    assert_eq!(st["policy"]["max_delta_pages"], 256);
    assert_eq!(st["policy"]["max_delta_bytes"], 1_048_576);
    assert_eq!(st["policy"]["delta_flush_interval_ms"], 100);
    assert_eq!(st["lease"]["epoch"], 1);
    assert_eq!(st["counters"]["patches_written"], 0);

    let ping = c.cmd("ping");
    assert_eq!(ping["ok"], true);
    assert_eq!(ping["cmd"], "ping");

    // Flush with nothing pending is a clean no-op.
    let f0 = c.cmd("flush");
    assert_eq!(f0["ok"], true);
    assert_eq!(f0["flushed"], 0);
    assert!(f0.get("last").is_none());

    // Malformed requests get structured errors and keep the connection open.
    let bad = c.send("{oops");
    assert_eq!(bad["ok"], false);
    assert_eq!(bad["code"], "ERR_BAD_REQUEST");
    let missing = c.send("{}");
    assert_eq!(missing["ok"], false);
    assert_eq!(missing["code"], "ERR_BAD_REQUEST");
    let unknown = c.cmd("bogus");
    assert_eq!(unknown["ok"], false);
    assert_eq!(unknown["code"], "ERR_BAD_COMMAND");

    // Write a committed WAL frame and flush it.
    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(2, 4, page_bytes(20, PS as usize))]),
    );
    let f1 = c.cmd("flush");
    assert_eq!(f1["ok"], true);
    assert_eq!(f1["flushed"], 1);
    assert_eq!(f1["state"]["seq"], 1);
    assert_eq!(f1["last"]["seq"], 1);
    assert_eq!(f1["last"]["pages"], 1);
    assert_eq!(f1["counters"]["patches_written"], 1);
    assert_eq!(read_state(&durable.join("state.json")).unwrap().seq, 1);
    assert!(durable.join("patches").join(patch_file_name(1)).exists());

    // A second connection observes the same shared state.
    let mut c2 = Client::connect(&endpoint);
    assert_eq!(c2.cmd("status")["state"]["seq"], 1);
    assert_eq!(c2.cmd("status")["counters"]["patches_written"], 1);

    // Pause/resume are reflected in status.
    assert_eq!(c.cmd("pause")["paused"], true);
    assert_eq!(c.cmd("status")["paused"], true);
    assert_eq!(c.cmd("resume")["paused"], false);
    assert_eq!(c.cmd("status")["paused"], false);

    // Resume resets WAL state, so a new WAL generation is captured from its header.
    write_file(
        &wal,
        &make_wal(PS, [7u8; 8], &[(3, 4, page_bytes(30, PS as usize))]),
    );
    let f2 = c.cmd("flush");
    assert_eq!(f2["ok"], true);
    assert_eq!(f2["flushed"], 1);
    assert_eq!(f2["state"]["seq"], 2);
    assert!(durable.join("patches").join(patch_file_name(2)).exists());

    // Losing the owner fences the flush and surfaces in status.
    fs::remove_file(durable.join("owner.json")).unwrap();
    let fenced = c.cmd("flush");
    assert_eq!(fenced["ok"], false);
    assert_eq!(fenced["code"], "ERR_FENCED");
    assert_eq!(fenced["reason"], "owner_missing");
    let st2 = c.cmd("status");
    assert_eq!(st2["fenced"], true);
    assert_eq!(st2["fenced_reason"], "owner_missing");

    // Stop finalizes through the fenced publisher: the lease is released but
    // the final flush reports the fence error instead of hanging.
    let stop = c.cmd("stop");
    assert_eq!(stop["ok"], true);
    assert_eq!(stop["cmd"], "stop");
    assert_eq!(stop["final_flush_ok"], false);
    assert_eq!(stop["error"]["code"], "ERR_FENCED");
    assert_eq!(stop["error"]["reason"], "owner_missing");
    assert_eq!(stop["released"], true);
    assert!(shared.wait_for_stop(200));
    assert!(shared.wait_for_stop(10));
}

#[test]
fn control_tcp_stop_wakes_waiting_main_loop() {
    let (_dir, durable, wal) = setup("ctl-wake");
    let publisher = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        real_now_ms(),
    );
    let shared = Shared::new(publisher, false);
    let endpoint = start_control_server(&shared, "tcp:127.0.0.1:0").unwrap();
    let waiter = {
        let shared = std::sync::Arc::clone(&shared);
        std::thread::spawn(move || {
            let t0 = Instant::now();
            let stopped = shared.wait_for_stop(5000);
            (stopped, t0.elapsed())
        })
    };
    std::thread::sleep(std::time::Duration::from_millis(60));
    let mut c = Client::connect(&endpoint);
    assert_eq!(c.cmd("stop")["ok"], true);
    let (stopped, elapsed) = waiter.join().unwrap();
    assert!(stopped);
    assert!(
        elapsed < std::time::Duration::from_millis(2000),
        "{:?}",
        elapsed
    );
}
