#![cfg(unix)]

mod common;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::path::PathBuf;

use common::{
    init_durable, make_publisher, make_wal, page_bytes, real_now_ms, write_file, TempDir, TEST_SALT,
};
use netvfs_sidecar::control::{start_control_server, Shared};
use netvfs_sidecar::format::{patch_file_name, PublisherPolicy};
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
    reader: BufReader<UnixStream>,
    writer: UnixStream,
}

impl Client {
    fn connect(path: &str) -> Self {
        let stream = UnixStream::connect(path).expect("connect unix control");
        let writer = stream.try_clone().expect("clone unix stream");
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
fn control_unix_socket_lifecycle() {
    let (dir, durable, wal) = setup("ctl-unix");
    let publisher = make_publisher(
        &durable,
        &wal,
        PublisherPolicy::default(),
        10_000,
        real_now_ms(),
    );
    let shared = Shared::new(publisher, false);
    let sock = dir.path.join("control.sock");
    // A stale file at the socket path is replaced on startup.
    fs::write(&sock, "stale").unwrap();
    let spec = format!("unix:{}", sock.display());
    let endpoint = start_control_server(&shared, &spec).expect("start unix control");
    assert_eq!(endpoint, spec);
    assert!(sock.exists());

    let mut c = Client::connect(&sock.to_string_lossy());
    let st = c.cmd("status");
    assert_eq!(st["ok"], true);
    assert_eq!(st["state"]["seq"], 0);
    assert_eq!(st["paused"], false);

    write_file(
        &wal,
        &make_wal(PS, TEST_SALT, &[(1, 4, page_bytes(90, PS as usize))]),
    );
    let flush = c.cmd("flush");
    assert_eq!(flush["ok"], true);
    assert_eq!(flush["flushed"], 1);
    assert_eq!(flush["state"]["seq"], 1);
    assert!(durable.join("patches").join(patch_file_name(1)).exists());

    assert_eq!(c.cmd("pause")["paused"], true);
    assert_eq!(c.cmd("resume")["paused"], false);

    let stop = c.cmd("stop");
    assert_eq!(stop["ok"], true);
    assert!(shared.wait_for_stop(200));
}

#[test]
fn control_unix_rejects_unsupported_tcp_prefix() {
    // Sanity: bad specs fail cleanly rather than panicking.
    let dir = TempDir::new("ctl-unix-badspec");
    let publisher = {
        let durable = dir.path.join("durable");
        let pages: Vec<Vec<u8>> = (1..=2).map(|i| page_bytes(i as u8, PS as usize)).collect();
        init_durable(&durable, PS, &pages);
        let wal = dir.path.join("hot.db-wal");
        make_publisher(
            &durable,
            &wal,
            PublisherPolicy::default(),
            10_000,
            real_now_ms(),
        )
    };
    let shared = Shared::new(publisher, false);
    let err = start_control_server(&shared, "unix:").unwrap_err();
    assert!(err.contains("needs a path"), "unexpected: {}", err);
}
