#![cfg(unix)]

mod common;

use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use common::{init_durable, make_wal, page_bytes, TempDir, TEST_SALT};
use netvfs_sidecar::format::read_state;
use serde_json::{json, Value};

const PS: u32 = 4096;
const FRAME: usize = 24 + PS as usize;

extern "C" {
    fn kill(pid: i32, sig: i32) -> i32;
}

const SIGTERM: i32 = 15;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_netvfs-sidecar")
}

fn sqlite_page(seed: u8) -> Vec<u8> {
    let mut page = page_bytes(seed, PS as usize);
    if seed == 1 {
        page[..16].copy_from_slice(b"SQLite format 3\0");
    }
    page
}

fn setup(label: &str) -> (TempDir, PathBuf, PathBuf) {
    let dir = TempDir::new(label);
    let durable = dir.path.join("durable");
    let pages: Vec<Vec<u8>> = (1..=4).map(sqlite_page).collect();
    init_durable(&durable, PS, &pages);
    let wal = dir.path.join("hot.db-wal");
    (dir, durable, wal)
}

struct Client {
    reader: BufReader<UnixStream>,
    writer: UnixStream,
}

impl Client {
    fn connect(sock: &Path) -> Self {
        let stream = UnixStream::connect(sock).expect("connect control");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .expect("set read timeout");
        stream
            .set_write_timeout(Some(Duration::from_secs(10)))
            .expect("set write timeout");
        let writer = stream.try_clone().expect("clone stream");
        Self {
            reader: BufReader::new(stream),
            writer,
        }
    }

    fn send(&mut self, request: &Value) -> Value {
        let line = request.to_string();
        self.writer.write_all(line.as_bytes()).unwrap();
        self.writer.write_all(b"\n").unwrap();
        self.writer.flush().unwrap();
        let mut buf = String::new();
        let n = self.reader.read_line(&mut buf).expect("read reply");
        assert!(n > 0, "control connection closed without a reply");
        serde_json::from_str(buf.trim()).expect("control reply json")
    }

    fn cmd(&mut self, cmd: &str) -> Value {
        self.send(&json!({ "cmd": cmd }))
    }
}

struct Sidecar {
    child: Child,
    sock: PathBuf,
}

impl Sidecar {
    fn client(&self) -> Client {
        Client::connect(&self.sock)
    }

    fn sigterm(&self) {
        let rc = unsafe { kill(self.child.id() as i32, SIGTERM) };
        assert_eq!(rc, 0, "kill(SIGTERM) failed");
    }

    fn wait_exit(&mut self, timeout: Duration) -> (i32, String) {
        let deadline = Instant::now() + timeout;
        loop {
            match self.child.try_wait().expect("try_wait") {
                Some(status) => {
                    let mut stderr = String::new();
                    if let Some(mut pipe) = self.child.stderr.take() {
                        let _ = pipe.read_to_string(&mut stderr);
                    }
                    return (status.code().unwrap_or(-1), stderr);
                }
                None if Instant::now() >= deadline => {
                    let _ = self.child.kill();
                    let _ = self.child.wait();
                    panic!("sidecar did not exit within {:?}", timeout);
                }
                None => thread::sleep(Duration::from_millis(10)),
            }
        }
    }
}

impl Drop for Sidecar {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn start_sidecar(durable: &Path, wal: &Path, sock: &Path, extra: &[&str]) -> Sidecar {
    let mut args: Vec<String> = vec![
        "run".into(),
        "--durable-dir".into(),
        durable.display().to_string(),
        "--wal-path".into(),
        wal.display().to_string(),
        "--control".into(),
        format!("unix:{}", sock.display()),
        "--ttl-ms".into(),
        "10000".into(),
    ];
    args.extend(extra.iter().map(|s| s.to_string()));
    let child = Command::new(bin())
        .args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn sidecar");
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if sock.exists() && UnixStream::connect(sock).is_ok() {
            break;
        }
        if Instant::now() >= deadline {
            panic!("sidecar did not listen on {}", sock.display());
        }
        thread::sleep(Duration::from_millis(10));
    }
    Sidecar {
        child,
        sock: sock.to_path_buf(),
    }
}

fn wait_for_seq(durable: &Path, min_seq: u64, timeout: Duration) -> u64 {
    let deadline = Instant::now() + timeout;
    loop {
        let seq = read_state(&durable.join("state.json"))
            .map(|s| s.seq)
            .unwrap_or(0);
        if seq >= min_seq {
            return seq;
        }
        if Instant::now() >= deadline {
            panic!("state.json seq did not reach {} (last {})", min_seq, seq);
        }
        thread::sleep(Duration::from_millis(5));
    }
}

fn append_wal(path: &Path, bytes: &[u8]) {
    let mut file = OpenOptions::new()
        .append(true)
        .open(path)
        .expect("open wal");
    file.write_all(bytes).expect("append wal");
    file.sync_all().expect("sync wal");
}

fn truncate_wal(path: &Path) {
    OpenOptions::new()
        .write(true)
        .truncate(true)
        .open(path)
        .expect("truncate wal");
}

fn page_at(snapshot: &[u8], pgno: usize) -> &[u8] {
    let start = (pgno - 1) * PS as usize;
    &snapshot[start..start + PS as usize]
}

fn assert_no_owner(durable: &Path) {
    assert!(
        !durable.join("owner.json").exists(),
        "owner.json should be released"
    );
}

#[test]
fn ctl_stop_flushes_pending_wal_and_releases_lease() {
    let (_dir, durable, wal) = setup("shutdown-stop");
    let sock = _dir.path.join("ctl.sock");
    let p2 = page_bytes(22, PS as usize);
    let p3 = page_bytes(23, PS as usize);
    let p4 = page_bytes(24, PS as usize);
    let frames = make_wal(
        PS,
        TEST_SALT,
        &[(2, 0, p2.clone()), (3, 4, p3.clone()), (4, 5, p4.clone())],
    );
    let mut sidecar = start_sidecar(
        &durable,
        &wal,
        &sock,
        &[
            "--no-auto",
            "--tick-interval-ms=10",
            "--flush-interval-ms=10",
        ],
    );
    // Pending WAL frames exist before stop and auto publishing is disabled;
    // only the stop path can publish them.
    fs::write(&wal, &frames).expect("write wal");

    let reply = sidecar.client().cmd("stop");
    assert_eq!(reply["ok"], true, "reply={reply}");
    assert_eq!(reply["cmd"], "stop");
    assert_eq!(reply["final_flush_ok"], true, "reply={reply}");
    assert_eq!(reply["released"], true, "reply={reply}");
    assert!(reply["flushed"].as_u64().unwrap() >= 1, "reply={reply}");
    assert_eq!(reply["state"]["seq"], 1, "reply={reply}");
    assert_eq!(reply["state"]["db_size"], 5 * PS as u64);

    let (code, stderr) = sidecar.wait_exit(Duration::from_secs(5));
    assert_eq!(code, 0, "stderr={stderr}");
    assert!(stderr.contains("\"event\":\"stopped\""), "stderr={stderr}");
    assert!(
        stderr.contains("\"final_flush_ok\":true"),
        "stderr={stderr}"
    );
    assert_no_owner(&durable);

    let state = read_state(&durable.join("state.json")).unwrap();
    assert_eq!(state.seq, 1);
    assert_eq!(state.db_size, 5 * PS as u64);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(snapshot.len(), 5 * PS as usize);
    assert_eq!(page_at(&snapshot, 1), sqlite_page(1).as_slice());
    assert_eq!(page_at(&snapshot, 2), p2.as_slice());
    assert_eq!(page_at(&snapshot, 3), p3.as_slice());
    assert_eq!(page_at(&snapshot, 4), p4.as_slice());

    // The durable snapshot restores cleanly once the lease is released.
    let restored = _dir.path.join("restored.db");
    let out = Command::new(bin())
        .args([
            "restore",
            "--durable-dir",
            &durable.display().to_string(),
            "--target",
            &restored.display().to_string(),
            "--no-recover",
        ])
        .output()
        .expect("run restore");
    assert!(
        out.status.success(),
        "restore stderr={:?}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(fs::read(&restored).unwrap(), snapshot);
    assert!(!PathBuf::from(format!("{}-wal", restored.display())).exists());
}

#[test]
fn sigterm_finalizes_staged_wal_and_releases_lease() {
    let (_dir, durable, wal) = setup("shutdown-sigterm");
    let sock = _dir.path.join("ctl.sock");
    let p2 = page_bytes(32, PS as usize);
    let p3 = page_bytes(33, PS as usize);
    let frames = make_wal(PS, TEST_SALT, &[(2, 4, p2.clone()), (3, 4, p3.clone())]);
    let mut sidecar = start_sidecar(
        &durable,
        &wal,
        &sock,
        &[
            "--no-auto",
            "--tick-interval-ms=10",
            "--flush-interval-ms=10",
        ],
    );
    fs::write(&wal, &frames).expect("write wal");

    sidecar.sigterm();
    let (code, stderr) = sidecar.wait_exit(Duration::from_secs(5));
    assert_eq!(code, 0, "stderr={stderr}");
    assert!(stderr.contains("\"event\":\"signal\""), "stderr={stderr}");
    assert!(stderr.contains("\"event\":\"stopped\""), "stderr={stderr}");
    assert!(
        stderr.contains("\"final_flush_ok\":true"),
        "stderr={stderr}"
    );
    assert_no_owner(&durable);

    let state = read_state(&durable.join("state.json")).unwrap();
    assert_eq!(state.seq, 1);
    assert_eq!(state.db_size, 4 * PS as u64);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(page_at(&snapshot, 2), p2.as_slice());
    assert_eq!(page_at(&snapshot, 3), p3.as_slice());
}

#[test]
fn sigterm_with_drain_timeout_publishes_writes_after_signal() {
    let (_dir, durable, wal) = setup("shutdown-drain-signal");
    let sock = _dir.path.join("ctl.sock");
    let a2 = page_bytes(41, PS as usize);
    let a3 = page_bytes(42, PS as usize);
    let b4 = page_bytes(43, PS as usize);
    let c2 = page_bytes(44, PS as usize);
    // commit 1: pages 2,3 -> db_size 4 pages; commit 2: page 4 -> 5 pages;
    // commit 3: page 2 -> 5 pages.
    let full = make_wal(
        PS,
        TEST_SALT,
        &[
            (2, 0, a2.clone()),
            (3, 4, a3.clone()),
            (4, 5, b4.clone()),
            (2, 5, c2.clone()),
        ],
    );
    let end1 = 32 + 2 * FRAME;
    let end2 = end1 + FRAME;
    let end3 = end2 + FRAME;
    assert_eq!(full.len(), end3);

    let mut sidecar = start_sidecar(
        &durable,
        &wal,
        &sock,
        &[
            "--tick-interval-ms=10",
            "--flush-interval-ms=10",
            "--drain-timeout-ms=5000",
            "--drain-quiet-ms=250",
        ],
    );
    fs::write(&wal, &full[..end1]).expect("write wal commit 1");
    wait_for_seq(&durable, 1, Duration::from_secs(3));

    // The sidecar receives SIGTERM while the app is still shutting down.
    sidecar.sigterm();
    append_wal(&wal, &full[end1..end2]);
    wait_for_seq(&durable, 2, Duration::from_secs(3));
    append_wal(&wal, &full[end2..end3]);
    wait_for_seq(&durable, 3, Duration::from_secs(3));

    // App clean close truncates the WAL to zero; the drain then goes quiet.
    truncate_wal(&wal);
    let (code, stderr) = sidecar.wait_exit(Duration::from_secs(5));
    assert_eq!(code, 0, "stderr={stderr}");
    assert!(stderr.contains("\"event\":\"signal\""), "stderr={stderr}");
    assert!(
        stderr.contains("\"event\":\"drain_complete\""),
        "stderr={stderr}"
    );
    assert!(stderr.contains("\"reason\":\"quiet\""), "stderr={stderr}");
    assert_no_owner(&durable);

    let state = read_state(&durable.join("state.json")).unwrap();
    assert_eq!(state.seq, 3);
    assert_eq!(state.db_size, 5 * PS as u64);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(snapshot.len(), 5 * PS as usize);
    assert_eq!(page_at(&snapshot, 2), c2.as_slice());
    assert_eq!(page_at(&snapshot, 3), a3.as_slice());
    assert_eq!(page_at(&snapshot, 4), b4.as_slice());
}

#[test]
fn ctl_drain_keeps_publishing_until_quiet_and_releases_lease() {
    let (_dir, durable, wal) = setup("shutdown-drain-ctl");
    let sock = _dir.path.join("ctl.sock");
    let a2 = page_bytes(51, PS as usize);
    let a3 = page_bytes(52, PS as usize);
    let full = make_wal(PS, TEST_SALT, &[(2, 4, a2.clone()), (3, 4, a3.clone())]);
    let end1 = 32 + FRAME;
    assert_eq!(full.len(), end1 + FRAME);

    let mut sidecar = start_sidecar(
        &durable,
        &wal,
        &sock,
        &[
            "--tick-interval-ms=10",
            "--flush-interval-ms=10",
            "--finish-timeout-ms=1234",
        ],
    );
    fs::write(&wal, &full[..end1]).expect("write wal commit 1");
    wait_for_seq(&durable, 1, Duration::from_secs(3));

    let drain_sock = sock.clone();
    let drain = thread::spawn(move || {
        let mut client = Client::connect(&drain_sock);
        client.send(&json!({
            "cmd": "drain",
            "timeout_ms": 5000,
            "quiet_ms": 300,
        }))
    });

    let mut client = sidecar.client();
    let deadline = Instant::now() + Duration::from_secs(2);
    loop {
        let status = client.cmd("status");
        if status["draining"] == true {
            break;
        }
        assert!(Instant::now() < deadline, "drain never became active");
        thread::sleep(Duration::from_millis(5));
    }

    // Writes that arrive while draining must still be published.
    append_wal(&wal, &full[end1..]);
    wait_for_seq(&durable, 2, Duration::from_secs(3));
    truncate_wal(&wal);

    let reply = drain.join().expect("drain client thread");
    assert_eq!(reply["ok"], true, "reply={reply}");
    assert_eq!(reply["cmd"], "drain");
    assert_eq!(reply["final_flush_ok"], true, "reply={reply}");
    assert_eq!(reply["released"], true, "reply={reply}");
    assert_eq!(reply["state"]["seq"], 2, "reply={reply}");
    assert_eq!(reply["timeout_ms"], 5000);
    assert_eq!(reply["quiet_ms"], 300);
    assert_eq!(reply["finish_timeout_ms"], 1234);

    let (code, stderr) = sidecar.wait_exit(Duration::from_secs(5));
    assert_eq!(code, 0, "stderr={stderr}");
    assert!(
        stderr.contains("\"event\":\"drain_complete\""),
        "stderr={stderr}"
    );
    assert_no_owner(&durable);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(page_at(&snapshot, 2), a2.as_slice());
    assert_eq!(page_at(&snapshot, 3), a3.as_slice());
}

#[test]
fn ctl_drain_timeout_finalizes_while_wal_stays_nonempty() {
    let (_dir, durable, wal) = setup("shutdown-drain-timeout");
    let sock = _dir.path.join("ctl.sock");
    let p2 = page_bytes(61, PS as usize);
    let frames = make_wal(PS, TEST_SALT, &[(2, 4, p2.clone())]);
    let mut sidecar = start_sidecar(
        &durable,
        &wal,
        &sock,
        &["--tick-interval-ms=10", "--flush-interval-ms=10"],
    );
    fs::write(&wal, &frames).expect("write wal");
    wait_for_seq(&durable, 1, Duration::from_secs(3));

    let started = Instant::now();
    let reply = sidecar.client().send(&json!({
        "cmd": "drain",
        "timeout_ms": 300,
        "quiet_ms": 60000,
    }));
    let elapsed = started.elapsed();
    assert_eq!(reply["ok"], true, "reply={reply}");
    assert_eq!(reply["final_flush_ok"], true, "reply={reply}");
    assert_eq!(reply["released"], true, "reply={reply}");
    assert_eq!(reply["state"]["seq"], 1);
    assert!(
        elapsed >= Duration::from_millis(250),
        "drain returned before its timeout: {:?}",
        elapsed
    );
    assert!(
        elapsed < Duration::from_secs(3),
        "drain exceeded its timeout: {:?}",
        elapsed
    );

    let (code, stderr) = sidecar.wait_exit(Duration::from_secs(5));
    assert_eq!(code, 0, "stderr={stderr}");
    assert!(stderr.contains("\"reason\":\"timeout\""), "stderr={stderr}");
    assert_no_owner(&durable);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    assert_eq!(page_at(&snapshot, 2), p2.as_slice());
}
