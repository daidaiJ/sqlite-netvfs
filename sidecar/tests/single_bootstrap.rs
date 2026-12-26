mod common;

use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use common::{make_wal, page_bytes, write_file, TempDir, TEST_SALT};
use serde_json::Value;

const PS: u32 = 4096;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_netvfs-sidecar")
}

fn make_sqlite_db(page_count: u32, seed: u8) -> Vec<u8> {
    let mut out = Vec::with_capacity((page_count * PS) as usize);
    for pgno in 1..=page_count {
        let mut page = page_bytes(seed.wrapping_add(pgno as u8), PS as usize);
        if pgno == 1 {
            page[0..16].copy_from_slice(b"SQLite format 3\0");
            page[16..18].copy_from_slice(&(PS as u16).to_be_bytes());
        }
        out.extend_from_slice(&page);
    }
    out
}

struct Running {
    child: Child,
    control: String,
}

impl Running {
    fn ctl(&self, cmd: &str) -> Value {
        let addr = self.control.strip_prefix("tcp:").expect("tcp control");
        let mut stream = TcpStream::connect(addr).expect("connect control");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        stream
            .write_all(format!("{{\"cmd\":\"{}\"}}\n", cmd).as_bytes())
            .unwrap();
        stream.flush().unwrap();
        let mut reader = BufReader::new(stream);
        let mut reply = String::new();
        reader.read_line(&mut reply).expect("read reply");
        serde_json::from_str(reply.trim()).expect("json reply")
    }

    fn wait_exit(&mut self, timeout_ms: u64) -> bool {
        let deadline = Instant::now() + Duration::from_millis(timeout_ms);
        loop {
            if let Ok(Some(_)) = self.child.try_wait() {
                return true;
            }
            if Instant::now() >= deadline {
                return false;
            }
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn spawn_single(durable: &Path, wal_path: &Path, extra: &[&str]) -> Running {
    let mut cmd = Command::new(bin());
    cmd.args([
        "run",
        "--durable-dir",
        &durable.display().to_string(),
        "--wal-path",
        &wal_path.display().to_string(),
        "--control",
        "tcp:127.0.0.1:0",
        "--gate-listen",
        "127.0.0.1:0",
        "--tick-interval-ms",
        "10",
        "--flush-interval-ms",
        "10",
        "--ttl-ms",
        "60000",
        "--wait-lease-ms",
        "2000",
    ]);
    cmd.args(extra);
    let mut child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn sidecar");
    let stdout = child.stdout.take().expect("stdout");
    let (tx, rx) = mpsc::channel();
    thread::spawn(move || {
        for line in BufReader::new(stdout).lines().flatten() {
            if let Some(rest) = line.strip_prefix("control_listening ") {
                let _ = tx.send(rest.trim().to_string());
            }
        }
    });
    let control = match rx.recv_timeout(Duration::from_secs(10)) {
        Ok(control) => control,
        Err(_) => {
            let status = child.wait().ok();
            let mut err = String::new();
            if let Some(mut stderr) = child.stderr.take() {
                use std::io::Read;
                let _ = stderr.read_to_string(&mut err);
            }
            panic!("no control endpoint from sidecar (status={:?}): {}", status, err);
        }
    };
    Running { child, control }
}

fn wait_until<F: FnMut() -> bool>(label: &str, timeout_ms: u64, mut check: F) {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    loop {
        if check() {
            return;
        }
        if Instant::now() >= deadline {
            panic!("timed out waiting for {}", label);
        }
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn single_run_bootstraps_empty_durable_from_local_wal_db() {
    let dir = TempDir::new("single-bootstrap");
    let durable = dir.path.join("durable");
    let local = dir.path.join("hot").join("openclaw-agent.sqlite");
    let wal = PathBuf::from(format!("{}-wal", local.display()));
    fs::create_dir_all(&durable).unwrap();
    write_file(&local, &make_sqlite_db(4, 10));
    let frame = page_bytes(91, PS as usize);
    write_file(&wal, &make_wal(PS, TEST_SALT, &[(2, 4, frame.clone())]));
    assert!(!durable.join("state.json").exists());

    let mut sidecar = spawn_single(&durable, &wal, &[]);
    wait_until("single sidecar bootstrapped and synced", 5_000, || {
        let st = sidecar.ctl("status");
        st["state"]["seq"].as_u64().unwrap_or(0) >= 1
    });
    let st = sidecar.ctl("status");
    assert_eq!(st["db_count"], 1);
    assert_eq!(st["gate_open"], true);
    let state: Value =
        serde_json::from_str(&fs::read_to_string(durable.join("state.json")).unwrap()).unwrap();
    assert!(state["seq"].as_u64().unwrap() >= 1);
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    let off = ((2 - 1) * PS) as usize;
    assert_eq!(&snapshot[off..off + PS as usize], &frame[..]);
    assert!(durable.join("patches").is_dir());
    assert!(durable.join("policy.json").is_file());

    let stop = sidecar.ctl("stop");
    assert_eq!(stop["ok"], true);
    assert_eq!(stop["released"], true);
    assert_eq!(stop["final_flush_ok"], true);
    assert!(sidecar.wait_exit(5_000));
    assert!(!durable.join("owner.json").exists());
}

#[test]
fn single_run_without_local_db_fails_without_leasing_durable() {
    let dir = TempDir::new("single-bootstrap-missing");
    let durable = dir.path.join("durable");
    let missing = dir.path.join("hot").join("missing.sqlite");
    let wal = PathBuf::from(format!("{}-wal", missing.display()));
    fs::create_dir_all(&durable).unwrap();

    let out = Command::new(bin())
        .args([
            "run",
            "--durable-dir",
            &durable.display().to_string(),
            "--wal-path",
            &wal.display().to_string(),
            "--control",
            "tcp:127.0.0.1:0",
            "--ttl-ms",
            "60000",
        ])
        .output()
        .expect("run sidecar");
    assert!(!out.status.success());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        stderr.contains("is not initialized") && stderr.contains("seed durable first"),
        "stderr={}",
        stderr
    );
    let leases = durable.join("leases");
    let stray: Vec<_> = fs::read_dir(&leases)
        .map(|rd| rd.flatten().map(|e| e.path()).collect())
        .unwrap_or_default();
    assert!(stray.is_empty(), "stray lease files: {:?}", stray);
    assert!(!durable.join("owner.json").exists());
    assert!(!durable.join("state.json").exists());
    assert!(!durable.join("snapshot.db").exists());
}

#[test]
fn single_run_supports_explicit_local_db_override() {
    let dir = TempDir::new("single-bootstrap-override");
    let durable = dir.path.join("durable");
    let local = dir.path.join("db").join("real.sqlite");
    let wal = dir.path.join("db").join("custom.wal");
    fs::create_dir_all(&durable).unwrap();
    write_file(&local, &make_sqlite_db(4, 20));
    let frame = page_bytes(92, PS as usize);
    write_file(&wal, &make_wal(PS, TEST_SALT, &[(3, 4, frame.clone())]));
    let local_arg = format!("--local-db={}", local.display());

    let mut sidecar = spawn_single(&durable, &wal, &[&local_arg]);
    wait_until("explicit local-db bootstrap synced", 5_000, || {
        let st = sidecar.ctl("status");
        st["state"]["seq"].as_u64().unwrap_or(0) >= 1
    });
    let snapshot = fs::read(durable.join("snapshot.db")).unwrap();
    let off = ((3 - 1) * PS) as usize;
    assert_eq!(&snapshot[off..off + PS as usize], &frame[..]);
    let stop = sidecar.ctl("stop");
    assert_eq!(stop["released"], true);
    assert!(sidecar.wait_exit(5_000));
}
