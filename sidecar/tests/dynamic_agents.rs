mod common;

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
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

fn agent_db_path(agents_root: &Path, id: &str) -> PathBuf {
    agents_root
        .join(id)
        .join("agent")
        .join("openclaw-agent.sqlite")
}

fn write_db_with_wal(
    local: &Path,
    page_count: u32,
    frame_page: u32,
    seed: u8,
) -> (PathBuf, Vec<u8>) {
    let db = make_sqlite_db(page_count, seed);
    write_file(local, &db);
    let wal = PathBuf::from(format!("{}-wal", local.display()));
    let frame = page_bytes(seed.wrapping_add(40), PS as usize);
    let wal_bytes = make_wal(PS, TEST_SALT, &[(frame_page, page_count, frame.clone())]);
    write_file(&wal, &wal_bytes);
    (wal, frame)
}

fn write_agent_db(
    agents_root: &Path,
    id: &str,
    page_count: u32,
    frame_page: u32,
    seed: u8,
) -> (PathBuf, PathBuf, Vec<u8>) {
    let local = agent_db_path(agents_root, id);
    let (wal, frame) = write_db_with_wal(&local, page_count, frame_page, seed);
    (local, wal, frame)
}

struct Sidecar {
    child: Child,
    control: String,
    gate: String,
    stderr: std::sync::Arc<std::sync::Mutex<String>>,
}

impl Sidecar {
    fn spawn(agents_root: &Path, durable_root: &Path, timeout_ms: u64) -> Self {
        Self::spawn_with_extra(agents_root, durable_root, timeout_ms, &[])
    }

    fn spawn_with_extra(
        agents_root: &Path,
        durable_root: &Path,
        timeout_ms: u64,
        extra: &[&str],
    ) -> Self {
        let mut cmd = Command::new(bin());
        cmd.args([
            "run",
            "--agents-root",
            &agents_root.display().to_string(),
            "--durable-root",
            &durable_root.display().to_string(),
            "--control",
            "tcp:127.0.0.1:0",
            "--gate-listen",
            "127.0.0.1:0",
            "--tick-interval-ms",
            "10",
            "--discover-interval-ms",
            "20",
            "--flush-interval-ms",
            "10",
            "--ttl-ms",
            "60000",
            "--wait-lease-ms",
            "2000",
            "--sync-stall-timeout-ms",
            &timeout_ms.to_string(),
        ]);
        cmd.args(extra);
        let mut child = cmd
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn sidecar");
        let stdout = child.stdout.take().expect("stdout");
        let stderr = child.stderr.take().expect("stderr");
        let stderr_buf = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let stderr_sink = std::sync::Arc::clone(&stderr_buf);
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().flatten() {
                let mut guard = stderr_sink.lock().unwrap_or_else(|e| e.into_inner());
                guard.push_str(&line);
                guard.push('\n');
            }
        });
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().flatten() {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        let mut control = None;
        let mut gate = None;
        let deadline = Instant::now() + Duration::from_secs(10);
        while (control.is_none() || gate.is_none()) && Instant::now() < deadline {
            match rx.recv_timeout(Duration::from_millis(200)) {
                Ok(line) => {
                    if let Some(rest) = line.strip_prefix("control_listening ") {
                        control = Some(rest.trim().to_string());
                    }
                    if let Some(rest) = line.strip_prefix("gate_listening ") {
                        gate = Some(rest.trim().to_string());
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if let Ok(Some(status)) = child.try_wait() {
                        let err = stderr_buf.lock().unwrap().clone();
                        panic!("sidecar exited early with {:?}: {}", status, err);
                    }
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
        let control = control.unwrap_or_else(|| {
            let err = stderr_buf.lock().unwrap().clone();
            panic!("no control endpoint from sidecar; stderr={}", err)
        });
        let gate = gate.unwrap_or_else(|| {
            let err = stderr_buf.lock().unwrap().clone();
            panic!("no gate endpoint from sidecar; stderr={}", err)
        });
        Self {
            child,
            control,
            gate,
            stderr: stderr_buf,
        }
    }

    fn ctl(&self, cmd: &str) -> Value {
        let addr = self.control.strip_prefix("tcp:").expect("tcp control");
        let mut stream = TcpStream::connect(addr).expect("connect control");
        stream
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let line = format!("{{\"cmd\":\"{}\"}}\n", cmd);
        stream.write_all(line.as_bytes()).unwrap();
        stream.flush().unwrap();
        let mut reader = BufReader::new(stream);
        let mut reply = String::new();
        reader.read_line(&mut reply).expect("read control reply");
        serde_json::from_str(reply.trim()).unwrap_or_else(|e| {
            panic!(
                "bad control reply {}: {}; stderr={}",
                reply,
                e,
                self.stderr.lock().unwrap()
            )
        })
    }

    fn http(&self, path: &str) -> (u16, Value) {
        let addr = self.gate.strip_prefix("http://").unwrap_or(&self.gate);
        let mut stream = TcpStream::connect(addr).expect("connect gate");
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
        let value = serde_json::from_str(body).unwrap_or(Value::Null);
        (status, value)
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

impl Drop for Sidecar {
    fn drop(&mut self) {
        if let Ok(None) = self.child.try_wait() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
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

fn db_state<'a>(status: &'a Value, id: &str) -> Option<&'a Value> {
    status
        .get("databases")
        .and_then(|dbs| dbs.as_array())
        .and_then(|dbs| dbs.iter().find(|db| db["id"] == id))
}

#[test]
fn multi_agent_mode_discovers_dynamic_subagent_dbs_and_restores_missing_local() {
    let dir = TempDir::new("multi-agents");
    let agents_root = dir.path.join("agents");
    let durable_root = dir.path.join("durable");
    fs::create_dir_all(&agents_root).unwrap();
    fs::create_dir_all(&durable_root).unwrap();

    let mut sidecar = Sidecar::spawn(&agents_root, &durable_root, 1_000);

    // Scenario: no database created yet. Gate is ready and no false pending.
    let status = sidecar.ctl("status");
    assert_eq!(status["ok"], true);
    assert_eq!(status["db_count"], 0);
    assert_eq!(status["gate_open"], true);
    assert_eq!(status["gate"]["reason"], "ok");
    let (ready_status, ready_body) = sidecar.http("/ready");
    assert_eq!(ready_status, 200);
    assert_eq!(ready_body["ready"], true);
    let (live_status, _) = sidecar.http("/live");
    assert_eq!(live_status, 200);

    // Dynamic main agent DB appears after sidecar startup.
    let (_main_db, _main_wal, main_frame) = write_agent_db(&agents_root, "main", 4, 2, 10);
    wait_until("main agent DB synced", 5_000, || {
        let st = sidecar.ctl("status");
        db_state(&st, "main")
            .map(|db| db["state"]["seq"].as_u64().unwrap_or(0) >= 1)
            .unwrap_or(false)
    });
    let main_state: Value = serde_json::from_str(
        &fs::read_to_string(durable_root.join("main").join("state.json")).unwrap(),
    )
    .unwrap();
    assert!(main_state["seq"].as_u64().unwrap() >= 1);
    let snapshot = fs::read(durable_root.join("main").join("snapshot.db")).unwrap();
    let off = ((2 - 1) * PS) as usize;
    assert_eq!(&snapshot[off..off + PS as usize], &main_frame[..]);
    assert!(durable_root.join("main").join("patches").is_dir());
    assert_eq!(sidecar.http("/ready").0, 200);

    // Scenario: no new writes for longer than the stall window stays ready.
    thread::sleep(Duration::from_millis(1_200));
    let (ready_status, ready_body) = sidecar.http("/ready");
    assert_eq!(ready_status, 200);
    assert_eq!(ready_body["gate"]["reason"], "ok");

    // OpenClaw creates per-agent codex-home databases at gateway startup,
    // before any openclaw-agent.sqlite exists. Nested DBs must be discovered
    // recursively and stored under durable_root/.dbs/<relative path>.
    let helper_local = agents_root
        .join("helper")
        .join("agent")
        .join("codex-home")
        .join("state_5.sqlite");
    let (_helper_wal, helper_frame) = write_db_with_wal(&helper_local, 4, 2, 30);
    let helper_id = "helper/agent/codex-home/state_5.sqlite";
    wait_until("nested helper codex-home DB synced", 5_000, || {
        let st = sidecar.ctl("status");
        db_state(&st, helper_id)
            .map(|db| db["state"]["seq"].as_u64().unwrap_or(0) >= 1)
            .unwrap_or(false)
    });
    let helper_durable = durable_root
        .join(".dbs")
        .join("helper")
        .join("agent")
        .join("codex-home")
        .join("state_5.sqlite");
    let helper_state: Value =
        serde_json::from_str(&fs::read_to_string(helper_durable.join("state.json")).unwrap())
            .unwrap();
    assert!(helper_state["seq"].as_u64().unwrap() >= 1);
    let helper_snapshot = fs::read(helper_durable.join("snapshot.db")).unwrap();
    let off = ((2 - 1) * PS) as usize;
    assert_eq!(&helper_snapshot[off..off + PS as usize], &helper_frame[..]);
    assert!(!agent_db_path(&agents_root, "helper").exists());

    // A subagent dynamically creates its own per-agent DB after startup.
    let (_sub_db, _sub_wal, sub_frame) = write_agent_db(&agents_root, "subagent-abc", 4, 3, 20);
    wait_until("subagent agent DB synced", 5_000, || {
        let st = sidecar.ctl("status");
        db_state(&st, "subagent-abc")
            .map(|db| db["state"]["seq"].as_u64().unwrap_or(0) >= 1)
            .unwrap_or(false)
    });
    let status = sidecar.ctl("status");
    assert_eq!(status["db_count"], 3);
    assert_eq!(status["gate_open"], true);
    let sub_state: Value = serde_json::from_str(
        &fs::read_to_string(durable_root.join("subagent-abc").join("state.json")).unwrap(),
    )
    .unwrap();
    assert!(sub_state["seq"].as_u64().unwrap() >= 1);
    let snapshot = fs::read(durable_root.join("subagent-abc").join("snapshot.db")).unwrap();
    let off = ((3 - 1) * PS) as usize;
    assert_eq!(&snapshot[off..off + PS as usize], &sub_frame[..]);
    let (ready_status, ready_body) = sidecar.http("/ready");
    assert_eq!(ready_status, 200);
    assert_eq!(ready_body["gate"]["pending_bytes"], 0);
    assert_eq!(sidecar.ctl("ping")["gate_open"], true);

    // Stop releases both leases and reports per-database final records.
    let stop = sidecar.ctl("stop");
    assert_eq!(stop["ok"], true);
    assert_eq!(stop["released"], true);
    assert_eq!(stop["final_flush_ok"], true);
    assert_eq!(stop["databases"].as_array().unwrap().len(), 3);
    assert!(sidecar.wait_exit(5_000));
    assert!(!durable_root.join("main").join("owner.json").exists());
    assert!(!durable_root
        .join("subagent-abc")
        .join("owner.json")
        .exists());
    assert!(!helper_durable.join("owner.json").exists());

    // Restart with an empty hot directory: all durable agent DBs are restored
    // before readiness, including the dynamically created nested subagent DB.
    fs::remove_dir_all(&agents_root).unwrap();
    fs::create_dir_all(&agents_root).unwrap();
    let mut sidecar = Sidecar::spawn(&agents_root, &durable_root, 1_000);
    let status = sidecar.ctl("status");
    assert_eq!(status["db_count"], 3);
    assert_eq!(status["gate_open"], true);
    assert!(agent_db_path(&agents_root, "main").is_file());
    assert!(agent_db_path(&agents_root, "subagent-abc").is_file());
    assert!(helper_local.is_file());
    assert!(!Path::new(&format!(
        "{}-wal",
        agent_db_path(&agents_root, "main").display()
    ))
    .exists());
    assert!(!Path::new(&format!("{}-wal", helper_local.display())).exists());
    let restored_main = fs::read(durable_root.join("main").join("snapshot.db")).unwrap();
    let local_main = fs::read(agent_db_path(&agents_root, "main")).unwrap();
    assert_eq!(restored_main, local_main);
    let restored_helper = fs::read(helper_durable.join("snapshot.db")).unwrap();
    let local_helper = fs::read(&helper_local).unwrap();
    assert_eq!(restored_helper, local_helper);
    assert_eq!(sidecar.http("/ready").0, 200);
    let stop = sidecar.ctl("stop");
    assert_eq!(stop["released"], true);
    assert!(sidecar.wait_exit(5_000));
}

#[test]
fn nested_codex_home_dbs_only_gate_stall_and_restore() {
    let dir = TempDir::new("nested-codex");
    let agents_root = dir.path.join("agents");
    let durable_root = dir.path.join("durable");
    fs::create_dir_all(&agents_root).unwrap();
    fs::create_dir_all(&durable_root).unwrap();

    let mut sidecar = Sidecar::spawn(&agents_root, &durable_root, 400);

    // Real OpenClaw layout: gateway startup creates codex-home SQLite files
    // for main and a helper subagent, with no openclaw-agent.sqlite yet.
    let dbs = [
        ("main", "state_5.sqlite", 4u32, 2u32, 10u8),
        ("main", "logs_2.sqlite", 4, 3, 11),
        ("helper", "state_5.sqlite", 4, 2, 20),
        ("helper", "logs_2.sqlite", 4, 4, 21),
    ];
    let mut frames: Vec<(String, PathBuf, u32, Vec<u8>)> = Vec::new();
    for (agent, file, pages, frame_page, seed) in dbs {
        let rel = format!("{}/agent/codex-home/{}", agent, file);
        let local = agents_root.join(&rel);
        let (_wal, frame) = write_db_with_wal(&local, pages, frame_page, seed);
        frames.push((rel, local, frame_page, frame));
    }
    wait_until("all nested codex-home DBs synced", 8_000, || {
        let st = sidecar.ctl("status");
        frames.iter().all(|(id, _, _, _)| {
            db_state(&st, id)
                .map(|db| db["state"]["seq"].as_u64().unwrap_or(0) >= 1)
                .unwrap_or(false)
        })
    });
    let status = sidecar.ctl("status");
    assert_eq!(status["db_count"], 4);
    assert_eq!(status["gate_open"], true);
    for (id, _, frame_page, frame) in &frames {
        let snapshot = fs::read(durable_root.join(".dbs").join(id).join("snapshot.db")).unwrap();
        let off = ((*frame_page - 1) * PS) as usize;
        assert_eq!(&snapshot[off..off + PS as usize], &frame[..]);
    }
    assert!(sidecar.ctl("status")["databases"]
        .as_array()
        .unwrap()
        .iter()
        .all(|db| db["id"].as_str().unwrap().contains("/codex-home/")));

    // Idle longer than the stall window keeps the gate open.
    thread::sleep(Duration::from_millis(650));
    let (ready_status, ready_body) = sidecar.http("/ready");
    assert_eq!(ready_status, 200);
    assert_eq!(ready_body["gate"]["reason"], "ok");

    // Capture is paused: an incremental write to one nested DB is detected as
    // pending, the gate closes after the window, and ping/live stay responsive.
    let pause = sidecar.ctl("pause");
    assert_eq!(pause["ok"], true);
    let target_id = "helper/agent/codex-home/logs_2.sqlite";
    let target_local = agents_root.join(target_id);
    let target_wal = PathBuf::from(format!("{}-wal", target_local.display()));
    let new_frame = page_bytes(77, PS as usize);
    write_file(
        &target_wal,
        &make_wal(PS, [9u8; 8], &[(3, 4, new_frame.clone())]),
    );
    wait_until("gate closes on paused nested DB write", 5_000, || {
        sidecar.http("/ready").0 == 503
    });
    let (ready_status, ready_body) = sidecar.http("/ready");
    assert_eq!(ready_status, 503);
    assert_eq!(ready_body["gate"]["reason"], "sync_stalled");
    let stalled_db = ready_body["gate"]["databases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|db| db["id"] == target_id)
        .unwrap();
    assert_eq!(stalled_db["reason"], "sync_stalled");
    assert_eq!(stalled_db["paused"], true);
    assert!(stalled_db["pending_bytes"].as_u64().unwrap() > 0);
    let (live_status, _) = sidecar.http("/live");
    assert_eq!(live_status, 200);
    let ping = sidecar.ctl("ping");
    assert_eq!(ping["ok"], true);
    assert_eq!(ping["gate_open"], false);
    assert_eq!(ping["gate"]["reason"], "sync_stalled");

    // Resuming capture drains the pending WAL and reopens the gate.
    let resume = sidecar.ctl("resume");
    assert_eq!(resume["ok"], true);
    wait_until("gate reopens after resume", 5_000, || {
        let (code, body) = sidecar.http("/ready");
        code == 200 && body["gate"]["reason"] == "ok"
    });
    let st = sidecar.ctl("status");
    assert_eq!(
        db_state(&st, target_id).unwrap()["state"]["seq"]
            .as_u64()
            .unwrap(),
        2
    );
    let snapshot = fs::read(
        durable_root
            .join(".dbs")
            .join(target_id)
            .join("snapshot.db"),
    )
    .unwrap();
    let off = ((3 - 1) * PS) as usize;
    assert_eq!(&snapshot[off..off + PS as usize], &new_frame[..]);
    assert_eq!(sidecar.http("/ready").0, 200);

    let stop = sidecar.ctl("stop");
    assert_eq!(stop["ok"], true);
    assert_eq!(stop["released"], true);
    assert_eq!(stop["databases"].as_array().unwrap().len(), 4);
    assert!(sidecar.wait_exit(5_000));

    // Restart with an empty hot dir restores every nested DB to its original
    // path and leaves no stale WAL next to the restored files.
    fs::remove_dir_all(&agents_root).unwrap();
    fs::create_dir_all(&agents_root).unwrap();
    let mut sidecar = Sidecar::spawn(&agents_root, &durable_root, 400);
    let status = sidecar.ctl("status");
    assert_eq!(status["db_count"], 4);
    assert_eq!(status["gate_open"], true);
    for (id, local, _, _) in &frames {
        assert!(local.is_file(), "missing restored {}", local.display());
        let durable = durable_root.join(".dbs").join(id).join("snapshot.db");
        assert_eq!(fs::read(&durable).unwrap(), fs::read(local).unwrap());
        let wal = PathBuf::from(format!("{}-wal", local.display()));
        assert!(!wal.exists());
    }
    let restored_target = fs::read(agents_root.join(target_id)).unwrap();
    let target_off = ((3 - 1) * PS) as usize;
    assert_eq!(
        &restored_target[target_off..target_off + PS as usize],
        &new_frame[..]
    );
    assert_eq!(sidecar.http("/ready").0, 200);
    let stop = sidecar.ctl("stop");
    assert_eq!(stop["released"], true);
    assert!(sidecar.wait_exit(5_000));
}

#[test]
fn fresh_openclaw_state_db_is_seeded_dynamically_and_restored() {
    let dir = TempDir::new("state-db-dynamic");
    let state_dir = dir.path.join("state");
    let agents_root = state_dir.join("agents");
    let durable_root = dir.path.join("durable");
    fs::create_dir_all(&agents_root).unwrap();
    fs::create_dir_all(&durable_root).unwrap();
    let state_db = state_dir.join("state").join("openclaw.sqlite");
    let state_id = "state/openclaw.sqlite";
    let state_durable = durable_root.join(".state").join("openclaw.sqlite");

    let mut sidecar = Sidecar::spawn(&agents_root, &durable_root, 1_000);
    assert_eq!(sidecar.ctl("status")["db_count"], 0);
    assert_eq!(sidecar.http("/ready").0, 200);

    // A brand-new OpenClaw Gateway writes only state/openclaw.sqlite; no
    // agents/<id>/agent DB exists yet.
    let (_wal, frame) = write_db_with_wal(&state_db, 4, 2, 41);
    wait_until("global state DB synced", 5_000, || {
        let st = sidecar.ctl("status");
        db_state(&st, state_id)
            .map(|db| db["state"]["seq"].as_u64().unwrap_or(0) >= 1)
            .unwrap_or(false)
    });
    let st = sidecar.ctl("status");
    assert_eq!(st["db_count"], 1);
    assert_eq!(st["gate_open"], true);
    let durable_state: Value =
        serde_json::from_str(&fs::read_to_string(state_durable.join("state.json")).unwrap())
            .unwrap();
    assert!(durable_state["seq"].as_u64().unwrap() >= 1);
    let snapshot = fs::read(state_durable.join("snapshot.db")).unwrap();
    let off = ((2 - 1) * PS) as usize;
    assert_eq!(&snapshot[off..off + PS as usize], &frame[..]);
    assert!(state_durable.join("patches").is_dir());
    assert_eq!(sidecar.http("/ready").0, 200);

    let stop = sidecar.ctl("stop");
    assert_eq!(stop["ok"], true);
    assert_eq!(stop["released"], true);
    assert_eq!(stop["databases"].as_array().unwrap().len(), 1);
    assert!(sidecar.wait_exit(5_000));
    assert!(!state_durable.join("owner.json").exists());

    // EmptyDir restart: the local state DB disappears; the sidecar restores it
    // from the durable snapshot before OpenClaw starts.
    fs::remove_file(&state_db).unwrap();
    let mut sidecar = Sidecar::spawn(&agents_root, &durable_root, 1_000);
    let st = sidecar.ctl("status");
    assert_eq!(st["db_count"], 1);
    assert!(db_state(&st, state_id).is_some());
    assert_eq!(sidecar.http("/ready").0, 200);
    assert!(state_db.is_file());
    assert_eq!(
        fs::read(state_durable.join("snapshot.db")).unwrap(),
        fs::read(&state_db).unwrap()
    );
    assert!(!PathBuf::from(format!("{}-wal", state_db.display())).exists());
    assert!(!PathBuf::from(format!("{}-shm", state_db.display())).exists());
    let stop = sidecar.ctl("stop");
    assert_eq!(stop["released"], true);
    assert!(sidecar.wait_exit(5_000));
}

#[test]
fn state_db_startup_seed_auto_override_and_disable() {
    let dir = TempDir::new("state-db-startup");
    let state_dir = dir.path.join("state");
    let agents_root = state_dir.join("agents");
    let durable_root = dir.path.join("durable");
    fs::create_dir_all(&agents_root).unwrap();
    fs::create_dir_all(&durable_root).unwrap();
    let state_db = state_dir.join("state").join("openclaw.sqlite");
    let (_wal, frame) = write_db_with_wal(&state_db, 4, 2, 51);

    // --no-state-db keeps the legacy multi-agent scope.
    let mut sidecar =
        Sidecar::spawn_with_extra(&agents_root, &durable_root, 1_000, &["--no-state-db"]);
    thread::sleep(Duration::from_millis(300));
    assert_eq!(sidecar.ctl("status")["db_count"], 0);
    assert!(!durable_root.join(".state").exists());
    let stop = sidecar.ctl("stop");
    assert_eq!(stop["ok"], true);
    assert!(sidecar.wait_exit(5_000));

    // Auto mode seeds a pre-existing local state DB at startup and captures
    // the WAL frames already committed before the sidecar started.
    let mut sidecar = Sidecar::spawn(&agents_root, &durable_root, 1_000);
    wait_until("startup-seeded state DB synced", 5_000, || {
        let st = sidecar.ctl("status");
        db_state(&st, "state/openclaw.sqlite")
            .map(|db| db["state"]["seq"].as_u64().unwrap_or(0) >= 1)
            .unwrap_or(false)
    });
    assert_eq!(sidecar.ctl("status")["db_count"], 1);
    let state_durable = durable_root.join(".state").join("openclaw.sqlite");
    let snapshot = fs::read(state_durable.join("snapshot.db")).unwrap();
    let off = ((2 - 1) * PS) as usize;
    assert_eq!(&snapshot[off..off + PS as usize], &frame[..]);
    let stop = sidecar.ctl("stop");
    assert_eq!(stop["released"], true);
    assert!(sidecar.wait_exit(5_000));

    // --state-db overrides auto-detection and supports custom layouts.
    let dir2 = TempDir::new("state-db-explicit");
    let agents2 = dir2.path.join("agents");
    let durable2 = dir2.path.join("durable");
    fs::create_dir_all(&agents2).unwrap();
    fs::create_dir_all(&durable2).unwrap();
    let custom_db = dir2.path.join("custom").join("global-state.sqlite");
    let (_wal2, custom_frame) = write_db_with_wal(&custom_db, 4, 3, 61);
    let auto_db = dir2.path.join("state").join("openclaw.sqlite");
    let (_auto_wal, auto_frame) = write_db_with_wal(&auto_db, 4, 2, 62);
    let custom_arg = format!("--state-db={}", custom_db.display());
    let mut sidecar =
        Sidecar::spawn_with_extra(&agents2, &durable2, 1_000, &[&custom_arg]);
    wait_until("explicit state DB synced", 5_000, || {
        let st = sidecar.ctl("status");
        db_state(&st, "state/openclaw.sqlite")
            .map(|db| db["state"]["seq"].as_u64().unwrap_or(0) >= 1)
            .unwrap_or(false)
    });
    let st = sidecar.ctl("status");
    assert_eq!(st["db_count"], 1);
    let db0 = db_state(&st, "state/openclaw.sqlite").unwrap();
    let wal_path = db0["wal_path"].as_str().unwrap();
    assert!(Path::new(wal_path)
        .file_name()
        .and_then(|n| n.to_str())
        .map(|n| n == "global-state.sqlite-wal")
        .unwrap_or(false));
    let custom_durable = durable2.join(".state").join("openclaw.sqlite");
    let snapshot = fs::read(custom_durable.join("snapshot.db")).unwrap();
    let off = ((3 - 1) * PS) as usize;
    assert_eq!(&snapshot[off..off + PS as usize], &custom_frame[..]);
    assert_ne!(&snapshot[off..off + PS as usize], &auto_frame[..]);
    assert!(!durable2.join(".dbs").exists());
    let stop = sidecar.ctl("stop");
    assert_eq!(stop["released"], true);
    assert!(sidecar.wait_exit(5_000));
}
