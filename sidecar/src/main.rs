//! Native (Rust) publisher sidecar for sqlite-netvfs SnapshotApply.
//!
//! Subcommands:
//!   seed      copy a SQLite snapshot into durableDir and write state.json/policy.json
//!   run       acquire the lease, tail the local hot WAL, publish patches/snapshot/state
//!   restore   recover pending patches, then copy snapshot.db onto a local hot DB path
//!   ctl       send one control command (status|ping|flush|pause|resume|stop|drain)
//!   downgrade switch SQLite DB(s) or directory trees back to rollback DELETE mode
//!
//! On Unix SIGTERM/SIGINT trigger a final WAL drain, flush and lease release
//! before exit; `--drain-timeout-ms` keeps publishing for a bounded window so
//! an app that is still shutting down can finish its writes.
//!
//! The sidecar speaks the same on-disk protocol as drivers/ts-sqlite
//! (patches/patch-NNNNNNNN.dsp, snapshot.db, state.json, owner.json,
//! policy.json, leases/claim-<epoch>).

use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::{BufRead, Read, Write};
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use serde_json::json;

use netvfs_sidecar::control::{
    start_control_server, start_gate_http, Shared, DEFAULT_SYNC_STALL_TIMEOUT_MS,
};
use netvfs_sidecar::downgrade::{downgrade_paths, DowngradeOptions};
use netvfs_sidecar::format::{
    atomic_copy_file, atomic_write_file, read_durable_policy, read_state, state_json,
    valid_page_size, write_policy_snapshot, PolicyOverrides, PublisherPolicy, SnapshotApplyState,
};
use netvfs_sidecar::lease::{acquire_lease, release_lease, AcquireOptions};
use netvfs_sidecar::managed::ManagedPublisher;
use netvfs_sidecar::publisher::{
    recover_pending_patches, Counters, PublishError, Publisher, PublisherOptions,
};
use netvfs_sidecar::time::{iso8601_utc, now_ms};

#[cfg(feature = "s3")]
use netvfs_sidecar::s3_lease::{
    acquire_lease as s3_acquire_lease, S3AcquireOptions, S3LeaseClient,
};
#[cfg(feature = "s3")]
use netvfs_sidecar::s3_publisher::{S3Publisher, S3PublisherOptions};
#[cfg(feature = "s3")]
use netvfs_sidecar::s3_restore::{
    read_remote_policy, restore_s3, seed_s3, seed_with_lease, write_remote_policy, IntegrityCheck,
    S3RestoreOptions,
};
#[cfg(feature = "s3")]
use netvfs_sidecar::s3_state::{
    percent_decode_db_key, percent_encode_db_key, sha256_hex, S3Policy, DEFAULT_S3_TTL_MS,
};
#[cfg(feature = "s3")]
use netvfs_sidecar::s3_store::{S3Store, S3StoreConfig};
#[cfg(feature = "s3")]
use netvfs_sidecar::store::DurableStore;

const USAGE: &str = "\
netvfs-sidecar seed --durable-dir DIR --snapshot FILE [options]
  --page-size N                 override SQLite page size
  --flush-interval-ms N --max-pages N --max-bytes N --local-limit N

netvfs-sidecar run --durable-dir DIR --wal-path FILE [options]
  --snapshot-path FILE          default DIR/snapshot.db
  --patches-dir DIR             default DIR/patches
  --state-path FILE             default DIR/state.json
  --local-db FILE               local hot DB used to bootstrap an empty
                                durableDir (default: --wal-path minus -wal);
                                existing WAL frames are captured after the copy
  --control ADDR                default tcp:127.0.0.1:0 (or unix:/path)
  --ttl-ms N                    lease TTL, default 10000 (min 1000)
  --wait-lease-ms N             lease wait, default ttl + 2000
  --lease-token TOKEN           override generated token
  --takeover                    force takeover of an existing lease
  --tick-interval-ms N          capture tick, default 20 (min 5)
  --no-auto                     disable automatic capture ticks
  --no-recover                  skip replaying pending patches on startup
  --drain-timeout-ms N          on SIGTERM/SIGINT keep publishing up to N ms
                                while the app still writes (0 = final flush only)
  --drain-quiet-ms N            end drain early once the WAL is absent/empty and
                                unchanged for N ms (default 1000)
  --finish-timeout-ms N         budget for the final flush/reply/lease-release
                                tail after draining (default 5000)
  --sync-stall-timeout-ms N     close the gate when staged/unread WAL bytes stay
                                unsynced for N ms (default 30000)
  --gate-listen ADDR            serve GET /ready (200/503) and /live (200) over
                                HTTP, for example 127.0.0.1:9464 or :9464
  --flush-interval-ms N --max-pages N --max-bytes N --local-limit N

netvfs-sidecar run --agents-root DIR --durable-root DIR [options]
  OpenClaw multi-agent mode: discovers
  DIR/<agentId>/agent/openclaw-agent.sqlite (including databases dynamically
  created later by subagents), maps each to DURABLE_ROOT/<agentId>, auto-seeds
  newly discovered DBs, auto-restores durable snapshots whose local DB is
  missing at startup, and gates on the aggregate of every managed database.
  Also manages the OpenClaw global state database (default
  DIR/../state/openclaw.sqlite when DIR is named \"agents\", mapped to
  DURABLE_ROOT/.state/openclaw.sqlite); use --state-db PATH to override or
  --no-state-db to disable.
  --state-db PATH               OpenClaw global state DB to manage
  --no-state-db                 disable managing the OpenClaw global state DB
  Supports the options above except --durable-dir, --wal-path, --snapshot-path,
  --patches-dir and --state-path.

netvfs-sidecar restore --durable-dir DIR --target FILE [options]
  --ttl-ms N --wait-lease-ms N --lease-token TOKEN --takeover --no-recover
  Restores DIR/snapshot.db onto a local hot DB path; stop the app using target first.

netvfs-sidecar ctl --control ADDR [--timeout-ms N] [--expect-unfenced]
                  [--require-gate] [COMMAND]
  Sends one control-plane command (default status) and prints the JSON reply.
  COMMAND: status | ping | gate | flush | pause | resume | stop | drain
  Exit 0 when the reply has ok=true (and fenced!=true with --expect-unfenced,
  gate_open=true with --require-gate).
  For `drain`, --drain-timeout-ms N (default 15000), --drain-quiet-ms N
  (default 1000) and --finish-timeout-ms N (default 5000, extra client wait and
  server finish budget) are used; the reply arrives after the sidecar has
  flushed and released its lease.

S3 durable backend (optional; compile with --features s3):
  seed --s3-url s3://bucket/prefix --snapshot FILE [--force]
  run --s3-url s3://bucket/prefix --wal-path FILE [--local-db FILE]
  run --agents-root DIR --s3-root s3://bucket/prefix [--state-db FILE]
  restore --s3-url s3://bucket/prefix --target FILE [--dry-run] [--force]
          [--integrity-check none|quick|full]
  S3 options: --s3-endpoint URL --s3-region REGION --s3-cache-dir DIR
    --s3-connect-timeout-ms N --s3-request-timeout-ms N --s3-max-retries N
    --s3-concurrency N --s3-part-size-mb N --s3-storage-class CLASS
    --s3-sse AES256|aws:kms --s3-kms-key-id ID --s3-ca-bundle FILE
    --s3-checksum-algorithm NAME
    --s3-force-path-style | --s3-virtual-host-style
    S3 policy: --max-chain-patches N --max-chain-bytes N
    --snapshot-max-age-ms N --gc-grace-ms N --orphan-grace-ms N
    --gc-interval-ms N (0 disables periodic GC)
    Credentials come from the environment or workload identity (never CLI).
    S3 defaults: --ttl-ms 30000, --flush-interval-ms 1000.

netvfs-sidecar downgrade PATH [PATH ...] [--dry-run] [--full-integrity]
  Downgrade helper: convert SQLite file(s) or directory trees back to rollback
  journal_mode=DELETE so the default OpenClaw NFS deployment can open the bare
  DBs. Stop the sidecar and every writer first. For each database: checkpoint
  and truncate any WAL, switch PRAGMA journal_mode=DELETE, run quick_check
  (integrity_check with --full-integrity), remove empty -wal/-shm/-journal
  leftovers, fsync, and verify the header format versions are (1, 1).
  Directories are scanned recursively for *.db/*.sqlite/*.sqlite3 files that
  carry a SQLite header. Prints one JSON report; --dry-run only reports the
  current journal_mode, header versions, and sidecars without modifying files.

";

const BOOL_FLAGS: &[&str] = &[
    "takeover",
    "no-auto",
    "no-recover",
    "expect-unfenced",
    "require-gate",
    "no-state-db",
    "dry-run",
    "force",
    "full-integrity",
    "s3-force-path-style",
    "s3-virtual-host-style",
    "help",
    "version",
];

struct Parsed {
    values: HashMap<String, String>,
    flags: HashSet<String>,
    positional: Vec<String>,
}

fn parse_args(argv: &[String]) -> Result<Parsed, String> {
    let mut parsed = Parsed {
        values: HashMap::new(),
        flags: HashSet::new(),
        positional: Vec::new(),
    };
    let mut i = 0;
    while i < argv.len() {
        let arg = &argv[i];
        if let Some(rest) = arg.strip_prefix("--") {
            if let Some((key, value)) = rest.split_once('=') {
                parsed.values.insert(key.to_string(), value.to_string());
            } else if BOOL_FLAGS.contains(&rest) {
                parsed.flags.insert(rest.to_string());
            } else {
                if i + 1 >= argv.len() {
                    return Err(format!("missing value for --{}", rest));
                }
                parsed.values.insert(rest.to_string(), argv[i + 1].clone());
                i += 1;
            }
        } else if arg == "-h" {
            parsed.flags.insert("help".into());
        } else {
            parsed.positional.push(arg.clone());
        }
        i += 1;
    }
    Ok(parsed)
}

impl Parsed {
    fn value(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(|s| s.as_str())
    }

    fn required(&self, key: &str) -> Result<String, String> {
        self.value(key)
            .map(|s| s.to_string())
            .ok_or_else(|| format!("missing required --{}", key))
    }

    fn u64_value(&self, key: &str) -> Result<Option<u64>, String> {
        match self.value(key) {
            None => Ok(None),
            Some(raw) => raw
                .parse::<u64>()
                .map(Some)
                .map_err(|_| format!("invalid --{} value '{}'", key, raw)),
        }
    }

    fn flag(&self, key: &str) -> bool {
        self.flags.contains(key)
    }
}

fn fail(code: &str, message: &str) -> ! {
    eprintln!(
        "{}",
        json!({"ok": false, "event": "error", "code": code, "message": message})
    );
    std::process::exit(2);
}

fn parse_policy_overrides(parsed: &Parsed) -> Result<(PolicyOverrides, PublisherPolicy), String> {
    let cli = PolicyOverrides {
        delta_flush_interval_ms: parsed.u64_value("flush-interval-ms")?,
        max_delta_bytes: parsed.u64_value("max-bytes")?,
        max_delta_pages: parsed.u64_value("max-pages")?,
        local_storage_limit_bytes: parsed.u64_value("local-limit")?,
    };
    let mut policy = PublisherPolicy::default();
    policy.apply(&cli);
    Ok((cli, policy))
}

fn page_size_from_sqlite(path: &Path) -> Result<u32, String> {
    let mut file = fs::File::open(path).map_err(|e| format!("open {}: {}", path.display(), e))?;
    let mut header = [0u8; 100];
    file.read_exact(&mut header)
        .map_err(|e| format!("read {}: {}", path.display(), e))?;
    if &header[0..16] != b"SQLite format 3\0" {
        return Err(format!("{} is not a SQLite database", path.display()));
    }
    let raw = u16::from_be_bytes([header[16], header[17]]);
    let page_size = if raw == 1 { 65536 } else { raw as u32 };
    if !valid_page_size(page_size as u64) {
        return Err(format!(
            "{} has unsupported SQLite page size {}",
            path.display(),
            page_size
        ));
    }
    Ok(page_size)
}

fn cmd_seed(parsed: &Parsed) -> Result<(), String> {
    if parsed.value("s3-url").is_some() {
        if parsed.value("durable-dir").is_some() {
            return Err("--s3-url cannot be combined with --durable-dir".into());
        }
        return cmd_seed_s3(parsed);
    }
    let durable_dir = PathBuf::from(parsed.required("durable-dir")?);
    let snapshot_src = PathBuf::from(parsed.required("snapshot")?);
    let (cli_over, _) = parse_policy_overrides(parsed)?;
    let page_size = match parsed.u64_value("page-size")? {
        Some(v) => {
            if !valid_page_size(v) {
                return Err(format!("invalid --page-size {}", v));
            }
            v as u32
        }
        None => page_size_from_sqlite(&snapshot_src)?,
    };
    let src_wal = PathBuf::from(format!("{}-wal", snapshot_src.display()));
    if fs::metadata(&src_wal).map(|m| m.len() > 0).unwrap_or(false) {
        eprintln!(
            "{}",
            json!({
                "event": "warning",
                "message": "source has a non-empty WAL; checkpoint before seeding or its pages will be missing",
                "wal": src_wal.display().to_string(),
            })
        );
    }
    let patches_dir = durable_dir.join("patches");
    fs::create_dir_all(&patches_dir)
        .map_err(|e| format!("mkdir {}: {}", patches_dir.display(), e))?;
    fs::create_dir_all(durable_dir.join("leases")).map_err(|e| format!("mkdir leases: {}", e))?;
    let snapshot_dest = durable_dir.join("snapshot.db");
    let snapshot_bytes = atomic_copy_file(&snapshot_src, &snapshot_dest, true)
        .map_err(|e| format!("copy snapshot: {}", e))?;
    let now = now_ms();
    let state = SnapshotApplyState {
        seq: 0,
        db_size: snapshot_bytes,
        page_size,
        updated_at: iso8601_utc(now),
    };
    atomic_write_file(
        &durable_dir.join("state.json"),
        state_json(&state).as_bytes(),
        true,
    )
    .map_err(|e| format!("write state.json: {}", e))?;
    let mut policy = PublisherPolicy::default();
    let durable_over = read_durable_policy(&durable_dir)?;
    policy.apply(&durable_over);
    policy.apply(&cli_over);
    write_policy_snapshot(
        &durable_dir,
        &policy,
        "netvfs-sidecar seed",
        &iso8601_utc(now),
    )?;
    println!(
        "{}",
        json!({
            "ok": true,
            "cmd": "seed",
            "durable_dir": durable_dir.display().to_string(),
            "snapshot_bytes": snapshot_bytes,
            "page_size": page_size,
            "state": {
                "seq": state.seq,
                "db_size": state.db_size,
                "page_size": state.page_size,
                "updated_at": state.updated_at,
            },
            "policy": {
                "delta_flush_interval_ms": policy.flush_interval_ms,
                "max_delta_bytes": policy.max_bytes,
                "max_delta_pages": policy.max_pages,
                "local_storage_limit_bytes": policy.local_storage_limit_bytes,
            },
        })
    );
    Ok(())
}

fn log_publish_error(event: &str, err: &PublishError) {
    eprintln!(
        "{}",
        json!({
            "event": event,
            "code": err.code,
            "message": err.message,
            "reason": err.reason,
        })
    );
}

fn send_control_line(spec: &str, payload: &str, timeout_ms: u64) -> Result<String, String> {
    let timeout = std::time::Duration::from_millis(timeout_ms);
    if let Some(rest) = spec.strip_prefix("tcp:") {
        let mut stream = std::net::TcpStream::connect(rest)
            .map_err(|e| format!("connect tcp:{}: {}", rest, e))?;
        let _ = stream.set_read_timeout(Some(timeout));
        let _ = stream.set_write_timeout(Some(timeout));
        stream
            .write_all(payload.as_bytes())
            .and_then(|_| stream.flush())
            .map_err(|e| format!("write tcp:{}: {}", rest, e))?;
        let mut reader = std::io::BufReader::new(stream);
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .map_err(|e| format!("read tcp:{}: {}", rest, e))?;
        return Ok(line);
    }
    #[cfg(unix)]
    if let Some(path) = spec.strip_prefix("unix:") {
        use std::os::unix::net::UnixStream;
        let mut stream =
            UnixStream::connect(path).map_err(|e| format!("connect unix:{}: {}", path, e))?;
        let _ = stream.set_read_timeout(Some(timeout));
        let _ = stream.set_write_timeout(Some(timeout));
        stream
            .write_all(payload.as_bytes())
            .and_then(|_| stream.flush())
            .map_err(|e| format!("write unix:{}: {}", path, e))?;
        let mut reader = std::io::BufReader::new(stream);
        let mut line = String::new();
        reader
            .read_line(&mut line)
            .map_err(|e| format!("read unix:{}: {}", path, e))?;
        return Ok(line);
    }
    Err(format!(
        "unsupported control address '{}': use tcp:host:port or unix:/path",
        spec
    ))
}

fn cmd_ctl(parsed: &Parsed) -> Result<(), String> {
    let control = parsed.required("control")?;
    let command = parsed
        .positional
        .get(1)
        .cloned()
        .unwrap_or_else(|| "status".to_string())
        .to_ascii_lowercase();
    const COMMANDS: &[&str] = &[
        "status", "ping", "gate", "flush", "pause", "resume", "stop", "drain",
    ];
    if !COMMANDS.contains(&command.as_str()) {
        return Err(format!("unknown control command '{}'", command));
    }
    let drain_timeout_ms = parsed
        .u64_value("drain-timeout-ms")?
        .unwrap_or(15_000)
        .max(1);
    let drain_quiet_ms = parsed.u64_value("drain-quiet-ms")?.unwrap_or(1_000).max(1);
    let finish_timeout_ms = parsed
        .u64_value("finish-timeout-ms")?
        .unwrap_or(5_000)
        .max(1);
    let default_timeout_ms = if command == "drain" {
        drain_timeout_ms
            .saturating_add(finish_timeout_ms)
            .saturating_add(2_000)
    } else {
        15_000
    };
    let timeout_ms = parsed
        .u64_value("timeout-ms")?
        .unwrap_or(default_timeout_ms)
        .max(1);
    let payload = if command == "drain" {
        json!({
            "cmd": "drain",
            "timeout_ms": drain_timeout_ms,
            "quiet_ms": drain_quiet_ms,
        })
        .to_string()
    } else {
        json!({ "cmd": command }).to_string()
    } + "\n";
    let reply = send_control_line(&control, &payload, timeout_ms)?;
    let trimmed = reply.trim();
    if trimmed.is_empty() {
        return Err("control connection closed without a reply".into());
    }
    let value: serde_json::Value = match serde_json::from_str(trimmed) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("{}", trimmed);
            return Err(format!("invalid control reply: {}", e));
        }
    };
    println!("{}", trimmed);
    let ok = value.get("ok").and_then(|v| v.as_bool()).unwrap_or(false);
    let fenced = value
        .get("fenced")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    let gate_open = value
        .get("gate_open")
        .and_then(|v| v.as_bool())
        .or_else(|| {
            value
                .get("gate")
                .and_then(|g| g.get("open"))
                .and_then(|v| v.as_bool())
        });
    if !ok
        || (parsed.flag("expect-unfenced") && fenced)
        || (parsed.flag("require-gate") && gate_open != Some(true))
    {
        std::process::exit(1);
    }
    Ok(())
}

fn cmd_downgrade(parsed: &Parsed) -> Result<(), String> {
    let paths: Vec<String> = parsed.positional.iter().skip(1).cloned().collect();
    if paths.is_empty() {
        return Err("downgrade requires at least one SQLite file or directory path".into());
    }
    let options = DowngradeOptions {
        dry_run: parsed.flag("dry-run"),
        full_integrity: parsed.flag("full-integrity"),
    };
    let report = downgrade_paths(&paths, &options);
    if report.targets == 0 && report.errors.is_empty() {
        return Err("no SQLite database files found".into());
    }
    let mut body = json!({
        "ok": report.ok,
        "cmd": "downgrade",
        "dry_run": options.dry_run,
        "files": report.files,
    });
    if !report.errors.is_empty() {
        body["errors"] = json!(report.errors);
    }
    println!("{}", body);
    if !report.ok {
        std::process::exit(1);
    }
    Ok(())
}

fn cmd_restore(parsed: &Parsed) -> Result<(), String> {
    if parsed.value("s3-url").is_some() {
        if parsed.value("durable-dir").is_some() {
            return Err("--s3-url cannot be combined with --durable-dir".into());
        }
        return cmd_restore_s3(parsed);
    }
    let durable_dir = PathBuf::from(parsed.required("durable-dir")?);
    let target = PathBuf::from(parsed.required("target")?);
    let ttl_ms = parsed.u64_value("ttl-ms")?.unwrap_or(10_000).max(1000);
    let wait_lease_ms = parsed.u64_value("wait-lease-ms")?.unwrap_or(ttl_ms + 2000);
    let takeover = parsed.flag("takeover");
    let recover = !parsed.flag("no-recover");
    let lease_token = parsed.value("lease-token").map(|s| s.to_string());

    let snapshot_path = durable_dir.join("snapshot.db");
    let state_path = durable_dir.join("state.json");
    if !state_path.exists() || !snapshot_path.exists() {
        return Err(format!(
            "durable dir {} is not initialized (missing state.json/snapshot.db); run seed first",
            durable_dir.display()
        ));
    }
    fs::create_dir_all(durable_dir.join("leases")).map_err(|e| format!("mkdir leases: {}", e))?;
    let lease = acquire_lease(
        &durable_dir,
        &AcquireOptions {
            token: lease_token,
            ttl_ms: Some(ttl_ms),
            takeover,
            wait_ms: Some(wait_lease_ms),
            now_ms: None,
        },
    )
    .map_err(|e| format!("{}: {}", e.code, e.message))?;

    let outcome = (|| -> Result<(), String> {
        let mut state = read_state(&state_path)?;
        if state.page_size == 0 {
            state.page_size = 4096;
        }
        let mut recovered_patches = 0u64;
        if recover {
            let rec = recover_pending_patches(&durable_dir, now_ms())?;
            state = rec.state;
            recovered_patches = rec.recovered_patches;
        }

        let snapshot_bytes = fs::metadata(&snapshot_path)
            .map_err(|e| format!("stat {}: {}", snapshot_path.display(), e))?
            .len();
        if snapshot_bytes != state.db_size {
            return Err(format!(
                "snapshot size {} does not match state.db_size {} (run publisher recovery before restore)",
                snapshot_bytes, state.db_size
            ));
        }
        let mut header = [0u8; 16];
        fs::File::open(&snapshot_path)
            .and_then(|mut f| f.read_exact(&mut header))
            .map_err(|e| format!("read {}: {}", snapshot_path.display(), e))?;
        if &header != b"SQLite format 3\0" {
            return Err(format!(
                "{} is not a SQLite database",
                snapshot_path.display()
            ));
        }

        let bytes = atomic_copy_file(&snapshot_path, &target, true)
            .map_err(|e| format!("copy snapshot to {}: {}", target.display(), e))?;
        let mut removed = Vec::new();
        for suffix in ["-wal", "-shm"] {
            let sidecar_file = PathBuf::from(format!("{}{}", target.display(), suffix));
            match fs::remove_file(&sidecar_file) {
                Ok(()) => removed.push(sidecar_file.display().to_string()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(format!("remove {}: {}", sidecar_file.display(), e));
                }
            }
        }
        println!(
            "{}",
            json!({
                "ok": true,
                "cmd": "restore",
                "durable_dir": durable_dir.display().to_string(),
                "target": target.display().to_string(),
                "bytes": bytes,
                "recovered_patches": recovered_patches,
                "removed_sidecars": removed,
                "state": {
                    "seq": state.seq,
                    "db_size": state.db_size,
                    "page_size": state.page_size,
                    "updated_at": state.updated_at,
                },
            })
        );
        Ok(())
    })();

    let _ = release_lease(&durable_dir, &lease);
    outcome
}

fn cmd_run(parsed: &Parsed) -> Result<(), String> {
    let s3_single = parsed.value("s3-url").is_some();
    let s3_multi = parsed.value("s3-root").is_some();
    if s3_single && s3_multi {
        return Err("--s3-url and --s3-root are mutually exclusive".into());
    }
    if s3_single {
        if parsed.value("durable-dir").is_some() {
            return Err("--s3-url cannot be combined with --durable-dir".into());
        }
        if parsed.value("agents-root").is_some() || parsed.value("durable-root").is_some() {
            return Err("--s3-url cannot be combined with --agents-root/--durable-root".into());
        }
        return cmd_run_s3_single(parsed);
    }
    if s3_multi {
        if parsed.value("durable-root").is_some() {
            return Err("--s3-root cannot be combined with --durable-root".into());
        }
        if parsed.value("agents-root").is_none() {
            return Err("--s3-root requires --agents-root".into());
        }
        if parsed.value("durable-dir").is_some() || parsed.value("wal-path").is_some() {
            return Err("--s3-root --agents-root cannot be combined with --durable-dir/--wal-path".into());
        }
        return cmd_run_s3_multi(parsed);
    }
    if parsed.value("agents-root").is_some() || parsed.value("durable-root").is_some() {
        return cmd_run_multi(parsed);
    }
    let durable_dir = PathBuf::from(parsed.required("durable-dir")?);
    let wal_path = PathBuf::from(parsed.required("wal-path")?);
    let snapshot_path = parsed
        .value("snapshot-path")
        .map(PathBuf::from)
        .unwrap_or_else(|| durable_dir.join("snapshot.db"));
    let patches_dir = parsed
        .value("patches-dir")
        .map(PathBuf::from)
        .unwrap_or_else(|| durable_dir.join("patches"));
    let state_path = parsed
        .value("state-path")
        .map(PathBuf::from)
        .unwrap_or_else(|| durable_dir.join("state.json"));
    let control_spec = parsed.value("control").unwrap_or("tcp:127.0.0.1:0");
    let ttl_ms = parsed.u64_value("ttl-ms")?.unwrap_or(10_000).max(1000);
    let wait_lease_ms = parsed.u64_value("wait-lease-ms")?.unwrap_or(ttl_ms + 2000);
    let tick_ms = parsed.u64_value("tick-interval-ms")?.unwrap_or(20).max(5);
    let auto = !parsed.flag("no-auto");
    let drain_timeout_ms = parsed.u64_value("drain-timeout-ms")?.unwrap_or(0);
    let drain_quiet_ms = parsed.u64_value("drain-quiet-ms")?.unwrap_or(1_000).max(1);
    let finish_timeout_ms = parsed
        .u64_value("finish-timeout-ms")?
        .unwrap_or(5_000)
        .max(1);
    let sync_stall_timeout_ms = parsed
        .u64_value("sync-stall-timeout-ms")?
        .unwrap_or(DEFAULT_SYNC_STALL_TIMEOUT_MS)
        .max(1);
    let gate_listen = parsed.value("gate-listen").map(|s| s.to_string());
    let recover = !parsed.flag("no-recover");
    let takeover = parsed.flag("takeover");
    let lease_token = parsed.value("lease-token").map(|s| s.to_string());
    signals::install();

    fs::create_dir_all(&durable_dir)
        .map_err(|e| format!("mkdir {}: {}", durable_dir.display(), e))?;
    fs::create_dir_all(&patches_dir)
        .map_err(|e| format!("mkdir {}: {}", patches_dir.display(), e))?;
    fs::create_dir_all(durable_dir.join("leases")).map_err(|e| format!("mkdir leases: {}", e))?;

    let has_state = state_path.exists();
    let has_snapshot = snapshot_path.exists();
    if !(has_state && has_snapshot) {
        if has_state || has_snapshot {
            return Err(format!(
                "durable dir {} is incomplete (state.json/snapshot.db mismatch); refusing to overwrite",
                durable_dir.display()
            ));
        }
        let local_db = parsed
            .value("local-db")
            .map(PathBuf::from)
            .or_else(|| local_db_for_wal(&wal_path));
        let local_db = match local_db {
            Some(path) if path.is_file() && valid_sqlite_header(&path) => path,
            other => {
                let detail = other
                    .map(|path| {
                        format!(
                            "{} is missing or is not a valid SQLite database",
                            path.display()
                        )
                    })
                    .unwrap_or_else(|| {
                        "local DB path could not be derived from --wal-path; pass --local-db"
                            .to_string()
                    });
                return Err(format!(
                    "durable dir {} is not initialized (missing state.json/snapshot.db) and {detail}; seed durable first or use --agents-root/--durable-root",
                    durable_dir.display()
                ));
            }
        };
        let (cli_policy, _) = parse_policy_overrides(parsed)?;
        let state = seed_durable_at(
            &durable_dir,
            &snapshot_path,
            &state_path,
            &patches_dir,
            &local_db,
            &cli_policy,
            now_ms(),
            "netvfs-sidecar run (bootstrap from local)",
        )?;
        eprintln!(
            "{}",
            json!({
                "event": "seeded_durable_from_local",
                "db": "main",
                "local_db": local_db.display().to_string(),
                "durable_dir": durable_dir.display().to_string(),
                "db_size": state.db_size,
                "page_size": state.page_size,
            })
        );
    }

    let lease = match acquire_lease(
        &durable_dir,
        &AcquireOptions {
            token: lease_token,
            ttl_ms: Some(ttl_ms),
            takeover,
            wait_ms: Some(wait_lease_ms),
            now_ms: None,
        },
    ) {
        Ok(l) => l,
        Err(e) => {
            eprintln!(
                "{}",
                json!({
                    "ok": false,
                    "event": "lease_error",
                    "code": e.code,
                    "message": e.message,
                })
            );
            std::process::exit(2);
        }
    };

    let result = run_with_lease(
        parsed,
        &durable_dir,
        &wal_path,
        &snapshot_path,
        &patches_dir,
        &state_path,
        control_spec,
        ttl_ms,
        tick_ms,
        auto,
        drain_timeout_ms,
        drain_quiet_ms,
        finish_timeout_ms,
        sync_stall_timeout_ms,
        gate_listen.as_deref(),
        recover,
        lease,
    );
    result
}

#[allow(clippy::too_many_arguments)]
fn run_with_lease(
    parsed: &Parsed,
    durable_dir: &Path,
    wal_path: &Path,
    snapshot_path: &Path,
    patches_dir: &Path,
    state_path: &Path,
    control_spec: &str,
    ttl_ms: u64,
    tick_ms: u64,
    auto: bool,
    drain_timeout_ms: u64,
    drain_quiet_ms: u64,
    finish_timeout_ms: u64,
    sync_stall_timeout_ms: u64,
    gate_listen: Option<&str>,
    recover: bool,
    lease: netvfs_sidecar::format::Lease,
) -> Result<(), String> {
    let startup = (|| -> Result<Publisher, String> {
        if !state_path.exists() || !snapshot_path.exists() {
            return Err(format!(
                "durable dir {} is not initialized (missing state.json/snapshot.db); run seed first",
                durable_dir.display()
            ));
        }
        let now = now_ms();
        let mut policy = PublisherPolicy::default();
        let durable_over = read_durable_policy(durable_dir)?;
        policy.apply(&durable_over);
        let (cli_over, _) = parse_policy_overrides(parsed)?;
        policy.apply(&cli_over);
        let mut state = read_state(state_path)?;
        if state.page_size == 0 {
            state.page_size = 4096;
        }
        let mut counters = Counters::default();
        if recover {
            let outcome = recover_pending_patches(durable_dir, now)?;
            state = outcome.state;
            counters.recovered_patches = outcome.recovered_patches;
            counters.recovered_pages = outcome.recovered_pages;
            counters.recovered_bytes = outcome.recovered_bytes;
            counters.pruned_patches = outcome.pruned_patches;
            if outcome.recovered_patches > 0 || outcome.pruned_patches > 0 {
                eprintln!(
                    "{}",
                    json!({
                        "event": "recovered",
                        "patches": outcome.recovered_patches,
                        "pages": outcome.recovered_pages,
                        "bytes": outcome.recovered_bytes,
                        "pruned": outcome.pruned_patches,
                        "seq": state.seq,
                    })
                );
            }
        }
        write_policy_snapshot(
            durable_dir,
            &policy,
            "netvfs-sidecar run",
            &iso8601_utc(now),
        )?;
        let publisher = Publisher::new(PublisherOptions {
            durable_dir: durable_dir.to_path_buf(),
            snapshot_path: snapshot_path.to_path_buf(),
            patches_dir: patches_dir.to_path_buf(),
            state_path: state_path.to_path_buf(),
            wal_path: wal_path.to_path_buf(),
            policy,
            lease: lease.clone(),
            ttl_ms,
            state,
            counters,
            now_ms: now,
        });
        Ok(publisher)
    })();

    let publisher = match startup {
        Ok(p) => p,
        Err(message) => {
            let _ = release_lease(durable_dir, &lease);
            return Err(message);
        }
    };
    let shared =
        Shared::new_single_with_timeout(publisher, auto, finish_timeout_ms, sync_stall_timeout_ms);
    let endpoint = match start_control_server(&shared, control_spec) {
        Ok(ep) => ep,
        Err(message) => {
            release_shared_leases(&shared);
            return Err(message);
        }
    };
    let gate_endpoint = match gate_listen {
        Some(spec) => match start_gate_http(&shared, spec) {
            Ok(ep) => Some(ep),
            Err(message) => {
                release_shared_leases(&shared);
                return Err(message);
            }
        },
        None => None,
    };
    shared.spawn_gate_monitor();
    {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        let p = &dbs[0].publisher;
        let backend = p.backend();
        let location = p.location();
        let state = p.state_value();
        let wal_path_text = p.wal_path().display().to_string();
        let mut ready = json!({
            "event": "ready",
            "pid": std::process::id(),
            "mode": "single",
            "backend": backend,
            "location": location,
            "wal_path": wal_path_text,
            "state": state,
            "control": endpoint,
            "gate_listen": gate_endpoint,
            "gate_http_ready": gate_endpoint.as_ref().map(|ep| format!("{}/ready", ep)),
            "sync_stall_timeout_ms": sync_stall_timeout_ms,
            "auto": auto,
            "ttl_ms": ttl_ms,
        });
        if backend == "fs" {
            ready["durable_dir"] = json!(location);
        }
        eprintln!("{}", ready);
    }
    println!("control_listening {}", endpoint);
    if let Some(ref ep) = gate_endpoint {
        println!("gate_listening {}", ep);
    }
    run_single_loop(
        &shared,
        tick_ms,
        finish_timeout_ms,
        drain_timeout_ms,
        drain_quiet_ms,
    )
}

fn run_single_loop(
    shared: &Arc<Shared>,
    tick_ms: u64,
    finish_timeout_ms: u64,
    drain_timeout_ms: u64,
    drain_quiet_ms: u64,
) -> Result<(), String> {
    let _ = std::io::stdout().flush();

    #[cfg(not(unix))]
    let _ = (drain_timeout_ms, drain_quiet_ms);
    let mut last_activity = {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        wal_activity(&dbs[0].publisher)
    };
    let mut last_activity_ms = now_ms();

    loop {
        let now = now_ms();
        #[cfg(unix)]
        if let Some(signum) = signals::take() {
            eprintln!(
                "{}",
                json!({
                    "event": "signal",
                    "signal": signum,
                    "drain_timeout_ms": drain_timeout_ms,
                    "drain_quiet_ms": drain_quiet_ms,
                })
            );
            if shared.is_draining() {
                // A second signal while draining forces the final flush.
                shared.request_stop();
            } else if drain_timeout_ms > 0 {
                if let Err(message) = shared.start_drain(now, drain_timeout_ms, drain_quiet_ms) {
                    eprintln!("{}", json!({"event": "drain_rejected", "message": message}));
                    shared.request_stop();
                }
            } else {
                shared.request_stop();
            }
        }
        if shared.is_stopping() {
            break;
        }

        let closed_looking;
        {
            let mut dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
            let entry = &mut dbs[0];
            if shared.is_stopping() {
                break;
            }
            if let Err(e) = entry.publisher.maybe_renew(now) {
                log_renew_error(&e);
            }
            if shared.auto && !entry.publisher.paused() {
                if let Err(e) = entry.publisher.auto_tick(now) {
                    log_publish_error("publish_failed", &e);
                }
            }
            shared.record_publisher(&entry.gate, &entry.publisher);
            shared.note_tick(now);
            let activity = wal_activity(&entry.publisher);
            if activity != last_activity {
                last_activity = activity;
                last_activity_ms = now;
            }
            closed_looking = !last_activity.exists || last_activity.len == 0;
        }

        let drain = shared.drain_request();
        if let Some(req) = &drain {
            let quiet_since = last_activity_ms.max(req.started_ms);
            let quiet_elapsed = now.saturating_sub(quiet_since);
            let timed_out = now >= req.deadline_ms;
            let quiet_done = closed_looking
                && now >= req.started_ms.saturating_add(req.quiet_ms)
                && quiet_elapsed >= req.quiet_ms;
            if timed_out || quiet_done {
                eprintln!(
                    "{}",
                    json!({
                        "event": "drain_complete",
                        "reason": if timed_out { "timeout" } else { "quiet" },
                        "seq": last_activity.seq,
                        "wal_bytes": last_activity.len,
                        "elapsed_ms": now.saturating_sub(req.started_ms),
                    })
                );
                break;
            }
        }

        let wait_ms = match &drain {
            Some(req) => {
                let until_deadline = req.deadline_ms.saturating_sub(now).max(1);
                tick_ms.min(50).min(until_deadline)
            }
            None => tick_ms,
        };
        shared.wait_for_wake(wait_ms);
    }

    let record = shared.finalize(now_ms());
    // Let `ctl stop`/`ctl drain` write their reply before this process exits.
    if !shared.wait_for_final_replies(finish_timeout_ms) {
        eprintln!("{}", json!({"event": "reply_flush_timeout"}));
    }
    {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = dbs.first() {
            let counters = entry.publisher.counters_value();
            eprintln!(
                "{}",
                json!({
                    "event": "stopped",
                    "mode": "single",
                    "backend": entry.publisher.backend(),
                    "seq": record.seq,
                    "fenced": record.fenced,
                    "flushed": record.flushed,
                    "final_flush_ok": record.final_flush_ok,
                    "released": record.released,
                    "counters": counters,
                })
            );
        }
    }
    Ok(())
}

fn log_renew_error(err: &PublishError) {
    if err.code == "ERR_FENCED" || err.code == "ERR_LEASE_UNCERTAIN" {
        log_publish_error("renew_failed", err);
    } else {
        log_publish_error("publish_failed", err);
    }
}

fn release_shared_leases(shared: &Shared) {
    let now = now_ms();
    let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
    for entry in dbs.iter() {
        let _ = entry.publisher.release_lease(now);
    }
}


// ---------------------------------------------------------------------------
// S3 backend CLI and run helpers

#[cfg(feature = "s3")]
#[derive(Clone, Default)]
struct S3PolicyCli {
    common: PolicyOverrides,
    max_chain_patches: Option<usize>,
    max_chain_bytes: Option<u64>,
    snapshot_max_age_ms: Option<u64>,
    gc_grace_ms: Option<u64>,
    orphan_grace_ms: Option<u64>,
    gc_interval_ms: Option<u64>,
}

#[cfg(feature = "s3")]
impl S3PolicyCli {
    fn apply(&self, policy: &mut S3Policy) {
        policy.apply_overrides(&self.common);
        if let Some(v) = self.max_chain_patches {
            policy.max_chain_patches = v;
        }
        if let Some(v) = self.max_chain_bytes {
            policy.max_chain_bytes = v;
        }
        if let Some(v) = self.snapshot_max_age_ms {
            policy.snapshot_max_age_ms = v;
        }
        if let Some(v) = self.gc_grace_ms {
            policy.gc_grace_ms = v;
        }
        if let Some(v) = self.orphan_grace_ms {
            policy.orphan_grace_ms = v;
        }
        if let Some(v) = self.gc_interval_ms {
            policy.gc_interval_ms = v;
        }
    }
}

#[cfg(feature = "s3")]
fn parse_s3_cli_policy(parsed: &Parsed) -> Result<S3PolicyCli, String> {
    let common = PolicyOverrides {
        delta_flush_interval_ms: parsed.u64_value("flush-interval-ms")?,
        max_delta_bytes: parsed.u64_value("max-bytes")?,
        max_delta_pages: parsed.u64_value("max-pages")?,
        local_storage_limit_bytes: parsed.u64_value("local-limit")?,
    };
    let max_chain_patches = match parsed.u64_value("max-chain-patches")? {
        Some(v) if v == 0 => return Err("--max-chain-patches must be greater than 0".into()),
        Some(v) => Some(usize::try_from(v).map_err(|_| "invalid --max-chain-patches".to_string())?),
        None => None,
    };
    let non_zero = |name: &str, v: Option<u64>| -> Result<Option<u64>, String> {
        match v {
            Some(0) => Err(format!("--{} must be greater than 0", name)),
            other => Ok(other),
        }
    };
    Ok(S3PolicyCli {
        common,
        max_chain_patches,
        max_chain_bytes: non_zero("max-chain-bytes", parsed.u64_value("max-chain-bytes")?)?,
        snapshot_max_age_ms: non_zero(
            "snapshot-max-age-ms",
            parsed.u64_value("snapshot-max-age-ms")?,
        )?,
        gc_grace_ms: parsed.u64_value("gc-grace-ms")?,
        orphan_grace_ms: parsed.u64_value("orphan-grace-ms")?,
        gc_interval_ms: parsed.u64_value("gc-interval-ms")?,
    })
}

#[cfg(feature = "s3")]
fn build_s3_store_config(parsed: &Parsed, url: &str) -> Result<S3StoreConfig, String> {
    let mut cfg = S3StoreConfig {
        url: url.to_string(),
        ..Default::default()
    };
    cfg.endpoint = parsed.value("s3-endpoint").map(str::to_string);
    cfg.region = parsed.value("s3-region").map(str::to_string);
    cfg.force_path_style = parsed.flag("s3-force-path-style");
    cfg.virtual_host_style = parsed.flag("s3-virtual-host-style");
    if cfg.force_path_style && cfg.virtual_host_style {
        return Err("--s3-force-path-style and --s3-virtual-host-style are mutually exclusive".into());
    }
    cfg.ca_bundle = parsed.value("s3-ca-bundle").map(str::to_string);
    cfg.connect_timeout_ms = parsed
        .u64_value("s3-connect-timeout-ms")?
        .unwrap_or(cfg.connect_timeout_ms)
        .max(100);
    cfg.request_timeout_ms = parsed
        .u64_value("s3-request-timeout-ms")?
        .unwrap_or(cfg.request_timeout_ms)
        .max(100);
    cfg.max_retries = parsed.u64_value("s3-max-retries")?.unwrap_or(cfg.max_retries);
    cfg.concurrency = parsed
        .u64_value("s3-concurrency")?
        .map(|v| v.max(1) as usize)
        .unwrap_or(cfg.concurrency);
    cfg.part_size_mb = parsed
        .u64_value("s3-part-size-mb")?
        .map(|v| v.max(5) as usize)
        .unwrap_or(cfg.part_size_mb);
    cfg.storage_class = parsed.value("s3-storage-class").map(str::to_string);
    cfg.sse = parsed.value("s3-sse").map(str::to_string);
    cfg.kms_key_id = parsed.value("s3-kms-key-id").map(str::to_string);
    cfg.checksum_algorithm = parsed.value("s3-checksum-algorithm").map(str::to_string);
    Ok(cfg)
}

#[cfg(feature = "s3")]
fn connect_s3_store(parsed: &Parsed, url: &str) -> Result<Arc<S3Store>, String> {
    let cfg = build_s3_store_config(parsed, url)?;
    let store = S3Store::connect(&cfg)
        .map_err(|e| format!("connect S3 '{}': {}", url, e))?;
    store
        .probe()
        .map_err(|e| format!("S3 capability probe failed for '{}': {}", url, e))?;
    Ok(Arc::new(store))
}

#[cfg(feature = "s3")]
fn s3_ttl_ms(parsed: &Parsed) -> Result<u64, String> {
    Ok(parsed
        .u64_value("ttl-ms")?
        .unwrap_or(DEFAULT_S3_TTL_MS)
        .max(1000))
}

#[cfg(feature = "s3")]
fn s3_policy_root(store: &dyn DurableStore, cli: &S3PolicyCli) -> Result<S3Policy, String> {
    let root_over = read_remote_policy(store, "").map_err(|e| format!("read root policy.json: {}", e))?;
    let mut policy = S3Policy::default();
    policy.apply_overrides(&root_over);
    cli.apply(&mut policy);
    Ok(policy)
}

#[cfg(feature = "s3")]
fn s3_policy_for_db(
    store: &dyn DurableStore,
    db_prefix: &str,
    root_over: &PolicyOverrides,
    cli: &S3PolicyCli,
) -> Result<S3Policy, String> {
    let mut policy = S3Policy::default();
    policy.apply_overrides(root_over);
    if !db_prefix.is_empty() {
        let over = read_remote_policy(store, db_prefix)
            .map_err(|e| format!("read policy.json under '{}': {}", db_prefix, e))?;
        policy.apply_overrides(&over);
    }
    cli.apply(&mut policy);
    Ok(policy)
}

#[cfg(feature = "s3")]
fn start_s3_lease_client(
    store: Arc<dyn DurableStore>,
    parsed: &Parsed,
    ttl_ms: u64,
    wait_ms: u64,
    now: u64,
) -> Result<Arc<S3LeaseClient>, String> {
    let opts = S3AcquireOptions {
        token: parsed.value("lease-token").map(str::to_string),
        ttl_ms: Some(ttl_ms),
        takeover: parsed.flag("takeover"),
        wait_ms: Some(wait_ms),
        now_ms: None,
    };
    let (lease, etag) =
        s3_acquire_lease(&*store, &opts).map_err(|e| format!("{}: {}", e.code, e.message))?;
    let client = S3LeaseClient::new(store, lease, etag, ttl_ms, now);
    client.start();
    Ok(client)
}

#[cfg(feature = "s3")]
fn s3_cache_dir(parsed: &Parsed) -> PathBuf {
    parsed
        .value("s3-cache-dir")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("netvfs-sidecar-s3-cache"))
}

#[cfg(feature = "s3")]
fn s3_cache_stem(db_prefix: &str, fallback_id: &str) -> String {
    let raw = if db_prefix.is_empty() {
        fallback_id.to_string()
    } else {
        db_prefix.replace('/', "_")
    };
    let mut safe = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | '%' | '.') {
            safe.push(ch);
        } else {
            safe.push('_');
        }
    }
    if safe.is_empty() {
        safe.push_str("main");
    }
    if safe.len() > 120 {
        let digest = sha256_hex(safe.as_bytes());
        let prefix: String = safe.chars().take(80).collect();
        format!("{}-{}", prefix, &digest[..16])
    } else {
        safe
    }
}

#[cfg(feature = "s3")]
fn s3_location(base_url: &str, db_prefix: &str) -> String {
    let base = base_url.trim_end_matches('/');
    if db_prefix.is_empty() {
        base.to_string()
    } else {
        format!("{}/{}", base, db_prefix)
    }
}

#[cfg(feature = "s3")]
fn parse_integrity_check(parsed: &Parsed) -> Result<IntegrityCheck, String> {
    match parsed.value("integrity-check") {
        Some(value) => IntegrityCheck::parse(value),
        None => Ok(IntegrityCheck::None),
    }
}

#[cfg(feature = "s3")]
fn local_db_path_for_id(
    agents_root: &Path,
    state_db: Option<&Path>,
    id: &str,
) -> Option<PathBuf> {
    if id == OPENCLAW_STATE_DB_ID {
        return state_db.map(PathBuf::from);
    }
    if id.contains('/') || id.contains('.') {
        let rel = Path::new(id);
        if rel.is_absolute()
            || rel.components().any(|c| {
                matches!(
                    c,
                    Component::ParentDir | Component::RootDir | Component::Prefix(_)
                )
            })
        {
            return None;
        }
        Some(agents_root.join(rel))
    } else {
        Some(agent_db_path(agents_root, id))
    }
}

#[cfg(feature = "s3")]
fn collect_local_s3_dbs(agents_root: &Path, state_db: Option<&Path>) -> Vec<(String, PathBuf)> {
    let mut out = Vec::new();
    let mut seen_paths: HashSet<PathBuf> = HashSet::new();
    if let Some(state_db) = state_db {
        if state_db.is_file() && valid_sqlite_header(state_db) {
            out.push((OPENCLAW_STATE_DB_ID.to_string(), state_db.to_path_buf()));
            seen_paths.insert(state_db.to_path_buf());
        }
    }
    for local_db in find_local_sqlite_dbs(agents_root) {
        if seen_paths.contains(&local_db) {
            continue;
        }
        if !local_db.is_file() || !valid_sqlite_header(&local_db) {
            continue;
        }
        if let Some(desc) = db_descriptor(agents_root, Path::new(""), &local_db) {
            if seen_paths.insert(local_db.clone()) {
                out.push((desc.id, local_db));
            }
        }
    }
    out
}

#[cfg(feature = "s3")]
fn remote_s3_db_prefixes(store: &dyn DurableStore) -> Result<Vec<(String, String)>, String> {
    let entries = store
        .list("dbs/")
        .map_err(|e| format!("list dbs/: {}", e))?;
    let mut found: HashMap<String, String> = HashMap::new();
    for entry in entries {
        let Some(prefix) = entry.key.strip_suffix("/state.json") else {
            continue;
        };
        let Some(encoded) = prefix.strip_prefix("dbs/") else {
            continue;
        };
        if encoded.is_empty() || encoded.contains('/') {
            eprintln!(
                "{}",
                json!({
                    "event": "discover_failed",
                    "stage": "remote",
                    "message": format!("unexpected S3 state key '{}'", entry.key),
                })
            );
            continue;
        }
        match percent_decode_db_key(encoded) {
            Ok(id) => {
                found.entry(id).or_insert_with(|| encoded.to_string());
            }
            Err(message) => {
                eprintln!(
                    "{}",
                    json!({
                        "event": "discover_failed",
                        "stage": "remote",
                        "message": message,
                        "key": entry.key,
                    })
                );
            }
        }
    }
    let mut out: Vec<(String, String)> = found.into_iter().collect();
    out.sort();
    Ok(out)
}

#[cfg(feature = "s3")]
#[allow(clippy::too_many_arguments)]
fn open_s3_managed_publisher(
    store: Arc<dyn DurableStore>,
    s3_root_url: &str,
    db_prefix: &str,
    cache_dir: &Path,
    cache_stem: String,
    wal_path: &Path,
    local_db: Option<&Path>,
    policy: S3Policy,
    lease: Arc<S3LeaseClient>,
    owns_lease: bool,
    max_retries: u64,
    now: u64,
) -> Result<ManagedPublisher, String> {
    let location = s3_location(s3_root_url, db_prefix);
    let publisher = S3Publisher::open(S3PublisherOptions {
        store,
        db_prefix: db_prefix.to_string(),
        location,
        cache_dir: cache_dir.to_path_buf(),
        cache_stem,
        wal_path: wal_path.to_path_buf(),
        local_db_path: local_db.map(Path::to_path_buf),
        policy,
        lease,
        owns_lease,
        max_retries,
        now_ms: now,
        counters: Counters::default(),
    })
    .map_err(|e| e.to_string())?;
    Ok(ManagedPublisher::S3(publisher))
}

#[cfg(not(feature = "s3"))]
fn cmd_seed_s3(_parsed: &Parsed) -> Result<(), String> {
    Err("S3 backend support was not compiled in; rebuild with --features s3".into())
}

#[cfg(not(feature = "s3"))]
fn cmd_restore_s3(_parsed: &Parsed) -> Result<(), String> {
    Err("S3 backend support was not compiled in; rebuild with --features s3".into())
}

#[cfg(not(feature = "s3"))]
fn cmd_run_s3_single(_parsed: &Parsed) -> Result<(), String> {
    Err("S3 backend support was not compiled in; rebuild with --features s3".into())
}

#[cfg(not(feature = "s3"))]
fn cmd_run_s3_multi(_parsed: &Parsed) -> Result<(), String> {
    Err("S3 backend support was not compiled in; rebuild with --features s3".into())
}

#[cfg(feature = "s3")]
fn cmd_seed_s3(parsed: &Parsed) -> Result<(), String> {
    let url = parsed.required("s3-url")?;
    let snapshot_src = PathBuf::from(parsed.required("snapshot")?);
    let store = connect_s3_store(parsed, &url)?;
    let store_dyn: Arc<dyn DurableStore> = store.clone();
    let cli = parse_s3_cli_policy(parsed)?;
    let policy = s3_policy_root(&*store_dyn, &cli)?;
    let page_size = match parsed.u64_value("page-size")? {
        Some(v) => {
            if !valid_page_size(v) {
                return Err(format!("invalid --page-size {}", v));
            }
            v as u32
        }
        None => netvfs_sidecar::s3_io::sqlite_page_size(&snapshot_src)?,
    };
    let src_wal = PathBuf::from(format!("{}-wal", snapshot_src.display()));
    if fs::metadata(&src_wal).map(|m| m.len() > 0).unwrap_or(false) {
        eprintln!(
            "{}",
            json!({
                "event": "warning",
                "message": "source has a non-empty WAL; checkpoint before seeding or its pages will be missing",
                "wal": src_wal.display().to_string(),
            })
        );
    }
    let ttl_ms = s3_ttl_ms(parsed)?;
    let wait_ms = parsed.u64_value("wait-lease-ms")?.unwrap_or(ttl_ms + 2000);
    let opts = S3AcquireOptions {
        token: parsed.value("lease-token").map(str::to_string),
        ttl_ms: Some(ttl_ms),
        takeover: parsed.flag("takeover"),
        wait_ms: Some(wait_ms),
        now_ms: None,
    };
    let now = now_ms();
    let outcome = seed_s3(
        &*store_dyn,
        "",
        &snapshot_src,
        page_size,
        parsed.flag("force"),
        &policy,
        &opts,
        now,
    )?;
    if outcome.overwritten {
        eprintln!(
            "{}",
            json!({
                "event": "warning",
                "message": "seed --force replaced an existing S3 state.json; previous objects are retained until GC grace expires",
                "s3_url": url,
            })
        );
    }
    println!(
        "{}",
        json!({
            "ok": true,
            "cmd": "seed",
            "backend": "s3",
            "s3_url": url,
            "snapshot_bytes": outcome.snapshot_bytes,
            "snapshot_sha256": outcome.snapshot_sha256,
            "page_size": outcome.page_size,
            "overwritten": outcome.overwritten,
            "state": {
                "revision": outcome.state.revision,
                "seq": outcome.state.seq,
                "db_size": outcome.state.db_size,
                "page_size": outcome.state.page_size,
                "updated_at": outcome.state.updated_at,
                "lease_generation": outcome.state.lease_generation,
            },
            "policy": {
                "delta_flush_interval_ms": policy.flush_interval_ms,
                "max_delta_bytes": policy.max_bytes,
                "max_delta_pages": policy.max_pages,
                "local_storage_limit_bytes": policy.local_storage_limit_bytes,
                "max_chain_patches": policy.max_chain_patches,
                "max_chain_bytes": policy.max_chain_bytes,
                "snapshot_max_age_ms": policy.snapshot_max_age_ms,
                "gc_grace_ms": policy.gc_grace_ms,
                "orphan_grace_ms": policy.orphan_grace_ms,
                "ttl_ms": ttl_ms,
            },
        })
    );
    Ok(())
}

#[cfg(feature = "s3")]
fn cmd_restore_s3(parsed: &Parsed) -> Result<(), String> {
    let url = parsed.required("s3-url")?;
    let target = PathBuf::from(parsed.required("target")?);
    let store = connect_s3_store(parsed, &url)?;
    let store_dyn: Arc<dyn DurableStore> = store.clone();
    let cli = parse_s3_cli_policy(parsed)?;
    let policy = s3_policy_root(&*store_dyn, &cli)?;
    let ttl_ms = s3_ttl_ms(parsed)?;
    let wait_ms = parsed.u64_value("wait-lease-ms")?.unwrap_or(ttl_ms + 2000);
    let opts = S3RestoreOptions {
        ttl_ms,
        wait_lease_ms: wait_ms,
        takeover: parsed.flag("takeover"),
        lease_token: parsed.value("lease-token").map(str::to_string),
        force: parsed.flag("force"),
        dry_run: parsed.flag("dry-run"),
        integrity_check: parse_integrity_check(parsed)?,
    };
    let outcome = restore_s3(
        &*store_dyn,
        "",
        &target,
        &policy,
        &opts,
        now_ms(),
        None,
    )?;
    if outcome.dry_run {
        println!(
            "{}",
            json!({
                "ok": true,
                "cmd": "restore",
                "backend": "s3",
                "s3_url": url,
                "target": target.display().to_string(),
                "dry_run": true,
                "integrity_check": outcome.integrity_check,
                "plan": outcome.plan,
                "state": {
                    "revision": outcome.state.revision,
                    "seq": outcome.state.seq,
                    "db_size": outcome.state.db_size,
                    "page_size": outcome.state.page_size,
                    "updated_at": outcome.state.updated_at,
                    "lease_generation": outcome.state.lease_generation,
                },
            })
        );
    } else {
        println!(
            "{}",
            json!({
                "ok": true,
                "cmd": "restore",
                "backend": "s3",
                "s3_url": url,
                "target": target.display().to_string(),
                "bytes": outcome.bytes,
                "patches_applied": outcome.patches_applied,
                "removed_sidecars": outcome.removed_sidecars,
                "integrity_check": outcome.integrity_check,
                "state": {
                    "revision": outcome.state.revision,
                    "seq": outcome.state.seq,
                    "db_size": outcome.state.db_size,
                    "page_size": outcome.state.page_size,
                    "updated_at": outcome.state.updated_at,
                    "lease_generation": outcome.state.lease_generation,
                },
            })
        );
    }
    Ok(())
}


#[cfg(feature = "s3")]
fn cmd_run_s3_single(parsed: &Parsed) -> Result<(), String> {
    let s3_url = parsed.required("s3-url")?;
    let wal_path = PathBuf::from(parsed.required("wal-path")?);
    let local_db = parsed
        .value("local-db")
        .map(PathBuf::from)
        .or_else(|| local_db_for_wal(&wal_path));
    let control_spec = parsed
        .value("control")
        .unwrap_or("tcp:127.0.0.1:0")
        .to_string();
    let ttl_ms = s3_ttl_ms(parsed)?;
    let wait_lease_ms = parsed
        .u64_value("wait-lease-ms")?
        .unwrap_or(ttl_ms + 2000);
    let tick_ms = parsed.u64_value("tick-interval-ms")?.unwrap_or(20).max(5);
    let auto = !parsed.flag("no-auto");
    let drain_timeout_ms = parsed.u64_value("drain-timeout-ms")?.unwrap_or(0);
    let drain_quiet_ms = parsed.u64_value("drain-quiet-ms")?.unwrap_or(1_000).max(1);
    let finish_timeout_ms = parsed
        .u64_value("finish-timeout-ms")?
        .unwrap_or(5_000)
        .max(1);
    let sync_stall_timeout_ms = parsed
        .u64_value("sync-stall-timeout-ms")?
        .unwrap_or(DEFAULT_SYNC_STALL_TIMEOUT_MS)
        .max(1);
    let gate_listen = parsed.value("gate-listen").map(str::to_string);
    signals::install();

    let store_arc = connect_s3_store(parsed, &s3_url)?;
    let max_retries = store_arc.max_retries();
    let store: Arc<dyn DurableStore> = store_arc.clone();
    let cli = parse_s3_cli_policy(parsed)?;
    let policy = s3_policy_root(&*store, &cli)?;
    let now = now_ms();
    let lease = start_s3_lease_client(Arc::clone(&store), parsed, ttl_ms, wait_lease_ms, now)?;
    let result = (|| -> Result<(), String> {
        match netvfs_sidecar::s3_io::read_remote_state(&*store, "", &policy)
            .map_err(|e| format!("read S3 state.json: {}", e))?
        {
            Some(_) => {}
            None => {
                let local = local_db
                    .as_ref()
                    .filter(|p| p.is_file() && valid_sqlite_header(p))
                    .cloned();
                let Some(local) = local else {
                    return Err(format!(
                        "S3 durable state is empty (missing state.json) and no valid local DB is available under {}; seed first or pass --local-db",
                        wal_path.display()
                    ));
                };
                let seeded = seed_with_lease(
                    &*store,
                    "",
                    &local,
                    0,
                    false,
                    &policy,
                    lease.generation(),
                    now,
                )
                .map_err(|e| format!("seed {}: {}", local.display(), e))?;
                eprintln!(
                    "{}",
                    json!({
                        "event": "seeded_durable_from_local",
                        "db": "main",
                        "backend": "s3",
                        "s3_url": s3_url,
                        "local_db": local.display().to_string(),
                        "db_size": seeded.state.db_size,
                        "page_size": seeded.state.page_size,
                    })
                );
            }
        }
        if let Err(message) = write_remote_policy(
            &*store,
            "",
            &policy,
            "netvfs-sidecar run",
            &iso8601_utc(now),
        ) {
            eprintln!(
                "{}",
                json!({"event": "warning", "db": "main", "message": format!("write policy.json: {}", message)})
            );
        }
        let cache_dir = s3_cache_dir(parsed);
        let cache_stem = s3_cache_stem("", "main");
        let managed = open_s3_managed_publisher(
            Arc::clone(&store),
            &s3_url,
            "",
            &cache_dir,
            cache_stem.clone(),
            &wal_path,
            local_db.as_deref(),
            policy.clone(),
            Arc::clone(&lease),
            true,
            max_retries,
            now,
        )
        .map_err(|e| format!("open S3 publisher: {}", e))?;
        let shared = Shared::new_single_managed(
            managed,
            auto,
            finish_timeout_ms,
            sync_stall_timeout_ms,
        );
        let endpoint = match start_control_server(&shared, &control_spec) {
            Ok(ep) => ep,
            Err(message) => {
                release_shared_leases(&shared);
                return Err(message);
            }
        };
        let gate_endpoint = match gate_listen.as_deref() {
            Some(spec) => match start_gate_http(&shared, spec) {
                Ok(ep) => Some(ep),
                Err(message) => {
                    release_shared_leases(&shared);
                    return Err(message);
                }
            },
            None => None,
        };
        shared.spawn_gate_monitor();
        {
            let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
            let p = &dbs[0].publisher;
            eprintln!(
                "{}",
                json!({
                    "event": "ready",
                    "pid": std::process::id(),
                    "mode": "single",
                    "backend": "s3",
                    "s3_url": s3_url,
                    "db_prefix": "",
                    "location": p.location(),
                    "wal_path": wal_path.display().to_string(),
                    "local_db": local_db.as_ref().map(|p| p.display().to_string()),
                    "cache_dir": cache_dir.display().to_string(),
                    "cache_stem": cache_stem,
                    "state": p.state_value(),
                    "control": endpoint,
                    "gate_listen": gate_endpoint,
                    "gate_http_ready": gate_endpoint.as_ref().map(|ep| format!("{}/ready", ep)),
                    "sync_stall_timeout_ms": sync_stall_timeout_ms,
                    "auto": auto,
                    "ttl_ms": ttl_ms,
                    "max_retries": max_retries,
                })
            );
        }
        println!("control_listening {}", endpoint);
        if let Some(ref ep) = gate_endpoint {
            println!("gate_listening {}", ep);
        }
        run_single_loop(
            &shared,
            tick_ms,
            finish_timeout_ms,
            drain_timeout_ms,
            drain_quiet_ms,
        )
    })();
    if result.is_err() {
        let _ = lease.release();
    }
    result
}

#[cfg(feature = "s3")]
struct S3MultiRunOpts {
    agents_root: PathBuf,
    s3_root: String,
    state_db: Option<PathBuf>,
    cache_dir: PathBuf,
    root_over: PolicyOverrides,
    cli_policy: S3PolicyCli,
    control_spec: String,
    gate_listen: Option<String>,
    tick_ms: u64,
    discover_interval_ms: u64,
    auto: bool,
    drain_timeout_ms: u64,
    drain_quiet_ms: u64,
    finish_timeout_ms: u64,
    sync_stall_timeout_ms: u64,
    integrity_check: IntegrityCheck,
    ttl_ms: u64,
}

#[cfg(feature = "s3")]
#[allow(clippy::too_many_arguments)]
fn discover_new_agent_s3_dbs(
    shared: &Shared,
    store: &Arc<dyn DurableStore>,
    lease: &Arc<S3LeaseClient>,
    opts: &S3MultiRunOpts,
    max_retries: u64,
    skipped_conflicts: &mut HashSet<String>,
    now: u64,
) {
    let managed: HashSet<String> = {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        dbs.iter().map(|entry| entry.id.clone()).collect()
    };
    for (id, local) in collect_local_s3_dbs(&opts.agents_root, opts.state_db.as_deref()) {
        if managed.contains(&id) || skipped_conflicts.contains(&id) {
            continue;
        }
        let encoded = match percent_encode_db_key(&id) {
            Ok(v) => v,
            Err(message) => {
                eprintln!(
                    "{}",
                    json!({"event": "discover_failed", "db": id, "stage": "encode", "message": message})
                );
                continue;
            }
        };
        let prefix = format!("dbs/{}", encoded);
        let policy = match s3_policy_for_db(&**store, &prefix, &opts.root_over, &opts.cli_policy) {
            Ok(p) => p,
            Err(message) => {
                eprintln!(
                    "{}",
                    json!({"event": "discover_failed", "db": id, "stage": "policy", "message": message})
                );
                continue;
            }
        };
        match netvfs_sidecar::s3_io::read_remote_state(&**store, &prefix, &policy) {
            Ok(Some(_)) => {
                skipped_conflicts.insert(id.clone());
                eprintln!(
                    "{}",
                    json!({
                        "event": "discover_failed",
                        "db": id,
                        "stage": "conflict",
                        "code": "ERR_DB_CONFLICT",
                        "message": "S3 state.json already exists for a newly discovered local database; refusing to overwrite remote state",
                        "s3_url": s3_location(&opts.s3_root, &prefix),
                    })
                );
                continue;
            }
            Ok(None) => {}
            Err(message) => {
                eprintln!(
                    "{}",
                    json!({"event": "discover_failed", "db": id, "stage": "state", "message": message})
                );
                continue;
            }
        }
        match seed_with_lease(
            &**store,
            &prefix,
            &local,
            0,
            false,
            &policy,
            lease.generation(),
            now,
        ) {
            Ok(seeded) => {
                eprintln!(
                    "{}",
                    json!({
                        "event": "seeded_new_agent_db",
                        "db": id,
                        "dynamic": true,
                        "backend": "s3",
                        "local_db": local.display().to_string(),
                        "s3_url": s3_location(&opts.s3_root, &prefix),
                        "prefix": prefix,
                        "db_size": seeded.state.db_size,
                        "page_size": seeded.state.page_size,
                    })
                );
            }
            Err(message) => {
                eprintln!(
                    "{}",
                    json!({"event": "discover_failed", "db": id, "stage": "seed", "message": message})
                );
                continue;
            }
        }
        let cache_stem = s3_cache_stem(&prefix, &id);
        let wal = wal_path_for(&local);
        match open_s3_managed_publisher(
            Arc::clone(store),
            &opts.s3_root,
            &prefix,
            &opts.cache_dir,
            cache_stem,
            &wal,
            Some(&local),
            policy.clone(),
            Arc::clone(lease),
            false,
            max_retries,
            now,
        ) {
            Ok(managed) => {
                if let Err(message) = write_remote_policy(
                    &**store,
                    &prefix,
                    &policy,
                    "netvfs-sidecar run",
                    &iso8601_utc(now),
                ) {
                    eprintln!(
                        "{}",
                        json!({"event": "warning", "db": id, "message": format!("write policy.json: {}", message)})
                    );
                }
                match shared.add_db(id.clone(), managed, now) {
                    Ok(_) => {
                        eprintln!(
                            "{}",
                            json!({
                                "event": "db_added",
                                "db": id,
                                "backend": "s3",
                                "local_db": local.display().to_string(),
                                "location": s3_location(&opts.s3_root, &prefix),
                                "wal_path": wal.display().to_string(),
                            })
                        );
                    }
                    Err(message) => {
                        eprintln!(
                            "{}",
                            json!({"event": "discover_failed", "db": id, "stage": "add", "message": message})
                        );
                    }
                }
            }
            Err(message) => {
                eprintln!(
                    "{}",
                    json!({"event": "discover_failed", "db": id, "stage": "open", "message": message})
                );
            }
        }
    }
}

#[cfg(feature = "s3")]
#[allow(clippy::too_many_arguments)]
fn run_s3_multi_with_lease(
    store: Arc<dyn DurableStore>,
    lease: Arc<S3LeaseClient>,
    max_retries: u64,
    opts: S3MultiRunOpts,
    now: u64,
) -> Result<(), String> {
    // 1. Restore durable databases whose local file is missing. Listing is
    // only used for discovery: if it fails, keep opening existing local DBs
    // from their state.json and never overwrite or delete remote objects.
    let remote_dbs = match remote_s3_db_prefixes(&*store) {
        Ok(found) => found,
        Err(message) => {
            eprintln!(
                "{}",
                json!({
                    "event": "discover_failed",
                    "stage": "remote_list",
                    "message": message,
                })
            );
            Vec::new()
        }
    };
    for (id, encoded) in remote_dbs {
        let Some(local_db) =
            local_db_path_for_id(&opts.agents_root, opts.state_db.as_deref(), &id)
        else {
            eprintln!(
                "{}",
                json!({
                    "event": "discover_failed",
                    "db": id,
                    "stage": "remote_restore",
                    "message": "remote database id cannot be mapped to a local path (state DB disabled or invalid id)",
                })
            );
            continue;
        };
        if local_db.exists() {
            continue;
        }
        let prefix = format!("dbs/{}", encoded);
        let policy = s3_policy_for_db(&*store, &prefix, &opts.root_over, &opts.cli_policy)?;
        let lease_snapshot = lease.current_lease();
        let restore_opts = S3RestoreOptions {
            ttl_ms: opts.ttl_ms,
            wait_lease_ms: 0,
            takeover: false,
            lease_token: None,
            force: false,
            dry_run: false,
            integrity_check: opts.integrity_check,
        };
        let outcome = restore_s3(
            &*store,
            &prefix,
            &local_db,
            &policy,
            &restore_opts,
            now,
            Some(&lease_snapshot),
        )
        .map_err(|e| {
            format!(
                "restore remote database '{}' -> {}: {}",
                id,
                local_db.display(),
                e
            )
        })?;
        eprintln!(
            "{}",
            json!({
                "event": "restored_missing_local",
                "db": id,
                "backend": "s3",
                "s3_url": s3_location(&opts.s3_root, &prefix),
                "prefix": prefix,
                "target": local_db.display().to_string(),
                "seq": outcome.state.seq,
                "revision": outcome.state.revision,
                "db_size": outcome.state.db_size,
                "patches_applied": outcome.patches_applied,
                "removed_sidecars": outcome.removed_sidecars,
                "integrity_check": outcome.integrity_check,
            })
        );
    }

    // 2. Open every local database; seed remote state on first sight.
    let mut entries: Vec<(String, ManagedPublisher)> = Vec::new();
    for (id, local) in collect_local_s3_dbs(&opts.agents_root, opts.state_db.as_deref()) {
        let encoded = percent_encode_db_key(&id)
            .map_err(|e| format!("encode database id '{}': {}", id, e))?;
        let prefix = format!("dbs/{}", encoded);
        let policy = s3_policy_for_db(&*store, &prefix, &opts.root_over, &opts.cli_policy)?;
        let remote = netvfs_sidecar::s3_io::read_remote_state(&*store, &prefix, &policy)
            .map_err(|e| format!("read S3 state for '{}': {}", id, e))?;
        if remote.is_none() {
            let seeded = seed_with_lease(
                &*store,
                &prefix,
                &local,
                0,
                false,
                &policy,
                lease.generation(),
                now,
            )
            .map_err(|e| format!("seed {}: {}", id, e))?;
            eprintln!(
                "{}",
                json!({
                    "event": "seeded_new_agent_db",
                    "db": id,
                    "dynamic": false,
                    "backend": "s3",
                    "local_db": local.display().to_string(),
                    "s3_url": s3_location(&opts.s3_root, &prefix),
                    "prefix": prefix,
                    "db_size": seeded.state.db_size,
                    "page_size": seeded.state.page_size,
                })
            );
        }
        let cache_stem = s3_cache_stem(&prefix, &id);
        let wal = wal_path_for(&local);
        let managed = open_s3_managed_publisher(
            Arc::clone(&store),
            &opts.s3_root,
            &prefix,
            &opts.cache_dir,
            cache_stem,
            &wal,
            Some(&local),
            policy.clone(),
            Arc::clone(&lease),
            false,
            max_retries,
            now,
        )
        .map_err(|e| format!("open {}: {}", id, e))?;
        if let Err(message) = write_remote_policy(
            &*store,
            &prefix,
            &policy,
            "netvfs-sidecar run",
            &iso8601_utc(now),
        ) {
            eprintln!(
                "{}",
                json!({"event": "warning", "db": id, "message": format!("write policy.json: {}", message)})
            );
        }
        entries.push((id, managed));
    }

    let release_client = Arc::clone(&lease);
    let releaser: Option<Arc<dyn Fn() -> Result<(), String> + Send + Sync>> =
        Some(Arc::new(move || release_client.release()));
    let shared = Shared::new_multi_managed(
        entries,
        opts.auto,
        opts.finish_timeout_ms,
        opts.sync_stall_timeout_ms,
        releaser,
    );
    let endpoint = match start_control_server(&shared, &opts.control_spec) {
        Ok(ep) => ep,
        Err(message) => {
            release_shared_leases(&shared);
            return Err(message);
        }
    };
    let gate_endpoint = match opts.gate_listen.as_deref() {
        Some(spec) => match start_gate_http(&shared, spec) {
            Ok(ep) => Some(ep),
            Err(message) => {
                release_shared_leases(&shared);
                return Err(message);
            }
        },
        None => None,
    };
    shared.spawn_gate_monitor();

    {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        let db_infos: Vec<serde_json::Value> = dbs
            .iter()
            .map(|entry| {
                let wal_path = entry.publisher.wal_path().display().to_string();
                let local_db = wal_path
                    .strip_suffix("-wal")
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| {
                        agent_db_path(&opts.agents_root, &entry.id)
                            .display()
                            .to_string()
                    });
                json!({
                    "id": entry.id,
                    "local_db": local_db,
                    "wal_path": wal_path,
                    "backend": "s3",
                    "location": entry.publisher.location(),
                    "s3_url": entry.publisher.location(),
                    "state": entry.publisher.state_value(),
                })
            })
            .collect();
        eprintln!(
            "{}",
            json!({
                "event": "ready",
                "pid": std::process::id(),
                "mode": "agents-root",
                "backend": "s3",
                "agents_root": opts.agents_root.display().to_string(),
                "s3_root": opts.s3_root,
                "cache_dir": opts.cache_dir.display().to_string(),
                "state_db": opts.state_db.as_ref().map(|p| p.display().to_string()),
                "databases": db_infos,
                "db_count": dbs.len(),
                "control": endpoint,
                "gate_listen": gate_endpoint,
                "gate_http_ready": gate_endpoint.as_ref().map(|ep| format!("{}/ready", ep)),
                "sync_stall_timeout_ms": opts.sync_stall_timeout_ms,
                "auto": opts.auto,
                "ttl_ms": opts.ttl_ms,
                "discover_interval_ms": opts.discover_interval_ms,
                "max_retries": max_retries,
            })
        );
    }
    println!("control_listening {}", endpoint);
    if let Some(ref ep) = gate_endpoint {
        println!("gate_listening {}", ep);
    }
    let _ = std::io::stdout().flush();

    let mut last_activity: Vec<(String, WalActivity)> = {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        dbs.iter()
            .map(|entry| (entry.id.clone(), wal_activity(&entry.publisher)))
            .collect()
    };
    let mut last_activity_ms = now_ms();
    let mut last_discover_ms = now_ms();
    let mut skipped_conflicts: HashSet<String> = HashSet::new();
    #[cfg(not(unix))]
    let _ = (opts.drain_timeout_ms, opts.drain_quiet_ms);

    loop {
        let now = now_ms();
        #[cfg(unix)]
        if let Some(signum) = signals::take() {
            eprintln!(
                "{}",
                json!({
                    "event": "signal",
                    "signal": signum,
                    "drain_timeout_ms": opts.drain_timeout_ms,
                    "drain_quiet_ms": opts.drain_quiet_ms,
                })
            );
            if shared.is_draining() {
                shared.request_stop();
            } else if opts.drain_timeout_ms > 0 {
                if let Err(message) =
                    shared.start_drain(now, opts.drain_timeout_ms, opts.drain_quiet_ms)
                {
                    eprintln!("{}", json!({"event": "drain_rejected", "message": message}));
                    shared.request_stop();
                }
            } else {
                shared.request_stop();
            }
        }
        if shared.is_stopping() {
            break;
        }

        if now.saturating_sub(last_discover_ms) >= opts.discover_interval_ms {
            last_discover_ms = now;
            discover_new_agent_s3_dbs(
                &shared,
                &store,
                &lease,
                &opts,
                max_retries,
                &mut skipped_conflicts,
                now,
            );
        }

        let mut closed_looking = true;
        let mut activity_items: Vec<(String, WalActivity)> = Vec::new();
        {
            let mut dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
            if shared.is_stopping() {
                break;
            }
            for entry in dbs.iter_mut() {
                if let Err(e) = entry.publisher.maybe_renew(now) {
                    if e.code == "ERR_FENCED" || e.code == "ERR_LEASE_UNCERTAIN" {
                        log_publish_error_db("renew_failed", &entry.id, &e);
                    } else {
                        log_publish_error_db("publish_failed", &entry.id, &e);
                    }
                }
                if shared.auto && !entry.publisher.paused() {
                    if let Err(e) = entry.publisher.auto_tick(now) {
                        log_publish_error_db("publish_failed", &entry.id, &e);
                    }
                }
                shared.record_publisher(&entry.gate, &entry.publisher);
                let activity = wal_activity(&entry.publisher);
                if activity.exists && activity.len > 0 {
                    closed_looking = false;
                }
                activity_items.push((entry.id.clone(), activity));
            }
        }
        shared.note_tick(now);
        if activity_items != last_activity {
            last_activity = activity_items;
            last_activity_ms = now;
        }

        let drain = shared.drain_request();
        if let Some(req) = &drain {
            let quiet_since = last_activity_ms.max(req.started_ms);
            let quiet_elapsed = now.saturating_sub(quiet_since);
            let timed_out = now >= req.deadline_ms;
            let quiet_done = closed_looking
                && now >= req.started_ms.saturating_add(req.quiet_ms)
                && quiet_elapsed >= req.quiet_ms;
            if timed_out || quiet_done {
                let (last_seq, last_wal_bytes) = last_activity
                    .last()
                    .map(|(_, activity)| (activity.seq, activity.len))
                    .unwrap_or((0, 0));
                eprintln!(
                    "{}",
                    json!({
                        "event": "drain_complete",
                        "mode": "agents-root",
                        "reason": if timed_out { "timeout" } else { "quiet" },
                        "seq": last_seq,
                        "wal_bytes": last_wal_bytes,
                        "databases": last_activity.len(),
                        "elapsed_ms": now.saturating_sub(req.started_ms),
                    })
                );
                break;
            }
        }

        let wait_ms = match &drain {
            Some(req) => {
                let until_deadline = req.deadline_ms.saturating_sub(now).max(1);
                opts.tick_ms.min(50).min(until_deadline)
            }
            None => opts.tick_ms.min(opts.discover_interval_ms.max(1)),
        };
        shared.wait_for_wake(wait_ms);
    }

    let record = shared.finalize(now_ms());
    if !shared.wait_for_final_replies(opts.finish_timeout_ms) {
        eprintln!("{}", json!({"event": "reply_flush_timeout"}));
    }
    {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        let counters: Vec<serde_json::Value> = dbs
            .iter()
            .map(|entry| json!({"id": entry.id, "counters": entry.publisher.counters_value()}))
            .collect();
        eprintln!(
            "{}",
            json!({
                "event": "stopped",
                "mode": "agents-root",
                "backend": "s3",
                "seq": record.seq,
                "fenced": record.fenced,
                "flushed": record.flushed,
                "final_flush_ok": record.final_flush_ok,
                "released": record.released,
                "databases": counters,
            })
        );
    }
    Ok(())
}

#[cfg(feature = "s3")]
fn cmd_run_s3_multi(parsed: &Parsed) -> Result<(), String> {
    let agents_root = PathBuf::from(parsed.required("agents-root")?);
    let s3_root = parsed.required("s3-root")?;
    fs::create_dir_all(&agents_root)
        .map_err(|e| format!("mkdir {}: {}", agents_root.display(), e))?;
    let state_db = resolve_state_db(parsed, &agents_root);
    let store_arc = connect_s3_store(parsed, &s3_root)?;
    let max_retries = store_arc.max_retries();
    let store: Arc<dyn DurableStore> = store_arc.clone();
    let root_over = read_remote_policy(&*store, "").map_err(|e| format!("read root policy.json: {}", e))?;
    let cli_policy = parse_s3_cli_policy(parsed)?;
    let mut root_policy = S3Policy::default();
    root_policy.apply_overrides(&root_over);
    cli_policy.apply(&mut root_policy);
    let now = now_ms();
    let ttl_ms = s3_ttl_ms(parsed)?;
    let wait_lease_ms = parsed
        .u64_value("wait-lease-ms")?
        .unwrap_or(ttl_ms + 2000);
    let control_spec = parsed
        .value("control")
        .unwrap_or("tcp:127.0.0.1:0")
        .to_string();
    let opts = S3MultiRunOpts {
        agents_root,
        s3_root,
        state_db,
        cache_dir: s3_cache_dir(parsed),
        root_over,
        cli_policy,
        control_spec,
        gate_listen: parsed.value("gate-listen").map(str::to_string),
        tick_ms: parsed.u64_value("tick-interval-ms")?.unwrap_or(20).max(5),
        discover_interval_ms: parsed
            .u64_value("discover-interval-ms")?
            .unwrap_or(100)
            .max(5),
        auto: !parsed.flag("no-auto"),
        drain_timeout_ms: parsed.u64_value("drain-timeout-ms")?.unwrap_or(0),
        drain_quiet_ms: parsed.u64_value("drain-quiet-ms")?.unwrap_or(1_000).max(1),
        finish_timeout_ms: parsed
            .u64_value("finish-timeout-ms")?
            .unwrap_or(5_000)
            .max(1),
        sync_stall_timeout_ms: parsed
            .u64_value("sync-stall-timeout-ms")?
            .unwrap_or(DEFAULT_SYNC_STALL_TIMEOUT_MS)
            .max(1),
        integrity_check: parse_integrity_check(parsed)?,
        ttl_ms,
    };
    signals::install();
    let lease = start_s3_lease_client(Arc::clone(&store), parsed, ttl_ms, wait_lease_ms, now)?;
    if let Err(message) = write_remote_policy(
        &*store,
        "",
        &root_policy,
        "netvfs-sidecar run (root)",
        &iso8601_utc(now),
    ) {
        eprintln!(
            "{}",
            json!({"event": "warning", "db": "*", "message": format!("write root policy.json: {}", message)})
        );
    }
    let result = run_s3_multi_with_lease(store, Arc::clone(&lease), max_retries, opts, now);
    if result.is_err() {
        let _ = lease.release();
    }
    result
}

#[derive(Clone)]
struct MultiOptions {
    agents_root: PathBuf,
    durable_root: PathBuf,
    state_db: Option<PathBuf>,
    cli_policy: PolicyOverrides,
    ttl_ms: u64,
    wait_lease_ms: u64,
    takeover: bool,
    lease_token: Option<String>,
    recover: bool,
}

const OPENCLAW_STATE_DB_ID: &str = "state/openclaw.sqlite";

fn resolve_state_db(parsed: &Parsed, agents_root: &Path) -> Option<PathBuf> {
    if parsed.flag("no-state-db") {
        return None;
    }
    if let Some(raw) = parsed.value("state-db") {
        return Some(PathBuf::from(raw));
    }
    if agents_root.file_name().and_then(|n| n.to_str()) == Some("agents") {
        return agents_root
            .parent()
            .map(|state_dir| state_dir.join("state").join("openclaw.sqlite"));
    }
    None
}

fn state_db_descriptor(durable_root: &Path, local_db: &Path) -> AgentDbDescriptor {
    AgentDbDescriptor {
        id: OPENCLAW_STATE_DB_ID.to_string(),
        local_db: local_db.to_path_buf(),
        wal_path: wal_path_for(local_db),
        durable_dir: durable_root.join(".state").join("openclaw.sqlite"),
    }
}

fn local_db_descriptors(opts: &MultiOptions) -> Vec<AgentDbDescriptor> {
    let mut out: Vec<AgentDbDescriptor> = find_local_sqlite_dbs(&opts.agents_root)
        .into_iter()
        .filter_map(|local_db| db_descriptor(&opts.agents_root, &opts.durable_root, &local_db))
        .collect();
    if let Some(state_db) = &opts.state_db {
        out.push(state_db_descriptor(&opts.durable_root, state_db));
    }
    out
}

fn agent_db_path(agents_root: &Path, id: &str) -> PathBuf {
    agents_root
        .join(id)
        .join("agent")
        .join("openclaw-agent.sqlite")
}

fn wal_path_for(db_path: &Path) -> PathBuf {
    let mut raw = db_path.as_os_str().to_os_string();
    raw.push("-wal");
    PathBuf::from(raw)
}

fn has_durable_files(dir: &Path) -> bool {
    dir.join("state.json").is_file() && dir.join("snapshot.db").is_file()
}

fn is_sqlite_candidate(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
        return false;
    };
    name.ends_with(".sqlite") || name.ends_with(".db")
}

fn find_local_sqlite_dbs(agents_root: &Path) -> Vec<PathBuf> {
    fn walk(dir: &Path, depth: usize, out: &mut Vec<PathBuf>) {
        if depth > 8 {
            return;
        }
        let Ok(rd) = fs::read_dir(dir) else {
            return;
        };
        for entry in rd.flatten() {
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() {
                walk(&entry.path(), depth + 1, out);
            } else if file_type.is_file() && is_sqlite_candidate(&entry.path()) {
                out.push(entry.path());
            }
        }
    }
    let mut out = Vec::new();
    walk(agents_root, 0, &mut out);
    out.sort();
    out
}

#[derive(Clone)]
struct AgentDbDescriptor {
    id: String,
    local_db: PathBuf,
    wal_path: PathBuf,
    durable_dir: PathBuf,
}

fn db_descriptor(
    agents_root: &Path,
    durable_root: &Path,
    local_db: &Path,
) -> Option<AgentDbDescriptor> {
    let rel = local_db.strip_prefix(agents_root).ok()?;
    let comps: Vec<String> = rel
        .components()
        .filter_map(|component| match component {
            Component::Normal(part) => Some(part.to_string_lossy().into_owned()),
            _ => None,
        })
        .collect();
    if comps.is_empty() {
        return None;
    }
    let legacy = comps.len() == 3 && comps[1] == "agent" && comps[2] == "openclaw-agent.sqlite";
    let (id, durable_dir) = if legacy {
        (comps[0].clone(), durable_root.join(&comps[0]))
    } else {
        (comps.join("/"), durable_root.join(".dbs").join(rel))
    };
    Some(AgentDbDescriptor {
        id,
        local_db: local_db.to_path_buf(),
        wal_path: wal_path_for(local_db),
        durable_dir,
    })
}

fn find_durable_entries(opts: &MultiOptions) -> Vec<AgentDbDescriptor> {
    let agents_root = &opts.agents_root;
    let durable_root = &opts.durable_root;
    let mut out = Vec::new();
    for id in list_subdirs(durable_root) {
        let durable = durable_root.join(&id);
        if has_durable_files(&durable) {
            let local_db = agent_db_path(agents_root, &id);
            out.push(AgentDbDescriptor {
                id,
                wal_path: wal_path_for(&local_db),
                local_db,
                durable_dir: durable,
            });
        }
    }
    fn walk(dir: &Path, base: &Path, agents_root: &Path, out: &mut Vec<AgentDbDescriptor>) {
        if has_durable_files(dir) {
            if let Ok(rel) = dir.strip_prefix(base) {
                let local_db = agents_root.join(rel);
                let id = rel
                    .components()
                    .filter_map(|component| match component {
                        Component::Normal(part) => Some(part.to_string_lossy().into_owned()),
                        _ => None,
                    })
                    .collect::<Vec<_>>()
                    .join("/");
                out.push(AgentDbDescriptor {
                    id,
                    wal_path: wal_path_for(&local_db),
                    local_db,
                    durable_dir: dir.to_path_buf(),
                });
            }
            return;
        }
        let Ok(rd) = fs::read_dir(dir) else {
            return;
        };
        for entry in rd.flatten() {
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if file_type.is_dir() {
                walk(&entry.path(), base, agents_root, out);
            }
        }
    }
    let nested = durable_root.join(".dbs");
    if nested.is_dir() {
        walk(&nested, &nested, agents_root, &mut out);
    }
    if let Some(state_db) = &opts.state_db {
        let durable = durable_root.join(".state").join("openclaw.sqlite");
        if has_durable_files(&durable) {
            out.push(state_db_descriptor(durable_root, state_db));
        }
    }
    out.sort_by(|a, b| a.durable_dir.cmp(&b.durable_dir));
    out
}

fn list_subdirs(root: &Path) -> Vec<String> {
    let mut ids = Vec::new();
    if let Ok(rd) = fs::read_dir(root) {
        for entry in rd.flatten() {
            let Ok(file_type) = entry.file_type() else {
                continue;
            };
            if !file_type.is_dir() {
                continue;
            }
            let Ok(name) = entry.file_name().into_string() else {
                continue;
            };
            if name.is_empty() || name.starts_with('.') {
                continue;
            }
            ids.push(name);
        }
    }
    ids.sort();
    ids
}

fn valid_sqlite_header(path: &Path) -> bool {
    page_size_from_sqlite(path).is_ok()
}

fn release_publishers(entries: &[(String, Publisher)]) {
    for (_, publisher) in entries {
        let _ = release_lease(&publisher.durable_dir, &publisher.lease);
    }
}

fn log_publish_error_db(event: &str, db: &str, err: &PublishError) {
    eprintln!(
        "{}",
        json!({
            "event": event,
            "db": db,
            "code": err.code,
            "message": err.message,
            "reason": err.reason,
        })
    );
}

#[allow(clippy::too_many_arguments)]
fn seed_durable_at(
    durable_dir: &Path,
    snapshot_path: &Path,
    state_path: &Path,
    patches_dir: &Path,
    local_db: &Path,
    cli_policy: &PolicyOverrides,
    now: u64,
    policy_source: &str,
) -> Result<SnapshotApplyState, String> {
    if state_path.exists() || snapshot_path.exists() {
        return Err(format!(
            "durable dir {} is incomplete or already initialized; refusing to overwrite",
            durable_dir.display()
        ));
    }
    let page_size = page_size_from_sqlite(local_db)?;
    fs::create_dir_all(patches_dir)
        .map_err(|e| format!("mkdir {}: {}", patches_dir.display(), e))?;
    fs::create_dir_all(durable_dir.join("leases")).map_err(|e| format!("mkdir leases: {}", e))?;
    let snapshot_bytes = atomic_copy_file(local_db, snapshot_path, true).map_err(|e| {
        format!(
            "copy {} -> {}: {}",
            local_db.display(),
            snapshot_path.display(),
            e
        )
    })?;
    let state = SnapshotApplyState {
        seq: 0,
        db_size: snapshot_bytes,
        page_size,
        updated_at: iso8601_utc(now),
    };
    atomic_write_file(state_path, state_json(&state).as_bytes(), true)
        .map_err(|e| format!("write {}: {}", state_path.display(), e))?;
    let mut policy = PublisherPolicy::default();
    let durable_over = read_durable_policy(durable_dir)?;
    policy.apply(&durable_over);
    policy.apply(cli_policy);
    write_policy_snapshot(durable_dir, &policy, policy_source, &iso8601_utc(now))?;
    Ok(state)
}

fn seed_new_agent_durable(
    durable_dir: &Path,
    local_db: &Path,
    opts: &MultiOptions,
    now: u64,
) -> Result<SnapshotApplyState, String> {
    seed_durable_at(
        durable_dir,
        &durable_dir.join("snapshot.db"),
        &durable_dir.join("state.json"),
        &durable_dir.join("patches"),
        local_db,
        &opts.cli_policy,
        now,
        "netvfs-sidecar run (new agent database)",
    )
}

fn local_db_for_wal(wal_path: &Path) -> Option<PathBuf> {
    let raw = wal_path.as_os_str().to_string_lossy();
    raw.strip_suffix("-wal").map(PathBuf::from)
}

fn restore_durable_onto(
    durable_dir: &Path,
    target: &Path,
    opts: &MultiOptions,
    now: u64,
) -> Result<(SnapshotApplyState, u64, Vec<String>), String> {
    let snapshot_path = durable_dir.join("snapshot.db");
    let state_path = durable_dir.join("state.json");
    if !state_path.exists() || !snapshot_path.exists() {
        return Err(format!(
            "durable dir {} is not initialized (missing state.json/snapshot.db)",
            durable_dir.display()
        ));
    }
    fs::create_dir_all(durable_dir.join("leases")).map_err(|e| format!("mkdir leases: {}", e))?;
    let lease = acquire_lease(
        durable_dir,
        &AcquireOptions {
            token: opts.lease_token.clone(),
            ttl_ms: Some(opts.ttl_ms),
            takeover: opts.takeover,
            wait_ms: Some(opts.wait_lease_ms),
            now_ms: None,
        },
    )
    .map_err(|e| format!("{}: {}", e.code, e.message))?;

    let outcome = (|| -> Result<(SnapshotApplyState, u64, Vec<String>), String> {
        let mut state = read_state(&state_path)?;
        if state.page_size == 0 {
            state.page_size = 4096;
        }
        let mut recovered_patches = 0u64;
        if opts.recover {
            let rec = recover_pending_patches(durable_dir, now)?;
            state = rec.state;
            recovered_patches = rec.recovered_patches;
        }
        let snapshot_bytes = fs::metadata(&snapshot_path)
            .map_err(|e| format!("stat {}: {}", snapshot_path.display(), e))?
            .len();
        if snapshot_bytes != state.db_size {
            return Err(format!(
                "snapshot size {} does not match state.db_size {} (run publisher recovery before restore)",
                snapshot_bytes, state.db_size
            ));
        }
        let mut header = [0u8; 16];
        fs::File::open(&snapshot_path)
            .and_then(|mut f| f.read_exact(&mut header))
            .map_err(|e| format!("read {}: {}", snapshot_path.display(), e))?;
        if &header != b"SQLite format 3\0" {
            return Err(format!(
                "{} is not a SQLite database",
                snapshot_path.display()
            ));
        }
        atomic_copy_file(&snapshot_path, target, true).map_err(|e| {
            format!(
                "copy {} -> {}: {}",
                snapshot_path.display(),
                target.display(),
                e
            )
        })?;
        let mut removed = Vec::new();
        for suffix in ["-wal", "-shm"] {
            let sidecar_file = PathBuf::from(format!("{}{}", target.display(), suffix));
            match fs::remove_file(&sidecar_file) {
                Ok(()) => removed.push(sidecar_file.display().to_string()),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => {
                    return Err(format!("remove {}: {}", sidecar_file.display(), e));
                }
            }
        }
        Ok((state, recovered_patches, removed))
    })();

    let _ = release_lease(durable_dir, &lease);
    outcome
}

fn open_managed_publisher(
    id: &str,
    durable_dir: &Path,
    wal_path: &Path,
    opts: &MultiOptions,
    now: u64,
) -> Result<Publisher, String> {
    let snapshot_path = durable_dir.join("snapshot.db");
    let patches_dir = durable_dir.join("patches");
    let state_path = durable_dir.join("state.json");
    if !state_path.exists() || !snapshot_path.exists() {
        return Err(format!(
            "durable dir {} is not initialized (missing state.json/snapshot.db)",
            durable_dir.display()
        ));
    }
    fs::create_dir_all(&patches_dir)
        .map_err(|e| format!("mkdir {}: {}", patches_dir.display(), e))?;
    fs::create_dir_all(durable_dir.join("leases")).map_err(|e| format!("mkdir leases: {}", e))?;
    let lease = acquire_lease(
        durable_dir,
        &AcquireOptions {
            token: opts.lease_token.clone(),
            ttl_ms: Some(opts.ttl_ms),
            takeover: opts.takeover,
            wait_ms: Some(opts.wait_lease_ms),
            now_ms: None,
        },
    )
    .map_err(|e| format!("{}: {}", e.code, e.message))?;

    let outcome = (|| -> Result<Publisher, String> {
        let mut state = read_state(&state_path)?;
        if state.page_size == 0 {
            state.page_size = 4096;
        }
        let mut counters = Counters::default();
        if opts.recover {
            let rec = recover_pending_patches(durable_dir, now)?;
            state = rec.state;
            counters.recovered_patches = rec.recovered_patches;
            counters.recovered_pages = rec.recovered_pages;
            counters.recovered_bytes = rec.recovered_bytes;
            counters.pruned_patches = rec.pruned_patches;
            if rec.recovered_patches > 0 || rec.pruned_patches > 0 {
                eprintln!(
                    "{}",
                    json!({
                        "event": "recovered",
                        "db": id,
                        "patches": rec.recovered_patches,
                        "pages": rec.recovered_pages,
                        "bytes": rec.recovered_bytes,
                        "pruned": rec.pruned_patches,
                        "seq": state.seq,
                    })
                );
            }
        }
        let mut policy = PublisherPolicy::default();
        let durable_over = read_durable_policy(durable_dir)?;
        policy.apply(&durable_over);
        policy.apply(&opts.cli_policy);
        write_policy_snapshot(
            durable_dir,
            &policy,
            "netvfs-sidecar run",
            &iso8601_utc(now),
        )?;
        Ok(Publisher::new(PublisherOptions {
            durable_dir: durable_dir.to_path_buf(),
            snapshot_path,
            patches_dir,
            state_path,
            wal_path: wal_path.to_path_buf(),
            policy,
            lease: lease.clone(),
            ttl_ms: opts.ttl_ms,
            state,
            counters,
            now_ms: now,
        }))
    })();
    match outcome {
        Ok(p) => Ok(p),
        Err(message) => {
            let _ = release_lease(durable_dir, &lease);
            Err(message)
        }
    }
}

fn discover_new_agent_dbs(shared: &Shared, opts: &MultiOptions, now: u64) {
    let managed: HashSet<String> = {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        dbs.iter().map(|entry| entry.id.clone()).collect()
    };
    for desc in local_db_descriptors(opts) {
        if managed.contains(&desc.id) {
            continue;
        }
        if !desc.local_db.is_file() || !valid_sqlite_header(&desc.local_db) {
            continue;
        }
        let id = desc.id;
        let local = desc.local_db;
        let durable = desc.durable_dir;
        let has_state = durable.join("state.json").exists();
        let has_snapshot = durable.join("snapshot.db").exists();
        if !(has_state && has_snapshot) {
            if has_state || has_snapshot {
                eprintln!(
                    "{}",
                    json!({
                        "event": "discover_failed",
                        "db": id,
                        "stage": "seed",
                        "message": "durable dir is incomplete (state.json/snapshot.db mismatch)",
                    })
                );
                continue;
            }
            match seed_new_agent_durable(&durable, &local, opts, now) {
                Ok(state) => {
                    eprintln!(
                        "{}",
                        json!({
                            "event": "seeded_new_agent_db",
                            "db": id,
                            "dynamic": true,
                            "local_db": local.display().to_string(),
                            "durable_dir": durable.display().to_string(),
                            "db_size": state.db_size,
                            "page_size": state.page_size,
                        })
                    );
                }
                Err(message) => {
                    eprintln!(
                        "{}",
                        json!({
                            "event": "discover_failed",
                            "db": id,
                            "stage": "seed",
                            "message": message,
                        })
                    );
                    continue;
                }
            }
        }
        let wal = desc.wal_path;
        match open_managed_publisher(&id, &durable, &wal, opts, now) {
            Ok(publisher) => match shared.add_db(
                id.clone(),
                ManagedPublisher::Fs(publisher),
                now,
            ) {
                Ok(_) => {
                    eprintln!(
                        "{}",
                        json!({
                            "event": "db_added",
                            "db": id,
                            "local_db": local.display().to_string(),
                            "durable_dir": durable.display().to_string(),
                            "wal_path": wal.display().to_string(),
                        })
                    );
                }
                Err(message) => {
                    eprintln!(
                        "{}",
                        json!({
                            "event": "discover_failed",
                            "db": id,
                            "stage": "add",
                            "message": message,
                        })
                    );
                }
            },
            Err(message) => {
                eprintln!(
                    "{}",
                    json!({
                        "event": "discover_failed",
                        "db": id,
                        "stage": "open",
                        "message": message,
                    })
                );
            }
        }
    }
}

fn cmd_run_multi(parsed: &Parsed) -> Result<(), String> {
    if parsed.value("wal-path").is_some() {
        return Err("--agents-root/--durable-root cannot be combined with --wal-path".into());
    }
    let agents_root = PathBuf::from(parsed.required("agents-root")?);
    let durable_root = PathBuf::from(parsed.required("durable-root")?);
    let (cli_policy, _) = parse_policy_overrides(parsed)?;
    let control_spec = parsed
        .value("control")
        .unwrap_or("tcp:127.0.0.1:0")
        .to_string();
    let gate_listen = parsed.value("gate-listen").map(|s| s.to_string());
    let ttl_ms = parsed.u64_value("ttl-ms")?.unwrap_or(10_000).max(1000);
    let wait_lease_ms = parsed.u64_value("wait-lease-ms")?.unwrap_or(ttl_ms + 2000);
    let tick_ms = parsed.u64_value("tick-interval-ms")?.unwrap_or(20).max(5);
    let discover_interval_ms = parsed
        .u64_value("discover-interval-ms")?
        .unwrap_or(100)
        .max(5);
    let auto = !parsed.flag("no-auto");
    let drain_timeout_ms = parsed.u64_value("drain-timeout-ms")?.unwrap_or(0);
    let drain_quiet_ms = parsed.u64_value("drain-quiet-ms")?.unwrap_or(1_000).max(1);
    let finish_timeout_ms = parsed
        .u64_value("finish-timeout-ms")?
        .unwrap_or(5_000)
        .max(1);
    let sync_stall_timeout_ms = parsed
        .u64_value("sync-stall-timeout-ms")?
        .unwrap_or(DEFAULT_SYNC_STALL_TIMEOUT_MS)
        .max(1);
    let recover = !parsed.flag("no-recover");
    let takeover = parsed.flag("takeover");
    let lease_token = parsed.value("lease-token").map(|s| s.to_string());
    signals::install();

    fs::create_dir_all(&agents_root)
        .map_err(|e| format!("mkdir {}: {}", agents_root.display(), e))?;
    fs::create_dir_all(&durable_root)
        .map_err(|e| format!("mkdir {}: {}", durable_root.display(), e))?;

    let state_db = resolve_state_db(parsed, &agents_root);
    let opts = MultiOptions {
        agents_root: agents_root.clone(),
        durable_root: durable_root.clone(),
        state_db,
        cli_policy,
        ttl_ms,
        wait_lease_ms,
        takeover,
        lease_token,
        recover,
    };
    let now = now_ms();

    // 1. Restore durable agent databases whose local hot DB is absent
    //    (for example after an emptyDir Pod restart or for subagent DBs
    //    created dynamically after sidecar startup).
    for desc in find_durable_entries(&opts) {
        if desc.local_db.exists() {
            continue;
        }
        let id = desc.id;
        let durable = desc.durable_dir;
        let local = desc.local_db;
        let (state, recovered_patches, removed) =
            restore_durable_onto(&durable, &local, &opts, now).map_err(|e| {
                format!(
                    "restore {} -> {}: {}",
                    durable.display(),
                    local.display(),
                    e
                )
            })?;
        eprintln!(
            "{}",
            json!({
                "event": "restored_missing_local",
                "db": id,
                "target": local.display().to_string(),
                "seq": state.seq,
                "db_size": state.db_size,
                "recovered_patches": recovered_patches,
                "removed_sidecars": removed,
            })
        );
    }

    // 2. Open every agent DB already present locally; seed durable layout on
    //    first sight and replay pending patches for existing durable state.
    let mut entries: Vec<(String, Publisher)> = Vec::new();
    for desc in local_db_descriptors(&opts) {
        if !desc.local_db.is_file() || !valid_sqlite_header(&desc.local_db) {
            continue;
        }
        let id = desc.id;
        let local = desc.local_db;
        let durable = desc.durable_dir;
        let has_state = durable.join("state.json").exists();
        let has_snapshot = durable.join("snapshot.db").exists();
        if !(has_state && has_snapshot) {
            if has_state || has_snapshot {
                release_publishers(&entries);
                return Err(format!(
                    "durable dir {} is incomplete (state.json/snapshot.db mismatch)",
                    durable.display()
                ));
            }
            match seed_new_agent_durable(&durable, &local, &opts, now) {
                Ok(state) => eprintln!(
                    "{}",
                    json!({
                        "event": "seeded_new_agent_db",
                        "db": id,
                        "dynamic": false,
                        "local_db": local.display().to_string(),
                        "durable_dir": durable.display().to_string(),
                        "db_size": state.db_size,
                        "page_size": state.page_size,
                    })
                ),
                Err(message) => {
                    release_publishers(&entries);
                    return Err(format!("seed {}: {}", id, message));
                }
            }
        }
        let wal = wal_path_for(&local);
        match open_managed_publisher(&id, &durable, &wal, &opts, now) {
            Ok(publisher) => entries.push((id, publisher)),
            Err(message) => {
                release_publishers(&entries);
                return Err(format!("open {}: {}", id, message));
            }
        }
    }

    let shared = Shared::new_multi(entries, auto, finish_timeout_ms, sync_stall_timeout_ms);
    let endpoint = match start_control_server(&shared, &control_spec) {
        Ok(ep) => ep,
        Err(message) => {
            release_shared_leases(&shared);
            return Err(message);
        }
    };
    let gate_endpoint = match gate_listen.as_deref() {
        Some(spec) => match start_gate_http(&shared, spec) {
            Ok(ep) => Some(ep),
            Err(message) => {
                release_shared_leases(&shared);
                return Err(message);
            }
        },
        None => None,
    };
    shared.spawn_gate_monitor();

    {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        let db_infos: Vec<serde_json::Value> = dbs
            .iter()
            .map(|entry| {
                let wal_path = entry.publisher.wal_path().display().to_string();
                let local_db = wal_path
                    .strip_suffix("-wal")
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| {
                        agent_db_path(&agents_root, &entry.id).display().to_string()
                    });
                json!({
                    "id": entry.id,
                    "local_db": local_db,
                    "wal_path": wal_path,
                    "backend": entry.publisher.backend(),
                    "location": entry.publisher.location(),
                    "durable_dir": entry.publisher.location(),
                    "state": entry.publisher.state_value(),
                })
            })
            .collect();
        eprintln!(
            "{}",
            json!({
                "event": "ready",
                "pid": std::process::id(),
                "mode": "agents-root",
                "agents_root": agents_root.display().to_string(),
                "durable_root": durable_root.display().to_string(),
                "state_db": opts.state_db.as_ref().map(|p| p.display().to_string()),
                "databases": db_infos,
                "db_count": dbs.len(),
                "control": endpoint,
                "gate_listen": gate_endpoint,
                "gate_http_ready": gate_endpoint.as_ref().map(|ep| format!("{}/ready", ep)),
                "sync_stall_timeout_ms": sync_stall_timeout_ms,
                "auto": auto,
                "ttl_ms": ttl_ms,
                "discover_interval_ms": discover_interval_ms,
            })
        );
    }
    println!("control_listening {}", endpoint);
    if let Some(ref ep) = gate_endpoint {
        println!("gate_listening {}", ep);
    }
    let _ = std::io::stdout().flush();

    let mut last_activity: Vec<(String, WalActivity)> = {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        dbs.iter()
            .map(|entry| (entry.id.clone(), wal_activity(&entry.publisher)))
            .collect()
    };
    let mut last_activity_ms = now_ms();
    let mut last_discover_ms = now_ms();
    #[cfg(not(unix))]
    let _ = (drain_timeout_ms, drain_quiet_ms);

    loop {
        let now = now_ms();
        #[cfg(unix)]
        if let Some(signum) = signals::take() {
            eprintln!(
                "{}",
                json!({
                    "event": "signal",
                    "signal": signum,
                    "drain_timeout_ms": drain_timeout_ms,
                    "drain_quiet_ms": drain_quiet_ms,
                })
            );
            if shared.is_draining() {
                shared.request_stop();
            } else if drain_timeout_ms > 0 {
                if let Err(message) = shared.start_drain(now, drain_timeout_ms, drain_quiet_ms) {
                    eprintln!("{}", json!({"event": "drain_rejected", "message": message}));
                    shared.request_stop();
                }
            } else {
                shared.request_stop();
            }
        }
        if shared.is_stopping() {
            break;
        }

        if now.saturating_sub(last_discover_ms) >= discover_interval_ms {
            last_discover_ms = now;
            discover_new_agent_dbs(&shared, &opts, now);
        }

        let mut closed_looking = true;
        let mut activity_items: Vec<(String, WalActivity)> = Vec::new();
        {
            let mut dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
            if shared.is_stopping() {
                break;
            }
            for entry in dbs.iter_mut() {
                if let Err(e) = entry.publisher.maybe_renew(now) {
                    if e.code == "ERR_FENCED" || e.code == "ERR_LEASE_UNCERTAIN" {
                        log_publish_error_db("renew_failed", &entry.id, &e);
                    } else {
                        log_publish_error_db("publish_failed", &entry.id, &e);
                    }
                }
                if shared.auto && !entry.publisher.paused() {
                    if let Err(e) = entry.publisher.auto_tick(now) {
                        log_publish_error_db("publish_failed", &entry.id, &e);
                    }
                }
                shared.record_publisher(&entry.gate, &entry.publisher);
                let activity = wal_activity(&entry.publisher);
                if activity.exists && activity.len > 0 {
                    closed_looking = false;
                }
                activity_items.push((entry.id.clone(), activity));
            }
        }
        shared.note_tick(now);
        if activity_items != last_activity {
            last_activity = activity_items;
            last_activity_ms = now;
        }

        let drain = shared.drain_request();
        if let Some(req) = &drain {
            let quiet_since = last_activity_ms.max(req.started_ms);
            let quiet_elapsed = now.saturating_sub(quiet_since);
            let timed_out = now >= req.deadline_ms;
            let quiet_done = closed_looking
                && now >= req.started_ms.saturating_add(req.quiet_ms)
                && quiet_elapsed >= req.quiet_ms;
            if timed_out || quiet_done {
                let (last_seq, last_wal_bytes) = last_activity
                    .last()
                    .map(|(_, activity)| (activity.seq, activity.len))
                    .unwrap_or((0, 0));
                eprintln!(
                    "{}",
                    json!({
                        "event": "drain_complete",
                        "mode": "agents-root",
                        "reason": if timed_out { "timeout" } else { "quiet" },
                        "seq": last_seq,
                        "wal_bytes": last_wal_bytes,
                        "databases": last_activity.len(),
                        "elapsed_ms": now.saturating_sub(req.started_ms),
                    })
                );
                break;
            }
        }

        let wait_ms = match &drain {
            Some(req) => {
                let until_deadline = req.deadline_ms.saturating_sub(now).max(1);
                tick_ms.min(50).min(until_deadline)
            }
            None => tick_ms.min(discover_interval_ms.max(1)),
        };
        shared.wait_for_wake(wait_ms);
    }

    let record = shared.finalize(now_ms());
    if !shared.wait_for_final_replies(finish_timeout_ms) {
        eprintln!("{}", json!({"event": "reply_flush_timeout"}));
    }
    {
        let dbs = shared.dbs.lock().unwrap_or_else(|e| e.into_inner());
        let counters: Vec<serde_json::Value> = dbs
            .iter()
            .map(|entry| json!({"id": entry.id, "counters": entry.publisher.counters_value()}))
            .collect();
        eprintln!(
            "{}",
            json!({
                "event": "stopped",
                "mode": "agents-root",
                "seq": record.seq,
                "fenced": record.fenced,
                "flushed": record.flushed,
                "final_flush_ok": record.final_flush_ok,
                "released": record.released,
                "databases": counters,
            })
        );
    }
    Ok(())
}

#[derive(Clone, PartialEq, Eq)]
struct WalActivity {
    exists: bool,
    len: u64,
    captured_commits: u64,
    wal_frames: u64,
    seq: u64,
}

fn wal_activity(p: &ManagedPublisher) -> WalActivity {
    let (exists, len) = match fs::metadata(p.wal_path()) {
        Ok(m) => (true, m.len()),
        Err(_) => (false, 0),
    };
    let counters = p.counters();
    WalActivity {
        exists,
        len,
        captured_commits: counters.captured_commits,
        wal_frames: counters.wal_frames,
        seq: p.state_snapshot().seq,
    }
}

#[cfg(unix)]
mod signals {
    use std::sync::atomic::{AtomicI32, Ordering};

    static LAST_SIGNAL: AtomicI32 = AtomicI32::new(0);

    extern "C" {
        fn signal(signum: i32, handler: usize) -> usize;
    }

    extern "C" fn on_signal(signum: i32) {
        LAST_SIGNAL.store(signum, Ordering::SeqCst);
    }

    pub fn install() {
        const SIGINT: i32 = 2;
        const SIGTERM: i32 = 15;
        unsafe {
            signal(SIGINT, on_signal as *const () as usize);
            signal(SIGTERM, on_signal as *const () as usize);
        }
    }

    pub fn take() -> Option<i32> {
        let signum = LAST_SIGNAL.swap(0, Ordering::SeqCst);
        if signum == 0 {
            None
        } else {
            Some(signum)
        }
    }
}

#[cfg(not(unix))]
mod signals {
    pub fn install() {}
}

fn main() {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    if argv.is_empty() {
        eprintln!("{}", USAGE);
        std::process::exit(2);
    }
    let parsed = match parse_args(&argv) {
        Ok(p) => p,
        Err(e) => fail("ERR_ARGS", &e),
    };
    if parsed.flag("help") {
        print!("{}", USAGE);
        return;
    }
    if parsed.flag("version") {
        println!("netvfs-sidecar {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let Some(subcommand) = parsed.positional.first().cloned() else {
        eprintln!("{}", USAGE);
        std::process::exit(2);
    };
    let result = match subcommand.as_str() {
        "seed" => cmd_seed(&parsed),
        "run" => cmd_run(&parsed),
        "restore" => cmd_restore(&parsed),
        "ctl" => cmd_ctl(&parsed),
        "downgrade" => cmd_downgrade(&parsed),
        other => Err(format!("unknown subcommand '{}'", other)),
    };
    if let Err(message) = result {
        fail("ERR_SIDECAR", &message);
    }
}
