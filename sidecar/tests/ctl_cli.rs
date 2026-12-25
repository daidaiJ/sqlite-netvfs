use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::process::Command;
use std::thread;

fn bin() -> &'static str {
    env!("CARGO_BIN_EXE_netvfs-sidecar")
}

fn spawn_tcp_mock(
    reply: &'static str,
    expect_cmd: &'static str,
) -> (String, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock tcp");
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept mock");
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        let n = reader.read_line(&mut line).expect("read request");
        assert!(n > 0, "client sent no request");
        assert!(
            line.contains(&format!("\"cmd\":\"{}\"", expect_cmd)),
            "unexpected request: {line}"
        );
        stream.write_all(reply.as_bytes()).unwrap();
        stream.write_all(b"\n").unwrap();
        stream.flush().unwrap();
    });
    (format!("tcp:{}", addr), handle)
}

fn run_ctl(control: &str, extra: &[&str]) -> (i32, String, String) {
    let mut args = vec!["ctl", "--control", control];
    args.extend_from_slice(extra);
    let out = Command::new(bin()).args(&args).output().expect("run ctl");
    (
        out.status.code().unwrap_or(-1),
        String::from_utf8_lossy(&out.stdout).to_string(),
        String::from_utf8_lossy(&out.stderr).to_string(),
    )
}

#[test]
fn ctl_status_prints_reply_and_exits_zero() {
    let (control, handle) =
        spawn_tcp_mock(r#"{"ok":true,"cmd":"status","fenced":false}"#, "status");
    let (code, out, err) = run_ctl(&control, &["--expect-unfenced", "status"]);
    handle.join().unwrap();
    assert_eq!(code, 0, "stderr={err}");
    assert!(out.contains("\"ok\":true"), "stdout={out}");
    assert!(out.contains("\"fenced\":false"), "stdout={out}");
}

#[test]
fn ctl_expect_unfenced_fails_when_fenced() {
    let (control, handle) = spawn_tcp_mock(r#"{"ok":true,"cmd":"status","fenced":true}"#, "status");
    let (code, out, _) = run_ctl(&control, &["--expect-unfenced", "status"]);
    handle.join().unwrap();
    assert_eq!(code, 1);
    assert!(out.contains("\"fenced\":true"), "stdout={out}");

    let (control, handle) = spawn_tcp_mock(r#"{"ok":true,"cmd":"status","fenced":true}"#, "status");
    let (code, _, _) = run_ctl(&control, &["status"]);
    handle.join().unwrap();
    assert_eq!(code, 0);
}

#[test]
fn ctl_error_reply_exits_one() {
    let (control, handle) = spawn_tcp_mock(
        r#"{"ok":false,"code":"ERR_FENCED","message":"lease lost"}"#,
        "flush",
    );
    let (code, out, _) = run_ctl(&control, &["flush"]);
    handle.join().unwrap();
    assert_eq!(code, 1);
    assert!(out.contains("ERR_FENCED"), "stdout={out}");
}

#[test]
fn ctl_drain_forwards_drain_options() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind mock tcp");
    let addr = listener.local_addr().unwrap();
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept mock");
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).expect("read request");
        let request: serde_json::Value = serde_json::from_str(line.trim()).expect("request json");
        assert_eq!(request["cmd"], "drain");
        assert_eq!(request["timeout_ms"], 1234);
        assert_eq!(request["quiet_ms"], 500);
        stream
            .write_all(b"{\"ok\":true,\"cmd\":\"drain\",\"released\":true}\n")
            .unwrap();
        stream.flush().unwrap();
    });
    let control = format!("tcp:{}", addr);
    let (code, out, err) = run_ctl(
        &control,
        &[
            "--drain-timeout-ms",
            "1234",
            "--drain-quiet-ms",
            "500",
            "drain",
        ],
    );
    handle.join().unwrap();
    assert_eq!(code, 0, "stderr={err}");
    assert!(out.contains("\"released\":true"), "stdout={out}");
}

#[test]
fn ctl_rejects_unknown_command() {
    let (code, _, err) = run_ctl("tcp:127.0.0.1:1", &["bogus"]);
    assert_eq!(code, 2);
    assert!(err.contains("unknown control command"), "stderr={err}");
}

#[test]
fn ctl_require_gate_checks_gate_open() {
    let (control, handle) = spawn_tcp_mock(
        r#"{"ok":true,"cmd":"gate","gate_open":false,"fenced":false}"#,
        "gate",
    );
    let (code, out, _) = run_ctl(&control, &["--require-gate", "gate"]);
    handle.join().unwrap();
    assert_eq!(code, 1);
    assert!(out.contains("\"gate_open\":false"), "stdout={out}");

    let (control, handle) = spawn_tcp_mock(
        r#"{"ok":true,"cmd":"gate","gate_open":true,"fenced":false}"#,
        "gate",
    );
    let (code, out, err) = run_ctl(&control, &["--require-gate", "gate"]);
    handle.join().unwrap();
    assert_eq!(code, 0, "stderr={err}");
    assert!(out.contains("\"gate_open\":true"), "stdout={out}");

    let (control, handle) = spawn_tcp_mock(
        r#"{"ok":true,"cmd":"ping","gate_open":false,"fenced":false}"#,
        "ping",
    );
    let (code, _, _) = run_ctl(&control, &["ping"]);
    handle.join().unwrap();
    assert_eq!(code, 0);
}

#[cfg(unix)]
#[test]
fn ctl_unix_socket_roundtrip() {
    use std::os::unix::net::UnixListener;

    let dir = std::env::temp_dir().join(format!("nv-sidecar-ctl-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let sock = dir.join("ctl.sock");
    let listener = UnixListener::bind(&sock).expect("bind unix mock");
    let handle = thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("accept unix mock");
        let mut reader = BufReader::new(stream.try_clone().unwrap());
        let mut line = String::new();
        reader.read_line(&mut line).unwrap();
        assert!(line.contains("\"cmd\":\"ping\""), "request={line}");
        stream
            .write_all(b"{\"ok\":true,\"cmd\":\"ping\"}\n")
            .unwrap();
    });
    let control = format!("unix:{}", sock.display());
    let (code, out, err) = run_ctl(&control, &["ping"]);
    handle.join().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(code, 0, "stderr={err}");
    assert!(out.contains("\"cmd\":\"ping\""), "stdout={out}");
}
