use std::collections::HashMap;
use std::fs;
use std::io;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tumpel_protocol::types::{BoxDiskLimit, HostEnrol, SupervisorRuntime};

const BINARY: &str = env!("CARGO_BIN_EXE_tumpel-supervisor");

struct TestDir {
    root: PathBuf,
}

impl TestDir {
    fn new(name: &str) -> io::Result<Self> {
        let root = std::env::temp_dir().join(format!("tumpel-enrol-{}-{name}", std::process::id()));
        if root.exists() {
            fs::remove_dir_all(&root)?;
        }
        fs::create_dir_all(&root)?;
        Ok(Self { root })
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

async fn read_request(stream: &mut TcpStream) -> io::Result<(String, Vec<u8>)> {
    let mut buffer = Vec::new();
    let head_end = loop {
        if let Some(at) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break at + 4;
        }
        let mut chunk = [0_u8; 4096];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "the client closed before sending the request head",
            ));
        }
        buffer.extend_from_slice(&chunk[..read]);
    };
    let head = String::from_utf8(buffer[..head_end].to_vec()).map_err(io::Error::other)?;
    let mut lines = head.split("\r\n");
    let request_line = lines
        .next()
        .ok_or_else(|| io::Error::other("missing HTTP request line"))?
        .to_string();
    let headers: HashMap<String, String> = lines
        .filter_map(|line| line.split_once(':'))
        .map(|(name, value)| (name.trim().to_ascii_lowercase(), value.trim().to_string()))
        .collect();
    let length: usize = match headers.get("content-length") {
        Some(value) => value.parse().map_err(io::Error::other)?,
        None => 0,
    };
    let mut body = buffer[head_end..].to_vec();
    while body.len() < length {
        let mut chunk = [0_u8; 4096];
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "the client closed before sending the full request body",
            ));
        }
        body.extend_from_slice(&chunk[..read]);
    }
    body.truncate(length);
    Ok((request_line, body))
}

async fn answer_enrolment(stream: &mut TcpStream) -> io::Result<HostEnrol> {
    let (request_line, body) = read_request(stream).await?;
    assert!(request_line.starts_with("POST /v1/hosts/enrol "), "{request_line}");
    let request: HostEnrol = serde_json::from_slice(&body).map_err(io::Error::other)?;
    let reply = json!({
        "architecture": request.architecture,
        "cpuCount": request.cpu_count,
        "createdAt": 1_700_000_000_i64,
        "health": "Healthy",
        "hostId": "host-1",
        "labels": [],
        "memoryBytes": request.memory_bytes,
        "name": request.name,
        "publicKey": request.public_key,
        "reportedHealth": "Healthy",
        "state": "Enrolled",
        "supervisorVersion": request.supervisor_version,
        "tenantId": "tenant-1",
        "updatedAt": 1_700_000_000_i64,
    })
    .to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{reply}",
        reply.len()
    );
    stream.write_all(response.as_bytes()).await?;
    stream.shutdown().await?;
    Ok(request)
}

fn enrol_command(home: &Path, state: &Path, address: std::net::SocketAddr, token_file: &Path) -> Command {
    let mut enrol = Command::new(BINARY);
    enrol
        .env_clear()
        .env("HOME", home)
        .env("TUMPEL_SUPERVISOR_DIR", state)
        .args(["enrol", "--endpoint", &format!("http://{address}"), "--token-file"])
        .arg(token_file)
        .args(["--name", "test-host"])
        .kill_on_drop(true);
    enrol
}

async fn first_report(control_plane: &TcpListener) -> io::Result<Value> {
    let (mut stream, _) = control_plane.accept().await?;
    let (request_line, body) = read_request(&mut stream).await?;
    assert!(
        request_line.starts_with("POST /v1/hosts/host-1/heartbeat "),
        "{request_line}"
    );
    serde_json::from_slice(&body).map_err(io::Error::other)
}

#[tokio::test]
async fn enrol_writes_runtime_defaults_with_131072_mib_overlay() {
    let dir = TestDir::new("default-overlay").expect("test directory");
    let state = dir.root.join("state");
    let home = dir.root.join("home");
    fs::create_dir_all(&home).expect("creating home directory");
    let token_file = dir.root.join("enrolment.token");
    fs::write(&token_file, "test-enrolment-token\n").expect("writing token file");

    let control_plane = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binding enrolment listener");
    let address = control_plane.local_addr().expect("listener address");

    let server = tokio::spawn(async move {
        let (mut stream, _) = control_plane.accept().await.expect("enrolment connection");
        let request = answer_enrolment(&mut stream).await.expect("enrolment exchange");
        assert_eq!(request.enrolment_token.as_str(), "test-enrolment-token");
    });

    let output = tokio::time::timeout(
        Duration::from_secs(10),
        enrol_command(&home, &state, address, &token_file).output(),
    )
    .await
    .expect("enrol completes within timeout")
    .expect("enrol exits");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(output.status.success(), "{stderr}");
    tokio::time::timeout(Duration::from_secs(5), server)
        .await
        .expect("enrolment server finishes within timeout")
        .expect("enrolment server handled request");

    let raw = fs::read_to_string(state.join("runtime.json")).expect("reading runtime.json");
    let written: Value = serde_json::from_str(&raw).expect("runtime.json is JSON");
    assert_eq!(written["overlayMib"], json!(131_072));
    let runtime: SupervisorRuntime = serde_json::from_str(&raw).expect("runtime.json matches SupervisorRuntime");
    assert_eq!(runtime.overlay_mib, 131_072);
    assert_eq!(i64::from(runtime.overlay_mib), BoxDiskLimit::DEFAULT_MIB);
    let max = BoxDiskLimit::try_from(BoxDiskLimit::MAX_MIB).expect("max box disk limit");
    assert_eq!(i64::from(max), 262_144);
}

#[tokio::test]
async fn a_refused_enrolment_tells_the_fix_and_leaves_the_machine_unenrolled() {
    let dir = TestDir::new("refused").expect("test directory");
    let state = dir.root.join("state");
    let token_file = dir.root.join("enrolment.token");
    fs::write(&token_file, "spent-token\n").expect("writing token file");
    let supervisor_api = TcpListener::bind("127.0.0.1:0").await.expect("binding the listener");
    let address = supervisor_api.local_addr().expect("listener address");
    let enrol = enrol_command(&dir.root, &state, address, &token_file)
        .stderr(Stdio::piped())
        .spawn()
        .expect("enrol starts");

    let (mut stream, _) = supervisor_api.accept().await.expect("enrolment connection");
    read_request(&mut stream).await.expect("enrolment request");
    let problem = r#"{"code":"EnrolmentTokenSpent","title":"Token refused","detail":"It was used before","fix":"Mint a new one"}"#;
    let head = format!("HTTP/1.1 401 Unauthorized\r\ncontent-length: {}\r\n\r\n", problem.len());
    stream.write_all((head + problem).as_bytes()).await.expect("refusal");

    let refused = enrol.wait_with_output().await.expect("enrol exits");
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(!refused.status.success(), "{stderr}");
    assert!(
        stderr.contains("Token refused: It was used before. Mint a new one"),
        "{stderr}"
    );
    assert!(!state.join("supervisor.json").exists(), "{stderr}");
}

#[tokio::test]
async fn a_host_enrolled_on_a_clean_machine_runs_and_reports() {
    let dir = TestDir::new("enrol-then-run").expect("test directory");
    let state = dir.root.join("state");
    let home = dir.root.join("home");
    fs::create_dir_all(home.join(".config/systemd/user")).expect("creating the systemd user unit directory");
    let bin = dir.root.join("bin");
    fs::create_dir_all(&bin).expect("creating the stand-in bin directory");
    fs::write(bin.join("systemctl"), "#!/bin/sh\nexit 0\n").expect("writing a stand-in for systemctl");
    fs::set_permissions(bin.join("systemctl"), fs::Permissions::from_mode(0o755)).expect("making systemctl runnable");
    let path = format!("{}:/usr/bin:/bin", bin.display());
    let token_file = dir.root.join("enrolment.token");
    fs::write(&token_file, "test-enrolment-token\n").expect("writing token file");

    let control_plane = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binding the control plane listener");
    let address = control_plane.local_addr().expect("listener address");

    let enrol = enrol_command(&home, &state, address, &token_file)
        .env("PATH", &path)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("enrol starts");
    let enrolled = tokio::time::timeout(Duration::from_secs(10), async {
        let (mut stream, _) = control_plane.accept().await?;
        let request = answer_enrolment(&mut stream).await?;
        assert_eq!(request.enrolment_token.as_str(), "test-enrolment-token");
        enrol.wait_with_output().await
    })
    .await
    .expect("enrol completes within timeout")
    .expect("enrolment exchange and enrol exit");
    assert!(
        enrolled.status.success(),
        "{}",
        String::from_utf8_lossy(&enrolled.stderr)
    );

    let mut run = Command::new(BINARY)
        .env_clear()
        .env("HOME", &home)
        .env("PATH", &path)
        .env("TUMPEL_SUPERVISOR_DIR", &state)
        .arg("run")
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .expect("run starts");
    let report = tokio::time::timeout(Duration::from_secs(30), first_report(&control_plane)).await;
    run.start_kill().expect("stopping run");
    let ran = run.wait_with_output().await.expect("run exits");
    assert!(
        matches!(report, Ok(Ok(_))),
        "run sent no report within 30 s ({report:?}): {}",
        String::from_utf8_lossy(&ran.stderr)
    );
}

#[tokio::test]
async fn an_echo_runs_without_systemd_or_kvm_and_reports_room_for_a_box() {
    let dir = TestDir::new("echo").expect("test directory");
    let state = dir.root.join("state");
    let token_file = dir.root.join("enrolment.token");
    fs::write(&token_file, "test-enrolment-token\n").expect("writing token file");
    let control_plane = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("binding the control plane listener");
    let address = control_plane.local_addr().expect("listener address");
    let mut enrol = enrol_command(&dir.root, &state, address, &token_file)
        .spawn()
        .expect("enrol starts");
    let (mut stream, _) = control_plane.accept().await.expect("enrolment connection");
    answer_enrolment(&mut stream).await.expect("enrolment exchange");
    assert!(enrol.wait().await.expect("enrol exits").success());

    let _run = Command::new(BINARY)
        .env_clear()
        .env("HOME", &dir.root)
        .env("TUMPEL_SUPERVISOR_DIR", &state)
        .args(["run", "--echo"])
        .kill_on_drop(true)
        .spawn()
        .expect("run starts");
    let report = tokio::time::timeout(Duration::from_secs(30), first_report(&control_plane))
        .await
        .expect("a report within 30 s")
        .expect("a readable report");
    let figures = report.to_string();
    assert!(figures.contains("\"memoryAvailableMib\":65536"), "{figures}");
    assert!(figures.contains("\"memoryBudgetMib\":65536"), "{figures}");
}
