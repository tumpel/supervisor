use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::PathBuf;
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tumpel_api::types::{BoxDiskLimit, HostEnrol, SupervisorRuntime};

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

async fn read_enrol_request(stream: &mut TcpStream) -> io::Result<(String, HostEnrol)> {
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
                "the client closed before sending the enrolment request head",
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
                "the client closed before sending the full enrolment request body",
            ));
        }
        body.extend_from_slice(&chunk[..read]);
    }
    let request: HostEnrol = serde_json::from_slice(&body[..length]).map_err(io::Error::other)?;
    Ok((request_line, request))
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
        let (request_line, request) = read_enrol_request(&mut stream).await.expect("enrolment request");
        assert!(request_line.starts_with("POST /v1/hosts/enrol "), "{request_line}");
        assert_eq!(request.enrolment_token.as_str(), "test-enrolment-token");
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
        stream
            .write_all(response.as_bytes())
            .await
            .expect("writing enrolment response");
        stream.shutdown().await.expect("closing enrolment connection");
    });

    let mut enrol = Command::new(BINARY);
    enrol
        .env_clear()
        .env("HOME", &home)
        .env("TUMPEL_SUPERVISOR_DIR", &state)
        .args([
            "enrol",
            "--endpoint",
            &format!("http://{address}"),
            "--token-file",
            token_file.to_str().expect("UTF-8 token file path"),
            "--name",
            "test-host",
        ])
        .kill_on_drop(true);

    let output = tokio::time::timeout(Duration::from_secs(10), enrol.output())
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
