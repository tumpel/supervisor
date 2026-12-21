use std::ffi::CString;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::os::fd::OwnedFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};

use serde_json::{json, Value};
use tumpel_guest::{encode, Decoder};
use tumpel_protocol::types::{GuestClaudeSetupStart, GuestHarness, GuestMessage};

use super::run;
use crate::memory::Confinement;

const PROMPT: &str = "printf '\\nPlease visit the following URL to authorize the application:\\n\\nhttps://accounts.google.com/o/oauth2/v2/auth?code_challenge=x1Y2&state=s7&client_id=681255809395.apps.googleusercontent.com\\n\\nEnter the authorization code: '\nread code\n";

fn home(name: &str, script: &str) -> PathBuf {
    let home = std::env::temp_dir().join(format!("tumpel-setup-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&home);
    std::fs::create_dir_all(&home).expect("the test home is created");
    let login = home.join("login");
    std::fs::write(&login, format!("#!/bin/sh\n{script}")).expect("the login script is written");
    std::fs::set_permissions(&login, std::fs::Permissions::from_mode(0o755)).expect("the login script is executable");
    home
}

fn token_url() -> (String, std::thread::JoinHandle<Value>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the token URL binds");
    let port = listener.local_addr().expect("the token URL has an address").port();
    let posted = std::thread::spawn(move || {
        let (stream, _) = listener.accept().expect("the token URL accepts");
        let mut reader = BufReader::new(stream);
        let mut length = 0;
        loop {
            let mut line = String::new();
            reader.read_line(&mut line).expect("the request header reads");
            if line.trim().is_empty() {
                break;
            }
            if let Some(value) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                length = value.trim().parse().expect("the content length is a number");
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).expect("the request body reads");
        reader
            .get_mut()
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\n{}")
            .expect("the token URL answers");
        serde_json::from_slice(&body).expect("the request body is JSON")
    });
    (format!("http://127.0.0.1:{port}/token"), posted)
}

fn setup(home: &Path, token_url: &str, mint_budget_seconds: u32, harness: &str, protocol: &str) -> Vec<Value> {
    let config: GuestHarness = serde_json::from_value(json!({
        "harness": harness, "harnessVersion": "1.0.0", "protocol": protocol,
        "command": [home.join("login")], "workingDirectory": home, "cloneSeconds": 120,
        "environment": { "PATH": "/usr/bin:/bin", "HOME": home, "LANG": "C.UTF-8" },
        "fixedVariables": [{ "name": "GOOGLE_GENAI_USE_GCA", "value": "true" }],
    }))
    .expect("the test config matches GuestHarness");
    let start: GuestClaudeSetupStart = serde_json::from_value(json!({
        "type": "ClaudeSetupStart", "claudeSetupId": "setup-1", "tenantId": "tenant-1",
        "tokenUrl": token_url, "tokenCredential": "c".repeat(43),
    }))
    .expect("the test start matches GuestClaudeSetupStart");
    let score = home.join("oom_score_adj");
    std::fs::write(&score, "0").expect("the score file is written");
    let confinement = Confinement::Score {
        score: CString::new(score.to_string_lossy().as_bytes()).expect("the score path has no NUL"),
    };
    let (guest, mut host) = UnixStream::pair().expect("the host channel opens");
    let code = json!({ "type": "ClaudeSetupCode", "claudeSetupId": "setup-1", "code": "4/0Ab-code", "mintBudgetSeconds": mint_budget_seconds });
    host.write_all(&encode(&code).expect("the code encodes"))
        .expect("the host sends the code");
    let mut stream = File::from(OwnedFd::from(guest));
    run(&start, &config, &confinement, &mut stream, &mut Decoder::default()).expect("the setup runs");
    drop(stream);
    let mut wire = Vec::new();
    host.read_to_end(&mut wire).expect("the host reads the guest's frames");
    let mut decoder = Decoder::default();
    decoder.push(&wire);
    let mut sent = Vec::new();
    while let Some(message) = decoder.take::<GuestMessage>().expect("the frames decode") {
        let mut message = serde_json::to_value(message).expect("the frame encodes");
        if let Some(fields) = message.as_object_mut() {
            fields.remove("claudeSetupId");
        }
        sent.push(message);
    }
    sent
}

#[test]
fn a_gemini_sign_in_types_the_code_and_posts_oauth_creds_without_an_expiry() {
    let home = home(
        "signed-in",
        &format!("printf '%s\\n' \"NO_BROWSER=$NO_BROWSER\" \"$(cat \"$HOME/.gemini/settings.json\")\" > \"$HOME/seen\"\n{PROMPT}printf '%s\\n' \"$code\" >> \"$HOME/seen\"\nprintf '%s' '{{\"access_token\":\"ya29.a\",\"refresh_token\":\"1//r\",\"expiry_date\":1795000000000}}' > \"$HOME/.gemini/oauth_creds.json\"\nexec sleep 60\n"),
    );
    let (url, posted) = token_url();
    let sent = setup(&home, &url, 30, "Gemini", "GeminiStreamJson");
    assert_eq!(
        sent,
        vec![
            json!({ "type": "ClaudeSetupUrl", "signInUrl": "https://accounts.google.com/o/oauth2/v2/auth?code_challenge=x1Y2&state=s7&client_id=681255809395.apps.googleusercontent.com" }),
            json!({ "type": "ClaudeSetupStored" }),
        ]
    );
    assert_eq!(
        std::fs::read_to_string(home.join("seen")).expect("the fake gemini wrote what it saw"),
        "NO_BROWSER=true\n{\"security\":{\"auth\":{\"selectedType\":\"oauth-personal\"}}}\n4/0Ab-code\n"
    );
    assert_eq!(
        posted.join().expect("the token URL saw the post"),
        json!({ "tenantId": "tenant-1", "value": "{\"access_token\":\"ya29.a\",\"refresh_token\":\"1//r\",\"expiry_date\":1795000000000}" })
    );
}

#[test]
fn antigravity_passes_the_code_to_acp_login_and_posts_the_cli_file_after_exit() {
    let home = home(
        "antigravity-login",
        r#"test "$*" = "acp --login" || exit 1
printf '%s\n' 'Open this link in a browser to log in with Google:' '  https://accounts.google.com/o/oauth2/auth?state=s8' 'Then paste the authorization code'
read code
test "$code" = '4/0Ab-code' || exit 1
mkdir -p "$HOME/.gemini/antigravity-cli"
printf '%s' '{"token":{"refresh_token":"fake"}}' > "$HOME/.gemini/antigravity-cli/antigravity-oauth-token"
"#,
    );
    let (url, posted) = token_url();
    assert_eq!(
        setup(&home, &url, 30, "Antigravity", "AntigravityStreamJson"),
        [
            json!({ "type": "ClaudeSetupUrl", "signInUrl": "https://accounts.google.com/o/oauth2/auth?state=s8" }),
            json!({ "type": "ClaudeSetupStored" }),
        ],
    );
    assert_eq!(
        posted.join().expect("the credential was posted"),
        json!({ "tenantId": "tenant-1", "value": r#"{"token":{"refresh_token":"fake"}}"# }),
    );
    assert!(!home.join(".gemini/antigravity-cli/antigravity-oauth-token").exists());
}

#[test]
fn antigravity_keeps_the_mint_deadline_after_the_cli_closes_its_terminal() {
    let home = home(
        "antigravity-closed-terminal",
        &format!("{PROMPT}exec <&- >&- 2>&-\nexec /bin/sleep 3\n"),
    );
    let sent = setup(
        &home,
        "http://127.0.0.1:9/token",
        1,
        "Antigravity",
        "AntigravityStreamJson",
    );
    assert_eq!(sent[1]["reason"], "MintTimedOut");
}

#[test]
fn antigravity_distinguishes_a_rejected_code_from_a_failed_login_process() {
    for (name, output, reason) in [
        (
            "bad-code",
            r#"couldn't log in: token exchange failed: oauth2: "invalid_grant" "Malformed auth code.""#,
            "CodeRejected",
        ),
        (
            "provider-down",
            "couldn't log in: token exchange failed: connection reset",
            "ClaudeCodeExited",
        ),
    ] {
        let home = home(name, &format!("{PROMPT}cat <<'EOF'\n{output}\nEOF\nexit 1\n"));
        let sent = setup(
            &home,
            "http://127.0.0.1:9/token",
            5,
            "Antigravity",
            "AntigravityStreamJson",
        );
        assert_eq!(sent[1]["reason"], reason);
    }
}

#[test]
fn oauth_creds_without_a_refresh_token_fail_the_setup() {
    let home = home(
        "no-refresh-token",
        &format!("{PROMPT}printf '%s' '{{\"access_token\":\"ya29.a\"}}' > \"$HOME/.gemini/oauth_creds.json\"\nexec sleep 60\n"),
    );
    let sent = setup(&home, "http://127.0.0.1:9/token", 1, "Gemini", "GeminiStreamJson");
    assert_eq!(sent[1]["type"], "ClaudeSetupFailed");
    assert_eq!(sent[1]["reason"], "MintTimedOut");
}

#[test]
fn a_rejected_code_fails_the_setup_and_stops_gemini_with_its_relaunched_child() {
    let home = home(
        "rejected",
        &format!("echo $$ > \"$HOME/pid\"\ntrap '' HUP\nsleep 60 &\necho $! > \"$HOME/child\"\n{PROMPT}echo 'Failed to authenticate with authorization code: invalid_grant'\nexec sleep 60\n"),
    );
    let sent = setup(&home, "http://127.0.0.1:9/token", 30, "Gemini", "GeminiStreamJson");
    assert_eq!(sent[1]["type"], "ClaudeSetupFailed");
    assert_eq!(sent[1]["reason"], "CodeRejected");
    let pid = std::fs::read_to_string(home.join("pid")).expect("the fake gemini wrote its pid");
    assert!(
        !Path::new(&format!("/proc/{}", pid.trim())).exists(),
        "gemini is stopped"
    );
    let child = std::fs::read_to_string(home.join("child")).expect("the relaunched child wrote its pid");
    let stat = format!("/proc/{}/stat", child.trim());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match std::fs::read_to_string(&stat) {
            Ok(stat) if stat.contains(") Z ") => break,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound || error.raw_os_error() == Some(libc::ESRCH) => {
                break
            }
            Ok(_) => assert!(std::time::Instant::now() < deadline, "the relaunched child is stopped"),
            Err(error) => panic!("reading {stat}: {error}"),
        }
        std::thread::sleep(std::time::Duration::from_millis(50));
    }
}
