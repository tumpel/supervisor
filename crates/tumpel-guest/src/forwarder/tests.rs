use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use serde_json::{json, Value};
use tumpel_guest::credential_file::CredentialRedaction;

use super::{
    destination, fresh, parse_head, steer_answer, Forwarder, RequestRoute, Token, CONNECTOR_MARGIN, GITHUB_MARGIN,
};

const CONNECTOR: &str = "01HZY8Q6V0M1C2D3E4F5G6H7J8";

pub(crate) fn upstream(answers: Vec<(&'static str, String)>) -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the fake upstream binds");
    let port = listener.local_addr().expect("the fake upstream has an address").port();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&seen);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.expect("the fake upstream accepts");
            let request = read_request(&mut stream);
            let path = request.split_whitespace().nth(1).unwrap_or_default().to_string();
            recorded.lock().expect("the record lock").push(request);
            let answer = answers.iter().find(|(prefix, _)| path.starts_with(prefix)).map_or_else(
                || "HTTP/1.1 404 Not Found\r\nconnection: close\r\ncontent-length: 0\r\n\r\n".to_string(),
                |(_, answer)| answer.clone(),
            );
            stream.write_all(answer.as_bytes()).expect("the fake upstream answers");
        }
    });
    (port, seen)
}

fn request_complete(bytes: &[u8]) -> bool {
    let text = String::from_utf8_lossy(bytes);
    let Some((head, body)) = text.split_once("\r\n\r\n") else {
        return false;
    };
    let length = head
        .lines()
        .find_map(|line| {
            line.to_lowercase()
                .strip_prefix("content-length:")
                .map(|value| value.trim().parse::<usize>())
        })
        .map_or(0, |length| length.expect("a numeric content-length"));
    body.len() >= length
}

pub(crate) fn connector(id: &str, upstream: u16) -> Value {
    json!({
        "connectorId": id,
        "url": format!("http://127.0.0.1:{upstream}/mcp"),
        "tokenUrl": format!("http://127.0.0.1:{upstream}/token"),
        "tokenCredential": "c".repeat(43),
    })
}

pub(crate) fn account(owner: &str, upstream: u16) -> Value {
    json!({
        "owner": owner,
        "tokenUrl": format!("http://127.0.0.1:{upstream}/{owner}"),
        "tokenCredential": "g".repeat(43),
    })
}

pub(crate) fn begin(
    forwarder: &Forwarder,
    connector: &Value,
    accounts: &Value,
) -> Result<Arc<CredentialRedaction>, String> {
    let grant = serde_json::from_value(json!({
        "credentialHandoverId": "grant-1",
        "expiresAt": "2026-11-14T12:00:00+01:00",
        "variables": [],
        "connectors": [connector],
        "gitHubAccounts": accounts,
    }))
    .expect("the grant reads");
    let redaction = Arc::new(CredentialRedaction::new(&grant, None)?);
    forwarder.begin(&grant, &redaction)?;
    Ok(redaction)
}

fn get(port: u16, path: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("the forwarder accepts");
    write!(stream, "GET {path} HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\n\r\n").expect("the request writes");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("the answer reads");
    answer
}

fn call(port: u16, extra: &str) -> String {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).expect("the forwarder accepts");
    let body = r#"{"jsonrpc":"2.0","id":1,"method":"tools/list"}"#;
    write!(
        stream,
        "POST /connectors/{CONNECTOR} HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\ncontent-type: application/json\r\nmcp-session-id: s-1\r\n{extra}content-length: {}\r\n\r\n{body}",
        body.len()
    )
    .expect("the request writes");
    let mut answer = String::new();
    stream.read_to_string(&mut answer).expect("the answer reads");
    answer
}

pub(crate) fn token_answer(token: &str) -> String {
    let expires_at = (Utc::now() + TimeDelta::hours(1)).to_rfc3339();
    json_answer("200 OK", &json!({ "accessToken": token, "expiresAt": expires_at }))
}

pub(crate) fn github_down() -> String {
    let problem = json!({
        "code": "ConnectorRefreshFailed",
        "title": "GitHub token not minted",
        "detail": "GitHub answered 404: gone",
        "fix": "Run the command again",
    });
    json_answer("503 Service Unavailable", &problem)
}

pub(crate) fn token_route_gone() -> String {
    let problem = json!({
        "code": "NotFound",
        "title": "Not found",
        "detail": "the control plane has no such route",
        "fix": "Check the path",
    });
    json_answer("404 Not Found", &problem)
}

fn json_answer(status: &str, body: &Value) -> String {
    let body = body.to_string();
    format!(
        "HTTP/1.1 {status}\r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
        body.len()
    )
}

#[test]
fn a_connector_token_is_fetched_again_at_30_seconds_left_and_a_github_token_at_30_minutes() {
    let now = Utc::now();
    let expiring = |seconds| Token {
        value: "t".to_string(),
        expires_at: Some((now + TimeDelta::seconds(seconds)).fixed_offset()),
    };
    assert!(fresh(&expiring(31), CONNECTOR_MARGIN, now));
    assert!(!fresh(&expiring(30), CONNECTOR_MARGIN, now));
    assert!(fresh(&expiring(1801), GITHUB_MARGIN, now));
    assert!(!fresh(&expiring(1800), GITHUB_MARGIN, now));
    assert!(fresh(
        &Token {
            value: "t".to_string(),
            expires_at: None
        },
        CONNECTOR_MARGIN,
        now
    ));
}

#[test]
fn a_process_gets_a_kept_token_that_redaction_already_knows() {
    let (port, seen) = upstream(vec![
        ("/own", token_answer("ghs_own-account")),
        ("/token", token_answer("tumpel-access")),
    ]);
    let forwarder = Forwarder::listen(0, Duration::from_secs(10)).expect("the forwarder starts");
    let redaction = begin(&forwarder, &connector("tumpel", port), &json!([account("own", port)])).expect("a turn");

    for (path, token, shown) in [
        ("/github/token", "ghs_own-account", "[redacted GITHUB_TOKEN]"),
        ("/github/Own/token", "ghs_own-account", "[redacted GITHUB_TOKEN]"),
        ("/token", "tumpel-access", "[redacted TUMPEL_TOKEN]"),
    ] {
        let answer = get(forwarder.port, path);
        assert!(answer.starts_with("HTTP/1.1 200"), "{path}: {answer}");
        assert!(answer.ends_with(&format!("\r\n\r\n{token}")), "{path}: {answer}");
        assert_eq!(redaction.apply(token), shown, "{path}");
    }

    let seen = seen.lock().expect("the record lock");
    assert_eq!(seen.len(), 2, "one fetch for each account: {seen:?}");
    assert!(
        seen[0].contains(&format!("authorization: Bearer {}", "g".repeat(43))),
        "{seen:?}"
    );
    forwarder.end().expect("the turn ends");
    let idle = get(forwarder.port, "/github/own/token");
    assert!(idle.contains("No turn is running"), "{idle}");
}

#[test]
fn a_github_token_that_is_short_endless_refused_or_for_another_account_is_not_handed_out() {
    let short = (Utc::now() + TimeDelta::minutes(29)).to_rfc3339();
    let (port, _) = upstream(vec![
        (
            "/short",
            json_answer("200 OK", &json!({ "accessToken": "ghs_short", "expiresAt": short })),
        ),
        (
            "/endless",
            json_answer("200 OK", &json!({ "accessToken": "ghs_endless" })),
        ),
        ("/down", github_down()),
    ]);
    let forwarder = Forwarder::listen(0, Duration::from_secs(10)).expect("the forwarder starts");
    let accounts = ["short", "endless", "down"].map(|owner| account(owner, port));
    begin(&forwarder, &connector("tumpel", port), &json!(accounts)).expect("the turn begins");

    for (path, status, reason) in [
        ("/github/short/token", 503, "under 30 minutes left"),
        ("/github/endless/token", 503, "missing field"),
        ("/github/down/token", 503, "GitHub answered 404: gone"),
        ("/github/acme/token", 404, "no GitHub App installation"),
        ("/github/../token", 404, "no GitHub App installation"),
    ] {
        let answer = get(forwarder.port, path);
        assert!(answer.starts_with(&format!("HTTP/1.1 {status}")), "{path}: {answer}");
        assert!(answer.contains(reason), "{path}: {answer}");
        assert!(!answer.contains("ghs_"), "{path}: {answer}");
    }
}

#[test]
fn a_browser_and_a_call_outside_a_turn_are_refused() {
    let forwarder = Forwarder::listen(0, Duration::from_secs(10)).expect("the forwarder starts");
    let forwarder_port = forwarder.port;
    let browser = call(forwarder_port, "origin: http://127.0.0.1:3000\r\n");
    assert!(browser.starts_with("HTTP/1.1 403"), "{browser}");
    let idle = call(forwarder_port, "");
    assert!(idle.starts_with("HTTP/1.1 409"), "{idle}");
    assert!(idle.contains("ConnectorTurnNotRunning"), "{idle}");
}

#[test]
fn a_call_carries_the_fetched_token_upstream_and_streams_the_answer_back() {
    let (port, seen) = upstream(vec![
        ("/token", token_answer("access-1")),
        (
            "/mcp",
            "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-type: text/event-stream\r\nmcp-session-id: s-1\r\ncontent-length: 23\r\n\r\ndata: {\"result\":\"ok\"}\n\n".to_string(),
        ),
    ]);
    let forwarder = Forwarder::listen(0, Duration::from_secs(10)).expect("the forwarder starts");
    let forwarder_port = forwarder.port;
    begin(&forwarder, &connector(CONNECTOR, port), &json!([])).expect("the turn begins");
    let first = call(forwarder_port, "");
    let second = call(forwarder_port, "");
    assert!(first.starts_with("HTTP/1.1 200"), "{first}");
    assert!(first.contains("content-type: text/event-stream"), "{first}");
    assert!(first.contains("data: {\"result\":\"ok\"}"), "{first}");
    assert!(second.starts_with("HTTP/1.1 200"), "{second}");
    let seen = seen.lock().expect("the record lock");
    let fetches: Vec<&String> = seen
        .iter()
        .filter(|request| request.starts_with("POST /token"))
        .collect();
    assert_eq!(fetches.len(), 1, "{seen:?}");
    assert!(
        fetches[0].contains(&format!("authorization: Bearer {}", "c".repeat(43))),
        "{seen:?}"
    );
    let calls: Vec<&String> = seen.iter().filter(|request| request.starts_with("POST /mcp")).collect();
    assert_eq!(calls.len(), 2, "{seen:?}");
    assert!(calls[0].contains("authorization: Bearer access-1"), "{seen:?}");
    assert!(calls[0].contains("mcp-session-id: s-1"), "{seen:?}");
    assert!(!calls[0].contains(&format!("127.0.0.1:{forwarder_port}")), "{seen:?}");
}

#[test]
fn an_upstream_refusal_fails_the_call_without_the_oauth_challenge() {
    let (port, _) = upstream(vec![
        ("/token", token_answer("access-1")),
        (
            "/mcp",
            "HTTP/1.1 401 Unauthorized\r\nconnection: close\r\nwww-authenticate: Bearer resource_metadata=\"https://x/.well-known\"\r\ncontent-length: 0\r\n\r\n".to_string(),
        ),
    ]);
    let forwarder = Forwarder::listen(0, Duration::from_secs(10)).expect("the forwarder starts");
    let forwarder_port = forwarder.port;
    begin(&forwarder, &connector(CONNECTOR, port), &json!([])).expect("the turn begins");
    let refused = call(forwarder_port, "");
    assert!(refused.starts_with("HTTP/1.1 502"), "{refused}");
    assert!(refused.contains("ConnectorAuthRefused"), "{refused}");
    assert!(!refused.to_lowercase().contains("www-authenticate"), "{refused}");
    forwarder.end().expect("the turn ends");
    assert!(call(forwarder_port, "").contains("ConnectorTurnNotRunning"));
}

pub(crate) fn read_request(stream: &mut impl Read) -> String {
    let mut bytes = Vec::new();
    let mut buffer = [0u8; 8192];
    while !request_complete(&bytes) {
        let read = stream.read(&mut buffer).expect("the fake upstream reads");
        assert!(read > 0, "the request ended early");
        bytes.extend_from_slice(&buffer[..read]);
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

fn token_server(listener: &TcpListener) {
    let mut stream = listener
        .incoming()
        .next()
        .expect("a token fetch")
        .expect("the token fetch connects");
    read_request(&mut stream);
    stream
        .write_all(token_answer("access-1").as_bytes())
        .expect("the token answers");
}

#[test]
fn an_upstream_that_sends_no_first_byte_within_the_budget_fails_the_call_unreachable() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the fake upstream binds");
    let port = listener.local_addr().expect("the fake upstream has an address").port();
    let (keep, kept) = mpsc::channel::<TcpStream>();
    std::thread::spawn(move || {
        token_server(&listener);
        let mut stream = listener.incoming().next().expect("a call").expect("the call connects");
        read_request(&mut stream);
        keep.send(stream).expect("the silent upstream holds its connection");
    });
    let forwarder = Forwarder::listen(0, Duration::from_millis(300)).expect("the forwarder starts");
    let forwarder_port = forwarder.port;
    begin(&forwarder, &connector(CONNECTOR, port), &json!([])).expect("the turn begins");
    let answer = call(forwarder_port, "");
    assert!(answer.starts_with("HTTP/1.1 502"), "{answer}");
    assert!(answer.contains("ConnectorUnreachable"), "{answer}");
    drop(kept);
}

#[test]
fn a_harness_that_hangs_up_mid_stream_closes_the_upstream_stream() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the fake upstream binds");
    let port = listener.local_addr().expect("the fake upstream has an address").port();
    let (closed, upstream_closed) = mpsc::channel();
    std::thread::spawn(move || {
        token_server(&listener);
        let mut stream = listener.incoming().next().expect("a call").expect("the call connects");
        read_request(&mut stream);
        stream
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ntransfer-encoding: chunked\r\n\r\n6\r\ndata:\n\r\n")
            .expect("the stream starts");
        let ended = loop {
            std::thread::sleep(Duration::from_millis(20));
            if let Err(error) = stream.write_all(b"2\r\n:\n\r\n").and_then(|()| stream.flush()) {
                break error;
            }
        };
        closed
            .send(ended.kind())
            .expect("the upstream reports its stream closed");
    });
    let forwarder = Forwarder::listen(0, Duration::from_secs(10)).expect("the forwarder starts");
    let forwarder_port = forwarder.port;
    begin(&forwarder, &connector(CONNECTOR, port), &json!([])).expect("the turn begins");
    let mut harness = TcpStream::connect(("127.0.0.1", forwarder_port)).expect("the forwarder accepts");
    write!(
        harness,
        "GET /connectors/{CONNECTOR} HTTP/1.1\r\nhost: 127.0.0.1:{forwarder_port}\r\naccept: text/event-stream\r\n\r\n"
    )
    .expect("the request writes");
    let mut first = [0u8; 64];
    let read = harness.read(&mut first).expect("the stream answers");
    assert!(String::from_utf8_lossy(&first[..read]).starts_with("HTTP/1.1 200"));
    drop(harness);
    let kind = upstream_closed
        .recv_timeout(Duration::from_secs(5))
        .expect("the upstream stream closes once the harness hangs up");
    assert!(
        matches!(
            kind,
            std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
        ),
        "{kind:?}"
    );
}

#[test]
fn only_a_public_https_destination_takes_a_credential() {
    assert!(destination("https://mcp.example.com/mcp", "connector URL", "A1").is_ok());
    for refused in [
        "http://mcp.example.com/mcp",
        "https://10.1.2.3/mcp",
        "https://169.254.169.254/token",
        "https://[fd00::1]/mcp",
        "ftp://mcp.example.com/mcp",
    ] {
        let error = destination(refused, "connector URL", "A1").expect_err(refused);
        assert!(error.contains("public HTTPS"), "{error}");
    }
}

#[test]
fn an_upstream_error_or_foreign_redirect_reaches_the_harness_only_as_a_problem() {
    let (port, _) = upstream(vec![
        ("/token", token_answer("access-1")),
        (
            "/mcp",
            "HTTP/1.1 500 Internal Server Error\r\nconnection: close\r\nx-provider-trace: abc\r\ncontent-type: text/html\r\ncontent-length: 23\r\n\r\n<pre>stack trace</pre>\n".to_string(),
        ),
    ]);
    let forwarder = Forwarder::listen(0, Duration::from_secs(10)).expect("the forwarder starts");
    let forwarder_port = forwarder.port;
    begin(&forwarder, &connector(CONNECTOR, port), &json!([])).expect("the turn begins");
    let failed = call(forwarder_port, "");
    assert!(failed.starts_with("HTTP/1.1 500"), "{failed}");
    assert!(failed.contains("ConnectorUnreachable"), "{failed}");
    assert!(
        !failed.contains("stack trace") && !failed.contains("x-provider-trace"),
        "{failed}"
    );
    forwarder.end().expect("the turn ends");

    let (port, _) = upstream(vec![
        ("/token", token_answer("access-1")),
        (
            "/mcp",
            "HTTP/1.1 307 Temporary Redirect\r\nconnection: close\r\nlocation: https://elsewhere.example.com/mcp\r\ncontent-length: 0\r\n\r\n".to_string(),
        ),
    ]);
    begin(&forwarder, &connector(CONNECTOR, port), &json!([])).expect("the next turn begins");
    let redirected = call(forwarder_port, "");
    assert!(redirected.starts_with("HTTP/1.1 502"), "{redirected}");
    assert!(!redirected.contains("elsewhere.example.com"), "{redirected}");
}

#[test]
fn a_turn_end_cancels_its_calls_and_a_late_token_never_reaches_the_next_turn() {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the fake upstream binds");
    let port = listener.local_addr().expect("the fake upstream has an address").port();
    let (fetched, first_fetch) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&seen);
    std::thread::spawn(move || {
        let mut slow = listener
            .incoming()
            .next()
            .expect("turn A's fetch")
            .expect("it connects");
        read_request(&mut slow);
        fetched.send(()).expect("the first fetch is reported");
        let mut fast = listener
            .incoming()
            .next()
            .expect("turn B's fetch")
            .expect("it connects");
        read_request(&mut fast);
        fast.write_all(token_answer("access-B").as_bytes())
            .expect("turn B's token answers");
        let mut call = listener.incoming().next().expect("turn B's call").expect("it connects");
        recorded.lock().expect("the record lock").push(read_request(&mut call));
        call.write_all(
            b"HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-type: application/json\r\ncontent-length: 2\r\n\r\n{}",
        )
        .expect("turn B's call answers");
        released.recv().expect("the test releases turn A's fetch");
        if let Err(error) = slow.write_all(token_answer("access-A").as_bytes()) {
            assert!(
                matches!(
                    error.kind(),
                    std::io::ErrorKind::BrokenPipe | std::io::ErrorKind::ConnectionReset
                ),
                "{error}"
            );
        }
    });
    let forwarder = Forwarder::listen(0, Duration::from_secs(10)).expect("the forwarder starts");
    let forwarder_port = forwarder.port;
    begin(&forwarder, &connector(CONNECTOR, port), &json!([])).expect("turn A begins");
    let turn_a = std::thread::spawn(move || call(forwarder_port, ""));
    first_fetch
        .recv_timeout(Duration::from_secs(5))
        .expect("turn A fetches a token");
    forwarder.end().expect("turn A ends at once, its call cancelled");
    assert!(!turn_a.join().expect("turn A's caller").starts_with("HTTP/1.1 200"));
    begin(&forwarder, &connector(CONNECTOR, port), &json!([])).expect("turn B begins");
    let turn_b = call(forwarder_port, "");
    release.send(()).expect("turn A's fetch is released");
    assert!(turn_b.starts_with("HTTP/1.1 200"), "{turn_b}");
    let seen = seen.lock().expect("the record lock");
    assert!(seen[0].contains("authorization: Bearer access-B"), "{seen:?}");
}

#[test]
fn the_route_written_for_a_uuid_connector_parses_back_to_its_id() {
    let id = "3f2b8c1e-9d4a-4e7b-a1c6-5f0e2d9b7a84";
    let forwarder = Forwarder::listen(0, Duration::from_secs(10)).expect("the forwarder starts");
    let port = forwarder.port;
    let url = forwarder.route(id);
    let path = url
        .strip_prefix(&format!("http://127.0.0.1:{port}"))
        .expect("the route is on the forwarder's port");
    let request = format!("POST {path} HTTP/1.1\r\nhost: 127.0.0.1:{port}\r\n\r\n");
    let parsed = parse_head(request.as_bytes(), port);
    assert!(matches!(parsed, Ok(super::Head { route: RequestRoute::Connector(parsed), .. }) if parsed == id));
}

#[test]
fn a_steer_is_context_after_a_tool_call_and_blocks_the_end_of_a_turn() {
    let text = "The person steering this turn says:\n\nuse pnpm\n\nskip the docs";
    for event in ["PostToolUse", "PostToolUseFailure"] {
        assert_eq!(
            steer_answer(event, &["use pnpm", "skip the docs"]),
            json!({ "hookSpecificOutput": { "hookEventName": event, "additionalContext": text } })
        );
        assert_eq!(steer_answer(event, &[]), json!({}));
    }
    assert_eq!(
        steer_answer("Stop", &["use pnpm", "skip the docs"]),
        json!({ "decision": "block", "reason": text })
    );
    assert_eq!(steer_answer("Stop", &[]), json!({}));
}
