use std::hash::RandomState;
use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::path::Path;
use std::time::Duration;

use serde_json::{json, Value};
use tumpel_protocol::types::{ChannelSnapshotCapture, GuestHarness, GuestTurnStart};

use tumpel_protocol::types::{GuestHarnessProtocol, GuestTurnEndReason};

use crate::forwarder::Forwarder;

use super::{
    answers_no_prompt, capture_limit, ends_turn, environment, exit_reason, harness_session, home_path, launch,
    persona_effort, priced_by_anthropic, prompt_input, reuses, setup_environment, skips, turn_arguments,
    turn_environment, with_effort, without_list_price, HostWatch, Output, Steers,
};

fn start(model: &str, variables: &Value, files: &Value) -> GuestTurnStart {
    serde_json::from_value(json!({
        "type": "TurnStart",
        "turnId": "turn-1",
        "model": model,
        "prompt": "fix the build",
        "credential": {
            "credentialHandoverId": "grant-1",
            "expiresAt": "2026-11-14T12:00:00+01:00",
            "variables": variables,
            "connectors": [],
        },
        "files": files,
        "repository": "https://github.com/acme/app.git",
        "gitAuthorName": "Ticket Worker",
        "gitAuthorEmail": "ticket-worker@acme.test",
        "lastLineSeq": 0,
    }))
    .expect("the test turn matches GuestTurnStart")
}

fn key(value: &str) -> Value {
    json!([{ "name": "ANTHROPIC_API_KEY", "value": value }])
}

fn forwarder() -> Forwarder {
    Forwarder::listen(0, Duration::from_secs(10)).expect("the forwarder starts")
}

fn settings(digest: char) -> Value {
    json!([{ "path": ".claude/settings.json", "digest": digest.to_string().repeat(64), "content": "e30=" }])
}

#[test]
fn typed_persona_files_write_text_directly_and_decode_binary() {
    let home = tempfile::tempdir().expect("a home directory");
    let mut turn = start("claude-sonnet", &json!([]), &json!([]));
    turn.files_with_media_type = serde_json::from_value(json!([
        {
            "path": "settings.json",
            "digest": "a".repeat(64),
            "mediaType": "Application/LD+JSON",
            "content": "{\"ready\":true}\n"
        },
        {
            "path": "archive.zip",
            "digest": "b".repeat(64),
            "mediaType": "application/zip",
            "content": "AP8="
        }
    ]))
    .expect("typed files");
    super::write_files(home.path(), &turn, &[]).expect("write the persona files");
    assert_eq!(
        std::fs::read(home.path().join("settings.json")).expect("read text"),
        b"{\"ready\":true}\n"
    );
    assert_eq!(
        std::fs::read(home.path().join("archive.zip")).expect("read binary"),
        [0, 255]
    );
}

#[test]
fn a_changed_credential_restarts_the_harness_and_an_unchanged_one_does_not() {
    let keys = RandomState::new();
    let running = launch(&keys, &start("claude-sonnet", &key("sk-first"), &json!([])));
    assert!(reuses(
        Some(&running),
        &launch(&keys, &start("claude-sonnet", &key("sk-first"), &json!([])))
    ));
    assert!(!reuses(
        Some(&running),
        &launch(&keys, &start("claude-sonnet", &key("sk-second"), &json!([])))
    ));
    assert!(!reuses(
        Some(&running),
        &launch(&keys, &start("claude-opus", &key("sk-first"), &json!([])))
    ));
    assert!(!reuses(None, &running));
}

#[test]
fn a_changed_connector_set_restarts_the_harness_and_a_new_turn_token_does_not() {
    let keys = RandomState::new();
    let with = |connectors: Value| {
        let mut turn = start("claude-sonnet", &key("sk"), &json!([]));
        turn.credential.connectors = serde_json::from_value(connectors).expect("the connectors read");
        launch(&keys, &turn)
    };
    let connector = |id: &str, token: char| json!({ "connectorId": id, "url": "https://mcp.example.com/mcp", "tokenUrl": "https://t.example.com/token", "tokenCredential": token.to_string().repeat(43) });
    let running = with(json!([connector("A1", 'a')]));
    assert!(reuses(Some(&running), &with(json!([connector("A1", 'b')]))));
    assert!(!reuses(
        Some(&running),
        &with(json!([connector("A1", 'a'), connector("B2", 'a')]))
    ));
    assert!(!reuses(Some(&running), &with(json!([]))));
}

#[test]
fn a_changed_file_set_restarts_the_harness_and_the_same_set_in_another_order_does_not() {
    let keys = RandomState::new();
    let both = json!([
        { "path": ".claude/settings.json", "digest": "a".repeat(64), "content": "e30=" },
        { "path": ".claude/CLAUDE.md", "digest": "b".repeat(64), "content": "aGk=" },
    ]);
    let reordered = json!([
        { "path": ".claude/CLAUDE.md", "digest": "b".repeat(64), "content": "aGk=" },
        { "path": ".claude/settings.json", "digest": "a".repeat(64), "content": "e30=" },
    ]);
    let running = launch(&keys, &start("claude-sonnet", &key("sk"), &both));
    assert!(reuses(
        Some(&running),
        &launch(&keys, &start("claude-sonnet", &key("sk"), &reordered))
    ));
    assert!(!reuses(
        Some(&running),
        &launch(&keys, &start("claude-sonnet", &key("sk"), &settings('a')))
    ));
    let one = launch(&keys, &start("claude-sonnet", &key("sk"), &settings('a')));
    assert!(!reuses(
        Some(&one),
        &launch(&keys, &start("claude-sonnet", &key("sk"), &settings('c')))
    ));
}

#[test]
fn the_harness_environment_holds_every_variable_of_the_grant() {
    let turn = start(
        "claude-sonnet",
        &json!([
            { "name": "CLAUDE_CODE_OAUTH_TOKEN", "value": "token" },
            { "name": "GITHUB_TOKEN", "value": "ghp" },
            { "name": "NPM_TOKEN", "value": "npm" },
        ]),
        &json!([]),
    );
    let config: GuestHarness = serde_json::from_value(json!({
        "harness": "ClaudeCode", "harnessVersion": "1", "protocol": "ClaudeStreamJson",
        "command": ["claude"], "workingDirectory": "/root/workspace", "cloneSeconds": 120,
        "environment": { "PATH": "/usr/bin:/bin", "HOME": "/root", "LANG": "C.UTF-8" },
        "fixedVariables": [
            { "name": "DISABLE_AUTOUPDATER", "value": "1" },
            { "name": "NPM_TOKEN", "value": "fixed" },
        ],
    }))
    .expect("the test config matches GuestHarness");
    let exported = environment(&config, &turn, &forwarder());
    let last = |name: &str| {
        exported
            .iter()
            .rev()
            .find(|(held, _)| held == name)
            .map(|(_, set)| set.as_str())
    };
    assert_eq!(last("DISABLE_AUTOUPDATER"), Some("1"));
    assert_eq!(
        last("NPM_TOKEN"),
        Some("npm"),
        "a grant variable overrides a fixed variable of the same name"
    );
    for (name, value) in [
        ("CLAUDE_CODE_OAUTH_TOKEN", "token"),
        ("GITHUB_TOKEN", "ghp"),
        ("GH_TOKEN", "ghp"),
        ("NPM_TOKEN", "npm"),
        ("HOME", "/root"),
        ("GIT_AUTHOR_NAME", "Ticket Worker"),
        ("GIT_AUTHOR_EMAIL", "ticket-worker@acme.test"),
        ("GIT_COMMITTER_NAME", "Ticket Worker"),
        ("GIT_COMMITTER_EMAIL", "ticket-worker@acme.test"),
    ] {
        assert!(
            exported.iter().any(|(held, set)| held == name && set == value),
            "{name} is missing from the harness environment"
        );
    }
}

#[test]
fn a_persona_file_path_that_climbs_out_of_the_home_is_refused() {
    let home = Path::new("/root");
    assert_eq!(
        home_path(home, ".claude/settings.json"),
        Ok(home.join(".claude/settings.json"))
    );
    assert!(home_path(home, "../etc/passwd").is_err());
    assert!(home_path(home, ".claude/../../etc").is_err());
}

#[test]
fn a_changed_git_identity_restarts_the_harness() {
    let keys = RandomState::new();
    let turn = start("claude-sonnet", &key("sk"), &json!([]));
    let running = launch(&keys, &turn);
    let mut renamed = turn.clone();
    renamed.git_author_name = "Another Worker".parse().expect("a display name");
    assert!(!reuses(Some(&running), &launch(&keys, &renamed)));
    assert!(reuses(Some(&running), &launch(&keys, &turn)));
}

#[test]
fn prebuild_setup_gets_the_image_environment_and_the_credential_variables_only() {
    let turn = start(
        "claude-sonnet",
        &json!([
            { "name": "TUMPEL_SESSION_ID", "value": "S1" },
            { "name": "GITHUB_TOKEN", "value": "ghp" },
            { "name": "NPM_TOKEN", "value": "npm" },
        ]),
        &json!([]),
    );
    let config: GuestHarness = serde_json::from_value(json!({
        "harness": "ClaudeCode", "harnessVersion": "1", "protocol": "ClaudeStreamJson",
        "command": ["claude"], "workingDirectory": "/root/workspace", "cloneSeconds": 120,
        "environment": { "PATH": "/usr/bin:/bin", "HOME": "/root", "LANG": "C.UTF-8" },
        "fixedVariables": [{ "name": "DISABLE_AUTOUPDATER", "value": "1" }],
    }))
    .expect("the test config matches GuestHarness");
    assert_eq!(
        setup_environment(&config, &turn),
        [
            ("PATH", "/usr/bin:/bin"),
            ("HOME", "/root"),
            ("LANG", "C.UTF-8"),
            ("TUMPEL_SESSION_ID", "S1"),
            ("GITHUB_TOKEN", "ghp"),
            ("NPM_TOKEN", "npm"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string()))
    );
}

#[test]
fn a_grant_without_a_github_token_exports_no_credential_helper() {
    let exported = turn_environment(&start("claude-sonnet", &key("sk"), &json!([])));
    for name in ["GH_TOKEN", "GIT_CONFIG_COUNT", "GIT_CONFIG_KEY_0", "GIT_CONFIG_VALUE_0"] {
        assert!(
            exported.iter().all(|(held, _)| held != name),
            "{name} is exported without a GITHUB_TOKEN"
        );
    }
}

#[test]
fn an_account_list_routes_git_and_gh_through_the_forwarder_and_restarts_a_warm_harness() {
    let guest = shell_state(forwarder());
    let keys = RandomState::new();
    let offered = json!([
        { "name": "GITHUB_TOKEN", "value": "ghs_own" },
        { "name": "TUMPEL_GITHUB_TOKENS", "value": "acme=ghs_own umbrella=ghs_other" },
    ]);
    let without = start("m", &offered, &json!([]));
    let with = |credential: char| {
        let mut turn = without.clone();
        turn.credential.git_hub_accounts = serde_json::from_value(json!([{
            "owner": "acme",
            "tokenUrl": "https://tumpel.example.com/v1/turns/turn-1/github-tokens/acme",
            "tokenCredential": credential.to_string().repeat(43),
        }]))
        .expect("the accounts read");
        turn
    };
    let listed = with('c');
    for (turn, routed) in [(&listed, true), (&without, false)] {
        let exported = environment(&guest.config, turn, &guest.forwarder);
        let last = |name: &str| {
            exported
                .iter()
                .rev()
                .find(|(held, _)| held == name)
                .map(|(_, set)| set.clone())
        };
        assert_eq!(
            last("TUMPEL_GITHUB_URL"),
            routed.then(|| guest.forwarder.github_route())
        );
        assert_eq!(last("PATH").is_some_and(|path| path.starts_with(super::GH_DIR)), routed);
        assert_eq!(
            last("GIT_CONFIG_VALUE_0").is_some_and(|helper| helper.contains("TUMPEL_GITHUB_URL")),
            routed
        );
        assert!(
            exported.iter().all(|(_, value)| !value.contains(&"c".repeat(43))),
            "a credential that fetches tokens is in the environment"
        );
    }
    let running = launch(&keys, &listed);
    assert!(reuses(Some(&running), &launch(&keys, &with('d'))));
    assert!(!reuses(Some(&running), &launch(&keys, &without)));
}

#[test]
fn a_pi_turn_ends_when_pi_settles_or_answers_the_prompt_without_a_run() {
    let pi = GuestHarnessProtocol::PiRpc;
    let settled = r#"{"type":"agent_settled","aborted":false}"#;
    let refused =
        r#"{"type":"response","command":"prompt","success":false,"error":"No API key found for openrouter."}"#;
    let handled = r#"{"type":"response","command":"prompt","success":true,"data":{"disposition":"handled"}}"#;
    for line in [settled, refused, handled] {
        assert!(ends_turn(&pi, line), "{line}");
    }
    let started = r#"{"type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}"#;
    let run_ended = r#"{"type":"agent_end","messages":[],"willRetry":true}"#;
    for line in [started, run_ended, r#"{"type":"result"}"#, "not json"] {
        assert!(!ends_turn(&pi, line), "{line}");
    }
}

#[test]
fn a_pi_turn_leaves_out_the_streaming_deltas() {
    let pi = GuestHarnessProtocol::PiRpc;
    let delta = r#"{"type":"message_update","assistantMessageEvent":{"type":"text_delta","delta":"Hi"}}"#;
    let partial = r#"{"type":"tool_execution_update","toolCallId":"call_1","toolName":"bash"}"#;
    assert!(skips(&pi, delta));
    assert!(skips(&pi, partial));
    assert!(!skips(&pi, r#"{"type":"message_end","message":{"role":"assistant"}}"#));
    assert!(skips(
        &pi,
        r#"{"type":"response","command":"set_auto_retry","success":true}"#
    ));
    assert!(!skips(
        &pi,
        r#"{"type":"response","command":"set_auto_retry","success":false,"error":"Unknown command"}"#
    ));
}

#[test]
fn claude_code_thinking_token_ticks_stay_out_of_the_transcript_and_its_messages_and_result_stay_in() {
    let claude = GuestHarnessProtocol::ClaudeStreamJson;
    let tick = r#"{"type":"system","subtype":"thinking_tokens","estimated_tokens":12791,"estimated_tokens_delta":1,"session_id":"ca9a48ec-b580-43de-a965-00ab062e5bb3","uuid":"bbe76aa8-48df-4e0e-89eb-9b7c18e0e41c"}"#;
    let init = r#"{"type":"system","subtype":"init","cwd":"/root/workspace","session_id":"ca9a48ec-b580-43de-a965-00ab062e5bb3","model":"qwen/qwen3.8-27b"}"#;
    let assistant = r#"{"type":"assistant","message":{"id":"msg_UuSLEyhno5vWjtmGCbMW","type":"message","role":"assistant","content":[{"type":"text","text":"on it"}],"model":"qwen/qwen3.8-27b","usage":{"input_tokens":0,"output_tokens":0},"provider":"PrimeIntellect"},"session_id":"ca9a48ec-b580-43de-a965-00ab062e5bb3"}"#;
    let result = r#"{"type":"result","subtype":"success","is_error":false,"total_cost_usd":0.0123,"usage":{"input_tokens":5120,"output_tokens":812}}"#;
    assert!(skips(&claude, tick));
    assert!(!skips(&claude, init));
    assert!(!skips(&claude, assistant));
    assert!(!skips(&claude, result));
    assert!(!skips(&GuestHarnessProtocol::PiRpc, tick));
}

#[test]
fn the_echo_of_the_prompt_stays_out_of_the_transcript_and_the_output_of_a_command_stays_in() {
    let prompt = r#"{"type":"user","message":{"role":"user","content":[{"type":"text","text":"fix the build"}]},"uuid":"d4f916bf-ded6-4565-87f8-f1468232b855","isReplay":true}"#;
    let compacted = r#"{"type":"user","message":{"role":"user","content":"<local-command-stdout>Compacted </local-command-stdout>"},"uuid":"1fdbfa3e-2c44-4f45-9278-0dc5e68626dd","isReplay":true}"#;
    assert!(Steers::default().echoes_prompt(prompt));
    assert!(!Steers::default().echoes_prompt(compacted));
}

#[test]
fn a_claude_code_result_keeps_its_tokens_and_loses_its_list_price_unless_anthropic_bills_the_turn() {
    let openrouter = json!([{ "name": "ANTHROPIC_AUTH_TOKEN", "value": "sk-or-test" }]);
    assert!(!priced_by_anthropic(&start(
        "qwen/qwen3.8-27b",
        &openrouter,
        &json!([])
    )));
    assert!(priced_by_anthropic(&start(
        "claude-opus-5-5",
        &key("sk-ant"),
        &json!([])
    )));
    let result = r#"{"type":"result","total_cost_usd":0.858,"usage":{"input_tokens":5120,"output_tokens":812},"modelUsage":{"qwen/qwen3.8-27b":{"inputTokens":5120,"costUSD":0.858}}}"#;
    let kept: Value = serde_json::from_str(&without_list_price(result.to_string())).expect("the line stays JSON");
    assert_eq!(
        kept,
        json!({"type":"result","usage":{"input_tokens":5120,"output_tokens":812},"modelUsage":{"qwen/qwen3.8-27b":{"inputTokens":5120}}})
    );
    let assistant = r#"{"type":"assistant","total_cost_usd":1}"#;
    assert_eq!(without_list_price(assistant.to_string()), assistant);
}

#[test]
fn a_result_for_a_background_task_notification_does_not_end_the_turn_and_the_real_result_does() {
    let notification = json!({
        "type": "result",
        "subtype": "success",
        "is_error": false,
        "num_turns": 0,
        "total_cost_usd": 0,
        "origin": { "kind": "task-notification" },
        "result": "",
    })
    .to_string();
    let reply = json!({
        "type": "result",
        "subtype": "success",
        "is_error": false,
        "num_turns": 15,
        "total_cost_usd": 0.42,
        "result": "done",
    })
    .to_string();
    let protocol = GuestHarnessProtocol::ClaudeStreamJson;
    let ending = [notification, reply]
        .into_iter()
        .filter(|line| !answers_no_prompt(&protocol, line))
        .find(|line| ends_turn(&protocol, line));
    assert_eq!(ending.as_deref().map(|line| line.contains("\"done\"")), Some(true));
    let failure = json!({
        "type": "result",
        "subtype": "error_during_execution",
        "is_error": true,
        "num_turns": 0,
        "result": "Invalid API key",
    })
    .to_string();
    let failed_notification = json!({
        "type": "result",
        "subtype": "success",
        "is_error": true,
        "num_turns": 0,
        "origin": { "kind": "task-notification" },
    })
    .to_string();
    for line in [failure, failed_notification] {
        assert!(!answers_no_prompt(&protocol, &line));
        assert!(ends_turn(&protocol, &line));
    }
    assert!(!answers_no_prompt(
        &GuestHarnessProtocol::PiRpc,
        r#"{"type":"result","num_turns":0}"#
    ));
}

#[test]
fn the_effort_in_the_persona_settings_file_joins_the_harness_command() {
    let home = tempfile::tempdir().expect("a home directory");
    for (protocol, path, settings, command, expected) in [
        (
            GuestHarnessProtocol::ClaudeStreamJson,
            ".claude/settings.json",
            r#"{"env":{"CLAUDE_CODE_EFFORT_LEVEL":"high"}}"#,
            vec!["-p", "--settings", r#"{"permissions":{"deny":["Agent"]}}"#],
            vec![
                "-p",
                "--settings",
                r#"{"env":{"CLAUDE_CODE_EFFORT_LEVEL":"high"},"permissions":{"deny":["Agent"]}}"#,
            ],
        ),
        (
            GuestHarnessProtocol::PiRpc,
            ".pi/agent/settings.json",
            r#"{"defaultThinkingLevel":"low"}"#,
            vec!["--mode", "rpc"],
            vec!["--mode", "rpc", "--thinking", "low"],
        ),
        (
            GuestHarnessProtocol::PromptOnStdin,
            ".config/opencode/opencode.json",
            r#"{"agent":{"build":{"model":"anthropic/claude-opus-5-5","variant":"--help"}}}"#,
            vec!["run"],
            vec!["run", "--variant=--help"],
        ),
    ] {
        let target = home.path().join(path);
        std::fs::create_dir_all(target.parent().expect("a settings directory")).expect("create the directory");
        std::fs::write(&target, settings).expect("write the settings file");
        let effort = persona_effort(&protocol, home.path(), &[path]).expect("a readable settings file");
        let command = command.into_iter().map(String::from).collect();
        assert_eq!(
            with_effort(&protocol, command, effort).expect("a harness command"),
            expected
        );
    }
}

const CODEX: GuestHarnessProtocol = GuestHarnessProtocol::CodexExecJson;

fn codex_turn(arguments: &Value) -> GuestTurnStart {
    let mut turn = start(
        "gpt-5.5",
        &json!([{ "name": "OPENAI_API_KEY", "value": "sk-test" }]),
        &json!([]),
    );
    turn.credential.arguments = serde_json::from_value(arguments.clone()).expect("arguments are strings");
    turn
}

#[test]
fn a_later_codex_turn_resumes_the_recorded_thread() {
    let turn = codex_turn(&json!(["-c", "model_provider=openrouter"]));
    let thread = "0199a213-81c0-7800-8aa1-bbab2a035a53";
    let forwarder = forwarder();
    let resumed = turn_arguments(&CODEX, &turn, true, Some(thread), &forwarder).expect("a Codex credential");
    assert_eq!(
        resumed[2..],
        ["-c", "model_provider=openrouter", "resume", thread].map(String::from)
    );
    let unrecorded = turn_arguments(&CODEX, &turn, true, None, &forwarder).expect("a Codex credential");
    assert!(!unrecorded.contains(&"resume".to_string()), "{unrecorded:?}");
}

#[test]
fn a_codex_turn_whose_credential_names_no_provider_does_not_start() {
    let error =
        turn_arguments(&CODEX, &codex_turn(&json!([])), false, None, &forwarder()).expect_err("no Codex provider");
    assert!(error.contains("names no Codex model provider"), "{error}");
}

#[test]
fn an_antigravity_turn_sends_an_event_and_resumes_the_recorded_conversation() {
    let protocol = GuestHarnessProtocol::AntigravityStreamJson;
    let forwarder = forwarder();
    let turn = start("gemini-3.8-flash", &json!([]), &json!([]));
    let result = json!({ "event": "result", "result": { "conversation_id": "conversation-1" } });
    assert_eq!(
        turn_arguments(&protocol, &turn, true, harness_session(&protocol, &result), &forwarder)
            .expect("Antigravity arguments"),
        ["--model", "gemini-3.8-flash", "--conversation", "conversation-1"],
    );
    let line = prompt_input(&protocol, false, "line one\nline two", "");
    assert_eq!(line.lines().count(), 1);
    assert_eq!(
        serde_json::from_str::<Value>(&line).expect("Antigravity input event"),
        json!({ "event": "user", "message": { "content": "line one\nline two" } }),
    );
}

const GEMINI: GuestHarnessProtocol = GuestHarnessProtocol::GeminiStreamJson;

#[test]
fn a_gemini_turn_names_its_model_and_resumes_the_latest_session_after_the_first() {
    let turn = start("flash", &json!([]), &json!([]));
    let forwarder = forwarder();
    assert_eq!(
        turn_arguments(&GEMINI, &turn, false, None, &forwarder).expect("a Gemini turn"),
        ["--model", "flash"].map(String::from)
    );
    assert_eq!(
        turn_arguments(&GEMINI, &turn, true, None, &forwarder).expect("a Gemini turn"),
        ["--model", "flash", "--resume", "latest"].map(String::from)
    );
}

#[test]
fn a_gemini_exit_41_ends_the_turn_credential_refused_and_other_failures_harness_exited() {
    let exit = |code: &str| {
        std::process::Command::new("sh")
            .args(["-c", &format!("exit {code}")])
            .status()
    };
    assert_eq!(exit_reason(&GEMINI, &exit("41")), GuestTurnEndReason::CredentialRefused);
    assert_eq!(exit_reason(&GEMINI, &exit("1")), GuestTurnEndReason::HarnessExited);
    assert_eq!(exit_reason(&CODEX, &exit("41")), GuestTurnEndReason::HarnessExited);
}

#[test]
fn a_turn_without_a_model_starts_each_harness_with_its_other_arguments_only() {
    let forwarder = forwarder();
    let mut turn = codex_turn(&json!(["-c", "model_provider=openrouter"]));
    turn.model = None;
    for (protocol, session, expected) in [
        (
            GuestHarnessProtocol::ClaudeStreamJson,
            None,
            vec!["--continue", "--replay-user-messages"],
        ),
        (GuestHarnessProtocol::PiRpc, None, vec!["--continue"]),
        (GuestHarnessProtocol::PromptOnStdin, None, vec!["--continue"]),
        (
            CODEX,
            Some("thread-1"),
            vec!["-c", "model_provider=openrouter", "resume", "thread-1"],
        ),
        (GEMINI, None, vec!["--resume", "latest"]),
        (
            GuestHarnessProtocol::AntigravityStreamJson,
            Some("conversation-1"),
            vec!["-c", "model_provider=openrouter", "--conversation", "conversation-1"],
        ),
        (VIBE, None, vec!["--output-dir", "/var/lib/tumpel/vibe-export"]),
    ] {
        assert_eq!(
            turn_arguments(&protocol, &turn, true, session, &forwarder).expect("the harness arguments"),
            expected,
            "{protocol}"
        );
    }
}

const VIBE: GuestHarnessProtocol = GuestHarnessProtocol::VibeStreaming;

#[test]
fn a_vibe_turn_names_its_model_only_on_the_first_turn_and_continues_after_it() {
    let mut turn = start("mistral-medium-3.5", &json!([]), &json!([]));
    turn.credential.connectors = serde_json::from_value(json!([{
        "connectorId": "tumpel",
        "name": "tumpel",
        "url": "https://tumpel.example.com/mcp",
        "tokenUrl": "https://tumpel.example.com/token",
        "tokenCredential": "c".repeat(43),
    }]))
    .expect("the built-in connector");
    let forwarder = forwarder();
    let session = "ddacd0bb-1f4e-4c55-9a4f-8d3c2b1a0e9f";
    assert_eq!(
        turn_arguments(&VIBE, &turn, false, None, &forwarder).expect("a first Vibe turn"),
        [
            "--model",
            "mistral-medium-3.5",
            "--output-dir",
            "/var/lib/tumpel/vibe-export"
        ]
        .map(String::from)
    );
    assert_eq!(
        turn_arguments(&VIBE, &turn, true, Some(session), &forwarder).expect("a later Vibe turn"),
        ["--output-dir", "/var/lib/tumpel/vibe-export", "--continue"].map(String::from)
    );
    let opencode = GuestHarnessProtocol::PromptOnStdin;
    assert_eq!(
        turn_arguments(&opencode, &turn, false, None, &forwarder).expect("an OpenCode turn"),
        ["--model", "mistral-medium-3.5"].map(String::from)
    );
    assert_eq!(
        turn_arguments(&opencode, &turn, true, None, &forwarder).expect("an OpenCode turn"),
        ["--model", "mistral-medium-3.5", "--continue"].map(String::from)
    );
    assert!(super::per_turn(&VIBE));
    assert_eq!(
        super::prompt_input(&VIBE, false, "fix the build", "marker"),
        "fix the build"
    );
}

#[test]
fn a_vibe_turn_after_a_first_turn_that_saved_no_session_starts_a_new_session() {
    let turn = start("mistral-medium-3.5", &json!([]), &json!([]));
    let refused = "Error: Invalid API key (from env var MISTRAL_API_KEY). Please check your API key and try again.";
    let assistant: Value = serde_json::from_str(r#"{"id":"assistant-515d","sessionId":"ddacd0bb-1f4e-4c55-9a4f-8d3c2b1a0e9f","turnId":"turn-ae30","type":"message","role":"assistant","content":[{"type":"text","text":"first user message: turn one says apple"}]}"#).expect("a Vibe streaming line");
    assert_eq!(super::harness_session(&VIBE, &json!(refused)), None);
    assert_eq!(
        super::harness_session(&VIBE, &assistant),
        Some("ddacd0bb-1f4e-4c55-9a4f-8d3c2b1a0e9f")
    );
    assert_eq!(
        turn_arguments(&VIBE, &turn, true, None, &forwarder()).expect("a Vibe turn"),
        [
            "--model",
            "mistral-medium-3.5",
            "--output-dir",
            "/var/lib/tumpel/vibe-export"
        ]
        .map(String::from),
        "the harness started before, but Vibe saved no session, so --continue would exit 1"
    );
}

#[test]
fn a_vibe_exit_0_completes_the_turn_and_exits_1_and_2_end_it_harness_exited() {
    let exit = |code: &str| {
        std::process::Command::new("sh")
            .args(["-c", &format!("exit {code}")])
            .status()
    };
    assert_eq!(exit_reason(&VIBE, &exit("0")), GuestTurnEndReason::Completed);
    assert_eq!(exit_reason(&VIBE, &exit("1")), GuestTurnEndReason::HarnessExited);
    assert_eq!(exit_reason(&VIBE, &exit("2")), GuestTurnEndReason::HarnessExited);
    assert_eq!(
        exit_reason(&GuestHarnessProtocol::ClaudeStreamJson, &exit("0")),
        GuestTurnEndReason::HarnessExited,
        "a persistent harness that exits mid-turn has not completed it"
    );
}

#[test]
fn a_host_that_hangs_up_mid_turn_wakes_that_turn() {
    use std::os::fd::AsFd;
    use std::time::Duration;
    let (host, peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    let (sender, output) = std::sync::mpsc::channel();
    let _watching = HostWatch::watch(
        host.as_fd(),
        tumpel_guest::Decoder::default(),
        sender,
        7,
        "turn-1".try_into().expect("turn id"),
    )
    .expect("the host connection is watched");
    assert!(
        output.recv_timeout(Duration::from_millis(300)).is_err(),
        "a connected host wakes nothing"
    );
    drop(peer);
    assert!(matches!(
        output.recv_timeout(Duration::from_secs(2)),
        Ok(Output::HostGone(7, _))
    ));
}

fn cancel_frame(turn_id: &str) -> Vec<u8> {
    tumpel_guest::encode(&json!({ "type": "TurnCancel", "turnId": turn_id })).expect("a cancel frame")
}

#[test]
fn a_cancel_of_the_running_turn_wakes_that_turn_and_a_cancel_of_another_does_not() {
    use std::io::Write;
    use std::os::fd::AsFd;
    use std::time::Duration;
    let (host, mut peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    let (sender, output) = std::sync::mpsc::channel();
    let _watching = HostWatch::watch(
        host.as_fd(),
        tumpel_guest::Decoder::default(),
        sender,
        7,
        "turn-1".try_into().expect("turn id"),
    )
    .expect("the host connection is watched");
    peer.write_all(&cancel_frame("turn-0"))
        .expect("the stale cancel is sent");
    assert!(
        output.recv_timeout(Duration::from_millis(300)).is_err(),
        "a cancel of another turn wakes nothing"
    );
    peer.write_all(&cancel_frame("turn-1")).expect("the cancel is sent");
    assert!(matches!(
        output.recv_timeout(Duration::from_secs(2)),
        Ok(Output::Cancelled(7))
    ));
}

fn shell_state(forwarder: Forwarder) -> super::GuestState {
    shell_state_in(Path::new("/"), 120, forwarder)
}

fn shell_state_in(workspace: &Path, clone_seconds: u32, forwarder: Forwarder) -> super::GuestState {
    let config: GuestHarness = serde_json::from_value(json!({
        "harness": "Shell", "harnessVersion": "1", "protocol": "ShellLines",
        "command": ["sh"], "workingDirectory": workspace, "cloneSeconds": clone_seconds,
        "environment": { "PATH": "/usr/bin:/bin", "HOME": "/tmp", "LANG": "C.UTF-8" },
        "fixedVariables": [],
    }))
    .expect("the test config matches GuestHarness");
    let memory = crate::memory::Memory {
        confinement: crate::memory::Confinement::Score {
            score: c"/proc/self/oom_score_adj".to_owned(),
        },
        kernel: crate::memory::KernelLog::open(Path::new("/dev/null")).expect("a kernel log"),
        box_mib: 1024,
        proc_root: Path::new("/proc").to_path_buf(),
        ran_out: false,
    };
    super::GuestState::new(config, memory, forwarder).expect("a guest state")
}

fn turn_grant(turn: u8) -> String {
    char::from(b'a' + turn).to_string().repeat(43)
}

fn serve_turn_tokens(control: &TcpListener) {
    for (turn, request) in [
        (1, "POST /token"),
        (1, "GET /whoami"),
        (2, "POST /token"),
        (2, "GET /whoami"),
    ] {
        let (mut stream, _) = control.accept().expect("a control plane request");
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .expect("a read deadline");
        let headers: Vec<_> = BufReader::new(&stream)
            .lines()
            .map(|line| line.expect("a request header"))
            .take_while(|line| !line.is_empty())
            .collect();
        assert_eq!(headers[0], format!("{request} HTTP/1.1"));
        let authorized = |value: &str| {
            headers.iter().any(|header| {
                header.split_once(": ").is_some_and(|(name, actual)| {
                    name.eq_ignore_ascii_case("authorization") && actual == format!("Bearer {value}")
                })
            })
        };
        let bearer = format!("bearer-{turn}");
        let body = if request == "POST /token" {
            assert!(authorized(&turn_grant(turn)));
            json!({ "accessToken": bearer }).to_string()
        } else {
            assert!(authorized(&bearer));
            String::new()
        };
        write!(
                stream,
                "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                body.len()
            )
            .expect("the control plane answers");
    }
}

#[test]
fn a_warm_harness_reads_each_turns_bearer_from_the_same_url() {
    let control = TcpListener::bind("127.0.0.1:0").expect("the control plane stub binds");
    let endpoint = format!("http://{}", control.local_addr().expect("the control plane address"));
    let stub = std::thread::spawn(move || serve_turn_tokens(&control));
    let forwarder = forwarder();
    let token_url = forwarder.token_route();
    let mut guest = shell_state(forwarder);
    let variables = json!([{ "name": "TUMPEL_ENDPOINT", "value": endpoint }]);
    let mut turn = start("m", &variables, &json!([]));
    assert!(!environment(&guest.config, &turn, &guest.forwarder)
        .iter()
        .any(|(name, _)| name == "TUMPEL_TOKEN_URL"));
    turn.credential.connectors = serde_json::from_value(json!([{
        "connectorId": "tumpel",
        "name": "tumpel",
        "url": format!("{endpoint}/whoami"),
        "tokenUrl": format!("{endpoint}/token"),
        "tokenCredential": turn_grant(1),
    }]))
    .expect("the built-in connector");
    let mut next = turn.clone();
    next.turn_id = "turn-2".try_into().expect("a turn id");
    next.credential.connectors[0].token_credential = turn_grant(2).try_into().expect("a grant credential");

    let client = reqwest::blocking::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("an HTTP client");
    let shell = guest
        .start_process(
            std::process::Command::new("sh"),
            environment(&guest.config, &turn, &guest.forwarder),
            false,
            &turn,
        )
        .expect("the shell starts");
    let pid = shell.child.id();
    guest.harness = Some(shell);
    for (number, start) in [(1, &turn), (2, &next)] {
        let redaction = super::CredentialRedaction::new(&start.credential, None).expect("redaction");
        guest
            .forwarder
            .begin(&start.credential, &std::sync::Arc::new(redaction))
            .expect("the turn starts");
        let harness = guest.harness_for(start).expect("the shell is reused");
        assert_eq!(harness.child.id(), pid);
        let input = super::prompt_input(
            &GuestHarnessProtocol::ShellLines,
            false,
            r#"printf '%s\n' "$(curl --noproxy '*' -fsS --max-time 5 "$TUMPEL_TOKEN_URL")""#,
            "turn-finished",
        );
        harness
            .stdin
            .write_all(input.as_bytes())
            .expect("the shell receives the prompt");
        harness.stdin.flush().expect("the shell reads the prompt");
        let Ok(Output::Line(bearer)) = harness.output.recv_timeout(Duration::from_secs(6)) else {
            panic!("the shell reads its bearer");
        };
        assert_eq!(bearer, format!("bearer-{number}"));
        assert!(matches!(
            harness.output.recv_timeout(Duration::from_secs(5)),
            Ok(Output::Line(line)) if line == "turn-finished"
        ));
        let mcp = client
            .get(guest.forwarder.route("tumpel"))
            .send()
            .expect("the MCP request answers");
        assert_eq!(mcp.status(), 200);
        guest.forwarder.end().expect("the turn ends");
        let idle = client.get(&token_url).send().expect("the idle token route answers");
        assert_eq!(idle.status(), 409);
    }
    guest.harness.take().expect("the shell is still running").stop();
    stub.join().expect("the control plane saw every expected request");
}

#[test]
fn a_cancel_kills_a_persistent_harness_and_every_process_it_started() {
    let state = shell_state(forwarder());
    let turn = start("m", &json!([]), &json!([]));
    let mut harness = state
        .start_process(std::process::Command::new("sh"), Vec::new(), false, &turn)
        .expect("the harness starts");
    harness
        .stdin
        .write_all(b"sleep 300 & echo $!\n")
        .and_then(|()| harness.stdin.flush())
        .expect("the harness reads its prompt");
    let Ok(Output::Line(tool)) = harness.output.recv_timeout(Duration::from_secs(5)) else {
        panic!("the harness names the process it started");
    };
    let tool: libc::pid_t = tool.parse().expect("a pid");
    assert!(
        std::fs::metadata(format!("/proc/{tool}")).is_ok(),
        "the tool runs before the cancel"
    );

    harness.stop_group().expect("the cancel kills the harness");

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    let running = |pid: libc::pid_t| {
        std::fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|stat| !stat.contains(") Z "))
    };
    while running(tool) {
        assert!(
            std::time::Instant::now() < deadline,
            "the tool {tool} outlived the cancel"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    let status = harness.child.wait().expect("the harness is reaped");
    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&status),
        Some(libc::SIGKILL)
    );
}

#[test]
fn a_vibe_process_saves_its_session_before_it_is_killed() {
    let state = shell_state(forwarder());
    let turn = start("m", &json!([]), &json!([]));
    let session = tempfile::NamedTempFile::new().expect("session file");
    let mut command = std::process::Command::new("sh");
    command
        .args([
            "-c",
            r#"trap 'echo saved > "$0"; exit' TERM; echo ready; tail -f /dev/null & wait"#,
        ])
        .arg(session.path());
    let mut harness = state
        .start_process(command, Vec::new(), false, &turn)
        .expect("the harness starts");
    harness.stop_signal = libc::SIGTERM;
    let Ok(Output::Line(_)) = harness.output.recv_timeout(Duration::from_secs(5)) else {
        panic!("the harness sets its trap");
    };

    harness.stop();

    assert_eq!(std::fs::read_to_string(session.path()).ok().as_deref(), Some("saved\n"));
}

#[test]
fn a_harness_that_fails_on_a_full_box_disk_fails_box_disk_full_and_a_completed_turn_only_warns() {
    let full = tumpel_guest::disk::Space {
        total_mib: 32_096,
        available_mib: 0,
        free_mib: 12,
    };
    let parts = |ending: super::Ending| match ending {
        super::Ending::Turn {
            reason,
            detail,
            warning,
            ..
        } => (reason, detail, warning),
        super::Ending::Clone(_) => panic!("a turn ending"),
    };
    let advice = "the box disk of 32096 MiB is full, 12 MiB free; give the persona a larger boxDiskMib, up to 262144 MiB, or have it delete build output it no longer needs";
    assert_eq!(
        parts(super::disk_full(
            super::ended(GuestTurnEndReason::HarnessExited, "No space left on device"),
            full,
        )),
        (
            GuestTurnEndReason::BoxDiskFull,
            format!("{advice}; the harness stopped (HarnessExited): No space left on device"),
            None
        )
    );
    assert_eq!(
        parts(super::disk_full(super::ended(GuestTurnEndReason::Completed, ""), full)),
        (GuestTurnEndReason::Completed, String::new(), Some(advice.to_string()))
    );
    assert_eq!(
        parts(super::disk_full(super::ended(GuestTurnEndReason::Cancelled, ""), full)).0,
        GuestTurnEndReason::Cancelled
    );
    let roomy = tumpel_guest::disk::Space { free_mib: 321, ..full };
    assert_eq!(
        parts(super::disk_full(
            super::ended(GuestTurnEndReason::HarnessExited, ""),
            roomy
        )),
        (GuestTurnEndReason::HarnessExited, String::new(), None)
    );
    assert_eq!(
        parts(super::disk_full(super::ended(GuestTurnEndReason::Completed, ""), roomy)).2,
        None
    );
}

#[test]
fn a_harness_that_exits_after_an_oom_kill_of_any_process_fails_harness_out_of_memory() {
    let dir = tempfile::tempdir().expect("a scratch directory");
    let log = dir.path().join("kmsg");
    std::fs::write(&log, "").expect("the fake kernel log is written");
    let mut guest = shell_state(forwarder());
    guest.memory.kernel = crate::memory::KernelLog::open(&log).expect("the fake kernel log opens");
    let (mut host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    let mut turn = |script: &str, exits_first: bool| -> (GuestTurnEndReason, String) {
        let start = start("m", &json!([]), &json!([]));
        let mut shell = std::process::Command::new("sh");
        shell.args(["-c", script]);
        let mut harness = guest
            .start_process(shell, Vec::new(), false, &start)
            .expect("the shell starts");
        if exits_first {
            harness
                .child
                .wait()
                .expect("the shell exits before it reads the prompt");
        }
        guest.harness = Some(harness);
        let redaction = super::CredentialRedaction::new(&start.credential, None).expect("redaction");
        let protocol = GuestHarnessProtocol::ShellLines;
        let ending = guest
            .exchange(
                &start,
                &mut host,
                &redaction,
                chrono::Utc::now(),
                &protocol,
                &mut super::Spend::new(&protocol),
                true,
                &super::Notices::default(),
            )
            .expect("the turn ends");
        guest.harness.take().expect("the shell ran").stop();
        match ending {
            super::Ending::Turn { reason, detail, .. } => (reason, detail),
            super::Ending::Clone(_) => panic!("a turn ending"),
        }
    };
    let log = log.display();
    let record = |line: &str| format!("printf '3,1520,8312450,-;%s\\n' '{line}' >> {log}");
    let advice = "give the session or its persona more boxMemoryMib, or have it run lighter builds";

    let build = "Out of memory: Killed process 1234 (rustc) total-vm:812344kB, anon-rss:546012kB, file-rss:0kB, shmem-rss:0kB, UID:0 pgtables:1400kB oom_score_adj:500";
    assert_eq!(
        turn(&format!("read -r line; {}; exit 1", record(build)), false),
        (
            GuestTurnEndReason::HarnessOutOfMemory,
            format!("the box ran out of its 1024 MiB of memory and the kernel killed rustc ({build}); {advice}")
        ),
        "a harness that exits 1 after the kernel killed its build"
    );
    assert_eq!(
        turn("read -r line; exit 1", false),
        (
            GuestTurnEndReason::HarnessExited,
            "the harness exited (exit status: 1) mid-turn; ".to_string()
        ),
        "the same exit without a kill record"
    );
    assert_eq!(
        turn("read -r line; kill -9 $$", false),
        (
            GuestTurnEndReason::HarnessExited,
            "the harness exited (signal: 9 (SIGKILL)) mid-turn; ".to_string()
        ),
        "a SIGKILL without a kill record"
    );

    let harness = "Memory cgroup out of memory: Killed process 1100 (test-harness) total-vm:1200000kB, anon-rss:300000kB, file-rss:0kB, shmem-rss:0kB, UID:0 pgtables:900kB oom_score_adj:500";
    let killed = (
        GuestTurnEndReason::HarnessOutOfMemory,
        format!("a group of processes in the box reached its own memory limit and the kernel killed test-harness ({harness}); raise the limit of that group or have it run lighter builds"),
    );
    assert_eq!(
        turn(&format!("read -r line; {}; kill -9 $$", record(harness)), false),
        killed,
        "a SIGKILL with a kill record of the harness"
    );
    assert_eq!(
        turn(&format!("{}; kill -9 $$", record(harness)), true),
        killed,
        "a harness killed before the guest writes the prompt"
    );

    assert_eq!(
        turn(&format!("read -r line; {}; exec sh", record(build)), false),
        (GuestTurnEndReason::Completed, String::new()),
        "a turn the harness finished stays as the harness left it"
    );
}

#[test]
fn a_turn_without_token_usage_keeps_quota_readings_and_both_warnings() {
    let protocol = GuestHarnessProtocol::ClaudeStreamJson;
    let mut spend = super::Spend::new(&protocol);
    spend.read(include_str!("../usage/fixtures/claude-rate-limit.jsonl").trim_end());
    spend.read(r#"{"type":"rate_limit_event","rate_limit_info":{}}"#);
    let full = tumpel_guest::disk::Space {
        total_mib: 32_096,
        available_mib: 0,
        free_mib: 12,
    };
    for reason in [GuestTurnEndReason::Completed, GuestTurnEndReason::HarnessExited] {
        let ending = super::disk_full(super::ended(reason.clone(), "ended"), full);
        let super::Ending::Turn {
            reason: outcome,
            metrics,
            warning,
            ..
        } = super::with_spend(
            ending,
            &mut spend,
            &protocol,
            true,
            Path::new(super::usage::CODEX_LIMITS_FILE),
        )
        .expect("turn with quota")
        else {
            panic!("a turn ending");
        };
        assert_eq!(metrics.len(), 1);
        assert_eq!(metrics[0].metric.as_str(), "claude.quota.used");
        let quota =
            "rate_limit_event field rate_limit_info.unifiedWindows must be an object to report Claude plan quota";
        if reason == GuestTurnEndReason::Completed {
            assert_eq!(outcome, reason);
            assert_eq!(warning.expect("both warnings"), format!(
                "the box disk of 32096 MiB is full, 12 MiB free; give the persona a larger boxDiskMib, up to 262144 MiB, or have it delete build output it no longer needs; {quota}"
            ));
        } else {
            assert_eq!(outcome, GuestTurnEndReason::BoxDiskFull);
            assert_eq!(warning.as_deref(), Some(quota));
        }
    }
}

#[test]
fn a_claude_plan_refusal_reports_its_reset_at_turn_end() {
    let protocol = GuestHarnessProtocol::ClaudeStreamJson;
    let mut spend = super::Spend::new(&protocol);
    let mut lines = include_str!("../usage/fixtures/claude-plan-refused.jsonl").lines();
    let assistant = lines.next().expect("the refusal line");
    let result = lines.next().expect("the error result");
    assert!(!ends_turn(&protocol, assistant));
    spend.read(assistant);
    spend.read(result);
    assert!(ends_turn(&protocol, result));

    let super::Ending::Turn {
        plan_limit_resets_at, ..
    } = super::with_spend(
        super::ended(GuestTurnEndReason::Completed, ""),
        &mut spend,
        &protocol,
        true,
        Path::new(""),
    )
    .expect("turn with refusal")
    else {
        panic!("a turn ending");
    };
    assert_eq!(plan_limit_resets_at.map(|reset| reset.timestamp()), Some(1_796_601_500));
}

#[test]
fn a_codex_plan_refusal_reports_the_latest_spent_window_at_turn_end() {
    let dir = std::env::temp_dir().join(format!("tumpel-codex-plan-refusal-{}", std::process::id()));
    std::fs::create_dir(&dir).expect("a scratch directory for the rollouts");
    let limits = dir.join("codex-limits.json");
    let rollout = dir.join("rollout.jsonl");
    let input = json!({"session_id":"session-1","transcript_path":rollout}).to_string();
    let protocol = GuestHarnessProtocol::CodexExecJson;
    for (captured, expected) in [
        (
            include_str!("../usage/fixtures/codex-rollout-refused.jsonl"),
            Some(1_796_597_900),
        ),
        (include_str!("../usage/fixtures/codex-rollout-below-limit.jsonl"), None),
        (
            include_str!("../usage/fixtures/codex-rollout-both-spent.jsonl"),
            Some(1_797_019_100),
        ),
    ] {
        let mut spend = super::Spend::new(&protocol);
        let failed = include_str!("../usage/fixtures/codex-plan-refused.jsonl").trim();
        spend.read(failed);
        assert!(!ends_turn(&protocol, failed));
        std::fs::write(&rollout, captured).expect("the captured rollout");
        super::usage::codex_session_end(input.as_bytes(), &limits).expect("SessionEnd saves the refused rollout");

        let super::Ending::Turn {
            plan_limit_resets_at, ..
        } = super::with_spend(
            super::ended(GuestTurnEndReason::HarnessExited, ""),
            &mut spend,
            &protocol,
            true,
            &limits,
        )
        .expect("turn with refusal")
        else {
            panic!("a turn ending");
        };
        assert_eq!(plan_limit_resets_at.map(|reset| reset.timestamp()), expected);
    }
    std::fs::remove_dir_all(dir).expect("remove the scratch directory");
}

#[test]
fn codex_session_end_preserves_the_refusal_and_turn_end_uses_the_latest_plan_windows() {
    let dir = std::env::temp_dir().join(format!("tumpel-codex-rollout-{}", std::process::id()));
    std::fs::create_dir(&dir).expect("a scratch directory for the rollout");
    let limits = dir.join("codex-limits.json");
    let rollout = dir.join("rollout.jsonl");
    let refused = include_str!("../usage/fixtures/codex-rollout-refused.jsonl");
    let success = include_str!("../usage/fixtures/codex-rollout-success.jsonl");
    let input = json!({"session_id":"session-1","transcript_path":rollout}).to_string();

    std::fs::write(&rollout, refused).expect("the refused rollout");
    super::usage::codex_session_end(input.as_bytes(), &limits).expect("SessionEnd saves the refused rollout");
    let saved: Value = serde_json::from_slice(&std::fs::read(&limits).expect("the limits file")).expect("limits JSON");
    assert_eq!(saved["codex_error_info"], "usage_limit_exceeded");
    assert_eq!(saved["rate_limits"]["primary"]["used_percent"].as_f64(), Some(100.0));
    assert_eq!(saved["rate_limits"]["primary"]["resets_at"], 1_796_597_900);

    std::fs::write(
        &rollout,
        format!("{refused}{success}{{\"type\":\"event_msg\",\"payload\":{{\"type\":\"token_count\",\"rate_limits\":null}}}}\n"),
    )
    .expect("the resumed rollout");
    super::usage::codex_session_end(input.as_bytes(), &limits).expect("SessionEnd saves the resumed rollout");
    let saved: Value = serde_json::from_slice(&std::fs::read(&limits).expect("the limits file")).expect("limits JSON");
    assert_eq!(saved["codex_error_info"], Value::Null);

    let protocol = GuestHarnessProtocol::CodexExecJson;
    let mut spend = super::Spend::new(&protocol);
    let super::Ending::Turn { metrics, warning, .. } = super::with_spend(
        super::ended(GuestTurnEndReason::Completed, ""),
        &mut spend,
        &protocol,
        true,
        &limits,
    )
    .expect("turn with quota") else {
        panic!("a turn ending");
    };
    assert!(warning.is_none());
    assert!(metrics.iter().all(|point| point.metric.as_str() == "codex.quota.used"
        && point.unit.as_str() == "%"
        && point.kind == tumpel_protocol::types::MetricKind::Turn));
    let readings: Vec<_> = metrics
        .iter()
        .map(|point| {
            (
                point.dimensions["window"].as_str(),
                point.value,
                point.dimensions["resetsAt"].as_str(),
            )
        })
        .collect();
    assert_eq!(
        readings,
        [
            ("FiveHour", 23.0, "2026-12-06T22:58:20+00:00"),
            ("SevenDay", 41.0, "2026-12-11T19:58:20+00:00")
        ]
    );
    std::fs::remove_dir_all(dir).expect("remove the scratch directory");
}

#[test]
fn an_interrupted_codex_resume_does_not_inherit_the_previous_refusal() {
    let dir = std::env::temp_dir().join(format!("tumpel-codex-interrupted-{}", std::process::id()));
    std::fs::create_dir(&dir).expect("a scratch directory for the rollout");
    let limits = dir.join("codex-limits.json");
    let rollout = dir.join("rollout.jsonl");
    let refused = include_str!("../usage/fixtures/codex-rollout-refused.jsonl");
    let started = include_str!("../usage/fixtures/codex-rollout-success.jsonl")
        .lines()
        .next()
        .expect("the next turn starts");
    std::fs::write(&rollout, format!("{refused}{started}\n")).expect("the interrupted resumed rollout");
    let input = json!({"session_id":"session-1","transcript_path":rollout}).to_string();
    super::usage::codex_session_end(input.as_bytes(), &limits).expect("SessionEnd saves the interrupted turn");
    let saved: Value = serde_json::from_slice(&std::fs::read(&limits).expect("the limits file")).expect("limits JSON");
    assert_eq!(saved, json!({"rate_limits":null,"codex_error_info":null}));
    std::fs::remove_dir_all(dir).expect("remove the scratch directory");
}

#[test]
fn codex_turn_end_warns_about_bad_or_missing_plan_readings_and_keeps_good_windows() {
    let dir = std::env::temp_dir().join(format!("tumpel-codex-warning-{}", std::process::id()));
    std::fs::create_dir(&dir).expect("a scratch directory for the limits file");
    let limits = dir.join("codex-limits.json");
    let missing = "Codex did not report plan windows at session end";
    let unreadable = "Could not read the Codex plan windows reported at session end";
    let unknown = "Codex reported an unknown plan window";
    let invalid_reset = "Codex reported a plan window without a valid reset time";
    let partial = |minutes, reset| {
        format!(
            r#"{{"rate_limits":{{"primary":{{"used_percent":23.0,"window_minutes":{minutes},"resets_at":{reset}}},"secondary":{{"used_percent":41.0,"window_minutes":10080,"resets_at":1797019100}}}}}}"#
        )
    };
    let protocol = GuestHarnessProtocol::CodexExecJson;
    for (path, contents, expected, windows) in [
        (&limits, None, missing, &[][..]),
        (&dir, None, unreadable, &[][..]),
        (&limits, Some("{".to_owned()), unreadable, &[][..]),
        (&limits, Some(partial(60, "1796597900")), unknown, &["SevenDay"][..]),
        (&limits, Some(partial(300, "null")), invalid_reset, &["SevenDay"][..]),
    ] {
        if let Some(contents) = contents {
            std::fs::write(path, contents).expect("the limits file");
        }
        let super::Ending::Turn {
            reason,
            metrics,
            warning,
            ..
        } = super::with_spend(
            super::ended(GuestTurnEndReason::Completed, ""),
            &mut super::Spend::new(&protocol),
            &protocol,
            true,
            path,
        )
        .expect("turn with quota")
        else {
            panic!("a turn ending");
        };
        assert_eq!(reason, GuestTurnEndReason::Completed);
        assert_eq!(warning.as_deref(), Some(expected));
        assert_eq!(
            metrics
                .iter()
                .map(|point| point.dimensions["window"].as_str())
                .collect::<Vec<_>>(),
            windows
        );
    }
    std::fs::remove_dir_all(dir).expect("remove the scratch directory");
}

#[test]
fn the_box_limits_note_names_the_memory_disk_cpus_and_turn_limit_the_box_got() {
    assert_eq!(
        super::constraints(4096, 32_096, 2, std::num::NonZeroU32::new(3600)),
        "# Box limits\n\n- Memory: 4096 MiB\n- Disk: 32096 MiB\n- CPUs: 2\n- Turn time limit: 3600 seconds\n\nA turn fails BoxDiskFull when the harness fails on a full disk and otherwise completes with a warning; it fails HarnessOutOfMemory when memory runs out and TurnTimedOut past its time limit.\n"
    );
    assert_eq!(
        super::constraints(4096, 32_096, 2, None),
        "# Box limits\n\n- Memory: 4096 MiB\n- Disk: 32096 MiB\n- CPUs: 2\n\nA turn fails BoxDiskFull when the harness fails on a full disk and otherwise completes with a warning; it fails HarnessOutOfMemory when memory runs out and TurnTimedOut past its time limit.\n"
    );
}

#[test]
fn a_harness_line_over_the_limit_is_sent_as_a_notice_under_its_own_sequence() {
    let mut host = Vec::new();
    let turn_id = tumpel_protocol::types::EntityId::try_from("turn-1").expect("a turn id");
    super::send_line(&mut host, &turn_id, 7, "x".repeat(1_048_577)).expect("the notice is sent");
    let mut decoder = tumpel_guest::Decoder::default();
    decoder.push(&host);
    let Some(tumpel_protocol::types::GuestMessage::GuestTurnLine(line)) = decoder.take().expect("a frame") else {
        panic!("a turn line");
    };
    assert_eq!(line.line_seq.0, 7);
    assert!(
        line.text.starts_with("tumpel: harness line 7 was left out"),
        "{}",
        line.text.as_str()
    );
    assert!(line.text.contains("1048576"), "{}", line.text.as_str());
}

#[test]
fn a_harness_line_within_the_character_limit_but_over_the_host_frame_cap_is_sent_as_a_notice() {
    let mut host = Vec::new();
    let turn_id = tumpel_protocol::types::EntityId::try_from("turn-1").expect("a turn id");
    super::send_line(&mut host, &turn_id, 8, "\u{1f600}".repeat(1_000_000)).expect("the notice is sent");
    let mut decoder = tumpel_guest::Decoder::default();
    decoder.push(&host);
    let Some(tumpel_protocol::types::GuestMessage::GuestTurnLine(line)) = decoder.take().expect("a frame") else {
        panic!("a turn line");
    };
    assert_eq!(line.line_seq.0, 8);
    assert!(line.text.contains("4000000"), "{}", line.text.as_str());
}

#[test]
fn changing_the_tool_digest_or_path_order_restarts_a_warm_harness() {
    let keys = RandomState::new();
    let mut turn = start("claude-sonnet", &json!([]), &json!([]));
    let tools = json!([
        {"name":"build", "digest":"a".repeat(64), "content":"YQ=="},
        {"name":"check", "digest":"b".repeat(64), "content":"Yg=="}
    ]);
    turn.tools = serde_json::from_value(tools.clone()).expect("two tools");
    let running = launch(&keys, &turn);
    assert!(reuses(Some(&running), &launch(&keys, &turn)));
    turn.tools.swap(0, 1);
    assert!(!reuses(Some(&running), &launch(&keys, &turn)));
    turn.tools.swap(0, 1);
    turn.tools[0].digest = "c".repeat(64).try_into().expect("new digest");
    assert!(!reuses(Some(&running), &launch(&keys, &turn)));
}

#[test]
fn stream_json_redacts_tokens_and_preserves_ordinary_values() {
    let mut turn = start(
        "claude-sonnet",
        &json!([
            {"name":"API_KEY","value":"key-\"quoted\""},
            {"name":"CI","value":"enabled"},
            {"name":"DATABASE_URL","value":"process\nstart"},
            {"name":"TUMPEL_GITHUB_TOKENS","value":"owner=repo-token"},
        ]),
        &json!([]),
    );
    turn.credential.credential_file = Some(
        serde_json::from_value(json!({
            "path": ".claude/credentials.json",
            "value": json!({
                "providers": [{"ApiKey": "file-token", "subscriptionType": "standard"}],
                "token_type": "Bearer",
            }).to_string()
        }))
        .expect("credential file"),
    );
    let redaction = super::CredentialRedaction::new(&turn.credential, None).expect("redaction");
    let text = json!({
        "type": "assistant",
        "ok": true,
        "output": "enabled standard process\nstart: Bearer key-\"quoted\", file-token and repo-token",
    })
    .to_string();
    let mut bytes = Vec::new();
    super::send_line(&mut bytes, &turn.turn_id, 1, redaction.apply(&text)).expect("transcript frame");
    let mut decoder = tumpel_guest::Decoder::default();
    decoder.push(&bytes);
    let Some(tumpel_protocol::types::GuestMessage::GuestTurnLine(line)) = decoder.take().expect("valid frame") else {
        panic!("a turn line");
    };
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&line.text).expect("valid stream JSON"),
        json!({
            "type": "assistant",
            "ok": true,
            "output": "enabled standard [redacted DATABASE_URL]: Bearer [redacted API_KEY], [redacted CREDENTIAL_FILE] and [redacted TUMPEL_GITHUB_TOKENS]",
        })
    );
}

#[test]
fn a_vibe_export_without_readable_usage_ends_the_turn_with_a_warning_and_keeps_its_reason() {
    let dir = std::env::temp_dir().join(format!("tumpel-vibe-export-{}", std::process::id()));
    std::fs::create_dir(&dir).expect("a scratch directory for the exports");
    let export = dir.join("export.json");
    let protocol = GuestHarnessProtocol::VibeStreaming;
    for (written, warning) in [
        (
            r#"{"outcome":"config_error","usage":null}"#,
            "Vibe did not report token usage at turn end",
        ),
        (
            r#"{"outcome":"finished","usage":{"input_tokens":"many","output_tokens":1,"cached_input_tokens":0}}"#,
            "Could not read the token usage Vibe reported at turn end: invalid type: string \"many\"",
        ),
    ] {
        for reason in [GuestTurnEndReason::Completed, GuestTurnEndReason::HarnessExited] {
            std::fs::write(&export, written).expect("the export");
            let mut spend = super::Spend::new(&protocol);
            spend.read_vibe_export(&export);
            let super::Ending::Turn {
                reason: kept,
                detail,
                metrics,
                warning: reported,
                ..
            } = super::with_spend(
                super::ended(reason.clone(), "stderr tail"),
                &mut spend,
                &protocol,
                true,
                Path::new(super::usage::CODEX_LIMITS_FILE),
            )
            .expect("a turn ending")
            else {
                panic!("a turn ending");
            };
            assert_eq!(kept, reason);
            assert_eq!(detail, "stderr tail");
            assert_eq!(metrics, Vec::<tumpel_protocol::types::GuestMetric>::new());
            assert!(reported.expect("a warning").starts_with(warning));
        }
    }
}

#[test]
fn a_line_count_that_fails_keeps_the_turn_result_and_its_metrics_and_warns() {
    let counting = super::Counting::begin(
        Path::new("/nonexistent/workspace").to_path_buf(),
        vec![("PATH".to_string(), "/usr/local/bin:/usr/bin:/bin".to_string())],
        crate::memory::Confinement::Score {
            score: c"/proc/self/oom_score_adj".to_owned(),
        },
        (None, Duration::from_secs(5)),
        std::time::Instant::now(),
    );
    let tokens = super::usage::metric(("turn.tokens", "{token}", "Tokens"), 7.0, &[]).expect("a metric");
    let super::Ending::Turn {
        reason,
        metrics,
        warning,
        ..
    } = super::with_change(
        super::Ending::Turn {
            reason: GuestTurnEndReason::Completed,
            detail: String::new(),
            metrics: vec![tokens.clone()],
            plan_limit_resets_at: None,
            warning: Some("the box disk is full".to_string()),
        },
        &counting,
    )
    else {
        panic!("a turn ending");
    };
    assert_eq!(reason, GuestTurnEndReason::Completed);
    assert_eq!(metrics, vec![tokens]);
    assert!(warning
        .expect("a warning")
        .starts_with("the box disk is full; counting the lines the turn pushed failed"));
}

fn host_frames(
    host: std::os::unix::net::UnixStream,
    mut peer: std::os::unix::net::UnixStream,
) -> Vec<tumpel_protocol::types::GuestMessage> {
    drop(host);
    let mut bytes = Vec::new();
    std::io::Read::read_to_end(&mut peer, &mut bytes).expect("the host reads the frames");
    let mut decoder = tumpel_guest::Decoder::default();
    decoder.push(&bytes);
    std::iter::from_fn(|| decoder.take().expect("a frame")).collect()
}

#[test]
fn a_reused_harness_gets_each_turns_end_time_with_its_prompt() {
    let mut guest = shell_state(forwarder());
    let (mut host, peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    let turn = start("m", &json!([]), &json!([]));
    let mut echo = std::process::Command::new("sh");
    echo.args([
        "-c",
        r#"while IFS= read -r line; do case "$line" in "printf "*) eval "$line" ;; "") ;; *) printf '%s\n' "$line" ;; esac; done"#,
    ]);
    let harness = guest
        .start_process(echo, Vec::new(), false, &turn)
        .expect("the harness starts");
    let pid = harness.child.id();
    guest.harness = Some(harness);
    let redaction = super::CredentialRedaction::new(&turn.credential, None).expect("redaction");
    let protocol = GuestHarnessProtocol::ShellLines;
    for seconds in [600, 3000] {
        let mut turn = turn.clone();
        turn.turn_seconds = std::num::NonZeroU32::new(seconds);
        let ending = guest
            .exchange(
                &turn,
                &mut host,
                &redaction,
                "2026-12-20T10:50:00Z".parse().expect("a UTC time"),
                &protocol,
                &mut super::Spend::new(&protocol),
                true,
                &super::Notices::default(),
            )
            .expect("the turn ends");
        assert!(matches!(
            ending,
            super::Ending::Turn {
                reason: GuestTurnEndReason::Completed,
                ..
            }
        ));
    }
    let harness = guest.harness.take().expect("the harness still runs");
    assert_eq!(harness.child.id(), pid);
    harness.stop();
    let seen: Vec<String> = host_frames(host, peer)
        .into_iter()
        .map(|frame| match frame {
            tumpel_protocol::types::GuestMessage::GuestTurnLine(line) => line.text.as_str().to_string(),
            _ => panic!("only turn lines"),
        })
        .collect();
    assert_eq!(
        seen,
        [
            "This turn ends at 2026-12-20T11:00:00Z. Run `date -u` to see how much time is left.",
            "fix the build",
            "This turn ends at 2026-12-20T11:40:00Z. Run `date -u` to see how much time is left.",
            "fix the build",
        ]
    );
}

fn steer(turn_id: &str, steer_id: &str) -> Value {
    json!({ "type": "TurnSteer", "turnId": turn_id, "steerId": steer_id, "prompt": "use pnpm" })
}

fn steers(ids: &[&str]) -> Steers {
    let mut steers = Steers::default();
    for id in ids {
        steers.input(&serde_json::from_value(steer("turn-1", id)).expect("a steer"));
    }
    steers
}

#[test]
fn a_steered_turn_ends_only_when_each_steer_is_over_and_no_result_is_due() {
    let claude = GuestHarnessProtocol::ClaudeStreamJson;
    let result = r#"{"type":"result"}"#;
    let naming = r#"{"type":"result","user_message_uuids":["prompt-1","steer-1"]}"#;
    let background = r#"{"type":"result","origin":{"kind":"task-notification"}}"#;
    let started = r#"{"type":"command_lifecycle","command_uuid":"steer-1","state":"started"}"#;
    let completed = r#"{"type":"command_lifecycle","command_uuid":"steer-1","state":"completed"}"#;
    let cancelled = r#"{"type":"command_lifecycle","command_uuid":"steer-1","state":"cancelled"}"#;
    let discarded = r#"{"type":"command_lifecycle","command_uuid":"steer-1","state":"discarded"}"#;
    let refused = r#"{"type":"command_lifecycle","command_uuid":"steer-1","state":"refused"}"#;
    for (case, lines) in [
        ("joined a running answer", vec![started, completed, result]),
        ("joined a running answer that gave no end state", vec![started, naming]),
        (
            "got its own answer that gave no end state",
            vec![result, started, naming],
        ),
        ("completed", vec![result, started, result, completed]),
        ("cancelled", vec![result, started, result, cancelled]),
        ("discarded", vec![result, started, result, discarded]),
        ("refused", vec![result, started, result, refused]),
        (
            "waited for a background task",
            vec![result, background, started, result, completed],
        ),
        ("joined a background task", vec![result, started, completed, background]),
        (
            "a background task came in between",
            vec![result, started, background, result, completed],
        ),
    ] {
        let mut steers = steers(&["steer-1"]);
        let last = lines.len() - 1;
        for (index, line) in lines.into_iter().enumerate() {
            steers.read(line);
            assert_eq!(steers.end_turn(&claude, line), index == last, "{case}: line {index}");
        }
    }
}

#[test]
fn a_steer_is_confirmed_by_the_first_main_answer_after_its_echo_while_it_is_not_over() {
    let echo = |id: &str| json!({ "type": "user", "uuid": id, "isReplay": true });
    let state = |id: &str, state: &str| json!({ "type": "command_lifecycle", "command_uuid": id, "state": state });
    let answer = json!({ "type": "assistant", "parent_tool_use_id": null });
    let subagent = json!({ "type": "assistant", "parent_tool_use_id": "tool-1" });
    let result = |ids: &[&str]| json!({ "type": "result", "user_message_uuids": ids });
    for (case, lines, confirmed) in [
        (
            "an echo, a subagent's answer and a result prove nothing",
            vec![echo("steer-1"), subagent.clone(), result(&["steer-1"]), answer.clone()],
            vec![],
        ),
        (
            "an answer before the echo proves nothing and the first one after it does",
            vec![
                answer.clone(),
                echo("steer-1"),
                subagent,
                answer.clone(),
                answer.clone(),
            ],
            vec!["steer-1"],
        ),
        (
            "a hook refuses the prompt that merges two steers and lets the third through",
            vec![
                state("steer-1", "started"),
                state("steer-2", "started"),
                echo("steer-1"),
                result(&["steer-1", "steer-2"]),
                state("steer-1", "completed"),
                state("steer-2", "completed"),
                state("steer-3", "started"),
                echo("steer-3"),
                answer.clone(),
            ],
            vec!["steer-3"],
        ),
        (
            "two steers join one answer",
            vec![echo("steer-1"), echo("steer-2"), answer],
            vec!["steer-1", "steer-2"],
        ),
    ] {
        let mut steers = steers(&["steer-1", "steer-2", "steer-3"]);
        let read: Vec<String> = lines
            .iter()
            .flat_map(|line| steers.read(&line.to_string()))
            .map(|id| id.to_string())
            .collect();
        assert_eq!(read, confirmed, "{case}");
    }
}

const DELIVERED: &str = "delivered steer-1";
const REPEATED: &str = "once the repeat is confirmed";

fn steering_host(peer: &std::os::unix::net::UnixStream, reply: &[&str], confirmed: &Path) -> Vec<String> {
    use std::io::{Read, Write};
    let (mut from_box, mut to_box) = (peer, peer);
    let mut push = |steers: &[(&str, &str)]| {
        for (turn_id, steer_id) in steers {
            let frame = tumpel_guest::encode(&steer(turn_id, steer_id)).expect("a steer frame");
            to_box.write_all(&frame).expect("the steer is sent");
        }
    };
    let mut decoder = tumpel_guest::Decoder::default();
    let mut buffer = [0u8; 4096];
    let mut seen: Vec<String> = Vec::new();
    loop {
        let size = from_box.read(&mut buffer).expect("the host reads the frames");
        if size == 0 {
            return seen;
        }
        decoder.push(&buffer[..size]);
        while let Some(frame) = decoder.take().expect("a frame") {
            seen.push(match frame {
                tumpel_protocol::types::GuestMessage::GuestTurnLine(line) => line.text.to_string(),
                tumpel_protocol::types::GuestMessage::ChannelTurnSteerDelivered(delivered) => {
                    format!("delivered {}", *delivered.steer_id)
                }
                other => panic!("unexpected {other:?}"),
            });
            let confirmations = seen.iter().filter(|line| *line == DELIVERED).count();
            if seen.len() == 1 {
                push(&[("turn-0", "steer-0"), ("turn-1", "steer-1")]);
                if !reply.iter().any(|line| line.contains("assistant")) {
                    push(&[("turn-1", "steer-1")]);
                }
            } else if seen.last().is_some_and(|line| line == DELIVERED) && reply.contains(&REPEATED) {
                if confirmations == 1 {
                    push(&[("turn-1", "steer-1")]);
                } else {
                    std::fs::write(confirmed, "\n").expect("the harness goes on");
                }
            }
        }
    }
}

fn steered_turn(reply: &[&str]) -> (Vec<String>, String) {
    let dir = tempfile::tempdir().expect("a directory for the harness");
    let (read, confirmed) = (dir.path().join("read"), dir.path().join("confirmed"));
    let script = format!(
        r#"mkfifo '{confirmed}'
        read -r prompt
        echo '{{"type":"user","uuid":"prompt-1","isReplay":true,"message":{{"content":[{{"type":"text"}}]}}}}'
        echo '{{"type":"system"}}'
        read -r steer
        printf '%s\n' "$steer" > '{read}'
        for line in '{reply}'; do
            case "$line" in
                '{REPEATED}') read -r go < '{confirmed}' ;;
                *) printf '%s\n' "$line" ;;
            esac
        done
        cat >> '{read}'"#,
        read = read.display(),
        confirmed = confirmed.display(),
        reply = reply.join("' '"),
    );
    let mut command = std::process::Command::new("sh");
    command.args(["-c", &script]);
    let mut guest = shell_state(forwarder());
    let turn = start("m", &json!([]), &json!([]));
    let harness = guest
        .start_process(command, Vec::new(), false, &turn)
        .expect("the harness starts");
    guest.harness = Some(harness);
    let redaction = super::CredentialRedaction::new(&turn.credential, None).expect("redaction");
    let protocol = GuestHarnessProtocol::ClaudeStreamJson;
    let (mut host, peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    let (ending, seen) = std::thread::scope(|scope| {
        let control = scope.spawn(|| steering_host(&peer, reply, &confirmed));
        let ending = guest.exchange(
            &turn,
            &mut host,
            &redaction,
            chrono::Utc::now(),
            &protocol,
            &mut super::Spend::new(&protocol),
            true,
            &super::Notices::default(),
        );
        drop(host);
        (ending, control.join().expect("the host read every frame"))
    });
    assert!(matches!(
        ending,
        Ok(super::Ending::Turn {
            reason: GuestTurnEndReason::Completed,
            ..
        })
    ));
    let super::Harness { mut child, stdin, .. } = guest.harness.take().expect("the harness still runs");
    drop(stdin);
    child.wait().expect("the harness ends with its input");
    (seen, std::fs::read_to_string(&read).expect("what the harness read"))
}

#[test]
fn a_steer_sent_twice_is_written_once_and_the_repeat_is_confirmed_only_after_the_first_was() {
    let written = json!({
        "type": "user",
        "uuid": "steer-1",
        "message": { "role": "user", "content": [{
            "type": "text",
            "text": "The person steering this turn says:\n\nuse pnpm",
        }] },
    });
    let system = r#"{"type":"system"}"#;
    let echo = r#"{"type":"user","uuid":"steer-1","isReplay":true,"message":{"content":[{"type":"text"}]}}"#;
    let started = r#"{"type":"command_lifecycle","command_uuid":"steer-1","state":"started"}"#;
    let completed = r#"{"type":"command_lifecycle","command_uuid":"steer-1","state":"completed"}"#;
    let answer = r#"{"type":"assistant","message":{}}"#;
    let fixed = r#"{"type":"result","result":"fixed"}"#;
    let switched = r#"{"type":"result","result":"switched","user_message_uuids":["steer-1"]}"#;
    let background = r#"{"type":"result","origin":{"kind":"task-notification"},"user_message_uuids":["steer-1"]}"#;
    let blocked = r#"{"type":"result","result":"blocked by hook"}"#;
    for (reply, transcript) in [
        (
            vec![echo, started, answer, REPEATED, completed, fixed],
            vec![system, echo, DELIVERED, answer, DELIVERED, fixed],
        ),
        (
            vec![fixed, started, echo, answer, switched],
            vec![system, fixed, echo, DELIVERED, answer, switched],
        ),
        (
            vec![fixed, echo, started, answer, completed, background],
            vec![system, fixed, echo, DELIVERED, answer, background],
        ),
        (
            vec![echo, started, answer, background, fixed],
            vec![system, echo, DELIVERED, answer, fixed],
        ),
        (vec![fixed, started, blocked, completed], vec![system, fixed, blocked]),
    ] {
        let (seen, read) = steered_turn(&reply);
        assert_eq!(seen, transcript);
        assert_eq!(serde_json::from_str::<Value>(&read).expect("one message"), written);
    }
}

#[test]
fn a_failed_redaction_setup_still_ends_the_turn_harness_start_failed() {
    let mut guest = shell_state(forwarder());
    let mut turn = start("m", &json!([]), &json!([]));
    turn.last_line_seq = tumpel_protocol::types::Sequence(41);
    let (mut host, peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    guest.redaction = |_, _| Err("preparing credential redaction: too big".to_string());
    guest.run(&turn, &mut host).expect("the turn end is sent");
    let frames = host_frames(host, peer);
    let [tumpel_protocol::types::GuestMessage::GuestTurnEnd(end)] = frames.as_slice() else {
        panic!("one turn end");
    };
    assert_eq!(end.reason, GuestTurnEndReason::HarnessStartFailed);
    assert_eq!(end.last_line_seq.0, 41);
    assert_eq!(end.turn_id.as_str(), "turn-1");
    assert_eq!(end.detail.as_str(), "preparing credential redaction: too big");
}

#[test]
fn a_turn_reports_the_whole_box_after_it_ran_out_of_memory_and_its_reading_after_a_kill_in_a_limited_group() {
    let dir = tempfile::tempdir().expect("a scratch directory");
    let log = dir.path().join("kmsg");
    std::fs::write(&log, "").expect("the fake kernel log is written");
    std::fs::write(
        dir.path().join("meminfo"),
        "MemTotal: 1048576 kB\nMemAvailable: 741376 kB\n",
    )
    .expect("the fake meminfo is written");
    let mut guest = shell_state(forwarder());
    guest.memory.kernel = crate::memory::KernelLog::open(&log).expect("the fake kernel log opens");
    guest.memory.proc_root = dir.path().to_path_buf();
    let (mut host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    let whole = "3,1520,8312450,-;Out of memory: Killed process 1234 (rustc) total-vm:812344kB, anon-rss:546012kB";
    let limited =
        "3,1521,8312455,-;Memory cgroup out of memory: Killed process 1300 (node) total-vm:612344kB, anon-rss:246012kB";
    for (before, during, exit, reason, used) in [
        ("", whole, "exec sh", GuestTurnEndReason::Completed, 1024.0),
        (whole, "", "exec sh", GuestTurnEndReason::Completed, 300.0),
        ("", limited, "exec sh", GuestTurnEndReason::Completed, 300.0),
        ("", whole, "exit 1", GuestTurnEndReason::HarnessOutOfMemory, 1024.0),
        ("", limited, "exit 1", GuestTurnEndReason::HarnessOutOfMemory, 300.0),
    ] {
        let mut grown = std::fs::read(&log).expect("the fake kernel log is read");
        grown.extend(before.as_bytes());
        std::fs::write(&log, grown).expect("the fake kernel log grows");
        let meter = guest.memory.measure().expect("the measurement starts");
        let start = start("m", &json!([]), &json!([]));
        let mut shell = std::process::Command::new("sh");
        shell.args([
            "-c",
            &format!("read -r line; printf '%s' '{during}' >> '{}'; {exit}", log.display()),
        ]);
        let harness = guest
            .start_process(shell, Vec::new(), false, &start)
            .expect("the shell starts");
        guest.harness = Some(harness);
        let redaction = super::CredentialRedaction::new(&start.credential, None).expect("redaction");
        let protocol = GuestHarnessProtocol::ShellLines;
        let ending = guest
            .exchange(
                &start,
                &mut host,
                &redaction,
                chrono::Utc::now(),
                &protocol,
                &mut super::Spend::new(&protocol),
                true,
                &super::Notices::default(),
            )
            .expect("the turn ends");
        guest.harness.take().expect("the shell ran").stop();
        let super::Ending::Turn {
            reason: ended,
            metrics,
            warning,
            ..
        } = guest.measured(meter, ending, None)
        else {
            panic!("a turn ending");
        };
        let case = format!("{before:?} before the turn, {during:?} in it, then {exit}");
        assert_eq!(ended, reason, "{case}");
        assert_eq!(warning, None, "{case}");
        let points: Vec<_> = metrics
            .iter()
            .map(|point| (point.metric.as_str(), point.unit.as_str(), point.value))
            .collect();
        assert_eq!(points, [("turn.memory.used", "MiB", used)], "{case}");
    }
}

#[test]
fn a_memory_reading_that_fails_keeps_the_turn_result_and_warns() {
    let super::Ending::Turn {
        reason,
        metrics,
        warning,
        ..
    } = super::with_memory(
        super::ended(GuestTurnEndReason::Completed, ""),
        Err("reading /proc/meminfo: No such file or directory".to_string()),
    )
    else {
        panic!("a turn ending");
    };
    assert_eq!(reason, GuestTurnEndReason::Completed);
    assert_eq!(metrics, Vec::<tumpel_protocol::types::GuestMetric>::new());
    assert_eq!(
        warning.as_deref(),
        Some("measuring the memory of the box failed, so turn.memory.used is missing for this turn: reading /proc/meminfo: No such file or directory")
    );
}

#[test]
fn a_layer_capture_gets_what_is_left_of_the_turn_and_a_work_capture_the_clone_limit() {
    let clone = Duration::from_secs(1);
    let left = Some(Duration::from_mins(10));

    assert_eq!(
        capture_limit(&ChannelSnapshotCapture::Layer, clone, left),
        Ok(Duration::from_mins(10))
    );
    assert_eq!(capture_limit(&ChannelSnapshotCapture::Work, clone, left), Ok(clone));
}

fn shell(dir: &Path, script: &str) {
    let ran = std::process::Command::new("sh")
        .args(["-euc", script])
        .current_dir(dir)
        .status()
        .expect("sh runs");
    assert!(ran.success(), "{script}");
}

fn turn_reason(
    guest: &mut super::GuestState,
    script: &str,
    turn: &GuestTurnStart,
    host: &mut std::os::unix::net::UnixStream,
) -> GuestTurnEndReason {
    let mut command = std::process::Command::new("sh");
    command.args(["-c", script]);
    let harness = guest
        .start_process(command, Vec::new(), false, turn)
        .expect("the harness starts");
    guest.harness = Some(harness);
    let redaction = super::CredentialRedaction::new(&turn.credential, None).expect("redaction");
    let (ending, _) = guest
        .turn(turn, host, &redaction, chrono::Utc::now())
        .expect("the turn ends");
    guest.harness.take().expect("the harness ran").stop();
    match ending {
        super::Ending::Turn { reason, .. } => reason,
        super::Ending::Clone(failure) => panic!("{failure:?}"),
    }
}

fn prompt_on(stdin: &Path) -> String {
    let line = std::fs::read_to_string(stdin).expect("the harness read a prompt");
    let message: Value = serde_json::from_str(&line).expect("a user message");
    message["message"]["content"][0]["text"]
        .as_str()
        .expect("a prompt")
        .to_string()
}

#[test]
fn a_turn_after_a_failed_setup_command_runs_with_the_notice_and_its_redacted_error_in_the_prompt() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r#"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt
        echo '#!/bin/sh' > setup
        echo 'echo "The dependencies differ." > .git/tumpel-prebuild-notice' >> setup
        echo 'echo "onCreateCommand exited with 1: denied for $NPM_LOGIN" >&2; exit 1' >> setup
        chmod +x setup"#,
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    guest.constraints_file = root.path().join("constraints.md");
    guest.config.protocol = GuestHarnessProtocol::ClaudeStreamJson;
    let stdin = root.path().join("stdin");
    let harness = format!(
        r#"read -r line; printf '%s' "$line" > '{}'; echo '{{"type":"result"}}'"#,
        stdin.display()
    );
    let variables = json!([{ "name": "NPM_LOGIN", "value": "swordfish-swordfish", "secret": true }]);
    let turn = start("m", &variables, &json!([]));
    let (mut host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");

    let reason = turn_reason(&mut guest, &harness, &turn, &mut host);

    assert_eq!(reason, GuestTurnEndReason::Completed);
    let prompt = prompt_on(&stdin);
    assert!(
        prompt.starts_with("The dependencies differ.\n\nThe repository's setup commands failed before this turn"),
        "{prompt}"
    );
    assert!(
        prompt.ends_with("onCreateCommand exited with 1: denied for [redacted NPM_LOGIN]\n\nfix the build"),
        "{prompt}"
    );
    assert!(!root.path().join("workspace/.git/tumpel-prebuilt").exists());
}

#[test]
fn a_turn_whose_setup_commands_ran_the_box_out_of_memory_reports_the_whole_box() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt kmsg
        echo '3,1520,8312450,-;Out of memory: Killed process 1234 (rustc) total-vm:812344kB' > killed
        echo '#!/bin/sh' > setup
        echo 'cat ../killed >> ../kmsg' >> setup
        chmod +x setup",
    );
    std::fs::write(
        root.path().join("meminfo"),
        "MemTotal: 1048576 kB\nMemAvailable: 741376 kB\n",
    )
    .expect("the fake meminfo is written");
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    guest.constraints_file = root.path().join("constraints.md");
    guest.config.protocol = GuestHarnessProtocol::ClaudeStreamJson;
    guest.memory.kernel = crate::memory::KernelLog::open(&root.path().join("kmsg")).expect("the fake kernel log opens");
    guest.memory.proc_root = root.path().to_path_buf();
    let turn = start("m", &json!([]), &json!([]));
    let (mut host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");

    let meter = guest.memory.measure().expect("the measurement starts");
    let reason = turn_reason(
        &mut guest,
        r#"read -r line; echo '{"type":"result"}'"#,
        &turn,
        &mut host,
    );

    assert_eq!(reason, GuestTurnEndReason::Completed);
    assert_eq!(guest.memory.used_mib(meter), Ok(1024));
}

#[test]
fn a_box_booted_on_a_kept_disk_passes_on_the_new_digest_and_notice_and_keeps_the_sessions_edits() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r"git init --quiet source
        echo committed > source/notes
        git -C source add notes
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt workspace/.git/tumpel-prebuild-input
        mkdir written
        printf '%064d' 1 > written/tumpel-prebuild-digest
        echo '#!/bin/sh' > setup
        echo 'cp ../written/* .git/' >> setup
        chmod +x setup",
    );
    let boot = || {
        let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
        guest.setup_program = root.path().join("setup");
        guest.constraints_file = root.path().join("constraints.md");
        guest.config.protocol = GuestHarnessProtocol::ClaudeStreamJson;
        guest
    };
    let stdin = root.path().join("stdin");
    let harness = format!(
        r#"read -r line; printf '%s' "$line" > '{}'; echo '{{"type":"result"}}'"#,
        stdin.display()
    );
    let turn = start("m", &json!([]), &json!([]));
    let run = |guest: &mut super::GuestState| {
        let (mut host, peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
        let reason = turn_reason(guest, &harness, &turn, &mut host);
        assert_eq!(reason, GuestTurnEndReason::Completed);
        let digest = host_frames(host, peer).into_iter().find_map(|frame| match frame {
            tumpel_protocol::types::GuestMessage::GuestTurnRepositoryReady(ready) => {
                ready.prebuild_input_digest.map(|digest| digest.to_string())
            }
            _ => None,
        });
        (digest, prompt_on(&stdin))
    };

    let first_boot = run(&mut boot());
    shell(
        root.path(),
        r"echo edited > workspace/notes
        printf '%064d' 2 > written/tumpel-prebuild-digest
        echo 'The dependencies differ.' > written/tumpel-prebuild-notice",
    );
    let mut rebooted = boot();
    let second_boot = run(&mut rebooted);
    let same_boot = run(&mut rebooted);

    assert_eq!(first_boot, (Some(format!("{:064}", 1)), "fix the build".to_string()));
    assert_eq!(
        second_boot,
        (
            Some(format!("{:064}", 2)),
            "The dependencies differ.\n\nfix the build".to_string()
        )
    );
    assert_eq!(same_boot, (None, "fix the build".to_string()));
    let notes = std::fs::read_to_string(root.path().join("workspace/notes")).expect("the notes are readable");
    assert_eq!(notes, "edited\n");
}

#[test]
fn a_notice_waits_for_the_next_turn_when_the_harness_fails_to_launch() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r#"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt
        echo '#!/bin/sh' > setup
        echo 'echo "The dependencies differ." > .git/tumpel-prebuild-notice' >> setup
        chmod +x setup"#,
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    guest.constraints_file = root.path().join("setup/constraints.md");
    guest.config.protocol = GuestHarnessProtocol::ClaudeStreamJson;
    let stdin = root.path().join("stdin");
    let harness = format!(
        r#"read -r line; printf '%s' "$line" > '{}'; echo '{{"type":"result"}}'"#,
        stdin.display()
    );
    let turn = start("m", &json!([]), &json!([]));
    let (mut host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");

    let failed = turn_reason(&mut guest, &harness, &turn, &mut host);
    guest.constraints_file = root.path().join("constraints.md");
    let reason = turn_reason(&mut guest, &harness, &turn, &mut host);

    assert_eq!(failed, GuestTurnEndReason::HarnessStartFailed);
    assert_eq!(reason, GuestTurnEndReason::Completed);
    assert_eq!(prompt_on(&stdin), "The dependencies differ.\n\nfix the build");
    assert!(!root.path().join("workspace/.git/tumpel-prebuild-notice").exists());
}

#[test]
fn an_unreadable_notice_fails_its_turn_and_the_next_turn_runs_the_start_script_again() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r#"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt
        printf '\377' > garbled
        echo '#!/bin/sh' > setup
        echo 'mv ../garbled .git/tumpel-prebuild-notice || echo "The dependencies differ." > .git/tumpel-prebuild-notice' >> setup
        chmod +x setup"#,
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    guest.constraints_file = root.path().join("constraints.md");
    guest.config.protocol = GuestHarnessProtocol::ClaudeStreamJson;
    let stdin = root.path().join("stdin");
    let harness = format!(
        r#"read -r line; printf '%s' "$line" > '{}'; echo '{{"type":"result"}}'"#,
        stdin.display()
    );
    let turn = start("m", &json!([]), &json!([]));
    let redaction = super::CredentialRedaction::new(&turn.credential, None).expect("redaction");
    let (mut host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");

    let (failed, _) = guest
        .turn(&turn, &mut host, &redaction, chrono::Utc::now())
        .expect("the turn ends");
    let reason = turn_reason(&mut guest, &harness, &turn, &mut host);

    assert!(matches!(failed, super::Ending::Clone(_)));
    assert_eq!(reason, GuestTurnEndReason::Completed);
    assert_eq!(prompt_on(&stdin), "The dependencies differ.\n\nfix the build");
}

#[test]
fn a_turn_whose_delivered_notice_cannot_be_deleted_still_completes_and_keeps_the_notice() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        mkdir -p workspace/.git/hooks
        echo 'The dependencies differ.' > workspace/.git/tumpel-prebuild-notice
        chmod a-w workspace/.git",
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.constraints_file = root.path().join("constraints.md");
    guest.config.protocol = GuestHarnessProtocol::ClaudeStreamJson;
    let stdin = root.path().join("stdin");
    let harness = format!(
        r#"read -r line; printf '%s' "$line" > '{}'; echo '{{"type":"result"}}'"#,
        stdin.display()
    );
    let turn = start("m", &json!([]), &json!([]));
    let (mut host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");

    let reason = turn_reason(&mut guest, &harness, &turn, &mut host);
    shell(root.path(), "chmod u+w workspace/.git");

    assert_eq!(reason, GuestTurnEndReason::Completed);
    assert_eq!(prompt_on(&stdin), "The dependencies differ.\n\nfix the build");
    assert!(root.path().join("workspace/.git/tumpel-prebuild-notice").exists());
}

#[test]
fn a_notice_left_by_a_cancelled_start_stays_out_of_the_prompt_when_the_next_start_writes_none() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt
        echo 'The dependencies differ.' > workspace/.git/tumpel-prebuild-notice
        echo '#!/bin/sh' > setup
        chmod +x setup",
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    guest.constraints_file = root.path().join("constraints.md");
    guest.config.protocol = GuestHarnessProtocol::ClaudeStreamJson;
    let stdin = root.path().join("stdin");
    let harness = format!(
        r#"read -r line; printf '%s' "$line" > '{}'; echo '{{"type":"result"}}'"#,
        stdin.display()
    );
    let turn = start("m", &json!([]), &json!([]));
    let (mut host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");

    let reason = turn_reason(&mut guest, &harness, &turn, &mut host);

    assert_eq!(reason, GuestTurnEndReason::Completed);
    assert_eq!(prompt_on(&stdin), "fix the build");
}

#[test]
fn a_turn_runs_after_setup_commands_that_take_longer_than_clone_seconds() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt
        echo '#!/bin/sh' > setup
        echo 'sleep 3' >> setup
        chmod +x setup",
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    guest.constraints_file = root.path().join("constraints.md");
    guest.config.protocol = GuestHarnessProtocol::ClaudeStreamJson;
    let stdin = root.path().join("stdin");
    let harness = format!(
        r#"read -r line; printf '%s' "$line" > '{}'; echo '{{"type":"result"}}'"#,
        stdin.display()
    );
    let turn = start("m", &json!([]), &json!([]));
    let (mut host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");

    let reason = turn_reason(&mut guest, &harness, &turn, &mut host);

    assert_eq!(reason, GuestTurnEndReason::Completed);
    assert_eq!(prompt_on(&stdin), "fix the build");
}

#[test]
fn a_shell_turn_prints_the_setup_error_and_never_runs_it() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r#"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt
        echo '#!/bin/sh' > setup
        echo 'echo "denied; echo injected" >&2; exit 1' >> setup
        chmod +x setup"#,
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    guest.constraints_file = root.path().join("constraints.md");
    let mut turn = start("m", &json!([]), &json!([]));
    turn.prompt = "echo built".to_string().try_into().expect("a prompt");
    let (mut host, peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");

    let reason = turn_reason(&mut guest, "exec sh", &turn, &mut host);

    assert_eq!(reason, GuestTurnEndReason::Completed);
    let lines: Vec<String> = host_frames(host, peer)
        .into_iter()
        .filter_map(|frame| match frame {
            tumpel_protocol::types::GuestMessage::GuestTurnLine(line) => Some(line.text.as_str().to_string()),
            _ => None,
        })
        .collect();
    let [notice, built] = lines.as_slice() else {
        panic!("{lines:?}");
    };
    assert!(notice.ends_with("reported: denied; echo injected"), "{notice}");
    assert_eq!(built, "built");
}

#[test]
fn a_setup_error_read_after_the_exit_reaches_the_turn_while_a_background_process_holds_standard_error() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt
        echo '#!/bin/sh' > setup
        echo 'sleep 60 &' >> setup
        echo '(sleep 1; echo denied >&2) &' >> setup
        echo 'exit 1' >> setup
        chmod +x setup",
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    guest.constraints_file = root.path().join("constraints.md");
    let mut turn = start("m", &json!([]), &json!([]));
    turn.prompt = "echo built".to_string().try_into().expect("a prompt");
    let (mut host, peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    let began = std::time::Instant::now();

    let reason = turn_reason(&mut guest, "exec sh", &turn, &mut host);

    assert_eq!(reason, GuestTurnEndReason::Completed);
    assert!(began.elapsed() < Duration::from_secs(30), "{:?}", began.elapsed());
    let lines: Vec<String> = host_frames(host, peer)
        .into_iter()
        .filter_map(|frame| match frame {
            tumpel_protocol::types::GuestMessage::GuestTurnLine(line) => Some(line.text.as_str().to_string()),
            _ => None,
        })
        .collect();
    let [notice, built] = lines.as_slice() else {
        panic!("{lines:?}");
    };
    assert!(notice.ends_with("reported: denied"), "{notice}");
    assert_eq!(built, "built");
}

#[test]
fn a_cancel_stops_the_setup_commands_and_leaves_them_for_the_next_turn() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt
        echo '#!/bin/sh' > setup
        echo 'sleep 30' >> setup
        chmod +x setup",
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    guest.constraints_file = root.path().join("constraints.md");
    let turn = start("m", &json!([]), &json!([]));
    let (mut host, mut peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    peer.write_all(&cancel_frame("turn-1")).expect("the cancel is sent");
    let began = std::time::Instant::now();

    let reason = turn_reason(&mut guest, "exec sh", &turn, &mut host);

    assert_eq!(reason, GuestTurnEndReason::Cancelled);
    assert!(began.elapsed() < Duration::from_secs(10), "{:?}", began.elapsed());
    assert!(root.path().join("workspace/.git/tumpel-prebuilt").exists());
}

#[test]
fn a_cancel_that_arrives_half_during_the_setup_commands_and_half_after_them_cancels_the_turn() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt
        echo '#!/bin/sh' > setup
        echo 'sleep 1' >> setup
        chmod +x setup",
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    guest.constraints_file = root.path().join("constraints.md");
    let turn = start("m", &json!([]), &json!([]));
    let (mut host, mut peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    let cancel = cancel_frame("turn-1");
    let (first, rest) = cancel.split_at(6);
    peer.write_all(first).expect("the first half is sent");
    let rest = rest.to_vec();
    let sending = std::thread::spawn(move || {
        std::io::Read::read_exact(&mut peer, &mut [0; 4]).expect("the repository is ready");
        peer.write_all(&rest).expect("the second half is sent");
        peer
    });

    let reason = turn_reason(&mut guest, "sleep 30", &turn, &mut host);

    assert_eq!(reason, GuestTurnEndReason::Cancelled);
    sending.join().expect("the cancel was sent");
}

#[test]
fn a_host_that_hangs_up_during_the_setup_commands_leaves_them_for_the_next_turn() {
    let root = tempfile::tempdir().expect("a scratch directory");
    shell(
        root.path(),
        r"git init --quiet source
        git -C source -c user.name=box -c user.email=box@acme.test commit --quiet --allow-empty -m start
        git clone --quiet source workspace
        touch workspace/.git/tumpel-prebuilt
        echo '#!/bin/sh' > setup
        echo 'sleep 30' >> setup
        chmod +x setup",
    );
    let mut guest = shell_state_in(&root.path().join("workspace"), 2, forwarder());
    guest.setup_program = root.path().join("setup");
    let turn = start("m", &json!([]), &json!([]));
    let redaction = super::CredentialRedaction::new(&turn.credential, None).expect("redaction");
    let (mut host, peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    drop(peer);

    let error = guest
        .turn(&turn, &mut host, &redaction, chrono::Utc::now())
        .map(drop)
        .expect_err("the turn fails");

    assert_eq!(error, "the host hung up during turn turn-1");
    assert!(root.path().join("workspace/.git/tumpel-prebuilt").exists());
}
