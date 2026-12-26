use serde_json::Value;
use tumpel_guest::tail;
use tumpel_protocol::types::{
    ChannelTurnCompleteWarning, GuestHarnessProtocol, GuestTurnEnd, GuestTurnEndReason, Sequence, TurnFailureReason,
};

const HARNESS_TEXT_LIMIT: usize = 2048;
const PLAN_LIMIT_PROTOCOL: u16 = 48;

pub fn turn_end(
    end: GuestTurnEnd,
    error: Option<(TurnFailureReason, String)>,
    channel_protocol: Option<u16>,
) -> Result<(Sequence, Option<ChannelTurnCompleteWarning>), (TurnFailureReason, String)> {
    let (mut reason, mut detail) = match (&end.reason, error) {
        (GuestTurnEndReason::Unrecognised(_), _) => {
            tumpel_channel::update_required();
            (TurnFailureReason::HarnessExited, end.detail.into())
        }
        (GuestTurnEndReason::HarnessOutOfMemory, _) => (TurnFailureReason::HarnessOutOfMemory, end.detail.into()),
        (GuestTurnEndReason::BoxDiskFull, _) => (TurnFailureReason::BoxDiskFull, end.detail.into()),
        (GuestTurnEndReason::SnapshotUnreadable, _) => (TurnFailureReason::SnapshotUnreadable, end.detail.into()),
        (GuestTurnEndReason::Cancelled, _) => (TurnFailureReason::Cancelled, end.detail.into()),
        (GuestTurnEndReason::CredentialRefused, _) => (
            TurnFailureReason::CredentialRefused,
            format!(
                "the harness needs its sign-in again: {}; renew the persona's credential",
                end.detail
            ),
        ),
        (GuestTurnEndReason::Completed, Some(failure)) => failure,
        (GuestTurnEndReason::HarnessExited, Some((reason, detail))) => (
            reason,
            format!("{detail}; the harness stopped ({}): {}", end.reason, end.detail),
        ),
        (GuestTurnEndReason::Completed, None) => {
            return Ok((
                end.last_line_seq,
                end.warning
                    .map(|warning| ChannelTurnCompleteWarning::try_from(String::from(warning)))
                    .transpose()
                    .map_err(|error| {
                        (
                            TurnFailureReason::HarnessExited,
                            format!("the guest's warning: {error}"),
                        )
                    })?,
            ));
        }
        (GuestTurnEndReason::HarnessExited | GuestTurnEndReason::HarnessStartFailed, _) => (
            TurnFailureReason::HarnessExited,
            format!("the harness stopped ({}): {}", end.reason, end.detail),
        ),
    };
    if reason == TurnFailureReason::HarnessReportedError
        && end.plan_limit_resets_at.is_some()
        && channel_protocol.is_some_and(|version| version >= PLAN_LIMIT_PROTOCOL)
    {
        reason = TurnFailureReason::PlanLimitReached;
    }
    if let Some(warning) = end.warning {
        detail.push_str("; ");
        detail.push_str(&warning);
    }
    Err((reason, detail))
}

const REFUSAL_MARKERS: [&str; 7] = [
    "invalid api key",
    "invalid bearer token",
    "oauth token",
    "authentication_error",
    "please run /login",
    "api error: 401",
    "no api key found",
];

const ANTIGRAVITY_REFUSALS: [&str; 2] = ["authentication failed", "Authentication required"];

const PI_REFUSAL_STATUSES: [&str; 2] = ["401", "403"];

const OPENCODE_REFUSAL_STATUSES: [u64; 2] = [401, 403];

const CODEX_REFUSAL_STATUSES: [&str; 2] = ["unexpected status 401", "unexpected status 403"];

const CODEX_STARTUP_REFUSALS: [&str; 3] = [
    "personal access token metadata request failed with status 401",
    "personal access token metadata request failed with status 403",
    "failed to decode agent identity JWT",
];

pub fn exit_result(protocol: &GuestHarnessProtocol, end: &GuestTurnEnd) -> Option<(TurnFailureReason, String)> {
    if *protocol != GuestHarnessProtocol::CodexExecJson || end.reason != GuestTurnEndReason::HarnessExited {
        return None;
    }
    let refusal = end
        .detail
        .lines()
        .find(|line| CODEX_STARTUP_REFUSALS.iter().any(|marker| line.contains(marker)))?;
    Some(classify(refusal.trim(), true))
}

pub fn responds(protocol: &GuestHarnessProtocol, line: &str) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return matches!(
            protocol,
            GuestHarnessProtocol::ShellLines | GuestHarnessProtocol::Unrecognised(_)
        );
    };
    let field = |pointer: &str| value.pointer(pointer).and_then(Value::as_str);
    match protocol {
        GuestHarnessProtocol::ClaudeStreamJson => match field("/type") {
            Some("assistant") => true,
            Some("system") => field("/subtype") == Some("status") && field("/status") == Some("compacting"),
            _ => false,
        },
        GuestHarnessProtocol::CodexExecJson => {
            matches!(field("/type"), Some("item.started" | "item.completed"))
                && matches!(
                    field("/item/type"),
                    Some(
                        "agent_message"
                            | "reasoning"
                            | "command_execution"
                            | "file_change"
                            | "mcp_tool_call"
                            | "web_search"
                            | "todo_list"
                    )
                )
        }
        GuestHarnessProtocol::GeminiStreamJson => match field("/type") {
            Some("message") => field("/role") == Some("assistant"),
            Some("tool_use") => true,
            _ => false,
        },
        GuestHarnessProtocol::VibeStreaming => field("/role") == Some("assistant"),
        GuestHarnessProtocol::PiRpc => {
            field("/type") == Some("message_start") && field("/message/role") == Some("assistant")
        }
        GuestHarnessProtocol::PromptOnStdin => matches!(field("/type"), Some("text" | "reasoning" | "tool_use")),
        GuestHarnessProtocol::AntigravityStreamJson => match field("/event") {
            Some("step_update") => matches!(field("/step_update/step_type"), Some("agent_response" | "tool")),
            Some("result") => true,
            _ => false,
        },
        GuestHarnessProtocol::ShellLines | GuestHarnessProtocol::Unrecognised(_) => true,
    }
}

pub fn error_result(protocol: &GuestHarnessProtocol, line: &str) -> Option<(TurnFailureReason, String)> {
    let value: Value = serde_json::from_str(line).ok()?;
    match protocol {
        GuestHarnessProtocol::ClaudeStreamJson => claude_error(&value),
        GuestHarnessProtocol::PiRpc => pi_error(&value),
        GuestHarnessProtocol::PromptOnStdin => opencode_error(&value),
        GuestHarnessProtocol::CodexExecJson => codex_error(&value),
        GuestHarnessProtocol::GeminiStreamJson => gemini_error(&value),
        GuestHarnessProtocol::AntigravityStreamJson => antigravity_error(&value),
        GuestHarnessProtocol::VibeStreaming | GuestHarnessProtocol::ShellLines => None,
        GuestHarnessProtocol::Unrecognised(_) => {
            tumpel_channel::update_required();
            None
        }
    }
}

fn pi_error(value: &Value) -> Option<(TurnFailureReason, String)> {
    let text = match value.get("type").and_then(Value::as_str)? {
        "response" if value.get("success").and_then(Value::as_bool) == Some(false) => value
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("a refused command without an error"),
        "message_end" if value.pointer("/message/stopReason").and_then(Value::as_str) == Some("error") => value
            .pointer("/message/errorMessage")
            .and_then(Value::as_str)
            .unwrap_or("an error message without errorMessage"),
        _ => return None,
    };
    let refused = PI_REFUSAL_STATUSES.iter().any(|status| text.starts_with(status));
    Some(classify(text, refused))
}

fn codex_error(value: &Value) -> Option<(TurnFailureReason, String)> {
    if value.get("type").and_then(Value::as_str) != Some("turn.failed") {
        return None;
    }
    let text = value
        .pointer("/error/message")
        .and_then(Value::as_str)
        .unwrap_or("an error event without a message");
    let refused = CODEX_REFUSAL_STATUSES.iter().any(|status| text.contains(status));
    Some(classify(text, refused))
}

fn gemini_error(value: &Value) -> Option<(TurnFailureReason, String)> {
    if value.get("type").and_then(Value::as_str) != Some("result")
        || value.get("status").and_then(Value::as_str) != Some("error")
    {
        return None;
    }
    let text = value
        .pointer("/error/message")
        .and_then(Value::as_str)
        .unwrap_or("an error result without a message");
    Some(classify(text, false))
}

fn antigravity_error(value: &Value) -> Option<(TurnFailureReason, String)> {
    if value.get("event").and_then(Value::as_str) != Some("result")
        || value.pointer("/result/status").and_then(Value::as_str) != Some("ERROR")
    {
        return None;
    }
    let error = value.pointer("/result/error").and_then(Value::as_str)?;
    let refused =
        ANTIGRAVITY_REFUSALS.iter().any(|marker| error.starts_with(marker)) || error.contains("API_KEY_INVALID");
    Some(classify(error, refused))
}

fn opencode_error(value: &Value) -> Option<(TurnFailureReason, String)> {
    if value.get("type").and_then(Value::as_str) != Some("error") {
        return None;
    }
    let error = value.get("error");
    let name = error.and_then(|error| error.get("name")).and_then(Value::as_str);
    let text = error
        .and_then(|error| error.pointer("/data/message"))
        .and_then(Value::as_str)
        .or(name)
        .unwrap_or("an error record with neither a message nor a name");
    let status = error
        .and_then(|error| error.pointer("/data/statusCode"))
        .and_then(Value::as_u64);
    let refused =
        name == Some("ProviderAuthError") || status.is_some_and(|status| OPENCODE_REFUSAL_STATUSES.contains(&status));
    Some(classify(text, refused))
}

fn claude_error(value: &Value) -> Option<(TurnFailureReason, String)> {
    if value.get("type").and_then(Value::as_str) == Some("assistant")
        && value.get("error").and_then(Value::as_str) == Some("billing_error")
    {
        let text = value
            .pointer("/message/content/0/text")
            .and_then(Value::as_str)
            .unwrap_or("billing_error");
        return Some((
            TurnFailureReason::CreditExhausted,
            format!(
                "the provider account ran out of credit: {}; add credit to the provider account or change the persona's secret set",
                tail(text, HARNESS_TEXT_LIMIT)
            ),
        ));
    }
    if value.get("type").and_then(Value::as_str) != Some("result")
        || value.get("is_error").and_then(Value::as_bool) != Some(true)
    {
        return None;
    }
    let result = value
        .get("result")
        .and_then(Value::as_str)
        .or_else(|| value.get("subtype").and_then(Value::as_str))
        .unwrap_or("an error result with neither result nor subtype");
    Some(classify(result, false))
}

fn classify(result: &str, refused: bool) -> (TurnFailureReason, String) {
    let lowered = result.to_lowercase();
    if refused || REFUSAL_MARKERS.iter().any(|marker| lowered.contains(marker)) {
        return (
            TurnFailureReason::CredentialRefused,
            format!(
                "the provider refused the credential: {}; renew the persona's credential",
                tail(result, HARNESS_TEXT_LIMIT)
            ),
        );
    }
    (
        TurnFailureReason::HarnessReportedError,
        format!(
            "the harness ended the turn with an error: {}; check the session's model and harness version",
            tail(result, HARNESS_TEXT_LIMIT)
        ),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    const STREAM: GuestHarnessProtocol = GuestHarnessProtocol::ClaudeStreamJson;

    #[test]
    fn a_completed_turn_keeps_completing_and_carries_the_guest_warning_while_a_full_disk_failure_fails_box_disk_full() {
        let end = |reason: &str, warning: Option<&str>| -> GuestTurnEnd {
            serde_json::from_value(serde_json::json!({
                "type": "TurnEnd", "turnId": "turn-1", "reason": reason, "lastLineSeq": 4,
                "detail": "the box disk of 32096 MiB is full", "warning": warning,
            }))
            .expect("a TurnEnd")
        };
        let completed = turn_end(end("Completed", Some("the box disk of 32096 MiB is full")), None, None)
            .map(|(seq, warning)| (seq.0, warning.map(String::from)));
        assert_eq!(
            completed,
            Ok((4, Some("the box disk of 32096 MiB is full".to_string())))
        );
        assert_eq!(
            turn_end(
                end("Completed", Some("the box disk of 32096 MiB is full")),
                Some((
                    TurnFailureReason::HarnessReportedError,
                    "the model is not served".to_string()
                )),
                None,
            )
            .map(|(seq, _)| seq.0),
            Err((
                TurnFailureReason::HarnessReportedError,
                "the model is not served; the box disk of 32096 MiB is full".to_string()
            ))
        );
        assert_eq!(
            turn_end(end("BoxDiskFull", None), None, None).map(|(seq, _)| seq.0),
            Err((
                TurnFailureReason::BoxDiskFull,
                "the box disk of 32096 MiB is full".to_string()
            ))
        );
    }

    #[test]
    fn a_guest_out_of_memory_wins_over_an_error_the_harness_printed() {
        let detail = "the box ran out of its 2048 MiB of memory and the kernel killed rustc (Out of memory: Killed process 1234 (rustc))";
        let end: GuestTurnEnd = serde_json::from_value(serde_json::json!({
            "type": "TurnEnd", "turnId": "turn-1", "reason": "HarnessOutOfMemory", "lastLineSeq": 4, "detail": detail,
        }))
        .expect("a TurnEnd");
        assert_eq!(
            turn_end(
                end,
                Some((
                    TurnFailureReason::HarnessReportedError,
                    "error: could not compile".to_string()
                )),
                None,
            )
            .map(|(seq, _)| seq.0),
            Err((TurnFailureReason::HarnessOutOfMemory, detail.to_string()))
        );
    }

    #[test]
    fn a_quota_warning_survives_a_harness_exit_and_a_completion_with_a_disk_warning() {
        let quota =
            "rate_limit_event field rate_limit_info.unifiedWindows must be an object to report Claude plan quota";
        let warnings = format!("the box disk of 32096 MiB is full; {quota}");
        let end = |reason, warning| -> GuestTurnEnd {
            serde_json::from_value(serde_json::json!({
                "type": "TurnEnd", "turnId": "turn-1", "reason": reason, "lastLineSeq": 4,
                "detail": "the harness exited mid-turn", "warning": warning,
            }))
            .expect("a TurnEnd")
        };
        assert_eq!(
            turn_end(end("HarnessExited", quota), None, None),
            Err((
                TurnFailureReason::HarnessExited,
                format!("the harness stopped (HarnessExited): the harness exited mid-turn; {quota}")
            ))
        );
        assert_eq!(
            turn_end(end("Completed", &warnings), None, None).map(|(seq, warning)| (seq.0, warning.map(String::from))),
            Ok((4, Some(warnings)))
        );
    }

    fn reason_of(protocol: &GuestHarnessProtocol, line: &str) -> Option<TurnFailureReason> {
        error_result(protocol, line).map(|(reason, _)| reason)
    }

    #[test]
    fn an_error_result_naming_an_invalid_key_is_a_refusal() {
        let line = r#"{"type":"result","subtype":"success","is_error":true,"result":"Invalid API key · Fix external API key"}"#;
        assert_eq!(
            error_result(&STREAM, line),
            Some((
                TurnFailureReason::CredentialRefused,
                "the provider refused the credential: Invalid API key · Fix external API key; renew the persona's credential".to_string()
            ))
        );
    }

    #[test]
    fn an_expired_oauth_token_is_a_refusal() {
        let line = r#"{"type":"result","is_error":true,"result":"OAuth token has expired. Please run /login"}"#;
        assert_eq!(reason_of(&STREAM, line), Some(TurnFailureReason::CredentialRefused));
    }

    #[test]
    fn a_provider_401_is_a_refusal() {
        let status = r#"{"type":"result","is_error":true,"result":"API Error: 401 {\"type\":\"error\",\"error\":{\"type\":\"authentication_error\",\"message\":\"invalid x-api-key\"}}"}"#;
        let kind = r#"{"type":"result","is_error":true,"result":"{\"type\":\"error\",\"error\":{\"type\":\"authentication_error\"}}"}"#;
        for line in [status, kind] {
            assert_eq!(reason_of(&STREAM, line), Some(TurnFailureReason::CredentialRefused));
        }
    }

    #[test]
    fn a_server_error_whose_request_id_holds_401_is_not_a_refusal() {
        let line = r#"{"type":"result","is_error":true,"result":"API Error: 500 {\"type\":\"error\",\"error\":{\"type\":\"api_error\",\"message\":\"Internal server error\"},\"request_id\":\"req_011CU401abc\"}"}"#;
        assert_eq!(reason_of(&STREAM, line), Some(TurnFailureReason::HarnessReportedError));
    }

    #[test]
    fn a_successful_result_or_a_line_that_is_no_result_is_no_error() {
        let ok = r#"{"type":"result","is_error":false,"result":"Invalid API key handling is fixed"}"#;
        let assistant = r#"{"type":"assistant","is_error":true,"result":"Invalid API key"}"#;
        for line in [ok, assistant, "not json"] {
            assert_eq!(error_result(&STREAM, line), None);
        }
    }

    #[test]
    fn an_error_result_that_is_not_a_refusal_names_what_the_harness_reported() {
        let line = r#"{"type":"result","subtype":"success","is_error":true,"result":"API Error: 404 {\"type\":\"error\",\"error\":{\"type\":\"not_found_error\",\"message\":\"model: claude-opus-4-1-20250805\"}}"}"#;
        let (reason, detail) = error_result(&STREAM, line).expect("an error result");
        assert_eq!(reason, TurnFailureReason::HarnessReportedError);
        assert!(detail.contains("model: claude-opus-4-1-20250805"), "{detail}");
        assert!(
            detail.ends_with("check the session's model and harness version"),
            "{detail}"
        );
    }

    const CLAUDE_BILLING: &str = r#"{"type":"assistant","message":{"id":"msg_01","container":null,"model":"<synthetic>","role":"assistant","stop_reason":"stop_sequence","stop_sequence":"","type":"message","usage":{"input_tokens":0,"output_tokens":0},"content":[{"type":"text","text":"Credit balance is too low"}],"context_management":null},"parent_tool_use_id":null,"session_id":"session-1","uuid":"uuid-1","error":"billing_error"}"#;

    const CLAUDE_BILLING_RESULT: &str = r#"{"type":"result","subtype":"success","is_error":true,"duration_ms":412,"num_turns":1,"result":"Credit balance is too low","session_id":"session-1","total_cost_usd":0}"#;

    #[test]
    fn claude_billing_error_is_credit_exhausted_and_names_the_fix() {
        assert_eq!(
            error_result(&STREAM, CLAUDE_BILLING),
            Some((
                TurnFailureReason::CreditExhausted,
                "the provider account ran out of credit: Credit balance is too low; add credit to the provider account or change the persona's secret set".to_string()
            ))
        );
        assert_eq!(
            reason_of(&STREAM, CLAUDE_BILLING_RESULT),
            Some(TurnFailureReason::HarnessReportedError)
        );
    }

    #[test]
    fn a_refusal_that_quotes_the_credit_text_stays_a_refusal() {
        let claude = r#"{"type":"result","is_error":true,"result":"Invalid API key · Credit balance is too low"}"#;
        let opencode =
            r#"{"type":"error","error":{"name":"ProviderAuthError","data":{"message":"Credit balance is too low"}}}"#;
        assert_eq!(reason_of(&STREAM, claude), Some(TurnFailureReason::CredentialRefused));
        assert_eq!(
            reason_of(&GuestHarnessProtocol::PromptOnStdin, opencode),
            Some(TurnFailureReason::CredentialRefused)
        );
    }

    #[test]
    fn an_error_result_without_text_names_its_subtype() {
        let line = r#"{"type":"result","subtype":"error_max_turns","is_error":true}"#;
        let (reason, detail) = error_result(&STREAM, line).expect("an error result");
        assert_eq!(reason, TurnFailureReason::HarnessReportedError);
        assert!(detail.contains("error_max_turns"), "{detail}");
    }

    #[test]
    fn an_error_result_with_neither_result_nor_subtype_still_fails_the_turn() {
        let line = r#"{"type":"result","is_error":true}"#;
        let (reason, detail) = error_result(&STREAM, line).expect("an error result");
        assert_eq!(reason, TurnFailureReason::HarnessReportedError);
        assert!(
            detail.contains("an error result with neither result nor subtype"),
            "{detail}"
        );
    }

    #[test]
    fn the_harness_text_in_a_detail_is_capped() {
        let text = format!("start{}end", "x".repeat(10_000));
        let line = format!(r#"{{"type":"result","is_error":true,"result":"{text}"}}"#);
        let (_, detail) = error_result(&STREAM, &line).expect("an error result");
        assert!(detail.len() < HARNESS_TEXT_LIMIT + 100, "{}", detail.len());
        assert!(detail.contains("xend"), "{detail}");
        assert!(!detail.contains("start"), "{detail}");
    }

    #[test]
    fn a_shell_harness_never_reports_an_error_result() {
        let line = r#"{"type":"result","is_error":true,"result":"Invalid API key"}"#;
        assert_eq!(error_result(&GuestHarnessProtocol::ShellLines, line), None);
    }

    const PI: GuestHarnessProtocol = GuestHarnessProtocol::PiRpc;

    #[test]
    fn a_pi_provider_401_or_a_missing_key_is_a_refusal() {
        let status = r#"{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"401: {\"message\":\"Missing Authentication header\",\"code\":401}"}}"#;
        let missing = r#"{"type":"response","command":"prompt","success":false,"error":"No API key found for openrouter.\n\nUse /login to log into a provider"}"#;
        for line in [status, missing] {
            assert_eq!(
                reason_of(&PI, line),
                Some(TurnFailureReason::CredentialRefused),
                "{line}"
            );
        }
    }

    #[test]
    fn a_pi_error_that_is_not_a_refusal_names_what_pi_reported() {
        let line = r#"{"type":"message_end","message":{"role":"assistant","stopReason":"error","errorMessage":"404: No endpoints found for qwen/qwen3-coderx. Request id 401"}}"#;
        let (reason, detail) = error_result(&PI, line).expect("an error message");
        assert_eq!(reason, TurnFailureReason::HarnessReportedError);
        assert!(detail.contains("No endpoints found for qwen/qwen3-coderx"), "{detail}");
    }

    #[test]
    fn a_pi_line_that_carries_no_error_is_no_error() {
        let stopped =
            r#"{"type":"message_end","message":{"role":"assistant","stopReason":"stop","errorMessage":"401"}}"#;
        let accepted = r#"{"type":"response","command":"prompt","success":true,"data":{"disposition":"started"}}"#;
        for line in [stopped, accepted] {
            assert_eq!(error_result(&PI, line), None, "{line}");
        }
    }

    const OPENCODE: GuestHarnessProtocol = GuestHarnessProtocol::PromptOnStdin;

    #[test]
    fn an_opencode_provider_401_or_a_missing_key_is_a_refusal() {
        let status = r#"{"type":"error","timestamp":1763215200000,"sessionID":"ses_5a1b2c3d4e5f","error":{"name":"APIError","data":{"message":"User not found.","statusCode":401,"isRetryable":false,"responseHeaders":{"content-type":"application/json"},"responseBody":"{\"error\":{\"message\":\"User not found.\",\"code\":401}}","metadata":{}}}}"#;
        let missing = r#"{"type":"error","timestamp":1763215200000,"sessionID":"ses_5a1b2c3d4e5f","error":{"name":"ProviderAuthError","data":{"providerID":"openrouter","message":"OpenRouter API key is missing. Pass it using the apiKey parameter or the OPENROUTER_API_KEY environment variable."}}}"#;
        for line in [status, missing] {
            assert_eq!(
                reason_of(&OPENCODE, line),
                Some(TurnFailureReason::CredentialRefused),
                "{line}"
            );
        }
    }

    #[test]
    fn an_opencode_error_that_is_not_a_refusal_names_what_opencode_reported() {
        let line = r#"{"type":"error","timestamp":1763215200000,"sessionID":"ses_5a1b2c3d4e5f","error":{"name":"APIError","data":{"message":"qwen/qwen3-coderx is not a valid model ID","statusCode":400,"isRetryable":false,"metadata":{}}}}"#;
        let (reason, detail) = error_result(&OPENCODE, line).expect("an error record");
        assert_eq!(reason, TurnFailureReason::HarnessReportedError);
        assert!(detail.contains("qwen/qwen3-coderx is not a valid model ID"), "{detail}");
    }

    const CODEX: GuestHarnessProtocol = GuestHarnessProtocol::CodexExecJson;

    #[test]
    fn a_codex_provider_401_or_403_is_a_refusal() {
        let unauthorized = r#"{"type":"turn.failed","error":{"message":"unexpected status 401 Unauthorized: Incorrect API key provided: sk-bogus., url: https://api.openai.com/v1/responses"}}"#;
        let forbidden = r#"{"type":"turn.failed","error":{"message":"unexpected status 403 Forbidden: Key limit exceeded, url: https://openrouter.ai/api/v1/responses"}}"#;
        for line in [unauthorized, forbidden] {
            assert_eq!(
                reason_of(&CODEX, line),
                Some(TurnFailureReason::CredentialRefused),
                "{line}"
            );
        }
    }

    fn codex_exit(detail: &str) -> GuestTurnEnd {
        serde_json::from_value(serde_json::json!({
            "type": "TurnEnd",
            "turnId": "turn-1",
            "reason": "HarnessExited",
            "detail": detail,
            "lastLineSeq": 0,
        }))
        .expect("the test end matches GuestTurnEnd")
    }

    #[test]
    fn a_codex_access_token_codex_refuses_at_startup_is_a_refusal() {
        let revoked = "the harness exited (exit status: 1) mid-turn; Reading prompt from stdin...\npersonal access token metadata request failed with status 401 Unauthorized\n";
        let not_a_token = "the harness exited (exit status: 1) mid-turn; failed to decode agent identity JWT: invalid credential JSON (Data at line 1 column 53)\n";
        for detail in [revoked, not_a_token] {
            let (reason, message) = exit_result(&CODEX, &codex_exit(detail)).expect("a refusal");
            assert_eq!(reason, TurnFailureReason::CredentialRefused, "{detail}");
            assert!(message.ends_with("renew the persona's credential"), "{message}");
        }
    }

    #[test]
    fn a_codex_error_line_before_a_completed_turn_does_not_fail_it() {
        let lines = [
            r#"{"type":"error","message":"stream disconnected before completion: error sending request for url (https://api.openai.com/v1/responses)"}"#,
            r#"{"type":"turn.completed","usage":{"input_tokens":10,"cached_input_tokens":0,"output_tokens":3}}"#,
        ];
        assert_eq!(lines.iter().find_map(|line| error_result(&CODEX, line)), None);
    }

    const GEMINI: GuestHarnessProtocol = GuestHarnessProtocol::GeminiStreamJson;

    const GEMINI_QUOTA: &str = r#"{"type":"result","timestamp":"2026-11-26T10:14:51.882Z","status":"error","error":{"type":"TerminalQuotaError","message":"[API Error: You have exhausted your capacity on this model. Your quota will reset after 6h41m12s.]"},"stats":{"total_tokens":0,"input_tokens":0,"output_tokens":0,"cached":0,"input":0,"duration_ms":0,"tool_calls":0,"models":{}}}"#;

    fn gemini_end(reason: &str, detail: &str) -> GuestTurnEnd {
        serde_json::from_value(serde_json::json!({
            "type": "TurnEnd",
            "turnId": "turn-1",
            "reason": reason,
            "detail": detail,
            "lastLineSeq": 3,
        }))
        .expect("the test end matches GuestTurnEnd")
    }

    #[test]
    fn a_gemini_429_fails_the_turn_with_what_gemini_reported() {
        let error = error_result(&GEMINI, GEMINI_QUOTA);
        let (reason, detail) = turn_end(
            gemini_end("HarnessExited", "the harness exited (exit status: 1) mid-turn; "),
            error,
            None,
        )
        .map(|(seq, _)| seq.0)
        .expect_err("a failed turn");
        assert_eq!(reason, TurnFailureReason::HarnessReportedError);
        assert!(
            detail.contains("You have exhausted your capacity on this model"),
            "{detail}"
        );
    }

    const ANTIGRAVITY: GuestHarnessProtocol = GuestHarnessProtocol::AntigravityStreamJson;

    #[test]
    fn an_antigravity_auth_error_result_fails_the_turn_credential_refused() {
        let signed_out =
            r#"{"event":"result","result":{"status":"ERROR","error":"Authentication required: sign in again"}}"#;
        let bad_key =
            r#"{"event":"result","result":{"status":"ERROR","error":"API key not valid (reason: API_KEY_INVALID)"}}"#;
        for line in [signed_out, bad_key] {
            let (reason, detail) = error_result(&ANTIGRAVITY, line).expect("an error result");
            assert_eq!(reason, TurnFailureReason::CredentialRefused);
            assert!(detail.ends_with("renew the persona's credential"), "{detail}");
        }
        let overloaded = r#"{"event":"result","result":{"status":"ERROR","error":"model overloaded"}}"#;
        assert_eq!(
            error_result(&ANTIGRAVITY, overloaded).map(|(reason, _)| reason),
            Some(TurnFailureReason::HarnessReportedError)
        );
    }

    #[test]
    fn a_gemini_exit_41_fails_the_turn_credential_refused_even_after_an_error_result() {
        let detail = "the harness exited (exit status: 41) mid-turn; Manual authorization is required but the current session is non-interactive.";
        let signed_out = r#"{"type":"result","timestamp":"2026-11-26T10:20:03.117Z","status":"error","error":{"type":"FatalAuthenticationError","message":"Manual authorization is required but the current session is non-interactive."},"stats":{"total_tokens":0,"input_tokens":0,"output_tokens":0,"cached":0,"input":0,"duration_ms":0,"tool_calls":0,"models":{}}}"#;
        for error in [None, error_result(&GEMINI, signed_out)] {
            let (reason, message) = turn_end(gemini_end("CredentialRefused", detail), error, None)
                .map(|(seq, _)| seq.0)
                .expect_err("a refused turn");
            assert_eq!(reason, TurnFailureReason::CredentialRefused);
            assert!(message.ends_with("renew the persona's credential"), "{message}");
        }
    }

    #[test]
    fn only_a_response_counts_as_first_output() {
        let cases = [
            (
                GuestHarnessProtocol::ClaudeStreamJson,
                r#"{"type":"system","subtype":"init"}"#,
                false,
            ),
            (
                GuestHarnessProtocol::ClaudeStreamJson,
                r#"{"type":"rate_limit_event"}"#,
                false,
            ),
            (GuestHarnessProtocol::ClaudeStreamJson, r#"{"type":"assistant"}"#, true),
            (
                GuestHarnessProtocol::ClaudeStreamJson,
                r#"{"type":"system","subtype":"status","status":"compacting","compact_output_chars":0}"#,
                true,
            ),
            (CODEX, r#"{"type":"thread.started","thread_id":"t"}"#, false),
            (CODEX, r#"{"type":"turn.started"}"#, false),
            (
                CODEX,
                r#"{"type":"item.completed","item":{"type":"agent_message","text":"hi"}}"#,
                true,
            ),
            (
                CODEX,
                r#"{"type":"item.completed","item":{"type":"error","severity":"warning"}}"#,
                false,
            ),
            (GEMINI, r#"{"type":"init","session_id":"s"}"#, false),
            (GEMINI, r#"{"type":"message","role":"user","content":"hi"}"#, false),
            (GEMINI, r#"{"type":"message","role":"assistant","content":"hi"}"#, true),
            (GEMINI, r#"{"type":"tool_use","tool_name":"ls"}"#, true),
            (
                GuestHarnessProtocol::VibeStreaming,
                r#"{"type":"message","role":"user"}"#,
                false,
            ),
            (
                GuestHarnessProtocol::VibeStreaming,
                r#"{"type":"message","role":"assistant"}"#,
                true,
            ),
            (
                GuestHarnessProtocol::PiRpc,
                r#"{"type":"response","command":"prompt","success":true}"#,
                false,
            ),
            (GuestHarnessProtocol::PiRpc, r#"{"type":"agent_start"}"#, false),
            (
                GuestHarnessProtocol::PiRpc,
                r#"{"type":"message_start","message":{"role":"user"}}"#,
                false,
            ),
            (
                GuestHarnessProtocol::PiRpc,
                r#"{"type":"message_start","message":{"role":"assistant"}}"#,
                true,
            ),
            (GuestHarnessProtocol::PromptOnStdin, r#"{"type":"step_start"}"#, false),
            (GuestHarnessProtocol::PromptOnStdin, r#"{"type":"text"}"#, true),
            (
                GuestHarnessProtocol::AntigravityStreamJson,
                r#"{"event":"init","conversation_id":"c"}"#,
                false,
            ),
            (
                GuestHarnessProtocol::AntigravityStreamJson,
                r#"{"event":"step_update","step_update":{"conversation_id":"c","step_index":0,"state":"DONE","step_type":"user_input"}}"#,
                false,
            ),
            (
                GuestHarnessProtocol::AntigravityStreamJson,
                r#"{"event":"step_update","step_update":{"conversation_id":"c","step_index":1,"state":"DONE","step_type":"system_message","duration_seconds":0.000787793}}"#,
                false,
            ),
            (
                GuestHarnessProtocol::AntigravityStreamJson,
                r#"{"event":"step_update","step_update":{"conversation_id":"c","step_index":2,"state":"DONE","step_type":"agent_response","duration_seconds":11.434540323,"usage":{"input_tokens":11195,"output_tokens":1470,"thinking_tokens":1291,"cache_read_tokens":0,"total_tokens":12665}}}"#,
                true,
            ),
            (
                GuestHarnessProtocol::AntigravityStreamJson,
                r#"{"event":"step_update","step_update":{"conversation_id":"c","step_index":3,"state":"ACTIVE","step_type":"tool","tool_name":"run_command","tool_info":{"name":"run_command","parameters":{"CommandLine":"ls"}}}}"#,
                true,
            ),
            (
                GuestHarnessProtocol::AntigravityStreamJson,
                r#"{"event":"result"}"#,
                true,
            ),
            (GuestHarnessProtocol::ShellLines, r#"{"role":"user"}"#, true),
            (GEMINI, "plain text", false),
        ];
        for (protocol, line, expected) in cases {
            assert_eq!(responds(&protocol, line), expected, "{protocol:?} {line}");
        }
    }

    #[test]
    fn a_gemini_success_result_is_no_error() {
        let line = r#"{"type":"result","timestamp":"2026-11-26T10:12:08.402Z","status":"success","stats":{"total_tokens":19364,"input_tokens":18452,"output_tokens":912,"cached":12288,"input":6164,"duration_ms":4891,"tool_calls":1,"models":{}}}"#;
        assert_eq!(error_result(&GEMINI, line), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_future_end_reason_logs_an_update_and_the_next_known_end_still_completes() {
        use tracing_subscriber::layer::SubscriberExt;
        let logs = crate::test_logs::UpdateLogs::default();
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(logs.clone()));
        let future: GuestTurnEnd = serde_json::from_str(
            r#"{"type":"TurnEnd","turnId":"turn-1","reason":"FutureEndReason","detail":"ended","lastLineSeq":1,"extra":true}"#,
        ).expect("future reason");
        assert_eq!(
            turn_end(future, None, None),
            Err((TurnFailureReason::HarnessExited, "ended".to_string()))
        );
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let known: GuestTurnEnd = serde_json::from_str(
            r#"{"type":"TurnEnd","turnId":"turn-2","reason":"Completed","detail":"done","lastLineSeq":1,"extra":true}"#,
        )
        .expect("known end");
        assert_eq!(
            turn_end(known, None, None).expect("known work completes").0,
            Sequence(1)
        );
        assert_eq!(*logs.0.lock().expect("logs"), [tumpel_channel::UPDATE_REQUIRED]);
    }
}
