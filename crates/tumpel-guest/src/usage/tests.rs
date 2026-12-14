use tumpel_api::types::GuestHarnessProtocol;

use super::{metrics, Cost, Spend, Tokens, Usage};

fn read(protocol: &GuestHarnessProtocol, transcript: &str) -> Option<Usage> {
    let mut spend = Spend::new(protocol);
    for line in transcript.lines() {
        spend.read(line);
    }
    spend.usage()
}

fn tokens(input: u64, output: u64, cache_read: u64, cache_write: u64) -> Tokens {
    Tokens {
        input,
        output,
        cache_read,
        cache_write,
    }
}

fn micro_usd(usage: Usage) -> Option<i64> {
    match usage.cost {
        #[allow(clippy::cast_possible_truncation)]
        Cost::Reported { usd } => Some((usd * 1_000_000.0).round() as i64),
        Cost::NotReported => None,
    }
}

#[test]
fn claude_code_reads_the_usage_since_the_last_result_not_the_restored_running_total() {
    let usage = read(
        &GuestHarnessProtocol::ClaudeStreamJson,
        include_str!("fixtures/claude-code.jsonl"),
    )
    .expect("the result line carries usage");
    assert_eq!(usage.tokens, tokens(2, 3, 19_916, 162));
    assert_eq!(micro_usd(usage), Some(233));
}

#[test]
fn pi_sums_every_assistant_message_end_and_ignores_agent_end() {
    let usage =
        read(&GuestHarnessProtocol::PiRpc, include_str!("fixtures/pi.jsonl")).expect("message_end carries usage");
    assert_eq!(usage.tokens, tokens(4_356, 62, 0, 0));
    assert_eq!(micro_usd(usage), Some(1_866));
}

#[test]
fn opencode_sums_every_step_finish_and_counts_reasoning_as_output() {
    let usage = read(
        &GuestHarnessProtocol::PromptOnStdin,
        include_str!("fixtures/opencode.jsonl"),
    )
    .expect("step_finish carries usage");
    assert_eq!(usage.tokens, tokens(1_821, 173, 5_617, 0));
    assert_eq!(micro_usd(usage), Some(520));
}

#[test]
fn codex_reports_tokens_without_cost_and_splits_cached_input_out_of_input() {
    let usage = read(
        &GuestHarnessProtocol::CodexExecJson,
        include_str!("fixtures/codex.jsonl"),
    )
    .expect("turn.completed carries usage");
    assert_eq!(usage.tokens, tokens(25_790, 6_075, 420_864, 0));
    assert_eq!(usage.cost, Cost::NotReported);
}

#[test]
fn gemini_reports_the_result_tokens_without_cost_and_splits_cached_input_out_of_input() {
    let usage = read(
        &GuestHarnessProtocol::GeminiStreamJson,
        include_str!("fixtures/gemini.jsonl"),
    )
    .expect("the result carries stats");
    assert_eq!(usage.tokens, tokens(6_164, 912, 12_288, 0));
    assert_eq!(usage.cost, Cost::NotReported);
}

#[test]
fn a_codex_turn_is_the_difference_of_the_thread_totals_and_a_shrunk_total_starts_a_new_thread() {
    let first = tokens(100, 10, 50, 0);
    let second = tokens(180, 25, 120, 0);
    assert_eq!(second.since(first), tokens(80, 15, 70, 0));
    assert_eq!(first.since(second), first);
}

#[test]
fn a_claude_result_without_usage_since_the_last_result_reports_nothing() {
    let line = r#"{"type":"result","subtype":"success","total_cost_usd":0.5,"modelUsage":{"m":{"inputTokens":1,"outputTokens":1,"cacheReadInputTokens":0,"cacheCreationInputTokens":0,"costUSD":0.5}}}"#;
    assert_eq!(read(&GuestHarnessProtocol::ClaudeStreamJson, line), None);
}

#[test]
fn a_model_without_a_price_leaves_the_claude_turn_unpriced() {
    let line = r#"{"type":"result","model_usage_since_last_result":{"a":{"inputTokens":1,"outputTokens":2,"cacheReadInputTokens":3,"cacheCreationInputTokens":4,"costUSD":0.1},"b":{"inputTokens":1,"outputTokens":2,"cacheReadInputTokens":3,"cacheCreationInputTokens":4}}}"#;
    let usage = read(&GuestHarnessProtocol::ClaudeStreamJson, line).expect("usage");
    assert_eq!(usage.tokens, tokens(2, 4, 6, 8));
    assert_eq!(usage.cost, Cost::NotReported);
}

fn summary(usage: Usage, priced: bool) -> Vec<(String, Option<String>, f64)> {
    metrics(usage, priced)
        .expect("metrics")
        .into_iter()
        .map(|metric| {
            (
                metric.metric.to_string(),
                metric.dimensions.get("tokenKind").map(ToString::to_string),
                metric.value,
            )
        })
        .collect()
}

#[test]
fn a_priced_turn_records_tokens_per_kind_and_its_cost_in_micro_dollars() {
    let usage = Usage {
        tokens: tokens(1, 2, 3, 4),
        cost: Cost::Reported { usd: 0.012_345_6 },
    };
    assert_eq!(
        summary(usage, true),
        [
            ("turn.tokens".to_string(), Some("Input".to_string()), 1.0),
            ("turn.tokens".to_string(), Some("Output".to_string()), 2.0),
            ("turn.tokens".to_string(), Some("CacheRead".to_string()), 3.0),
            ("turn.tokens".to_string(), Some("CacheWrite".to_string()), 4.0),
            ("turn.cost".to_string(), None, 12_346.0),
        ]
    );
}

#[test]
fn a_turn_without_a_reported_or_trusted_cost_records_tokens_and_no_cost() {
    let unpriced = Usage {
        tokens: tokens(1, 2, 3, 4),
        cost: Cost::Reported { usd: 0.5 },
    };
    let tokens_only = Usage {
        tokens: tokens(1, 2, 3, 4),
        cost: Cost::NotReported,
    };
    for (usage, priced) in [(unpriced, false), (tokens_only, true)] {
        let recorded = summary(usage, priced);
        assert_eq!(recorded.len(), 4);
        assert!(recorded.iter().all(|(metric, ..)| metric == "turn.tokens"));
    }
}

#[test]
fn claude_reports_only_observed_windows_with_the_percentage_and_reset_on_one_point() {
    let mut spend = Spend::new(&GuestHarnessProtocol::ClaudeStreamJson);
    spend.read(include_str!("fixtures/claude-rate-limit.jsonl").trim_end());
    assert_eq!(spend.usage(), None);
    assert_eq!(spend.warning(), None);
    let [point]: [tumpel_api::types::GuestMetric; 1] = spend
        .quota_metrics()
        .expect("quota metrics")
        .try_into()
        .expect("one window");
    assert_eq!(point.metric.as_str(), "claude.quota.used");
    assert_eq!(point.unit.as_str(), "%");
    assert!((point.value - 94.0).abs() < f64::EPSILON);
    assert_eq!(point.dimensions["window"].as_str(), "SevenDay");
    assert_eq!(point.dimensions["resetsAt"].as_str(), "2026-12-04T19:00:00+00:00");
}

#[test]
fn claude_records_an_over_limit_window_as_fully_used() {
    let mut spend = Spend::new(&GuestHarnessProtocol::ClaudeStreamJson);
    spend.read(include_str!("fixtures/claude-quota-exhausted.jsonl").trim_end());
    assert_eq!(spend.warning(), None);
    let [point]: [tumpel_api::types::GuestMetric; 1] = spend
        .quota_metrics()
        .expect("quota metrics")
        .try_into()
        .expect("one window");
    assert_eq!(point.metric.as_str(), "claude.quota.used");
    assert_eq!(point.dimensions["window"].as_str(), "FiveHour");
    assert!((point.value - 100.0).abs() < f64::EPSILON);
    assert_eq!(point.dimensions["resetsAt"].as_str(), "2026-12-07T03:14:59+00:00");
}

#[test]
fn claude_keeps_the_latest_reading_for_each_window_even_if_the_next_event_omits_it() {
    let mut spend = Spend::new(&GuestHarnessProtocol::ClaudeStreamJson);
    spend.read(r#"{"type":"rate_limit_event","rate_limit_info":{"unifiedWindows":{"five_hour":{"utilization":0.5,"resetsAt":1796410800},"seven_day":{"utilization":0.25,"resetsAt":1796410800}}}}"#);
    spend.read(include_str!("fixtures/claude-rate-limit.jsonl").trim_end());
    let points = spend.quota_metrics().expect("quota metrics");
    assert_eq!(points.len(), 2);
    assert_eq!(points[0].dimensions["window"].as_str(), "FiveHour");
    assert!((points[0].value - 50.0).abs() < f64::EPSILON);
    assert_eq!(points[1].dimensions["window"].as_str(), "SevenDay");
    assert!((points[1].value - 94.0).abs() < f64::EPSILON);
}

#[test]
fn claude_records_unified_top_level_and_refused_windows() {
    let mut spend = Spend::new(&GuestHarnessProtocol::ClaudeStreamJson);
    spend.read(r#"{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","rateLimitType":"seven_day","utilization":0.25,"resetsAt":1797019100,"unifiedWindows":{"five_hour":{"utilization":0.5,"resetsAt":1796597900},"seven_day":{"utilization":0.25,"resetsAt":1797019100},"seven_day_overage_included":{"utilization":0.125,"resetsAt":1797019100}}}}"#);
    assert_eq!(spend.quota_metrics().expect("unified windows").len(), 3);
    spend.read(r#"{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","rateLimitType":"seven_day_opus","utilization":0.75,"resetsAt":1797019100,"unifiedWindows":{"future_window":{"utilization":0.5,"resetsAt":1797019100}}}}"#);
    spend.read(r#"{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","rateLimitType":"seven_day_sonnet","utilization":0.5,"resetsAt":1797019100}}"#);
    spend.read(r#"{"type":"rate_limit_event","rate_limit_info":{"status":"allowed","rateLimitType":"overage","utilization":0.125,"resetsAt":1797019100}}"#);
    spend.read(r#"{"type":"assistant","error":"rate_limit","api_error":"usage_limit_reached","api_error_params":{"rate_limit_info":{"status":"rejected","rateLimitType":"five_hour","resetsAt":1796601500,"isUsingOverage":false}}}"#);
    let points = spend.quota_metrics().expect("quota metrics");
    assert!(points.iter().all(|point| point.metric.as_str() == "claude.quota.used"));
    let readings: Vec<_> = points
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
            ("FiveHour", 100.0, "2026-12-06T23:58:20+00:00"),
            ("SevenDay", 25.0, "2026-12-11T19:58:20+00:00"),
            ("SevenDayOpus", 75.0, "2026-12-11T19:58:20+00:00"),
            ("SevenDaySonnet", 50.0, "2026-12-11T19:58:20+00:00"),
            ("SevenDayOverageIncluded", 12.5, "2026-12-11T19:58:20+00:00"),
            ("Overage", 12.5, "2026-12-11T19:58:20+00:00"),
        ]
    );
    assert_eq!(spend.warning(), Some("Claude Code reported an unknown plan window"));
}

#[test]
fn claude_rejects_an_unreadable_event_and_keeps_only_the_first_fixed_diagnostic() {
    for (windows, expected) in [
        (
            r#""unifiedWindows":{"five_hour":{"utilization":-0.1,"resetsAt":1796410800},"seven_day":{"utilization":0.94,"resetsAt":1796410800}}"#,
            "unifiedWindows.five_hour.utilization must be a nonnegative number",
        ),
        (
            r#""unifiedWindows":{"seven_day":{"resetsAt":1796410800}}"#,
            "unifiedWindows.seven_day.utilization must be a nonnegative number",
        ),
        (
            r#""unifiedWindows":{"seven_day":{"utilization":"0.94","resetsAt":1796410800}}"#,
            "unifiedWindows.seven_day.utilization must be a nonnegative number",
        ),
        (
            r#""unifiedWindows":{"seven_day":{"utilization":0.94,"resetsAt":9223372036854775807}}"#,
            "unifiedWindows.seven_day.resetsAt must be whole Unix seconds convertible to ISO 8601",
        ),
        (
            r#""unifiedWindows":{"five_hour":{"utilization":0.5,"resetsAt":1796410800.5}}"#,
            "unifiedWindows.five_hour.resetsAt must be whole Unix seconds convertible to ISO 8601",
        ),
        (
            r#""unifiedWindows":null"#,
            "rate_limit_info.unifiedWindows must be an object",
        ),
    ] {
        let mut spend = Spend::new(&GuestHarnessProtocol::ClaudeStreamJson);
        spend.read(&format!(
            r#"{{"type":"rate_limit_event","rate_limit_info":{{{windows}}}}}"#
        ));
        spend.read(r#"{"type":"rate_limit_event","rate_limit_info":{}}"#);
        assert_eq!(
            spend.quota_metrics().expect("quota metrics"),
            [] as [tumpel_api::types::GuestMetric; 0]
        );
        assert_eq!(
            spend.warning(),
            Some(format!("rate_limit_event field {expected} to report Claude plan quota").as_str())
        );
    }
}

#[test]
fn a_vibe_export_reports_all_four_token_kinds_with_cached_input_split_out_of_input() {
    let mut spend = Spend::new(&GuestHarnessProtocol::VibeStreaming);
    spend
        .read_vibe_export(std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/usage/fixtures/vibe-export.json"
        )))
        .expect("the fixture export decodes");
    assert_eq!(spend.warning(), None);
    let usage = spend.usage().expect("the export carries usage");
    assert_eq!(usage.tokens, tokens(2_048, 812, 3_072, 0));
    assert_eq!(usage.cost, Cost::NotReported);
    assert_eq!(
        summary(usage, true),
        [
            ("turn.tokens".to_string(), Some("Input".to_string()), 2_048.0),
            ("turn.tokens".to_string(), Some("Output".to_string()), 812.0),
            ("turn.tokens".to_string(), Some("CacheRead".to_string()), 3_072.0),
            ("turn.tokens".to_string(), Some("CacheWrite".to_string()), 0.0),
        ]
    );
}

#[test]
fn a_vibe_turn_without_an_export_reports_no_tokens_and_a_warning() {
    let mut spend = Spend::new(&GuestHarnessProtocol::VibeStreaming);
    spend
        .read_vibe_export(std::path::Path::new("/nonexistent/export.json"))
        .expect("a missing export is a warning, not a failure");
    assert_eq!(spend.usage(), None);
    assert_eq!(spend.warning(), Some("Vibe did not report token usage at turn end"));
}

#[test]
fn a_vibe_export_that_does_not_decode_fails_the_turn() {
    let mut spend = Spend::new(&GuestHarnessProtocol::VibeStreaming);
    let error = spend
        .read_vibe_export(std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/src/usage/fixtures/claude-code.jsonl"
        )))
        .expect_err("a file that is not a Vibe export");
    assert!(error.starts_with("decoding Vibe export"), "{error}");
}
