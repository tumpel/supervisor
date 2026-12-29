use super::*;
use tracing_subscriber::layer::SubscriberExt;

#[tokio::test(start_paused = true)]
async fn a_turn_that_runs_past_its_budget_fails_turn_timed_out_and_the_turn_queued_behind_it_still_runs() {
    let mut host = host("scenario-timeout", 1, Harness::Gated, Boot::Works);
    host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    host.turn("turn-2", "session-1", "three", Vec::new());
    let seen = host.settle_until("complete 1").await;
    assert_eq!(seen.len(), 4, "{seen:?}");
    assert_eq!(seen[0], "line 1 one");
    assert!(
        seen[1].starts_with(&format!(
            "failed {}: turn turn-1 ran past the turnSeconds of its offer",
            TurnFailureReason::TurnTimedOut
        )),
        "{seen:?}"
    );
    assert_eq!(seen[2..], ["line 1 three", "complete 1"]);
    assert_eq!(
        host.log(),
        [
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1",
            "resume session-1",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn credit_that_runs_out_mid_turn_fails_the_turn_credit_exhausted_after_the_lines_it_already_sent() {
    let work = r#"{"type":"assistant","message":{"model":"test-model","role":"assistant","type":"message","content":[{"type":"text","text":"The build passes."}]},"session_id":"session-1"}"#;
    let billing = r#"{"type":"assistant","message":{"model":"<synthetic>","role":"assistant","type":"message","content":[{"type":"text","text":"Credit balance is too low"}]},"session_id":"session-1","error":"billing_error"}"#;
    let result = r#"{"type":"result","subtype":"success","is_error":true,"result":"Credit balance is too low"}"#;
    let mut host = host("scenario-credit-mid-turn", 1, Harness::Echo, Boot::ConsoleDuringTurn);
    host.turn_speaking(
        &GuestHarnessProtocol::ClaudeStreamJson,
        "turn-1",
        "session-1",
        &[work, billing, result].join("\n"),
    );
    assert_eq!(
        host.settle(SETTLE).await,
        [
            format!("line 1 {work}"),
            format!("line 2 {billing}"),
            format!("line 3 {result}"),
            format!(
                "failed {}: the provider account ran out of credit: Credit balance is too low; add credit to the provider account or change the persona's secret set",
                TurnFailureReason::CreditExhausted
            ),
        ]
    );
}

#[tokio::test]
async fn the_metrics_of_a_turns_guest_carry_its_model_and_secret_set() {
    let telemetry = crate::telemetry::Telemetry::new(100);
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::registry().with(crate::telemetry::TelemetryLayer(telemetry.clone())),
    );
    let mut host = host("guest-metrics", 1, Harness::Quota, Boot::Works);
    let mut turn = host.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    let image = host.cached_image(&GuestHarnessProtocol::ShellLines);
    let manifest = host.images.join(format!("{}.json", *image.download.image_digest));
    let text = std::fs::read_to_string(&manifest).expect("the cached manifest");
    std::fs::write(&manifest, text.replace("\"Shell\"", "\"ClaudeCode\"")).expect("a manifest of Claude Code");
    turn.image = BootOrder::Full(ImageOrder {
        harness: "ClaudeCode".to_string(),
        ..image
    });
    turn.credential.secret_set_id = Some("set-1".try_into().expect("a secret set id"));
    host.take(turn);
    host.settle_until("complete 0").await;
    host.settle(SETTLE).await;

    let batch = telemetry.heartbeat_batch();
    for metric in ["claude.quota.used", "turn.tokens", "turn.cost"] {
        let point = batch
            .turns
            .iter()
            .find(|point| point.metric.as_str() == metric)
            .expect(metric);
        assert_eq!(point.turn_id.as_str(), "turn-1");
        assert_eq!(point.dimensions["model"].as_str(), "default");
        assert_eq!(point.dimensions["secretSetId"].as_str(), "set-1");
    }
}
