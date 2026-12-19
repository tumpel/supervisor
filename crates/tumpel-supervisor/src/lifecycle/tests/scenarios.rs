use super::*;

#[tokio::test(start_paused = true)]
async fn a_turn_that_runs_past_its_budget_fails_turn_timed_out_and_the_turn_queued_behind_it_still_runs() {
    let mut host = host("scenario-overrun", 1, Harness::Echo, Boot::Works);
    host.turn("overrun-1", "session-1", "one\ntwo", Vec::new());
    host.turn("turn-2", "session-1", "three", Vec::new());
    let seen = host.settle_until("complete 1").await;
    assert_eq!(seen.len(), 6, "{seen:?}");
    assert_eq!(seen[..2], ["claim overrun-1", "line 1 one"]);
    assert!(
        seen[2].starts_with(&format!(
            "failed {}: turn overrun-1 ran past the turnSeconds of its offer",
            TurnFailureReason::TurnTimedOut
        )),
        "{seen:?}"
    );
    assert_eq!(seen[3..], ["claim turn-2", "line 1 three", "complete 1"]);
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
    let work = r#"{"type":"assistant","message":{"model":"claude-test","role":"assistant","type":"message","content":[{"type":"text","text":"The build passes."}]},"session_id":"session-1"}"#;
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
            "claim turn-1".to_string(),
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

#[tokio::test(start_paused = true)]
async fn a_box_stopped_at_its_idle_time_runs_the_next_turn_of_its_session_on_a_fresh_box() {
    let mut host = host("idle-teardown", 1, Harness::Echo, Boot::Works);
    host.idle_seconds = NonZeroU32::new(300).expect("five minutes");
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let first = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();
    assert_eq!(host.settle(Duration::from_mins(4)).await, Vec::<String>::new());
    assert_eq!(
        host.settle(Duration::from_mins(2)).await,
        ["box gone session-1 box-session-1"]
    );
    assert_eq!(host.log(), ["stop session-1"]);
    assert!(!host.vmm.staging.join("session-1").exists());

    host.turn("turn-2", "session-1", "two", vec![first]);
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    assert_eq!(host.log()[0], "restore session-1 root/turn-1");
}
