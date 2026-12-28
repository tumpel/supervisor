use super::*;
use crate::line::tests::{order, start};

impl Host {
    fn order(&self, sent: &serde_json::Value) -> serde_json::Value {
        let order = order(sent);
        self.orders.fail_stopped(&order.order);
        let answer = self.orders.answer(order).expect("an answer");
        self.commands
            .send(Input::LineChanged)
            .expect("the lifecycle reads its line");
        serde_json::to_value(answer).expect("a JSON answer")
    }

    fn go(&self, turn_id: &str, session_id: &str, prompt: &str, joined: &[&str]) {
        let turn = self.box_turn(turn_id, session_id, prompt, Vec::new(), 300);
        self.commands
            .send(Input::Go(Box::new(turn), ids(joined)))
            .expect("the lifecycle reads the answer");
    }
}

fn ids(ids: &[&str]) -> Vec<EntityId> {
    ids.iter().map(|id| (*id).try_into().expect("an id")).collect()
}

#[tokio::test]
async fn the_waiting_prompts_of_a_session_are_asked_together_and_run_once_as_one_turn() {
    let mut host = host("line-joined", 1, Harness::Echo, Boot::Works);
    host.welcome(64);
    host.order(&start("turn-1", "session-1", "one"));
    host.order(&start("turn-2", "session-1", "two"));
    assert_eq!(host.settle(SETTLE).await, ["asks session-1 turn-1 turn-2"]);
    assert_eq!(*host.turns.borrow(), ids(&["turn-1"]));
    assert_eq!(*host.sessions.borrow(), ids(&["session-1"]));

    host.go("turn-1", "session-1", "one\ntwo", &["turn-1", "turn-2"]);
    host.go("turn-1", "session-1", "one\ntwo", &["turn-1", "turn-2"]);

    assert_eq!(host.settle(SETTLE).await, ["line 1 one", "line 2 two", "complete 2"]);
    assert!(host.orders.line.is_empty());
}

#[tokio::test]
async fn a_turn_for_a_full_host_waits_through_a_restart_until_an_idle_box_makes_room() {
    let mut old = host("line-full", 1, Harness::Echo, Boot::Works);
    let overlay = old.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");
    old.welcome(64);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle(SETTLE).await;
    old.order(&start("turn-2", "session-2", "two"));
    assert_eq!(old.settle(SETTLE).await, Vec::<String>::new());

    let mut new = old.hand_over().await;
    new.welcome(64);
    assert_eq!(new.settle(SETTLE).await, Vec::<String>::new());
    new.snapshot("session-1");
    let seen = new.settle_until("asks session-2 turn-2").await;

    assert!(
        seen.iter()
            .any(|line| line.starts_with("box suspended session-1 box-session-1")),
        "{seen:?}"
    );
    new.go("turn-2", "session-2", "two", &["turn-2"]);
    assert_eq!(new.settle(SETTLE).await, ["line 1 two", "complete 1"]);
}

#[tokio::test]
async fn a_stopped_waiting_turn_reads_cancelled_and_leaves_the_line() {
    let mut host = host("line-stopped", 1, Harness::Echo, Boot::Works);
    host.order(&start("turn-1", "session-1", "one"));
    let read = host.order(&json!({ "type": "LineRead", "turnIds": ["turn-1", "turn-2"] }));
    assert_eq!(read["waiting"], json!([{ "turnId": "turn-1", "prompt": "one" }]));
    let stop = json!({ "type": "TurnStop", "turnIds": ["turn-1"] });

    assert_eq!(host.order(&stop)["type"], "OrderTaken");

    assert_eq!(
        host.settle(SETTLE).await,
        ["failed Cancelled: the turn was stopped while it waited in the line of this host, so its harness never started"]
    );
    host.welcome(64);
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert_eq!(host.order(&stop)["reason"], "NotRunning");
}

#[tokio::test]
async fn a_stop_ends_the_harness_of_a_turn_that_came_from_the_line() {
    let mut host = host("line-stop-running", 1, Harness::Silent, Boot::Works);
    host.turn_seconds = NonZeroU32::new(30).expect("thirty seconds");
    host.welcome(64);
    host.order(&start("turn-1", "session-1", "one"));
    host.settle(SETTLE).await;
    host.go("turn-1", "session-1", "one", &["turn-1"]);
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());

    host.order(&json!({ "type": "TurnStop", "turnIds": ["turn-1"] }));

    host.settle_until_starts("failed Cancelled").await;
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_question_is_asked_ten_times_and_again_after_the_next_welcome() {
    let mut host = host("line-unanswered", 1, Harness::Echo, Boot::Works);
    host.welcome(64);
    host.order(&start("turn-1", "session-1", "one"));
    let asks = "asks session-1 turn-1";
    assert_eq!(host.settle(Duration::from_secs(30)).await, [asks]);
    assert_eq!(host.settle(Duration::from_hours(1)).await, [asks; 9]);
    assert_eq!(*host.turns.borrow(), ids(&["turn-1"]));

    host.welcome(64);
    assert_eq!(host.settle(SETTLE).await, [asks]);
    host.commands
        .send(Input::NotWanted(ids(&["turn-1"])))
        .expect("the lifecycle reads the answer");

    assert_eq!(host.settle(Duration::from_hours(1)).await, Vec::<String>::new());
    assert!(host.orders.line.is_empty());
    assert!(host.turns.borrow().is_empty());
}
