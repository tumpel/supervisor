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
        let mut turn = self.box_turn(turn_id, session_id, prompt, Vec::new(), 300);
        turn.joined_turn_ids = ids(joined);
        self.commands
            .send(Input::Go(Box::new(turn)))
            .expect("the lifecycle reads the answer");
    }
}

fn ids(ids: &[&str]) -> Vec<EntityId> {
    ids.iter().map(|id| (*id).try_into().expect("an id")).collect()
}

#[tokio::test]
async fn the_waiting_prompts_of_a_session_are_asked_together_and_run_once_as_one_turn() {
    let mut host = host("line-joined", 1, Harness::Echo, Boot::Works);
    host.welcome();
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
    old.welcome();
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle(SETTLE).await;
    old.order(&start("turn-2", "session-2", "two"));
    assert_eq!(old.settle(SETTLE).await, Vec::<String>::new());

    let mut new = old.hand_over().await;
    new.welcome();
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
    host.welcome();
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert_eq!(host.order(&stop)["reason"], "NotRunning");
}

#[tokio::test]
async fn a_stop_that_overtakes_the_answer_keeps_the_turn_from_starting() {
    let mut host = host("line-overtaken", 1, Harness::Echo, Boot::Works);
    host.welcome();
    host.order(&start("turn-1", "session-1", "one"));
    assert_eq!(host.settle(SETTLE).await, ["asks session-1 turn-1"]);

    host.order(&json!({ "type": "TurnStop", "turnIds": ["turn-1"] }));
    host.go("turn-1", "session-1", "one", &["turn-1"]);

    let seen = host.settle(SETTLE).await;
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(seen[0].starts_with("failed Cancelled"), "{seen:?}");
    assert_eq!(host.log(), Vec::<String>::new());
}

#[tokio::test]
async fn a_repeated_answer_leaves_a_later_prompt_in_the_line_for_the_next_turn() {
    let mut host = host("line-behind", 1, Harness::Echo, Boot::Works);
    host.welcome();
    host.order(&start("turn-1", "session-1", "one"));
    assert_eq!(host.settle(SETTLE).await, ["asks session-1 turn-1"]);
    host.order(&start("turn-2", "session-1", "two"));

    host.go("turn-1", "session-1", "one", &["turn-1"]);
    host.go("turn-1", "session-1", "one", &["turn-1"]);

    assert_eq!(
        host.settle(SETTLE).await,
        ["line 1 one", "complete 1", "asks session-1 turn-2"]
    );
}

#[tokio::test]
async fn a_turn_leaves_the_line_before_its_box_boots() {
    let mut host = host("line-boots", 1, Harness::Echo, Boot::Hangs);
    host.welcome();
    host.order(&start("turn-1", "session-1", "one"));
    host.settle(SETTLE).await;

    host.go("turn-1", "session-1", "one", &["turn-1"]);
    host.settle(SETTLE).await;

    assert!(host.orders.line.is_empty());
    assert_eq!(*host.turns.borrow(), ids(&["turn-1"]));
}

#[tokio::test]
async fn a_welcome_that_holds_the_box_of_a_waiting_turn_gets_no_box_gone_for_it() {
    let mut host = host("line-held", 1, Harness::Echo, Boot::Works);
    host.order(&start("turn-1", "session-1", "one"));
    let hold = |turn_id: &str, session_id: &str| {
        serde_json::from_value(json!({
            "sessionId": session_id, "boxId": format!("box-{session_id}"), "snapshotCurrent": true,
            "turn": { "turnId": turn_id, "deadline": "2026-12-29T05:00:00Z", "cancelPending": false }
        }))
        .expect("a hold")
    };

    host.commands
        .send(Input::Welcomed(vec![
            hold("turn-1", "session-1"),
            hold("turn-2", "session-2"),
        ]))
        .expect("the lifecycle reads its welcome");

    assert_eq!(
        host.settle(SETTLE).await,
        ["box gone session-2 box-session-2", "asks session-1 turn-1"]
    );
    host.go("turn-1", "session-1", "one", &["turn-1"]);
    assert_eq!(host.settle(SETTLE).await, ["line 1 one", "complete 1"]);
}

#[tokio::test]
async fn a_stop_ends_the_harness_of_a_turn_that_came_from_the_line() {
    let mut host = host("line-stop-running", 1, Harness::Silent, Boot::Works);
    host.turn_seconds = NonZeroU32::new(30).expect("thirty seconds");
    host.welcome();
    host.order(&start("turn-1", "session-1", "one"));
    host.settle(SETTLE).await;
    host.go("turn-1", "session-1", "one", &["turn-1"]);
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());

    host.order(&json!({ "type": "TurnStop", "turnIds": ["turn-1"] }));

    host.settle_until_starts("failed Cancelled").await;
}

#[tokio::test(start_paused = true)]
async fn an_unanswered_question_is_asked_until_an_answer_and_afresh_after_a_welcome() {
    let mut host = host("line-unanswered", 1, Harness::Echo, Boot::Works);
    host.welcome();
    host.order(&start("turn-1", "session-1", "one"));
    let asks = "asks session-1 turn-1";
    assert_eq!(host.settle(Duration::from_secs(30)).await, [asks]);
    let again = host.settle(Duration::from_hours(1)).await;
    assert!(again.len() > 10, "{again:?}");
    assert!(again.iter().all(|seen| seen == asks), "{again:?}");
    assert_eq!(*host.turns.borrow(), ids(&["turn-1"]));

    host.welcome();
    assert_eq!(host.settle(SETTLE).await, [asks]);
    host.commands
        .send(Input::NotWanted(ids(&["turn-1"])))
        .expect("the lifecycle reads the answer");

    assert_eq!(host.settle(Duration::from_hours(1)).await, Vec::<String>::new());
    assert!(host.orders.line.is_empty());
    assert!(host.turns.borrow().is_empty());
}

fn reading(at: tokio::time::Instant, memory_full_avg10: f64) -> Input {
    Input::Reading(Reading {
        at,
        memory_available_mib: 5000,
        memory_total_mib: 10_000,
        swap_in_pages_per_second: 0,
        memory_full_avg10,
        disk: Disk {
            total_mib: 100_000,
            free_mib: 50_000,
            written_mib: 0,
            suspended_mib: 0,
        },
    })
}

#[tokio::test(start_paused = true)]
async fn a_host_under_pressure_starts_and_asks_for_no_turn_until_it_is_healthy() {
    let mut host = host("line-pressure", 2, Harness::Echo, Boot::Works);
    host.welcome();
    host.order(&start("turn-1", "session-1", "one"));
    assert_eq!(host.settle(SETTLE).await, ["asks session-1 turn-1"]);
    let since = tokio::time::Instant::now();
    let send = |host: &Host, second: u64, pressure: f64| {
        host.commands
            .send(reading(since + Duration::from_secs(second), pressure))
            .expect("the lifecycle reads");
    };
    (0..=10).for_each(|second| send(&host, second, 12.0));
    tokio::time::timeout(SETTLE, host.deteriorated.changed())
        .await
        .expect("the host reads its pressure")
        .expect("the lifecycle runs");
    assert!(*host.deteriorated.borrow_and_update());

    host.go("turn-1", "session-1", "one", &["turn-1"]);
    host.order(&start("turn-2", "session-2", "two"));
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert_eq!(host.log(), Vec::<String>::new());

    (11..=71).for_each(|second| send(&host, second, 0.0));
    assert_eq!(host.settle(SETTLE).await, ["asks session-2 turn-2"]);
    host.go("turn-1", "session-1", "one", &["turn-1"]);
    assert_eq!(host.settle(SETTLE).await, ["line 1 one", "complete 1"]);
}

async fn ran(host: &mut Host, session: &str) {
    let overlay = host.overlay(session);
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");
    host.turn(&format!("turn-{session}"), session, "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot(session);
    host.settle_until("snapshot done").await;
    host.settle(SETTLE).await;
}

#[tokio::test]
async fn a_turn_keeps_waiting_when_the_idle_box_does_not_stop() {
    let mut host = host("line-stop-fails", 1, Harness::Echo, Boot::FailsStop);
    ran(&mut host, "session-1").await;

    host.welcome();
    host.order(&start("turn-2", "session-2", "two"));

    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [kept] if kept.starts_with("teardown failed BoxNotStopped")),
        "{seen:?}"
    );
    assert_eq!(host.standing().boxes.len(), 1, "the record keeps the box");
    assert!(!host.orders.line.is_empty());
}

#[tokio::test]
async fn a_turn_short_of_disk_evicts_suspended_disks_by_the_age_of_their_last_turn() {
    let mut old = host("line-evicts", 3, Harness::Echo, Boot::Works);
    ran(&mut old, "session-older").await;
    ran(&mut old, "session-newer").await;
    old.suspend("session-newer");
    old.settle_until_starts("box suspended session-newer ").await;
    let mut new = old.hand_over().await;
    new.suspend("session-older");
    new.settle_until_starts("box suspended session-older ").await;

    *new.vmm.free_disk.lock().expect("free disk") = Ok(9_000);
    new.welcome();
    new.order(&start("turn-3", "session-3", "three"));

    let seen = new.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [first, second]
            if first.starts_with("suspended disk evicted session-older ")
                && second.starts_with("suspended disk evicted session-newer ")),
        "{seen:?}"
    );
    assert!(!new.overlay("session-older").exists());
    *new.vmm.free_disk.lock().expect("free disk") = Ok(1 << 30);
    new.commands.send(Input::LineChanged).expect("the lifecycle reads");
    assert_eq!(new.settle(SETTLE).await, ["asks session-3 turn-3"]);
}

#[tokio::test]
async fn an_evicted_disk_is_deleted_and_reported_at_each_start_until_the_report_is_stored() {
    let mut old = host("line-evict-restart", 2, Harness::Echo, Boot::Works);
    ran(&mut old, "session-1").await;
    old.suspend("session-1");
    old.settle_until_starts("box suspended session-1 ").await;
    *old.vmm.free_disk.lock().expect("free disk") = Ok(0);
    old.welcome();
    old.order(&start("turn-2", "session-2", "two"));
    let evicted = old.settle(SETTLE).await;
    assert!(
        matches!(evicted.as_slice(), [frame] if frame.starts_with("suspended disk evicted session-1 box-session-1 ")),
        "{evicted:?}"
    );
    assert!(
        old.vmm.staging.join(crate::lifecycle::EVICT_RESERVE_FILE).exists(),
        "the eviction reserve is written again"
    );

    let standing = old.standing();
    old.runner.abort();
    let overlay = old.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![1u8; 4096]).expect("a disk whose deletion a crash cut short");
    let mut new = old.crashed(standing.clone(), false);
    assert_eq!(new.settle(SETTLE).await, evicted);
    assert!(!overlay.exists());

    let [session_id, box_id] = ["session-1", "box-session-1"].map(|id| id.try_into().expect("an id"));
    new.commands
        .send(Input::RetiredStored(session_id, box_id))
        .expect("the lifecycle reads");
    assert_eq!(new.settle(SETTLE).await, Vec::<String>::new());
    new.runner.abort();
    let mut stored = new.crashed(standing, false);
    assert_eq!(stored.settle(SETTLE).await, Vec::<String>::new());
}

fn started_on(vmm: MemoryVmm) -> Host {
    start_host(vmm, MemoryStore::default(), 1, settings(), 120, None, None, false)
}

#[tokio::test]
async fn a_start_with_one_bad_row_fails_that_turn_and_asks_for_the_others() {
    let vmm = memory_vmm(staging("line-bad-row"), Harness::Echo, Boot::Works);
    let before = crate::line::tests::orders(&vmm.staging);
    before.answer(order(&start("turn-1", "session-1", "one")));
    before.answer(order(&start("turn-2", "session-1", "two")));
    crate::line::tests::spoil_first_row(&vmm.staging);

    let mut host = started_on(vmm);

    let seen = host.settle(SETTLE).await;
    assert_eq!(seen.len(), 1, "{seen:?}");
    assert!(
        seen[0].starts_with("failed StorageFailed: this host could not read turn turn-1 back from its line"),
        "{seen:?}"
    );
    assert!(host.orders.line.check().is_ok(), "the bad row left the disk");
    host.welcome();
    assert_eq!(host.settle(SETTLE).await, ["asks session-1 turn-2"]);
}

#[tokio::test]
async fn a_start_with_a_damaged_line_fails_every_turn_it_can_read_and_takes_new_ones() {
    let vmm = memory_vmm(staging("line-damaged"), Harness::Echo, Boot::Works);
    let before = crate::line::tests::orders(&vmm.staging);
    for number in 1..=12 {
        before.answer(order(&start(&format!("turn-{number}"), "session-1", &"a".repeat(3000))));
    }
    crate::line::tests::spoil_last_page(&vmm.staging);
    let aside = vmm.staging.join("line.db.damaged");

    let mut host = started_on(vmm);

    let seen = host.settle(SETTLE).await;
    assert!((5..12).contains(&seen.len()), "{seen:?}");
    for (index, failed) in seen.iter().enumerate() {
        let named = format!(
            "failed StorageFailed: this host could not read turn turn-{} back",
            index + 1
        );
        assert!(failed.starts_with(&named), "{seen:?}");
    }
    assert!(aside.exists());
    host.welcome();
    assert_eq!(
        host.order(&start("turn-13", "session-2", "thirteen"))["type"],
        "OrderTaken"
    );
    assert_eq!(host.settle(SETTLE).await, ["asks session-2 turn-13"]);
}
