use super::*;
use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
use tumpel_protocol::types::{ChannelGuestImageDownload, GuestHarnessProtocol};

pub(super) fn offer(
    image: &ChannelGuestImageDownload,
    turn_id: &str,
    session_id: &str,
    prompt: &str,
    snapshots: &serde_json::Value,
) -> serde_json::Value {
    let expires_at = (chrono::Utc::now() + chrono::Duration::minutes(5)).to_rfc3339();
    json!({
        "type": "TurnOffer", "turnId": turn_id, "sessionId": session_id, "boxId": format!("box-{session_id}"),
        "harness": "ClaudeCode", "harnessVersion": "1", "model": "test-model", "prompt": prompt,
        "repository": "https://github.com/acme/app.git",
        "credential": {
            "credentialHandoverId": "handover-1", "secretSetId": "set-1",
            "expiresAt": expires_at, "variables": [], "connectors": []
        },
        "image": image,
        "gitAuthorName": "Tumpel Agent", "gitAuthorEmail": "agent@tumpel.invalid",
        "boxRetention": "Auto", "lastLineSeq": 0, "turnSeconds": 3600, "idleSeconds": 300,
        "snapshots": snapshots, "prebuildLayers": [], "personaFiles": [], "tools": [],
        "personaId": "persona-1", "personaName": "Builder"
    })
}

fn completed(read: &[serde_json::Value]) -> Vec<&str> {
    read.iter()
        .filter(|wire| wire["message"]["type"] == "TurnComplete")
        .map(|wire| wire["message"]["turnId"].as_str().expect("a turn id"))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_host_back_after_eighteen_minutes_offline_reports_nothing_received_or_held_and_runs_the_turns_resent_from_its_hello(
) {
    tokio::time::timeout(Duration::from_hours(24), async {
        let mut lifecycle = host_on_socket("run-scenario-offline", 1, Harness::Echo, Boot::Works);
        let mut host = host("scenario-offline");
        host.usage.turns = lifecycle.turns.clone();
        host.usage.sessions = lifecycle.sessions.clone();
        let image = lifecycle.cached_image(&GuestHarnessProtocol::ShellLines).download;
        let first = offer(&image, "turn-1", "session-1", "one", &json!([]));
        let second = offer(&image, "turn-2", "session-1", "two", &json!([]));
        let store = lifecycle.store.clone();
        let (listener, url) = listening().await;
        let before = served(&mut host, &mut lifecycle, &url, async {
            let peer = Peer::welcome(&listener, store, None).await;
            let before = peer.hello["received"].clone();
            peer.hang_up().await;
            before
        })
        .await;

        tokio::time::sleep(Duration::from_mins(18)).await;

        assert!(host.usage.turns.borrow().is_empty(), "no turn is held after the outage");
        assert!(
            host.usage.sessions.borrow().is_empty(),
            "no session is held after the outage"
        );
        let store = lifecycle.store.clone();
        let (listener, url) = listening().await;
        let (hello, read) = served(&mut host, &mut lifecycle, &url, async {
            let mut peer = Peer::welcome(&listener, store, None).await;
            let hello = peer.hello.clone();
            peer.send(&first).await;
            peer.send(&second).await;
            let mut read = peer.until("TurnComplete").await;
            read.extend(peer.until("TurnComplete").await);
            peer.hang_up().await;
            (hello, read)
        })
        .await;
        assert_eq!(hello["received"], before);
        assert_eq!(hello["heldTurnIds"], json!([]));
        assert_eq!(completed(&read), ["turn-1", "turn-2"]);
        assert_eq!(
            lifecycle.log().iter().filter(|line| line.starts_with("boot ")).count(),
            1
        );
    })
    .await
    .expect("the scenario ends within its bound");
}

#[tokio::test(start_paused = true)]
async fn a_turn_offered_after_idle_suspended_its_sessions_box_wakes_the_box_and_completes() {
    tokio::time::timeout(Duration::from_hours(24), async {
        let mut lifecycle = host_on_socket("run-scenario-idle", 1, Harness::Echo, Boot::Works);
        let mut host = host("scenario-idle");
        let overlay = lifecycle.overlay("session-1");
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");
        let image = lifecycle.cached_image(&GuestHarnessProtocol::ShellLines).download;
        let request = lifecycle.snapshot_request(1, "session-1", 60);
        let download = json!([{
            "snapshotId": "snapshot-1", "snapshotSeq": 1, "format": "LegacyRoot",
            "storageKey": "tenant/session-1/1", "downloadUrl": "https://store.example/session-1/1",
            "downloadExpiresAt": (chrono::Utc::now() + chrono::Duration::minutes(5)).to_rfc3339()
        }]);
        let first = offer(&image, "turn-1", "session-1", "one", &json!([]));
        let second = offer(&image, "turn-2", "session-1", "two", &download);
        let store = lifecycle.store.clone();
        let (listener, url) = listening().await;
        served(&mut host, &mut lifecycle, &url, async {
            let mut peer = Peer::welcome(&listener, store, None).await;
            peer.send(&first).await;
            peer.until("TurnComplete").await;
            peer.send(&request).await;
            let done = peer.until("SnapshotDone").await;
            peer.ack(&done.last().expect("SnapshotDone")["seq"]).await;
            peer.hang_up().await;
        })
        .await;

        tokio::time::sleep(Duration::from_mins(6)).await;

        let store = lifecycle.store.clone();
        let (listener, url) = listening().await;
        let (suspended, read) = served(&mut host, &mut lifecycle, &url, async {
            let mut peer = Peer::welcome(&listener, store, None).await;
            let suspended = peer.until("BoxSuspended").await;
            peer.send(&second).await;
            let read = peer.until("TurnComplete").await;
            peer.hang_up().await;
            (suspended, read)
        })
        .await;

        assert_eq!(
            suspended.last().expect("BoxSuspended")["message"]["boxId"],
            "box-session-1"
        );
        assert_eq!(completed(&read), ["turn-2"]);
        let log = lifecycle.log();
        let stop = log
            .iter()
            .position(|line| line == "stop session-1")
            .expect("idle stops the box");
        assert_eq!(
            log[stop + 1..]
                .iter()
                .filter(|line| line.starts_with("boot session-1"))
                .count(),
            1,
            "{log:?}"
        );
    })
    .await
    .expect("the scenario ends within its bound");
}

#[tokio::test(start_paused = true)]
async fn a_turn_offered_on_a_fresh_box_after_idle_ended_its_sessions_box_restores_the_snapshot_and_completes() {
    tokio::time::timeout(Duration::from_hours(24), async {
        let mut lifecycle = host_on_socket("run-scenario-idle-gone", 1, Harness::Echo, Boot::Works);
        let mut host = host("scenario-idle-gone");
        let image = lifecycle.cached_image(&GuestHarnessProtocol::ShellLines).download;
        let request = lifecycle.snapshot_request(1, "session-1", 60);
        let download = json!([{
            "snapshotId": "snapshot-1", "snapshotSeq": 1, "format": "LegacyRoot",
            "storageKey": "tenant/session-1/1", "downloadUrl": "https://store.example/session-1/1",
            "downloadExpiresAt": (chrono::Utc::now() + chrono::Duration::minutes(5)).to_rfc3339()
        }]);
        let first = offer(&image, "turn-1", "session-1", "one", &json!([]));
        let mut second = offer(&image, "turn-2", "session-1", "two", &download);
        second["boxId"] = json!("box-session-1-2");
        let store = lifecycle.store.clone();
        let (listener, url) = listening().await;
        served(&mut host, &mut lifecycle, &url, async {
            let mut peer = Peer::welcome(&listener, store, None).await;
            peer.send(&first).await;
            peer.until("TurnComplete").await;
            peer.send(&request).await;
            let done = peer.until("SnapshotDone").await;
            peer.ack(&done.last().expect("SnapshotDone")["seq"]).await;
            peer.hang_up().await;
        })
        .await;

        tokio::time::sleep(Duration::from_mins(6)).await;

        let store = lifecycle.store.clone();
        let (listener, url) = listening().await;
        let (gone, read) = served(&mut host, &mut lifecycle, &url, async {
            let mut peer = Peer::welcome(&listener, store, None).await;
            let gone = peer.until("BoxGone").await;
            peer.send(&second).await;
            let read = peer.until("TurnComplete").await;
            peer.hang_up().await;
            (gone, read)
        })
        .await;

        assert_eq!(gone.last().expect("BoxGone")["message"]["boxId"], "box-session-1");
        assert_eq!(completed(&read), ["turn-2"]);
        let log = lifecycle.log();
        let stop = log
            .iter()
            .position(|line| line == "stop session-1")
            .expect("idle stops the box");
        let started: Vec<&String> = log[stop + 1..]
            .iter()
            .filter(|line| line.starts_with("restore session-1") || line.starts_with("boot session-1"))
            .collect();
        assert_eq!(started.len(), 2, "{log:?}");
        assert_eq!(started[0], "restore session-1 root/turn-1", "{log:?}");
        assert!(started[1].starts_with("boot session-1"), "{log:?}");
    })
    .await
    .expect("the scenario ends within its bound");
}

#[tokio::test]
async fn an_order_is_answered_at_once_and_its_turn_runs_on_the_one_answer_to_its_question() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut lifecycle = host_on_socket("run-scenario-line", 1, Harness::Echo, Boot::Works);
        let mut host = host("scenario-line");
        host.usage.orders = lifecycle.orders.clone();
        let image = lifecycle.cached_image(&GuestHarnessProtocol::ShellLines).download;
        let go = json!({
            "type": "TurnGo", "joinedTurnIds": ["turn-1"],
            "offer": offer(&image, "turn-1", "session-1", "one", &json!([]))
        });
        let store = lifecycle.store.clone();
        let (listener, url) = listening().await;
        let (answer, ready, read) = served(&mut host, &mut lifecycle, &url, async {
            let mut peer = Peer::welcome_on(64, &listener, store, None).await;
            let answer = peer
                .order(&crate::line::tests::start("turn-1", "session-1", "one"))
                .await;
            let ready = peer.until("TurnReady").await;
            peer.send(&go).await;
            peer.send(&go).await;
            let read = peer.until("TurnComplete").await;
            peer.hang_up().await;
            (answer, ready, read)
        })
        .await;

        assert_eq!(answer, json!({"type": "OrderTaken", "orderId": "order-1"}));
        assert_eq!(
            ready.last().expect("TurnReady")["message"],
            json!({
                "type": "TurnReady", "sessionId": "session-1",
                "waiting": [{"turnId": "turn-1", "prompt": "one"}]
            })
        );
        assert_eq!(completed(&read), ["turn-1"]);
        assert!(!kinds(&read).contains(&"TurnClaim"), "{read:?}");
    })
    .await
    .expect("the scenario ends within its bound");
}

#[tokio::test]
async fn a_stopped_waiting_turn_has_its_end_stored_before_it_leaves_the_line() {
    tokio::time::timeout(Duration::from_secs(30), async {
        let mut lifecycle = host_on_socket("run-scenario-line-stop", 1, Harness::Echo, Boot::Works);
        let mut host = host("scenario-line-stop");
        host.usage.orders = lifecycle.orders.clone();
        let store = lifecycle.store.clone();
        let (listener, url) = listening().await;
        let (failed, answer) = served(&mut host, &mut lifecycle, &url, async {
            let mut peer = Peer::welcome_on(64, &listener, store, None).await;
            peer.order(&crate::line::tests::start("turn-1", "session-1", "one"))
                .await;
            peer.until("TurnReady").await;
            let failed = peer.order(&json!({"type": "TurnStop", "turnIds": ["turn-1"]})).await;
            let answer = peer.socket.next().await.expect("the host stays connected");
            let answer = answer.expect("an answer").to_text().expect("a text answer").to_string();
            peer.hang_up().await;
            (failed, answer)
        })
        .await;

        assert_eq!(failed["message"]["type"], "TurnFailed", "{failed}");
        assert_eq!(failed["message"]["reason"], "Cancelled", "{failed}");
        assert!(answer.contains("OrderTaken"), "{answer}");
        assert!(host
            .channel
            .state()
            .unacked
            .iter()
            .any(|frame| frame.message == failed["message"]));
        assert!(lifecycle.orders.line.is_empty());
    })
    .await
    .expect("the scenario ends within its bound");
}

#[tokio::test]
async fn ten_questions_without_an_answer_lead_to_a_new_connection_and_a_new_question() {
    let mut lifecycle = host_on_socket("run-scenario-unanswered", 1, Harness::Echo, Boot::Works);
    let mut host = host("scenario-unanswered");
    host.usage.orders = lifecycle.orders.clone();
    let store = lifecycle.store.clone();
    let (listener, url) = listening().await;
    let (commands, from_run) = unbounded_channel();
    tokio::spawn(boxes(
        host.dir.clone(),
        lifecycle.answers.clone(),
        lifecycle.cancels.clone(),
        from_run,
        lifecycle.commands.clone(),
    ));
    let control_plane = async {
        let mut peer = Peer::welcome_on(64, &listener, store.clone(), None).await;
        peer.order(&crate::line::tests::start("turn-1", "session-1", "one"))
            .await;
        let mut asked = 0;
        for _ in 0..10 {
            let ready = peer.until("TurnReady").await;
            let [ready] = &ready[..] else {
                panic!("only questions arrive: {ready:?}");
            };
            asked = ready["seq"].as_i64().expect("a seq");
            peer.ack(&ready["seq"]).await;
            let beat = json!({"type": "Heartbeat", "sentAt": chrono::Utc::now().to_rfc3339()});
            peer.socket
                .send(Message::text(beat.to_string()))
                .await
                .expect("a heartbeat");
            peer.order(&json!({"type": "LineRead", "turnIds": ["turn-1"]})).await;
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(61)).await;
            tokio::time::resume();
        }
        while let Some(Ok(message)) = peer.socket.next().await {
            assert!(
                !message.to_text().unwrap_or_default().contains("TurnReady"),
                "{message}"
            );
        }
        let mut peer = Peer::welcome_on(64, &listener, store, None).await;
        let ready = peer.until("TurnReady").await;
        (asked, ready)
    };
    let serving = Box::pin(serve(
        &mut host.channel,
        &url,
        Duration::from_secs(30),
        &host.usage,
        &commands,
        &mut lifecycle.received,
        &host.config,
        &host.dir,
        &host.updates,
        None,
    ));

    let (asked, ready) = tokio::time::timeout(Duration::from_mins(15), async {
        tokio::select! {
            _ = serving => panic!("the host stops serving"),
            seen = control_plane => seen,
        }
    })
    .await
    .expect("the scenario ends within its bound");

    let [ready] = &ready[..] else {
        panic!("only the new question arrives: {ready:?}");
    };
    assert!(ready["seq"].as_i64().expect("a seq") > asked, "{ready}");
    assert_eq!(
        ready["message"]["waiting"],
        json!([{"turnId": "turn-1", "prompt": "one"}])
    );
}
