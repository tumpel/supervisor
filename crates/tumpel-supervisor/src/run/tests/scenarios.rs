use super::*;
use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
use tumpel_protocol::types::{ChannelGuestImageDownload, GuestHarnessProtocol};

fn offer(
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
        "snapshots": snapshots, "personaFiles": [], "tools": [],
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

async fn fresh_box(name: &str) -> Result<(), tokio::time::error::Elapsed> {
    tokio::time::timeout(Duration::from_hours(24), async {
        let mut lifecycle = host_on_socket(&format!("run-{name}"), 1, Harness::Echo, Boot::Works);
        let mut host = host(name);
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
        mark("idled");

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
}

#[tokio::test(start_paused = true)]
async fn a_turn_offered_on_a_fresh_box_after_idle_ended_its_sessions_box_restores_the_snapshot_and_completes() {
    fresh_box("scenario-idle-gone")
        .await
        .expect("the scenario ends within its bound");
}

struct Run {
    fake: Duration,
    real: Duration,
    elapsed: bool,
    steps: Vec<(Duration, Duration, String)>,
}

fn measured(name: &str) -> Run {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .expect("a runtime")
        .block_on(async {
            MARKS.take();
            mark("start");
            let ended = fresh_box(name).await;
            mark("end");
            let steps: Vec<_> = MARKS
                .take()
                .windows(2)
                .map(|pair| (pair[1].0 - pair[0].0, pair[1].1 - pair[0].1, pair[1].2.clone()))
                .collect();
            Run {
                fake: steps.iter().map(|step| step.1).sum(),
                real: steps.iter().map(|step| step.0).sum(),
                elapsed: ended.is_err(),
                steps,
            }
        })
}

fn hunt(name: &str, variant: u8) {
    VARIANT.set(variant);
    let began = std::time::Instant::now();
    let (mut runs, mut failed) = (0, 0_u32);
    let mut fakes = Vec::new();
    while began.elapsed() < Duration::from_secs(if variant == 1 { 40 } else { 200 }) && failed < 5 {
        runs += 1;
        eprintln!("-- run {runs}");
        let run = measured(name);
        fakes.push(run.fake);
        failed += u32::from(run.elapsed);
        if run.elapsed || runs == 1 {
            eprintln!(
                "== elapsed {} run {runs}: fake {:?} real {:?}",
                run.elapsed, run.fake, run.real
            );
            for (real, fake, label) in &run.steps {
                eprintln!("      real {real:.3?} fake {fake:.3?} until {label}");
            }
        }
    }
    fakes.sort();
    eprintln!(
        "== {name} variant {variant}: {failed} of {runs} runs failed, median fake {:?}",
        fakes[fakes.len() / 2]
    );
    panic!("measured");
}

#[test]
fn hunt_one() {
    hunt("hunt-one", 1);
}

#[test]
fn hunt_two() {
    hunt("hunt-two", 0);
}

#[test]
fn hunt_three() {
    hunt("hunt-three", 2);
}

#[test]
fn hunt_four() {
    hunt("hunt-four", 2);
}

#[test]
fn hunt_five() {
    hunt("hunt-five", 2);
}

#[test]
fn hunt_six() {
    hunt("hunt-six", 2);
}
