use std::num::NonZeroU32;

use serde_json::{json, Value};
use tumpel_protocol::types::{EntityId, GuestInput};

use super::{pool, Echo, EchoGuest};
use crate::lifecycle::{Guest, Machine, Vmm};
use crate::pool::Size;

async fn send(guest: &mut EchoGuest, input: Value) {
    let input: GuestInput = serde_json::from_value(input).expect("a guest input");
    guest.send(&input).await.expect("the echo takes it");
}

async fn start(prompt: &str) -> EchoGuest {
    let mut guest = EchoGuest::default();
    let turn = json!({
        "type": "TurnStart", "turnId": "turn-1", "prompt": prompt, "lastLineSeq": 0, "files": [],
        "credential": {
            "credentialHandoverId": "grant-1", "expiresAt": "2027-01-01T00:00:00Z", "variables": [], "connectors": [],
        },
        "repository": "https://github.com/acme/app.git",
        "gitAuthorName": "Ticket Worker", "gitAuthorEmail": "ticket-worker@acme.test",
    });
    send(&mut guest, turn).await;
    guest
}

async fn steer(guest: &mut EchoGuest, steer_id: &str, prompt: &str) {
    let steer = json!({ "type": "TurnSteer", "turnId": "turn-1", "steerId": steer_id, "prompt": prompt });
    send(guest, steer).await;
}

fn said(guest: &mut EchoGuest) -> Vec<String> {
    guest
        .outbox
        .drain(..)
        .map(|message| {
            let message = serde_json::to_value(message).expect("a guest message");
            let Some(line) = message["text"].as_str() else {
                let named = ["steerId", "reason", "detail"].map(|field| message[field].as_str().unwrap_or_default());
                return format!("{} {}", message["type"].as_str().expect("a type"), named.join(" "))
                    .trim_end()
                    .to_string();
            };
            let line: Value = serde_json::from_str(line).expect("a stream-json line");
            let text = line["message"]["content"][0]["text"].as_str();
            format!("{} {}", message["lineSeq"], text.unwrap_or("result"))
        })
        .collect()
}

#[tokio::test]
async fn a_prompt_comes_back_line_by_line_and_the_turn_ends_as_done() {
    let mut guest = start("one\ntwo").await;
    assert_eq!(
        said(&mut guest),
        [
            "TurnRepositoryReady",
            "1 one",
            "2 two",
            "3 result",
            "TurnEnd  Completed"
        ]
    );
}

#[tokio::test]
async fn a_wait_turn_echoes_each_steer_once_and_ends_as_done_on_the_steer_end() {
    let mut guest = start("wait\nhere").await;
    assert_eq!(said(&mut guest), ["TurnRepositoryReady", "1 wait", "2 here"]);
    steer(&mut guest, "steer-1", "left").await;
    steer(&mut guest, "steer-1", "left").await;
    assert_eq!(
        said(&mut guest),
        ["TurnSteerDelivered steer-1", "3 left", "TurnSteerDelivered steer-1"]
    );
    steer(&mut guest, "steer-2", "end").await;
    assert_eq!(
        said(&mut guest),
        ["TurnSteerDelivered steer-2", "4 end", "5 result", "TurnEnd  Completed"]
    );
}

#[tokio::test]
async fn a_stop_ends_a_wait_turn_as_stopped() {
    let mut guest = start("wait").await;
    send(&mut guest, json!({ "type": "TurnCancel", "turnId": "turn-1" })).await;
    assert_eq!(
        said(&mut guest),
        ["TurnRepositoryReady", "1 wait", "TurnEnd  Cancelled echo: stopped"]
    );
}

#[tokio::test]
async fn the_prompt_fail_fails_the_turn() {
    let mut guest = start("fail").await;
    assert_eq!(
        said(&mut guest),
        ["TurnRepositoryReady", "1 fail", "TurnEnd  HarnessExited echo: fail"]
    );
}

#[tokio::test]
async fn a_wait_turn_goes_on_after_a_restart_of_the_echo() {
    let echo = Echo::new("/nowhere".into());
    let session: EntityId = "session-1".try_into().expect("a session id");
    let size = Size {
        memory_mib: NonZeroU32::MIN,
        disk_mib: NonZeroU32::MIN,
    };
    let tap = pool(size).claim_device(0, size).expect("the one slot");
    let machine = echo.machine(&session, &tap).expect("a machine");
    let Ok(handed) = machine.hand_over(start("wait").await) else {
        panic!("the echo hands its turn over");
    };

    let (_, mut guest) = echo.reattach(&session, &tap, &handed).expect("the turn is taken over");
    steer(&mut guest, "steer-1", "end").await;
    assert_eq!(
        said(&mut guest),
        [
            "TurnRepositoryReady",
            "1 wait",
            "TurnSteerDelivered steer-1",
            "2 end",
            "3 result",
            "TurnEnd  Completed"
        ]
    );
}
