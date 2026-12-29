use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tumpel_protocol::types::{ChannelHostMessage, HostReportedHealth, SupervisorChannelState};

use super::{request_bytes, Messages};
use crate::{ChannelError, Event, Health, HeldIds, HostChannel, Port, Signer, Store};

struct Disk;

impl Store for Disk {
    fn save(&mut self, _: &SupervisorChannelState) -> Result<(), ChannelError> {
        Ok(())
    }
}

impl Signer for Disk {
    fn sign(&self, _: &[u8]) -> String {
        "c2lnbmF0dXJl".to_string()
    }
}

impl Port for Disk {
    fn send(&mut self, _: String) -> Result<(), ChannelError> {
        Ok(())
    }
}

const NONE: [(i64, Value); 0] = [];

type Channel = HostChannel<Disk, Disk>;

fn database(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("tumpel-messages-{name}-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

fn framed() -> Channel {
    HostChannel::new(
        crate::empty_state(),
        Disk,
        Disk,
        "host-1".try_into().expect("a host id"),
        "0.1.0".to_string(),
    )
}

fn signed(path: &Path) -> Channel {
    let mut channel = framed();
    channel
        .sign_requests(Messages::load(path).expect("the messages read back"))
        .expect("the channel signs its requests");
    channel
}

fn send(channel: &mut Channel, message: &Value) {
    let message: ChannelHostMessage = serde_json::from_value(message.clone()).expect("a host message");
    channel.send(message, &mut Disk).expect("the message is stored");
}

fn lines(turn_id: &str, first: u64, lines: &[&str]) -> Value {
    json!({ "type": "TurnLines", "turnId": turn_id, "firstLineSeq": first, "lines": lines })
}

fn gone(session_id: &str) -> Value {
    json!({ "type": "BoxGone", "sessionId": session_id, "boxId": "box-1" })
}

fn due(channel: &mut Channel, now: Instant) -> Vec<(i64, Value)> {
    channel
        .due(now)
        .into_iter()
        .map(|(number, body)| (number, serde_json::from_str(&body).expect("a JSON message")))
        .collect()
}

#[test]
fn a_request_signs_its_method_path_time_and_the_hash_of_its_body() {
    let hash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    assert_eq!(
        request_bytes("GET", "/v1/hosts/host-1/orders", "2026-12-28T12:00:00.000Z", b""),
        format!("tumpel-host-request-v1\0GET\0/v1/hosts/host-1/orders\02026-12-28T12:00:00.000Z\0{hash}").into_bytes()
    );
}

#[test]
fn a_session_sends_its_next_message_after_the_one_before_is_stored_and_others_do_not_wait() {
    let mut channel = signed(&database("order"));
    let session = "session-1".try_into().expect("a session id");
    channel.belongs(&"turn-1".try_into().expect("a turn id"), &session);
    let now = Instant::now() + Duration::from_secs(5);
    send(&mut channel, &lines("turn-1", 1, &["one"]));
    send(&mut channel, &lines("turn-1", 2, &["two"]));
    send(&mut channel, &gone("session-1"));
    send(&mut channel, &gone("session-2"));

    let first = due(&mut channel, now);
    assert_eq!(first[0], (1, lines("turn-1", 1, &["one", "two"])));
    assert_eq!(first[1], (3, gone("session-2")));
    assert_eq!(due(&mut channel, now), NONE);

    channel.stored(1).expect("the lines leave the disk");
    assert_eq!(due(&mut channel, now), [(2, gone("session-1"))]);
}

#[test]
fn lines_wait_two_seconds_for_more_and_never_change_once_they_were_sent() {
    let mut channel = signed(&database("lines"));
    send(&mut channel, &lines("turn-1", 1, &["one"]));
    assert_eq!(due(&mut channel, Instant::now()), NONE);

    let later = Instant::now() + Duration::from_secs(3);
    assert_eq!(due(&mut channel, later), [(1, lines("turn-1", 1, &["one"]))]);
    channel.try_failed(1, later, 0);
    send(&mut channel, &lines("turn-1", 2, &["two"]));

    let retried = later + Duration::from_secs(1);
    assert_eq!(due(&mut channel, retried), [(1, lines("turn-1", 1, &["one"]))]);
}

#[test]
fn the_tenth_failed_try_gives_the_connection_up_and_the_message_starts_again_after_it() {
    let mut channel = signed(&database("tries"));
    send(&mut channel, &gone("session-1"));
    let mut now = Instant::now();
    for tried in 1..=10 {
        assert_eq!(due(&mut channel, now).len(), 1, "try {tried}");
        assert_eq!(channel.try_failed(1, now, u16::MAX), tried == 10);
        assert_eq!(due(&mut channel, now), NONE);
        now += Duration::from_secs(30);
    }

    channel.start_again();

    assert_eq!(due(&mut channel, Instant::now()).len(), 1);
    assert!(!channel.try_failed(1, now, 0));
}

#[test]
fn messages_survive_a_restart_and_move_between_the_two_ways_in_order() {
    let path = database("restart");
    let mut old = framed();
    send(&mut old, &lines("turn-1", 1, &["one"]));
    send(&mut old, &gone("session-1"));
    old.sign_requests(Messages::load(&path).expect("an empty database"))
        .expect("the frames become messages");
    assert_eq!(old.state().unacked.len(), 0);
    drop(old);

    let mut new = signed(&path);
    send(&mut new, &gone("session-2"));
    let waiting = [lines("turn-1", 1, &["one"]), gone("session-1"), gone("session-2")];
    assert_eq!(new.waiting().cloned().collect::<Vec<_>>(), waiting);

    new.send_frames().expect("the messages become frames");
    let frames: Vec<Value> = new.state().unacked.iter().map(|frame| frame.message.clone()).collect();
    assert_eq!(frames, waiting);
    assert!(Messages::load(&path).expect("the database").is_empty());
}

#[test]
fn unreadable_messages_leave_the_disk_and_the_next_one_is_stored() {
    let path = database("unreadable");
    rusqlite::Connection::open(&path)
        .and_then(|store| store.execute_batch("CREATE TABLE messages (other TEXT) STRICT"))
        .expect("a table of another shape");

    let mut channel = signed(&path);
    send(&mut channel, &gone("session-1"));

    let read = Messages::load(&path).expect("the messages read back");
    assert_eq!(read.waiting().collect::<Vec<_>>(), [&gone("session-1")]);
}

#[test]
fn a_refused_snapshot_is_reported_failed_and_a_refused_line_only_leaves() {
    let mut channel = signed(&database("refused"));
    send(
        &mut channel,
        &json!({ "type": "SnapshotDone", "snapshotId": "snapshot-1", "sizeBytes": 10, "digest": "a".repeat(64) }),
    );
    send(&mut channel, &lines("turn-1", 1, &["one"]));

    let (_, event) = channel
        .message_refused(1, "no such snapshot".to_string())
        .expect("the answer is dropped");
    assert!(matches!(event, Event::FrameRefused { key: None, .. }), "{event:?}");
    channel
        .message_refused(2, "no such turn".to_string())
        .expect("the lines are dropped");

    let waiting: Vec<&Value> = channel.waiting().collect();
    assert_eq!(waiting.len(), 1, "{waiting:?}");
    assert_eq!(waiting[0]["type"], "SnapshotFailed");
    assert_eq!(channel.take_failed().len(), 1);
}

#[test]
fn a_report_holds_the_turn_and_session_of_a_question_that_waits_for_its_answer() {
    let path = database("asked");
    let mut channel = signed(&path);
    let ready = json!({
        "type": "TurnReady", "sessionId": "session-1",
        "waiting": [{ "turnId": "turn-1", "prompt": "one" }, { "turnId": "turn-2", "prompt": "two" }]
    });
    send(&mut channel, &ready);
    send(&mut channel, &ready);
    assert_eq!(channel.waiting().count(), 1);

    let report = channel
        .report(
            chrono::Utc::now().fixed_offset(),
            std::num::NonZeroU32::MIN,
            crate::tests::usage(),
            HeldIds::default(),
            Health {
                reported: HostReportedHealth::Healthy,
                detail: None,
            },
            crate::tests::no_points(),
        )
        .expect("a report");
    let report = serde_json::to_value(report).expect("a JSON report");
    assert_eq!(report["protocolVersion"], 65);
    assert_eq!(report["heldTurnIds"], json!(["turn-1"]));
    assert_eq!(report["heldSessionIds"], json!(["session-1"]));
}
