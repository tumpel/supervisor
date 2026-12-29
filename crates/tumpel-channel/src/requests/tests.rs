use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tumpel_protocol::types::{ChannelHostMessage, HostDiskRoom, HostReportedHealth, HostUsage, MetricBatch};

use super::{request_bytes, Messages};
use crate::{Backoff, Health, HeldIds, HostChannel, Key, Signer, SnapshotAnswer, Usage, TURN_LINES_MAX_LINES};

struct Unsigned;

impl Signer for Unsigned {
    fn sign(&self, _: &[u8]) -> String {
        "c2lnbmF0dXJl".to_string()
    }
}

const NONE: [(i64, Value); 0] = [];

type Channel = HostChannel<Unsigned>;

fn database(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("tumpel-messages-{name}-{}.db", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

fn signed(path: &Path) -> Channel {
    let messages = Messages::load(path).expect("the messages read back");
    HostChannel::new(messages, Unsigned, "0.1.0".to_string())
}

fn send(channel: &mut Channel, message: &Value) {
    let message: ChannelHostMessage = serde_json::from_value(message.clone()).expect("a host message");
    channel.send(&message).expect("the message is stored");
}

fn lines(turn_id: &str, first: u64, lines: &[&str]) -> Value {
    json!({ "type": "TurnLines", "turnId": turn_id, "firstLineSeq": first, "lines": lines })
}

fn gone(session_id: &str) -> Value {
    json!({ "type": "BoxGone", "sessionId": session_id, "boxId": "box-1" })
}

fn usage() -> Usage {
    Usage {
        host: HostUsage {
            load_average: 0.5,
            memory_available_mib: 4096,
            disk_budget_mib: 70_000,
            disk_held_mib: 2000,
            memory_budget_mib: 30_000,
            memory_held_mib: 6144,
            suspended_disk_mib: None,
        },
        disk: HostDiskRoom {
            disk_available_mib: 52_000,
            disk_floor_mib: NonZeroU64::new(16_384).expect("a floor"),
        },
    }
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
fn a_full_batch_of_lines_goes_out_at_once_and_the_next_line_starts_another() {
    let mut channel = signed(&database("full"));
    let first = vec!["line"; TURN_LINES_MAX_LINES];
    send(&mut channel, &lines("turn-1", 1, &first));
    send(&mut channel, &lines("turn-1", 201, &["next"]));

    assert_eq!(due(&mut channel, Instant::now()), [(1, lines("turn-1", 1, &first))]);
    channel.stored(1).expect("the lines leave the disk");
    assert_eq!(due(&mut channel, Instant::now()), NONE);
}

#[test]
fn messages_survive_a_restart_in_order() {
    let path = database("restart");
    let mut old = signed(&path);
    send(&mut old, &lines("turn-1", 1, &["one"]));
    send(&mut old, &gone("session-1"));
    drop(old);

    let mut new = signed(&path);
    send(&mut new, &gone("session-2"));
    let waiting = [lines("turn-1", 1, &["one"]), gone("session-1"), gone("session-2")];
    assert_eq!(new.waiting().cloned().collect::<Vec<_>>(), waiting);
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

    let (_, key) = channel
        .message_refused(1, "no such snapshot")
        .expect("the answer is dropped");
    assert_eq!(key, None);
    channel
        .message_refused(2, "no such turn")
        .expect("the lines are dropped");

    let waiting: Vec<&Value> = channel.waiting().collect();
    assert_eq!(waiting.len(), 1, "{waiting:?}");
    assert_eq!(waiting[0]["type"], "SnapshotFailed");
    assert_eq!(channel.take_failed().len(), 1);
    let answered = channel.answered(&"snapshot-1".try_into().expect("a snapshot id"));
    assert_eq!(answered, Some(SnapshotAnswer::Failed));
}

#[test]
fn a_refused_question_for_chunks_fails_its_turn_and_is_answered_to_its_restore() {
    let mut channel = signed(&database("chunks"));
    send(
        &mut channel,
        &json!({ "type": "RestoreChunks", "turnId": "turn-1", "part": 2, "chunks": [] }),
    );

    let (_, key) = channel
        .message_refused(1, "no such chunk")
        .expect("the question is dropped");

    let asked = Key {
        turn_id: "turn-1".try_into().expect("a turn id"),
        part: 2.try_into().expect("a part"),
    };
    assert_eq!(key, Some(asked));
    let failed = channel.waiting().next().expect("the failure waits");
    assert_eq!(failed["type"], "TurnFailed");
    assert_eq!(failed["reason"], "SnapshotUnreadable");
    assert_eq!(failed["detail"], "no such chunk");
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
            usage(),
            HeldIds::default(),
            Health {
                reported: HostReportedHealth::Healthy,
                detail: None,
            },
            MetricBatch {
                instruments: Vec::new(),
                samples: Vec::new(),
                turns: Vec::new(),
            },
        )
        .expect("a report");
    let report = serde_json::to_value(report).expect("a JSON report");
    assert_eq!(report["protocolVersion"], 65);
    assert_eq!(report["heldTurnIds"], json!(["turn-1"]));
    assert_eq!(report["heldSessionIds"], json!(["session-1"]));
}

#[test]
fn a_host_that_never_reaches_the_control_plane_keeps_reconnecting_every_thirty_seconds_and_progress_starts_the_wait_over(
) {
    let mut backoff = Backoff::default();
    let gaps: Vec<u64> = (0..100).map(|_| backoff.next(false, u16::MAX).as_secs()).collect();
    assert_eq!(gaps[..6], [1, 2, 4, 8, 16, 30]);
    assert!(gaps[6..].iter().all(|gap| *gap == 30), "{gaps:?}");
    assert_eq!(backoff.next(true, u16::MAX), Duration::from_secs(1));
}

#[test]
fn jitter_takes_up_to_half_off_each_reconnect_wait() {
    let mut backoff = Backoff::default();
    assert_eq!(backoff.next(false, 0), Duration::from_millis(500));
    assert_eq!(backoff.next(false, u16::MAX), Duration::from_secs(2));
    assert_eq!(backoff.next(false, 0), Duration::from_secs(2));
}
