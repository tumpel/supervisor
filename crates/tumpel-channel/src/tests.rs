use std::cell::{Cell, RefCell};
use std::num::NonZeroU32;
use std::rc::Rc;
use std::time::{Duration, Instant};

use serde_json::{json, Value};
use tumpel_protocol::frozen::v56;
use tumpel_protocol::types::{
    ChannelControlMessage, ChannelHostMessage, ChannelProtocol, EntityId, HostDiskRoom, HostReportedHealth, HostUsage,
    MetricBatch, SupervisorChannelState,
};

use super::{
    empty_state, hello_bytes, resend_from, Ask, Backoff, ChannelError, Event, Health, HeldIds, HostChannel, Key, Phase,
    Port, RateBackoff, RateLimit, Signer, SnapshotAnswer, Store, Usage, STORE_FAILED_CLOSES, TURN_LINES_WAIT,
};

#[derive(Default)]
struct Wire(Vec<String>);

impl Port for Wire {
    fn send(&mut self, text: String) -> Result<(), ChannelError> {
        self.0.push(text);
        Ok(())
    }
}

impl Wire {
    fn sent(&mut self) -> Vec<Value> {
        self.0
            .drain(..)
            .map(|text| serde_json::from_str(&text).expect("the channel sends JSON"))
            .collect()
    }
}

#[derive(Clone, Default)]
struct Disk(
    Rc<RefCell<Option<SupervisorChannelState>>>,
    Rc<Cell<usize>>,
    Rc<Cell<bool>>,
);

impl Store for Disk {
    fn save(&mut self, state: &SupervisorChannelState) -> Result<(), ChannelError> {
        if self.2.get() {
            return Err(ChannelError::Store("the disk is not writable".to_string()));
        }
        *self.0.borrow_mut() = Some(state.clone());
        self.1.set(self.1.get() + 1);
        Ok(())
    }
}

#[derive(Clone, Default)]
struct Recorder(Rc<RefCell<Vec<Vec<u8>>>>);

impl Signer for Recorder {
    fn sign(&self, bytes: &[u8]) -> String {
        self.0.borrow_mut().push(bytes.to_vec());
        "c2lnbmF0dXJl".to_string()
    }
}

const NONCE: &str = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

pub(crate) fn usage() -> Usage {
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
            disk_floor_mib: std::num::NonZeroU64::new(16_384).expect("a floor"),
        },
    }
}

pub(crate) fn no_points() -> MetricBatch {
    MetricBatch {
        instruments: Vec::new(),
        samples: Vec::new(),
        turns: Vec::new(),
    }
}

fn capacity() -> NonZeroU32 {
    NonZeroU32::new(8).expect("capacity")
}

fn channel(disk: &Disk, signer: &Recorder) -> HostChannel<Disk, Recorder> {
    HostChannel::new(
        empty_state(),
        disk.clone(),
        signer.clone(),
        "host-1".try_into().expect("host id"),
        "0.1.0".to_string(),
    )
}

fn done(snapshot: &str) -> ChannelHostMessage {
    let message = v56::types::ChannelSnapshotDone {
        snapshot_id: snapshot.try_into().expect("snapshot id"),
        uploaded_bytes: 10,
        chunk_count: 3,
        type_: v56::types::ChannelSnapshotDoneType::SnapshotDone,
    };
    ChannelHostMessage::Unrecognised(serde_json::to_value(message).expect("a SnapshotDone"))
}

fn frame(seq: i64, ack: i64, snapshot: &str) -> String {
    json!({
        "type": "Frame",
        "seq": seq,
        "ack": ack,
        "message": {
            "type": "SnapshotRequest",
            "snapshotId": snapshot,
            "sessionId": "session-1",
            "boxId": "box-1",
            "turnId": "turn-1",
            "snapshotSeq": 1,
            "storageKey": format!("snapshots/{snapshot}"),
            "uploadUrl": "https://storage.example.test/upload",
            "uploadExpiresAt": "2026-11-14T12:00:00+01:00"
        }
    })
    .to_string()
}

fn offer(seq: i64, credential: &str) -> String {
    json!({
        "type": "Frame",
        "seq": seq,
        "ack": 0,
        "message": {
            "type": "TurnOffer",
            "turnId": "turn-1",
            "sessionId": "session-1",
            "boxId": "box-1",
            "repository": "https://git.example.test/repo.git",
            "harness": "ClaudeCode",
            "harnessVersion": "1.0.0",
            "model": "claude-test",
            "prompt": "hello",
            "credential": {
                "credentialHandoverId": credential,
                "expiresAt": "2026-11-14T12:00:00+01:00",
                "variables": [{"name": "API_KEY", "value": format!("secret-{credential}")}],
                "connectors": []
            },
            "lastLineSeq": 0,
            "snapshots": [],
            "personaFiles": [], "tools": [],
            "personaId": "persona-1", "personaName": "Builder",
            "image": {
                "kind": "Full",
                "imageDigest": "b".repeat(64),
                "kernelDigest": "c".repeat(64),
                "manifestDigest": "d".repeat(64),
                "imageUrl": "https://r2.example.test/image",
                "kernelUrl": "https://r2.example.test/kernel",
                "manifestUrl": "https://r2.example.test/manifest",
                "downloadExpiresAt": "2026-11-14T12:00:00+01:00",
                "fetchSeconds": 900
            },
            "gitAuthorName": "Tumpel Agent",
            "gitAuthorEmail": "agent@tumpel.invalid",
            "boxRetention": "Auto",
            "turnSeconds": 3600,
            "idleSeconds": 900
        }
    })
    .to_string()
}

fn welcome(channel: &mut HostChannel<Disk, Recorder>, wire: &mut Wire, welcome: &Value) -> Result<Event, ChannelError> {
    channel.connect();
    let challenge = json!({"type": "Challenge", "nonce": NONCE}).to_string();
    let Ok(Event::Challenged(nonce)) = channel.receive(&challenge) else {
        panic!("the challenge asks for a Hello");
    };
    channel
        .hello(&nonce, capacity(), usage(), Vec::new(), wire)
        .expect("hello");
    wire.sent();
    channel.receive(&welcome.to_string())
}

fn open(channel: &mut HostChannel<Disk, Recorder>, wire: &mut Wire) {
    open_at(channel, wire, 55);
}

fn open_at(channel: &mut HostChannel<Disk, Recorder>, wire: &mut Wire, version: u16) {
    let quiet = json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": version});
    let Ok(Event::Welcomed(_)) = welcome(channel, wire, &quiet) else {
        panic!("the welcome opens the channel");
    };
    channel.release(usize::MAX, wire).expect("release");
}

#[test]
fn a_failed_receive_save_preserves_the_command_for_replay_after_a_final_save() {
    let disk = Disk::default();
    let signer = Recorder::default();
    let mut host = channel(&disk, &signer);
    let mut wire = Wire::default();
    open(&mut host, &mut wire);
    let command = offer(1, "handover-1");
    disk.2.set(true);
    assert!(matches!(host.receive(&command), Err(ChannelError::Store(_))));
    disk.2.set(false);
    host.save().expect("the final save succeeds");
    let saved = disk.0.borrow().clone().expect("saved channel state");
    assert_eq!(saved.received.0, 0);
    let mut resumed = HostChannel::new(
        saved,
        disk,
        signer,
        "host-1".try_into().expect("host id"),
        "0.1.0".to_string(),
    );
    open(&mut resumed, &mut wire);
    let Event::Message(replayed) = resumed.receive(&command).expect("receive replay") else {
        panic!("the replay must deliver the command");
    };
    assert!(matches!(*replayed, ChannelControlMessage::TurnOffer(_)));
}

struct ControlPlane {
    received: i64,
    taking: bool,
    taken: Vec<(i64, String)>,
}

impl ControlPlane {
    fn new(taking: bool) -> Self {
        Self {
            received: 0,
            taking,
            taken: Vec::new(),
        }
    }

    fn welcome() -> Value {
        json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": 55})
    }

    fn ack(&self, channel: &mut HostChannel<Disk, Recorder>) -> Result<(), ChannelError> {
        if self.received > 0 {
            channel.receive(&json!({"type": "Ack", "seq": self.received}).to_string())?;
        }
        Ok(())
    }

    fn read(&mut self, wire: &mut Wire) {
        for frame in wire.sent().into_iter().filter(|frame| frame["type"] == "Frame") {
            let seq = frame["seq"].as_i64().expect("seq");
            if seq <= self.received {
                continue;
            }
            assert_eq!(
                seq,
                self.received + 1,
                "the control plane closes the connection on a seq gap"
            );
            if !self.taking {
                return;
            }
            self.received = seq;
            self.taken
                .push((seq, frame["message"]["type"].as_str().unwrap_or_default().to_string()));
        }
    }

    fn reconnect(&mut self, channel: &mut HostChannel<Disk, Recorder>, wire: &mut Wire) -> Result<Event, ChannelError> {
        channel.disconnect();
        let event = welcome(channel, wire, &Self::welcome())?;
        self.ack(channel)?;
        channel.release(usize::MAX, wire)?;
        Ok(event)
    }
}

fn first_unacked(wire: &mut Wire) -> Value {
    wire.0.first().map_or(Value::Null, |text| {
        serde_json::from_str(text).expect("the channel sends JSON")
    })
}

#[test]
fn hello_signs_the_documented_bytes() {
    let disk = Disk::default();
    let signer = Recorder::default();
    let mut channel = channel(&disk, &signer);
    let mut wire = Wire::default();
    channel.connect();
    let challenge = json!({"type": "Challenge", "nonce": NONCE}).to_string();
    let Ok(Event::Challenged(nonce)) = channel.receive(&challenge) else {
        panic!("the challenge asks for a Hello");
    };
    assert_eq!(nonce, NONCE);
    assert_eq!(channel.phase(), Phase::AwaitingHello);
    channel
        .hello(&nonce, capacity(), usage(), Vec::new(), &mut wire)
        .expect("hello");
    let mut expected = b"tumpel-channel-hello-v1\0".to_vec();
    expected.extend_from_slice(NONCE.as_bytes());
    expected.extend_from_slice(b"\0host-1");
    assert_eq!(hello_bytes(NONCE, "host-1"), expected);
    assert_eq!(signer.0.borrow().as_slice(), [expected]);
    assert_eq!(
        wire.sent(),
        [
            json!({"type": "Hello", "hostId": "host-1", "protocolVersion": crate::FRAMES_VERSION, "channelProtocolOldest": ChannelProtocol::OLDEST, "supervisorVersion": "0.1.0", "signature": "c2lnbmF0dXJl", "boxCapacity": 8, "diskAvailableMib": 52_000, "diskFloorMib": 16_384, "usage": {"loadAverage": 0.5, "memoryAvailableMib": 4096, "diskBudgetMib": 70_000, "diskHeldMib": 2000, "memoryBudgetMib": 30_000, "memoryHeldMib": 6144}, "heldTurnIds": [], "received": 0, "resendFrom": 1, "guestProtocol": {"guestProtocolOldest": tumpel_protocol::types::GuestProtocol::OLDEST, "guestProtocolVersion": crate::GUEST_PROTOCOL_VERSION}})
        ]
    );
    assert_eq!(channel.phase(), Phase::AwaitingWelcome);
}

#[test]
fn a_frame_before_the_challenge_is_a_protocol_error() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    channel.connect();
    let mut current: Value = serde_json::from_str(&frame(1, 0, "snap-1")).expect("frame");
    current["message"]["capture"] = json!("Work");
    let outcome = channel.receive(&current.to_string());
    assert!(matches!(outcome, Err(ChannelError::Protocol(reason)) if reason.contains("expected Challenge")));
    assert_eq!(channel.phase(), Phase::Closed);
}

#[test]
fn duplicates_are_dropped_and_a_gap_closes_the_connection() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    assert!(matches!(channel.receive(&frame(1, 0, "snap-1")), Ok(Event::Message(_))));
    assert!(matches!(channel.receive(&frame(1, 0, "snap-1")), Ok(Event::None)));
    assert_eq!(disk.0.borrow().as_ref().map(|state| state.received.0), Some(1));
    let gap = channel.receive(&frame(4, 0, "snap-4"));
    assert!(matches!(gap, Err(ChannelError::Protocol(reason)) if reason == "frame gap: expected seq 2, got 4"));
    assert_eq!(channel.phase(), Phase::Closed);
}

#[test]
fn frames_sent_while_disconnected_are_saved_and_resent_after_welcome() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.receive(&frame(1, 0, "snap-1")).expect("frame");
    channel.send(done("snap-1"), &mut wire).expect("send");
    assert_eq!(wire.sent().len(), 1);
    channel.disconnect();

    channel.send(done("snap-2"), &mut wire).expect("send while closed");
    assert_eq!(wire.sent(), Vec::<Value>::new());
    let saved = disk.0.borrow().clone().expect("saved state");
    assert_eq!((saved.received.0, saved.sent.0, saved.unacked.len()), (1, 2, 2));

    open(&mut channel, &mut wire);
    let resent = wire.sent();
    let resent: Vec<(i64, i64)> = resent
        .iter()
        .map(|frame| (frame["seq"].as_i64().unwrap_or(-1), frame["ack"].as_i64().unwrap_or(-1)))
        .collect();
    assert_eq!(resent, [(1, 1), (2, 1)]);

    channel.receive(&frame(2, 1, "snap-2")).expect("ack of the first");
    let saved = disk.0.borrow().clone().expect("saved state");
    assert_eq!(saved.unacked.iter().map(|frame| frame.seq.0).collect::<Vec<_>>(), [2]);
}

#[test]
fn the_host_keeps_the_grant_of_the_offer_it_accepted_and_never_saves_one() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let Ok(Event::Message(accepted)) = channel.receive(&offer(1, "grant-1")) else {
        panic!("the first offer is delivered");
    };
    let ChannelControlMessage::TurnOffer(accepted) = *accepted else {
        panic!("the delivered message is the offer");
    };
    assert_eq!(*accepted.credential.credential_handover_id, "grant-1");
    channel.disconnect();

    open(&mut channel, &mut wire);
    assert!(matches!(channel.receive(&offer(1, "grant-2")), Ok(Event::None)));
    let saved = serde_json::to_string(&disk.0.borrow().clone().expect("saved state")).expect("state encodes");
    assert!(!saved.contains("grant-") && !saved.contains("secret-"), "{saved}");
}

#[test]
fn a_heartbeat_keeps_an_open_channel_open() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let beat = json!({"type": "Heartbeat", "sentAt": "2026-11-14T10:00:00+01:00"}).to_string();
    assert!(matches!(channel.receive(&beat), Ok(Event::Heartbeat)));
    assert_eq!(channel.phase(), Phase::Open);
}

#[test]
fn a_release_notice_reaches_an_open_channel() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let notice = json!({"type": "ReleasePublished", "releaseVersion": "v0.9.0"}).to_string();
    assert!(matches!(channel.receive(&notice), Ok(Event::ReleasePublished)));
    assert_eq!(channel.phase(), Phase::Open);
}

#[test]
fn a_saved_frame_no_reader_knows_is_resent_unchanged_and_dropped_once_the_control_plane_refuses_it() {
    let step = json!({
        "type": "SupervisorUpdateStep",
        "fromSha256": "a".repeat(64),
        "toSha256": "b".repeat(64),
        "phase": "Swapping",
        "at": "2026-11-16T09:30:00+01:00"
    });
    let saved: SupervisorChannelState = serde_json::from_value(json!({
        "received": 4,
        "sent": 7,
        "unacked": [{"type": "Frame", "seq": 7, "ack": 3, "message": step}]
    }))
    .expect("channel.json with a message this binary does not read still loads");
    let disk = Disk::default();
    let mut channel = HostChannel::new(
        saved,
        disk.clone(),
        Recorder::default(),
        "host-1".try_into().expect("host id"),
        "0.1.0".to_string(),
    );
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let sent = wire.sent();
    assert_eq!(sent[0], json!({"type": "Frame", "seq": 7, "ack": 4, "message": step}));

    let refused = json!({"type": "FrameRefused", "seq": 7, "reason": "message.phase: Invalid option"}).to_string();
    let Ok(Event::FrameRefused { seq, reason, .. }) = channel.receive(&refused) else {
        panic!("the refusal is reported");
    };
    assert_eq!((seq, reason.as_str()), (7, "message.phase: Invalid option"));
    let state = disk.0.borrow().clone().expect("saved state");
    assert!(state.unacked.is_empty(), "the refused frame leaves channel.json");
    assert_eq!(channel.phase(), Phase::Open, "a refusal keeps the connection");

    channel.send(done("snap-8"), &mut wire).expect("send");
    let next = wire.sent();
    assert_eq!((next[0]["seq"].as_i64(), next[0]["ack"].as_i64()), (Some(8), Some(4)));
}

#[test]
fn a_refused_claim_is_returned_and_replaced_by_an_undelivered_failure_in_one_save() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let claim: ChannelHostMessage =
        serde_json::from_value(json!({"type":"TurnClaim", "turnId":"turn-1", "boxId":"box-1"})).expect("claim");
    channel.send(claim, &mut wire).expect("send claim");
    let sent = wire.sent();
    assert_eq!(sent[0]["seq"], 1);
    let before = disk.1.get();

    let Ok(Event::FrameRefused { seq: 1, reason, key }) =
        channel.receive(r#"{"type":"FrameRefused","seq":1,"reason":"the turn offer expired"}"#)
    else {
        panic!("expected refusal");
    };
    assert_eq!(reason, "the turn offer expired");
    assert_eq!(key, Some(Key::claim(&"turn-1".try_into().expect("turn id"))));
    assert_eq!(disk.1.get(), before + 1);
    let saved = disk.0.borrow().clone().expect("saved state");
    let [failed] = saved.unacked.as_slice() else {
        panic!("expected only the failure in the saved outbox");
    };
    assert_eq!(failed.seq.0, 2);
    assert_eq!(saved.sent.0, 2);
    assert_eq!(failed.message["type"], "TurnFailed");
    assert_eq!(failed.message["turnId"], "turn-1");
    assert_eq!(failed.message["reason"], "Undelivered");
    assert_eq!(failed.message["detail"], "the turn offer expired");

    channel.transmit_due(Instant::now(), &mut wire).expect("send failure");
    assert_eq!(wire.sent()[0]["message"], failed.message);
}

#[test]
fn a_refused_chunk_ask_is_replaced_by_its_failure_in_one_save() {
    let cases = [
        (
            json!({"type":"SnapshotChunks","snapshotId":"snap-1","part":1,"digests":[]}),
            json!({"type":"SnapshotFailed","snapshotId":"snap-1","reason":"NotAnswered","detail":"the snapshot request expired"}),
        ),
        (
            json!({"type":"SnapshotPacks","snapshotId":"snap-2","part":2,"packs":[],"chunks":[],"reusedPackDigests":[]}),
            json!({"type":"SnapshotFailed","snapshotId":"snap-2","reason":"NotAnswered","detail":"the upload window closed"}),
        ),
        (
            json!({"type":"RestoreChunks","turnId":"turn-1","part":1,"chunks":[]}),
            json!({"type":"TurnFailed","turnId":"turn-1","reason":"SnapshotUnreadable","detail":"the restore index is unreadable"}),
        ),
    ];
    for (ask, mut expected) in cases {
        let message = serde_json::from_value(ask.clone()).expect("chunk ask");
        let disk = Disk::default();
        let mut channel = channel(&disk, &Recorder::default());
        let mut wire = Wire::default();
        open(&mut channel, &mut wire);
        channel.send(message, &mut wire).expect("send ask");
        assert_eq!(wire.sent()[0]["seq"], 1);
        let before = disk.1.get();

        let refusal = json!({"type":"FrameRefused","seq":1,"reason":expected["detail"]});
        let Ok(Event::FrameRefused { seq: 1, reason, key }) = channel.receive(&refusal.to_string()) else {
            panic!("expected refusal");
        };
        assert_eq!(reason, expected["detail"]);
        assert_eq!(disk.1.get(), before + 1);
        let saved = disk.0.borrow().clone().expect("saved state");
        let [failed] = saved.unacked.as_slice() else {
            panic!("expected only {expected} in the saved outbox, got {:?}", saved.unacked);
        };
        assert_eq!(failed.seq.0, 2);
        expected["failedAt"] = failed.message["failedAt"].clone();
        assert_eq!(failed.message, expected);
        if expected["type"] == "TurnFailed" {
            assert_eq!(
                key,
                Some(Key {
                    ask: Ask::RestoreChunks,
                    id: "turn-1".try_into().expect("turn id"),
                    part: NonZeroU32::MIN,
                })
            );
        } else {
            assert_eq!(key, None);
            let id: EntityId = serde_json::from_value(ask["snapshotId"].clone()).expect("snapshot id");
            assert_eq!(channel.take_failed(), [id]);
        }
        channel.transmit_due(Instant::now(), &mut wire).expect("send failure");
        assert_eq!(wire.sent()[0]["message"], failed.message);
    }
}

#[test]
fn a_refused_chunk_check_is_returned_to_its_snapshot_and_fails_nothing() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let check: ChannelHostMessage = serde_json::from_value(
        json!({"type":"SnapshotChunkCheck","snapshotId":"snap-1","check":3,"digests":["a".repeat(64)]}),
    )
    .expect("check");
    channel.send(check, &mut wire).expect("send check");
    assert_eq!(wire.sent()[0]["seq"], 1);

    let Ok(Event::FrameRefused { seq: 1, key, .. }) =
        channel.receive(r#"{"type":"FrameRefused","seq":1,"reason":"message.type: Invalid option"}"#)
    else {
        panic!("expected refusal");
    };
    assert_eq!(
        key,
        Some(Key {
            ask: Ask::SnapshotChunkCheck,
            id: "snap-1".try_into().expect("snapshot id"),
            part: NonZeroU32::new(3).expect("check 3"),
        })
    );
    assert_eq!(
        disk.0.borrow().clone().expect("saved state").unacked,
        [] as [tumpel_protocol::types::ChannelStoredHostFrame; 0]
    );
    assert_eq!(channel.take_failed(), [] as [EntityId; 0]);
}

#[test]
fn a_refused_upload_renewal_is_returned_to_its_snapshot_part_and_fails_nothing() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let renew: ChannelHostMessage = serde_json::from_value(json!({
        "type": "SnapshotUploadsRenew",
        "snapshotId": "snap-1",
        "part": 2,
        "packs": [{"packDigest": "a".repeat(64), "sizeBytes": 1}],
    }))
    .expect("renewal");
    channel.send(renew, &mut wire).expect("send renewal");
    assert_eq!(wire.sent()[0]["seq"], 1);

    let Ok(Event::FrameRefused { seq: 1, key, .. }) =
        channel.receive(r#"{"type":"FrameRefused","seq":1,"reason":"the upload window closed"}"#)
    else {
        panic!("expected refusal");
    };
    assert_eq!(
        key,
        Some(Key {
            ask: Ask::SnapshotPacks,
            id: "snap-1".try_into().expect("snapshot id"),
            part: NonZeroU32::new(2).expect("part 2"),
        })
    );
    assert_eq!(channel.take_failed(), [] as [EntityId; 0]);
}

#[test]
fn an_acked_snapshot_done_is_accepted_and_a_refused_one_retires_without_acceptance() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.send(done("snap-1"), &mut wire).expect("send");
    channel.send(done("snap-2"), &mut wire).expect("send");
    wire.sent();
    let before = disk.1.get();
    let refused = json!({"type": "FrameRefused", "seq": 2, "reason": "the manifest did not parse"}).to_string();
    let Ok(Event::FrameRefused { seq: 2, .. }) = channel.receive(&refused) else {
        panic!("the refusal is reported");
    };
    assert_eq!(
        channel.take_accepted(),
        Vec::<EntityId>::new(),
        "a refusal accepts nothing"
    );
    assert_eq!(disk.1.get(), before + 1);
    let saved = disk.0.borrow().clone().expect("saved state");
    let [pending, failed] = saved.unacked.as_slice() else {
        panic!("expected the first completion and the second snapshot's failure");
    };
    assert_eq!(pending.seq.0, 1);
    assert_eq!(failed.seq.0, 3);
    assert_eq!(saved.sent.0, 3);
    assert_eq!(failed.message["type"], "SnapshotFailed");
    assert_eq!(failed.message["snapshotId"], "snap-2");
    assert_eq!(failed.message["reason"], "NotAnswered");
    assert_eq!(failed.message["detail"], "the manifest did not parse");
    channel.transmit_due(Instant::now(), &mut wire).expect("send failure");
    let [sent]: [Value; 1] = wire.sent().try_into().expect("one frame");
    assert_eq!(sent["message"], failed.message);
    assert_eq!(
        channel.take_failed(),
        [EntityId::try_from("snap-2").expect("snapshot id")]
    );

    channel
        .receive(&json!({"type": "Ack", "seq": 2}).to_string())
        .expect("the ack retires the first completion");
    let accepted: Vec<String> = channel.take_accepted().into_iter().map(|id| id.to_string()).collect();
    assert_eq!(accepted, ["snap-1"]);
    assert_eq!(channel.take_accepted(), Vec::<EntityId>::new());
}

#[test]
fn a_frame_closed_with_store_failed_ten_times_is_dropped_and_its_snapshot_failed() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let packs: ChannelHostMessage = serde_json::from_value(
        json!({"type":"SnapshotPacks","snapshotId":"snap-1","part":1,"packs":[],"chunks":[],"reusedPackDigests":[]}),
    )
    .expect("packs");
    channel.send(packs, &mut wire).expect("send packs");
    assert_eq!(wire.sent()[0]["seq"], 1);

    for _ in 1..STORE_FAILED_CLOSES {
        assert!(matches!(
            channel.store_failed("transcript list failed"),
            Ok(Event::None)
        ));
        channel.disconnect();
        open(&mut channel, &mut wire);
        assert_eq!(wire.sent()[0]["seq"], 1);
    }
    let saved = disk.0.borrow().clone().expect("saved state");
    assert_eq!(saved.unacked.iter().map(|frame| frame.seq.0).collect::<Vec<_>>(), [1]);

    let Ok(Event::FrameRefused {
        seq: 1,
        reason,
        key: None,
    }) = channel.store_failed("transcript list failed")
    else {
        panic!("the tenth close drops the frame");
    };
    assert_eq!(
        reason,
        "FrameUnstored: the control plane closed with StoreFailed 10 times on seq 1, a SnapshotPacks frame: transcript list failed"
    );
    let saved = disk.0.borrow().clone().expect("saved state");
    let [failed] = saved.unacked.as_slice() else {
        panic!("expected only the SnapshotFailed, got {:?}", saved.unacked);
    };
    assert_eq!(failed.seq.0, 2);
    assert_eq!(failed.message["type"], "SnapshotFailed");
    assert_eq!(failed.message["snapshotId"], "snap-1");
    assert_eq!(failed.message["detail"], reason.as_str());
    assert_eq!(resend_from(&saved).expect("resend from").get(), 2);
    assert_eq!(
        channel.take_failed(),
        [EntityId::try_from("snap-1").expect("snapshot id")]
    );
}

#[test]
fn an_ack_between_store_failed_closes_starts_the_count_over() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.send(done("snap-1"), &mut wire).expect("send");
    channel.send(done("snap-2"), &mut wire).expect("send");
    wire.sent();

    for _ in 1..STORE_FAILED_CLOSES {
        assert!(matches!(channel.store_failed("put failed"), Ok(Event::None)));
    }
    channel
        .receive(&json!({"type": "Ack", "seq": 1}).to_string())
        .expect("the ack retires seq 1");
    for _ in 1..STORE_FAILED_CLOSES {
        assert!(matches!(channel.store_failed("put failed"), Ok(Event::None)));
    }
    let saved = disk.0.borrow().clone().expect("saved state");
    assert_eq!(saved.unacked.iter().map(|frame| frame.seq.0).collect::<Vec<_>>(), [2]);

    assert!(matches!(
        channel.store_failed("put failed"),
        Ok(Event::FrameRefused { seq: 2, .. })
    ));
}

#[test]
fn a_hello_after_a_restart_names_the_last_control_frame_received() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.receive(&frame(1, 0, "snap-1")).expect("frame");
    channel.receive(&frame(2, 0, "snap-2")).expect("frame");

    let saved = disk.0.borrow().clone().expect("saved state");
    let mut restarted = HostChannel::new(
        saved,
        disk.clone(),
        Recorder::default(),
        "host-1".try_into().expect("host id"),
        "0.1.0".to_string(),
    );
    assert_eq!(say_hello(&mut restarted, &mut wire)["received"], json!(2));
}

#[test]
fn a_snapshot_is_answered_by_its_unacked_done_or_failure_and_after_a_restart() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.send(done("snap-1"), &mut wire).expect("send");
    channel.send(done("snap-2"), &mut wire).expect("send");
    let refused = json!({"type": "FrameRefused", "seq": 2, "reason": "the manifest did not parse"}).to_string();
    channel
        .receive(&refused)
        .expect("the refusal turns into a SnapshotFailed");

    let saved = disk.0.borrow().clone().expect("saved state");
    let mut restarted = HostChannel::new(
        saved,
        disk.clone(),
        Recorder::default(),
        "host-1".try_into().expect("host id"),
        "0.1.0".to_string(),
    );
    let answered = |channel: &HostChannel<Disk, Recorder>, snapshot: &str| {
        channel.answered(&snapshot.try_into().expect("snapshot id"))
    };
    assert_eq!(answered(&restarted, "snap-1"), Some(SnapshotAnswer::Done));
    assert_eq!(answered(&restarted, "snap-2"), Some(SnapshotAnswer::Failed));
    assert_eq!(answered(&restarted, "snap-3"), None);

    open(&mut restarted, &mut wire);
    restarted
        .receive(&json!({"type": "Ack", "seq": 1}).to_string())
        .expect("the ack retires the first completion");
    assert_eq!(answered(&restarted, "snap-1"), None);
    assert_eq!(answered(&restarted, "snap-2"), Some(SnapshotAnswer::Failed));
}

#[test]
fn a_frame_and_message_with_fields_this_supervisor_does_not_know_are_read_for_the_fields_it_knows() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let mut extended: Value = serde_json::from_str(&frame(1, 0, "snap-1")).expect("frame");
    extended["priority"] = json!("High");
    extended["message"]["compression"] = json!("Zstd");
    let Ok(Event::Message(message)) = channel.receive(&extended.to_string()) else {
        panic!("the frame is read");
    };
    let ChannelControlMessage::SnapshotRequest(request) = *message else {
        panic!("the message is a SnapshotRequest");
    };
    assert_eq!(request.snapshot_id.as_str(), "snap-1");
    assert_eq!(channel.state().received.0, 1);
}

#[test]
fn a_heartbeat_names_every_held_session_and_setup_and_an_empty_list_when_none() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    wire.sent();
    let sent_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00+01:00").expect("time");
    let held = HeldIds {
        session_ids: vec![EntityId::try_from("session-1").expect("id")],
        claude_setup_ids: vec![EntityId::try_from("setup-1").expect("id")],
        turn_ids: vec![EntityId::try_from("turn-1").expect("id")],
    };
    channel
        .heartbeat(
            sent_at,
            usage(),
            held,
            Health {
                reported: HostReportedHealth::Healthy,
                detail: None,
            },
            no_points,
            &mut wire,
        )
        .expect("heartbeat");
    channel
        .heartbeat(
            sent_at,
            usage(),
            HeldIds::default(),
            Health {
                reported: HostReportedHealth::RateLimited,
                detail: None,
            },
            no_points,
            &mut wire,
        )
        .expect("heartbeat");
    let usage = json!({"loadAverage": 0.5, "memoryAvailableMib": 4096, "diskBudgetMib": 70_000, "diskHeldMib": 2000, "memoryBudgetMib": 30_000, "memoryHeldMib": 6144});
    let telemetry = json!({"instruments": [], "samples": [], "turns": []});
    assert_eq!(
        wire.sent(),
        [
            json!({"type": "Heartbeat", "sentAt": "2026-11-18T10:00:00+01:00", "usage": usage, "heldSessionIds": ["session-1"], "heldClaudeSetupIds": ["setup-1"], "heldTurnIds": ["turn-1"], "health": "Healthy", "ack": 0, "diskAvailableMib": 52_000, "diskFloorMib": 16_384, "telemetry": telemetry}),
            json!({"type": "Heartbeat", "sentAt": "2026-11-18T10:00:00+01:00", "usage": usage, "heldSessionIds": [], "heldClaudeSetupIds": [], "heldTurnIds": [], "health": "RateLimited", "ack": 0, "diskAvailableMib": 52_000, "diskFloorMib": 16_384, "telemetry": telemetry}),
        ]
    );
}

#[test]
fn a_deteriorated_host_reports_deteriorated_on_channel_50_and_its_rate_health_on_49() {
    let sent_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00+01:00").expect("time");
    let health_on = |version: u16, deteriorated: bool, limited: HostReportedHealth| {
        let disk = Disk::default();
        let mut channel = channel(&disk, &Recorder::default());
        let mut wire = Wire::default();
        open_at(&mut channel, &mut wire, version);
        wire.sent();
        let health = channel.health(deteriorated, limited);
        channel
            .heartbeat(
                sent_at,
                usage(),
                HeldIds::default(),
                Health {
                    reported: health,
                    detail: None,
                },
                no_points,
                &mut wire,
            )
            .expect("heartbeat");
        wire.sent()[0]["health"].clone()
    };

    assert_eq!(health_on(50, true, HostReportedHealth::Healthy), json!("Deteriorated"));
    assert_eq!(
        health_on(50, true, HostReportedHealth::RateLimited),
        json!("Deteriorated")
    );
    assert_eq!(
        health_on(50, false, HostReportedHealth::RateLimited),
        json!("RateLimited")
    );
    assert_eq!(health_on(49, true, HostReportedHealth::Healthy), json!("Healthy"));
    assert_eq!(
        health_on(49, true, HostReportedHealth::RateLimited),
        json!("RateLimited")
    );
}

#[test]
fn a_channel_that_negotiates_down_to_43_sends_its_hello_and_heartbeat_without_the_free_disk() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    let sent_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00+01:00").expect("time");
    let usage_json = json!({"loadAverage": 0.5, "memoryAvailableMib": 4096, "diskBudgetMib": 70_000, "diskHeldMib": 2000, "memoryBudgetMib": 30_000, "memoryHeldMib": 6144});
    let telemetry = json!({"instruments": [], "samples": [], "turns": []});
    open_at(&mut channel, &mut wire, 43);
    channel
        .heartbeat(
            sent_at,
            usage(),
            HeldIds::default(),
            Health {
                reported: HostReportedHealth::Healthy,
                detail: None,
            },
            no_points,
            &mut wire,
        )
        .expect("heartbeat");
    assert_eq!(
        wire.sent(),
        [
            json!({"type": "Heartbeat", "sentAt": "2026-11-18T10:00:00+01:00", "usage": usage_json, "heldSessionIds": [], "heldClaudeSetupIds": [], "heldTurnIds": [], "health": "Healthy", "ack": 0, "telemetry": telemetry}),
        ]
    );

    let challenge = json!({"type": "Challenge", "nonce": NONCE}).to_string();
    for version in (44..crate::FRAMES_VERSION).rev() {
        channel.disconnect();
        assert_eq!(channel.step_down(), Some(version));
        channel.connect();
        let Ok(Event::Challenged(nonce)) = channel.receive(&challenge) else {
            panic!("the challenge asks for a Hello");
        };
        channel
            .hello(&nonce, capacity(), usage(), Vec::new(), &mut wire)
            .expect("hello");
        assert_eq!(wire.sent()[0]["protocolVersion"], json!(version));
    }

    channel.disconnect();
    assert_eq!(channel.step_down(), Some(43));
    channel.connect();
    let Ok(Event::Challenged(nonce)) = channel.receive(&challenge) else {
        panic!("the challenge asks for a Hello");
    };
    channel
        .hello(&nonce, capacity(), usage(), Vec::new(), &mut wire)
        .expect("hello");
    assert_eq!(
        wire.sent(),
        [
            json!({"type": "Hello", "hostId": "host-1", "protocolVersion": 43, "channelProtocolOldest": ChannelProtocol::OLDEST, "supervisorVersion": "0.1.0", "signature": "c2lnbmF0dXJl", "boxCapacity": 8, "usage": usage_json, "heldTurnIds": [], "resendFrom": 1, "guestProtocol": {"guestProtocolOldest": tumpel_protocol::types::GuestProtocol::OLDEST, "guestProtocolVersion": crate::GUEST_PROTOCOL_VERSION}})
        ]
    );
}

#[test]
fn a_heartbeat_names_the_turn_of_every_unacked_frame_besides_the_held_turns_once_each() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let claim = |turn: &str| -> ChannelHostMessage {
        serde_json::from_value(json!({"type": "TurnClaim", "turnId": turn, "boxId": "box-1"})).expect("claim")
    };
    channel.send(claim("turn-1"), &mut wire).expect("send");
    channel.send(claim("turn-2"), &mut wire).expect("send");
    channel.send(done("snap-1"), &mut wire).expect("send");
    wire.sent();
    let sent_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00+01:00").expect("time");
    let held = HeldIds {
        turn_ids: vec![EntityId::try_from("turn-1").expect("id")],
        ..HeldIds::default()
    };
    channel
        .heartbeat(
            sent_at,
            usage(),
            held,
            Health {
                reported: HostReportedHealth::Healthy,
                detail: None,
            },
            no_points,
            &mut wire,
        )
        .expect("heartbeat");
    let [heartbeat] = wire.sent().try_into().expect("one heartbeat");
    assert_eq!(heartbeat["heldTurnIds"], json!(["turn-1", "turn-2"]));
}

#[test]
fn a_control_plane_that_takes_every_frame_but_sends_nothing_fails_none_over_twelve_reconnects() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    let mut control = ControlPlane::new(true);
    let mut backoff = Backoff::default();
    open(&mut channel, &mut wire);
    for snapshot in 1..=12 {
        channel
            .send(done(&format!("snap-{snapshot}")), &mut wire)
            .expect("send");
        control.read(&mut wire);
        assert!(matches!(
            control.reconnect(&mut channel, &mut wire),
            Ok(Event::Welcomed(_))
        ));
        assert_eq!(
            wire.sent(),
            Vec::<Value>::new(),
            "the Ack retired the frame, so nothing is resent"
        );
        assert_eq!(backoff.next(channel.progressed(), u16::MAX), Duration::from_secs(1));
    }
    assert_eq!(control.taken.len(), 12);
    let saved = disk.0.borrow().clone().expect("saved state");
    assert!(saved.unacked.is_empty(), "{saved:?}");
}

#[test]
fn a_control_plane_that_closes_after_every_welcome_is_reconnected_with_growing_gaps() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    let mut control = ControlPlane::new(true);
    let mut backoff = Backoff::default();
    open(&mut channel, &mut wire);
    let mut gaps = Vec::new();
    for _ in 0..10 {
        let wait = backoff.next(channel.progressed(), u16::MAX);
        gaps.push(wait.as_secs());
        assert!(matches!(
            control.reconnect(&mut channel, &mut wire),
            Ok(Event::Welcomed(_))
        ));
        control.read(&mut wire);
    }
    assert_eq!(gaps, [1, 2, 4, 8, 16, 30, 30, 30, 30, 30]);
    assert_eq!(control.taken, Vec::<(i64, String)>::new());
}

#[test]
fn a_not_stopped_failure_saved_on_54_goes_out_as_box_dirty_at_its_seq_after_a_reconnect_on_53() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open_at(&mut channel, &mut wire, 54);
    let failed: ChannelHostMessage = serde_json::from_value(json!({
        "type": "BoxTeardownFailed", "sessionId": "session-1", "boxId": "box-1", "reason": "BoxNotStopped",
        "detail": "the host keeps it", "failedAt": "2026-12-14T10:00:00+00:00"
    }))
    .expect("a teardown failure");
    channel.send(failed, &mut wire).expect("send");
    let sent = wire.sent();
    assert_eq!(
        (sent[0]["seq"].clone(), sent[0]["message"]["reason"].clone()),
        (json!(1), json!("BoxNotStopped"))
    );

    channel.disconnect();
    open_at(&mut channel, &mut wire, 53);
    let resent = wire.sent();
    assert_eq!(
        (
            resent[0]["seq"].clone(),
            resent[0]["message"]["reason"].clone(),
            resent[0]["message"]["detail"].clone()
        ),
        (json!(1), json!("BoxDirty"), json!("the host keeps it"))
    );
}

#[test]
fn a_frame_the_control_plane_never_acks_is_resent_unchanged_after_every_welcome_and_after_a_restart() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    let mut control = ControlPlane::new(false);
    open(&mut channel, &mut wire);
    channel.send(done("snap-1"), &mut wire).expect("send");
    control.read(&mut wire);
    let mut resent = Vec::new();
    for _ in 0..15 {
        assert!(matches!(
            control.reconnect(&mut channel, &mut wire),
            Ok(Event::Welcomed(_))
        ));
        let frame = first_unacked(&mut wire);
        resent.push((frame["seq"].clone(), frame["message"]["type"].clone()));
        control.read(&mut wire);
    }
    let saved = disk.0.borrow().clone().expect("saved state");
    let mut channel = HostChannel::new(
        saved,
        disk.clone(),
        Recorder::default(),
        "host-1".try_into().expect("host id"),
        "0.1.0".to_string(),
    );
    for _ in 0..15 {
        assert!(matches!(
            control.reconnect(&mut channel, &mut wire),
            Ok(Event::Welcomed(_))
        ));
        let frame = first_unacked(&mut wire);
        resent.push((frame["seq"].clone(), frame["message"]["type"].clone()));
        control.read(&mut wire);
    }
    assert_eq!(resent, vec![(json!(1), json!("SnapshotDone")); 30]);

    control.taking = true;
    assert!(matches!(
        control.reconnect(&mut channel, &mut wire),
        Ok(Event::Welcomed(_))
    ));
    control.read(&mut wire);
    assert!(matches!(
        control.reconnect(&mut channel, &mut wire),
        Ok(Event::Welcomed(_))
    ));
    assert_eq!(control.taken, [(1, "SnapshotDone".to_string())]);
    let saved = disk.0.borrow().clone().expect("saved state");
    assert!(saved.unacked.is_empty(), "{saved:?}");
}
#[test]
fn the_reconnect_wait_starts_over_only_once_a_frame_arrives() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    let mut backoff = Backoff::default();
    open(&mut channel, &mut wire);
    channel.send(done("snap-1"), &mut wire).expect("send");
    channel.disconnect();
    assert_eq!(backoff.next(channel.progressed(), u16::MAX), Duration::from_secs(1));

    open(&mut channel, &mut wire);
    channel.disconnect();
    assert_eq!(backoff.next(channel.progressed(), u16::MAX), Duration::from_secs(2));

    open(&mut channel, &mut wire);
    channel.receive(&frame(1, 1, "snap-2")).expect("ack of the replay");
    channel.disconnect();
    assert_eq!(backoff.next(channel.progressed(), u16::MAX), Duration::from_secs(1));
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

fn at(seconds: i64) -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp(1_795_000_000 + seconds, 0).expect("time")
}

#[test]
fn every_rate_limit_pauses_until_its_retry_after_and_never_gives_up() {
    let mut limit = RateLimit::default();
    let mut now = 0;
    let mut waits = Vec::new();
    for _ in 0..50 {
        let RateBackoff::Until(until) = limit.limited(at(now), at(now + 20), 600, 0) else {
            panic!("a refusal after the pause ended pauses again");
        };
        waits.push((until - at(now)).num_seconds());
        assert_eq!(limit.limited(at(now + 1), at(now + 20), 600, 0), RateBackoff::Paused);
        now = (until - at(0)).num_seconds();
    }
    assert!(waits.iter().all(|wait| *wait == 20), "{waits:?}");
}

#[test]
fn a_refusal_during_a_pause_with_a_later_retry_after_extends_the_pause_to_it() {
    let mut limit = RateLimit::default();
    assert_eq!(limit.limited(at(0), at(20), 600, 0), RateBackoff::Until(at(20)));
    assert_eq!(limit.limited(at(5), at(50), 600, 0), RateBackoff::Until(at(50)));
    assert_eq!(limit.limited(at(10), at(30), 600, 0), RateBackoff::Paused);
    assert!(limit.paused(at(49)));
    assert!(!limit.paused(at(50)));
}

#[test]
fn jitter_only_lengthens_a_rate_limit_backoff_by_up_to_half() {
    let mut limit = RateLimit::default();
    let RateBackoff::Until(until) = limit.limited(at(0), at(20), 600, u16::MAX) else {
        panic!("the first refusal backs off");
    };
    assert_eq!((until - at(0)).num_seconds(), 30);
}

#[test]
fn a_rate_limited_host_reports_rate_limited_until_a_full_minute_passes_with_no_refusal_then_healthy() {
    let mut limit = RateLimit::default();
    assert_eq!(limit.health(at(0)), HostReportedHealth::Healthy);
    assert_eq!(limit.limited(at(0), at(20), 600, 0), RateBackoff::Until(at(20)));
    assert_eq!(limit.limited(at(30), at(60), 600, 0), RateBackoff::Until(at(60)));
    assert_eq!(limit.health(at(80)), HostReportedHealth::RateLimited);
    assert_eq!(limit.health(at(89)), HostReportedHealth::RateLimited);
    assert_eq!(limit.health(at(90)), HostReportedHealth::Healthy);
    assert_eq!(limit.limited(at(100), at(120), 600, 0), RateBackoff::Until(at(120)));
}

#[test]
fn a_frame_refused_over_the_rate_stays_saved_and_goes_out_again_paced_with_the_frames_sent_after_it() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.send(done("snap-1"), &mut wire).expect("send");
    wire.sent();
    let limited = json!({"type": "FrameRateLimited", "seq": 1, "reason": "host host-1 sent more than 600 frames a minute", "framesPerMinute": 600, "retryAfter": "2026-11-21T11:01:00Z"});
    let Ok(Event::FrameRateLimited {
        seq: 1,
        frames_per_minute: 600,
        ..
    }) = channel.receive(&limited.to_string())
    else {
        panic!("the refusal names the limit");
    };
    assert!(channel.withholding());
    for snapshot in ["snap-2", "snap-3", "snap-4"] {
        channel.send(done(snapshot), &mut wire).expect("send");
    }
    assert_eq!(
        wire.sent(),
        Vec::<Value>::new(),
        "nothing goes out while the host holds its frames"
    );
    let seqs = |wire: &mut Wire| {
        wire.sent()
            .iter()
            .map(|frame| frame["seq"].as_i64().expect("seq"))
            .collect::<Vec<_>>()
    };
    channel.release(2, &mut wire).expect("release");
    assert_eq!(seqs(&mut wire), [1, 2]);
    channel.release(2, &mut wire).expect("release");
    assert_eq!(seqs(&mut wire), [3, 4]);
    assert!(!channel.withholding());
    channel.send(done("snap-5"), &mut wire).expect("send");
    assert_eq!(seqs(&mut wire), [5]);
    assert_eq!(unacked_seqs(&disk), [1, 2, 3, 4, 5]);
}
#[test]
fn a_backlog_saved_before_a_restart_is_held_at_the_welcome_and_goes_out_paced() {
    let saved: SupervisorChannelState = serde_json::from_value(json!({
        "received": 0,
        "sent": 3,
        "unacked": [
            {"type": "Frame", "seq": 1, "ack": 0, "message": {"type": "TurnDone", "turnId": "turn-1"}},
            {"type": "Frame", "seq": 2, "ack": 0, "message": {"type": "TurnDone", "turnId": "turn-2"}},
            {"type": "Frame", "seq": 3, "ack": 0, "message": {"type": "TurnDone", "turnId": "turn-3"}}
        ]
    }))
    .expect("channel.json");
    let mut channel = HostChannel::new(
        saved,
        Disk::default(),
        Recorder::default(),
        "host-1".try_into().expect("host id"),
        "0.1.0".to_string(),
    );
    let mut wire = Wire::default();
    let quiet = json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": crate::FRAMES_VERSION});
    let Ok(Event::Welcomed(_)) = welcome(&mut channel, &mut wire, &quiet) else {
        panic!("the welcome opens the channel");
    };
    assert!(
        wire.sent().is_empty(),
        "the welcome replays nothing while the backlog is held"
    );
    channel.release(2, &mut wire).expect("release");
    let seqs = |wire: &mut Wire| {
        wire.sent()
            .iter()
            .map(|frame| frame["seq"].as_i64().expect("seq"))
            .collect::<Vec<_>>()
    };
    assert_eq!(seqs(&mut wire), [1, 2]);
    channel.release(2, &mut wire).expect("release");
    assert_eq!(seqs(&mut wire), [3]);
    assert!(!channel.withholding());
}

fn line(turn: &str, line_seq: i64) -> ChannelHostMessage {
    text_line(turn, line_seq, &format!("line {line_seq}"))
}

fn claim(turn: &str) -> ChannelHostMessage {
    serde_json::from_value(json!({"type": "TurnClaim", "turnId": turn, "boxId": "box-1"})).expect("claim")
}

fn unacked_seqs(disk: &Disk) -> Vec<i64> {
    disk.0
        .borrow()
        .as_ref()
        .map_or_default(|state| state.unacked.iter().map(|frame| frame.seq.0).collect())
}

#[test]
fn an_offer_is_held_from_its_receipt_until_the_box_or_a_frame_names_its_turn() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.receive(&offer(1, "grant-1")).expect("offer");
    let sent_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00+01:00").expect("time");
    let beat = |channel: &mut HostChannel<Disk, Recorder>, wire: &mut Wire, turn_ids: Vec<EntityId>| {
        let held = HeldIds {
            turn_ids,
            ..HeldIds::default()
        };
        channel
            .heartbeat(
                sent_at,
                usage(),
                held,
                Health {
                    reported: HostReportedHealth::Healthy,
                    detail: None,
                },
                no_points,
                wire,
            )
            .expect("heartbeat");
        let [heartbeat] = wire.sent().try_into().expect("one heartbeat");
        heartbeat["heldTurnIds"].clone()
    };
    assert_eq!(beat(&mut channel, &mut wire, Vec::new()), json!(["turn-1"]));
    let turn = EntityId::try_from("turn-1").expect("id");
    assert_eq!(beat(&mut channel, &mut wire, vec![turn]), json!(["turn-1"]));
    assert_eq!(
        beat(&mut channel, &mut wire, Vec::new()),
        json!([]),
        "once the box held the turn and let it go, the offer no longer holds it"
    );
}

#[test]
fn a_socket_closed_mid_turn_keeps_the_turn_held_and_resends_its_unacked_output_after_the_reconnect() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    let mut control = ControlPlane::new(true);
    open(&mut channel, &mut wire);
    channel.receive(&offer(1, "grant-1")).expect("offer");
    channel.send(claim("turn-1"), &mut wire).expect("send");
    control.read(&mut wire);
    control.ack(&mut channel).expect("ack");
    channel.send(line("turn-1", 1), &mut wire).expect("send");
    channel
        .transmit_due(Instant::now() + TURN_LINES_WAIT, &mut wire)
        .expect("transmit");
    let [original] = wire.sent().try_into().expect("one frame on 44");
    channel.disconnect();
    channel.send(line("turn-1", 2), &mut wire).expect("send");
    channel.send(line("turn-1", 3), &mut wire).expect("send");
    assert!(wire.sent().is_empty(), "nothing goes out on a closed socket");
    assert_eq!(unacked_seqs(&disk), [2, 3]);

    channel.connect();
    let challenge = json!({"type": "Challenge", "nonce": NONCE}).to_string();
    let Ok(Event::Challenged(nonce)) = channel.receive(&challenge) else {
        panic!("the challenge asks for a Hello");
    };
    channel
        .hello(&nonce, capacity(), usage(), Vec::new(), &mut wire)
        .expect("hello");
    let [hello] = wire.sent().try_into().expect("one hello");
    assert_eq!(hello["heldTurnIds"], json!(["turn-1"]));
    let welcome_43 = json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": 43});
    let Ok(Event::Welcomed(_)) = channel.receive(&welcome_43.to_string()) else {
        panic!("the welcome opens the channel");
    };
    assert_eq!(wire.sent(), Vec::<Value>::new(), "the welcome sends nothing by itself");
    channel.release(usize::MAX, &mut wire).expect("release");
    let [replayed, later] = wire.sent().try_into().expect("two frames replay");
    assert_eq!(replayed, original, "a frame first sent on 44 replays unchanged on 43");
    assert_eq!(
        (
            &later["seq"],
            &later["message"]["firstLineSeq"],
            &later["message"]["lines"]
        ),
        (&json!(3), &json!(2), &json!(["line 2", "line 3"]))
    );
    assert_eq!(unacked_seqs(&disk), [2, 3]);
}

#[test]
fn twenty_failed_reconnects_wait_thirty_seconds_apart_and_keep_every_unacked_frame_for_the_next_welcome() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    let mut control = ControlPlane::new(true);
    open(&mut channel, &mut wire);
    channel.send(claim("turn-1"), &mut wire).expect("send");
    control.read(&mut wire);
    channel.disconnect();

    let mut backoff = Backoff::default();
    let mut waited = Duration::ZERO;
    for line_seq in 1..=20 {
        waited += backoff.next(channel.progressed(), u16::MAX);
        channel.connect();
        channel.send(line("turn-1", line_seq), &mut wire).expect("send");
        channel.disconnect();
    }
    assert_eq!(waited, Duration::from_secs(1 + 2 + 4 + 8 + 16 + 30 * 15));
    assert_eq!(wire.sent(), Vec::<Value>::new());
    assert_eq!(unacked_seqs(&disk), [1, 2]);

    let Ok(Event::Welcomed(_)) = control.reconnect(&mut channel, &mut wire) else {
        panic!("the twenty-first reconnect is welcomed");
    };
    let resent: Vec<Value> = sent_frames(&mut wire)
        .into_iter()
        .map(|(_, message)| message["lines"].clone())
        .collect();
    let lines: Vec<String> = (1..=20).map(|line_seq| format!("line {line_seq}")).collect();
    assert_eq!(resent, [json!(lines)]);
    let sent_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00+01:00").expect("time");
    channel
        .heartbeat(
            sent_at,
            usage(),
            HeldIds::default(),
            Health {
                reported: HostReportedHealth::Healthy,
                detail: None,
            },
            no_points,
            &mut wire,
        )
        .expect("heartbeat");
    let [heartbeat] = wire.sent().try_into().expect("one heartbeat");
    assert_eq!(heartbeat["heldTurnIds"], json!(["turn-1"]));
}

#[test]
fn a_host_rate_limited_for_five_windows_holds_its_output_until_each_retry_after_then_sends_it() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let sent_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00+01:00").expect("time");
    let mut limit = RateLimit::default();
    let mut released = Vec::new();
    let mut now = 0;
    let mut snapshot = 0;
    for _ in 0..5 {
        snapshot += 1;
        channel
            .send(done(&format!("snap-{snapshot}")), &mut wire)
            .expect("send");
        let [refused] = wire.sent().try_into().expect("one frame");
        let limited = json!({"type": "FrameRateLimited", "seq": refused["seq"], "reason": "host host-1 sent more than 600 frames a minute", "framesPerMinute": 600, "retryAfter": at(now + 60).to_rfc3339()});
        let Ok(Event::FrameRateLimited { retry_after, .. }) = channel.receive(&limited.to_string()) else {
            panic!("the refusal names the limit");
        };
        assert_eq!(
            limit.limited(at(now), retry_after, 600, 0),
            RateBackoff::Until(at(now + 60))
        );
        for _ in 0..3 {
            snapshot += 1;
            channel
                .send(done(&format!("snap-{snapshot}")), &mut wire)
                .expect("send");
        }
        let held = HeldIds {
            turn_ids: vec![EntityId::try_from("turn-1").expect("id")],
            ..HeldIds::default()
        };
        channel
            .heartbeat(
                sent_at,
                usage(),
                held,
                Health {
                    reported: limit.health(at(now + 30)),
                    detail: None,
                },
                no_points,
                &mut wire,
            )
            .expect("heartbeat");
        let [heartbeat] = wire.sent().try_into().expect("only the heartbeat while paused");
        assert_eq!(heartbeat["health"], "RateLimited");
        assert_eq!(heartbeat["heldTurnIds"], json!(["turn-1"]));
        now += 60;
        assert!(!limit.paused(at(now)));
        channel.release(usize::MAX, &mut wire).expect("release");
        released.extend(wire.sent().iter().map(|frame| {
            frame["message"]["snapshotId"]
                .as_str()
                .expect("snapshot id")
                .to_string()
        }));
    }
    let snapshots: Vec<String> = (1..=20).map(|snapshot| format!("snap-{snapshot}")).collect();
    assert_eq!(released, snapshots, "no frame is lost");
    assert_eq!(unacked_seqs(&disk), (1..=20).collect::<Vec<_>>());
}

fn withdrawn(seq: i64) -> String {
    json!({"type": "Frame", "seq": seq, "ack": 0, "message": {"type": "TurnWithdrawn", "turnId": "turn-1"}}).to_string()
}

fn held_in_heartbeat(channel: &mut HostChannel<Disk, Recorder>, wire: &mut Wire) -> Value {
    let sent_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00+01:00").expect("time");
    channel
        .heartbeat(
            sent_at,
            usage(),
            HeldIds::default(),
            Health {
                reported: HostReportedHealth::Healthy,
                detail: None,
            },
            no_points,
            wire,
        )
        .expect("heartbeat");
    let [heartbeat] = wire.sent().try_into().expect("one heartbeat");
    heartbeat.get("heldTurnIds").cloned().unwrap_or(Value::Null)
}

#[test]
fn a_withdrawn_offer_leaves_the_held_turns() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.receive(&offer(1, "grant-1")).expect("offer");
    assert_eq!(held_in_heartbeat(&mut channel, &mut wire), json!(["turn-1"]));
    channel.receive(&withdrawn(2)).expect("withdrawn");
    assert_eq!(held_in_heartbeat(&mut channel, &mut wire), json!([]));
}

#[test]
fn an_offer_whose_turn_a_frame_named_leaves_the_held_turns_once_that_frame_is_acked() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.receive(&offer(1, "grant-1")).expect("offer");
    channel.send(claim("turn-1"), &mut wire).expect("send");
    wire.sent();
    channel.receive(&frame(2, 1, "snap-2")).expect("ack of the claim");
    assert_eq!(unacked_seqs(&disk), Vec::<i64>::new());
    assert_eq!(held_in_heartbeat(&mut channel, &mut wire), json!([]));
}

#[test]
fn a_restarted_channel_holds_the_turns_its_saved_unacked_frames_name() {
    let saved: SupervisorChannelState = serde_json::from_value(json!({
        "received": 2,
        "sent": 2,
        "unacked": [
            {"type": "Frame", "seq": 1, "ack": 0, "message": {"type": "TurnClaim", "turnId": "turn-7", "boxId": "box-1"}},
            {"type": "Frame", "seq": 2, "ack": 0, "message": {"type": "TurnLines", "turnId": "turn-8", "firstLineSeq": 1, "lines": ["line 1"]}}
        ],
        "replays": [{"seq": 1, "replays": 4}]
    }))
    .expect("saved state");
    let disk = Disk::default();
    let mut channel = HostChannel::new(
        saved,
        disk.clone(),
        Recorder::default(),
        "host-1".try_into().expect("host id"),
        "0.1.0".to_string(),
    );
    let mut wire = Wire::default();
    channel.connect();
    let challenge = json!({"type": "Challenge", "nonce": NONCE}).to_string();
    let Ok(Event::Challenged(nonce)) = channel.receive(&challenge) else {
        panic!("the challenge asks for a Hello");
    };
    channel
        .hello(&nonce, capacity(), usage(), Vec::new(), &mut wire)
        .expect("hello");
    let [hello] = wire.sent().try_into().expect("one hello");
    assert_eq!(hello["heldTurnIds"], json!(["turn-7", "turn-8"]));
}

fn say_hello(channel: &mut HostChannel<Disk, Recorder>, wire: &mut Wire) -> Value {
    channel.disconnect();
    channel.connect();
    let challenge = json!({"type": "Challenge", "nonce": NONCE}).to_string();
    let Ok(Event::Challenged(nonce)) = channel.receive(&challenge) else {
        panic!("the challenge asks for a Hello");
    };
    let turn = EntityId::try_from("turn-1").expect("id");
    channel
        .hello(&nonce, capacity(), usage(), vec![turn], wire)
        .expect("hello");
    let [hello] = wire.sent().try_into().expect("one hello");
    hello
}

fn sent_frames(wire: &mut Wire) -> Vec<(i64, Value)> {
    wire.sent()
        .into_iter()
        .map(|frame| (frame["seq"].as_i64().expect("seq"), frame["message"].clone()))
        .collect()
}

fn text_line(turn: &str, line_seq: i64, text: &str) -> ChannelHostMessage {
    serde_json::from_value(json!({"type": "TurnLines", "turnId": turn, "firstLineSeq": line_seq, "lines": [text]}))
        .expect("line")
}

#[test]
fn hello_resends_from_the_oldest_unacked_frame_or_else_the_next_seq_and_never_below_one() {
    let resend = |state: Value| {
        let state: SupervisorChannelState = serde_json::from_value(state).expect("state");
        super::resend_from(&state).expect("resend from").get()
    };
    let claim = json!({"type": "TurnClaim", "turnId": "turn-1", "boxId": "box-1"});
    assert_eq!(resend(json!({"received": 0, "sent": 0, "unacked": []})), 1);
    assert_eq!(resend(json!({"received": 3, "sent": 7, "unacked": []})), 8);
    assert_eq!(
        resend(json!({"received": 3, "sent": 7, "unacked": [
            {"type": "Frame", "seq": 5, "ack": 2, "message": claim},
            {"type": "Frame", "seq": 7, "ack": 3, "message": claim}
        ]})),
        5
    );

    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    channel.send(done("snap-1"), &mut wire).expect("send");
    channel.send(done("snap-2"), &mut wire).expect("send");
    assert_eq!(say_hello(&mut channel, &mut wire)["resendFrom"], json!(1));
}

#[test]
fn a_cumulative_ack_drops_every_frame_up_to_its_seq_and_a_welcome_on_the_oldest_protocol_drops_none() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    for snapshot in ["snap-1", "snap-2", "snap-3"] {
        channel.send(done(snapshot), &mut wire).expect("send");
    }
    wire.sent();
    let ack = |seq: i64| json!({"type": "Ack", "seq": seq}).to_string();
    assert!(matches!(channel.receive(&ack(2)), Ok(Event::None)));
    assert_eq!(unacked_seqs(&disk), [3]);
    assert!(matches!(channel.receive(&ack(1)), Ok(Event::None)));
    assert_eq!(unacked_seqs(&disk), [3]);

    channel.disconnect();
    assert_eq!(say_hello(&mut channel, &mut wire)["resendFrom"], json!(3));
    let acked = json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": ChannelProtocol::OLDEST, "ack": 3})
        .to_string();
    let Ok(Event::Welcomed(_)) = channel.receive(&acked) else {
        panic!("the welcome opens the channel");
    };
    channel.release(usize::MAX, &mut wire).expect("release");
    assert_eq!(
        unacked_seqs(&disk),
        [3],
        "a Welcome on the oldest protocol acks nothing"
    );
    assert_eq!(sent_frames(&mut wire).len(), 1);

    channel
        .receive(&frame(1, 3, "snap-9"))
        .expect("a control frame acks the stored cursor");
    assert_eq!(unacked_seqs(&disk), Vec::<i64>::new());
    let sent_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00+01:00").expect("time");
    channel
        .heartbeat(
            sent_at,
            usage(),
            HeldIds::default(),
            Health {
                reported: HostReportedHealth::Healthy,
                detail: None,
            },
            no_points,
            &mut wire,
        )
        .expect("heartbeat");
    let [heartbeat] = wire.sent().try_into().expect("one heartbeat");
    assert_eq!(heartbeat["ack"], json!(1));
}

#[test]
fn transcript_lines_go_out_two_hundred_to_a_frame_and_the_rest_two_seconds_after_their_first_line() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    for line_seq in 1..=201 {
        channel.send(line("turn-1", line_seq), &mut wire).expect("send");
    }
    let [(seq, batch)] = sent_frames(&mut wire).try_into().expect("one full frame");
    assert_eq!(seq, 1);
    assert_eq!(
        (batch["type"].clone(), batch["firstLineSeq"].clone()),
        (json!("TurnLines"), json!(1))
    );
    assert_eq!(batch["lines"].as_array().map(Vec::len), Some(200));
    assert_eq!(batch["lines"][199], json!("line 200"));

    channel.transmit_due(Instant::now(), &mut wire).expect("transmit");
    assert_eq!(wire.sent(), Vec::<Value>::new(), "a young frame waits for more lines");
    channel
        .transmit_due(Instant::now() + TURN_LINES_WAIT, &mut wire)
        .expect("transmit");
    let [(seq, batch)] = sent_frames(&mut wire).try_into().expect("the rest");
    assert_eq!(seq, 2);
    assert_eq!(batch["firstLineSeq"], json!(201));
    assert_eq!(batch["lines"], json!(["line 201"]));
    channel.send(line("turn-1", 202), &mut wire).expect("send");
    assert_eq!(unacked_seqs(&disk), [1, 2, 3], "a sent frame never grows");
}

#[test]
fn transcript_lines_close_a_frame_before_it_passes_256_kb_and_before_any_other_message() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    let text = "x".repeat(100_000);
    for line_seq in 1..=3 {
        channel
            .send(text_line("turn-1", line_seq, &text), &mut wire)
            .expect("send");
    }
    let sent: Vec<(i64, Value, Option<usize>)> = sent_frames(&mut wire)
        .into_iter()
        .map(|(seq, message)| {
            (
                seq,
                message["firstLineSeq"].clone(),
                message["lines"].as_array().map(Vec::len),
            )
        })
        .collect();
    assert_eq!(sent, [(1, json!(1), Some(2)), (2, json!(3), Some(1))]);

    channel.send(text_line("turn-1", 4, "short"), &mut wire).expect("send");
    channel.send(claim("turn-2"), &mut wire).expect("send");
    let sent: Vec<(i64, Value, Value)> = sent_frames(&mut wire)
        .into_iter()
        .map(|(seq, message)| (seq, message["type"].clone(), message["firstLineSeq"].clone()))
        .collect();
    assert_eq!(
        sent,
        [(3, json!("TurnLines"), json!(4)), (4, json!("TurnClaim"), Value::Null)]
    );
}

#[test]
fn a_rate_limited_frame_and_every_frame_after_it_go_out_again_in_order_once_released() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    for snapshot in ["snap-1", "snap-2", "snap-3"] {
        channel.send(done(snapshot), &mut wire).expect("send");
    }
    assert_eq!(sent_frames(&mut wire).len(), 3);
    channel
        .receive(&json!({"type": "Ack", "seq": 1}).to_string())
        .expect("ack");
    for seq in [2, 3] {
        let limited = json!({"type": "FrameRateLimited", "seq": seq, "reason": "host host-1 sent more than 600 frames a minute", "framesPerMinute": 600, "retryAfter": "2026-11-21T11:01:00Z"});
        let Ok(Event::FrameRateLimited { .. }) = channel.receive(&limited.to_string()) else {
            panic!("the refusal names the limit");
        };
    }
    channel.send(line("turn-1", 1), &mut wire).expect("send");
    channel.send(line("turn-1", 2), &mut wire).expect("send");
    assert_eq!(wire.sent(), Vec::<Value>::new(), "nothing goes out until retryAfter");

    channel.release(usize::MAX, &mut wire).expect("release");
    let resent: Vec<(i64, Value)> = sent_frames(&mut wire)
        .into_iter()
        .map(|(seq, message)| (seq, message["type"].clone()))
        .collect();
    assert_eq!(
        resent,
        [
            (2, json!("SnapshotDone")),
            (3, json!("SnapshotDone")),
            (4, json!("TurnLines"))
        ]
    );
    assert_eq!(unacked_seqs(&disk), [2, 3, 4]);
    assert!(!channel.withholding());
}

#[test]
fn lines_of_turns_streaming_side_by_side_share_one_frame_per_turn_until_another_message_goes_out() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    for line_seq in 1..=3 {
        channel.send(line("turn-1", line_seq), &mut wire).expect("send");
        channel.send(line("turn-2", line_seq), &mut wire).expect("send");
    }
    assert_eq!(wire.sent(), Vec::<Value>::new(), "young frames wait for more lines");
    channel
        .transmit_due(Instant::now() + TURN_LINES_WAIT, &mut wire)
        .expect("transmit");
    let sent: Vec<(i64, Value)> = sent_frames(&mut wire)
        .into_iter()
        .map(|(seq, message)| {
            (
                seq,
                json!([message["turnId"], message["firstLineSeq"], message["lines"]]),
            )
        })
        .collect();
    assert_eq!(
        sent,
        [
            (1, json!(["turn-1", 1, ["line 1", "line 2", "line 3"]])),
            (2, json!(["turn-2", 1, ["line 1", "line 2", "line 3"]]))
        ]
    );

    channel.send(line("turn-1", 4), &mut wire).expect("send");
    channel.send(line("turn-2", 4), &mut wire).expect("send");
    channel.send(claim("turn-3"), &mut wire).expect("send");
    let sent: Vec<(i64, Value)> = sent_frames(&mut wire)
        .into_iter()
        .map(|(seq, message)| (seq, json!([message["type"], message["turnId"]])))
        .collect();
    assert_eq!(
        sent,
        [
            (3, json!(["TurnLines", "turn-1"])),
            (4, json!(["TurnLines", "turn-2"])),
            (5, json!(["TurnClaim", "turn-3"]))
        ]
    );
}

#[test]
fn an_ack_for_a_seq_this_host_never_sent_closes_the_channel_and_keeps_every_frame() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.send(done("snap-1"), &mut wire).expect("send");
    channel.send(line("turn-1", 1), &mut wire).expect("send");
    let Err(ChannelError::Protocol(_)) = channel.receive(&json!({"type": "Ack", "seq": 999_999}).to_string()) else {
        panic!("an ack past the last sent seq is a protocol error");
    };
    assert_eq!(channel.phase(), Phase::Closed);
    assert_eq!(unacked_seqs(&disk), [1, 2]);

    open(&mut channel, &mut wire);
    let Err(ChannelError::Protocol(_)) = channel.receive(&frame(1, 3, "snap-9")) else {
        panic!("a control frame acking past the last sent seq is a protocol error");
    };
    assert_eq!(unacked_seqs(&disk), [1, 2]);
    assert_eq!(channel.state().received.0, 0);

    open(&mut channel, &mut wire);
    let Ok(Event::Message(_)) = channel.receive(&frame(1, 1, "snap-9")) else {
        panic!("the resent frame 1 is taken, not dropped as a duplicate");
    };
}

#[derive(Clone, Default)]
struct UpdateLogs(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::field::Visit for UpdateLogs {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.0.lock().expect("logs").push(format!("{value:?}"));
        }
    }
}

impl tracing_subscriber::Layer<tracing_subscriber::Registry> for UpdateLogs {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _: tracing_subscriber::layer::Context<'_, tracing_subscriber::Registry>,
    ) {
        if event.metadata().target() == "tumpel::compatibility" {
            event.record(&mut self.clone());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn unfamiliar_envelopes_leave_the_handshake_and_known_notifications_working() {
    use tracing_subscriber::layer::SubscriberExt;
    let logs = UpdateLogs::default();
    let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(logs.clone()));
    let mut channel = HostChannel::new(
        empty_state(),
        Disk::default(),
        Recorder::default(),
        "host-1".try_into().expect("host"),
        "1".to_string(),
    );
    channel.connect();
    assert!(matches!(
        channel.receive(r#"{"type":"FutureChallenge","extra":true}"#),
        Ok(Event::None)
    ));
    assert!(matches!(
        channel.receive(r#"{"type":"Challenge","nonce":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA","extra":true}"#),
        Ok(Event::Challenged(_))
    ));
    channel
        .hello(
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
            NonZeroU32::new(1).expect("capacity"),
            Usage {
                host: HostUsage {
                    load_average: 0.0,
                    memory_available_mib: 1,
                    disk_budget_mib: 1,
                    disk_held_mib: 0,
                    memory_budget_mib: 1,
                    memory_held_mib: 0,
                    suspended_disk_mib: None,
                },
                disk: HostDiskRoom {
                    disk_available_mib: 1,
                    disk_floor_mib: std::num::NonZeroU64::new(16_384).expect("a floor"),
                },
            },
            Vec::new(),
            &mut Wire::default(),
        )
        .expect("hello");
    assert!(matches!(
        channel.receive(r#"{"type":"FutureWelcome","extra":true}"#),
        Ok(Event::None)
    ));
    assert!(matches!(
        channel.receive(
            &json!({"type":"Welcome","hostId":"host-1","protocolVersion":crate::FRAMES_VERSION,"extra":true})
                .to_string()
        ),
        Ok(Event::Welcomed(_))
    ));
    for known in [
        json!({"type":"Heartbeat","sentAt":"2026-11-23T12:00:00Z","extra":true}),
        json!({"type":"ReleasePublished","releaseVersion":"1.0.0","extra":true}),
        json!({"type":"TurnSteer","turnId":"turn-1","steerId":"steer-1","prompt":"use pnpm","extra":true}),
        json!({"type":"Ack","seq":0,"extra":true}),
        json!({"type":"FrameRefused","seq":0,"reason":"FutureFailureReason","extra":true}),
        json!({"type":"FrameRateLimited","seq":1,"reason":"FuturePauseReason","framesPerMinute":60,"retryAfter":"2026-11-23T12:00:00Z","extra":true}),
    ] {
        let future = json!({"type":format!("Future{}", known["type"].as_str().expect("type")),"extra":true});
        assert!(matches!(channel.receive(&future.to_string()), Ok(Event::None)));
        tokio::time::advance(Duration::from_secs(1)).await;
        let event = channel.receive(&known.to_string()).expect("known notification");
        match known["type"].as_str().expect("type") {
            "Heartbeat" => assert!(matches!(event, Event::Heartbeat)),
            "ReleasePublished" => assert!(matches!(event, Event::ReleasePublished)),
            "TurnSteer" => assert!(
                matches!(event, Event::TurnSteer(steer) if steer.turn_id.as_str() == "turn-1" && steer.steer_id.as_str() == "steer-1")
            ),
            "Ack" => assert!(matches!(event, Event::None)),
            "FrameRefused" => {
                assert!(matches!(event, Event::FrameRefused { reason, .. } if reason == "FutureFailureReason"));
            }
            "FrameRateLimited" => assert!(
                matches!(event, Event::FrameRateLimited { reason, frames_per_minute:60, .. } if reason == "FuturePauseReason")
            ),
            _ => panic!("unexpected test notification"),
        }
        assert_eq!(channel.phase(), Phase::Open);
    }
    assert_eq!(*logs.0.lock().expect("logs"), vec![super::UPDATE_REQUIRED; 8]);
}

#[tokio::test(start_paused = true)]
async fn unfamiliar_commands_advance_the_cursor_and_every_known_command_keeps_its_work() {
    use tracing_subscriber::layer::SubscriberExt;
    for known in [
        json!({"type":"TurnWithdrawn","turnId":"turn-1"}),
        json!({"type":"TurnClaimed","turnId":"turn-1"}),
        json!({"type":"TurnCancel","turnId":"turn-1"}),
        json!({"type":"SnapshotRequest","capture":"Work","snapshotId":"snap-1","sessionId":"session-1","boxId":"box-1","turnId":"turn-1","snapshotSeq":1,"storageKey":"snapshots/snap-1","uploadUrl":"https://example.test/upload","uploadExpiresAt":"2026-11-23T12:00:00Z"}),
        json!({"type":"SnapshotChunksHeld","snapshotId":"snap-1","part":1,"held":[]}),
        json!({"type":"SnapshotPackUploads","snapshotId":"snap-1","part":1,"uploads":[],"uploadExpiresAt":"2026-11-23T12:00:00Z"}),
        json!({"type":"RestoreDownloads","turnId":"turn-1","part":1,"packs":[],"downloadExpiresAt":"2026-11-23T12:00:00Z"}),
        json!({"type":"BoxTeardown","sessionId":"session-1","boxId":"box-1"}),
        json!({"type":"BoxDiscard","sessionId":"session-1","boxId":"box-1"}),
        json!({"type":"BoxSuspend","sessionId":"session-1","boxId":"box-1"}),
        json!({"type":"ClaudeSetupBoxCode","claudeSetupId":"setup-1","boxId":"box-1","code":"code","mintBudgetSeconds":60}),
        json!({"type":"ClaudeSetupBoxDiscard","claudeSetupId":"setup-1","boxId":"box-1"}),
    ] {
        let logs = UpdateLogs::default();
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(logs.clone()));
        let disk = Disk::default();
        let mut channel = HostChannel::new(
            empty_state(),
            disk.clone(),
            Recorder::default(),
            "host-1".try_into().expect("host"),
            "1".to_string(),
        );
        channel.phase = Phase::Open;
        let future = json!({"type":"Frame","seq":1,"ack":0,"extra":true,"message":{"type":format!("Future{}",known["type"].as_str().expect("type")),"extra":true}});
        assert!(matches!(channel.receive(&future.to_string()), Ok(Event::None)));
        assert_eq!(channel.state().received.0, 1);
        assert_eq!(disk.0.borrow().as_ref().expect("persisted cursor").received.0, 1);
        tokio::time::advance(Duration::from_secs(1)).await;
        let mut extended = known.clone();
        extended["extra"] = json!(true);
        let frame = json!({"type":"Frame","seq":2,"ack":0,"extra":true,"message":extended});
        let message = match channel.receive(&frame.to_string()).expect("known command") {
            Event::Message(message) => serde_json::to_value(message).expect("message"),
            Event::PackAnswer(answer) => serde_json::to_value(answer).expect("pack answer"),
            _ => panic!("known work is delivered"),
        };
        assert_eq!(message, known);
        assert_eq!(channel.state().received.0, 2);
        assert_eq!(disk.0.borrow().as_ref().expect("persisted cursor").received.0, 2);
        assert_eq!(channel.phase(), Phase::Open);
        assert_eq!(*logs.0.lock().expect("logs"), [super::UPDATE_REQUIRED]);
    }
}

#[tokio::test(start_paused = true)]
async fn unfamiliar_turn_values_are_acked_without_starting_them_and_known_offers_still_arrive() {
    use tracing_subscriber::layer::SubscriberExt;
    let known = json!({
        "type":"TurnOffer","turnId":"turn-1","sessionId":"session-1","boxId":"box-1",
        "repository":"https://example.test/repo.git","harness":"ClaudeCode","harnessVersion":"1","model":"model","prompt":"hello",
        "credential":{"credentialHandoverId":"grant-1","expiresAt":"2026-11-23T12:00:00Z","variables":[],"connectors":[]},
        "lastLineSeq":0,"snapshots":[],"personaFiles":[],"tools":[],"personaId":"persona-1","personaName":"Builder","prebuildLayers":[],
        "image":{"kind":"Full","imageDigest":"b".repeat(64),"kernelDigest":"c".repeat(64),"manifestDigest":"d".repeat(64),"imageUrl":"https://example.test/image","kernelUrl":"https://example.test/kernel","manifestUrl":"https://example.test/manifest","downloadExpiresAt":"2026-11-23T12:00:00Z","fetchSeconds":60},
        "gitAuthorName":"Agent","gitAuthorEmail":"agent@example.test","boxRetention":"Auto","turnSeconds":60,"idleSeconds":60
    });
    for (field, future) in [
        ("type", json!("FutureTurnOffer")),
        ("harness", json!("FutureHarness")),
        ("boxRetention", json!("FutureRetention")),
        ("image", json!({"kind":"FutureImage"})),
    ] {
        let logs = UpdateLogs::default();
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(logs.clone()));
        let mut channel = HostChannel::new(
            empty_state(),
            Disk::default(),
            Recorder::default(),
            "host-1".try_into().expect("host"),
            "1".to_string(),
        );
        channel.phase = Phase::Open;
        let mut unfamiliar = known.clone();
        unfamiliar[field] = future;
        unfamiliar["extra"] = json!(true);
        assert!(matches!(
            channel.receive(&json!({"type":"Frame","seq":1,"ack":0,"message":unfamiliar}).to_string()),
            Ok(Event::None)
        ));
        assert_eq!(channel.state().received.0, 1);
        assert_eq!(channel.offered, []);
        tokio::time::advance(Duration::from_secs(1)).await;
        let mut extended = known.clone();
        extended["extra"] = json!(true);
        assert!(
            matches!(channel.receive(&json!({"type":"Frame","seq":2,"ack":0,"message":extended}).to_string()), Ok(Event::Message(message)) if matches!(*message, ChannelControlMessage::TurnOffer(_)))
        );
        assert_eq!(channel.offered.len(), 1);
        assert_eq!(*logs.0.lock().expect("logs"), [super::UPDATE_REQUIRED]);
    }
}

#[tokio::test(start_paused = true)]
async fn unfamiliar_setup_values_leave_known_setup_work_available() {
    use tracing_subscriber::layer::SubscriberExt;
    let known = json!({
        "type":"ClaudeSetupBoxOffer","claudeSetupId":"setup-1","tenantId":"tenant-1","boxId":"box-1","harness":"ClaudeCode","harnessVersion":"1",
        "urlSeconds":60,"codeSeconds":60,"expiresAt":"2026-11-23T12:00:00Z","tokenUrl":"https://example.test/token","tokenCredential":"c".repeat(43),
        "image":{"kind":"Full","imageDigest":"b".repeat(64),"kernelDigest":"c".repeat(64),"manifestDigest":"d".repeat(64),"imageUrl":"https://example.test/image","kernelUrl":"https://example.test/kernel","manifestUrl":"https://example.test/manifest","downloadExpiresAt":"2026-11-23T12:00:00Z","fetchSeconds":60}
    });
    for (field, future) in [
        ("type", json!("FutureSetupOffer")),
        ("harness", json!("FutureHarness")),
        ("image", json!({"kind":"FutureImage"})),
    ] {
        let logs = UpdateLogs::default();
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(logs.clone()));
        let mut channel = HostChannel::new(
            empty_state(),
            Disk::default(),
            Recorder::default(),
            "host-1".try_into().expect("host"),
            "1".to_string(),
        );
        channel.phase = Phase::Open;
        let mut unfamiliar = known.clone();
        unfamiliar[field] = future;
        unfamiliar["extra"] = json!(true);
        assert!(matches!(
            channel.receive(&json!({"type":"Frame","seq":1,"ack":0,"message":unfamiliar}).to_string()),
            Ok(Event::None)
        ));
        tokio::time::advance(Duration::from_secs(1)).await;
        let mut extended = known.clone();
        extended["extra"] = json!(true);
        assert!(
            matches!(channel.receive(&json!({"type":"Frame","seq":2,"ack":0,"message":extended}).to_string()), Ok(Event::Message(message)) if matches!(*message, ChannelControlMessage::ClaudeSetupBoxOffer(_)))
        );
        assert_eq!(channel.state().received.0, 2);
        assert_eq!(*logs.0.lock().expect("logs"), [super::UPDATE_REQUIRED]);
    }
}

#[test]
fn an_offer_after_negotiating_down_to_48_keeps_the_old_wire_and_advances_the_cursor() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open(&mut channel, &mut wire);
    channel.disconnect();
    open_at(&mut channel, &mut wire, 48);

    let mut older: Value = serde_json::from_str(&offer(1, "original")).expect("offer");
    older["message"]
        .as_object_mut()
        .expect("message object")
        .remove("tools");
    for field in ["personaId", "personaName"] {
        older["message"].as_object_mut().expect("message object").remove(field);
    }
    let frozen: tumpel_protocol::frozen::v48::types::ChannelControlEnvelope =
        serde_json::from_value(older.clone()).expect("the version 48 offer");
    assert_eq!(serde_json::to_value(frozen).expect("old envelope writes"), older);
    let Ok(Event::Message(message)) = channel.receive(&older.to_string()) else {
        panic!("the older offer is delivered");
    };
    let ChannelControlMessage::TurnOffer(accepted) = *message else {
        panic!("the delivered message is a turn offer");
    };
    assert_eq!(
        accepted.tools,
        Vec::<tumpel_protocol::types::ChannelToolDownload>::new()
    );
    assert_eq!(
        (accepted.persona_id.as_str(), accepted.persona_name.as_str()),
        ("unknown", "Unknown")
    );
    assert_eq!(disk.0.borrow().as_ref().expect("state").received.0, 1);
    assert!(matches!(channel.receive(&older.to_string()), Ok(Event::None)));
    assert!(matches!(channel.receive(&frame(2, 0, "snap-2")), Ok(Event::Message(_))));
}

#[test]
fn a_tool_offer_on_49_preserves_the_download_descriptors() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open_at(&mut channel, &mut wire, 49);
    let mut offered: Value = serde_json::from_str(&offer(1, "grant")).expect("offer");
    let tools = json!([{
        "name":"build", "toolVersion":2, "digest":"e".repeat(64), "sizeBytes":32,
        "downloadUrl":"https://r2.example.test/tool", "downloadExpiresAt":"2026-11-14T12:00:00+01:00"
    }]);
    offered["message"]["tools"] = tools.clone();
    let Ok(Event::Message(message)) = channel.receive(&offered.to_string()) else {
        panic!("the tool offer is delivered");
    };
    let ChannelControlMessage::TurnOffer(accepted) = *message else {
        panic!("the delivered message is a turn offer");
    };
    assert_eq!(serde_json::to_value(accepted.tools).expect("tools encode"), tools);
}

#[test]
fn a_persona_file_offered_on_55_is_delivered_as_untyped_bytes_even_with_an_extra_media_type(
) -> Result<(), Box<dyn std::error::Error>> {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open_at(&mut channel, &mut wire, 55);
    let mut offered: Value = serde_json::from_str(&offer(1, "grant"))?;
    let file = |path: &str| {
        json!({
            "path": path, "digest": "e".repeat(64), "sizeBytes": 12,
            "downloadUrl": "https://r2.example.test/file", "downloadExpiresAt": "2026-11-14T12:00:00+01:00"
        })
    };
    offered["message"]["personaFiles"] = json!([file("notes.md"), file("logo.png")]);
    let frozen: tumpel_protocol::frozen::v55::types::ChannelControlEnvelope = serde_json::from_value(offered.clone())?;
    assert_eq!(serde_json::to_value(frozen)?, offered);
    offered["message"]["personaFiles"][1]["mediaType"] = json!("text/plain");
    let Ok(Event::Message(message)) = channel.receive(&offered.to_string()) else {
        return Err("the version 55 offer is delivered".into());
    };
    let ChannelControlMessage::TurnOffer(accepted) = *message else {
        return Err("the delivered message is a turn offer".into());
    };
    let media_types: Vec<&str> = accepted
        .persona_files
        .iter()
        .map(|file| file.media_type.as_str())
        .collect();
    assert_eq!(media_types, ["application/octet-stream", "application/octet-stream"]);
    Ok(())
}

#[test]
fn suspended_disk_mib_is_sent_on_channel_52_and_left_out_below_it() {
    let sent_at = chrono::DateTime::parse_from_rfc3339("2026-11-18T10:00:00+01:00").expect("time");
    let usage_with = |suspended: i64| {
        let mut usage = usage();
        usage.host.suspended_disk_mib = Some(suspended);
        usage
    };
    let hello_usage = |offering: u16, suspended: i64| {
        let disk = Disk::default();
        let mut channel = channel(&disk, &Recorder::default());
        channel.hello_version = offering;
        let mut wire = Wire::default();
        channel.connect();
        let challenge = json!({"type": "Challenge", "nonce": NONCE}).to_string();
        let Ok(Event::Challenged(nonce)) = channel.receive(&challenge) else {
            panic!("the challenge asks for a Hello");
        };
        channel
            .hello(&nonce, capacity(), usage_with(suspended), Vec::new(), &mut wire)
            .expect("hello");
        wire.sent()[0]["usage"].clone()
    };
    let heartbeat_usage = |version: u16, suspended: i64| {
        let disk = Disk::default();
        let mut channel = channel(&disk, &Recorder::default());
        channel.hello_version = version;
        let mut wire = Wire::default();
        open_at(&mut channel, &mut wire, version);
        wire.sent();
        channel
            .heartbeat(
                sent_at,
                usage_with(suspended),
                HeldIds::default(),
                Health {
                    reported: HostReportedHealth::Healthy,
                    detail: None,
                },
                no_points,
                &mut wire,
            )
            .expect("heartbeat");
        wire.sent()[0]["usage"].clone()
    };

    let hello_52 = hello_usage(52, 4096);
    assert_eq!(hello_52["diskHeldMib"], json!(2000));
    assert_eq!(hello_52["suspendedDiskMib"], json!(4096));
    assert_eq!(hello_usage(52, 0)["suspendedDiskMib"], json!(0));

    let beat_52 = heartbeat_usage(52, 4096);
    assert_eq!(beat_52["diskHeldMib"], json!(2000));
    assert_eq!(beat_52["suspendedDiskMib"], json!(4096));
    assert_eq!(heartbeat_usage(52, 0)["suspendedDiskMib"], json!(0));

    for older in [51, 50, 43] {
        let hello = hello_usage(older, 4096);
        assert!(
            hello.get("suspendedDiskMib").is_none(),
            "Hello on channel {older} leaves out suspendedDiskMib"
        );
        assert_eq!(
            hello["diskHeldMib"],
            json!(6096),
            "Hello on channel {older} folds suspendedDiskMib into diskHeldMib"
        );
        let beat = heartbeat_usage(older, 4096);
        assert!(
            beat.get("suspendedDiskMib").is_none(),
            "Heartbeat on channel {older} leaves out suspendedDiskMib"
        );
        assert_eq!(
            beat["diskHeldMib"],
            json!(6096),
            "Heartbeat on channel {older} folds suspendedDiskMib into diskHeldMib"
        );
    }

    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    channel.hello_version = 52;
    let mut wire = Wire::default();
    open_at(&mut channel, &mut wire, 51);
    wire.sent();
    channel
        .heartbeat(
            sent_at,
            usage_with(4096),
            HeldIds::default(),
            Health {
                reported: HostReportedHealth::Healthy,
                detail: None,
            },
            no_points,
            &mut wire,
        )
        .expect("heartbeat on negotiated 51");
    let negotiated_beat = &wire.sent()[0]["usage"];
    assert!(
        negotiated_beat.get("suspendedDiskMib").is_none(),
        "a channel that offered 52 and negotiated 51 omits suspendedDiskMib on Heartbeat"
    );
    assert_eq!(negotiated_beat["diskHeldMib"], json!(6096));
}

#[test]
fn an_offer_on_58_without_retention_or_idle_seconds_is_delivered() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open_at(&mut channel, &mut wire, 58);

    let mut offered: Value = serde_json::from_str(&offer(1, "original")).expect("offer");
    offered["message"]["prebuildLayers"] = json!([]);
    for field in ["boxRetention", "idleSeconds"] {
        offered["message"]
            .as_object_mut()
            .expect("message object")
            .remove(field);
    }
    let Ok(Event::Message(message)) = channel.receive(&offered.to_string()) else {
        panic!("the channel 58 offer is delivered");
    };
    let ChannelControlMessage::TurnOffer(accepted) = *message else {
        panic!("the delivered message is a turn offer");
    };
    assert_eq!((accepted.box_retention, accepted.idle_seconds), (None, None));
    assert_eq!(disk.0.borrow().as_ref().expect("state").received.0, 1);
}

#[test]
fn an_offer_on_57_without_retention_or_idle_seconds_closes_the_channel_and_keeps_the_cursor() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    open_at(&mut channel, &mut wire, 57);

    for field in ["boxRetention", "idleSeconds"] {
        let mut offered: Value = serde_json::from_str(&offer(1, "original")).expect("offer");
        offered["message"]["prebuildLayers"] = json!([]);
        offered["message"]
            .as_object_mut()
            .expect("message object")
            .remove(field);
        assert!(matches!(
            channel.receive(&offered.to_string()),
            Err(ChannelError::Protocol(reason)) if reason.contains("lacks boxRetention or idleSeconds")
        ));
        assert_eq!(channel.phase(), Phase::Closed);
        assert_eq!(disk.0.borrow().as_ref().map_or(0, |state| state.received.0), 0);
        open_at(&mut channel, &mut wire, 57);
    }
}

#[test]
fn a_welcome_hold_without_idle_seconds_is_refused_on_57_and_accepted_on_58() {
    let disk = Disk::default();
    let mut channel = channel(&disk, &Recorder::default());
    let mut wire = Wire::default();
    let welcome_at = |version: u16| {
        json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": version, "holds": [
            {"sessionId": "session-1", "boxId": "box-1", "boxRetention": "Warm", "snapshotCurrent": true}
        ]})
    };

    assert!(matches!(
        welcome(&mut channel, &mut wire, &welcome_at(57)),
        Err(ChannelError::Protocol(reason)) if reason.contains("lacks boxRetention or idleSeconds")
    ));
    assert_eq!(channel.phase(), Phase::Closed);
    assert!(matches!(
        welcome(&mut channel, &mut wire, &welcome_at(58)),
        Ok(Event::Welcomed(Some(holds))) if holds.len() == 1
    ));
}

fn ready(prompts: usize) -> ChannelHostMessage {
    let waiting: Vec<Value> = (1..=prompts)
        .map(|number| json!({"turnId": format!("turn-{number}"), "prompt": "one"}))
        .collect();
    serde_json::from_value(json!({"type": "TurnReady", "sessionId": "session-1", "waiting": waiting}))
        .expect("a TurnReady")
}

fn ack_all(channel: &mut HostChannel<Disk, Recorder>, wire: &mut Wire) -> usize {
    let sent = sent_frames(wire);
    if let Some((seq, _)) = sent.last() {
        let ack = json!({"type": "Ack", "seq": seq});
        channel.receive(&ack.to_string()).expect("ack");
    }
    sent.len()
}

fn ask(channel: &mut HostChannel<Disk, Recorder>, wire: &mut Wire, times: usize) -> usize {
    (0..times)
        .map(|_| {
            channel.send(ready(1), wire).expect("send");
            ack_all(channel, wire)
        })
        .sum()
}

fn unanswered(channel: &HostChannel<Disk, Recorder>) -> Option<&str> {
    channel.unanswered().map(EntityId::as_str)
}

#[test]
fn ten_questions_without_an_answer_name_the_turn_until_the_next_connection() {
    let mut channel = channel(&Disk::default(), &Recorder::default());
    let mut wire = Wire::default();
    open_at(&mut channel, &mut wire, 64);

    assert_eq!(ask(&mut channel, &mut wire, 10), 10);
    assert_eq!(unanswered(&channel), None);
    channel.send(ready(1), &mut wire).expect("send");
    assert_eq!(sent_frames(&mut wire), Vec::<(i64, Value)>::new());
    assert_eq!(unanswered(&channel), Some("turn-1"));

    channel.disconnect();
    open_at(&mut channel, &mut wire, 64);
    assert_eq!(unanswered(&channel), None);
    channel.send(ready(1), &mut wire).expect("send");
    sent_frames(&mut wire);
    channel.disconnect();
    open_at(&mut channel, &mut wire, 64);
    assert_eq!(
        ack_all(&mut channel, &mut wire),
        1,
        "the unacked question goes out again"
    );
    assert_eq!(ask(&mut channel, &mut wire, 10), 9, "it counts on the new connection");
    assert_eq!(unanswered(&channel), Some("turn-1"));
}

#[test]
fn questions_held_back_by_the_rate_limit_go_out_as_the_latest_one() {
    let mut channel = channel(&Disk::default(), &Recorder::default());
    let mut wire = Wire::default();
    open_at(&mut channel, &mut wire, 64);
    channel.send(ready(1), &mut wire).expect("send");
    let [(seq, _)] = sent_frames(&mut wire).try_into().expect("one question goes out");
    let limited = json!({"type": "FrameRateLimited", "seq": seq, "reason": "host host-1 sent more than 600 frames a minute", "framesPerMinute": 600, "retryAfter": "2026-11-21T11:01:00Z"});
    channel.receive(&limited.to_string()).expect("the limit");
    for prompts in 2..=20 {
        channel.send(ready(prompts), &mut wire).expect("send");
    }

    channel.release(usize::MAX, &mut wire).expect("release");

    let [(seq, question)] = sent_frames(&mut wire).try_into().expect("one question goes out");
    assert_eq!(question["waiting"].as_array().map(Vec::len), Some(20));
    let ack = json!({"type": "Ack", "seq": seq});
    channel.receive(&ack.to_string()).expect("ack");
    assert_eq!(ask(&mut channel, &mut wire, 9), 9);
    assert_eq!(unanswered(&channel), None);
}

#[test]
fn an_answer_takes_the_signal_back_and_starts_the_count_over() {
    let mut channel = channel(&Disk::default(), &Recorder::default());
    let mut wire = Wire::default();
    open_at(&mut channel, &mut wire, 64);
    assert_eq!(ask(&mut channel, &mut wire, 11), 10);
    assert_eq!(unanswered(&channel), Some("turn-1"));

    let answer =
        json!({"type": "Frame", "seq": 1, "ack": 10, "message": {"type": "TurnNotWanted", "turnIds": ["turn-1"]}});
    channel.receive(&answer.to_string()).expect("the answer");

    assert_eq!(unanswered(&channel), None);
    assert_eq!(ask(&mut channel, &mut wire, 10), 10);
    assert_eq!(unanswered(&channel), None);
}
