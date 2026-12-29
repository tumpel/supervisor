use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroU32;
use std::time::Duration;

use chrono::Utc;
use serde::Deserialize;
use serde_json::Value;
use tumpel_protocol::types::{
    ChannelControlMessage, ChannelHostMessage, ChannelRestoreChunks, ChannelSnapshotDone, ChannelSnapshotDoneType,
    ChannelSnapshotFailed, ChannelSnapshotFailedType, ChannelTurnFailed, ChannelTurnFailedType, ChannelTurnGo,
    ChannelTurnLines, Detail, EntityId, HostDiskRoom, HostReportedHealth, HostUsage, Sequence, SupervisorChannelState,
    TurnFailureReason,
};

mod requests;

pub use requests::{known, request_bytes, Messages, SignedRequest};

pub const HEARTBEAT_DEADLINE: Duration = Duration::from_secs(30);
pub const FIRST_BACKOFF: Duration = Duration::from_secs(1);
pub const LAST_BACKOFF: Duration = Duration::from_secs(30);
pub const TURN_LINES_MAX_LINES: usize = 200;
pub const TURN_LINES_MAX_BYTES: usize = 256_000;
pub const TURN_LINES_WAIT: Duration = Duration::from_secs(2);

pub const UPDATE_REQUIRED: &str =
    "the control plane sent something this supervisor doesn't recognise; update the supervisor";

pub fn update_required() {
    if tracing::dispatcher::has_been_set() {
        tracing::warn!(target: "tumpel::compatibility", "{UPDATE_REQUIRED}");
        return;
    }
    eprintln!("{UPDATE_REQUIRED}");
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct HeldIds {
    pub session_ids: Vec<EntityId>,
    pub claude_setup_ids: Vec<EntityId>,
    pub turn_ids: Vec<EntityId>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Health {
    pub reported: HostReportedHealth,
    pub detail: Option<Detail>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Usage {
    pub host: HostUsage,
    pub disk: HostDiskRoom,
}

fn batch_bytes(lines: &[Value]) -> usize {
    lines.iter().filter_map(Value::as_str).map(str::len).sum()
}

fn batch_full(batch: &Value) -> bool {
    batch
        .get("lines")
        .and_then(Value::as_array)
        .is_some_and(|lines| lines.len() >= TURN_LINES_MAX_LINES || batch_bytes(lines) >= TURN_LINES_MAX_BYTES)
}

fn append_lines(batch: &mut Value, added: &ChannelTurnLines) -> bool {
    if !is_turn_lines(batch) || batch.get("turnId").and_then(Value::as_str) != Some(added.turn_id.as_str()) {
        return false;
    }
    let Some(first) = batch.get("firstLineSeq").and_then(Value::as_u64) else {
        return false;
    };
    let Some(lines) = batch.get_mut("lines").and_then(Value::as_array_mut) else {
        return false;
    };
    let next = u64::try_from(lines.len()).map_or(u64::MAX, |count| first.saturating_add(count));
    let bytes: usize = added.lines.iter().map(|line| line.len()).sum();
    if next != added.first_line_seq.get()
        || lines.len() + added.lines.len() > TURN_LINES_MAX_LINES
        || batch_bytes(lines) + bytes > TURN_LINES_MAX_BYTES
    {
        return false;
    }
    lines.extend(added.lines.iter().map(|line| Value::String(line.to_string())));
    true
}

fn snapshot_id(message: &Value) -> Option<EntityId> {
    let snapshot_id = message.get("snapshotId").and_then(Value::as_str)?;
    EntityId::try_from(snapshot_id.to_string()).ok()
}

fn snapshot_failed(message: &Value, detail: &str) -> Result<ChannelHostMessage, ChannelError> {
    let failed = serde_json::json!({
        "type": "SnapshotFailed",
        "snapshotId": message.get("snapshotId").cloned().unwrap_or(Value::Null),
        "reason": "NotAnswered",
        "failedAt": Utc::now().fixed_offset(),
        "detail": detail,
    });
    let failed: ChannelSnapshotFailed =
        serde_json::from_value(failed).map_err(|error| protocol(format!("building a SnapshotFailed: {error}")))?;
    Ok(failed.into())
}

fn understood(message: &ChannelControlMessage) -> bool {
    use tumpel_protocol::types::{BoxRetention, ChannelBootImage, ClaudeSetupHarness, Harness};
    match message {
        ChannelControlMessage::Unrecognised(_) => false,
        ChannelControlMessage::TurnGo(ChannelTurnGo { offer, .. }) => {
            !matches!(offer.harness, Harness::Unrecognised(_))
                && !matches!(offer.box_retention, Some(BoxRetention::Unrecognised(_)))
                && !matches!(offer.image, ChannelBootImage::Unrecognised(_))
        }
        ChannelControlMessage::ClaudeSetupBoxOffer(offer) => {
            !matches!(offer.harness, Some(ClaudeSetupHarness::Unrecognised(_)))
                && !matches!(offer.image, ChannelBootImage::Unrecognised(_))
        }
        _ => true,
    }
}

fn is_turn_lines(message: &Value) -> bool {
    message.get("type").and_then(Value::as_str) == Some("TurnLines")
}

fn to_value(message: &ChannelHostMessage) -> Result<Value, ChannelError> {
    serde_json::to_value(message).map_err(|error| protocol(format!("encoding a message: {error}")))
}

#[must_use]
pub fn empty_state() -> SupervisorChannelState {
    SupervisorChannelState {
        received: Sequence(0),
        sent: Sequence(0),
        unacked: Vec::new(),
    }
}

#[derive(Debug)]
pub enum ChannelError {
    Protocol(String),
    Store(String),
}

impl fmt::Display for ChannelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(reason) => write!(f, "channel protocol error: {reason}"),
            Self::Store(reason) => write!(f, "saving the channel state failed: {reason}"),
        }
    }
}

impl std::error::Error for ChannelError {}

pub trait Signer {
    fn sign(&self, bytes: &[u8]) -> String;
}

pub struct Backoff {
    wait: Duration,
}

impl Default for Backoff {
    fn default() -> Self {
        Self { wait: FIRST_BACKOFF }
    }
}

impl Backoff {
    pub fn next(&mut self, progressed: bool, jitter: u16) -> Duration {
        if progressed {
            self.wait = FIRST_BACKOFF;
        }
        let half = self.wait / 2;
        let wait = half + half.mul_f64(f64::from(jitter) / f64::from(u16::MAX));
        self.wait = (self.wait * 2).min(LAST_BACKOFF);
        wait
    }
}

pub const CHANNEL_VERSION: u16 = 65;
pub const GUEST_PROTOCOL_VERSION: u16 = 24;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotAnswer {
    Done,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Key {
    pub turn_id: EntityId,
    pub part: NonZeroU32,
}

impl fmt::Display for Key {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(out, "RestoreChunks part {} of turn {}", self.part, *self.turn_id)
    }
}

pub struct HostChannel<K: Signer> {
    messages: Messages,
    signer: K,
    supervisor_version: String,
    accepted: Vec<EntityId>,
    failed: Vec<EntityId>,
    sessions: HashMap<String, String>,
}

fn snapshot_done(message: &Value) -> Option<EntityId> {
    ChannelSnapshotDone::deserialize(message)
        .ok()
        .filter(|done| done.type_ == ChannelSnapshotDoneType::SnapshotDone)
        .map(|done| done.snapshot_id)
}

fn protocol(reason: impl Into<String>) -> ChannelError {
    ChannelError::Protocol(reason.into())
}

impl<K: Signer> HostChannel<K> {
    pub fn new(messages: Messages, signer: K, supervisor_version: String) -> Self {
        Self {
            messages,
            signer,
            supervisor_version,
            accepted: Vec::new(),
            failed: Vec::new(),
            sessions: HashMap::new(),
        }
    }

    pub fn take_accepted(&mut self) -> Vec<EntityId> {
        std::mem::take(&mut self.accepted)
    }

    pub fn take_failed(&mut self) -> Vec<EntityId> {
        std::mem::take(&mut self.failed)
    }

    pub fn waiting(&self) -> impl Iterator<Item = &Value> {
        self.messages.waiting()
    }

    fn waiting_turns(&self) -> Vec<EntityId> {
        self.waiting()
            .filter_map(|message| message.get("turnId").and_then(Value::as_str))
            .filter_map(|turn_id| EntityId::try_from(turn_id).ok())
            .collect()
    }

    #[must_use]
    pub fn answered(&self, snapshot_id: &EntityId) -> Option<SnapshotAnswer> {
        self.waiting().find_map(|message| {
            if snapshot_done(message).as_ref() == Some(snapshot_id) {
                return Some(SnapshotAnswer::Done);
            }
            ChannelSnapshotFailed::deserialize(message)
                .ok()
                .filter(|failed| {
                    failed.type_ == ChannelSnapshotFailedType::SnapshotFailed && failed.snapshot_id == *snapshot_id
                })
                .map(|_| SnapshotAnswer::Failed)
        })
    }

    fn held_turns(&self, mut held: Vec<EntityId>) -> Vec<EntityId> {
        for turn_id in self.waiting_turns() {
            if !held.contains(&turn_id) {
                held.push(turn_id);
            }
        }
        held
    }

    fn dropped(&mut self, message: &Value, reason: &str) -> Result<Option<Key>, ChannelError> {
        match message["type"].as_str() {
            Some("SnapshotDone") => {
                self.send(&snapshot_failed(message, reason)?)?;
                self.failed.extend(snapshot_id(message));
                Ok(None)
            }
            Some("RestoreChunks") => {
                let asked = ChannelRestoreChunks::deserialize(message)
                    .map_err(|error| protocol(format!("reading a refused RestoreChunks: {error}")))?;
                let failed = ChannelTurnFailed {
                    credential_file: None,
                    detail: reason
                        .try_into()
                        .map_err(|error| protocol(format!("reporting a refused RestoreChunks: {error}")))?,
                    failed_at: Utc::now().fixed_offset(),
                    reason: TurnFailureReason::SnapshotUnreadable,
                    resets_at: None,
                    turn_id: asked.turn_id.clone(),
                    type_: ChannelTurnFailedType::TurnFailed,
                };
                self.send(&failed.into())?;
                Ok(Some(Key {
                    turn_id: asked.turn_id,
                    part: asked.part,
                }))
            }
            _ => Ok(None),
        }
    }
}
