use std::collections::HashMap;
use std::fmt;
use std::num::{NonZeroU32, NonZeroU64};
use std::time::{Duration, Instant};

use chrono::{DateTime, FixedOffset, Utc};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tumpel_protocol::frozen::{v43, v56};
use tumpel_protocol::types::{
    ChannelBoxHold, ChannelControlEnvelope, ChannelControlFrame, ChannelControlMessage, ChannelFrameRateLimited,
    ChannelHello, ChannelHelloType, ChannelHostEnvelope, ChannelHostHeartbeat, ChannelHostHeartbeatType,
    ChannelHostMessage, ChannelOrder, ChannelProtocol, ChannelSnapshotDone, ChannelSnapshotDoneType,
    ChannelSnapshotFailed, ChannelSnapshotFailedType, ChannelStoredHostFrame, ChannelStoredHostFrameType,
    ChannelTurnFailed, ChannelTurnFailedType, ChannelTurnLines, ChannelTurnOffer, ChannelTurnSteer, ChannelWelcome,
    Detail, EntityId, GuestProtocol, GuestProtocolRange, HostDiskRoom, HostReportedHealth, HostUsage, MetricBatch,
    Sequence, SupervisorChannelState, TurnFailureReason,
};

mod requests;

pub use requests::{known, request_bytes, Messages, SignedRequest};

pub const HEARTBEAT_DEADLINE: Duration = Duration::from_secs(30);
pub const FIRST_BACKOFF: Duration = Duration::from_secs(1);
pub const LAST_BACKOFF: Duration = Duration::from_secs(30);
pub const RATE_WINDOW: Duration = Duration::from_secs(60);
const ASSUMED_FRAMES_PER_MINUTE: u32 = 600;
pub const TURN_LINES_MAX_LINES: usize = 200;
pub const TURN_LINES_MAX_BYTES: usize = 256_000;
pub const TURN_LINES_WAIT: Duration = Duration::from_secs(2);
pub const STORE_FAILED_CLOSES: u32 = 10;
pub const UNANSWERED_QUESTIONS: u32 = 10;

pub const UPDATE_REQUIRED: &str =
    "the control plane sent something this supervisor doesn't recognise; update the supervisor";

pub fn update_required() {
    if tracing::dispatcher::has_been_set() {
        tracing::warn!(target: "tumpel::compatibility", "{UPDATE_REQUIRED}");
        return;
    }
    eprintln!("{UPDATE_REQUIRED}");
}

const DISK_ROOM_PROTOCOL: u16 = 44;
const SUSPENDED_DISK_PROTOCOL: u16 = 52;

const HELLO_CONTEXT: &[u8] = b"tumpel-channel-hello-v1";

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

/// # Errors
/// Fails when channel.json names a seq below zero.
pub fn resend_from(state: &SupervisorChannelState) -> Result<NonZeroU64, ChannelError> {
    let next = state.unacked.first().map_or(state.sent.0 + 1, |first| first.seq.0);
    u64::try_from(next)
        .ok()
        .and_then(NonZeroU64::new)
        .ok_or_else(|| ChannelError::Store(format!("channel.json resends from seq {next}, below 1")))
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
    let offer_understood = |offer: &ChannelTurnOffer| {
        !matches!(offer.harness, Harness::Unrecognised(_))
            && !matches!(offer.box_retention, Some(BoxRetention::Unrecognised(_)))
            && !matches!(offer.image, ChannelBootImage::Unrecognised(_))
    };
    match message {
        ChannelControlMessage::Unrecognised(_) => false,
        ChannelControlMessage::TurnOffer(offer) => offer_understood(offer),
        ChannelControlMessage::TurnGo(go) => offer_understood(&go.offer),
        ChannelControlMessage::ClaudeSetupBoxOffer(offer) => {
            !matches!(offer.harness, Some(ClaudeSetupHarness::Unrecognised(_)))
                && !matches!(offer.image, ChannelBootImage::Unrecognised(_))
        }
        _ => true,
    }
}

fn pack_answer(message: &ChannelControlMessage) -> Option<v56::types::ChannelControlMessage> {
    use v56::types::ChannelControlMessage as Old;
    let ChannelControlMessage::Unrecognised(message) = message else {
        return None;
    };
    match Old::deserialize(message) {
        Ok(
            answer @ (Old::SnapshotChunkCheckHeld(_)
            | Old::SnapshotChunksHeld(_)
            | Old::SnapshotIndexUpload(_)
            | Old::SnapshotPackUploads(_)),
        ) => Some(answer),
        _ => None,
    }
}

fn is_turn_lines(message: &Value) -> bool {
    message.get("type").and_then(Value::as_str) == Some("TurnLines")
}

fn question(message: &Value) -> Option<EntityId> {
    if message["type"] != "TurnReady" {
        return None;
    }
    message["waiting"][0]["turnId"].as_str()?.try_into().ok()
}

fn to_value(message: &ChannelHostMessage) -> Result<Value, ChannelError> {
    serde_json::to_value(message).map_err(|error| protocol(format!("encoding a message for channel.json: {error}")))
}

#[must_use]
pub fn hello_bytes(nonce: &str, host_id: &str) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(HELLO_CONTEXT.len() + nonce.len() + host_id.len() + 2);
    bytes.extend_from_slice(HELLO_CONTEXT);
    bytes.push(0);
    bytes.extend_from_slice(nonce.as_bytes());
    bytes.push(0);
    bytes.extend_from_slice(host_id.as_bytes());
    bytes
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
    Port(String),
    Store(String),
}

impl fmt::Display for ChannelError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Protocol(reason) => write!(f, "channel protocol error: {reason}"),
            Self::Port(reason) => write!(f, "sending on the channel failed: {reason}"),
            Self::Store(reason) => write!(f, "saving the channel state failed: {reason}"),
        }
    }
}

impl std::error::Error for ChannelError {}

pub trait Port {
    /// # Errors
    /// Fails when the transport cannot take the message.
    fn send(&mut self, text: String) -> Result<(), ChannelError>;
}

pub trait Store {
    /// # Errors
    /// Fails when the state cannot be written durably.
    fn save(&mut self, state: &SupervisorChannelState) -> Result<(), ChannelError>;
}

pub trait Signer {
    fn sign(&self, bytes: &[u8]) -> String;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Phase {
    AwaitingChallenge,
    AwaitingHello,
    AwaitingWelcome,
    Open,
    Closed,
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

#[derive(Default)]
pub struct RateLimit {
    paused_until: Option<DateTime<Utc>>,
    last_limited: Option<DateTime<Utc>>,
    frames_per_minute: u32,
}

#[derive(Debug, Eq, PartialEq)]
pub enum RateBackoff {
    Until(DateTime<Utc>),
    Paused,
}

impl RateLimit {
    pub fn limited(
        &mut self,
        now: DateTime<Utc>,
        retry_after: DateTime<Utc>,
        frames_per_minute: u32,
        jitter: u16,
    ) -> RateBackoff {
        self.last_limited = Some(now);
        self.frames_per_minute = frames_per_minute;
        let current = self.paused_until.filter(|_| self.paused(now));
        if current.is_some_and(|until| until >= retry_after) {
            return RateBackoff::Paused;
        }
        let wait = (retry_after - now).to_std().unwrap_or_default().max(FIRST_BACKOFF);
        let jittered = wait + (wait / 2).mul_f64(f64::from(jitter) / f64::from(u16::MAX));
        let until = now + chrono::Duration::from_std(jittered).unwrap_or(chrono::Duration::MAX);
        let until = current.map_or(until, |current| current.max(until));
        self.paused_until = Some(until);
        RateBackoff::Until(until)
    }

    #[must_use]
    pub fn paused(&self, now: DateTime<Utc>) -> bool {
        self.paused_until.is_some_and(|until| now < until)
    }

    #[must_use]
    pub fn release_budget(&self, tick: Duration) -> usize {
        let limit = if self.frames_per_minute == 0 {
            ASSUMED_FRAMES_PER_MINUTE
        } else {
            self.frames_per_minute
        };
        let per_tick = u128::from(limit / 2) * tick.as_millis() / RATE_WINDOW.as_millis();
        usize::try_from(per_tick).unwrap_or(usize::MAX).max(1)
    }

    #[must_use]
    pub fn health(&self, now: DateTime<Utc>) -> HostReportedHealth {
        let window = chrono::Duration::from_std(RATE_WINDOW).unwrap_or(chrono::Duration::MAX);
        let recent = self.last_limited.is_some_and(|at| now < at + window);
        if recent || self.paused(now) {
            return HostReportedHealth::RateLimited;
        }
        HostReportedHealth::Healthy
    }
}

pub const CHANNEL_VERSION: u16 = 65;
pub const FRAMES_VERSION: u16 = 64;
pub const GUEST_PROTOCOL_VERSION: u16 = 24;
const TOOL_OFFER_PROTOCOL: u16 = 49;
const DETERIORATED_PROTOCOL: u16 = 50;
const NOT_STOPPED_PROTOCOL: u16 = 54;
const PERSONA_PROTOCOL: u16 = 55;
const PERSONA_FILE_MEDIA_PROTOCOL: u16 = 56;
const SNAPSHOT_CAPTURE_PROTOCOL: u16 = 57;
const LIFECYCLE_PROTOCOL: u16 = 58;
const UNKNOWN_PERSONA_ID: &str = "unknown";
const UNKNOWN_PERSONA_NAME: &str = "Unknown";
const UNTYPED_PERSONA_FILE_MEDIA_TYPE: &str = "application/octet-stream";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnapshotAnswer {
    Done,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Ask {
    SnapshotChunkCheck,
    SnapshotPacks,
    RestoreChunks,
    TurnClaim,
    SnapshotIndexAsk,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Key {
    pub ask: Ask,
    pub id: EntityId,
    pub part: NonZeroU32,
}

impl Key {
    fn check(message: &Value) -> Option<Self> {
        Some(Self {
            ask: Ask::SnapshotChunkCheck,
            id: message["snapshotId"].as_str()?.try_into().ok()?,
            part: serde_json::from_value(message["check"].clone()).ok()?,
        })
    }

    fn packs(message: &Value) -> Option<Self> {
        Some(Self {
            ask: Ask::SnapshotPacks,
            id: message["snapshotId"].as_str()?.try_into().ok()?,
            part: serde_json::from_value(message["part"].clone()).ok()?,
        })
    }

    fn restore(message: &Value) -> Option<Self> {
        Some(Self {
            ask: Ask::RestoreChunks,
            id: message["turnId"].as_str()?.try_into().ok()?,
            part: serde_json::from_value(message["part"].clone()).ok()?,
        })
    }

    #[must_use]
    pub fn index(snapshot_id: &EntityId) -> Self {
        Self {
            ask: Ask::SnapshotIndexAsk,
            id: snapshot_id.clone(),
            part: NonZeroU32::MIN,
        }
    }

    #[must_use]
    pub fn claim(turn_id: &EntityId) -> Self {
        Self {
            ask: Ask::TurnClaim,
            id: turn_id.clone(),
            part: NonZeroU32::MIN,
        }
    }
}

impl fmt::Display for Key {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        let id = &*self.id;
        let part = self.part;
        match self.ask {
            Ask::SnapshotChunkCheck => write!(out, "SnapshotChunkCheck {part} of snapshot {id}"),
            Ask::SnapshotPacks => write!(out, "SnapshotPacks part {part} of snapshot {id}"),
            Ask::RestoreChunks => write!(out, "RestoreChunks part {part} of turn {id}"),
            Ask::TurnClaim => write!(out, "the TurnClaim of turn {id}"),
            Ask::SnapshotIndexAsk => write!(out, "the SnapshotIndexAsk of snapshot {id}"),
        }
    }
}

#[derive(Debug)]
pub enum Event {
    None,
    Challenged(String),
    Welcomed(Option<Vec<ChannelBoxHold>>),
    Heartbeat,
    ReleasePublished,
    TurnSteer(ChannelTurnSteer),
    Order(Box<ChannelOrder>),
    FrameRefused {
        seq: i64,
        reason: String,
        key: Option<Key>,
    },
    FrameRateLimited {
        seq: i64,
        reason: String,
        frames_per_minute: u32,
        retry_after: DateTime<Utc>,
    },
    Message(Box<ChannelControlMessage>),
    PackAnswer(Box<v56::types::ChannelControlMessage>),
}

pub struct HostChannel<S: Store, K: Signer> {
    state: SupervisorChannelState,
    store: S,
    signer: K,
    host_id: EntityId,
    supervisor_version: String,
    phase: Phase,
    progressed: bool,
    withheld: Option<i64>,
    offered: Vec<EntityId>,
    hello_version: u16,
    offering: u16,
    version: u16,
    sealed: i64,
    batch_started: Option<Instant>,
    accepted: Vec<EntityId>,
    failed: Vec<EntityId>,
    unstored: Option<(Sequence, u32)>,
    messages: Option<Messages>,
    sessions: HashMap<String, String>,
    questions: HashMap<EntityId, u32>,
}

fn snapshot_done(message: &Value) -> Option<EntityId> {
    if let Ok(done) = ChannelSnapshotDone::deserialize(message) {
        return (done.type_ == ChannelSnapshotDoneType::SnapshotDone).then_some(done.snapshot_id);
    }
    v56::types::ChannelSnapshotDone::deserialize(message)
        .ok()
        .and_then(|done| EntityId::try_from(done.snapshot_id.to_string()).ok())
}

fn encode(report: &impl Serialize, kind: &str) -> Result<String, ChannelError> {
    serde_json::to_string(report).map_err(|error| protocol(format!("encoding a {kind}: {error}")))
}

fn usage_for(mut usage: HostUsage, version: u16) -> HostUsage {
    if version < SUSPENDED_DISK_PROTOCOL {
        if let Some(suspended) = usage.suspended_disk_mib.take() {
            usage.disk_held_mib = usage.disk_held_mib.saturating_add(suspended);
        }
    }
    usage
}

fn encode_spoken<Older: Serialize + DeserializeOwned>(
    report: &impl Serialize,
    kind: &str,
    version: u16,
) -> Result<String, ChannelError> {
    if version >= DISK_ROOM_PROTOCOL {
        return encode(report, kind);
    }
    let older: Older = serde_json::to_value(report)
        .and_then(serde_json::from_value)
        .map_err(|error| protocol(format!("shaping a {kind} for protocol {version}: {error}")))?;
    encode(&older, kind)
}

fn protocol(reason: impl Into<String>) -> ChannelError {
    ChannelError::Protocol(reason.into())
}

impl<S: Store, K: Signer> HostChannel<S, K> {
    pub fn new(
        state: SupervisorChannelState,
        store: S,
        signer: K,
        host_id: EntityId,
        supervisor_version: String,
    ) -> Self {
        let sealed = state.sent.0;
        Self {
            state,
            store,
            signer,
            host_id,
            supervisor_version,
            phase: Phase::Closed,
            progressed: false,
            withheld: None,
            accepted: Vec::new(),
            failed: Vec::new(),
            offered: Vec::new(),
            hello_version: FRAMES_VERSION,
            offering: FRAMES_VERSION,
            version: FRAMES_VERSION,
            sealed,
            batch_started: None,
            unstored: None,
            messages: None,
            sessions: HashMap::new(),
            questions: HashMap::new(),
        }
    }

    #[must_use]
    pub fn phase(&self) -> Phase {
        self.phase
    }

    #[must_use]
    pub fn state(&self) -> &SupervisorChannelState {
        &self.state
    }

    #[must_use]
    pub fn progressed(&self) -> bool {
        self.progressed
    }

    pub fn connect(&mut self) {
        self.phase = Phase::AwaitingChallenge;
        self.progressed = false;
        let resent = self.state.unacked.iter().filter_map(|frame| question(&frame.message));
        self.questions = resent.map(|turn_id| (turn_id, 1)).collect();
    }

    pub fn disconnect(&mut self) {
        self.phase = Phase::Closed;
    }

    #[must_use]
    pub fn version(&self) -> u16 {
        self.version
    }

    pub fn step_down(&mut self) -> Option<u16> {
        if self.offering <= ChannelProtocol::OLDEST {
            return None;
        }
        self.hello_version = self.offering - 1;
        Some(self.hello_version)
    }

    pub fn step_up(&mut self) {
        self.hello_version = FRAMES_VERSION;
    }

    pub fn take_accepted(&mut self) -> Vec<EntityId> {
        std::mem::take(&mut self.accepted)
    }

    pub fn take_failed(&mut self) -> Vec<EntityId> {
        std::mem::take(&mut self.failed)
    }

    /// # Errors
    /// Fails when the state cannot be saved.
    pub fn save(&mut self) -> Result<(), ChannelError> {
        self.store.save(&self.state)
    }

    /// # Errors
    /// Fails when the state cannot be saved or the port refuses the frame.
    pub fn send(&mut self, message: ChannelHostMessage, port: &mut impl Port) -> Result<(), ChannelError> {
        if self.signed() {
            return self.keep(&message);
        }
        match message {
            ChannelHostMessage::TurnLines(lines) => self.store_lines(lines)?,
            message => {
                let message = to_value(&message)?;
                match question(&message) {
                    Some(turn_id) => self.ask(turn_id, message),
                    None => self.push(message),
                }
            }
        }
        self.store.save(&self.state)?;
        self.transmit_due(Instant::now(), port)
    }

    /// # Errors
    /// Fails when the port refuses the answer.
    pub fn answer(&self, answer: &ChannelHostEnvelope, port: &mut impl Port) -> Result<(), ChannelError> {
        port.send(serde_json::to_string(answer).map_err(|error| protocol(format!("encoding an answer: {error}")))?)
    }

    fn ask(&mut self, turn_id: EntityId, message: Value) {
        let mut unacked = self.state.unacked.iter_mut();
        if let Some(asked) = unacked.find(|frame| question(&frame.message).as_ref() == Some(&turn_id)) {
            asked.message = message;
            return;
        }
        let asked = self.questions.entry(turn_id).or_default();
        *asked += 1;
        if *asked <= UNANSWERED_QUESTIONS {
            self.push(message);
        }
    }

    #[must_use]
    pub fn unanswered(&self) -> Option<&EntityId> {
        let mut questions = self.questions.iter();
        questions.find_map(|(turn_id, asked)| (*asked > UNANSWERED_QUESTIONS).then_some(turn_id))
    }

    fn push(&mut self, message: Value) {
        if let Some(turn_id) = message.get("turnId").and_then(Value::as_str) {
            self.offered.retain(|offered| **offered != *turn_id);
        }
        let seq = self.state.sent.0 + 1;
        self.state.sent = Sequence(seq);
        self.state.unacked.push(ChannelStoredHostFrame {
            ack: Sequence(self.state.received.0),
            message,
            seq: Sequence(seq),
            type_: ChannelStoredHostFrameType::Frame,
        });
    }

    fn unsent(&self) -> impl DoubleEndedIterator<Item = &ChannelStoredHostFrame> {
        let sealed = self.sealed;
        self.state.unacked.iter().filter(move |frame| frame.seq.0 > sealed)
    }

    fn store_lines(&mut self, lines: ChannelTurnLines) -> Result<(), ChannelError> {
        let sealed = self.sealed;
        let tail_empty = self.unsent().next().is_none();
        let appended = self
            .state
            .unacked
            .iter_mut()
            .rev()
            .take_while(|frame| frame.seq.0 > sealed && is_turn_lines(&frame.message))
            .find(|frame| frame.message.get("turnId").and_then(Value::as_str) == Some(lines.turn_id.as_str()))
            .is_some_and(|frame| append_lines(&mut frame.message, &lines));
        if appended {
            return Ok(());
        }
        self.push(to_value(&ChannelHostMessage::TurnLines(lines))?);
        if tail_empty {
            self.batch_started = Some(Instant::now());
        }
        Ok(())
    }

    fn holding_lines(&self, now: Instant) -> bool {
        let mut turns: Vec<&str> = Vec::new();
        let mut tail = self.unsent().peekable();
        tail.peek().is_some()
            && tail.all(|frame| {
                let open = is_turn_lines(&frame.message) && !batch_full(&frame.message);
                let turn = frame.message.get("turnId").and_then(Value::as_str).unwrap_or_default();
                let first_of_turn = !turns.contains(&turn);
                turns.push(turn);
                open && first_of_turn
            })
            && self
                .batch_started
                .is_some_and(|started| now.saturating_duration_since(started) < TURN_LINES_WAIT)
    }

    fn wire(&self, frame: &ChannelStoredHostFrame) -> Result<String, ChannelError> {
        let mut sent = ChannelStoredHostFrame {
            ack: Sequence(self.state.received.0),
            ..frame.clone()
        };
        if self.version < NOT_STOPPED_PROTOCOL
            && sent.message.get("type").and_then(Value::as_str) == Some("BoxTeardownFailed")
            && sent.message.get("reason").and_then(Value::as_str) == Some("BoxNotStopped")
        {
            sent.message["reason"] = Value::from("BoxDirty");
        }
        serde_json::to_string(&sent).map_err(|error| protocol(format!("encoding a stored frame: {error}")))
    }

    /// # Errors
    /// Fails when the port refuses a frame.
    pub fn transmit_due(&mut self, now: Instant, port: &mut impl Port) -> Result<(), ChannelError> {
        if self.phase != Phase::Open || self.withheld.is_some() {
            return Ok(());
        }
        if self.holding_lines(now) {
            return Ok(());
        }
        let due: Vec<(i64, String)> = self
            .unsent()
            .map(|frame| Ok((frame.seq.0, self.wire(frame)?)))
            .collect::<Result<_, ChannelError>>()?;
        for (seq, text) in due {
            port.send(text)?;
            self.sealed = self.sealed.max(seq);
        }
        Ok(())
    }

    #[must_use]
    pub fn withholding(&self) -> bool {
        self.withheld.is_some()
    }

    /// # Errors
    /// Fails when the port refuses a frame.
    pub fn release(&mut self, budget: usize, port: &mut impl Port) -> Result<(), ChannelError> {
        let Some(from) = self.withheld else {
            return Ok(());
        };
        if self.phase != Phase::Open {
            return Ok(());
        }
        let waiting: Vec<(i64, String)> = self
            .state
            .unacked
            .iter()
            .filter(|own| own.seq.0 >= from)
            .take(budget.saturating_add(1))
            .map(|frame| Ok((frame.seq.0, self.wire(frame)?)))
            .collect::<Result<_, ChannelError>>()?;
        for (seq, text) in waiting.iter().take(budget) {
            port.send(text.clone())?;
            self.sealed = self.sealed.max(*seq);
        }
        self.withheld = waiting.get(budget).map(|(seq, _)| *seq);
        Ok(())
    }

    pub fn waiting(&self) -> impl Iterator<Item = &Value> {
        let framed = self.state.unacked.iter().map(|frame| &frame.message);
        framed.chain(self.messages.iter().flat_map(Messages::waiting))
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

    fn held_turns(&mut self, mut held: Vec<EntityId>) -> Vec<EntityId> {
        self.offered.retain(|offered| !held.contains(offered));
        for turn_id in self.waiting_turns().into_iter().chain(self.offered.iter().cloned()) {
            if !held.contains(&turn_id) {
                held.push(turn_id);
            }
        }
        held
    }

    #[must_use]
    pub fn health(&self, deteriorated: bool, limited: HostReportedHealth) -> HostReportedHealth {
        if deteriorated && self.version >= DETERIORATED_PROTOCOL {
            return HostReportedHealth::Deteriorated;
        }
        limited
    }

    /// # Errors
    /// Fails when the port refuses the heartbeat.
    pub fn heartbeat(
        &mut self,
        now: DateTime<FixedOffset>,
        usage: Usage,
        held: HeldIds,
        health: Health,
        telemetry: impl FnOnce() -> MetricBatch,
        port: &mut impl Port,
    ) -> Result<(), ChannelError> {
        let telemetry: MetricBatch = telemetry();
        let heartbeat = ChannelHostHeartbeat {
            ack: Sequence(self.state.received.0),
            disk_available_mib: usage.disk.disk_available_mib,
            disk_floor_mib: usage.disk.disk_floor_mib,
            health: Some(health.reported),
            health_detail: health.detail,
            held_claude_setup_ids: held.claude_setup_ids,
            held_session_ids: held.session_ids,
            held_turn_ids: self.held_turns(held.turn_ids),
            sent_at: now,
            telemetry,
            type_: ChannelHostHeartbeatType::Heartbeat,
            usage: usage_for(usage.host, self.version),
        };
        port.send(encode_spoken::<v43::types::ChannelHostHeartbeat>(
            &heartbeat,
            "Heartbeat",
            self.version,
        )?)
    }

    /// # Errors
    /// Fails when no Challenge is waiting for its Hello, or the port refuses the Hello.
    pub fn hello(
        &mut self,
        nonce: &str,
        box_capacity: NonZeroU32,
        usage: Usage,
        held_turn_ids: Vec<EntityId>,
        port: &mut impl Port,
    ) -> Result<(), ChannelError> {
        if self.phase != Phase::AwaitingHello {
            return Err(protocol(format!(
                "a Hello is due after a Challenge, not in phase {:?}",
                self.phase
            )));
        }
        self.offering = self.hello_version;
        let hello = ChannelHello {
            box_capacity,
            channel_protocol_oldest: NonZeroU32::new(u32::from(ChannelProtocol::OLDEST)),
            disk_available_mib: usage.disk.disk_available_mib,
            disk_floor_mib: usage.disk.disk_floor_mib,
            guest_protocol: Some(GuestProtocolRange {
                guest_protocol_oldest: NonZeroU32::new(u32::from(GuestProtocol::OLDEST))
                    .ok_or_else(|| protocol("oldest guest protocol is 0"))?,
                guest_protocol_version: NonZeroU32::new(u32::from(GUEST_PROTOCOL_VERSION))
                    .ok_or_else(|| protocol("newest guest protocol is 0"))?,
            }),
            held_turn_ids: self.held_turns(held_turn_ids),
            host_id: self.host_id.clone(),
            protocol_version: NonZeroU32::new(u32::from(self.offering))
                .ok_or_else(|| protocol("protocol version 0"))?,
            received: Some(Sequence(self.state.received.0)),
            resend_from: resend_from(&self.state)?,
            signature: self
                .signer
                .sign(&hello_bytes(nonce, &self.host_id))
                .try_into()
                .map_err(|error| protocol(format!("signature: {error}")))?,
            supervisor_version: self
                .supervisor_version
                .clone()
                .try_into()
                .map_err(|error| protocol(format!("supervisor version: {error}")))?,
            type_: ChannelHelloType::Hello,
            usage: usage_for(usage.host, self.offering),
        };
        port.send(encode_spoken::<v43::types::ChannelHello>(
            &hello,
            "Hello",
            self.offering,
        )?)?;
        self.phase = Phase::AwaitingWelcome;
        Ok(())
    }

    /// # Errors
    /// Fails on a message the protocol does not allow in the current phase, a frame gap, or when
    /// the state cannot be saved. The connection must be closed then.
    pub fn receive(&mut self, text: &str) -> Result<Event, ChannelError> {
        if self.phase == Phase::Closed {
            return Ok(Event::None);
        }
        let envelope = decode_envelope(text, (self.phase == Phase::Open).then_some(self.version))?;
        let outcome = self.handle(envelope);
        if outcome.is_err() {
            self.phase = Phase::Closed;
        }
        outcome
    }

    fn handle(&mut self, envelope: ChannelControlEnvelope) -> Result<Event, ChannelError> {
        match (self.phase, envelope) {
            (_, ChannelControlEnvelope::Unrecognised(_)) => {
                update_required();
                Ok(Event::None)
            }
            (Phase::AwaitingChallenge, ChannelControlEnvelope::Challenge(challenge)) => {
                self.phase = Phase::AwaitingHello;
                Ok(Event::Challenged(challenge.nonce.to_string()))
            }
            (Phase::AwaitingChallenge, other) => {
                Err(protocol(format!("expected Challenge first, got {}", kind(&other))))
            }
            (Phase::AwaitingWelcome, ChannelControlEnvelope::Welcome(welcome)) => self.welcomed(welcome),
            (Phase::Open, ChannelControlEnvelope::ControlFrame(frame)) => self.accept(frame),
            (Phase::AwaitingWelcome | Phase::Open, ChannelControlEnvelope::Heartbeat(_)) => Ok(Event::Heartbeat),
            (Phase::Open, ChannelControlEnvelope::ReleasePublished(_)) => Ok(Event::ReleasePublished),
            (Phase::Open, ChannelControlEnvelope::TurnSteer(steer)) => Ok(Event::TurnSteer(steer)),
            (Phase::Open, ChannelControlEnvelope::Order(order)) => Ok(Event::Order(Box::new(order))),
            (Phase::Open, ChannelControlEnvelope::FrameRefused(refused)) => {
                self.refused(&refused.seq, String::from(refused.reason))
            }
            (Phase::Open, ChannelControlEnvelope::FrameRateLimited(limited)) => Ok(self.rate_limited(limited)),
            (Phase::Open, ChannelControlEnvelope::Ack(ack)) => {
                self.drop_acked(ack.seq.0)?;
                self.store.save(&self.state)?;
                Ok(Event::None)
            }
            (phase, other) => Err(protocol(format!("{} arrived in phase {phase:?}", kind(&other)))),
        }
    }

    fn welcomed(&mut self, welcome: ChannelWelcome) -> Result<Event, ChannelError> {
        let named = welcome.protocol_version.get();
        self.version = u16::try_from(named)
            .ok()
            .filter(|version| (ChannelProtocol::OLDEST..=self.offering).contains(version))
            .ok_or_else(|| {
                protocol(format!(
                    "the Welcome names protocol {named}, outside the {} to {} this Hello offered",
                    ChannelProtocol::OLDEST,
                    self.offering
                ))
            })?;
        if self.version < LIFECYCLE_PROTOCOL
            && welcome
                .holds
                .iter()
                .flatten()
                .any(|hold| hold.box_retention.is_none() || hold.idle_seconds.is_none())
        {
            return Err(protocol(format!(
                "a Welcome hold on channel {} lacks boxRetention or idleSeconds, which every channel below {LIFECYCLE_PROTOCOL} sends",
                self.version
            )));
        }
        self.store.save(&self.state)?;
        self.withheld = self.state.unacked.first().map(|first| first.seq.0);
        self.phase = Phase::Open;
        Ok(Event::Welcomed(welcome.holds))
    }

    fn drop_acked(&mut self, ack: i64) -> Result<(), ChannelError> {
        if ack > self.sealed {
            return Err(protocol(format!(
                "an ack for seq {ack} arrived, but this host has sent only up to seq {}",
                self.sealed
            )));
        }
        if self.state.unacked.first().is_some_and(|first| first.seq.0 <= ack) {
            self.progressed = true;
        }
        let retired = self.state.unacked.iter().filter(|own| own.seq.0 <= ack);
        let accepted: Vec<EntityId> = retired.filter_map(|own| snapshot_done(&own.message)).collect();
        self.accepted.extend(accepted);
        self.state.unacked.retain(|own| own.seq.0 > ack);
        Ok(())
    }

    /// # Errors
    /// Fails when the dropped frame's follow-ups cannot be built or the state cannot be saved.
    pub fn store_failed(&mut self, reason: &str) -> Result<Event, ChannelError> {
        let Some(oldest) = self.state.unacked.first() else {
            return Ok(Event::None);
        };
        let seq = oldest.seq.clone();
        let count = match &self.unstored {
            Some((seen, count)) if seen == &seq => *count + 1,
            _ => 1,
        };
        self.unstored = Some((seq.clone(), count));
        if count < STORE_FAILED_CLOSES {
            return Ok(Event::None);
        }
        let kind = oldest.message["type"]
            .as_str()
            .ok_or_else(|| protocol(format!("stored frame {} has no type field", seq.0)))?;
        let reason = format!(
            "FrameUnstored: the control plane closed with StoreFailed {count} times on seq {}, a {kind} frame: {reason}",
            seq.0
        );
        self.refused(&seq, reason)
    }

    fn refused(&mut self, seq: &Sequence, reason: String) -> Result<Event, ChannelError> {
        self.progressed = true;
        let message = self
            .state
            .unacked
            .iter()
            .position(|own| own.seq == *seq)
            .map_or(Value::Null, |index| self.state.unacked.remove(index).message);
        let event = self.dropped(seq.0, &message, reason)?;
        self.store.save(&self.state)?;
        Ok(event)
    }

    fn dropped(&mut self, seq: i64, message: &Value, reason: String) -> Result<Event, ChannelError> {
        let (key, snapshot) = match message["type"].as_str() {
            Some("TurnClaim") => {
                let turn_id = message["turnId"].as_str().and_then(|id| id.try_into().ok());
                (turn_id.as_ref().map(Key::claim), None)
            }
            Some("SnapshotDone" | "SnapshotChunks" | "SnapshotPacks") => {
                self.keep(&snapshot_failed(message, &reason)?)?;
                (None, snapshot_id(message))
            }
            Some("RestoreChunks") => (Key::restore(message), None),
            Some("SnapshotUploadsRenew") => (Key::packs(message), None),
            Some("SnapshotChunkCheck") => (Key::check(message), None),
            Some("SnapshotIndexAsk") => (snapshot_id(message).as_ref().map(Key::index), None),
            _ => (None, None),
        };
        if let Some(key) = key
            .as_ref()
            .filter(|key| matches!(key.ask, Ask::RestoreChunks | Ask::TurnClaim))
        {
            let failed = ChannelTurnFailed {
                credential_file: None,
                detail: reason
                    .as_str()
                    .try_into()
                    .map_err(|error| protocol(format!("reporting the refusal of {key}: {error}")))?,
                failed_at: Utc::now().fixed_offset(),
                reason: if key.ask == Ask::TurnClaim {
                    TurnFailureReason::Undelivered
                } else {
                    TurnFailureReason::SnapshotUnreadable
                },
                resets_at: None,
                turn_id: key.id.clone(),
                type_: ChannelTurnFailedType::TurnFailed,
            };
            self.keep(&failed.into())?;
        }
        self.failed.extend(snapshot);
        Ok(Event::FrameRefused { seq, reason, key })
    }

    fn rate_limited(&mut self, limited: ChannelFrameRateLimited) -> Event {
        self.progressed = true;
        self.withheld = Some(self.withheld.map_or(limited.seq.0, |from| from.min(limited.seq.0)));
        Event::FrameRateLimited {
            seq: limited.seq.0,
            reason: String::from(limited.reason),
            frames_per_minute: limited.frames_per_minute.get(),
            retry_after: limited.retry_after.with_timezone(&Utc),
        }
    }

    fn accept(&mut self, frame: ChannelControlFrame) -> Result<Event, ChannelError> {
        let received = self.state.received.0;
        if frame.seq.0 <= received {
            return Ok(Event::None);
        }
        if frame.seq.0 != received + 1 {
            return Err(protocol(format!(
                "frame gap: expected seq {}, got {}",
                received + 1,
                frame.seq.0
            )));
        }
        if let ChannelControlMessage::TurnOffer(offer) = &frame.message {
            if self.version < LIFECYCLE_PROTOCOL && (offer.box_retention.is_none() || offer.idle_seconds.is_none()) {
                return Err(protocol(format!(
                    "the TurnOffer of turn {} on channel {} lacks boxRetention or idleSeconds, which every channel below {LIFECYCLE_PROTOCOL} sends",
                    *offer.turn_id, self.version
                )));
            }
        }
        self.drop_acked(frame.ack.0)?;
        self.state.received = Sequence(frame.seq.0);
        self.store.save(&self.state).inspect_err(|_| {
            self.state.received = Sequence(received);
        })?;
        self.progressed = true;
        if let Some(answer) = pack_answer(&frame.message) {
            return Ok(Event::PackAnswer(Box::new(answer)));
        }
        if !understood(&frame.message) {
            update_required();
            return Ok(Event::None);
        }
        match &frame.message {
            ChannelControlMessage::TurnOffer(offer) if !self.offered.contains(&offer.turn_id) => {
                self.offered.push(offer.turn_id.clone());
            }
            ChannelControlMessage::TurnWithdrawn(withdrawn) => {
                self.offered.retain(|offered| *offered != withdrawn.turn_id);
            }
            ChannelControlMessage::TurnGo(go) => {
                self.questions.remove(&go.offer.turn_id);
            }
            ChannelControlMessage::TurnNotWanted(not_wanted) => {
                self.questions.retain(|asked, _| !not_wanted.turn_ids.contains(asked));
            }
            _ => {}
        }
        Ok(Event::Message(Box::new(frame.message)))
    }
}

fn decode_envelope(text: &str, open_version: Option<u16>) -> Result<ChannelControlEnvelope, ChannelError> {
    let bad = |error| protocol(format!("the message matches no channel envelope: {error}"));
    let version = open_version.unwrap_or(FRAMES_VERSION);
    if version >= SNAPSHOT_CAPTURE_PROTOCOL {
        return serde_json::from_str(text).map_err(bad);
    }
    let mut envelope: Value = serde_json::from_str(text).map_err(bad)?;
    let Some(message) = envelope
        .as_object_mut()
        .filter(|frame| frame.get("type").is_some_and(|kind| kind == "Frame"))
        .and_then(|frame| frame.get_mut("message"))
        .and_then(Value::as_object_mut)
    else {
        return serde_json::from_value(envelope).map_err(bad);
    };
    let kind = message.get("type").and_then(Value::as_str).map(str::to_owned);
    match kind.as_deref() {
        Some("TurnOffer") => {
            if version < TOOL_OFFER_PROTOCOL {
                if message.contains_key("tools") {
                    return Err(protocol("a TurnOffer before channel 49 carried a tools field"));
                }
                message.insert("tools".to_string(), Value::Array(Vec::new()));
            }
            if version < PERSONA_PROTOCOL {
                message
                    .entry("personaId")
                    .or_insert_with(|| Value::from(UNKNOWN_PERSONA_ID));
                message
                    .entry("personaName")
                    .or_insert_with(|| Value::from(UNKNOWN_PERSONA_NAME));
            }
            if version < PERSONA_FILE_MEDIA_PROTOCOL {
                for file in message
                    .get_mut("personaFiles")
                    .and_then(Value::as_array_mut)
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_object_mut)
                {
                    file.insert("mediaType".to_string(), Value::from(UNTYPED_PERSONA_FILE_MEDIA_TYPE));
                }
            }
            message
                .entry("prebuildLayers")
                .or_insert_with(|| Value::Array(Vec::new()));
            for snapshot in message
                .get_mut("snapshots")
                .and_then(Value::as_array_mut)
                .into_iter()
                .flatten()
                .filter_map(Value::as_object_mut)
            {
                snapshot.entry("format").or_insert_with(|| Value::from("LegacyRoot"));
            }
        }
        Some("SnapshotRequest") => {
            message.entry("capture").or_insert_with(|| Value::from("Work"));
        }
        _ => {}
    }
    serde_json::from_value(envelope).map_err(bad)
}

fn kind(envelope: &ChannelControlEnvelope) -> &'static str {
    match envelope {
        ChannelControlEnvelope::Challenge(_) => "Challenge",
        ChannelControlEnvelope::Welcome(_) => "Welcome",
        ChannelControlEnvelope::Heartbeat(_) => "Heartbeat",
        ChannelControlEnvelope::ReleasePublished(_) => "ReleasePublished",
        ChannelControlEnvelope::TurnSteer(_) => "TurnSteer",
        ChannelControlEnvelope::Order(_) => "Order",
        ChannelControlEnvelope::FrameRefused(_) => "FrameRefused",
        ChannelControlEnvelope::FrameRateLimited(_) => "FrameRateLimited",
        ChannelControlEnvelope::Ack(_) => "Ack",
        ChannelControlEnvelope::ControlFrame(_) => "Frame",
        ChannelControlEnvelope::Unrecognised(_) => "an unrecognised message",
    }
}

#[cfg(test)]
mod tests;
