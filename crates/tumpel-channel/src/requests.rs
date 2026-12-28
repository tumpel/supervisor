use std::collections::BTreeMap;
use std::fmt::Write;
use std::num::NonZeroU32;
use std::path::{Path, PathBuf};
use std::time::Instant;

use chrono::{DateTime, FixedOffset, SecondsFormat, Utc};
use ring::digest::{digest, SHA256};
use rusqlite::{Connection, Params};
use serde::Deserialize;
use serde_json::Value;
use tumpel_protocol::types::{
    ChannelControlMessage, ChannelHostMessage, ChannelHostReport, ChannelProtocol, ChannelTurnLines, ChannelTurnReady,
    ChannelTurnReadyType, EntityId, GuestProtocol, GuestProtocolRange, MetricBatch,
};

use crate::{
    append_lines, batch_full, is_turn_lines, protocol, snapshot_done, to_value, understood, update_required, Backoff,
    ChannelError, Event, Health, HeldIds, HostChannel, Signer, Store, Usage, CHANNEL_VERSION, GUEST_PROTOCOL_VERSION,
    TURN_LINES_WAIT,
};

const REQUEST_CONTEXT: &str = "tumpel-host-request-v1";
const MESSAGE_TRIES: u32 = 10;

#[must_use]
pub fn request_bytes(method: &str, path: &str, signed_at: &str, body: &[u8]) -> Vec<u8> {
    let body = digest(&SHA256, body)
        .as_ref()
        .iter()
        .fold(String::with_capacity(64), |mut hex, byte| {
            let _ = write!(hex, "{byte:02x}");
            hex
        });
    [REQUEST_CONTEXT, method, path, signed_at, body.as_str()]
        .join("\0")
        .into_bytes()
}

pub struct SignedRequest {
    pub signed_at: String,
    pub signature: String,
}

#[must_use]
pub fn known(message: ChannelControlMessage) -> Option<ChannelControlMessage> {
    if understood(&message) {
        return Some(message);
    }
    update_required();
    None
}

struct Message {
    session: String,
    content: Value,
    stored_at: Instant,
    sending: bool,
    tries: u32,
    due: Option<Instant>,
    backoff: Backoff,
}

impl Message {
    fn open(&self, now: Instant) -> bool {
        self.due.is_none()
            && is_turn_lines(&self.content)
            && !batch_full(&self.content)
            && now.saturating_duration_since(self.stored_at) < TURN_LINES_WAIT
    }
}

pub struct Messages {
    path: PathBuf,
    waiting: BTreeMap<i64, Message>,
}

fn open(path: &Path) -> rusqlite::Result<Connection> {
    let store = Connection::open(path)?;
    store.execute_batch(
        "PRAGMA synchronous = EXTRA; CREATE TABLE IF NOT EXISTS messages (number INTEGER PRIMARY KEY, session TEXT NOT NULL, message TEXT NOT NULL) STRICT",
    )?;
    Ok(store)
}

fn unwritten(error: impl std::fmt::Display) -> ChannelError {
    ChannelError::Store(format!("the messages that wait in line.db: {error}"))
}

fn change(path: &Path, statement: &str, values: impl Params) -> Result<(), ChannelError> {
    open(path)
        .and_then(|store| store.execute(statement, values))
        .map(|_| ())
        .map_err(unwritten)
}

impl Messages {
    /// # Errors
    /// Fails when the database cannot be read.
    pub fn load(path: &Path) -> Result<Self, ChannelError> {
        let rows = match Self::rows(path) {
            Ok(rows) => rows,
            Err(error) => {
                eprintln!("tumpel-supervisor: {error}; this supervisor drops them, so that it can start");
                change(path, "DROP TABLE messages", ())?;
                Vec::new()
            }
        };
        let mut messages = Self {
            path: path.to_path_buf(),
            waiting: BTreeMap::new(),
        };
        for (number, session, message) in rows {
            messages.hold(number, session, message, Some(Instant::now()));
        }
        Ok(messages)
    }

    fn rows(path: &Path) -> Result<Vec<(i64, String, Value)>, ChannelError> {
        let store = open(path).map_err(unwritten)?;
        let mut waiting = store
            .prepare("SELECT number, session, message FROM messages")
            .map_err(unwritten)?;
        let rows = waiting
            .query_map((), |row| Ok((row.get(0)?, row.get(1)?, row.get::<_, String>(2)?)))
            .map_err(unwritten)?;
        rows.map(|row| {
            let (number, session, message) = row.map_err(unwritten)?;
            Ok((number, session, serde_json::from_str(&message).map_err(unwritten)?))
        })
        .collect()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.waiting.is_empty()
    }

    pub(crate) fn waiting(&self) -> impl Iterator<Item = &Value> {
        self.waiting.values().map(|waiting| &waiting.content)
    }

    fn hold(&mut self, number: i64, session: String, message: Value, due: Option<Instant>) {
        let waiting = Message {
            session,
            content: message,
            stored_at: Instant::now(),
            sending: false,
            tries: 0,
            due,
            backoff: Backoff::default(),
        };
        self.waiting.insert(number, waiting);
    }

    fn add(&mut self, session: String, message: Value, due: Option<Instant>) -> Result<(), ChannelError> {
        let number = self.waiting.last_key_value().map_or(1, |(last, _)| last + 1);
        change(
            &self.path,
            "INSERT INTO messages (number, session, message) VALUES (?1, ?2, ?3)",
            (number, &session, message.to_string()),
        )?;
        self.hold(number, session, message, due);
        Ok(())
    }

    fn append(&mut self, session: &str, lines: &ChannelTurnLines) -> Result<bool, ChannelError> {
        let last = self.waiting.iter_mut().rev().find(|(_, last)| last.session == session);
        let Some((number, last)) = last.filter(|(_, last)| last.due.is_none()) else {
            return Ok(false);
        };
        if !append_lines(&mut last.content, lines) {
            return Ok(false);
        }
        change(
            &self.path,
            "UPDATE messages SET message = ?2 WHERE number = ?1",
            (number, last.content.to_string()),
        )?;
        Ok(true)
    }

    fn remove(&mut self, number: i64) -> Result<Value, ChannelError> {
        change(&self.path, "DELETE FROM messages WHERE number = ?1", [number])?;
        Ok(self
            .waiting
            .remove(&number)
            .map_or(Value::Null, |waiting| waiting.content))
    }

    fn due(&mut self, now: Instant) -> Vec<(i64, String)> {
        let mut fronts: BTreeMap<String, (i64, bool)> = BTreeMap::new();
        for (number, waiting) in &self.waiting {
            fronts
                .entry(waiting.session.clone())
                .and_modify(|(_, followed)| *followed = true)
                .or_insert((*number, false));
        }
        let mut due = Vec::new();
        for (number, followed) in fronts.into_values() {
            let Some(waiting) = self.waiting.get_mut(&number) else {
                continue;
            };
            let grows = !followed && waiting.open(now);
            if waiting.sending || grows || waiting.due.is_some_and(|due| due > now) {
                continue;
            }
            waiting.sending = true;
            waiting.due = Some(now);
            due.push((number, waiting.content.to_string()));
        }
        due
    }

    fn start_again(&mut self) {
        for waiting in self.waiting.values_mut() {
            waiting.sending = false;
            waiting.tries = 0;
            waiting.due = waiting.due.map(|_| Instant::now());
            waiting.backoff = Backoff::default();
        }
    }

    fn failed(&mut self, number: i64, now: Instant, jitter: u16) -> bool {
        let Some(waiting) = self.waiting.get_mut(&number) else {
            return false;
        };
        waiting.sending = false;
        waiting.tries += 1;
        waiting.due = Some(now + waiting.backoff.next(false, jitter));
        waiting.tries >= MESSAGE_TRIES
    }
}

impl<S: Store, K: Signer> HostChannel<S, K> {
    #[must_use]
    pub fn sign(&self, method: &str, path: &str, body: &[u8]) -> SignedRequest {
        let signed_at = Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true);
        SignedRequest {
            signature: self.signer.sign(&request_bytes(method, path, &signed_at, body)),
            signed_at,
        }
    }

    #[must_use]
    pub fn signed(&self) -> bool {
        self.messages.is_some()
    }

    /// # Errors
    /// Fails when a message cannot be stored.
    pub fn sign_requests(&mut self, mut messages: Messages) -> Result<(), ChannelError> {
        for frame in &self.state.unacked {
            let session = self.session_of(&frame.message);
            messages.add(session, frame.message.clone(), Some(Instant::now()))?;
        }
        self.messages = Some(messages);
        self.version = CHANNEL_VERSION;
        self.offered.clear();
        self.state.unacked.clear();
        self.store.save(&self.state)
    }

    /// # Errors
    /// Fails when a message cannot be stored.
    pub fn send_frames(&mut self) -> Result<(), ChannelError> {
        let Some(messages) = self.messages.take() else {
            return Ok(());
        };
        for message in messages.waiting() {
            self.push(message.clone());
        }
        self.store.save(&self.state)?;
        change(&messages.path, "DELETE FROM messages", ())
    }

    pub fn belongs(&mut self, id: &EntityId, session_id: &EntityId) {
        self.sessions.insert(id.to_string(), session_id.to_string());
    }

    fn session_of(&self, message: &Value) -> String {
        let field = |name: &str| message.get(name).and_then(Value::as_str);
        let about = field("turnId").or_else(|| field("snapshotId"));
        field("sessionId")
            .or_else(|| about.map(|id| self.sessions.get(id).map_or(id, String::as_str)))
            .or_else(|| field("claudeSetupId"))
            .or_else(|| field("type"))
            .unwrap_or_default()
            .to_string()
    }

    pub(crate) fn keep(&mut self, message: &ChannelHostMessage) -> Result<(), ChannelError> {
        let value = to_value(message)?;
        let session = self.session_of(&value);
        let Some(messages) = &mut self.messages else {
            self.push(value);
            return Ok(());
        };
        let kept = match message {
            ChannelHostMessage::TurnLines(lines) => messages.append(&session, lines)?,
            ChannelHostMessage::TurnReady(_) => messages.waiting().any(|waiting| *waiting == value),
            _ => false,
        };
        if kept {
            return Ok(());
        }
        messages.add(session, value, None)
    }

    #[must_use]
    pub fn due(&mut self, now: Instant) -> Vec<(i64, String)> {
        self.messages
            .as_mut()
            .map_or_else(Vec::new, |messages| messages.due(now))
    }

    pub fn start_again(&mut self) {
        if let Some(messages) = &mut self.messages {
            messages.start_again();
        }
    }

    pub fn try_failed(&mut self, number: i64, now: Instant, jitter: u16) -> bool {
        self.messages
            .as_mut()
            .is_some_and(|messages| messages.failed(number, now, jitter))
    }

    fn take_message(&mut self, number: i64) -> Result<Value, ChannelError> {
        self.messages
            .as_mut()
            .map_or(Ok(Value::Null), |messages| messages.remove(number))
    }

    /// # Errors
    /// Fails when the message cannot be removed from the disk.
    pub fn stored(&mut self, number: i64) -> Result<Value, ChannelError> {
        let message = self.take_message(number)?;
        self.accepted.extend(snapshot_done(&message));
        Ok(message)
    }

    /// # Errors
    /// Fails when the message cannot be removed from the disk or its follow-ups cannot be stored.
    pub fn message_refused(&mut self, number: i64, reason: String) -> Result<(Value, Event), ChannelError> {
        let message = self.take_message(number)?;
        let event = self.dropped(number, &message, reason)?;
        Ok((message, event))
    }

    /// # Errors
    /// Fails when the supervisor's version does not fit the contract.
    pub fn report(
        &mut self,
        sent_at: DateTime<FixedOffset>,
        box_capacity: NonZeroU32,
        usage: Usage,
        mut held: HeldIds,
        health: Health,
        telemetry: MetricBatch,
    ) -> Result<ChannelHostReport, ChannelError> {
        let asked: Vec<ChannelTurnReady> = self
            .waiting()
            .filter_map(|message| ChannelTurnReady::deserialize(message).ok())
            .filter(|ready| ready.type_ == ChannelTurnReadyType::TurnReady)
            .collect();
        for ready in asked {
            let turn_id = ready.waiting.first().map(|first| first.turn_id.clone());
            held.turn_ids
                .extend(turn_id.filter(|turn_id| !held.turn_ids.contains(turn_id)));
            if !held.session_ids.contains(&ready.session_id) {
                held.session_ids.push(ready.session_id);
            }
        }
        let version = |version: u16| {
            NonZeroU32::new(u32::from(version)).ok_or_else(|| protocol("a protocol version of this supervisor is 0"))
        };
        Ok(ChannelHostReport {
            box_capacity,
            channel_protocol_oldest: version(ChannelProtocol::OLDEST)?,
            disk_available_mib: usage.disk.disk_available_mib,
            disk_floor_mib: usage.disk.disk_floor_mib,
            guest_protocol: Some(GuestProtocolRange {
                guest_protocol_oldest: version(GuestProtocol::OLDEST)?,
                guest_protocol_version: version(GUEST_PROTOCOL_VERSION)?,
            }),
            health: Some(health.reported),
            health_detail: health.detail,
            held_claude_setup_ids: held.claude_setup_ids,
            held_session_ids: held.session_ids,
            held_turn_ids: self.held_turns(held.turn_ids),
            protocol_version: version(CHANNEL_VERSION)?,
            sent_at,
            supervisor_version: self
                .supervisor_version
                .clone()
                .try_into()
                .map_err(|error| protocol(format!("supervisor version: {error}")))?,
            telemetry,
            usage: usage.host,
        })
    }
}

#[cfg(test)]
mod tests;
