use std::collections::hash_map::Entry;
use std::collections::HashMap;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, PoisonError};

use serde::de::DeserializeOwned;
use serde::Serialize;
use tokio::sync::{oneshot, watch};
pub use tumpel_protocol::frozen::v56::types as v56;
use tumpel_protocol::types::{
    ChannelHostMessage, ChannelRestoreDownloads, ChannelTurnClaimed, ChannelTurnWithdrawn, ChunkExchange, EntityId,
};

use tumpel_channel::{Ask, Key};

pub enum Answer {
    ChunkCheckHeld(v56::ChannelSnapshotChunkCheckHeld),
    PackUploads(v56::ChannelSnapshotPackUploads),
    IndexUpload(v56::ChannelSnapshotIndexUpload),
    Downloads(ChannelRestoreDownloads),
    Claimed(ChannelTurnClaimed),
    Withdrawn(ChannelTurnWithdrawn),
    Refused(Key, String),
}

impl Answer {
    fn key(&self) -> Key {
        match self {
            Self::ChunkCheckHeld(answer) => Key {
                ask: Ask::SnapshotChunkCheck,
                id: current_id(&answer.snapshot_id),
                part: answer.check,
            },
            Self::PackUploads(answer) => Key {
                ask: Ask::SnapshotPacks,
                id: current_id(&answer.snapshot_id),
                part: answer.part,
            },
            Self::IndexUpload(answer) => Key::index(&current_id(&answer.snapshot_id)),
            Self::Downloads(answer) => Key {
                ask: Ask::RestoreChunks,
                id: answer.turn_id.clone(),
                part: answer.part,
            },
            Self::Claimed(answer) => Key::claim(&answer.turn_id),
            Self::Withdrawn(answer) => Key::claim(&answer.turn_id),
            Self::Refused(key, _) => key.clone(),
        }
    }
}

pub const DIGESTS_PER_PART: usize = ChunkExchange::DIGESTS_PER_PART as usize;
pub const DIGESTS_PER_CHECK: usize = 100;

#[expect(
    clippy::expect_used,
    reason = "a channel-56 message derives Serialize over string keys only, so encoding it cannot fail"
)]
pub fn legacy(message: impl Into<v56::ChannelHostMessage>) -> ChannelHostMessage {
    ChannelHostMessage::Unrecognised(serde_json::to_value(message.into()).expect("a channel-56 message encodes"))
}

#[expect(
    clippy::expect_used,
    reason = "the channel-56 and rc.32 EntityId check the same 1 to 64 character bounds"
)]
pub fn legacy_id(id: &EntityId) -> v56::EntityId {
    id.as_str()
        .try_into()
        .expect("an rc.32 EntityId is a channel-56 EntityId")
}

#[expect(
    clippy::expect_used,
    reason = "the channel-56 and rc.32 EntityId check the same 1 to 64 character bounds"
)]
pub fn current_id(id: &v56::EntityId) -> EntityId {
    id.as_str()
        .try_into()
        .expect("a channel-56 EntityId is an rc.32 EntityId")
}

pub fn rewire<T: Serialize, U: DeserializeOwned>(value: &T) -> Result<U, String> {
    serde_json::to_value(value)
        .and_then(serde_json::from_value)
        .map_err(|error| format!("a channel-56 value does not fit its rc.32 type: {error}"))
}

pub fn part_number(index: usize) -> Result<NonZeroU32, String> {
    u32::try_from(index + 1)
        .ok()
        .and_then(NonZeroU32::new)
        .ok_or_else(|| format!("part {} is past what a u32 counts", index + 1))
}

pub struct Waiting {
    pub key: Key,
    pub answer: oneshot::Receiver<Answer>,
}

#[derive(Clone, Default)]
pub struct Answers(Arc<Mutex<HashMap<Key, oneshot::Sender<Answer>>>>);

impl Answers {
    pub fn expect(&self, key: Key) -> Waiting {
        let (sender, answer) = oneshot::channel();
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key.clone(), sender);
        Waiting { key, answer }
    }

    pub fn forget(&self, key: &Key) {
        self.0.lock().unwrap_or_else(PoisonError::into_inner).remove(key);
    }

    pub fn deliver(&self, answer: Answer) {
        let key = answer.key();
        let waiting = self.0.lock().unwrap_or_else(PoisonError::into_inner).remove(&key);
        let delivered = waiting.is_some_and(|sender| sender.send(answer).is_ok());
        if !delivered {
            eprintln!("tumpel-supervisor: the answer to {key} arrived with nothing waiting for it; dropped it");
        }
    }
}

#[derive(Clone)]
pub enum Stop {
    Cancelled,
    Evicted(String),
}

#[derive(Clone, Default)]
pub struct Cancels(Arc<watch::Sender<HashMap<EntityId, Stop>>>);

impl Cancels {
    pub fn cancel(&self, id: EntityId) {
        self.stop(id, Stop::Cancelled);
    }

    pub fn evict(&self, id: EntityId, signals: String) {
        self.stop(id, Stop::Evicted(signals));
    }

    fn stop(&self, id: EntityId, stop: Stop) {
        self.0.send_if_modified(|stops| match stops.entry(id) {
            Entry::Occupied(_) => false,
            Entry::Vacant(entry) => {
                entry.insert(stop);
                true
            }
        });
    }

    #[expect(
        clippy::expect_used,
        reason = "self holds the sender, so the watch never closes, and wait_for returns only once the id has a stop"
    )]
    pub async fn cancelled(&self, id: &EntityId) -> Stop {
        let mut stops = self.0.subscribe();
        let stops = stops
            .wait_for(|stops| stops.contains_key(id))
            .await
            .expect("the sender lives in self");
        stops.get(id).cloned().expect("wait_for saw the stop")
    }

    pub fn contains(&self, id: &EntityId) -> bool {
        self.0.borrow().contains_key(id)
    }

    pub fn forget(&self, id: &EntityId) {
        self.0.send_if_modified(|stops| stops.remove(id).is_some());
    }
}
