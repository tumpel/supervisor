use std::collections::{HashMap, HashSet};
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::{oneshot, watch};
use tumpel_protocol::types::{ChannelRestoreDownloads, ChunkExchange, EntityId};

use tumpel_channel::Key;

pub enum Answer {
    Downloads(ChannelRestoreDownloads),
    Refused(Key, String),
}

impl Answer {
    fn key(&self) -> Key {
        match self {
            Self::Downloads(answer) => Key {
                turn_id: answer.turn_id.clone(),
                part: answer.part,
            },
            Self::Refused(key, _) => key.clone(),
        }
    }
}

pub const DIGESTS_PER_PART: usize = ChunkExchange::DIGESTS_PER_PART as usize;

pub fn part_number(index: usize) -> Result<NonZeroU32, String> {
    u32::try_from(index + 1)
        .ok()
        .and_then(NonZeroU32::new)
        .ok_or_else(|| format!("part {} is past what a u32 counts", index + 1))
}

pub struct Waiting {
    answers: Answers,
    key: Key,
    pub answer: oneshot::Receiver<Answer>,
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.answers
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.key);
    }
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
        Waiting {
            answers: self.clone(),
            key,
            answer,
        }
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

#[derive(Clone, Default)]
pub struct Cancels(Arc<watch::Sender<HashSet<EntityId>>>);

impl Cancels {
    pub fn cancel(&self, id: EntityId) {
        self.0.send_if_modified(|stops| stops.insert(id));
    }

    #[expect(clippy::expect_used, reason = "self holds the sender, so the watch never closes")]
    pub async fn cancelled(&self, id: &EntityId) {
        self.0
            .subscribe()
            .wait_for(|stops| stops.contains(id))
            .await
            .expect("the sender lives in self");
    }

    pub fn contains(&self, id: &EntityId) -> bool {
        self.0.borrow().contains(id)
    }

    pub fn forget(&self, id: &EntityId) {
        self.0.send_if_modified(|stops| stops.remove(id));
    }
}
