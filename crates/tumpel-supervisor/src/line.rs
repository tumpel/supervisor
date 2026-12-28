use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rusqlite::Connection;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tumpel_protocol::types::{
    ChannelHostEnvelope, ChannelHostOrder, ChannelLineTurns, ChannelLineTurnsType, ChannelOrder, ChannelOrderRefusal,
    ChannelOrderRefused, ChannelOrderRefusedType, ChannelOrderTaken, ChannelOrderTakenType, ChannelTurnStart,
    ChannelTurnSteer, ChannelWaitingTurn, EntityId, TurnFailureReason,
};

use crate::bounded::reported;
use crate::exchange::Cancels;
use crate::lifecycle::{turn_failed, Out};
use crate::pool::mib;

pub const FILE: &str = "line.db";
const PROMPT_CHARACTERS: usize = 100_000;

struct Place {
    start: ChannelTurnStart,
    runs_in: Option<EntityId>,
}

pub struct Head {
    pub session_id: EntityId,
    pub memory_mib: Option<NonZeroU32>,
    pub disk_mib: Option<NonZeroU32>,
}

#[derive(Clone)]
pub struct Line {
    path: PathBuf,
    places: Arc<Mutex<BTreeMap<i64, Place>>>,
}

fn waiting_turn(start: &ChannelTurnStart) -> ChannelWaitingTurn {
    ChannelWaitingTurn {
        goal: start.goal.clone(),
        prompt: start.prompt.clone(),
        turn_id: start.turn_id.clone(),
    }
}

fn characters(start: &ChannelTurnStart) -> usize {
    start.prompt.chars().count() + start.goal.as_ref().map_or(0, |goal| goal.chars().count())
}

impl Line {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            places: Arc::default(),
        }
    }

    fn places(&self) -> MutexGuard<'_, BTreeMap<i64, Place>> {
        self.places.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open(&self) -> rusqlite::Result<Connection> {
        let store = Connection::open(&self.path)?;
        store.execute_batch(
            "CREATE TABLE IF NOT EXISTS line (number INTEGER PRIMARY KEY, turn_start TEXT NOT NULL) STRICT",
        )?;
        Ok(store)
    }

    fn stored(&self) -> anyhow::Result<BTreeMap<i64, Place>> {
        let store = self.open()?;
        let mut turns = store.prepare("SELECT number, turn_start FROM line")?;
        let rows = turns.query_map((), |row| Ok((row.get(0)?, row.get::<_, String>(1)?)))?;
        rows.map(|row| {
            let (number, start) = row?;
            let start = serde_json::from_str(&start)?;
            Ok((number, Place { start, runs_in: None }))
        })
        .collect()
    }

    pub fn load(&self) -> Result<(), String> {
        if self.path.exists() {
            *self.places() = self
                .stored()
                .map_err(|error| format!("reading {}: {error:#}", self.path.display()))?;
        }
        Ok(())
    }

    fn add(&self, start: ChannelTurnStart) -> anyhow::Result<()> {
        let mut places = self.places();
        if places.values().any(|place| place.start.turn_id == start.turn_id) {
            return Ok(());
        }
        let number = places.last_key_value().map_or(1, |(last, _)| last + 1);
        self.open()?.execute(
            "INSERT INTO line (number, turn_start) VALUES (?1, ?2)",
            (number, serde_json::to_string(&start)?),
        )?;
        places.insert(number, Place { start, runs_in: None });
        Ok(())
    }

    fn remove(&self, gone: impl Fn(&Place) -> bool) -> Result<(), String> {
        let mut places = self.places();
        let numbers: Vec<i64> = places
            .iter()
            .filter(|(_, place)| gone(place))
            .map(|(number, _)| *number)
            .collect();
        if numbers.is_empty() {
            return Ok(());
        }
        self.delete(&numbers)
            .map_err(|error| format!("writing {}: {error}", self.path.display()))?;
        places.retain(|number, _| !numbers.contains(number));
        Ok(())
    }

    fn delete(&self, numbers: &[i64]) -> rusqlite::Result<()> {
        let mut store = self.open()?;
        let all = store.transaction()?;
        for number in numbers {
            all.execute("DELETE FROM line WHERE number = ?1", [number])?;
        }
        all.commit()
    }

    pub fn leave(&self, turn_ids: &[EntityId]) -> Result<(), String> {
        self.remove(|place| place.runs_in.is_none() && turn_ids.contains(&place.start.turn_id))
    }

    pub fn started(&self, turn_id: &EntityId) -> Result<(), String> {
        self.remove(|place| place.runs_in.as_ref() == Some(turn_id))
    }

    pub fn forget_ended(&self, held: &[EntityId]) -> Result<(), String> {
        self.remove(|place| place.runs_in.as_ref().is_some_and(|turn_id| !held.contains(turn_id)))
    }

    pub fn is_empty(&self) -> bool {
        self.places().is_empty()
    }

    pub fn waits(&self, turn_id: &EntityId) -> bool {
        self.places()
            .values()
            .any(|place| place.runs_in.is_none() && place.start.turn_id == *turn_id)
    }

    pub fn runs(&self, turn_id: &EntityId) -> bool {
        self.places()
            .values()
            .any(|place| place.runs_in.as_ref() == Some(turn_id))
    }

    pub fn go(&self, turn_id: &EntityId, joined: &[EntityId]) {
        for place in self.places().values_mut() {
            if place.start.turn_id == *turn_id || joined.contains(&place.start.turn_id) {
                place.runs_in = Some(turn_id.clone());
            }
        }
    }

    pub fn wait_again(&self, turn_id: &EntityId) -> bool {
        let mut waits = false;
        for place in self.places().values_mut() {
            if place.runs_in.as_ref() == Some(turn_id) {
                place.runs_in = None;
                waits = true;
            }
        }
        waits
    }

    pub fn heads(&self) -> Vec<Head> {
        let places = self.places();
        let mut heads: Vec<Head> = Vec::new();
        for place in places.values().filter(|place| place.runs_in.is_none()) {
            if heads.iter().any(|head| head.session_id == place.start.session_id) {
                continue;
            }
            heads.push(Head {
                session_id: place.start.session_id.clone(),
                memory_mib: mib(place.start.box_memory_mib.into()),
                disk_mib: mib(place.start.box_disk_mib.into()),
            });
        }
        heads
    }

    pub fn of_session(&self, session: &str) -> Vec<ChannelWaitingTurn> {
        let mut room = PROMPT_CHARACTERS;
        self.places()
            .values()
            .filter(|place| place.runs_in.is_none() && place.start.session_id.as_str() == session)
            .enumerate()
            .take_while(|(index, place)| {
                let left = room.checked_sub(characters(&place.start));
                room = left.unwrap_or(0);
                *index == 0 || left.is_some()
            })
            .map(|(_, place)| waiting_turn(&place.start))
            .collect()
    }

    fn read(&self, turn_ids: &[EntityId]) -> Vec<ChannelWaitingTurn> {
        self.places()
            .values()
            .filter(|place| place.runs_in.is_none() && turn_ids.contains(&place.start.turn_id))
            .map(|place| waiting_turn(&place.start))
            .collect()
    }
}

struct Harness {
    steers: UnboundedSender<ChannelTurnSteer>,
    takes_steers: bool,
}

#[derive(Clone, Default)]
pub struct Harnesses(Arc<Mutex<HashMap<EntityId, Harness>>>);

impl Harnesses {
    fn running(&self) -> MutexGuard<'_, HashMap<EntityId, Harness>> {
        let mut harnesses = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        harnesses.retain(|_, harness| !harness.steers.is_closed());
        harnesses
    }

    pub fn open(&self, turn_id: &EntityId, takes_steers: bool) -> UnboundedReceiver<ChannelTurnSteer> {
        let (steers, passed) = unbounded_channel();
        self.running().insert(turn_id.clone(), Harness { steers, takes_steers });
        passed
    }

    pub fn steer(&self, steer: ChannelTurnSteer) -> bool {
        self.running()
            .get(&steer.turn_id)
            .is_some_and(|harness| harness.steers.send(steer).is_ok())
    }

    fn takes_steers(&self, turn_id: &EntityId) -> bool {
        self.running().get(turn_id).is_none_or(|harness| harness.takes_steers)
    }

    fn runs(&self, turn_id: &EntityId) -> bool {
        self.running().contains_key(turn_id)
    }
}

type Refusal = (ChannelOrderRefusal, String);

#[derive(Clone)]
pub struct Orders {
    pub line: Line,
    pub harnesses: Harnesses,
    pub cancels: Cancels,
    pub out: Out,
}

fn not_running() -> Refusal {
    (
        ChannelOrderRefusal::NotRunning,
        "the turn does not run on this host now: it ended, or this host is updating its supervisor; try again in a few seconds".to_string(),
    )
}

fn not_stored(error: &str) -> Refusal {
    (
        ChannelOrderRefusal::LineNotStored,
        format!("this host cannot write its line of waiting turns: {error}; free disk on the host"),
    )
}

impl Orders {
    pub fn fail_stopped(&self, order: &ChannelHostOrder) {
        let ChannelHostOrder::TurnStop(stop) = order else {
            return;
        };
        for turn_id in stop.turn_ids.iter().filter(|turn_id| self.line.waits(turn_id)) {
            turn_failed(
                &self.out,
                turn_id,
                TurnFailureReason::Cancelled,
                "the turn was stopped while it waited in the line of this host, so its harness never started",
            );
        }
    }

    pub fn answer(&self, ChannelOrder { order, order_id, .. }: ChannelOrder) -> Option<ChannelHostEnvelope> {
        let done = match order {
            ChannelHostOrder::TurnStart(start) => {
                self.line.add(start).map_err(|error| not_stored(&format!("{error:#}")))
            }
            ChannelHostOrder::TurnSteer(steer) => self.steer(steer),
            ChannelHostOrder::TurnStop(stop) => self.stop(&stop.turn_ids),
            ChannelHostOrder::LineRead(read) => {
                return Some(
                    ChannelLineTurns {
                        order_id,
                        type_: ChannelLineTurnsType::LineTurns,
                        waiting: self.line.read(&read.turn_ids),
                    }
                    .into(),
                );
            }
            ChannelHostOrder::Unrecognised(_) => {
                tumpel_channel::update_required();
                return None;
            }
        };
        Some(match done {
            Ok(()) => ChannelOrderTaken {
                order_id,
                type_: ChannelOrderTakenType::OrderTaken,
            }
            .into(),
            Err((reason, detail)) => ChannelOrderRefused {
                detail: reported("the order refusal detail", &detail),
                order_id,
                reason,
                type_: ChannelOrderRefusedType::OrderRefused,
            }
            .into(),
        })
    }

    fn steer(&self, steer: ChannelTurnSteer) -> Result<(), Refusal> {
        if !self.harnesses.takes_steers(&steer.turn_id) {
            return Err((
                ChannelOrderRefusal::Unsupported,
                "the harness of this turn takes no steer; send a prompt instead".to_string(),
            ));
        }
        self.harnesses.steer(steer).then_some(()).ok_or_else(not_running)
    }

    fn stop(&self, turn_ids: &[EntityId]) -> Result<(), Refusal> {
        let waited = turn_ids.iter().any(|turn_id| self.line.waits(turn_id));
        self.line.leave(turn_ids).map_err(|error| not_stored(&error))?;
        let running: Vec<&EntityId> = turn_ids
            .iter()
            .filter(|turn_id| self.harnesses.runs(turn_id) || self.line.runs(turn_id))
            .collect();
        if !waited && running.is_empty() {
            return Err(not_running());
        }
        for turn_id in running {
            self.cancels.cancel(turn_id.clone());
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests;
