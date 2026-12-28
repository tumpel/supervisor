use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tumpel_protocol::types::{
    ChannelHostEnvelope, ChannelHostOrder, ChannelLineTurns, ChannelLineTurnsType, ChannelOrder, ChannelOrderRefusal,
    ChannelOrderRefused, ChannelOrderRefusedType, ChannelOrderTaken, ChannelOrderTakenType, ChannelTurnStart,
    ChannelTurnSteer, ChannelWaitingTurn, EntityId, TurnFailureReason,
};

use crate::bounded::reported;
use crate::dir;
use crate::exchange::Cancels;
use crate::lifecycle::{turn_failed, Out};
use crate::pool::mib;

pub const DIR: &str = "line";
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
    dir: PathBuf,
    places: Arc<Mutex<BTreeMap<u64, Place>>>,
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
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            places: Arc::default(),
        }
    }

    fn places(&self) -> MutexGuard<'_, BTreeMap<u64, Place>> {
        self.places.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn file(&self, number: u64) -> PathBuf {
        self.dir.join(format!("{number:012}.json"))
    }

    pub fn load(&self) -> Result<(), String> {
        let unreadable = |error: std::io::Error| format!("reading {}: {error}", self.dir.display());
        let entries = match std::fs::read_dir(&self.dir) {
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            entries => entries.map_err(unreadable)?,
        };
        let mut places = self.places();
        for entry in entries {
            let path = entry.map_err(unreadable)?.path();
            if path.extension().is_none_or(|extension| extension != "json") {
                continue;
            }
            let number = path
                .file_stem()
                .and_then(|stem| stem.to_str())
                .and_then(|stem| stem.parse().ok())
                .ok_or_else(|| format!("{} is no turn of the line; move it out of there", path.display()))?;
            if let Some(start) = dir::read_json(&path, "TurnStart").map_err(|error| format!("{error:#}"))? {
                places.insert(number, Place { start, runs_in: None });
            }
        }
        Ok(())
    }

    fn add(&self, start: ChannelTurnStart) -> anyhow::Result<()> {
        let mut places = self.places();
        if places.values().any(|place| place.start.turn_id == start.turn_id) {
            return Ok(());
        }
        let number = places.last_key_value().map_or(1, |(last, _)| last + 1);
        dir::ensure_dir(&self.dir)?;
        dir::write_json(&self.file(number), &start)?;
        File::open(&self.dir)?.sync_all()?;
        places.insert(number, Place { start, runs_in: None });
        Ok(())
    }

    fn remove(&self, gone: impl Fn(&Place) -> bool) -> Result<(), String> {
        let mut places = self.places();
        let numbers: Vec<u64> = places
            .iter()
            .filter(|(_, place)| gone(place))
            .map(|(number, _)| *number)
            .collect();
        for number in numbers {
            let path = self.file(number);
            std::fs::remove_file(&path).map_err(|error| format!("removing {}: {error}", path.display()))?;
            places.remove(&number);
        }
        Ok(())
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
