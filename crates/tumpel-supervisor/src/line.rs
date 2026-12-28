use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use rusqlite::{Connection, ErrorCode};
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

pub struct Head {
    pub session_id: EntityId,
    pub memory_mib: Option<NonZeroU32>,
    pub disk_mib: Option<NonZeroU32>,
}

struct Row {
    number: i64,
    turn_id: Option<EntityId>,
    start: Result<ChannelTurnStart, String>,
}

struct Stored {
    rows: Vec<Row>,
    damage: Option<String>,
}

#[derive(Debug)]
pub enum Unread {
    Rows(Vec<i64>),
    File(String),
}

#[derive(Clone)]
pub struct Line {
    path: PathBuf,
    places: Arc<Mutex<BTreeMap<i64, ChannelTurnStart>>>,
}

fn waiting_turn(start: &ChannelTurnStart) -> ChannelWaitingTurn {
    ChannelWaitingTurn {
        goal: start.goal.clone(),
        prompt: start.prompt.clone(),
        turn_id: start.turn_id.clone(),
    }
}

fn is_damage(error: &rusqlite::Error) -> bool {
    !matches!(
        error.sqlite_error_code(),
        Some(
            ErrorCode::DatabaseBusy
                | ErrorCode::DatabaseLocked
                | ErrorCode::FileLockingProtocolFailed
                | ErrorCode::SystemIoFailure
                | ErrorCode::CannotOpen
                | ErrorCode::PermissionDenied
                | ErrorCode::OutOfMemory
                | ErrorCode::DiskFull
        )
    )
}

fn read_row(row: &rusqlite::Row) -> rusqlite::Result<Row> {
    let start = row.get::<_, String>(2).map_err(|error| error.to_string());
    Ok(Row {
        number: row.get(0)?,
        turn_id: row.get::<_, String>(1).ok().and_then(|id| id.try_into().ok()),
        start: start.and_then(|start| serde_json::from_str(&start).map_err(|error| error.to_string())),
    })
}

fn turn_lost(out: &Out, turn_id: Option<&EntityId>, cause: &str) {
    let Some(turn_id) = turn_id else {
        eprintln!("tumpel-supervisor: LineTurnLost: a waiting turn without a readable id is lost: {cause}");
        return;
    };
    eprintln!(
        "tumpel-supervisor: LineTurnLost: this supervisor fails waiting turn {}: {cause}",
        **turn_id
    );
    turn_failed(
        out,
        turn_id,
        TurnFailureReason::StorageFailed,
        format!(
            "this host could not read turn {} back from its line of waiting turns, so its harness never started: {cause}; send the turn again",
            **turn_id
        ),
    );
}

fn characters(start: &ChannelTurnStart) -> usize {
    start.prompt.chars().count() + start.goal.as_ref().map_or(0, |goal| goal.chars().count())
}

impl Line {
    #[must_use]
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            places: Arc::default(),
        }
    }

    fn places(&self) -> MutexGuard<'_, BTreeMap<i64, ChannelTurnStart>> {
        self.places.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn open(&self) -> rusqlite::Result<Connection> {
        let store = Connection::open(&self.path)?;
        store.execute_batch(
            "PRAGMA synchronous = EXTRA; CREATE TABLE IF NOT EXISTS line (number INTEGER PRIMARY KEY, turn_id TEXT NOT NULL, turn_start TEXT NOT NULL) STRICT",
        )?;
        Ok(store)
    }

    fn read_rows(&self, rows: &mut Vec<Row>) -> rusqlite::Result<String> {
        let store = self.open()?;
        let mut turns = store.prepare("SELECT number, turn_id, turn_start FROM line")?;
        for row in turns.query_map((), read_row)? {
            rows.push(row?);
        }
        if store.is_readonly("main")? {
            return Ok("SQLite can only read it".to_string());
        }
        store.query_row("PRAGMA quick_check(1)", (), |row| row.get(0))
    }

    fn stored(&self) -> Result<Stored, String> {
        let reading = |error: String| format!("reading {}: {error}", self.path.display());
        let mut rows = Vec::new();
        if !self.path.try_exists().map_err(|error| reading(error.to_string()))? {
            return Ok(Stored { rows, damage: None });
        }
        let damage = match self.read_rows(&mut rows) {
            Ok(checked) => (checked != "ok").then_some(checked),
            Err(error) if is_damage(&error) => Some(error.to_string()),
            Err(error) => return Err(reading(error.to_string())),
        };
        Ok(Stored {
            rows,
            damage: damage.map(|cause| format!("{} is damaged: {cause}", self.path.display())),
        })
    }

    pub(crate) fn load(&self, out: &Out) -> Result<Unread, String> {
        let Stored { rows, damage } = self.stored()?;
        if let Some(cause) = damage {
            for row in rows {
                turn_lost(out, row.turn_id.as_ref(), &cause);
            }
            return Ok(Unread::File(cause));
        }
        let mut unread = Vec::new();
        for row in rows {
            match row.start {
                Ok(start) => {
                    self.places().insert(row.number, start);
                }
                Err(cause) => {
                    turn_lost(out, row.turn_id.as_ref(), &cause);
                    unread.push(row.number);
                }
            }
        }
        Ok(Unread::Rows(unread))
    }

    pub(crate) fn forget(&self, unread: &Unread) -> Result<(), String> {
        match unread {
            Unread::Rows(numbers) => self.delete(numbers),
            Unread::File(cause) => self.set_aside(cause),
        }
    }

    fn set_aside(&self, cause: &str) -> Result<(), String> {
        let aside = self.path.with_extension("db.damaged");
        eprintln!(
            "tumpel-supervisor: LineLost: {cause}; this supervisor moves its line of waiting turns to {} and goes on with an empty one",
            aside.display()
        );
        std::fs::rename(&self.path, &aside)
            .map_err(|error| format!("moving {} to {}: {error}", self.path.display(), aside.display()))
    }

    pub(crate) fn check(&self) -> Result<&'static str, String> {
        let Stored { rows, damage } = self.stored()?;
        if damage.is_some() {
            return Ok("the file is damaged, so a start sets it aside");
        }
        for row in rows {
            row.start
                .map_err(|error| format!("waiting turn {} has an invalid record: {error}", row.number))?;
        }
        Ok("waiting turns decoded")
    }

    fn add(&self, start: ChannelTurnStart) -> anyhow::Result<()> {
        let mut places = self.places();
        if places.values().any(|waiting| waiting.turn_id == start.turn_id) {
            return Ok(());
        }
        let text = serde_json::to_string(&start)?;
        let number = match self.insert(&start.turn_id, &text) {
            Err(error) if places.is_empty() && is_damage(&error) => {
                self.set_aside(&error.to_string()).map_err(anyhow::Error::msg)?;
                self.insert(&start.turn_id, &text)?
            }
            inserted => inserted?,
        };
        places.insert(number, start);
        Ok(())
    }

    fn insert(&self, turn_id: &EntityId, turn_start: &str) -> rusqlite::Result<i64> {
        let store = self.open()?;
        store.execute(
            "INSERT INTO line (turn_id, turn_start) VALUES (?1, ?2)",
            (turn_id.as_str(), turn_start),
        )?;
        Ok(store.last_insert_rowid())
    }

    pub(crate) fn leave(&self, turn_ids: &[EntityId]) -> Result<(), String> {
        let mut places = self.places();
        let numbers: Vec<i64> = places
            .iter()
            .filter(|(_, start)| turn_ids.contains(&start.turn_id))
            .map(|(number, _)| *number)
            .collect();
        self.delete(&numbers)?;
        places.retain(|number, _| !numbers.contains(number));
        Ok(())
    }

    fn delete(&self, numbers: &[i64]) -> Result<(), String> {
        if numbers.is_empty() {
            return Ok(());
        }
        let delete = || {
            let mut store = self.open()?;
            let all = store.transaction()?;
            for number in numbers {
                all.execute("DELETE FROM line WHERE number = ?1", [number])?;
            }
            all.commit()
        };
        delete().map_err(|error: rusqlite::Error| format!("writing {}: {error}", self.path.display()))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.places().is_empty()
    }

    pub(crate) fn waits(&self, turn_id: &EntityId) -> bool {
        self.places().values().any(|start| start.turn_id == *turn_id)
    }

    pub(crate) fn heads(&self) -> Vec<Head> {
        let places = self.places();
        let mut heads: Vec<Head> = Vec::new();
        for start in places.values() {
            if heads.iter().any(|head| head.session_id == start.session_id) {
                continue;
            }
            heads.push(Head {
                session_id: start.session_id.clone(),
                memory_mib: mib(start.box_memory_mib.into()),
                disk_mib: mib(start.box_disk_mib.into()),
            });
        }
        heads
    }

    pub(crate) fn of_session(&self, session: &str) -> Vec<ChannelWaitingTurn> {
        let mut room = PROMPT_CHARACTERS;
        self.places()
            .values()
            .filter(|start| start.session_id.as_str() == session)
            .enumerate()
            .take_while(|(index, start)| {
                let left = room.checked_sub(characters(start));
                room = left.unwrap_or(0);
                *index == 0 || left.is_some()
            })
            .map(|(_, start)| waiting_turn(start))
            .collect()
    }

    fn read(&self, turn_ids: &[EntityId]) -> Vec<ChannelWaitingTurn> {
        self.places()
            .values()
            .filter(|start| turn_ids.contains(&start.turn_id))
            .map(waiting_turn)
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
            ChannelHostOrder::SnapshotRequest(_)
            | ChannelHostOrder::BoxTeardown(_)
            | ChannelHostOrder::BoxDiscard(_)
            | ChannelHostOrder::BoxSuspend(_)
            | ChannelHostOrder::SnapshotNotStored(_)
            | ChannelHostOrder::ClaudeSetupBoxOffer(_)
            | ChannelHostOrder::ClaudeSetupBoxCode(_)
            | ChannelHostOrder::ClaudeSetupBoxDiscard(_)
            | ChannelHostOrder::ReleasePublished(_) => Ok(()),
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
        let running: Vec<&EntityId> = turn_ids.iter().filter(|turn_id| self.harnesses.runs(turn_id)).collect();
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
