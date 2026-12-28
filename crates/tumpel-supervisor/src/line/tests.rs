use std::path::Path;

use rusqlite::Connection;
use serde_json::{json, Value};
use tokio::sync::mpsc::unbounded_channel;
use tumpel_protocol::types::{ChannelOrder, EntityId};

use super::{Harnesses, Line, Orders, FILE};
use crate::exchange::Cancels;

pub(crate) fn orders(state: &Path) -> Orders {
    Orders {
        line: Line::new(state.join(FILE)),
        harnesses: Harnesses::default(),
        cancels: Cancels::default(),
        out: unbounded_channel().0,
    }
}

fn state(name: &str) -> std::path::PathBuf {
    let state = std::env::temp_dir().join(format!("tumpel-line-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&state);
    std::fs::create_dir_all(&state).expect("the state directory is created");
    state
}

pub(crate) fn order(order: &Value) -> ChannelOrder {
    serde_json::from_value(json!({ "type": "Order", "orderId": "order-1", "order": order })).expect("an Order")
}

pub(crate) fn start(turn_id: &str, session_id: &str, prompt: &str) -> Value {
    json!({
        "type": "TurnStart", "turnId": turn_id, "sessionId": session_id, "prompt": prompt,
        "boxMemoryMib": 4096, "boxDiskMib": 32768
    })
}

fn answer(orders: &Orders, sent: &Value) -> Value {
    serde_json::to_value(orders.answer(order(sent)).expect("an answer")).expect("a JSON answer")
}

fn id(id: &str) -> EntityId {
    id.try_into().expect("an id")
}

fn waiting(line: &Line, session: &str) -> Vec<String> {
    line.of_session(session)
        .iter()
        .map(|turn| turn.turn_id.to_string())
        .collect()
}

pub(crate) fn spoil_first_row(state: &Path) {
    let changed = Connection::open(state.join(FILE))
        .and_then(|store| store.execute("UPDATE line SET turn_start = '{' WHERE number = 1", ()))
        .expect("the line takes a bad row");
    assert_eq!(changed, 1);
}

fn overwrite(state: &Path, at: usize, bytes: &[u8]) {
    let path = state.join(FILE);
    let mut file = std::fs::read(&path).expect("the line");
    file[at..at + bytes.len()].copy_from_slice(bytes);
    std::fs::write(&path, file).expect("a damaged line");
}

pub(crate) fn spoil_last_page(state: &Path) {
    let size = std::fs::read(state.join(FILE)).expect("the line").len();
    overwrite(state, size - 4096, &[0xff; 4096]);
}

#[test]
fn a_turn_that_cannot_be_read_fails_at_every_start_until_the_line_forgets_it() {
    for (name, spoil) in [
        ("bad-row", spoil_first_row as fn(&Path)),
        ("bad-page", spoil_last_page as fn(&Path)),
    ] {
        let state = state(name);
        let before = orders(&state);
        for number in 1..=12 {
            answer(
                &before,
                &start(&format!("turn-{number}"), "session-1", &"a".repeat(3000)),
            );
        }
        spoil(&state);
        let line = Line::new(state.join(FILE));
        let load = || {
            let (out, mut sent) = unbounded_channel();
            let unread = line.load(&out).expect("the line reads");
            (unread, std::iter::from_fn(|| sent.try_recv().ok()).count())
        };

        let (_, failed) = load();
        assert!(failed > 0, "{name}");
        let (unread, again) = load();
        assert_eq!(again, failed, "{name}");
        line.forget(&unread).expect("the line forgets them");
        assert_eq!(load().1, 0, "{name}");
    }
}

#[test]
fn a_line_with_one_damaged_byte_in_its_head_passes_the_check_and_a_start_sets_it_aside() {
    for (name, damaged) in [("format", 5), ("version", 3), ("table", b'x')] {
        let state = state(name);
        answer(&orders(&state), &start("turn-1", "session-1", "one"));
        let head = std::fs::read(state.join(FILE)).expect("the line");
        let at = match name {
            "format" => 47,
            "version" => 18,
            _ => head
                .windows(10)
                .position(|text| text == b"turn_start")
                .expect("the column in the table definition"),
        };
        overwrite(&state, at, &[damaged]);
        let started = orders(&state);

        assert!(started.line.check().is_ok(), "{name}");
        let unread = started.line.load(&unbounded_channel().0).expect("a start goes on");
        started.line.forget(&unread).expect("the file moves");

        assert!(state.join("line.db.damaged").exists(), "{name}");
        let taken = answer(&started, &start("turn-2", "session-1", "two"));
        assert_eq!(taken["type"], "OrderTaken", "{name}: {taken}");
    }
}

#[test]
fn a_line_that_breaks_while_it_is_empty_still_takes_the_next_turn() {
    let state = state("breaks");
    let orders = orders(&state);
    answer(&orders, &start("turn-1", "session-1", "one"));
    std::fs::write(state.join(FILE), "no database").expect("a damaged file");
    let refused = answer(&orders, &start("turn-2", "session-1", "two"));
    assert_eq!(
        refused["reason"], "LineNotStored",
        "turn-1 still waits in that file: {refused}"
    );
    orders.line.places().clear();

    let taken = answer(&orders, &start("turn-2", "session-1", "two"));

    assert_eq!(taken["type"], "OrderTaken", "{taken}");
    assert_eq!(waiting(&orders.line, "session-1"), ["turn-2"]);
}

#[test]
fn a_locked_line_keeps_its_turns_and_reads_back_at_the_next_try() {
    let state = state("locked");
    answer(&orders(&state), &start("turn-1", "session-1", "one"));
    let other = Connection::open(state.join(FILE)).expect("the line");
    other.execute_batch("BEGIN EXCLUSIVE").expect("the lock");
    let (out, mut sent) = unbounded_channel();
    let line = Line::new(state.join(FILE));

    let locked = line.load(&out).expect_err("a locked line does not read");

    assert!(locked.contains("database is locked"), "{locked}");
    other.execute_batch("COMMIT").expect("the lock goes");
    line.load(&out).expect("the line reads");
    assert_eq!(waiting(&line, "session-1"), ["turn-1"]);
    assert!(sent.try_recv().is_err(), "no turn fails");
}

#[test]
fn the_line_reads_back_in_order_after_a_restart_with_each_turn_once() {
    let state = state("restart");
    let old = orders(&state);
    for number in 1..=12 {
        let start = start(&format!("turn-{number}"), "session-1", "one");
        assert_eq!(answer(&old, &start)["type"], "OrderTaken");
        assert_eq!(answer(&old, &start)["type"], "OrderTaken");
    }
    old.line
        .leave(&[id("turn-1"), id("turn-2")])
        .expect("the turns leave the disk");

    let new = Line::new(state.join(FILE));
    new.load(&unbounded_channel().0).expect("the line reads");

    let left: Vec<String> = (3..=12).map(|number| format!("turn-{number}")).collect();
    assert_eq!(waiting(&new, "session-1"), left);
}

#[test]
fn the_check_before_an_update_refuses_a_line_this_version_cannot_read() {
    let state = state("check");
    let orders = orders(&state);
    assert!(orders.line.check().is_ok());
    answer(&orders, &start("turn-1", "session-1", "one"));
    assert!(orders.line.check().is_ok());

    spoil_first_row(&state);

    let refused = orders.line.check().expect_err("a bad row is refused");
    assert!(refused.starts_with("waiting turn 1 has an invalid record"), "{refused}");
}

#[test]
fn one_question_holds_as_many_prompts_as_fit_one_prompt() {
    let orders = orders(&state("fits"));
    let half = "a".repeat(50_000);
    for turn_id in ["turn-1", "turn-2", "turn-3"] {
        answer(&orders, &start(turn_id, "session-1", &half));
    }
    answer(&orders, &start("turn-4", "session-2", "one"));

    assert_eq!(waiting(&orders.line, "session-1"), ["turn-1", "turn-2"]);
    assert_eq!(waiting(&orders.line, "session-2"), ["turn-4"]);
}

#[test]
fn a_line_that_cannot_be_written_refuses_the_turn() {
    let state = state("unwritable");
    std::fs::create_dir_all(state.join(FILE)).expect("a folder in the way of the database");

    let refused = answer(&orders(&state), &start("turn-1", "session-1", "one"));

    assert_eq!(refused["reason"], "LineNotStored", "{refused}");
}

#[test]
fn a_steer_reaches_only_a_running_harness_that_takes_it() {
    let orders = orders(&state("steer"));
    let mut steers = orders.harnesses.open(&id("turn-1"), true);
    let _deaf = orders.harnesses.open(&id("turn-2"), false);
    let steer =
        |turn_id: &str| json!({ "type": "TurnSteer", "turnId": turn_id, "steerId": "steer-1", "prompt": "use pnpm" });

    assert_eq!(answer(&orders, &steer("turn-1"))["type"], "OrderTaken");
    assert_eq!(*steers.try_recv().expect("the steer").steer_id, *"steer-1");
    assert_eq!(answer(&orders, &steer("turn-2"))["reason"], "Unsupported");
    assert_eq!(answer(&orders, &steer("turn-3"))["reason"], "NotRunning");
    drop(steers);
    assert_eq!(answer(&orders, &steer("turn-1"))["reason"], "NotRunning");
}
