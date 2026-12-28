use serde_json::{json, Value};
use tokio::sync::mpsc::unbounded_channel;
use tumpel_protocol::types::{ChannelOrder, EntityId};

use super::{Harnesses, Line, Orders, FILE};
use crate::exchange::Cancels;

pub(crate) fn orders(state: &std::path::Path) -> Orders {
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

#[test]
fn the_line_reads_back_in_order_after_a_restart_with_each_turn_once() {
    let state = state("restart");
    let old = orders(&state);
    for number in 1..=12 {
        let start = start(&format!("turn-{number}"), "session-1", "one");
        assert_eq!(answer(&old, &start)["type"], "OrderTaken");
        assert_eq!(answer(&old, &start)["type"], "OrderTaken");
    }
    old.line.go(&id("turn-1"), &[id("turn-1"), id("turn-2")]);
    old.line
        .started(&id("turn-1"))
        .expect("the started turns leave the disk");
    old.line.go(&id("turn-3"), &[id("turn-3")]);

    let new = Line::new(state.join(FILE));
    new.load().expect("the line reads back");

    let left: Vec<String> = (3..=12).map(|number| format!("turn-{number}")).collect();
    assert_eq!(waiting(&new, "session-1"), left);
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
