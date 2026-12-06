use std::num::NonZeroU32;

use serde_json::json;
use tumpel_api::types::{BoxRetention, ChannelBoxHold, EntityId};

use super::{plan, Adopted, Plan, Scanned};

fn id(value: &str) -> EntityId {
    EntityId::try_from(value).expect("id")
}

fn vm(index: u8, session: &str) -> Scanned {
    Scanned {
        index,
        session_id: id(session),
    }
}

fn holds(value: serde_json::Value) -> Vec<ChannelBoxHold> {
    serde_json::from_value(value).expect("holds")
}

#[test]
fn a_welcome_without_holds_keeps_every_scanned_vm_and_stops_none() {
    let scanned = [vm(0, "ses-1"), vm(3, "ses-2")];
    assert_eq!(
        plan(&scanned, None, &[]),
        Plan {
            keep: vec![0, 3],
            ..Plan::default()
        }
    );
}

#[test]
fn a_welcome_with_an_empty_list_stops_every_scanned_vm() {
    let scanned = [vm(0, "ses-1"), vm(3, "ses-2")];
    assert_eq!(
        plan(&scanned, Some(&[]), &[]),
        Plan {
            stop: vec![0, 3],
            ..Plan::default()
        }
    );
}

#[test]
fn each_vm_matches_its_hold_by_session_and_the_rest_stop_or_answer_box_gone() {
    let scanned = [
        vm(0, "ses-warm"),
        vm(1, "ses-ended"),
        vm(2, "ses-running"),
        vm(3, "ses-future"),
        vm(4, "ses-stray"),
    ];
    let holds = holds(json!([
        {"sessionId": "ses-warm", "boxId": "box-warm", "boxRetention": "Auto", "idleSeconds": 900, "snapshotCurrent": true},
        {"sessionId": "ses-ended", "boxId": "box-ended", "boxRetention": "Warm", "idleSeconds": 600, "snapshotCurrent": true,
            "turn": {"turnId": "turn-ended", "deadline": "2026-12-06T12:00:00Z", "cancelPending": false}},
        {"sessionId": "ses-running", "boxId": "box-running", "boxRetention": "Off", "idleSeconds": 300, "snapshotCurrent": true,
            "turn": {"turnId": "turn-running", "deadline": "2026-12-06T12:00:00Z", "cancelPending": true}},
        {"sessionId": "ses-future", "boxId": "box-future", "boxRetention": "Someday", "idleSeconds": 900, "snapshotCurrent": true},
        {"sessionId": "ses-vanished", "boxId": "box-vanished", "boxRetention": "Auto", "idleSeconds": 900, "snapshotCurrent": false},
    ]));
    let adopted =
        |index, session: &str, box_id: &str, box_retention, idle, dirty, crashed_turn: Option<&str>| Adopted {
            index,
            session_id: id(session),
            box_id: id(box_id),
            box_retention,
            idle_seconds: NonZeroU32::new(idle).expect("idle"),
            dirty,
            crashed_turn: crashed_turn.map(id),
        };
    assert_eq!(
        plan(&scanned, Some(&holds), &[id("turn-ended")]),
        Plan {
            adopt: vec![
                adopted(0, "ses-warm", "box-warm", BoxRetention::Auto, 900, false, None),
                adopted(1, "ses-ended", "box-ended", BoxRetention::Warm, 600, true, None),
                adopted(
                    2,
                    "ses-running",
                    "box-running",
                    BoxRetention::Off,
                    300,
                    true,
                    Some("turn-running")
                ),
            ],
            keep: vec![3],
            stop: vec![4],
            gone: vec![(id("ses-vanished"), id("box-vanished"))],
        }
    );
}
