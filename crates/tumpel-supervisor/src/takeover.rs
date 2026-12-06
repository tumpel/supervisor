use std::num::NonZeroU32;

use tumpel_api::types::{BoxRetention, ChannelBoxHold, EntityId};

#[derive(Clone, Debug, PartialEq)]
pub struct Scanned {
    pub index: u8,
    pub session_id: EntityId,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Adopted {
    pub index: u8,
    pub session_id: EntityId,
    pub box_id: EntityId,
    pub box_retention: BoxRetention,
    pub idle_seconds: NonZeroU32,
    pub dirty: bool,
    pub crashed_turn: Option<EntityId>,
}

#[derive(Debug, Default, PartialEq)]
pub struct Plan {
    pub adopt: Vec<Adopted>,
    pub keep: Vec<u8>,
    pub stop: Vec<u8>,
    pub gone: Vec<(EntityId, EntityId)>,
}

#[must_use]
pub fn plan(scanned: &[Scanned], holds: Option<&[ChannelBoxHold]>, ended: &[EntityId]) -> Plan {
    let Some(holds) = holds else {
        return Plan {
            keep: scanned.iter().map(|vm| vm.index).collect(),
            ..Plan::default()
        };
    };
    let mut unmatched: Vec<&ChannelBoxHold> = holds.iter().collect();
    let mut plan = Plan::default();
    for vm in scanned {
        let Some(at) = unmatched.iter().position(|hold| hold.session_id == vm.session_id) else {
            plan.stop.push(vm.index);
            continue;
        };
        let hold = unmatched.remove(at);
        if matches!(hold.box_retention, BoxRetention::Unrecognised(_)) {
            plan.keep.push(vm.index);
            continue;
        }
        plan.adopt.push(Adopted {
            index: vm.index,
            session_id: hold.session_id.clone(),
            box_id: hold.box_id.clone(),
            box_retention: hold.box_retention.clone(),
            idle_seconds: hold.idle_seconds,
            dirty: !hold.snapshot_current || hold.turn.is_some(),
            crashed_turn: hold
                .turn
                .as_ref()
                .map(|turn| turn.turn_id.clone())
                .filter(|turn_id| !ended.contains(turn_id)),
        });
    }
    plan.gone = unmatched
        .into_iter()
        .map(|hold| (hold.session_id.clone(), hold.box_id.clone()))
        .collect();
    plan
}

#[cfg(test)]
mod tests;
