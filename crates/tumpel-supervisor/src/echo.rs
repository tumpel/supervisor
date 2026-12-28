use std::collections::VecDeque;
use std::future::{ready, Future, Pending};
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::sync::watch;
use tokio::time::Instant;
use tumpel_protocol::types::{
    ChannelTurnSteer, ChannelTurnSteerDelivered, ChannelTurnSteerDeliveredType, EntityId, GuestHello, GuestHelloType,
    GuestInput, GuestMessage, GuestSnapshotWritten, GuestSnapshotWrittenType, GuestTurnEnd, GuestTurnEndReason,
    GuestTurnEndType, GuestTurnLine, GuestTurnLineType, GuestTurnRepositoryReady, GuestTurnRepositoryReadyType,
    GuestTurnStart, Sequence, SupervisorHandoverBox, SupervisorHandoverMachine,
};

use crate::boot::{Boot, BootOrder};
use crate::bounded::bounded;
use crate::firecracker::{remove_leftovers, session_dir, OVERLAY_DRIVE};
use crate::lifecycle::{Guest, Machine, RestoreRecord, ScannedBoxes, Unstopped, Vmm};
use crate::pool::{Disk, Size, Tap, TapPool};
use crate::snapshot::Ext4Upper;
use crate::usage::HostStats;

const MEMORY_MIB: u32 = 65_536;
const DISK: Disk = Disk {
    total_mib: 1_048_576,
    free_mib: 1_048_576,
    written_mib: 0,
    suspended_mib: 0,
};
const EMPTY_TAR: [u8; 1024] = [0; 1024];
const EMPTY_TAR_SHA256: &str = "5f70bf18a086007016e948b04aed3b82103a36bea41755b6cddfaf10ace3c6ef";

fn guest_protocol() -> Option<NonZeroU32> {
    NonZeroU32::new(u32::from(tumpel_channel::GUEST_PROTOCOL_VERSION))
}

pub fn pool(box_size: Size) -> TapPool {
    let mut pool = TapPool::new(u64::from(MEMORY_MIB), box_size);
    pool.limit_devices(NonZeroU32::MIN);
    pool
}

pub fn report_room(stats: &mut HostStats) {
    stats.usage.memory_available_mib = i64::from(MEMORY_MIB);
    stats.usage.disk_budget_mib = i64::try_from(DISK.budget_mib()).unwrap_or(i64::MAX);
    stats.disk_room.disk_available_mib = i64::try_from(DISK.free_mib).unwrap_or(i64::MAX);
    stats.disk_room.disk_floor_mib = DISK.floor_mib();
}

pub struct Echo {
    data: PathBuf,
}

impl Echo {
    pub fn new(data: PathBuf) -> Self {
        Self { data }
    }
}

impl Vmm for Echo {
    type Machine = EchoMachine;
    type Upper = Ext4Upper;

    fn imageless(&self, order: &BootOrder) -> Result<Option<Boot>, String> {
        let (harness, harness_version) = order.harness();
        serde_json::from_value(json!({
            "imageDigest": "0".repeat(64),
            "kernelUrl": "https://echo.invalid/kernel",
            "kernelDigest": "0".repeat(64),
            "baseRootfsUrl": "https://echo.invalid/rootfs",
            "baseRootfsDigest": "0".repeat(64),
            "harness": {
                "harness": harness,
                "harnessVersion": harness_version,
                "protocol": "ClaudeStreamJson",
                "command": ["echo"],
                "workingDirectory": "/",
                "cloneSeconds": 1,
                "environment": { "PATH": "/", "HOME": "/", "LANG": "C.UTF-8" },
                "fixedVariables": [],
            },
            "components": [],
        }))
        .map(|manifest| Some(Boot::Full(manifest)))
        .map_err(|error| format!("the image the echo stands in for does not fit the contract: {error}"))
    }

    fn machine(&self, session_id: &EntityId, _: &Tap) -> Result<EchoMachine, String> {
        Ok(EchoMachine {
            session: session_dir(&self.data, session_id)?,
        })
    }

    fn reattach(
        &self,
        session_id: &EntityId,
        tap: &Tap,
        handed: &SupervisorHandoverMachine,
    ) -> Result<(EchoMachine, EchoGuest), String> {
        let guest = if handed.guest_buffer.is_empty() {
            EchoGuest::default()
        } else {
            serde_json::from_str(&handed.guest_buffer)
                .map_err(|error| format!("reading the turn the echo handed over: {error}"))?
        };
        Ok((self.machine(session_id, tap)?, guest))
    }

    fn retained_memory(&self, _: &SupervisorHandoverBox) -> Result<NonZeroU32, String> {
        Ok(NonZeroU32::MIN)
    }

    fn booted_disk(&self, _: &EntityId) -> Result<NonZeroU32, String> {
        Ok(NonZeroU32::MIN)
    }

    fn disk(&self, _: &[String]) -> Result<Disk, String> {
        Ok(DISK)
    }

    fn discard(&self, _: &SupervisorHandoverMachine) {}

    fn end_unclaimed(&self, _: &[u8]) -> Result<Vec<Unstopped>, String> {
        Ok(Vec::new())
    }

    fn scan(&self) -> Result<ScannedBoxes, String> {
        Ok(Vec::new())
    }

    fn remove_leftovers(&self, boxes: &[u8], sessions: &[EntityId]) -> Result<(), String> {
        remove_leftovers(&self.data, boxes, sessions)
    }

    fn open_upper(&self, drive: &Path) -> Result<Ext4Upper, String> {
        Ext4Upper::load(drive)
    }

    fn copy_snapshot(&self, _: &Path, _: &EntityId, to: &Path, _: u64) -> Result<u64, String> {
        std::fs::write(to, EMPTY_TAR).map_err(|error| format!("writing {}: {error}", to.display()))?;
        Ok(EMPTY_TAR.len() as u64)
    }

    fn frozen(&self, _: &Path) -> Result<bool, String> {
        Ok(true)
    }

    fn staging(&self, session_id: &EntityId) -> Result<PathBuf, String> {
        session_dir(&self.data, session_id)
    }

    fn image_cache(&self) -> PathBuf {
        self.data.join("images")
    }

    fn kvm_refused(&self) -> watch::Receiver<Option<String>> {
        watch::channel(None).1
    }

    fn data_dir(&self) -> PathBuf {
        self.data.clone()
    }
}

pub struct EchoMachine {
    session: PathBuf,
}

impl EchoMachine {
    fn greet(&self, boot: &Boot) -> Result<GuestHello, String> {
        let drive = self.drive();
        std::fs::create_dir_all(&self.session)
            .and_then(|()| std::fs::write(&drive, "echo"))
            .map_err(|error| format!("writing {}: {error}", drive.display()))?;
        Ok(GuestHello {
            harness: bounded("the harness of the echo", boot.harness().harness.to_string())?,
            harness_version: bounded(
                "the harness version of the echo",
                boot.harness().harness_version.to_string(),
            )?,
            last_line_seq: Sequence(0),
            protocol_version: guest_protocol().ok_or("this supervisor names no guest protocol")?,
            type_: GuestHelloType::GuestHello,
        })
    }
}

impl Machine for EchoMachine {
    type Guest = EchoGuest;
    type Exit = Pending<Result<(), String>>;

    fn start(
        &mut self,
        boot: &Boot,
        _: Option<&Path>,
    ) -> impl Future<Output = Result<(EchoGuest, GuestHello), String>> + Send {
        ready(self.greet(boot).map(|hello| (EchoGuest::default(), hello)))
    }

    fn pause(&mut self) -> impl Future<Output = Result<(), String>> + Send {
        ready(Ok(()))
    }

    fn resume(&mut self) -> impl Future<Output = Result<(), String>> + Send {
        ready(Ok(()))
    }

    fn drive(&self) -> PathBuf {
        self.session.join(OVERLAY_DRIVE)
    }

    fn guest_protocol_version(&self) -> Option<NonZeroU32> {
        guest_protocol()
    }

    fn stop(self) -> impl Future<Output = Result<String, String>> + Send {
        ready(Ok("never ran, this is the echo".to_string()))
    }

    fn console_tail(&self) -> String {
        String::new()
    }

    fn instance_started(&self) -> Option<Instant> {
        None
    }

    fn clear_console(&mut self) {}

    fn restore_records(&self) -> watch::Receiver<Vec<RestoreRecord>> {
        watch::channel(Vec::new()).1
    }

    fn hand_over(self, guest: EchoGuest) -> Result<SupervisorHandoverMachine, (Self, String)> {
        serde_json::to_string(&guest)
            .map_err(|error| format!("writing the turn the echo hands over: {error}"))
            .and_then(handover)
            .map_err(|error| (self, error))
    }

    fn record(&self) -> Result<SupervisorHandoverMachine, String> {
        handover(String::new())
    }

    fn reconnect(&mut self, _: &mut EchoGuest) -> impl Future<Output = Result<(), String>> + Send {
        ready(Ok(()))
    }

    fn exit(&self) -> Self::Exit {
        std::future::pending()
    }

    fn in_slice(&self, _: &str) -> bool {
        false
    }
}

fn handover(guest: String) -> Result<SupervisorHandoverMachine, String> {
    Ok(SupervisorHandoverMachine {
        api_socket: bounded("the echo's API socket", "echo")?,
        console_tail: bounded("the echo's console", "")?,
        guest_buffer: bounded("the turn the echo hands over", guest)?,
        guest_fd: -1,
        guest_protocol_version: guest_protocol(),
        process_id: NonZeroU32::MIN,
        stderr_fd: -1,
        stdout_fd: -1,
        vsock: bounded("the echo's vsock", "echo")?,
    })
}

#[derive(Default, Deserialize, Serialize)]
pub struct EchoGuest {
    turn: Option<EchoTurn>,
    outbox: VecDeque<GuestMessage>,
}

#[derive(Deserialize, Serialize)]
struct EchoTurn {
    turn_id: EntityId,
    last_line_seq: i64,
    steers: Vec<EntityId>,
}

impl EchoTurn {
    fn line(&mut self, line: &Value) -> Result<GuestMessage, String> {
        self.last_line_seq += 1;
        Ok(GuestTurnLine {
            line_seq: Sequence(self.last_line_seq),
            text: bounded("the echoed line", line.to_string())?,
            turn_id: self.turn_id.clone(),
            type_: GuestTurnLineType::TurnLine,
        }
        .into())
    }

    fn echo(&mut self, prompt: &str) -> Result<Vec<GuestMessage>, String> {
        prompt
            .lines()
            .map(|line| {
                self.line(&json!({
                    "type": "assistant",
                    "message": { "role": "assistant", "content": [{ "type": "text", "text": line }] },
                }))
            })
            .collect()
    }

    fn end(self, reason: GuestTurnEndReason, detail: &str) -> Result<GuestMessage, String> {
        Ok(GuestTurnEnd {
            credential_file: None,
            detail: bounded("the echo's turn end", detail)?,
            last_line_seq: Sequence(self.last_line_seq),
            metrics: Vec::new(),
            plan_limit_resets_at: None,
            reason,
            turn_id: self.turn_id,
            type_: GuestTurnEndType::TurnEnd,
            warning: None,
        }
        .into())
    }

    fn done(mut self) -> Result<[GuestMessage; 2], String> {
        let result = self.line(&json!({
            "type": "result",
            "subtype": "success",
            "is_error": false,
            "result": "echo: done",
            "model_usage_since_last_result": {},
        }))?;
        Ok([result, self.end(GuestTurnEndReason::Completed, "")?])
    }
}

impl EchoGuest {
    fn answer(&mut self, input: &GuestInput) -> Result<(), String> {
        match input {
            GuestInput::GuestTurnStart(start) => self.start(start),
            GuestInput::ChannelTurnSteer(steer) => self.steer(steer),
            GuestInput::GuestTurnCancel(_) => {
                if let Some(turn) = self.turn.take() {
                    self.outbox
                        .push_back(turn.end(GuestTurnEndReason::Cancelled, "echo: stopped")?);
                }
                Ok(())
            }
            GuestInput::GuestSnapshotCapture(capture) => {
                let written = GuestSnapshotWritten {
                    digest: bounded("the echo's snapshot digest", EMPTY_TAR_SHA256)?,
                    size_bytes: NonZeroU64::new(EMPTY_TAR.len() as u64).ok_or("the echo's snapshot is empty")?,
                    snapshot_id: capture.snapshot_id.clone(),
                    type_: GuestSnapshotWrittenType::SnapshotWritten,
                };
                self.outbox.push_back(written.into());
                Ok(())
            }
            GuestInput::GuestClaudeSetupStart(_)
            | GuestInput::GuestClaudeSetupCode(_)
            | GuestInput::Unrecognised(_) => {
                Err("the echo only runs turns; use a host with boxes for this".to_string())
            }
        }
    }

    fn start(&mut self, start: &GuestTurnStart) -> Result<(), String> {
        let mut turn = EchoTurn {
            turn_id: start.turn_id.clone(),
            last_line_seq: start.last_line_seq.0,
            steers: Vec::new(),
        };
        let ready = GuestTurnRepositoryReady {
            prebuild_input_digest: None,
            turn_id: start.turn_id.clone(),
            type_: GuestTurnRepositoryReadyType::TurnRepositoryReady,
        };
        self.outbox.push_back(ready.into());
        self.outbox.extend(turn.echo(&start.prompt)?);
        if start.prompt.starts_with("wait") {
            self.turn = Some(turn);
        } else if start.prompt.trim() == "fail" {
            self.outbox
                .push_back(turn.end(GuestTurnEndReason::HarnessExited, "echo: fail")?);
        } else {
            self.outbox.extend(turn.done()?);
        }
        Ok(())
    }

    fn steer(&mut self, steer: &ChannelTurnSteer) -> Result<(), String> {
        let Some(turn) = self.turn.as_mut().filter(|turn| turn.turn_id == steer.turn_id) else {
            return Ok(());
        };
        let delivered = ChannelTurnSteerDelivered {
            steer_id: steer.steer_id.clone(),
            turn_id: steer.turn_id.clone(),
            type_: ChannelTurnSteerDeliveredType::TurnSteerDelivered,
        };
        self.outbox.push_back(delivered.into());
        if turn.steers.contains(&steer.steer_id) {
            return Ok(());
        }
        turn.steers.push(steer.steer_id.clone());
        self.outbox.extend(turn.echo(&steer.prompt)?);
        if steer.prompt.trim() == "end" {
            if let Some(turn) = self.turn.take() {
                self.outbox.extend(turn.done()?);
            }
        }
        Ok(())
    }
}

impl Guest for EchoGuest {
    fn send(&mut self, input: &GuestInput) -> impl Future<Output = Result<(), String>> + Send {
        ready(self.answer(input))
    }

    async fn receive(&mut self) -> Result<GuestMessage, String> {
        match self.outbox.pop_front() {
            Some(message) => Ok(message),
            None => std::future::pending().await,
        }
    }

    fn between_frames(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests;
