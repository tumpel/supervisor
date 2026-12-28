use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::io::{Cursor, Read};
use std::num::NonZeroU32;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::json;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{oneshot, Notify};
use tumpel_channel::{Ask, Key};
use tumpel_protocol::types::{
    BoxRetention, ChannelBoxTeardownFailureReason, ChannelChunkPlacement, ChannelHostMessage, ChannelPackUrl,
    ChannelRestoreChunks, ChannelRestoreDownloads, ChannelRestoreDownloadsType, ChannelSnapshotDownload,
    ChannelSnapshotFailureReason, ChannelTurnClaimed, ChannelTurnClaimedType, ChannelTurnWithdrawn,
    ChannelTurnWithdrawnType, EntityId, GuestHarnessProtocol, GuestHello, GuestInput, GuestMessage, Sequence,
    SupervisorChannelState, SupervisorHandover, SupervisorHandoverBox, SupervisorHandoverBoxState,
    SupervisorHandoverCommand, SupervisorHandoverMachine, SupervisorHandoverSnapshot, SupervisorHandoverSnapshotKind,
    SupervisorHandoverTeardown, SupervisorHandoverTeardownKind, TurnFailureReason,
};

use super::{
    oom_sentence, restore_budget, takes_steers, victim, BoxTurn, Budgets, Command, Guest, Input, Left, Lifecycle,
    LiveBox, Machine, Outgoing, Parked, Running, ScannedBoxes, Settings, SetupCommand, SliceSample, Slot,
    SnapshotOrder, Startup, Taken, TeardownOrder, Unstopped, Victim, Vmm,
};
use crate::boot::{BootOrder, Holds};
use crate::dir;
use crate::exchange::{current_id, rewire, v56, Answer, Answers, Cancels};
use crate::firecracker::{OVERLAY_DRIVE, PREBUILD_LAYER};
use crate::images::ImageOrder;
use crate::line::{Line, Orders};
use crate::pool::{Disk, Held, Size, Tally, Tap, TapPool};
use crate::pressure::Reading;
use crate::snapshot::{decode_layout, decode_root, Base, Entry, Ext4Upper, Kind, Layout, Place, Scan, Stored, Upper};
use crate::store::{HttpStore, Store, TransferError};
use crate::telemetry::BoxGuest;
use crate::test_http::{backed_off, Fault, ObjectServer, Seen, BUCKET};

mod line;
mod scenarios;

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Harness {
    Echo,
    PlanRefusal {
        end_reason: &'static str,
        resets_at: Option<&'static str>,
    },
    Quota,
    Reader,
    Silent,
    StallsAfterFirstLine,
    SlowClone,
    SlowLine,
    HangsCloning,
    Gated,
    RefusesClone,
}

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum Boot {
    Works,
    Slow,
    Hangs,
    OldImage,
    NewImage,
    GuestWithoutOptionalModel,
    RefusesHandover,
    RefusesHandoverAndStop,
    DiesAtPause,
    DiesAtResume,
    FailsResume,
    FailsBind,
    Extracts,
    StopsExtracting,
    LateRecord,
    LaunchesSlowlyThenHangs,
    HangsBeforeInstanceStart,
    FailsStop,
    ConsoleDuringTurn,
}

impl Boot {
    fn guest_protocol(self) -> u32 {
        let current = u32::from(tumpel_channel::GUEST_PROTOCOL_VERSION);
        match self {
            Self::OldImage => 1,
            Self::GuestWithoutOptionalModel => 22,
            Self::NewImage => current + 1,
            _ => current,
        }
    }
}

type Files = BTreeMap<Vec<u8>, (Entry, Vec<u8>)>;

#[derive(Clone)]
struct Tree(Files);

impl Upper for Tree {
    fn scan(&self) -> Result<Scan, String> {
        Ok(self
            .0
            .iter()
            .map(|(path, (found, _))| (path.clone(), found.clone()))
            .collect())
    }

    fn open(&self, path: &[u8]) -> Result<Box<dyn Read + '_>, String> {
        let (_, text) = self.0.get(path).ok_or("no such file")?;
        if path.starts_with(b"root/slow") {
            std::thread::sleep(SLOW_CUT);
        }
        Ok(Box::new(Cursor::new(text.clone())))
    }
}

type Drives = Arc<Mutex<HashMap<PathBuf, Files>>>;
type Log = Arc<Mutex<Vec<String>>>;
type Hands = Arc<Mutex<HashMap<i32, (MemoryGuest, NonZeroU32)>>>;
type Sizes = Arc<Mutex<HashMap<String, Size>>>;
type Ended = Arc<tokio::sync::watch::Sender<BTreeSet<String>>>;

async fn ended(mut ended: tokio::sync::watch::Receiver<BTreeSet<String>>, session: String) {
    if ended.wait_for(|ended| ended.contains(&session)).await.is_err() {
        std::future::pending::<()>().await;
    }
}

fn note(log: &Log, event: String) {
    log.lock().expect("log").push(event);
}

pub(crate) struct GuestLink {
    received: tokio::sync::watch::Sender<Vec<String>>,
    frames: tokio::sync::broadcast::Sender<GuestMessage>,
}

impl Default for GuestLink {
    fn default() -> Self {
        Self {
            received: tokio::sync::watch::Sender::default(),
            frames: tokio::sync::broadcast::Sender::new(16),
        }
    }
}

impl GuestLink {
    pub(crate) fn sends(&self, frame: serde_json::Value) {
        self.frames.send(message(frame)).expect("a guest in a box");
    }

    pub(crate) async fn received(&self, inputs: usize) -> Vec<String> {
        let mut received = self.received.subscribe();
        let seen = tokio::time::timeout(
            Duration::from_secs(5),
            received.wait_for(|received| received.len() >= inputs),
        )
        .await
        .expect("the guest receives its inputs within five seconds")
        .expect("an open link");
        seen.to_vec()
    }
}

struct MemoryGuest {
    link: Arc<GuestLink>,
    frames: tokio::sync::broadcast::Receiver<GuestMessage>,
    harness: Harness,
    log: Log,
    drive: PathBuf,
    drives: Drives,
    lines: i64,
    pending: VecDeque<GuestMessage>,
    ready_at: Option<tokio::time::Instant>,
    mid_frame: Option<tokio::time::Instant>,
    session: String,
    ended: Ended,
    line_gate: Arc<tokio::sync::Semaphore>,
}

fn message(value: serde_json::Value) -> GuestMessage {
    serde_json::from_value(value).expect("a guest message")
}

fn work_tar(session: &str) -> Vec<u8> {
    let text = format!("commit of {session}\n").into_bytes();
    let mut header = tar::Header::new_gnu();
    header.set_size(text.len() as u64);
    header.set_mode(0o644);
    header.set_uid(0);
    header.set_gid(0);
    header.set_mtime(1);
    let mut tar = tar::Builder::new(Vec::new());
    tar.append_data(&mut header, "var/lib/tumpel/work/head", text.as_slice())
        .expect("a tar entry");
    tar.into_inner().expect("a tar")
}

impl MemoryGuest {
    fn capture(&mut self, snapshot_id: &EntityId) {
        note(&self.log, format!("capture {}", **snapshot_id));
        let text = work_tar(&self.session);
        let digest = crate::snapshot::hex(ring::digest::digest(&ring::digest::SHA256, &text).as_ref());
        self.pending.push_back(message(json!({
            "type": "SnapshotWritten", "snapshotId": **snapshot_id, "digest": digest, "sizeBytes": text.len()
        })));
        let found = Entry {
            kind: Kind::File {
                size: text.len() as u64,
            },
            mode: 0o644,
            uid: 0,
            gid: 0,
            mtime: 1,
            mtime_nanos: 0,
        };
        self.drives
            .lock()
            .expect("drives")
            .entry(self.drive.clone())
            .or_default()
            .insert(format!("snapshot/{}", **snapshot_id).into_bytes(), (found, text));
    }

    fn send_now(&mut self, input: &GuestInput) {
        if let GuestInput::GuestSnapshotCapture(capture) = input {
            self.capture(&capture.snapshot_id);
            return;
        }
        if let GuestInput::GuestTurnCancel(cancel) = input {
            note(&self.log, format!("cancel {}", *cancel.turn_id));
        }
        if let (GuestInput::GuestTurnCancel(cancel), Harness::StallsAfterFirstLine) = (input, self.harness) {
            self.pending.push_back(message(json!({
                "type": "TurnEnd", "turnId": *cancel.turn_id, "reason": "Cancelled", "lastLineSeq": self.lines,
                "detail": "the host cancelled the turn", "credentialFile": "refreshed"
            })));
        }
        let GuestInput::GuestTurnStart(start) = input else {
            return;
        };
        if start.turn_id.starts_with("late") {
            note(&self.log, format!("start {}", *start.turn_id));
        }
        for tool in &start.tools {
            note(&self.log, format!("tool {} {}", tool.name, tool.content));
        }
        self.lines = start.last_line_seq.0;
        self.ready_at = Some(tokio::time::Instant::now() + SLOW_CLONE);
        if self.harness == Harness::HangsCloning {
            return;
        }
        if self.harness == Harness::RefusesClone {
            self.pending.push_back(message(json!({
                "type": "TurnRepositoryCloneFailed", "turnId": *start.turn_id, "cause": "Refused", "detail": "git reported: denied"
            })));
            return;
        }
        let ready = if start.prompt.starts_with("prebuilt") {
            json!({ "type": "TurnRepositoryReady", "turnId": *start.turn_id, "prebuildInputDigest": CHECKOUT_DIGEST })
        } else {
            json!({ "type": "TurnRepositoryReady", "turnId": *start.turn_id })
        };
        self.pending.push_back(message(ready));
        let texts: Vec<&str> = match self.harness {
            Harness::Echo
            | Harness::PlanRefusal { .. }
            | Harness::Reader
            | Harness::SlowClone
            | Harness::SlowLine
            | Harness::Gated => start.prompt.lines().collect(),
            Harness::StallsAfterFirstLine => start.prompt.lines().take(1).collect(),
            Harness::HangsCloning | Harness::Quota | Harness::RefusesClone | Harness::Silent => Vec::new(),
        };
        for text in texts {
            self.lines += 1;
            self.pending.push_back(message(
                json!({ "type": "TurnLine", "turnId": *start.turn_id, "lineSeq": self.lines, "text": text }),
            ));
        }
        if matches!(self.harness, Harness::Echo | Harness::SlowClone) {
            let file = format!("root/{}", *start.turn_id).into_bytes();
            let found = Entry {
                kind: Kind::File {
                    size: start.prompt.len() as u64,
                },
                mode: 0o644,
                uid: 0,
                gid: 0,
                mtime: 1,
                mtime_nanos: 0,
            };
            self.drives
                .lock()
                .expect("drives")
                .entry(self.drive.clone())
                .or_default()
                .insert(file, (found, start.prompt.as_bytes().to_vec()));
        }
        if self.harness == Harness::Quota {
            self.pending.push_back(message(json!({
                "type": "TurnEnd", "turnId": *start.turn_id, "reason": "Completed", "lastLineSeq": self.lines, "detail": "",
                "metrics": [
                    { "metric": "claude.quota.used", "unit": "%", "kind": "Turn", "description": "Quota", "value": 94.0, "dimensions": { "window": "SevenDay", "resetsAt": "2026-12-04T19:00:00+00:00" } },
                    { "metric": "turn.tokens", "unit": "{token}", "kind": "Turn", "description": "Tokens", "value": 12.0, "dimensions": { "tokenKind": "Input" } },
                    { "metric": "turn.cost", "unit": "uUSD", "kind": "Turn", "description": "Cost", "value": 233.0, "dimensions": {} }
                ]
            })));
        } else if let Harness::PlanRefusal { end_reason, resets_at } = self.harness {
            self.pending.push_back(message(json!({
                "type": "TurnEnd", "turnId": *start.turn_id, "reason": end_reason, "lastLineSeq": self.lines,
                "detail": "", "planLimitResetsAt": resets_at
            })));
        } else if matches!(
            self.harness,
            Harness::Echo | Harness::Reader | Harness::SlowClone | Harness::SlowLine | Harness::Gated
        ) {
            self.pending.push_back(message(json!({
                "type": "TurnEnd", "turnId": *start.turn_id, "reason": "Completed", "lastLineSeq": self.lines, "detail": ""
            })));
        }
    }
}

impl Guest for MemoryGuest {
    fn send(&mut self, input: &GuestInput) -> impl Future<Output = Result<(), String>> + Send {
        let received = match input {
            GuestInput::GuestTurnStart(start) => Some(format!("start {}", *start.turn_id)),
            GuestInput::ChannelTurnSteer(steer) => Some(format!("steer {}", *steer.steer_id)),
            _ => None,
        };
        self.link.received.send_modify(|inputs| inputs.extend(received));
        self.send_now(input);
        std::future::ready(Ok(()))
    }

    async fn receive(&mut self) -> Result<GuestMessage, String> {
        let cloning = matches!(self.pending.front(), Some(GuestMessage::GuestTurnRepositoryReady(_)));
        if let (true, Harness::SlowClone, Some(ready_at)) = (cloning, self.harness, self.ready_at) {
            tokio::time::sleep_until(ready_at).await;
        }
        let later_line = matches!(self.pending.front(), Some(GuestMessage::GuestTurnLine(line)) if line.line_seq.0 > 1);
        if let (true, Harness::SlowLine) = (later_line, self.harness) {
            let complete_at = *self
                .mid_frame
                .get_or_insert_with(|| tokio::time::Instant::now() + SLOW_LINE);
            tokio::time::sleep_until(complete_at).await;
            self.mid_frame = None;
        }
        if let (true, Harness::Gated) = (later_line, self.harness) {
            self.line_gate.acquire().await.expect("an open line gate").forget();
        }
        if let Some(message) = self.pending.pop_front() {
            return Ok(message);
        }
        tokio::select! {
            Ok(frame) = self.frames.recv() => Ok(frame),
            () = ended(self.ended.subscribe(), self.session.clone()) => {
                Err("the box's Firecracker process ended, so the guest connection closed".to_string())
            }
        }
    }

    fn between_frames(&self) -> bool {
        self.mid_frame.is_none()
    }
}

fn restored(archive: &[u8]) -> Files {
    let mut files = Files::new();
    let mut archive = tar::Archive::new(Cursor::new(archive));
    for entry in archive.entries().expect("entries") {
        let mut entry = entry.expect("entry");
        let path = entry.path_bytes().into_owned();
        let header = entry.header().clone();
        let mut text = Vec::new();
        entry.read_to_end(&mut text).expect("content");
        let kind = if header.entry_type().is_dir() {
            Kind::Dir
        } else {
            Kind::File {
                size: text.len() as u64,
            }
        };
        let found = Entry {
            kind,
            mode: header.mode().expect("mode"),
            uid: header.uid().expect("uid"),
            gid: header.gid().expect("gid"),
            mtime: header.mtime().expect("mtime"),
            mtime_nanos: 0,
        };
        files.insert(path, (found, text));
    }
    files
}

struct MemoryMachine {
    link: Arc<GuestLink>,
    harness: Harness,
    boot: Boot,
    session: String,
    tap: String,
    drive: PathBuf,
    drives: Drives,
    log: Log,
    hands: Hands,
    memory_mib: NonZeroU32,
    console: String,
    ended: Ended,
    records: tokio::sync::watch::Sender<Vec<crate::lifecycle::RestoreRecord>>,
    line_gate: Arc<tokio::sync::Semaphore>,
    instance_started: Option<tokio::time::Instant>,
}

impl MemoryMachine {
    fn guest(&self) -> MemoryGuest {
        MemoryGuest {
            link: Arc::clone(&self.link),
            frames: self.link.frames.subscribe(),
            harness: self.harness,
            log: Arc::clone(&self.log),
            drive: self.drive.clone(),
            drives: Arc::clone(&self.drives),
            lines: 0,
            pending: VecDeque::new(),
            ready_at: None,
            mid_frame: None,
            session: self.session.clone(),
            ended: Arc::clone(&self.ended),
            line_gate: Arc::clone(&self.line_gate),
        }
    }

    fn die_at(&self, dies: Option<Boot>, step: &str) -> Result<(), String> {
        if dies == Some(self.boot) {
            self.ended.send_modify(|ended| {
                ended.insert(self.session.clone());
            });
        }
        if self.ended.borrow().contains(&self.session) {
            return Err(format!("nothing answers {step}: the box's Firecracker process ended"));
        }
        Ok(())
    }
}

impl Machine for MemoryMachine {
    type Guest = MemoryGuest;
    type Exit = std::pin::Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

    fn guest_protocol_version(&self) -> Option<NonZeroU32> {
        NonZeroU32::new(self.boot.guest_protocol())
    }

    async fn start(
        &mut self,
        _image: &crate::boot::Boot,
        restore: Option<&Path>,
    ) -> Result<(MemoryGuest, GuestHello), String> {
        self.instance_started = None;
        if self.boot == Boot::HangsBeforeInstanceStart {
            std::future::pending::<()>().await;
        }
        if self.boot == Boot::LaunchesSlowlyThenHangs {
            tokio::time::sleep(SLOW_LAUNCH).await;
        }
        self.instance_started = Some(tokio::time::Instant::now());
        let files = match restore {
            Some(path) => {
                let archive = std::fs::read(path).expect("restore drive");
                let files = restored(&archive);
                let names: Vec<String> = files
                    .keys()
                    .map(|key| String::from_utf8_lossy(key).into_owned())
                    .collect();
                note(&self.log, format!("restore {} {}", self.session, names.join(",")));
                files
            }
            None => Files::new(),
        };
        if self.boot == Boot::Slow {
            tokio::time::sleep(SLOW_BOOT).await;
        }
        if let Some(path) = restore.filter(|_| matches!(self.boot, Boot::Extracts | Boot::StopsExtracting)) {
            let size = std::fs::metadata(path).expect("the restore drive").len();
            let last = size.div_ceil(crate::lifecycle::RESTORE_RECORD_BYTES);
            let shown = if self.boot == Boot::Extracts { usize::MAX } else { 2 };
            for record in (100..=last).step_by(100).take(shown) {
                tokio::time::sleep(EXTRACT_STEP).await;
                self.records
                    .send_modify(|seen| seen.push((record, tokio::time::Instant::now())));
                note(&self.log, format!("record {record}"));
            }
        }
        note(&self.log, format!("boot {} on {}", self.session, self.tap));
        self.console = "[ boot console ]".to_string();
        if restore.is_some() && self.boot == Boot::LateRecord {
            tokio::time::sleep(LATE_RECORD).await;
            let received = tokio::time::Instant::now() - Duration::from_millis(50);
            self.records.send_modify(|seen| seen.push((100, received)));
            note(&self.log, "record 100".to_string());
        }
        if matches!(
            self.boot,
            Boot::Hangs | Boot::StopsExtracting | Boot::LateRecord | Boot::LaunchesSlowlyThenHangs
        ) {
            std::future::pending::<()>().await;
        }
        if self.boot == Boot::FailsBind {
            tokio::time::sleep(SLOW_BOOT).await;
            let failed = Err("listening on box0/ready.sock: Address already in use (os error 98)".to_string());
            self.ended.send_modify(|ended| {
                ended.insert(self.session.clone());
            });
            return failed;
        }
        self.drives.lock().expect("drives").insert(self.drive.clone(), files);
        let hello = serde_json::from_value(json!({
            "type": "GuestHello", "protocolVersion": self.boot.guest_protocol(), "harness": if self.harness == Harness::Quota { "ClaudeCode" } else { "Shell" }, "harnessVersion": "1", "lastLineSeq": 0
        }))
        .expect("hello");
        Ok((self.guest(), hello))
    }

    fn pause(&mut self) -> impl Future<Output = Result<(), String>> + Send {
        note(&self.log, format!("pause {}", self.session));
        std::future::ready(self.die_at(Some(Boot::DiesAtPause), "the pause"))
    }

    fn resume(&mut self) -> impl Future<Output = Result<(), String>> + Send {
        note(&self.log, format!("resume {}", self.session));
        let died = self.die_at(Some(Boot::DiesAtResume), "the resume");
        let (fails, ended, session) = (self.boot == Boot::FailsResume, self.ended.clone(), self.session.clone());
        async move {
            if !fails {
                return died;
            }
            let failed = Err("the Firecracker API answered PATCH /vm with 400".to_string());
            ended.send_modify(|ended| {
                ended.insert(session);
            });
            failed
        }
    }

    fn drive(&self) -> PathBuf {
        self.drive.clone()
    }

    fn stop(self) -> impl Future<Output = Result<String, String>> + Send {
        self.drives.lock().expect("drives").remove(&self.drive);
        note(&self.log, format!("stop {}", self.session));
        std::future::ready(if matches!(self.boot, Boot::FailsStop | Boot::RefusesHandoverAndStop) {
            Err("BoxNotEnded: systemctl --user stop failed".to_string())
        } else {
            Ok("was stopped".to_string())
        })
    }

    fn console_tail(&self) -> String {
        self.console.clone()
    }

    fn clear_console(&mut self) {
        self.console.clear();
        if self.boot == Boot::ConsoleDuringTurn {
            self.console.push_str("[ turn console ]");
        }
    }

    fn instance_started(&self) -> Option<tokio::time::Instant> {
        self.instance_started
    }

    fn restore_records(&self) -> tokio::sync::watch::Receiver<Vec<crate::lifecycle::RestoreRecord>> {
        self.records.subscribe()
    }

    fn hand_over(self, guest: MemoryGuest) -> Result<SupervisorHandoverMachine, (Self, String)> {
        if matches!(self.boot, Boot::RefusesHandover | Boot::RefusesHandoverAndStop) {
            return Err((self, "its Firecracker process refused the handover".to_string()));
        }
        let mut hands = self.hands.lock().expect("hands");
        let guest_fd = i32::try_from(hands.len()).expect("a descriptor") + 3;
        hands.insert(guest_fd, (guest, self.memory_mib));
        note(&self.log, format!("hand over {}", self.session));
        let machine = serde_json::from_value(json!({
            "processId": 100 + guest_fd, "apiSocket": "api.sock", "vsock": "v.sock", "guestFd": guest_fd,
            "guestBuffer": "", "stdoutFd": 0, "stderrFd": 0, "consoleTail": ""
        }))
        .expect("a handed machine");
        Ok(machine)
    }

    fn record(&self) -> Result<SupervisorHandoverMachine, String> {
        Ok(serde_json::from_value(json!({
            "processId": 99, "apiSocket": "api.sock", "vsock": "v.sock", "guestFd": -1,
            "guestBuffer": "", "stdoutFd": -1, "stderrFd": -1, "consoleTail": ""
        }))
        .expect("a recorded machine"))
    }

    fn reconnect(&mut self, guest: &mut MemoryGuest) -> impl Future<Output = Result<(), String>> + Send {
        note(&self.log, format!("reconnect {}", self.session));
        *guest = self.guest();
        std::future::ready(self.die_at(None, "the reconnect"))
    }
    fn exit(&self) -> Self::Exit {
        let exit = ended(self.ended.subscribe(), self.session.clone());
        Box::pin(async move {
            exit.await;
            Ok(())
        })
    }
    fn in_slice(&self, _slice: &str) -> bool {
        true
    }
}

#[derive(Clone)]
struct MemoryVmm {
    link: Arc<GuestLink>,
    harness: Harness,
    boot: Boot,
    staging: PathBuf,
    drives: Drives,
    log: Log,
    hands: Hands,
    ended: Ended,
    free_disk: Arc<Mutex<Result<u64, String>>>,
    kvm_refused: tokio::sync::watch::Sender<Option<String>>,
    bounded_disk_mib: Arc<Mutex<Option<u64>>>,
    sizes: Sizes,
    fails_reattach: Arc<Mutex<BTreeSet<String>>>,
    thawed: Arc<AtomicBool>,
    ext4: Arc<Mutex<Option<PathBuf>>>,
    upper_gate: Arc<Mutex<Option<UpperGate>>>,
    line_gate: Arc<tokio::sync::Semaphore>,
}

struct UpperGate {
    skip: u32,
    entered: UnboundedSender<()>,
    release: std::sync::mpsc::Receiver<()>,
}

enum Mounted {
    Memory(Tree),
    Ext4(Ext4Upper),
}

impl Upper for Mounted {
    fn scan(&self) -> Result<Scan, String> {
        match self {
            Mounted::Memory(tree) => tree.scan(),
            Mounted::Ext4(upper) => upper.scan(),
        }
    }

    fn open(&self, path: &[u8]) -> Result<Box<dyn Read + '_>, String> {
        match self {
            Mounted::Memory(tree) => tree.open(path),
            Mounted::Ext4(upper) => upper.open(path),
        }
    }
}

impl MemoryVmm {
    fn session_dir(&self, session: &str) -> PathBuf {
        self.staging.join("sessions").join(session)
    }

    fn end(&self, session: &str) {
        self.ended.send_modify(|ended| {
            ended.insert(session.to_string());
        });
    }
}

impl Vmm for MemoryVmm {
    type Machine = MemoryMachine;
    type Upper = Mounted;

    fn machine(&self, session_id: &EntityId, tap: &Tap) -> Result<MemoryMachine, String> {
        let size = Size {
            memory_mib: tap.memory_mib(),
            disk_mib: tap.disk_mib(),
        };
        self.sizes.lock().expect("sizes").insert(session_id.to_string(), size);
        Ok(MemoryMachine {
            link: Arc::clone(&self.link),
            harness: self.harness,
            boot: self.boot,
            session: session_id.to_string(),
            tap: tap.device(),
            drive: self.session_dir(session_id).join(OVERLAY_DRIVE),
            drives: Arc::clone(&self.drives),
            log: Arc::clone(&self.log),
            hands: Arc::clone(&self.hands),
            memory_mib: tap.memory_mib(),
            console: String::new(),
            ended: Arc::clone(&self.ended),
            records: tokio::sync::watch::Sender::new(Vec::new()),
            line_gate: Arc::clone(&self.line_gate),
            instance_started: None,
        })
    }

    fn reattach(
        &self,
        session_id: &EntityId,
        tap: &Tap,
        handed: &SupervisorHandoverMachine,
    ) -> Result<(MemoryMachine, MemoryGuest), String> {
        let (guest, _) = self
            .hands
            .lock()
            .expect("hands")
            .remove(&handed.guest_fd)
            .ok_or_else(|| {
                format!(
                    "its Firecracker process {} ended during the handover",
                    handed.process_id
                )
            })?;
        if self
            .fails_reattach
            .lock()
            .expect("failed reattaches")
            .contains(session_id.as_str())
        {
            return Err(format!(
                "its Firecracker process {} refused the reattach",
                handed.process_id
            ));
        }
        note(&self.log, format!("reattach {} on {}", **session_id, tap.device()));
        Ok((self.machine(session_id, tap)?, guest))
    }

    fn retained_memory(&self, handed: &SupervisorHandoverBox) -> Result<NonZeroU32, String> {
        if let Some(size) = self
            .sizes
            .lock()
            .expect("sizes")
            .get(handed.session_id.as_str())
            .copied()
        {
            return Ok(size.memory_mib);
        }
        self.hands
            .lock()
            .expect("hands")
            .get(&handed.machine.guest_fd)
            .map(|(_, memory_mib)| *memory_mib)
            .ok_or_else(|| {
                format!(
                    "its Firecracker process {} ended during the handover",
                    handed.machine.process_id
                )
            })
    }

    fn kvm_refused(&self) -> tokio::sync::watch::Receiver<Option<String>> {
        self.kvm_refused.subscribe()
    }

    fn booted_disk(&self, session_id: &EntityId) -> Result<NonZeroU32, String> {
        Ok(self
            .sizes
            .lock()
            .expect("sizes")
            .get(session_id.as_str())
            .map_or(BOX.disk_mib, |size| size.disk_mib))
    }

    fn disk(&self, _: &[String]) -> Result<Disk, String> {
        if let Some(total_mib) = *self.bounded_disk_mib.lock().expect("bounded disk") {
            let used_mib = dir_blocks(&self.staging) / 2048;
            return Ok(Disk {
                total_mib,
                free_mib: total_mib.saturating_sub(used_mib),
                written_mib: 0,
                suspended_mib: 0,
            });
        }
        Ok(Disk {
            total_mib: 100_000,
            free_mib: self.free_disk.lock().expect("free disk").clone()?,
            written_mib: 0,
            suspended_mib: 0,
        })
    }

    fn discard(&self, handed: &SupervisorHandoverMachine) {
        self.hands.lock().expect("hands").remove(&handed.guest_fd);
        note(&self.log, format!("discard {}", handed.process_id));
    }

    fn end_unclaimed(&self, claimed: &[u8]) -> Result<Vec<Unstopped>, String> {
        note(&self.log, format!("keep boxes {claimed:?} and stop the rest"));
        if self.boot == Boot::RefusesHandoverAndStop && !claimed.contains(&0) {
            return Ok(vec![Unstopped {
                index: 0,
                detail: "BoxNotEnded: systemctl --user stop failed".to_string(),
            }]);
        }
        Ok(Vec::new())
    }

    fn scan(&self) -> Result<ScannedBoxes, String> {
        Ok(Vec::new())
    }

    fn remove_leftovers(&self, boxes: &[u8], sessions: &[EntityId]) -> Result<(), String> {
        crate::firecracker::remove_leftovers(&self.staging, boxes, sessions)
    }

    fn open_upper(&self, drive: &Path) -> Result<Mounted, String> {
        let gate = {
            let mut gate = self.upper_gate.lock().expect("upper gate");
            match gate.as_mut() {
                Some(waiting) if waiting.skip > 0 => {
                    waiting.skip -= 1;
                    None
                }
                _ => gate.take(),
            }
        };
        if let Some(gate) = gate {
            gate.entered.send(()).expect("the test waits for the upper");
            gate.release.recv().expect("the test releases the upper");
        }
        if let Some(image) = &*self.ext4.lock().expect("ext4") {
            return Ext4Upper::load(image).map(Mounted::Ext4);
        }
        self.drives
            .lock()
            .expect("drives")
            .get(drive)
            .cloned()
            .map(|files| Mounted::Memory(Tree(files)))
            .ok_or_else(|| format!("no drive at {}", drive.display()))
    }

    fn copy_snapshot(&self, drive: &Path, snapshot_id: &EntityId, to: &Path, size: u64) -> Result<u64, String> {
        let file = format!("snapshot/{}", **snapshot_id).into_bytes();
        let text = self
            .drives
            .lock()
            .expect("drives")
            .get(drive)
            .and_then(|files| files.get(&file))
            .map(|(_, text)| text.clone())
            .ok_or_else(|| format!("no snapshot {} on {}", **snapshot_id, drive.display()))?;
        if text.len() as u64 > size {
            return Err(format!("snapshot {} holds more than {size} bytes", **snapshot_id));
        }
        std::fs::write(to, &text).map_err(|error| format!("writing {}: {error}", to.display()))?;
        Ok(text.len() as u64)
    }

    fn frozen(&self, _: &Path) -> Result<bool, String> {
        Ok(!self.thawed.load(Ordering::SeqCst))
    }

    fn staging(&self, session_id: &EntityId) -> Result<PathBuf, String> {
        Ok(self.session_dir(session_id))
    }

    fn image_cache(&self) -> PathBuf {
        self.staging.join("images")
    }

    fn data_dir(&self) -> PathBuf {
        self.staging.clone()
    }
}

#[derive(Default)]
pub(crate) struct Index {
    chunks: HashMap<String, ChannelChunkPlacement>,
    refuse_checks: bool,
    refuse_index_asks: bool,
    packs: HashMap<String, std::num::NonZeroU64>,
    restore_asks: u32,
    renew_asks: u32,
    refuse_renewals: bool,
    root: Option<String>,
}

type Remote = Arc<Mutex<Option<(Arc<HttpStore>, String)>>>;

#[derive(Default, Clone)]
pub(crate) struct MemoryStore(
    Arc<Mutex<HashMap<String, Vec<u8>>>>,
    Log,
    pub(crate) Arc<Mutex<Index>>,
    Duration,
    Remote,
    Option<(String, Arc<(Notify, Notify)>)>,
);

const FETCHED_IMAGE_URL: &str = "https://r2.example.test/fetched/image";
const PERSONA_FILE_URL: &str = "https://r2.example.test/persona/file";

impl MemoryStore {
    fn holds(&self, url: &str) -> bool {
        self.0.lock().expect("store").contains_key(url)
    }

    fn uploads(&self) -> Vec<String> {
        std::mem::take(&mut *self.1.lock().expect("uploads"))
    }

    fn get(&self, url: &str) -> Result<Vec<u8>, String> {
        self.0
            .lock()
            .expect("store")
            .get(url.split('?').next().unwrap_or(url))
            .cloned()
            .ok_or_else(|| format!("GET {url} answered 404 Not Found"))
    }

    fn upload_checked_now(&self, url: &str, file: &Path, sha256: &str) -> Result<(), TransferError> {
        let bytes = std::fs::read(file).map_err(|error| TransferError::Unreadable(error.to_string()))?;
        if crate::snapshot::verified(sha256, &bytes).is_err() || !url.ends_with(sha256) {
            return Err(TransferError::Refused(format!("PUT {url} answered 400 BadDigest")));
        }
        self.0.lock().expect("store").insert(url.to_string(), bytes);
        note(&self.1, url.to_string());
        Ok(())
    }

    fn upload_now(&self, url: &str, file: &Path) -> Result<(), TransferError> {
        let bytes = std::fs::read(file).map_err(|error| TransferError::Unreadable(error.to_string()))?;
        self.0.lock().expect("store").insert(url.to_string(), bytes);
        note(&self.1, url.to_string());
        Ok(())
    }

    async fn serve(&self) -> ObjectServer {
        let server = ObjectServer::start(Arc::clone(&self.0)).await;
        *self.4.lock().expect("remote") = Some((Arc::new(HttpStore::new().expect("a client")), server.base.clone()));
        server
    }

    fn signed(&self, url: String) -> String {
        match &*self.4.lock().expect("remote") {
            Some((_, base)) => url.replacen(BUCKET, base, 1),
            None => url,
        }
    }

    fn remote(&self, url: &str) -> Option<Arc<HttpStore>> {
        self.4
            .lock()
            .expect("remote")
            .as_ref()
            .filter(|(_, base)| url.starts_with(base.as_str()))
            .map(|(http, _)| Arc::clone(http))
    }

    fn download_now(&self, url: &str, file: &Path) -> Result<(), TransferError> {
        let bytes = self.get(url).map_err(TransferError::Refused)?;
        std::fs::write(file, bytes).map_err(|error| TransferError::Refused(error.to_string()))
    }

    fn download_range_now(&self, url: &str, file: &Path, first: u64, last: u64) -> Result<(), TransferError> {
        let bytes = self.get(url).map_err(TransferError::Refused)?;
        let range = usize::try_from(first).expect("first")..=usize::try_from(last).expect("last");
        let part = bytes
            .get(range)
            .ok_or_else(|| TransferError::Refused(format!("GET {url} answered 416")))?;
        std::fs::write(file, part).map_err(|error| TransferError::Refused(error.to_string()))
    }

    async fn hold_download(&self, url: &str) {
        if let Some((_, hold)) = self.5.as_ref().filter(|(held, _)| held == url) {
            let (started, release) = &**hold;
            started.notify_one();
            release.notified().await;
        }
    }
}

impl Store for MemoryStore {
    async fn upload(&self, url: &str, file: &Path) -> Result<(), TransferError> {
        match self.remote(url) {
            Some(http) => http.upload(url, file).await,
            None => self.upload_now(url, file),
        }
    }

    async fn upload_checked(&self, url: &str, file: &Path, sha256: &str) -> Result<(), TransferError> {
        match self.remote(url) {
            Some(http) => http.upload_checked(url, file, sha256).await,
            None => self.upload_checked_now(url, file, sha256),
        }
    }

    async fn download_bounded(&self, url: &str, file: &Path, max_bytes: Option<u64>) -> Result<(), TransferError> {
        self.hold_download(url).await;
        if let Some(http) = self.remote(url) {
            return http.download_bounded(url, file, max_bytes).await;
        }
        if url == FETCHED_IMAGE_URL {
            tokio::time::sleep(self.3).await;
        }
        self.download_now(url, file)
    }

    async fn download_range(&self, url: &str, file: &Path, first: u64, last: u64) -> Result<(), TransferError> {
        self.hold_download(url).await;
        match self.remote(url) {
            Some(http) => http.download_range(url, file, first, last).await,
            None => self.download_range_now(url, file, first, last),
        }
    }
}

const BOX: Size = Size {
    memory_mib: NonZeroU32::new(4096).expect("a positive size"),
    disk_mib: NonZeroU32::new(32_768).expect("a positive size"),
};

const SETTLE: Duration = Duration::from_millis(60);
pub(crate) const SLOW_CLONE: Duration = Duration::from_millis(300);
const SLOW_LINE: Duration = Duration::from_millis(300);
const SLOW_BOOT: Duration = Duration::from_millis(50);
const SLOW_LAUNCH: Duration = Duration::from_millis(100);
const EXTRACT_STEP: Duration = Duration::from_millis(250);
const LATE_RECORD: Duration = Duration::from_millis(300);
const SLOW_CUT: Duration = Duration::from_millis(300);
const LATE_CLAIM: Duration = Duration::from_millis(150);
const SLOW_RENEWAL: Duration = Duration::from_millis(100);
const STALLED_CLAIM: Duration = Duration::from_secs(600);
const WITHHOLD_RESTORE_ANSWER: &str = "refused-restore-chunks";

fn settings() -> Settings {
    Settings {
        budgets: Budgets {
            boot: Duration::from_millis(300),
            first_line: Duration::from_millis(200),
            snapshot: Duration::from_secs(5),
        },
        layer_cache_mib: std::num::NonZeroU32::MIN,
    }
}

const CHECKOUT_DIGEST: &str = "0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0";

fn describe(message: ChannelHostMessage) -> Option<String> {
    Some(match message {
        ChannelHostMessage::TurnClaim(claim) => format!("claim {}", *claim.turn_id),
        ChannelHostMessage::TurnReady(ready) => {
            let waiting: Vec<&str> = ready.waiting.iter().map(|turn| turn.turn_id.as_str()).collect();
            format!("asks {} {}", *ready.session_id, waiting.join(" "))
        }
        ChannelHostMessage::Unrecognised(message) => match wire(&message) {
            v56::ChannelHostMessage::SnapshotDone(_) => "snapshot done".to_string(),
            _ => return None,
        },
        ChannelHostMessage::TurnRepositoryReady(ready) => format!("ready {}", *ready.prebuild_input_digest?),
        ChannelHostMessage::RestoreChunks(_)
        | ChannelHostMessage::SupervisorUpdateStep(_)
        | ChannelHostMessage::SupervisorUpdateFailed(_) => return None,
        ChannelHostMessage::TurnImageFetching(fetching) => format!("fetching {}", *fetching.image_digest),
        ChannelHostMessage::TurnLines(lines) => format!(
            "line {} {}",
            lines.first_line_seq,
            lines
                .lines
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>()
                .join(" ")
        ),
        ChannelHostMessage::TurnSteerDelivered(steer) => format!("delivered {}", *steer.steer_id),
        ChannelHostMessage::TurnComplete(done) => format!("complete {}", done.last_line_seq.0),
        ChannelHostMessage::TurnRepositoryCloneFailed(failed) => {
            format!("clone failed {}: {}", failed.cause, failed.detail)
        }
        ChannelHostMessage::TurnFailed(failed) => match failed.credential_file {
            Some(file) => format!(
                "failed {}: {} with credential file {}",
                failed.reason, failed.detail, *file
            ),
            None => format!("failed {}: {}", failed.reason, failed.detail),
        },
        ChannelHostMessage::SnapshotDone(_) => "snapshot done".to_string(),
        ChannelHostMessage::SnapshotFailed(failed) => {
            format!("snapshot failed {}: {}", failed.reason, failed.detail)
        }
        ChannelHostMessage::BoxGone(gone) => format!("box gone {} {}", *gone.session_id, *gone.box_id),
        ChannelHostMessage::BoxSuspended(suspended) => format!(
            "box suspended {} {} {}",
            *suspended.session_id, *suspended.box_id, suspended.disk_bytes
        ),
        ChannelHostMessage::SuspendedDiskEvicted(evicted) => format!(
            "suspended disk evicted {} {} {}",
            *evicted.session_id, *evicted.box_id, evicted.disk_bytes
        ),
        ChannelHostMessage::BoxTeardownFailed(failed) => {
            format!("teardown failed {}: {}", failed.reason, failed.detail)
        }
        ChannelHostMessage::ClaudeSetupBoxUrl(printed) => format!("setup url {}", printed.sign_in_url),
        ChannelHostMessage::ClaudeSetupBoxFailed(failed) => {
            format!("setup failed {}: {}", failed.reason, failed.detail)
        }
    })
}

pub(crate) struct Host {
    pub(crate) commands: UnboundedSender<Input>,
    pub(crate) orders: Orders,
    pub(crate) cancels: Cancels,
    pub(crate) received: UnboundedReceiver<Outgoing>,
    pub(crate) store: MemoryStore,
    log: Log,
    seq: i64,
    clone_seconds: u32,
    pub(crate) turn_seconds: NonZeroU32,
    idle_seconds: NonZeroU32,
    images: PathBuf,
    vmm: MemoryVmm,
    capacity: u32,
    settings: Settings,
    pub(crate) sessions: tokio::sync::watch::Receiver<Vec<EntityId>>,
    pub(crate) turns: tokio::sync::watch::Receiver<Vec<EntityId>>,
    pub(crate) holdings: tokio::sync::watch::Receiver<Held>,
    guests: tokio::sync::watch::Receiver<Vec<BoxGuest>>,
    deteriorated: tokio::sync::watch::Receiver<bool>,
    pub(crate) kvm_refused: tokio::sync::watch::Receiver<Option<String>>,
    pub(crate) runner: tokio::task::JoinHandle<Result<(), String>>,
    staging: Tally,
    answering: Arc<AtomicBool>,
    pub(crate) accepting: Arc<AtomicBool>,
    pub(crate) answers: Answers,
    saves: Arc<AtomicBool>,
}

fn staging(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/lifecycle-tests")
        .join(name);
    if dir.exists() {
        std::fs::remove_dir_all(&dir).expect("clearing the last run");
    }
    dir
}

pub(crate) fn host_on_socket(name: &str, capacity: u32, harness: Harness, boot: Boot) -> Host {
    start_host(
        memory_vmm(staging(name), harness, boot),
        MemoryStore::default(),
        capacity,
        settings(),
        120,
        None,
        None,
        None,
        true,
    )
}

pub(crate) fn host(name: &str, capacity: u32, harness: Harness, boot: Boot) -> Host {
    host_with(name, capacity, harness, boot, settings(), 120)
}

fn host_with(name: &str, capacity: u32, harness: Harness, boot: Boot, settings: Settings, clone_seconds: u32) -> Host {
    host_on(
        name,
        MemoryStore::default(),
        capacity,
        harness,
        boot,
        settings,
        clone_seconds,
    )
}

pub(crate) fn host_without_kvm(name: &str) -> Host {
    let vmm = memory_vmm(staging(name), Harness::Echo, Boot::Works);
    vmm.kvm_refused.send_replace(Some("cannot open /dev/kvm".to_string()));
    start_host(vmm, MemoryStore::default(), 1, settings(), 120, None, None, None, true)
}

fn pack_url(digest: &str) -> String {
    format!("{BUCKET}/packs/{digest}")
}

pub(crate) fn claim_answer(turn_id: EntityId) -> Answer {
    if turn_id.starts_with("withdrawn") {
        return Answer::Withdrawn(ChannelTurnWithdrawn {
            turn_id,
            type_: ChannelTurnWithdrawnType::TurnWithdrawn,
        });
    }
    Answer::Claimed(ChannelTurnClaimed {
        turn_id,
        type_: ChannelTurnClaimedType::TurnClaimed,
    })
}

fn wire(message: &impl serde::Serialize) -> v56::ChannelHostMessage {
    serde_json::from_value(serde_json::to_value(message).expect("a host message")).expect("a channel-56 host message")
}

trait Wired {
    fn wired(&self) -> v56::ChannelHostMessage;
}

impl Wired for ChannelHostMessage {
    fn wired(&self) -> v56::ChannelHostMessage {
        wire(self)
    }
}

fn forward(sender: &UnboundedSender<Outgoing>, message: ChannelHostMessage, saved: Option<oneshot::Sender<()>>) {
    sender
        .send(Outgoing { message, saved })
        .expect("the host reads what the control plane forwards");
}

pub(crate) fn check_answer(index: &Index, check: &v56::ChannelSnapshotChunkCheck) -> Answer {
    if index.refuse_checks {
        let key = Key {
            ask: Ask::SnapshotChunkCheck,
            id: current_id(&check.snapshot_id),
            part: check.check,
        };
        return Answer::Refused(key, "message.type: Invalid option".to_string());
    }
    Answer::ChunkCheckHeld(v56::ChannelSnapshotChunkCheckHeld {
        check: check.check,
        held: check
            .digests
            .iter()
            .filter_map(|digest| index.chunks.get(digest.as_str()))
            .map(|placement| rewire(placement).expect("a channel-56 placement"))
            .collect(),
        snapshot_id: check.snapshot_id.clone(),
        type_: v56::ChannelSnapshotChunkCheckHeldType::SnapshotChunkCheckHeld,
    })
}

pub(crate) fn index_answer(store: &MemoryStore, index: &Index, ask: &v56::ChannelSnapshotIndexAsk) -> Answer {
    if index.refuse_index_asks {
        return Answer::Refused(
            Key::index(&current_id(&ask.snapshot_id)),
            "message.type: Invalid option".to_string(),
        );
    }
    Answer::IndexUpload(
        serde_json::from_value(json!({
            "type": "SnapshotIndexUpload",
            "snapshotId": *ask.snapshot_id,
            "url": store.signed(format!("{BUCKET}/index/{}", ask.digest.as_str())),
            "uploadExpiresAt": in_seconds(60).to_rfc3339(),
        }))
        .expect("an index upload"),
    )
}

pub(crate) fn restore_answer(store: &MemoryStore, index: &mut Index, chunks: ChannelRestoreChunks) -> Answer {
    index.restore_asks += 1;
    let mut packs: Vec<ChannelPackUrl> = Vec::new();
    for chunk in &chunks.chunks {
        let Some(size) = index.packs.get(chunk.pack_digest.as_str()).copied() else {
            continue;
        };
        if packs.iter().all(|pack| pack.pack_digest != chunk.pack_digest) {
            packs.push(ChannelPackUrl {
                pack_digest: chunk.pack_digest.clone(),
                size_bytes: size,
                url: store
                    .signed(format!("{}?ask={}", pack_url(&chunk.pack_digest), index.restore_asks))
                    .parse()
                    .expect("a pack URL"),
            });
        }
    }
    Answer::Downloads(ChannelRestoreDownloads {
        download_expires_at: in_seconds(60),
        packs,
        part: chunks.part,
        turn_id: chunks.turn_id,
        type_: ChannelRestoreDownloadsType::RestoreDownloads,
    })
}

pub(crate) fn packs_answer(store: &MemoryStore, index: &mut Index, packs: &v56::ChannelSnapshotPacks) -> Answer {
    for pack in &packs.packs {
        index
            .packs
            .insert(pack.pack_digest.as_str().to_string(), pack.size_bytes);
    }
    Answer::PackUploads(v56::ChannelSnapshotPackUploads {
        part: packs.part,
        root_upload_url: None,
        snapshot_id: packs.snapshot_id.clone(),
        type_: v56::ChannelSnapshotPackUploadsType::SnapshotPackUploads,
        upload_expires_at: in_seconds(60),
        uploads: packs
            .packs
            .iter()
            .filter(|pack| !store.holds(&pack_url(&pack.pack_digest)))
            .map(|pack| v56::ChannelPackUrl {
                pack_digest: pack.pack_digest.clone(),
                size_bytes: pack.size_bytes,
                url: store.signed(pack_url(&pack.pack_digest)).parse().expect("a pack URL"),
            })
            .collect(),
    })
}

fn renewal_answer(store: &MemoryStore, index: &mut Index, renew: v56::ChannelSnapshotUploadsRenew) -> Answer {
    index.renew_asks += 1;
    if index.refuse_renewals {
        let key = Key {
            ask: Ask::SnapshotPacks,
            id: current_id(&renew.snapshot_id),
            part: renew.part,
        };
        return Answer::Refused(key, "the upload window closed".to_string());
    }
    let renewed = |url: &str| store.signed(format!("{url}?renew={}", index.renew_asks));
    Answer::PackUploads(v56::ChannelSnapshotPackUploads {
        part: renew.part,
        root_upload_url: index
            .root
            .as_deref()
            .map(|root| renewed(root).parse().expect("a root URL")),
        snapshot_id: renew.snapshot_id,
        type_: v56::ChannelSnapshotPackUploadsType::SnapshotPackUploads,
        upload_expires_at: in_seconds(60),
        uploads: renew
            .packs
            .iter()
            .map(|pack| v56::ChannelPackUrl {
                pack_digest: pack.pack_digest.clone(),
                size_bytes: pack.size_bytes,
                url: renewed(&pack_url(&pack.pack_digest)).parse().expect("a pack URL"),
            })
            .collect(),
    })
}

fn control_plane(
    store: MemoryStore,
    answers: Answers,
    log: Log,
    answering: Arc<AtomicBool>,
    mut from_lifecycle: UnboundedReceiver<Outgoing>,
) -> UnboundedReceiver<Outgoing> {
    let (sender, received) = unbounded_channel();
    tokio::spawn(async move {
        while let Some(Outgoing { message, saved }) = from_lifecycle.recv().await {
            let mut index = store.2.lock().expect("index");
            match message {
                ChannelHostMessage::Unrecognised(ref legacy) => match wire(legacy) {
                    v56::ChannelHostMessage::SnapshotUploadsRenew(renew) => {
                        let answer = renewal_answer(&store, &mut index, renew);
                        let answers = answers.clone();
                        tokio::spawn(async move {
                            tokio::time::sleep(SLOW_RENEWAL).await;
                            answers.deliver(answer);
                        });
                    }
                    asked => {
                        match asked {
                            v56::ChannelHostMessage::SnapshotChunkCheck(check) => {
                                answers.deliver(check_answer(&index, &check));
                            }
                            v56::ChannelHostMessage::SnapshotIndexAsk(ask) => {
                                answers.deliver(index_answer(&store, &index, &ask));
                            }
                            v56::ChannelHostMessage::SnapshotPacks(packs) => {
                                answers.deliver(packs_answer(&store, &mut index, &packs));
                            }
                            _ => {}
                        }
                        forward(&sender, message, saved);
                    }
                },
                ChannelHostMessage::RestoreChunks(chunks) if chunks.turn_id.as_str() != WITHHOLD_RESTORE_ANSWER => {
                    answers.deliver(restore_answer(&store, &mut index, chunks));
                }
                ChannelHostMessage::TurnClaim(claim) => {
                    let turn_id = claim.turn_id.clone();
                    forward(&sender, ChannelHostMessage::TurnClaim(claim), saved);
                    let delay = if turn_id.starts_with("late") {
                        LATE_CLAIM
                    } else if turn_id.starts_with("stalled") {
                        STALLED_CLAIM
                    } else if turn_id.as_str() == "refused-claim" {
                        continue;
                    } else {
                        answers.deliver(claim_answer(turn_id));
                        continue;
                    };
                    note(&log, format!("claim {}", *turn_id));
                    let answers = answers.clone();
                    let log = Arc::clone(&log);
                    let answering = Arc::clone(&answering);
                    tokio::spawn(async move {
                        tokio::time::sleep(delay).await;
                        if !answering.load(Ordering::SeqCst) {
                            return;
                        }
                        note(&log, format!("claimed {}", *turn_id));
                        answers.deliver(claim_answer(turn_id));
                    });
                }
                other => forward(&sender, other, saved),
            }
        }
    });
    received
}

fn acking(
    mut received: UnboundedReceiver<Outgoing>,
    accepting: Arc<AtomicBool>,
    holding: Arc<AtomicBool>,
    commands: UnboundedSender<Input>,
) -> UnboundedReceiver<Outgoing> {
    let (forward, acked) = unbounded_channel();
    tokio::spawn(async move {
        while let Some(Outgoing { message, saved }) = received.recv().await {
            let done = match &message {
                ChannelHostMessage::SnapshotDone(done) => Some(done.snapshot_id.clone()),
                ChannelHostMessage::Unrecognised(legacy) => match wire(legacy) {
                    v56::ChannelHostMessage::SnapshotDone(done) => Some(current_id(&done.snapshot_id)),
                    _ => None,
                },
                _ => None,
            };
            let accepted = done
                .filter(|_| accepting.load(Ordering::SeqCst))
                .map(Input::SnapshotAccepted);
            let saved = match saved {
                Some(saved) if !holding.load(Ordering::SeqCst) => {
                    let _ = saved.send(());
                    None
                }
                saved => saved,
            };
            let _ = forward.send(Outgoing { message, saved });
            if let Some(accepted) = accepted {
                let _ = commands.send(accepted);
            }
        }
    });
    acked
}

fn host_on(
    name: &str,
    store: MemoryStore,
    capacity: u32,
    harness: Harness,
    boot: Boot,
    settings: Settings,
    clone_seconds: u32,
) -> Host {
    start_host(
        memory_vmm(staging(name), harness, boot),
        store,
        capacity,
        settings,
        clone_seconds,
        None,
        Some(55),
        None,
        false,
    )
}

fn memory_vmm(staging: PathBuf, harness: Harness, boot: Boot) -> MemoryVmm {
    std::fs::create_dir_all(&staging).expect("the staging directory is created");
    MemoryVmm {
        link: Arc::default(),
        harness,
        boot,
        staging,
        drives: Arc::default(),
        log: Arc::default(),
        hands: Arc::default(),
        ended: Arc::new(tokio::sync::watch::Sender::new(BTreeSet::new())),
        free_disk: Arc::new(Mutex::new(Ok(1 << 30))),
        kvm_refused: tokio::sync::watch::Sender::new(None),
        bounded_disk_mib: Arc::default(),
        ext4: Arc::default(),
        upper_gate: Arc::default(),
        line_gate: Arc::new(tokio::sync::Semaphore::new(0)),
        sizes: Arc::default(),
        fails_reattach: Arc::default(),
        thawed: Arc::default(),
    }
}

#[expect(clippy::too_many_arguments, reason = "each test host names its own start state")]
fn start_host(
    vmm: MemoryVmm,
    store: MemoryStore,
    capacity: u32,
    settings: Settings,
    clone_seconds: u32,
    taken: Option<Startup>,
    welcome: Option<u16>,
    slice: Option<PathBuf>,
    socket: bool,
) -> Host {
    let log = Arc::clone(&vmm.log);
    let images = vmm.staging.join("images");
    let (out, from_lifecycle) = unbounded_channel();
    let line = Line::new(vmm.staging.join(crate::line::FILE));
    let unread = line.load(&out).expect("the line reads");
    line.forget(&unread).expect("the unreadable turns leave the line");
    let mut lifecycle = Lifecycle::new(
        vmm.clone(),
        store.clone(),
        settings,
        TapPool::new(u64::from(capacity) * 4096, BOX),
        out,
        vmm.staging.join("boxes.json"),
        line,
    );
    let answering = Arc::new(AtomicBool::new(true));
    let accepting = Arc::new(AtomicBool::new(true));
    let saves = Arc::new(AtomicBool::new(false));
    let (commands, from_host) = unbounded_channel();
    let answers = lifecycle.answers();
    let received = if socket {
        from_lifecycle
    } else {
        let received = control_plane(
            store.clone(),
            answers.clone(),
            Arc::clone(&log),
            Arc::clone(&answering),
            from_lifecycle,
        );
        acking(received, Arc::clone(&accepting), Arc::clone(&saves), commands.clone())
    };
    lifecycle.runner.slice = slice;
    lifecycle.start(taken).expect("the lifecycle starts");
    let sessions = lifecycle.sessions();
    let turns = lifecycle.turns();
    let holdings = lifecycle.holdings();
    let guests = lifecycle.guests();
    let deteriorated = lifecycle.deteriorated();
    let kvm_refused = lifecycle.kvm_refused();
    let cancels = lifecycle.cancels();
    let orders = lifecycle.orders();
    let staging = lifecycle.staging();
    if let Some(protocol) = welcome {
        commands
            .send(Input::Welcomed(protocol, None))
            .expect("the lifecycle reads its inputs");
    }
    let runner = tokio::spawn(lifecycle.run(from_host));
    Host {
        commands,
        orders,
        cancels,
        received,
        store,
        log,
        seq: 0,
        clone_seconds,
        turn_seconds: NonZeroU32::MIN,
        idle_seconds: NonZeroU32::new(900).expect("fifteen minutes"),
        images,
        vmm,
        capacity,
        settings,
        sessions,
        turns,
        holdings,
        guests,
        deteriorated,
        kvm_refused,
        runner,
        staging,
        answering,
        accepting,
        answers,
        saves,
    }
}

fn image(image_digest: &str, clone_seconds: u32, protocol: &GuestHarnessProtocol) -> serde_json::Value {
    json!({
        "imageDigest": image_digest,
        "kernelUrl": "https://example.com/vmlinux",
        "kernelDigest": "b".repeat(64),
        "baseRootfsUrl": "https://example.com/rootfs.squashfs",
        "baseRootfsDigest": "c".repeat(64),
        "harness": {
            "harness": "Shell", "harnessVersion": "1", "protocol": protocol,
            "command": ["/bin/sh", "-s"], "workingDirectory": "/root",
            "environment": { "PATH": "/usr/bin:/bin", "HOME": "/root", "LANG": "C.UTF-8" }, "fixedVariables": [], "cloneSeconds": clone_seconds
        },
        "components": []
    })
}

pub(crate) fn quota_lifecycle(
    dir: &Path,
    image_digest: &str,
    out: crate::lifecycle::Out,
) -> Lifecycle<impl Vmm<Machine: Machine<Guest: Sync> + Sync>, HttpStore> {
    let vmm = memory_vmm(dir.to_path_buf(), Harness::Quota, Boot::Works);
    let cache = vmm.image_cache();
    std::fs::create_dir_all(&cache).expect("the image cache is created");
    let mut manifest = image(image_digest, 120, &GuestHarnessProtocol::ClaudeStreamJson);
    manifest["harness"]["harness"] = json!("ClaudeCode");
    std::fs::write(cache.join(format!("{image_digest}.json")), manifest.to_string()).expect("the manifest is cached");
    let mut lifecycle = Lifecycle::new(
        vmm,
        HttpStore::new().expect("the object store client"),
        settings(),
        TapPool::new(4096, BOX),
        out,
        dir.join("boxes.json"),
        Line::new(dir.join(crate::line::FILE)),
    );
    lifecycle.start(None).expect("the lifecycle starts");
    lifecycle
}

fn in_seconds(seconds: i64) -> chrono::DateTime<chrono::FixedOffset> {
    (chrono::Utc::now() + chrono::Duration::seconds(seconds)).fixed_offset()
}

impl Host {
    pub(crate) fn ask_handover(&self) -> tokio::sync::oneshot::Receiver<SupervisorHandover> {
        let (reply, ready) = tokio::sync::oneshot::channel();
        self.answering.store(false, Ordering::SeqCst);
        self.commands.send(Input::HandOver(reply)).expect("send");
        let (reply, answer) = tokio::sync::oneshot::channel();
        let commands = self.commands.clone();
        tokio::spawn(async move {
            if ready.await.is_ok() {
                let _ = commands.send(Input::Settled(reply));
            }
        });
        answer
    }

    fn successor(self, handover: &SupervisorHandover) -> Host {
        self.successor_welcomed(handover, Some(55))
    }

    pub(crate) fn successor_welcomed(self, handover: &SupervisorHandover, welcome: Option<u16>) -> Host {
        let text = serde_json::to_string(handover).expect("the handover is JSON");
        let record = serde_json::from_str(&text).expect("the handover reads back as a SupervisorHandover");
        let Host {
            vmm,
            store,
            capacity,
            settings,
            clone_seconds,
            ..
        } = self;
        let standing = crate::run::read_standing(&vmm.staging.join("boxes.json"));
        start_host(
            vmm,
            store,
            capacity,
            settings,
            clone_seconds,
            Some(Startup {
                handover: record,
                standing,
                taken: Taken::Handed,
            }),
            welcome,
            None,
            false,
        )
    }

    pub(crate) fn standing(&self) -> SupervisorHandover {
        let text = std::fs::read_to_string(self.vmm.staging.join("boxes.json")).expect("boxes.json is written");
        serde_json::from_str(&text).expect("boxes.json is a SupervisorHandover")
    }

    pub(crate) fn keep_guest(&self, handed: &mut SupervisorHandoverBox, fd: i32) {
        let size = self
            .vmm
            .sizes
            .lock()
            .expect("sizes")
            .get(handed.session_id.as_str())
            .copied()
            .unwrap_or(BOX);
        let tap = TapPool::new(u64::from(self.capacity) * 4096, size)
            .claim_device(handed.tap_index, size)
            .expect("tap");
        let guest = self.vmm.machine(&handed.session_id, &tap).expect("machine").guest();
        self.vmm
            .hands
            .lock()
            .expect("hands")
            .insert(fd, (guest, size.memory_mib));
        handed.machine.guest_fd = fd;
    }

    pub(crate) fn lose_recorded_size(&self, session: &str) {
        self.vmm.sizes.lock().expect("sizes").remove(session);
    }

    pub(crate) fn crashed(&self, standing: SupervisorHandover, on_socket: bool) -> Host {
        let vmm = MemoryVmm {
            log: Arc::default(),
            ..self.vmm.clone()
        };
        start_host(
            vmm,
            self.store.clone(),
            self.capacity,
            self.settings,
            self.clone_seconds,
            Some(Startup {
                handover: standing,
                standing: None,
                taken: Taken::Crashed,
            }),
            (!on_socket).then_some(55),
            None,
            on_socket,
        )
    }

    async fn hand_over(self) -> Host {
        let handover = self.ask_handover().await.expect("the boxes are handed over");
        self.successor(&handover)
    }

    pub(crate) fn send(&self, command: Command) {
        self.commands.send(Input::Command(command)).expect("send");
    }

    fn welcome(&self, protocol: u16) {
        self.commands.send(Input::Welcomed(protocol, None)).expect("send");
    }

    fn setup(&self, offer: serde_json::Value) {
        let offer = serde_json::from_value(offer).expect("a ClaudeSetupBoxOffer");
        let order = crate::run::setup_order(offer).expect("a setup offer starts a setup box");
        self.commands
            .send(Input::Setup(order))
            .expect("the lifecycle reads its setups");
    }

    fn setup_image(&self) -> serde_json::Value {
        serde_json::to_value(self.cached_image(&GuestHarnessProtocol::ShellLines).download).expect("an image")
    }

    pub(crate) fn turn(&self, turn_id: &str, session_id: &str, prompt: &str, snapshots: Vec<ChannelSnapshotDownload>) {
        self.turn_expiring(turn_id, session_id, prompt, snapshots, 300);
    }

    fn turn_expiring(
        &self,
        turn_id: &str,
        session_id: &str,
        prompt: &str,
        snapshots: Vec<ChannelSnapshotDownload>,
        expires_in: i64,
    ) {
        let turn = self.box_turn(turn_id, session_id, prompt, snapshots, expires_in);
        self.send(Command::Turn(Box::new(turn)));
    }

    fn turn_speaking(&self, protocol: &GuestHarnessProtocol, turn_id: &str, session_id: &str, prompt: &str) {
        let mut turn = self.box_turn(turn_id, session_id, prompt, Vec::new(), 300);
        turn.image = BootOrder::Full(self.cached_image(protocol));
        self.send(Command::Turn(Box::new(turn)));
    }

    pub(crate) fn cached_image(&self, protocol: &GuestHarnessProtocol) -> ImageOrder {
        let image_digest = format!("{:0>64}", format!("{}{}", self.clone_seconds, protocol_digit(protocol)));
        std::fs::create_dir_all(&self.images).expect("the image cache is created");
        std::fs::write(
            self.images.join(format!("{image_digest}.json")),
            image(&image_digest, self.clone_seconds, protocol).to_string(),
        )
        .expect("the manifest is cached");
        ImageOrder {
            download: serde_json::from_value(json!({
                "kind": "Full",
                "imageDigest": image_digest,
                "kernelDigest": "b".repeat(64),
                "manifestDigest": "d".repeat(64),
                "imageUrl": "https://r2.example.test/image",
                "kernelUrl": "https://r2.example.test/kernel",
                "manifestUrl": "https://r2.example.test/manifest",
                "downloadExpiresAt": in_seconds(300).to_rfc3339(),
                "fetchSeconds": 5
            }))
            .expect("download"),
            harness: "Shell".to_string(),
            harness_version: "1".to_string(),
        }
    }

    fn uncached_image(&self) -> ImageOrder {
        let sha256 = |bytes: &[u8]| crate::snapshot::hex(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref());
        let rootfs = b"fetched rootfs".to_vec();
        let kernel = b"fetched kernel".to_vec();
        let image_digest = sha256(&rootfs);
        let mut manifest = image(&image_digest, self.clone_seconds, &GuestHarnessProtocol::ShellLines);
        manifest["kernelDigest"] = json!(sha256(&kernel));
        let manifest = manifest.to_string().into_bytes();
        let order = ImageOrder {
            download: serde_json::from_value(json!({
                "kind": "Full",
                "imageDigest": image_digest,
                "kernelDigest": sha256(&kernel),
                "manifestDigest": sha256(&manifest),
                "imageUrl": FETCHED_IMAGE_URL,
                "kernelUrl": "https://r2.example.test/fetched/kernel",
                "manifestUrl": "https://r2.example.test/fetched/manifest",
                "downloadExpiresAt": in_seconds(300).to_rfc3339(),
                "fetchSeconds": 5
            }))
            .expect("download"),
            harness: "Shell".to_string(),
            harness_version: "1".to_string(),
        };
        let mut store = self.store.0.lock().expect("store");
        store.insert(order.download.image_url.to_string(), rootfs);
        store.insert(order.download.kernel_url.to_string(), kernel);
        store.insert(order.download.manifest_url.to_string(), manifest);
        order
    }

    fn layered_image(&self) -> BootOrder {
        let sha256 = |bytes: &[u8]| crate::snapshot::hex(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref());
        let url = |name: &str| format!("https://r2.example.test/layered/{name}");
        let (rootfs, kernel, layer) = (b"layered rootfs".to_vec(), b"layered kernel".to_vec(), vec![7u8; 1024]);
        let base_digest = sha256(&rootfs);
        let mut base_manifest = image(&base_digest, self.clone_seconds, &GuestHarnessProtocol::ShellLines);
        base_manifest["kernelDigest"] = json!(sha256(&kernel));
        base_manifest["baseLayoutVersion"] = json!(1);
        let harness = base_manifest
            .as_object_mut()
            .expect("a manifest")
            .remove("harness")
            .expect("a harness");
        let base_manifest = base_manifest.to_string().into_bytes();
        let layer_digest = sha256(&layer);
        let layer_manifest = json!({
            "layerDigest": layer_digest,
            "recipeDigest": "d".repeat(64),
            "architecture": "Amd64",
            "harness": harness
        })
        .to_string()
        .into_bytes();
        let image = serde_json::from_value(json!({
            "kind": "Layered",
            "base": {
                "imageDigest": base_digest,
                "kernelDigest": sha256(&kernel),
                "manifestDigest": sha256(&base_manifest),
                "imageUrl": url(&base_digest),
                "kernelUrl": url("kernel"),
                "manifestUrl": url(&format!("{base_digest}.json"))
            },
            "layer": {
                "layer": {
                    "harness": "Shell",
                    "harnessVersion": "1",
                    "architecture": "Amd64",
                    "layerDigest": layer_digest,
                    "manifestDigest": sha256(&layer_manifest),
                    "sizeBytes": layer.len()
                },
                "layerUrl": url(&layer_digest),
                "manifestUrl": url(&format!("{layer_digest}.json"))
            },
            "downloadExpiresAt": in_seconds(300).to_rfc3339(),
            "fetchSeconds": 5
        }))
        .expect("a layered boot");
        let mut store = self.store.0.lock().expect("store");
        store.insert(url(&base_digest), rootfs);
        store.insert(url("kernel"), kernel);
        store.insert(url(&format!("{base_digest}.json")), base_manifest);
        store.insert(url(&layer_digest), layer);
        store.insert(url(&format!("{layer_digest}.json")), layer_manifest);
        BootOrder::from_offer(image, "Shell".to_string(), "1".to_string()).expect("a known image")
    }

    fn turn_fetching(&self, turn_id: &str, snapshots: Vec<ChannelSnapshotDownload>, expires_in: i64) -> ImageOrder {
        let mut turn = self.box_turn(turn_id, "session-1", "two", snapshots, expires_in);
        let order = self.uncached_image();
        turn.image = BootOrder::Full(order.clone());
        self.send(Command::Turn(Box::new(turn)));
        order
    }

    pub(crate) fn box_turn(
        &self,
        turn_id: &str,
        session_id: &str,
        prompt: &str,
        snapshots: Vec<ChannelSnapshotDownload>,
        expires_in: i64,
    ) -> BoxTurn {
        BoxTurn {
            turn_id: turn_id.try_into().expect("turn id"),
            session_id: session_id.try_into().expect("session id"),
            box_id: format!("box-{session_id}").try_into().expect("box id"),
            image: BootOrder::Full(self.cached_image(&GuestHarnessProtocol::ShellLines)),
            model: Some("default".try_into().expect("model")),
            prompt: prompt.to_string().try_into().expect("prompt"),
            credential: serde_json::from_value(json!({
                "credentialHandoverId": "credential-1",
                "expiresAt": in_seconds(expires_in).to_rfc3339(),
                "variables": [{ "name": "ANTHROPIC_API_KEY", "value": "in-memory" }],
                "connectors": []
            }))
            .expect("grant"),
            last_line_seq: Sequence(0),
            snapshots,
            prebuild_layers: Vec::new(),
            persona_files: Vec::new(),
            tools: Vec::new(),
            repository: "https://github.com/acme/app.git".try_into().expect("repository"),
            git_author_name: "Tumpel Agent".try_into().expect("author name"),
            git_author_email: "agent@tumpel.invalid".try_into().expect("author email"),
            files_dir: Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/lifecycle-tests/persona-files"),
            prebuild_commit_sha: None,
            box_memory_mib: None,
            box_disk_mib: None,
            turn_seconds: self.turn_seconds,
            idle_seconds: Some(self.idle_seconds),
            max_idle_seconds: None,
            box_retention: BoxRetention::Auto,
            persona_id: "persona-1".try_into().expect("persona id"),
            persona_name: "Builder".try_into().expect("persona name"),
            joined_turn_ids: Vec::new(),
        }
    }

    fn turn_in_box(&self, turn_id: &str, session_id: &str, box_id: &str, prompt: &str) {
        let mut turn = self.box_turn(turn_id, session_id, prompt, Vec::new(), 300);
        turn.box_id = box_id.try_into().expect("box id");
        self.send(Command::Turn(Box::new(turn)));
    }

    pub(crate) fn steer(&self, turn_id: &str, steer_id: &str) {
        let steer = json!({ "type": "TurnSteer", "turnId": turn_id, "steerId": steer_id, "prompt": "use pnpm" });
        self.commands
            .send(Input::Steer(serde_json::from_value(steer).expect("a steer")))
            .expect("the lifecycle reads its steers");
    }

    fn cancel(&self, turn_id: &str) {
        self.cancels.cancel(turn_id.try_into().expect("turn id"));
    }

    fn discard(&self, session_id: &str) {
        let order = TeardownOrder {
            session_id: session_id.try_into().expect("session id"),
            box_id: format!("box-{session_id}").try_into().expect("box id"),
        };
        self.send(Command::Discard(order));
    }

    pub(crate) fn teardown(&self, session_id: &str) {
        let order = TeardownOrder {
            session_id: session_id.try_into().expect("session id"),
            box_id: format!("box-{session_id}").try_into().expect("box id"),
        };
        self.send(Command::Teardown(order));
    }

    fn suspend(&self, session_id: &str) {
        let order = TeardownOrder {
            session_id: session_id.try_into().expect("session id"),
            box_id: format!("box-{session_id}").try_into().expect("box id"),
        };
        self.send(Command::Suspend(order));
    }

    pub(crate) fn overlay(&self, session_id: &str) -> PathBuf {
        self.vmm.session_dir(session_id).join(OVERLAY_DRIVE)
    }

    pub(crate) fn free_disk_handle(&self) -> Arc<Mutex<Result<u64, String>>> {
        Arc::clone(&self.vmm.free_disk)
    }

    pub(crate) fn snapshot_request(&self, seq: i64, session_id: &str, expires_in: i64) -> serde_json::Value {
        let url = format!("https://store.example/{session_id}/{seq}");
        self.store.2.lock().expect("index").root = Some(url.clone());
        json!({
            "type": "SnapshotRequest",
            "capture": "Work",
            "snapshotId": format!("snapshot-{seq}"),
            "sessionId": session_id,
            "boxId": format!("box-{session_id}"),
            "turnId": "turn-1",
            "snapshotSeq": seq,
            "storageKey": format!("tenant/{session_id}/{seq}"),
            "uploadUrl": self.store.signed(url),
            "uploadExpiresAt": in_seconds(expires_in).to_rfc3339(),
        })
    }

    fn snapshot_order(&self, seq: i64, session_id: &str, box_id: &str) -> SnapshotOrder {
        SnapshotOrder {
            capture: Some(tumpel_protocol::types::ChannelSnapshotCapture::Work),
            snapshot_id: format!("snapshot-{seq}").try_into().expect("snapshot id"),
            session_id: session_id.try_into().expect("session id"),
            box_id: box_id.try_into().expect("box id"),
            snapshot_seq: Sequence(seq),
            upload_url: self.store.signed(format!("https://store.example/{session_id}/{seq}")),
            upload_expires_at: in_seconds(60),
            answered: None,
        }
    }

    pub(crate) fn snapshot(&mut self, session_id: &str) -> ChannelSnapshotDownload {
        self.snapshot_expiring(session_id, 60)
    }

    fn snapshot_expiring(&mut self, session_id: &str, expires_in: i64) -> ChannelSnapshotDownload {
        self.seq += 1;
        let url = format!("https://store.example/{session_id}/{}", self.seq);
        let order = SnapshotOrder {
            upload_expires_at: in_seconds(expires_in),
            ..self.snapshot_order(self.seq, session_id, &format!("box-{session_id}"))
        };
        self.store.2.lock().expect("index").root = Some(url.clone());
        self.send(Command::Snapshot(order));
        serde_json::from_value(json!({
            "snapshotId": format!("snapshot-{}", self.seq),
            "snapshotSeq": self.seq,
            "format": "LegacyRoot",
            "storageKey": format!("tenant/{session_id}/{}", self.seq),
            "downloadUrl": url,
            "downloadExpiresAt": in_seconds(60).to_rfc3339(),
        }))
        .expect("download")
    }

    async fn settle(&mut self, wait: Duration) -> Vec<String> {
        tokio::time::sleep(wait).await;
        let mut seen = Vec::new();
        while let Ok(message) = self.received.try_recv() {
            seen.extend(describe(message.message));
        }
        seen
    }

    pub(crate) async fn settle_until(&mut self, last: &str) -> Vec<String> {
        let mut seen = Vec::new();
        while seen.last().map(String::as_str) != Some(last) {
            let message = tokio::time::timeout(settings().budgets.snapshot, self.received.recv())
                .await
                .unwrap_or_else(|_| panic!("no {last} within the snapshot budget, saw {seen:?}"))
                .expect("an open channel");
            seen.extend(describe(message.message));
        }
        seen
    }

    async fn settle_until_starts(&mut self, prefix: &str) -> Vec<String> {
        let mut seen = Vec::new();
        while !seen.last().is_some_and(|last: &String| last.starts_with(prefix)) {
            let message = tokio::time::timeout(Duration::from_secs(5), self.received.recv())
                .await
                .unwrap_or_else(|_| panic!("no {prefix} within five seconds, saw {seen:?}"))
                .expect("an open channel");
            seen.extend(describe(message.message));
        }
        seen
    }

    pub(crate) fn hold_saves(&self) {
        self.saves.store(true, Ordering::SeqCst);
    }

    pub(crate) fn log(&self) -> Vec<String> {
        std::mem::take(&mut *self.log.lock().expect("log"))
    }

    pub(crate) fn guest(&self) -> Arc<GuestLink> {
        Arc::clone(&self.vmm.link)
    }

    pub(crate) fn line_gate(&self) -> Arc<tokio::sync::Semaphore> {
        Arc::clone(&self.vmm.line_gate)
    }
}

#[tokio::test]
async fn a_turn_for_a_paused_box_resumes_it() {
    let mut host = host("resume", 2, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(
        host.settle(SETTLE).await,
        ["claim turn-1", "line 1 one", "line 2 two", "complete 2"]
    );
    host.turn("turn-2", "session-1", "three", Vec::new());
    assert_eq!(
        host.settle(SETTLE).await,
        ["claim turn-2", "line 1 three", "complete 1"]
    );
    assert_eq!(
        host.log(),
        [
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1",
            "resume session-1",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn the_claim_goes_out_before_the_boot_and_the_harness_starts_only_once_both_are_done() {
    let mut host = host("claim-before-boot", 1, Harness::Echo, Boot::Slow);
    note(&host.log, "offer late-1".to_string());
    host.turn("late-1", "session-1", "one", Vec::new());
    assert_eq!(
        host.settle(LATE_CLAIM + SETTLE).await,
        ["claim late-1", "line 1 one", "complete 1"]
    );
    assert_eq!(
        host.log(),
        [
            "offer late-1",
            "claim late-1",
            "boot session-1 on tumpel0",
            "claimed late-1",
            "start late-1",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_claim_the_control_plane_answers_ten_minutes_late_still_starts_the_harness() {
    let mut host = host("claim-stalled", 1, Harness::Echo, Boot::Works);
    host.turn("stalled-1", "session-1", "one", Vec::new());
    assert_eq!(
        host.settle(STALLED_CLAIM + SETTLE).await,
        ["claim stalled-1", "line 1 one", "complete 1"]
    );
}

#[tokio::test]
async fn a_turn_the_control_plane_withdraws_at_its_claim_never_reaches_the_harness() {
    let mut host = host("claim-withdrawn", 2, Harness::Echo, Boot::Works);
    host.turn("withdrawn-1", "session-1", "one", Vec::new());
    assert_eq!(host.settle(SETTLE).await, ["claim withdrawn-1"]);
    assert_eq!(host.log(), ["boot session-1 on tumpel0", "pause session-1"]);
    host.turn("turn-2", "session-1", "two", Vec::new());
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
}

#[tokio::test(start_paused = true)]
async fn a_warm_box_outlives_any_delay_once_a_snapshot_holds_it() {
    let mut host = host("outlives", 1, Harness::Echo, Boot::Works);
    let mut turn = host.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    host.send(Command::Turn(Box::new(turn)));
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();
    host.settle(Duration::from_hours(720)).await;
    assert_eq!(host.log(), Vec::<String>::new());
    host.turn("turn-2", "session-1", "two", Vec::new());
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    assert_eq!(
        host.log(),
        ["resume session-1", "reconnect session-1", "pause session-1"]
    );
}

#[tokio::test]
async fn a_snapshot_on_channel_57_stores_the_guest_file_as_one_object_at_the_upload_url() {
    let mut host = host("object-snapshot", 1, Harness::Echo, Boot::Works);
    host.welcome(57);
    host.turn("turn-1", "session-1", "one", Vec::new());
    assert_eq!(host.settle(SETTLE).await, ["claim turn-1", "line 1 one", "complete 1"]);
    host.log();
    host.store.uploads();
    let stored = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    assert_eq!(
        host.log(),
        ["resume session-1", "capture snapshot-1", "pause session-1"]
    );
    assert_eq!(host.store.uploads(), [stored.download_url.to_string()]);
    assert_eq!(host.store.get(stored.download_url.as_str()), Ok(work_tar("session-1")));
}

#[tokio::test]
async fn the_guest_checkout_digest_reaches_the_channel_frame_on_channel_59() {
    let mut host = host("checkout-digest-59", 1, Harness::Echo, Boot::Works);
    host.welcome(59);
    host.turn("turn-1", "session-1", "prebuilt", Vec::new());
    assert_eq!(
        host.settle(SETTLE).await,
        [
            "claim turn-1",
            "ready 0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0",
            "line 1 prebuilt",
            "complete 1"
        ]
    );
}

#[tokio::test]
async fn the_guest_checkout_digest_stays_off_the_channel_frame_on_channel_58() {
    let mut host = host("checkout-digest-58", 1, Harness::Echo, Boot::Works);
    host.welcome(58);
    host.turn("turn-1", "session-1", "prebuilt", Vec::new());
    assert_eq!(
        host.settle(SETTLE).await,
        ["claim turn-1", "line 1 prebuilt", "complete 1"]
    );
}

#[tokio::test]
async fn a_work_snapshot_restores_its_single_object_into_a_cold_box() {
    let mut host = host("work-restore", 1, Harness::Echo, Boot::Works);
    host.welcome(57);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let mut stored = host.snapshot("session-1");
    stored.format = tumpel_protocol::types::ChannelSnapshotFormat::Work;
    host.teardown("session-1");
    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        ["snapshot done", "box gone session-1 box-session-1"]
    );
    host.log();

    host.turn("turn-2", "session-1", "two", vec![stored]);
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    assert_eq!(
        host.log(),
        [
            "restore session-1 var/lib/tumpel/work/head",
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test]
async fn a_snapshot_whose_drive_reads_past_the_snapshot_budget_is_stored_before_its_upload_deadline() {
    let mut fast = settings();
    fast.budgets.snapshot = Duration::from_millis(50);
    let mut host = host_with("slow-cut", 1, Harness::Echo, Boot::Works, fast, 120);
    host.turn("slow-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle(SLOW_CUT * 3).await, ["snapshot done"]);
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_over_a_base_names_each_reused_pack_once_and_counts_every_placement() {
    let mut host = host("reused-packs", 1, Harness::Echo, Boot::Works);
    let mut snapshots = Vec::new();
    for (turn_id, prompt) in [("turn-1", "one"), ("turn-2", "one")] {
        host.turn(turn_id, "session-1", prompt, Vec::new());
        host.settle(SETTLE).await;
        drive(&host)
            .values_mut()
            .next()
            .expect("the box's drive")
            .insert(b"root/0-stable".to_vec(), file(noise(4 * 1024 * 1024, 7)));
        let order = host.snapshot("session-1");
        let mut parts = Vec::new();
        let done = loop {
            match tokio::time::timeout(settings().budgets.snapshot, host.received.recv())
                .await
                .expect("the snapshot ends within its budget")
                .expect("the lifecycle is running")
                .message
                .wired()
            {
                v56::ChannelHostMessage::SnapshotPacks(packs) => parts.push(packs),
                v56::ChannelHostMessage::SnapshotDone(done) => break done,
                _ => {}
            }
        };
        snapshots.push((order, parts, done));
    }
    let [(_, first_parts, first_done), (second, parts, done)] = <[_; 2]>::try_from(snapshots).expect("two snapshots");
    let packs_of = |parts: &[v56::ChannelSnapshotPacks]| -> BTreeSet<String> {
        parts
            .iter()
            .flat_map(|part| part.packs.iter().map(|pack| pack.pack_digest.as_str().to_string()))
            .collect()
    };

    assert_eq!(first_parts[0].part.get(), 1);
    assert!(first_parts.iter().all(|part| part.reused_pack_digests.is_empty()));
    assert!(first_done.chunk_count > 1);
    let first_packs = packs_of(&first_parts);
    let written = packs_of(&parts);
    let reused: Vec<String> = parts
        .iter()
        .flat_map(|part| {
            part.reused_pack_digests
                .iter()
                .map(|digest| digest.as_str().to_string())
        })
        .collect();
    let once: BTreeSet<String> = reused.iter().cloned().collect();
    assert_eq!(once.len(), reused.len(), "{reused:?}");
    assert!(!once.is_empty());
    assert!(once.is_subset(&first_packs), "{once:?} {first_packs:?}");
    assert!(once.is_disjoint(&written), "{once:?} {written:?}");
    let root = decode_root(&host.store.get(second.download_url.as_str()).expect("the root")).expect("the root json");
    let mut bytes = Vec::new();
    for place in &root {
        let pack = host.store.get(&pack_url(&place.pack)).expect("a pack");
        let from = usize::try_from(place.offset).expect("an offset");
        bytes.extend_from_slice(&pack[from..from + place.length as usize]);
    }
    let Layout::Stream(chunks) = decode_layout(&bytes).expect("the manifest") else {
        panic!("the manifest is not a chunk list");
    };
    assert_eq!(usize::try_from(done.chunk_count).expect("a count"), chunks.len());
    let referenced: BTreeSet<String> = chunks.iter().chain(&root).map(|place| place.pack.clone()).collect();
    assert_eq!(referenced, written.union(&once).cloned().collect::<BTreeSet<_>>());
}

fn pack_uploads(uploads: &[String]) -> usize {
    uploads.iter().filter(|url| url.contains("/packs/")).count()
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_checks_its_new_chunks_in_batches_of_100_and_packs_none_the_control_plane_holds() {
    let mut host = host("checked", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let files: Files = (0..120u64)
        .map(|at| {
            (
                format!("root/file-{at:03}").into_bytes(),
                file(noise(1024 * 1024, at + 1)),
            )
        })
        .collect();
    let placed = stage_files(&host, "checked-packs", &files);
    let digests: Vec<String> = placed.iter().map(|place| place.digest.clone()).collect();
    assert!(digests.len() > 100, "{}", digests.len());
    *drive(&host).values_mut().next().expect("the box's drive") = files;
    host.store.2.lock().expect("index").chunks = placed[..60]
        .iter()
        .map(|place| (place.digest.clone(), place.to_wire().expect("a placement")))
        .collect();

    let snapshot = host.snapshot("session-1");
    let mut checks = BTreeMap::new();
    let mut packed = BTreeSet::new();
    loop {
        match tokio::time::timeout(settings().budgets.snapshot, host.received.recv())
            .await
            .expect("the snapshot ends within its budget")
            .expect("the lifecycle is running")
            .message
            .wired()
        {
            v56::ChannelHostMessage::SnapshotChunkCheck(check) => {
                checks.insert(check.check.get(), check.digests.len());
            }
            v56::ChannelHostMessage::SnapshotPacks(packs) => {
                packed.extend(packs.chunks.iter().map(|chunk| chunk.digest.as_str().to_string()));
            }
            v56::ChannelHostMessage::SnapshotFailed(failed) => panic!("the snapshot failed: {failed:?}"),
            v56::ChannelHostMessage::SnapshotDone(_) => break,
            _ => {}
        }
    }

    assert_eq!(
        checks.into_iter().collect::<Vec<_>>(),
        [(1, 100), (2, digests.len() - 100)]
    );
    assert!(digests[..60].iter().all(|digest| !packed.contains(digest)));
    assert!(digests[60..].iter().all(|digest| packed.contains(digest)));
    let (_, stored) = stored_list(&host, snapshot.download_url.as_str());
    assert!(placed[..60].iter().all(|place| stored.contains(place)));
}

#[tokio::test(start_paused = true)]
async fn a_refused_chunk_check_still_stores_the_snapshot_with_every_chunk_packed() {
    let mut host = host("check-refused", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    drive(&host)
        .values_mut()
        .next()
        .expect("the box's drive")
        .insert(b"root/notes".to_vec(), file(noise(3 * 1024 * 1024, 1)));
    host.store.2.lock().expect("index").refuse_checks = true;

    let snapshot = host.snapshot("session-1");
    let mut checked = 0;
    let mut packed = BTreeSet::new();
    loop {
        match tokio::time::timeout(settings().budgets.snapshot, host.received.recv())
            .await
            .expect("the snapshot ends within its budget")
            .expect("the lifecycle is running")
            .message
            .wired()
        {
            v56::ChannelHostMessage::SnapshotChunkCheck(_) => checked += 1,
            v56::ChannelHostMessage::SnapshotPacks(packs) => {
                packed.extend(packs.chunks.iter().map(|chunk| chunk.digest.as_str().to_string()));
            }
            v56::ChannelHostMessage::SnapshotFailed(failed) => panic!("the snapshot failed: {failed:?}"),
            v56::ChannelHostMessage::SnapshotDone(_) => break,
            _ => {}
        }
    }

    assert!(checked >= 1);
    let (_, stored) = stored_list(&host, snapshot.download_url.as_str());
    assert!(stored.iter().all(|place| packed.contains(&place.digest)));
}

#[tokio::test]
async fn a_torn_down_box_restores_its_next_turn_from_the_latest_snapshot() {
    let mut host = host("restore-latest", 2, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    assert_eq!(pack_uploads(&host.store.uploads()), 2);
    host.turn("turn-2", "session-1", "two", Vec::new());
    host.settle(SETTLE).await;
    host.log();
    let second = host.snapshot("session-1");
    host.teardown("session-1");
    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        ["snapshot done", "box gone session-1 box-session-1"]
    );
    assert_eq!(host.log(), ["stop session-1"]);
    let uploads = host.store.uploads();
    assert_eq!(pack_uploads(&uploads), 2, "{uploads:?}");
    assert_eq!(uploads[uploads.len() - 2], second.download_url.as_str());

    host.turn("turn-3", "session-1", "three", vec![second]);
    assert_eq!(
        host.settle(SETTLE).await,
        ["claim turn-3", "line 1 three", "complete 1"]
    );
    assert_eq!(
        host.log(),
        [
            "restore session-1 root/turn-1,root/turn-2",
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_of_10000_small_files_lists_about_one_chunk_a_mib_and_restores_the_same_files() {
    let mut host = host_with("stream-10000", 2, Harness::Echo, Boot::Works, settings(), 120);
    let (image, expected) = crate::snapshot::tests::small_files_drive("stream-10000-drive");
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    *host.vmm.ext4.lock().expect("ext4") = Some(image);
    let first = host.snapshot("session-1");
    host.teardown("session-1");
    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        ["snapshot done", "box gone session-1 box-session-1"]
    );
    let (first_root, chunks) = stored_list(&host, first.download_url.as_str());
    let streamed: u64 = chunks.iter().map(|place| u64::from(place.length)).sum();
    let listed = chunks.len() as u64;
    let mib = 1024 * 1024;
    assert!(
        streamed > 50 * mib && listed * 10 * mib >= streamed * 8 && listed * 10 * mib <= streamed * 12,
        "{listed} chunks for {streamed} bytes"
    );
    let written: BTreeMap<String, usize> = host
        .store
        .0
        .lock()
        .expect("store")
        .iter()
        .filter_map(|(url, bytes)| {
            url.strip_prefix(&pack_url(""))
                .map(|pack| (pack.to_string(), bytes.len()))
        })
        .collect();
    assert!(written.values().all(|size| *size <= 16 * 1024 * 1024), "{written:?}");
    assert!(
        first_root.iter().all(|place| written.contains_key(&place.pack)),
        "{first_root:?}"
    );
    *host.vmm.ext4.lock().expect("ext4") = None;
    drive(&host).clear();

    host.turn("turn-2", "session-1", "two", vec![first]);
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    let mut restored = drive(&host).values().next().expect("the restored drive").clone();
    restored.remove(b"root/turn-2".as_slice());
    let listing: BTreeMap<String, String> = restored
        .into_iter()
        .map(|(path, (entry, content))| {
            let shown = match entry.kind {
                Kind::Dir => "dir".to_string(),
                _ => format!(
                    "file {} {}",
                    content.len(),
                    crate::snapshot::hex(ring::digest::digest(&ring::digest::SHA256, &content).as_ref())
                ),
            };
            (String::from_utf8(path).expect("a UTF-8 path"), shown)
        })
        .collect();
    assert_eq!(listing, expected);

    let second = host.snapshot("session-1");
    let mut checked = BTreeSet::new();
    loop {
        match tokio::time::timeout(settings().budgets.snapshot, host.received.recv())
            .await
            .expect("the snapshot ends within its budget")
            .expect("the lifecycle is running")
            .message
            .wired()
        {
            v56::ChannelHostMessage::SnapshotChunkCheck(check) => {
                checked.extend(check.digests.iter().map(|digest| digest.as_str().to_string()));
            }
            v56::ChannelHostMessage::SnapshotFailed(failed) => panic!("the snapshot failed: {failed:?}"),
            v56::ChannelHostMessage::SnapshotDone(_) => break,
            _ => {}
        }
    }
    let (_, next) = stored_list(&host, second.download_url.as_str());
    let restored_base: BTreeSet<&str> = chunks
        .iter()
        .chain(&first_root)
        .map(|place| place.digest.as_str())
        .collect();
    let new: BTreeSet<String> = next
        .iter()
        .map(|place| place.digest.clone())
        .filter(|digest| !restored_base.contains(digest.as_str()))
        .collect();
    assert!(
        !new.is_empty() && new.len() < next.len(),
        "{} of {}",
        new.len(),
        next.len()
    );
    assert_eq!(checked, new);
}

#[tokio::test(start_paused = true)]
async fn a_format_2_chunk_list_without_an_idx_restores_its_tar_stream_through_restore_chunks() {
    let mut host = host("format-2", 1, Harness::Echo, Boot::Works);
    let sha256 = |bytes: &[u8]| crate::snapshot::hex(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref());
    let mut seed = 7u32;
    let notes: Vec<u8> = (0..600 * 1024)
        .map(|_| {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            seed.to_le_bytes()[2]
        })
        .collect();
    let mut tar = tar::Builder::new(Vec::new());
    for (path, content) in [("root/notes", notes.as_slice()), ("root/turn-1", b"one".as_slice())] {
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o644);
        header.set_uid(0);
        header.set_gid(0);
        header.set_size(content.len() as u64);
        header.set_mtime(1);
        tar.append_data(&mut header, path, content).expect("a tar entry");
    }
    let stream = tar.into_inner().expect("the tar stream");
    let chunks: Vec<Vec<u8>> = crate::snapshot::chunks(stream.as_slice())
        .collect::<Result<_, _>>()
        .expect("the chunks");
    assert!(chunks.len() > 2, "{}", chunks.len());
    let data_pack = chunks.concat();
    let data_digest = sha256(&data_pack);

    let mut list = b"TPCL".to_vec();
    for word in [1u32, 1, u32::try_from(chunks.len()).expect("a count")] {
        list.extend(word.to_le_bytes());
    }
    list.extend(ring::digest::digest(&ring::digest::SHA256, &data_pack).as_ref());
    let mut offset = 0u32;
    for chunk in &chunks {
        let length = u32::try_from(chunk.len()).expect("a length");
        list.extend(ring::digest::digest(&ring::digest::SHA256, chunk).as_ref());
        for word in [0u32, offset, length] {
            list.extend(word.to_le_bytes());
        }
        offset += length;
    }
    assert_eq!(list.len(), 16 + 32 + 44 * chunks.len());
    let list_digest = sha256(&list);
    let root = crate::snapshot::encode_root(&[crate::snapshot::Place {
        digest: list_digest.clone(),
        pack: list_digest.clone(),
        offset: 0,
        length: u32::try_from(list.len()).expect("a length"),
    }])
    .expect("the root");
    let root_url = "https://store.example/session-1/format-2";
    {
        let mut objects = host.store.0.lock().expect("store");
        objects.insert(root_url.to_string(), root);
        objects.insert(pack_url(&data_digest), data_pack.clone());
        objects.insert(pack_url(&list_digest), list.clone());
        let mut index = host.store.2.lock().expect("index");
        index.packs.insert(
            data_digest.clone(),
            std::num::NonZeroU64::new(data_pack.len() as u64).expect("a size"),
        );
        index.packs.insert(
            list_digest.clone(),
            std::num::NonZeroU64::new(list.len() as u64).expect("a size"),
        );
    }
    let download: ChannelSnapshotDownload = serde_json::from_value(json!({
        "snapshotId": "snapshot-1",
        "snapshotSeq": 1,
        "format": "LegacyRoot",
        "storageKey": "tenant/session-1/1",
        "downloadUrl": root_url,
        "downloadExpiresAt": in_seconds(60).to_rfc3339(),
    }))
    .expect("download");

    host.turn("turn-2", "session-1", "two", vec![download]);
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    assert_eq!(
        host.log(),
        [
            "restore session-1 root/notes,root/turn-1",
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_format_1_manifest_from_the_old_writer_restores_its_multi_chunk_file() {
    let mut host = host("format-1", 1, Harness::Echo, Boot::Works);
    let sha256 = |bytes: &[u8]| crate::snapshot::hex(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref());
    let (head, tail) = (b"format one ".as_slice(), b"keeps restoring".as_slice());
    let data_pack = [head, tail].concat();
    let data_digest = sha256(&data_pack);
    let manifest = serde_json::to_vec(&json!({"entries": [
        {"kind": "Directory", "path": "root", "mode": 0o755, "uid": 0, "gid": 0, "mtimeSeconds": 1, "mtimeNanos": 0},
        {"kind": "File", "path": "root/notes", "mode": 0o644, "uid": 0, "gid": 0, "mtimeSeconds": 1, "mtimeNanos": 0,
         "sizeBytes": data_pack.len(), "chunks": [
            {"digest": sha256(head), "packDigest": data_digest, "offset": 0, "length": head.len()},
            {"digest": sha256(tail), "packDigest": data_digest, "offset": head.len(), "length": tail.len()}
        ]}
    ]}))
    .expect("the manifest");
    let manifest_digest = sha256(&manifest);
    let root = serde_json::to_vec(&json!({"manifest": [
        {"digest": manifest_digest, "packDigest": manifest_digest, "offset": 0, "length": manifest.len()}
    ]}))
    .expect("the root");
    let root_url = "https://store.example/session-1/format-1";
    {
        let mut objects = host.store.0.lock().expect("store");
        objects.insert(root_url.to_string(), root);
        objects.insert(pack_url(&data_digest), data_pack.clone());
        objects.insert(pack_url(&manifest_digest), manifest.clone());
        let mut index = host.store.2.lock().expect("index");
        for (digest, size) in [(&data_digest, data_pack.len()), (&manifest_digest, manifest.len())] {
            index
                .packs
                .insert(digest.clone(), std::num::NonZeroU64::new(size as u64).expect("a size"));
        }
    }
    let download: ChannelSnapshotDownload = serde_json::from_value(json!({
        "snapshotId": "snapshot-1",
        "snapshotSeq": 1,
        "format": "LegacyRoot",
        "storageKey": "tenant/session-1/1",
        "downloadUrl": root_url,
        "downloadExpiresAt": in_seconds(60).to_rfc3339(),
    }))
    .expect("download");

    host.turn("turn-1", "session-1", "one", vec![download]);
    assert_eq!(host.settle(SETTLE).await, ["claim turn-1", "line 1 one", "complete 1"]);
    assert_eq!(
        host.log(),
        [
            "restore session-1 root,root/notes",
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1"
        ]
    );
    let restored = drive(&host).values().next().expect("the restored drive").clone();
    assert_eq!(
        restored
            .get(b"root/notes".as_slice())
            .map(|(_, content)| content.clone()),
        Some(data_pack)
    );
}

fn publish_stream(host: &Host, name: &str, stream: &[u8]) -> ChannelSnapshotDownload {
    let dir = staging(&format!("{name}-packs"));
    let cache = crate::snapshot::ChunkCache::new(dir.join("chunks"));
    cache.create().expect("a chunk cache");
    let digests: Vec<String> = crate::snapshot::chunks(stream)
        .map(|chunk| cache.put(&chunk.expect("a chunk")).expect("a cached chunk"))
        .collect();
    let staged = crate::snapshot::stage_stream(
        &digests,
        crate::snapshot::Places::new(),
        crate::snapshot::Places::new(),
        &cache,
        &dir,
    )
    .expect("the staged stream");
    for pack in &staged.packs {
        host.store
            .upload_checked_now(&pack_url(&pack.digest), &pack.path, &pack.digest)
            .map_err(String::from)
            .expect("the pack uploads");
        host.store.2.lock().expect("index").packs.insert(
            pack.digest.clone(),
            std::num::NonZeroU64::new(pack.size).expect("a size"),
        );
    }
    let root_url = format!("https://store.example/session-1/{name}");
    host.store
        .upload_now(&root_url, &staged.root)
        .map_err(String::from)
        .expect("the root uploads");
    serde_json::from_value(json!({
        "snapshotId": name,
        "snapshotSeq": 1,
        "format": "LegacyRoot",
        "storageKey": format!("tenant/session-1/{name}"),
        "downloadUrl": root_url,
        "downloadExpiresAt": in_seconds(60).to_rfc3339(),
    }))
    .expect("download")
}

fn inode_dense_stream(sizes: &[usize]) -> Vec<u8> {
    let mut tar = tar::Builder::new(Vec::new());
    for (index, size) in sizes.iter().enumerate() {
        tar.append_pax_extensions([("mtime", b"1.5".as_slice())])
            .expect("a pax record");
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o644);
        header.set_uid(0);
        header.set_gid(0);
        header.set_size(*size as u64);
        header.set_mtime(1);
        tar.append_data(&mut header, format!("root/f{index:02}"), vec![7u8; *size].as_slice())
            .expect("a tar entry");
    }
    tar.into_inner().expect("the tar stream")
}

#[tokio::test(start_paused = true)]
async fn a_format_2_image_that_fills_the_box_disk_restores_though_its_stream_is_larger_than_the_disk() {
    let mut host = host("format-2-full", 1, Harness::Echo, Boot::Works);
    let sizes: Vec<usize> = [vec![16 * 1024; 44], vec![12 * 1024; 20]].concat();
    let stream = inode_dense_stream(&sizes);
    assert_eq!(sizes.iter().sum::<usize>(), 966_656);
    assert_eq!(stream.len(), 1_065_984);
    let tree = staging("format-2-full-tree");
    tar::Archive::new(stream.as_slice())
        .unpack(tree.join("upper"))
        .expect("the stream extracts");
    let formatted = std::process::Command::new(crate::snapshot::tests::sbin("mkfs.ext4"))
        .args([
            "-q",
            "-F",
            "-I",
            "256",
            "-E",
            "lazy_itable_init=1,lazy_journal_init=1,nodiscard",
            "-d",
        ])
        .arg(&tree)
        .arg(tree.with_extension("ext4"))
        .arg("1M")
        .output()
        .expect("mkfs.ext4 runs");
    assert!(
        formatted.status.success(),
        "{}",
        String::from_utf8_lossy(&formatted.stderr)
    );
    let download = publish_stream(&host, "full", &stream);
    let mut turn = host.box_turn("turn-2", "session-1", "two", vec![download], 300);
    turn.box_disk_mib = Some(1);

    host.send(Command::Turn(Box::new(turn)));

    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    assert!(
        host.log().contains(&"boot session-1 on tumpel0".to_string()),
        "{:?}",
        host.log()
    );
}

#[tokio::test(start_paused = true)]
async fn a_format_2_image_with_one_byte_or_one_entry_beyond_the_box_disk_is_refused_after_reassembly() {
    let mut fills = vec![16 * 1024; 64];
    fills[0] += 1;
    let mut crowds = vec![16 * 1024; 64];
    crowds.push(0);
    for (name, sizes, refusal) in [
        ("over-bytes", fills, "holds 1048577 bytes, more than the 1048576 bytes of the box's disk; raise the persona's boxDiskMib"),
        ("over-entries", crowds, "holds 65 entries, more than the 64 files the box's disk of 1048576 bytes can hold; raise the persona's boxDiskMib"),
    ] {
        let mut host = host(&format!("format-2-{name}"), 1, Harness::Echo, Boot::Works);
        let download = publish_stream(&host, name, &inode_dense_stream(&sizes));
        let mut turn = host.box_turn("turn-2", "session-1", "two", vec![download], 300);
        turn.box_disk_mib = Some(1);

        host.send(Command::Turn(Box::new(turn)));

        let seen = host.settle(SETTLE).await;
        assert!(
            seen.len() == 2
                && seen[1].starts_with(&format!("failed {}", TurnFailureReason::SnapshotUnreadable))
                && seen[1].contains(refusal),
            "{seen:?}"
        );
        assert!(!host.log().iter().any(|line| line.starts_with("boot")), "{:?}", host.log());
        assert_eq!(host.staging.mib(), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_asks_for_no_held_chunks_and_uploads_every_chunk_its_base_does_not_place() {
    let mut host = host("unasked", 1, Harness::Echo, Boot::Works);
    let mut snapshots = Vec::new();
    for (turn_id, prompt) in [("turn-1", "one"), ("turn-2", "two")] {
        host.turn(turn_id, "session-1", prompt, Vec::new());
        host.settle(SETTLE).await;
        let order = host.snapshot("session-1");
        let mut sent = BTreeSet::new();
        loop {
            match tokio::time::timeout(settings().budgets.snapshot, host.received.recv())
                .await
                .expect("the snapshot ends within its budget")
                .expect("the lifecycle is running")
                .message
                .wired()
            {
                v56::ChannelHostMessage::SnapshotChunks(asked) => {
                    panic!("the snapshot asked for held chunks: {asked:?}")
                }
                v56::ChannelHostMessage::SnapshotPacks(packs) => {
                    sent.extend(packs.chunks.iter().map(|chunk| chunk.digest.as_str().to_string()));
                }
                v56::ChannelHostMessage::SnapshotDone(_) => break,
                _ => {}
            }
        }
        let root = decode_root(&host.store.get(order.download_url.as_str()).expect("the root")).expect("the root json");
        let mut bytes = Vec::new();
        for place in &root {
            let pack = host.store.get(&pack_url(&place.pack)).expect("a pack");
            let from = usize::try_from(place.offset).expect("an offset");
            bytes.extend_from_slice(&pack[from..from + place.length as usize]);
        }
        let Layout::Stream(chunks) = decode_layout(&bytes).expect("the manifest") else {
            panic!("the manifest is not a chunk list");
        };
        let placed: BTreeSet<String> = chunks.iter().chain(&root).map(|place| place.digest.clone()).collect();
        snapshots.push((sent, placed));
    }
    let [(first_sent, first_placed), (second_sent, second_placed)] =
        <[_; 2]>::try_from(snapshots).expect("two snapshots");

    assert_eq!(first_sent, first_placed);
    assert!(!second_sent.is_empty());
    assert_eq!(
        second_sent,
        second_placed
            .difference(&first_placed)
            .cloned()
            .collect::<BTreeSet<_>>()
    );
}

struct Sent {
    snapshot_id: EntityId,
    written: BTreeSet<String>,
    reused: BTreeSet<String>,
    checked: BTreeSet<String>,
}

async fn sent_by_snapshot(host: &mut Host, snapshot_id: EntityId) -> Sent {
    let mut sent = Sent {
        snapshot_id,
        written: BTreeSet::new(),
        reused: BTreeSet::new(),
        checked: BTreeSet::new(),
    };
    loop {
        match tokio::time::timeout(settings().budgets.snapshot, host.received.recv())
            .await
            .expect("the snapshot ends within its budget")
            .expect("the lifecycle is running")
            .message
            .wired()
        {
            v56::ChannelHostMessage::SnapshotChunkCheck(check) => {
                sent.checked
                    .extend(check.digests.iter().map(|digest| digest.as_str().to_string()));
            }
            v56::ChannelHostMessage::SnapshotPacks(packs) => {
                sent.written
                    .extend(packs.packs.iter().map(|pack| pack.pack_digest.as_str().to_string()));
                sent.reused.extend(
                    packs
                        .reused_pack_digests
                        .iter()
                        .map(|digest| digest.as_str().to_string()),
                );
            }
            v56::ChannelHostMessage::SnapshotDone(done) if done.snapshot_id.as_str() == sent.snapshot_id.as_str() => {
                return sent
            }
            _ => {}
        }
    }
}

fn noise(length: usize, seed: u64) -> Vec<u8> {
    let mut state = seed;
    (0..length)
        .map(|_| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()[0]
        })
        .collect()
}

fn file(bytes: Vec<u8>) -> (Entry, Vec<u8>) {
    let entry = Entry {
        kind: Kind::File {
            size: bytes.len() as u64,
        },
        mode: 0o644,
        uid: 0,
        gid: 0,
        mtime: 1,
        mtime_nanos: 0,
    };
    (entry, bytes)
}

fn drive(host: &Host) -> std::sync::MutexGuard<'_, HashMap<PathBuf, Files>> {
    host.vmm.drives.lock().expect("drives")
}

fn stage_files(host: &Host, name: &str, files: &Files) -> Vec<Place> {
    let dir = staging(name);
    let cache = crate::snapshot::ChunkCache::new(dir.join("chunks"));
    cache.create().expect("a cache");
    let digests: Vec<String> = crate::snapshot::cut_stream(&Tree(files.clone()), &cache, &|_| true)
        .expect("cut")
        .into_iter()
        .map(|(digest, _)| digest)
        .collect();
    let staged = crate::snapshot::stage_stream(
        &digests,
        crate::snapshot::Places::new(),
        crate::snapshot::Places::new(),
        &cache,
        &dir,
    )
    .expect("the staged stream");
    for pack in &staged.packs {
        host.store
            .upload_checked_now(&pack_url(&pack.digest), &pack.path, &pack.digest)
            .map_err(String::from)
            .expect("the pack uploads");
    }
    staged.base.chunks
}

fn stored_list(host: &Host, root_url: &str) -> (Vec<Place>, Vec<Place>) {
    let root = decode_root(&host.store.get(root_url).expect("the root")).expect("the root json");
    let mut bytes = Vec::new();
    for place in &root {
        let pack = host.store.get(&pack_url(&place.pack)).expect("a pack");
        let from = usize::try_from(place.offset).expect("an offset");
        bytes.extend_from_slice(&pack[from..from + place.length as usize]);
    }
    let Layout::Stream(chunks) = decode_layout(&bytes).expect("the manifest") else {
        panic!("the manifest is not a chunk list");
    };
    (root, chunks)
}

async fn snapshot_after_turn(host: &mut Host, turn_id: &str, prompt: &str) -> Sent {
    host.turn(turn_id, "session-1", prompt, Vec::new());
    host.settle(SETTLE).await;
    drive(host)
        .values_mut()
        .next()
        .expect("the box's drive")
        .insert(b"root/0-stable".to_vec(), file(noise(4 * 1024 * 1024, 7)));
    let order = host.snapshot("session-1");
    sent_by_snapshot(host, order.snapshot_id).await
}

fn stored(host: &Host, sent: &Sent) -> bool {
    sent.written.iter().all(|pack| host.store.holds(&pack_url(pack)))
}

async fn assert_dirty(host: &mut Host) {
    host.teardown("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [failure] if failure.starts_with(&format!(
            "teardown failed {}:",
            ChannelBoxTeardownFailureReason::BoxDirty
        ))),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_request_repeated_while_it_runs_runs_once_and_the_next_snapshot_builds_on_it() {
    let mut host = host("repeat-while-running", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    drive(&host)
        .values_mut()
        .next()
        .expect("the box's drive")
        .insert(b"root/0-stable".to_vec(), file(noise(4 * 1024 * 1024, 7)));
    let order = host.snapshot("session-1");
    host.send(Command::Snapshot(host.snapshot_order(1, "session-1", "box-session-1")));
    let first = sent_by_snapshot(&mut host, order.snapshot_id).await;
    tokio::time::sleep(settings().budgets.snapshot).await;
    assert!(host.received.try_recv().is_err(), "the repeat sent nothing");
    let next = snapshot_after_turn(&mut host, "turn-2", "two").await;

    assert!(!first.written.is_empty());
    assert!(next.checked.is_disjoint(&first.checked), "{:?}", next.checked);
    assert!(!next.reused.is_empty());
    assert!(next.reused.is_subset(&first.written));
}

#[tokio::test(start_paused = true)]
async fn a_repeated_teardown_stops_one_box_and_answers_box_gone_twice() {
    let mut host = host("repeat-teardown", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();
    host.teardown("session-1");
    host.teardown("session-1");

    assert_eq!(
        host.settle(SETTLE).await,
        ["box gone session-1 box-session-1", "box gone session-1 box-session-1"]
    );
    assert_eq!(host.log(), ["stop session-1"]);
}

#[tokio::test(start_paused = true)]
async fn a_refused_snapshot_done_leaves_an_empty_base_and_a_dirty_box_and_the_next_snapshot_stores() {
    let mut host = host("snapshot-done-refused", 1, Harness::Echo, Boot::Works);
    let first = snapshot_after_turn(&mut host, "turn-1", "one").await;
    host.accepting.store(false, Ordering::SeqCst);
    let refused = snapshot_after_turn(&mut host, "turn-2", "two").await;
    host.commands
        .send(Input::SnapshotFailed(refused.snapshot_id.clone()))
        .expect("send");
    host.settle(SETTLE).await;
    assert_dirty(&mut host).await;
    host.accepting.store(true, Ordering::SeqCst);
    let next = snapshot_after_turn(&mut host, "turn-3", "three").await;

    assert_eq!(next.reused, BTreeSet::new());
    assert!(next.reused.is_disjoint(&refused.written));
    assert!(!next.checked.is_disjoint(&first.checked), "{:?}", next.checked);
    assert!(stored(&host, &next), "{:?}", next.written);
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_not_stored_cancels_the_later_snapshot_on_its_base_and_the_next_one_starts_empty() {
    let mut host = host("late-not-stored", 1, Harness::Echo, Boot::Works);
    let first = snapshot_after_turn(&mut host, "turn-1", "one").await;
    host.turn("turn-2", "session-1", "two", Vec::new());
    host.settle(SETTLE).await;
    let built = host.snapshot("session-1");
    host.commands
        .send(Input::SnapshotNotStored(first.snapshot_id.clone()))
        .expect("send");
    let built_on_first = host.settle(settings().budgets.snapshot).await;
    assert_eq!(
        built_on_first,
        [format!(
            "snapshot failed {}: snapshot {} was built on snapshot {}, which the control plane did not store, so it was stopped; the next snapshot starts from an empty base",
            ChannelSnapshotFailureReason::NotAnswered,
            *built.snapshot_id,
            *first.snapshot_id
        )]
    );
    assert_dirty(&mut host).await;
    let next = snapshot_after_turn(&mut host, "turn-3", "three").await;

    assert!(
        next.reused.is_disjoint(&first.written),
        "{:?} {:?}",
        next.reused,
        first.written
    );
    assert!(!next.checked.is_disjoint(&first.checked), "{:?}", next.checked);
    assert!(stored(&host, &next), "{:?}", next.written);
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_not_stored_after_its_ack_marks_the_box_dirty_so_idle_does_not_discard_it() {
    let mut host = host("not-stored-after-ack", 1, Harness::Echo, Boot::Works);
    let acked = snapshot_after_turn(&mut host, "turn-1", "one").await;
    host.settle(SETTLE).await;
    host.commands
        .send(Input::SnapshotNotStored(acked.snapshot_id))
        .expect("send");

    assert_eq!(host.settle(Duration::from_secs(1000)).await, Vec::<String>::new());
    assert_dirty(&mut host).await;
}

#[tokio::test(start_paused = true)]
async fn a_stored_snapshot_keeps_its_base_and_the_next_snapshot_checks_only_new_digests() {
    let mut host = host("stored-keeps-base", 1, Harness::Echo, Boot::Works);
    let first = snapshot_after_turn(&mut host, "turn-1", "one").await;
    let next = snapshot_after_turn(&mut host, "turn-2", "two").await;

    assert!(first.checked.len() > 1, "{:?}", first.checked);
    assert!(next.checked.is_disjoint(&first.checked), "{:?}", next.checked);
    assert!(!next.checked.is_empty());
    assert!(!next.reused.is_empty());
    assert!(next.reused.is_subset(&first.written));
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_not_stored_after_a_handover_leaves_the_next_snapshot_reusing_none_of_its_packs() {
    let mut old = host("not-stored-handover", 1, Harness::Echo, Boot::Works);
    snapshot_after_turn(&mut old, "turn-1", "one").await;
    let not_stored = snapshot_after_turn(&mut old, "turn-2", "two").await.snapshot_id;
    let mut new = old.hand_over().await;
    new.commands.send(Input::SnapshotNotStored(not_stored)).expect("send");
    let next = snapshot_after_turn(&mut new, "turn-3", "three").await;

    assert_eq!(next.reused, BTreeSet::new());
    assert!(!next.written.is_empty());
    assert!(stored(&new, &next), "{:?}", next.written);
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_not_stored_after_a_crash_leaves_the_next_snapshot_reusing_none_of_its_packs() {
    let mut old = host("not-stored-crash", 1, Harness::Echo, Boot::Works);
    snapshot_after_turn(&mut old, "turn-1", "one").await;
    let not_stored = snapshot_after_turn(&mut old, "turn-2", "two").await.snapshot_id;
    let mut standing = old.standing();
    old.keep_guest(&mut standing.boxes[0], 40);
    let mut new = old.crashed(standing, false);
    drop(old);
    new.commands.send(Input::SnapshotNotStored(not_stored)).expect("send");
    let next = snapshot_after_turn(&mut new, "turn-3", "three").await;

    assert_eq!(next.reused, BTreeSet::new());
    assert!(!next.written.is_empty());
    assert!(stored(&new, &next), "{:?}", next.written);
}

#[tokio::test]
async fn a_box_on_another_host_downloads_the_chunks_its_cache_lacks() {
    let mut first = host("first-host", 1, Harness::Echo, Boot::Works);
    first.turn("turn-1", "session-1", "one", Vec::new());
    first.settle(SETTLE).await;
    let snapshot = first.snapshot("session-1");
    assert_eq!(first.settle_until("snapshot done").await, ["snapshot done"]);

    let mut second = host_on(
        "second-host",
        first.store.clone(),
        1,
        Harness::Echo,
        Boot::Works,
        settings(),
        120,
    );
    second.turn("turn-2", "session-1", "two", vec![snapshot]);
    assert_eq!(
        second.settle(SETTLE).await,
        ["claim turn-2", "line 1 two", "complete 1"]
    );
    assert_eq!(second.log()[0], "restore session-1 root/turn-1");
    let left: Vec<_> = std::fs::read_dir(second.vmm.session_dir("session-1"))
        .expect("the box disk directory")
        .map(|entry| entry.expect("an entry").file_name())
        .collect();
    assert!(
        left.is_empty(),
        "the restore archive and its chunks outlived the boot: {left:?}"
    );
}

#[tokio::test]
async fn a_snapshot_after_a_restore_on_another_host_uploads_no_chunk() {
    let mut first = host("restored-first", 1, Harness::Echo, Boot::Works);
    first.turn("turn-1", "session-1", "one", Vec::new());
    first.settle(SETTLE).await;
    let snapshot = first.snapshot("session-1");
    assert_eq!(first.settle_until("snapshot done").await, ["snapshot done"]);
    first.store.uploads();

    let mut second = host_on(
        "restored-second",
        first.store.clone(),
        1,
        Harness::Reader,
        Boot::Works,
        settings(),
        120,
    );
    second.seq = first.seq;
    second.turn("turn-2", "session-1", "two", vec![snapshot]);
    assert_eq!(
        second.settle(SETTLE).await,
        ["claim turn-2", "line 1 two", "complete 1"]
    );
    let again = second.snapshot("session-1");
    assert_eq!(second.settle_until("snapshot done").await, ["snapshot done"]);
    let uploads = second.store.uploads();
    assert_eq!(uploads.len(), 2, "{uploads:?}");
    assert_eq!(uploads[0], again.download_url.to_string());
    assert!(uploads[1].starts_with(&format!("{BUCKET}/index/")), "{uploads:?}");
}

#[tokio::test]
async fn a_restore_missing_a_chunk_fails_the_turn_snapshot_unreadable() {
    let mut first = host("missing-chunk", 1, Harness::Echo, Boot::Works);
    first.turn("turn-1", "session-1", "one", Vec::new());
    first.settle(SETTLE).await;
    let snapshot = first.snapshot("session-1");
    first.settle(SETTLE).await;
    first
        .store
        .0
        .lock()
        .expect("store")
        .retain(|url, _| !url.contains("/packs/"));

    let mut second = host_on(
        "missing-chunk-2",
        first.store.clone(),
        1,
        Harness::Echo,
        Boot::Works,
        settings(),
        120,
    );
    second.turn("turn-2", "session-1", "two", vec![snapshot]);
    let seen = second.settle(SETTLE).await;
    assert!(
        seen.len() == 2
            && seen[0] == "claim turn-2"
            && seen[1].starts_with(&format!("failed {}", TurnFailureReason::SnapshotUnreadable))
            && seen[1].contains("snapshot-1 (seq 1) of session session-1"),
        "{seen:?}"
    );
    assert!(!second.vmm.session_dir("session-1").exists());
}

#[tokio::test]
async fn a_failed_wake_preserves_the_retained_overlay_until_an_explicit_discard() {
    let mut host = host("retained-boot-failure", 1, Harness::Echo, Boot::FailsBind);
    let session = host.vmm.session_dir("session-1");
    std::fs::create_dir_all(&session).expect("the retained session directory");
    let overlay = session.join(OVERLAY_DRIVE);
    std::fs::write(&overlay, b"retained").expect("the retained overlay");

    for turn_id in ["turn-1", "turn-2"] {
        host.turn(turn_id, "session-1", "one", Vec::new());
        let seen = host.settle_until_starts("failed ").await;
        assert!(
            seen.last()
                .is_some_and(|line| line.starts_with(&format!("failed {}", TurnFailureReason::BoxBootFailed))),
            "{seen:?}"
        );
        assert_eq!(
            std::fs::read(&overlay).expect("the failed wake retains its overlay"),
            b"retained"
        );
    }

    host.discard("session-1");
    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        ["box gone session-1 box-session-1"]
    );
    assert!(
        !session.exists(),
        "an explicit discard removes the retained session directory"
    );
}

#[tokio::test]
async fn a_retained_overlay_wakes_without_downloading_an_offered_snapshot() {
    let mut host = host("retained-skips-snapshot", 1, Harness::Echo, Boot::Works);
    let session = host.vmm.session_dir("session-1");
    std::fs::create_dir_all(&session).expect("the retained session directory");
    let overlay = session.join(OVERLAY_DRIVE);
    std::fs::write(&overlay, b"retained").expect("the retained overlay");
    let snapshot = serde_json::from_value(json!({
        "snapshotId": "snapshot-1",
        "snapshotSeq": 1,
        "format": "LegacyRoot",
        "storageKey": "tenant/session-1/1",
        "downloadUrl": "https://store.example/session-1/expired",
        "downloadExpiresAt": "2000-01-01T00:00:00Z"
    }))
    .expect("an expired snapshot offer");

    host.turn("turn-1", "session-1", "one", vec![snapshot]);

    let claim = tokio::time::timeout(settings().budgets.snapshot, host.received.recv())
        .await
        .expect("a claim within the snapshot budget")
        .expect("an open channel")
        .message;
    assert!(matches!(claim, ChannelHostMessage::TurnClaim(claim) if claim.retained_disk == Some(true)));
    assert_eq!(host.settle_until("complete 1").await, ["line 1 one", "complete 1"]);
    assert_eq!(
        host.log(),
        ["boot session-1 on tumpel0", "reconnect session-1", "pause session-1"]
    );
    assert_eq!(std::fs::read(&overlay).expect("the retained overlay"), b"retained");
}

#[tokio::test]
async fn a_machine_enrolled_again_restores_the_offered_snapshot_instead_of_booting_a_disk_it_kept() {
    let mut elsewhere = host("enrolled-again-elsewhere", 1, Harness::Echo, Boot::Works);
    elsewhere.turn("turn-1", "session-1", "one", Vec::new());
    elsewhere.settle(SETTLE).await;
    let newer = elsewhere.snapshot("session-1");
    assert_eq!(elsewhere.settle_until("snapshot done").await, ["snapshot done"]);

    let vmm = memory_vmm(staging("enrolled-again"), Harness::Echo, Boot::Works);
    std::fs::create_dir_all(vmm.session_dir("session-1")).expect("the session directory");
    std::fs::write(vmm.session_dir("session-1").join(OVERLAY_DRIVE), b"older work").expect("the old disk");
    let store = elsewhere.store.clone();
    let mut enrolled_again = start_host(vmm, store, 1, settings(), 120, None, Some(55), None, false);

    enrolled_again.turn("turn-2", "session-1", "two", vec![newer]);
    assert_eq!(
        enrolled_again.settle(SETTLE).await,
        ["claim turn-2", "line 1 two", "complete 1"]
    );
    assert_eq!(
        enrolled_again.log(),
        [
            "restore session-1 root/turn-1",
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_refused_claim_stops_a_cold_turn_while_its_restore_root_is_held() {
    let mut first = host("refused-claim-source", 1, Harness::Echo, Boot::Works);
    first.turn("turn-1", "session-1", "one", Vec::new());
    first.settle_until("complete 1").await;
    let snapshot = first.snapshot("session-1");
    assert_eq!(first.settle_until("snapshot done").await, ["snapshot done"]);

    let hold = Arc::new((Notify::new(), Notify::new()));
    let mut store = first.store.clone();
    store.5 = Some((snapshot.download_url.to_string(), Arc::clone(&hold)));
    let mut second = host_on(
        "refused-claim-restore",
        store,
        1,
        Harness::Echo,
        Boot::Works,
        settings(),
        120,
    );
    second.turn("refused-claim", "session-1", "two", vec![snapshot]);
    let claim = second.received.recv().await.expect("claim").message;
    assert!(matches!(
        &claim,
        ChannelHostMessage::TurnClaim(claim)
            if claim.turn_id.as_str() == "refused-claim" && claim.retained_disk.is_none()
    ));
    tokio::time::timeout(Duration::from_secs(5), hold.0.notified())
        .await
        .expect("the restore downloads its root");

    let refused_at = tokio::time::Instant::now();
    second.answers.deliver(Answer::Refused(
        Key::claim(&"refused-claim".try_into().expect("turn id")),
        "the turn offer expired".to_string(),
    ));
    let handover = tokio::time::timeout(SETTLE, second.ask_handover())
        .await
        .expect("handover before the root is released")
        .expect("handover settles");
    assert_eq!(tokio::time::Instant::now(), refused_at);
    assert_eq!(handover.boxes, []);
    hold.1.notify_one();
    assert!(second.log().is_empty(), "the cancelled restore never starts a VM");
    assert!(!second.vmm.session_dir("session-1").exists());
    assert!(
        second.received.try_recv().is_err(),
        "the channel owns the terminal failure"
    );
}

#[tokio::test(start_paused = true)]
async fn a_refused_warm_claim_pauses_the_box_and_keeps_it_for_another_turn() {
    let mut host = host("refused-warm-claim", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.log();

    host.turn("refused-claim", "session-1", "two", Vec::new());
    let turn_id: EntityId = "refused-claim".try_into().expect("turn id");
    assert_eq!(host.settle_until("claim refused-claim").await, ["claim refused-claim"]);
    host.cancels.cancel(turn_id.clone());
    host.answers.deliver(Answer::Refused(
        Key::claim(&turn_id),
        "the turn offer expired".to_string(),
    ));
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert!(!host.cancels.contains(&turn_id));
    assert_eq!(host.log(), ["resume session-1", "pause session-1"]);

    host.turn("turn-3", "session-1", "three", Vec::new());
    assert_eq!(
        host.settle_until("complete 1").await,
        ["claim turn-3", "line 1 three", "complete 1"]
    );
    assert_eq!(
        host.log(),
        ["resume session-1", "reconnect session-1", "pause session-1"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_refused_warm_claim_cancels_the_files_stage_and_keeps_the_box() {
    let hold = Arc::new((Notify::new(), Notify::new()));
    let store = MemoryStore {
        5: Some((PERSONA_FILE_URL.to_string(), Arc::clone(&hold))),
        ..MemoryStore::default()
    };
    let mut host = host_on(
        "refused-warm-files",
        store,
        1,
        Harness::Echo,
        Boot::Works,
        settings(),
        120,
    );
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.log();

    let mut turn = host.box_turn("refused-claim", "session-1", "two", Vec::new(), 300);
    turn.files_dir = host.vmm.staging.join("persona-files");
    turn.persona_files = vec![serde_json::from_value(json!({
        "path": "README.md", "digest": "a".repeat(64), "sizeBytes": 1, "mediaType": "text/markdown",
        "downloadUrl": PERSONA_FILE_URL, "downloadExpiresAt": in_seconds(300),
    }))
    .expect("a persona file")];
    let turn_id = turn.turn_id.clone();
    let staged = turn.files_dir.join(turn_id.as_str());
    host.send(Command::Turn(Box::new(turn)));
    assert_eq!(host.settle_until("claim refused-claim").await, ["claim refused-claim"]);
    tokio::time::timeout(SETTLE, hold.0.notified())
        .await
        .expect("the download starts");
    assert!(staged.is_dir());
    host.cancels.cancel(turn_id.clone());

    let refused_at = tokio::time::Instant::now();
    host.answers.deliver(Answer::Refused(
        Key::claim(&turn_id),
        "the turn offer expired".to_string(),
    ));
    host.turn("turn-3", "session-1", "three", Vec::new());
    assert_eq!(
        host.settle_until("complete 1").await,
        ["claim turn-3", "line 1 three", "complete 1"]
    );
    assert_eq!(tokio::time::Instant::now(), refused_at);
    assert!(!host.cancels.contains(&turn_id));
    assert!(!staged.exists());
    assert_eq!(
        host.log(),
        ["resume session-1", "reconnect session-1", "pause session-1"]
    );
}

fn attempts_at(seen: &[Seen], target: &str) -> Vec<tokio::time::Instant> {
    seen.iter()
        .filter(|seen| seen.target == target)
        .map(|seen| seen.at)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_restore_retries_a_pack_download_answered_500_and_runs_the_turn() {
    let (mut host, snapshot) = restoring("pack-retry", settings()).await;
    let server = host.store.serve().await;
    server.fail([Fault::Status(500)]);
    host.turn("turn-2", "session-1", "two", vec![snapshot]);
    assert_eq!(
        host.settle_until("complete 1").await,
        ["claim turn-2", "line 1 two", "complete 1"]
    );
    let seen = server.seen();
    let first = attempts_at(&seen, &seen[0].target);
    assert!(first.len() == 2 && backed_off(&first), "{seen:?}");
}

#[tokio::test(start_paused = true)]
async fn a_restore_asks_once_for_fresh_urls_when_a_pack_answers_403_and_runs_the_turn() {
    let (mut host, snapshot) = restoring("pack-expired", settings()).await;
    let server = host.store.serve().await;
    server.fail([Fault::Status(403)]);
    host.turn("turn-2", "session-1", "two", vec![snapshot]);
    assert_eq!(
        host.settle_until("complete 1").await,
        ["claim turn-2", "line 1 two", "complete 1"]
    );
    let seen = server.seen();
    let asks: Vec<_> = seen
        .iter()
        .map(|seen| seen.target.rsplit('?').next().expect("a query"))
        .collect();
    assert_eq!(asks, ["ask=1", "ask=2", "ask=3"]);
    assert_eq!(seen[0].at, seen[1].at);
}

#[tokio::test(start_paused = true)]
async fn a_restore_part_whose_packs_answer_403_asks_once_for_fresh_urls_and_fails_when_they_answer_403() {
    let mut host = host("part-renewal", 1, Harness::Echo, Boot::Works);
    let sha256 = |bytes: &[u8]| crate::snapshot::hex(ring::digest::digest(&ring::digest::SHA256, bytes).as_ref());
    let mut seed = 7u32;
    let notes: Vec<u8> = (0..600 * 1024)
        .map(|_| {
            seed = seed.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            seed.to_le_bytes()[2]
        })
        .collect();
    let mut tar = tar::Builder::new(Vec::new());
    let mut header = tar::Header::new_gnu();
    header.set_mode(0o644);
    header.set_size(notes.len() as u64);
    header.set_mtime(1);
    tar.append_data(&mut header, "root/notes", notes.as_slice())
        .expect("a tar entry");
    let stream = tar.into_inner().expect("the tar stream");
    let chunks: Vec<Vec<u8>> = crate::snapshot::chunks(stream.as_slice())
        .collect::<Result<_, _>>()
        .expect("the chunks");
    assert!(chunks.len() > 2, "{}", chunks.len());
    let (first, second) = chunks.split_at(chunks.len() / 2);
    let packs = [first.concat(), second.concat()];
    let mut list = b"TPCL".to_vec();
    for word in [1u32, 2, u32::try_from(chunks.len()).expect("a count")] {
        list.extend(word.to_le_bytes());
    }
    for pack in &packs {
        list.extend(ring::digest::digest(&ring::digest::SHA256, pack).as_ref());
    }
    for (index, half) in [first, second].into_iter().enumerate() {
        let mut offset = 0u32;
        for chunk in half {
            let length = u32::try_from(chunk.len()).expect("a length");
            list.extend(ring::digest::digest(&ring::digest::SHA256, chunk).as_ref());
            for word in [u32::try_from(index).expect("an index"), offset, length] {
                list.extend(word.to_le_bytes());
            }
            offset += length;
        }
    }
    let list_digest = sha256(&list);
    let root = crate::snapshot::encode_root(&[crate::snapshot::Place {
        digest: list_digest.clone(),
        pack: list_digest.clone(),
        offset: 0,
        length: u32::try_from(list.len()).expect("a length"),
    }])
    .expect("the root");
    let root_url = "https://store.example/session-1/part-renewal";
    {
        let mut objects = host.store.0.lock().expect("store");
        let mut index = host.store.2.lock().expect("index");
        objects.insert(root_url.to_string(), root);
        for pack in packs.iter().chain([&list]) {
            objects.insert(pack_url(&sha256(pack)), pack.clone());
            index.packs.insert(
                sha256(pack),
                std::num::NonZeroU64::new(pack.len() as u64).expect("a size"),
            );
        }
    }
    let download: ChannelSnapshotDownload = serde_json::from_value(json!({
        "snapshotId": "snapshot-1",
        "snapshotSeq": 1,
        "format": "LegacyRoot",
        "storageKey": "tenant/session-1/1",
        "downloadUrl": root_url,
        "downloadExpiresAt": in_seconds(60).to_rfc3339(),
    }))
    .expect("download");
    let server = host.store.serve().await;
    server.fail([
        Fault::Pass,
        Fault::Status(403),
        Fault::Status(403),
        Fault::Status(403),
        Fault::Status(403),
    ]);

    host.turn("turn-2", "session-1", "two", vec![download]);
    let events = host.settle_until_starts("failed").await;
    assert!(
        events.len() == 2
            && events[1].starts_with(&format!("failed {}", TurnFailureReason::SnapshotUnreadable))
            && events[1].contains("403"),
        "{events:?}"
    );
    assert_eq!(host.store.2.lock().expect("index").restore_asks, 3);
    let asks: Vec<String> = server
        .seen()
        .iter()
        .map(|seen| seen.target.rsplit('?').next().expect("a query").to_string())
        .collect();
    assert!(
        asks.len() > 3 && asks[..3] == ["ask=1", "ask=2", "ask=2"] && asks[3..].iter().all(|ask| ask == "ask=3"),
        "{asks:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_restore_stops_retrying_a_pack_after_ten_attempts_and_fails_snapshot_unreadable() {
    let (mut host, snapshot) = restoring("pack-retry-cap", settings()).await;
    let server = host.store.serve().await;
    server.fail((0..10).map(|_| Fault::Status(503)));
    host.turn("turn-2", "session-1", "two", vec![snapshot]);
    let seen = host.settle(Duration::from_secs(55)).await;
    assert!(
        seen.len() == 2
            && seen[0] == "claim turn-2"
            && seen[1].starts_with(&format!("failed {}", TurnFailureReason::SnapshotUnreadable))
            && seen[1].contains("answered 503 Service Unavailable (10 attempts)"),
        "{seen:?}"
    );
    let times: Vec<_> = server.seen().iter().map(|seen| seen.at).collect();
    assert!(times.len() == 10 && backed_off(&times), "{times:?}");
}

#[tokio::test(start_paused = true)]
async fn a_restore_names_the_attempts_when_a_retried_pack_is_damaged() {
    let (mut host, snapshot) = restoring("pack-retry-damaged", settings()).await;
    for (url, object) in host.store.0.lock().expect("store").iter_mut() {
        if url.contains("/packs/") {
            *object.last_mut().expect("a byte") ^= 1;
        }
    }
    let server = host.store.serve().await;
    server.fail([Fault::Status(500)]);
    host.turn("turn-2", "session-1", "two", vec![snapshot]);
    let seen = host.settle_until_starts("failed").await;
    assert!(
        seen[1].starts_with(&format!("failed {}", TurnFailureReason::SnapshotUnreadable))
            && seen[1].contains("(2 attempts)"),
        "{seen:?}"
    );
    assert_eq!(server.seen().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_sends_a_pack_answered_500_with_a_stalled_body_again_with_its_checksum_and_is_stored() {
    let mut host = host("upload-retry", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let server = host.store.serve().await;
    server.fail([Fault::StatusThenStall(500)]);
    let snapshot = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    assert!(host.store.holds(snapshot.download_url.as_ref()));
    let seen = server.seen();
    let failed: Vec<&Seen> = seen.iter().filter(|put| put.target == seen[0].target).collect();
    assert!(
        failed.len() == 2
            && failed
                .iter()
                .all(|put| put.checksum.is_some() && put.checksum == failed[0].checksum)
            && backed_off(&[failed[0].at, failed[1].at]),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_stops_retrying_a_pack_upload_after_ten_attempts_and_fails_upload_rejected() {
    let mut host = host("upload-retry-cap", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let server = host.store.serve().await;
    server.fail((0..20).map(|_| Fault::Status(500)));
    let snapshot = host.snapshot("session-1");
    let seen = host.settle(Duration::from_secs(55)).await;
    assert!(
        seen.len() == 1
            && seen[0].starts_with(&format!(
                "snapshot failed {}",
                ChannelSnapshotFailureReason::UploadRejected
            ))
            && seen[0].contains("answered 500 Internal Server Error (10 attempts)"),
        "{seen:?}"
    );
    assert!(!host.store.holds(snapshot.download_url.as_ref()));
    let puts = server.seen();
    let gave_up = puts.iter().any(|put| {
        let attempts = attempts_at(&puts, &put.target);
        attempts.len() == 10 && backed_off(&attempts)
    });
    assert!(gave_up, "{puts:?}");
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_renews_its_upload_urls_once_when_two_packs_and_the_root_answer_403_and_is_stored() {
    let mut host = host("upload-renewal", 1, Harness::Echo, Boot::Works);
    host.store.2.lock().expect("index").refuse_index_asks = true;
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let server = host.store.serve().await;
    server.fail([
        Fault::Status(403),
        Fault::Status(403),
        Fault::Pass,
        Fault::Pass,
        Fault::Status(403),
    ]);
    let snapshot = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    assert!(host.store.holds(snapshot.download_url.as_ref()));
    assert_eq!(host.store.2.lock().expect("index").renew_asks, 1);
    let seen = server.seen();
    let puts: Vec<&str> = seen.iter().map(|put| put.target.as_str()).collect();
    assert!(
        puts.len() == 6
            && puts[..2]
                .iter()
                .all(|put| put.starts_with("/packs/") && !put.contains('?'))
            && seen[1].at == seen[0].at
            && seen[2].at - seen[0].at >= SLOW_RENEWAL
            && [puts[2], puts[3], puts[5]].iter().all(|put| put.ends_with("?renew=1"))
            && puts[4] == "/session-1/1"
            && puts[5].starts_with("/session-1/"),
        "{puts:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_whose_upload_renewal_is_refused_fails_upload_rejected_naming_the_403_and_the_refusal() {
    let mut host = host("upload-renewal-refused", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let server = host.store.serve().await;
    host.store.2.lock().expect("index").refuse_renewals = true;
    server.fail([Fault::Status(403)]);
    let snapshot = host.snapshot("session-1");
    let seen = host.settle(Duration::from_secs(5)).await;
    assert!(
        seen.len() == 1
            && seen[0].starts_with(&format!(
                "snapshot failed {}",
                ChannelSnapshotFailureReason::UploadRejected
            ))
            && seen[0].contains("answered 403 Forbidden; the control plane refused to renew")
            && seen[0].contains("the upload window closed (1 attempt)"),
        "{seen:?}"
    );
    assert!(!host.store.holds(snapshot.download_url.as_ref()));
    assert_eq!(host.store.2.lock().expect("index").renew_asks, 1);
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_whose_renewed_upload_answers_403_again_fails_upload_rejected_without_a_second_ask() {
    let mut host = host("upload-renewal-again", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let server = host.store.serve().await;
    server.fail((0..4).map(|_| Fault::Status(403)));
    let snapshot = host.snapshot("session-1");
    let seen = host.settle(Duration::from_secs(5)).await;
    assert!(
        seen.len() == 1
            && seen[0].starts_with(&format!(
                "snapshot failed {}",
                ChannelSnapshotFailureReason::UploadRejected
            ))
            && seen[0].contains("answered 403 Forbidden (2 attempts)"),
        "{seen:?}"
    );
    assert!(!host.store.holds(snapshot.download_url.as_ref()));
    assert_eq!(host.store.2.lock().expect("index").renew_asks, 1);
}

#[tokio::test(start_paused = true)]
async fn a_full_pool_below_channel_52_tears_down_the_idle_box_with_box_gone_and_claims() {
    let mut host = host("pool", 1, Harness::Echo, Boot::Works);
    host.welcome(51);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();
    host.turn("turn-2", "session-2", "two", Vec::new());
    let refused = host.settle(SETTLE).await;
    assert!(
        matches!(
            refused.as_slice(),
            [gone, failed]
                if gone == "box gone session-1 box-session-1"
                    && failed.starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))
        ),
        "{refused:?}"
    );
    host.turn("turn-2", "session-2", "two", Vec::new());
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    assert_eq!(
        host.log(),
        [
            "stop session-1",
            "boot session-2 on tumpel0",
            "reconnect session-2",
            "pause session-2"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_full_pool_suspends_only_the_least_recently_used_idle_box_and_claims() {
    let mut host = host("pool-suspends-idle", 2, Harness::Echo, Boot::Works);
    host.welcome(57);
    for session in ["session-2", "session-1"] {
        let overlay = host.overlay(session);
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");
        host.turn(&format!("turn-{session}"), session, "one", Vec::new());
        host.settle_until("complete 1").await;
        host.snapshot(session);
        assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    }
    host.turn("turn-3", "session-3", "three", Vec::new());
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(
            seen.as_slice(),
            [suspended, refused]
                if suspended.starts_with("box suspended session-2 box-session-2 ")
                    && refused.starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))
        ),
        "{seen:?}"
    );
    host.turn("turn-3", "session-3", "three", Vec::new());
    assert_eq!(
        host.settle(SETTLE).await,
        ["claim turn-3", "line 1 three", "complete 1"]
    );
    assert!(host.overlay("session-2").exists(), "admission keeps the suspended disk");
    assert_eq!(host.holdings.borrow().suspended_drives, vec!["session-2".to_string()]);
}

#[tokio::test(start_paused = true)]
async fn a_full_pool_suspends_its_idle_box_and_still_refuses_a_turn_that_needs_the_busy_box_too() {
    let mut host = host("pool-mixed", 2, Harness::Gated, Boot::Works);
    host.welcome(52);
    let overlay = host.overlay("session-2");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");
    host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(host.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    host.turn("turn-2", "session-2", "one", Vec::new());
    assert_eq!(
        host.settle_until("complete 1").await,
        ["claim turn-2", "line 1 one", "complete 1"]
    );
    host.snapshot("session-2");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);

    let mut large = host.box_turn("turn-3", "session-3", "three", Vec::new(), 300);
    large.box_memory_mib = Some(8192);
    host.send(Command::Turn(Box::new(large)));
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(
            seen.as_slice(),
            [suspended, refused]
                if suspended.starts_with("box suspended session-2 box-session-2 ")
                    && refused.starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))
                    && refused.contains("this host's 2 boxes hold 8192 MiB of the 8192 MiB it gives boxes, so a box of 8192 MiB does not fit")
        ),
        "{seen:?}"
    );

    host.line_gate().add_permits(1);
    assert_eq!(host.settle_until("complete 2").await, ["line 2 two", "complete 2"]);
}

#[tokio::test(start_paused = true)]
async fn admission_does_not_end_idle_warm_boxes_that_have_a_maximum() {
    let mut host = host("pool-warm-maximum", 2, Harness::Echo, Boot::Works);
    host.welcome(52);
    for session in ["session-1", "session-2"] {
        let overlay = host.overlay(session);
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
        let mut turn = host.box_turn(&format!("turn-{session}"), session, "one", Vec::new(), 300);
        turn.box_retention = BoxRetention::Warm;
        turn.max_idle_seconds = NonZeroU32::new(600);
        host.send(Command::Turn(Box::new(turn)));
        host.settle_until("complete 1").await;
        host.snapshot(session);
        assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    }
    host.log();

    host.turn("turn-3", "session-3", "three", Vec::new());
    let refused = host.settle(SETTLE).await;
    assert!(
        matches!(refused.as_slice(), [line] if line.starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))),
        "{refused:?}"
    );
    assert_eq!(host.log(), Vec::<String>::new());
    assert_eq!(host.standing().boxes.len(), 2);
    assert!(host.overlay("session-1").exists());
    assert!(host.overlay("session-2").exists());
}

#[tokio::test(start_paused = true)]
async fn admission_keeps_the_tap_of_an_idle_box_whose_stop_is_not_confirmed() {
    let mut host = host("pool-stop-fails", 1, Harness::Echo, Boot::FailsStop);
    host.welcome(51);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);

    host.turn("turn-2", "session-2", "two", Vec::new());
    let refused = host.settle(SETTLE).await;
    assert!(
        matches!(refused.as_slice(), [kept, line] if kept.starts_with("teardown failed BoxNotStopped")
            && line.starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))),
        "the stuck box is reported kept, not gone, and turn-2 is refused: {refused:?}"
    );
    assert!(!host.runner.is_finished(), "the box runner keeps serving");
    assert_eq!(
        host.standing().boxes.len(),
        1,
        "the record keeps the box whose exit is unconfirmed"
    );
}

#[tokio::test(start_paused = true)]
async fn the_lifecycle_reports_the_guest_protocol_of_each_box() {
    let mut host = host("guest-protocol", 1, Harness::Echo, Boot::Works);
    host.welcome(53);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;

    assert_eq!(
        *host.guests.borrow(),
        [BoxGuest {
            session_id: "session-1".try_into().expect("a session id"),
            box_id: "box-session-1".try_into().expect("a box id"),
            protocol: NonZeroU32::new(u32::from(tumpel_channel::GUEST_PROTOCOL_VERSION)).expect("a protocol"),
        }]
    );
}

#[tokio::test(start_paused = true)]
async fn a_box_whose_stop_fails_keeps_its_tap_record_and_heartbeat_while_another_session_runs() {
    let mut host = host("stuck-stop", 2, Harness::Echo, Boot::FailsStop);
    host.welcome(53);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);

    host.teardown("session-1");
    let kept = host.settle(SETTLE).await;
    assert!(
        matches!(kept.as_slice(), [line] if line.starts_with("teardown failed BoxNotStopped")),
        "{kept:?}"
    );
    assert_eq!(host.standing().boxes.len(), 1, "the record keeps the box");
    assert_eq!(*host.sessions.borrow(), [EntityId::try_from("session-1").expect("id")]);

    host.teardown("session-1");
    let kept = host.settle(SETTLE).await;
    assert!(
        matches!(kept.as_slice(), [line] if line.starts_with("teardown failed BoxNotStopped")),
        "a later teardown reports the box kept, not gone: {kept:?}"
    );
    host.log();
    host.turn("turn-3", "session-1", "three", Vec::new());
    let refused = host.settle(SETTLE).await;
    assert!(
        matches!(refused.as_slice(), [line] if line.starts_with(&format!("failed {}", TurnFailureReason::BoxBootFailed))
            && line.contains("BoxNotEnded: systemctl --user stop failed")),
        "{refused:?}"
    );
    assert_eq!(
        host.log(),
        Vec::<String>::new(),
        "no second box boots on the stuck disk"
    );

    host.turn("turn-2", "session-2", "two", Vec::new());
    host.settle_until("complete 1").await;
    assert_eq!(
        host.log()[0],
        "boot session-2 on tumpel1",
        "the stuck box keeps tumpel0"
    );
}

#[tokio::test(start_paused = true)]
async fn a_stuck_box_answers_box_not_stopped_once_and_for_each_later_teardown_and_stays_out_of_the_handover() {
    let mut host = host("not-stopped", 2, Harness::Echo, Boot::FailsStop);
    host.welcome(54);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    let not_stopped = format!(
        "teardown failed {}: box box-session-1 of session session-1 did not end cleanly, so the host keeps it: BoxNotEnded: systemctl --user stop failed; stop it with systemctl --user stop tumpel-box0.scope, then restart the supervisor",
        ChannelBoxTeardownFailureReason::BoxNotStopped
    );

    host.teardown("session-1");
    assert_eq!(host.settle(SETTLE).await, [not_stopped.as_str()]);
    host.teardown("session-1");
    assert_eq!(host.settle(SETTLE).await, [not_stopped.as_str()]);
    host.discard("session-1");
    assert_eq!(host.settle(SETTLE).await, [not_stopped.as_str()]);

    host.turn("turn-3", "session-2", "three", Vec::new());
    host.settle_until("complete 1").await;
    let handover = host.ask_handover().await.expect("the handover answers");
    let handed: Vec<&str> = handover.boxes.iter().map(|handed| handed.session_id.as_str()).collect();
    assert_eq!(handed, ["session-2"], "the stuck box stays out of the handover");
}

#[tokio::test(start_paused = true)]
async fn a_teardown_whose_clean_record_and_stop_both_fail_reports_the_box_kept_once_and_never_gone() {
    let mut host = host("stuck-clean", 1, Harness::Echo, Boot::FailsStop);
    host.welcome(54);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.accepting.store(false, Ordering::SeqCst);
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    let boxes = host.vmm.staging.join("boxes.json");
    std::fs::remove_file(&boxes).expect("boxes.json goes");
    std::fs::create_dir_all(&boxes).expect("a directory where boxes.json goes");

    host.teardown("session-1");
    let kept = host.settle(SETTLE).await;
    assert!(
        matches!(kept.as_slice(), [line] if line.starts_with("teardown failed BoxNotStopped")),
        "{kept:?}"
    );
    assert!(!host.runner.is_finished(), "the box runner keeps serving");
}

#[tokio::test(start_paused = true)]
async fn a_restart_after_a_crash_adopts_a_stuck_box_that_runs_and_reports_one_that_ended_gone() {
    let mut old = host("stuck-crash", 2, Harness::Echo, Boot::FailsStop);
    old.welcome(54);
    for session in ["session-1", "session-2"] {
        old.turn(&format!("turn-{session}"), session, "one", Vec::new());
        old.settle_until("complete 1").await;
        old.snapshot(session);
        assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);
        old.teardown(session);
        let failed = old.settle(SETTLE).await;
        assert!(
            matches!(failed.as_slice(), [line] if line.starts_with("teardown failed")),
            "{failed:?}"
        );
    }
    let mut standing = old.standing();
    assert_eq!(standing.boxes.len(), 2, "both stuck boxes stay on record");
    old.keep_guest(&mut standing.boxes[0], 40);
    standing.boxes[1].machine.guest_fd = 41;

    let mut new = old.crashed(standing, false);
    assert_eq!(
        new.settle_until("box gone session-2 box-session-2").await,
        ["box gone session-2 box-session-2"]
    );
    assert_eq!(
        new.log(),
        ["reattach session-1 on tumpel0", "keep boxes [0] and stop the rest"],
        "the stuck box whose process runs is adopted"
    );
}

#[tokio::test(start_paused = true)]
async fn a_failed_adoption_whose_disk_cleanup_fails_stays_stuck_without_aborting_startup() {
    let mut old = host("stuck-startup-cleanup", 3, Harness::Echo, Boot::Works);
    for session in ["session-1", "session-2"] {
        old.turn(&format!("turn-{session}"), session, "one", Vec::new());
        old.settle_until("complete 1").await;
    }
    old.runner.abort();
    let mut standing = old.standing();
    old.keep_guest(&mut standing.boxes[0], 40);
    old.keep_guest(&mut standing.boxes[1], 41);
    old.vmm
        .fails_reattach
        .lock()
        .expect("failed reattaches")
        .insert("session-2".to_string());
    let disk = undeletable_disk(&old, "session-2");
    let box_dir = old.vmm.staging.join(format!("box{}", standing.boxes[1].tap_index));
    std::fs::write(&box_dir, b"a file where the box directory goes").expect("an undeletable box fixture");

    let mut new = old.crashed(standing, false);
    let startup = new.settle(SETTLE).await;
    assert!(
        startup
            .iter()
            .any(|frame| frame.starts_with("teardown failed BoxNotStopped") && frame.contains("DiskNotFreed")),
        "{startup:?}"
    );
    assert!(!new.runner.is_finished(), "the stuck box does not abort startup");
    assert_eq!(
        new.standing().boxes.len(),
        2,
        "the adopted and stuck boxes stay recorded"
    );
    assert!(
        disk.exists() && box_dir.exists(),
        "startup keeps both directories of the stuck box"
    );

    new.turn("turn-3", "session-3", "three", Vec::new());
    new.settle_until("complete 1").await;
    let log = new.log();
    assert!(log.contains(&"keep boxes [0] and stop the rest".to_string()), "{log:?}");
    assert!(
        log.contains(&"boot session-3 on tumpel2".to_string()),
        "another session runs while the failed adoption keeps its TAP"
    );
}

fn undeletable_disk(host: &Host, session: &str) -> PathBuf {
    let disk = host.vmm.session_dir(session);
    if disk.exists() {
        std::fs::remove_dir_all(&disk).expect("the old disk fixture goes");
    }
    std::fs::create_dir_all(host.vmm.staging.join("sessions")).expect("the sessions directory");
    std::fs::write(&disk, b"a file where the disk directory goes").expect("an undeletable disk fixture");
    disk
}

#[tokio::test(start_paused = true)]
async fn a_box_missing_at_startup_stays_stuck_when_its_disk_cannot_be_freed() {
    let mut old = host("stuck-startup-without-reattach", 2, Harness::Echo, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    old.runner.abort();
    let standing = old.standing();
    old.lose_recorded_size("session-1");
    let disk = undeletable_disk(&old, "session-1");
    let box_dir = old.vmm.staging.join("box0");
    std::fs::write(&box_dir, b"a file where the box directory goes").expect("an undeletable box fixture");

    let mut new = old.crashed(standing, false);
    let startup = new.settle(SETTLE).await;
    assert!(
        startup
            .iter()
            .any(|frame| frame.starts_with("teardown failed BoxNotStopped") && frame.contains("DiskNotFreed")),
        "{startup:?}"
    );
    assert_eq!(new.standing().boxes.len(), 1, "the stuck box stays recorded");
    assert!(disk.exists() && box_dir.exists(), "startup keeps the stuck box's files");

    new.turn("turn-2", "session-2", "two", Vec::new());
    new.settle_until("complete 1").await;
    let log = new.log();
    assert!(log.contains(&"discard 99".to_string()), "{log:?}");
    assert!(log.contains(&"keep boxes [] and stop the rest".to_string()), "{log:?}");
    assert!(
        log.contains(&"boot session-2 on tumpel1".to_string()),
        "the stuck record keeps its TAP: {log:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn startup_drops_a_box_record_with_an_out_of_range_tap_index() {
    let mut old = host("invalid-startup-tap", 1, Harness::Echo, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    old.runner.abort();
    let mut standing = old.standing();
    standing.boxes[0].tap_index = 256;

    let mut new = old.crashed(standing, false);
    assert_eq!(
        new.settle_until("box gone session-1 box-session-1").await,
        ["box gone session-1 box-session-1"]
    );
    assert!(new.standing().boxes.is_empty(), "the unusable record is dropped");
}

#[tokio::test(start_paused = true)]
async fn a_box_whose_disk_cannot_be_freed_keeps_its_tap_record_and_heartbeat() {
    let mut host = host("stuck-disk", 1, Harness::Echo, Boot::Works);
    host.welcome(51);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    let dir = host.vmm.session_dir("session-1");
    std::fs::remove_dir_all(&dir).expect("the disk directory goes");
    std::fs::write(&dir, b"a file where the disk directory goes").expect("a file");

    host.teardown("session-1");
    let kept = host.settle(SETTLE).await;
    assert!(
        matches!(kept.as_slice(), [line] if line.starts_with("teardown failed BoxNotStopped") && line.contains("DiskNotFreed")),
        "{kept:?}"
    );
    assert_eq!(host.standing().boxes.len(), 1, "the record keeps the box");
    assert_eq!(*host.sessions.borrow(), [EntityId::try_from("session-1").expect("id")]);

    host.turn("turn-2", "session-2", "two", Vec::new());
    let refused = host.settle(SETTLE).await;
    assert!(
        matches!(refused.as_slice(), [line] if line.starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))),
        "the only TAP stays with the stuck box: {refused:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_full_pool_whose_only_box_is_busy_refuses_with_pool_exhausted() {
    let mut host = host("pool-busy", 1, Harness::Gated, Boot::Works);
    host.welcome(52);
    host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(host.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    host.log();
    host.turn("turn-2", "session-2", "two", Vec::new());
    let refused = host.settle(SETTLE).await;
    assert!(
        matches!(
            refused.as_slice(),
            [line] if line.starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))
                && line.contains("this host's 1 boxes hold 4096 MiB of the 4096 MiB it gives boxes, so a box of 4096 MiB does not fit")
        ),
        "{refused:?}"
    );
    assert_eq!(host.log(), Vec::<String>::new(), "the busy box keeps running");
}

#[tokio::test(start_paused = true)]
async fn a_box_handed_to_a_new_supervisor_is_charged_the_memory_it_booted_with() {
    let mut old = host("handover-memory", 2, Harness::Echo, Boot::Works);
    let mut large = old.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    large.box_memory_mib = Some(8192);
    old.send(Command::Turn(Box::new(large)));
    old.settle_until("complete 1").await;
    let mut new = old.hand_over().await;
    new.log();
    new.turn("turn-2", "session-2", "two", Vec::new());
    let refused = new.settle(SETTLE).await;
    assert!(
        refused.len() == 1
            && refused[0].contains(
                "this host's 1 boxes hold 8192 MiB of the 8192 MiB it gives boxes, so a box of 4096 MiB does not fit"
            ),
        "{refused:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_turn_with_tools_is_handed_to_the_new_supervisor_without_restarting_it() {
    let mut old = host("handover-turn", 2, Harness::SlowClone, Boot::Works);
    old.store
        .0
        .lock()
        .expect("store")
        .insert(PERSONA_FILE_URL.to_string(), b"hello world".to_vec());
    let mut turn = old.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.files_dir = old.vmm.staging.join("persona-files");
    let staged = turn.files_dir.join(turn.turn_id.as_str());
    turn.tools = vec![serde_json::from_value(json!({
        "name": "build", "toolVersion": 1,
        "digest": "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9",
        "sizeBytes": 11, "downloadUrl": PERSONA_FILE_URL, "downloadExpiresAt": in_seconds(300),
    }))
    .expect("tool descriptor")];
    old.send(Command::Turn(Box::new(turn)));
    assert_eq!(old.settle_until("claim turn-1").await, ["claim turn-1"]);
    tokio::time::sleep(SLOW_CLONE / 2).await;
    assert!(old.log().iter().any(|entry| entry == "tool build aGVsbG8gd29ybGQ="));
    assert!(!staged.exists());
    let answer = old.ask_handover();
    old.turn("turn-2", "session-2", "two", Vec::new());
    let handover = answer.await.expect("the boxes are handed over");
    let refused = format!(
        "failed {}: this host is handing its boxes to a new supervisor binary and took no turn turn-2; the control plane offers it to another host",
        TurnFailureReason::HostUpdating
    );
    assert_eq!(old.settle_until(&refused).await, [refused]);
    let mut new = old.successor(&handover);
    assert_eq!(new.settle_until("complete 1").await, ["line 1 one", "complete 1"]);
    assert_eq!(
        new.log(),
        [
            "hand over session-1",
            "reattach session-1 on tumpel0",
            "keep boxes [0] and stop the rest",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn steers_sent_during_boot_wait_for_the_repository_and_are_reported_delivered_before_the_turn_ends() {
    let mut host = host("steers-during-boot", 1, Harness::HangsCloning, Boot::Slow);
    host.turn_seconds = NonZeroU32::new(30).expect("thirty seconds");
    let guest = host.guest();
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.steer("turn-0", "steer-0");
    host.steer("turn-1", "steer-1");
    host.steer("turn-1", "steer-1");
    assert_eq!(host.settle(SLOW_BOOT + SETTLE).await, ["claim turn-1"]);
    assert_eq!(guest.received(1).await, ["start turn-1"]);

    guest.sends(json!({ "type": "TurnRepositoryReady", "turnId": "turn-1" }));
    guest.sends(json!({ "type": "TurnLine", "turnId": "turn-1", "lineSeq": 1, "text": "working" }));
    assert_eq!(host.settle(SETTLE).await, ["line 1 working"]);
    assert_eq!(
        guest.received(3).await,
        ["start turn-1", "steer steer-1", "steer steer-1"]
    );

    guest.sends(json!({ "type": "TurnSteerDelivered", "turnId": "turn-1", "steerId": "steer-1" }));
    guest
        .sends(json!({ "type": "TurnEnd", "turnId": "turn-1", "reason": "Completed", "lastLineSeq": 1, "detail": "" }));
    assert_eq!(host.settle(SETTLE).await, ["delivered steer-1", "complete 1"]);
}

#[tokio::test(start_paused = true)]
async fn a_claim_names_takes_steers_only_for_claude_code_in_a_box_whose_guest_is_known_to_take_them() {
    let mut host = host("claims-steers", 2, Harness::Echo, Boot::Works);
    let turn = |harness: &str, prebuild: Option<&str>| {
        let mut turn = host.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
        let mut image = host.cached_image(&GuestHarnessProtocol::ClaudeStreamJson);
        image.harness = harness.to_string();
        turn.image = BootOrder::Full(image);
        turn.prebuild_commit_sha = prebuild.map(str::to_string);
        turn
    };
    for (turn, spoken, takes) in [
        (turn("ClaudeCode", None), Some(24), true),
        (turn("ClaudeCode", None), Some(23), false),
        (turn("ClaudeCode", None), None, false),
        (turn("ClaudeCode", Some("c0ffee")), Some(24), false),
        (turn("Codex", None), Some(24), false),
    ] {
        assert_eq!(takes_steers(&turn, spoken.and_then(NonZeroU32::new)), takes);
    }
    let mut layered = host.layered_image();
    if let BootOrder::Layered(order) = &mut layered {
        order.harness = "ClaudeCode".to_string();
    }
    let full = turn("ClaudeCode", None).image;
    for (turn_id, session_id, image, takes, end) in [
        ("turn-1", "session-1", full.clone(), None, "complete 1"),
        ("turn-2", "session-1", full, Some(true), "complete 1"),
        ("turn-3", "session-2", layered, Some(true), "failed BoxBootFailed"),
    ] {
        let mut turn = host.box_turn(turn_id, session_id, "one", Vec::new(), 300);
        turn.image = image;
        host.send(Command::Turn(Box::new(turn)));
        let next = tokio::time::timeout(Duration::from_secs(5), host.received.recv())
            .await
            .expect("a message within five seconds")
            .expect("an open channel");
        let ChannelHostMessage::TurnClaim(claim) = next.message else {
            panic!("{turn_id} was not claimed first");
        };
        assert_eq!((claim.turn_id.as_str(), claim.takes_steers), (turn_id, takes));
        host.settle_until_starts(end).await;
    }
}

#[tokio::test(start_paused = true)]
async fn a_turn_mid_frame_parks_only_after_the_frame_completes() {
    let mut old = host("handover-mid-frame", 2, Harness::SlowLine, Boot::Works);
    old.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(old.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    tokio::time::sleep(SLOW_LINE / 2).await;
    let handover = old.ask_handover();
    assert_eq!(old.settle_until("line 2 two").await, ["line 2 two"]);
    let handover = handover.await.expect("the boxes are handed over");
    let mut new = old.successor(&handover);
    assert_eq!(new.settle_until("complete 2").await, ["complete 2"]);
}

#[tokio::test(start_paused = true)]
async fn a_handover_waits_until_the_control_plane_accepts_the_snapshot_in_flight() {
    let mut old = host("handover-snapshot-accepted", 1, Harness::Echo, Boot::Works);
    old.accepting.store(false, Ordering::SeqCst);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    let snapshot = old.snapshot("session-1");
    assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);
    let mut handover = old.ask_handover();
    old.settle(Duration::from_mins(20)).await;
    assert!(
        handover.try_recv().is_err(),
        "the handover waits for the snapshot's answer"
    );
    old.commands
        .send(Input::SnapshotAccepted(snapshot.snapshot_id))
        .expect("send");
    let handover = handover.await.expect("the boxes are handed over");
    assert!(!handover.boxes[0].dirty, "the accepted snapshot holds the turn");
}

#[tokio::test(start_paused = true)]
async fn a_handover_whose_snapshot_answers_are_lost_settles_with_the_box_dirty() {
    let mut old = host("handover-answers-lost", 1, Harness::Echo, Boot::Works);
    old.accepting.store(false, Ordering::SeqCst);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    old.snapshot("session-1");
    assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);
    let handover = old.ask_handover();
    old.commands.send(Input::AnswersLost).expect("send");
    let handover = handover.await.expect("the boxes are handed over");
    assert!(handover.boxes[0].dirty, "no accepted snapshot holds the turn");
}

#[tokio::test(start_paused = true)]
async fn an_order_for_an_earlier_box_during_a_handover_is_answered_at_once_and_not_handed_over() {
    for (name, order) in [
        (
            "handover-stale-teardown",
            Command::Teardown as fn(TeardownOrder) -> Command,
        ),
        ("handover-stale-discard", Command::Discard),
        ("handover-stale-suspend", Command::Suspend),
    ] {
        let mut old = host(name, 1, Harness::SlowLine, Boot::Works);
        old.turn("turn-1", "session-1", "one\ntwo", Vec::new());
        assert_eq!(old.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
        tokio::time::sleep(SLOW_LINE / 2).await;
        let handover = old.ask_handover();
        old.send(order(TeardownOrder {
            session_id: "session-1".try_into().expect("session id"),
            box_id: "box-earlier".try_into().expect("box id"),
        }));
        old.teardown("session-1");
        assert_eq!(old.settle(SETTLE).await, ["box gone session-1 box-earlier"]);
        assert_eq!(old.settle_until("line 2 two").await, ["line 2 two"]);
        let handover = handover.await.expect("the boxes are handed over");
        assert_eq!(
            handover.boxes[0].queued,
            [SupervisorHandoverCommand::Teardown(SupervisorHandoverTeardown {
                kind: SupervisorHandoverTeardownKind::Teardown,
            })]
        );
        let mut new = old.successor(&handover);
        assert_eq!(new.settle_until("complete 2").await, ["complete 2"]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_turn_waiting_for_its_claim_at_a_handover_is_given_back_and_its_warm_box_finishes_it_on_the_new_supervisor() {
    let mut old = host("handover-unclaimed", 1, Harness::Echo, Boot::Works);
    old.turn("late-1", "session-1", "one", Vec::new());
    assert_eq!(old.settle_until("claim late-1").await, ["claim late-1"]);
    let handover = old.ask_handover().await.expect("the boxes are handed over");
    let given_back = format!(
        "failed {}: this host started handing its boxes to a new supervisor binary before the control plane answered the claim of turn late-1, so its harness never started and its box stays warm; the control plane offers the turn again",
        TurnFailureReason::HostUpdating
    );
    assert_eq!(old.settle(LATE_CLAIM + SETTLE).await, [given_back]);
    assert_eq!(handover.boxes.len(), 1);
    let old_log = old.log();
    assert!(
        old_log.contains(&"hand over session-1".to_string()) && !old_log.contains(&"claimed late-1".to_string()),
        "{old_log:?}"
    );
    let mut new = old.successor(&handover);
    new.turn("late-1", "session-1", "one", Vec::new());
    assert_eq!(
        new.settle_until("complete 1").await,
        ["claim late-1", "line 1 one", "complete 1"]
    );
    let new_log = new.log();
    assert!(
        new_log.contains(&"resume session-1".to_string()) && !new_log.iter().any(|event| event.starts_with("boot")),
        "the handed warm box takes the turn without a boot: {new_log:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_supervisor_started_after_a_crash_keeps_every_box_and_fails_only_the_cut_turn() {
    let mut old = host("crash-keeps-boxes", 2, Harness::SlowClone, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    old.turn("turn-2", "session-2", "two", Vec::new());
    old.settle_until("claim turn-2").await;
    tokio::time::sleep(SLOW_CLONE / 2).await;
    let mut standing = old.standing();
    assert_eq!(standing.boxes.len(), 2, "both running boxes are on record");
    old.keep_guest(&mut standing.boxes[0], 40);
    old.keep_guest(&mut standing.boxes[1], 41);
    let mut new = old.crashed(standing, false);
    let cut = format!(
        "failed {}: the supervisor stopped unexpectedly during turn turn-2, so the turn ended; its box is kept, so send the turn again",
        TurnFailureReason::HarnessExited
    );
    assert_eq!(new.settle_until(&cut).await, [cut.as_str()]);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        new.log(),
        [
            "reattach session-1 on tumpel0",
            "reattach session-2 on tumpel1",
            "keep boxes [0, 1] and stop the rest",
            "reconnect session-2",
            "pause session-2"
        ]
    );
    new.turn("turn-3", "session-2", "three", Vec::new());
    assert_eq!(
        new.settle_until("complete 1").await,
        ["claim turn-3", "line 1 three", "complete 1"]
    );
    assert_eq!(
        new.log(),
        ["resume session-2", "reconnect session-2", "pause session-2"],
        "the kept box takes the next turn without a boot"
    );
}

#[test]
fn a_refused_host_stops_every_box_scope_and_deletes_every_box_and_session_directory() {
    let data = staging("refused-host");
    let vmm = memory_vmm(data.clone(), Harness::Echo, Boot::Works);
    for dir in ["box0", "box1", "sessions/a", "sessions/b"] {
        std::fs::create_dir_all(data.join(dir)).expect("a box or session directory");
    }
    std::fs::write(data.join("sessions/a/overlay.ext4"), "").expect("an overlay");

    crate::run::stop_refused(&vmm).expect("the refused host is cleaned up");

    assert_eq!(*vmm.log.lock().expect("log"), ["keep boxes [] and stop the rest"]);
    for gone in ["box0", "box1", "sessions/a/overlay.ext4", "sessions/a", "sessions/b"] {
        assert!(!data.join(gone).exists(), "{gone} is removed");
    }
}

#[tokio::test(start_paused = true)]
async fn a_host_with_no_record_of_boxes_starts_without_the_systemd_user_manager_and_the_next_start_sweeps() {
    let first = host("start-without-record", 1, Harness::SlowClone, Boot::Works);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        first.log(),
        Vec::<String>::new(),
        "a host with nothing on record lists no box scopes"
    );
    let standing = first.standing();
    assert_eq!(standing.boxes.len(), 0);
    let next = first.crashed(standing, false);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(next.log(), ["keep boxes [] and stop the rest"]);
}

#[tokio::test(start_paused = true)]
async fn a_box_on_record_that_cannot_be_reattached_after_a_crash_is_stopped_with_the_rest() {
    let mut old = host("crash-stops-lost-box", 2, Harness::SlowClone, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    old.turn("turn-2", "session-2", "two", Vec::new());
    old.settle_until("complete 1").await;
    let mut standing = old.standing();
    old.keep_guest(&mut standing.boxes[0], 40);
    standing.boxes[1].machine.guest_fd = 41;
    let new = old.crashed(standing, false);
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(
        new.log(),
        ["reattach session-1 on tumpel0", "keep boxes [0] and stop the rest"],
        "the box of session-2 on tumpel1 is not kept, so its scope is stopped"
    );
}

#[tokio::test(start_paused = true)]
async fn a_box_that_cannot_be_handed_over_answers_its_queued_teardown_with_box_gone() {
    let mut old = host("handover-refused", 1, Harness::SlowClone, Boot::RefusesHandover);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("claim turn-1").await;
    tokio::time::sleep(SLOW_CLONE / 2).await;
    old.teardown("session-1");
    let handover = old.ask_handover().await.expect("the handover answers");
    assert_eq!(handover.boxes.len(), 0);
    assert!(
        old.log().contains(&"stop session-1".to_string()),
        "the refused box is stopped"
    );
    assert_eq!(old.standing().boxes.len(), 0, "a box that ended drops its record");
    let failed = format!(
        "failed {}: box box-session-1 of session session-1 could not be handed to the new supervisor binary and was stopped: its Firecracker process refused the handover; send the turn again",
        TurnFailureReason::HarnessExited
    );
    assert_eq!(
        old.settle_until("box gone session-1 box-session-1").await,
        [failed.as_str(), "box gone session-1 box-session-1"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_box_that_cannot_be_handed_over_or_stopped_stays_kept_through_successor_startup() {
    let mut old = host(
        "handover-refused-stop-fails",
        2,
        Harness::SlowClone,
        Boot::RefusesHandoverAndStop,
    );
    let overlay = old.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");
    let box_dir = old.vmm.staging.join("box0");
    std::fs::create_dir_all(&box_dir).expect("box dir");
    let mut turn = old.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_memory_mib = Some(2048);
    turn.box_disk_mib = Some(4096);
    old.send(Command::Turn(Box::new(turn)));
    old.settle_until("claim turn-1").await;
    tokio::time::sleep(SLOW_CLONE / 2).await;
    old.teardown("session-1");
    let handover = old.ask_handover().await.expect("the handover answers");
    assert_eq!(handover.boxes.len(), 0);
    let failed = format!(
        "failed {}: box box-session-1 of session session-1 could not be handed to the new supervisor binary (its Firecracker process refused the handover), and this host keeps it: BoxNotEnded: systemctl --user stop failed; stop it with systemctl --user stop tumpel-box0.scope, then restart the supervisor; send the turn again",
        TurnFailureReason::HarnessExited
    );
    let not_stopped = format!(
        "teardown failed {}: box box-session-1 of session session-1 did not end cleanly, so the host keeps it: BoxNotEnded: systemctl --user stop failed; stop it with systemctl --user stop tumpel-box0.scope, then restart the supervisor",
        ChannelBoxTeardownFailureReason::BoxNotStopped
    );
    assert_eq!(
        old.settle(SETTLE).await,
        [not_stopped.clone(), failed, not_stopped.clone()],
        "the box is reported kept, the turn ends and the box is not reported gone"
    );
    assert!(!old.runner.is_finished(), "the box runner keeps serving");
    assert_eq!(old.standing().boxes.len(), 1, "the record keeps the box");
    assert!(overlay.exists(), "the disk stays");

    let mut standing = old.standing();
    old.keep_guest(&mut standing.boxes[0], -1);
    old.vmm.hands.lock().expect("hands").clear();
    assert_eq!(old.log(), ["boot session-1 on tumpel0", "stop session-1"]);
    let mut new = old.successor(&handover);
    assert_eq!(new.settle(SETTLE).await, [not_stopped]);
    assert!(!new.runner.is_finished(), "the successor serves with the stuck box");
    assert_eq!(new.standing().boxes.len(), 1, "the successor keeps the record");
    let held = new.holdings.borrow();
    assert_eq!(
        (held.memory_held_mib, held.disk_reserved_mib),
        (2048, 4096),
        "the stuck box keeps its booted memory and disk reservations"
    );
    drop(held);
    assert!(overlay.exists(), "the successor keeps the disk");
    assert!(box_dir.exists(), "startup cleanup keeps the stuck box's files");
    assert_eq!(new.log(), ["keep boxes [] and stop the rest"]);

    new.turn("turn-2", "session-2", "two", Vec::new());
    assert_eq!(
        new.settle_until("complete 1").await,
        ["claim turn-2", "line 1 two", "complete 1"]
    );
    assert_eq!(new.log()[0], "boot session-2 on tumpel1");
}

#[tokio::test(start_paused = true)]
async fn a_failed_adoption_whose_scope_cannot_be_stopped_never_reports_the_live_box_gone() {
    let mut old = host("handover-adoption-stop-fails", 2, Harness::SlowClone, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("claim turn-1").await;
    tokio::time::sleep(SLOW_CLONE / 2).await;
    let handover = old.ask_handover().await.expect("the handover answers");
    assert_eq!(handover.boxes.len(), 1);
    old.vmm
        .fails_reattach
        .lock()
        .expect("failed reattaches")
        .insert("session-1".to_string());
    old.vmm.boot = Boot::RefusesHandoverAndStop;
    old.log();

    let mut new = old.successor(&handover);
    let failed = format!(
        "failed {}: box box-session-1 of session session-1 was lost in the handover to this supervisor binary: its Firecracker process {} refused the reattach; send the turn again",
        TurnFailureReason::HarnessExited, handover.boxes[0].machine.process_id
    );
    let not_stopped = format!(
        "teardown failed {}: box box-session-1 of session session-1 did not end cleanly, so the host keeps it: BoxNotEnded: systemctl --user stop failed; stop it with systemctl --user stop tumpel-box0.scope, then restart the supervisor",
        ChannelBoxTeardownFailureReason::BoxNotStopped
    );
    assert_eq!(new.settle(SETTLE).await, [failed, not_stopped]);
    assert!(!new.runner.is_finished(), "the successor keeps serving");
    assert_eq!(new.standing().boxes.len(), 1, "the failed adoption keeps its record");
    assert_eq!(new.log(), ["keep boxes [] and stop the rest"]);
    new.turn("turn-2", "session-2", "two", Vec::new());
    assert_eq!(
        new.settle_until("complete 1").await,
        ["claim turn-2", "line 1 two", "complete 1"]
    );
    assert_eq!(new.log()[0], "boot session-2 on tumpel1");
}

#[tokio::test(start_paused = true)]
async fn malformed_running_box_records_do_not_abort_startup_when_every_unclaimed_scope_stops() {
    let mut old = host("malformed-running-boxes", 1, Harness::Echo, Boot::RefusesHandover);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    let handover = old.ask_handover().await.expect("the handover answers");
    assert_eq!(handover.boxes.len(), 0);
    assert!(
        old.standing().boxes.is_empty(),
        "the stopped box leaves the running-box record"
    );
    old.log();
    std::fs::write(old.vmm.staging.join("boxes.json"), "not JSON").expect("a malformed running-box record");

    let mut new = old.successor(&handover);
    assert!(!new.runner.is_finished(), "startup survives the malformed record");
    assert_eq!(new.standing().boxes, [], "startup rewrites the malformed record");
    new.turn("turn-2", "session-2", "two", Vec::new());
    let seen = new.settle(SETTLE).await;
    assert_eq!(
        new.log(),
        [
            "keep boxes [] and stop the rest",
            "boot session-2 on tumpel0",
            "reconnect session-2",
            "pause session-2"
        ]
    );
    assert_eq!(seen, ["claim turn-2", "line 1 two", "complete 1"]);
}

#[tokio::test(start_paused = true)]
async fn a_setup_box_whose_stop_fails_keeps_its_tap_and_fails_with_the_stop_while_a_second_setup_starts() {
    let mut host = host("setup-stop-fails", 2, Harness::Echo, Boot::FailsStop);
    host.setup(json!({
        "type": "ClaudeSetupBoxOffer",
        "claudeSetupId": "setup-1",
        "tenantId": "tenant-1",
        "boxId": "box-setup-1",
        "harnessVersion": "1",
        "image": host.setup_image(),
        "tokenUrl": "https://api.example.test/v1/claude-setups/setup-1/token",
        "tokenCredential": "t".repeat(43),
        "expiresAt": in_seconds(900).to_rfc3339(),
        "urlSeconds": 300,
        "codeSeconds": 600
    }));
    host.settle(SETTLE).await;
    assert_eq!(host.log(), ["boot setup-1 on tumpel0"]);

    host.commands
        .send(Input::Setup(SetupCommand::Discard {
            claude_setup_id: "setup-1".try_into().expect("id"),
        }))
        .expect("the lifecycle reads its setups");
    let seen = host.settle(SETTLE).await;
    assert!(
        seen.iter()
            .any(|line| line.starts_with("setup failed") && line.contains("BoxNotEnded: systemctl --user stop failed")),
        "{seen:?}"
    );
    host.log();

    host.setup(json!({
        "type": "ClaudeSetupBoxOffer",
        "claudeSetupId": "setup-1",
        "tenantId": "tenant-1",
        "boxId": "box-setup-1-again",
        "harnessVersion": "1",
        "image": host.setup_image(),
        "tokenUrl": "https://api.example.test/v1/claude-setups/setup-1/token",
        "tokenCredential": "t".repeat(43),
        "expiresAt": in_seconds(900).to_rfc3339(),
        "urlSeconds": 300,
        "codeSeconds": 600
    }));
    let refused = host.settle(SETTLE).await;
    assert!(
        matches!(refused.as_slice(), [line] if line.starts_with("setup failed")
            && line.contains("did not end cleanly")
            && line.contains("BoxNotEnded: systemctl --user stop failed")),
        "{refused:?}"
    );
    assert_eq!(
        host.log(),
        Vec::<String>::new(),
        "the stuck setup disk gets no second box"
    );

    host.setup(json!({
        "type": "ClaudeSetupBoxOffer",
        "claudeSetupId": "setup-2",
        "tenantId": "tenant-1",
        "boxId": "box-setup-2",
        "harnessVersion": "1",
        "image": host.setup_image(),
        "tokenUrl": "https://api.example.test/v1/claude-setups/setup-2/token",
        "tokenCredential": "t".repeat(43),
        "expiresAt": in_seconds(900).to_rfc3339(),
        "urlSeconds": 300,
        "codeSeconds": 600
    }));
    host.settle(SETTLE).await;
    assert_eq!(host.log(), ["boot setup-2 on tumpel1"], "setup-1 still holds tumpel0");
}

#[tokio::test(start_paused = true)]
async fn a_handed_box_whose_process_ended_fails_its_turn_and_frees_its_tap() {
    let mut old = host("handover-ended", 1, Harness::SlowClone, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("claim turn-1").await;
    tokio::time::sleep(SLOW_CLONE / 2).await;
    let handover = old.ask_handover().await.expect("the boxes are handed over");
    old.vmm.hands.lock().expect("hands").clear();
    let mut new = old.successor(&handover);
    let failed = format!(
        "failed {}: box box-session-1 of session session-1 was lost in the handover to this supervisor binary: its Firecracker process 103 ended during the handover; send the turn again",
        TurnFailureReason::HarnessExited
    );
    assert_eq!(
        new.settle_until("box gone session-1 box-session-1").await,
        [failed.as_str(), "box gone session-1 box-session-1"]
    );
    new.log();
    new.turn("turn-2", "session-2", "two", Vec::new());
    new.settle_until("complete 1").await;
    assert_eq!(
        new.log()[0],
        "boot session-2 on tumpel0",
        "the only TAP device of the host is free again"
    );
}

#[tokio::test(start_paused = true)]
async fn a_welcome_with_holds_answers_box_gone_only_for_a_readable_hold_without_a_running_box() {
    use tracing_subscriber::layer::SubscriberExt;
    let logs = crate::test_logs::UpdateLogs::default();
    let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(logs.clone()));
    let mut old = host("welcome-holds", 1, Harness::Echo, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    let handover = old.ask_handover().await.expect("the boxes are handed over");
    let mut new = old.successor_welcomed(&handover, None);
    let holds = serde_json::from_value(json!([
        {"sessionId": "session-1", "boxId": "box-session-1", "boxRetention": "Warm", "idleSeconds": 600, "snapshotCurrent": true},
        {"sessionId": "session-2", "boxId": "box-gone", "boxRetention": "Warm", "idleSeconds": 600, "snapshotCurrent": true},
        {"sessionId": "session-3", "boxId": "box-unread", "boxRetention": "Hibernate", "idleSeconds": 600, "snapshotCurrent": true}
    ]))
    .expect("BoxHolds");
    new.commands.send(Input::Welcomed(47, Some(holds))).expect("send");
    assert_eq!(new.settle(SETTLE).await, ["box gone session-2 box-gone"]);
    assert_eq!(*logs.0.lock().expect("logs"), [tumpel_channel::UPDATE_REQUIRED]);
    new.turn("turn-2", "session-1", "two", Vec::new());
    assert_eq!(
        new.settle_until("complete 1").await,
        ["claim turn-2", "line 1 two", "complete 1"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_hold_with_a_current_snapshot_and_no_turn_adopts_a_dirty_off_box_clean_so_its_teardown_frees_the_index() {
    let mut old = host("hold-current", 1, Harness::Echo, Boot::Works);
    let mut turn = old.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Off;
    old.send(Command::Turn(Box::new(turn)));
    old.settle_until("complete 1").await;
    let mut standing = old.standing();
    assert!(standing.boxes[0].dirty);
    assert!(matches!(standing.boxes[0].state, SupervisorHandoverBoxState::Warm(_)));
    old.keep_guest(&mut standing.boxes[0], 40);
    old.runner.abort();
    let mut new = old.crashed(standing, false);
    let holds = serde_json::from_value(json!([
        {"sessionId": "session-1", "boxId": "box-session-1", "boxRetention": "Off", "idleSeconds": 300, "snapshotCurrent": true}
    ]))
    .expect("BoxHolds");
    new.commands.send(Input::Welcomed(47, Some(holds))).expect("send");
    assert_eq!(new.settle(SETTLE).await, Vec::<String>::new());
    assert!(!new.standing().boxes[0].dirty);
    new.log();

    new.teardown("session-1");
    assert_eq!(
        new.settle_until("box gone session-1 box-session-1").await,
        ["box gone session-1 box-session-1"]
    );
    assert_eq!(new.log(), ["stop session-1"]);
    new.turn("turn-2", "session-2", "two", Vec::new());
    new.settle_until("complete 1").await;
    assert_eq!(new.log()[0], "boot session-2 on tumpel0");
}

#[tokio::test(start_paused = true)]
async fn a_hold_without_a_current_snapshot_keeps_a_dirty_off_box_dirty_so_its_teardown_keeps_the_vm() {
    let mut old = host("hold-not-current", 1, Harness::Echo, Boot::Works);
    let mut turn = old.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Off;
    old.send(Command::Turn(Box::new(turn)));
    old.settle_until("complete 1").await;
    let mut standing = old.standing();
    old.keep_guest(&mut standing.boxes[0], 40);
    old.runner.abort();
    let mut new = old.crashed(standing, false);
    let holds = serde_json::from_value(json!([
        {"sessionId": "session-1", "boxId": "box-session-1", "boxRetention": "Off", "idleSeconds": 300, "snapshotCurrent": false}
    ]))
    .expect("BoxHolds");
    new.commands.send(Input::Welcomed(47, Some(holds))).expect("send");
    assert_eq!(new.settle(SETTLE).await, Vec::<String>::new());
    new.log();

    new.teardown("session-1");
    let seen = new.settle(SETTLE).await;
    assert!(
        seen.len() == 1
            && seen[0].starts_with(&format!(
                "teardown failed {}",
                ChannelBoxTeardownFailureReason::BoxDirty
            )),
        "{seen:?}"
    );
    assert_eq!(new.log(), Vec::<String>::new());
    assert!(new.standing().boxes[0].dirty);
}

#[tokio::test(start_paused = true)]
async fn a_hold_without_a_current_snapshot_records_a_clean_auto_box_dirty_so_neither_teardown_nor_idle_stops_it() {
    let mut host = host("hold-dirties-clean", 1, Harness::Echo, Boot::Works);
    host.idle_seconds = NonZeroU32::new(300).expect("five minutes");
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.settle(SETTLE).await;
    assert!(!host.standing().boxes[0].dirty);
    let holds = serde_json::from_value(json!([
        {"sessionId": "session-1", "boxId": "box-session-1", "boxRetention": "Auto", "idleSeconds": 300, "snapshotCurrent": false}
    ]))
    .expect("BoxHolds");
    host.commands.send(Input::Welcomed(47, Some(holds))).expect("send");
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert!(host.standing().boxes[0].dirty);
    host.log();

    host.teardown("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        seen.len() == 1
            && seen[0].starts_with(&format!(
                "teardown failed {}",
                ChannelBoxTeardownFailureReason::BoxDirty
            )),
        "{seen:?}"
    );
    assert_eq!(host.settle(Duration::from_mins(10)).await, Vec::<String>::new());
    assert_eq!(host.log(), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_reconnect_on_47_after_a_welcome_on_45_answers_a_stale_box_id_and_not_a_booting_box() {
    let mut old = host("welcome-45-then-47", 2, Harness::Echo, Boot::Slow);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    let handover = old.ask_handover().await.expect("the boxes are handed over");
    let mut new = old.successor_welcomed(&handover, None);
    new.commands.send(Input::Welcomed(45, None)).expect("send");
    assert_eq!(new.settle(SETTLE).await, Vec::<String>::new());
    new.turn("turn-2", "session-2", "two", Vec::new());
    let holds = serde_json::from_value(json!([
        {"sessionId": "session-1", "boxId": "box-session-1", "boxRetention": "Warm", "idleSeconds": 600, "snapshotCurrent": true},
        {"sessionId": "session-1", "boxId": "box-stale", "boxRetention": "Warm", "idleSeconds": 600, "snapshotCurrent": true},
        {"sessionId": "session-2", "boxId": "box-session-2", "boxRetention": "Warm", "idleSeconds": 600, "snapshotCurrent": true}
    ]))
    .expect("BoxHolds");
    new.commands.send(Input::Welcomed(47, Some(holds))).expect("send");
    assert_eq!(
        new.settle_until("complete 1").await,
        [
            "box gone session-1 box-stale",
            "claim turn-2",
            "line 1 two",
            "complete 1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_warm_box_handed_over_takes_the_next_turn_without_a_boot() {
    let mut old = host("handover-warm", 1, Harness::Echo, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    old.log();
    let mut new = old.hand_over().await;
    new.turn("turn-2", "session-1", "two", Vec::new());
    assert_eq!(
        new.settle_until("complete 1").await,
        ["claim turn-2", "line 1 two", "complete 1"]
    );
    assert_eq!(
        new.log(),
        [
            "hand over session-1",
            "reattach session-1 on tumpel0",
            "keep boxes [0] and stop the rest",
            "resume session-1",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_warm_box_handed_over_with_a_queued_teardown_is_stopped_and_answers_box_gone() {
    let mut old = host("handover-queued-teardown", 1, Harness::Echo, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    old.snapshot("session-1");
    old.settle_until("snapshot done").await;
    old.settle(SETTLE).await;
    assert!(
        !old.standing().boxes[0].dirty,
        "a snapshot that holds the turn records the box clean"
    );
    old.log();
    let mut handover = old.ask_handover().await.expect("the boxes are handed over");
    handover.boxes[0]
        .queued
        .push(SupervisorHandoverCommand::Teardown(SupervisorHandoverTeardown {
            kind: SupervisorHandoverTeardownKind::Teardown,
        }));
    let mut new = old.successor(&handover);
    assert_eq!(
        new.settle_until("box gone session-1 box-session-1").await,
        ["box gone session-1 box-session-1"]
    );
    assert_eq!(
        new.log(),
        [
            "hand over session-1",
            "reattach session-1 on tumpel0",
            "keep boxes [0] and stop the rest",
            "stop session-1"
        ]
    );
    assert_eq!(new.standing().boxes.len(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_warm_box_handed_over_with_a_queued_suspend_is_stopped_and_answers_box_suspended() {
    let mut old = host("handover-queued-suspend-warm", 1, Harness::Echo, Boot::Works);
    let overlay = old.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![3u8; 4096]).expect("overlay");
    let metadata = std::fs::metadata(&overlay).expect("overlay metadata");
    let allocated = metadata.blocks().saturating_mul(512);
    let expected = if allocated > 0 { allocated } else { metadata.len() };

    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    old.snapshot("session-1");
    old.settle_until("snapshot done").await;
    old.settle(SETTLE).await;
    assert!(!old.standing().boxes[0].dirty);
    old.log();

    let mut handover = old.ask_handover().await.expect("the boxes are handed over");
    handover.boxes[0]
        .queued
        .push(serde_json::from_value(json!({"kind": "Suspend"})).expect("suspend handover command"));
    let mut new = old.successor(&handover);
    let suspended = format!("box suspended session-1 box-session-1 {expected}");
    assert_eq!(new.settle_until(&suspended).await, [suspended.as_str()]);
    assert_eq!(
        new.log(),
        [
            "hand over session-1",
            "reattach session-1 on tumpel0",
            "keep boxes [0] and stop the rest",
            "stop session-1"
        ]
    );
    assert!(overlay.exists(), "a handed-over BoxSuspend keeps overlay.ext4");
    assert_eq!(new.standing().boxes.len(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_queued_suspend_behind_a_parked_turn_survives_handover_and_suspends_after_its_snapshot() {
    let mut old = host("handover-queued-suspend-turn", 1, Harness::Gated, Boot::Works);
    let overlay = old.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![3u8; 4096]).expect("overlay");
    let metadata = std::fs::metadata(&overlay).expect("overlay metadata");
    let allocated = metadata.blocks().saturating_mul(512);
    let expected = if allocated > 0 { allocated } else { metadata.len() };

    old.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(old.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    old.snapshot("session-1");
    old.suspend("session-1");
    old.settle(SETTLE).await;
    let standing = old.standing();
    assert_eq!(standing.boxes[0].queued.len(), 2);
    assert_eq!(
        standing.boxes[0].queued[1],
        SupervisorHandoverCommand::Unrecognised(json!({"kind": "Suspend"}))
    );

    let gate = old.line_gate();
    let handover = old.ask_handover().await.expect("the boxes are handed over");
    assert_eq!(handover.boxes[0].queued.len(), 2);
    assert_eq!(
        handover.boxes[0].queued[1],
        SupervisorHandoverCommand::Unrecognised(json!({"kind": "Suspend"}))
    );

    let mut new = old.successor(&handover);
    assert_eq!(new.settle(SETTLE).await, Vec::<String>::new());
    gate.add_permits(1);
    let suspended = format!("box suspended session-1 box-session-1 {expected}");
    assert_eq!(
        new.settle_until(&suspended).await,
        ["line 2 two", "complete 2", "snapshot done", suspended.as_str()]
    );
    assert!(new.log().contains(&"stop session-1".to_string()));
    assert!(
        overlay.exists(),
        "a queued BoxSuspend keeps overlay.ext4 across handover"
    );
    assert_eq!(new.standing().boxes.len(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_queued_suspend_behind_a_running_turn_survives_a_crash_and_answers_box_dirty() {
    let mut old = host("crash-queued-suspend", 1, Harness::Gated, Boot::Works);
    old.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(old.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    old.suspend("session-1");
    old.settle(SETTLE).await;

    let mut standing = old.standing();
    assert_eq!(
        standing.boxes[0].queued,
        [SupervisorHandoverCommand::Unrecognised(json!({"kind": "Suspend"}))]
    );
    old.keep_guest(&mut standing.boxes[0], 40);
    old.runner.abort();
    let mut new = old.crashed(standing, false);
    let seen = new.settle(SETTLE).await;
    let cut = format!(
        "failed {}: the supervisor stopped unexpectedly during turn turn-1, so the turn ended; its box is kept, so send the turn again",
        TurnFailureReason::HarnessExited
    );
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert_eq!(seen[0], cut);
    assert!(
        seen[1].starts_with(&format!(
            "teardown failed {}:",
            ChannelBoxTeardownFailureReason::BoxDirty
        )),
        "{seen:?}"
    );
    assert!(new.standing().boxes[0].dirty);
    assert_eq!(new.standing().boxes[0].queued, Vec::<SupervisorHandoverCommand>::new());
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_handed_over_in_the_queue_waits_for_the_control_plane_welcome() {
    let mut old = host("handover-queued-snapshot", 1, Harness::Echo, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    let mut handover = old.ask_handover().await.expect("the boxes are handed over");
    handover.boxes[0]
        .queued
        .push(SupervisorHandoverCommand::Snapshot(SupervisorHandoverSnapshot {
            capture: Some(tumpel_protocol::types::ChannelSnapshotCapture::Work),
            kind: SupervisorHandoverSnapshotKind::Snapshot,
            snapshot_id: "snapshot-9".try_into().expect("snapshot id"),
            snapshot_seq: Sequence(9),
            upload_expires_at: in_seconds(600),
            upload_url: "https://store.example/session-1/9".try_into().expect("url"),
        }));
    let mut new = old.successor_welcomed(&handover, None);
    assert_eq!(new.settle(SETTLE).await, Vec::<String>::new());
    new.welcome(55);
    assert_eq!(new.settle_until("snapshot done").await, ["snapshot done"]);
}

#[tokio::test]
async fn a_handed_box_is_held_before_the_new_supervisor_takes_any_command() {
    let mut old = host("handover-held", 1, Harness::Echo, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    assert_eq!(*old.sessions.borrow(), [EntityId::try_from("session-1").expect("id")]);
    let new = old.hand_over().await;
    assert_eq!(*new.sessions.borrow(), [EntityId::try_from("session-1").expect("id")]);
}

#[tokio::test]
async fn a_snapshot_with_no_box_of_the_session_fails_box_not_found() {
    let mut host = host("missing", 1, Harness::Echo, Boot::Works);
    host.snapshot("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        seen[0].starts_with(&format!(
            "snapshot failed {}",
            ChannelSnapshotFailureReason::BoxNotFound
        )),
        "{seen:?}"
    );
}

#[tokio::test]
async fn an_upload_past_its_url_expiry_fails_upload_expired_and_keeps_the_box_dirty() {
    let mut host = host("upload", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.snapshot_expiring("session-1", -1);
    let seen = host.settle(SETTLE).await;
    assert!(
        seen[0].starts_with(&format!(
            "snapshot failed {}",
            ChannelSnapshotFailureReason::UploadExpired
        )),
        "{seen:?}"
    );
    host.log();
    host.turn("turn-2", "session-1", "two", Vec::new());
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    let log = host.log();
    assert!(!log.iter().any(|line| line.starts_with("boot")), "{log:?}");
}

#[tokio::test]
async fn a_turn_without_a_model_fails_naming_both_versions_and_leaves_the_warm_box_of_an_older_guest_running() {
    let mut host = host("optional-model", 1, Harness::Echo, Boot::GuestWithoutOptionalModel);
    host.turn("turn-1", "session-1", "one", Vec::new());
    assert_eq!(host.settle(SETTLE).await, ["claim turn-1", "line 1 one", "complete 1"]);
    host.log();

    let mut turn = host.box_turn("turn-2", "session-1", "two", Vec::new(), 300);
    turn.model = None;
    host.send(Command::Turn(Box::new(turn)));
    let seen = host.settle(SETTLE).await;
    let [failed] = seen.as_slice() else {
        panic!("only a failure: {seen:?}");
    };
    assert!(failed.starts_with("failed BoxBootFailed"), "{failed}");
    assert!(failed.contains("takes guest protocol 23"), "{failed}");
    assert!(failed.contains("speaks guest protocol 22"), "{failed}");
    assert_eq!(host.log(), Vec::<String>::new());

    host.turn("turn-3", "session-1", "three", Vec::new());
    assert_eq!(
        host.settle(SETTLE).await,
        ["claim turn-3", "line 1 three", "complete 1"]
    );
    assert_eq!(
        host.log(),
        ["resume session-1", "reconnect session-1", "pause session-1"]
    );
}

#[tokio::test]
async fn a_guest_on_another_protocol_fails_the_boot_naming_both_versions_and_the_fix() {
    let oldest = tumpel_protocol::types::GuestProtocol::OLDEST;
    let supported = tumpel_channel::GUEST_PROTOCOL_VERSION;
    let cases = [
        (
            Boot::OldImage,
            format!("speaks guest protocol 1, this supervisor speaks {oldest} to {supported}; the image is older than the supervisor, push an images-vX.Y.Z tag to publish images built for it"),
        ),
        (
            Boot::NewImage,
            format!("speaks guest protocol {}, this supervisor speaks {oldest} to {supported}; the image is newer than the supervisor, update the supervisor", supported + 1),
        ),
    ];
    for (index, (boot, expected)) in cases.into_iter().enumerate() {
        let mut host = host(&format!("image-{index}"), 1, Harness::Echo, boot);
        host.turn("turn-1", "session-1", "one", Vec::new());
        let seen = host.settle(Duration::from_millis(600)).await;
        let last = seen.last().expect("a failure");
        assert!(last.starts_with("failed BoxBootFailed"), "{seen:?}");
        assert!(last.contains(&expected), "{last}");
    }
}

#[tokio::test]
async fn a_turn_that_runs_out_its_budget_names_its_failure_and_keeps_its_box_until_a_snapshot_holds_it() {
    let cases = [
        (
            Harness::Silent,
            TurnFailureReason::NoFirstOutput,
            "firstLineSeconds",
            "The box's console printed nothing during the turn.",
        ),
        (
            Harness::StallsAfterFirstLine,
            TurnFailureReason::TurnTimedOut,
            "turnSeconds",
            "The box's console printed nothing during the turn.",
        ),
    ];
    for (index, (harness, reason, budget, console)) in cases.into_iter().enumerate() {
        let mut host = host(&format!("budget-{index}"), 1, harness, Boot::Works);
        host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
        let seen = host.settle_until_starts("failed ").await;
        let last = seen.last().expect("a failure");
        assert!(last.starts_with(&format!("failed {reason}")), "{seen:?}");
        assert!(last.contains(budget) && last.ends_with(console), "{last}");
        assert_eq!(
            host.log(),
            ["boot session-1 on tumpel0", "reconnect session-1", "pause session-1"]
        );
        host.teardown("session-1");
        let seen = host.settle(SETTLE).await;
        assert!(
            seen.len() == 1
                && seen[0].starts_with(&format!(
                    "teardown failed {}",
                    ChannelBoxTeardownFailureReason::BoxDirty
                )),
            "{seen:?}"
        );
        host.snapshot("session-1");
        assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_boot_that_launches_slowly_then_never_says_hello_names_the_instance_start_split() {
    let mut host = host("slow-launch-hangs", 1, Harness::Echo, Boot::LaunchesSlowlyThenHangs);
    host.turn("turn-1", "session-1", "one", Vec::new());
    let mut seen = until_logged(&mut host, "boot session-1 on tumpel0").await;
    seen.extend(host.settle(Duration::from_millis(198)).await);
    assert_eq!(seen, ["claim turn-1"]);
    assert_eq!(
        host.settle(Duration::from_millis(3)).await,
        [format!(
            "failed {}: box box-session-1 sent InstanceStart 0.1 s into its boot and its guest ran 0.2 s without saying GuestHello; send the turn again. Console: [ boot console ]",
            TurnFailureReason::BoxBootFailed
        )]
    );
}

#[tokio::test(start_paused = true)]
async fn a_boot_that_never_reaches_instance_start_still_fails_at_the_budget() {
    let mut host = host(
        "hangs-before-instance-start",
        1,
        Harness::Echo,
        Boot::HangsBeforeInstanceStart,
    );
    host.turn("turn-1", "session-1", "one", Vec::new());
    assert_eq!(host.settle(Duration::from_millis(290)).await, ["claim turn-1"]);
    assert_eq!(
        host.settle(Duration::from_millis(20)).await,
        [format!(
            "failed {}: box box-session-1 did not reach InstanceStart within 0.3 s of booting; send the turn again. Console: ",
            TurnFailureReason::BoxBootFailed
        )]
    );
}

#[tokio::test(start_paused = true)]
async fn a_boot_that_runs_out_its_budget_fails_box_boot_failed_and_returns_the_tap() {
    let mut host = host("budget-boot", 1, Harness::Echo, Boot::Hangs);
    host.turn("turn-1", "session-1", "one", Vec::new());
    let mut seen = until_logged(&mut host, "boot session-1 on tumpel0").await;
    seen.extend(host.settle(Duration::from_millis(298)).await);
    assert_eq!(seen, ["claim turn-1"]);
    assert_eq!(
        host.settle(Duration::from_millis(3)).await,
        [format!(
            "failed {}: box box-session-1 sent InstanceStart 0.0 s into its boot and its guest ran 0.3 s without saying GuestHello; send the turn again. Console: [ boot console ]",
            TurnFailureReason::BoxBootFailed
        )]
    );
    host.log();
    host.turn_expiring("turn-2", "session-2", "three", Vec::new(), 300);
    host.settle(SETTLE).await;
    assert_eq!(host.log()[0], "boot session-2 on tumpel0");
}

#[tokio::test]
async fn a_repository_not_ready_after_clone_seconds_and_the_first_line_budget_has_until_the_turn_deadline() {
    let mut host = host_with("hangs-cloning", 1, Harness::HangsCloning, Boot::Works, settings(), 1);
    host.turn_seconds = NonZeroU32::new(3).expect("three seconds");
    host.turn("turn-1", "session-1", "one", Vec::new());
    assert_eq!(host.settle(Duration::from_millis(1500)).await, ["claim turn-1"]);
    let seen = host.settle(Duration::from_secs(3)).await;
    assert!(
        seen.last()
            .is_some_and(|line| line.starts_with(&format!("failed {}", TurnFailureReason::TurnTimedOut))),
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_silent_prebuild_setup_turn_runs_past_the_first_output_deadline_to_its_turn_deadline() {
    let mut host = host_with("silent-setup", 1, Harness::Silent, Boot::Works, settings(), 1);
    host.turn_seconds = NonZeroU32::new(3).expect("three seconds");
    let mut turn = host.box_turn("turn-1", "session-1", "setup", Vec::new(), 300);
    turn.prebuild_commit_sha = Some("0123456789abcdef0123456789abcdef01234567".into());
    host.send(Command::Turn(Box::new(turn)));
    assert_eq!(host.settle(Duration::from_millis(1500)).await, ["claim turn-1"]);
    let seen = host.settle(Duration::from_secs(3)).await;
    assert!(
        seen.last()
            .is_some_and(|line| line.starts_with(&format!("failed {}", TurnFailureReason::TurnTimedOut))),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_silent_prebuild_setup_turn_handed_over_while_it_clones_still_has_no_first_output_deadline() {
    let mut old = host("handover-silent-setup", 1, Harness::HangsCloning, Boot::Works);
    old.turn_seconds = NonZeroU32::new(30).expect("thirty seconds");
    let guest = old.guest();
    let mut turn = old.box_turn("turn-1", "session-1", "setup", Vec::new(), 300);
    turn.prebuild_commit_sha = Some("0123456789abcdef0123456789abcdef01234567".into());
    old.send(Command::Turn(Box::new(turn)));
    assert_eq!(old.settle(SETTLE).await, ["claim turn-1"]);
    let mut new = old.hand_over().await;
    guest.sends(json!({ "type": "TurnRepositoryReady", "turnId": "turn-1" }));
    assert_eq!(
        new.settle(2 * settings().budgets.first_line).await,
        Vec::<String>::new()
    );
    guest
        .sends(json!({ "type": "TurnEnd", "turnId": "turn-1", "reason": "Completed", "lastLineSeq": 0, "detail": "" }));
    assert_eq!(new.settle(SETTLE).await, ["complete 0"]);
}

#[tokio::test]
async fn a_refused_clone_reaches_the_channel_with_its_cause_after_the_claim() {
    let mut host = host("refuses-clone", 1, Harness::RefusesClone, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    assert_eq!(
        host.settle(SETTLE).await,
        ["claim turn-1", "clone failed Refused: git reported: denied"]
    );
}

#[tokio::test]
async fn the_first_line_budget_starts_when_the_repository_is_ready() {
    let mut host = host("slow-clone", 1, Harness::SlowClone, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    assert_eq!(
        host.settle(SLOW_CLONE + SETTLE).await,
        ["claim turn-1", "line 1 one", "complete 1"]
    );
}

#[tokio::test]
async fn a_user_echo_leaves_the_first_line_budget_running() {
    let mut host = host("user-echo", 1, Harness::StallsAfterFirstLine, Boot::Works);
    let echo = r#"{"type":"message","role":"user","content":"fix the build"}"#;
    host.turn_speaking(&GuestHarnessProtocol::GeminiStreamJson, "turn-1", "session-1", echo);
    let seen = host.settle_until_starts("failed ").await;
    assert!(seen.contains(&format!("line 1 {echo}")), "{seen:?}");
    let last = seen.last().expect("a failure");
    assert!(
        last.starts_with(&format!("failed {}", TurnFailureReason::NoFirstOutput)),
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_line_after_the_error_result_keeps_the_turn_failed() {
    let mut host = host("error-result", 1, Harness::Echo, Boot::Works);
    let prompt = "{\"type\":\"result\",\"is_error\":true,\"result\":\"API Error: 500\"}\n{\"type\":\"system\"}";
    host.turn_speaking(&GuestHarnessProtocol::ClaudeStreamJson, "turn-1", "session-1", prompt);
    let seen = host.settle(SETTLE).await;
    let last = seen.last().expect("a failure");
    assert!(
        last.starts_with(&format!("failed {}", TurnFailureReason::HarnessReportedError)),
        "{seen:?}"
    );
    assert!(last.contains("API Error: 500"), "{last}");
}

#[tokio::test]
async fn a_claude_server_error_fails_harness_reported_error_with_the_console() {
    let server = r#"{"type":"result","is_error":true,"result":"API Error: 500"}"#;
    let mut host = host("server-error", 1, Harness::Echo, Boot::ConsoleDuringTurn);
    host.turn_speaking(&GuestHarnessProtocol::ClaudeStreamJson, "turn-1", "session-1", server);
    let seen = host.settle(SETTLE).await;
    assert_eq!(
        seen.last(),
        Some(&format!(
            "failed {}: the harness ended the turn with an error: API Error: 500; check the session's model and harness version The box's console during the turn: [ turn console ]",
            TurnFailureReason::HarnessReportedError
        )),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_plan_refusal_reports_its_reset_on_the_channel_the_supervisor_offers_and_not_below_48() {
    let claude = include_str!("../../../tumpel-guest/src/usage/fixtures/claude-plan-refused.jsonl");
    let codex = include_str!("../../../tumpel-guest/src/usage/fixtures/codex-plan-refused.jsonl");
    let claude_reset = Some("2026-12-06T23:58:20+00:00");
    let codex_reset = Some("2026-12-06T22:58:20+00:00");
    let claude_detail = "You've hit your 5-hour limit";
    let codex_detail = "You’ve hit your usage limit";
    for (name, version, protocol, lines, end_reason, guest_reset, detail, reason, channel_reset) in [
        (
            "claude-newest",
            tumpel_channel::CHANNEL_VERSION,
            GuestHarnessProtocol::ClaudeStreamJson,
            claude,
            "Completed",
            claude_reset,
            claude_detail,
            TurnFailureReason::PlanLimitReached,
            claude_reset,
        ),
        (
            "claude-47",
            47,
            GuestHarnessProtocol::ClaudeStreamJson,
            claude,
            "Completed",
            claude_reset,
            claude_detail,
            TurnFailureReason::HarnessReportedError,
            None,
        ),
        (
            "codex-newest",
            tumpel_channel::CHANNEL_VERSION,
            GuestHarnessProtocol::CodexExecJson,
            codex,
            "HarnessExited",
            codex_reset,
            codex_detail,
            TurnFailureReason::PlanLimitReached,
            codex_reset,
        ),
    ] {
        let mut host = host(
            name,
            1,
            Harness::PlanRefusal {
                end_reason,
                resets_at: guest_reset,
            },
            Boot::Works,
        );
        host.welcome(version);
        host.turn_speaking(&protocol, "turn-1", "session-1", lines);
        let failure = tokio::time::timeout(settings().budgets.snapshot, async {
            loop {
                match host.received.recv().await.expect("the channel stays open").message {
                    ChannelHostMessage::TurnFailed(failure) => break failure,
                    ChannelHostMessage::TurnComplete(_) => panic!("a plan refusal completed the turn"),
                    _ => {}
                }
            }
        })
        .await
        .expect("the channel reports the refused turn");
        assert_eq!(failure.reason, reason, "{name}");
        assert_eq!(
            failure.resets_at.map(|reset| reset.to_rfc3339()).as_deref(),
            channel_reset,
            "{name}"
        );
        assert!(failure.detail.contains(detail), "{name}: {}", failure.detail);
    }
}

#[tokio::test]
async fn an_expired_grant_is_refused_before_any_box_boots() {
    let mut host = host("grant", 1, Harness::Echo, Boot::Works);
    host.turn_expiring("turn-1", "session-1", "one", Vec::new(), -1);
    let seen = host.settle(SETTLE).await;
    assert!(
        seen.len() == 1 && seen[0].starts_with(&format!("failed {}", TurnFailureReason::DispatchCredentialExpired)),
        "{seen:?}"
    );
    assert_eq!(host.log(), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_snapshotted_box_idle_for_the_offered_idle_time_is_stopped_and_answers_box_gone() {
    let mut host = host("idle-teardown", 1, Harness::Echo, Boot::Works);
    host.idle_seconds = NonZeroU32::new(300).expect("five minutes");
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let first = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();
    assert_eq!(host.settle(Duration::from_mins(4)).await, Vec::<String>::new());
    assert_eq!(
        host.settle(Duration::from_mins(2)).await,
        ["box gone session-1 box-session-1"]
    );
    assert_eq!(host.log(), ["stop session-1"]);
    assert!(!host.vmm.session_dir("session-1").exists());

    host.turn("turn-2", "session-1", "two", vec![first]);
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    assert_eq!(host.log()[0], "restore session-1 root/turn-1");
}

#[tokio::test(start_paused = true)]
async fn a_clean_box_whose_drive_is_not_frozen_is_gone_with_its_drive_when_suspended() {
    let mut host = host("suspend-thawed", 1, Harness::Echo, Boot::Works);
    host.welcome(57);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![7u8; 4096]).expect("overlay");
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-1");
    host.settle_until("snapshot done").await;
    host.settle(SETTLE).await;
    assert!(!host.standing().boxes[0].dirty);

    host.vmm.thawed.store(true, Ordering::SeqCst);
    host.suspend("session-1");

    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-session-1"]);
    assert!(!overlay.exists());
}

#[tokio::test(start_paused = true)]
async fn an_auto_box_idle_at_channel_52_suspends_keeps_its_overlay_and_wakes_from_it() {
    let mut host = host("idle-suspend", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    host.idle_seconds = NonZeroU32::new(300).expect("five minutes");
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![7u8; 4096]).expect("overlay");
    let expected = std::fs::metadata(&overlay).expect("overlay metadata").blocks() * 512;
    let expected = if expected > 0 { expected } else { 4096 };

    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let first = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();

    assert_eq!(host.settle(Duration::from_mins(4)).await, Vec::<String>::new());
    assert_eq!(
        host.settle(Duration::from_mins(2)).await,
        [format!("box suspended session-1 box-session-1 {expected}")]
    );
    assert_eq!(host.log(), ["stop session-1"]);
    assert_eq!(host.standing().boxes, []);
    assert_eq!(std::fs::read(&overlay).expect("retained overlay"), vec![7u8; 4096]);

    host.turn("turn-2", "session-1", "two", vec![first]);
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    assert_eq!(
        host.log(),
        ["boot session-1 on tumpel0", "reconnect session-1", "pause session-1"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_box_suspend_stops_a_clean_box_keeps_its_overlay_and_answers_box_suspended() {
    let mut host = host("box-suspend-clean", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    host.accepting.store(false, Ordering::SeqCst);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![3u8; 8192]).expect("overlay");
    let expected = std::fs::metadata(&overlay).expect("overlay metadata").blocks() * 512;
    let expected = if expected > 0 { expected } else { 8192 };

    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let first = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();

    host.suspend("session-1");
    assert_eq!(
        host.settle(SETTLE).await,
        [format!("box suspended session-1 box-session-1 {expected}")]
    );
    assert_eq!(host.log(), ["stop session-1"]);
    assert!(overlay.exists());

    host.commands
        .send(Input::SnapshotAccepted(first.snapshot_id))
        .expect("send");
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());

    host.suspend("session-1");
    assert_eq!(
        host.settle(SETTLE).await,
        [format!("box suspended session-1 box-session-1 {expected}")]
    );
    assert!(overlay.exists(), "a repeated BoxSuspend keeps the retained overlay");

    host.teardown("session-1");
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-session-1"]);
    assert!(!overlay.exists(), "BoxTeardown deletes the retained overlay");

    host.suspend("session-1");
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-session-1"]);
}

#[tokio::test]
async fn a_box_suspend_keeps_a_dirty_box_and_ignores_a_mismatched_box_id() {
    let mut host = host("box-suspend-dirty", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![9u8; 4096]).expect("overlay");

    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.log();

    host.send(Command::Suspend(TeardownOrder {
        session_id: "session-1".try_into().expect("session id"),
        box_id: "box-other".try_into().expect("box id"),
    }));
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-other"]);
    assert_eq!(host.log(), Vec::<String>::new());

    host.suspend("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [failure] if failure.starts_with(&format!(
            "teardown failed {}:",
            ChannelBoxTeardownFailureReason::BoxDirty
        ))),
        "{seen:?}"
    );
    assert_eq!(host.log(), Vec::<String>::new());
    assert!(host.standing().boxes[0].dirty);
}

#[tokio::test(start_paused = true)]
async fn welcome_marking_a_paused_auto_box_clean_arms_its_idle_suspend() {
    let mut host = host("welcome-clean-suspend", 1, Harness::Echo, Boot::Works);
    host.idle_seconds = NonZeroU32::new(60).expect("one minute");
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![5u8; 4096]).expect("overlay");

    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.log();

    let hold = serde_json::from_value(json!({
        "sessionId": "session-1",
        "boxId": "box-session-1",
        "boxRetention": "Auto",
        "idleSeconds": 60,
        "snapshotCurrent": true
    }))
    .expect("box hold");
    host.commands
        .send(Input::Welcomed(57, Some(vec![hold])))
        .expect("welcome");
    host.settle(SETTLE).await;
    assert!(!host.standing().boxes[0].dirty);

    let seen = host.settle(Duration::from_secs(61)).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );
    assert_eq!(host.log(), ["stop session-1"]);
    assert!(overlay.exists());
}

#[tokio::test(start_paused = true)]
async fn pressure_eviction_of_an_idle_auto_box_at_channel_52_still_tears_down_with_box_gone() {
    let mut host = host("evict-idle-52", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    host.idle_seconds = NonZeroU32::new(900).expect("fifteen minutes");
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");

    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();

    let start = tokio::time::Instant::now();
    for second in 0..=10 {
        host.commands
            .send(Input::Reading(Reading {
                at: start + Duration::from_secs(second),
                memory_available_mib: 5000,
                memory_total_mib: 10_000,
                swap_in_pages_per_second: 0,
                memory_full_avg10: 12.0,
                disk: Disk {
                    total_mib: 100_000,
                    free_mib: 50_000,
                    written_mib: 0,
                    suspended_mib: 0,
                },
            }))
            .expect("the lifecycle reads");
    }

    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        ["box gone session-1 box-session-1"]
    );
    assert_eq!(host.log(), ["stop session-1"]);
    assert!(!overlay.exists());
}

#[tokio::test(start_paused = true)]
async fn a_box_whose_snapshot_done_is_never_accepted_stays_dirty_past_its_idle_time() {
    let mut host = host("idle-refused", 1, Harness::Echo, Boot::Works);
    host.idle_seconds = NonZeroU32::new(300).expect("five minutes");
    host.accepting.store(false, Ordering::SeqCst);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();
    assert_eq!(host.settle(Duration::from_mins(20)).await, Vec::<String>::new());
    assert_eq!(host.log(), Vec::<String>::new());
    assert!(host.standing().boxes[0].dirty);
}

#[tokio::test(start_paused = true)]
async fn a_box_is_clean_once_its_snapshot_done_is_accepted_and_then_ends_on_idle() {
    let mut host = host("idle-accepted", 1, Harness::Echo, Boot::Works);
    host.idle_seconds = NonZeroU32::new(300).expect("five minutes");
    host.accepting.store(false, Ordering::SeqCst);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let first = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    assert_eq!(host.settle(Duration::from_mins(2)).await, Vec::<String>::new());
    assert!(host.standing().boxes[0].dirty);
    host.commands
        .send(Input::SnapshotAccepted(first.snapshot_id))
        .expect("send");
    host.settle(SETTLE).await;
    assert!(!host.standing().boxes[0].dirty);
    assert_eq!(
        host.settle(Duration::from_mins(4)).await,
        ["box gone session-1 box-session-1"]
    );
}

#[tokio::test]
async fn a_teardown_that_arrives_before_the_ack_of_its_snapshot_done_stops_the_box() {
    let mut host = host("teardown-before-ack", 1, Harness::Echo, Boot::Works);
    host.accepting.store(false, Ordering::SeqCst);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let first = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();
    host.teardown("session-1");
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-session-1"]);
    host.commands
        .send(Input::SnapshotAccepted(first.snapshot_id))
        .expect("send");
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert_eq!(host.log(), ["stop session-1"]);
}

#[tokio::test(start_paused = true)]
async fn a_refused_restore_chunks_part_ends_setup_at_once() {
    let (mut host, snapshot) = restoring(WITHHOLD_RESTORE_ANSWER, settings()).await;
    host.turn(WITHHOLD_RESTORE_ANSWER, "session-1", "two", vec![snapshot]);
    assert_eq!(
        host.settle_until("claim refused-restore-chunks").await,
        ["claim refused-restore-chunks"]
    );
    let Some(ChannelHostMessage::RestoreChunks(chunks)) =
        tokio::time::timeout(Duration::from_secs(10), host.received.recv())
            .await
            .expect("restore chunks")
            .map(|outgoing| outgoing.message)
    else {
        panic!("expected RestoreChunks part 1");
    };
    assert_eq!(chunks.turn_id.as_str(), WITHHOLD_RESTORE_ANSWER);
    assert_eq!(chunks.part.get(), 1);

    let refused_at = tokio::time::Instant::now();
    host.answers.deliver(Answer::Refused(
        Key {
            ask: Ask::RestoreChunks,
            id: chunks.turn_id,
            part: chunks.part,
        },
        "the restore index is unreadable".to_string(),
    ));
    let handover = tokio::time::timeout(SETTLE, host.ask_handover())
        .await
        .expect("handover immediately after refusal")
        .expect("handover settles");
    assert_eq!(tokio::time::Instant::now(), refused_at);
    assert_eq!(handover.boxes, []);
    assert_eq!(host.log(), Vec::<String>::new());
    assert!(
        host.received.try_recv().is_err(),
        "the channel owns the terminal failure"
    );
}

#[tokio::test(start_paused = true)]
async fn a_teardown_after_a_failed_snapshot_keeps_the_dirty_box() {
    let mut host = host("teardown-after-snapshot-refusal", 1, Harness::Echo, Boot::Works);
    host.accepting.store(false, Ordering::SeqCst);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let snapshot = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();

    host.commands
        .send(Input::SnapshotFailed(snapshot.snapshot_id))
        .expect("send");
    host.teardown("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [failure] if failure.starts_with(&format!(
            "teardown failed {}:",
            ChannelBoxTeardownFailureReason::BoxDirty
        ))),
        "{seen:?}"
    );
    assert_eq!(host.log(), Vec::<String>::new());
    assert!(host.standing().boxes[0].dirty);
}

#[tokio::test(start_paused = true)]
async fn a_box_snapshotted_late_is_stopped_once_the_idle_time_since_its_turn_runs_out() {
    let mut host = host("idle-late-snapshot", 1, Harness::Echo, Boot::Works);
    host.idle_seconds = NonZeroU32::new(900).expect("fifteen minutes");
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    assert_eq!(host.settle(Duration::from_mins(10)).await, Vec::<String>::new());
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    assert_eq!(host.settle(Duration::from_mins(4)).await, Vec::<String>::new());
    assert_eq!(
        host.settle(Duration::from_mins(2)).await,
        ["box gone session-1 box-session-1"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_box_snapshotted_late_keeps_its_idle_deadline_across_a_crash() {
    let mut old = host("idle-crash", 1, Harness::Echo, Boot::Works);
    old.idle_seconds = NonZeroU32::new(900).expect("fifteen minutes");
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle(SETTLE).await;
    assert_eq!(old.settle(Duration::from_mins(10)).await, Vec::<String>::new());
    old.snapshot("session-1");
    assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);
    old.settle(SETTLE).await;
    let mut standing = old.standing();
    old.keep_guest(&mut standing.boxes[0], 40);
    let mut new = old.crashed(standing, false);
    drop(old);
    assert_eq!(new.settle(Duration::from_mins(4)).await, Vec::<String>::new());
    assert_eq!(
        new.settle(Duration::from_mins(2)).await,
        ["box gone session-1 box-session-1"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_box_handed_over_while_idle_is_stopped_when_the_idle_time_left_runs_out() {
    let mut old = host("idle-handover", 1, Harness::Echo, Boot::Works);
    old.idle_seconds = NonZeroU32::new(900).expect("fifteen minutes");
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle(SETTLE).await;
    old.snapshot("session-1");
    assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);
    assert_eq!(old.settle(Duration::from_mins(10)).await, Vec::<String>::new());
    let mut new = old.hand_over().await;
    assert_eq!(new.settle(Duration::from_mins(4)).await, Vec::<String>::new());
    assert_eq!(
        new.settle(Duration::from_mins(2)).await,
        ["box gone session-1 box-session-1"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_warm_box_with_a_maximum_suspends_at_that_limit_and_not_before() {
    let mut host = host("idle-warm-maximum", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
    let mut turn = host.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    turn.max_idle_seconds = NonZeroU32::new(600);
    host.send(Command::Turn(Box::new(turn)));
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();

    assert_eq!(host.settle(Duration::from_secs(599)).await, Vec::<String>::new());
    let seen = host.settle(Duration::from_secs(2)).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );
    assert_eq!(host.log(), ["stop session-1"]);
    assert!(overlay.exists());
}

#[tokio::test(start_paused = true)]
async fn a_warm_box_whose_snapshot_is_accepted_after_its_maximum_suspends_on_the_acceptance() {
    let mut host = host("idle-warm-late-acceptance", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    host.accepting.store(false, Ordering::SeqCst);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
    let mut turn = host.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    turn.max_idle_seconds = NonZeroU32::new(600);
    host.send(Command::Turn(Box::new(turn)));
    host.settle(SETTLE).await;
    let snapshot = host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();

    assert_eq!(host.settle(Duration::from_secs(601)).await, Vec::<String>::new());
    assert!(host.standing().boxes[0].dirty);
    host.commands
        .send(Input::SnapshotAccepted(snapshot.snapshot_id))
        .expect("accept the snapshot");
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );
    assert_eq!(host.log(), ["stop session-1"]);
    assert!(overlay.exists());
}

#[tokio::test(start_paused = true)]
async fn a_warm_box_with_a_maximum_below_channel_52_answers_box_gone_at_that_limit() {
    let mut host = host("idle-warm-maximum-51", 1, Harness::Echo, Boot::Works);
    host.welcome(51);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
    let mut turn = host.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    turn.max_idle_seconds = NonZeroU32::new(600);
    host.send(Command::Turn(Box::new(turn)));
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.log();

    assert_eq!(host.settle(Duration::from_secs(599)).await, Vec::<String>::new());
    assert_eq!(
        host.settle(Duration::from_secs(2)).await,
        ["box gone session-1 box-session-1"]
    );
    assert_eq!(host.log(), ["stop session-1"]);
    assert!(!overlay.exists());
}

#[tokio::test(start_paused = true)]
async fn an_auto_box_suspends_at_the_shorter_of_its_offer_and_maximum() {
    for (name, maximum, limit) in [
        ("idle-auto-shorter-maximum", 300, 300),
        ("idle-auto-shorter-offer", 1200, 900),
    ] {
        let mut host = host(name, 1, Harness::Echo, Boot::Works);
        host.welcome(52);
        let overlay = host.overlay("session-1");
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
        let mut turn = host.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
        turn.max_idle_seconds = NonZeroU32::new(maximum);
        host.send(Command::Turn(Box::new(turn)));
        host.settle(SETTLE).await;
        host.snapshot("session-1");
        assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
        host.log();

        assert_eq!(
            host.settle(Duration::from_secs(limit - 1)).await,
            Vec::<String>::new(),
            "{name}"
        );
        let seen = host.settle(Duration::from_secs(2)).await;
        assert!(
            matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
            "{name}: {seen:?}"
        );
        assert_eq!(host.log(), ["stop session-1"], "{name}");
        assert!(overlay.exists(), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn offers_without_a_maximum_keep_the_existing_warm_and_auto_idle_timers() {
    let mut warm = host("idle-warm-no-maximum", 1, Harness::Echo, Boot::Works);
    warm.welcome(52);
    let mut turn = warm.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    warm.send(Command::Turn(Box::new(turn)));
    warm.settle(SETTLE).await;
    warm.snapshot("session-1");
    assert_eq!(warm.settle_until("snapshot done").await, ["snapshot done"]);
    warm.log();
    assert_eq!(warm.settle(Duration::from_hours(24)).await, Vec::<String>::new());
    assert_eq!(warm.log(), Vec::<String>::new());
    assert_eq!(warm.standing().boxes.len(), 1);

    let mut auto = host("idle-auto-no-maximum", 1, Harness::Echo, Boot::Works);
    auto.welcome(52);
    let overlay = auto.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
    auto.turn("turn-1", "session-1", "one", Vec::new());
    auto.settle(SETTLE).await;
    auto.snapshot("session-1");
    assert_eq!(auto.settle_until("snapshot done").await, ["snapshot done"]);
    auto.log();
    assert_eq!(auto.settle(Duration::from_secs(899)).await, Vec::<String>::new());
    let seen = auto.settle(Duration::from_secs(2)).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn capped_auto_and_warm_boxes_suspend_when_their_handed_over_idle_time_runs_out() {
    for (name, retention, maximum, remaining) in [
        ("idle-handover-capped-auto", BoxRetention::Auto, 300, 200u32),
        ("idle-handover-warm", BoxRetention::Warm, 600, 500u32),
    ] {
        let mut old = host(name, 1, Harness::Echo, Boot::Works);
        old.welcome(52);
        let overlay = old.overlay("session-1");
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
        let mut turn = old.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
        turn.box_retention = retention;
        turn.max_idle_seconds = NonZeroU32::new(maximum);
        old.send(Command::Turn(Box::new(turn)));
        old.settle(SETTLE).await;
        old.snapshot("session-1");
        assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);
        assert_eq!(old.settle(Duration::from_secs(100)).await, Vec::<String>::new());

        let handover = old.ask_handover().await.expect("the boxes are handed over");
        assert_eq!(handover.boxes[0].max_idle_seconds.map(NonZeroU32::get), Some(maximum));
        assert!(
            handover.boxes[0].idle_milliseconds <= i64::from(remaining) * 1000
                && handover.boxes[0].idle_milliseconds > i64::from(remaining - 1) * 1000,
            "{name}: {} ms left",
            handover.boxes[0].idle_milliseconds
        );
        let mut new = old.successor(&handover);
        new.log();
        assert_eq!(
            new.settle(Duration::from_secs(u64::from(remaining - 1))).await,
            Vec::<String>::new(),
            "{name}"
        );
        let seen = new.settle(Duration::from_secs(2)).await;
        assert!(
            matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
            "{name}: {seen:?}"
        );
        assert!(overlay.exists(), "{name}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_warm_box_handed_over_mid_turn_gets_its_full_maximum_after_that_turn_ends() {
    let mut old = host("idle-handover-warm-turn", 1, Harness::Gated, Boot::Works);
    old.welcome(52);
    let overlay = old.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
    let mut turn = old.box_turn("turn-1", "session-1", "one\ntwo", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    turn.max_idle_seconds = NonZeroU32::new(600);
    old.send(Command::Turn(Box::new(turn)));
    assert_eq!(old.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);

    let handover = old.ask_handover().await.expect("the turn is parked and handed over");
    assert!(matches!(&handover.boxes[0].state, SupervisorHandoverBoxState::Turn(_)));
    assert_eq!(handover.boxes[0].max_idle_seconds.map(NonZeroU32::get), Some(600));
    assert_eq!(handover.boxes[0].idle_milliseconds, 600_000);
    let mut new = old.successor(&handover);
    new.line_gate().add_permits(1);
    assert_eq!(new.settle_until("complete 2").await, ["line 2 two", "complete 2"]);
    new.snapshot("session-1");
    assert_eq!(new.settle_until("snapshot done").await, ["snapshot done"]);
    new.log();

    assert_eq!(new.settle(Duration::from_secs(599)).await, Vec::<String>::new());
    let seen = new.settle(Duration::from_secs(2)).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );
    assert!(overlay.exists());
}

#[tokio::test(start_paused = true)]
async fn a_capped_warm_box_handed_over_with_no_idle_time_left_suspends_only_after_the_welcome() {
    let mut old = host("idle-handover-expired-late-welcome", 1, Harness::Echo, Boot::Works);
    old.welcome(52);
    let overlay = old.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
    let mut turn = old.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    turn.max_idle_seconds = NonZeroU32::new(600);
    old.send(Command::Turn(Box::new(turn)));
    old.settle(SETTLE).await;
    old.snapshot("session-1");
    assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);

    let mut handover = old.ask_handover().await.expect("the box is handed over");
    handover.boxes[0].idle_milliseconds = 0;
    let mut new = old.successor_welcomed(&handover, None);
    new.log();
    assert_eq!(new.settle(SETTLE).await, Vec::<String>::new());
    assert_eq!(new.log(), Vec::<String>::new());
    assert!(overlay.exists());

    new.welcome(52);
    let seen = new.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );
    assert_eq!(new.log(), ["stop session-1"]);
    assert!(overlay.exists());
}

#[tokio::test(start_paused = true)]
async fn a_withdrawn_turn_leaves_a_warm_box_on_its_existing_idle_policy() {
    let mut host = host("idle-warm-withdrawn-maximum", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    let mut turn = host.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    host.send(Command::Turn(Box::new(turn)));
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);

    let mut withdrawn = host.box_turn("withdrawn-2", "session-1", "two", Vec::new(), 300);
    withdrawn.box_retention = BoxRetention::Warm;
    withdrawn.max_idle_seconds = NonZeroU32::new(600);
    host.send(Command::Turn(Box::new(withdrawn)));
    assert_eq!(host.settle(SETTLE).await, ["claim withdrawn-2"]);
    host.log();

    assert_eq!(host.settle(Duration::from_mins(10)).await, Vec::<String>::new());
    assert_eq!(host.log(), Vec::<String>::new());
    assert_eq!(host.standing().boxes[0].max_idle_seconds, None);
}

#[tokio::test(start_paused = true)]
async fn a_withdrawn_turn_keeps_the_deadline_of_a_capped_warm_box() {
    let mut host = host("idle-warm-withdrawn-deadline", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
    let mut turn = host.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    turn.max_idle_seconds = NonZeroU32::new(600);
    host.send(Command::Turn(Box::new(turn)));
    host.settle(SETTLE).await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    assert_eq!(host.settle(Duration::from_secs(590)).await, Vec::<String>::new());

    let mut withdrawn = host.box_turn("withdrawn-2", "session-1", "two", Vec::new(), 300);
    withdrawn.box_retention = BoxRetention::Warm;
    host.send(Command::Turn(Box::new(withdrawn)));
    assert_eq!(host.settle(SETTLE).await, ["claim withdrawn-2"]);
    host.log();
    let left = host.standing().boxes[0].idle_milliseconds;
    assert!((9_000..=10_000).contains(&left), "{left} ms left");

    assert_eq!(host.settle(Duration::from_secs(9)).await, Vec::<String>::new());
    let seen = host.settle(Duration::from_secs(2)).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );
    assert_eq!(host.log(), ["stop session-1"]);
}

#[tokio::test(start_paused = true)]
async fn an_accepted_turn_records_its_idle_policy_for_a_restart_before_it_runs() {
    let mut host = host("idle-warm-accepted-record", 1, Harness::Gated, Boot::Works);
    host.welcome(52);
    let mut turn = host.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    turn.max_idle_seconds = NonZeroU32::new(600);
    host.send(Command::Turn(Box::new(turn)));
    assert_eq!(
        host.settle_until("complete 1").await,
        ["claim turn-1", "line 1 one", "complete 1"]
    );
    assert_eq!(
        host.standing().boxes[0].max_idle_seconds.map(NonZeroU32::get),
        Some(600)
    );

    let mut turn = host.box_turn("turn-2", "session-1", "two\nthree", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    host.send(Command::Turn(Box::new(turn)));
    assert_eq!(host.settle_until("line 1 two").await, ["claim turn-2", "line 1 two"]);
    let record = &host.standing().boxes[0];
    assert!(matches!(record.state, SupervisorHandoverBoxState::Turn(_)));
    assert_eq!(record.max_idle_seconds, None);
}

#[tokio::test(start_paused = true)]
async fn a_handed_over_warm_box_without_a_maximum_stays_paused_after_a_day() {
    let mut old = host("idle-handover-warm-no-maximum", 1, Harness::Echo, Boot::Works);
    old.welcome(52);
    let mut turn = old.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
    turn.box_retention = BoxRetention::Warm;
    old.send(Command::Turn(Box::new(turn)));
    old.settle(SETTLE).await;
    old.snapshot("session-1");
    assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);

    let handover = old.ask_handover().await.expect("the box is handed over");
    assert_eq!(handover.boxes[0].max_idle_seconds, None);
    let record = serde_json::to_value(&handover.boxes[0]).expect("the handover box is JSON");
    assert!(record.get("maxIdleSeconds").is_none());
    let mut new = old.successor(&handover);
    new.log();
    assert_eq!(new.settle(Duration::from_hours(24)).await, Vec::<String>::new());
    assert_eq!(new.log(), Vec::<String>::new());
    assert_eq!(new.standing().boxes.len(), 1);
}

#[tokio::test]
async fn a_teardown_after_the_snapshot_stops_a_clean_box_and_the_next_turn_boots_cold() {
    let mut host = host("teardown-clean", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    let first = host.snapshot("session-1");
    host.teardown("session-1");
    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        ["snapshot done", "box gone session-1 box-session-1"]
    );
    assert_eq!(
        host.log(),
        [
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1",
            "stop session-1"
        ]
    );
    assert!(!host.vmm.session_dir("session-1").exists());
    std::fs::create_dir_all(host.vmm.session_dir("session-1")).expect("a disk a lost box left");

    host.teardown("session-1");
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-session-1"]);
    assert_eq!(host.log(), Vec::<String>::new());
    assert!(!host.vmm.session_dir("session-1").exists());

    host.turn("turn-2", "session-1", "two", vec![first]);
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    assert_eq!(
        host.log(),
        [
            "restore session-1 root/turn-1",
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_cancelled_turn_ends_in_the_guest_with_its_credential_file_and_the_plain_stop_frees_the_box() {
    let mut host = host("cancel-turn", 1, Harness::StallsAfterFirstLine, Boot::Works);
    host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(host.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    host.cancel("turn-1");
    let failed = format!(
        "failed {}: the host cancelled the turn The box's console printed nothing during the turn. with credential file refreshed",
        TurnFailureReason::Cancelled
    );
    assert_eq!(host.settle_until(&failed).await, [failed]);
    host.snapshot("session-1");
    host.teardown("session-1");
    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        ["snapshot done", "box gone session-1 box-session-1"]
    );
    assert_eq!(
        host.log(),
        [
            "boot session-1 on tumpel0",
            "cancel turn-1",
            "reconnect session-1",
            "pause session-1",
            "stop session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_cancel_an_older_guest_never_answers_ends_the_turn_by_closing_the_guest_connection() {
    let mut host = host("cancel-old-guest", 1, Harness::Silent, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    assert_eq!(host.settle_until("claim turn-1").await, ["claim turn-1"]);
    host.cancel("turn-1");
    let failed = format!(
        "failed {}: the guest did not end cancelled turn turn-1 within 10 s, so the host closed its connection, which stops the harness. The box's console printed nothing during the turn.",
        TurnFailureReason::Cancelled
    );
    assert_eq!(host.settle_until(&failed).await, [failed]);
    assert_eq!(
        host.log(),
        [
            "boot session-1 on tumpel0",
            "cancel turn-1",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn an_evicted_turn_ends_host_degraded_at_once_and_sends_the_guest_no_cancel() {
    let mut host = host("evict-turn", 1, Harness::StallsAfterFirstLine, Boot::Works);
    host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(host.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    host.cancels.evict(
        "turn-1".try_into().expect("turn id"),
        "memory PSI full avg10 at 12".to_string(),
    );
    host.cancel("turn-1");
    let failed = format!(
        "failed {}: this host deteriorated (memory PSI full avg10 at 12), so it stopped turn turn-1 and its box; the work since the turn started is lost, so send the turn again. The box's console printed nothing during the turn.",
        TurnFailureReason::HostDegraded
    );
    assert_eq!(host.settle_until(&failed).await, [failed]);
    assert_eq!(
        host.log(),
        ["boot session-1 on tumpel0", "reconnect session-1", "pause session-1"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_handover_started_after_an_eviction_finds_the_turn_ended_and_not_parked() {
    let mut old = host("evict-handover", 1, Harness::StallsAfterFirstLine, Boot::Works);
    old.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(old.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    old.cancels.evict(
        "turn-1".try_into().expect("turn id"),
        "free disk at 3% of the disk".to_string(),
    );
    let handover = old.ask_handover();
    let failed = format!(
        "failed {}: this host deteriorated (free disk at 3% of the disk), so it stopped turn turn-1 and its box; the work since the turn started is lost, so send the turn again. The box's console printed nothing during the turn.",
        TurnFailureReason::HostDegraded
    );
    assert_eq!(old.settle_until(&failed).await, [failed]);
    let handover = handover.await.expect("the boxes are handed over");
    assert!(
        matches!(handover.boxes[0].state, SupervisorHandoverBoxState::Warm(_)),
        "{:?}",
        handover.boxes[0].state
    );
}

#[tokio::test(start_paused = true)]
async fn a_cancel_that_crosses_a_handover_reaches_the_guest_through_the_successor() {
    let mut old = host("cancel-handover", 1, Harness::StallsAfterFirstLine, Boot::Works);
    old.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(old.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    let handover = old.ask_handover();
    old.cancel("turn-1");
    let handover = handover.await.expect("the boxes are handed over");
    let SupervisorHandoverBoxState::Turn(turn) = &handover.boxes[0].state else {
        panic!("the running turn is handed over");
    };
    assert_eq!(turn.cancelled, Some(true));
    let mut new = old.successor(&handover);
    let failed = format!(
        "failed {}: the host cancelled the turn The box's console printed nothing during the turn. with credential file refreshed",
        TurnFailureReason::Cancelled
    );
    assert_eq!(new.settle_until(&failed).await, [failed]);
}

#[tokio::test]
async fn a_teardown_of_a_box_with_an_unsnapshotted_turn_fails_box_dirty_and_keeps_the_box() {
    let mut host = host("teardown-dirty", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.log();
    host.teardown("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        seen.len() == 1
            && seen[0].starts_with(&format!(
                "teardown failed {}",
                ChannelBoxTeardownFailureReason::BoxDirty
            ))
            && seen[0].contains("session-1"),
        "{seen:?}"
    );
    assert_eq!(host.log(), Vec::<String>::new());

    host.turn("turn-2", "session-1", "two", Vec::new());
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
    assert_eq!(
        host.log(),
        ["resume session-1", "reconnect session-1", "pause session-1"]
    );
}

#[tokio::test]
async fn a_teardown_after_a_failed_turn_fails_box_dirty_and_keeps_the_box() {
    let mut host = host("failed-dirty", 1, Harness::Echo, Boot::Works);
    let prompt = "{\"type\":\"result\",\"is_error\":true,\"result\":\"API Error: 500\"}";
    host.turn_speaking(&GuestHarnessProtocol::ClaudeStreamJson, "turn-1", "session-1", prompt);
    let seen = host.settle(SETTLE).await;
    assert!(
        seen.last()
            .is_some_and(|last| last.starts_with(&format!("failed {}", TurnFailureReason::HarnessReportedError))),
        "{seen:?}"
    );
    host.log();
    host.teardown("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        seen.len() == 1
            && seen[0].starts_with(&format!(
                "teardown failed {}",
                ChannelBoxTeardownFailureReason::BoxDirty
            )),
        "{seen:?}"
    );
    assert_eq!(host.log(), Vec::<String>::new());
}

#[tokio::test]
async fn a_turn_for_another_box_of_the_session_stops_the_warm_box_and_boots_fresh() {
    let mut host = host("moved-back", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.log();
    host.turn_in_box("turn-2", "session-1", "box-session-1-again", "two");
    let replaced = host.settle(SETTLE).await;
    assert!(
        matches!(
            replaced.as_slice(),
            [gone, failed]
                if gone == "box gone session-1 box-session-1"
                    && failed.starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))
        ),
        "the replaced box reports its end and the offer gets a capacity refusal: {replaced:?}"
    );
    host.turn_in_box("turn-2", "session-1", "box-session-1-again", "two");
    assert_eq!(
        host.settle(SETTLE).await,
        ["claim turn-2", "line 1 two", "complete 1"],
        "the offered turn boots once its TAP is free"
    );
    assert_eq!(
        host.log(),
        [
            "stop session-1",
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1"
        ]
    );
}

#[tokio::test]
async fn a_discard_drops_a_box_with_an_unsnapshotted_turn_and_answers_box_gone() {
    let mut host = host("discard-dirty", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.log();
    host.discard("session-1");
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-session-1"]);
    assert_eq!(host.log(), ["stop session-1"]);
}

const IMAGE_FETCH: Duration = Duration::from_millis(1200);

fn fetching_host(name: &str, store: &MemoryStore) -> Host {
    let mut store = store.clone();
    store.3 = IMAGE_FETCH;
    host_on(name, store, 1, Harness::Echo, Boot::Works, settings(), 120)
}

#[tokio::test(start_paused = true)]
async fn a_cold_turn_downloads_its_snapshot_before_a_fetch_that_outlasts_the_snapshot_urls() {
    let mut first = host("fetch-first", 1, Harness::Echo, Boot::Works);
    first.turn("turn-1", "session-1", "one", Vec::new());
    first.settle(SETTLE).await;
    let mut snapshot = first.snapshot("session-1");
    assert_eq!(first.settle_until("snapshot done").await, ["snapshot done"]);
    snapshot.download_expires_at = in_seconds(1);

    let mut second = fetching_host("fetch-second", &first.store);
    let order = second.turn_fetching("turn-2", vec![snapshot], 300);
    let digest = order.download.image_digest.as_str().to_string();
    assert_eq!(
        second.settle(IMAGE_FETCH + SETTLE * 4).await,
        [
            "claim turn-2".to_string(),
            format!("fetching {digest}"),
            "line 1 two".to_string(),
            "complete 1".to_string()
        ]
    );
    assert_eq!(
        second.log(),
        [
            "restore session-1 root/turn-1",
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1"
        ]
    );
    assert!(second.images.join(format!("{digest}.ext4")).exists());
}

#[tokio::test]
async fn a_dispatch_credential_that_expires_during_the_fetch_fails_the_turn_before_the_box_boots() {
    let store = MemoryStore::default();
    let mut host = fetching_host("fetch-expired", &store);
    host.turn_fetching("turn-1", Vec::new(), 1);
    let seen = host.settle(IMAGE_FETCH + SETTLE * 4).await;
    assert!(
        seen.len() == 3
            && seen[0] == "claim turn-1"
            && seen[2].starts_with(&format!("failed {}", TurnFailureReason::DispatchCredentialExpired))
            && seen[2].contains("after its guest image was fetched"),
        "{seen:?}"
    );
    assert_eq!(host.log(), Vec::<String>::new());
}

#[test]
fn the_restore_budget_grows_from_the_boot_budget_by_started_32_mib_and_started_2000_entries() {
    let boot = Duration::from_secs(30);
    let mib = 1024 * 1024;
    assert_eq!(restore_budget(boot, 0, 0), boot);
    assert_eq!(restore_budget(boot, 1, 0), Duration::from_secs(31));
    assert_eq!(restore_budget(boot, 32 * mib, 0), Duration::from_secs(31));
    assert_eq!(restore_budget(boot, 32 * mib + 1, 0), Duration::from_secs(32));
    assert_eq!(restore_budget(boot, 0, 1), Duration::from_secs(31));
    assert_eq!(restore_budget(boot, 0, 2_001), Duration::from_secs(32));
    assert_eq!(
        restore_budget(boot, 8 * 1024 * mib, 400_000),
        Duration::from_secs(30 + 256 + 200)
    );
}

async fn restoring(name: &str, settings: Settings) -> (Host, ChannelSnapshotDownload) {
    let mut first = host(&format!("{name}-first"), 1, Harness::Echo, Boot::Works);
    first.turn("turn-1", "session-1", "one", Vec::new());
    first.settle(SETTLE).await;
    let snapshot = first.snapshot("session-1");
    assert_eq!(first.settle_until("snapshot done").await, ["snapshot done"]);
    let mut second = host_on(name, first.store.clone(), 1, Harness::Echo, Boot::Works, settings, 120);
    second.seq = first.seq;
    (second, snapshot)
}

#[test]
fn a_snapshot_larger_than_the_box_disk_names_both_sizes_and_the_persona_setting() {
    let file = Stored {
        entry: Entry {
            kind: Kind::File { size: 2 * 1024 * 1024 },
            mode: 0o644,
            uid: 0,
            gid: 0,
            mtime: 1,
            mtime_nanos: 0,
        },
        chunks: Vec::new(),
    };
    let manifest = BTreeMap::from([(b"root/target".to_vec(), file)]);
    assert_eq!(
        super::restore_size("snapshot 1", &Layout::Files(manifest), 1024 * 1024),
        Err("snapshot 1 holds 2097152 bytes, more than the 1048576 bytes of the box's disk; raise the persona's boxDiskMib or start a new session".to_string())
    );
}

#[test]
fn a_snapshot_of_small_chunks_reserves_whole_blocks_for_its_cache_files_and_packs() {
    let cache_files = 1_000 * 4096;
    let packs = (1_000u64 * 2048).div_ceil(4096) * 4096;
    let charged = super::staging_bytes(std::iter::repeat_n(2048, 1_000), 16 + 76 * 1_000);
    assert!(charged >= cache_files + packs, "{charged}");
}

#[tokio::test(start_paused = true)]
async fn a_snapshot_stages_only_what_its_base_lacks_and_never_below_the_host_disk_floor() {
    let mut host = host("snapshot-floor", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    drive(&host)
        .values_mut()
        .next()
        .expect("the box's drive")
        .insert(b"root/big".to_vec(), file(noise(40 * 1024 * 1024, 3)));
    let floor = 10_000 + crate::pool::reserve_mib(BOX.disk_mib);

    *host.vmm.free_disk.lock().expect("free disk") = Ok(floor + 50);
    host.snapshot("session-1");
    let refused = host.settle(SETTLE).await;
    assert!(
        refused[0].starts_with("snapshot failed UpperDirectoryUnreadable: caching and packing the snapshot's ")
            && refused[0].contains(&format!("the host has {} MiB free, keeps 10000 MiB free", floor + 50)),
        "{refused:?}"
    );
    assert_eq!(pack_uploads(&host.store.uploads()), 0);

    *host.vmm.free_disk.lock().expect("free disk") = Ok(floor + 100);
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);

    host.turn("turn-2", "session-1", "two", Vec::new());
    host.settle_until("complete 1").await;
    *host.vmm.free_disk.lock().expect("free disk") = Ok(floor + 20);
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);

    *host.vmm.free_disk.lock().expect("free disk") = Ok(floor);
    host.snapshot("session-1");
    let unchanged = host.settle(SETTLE).await;
    assert!(
        unchanged.len() == 1 && unchanged[0].contains("caching and packing the snapshot's 0 new bytes"),
        "{unchanged:?}"
    );
}

#[tokio::test]
async fn a_snapshot_cancelled_while_opening_the_upper_holds_its_disk_charge_until_its_worker_stops() {
    let mut host = host("snapshot-cancel-upper", 2, Harness::Echo, Boot::Works);
    for (turn, session) in [("turn-1", "session-1"), ("turn-2", "session-2")] {
        host.turn(turn, session, "one", Vec::new());
        host.settle_until("complete 1").await;
    }
    for (seed, files) in (3..).zip(drive(&host).values_mut()) {
        files.insert(b"root/big".to_vec(), file(noise(8 * 1024 * 1024, seed)));
    }
    let floor = 10_000 + 2 * crate::pool::reserve_mib(BOX.disk_mib);
    *host.vmm.free_disk.lock().expect("free disk") = Ok(floor + 25);
    let (entered, mut opened) = unbounded_channel();
    let (release, released) = std::sync::mpsc::channel();
    *host.vmm.upper_gate.lock().expect("upper gate") = Some(UpperGate {
        skip: 1,
        entered,
        release: released,
    });

    let cancelled = host.snapshot("session-1");
    opened.recv().await.expect("the second read opens the upper");
    host.cancels.cancel(cancelled.snapshot_id.clone());
    host.snapshot("session-2");
    let refused = host.settle_until_starts("snapshot failed").await;
    assert!(
        refused.len() == 1 && refused[0].contains(&format!("the host has {} MiB free", floor + 25)),
        "{refused:?}"
    );

    release.send(()).expect("the worker waits");
    let scratch = host.vmm.session_dir("session-1").join("snapshot-00000001");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while scratch.exists() {
        if tokio::time::Instant::now() >= deadline {
            let left: Vec<_> = std::fs::read_dir(&scratch)
                .expect("the scratch directory lists")
                .flatten()
                .map(|entry| entry.file_name())
                .collect();
            panic!("{} is still there after 5 s, holding {left:?}", scratch.display());
        }
        host.settle(SETTLE).await;
    }
    host.snapshot("session-2");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
}

#[tokio::test(start_paused = true)]
async fn a_claim_whose_host_disk_read_fails_fails_with_the_read_error_not_pool_exhausted() {
    let mut host = host("claim-unread", 3, Harness::Echo, Boot::Works);
    *host.vmm.free_disk.lock().expect("free disk") =
        Err("statvfs on the data directory failed: Input/output error".to_string());
    host.turn("turn-1", "session-1", "one", Vec::new());
    assert_eq!(
        host.settle(SETTLE).await,
        [format!(
            "failed {}: reading the disk this host has free failed: statvfs on the data directory failed: Input/output error; check the disk under the supervisor's data directory",
            TurnFailureReason::BoxBootFailed
        )]
    );
    assert!(host.log().is_empty(), "a box without a disk reading never boots");
    *host.vmm.free_disk.lock().expect("free disk") = Ok(1 << 30);
    host.turn("turn-2", "session-1", "two", Vec::new());
    assert_eq!(host.settle(SETTLE).await, ["claim turn-2", "line 1 two", "complete 1"]);
}

#[tokio::test(start_paused = true)]
async fn a_box_whose_disk_does_not_fit_the_host_is_refused_until_a_teardown_frees_disk() {
    let mut host = host("disk", 3, Harness::Echo, Boot::Works);
    *host.vmm.free_disk.lock().expect("free disk") = Ok(38_000);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.turn("turn-2", "session-2", "two", Vec::new());
    host.settle(SETTLE).await;
    host.log();
    host.turn("turn-3", "session-3", "three", Vec::new());
    let refused = host.settle(SETTLE).await;
    assert!(
        refused.len() == 1
            && refused[0].starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))
            && refused[0].contains(
                "this host has 38000 MiB of free disk and keeps 18192 MiB of it free; its 2 boxes keep 16384 MiB to grow into, so the 8192 MiB a box disk of 32768 MiB keeps does not fit"
            ),
        "{refused:?}"
    );
    assert!(host.log().is_empty(), "a refused box never boots");
    let held = host.holdings.borrow().clone();
    assert_eq!(
        (held.disk_reserved_mib, held.memory_budget_mib, held.memory_held_mib),
        (16_384, 3 * 4096, 2 * u64::from(BOX.memory_mib.get()))
    );
    host.snapshot("session-1");
    host.settle(SETTLE).await;
    let held = host.holdings.borrow().clone();
    let mut drives = held.drives.clone();
    drives.sort();
    assert_eq!(
        (drives, held.disk_reserved_mib),
        (vec!["session-1".to_string(), "session-2".to_string()], 16_384),
        "a clean paused box still holds its disk"
    );
    host.teardown("session-1");
    host.settle(SETTLE).await;
    host.log();
    host.turn("turn-4", "session-3", "four", Vec::new());
    assert_eq!(host.settle(SETTLE).await, ["claim turn-4", "line 1 four", "complete 1"]);
    assert_eq!(
        host.log(),
        ["boot session-3 on tumpel0", "reconnect session-3", "pause session-3"]
    );
}

const O_NONBLOCK: i32 = 0o4000;

fn stuck_archive(name: &str) -> PathBuf {
    let session = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/lifecycle-tests")
        .join(name)
        .join("sessions/session-1");
    std::fs::create_dir_all(&session).expect("session staging");
    let archive = session.join("restore.tar");
    let made = std::process::Command::new("mkfifo")
        .arg(&archive)
        .status()
        .expect("mkfifo");
    assert!(made.success(), "mkfifo {}", archive.display());
    let held = session.with_file_name("restore.fifo");
    std::fs::hard_link(&archive, &held).expect("a second name for the fifo outlives the box disk");
    held
}

fn release(archive: &Path) {
    use std::os::unix::fs::OpenOptionsExt;
    drop(
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(O_NONBLOCK)
            .open(archive)
            .expect("releasing the stuck writer"),
    );
}

#[tokio::test]
async fn a_restore_without_host_disk_for_its_staging_fails_box_disk_full_and_releases_its_charge() {
    let mut first = host("restore-disk-first", 1, Harness::Echo, Boot::Works);
    first.turn("turn-1", "session-1", "one", Vec::new());
    first.settle(SETTLE).await;
    let snapshot = first.snapshot("session-1");
    assert_eq!(first.settle_until("snapshot done").await, ["snapshot done"]);
    let hold = Arc::new((Notify::new(), Notify::new()));
    let mut store = first.store.clone();
    store.5 = Some((snapshot.download_url.to_string(), Arc::clone(&hold)));
    let mut host = host_on("restore-disk", store, 1, Harness::Echo, Boot::Works, settings(), 120);
    host.seq = first.seq;
    let mut turn = host.box_turn("turn-2", "session-1", "two", vec![snapshot.clone()], 300);
    turn.box_disk_mib = Some(1);
    host.send(Command::Turn(Box::new(turn)));
    tokio::time::timeout(Duration::from_secs(5), hold.0.notified())
        .await
        .expect("the restore downloads its root");
    *host.vmm.free_disk.lock().expect("free disk") = Ok(10_001);
    hold.1.notify_one();
    let refused = host.settle(Duration::from_secs(2)).await;
    assert!(
        refused.iter().any(|line| line.starts_with(&format!("failed {}", TurnFailureReason::BoxDiskFull))
            && line.contains("staging it needs 1 MiB of host disk beyond the box's reserve, but the host has 10001 MiB free, keeps 10000 MiB free, its boxes keep 1 MiB to grow into and other restores hold 0 MiB")),
        "{refused:?}"
    );
    *host.vmm.free_disk.lock().expect("free disk") = Ok(1 << 30);
    let mut again = host.box_turn("turn-3", "session-1", "three", vec![snapshot], 300);
    again.box_disk_mib = Some(1);
    host.send(Command::Turn(Box::new(again)));
    tokio::time::timeout(Duration::from_secs(5), hold.0.notified())
        .await
        .expect("the restore downloads its root");
    *host.vmm.free_disk.lock().expect("free disk") = Ok(10_002);
    hold.1.notify_one();
    let restored = host.settle_until("complete 1").await;
    assert!(!restored.iter().any(|line| line.starts_with("failed")), "{restored:?}");
}

#[tokio::test]
async fn a_prebuild_layer_reclaims_an_unused_layer_for_the_last_mib_but_never_one_a_box_links() {
    let above_the_pool_floor = Settings {
        layer_cache_mib: NonZeroU32::new(8193).expect("a positive limit"),
        ..settings()
    };
    let mut host = host_with(
        "prebuild-disk",
        1,
        Harness::Echo,
        Boot::Works,
        above_the_pool_floor,
        120,
    );
    let cache = host.vmm.staging.join("prebuild-layers");
    std::fs::create_dir_all(&cache).expect("the prebuild cache");
    let older = cache.join(format!("{}.squashfs", "a".repeat(64)));
    std::fs::write(&older, vec![1u8; 8 * 1024 * 1024]).expect("an older layer");
    let other_box = staging("prebuild-disk-box");
    std::fs::create_dir_all(&other_box).expect("another box's directory");
    let linked = other_box.join(PREBUILD_LAYER);
    std::fs::hard_link(&older, &linked).expect("a box links the older layer");
    *host.vmm.bounded_disk_mib.lock().expect("bounded disk") = Some(16_393);
    let layer = b"installed dependencies".to_vec();
    let digest = crate::snapshot::hex(ring::digest::digest(&ring::digest::SHA256, &layer).as_ref());
    let url = "https://r2.example.test/prebuild/layer";
    host.store
        .0
        .lock()
        .expect("store")
        .insert(url.to_string(), layer.clone());
    let offered = |host: &Host, turn_id: &str| {
        let mut turn = host.box_turn(turn_id, "session-1", "one", Vec::new(), 300);
        turn.box_disk_mib = Some(1);
        turn.prebuild_layers = vec![serde_json::from_value(json!({
            "snapshotId": "prebuild-1",
            "snapshotSeq": 1,
            "storageKey": "prebuild/layer",
            "downloadUrl": url,
            "downloadExpiresAt": in_seconds(300).to_rfc3339(),
            "digest": digest
        }))
        .expect("a prebuild layer")];
        Command::Turn(Box::new(turn))
    };

    host.send(offered(&host, "turn-1"));
    let refused = host.settle(Duration::from_secs(1)).await;
    assert!(
        refused.iter().any(
            |line| line.starts_with(&format!("failed {}", TurnFailureReason::BoxDiskFull))
                && line.contains("the host has 16385 MiB free, keeps 8192 MiB free, its boxes keep 1 MiB to grow into and other restores hold 0 MiB")
        ),
        "{refused:?}"
    );
    assert!(older.exists(), "a layer a box links stays");

    std::fs::remove_file(&linked).expect("the box goes");
    host.send(offered(&host, "turn-2"));
    let ran = host.settle_until("complete 1").await;
    assert!(!ran.iter().any(|line| line.starts_with("failed")), "{ran:?}");
    assert!(!older.exists(), "the unused layer makes room");
    let attached = host.overlay("session-1").with_file_name(PREBUILD_LAYER);
    assert_eq!(std::fs::read(attached).expect("the attached layer"), layer);
}

#[tokio::test]
async fn a_restore_whose_host_disk_read_fails_fails_with_the_read_error_not_box_disk_full() {
    let mut first = host("restore-unread-first", 1, Harness::Echo, Boot::Works);
    first.turn("turn-1", "session-1", "one", Vec::new());
    first.settle(SETTLE).await;
    let snapshot = first.snapshot("session-1");
    assert_eq!(first.settle_until("snapshot done").await, ["snapshot done"]);
    let hold = Arc::new((Notify::new(), Notify::new()));
    let mut store = first.store.clone();
    store.5 = Some((snapshot.download_url.to_string(), Arc::clone(&hold)));
    let mut host = host_on("restore-unread", store, 1, Harness::Echo, Boot::Works, settings(), 120);
    host.seq = first.seq;
    host.send(Command::Turn(Box::new(host.box_turn(
        "turn-2",
        "session-1",
        "two",
        vec![snapshot],
        300,
    ))));
    tokio::time::timeout(Duration::from_secs(5), hold.0.notified())
        .await
        .expect("the restore downloads its root");
    *host.vmm.free_disk.lock().expect("free disk") =
        Err("statvfs on the data directory failed: Input/output error".to_string());
    hold.1.notify_one();
    let refused = host.settle(Duration::from_secs(2)).await;
    assert!(
        refused.iter().any(|line| line.starts_with(&format!("failed {}", TurnFailureReason::BoxBootFailed))
            && line.contains("reading the host's free disk failed: statvfs on the data directory failed: Input/output error; check the disk under the supervisor's data directory")),
        "{refused:?}"
    );
}

#[tokio::test]
async fn a_stuck_reassembly_outlasts_the_boot_budget_then_fails_with_its_size() {
    let (mut host, snapshot) = restoring("stuck-reassembly", settings()).await;
    let archive = stuck_archive("stuck-reassembly");
    host.turn("turn-2", "session-1", "two", vec![snapshot]);
    let early = host.settle(settings().budgets.boot * 2).await;
    let seen = host.settle(Duration::from_secs(3)).await;
    release(&archive);
    assert_eq!(early, ["claim turn-2"]);
    assert!(
        seen.len() == 1
            && seen[0].starts_with(&format!("failed {}", TurnFailureReason::SnapshotUnreadable))
            && seen[0].contains("took longer than 1 s for")
            && seen[0].contains("bytes in"),
        "{seen:?}"
    );
    assert!(!host.vmm.session_dir("session-1").exists());
}

#[tokio::test]
async fn a_restore_that_outlasts_the_dispatch_credential_fails_dispatch_credential_expired() {
    let (mut host, snapshot) = restoring("stuck-credential", settings()).await;
    let archive = stuck_archive("stuck-credential");
    host.turn_expiring("turn-2", "session-1", "two", vec![snapshot], 1);
    let seen = host.settle(Duration::from_millis(1500)).await;
    release(&archive);
    assert!(
        seen.len() == 2
            && seen[1].starts_with(&format!("failed {}", TurnFailureReason::DispatchCredentialExpired))
            && seen[1].contains("while its snapshot was restored"),
        "{seen:?}"
    );
}

#[tokio::test]
async fn a_box_disk_that_cannot_be_deleted_stops_the_box_runner_with_disk_not_freed() {
    let host = host("disk-not-freed", 1, Harness::Echo, Boot::Works);
    undeletable_disk(&host, "session-1");

    host.teardown("session-1");

    let stopped = tokio::time::timeout(SETTLE, host.runner)
        .await
        .expect("the box runner stops")
        .expect("the box runner ends without a panic");
    assert!(
        stopped
            .as_ref()
            .is_err_and(|error| error.starts_with("DiskNotFreed: the box of session session-1 ended, then removing")),
        "{stopped:?}"
    );
}

fn protocol_digit(protocol: &GuestHarnessProtocol) -> usize {
    [
        GuestHarnessProtocol::ClaudeStreamJson,
        GuestHarnessProtocol::PiRpc,
        GuestHarnessProtocol::PromptOnStdin,
        GuestHarnessProtocol::CodexExecJson,
        GuestHarnessProtocol::ShellLines,
        GuestHarnessProtocol::GeminiStreamJson,
    ]
    .iter()
    .position(|known| known == protocol)
    .expect("a known harness protocol")
}

#[test]
fn a_crash_before_a_suspend_is_saved_keeps_the_disk_and_reports_the_suspension_on_reconnect() {
    crate::firecracker::tests::in_notified_child(
        "lifecycle::tests::a_crash_before_a_suspend_is_saved_keeps_the_disk_and_reports_the_suspension_on_reconnect",
        async {
            let mut old = host("crash-unsaved-suspend", 1, Harness::Echo, Boot::Works);
            let old_overlay = old.overlay("session-1");
            std::fs::create_dir_all(old_overlay.parent().expect("session dir")).expect("session dir");
            std::fs::write(&old_overlay, vec![5u8; 4096]).expect("overlay");
            old.welcome(52);
            old.turn("turn-1", "session-1", "one", Vec::new());
            old.settle_until("complete 1").await;
            old.snapshot("session-1");
            assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);
            old.hold_saves();
            old.suspend("session-1");
            let suspended = old.settle(SETTLE).await;
            assert!(
                matches!(suspended.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
                "{suspended:?}"
            );
            let mut standing = old.standing();
            assert_eq!(standing.boxes.len(), 1, "the unsaved suspend keeps the running record");
            old.runner.abort();

            let data = std::env::temp_dir().join(format!("tumpel-suspend-{}", std::process::id()));
            if data.exists() {
                std::fs::remove_dir_all(&data).expect("clearing the last run");
            }
            std::fs::create_dir_all(&data).expect("the short Firecracker data directory");
            for file in ["boxes.json", super::SUSPENDED_FILE] {
                std::fs::copy(old.vmm.staging.join(file), data.join(file)).expect("the startup state copies");
            }
            let vmm = crate::firecracker::tests::firecracker_on(data.clone());
            let overlay = crate::firecracker::tests::overlay(&data, "session-1", 32);
            let pid = crate::firecracker::tests::sleeper();
            crate::firecracker::tests::zombie(pid);
            let mut handed = crate::firecracker::tests::handed_at(&vmm, pid, true, 0);
            standing.boxes[0].machine = handed.machine.clone();
            let api = crate::firecracker::tests::answer_machine_config(Path::new(&handed.machine.api_socket), 4096);
            let bin = data.join("test-bin");
            std::fs::create_dir_all(&bin).expect("the command fixture directory");
            std::os::unix::fs::symlink("/bin/true", bin.join("systemctl")).expect("the systemctl fixture");
            let path = std::env::var_os("PATH").expect("PATH");
            let path = std::env::join_paths(std::iter::once(bin).chain(std::env::split_paths(&path)))
                .expect("the fixture PATH");
            std::env::set_var("PATH", path);

            let (out, mut received) = unbounded_channel();
            let size = Size {
                memory_mib: NonZeroU32::new(4096).expect("memory"),
                disk_mib: NonZeroU32::new(32).expect("disk"),
            };
            let mut lifecycle = Lifecycle::new(
                vmm,
                old.store.clone(),
                old.settings,
                TapPool::new(4096, size),
                out,
                data.join("boxes.json"),
                Line::new(data.join(crate::line::FILE)),
            );
            lifecycle
                .start(Some(Startup {
                    handover: standing,
                    standing: None,
                    taken: Taken::Crashed,
                }))
                .expect("the real Firecracker startup recovers the suspended disk");
            api.join().expect("the machine config answer");
            assert!(crate::firecracker::tests::reaped(pid), "the ended child is reaped");
            assert!(
                crate::firecracker::tests::closed(&mut handed),
                "reattach closes every inherited descriptor"
            );
            assert!(overlay.exists(), "the retained disk stays");
            assert_eq!(lifecycle.holdings().borrow().suspended_drives, ["session-1"]);

            let (commands, inputs) = unbounded_channel();
            let runner = tokio::spawn(lifecycle.run(inputs));
            let holds = serde_json::from_value(json!([
                {"sessionId": "session-1", "boxId": "box-session-1", "boxRetention": "Auto", "idleSeconds": 900, "snapshotCurrent": true}
            ]))
            .expect("box holds");
            commands
                .send(Input::Welcomed(52, Some(holds)))
                .expect("the reconnect carries the box holds");
            let reported = tokio::time::timeout(SETTLE, received.recv())
                .await
                .expect("the recovered suspension is reported")
                .expect("the channel stays open");
            assert!(
                matches!(&reported.message, ChannelHostMessage::BoxSuspended(suspended)
                    if suspended.session_id.as_str() == "session-1"
                        && suspended.box_id.as_str() == "box-session-1"
                        && suspended.disk_bytes == 32 * 1024 * 1024),
                "{:?}",
                describe(reported.message.clone())
            );
            runner.abort();
            std::fs::remove_dir_all(&data).expect("removing the Firecracker fixture");
        },
    );
}

#[tokio::test(start_paused = true)]
async fn a_warm_box_whose_process_exits_answers_box_gone_once_and_frees_its_tap() {
    let mut host = host("exit-warm", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.log();
    host.vmm.end("session-1");
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-session-1"]);
    assert!(host.standing().boxes.is_empty(), "the lost box leaves the record");
    host.turn("turn-2", "session-2", "two", Vec::new());
    host.settle_until("complete 1").await;
    assert_eq!(
        host.log(),
        [
            "stop session-1",
            "boot session-2 on tumpel0",
            "reconnect session-2",
            "pause session-2"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_parked_turn_whose_box_exits_fails_harness_exited_then_answers_box_gone() {
    let mut old = host("exit-parked", 2, Harness::SlowClone, Boot::Works);
    old.turn("turn-2", "session-2", "two", Vec::new());
    old.settle_until("complete 1").await;
    let server = old.store.serve().await;
    server.fail((0..20).map(|_| Fault::Status(500)));
    old.snapshot("session-2");
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("claim turn-1").await;
    let handover = old.ask_handover();
    tokio::time::sleep(SETTLE).await;
    old.vmm.end("session-1");
    let seen: Vec<String> = old
        .settle_until("box gone session-1 box-session-1")
        .await
        .into_iter()
        .collect();
    assert!(
        seen.len() == 2
            && seen[0].starts_with(&format!(
                "failed {}: the Firecracker process of box box-session-1 ended during turn turn-1",
                TurnFailureReason::HarnessExited
            )),
        "{seen:?}"
    );
    let handover = handover.await.expect("the boxes are handed over");
    let mut new = old.successor(&handover);
    new.turn("turn-3", "session-3", "three", Vec::new());
    new.settle_until("complete 1").await;
    assert!(
        new.log().contains(&"boot session-3 on tumpel1".to_string()),
        "the lost box's TAP device is free again"
    );
}

#[tokio::test(start_paused = true)]
async fn a_box_that_dies_mid_turn_fails_the_turn_then_answers_box_gone() {
    let mut host = host("exit-mid-turn", 1, Harness::Silent, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("claim turn-1").await;
    host.vmm.end("session-1");
    let seen = host.settle_until("box gone session-1 box-session-1").await;
    assert!(
        seen.last()
            .is_some_and(|gone| gone == "box gone session-1 box-session-1")
            && seen
                .iter()
                .rev()
                .nth(1)
                .is_some_and(|failed| failed.starts_with(&format!(
                    "failed {}: the guest connection dropped mid-turn",
                    TurnFailureReason::HarnessExited
                ))),
        "{seen:?}"
    );
    host.log();
    host.turn("turn-2", "session-2", "two", Vec::new());
    host.settle_until("claim turn-2").await;
    assert_eq!(host.log()[0], "boot session-2 on tumpel0");
}

#[tokio::test(start_paused = true)]
async fn a_box_that_dies_at_its_pause_after_a_turn_answers_box_gone() {
    let mut host = host("exit-pause", 1, Harness::Echo, Boot::DiesAtPause);
    host.turn("turn-1", "session-1", "one", Vec::new());
    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        [
            "claim turn-1",
            "line 1 one",
            "complete 1",
            "box gone session-1 box-session-1"
        ]
    );
    host.log();
    host.turn("turn-2", "session-2", "two", Vec::new());
    host.settle_until("box gone session-2 box-session-2").await;
    assert_eq!(host.log()[0], "boot session-2 on tumpel0");
}

#[tokio::test(start_paused = true)]
async fn a_warm_box_that_dies_at_its_resume_fails_box_boot_failed_then_answers_box_gone() {
    let mut host = host("exit-resume", 1, Harness::Echo, Boot::DiesAtResume);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.turn("turn-2", "session-1", "two", Vec::new());
    let seen = host.settle_until("box gone session-1 box-session-1").await;
    assert!(
        seen.len() == 3
            && seen[1].starts_with(&format!(
                "failed {}: the Firecracker process of the paused box of session session-1 ended while it resumed",
                TurnFailureReason::BoxBootFailed
            )),
        "{seen:?}"
    );
    host.log();
    host.turn("turn-3", "session-2", "three", Vec::new());
    host.settle_until("complete 1").await;
    assert_eq!(host.log()[0], "boot session-2 on tumpel0");
}

#[tokio::test(start_paused = true)]
async fn an_adopted_idle_box_whose_process_exits_answers_box_gone_and_frees_its_tap() {
    let mut old = host("exit-adopted", 1, Harness::Echo, Boot::Works);
    old.turn("turn-1", "session-1", "one", Vec::new());
    old.settle_until("complete 1").await;
    let mut new = old.hand_over().await;
    new.log();
    new.vmm.end("session-1");
    assert_eq!(new.settle(SETTLE).await, ["box gone session-1 box-session-1"]);
    new.turn("turn-2", "session-2", "two", Vec::new());
    new.settle_until("complete 1").await;
    assert_eq!(
        new.log(),
        [
            "stop session-1",
            "boot session-2 on tumpel0",
            "reconnect session-2",
            "pause session-2"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn an_exit_while_a_turn_holds_the_box_answers_box_gone_once() {
    let mut host = host("exit-in-turn", 1, Harness::SlowClone, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("claim turn-1").await;
    host.vmm.end("session-1");
    let seen = host.settle(SLOW_CLONE * 2).await;
    assert_eq!(
        seen.iter()
            .filter(|seen| *seen == "box gone session-1 box-session-1")
            .count(),
        1,
        "{seen:?}"
    );
    host.log();
    host.turn("turn-2", "session-2", "two", Vec::new());
    host.settle_until("claim turn-2").await;
    assert_eq!(host.log()[0], "boot session-2 on tumpel0");
}

#[test]
fn the_slice_sentence_names_the_kills_since_the_baseline_and_nothing_when_none_rose() {
    let sample = SliceSample {
        oom_kills: 7,
        held_bytes: 6_442_450_944,
        cap_bytes: 8_589_934_592,
    };

    assert_eq!(oom_sentence(7, &sample), None);
    assert_eq!(
        oom_sentence(5, &sample).as_deref(),
        Some("tumpel-boxes.slice counted 2 OOM kills while this box ran; its boxes held 6144 MiB of its 8192 MiB cap")
    );
}

fn host_in_slice(name: &str, boot: Boot, slice: &Path) -> Host {
    let staging = staging(name);
    std::fs::create_dir_all(&staging).expect("the staging directory is created");
    let vmm = MemoryVmm {
        link: Arc::default(),
        harness: Harness::Echo,
        boot,
        staging,
        drives: Arc::default(),
        log: Arc::default(),
        hands: Arc::default(),
        ended: Arc::new(tokio::sync::watch::Sender::new(BTreeSet::new())),
        free_disk: Arc::new(Mutex::new(Ok(1 << 30))),
        kvm_refused: tokio::sync::watch::Sender::new(None),
        bounded_disk_mib: Arc::default(),
        ext4: Arc::default(),
        upper_gate: Arc::default(),
        line_gate: Arc::new(tokio::sync::Semaphore::new(0)),
        sizes: Arc::default(),
        fails_reattach: Arc::default(),
        thawed: Arc::default(),
    };
    start_host(
        vmm,
        MemoryStore::default(),
        1,
        settings(),
        120,
        None,
        Some(55),
        Some(slice.to_path_buf()),
        false,
    )
}

fn slice_fixture(name: &str, oom_kills: u64) -> PathBuf {
    let slice = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/lifecycle-slices")
        .join(name);
    std::fs::create_dir_all(&slice).expect("the slice directory");
    raise_oom_kills(&slice, oom_kills);
    std::fs::write(slice.join("memory.current"), "1073741824\n").expect("memory.current");
    std::fs::write(slice.join("memory.max"), "8589934592\n").expect("memory.max");
    slice
}

fn raise_oom_kills(slice: &Path, oom_kills: u64) {
    std::fs::write(slice.join("memory.events"), format!("oom 0\noom_kill {oom_kills}\n")).expect("memory.events");
}

async fn booting(host: &mut Host) {
    while !host.log().iter().any(|event| event.starts_with("boot ")) {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}
#[tokio::test(start_paused = true)]
async fn a_warm_turn_whose_record_cannot_be_written_keeps_its_detail_after_the_slice_counted_a_kill() {
    let slice = slice_fixture("warm-record-fails", 3);
    let mut host = host_in_slice("warm-record-fails", Boot::Works, &slice);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    raise_oom_kills(&slice, 5);
    let record = host.vmm.staging.join("boxes.json");
    std::fs::remove_file(&record).expect("the record file goes");
    std::fs::create_dir_all(&record).expect("a directory where the record belongs");

    host.turn("turn-2", "session-1", "two", Vec::new());
    let seen = host.settle(SETTLE).await;

    let failed = seen
        .iter()
        .find(|line| line.starts_with("failed BoxBootFailed: "))
        .expect("the warm turn fails");
    assert!(
        failed.starts_with(
            "failed BoxBootFailed: recording the box of session session-1 for a supervisor restart failed: writing "
        ) && failed.contains("Console: ")
            && !failed.contains("OOM kills"),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_box_that_exits_while_it_resumes_names_the_slice_kills_after_its_console() {
    let slice = slice_fixture("exit-during-resume", 3);
    let mut host = host_in_slice("exit-during-resume", Boot::DiesAtResume, &slice);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    raise_oom_kills(&slice, 5);

    host.turn("turn-2", "session-1", "two", Vec::new());
    let seen = host.settle_until("box gone session-1 box-session-1").await;

    let failed = seen
        .iter()
        .find(|line| line.starts_with("failed BoxBootFailed: "))
        .expect("the warm turn fails");
    assert!(
        failed.starts_with(
            "failed BoxBootFailed: the Firecracker process of the paused box of session session-1 ended while it resumed; send the turn again. Console: "
        ) && failed.ends_with(
            " tumpel-boxes.slice counted 2 OOM kills while this box ran; its boxes held 1024 MiB of its 8192 MiB cap."
        ),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_resume_api_error_before_the_box_exits_keeps_its_detail() {
    let slice = slice_fixture("resume-error-then-exit", 3);
    let mut host = host_in_slice("resume-error-then-exit", Boot::FailsResume, &slice);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    raise_oom_kills(&slice, 5);

    host.turn("turn-2", "session-1", "two", Vec::new());
    let seen = host.settle_until("box gone session-1 box-session-1").await;

    let failed = seen
        .iter()
        .find(|line| line.starts_with("failed BoxBootFailed: "))
        .expect("the warm turn fails");
    assert!(
        failed.starts_with(
            "failed BoxBootFailed: resuming the paused box of session session-1 failed: the Firecracker API answered PATCH /vm with 400. Console: "
        ) && !failed.contains("OOM kills"),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_box_that_exits_while_it_boots_names_the_slice_kills_after_its_console() {
    let slice = slice_fixture("exit-during-boot", 3);
    let mut host = host_in_slice("exit-during-boot", Boot::Hangs, &slice);
    host.turn("turn-1", "session-1", "one", Vec::new());
    booting(&mut host).await;
    raise_oom_kills(&slice, 5);
    host.vmm.end("session-1");

    let seen = host.settle(SETTLE).await;

    let failed = seen
        .iter()
        .find(|line| line.starts_with("failed BoxBootFailed: "))
        .expect("the cold turn fails");
    assert_eq!(
        failed,
        "failed BoxBootFailed: the Firecracker process of box box-session-1 ended while it booted; send the turn again. Console: [ boot console ]. tumpel-boxes.slice counted 2 OOM kills while this box ran; its boxes held 1024 MiB of its 8192 MiB cap."
    );
}

#[tokio::test(start_paused = true)]
async fn a_bind_failure_before_the_box_exits_keeps_its_detail() {
    let slice = slice_fixture("bind-failure-then-exit", 3);
    let mut host = host_in_slice("bind-failure-then-exit", Boot::FailsBind, &slice);
    host.turn("turn-1", "session-1", "one", Vec::new());
    booting(&mut host).await;
    raise_oom_kills(&slice, 5);

    let seen = host.settle(SETTLE).await;

    let failed = seen
        .iter()
        .find(|line| line.starts_with("failed BoxBootFailed: "))
        .expect("the cold turn fails");
    assert_eq!(
        failed,
        "failed BoxBootFailed: booting box box-session-1 failed: listening on box0/ready.sock: Address already in use (os error 98). Console: [ boot console ]"
    );
}

fn layered_restore(name: &str, boot: Boot, mib: usize) -> (Host, BootOrder, ChannelSnapshotDownload, usize) {
    let host = host(name, 1, Harness::Echo, boot);
    let stream = inode_dense_stream(&vec![1024 * 1024; mib]);
    let download = publish_stream(&host, name, &stream);
    let image = host.layered_image();
    (host, image, download, stream.len())
}

#[tokio::test(start_paused = true)]
async fn a_layered_restore_that_extracts_for_four_boot_budgets_boots_and_runs_its_turn() {
    let (mut host, image, download, _) = layered_restore("extracts", Boot::Extracts, 5);
    let mut turn = host.box_turn("turn-2", "session-1", "two", vec![download], 300);
    turn.image = image;

    host.send(Command::Turn(Box::new(turn)));

    assert_eq!(
        host.settle_until("complete 1").await,
        [
            "claim turn-2",
            "fetching 9537997a13eec480a6c378d57bcf92fc54300b29ab2cae9b4ae196bce9270d16",
            "line 1 two",
            "complete 1"
        ]
    );
    let records: Vec<String> = host
        .log()
        .into_iter()
        .filter(|line| line.starts_with("record"))
        .collect();
    assert_eq!(
        records,
        ["record 100", "record 200", "record 300", "record 400", "record 500"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_layered_restore_that_stops_extracting_fails_box_boot_failed_one_boot_budget_after_its_last_record() {
    let (mut host, image, download, archived) = layered_restore("stops-extracting", Boot::StopsExtracting, 3);
    assert_eq!(archived, 3_151_360);
    let mut turn = host.box_turn("turn-2", "session-1", "two", vec![download], 300);
    turn.image = image;

    host.send(Command::Turn(Box::new(turn)));

    let mut seen = until_logged(&mut host, "record 200").await;
    seen.extend(host.settle(Duration::from_millis(298)).await);
    assert_eq!(
        seen,
        [
            "claim turn-2",
            "fetching 9537997a13eec480a6c378d57bcf92fc54300b29ab2cae9b4ae196bce9270d16"
        ]
    );
    assert_eq!(
        host.settle(Duration::from_millis(3)).await,
        [format!(
            "failed {}: box box-session-1 sent InstanceStart 0.0 s into its boot and its guest ran 0.8 s without saying GuestHello, after it extracted 2037760 of 3151360 bytes of its restore archive (3 entries); send the turn again. Console: [ boot console ]",
            TurnFailureReason::BoxBootFailed
        )]
    );
    assert!(host.log().contains(&"stop session-1".to_string()), "{:?}", host.log());
    host.turn("turn-3", "session-2", "three", Vec::new());
    host.settle(SETTLE).await;
    assert_eq!(host.log()[0], "boot session-2 on tumpel0");
}

#[tokio::test(start_paused = true)]
async fn a_record_received_before_the_deadline_moves_it_when_both_are_ready_at_once() {
    let (mut host, image, download, _) = layered_restore("late-record", Boot::LateRecord, 3);
    let mut turn = host.box_turn("turn-2", "session-1", "two", vec![download], 300);
    turn.image = image;

    host.send(Command::Turn(Box::new(turn)));

    let mut seen = until_logged(&mut host, "record 100").await;
    seen.extend(host.settle(Duration::from_millis(249)).await);
    assert_eq!(
        seen,
        [
            "claim turn-2",
            "fetching 9537997a13eec480a6c378d57bcf92fc54300b29ab2cae9b4ae196bce9270d16"
        ]
    );
    assert_eq!(
        host.settle(Duration::from_millis(2)).await,
        [format!(
            "failed {}: box box-session-1 sent InstanceStart 0.0 s into its boot and its guest ran 0.6 s without saying GuestHello, after it extracted 1013760 of 3151360 bytes of its restore archive (3 entries); send the turn again. Console: [ boot console ]",
            TurnFailureReason::BoxBootFailed
        )]
    );
}

async fn until_logged(host: &mut Host, line: &str) -> Vec<String> {
    let mut seen = Vec::new();
    for _ in 0..5_000 {
        if host.log().iter().any(|logged| logged == line) {
            return seen;
        }
        seen.extend(host.settle(Duration::from_millis(1)).await);
    }
    panic!("{line} was not logged within 5 s; the host sent {seen:?}");
}

async fn snapshot_until_done(host: &mut Host) -> (Option<v56::ChannelSnapshotIndexAsk>, Vec<String>) {
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.store.uploads();
    host.snapshot("session-1");
    let mut asked = None;
    loop {
        match tokio::time::timeout(settings().budgets.snapshot, host.received.recv())
            .await
            .expect("the snapshot ends within its budget")
            .expect("the lifecycle is running")
            .message
            .wired()
        {
            v56::ChannelHostMessage::SnapshotIndexAsk(ask) => asked = Some(ask),
            v56::ChannelHostMessage::SnapshotFailed(failed) => panic!("the snapshot failed: {failed:?}"),
            v56::ChannelHostMessage::TurnFailed(failed) => panic!("the turn failed: {failed:?}"),
            v56::ChannelHostMessage::SnapshotDone(_) => return (asked, host.store.uploads()),
            _ => {}
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_format_2_snapshot_puts_its_checked_index_after_its_root_before_snapshot_done() {
    let mut host = host("index-accepted", 1, Harness::Echo, Boot::Works);
    let server = host.store.serve().await;

    let (asked, _) = snapshot_until_done(&mut host).await;

    let ask = asked.expect("the index ask");
    let index_path = format!("/index/{}", ask.digest.as_str());
    let seen = server.seen();
    let put = seen.last().expect("the index PUT");
    assert_eq!(put.target, index_path, "{seen:?}");
    assert_eq!(
        put.checksum,
        Some(crate::store::checksum(ask.digest.as_str()).expect("a checksum"))
    );
    let targets: Vec<&str> = seen.iter().map(|put| put.target.as_str()).collect();
    assert_eq!(targets[targets.len() - 2..], ["/session-1/1", index_path.as_str()]);
    let index = host.store.get(&format!("{BUCKET}{index_path}")).expect("the index");
    assert!(index.starts_with(b"TPIX"));
    assert_eq!(u64::try_from(ask.size_bytes).expect("a size"), index.len() as u64);
    host.settle(SETTLE).await;
    assert!(!host.standing().boxes[0].dirty);
}

#[tokio::test(start_paused = true)]
async fn a_refused_index_ask_stores_the_snapshot_without_an_index_and_fails_nothing() {
    let mut host = host("index-refused", 1, Harness::Echo, Boot::Works);
    host.store.2.lock().expect("index").refuse_index_asks = true;

    let (asked, uploads) = snapshot_until_done(&mut host).await;

    assert!(asked.is_some());
    assert!(uploads.iter().all(|url| !url.contains("/index/")), "{uploads:?}");
    assert_eq!(
        uploads.last().map(String::as_str),
        Some("https://store.example/session-1/1")
    );
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert!(!host.standing().boxes[0].dirty);
}

#[tokio::test(start_paused = true)]
async fn a_setup_box_claims_the_size_its_offer_carries_and_the_default_size_without_one() {
    let mut host = host("setup-size", 2, Harness::Echo, Boot::Works);
    host.setup(json!({
        "type": "ClaudeSetupBoxOffer",
        "claudeSetupId": "setup-1",
        "tenantId": "tenant-1",
        "boxId": "box-setup-1",
        "harnessVersion": "1",
        "image": host.setup_image(),
        "tokenUrl": "https://api.example.test/v1/claude-setups/setup-1/token",
        "tokenCredential": "t".repeat(43),
        "expiresAt": in_seconds(900).to_rfc3339(),
        "urlSeconds": 300,
        "codeSeconds": 600,
        "boxMemoryMib": 2048,
        "boxDiskMib": 4096
    }));
    host.settle(SETTLE).await;
    assert_eq!(host.log(), ["boot setup-1 on tumpel0"]);
    let held = host.holdings.borrow().clone();
    assert_eq!((held.memory_held_mib, held.disk_reserved_mib), (2048, 4096));
    host.setup(json!({
        "type": "ClaudeSetupBoxOffer",
        "claudeSetupId": "setup-2",
        "tenantId": "tenant-1",
        "boxId": "box-setup-2",
        "harnessVersion": "1",
        "image": host.setup_image(),
        "tokenUrl": "https://api.example.test/v1/claude-setups/setup-2/token",
        "tokenCredential": "t".repeat(43),
        "expiresAt": in_seconds(900).to_rfc3339(),
        "urlSeconds": 300,
        "codeSeconds": 600
    }));
    host.settle(SETTLE).await;
    assert_eq!(host.log(), ["boot setup-2 on tumpel1"]);
    let held = host.holdings.borrow().clone();
    assert_eq!(
        (held.memory_held_mib, held.disk_reserved_mib),
        (2048 + 4096, 4096 + 8192)
    );
    let sizes = host.vmm.sizes.lock().expect("sizes").clone();
    assert_eq!(
        (sizes["setup-1"], sizes["setup-2"]),
        (
            Size {
                memory_mib: NonZeroU32::new(2048).expect("2048"),
                disk_mib: NonZeroU32::new(4096).expect("4096")
            },
            BOX
        )
    );
}

fn idle_box(
    vmm: &MemoryVmm,
    session: &str,
    box_retention: BoxRetention,
    idle_seconds: u64,
    ends_in_seconds: u64,
) -> Slot<MemoryMachine> {
    let session_id = EntityId::try_from(session).expect("id");
    let tap = TapPool::new(1 << 20, BOX).claim_device(0, BOX).expect("a tap");
    let machine = vmm.machine(&session_id, &tap).expect("a machine");
    let manifest =
        serde_json::from_value(image(&"a".repeat(64), 120, &GuestHarnessProtocol::ShellLines)).expect("a manifest");
    Slot {
        live: Some(LiveBox {
            session_id: session_id.clone(),
            box_id: session_id,
            guest: machine.guest(),
            machine,
            tap,
            base: Arc::new(Base::default()),
            image: Box::new(crate::boot::Boot::Full(manifest)),
            _hold: Holds::default().hold(Vec::new()),
            dirty: false,
            credential_file: None,
            box_retention,
            idle: Some(Duration::from_secs(idle_seconds)),
            max_idle_seconds: None,
            oom_kills: None,
        }),
        idle_end: Some(tokio::time::Instant::now() + Duration::from_secs(ends_in_seconds)),
        ..Slot::default()
    }
}

#[tokio::test]
async fn the_victim_is_the_auto_box_idle_longest_then_the_largest_running_turn() {
    let vmm = memory_vmm(staging("victim-order"), Harness::Echo, Boot::Works);
    let mut slots = HashMap::new();
    slots.insert(
        "idle-recent".to_string(),
        idle_box(&vmm, "idle-recent", BoxRetention::Auto, 60, 50),
    );
    slots.insert(
        "idle-oldest".to_string(),
        idle_box(&vmm, "idle-oldest", BoxRetention::Auto, 600, 400),
    );
    for (session, mib) in [
        ("running-small", 2048),
        ("running-large-b", 8192),
        ("running-large-a", 8192),
    ] {
        let running = Running::Turn {
            turn_id: EntityId::try_from(format!("turn-{session}")).expect("id"),
            box_id: EntityId::try_from(session).expect("id"),
            memory_mib: NonZeroU32::new(mib).expect("a positive size"),
        };
        let slot = Slot {
            busy: true,
            task: Some((running, tokio::spawn(async {}))),
            ..Slot::default()
        };
        slots.insert(session.to_string(), slot);
    }

    assert_eq!(
        victim(&slots),
        Some(Victim::Idle {
            session: "idle-oldest".to_string()
        })
    );
    slots.remove("idle-oldest");
    assert_eq!(
        victim(&slots),
        Some(Victim::Idle {
            session: "idle-recent".to_string()
        })
    );
    slots.remove("idle-recent");
    assert_eq!(
        victim(&slots),
        Some(Victim::Running {
            session: "running-large-a".to_string(),
            turn_id: EntityId::try_from("turn-running-large-a").expect("id"),
        })
    );
    slots.remove("running-large-a");
    assert_eq!(
        victim(&slots),
        Some(Victim::Running {
            session: "running-large-b".to_string(),
            turn_id: EntityId::try_from("turn-running-large-b").expect("id"),
        })
    );
}

#[tokio::test]
async fn warm_off_snapshotting_parked_and_queued_boxes_are_no_victims() {
    let vmm = memory_vmm(staging("victim-none"), Harness::Echo, Boot::Works);
    let mut slots = HashMap::new();
    slots.insert("warm".to_string(), idle_box(&vmm, "warm", BoxRetention::Warm, 600, 1));
    slots.insert("off".to_string(), idle_box(&vmm, "off", BoxRetention::Off, 600, 1));
    let snapshot = Running::Snapshot(EntityId::try_from("snapshotting").expect("id"));
    slots.insert(
        "snapshotting".to_string(),
        Slot {
            busy: true,
            task: Some((snapshot, tokio::spawn(async {}))),
            ..Slot::default()
        },
    );
    let mut parked = idle_box(&vmm, "parked", BoxRetention::Auto, 600, 1);
    parked.parked = Some(Box::new(Parked {
        turn_id: EntityId::try_from("turn-parked").expect("id"),
        left: Left {
            turn: Duration::from_secs(1),
            first_line: Duration::from_secs(1),
            repository_ready: true,
            seen_line: true,
            error: None,
        },
        telemetry: None,
    }));
    slots.insert("parked".to_string(), parked);
    let mut queued = idle_box(&vmm, "queued", BoxRetention::Auto, 600, 1);
    queued.queue.push_back(Command::Teardown(TeardownOrder {
        session_id: EntityId::try_from("queued").expect("id"),
        box_id: EntityId::try_from("queued").expect("id"),
    }));
    slots.insert("queued".to_string(), queued);
    assert_eq!(victim(&slots), None);
}

#[tokio::test(start_paused = true)]
async fn readings_deteriorate_the_host_after_ten_tripped_seconds_and_recover_after_sixty_calm_ones() {
    let mut host = host("readings", 1, Harness::Echo, Boot::Works);
    let start = tokio::time::Instant::now();
    let reading = |second: u64, memory_full_avg10: f64| {
        Input::Reading(Reading {
            at: start + Duration::from_secs(second),
            memory_available_mib: 5000,
            memory_total_mib: 10_000,
            swap_in_pages_per_second: 0,
            memory_full_avg10,
            disk: Disk {
                total_mib: 100_000,
                free_mib: 50_000,
                written_mib: 0,
                suspended_mib: 0,
            },
        })
    };

    for second in 0..=9 {
        host.commands.send(reading(second, 12.0)).expect("the lifecycle reads");
    }
    host.commands.send(reading(10, 12.0)).expect("the lifecycle reads");
    tokio::time::timeout(SETTLE, host.deteriorated.changed())
        .await
        .expect("ten seconds deteriorate the host")
        .expect("the lifecycle runs");
    assert!(*host.deteriorated.borrow_and_update());

    for second in 11..=70 {
        host.commands.send(reading(second, 0.0)).expect("the lifecycle reads");
    }
    host.commands.send(reading(71, 0.0)).expect("the lifecycle reads");
    tokio::time::timeout(SETTLE, host.deteriorated.changed())
        .await
        .expect("sixty calm seconds recover")
        .expect("the lifecycle runs");
    assert!(!*host.deteriorated.borrow_and_update());
}

#[tokio::test(start_paused = true)]
async fn a_deteriorated_host_refuses_a_queued_a_warm_and_a_cold_turn_and_a_handover_still_refuses_as_updating() {
    let mut host = host("deteriorated-turns", 2, Harness::StallsAfterFirstLine, Boot::Works);
    host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(host.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    host.turn("turn-2", "session-1", "queued", Vec::new());
    let start = tokio::time::Instant::now();
    for second in 0..=10 {
        host.commands
            .send(Input::Reading(Reading {
                at: start + Duration::from_secs(second),
                memory_available_mib: 5000,
                memory_total_mib: 10_000,
                swap_in_pages_per_second: 0,
                memory_full_avg10: 12.0,
                disk: Disk {
                    total_mib: 100_000,
                    free_mib: 50_000,
                    written_mib: 0,
                    suspended_mib: 0,
                },
            }))
            .expect("the lifecycle reads");
    }
    tokio::time::timeout(SETTLE, host.deteriorated.changed())
        .await
        .expect("ten tripped seconds deteriorate the host")
        .expect("the lifecycle runs");

    host.cancel("turn-1");
    let cancelled = format!(
        "failed {}: the host cancelled the turn The box's console printed nothing during the turn. with credential file refreshed",
        TurnFailureReason::Cancelled
    );
    let queued = format!(
        "failed {}: this host is under memory or disk pressure and took no turn turn-2; the control plane offers it again once this host is healthy",
        TurnFailureReason::HostDegraded
    );
    assert_eq!(host.settle_until(&queued).await, [cancelled, queued]);

    host.turn("turn-3", "session-1", "warm", Vec::new());
    host.turn("turn-4", "session-2", "cold", Vec::new());
    let warm = format!(
        "failed {}: this host is under memory or disk pressure and took no turn turn-3; the control plane offers it again once this host is healthy",
        TurnFailureReason::HostDegraded
    );
    let cold = format!(
        "failed {}: this host is under memory or disk pressure and took no turn turn-4; the control plane offers it again once this host is healthy",
        TurnFailureReason::HostDegraded
    );
    assert_eq!(host.settle_until(&cold).await, [warm, cold]);
    assert_eq!(
        host.log(),
        [
            "boot session-1 on tumpel0",
            "cancel turn-1",
            "reconnect session-1",
            "pause session-1"
        ],
        "no refused turn resumes or boots a box"
    );

    let _handover = host.ask_handover();
    host.turn("turn-5", "session-2", "handing", Vec::new());
    let updating = format!(
        "failed {}: this host is handing its boxes to a new supervisor binary and took no turn turn-5; the control plane offers it to another host",
        TurnFailureReason::HostUpdating
    );
    assert_eq!(host.settle_until(&updating).await, [updating]);
}

#[tokio::test(start_paused = true)]
async fn a_host_refused_kvm_while_it_runs_refuses_the_next_turn_and_names_it() {
    let mut host = host("kvm-refused", 2, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.vmm
        .kvm_refused
        .send_replace(Some("cannot open /dev/kvm".to_string()));

    host.turn("turn-2", "session-2", "two", Vec::new());
    let refused = format!(
        "failed {}: this host cannot open /dev/kvm and took no turn turn-2; the control plane offers it again once this host is healthy",
        TurnFailureReason::HostDegraded
    );
    assert_eq!(host.settle_until(&refused).await, [refused]);
}

#[tokio::test(start_paused = true)]
async fn a_deteriorated_host_refuses_a_setup_box_and_names_the_pressure() {
    let mut host = host("deteriorated-setup", 2, Harness::Echo, Boot::Works);
    let start = tokio::time::Instant::now();
    for second in 0..=10 {
        host.commands
            .send(Input::Reading(Reading {
                at: start + Duration::from_secs(second),
                memory_available_mib: 5000,
                memory_total_mib: 10_000,
                swap_in_pages_per_second: 0,
                memory_full_avg10: 12.0,
                disk: Disk {
                    total_mib: 100_000,
                    free_mib: 50_000,
                    written_mib: 0,
                    suspended_mib: 0,
                },
            }))
            .expect("the lifecycle reads");
    }
    tokio::time::timeout(SETTLE, host.deteriorated.changed())
        .await
        .expect("ten tripped seconds deteriorate the host")
        .expect("the lifecycle runs");

    host.setup(json!({
        "type": "ClaudeSetupBoxOffer",
        "claudeSetupId": "setup-1",
        "tenantId": "tenant-1",
        "boxId": "box-setup-1",
        "harnessVersion": "1",
        "image": host.setup_image(),
        "tokenUrl": "https://api.example.test/v1/claude-setups/setup-1/token",
        "tokenCredential": "t".repeat(43),
        "expiresAt": in_seconds(900).to_rfc3339(),
        "urlSeconds": 300,
        "codeSeconds": 600
    }));

    assert_eq!(
        host.settle(SETTLE).await,
        [format!(
            "setup failed {}: this host is under memory or disk pressure and took no setup box; start the Claude setup again once the host is back online",
            tumpel_protocol::types::ClaudeSetupFailureReason::NoHostOnline
        )]
    );
    assert!(host.log().is_empty(), "a refused setup boots no box");
}

#[tokio::test(start_paused = true)]
async fn a_deteriorated_host_stops_the_least_recently_used_idle_auto_box_clean_or_dirty_and_the_next_ten_seconds_later()
{
    let mut host = host("evict-idle", 2, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-1");
    host.settle_until("snapshot done").await;
    host.turn("turn-2", "session-2", "two", Vec::new());
    host.settle_until("complete 1").await;
    host.log();
    let start = tokio::time::Instant::now();
    let reading = |second: u64| {
        Input::Reading(Reading {
            at: start + Duration::from_secs(second),
            memory_available_mib: 5000,
            memory_total_mib: 10_000,
            swap_in_pages_per_second: 0,
            memory_full_avg10: 12.0,
            disk: Disk {
                total_mib: 100_000,
                free_mib: 50_000,
                written_mib: 0,
                suspended_mib: 0,
            },
        })
    };

    for second in 0..=10 {
        host.commands.send(reading(second)).expect("the lifecycle reads");
    }
    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        ["box gone session-1 box-session-1"],
        "the clean box went idle first"
    );
    assert_eq!(host.log(), ["stop session-1"]);

    for second in 11..=19 {
        host.commands.send(reading(second)).expect("the lifecycle reads");
    }
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    host.commands.send(reading(20)).expect("the lifecycle reads");
    assert_eq!(
        host.settle_until("box gone session-2 box-session-2").await,
        ["box gone session-2 box-session-2"],
        "the dirty box goes ten seconds after the first stop"
    );
    assert_eq!(host.log(), ["stop session-2"]);
}

#[tokio::test(start_paused = true)]
async fn a_deteriorated_host_ends_the_running_turn_host_degraded_and_stops_its_box_without_a_snapshot() {
    let mut host = host("evict-running", 1, Harness::StallsAfterFirstLine, Boot::Works);
    host.welcome(57);
    host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(host.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    let start = tokio::time::Instant::now();
    for second in 0..=10 {
        host.commands
            .send(Input::Reading(Reading {
                at: start + Duration::from_secs(second),
                memory_available_mib: 5000,
                memory_total_mib: 10_000,
                swap_in_pages_per_second: 0,
                memory_full_avg10: 12.0,
                disk: Disk {
                    total_mib: 100_000,
                    free_mib: 50_000,
                    written_mib: 0,
                    suspended_mib: 0,
                },
            }))
            .expect("the lifecycle reads");
    }

    let failed = format!(
        "failed {}: this host deteriorated (memory PSI full avg10 at 12), so it stopped turn turn-1 and its box; the work since the turn started is lost, so send the turn again. The box's console printed nothing during the turn.",
        TurnFailureReason::HostDegraded
    );
    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        [failed, "box gone session-1 box-session-1".to_string()]
    );
    assert_eq!(
        host.log(),
        [
            "boot session-1 on tumpel0",
            "reconnect session-1",
            "pause session-1",
            "stop session-1"
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn a_deteriorated_host_leaves_out_a_low_disk_that_the_fresh_read_finds_free() {
    let mut host = host("evict-stale-disk", 1, Harness::StallsAfterFirstLine, Boot::Works);
    host.welcome(57);
    host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    host.settle_until("line 1 one").await;
    let start = tokio::time::Instant::now();
    for second in 0..=10 {
        host.commands
            .send(Input::Reading(Reading {
                at: start + Duration::from_secs(second),
                memory_available_mib: 5000,
                memory_total_mib: 10_000,
                swap_in_pages_per_second: 0,
                memory_full_avg10: 12.0,
                disk: Disk {
                    total_mib: 100_000,
                    free_mib: 5000,
                    written_mib: 0,
                    suspended_mib: 0,
                },
            }))
            .expect("the lifecycle reads");
    }

    let seen = host.settle_until("box gone session-1 box-session-1").await;
    assert!(
        seen[0].contains("this host deteriorated (memory PSI full avg10 at 12), so"),
        "{seen:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_victim_whose_claim_is_withdrawn_is_stopped_at_once() {
    let mut host = host("evict-withdrawn", 1, Harness::Echo, Boot::Works);
    host.turn("refused-claim", "session-1", "one", Vec::new());
    assert_eq!(host.settle_until("claim refused-claim").await, ["claim refused-claim"]);
    let start = tokio::time::Instant::now();
    for second in 0..=10 {
        host.commands
            .send(Input::Reading(Reading {
                at: start + Duration::from_secs(second),
                memory_available_mib: 5000,
                memory_total_mib: 10_000,
                swap_in_pages_per_second: 0,
                memory_full_avg10: 12.0,
                disk: Disk {
                    total_mib: 100_000,
                    free_mib: 50_000,
                    written_mib: 0,
                    suspended_mib: 0,
                },
            }))
            .expect("the lifecycle reads");
    }
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());

    host.answers.deliver(Answer::Withdrawn(ChannelTurnWithdrawn {
        turn_id: "refused-claim".try_into().expect("turn id"),
        type_: ChannelTurnWithdrawnType::TurnWithdrawn,
    }));

    assert_eq!(
        host.settle_until("box gone session-1 box-session-1").await,
        ["box gone session-1 box-session-1"]
    );
    assert_eq!(
        host.log(),
        ["boot session-1 on tumpel0", "pause session-1", "stop session-1"]
    );
}

#[tokio::test(start_paused = true)]
async fn a_deteriorated_host_stops_no_box_during_a_handover() {
    let mut host = host("evict-handover", 1, Harness::Echo, Boot::Works);
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.log();
    let answer = host.ask_handover();
    let start = tokio::time::Instant::now();
    for second in 0..=10 {
        host.commands
            .send(Input::Reading(Reading {
                at: start + Duration::from_secs(second),
                memory_available_mib: 5000,
                memory_total_mib: 10_000,
                swap_in_pages_per_second: 0,
                memory_full_avg10: 12.0,
                disk: Disk {
                    total_mib: 100_000,
                    free_mib: 50_000,
                    written_mib: 0,
                    suspended_mib: 0,
                },
            }))
            .expect("the lifecycle reads");
    }

    let handover = answer.await.expect("the boxes are handed over");
    tokio::time::timeout(SETTLE, host.deteriorated.changed())
        .await
        .expect("the readings deteriorate the host during the handover")
        .expect("the lifecycle runs");

    assert_eq!(handover.boxes.len(), 1);
    assert!(
        !host.log().iter().any(|line| line.starts_with("stop")),
        "a handover stops no box"
    );
}

#[tokio::test(start_paused = true)]
async fn suspended_disks_move_into_suspended_holdings_stay_through_failed_wakes_and_leave_on_wake_or_teardown() {
    let mut host = host("suspended-holdings", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");

    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    let held = host.holdings.borrow().clone();
    assert_eq!(held.drives, vec!["session-1".to_string()]);
    assert_eq!(held.suspended_drives, Vec::<String>::new());

    host.suspend("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );
    let held = host.holdings.borrow().clone();
    assert_eq!(held.drives, Vec::<String>::new());
    assert_eq!(held.suspended_drives, vec!["session-1".to_string()]);
    assert_eq!(held.disk_reserved_mib, 0);

    *host.vmm.free_disk.lock().expect("free disk") = Ok(1000);
    host.turn("turn-2", "session-1", "refused", Vec::new());
    let refused = host.settle(SETTLE).await;
    assert!(
        matches!(refused.as_slice(), [line] if line.starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))),
        "{refused:?}"
    );
    let held = host.holdings.borrow().clone();
    assert_eq!(held.drives, Vec::<String>::new());
    assert_eq!(held.suspended_drives, vec!["session-1".to_string()]);

    *host.vmm.free_disk.lock().expect("free disk") = Ok(1 << 30);
    host.turn("turn-3", "session-1", "woke", Vec::new());
    host.settle_until("complete 1").await;
    let held = host.holdings.borrow().clone();
    assert_eq!(held.drives, vec!["session-1".to_string()]);
    assert_eq!(held.suspended_drives, Vec::<String>::new());

    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.suspend("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );
    assert_eq!(host.holdings.borrow().suspended_drives, vec!["session-1".to_string()]);

    host.teardown("session-1");
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-session-1"]);
    assert_eq!(host.holdings.borrow().suspended_drives, Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn restart_keeps_surviving_suspended_disks_and_reports_lost_ones_as_box_gone() {
    let mut old = host("suspended-restart", 2, Harness::Echo, Boot::Works);
    old.welcome(52);
    for session in ["session-1", "session-2"] {
        let overlay = old.overlay(session);
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![2u8; 4096]).expect("overlay");
        old.turn(&format!("turn-{session}"), session, "one", Vec::new());
        old.settle_until("complete 1").await;
        old.snapshot(session);
        assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);
        old.suspend(session);
        let seen = old.settle(SETTLE).await;
        assert!(
            matches!(seen.as_slice(), [frame] if frame.starts_with(&format!("box suspended {session} box-{session} "))),
            "{seen:?}"
        );
    }
    assert_eq!(
        old.holdings.borrow().suspended_drives,
        vec!["session-1".to_string(), "session-2".to_string()]
    );

    let kept_leftover = old.overlay("session-1");
    let orphan_leftover = old.overlay("orphan");
    for path in [&kept_leftover, &orphan_leftover] {
        std::fs::create_dir_all(path.parent().expect("dir")).expect("dir");
        std::fs::write(path, vec![3u8; 4096]).expect("leftover");
    }
    std::fs::remove_file(old.overlay("session-2")).expect("losing session-2 overlay before restart");

    let standing = old.standing();
    old.runner.abort();
    let mut crashed_before_outbox = old.crashed(standing, false);
    assert_eq!(
        crashed_before_outbox.settle(SETTLE).await,
        ["box gone session-2 box-session-2"]
    );
    assert_eq!(
        crashed_before_outbox.holdings.borrow().suspended_drives,
        vec!["session-1".to_string()]
    );
    assert!(
        kept_leftover.exists(),
        "remove_leftovers keeps surviving suspended session directories"
    );
    assert!(
        !orphan_leftover.exists(),
        "remove_leftovers still deletes unrecorded orphan directories"
    );
    assert!(
        !crashed_before_outbox.vmm.session_dir("session-2").exists(),
        "the lost suspended session directory is cleared"
    );

    let standing = crashed_before_outbox.standing();
    crashed_before_outbox.runner.abort();
    let mut retried = crashed_before_outbox.crashed(standing, false);
    assert_eq!(
        retried.settle(SETTLE).await,
        ["box gone session-2 box-session-2"],
        "a restart before the channel outbox stores BoxGone reports the lost disk again"
    );
    retried
        .commands
        .send(Input::RetiredStored(
            "session-2".try_into().expect("session id"),
            "box-session-2".try_into().expect("box id"),
        ))
        .expect("confirming the durable outbox write");
    assert_eq!(retried.settle(SETTLE).await, Vec::<String>::new());

    let standing = retried.standing();
    retried.runner.abort();
    let mut after_stored = retried.crashed(standing, false);
    assert_eq!(
        after_stored.settle(SETTLE).await,
        Vec::<String>::new(),
        "after the channel outbox stores BoxGone, a later restart emits no duplicate"
    );
    assert_eq!(
        after_stored.holdings.borrow().suspended_drives,
        vec!["session-1".to_string()]
    );
}

fn write_pre_upgrade_channel(dir: &Path) {
    let channel_state: SupervisorChannelState = serde_json::from_value(json!({
        "received": 0,
        "sent": 3,
        "unacked": [
            {
                "type": "Frame",
                "seq": 1,
                "ack": 0,
                "message": {
                    "type": "BoxSuspended",
                    "sessionId": "session-suspended",
                    "boxId": "box-session-suspended",
                    "diskBytes": 4096
                }
            },
            {
                "type": "Frame",
                "seq": 2,
                "ack": 0,
                "message": {
                    "type": "BoxSuspended",
                    "sessionId": "session-gone",
                    "boxId": "box-session-gone",
                    "diskBytes": 4096
                }
            },
            {
                "type": "Frame",
                "seq": 3,
                "ack": 0,
                "message": {
                    "type": "BoxGone",
                    "sessionId": "session-gone",
                    "boxId": "box-session-gone"
                }
            }
        ]
    }))
    .expect("channel state");
    dir::write_json(&dir.join(dir::CHANNEL_FILE), &channel_state).expect("pre-upgrade channel.json");
}

#[tokio::test(start_paused = true)]
async fn upgrading_without_suspended_json_tracks_evidenced_disks_drops_orphans_and_reports_later_loss() {
    let mut old = host("upgrade-without-registry", 2, Harness::Echo, Boot::Works);
    old.welcome(52);
    old.turn("turn-live", "session-live", "one", Vec::new());
    old.settle_until("complete 1").await;
    let handover = old.ask_handover().await.expect("handover");

    let retained_overlay = old.overlay("session-suspended");
    let orphan_overlay = old.overlay("orphan");
    for (path, fill) in [(&retained_overlay, 9u8), (&orphan_overlay, 7u8)] {
        std::fs::create_dir_all(path.parent().expect("overlay dir")).expect("overlay dir");
        std::fs::write(path, vec![fill; 4096]).expect("overlay");
    }
    write_pre_upgrade_channel(&old.vmm.staging);

    let registry = old.vmm.staging.join("suspended.json");
    if registry.exists() {
        std::fs::remove_file(&registry).expect("simulating a previous supervisor without suspended.json");
    }

    let mut upgraded = old.successor(&handover);
    assert_eq!(
        upgraded.settle(SETTLE).await,
        Vec::<String>::new(),
        "upgrading with an existing retained overlay emits no BoxGone"
    );
    assert!(
        retained_overlay.exists(),
        "remove_leftovers keeps the retained overlay evidenced by channel.json"
    );
    assert!(
        !orphan_overlay.exists(),
        "remove_leftovers deletes a nonempty orphan overlay without suspend evidence"
    );
    assert_eq!(
        upgraded.holdings.borrow().suspended_drives,
        vec!["session-suspended".to_string()]
    );
    assert!(registry.exists(), "the upgrade writes suspended.json");

    let hold = serde_json::from_value(json!({
        "sessionId": "session-suspended",
        "boxId": "box-session-suspended",
        "boxRetention": "Auto",
        "idleSeconds": 60,
        "snapshotCurrent": true
    }))
    .expect("box hold");
    upgraded
        .commands
        .send(Input::Welcomed(52, Some(vec![hold])))
        .expect("welcome");
    let seen = upgraded.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-suspended box-session-suspended ")),
        "Welcome holds answer the adopted suspended box with BoxSuspended, never BoxGone: {seen:?}"
    );

    upgraded.discard("session-live");
    assert_eq!(
        upgraded.settle(SETTLE).await,
        ["box gone session-live box-session-live"]
    );

    std::fs::remove_file(&retained_overlay).expect("losing adopted overlay before restart");
    let standing = upgraded.standing();
    upgraded.runner.abort();
    let mut after_loss = upgraded.crashed(standing, false);
    assert_eq!(
        after_loss.settle(SETTLE).await,
        ["box gone session-suspended box-session-suspended"],
        "losing an overlay adopted during upgrade reports BoxGone for the original box"
    );
    assert_eq!(after_loss.holdings.borrow().suspended_drives, Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_handover_preserves_surviving_suspended_disks_and_reports_a_missing_one() {
    let mut old = host("suspended-handover", 2, Harness::Echo, Boot::Works);
    old.welcome(52);
    for session in ["session-1", "session-2"] {
        let overlay = old.overlay(session);
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![4u8; 4096]).expect("overlay");
        old.turn(&format!("turn-{session}"), session, "one", Vec::new());
        old.settle_until("complete 1").await;
        old.snapshot(session);
        assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);
        old.suspend(session);
        let seen = old.settle(SETTLE).await;
        assert!(
            matches!(seen.as_slice(), [frame] if frame.starts_with(&format!("box suspended {session} box-{session} "))),
            "{seen:?}"
        );
    }

    let handover = old.ask_handover().await.expect("handover");
    std::fs::remove_file(old.overlay("session-2")).expect("losing session-2 overlay during handover");
    let mut successor = old.successor(&handover);
    assert_eq!(successor.settle(SETTLE).await, ["box gone session-2 box-session-2"]);
    assert_eq!(
        successor.holdings.borrow().suspended_drives,
        vec!["session-1".to_string()]
    );
}

#[tokio::test(start_paused = true)]
async fn a_woken_box_that_fails_to_pause_deletes_its_dirty_overlay_and_forgets_its_suspended_record() {
    let mut host = host("wake-pause-failed", 1, Harness::Echo, Boot::DiesAtPause);
    host.welcome(52);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![5u8; 4096]).expect("overlay");

    host.suspend("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );
    assert_eq!(host.holdings.borrow().suspended_drives, vec!["session-1".to_string()]);

    host.turn_in_box("turn-2", "session-1", "box-session-1-woken", "two");
    assert_eq!(
        host.settle_until("box gone session-1 box-session-1-woken").await,
        [
            "claim turn-2",
            "line 1 two",
            "complete 1",
            "box gone session-1 box-session-1-woken"
        ]
    );
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert!(
        !overlay.exists(),
        "a box that died after running clears its dirty overlay"
    );
    let held = host.holdings.borrow().clone();
    assert_eq!(held.drives, Vec::<String>::new());
    assert_eq!(held.suspended_drives, Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn a_mid_turn_crash_after_wake_drops_the_stale_suspended_record_and_emits_only_the_woken_box_gone() {
    let mut old = host("wake-mid-turn-crash", 1, Harness::Gated, Boot::Works);
    old.welcome(52);
    let overlay = old.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");

    old.suspend("session-1");
    let seen = old.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );

    old.turn_in_box("turn-2", "session-1", "box-session-1-woken", "one\ntwo");
    assert_eq!(old.settle_until("line 1 one").await, ["claim turn-2", "line 1 one"]);
    let standing = old.standing();
    assert_eq!(standing.boxes.len(), 1);
    assert_eq!(standing.boxes[0].box_id.as_str(), "box-session-1-woken");

    old.runner.abort();
    let mut restarted = old.crashed(standing, false);
    let seen = restarted.settle(SETTLE).await;
    assert_eq!(seen.len(), 2, "{seen:?}");
    assert!(
        seen[0].starts_with(&format!("failed {}", TurnFailureReason::HarnessExited)),
        "{seen:?}"
    );
    assert_eq!(seen[1], "box gone session-1 box-session-1-woken");
    assert_eq!(restarted.holdings.borrow().suspended_drives, Vec::<String>::new());
    assert!(
        !overlay.exists(),
        "remove_leftovers deletes the crashed box's overlay instead of keeping it as suspended"
    );
}

#[tokio::test(start_paused = true)]
async fn welcome_holds_and_mismatched_box_commands_leave_a_suspended_disk_intact() {
    let mut host = host("suspended-holds-and-mismatch", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![7u8; 4096]).expect("overlay");

    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-1");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.suspend("session-1");
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "{seen:?}"
    );

    let hold = serde_json::from_value(json!({
        "sessionId": "session-1",
        "boxId": "box-session-1",
        "boxRetention": "Auto",
        "idleSeconds": 60,
        "snapshotCurrent": true
    }))
    .expect("box hold");
    host.commands
        .send(Input::Welcomed(52, Some(vec![hold])))
        .expect("welcome");
    let seen = host.settle(SETTLE).await;
    assert!(
        matches!(seen.as_slice(), [frame] if frame.starts_with("box suspended session-1 box-session-1 ")),
        "a Welcome hold for a retained suspended box answers BoxSuspended again, never BoxGone: {seen:?}"
    );

    let stale = || TeardownOrder {
        session_id: "session-1".try_into().expect("session id"),
        box_id: "box-stale".try_into().expect("box id"),
    };
    host.send(Command::Suspend(stale()));
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-stale"]);
    host.send(Command::Teardown(stale()));
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-stale"]);
    host.send(Command::Discard(stale()));
    assert_eq!(host.settle(SETTLE).await, ["box gone session-1 box-stale"]);
    assert!(
        overlay.exists(),
        "stale box commands keep the current suspended overlay"
    );
    assert_eq!(host.holdings.borrow().suspended_drives, vec!["session-1".to_string()]);
}

#[tokio::test(start_paused = true)]
async fn fresh_start_without_boxes_json_still_reconciles_suspended_json() {
    let mut old = host("suspended-no-boxes-json", 2, Harness::Echo, Boot::Works);
    old.welcome(52);
    for session in ["session-1", "session-2"] {
        let overlay = old.overlay(session);
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![8u8; 4096]).expect("overlay");
        old.suspend(session);
        let seen = old.settle(SETTLE).await;
        assert!(
            matches!(seen.as_slice(), [frame] if frame.starts_with(&format!("box suspended {session} box-{session} "))),
            "{seen:?}"
        );
    }
    std::fs::remove_file(old.overlay("session-2")).expect("losing session-2 overlay");
    let vmm = MemoryVmm {
        link: Arc::default(),
        log: Arc::default(),
        ..old.vmm.clone()
    };
    let store = old.store.clone();
    old.runner.abort();
    let mut fresh = start_host(vmm, store, 2, settings(), 120, None, Some(52), None, false);
    assert_eq!(fresh.settle(SETTLE).await, ["box gone session-2 box-session-2"]);
    assert_eq!(fresh.holdings.borrow().suspended_drives, vec!["session-1".to_string()]);
}

fn write_synced(path: &Path, mib: usize, byte: u8) {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).expect("parent dir");
    }
    let mut file = std::fs::File::create(path).expect("file");
    std::io::Write::write_all(&mut file, &vec![byte; mib * 1024 * 1024]).expect("writing bytes");
    file.sync_all().expect("syncing bytes");
}

fn disk_reading(at: tokio::time::Instant, total_mib: u64, free_mib: u64) -> Input {
    Input::Reading(Reading {
        at,
        memory_available_mib: 5000,
        memory_total_mib: 10_000,
        swap_in_pages_per_second: 0,
        memory_full_avg10: 0.0,
        disk: Disk {
            total_mib,
            free_mib,
            written_mib: 0,
            suspended_mib: 0,
        },
    })
}

fn dir_blocks(dir: &Path) -> u64 {
    let entries = match std::fs::read_dir(dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return 0,
        Err(error) => panic!("reading {}: {error}", dir.display()),
    };
    let mut total = 0u64;
    for entry in entries {
        let path = entry.expect("dir entry").path();
        let metadata = match std::fs::symlink_metadata(&path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => panic!("reading {}: {error}", path.display()),
        };
        if metadata.is_dir() {
            total = total.saturating_add(dir_blocks(&path));
        } else {
            total = total.saturating_add(metadata.blocks());
        }
    }
    total
}

fn proc_fixture(name: &str) -> PathBuf {
    let dir = staging(name);
    std::fs::create_dir_all(dir.join("pressure")).expect("proc dir");
    std::fs::write(
        dir.join("meminfo"),
        "MemTotal:       10240000 kB\nMemAvailable:    5120000 kB\n",
    )
    .expect("meminfo");
    std::fs::write(dir.join("vmstat"), "pswpin 0\n").expect("vmstat");
    std::fs::write(
        dir.join("pressure/memory"),
        "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
    )
    .expect("pressure");
    dir
}

async fn tick_reading(host: &Host, proc_dir: &Path) {
    tokio::time::advance(Duration::from_secs(1)).await;
    let mut reading = Reading::read(proc_dir, &host.vmm.staging, tokio::time::Instant::now(), 0).expect("reading");
    assert!(reading.disk.total_mib > 0);
    reading.disk = host.vmm.disk(&[]).expect("bounded disk");
    host.commands
        .send(Input::Reading(reading))
        .expect("the lifecycle reads");
}

#[tokio::test(start_paused = true)]
async fn disk_low_evicts_suspended_disks_in_lru_order_one_per_reading_until_it_clears_with_no_cap() {
    let mut host = host("disk-low-evict-lru", 1, Harness::Echo, Boot::Works);
    host.welcome(57);
    let proc_dir = proc_fixture("disk-low-evict-lru-proc");
    let data_dir = host.vmm.staging.clone();

    let sessions: Vec<String> = (1u32..=12).map(|index| format!("session-{index:02}")).collect();
    let mut expected = BTreeMap::new();
    for (index, session) in sessions.iter().enumerate() {
        let overlay = host.overlay(session);
        write_synced(&overlay, 2, u8::try_from(index + 1).expect("byte"));
        let bytes = super::disk_bytes(&overlay)
            .expect("reading overlay bytes")
            .expect("nonempty overlay");
        expected.insert(session.clone(), bytes);
        host.turn(&format!("turn-{session}"), session, "one", Vec::new());
        host.settle_until("complete 1").await;
        host.snapshot(session);
        assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
        host.suspend(session);
        assert_eq!(
            host.settle(SETTLE).await,
            [format!("box suspended {session} box-{session} {bytes}")]
        );
    }

    *host.vmm.bounded_disk_mib.lock().expect("bounded") = Some(100);
    tokio::time::advance(Duration::from_hours(24)).await;
    for _ in 0..3 {
        tick_reading(&host, &proc_dir).await;
    }
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert_eq!(host.holdings.borrow().suspended_drives.len(), 12);

    *host.vmm.bounded_disk_mib.lock().expect("unbounded for wake") = None;
    host.turn("turn-wake-02", "session-02", "two", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-02");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    host.suspend("session-02");
    assert_eq!(
        host.settle(SETTLE).await,
        [format!(
            "box suspended session-02 box-session-02 {}",
            expected["session-02"]
        )]
    );

    *host.vmm.bounded_disk_mib.lock().expect("bounded") = Some(100);
    let filler = data_dir.join("filler.bin");
    write_synced(&filler, 69, 7);
    assert_eq!(host.vmm.disk(&[]).expect("filled disk").free_mib, 7);
    for evicted in ["session-01", "session-03"] {
        tick_reading(&host, &proc_dir).await;
        let want = format!("suspended disk evicted {evicted} box-{evicted} {}", expected[evicted]);
        assert_eq!(host.settle(SETTLE).await, [want]);
        assert!(!host.overlay(evicted).exists());
    }
    assert_eq!(host.vmm.disk(&[]).expect("cleared disk").free_mib, 11);
    tick_reading(&host, &proc_dir).await;
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert_eq!(host.holdings.borrow().suspended_drives.len(), 10);

    write_synced(&filler, 91, 9);
    assert_eq!(host.vmm.disk(&[]).expect("full disk").free_mib, 0);
    let rest: Vec<String> = (4u32..=12)
        .map(|index| format!("session-{index:02}"))
        .chain(["session-02".to_string()])
        .collect();
    for evicted in rest {
        tick_reading(&host, &proc_dir).await;
        let want = format!("suspended disk evicted {evicted} box-{evicted} {}", expected[&evicted]);
        assert_eq!(host.settle(SETTLE).await, [want]);
        assert!(!host.overlay(&evicted).exists());
    }
    assert_eq!(host.vmm.disk(&[]).expect("reclaimed disk").free_mib, 9);
    assert_eq!(host.holdings.borrow().suspended_drives, Vec::<String>::new());
    tick_reading(&host, &proc_dir).await;
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    std::fs::remove_dir_all(&data_dir).expect("cleaning up pressure test data");
    std::fs::remove_dir_all(&proc_dir).expect("cleaning up proc fixture");
}

#[tokio::test(start_paused = true)]
async fn a_burst_of_queued_disk_low_readings_stops_evicting_once_the_first_reclaim_clears_pressure() {
    let mut host = host("disk-low-burst", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    *host.vmm.bounded_disk_mib.lock().expect("bounded") = Some(50);
    let mut expected = BTreeMap::new();
    for (index, session) in ["session-1", "session-2", "session-3"].iter().enumerate() {
        let overlay = host.overlay(session);
        write_synced(&overlay, 2, u8::try_from(index + 1).expect("byte"));
        let bytes = super::disk_bytes(&overlay)
            .expect("reading overlay bytes")
            .expect("nonempty overlay");
        expected.insert((*session).to_string(), bytes);
        host.suspend(session);
        assert_eq!(
            host.settle(SETTLE).await,
            [format!("box suspended {session} box-{session} {bytes}")]
        );
    }

    let data_dir = host.vmm.staging.clone();
    let filler = data_dir.join("filler.bin");
    write_synced(&filler, 40, 7);
    let start = tokio::time::Instant::now();
    for second in 1..=3 {
        host.commands
            .send(disk_reading(start + Duration::from_secs(second), 50, 4))
            .expect("queued disk low");
    }
    assert_eq!(
        host.settle(SETTLE).await,
        [format!(
            "suspended disk evicted session-1 box-session-1 {}",
            expected["session-1"]
        )]
    );
    assert!(!host.overlay("session-1").exists());
    assert!(host.overlay("session-2").exists());
    assert!(host.overlay("session-3").exists());

    write_synced(&filler, 45, 9);
    let before_stop = tokio::time::Instant::now();
    tokio::time::advance(Duration::from_secs(5)).await;
    host.commands
        .send(disk_reading(before_stop + Duration::from_secs(3), 50, 1))
        .expect("queued stale reading 1");
    host.commands
        .send(disk_reading(before_stop + Duration::from_secs(4), 50, 1))
        .expect("queued stale reading 2");
    assert_eq!(
        host.settle(SETTLE).await,
        [format!(
            "suspended disk evicted session-2 box-session-2 {}",
            expected["session-2"]
        )]
    );
    assert!(!host.overlay("session-2").exists());
    assert!(host.overlay("session-3").exists());

    tokio::time::advance(Duration::from_secs(1)).await;
    host.commands
        .send(disk_reading(tokio::time::Instant::now(), 50, 3))
        .expect("fresh reading after eviction");
    assert_eq!(
        host.settle(SETTLE).await,
        [format!(
            "suspended disk evicted session-3 box-session-3 {}",
            expected["session-3"]
        )]
    );
    assert!(!host.overlay("session-3").exists());
    std::fs::remove_dir_all(&data_dir).expect("cleaning up burst test data");
}

#[tokio::test(start_paused = true)]
async fn a_stale_disk_low_backlog_spanning_the_hold_window_never_stops_a_live_box_after_reclaim() {
    let mut host = host("disk-low-backlog-live", 1, Harness::StallsAfterFirstLine, Boot::Works);
    host.welcome(52);
    let mut expected = BTreeMap::new();
    for (index, session) in ["session-1", "session-2"].iter().enumerate() {
        let overlay = host.overlay(session);
        write_synced(&overlay, 2, u8::try_from(index + 1).expect("byte"));
        let bytes = super::disk_bytes(&overlay)
            .expect("reading overlay bytes")
            .expect("nonempty overlay");
        expected.insert((*session).to_string(), bytes);
        host.suspend(session);
        assert_eq!(
            host.settle(SETTLE).await,
            [format!("box suspended {session} box-{session} {bytes}")]
        );
    }

    host.turn("turn-live", "session-live", "one\ntwo", Vec::new());
    assert_eq!(host.settle_until("line 1 one").await, ["claim turn-live", "line 1 one"]);

    let data_dir = host.vmm.staging.clone();
    write_synced(&data_dir.join("filler.bin"), 42, 7);
    *host.vmm.bounded_disk_mib.lock().expect("bounded") = Some(50);

    let start = tokio::time::Instant::now();
    for second in 0..=12 {
        host.commands
            .send(disk_reading(start + Duration::from_secs(second), 50, 4))
            .expect("queued backlog disk low");
    }
    assert_eq!(
        host.settle(SETTLE).await,
        [format!(
            "suspended disk evicted session-1 box-session-1 {}",
            expected["session-1"]
        )]
    );
    assert!(!host.overlay("session-1").exists());
    assert!(host.overlay("session-2").exists());
    assert!(!*host.deteriorated.borrow_and_update());
    assert_eq!(host.holdings.borrow().drives, vec!["session-live".to_string()]);
    std::fs::remove_dir_all(&data_dir).expect("cleaning up backlog test data");
}

#[tokio::test(start_paused = true)]
async fn restart_finishes_pending_eviction_and_replays_suspended_disk_evicted_until_channel_stores_it() {
    let mut old = host("disk-low-evict-restart", 2, Harness::Echo, Boot::Works);
    old.welcome(52);
    let mut expected = BTreeMap::new();
    for (index, session) in ["session-1", "session-2"].iter().enumerate() {
        let overlay = old.overlay(session);
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![u8::try_from(index + 1).expect("byte"); 4096]).expect("overlay");
        let bytes = super::disk_bytes(&overlay)
            .expect("reading overlay bytes")
            .expect("nonempty overlay");
        expected.insert((*session).to_string(), bytes);
        old.suspend(session);
        assert_eq!(
            old.settle(SETTLE).await,
            [format!("box suspended {session} box-{session} {bytes}")]
        );
    }

    let reserve = old.vmm.staging.join(super::EVICT_RESERVE_FILE);
    assert!(
        std::fs::metadata(&reserve)
            .expect("evict reserve")
            .blocks()
            .saturating_mul(512)
            >= super::EVICT_RESERVE_DISK_BYTES
    );
    *old.vmm.free_disk.lock().expect("free disk") = Ok(0);
    old.commands
        .send(disk_reading(tokio::time::Instant::now(), 100_000, 0))
        .expect("disk low at zero free space");
    let frame = format!(
        "suspended disk evicted session-1 box-session-1 {}",
        expected["session-1"]
    );
    assert_eq!(old.settle(SETTLE).await, [frame.as_str()]);
    assert!(!old.overlay("session-1").exists());
    assert!(
        reserve.exists(),
        "the eviction reserve is replenished after freeing the overlay"
    );

    let standing = old.standing();
    old.runner.abort();
    let mut restarted = old.crashed(standing.clone(), false);
    assert_eq!(restarted.settle(SETTLE).await, [frame.as_str()]);
    assert_eq!(
        restarted.holdings.borrow().suspended_drives,
        vec!["session-2".to_string()]
    );

    let overlay = restarted.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![1u8; 4096]).expect("unfinished overlay before crash");
    restarted.runner.abort();
    let mut finished = restarted.crashed(standing.clone(), false);
    assert_eq!(finished.settle(SETTLE).await, [frame]);
    assert!(
        !finished.overlay("session-1").exists(),
        "restart finishes deleting the overlay for a persisted eviction intent"
    );

    finished
        .commands
        .send(Input::RetiredStored(
            "session-1".try_into().expect("session id"),
            "box-session-1".try_into().expect("box id"),
        ))
        .expect("confirming durable channel store");
    assert_eq!(finished.settle(SETTLE).await, Vec::<String>::new());

    finished.runner.abort();
    let mut after_stored = finished.crashed(standing, false);
    assert_eq!(after_stored.settle(SETTLE).await, Vec::<String>::new());
    assert_eq!(
        after_stored.holdings.borrow().suspended_drives,
        vec!["session-2".to_string()]
    );
}

#[tokio::test(start_paused = true)]
async fn a_handed_over_warm_box_keeps_its_last_turn_time_when_it_suspends_after_a_newer_box() {
    let mut old = host("disk-low-handover-warm-lru", 2, Harness::Echo, Boot::Works);
    old.welcome(52);
    for (session, idle_seconds) in [("session-warm", 600u32), ("session-newer", 60u32)] {
        let overlay = old.overlay(session);
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![6u8; 4096]).expect("overlay");
        let mut turn = old.box_turn(&format!("turn-{session}"), session, "one", Vec::new(), 300);
        turn.idle_seconds = NonZeroU32::new(idle_seconds);
        old.send(Command::Turn(Box::new(turn)));
        old.settle_until("complete 1").await;
        old.snapshot(session);
        assert_eq!(old.settle_until("snapshot done").await, ["snapshot done"]);
    }
    let warm_bytes = super::disk_bytes(&old.overlay("session-warm"))
        .expect("reading warm bytes")
        .expect("nonempty warm overlay");
    old.suspend("session-newer");
    let newer = old.settle(SETTLE).await;
    assert!(
        matches!(newer.as_slice(), [frame] if frame.starts_with("box suspended session-newer box-session-newer ")),
        "{newer:?}"
    );

    let handover = old.ask_handover().await.expect("handover");
    let mut successor = old.successor(&handover);
    successor.welcome(52);
    successor.suspend("session-warm");
    assert_eq!(
        successor.settle(SETTLE).await,
        [format!("box suspended session-warm box-session-warm {warm_bytes}")]
    );

    *successor.vmm.free_disk.lock().expect("free disk") = Ok(9_000);
    successor
        .commands
        .send(disk_reading(tokio::time::Instant::now(), 100_000, 9_000))
        .expect("disk low");
    assert_eq!(
        successor.settle(SETTLE).await,
        [format!(
            "suspended disk evicted session-warm box-session-warm {warm_bytes}"
        )]
    );
    assert!(!successor.overlay("session-warm").exists());
    assert!(successor.overlay("session-newer").exists());
}

#[tokio::test(start_paused = true)]
async fn disk_low_orders_eviction_by_last_turn_even_when_a_shorter_idle_suspends_first() {
    let mut host = host("disk-low-idle-order", 2, Harness::Echo, Boot::Works);
    host.welcome(52);
    for (session, idle_seconds) in [("session-older", 600u32), ("session-newer", 60u32)] {
        let overlay = host.overlay(session);
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![3u8; 4096]).expect("overlay");
        let mut turn = host.box_turn(&format!("turn-{session}"), session, "one", Vec::new(), 300);
        turn.idle_seconds = NonZeroU32::new(idle_seconds);
        host.send(Command::Turn(Box::new(turn)));
        host.settle_until("complete 1").await;
        host.snapshot(session);
        assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);
    }

    let newer = host.settle(Duration::from_secs(61)).await;
    assert!(
        matches!(newer.as_slice(), [frame] if frame.starts_with("box suspended session-newer box-session-newer ")),
        "{newer:?}"
    );
    let older = host.settle(Duration::from_mins(9)).await;
    assert!(
        matches!(older.as_slice(), [frame] if frame.starts_with("box suspended session-older box-session-older ")),
        "{older:?}"
    );
    let older_bytes = super::disk_bytes(&host.overlay("session-older"))
        .expect("reading older bytes")
        .expect("nonempty older overlay");

    *host.vmm.free_disk.lock().expect("free disk") = Ok(9_000);
    host.commands
        .send(disk_reading(tokio::time::Instant::now(), 100_000, 9_000))
        .expect("the lifecycle reads");
    assert_eq!(
        host.settle(SETTLE).await,
        [format!(
            "suspended disk evicted session-older box-session-older {older_bytes}"
        )]
    );
    assert!(!host.overlay("session-older").exists());
    assert!(host.overlay("session-newer").exists());
}

#[tokio::test(start_paused = true)]
async fn memory_pressure_waking_boxes_and_handover_do_not_evict_suspended_disks() {
    let mut host = host("disk-low-guards", 2, Harness::StallsAfterFirstLine, Boot::Works);
    host.welcome(52);
    for session in ["session-1", "session-2", "session-3"] {
        let overlay = host.overlay(session);
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![4u8; 4096]).expect("overlay");
        host.suspend(session);
        let seen = host.settle(SETTLE).await;
        assert!(
            matches!(seen.as_slice(), [frame] if frame.starts_with(&format!("box suspended {session} box-{session} "))),
            "{seen:?}"
        );
    }
    let bytes_2 = super::disk_bytes(&host.overlay("session-2"))
        .expect("reading session-2 bytes")
        .expect("nonempty overlay");
    let start = tokio::time::Instant::now();
    for second in 0..=10 {
        host.commands
            .send(Input::Reading(Reading {
                at: start + Duration::from_secs(second),
                memory_available_mib: 500,
                memory_total_mib: 10_000,
                swap_in_pages_per_second: 2000,
                memory_full_avg10: 12.0,
                disk: Disk {
                    total_mib: 100_000,
                    free_mib: 50_000,
                    written_mib: 0,
                    suspended_mib: 0,
                },
            }))
            .expect("the lifecycle reads");
    }
    tokio::time::timeout(SETTLE, host.deteriorated.changed())
        .await
        .expect("memory pressure deteriorates the host")
        .expect("the lifecycle runs");
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    for second in 11..=71 {
        host.commands
            .send(disk_reading(start + Duration::from_secs(second), 100_000, 50_000))
            .expect("the lifecycle reads");
    }
    tokio::time::timeout(SETTLE, host.deteriorated.changed())
        .await
        .expect("calm readings recover")
        .expect("the lifecycle runs");

    host.turn("turn-wake-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(
        host.settle_until("line 1 one").await,
        ["claim turn-wake-1", "line 1 one"]
    );
    *host.vmm.free_disk.lock().expect("free disk") = Ok(9_000);
    host.commands
        .send(disk_reading(start + Duration::from_secs(72), 100_000, 9_000))
        .expect("the lifecycle reads");
    assert_eq!(
        host.settle(SETTLE).await,
        [format!("suspended disk evicted session-2 box-session-2 {bytes_2}")]
    );
    assert!(host.overlay("session-1").exists());
    assert!(!host.overlay("session-2").exists());
    assert!(host.overlay("session-3").exists());

    let handover = host.ask_handover().await.expect("handover");
    assert_eq!(handover.boxes.len(), 1);
    host.commands
        .send(disk_reading(start + Duration::from_secs(73), 100_000, 9_000))
        .expect("the lifecycle reads");
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert!(host.overlay("session-3").exists());
}

#[tokio::test(start_paused = true)]
async fn disk_low_clears_missing_records_as_box_gone_and_prefers_suspended_disks_over_live_boxes() {
    let mut host = host("disk-low-live-and-missing", 1, Harness::Echo, Boot::Works);
    host.welcome(52);
    let mut expected = BTreeMap::new();
    for session in ["session-00", "session-01", "session-02"] {
        let overlay = host.overlay(session);
        std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
        std::fs::write(&overlay, vec![5u8; 4096]).expect("overlay");
        let bytes = super::disk_bytes(&overlay)
            .expect("reading overlay bytes")
            .expect("nonempty overlay");
        expected.insert(session.to_string(), bytes);
        host.suspend(session);
        assert_eq!(
            host.settle(SETTLE).await,
            [format!("box suspended {session} box-{session} {bytes}")]
        );
    }
    std::fs::remove_file(host.overlay("session-00")).expect("missing overlay");

    host.turn("turn-live", "session-live", "one", Vec::new());
    host.settle_until("complete 1").await;
    host.snapshot("session-live");
    assert_eq!(host.settle_until("snapshot done").await, ["snapshot done"]);

    *host.vmm.free_disk.lock().expect("free disk") = Ok(9_000);
    let start = tokio::time::Instant::now();
    host.commands
        .send(disk_reading(start, 100_000, 9_000))
        .expect("disk low at t=0");
    assert_eq!(
        host.settle(SETTLE).await,
        [
            "box gone session-00 box-session-00".to_string(),
            format!(
                "suspended disk evicted session-01 box-session-01 {}",
                expected["session-01"]
            )
        ]
    );
    host.commands
        .send(disk_reading(start + Duration::from_secs(10), 100_000, 9_000))
        .expect("disk low at hold boundary");
    assert_eq!(
        host.settle(SETTLE).await,
        [format!(
            "suspended disk evicted session-02 box-session-02 {}",
            expected["session-02"]
        )]
    );
    assert!(*host.deteriorated.borrow_and_update());
    assert_eq!(host.holdings.borrow().drives, vec!["session-live".to_string()]);
    assert_eq!(host.holdings.borrow().suspended_drives, Vec::<String>::new());

    host.commands
        .send(disk_reading(start + Duration::from_secs(11), 100_000, 9_000))
        .expect("disk low after suspended disks are exhausted");
    assert_eq!(
        host.settle_until("box gone session-live box-session-live").await,
        ["box gone session-live box-session-live"]
    );
}

#[tokio::test(start_paused = true)]
async fn on_channel_58_a_paused_box_marked_clean_stays_past_any_idle_time() {
    let mut host = host("idle-58", 1, Harness::Echo, Boot::Works);
    host.idle_seconds = NonZeroU32::new(60).expect("one minute");
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![5u8; 4096]).expect("overlay");
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle(SETTLE).await;
    host.log();

    let hold = serde_json::from_value(json!({
        "sessionId": "session-1",
        "boxId": "box-session-1",
        "snapshotCurrent": true
    }))
    .expect("box hold");
    host.commands
        .send(Input::Welcomed(58, Some(vec![hold])))
        .expect("welcome");
    host.settle(SETTLE).await;
    assert!(!host.standing().boxes[0].dirty);

    assert_eq!(host.settle(Duration::from_mins(10)).await, Vec::<String>::new());
    assert_eq!(host.log(), Vec::<String>::new());
    assert_eq!(host.standing().boxes.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn on_channel_58_pressure_stops_no_box_and_the_deteriorated_host_still_refuses_a_turn() {
    let mut host = host("pressure-58", 2, Harness::StallsAfterFirstLine, Boot::Works);
    host.welcome(58);
    host.turn("turn-1", "session-1", "one\ntwo", Vec::new());
    assert_eq!(host.settle_until("line 1 one").await, ["claim turn-1", "line 1 one"]);
    host.log();
    let start = tokio::time::Instant::now();
    for second in 0..=20 {
        host.commands
            .send(Input::Reading(Reading {
                at: start + Duration::from_secs(second),
                memory_available_mib: 5000,
                memory_total_mib: 10_000,
                swap_in_pages_per_second: 0,
                memory_full_avg10: 12.0,
                disk: Disk {
                    total_mib: 100_000,
                    free_mib: 50_000,
                    written_mib: 0,
                    suspended_mib: 0,
                },
            }))
            .expect("the lifecycle reads");
    }
    tokio::time::timeout(SETTLE, host.deteriorated.changed())
        .await
        .expect("ten tripped seconds deteriorate the host")
        .expect("the lifecycle runs");
    assert!(*host.deteriorated.borrow_and_update());
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert_eq!(host.log(), Vec::<String>::new(), "no box stops");

    host.turn("turn-2", "session-2", "cold", Vec::new());
    let cold = format!(
        "failed {}: this host is under memory or disk pressure and took no turn turn-2; the control plane offers it again once this host is healthy",
        TurnFailureReason::HostDegraded
    );
    assert_eq!(host.settle_until(&cold).await, [cold]);
}

#[tokio::test(start_paused = true)]
async fn on_channel_58_a_full_pool_refuses_with_pool_exhausted_and_keeps_its_idle_box() {
    let mut host = host("full-pool-58", 1, Harness::Echo, Boot::Works);
    let overlay = host.overlay("session-1");
    std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
    std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");
    host.turn("turn-1", "session-1", "one", Vec::new());
    host.settle_until("complete 1").await;
    let hold = serde_json::from_value(json!({
        "sessionId": "session-1",
        "boxId": "box-session-1",
        "snapshotCurrent": true
    }))
    .expect("box hold");
    host.commands
        .send(Input::Welcomed(58, Some(vec![hold])))
        .expect("welcome");
    host.settle(SETTLE).await;
    host.log();

    host.turn("turn-2", "session-2", "two", Vec::new());
    let refused = host.settle(SETTLE).await;
    assert!(
        matches!(
            refused.as_slice(),
            [line] if line.starts_with(&format!("failed {}", TurnFailureReason::PoolExhausted))
                && line.contains("this host's 1 boxes hold 4096 MiB of the 4096 MiB it gives boxes, so a box of 4096 MiB does not fit")
        ),
        "{refused:?}"
    );
    assert_eq!(host.log(), Vec::<String>::new(), "the idle box keeps running");
    assert!(overlay.exists());
}

#[tokio::test(start_paused = true)]
async fn on_channel_58_disk_low_keeps_every_suspended_disk() {
    let mut host = host("disk-low-58", 1, Harness::Echo, Boot::Works);
    host.welcome(58);
    *host.vmm.bounded_disk_mib.lock().expect("bounded") = Some(50);
    for (index, session) in ["session-1", "session-2", "session-3"].iter().enumerate() {
        let overlay = host.overlay(session);
        write_synced(&overlay, 2, u8::try_from(index + 1).expect("byte"));
        let bytes = super::disk_bytes(&overlay)
            .expect("reading overlay bytes")
            .expect("nonempty overlay");
        host.suspend(session);
        assert_eq!(
            host.settle(SETTLE).await,
            [format!("box suspended {session} box-{session} {bytes}")]
        );
    }

    let data_dir = host.vmm.staging.clone();
    write_synced(&data_dir.join("filler.bin"), 40, 7);
    host.commands
        .send(disk_reading(
            tokio::time::Instant::now() + Duration::from_secs(1),
            50,
            4,
        ))
        .expect("disk low");
    assert_eq!(host.settle(SETTLE).await, Vec::<String>::new());
    assert_eq!(
        host.holdings.borrow().suspended_drives,
        ["session-1", "session-2", "session-3"]
    );
    std::fs::remove_dir_all(&data_dir).expect("cleaning up disk test data");
}

#[tokio::test(start_paused = true)]
async fn a_host_restarting_under_disk_pressure_keeps_its_suspended_disk_through_a_late_channel_58_welcome() {
    let mut old = host("disk-low-restart-58", 1, Harness::Echo, Boot::Works);
    old.welcome(58);
    *old.vmm.bounded_disk_mib.lock().expect("bounded") = Some(50);
    let overlay = old.overlay("session-1");
    write_synced(&overlay, 2, 1);
    let bytes = super::disk_bytes(&overlay)
        .expect("reading overlay bytes")
        .expect("nonempty overlay");
    old.suspend("session-1");
    assert_eq!(
        old.settle(SETTLE).await,
        [format!("box suspended session-1 box-session-1 {bytes}")]
    );
    let handover = old.ask_handover().await.expect("the boxes are handed over");
    let mut new = old.successor_welcomed(&handover, None);

    let data_dir = new.vmm.staging.clone();
    write_synced(&data_dir.join("filler.bin"), 44, 7);
    new.commands
        .send(disk_reading(
            tokio::time::Instant::now() + Duration::from_secs(1),
            50,
            4,
        ))
        .expect("disk low before the welcome");
    assert_eq!(new.settle(SETTLE).await, Vec::<String>::new());
    assert!(overlay.exists(), "no welcome yet, so the disk stays");

    new.welcome(58);
    new.commands
        .send(disk_reading(
            tokio::time::Instant::now() + Duration::from_secs(2),
            50,
            4,
        ))
        .expect("disk low after the welcome");
    assert_eq!(new.settle(SETTLE).await, Vec::<String>::new());
    assert!(overlay.exists(), "channel 58 leaves the disk to the control plane");
    assert_eq!(new.holdings.borrow().suspended_drives, ["session-1"]);
    std::fs::remove_dir_all(&data_dir).expect("cleaning up disk test data");
}
