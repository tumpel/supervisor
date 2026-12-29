use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::io::BufWriter;
use std::num::{NonZeroU32, NonZeroU64};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, FixedOffset};
use futures_util::TryStreamExt;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{oneshot, watch, Mutex, OnceCell};
use tokio::task::{AbortHandle, JoinHandle};
use tokio::time::{timeout, timeout_at, Instant};
use tracing::Instrument;
use tumpel_channel::{Backoff, Key, SnapshotAnswer};
use tumpel_protocol::types::{
    BoxBudgets, BoxRetention, ChannelBoxGone, ChannelBoxGoneType, ChannelBoxHold, ChannelBoxSuspended,
    ChannelBoxSuspendedType, ChannelBoxTeardownFailed, ChannelBoxTeardownFailedType, ChannelBoxTeardownFailureReason,
    ChannelDispatchGrant, ChannelHostMessage, ChannelPersonaFileDownload, ChannelPrebuildLayerDownload,
    ChannelRestoreChunks, ChannelRestoreChunksType, ChannelRestoreDownloads, ChannelSnapshotCapture,
    ChannelSnapshotDone, ChannelSnapshotDoneType, ChannelSnapshotDownload, ChannelSnapshotFailed,
    ChannelSnapshotFailedType, ChannelSnapshotFailureReason, ChannelSnapshotFormat, ChannelSnapshotRequest,
    ChannelSuspendedDiskEvicted, ChannelSuspendedDiskEvictedType, ChannelToolDownload, ChannelTurnComplete,
    ChannelTurnCompleteType, ChannelTurnCompleteWarning, ChannelTurnFailed, ChannelTurnFailedType,
    ChannelTurnImageFetching, ChannelTurnImageFetchingType, ChannelTurnLines, ChannelTurnLinesType, ChannelTurnReady,
    ChannelTurnReadyType, ChannelTurnRepositoryCloneFailed, ChannelTurnRepositoryCloneFailedType,
    ChannelTurnRepositoryReady, ChannelTurnRepositoryReadyType, ChannelTurnSteer, CredentialText, DisplayName,
    EmailAddress, EntityId, GuestHarnessProtocol, GuestHello, GuestInput, GuestMessage, GuestProtocol,
    GuestSnapshotCapture, GuestSnapshotCaptureType, GuestSnapshotFailureReason, GuestSnapshotWritten, GuestTurnCancel,
    GuestTurnCancelType, GuestTurnLine, GuestTurnStart, GuestTurnStartPrebuildCommitSha, GuestTurnStartType, ModelName,
    Prompt, RepositoryCloneFailureCause, RepositoryUrl, Sequence, Sha256Digest, SupervisorHandover,
    SupervisorHandoverBox, SupervisorHandoverBoxState, SupervisorHandoverCommand, SupervisorHandoverDiscard,
    SupervisorHandoverDiscardKind, SupervisorHandoverMachine, SupervisorHandoverSnapshot,
    SupervisorHandoverSnapshotKind, SupervisorHandoverTeardown, SupervisorHandoverTeardownKind, SupervisorHandoverTurn,
    SupervisorHandoverTurnError, SupervisorHandoverTurnKind, SupervisorHandoverTurnTelemetry, SupervisorHandoverWarm,
    SupervisorHandoverWarmKind, TurnFailureReason,
};

use crate::boot::{self, Boot, BootOrder, Caches, Hold, Holds};
use crate::bounded::{bounded, reported};
use crate::dir;
use crate::exchange::{part_number, Answer, Answers, Cancels, DIGESTS_PER_PART};
use crate::firecracker::{scope_of, BOX_SLICE, OVERLAY_DRIVE, PREBUILD_LAYER};
use crate::harness_result::{error_result, exit_result, responds, turn_end};
use crate::images;
use crate::layers::{self, LayerCache};
use crate::line::{Harnesses, Head, Line, Orders};
use crate::persona_files::Attachments;
use crate::pool::{mib, reserve_mib, restore_charge_mib, Charge, Disk, Held, PoolExhausted, Size, Tally, Tap, TapPool};
use crate::pressure::{disk_low, Health, Reading, Signal, CALM, HOLD};
use crate::snapshot::{
    assemble, decode_layout, decode_root, fetches, lacking, restore_parts, unpack, write_restore, write_stream,
    ChunkCache, Fetch, Kind, Layout, Place, Span,
};
use crate::store::{counted, jitter, transfer, GaveUp, Store, TransferError, Unrenewable};
use crate::telemetry::{self, BoxGuest, Phase};

pub(crate) mod setup;

pub use setup::{SetupCommand, SetupInput, SetupOrder};

const TRANSFERS: usize = 16;
const CHUNKS: &str = "chunks";
const HANDOVER_REPORT_ALLOWANCE: Duration = Duration::from_secs(60);
const HANDING_OVER: &str = "is handing its boxes to a new supervisor binary";
const CANCEL_END: Duration = Duration::from_secs(10);
const RESTORE_BYTES_PER_SECOND: u64 = 32 * 1024 * 1024;
const RESTORE_ENTRIES_PER_SECOND: u64 = 2_000;
const OVERLAY_BYTES_PER_INODE: u64 = 16 * 1024;
const TAR_ENTRY_OVERHEAD: u64 = 4 * 1024;
const TAR_TRAILER: u64 = 10 * 1024;
const GO_WAIT: Duration = Duration::from_secs(30);
const SNAPSHOT_CAPTURE_GUEST_PROTOCOL: u32 = 20;
const OPTIONAL_MODEL_GUEST_PROTOCOL: u32 = 23;
const STEER_GUEST_PROTOCOL: u32 = 24;
const SNAPSHOT_OBJECT: &str = "snapshot";
const HANDOVER_SUSPEND_KIND: &str = "Suspend";
const SUSPENDED_FILE: &str = "suspended.json";
const EVICT_RESERVE_FILE: &str = "evict.reserve";
const EVICT_RESERVE_BYTES: usize = 256 * 1024;
const EVICT_RESERVE_DISK_BYTES: u64 = 256 * 1024;
pub(crate) const RESTORE_RECORD_BYTES: u64 = 10 * 1024;
pub type RestoreRecord = (u64, Instant);

fn restore_budget(floor: Duration, bytes: u64, entries: u64) -> Duration {
    floor
        + Duration::from_secs(bytes.div_ceil(RESTORE_BYTES_PER_SECOND))
        + Duration::from_secs(entries.div_ceil(RESTORE_ENTRIES_PER_SECOND))
}

fn box_size(value: Option<i32>, turn_id: &EntityId, size: &str, setting: &str) -> Result<Option<NonZeroU32>, String> {
    positive_mib(value).map_err(|mib| {
        format!(
            "turn {} asks for {size} of {mib} MiB, which is not a positive size; set {setting}",
            **turn_id
        )
    })
}

fn positive_mib(value: Option<i32>) -> Result<Option<NonZeroU32>, i32> {
    value.map(|value| mib(value.into()).ok_or(value)).transpose()
}

type Totals = (u64, u64);

fn restore_size(named: &str, layout: &Layout, overlay: u64) -> Result<Totals, String> {
    let manifest = match layout {
        Layout::Files(manifest) => manifest,
        Layout::Stream(chunks) => return Ok((chunks.iter().map(|place| u64::from(place.length)).sum(), 0)),
    };
    let bytes = manifest
        .values()
        .map(|stored| match stored.entry.kind {
            Kind::File { size } => size,
            _ => 0,
        })
        .fold(0, u64::saturating_add);
    fits(named, (bytes, manifest.len() as u64), overlay)
}

fn work_archive_bound(overlay: u64) -> u64 {
    overlay + overlay / OVERLAY_BYTES_PER_INODE * TAR_ENTRY_OVERHEAD + TAR_TRAILER
}

fn fits(named: &str, (bytes, entries): Totals, overlay: u64) -> Result<Totals, String> {
    if bytes > overlay {
        return Err(format!(
            "{named} holds {bytes} bytes, more than the {overlay} bytes of the box's disk; raise the persona's boxDiskMib or start a new session"
        ));
    }
    let inodes = overlay / OVERLAY_BYTES_PER_INODE;
    if entries > inodes {
        return Err(format!(
            "{named} holds {entries} entries, more than the {inodes} files the box's disk of {overlay} bytes can hold; raise the persona's boxDiskMib or start a new session"
        ));
    }
    Ok((bytes, entries))
}

#[derive(Clone, Copy, Debug)]
pub struct Budgets {
    pub boot: Duration,
    pub first_line: Duration,
    pub snapshot: Duration,
}

impl From<&BoxBudgets> for Budgets {
    fn from(budgets: &BoxBudgets) -> Self {
        let seconds = |value: std::num::NonZeroU32| Duration::from_secs(u64::from(value.get()));
        Self {
            boot: seconds(budgets.boot_seconds),
            first_line: seconds(budgets.first_line_seconds),
            snapshot: seconds(budgets.snapshot_seconds),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Settings {
    pub budgets: Budgets,
    pub layer_cache_mib: NonZeroU32,
}

pub trait Guest: Send + 'static {
    fn send(&mut self, input: &GuestInput) -> impl Future<Output = Result<(), String>> + Send;
    fn receive(&mut self) -> impl Future<Output = Result<GuestMessage, String>> + Send;
    fn between_frames(&self) -> bool;
}

pub trait Machine: Send + Sized + 'static {
    type Guest: Guest;
    type Exit: Future<Output = Result<(), String>> + Send + 'static;
    fn start(
        &mut self,
        boot: &Boot,
        restore: Option<&Path>,
    ) -> impl Future<Output = Result<(Self::Guest, GuestHello), String>> + Send;
    fn pause(&mut self) -> impl Future<Output = Result<(), String>> + Send;
    fn resume(&mut self) -> impl Future<Output = Result<(), String>> + Send;
    fn drive(&self) -> PathBuf;
    fn guest_protocol_version(&self) -> Option<NonZeroU32>;
    fn stop(self) -> impl Future<Output = Result<String, String>> + Send;
    fn console_tail(&self) -> String;
    fn instance_started(&self) -> Option<Instant>;
    fn clear_console(&mut self);
    fn restore_records(&self) -> watch::Receiver<Vec<RestoreRecord>>;
    fn hand_over(self, guest: Self::Guest) -> Result<SupervisorHandoverMachine, (Self, String)>;
    fn record(&self) -> Result<SupervisorHandoverMachine, String>;
    fn reconnect(&mut self, guest: &mut Self::Guest) -> impl Future<Output = Result<(), String>> + Send;
    fn exit(&self) -> Self::Exit;
    fn in_slice(&self, slice: &str) -> bool;
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum BoxEnd {
    Discard,
    Teardown,
    Suspend,
    NewBox,
    Idle,
    Shutdown,
    BootFailed,
    ResumeFailed,
    NotRecorded,
    RecoverFailed,
    PauseFailed,
    SnapshotNotRecorded,
    SetupBootFailed,
    NotHanded,
    SetupNotHanded,
    SetupEnded,
    Exited,
}

pub(crate) async fn end_box<M: Machine>(
    machine: M,
    index: u8,
    session_id: &EntityId,
    box_id: &EntityId,
    end: BoxEnd,
) -> Result<(), String> {
    let exit = machine.stop().await?;
    eprintln!(
        "tumpel-supervisor: box {index} of session {}, box id {}, ended on {end:?}: Firecracker {exit}",
        **session_id, **box_id
    );
    Ok(())
}

pub trait Vmm: Send + Sync + 'static {
    type Machine: Machine;
    fn imageless(&self, _order: &BootOrder) -> Result<Option<Boot>, String> {
        Ok(None)
    }
    fn machine(&self, session_id: &EntityId, tap: &Tap) -> Result<Self::Machine, String>;
    fn reattach(
        &self,
        session_id: &EntityId,
        tap: &Tap,
        handed: &SupervisorHandoverMachine,
    ) -> Result<(Self::Machine, <Self::Machine as Machine>::Guest), String>;
    fn retained_memory(&self, handed: &SupervisorHandoverBox) -> Result<NonZeroU32, String>;
    fn booted_disk(&self, session_id: &EntityId) -> Result<NonZeroU32, String>;
    fn disk(&self, drives: &[String]) -> Result<Disk, String>;
    fn discard(&self, handed: &SupervisorHandoverMachine);
    fn end_unclaimed(&self, claimed: &[u8]) -> Result<Vec<Unstopped>, String>;
    /// Lists the running box scopes, each with its process, session, image and size, or the step that failed for it.
    fn scan(&self) -> Result<ScannedBoxes, String>;
    fn remove_leftovers(&self, boxes: &[u8], sessions: &[EntityId]) -> Result<(), String>;
    fn copy_snapshot(&self, drive: &Path, snapshot_id: &EntityId, to: &Path, size: u64) -> Result<u64, String>;
    fn frozen(&self, drive: &Path) -> Result<bool, String>;
    fn staging(&self, session_id: &EntityId) -> Result<PathBuf, String>;
    fn image_cache(&self) -> PathBuf;
    fn kvm_refused(&self) -> watch::Receiver<Option<String>>;
    fn data_dir(&self) -> PathBuf;
}

pub struct Unstopped {
    pub index: u8,
    pub detail: String,
}

pub struct Scanned {
    pub pid: libc::pid_t,
    pub session_id: EntityId,
    pub image: Boot,
    pub size: Size,
}

pub type ScannedBoxes = Vec<(u8, Result<Scanned, String>)>;

pub struct BoxTurn {
    pub turn_id: EntityId,
    pub session_id: EntityId,
    pub box_id: EntityId,
    pub image: BootOrder,
    pub model: Option<ModelName>,
    pub prompt: Prompt,
    pub credential: ChannelDispatchGrant,
    pub last_line_seq: Sequence,
    pub snapshots: Vec<ChannelSnapshotDownload>,
    pub prebuild_layers: Vec<ChannelPrebuildLayerDownload>,
    pub persona_files: Vec<ChannelPersonaFileDownload>,
    pub tools: Vec<ChannelToolDownload>,
    pub repository: RepositoryUrl,
    pub git_author_name: DisplayName,
    pub git_author_email: EmailAddress,
    pub files_dir: PathBuf,
    pub prebuild_commit_sha: Option<String>,
    pub box_memory_mib: Option<i32>,
    pub box_disk_mib: Option<i32>,
    pub turn_seconds: NonZeroU32,
    pub box_retention: BoxRetention,
    pub persona_id: EntityId,
    pub persona_name: DisplayName,
    pub joined_turn_ids: Vec<EntityId>,
}

pub struct SnapshotOrder {
    pub capture: Option<tumpel_protocol::types::ChannelSnapshotCapture>,
    pub snapshot_id: EntityId,
    pub session_id: EntityId,
    pub box_id: EntityId,
    pub snapshot_seq: Sequence,
    pub upload_url: String,
    pub upload_expires_at: DateTime<FixedOffset>,
    pub answered: Option<SnapshotAnswer>,
}

pub struct TeardownOrder {
    pub session_id: EntityId,
    pub box_id: EntityId,
}

pub enum Command {
    Turn(Box<BoxTurn>),
    Snapshot(SnapshotOrder),
    Teardown(TeardownOrder),
    Discard(TeardownOrder),
    Suspend(TeardownOrder),
}

impl SnapshotOrder {
    pub(crate) fn new(request: ChannelSnapshotRequest, answered: Option<SnapshotAnswer>) -> Self {
        Self {
            capture: Some(request.capture),
            snapshot_id: request.snapshot_id,
            session_id: request.session_id,
            box_id: request.box_id,
            snapshot_seq: request.snapshot_seq,
            upload_url: request.upload_url.into(),
            upload_expires_at: request.upload_expires_at,
            answered,
        }
    }
}

impl Command {
    fn record(&self) -> Result<Option<SupervisorHandoverCommand>, String> {
        Ok(match self {
            Self::Turn(_) => None,
            Self::Snapshot(order) => Some(SupervisorHandoverCommand::Snapshot(SupervisorHandoverSnapshot {
                capture: order.capture.clone(),
                kind: SupervisorHandoverSnapshotKind::Snapshot,
                snapshot_id: order.snapshot_id.clone(),
                snapshot_seq: order.snapshot_seq.clone(),
                upload_expires_at: order.upload_expires_at,
                upload_url: bounded("the snapshot upload URL", order.upload_url.clone())?,
            })),
            Self::Teardown(_) => Some(SupervisorHandoverCommand::Teardown(SupervisorHandoverTeardown {
                kind: SupervisorHandoverTeardownKind::Teardown,
            })),
            Self::Discard(_) => Some(SupervisorHandoverCommand::Discard(SupervisorHandoverDiscard {
                kind: SupervisorHandoverDiscardKind::Discard,
            })),
            Self::Suspend(_) => Some(SupervisorHandoverCommand::Unrecognised(serde_json::json!({
                "kind": HANDOVER_SUSPEND_KIND,
            }))),
        })
    }

    fn records<'a>(queue: impl IntoIterator<Item = &'a Self>) -> Result<Vec<SupervisorHandoverCommand>, String> {
        queue
            .into_iter()
            .map(Self::record)
            .filter_map(Result::transpose)
            .collect()
    }

    fn from_record(record: SupervisorHandoverCommand, session_id: &EntityId, box_id: &EntityId) -> Option<Self> {
        let order = || TeardownOrder {
            session_id: session_id.clone(),
            box_id: box_id.clone(),
        };
        Some(match record {
            SupervisorHandoverCommand::Unrecognised(value)
                if value.get("kind").and_then(serde_json::Value::as_str) == Some(HANDOVER_SUSPEND_KIND) =>
            {
                Self::Suspend(order())
            }
            SupervisorHandoverCommand::Unrecognised(_) => {
                tumpel_channel::update_required();
                return None;
            }
            SupervisorHandoverCommand::Snapshot(snapshot) => Self::Snapshot(SnapshotOrder {
                capture: snapshot.capture,
                snapshot_id: snapshot.snapshot_id,
                session_id: session_id.clone(),
                box_id: box_id.clone(),
                snapshot_seq: snapshot.snapshot_seq,
                upload_url: snapshot.upload_url.into(),
                upload_expires_at: snapshot.upload_expires_at,
                answered: None,
            }),
            SupervisorHandoverCommand::Teardown(_) => Self::Teardown(order()),
            SupervisorHandoverCommand::Discard(_) => Self::Discard(order()),
        })
    }

    fn session(&self) -> String {
        match self {
            Self::Turn(turn) => turn.session_id.to_string(),
            Self::Snapshot(order) => order.session_id.to_string(),
            Self::Teardown(order) | Self::Discard(order) | Self::Suspend(order) => order.session_id.to_string(),
        }
    }
}

struct LiveBox<M: Machine> {
    session_id: EntityId,
    box_id: EntityId,
    machine: M,
    guest: M::Guest,
    tap: Tap,
    image: Box<Boot>,
    _hold: Hold,
    dirty: bool,
    credential_file: Option<String>,
    box_retention: BoxRetention,
    oom_kills: Option<u64>,
}

impl<M: Machine> LiveBox<M> {
    fn booted(
        turn: &BoxTurn,
        (machine, guest, tap): Attached<M>,
        image: Boot,
        hold: Hold,
        oom_kills: Option<u64>,
    ) -> Self {
        Self {
            session_id: turn.session_id.clone(),
            box_id: turn.box_id.clone(),
            machine,
            guest,
            tap,
            image: Box::new(image),
            _hold: hold,
            dirty: false,
            credential_file: None,
            box_retention: turn.box_retention.clone(),
            oom_kills,
        }
    }
}

const CGROUP_MOUNT: &str = "/sys/fs/cgroup";

fn with_count(detail: String, counted: Option<String>) -> String {
    let Some(counted) = counted else {
        return detail;
    };
    if detail.ends_with('.') {
        return format!("{detail} {counted}.");
    }
    format!("{detail}. {counted}.")
}

enum Resume {
    Resumed,
    Failed(String),
    TimedOut,
    Exited,
}

enum Booted<G> {
    Started(Result<(G, GuestHello), String>),
    Exited,
}

fn boot_deadline<M: Machine>(
    floor: Duration,
    image: &Boot,
    machine: &M,
    sizes: Option<(u64, u64)>,
) -> (Duration, Option<watch::Receiver<Vec<RestoreRecord>>>) {
    match (image, sizes) {
        (Boot::Full(_), Some((archived, entries))) => (restore_budget(floor, archived, entries), None),
        _ => (floor, Some(machine.restore_records())),
    }
}

fn stalled(
    box_id: &EntityId,
    budget: Duration,
    split: Option<(Duration, Duration)>,
    image: &Boot,
    record: u64,
    sizes: Option<(u64, u64)>,
) -> String {
    let seconds = budget.as_secs_f64();
    let late = match split {
        Some((launch, guest)) => format!(
            "box {} sent InstanceStart {:.1} s into its boot and its guest ran {:.1} s without saying GuestHello",
            **box_id,
            launch.as_secs_f64(),
            guest.as_secs_f64()
        ),
        None => format!(
            "box {} did not reach InstanceStart within {seconds:.1} s of booting",
            **box_id
        ),
    };
    let restore = match (image, sizes) {
        (_, None) => String::new(),
        (Boot::Full(_), Some((archived, entries))) => {
            format!(" with a restore archive of {archived} bytes in {entries} entries")
        }
        (Boot::Layered(_), Some((archived, entries))) => format!(
            ", after it extracted {} of {archived} bytes of its restore archive ({entries} entries)",
            record.saturating_sub(1).saturating_mul(RESTORE_RECORD_BYTES)
        ),
    };
    format!("{late}{restore}; send the turn again")
}

async fn booted_or_stalled<G>(
    booting: impl Future<Output = Booted<G>>,
    mut records: Option<watch::Receiver<Vec<RestoreRecord>>>,
    budget: Duration,
) -> Result<Booted<G>, u64> {
    let mut booting = std::pin::pin!(booting);
    let deadline = tokio::time::sleep(budget);
    let mut deadline = std::pin::pin!(deadline);
    let mut record = 0;
    loop {
        let changed = async {
            match records.as_mut() {
                Some(records) => records.changed().await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            booted = &mut booting => return Ok(booted),
            () = &mut deadline => {
                if !records.as_mut().is_some_and(|seen| extended(seen, &mut record, deadline.as_mut(), budget)) {
                    return Err(record);
                }
            }
            changed = changed => {
                if let Some(seen) = records.as_mut() {
                    extended(seen, &mut record, deadline.as_mut(), budget);
                }
                if changed.is_err() {
                    records = None;
                }
            }
        }
    }
}

fn extended(
    seen: &mut watch::Receiver<Vec<RestoreRecord>>,
    record: &mut u64,
    mut deadline: std::pin::Pin<&mut tokio::time::Sleep>,
    budget: Duration,
) -> bool {
    let mut moved = false;
    let applied = *record;
    for &(next, at) in seen.borrow_and_update().iter().filter(|(next, _)| *next > applied) {
        if at >= deadline.deadline() {
            break;
        }
        *record = next;
        deadline.as_mut().reset(at + budget);
        moved = true;
    }
    moved
}

async fn boot_or_exit<M: Machine>(machine: &mut M, image: &Boot, restore: Option<&Path>) -> Booted<M::Guest> {
    let exit = machine.exit();
    let racing = async {
        tokio::select! {
            biased;
            exited = exit => match exited {
                Ok(()) => Booted::Exited,
                Err(error) => Booted::Started(Err(error)),
            },
            started = machine.start(image, restore) => Booted::Started(started),
        }
    };
    telemetry::timed(Phase::Boot, racing, |booted| matches!(booted, Booted::Started(Ok(_)))).await
}

struct SliceSample {
    oom_kills: u64,
    held_bytes: u64,
    cap_bytes: u64,
}

fn slice_figure(slice: &Path, file: &str, field: Option<&str>) -> Result<u64, String> {
    let path = slice.join(file);
    let text = std::fs::read_to_string(&path).map_err(|error| format!("reading {}: {error}", path.display()))?;
    let value = match field {
        Some(field) => text
            .lines()
            .find_map(|line| line.strip_prefix(field)?.strip_prefix(' '))
            .ok_or_else(|| format!("{} names no {field}", path.display()))?,
        None => text.as_str(),
    };
    value
        .trim()
        .parse()
        .map_err(|error| format!("{} holds {}: {error}", path.display(), value.trim()))
}

fn oom_kills(slice: &Path) -> Result<u64, String> {
    slice_figure(slice, "memory.events", Some("oom_kill"))
}

fn slice_sample(slice: &Path) -> Result<SliceSample, String> {
    Ok(SliceSample {
        oom_kills: oom_kills(slice)?,
        held_bytes: slice_figure(slice, "memory.current", None)?,
        cap_bytes: slice_figure(slice, "memory.max", None)?,
    })
}

fn oom_sentence(baseline: u64, sample: &SliceSample) -> Option<String> {
    let counted = sample.oom_kills.checked_sub(baseline).filter(|counted| *counted > 0)?;
    Some(format!(
        "{BOX_SLICE} counted {counted} OOM kills while this box ran; its boxes held {} MiB of its {} MiB cap",
        sample.held_bytes / (1024 * 1024),
        sample.cap_bytes / (1024 * 1024)
    ))
}

impl<M: Machine> LiveBox<M> {
    fn record(&self, turn_id: Option<&EntityId>) -> Result<SupervisorHandoverBox, String> {
        Ok(SupervisorHandoverBox {
            box_id: self.box_id.clone(),
            box_retention: self.box_retention.clone(),
            credential_file: credential_record(self.credential_file.clone())?,
            dirty: self.dirty || turn_id.is_some(),
            idle_milliseconds: 0,
            image: self.image.record()?,
            max_idle_seconds: None,
            machine: self.machine.record()?,
            queued: Vec::new(),
            session_id: self.session_id.clone(),
            state: standing_state(turn_id.cloned()),
            tap_index: i32::from(self.tap.index()),
        })
    }
}

fn standing_state(turn_id: Option<EntityId>) -> SupervisorHandoverBoxState {
    match turn_id {
        Some(turn_id) => SupervisorHandoverBoxState::Turn(SupervisorHandoverTurn {
            first_line_milliseconds: 0,
            turn_milliseconds: 0,
            kind: SupervisorHandoverTurnKind::Turn,
            repository_ready: false,
            seen_line: false,
            error: None,
            cancelled: None,
            telemetry: None,
            turn_id,
        }),
        None => SupervisorHandoverBoxState::Warm(SupervisorHandoverWarm {
            kind: SupervisorHandoverWarmKind::Warm,
        }),
    }
}

fn credential_record(file: Option<String>) -> Result<Option<CredentialText>, String> {
    file.map(|file| bounded("the turn's credential file", file)).transpose()
}

fn standing_record(handed: &SupervisorHandoverBox) -> Result<SupervisorHandoverBox, String> {
    let turn_id = match &handed.state {
        SupervisorHandoverBoxState::Turn(turn) => Some(turn.turn_id.clone()),
        SupervisorHandoverBoxState::Warm(_) => None,
        SupervisorHandoverBoxState::Unrecognised(_) => {
            tumpel_channel::update_required();
            return Err(tumpel_channel::UPDATE_REQUIRED.to_string());
        }
    };
    Ok(SupervisorHandoverBox {
        dirty: handed.dirty || turn_id.is_some(),
        machine: SupervisorHandoverMachine {
            console_tail: bounded("the empty console tail", String::new())?,
            guest_buffer: bounded("the empty guest buffer", String::new())?,
            guest_fd: -1,
            stderr_fd: -1,
            stdout_fd: -1,
            ..handed.machine.clone()
        },
        state: standing_state(turn_id),
        ..handed.clone()
    })
}

pub(crate) fn decode_box(
    handed: &SupervisorHandoverBox,
) -> Result<(SupervisorHandoverBox, Boot, VecDeque<Command>), String> {
    let record = standing_record(handed)?;
    let image = Boot::from_record(handed.image.clone())?;
    let queue = handed
        .queued
        .iter()
        .cloned()
        .filter_map(|record| Command::from_record(record, &handed.session_id, &handed.box_id))
        .collect();
    Ok((record, image, queue))
}

#[derive(Clone)]
struct Standing {
    path: PathBuf,
    boxes: Arc<std::sync::Mutex<BTreeMap<i32, SupervisorHandoverBox>>>,
}

impl Standing {
    fn write(&self, change: impl FnOnce(&mut BTreeMap<i32, SupervisorHandoverBox>)) -> Result<(), String> {
        let mut boxes = self
            .boxes
            .lock()
            .map_err(|_| "the record of running boxes was poisoned by a panic".to_string())?;
        change(&mut boxes);
        let record = SupervisorHandover {
            boxes: boxes.values().cloned().collect(),
            handed_at: now(),
        };
        let text = serde_json::to_string(&record).map_err(|error| format!("encoding the running boxes: {error}"))?;
        let staged = self.path.with_extension("json.new");
        std::fs::write(&staged, text)
            .and_then(|()| std::fs::rename(&staged, &self.path))
            .map_err(|error| format!("writing {}: {error}", self.path.display()))
    }

    fn put<M: Machine>(&self, live: &LiveBox<M>, turn_id: Option<&EntityId>) -> Result<(), String> {
        let mut record = live.record(turn_id)?;
        self.write(|boxes| {
            if let Some(kept) = boxes
                .remove(&record.tap_index)
                .filter(|kept| kept.session_id == record.session_id)
            {
                record.queued = kept.queued;
            }
            boxes.insert(record.tap_index, record);
        })
    }

    fn queue(&self, session: &str, queued: &[SupervisorHandoverCommand]) -> Result<(), String> {
        let unchanged = self
            .boxes
            .lock()
            .map_err(|_| "the record of running boxes was poisoned by a panic".to_string())?
            .values()
            .filter(|record| record.session_id.as_str() == session)
            .all(|record| record.queued == queued);
        if unchanged {
            return Ok(());
        }
        self.write(|boxes| {
            for record in boxes
                .values_mut()
                .filter(|record| record.session_id.as_str() == session)
            {
                record.queued = queued.to_vec();
            }
        })
    }
}

enum Outcome<M: Machine> {
    Kept(LiveBox<M>),
    SnapshotFailed(LiveBox<M>),
    Parked(LiveBox<M>, Box<Parked>),
    Gone(Tap, Result<(), String>, bool, Option<EntityId>, Option<TeardownOrder>),
}

struct Follow {
    end: Instant,
    first_line: Instant,
    repository_ready: bool,
    seen_line: bool,
    error: Option<(TurnFailureReason, String)>,
    steers: UnboundedReceiver<ChannelTurnSteer>,
}

enum Followed {
    Ended(Result<(Sequence, Option<ChannelTurnCompleteWarning>), Failure>),
    Parked(Left),
}

struct Left {
    turn: Duration,
    first_line: Duration,
    repository_ready: bool,
    seen_line: bool,
    error: Option<(TurnFailureReason, String)>,
}

impl Follow {
    fn park(self) -> Left {
        let now = Instant::now();
        Left {
            turn: self.end.saturating_duration_since(now),
            first_line: self.first_line.saturating_duration_since(now),
            repository_ready: self.repository_ready,
            seen_line: self.seen_line,
            error: self.error,
        }
    }
}

impl Left {
    fn resume(self, steers: UnboundedReceiver<ChannelTurnSteer>) -> Follow {
        let now = Instant::now();
        Follow {
            end: now + self.turn,
            first_line: now + self.first_line,
            repository_ready: self.repository_ready,
            seen_line: self.seen_line,
            error: self.error,
            steers,
        }
    }
}

type Attached<M> = (M, <M as Machine>::Guest, Tap);
type Adopted<M> = (Attached<M>, Option<u64>);

struct Parked {
    turn_id: EntityId,
    left: Left,
    telemetry: Option<SupervisorHandoverTurnTelemetry>,
}

impl Parked {
    fn from_record(turn: SupervisorHandoverTurn) -> Self {
        Self {
            turn_id: turn.turn_id,
            left: Left {
                turn: duration(turn.turn_milliseconds),
                first_line: duration(turn.first_line_milliseconds),
                repository_ready: turn.repository_ready,
                seen_line: turn.seen_line,
                error: turn.error.map(|error| (error.reason, error.detail.into())),
            },
            telemetry: turn.telemetry,
        }
    }
}

enum Running {
    Turn { turn_id: EntityId, box_id: EntityId },
    Snapshot(EntityId),
}

type Claimed = Result<Result<Tap, PoolExhausted>, String>;

fn milliseconds(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

fn duration(milliseconds: i64) -> Duration {
    Duration::from_millis(u64::try_from(milliseconds).unwrap_or(0))
}

enum Work {
    Turn,
    Snapshot,
}

enum Event<M: Machine> {
    Finished {
        session: String,
        work: Work,
        outcome: Outcome<M>,
    },
    SetupFinished {
        claude_setup_id: String,
        stopped: Result<(), String>,
        tap: Tap,
    },
    HandoverExpired,
    Exited {
        session: String,
        wait: u64,
        exited: Result<(), String>,
    },
    Saved {
        tap_index: u8,
        box_id: EntityId,
    },
    AskAgain {
        session: String,
    },
}

struct Asked {
    turn_id: EntityId,
    tap: Option<Tap>,
    backoff: Backoff,
    again: AbortHandle,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
    TakingTurns,
    HandingOver,
}

struct Slot<M: Machine> {
    live: Option<LiveBox<M>>,
    busy: bool,
    paused: bool,
    parked: Option<Box<Parked>>,
    task: Option<(Running, JoinHandle<()>)>,
    queue: VecDeque<Command>,
    last_used_at: Option<DateTime<FixedOffset>>,
    snapshot: Option<Awaited>,
    snapshots: Vec<EntityId>,
    not_stored: bool,
    exit: Option<(u64, AbortHandle)>,
    guest_protocol: Option<NonZeroU32>,
}

enum Awaited {
    Pending(EntityId),
    Accepted,
}

impl<M: Machine> Slot<M> {
    fn hold(&mut self, live: LiveBox<M>) {
        self.guest_protocol = live.machine.guest_protocol_version();
        self.live = Some(live);
    }

    fn take_live(&mut self) -> Option<LiveBox<M>> {
        if let Some((_, wait)) = self.exit.take() {
            wait.abort();
        }
        self.live.take()
    }

    fn box_id(&self) -> Option<&EntityId> {
        self.live.as_ref().map(|live| &live.box_id).or(match &self.task {
            Some((Running::Turn { box_id, .. } | Running::Snapshot(box_id), _)) => Some(box_id),
            None => None,
        })
    }

    fn settling(&self) -> bool {
        self.busy || matches!(self.snapshot, Some(Awaited::Pending(_)))
    }

    fn turns(&self) -> Vec<EntityId> {
        let running = self.task.iter().filter_map(|(running, _)| match running {
            Running::Turn { turn_id, .. } => Some(turn_id.clone()),
            Running::Snapshot(_) => None,
        });
        let queued = self.queue.iter().filter_map(|command| match command {
            Command::Turn(turn) => Some(turn.turn_id.clone()),
            _ => None,
        });
        let parked = self.parked.iter().map(|parked| parked.turn_id.clone());
        running.chain(queued).chain(parked).collect()
    }
}

fn mark_not_stored<M: Machine>(slot: &mut Slot<M>, standing: &Standing) -> Result<(), String> {
    if !slot.not_stored {
        return Ok(());
    }
    let Some(live) = slot.live.as_mut() else {
        return Ok(());
    };
    slot.not_stored = false;
    live.dirty = true;
    standing.put(live, None)
}

impl<M: Machine> Default for Slot<M> {
    fn default() -> Self {
        Self {
            live: None,
            busy: false,
            paused: false,
            parked: None,
            task: None,
            queue: VecDeque::new(),
            last_used_at: None,
            snapshot: None,
            snapshots: Vec::new(),
            not_stored: false,
            exit: None,
            guest_protocol: None,
        }
    }
}

#[derive(Clone)]
enum Report {
    Turn(TurnFailureReason, Option<DateTime<FixedOffset>>),
    Lost(TurnFailureReason),
    Clone(RepositoryCloneFailureCause),
}

struct Failure {
    report: Report,
    detail: String,
}

impl Failure {
    fn turn(reason: TurnFailureReason, detail: impl Into<String>) -> Self {
        Self {
            report: Report::Turn(reason, None),
            detail: detail.into(),
        }
    }
}

fn now() -> DateTime<FixedOffset> {
    chrono::Utc::now().fixed_offset()
}

pub fn instant_at(at: DateTime<FixedOffset>) -> Instant {
    Instant::now() + (at - now()).to_std().unwrap_or(Duration::ZERO)
}

pub struct Outgoing {
    pub message: ChannelHostMessage,
    pub saved: Option<oneshot::Sender<()>>,
}

impl From<ChannelHostMessage> for Outgoing {
    fn from(message: ChannelHostMessage) -> Self {
        Self { message, saved: None }
    }
}

pub type Out = UnboundedSender<Outgoing>;

fn emit(out: &Out, message: impl Into<ChannelHostMessage>) {
    let message = message.into();
    telemetry::ended(&message);
    send_out(out, message);
}

fn send_out(out: &Out, outgoing: impl Into<Outgoing>) {
    if out.send(outgoing.into()).is_err() {
        eprintln!("tumpel-supervisor: the channel stopped taking box messages; the supervisor is shutting down");
    }
}

fn emit_saved(out: &Out, message: impl Into<ChannelHostMessage>) -> oneshot::Receiver<()> {
    let message = message.into();
    telemetry::ended(&message);
    let (saved, acked) = oneshot::channel();
    send_out(
        out,
        Outgoing {
            message,
            saved: Some(saved),
        },
    );
    acked
}

pub(crate) fn turn_failed(out: &Out, turn_id: &EntityId, reason: TurnFailureReason, detail: impl AsRef<str>) {
    emit(
        out,
        ChannelTurnFailed {
            credential_file: None,
            detail: reported("the turn failure detail", detail.as_ref()),
            failed_at: now(),
            reason,
            resets_at: None,
            turn_id: turn_id.clone(),
            type_: ChannelTurnFailedType::TurnFailed,
        },
    );
}

fn expired(credential: &ChannelDispatchGrant, when: &str) -> Option<String> {
    (credential.expires_at <= now()).then(|| credential_expired(credential, when))
}

fn credential_expired(credential: &ChannelDispatchGrant, when: &str) -> String {
    format!(
        "dispatch credential {} expired at {} {when}; the control plane mints a fresh one when it offers the turn again",
        *credential.credential_handover_id,
        credential.expires_at.to_rfc3339()
    )
}

fn remove_file(path: &Path) -> Result<(), String> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("removing {}: {error}", path.display()))
        }
        _ => Ok(()),
    }
}

fn cancel_unanswered(turn_id: &EntityId) -> Failure {
    Failure::turn(
        TurnFailureReason::Cancelled,
        format!(
            "the guest did not end cancelled turn {} within {} s, so the host closed its connection, which stops the harness.",
            **turn_id,
            CANCEL_END.as_secs()
        ),
    )
}

struct CancelOnDrop(Arc<AtomicBool>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

async fn measure_work(target: &Path, named: &str, overlay: u64) -> Result<(u64, Totals), RestoreFailure> {
    let reading = target.to_path_buf();
    let (archived, totals) = tokio::task::spawn_blocking(move || work_totals(&reading))
        .await
        .map_err(|error| RestoreFailure::from(format!("reading the work of {named} stopped: {error}")))?
        .map_err(|error| {
            RestoreFailure::from(format!(
                "{named} is unreadable: {error}; the stored snapshot is damaged, so start a new session"
            ))
        })?;
    Ok((archived, fits(named, totals, overlay).map_err(RestoreFailure::from)?))
}

fn work_totals(path: &Path) -> Result<(u64, Totals), String> {
    let file = std::fs::File::open(path).map_err(|error| format!("opening {}: {error}", path.display()))?;
    let archived = file
        .metadata()
        .map_err(|error| format!("reading the size of {}: {error}", path.display()))?
        .len();
    let mut archive = tar::Archive::new(std::io::BufReader::new(file));
    let entries = archive
        .entries()
        .map_err(|error| format!("reading {} as a tar: {error}", path.display()))?;
    let (mut bytes, mut count) = (0_u64, 0_u64);
    for entry in entries {
        let entry = entry.map_err(|error| format!("reading {} as a tar: {error}", path.display()))?;
        let size = entry
            .header()
            .size()
            .map_err(|error| format!("reading an entry of {}: {error}", path.display()))?;
        bytes = bytes.saturating_add(size);
        count += 1;
    }
    Ok((archived, (bytes, count)))
}

fn rebuild_archive(
    layout: Layout,
    cache: &ChunkCache,
    output: &Path,
    cancelled: &AtomicBool,
) -> Result<(u64, Option<Totals>), String> {
    let out = std::fs::OpenOptions::new()
        .write(true)
        .open(output)
        .map_err(|error| format!("opening {}: {error}", output.display()))?;
    if cancelled.load(Ordering::Relaxed) {
        return Err(crate::snapshot::CANCELLED.to_string());
    }
    let extracted = match layout {
        Layout::Files(manifest) => {
            write_restore(&manifest, cache, BufWriter::new(&out), cancelled)?;
            None
        }
        Layout::Stream(chunks) => Some(write_stream(&chunks, cache, BufWriter::new(&out), cancelled)?),
    };
    let archived = out
        .metadata()
        .map_err(|error| format!("reading the size of {}: {error}", output.display()))?
        .len();
    Ok((archived, extracted))
}

fn console_during_turn(tail: &str) -> String {
    if tail.is_empty() {
        "The box's console printed nothing during the turn.".to_string()
    } else {
        format!("The box's console during the turn: {tail}")
    }
}

async fn cancel<M: Machine>(live: &mut LiveBox<M>, turn_id: &EntityId, state: &mut Follow) -> Result<(), Failure> {
    state.end = state.end.min(Instant::now() + CANCEL_END);
    state.first_line = state.first_line.min(state.end);
    let cancel = GuestInput::GuestTurnCancel(GuestTurnCancel {
        turn_id: turn_id.clone(),
        type_: GuestTurnCancelType::TurnCancel,
    });
    live.guest.send(&cancel).await.map_err(|error| {
        Failure::turn(
            TurnFailureReason::Cancelled,
            format!("handing the cancel of turn {} to the guest failed: {error}.", **turn_id),
        )
    })
}

fn guest_lost(error: &str) -> Failure {
    Failure {
        report: Report::Lost(TurnFailureReason::HarnessExited),
        detail: format!("the guest connection dropped mid-turn: {error}."),
    }
}

fn gone_order<M: Machine>(live: &LiveBox<M>) -> TeardownOrder {
    TeardownOrder {
        session_id: live.session_id.clone(),
        box_id: live.box_id.clone(),
    }
}

fn gone_frame(order: TeardownOrder) -> ChannelBoxGone {
    ChannelBoxGone {
        box_id: order.box_id,
        session_id: order.session_id,
        type_: ChannelBoxGoneType::BoxGone,
    }
}

fn suspended_frame(order: TeardownOrder, disk_bytes: i64) -> ChannelBoxSuspended {
    ChannelBoxSuspended {
        box_id: order.box_id,
        disk_bytes,
        session_id: order.session_id,
        type_: ChannelBoxSuspendedType::BoxSuspended,
    }
}

fn box_gone(out: &Out, order: TeardownOrder) {
    emit(out, gone_frame(order));
}

fn box_suspended(out: &Out, order: TeardownOrder, disk_bytes: i64) {
    emit(out, suspended_frame(order, disk_bytes));
}

enum BoxEnding {
    Gone(TeardownOrder),
    Suspended(TeardownOrder, i64),
}

enum Adoption {
    Adopted(SupervisorHandoverBox),
    Failed(SupervisorHandoverBox, Option<Tap>),
    Dropped,
}

struct Ending {
    tap: Option<Tap>,
    box_id: EntityId,
}

fn suspended_disk_evicted(out: &Out, order: TeardownOrder, disk_bytes: i64) {
    emit(
        out,
        ChannelSuspendedDiskEvicted {
            box_id: order.box_id,
            disk_bytes,
            session_id: order.session_id,
            type_: ChannelSuspendedDiskEvictedType::SuspendedDiskEvicted,
        },
    );
}

fn disk_bytes(drive: &Path) -> Result<Option<i64>, String> {
    let metadata = match std::fs::metadata(drive) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => {
            return Err(format!(
                "reading the retained overlay drive {}: {error}",
                drive.display()
            ))
        }
    };
    let allocated = metadata.blocks().saturating_mul(512);
    let bytes = if allocated > 0 { allocated } else { metadata.len() };
    let bytes = i64::try_from(bytes).unwrap_or(i64::MAX);
    Ok((bytes > 0).then_some(bytes))
}

async fn stop_box<M: Machine>(live: LiveBox<M>, end: BoxEnd) -> (Tap, String, Result<(), String>) {
    let tail = live.machine.console_tail();
    let LiveBox {
        machine,
        tap,
        session_id,
        box_id,
        ..
    } = live;
    let stopped = end_box(machine, tap.index(), &session_id, &box_id, end).await;
    (tap, tail, stopped)
}

struct Stuck {
    detail: String,
    setup: bool,
    box_id: Option<EntityId>,
}

#[derive(Clone)]
struct RestoreFailure {
    report: Option<TurnFailureReason>,
    detail: String,
}

impl From<GaveUp> for RestoreFailure {
    fn from(gave: GaveUp) -> Self {
        Self::from(gave.to_string())
    }
}

impl From<String> for RestoreFailure {
    fn from(detail: String) -> Self {
        Self {
            report: Some(TurnFailureReason::SnapshotUnreadable),
            detail,
        }
    }
}

type Restored = (PathBuf, u64, u64, Charge);

struct Runner<V: Vmm, S: Store> {
    vmm: Arc<V>,
    store: Arc<S>,
    settings: Settings,
    out: Out,
    answers: Answers,
    fetching: Arc<Mutex<()>>,
    layers: LayerCache,
    prebuilds: LayerCache,
    holds: Holds,
    parking: watch::Receiver<bool>,
    standing: Standing,
    cancels: Cancels,
    staging: Tally,
    reserves: Tally,
    slice: Option<PathBuf>,
    line: Line,
}

impl<V: Vmm, S: Store> Clone for Runner<V, S> {
    fn clone(&self) -> Self {
        Self {
            vmm: Arc::clone(&self.vmm),
            store: Arc::clone(&self.store),
            settings: self.settings,
            out: self.out.clone(),
            answers: self.answers.clone(),
            fetching: Arc::clone(&self.fetching),
            layers: self.layers.clone(),
            prebuilds: self.prebuilds.clone(),
            holds: self.holds.clone(),
            parking: self.parking.clone(),
            standing: self.standing.clone(),
            cancels: self.cancels.clone(),
            staging: self.staging.clone(),
            reserves: self.reserves.clone(),
            slice: self.slice.clone(),
            line: self.line.clone(),
        }
    }
}

impl<V: Vmm, S: Store> Runner<V, S> {
    fn oom_baseline(&self) -> Option<u64> {
        let slice = self.slice.as_deref()?;
        match oom_kills(slice) {
            Ok(kills) => Some(kills),
            Err(error) => {
                eprintln!("tumpel-supervisor: {error}; a failure of this box names no OOM kills");
                None
            }
        }
    }

    fn oom_counted(&self, baseline: Option<u64>) -> Option<String> {
        let (Some(slice), Some(baseline)) = (self.slice.as_deref(), baseline) else {
            return None;
        };
        match slice_sample(slice) {
            Ok(sample) => oom_sentence(baseline, &sample),
            Err(error) => {
                eprintln!("tumpel-supervisor: {error}; this box's failure names no OOM kills");
                None
            }
        }
    }

    fn caches<'a>(&'a self, images: &'a Path, layers: &'a LayerCache) -> Caches<'a, S> {
        Caches {
            store: &*self.store,
            images,
            layers,
            holds: &self.holds,
            lock: &self.fetching,
        }
    }

    async fn boot(
        &self,
        order: &BootOrder,
        deadline: Instant,
        fetching: impl FnOnce(Sha256Digest),
    ) -> Result<(Boot, Hold), images::Refusal> {
        let images = self.vmm.image_cache();
        let caches = self.caches(&images, &self.layers);
        boot::resolve(&caches, order, deadline, fetching).await
    }

    fn unreserved(&self, reason: TurnFailureReason, detail: &str) -> images::Refusal {
        images::Refusal {
            reason,
            detail: format!(
                "reserving {} MiB of host disk for a prebuild layer: {detail}",
                self.prebuilds.limit_mib
            ),
        }
    }

    fn reclaim_prebuilds(&self) -> Result<(), String> {
        let charge_mib = u64::from(self.prebuilds.limit_mib.get());
        let disk = self.vmm.disk(&[])?;
        let short_mib = disk.short_mib(self.reserves.mib(), self.staging.mib(), charge_mib);
        if short_mib == 0 {
            return Ok(());
        }
        self.prebuilds.reclaim(short_mib * 1024 * 1024)
    }

    fn charge_prebuild(&self) -> Result<Charge, images::Refusal> {
        let charge_mib = u64::from(self.prebuilds.limit_mib.get());
        let disk = self
            .vmm
            .disk(&[])
            .map_err(|error| self.unreserved(TurnFailureReason::BoxBootFailed, &error))?;
        disk.stages(self.reserves.mib(), self.staging.mib(), charge_mib)
            .map_err(|detail| self.unreserved(TurnFailureReason::BoxDiskFull, &detail))?;
        Ok(self.staging.charge(charge_mib))
    }

    async fn admit_prebuild(&self) -> Result<Charge, images::Refusal> {
        let broken = |detail: String| self.unreserved(TurnFailureReason::BoxBootFailed, &detail);
        let runner = self.clone();
        tokio::task::spawn_blocking(move || runner.reclaim_prebuilds())
            .await
            .map_err(|error| {
                broken(format!(
                    "dropping unused layers stopped: {error}; restart the supervisor"
                ))
            })?
            .map_err(broken)?;
        self.charge_prebuild()
    }

    async fn attach_prebuild(&self, turn: &BoxTurn, deadline: Instant) -> Result<(), images::Refusal> {
        let refused = |detail: String| images::Refusal {
            reason: TurnFailureReason::BoxBootFailed,
            detail,
        };
        let dir = self.vmm.staging(&turn.session_id).map_err(refused)?;
        let attached = dir.join(PREBUILD_LAYER);
        remove_file(&attached).map_err(refused)?;
        let Some(layer) = turn.prebuild_layers.first() else {
            return Ok(());
        };
        std::fs::create_dir_all(&dir).map_err(|error| refused(format!("creating {}: {error}", dir.display())))?;
        let caches = self.caches(&self.prebuilds.images, &self.prebuilds);
        layers::attach_prebuild(
            &caches,
            layer,
            turn.image.fetch_seconds(),
            deadline,
            self.admit_prebuild(),
            &attached,
        )
        .await
    }

    async fn image(&self, turn: &BoxTurn, retained: bool) -> Result<(Boot, Hold), images::Refusal> {
        let deadline = turn.image.deadline();
        let fetching = |image_digest| {
            emit(
                &self.out,
                ChannelTurnImageFetching {
                    image_digest,
                    turn_id: turn.turn_id.clone(),
                    type_: ChannelTurnImageFetchingType::TurnImageFetching,
                },
            );
        };
        let fetch = async {
            let imageless = self.vmm.imageless(&turn.image).map_err(|detail| images::Refusal {
                reason: TurnFailureReason::BoxBootFailed,
                detail,
            })?;
            if let Some(boot) = imageless {
                let hold = self.holds.hold_boot(&boot);
                return Ok((boot, hold));
            }
            let booted = self.boot(&turn.image, deadline, fetching).await?;
            if !retained {
                self.attach_prebuild(turn, deadline).await?;
            }
            Ok::<_, images::Refusal>(booted)
        };
        let booted = telemetry::timed(Phase::ImageFetch, fetch, Result::is_ok).await?;
        expired(&turn.credential, "after its guest image was fetched").map_or(Ok(booted), |detail| {
            Err(images::Refusal {
                reason: TurnFailureReason::DispatchCredentialExpired,
                detail,
            })
        })
    }

    async fn attachments(&self, turn: &BoxTurn) -> Option<Attachments> {
        match crate::persona_files::fetch(
            &*self.store,
            &turn.files_dir.join(&*turn.turn_id),
            &turn.persona_files,
            &turn.tools,
        )
        .await
        {
            Ok(files) => Some(files),
            Err(detail) => {
                turn_failed(
                    &self.out,
                    &turn.turn_id,
                    TurnFailureReason::PersonaFileUnreadable,
                    detail,
                );
                None
            }
        }
    }

    async fn resume(&self, live: &mut LiveBox<V::Machine>) -> Resume {
        let exit = live.machine.exit();
        let resume = timeout(
            self.settings.budgets.boot,
            telemetry::timed(Phase::Boot, live.machine.resume(), Result::is_ok),
        );
        tokio::select! {
            biased;
            exited = exit => match exited {
                Ok(()) => Resume::Exited,
                Err(error) => Resume::Failed(error),
            },
            resumed = resume => match resumed {
                Ok(Ok(())) => Resume::Resumed,
                Ok(Err(error)) => Resume::Failed(error),
                Err(_) => Resume::TimedOut,
            },
        }
    }

    async fn warm_turn(
        &self,
        mut live: LiveBox<V::Machine>,
        turn: &BoxTurn,
        steers: UnboundedReceiver<ChannelTurnSteer>,
    ) -> Outcome<V::Machine> {
        if let Some(detail) = needs_model(turn, live.machine.guest_protocol_version()) {
            turn_failed(&self.out, &turn.turn_id, TurnFailureReason::BoxBootFailed, detail);
            return Outcome::Kept(live);
        }
        let Some(files) = self.attachments(turn).await else {
            return Outcome::Kept(live);
        };
        let seconds = self.settings.budgets.boot.as_secs();
        let (failed, counted) = match self.standing.put(&live, Some(&turn.turn_id)) {
            Err(error) => (
                format!(
                    "recording the box of session {} for a supervisor restart failed: {error}",
                    *turn.session_id
                ),
                None,
            ),
            Ok(()) => match self.resume(&mut live).await {
                Resume::Resumed => return self.run_turn(live, turn, files, steers).await,
                Resume::Failed(error) => (
                    format!("resuming the paused box of session {} failed: {error}", *turn.session_id),
                    None,
                ),
                Resume::TimedOut => (
                    format!(
                        "the paused box of session {} did not resume within {seconds} s; send the turn again",
                        *turn.session_id
                    ),
                    None,
                ),
                Resume::Exited => (
                    format!(
                        "the Firecracker process of the paused box of session {} ended while it resumed; send the turn again",
                        *turn.session_id
                    ),
                    self.oom_counted(live.oom_kills),
                ),
            },
        };
        let gone = gone_order(&live);
        let (tap, tail, stopped) = stop_box(live, BoxEnd::ResumeFailed).await;
        turn_failed(
            &self.out,
            &turn.turn_id,
            TurnFailureReason::BoxBootFailed,
            with_count(format!("{failed}. Console: {tail}"), counted),
        );
        Outcome::Gone(tap, stopped, false, Some(gone.box_id.clone()), Some(gone))
    }

    async fn restore_for_turn(&self, turn: &BoxTurn, tap: &Tap) -> Result<Option<Restored>, RestoreFailure> {
        let restoring = (!turn.snapshots.is_empty())
            .then(|| expired(&turn.credential, "before its snapshot was restored"))
            .flatten();
        if let Some(detail) = restoring {
            return Err(RestoreFailure {
                report: Some(TurnFailureReason::DispatchCredentialExpired),
                detail,
            });
        }
        timeout_at(instant_at(turn.credential.expires_at), self.restore(turn, tap))
            .await
            .map_err(|_| RestoreFailure {
                report: Some(TurnFailureReason::DispatchCredentialExpired),
                detail: credential_expired(&turn.credential, "while its snapshot was restored"),
            })?
    }

    async fn cold_turn(
        &self,
        tap: Tap,
        turn: &BoxTurn,
        steers: UnboundedReceiver<ChannelTurnSteer>,
    ) -> Outcome<V::Machine> {
        let machine = match self.vmm.machine(&turn.session_id, &tap) {
            Ok(machine) => machine,
            Err(error) => {
                turn_failed(
                    &self.out,
                    &turn.turn_id,
                    TurnFailureReason::BoxBootFailed,
                    format!("preparing box {}: {error}", *turn.box_id),
                );
                return Outcome::Gone(tap, Ok(()), false, None, None);
            }
        };
        let drive = machine.drive();
        let retained = match drive.try_exists() {
            Ok(retained) => retained,
            Err(error) => {
                turn_failed(
                    &self.out,
                    &turn.turn_id,
                    TurnFailureReason::BoxBootFailed,
                    format!(
                        "checking the retained overlay drive {} for box {} failed: {error}; check the host disk and send the turn again",
                        drive.display(),
                        *turn.box_id
                    ),
                );
                return Outcome::Gone(tap, Ok(()), true, None, None);
            }
        };
        self.cold_boot(tap, turn, machine, retained, steers).await
    }

    async fn cold_boot(
        &self,
        tap: Tap,
        turn: &BoxTurn,
        mut machine: V::Machine,
        retained: bool,
        steers: UnboundedReceiver<ChannelTurnSteer>,
    ) -> Outcome<V::Machine> {
        let Some(files) = self.attachments(turn).await else {
            return Outcome::Gone(tap, Ok(()), retained, None, None);
        };
        let restored = if retained {
            None
        } else {
            match self.restore_for_turn(turn, &tap).await {
                Ok(restored) => restored,
                Err(RestoreFailure { report, detail }) => {
                    if let Some(reason) = report {
                        turn_failed(&self.out, &turn.turn_id, reason, detail);
                    }
                    return Outcome::Gone(tap, Ok(()), false, None, None);
                }
            }
        };
        let (image, hold) = match self.image(turn, retained).await {
            Ok(booted) => booted,
            Err(refusal) => {
                let detail = match restored.as_ref().map(|(path, _, _, _)| remove_file(path)) {
                    Some(Err(error)) => format!("{}; then {error}", refusal.detail),
                    _ => refusal.detail,
                };
                turn_failed(&self.out, &turn.turn_id, refusal.reason, detail);
                return Outcome::Gone(tap, Ok(()), retained, None, None);
            }
        };
        let (restore, archived, entries, charge) = restored
            .map_or((None, 0, 0, None), |(path, archived, entries, charge)| {
                (Some(path), archived, entries, Some(charge))
            });
        let sizes = restore.as_ref().map(|_| (archived, entries));
        let (budget, records) = boot_deadline(self.settings.budgets.boot, &image, &machine, sizes);
        let oom_kills = self.oom_baseline();
        let began = Instant::now();
        let booting = boot_or_exit(&mut machine, &image, restore.as_deref());
        let started = booted_or_stalled(booting, records, budget).await;
        let split = machine.instance_started().map(|at| (at - began, Instant::now() - at));
        let counted = match &started {
            Ok(Booted::Exited) => self.oom_counted(oom_kills),
            _ => None,
        };
        let cleaned = restore.as_deref().map_or(Ok(()), remove_file);
        drop(charge);
        let failed = match (started, cleaned) {
            (Ok(Booted::Started(Ok((guest, hello)))), Ok(())) => {
                match mismatch(&hello, &image).or_else(|| needs_model(turn, Some(hello.protocol_version))) {
                    None => {
                        let live = LiveBox::booted(turn, (machine, guest, tap), image, hold, oom_kills);
                        return self.first_turn(live, turn, files, retained, steers).await;
                    }
                    Some(mismatch) => mismatch,
                }
            }
            (Ok(Booted::Started(Ok(_))), Err(error)) => format!("box {} booted, then {error}", *turn.box_id),
            (Ok(Booted::Started(Err(error))), _) => format!("booting box {} failed: {error}", *turn.box_id),
            (Ok(Booted::Exited), _) => format!(
                "the Firecracker process of box {} ended while it booted; send the turn again",
                *turn.box_id
            ),
            (Err(record), _) => stalled(&turn.box_id, budget, split, &image, record, sizes),
        };
        self.boot_failed(machine, tap, turn, failed, counted, retained).await
    }

    async fn boot_failed(
        &self,
        machine: V::Machine,
        tap: Tap,
        turn: &BoxTurn,
        failed: String,
        counted: Option<String>,
        retained: bool,
    ) -> Outcome<V::Machine> {
        let tail = machine.console_tail();
        let stopped = end_box(machine, tap.index(), &turn.session_id, &turn.box_id, BoxEnd::BootFailed).await;
        turn_failed(
            &self.out,
            &turn.turn_id,
            TurnFailureReason::BoxBootFailed,
            with_count(format!("{failed}. Console: {tail}"), counted),
        );
        Outcome::Gone(tap, stopped, retained, Some(turn.box_id.clone()), None)
    }

    async fn first_turn(
        &self,
        live: LiveBox<V::Machine>,
        turn: &BoxTurn,
        attachments: Attachments,
        retained: bool,
        steers: UnboundedReceiver<ChannelTurnSteer>,
    ) -> Outcome<V::Machine> {
        let Err(error) = self.standing.put(&live, Some(&turn.turn_id)) else {
            return self.run_turn(live, turn, attachments, steers).await;
        };
        let (tap, tail, stopped) = stop_box(live, BoxEnd::NotRecorded).await;
        turn_failed(
            &self.out,
            &turn.turn_id,
            TurnFailureReason::BoxBootFailed,
            format!(
                "box {} booted, then recording it for a supervisor restart failed: {error}. Console: {tail}",
                *turn.box_id
            ),
        );
        Outcome::Gone(tap, stopped, retained, Some(turn.box_id.clone()), None)
    }

    async fn fetch(
        &self,
        turn_id: &EntityId,
        wanted: Vec<Place>,
        cache: &Arc<ChunkCache>,
        dir: &Path,
        deadline: Instant,
    ) -> Result<(), RestoreFailure> {
        let parts = restore_parts(wanted, DIGESTS_PER_PART);
        let (jobs, queue) = unbounded_channel::<(Arc<PartUrls>, Fetch)>();
        let asking = async move {
            for (index, part) in parts.into_iter().enumerate() {
                let key = Key {
                    turn_id: turn_id.clone(),
                    part: part_number(index)?,
                };
                let message = ChannelRestoreChunks {
                    chunks: part.iter().map(Place::to_wire).collect::<Result<_, _>>()?,
                    part: key.part,
                    turn_id: turn_id.clone(),
                    type_: ChannelRestoreChunksType::RestoreChunks,
                };
                let answer = self.restore_urls(&key, message.clone(), deadline).await?;
                let sizes = answer
                    .packs
                    .iter()
                    .map(|pack| (pack.pack_digest.as_str().to_string(), pack.size_bytes.get()))
                    .collect();
                let urls = Arc::new(PartUrls {
                    key,
                    message,
                    initial: pack_urls(answer),
                    fresh: OnceCell::new(),
                });
                for fetch in fetches(&part, &sizes)? {
                    jobs.send((Arc::clone(&urls), fetch))
                        .map_err(|_| "the pack downloads stopped".to_string())?;
                }
            }
            Ok::<(), RestoreFailure>(())
        };
        let runner = self.clone();
        let downloading = futures_util::stream::unfold(queue, |mut queue| async move {
            queue.recv().await.map(|job| (Ok::<_, RestoreFailure>(job), queue))
        })
        .try_for_each_concurrent(TRANSFERS, move |(urls, fetch)| {
            let runner = runner.clone();
            let cache = Arc::clone(cache);
            let dir = dir.to_path_buf();
            async move { runner.download_pack(urls, fetch, cache, dir, deadline).await }
        });
        futures_util::future::try_join(asking, downloading).await.map(|_| ())
    }

    async fn restore_urls(
        &self,
        key: &Key,
        message: ChannelRestoreChunks,
        deadline: Instant,
    ) -> Result<ChannelRestoreDownloads, RestoreFailure> {
        let mut waiting = self.answers.expect(key.clone());
        send_out(&self.out, ChannelHostMessage::from(message));
        match timeout_at(deadline, &mut waiting.answer).await {
            Ok(Ok(Answer::Downloads(answer))) => Ok(answer),
            Ok(Ok(Answer::Refused(_, detail))) => Err(RestoreFailure { report: None, detail }),
            Ok(Err(_)) | Err(_) => Err(RestoreFailure::from(format!(
                "the control plane did not answer {key} before its URLs would expire; check the channel to the control plane"
            ))),
        }
    }

    async fn renewed(&self, urls: &PartUrls, pack: &str, deadline: Instant) -> Result<String, RestoreFailure> {
        let fresh = urls
            .fresh
            .get_or_init(|| async {
                self.restore_urls(&urls.key, urls.message.clone(), deadline)
                    .await
                    .map(pack_urls)
            })
            .await;
        Ok(url_of(fresh.as_ref().map_err(Clone::clone)?, pack)?)
    }

    async fn download_pack(
        &self,
        urls: Arc<PartUrls>,
        fetch: Fetch,
        cache: Arc<ChunkCache>,
        dir: PathBuf,
        deadline: Instant,
    ) -> Result<(), RestoreFailure> {
        let named = fetch
            .chunks
            .first()
            .map_or(fetch.pack.as_str(), |place| place.digest.as_str());
        let staged = dir.join(format!("pack-{named}.part"));
        let attempts = {
            let renewal = self.renewed(&urls, &fetch.pack, deadline);
            let (url, renewal) = match urls.fresh.get() {
                None => (url_of(&urls.initial, &fetch.pack)?, Some(move |_: GaveUp| renewal)),
                Some(fresh) => (url_of(fresh.as_ref().map_err(Clone::clone)?, &fetch.pack)?, None),
            };
            transfer(
                url,
                |url| {
                    let (fetch, staged) = (&fetch, &staged);
                    async move {
                        match fetch.span {
                            Span::Whole => self.store.download(&url, staged).await,
                            Span::Range { first, last } => self.store.download_range(&url, staged, first, last).await,
                        }
                    }
                },
                renewal,
            )
            .await?
        };
        tokio::task::spawn_blocking(move || -> Result<(), String> {
            let bytes = std::fs::read(&staged).map_err(|error| format!("reading {}: {error}", staged.display()))?;
            remove_file(&staged)?;
            unpack(&fetch, &bytes, &cache)
        })
        .await
        .map_err(|error| format!("unpacking a pack stopped: {error}"))?
        .map_err(|error| RestoreFailure::from(counted(error, attempts)))
    }

    async fn fetch_within(
        &self,
        turn: &BoxTurn,
        wanted: Vec<Place>,
        cache: &Arc<ChunkCache>,
        dir: &Path,
        named: &str,
        expires: DateTime<FixedOffset>,
    ) -> Result<(), RestoreFailure> {
        if wanted.is_empty() {
            return Ok(());
        }
        let deadline = instant_at(expires);
        match timeout_at(deadline, self.fetch(&turn.turn_id, wanted, cache, dir, deadline)).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) if error.report.is_none() => Err(error),
            Ok(Err(error)) => Err(RestoreFailure::from(format!(
                "restoring {named}: {}; offer the turn again for fresh download URLs, or start a new session when the snapshot is damaged",
                error.detail
            ))),
            Err(_) => Err(RestoreFailure::from(format!(
                "the packs of {named} did not download before their URLs expired at {}; check the host's bandwidth to object storage and offer the turn again",
                expires.to_rfc3339()
            ))),
        }
    }

    async fn restore(&self, turn: &BoxTurn, tap: &Tap) -> Result<Option<Restored>, RestoreFailure> {
        telemetry::timed(Phase::Restore, self.restore_snapshot(turn, tap), |restored| {
            matches!(restored, Ok(Some(_)))
        })
        .await
    }

    async fn restore_root(
        &self,
        snapshot: &ChannelSnapshotDownload,
        file: &Path,
        named: &str,
        max_bytes: Option<u64>,
    ) -> Result<(), String> {
        let expires = snapshot.download_expires_at;
        let download = transfer::<GaveUp, _, _, Unrenewable>(
            snapshot.download_url.to_string(),
            |url| async move { self.store.download_bounded(&url, file, max_bytes).await },
            None,
        );
        match timeout_at(instant_at(expires), download).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(error)) => {
                Err(format!(
                    "{named} is unreadable: {error}; offer the turn again for fresh download URLs"
                ))
            }
            Err(_) => {
                Err(format!(
                    "the root of {named} did not download before its URL expired at {}; check the host's bandwidth to object storage and offer the turn again",
                    expires.to_rfc3339()
                ))
            }
        }
    }

    fn charge_restore(&self, named: &str, bytes: u64, charge_mib: u64) -> Result<Charge, RestoreFailure> {
        let disk = self.vmm.disk(&[]).map_err(|error| RestoreFailure {
            report: Some(TurnFailureReason::BoxBootFailed),
            detail: format!("restoring {named} of {bytes} bytes: reading the host's free disk failed: {error}; check the disk under the supervisor's data directory"),
        })?;
        disk.stages(self.reserves.mib(), self.staging.mib(), charge_mib)
            .map_err(|detail| RestoreFailure {
                report: Some(TurnFailureReason::BoxDiskFull),
                detail: format!("restoring {named} of {bytes} bytes: {detail}"),
            })?;
        Ok(self.staging.charge(charge_mib))
    }

    async fn restore_work(
        &self,
        snapshot: &ChannelSnapshotDownload,
        dir: &Path,
        named: &str,
        tap: &Tap,
    ) -> Result<Restored, RestoreFailure> {
        let overlay = u64::from(tap.disk_mib().get()) * 1024 * 1024;
        let bound = work_archive_bound(overlay);
        let download_mib = bound.div_ceil(1024 * 1024).saturating_sub(reserve_mib(tap.disk_mib()));
        let download = self.charge_restore(named, bound, download_mib)?;
        let target = dir.join("restore.tar");
        let measured = match self.restore_root(snapshot, &target, named, Some(bound)).await {
            Ok(()) => measure_work(&target, named, overlay).await,
            Err(detail) => Err(RestoreFailure::from(format!(
                "{detail}; a work archive for a box disk of {overlay} bytes holds at most {bound} bytes"
            ))),
        };
        drop(download);
        let charged = measured.and_then(|(archived, (bytes, entries))| {
            let charge = self.charge_restore(named, bytes, restore_charge_mib(bytes, tap.disk_mib()))?;
            Ok((archived, entries, charge))
        });
        if charged.is_err() {
            remove_file(&target).map_err(RestoreFailure::from)?;
        }
        let (archived, entries, charge) = charged?;
        Ok((target, archived, entries, charge))
    }

    async fn restore_snapshot(&self, turn: &BoxTurn, tap: &Tap) -> Result<Option<Restored>, RestoreFailure> {
        let unreadable = RestoreFailure::from;
        let Some(snapshot) = turn.snapshots.last() else {
            return Ok(None);
        };
        let named = format!(
            "snapshot {} (seq {}) of session {}",
            *snapshot.snapshot_id, snapshot.snapshot_seq.0, *turn.session_id
        );
        let dir = self.vmm.staging(&turn.session_id).map_err(unreadable)?;
        std::fs::create_dir_all(&dir).map_err(|error| unreadable(format!("creating {}: {error}", dir.display())))?;
        match &snapshot.format {
            ChannelSnapshotFormat::LegacyRoot => self.restore_legacy(turn, snapshot, &dir, &named, tap).await.map(Some),
            ChannelSnapshotFormat::Work => self.restore_work(snapshot, &dir, &named, tap).await.map(Some),
            ChannelSnapshotFormat::Unrecognised(format) => {
                tumpel_channel::update_required();
                Err(unreadable(format!(
                    "{named} is stored as {format}, which this supervisor cannot restore; update the supervisor"
                )))
            }
        }
    }

    async fn restore_legacy(
        &self,
        turn: &BoxTurn,
        snapshot: &ChannelSnapshotDownload,
        dir: &Path,
        named: &str,
        tap: &Tap,
    ) -> Result<Restored, RestoreFailure> {
        let unreadable = RestoreFailure::from;
        let expires = snapshot.download_expires_at;
        let file = dir.join("restore-root.json");
        self.restore_root(snapshot, &file, named, None)
            .await
            .map_err(unreadable)?;
        let damaged = |error: String| {
            unreadable(format!(
                "{named} is unreadable: {error}; the stored snapshot is damaged, so start a new session"
            ))
        };
        let cache = Arc::new(ChunkCache::new(dir.join(CHUNKS)));
        let reading = Arc::clone(&cache);
        let root_file = file.clone();
        let read = tokio::task::spawn_blocking(move || -> Result<(Vec<Place>, Vec<Place>), String> {
            let bytes =
                std::fs::read(&root_file).map_err(|error| format!("reading {}: {error}", root_file.display()))?;
            let root = decode_root(&bytes)?;
            reading.create()?;
            let wanted = lacking(&root, &reading)?;
            Ok((root, wanted))
        })
        .await
        .map_err(|error| unreadable(format!("reading the root of {named} stopped: {error}")))?;
        remove_file(&file).map_err(unreadable)?;
        let (root, wanted) = read.map_err(damaged)?;
        self.fetch_within(turn, wanted, &cache, dir, named, expires).await?;
        let reading = Arc::clone(&cache);
        let manifest_places = root.clone();
        let read = tokio::task::spawn_blocking(move || -> Result<(Layout, Vec<Place>), String> {
            let layout = decode_layout(&assemble(&manifest_places, &reading)?)?;
            let wanted = match &layout {
                Layout::Files(manifest) => {
                    lacking(manifest.values().flat_map(|stored| stored.chunks.iter()), &reading)?
                }
                Layout::Stream(chunks) => lacking(chunks, &reading)?,
            };
            Ok((layout, wanted))
        })
        .await
        .map_err(|error| unreadable(format!("reading the manifest of {named} stopped: {error}")))?;
        let (layout, wanted) = read.map_err(damaged)?;
        let overlay = u64::from(tap.disk_mib().get()) * 1024 * 1024;
        let (bytes, entries) = restore_size(named, &layout, overlay).map_err(unreadable)?;
        let charge = self.charge_restore(named, bytes, restore_charge_mib(bytes, tap.disk_mib()))?;
        self.fetch_within(turn, wanted, &cache, dir, named, expires).await?;
        let target = dir.join("restore.tar");
        let output = target.clone();
        let chunks = dir.join(CHUNKS);
        let cancel = CancelOnDrop(Arc::new(AtomicBool::new(false)));
        let cancelled = Arc::clone(&cancel.0);

        let reassembly = restore_budget(self.settings.budgets.boot, bytes, entries);
        let seconds = reassembly.as_secs();
        let outcome = timeout(reassembly, async {
            tokio::fs::File::create(&target)
                .await
                .map_err(|error| format!("creating {}: {error}", target.display()))?;
            tokio::task::spawn_blocking(move || rebuild_archive(layout, &cache, &output, &cancelled))
                .await
                .map_err(|error| format!("reassembling the files of {named} stopped: {error}"))?
        })
        .await;
        if outcome.is_err() {
            cancel.0.store(true, Ordering::Relaxed);
            remove_file(&target).map_err(unreadable)?;
        }
        match outcome {
            Ok(Ok((archived, extracted))) => {
                remove_dir(&chunks).map_err(unreadable)?;
                let (_, entries) = extracted
                    .map_or(Ok((bytes, entries)), |parsed| fits(named, parsed, overlay))
                    .map_err(unreadable)?;
                Ok((target, archived, entries, charge))
            }
            Ok(Err(error)) => Err(unreadable(format!(
                "reassembling the files of {named} failed: {error}; the stored snapshot is damaged, so start a new session"
            ))),
            Err(_) => Err(unreadable(format!(
                "reassembling the files of {named} took longer than {seconds} s for {bytes} bytes in {entries} entries; send the turn again"
            ))),
        }
    }

    async fn start(
        &self,
        live: &mut LiveBox<V::Machine>,
        turn: &BoxTurn,
        start: GuestTurnStart,
        steers: UnboundedReceiver<ChannelTurnSteer>,
    ) -> Followed {
        let started = Instant::now();
        if let Err(error) = live.guest.send(&GuestInput::GuestTurnStart(start)).await {
            return Followed::Ended(Err(Failure::turn(
                TurnFailureReason::BoxBootFailed,
                format!("handing turn {} to the guest failed: {error}", *turn.turn_id),
            )));
        }
        live.machine.clear_console();
        let end = started + Duration::from_secs(u64::from(turn.turn_seconds.get()));
        let state = Follow {
            end,
            first_line: end,
            repository_ready: false,
            seen_line: turn.prebuild_commit_sha.is_some(),
            error: None,
            steers,
        };
        let phases = (
            Some(telemetry::phase(Phase::Clone)),
            Some(telemetry::phase(Phase::FirstOutput)),
        );
        self.follow(live, &turn.turn_id, state, phases).await
    }

    async fn resume_turn(
        &self,
        mut live: LiveBox<V::Machine>,
        parked: Box<Parked>,
        steers: UnboundedReceiver<ChannelTurnSteer>,
    ) -> Outcome<V::Machine> {
        let parked = *parked;
        let span = parked.telemetry.as_ref().map_or_else(tracing::Span::none, |carried| {
            telemetry::resumed(&parked.turn_id, &live.session_id, carried)
        });
        async {
            let followed = self
                .follow(&mut live, &parked.turn_id, parked.left.resume(steers), (None, None))
                .await;
            self.end_turn(live, &parked.turn_id, followed).await
        }
        .instrument(span)
        .await
    }

    async fn run_turn(
        &self,
        mut live: LiveBox<V::Machine>,
        turn: &BoxTurn,
        attachments: Attachments,
        steers: UnboundedReceiver<ChannelTurnSteer>,
    ) -> Outcome<V::Machine> {
        let typed_files = live
            .machine
            .guest_protocol_version()
            .is_some_and(|version| version.get() >= tumpel_guest::PERSONA_FILE_MEDIA_PROTOCOL);
        let start = turn
            .prebuild_commit_sha
            .as_deref()
            .map(GuestTurnStartPrebuildCommitSha::try_from)
            .transpose()
            .map(|prebuild_commit_sha| GuestTurnStart {
                credential: turn.credential.clone(),
                files: if typed_files { Vec::new() } else { attachments.files },
                files_with_media_type: if typed_files {
                    attachments.files_with_media_type
                } else {
                    Vec::new()
                },
                tools: attachments.tools,
                git_author_email: turn.git_author_email.clone(),
                git_author_name: turn.git_author_name.clone(),
                last_line_seq: turn.last_line_seq.clone(),
                model: turn.model.clone(),
                prompt: turn.prompt.clone(),
                repository: turn.repository.clone(),
                turn_id: turn.turn_id.clone(),
                type_: GuestTurnStartType::TurnStart,
                prebuild_commit_sha,
                turn_seconds: Some(turn.turn_seconds),
            })
            .map_err(|error| {
                Failure::turn(
                    TurnFailureReason::BoxBootFailed,
                    format!(
                        "turn {} names a prebuild commit the guest does not take: {error}",
                        *turn.turn_id
                    ),
                )
            });
        live.box_retention = turn.box_retention.clone();
        let followed = match (self.standing.put(&live, Some(&turn.turn_id)), start) {
            (Err(error), _) => Followed::Ended(Err(Failure::turn(
                TurnFailureReason::BoxBootFailed,
                format!(
                    "recording the box of session {} for a supervisor restart failed: {error}",
                    *turn.session_id
                ),
            ))),
            (Ok(()), Ok(start)) => self.start(&mut live, turn, start, steers).await,
            (Ok(()), Err(failure)) => Followed::Ended(Err(failure)),
        };
        self.end_turn(live, &turn.turn_id, followed).await
    }

    async fn end_turn(
        &self,
        mut live: LiveBox<V::Machine>,
        turn_id: &EntityId,
        followed: Followed,
    ) -> Outcome<V::Machine> {
        let result = match followed {
            Followed::Ended(result) => result,
            Followed::Parked(left) => {
                return Outcome::Parked(
                    live,
                    Box::new(Parked {
                        turn_id: turn_id.clone(),
                        left,
                        telemetry: telemetry::parked(),
                    }),
                )
            }
        };
        self.cancels.forget(turn_id);
        live.dirty = true;
        let console = console_during_turn(&live.machine.console_tail());
        let result = result.map_err(|failure| match failure.report {
            Report::Turn(TurnFailureReason::CreditExhausted, _) | Report::Clone(_) => failure,
            Report::Turn(..) => Failure {
                detail: format!("{} {console}", failure.detail),
                ..failure
            },
            Report::Lost(reason) => Failure {
                report: Report::Turn(reason, None),
                detail: with_count(
                    format!("{} {console}", failure.detail),
                    self.oom_counted(live.oom_kills),
                ),
            },
        });
        match (result, live.credential_file.take()) {
            (Ok((last_line_seq, warning)), file) => emit(
                &self.out,
                ChannelTurnComplete {
                    credential_file: file.and_then(|file| file.try_into().ok()),
                    completed_at: now(),
                    last_line_seq,
                    warning,
                    turn_id: turn_id.clone(),
                    type_: ChannelTurnCompleteType::TurnComplete,
                },
            ),
            (
                Err(Failure {
                    report: Report::Turn(reason, resets_at),
                    detail,
                }),
                file,
            ) => emit(
                &self.out,
                ChannelTurnFailed {
                    credential_file: file.and_then(|file| file.try_into().ok()),
                    detail: reported("the turn failure detail", &detail),
                    failed_at: now(),
                    reason,
                    resets_at,
                    turn_id: turn_id.clone(),
                    type_: ChannelTurnFailedType::TurnFailed,
                },
            ),
            (
                Err(Failure {
                    report: Report::Lost(reason),
                    detail,
                }),
                _,
            ) => {
                turn_failed(&self.out, turn_id, reason, detail);
            }
            (
                Err(Failure {
                    report: Report::Clone(cause),
                    detail,
                }),
                _,
            ) => emit(
                &self.out,
                ChannelTurnRepositoryCloneFailed {
                    cause,
                    detail: reported("the repository clone failure detail", &detail),
                    failed_at: now(),
                    turn_id: turn_id.clone(),
                    type_: ChannelTurnRepositoryCloneFailedType::TurnRepositoryCloneFailed,
                },
            ),
        }
        self.recover(live).await
    }

    async fn recover(&self, mut live: LiveBox<V::Machine>) -> Outcome<V::Machine> {
        let failed = match timeout(self.settings.budgets.boot, live.machine.reconnect(&mut live.guest)).await {
            Ok(Ok(())) => return self.pause(live).await,
            Ok(Err(error)) => error,
            Err(_) => format!(
                "the guest did not answer a new connection within {} s",
                self.settings.budgets.boot.as_secs()
            ),
        };
        let session = live.session_id.to_string();
        let gone = gone_order(&live);
        let (tap, tail, stopped) = stop_box(live, BoxEnd::RecoverFailed).await;
        eprintln!(
            "tumpel-supervisor: the box of session {session} did not take a new guest connection and was stopped: {failed}. Console: {tail}"
        );
        Outcome::Gone(tap, stopped, false, Some(gone.box_id.clone()), Some(gone))
    }

    async fn pause(&self, mut live: LiveBox<V::Machine>) -> Outcome<V::Machine> {
        let failed = match timeout(self.settings.budgets.boot, live.machine.pause()).await {
            Ok(Ok(())) => match self.standing.put(&live, None) {
                Ok(()) => return Outcome::Kept(live),
                Err(error) => format!("recording it for a supervisor restart failed: {error}"),
            },
            Ok(Err(error)) => error,
            Err(_) => format!(
                "pausing did not finish within {} s",
                self.settings.budgets.boot.as_secs()
            ),
        };
        let gone = gone_order(&live);
        let (tap, tail, stopped) = stop_box(live, BoxEnd::PauseFailed).await;
        eprintln!(
            "tumpel-supervisor: a box could not be paused after its turn and was stopped: {failed}. Console: {tail}"
        );
        Outcome::Gone(tap, stopped, false, Some(gone.box_id.clone()), Some(gone))
    }

    fn no_first_output(&self, turn_id: &EntityId) -> Failure {
        Failure::turn(
            TurnFailureReason::NoFirstOutput,
            format!(
                "turn {} sent no line within {} s of its repository being ready (budgets.firstLineSeconds in runtime.json).",
                **turn_id,
                self.settings.budgets.first_line.as_secs()
            ),
        )
    }

    fn timed_out(turn_id: &EntityId) -> Failure {
        Failure::turn(
            TurnFailureReason::TurnTimedOut,
            format!(
                "turn {} ran past the turnSeconds of its offer; send a smaller prompt or raise turnTotalBudgetSeconds.",
                **turn_id
            ),
        )
    }

    fn silent(&self, turn_id: &EntityId, cancelling: bool, waiting_for_first: bool) -> Failure {
        if cancelling {
            return cancel_unanswered(turn_id);
        }
        if waiting_for_first {
            return self.no_first_output(turn_id);
        }
        Self::timed_out(turn_id)
    }

    fn line(
        &self,
        state: &mut Follow,
        protocol: &GuestHarnessProtocol,
        first_output: &mut Option<tracing::Span>,
        output: GuestTurnLine,
    ) -> Result<(), Failure> {
        if responds(protocol, &output.text) {
            state.seen_line = true;
            if let Some(phase) = first_output.take() {
                telemetry::reached(&phase);
            }
        }
        state.error = state.error.take().or_else(|| error_result(protocol, &output.text));
        let Some(first_line_seq) = u64::try_from(output.line_seq.0).ok().and_then(NonZeroU64::new) else {
            return Err(Failure::turn(
                TurnFailureReason::HarnessExited,
                format!("the guest sent line {}; line numbers start at 1", output.line_seq.0),
            ));
        };
        emit(
            &self.out,
            ChannelTurnLines {
                first_line_seq,
                lines: vec![output.text],
                turn_id: output.turn_id,
                type_: ChannelTurnLinesType::TurnLines,
            },
        );
        Ok(())
    }

    async fn follow(
        &self,
        live: &mut LiveBox<V::Machine>,
        turn_id: &EntityId,
        mut state: Follow,
        phases: (Option<tracing::Span>, Option<tracing::Span>),
    ) -> Followed {
        let protocol = live.image.harness().protocol.clone();
        let ((mut cloning, mut first_output), mut parking) = (phases, self.parking.clone());
        let mut cancelling = false;
        loop {
            let waiting_for_first = !state.seen_line && state.first_line < state.end;
            let deadline = if waiting_for_first { state.first_line } else { state.end };
            let received = tokio::select! {
                biased;
                () = self.cancels.cancelled(turn_id), if !cancelling => None,
                true = async { parking.wait_for(|parking| *parking).await.is_ok() }, if live.guest.between_frames() => {
                    if live.guest.between_frames() {
                        return Followed::Parked(state.park());
                    }
                    continue;
                }
                Some(steer) = state.steers.recv(), if state.repository_ready => {
                    if let Err(error) = live.guest.send(&GuestInput::ChannelTurnSteer(steer)).await {
                        return Followed::Ended(Err(guest_lost(&error)));
                    }
                    continue;
                }
                received = timeout_at(deadline, live.guest.receive()) => Some(received),
            };
            let Some(received) = received else {
                cancelling = true;
                if let Err(failure) = cancel(live, turn_id, &mut state).await {
                    return Followed::Ended(Err(failure));
                }
                continue;
            };
            let Ok(received) = received else {
                return Followed::Ended(Err(self.silent(turn_id, cancelling, waiting_for_first)));
            };
            match received {
                Ok(GuestMessage::Unrecognised(_)) => tumpel_channel::update_required(),
                Err(error) => return Followed::Ended(Err(guest_lost(&error))),
                Ok(GuestMessage::GuestTurnRepositoryReady(ready))
                    if ready.turn_id == *turn_id && !state.repository_ready =>
                {
                    state.repository_ready = true;
                    if let Some(phase) = cloning.take() {
                        telemetry::reached(&phase);
                    }
                    state.first_line = Instant::now() + self.settings.budgets.first_line;
                    emit(
                        &self.out,
                        ChannelTurnRepositoryReady {
                            turn_id: ready.turn_id,
                            type_: ChannelTurnRepositoryReadyType::TurnRepositoryReady,
                            prebuild_input_digest: ready.prebuild_input_digest,
                        },
                    );
                }
                Ok(GuestMessage::GuestTurnLine(output)) if output.turn_id == *turn_id => {
                    if let Err(failure) = self.line(&mut state, &protocol, &mut first_output, output) {
                        return Followed::Ended(Err(failure));
                    }
                }
                Ok(GuestMessage::ChannelTurnSteerDelivered(delivered)) if delivered.turn_id == *turn_id => {
                    emit(&self.out, delivered);
                }
                Ok(GuestMessage::GuestTurnEnd(end)) if end.turn_id == *turn_id => {
                    live.credential_file = end.credential_file.as_deref().cloned();
                    telemetry::guest_metrics(&end.metrics);
                    let error = state.error.or_else(|| exit_result(&protocol, &end));
                    let resets_at = end.plan_limit_resets_at;
                    return Followed::Ended(turn_end(end, error).map_err(|(reason, detail)| {
                        let resets_at = resets_at.filter(|_| reason == TurnFailureReason::PlanLimitReached);
                        Failure {
                            report: Report::Turn(reason, resets_at),
                            detail,
                        }
                    }));
                }
                Ok(GuestMessage::GuestTurnRepositoryCloneFailed(failed)) if failed.turn_id == *turn_id => {
                    return Followed::Ended(Err(Failure {
                        report: Report::Clone(failed.cause),
                        detail: failed.detail.into(),
                    }));
                }
                Ok(other) => {
                    return Followed::Ended(Err(Failure::turn(
                        TurnFailureReason::HarnessExited,
                        format!("the guest sent {other:?} during turn {}.", **turn_id),
                    )))
                }
            }
        }
    }

    async fn snapshot(&self, mut live: LiveBox<V::Machine>, order: &SnapshotOrder) -> Outcome<V::Machine> {
        let capturing = live
            .machine
            .guest_protocol_version()
            .is_some_and(|version| version.get() >= SNAPSHOT_CAPTURE_GUEST_PROTOCOL);
        if !capturing {
            let detail = format!(
                "the box of session {} runs a guest image older than guest protocol {SNAPSHOT_CAPTURE_GUEST_PROTOCOL}, which cannot write a snapshot file; tear the box down so the next turn boots a current image",
                *order.session_id
            );
            self.answer_snapshot(order, Err((ChannelSnapshotFailureReason::SnapshotUnwritable, detail)));
            return Outcome::SnapshotFailed(live);
        }
        if let Some(failed) = self.resume_for_snapshot(&mut live, order).await {
            let gone = gone_order(&live);
            let (tap, tail, stopped) = stop_box(live, BoxEnd::ResumeFailed).await;
            let detail = format!("{failed}. Console: {tail}");
            self.answer_snapshot(order, Err((ChannelSnapshotFailureReason::SnapshotUnwritable, detail)));
            return Outcome::Gone(tap, stopped, false, Some(gone.box_id.clone()), Some(gone));
        }
        let captured = self.write_snapshot(&mut live, order).await;
        let kept = match captured {
            Captured::Lost(..) => self.recover(live).await,
            Captured::Written(_) | Captured::Refused(..) => self.pause(live).await,
        };
        let Outcome::Kept(live) = kept else {
            let failed = match captured {
                Captured::Written(_) => (
                    ChannelSnapshotFailureReason::SnapshotUnwritable,
                    format!(
                        "the box of session {} wrote snapshot {} but could not be paused afterwards and was stopped",
                        *order.session_id, *order.snapshot_id
                    ),
                ),
                Captured::Refused(reason, detail) | Captured::Lost(reason, detail) => (reason, detail),
            };
            self.answer_snapshot(order, Err(failed));
            return kept;
        };
        let written = match captured {
            Captured::Written(written) => written,
            Captured::Refused(reason, detail) | Captured::Lost(reason, detail) => {
                self.answer_snapshot(order, Err((reason, detail)));
                return Outcome::SnapshotFailed(live);
            }
        };
        let stored = tokio::select! {
            biased;
            () = self.cancels.cancelled(&order.snapshot_id) => None,
            stored = self.store_object(live.machine.drive(), order, &written) => Some(stored),
        };
        let Some(stored) = stored else {
            self.cancels.forget(&order.snapshot_id);
            return Outcome::Kept(live);
        };
        let failed = stored.is_err();
        self.answer_snapshot(order, stored.map(|()| written));
        if failed {
            return Outcome::SnapshotFailed(live);
        }
        Outcome::Kept(live)
    }

    async fn resume_for_snapshot(&self, live: &mut LiveBox<V::Machine>, order: &SnapshotOrder) -> Option<String> {
        let (session, snapshot) = (&*order.session_id, &*order.snapshot_id);
        match self.resume(live).await {
            Resume::Resumed => None,
            Resume::Failed(error) => Some(format!(
                "resuming the paused box of session {session} to write snapshot {snapshot} failed: {error}"
            )),
            Resume::TimedOut => Some(format!(
                "the paused box of session {session} did not resume within {} s to write snapshot {snapshot}",
                self.settings.budgets.boot.as_secs()
            )),
            Resume::Exited => Some(format!(
                "the Firecracker process of the paused box of session {session} ended while it resumed to write snapshot {snapshot}"
            )),
        }
    }

    async fn write_snapshot(&self, live: &mut LiveBox<V::Machine>, order: &SnapshotOrder) -> Captured {
        let capture = GuestInput::GuestSnapshotCapture(GuestSnapshotCapture {
            capture: order.capture.clone().unwrap_or(ChannelSnapshotCapture::Work),
            snapshot_id: order.snapshot_id.clone(),
            type_: GuestSnapshotCaptureType::SnapshotCapture,
        });
        if let Err(error) = live.guest.send(&capture).await {
            return Captured::Lost(
                ChannelSnapshotFailureReason::SnapshotUnwritable,
                format!("asking the guest for snapshot {} failed: {error}", *order.snapshot_id),
            );
        }
        let deadline = instant_at(order.upload_expires_at);
        loop {
            let Ok(received) = timeout_at(deadline, live.guest.receive()).await else {
                return Captured::Lost(
                    ChannelSnapshotFailureReason::SnapshotTimedOut,
                    format!(
                        "the guest did not write snapshot {} before its upload URL expired at {}; raise snapshotDeadlineSeconds on the control plane",
                        *order.snapshot_id,
                        order.upload_expires_at.to_rfc3339()
                    ),
                );
            };
            match received {
                Ok(GuestMessage::Unrecognised(_)) => tumpel_channel::update_required(),
                Ok(GuestMessage::GuestSnapshotWritten(written)) if written.snapshot_id == order.snapshot_id => {
                    return Captured::Written(written)
                }
                Ok(GuestMessage::GuestSnapshotFailed(failed)) if failed.snapshot_id == order.snapshot_id => {
                    let reason = match failed.reason {
                        GuestSnapshotFailureReason::WorkUnreadable => ChannelSnapshotFailureReason::WorkUnreadable,
                        GuestSnapshotFailureReason::UpperDirectoryUnreadable => {
                            ChannelSnapshotFailureReason::UpperDirectoryUnreadable
                        }
                        GuestSnapshotFailureReason::SnapshotUnwritable
                        | GuestSnapshotFailureReason::Unrecognised(_) => {
                            ChannelSnapshotFailureReason::SnapshotUnwritable
                        }
                    };
                    return Captured::Refused(reason, String::from(failed.detail));
                }
                Ok(other) => {
                    return Captured::Lost(
                        ChannelSnapshotFailureReason::SnapshotUnwritable,
                        format!("the guest sent {other:?} while writing snapshot {}", *order.snapshot_id),
                    )
                }
                Err(error) => {
                    return Captured::Lost(
                        ChannelSnapshotFailureReason::SnapshotUnwritable,
                        format!(
                            "the guest connection dropped while writing snapshot {}: {error}",
                            *order.snapshot_id
                        ),
                    )
                }
            }
        }
    }

    async fn store_object(
        &self,
        drive: PathBuf,
        order: &SnapshotOrder,
        written: &GuestSnapshotWritten,
    ) -> Result<(), (ChannelSnapshotFailureReason, String)> {
        let deadline = instant_at(order.upload_expires_at);
        if deadline <= Instant::now() {
            return Err(upload_expired(order, "the guest wrote the snapshot too late"));
        }
        let charge = self.charge_object(written.size_bytes.get()).map_err(unreadable)?;
        let dir = self
            .vmm
            .staging(&order.session_id)
            .map_err(unreadable)?
            .join(format!("snapshot-{:08}", order.snapshot_seq.0));
        std::fs::create_dir_all(&dir).map_err(|error| unreadable(format!("creating {}: {error}", dir.display())))?;
        let staged = Arc::new(Staged { dir, _charge: charge });
        let stored = self.upload_object(drive, order, written, &staged, deadline).await;
        let removed = Arc::into_inner(staged)
            .map_or(Ok(()), Staged::remove)
            .map_err(unreadable);
        stored?;
        removed
    }

    fn charge_object(&self, bytes: u64) -> Result<Charge, String> {
        let charge_mib = bytes.div_ceil(1024 * 1024);
        let disk = self.vmm.disk(&[]).map_err(|error| {
            format!(
                "reading the host's free disk failed: {error}; check the disk under the supervisor's data directory"
            )
        })?;
        disk.stages(self.reserves.mib(), self.staging.mib(), charge_mib)
            .map_err(|detail| {
                format!("staging the snapshot's {bytes} bytes: {detail}; the next turn's snapshot tries again")
            })?;
        Ok(self.staging.charge(charge_mib))
    }

    async fn upload_object(
        &self,
        drive: PathBuf,
        order: &SnapshotOrder,
        written: &GuestSnapshotWritten,
        staged: &Arc<Staged>,
        deadline: Instant,
    ) -> Result<(), (ChannelSnapshotFailureReason, String)> {
        let file = staged.dir.join(SNAPSHOT_OBJECT);
        let copying = {
            let (vmm, owner, snapshot_id) = (Arc::clone(&self.vmm), Arc::clone(staged), order.snapshot_id.clone());
            let size = written.size_bytes.get();
            tokio::task::spawn_blocking(move || {
                vmm.copy_snapshot(&drive, &snapshot_id, &owner.dir.join(SNAPSHOT_OBJECT), size)
            })
        };
        let copied = match timeout_at(deadline, copying).await {
            Ok(Ok(Ok(copied))) => copied,
            Ok(Ok(Err(error))) => {
                return Err((
                    ChannelSnapshotFailureReason::SnapshotUnwritable,
                    format!(
                        "reading snapshot {} off the box's drive failed: {error}",
                        *order.snapshot_id
                    ),
                ))
            }
            Ok(Err(error)) => return Err(unreadable(format!("copying the snapshot file stopped: {error}"))),
            Err(_) => {
                return Err(upload_expired(
                    order,
                    "its file was still being copied off the box's drive",
                ))
            }
        };
        if copied != written.size_bytes.get() {
            return Err((
                ChannelSnapshotFailureReason::SnapshotUnwritable,
                format!(
                    "the guest wrote snapshot {} as {} bytes but the box's drive holds {copied}; the next turn's snapshot tries again",
                    *order.snapshot_id, written.size_bytes
                ),
            ));
        }
        let store = &*self.store;
        let file = &file;
        let upload = transfer::<GaveUp, _, _, Unrenewable>(
            order.upload_url.clone(),
            |url| async move { store.upload(&url, file).await },
            None,
        );
        match timeout_at(deadline, upload).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(gave)) => Err(not_stored(order, &gave)),
            Err(_) => Err(upload_expired(order, "its file was still uploading")),
        }
    }

    fn answer_snapshot(
        &self,
        order: &SnapshotOrder,
        answer: Result<GuestSnapshotWritten, (ChannelSnapshotFailureReason, String)>,
    ) {
        self.cancels.forget(&order.snapshot_id);
        let outgoing: ChannelHostMessage = match answer {
            Ok(written) => ChannelSnapshotDone {
                digest: written.digest,
                size_bytes: written.size_bytes,
                snapshot_id: order.snapshot_id.clone(),
                type_: ChannelSnapshotDoneType::SnapshotDone,
            }
            .into(),
            Err((reason, detail)) => ChannelSnapshotFailed {
                detail: reported("the snapshot failure detail", &detail),
                failed_at: now(),
                reason,
                snapshot_id: order.snapshot_id.clone(),
                type_: ChannelSnapshotFailedType::SnapshotFailed,
            }
            .into(),
        };
        telemetry::ended(&outgoing);
        send_out(&self.out, outgoing);
    }
}

struct PartUrls {
    key: Key,
    message: ChannelRestoreChunks,
    initial: BTreeMap<String, String>,
    fresh: OnceCell<Result<BTreeMap<String, String>, RestoreFailure>>,
}

fn pack_urls(answer: ChannelRestoreDownloads) -> BTreeMap<String, String> {
    answer
        .packs
        .into_iter()
        .map(|pack| (pack.pack_digest.as_str().to_string(), String::from(pack.url)))
        .collect()
}

fn url_of(urls: &BTreeMap<String, String>, pack: &str) -> Result<String, String> {
    urls.get(pack).cloned().ok_or_else(|| format!("pack {pack} has no URL"))
}

enum Captured {
    Written(GuestSnapshotWritten),
    Refused(ChannelSnapshotFailureReason, String),
    Lost(ChannelSnapshotFailureReason, String),
}

struct Staged {
    dir: PathBuf,
    _charge: Charge,
}

impl Staged {
    fn remove(mut self) -> Result<(), String> {
        remove_dir(&std::mem::take(&mut self.dir))
    }
}

impl Drop for Staged {
    fn drop(&mut self) {
        if !self.dir.as_os_str().is_empty() {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

fn unreadable(detail: String) -> (ChannelSnapshotFailureReason, String) {
    (ChannelSnapshotFailureReason::UpperDirectoryUnreadable, detail)
}

fn upload_expired(order: &SnapshotOrder, detail: &str) -> (ChannelSnapshotFailureReason, String) {
    (
        ChannelSnapshotFailureReason::UploadExpired,
        format!(
            "the upload URLs of snapshot {} expired at {} before it was stored: {detail}; raise snapshotDeadlineSeconds on the control plane or check the host's bandwidth",
            *order.snapshot_id,
            order.upload_expires_at.to_rfc3339()
        ),
    )
}

fn not_stored(order: &SnapshotOrder, gave: &GaveUp) -> (ChannelSnapshotFailureReason, String) {
    match gave.error {
        TransferError::Unreadable(_) => unreadable(gave.to_string()),
        _ => (
            ChannelSnapshotFailureReason::UploadRejected,
            format!(
                "object storage refused snapshot {}: {gave}; check the control plane's storage signing",
                *order.snapshot_id
            ),
        ),
    }
}

pub(crate) fn remove_dir(path: &Path) -> Result<(), String> {
    match std::fs::remove_dir_all(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("removing {}: {error}", path.display()))
        }
        _ => Ok(()),
    }
}

fn needs_model(turn: &BoxTurn, guest_protocol: Option<NonZeroU32>) -> Option<String> {
    let spoken = guest_protocol.map_or(0, NonZeroU32::get);
    (turn.model.is_none() && spoken < OPTIONAL_MODEL_GUEST_PROTOCOL).then(|| {
        format!(
            "turn {} names no model, which takes guest protocol {OPTIONAL_MODEL_GUEST_PROTOCOL}, and the box of session {} speaks guest protocol {spoken}; stop the session and send the turn again to boot a current box, or name a model",
            *turn.turn_id, *turn.session_id
        )
    })
}

fn takes_steers(turn: &BoxTurn, guest_protocol: Option<NonZeroU32>) -> bool {
    turn.prebuild_commit_sha.is_none() && harness_takes_steers(turn.image.harness().0, guest_protocol)
}

fn harness_takes_steers(harness: &str, guest_protocol: Option<NonZeroU32>) -> bool {
    harness == "ClaudeCode" && guest_protocol.is_some_and(|spoken| spoken.get() >= STEER_GUEST_PROTOCOL)
}

fn fresh_guest_protocol(turn: &BoxTurn) -> Option<NonZeroU32> {
    match turn.image {
        BootOrder::Layered(_) => NonZeroU32::new(u32::from(tumpel_channel::GUEST_PROTOCOL_VERSION)),
        BootOrder::Full(_) => None,
    }
}

fn mismatch(hello: &GuestHello, boot: &Boot) -> Option<String> {
    let spoken = hello.protocol_version.get();
    let oldest = u32::from(GuestProtocol::OLDEST);
    let newest = u32::from(tumpel_channel::GUEST_PROTOCOL_VERSION);
    let named = boot.named();
    if spoken < oldest {
        return Some(format!(
            "the guest of {named} speaks guest protocol {spoken}, this supervisor speaks {oldest} to {newest}; the image is older than the supervisor, push an images-vX.Y.Z tag to publish images built for it"
        ));
    }
    if spoken > newest {
        return Some(format!(
            "the guest of {named} speaks guest protocol {spoken}, this supervisor speaks {oldest} to {newest}; the image is newer than the supervisor, update the supervisor"
        ));
    }
    let expected = boot.harness();
    if *hello.harness == *expected.harness && *hello.harness_version == *expected.harness_version {
        return None;
    }
    Some(format!(
        "the guest runs {} {}, {named} promises {} {}; publish the release again so its images and layers are built again",
        *hello.harness, *hello.harness_version, *expected.harness, *expected.harness_version
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Taken {
    Handed,
    Crashed,
}

pub struct Startup {
    pub handover: SupervisorHandover,
    pub standing: Option<SupervisorHandover>,
    pub taken: Taken,
}

pub struct Abandoned {
    pub reason: TurnFailureReason,
    pub cause: String,
}

pub enum Input {
    Command(Command),
    Setup(SetupCommand),
    HandOver(oneshot::Sender<()>),
    Settled(oneshot::Sender<SupervisorHandover>),
    Abandon(oneshot::Sender<()>, Abandoned),
    SnapshotAccepted(EntityId),
    SnapshotFailed(EntityId),
    SnapshotNotStored(EntityId),
    AnswersLost,
    Welcomed(Vec<ChannelBoxHold>),
    RetiredStored(EntityId, EntityId),
    Reading(Reading),
    LineChanged,
    Oversubscribed(i32),
    Go(Box<BoxTurn>),
    NotWanted(Vec<EntityId>),
}

#[expect(
    clippy::expect_used,
    reason = "every slot key is the to_string of the EntityId of the command, handover or event that made the slot"
)]
fn held_session(session: &str) -> EntityId {
    EntityId::try_from(session).expect("a slot key is an EntityId")
}

#[expect(
    clippy::expect_used,
    reason = "every setup key is the to_string of the claudeSetupId of its SetupOrder"
)]
fn held_setup(claude_setup_id: &str) -> EntityId {
    EntityId::try_from(claude_setup_id).expect("a setup key is an EntityId")
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct SuspendedDisk {
    session_id: EntityId,
    box_id: EntityId,
    last_used_at: DateTime<FixedOffset>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct PendingEviction {
    session_id: EntityId,
    box_id: EntityId,
    disk_bytes: i64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct WarmLastUsed {
    box_id: EntityId,
    last_used_at: DateTime<FixedOffset>,
}

#[derive(Clone, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct SuspendedRecord {
    disks: Vec<SuspendedDisk>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    evicting: Vec<PendingEviction>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    warm_last_used_at: BTreeMap<String, WarmLastUsed>,
}

pub struct Lifecycle<V: Vmm, S: Store> {
    runner: Runner<V, S>,
    pool: TapPool,
    slots: HashMap<String, Slot<V::Machine>>,
    asked: HashMap<String, Asked>,
    harnesses: Harnesses,
    stuck: HashMap<String, Stuck>,
    ending: BTreeMap<u8, Ending>,
    suspended_path: PathBuf,
    suspended: BTreeMap<String, SuspendedDisk>,
    pending_lost: Vec<SuspendedDisk>,
    pending_evictions: Vec<PendingEviction>,
    last_used_at: Option<DateTime<FixedOffset>>,
    last_evicted_at: Option<Instant>,
    events: UnboundedSender<Event<V::Machine>>,
    finished: Option<UnboundedReceiver<Event<V::Machine>>>,
    warm: watch::Sender<u32>,
    boxes: watch::Sender<u32>,
    sessions: watch::Sender<Vec<EntityId>>,
    claude_setups: watch::Sender<Vec<EntityId>>,
    turns: watch::Sender<Vec<EntityId>>,
    holdings: watch::Sender<Held>,
    guests: watch::Sender<Vec<BoxGuest>>,
    setups: HashMap<String, UnboundedSender<SetupInput>>,
    setup_tasks: HashMap<String, JoinHandle<()>>,
    mode: Mode,
    parking: watch::Sender<bool>,
    handing: Option<(oneshot::Sender<()>, AbortHandle)>,
    handover: Option<SupervisorHandover>,
    welcomed: bool,
    exit_waits: u64,
    health: Health,
    deteriorated: watch::Sender<bool>,
}

impl<V: Vmm, S: Store> Lifecycle<V, S> {
    pub fn new(vmm: V, store: S, settings: Settings, pool: TapPool, out: Out, standing: PathBuf, line: Line) -> Self {
        let (events, finished) = unbounded_channel();
        let layers = LayerCache::new(&vmm.image_cache(), settings.layer_cache_mib);
        let prebuilds = LayerCache::prebuilds(&vmm.data_dir(), settings.layer_cache_mib);
        let (parking, parked) = watch::channel(false);
        let holdings = watch::Sender::new(Held {
            memory_budget_mib: pool.budget_mib(),
            ..Held::default()
        });
        let suspended_path = standing.with_file_name(SUSPENDED_FILE);
        Self {
            runner: Runner {
                layers,
                prebuilds,
                holds: Holds::default(),
                vmm: Arc::new(vmm),
                store: Arc::new(store),
                settings,
                out,
                answers: Answers::default(),
                fetching: Arc::default(),
                parking: parked,
                standing: Standing {
                    path: standing,
                    boxes: Arc::default(),
                },
                cancels: Cancels::default(),
                staging: Tally::default(),
                reserves: pool.reserves(),
                slice: pool
                    .slice()
                    .map(|slice| Path::new(CGROUP_MOUNT).join(slice.trim_start_matches('/'))),
                line,
            },
            pool,
            slots: HashMap::new(),
            asked: HashMap::new(),
            harnesses: Harnesses::default(),
            stuck: HashMap::new(),
            ending: BTreeMap::new(),
            suspended_path,
            suspended: BTreeMap::new(),
            pending_lost: Vec::new(),
            pending_evictions: Vec::new(),
            last_used_at: None,
            last_evicted_at: None,
            events,
            finished: Some(finished),
            warm: watch::Sender::new(0),
            boxes: watch::Sender::new(0),
            sessions: watch::Sender::new(Vec::new()),
            claude_setups: watch::Sender::new(Vec::new()),
            turns: watch::Sender::new(Vec::new()),
            holdings,
            guests: watch::Sender::new(Vec::new()),
            setups: HashMap::new(),
            setup_tasks: HashMap::new(),
            mode: Mode::TakingTurns,
            parking,
            handing: None,
            handover: None,
            welcomed: false,
            exit_waits: 0,
            health: Health::Healthy,
            deteriorated: watch::Sender::new(false),
        }
    }

    #[must_use]
    pub fn warm(&self) -> watch::Receiver<u32> {
        self.warm.subscribe()
    }

    #[must_use]
    pub fn deteriorated(&self) -> watch::Receiver<bool> {
        self.deteriorated.subscribe()
    }

    #[must_use]
    pub fn kvm_refused(&self) -> watch::Receiver<Option<String>> {
        self.runner.vmm.kvm_refused()
    }

    #[must_use]
    pub fn boxes(&self) -> watch::Receiver<u32> {
        self.boxes.subscribe()
    }

    #[must_use]
    pub fn sessions(&self) -> watch::Receiver<Vec<EntityId>> {
        self.sessions.subscribe()
    }

    #[must_use]
    pub fn claude_setups(&self) -> watch::Receiver<Vec<EntityId>> {
        self.claude_setups.subscribe()
    }

    #[must_use]
    pub fn turns(&self) -> watch::Receiver<Vec<EntityId>> {
        self.turns.subscribe()
    }

    #[must_use]
    pub fn holdings(&self) -> watch::Receiver<Held> {
        self.holdings.subscribe()
    }

    #[must_use]
    pub fn guests(&self) -> watch::Receiver<Vec<BoxGuest>> {
        self.guests.subscribe()
    }

    #[must_use]
    pub fn staging(&self) -> Tally {
        self.runner.staging.clone()
    }

    #[must_use]
    pub fn answers(&self) -> Answers {
        self.runner.answers.clone()
    }

    #[must_use]
    pub fn cancels(&self) -> Cancels {
        self.runner.cancels.clone()
    }

    #[must_use]
    pub(crate) fn orders(&self) -> Orders {
        Orders {
            line: self.runner.line.clone(),
            harnesses: self.harnesses.clone(),
            cancels: self.cancels(),
            out: self.runner.out.clone(),
        }
    }

    fn observe(&mut self, mut reading: Reading) -> Result<(), String> {
        let mut tripped = reading.tripped();
        if tripped.contains(&Signal::DiskLow) {
            let stale = self.last_evicted_at.is_some_and(|at| reading.at <= at);
            let disk = self.runner.vmm.disk(&[])?;
            if stale || !disk_low(disk) {
                tripped.retain(|signal| *signal != Signal::DiskLow);
            } else {
                reading.disk = disk;
            }
        }
        self.health = self.health.observe(reading.at, !tripped.is_empty());
        let deteriorated = self.health.deteriorated();
        if !self
            .deteriorated
            .send_if_modified(|was| std::mem::replace(was, deteriorated) != deteriorated)
        {
            return Ok(());
        }
        if deteriorated {
            eprintln!(
                "tumpel-supervisor: this host deteriorated: {}, held for {} s",
                reading.named(&tripped),
                HOLD.as_secs()
            );
        } else {
            eprintln!(
                "tumpel-supervisor: this host is healthy again after {} s with no signal tripped",
                CALM.as_secs()
            );
        }
        Ok(())
    }

    fn lru_suspended(&self, except: Option<&str>) -> Option<String> {
        self.suspended
            .iter()
            .filter(|(session, _)| {
                !self.slots.contains_key(session.as_str())
                    && !self.stuck.contains_key(session.as_str())
                    && !self.asked.contains_key(session.as_str())
                    && except != Some(session.as_str())
            })
            .min_by(|(session_a, disk_a), (session_b, disk_b)| {
                disk_a
                    .last_used_at
                    .cmp(&disk_b.last_used_at)
                    .then_with(|| session_a.cmp(session_b))
            })
            .map(|(session, _)| session.clone())
    }

    fn evict_reserve_path(&self) -> PathBuf {
        self.suspended_path.with_file_name(EVICT_RESERVE_FILE)
    }

    fn ensure_evict_reserve(&self) {
        let path = self.evict_reserve_path();
        let sufficient = std::fs::metadata(&path).is_ok_and(|metadata| {
            metadata.len() >= EVICT_RESERVE_DISK_BYTES
                && metadata.blocks().saturating_mul(512) >= EVICT_RESERVE_DISK_BYTES
        });
        if sufficient {
            return;
        }
        let reserved = std::fs::OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .mode(0o600)
            .open(&path)
            .and_then(|mut file| {
                std::io::Write::write_all(&mut file, &vec![0u8; EVICT_RESERVE_BYTES])?;
                file.sync_all()
            });
        if let Err(error) = reserved {
            eprintln!(
                "tumpel-supervisor: reserving {EVICT_RESERVE_BYTES} bytes at {} for disk-pressure eviction failed: {error}",
                path.display()
            );
        }
    }

    fn save_suspended_for_eviction(&self, free_mib: u64) -> Result<(), String> {
        let reserve = self.evict_reserve_path();
        if free_mib == 0 {
            remove_file(&reserve)?;
            return self.save_suspended();
        }
        let Err(first) = self.save_suspended() else {
            return Ok(());
        };
        match std::fs::remove_file(&reserve) {
            Ok(()) => self.save_suspended(),
            Err(_) => Err(first),
        }
    }

    fn evict_suspended_disk(&mut self, disk: Disk, except: Option<&str>) -> Result<bool, String> {
        let signals = format!("free disk at {} of {} MiB", disk.free_mib, disk.total_mib);
        while let Some(session) = self.lru_suspended(except) {
            let Some(suspended) = self.suspended.get(&session).cloned() else {
                return Ok(false);
            };
            let drive = self.runner.vmm.staging(&suspended.session_id)?.join(OVERLAY_DRIVE);
            let order = TeardownOrder {
                session_id: suspended.session_id,
                box_id: suspended.box_id,
            };
            if let Some(bytes) = disk_bytes(&drive)? {
                self.suspended.remove(&session);
                self.pending_evictions.push(PendingEviction {
                    session_id: order.session_id.clone(),
                    box_id: order.box_id.clone(),
                    disk_bytes: bytes,
                });
                self.save_suspended_for_eviction(disk.free_mib)?;
                self.free_disk_dir(&session)?;
                self.ensure_evict_reserve();
                eprintln!(
                    "tumpel-supervisor: disk pressure ({signals}) evicted retained suspended disk of session {} box {} ({bytes} bytes)",
                    *order.session_id, *order.box_id
                );
                self.suspended_disk_evicted(order, bytes);
                self.last_evicted_at = Some(Instant::now());
                return Ok(true);
            }
            eprintln!(
                "tumpel-supervisor: retained suspended disk of session {} box {} was already missing under disk pressure; reporting BoxGone",
                *order.session_id, *order.box_id
            );
            self.free_disk(&session)?;
            self.box_gone(order);
        }
        Ok(false)
    }

    fn publish(&self) {
        let warm = self.slots.values().filter(|slot| slot.paused).count();
        self.warm.send_replace(u32::try_from(warm).unwrap_or(u32::MAX));
        let boxes = self.slots.len() + self.setups.len();
        self.boxes.send_replace(u32::try_from(boxes).unwrap_or(u32::MAX));
        let held: BTreeSet<&String> = self.held_sessions().collect();
        let asked = self.asked.keys().filter(|session| !held.contains(session));
        self.sessions.send_replace(
            self.held_sessions()
                .chain(asked)
                .map(|session| held_session(session))
                .collect(),
        );
        self.claude_setups.send_replace(
            self.setups
                .keys()
                .map(|claude_setup_id| held_setup(claude_setup_id))
                .collect(),
        );
        let asked = self.asked.values().map(|asked| asked.turn_id.clone());
        self.turns
            .send_replace(self.slots.values().flat_map(Slot::turns).chain(asked).collect());
        self.holdings.send_replace(self.current_holdings());
        self.guests.send_replace(
            self.slots
                .iter()
                .filter_map(|(session, slot)| {
                    Some(BoxGuest {
                        session_id: held_session(session),
                        box_id: slot.box_id()?.clone(),
                        protocol: slot.guest_protocol?,
                    })
                })
                .collect(),
        );
    }

    /// # Errors
    /// Fails when a box ends and its files cannot be deleted.
    pub async fn run(mut self, mut inputs: UnboundedReceiver<Input>) -> Result<(), String> {
        let Some(mut finished) = self.finished.take() else {
            return Ok(());
        };
        let queued: Vec<String> = self
            .slots
            .iter()
            .filter(|(_, slot)| !slot.queue.is_empty())
            .map(|(session, _)| session.clone())
            .collect();
        for session in queued {
            self.drain(session).await?;
        }
        self.publish();
        loop {
            tokio::select! {
                input = inputs.recv() => match input {
                    Some(Input::Command(command)) => self.command(command).await?,
                    Some(Input::Setup(setup)) => self.setup_command(setup),
                    Some(Input::HandOver(reply)) => self.start_handover(reply),
                    Some(Input::Abandon(reply, abandoned)) => self.abandon(reply, abandoned).await,
                    Some(Input::SnapshotAccepted(snapshot_id)) => self.snapshot_accepted(&snapshot_id).await?,
                    Some(Input::SnapshotFailed(snapshot_id)) => self.snapshot_failed(&snapshot_id)?,
                    Some(Input::SnapshotNotStored(snapshot_id)) => self.snapshot_not_stored(&snapshot_id)?,
                    Some(Input::AnswersLost) => self.answers_lost()?,
                    Some(Input::Settled(reply)) => {
                        if let Some(handover) = self.handover.take() {
                            let _ = reply.send(handover);
                        }
                    }
                    Some(Input::Welcomed(holds)) => self.welcomed(holds)?,
                    Some(Input::RetiredStored(session_id, box_id)) => {
                        self.confirm_retired_stored(&session_id, &box_id)?;
                    }
                    Some(Input::Reading(reading)) => self.observe(reading)?,
                    Some(Input::LineChanged) => {}
                    Some(Input::Oversubscribed(percent)) => self.pool.oversubscribe(percent),
                    Some(Input::Go(turn)) => self.go(turn).await?,
                    Some(Input::NotWanted(turn_ids)) => self.not_wanted(&turn_ids)?,
                    None => break,
                },
                Some(event) = finished.recv() => self.event(event).await?,
            }
            self.settle_handover().await?;
            self.advance_line().await?;
            self.publish();
        }
        for inputs in self.setups.values() {
            let _ = inputs.send(SetupInput::Discard);
        }
        while !self.setups.is_empty() {
            let Some(event) = finished.recv().await else {
                break;
            };
            if let Event::SetupFinished {
                claude_setup_id,
                tap,
                stopped,
            } = event
            {
                self.setup_finished(&claude_setup_id, tap, stopped)?;
            }
        }
        let sessions: Vec<String> = self.slots.keys().cloned().collect();
        for session in sessions {
            self.teardown(&session, BoxEnd::Shutdown, None).await?;
        }
        Ok(())
    }

    fn box_count(&self) -> u32 {
        u32::try_from(self.slots.len() + self.setups.len()).unwrap_or(u32::MAX)
    }

    fn handover_report_delay(&self) -> Duration {
        let budgets = self.runner.settings.budgets;
        HANDOVER_REPORT_ALLOWANCE + budgets.boot + budgets.snapshot
    }

    fn refusal(&self) -> Option<String> {
        if self.mode == Mode::HandingOver {
            return Some(HANDING_OVER.to_string());
        }
        if let Some(refused) = &*self.kvm_refused().borrow() {
            return Some(refused.clone());
        }
        self.health
            .deteriorated()
            .then(|| "is under memory or disk pressure".to_string())
    }

    fn start_handover(&mut self, reply: oneshot::Sender<()>) {
        self.mode = Mode::HandingOver;
        self.parking.send_replace(true);
        eprintln!(
            "tumpel-supervisor: handing {} boxes to the new supervisor binary: this host starts no new turn, parks each running turn at its next guest message and waits for the boots and snapshots in flight, logging once if any still runs after {} s",
            self.box_count(),
            self.handover_report_delay().as_secs()
        );
        for slot in self.slots.values_mut() {
            slot.queue.retain(|command| !matches!(command, Command::Turn(_)));
        }
        for inputs in self.setups.values() {
            let _ = inputs.send(SetupInput::Discard);
        }
        self.handing = Some((reply, self.handover_timer()));
    }

    fn handover_timer(&self) -> AbortHandle {
        let events = self.events.clone();
        let limit = self.handover_report_delay();
        tokio::spawn(async move {
            tokio::time::sleep(limit).await;
            let _ = events.send(Event::HandoverExpired);
        })
        .abort_handle()
    }

    async fn settle_handover(&mut self) -> Result<(), String> {
        if self.handing.is_none() || !self.setups.is_empty() || self.slots.values().any(Slot::settling) {
            return Ok(());
        }
        self.finish_handover().await
    }

    async fn handover_expired(&mut self) -> Result<(), String> {
        if self.handing.is_none() {
            return Ok(());
        }
        let setups: Vec<(String, JoinHandle<()>)> = self.setup_tasks.drain().collect();
        for (claude_setup_id, task) in setups {
            task.abort();
            let _ = task.await;
            self.setups.remove(&claude_setup_id);
            self.free_disk(&claude_setup_id)?;
        }
        let busy = self.slots.values().filter(|slot| slot.settling()).count();
        if busy == 0 {
            return self.finish_handover().await;
        }
        eprintln!(
            "tumpel-supervisor: HandoverTimedOut: {busy} boxes are still booting, snapshotting or waiting for the control plane to accept a snapshot {} s into the handover; this supervisor keeps them running and hands every box over once each reaches a point it can be handed over",
            self.handover_report_delay().as_secs()
        );
        Ok(())
    }

    async fn abandon(&mut self, reply: oneshot::Sender<()>, abandoned: Abandoned) {
        let sessions: Vec<String> = self.slots.keys().cloned().collect();
        for session in sessions {
            let Some(slot) = self.slots.get_mut(&session) else {
                continue;
            };
            let turn_id = match (slot.task.take(), slot.parked.take()) {
                (Some((running, task)), _) => {
                    task.abort();
                    let _ = task.await;
                    match running {
                        Running::Turn { turn_id, .. } => Some(turn_id),
                        Running::Snapshot(_) => None,
                    }
                }
                (None, Some(parked)) => Some(parked.turn_id),
                (None, None) => None,
            };
            if let Some(turn_id) = turn_id {
                turn_failed(
                    &self.runner.out,
                    &turn_id,
                    abandoned.reason.clone(),
                    format!(
                        "{}, so the box of turn {} ended with it; send the turn again",
                        abandoned.cause, *turn_id
                    ),
                );
            }
        }
        let _ = reply.send(());
    }

    fn answer_lost(&self, session: &str, queue: VecDeque<Command>) {
        for command in queue {
            match command {
                Command::Turn(_) => {}
                Command::Snapshot(order) => emit(
                    &self.runner.out,
                    ChannelSnapshotFailed {
                        detail: reported(
                            "the snapshot failure detail",
                            &format!(
                                "this host runs no box of session {session}; it was stopped while the host handed its boxes to a new supervisor binary, so the session's last turn is not on this host"
                            ),
                        ),
                        failed_at: now(),
                        reason: ChannelSnapshotFailureReason::BoxNotFound,
                        snapshot_id: order.snapshot_id,
                        type_: ChannelSnapshotFailedType::SnapshotFailed,
                    },
                ),
                Command::Teardown(order) | Command::Discard(order) | Command::Suspend(order) => {
                    self.answer_end(session, order);
                }
            }
        }
    }

    fn fail_handed_turn(&self, state: &SupervisorHandoverBoxState, detail: &str) {
        if let SupervisorHandoverBoxState::Turn(turn) = state {
            turn_failed(
                &self.runner.out,
                &turn.turn_id,
                TurnFailureReason::HarnessExited,
                format!("{detail}; send the turn again"),
            );
        }
    }

    fn handover_state(&self, slot: &mut Slot<V::Machine>) -> SupervisorHandoverBoxState {
        match slot.parked.take() {
            Some(parked) => SupervisorHandoverBoxState::Turn(SupervisorHandoverTurn {
                first_line_milliseconds: milliseconds(parked.left.first_line),
                turn_milliseconds: milliseconds(parked.left.turn),
                kind: SupervisorHandoverTurnKind::Turn,
                repository_ready: parked.left.repository_ready,
                seen_line: parked.left.seen_line,
                error: parked.left.error.map(|(reason, detail)| SupervisorHandoverTurnError {
                    detail: reported("the parked turn's failure detail", &detail),
                    reason,
                }),
                cancelled: self.runner.cancels.contains(&parked.turn_id).then_some(true),
                telemetry: parked.telemetry,
                turn_id: parked.turn_id,
            }),
            None => SupervisorHandoverBoxState::Warm(SupervisorHandoverWarm {
                kind: SupervisorHandoverWarmKind::Warm,
            }),
        }
    }

    async fn finish_handover(&mut self) -> Result<(), String> {
        let Some((reply, timer)) = self.handing.take() else {
            return Ok(());
        };
        self.save_suspended()?;
        timer.abort();
        let mut boxes = Vec::new();
        let sessions: Vec<String> = self.slots.keys().cloned().collect();
        for session in sessions {
            let Some(mut slot) = self.slots.remove(&session) else {
                continue;
            };
            slot.paused = false;
            let queue = std::mem::take(&mut slot.queue);
            let Some(live) = slot.take_live() else {
                self.answer_lost(&session, queue);
                continue;
            };
            let state = self.handover_state(&mut slot);
            let queued = Command::records(&queue);
            let LiveBox {
                session_id,
                box_id,
                machine,
                guest,
                tap,
                image,
                dirty,
                credential_file,
                box_retention,
                ..
            } = live;
            let tap_index = i32::from(tap.index());
            let recorded = queued.and_then(|queued| Ok((queued, credential_record(credential_file)?, image.record()?)));
            let handed = match recorded {
                Ok(recorded) => machine.hand_over(guest).map(|machine| (machine, recorded)),
                Err(error) => Err((machine, error)),
            };
            match handed {
                Ok((machine, (queued, credential_file, image))) => {
                    boxes.push(SupervisorHandoverBox {
                        box_id,
                        box_retention,
                        credential_file,
                        dirty,
                        idle_milliseconds: 0,
                        image,
                        machine,
                        max_idle_seconds: None,
                        queued,
                        session_id,
                        state,
                        tap_index,
                    });
                }
                Err((machine, error)) => {
                    let stopped = end_box(machine, tap.index(), &session_id, &box_id, BoxEnd::NotHanded).await;
                    if let Err(failed) = stopped {
                        let kept = self.ended(&session, Some(&box_id), tap, None, Err(failed), false)?;
                        let kept = kept.unwrap_or_default();
                        self.fail_handed_turn(&state, &format!("box {} of session {session} could not be handed to the new supervisor binary ({error}), and this host keeps it: {kept}", *box_id));
                    } else {
                        let detail = format!(
                            "box {} of session {session} could not be handed to the new supervisor binary and was stopped: {error}",
                            *box_id
                        );
                        eprintln!("tumpel-supervisor: {detail}");
                        self.fail_handed_turn(&state, &detail);
                        let gone = BoxEnding::Gone(TeardownOrder {
                            session_id: session_id.clone(),
                            box_id: box_id.clone(),
                        });
                        self.ended(&session, Some(&box_id), tap, Some(gone), Ok(()), false)?;
                    }
                    self.answer_lost(&session, queue);
                }
            }
        }
        self.handover = Some(SupervisorHandover {
            boxes,
            handed_at: now(),
        });
        let _ = reply.send(());
        Ok(())
    }

    fn resume(&mut self, session: String) {
        let Some(slot) = self.slots.get_mut(&session) else {
            return;
        };
        let Some(parked) = slot.parked.take() else {
            return;
        };
        let Some(live) = slot.take_live() else {
            return;
        };
        slot.busy = true;
        let runner = self.runner.clone();
        let takes_steers = harness_takes_steers(&live.image.harness().harness, live.machine.guest_protocol_version());
        let pushed = self.harnesses.open(&parked.turn_id, takes_steers);
        let running = Running::Turn {
            turn_id: parked.turn_id.clone(),
            box_id: live.box_id.clone(),
        };
        self.spawn(session, Work::Turn, running, async move {
            runner.resume_turn(live, parked, pushed).await
        });
    }

    /// # Errors
    /// Fails when the record of running boxes cannot be written, a box this supervisor did not take over cannot be stopped or the files of an ended box cannot be deleted.
    pub fn start(&mut self, taken: Option<Startup>) -> Result<(), String> {
        let recorded = taken.is_some();
        let suspended_record = self.read_suspended()?;
        let suspended_boxes: BTreeSet<(String, String)> = suspended_record
            .disks
            .iter()
            .map(|disk| (disk.session_id.to_string(), disk.box_id.to_string()))
            .collect();
        let mut previous = BTreeMap::new();
        let mut standing = BTreeMap::new();
        let mut claimed = Vec::new();
        let mut sessions = Vec::new();
        let mut failed = BTreeMap::new();
        let mut handed_sessions = BTreeSet::new();
        if let Some(Startup {
            handover,
            standing: prior,
            taken,
        }) = taken
        {
            if let Some(prior) = prior {
                previous.extend(prior.boxes.into_iter().map(|record| (record.tap_index, record)));
            }
            for handed in handover.boxes {
                let session = handed.session_id.to_string();
                if standing.contains_key(&handed.tap_index) {
                    self.adoption_failed(
                        &handed,
                        &format!("tap {} is held by another box on record", handed.tap_index),
                    );
                    self.box_gone(TeardownOrder {
                        session_id: handed.session_id,
                        box_id: handed.box_id,
                    });
                    continue;
                }
                previous.insert(handed.tap_index, handed.clone());
                let was_suspended = matches!(handed.state, SupervisorHandoverBoxState::Warm(_))
                    && suspended_boxes.contains(&(session.clone(), handed.box_id.to_string()));
                let adoption = self.adopt(handed, taken, was_suspended);
                if !was_suspended || matches!(adoption, Adoption::Adopted(_)) {
                    handed_sessions.insert(session);
                }
                match adoption {
                    Adoption::Adopted(record) => {
                        claimed.extend(u8::try_from(record.tap_index).ok());
                        sessions.push(record.session_id.clone());
                        standing.insert(record.tap_index, record);
                    }
                    Adoption::Failed(record, tap) => {
                        failed.insert(record.tap_index, (record.clone(), tap));
                        standing.insert(record.tap_index, record);
                    }
                    Adoption::Dropped => {}
                }
            }
        }
        claimed.sort_unstable();
        if recorded {
            for unstopped in self.runner.vmm.end_unclaimed(&claimed)? {
                let index = i32::from(unstopped.index);
                let tap = failed.remove(&index).and_then(|(_, tap)| tap);
                claimed.push(unstopped.index);
                let record = self.keep_unstopped(previous.remove(&index), tap, unstopped)?;
                handed_sessions.insert(record.session_id.to_string());
                sessions.push(record.session_id.clone());
                standing.insert(index, record);
            }
        }
        self.load_suspended(suspended_record, &handed_sessions)?;
        self.runner.standing.write(|boxes| *boxes = standing)?;
        for (record, tap) in failed.into_values() {
            self.settle_lost(&record, tap)?;
            if self.stuck.contains_key(record.session_id.as_str()) {
                claimed.extend(u8::try_from(record.tap_index).ok());
                sessions.push(record.session_id);
            }
        }
        sessions.extend(self.suspended.values().map(|disk| disk.session_id.clone()));
        self.runner.vmm.remove_leftovers(&claimed, &sessions)?;
        self.ensure_evict_reserve();
        self.publish();
        Ok(())
    }

    fn keep_unstopped(
        &mut self,
        record: Option<SupervisorHandoverBox>,
        tap: Option<Tap>,
        unstopped: Unstopped,
    ) -> Result<SupervisorHandoverBox, String> {
        let record = record.ok_or_else(|| {
            format!(
                "box {} has no running-box record after its startup stop failed: {}; stop it with systemctl --user stop {}, then restart the supervisor",
                unstopped.index,
                unstopped.detail,
                scope_of(unstopped.index)
            )
        })?;
        let tap = match tap {
            Some(tap) => tap,
            None => self.claim_recorded_device(&record)?,
        };
        self.ended(
            record.session_id.as_str(),
            Some(&record.box_id),
            tap,
            None,
            Err(unstopped.detail),
            false,
        )?;
        Ok(record)
    }

    fn settle_lost(&mut self, record: &SupervisorHandoverBox, tap: Option<Tap>) -> Result<(), String> {
        let session = record.session_id.as_str();
        let order = TeardownOrder {
            session_id: record.session_id.clone(),
            box_id: record.box_id.clone(),
        };
        if let Some(tap) = tap {
            self.ended(
                session,
                Some(&record.box_id),
                tap,
                Some(BoxEnding::Gone(order)),
                Ok(()),
                false,
            )?;
            return Ok(());
        }
        let tap_index = match self.pool.hold_device(record.tap_index) {
            Ok(index) => index,
            Err(error) => {
                eprintln!(
                    "tumpel-supervisor: dropping the record of box {}: {error}",
                    *record.box_id
                );
                self.box_gone(order);
                return self.forget_record(record.tap_index, &record.box_id);
            }
        };
        match self.free_disk(session) {
            Ok(()) => self.end_saved(tap_index, None, BoxEnding::Gone(order)),
            Err(failed) => {
                self.keep_stuck(session, Some(&record.box_id), tap_index, &failed);
            }
        }
        Ok(())
    }

    fn save_suspended(&self) -> Result<(), String> {
        let warm_last_used_at = self
            .slots
            .iter()
            .filter_map(|(session, slot)| {
                let live = slot.live.as_ref()?;
                let last_used_at = slot.last_used_at?;
                Some((
                    session.clone(),
                    WarmLastUsed {
                        box_id: live.box_id.clone(),
                        last_used_at,
                    },
                ))
            })
            .collect();
        let record = SuspendedRecord {
            disks: self.suspended.values().chain(&self.pending_lost).cloned().collect(),
            evicting: self.pending_evictions.clone(),
            warm_last_used_at,
        };
        dir::write_json(&self.suspended_path, &record).map_err(|error| format!("{error:#}"))
    }

    fn next_used_at(&mut self) -> DateTime<FixedOffset> {
        let at = now();
        let next = match self.last_used_at {
            Some(previous) if at <= previous => previous + chrono::TimeDelta::nanoseconds(1),
            _ => at,
        };
        self.last_used_at = Some(next);
        next
    }

    fn record_suspended(
        &mut self,
        order: &TeardownOrder,
        last_used_at: Option<DateTime<FixedOffset>>,
    ) -> Result<(), String> {
        let last_used_at = last_used_at.unwrap_or_else(|| self.next_used_at());
        self.suspended.insert(
            order.session_id.to_string(),
            SuspendedDisk {
                session_id: order.session_id.clone(),
                box_id: order.box_id.clone(),
                last_used_at,
            },
        );
        self.pending_lost.retain(|lost| lost.session_id != order.session_id);
        self.save_suspended()
    }

    fn forget_suspended(&mut self, session: &str) -> Result<bool, String> {
        if self.suspended.remove(session).is_some() {
            self.save_suspended()?;
            return Ok(true);
        }
        Ok(false)
    }

    fn confirm_retired_stored(&mut self, session_id: &EntityId, box_id: &EntityId) -> Result<(), String> {
        let before = self.pending_evictions.len() + self.pending_lost.len();
        self.pending_evictions
            .retain(|evicted| !(evicted.session_id == *session_id && evicted.box_id == *box_id));
        self.pending_lost
            .retain(|lost| !(lost.session_id == *session_id && lost.box_id == *box_id));
        if self.pending_evictions.len() + self.pending_lost.len() != before {
            self.save_suspended()?;
        }
        Ok(())
    }

    fn read_suspended(&self) -> Result<SuspendedRecord, String> {
        dir::read_json::<SuspendedRecord>(&self.suspended_path, "SuspendedRecord")
            .map(Option::unwrap_or_default)
            .map_err(|error| format!("{error:#}"))
    }

    fn load_suspended(&mut self, record: SuspendedRecord, handed_sessions: &BTreeSet<String>) -> Result<(), String> {
        let SuspendedRecord {
            disks,
            evicting,
            warm_last_used_at,
        } = record;
        let mut changed = false;
        for (session, warm) in warm_last_used_at {
            if let Some(slot) = self
                .slots
                .get_mut(&session)
                .filter(|slot| slot.live.as_ref().is_some_and(|live| live.box_id == warm.box_id))
            {
                slot.last_used_at = Some(warm.last_used_at);
            } else {
                changed = true;
            }
        }
        let mut pending_evictions = Vec::new();
        for pending in evicting {
            let session = pending.session_id.to_string();
            if !self.slots.contains_key(&session) && !handed_sessions.contains(&session) {
                self.free_disk_dir(&session)?;
            }
            eprintln!(
                "tumpel-supervisor: replaying unfinished suspended disk eviction of session {} box {} ({} bytes)",
                *pending.session_id, *pending.box_id, pending.disk_bytes
            );
            self.suspended_disk_evicted(
                TeardownOrder {
                    session_id: pending.session_id.clone(),
                    box_id: pending.box_id.clone(),
                },
                pending.disk_bytes,
            );
            pending_evictions.push(pending);
        }
        let mut kept = BTreeMap::new();
        let mut lost = Vec::new();
        for disk in disks {
            let session = disk.session_id.to_string();
            if self.slots.contains_key(&session)
                || handed_sessions.contains(&session)
                || pending_evictions
                    .iter()
                    .any(|evicted| evicted.session_id == disk.session_id && evicted.box_id == disk.box_id)
            {
                changed = true;
                continue;
            }
            let drive = self.runner.vmm.staging(&disk.session_id)?.join(OVERLAY_DRIVE);
            if disk_bytes(&drive)?.is_some() {
                if kept.insert(session, disk).is_some() {
                    changed = true;
                }
            } else {
                eprintln!(
                    "tumpel-supervisor: retained suspended disk of session {} box {} was lost on restart; reporting BoxGone",
                    *disk.session_id, *disk.box_id
                );
                self.box_gone(TeardownOrder {
                    session_id: disk.session_id.clone(),
                    box_id: disk.box_id.clone(),
                });
                lost.push(disk);
                self.free_disk_dir(&session)?;
            }
        }
        self.suspended = kept;
        self.pending_lost = lost;
        self.pending_evictions = pending_evictions;
        self.last_used_at = self
            .suspended
            .values()
            .map(|disk| disk.last_used_at)
            .chain(self.slots.values().filter_map(|slot| slot.last_used_at))
            .max();
        if changed {
            self.save_suspended()?;
        }
        Ok(())
    }

    fn claim_recorded_device(&mut self, record: &SupervisorHandoverBox) -> Result<Tap, String> {
        let memory_mib = self.runner.vmm.retained_memory(record)?;
        let disk_mib = self.runner.vmm.booted_disk(&record.session_id)?;
        self.pool.claim_device(record.tap_index, Size { memory_mib, disk_mib })
    }

    fn attach(&mut self, handed: &SupervisorHandoverBox) -> Result<Adopted<V::Machine>, (Option<Tap>, String)> {
        let tap = match self.claim_recorded_device(handed) {
            Ok(tap) => tap,
            Err(error) => {
                self.runner.vmm.discard(&handed.machine);
                return Err((None, error));
            }
        };
        match self.runner.vmm.reattach(&handed.session_id, &tap, &handed.machine) {
            Ok((machine, guest)) => {
                let inside = self.pool.slice().is_some_and(|slice| machine.in_slice(slice));
                if !inside {
                    self.pool.outside_slice(&tap);
                }
                let oom_kills = inside.then(|| self.runner.oom_baseline()).flatten();
                Ok(((machine, guest, tap), oom_kills))
            }
            Err(error) => Err((Some(tap), error)),
        }
    }

    fn adoption_failed(&self, handed: &SupervisorHandoverBox, error: &str) {
        let detail = format!(
            "box {} of session {} was lost in the handover to this supervisor binary: {error}",
            *handed.box_id, *handed.session_id
        );
        eprintln!("tumpel-supervisor: {detail}");
        if let SupervisorHandoverBoxState::Turn(turn) = &handed.state {
            turn_failed(
                &self.runner.out,
                &turn.turn_id,
                TurnFailureReason::HarnessExited,
                format!("{detail}; send the turn again"),
            );
        }
    }

    fn adopt(&mut self, handed: SupervisorHandoverBox, taken: Taken, was_suspended: bool) -> Adoption {
        let session = handed.session_id.to_string();
        let attached = decode_box(&handed)
            .map_err(|error| (None, error))
            .and_then(|read| self.attach(&handed).map(|attached| (attached, read)));
        let (((machine, guest, tap), oom_kills), (record, image, queue)) = match attached {
            Ok(attached) => attached,
            Err((tap, error)) => {
                self.adoption_failed(&handed, &error);
                if was_suspended {
                    if let Some(tap) = tap {
                        self.pool.release(tap);
                    }
                    return Adoption::Dropped;
                }
                return Adoption::Failed(handed, tap);
            }
        };
        let hold = self.runner.holds.hold_boot(&image);
        let slot = self.slots.entry(session.clone()).or_default();
        slot.queue = queue;
        slot.hold(LiveBox {
            session_id: handed.session_id,
            box_id: handed.box_id,
            machine,
            guest,
            tap,
            image: Box::new(image),
            _hold: hold,
            dirty: handed.dirty,
            credential_file: handed.credential_file.map(String::from),
            box_retention: handed.box_retention,
            oom_kills,
        });
        match (handed.state, taken) {
            (SupervisorHandoverBoxState::Unrecognised(_), _) => {
                tumpel_channel::update_required();
                return Adoption::Dropped;
            }
            (SupervisorHandoverBoxState::Warm(_), _) => {
                slot.paused = true;
                self.watch_exit(&session);
            }
            (SupervisorHandoverBoxState::Turn(turn), Taken::Crashed) => {
                turn_failed(
                    &self.runner.out,
                    &turn.turn_id,
                    TurnFailureReason::HarnessExited,
                    format!(
                        "the supervisor stopped unexpectedly during turn {}, so the turn ended; its box is kept, so send the turn again",
                        *turn.turn_id
                    ),
                );
                let Some(live) = slot.take_live() else {
                    return Adoption::Dropped;
                };
                slot.busy = true;
                let runner = self.runner.clone();
                self.spawn(
                    session,
                    Work::Turn,
                    Running::Turn {
                        turn_id: turn.turn_id,
                        box_id: live.box_id.clone(),
                    },
                    async move { runner.recover(live).await },
                );
            }
            (SupervisorHandoverBoxState::Turn(turn), Taken::Handed) => {
                if turn.cancelled == Some(true) {
                    self.runner.cancels.cancel(turn.turn_id.clone());
                }
                slot.parked = Some(Box::new(Parked::from_record(turn)));
                self.resume(session);
            }
        }
        Adoption::Adopted(record)
    }

    async fn command(&mut self, command: Command) -> Result<(), String> {
        if let Command::Snapshot(order) = &command {
            let taken = self.taken(&order.snapshot_id);
            if taken || order.answered.is_some() {
                self.repeated(order, taken);
                return Ok(());
            }
        }
        let session = command.session();
        let handed = self.handover.as_mut().and_then(|handover| {
            handover
                .boxes
                .iter_mut()
                .find(|handed| handed.session_id.as_str() == session)
        });
        if let (Some(handed), Command::Teardown(order) | Command::Discard(order) | Command::Suspend(order)) =
            (handed, &command)
        {
            if handed.box_id == order.box_id {
                handed.queued.extend(command.record()?);
            } else {
                box_gone(
                    &self.runner.out,
                    TeardownOrder {
                        session_id: order.session_id.clone(),
                        box_id: order.box_id.clone(),
                    },
                );
            }
            return Ok(());
        }
        let slot = self.slots.entry(session.clone()).or_default();
        let command = match command {
            Command::Teardown(order) | Command::Discard(order) | Command::Suspend(order)
                if slot.box_id().is_some_and(|box_id| box_id != &order.box_id) =>
            {
                box_gone(&self.runner.out, order);
                return Ok(());
            }
            command => command,
        };
        if slot.busy || slot.parked.is_some() {
            slot.queue.push_back(command);
            return self.record_queue(&session);
        }
        self.dispatch(session, command).await
    }

    fn taken(&self, snapshot_id: &EntityId) -> bool {
        self.slots.values().any(|slot| {
            slot.snapshots.contains(snapshot_id)
                || slot
                    .queue
                    .iter()
                    .any(|queued| matches!(queued, Command::Snapshot(queued) if queued.snapshot_id == *snapshot_id))
        })
    }

    fn repeated(&mut self, order: &SnapshotOrder, taken: bool) {
        let slot = self.slots.get_mut(order.session_id.as_str()).filter(|slot| {
            !taken
                && order.answered == Some(SnapshotAnswer::Done)
                && slot.live.as_ref().is_some_and(|live| live.box_id == order.box_id)
                && !matches!(slot.snapshot, Some(Awaited::Pending(_)))
        });
        let Some(slot) = slot else {
            eprintln!(
                "tumpel-supervisor: snapshot {} of session {} arrived again; this host already took it, so it dropped the repeat",
                *order.snapshot_id, *order.session_id
            );
            return;
        };
        slot.snapshot = Some(Awaited::Pending(order.snapshot_id.clone()));
        slot.snapshots.push(order.snapshot_id.clone());
        eprintln!(
            "tumpel-supervisor: snapshot {} of session {} arrived again after a restart while its answer waits for the control plane's ack; box {} waits on that ack to be marked clean",
            *order.snapshot_id, *order.session_id, *order.box_id
        );
    }

    async fn dispatch(&mut self, session: String, command: Command) -> Result<(), String> {
        match command {
            Command::Turn(turn) => {
                if self.refusal().is_some() || !self.runner.line.waits(&turn.turn_id) {
                    self.prune(&session);
                    return Ok(());
                }
                self.runner.line.leave(&turn.joined_turn_ids)?;
                let turn_id = turn.turn_id.clone();
                self.start_turn(session, *turn).await.inspect_err(|error| {
                    turn_failed(
                        &self.runner.out,
                        &turn_id,
                        TurnFailureReason::BoxBootFailed,
                        format!("stopping a box to make room for this turn failed: {error}"),
                    );
                })
            }
            Command::Snapshot(order) => {
                self.start_snapshot(session, order);
                Ok(())
            }
            Command::Teardown(order) | Command::Discard(order) | Command::Suspend(order)
                if self.stuck.contains_key(&session) =>
            {
                self.answer_end(&session, order);
                self.prune(&session);
                Ok(())
            }
            Command::Teardown(order) => self.start_teardown(session, order).await,
            Command::Discard(order) => self.start_discard(session, order).await,
            Command::Suspend(order) => self.start_suspend(session, order).await,
        }
    }

    async fn advance_line(&mut self) -> Result<(), String> {
        let line = self.runner.line.clone();
        if self.mode != Mode::TakingTurns || (line.is_empty() && self.asked.is_empty()) {
            return Ok(());
        }
        let mut left: Vec<String> = self.asked.keys().cloned().collect();
        left.retain(|session| line.of_session(session).is_empty());
        for session in left {
            self.stop_asking(&session);
        }
        if !self.welcomed || self.refusal().is_some() {
            return Ok(());
        }
        for head in line.heads() {
            let session = head.session_id.to_string();
            let free = self
                .slots
                .get(&session)
                .is_none_or(|slot| !slot.busy && slot.parked.is_none() && slot.queue.is_empty());
            if !free || self.asked.contains_key(&session) {
                continue;
            }
            let tap = if self.live_box(&session).is_some() {
                None
            } else {
                let Some(tap) = self.make_room(&session, &head).await? else {
                    return Ok(());
                };
                Some(tap)
            };
            self.ask(session, tap, Backoff::default());
        }
        Ok(())
    }

    async fn make_room(&mut self, session: &str, head: &Head) -> Result<Option<Tap>, String> {
        let size = self.pool.size(head.memory_mib, head.disk_mib);
        loop {
            let disk = self.disk()?;
            let short_of_disk = match self.pool.claim_from_line(size, disk) {
                Ok(tap) => return Ok(Some(tap)),
                Err(short) => matches!(short, PoolExhausted::Disk { .. }),
            };
            if !self.ending.is_empty() {
                return Ok(None);
            }
            if short_of_disk && self.evict_suspended_disk(disk, Some(session))? {
                continue;
            }
            let Some((idle, order)) = self.oldest_idle() else {
                return Ok(None);
            };
            self.suspend(&idle, BoxEnd::Idle, order).await?;
        }
    }

    fn oldest_idle(&self) -> Option<(String, TeardownOrder)> {
        self.slots
            .iter()
            .filter(|(session, slot)| {
                !slot.busy
                    && slot.parked.is_none()
                    && slot.queue.is_empty()
                    && !self.asked.contains_key(session.as_str())
            })
            .filter_map(|(session, slot)| {
                let live = slot.live.as_ref().filter(|live| !live.dirty)?;
                Some((slot.last_used_at, session, gone_order(live)))
            })
            .min_by_key(|(last_used_at, session, _)| (*last_used_at, *session))
            .map(|(_, session, order)| (session.clone(), order))
    }

    fn ask(&mut self, session: String, tap: Option<Tap>, mut backoff: Backoff) {
        let waiting = self.runner.line.of_session(&session);
        let Some(first) = waiting.first() else {
            if let Some(tap) = tap {
                self.pool.release(tap);
            }
            return;
        };
        let turn_id = first.turn_id.clone();
        let wait = GO_WAIT + backoff.next(false, jitter());
        let (events, named) = (self.events.clone(), session.clone());
        let again = tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let _ = events.send(Event::AskAgain { session: named });
        })
        .abort_handle();
        let ready = ChannelTurnReady {
            box_id: self
                .live_box(&session)
                .map(|live| &live.box_id)
                .or_else(|| self.suspended.get(&session).map(|disk| &disk.box_id))
                .cloned(),
            session_id: held_session(&session),
            type_: ChannelTurnReadyType::TurnReady,
            waiting,
        };
        self.asked.insert(
            session,
            Asked {
                turn_id,
                tap,
                backoff,
                again,
            },
        );
        self.publish();
        emit(&self.runner.out, ready);
    }

    fn ask_again(&mut self, session: String) {
        let Some(asked) = self.asked.remove(&session) else {
            return;
        };
        self.ask(session, asked.tap, asked.backoff);
    }

    fn stop_asking(&mut self, session: &str) {
        let Some(asked) = self.asked.remove(session) else {
            return;
        };
        asked.again.abort();
        if let Some(tap) = asked.tap {
            self.pool.release(tap);
        }
    }

    async fn go(&mut self, turn: Box<BoxTurn>) -> Result<(), String> {
        if self.refusal().is_some() {
            return Ok(());
        }
        let session = turn.session_id.to_string();
        if !self.runner.line.waits(&turn.turn_id) {
            if self
                .asked
                .get(&session)
                .is_some_and(|asked| asked.turn_id == turn.turn_id)
            {
                self.stop_asking(&session);
            }
            return Ok(());
        }
        self.stop_asking(&session);
        self.command(Command::Turn(turn)).await
    }

    fn not_wanted(&mut self, turn_ids: &[EntityId]) -> Result<(), String> {
        self.runner.line.leave(turn_ids)?;
        let refused: Vec<String> = self
            .asked
            .iter()
            .filter(|(_, asked)| turn_ids.contains(&asked.turn_id))
            .map(|(session, _)| session.clone())
            .collect();
        for session in refused {
            self.stop_asking(&session);
        }
        Ok(())
    }

    fn setup_command(&mut self, command: SetupCommand) {
        match command {
            SetupCommand::Start(order) => self.start_setup(*order),
            SetupCommand::Code {
                claude_setup_id,
                code,
                mint_budget_seconds,
            } => self.setup_input(
                &claude_setup_id,
                SetupInput::Code {
                    code,
                    mint_budget_seconds,
                },
            ),
            SetupCommand::Discard { claude_setup_id } => self.setup_input(&claude_setup_id, SetupInput::Discard),
        }
    }

    fn setup_input(&self, claude_setup_id: &EntityId, input: SetupInput) {
        if let Some(inputs) = self.setups.get(claude_setup_id.as_str()) {
            let _ = inputs.send(input);
        }
    }

    fn start_setup(&mut self, order: SetupOrder) {
        let id = order.claude_setup_id.to_string();
        if self.setups.contains_key(&id) {
            return;
        }
        let refused = |detail: String| tumpel_protocol::types::ChannelClaudeSetupBoxFailed {
            claude_setup_id: order.claude_setup_id.clone(),
            detail: reported("the Claude setup failure detail", &detail),
            failed_at: now(),
            reason: tumpel_protocol::types::ClaudeSetupFailureReason::NoHostOnline,
            type_: tumpel_protocol::types::ChannelClaudeSetupBoxFailedType::ClaudeSetupBoxFailed,
        };
        if let Some(stuck) = self.stuck.get(&id) {
            emit(
                &self.runner.out,
                refused(format!(
                    "the earlier setup box of this Claude setup did not end cleanly, so this host takes no new one on its disk: {}",
                    stuck.detail
                )),
            );
            return;
        }
        if let Some(why) = self.refusal() {
            emit(
                &self.runner.out,
                refused(format!(
                    "this host {why} and took no setup box; start the Claude setup again once the host is back online"
                )),
            );
            return;
        }
        let size = positive_mib(order.box_memory_mib)
            .and_then(|memory_mib| positive_mib(order.box_disk_mib).map(|disk_mib| (memory_mib, disk_mib)));
        let (memory_mib, disk_mib) = match size {
            Ok(size) => size,
            Err(mib) => {
                emit(
                    &self.runner.out,
                    refused(format!(
                        "setup box {} asks for {mib} MiB, which is not a positive size; start the Claude setup again",
                        *order.box_id
                    )),
                );
                return;
            }
        };
        let tap = match self.claim(memory_mib, disk_mib) {
            Ok(Ok(tap)) => tap,
            Err(unread) => {
                emit(
                    &self.runner.out,
                    refused(format!("{unread}; start the Claude setup again")),
                );
                return;
            }
            Ok(Err(full)) => {
                emit(
                    &self.runner.out,
                    refused(format!(
                        "{full}; the setup box found no free slot, so start the Claude setup again once a box is free"
                    )),
                );
                return;
            }
        };
        let (inputs, received) = unbounded_channel();
        self.setups.insert(id.clone(), inputs);
        let runner = self.runner.clone();
        let events = self.events.clone();
        let named = id.clone();
        let task = tokio::spawn(async move {
            let (tap, stopped) = runner.claude_setup(tap, order, received).await;
            let _ = events.send(Event::SetupFinished {
                claude_setup_id: named,
                stopped,
                tap,
            });
        });
        self.setup_tasks.insert(id, task);
    }

    fn spawn(
        &mut self,
        session: String,
        work: Work,
        running: Running,
        task: impl Future<Output = Outcome<V::Machine>> + Send + 'static,
    ) {
        let events = self.events.clone();
        let named = session.clone();
        let handle = tokio::spawn(async move {
            let outcome = task.await;
            let _ = events.send(Event::Finished {
                session: named,
                work,
                outcome,
            });
        });
        self.slots.entry(session).or_default().task = Some((running, handle));
        self.publish();
    }

    async fn refuse_stuck(&mut self, session: &str, turn: &BoxTurn, root: &tracing::Span) -> Result<bool, String> {
        if self.live_box(session).is_some_and(|live| live.box_id != turn.box_id) {
            self.teardown(session, BoxEnd::NewBox, None).await?;
        }
        let Some(stuck) = self.stuck.get(session) else {
            return Ok(false);
        };
        let detail = format!(
            "the box of session {session} did not end cleanly, so this host boots no new box on its disk: {}",
            stuck.detail
        );
        root.in_scope(|| {
            turn_failed(
                &self.runner.out,
                &turn.turn_id,
                TurnFailureReason::BoxBootFailed,
                detail,
            );
        });
        self.prune(session);
        Ok(true)
    }

    async fn start_turn(&mut self, session: String, turn: BoxTurn) -> Result<(), String> {
        let (harness, harness_version) = turn.image.harness();
        let root = telemetry::turn(
            &turn.turn_id,
            &turn.session_id,
            harness,
            harness_version,
            turn.model.as_ref().map(ModelName::as_str),
            turn.credential.secret_set_id.as_ref().map(EntityId::as_str),
            &turn.persona_id,
            &turn.persona_name,
        );
        let out = &self.runner.out;
        if let Some(detail) = expired(&turn.credential, "before the turn reached a box") {
            root.in_scope(|| turn_failed(out, &turn.turn_id, TurnFailureReason::DispatchCredentialExpired, detail));
            self.prune(&session);
            return Ok(());
        }
        if self.refuse_stuck(&session, &turn, &root).await? {
            return Ok(());
        }
        let warm = self.slots.get_mut(&session).and_then(|slot| {
            (slot.last_used_at, slot.snapshot) = (None, None);
            let live = slot.take_live()?;
            slot.paused = false;
            slot.busy = true;
            Some(live)
        });
        let runner = self.runner.clone();
        telemetry::start_kind(&root, warm.is_some());
        let guest_protocol = warm.as_ref().map_or_else(
            || fresh_guest_protocol(&turn),
            |live| live.machine.guest_protocol_version(),
        );
        let pushed = self.harnesses.open(&turn.turn_id, takes_steers(&turn, guest_protocol));
        if let Some(live) = warm {
            let running = Running::Turn {
                turn_id: turn.turn_id.clone(),
                box_id: turn.box_id.clone(),
            };
            let resumed = async move { runner.warm_turn(live, &turn, pushed).await };
            self.spawn(session, Work::Turn, running, resumed.instrument(root));
            return Ok(());
        }
        let sizes = (
            box_size(
                turn.box_memory_mib,
                &turn.turn_id,
                "a box",
                "the persona's box memory between 128 and 65536 MiB",
            ),
            box_size(
                turn.box_disk_mib,
                &turn.turn_id,
                "a box disk",
                "the persona's boxDiskMib between 1024 and 262144 MiB",
            ),
        );
        let (memory_mib, disk_mib) = match sizes {
            (Ok(memory_mib), Ok(disk_mib)) => (memory_mib, disk_mib),
            (Err(detail), _) | (_, Err(detail)) => {
                let out = &self.runner.out;
                root.in_scope(|| turn_failed(out, &turn.turn_id, TurnFailureReason::BoxBootFailed, detail));
                self.prune(&session);
                return Ok(());
            }
        };
        let (reason, detail) = match self.claim(memory_mib, disk_mib) {
            Ok(Ok(tap)) => {
                self.slots.entry(session.clone()).or_default().busy = true;
                let running = Running::Turn {
                    turn_id: turn.turn_id.clone(),
                    box_id: turn.box_id.clone(),
                };
                let cold = async move { runner.cold_turn(tap, &turn, pushed).await };
                self.spawn(session, Work::Turn, running, cold.instrument(root));
                return Ok(());
            }
            Err(unread) => (TurnFailureReason::BoxBootFailed, unread),
            Ok(Err(refused)) => (
                TurnFailureReason::PoolExhausted,
                format!("{refused}; send the turn again when the host has room"),
            ),
        };
        root.in_scope(|| turn_failed(&self.runner.out, &turn.turn_id, reason, detail));
        self.prune(&session);
        Ok(())
    }

    fn welcomed(&mut self, holds: Vec<ChannelBoxHold>) -> Result<(), String> {
        self.welcomed = true;
        self.answer_holds(holds)?;
        let asked: Vec<(String, Asked)> = self.asked.drain().collect();
        for (session, asked) in asked {
            asked.again.abort();
            self.ask(session, asked.tap, Backoff::default());
        }
        Ok(())
    }

    fn answer_holds(&mut self, holds: Vec<ChannelBoxHold>) -> Result<(), String> {
        let mut running: Vec<(String, EntityId)> = self
            .runner
            .standing
            .boxes
            .lock()
            .map_err(|_| "the record of running boxes was poisoned by a panic".to_string())?
            .values()
            .map(|record| (record.session_id.to_string(), record.box_id.clone()))
            .collect();
        running.extend(
            self.slots
                .iter()
                .filter_map(|(session, slot)| slot.box_id().map(|box_id| (session.clone(), box_id.clone()))),
        );
        for hold in holds {
            if matches!(hold.box_retention, Some(BoxRetention::Unrecognised(_))) {
                tumpel_channel::update_required();
                continue;
            }
            if !running
                .iter()
                .any(|(session, box_id)| session == hold.session_id.as_str() && *box_id == hold.box_id)
            {
                if hold
                    .turn
                    .as_ref()
                    .is_some_and(|turn| self.runner.line.waits(&turn.turn_id))
                {
                    continue;
                }
                if self
                    .suspended
                    .get(hold.session_id.as_str())
                    .is_some_and(|disk| disk.box_id == hold.box_id)
                {
                    let session = hold.session_id.to_string();
                    self.answer_without_box(
                        &session,
                        TeardownOrder {
                            session_id: hold.session_id,
                            box_id: hold.box_id,
                        },
                    )?;
                    continue;
                }
                if self
                    .pending_evictions
                    .iter()
                    .any(|evicted| evicted.session_id == hold.session_id && evicted.box_id == hold.box_id)
                {
                    continue;
                }
                self.box_gone(TeardownOrder {
                    session_id: hold.session_id,
                    box_id: hold.box_id,
                });
                continue;
            }
            let warm = self
                .slots
                .get_mut(hold.session_id.as_str())
                .filter(|slot| slot.paused)
                .and_then(|slot| slot.live.as_mut())
                .filter(|live| live.box_id == hold.box_id);
            if let (None, Some(live)) = (hold.turn, warm) {
                let dirty = !hold.snapshot_current;
                if live.dirty != dirty {
                    live.dirty = dirty;
                    self.runner.standing.put(live, None)?;
                }
            }
        }
        Ok(())
    }

    fn start_snapshot(&mut self, session: String, order: SnapshotOrder) {
        let live = self.slots.get_mut(&session).and_then(|slot| {
            let live = slot.take_live()?;
            slot.busy = true;
            slot.snapshot = Some(Awaited::Pending(order.snapshot_id.clone()));
            slot.snapshots.push(order.snapshot_id.clone());
            Some(live)
        });
        let Some(live) = live else {
            let detail = format!(
                "this host runs no box of session {}; it was torn down or never started here, so the session's last turn is not on this host",
                *order.session_id
            );
            emit(
                &self.runner.out,
                ChannelSnapshotFailed {
                    detail: reported("the snapshot failure detail", &detail),
                    failed_at: now(),
                    reason: ChannelSnapshotFailureReason::BoxNotFound,
                    snapshot_id: order.snapshot_id,
                    type_: ChannelSnapshotFailedType::SnapshotFailed,
                },
            );
            self.prune(&session);
            return;
        };
        let runner = self.runner.clone();
        let running = Running::Snapshot(live.box_id.clone());
        self.spawn(session, Work::Snapshot, running, async move {
            runner.snapshot(live, &order).await
        });
    }

    fn live_box(&self, session: &str) -> Option<&LiveBox<V::Machine>> {
        self.slots.get(session).and_then(|slot| slot.live.as_ref())
    }

    fn box_gone(&self, order: TeardownOrder) {
        box_gone(&self.runner.out, order);
    }

    fn box_suspended(&self, order: TeardownOrder, disk_bytes: i64) {
        box_suspended(&self.runner.out, order, disk_bytes);
    }

    fn suspended_disk_evicted(&self, order: TeardownOrder, disk_bytes: i64) {
        suspended_disk_evicted(&self.runner.out, order, disk_bytes);
    }

    fn teardown_failed(
        &self,
        session_id: EntityId,
        box_id: EntityId,
        reason: ChannelBoxTeardownFailureReason,
        detail: &str,
    ) {
        emit(
            &self.runner.out,
            ChannelBoxTeardownFailed {
                detail: reported("the teardown failure detail", detail),
                failed_at: now(),
                reason,
                session_id,
                box_id,
                type_: ChannelBoxTeardownFailedType::BoxTeardownFailed,
            },
        );
    }

    fn box_not_stopped(&self, session_id: EntityId, box_id: EntityId, detail: &str) {
        let detail = format!(
            "box {} of session {} did not end cleanly, so the host keeps it: {detail}",
            *box_id, *session_id
        );
        self.teardown_failed(
            session_id,
            box_id,
            ChannelBoxTeardownFailureReason::BoxNotStopped,
            &detail,
        );
    }

    fn box_dirty(&self, order: TeardownOrder) {
        let detail = format!(
            "box {} of session {} holds a turn that no snapshot holds yet, so the host keeps it; stop the session again to snapshot it first",
            *order.box_id, *order.session_id
        );
        self.teardown_failed(
            order.session_id,
            order.box_id,
            ChannelBoxTeardownFailureReason::BoxDirty,
            &detail,
        );
    }

    fn answer_end(&self, session: &str, order: TeardownOrder) {
        match self.stuck.get(session) {
            Some(Stuck {
                box_id: Some(box_id),
                detail,
                ..
            }) if *box_id == order.box_id => self.box_not_stopped(order.session_id, order.box_id, detail),
            _ => self.box_gone(order),
        }
    }

    async fn accept_pending_snapshot(&mut self, session: &str, box_id: &EntityId) -> Result<(), String> {
        if let Some(slot) = self.slots.get_mut(session).filter(|slot| {
            matches!(slot.snapshot, Some(Awaited::Pending(_)))
                && slot.live.as_ref().is_some_and(|live| live.box_id == *box_id)
        }) {
            slot.snapshot = Some(Awaited::Accepted);
            self.clean(session).await?;
        }
        Ok(())
    }

    fn suspended_other(&self, session: &str, box_id: &EntityId) -> bool {
        self.suspended.get(session).is_some_and(|disk| disk.box_id != *box_id)
    }

    async fn start_discard(&mut self, session: String, order: TeardownOrder) -> Result<(), String> {
        match self.live_box(&session) {
            Some(live) if live.box_id == order.box_id => {
                self.teardown(&session, BoxEnd::Discard, Some(order)).await?;
            }
            Some(_) => self.box_gone(order),
            None if self.suspended_other(&session, &order.box_id) => self.box_gone(order),
            None => {
                self.free_disk(&session)?;
                self.box_gone(order);
            }
        }
        self.prune(&session);
        Ok(())
    }

    async fn start_teardown(&mut self, session: String, order: TeardownOrder) -> Result<(), String> {
        self.accept_pending_snapshot(&session, &order.box_id).await?;
        if self.stuck.contains_key(&session) {
            return Ok(());
        }
        let Some(dirty) = self
            .live_box(&session)
            .filter(|live| live.box_id == order.box_id)
            .map(|live| live.dirty)
        else {
            if self.live_box(&session).is_none() && !self.suspended_other(&session, &order.box_id) {
                self.free_disk(&session)?;
            }
            self.prune(&session);
            self.box_gone(order);
            return Ok(());
        };
        if dirty {
            self.box_dirty(order);
            return Ok(());
        }
        self.teardown(&session, BoxEnd::Teardown, Some(order)).await?;
        self.prune(&session);
        Ok(())
    }

    async fn start_suspend(&mut self, session: String, order: TeardownOrder) -> Result<(), String> {
        self.accept_pending_snapshot(&session, &order.box_id).await?;
        if self.stuck.contains_key(&session) {
            return Ok(());
        }
        let Some(dirty) = self
            .live_box(&session)
            .filter(|live| live.box_id == order.box_id)
            .map(|live| live.dirty)
        else {
            self.prune(&session);
            if self.live_box(&session).is_none() && !self.suspended_other(&session, &order.box_id) {
                return self.answer_without_box(&session, order);
            }
            self.box_gone(order);
            return Ok(());
        };
        if dirty {
            self.box_dirty(order);
            return Ok(());
        }
        self.suspend(&session, BoxEnd::Suspend, order).await
    }

    fn answer_without_box(&mut self, session: &str, order: TeardownOrder) -> Result<(), String> {
        let drive = self.runner.vmm.staging(&order.session_id)?.join(OVERLAY_DRIVE);
        if let Some(disk_bytes) = disk_bytes(&drive)? {
            if !self.suspended.contains_key(session) {
                self.record_suspended(&order, None)?;
            }
            self.box_suspended(order, disk_bytes);
            return Ok(());
        }
        if let Some(lost) = self.suspended.remove(session) {
            self.pending_lost.push(lost);
        }
        self.box_gone(order);
        Ok(())
    }

    fn claim(&mut self, memory_mib: Option<NonZeroU32>, disk_mib: Option<NonZeroU32>) -> Claimed {
        let size = self.pool.size(memory_mib, disk_mib);
        let disk = self.disk()?;
        Ok(self.pool.claim(size, disk))
    }

    fn held_sessions(&self) -> impl Iterator<Item = &String> {
        self.slots.keys().chain(
            self.stuck
                .iter()
                .filter(|(session, stuck)| !stuck.setup && !self.slots.contains_key(*session))
                .map(|(session, _)| session),
        )
    }

    fn current_holdings(&self) -> Held {
        Held {
            drives: self.held_sessions().chain(self.setups.keys()).cloned().collect(),
            suspended_drives: self
                .suspended
                .keys()
                .filter(|session| !self.slots.contains_key(session.as_str()))
                .cloned()
                .collect(),
            disk_reserved_mib: self.pool.disk_reserved_mib(),
            memory_budget_mib: self.pool.budget_mib(),
            memory_held_mib: self.pool.held_mib(),
        }
    }

    fn disk(&self) -> Result<Disk, String> {
        self.runner
            .vmm
            .disk(&[])
            .map(|disk| Disk {
                free_mib: disk.free_mib.saturating_sub(self.runner.staging.mib()),
                ..disk
            })
            .map_err(|error| format!("reading the disk this host has free failed: {error}; check the disk under the supervisor's data directory"))
    }

    fn free_disk_dir(&self, session: &str) -> Result<(), String> {
        self.runner
            .vmm
            .staging(&held_session(session))
            .and_then(|dir| remove_dir(&dir))
            .map_err(|error| format!("DiskNotFreed: the box of session {session} ended, then {error}"))
    }

    fn free_disk(&mut self, session: &str) -> Result<(), String> {
        if self.stuck.contains_key(session) {
            return Ok(());
        }
        self.free_disk_dir(session)?;
        self.forget_suspended(session).map(|_| ())
    }

    async fn stop_live(&mut self, session: &str, end: BoxEnd) -> Option<(Tap, PathBuf, EntityId, Result<(), String>)> {
        let slot = self.slots.get_mut(session)?;
        slot.last_used_at = None;
        slot.paused = false;
        let live = slot.take_live()?;
        slot.snapshots.clear();
        let drive = live.machine.drive();
        let box_id = live.box_id.clone();
        let (tap, _, stopped) = stop_box(live, end).await;
        Some((tap, drive, box_id, stopped))
    }

    async fn teardown(&mut self, session: &str, end: BoxEnd, gone: Option<TeardownOrder>) -> Result<bool, String> {
        let Some((tap, _, box_id, stopped)) = self.stop_live(session, end).await else {
            return Ok(true);
        };
        let ended = self
            .ended(session, Some(&box_id), tap, gone.map(BoxEnding::Gone), stopped, false)?
            .is_none();
        self.prune(session);
        Ok(ended)
    }

    async fn suspend(&mut self, session: &str, end: BoxEnd, order: TeardownOrder) -> Result<(), String> {
        let last_used_at = self.slots.get(session).and_then(|slot| slot.last_used_at);
        let Some((tap, drive, box_id, stopped)) = self.stop_live(session, end).await else {
            return Ok(());
        };
        self.prune(session);
        let mut kept = match stopped {
            Ok(()) => disk_bytes(&drive)?,
            Err(_) => None,
        };
        if kept.is_some() && !self.runner.vmm.frozen(&drive)? {
            eprintln!(
                "tumpel-supervisor: the box of session {session} stopped before its drive was frozen, so its disk is freed and the session wakes from its stored snapshot"
            );
            kept = None;
        }
        match kept {
            Some(disk_bytes) => {
                self.record_suspended(&order, last_used_at)?;
                let end = BoxEnding::Suspended(order, disk_bytes);
                self.ended(session, Some(&box_id), tap, Some(end), stopped, true)?;
            }
            None => {
                self.ended(
                    session,
                    Some(&box_id),
                    tap,
                    Some(BoxEnding::Gone(order)),
                    stopped,
                    false,
                )?;
            }
        }
        Ok(())
    }

    fn ended(
        &mut self,
        key: &str,
        box_id: Option<&EntityId>,
        tap: Tap,
        end: Option<BoxEnding>,
        stopped: Result<(), String>,
        retained: bool,
    ) -> Result<Option<String>, String> {
        let freed = stopped.and_then(|()| if retained { Ok(()) } else { self.free_disk(key) });
        if let Err(failed) = freed {
            return Ok(Some(self.keep_stuck(key, box_id, tap.index(), &failed)));
        }
        let end = match end {
            Some(end) => Some(end),
            None => self.recorded_end(tap.index())?,
        };
        let Some(end) = end else {
            self.pool.release(tap);
            return Ok(None);
        };
        self.end_saved(tap.index(), Some(tap), end);
        Ok(None)
    }

    fn keep_stuck(&mut self, key: &str, box_id: Option<&EntityId>, tap_index: u8, failed: &str) -> String {
        let detail = format!(
            "{failed}; stop it with systemctl --user stop {}, then restart the supervisor",
            scope_of(tap_index)
        );
        eprintln!(
            "tumpel-supervisor: box {tap_index} of {key} did not end cleanly, so this host keeps its device, disk and record until a person stops it or the supervisor starts again: {detail}"
        );
        let setup = self.setups.contains_key(key);
        if let Some(box_id) = box_id.filter(|_| !setup) {
            self.box_not_stopped(held_session(key), box_id.clone(), &detail);
        }
        self.stuck.insert(
            key.to_string(),
            Stuck {
                detail: detail.clone(),
                setup,
                box_id: box_id.cloned(),
            },
        );
        detail
    }

    fn end_saved(&mut self, tap_index: u8, tap: Option<Tap>, end: BoxEnding) {
        let (box_id, acked) = match end {
            BoxEnding::Gone(order) => (order.box_id.clone(), emit_saved(&self.runner.out, gone_frame(order))),
            BoxEnding::Suspended(order, disk_bytes) => (
                order.box_id.clone(),
                emit_saved(&self.runner.out, suspended_frame(order, disk_bytes)),
            ),
        };
        let events = self.events.clone();
        let saved_box = box_id.clone();
        self.ending.insert(tap_index, Ending { tap, box_id });
        tokio::spawn(async move {
            if acked.await.is_ok() {
                let _ = events.send(Event::Saved {
                    tap_index,
                    box_id: saved_box,
                });
            }
        });
    }

    fn recorded_end(&self, tap_index: u8) -> Result<Option<BoxEnding>, String> {
        Ok(self
            .runner
            .standing
            .boxes
            .lock()
            .map_err(|_| "the record of running boxes was poisoned by a panic".to_string())?
            .get(&i32::from(tap_index))
            .map(|record| {
                BoxEnding::Gone(TeardownOrder {
                    session_id: record.session_id.clone(),
                    box_id: record.box_id.clone(),
                })
            }))
    }

    fn saved(&mut self, tap_index: u8, box_id: &EntityId) -> Result<(), String> {
        if self
            .ending
            .get(&tap_index)
            .is_none_or(|ending| ending.box_id != *box_id)
        {
            return Ok(());
        }
        let Some(Ending { tap, .. }) = self.ending.remove(&tap_index) else {
            return Ok(());
        };
        self.forget_record(i32::from(tap_index), box_id)?;
        if let Some(tap) = tap {
            self.pool.release(tap);
        } else {
            self.pool.release_device(tap_index);
        }
        Ok(())
    }

    fn forget_record(&self, tap_index: i32, box_id: &EntityId) -> Result<(), String> {
        let recorded = self
            .runner
            .standing
            .boxes
            .lock()
            .map_err(|_| "the record of running boxes was poisoned by a panic".to_string())?
            .get(&tap_index)
            .is_some_and(|record| record.box_id == *box_id);
        if !recorded {
            return Ok(());
        }
        self.runner.standing.write(|boxes| {
            boxes.remove(&tap_index);
        })
    }

    fn setup_finished(&mut self, claude_setup_id: &str, tap: Tap, stopped: Result<(), String>) -> Result<(), String> {
        self.ended(claude_setup_id, None, tap, None, stopped, false)?;
        self.setups.remove(claude_setup_id);
        self.setup_tasks.remove(claude_setup_id);
        Ok(())
    }

    fn prune(&mut self, session: &str) {
        if self
            .slots
            .get(session)
            .is_some_and(|slot| !slot.busy && slot.live.is_none() && slot.queue.is_empty())
        {
            self.slots.remove(session);
        }
    }

    async fn event(&mut self, event: Event<V::Machine>) -> Result<(), String> {
        match event {
            Event::Finished { session, work, outcome } => self.finished(session, work, outcome).await,
            Event::SetupFinished {
                claude_setup_id,
                tap,
                stopped,
            } => self.setup_finished(&claude_setup_id, tap, stopped),
            Event::HandoverExpired => self.handover_expired().await,
            Event::Exited { session, wait, exited } => {
                let Some(slot) = self
                    .slots
                    .get_mut(&session)
                    .filter(|slot| matches!(slot.exit, Some((held, _)) if held == wait))
                else {
                    return Ok(());
                };
                slot.exit = None;
                self.lose(session, exited).await
            }
            Event::Saved { tap_index, box_id } => self.saved(tap_index, &box_id),
            Event::AskAgain { session } => {
                self.ask_again(session);
                Ok(())
            }
        }
    }

    async fn finished(&mut self, session: String, work: Work, outcome: Outcome<V::Machine>) -> Result<(), String> {
        let used_at = (matches!(work, Work::Turn) && matches!(outcome, Outcome::Kept(_))).then(|| self.next_used_at());
        let slot = self.slots.entry(session.clone()).or_default();
        slot.busy = false;
        slot.task = None;
        let mut freed = None;
        let mut booted = false;
        if matches!(outcome, Outcome::SnapshotFailed(_)) {
            slot.snapshot = None;
        }
        match outcome {
            Outcome::Parked(live, parked) => {
                slot.hold(live);
                slot.parked = Some(parked);
                self.watch_exit(&session);
                self.forget_suspended(&session)?;
                return Ok(());
            }
            Outcome::Kept(live) | Outcome::SnapshotFailed(live) => {
                if matches!(work, Work::Turn) {
                    slot.paused = true;
                    slot.last_used_at = used_at;
                }
                slot.hold(live);
                mark_not_stored(slot, &self.runner.standing)?;
                booted = true;
            }
            Outcome::Gone(tap, stopped, retained, box_id, gone) => {
                slot.paused = false;
                slot.snapshots.clear();
                slot.guest_protocol = None;
                freed = Some((tap, stopped, retained, box_id, gone));
            }
        }
        let saved = if booted {
            self.forget_suspended(&session)?
        } else {
            false
        };
        if used_at.is_some() && !saved {
            self.save_suspended()?;
        }
        if let Some((tap, stopped, retained, box_id, gone)) = freed {
            self.ended(
                &session,
                box_id.as_ref(),
                tap,
                gone.map(BoxEnding::Gone),
                stopped,
                retained,
            )?;
        }
        self.watch_exit(&session);
        self.clean(&session).await?;
        self.drain(session).await
    }

    fn watch_exit(&mut self, session: &str) {
        let Some(slot) = self.slots.get_mut(session) else {
            return;
        };
        let Some(live) = slot.live.as_ref().filter(|_| slot.exit.is_none()) else {
            return;
        };
        self.exit_waits += 1;
        let (wait, exit, events, session) = (
            self.exit_waits,
            live.machine.exit(),
            self.events.clone(),
            session.to_string(),
        );
        let handle = tokio::spawn(async move {
            let exited = exit.await;
            let _ = events.send(Event::Exited { session, wait, exited });
        });
        slot.exit = Some((wait, handle.abort_handle()));
    }

    async fn lose(&mut self, session: String, exited: Result<(), String>) -> Result<(), String> {
        let Some(slot) = self.slots.get_mut(&session) else {
            return Ok(());
        };
        if let Err(error) = exited {
            eprintln!(
                "tumpel-supervisor: {error}; the box of session {session} keeps running unwatched and keeps its reservation until it is stopped"
            );
            return Ok(());
        }
        let Some((box_id, oom_kills)) = slot.live.as_ref().map(|live| (live.box_id.clone(), live.oom_kills)) else {
            return Ok(());
        };
        if let Some(parked) = slot.parked.take() {
            self.runner.cancels.forget(&parked.turn_id);
            turn_failed(
                &self.runner.out,
                &parked.turn_id,
                TurnFailureReason::HarnessExited,
                with_count(
                    format!(
                        "the Firecracker process of box {} ended during turn {}, so the turn ended; send the turn again",
                        *box_id, *parked.turn_id
                    ),
                    self.runner.oom_counted(oom_kills),
                ),
            );
        }
        let gone = TeardownOrder {
            session_id: held_session(&session),
            box_id,
        };
        self.teardown(&session, BoxEnd::Exited, Some(gone)).await?;
        self.drain(session).await
    }

    fn snapshot_failed(&mut self, snapshot_id: &EntityId) -> Result<(), String> {
        let running = self.slots.values_mut().find_map(|slot| {
            if !matches!(&slot.snapshot, Some(Awaited::Pending(pending)) if pending == snapshot_id) {
                return None;
            }
            slot.snapshot = None;
            Some(matches!(slot.task, Some((Running::Snapshot(_), _))))
        });
        if running == Some(true) {
            self.runner.cancels.cancel(snapshot_id.clone());
        }
        self.snapshot_not_stored(snapshot_id)
    }

    fn snapshot_not_stored(&mut self, snapshot_id: &EntityId) -> Result<(), String> {
        let Some(slot) = self
            .slots
            .values_mut()
            .find(|slot| slot.snapshots.contains(snapshot_id))
        else {
            eprintln!(
                "tumpel-supervisor: the control plane did not store snapshot {}, but no box here took it; the box is gone, so nothing changes",
                **snapshot_id
            );
            return Ok(());
        };
        if matches!(&slot.snapshot, Some(Awaited::Pending(pending)) if pending == snapshot_id) {
            slot.snapshot = None;
        }
        slot.not_stored = true;
        slot.snapshots.retain(|taken| taken != snapshot_id);
        mark_not_stored(slot, &self.runner.standing)
    }

    fn answers_lost(&mut self) -> Result<(), String> {
        let pending: Vec<EntityId> = self
            .slots
            .values()
            .filter_map(|slot| match &slot.snapshot {
                Some(Awaited::Pending(snapshot_id)) => Some(snapshot_id.clone()),
                _ => None,
            })
            .collect();
        for snapshot_id in pending {
            self.snapshot_failed(&snapshot_id)?;
        }
        Ok(())
    }

    async fn snapshot_accepted(&mut self, snapshot_id: &EntityId) -> Result<(), String> {
        let waiting = self.slots.iter_mut().find_map(|(session, slot)| {
            if !matches!(&slot.snapshot, Some(Awaited::Pending(pending)) if pending == snapshot_id) {
                return None;
            }
            slot.snapshot = Some(Awaited::Accepted);
            if let Some(at) = slot.snapshots.iter().position(|taken| taken == snapshot_id) {
                slot.snapshots.drain(..at);
            }
            Some(session.clone())
        });
        let Some(session) = waiting else {
            eprintln!(
                "tumpel-supervisor: the control plane accepted SnapshotDone {}, but no box here waits on that snapshot; a later turn ran or the box is gone, so nothing is marked clean",
                **snapshot_id
            );
            return Ok(());
        };
        self.clean(&session).await
    }

    async fn clean(&mut self, session: &str) -> Result<(), String> {
        let Some(slot) = self
            .slots
            .get_mut(session)
            .filter(|slot| matches!(slot.snapshot, Some(Awaited::Accepted)) && !slot.busy)
        else {
            return Ok(());
        };
        let Some(live) = slot.live.as_mut() else {
            return Ok(());
        };
        slot.snapshot = None;
        live.dirty = false;
        let Err(error) = self.runner.standing.put(live, None) else {
            return Ok(());
        };
        let box_id = live.box_id.clone();
        if !self.teardown(session, BoxEnd::SnapshotNotRecorded, None).await? {
            return Ok(());
        }
        eprintln!(
            "tumpel-supervisor: recording session {session} box {} as clean for a supervisor restart failed and the box was stopped: {error}",
            *box_id
        );
        Ok(())
    }

    async fn drain(&mut self, session: String) -> Result<(), String> {
        loop {
            let next = self
                .slots
                .get_mut(&session)
                .filter(|slot| !slot.busy && slot.parked.is_none())
                .and_then(|slot| slot.queue.pop_front());
            let Some(command) = next else {
                break;
            };
            self.record_queue(&session)?;
            self.dispatch(session.clone(), command).await?;
        }
        self.prune(&session);
        Ok(())
    }

    fn record_queue(&self, session: &str) -> Result<(), String> {
        let queued: Vec<SupervisorHandoverCommand> = self
            .slots
            .get(session)
            .map_or_else(|| Ok(Vec::new()), |slot| Command::records(&slot.queue))?;
        self.runner.standing.queue(session, &queued)
    }
}

#[cfg(test)]
pub(crate) mod tests;
