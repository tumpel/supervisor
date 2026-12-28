use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use futures_util::future::{Fuse, FusedFuture};
use futures_util::{FutureExt, Sink, SinkExt, StreamExt};
use ring::signature::Ed25519KeyPair;
use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroU32;
use std::os::fd::OwnedFd;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::signal::unix::{signal, SignalKind};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{oneshot, watch};
use tokio::task::{JoinError, JoinHandle};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tumpel_channel::{
    Backoff, ChannelError, Event, Health, HeldIds, HostChannel, Key, Messages, Phase, Port, RateBackoff, RateLimit,
    Signer, Store, HEARTBEAT_DEADLINE, UNANSWERED_QUESTIONS,
};
use tumpel_protocol::types::{
    BoxDiskLimit, BoxMemoryLimit, BoxRetention, ChannelBoxDiscard, ChannelBoxHold, ChannelBoxSuspend,
    ChannelBoxTeardown, ChannelClaudeSetupBoxOffer, ChannelCloseCode, ChannelControlMessage, ChannelHostMessage,
    ChannelOrder, ChannelSupervisorUpdateStepReleaseVersion, ChannelTurnGo, ChannelTurnOffer, ChannelTurnSteer,
    ClaudeSetupHarness, EntityId, HostReportedHealth, Sha256Digest, SupervisorChannelState, SupervisorConfig,
    SupervisorFailure, SupervisorHandover, SupervisorHandoverBoxState, SupervisorHostKey, SupervisorRuntime,
    TurnFailureReason,
};

use crate::boot::BootOrder;
use crate::bounded;
use crate::dir::{self, ChannelFile, CHANNEL_FILE, CONFIG_FILE, KEY_FILE, RUNTIME_FILE};
use crate::echo::{self, Echo};
use crate::exchange::{v56, Answer, Answers, Cancels};
use crate::fd_store;
use crate::firecracker::{Firecracker, BOX_SLICE};
use crate::guest_drive;
use crate::lifecycle::{
    turn_failed, Abandoned, BoxTurn, Budgets, Command, Input, Lifecycle, Machine, Out, Outgoing, Settings,
    SetupCommand, SetupOrder, SnapshotOrder, Startup, Taken, TeardownOrder, Vmm,
};
use crate::line::{self, Line, Orders, Unread};
use crate::pool::{memory_budget_mib, memory_cap_mib, mib, Held, Size, Tally, TapPool};
use crate::pressure::{swapped_in_pages, Reading, SAMPLE};
use crate::store::{jitter, HttpStore};
use crate::telemetry::{BoxGuest, Telemetry};
use crate::update::{self, HttpSource, Layout, Limits, Outcome, Updater};
use crate::usage::{self, PROC};

mod requests;

use requests::Requests;

const TICK: Duration = Duration::from_millis(500);
const UNIT_RELOAD: Duration = Duration::from_secs(30);
const CONNECT_DEADLINE: Duration = Duration::from_secs(10);

#[derive(Debug)]
pub struct Failure {
    pub kind: SupervisorFailure,
    pub detail: String,
}

pub enum RunFailure {
    Startup(String),
    Supervisor(Failure),
    Refused(Failure),
}

impl std::fmt::Display for RunFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Startup(detail) => f.write_str(detail),
            Self::Supervisor(failure) | Self::Refused(failure) => write!(f, "{}: {}", failure.kind, failure.detail),
        }
    }
}

impl From<Failure> for RunFailure {
    fn from(failure: Failure) -> Self {
        Self::Supervisor(failure)
    }
}

fn fail(kind: SupervisorFailure, detail: impl Into<String>) -> Failure {
    Failure {
        kind,
        detail: detail.into(),
    }
}

struct HostKey(Ed25519KeyPair);

impl Signer for HostKey {
    fn sign(&self, bytes: &[u8]) -> String {
        STANDARD.encode(self.0.sign(bytes).as_ref())
    }
}

#[derive(Default)]
struct Outbox(Vec<String>);

impl Port for Outbox {
    fn send(&mut self, text: String) -> Result<(), ChannelError> {
        self.0.push(text);
        Ok(())
    }
}

pub enum Stopped {
    Revoked,
    Updated,
    Terminated,
}

type BoxRunner = JoinHandle<Result<(), String>>;

struct Updates {
    updater: Arc<Updater<HttpSource>>,
    restart: UnboundedSender<()>,
    echo: bool,
}

impl Updates {
    fn welcomed(&self) {
        if self.updater.first_online() && !self.echo {
            tokio::spawn(async {
                if let Err(error) = systemctl(&["reset-failed", dir::SUPERVISOR_UNIT]).await {
                    eprintln!("tumpel-supervisor: {error}; systemd keeps its restart counter");
                }
            });
        }
        self.announced();
    }

    fn announced(&self) {
        let updater = Arc::clone(&self.updater);
        let restart = self.restart.clone();
        tokio::spawn(async move {
            if updater.announced().await == Outcome::Restart {
                let _ = restart.send(());
            }
        });
    }
}

pub(crate) async fn refresh_unit(layout: &Layout, memory_cap_mib: u64) -> Result<(), String> {
    let failed = |detail: String| format!("Refreshing {} failed. {detail}", layout.unit.display());
    if update::refresh_unit(layout, memory_cap_mib).map_err(failed)? {
        eprintln!(
            "rewrote {} or {BOX_SLICE} to the units this binary installs",
            layout.unit.display()
        );
    }
    systemctl(&["daemon-reload"]).await.map_err(failed)
}

async fn slice_caps(memory_cap_mib: u64) -> Option<String> {
    let cap = memory_cap_mib * 1024 * 1024;
    match slice_memory_max().await {
        Ok((slice, max)) if max == cap.to_string() => Some(slice),
        Ok((_, max)) => {
            eprintln!("tumpel-supervisor: {BOX_SLICE} caps box memory at {max}, not at this host's cap of {cap} bytes, so boxes are admitted only within the memory budget; restart the supervisor");
            None
        }
        Err(error) => {
            eprintln!("tumpel-supervisor: {error}, so boxes are admitted only within the memory budget; give user@.service the memory controller and restart the supervisor");
            None
        }
    }
}

async fn slice_memory_max() -> Result<(String, String), String> {
    systemctl(&["start", BOX_SLICE]).await?;
    let shown = tokio::time::timeout(
        UNIT_RELOAD,
        tokio::process::Command::new("systemctl")
            .args(["--user", "show", BOX_SLICE, "-p", "ControlGroup", "--value"])
            .kill_on_drop(true)
            .output(),
    )
    .await
    .map_err(|_| format!("systemctl --user show {BOX_SLICE} ran past {} s", UNIT_RELOAD.as_secs()))?
    .map_err(|error| format!("starting systemctl --user show {BOX_SLICE} failed: {error}"))?;
    let group = String::from_utf8_lossy(&shown.stdout).trim().to_string();
    if !shown.status.success() || group.is_empty() {
        return Err(format!(
            "systemctl --user show {BOX_SLICE} named no control group and exited with {}",
            shown.status
        ));
    }
    let max = Path::new("/sys/fs/cgroup")
        .join(group.trim_start_matches('/'))
        .join("memory.max");
    std::fs::read_to_string(&max)
        .map(|read| (group, read.trim().to_string()))
        .map_err(|error| format!("reading {}: {error}", max.display()))
}

async fn systemctl(args: &[&str]) -> Result<(), String> {
    let command = args.join(" ");
    let ran = tokio::time::timeout(
        UNIT_RELOAD,
        tokio::process::Command::new("systemctl")
            .arg("--user")
            .args(args)
            .kill_on_drop(true)
            .status(),
    )
    .await;
    match ran {
        Ok(Ok(status)) if status.success() => Ok(()),
        Ok(Ok(status)) => Err(format!("systemctl --user {command} exited with {status}")),
        Ok(Err(error)) => Err(format!("starting systemctl --user {command} failed: {error}")),
        Err(_) => Err(format!(
            "systemctl --user {command} ran past {} s",
            UNIT_RELOAD.as_secs()
        )),
    }
}

enum Ended {
    Revoked(String),
    Refused(String),
    Dropped { progressed: bool, reason: String },
}

type Channel = HostChannel<ChannelFile, HostKey>;

struct Usage {
    box_capacity: NonZeroU32,
    warm: watch::Receiver<u32>,
    running: watch::Receiver<u32>,
    sessions: watch::Receiver<Vec<EntityId>>,
    claude_setups: watch::Receiver<Vec<EntityId>>,
    turns: watch::Receiver<Vec<EntityId>>,
    deteriorated: watch::Receiver<bool>,
    kvm_refused: watch::Receiver<Option<String>>,
    holdings: watch::Receiver<Held>,
    guests: watch::Receiver<Vec<BoxGuest>>,
    staging: Tally,
    data_dir: PathBuf,
    telemetry: Telemetry,
    orders: Orders,
    echo: bool,
}

impl Usage {
    fn sample(&self) -> Result<tumpel_channel::Usage, Failure> {
        let held = self.holdings.borrow().clone();
        let mut stats = usage::sample(*self.warm.borrow(), &self.data_dir, self.staging.mib(), &held)
            .map_err(|error| fail(SupervisorFailure::UsageUnreadable, format!("{error:#}")))?;
        if self.echo {
            echo::report_room(&mut stats);
        }
        self.telemetry.host(&stats, *self.running.borrow());
        self.telemetry.guests(&self.guests.borrow());
        Ok(tumpel_channel::Usage {
            host: stats.usage,
            disk: stats.disk_room,
        })
    }
}

fn hello(
    channel: &mut Channel,
    nonce: &str,
    usage: &Usage,
    from_box: &mut UnboundedReceiver<Outgoing>,
    outbox: &mut Outbox,
    commands: &UnboundedSender<BoxCommand>,
) -> Result<(), Failure> {
    let turns = usage.turns.borrow().clone();
    drain(channel, from_box, outbox, commands)?;
    channel
        .hello(nonce, usage.box_capacity, usage.sample()?, turns, outbox)
        .map_err(|error| match error {
            ChannelError::Store(_) => store_lost(&error),
            error => fail(SupervisorFailure::ProtocolError, error.to_string()),
        })
}

fn retired_disk(message: &ChannelHostMessage) -> Option<(EntityId, EntityId)> {
    match message {
        ChannelHostMessage::SuspendedDiskEvicted(evicted) => Some((evicted.session_id.clone(), evicted.box_id.clone())),
        ChannelHostMessage::BoxGone(gone) => Some((gone.session_id.clone(), gone.box_id.clone())),
        _ => None,
    }
}

fn save(
    channel: &mut Channel,
    Outgoing { message, saved }: Outgoing,
    outbox: &mut Outbox,
) -> Result<Option<(EntityId, EntityId)>, Failure> {
    let retired = retired_disk(&message);
    channel.send(message, outbox).map_err(|error| store_lost(&error))?;
    if let Some(saved) = saved {
        let _ = saved.send(());
    }
    Ok(retired)
}

fn store_frame(
    channel: &mut Channel,
    outgoing: Outgoing,
    outbox: &mut Outbox,
    commands: &UnboundedSender<BoxCommand>,
) -> Result<(), Failure> {
    if let Some((session_id, box_id)) = save(channel, outgoing, outbox)? {
        let _ = commands.send(BoxCommand::RetiredStored(session_id, box_id));
    }
    Ok(())
}

fn drain(
    channel: &mut Channel,
    from_box: &mut UnboundedReceiver<Outgoing>,
    outbox: &mut Outbox,
    commands: &UnboundedSender<BoxCommand>,
) -> Result<(), Failure> {
    while let Ok(message) = from_box.try_recv() {
        store_frame(channel, message, outbox, commands)?;
    }
    Ok(())
}

fn held(channel: &Channel, usage: &Usage, limited: HostReportedHealth) -> (HeldIds, Health) {
    let held = HeldIds {
        session_ids: usage.sessions.borrow().clone(),
        claude_setup_ids: usage.claude_setups.borrow().clone(),
        turn_ids: usage.turns.borrow().clone(),
    };
    let refused = usage.kvm_refused.borrow().clone();
    let deteriorated = *usage.deteriorated.borrow() || refused.is_some();
    let reported = channel.health(deteriorated, limited);
    let detail = refused
        .filter(|_| reported == HostReportedHealth::Deteriorated)
        .map(|refused| bounded::reported("the missing KVM access", &refused));
    (held, Health { reported, detail })
}

fn beat(
    channel: &mut Channel,
    usage: &Usage,
    from_box: &mut UnboundedReceiver<Outgoing>,
    limited: HostReportedHealth,
    outbox: &mut Outbox,
    commands: &UnboundedSender<BoxCommand>,
) -> Result<(), Failure> {
    let (held, health) = held(channel, usage, limited);
    drain(channel, from_box, outbox, commands)?;
    channel
        .heartbeat(
            chrono::Utc::now().fixed_offset(),
            usage.sample()?,
            held,
            health,
            || usage.telemetry.heartbeat_batch(),
            outbox,
        )
        .map_err(|error| fail(SupervisorFailure::ProtocolError, error.to_string()))
}

fn carry_out(
    channel: &mut Channel,
    order: ChannelOrder,
    usage: &Usage,
    from_box: &mut UnboundedReceiver<Outgoing>,
    outbox: &mut Outbox,
    commands: &UnboundedSender<BoxCommand>,
) -> Result<(), Failure> {
    usage.orders.fail_stopped(&order.order);
    drain(channel, from_box, outbox, commands)?;
    if let Some(answer) = usage.orders.answer(order) {
        channel
            .answer(&answer, outbox)
            .map_err(|error| fail(SupervisorFailure::ProtocolError, error.to_string()))?;
    }
    commands.send(BoxCommand::LineChanged).map_err(|_| {
        fail(
            SupervisorFailure::ProtocolError,
            "the box task stopped; restart the supervisor",
        )
    })
}

enum BoxCommand {
    Turn(Box<(ChannelTurnOffer, BootOrder)>),
    Go(Box<(ChannelTurnOffer, BootOrder)>, Vec<EntityId>),
    NotWanted(Vec<EntityId>),
    LineChanged,
    Oversubscribed(i32),
    Snapshot(SnapshotOrder),
    Teardown(ChannelBoxTeardown),
    Discard(ChannelBoxDiscard),
    Suspend(ChannelBoxSuspend),
    Answer(Answer),
    Cancel(EntityId),
    Steer(ChannelTurnSteer),
    Setup(SetupCommand),
    HandOver(oneshot::Sender<()>),
    Settled(oneshot::Sender<SupervisorHandover>),
    Abandon(oneshot::Sender<()>, Abandoned),
    SnapshotAccepted(EntityId),
    SnapshotFailed(EntityId),
    SnapshotNotStored(EntityId),
    AnswersLost,
    Welcomed(u16, Option<Vec<ChannelBoxHold>>),
    RetiredStored(EntityId, EntityId),
}

pub(crate) fn setup_order(offer: ChannelClaudeSetupBoxOffer) -> Result<SetupCommand, String> {
    Ok(SetupCommand::Start(Box::new(SetupOrder {
        claude_setup_id: offer.claude_setup_id,
        tenant_id: offer.tenant_id,
        box_id: offer.box_id,
        image: BootOrder::from_offer(
            offer.image,
            offer.harness.unwrap_or(ClaudeSetupHarness::ClaudeCode).to_string(),
            offer.harness_version.to_string(),
        )?,
        token_url: offer.token_url,
        token_credential: offer.token_credential,
        url: Duration::from_secs(u64::from(offer.url_seconds.get())),
        code: Duration::from_secs(u64::from(offer.code_seconds.get())),
        box_memory_mib: offer.box_memory_mib,
        box_disk_mib: offer.box_disk_mib,
    })))
}

fn turn(offer: ChannelTurnOffer) -> Result<Box<(ChannelTurnOffer, BootOrder)>, String> {
    let image = BootOrder::from_offer(
        offer.image.clone(),
        offer.harness.to_string(),
        offer.harness_version.to_string(),
    )
    .map_err(|error| format!("turn {}: {error}", *offer.turn_id))?;
    Ok(Box::new((offer, image)))
}

fn box_turn(
    files_dir: &Path,
    (offer, image): (ChannelTurnOffer, BootOrder),
    joined_turn_ids: Vec<EntityId>,
) -> Box<BoxTurn> {
    Box::new(BoxTurn {
        turn_id: offer.turn_id,
        session_id: offer.session_id,
        box_id: offer.box_id,
        image,
        model: offer.model,
        prompt: offer.prompt,
        credential: offer.credential,
        last_line_seq: offer.last_line_seq,
        snapshots: offer.snapshots,
        prebuild_layers: offer.prebuild_layers,
        persona_files: offer.persona_files,
        tools: offer.tools,
        repository: offer.repository,
        git_author_name: offer.git_author_name,
        git_author_email: offer.git_author_email,
        files_dir: files_dir.to_path_buf(),
        prebuild_commit_sha: offer.prebuild_commit_sha.map(String::from),
        box_memory_mib: offer.box_memory_mib,
        box_disk_mib: offer.box_disk_mib,
        turn_seconds: offer.turn_seconds,
        idle_seconds: offer.idle_seconds,
        max_idle_seconds: offer.max_idle_seconds,
        box_retention: offer.box_retention.unwrap_or(BoxRetention::Warm),
        persona_id: offer.persona_id,
        persona_name: offer.persona_name,
        joined_turn_ids,
    })
}

async fn boxes(
    files_dir: PathBuf,
    answers: Answers,
    cancels: Cancels,
    mut commands: UnboundedReceiver<BoxCommand>,
    lifecycle: UnboundedSender<Input>,
) {
    while let Some(command) = commands.recv().await {
        let input = match command {
            BoxCommand::Turn(turn) => Input::Command(Command::Turn(box_turn(&files_dir, *turn, Vec::new()))),
            BoxCommand::Go(turn, joined) => Input::Go(box_turn(&files_dir, *turn, joined)),
            BoxCommand::NotWanted(turn_ids) => Input::NotWanted(turn_ids),
            BoxCommand::LineChanged => Input::LineChanged,
            BoxCommand::Oversubscribed(percent) => Input::Oversubscribed(percent),
            BoxCommand::Snapshot(order) => Input::Command(Command::Snapshot(order)),
            BoxCommand::Teardown(teardown) => Input::Command(Command::Teardown(TeardownOrder {
                session_id: teardown.session_id,
                box_id: teardown.box_id,
            })),
            BoxCommand::Discard(discard) => Input::Command(Command::Discard(TeardownOrder {
                session_id: discard.session_id,
                box_id: discard.box_id,
            })),
            BoxCommand::Suspend(suspend) => Input::Command(Command::Suspend(TeardownOrder {
                session_id: suspend.session_id,
                box_id: suspend.box_id,
            })),
            BoxCommand::Setup(setup) => Input::Setup(setup),
            BoxCommand::Steer(steer) => Input::Steer(steer),
            BoxCommand::Answer(answer) => {
                answers.deliver(answer);
                continue;
            }
            BoxCommand::Cancel(turn_id) => {
                cancels.cancel(turn_id);
                continue;
            }
            BoxCommand::HandOver(reply) => {
                let _ = lifecycle.send(Input::HandOver(reply));
                continue;
            }
            BoxCommand::Settled(reply) => {
                let _ = lifecycle.send(Input::Settled(reply));
                continue;
            }
            BoxCommand::Abandon(reply, abandoned) => {
                let _ = lifecycle.send(Input::Abandon(reply, abandoned));
                continue;
            }
            BoxCommand::SnapshotAccepted(snapshot_id) => Input::SnapshotAccepted(snapshot_id),
            BoxCommand::SnapshotFailed(snapshot_id) => Input::SnapshotFailed(snapshot_id),
            BoxCommand::SnapshotNotStored(snapshot_id) => Input::SnapshotNotStored(snapshot_id),
            BoxCommand::AnswersLost => Input::AnswersLost,
            BoxCommand::Welcomed(protocol, holds) => Input::Welcomed(protocol, holds),
            BoxCommand::RetiredStored(session_id, box_id) => Input::RetiredStored(session_id, box_id),
        };
        if lifecycle.send(input).is_err() {
            eprintln!("tumpel-supervisor: the box runner stopped; restart the supervisor");
            return;
        }
    }
}

struct Boxes {
    pool: TapPool,
    store: HttpStore,
    received: UnboundedReceiver<BoxCommand>,
    out: Out,
    telemetry: Telemetry,
    taken: Option<Startup>,
    standing: PathBuf,
    line: Line,
    echo: bool,
}

type Launched = (Usage, BoxRunner, UnboundedSender<Input>);

async fn launch(runtime: &SupervisorRuntime, boxes: Boxes) -> Result<Launched, Failure> {
    if boxes.echo {
        return start_boxes(Echo::new(PathBuf::from(&*runtime.data_dir)), runtime, boxes);
    }
    guest_drive::write(Path::new(&*runtime.image_cache_dir))
        .await
        .map_err(|error| fail(SupervisorFailure::GuestDriveUnwritable, error))?;
    start_boxes(Firecracker::new(runtime), runtime, boxes)
}

fn start_boxes<V: Vmm<Machine: Machine<Guest: Sync> + Sync>>(
    vmm: V,
    runtime: &SupervisorRuntime,
    boxes_to_run: Boxes,
) -> Result<Launched, Failure> {
    let Boxes {
        pool,
        store,
        received,
        out,
        telemetry,
        taken,
        standing,
        line,
        echo,
    } = boxes_to_run;
    let unreadable = |error: anyhow::Error| fail(SupervisorFailure::UsageUnreadable, format!("{error:#}"));
    usage::prepare_data_dir(Path::new(&*runtime.data_dir)).map_err(unreadable)?;
    let settings = Settings {
        budgets: Budgets::from(&runtime.budgets),
        layer_cache_mib: runtime.layer_cache_mib,
    };
    let box_capacity = pool.capacity();
    let mut lifecycle = Lifecycle::new(vmm, store, settings, pool, out, standing, line);
    lifecycle
        .start(taken)
        .map_err(|error| fail(SupervisorFailure::NotEnrolled, error))?;
    let usage = Usage {
        box_capacity,
        warm: lifecycle.warm(),
        running: lifecycle.boxes(),
        sessions: lifecycle.sessions(),
        claude_setups: lifecycle.claude_setups(),
        turns: lifecycle.turns(),
        deteriorated: lifecycle.deteriorated(),
        kvm_refused: lifecycle.kvm_refused(),
        holdings: lifecycle.holdings(),
        guests: lifecycle.guests(),
        staging: lifecycle.staging(),
        data_dir: PathBuf::from(&*runtime.data_dir),
        telemetry,
        orders: lifecycle.orders(),
        echo,
    };
    let answers = lifecycle.answers();
    let cancels = lifecycle.cancels();
    let (to_lifecycle, from_boxes) = unbounded_channel();
    let runner = tokio::spawn(lifecycle.run(from_boxes));
    tokio::spawn(boxes(
        Path::new(&*runtime.data_dir).join(crate::persona_files::DIR),
        answers,
        cancels,
        received,
        to_lifecycle.clone(),
    ));
    Ok((usage, runner, to_lifecycle))
}

async fn readings(proc_dir: &Path, data_dir: &Path, lifecycle: &UnboundedSender<Input>) -> Result<(), Failure> {
    let unreadable = |error: anyhow::Error| fail(SupervisorFailure::UsageUnreadable, format!("{error:#}"));
    let mut ticks = tokio::time::interval(SAMPLE);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut last = ticks.tick().await;
    let mut swapped = swapped_in_pages(proc_dir).map_err(unreadable)?;
    loop {
        let at = ticks.tick().await;
        let now = swapped_in_pages(proc_dir).map_err(unreadable)?;
        let milliseconds = u64::try_from(at.duration_since(last).as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        let rate = now.saturating_sub(swapped).saturating_mul(1000) / milliseconds;
        let reading = Reading::read(proc_dir, data_dir, at, rate).map_err(unreadable)?;
        (last, swapped) = (at, now);
        if lifecycle.send(Input::Reading(reading)).is_err() {
            return Ok(());
        }
    }
}

fn boxes_stopped(ended: Result<Result<(), String>, JoinError>) -> Failure {
    let detail = match ended {
        Ok(Ok(())) => "it took no more commands".to_string(),
        Ok(Err(error)) => error,
        Err(error) => error.to_string(),
    };
    fail(
        SupervisorFailure::ChannelStateLost,
        format!(
            "the box runner stopped: {detail}; systemd restarts the supervisor, which takes the running boxes over"
        ),
    )
}

async fn hand_over(
    commands: &UnboundedSender<BoxCommand>,
    updates: &Updates,
    serving: Pin<&mut Fuse<impl Future<Output = Result<Stopped, Failure>>>>,
    mut exit: Result<Stopped, Failure>,
) -> (Result<Stopped, Failure>, bool) {
    updates.updater.close();
    let (reply, mut answer) = oneshot::channel();
    let _ = commands.send(BoxCommand::HandOver(reply));
    let ended = serving.is_terminated();
    let served = async move {
        if ended {
            None
        } else {
            Some(serving.await)
        }
    };
    let ready = tokio::select! {
        biased;
        ready = &mut answer => ready,
        served = served => {
            if let Some(served) = served {
                if !keeps_boxes(&served) {
                    return (served, false);
                }
                if let Err(failure) = served {
                    exit = Err(failure);
                }
            }
            let _ = commands.send(BoxCommand::AnswersLost);
            answer.await
        }
    };
    match ready {
        Ok(()) => (exit, true),
        Err(_) => (
            Err(fail(
                SupervisorFailure::ChannelStateLost,
                "the box runner stopped before it handed its boxes over",
            )),
            false,
        ),
    }
}

async fn settle_boxes(commands: &UnboundedSender<BoxCommand>) -> Result<SupervisorHandover, Failure> {
    let not_settled = || {
        fail(
            SupervisorFailure::ChannelStateLost,
            "the box runner stopped before it confirmed the handover; restart the supervisor",
        )
    };
    let (reply, settled) = oneshot::channel();
    commands.send(BoxCommand::Settled(reply)).map_err(|_| not_settled())?;
    settled.await.map_err(|_| not_settled())
}

async fn publish_handover(
    commands: &UnboundedSender<BoxCommand>,
    channel: &mut Channel,
    from_box: &mut UnboundedReceiver<Outgoing>,
    lifecycle: &UnboundedSender<Input>,
    layout: &Layout,
    out: &Out,
) -> Result<(), Failure> {
    let handover = settle_boxes(commands).await?;
    store_unsent(channel, from_box, lifecycle)?;
    channel.save().map_err(|error| store_lost(&error))?;
    if let Err(error) = dir::write_json(&layout.handover(), &handover) {
        for turn_id in handed_turns(&handover) {
            turn_failed(
                out,
                &turn_id,
                TurnFailureReason::HarnessExited,
                format!(
                    "the box of turn {} could not be handed to the next supervisor: {error:#}; send the turn again",
                    *turn_id
                ),
            );
        }
        return Err(fail(
            SupervisorFailure::ChannelStateLost,
            format!("{error:#}; the next start takes the running boxes over from the record of running boxes"),
        ));
    }
    eprintln!(
        "tumpel-supervisor: stopped and left {} boxes running; the next start of the unit takes them over",
        handover.boxes.len()
    );
    Ok(())
}

fn keeps_boxes(exit: &Result<Stopped, Failure>) -> bool {
    match exit {
        Ok(Stopped::Revoked) => false,
        Ok(_) => true,
        Err(failure) => restarts(&failure.kind),
    }
}

fn restarts(kind: &SupervisorFailure) -> bool {
    !matches!(kind, SupervisorFailure::NotEnrolled | SupervisorFailure::HostRevoked)
}

pub(crate) fn stop_refused<V: Vmm>(vmm: &V) -> Result<(), String> {
    let unstopped = vmm.end_unclaimed(&[])?;
    if unstopped.is_empty() {
        return vmm.remove_leftovers(&[], &[]);
    }
    Err(unstopped
        .into_iter()
        .map(|failed| failed.detail)
        .collect::<Vec<_>>()
        .join("; "))
}

fn stop_if_refused(failure: RunFailure) -> RunFailure {
    if !matches!(failure, RunFailure::Refused(_)) {
        return failure;
    }
    let Ok(runtime) = load_runtime(&dir::supervisor_dir()) else {
        return failure;
    };
    if let Err(error) = stop_refused(&Firecracker::new(&runtime)) {
        eprintln!("tumpel-supervisor: {error}; stop the tumpel-box scopes by hand");
    }
    failure
}

fn abandoned() -> Abandoned {
    Abandoned {
        reason: TurnFailureReason::HarnessExited,
        cause: "this supervisor binary stopped before it reached the control plane".to_string(),
    }
}

async fn abandon(commands: &UnboundedSender<BoxCommand>, abandoned: Abandoned) {
    let (reply, answer) = oneshot::channel();
    if commands.send(BoxCommand::Abandon(reply, abandoned)).is_ok() {
        let _ = answer.await;
    }
}

fn handed_turns(handover: &SupervisorHandover) -> Vec<EntityId> {
    handover
        .boxes
        .iter()
        .filter_map(|handed| match &handed.state {
            SupervisorHandoverBoxState::Turn(turn) => Some(turn.turn_id.clone()),
            SupervisorHandoverBoxState::Warm(_) => None,
            SupervisorHandoverBoxState::Unrecognised(_) => {
                tumpel_channel::update_required();
                None
            }
        })
        .collect()
}

fn running_turns(startup: &Startup) -> Vec<(EntityId, EntityId)> {
    let boxes = startup.handover.boxes.iter();
    boxes
        .filter_map(|handed| match &handed.state {
            SupervisorHandoverBoxState::Turn(turn) => Some((turn.turn_id.clone(), handed.session_id.clone())),
            _ => None,
        })
        .collect()
}

fn named_turns(text: &str) -> Vec<EntityId> {
    let Ok(value) = serde_json::from_str::<serde_json::Value>(text) else {
        return Vec::new();
    };
    value["boxes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|handed| handed["state"]["turnId"].as_str())
        .filter_map(|turn_id| EntityId::try_from(turn_id.to_string()).ok())
        .collect()
}

fn handover_lost(layout: &Layout, out: &Out, cause: &str, turns: &[EntityId]) {
    eprintln!(
        "tumpel-supervisor: HandoverLost: {cause}; this supervisor fails the {} turns it names and starts without the handed boxes",
        turns.len()
    );
    for turn_id in turns {
        turn_failed(
            out,
            turn_id,
            TurnFailureReason::HarnessExited,
            format!(
                "the handover of the box of turn {} to this supervisor binary was lost: {cause}; send the turn again",
                **turn_id
            ),
        );
    }
    if let Err(error) = update::forget_handover(layout) {
        eprintln!("tumpel-supervisor: {error}; delete it by hand");
    }
}

fn read_handover(layout: &Layout, out: &Out, handed: bool) -> Option<SupervisorHandover> {
    let path = layout.handover();
    let text = match std::fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
        Err(error) => {
            handover_lost(layout, out, &format!("reading {} failed: {error}", path.display()), &[]);
            return None;
        }
    };
    match serde_json::from_str::<SupervisorHandover>(&text) {
        Ok(handover) if handed => Some(handover),
        Ok(handover) => {
            handover_lost(
                layout,
                out,
                "this supervisor started without the boxes' descriptors, so it cannot reach the boxes",
                &handed_turns(&handover),
            );
            None
        }
        Err(error) => {
            handover_lost(
                layout,
                out,
                &format!("{} is no SupervisorHandover: {error}", path.display()),
                &named_turns(&text),
            );
            None
        }
    }
}

fn store_lost(error: &ChannelError) -> Failure {
    fail(SupervisorFailure::ChannelStateLost, error.to_string())
}

fn socket_url(endpoint: &str, host_id: &str, socket: &str) -> Result<String, Failure> {
    let base = if let Some(rest) = endpoint.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = endpoint.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        return Err(fail(
            SupervisorFailure::NotEnrolled,
            format!("the endpoint {endpoint} is neither http nor https; enrol again with a valid --endpoint"),
        ));
    };
    Ok(format!("{base}/v1/hosts/{host_id}/{socket}"))
}

pub(crate) fn load_runtime(dir: &Path) -> Result<SupervisorRuntime, Failure> {
    let path = dir.join(RUNTIME_FILE);
    let unreadable = |error: anyhow::Error| fail(SupervisorFailure::NotEnrolled, format!("{error:#}"));
    dir::read_json::<serde_json::Value>(&path, "JSON")
        .map_err(unreadable)?
        .ok_or_else(|| {
            fail(
                SupervisorFailure::NotEnrolled,
                format!(
                    "{} is missing; write it per SupervisorRuntime in typespec/lib/supervisor.tsp, or enrol again to get the defaults",
                    path.display()
                ),
            )
        })
        .and_then(|current| dir::runtime_with_defaults(&path, &current).map_err(unreadable))
}

fn absent(path: &Path) -> Result<bool, Failure> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(false),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(fail(
            SupervisorFailure::NotEnrolled,
            format!("reading {}: {error}", path.display()),
        )),
    }
}

pub(crate) fn load(dir: &Path) -> Result<(SupervisorConfig, Ed25519KeyPair, SupervisorChannelState), RunFailure> {
    let unreadable = |error: anyhow::Error| fail(SupervisorFailure::NotEnrolled, format!("{error:#}"));
    let dangling = |path: &Path| {
        format!(
            "{} exists but its target cannot be read; restore the file it points to or enrol again",
            path.display()
        )
    };
    let config_path = dir.join(CONFIG_FILE);
    let Some(config) = dir::read_json::<SupervisorConfig>(&config_path, "SupervisorConfig").map_err(unreadable)? else {
        if !absent(&config_path)? {
            return Err(RunFailure::Supervisor(fail(
                SupervisorFailure::NotEnrolled,
                dangling(&config_path),
            )));
        }
        return Err(RunFailure::Refused(fail(
            SupervisorFailure::NotEnrolled,
            format!(
                "{} holds no enrolment; enrol with tumpel-supervisor enrol",
                dir.display()
            ),
        )));
    };
    let key_path = dir.join(KEY_FILE);
    let Some(key) = dir::read_json::<SupervisorHostKey>(&key_path, "SupervisorHostKey").map_err(unreadable)? else {
        if !absent(&key_path)? {
            return Err(RunFailure::Supervisor(fail(
                SupervisorFailure::HostRevoked,
                dangling(&key_path),
            )));
        }
        return Err(RunFailure::Refused(fail(
            SupervisorFailure::HostRevoked,
            format!(
                "{} has no host key, so host {} was revoked or its key deleted; mint a token and enrol again",
                key_path.display(),
                *config.host_id
            ),
        )));
    };
    let state: SupervisorChannelState = dir::read_json(&dir.join(CHANNEL_FILE), "SupervisorChannelState")
        .map_err(unreadable)?
        .ok_or_else(|| {
            fail(
                SupervisorFailure::ChannelStateLost,
                format!(
                    "{} is missing, so frames the control plane has not acked are lost; delete {} and enrol this host again",
                    dir.join(CHANNEL_FILE).display(),
                    dir.display()
                ),
            )
        })?;
    let pkcs8 = STANDARD.decode(key.private_key.as_bytes()).map_err(|error| {
        fail(
            SupervisorFailure::NotEnrolled,
            format!("{KEY_FILE} privateKey is not base64: {error}"),
        )
    })?;
    let pair = Ed25519KeyPair::from_pkcs8(&pkcs8).map_err(|_| {
        fail(
            SupervisorFailure::NotEnrolled,
            format!("{KEY_FILE} privateKey is not an Ed25519 PKCS#8 document; enrol again"),
        )
    })?;
    Ok((config, pair, state))
}

pub(crate) struct Started {
    pub(crate) config: SupervisorConfig,
    pair: Ed25519KeyPair,
    state: SupervisorChannelState,
    pub(crate) runtime: SupervisorRuntime,
    pub(crate) url: String,
    layout: Layout,
    pub(crate) running: Sha256Digest,
    version: ChannelSupervisorUpdateStepReleaseVersion,
    source: HttpSource,
    box_size: Size,
    store: HttpStore,
}

pub(crate) fn start() -> Result<Started, RunFailure> {
    let unusable = |detail: String| fail(SupervisorFailure::NotEnrolled, detail);
    let dir = dir::supervisor_dir();
    let binary = std::env::current_exe()
        .map_err(|error| unusable(format!("finding this supervisor's own binary failed: {error}")))?;
    let running = update::binary_sha256(&binary).map_err(unusable)?;
    let version = env!("TUMPEL_RELEASE_VERSION")
        .parse()
        .map_err(|error| unusable(format!("the supervisor version does not fit the contract: {error}")))?;
    let layout = Layout::new(binary, dir.clone(), dir::supervisor_unit_path());
    let (config, pair, state) = load(&dir)?;
    let runtime = load_runtime(&dir)?;
    let url = socket_url(&config.endpoint, &config.host_id, "channel")?;
    let source = HttpSource::new(&config.endpoint).map_err(unusable)?;
    let box_size = Size {
        memory_mib: mib(runtime.memory_mib.into()).ok_or_else(|| {
            unusable(format!(
                "memoryMib {} in runtime.json is not a positive number of MiB; set it to {}",
                runtime.memory_mib,
                BoxMemoryLimit::DEFAULT_MIB
            ))
        })?,
        disk_mib: mib(BoxDiskLimit::DEFAULT_MIB).ok_or_else(|| {
            unusable(format!(
                "the protocol's default box disk of {} MiB is not a positive size",
                BoxDiskLimit::DEFAULT_MIB
            ))
        })?,
    };
    let store = HttpStore::new().map_err(unusable)?;
    Ok(Started {
        config,
        pair,
        state,
        runtime,
        url,
        layout,
        running,
        version,
        source,
        box_size,
        store,
    })
}

pub(crate) fn read_standing(path: &Path) -> Option<SupervisorHandover> {
    dir::read_json(path, "SupervisorHandover").unwrap_or_else(|error| {
        eprintln!("tumpel-supervisor: {error:#}; the boxes it names are stopped");
        Some(SupervisorHandover {
            boxes: Vec::new(),
            handed_at: chrono::Utc::now().fixed_offset(),
        })
    })
}

fn taken(
    layout: &Layout,
    out: &Out,
    handed: bool,
    mut received: BTreeMap<String, OwnedFd>,
) -> Result<Option<Startup>, Failure> {
    let standing = read_standing(&layout.boxes());
    let taken = match read_handover(layout, out, handed || !received.is_empty()) {
        Some(handover) if received.is_empty() => Some(Startup {
            handover,
            standing,
            taken: Taken::Handed,
        }),
        Some(handover) => Some(Startup {
            handover: fd_store::restored(handover, &mut received),
            standing,
            taken: Taken::Handed,
        }),
        None => standing.map(|standing| Startup {
            handover: fd_store::restored(standing, &mut received),
            standing: None,
            taken: Taken::Crashed,
        }),
    };
    if taken.is_some() {
        update::forget_handover(layout).map_err(|error| fail(SupervisorFailure::NotEnrolled, error))?;
    }
    Ok(taken)
}

pub(crate) async fn box_pool(layout: &Layout, box_size: Size, box_capacity: NonZeroU32) -> Result<TapPool, RunFailure> {
    let total_mib = usage::memory_bytes()
        .map_err(|error| fail(SupervisorFailure::UsageUnreadable, format!("{error:#}")))?
        .get()
        / (1024 * 1024);
    let mut pool = TapPool::new(memory_budget_mib(total_mib), box_size);
    pool.limit_devices(box_capacity);
    let cap_mib = memory_cap_mib(total_mib);
    refresh_unit(layout, cap_mib).await.map_err(RunFailure::Startup)?;
    if let Some(slice) = slice_caps(cap_mib).await {
        pool.slice_caps_memory(slice);
    }
    Ok(pool)
}

async fn prepare(echo: bool) -> Result<(Started, TapPool), RunFailure> {
    if !echo {
        let started = start().map_err(stop_if_refused)?;
        started.layout.clear_candidate().map_err(RunFailure::Startup)?;
        let pool = box_pool(&started.layout, started.box_size, started.runtime.box_capacity).await?;
        return Ok((started, pool));
    }
    let unusable = |detail: String| fail(SupervisorFailure::NotEnrolled, detail);
    if std::env::var_os("TUMPEL_SUPERVISOR_DIR").is_none() {
        return Err(unusable(
            "run --echo needs a state directory of its own; set TUMPEL_SUPERVISOR_DIR to the directory you enrolled the echo with".to_string(),
        )
        .into());
    }
    let mut started = start()?;
    let data_dir = dir::supervisor_dir().join("data").display().to_string();
    started.runtime.data_dir = bounded::bounded("the echo's data directory", data_dir).map_err(unusable)?;
    let pool = echo::pool(started.box_size);
    Ok((started, pool))
}

fn open_channel(
    state: SupervisorChannelState,
    pair: Ed25519KeyPair,
    config: &SupervisorConfig,
    dir: &Path,
    running: Vec<(EntityId, EntityId)>,
    unread: &Unread,
) -> Result<Channel, Failure> {
    let mut channel = HostChannel::new(
        state,
        ChannelFile(dir.join(CHANNEL_FILE)),
        HostKey(pair),
        config.host_id.clone(),
        env!("TUMPEL_RELEASE_VERSION").to_string(),
    );
    for (turn_id, session_id) in running {
        channel.belongs(&turn_id, &session_id);
    }
    if matches!(unread, Unread::File(_)) {
        return Ok(channel);
    }
    let waiting = Messages::load(&dir.join(line::FILE)).map_err(|error| store_lost(&error))?;
    if !waiting.is_empty() {
        channel.sign_requests(waiting).map_err(|error| store_lost(&error))?;
    }
    Ok(channel)
}

pub async fn run(
    telemetry: Telemetry,
    handed: bool,
    received: BTreeMap<String, OwnedFd>,
    echo: bool,
) -> Result<Stopped, RunFailure> {
    let mut terminated = signal(SignalKind::terminate()).map_err(|error| {
        fail(
            SupervisorFailure::NotEnrolled,
            format!("listening for SIGTERM failed: {error}"),
        )
    })?;
    let (out, mut from_box) = unbounded_channel();
    let (started, pool) = prepare(echo).await?;
    let line = Line::new(started.layout.boxes().with_file_name(line::FILE));
    let unread = line.load(&out);
    let taken = taken(&started.layout, &out, handed || echo, received)?;
    let running = taken.as_ref().map_or_else(Vec::new, running_turns);
    let dir = dir::supervisor_dir();
    let (commands, received) = unbounded_channel();
    let boxes = Boxes {
        pool,
        store: started.store,
        received,
        out: out.clone(),
        telemetry,
        taken,
        standing: started.layout.boxes(),
        line: line.clone(),
        echo,
    };
    let (usage, mut runner, lifecycle) = launch(&started.runtime, boxes).await?;
    let (url, config) = (started.url, started.config);
    let heartbeat = Duration::from_secs(u64::from(started.runtime.heartbeat_interval_seconds.get()));
    let mut channel = open_channel(started.state, started.pair, &config, &dir, running, &unread)?;
    let mut requests = Requests::new(&config)?;
    store_unsent(&mut channel, &mut from_box, &lifecycle)?;
    if let Err(error) = line.forget(&unread) {
        eprintln!("tumpel-supervisor: {error}; the next start reports the unreadable turns again");
    }
    let (restart, mut restarted) = unbounded_channel();
    let updates = Updates {
        updater: Arc::new(Updater::new(
            started.source,
            started.layout.clone(),
            Limits::HOST,
            started.running,
            started.version,
            usage.running.clone(),
            out.clone(),
        )),
        restart,
        echo,
    };
    if echo {
        updates.updater.close();
    }
    let mut serving = Box::pin(
        serve(
            &mut channel,
            &url,
            heartbeat,
            &usage,
            &commands,
            &mut from_box,
            &config,
            &dir,
            &updates,
            Some(&mut requests),
        )
        .fuse(),
    );
    let exit = tokio::select! {
        served = &mut serving => served,
        Err(failure) = readings(Path::new(PROC), Path::new(&*started.runtime.data_dir), &lifecycle), if !echo => Err(failure),
        Some(()) = restarted.recv() => Ok(Stopped::Updated),
        Some(()) = terminated.recv() => Ok(Stopped::Terminated),
        ended = &mut runner => Err(boxes_stopped(ended)),
    };
    let (mut exit, ready) = if keeps_boxes(&exit) && !runner.is_finished() {
        hand_over(&commands, &updates, serving.as_mut(), exit).await
    } else {
        (exit, false)
    };
    drop(serving);
    if ready {
        let layout = &started.layout;
        let published = publish_handover(&commands, &mut channel, &mut from_box, &lifecycle, layout, &out);
        if let Err(failure) = published.await {
            exit = Err(failure);
        }
    }
    abandon_unkept(&commands, &exit).await;
    let exit = if echo {
        exit
    } else {
        stop_unkept(exit, &started.runtime)
    };
    store_unsent(&mut channel, &mut from_box, &lifecycle)?;
    exit.map_err(Into::into)
}

async fn abandon_unkept(commands: &UnboundedSender<BoxCommand>, exit: &Result<Stopped, Failure>) {
    if exit.is_err() || matches!(exit, Ok(Stopped::Revoked)) {
        abandon(commands, abandoned()).await;
    }
}

fn stop_unkept(exit: Result<Stopped, Failure>, runtime: &SupervisorRuntime) -> Result<Stopped, Failure> {
    if keeps_boxes(&exit) {
        return exit;
    }
    let Err(error) = stop_refused(&Firecracker::new(runtime)) else {
        return exit;
    };
    if matches!(exit, Ok(Stopped::Revoked)) {
        return Err(fail(
            SupervisorFailure::HostRevoked,
            format!("{error}; the tumpel-box scopes of the revoked host are still running"),
        ));
    }
    eprintln!("tumpel-supervisor: {error}; stop the tumpel-box scopes by hand");
    exit
}

fn store_unsent(
    channel: &mut Channel,
    from_box: &mut UnboundedReceiver<Outgoing>,
    lifecycle: &UnboundedSender<Input>,
) -> Result<(), Failure> {
    while let Ok(outgoing) = from_box.try_recv() {
        if let Some((session_id, box_id)) = save(channel, outgoing, &mut Outbox::default())? {
            let _ = lifecycle.send(Input::RetiredStored(session_id, box_id));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn serve(
    channel: &mut Channel,
    url: &str,
    heartbeat: Duration,
    usage: &Usage,
    commands: &UnboundedSender<BoxCommand>,
    from_box: &mut UnboundedReceiver<Outgoing>,
    config: &SupervisorConfig,
    dir: &Path,
    updates: &Updates,
    mut requests: Option<&mut Requests>,
) -> Result<Stopped, Failure> {
    let mut backoff = Backoff::default();
    let mut limit = RateLimit::default();
    loop {
        let signed = match requests.as_deref_mut() {
            Some(requests) => {
                requests
                    .session(channel, heartbeat, usage, commands, from_box, updates, dir)
                    .await?
            }
            None => None,
        };
        let ended = match signed {
            Some(ended) => ended,
            None => session(channel, url, heartbeat, usage, commands, from_box, updates, &mut limit).await?,
        };
        let wait = match next(channel, &mut backoff, url, ended, jitter()) {
            Next::Revoked(reason) => {
                let key = dir.join(KEY_FILE);
                std::fs::remove_file(&key).map_err(|error| {
                    fail(
                        SupervisorFailure::HostRevoked,
                        format!(
                            "host {} was revoked ({reason}) and deleting {} failed: {error}",
                            *config.host_id,
                            key.display()
                        ),
                    )
                })?;
                eprintln!(
                    "host {} was revoked: {reason}; deleted its key and stopped",
                    *config.host_id
                );
                return Ok(Stopped::Revoked);
            }
            Next::Update(reason) => {
                eprintln!("the control plane refused this supervisor's protocol ({reason}); updating now");
                let outcome = updates.updater.now().await;
                match outcome {
                    Outcome::Restart => return Ok(Stopped::Updated),
                    Outcome::Busy => return Err(fail(SupervisorFailure::ProtocolError, reason)),
                    _ => {}
                }
                channel.step_up();
                let wait = backoff.next(false, jitter());
                eprintln!(
                    "the supervisor update ended {outcome:?} and this supervisor's protocol is still refused; reconnecting in {:.1}s",
                    wait.as_secs_f64()
                );
                wait
            }
            Next::Reconnect(wait) => wait,
        };
        let wake = tokio::time::Instant::now() + wait;
        loop {
            tokio::select! {
                () = tokio::time::sleep_until(wake) => break,
                Some(message) = from_box.recv() => {
                    store_frame(channel, message, &mut Outbox::default(), commands)?;
                }
            }
        }
    }
}

enum Next {
    Revoked(String),
    Update(String),
    Reconnect(Duration),
}

fn next<S: Store, K: Signer>(
    channel: &mut HostChannel<S, K>,
    backoff: &mut Backoff,
    url: &str,
    ended: Ended,
    jitter: u16,
) -> Next {
    match ended {
        Ended::Revoked(reason) => Next::Revoked(reason),
        Ended::Refused(reason) => match channel.step_down() {
            Some(version) => {
                eprintln!("the control plane refused this supervisor's newest protocol ({reason}); reconnecting with protocol {version}");
                Next::Reconnect(Duration::ZERO)
            }
            None => Next::Update(reason),
        },
        Ended::Dropped { progressed, reason } => {
            channel.step_up();
            let wait = backoff.next(progressed, jitter);
            eprintln!(
                "channel to {url} dropped: {reason}; reconnecting in {:.1}s",
                wait.as_secs_f64()
            );
            Next::Reconnect(wait)
        }
    }
}

fn dropped(progressed: bool, reason: impl Into<String>) -> Ended {
    Ended::Dropped {
        progressed,
        reason: reason.into(),
    }
}

fn frame_dropped(commands: &UnboundedSender<BoxCommand>, reason: String, key: Option<Key>) -> Result<(), Failure> {
    eprintln!("tumpel-supervisor: {reason}; dropped it");
    if key.is_some_and(|key| commands.send(BoxCommand::Answer(Answer::Refused(key, reason))).is_err()) {
        return Err(fail(
            SupervisorFailure::ProtocolError,
            "the box task stopped; restart the supervisor",
        ));
    }
    Ok(())
}

fn closed(
    channel: &mut Channel,
    commands: &UnboundedSender<BoxCommand>,
    frame: Option<&CloseFrame>,
) -> Result<Ended, Failure> {
    if let Some(frame) = frame.filter(|frame| u16::from(frame.code) == ChannelCloseCode::STORE_FAILED) {
        if let Event::FrameRefused { reason, key, .. } = channel
            .store_failed(&frame.reason)
            .map_err(|error| store_lost(&error))?
        {
            frame_dropped(commands, reason, key)?;
            accepted(channel, commands)?;
        }
    }
    closed_by_peer(frame, channel.progressed())
}

fn closed_by_peer(frame: Option<&CloseFrame>, progressed: bool) -> Result<Ended, Failure> {
    let Some(frame) = frame else {
        return Ok(dropped(progressed, "the control plane closed the connection"));
    };
    let reason = frame.reason.to_string();
    match u16::from(frame.code) {
        ChannelCloseCode::BAD_SIGNATURE => Err(fail(SupervisorFailure::ProtocolError, reason)),
        ChannelCloseCode::UNSUPPORTED_VERSION => Ok(Ended::Refused(reason)),
        ChannelCloseCode::REVOKED => Ok(Ended::Revoked(reason)),
        code => Ok(dropped(progressed, format!("closed with {code}: {reason}"))),
    }
}

fn box_command(message: ChannelControlMessage, channel: &mut Channel) -> Result<Option<BoxCommand>, String> {
    Ok(Some(match message {
        ChannelControlMessage::Unrecognised(_) => {
            tumpel_channel::update_required();
            return Ok(None);
        }
        ChannelControlMessage::TurnOffer(offer) => {
            channel.belongs(&offer.turn_id, &offer.session_id);
            BoxCommand::Turn(turn(offer)?)
        }
        ChannelControlMessage::TurnGo(ChannelTurnGo {
            offer, joined_turn_ids, ..
        }) => {
            channel.belongs(&offer.turn_id, &offer.session_id);
            BoxCommand::Go(turn(offer)?, joined_turn_ids)
        }
        ChannelControlMessage::TurnNotWanted(not_wanted) => BoxCommand::NotWanted(not_wanted.turn_ids),
        ChannelControlMessage::SnapshotRequest(request) => {
            channel.belongs(&request.snapshot_id, &request.session_id);
            let answered = channel.answered(&request.snapshot_id);
            BoxCommand::Snapshot(SnapshotOrder::new(request, answered))
        }
        ChannelControlMessage::BoxTeardown(teardown) => BoxCommand::Teardown(teardown),
        ChannelControlMessage::BoxDiscard(discard) => BoxCommand::Discard(discard),
        ChannelControlMessage::BoxSuspend(suspend) => BoxCommand::Suspend(suspend),
        ChannelControlMessage::SnapshotNotStored(not_stored) => BoxCommand::SnapshotNotStored(not_stored.snapshot_id),
        ChannelControlMessage::RestoreDownloads(downloads) => BoxCommand::Answer(Answer::Downloads(downloads)),
        ChannelControlMessage::TurnWithdrawn(withdrawn) => BoxCommand::Answer(Answer::Withdrawn(withdrawn)),
        ChannelControlMessage::TurnClaimed(claimed) => BoxCommand::Answer(Answer::Claimed(claimed)),
        ChannelControlMessage::TurnCancel(cancel) => BoxCommand::Cancel(cancel.turn_id),
        ChannelControlMessage::ClaudeSetupBoxOffer(offer) => BoxCommand::Setup(setup_order(offer)?),
        ChannelControlMessage::ClaudeSetupBoxCode(code) => BoxCommand::Setup(SetupCommand::Code {
            claude_setup_id: code.claude_setup_id,
            code: code.code,
            mint_budget_seconds: code.mint_budget_seconds,
        }),
        ChannelControlMessage::ClaudeSetupBoxDiscard(discard) => BoxCommand::Setup(SetupCommand::Discard {
            claude_setup_id: discard.claude_setup_id,
        }),
    }))
}

fn pack_answer(answer: v56::ChannelControlMessage) -> Option<BoxCommand> {
    Some(BoxCommand::Answer(match answer {
        v56::ChannelControlMessage::SnapshotChunkCheckHeld(held) => Answer::ChunkCheckHeld(held),
        v56::ChannelControlMessage::SnapshotIndexUpload(upload) => Answer::IndexUpload(upload),
        v56::ChannelControlMessage::SnapshotPackUploads(uploads) => Answer::PackUploads(uploads),
        v56::ChannelControlMessage::SnapshotChunksHeld(held) => {
            eprintln!(
                "tumpel-supervisor: the answer to SnapshotChunks part {} of snapshot {} arrived with nothing waiting for it; dropped it",
                held.part, *held.snapshot_id
            );
            return None;
        }
        _ => {
            tumpel_channel::update_required();
            return None;
        }
    }))
}

fn accepted(channel: &mut Channel, commands: &UnboundedSender<BoxCommand>) -> Result<(), Failure> {
    let accepted = channel.take_accepted().into_iter().map(BoxCommand::SnapshotAccepted);
    let failed = channel.take_failed().into_iter().map(BoxCommand::SnapshotFailed);
    for command in accepted.chain(failed) {
        commands.send(command).map_err(|_| {
            fail(
                SupervisorFailure::ChannelStateLost,
                "the box runner stopped before it took an accepted or failed snapshot; systemd restarts the supervisor, which takes the running boxes over",
            )
        })?;
    }
    Ok(())
}

fn rate_limited(
    limit: &mut RateLimit,
    url: &str,
    reason: &str,
    frames_per_minute: u32,
    retry_after: chrono::DateTime<chrono::Utc>,
) {
    if let RateBackoff::Until(until) = limit.limited(chrono::Utc::now(), retry_after, frames_per_minute, jitter()) {
        eprintln!(
            "tumpel-supervisor: RateLimited: {url} refused a frame: {reason}; this host reports RateLimited and holds its frames until {}, then sends them again",
            until.to_rfc3339()
        );
    }
}

async fn send(
    sink: &mut (impl Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin),
    message: Message,
) -> Result<(), String> {
    match tokio::time::timeout(HEARTBEAT_DEADLINE, sink.send(message)).await {
        Ok(sent) => sent.map_err(|error| format!("sending failed: {error}")),
        Err(_) => Err(format!("sending timed out after {}s", HEARTBEAT_DEADLINE.as_secs())),
    }
}

async fn dial(request: impl IntoClientRequest + Unpin) -> Result<WebSocketStream<MaybeTlsStream<TcpStream>>, String> {
    match tokio::time::timeout(CONNECT_DEADLINE, tokio_tungstenite::connect_async(request)).await {
        Ok(Ok((stream, _))) => Ok(stream),
        Ok(Err(error)) => Err(format!("dialing failed: {error}")),
        Err(_) => Err(format!("connect timed out after {}s", CONNECT_DEADLINE.as_secs())),
    }
}

#[allow(clippy::too_many_arguments)]
async fn session(
    channel: &mut Channel,
    url: &str,
    heartbeat: Duration,
    usage: &Usage,
    commands: &UnboundedSender<BoxCommand>,
    from_box: &mut UnboundedReceiver<Outgoing>,
    updates: &Updates,
    limit: &mut RateLimit,
) -> Result<Ended, Failure> {
    let stream = match dial(url).await {
        Ok(stream) => stream,
        Err(reason) => return Ok(dropped(false, reason)),
    };
    let (mut sink, mut source) = stream.split();
    channel.connect();
    let mut outbox = Outbox::default();
    let mut last_received = Instant::now();
    let mut last_beat = Instant::now();
    let mut tick = tokio::time::interval(TICK);
    loop {
        let ended = tokio::select! {
            message = source.next() => match message {
                None => Some(Ok(dropped(channel.progressed(), "the connection ended"))),
                Some(Err(error)) => Some(Ok(dropped(channel.progressed(), error.to_string()))),
                Some(Ok(Message::Close(frame))) => Some(closed(channel, commands, frame.as_ref())),
                Some(Ok(Message::Text(text))) => {
                    last_received = Instant::now();
                    let received = channel.receive(text.as_str());
                    match accepted(channel, commands) {
                        Err(failure) => Some(Err(failure)),
                        Ok(()) => match received {
                            Ok(Event::Challenged(nonce)) => hello(channel, &nonce, usage, from_box, &mut outbox, commands).err().map(Err),
                            Ok(Event::Welcomed(holds)) => {
                                eprintln!("connected to {url}");
                                last_beat = Instant::now();
                                commands.send(BoxCommand::Welcomed(channel.version(), holds))
                                    .inspect(|()| updates.welcomed())
                                    .err().map(|_| Err(fail(SupervisorFailure::ProtocolError, "the box task stopped; restart the supervisor")))
                            }
                            Ok(Event::Message(message)) => match box_command(*message, channel) {
                                Ok(Some(command)) => commands.send(command).err().map(|_| Err(fail(SupervisorFailure::ProtocolError, "the box task stopped; restart the supervisor"))),
                                Ok(None) => None,
                                Err(error) => Some(Err(fail(SupervisorFailure::ProtocolError, error))),
                            },
                            Ok(Event::TurnSteer(steer)) => commands.send(BoxCommand::Steer(steer)).err().map(|_| Err(fail(SupervisorFailure::ProtocolError, "the box task stopped; restart the supervisor"))),
                            Ok(Event::Order(order)) => carry_out(channel, *order, usage, from_box, &mut outbox, commands).err().map(Err),
                            Ok(Event::PackAnswer(answer)) => pack_answer(*answer).and_then(|command| commands.send(command).err().map(|_| Err(fail(SupervisorFailure::ProtocolError, "the box task stopped; restart the supervisor")))),
                            Ok(Event::FrameRefused { seq: _, reason, key }) => {
                                match frame_dropped(commands, reason, key) {
                                    Err(failure) => Some(Err(failure)),
                                    Ok(()) => channel.transmit_due(Instant::now(), &mut outbox).err().map(|error| Err(store_lost(&error))),
                                }
                            }
                            Ok(Event::FrameRateLimited { seq: _, reason, frames_per_minute, retry_after }) => {
                                rate_limited(limit, url, &reason, frames_per_minute, retry_after);
                                None
                            }
                            Ok(Event::ReleasePublished) => {
                                updates.announced();
                                None
                            }
                            Ok(Event::None | Event::Heartbeat) => None,
                            Err(ChannelError::Protocol(reason)) => {
                                let close = CloseFrame { code: CloseCode::from(ChannelCloseCode::PROTOCOL_ERROR), reason: reason.chars().take(120).collect::<String>().into() };
                                let _ = send(&mut sink, Message::Close(Some(close))).await;
                                Some(Ok(dropped(channel.progressed(), reason)))
                            }
                            Err(error) => Some(Err(fail(SupervisorFailure::ChannelStateLost, error.to_string()))),
                        },
                    }
                }
                Some(Ok(_)) => None,
            },
            Some(message) = from_box.recv() => store_frame(channel, message, &mut outbox, commands).err().map(Err),
            _ = tick.tick() => {
                let now = chrono::Utc::now();
                if last_received.elapsed() >= HEARTBEAT_DEADLINE {
                    Some(Ok(dropped(channel.progressed(), format!("nothing arrived for {} seconds", HEARTBEAT_DEADLINE.as_secs()))))
                } else if let Some(turn_id) = channel.unanswered() {
                    Some(Ok(dropped(channel.progressed(), format!("the control plane did not answer whether turn {} may run, {UNANSWERED_QUESTIONS} times", **turn_id))))
                } else if channel.phase() == Phase::Open && last_beat.elapsed() >= heartbeat {
                    last_beat = Instant::now();
                    beat(channel, usage, from_box, limit.health(now), &mut outbox, commands).err().map(Err)
                } else if channel.phase() == Phase::Open && channel.withholding() && !limit.paused(now) {
                    channel.release(limit.release_budget(TICK), &mut outbox).err().map(|error| Err(store_lost(&error)))
                } else {
                    channel.transmit_due(Instant::now(), &mut outbox).err().map(|error| Err(store_lost(&error)))
                }
            }
        };
        if let Some(ended) = ended.or_else(|| accepted(channel, commands).err().map(Err)) {
            channel.disconnect();
            return ended;
        }
        for text in outbox.0.drain(..) {
            if let Err(reason) = send(&mut sink, Message::Text(text.into())).await {
                channel.disconnect();
                return Ok(dropped(channel.progressed(), reason));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tracing_subscriber::layer::SubscriberExt;
    use tumpel_protocol::types::ChannelProtocol;

    mod scenarios;
    mod signed;

    struct Wired {
        release_lookup: std::net::TcpListener,
        channel: Channel,
        usage: Usage,
        config: SupervisorConfig,
        updates: Updates,
        layout: Layout,
        dir: PathBuf,
    }

    fn host(name: &str) -> Wired {
        let release_lookup = std::net::TcpListener::bind("127.0.0.1:0").expect("a release lookup that never answers");
        let port = release_lookup.local_addr().expect("address").port();
        let dir = std::env::temp_dir().join(format!("tumpel-run-{name}-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("the state directory is created");
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).expect("a host key");
        let key = HostKey(Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).expect("the host key parses"));
        let config: SupervisorConfig = serde_json::from_value(serde_json::json!({
            "endpoint": format!("http://127.0.0.1:{port}"),
            "hostId": "host-1",
            "tenantId": "tenant-1"
        }))
        .expect("the config parses");
        let channel = HostChannel::new(
            tumpel_channel::empty_state(),
            ChannelFile(dir.join(CHANNEL_FILE)),
            key,
            config.host_id.clone(),
            "0.1.0".to_string(),
        );
        let usage = Usage {
            box_capacity: NonZeroU32::MIN,
            warm: watch::channel(0).1,
            running: watch::channel(1).1,
            sessions: watch::channel(Vec::new()).1,
            claude_setups: watch::channel(Vec::new()).1,
            turns: watch::channel(Vec::new()).1,
            deteriorated: watch::channel(false).1,
            kvm_refused: watch::channel(None).1,
            holdings: watch::channel(Held::default()).1,
            guests: watch::channel(Vec::new()).1,
            staging: Tally::default(),
            data_dir: dir.clone(),
            telemetry: Telemetry::new(16),
            orders: crate::line::tests::orders(&dir),
            echo: false,
        };
        let layout = Layout::new(dir.join("tumpel-supervisor"), dir.clone(), dir.join("unit"));
        let updater = Updater::new(
            HttpSource::new(&config.endpoint).expect("the update source"),
            layout.clone(),
            Limits::HOST,
            "a".repeat(64).try_into().expect("a digest"),
            env!("TUMPEL_RELEASE_VERSION").parse().expect("the version"),
            watch::channel(1).1,
            unbounded_channel().0,
        );
        assert!(updater.first_online());
        Wired {
            release_lookup,
            channel,
            usage,
            config,
            updates: Updates {
                updater: Arc::new(updater),
                restart: unbounded_channel().0,
                echo: false,
            },
            layout,
            dir,
        }
    }

    async fn greeted(listener: &tokio::net::TcpListener) -> tokio_tungstenite::WebSocketStream<tokio::net::TcpStream> {
        let (stream, _) = listener.accept().await.expect("connection");
        let mut socket = tokio_tungstenite::accept_async(stream).await.expect("websocket");
        let challenge = serde_json::json!({"type": "Challenge", "nonce": "n".repeat(43)});
        socket
            .send(Message::text(challenge.to_string()))
            .await
            .expect("challenge");
        socket.next().await.expect("hello").expect("hello");
        socket
    }

    fn frame(seq: i64, message: &serde_json::Value) -> Message {
        Message::text(serde_json::json!({"type": "Frame", "seq": seq, "ack": 0, "message": message}).to_string())
    }

    fn quota_offer(image_digest: &str) -> serde_json::Value {
        let expires_at = (chrono::Utc::now() + chrono::Duration::minutes(5)).to_rfc3339();
        json!({
            "type": "TurnOffer", "turnId": "turn-1", "sessionId": "session-1", "boxId": "box-1",
            "harness": "ClaudeCode", "harnessVersion": "1", "model": "claude-test", "prompt": "hello",
            "repository": "https://git.example.test/repo.git",
            "credential": {
                "credentialHandoverId": "handover-a", "secretSetId": "set-a",
                "expiresAt": expires_at, "variables": [], "connectors": []
            },
            "image": {
                "kind": "Full", "imageDigest": image_digest, "kernelDigest": "b".repeat(64),
                "manifestDigest": "d".repeat(64), "imageUrl": "https://r2.example.test/image",
                "kernelUrl": "https://r2.example.test/kernel", "manifestUrl": "https://r2.example.test/manifest",
                "downloadExpiresAt": expires_at, "fetchSeconds": 5
            },
            "gitAuthorName": "Tumpel Agent", "gitAuthorEmail": "agent@tumpel.invalid",
            "boxRetention": "Auto", "lastLineSeq": 0, "turnSeconds": 30, "idleSeconds": 900,
            "snapshots": [], "personaFiles": [], "tools": [],
            "personaId": "persona-1", "personaName": "Builder"
        })
    }

    #[tokio::test]
    async fn a_replayed_offer_cannot_change_the_secret_set_on_the_running_turns_guest_metrics() {
        let mut host = host("quota-offer");
        let telemetry = host.usage.telemetry.clone();
        let _guard = tracing::subscriber::set_default(
            tracing_subscriber::registry().with(crate::telemetry::TelemetryLayer(telemetry.clone())),
        );
        let image_digest = "a".repeat(64);
        let (out, mut from_box) = unbounded_channel();
        let lifecycle = crate::lifecycle::tests::quota_lifecycle(&host.dir, &image_digest, out);
        let (commands, from_channel) = unbounded_channel();
        let (inputs, from_commands) = unbounded_channel();
        let router = tokio::spawn(boxes(
            host.dir.join("persona-files"),
            lifecycle.answers(),
            lifecycle.cancels(),
            from_channel,
            inputs,
        ));
        let boxes = tokio::spawn(lifecycle.run(from_commands));

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let url = format!("ws://{}", listener.local_addr().expect("address"));
        let control_plane = async {
            let mut socket = greeted(&listener).await;
            socket
                .send(Message::text(
                    json!({
                        "type": "Welcome", "hostId": "host-1", "protocolVersion": 55
                    })
                    .to_string(),
                ))
                .await
                .expect("welcome");
            let mut offer = quota_offer(&image_digest);
            socket.send(frame(1, &offer)).await.expect("the first offer");
            offer["credential"]["credentialHandoverId"] = json!("handover-b");
            offer["credential"]["secretSetId"] = json!("set-b");
            socket.send(frame(1, &offer)).await.expect("the replayed offer");
            let mut claimed = false;
            loop {
                let message = socket.next().await.expect("the host stays connected").expect("a frame");
                let wire: serde_json::Value =
                    serde_json::from_str(message.to_text().expect("a text frame")).expect("a JSON frame");
                match wire["message"]["type"].as_str() {
                    Some("TurnClaim") => {
                        assert!(!claimed);
                        assert_eq!(wire["message"]["turnId"], "turn-1");
                        socket
                            .send(frame(2, &json!({"type": "TurnClaimed", "turnId": "turn-1"})))
                            .await
                            .expect("the claim is accepted");
                        claimed = true;
                    }
                    Some("TurnComplete") => {
                        assert_eq!(wire["message"]["turnId"], "turn-1");
                        break;
                    }
                    Some("TurnFailed") => panic!("the offered turn failed"),
                    _ => {}
                }
            }
            assert!(claimed);
            socket.close(None).await.expect("close");
        };
        let mut limit = RateLimit::default();
        let serving = Box::pin(session(
            &mut host.channel,
            &url,
            Duration::from_secs(30),
            &host.usage,
            &commands,
            &mut from_box,
            &host.updates,
            &mut limit,
        ));
        let (connection, ()) =
            tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serving, control_plane) })
                .await
                .expect("the turn completes");
        assert!(matches!(connection, Ok(Ended::Dropped { progressed: true, .. })));
        drop(commands);
        router.await.expect("the router stops");
        boxes.await.expect("the lifecycle stops").expect("the lifecycle runs");

        let batch = telemetry.heartbeat_batch();
        assert_guest_metrics_carry_the_offered_model(&batch);
    }

    fn assert_guest_metrics_carry_the_offered_model(batch: &tumpel_protocol::types::MetricBatch) {
        for point in &batch.turns {
            assert_eq!(point.dimensions["model"].as_str(), "claude-test");
        }
        for metric in ["claude.quota.used", "turn.tokens", "turn.cost"] {
            let point = batch.turns.iter().find(|p| p.metric.as_str() == metric).expect(metric);
            assert_eq!(point.turn_id.as_str(), "turn-1");
            assert_eq!(point.dimensions["secretSetId"].as_str(), "set-a");
        }
        let end = batch
            .turns
            .iter()
            .find(|p| p.metric.as_str() == "turn.end")
            .expect("turn.end");
        assert!(!end.dimensions.contains_key("secretSetId"));
    }

    #[test]
    fn a_heartbeat_reports_the_guest_protocol_of_an_older_guest_beside_a_protocol_20_guest() {
        let mut host = host("guest-protocol");
        let guest = |session: &str, protocol: u32| BoxGuest {
            session_id: session.try_into().expect("a session id"),
            box_id: format!("box-{session}").as_str().try_into().expect("a box id"),
            protocol: NonZeroU32::new(protocol).expect("a protocol"),
        };
        host.usage.guests = watch::channel(vec![guest("session-1", 19), guest("session-2", 20)]).1;
        let (commands, _boxes) = unbounded_channel();
        let mut outbox = Outbox(Vec::new());

        beat(
            &mut host.channel,
            &host.usage,
            &mut unbounded_channel().1,
            HostReportedHealth::Healthy,
            &mut outbox,
            &commands,
        )
        .expect("the heartbeat is sent");

        let [sent] = outbox.0.as_slice() else {
            panic!("one heartbeat: {:?}", outbox.0);
        };
        let heartbeat: serde_json::Value = serde_json::from_str(sent).expect("a JSON heartbeat");
        assert_eq!(heartbeat["type"], "Heartbeat");
        let mut protocols: Vec<_> = heartbeat["telemetry"]["samples"]
            .as_array()
            .expect("samples")
            .iter()
            .filter(|point| point["metric"] == "box.guest.protocol")
            .map(|point| {
                (
                    point["dimensions"]["sessionId"].clone(),
                    point["dimensions"]["boxId"].clone(),
                    point["value"].clone(),
                )
            })
            .collect();
        protocols.sort_by_key(|(session, _, _)| session.to_string());
        assert_eq!(
            protocols,
            [
                (json!("session-1"), json!("box-session-1"), json!(19.0)),
                (json!("session-2"), json!("box-session-2"), json!(20.0)),
            ]
        );
    }

    #[tokio::test]
    async fn a_refused_index_ask_returns_to_its_snapshot_and_fails_nothing() {
        let mut host = host("index-refused");
        let (out, mut from_box) = unbounded_channel();
        let (commands, mut boxes) = unbounded_channel();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let url = format!("ws://{}", listener.local_addr().expect("address"));
        let control_plane = async {
            let mut socket = greeted(&listener).await;
            socket
                .send(Message::text(
                    json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": 55}).to_string(),
                ))
                .await
                .expect("welcome");
            out.send(Outgoing::from(
                serde_json::from_value::<ChannelHostMessage>(json!({
                    "type": "SnapshotIndexAsk", "snapshotId": "snapshot-1", "sizeBytes": 60, "digest": "a".repeat(64)
                }))
                .expect("an index ask"),
            ))
            .expect("the channel reads the box's messages");
            let seq = loop {
                let message = socket.next().await.expect("the host stays connected").expect("a frame");
                let wire: serde_json::Value =
                    serde_json::from_str(message.to_text().expect("a text frame")).expect("a JSON frame");
                if wire["message"]["type"] == "SnapshotIndexAsk" {
                    break wire["seq"].clone();
                }
            };
            socket
                .send(Message::text(
                    json!({"type": "FrameRefused", "seq": seq, "reason": "message.type: Invalid option"}).to_string(),
                ))
                .await
                .expect("the refusal");
            let refused = loop {
                match boxes.recv().await.expect("the refusal reaches the box") {
                    BoxCommand::Answer(Answer::Refused(key, _)) => break key,
                    BoxCommand::Welcomed(..) => {}
                    _ => panic!("only the refusal reaches the box"),
                }
            };
            socket.close(None).await.expect("close");
            while let Some(Ok(message)) = socket.next().await {
                assert!(
                    !message.to_text().is_ok_and(|text| text.contains("Failed")),
                    "{message}"
                );
            }
            refused
        };
        let mut limit = RateLimit::default();
        let serving = Box::pin(session(
            &mut host.channel,
            &url,
            Duration::from_secs(30),
            &host.usage,
            &commands,
            &mut from_box,
            &host.updates,
            &mut limit,
        ));
        let (_, refused) =
            tokio::time::timeout(Duration::from_secs(10), async { tokio::join!(serving, control_plane) })
                .await
                .expect("the refusal is answered");
        assert_eq!(
            refused,
            tumpel_channel::Key::index(&"snapshot-1".try_into().expect("snapshot id"))
        );
        let saved = std::fs::read_to_string(host.dir.join(CHANNEL_FILE)).expect("channel.json");
        assert!(!saved.contains("SnapshotIndexAsk"), "{saved}");
        assert!(!saved.contains("Failed"), "{saved}");
        assert!(boxes.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_settling_handover_keeps_answering_and_beating_until_the_boxes_are_handed_over() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let address = listener.local_addr().expect("address");
        let mut host = host("live-settle");
        let url = format!("ws://{address}");
        let (commands, mut boxes) = unbounded_channel();
        let (_out, mut from_box) = unbounded_channel();
        let (settling, settle_started) = oneshot::channel();
        let (beat, beaten) = oneshot::channel();
        let (welcomed, welcome) = oneshot::channel();
        let control_plane = async {
            let mut socket = greeted(&listener).await;
            let welcome = serde_json::json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": 55});
            socket.send(Message::text(welcome.to_string())).await.expect("welcome");
            settle_started.await.expect("the settle starts");
            let packs = serde_json::json!({"type": "SnapshotPackUploads", "snapshotId": "snapshot-1", "part": 1, "uploadExpiresAt": "2026-12-04T12:00:00Z", "uploads": []});
            socket.send(frame(1, &packs)).await.expect("pack uploads");
            let downloads = serde_json::json!({"type": "RestoreDownloads", "turnId": "turn-1", "part": 1, "downloadExpiresAt": "2026-12-04T12:00:00Z", "packs": []});
            socket.send(frame(2, &downloads)).await.expect("restore downloads");
            loop {
                let message = socket.next().await.expect("the host stays connected").expect("a frame");
                if message
                    .to_text()
                    .is_ok_and(|text| text.contains(r#""type":"Heartbeat""#))
                {
                    break;
                }
            }
            beat.send(()).expect("the box runner waits for the heartbeat");
            socket
        };
        let box_runner = async {
            let Some(BoxCommand::Welcomed(..)) = boxes.recv().await else {
                panic!("the welcome comes first");
            };
            welcomed.send(()).expect("the settle waits for the welcome");
            let Some(BoxCommand::HandOver(reply)) = boxes.recv().await else {
                panic!("the handover comes next");
            };
            settling.send(()).expect("the control plane waits for the settle");
            let mut answered = Vec::new();
            while answered.len() < 2 {
                match boxes.recv().await.expect("an answer") {
                    BoxCommand::Answer(Answer::PackUploads(uploads)) => answered.push(uploads.snapshot_id.to_string()),
                    BoxCommand::Answer(Answer::Downloads(downloads)) => answered.push(downloads.turn_id.to_string()),
                    _ => panic!("only answers arrive during the settle"),
                }
            }
            beaten.await.expect("a heartbeat goes out during the settle");
            reply.send(()).expect("the settle waits for the handover");
            answered
        };
        let Wired {
            release_lookup: _,
            channel,
            usage,
            config,
            updates,
            layout,
            dir,
        } = &mut host;
        let mut serving = Box::pin(
            serve(
                channel,
                &url,
                Duration::from_secs(1),
                usage,
                &commands,
                &mut from_box,
                config,
                dir,
                updates,
                None,
            )
            .fuse(),
        );
        let settle = async {
            tokio::select! {
                _ = &mut serving => panic!("serving ended before the settle"),
                _ = welcome => {}
            }
            hand_over(&commands, updates, serving.as_mut(), Ok(Stopped::Updated)).await
        };
        let (settled, answered, _socket) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(settle, box_runner, control_plane)
        })
        .await
        .expect("the settle ends");
        let (settled, ready) = settled;
        assert!(matches!(settled, Ok(Stopped::Updated)));
        assert_eq!(answered, ["snapshot-1", "turn-1"]);
        assert!(ready);
        assert!(
            !layout.handover().exists(),
            "the run writes the handover only after it saves the queue"
        );
    }

    #[tokio::test]
    async fn a_host_started_without_kvm_access_reports_itself_deteriorated() {
        let mut lifecycle = crate::lifecycle::tests::host_without_kvm("run-without-kvm");
        let mut host = host("without-kvm");
        host.usage.kvm_refused = lifecycle.kvm_refused.clone();
        let (commands, _boxes) = unbounded_channel();
        let (listener, url) = listening().await;
        let store = lifecycle.store.clone();
        let control_plane = async {
            let mut peer = Peer::welcome(&listener, store, None).await;
            loop {
                let message = peer
                    .socket
                    .next()
                    .await
                    .expect("the host stays connected")
                    .expect("a frame");
                let wire: serde_json::Value =
                    serde_json::from_str(message.to_text().expect("a text frame")).expect("a JSON frame");
                if wire["type"] == "Heartbeat" {
                    return wire;
                }
            }
        };
        let mut limit = RateLimit::default();
        let serving = session(
            &mut host.channel,
            &url,
            Duration::from_millis(10),
            &host.usage,
            &commands,
            &mut lifecycle.received,
            &host.updates,
            &mut limit,
        );
        let heartbeat = tokio::select! {
            _ = serving => panic!("the session ended before its heartbeat"),
            heartbeat = control_plane => heartbeat,
        };
        assert_eq!(heartbeat["health"], "Deteriorated");
        assert_eq!(heartbeat["healthDetail"], "cannot open /dev/kvm");
    }

    #[tokio::test(start_paused = true)]
    async fn a_send_the_control_plane_never_reads_drops_the_connection_and_keeps_every_line() {
        const BATCHES: usize = 32;
        let mut host = host("send-timeout");
        let (commands, _boxes) = unbounded_channel();
        let (out, mut from_box) = unbounded_channel();
        let line = "x".repeat(200_000);
        for batch in 0..BATCHES {
            let lines = json!({"type": "TurnLines", "turnId": "turn-1", "firstLineSeq": batch + 1, "lines": [line]});
            let message = ChannelHostMessage::TurnLines(serde_json::from_value(lines).expect("turn lines"));
            assert!(out.send(Outgoing { message, saved: None }).is_ok());
        }
        let socket = tokio::net::TcpSocket::new_v4().expect("a socket");
        socket.set_recv_buffer_size(4096).expect("a small receive buffer");
        socket
            .bind("127.0.0.1:0".parse().expect("a loopback address"))
            .expect("the socket binds");
        let listener = socket.listen(1).expect("listener");
        let url = format!("ws://{}", listener.local_addr().expect("address"));
        let control_plane = async {
            let mut socket = greeted(&listener).await;
            let welcome = json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": 55});
            socket.send(Message::text(welcome.to_string())).await.expect("welcome");
            std::future::pending::<()>().await;
            drop(socket);
        };
        let mut limit = RateLimit::default();
        let serving = Box::pin(session(
            &mut host.channel,
            &url,
            Duration::from_secs(30),
            &host.usage,
            &commands,
            &mut from_box,
            &host.updates,
            &mut limit,
        ));
        let ended = tokio::select! {
            ended = serving => ended,
            () = control_plane => panic!("the control plane never ends"),
        };
        let Ok(Ended::Dropped { reason, .. }) = ended else {
            panic!("the connection drops");
        };
        assert_eq!(reason, "sending timed out after 30s");
        assert_eq!(host.channel.state().unacked.len(), BATCHES);
    }

    #[tokio::test]
    async fn the_first_heartbeat_after_a_welcome_with_holds_names_the_turn_handed_over_mid_flight() {
        use crate::lifecycle::tests::{Boot, Harness};
        let mut old = crate::lifecycle::tests::host("run-welcome-holds", 1, Harness::Gated, Boot::Works);
        old.turn_seconds = NonZeroU32::new(30).expect("thirty seconds");
        old.turn("turn-1", "session-1", "one\ntwo", Vec::new());
        old.settle_until("line 1 one").await;
        let handover = old.ask_handover().await.expect("the boxes are handed over");
        let mut new = old.successor_welcomed(&handover, None);
        let line_gate = new.line_gate();
        let mut host = host("welcome-holds");
        host.usage.turns = new.turns.clone();
        host.usage.sessions = new.sessions.clone();
        let (commands, from_run) = unbounded_channel();
        tokio::spawn(boxes(
            host.dir.clone(),
            new.answers.clone(),
            new.cancels.clone(),
            from_run,
            new.commands.clone(),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let url = format!("ws://{}", listener.local_addr().expect("address"));
        let control_plane = async {
            let mut socket = greeted(&listener).await;
            let welcome = json!({
                "type": "Welcome", "hostId": "host-1", "protocolVersion": 47,
                "holds": [
                    {"sessionId": "session-1", "boxId": "box-session-1", "boxRetention": "Warm", "idleSeconds": 600,
                     "snapshotCurrent": true, "turn": {"turnId": "turn-1", "deadline": "2026-12-06T05:00:00Z", "cancelPending": false}},
                    {"sessionId": "session-2", "boxId": "box-absent", "boxRetention": "Warm", "idleSeconds": 600, "snapshotCurrent": true}
                ]
            });
            socket.send(Message::text(welcome.to_string())).await.expect("welcome");
            let mut heartbeat = None;
            let mut sent = Vec::new();
            loop {
                let message = socket.next().await.expect("the host stays connected").expect("a frame");
                let wire: serde_json::Value =
                    serde_json::from_str(message.to_text().expect("a text frame")).expect("a JSON frame");
                if wire["type"] == "Heartbeat" && heartbeat.is_none() {
                    heartbeat = Some(wire);
                    line_gate.add_permits(1);
                    continue;
                }
                let message = &wire["message"];
                match message["type"].as_str() {
                    Some("BoxGone") => sent.push(format!("box gone {} {}", message["sessionId"], message["boxId"])),
                    Some("TurnLines") => {
                        sent.push(format!("lines from {}: {}", message["firstLineSeq"], message["lines"]));
                    }
                    Some("TurnComplete") => return (heartbeat, sent),
                    _ => {}
                }
            }
        };
        let Wired {
            channel,
            usage,
            config,
            updates,
            dir,
            ..
        } = &mut host;
        let serving = serve(
            channel,
            &url,
            Duration::from_millis(10),
            usage,
            &commands,
            &mut new.received,
            config,
            dir,
            updates,
            None,
        );
        let (heartbeat, sent) = tokio::select! {
            _ = serving => panic!("serving ended before the turn completed"),
            seen = control_plane => seen,
        };
        let heartbeat = heartbeat.expect("a heartbeat before the turn completed");
        assert_eq!(heartbeat["heldTurnIds"], json!(["turn-1"]));
        assert_eq!(heartbeat["heldSessionIds"], json!(["session-1"]));
        assert_eq!(
            sent,
            [r#"box gone "session-2" "box-absent""#, r#"lines from 2: ["two"]"#]
        );
    }

    #[tokio::test]
    async fn a_steer_lost_in_a_handover_reaches_the_guest_when_the_control_plane_sends_it_again_after_welcome() {
        use crate::lifecycle::tests::{Boot, Harness};
        let mut old = crate::lifecycle::tests::host("run-steer-again", 1, Harness::HangsCloning, Boot::Works);
        old.turn_seconds = NonZeroU32::new(30).expect("thirty seconds");
        let guest = old.guest();
        old.turn("turn-1", "session-1", "one", Vec::new());
        assert_eq!(guest.received(1).await, ["start turn-1"]);
        old.steer("turn-1", "steer-1");
        let handover = old.ask_handover().await.expect("the boxes are handed over");
        let mut new = old.successor_welcomed(&handover, None);
        let mut host = host("steer-again");
        let (commands, from_run) = unbounded_channel();
        tokio::spawn(boxes(
            host.dir.clone(),
            new.answers.clone(),
            new.cancels.clone(),
            from_run,
            new.commands.clone(),
        ));
        let (listener, url) = listening().await;
        let control_plane = async {
            let mut socket = greeted(&listener).await;
            let welcome = json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": 63});
            socket.send(Message::text(welcome.to_string())).await.expect("welcome");
            guest.sends(json!({"type": "TurnRepositoryReady", "turnId": "turn-1"}));
            guest.sends(json!({"type": "TurnLine", "turnId": "turn-1", "lineSeq": 1, "text": "working"}));
            let mut sent = Vec::new();
            loop {
                let message = socket.next().await.expect("the host stays connected").expect("a frame");
                let wire: serde_json::Value =
                    serde_json::from_str(message.to_text().expect("a text frame")).expect("a JSON frame");
                let Some(kind) = wire["message"]["type"].as_str().filter(|kind| kind.starts_with("Turn")) else {
                    continue;
                };
                sent.push(kind.to_string());
                if matches!(kind, "TurnComplete" | "TurnFailed") {
                    return sent;
                }
                if kind == "TurnLines" {
                    assert_eq!(guest.received(1).await, ["start turn-1"]);
                    let steer =
                        json!({"type": "TurnSteer", "turnId": "turn-1", "steerId": "steer-1", "prompt": "use pnpm"});
                    socket.send(Message::text(steer.to_string())).await.expect("steer");
                    assert_eq!(guest.received(2).await, ["start turn-1", "steer steer-1"]);
                    guest.sends(json!({"type": "TurnSteerDelivered", "turnId": "turn-1", "steerId": "steer-1"}));
                    guest.sends(
                        json!({"type": "TurnEnd", "turnId": "turn-1", "reason": "Completed", "lastLineSeq": 1, "detail": ""}),
                    );
                }
            }
        };
        let serving = serve(
            &mut host.channel,
            &url,
            Duration::from_secs(1),
            &host.usage,
            &commands,
            &mut new.received,
            &host.config,
            &host.dir,
            &host.updates,
            None,
        );
        let sent = tokio::select! {
            _ = serving => panic!("serving ended before the turn completed"),
            sent = control_plane => sent,
        };
        assert_eq!(
            sent,
            ["TurnRepositoryReady", "TurnLines", "TurnSteerDelivered", "TurnComplete"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_handover_after_serving_ended_settles_a_box_whose_snapshot_answer_is_lost() {
        use crate::lifecycle::tests::{Boot, Harness};
        let mut lifecycle = crate::lifecycle::tests::host("run-answers-lost", 1, Harness::Echo, Boot::Works);
        lifecycle.accepting.store(false, std::sync::atomic::Ordering::SeqCst);
        lifecycle.turn("turn-1", "session-1", "one", Vec::new());
        lifecycle.settle_until("complete 1").await;
        lifecycle.snapshot("session-1");
        lifecycle.settle_until("snapshot done").await;
        let host = host("answers-lost");
        let (commands, from_run) = unbounded_channel();
        tokio::spawn(boxes(
            host.dir.clone(),
            lifecycle.answers.clone(),
            lifecycle.cancels.clone(),
            from_run,
            lifecycle.commands.clone(),
        ));
        let mut serving = Box::pin(async { Err(fail(SupervisorFailure::ProtocolError, "the socket closed")) }.fuse());
        let exit = (&mut serving).await;
        let (settled, ready) = hand_over(&commands, &host.updates, serving.as_mut(), exit).await;
        assert!(matches!(
            settled,
            Err(Failure {
                kind: SupervisorFailure::ProtocolError,
                ..
            })
        ));
        assert!(ready);
        let handover = settle_boxes(&commands)
            .await
            .unwrap_or_else(|failure| panic!("{}", failure.detail));
        assert!(handover.boxes[0].dirty, "no accepted snapshot holds the turn");
    }

    #[tokio::test(start_paused = true)]
    async fn a_pressure_file_that_goes_missing_ends_the_run_unreadable_and_hands_the_boxes_over() {
        use crate::lifecycle::tests::{Boot, Harness};
        let mut lifecycle = crate::lifecycle::tests::host("run-unreadable", 1, Harness::Echo, Boot::Works);
        lifecycle.turn("turn-1", "session-1", "one", Vec::new());
        lifecycle.settle_until("complete 1").await;
        let host = host("unreadable");
        let proc_dir = host.dir.join("proc");
        std::fs::create_dir_all(proc_dir.join("pressure")).expect("a proc directory");
        std::fs::write(
            proc_dir.join("meminfo"),
            "MemTotal:       10240000 kB\nMemAvailable:    5120000 kB\n",
        )
        .expect("meminfo");
        std::fs::write(proc_dir.join("vmstat"), "pswpin 0\n").expect("vmstat");
        std::fs::write(
            proc_dir.join("pressure/memory"),
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
        )
        .expect("pressure");
        let (commands, from_run) = unbounded_channel();
        tokio::spawn(boxes(
            host.dir.clone(),
            lifecycle.answers.clone(),
            lifecycle.cancels.clone(),
            from_run,
            lifecycle.commands.clone(),
        ));
        let removed = async {
            tokio::time::sleep(Duration::from_millis(2500)).await;
            std::fs::remove_file(proc_dir.join("pressure/memory")).expect("the pressure file is removed");
        };

        let (sampled, ()) = tokio::join!(readings(&proc_dir, &proc_dir, &lifecycle.commands), removed);

        let Err(failure) = sampled else {
            panic!("a missing pressure file ends the readings");
        };
        assert!(failure.detail.contains("pressure/memory"), "{}", failure.detail);
        let mut serving = Box::pin(std::future::pending::<Result<Stopped, Failure>>().fuse());
        let exit = Err(failure);
        assert!(keeps_boxes(&exit));
        let (settled, ready) = hand_over(&commands, &host.updates, serving.as_mut(), exit).await;
        assert!(matches!(
            settled,
            Err(Failure {
                kind: SupervisorFailure::UsageUnreadable,
                ..
            })
        ));
        assert!(ready);
        let handover = settle_boxes(&commands)
            .await
            .unwrap_or_else(|failure| panic!("{}", failure.detail));
        assert_eq!(handover.boxes.len(), 1);
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "the live serve and lifecycle share one handover across every refused protocol"
    )]
    async fn a_protocol_refusal_during_a_settle_fails_the_pending_snapshot_and_hands_over() {
        use crate::lifecycle::tests::{Boot, Harness};
        use tumpel_protocol::types::ChannelProtocol;
        let mut lifecycle = crate::lifecycle::tests::host("run-refused-settle", 1, Harness::Echo, Boot::Works);
        lifecycle.accepting.store(false, std::sync::atomic::Ordering::SeqCst);
        lifecycle.turn("turn-1", "session-1", "one", Vec::new());
        lifecycle.settle_until("complete 1").await;
        lifecycle.snapshot("session-1");
        lifecycle.settle_until("snapshot done").await;
        let (listener, url) = listening().await;
        let mut host = host("refused-settle");
        let (commands, mut accepted) = unbounded_channel();
        let (route, from_run) = unbounded_channel();
        tokio::spawn(boxes(
            host.dir.clone(),
            lifecycle.answers.clone(),
            lifecycle.cancels.clone(),
            from_run,
            lifecycle.commands.clone(),
        ));
        let (settling, settle_started) = oneshot::channel();
        let (welcomed, welcome) = oneshot::channel();
        let refusal = || {
            Message::Close(Some(CloseFrame {
                code: CloseCode::from(ChannelCloseCode::UNSUPPORTED_VERSION),
                reason: "update the supervisor".into(),
            }))
        };
        let control_plane = async {
            let mut socket = greeted(&listener).await;
            let welcome = json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": 55});
            socket.send(Message::text(welcome.to_string())).await.expect("welcome");
            settle_started.await.expect("the settle starts");
            socket.send(refusal()).await.expect("refusal");
            while let Some(Ok(_)) = socket.next().await {}
            for _ in ChannelProtocol::OLDEST..tumpel_channel::FRAMES_VERSION {
                let mut socket = greeted(&listener).await;
                socket.send(refusal()).await.expect("refusal");
                while let Some(Ok(_)) = socket.next().await {}
            }
        };
        let relay = async {
            let mut welcomed = Some(welcomed);
            let mut settling = Some(settling);
            let mut lost = false;
            while let Some(command) = accepted.recv().await {
                match &command {
                    BoxCommand::Welcomed(..) => {
                        if let Some(welcomed) = welcomed.take() {
                            welcomed.send(()).expect("the settle waits for the welcome");
                        }
                    }
                    BoxCommand::HandOver(_) => {
                        if let Some(settling) = settling.take() {
                            settling.send(()).expect("the control plane waits for the settle");
                        }
                    }
                    BoxCommand::AnswersLost => lost = true,
                    _ => {}
                }
                assert!(route.send(command).is_ok());
                if lost {
                    return;
                }
            }
            panic!("serve stopped sending commands before it said the answers are lost");
        };
        let mut serving = Box::pin(
            serve(
                &mut host.channel,
                &url,
                Duration::from_secs(1),
                &host.usage,
                &commands,
                &mut lifecycle.received,
                &host.config,
                &host.dir,
                &host.updates,
                None,
            )
            .fuse(),
        );
        let settle = async {
            tokio::select! {
                _ = &mut serving => panic!("serving ended before the settle"),
                _ = welcome => {}
            }
            hand_over(&commands, &host.updates, serving.as_mut(), Ok(Stopped::Updated)).await
        };
        let ((settled, ready), (), ()) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(settle, relay, control_plane)
        })
        .await
        .expect("the settle ends");
        drop(serving);
        assert!(matches!(
            settled,
            Err(Failure {
                kind: SupervisorFailure::ProtocolError,
                ..
            })
        ));
        assert!(ready);
        let handover = settle_boxes(&route)
            .await
            .unwrap_or_else(|failure| panic!("{}", failure.detail));
        assert!(handover.boxes[0].dirty, "no accepted snapshot holds the turn");
        assert!(!host.layout.handover().exists());
    }

    fn serve_the_running_release(
        listener: &std::net::TcpListener,
    ) -> Result<Arc<std::sync::atomic::AtomicUsize>, Box<dyn std::error::Error>> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let release_lookup = listener.try_clone()?;
        release_lookup.set_nonblocking(true)?;
        let release_lookup = tokio::net::TcpListener::from_std(release_lookup)?;
        let lookups = Arc::new(AtomicUsize::new(0));
        let running = |architecture: &str| json!({"architecture": architecture, "sha256": "a".repeat(64), "downloadUrl": "https://releases.example/supervisor", "supervisorVersion": "0.1.0"});
        let manifest = json!({
            "releaseVersion": "v0.1.0",
            "channelProtocolVersion": tumpel_channel::CHANNEL_VERSION,
            "supervisors": [running("Amd64"), running("Arm64")]
        })
        .to_string();
        let counted = Arc::clone(&lookups);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = release_lookup.accept().await {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    let mut byte = [0; 1];
                    if stream.read(&mut byte).await.unwrap_or(0) == 0 {
                        break;
                    }
                    head.push(byte[0]);
                }
                assert!(
                    head.starts_with(b"GET /v1/releases/current "),
                    "{}",
                    String::from_utf8_lossy(&head)
                );
                counted.fetch_add(1, Ordering::SeqCst);
                let reply = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{manifest}",
                    manifest.len()
                );
                stream.write_all(reply.as_bytes()).await.expect("the manifest is sent");
            }
        });
        Ok(lookups)
    }

    #[tokio::test]
    async fn a_refused_protocol_on_the_current_release_looks_the_release_up_again_on_the_next_refusal(
    ) -> Result<(), Box<dyn std::error::Error>> {
        use std::sync::atomic::Ordering;
        use tumpel_protocol::types::ChannelProtocol;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("ws://{}", listener.local_addr()?);
        let mut host = host("refused-on-current");
        let lookups = serve_the_running_release(&host.release_lookup)?;
        let (commands, _boxes) = unbounded_channel();
        let (_out, mut from_box) = unbounded_channel();
        let cycle = || (ChannelProtocol::OLDEST..=tumpel_channel::FRAMES_VERSION).rev();
        let expected: Vec<(serde_json::Value, usize)> = cycle()
            .map(|version| (json!(version), 0))
            .chain(cycle().map(|version| (json!(version), 1)))
            .chain([(json!(tumpel_channel::FRAMES_VERSION), 2)])
            .collect();
        let control_plane = async {
            let mut offered = Vec::new();
            for _ in 0..expected.len() {
                let (stream, _) = listener.accept().await?;
                let mut socket = tokio_tungstenite::accept_async(stream).await?;
                let challenge = json!({"type": "Challenge", "nonce": "n".repeat(43)});
                socket.send(Message::text(challenge.to_string())).await?;
                let Some(Ok(hello)) = socket.next().await else {
                    return Err("the supervisor sends a Hello".into());
                };
                let hello: serde_json::Value = serde_json::from_str(hello.to_text()?)?;
                offered.push((hello["protocolVersion"].clone(), lookups.load(Ordering::SeqCst)));
                socket
                    .send(Message::Close(Some(CloseFrame {
                        code: CloseCode::from(ChannelCloseCode::UNSUPPORTED_VERSION),
                        reason: "update the supervisor".into(),
                    })))
                    .await?;
                while let Some(Ok(_)) = socket.next().await {}
            }
            Ok::<_, Box<dyn std::error::Error>>(offered)
        };
        let Wired {
            channel,
            usage,
            config,
            updates,
            dir,
            ..
        } = &mut host;
        let serving = Box::pin(serve(
            channel,
            &url,
            Duration::from_secs(1),
            usage,
            &commands,
            &mut from_box,
            config,
            dir,
            updates,
            None,
        ));
        let offered = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::select! {
                _ = serving => Err("serving ended after the refusal instead of reconnecting".into()),
                offered = control_plane => offered,
            }
        })
        .await??;
        assert_eq!(offered, expected);
        Ok(())
    }

    #[test]
    fn a_frame_is_acked_only_once_channel_json_holds_it_and_never_when_the_save_fails() {
        let dir = std::env::temp_dir().join(format!("tumpel-saved-ack-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a state directory");
        let host_channel = |path: PathBuf| {
            let pkcs8 = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).expect("a host key");
            HostChannel::new(
                tumpel_channel::empty_state(),
                ChannelFile(path),
                HostKey(Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).expect("the host key parses")),
                "host-1".try_into().expect("host id"),
                "0.1.0".to_string(),
            )
        };
        let gone = || -> ChannelHostMessage {
            serde_json::from_value(json!({"type": "BoxGone", "sessionId": "session-1", "boxId": "box-1"}))
                .expect("a BoxGone frame")
        };
        let (lifecycle, _inputs) = unbounded_channel();
        let (out, mut from_box) = unbounded_channel();

        let mut channel = host_channel(dir.join(CHANNEL_FILE));
        let (saved, mut acked) = tokio::sync::oneshot::channel();
        out.send(Outgoing {
            message: gone(),
            saved: Some(saved),
        })
        .expect("the frame is queued");
        assert!(acked.try_recv().is_err(), "no ack before the save");
        assert!(
            store_unsent(&mut channel, &mut from_box, &lifecycle).is_ok(),
            "the frame is saved"
        );
        let saved_text = std::fs::read_to_string(dir.join(CHANNEL_FILE)).expect("channel.json");
        assert!(saved_text.contains("box-1"), "{saved_text}");
        assert_eq!(
            acked.try_recv(),
            Ok(()),
            "the ack fires once channel.json holds the frame"
        );

        let blocked = dir.join("a-file");
        std::fs::write(&blocked, "").expect("a file where the state directory goes");
        let mut unsaved = host_channel(blocked.join(CHANNEL_FILE));
        let (saved, mut acked) = tokio::sync::oneshot::channel();
        out.send(Outgoing {
            message: gone(),
            saved: Some(saved),
        })
        .expect("the frame is queued");
        assert!(store_unsent(&mut unsaved, &mut from_box, &lifecycle).is_err());
        assert_eq!(
            acked.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Closed),
            "a frame that was not saved is never acked"
        );
        std::fs::remove_dir_all(&dir).expect("removing the state directory");
    }

    fn setup_offer(id: &str) -> serde_json::Value {
        json!({
            "type": "ClaudeSetupBoxOffer", "claudeSetupId": id, "tenantId": "tenant-1",
            "boxId": format!("box-{id}"), "harnessVersion": "1", "image": quota_offer(&"a".repeat(64))["image"],
            "tokenUrl": format!("https://api.example.test/v1/claude-setups/{id}/token"),
            "tokenCredential": "t".repeat(43), "urlSeconds": 300, "codeSeconds": 600,
            "expiresAt": (chrono::Utc::now() + chrono::Duration::minutes(15)).to_rfc3339()
        })
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "the live serve and lifecycle share one handover across a disk failure"
    )]
    async fn live_settle_saves_a_refusal_after_a_write_failure_and_hands_over_a_late_teardown() {
        use crate::lifecycle::tests::{claim_answer, host_on_socket, Boot, Harness};
        let mut lifecycle = host_on_socket("run-publish-handover", 1, Harness::Echo, Boot::Works);
        lifecycle.turn("turn-1", "session-1", "one", Vec::new());
        lifecycle.settle_until("claim turn-1").await;
        lifecycle
            .answers
            .deliver(claim_answer("turn-1".try_into().expect("turn id")));
        lifecycle.settle_until("complete 1").await;
        let overlay = lifecycle.overlay("session-1");
        std::fs::create_dir_all(overlay.parent().expect("session directory")).expect("session directory");
        std::fs::write(&overlay, "live overlay").expect("the running box has an overlay");

        let mut host = host("publish-handover");
        let (listener, url) = listening().await;
        let (commands, mut accepted) = unbounded_channel();
        let (route, from_run) = unbounded_channel();
        let router = tokio::spawn(boxes(
            host.dir.clone(),
            lifecycle.answers.clone(),
            lifecycle.cancels.clone(),
            from_run,
            lifecycle.commands.clone(),
        ));
        let (captured, capture) = oneshot::channel();
        let (welcomed, welcome) = oneshot::channel();
        let channel_file = host.dir.join(CHANNEL_FILE);
        let blocked = channel_file.with_extension("tmp");
        let peer = async {
            let mut socket = greeted(&listener).await;
            let welcome = json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": 55});
            socket.send(Message::text(welcome.to_string())).await.expect("welcome");
            capture.await.expect("the lifecycle captured the handover");
            let teardown = json!({"type": "BoxTeardown", "sessionId": "session-1", "boxId": "box-session-1"});
            socket.send(frame(1, &teardown)).await.expect("late teardown");
            socket
                .send(frame(2, &setup_offer("setup-1")))
                .await
                .expect("late setup offer");
            socket
                .send(frame(3, &setup_offer("setup-2")))
                .await
                .expect("second late setup offer");
            while socket.next().await.is_some() {}
        };
        let relay = async {
            let welcome = accepted.recv().await.expect("serve sends a welcome");
            assert!(matches!(welcome, BoxCommand::Welcomed(..)));
            assert!(route.send(welcome).is_ok());
            welcomed.send(()).expect("settle waits for welcome");
            let Some(BoxCommand::HandOver(reply)) = accepted.recv().await else {
                panic!("handover follows the welcome");
            };
            let (handover, ready) = oneshot::channel();
            assert!(route.send(BoxCommand::HandOver(handover)).is_ok());
            ready.await.expect("the lifecycle captures the box");
            captured.send(()).expect("the peer waits for capture");
            let teardown = accepted.recv().await.expect("serve accepts the teardown");
            assert!(matches!(teardown, BoxCommand::Teardown(_)));
            let setup = accepted.recv().await.expect("serve accepts the setup offer");
            assert!(matches!(setup, BoxCommand::Setup(_)));
            let queued = accepted.recv().await.expect("serve accepts the second setup offer");
            assert!(matches!(queued, BoxCommand::Setup(_)));
            std::fs::create_dir(&blocked).expect("block the refusal write in serve");
            assert!(route.send(teardown).is_ok());
            assert!(route.send(setup).is_ok());
            assert!(matches!(accepted.recv().await, Some(BoxCommand::AnswersLost)));
            let saved = std::fs::read_to_string(&channel_file).expect("the last successful channel save");
            let saved: SupervisorChannelState = serde_json::from_str(&saved).expect("saved channel state");
            assert_eq!(saved.received.0, 3);
            assert!(saved.unacked.is_empty(), "unexpected saved frames: {:?}", saved.unacked);
            assert!(!host.layout.handover().exists());
            std::fs::remove_dir(&blocked).expect("restore the channel store");
            assert!(route.send(queued).is_ok());
            reply.send(()).expect("the handover is ready");
        };
        let mut serving = Box::pin(
            serve(
                &mut host.channel,
                &url,
                Duration::from_secs(30),
                &host.usage,
                &commands,
                &mut lifecycle.received,
                &host.config,
                &host.dir,
                &host.updates,
                None,
            )
            .fuse(),
        );
        let settle = async {
            tokio::select! {
                _ = &mut serving => panic!("serve ended before welcome"),
                ready = welcome => ready.expect("serve welcomes the lifecycle"),
            }
            hand_over(&commands, &host.updates, serving.as_mut(), Ok(Stopped::Updated)).await
        };
        let ((exit, ready), (), ()) =
            tokio::time::timeout(Duration::from_secs(5), async { tokio::join!(settle, relay, peer) })
                .await
                .expect("the live settle ends");
        assert!(matches!(
            exit,
            Err(Failure {
                kind: SupervisorFailure::ChannelStateLost,
                ..
            })
        ));
        assert!(ready);
        drop(serving);

        let (out, _from_box) = unbounded_channel();
        publish_handover(
            &route,
            &mut host.channel,
            &mut lifecycle.received,
            &lifecycle.commands,
            &host.layout,
            &out,
        )
        .await
        .unwrap_or_else(|failure| panic!("{}", failure.detail));
        let saved: SupervisorChannelState = dir::read_json(&channel_file, "SupervisorChannelState")
            .expect("read channel state")
            .expect("channel state exists");
        assert_eq!(saved.received.0, 3);
        let [failed, queued] = saved.unacked.as_slice() else {
            panic!("expected two setup refusals, saw {:?}", saved.unacked);
        };
        assert_eq!(failed.message["type"], "ClaudeSetupBoxFailed");
        assert_eq!(failed.message["claudeSetupId"], "setup-1");
        assert_eq!(queued.message["type"], "ClaudeSetupBoxFailed");
        assert_eq!(queued.message["claudeSetupId"], "setup-2");
        let written: SupervisorHandover = dir::read_json(&host.layout.handover(), "SupervisorHandover")
            .expect("read handover")
            .expect("handover exists");
        assert!(matches!(
            written.boxes[0].queued.as_slice(),
            [tumpel_protocol::types::SupervisorHandoverCommand::Teardown(_)]
        ));
        assert_eq!(
            std::fs::read_to_string(overlay).expect("the live overlay survives"),
            "live overlay"
        );
        drop(route);
        router.await.expect("the router exits");
    }

    #[tokio::test]
    async fn a_lifecycle_exit_before_settlement_prevents_publication() {
        use crate::lifecycle::tests::{Boot, Harness};
        let mut lifecycle = crate::lifecycle::tests::host("run-lost-settlement", 1, Harness::Echo, Boot::Works);
        let mut host = host("lost-settlement");
        let dir = lifecycle.overlay("session-9");
        let dir = dir.parent().expect("session directory");
        std::fs::create_dir_all(dir.parent().expect("lifecycle directory")).expect("lifecycle directory");
        std::fs::write(dir, "a file where the session directory goes").expect("block directory removal");
        let (commands, from_run) = unbounded_channel();
        let router = tokio::spawn(boxes(
            host.dir.clone(),
            lifecycle.answers.clone(),
            lifecycle.cancels.clone(),
            from_run,
            lifecycle.commands.clone(),
        ));
        let (reply, ready) = oneshot::channel();
        assert!(commands.send(BoxCommand::HandOver(reply)).is_ok());
        ready.await.expect("the boxes are ready");
        let teardown =
            serde_json::from_value(json!({"type": "BoxTeardown", "sessionId": "session-9", "boxId": "box-9"}))
                .expect("a teardown");
        assert!(commands.send(BoxCommand::Teardown(teardown)).is_ok());
        let (out, _from_box) = unbounded_channel();
        let failure = publish_handover(
            &commands,
            &mut host.channel,
            &mut lifecycle.received,
            &lifecycle.commands,
            &host.layout,
            &out,
        )
        .await
        .expect_err("the lifecycle did not acknowledge settlement");
        assert!(matches!(failure.kind, SupervisorFailure::ChannelStateLost));
        assert!(!host.layout.handover().exists());
        assert!(lifecycle
            .runner
            .await
            .expect("the lifecycle exits")
            .expect_err("teardown fails")
            .contains("DiskNotFreed"));
        drop(commands);
        router.await.expect("the router exits");
    }

    #[tokio::test(start_paused = true)]
    async fn a_torn_down_box_keeps_its_record_until_channel_json_holds_its_box_gone() {
        use crate::lifecycle::tests::{Boot, Harness};
        let mut lifecycle = crate::lifecycle::tests::host("run-save-gone", 1, Harness::Echo, Boot::Works);
        lifecycle.turn("turn-1", "session-1", "one", Vec::new());
        lifecycle.settle_until("complete 1").await;
        lifecycle.snapshot("session-1");
        lifecycle.settle_until("snapshot done").await;
        lifecycle.hold_saves();
        lifecycle.teardown("session-1");
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(lifecycle.standing().boxes.len(), 1, "the record waits for the save");

        let mut host = host("save-gone");
        assert!(store_unsent(&mut host.channel, &mut lifecycle.received, &lifecycle.commands).is_ok());
        let saved = std::fs::read_to_string(host.dir.join(CHANNEL_FILE)).expect("channel.json");
        assert!(saved.contains("\"BoxGone\""), "{saved}");
        assert_eq!(
            lifecycle.standing().boxes.len(),
            1,
            "the end frame is on disk before the record goes"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(lifecycle.standing().boxes.is_empty(), "the saved end drops the record");
    }

    #[tokio::test(start_paused = true)]
    async fn a_box_that_dies_at_its_resume_has_turn_failed_then_box_gone_on_disk_before_its_record_goes() {
        use crate::lifecycle::tests::{Boot, Harness};
        let mut lifecycle = crate::lifecycle::tests::host("run-save-resume", 1, Harness::Echo, Boot::DiesAtResume);
        lifecycle.turn("turn-1", "session-1", "one", Vec::new());
        lifecycle.settle_until("complete 1").await;
        lifecycle.hold_saves();
        lifecycle.turn("turn-2", "session-1", "two", Vec::new());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(lifecycle.standing().boxes.len(), 1, "the record waits for the save");

        let mut host = host("save-resume");
        assert!(store_unsent(&mut host.channel, &mut lifecycle.received, &lifecycle.commands).is_ok());
        let saved = std::fs::read_to_string(host.dir.join(CHANNEL_FILE)).expect("channel.json");
        let failed = saved.find("\"TurnFailed\"").expect("TurnFailed is saved");
        let gone = saved.find("\"BoxGone\"").expect("BoxGone is saved");
        assert!(failed < gone, "TurnFailed is saved before BoxGone: {saved}");
        assert_eq!(
            lifecycle.standing().boxes.len(),
            1,
            "both frames are on disk before the record goes"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(lifecycle.standing().boxes.is_empty(), "the saved end drops the record");
    }

    #[tokio::test(start_paused = true)]
    async fn an_offer_that_needs_a_tap_awaiting_its_saved_end_is_refused_before_a_restart_and_can_be_offered_again() {
        use crate::lifecycle::tests::{Boot, Harness};
        let mut lifecycle = crate::lifecycle::tests::host("run-save-admission", 1, Harness::Echo, Boot::Works);
        lifecycle
            .commands
            .send(Input::Welcomed(51, None))
            .expect("the lifecycle welcomes protocol 51");
        lifecycle.turn("turn-1", "session-1", "one", Vec::new());
        lifecycle.settle_until("complete 1").await;
        lifecycle.snapshot("session-1");
        lifecycle.settle_until("snapshot done").await;
        lifecycle.hold_saves();
        lifecycle.turn("turn-2", "session-2", "two", Vec::new());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(lifecycle.standing().boxes.len(), 1, "the record waits for the save");

        let mut host = host("save-admission");
        assert!(store_unsent(&mut host.channel, &mut lifecycle.received, &lifecycle.commands).is_ok());
        let saved = std::fs::read_to_string(host.dir.join(CHANNEL_FILE)).expect("channel.json");
        let gone = saved.find("\"BoxGone\"").expect("BoxGone is saved");
        let failed = saved.find("\"TurnFailed\"").expect("TurnFailed is saved");
        assert!(gone < failed, "BoxGone and the capacity refusal are durable: {saved}");
        assert!(saved.contains("\"PoolExhausted\""), "{saved}");
        assert_eq!(
            lifecycle.standing().boxes.len(),
            1,
            "the end frame is on disk before the record goes"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(lifecycle.standing().boxes.is_empty(), "the saved end drops the record");

        lifecycle.turn("turn-2", "session-2", "two", Vec::new());
        assert_eq!(
            lifecycle.settle_until("complete 1").await,
            ["claim turn-2", "line 1 two", "complete 1"]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_host_stopped_before_its_end_frames_are_saved_reports_the_box_once_after_a_crash_and_never_adopts_it() {
        use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
        tokio::time::timeout(Duration::from_hours(24), async {
            let mut old = host_on_socket("run-crash-window", 1, Harness::Echo, Boot::DiesAtResume);
            let mut host = host("crash-window");
            old.turn("turn-1", "session-1", "one", Vec::new());
            let store = old.store.clone();
            let (listener, url) = listening().await;
            served(&mut host, &mut old, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                let complete = peer.until("TurnComplete").await;
                peer.ack(&complete.last().expect("TurnComplete")["seq"]).await;
                (peer, ())
            })
            .await;

            let channel_file = host.dir.join(CHANNEL_FILE);
            let before = std::fs::read_to_string(&channel_file).expect("channel.json before the end");
            old.turn("turn-2", "session-1", "two", Vec::new());
            let claim = old.received.recv().await.expect("the queued claim");
            assert!(
                matches!(claim.message, ChannelHostMessage::TurnClaim(claim) if claim.turn_id.as_str() == "turn-2")
            );
            let failed = old.received.recv().await.expect("the queued turn failure");
            assert!(
                matches!(failed.message, ChannelHostMessage::TurnFailed(failed) if failed.turn_id.as_str() == "turn-2")
            );
            let gone = old.received.recv().await.expect("the queued box end");
            assert!(
                matches!(&gone.message, ChannelHostMessage::BoxGone(gone) if gone.box_id.as_str() == "box-session-1")
            );
            assert!(gone.saved.is_some(), "the box end waits for its save");
            assert_eq!(std::fs::read_to_string(&channel_file).expect("channel.json"), before);

            old.runner.abort();
            assert!((&mut old.runner).await.expect_err("the old host stops").is_cancelled());
            let standing = old.standing();
            assert_eq!(standing.boxes.len(), 1, "the unsaved end keeps the record");
            let mut new = old.crashed(standing, true);
            drop(old);
            drop(gone);
            restarted(&mut host);

            let store = new.store.clone();
            let (listener, url) = listening().await;
            let read = served(&mut host, &mut new, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                let read = peer.until("BoxGone").await;
                (peer, read)
            })
            .await;
            assert_eq!(kinds(&read), ["TurnFailed", "BoxGone"]);

            let saved = std::fs::read_to_string(&channel_file).expect("channel.json after recovery");
            let state: SupervisorChannelState = serde_json::from_str(&saved).expect("channel.json reads back");
            let frames: Vec<_> = state.unacked.iter().map(|frame| &frame.message).collect();
            let [failed, gone] = frames.as_slice() else {
                panic!("the recovered outbox holds two frames: {frames:?}");
            };
            assert_eq!(
                (&failed["type"], &failed["turnId"]),
                (&json!("TurnFailed"), &json!("turn-2"))
            );
            assert_eq!(
                (&gone["type"], &gone["boxId"]),
                (&json!("BoxGone"), &json!("box-session-1"))
            );
            assert!(
                !new.log().iter().any(|line| line.starts_with("reattach session-1")),
                "the new host never adopts the ended box"
            );
            assert!(
                new.standing().boxes.is_empty(),
                "boxes.json drops the box once its end is saved"
            );
        })
        .await
        .expect("the crash recovery finishes");
    }

    #[tokio::test(start_paused = true)]
    async fn a_box_lost_at_startup_keeps_its_record_until_channel_json_holds_its_box_gone_and_a_duplicate_tap_is_dropped_at_once(
    ) {
        use crate::lifecycle::tests::{Boot, Harness};
        let mut old = crate::lifecycle::tests::host("run-lost-at-start", 2, Harness::Echo, Boot::Works);
        old.turn("turn-1", "session-1", "one", Vec::new());
        old.settle_until("complete 1").await;
        old.turn("turn-2", "session-2", "two", Vec::new());
        old.settle_until("complete 1").await;
        old.runner.abort();
        let mut standing = old.standing();
        old.keep_guest(&mut standing.boxes[0], 40);
        old.lose_recorded_size("session-2");
        let mut duplicate = standing.boxes[0].clone();
        duplicate.session_id = "session-3".try_into().expect("session id");
        duplicate.box_id = "box-session-3".try_into().expect("box id");
        duplicate.state = serde_json::from_value(json!({
            "kind": "Turn",
            "turnId": "turn-3",
            "firstLineMilliseconds": 0,
            "turnMilliseconds": 0,
            "repositoryReady": false,
            "seenLine": false
        }))
        .expect("a running turn");
        standing.boxes.push(duplicate);

        let mut new = old.crashed(standing, false);
        new.hold_saves();
        new.turn("turn-4", "session-4", "four", Vec::new());
        tokio::time::sleep(Duration::from_secs(1)).await;
        let kept: Vec<String> = new
            .standing()
            .boxes
            .iter()
            .map(|record| record.session_id.to_string())
            .collect();
        assert_eq!(
            kept,
            ["session-1", "session-2", "session-4"],
            "the new box does not replace the record waiting for its save"
        );
        let log = new.log();
        assert!(log.contains(&"boot session-4 on tumpel2".to_string()), "{log:?}");
        assert_eq!(
            log.iter().filter(|line| line.starts_with("discard ")).count(),
            1,
            "only the lost box's own process is discarded, never the adopted one the duplicate names"
        );

        let mut host = host("lost-at-start");
        assert!(store_unsent(&mut host.channel, &mut new.received, &new.commands).is_ok());
        let saved = std::fs::read_to_string(host.dir.join(CHANNEL_FILE)).expect("channel.json");
        assert!(saved.contains("box-session-2"), "{saved}");
        let state: SupervisorChannelState = serde_json::from_str(&saved).expect("channel.json reads back");
        let duplicate_frames: Vec<_> = state
            .unacked
            .iter()
            .map(|frame| &frame.message)
            .filter(|frame| frame["turnId"] == "turn-3" || frame["boxId"] == "box-session-3")
            .map(|frame| frame["type"].as_str())
            .collect();
        assert_eq!(duplicate_frames, [Some("TurnFailed"), Some("BoxGone")]);
        assert_eq!(
            new.standing().boxes.len(),
            3,
            "the end is on disk before the record goes"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        let kept: Vec<String> = new
            .standing()
            .boxes
            .iter()
            .map(|record| record.session_id.to_string())
            .collect();
        assert_eq!(
            kept,
            ["session-1", "session-4"],
            "the saved end drops the lost box's record"
        );
    }

    fn restarted(host: &mut Wired) {
        let text = std::fs::read_to_string(host.dir.join(CHANNEL_FILE)).expect("channel.json");
        let saved: SupervisorChannelState = serde_json::from_str(&text).expect("channel.json reads back");
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).expect("a host key");
        host.channel = HostChannel::new(
            saved,
            ChannelFile(host.dir.join(CHANNEL_FILE)),
            HostKey(Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).expect("the host key parses")),
            host.config.host_id.clone(),
            "0.1.0".to_string(),
        );
    }

    struct Peer {
        socket: tokio_tungstenite::WebSocketStream<tokio::net::TcpStream>,
        store: crate::lifecycle::tests::MemoryStore,
        hello: serde_json::Value,
        next: i64,
    }

    impl Peer {
        async fn welcome(
            listener: &tokio::net::TcpListener,
            store: crate::lifecycle::tests::MemoryStore,
            holds: Option<serde_json::Value>,
        ) -> Self {
            Self::welcome_on(55, listener, store, holds).await
        }

        async fn welcome_on(
            protocol: u16,
            listener: &tokio::net::TcpListener,
            store: crate::lifecycle::tests::MemoryStore,
            holds: Option<serde_json::Value>,
        ) -> Self {
            let (stream, _) = listener.accept().await.expect("connection");
            stream.set_nodelay(true).expect("frames leave at once");
            let mut socket = tokio_tungstenite::accept_async(stream).await.expect("websocket");
            let challenge = json!({"type": "Challenge", "nonce": "n".repeat(43)});
            socket
                .send(Message::text(challenge.to_string()))
                .await
                .expect("challenge");
            let hello = socket.next().await.expect("hello").expect("hello");
            let hello: serde_json::Value =
                serde_json::from_str(hello.to_text().expect("a text hello")).expect("a JSON hello");
            let mut welcome = json!({"type": "Welcome", "hostId": "host-1", "protocolVersion": protocol});
            if let Some(holds) = holds {
                welcome["holds"] = holds;
            }
            socket.send(Message::text(welcome.to_string())).await.expect("welcome");
            let next = hello["received"].as_i64().expect("the Hello names received") + 1;
            Self {
                socket,
                store,
                hello,
                next,
            }
        }

        async fn send(&mut self, message: &serde_json::Value) {
            self.socket
                .send(frame(self.next, message))
                .await
                .expect("a control frame");
            self.next += 1;
        }

        async fn order(&mut self, order: &serde_json::Value) -> serde_json::Value {
            let order = json!({"type": "Order", "orderId": "order-1", "order": order});
            self.socket
                .send(Message::text(order.to_string()))
                .await
                .expect("an order");
            let answer = self.socket.next().await.expect("the host stays connected");
            serde_json::from_str(answer.expect("an answer").to_text().expect("a text answer")).expect("a JSON answer")
        }

        async fn ack(&mut self, seq: &serde_json::Value) {
            let ack = json!({"type": "Ack", "seq": seq});
            self.socket.send(Message::text(ack.to_string())).await.expect("the ack");
        }

        fn answer(&self, message: &serde_json::Value) -> Option<serde_json::Value> {
            use crate::exchange::current_id;
            use crate::lifecycle::tests::{check_answer, claim_answer, index_answer, packs_answer, restore_answer};
            let mut index = self.store.2.lock().expect("index");
            let answer = if message["type"] == "RestoreChunks" {
                let chunks = serde_json::from_value(message.clone()).expect("a RestoreChunks ask");
                restore_answer(&self.store, &mut index, chunks)
            } else {
                match serde_json::from_value(message.clone()).expect("a host message") {
                    v56::ChannelHostMessage::SnapshotChunkCheck(check) => check_answer(&index, &check),
                    v56::ChannelHostMessage::SnapshotIndexAsk(ask) => index_answer(&self.store, &index, &ask),
                    v56::ChannelHostMessage::SnapshotPacks(packs) => packs_answer(&self.store, &mut index, &packs),
                    v56::ChannelHostMessage::TurnClaim(claim) => claim_answer(current_id(&claim.turn_id)),
                    _ => return None,
                }
            };
            Some(
                match answer {
                    Answer::ChunkCheckHeld(held) => serde_json::to_value(held),
                    Answer::IndexUpload(upload) => serde_json::to_value(upload),
                    Answer::PackUploads(uploads) => serde_json::to_value(uploads),
                    Answer::Downloads(downloads) => serde_json::to_value(downloads),
                    Answer::Claimed(claimed) => serde_json::to_value(claimed),
                    _ => panic!("the peer answers each ask it reads"),
                }
                .expect("a control message"),
            )
        }

        async fn until(&mut self, kind: &str) -> Vec<serde_json::Value> {
            let mut read = Vec::new();
            loop {
                let message = self
                    .socket
                    .next()
                    .await
                    .expect("the host stays connected")
                    .expect("a frame");
                self.socket
                    .get_ref()
                    .set_quickack(true)
                    .expect("the host's next frame waits for no acknowledgement");
                let wire: serde_json::Value =
                    serde_json::from_str(message.to_text().expect("a text frame")).expect("a JSON frame");
                if wire["type"] != "Frame" {
                    continue;
                }
                let found = wire["message"]["type"] == kind;
                let answer = self.answer(&wire["message"]);
                read.push(wire);
                if let Some(answer) = answer {
                    self.send(&answer).await;
                }
                if found {
                    return read;
                }
            }
        }

        async fn hang_up(&mut self) {
            self.socket.close(None).await.expect("close");
        }
    }

    fn kinds(frames: &[serde_json::Value]) -> Vec<&str> {
        frames
            .iter()
            .map(|wire| wire["message"]["type"].as_str().expect("a typed message"))
            .collect()
    }

    async fn served<T>(
        host: &mut Wired,
        lifecycle: &mut crate::lifecycle::tests::Host,
        url: &str,
        peer: impl std::future::Future<Output = (Peer, T)>,
    ) -> T {
        assert!(
            store_unsent(&mut host.channel, &mut lifecycle.received, &lifecycle.commands).is_ok(),
            "storing unsent frames"
        );
        let (commands, from_run) = unbounded_channel();
        tokio::spawn(boxes(
            host.dir.clone(),
            lifecycle.answers.clone(),
            lifecycle.cancels.clone(),
            from_run,
            lifecycle.commands.clone(),
        ));
        let mut limit = RateLimit::default();
        let serving = Box::pin(session(
            &mut host.channel,
            url,
            Duration::from_secs(30),
            &host.usage,
            &commands,
            &mut lifecycle.received,
            &host.updates,
            &mut limit,
        ));
        let began = tokio::time::Instant::now();
        let (_, (_peer, answer)) = tokio::join!(serving, async {
            let (mut peer, answer) = peer.await;
            peer.hang_up().await;
            (peer, answer)
        });
        let took = began.elapsed();
        assert!(
            took < Duration::from_mins(1),
            "the connection took {took:?} of the test's clock"
        );
        answer
    }

    async fn listening() -> (tokio::net::TcpListener, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("listener");
        let url = format!("ws://{}", listener.local_addr().expect("address"));
        (listener, url)
    }

    fn after_crash(old: &crate::lifecycle::tests::Host) -> crate::lifecycle::tests::Host {
        let mut standing = old.standing();
        old.keep_guest(&mut standing.boxes[0], 40);
        old.runner.abort();
        old.crashed(standing, true)
    }

    fn off_turn(
        lifecycle: &crate::lifecycle::tests::Host,
        turn_id: &str,
        session_id: &str,
    ) -> crate::lifecycle::Command {
        let mut turn = lifecycle.box_turn(turn_id, session_id, "one", Vec::new(), 300);
        turn.box_retention = tumpel_protocol::types::BoxRetention::Off;
        turn.turn_seconds = NonZeroU32::new(3600).expect("an hour");
        crate::lifecycle::Command::Turn(Box::new(turn))
    }

    async fn snapshotted_off_box(
        host: &mut Wired,
        old: &mut crate::lifecycle::tests::Host,
        request: &serde_json::Value,
        answer: &str,
    ) -> serde_json::Value {
        old.send(off_turn(old, "turn-1", "session-1"));
        let store = old.store.clone();
        let (listener, url) = listening().await;
        served(host, old, &url, async {
            let mut peer = Peer::welcome(&listener, store, None).await;
            peer.until("TurnComplete").await;
            peer.send(request).await;
            let read = peer.until(answer).await;
            let last = read.last().expect("the answer").clone();
            let before = last["seq"].as_i64().expect("a seq") - 1;
            peer.ack(&json!(before)).await;
            (peer, last)
        })
        .await
    }

    #[tokio::test(start_paused = true)]
    async fn a_snapshot_done_unacked_across_a_restart_marks_the_off_box_clean_on_the_ack_of_its_resend() {
        use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
        tokio::time::timeout(Duration::from_hours(24), async {
            let mut old = host_on_socket("run-done-unacked", 1, Harness::Echo, Boot::Works);
            let mut host = host("done-unacked");
            let request = old.snapshot_request(1, "session-1", 60);
            let done = snapshotted_off_box(&mut host, &mut old, &request, "SnapshotDone").await;
            let received = std::fs::read_to_string(host.dir.join(CHANNEL_FILE)).expect("channel.json");
            let received =
                serde_json::from_str::<serde_json::Value>(&received).expect("channel.json")["received"].clone();

            let mut new = after_crash(&old);
            restarted(&mut host);
            let store = new.store.clone();
            let (listener, url) = listening().await;
            let other = json!({"type": "BoxTeardown", "sessionId": "session-1", "boxId": "box-other"});
            let (hello, read) = served(&mut host, &mut new, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                peer.send(&request).await;
                let mut read = peer.until("SnapshotDone").await;
                peer.ack(&done["seq"]).await;
                peer.send(&other).await;
                read.extend(peer.until("BoxGone").await);
                peer.ack(&read.last().expect("the decoy's BoxGone")["seq"]).await;
                let hello = peer.hello.clone();
                (peer, (hello, read))
            })
            .await;
            assert_eq!(hello["received"], received);
            assert_eq!(kinds(&read), ["SnapshotDone", "BoxGone"]);
            assert_eq!(
                read[0]["seq"], done["seq"],
                "the SnapshotDone is the old one, sent again"
            );
            assert_eq!(read[1]["message"]["boxId"], "box-other");
            let standing = new.standing();
            let [kept] = standing.boxes.as_slice() else {
                panic!("one box is on record: {:?}", standing.boxes.len());
            };
            assert_eq!(kept.box_id.as_str(), "box-session-1");
            assert!(!kept.dirty, "the Ack marked the box clean");

            let store = new.store.clone();
            let (listener, url) = listening().await;
            let teardown = json!({"type": "BoxTeardown", "sessionId": "session-1", "boxId": "box-session-1"});
            let gone = served(&mut host, &mut new, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                peer.send(&teardown).await;
                let gone = peer.until("BoxGone").await;
                (peer, gone)
            })
            .await;
            assert_eq!(kinds(&gone), ["BoxGone"]);
            assert_eq!(gone[0]["message"]["boxId"], "box-session-1");
            assert!(new.log().contains(&"stop session-1".to_string()));

            new.send(off_turn(&new, "turn-2", "session-2"));
            let store = new.store.clone();
            let (listener, url) = listening().await;
            served(&mut host, &mut new, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                peer.until("TurnComplete").await;
                (peer, ())
            })
            .await;
            assert_eq!(new.log()[0], "boot session-2 on tumpel0");
        })
        .await
        .expect("the restart ends within its bound");
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_repeated_after_a_restart_for_another_box_associates_nothing() {
        use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
        tokio::time::timeout(Duration::from_hours(24), async {
            let mut old = host_on_socket("run-other-box", 1, Harness::Echo, Boot::Works);
            let mut host = host("other-box");
            let request = old.snapshot_request(1, "session-1", 60);
            let done = snapshotted_off_box(&mut host, &mut old, &request, "SnapshotDone").await;

            let mut new = after_crash(&old);
            restarted(&mut host);
            let store = new.store.clone();
            let (listener, url) = listening().await;
            let mut other = request.clone();
            other["boxId"] = json!("box-other");
            let teardown = json!({"type": "BoxTeardown", "sessionId": "session-1", "boxId": "box-session-1"});
            let read = served(&mut host, &mut new, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                peer.send(&other).await;
                let mut read = peer.until("SnapshotDone").await;
                peer.ack(&done["seq"]).await;
                peer.send(&teardown).await;
                read.extend(peer.until("BoxTeardownFailed").await);
                (peer, read)
            })
            .await;
            assert_eq!(kinds(&read), ["SnapshotDone", "BoxTeardownFailed"]);
            assert_eq!(read[0]["seq"], done["seq"]);
            assert_eq!(read[1]["message"]["reason"], "BoxDirty");
            assert!(!new.log().contains(&"stop session-1".to_string()));
        })
        .await
        .expect("the restart ends within its bound");
    }

    #[tokio::test(start_paused = true)]
    async fn a_snapshot_failed_unacked_across_a_restart_is_retired_by_its_ack_and_leaves_the_box_dirty() {
        use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
        tokio::time::timeout(Duration::from_hours(24), async {
            let mut old = host_on_socket("run-failed-unacked", 1, Harness::Echo, Boot::Works);
            let mut host = host("failed-unacked");
            let request = old.snapshot_request(1, "session-1", -60);
            let failed = snapshotted_off_box(&mut host, &mut old, &request, "SnapshotFailed").await;
            assert_eq!(failed["message"]["reason"], "UploadExpired");

            let mut new = after_crash(&old);
            restarted(&mut host);
            let store = new.store.clone();
            let (listener, url) = listening().await;
            let teardown = json!({"type": "BoxTeardown", "sessionId": "session-1", "boxId": "box-session-1"});
            let read = served(&mut host, &mut new, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                peer.send(&request).await;
                let mut read = peer.until("SnapshotFailed").await;
                peer.ack(&failed["seq"]).await;
                peer.send(&teardown).await;
                read.extend(peer.until("BoxTeardownFailed").await);
                (peer, read)
            })
            .await;
            assert_eq!(kinds(&read), ["SnapshotFailed", "BoxTeardownFailed"]);
            assert_eq!(
                read[0]["seq"], failed["seq"],
                "the SnapshotFailed is the old one, sent again"
            );
            assert_eq!(read[1]["message"]["reason"], "BoxDirty");
            let saved = std::fs::read_to_string(host.dir.join(CHANNEL_FILE)).expect("channel.json");
            let saved: serde_json::Value = serde_json::from_str(&saved).expect("channel.json reads back");
            assert!(
                saved["unacked"]
                    .as_array()
                    .expect("unacked frames")
                    .iter()
                    .all(|wire| wire["message"]["type"] != "SnapshotFailed"),
                "{saved}"
            );

            let asked = tokio::time::Instant::now();
            let handover = new.ask_handover().await.expect("the boxes are handed over");
            assert_eq!(tokio::time::Instant::now(), asked, "nothing holds the handover open");
            assert!(handover.boxes[0].dirty);
        })
        .await
        .expect("the restart ends within its bound");
    }

    #[tokio::test(start_paused = true)]
    async fn a_request_received_before_a_crash_and_sent_again_runs_and_is_answered() {
        use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
        tokio::time::timeout(Duration::from_hours(24), async {
            let mut old = host_on_socket("run-request-lost", 1, Harness::Echo, Boot::Works);
            old.send(off_turn(&old, "turn-1", "session-1"));
            let request = old.snapshot_request(1, "session-1", 60);
            let mut host = host("request-lost");
            let store = old.store.clone();
            let (listener, url) = listening().await;
            let turned = served(&mut host, &mut old, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                let read = peer.until("TurnComplete").await;
                peer.ack(&read.last().expect("the turn's end")["seq"]).await;
                (peer, ())
            });
            turned.await;
            let (commands, _lost_with_the_process) = unbounded_channel();
            let (_out, mut from_box) = unbounded_channel();
            let mut limit = RateLimit::default();
            let store = old.store.clone();
            let (listener, url) = listening().await;
            let serving = Box::pin(session(
                &mut host.channel,
                &url,
                Duration::from_secs(30),
                &host.usage,
                &commands,
                &mut from_box,
                &host.updates,
                &mut limit,
            ));
            let peer = async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                peer.send(&request).await;
                let received = peer.next - 1;
                peer.hang_up().await;
                (peer, received)
            };
            let (ended, (_peer, received)) = tokio::join!(serving, peer);
            assert!(matches!(ended, Ok(Ended::Dropped { .. })));
            let saved = std::fs::read_to_string(host.dir.join(CHANNEL_FILE)).expect("channel.json");
            let saved: serde_json::Value = serde_json::from_str(&saved).expect("channel.json reads back");
            assert_eq!(
                (saved["received"].clone(), saved["unacked"].clone()),
                (json!(received), json!([]))
            );

            let mut new = after_crash(&old);
            restarted(&mut host);
            let store = new.store.clone();
            let (listener, url) = listening().await;
            let (hello, read) = served(&mut host, &mut new, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                peer.send(&request).await;
                let read = peer.until("SnapshotDone").await;
                let hello = peer.hello.clone();
                (peer, (hello, read))
            })
            .await;
            assert_eq!(hello["received"], json!(received));
            assert_eq!(read.last().expect("the answer")["message"]["snapshotId"], "snapshot-1");
        })
        .await
        .expect("the restart ends within its bound");
    }

    #[test]
    fn a_setup_box_boots_the_harness_its_offer_names_and_claude_code_without_one() {
        let mut frame = serde_json::json!({
            "type": "ClaudeSetupBoxOffer",
            "claudeSetupId": "setup-1",
            "tenantId": "tenant-1",
            "boxId": "box-1",
            "harnessVersion": "0.169.0",
            "image": {
                "kind": "Full",
                "imageDigest": "a".repeat(64),
                "kernelDigest": "b".repeat(64),
                "manifestDigest": "c".repeat(64),
                "imageUrl": "https://r2.example.test/image",
                "kernelUrl": "https://r2.example.test/kernel",
                "manifestUrl": "https://r2.example.test/manifest",
                "downloadExpiresAt": "2026-11-19T00:00:00Z",
                "fetchSeconds": 300
            },
            "tokenUrl": "https://api.example.test/v1/claude-setups/setup-1/token",
            "tokenCredential": "t".repeat(43),
            "urlSeconds": 300,
            "codeSeconds": 600,
            "expiresAt": "2026-11-19T00:15:00Z"
        });
        let booted = |frame: &serde_json::Value| {
            let offer: ChannelClaudeSetupBoxOffer = serde_json::from_value(frame.clone()).expect("the offer parses");
            let Ok(SetupCommand::Start(order)) = setup_order(offer) else {
                panic!("a setup offer starts a setup box");
            };
            let (harness, version) = order.image.harness();
            format!("{harness} {version}")
        };
        assert_eq!(booted(&frame), "ClaudeCode 0.169.0");
        frame["harness"] = serde_json::json!("Codex");
        assert_eq!(booted(&frame), "Codex 0.169.0");
    }

    struct Unsaved;

    impl Store for Unsaved {
        fn save(&mut self, _: &tumpel_protocol::types::SupervisorChannelState) -> Result<(), ChannelError> {
            Ok(())
        }
    }

    struct Unsigned;

    impl Signer for Unsigned {
        fn sign(&self, _: &[u8]) -> String {
            "c2lnbmF0dXJl".to_string()
        }
    }

    fn hello_version(channel: &mut HostChannel<Unsaved, Unsigned>) -> serde_json::Value {
        channel.connect();
        let challenge = serde_json::json!({"type": "Challenge", "nonce": "n".repeat(43)}).to_string();
        let Ok(Event::Challenged(nonce)) = channel.receive(&challenge) else {
            panic!("the challenge asks for a Hello");
        };
        let usage = tumpel_channel::Usage {
            host: serde_json::from_value(serde_json::json!({"loadAverage": 0.0, "memoryAvailableMib": 1024, "diskBudgetMib": 0, "diskHeldMib": 0, "memoryBudgetMib": 0, "memoryHeldMib": 0}))
                .expect("usage"),
            disk: serde_json::from_value(serde_json::json!({"diskAvailableMib": 0, "diskFloorMib": 16_384})).expect("disk room"),
        };
        let mut outbox = Outbox::default();
        channel
            .hello(&nonce, std::num::NonZeroU32::MIN, usage, Vec::new(), &mut outbox)
            .expect("hello");
        channel.disconnect();
        let [hello] = outbox.0.try_into().expect("one hello");
        let hello: serde_json::Value = serde_json::from_str(&hello).expect("json");
        hello["protocolVersion"].clone()
    }

    #[test]
    fn a_refused_protocol_steps_down_one_version_at_a_time_and_a_dropped_connection_goes_back_to_the_newest() {
        let mut channel = HostChannel::new(
            tumpel_channel::empty_state(),
            Unsaved,
            Unsigned,
            "host-1".try_into().expect("host id"),
            "0.1.0".to_string(),
        );
        let mut backoff = Backoff::default();
        let url = "wss://control.example.test/v1/channel";
        assert_eq!(
            hello_version(&mut channel),
            serde_json::json!(tumpel_channel::FRAMES_VERSION)
        );

        let refusal = CloseFrame {
            code: CloseCode::from(4426),
            reason: "this control plane speaks 34 to 34, update the supervisor".into(),
        };
        for version in (ChannelProtocol::OLDEST..tumpel_channel::FRAMES_VERSION).rev() {
            let Ok(ended) = closed_by_peer(Some(&refusal), false) else {
                panic!("a refusal ends the session");
            };
            let Next::Reconnect(wait) = next(&mut channel, &mut backoff, url, ended, 0) else {
                panic!("a refusal above the oldest protocol reconnects one version lower");
            };
            assert_eq!(wait, Duration::ZERO);
            assert_eq!(hello_version(&mut channel), serde_json::json!(version));
        }

        let Ok(ended) = closed_by_peer(Some(&refusal), false) else {
            panic!("a refusal ends the session");
        };
        assert!(matches!(
            next(&mut channel, &mut backoff, url, ended, 0),
            Next::Update(_)
        ));

        let Next::Reconnect(wait) = next(
            &mut channel,
            &mut backoff,
            url,
            dropped(false, "the connection ended"),
            u16::MAX,
        ) else {
            panic!("a dropped connection reconnects");
        };
        assert_eq!(wait, Duration::from_secs(1));
        assert_eq!(
            hello_version(&mut channel),
            serde_json::json!(tumpel_channel::FRAMES_VERSION)
        );
    }

    #[test]
    fn load_refuses_only_a_missing_enrolment_or_host_key_and_keeps_unreadable_files_a_plain_failure() {
        let dir = std::env::temp_dir().join(format!("tumpel-run-load-{}", std::process::id()));
        let config = r#"{"endpoint": "http://127.0.0.1:1", "hostId": "host-1", "tenantId": "tenant-1"}"#;
        let outcome = |config: Option<&str>, key: Option<&str>| {
            if dir.exists() {
                std::fs::remove_dir_all(&dir).expect("clearing the last case");
            }
            std::fs::create_dir_all(&dir).expect("the supervisor directory");
            if let Some(config) = config {
                std::fs::write(dir.join(CONFIG_FILE), config).expect("config.json");
            }
            if let Some(key) = key {
                std::fs::write(dir.join(KEY_FILE), key).expect("the host key");
            }
            match load(&dir) {
                Ok(_) => "loaded".to_string(),
                Err(RunFailure::Refused(failure)) => format!("refused {}", failure.kind),
                Err(RunFailure::Supervisor(failure)) => format!("failed {}", failure.kind),
                Err(RunFailure::Startup(detail)) => format!("startup {detail}"),
            }
        };

        assert_eq!(outcome(None, None), "refused NotEnrolled");
        assert_eq!(outcome(Some(config), None), "refused HostRevoked");
        assert_eq!(outcome(Some("{"), None), "failed NotEnrolled");
        assert_eq!(outcome(Some(config), Some("{")), "failed NotEnrolled");
        let dangling = |link: &str| {
            std::os::unix::fs::symlink(dir.join("missing.json"), dir.join(link)).expect("a dangling link");
        };
        if dir.exists() {
            std::fs::remove_dir_all(&dir).expect("clearing the last case");
        }
        std::fs::create_dir_all(&dir).expect("the supervisor directory");
        dangling(CONFIG_FILE);
        assert!(
            matches!(load(&dir), Err(RunFailure::Supervisor(failure)) if failure.kind == SupervisorFailure::NotEnrolled)
        );
        std::fs::remove_file(dir.join(CONFIG_FILE)).expect("removing the link");
        std::fs::write(dir.join(CONFIG_FILE), config).expect("config.json");
        dangling(KEY_FILE);
        assert!(
            matches!(load(&dir), Err(RunFailure::Supervisor(failure)) if failure.kind == SupervisorFailure::HostRevoked)
        );
    }

    #[tokio::test]
    async fn box_suspend_over_the_channel_stops_the_box_keeps_its_overlay_and_answers_box_suspended() {
        use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut lifecycle = host_on_socket("run-box-suspend", 1, Harness::Echo, Boot::Works);
            let mut host = host("box-suspend");
            let overlay = lifecycle.overlay("session-1");
            std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
            std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");
            let mut turn = lifecycle.box_turn("turn-1", "session-1", "one", Vec::new(), 300);
            turn.turn_seconds = NonZeroU32::new(3600).expect("an hour");
            lifecycle.send(crate::lifecycle::Command::Turn(Box::new(turn)));

            let request = lifecycle.snapshot_request(1, "session-1", 60);
            let suspend = json!({"type": "BoxSuspend", "sessionId": "session-1", "boxId": "box-session-1"});
            let store = lifecycle.store.clone();
            let (listener, url) = listening().await;
            let read = served(&mut host, &mut lifecycle, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                peer.until("TurnComplete").await;
                peer.send(&request).await;
                let done = peer.until("SnapshotDone").await;
                peer.ack(&done.last().expect("SnapshotDone")["seq"]).await;
                peer.send(&suspend).await;
                let suspended = peer.until("BoxSuspended").await;
                (peer, suspended)
            })
            .await;

            assert_eq!(kinds(&read), ["BoxSuspended"]);
            assert_eq!(read[0]["message"]["sessionId"], "session-1");
            assert_eq!(read[0]["message"]["boxId"], "box-session-1");
            assert!(
                read[0]["message"]["diskBytes"].as_i64().is_some_and(|bytes| bytes > 0),
                "{read:?}"
            );
            assert!(lifecycle.log().contains(&"stop session-1".to_string()));
            assert!(overlay.exists(), "BoxSuspend keeps overlay.ext4 on disk");
        })
        .await
        .expect("the channel suspend ends within its bound");
    }

    #[tokio::test]
    #[expect(
        clippy::too_many_lines,
        reason = "the scenario walks three restarts of one host in order, as one story"
    )]
    async fn restart_reports_lost_suspended_disks_answers_a_held_suspended_box_and_counts_it_in_hello() {
        use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut old = host_on_socket("run-suspended-restart", 3, Harness::Echo, Boot::Works);
            let mut host = host("suspended-restart");
            let sessions = [
                ("turn-1", "session-1"),
                ("turn-2", "session-2"),
                ("turn-3", "session-3"),
            ];
            for (turn_id, session_id) in sessions {
                let overlay = old.overlay(session_id);
                std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
                std::fs::write(&overlay, vec![1u8; 4096]).expect("overlay");
                let mut turn = old.box_turn(turn_id, session_id, "one", Vec::new(), 300);
                turn.turn_seconds = NonZeroU32::new(3600).expect("an hour");
                old.send(crate::lifecycle::Command::Turn(Box::new(turn)));
            }

            let steps: Vec<_> = sessions
                .iter()
                .zip(1..)
                .map(|((_, session_id), seq)| {
                    (
                        old.snapshot_request(seq, session_id, 60),
                        json!({"type": "BoxSuspend", "sessionId": session_id, "boxId": format!("box-{session_id}")}),
                    )
                })
                .collect();
            let store = old.store.clone();
            let (listener, url) = listening().await;
            served(&mut host, &mut old, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                for _ in sessions {
                    peer.until("TurnComplete").await;
                }
                for (snap, suspend) in &steps {
                    peer.send(snap).await;
                    let done = peer.until("SnapshotDone").await;
                    peer.ack(&done.last().expect("SnapshotDone")["seq"]).await;
                    peer.send(suspend).await;
                    let suspended = peer.until("BoxSuspended").await;
                    peer.ack(&suspended.last().expect("BoxSuspended")["seq"]).await;
                }
                (peer, ())
            })
            .await;

            std::fs::remove_file(old.overlay("session-2")).expect("losing session-2 overlay before restart");
            for (session_id, mib) in [("session-1", 3), ("session-3", 2)] {
                let held_overlay = host.dir.join(format!("sessions/{session_id}/overlay.ext4"));
                std::fs::create_dir_all(held_overlay.parent().expect("sessions dir")).expect("sessions dir");
                std::fs::write(&held_overlay, vec![1u8; mib * 1024 * 1024]).expect("suspended drive");
            }

            let standing = old.standing();
            old.runner.abort();
            let crashed_before_outbox = old.crashed(standing.clone(), true);
            crashed_before_outbox.runner.abort();

            let mut new = old.crashed(standing, true);
            restarted(&mut host);
            host.usage.holdings = new.holdings.clone();
            new.holdings
                .wait_for(|held| held.suspended_drives == ["session-1", "session-3"])
                .await
                .expect("the restarted host loads its suspended disks");
            std::fs::remove_file(new.overlay("session-3")).expect("losing session-3 overlay before the Welcome");

            let store = new.store.clone();
            let (listener, url) = listening().await;
            let holds = json!([
                {"sessionId": "session-3", "boxId": "box-session-3", "boxRetention": "Auto",
                 "idleSeconds": 60, "snapshotCurrent": true},
                {"sessionId": "session-1", "boxId": "box-session-1", "boxRetention": "Auto",
                 "idleSeconds": 60, "snapshotCurrent": true}
            ]);
            let (hello, read) = served(&mut host, &mut new, &url, async {
                let mut peer = Peer::welcome(&listener, store, Some(holds)).await;
                let read = peer.until("BoxSuspended").await;
                peer.ack(&read[0]["seq"]).await;
                let hello = peer.hello.clone();
                (peer, (hello, read))
            })
            .await;

            assert_eq!(
                (&hello["usage"]["diskHeldMib"], &hello["usage"]["suspendedDiskMib"]),
                (&json!(0), &json!(5))
            );
            assert_eq!(kinds(&read), ["BoxGone", "BoxGone", "BoxSuspended"]);
            assert_eq!(
                [
                    &read[0]["message"]["boxId"],
                    &read[1]["message"]["boxId"],
                    &read[2]["message"]["boxId"]
                ],
                ["box-session-2", "box-session-3", "box-session-1"]
            );
            let gone_seq = read[1]["seq"].clone();

            let record = new
                .overlay("session-3")
                .ancestors()
                .nth(3)
                .expect("the staging directory")
                .join("suspended.json");
            while std::fs::read_to_string(&record)
                .expect("suspended.json")
                .contains("session-3")
            {
                tokio::task::yield_now().await;
            }

            let standing = new.standing();
            new.runner.abort();
            let mut again = new.crashed(standing, true);
            restarted(&mut host);
            host.usage.holdings = again.holdings.clone();
            again
                .holdings
                .wait_for(|held| held.suspended_drives == ["session-1"])
                .await
                .expect("the host restarted again loads its suspended disks");

            let store = again.store.clone();
            let (listener, url) = listening().await;
            let (hello, read) = served(&mut host, &mut again, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                let read = peer.until("BoxSuspended").await;
                let hello = peer.hello.clone();
                (peer, (hello, read))
            })
            .await;

            assert_eq!(&hello["usage"]["suspendedDiskMib"], &json!(3));
            assert_eq!(kinds(&read), ["BoxGone", "BoxSuspended"]);
            assert_eq!(read[0]["message"]["boxId"], "box-session-3");
            assert_eq!(
                read[0]["seq"], gone_seq,
                "the original outbox frame, not a fresh BoxGone"
            );
            let text = std::fs::read_to_string(host.dir.join(CHANNEL_FILE)).expect("channel.json");
            let saved: serde_json::Value = serde_json::from_str(&text).expect("channel.json reads back");
            let gone: Vec<_> = saved["unacked"]
                .as_array()
                .expect("unacked frames")
                .iter()
                .filter(|frame| frame["message"]["type"] == "BoxGone")
                .collect();
            assert_eq!(gone.len(), 1, "{gone:?}");
            assert_eq!(gone[0]["seq"], gone_seq);
        })
        .await
        .expect("the channel restart ends within its bound");
    }

    #[tokio::test]
    async fn disk_low_reports_suspended_disk_evicted_over_the_channel_in_lru_order_until_it_clears() {
        use crate::lifecycle::tests::{host_on_socket, Boot, Harness};
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut lifecycle = host_on_socket("run-disk-low-evict", 1, Harness::Echo, Boot::Works);
            let mut host = host("disk-low-evict");
            let sessions = ["session-1", "session-2", "session-3"];
            let mut steps = Vec::new();
            for (index, session_id) in sessions.iter().enumerate() {
                let overlay = lifecycle.overlay(session_id);
                std::fs::create_dir_all(overlay.parent().expect("session dir")).expect("session dir");
                std::fs::write(&overlay, vec![u8::try_from(index + 1).expect("byte"); 4096]).expect("overlay");
                let mut turn = lifecycle.box_turn(&format!("turn-{}", index + 1), session_id, "one", Vec::new(), 300);
                turn.turn_seconds = NonZeroU32::new(3600).expect("an hour");
                let snap = lifecycle.snapshot_request(i64::try_from(index + 1).expect("seq"), session_id, 60);
                let suspend =
                    json!({"type": "BoxSuspend", "sessionId": session_id, "boxId": format!("box-{session_id}")});
                steps.push((turn, snap, suspend));
            }
            let commands = lifecycle.commands.clone();
            let store = lifecycle.store.clone();
            let free_disk = lifecycle.free_disk_handle();
            let (listener, url) = listening().await;
            let (first, second) = served(&mut host, &mut lifecycle, &url, async {
                let mut peer = Peer::welcome(&listener, store, None).await;
                for (turn, snap, suspend) in steps {
                    commands
                        .send(Input::Command(crate::lifecycle::Command::Turn(Box::new(turn))))
                        .expect("turn");
                    peer.until("TurnComplete").await;
                    peer.send(&snap).await;
                    let done = peer.until("SnapshotDone").await;
                    peer.ack(&done.last().expect("SnapshotDone")["seq"]).await;
                    peer.send(&suspend).await;
                    let suspended = peer.until("BoxSuspended").await;
                    peer.ack(&suspended.last().expect("BoxSuspended")["seq"]).await;
                }
                let reading = |second: u64, free_mib: u64| {
                    *free_disk.lock().expect("free disk") = Ok(free_mib);
                    Input::Reading(Reading {
                        at: tokio::time::Instant::now() + Duration::from_secs(second + 1),
                        memory_available_mib: 5000,
                        memory_total_mib: 10_000,
                        swap_in_pages_per_second: 0,
                        memory_full_avg10: 0.0,
                        disk: crate::pool::Disk {
                            total_mib: 100_000,
                            free_mib,
                            written_mib: 0,
                            suspended_mib: 0,
                        },
                    })
                };
                commands.send(reading(0, 9_000)).expect("disk low 1");
                let first = peer.until("SuspendedDiskEvicted").await;
                peer.ack(&first.last().expect("evicted 1")["seq"]).await;
                commands.send(reading(1, 9_000)).expect("disk low 2");
                let second = peer.until("SuspendedDiskEvicted").await;
                peer.ack(&second.last().expect("evicted 2")["seq"]).await;
                commands.send(reading(2, 10_000)).expect("disk cleared");
                tokio::time::sleep(Duration::from_millis(100)).await;
                (peer, (first, second))
            })
            .await;

            assert_eq!(kinds(&first), ["SuspendedDiskEvicted"]);
            assert_eq!(first[0]["message"]["sessionId"], "session-1");
            assert_eq!(first[0]["message"]["boxId"], "box-session-1");
            assert!(first[0]["message"]["diskBytes"].as_i64().is_some_and(|b| b > 0));
            assert_eq!(kinds(&second), ["SuspendedDiskEvicted"]);
            assert_eq!(second[0]["message"]["sessionId"], "session-2");
            assert_eq!(second[0]["message"]["boxId"], "box-session-2");
            assert!(second[0]["message"]["diskBytes"].as_i64().is_some_and(|b| b > 0));
            assert!(!lifecycle.overlay("session-1").exists());
            assert!(!lifecycle.overlay("session-2").exists());
            assert!(lifecycle.overlay("session-3").exists());
        })
        .await
        .expect("the channel eviction ends within its bound");
    }
}
