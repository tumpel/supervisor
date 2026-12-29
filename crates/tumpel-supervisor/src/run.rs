use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use futures_util::future::{Fuse, FusedFuture};
use futures_util::{FutureExt, Sink, SinkExt};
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
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use tumpel_channel::{Backoff, ChannelError, Health, HeldIds, HostChannel, Key, Messages, Signer, HEARTBEAT_DEADLINE};
use tumpel_protocol::types::{
    BoxDiskLimit, BoxMemoryLimit, BoxRetention, ChannelBoxDiscard, ChannelBoxHold, ChannelBoxSuspend,
    ChannelBoxTeardown, ChannelClaudeSetupBoxOffer, ChannelControlMessage, ChannelHostMessage, ChannelOrder,
    ChannelSupervisorUpdateStepReleaseVersion, ChannelTurnGo, ChannelTurnOffer, ClaudeSetupHarness, EntityId,
    HostReportedHealth, Sha256Digest, SupervisorChannelState, SupervisorConfig, SupervisorFailure, SupervisorHandover,
    SupervisorHandoverBoxState, SupervisorHostKey, SupervisorRuntime, TurnFailureReason,
};

use crate::boot::BootOrder;
use crate::bounded;
use crate::dir::{self, CHANNEL_FILE, CONFIG_FILE, KEY_FILE, RUNTIME_FILE};
use crate::echo::{self, Echo};
use crate::exchange::{Answer, Answers};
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
    Dropped { progressed: bool, reason: String },
}

type Channel = HostChannel<HostKey>;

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

fn retired_disk(message: &ChannelHostMessage) -> Option<(EntityId, EntityId)> {
    match message {
        ChannelHostMessage::SuspendedDiskEvicted(evicted) => Some((evicted.session_id.clone(), evicted.box_id.clone())),
        ChannelHostMessage::BoxGone(gone) => Some((gone.session_id.clone(), gone.box_id.clone())),
        _ => None,
    }
}

fn save(channel: &mut Channel, Outgoing { message, saved }: Outgoing) -> Result<Option<(EntityId, EntityId)>, Failure> {
    let retired = retired_disk(&message);
    channel.send(&message).map_err(|error| store_lost(&error))?;
    if let Some(saved) = saved {
        let _ = saved.send(());
    }
    Ok(retired)
}

fn store_message(
    channel: &mut Channel,
    outgoing: Outgoing,
    commands: &UnboundedSender<BoxCommand>,
) -> Result<(), Failure> {
    if let Some((session_id, box_id)) = save(channel, outgoing)? {
        let _ = commands.send(BoxCommand::RetiredStored(session_id, box_id));
    }
    Ok(())
}

fn drain(
    channel: &mut Channel,
    from_box: &mut UnboundedReceiver<Outgoing>,
    commands: &UnboundedSender<BoxCommand>,
) -> Result<(), Failure> {
    while let Ok(message) = from_box.try_recv() {
        store_message(channel, message, commands)?;
    }
    Ok(())
}

fn held(usage: &Usage) -> (HeldIds, Health) {
    let held = HeldIds {
        session_ids: usage.sessions.borrow().clone(),
        claude_setup_ids: usage.claude_setups.borrow().clone(),
        turn_ids: usage.turns.borrow().clone(),
    };
    let refused = usage.kvm_refused.borrow().clone();
    let reported = if *usage.deteriorated.borrow() || refused.is_some() {
        HostReportedHealth::Deteriorated
    } else {
        HostReportedHealth::Healthy
    };
    let detail = refused.map(|refused| bounded::reported("the missing KVM access", &refused));
    (held, Health { reported, detail })
}

fn carry_out(
    channel: &mut Channel,
    order: ChannelOrder,
    usage: &Usage,
    from_box: &mut UnboundedReceiver<Outgoing>,
    commands: &UnboundedSender<BoxCommand>,
) -> Result<Option<String>, Failure> {
    usage.orders.fail_stopped(&order.order);
    drain(channel, from_box, commands)?;
    let answer = usage
        .orders
        .answer(order)
        .map(|answer| serde_json::to_string(&answer))
        .transpose()
        .map_err(|error| {
            fail(
                SupervisorFailure::ProtocolError,
                format!("encoding the answer to an order: {error}"),
            )
        })?;
    commands.send(BoxCommand::LineChanged).map_err(|_| {
        fail(
            SupervisorFailure::ProtocolError,
            "the box task stopped; restart the supervisor",
        )
    })?;
    Ok(answer)
}

enum BoxCommand {
    Go(Box<(ChannelTurnOffer, BootOrder)>, Vec<EntityId>),
    NotWanted(Vec<EntityId>),
    LineChanged,
    Oversubscribed(i32),
    Snapshot(SnapshotOrder),
    Teardown(ChannelBoxTeardown),
    Discard(ChannelBoxDiscard),
    Suspend(ChannelBoxSuspend),
    Answer(Answer),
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
        box_retention: offer.box_retention.unwrap_or(BoxRetention::Warm),
        persona_id: offer.persona_id,
        persona_name: offer.persona_name,
        joined_turn_ids,
    })
}

async fn boxes(
    files_dir: PathBuf,
    answers: Answers,
    mut commands: UnboundedReceiver<BoxCommand>,
    lifecycle: UnboundedSender<Input>,
) {
    while let Some(command) = commands.recv().await {
        let input = match command {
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
            BoxCommand::Answer(answer) => {
                answers.deliver(answer);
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
            BoxCommand::Welcomed(holds) => Input::Welcomed(holds),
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
    let (to_lifecycle, from_boxes) = unbounded_channel();
    let runner = tokio::spawn(lifecycle.run(from_boxes));
    tokio::spawn(boxes(
        Path::new(&*runtime.data_dir).join(crate::persona_files::DIR),
        answers,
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
                    "{} is missing, so messages the control plane has not stored are lost; delete {} and enrol this host again",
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
    config: SupervisorConfig,
    pair: Ed25519KeyPair,
    state: SupervisorChannelState,
    pub(crate) runtime: SupervisorRuntime,
    layout: Layout,
    running: Sha256Digest,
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
    mut state: SupervisorChannelState,
    pair: Ed25519KeyPair,
    dir: &Path,
    running: Vec<(EntityId, EntityId)>,
) -> Result<Channel, Failure> {
    let messages = Messages::load(&dir.join(line::FILE)).map_err(|error| store_lost(&error))?;
    let mut channel = HostChannel::new(messages, HostKey(pair), env!("TUMPEL_RELEASE_VERSION").to_string());
    for (turn_id, session_id) in running {
        channel.belongs(&turn_id, &session_id);
    }
    if !state.unacked.is_empty() {
        channel
            .take_frames(std::mem::take(&mut state.unacked))
            .map_err(|error| store_lost(&error))?;
        dir::write_json(&dir.join(CHANNEL_FILE), &state)
            .map_err(|error| fail(SupervisorFailure::ChannelStateLost, format!("{error:#}")))?;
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
    let config = started.config;
    let heartbeat = Duration::from_secs(u64::from(started.runtime.heartbeat_interval_seconds.get()));
    if let Unread::File(cause) = &unread {
        line.set_aside(cause)
            .map_err(|error| fail(SupervisorFailure::ChannelStateLost, error))?;
    }
    let mut channel = open_channel(started.state, started.pair, &dir, running)?;
    store_unsent(&mut channel, &mut from_box, &lifecycle)?;
    if let Unread::Rows(numbers) = &unread {
        if let Err(error) = line.delete(numbers) {
            eprintln!("tumpel-supervisor: {error}; the next start reports the unreadable turns again");
        }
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
            heartbeat,
            &usage,
            &commands,
            &mut from_box,
            &config,
            &dir,
            &updates,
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
        if let Some((session_id, box_id)) = save(channel, outgoing)? {
            let _ = lifecycle.send(Input::RetiredStored(session_id, box_id));
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn serve(
    channel: &mut Channel,
    heartbeat: Duration,
    usage: &Usage,
    commands: &UnboundedSender<BoxCommand>,
    from_box: &mut UnboundedReceiver<Outgoing>,
    config: &SupervisorConfig,
    dir: &Path,
    updates: &Updates,
) -> Result<Stopped, Failure> {
    let mut requests = Requests::new(config)?;
    let mut backoff = Backoff::default();
    loop {
        let session = requests.session(channel, heartbeat, usage, commands, from_box, updates);
        let (progressed, reason) = match session.await? {
            Ended::Revoked(reason) => {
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
            Ended::Dropped { progressed, reason } => (progressed, reason),
        };
        let wait = backoff.next(progressed, jitter());
        eprintln!(
            "the connection to {} dropped: {reason}; reconnecting in {:.1}s",
            *config.endpoint,
            wait.as_secs_f64()
        );
        let wake = tokio::time::Instant::now() + wait;
        loop {
            tokio::select! {
                () = tokio::time::sleep_until(wake) => break,
                Some(message) = from_box.recv() => store_message(channel, message, commands)?,
            }
        }
    }
}

fn dropped(progressed: bool, reason: impl Into<String>) -> Ended {
    Ended::Dropped {
        progressed,
        reason: reason.into(),
    }
}

fn message_dropped(commands: &UnboundedSender<BoxCommand>, reason: String, key: Option<Key>) -> Result<(), Failure> {
    eprintln!("tumpel-supervisor: {reason}; dropped it");
    if key.is_some_and(|key| commands.send(BoxCommand::Answer(Answer::Refused(key, reason))).is_err()) {
        return Err(fail(
            SupervisorFailure::ProtocolError,
            "the box task stopped; restart the supervisor",
        ));
    }
    Ok(())
}

fn box_command(message: ChannelControlMessage, channel: &mut Channel) -> Result<Option<BoxCommand>, String> {
    Ok(Some(match message {
        ChannelControlMessage::Unrecognised(_)
        | ChannelControlMessage::TurnOffer(_)
        | ChannelControlMessage::TurnWithdrawn(_)
        | ChannelControlMessage::TurnClaimed(_)
        | ChannelControlMessage::TurnCancel(_) => {
            tumpel_channel::update_required();
            return Ok(None);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::lifecycle::tests::{Boot, Harness};
    use serde_json::json;

    mod signed;

    struct Wired {
        release_lookup: std::net::TcpListener,
        key: Vec<u8>,
        channel: Channel,
        usage: Usage,
        config: SupervisorConfig,
        updates: Updates,
        layout: Layout,
        dir: PathBuf,
    }

    impl Wired {
        fn pair(&self) -> Ed25519KeyPair {
            Ed25519KeyPair::from_pkcs8(&self.key).expect("the host key parses")
        }

        fn restart(&mut self) {
            self.channel = open_channel(tumpel_channel::empty_state(), self.pair(), &self.dir, Vec::new())
                .expect("the messages read back");
        }

        fn waiting(&self) -> Vec<&str> {
            self.channel
                .waiting()
                .map(|message| message["type"].as_str().expect("a typed message"))
                .collect()
        }
    }

    fn host(name: &str) -> Wired {
        let release_lookup = std::net::TcpListener::bind("127.0.0.1:0").expect("a release lookup that never answers");
        let port = release_lookup.local_addr().expect("address").port();
        let dir = std::env::temp_dir().join(format!("tumpel-run-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("the state directory is created");
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&ring::rand::SystemRandom::new()).expect("a host key");
        let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).expect("the host key parses");
        let config: SupervisorConfig = serde_json::from_value(serde_json::json!({
            "endpoint": format!("http://127.0.0.1:{port}"),
            "hostId": "host-1",
            "tenantId": "tenant-1"
        }))
        .expect("the config parses");
        let channel =
            open_channel(tumpel_channel::empty_state(), pair, &dir, Vec::new()).expect("an empty line of messages");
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
            key: pkcs8.as_ref().to_vec(),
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

    fn routed(lifecycle: &crate::lifecycle::tests::Host) -> UnboundedSender<BoxCommand> {
        let (commands, from_run) = unbounded_channel();
        tokio::spawn(boxes(
            std::env::temp_dir(),
            lifecycle.answers.clone(),
            from_run,
            lifecycle.commands.clone(),
        ));
        commands
    }

    #[tokio::test(start_paused = true)]
    async fn a_handover_after_serving_ended_settles_a_box_whose_snapshot_answer_is_lost() {
        let mut lifecycle = crate::lifecycle::tests::host("run-answers-lost", 1, Harness::Echo, Boot::Works);
        lifecycle.accepting.store(false, std::sync::atomic::Ordering::SeqCst);
        lifecycle.turn("turn-1", "session-1", "one", Vec::new());
        lifecycle.settle_until("complete 1").await;
        lifecycle.snapshot("session-1");
        lifecycle.settle_until("snapshot done").await;
        let host = host("answers-lost");
        let commands = routed(&lifecycle);
        let mut serving =
            Box::pin(async { Err(fail(SupervisorFailure::ProtocolError, "the box task stopped")) }.fuse());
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
        let commands = routed(&lifecycle);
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

    fn setup_offer(id: &str) -> serde_json::Value {
        let expires_at = (chrono::Utc::now() + chrono::Duration::minutes(15)).to_rfc3339();
        json!({
            "type": "ClaudeSetupBoxOffer", "claudeSetupId": id, "tenantId": "tenant-1",
            "boxId": format!("box-{id}"), "harnessVersion": "0.169.0",
            "image": {
                "kind": "Full", "imageDigest": "a".repeat(64), "kernelDigest": "b".repeat(64),
                "manifestDigest": "c".repeat(64), "imageUrl": "https://r2.example.test/image",
                "kernelUrl": "https://r2.example.test/kernel", "manifestUrl": "https://r2.example.test/manifest",
                "downloadExpiresAt": expires_at, "fetchSeconds": 300
            },
            "tokenUrl": format!("https://api.example.test/v1/claude-setups/{id}/token"),
            "tokenCredential": "t".repeat(43), "urlSeconds": 300, "codeSeconds": 600,
            "expiresAt": expires_at
        })
    }

    #[test]
    fn a_setup_box_boots_the_harness_its_offer_names_and_claude_code_without_one() {
        let mut frame = setup_offer("setup-1");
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

    #[tokio::test]
    async fn an_order_after_the_boxes_are_ready_goes_into_the_handover_or_is_refused_in_a_stored_message() {
        let mut lifecycle =
            crate::lifecycle::tests::host_on_socket("run-publish-handover", 1, Harness::Echo, Boot::Works);
        lifecycle.turn("turn-1", "session-1", "one", Vec::new());
        lifecycle.settle_until("complete 1").await;
        let mut host = host("publish-handover");
        let commands = routed(&lifecycle);
        let (reply, ready) = oneshot::channel();
        assert!(commands.send(BoxCommand::HandOver(reply)).is_ok());
        ready.await.expect("the boxes are ready");
        let teardown = json!({"type": "BoxTeardown", "sessionId": "session-1", "boxId": "box-session-1"});
        let teardown = serde_json::from_value(teardown).expect("a teardown");
        assert!(commands.send(BoxCommand::Teardown(teardown)).is_ok());
        let offer = serde_json::from_value(setup_offer("setup-1")).expect("a setup offer");
        let setup = setup_order(offer).expect("a setup offer starts a setup box");
        assert!(commands.send(BoxCommand::Setup(setup)).is_ok());

        let (out, _from_box) = unbounded_channel();
        publish_handover(
            &commands,
            &mut host.channel,
            &mut lifecycle.received,
            &lifecycle.commands,
            &host.layout,
            &out,
        )
        .await
        .expect("the handover is published");
        host.restart();
        assert_eq!(host.waiting(), ["ClaudeSetupBoxFailed"]);
        let written: SupervisorHandover = dir::read_json(&host.layout.handover(), "SupervisorHandover")
            .expect("read handover")
            .expect("handover exists");
        assert!(matches!(
            written.boxes[0].queued.as_slice(),
            [tumpel_protocol::types::SupervisorHandoverCommand::Teardown(_)]
        ));
    }

    #[tokio::test]
    async fn a_lifecycle_exit_before_settlement_prevents_publication() {
        let mut lifecycle = crate::lifecycle::tests::host("run-lost-settlement", 1, Harness::Echo, Boot::Works);
        let mut host = host("lost-settlement");
        let dir = lifecycle.overlay("session-9");
        let dir = dir.parent().expect("session directory");
        std::fs::create_dir_all(dir.parent().expect("lifecycle directory")).expect("lifecycle directory");
        std::fs::write(dir, "a file where the session directory goes").expect("block directory removal");
        let commands = routed(&lifecycle);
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
    }

    #[tokio::test(start_paused = true)]
    async fn a_torn_down_box_keeps_its_record_until_its_box_gone_is_stored() {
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
        host.restart();
        assert_eq!(host.waiting(), ["BoxGone"]);
        assert_eq!(
            lifecycle.standing().boxes.len(),
            1,
            "the end is on disk before the record goes"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(lifecycle.standing().boxes.is_empty(), "the saved end drops the record");
    }

    #[tokio::test(start_paused = true)]
    async fn a_box_that_dies_at_its_resume_has_turn_failed_then_box_gone_on_disk_before_its_record_goes() {
        let mut lifecycle = crate::lifecycle::tests::host("run-save-resume", 1, Harness::Echo, Boot::DiesAtResume);
        lifecycle.turn("turn-1", "session-1", "one", Vec::new());
        lifecycle.settle_until("complete 1").await;
        lifecycle.hold_saves();
        lifecycle.turn("turn-2", "session-1", "two", Vec::new());
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert_eq!(lifecycle.standing().boxes.len(), 1, "the record waits for the save");

        let mut host = host("save-resume");
        assert!(store_unsent(&mut host.channel, &mut lifecycle.received, &lifecycle.commands).is_ok());
        host.restart();
        assert_eq!(host.waiting(), ["TurnFailed", "BoxGone"]);
        assert_eq!(
            lifecycle.standing().boxes.len(),
            1,
            "both messages are on disk before the record goes"
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(lifecycle.standing().boxes.is_empty(), "the saved end drops the record");
    }

    #[tokio::test(start_paused = true)]
    async fn a_box_lost_at_startup_keeps_its_record_until_its_box_gone_is_stored_and_a_duplicate_tap_is_dropped_at_once(
    ) {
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
        host.restart();
        assert!(host
            .channel
            .waiting()
            .any(|message| message["boxId"] == "box-session-2"));
        let duplicate_frames: Vec<_> = host
            .channel
            .waiting()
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
}
