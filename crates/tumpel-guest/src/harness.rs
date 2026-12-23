use std::collections::VecDeque;
use std::fs::File;
use std::hash::{BuildHasher, RandomState};
use std::io::{BufRead, BufReader, ErrorKind, Read, Write};
use std::num::NonZeroU32;
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Component, Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use chrono::{DateTime, SecondsFormat, TimeDelta, Utc};
use rustix::time::{clock_gettime, ClockId};
use serde_json::{json, Value};
use tumpel_guest::credential_file::CredentialRedaction;
use tumpel_guest::disk::{self, Space};
use tumpel_guest::{credential_file, encode, snapshot, Decoder};
use tumpel_protocol::types::{
    ChannelDispatchGrant, ChannelDispatchVariable, ChannelSnapshotCapture, ChannelTurnSteer, ChannelTurnSteerDelivered,
    ChannelTurnSteerDeliveredType, EntityId, GuestHarness, GuestHarnessProtocol, GuestInput, GuestMessage, GuestMetric,
    GuestSnapshotCapture, GuestSnapshotFailed, GuestSnapshotFailedType, GuestSnapshotFailureReason,
    GuestSnapshotWritten, GuestSnapshotWrittenType, GuestTurnEnd, GuestTurnEndReason, GuestTurnEndType, GuestTurnLine,
    GuestTurnLineType, GuestTurnRepositoryCloneFailed, GuestTurnRepositoryCloneFailedType, GuestTurnRepositoryReady,
    GuestTurnRepositoryReadyType, GuestTurnStart, LongText, Sequence,
};

use crate::change::Counting;
use crate::connectors;
use crate::forwarder::{self, Forwarder};
use crate::memory::{Memory, Meter};
use crate::repository;
use crate::usage::{self, Spend, Tokens, Usage};

const STATE_DIR: &str = "/var/lib/tumpel";
const WORK_DIR: &str = "/var/lib/tumpel/work";
const SNAPSHOT_DIR: &str = "/rom/overlay/snapshot";
const HOST_POLL_MILLISECONDS: i32 = 200;
const LINE_SEQ_FILE: &str = "/var/lib/tumpel/line-seq";
const STARTED_FILE: &str = "/var/lib/tumpel/harness-started";
const CODEX_THREAD_FILE: &str = "/var/lib/tumpel/codex-thread";
const ANTIGRAVITY_CONVERSATION_FILE: &str = "/var/lib/tumpel/antigravity-conversation";
const VIBE_SESSION_FILE: &str = "/var/lib/tumpel/vibe-session";
const CODEX_USAGE_FILE: &str = "/var/lib/tumpel/codex-usage.json";
const WRITTEN_FILE: &str = "/var/lib/tumpel/persona-files.json";
const SETUP_PROGRAM: &str = "/opt/tumpel/prebuild.mjs";
const GH_DIR: &str = "/var/lib/tumpel/bin";
const GH_WRAPPER: &str = "/var/lib/tumpel/bin/gh";
const BOX_DISK: &str = "/";
const DRIVE: &str = "/rom/overlay";
const OVERLAY_UPPER: &str = "/rom/overlay/upper";
const CONSTRAINTS_FILE: &str = "/etc/claude-code/CLAUDE.md";
pub const STDERR_TAIL: usize = 4096;
const STDERR_CLOSE_LIMIT: Duration = Duration::from_secs(5);
const MEMORY_USED: (&str, &str, &str) = (
    "turn.memory.used",
    "MiB",
    "Most memory in use in the box during a turn, without the file cache the kernel can give back",
);

enum Output {
    Line(String),
    Closed,
    Exited(libc::pid_t),
    HostGone(u64, String),
    Cancelled(u64),
    Steer(u64, ChannelTurnSteer),
}

struct HostWatch {
    done: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<Decoder>>,
}

impl HostWatch {
    fn watch(
        host: BorrowedFd<'_>,
        mut decoder: Decoder,
        sender: mpsc::Sender<Output>,
        turn: u64,
        turn_id: EntityId,
    ) -> Result<Self, String> {
        let host = File::from(
            host.try_clone_to_owned()
                .map_err(|error| format!("watching the host connection: {error}"))?,
        );
        let done = Arc::new(AtomicBool::new(false));
        let watching = Arc::clone(&done);
        let thread = std::thread::spawn(move || {
            let mut poll = libc::pollfd {
                fd: host.as_raw_fd(),
                events: libc::POLLIN | libc::POLLRDHUP,
                revents: 0,
            };
            let mut buffer = [0u8; 4096];
            while !watching.load(Ordering::Relaxed) {
                if unsafe { libc::poll(&raw mut poll, 1, HOST_POLL_MILLISECONDS) } <= 0 || poll.revents == 0 {
                    continue;
                }
                if watching.load(Ordering::Relaxed) {
                    break;
                }
                let read = match (&host).read(&mut buffer) {
                    Ok(0) => {
                        let _ = sender.send(Output::HostGone(turn, "the host hung up".to_string()));
                        break;
                    }
                    Ok(read) => read,
                    Err(error) => {
                        let _ = sender.send(Output::HostGone(turn, format!("reading from the host failed: {error}")));
                        break;
                    }
                };
                decoder.push(&buffer[..read]);
                loop {
                    match decoder.take::<GuestInput>() {
                        Ok(None) => break,
                        Ok(Some(GuestInput::GuestTurnCancel(cancel))) if cancel.turn_id == turn_id => {
                            let _ = sender.send(Output::Cancelled(turn));
                        }
                        Ok(Some(GuestInput::ChannelTurnSteer(steer))) if steer.turn_id == turn_id => {
                            let _ = sender.send(Output::Steer(turn, steer));
                        }
                        Ok(Some(GuestInput::Unrecognised(_))) => tumpel_guest::update_required(),
                        Ok(Some(_)) => {}
                        Err(error) => {
                            let _ = sender.send(Output::HostGone(turn, format!("the host sent {error}")));
                            return decoder;
                        }
                    }
                }
            }
            decoder
        });
        Ok(Self {
            done,
            thread: Some(thread),
        })
    }

    fn finish(mut self) -> Result<Decoder, String> {
        self.done.store(true, Ordering::Relaxed);
        match self.thread.take().map(std::thread::JoinHandle::join) {
            Some(Ok(decoder)) => Ok(decoder),
            _ => Err("watching the host connection panicked".to_string()),
        }
    }
}

impl Drop for HostWatch {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

struct Harness {
    child: Child,
    stdin: Box<dyn Write + Send>,
    output: Receiver<Output>,
    sender: mpsc::Sender<Output>,
    stderr: Arc<Mutex<VecDeque<u8>>>,
    stderr_closed: Receiver<()>,
    launch: Launch,
    stop_signal: libc::c_int,
}

#[derive(Debug, PartialEq, Eq)]
struct Launch {
    model: Option<String>,
    variables: u64,
    files: u64,
    tools: u64,
    connectors: Vec<(String, String)>,
}

fn launch(keys: &RandomState, start: &GuestTurnStart) -> Launch {
    let mut variables = turn_environment(start);
    variables.sort_unstable();
    let mut files: Vec<(&str, &str)> = start
        .files
        .iter()
        .map(|file| (file.path.as_str(), file.digest.as_str()))
        .chain(
            start
                .files_with_media_type
                .iter()
                .map(|file| (file.path.as_str(), file.digest.as_str())),
        )
        .collect();
    files.sort_unstable();
    Launch {
        model: start.model.as_ref().map(ToString::to_string),
        variables: keys.hash_one(&variables),
        files: keys.hash_one(&files),
        tools: keys.hash_one(
            start
                .tools
                .iter()
                .map(|tool| (tool.name.as_str(), tool.digest.as_str()))
                .collect::<Vec<_>>(),
        ),
        connectors: connectors::servers(&start.credential.connectors),
    }
}

fn image_environment(config: &GuestHarness) -> Vec<(String, String)> {
    let image = &config.environment;
    [("PATH", &*image.path), ("HOME", &*image.home), ("LANG", &*image.lang)]
        .into_iter()
        .map(|(name, value)| (name.to_string(), value.clone()))
        .collect()
}

fn setup_environment(config: &GuestHarness, start: &GuestTurnStart) -> Vec<(String, String)> {
    let credential = start
        .credential
        .variables
        .iter()
        .map(|variable| (variable.name.to_string(), variable.value.to_string()));
    image_environment(config).into_iter().chain(credential).collect()
}

fn by_account(start: &GuestTurnStart) -> bool {
    !start.credential.git_hub_accounts.is_empty()
}

fn environment(config: &GuestHarness, start: &GuestTurnStart, forwarder: &Forwarder) -> Vec<(String, String)> {
    let routed = by_account(start);
    let token_url = start
        .credential
        .connectors
        .iter()
        .any(|connector| connector.connector_id.as_str() == forwarder::TUMPEL_CONNECTOR_ID)
        .then(|| ("TUMPEL_TOKEN_URL".to_string(), forwarder.token_route()));
    let github_url = routed.then(|| (repository::GITHUB_URL.to_string(), forwarder.github_route()));
    image_environment(config)
        .into_iter()
        .map(|(name, value)| match name.as_str() {
            "PATH" if routed => (name, format!("{GH_DIR}:{value}")),
            _ => (name, value),
        })
        .chain(
            config
                .fixed_variables
                .iter()
                .map(|variable| (variable.name.to_string(), variable.value.to_string())),
        )
        .chain(turn_environment(start))
        .chain(connectors::variables(
            &config.protocol,
            &start.credential.connectors,
            forwarder,
        ))
        .chain(token_url)
        .chain(github_url)
        .collect()
}

fn turn_environment(start: &GuestTurnStart) -> Vec<(String, String)> {
    let variables = &start.credential.variables;
    let mut environment = vec![("IS_SANDBOX".to_string(), "1".to_string())];
    environment.extend(
        variables
            .iter()
            .map(|variable| (variable.name.to_string(), variable.value.to_string())),
    );
    let token = variables
        .iter()
        .find(|variable| variable.name.as_str() == repository::TOKEN)
        .map(|variable| variable.value.as_str());
    environment.extend(repository::git_environment(
        &start.git_author_name,
        &start.git_author_email,
        token,
        by_account(start),
    ));
    environment
}

fn home_path(home: &Path, path: &str) -> Result<PathBuf, String> {
    let relative = Path::new(path);
    if !relative
        .components()
        .all(|component| matches!(component, Component::Normal(_)))
    {
        return Err(format!(
            "persona file {path} is not a plain path under the harness home; the harness catalog lists the accepted paths"
        ));
    }
    Ok(home.join(relative))
}

fn write_files(home: &Path, start: &GuestTurnStart, previous: &[String]) -> Result<Vec<String>, String> {
    let legacy = start.files.iter().map(|file| (&file.path, &file.content, false));
    let typed = start.files_with_media_type.iter().map(|file| {
        (
            &file.path,
            &file.content,
            tumpel_guest::persona_file_is_text(&file.media_type),
        )
    });
    let mut written = Vec::with_capacity(start.files.len() + start.files_with_media_type.len());
    for (path, content, text) in legacy.chain(typed) {
        let target = home_path(home, path)?;
        let bytes = if text {
            std::borrow::Cow::Borrowed(content.as_bytes())
        } else {
            std::borrow::Cow::Owned(
                STANDARD
                    .decode(content.as_bytes())
                    .map_err(|error| format!("persona file {path} is not base64: {error}"))?,
            )
        };
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|error| format!("creating {}: {error}", parent.display()))?;
        }
        std::fs::write(&target, bytes).map_err(|error| format!("writing {}: {error}", target.display()))?;
        written.push(path.to_string());
    }
    for stale in previous.iter().filter(|path| !written.contains(path)) {
        let target = home_path(home, stale)?;
        match std::fs::remove_file(&target) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(format!("deleting {}: {error}", target.display()))
            }
            _ => {}
        }
    }
    Ok(written)
}

fn read_written() -> Result<Vec<String>, String> {
    match std::fs::read_to_string(WRITTEN_FILE) {
        Ok(text) => {
            serde_json::from_str(&text).map_err(|error| format!("{WRITTEN_FILE} holds no list of paths: {error}"))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(format!("reading {WRITTEN_FILE}: {error}")),
    }
}

fn reuses(running: Option<&Launch>, wanted: &Launch) -> bool {
    running == Some(wanted)
}

impl Harness {
    fn stop_group(&self) -> Result<(), String> {
        let pid = libc::pid_t::try_from(self.child.id())
            .map_err(|error| format!("the harness runs as process {} beyond pid_t: {error}", self.child.id()))?;
        if self.stop_signal != libc::SIGKILL {
            unsafe { libc::kill(-pid, self.stop_signal) };
            exited(pid);
        }
        unsafe { libc::kill(-pid, libc::SIGKILL) };
        Ok(())
    }

    fn stderr_tail(&self) -> String {
        if self.stderr_closed.recv_timeout(STDERR_CLOSE_LIMIT) == Err(mpsc::RecvTimeoutError::Timeout) {
            eprintln!("tumpel-guest: a process still holds standard error after {STDERR_CLOSE_LIMIT:?}, so the error holds what was read by then");
        }
        let tail = self.stderr.lock().map(|tail| tail.iter().copied().collect::<Vec<u8>>());
        String::from_utf8_lossy(&tail.unwrap_or_default()).trim().to_string()
    }

    fn discard_leftovers(&self, protocol: &GuestHarnessProtocol, turn_id: &str) {
        let discarded: usize = std::iter::from_fn(|| match self.output.try_recv() {
            Ok(Output::Line(text)) => Some(usize::from(!skips(protocol, &text))),
            Ok(Output::Steer(..)) => Some(0),
            _ => None,
        })
        .sum();
        if discarded != 0 {
            eprintln!("tumpel-guest: turn {turn_id} discarded {discarded} harness lines written after the previous turn ended");
        }
    }

    fn write(&mut self, what: &str, input: &str) -> Result<(), Ending> {
        self.stdin
            .write_all(input.as_bytes())
            .and_then(|()| self.stdin.flush())
            .map_err(|error| {
                ended(
                    GuestTurnEndReason::HarnessExited,
                    format!("writing the {what} failed: {error}; {}", self.stderr_tail()),
                )
            })
    }

    fn receive(&self, turn: u64) -> Result<Output, mpsc::RecvError> {
        loop {
            let output = self.output.recv()?;
            if !matches!(output, Output::HostGone(of, _) | Output::Cancelled(of) | Output::Steer(of, _) if of != turn) {
                return Ok(output);
            }
        }
    }

    fn stop(mut self) {
        let _ = self.stop_group();
        let _ = self.child.wait();
    }
}

pub struct GuestState {
    config: GuestHarness,
    home: PathBuf,
    keys: RandomState,
    harness: Option<Harness>,
    credential: Option<(PathBuf, String)>,
    last_line_seq: i64,
    turn_ends: Option<Instant>,
    frozen: Option<File>,
    from_host: Decoder,
    markers: u64,
    memory: Memory,
    forwarder: Forwarder,
    caches_masked: bool,
    pi_config_mounted: bool,
    prebuild_started: bool,
    redaction: fn(&ChannelDispatchGrant, Option<&str>) -> Result<CredentialRedaction, String>,
    handed_out: Vec<ChannelDispatchVariable>,
    setup_program: PathBuf,
    constraints_file: PathBuf,
}

fn read_line_seq() -> Result<i64, String> {
    match std::fs::read_to_string(LINE_SEQ_FILE) {
        Ok(text) => text
            .trim()
            .parse()
            .map_err(|error| format!("{LINE_SEQ_FILE} holds no line count: {error}")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(format!("reading {LINE_SEQ_FILE}: {error}")),
    }
}

fn spawn_reader(stream: impl Read + Send + 'static, sender: mpsc::Sender<Output>) {
    std::thread::spawn(move || {
        for line in BufReader::new(stream).lines() {
            let Ok(line) = line else { break };
            if sender.send(Output::Line(line)).is_err() {
                return;
            }
        }
        let _ = sender.send(Output::Closed);
    });
}

fn exited(pid: libc::pid_t) -> bool {
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let waited = unsafe {
        libc::waitid(
            libc::P_PID,
            pid.unsigned_abs(),
            &raw mut info,
            libc::WEXITED | libc::WNOWAIT,
        )
    };
    waited == 0
}

fn spawn_waiter(pid: libc::pid_t, sender: mpsc::Sender<Output>) {
    std::thread::spawn(move || {
        if exited(pid) {
            let _ = sender.send(Output::Exited(pid));
        }
    });
}

fn spawn_tail(mut stream: impl Read + Send + 'static, tail: Arc<Mutex<VecDeque<u8>>>) -> Receiver<()> {
    let (open, closed) = mpsc::channel();
    std::thread::spawn(move || {
        let _open = open;
        let mut buffer = [0u8; 1024];
        while let Ok(read) = stream.read(&mut buffer) {
            if read == 0 {
                return;
            }
            let Ok(mut tail) = tail.lock() else { return };
            tail.extend(&buffer[..read]);
            let excess = tail.len().saturating_sub(STDERR_TAIL);
            tail.drain(..excess);
        }
    });
    closed
}

fn user_message(prompt: &str) -> Value {
    json!({
        "type": "user",
        "message": { "role": "user", "content": [{ "type": "text", "text": prompt }] }
    })
}

struct Steer {
    id: EntityId,
    echoed: bool,
    delivered: bool,
    over: bool,
}

#[derive(Default)]
struct Steers {
    written: Vec<Steer>,
    prompt_answered: bool,
    result_due: bool,
}

impl Steers {
    fn find(&mut self, id: Option<&Value>) -> Option<&mut Steer> {
        let id = id?.as_str()?;
        self.written.iter_mut().find(|steer| steer.id.as_str() == id)
    }

    fn input(&mut self, steer: &ChannelTurnSteer) -> String {
        self.written.push(Steer {
            id: steer.steer_id.clone(),
            echoed: false,
            delivered: false,
            over: false,
        });
        let mut message = user_message(&format!("The person steering this turn says:\n\n{}", *steer.prompt));
        message["uuid"] = json!(steer.steer_id);
        format!("{message}\n")
    }

    fn read(&mut self, line: &str) -> Vec<EntityId> {
        if self.written.iter().all(|steer| steer.over) {
            return Vec::new();
        }
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return Vec::new();
        };
        match record_type(&value) {
            Some("command_lifecycle") => {
                let state = value.get("state").and_then(Value::as_str);
                if let Some(steer) = self.find(value.get("command_uuid")) {
                    steer.over |= matches!(state, Some("completed" | "cancelled" | "discarded" | "refused"));
                    self.result_due |= state == Some("started");
                }
            }
            Some("result") => {
                for id in value
                    .get("user_message_uuids")
                    .and_then(Value::as_array)
                    .into_iter()
                    .flatten()
                {
                    if let Some(steer) = self.find(Some(id)) {
                        steer.over = true;
                    }
                }
            }
            Some("user") if replayed(&value) => {
                if let Some(steer) = self.find(value.get("uuid")) {
                    steer.echoed = true;
                }
            }
            Some("assistant") if value.get("parent_tool_use_id").is_none_or(Value::is_null) => {
                return self
                    .written
                    .iter_mut()
                    .filter(|steer| steer.echoed && !steer.over && !steer.delivered)
                    .map(|steer| {
                        steer.delivered = true;
                        steer.id.clone()
                    })
                    .collect();
            }
            _ => {}
        }
        Vec::new()
    }

    fn end_turn(&mut self, protocol: &GuestHarnessProtocol, line: &str) -> bool {
        if ends_turn(protocol, line) {
            self.prompt_answered = true;
            self.result_due = false;
        }
        self.prompt_answered && !self.result_due && self.written.iter().all(|steer| steer.over)
    }

    fn echoes_prompt(&mut self, line: &str) -> bool {
        let Ok(value) = serde_json::from_str::<Value>(line) else {
            return false;
        };
        replayed(&value)
            && value.pointer("/message/content").is_some_and(Value::is_array)
            && self.find(value.get("uuid")).is_none()
    }
}

fn replayed(value: &Value) -> bool {
    value.get("isReplay").and_then(Value::as_bool) == Some(true)
}

fn pi_prompt(prompt: &str) -> String {
    format!(
        "{}\n{}\n",
        json!({ "type": "set_auto_retry", "enabled": false }),
        json!({ "type": "prompt", "message": prompt })
    )
}

const PI_DELTAS: [&str; 2] = ["message_update", "tool_execution_update"];

fn per_turn(protocol: &GuestHarnessProtocol) -> bool {
    matches!(
        protocol,
        GuestHarnessProtocol::PromptOnStdin
            | GuestHarnessProtocol::VibeStreaming
            | GuestHarnessProtocol::CodexExecJson
            | GuestHarnessProtocol::GeminiStreamJson
            | GuestHarnessProtocol::AntigravityStreamJson
    )
}

fn codex_thread(value: &Value) -> Option<&str> {
    (record_type(value) == Some("thread.started"))
        .then(|| value.get("thread_id").and_then(Value::as_str))
        .flatten()
}

fn session_file(protocol: &GuestHarnessProtocol) -> Option<&'static str> {
    match protocol {
        GuestHarnessProtocol::CodexExecJson => Some(CODEX_THREAD_FILE),
        GuestHarnessProtocol::VibeStreaming => Some(VIBE_SESSION_FILE),
        GuestHarnessProtocol::AntigravityStreamJson => Some(ANTIGRAVITY_CONVERSATION_FILE),
        GuestHarnessProtocol::ClaudeStreamJson
        | GuestHarnessProtocol::PiRpc
        | GuestHarnessProtocol::PromptOnStdin
        | GuestHarnessProtocol::GeminiStreamJson
        | GuestHarnessProtocol::ShellLines
        | GuestHarnessProtocol::Unrecognised(_) => None,
    }
}

fn harness_session<'a>(protocol: &GuestHarnessProtocol, line: &'a Value) -> Option<&'a str> {
    match protocol {
        GuestHarnessProtocol::CodexExecJson => codex_thread(line),
        GuestHarnessProtocol::VibeStreaming => line.get("sessionId").and_then(Value::as_str),
        GuestHarnessProtocol::AntigravityStreamJson => match line.get("event").and_then(Value::as_str) {
            Some("init") => line.get("conversation_id"),
            Some("result") => line.pointer("/result/conversation_id"),
            _ => None,
        }
        .and_then(Value::as_str)
        .filter(|id| !id.is_empty()),
        GuestHarnessProtocol::ClaudeStreamJson
        | GuestHarnessProtocol::PiRpc
        | GuestHarnessProtocol::PromptOnStdin
        | GuestHarnessProtocol::GeminiStreamJson
        | GuestHarnessProtocol::ShellLines
        | GuestHarnessProtocol::Unrecognised(_) => None,
    }
}

fn record_session(protocol: &GuestHarnessProtocol, line: &str) -> Result<(), String> {
    let Some(file) = session_file(protocol) else {
        return Ok(());
    };
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return Ok(());
    };
    let Some(session) = harness_session(protocol, &value) else {
        return Ok(());
    };
    if read_session(protocol)?.as_deref() == Some(session) {
        return Ok(());
    }
    std::fs::write(file, session).map_err(|error| format!("writing {file}: {error}"))
}

fn read_session(protocol: &GuestHarnessProtocol) -> Result<Option<String>, String> {
    let Some(file) = session_file(protocol) else {
        return Ok(None);
    };
    match std::fs::read_to_string(file) {
        Ok(session) => Ok(Some(session)),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(format!("reading {file}: {error}")),
    }
}

#[derive(serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct CodexTotal {
    thread_id: String,
    tokens: Tokens,
}

fn codex_turn_usage(total: Usage) -> Result<Usage, String> {
    let Some(thread_id) = read_session(&GuestHarnessProtocol::CodexExecJson)? else {
        return Ok(total);
    };
    let previous = match std::fs::read_to_string(CODEX_USAGE_FILE) {
        Ok(text) => Some(
            serde_json::from_str::<CodexTotal>(&text)
                .map_err(|error| format!("{CODEX_USAGE_FILE} holds no Codex token total: {error}"))?,
        ),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        Err(error) => return Err(format!("reading {CODEX_USAGE_FILE}: {error}")),
    };
    let since = previous
        .filter(|previous| previous.thread_id == thread_id)
        .map_or(total.tokens, |previous| total.tokens.since(previous.tokens));
    let stored = CodexTotal {
        thread_id,
        tokens: total.tokens,
    };
    std::fs::write(
        CODEX_USAGE_FILE,
        serde_json::to_vec(&stored).map_err(|error| error.to_string())?,
    )
    .map_err(|error| format!("writing {CODEX_USAGE_FILE}: {error}"))?;
    Ok(Usage {
        tokens: since,
        cost: total.cost,
    })
}

fn effort_setting(protocol: &GuestHarnessProtocol) -> Option<(&'static str, &'static str)> {
    match protocol {
        GuestHarnessProtocol::ClaudeStreamJson => Some((".claude/settings.json", "/env/CLAUDE_CODE_EFFORT_LEVEL")),
        GuestHarnessProtocol::PiRpc => Some((".pi/agent/settings.json", "/defaultThinkingLevel")),
        GuestHarnessProtocol::PromptOnStdin => Some((".config/opencode/opencode.json", "/agent/build/variant")),
        GuestHarnessProtocol::CodexExecJson
        | GuestHarnessProtocol::VibeStreaming
        | GuestHarnessProtocol::GeminiStreamJson
        | GuestHarnessProtocol::AntigravityStreamJson
        | GuestHarnessProtocol::ShellLines
        | GuestHarnessProtocol::Unrecognised(_) => None,
    }
}

fn persona_effort(
    protocol: &GuestHarnessProtocol,
    home: &Path,
    persona_files: &[&str],
) -> Result<Option<String>, String> {
    let Some((path, key)) = effort_setting(protocol).filter(|(path, _)| persona_files.contains(path)) else {
        return Ok(None);
    };
    let target = home.join(path);
    let text = std::fs::read(&target).map_err(|error| format!("reading {}: {error}", target.display()))?;
    let Ok(settings) = serde_json::from_slice::<Value>(&text) else {
        return Ok(None);
    };
    Ok(settings.pointer(key).and_then(Value::as_str).map(ToString::to_string))
}

fn with_effort(
    protocol: &GuestHarnessProtocol,
    mut arguments: Vec<String>,
    effort: Option<String>,
) -> Result<Vec<String>, String> {
    let Some(effort) = effort else {
        return Ok(arguments);
    };
    match protocol {
        GuestHarnessProtocol::ClaudeStreamJson => {
            let settings = arguments
                .iter_mut()
                .skip_while(|argument| argument.as_str() != "--settings")
                .nth(1)
                .ok_or(
                    "the harness command in guest.json passes no --settings value for the persona's effort to join",
                )?;
            let mut merged: Value = serde_json::from_str(settings)
                .map_err(|error| format!("the --settings value in guest.json is not JSON: {error}"))?;
            merged["env"]["CLAUDE_CODE_EFFORT_LEVEL"] = Value::String(effort);
            *settings = merged.to_string();
        }
        GuestHarnessProtocol::PiRpc => arguments.extend(["--thinking".to_string(), effort]),
        GuestHarnessProtocol::PromptOnStdin => arguments.push(format!("--variant={effort}")),
        _ => {}
    }
    Ok(arguments)
}

fn turn_arguments(
    protocol: &GuestHarnessProtocol,
    start: &GuestTurnStart,
    started: bool,
    session: Option<&str>,
    forwarder: &Forwarder,
) -> Result<Vec<String>, String> {
    let model: Vec<String> = start
        .model
        .iter()
        .flat_map(|model| ["--model".to_string(), model.to_string()])
        .collect();
    let connectors = connectors::arguments(protocol, &start.credential.connectors, forwarder);
    Ok(match protocol {
        GuestHarnessProtocol::Unrecognised(_) => {
            tumpel_guest::update_required();
            return Err(tumpel_guest::UPDATE_REQUIRED.to_string());
        }
        GuestHarnessProtocol::ShellLines => Vec::new(),
        GuestHarnessProtocol::CodexExecJson => {
            if start.credential.arguments.is_empty() {
                return Err("the turn's credential names no Codex model provider; grant the persona's secret set a credential the Codex catalog entry lists".to_string());
            }
            let mut arguments = model;
            arguments.extend(start.credential.arguments.iter().map(ToString::to_string));
            arguments.extend(connectors);
            if let Some(thread) = session {
                arguments.extend(["resume".to_string(), thread.to_string()]);
            }
            arguments
        }
        GuestHarnessProtocol::AntigravityStreamJson => {
            let mut arguments = model;
            arguments.extend(start.credential.arguments.iter().map(ToString::to_string));
            if let Some(conversation) = session {
                arguments.extend(["--conversation".to_string(), conversation.to_string()]);
            }
            arguments
        }
        GuestHarnessProtocol::GeminiStreamJson => {
            let mut arguments = model;
            if started {
                arguments.extend(["--resume".to_string(), "latest".to_string()]);
            }
            arguments
        }
        GuestHarnessProtocol::ClaudeStreamJson
        | GuestHarnessProtocol::PiRpc
        | GuestHarnessProtocol::PromptOnStdin
        | GuestHarnessProtocol::VibeStreaming => {
            let continues = if *protocol == GuestHarnessProtocol::VibeStreaming {
                session.is_some()
            } else {
                started
            };
            let mut arguments = Vec::new();
            if !continues || *protocol != GuestHarnessProtocol::VibeStreaming {
                arguments.extend(model);
            }
            if *protocol == GuestHarnessProtocol::VibeStreaming {
                arguments.extend(["--output-dir".to_string(), usage::VIBE_EXPORT_DIR.to_string()]);
            }
            if continues {
                arguments.push("--continue".to_string());
            }
            if *protocol == GuestHarnessProtocol::ClaudeStreamJson {
                arguments.push("--replay-user-messages".to_string());
            }
            arguments.extend(connectors);
            arguments
        }
    })
}

fn record_type(value: &Value) -> Option<&str> {
    value.get("type").and_then(Value::as_str)
}

fn pi_retry_off(value: &Value) -> bool {
    value.get("command").and_then(Value::as_str) == Some("set_auto_retry")
        && value.get("success").and_then(Value::as_bool) == Some(true)
}

fn claude_thinking_tokens(value: &Value) -> bool {
    record_type(value) == Some("system") && value.get("subtype").and_then(Value::as_str) == Some("thinking_tokens")
}

fn skips(protocol: &GuestHarnessProtocol, line: &str) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return false;
    };
    match protocol {
        GuestHarnessProtocol::Unrecognised(_) => {
            tumpel_guest::update_required();
            false
        }
        GuestHarnessProtocol::PiRpc => {
            record_type(&value).is_some_and(|kind| PI_DELTAS.contains(&kind)) || pi_retry_off(&value)
        }
        GuestHarnessProtocol::ClaudeStreamJson => {
            claude_thinking_tokens(&value) || record_type(&value) == Some("command_lifecycle")
        }
        GuestHarnessProtocol::CodexExecJson => record_type(&value) == Some("item.updated"),
        GuestHarnessProtocol::ShellLines
        | GuestHarnessProtocol::PromptOnStdin
        | GuestHarnessProtocol::VibeStreaming
        | GuestHarnessProtocol::GeminiStreamJson
        | GuestHarnessProtocol::AntigravityStreamJson => false,
    }
}

const ANTHROPIC_CREDENTIALS: [&str; 2] = ["ANTHROPIC_API_KEY", "CLAUDE_CODE_OAUTH_TOKEN"];

fn priced_by_anthropic(start: &GuestTurnStart) -> bool {
    start
        .credential
        .variables
        .iter()
        .any(|variable| ANTHROPIC_CREDENTIALS.contains(&variable.name.as_str()))
}

fn without_list_price(line: String) -> String {
    let Ok(mut value) = serde_json::from_str::<Value>(&line) else {
        return line;
    };
    if record_type(&value) != Some("result") {
        return line;
    }
    let Some(result) = value.as_object_mut() else {
        return line;
    };
    result.remove("total_cost_usd");
    for field in ["modelUsage", "model_usage_since_last_result"] {
        if let Some(models) = result.get_mut(field).and_then(Value::as_object_mut) {
            for usage in models.values_mut().filter_map(Value::as_object_mut) {
                usage.remove("costUSD");
            }
        }
    }
    value.to_string()
}

fn pi_prompt_settled(value: &Value) -> bool {
    value.get("command").and_then(Value::as_str) == Some("prompt")
        && (value.get("success").and_then(Value::as_bool) != Some(true)
            || value.pointer("/data/disposition").and_then(Value::as_str) == Some("handled"))
}

fn ends_turn(protocol: &GuestHarnessProtocol, line: &str) -> bool {
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return false;
    };
    match (protocol, record_type(&value)) {
        (GuestHarnessProtocol::ClaudeStreamJson, Some("result"))
        | (GuestHarnessProtocol::PiRpc, Some("agent_settled")) => true,
        (GuestHarnessProtocol::PiRpc, Some("response")) => pi_prompt_settled(&value),
        _ => false,
    }
}

fn answers_no_prompt(protocol: &GuestHarnessProtocol, line: &str) -> bool {
    if *protocol != GuestHarnessProtocol::ClaudeStreamJson {
        return false;
    }
    let Ok(value) = serde_json::from_str::<Value>(line) else {
        return false;
    };
    let failed = value.get("is_error").and_then(Value::as_bool) == Some(true)
        || value
            .get("subtype")
            .and_then(Value::as_str)
            .is_some_and(|subtype| subtype.starts_with("error"));
    record_type(&value) == Some("result")
        && !failed
        && value.pointer("/origin/kind").and_then(Value::as_str) == Some("task-notification")
}

enum Ending {
    Turn {
        reason: GuestTurnEndReason,
        detail: String,
        metrics: Vec<GuestMetric>,
        plan_limit_resets_at: Option<DateTime<Utc>>,
        warning: Option<String>,
    },
    Clone(repository::CloneFailure),
}

fn ended(reason: GuestTurnEndReason, detail: impl Into<String>) -> Ending {
    Ending::Turn {
        reason,
        detail: detail.into(),
        metrics: Vec::new(),
        plan_limit_resets_at: None,
        warning: None,
    }
}

fn constraints(memory_mib: u64, disk_mib: u64, cpus: usize, turn_seconds: Option<NonZeroU32>) -> String {
    let limit = turn_seconds.map_or_else(String::new, |seconds| format!("- Turn time limit: {seconds} seconds\n"));
    format!(
        "# Box limits\n\n- Memory: {memory_mib} MiB\n- Disk: {disk_mib} MiB\n- CPUs: {cpus}\n{limit}\nA turn fails BoxDiskFull when the harness fails on a full disk and otherwise completes with a warning; it fails HarnessOutOfMemory when memory runs out and TurnTimedOut past its time limit.\n"
    )
}

fn write_constraints(file: &Path, memory_mib: u64, turn_seconds: Option<NonZeroU32>) -> Result<(), String> {
    let disk = disk::space(Path::new(BOX_DISK))?;
    let cpus = std::thread::available_parallelism().map_err(|error| format!("counting the box's CPUs: {error}"))?;
    let note = constraints(memory_mib, disk.total_mib, cpus.get(), turn_seconds);
    match std::fs::read_to_string(file) {
        Ok(written) if written == note => return Ok(()),
        Err(error) if error.kind() != ErrorKind::NotFound => {
            return Err(format!("reading {}: {error}", file.display()));
        }
        _ => {}
    }
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir).map_err(|error| format!("creating {}: {error}", dir.display()))?;
    }
    std::fs::write(file, note).map_err(|error| format!("writing {}: {error}", file.display()))
}

#[derive(Default)]
struct Notices {
    prebuild: Option<String>,
    setup: Option<String>,
}

fn turn_prompt(prompt: &str, ends_at: Option<DateTime<Utc>>, notices: &Notices) -> String {
    let ends = ends_at.map(|ends_at| {
        format!(
            "This turn ends at {}. Run `date -u` to see how much time is left.\n\n",
            ends_at.to_rfc3339_opts(SecondsFormat::Secs, true)
        )
    });
    ends.into_iter()
        .chain(
            [&notices.prebuild, &notices.setup]
                .into_iter()
                .flatten()
                .map(|notice| format!("{notice}\n\n")),
        )
        .chain([prompt.to_string()])
        .collect()
}

fn end_frame(
    start: &GuestTurnStart,
    last_line_seq: i64,
    credential_file: Option<String>,
    ending: Ending,
    redact: impl Fn(&str) -> String,
) -> Result<GuestMessage, String> {
    Ok(match ending {
        Ending::Turn {
            reason,
            detail,
            metrics,
            plan_limit_resets_at,
            warning,
        } => GuestTurnEnd {
            credential_file: credential_file
                .map(TryInto::try_into)
                .transpose()
                .map_err(|error| format!("the credential file the harness left: {error}"))?,
            detail: tumpel_guest::tail(&redact(&detail), 16384)
                .try_into()
                .map_err(|error| format!("the turn end detail: {error}"))?,
            last_line_seq: Sequence(last_line_seq),
            metrics,
            plan_limit_resets_at: plan_limit_resets_at.map(|reset| reset.fixed_offset()),
            reason,
            turn_id: start.turn_id.clone(),
            type_: GuestTurnEndType::TurnEnd,
            warning: warning
                .map(|warning| tumpel_guest::tail(&redact(&warning), 16384).try_into())
                .transpose()
                .map_err(|error| format!("the turn warning: {error}"))?,
        }
        .into(),
        Ending::Clone(failure) => GuestTurnRepositoryCloneFailed {
            cause: failure.cause,
            detail: tumpel_guest::tail(&redact(&failure.detail), 16384)
                .try_into()
                .map_err(|error| format!("the repository clone failure detail: {error}"))?,
            turn_id: start.turn_id.clone(),
            type_: GuestTurnRepositoryCloneFailedType::TurnRepositoryCloneFailed,
        }
        .into(),
    })
}

fn disk_full(mut ending: Ending, disk: Space) -> Ending {
    if !disk.full() {
        return ending;
    }
    let Ending::Turn {
        reason,
        detail,
        warning,
        ..
    } = &mut ending
    else {
        return ending;
    };
    let full = format!(
        "the box disk of {} MiB is full, {} MiB free; give the persona a larger boxDiskMib, up to 262144 MiB, or have it delete build output it no longer needs",
        disk.total_mib, disk.free_mib
    );
    match reason {
        GuestTurnEndReason::Completed => *warning = Some(full),
        GuestTurnEndReason::HarnessExited | GuestTurnEndReason::HarnessStartFailed => {
            *detail = format!("{full}; the harness stopped ({reason}): {detail}");
            *reason = GuestTurnEndReason::BoxDiskFull;
        }
        _ => {}
    }
    ending
}

fn with_spend(
    mut ending: Ending,
    spend: &mut Spend,
    protocol: &GuestHarnessProtocol,
    priced: bool,
    codex_limits: &Path,
) -> Result<Ending, String> {
    let Ending::Turn {
        metrics,
        plan_limit_resets_at,
        warning,
        ..
    } = &mut ending
    else {
        return Ok(ending);
    };
    if *protocol == GuestHarnessProtocol::CodexExecJson {
        spend.read_codex_limits(codex_limits);
    }
    *plan_limit_resets_at = spend.plan_limit_resets_at;
    if let Some(read) = spend.usage() {
        let used = if *protocol == GuestHarnessProtocol::CodexExecJson {
            codex_turn_usage(read)?
        } else {
            read
        };
        *metrics = usage::metrics(used, priced)?;
    }
    metrics.extend(spend.quota_metrics()?);
    if let Some(quota_warning) = spend.warning() {
        add_warning(warning, quota_warning);
    }
    Ok(ending)
}

fn add_warning(warning: &mut Option<String>, text: &str) {
    match warning {
        Some(earlier) => {
            earlier.push_str("; ");
            earlier.push_str(text);
        }
        None => *warning = Some(text.to_string()),
    }
}

#[expect(clippy::cast_precision_loss, reason = "a box has far fewer than 2^52 MiB of memory")]
fn with_memory(mut ending: Ending, used_mib: Result<u64, String>) -> Ending {
    let Ending::Turn { metrics, warning, .. } = &mut ending else {
        return ending;
    };
    match used_mib.and_then(|mib| usage::metric(MEMORY_USED, mib as f64, &[])) {
        Ok(point) => metrics.push(point),
        Err(error) => add_warning(
            warning,
            &format!("measuring the memory of the box failed, so turn.memory.used is missing for this turn: {error}"),
        ),
    }
    ending
}

fn with_change(mut ending: Ending, counting: &Counting) -> Ending {
    let Ending::Turn { metrics, warning, .. } = &mut ending else {
        return ending;
    };
    match counting.metrics() {
        Ok(points) => metrics.extend(points),
        Err(error) => add_warning(
            warning,
            &format!("counting the lines the turn pushed failed, so change.lines is missing for this turn: {error}"),
        ),
    }
    ending
}

fn spent(ending: Ending, spend: &mut Spend, protocol: &GuestHarnessProtocol, priced: bool) -> Result<Ending, String> {
    if *protocol == GuestHarnessProtocol::VibeStreaming {
        spend.read_vibe_export(Path::new(usage::VIBE_EXPORT_FILE));
    }
    with_spend(ending, spend, protocol, priced, Path::new(usage::CODEX_LIMITS_FILE))
}

fn capture_limit(
    capture: &ChannelSnapshotCapture,
    clone: Duration,
    turn_left: Option<Duration>,
) -> Result<Duration, String> {
    if !matches!(capture, ChannelSnapshotCapture::Layer) {
        return Ok(clone);
    }
    turn_left
        .ok_or_else(|| "a Layer capture needs a turn with turnSeconds before it; run the prebuild again".to_string())
}

impl GuestState {
    pub fn new(config: GuestHarness, memory: Memory, forwarder: Forwarder) -> Result<Self, String> {
        let home = PathBuf::from(&*config.environment.home);
        Ok(Self {
            config,
            home,
            keys: RandomState::new(),
            harness: None,
            credential: None,
            last_line_seq: read_line_seq()?,
            turn_ends: None,
            frozen: None,
            from_host: Decoder::default(),
            markers: 0,
            memory,
            forwarder,
            caches_masked: false,
            pi_config_mounted: false,
            prebuild_started: false,
            redaction: CredentialRedaction::new,
            handed_out: Vec::new(),
            setup_program: PathBuf::from(SETUP_PROGRAM),
            constraints_file: PathBuf::from(CONSTRAINTS_FILE),
        })
    }

    pub fn config(&self) -> &GuestHarness {
        &self.config
    }

    pub fn memory(&self) -> &Memory {
        &self.memory
    }

    pub fn last_line_seq(&self) -> i64 {
        self.last_line_seq
    }

    fn thaw(&mut self) -> Result<(), String> {
        self.frozen.take().map_or(Ok(()), |drive| disk::thaw(&drive))
    }

    pub fn snapshot(&mut self, capture: &GuestSnapshotCapture) -> Result<Option<GuestMessage>, String> {
        self.thaw()?;
        let file = Path::new(SNAPSHOT_DIR).join(capture.snapshot_id.as_str());
        let environment = image_environment(&self.config);
        let limit = capture_limit(
            &capture.capture,
            Duration::from_secs(u64::from(self.config.clone_seconds.get())),
            self.turn_ends
                .map(|ends| ends.saturating_duration_since(Instant::now())),
        )?;
        let written = match capture.capture {
            ChannelSnapshotCapture::Work => snapshot::work(
                &snapshot::Work {
                    workspace: Path::new(&*self.config.working_directory),
                    state: Path::new(STATE_DIR),
                    home: &self.home,
                    state_paths: &self.config.state_paths,
                    environment: &environment,
                    limit,
                },
                &file,
            ),
            ChannelSnapshotCapture::Layer => snapshot::layer(Path::new(OVERLAY_UPPER), &file, &environment, limit),
            ChannelSnapshotCapture::Unrecognised(_) => {
                tumpel_guest::update_required();
                return Ok(None);
            }
        };
        let written = disk::freeze(Path::new(DRIVE))
            .map_err(|detail| snapshot::Failure {
                reason: GuestSnapshotFailureReason::SnapshotUnwritable,
                detail,
            })
            .and_then(|drive| {
                self.frozen = Some(drive);
                written
            });
        let message = match written {
            Ok(written) => GuestSnapshotWritten {
                digest: written
                    .digest
                    .try_into()
                    .map_err(|error| format!("the snapshot digest: {error}"))?,
                size_bytes: std::num::NonZeroU64::new(written.size_bytes)
                    .ok_or_else(|| format!("the snapshot file {} is empty", file.display()))?,
                snapshot_id: capture.snapshot_id.clone(),
                type_: GuestSnapshotWrittenType::SnapshotWritten,
            }
            .into(),
            Err(failure) => GuestSnapshotFailed {
                detail: tumpel_guest::tail(&failure.detail, 16384)
                    .try_into()
                    .map_err(|error| format!("the snapshot failure detail: {error}"))?,
                reason: failure.reason,
                snapshot_id: capture.snapshot_id.clone(),
                type_: GuestSnapshotFailedType::SnapshotFailed,
            }
            .into(),
        };
        Ok(Some(message))
    }

    fn write_credential(&mut self, start: &GuestTurnStart) -> Result<(), String> {
        let Some(file) = &start.credential.credential_file else {
            return Ok(());
        };
        let target = home_path(&self.home, &file.path)?;
        credential_file::write(&target, &file.value)?;
        self.credential = Some((target, file.value.to_string()));
        Ok(())
    }

    fn take_credential(&mut self) -> Result<Option<String>, String> {
        let Some((target, written)) = self.credential.take() else {
            return Ok(None);
        };
        credential_file::take_changed(&target, &written)
    }

    fn spawn(&mut self, start: &GuestTurnStart) -> Result<Harness, String> {
        let written = write_files(&self.home, start, &read_written()?)?;
        let persona_files: Vec<&str> = written.iter().map(String::as_str).collect();
        let connectors = &start.credential.connectors;
        connectors::refuse_reserved(&self.config.protocol, &self.home, &persona_files, connectors)?;
        if self.config.protocol == GuestHarnessProtocol::PiRpc && !connectors.is_empty() {
            connectors::write_pi_config(&self.home, connectors, self.pi_config_mounted, &self.forwarder)?;
            self.pi_config_mounted = true;
        }
        std::fs::create_dir_all(STATE_DIR).map_err(|error| format!("creating {STATE_DIR}: {error}"))?;
        std::fs::write(
            WRITTEN_FILE,
            serde_json::to_vec(&written).map_err(|error| error.to_string())?,
        )
        .map_err(|error| format!("writing {WRITTEN_FILE}: {error}"))?;
        std::fs::create_dir_all(GH_DIR).map_err(|error| format!("creating {GH_DIR}: {error}"))?;
        std::fs::write(GH_WRAPPER, repository::GH_WRAPPER).map_err(|error| format!("writing {GH_WRAPPER}: {error}"))?;
        std::fs::set_permissions(GH_WRAPPER, std::fs::Permissions::from_mode(0o755))
            .map_err(|error| format!("making {GH_WRAPPER} executable: {error}"))?;
        let (program, arguments) = self
            .config
            .command
            .split_first()
            .ok_or("guest.json names an empty command")?;
        let per_turn = per_turn(&self.config.protocol);
        let mut command = Command::new(program);
        command.args(with_effort(
            &self.config.protocol,
            arguments.iter().map(ToString::to_string).collect(),
            persona_effort(&self.config.protocol, &self.home, &persona_files)?,
        )?);
        command.args(turn_arguments(
            &self.config.protocol,
            start,
            Path::new(STARTED_FILE).exists(),
            read_session(&self.config.protocol)?.as_deref(),
            &self.forwarder,
        )?);
        if self.config.protocol == GuestHarnessProtocol::CodexExecJson {
            match std::fs::remove_file(usage::CODEX_LIMITS_FILE) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(format!("removing {}: {error}", usage::CODEX_LIMITS_FILE)),
            }
            usage::install_codex_hook()?;
        }
        if self.config.protocol == GuestHarnessProtocol::VibeStreaming {
            match std::fs::remove_dir_all(usage::VIBE_EXPORT_DIR) {
                Ok(()) => {}
                Err(error) if error.kind() == ErrorKind::NotFound => {}
                Err(error) => return Err(format!("removing {}: {error}", usage::VIBE_EXPORT_DIR)),
            }
            credential_file::install_vibe_hook(&self.home)?;
        }
        let mut variables = environment(&self.config, start, &self.forwarder);
        if let Some((_, path)) = variables.iter_mut().rev().find(|(name, _)| name == "PATH") {
            *path = crate::tools::path(Path::new(STATE_DIR), path, &start.tools);
        }
        let mut harness = self.start_process(command, variables, per_turn, start)?;
        if self.config.protocol == GuestHarnessProtocol::VibeStreaming {
            harness.stop_signal = libc::SIGTERM;
        }
        std::fs::create_dir_all(STATE_DIR).map_err(|error| format!("creating {STATE_DIR}: {error}"))?;
        std::fs::write(STARTED_FILE, b"").map_err(|error| format!("writing {STARTED_FILE}: {error}"))?;
        Ok(harness)
    }

    fn spawn_setup(&self, start: &GuestTurnStart) -> Result<Harness, String> {
        let mut command = Command::new(&self.setup_program);
        command.arg("run");
        self.start_process(command, setup_environment(&self.config, start), true, start)
    }

    fn start_process(
        &self,
        mut command: Command,
        variables: Vec<(String, String)>,
        per_turn: bool,
        start: &GuestTurnStart,
    ) -> Result<Harness, String> {
        let program = command.get_program().to_string_lossy().into_owned();
        command.process_group(0);
        self.memory.confinement.apply(&mut command);
        let mut child = command
            .env_clear()
            .envs(variables)
            .current_dir(&*self.config.working_directory)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|error| format!("starting {program}: {error}"))?;
        let stdin = Box::new(child.stdin.take().ok_or("the harness has no standard input")?);
        let stdout = child.stdout.take().ok_or("the harness has no standard output")?;
        let stderr = child.stderr.take().ok_or("the harness has no standard error")?;
        let (sender, output) = mpsc::channel();
        if per_turn {
            let pid = libc::pid_t::try_from(child.id())
                .map_err(|error| format!("{program} runs as process {} beyond pid_t: {error}", child.id()))?;
            spawn_waiter(pid, sender.clone());
        }
        spawn_reader(stdout, sender.clone());
        let tail = Arc::new(Mutex::new(VecDeque::with_capacity(STDERR_TAIL)));
        let stderr_closed = spawn_tail(stderr, Arc::clone(&tail));
        Ok(Harness {
            child,
            stdin,
            output,
            sender,
            stderr: tail,
            stderr_closed,
            launch: launch(&self.keys, start),
            stop_signal: libc::SIGKILL,
        })
    }

    fn harness_for(&mut self, start: &GuestTurnStart) -> Result<&mut Harness, String> {
        let wanted = launch(&self.keys, start);
        let alive = self
            .harness
            .as_mut()
            .is_some_and(|harness| matches!(harness.child.try_wait(), Ok(None)));
        if per_turn(&self.config.protocol)
            || !alive
            || !reuses(self.harness.as_ref().map(|harness| &harness.launch), &wanted)
        {
            if let Some(stale) = self.harness.take() {
                stale.stop();
            }
            let harness = self.spawn(start)?;
            self.harness = Some(harness);
        }
        self.harness
            .as_mut()
            .ok_or_else(|| "the harness did not start".to_string())
    }

    fn setup_for(&mut self, start: &GuestTurnStart) -> Result<&mut Harness, String> {
        if let Some(stale) = self.harness.take() {
            stale.stop();
        }
        let setup = self.spawn_setup(start)?;
        Ok(self.harness.insert(setup))
    }

    pub fn run(&mut self, start: &GuestTurnStart, host: &mut (impl Write + AsFd)) -> Result<(), String> {
        self.thaw()?;
        let meter = self.memory.measure()?;
        let began = clock_gettime(ClockId::RealtimeCoarse);
        let began_at = Utc::now();
        self.turn_ends = start
            .turn_seconds
            .map(|seconds| Instant::now() + Duration::from_secs(u64::from(seconds.get())));
        self.from_host = Decoder::default();
        self.last_line_seq = start.last_line_seq.0;
        let first = self.last_line_seq;
        let credential = ChannelDispatchGrant {
            variables: [&start.credential.variables[..], &self.handed_out].concat(),
            ..start.credential.clone()
        };
        let redaction = match (self.redaction)(&credential, None) {
            Ok(redaction) => Arc::new(redaction),
            Err(error) => {
                let ending = self.measured(meter, ended(GuestTurnEndReason::HarnessStartFailed, error), None);
                return send(
                    host,
                    &end_frame(start, self.last_line_seq, None, ending, str::to_owned)?,
                );
            }
        };
        let prepared = self
            .forwarder
            .begin(&start.credential, &redaction)
            .and_then(|()| crate::tools::publish(Path::new(STATE_DIR), &start.tools));
        let ending = match prepared {
            Ok(()) => self.turn(start, host, &redaction, began_at),
            Err(error) => Ok((ended(GuestTurnEndReason::HarnessStartFailed, error), None)),
        }
        .map(|(ending, counting)| self.measured(meter, ending, counting));
        let forwarded = self.forwarder.end();
        if !matches!(
            ending,
            Ok(Ending::Turn {
                reason: GuestTurnEndReason::Completed,
                ..
            })
        ) {
            if let Some(harness) = self.harness.take() {
                harness.stop();
            }
        }
        let credential_file = self.take_credential();
        let hook_grant = credential_file::remove_vibe_hook_grant();
        let recorded = if forwarded.is_ok()
            && credential_file.is_ok()
            && hook_grant.is_ok()
            && ending.is_ok()
            && self.last_line_seq != first
        {
            std::fs::create_dir_all(STATE_DIR)
                .map_err(|error| format!("creating {STATE_DIR}: {error}"))
                .and_then(|()| {
                    std::fs::write(LINE_SEQ_FILE, self.last_line_seq.to_string())
                        .map_err(|error| format!("writing {LINE_SEQ_FILE}: {error}"))
                })
        } else {
            Ok(())
        };
        let known = redaction.grant();
        self.handed_out = known.variables[start.credential.variables.len()..].to_vec();
        let refreshed = match &credential_file {
            Ok(Some(file)) => (self.redaction)(&known, Some(file)).map(Some),
            _ => Ok(None),
        };
        let disk_redaction: &CredentialRedaction = match &refreshed {
            Ok(Some(refreshed)) => refreshed,
            _ => &redaction,
        };
        let masked = disk_redaction.mask_changed(
            Path::new(OVERLAY_UPPER),
            Path::new("/"),
            Path::new(&*self.config.working_directory),
            began,
        );
        unsafe { libc::sync() };
        let redact_error = |error: String| disk_redaction.apply(&error);
        masked.map_err(redact_error)?;
        refreshed.as_ref().map_err(|error| disk_redaction.apply(error))?;
        forwarded.map_err(redact_error)?;
        let credential_file = credential_file.map_err(redact_error)?;
        hook_grant.map_err(redact_error)?;
        let ending = ending.map_err(redact_error)?;
        recorded.map_err(redact_error)?;
        let end = end_frame(start, self.last_line_seq, credential_file, ending, |text| {
            redaction.apply(text)
        })?;
        send(host, &end)
    }

    fn measured(&mut self, meter: Meter, ending: Ending, counting: Option<Counting>) -> Ending {
        let ending = with_memory(ending, self.memory.used_mib(meter));
        match counting {
            Some(counting) => with_change(ending, &counting),
            None => ending,
        }
    }

    fn install(
        &mut self,
        start: &GuestTurnStart,
        environment: Vec<(String, String)>,
        host: &impl AsFd,
    ) -> Result<Result<Option<String>, Ending>, String> {
        let mut command = Command::new(&self.setup_program);
        command.arg("start");
        let mut install = match self.start_process(command, environment, true, start) {
            Ok(install) => install,
            Err(error) => return Ok(Ok(Some(error))),
        };
        install.stdin = Box::new(std::io::sink());
        let watch = HostWatch::watch(
            host.as_fd(),
            Decoder::default(),
            install.sender.clone(),
            self.markers,
            start.turn_id.clone(),
        )?;
        let stops = |output: &Output| matches!(output, Output::HostGone(..) | Output::Cancelled(_));
        let ended_by = install
            .output
            .iter()
            .find(|output| stops(output) || matches!(output, Output::Exited(_)));
        self.from_host = watch.finish()?;
        match ended_by.filter(stops).or_else(|| install.output.try_iter().find(stops)) {
            Some(Output::HostGone(_, why)) => {
                install.stop();
                return Err(format!("{why} during turn {}", *start.turn_id));
            }
            Some(_) => {
                install.stop();
                return Ok(Err(ended(GuestTurnEndReason::Cancelled, "the host cancelled the turn")));
            }
            None => {}
        }
        let waited = install.child.wait();
        let failure = if matches!(&waited, Ok(status) if status.success()) {
            None
        } else {
            Some(format!(
                "{} start failed ({}) and reported: {}",
                self.setup_program.display(),
                waited.map_or_else(|error| error.to_string(), |status| status.to_string()),
                install.stderr_tail()
            ))
        };
        let output = install.output;
        std::thread::spawn(move || output.iter().for_each(drop));
        Ok(Ok(failure))
    }

    fn prepare(
        &mut self,
        start: &GuestTurnStart,
        host: &mut (impl Write + AsFd),
        redaction: &CredentialRedaction,
    ) -> Result<Result<Notices, Ending>, String> {
        let dir = &PathBuf::from(&*self.config.working_directory);
        let environment = environment(&self.config, start, &self.forwarder);
        let limit = Duration::from_secs(u64::from(self.config.clone_seconds.get()));
        let setup = start.prebuild_commit_sha.as_deref().map(String::as_str);
        if let Err(failure) = repository::prepare(
            dir,
            &start.repository,
            &environment,
            &self.memory.confinement,
            limit,
            setup,
        ) {
            return Ok(Err(Ending::Clone(failure)));
        }
        if let Err(detail) =
            repository::restore(dir, Path::new(WORK_DIR), &environment, &self.memory.confinement, limit)
        {
            return Ok(Err(ended(
                GuestTurnEndReason::SnapshotUnreadable,
                format!("the work of the last snapshot did not apply to the workspace: {detail}"),
            )));
        }
        let starting = setup.is_none() && !self.prebuild_started && repository::prebuilt(dir);
        let setup_failure = if starting {
            if let Err(failure) = repository::begin_start(dir) {
                return Ok(Err(Ending::Clone(failure)));
            }
            match self.install(start, environment, host)? {
                Ok(setup_failure) => setup_failure,
                Err(ending) => return Ok(Err(ending)),
            }
        } else {
            None
        };
        let read = repository::prebuild_notice(dir).and_then(|notice| {
            let digest = if starting { repository::finish_start(dir)? } else { None };
            Ok((notice, digest))
        });
        let (prebuild, prebuild_input_digest) = match read {
            Ok(read) => read,
            Err(failure) => return Ok(Err(Ending::Clone(failure))),
        };
        self.prebuild_started |= starting;
        let setup = setup_failure.map(|detail| {
            format!(
                "The repository's setup commands failed before this turn, so its dependencies may be missing or incomplete. Fix the cause or work without them. {}",
                redaction.apply(&detail)
            )
        });
        let ready: GuestMessage = GuestTurnRepositoryReady {
            turn_id: start.turn_id.clone(),
            type_: GuestTurnRepositoryReadyType::TurnRepositoryReady,
            prebuild_input_digest,
        }
        .into();
        send(host, &ready)?;
        Ok(Ok(Notices {
            prebuild: prebuild.map(|notice| redaction.apply(&notice)),
            setup,
        }))
    }

    fn launched(&mut self, start: &GuestTurnStart, setup: bool) -> Result<&mut Harness, String> {
        if setup {
            return self.setup_for(start);
        }
        write_constraints(&self.constraints_file, self.memory.box_mib, start.turn_seconds)?;
        self.write_credential(start)?;
        if !self.caches_masked && !start.credential.connectors.is_empty() {
            let credential_file = start.credential.credential_file.as_ref().map(|file| file.path.as_str());
            connectors::mask_oauth_caches(&self.home, credential_file)?;
            self.caches_masked = true;
        }
        self.harness_for(start)
    }

    fn turn(
        &mut self,
        start: &GuestTurnStart,
        host: &mut (impl Write + AsFd),
        redaction: &CredentialRedaction,
        began_at: DateTime<Utc>,
    ) -> Result<(Ending, Option<Counting>), String> {
        let began = Instant::now();
        let setup = start.prebuild_commit_sha.is_some();
        let protocol = if setup {
            GuestHarnessProtocol::PromptOnStdin
        } else {
            self.config.protocol.clone()
        };
        let priced = protocol != GuestHarnessProtocol::ClaudeStreamJson || priced_by_anthropic(start);
        let mut notices = match self.prepare(start, host, redaction)? {
            Ok(notices) => notices,
            Err(ending) => return Ok((ending, None)),
        };
        if protocol == GuestHarnessProtocol::ShellLines {
            let Notices { prebuild, setup } = std::mem::take(&mut notices);
            let prebuilt = prebuild.is_some();
            for notice in prebuild.into_iter().chain(setup) {
                self.last_line_seq += 1;
                send_line(host, &start.turn_id, self.last_line_seq, notice)?;
            }
            if prebuilt {
                repository::prebuild_notice_delivered(Path::new(&*self.config.working_directory));
            }
        }
        let counting = self.counting(start, began);
        self.memory.kernel_records()?;
        if protocol == GuestHarnessProtocol::VibeStreaming {
            if let Err(error) = redaction.share_with_vibe(Path::new(credential_file::VIBE_HOOK_GRANT)) {
                return Ok((ended(GuestTurnEndReason::HarnessStartFailed, error), None));
            }
        }
        if let Err(error) = self.launched(start, setup) {
            return Ok((ended(GuestTurnEndReason::HarnessStartFailed, error), None));
        }
        let mut spend = Spend::new(&protocol);
        let ending = self.exchange(
            start, host, redaction, began_at, &protocol, &mut spend, priced, &notices,
        )?;
        let ending = spent(ending, &mut spend, &protocol, priced)?;
        Ok((ending, Some(counting)))
    }

    #[allow(clippy::too_many_arguments)]
    fn exchange(
        &mut self,
        start: &GuestTurnStart,
        host: &mut (impl Write + AsFd),
        redaction: &CredentialRedaction,
        began_at: DateTime<Utc>,
        protocol: &GuestHarnessProtocol,
        spend: &mut Spend,
        priced: bool,
        notices: &Notices,
    ) -> Result<Ending, String> {
        self.markers += 1;
        let turn = self.markers;
        let marker = format!("tumpel-turn-end-{}-{turn}", std::process::id());
        let setup = start.prebuild_commit_sha.is_some();
        let harness = self.harness.as_mut().ok_or("the harness did not start")?;
        if !setup {
            harness.discard_leftovers(protocol, &start.turn_id);
        }
        let _host = HostWatch::watch(
            host.as_fd(),
            std::mem::take(&mut self.from_host),
            harness.sender.clone(),
            turn,
            start.turn_id.clone(),
        )?;
        let ends_at = start
            .turn_seconds
            .map(|seconds| began_at + TimeDelta::seconds(i64::from(seconds.get())));
        let input = prompt_input(protocol, setup, &turn_prompt(&start.prompt, ends_at, notices), &marker);
        let written = harness.write("prompt", &input);
        if per_turn(protocol) {
            harness.stdin = Box::new(std::io::sink());
        }
        if let Err(ending) = written {
            return self.box_ending(ending);
        }
        if notices.prebuild.is_some() {
            repository::prebuild_notice_delivered(Path::new(&*self.config.working_directory));
        }
        let mut steers = Steers::default();
        let ending = loop {
            let text = match harness.receive(turn) {
                Ok(Output::Line(text)) => text,
                Ok(Output::Steer(_, steer)) => {
                    let written = steers.written.iter().find(|written| written.id == steer.steer_id);
                    match written.map(|written| written.delivered) {
                        Some(true) => send_delivered(host, &start.turn_id, steer.steer_id)?,
                        Some(false) => {}
                        None => {
                            if let Err(ending) = harness.write("steer", &steers.input(&steer)) {
                                break ending;
                            }
                        }
                    }
                    continue;
                }
                Ok(Output::Exited(pid)) => {
                    unsafe { libc::kill(-pid, libc::SIGKILL) };
                    continue;
                }
                Ok(Output::HostGone(_, why)) => return Err(format!("{why} during turn {}", *start.turn_id)),
                Ok(Output::Cancelled(_)) => {
                    harness.stop_group()?;
                    break ended(GuestTurnEndReason::Cancelled, "the host cancelled the turn");
                }
                Ok(Output::Closed) | Err(_) => {
                    let waited = harness.child.wait();
                    let reason = exit_reason(protocol, &waited);
                    if reason == GuestTurnEndReason::Completed {
                        break ended(reason, "");
                    }
                    let status = waited.map_or_else(|error| error.to_string(), |status| status.to_string());
                    break ended(
                        reason,
                        format!("the harness exited ({status}) mid-turn; {}", harness.stderr_tail()),
                    );
                }
            };
            if *protocol == GuestHarnessProtocol::ShellLines && text == marker {
                break ended(GuestTurnEndReason::Completed, "");
            }
            for steer_id in steers.read(&text) {
                send_delivered(host, &start.turn_id, steer_id)?;
            }
            if !steers.prompt_answered && answers_no_prompt(protocol, &text) {
                eprintln!("tumpel-guest: discarded 1 harness result line that answers a background task notification, not the turn's prompt");
                continue;
            }
            let finished = steers.end_turn(protocol, &text);
            if skips(protocol, &text) || steers.echoes_prompt(&text) {
                if finished {
                    break ended(GuestTurnEndReason::Completed, "");
                }
                continue;
            }
            record_session(protocol, &text)?;
            self.last_line_seq += 1;
            if !setup {
                spend.read(&text);
            }
            let text = if priced { text } else { without_list_price(text) };
            send_line(host, &start.turn_id, self.last_line_seq, redaction.apply(&text))?;
            if finished {
                break ended(GuestTurnEndReason::Completed, "");
            }
        };
        self.box_ending(ending)
    }

    fn counting(&self, start: &GuestTurnStart, began: Instant) -> Counting {
        Counting::begin(
            PathBuf::from(&*self.config.working_directory),
            environment(&self.config, start, &self.forwarder),
            self.memory.confinement.clone(),
            (
                start
                    .turn_seconds
                    .map(|seconds| Duration::from_secs(u64::from(seconds.get()))),
                Duration::from_secs(u64::from(self.config.clone_seconds.get())),
            ),
            began,
        )
    }

    fn box_ending(&mut self, ending: Ending) -> Result<Ending, String> {
        let ending = self.killed_by_oom(ending)?;
        Ok(disk_full(ending, disk::space(Path::new(BOX_DISK))?))
    }

    fn killed_by_oom(&mut self, ending: Ending) -> Result<Ending, String> {
        let Ending::Turn {
            reason: GuestTurnEndReason::HarnessExited,
            ..
        } = ending
        else {
            return Ok(ending);
        };
        let Some(victim) = crate::memory::victim(&self.memory.kernel_records()?) else {
            return Ok(ending);
        };
        Ok(ended(
            GuestTurnEndReason::HarnessOutOfMemory,
            self.memory.out_of_memory(&victim),
        ))
    }
}

const GEMINI_SIGN_IN_NEEDED: i32 = 41;

fn exit_reason(
    protocol: &GuestHarnessProtocol,
    waited: &std::io::Result<std::process::ExitStatus>,
) -> GuestTurnEndReason {
    let code = waited.as_ref().ok().and_then(std::process::ExitStatus::code);
    if per_turn(protocol) && code == Some(0) {
        return GuestTurnEndReason::Completed;
    }
    if *protocol == GuestHarnessProtocol::GeminiStreamJson && code == Some(GEMINI_SIGN_IN_NEEDED) {
        return GuestTurnEndReason::CredentialRefused;
    }
    GuestTurnEndReason::HarnessExited
}

fn prompt_input(protocol: &GuestHarnessProtocol, setup: bool, prompt: &str, marker: &str) -> String {
    match protocol {
        GuestHarnessProtocol::Unrecognised(_) => {
            tumpel_guest::update_required();
            String::new()
        }
        _ if setup => String::new(),
        GuestHarnessProtocol::ClaudeStreamJson => format!("{}\n", user_message(prompt)),
        GuestHarnessProtocol::PiRpc => pi_prompt(prompt),
        GuestHarnessProtocol::AntigravityStreamJson => {
            format!("{}\n", json!({ "event": "user", "message": { "content": prompt } }))
        }
        GuestHarnessProtocol::ShellLines => format!("{prompt}\nprintf '%s\\n' '{marker}'\n"),
        GuestHarnessProtocol::PromptOnStdin
        | GuestHarnessProtocol::VibeStreaming
        | GuestHarnessProtocol::CodexExecJson
        | GuestHarnessProtocol::GeminiStreamJson => prompt.to_string(),
    }
}

fn send_line(host: &mut impl Write, turn_id: &EntityId, line_seq: i64, text: String) -> Result<(), String> {
    let line = |text: LongText| -> GuestMessage {
        GuestTurnLine {
            line_seq: Sequence(line_seq),
            text,
            turn_id: turn_id.clone(),
            type_: GuestTurnLineType::TurnLine,
        }
        .into()
    };
    let too_long = match LongText::try_from(text) {
        Err(error) => error.to_string(),
        Ok(text) => match encode(&line(text)) {
            Ok(frame) if frame.len() <= LINE_FRAME_BYTES => {
                return host
                    .write_all(&frame)
                    .map_err(|error| format!("sending to the host: {error}"));
            }
            Ok(frame) => format!(
                "its frame of {} bytes leaves no room for its envelope under the control plane's {CONTROL_PLANE_FRAME_BYTES}-byte frame cap",
                frame.len()
            ),
            Err(error) => error.to_string(),
        },
    };
    let notice = LongText::try_from(format!("tumpel: harness line {line_seq} was left out: {too_long}"))
        .map_err(|error| format!("harness line {line_seq}: {error}"))?;
    send(host, &line(notice))
}

fn send_delivered(host: &mut impl Write, turn_id: &EntityId, steer_id: EntityId) -> Result<(), String> {
    let delivered = ChannelTurnSteerDelivered {
        steer_id,
        turn_id: turn_id.clone(),
        type_: ChannelTurnSteerDeliveredType::TurnSteerDelivered,
    };
    send(host, &delivered.into())
}

const CONTROL_PLANE_FRAME_BYTES: usize = 4_000_000;
const HOST_ENVELOPE_BYTES: usize = 4096;
const LINE_FRAME_BYTES: usize = CONTROL_PLANE_FRAME_BYTES - HOST_ENVELOPE_BYTES;

fn send(host: &mut impl Write, message: &GuestMessage) -> Result<(), String> {
    let frame = encode(message).map_err(|error| error.to_string())?;
    host.write_all(&frame)
        .map_err(|error| format!("sending to the host: {error}"))
}

#[cfg(test)]
mod tests;
