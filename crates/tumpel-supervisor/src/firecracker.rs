use std::collections::VecDeque;
use std::future::Future;
use std::num::NonZeroU32;
use std::os::fd::{AsFd, AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, OpenOptionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde_json::{json, Value};
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, Interest};
use tokio::net::unix::pipe;
use tokio::net::{UnixListener, UnixStream};
use tokio::process::{Child, Command};
use tumpel_api::types::{EntityId, GuestHello, GuestInput, GuestMessage, SupervisorHandoverMachine, SupervisorRuntime};
use tumpel_guest::setup_output::{redacted, strip_ansi};
use tumpel_guest::{encode, Decoder, GUEST_CID, GUEST_PORT, READY_PORT};

use crate::boot::{Boot, Layered};
use crate::bounded::bounded;
use crate::fd_store;
use crate::guest_drive;
use crate::images;
use crate::layers::{self, LayerCache};
use crate::lifecycle::{remove_dir, Guest, Machine, Scanned, ScannedBoxes, Stopped, Vmm};
use crate::pool::{Disk, Size, Tap};
use crate::snapshot::Ext4Upper;

const BOOT_ARGS: &str = "console=ttyS0 reboot=k panic=1 pci=off init=/usr/local/sbin/tumpel-init";
const CONSOLE_TAIL: usize = 4096;
const CGROUP_MOUNT: &str = "/sys/fs/cgroup";
const PIDFD_INFO_EXIT: u64 = 1 << 3;
const PIDFD_GET_INFO: libc::Ioctl = 0xC040_FF0B;
pub const OVERLAY_DRIVE: &str = "overlay.ext4";
pub(crate) const BOX_SLICE: &str = "tumpel-boxes.slice";
const API_WAIT_STEP: Duration = Duration::from_millis(5);
const API_ANSWER: Duration = Duration::from_secs(5);

struct Layout {
    rootfs: PathBuf,
    kernel: PathBuf,
    drives: Vec<(&'static str, PathBuf)>,
    args: String,
    restore_arg: &'static str,
}

fn present(path: PathBuf, fix: &str) -> Result<PathBuf, String> {
    if path.exists() {
        return Ok(path);
    }
    Err(format!("{} is missing from the image cache; {fix}", path.display()))
}

fn boot_word(value: &str, named: &str) -> Result<String, String> {
    if !value.is_empty()
        && value
            .chars()
            .all(|character| character.is_ascii_alphanumeric() || matches!(character, '.' | '_' | '-' | '+'))
    {
        return Ok(value.to_string());
    }
    Err(format!(
        "the harness layer names {named} {value:?}, which the kernel command line cannot carry; rebuild the layer with a {named} of letters, digits, '.', '_', '-' and '+'"
    ))
}

fn left_in_frame(buffered: &[u8]) -> usize {
    match buffered.first_chunk::<4>() {
        Some(header) => 4 + u32::from_be_bytes(*header) as usize - buffered.len(),
        None => 4 - buffered.len(),
    }
}

pub struct VsockGuest {
    stream: UnixStream,
    decoder: Decoder,
}

impl VsockGuest {
    async fn read_message(&mut self) -> Result<GuestMessage, String> {
        let mut buffer = vec![0u8; 64 * 1024];
        loop {
            if let Some(message) = self.decoder.take::<GuestMessage>().map_err(|error| error.to_string())? {
                if matches!(message, GuestMessage::Unrecognised(_)) {
                    tumpel_channel::update_required();
                    continue;
                }
                return Ok(message);
            }
            let wanted = left_in_frame(self.decoder.buffered()).min(buffer.len());
            let read = self
                .stream
                .read(&mut buffer[..wanted])
                .await
                .map_err(|error| format!("reading from the guest: {error}"))?;
            if read == 0 {
                return Err("the guest closed its vsock connection".to_string());
            }
            self.decoder.push(&buffer[..read]);
        }
    }

    async fn hello(mut self) -> Result<(Self, GuestHello), String> {
        match self.read_message().await? {
            GuestMessage::Hello(hello) => Ok((self, hello)),
            other => Err(format!("the guest opened with {other:?} instead of GuestHello")),
        }
    }
}

impl Guest for VsockGuest {
    async fn send(&mut self, input: &GuestInput) -> Result<(), String> {
        let frame = encode(input).map_err(|error| error.to_string())?;
        self.stream
            .write_all(&frame)
            .await
            .map_err(|error| format!("writing to the guest: {error}"))
    }

    async fn receive(&mut self) -> Result<GuestMessage, String> {
        self.read_message().await
    }

    fn between_frames(&self) -> bool {
        self.decoder.buffered().is_empty()
    }
}

fn remove(path: &Path) -> Result<(), String> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("removing {}: {error}", path.display()))
        }
        _ => Ok(()),
    }
}

fn entries(dir: &Path) -> Result<Vec<std::fs::DirEntry>, String> {
    match std::fs::read_dir(dir) {
        Ok(entries) => entries
            .collect::<std::io::Result<Vec<_>>>()
            .map_err(|error| format!("listing {}: {error}", dir.display())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(format!("listing {}: {error}", dir.display())),
    }
}

pub fn remove_leftovers(data: &Path, boxes: &[u8], sessions: &[EntityId]) -> Result<(), String> {
    let kept_boxes: Vec<String> = boxes.iter().map(|index| format!("box{index}")).collect();
    for entry in entries(data)? {
        let name = entry.file_name().to_string_lossy().into_owned();
        let is_box = name
            .strip_prefix("box")
            .is_some_and(|index| index.parse::<u8>().is_ok());
        if is_box && !kept_boxes.contains(&name) {
            remove_dir(&entry.path())?;
        }
    }
    for entry in entries(&data.join("sessions"))? {
        if !sessions.iter().any(|session| entry.file_name() == session.as_str()) {
            remove_dir(&entry.path())?;
        }
    }
    remove_dir(&data.join(crate::persona_files::DIR))
}

fn tail_bytes(console: &Mutex<VecDeque<u8>>) -> Vec<u8> {
    console
        .lock()
        .map_or_default(|tail| tail.iter().copied().collect::<Vec<u8>>())
}

fn console_text(tail: &[u8]) -> String {
    let text = strip_ansi(&String::from_utf8_lossy(tail));
    let lines: Vec<&str> = text
        .lines()
        .map(str::trim_end)
        .filter(|line| !line.is_empty())
        .collect();
    redacted(&lines.join("\n"))
}

fn keep_tail(stream: impl AsyncRead + Unpin + Send + 'static, tail: Arc<Mutex<VecDeque<u8>>>) {
    tokio::spawn(async move {
        let mut lines = BufReader::new(stream).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let Ok(mut tail) = tail.lock() else { return };
            tail.extend(line.as_bytes());
            tail.push_back(b'\n');
            let excess = tail.len().saturating_sub(CONSOLE_TAIL);
            tail.drain(..excess);
        }
    });
}

async fn api(socket: &Path, method: &str, path: &str, body: &Value) -> Result<(), String> {
    let body = body.to_string();
    let mut stream = UnixStream::connect(socket)
        .await
        .map_err(|error| format!("connecting to the Firecracker API at {}: {error}", socket.display()))?;
    let request = format!(
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nAccept: application/json\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    );
    stream
        .write_all(request.as_bytes())
        .await
        .map_err(|error| format!("{method} {path}: {error}"))?;
    let mut reader = BufReader::new(stream);
    let mut status = String::new();
    reader
        .read_line(&mut status)
        .await
        .map_err(|error| format!("{method} {path}: {error}"))?;
    let mut length = 0usize;
    loop {
        let mut header = String::new();
        reader
            .read_line(&mut header)
            .await
            .map_err(|error| format!("{method} {path}: {error}"))?;
        if header == "\r\n" || header.is_empty() {
            break;
        }
        if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap_or(0);
        }
    }
    let mut answer = vec![0u8; length];
    reader
        .read_exact(&mut answer)
        .await
        .map_err(|error| format!("{method} {path}: {error}"))?;
    answered(method, path, &status, &answer)
}

fn answered(method: &str, path: &str, status: &str, answer: &[u8]) -> Result<(), String> {
    if status
        .split_whitespace()
        .nth(1)
        .is_some_and(|code| code.starts_with('2'))
    {
        return Ok(());
    }
    Err(format!(
        "Firecracker refused {method} {path}: {} {}",
        status.trim(),
        String::from_utf8_lossy(answer)
    ))
}

#[derive(serde::Deserialize)]
struct MachineConfig {
    mem_size_mib: NonZeroU32,
}

fn booted_memory(socket: &Path) -> Result<NonZeroU32, String> {
    use std::io::{BufRead, Read, Write};
    let failed = |error: std::io::Error| {
        format!(
            "Firecracker did not answer GET /machine-config on {} within {} s: {error}",
            socket.display(),
            API_ANSWER.as_secs()
        )
    };
    let mut stream = std::os::unix::net::UnixStream::connect(socket).map_err(failed)?;
    stream.set_read_timeout(Some(API_ANSWER)).map_err(failed)?;
    stream
        .write_all(b"GET /machine-config HTTP/1.1\r\nHost: localhost\r\nAccept: application/json\r\n\r\n")
        .map_err(failed)?;
    let mut reader = std::io::BufReader::new(stream);
    let mut status = String::new();
    reader.read_line(&mut status).map_err(failed)?;
    let mut length = 0usize;
    loop {
        let mut header = String::new();
        reader.read_line(&mut header).map_err(failed)?;
        if header == "\r\n" || header.is_empty() {
            break;
        }
        if let Some(value) = header.to_ascii_lowercase().strip_prefix("content-length:") {
            length = value.trim().parse().unwrap_or(0);
        }
    }
    let mut answer = vec![0u8; length];
    reader.read_exact(&mut answer).map_err(failed)?;
    answered("GET", "/machine-config", &status, &answer)?;
    serde_json::from_slice::<MachineConfig>(&answer)
        .map(|config| config.mem_size_mib)
        .map_err(|error| format!("Firecracker answered GET /machine-config without a positive mem_size_mib: {error}"))
}

fn create_private_dir(dir: &Path) -> Result<(), String> {
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)
        .map_err(|error| format!("creating {}: {error}", dir.display()))
}

fn create_private_file(path: &Path) -> std::io::Result<std::fs::File> {
    std::fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .mode(0o600)
        .open(path)
}

fn session_dir(data: &Path, session_id: &EntityId) -> Result<PathBuf, String> {
    if !session_id
        .chars()
        .all(|character| character.is_ascii_alphanumeric() || character == '-' || character == '_')
    {
        return Err(format!(
            "session id {:?} is not a safe directory name; the control plane mints ids of letters, digits, - and _",
            **session_id
        ));
    }
    Ok(data.join("sessions").join(&**session_id))
}

fn scope_of(index: u8) -> String {
    format!("tumpel-box{index}.scope")
}

fn scope_args(scope: &str) -> [&str; 8] {
    [
        "--user",
        "--scope",
        "--quiet",
        "--collect",
        "--slice",
        BOX_SLICE,
        "--unit",
        scope,
    ]
}

pub fn memory_delegated(uid: u32) -> Result<&'static str, String> {
    let path = format!("/sys/fs/cgroup/user.slice/user-{uid}.slice/user@{uid}.service/cgroup.controllers");
    let controllers = std::fs::read_to_string(&path).map_err(|error| {
        format!("reading {path} failed: {error}; log in as this user so systemd starts its user manager")
    })?;
    memory_controller(uid, &controllers)
}

fn memory_controller(uid: u32, controllers: &str) -> Result<&'static str, String> {
    if controllers.split_whitespace().any(|controller| controller == "memory") {
        return Ok("the user manager runs with the memory controller");
    }
    Err(format!(
        "user@{uid}.service runs without the memory controller, so the supervisor cannot cap the memory its boxes use; drain this host's boxes, add Delegate=memory pids cpu under [Service] in a drop-in for user@.service, run sudo systemctl daemon-reload and sudo systemctl restart user@{uid}.service, then start the supervisor again"
    ))
}

pub fn own_uid() -> u32 {
    rustix::process::getuid().as_raw()
}

fn stop_scopes(scopes: &[String]) -> Result<(), String> {
    let stopped = std::process::Command::new("systemctl")
        .args(["--user", "stop"])
        .args(scopes)
        .stdin(Stdio::null())
        .output()
        .map_err(|error| format!("starting systemctl to stop {}: {error}", scopes.join(" ")))?;
    if stopped.status.success() {
        return Ok(());
    }
    Err(format!(
        "stopping {} failed with {}: {}; stop them with systemctl --user stop {}",
        scopes.join(" "),
        stopped.status,
        String::from_utf8_lossy(&stopped.stderr).trim(),
        scopes.join(" ")
    ))
}

#[derive(Debug, PartialEq)]
enum Owner {
    Child,
    Scope(String),
}

struct Adopted {
    pid: libc::pid_t,
    pidfd: OwnedFd,
    owner: Option<Owner>,
}

impl Adopted {
    fn end(&mut self) -> String {
        match self.owner.take() {
            None => "had already been ended".to_string(),
            Some(Owner::Child) => end_pinned(&self.pidfd),
            Some(Owner::Scope(_)) if ended(&self.pidfd) => {
                "ended; systemd holds its exit status, as this supervisor did not start it".to_string()
            }
            Some(Owner::Scope(scope)) => match stop_scopes(std::slice::from_ref(&scope)) {
                Ok(()) => format!(
                    "was stopped with {scope}; systemd holds its exit status, as this supervisor did not start it"
                ),
                Err(error) => error,
            },
        }
    }
}

impl Drop for Adopted {
    fn drop(&mut self) {
        if self.owner.is_some() {
            let ended = self.end();
            eprintln!(
                "tumpel-supervisor: ending a box: Firecracker process {} {ended}",
                self.pid
            );
        }
    }
}

enum Process {
    Spawned(Child),
    Adopted(Adopted),
}

impl Process {
    fn id(&self) -> Option<u32> {
        match self {
            Self::Spawned(child) => child.id(),
            Self::Adopted(adopted) => u32::try_from(adopted.pid).ok(),
        }
    }

    fn keep(self) {
        std::mem::forget(self);
    }

    fn killed(&mut self) -> bool {
        match self {
            Self::Spawned(child) => killed(child.try_wait()),
            Self::Adopted(Adopted {
                pidfd,
                owner: Some(Owner::Child),
                ..
            }) => killed(waited(pidfd, libc::WNOHANG | libc::WNOWAIT)),
            Self::Adopted(Adopted {
                pidfd,
                owner: Some(Owner::Scope(_)),
                ..
            }) => exit_signal(pidfd) == Some(libc::SIGKILL),
            Self::Adopted(Adopted { owner: None, .. }) => false,
        }
    }

    async fn kill(self) -> String {
        match self {
            Self::Spawned(mut child) => kill_child(&mut child).await,
            Self::Adopted(mut adopted) => tokio::task::spawn_blocking(move || adopted.end())
                .await
                .unwrap_or_else(|error| format!("could not be ended: {error}")),
        }
    }
}

async fn kill_child(child: &mut Child) -> String {
    if let Ok(Some(status)) = child.try_wait() {
        return format!("had already ended with {}", exited(status));
    }
    if let Err(error) = child.start_kill() {
        return format!("could not be killed: {error}");
    }
    match child.wait().await {
        Ok(status) => format!("was stopped and ended with {}", exited(status)),
        Err(error) => format!("was killed and could not be waited for: {error}"),
    }
}

fn exited(status: ExitStatus) -> String {
    if let Some(code) = status.code() {
        return format!("exit status {code}");
    }
    if let Some(signal) = status.signal() {
        return format!("signal {signal}");
    }
    status.to_string()
}

fn end_child(pid: libc::pid_t) -> String {
    pin(pid).map_or_else(|error| error, |pidfd| end_pinned(&pidfd))
}

/// SAFETY: `siginfo_t` is plain data, so all zero bytes are a valid value.
/// SAFETY: `waitid` gets `pidfd`, open for the call, and `info`, one live, writable `siginfo_t`.
/// SAFETY: `si_pid` and `si_status` read the child fields, which `waitid` with `WEXITED` fills or leaves zero.
fn waited(pidfd: &OwnedFd, flags: i32) -> Result<Option<ExitStatus>, std::io::Error> {
    let id = libc::id_t::try_from(pidfd.as_raw_fd()).map_err(std::io::Error::other)?;
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    if unsafe { libc::waitid(libc::P_PIDFD, id, &raw mut info, libc::WEXITED | flags) } < 0 {
        return Err(std::io::Error::last_os_error());
    }
    if unsafe { info.si_pid() } == 0 {
        return Ok(None);
    }
    let status = unsafe { info.si_status() };
    Ok(Some(match info.si_code {
        libc::CLD_EXITED => ExitStatus::from_raw(status << 8),
        _ => ExitStatus::from_raw(status),
    }))
}

/// SAFETY: `pidfd_send_signal` gets `pidfd`, open for the call, a signal number and a null siginfo pointer, which the kernel allows.
fn end_pinned(pidfd: &OwnedFd) -> String {
    match waited(pidfd, libc::WNOHANG) {
        Ok(Some(status)) => return format!("had already ended with {}", exited(status)),
        Ok(None) => {}
        Err(error) => return format!("could not be waited for: {error}"),
    }
    let raw = pidfd.as_raw_fd();
    if unsafe { libc::syscall(libc::SYS_pidfd_send_signal, raw, libc::SIGKILL, 0, 0) } < 0 {
        return format!("could not be killed: {}", std::io::Error::last_os_error());
    }
    match waited(pidfd, 0) {
        Ok(Some(status)) => format!("was stopped and ended with {}", exited(status)),
        Ok(None) => "was killed and did not end".to_string(),
        Err(error) => format!("was killed and could not be waited for: {error}"),
    }
}

/// SAFETY: `pidfd_open` takes a pid and flags and no pointer.
/// SAFETY: `OwnedFd::from_raw_fd` takes the new descriptor `pidfd_open` returned, which nothing else owns.
fn pin(pid: libc::pid_t) -> Result<OwnedFd, String> {
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0) };
    if raw < 0 {
        return Err(format!(
            "its Firecracker process {pid} is gone: {}",
            std::io::Error::last_os_error()
        ));
    }
    let raw = i32::try_from(raw).map_err(|error| format!("pinning Firecracker process {pid}: {error}"))?;
    Ok(unsafe { OwnedFd::from_raw_fd(raw) })
}

/// SAFETY: the `AsyncFd` owns `copy`, its own duplicate of the pidfd, so the descriptor stays open and unreused for as long as it is registered.
fn watched(pidfd: &OwnedFd) -> Result<Arc<AsyncFd<OwnedFd>>, String> {
    let copy = pidfd
        .try_clone()
        .map_err(|error| format!("watching the Firecracker process: {error}"))?;
    unsafe { AsyncFd::register_with_interest(copy, Interest::READABLE) }
        .map(Arc::new)
        .map_err(|error| format!("watching the Firecracker process: {error}"))
}

struct Baseline {
    slice: PathBuf,
    oom_kills: u64,
}

fn read_slice(slice: &Path, file: &str) -> Result<String, String> {
    std::fs::read_to_string(slice.join(file)).map_err(|error| format!("reading {file} of {}: {error}", slice.display()))
}

fn oom_kills(slice: &Path) -> Result<u64, String> {
    let events = read_slice(slice, "memory.events")?;
    let count = events
        .lines()
        .find_map(|line| line.strip_prefix("oom_kill "))
        .ok_or_else(|| format!("memory.events of {} names no oom_kill", slice.display()))?;
    count
        .trim()
        .parse()
        .map_err(|error| format!("oom_kill {count} of {}: {error}", slice.display()))
}

fn slice_of(pid: libc::pid_t) -> Result<PathBuf, String> {
    let cgroups = std::fs::read_to_string(format!("/proc/{pid}/cgroup"))
        .map_err(|error| format!("reading the control group of Firecracker process {pid}: {error}"))?;
    let group = cgroups
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .ok_or_else(|| format!("Firecracker process {pid} has no unified control group"))?;
    Path::new(group)
        .parent()
        .filter(|slice| slice.file_name().is_some_and(|name| name == BOX_SLICE))
        .and_then(|slice| slice.strip_prefix("/").ok())
        .map(|slice| Path::new(CGROUP_MOUNT).join(slice))
        .ok_or_else(|| format!("Firecracker process {pid} runs in {group}, outside {BOX_SLICE}"))
}

fn baseline(pid: libc::pid_t) -> Option<Baseline> {
    let taken = slice_of(pid).and_then(|slice| {
        Ok(Baseline {
            oom_kills: oom_kills(&slice)?,
            slice,
        })
    });
    match taken {
        Ok(baseline) => Some(baseline),
        Err(error) => {
            eprintln!(
                "tumpel-supervisor: {error}; if this box ends by an out-of-memory kill, its turn fails with the reason it would without one"
            );
            None
        }
    }
}

fn mebibytes(text: &str) -> String {
    let text = text.trim();
    text.parse::<u64>()
        .map_or_else(|_| text.to_string(), |bytes| format!("{} MiB", bytes / (1024 * 1024)))
}

#[repr(C)]
#[derive(Default)]
struct PidfdInfo {
    mask: u64,
    cgroupid: u64,
    ids: [u32; 11],
    exit_code: i32,
}

/// SAFETY: `pidfd` stays open for the call, and `info` is a live, writable `PidfdInfo` of the 64 bytes `PIDFD_GET_INFO` encodes, so the kernel writes only inside it.
fn exit_signal(pidfd: &OwnedFd) -> Option<i32> {
    let mut info = PidfdInfo {
        mask: PIDFD_INFO_EXIT,
        ..PidfdInfo::default()
    };
    if unsafe { libc::ioctl(pidfd.as_raw_fd(), PIDFD_GET_INFO, &raw mut info) } < 0 || info.mask & PIDFD_INFO_EXIT == 0
    {
        return None;
    }
    ExitStatus::from_raw(info.exit_code).signal()
}

fn killed(status: Result<Option<ExitStatus>, std::io::Error>) -> bool {
    matches!(status, Ok(Some(status)) if status.signal() == Some(libc::SIGKILL))
}

/// SAFETY: `poll` points at one live `pollfd` for the length of the call, and its descriptor is `pidfd`, open for that time.
fn ended(pidfd: &OwnedFd) -> bool {
    let mut poll = libc::pollfd {
        fd: pidfd.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    (unsafe { libc::poll(&raw mut poll, 1, 0) }) > 0
}

fn in_scope(pid: libc::pid_t, scope: &str) -> bool {
    std::fs::read_to_string(format!("/proc/{pid}/cgroup"))
        .is_ok_and(|cgroups| cgroups.lines().any(|line| line.ends_with(&format!("/{scope}"))))
}

fn move_into_scope(pid: libc::pid_t, scope: &str) -> Result<(), String> {
    let moved = std::process::Command::new("systemd-run")
        .args(scope_args(scope))
        .arg("--")
        .args([
            "/bin/sh",
            "-c",
            r#"echo "$1" > "/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)/cgroup.procs""#,
            "sh",
        ])
        .arg(pid.to_string())
        .stdin(Stdio::null())
        .output()
        .map_err(|error| format!("starting systemd-run to move Firecracker process {pid} into {scope}: {error}"))?;
    if moved.status.success() && in_scope(pid, scope) {
        return Ok(());
    }
    Err(format!(
        "moving Firecracker process {pid} into {scope} failed with {}: {}; run the supervisor from its systemd user unit",
        moved.status,
        String::from_utf8_lossy(&moved.stderr).trim()
    ))
}

fn alive(pidfd: &OwnedFd, pid: libc::pid_t, scope: &str) -> Result<Owner, String> {
    match waited(pidfd, libc::WNOHANG | libc::WNOWAIT) {
        Ok(None) => return Ok(Owner::Child),
        Ok(Some(status)) => {
            return Err(format!(
                "its Firecracker process {pid} ended during the handover with {}",
                exited(status)
            ))
        }
        Err(_) => {}
    }
    if in_scope(pid, scope) && !ended(pidfd) {
        return Ok(Owner::Scope(scope.to_string()));
    }
    Err(format!(
        "its Firecracker process {pid} is gone: it is no child of this supervisor and runs in no {scope}"
    ))
}

/// SAFETY: `fcntl` with `F_SETFD` takes a descriptor number and flags and no pointer.
/// SAFETY: `OwnedFd::from_raw_fd` takes a descriptor the previous binary handed this process for this box alone; `fcntl` proved it open, and nothing else owns it.
fn take(fd: i32) -> Option<OwnedFd> {
    if fd < 3 || unsafe { libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC) } < 0 {
        return None;
    }
    Some(unsafe { OwnedFd::from_raw_fd(fd) })
}

fn adopt(fd: Option<OwnedFd>, named: &str, socket: bool) -> Result<OwnedFd, String> {
    let fd = fd.ok_or_else(|| format!("{named} was handed over as a descriptor this process does not hold open"))?;
    let file = std::fs::File::from(fd);
    let kind = file
        .metadata()
        .map_err(|error| format!("reading {named}: {error}"))?
        .file_type();
    if (socket && kind.is_socket()) || (!socket && kind.is_fifo()) {
        return Ok(OwnedFd::from(file));
    }
    Err(format!(
        "the descriptor handed over as {named} is no {}",
        if socket { "socket" } else { "pipe" }
    ))
}

struct Taken {
    guest: Option<OwnedFd>,
    stdout: Option<OwnedFd>,
    stderr: Option<OwnedFd>,
}

impl Taken {
    fn from(handed: &SupervisorHandoverMachine) -> Self {
        Self {
            guest: take(handed.guest_fd),
            stdout: take(handed.stdout_fd),
            stderr: take(handed.stderr_fd),
        }
    }
}

fn handed_pid(handed: &SupervisorHandoverMachine) -> Option<libc::pid_t> {
    libc::pid_t::try_from(handed.process_id.get()).ok()
}

fn tail_of(fd: &OwnedFd, console: &Arc<Mutex<VecDeque<u8>>>, named: &str) -> Result<(), String> {
    let reader = fd
        .try_clone()
        .map_err(|error| format!("duplicating {named}: {error}"))
        .and_then(|copy| pipe::Receiver::from_owned_fd(copy).map_err(|error| format!("reading {named}: {error}")))?;
    keep_tail(reader, Arc::clone(console));
    Ok(())
}

pub struct Firecracker {
    binary: PathBuf,
    images: PathBuf,
    data: PathBuf,
    vcpus: u32,
}

impl Firecracker {
    #[must_use]
    pub fn new(runtime: &SupervisorRuntime) -> Self {
        Self {
            binary: PathBuf::from(&*runtime.firecracker_path),
            images: PathBuf::from(&*runtime.image_cache_dir),
            data: PathBuf::from(&*runtime.data_dir),
            vcpus: runtime.vcpu_count.get(),
        }
    }
}

impl Firecracker {
    fn attach_box(
        &self,
        session_id: &EntityId,
        tap: &Tap,
        handed: &SupervisorHandoverMachine,
        pidfd: &OwnedFd,
        taken: &mut Taken,
    ) -> Result<(FirecrackerBox, VsockGuest), String> {
        let mut machine = self.machine(session_id, tap)?;
        if Path::new(&handed.api_socket) != machine.api_socket() || Path::new(&handed.vsock) != machine.vsock() {
            return Err(format!(
                "it was handed over with API socket {} and vsock {}, and this supervisor runs box {} at {} and {}; set dataDir in runtime.json back to what the previous binary used",
                handed.api_socket,
                handed.vsock,
                tap.index(),
                machine.api_socket().display(),
                machine.vsock().display()
            ));
        }
        let pid = handed_pid(handed).ok_or_else(|| format!("process id {} is out of range", handed.process_id))?;
        let owner = alive(pidfd, pid, &scope_of(tap.index()))?;
        let guest = adopt(taken.guest.take(), "the guest connection", true)?;
        let stdout = adopt(taken.stdout.take(), "the box's standard output", false)?;
        let stderr = adopt(taken.stderr.take(), "the box's standard error", false)?;
        let stream = std::os::unix::net::UnixStream::from(guest);
        stream
            .set_nonblocking(true)
            .map_err(|error| format!("making the guest connection non-blocking: {error}"))?;
        let stream = UnixStream::from_std(stream).map_err(|error| format!("adopting the guest connection: {error}"))?;
        let mut decoder = Decoder::default();
        decoder.push(
            &STANDARD
                .decode(handed.guest_buffer.as_bytes())
                .map_err(|error| format!("guestBuffer is not base64: {error}"))?,
        );
        tail_of(&stdout, &machine.console, "the box's standard output")?;
        tail_of(&stderr, &machine.console, "the box's standard error")?;
        if let Ok(mut tail) = machine.console.lock() {
            tail.extend(STANDARD.decode(handed.console_tail.as_bytes()).unwrap_or_default());
        }
        machine.stdout = Some(stdout);
        machine.stderr = Some(stderr);
        machine.exit = Some(watched(pidfd)?);
        machine.baseline = baseline(pid);
        machine.process = Some(Process::Adopted(Adopted {
            pid,
            pidfd: pidfd
                .try_clone()
                .map_err(|error| format!("keeping Firecracker process {pid}: {error}"))?,
            owner: Some(owner),
        }));
        Ok((machine, VsockGuest { stream, decoder }))
    }
}

fn scopes(listing: &str) -> Vec<(u8, String)> {
    listing
        .split("\n\n")
        .filter_map(|unit| {
            let mut index = None;
            let mut group = String::new();
            for line in unit.lines() {
                if let Some(scope) = line.strip_prefix("Id=") {
                    index = scope
                        .strip_prefix("tumpel-box")
                        .and_then(|rest| rest.strip_suffix(".scope"))
                        .and_then(|number| number.parse::<u8>().ok())
                        .filter(|index| scope_of(*index) == scope);
                }
                if let Some(path) = line.strip_prefix("ControlGroup=") {
                    group = path.to_string();
                }
            }
            Some((index?, group))
        })
        .collect()
}

fn box_scopes(command: &[&str]) -> Result<String, String> {
    let listed = std::process::Command::new("systemctl")
        .arg("--user")
        .args(command)
        .arg("tumpel-box*.scope")
        .stdin(Stdio::null())
        .output()
        .map_err(|error| format!("starting systemctl to list the box scopes: {error}"))?;
    if !listed.status.success() {
        return Err(format!(
            "listing the box scopes failed with {}: {}; run the supervisor from its systemd user unit",
            listed.status,
            String::from_utf8_lossy(&listed.stderr).trim()
        ));
    }
    Ok(String::from_utf8_lossy(&listed.stdout).into_owned())
}

fn scope_pid(cgroups: &Path, index: u8, group: &str) -> Result<libc::pid_t, String> {
    let scope = scope_of(index);
    if group.is_empty() {
        return Err(format!("{scope} runs no process"));
    }
    let procs = cgroups.join(group.trim_start_matches('/')).join("cgroup.procs");
    let listed = std::fs::read_to_string(&procs).map_err(|error| format!("reading {}: {error}", procs.display()))?;
    match listed.split_whitespace().collect::<Vec<_>>()[..] {
        [pid] => pid
            .parse()
            .map_err(|error| format!("{} lists {pid:?}, not a process id: {error}", procs.display())),
        ref pids => Err(format!(
            "{scope} runs {} processes, and a box scope runs its Firecracker process alone",
            pids.len()
        )),
    }
}

#[derive(Default)]
struct Held {
    session: Option<String>,
    image: Option<String>,
    layer: Option<String>,
}

impl Firecracker {
    fn scanned(&self, listing: &str, cgroups: &Path) -> Result<ScannedBoxes, String> {
        let canonical = |dir: &Path| {
            dir.canonicalize()
                .map_err(|error| format!("resolving {}: {error}", dir.display()))
        };
        let layers = LayerCache::new(&canonical(&self.images)?, NonZeroU32::MIN);
        let sessions = canonical(&self.data)?.join("sessions");
        Ok(scopes(listing)
            .into_iter()
            .map(|(index, group)| (index, self.scan_box(cgroups, &sessions, &layers, index, &group)))
            .collect())
    }

    fn scan_box(
        &self,
        cgroups: &Path,
        sessions: &Path,
        layers: &LayerCache,
        index: u8,
        group: &str,
    ) -> Result<Scanned, String> {
        let pid = scope_pid(cgroups, index, group)?;
        let held = held(pid, sessions, layers)?;
        let session = held
            .session
            .ok_or_else(|| format!("Firecracker process {pid} holds no box disk open"))?;
        let session_id = EntityId::try_from(session.as_str())
            .map_err(|error| format!("Firecracker process {pid} holds the disk of session {session:?}: {error}"))?;
        let digest = held
            .image
            .ok_or_else(|| format!("Firecracker process {pid} holds no image from the image cache open"))?;
        let missing = |named: &str| {
            format!("Firecracker process {pid} runs {named}, and its manifest is gone from the image cache")
        };
        let image = match held.layer {
            None => Boot::Full(
                images::cached(&self.images, &digest)
                    .map_err(|refusal| refusal.detail)?
                    .ok_or_else(|| missing(&format!("image {digest}")))?,
            ),
            Some(layer) => Boot::Layered(Layered {
                base: images::cached_base(&self.images, &digest)
                    .map_err(|refusal| refusal.detail)?
                    .ok_or_else(|| missing(&format!("base {digest}")))?,
                layer: layers::cached(layers, &layer)
                    .map_err(|refusal| refusal.detail)?
                    .ok_or_else(|| missing(&format!("harness layer {layer}")))?,
            }),
        };
        let size = Size {
            memory_mib: booted_memory(&self.data.join(format!("box{index}")).join("api.sock"))?,
            disk_mib: self.booted_disk(&session_id)?,
        };
        Ok(Scanned {
            pid,
            session_id,
            image,
            size,
        })
    }
}

fn held(pid: libc::pid_t, sessions: &Path, layers: &LayerCache) -> Result<Held, String> {
    let fds = PathBuf::from(format!("/proc/{pid}/fd"));
    let listed = std::fs::read_dir(&fds)
        .and_then(Iterator::collect::<std::io::Result<Vec<_>>>)
        .map_err(|error| format!("listing {}: {error}", fds.display()))?;
    let mut held = Held::default();
    for entry in listed {
        let path = match std::fs::read_link(entry.path()) {
            Ok(path) => path,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(format!("reading {}: {error}", entry.path().display())),
        };
        let stem = path.file_stem().map(|stem| stem.to_string_lossy().into_owned());
        let extension = path.extension().and_then(|extension| extension.to_str());
        if let Ok(inside) = path.strip_prefix(sessions) {
            held.session = inside
                .components()
                .next()
                .map(|session| session.as_os_str().to_string_lossy().into_owned());
        } else if path.parent() == Some(layers.images.as_path()) && extension == Some("ext4") {
            held.image = stem;
        } else if path.parent() == Some(layers.dir.as_path()) && extension == Some("squashfs") {
            held.layer = stem;
        }
    }
    Ok(held)
}

impl Vmm for Firecracker {
    type Machine = FirecrackerBox;
    type Upper = Ext4Upper;

    fn machine(&self, session_id: &EntityId, tap: &Tap) -> Result<FirecrackerBox, String> {
        Ok(FirecrackerBox {
            binary: self.binary.clone(),
            images: self.images.clone(),
            dir: self.data.join(format!("box{}", tap.index())),
            index: tap.index(),
            session: session_dir(&self.data, session_id)?,
            device: tap.device(),
            mac: tap.guest_mac(),
            boot_args: format!("{BOOT_ARGS} {}", tap.kernel_ip()),
            vcpus: self.vcpus,
            memory_mib: tap.memory_mib(),
            overlay_bytes: u64::from(tap.disk_mib().get()) * 1024 * 1024,
            process: None,
            exit: None,
            baseline: None,
            stdout: None,
            stderr: None,
            console: Arc::new(Mutex::new(VecDeque::with_capacity(CONSOLE_TAIL))),
        })
    }

    fn reattach(
        &self,
        session_id: &EntityId,
        tap: &Tap,
        handed: &SupervisorHandoverMachine,
    ) -> Result<(FirecrackerBox, VsockGuest), String> {
        let mut taken = Taken::from(handed);
        let pidfd = handed_pid(handed)
            .ok_or_else(|| format!("process id {} is out of range", handed.process_id))
            .and_then(pin)?;
        let attached = self
            .attach_box(session_id, tap, handed, &pidfd, &mut taken)
            .and_then(|(machine, guest)| machine.home(&guest).map(|()| (machine, guest)));
        if attached.is_err() {
            let ended = end_pinned(&pidfd);
            eprintln!(
                "tumpel-supervisor: ending box {} that was not taken over: Firecracker process {} {ended}",
                tap.index(),
                handed.process_id
            );
        }
        drop(taken);
        attached
    }

    fn booted_memory(&self, handed: &SupervisorHandoverMachine) -> Result<NonZeroU32, String> {
        booted_memory(Path::new(&handed.api_socket))
    }

    fn booted_disk(&self, session_id: &EntityId) -> Result<NonZeroU32, String> {
        let drive = session_dir(&self.data, session_id)?.join(OVERLAY_DRIVE);
        let bytes = std::fs::metadata(&drive)
            .map_err(|error| format!("reading the size of the box disk {}: {error}", drive.display()))?
            .len();
        u32::try_from(bytes / (1024 * 1024))
            .ok()
            .and_then(NonZeroU32::new)
            .ok_or_else(|| {
                format!(
                    "the box disk {} holds {bytes} bytes, not a size in whole MiB a box boots with",
                    drive.display()
                )
            })
    }

    fn disk(&self, drives: &[String]) -> Result<Disk, String> {
        crate::usage::disk(&self.data, drives).map_err(|error| format!("{error:#}"))
    }

    fn discard(&self, handed: &SupervisorHandoverMachine) {
        let taken = Taken::from(handed);
        if let Some(pid) = handed_pid(handed) {
            end_child(pid);
        }
        drop(taken);
    }

    fn scan(&self) -> Result<ScannedBoxes, String> {
        let listed = box_scopes(&["show", "--property=Id,ControlGroup"])?;
        self.scanned(&listed, Path::new("/sys/fs/cgroup"))
    }

    fn end_unclaimed(&self, claimed: &[u8]) -> Result<(), String> {
        let listed = box_scopes(&["list-units", "--all", "--plain", "--no-legend"])?;
        let kept: Vec<String> = claimed.iter().copied().map(scope_of).collect();
        let unclaimed: Vec<String> = listed
            .lines()
            .filter_map(|line| line.split_whitespace().next())
            .filter(|scope| !kept.iter().any(|kept| kept == scope))
            .map(str::to_string)
            .collect();
        if unclaimed.is_empty() {
            return Ok(());
        }
        eprintln!(
            "tumpel-supervisor: stopping {}, boxes this supervisor could not take over",
            unclaimed.join(" ")
        );
        stop_scopes(&unclaimed)
    }

    fn remove_leftovers(&self, boxes: &[u8], sessions: &[EntityId]) -> Result<(), String> {
        remove_leftovers(&self.data, boxes, sessions)
    }

    fn open_upper(&self, drive: &Path) -> Result<Ext4Upper, String> {
        Ext4Upper::load(drive)
    }

    fn staging(&self, session_id: &EntityId) -> Result<PathBuf, String> {
        session_dir(&self.data, session_id)
    }

    fn image_cache(&self) -> PathBuf {
        self.images.clone()
    }
}

fn out_of_memory(process: &mut Process, baseline: &Baseline, index: u8, memory_mib: NonZeroU32) -> Option<String> {
    let slice = &baseline.slice;
    if !process.killed() {
        return None;
    }
    let sampled = oom_kills(slice).and_then(|kills| {
        Ok((
            kills,
            read_slice(slice, "memory.current")?,
            read_slice(slice, "memory.max")?,
        ))
    });
    let (kills, held, budget) = match sampled {
        Ok(sampled) => sampled,
        Err(error) => {
            eprintln!("tumpel-supervisor: {error}; the turn of box {index} keeps the reason it failed with");
            return None;
        }
    };
    let rose = kills.checked_sub(baseline.oom_kills).filter(|rose| *rose > 0)?;
    Some(format!(
        "the Firecracker process of box {index} ({memory_mib} MiB) was killed by a signal this supervisor did not send, and {BOX_SLICE} counted {rose} more OOM kills since the box started; the boxes held {} of a {} budget when the supervisor checked, and the count also takes kills for the host's own memory shortage. Send the turn again",
        mebibytes(&held),
        mebibytes(&budget)
    ))
}

pub struct FirecrackerBox {
    binary: PathBuf,
    images: PathBuf,
    dir: PathBuf,
    index: u8,
    session: PathBuf,
    device: String,
    mac: String,
    boot_args: String,
    vcpus: u32,
    memory_mib: NonZeroU32,
    overlay_bytes: u64,
    process: Option<Process>,
    exit: Option<Arc<AsyncFd<OwnedFd>>>,
    baseline: Option<Baseline>,
    stdout: Option<OwnedFd>,
    stderr: Option<OwnedFd>,
    console: Arc<Mutex<VecDeque<u8>>>,
}

impl Drop for FirecrackerBox {
    fn drop(&mut self) {
        if self.process.is_some() {
            eprintln!(
                "tumpel-supervisor: box {} ({}) of session {} was dropped while its Firecracker process ran, which ends that process unlogged. Console: {}",
                self.index,
                scope_of(self.index),
                self.session_name(),
                self.console_tail()
            );
        }
    }
}

impl FirecrackerBox {
    fn session_name(&self) -> String {
        self.session
            .file_name()
            .map_or_default(|name| name.to_string_lossy().into_owned())
    }

    fn home(&self, guest: &VsockGuest) -> Result<(), String> {
        let pid = self
            .process
            .as_ref()
            .and_then(Process::id)
            .and_then(|pid| libc::pid_t::try_from(pid).ok())
            .ok_or_else(|| "the box has no running Firecracker process".to_string())?;
        let scope = scope_of(self.index);
        if in_scope(pid, &scope) {
            return Ok(());
        }
        move_into_scope(pid, &scope)?;
        fd_store::keep(self.index, fd_store::GUEST, guest.stream.as_fd())?;
        for (role, fd) in [(fd_store::STDOUT, &self.stdout), (fd_store::STDERR, &self.stderr)] {
            if let Some(fd) = fd {
                fd_store::keep(self.index, role, fd.as_fd())?;
            }
        }
        Ok(())
    }

    fn api_socket(&self) -> PathBuf {
        self.dir.join("api.sock")
    }

    fn vsock(&self) -> PathBuf {
        self.dir.join("v.sock")
    }

    fn ready_socket(&self) -> PathBuf {
        self.dir.join(format!("v.sock_{READY_PORT}"))
    }

    fn clear_sockets(&self) -> Result<(), String> {
        remove(&self.api_socket())?;
        remove(&self.vsock())?;
        remove(&self.ready_socket())
    }

    async fn call(&self, method: &str, path: &str, body: &Value) -> Result<(), String> {
        api(&self.api_socket(), method, path, body).await
    }

    async fn spawn(&mut self) -> Result<(), String> {
        create_private_dir(&self.dir)?;
        self.clear_sockets()?;
        let mut child = Command::new("systemd-run")
            .args(scope_args(&scope_of(self.index)))
            .arg("--")
            .arg(&self.binary)
            .arg("--api-sock")
            .arg(self.api_socket())
            .args(["--level", "Warning"])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .map_err(|error| {
                format!(
                    "starting {} in its own systemd user scope: {error}; install systemd-run and run the supervisor from its systemd user unit",
                    self.binary.display()
                )
            })?;
        if let Some(stdout) = child.stdout.take() {
            let stdout = stdout
                .into_owned_fd()
                .map_err(|error| format!("taking the box's standard output: {error}"))?;
            tail_of(&stdout, &self.console, "the box's standard output")?;
            fd_store::keep(self.index, fd_store::STDOUT, stdout.as_fd())?;
            self.stdout = Some(stdout);
        }
        if let Some(stderr) = child.stderr.take() {
            let stderr = stderr
                .into_owned_fd()
                .map_err(|error| format!("taking the box's standard error: {error}"))?;
            tail_of(&stderr, &self.console, "the box's standard error")?;
            fd_store::keep(self.index, fd_store::STDERR, stderr.as_fd())?;
            self.stderr = Some(stderr);
        }
        let socket = self.api_socket();
        self.process = Some(Process::Spawned(child));
        let Some(Process::Spawned(child)) = self.process.as_mut() else {
            return Err("the box is not running".to_string());
        };
        while UnixStream::connect(&socket).await.is_err() {
            if let Ok(Some(status)) = child.try_wait() {
                return Err(format!(
                    "Firecracker exited with {status} before opening its API socket; check that firecrackerPath in runtime.json names it"
                ));
            }
            tokio::time::sleep(API_WAIT_STEP).await;
        }
        let pid = child
            .id()
            .and_then(|pid| libc::pid_t::try_from(pid).ok())
            .ok_or_else(|| "Firecracker ended right after opening its API socket".to_string())?;
        self.exit = Some(watched(&pin(pid)?)?);
        self.baseline = baseline(pid);
        Ok(())
    }

    async fn connect(&self) -> Result<(VsockGuest, GuestHello), String> {
        let mut stream = UnixStream::connect(self.vsock())
            .await
            .map_err(|error| format!("connecting to the box's vsock at {}: {error}", self.vsock().display()))?;
        stream
            .write_all(format!("CONNECT {GUEST_PORT}\n").as_bytes())
            .await
            .map_err(|error| format!("asking for guest port {GUEST_PORT}: {error}"))?;
        let mut answer = Vec::new();
        loop {
            let byte = stream
                .read_u8()
                .await
                .map_err(|error| format!("guest port {GUEST_PORT} refused the connection: {error}"))?;
            if byte == b'\n' {
                break;
            }
            answer.push(byte);
        }
        if !answer.starts_with(b"OK ") {
            return Err(format!(
                "guest port {GUEST_PORT} answered {:?}",
                String::from_utf8_lossy(&answer)
            ));
        }
        VsockGuest {
            stream,
            decoder: Decoder::default(),
        }
        .hello()
        .await
    }

    fn layout(&self, boot: &Boot) -> Result<Layout, String> {
        match boot {
            Boot::Full(image) => {
                let fix = format!("build it with npm run guest:image -- {}", *image.harness.harness);
                Ok(Layout {
                    rootfs: present(self.images.join(format!("{}.ext4", *image.image_digest)), &fix)?,
                    kernel: present(self.images.join(format!("{}.vmlinux", *image.kernel_digest)), &fix)?,
                    drives: Vec::new(),
                    args: String::new(),
                    restore_arg: "",
                })
            }
            Boot::Layered(layered) => {
                let base = &layered.base;
                let fix = format!(
                    "delete {}.json from the image cache and the supervisor fetches the base again",
                    *base.image_digest
                );
                let harness = &layered.layer.manifest.harness;
                Ok(Layout {
                    rootfs: present(self.images.join(format!("{}.ext4", *base.image_digest)), &fix)?,
                    kernel: present(self.images.join(format!("{}.vmlinux", *base.kernel_digest)), &fix)?,
                    drives: vec![
                        (
                            "guest",
                            present(
                                guest_drive::path(&self.images)?,
                                "restart the supervisor, which writes its guest drive at start",
                            )?,
                        ),
                        (
                            "layer",
                            present(
                                layered.layer.path.clone(),
                                "the layer was deleted outside the supervisor; send the turn again to fetch it",
                            )?,
                        ),
                    ],
                    args: format!(
                        " tumpel.harness={}/{}",
                        boot_word(&harness.harness, "harness")?,
                        boot_word(&harness.harness_version, "harness version")?
                    ),
                    restore_arg: " tumpel.restore=vde",
                })
            }
        }
    }

    async fn attach(&self, id: &str, path: &Path, read_only: bool) -> Result<(), String> {
        self.call(
            "PUT",
            &format!("/drives/{id}"),
            &json!({ "drive_id": id, "path_on_host": path, "is_root_device": id == "rootfs", "is_read_only": read_only }),
        )
        .await
    }
}

type Exit = std::pin::Pin<Box<dyn Future<Output = Result<(), String>> + Send>>;

impl Machine for FirecrackerBox {
    type Guest = VsockGuest;
    type Exit = Exit;

    async fn start(&mut self, boot: &Boot, restore: Option<&Path>) -> Result<(VsockGuest, GuestHello), String> {
        let layout = self.layout(boot)?;
        let boot_args = format!(
            "{}{}{}",
            self.boot_args,
            layout.args,
            if restore.is_some() { layout.restore_arg } else { "" }
        );
        create_private_dir(&self.session)?;
        let overlay = self.drive();
        remove(&overlay)?;
        create_private_file(&overlay)
            .and_then(|file| file.set_len(self.overlay_bytes))
            .map_err(|error| format!("creating the overlay drive {}: {error}", overlay.display()))?;
        self.clear_console();
        self.spawn().await?;
        let ready = UnixListener::bind(self.ready_socket())
            .map_err(|error| format!("listening on {}: {error}", self.ready_socket().display()))?;
        self.call(
            "PUT",
            "/machine-config",
            &json!({ "vcpu_count": self.vcpus, "mem_size_mib": self.memory_mib }),
        )
        .await?;
        self.call(
            "PUT",
            "/boot-source",
            &json!({ "kernel_image_path": layout.kernel, "boot_args": boot_args }),
        )
        .await?;
        self.attach("rootfs", &layout.rootfs, true).await?;
        self.attach("overlay", &overlay, false).await?;
        for (id, path) in &layout.drives {
            self.attach(id, path, true).await?;
        }
        if let Some(restore) = restore {
            self.attach("restore", restore, true).await?;
        }
        self.call(
            "PUT",
            "/network-interfaces/eth0",
            &json!({ "iface_id": "eth0", "host_dev_name": self.device, "guest_mac": self.mac }),
        )
        .await?;
        self.call(
            "PUT",
            "/vsock",
            &json!({ "guest_cid": GUEST_CID, "uds_path": self.vsock() }),
        )
        .await?;
        self.call("PUT", "/actions", &json!({ "action_type": "InstanceStart" }))
            .await?;
        let Some(Process::Spawned(process)) = self.process.as_mut() else {
            return Err("the box is not running".to_string());
        };
        let announcement = tokio::select! {
            accepted = ready.accept() => accepted.map_err(|error| format!("accepting the guest's ready call: {error}"))?.0,
            status = process.wait() => {
                return Err(format!("the box shut down while booting ({})", status.map_or_else(|error| error.to_string(), |status| status.to_string())));
            }
        };
        VsockGuest {
            stream: announcement,
            decoder: Decoder::default(),
        }
        .hello()
        .await?;
        drop(ready);
        remove(&self.ready_socket())?;
        let (guest, hello) = self.connect().await?;
        fd_store::keep(self.index, fd_store::GUEST, guest.stream.as_fd())?;
        Ok((guest, hello))
    }

    async fn pause(&mut self) -> Result<(), String> {
        self.call("PATCH", "/vm", &json!({ "state": "Paused" })).await
    }

    async fn resume(&mut self) -> Result<(), String> {
        self.call("PATCH", "/vm", &json!({ "state": "Resumed" })).await
    }

    fn drive(&self) -> PathBuf {
        self.session.join(OVERLAY_DRIVE)
    }

    async fn stop(mut self) -> Stopped {
        self.exit = None;
        let exit = match self.process.take() {
            Some(process) => process.kill().await,
            None => "was not running".to_string(),
        };
        let exit = format!("process in {} {exit}", scope_of(self.index));
        let cleared = fd_store::forget_box(self.index)
            .and_then(|()| remove_dir(&self.dir))
            .map_err(|error| format!("BoxNotCleared: tearing down box {}: {error}", self.index));
        Stopped { exit, cleared }
    }

    fn exit(&self) -> Exit {
        let (exit, index) = (self.exit.clone(), self.index);
        Box::pin(async move {
            let Some(exit) = exit else {
                return std::future::pending().await;
            };
            exit.readable().await.map(drop).map_err(|error| {
                format!(
                    "watching the Firecracker process of box {index} ({}) for its end failed: {error}",
                    scope_of(index)
                )
            })
        })
    }

    fn out_of_memory(&mut self) -> Option<String> {
        out_of_memory(
            self.process.as_mut()?,
            self.baseline.as_ref()?,
            self.index,
            self.memory_mib,
        )
    }

    fn console_tail(&self) -> String {
        console_text(&tail_bytes(&self.console))
    }

    fn clear_console(&mut self) {
        if let Ok(mut tail) = self.console.lock() {
            tail.clear();
        }
    }

    fn record(&self) -> Result<SupervisorHandoverMachine, String> {
        let process_id = self
            .process
            .as_ref()
            .and_then(Process::id)
            .and_then(std::num::NonZeroU32::new)
            .ok_or_else(|| "the box has no running Firecracker process".to_string())?;
        Ok(SupervisorHandoverMachine {
            api_socket: bounded(
                "the Firecracker API socket path",
                self.api_socket().display().to_string(),
            )?,
            console_tail: bounded("the empty console tail", String::new())?,
            guest_buffer: bounded("the empty guest buffer", String::new())?,
            guest_fd: -1,
            process_id,
            stderr_fd: -1,
            stdout_fd: -1,
            vsock: bounded("the vsock path", self.vsock().display().to_string())?,
        })
    }

    /// SAFETY: `shutdown` takes the guest socket, which `guest` keeps open for the call, and no pointer.
    async fn reconnect(&mut self, guest: &mut VsockGuest) -> Result<(), String> {
        if unsafe { libc::shutdown(guest.stream.as_raw_fd(), libc::SHUT_RDWR) } < 0 {
            return Err(format!(
                "closing the guest connection the stopped supervisor left: {}",
                std::io::Error::last_os_error()
            ));
        }
        fd_store::forget(self.index, fd_store::GUEST)?;
        let (fresh, _) = self.connect().await?;
        fd_store::keep(self.index, fd_store::GUEST, fresh.stream.as_fd())?;
        *guest = fresh;
        Ok(())
    }

    fn hand_over(mut self, guest: VsockGuest) -> Result<SupervisorHandoverMachine, String> {
        let machine = SupervisorHandoverMachine {
            console_tail: bounded("the console tail", STANDARD.encode(tail_bytes(&self.console)))?,
            guest_buffer: bounded(
                "the guest bytes buffered past the last frame",
                STANDARD.encode(guest.decoder.buffered()),
            )?,
            ..self.record()?
        };
        self.exit = None;
        if let Some(process) = self.process.take() {
            process.keep();
        }
        Ok(machine)
    }
}

#[cfg(test)]
mod tests;

#[cfg(all(test, feature = "host-tests"))]
mod host_tests;
