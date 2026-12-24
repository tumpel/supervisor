use std::io::{ErrorKind, Read, Write};
use std::num::NonZeroU32;
use std::os::fd::{AsRawFd, IntoRawFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures_util::FutureExt;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use serde_json::json;
use tumpel_guest::encode;
use tumpel_protocol::types::{EntityId, GuestMessage, SupervisorHandoverBox, SupervisorHandoverMachine};

use super::{
    adopt, alive, booted_memory, end_child, keep_tail, memory_controller, own_uid, pin, record_memory, recorded_memory,
    scope_args, take, Firecracker, KvmAccess, Owner, Process, Records, Taken, API_ANSWER, KVM,
};
use crate::lifecycle::{Guest, Machine, Vmm};
use crate::pool::{Disk, Size, TapPool};

const BOX: Size = Size {
    memory_mib: NonZeroU32::new(4096).expect("a positive size"),
    disk_mib: NonZeroU32::new(32_768).expect("a positive size"),
};

const ROOMY: Disk = Disk {
    total_mib: 1 << 30,
    free_mib: 1 << 29,
    written_mib: 0,
    suspended_mib: 0,
};

pub(crate) fn sleeper() -> libc::pid_t {
    let id = std::process::Command::new("sleep")
        .arg("60")
        .spawn()
        .map(|child| child.id())
        .expect("sleep starts");
    libc::pid_t::try_from(id).expect("a pid")
}

pub(crate) fn zombie(pid: libc::pid_t) {
    unsafe { libc::kill(pid, libc::SIGKILL) };
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let id = libc::id_t::try_from(pid).expect("a pid");
    let waited = unsafe { libc::waitid(libc::P_PID, id, &raw mut info, libc::WEXITED | libc::WNOWAIT) };
    assert_eq!(waited, 0, "the child ends and stays a zombie");
}

const SCOPE: &str = "tumpel-box0.scope";

pub(crate) fn in_notified_child(test: &str, body: impl std::future::Future<Output = ()>) {
    const CHILD: &str = "TUMPEL_TEST_NOTIFIED_CHILD";
    if std::env::var_os(CHILD).is_none() {
        let output = std::process::Command::new(std::env::current_exe().expect("this test binary"))
            .args(["--exact", test, "--nocapture"])
            .env(CHILD, "1")
            .output()
            .expect("the test runs in its own process");
        assert!(
            output.status.success(),
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let socket = std::env::temp_dir().join(format!("tumpel-notify-{}.sock", std::process::id()));
    let systemd = std::os::unix::net::UnixDatagram::bind(&socket).expect("a stand-in for systemd");
    std::env::set_var("NOTIFY_SOCKET", &socket);
    unsafe { crate::fd_store::take_notify_socket(false) }.expect("the test takes the notify socket");
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("a runtime")
        .block_on(body);
    drop(systemd);
    std::fs::remove_file(&socket).expect("removing the stand-in socket");
}

pub(crate) fn reaped(pid: libc::pid_t) -> bool {
    pin(pid).is_err()
}

fn own_cgroup() -> String {
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").expect("this process's cgroup");
    cgroups
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .and_then(|path| path.rsplit('/').next())
        .expect("a unified cgroup")
        .to_string()
}

#[test]
fn a_new_box_scope_joins_the_box_slice_and_keeps_its_memory_out_of_swap() {
    let args = scope_args("tumpel-box0.scope").join(" ");
    assert!(
        args.contains("--slice tumpel-boxes.slice --property=MemorySwapMax=0"),
        "{args}"
    );
}

#[test]
fn alive_tells_a_running_child_from_a_zombie_and_a_stranger() {
    let pid = sleeper();
    let pidfd = pin(pid).expect("the child is pinned");
    assert_eq!(alive(&pidfd, pid, SCOPE), Ok(Owner::Child));
    zombie(pid);
    let ended = alive(&pidfd, pid, SCOPE).expect_err("a zombie is no live box");
    assert!(ended.contains("ended during the handover with signal 9"), "{ended}");
    assert!(!reaped(pid), "alive leaves the pinned zombie to its cleanup");
    end_child(pid);
    assert!(reaped(pid), "the cleanup reaps the zombie");
    let init = pin(1).expect("init is pinned");
    let stranger = alive(&init, 1, SCOPE).expect_err("init runs in no box scope");
    assert!(stranger.contains("runs in no tumpel-box0.scope"), "{stranger}");
}

#[test]
fn a_process_that_is_no_child_is_a_box_only_inside_the_scope_of_its_box() {
    let output = std::process::Command::new("sh")
        .args(["-c", "sleep 60 >/dev/null 2>&1 & echo $!"])
        .output()
        .expect("sh starts");
    let pid: libc::pid_t = String::from_utf8(output.stdout)
        .expect("a pid")
        .trim()
        .parse()
        .expect("a pid");
    let scope = own_cgroup();
    let pidfd = pin(pid).expect("the process is pinned");
    let adopted = alive(&pidfd, pid, &scope);
    let other = alive(&pidfd, pid, "tumpel-box9.scope");
    unsafe { libc::kill(pid, libc::SIGKILL) };
    assert_eq!(adopted, Ok(Owner::Scope(scope)));
    assert!(other.is_err_and(|error| error.contains("runs in no tumpel-box9.scope")));
}

#[test]
fn adopt_takes_only_the_descriptor_kind_it_was_handed() {
    let (socket, _peer) = UnixStream::pair().expect("a socket pair");
    let (reader, _writer) = std::io::pipe().expect("a pipe");
    let socket = socket.into_raw_fd();
    let reader = OwnedFd::from(reader).into_raw_fd();
    assert!(adopt(take(socket), "the guest connection", true).is_ok());
    let wrong = adopt(take(reader), "the guest connection", true).expect_err("a pipe is no socket");
    assert!(wrong.contains("is no socket"), "{wrong}");
    let (socket, _peer) = UnixStream::pair().expect("a socket pair");
    let wrong = adopt(take(socket.into_raw_fd()), "standard output", false).expect_err("a socket is no pipe");
    assert!(wrong.contains("is no pipe"), "{wrong}");
    assert!(take(2).is_none(), "standard error is never adopted");
    assert!(
        take(1_000_000).is_none(),
        "a descriptor this process does not hold is never adopted"
    );
}

pub(crate) struct Handed {
    pub(crate) machine: SupervisorHandoverMachine,
    pub(super) peer: UnixStream,
    stdout: std::io::PipeWriter,
    stderr: std::io::PipeWriter,
    rest: Vec<u8>,
}

pub(crate) fn firecracker_on(data: PathBuf) -> Firecracker {
    Firecracker {
        kvm: KvmAccess::to(KVM),
        binary: PathBuf::from("firecracker"),
        images: data.join("images"),
        data,
        vcpus: 1,
    }
}

pub(super) fn firecracker(name: &str) -> Firecracker {
    let data = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/firecracker-tests")
        .join(name);
    if data.exists() {
        std::fs::remove_dir_all(&data).expect("clearing the last run");
    }
    firecracker_on(data)
}

pub(super) fn handed(vmm: &Firecracker, pid: libc::pid_t, guest_is_socket: bool) -> Handed {
    handed_at(vmm, pid, guest_is_socket, 0)
}

pub(crate) fn handed_at(vmm: &Firecracker, pid: libc::pid_t, guest_is_socket: bool, index: u8) -> Handed {
    let (guest, peer) = UnixStream::pair().expect("a socket pair");
    let (out, stdout) = std::io::pipe().expect("a pipe");
    let (err, stderr) = std::io::pipe().expect("a pipe");
    let guest_fd = if guest_is_socket {
        guest.into_raw_fd()
    } else {
        let (reader, writer) = std::io::pipe().expect("a pipe");
        std::mem::forget(writer);
        OwnedFd::from(reader).into_raw_fd()
    };
    let message: GuestMessage =
        serde_json::from_value(json!({ "type": "TurnLine", "turnId": "turn-1", "lineSeq": 1, "text": "one" }))
            .expect("a guest message");
    let frame = encode(&message).expect("a frame");
    let (first, rest) = frame.split_at(3);
    let dir = vmm.data.join(format!("box{index}"));
    Handed {
        machine: SupervisorHandoverMachine {
            api_socket: dir
                .join("api.sock")
                .display()
                .to_string()
                .try_into()
                .expect("a socket path"),
            console_tail: STANDARD.encode("booted\n").try_into().expect("a console tail"),
            guest_buffer: STANDARD.encode(first).try_into().expect("a guest buffer"),
            guest_fd,
            guest_protocol_version: None,
            process_id: NonZeroU32::new(u32::try_from(pid).expect("a pid")).expect("a pid"),
            stderr_fd: OwnedFd::from(err).into_raw_fd(),
            stdout_fd: OwnedFd::from(out).into_raw_fd(),
            vsock: dir
                .join("v.sock")
                .display()
                .to_string()
                .try_into()
                .expect("a vsock path"),
        },
        peer,
        stdout,
        stderr,
        rest: rest.to_vec(),
    }
}

fn released(pipe: &mut std::io::PipeWriter) -> bool {
    let capacity = unsafe { libc::fcntl(pipe.as_raw_fd(), libc::F_GETPIPE_SZ) };
    let overflow = vec![0u8; usize::try_from(capacity).expect("a pipe capacity") + 1];
    pipe.write_all(&overflow)
        .is_err_and(|error| error.kind() == ErrorKind::BrokenPipe)
}

pub(crate) fn closed(handed: &mut Handed) -> bool {
    let pipes = released(&mut handed.stdout) && released(&mut handed.stderr);
    let mut byte = [0u8; 1];
    let socket = handed.peer.read(&mut byte).is_ok_and(|read| read == 0);
    pipes && socket
}

#[test]
fn reattach_adopts_a_live_child_and_its_guest_connection_where_the_old_binary_left_off() {
    in_notified_child(
        "firecracker::tests::reattach_adopts_a_live_child_and_its_guest_connection_where_the_old_binary_left_off",
        async {
            let vmm = firecracker("reattach-live");
            let tap = TapPool::new(4096, BOX).claim(BOX, ROOMY).expect("tap");
            let pid = sleeper();
            let mut handed = handed(&vmm, pid, true);
            let session = "session-1".try_into().expect("session id");
            let (machine, mut guest) = vmm
                .attach_box(
                    &session,
                    &tap,
                    &handed.machine,
                    &pin(pid).expect("pinned"),
                    &mut Taken::from(&handed.machine),
                )
                .expect("the box is adopted");
            handed
                .peer
                .write_all(&handed.rest)
                .expect("the guest writes the rest of its frame");
            let GuestMessage::GuestTurnLine(line) = guest.receive().await.expect("a message") else {
                panic!("the guest sent its line");
            };
            assert_eq!(line.text.as_str(), "one");
            assert!(machine.console_tail().contains("booted"));
            let stopped = machine
                .stop()
                .await
                .expect("the stop ends the process and clears the box");
            assert!(stopped.contains("was stopped and ended with signal 9"), "{stopped}");
            assert!(reaped(pid), "stopping an adopted box kills and reaps its process");
        },
    );
}

#[tokio::test]
async fn a_box_launch_refused_the_kvm_device_marks_the_host_and_names_the_fix() {
    let mut vmm = firecracker("kvm-refused");
    vmm.kvm = KvmAccess::to("/sys/kernel/uevent_seqnum");
    let tap = TapPool::new(4096, BOX).claim(BOX, ROOMY).expect("tap");
    let session = "session-1".try_into().expect("session id");
    let mut machine = vmm.machine(&session, &tap).expect("a box");

    let failure = machine.spawn().await;

    let fix = "cannot open /sys/kernel/uevent_seqnum (Permission denied (os error 13); to fix it, run tumpel-supervisor install on the host)";
    assert_eq!(failure, Err(format!("this host {fix}")));
    assert_eq!(vmm.kvm_refused().borrow().as_deref(), Some(fix));
}

#[tokio::test]
async fn a_stop_whose_kill_fails_reports_it_and_leaves_the_process_running() {
    let vmm = firecracker("stop-kill-fails");
    let tap = TapPool::new(4096, BOX).claim(BOX, ROOMY).expect("tap");
    let pid = sleeper();
    let handed = handed(&vmm, pid, true);
    let session = "session-1".try_into().expect("session id");
    let (mut machine, _guest) = vmm
        .attach_box(
            &session,
            &tap,
            &handed.machine,
            &pin(pid).expect("pinned"),
            &mut Taken::from(&handed.machine),
        )
        .expect("the box is adopted");
    let Some(Process::Adopted(adopted)) = machine.process.as_mut() else {
        panic!("the box holds its adopted process");
    };
    adopted.owner = Some(Owner::Scope("tumpel-box-missing.scope".to_string()));
    let dir = machine.dir.clone();
    std::fs::create_dir_all(&dir).expect("the box directory");
    let error = machine.stop().await.expect_err("a failed kill fails the stop");
    let running = alive(&pin(pid).expect("the process is still there"), pid, SCOPE);
    unsafe { libc::kill(pid, libc::SIGKILL) };
    end_child(pid);
    assert!(error.starts_with("BoxNotEnded: "), "{error}");
    assert!(error.contains("tumpel-box-missing.scope"), "{error}");
    assert_eq!(running, Ok(Owner::Child), "the kept process still runs");
    assert!(dir.exists(), "the box directory is kept");
}

#[test]
fn a_stop_that_cannot_delete_the_box_directory_reports_it_after_ending_the_process() {
    in_notified_child(
        "firecracker::tests::a_stop_that_cannot_delete_the_box_directory_reports_it_after_ending_the_process",
        async {
            let vmm = firecracker("stop-clear-fails");
            let tap = TapPool::new(4096, BOX).claim(BOX, ROOMY).expect("tap");
            let pid = sleeper();
            let handed = handed(&vmm, pid, true);
            let session = "session-1".try_into().expect("session id");
            let (mut machine, _guest) = vmm
                .attach_box(
                    &session,
                    &tap,
                    &handed.machine,
                    &pin(pid).expect("pinned"),
                    &mut Taken::from(&handed.machine),
                )
                .expect("the box is adopted");
            let file = vmm.data.join("a-file");
            std::fs::create_dir_all(&vmm.data).expect("the data directory");
            std::fs::write(&file, "").expect("a file");
            machine.dir = file.join("box0");
            let error = machine
                .stop()
                .await
                .expect_err("a box directory that cannot go fails the stop");
            assert!(error.starts_with("BoxNotCleared: "), "{error}");
            assert!(error.contains("was stopped and ended with signal 9"), "{error}");
            assert!(reaped(pid), "the process is ended and reaped");
        },
    );
}

#[tokio::test]
async fn reattach_of_a_box_whose_process_ended_closes_every_handed_descriptor() {
    let vmm = firecracker("reattach-ended");
    let tap = TapPool::new(4096, BOX).claim(BOX, ROOMY).expect("tap");
    let pid = sleeper();
    zombie(pid);
    let mut handed = handed(&vmm, pid, true);
    let session = "session-1".try_into().expect("session id");
    let Err(error) = vmm.reattach(&session, &tap, &handed.machine) else {
        panic!("a box whose process ended is not adopted");
    };
    assert!(error.contains("ended during the handover"), "{error}");
    assert!(closed(&mut handed));
    assert!(reaped(pid));
}

#[tokio::test]
async fn reattach_with_the_wrong_descriptor_kills_and_reaps_the_live_child_and_closes_the_rest() {
    let vmm = firecracker("reattach-wrong");
    let tap = TapPool::new(4096, BOX).claim(BOX, ROOMY).expect("tap");
    let pid = sleeper();
    let mut handed = handed(&vmm, pid, false);
    let session = "session-1".try_into().expect("session id");
    let Err(error) = vmm.reattach(&session, &tap, &handed.machine) else {
        panic!("a pipe handed as the guest connection is refused");
    };
    assert!(error.contains("is no socket"), "{error}");
    assert!(reaped(pid), "the live child is killed and reaped");
    let pipes = released(&mut handed.stdout) && released(&mut handed.stderr);
    assert!(pipes, "the console pipes are closed");
}

#[test]
fn booted_memory_reads_mem_size_mib_from_the_firecracker_api_of_a_running_box() {
    let socket = std::env::temp_dir().join(format!("tumpel-machine-config-{}.sock", std::process::id()));
    if socket.exists() {
        std::fs::remove_file(&socket).expect("clearing the last run");
    }
    let listener = std::os::unix::net::UnixListener::bind(&socket).expect("the API socket");
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("a connection");
        let mut request = [0u8; 256];
        let read = stream.read(&mut request).expect("the request");
        let body = r#"{"vcpu_count":2,"mem_size_mib":8192,"smt":false}"#;
        write!(stream, "HTTP/1.1 200 \r\nServer: Firecracker API\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}", body.len())
            .expect("the answer");
        String::from_utf8_lossy(&request[..read]).into_owned()
    });
    assert_eq!(booted_memory(&socket), Ok(NonZeroU32::new(8192).expect("8192")));
    assert!(server
        .join()
        .expect("the server")
        .starts_with("GET /machine-config HTTP/1.1\r\n"));
}

#[tokio::test]
async fn a_box_of_an_odd_size_gets_large_pages_and_the_memory_the_host_records_and_holds() {
    let data = std::env::temp_dir().join(format!("tumpel-large-pages-{}", std::process::id()));
    let vmm = firecracker_on(data.clone());
    let mut pool = TapPool::new(8192, BOX);
    let size = pool.size(NonZeroU32::new(1025), None);
    let tap = pool.claim(size, ROOMY).expect("tap");
    let session = "session-1".try_into().expect("session id");
    let machine = vmm.machine(&session, &tap).expect("a box");
    std::fs::create_dir_all(&machine.dir).expect("the box directory");
    let listener = std::os::unix::net::UnixListener::bind(machine.api_socket()).expect("the API socket");
    let server = std::thread::spawn(move || {
        let (mut stream, _) = listener.accept().expect("a connection");
        let mut request = [0u8; 512];
        let read = stream.read(&mut request).expect("the request");
        stream.write_all(b"HTTP/1.1 204 \r\n\r\n").expect("the answer");
        String::from_utf8_lossy(&request[..read]).into_owned()
    });

    machine.configure().await.expect("Firecracker takes the machine config");

    let request = server.join().expect("the server");
    let recorded = recorded_memory(&machine.dir);
    std::fs::remove_dir_all(&data).expect("removing the test data");
    let (head, body) = request.split_once("\r\n\r\n").expect("a request with a body");
    assert!(head.starts_with("PUT /machine-config HTTP/1.1\r\n"), "{head}");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(body).expect("a JSON body"),
        json!({ "vcpu_count": 1, "mem_size_mib": 1026, "huge_pages": "Transparent" })
    );
    assert_eq!(recorded, Ok(NonZeroU32::new(1026)));
    assert_eq!(pool.held_mib(), 1026);
}

#[test]
fn recorded_memory_skips_a_missing_api_during_startup_recovery() {
    let vmm = firecracker("recorded-memory-offline");
    let dir = vmm.data.join("box0");
    std::fs::create_dir_all(&dir).expect("the box directory");
    let socket = dir.join("api.sock");
    let handed: SupervisorHandoverBox = serde_json::from_value(json!({
        "boxId": "box-session-1",
        "boxRetention": "Auto",
        "dirty": false,
        "idleMilliseconds": 600_000,
        "image": { "kind": "Full", "manifest": {
            "imageDigest": "a".repeat(64), "kernelUrl": "https://example.com/vmlinux", "kernelDigest": "a".repeat(64),
            "baseRootfsUrl": "https://example.com/rootfs.squashfs", "baseRootfsDigest": "a".repeat(64),
            "harness": { "harness": "Shell", "harnessVersion": "1", "protocol": "ShellLines",
                "command": ["/bin/sh", "-s"], "workingDirectory": "/root",
                "environment": { "PATH": "/usr/bin:/bin", "HOME": "/root", "LANG": "C.UTF-8" }, "fixedVariables": [], "cloneSeconds": 120 },
            "components": []
        } },
        "machine": {
            "processId": 99, "apiSocket": socket.display().to_string(), "vsock": dir.join("v.sock").display().to_string(),
            "guestFd": -1, "guestBuffer": "", "stdoutFd": -1, "stderrFd": -1, "consoleTail": ""
        },
        "queued": [],
        "sessionId": "session-1",
        "state": { "kind": "Warm" },
        "tapIndex": 0
    }))
    .expect("a running-box record");
    let memory = NonZeroU32::new(2048).expect("2048");
    record_memory(&dir, memory).expect("the configured memory is recorded");
    assert!(!socket.exists(), "the legacy API is unavailable");
    assert_eq!(vmm.retained_memory(&handed), Ok(memory));
}

#[test]
fn legacy_booted_memory_waits_for_a_slot_in_a_full_api_listen_queue() {
    let socket = std::env::temp_dir().join(format!("tumpel-draining-machine-config-{}.sock", std::process::id()));
    if socket.exists() {
        std::fs::remove_file(&socket).expect("clearing the last run");
    }
    let listener = std::os::unix::net::UnixListener::bind(&socket).expect("the API socket");
    rustix::net::listen(&listener, 0).expect("the listen queue holds one connection");
    rustix::net::sockopt::set_socket_timeout(&listener, rustix::net::sockopt::Timeout::Recv, Some(API_ANSWER))
        .expect("accepting the lookup has a timeout");
    let filler = UnixStream::connect(&socket).expect("filling the queue");
    let (answered, answer) = std::sync::mpsc::channel();
    let lookup_socket = socket.clone();
    let lookup = std::thread::spawn(move || {
        answered.send(booted_memory(&lookup_socket)).expect("the lookup result");
    });

    assert_eq!(
        answer.recv_timeout(Duration::from_millis(100)),
        Err(std::sync::mpsc::RecvTimeoutError::Timeout),
        "the lookup waits while the queue is full"
    );
    drop(listener.accept().expect("draining the filler"));
    drop(filler);
    let (stream, _) = listener.accept().expect("the lookup connects after the queue drains");
    reply_machine_config(stream, 8192);
    assert_eq!(
        answer.recv_timeout(API_ANSWER).expect("the lookup ends"),
        Ok(NonZeroU32::new(8192).expect("8192"))
    );
    lookup.join().expect("the bounded lookup ends");
    std::fs::remove_file(&socket).expect("clearing the API socket");
}

#[test]
fn legacy_booted_memory_is_bounded_when_the_api_listen_queue_is_full() {
    let socket = std::env::temp_dir().join(format!("tumpel-full-machine-config-{}.sock", std::process::id()));
    if socket.exists() {
        std::fs::remove_file(&socket).expect("clearing the last run");
    }
    let listener = std::os::unix::net::UnixListener::bind(&socket).expect("the API socket");
    rustix::net::listen(&listener, 0).expect("the listen queue holds one connection");
    let filler = UnixStream::connect(&socket).expect("filling the queue");
    let (answered, answer) = std::sync::mpsc::channel();
    let lookup_socket = socket.clone();
    let lookup = std::thread::spawn(move || {
        let memory = booted_memory(&lookup_socket);
        answered.send(memory).expect("the lookup result");
    });
    let memory = answer
        .recv_timeout(API_ANSWER + Duration::from_secs(1))
        .expect("a full Firecracker API listen queue does not block the legacy lookup past its deadline");
    assert!(memory.is_err(), "a full queue answers no machine config: {memory:?}");
    lookup.join().expect("the bounded lookup ends");
    drop(filler);
    std::fs::remove_file(&socket).expect("clearing the API socket");
}

#[test]
fn a_start_deletes_the_disk_of_a_box_it_did_not_take_over_and_keeps_the_one_it_did() {
    let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/firecracker-tests/leftovers");
    if data.exists() {
        std::fs::remove_dir_all(&data).expect("clearing the last run");
    }
    for session in ["kept", "lost"] {
        let dir = data.join("sessions").join(session);
        std::fs::create_dir_all(&dir).expect("a box disk directory");
        std::fs::write(dir.join("overlay.ext4"), b"disk").expect("a box disk");
    }
    let kept = EntityId::try_from("kept").expect("an id");

    super::remove_leftovers(&data, &[], &[kept]).expect("the leftovers are deleted");

    assert!(data.join("sessions/kept/overlay.ext4").exists());
    assert!(!data.join("sessions/lost").exists());
}

#[tokio::test(start_paused = true)]
async fn every_guest_family_survives_unknown_variants_and_extra_fields() {
    use tokio::io::AsyncWriteExt;
    use tracing_subscriber::layer::SubscriberExt;
    for known in [
        json!({"type":"GuestHello","protocolVersion":13,"harness":"Shell","harnessVersion":"1","lastLineSeq":0}),
        json!({"type":"TurnRepositoryReady","turnId":"turn-1"}),
        json!({"type":"TurnLine","turnId":"turn-1","lineSeq":1,"text":"known work"}),
        json!({"type":"TurnRepositoryCloneFailed","turnId":"turn-1","cause":"Other","detail":"clone failed"}),
        json!({"type":"TurnEnd","turnId":"turn-1","reason":"Completed","detail":"done","lastLineSeq":1}),
        json!({"type":"ClaudeSetupUrl","claudeSetupId":"setup-1","signInUrl":"https://example.test/login"}),
        json!({"type":"ClaudeSetupStored","claudeSetupId":"setup-1"}),
        json!({"type":"ClaudeSetupFailed","claudeSetupId":"setup-1","reason":"UrlNotPrinted","detail":"no URL"}),
    ] {
        let logs = crate::test_logs::UpdateLogs::default();
        let _guard = tracing::subscriber::set_default(tracing_subscriber::registry().with(logs.clone()));
        let (mut producer, stream) = tokio::net::UnixStream::pair().expect("guest socket");
        let mut guest = super::VsockGuest {
            stream,
            decoder: tumpel_guest::Decoder::default(),
        };
        let unknown = json!({"type":format!("Future{}",known["type"].as_str().expect("type")),"extra":true});
        producer
            .write_all(&encode(&unknown).expect("unknown frame"))
            .await
            .expect("send unknown");
        let field = if known.get("reason").is_some() {
            Some("reason")
        } else if known.get("cause").is_some() {
            Some("cause")
        } else {
            None
        };
        if let Some(field) = field {
            let mut unknown_reason = known.clone();
            unknown_reason[field] = json!("FutureFailureReason");
            producer
                .write_all(&encode(&unknown_reason).expect("future reason"))
                .await
                .expect("send reason");
        }
        if field.is_some() {
            let message = guest.read_message().await.expect("known family with a future reason");
            let value = serde_json::to_value(message).expect("message");
            assert_eq!(value[field.expect("reason field")], json!("FutureFailureReason"));
        }
        let mut extended = known.clone();
        extended["extra"] = json!(true);
        producer
            .write_all(&encode(&extended).expect("known frame"))
            .await
            .expect("send known");
        tokio::time::advance(std::time::Duration::from_secs(1)).await;
        let message = guest.read_message().await.expect("known work continues");
        assert_eq!(serde_json::to_value(message).expect("message"), known);
        assert_eq!(*logs.0.lock().expect("logs"), vec![tumpel_channel::UPDATE_REQUIRED]);
    }
}

fn line_frame(line: i64) -> Vec<u8> {
    let message: GuestMessage =
        serde_json::from_value(json!({"type":"TurnLine","turnId":"turn-1","lineSeq":line,"text":"work"}))
            .expect("a guest message");
    encode(&message).expect("a frame")
}

fn guest_pair() -> (tokio::net::UnixStream, super::VsockGuest) {
    let (producer, stream) = tokio::net::UnixStream::pair().expect("guest socket");
    let guest = super::VsockGuest {
        stream,
        decoder: tumpel_guest::Decoder::default(),
    };
    (producer, guest)
}

fn line_seq(message: &GuestMessage) -> i64 {
    match message {
        GuestMessage::GuestTurnLine(line) => line.line_seq.0,
        other => panic!("expected a turn line, got {other:?}"),
    }
}

#[tokio::test]
async fn each_receive_returns_one_whole_frame_and_buffers_nothing_past_it() {
    use tokio::io::AsyncWriteExt;
    let (mut producer, mut guest) = guest_pair();
    producer
        .write_all(&[line_frame(1), line_frame(2)].concat())
        .await
        .expect("two frames in one write");
    for expected in [1, 2] {
        let message = guest.receive().await.expect("a frame");
        assert_eq!(line_seq(&message), expected);
        assert_eq!(guest.decoder.buffered(), [0_u8; 0]);
    }
    let split = line_frame(3);
    let receiving = tokio::spawn(async move {
        let message = guest.receive().await.expect("a frame");
        (guest, message)
    });
    for part in [&split[..2], &split[2..10], &split[10..]] {
        producer.write_all(part).await.expect("part of a frame");
        tokio::task::yield_now().await;
    }
    let (guest, message) = receiving.await.expect("the receive finishes");
    assert_eq!(line_seq(&message), 3);
    assert_eq!(guest.decoder.buffered(), [0_u8; 0]);
}

#[tokio::test]
async fn a_receive_dropped_mid_body_loses_no_byte_of_the_frame() {
    use tokio::io::AsyncWriteExt;
    let (mut producer, mut guest) = guest_pair();
    let frame = line_frame(1);
    producer.write_all(&frame[..8]).await.expect("the frame's head");
    let cut = tokio::time::timeout(std::time::Duration::from_millis(50), guest.receive()).await;
    assert!(cut.is_err(), "the receive waits for the rest of the frame");
    assert!(!guest.between_frames());
    producer.write_all(&frame[8..]).await.expect("the frame's tail");
    let message = guest.receive().await.expect("the whole frame");
    assert_eq!(line_seq(&message), 1);
    assert!(guest.between_frames());
}

struct ScanDir {
    dir: PathBuf,
    boxes: Vec<std::process::Child>,
}

impl ScanDir {
    fn new(name: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("tumpel-scan-{}-{name}", std::process::id()));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).expect("clearing the last run");
        }
        std::fs::create_dir_all(&dir).expect("the scan directory");
        Self { dir, boxes: Vec::new() }
    }

    fn holding(&mut self, files: &[&Path]) -> u32 {
        use std::io::BufRead;
        let mut child = std::process::Command::new("sh")
            .arg("-c")
            .arg(r#"exec 3<"$1" 4<"$2" 5<"$3"; echo ready; exec sleep 60"#)
            .arg("sh")
            .args(files)
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("sh starts");
        let stdout = child.stdout.take().expect("its output");
        let pid = child.id();
        self.boxes.push(child);
        let mut ready = String::new();
        std::io::BufReader::new(stdout)
            .read_line(&mut ready)
            .expect("it opens the files");
        assert_eq!(ready, "ready\n");
        pid
    }
}

impl Drop for ScanDir {
    fn drop(&mut self) {
        for child in &mut self.boxes {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

pub(crate) fn answer_machine_config(socket: &Path, mem_size_mib: u32) -> std::thread::JoinHandle<()> {
    std::fs::create_dir_all(socket.parent().expect("the box directory")).expect("the box directory");
    let listener = std::os::unix::net::UnixListener::bind(socket).expect("the API socket");
    std::thread::spawn(move || {
        let (stream, _) = listener.accept().expect("a connection");
        reply_machine_config(stream, mem_size_mib);
    })
}

fn reply_machine_config(mut stream: UnixStream, mem_size_mib: u32) {
    let mut request = [0u8; 256];
    let read = stream.read(&mut request).expect("the request");
    assert!(request[..read].starts_with(b"GET /machine-config "));
    let body = format!(r#"{{"vcpu_count":2,"mem_size_mib":{mem_size_mib},"smt":false}}"#);
    write!(
        stream,
        "HTTP/1.1 200 \r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .expect("the answer");
}

pub(crate) fn overlay(data: &Path, session: &str, mib: u64) -> PathBuf {
    let dir = data.join("sessions").join(session);
    std::fs::create_dir_all(&dir).expect("the session directory");
    let drive = dir.join("overlay.ext4");
    std::fs::File::create(&drive)
        .and_then(|file| file.set_len(mib * 1024 * 1024))
        .expect("the box disk");
    drive
}

const HARNESS: &str = r#"{ "harness": "Shell", "harnessVersion": "1", "protocol": "ShellLines",
    "command": ["/bin/sh", "-s"], "workingDirectory": "/root",
    "environment": { "PATH": "/usr/bin:/bin", "HOME": "/root", "LANG": "C.UTF-8" }, "fixedVariables": [], "cloneSeconds": 120 }"#;

/// Puts the image cache and the data directory behind symlinks, as a symlinked home does.
fn link_caches(dir: &Path, images: &Path, data: &Path) {
    std::fs::create_dir_all(dir.join("cache").join("layers")).expect("the image cache");
    std::os::unix::fs::symlink("cache", images).expect("a symlinked image cache");
    std::fs::create_dir_all(dir.join("state")).expect("the data directory");
    std::os::unix::fs::symlink("state", data).expect("a symlinked data directory");
}

fn cache_images(images: &Path, full: &str, base: &str, layer: &str) {
    let other = "d".repeat(64);
    std::fs::write(images.join(format!("{full}.ext4")), b"full").expect("the full image");
    std::fs::write(
        images.join(format!("{full}.json")),
        format!(
            r#"{{ "imageDigest": "{full}", "kernelUrl": "https://example.com/vmlinux", "kernelDigest": "{other}",
            "baseRootfsUrl": "https://example.com/rootfs.squashfs", "baseRootfsDigest": "{other}",
            "harness": {HARNESS}, "components": [] }}"#
        ),
    )
    .expect("the full manifest");
    std::fs::write(images.join(format!("{base}.squashfs")), b"base").expect("the base image");
    std::fs::write(
        images.join(format!("{base}.json")),
        format!(
            r#"{{ "imageDigest": "{base}", "kernelUrl": "https://example.com/vmlinux", "kernelDigest": "{other}",
            "baseRootfsUrl": "https://example.com/rootfs.squashfs", "baseRootfsDigest": "{other}",
            "baseLayoutVersion": 1, "components": [] }}"#
        ),
    )
    .expect("the base manifest");
    std::fs::write(images.join("layers").join(format!("{layer}.squashfs")), b"layer").expect("the layer");
    std::fs::write(
        images.join("layers").join(format!("{layer}.json")),
        format!(r#"{{ "layerDigest": "{layer}", "recipeDigest": "{other}", "architecture": "Amd64", "harness": {HARNESS} }}"#),
    )
    .expect("the layer manifest");
}

#[test]
fn a_scan_tells_each_running_box_its_index_process_session_image_and_size() {
    let mut scan = ScanDir::new("running");
    let dir = scan.dir.clone();
    let images = dir.join("images");
    let data = dir.join("data");
    let cgroups = dir.join("cgroups");
    let (full, base, layer) = ("a".repeat(64), "b".repeat(64), "c".repeat(64));
    link_caches(&dir, &images, &data);
    cache_images(&images, &full, &base, &layer);
    let full_box = scan.holding(&[
        &images.join(format!("{full}.ext4")),
        &overlay(&data, "session-three", 64),
        Path::new("/dev/null"),
    ]);
    let layered_box = scan.holding(&[
        &images.join(format!("{base}.squashfs")),
        &images.join("layers").join(format!("{layer}.squashfs")),
        &overlay(&data, "session-five", 128),
    ]);
    for (group, pid) in [("box3", full_box), ("box5", layered_box)] {
        std::fs::create_dir_all(cgroups.join(group)).expect("the scope cgroup");
        std::fs::write(cgroups.join(group).join("cgroup.procs"), format!("{pid}\n")).expect("cgroup.procs");
    }
    let servers = [
        answer_machine_config(&data.join("box3/api.sock"), 2048),
        answer_machine_config(&data.join("box5/api.sock"), 4096),
    ];
    let vmm = Firecracker {
        kvm: KvmAccess::to(KVM),
        binary: PathBuf::from("firecracker"),
        images: images.clone(),
        data,
        vcpus: 1,
    };

    let scanned = vmm
        .scanned(
            "ControlGroup=/box3\nId=tumpel-box3.scope\n\nId=tumpel-box5.scope\nControlGroup=/box5\n",
            &cgroups,
        )
        .expect("the caches resolve");

    let found: Vec<_> = scanned
        .into_iter()
        .map(|(index, vm)| {
            let vm = vm.expect("the box scans");
            (index, vm.pid, vm.session_id.to_string(), vm.image.named(), vm.size)
        })
        .collect();
    assert_eq!(
        found,
        vec![
            (
                3,
                libc::pid_t::try_from(full_box).expect("a pid"),
                "session-three".to_string(),
                format!("image {full}"),
                Size {
                    memory_mib: NonZeroU32::new(2048).expect("2048"),
                    disk_mib: NonZeroU32::new(64).expect("64"),
                }
            ),
            (
                5,
                libc::pid_t::try_from(layered_box).expect("a pid"),
                "session-five".to_string(),
                format!("base {base} with harness layer {layer}"),
                Size {
                    memory_mib: NonZeroU32::new(4096).expect("4096"),
                    disk_mib: NonZeroU32::new(128).expect("128"),
                }
            ),
        ]
    );
    for server in servers {
        server.join().expect("the API answers");
    }
}

#[test]
fn a_scan_reports_the_step_that_fails_for_each_box_and_scans_the_rest() {
    let mut scan = ScanDir::new("failing");
    let dir = scan.dir.clone();
    let images = dir.join("images");
    let data = dir.join("data");
    let cgroups = dir.join("cgroups");
    std::fs::create_dir_all(&images).expect("the image cache");
    let gone = "a".repeat(64);
    std::fs::write(images.join(format!("{gone}.ext4")), b"image").expect("an image without manifest");
    let disk = overlay(&data, "session-eight", 64);
    let unknown_image = scan.holding(&[&images.join(format!("{gone}.ext4")), &disk, Path::new("/dev/null")]);
    let no_image = scan.holding(&[&disk, Path::new("/dev/null"), Path::new("/dev/null")]);
    std::fs::create_dir_all(cgroups.join("box7")).expect("an empty scope cgroup");
    for (group, procs) in [
        ("box8", format!("{unknown_image}\n")),
        ("box6", format!("{no_image}\n")),
        ("box4", format!("{unknown_image}\n{no_image}\n")),
    ] {
        std::fs::create_dir_all(cgroups.join(group)).expect("the scope cgroup");
        std::fs::write(cgroups.join(group).join("cgroup.procs"), procs).expect("cgroup.procs");
    }
    let vmm = Firecracker {
        kvm: KvmAccess::to(KVM),
        binary: PathBuf::from("firecracker"),
        images,
        data,
        vcpus: 1,
    };

    let scanned = vmm.scanned(
        "Id=tumpel-box7.scope\nControlGroup=/box7\n\nId=tumpel-box8.scope\nControlGroup=/box8\n\nId=tumpel-box9.scope\nControlGroup=\n\nId=tumpel-box6.scope\nControlGroup=/box6\n\nId=tumpel-box4.scope\nControlGroup=/box4\n\nId=tumpel-box07.scope\nControlGroup=/box7\n",
        &cgroups,
    ).expect("the caches resolve");

    let failed: Vec<(u8, String)> = scanned
        .into_iter()
        .map(|(index, vm)| (index, vm.err().expect("the scan step fails")))
        .collect();
    assert_eq!(
        failed.iter().map(|(index, _)| *index).collect::<Vec<_>>(),
        vec![7, 8, 9, 6, 4]
    );
    assert!(failed[0].1.contains("box7/cgroup.procs"), "{}", failed[0].1);
    assert!(
        failed[1]
            .1
            .contains(&format!("runs image {gone}, and its manifest is gone")),
        "{}",
        failed[1].1
    );
    assert_eq!(failed[2].1, "tumpel-box9.scope runs no process");
    assert!(
        failed[3].1.contains("holds no image from the image cache open"),
        "{}",
        failed[3].1
    );
    assert_eq!(
        failed[4].1,
        "tumpel-box4.scope runs 2 processes, and a box scope runs its Firecracker process alone"
    );
}

#[test]
fn an_adopted_box_signals_its_exit_once_its_child_ends_and_its_stop_reaps_it() {
    in_notified_child(
        "firecracker::tests::an_adopted_box_signals_its_exit_once_its_child_ends_and_its_stop_reaps_it",
        async {
            let vmm = firecracker("exit-after-adoption");
            let tap = TapPool::new(4096, BOX).claim(BOX, ROOMY).expect("tap");
            let Handed { mut machine, peer, .. } = handed(&vmm, 1, true);
            let id = std::process::Command::new("sleep")
                .arg("60")
                .stdin(std::process::Stdio::from(OwnedFd::from(peer)))
                .spawn()
                .map(|child| child.id())
                .expect("sleep starts holding the guest peer");
            let pid = libc::pid_t::try_from(id).expect("a pid");
            machine.process_id = NonZeroU32::new(id).expect("a pid");
            let session = "session-1".try_into().expect("session id");
            let pidfd = pin(pid).expect("the child is pinned");
            let (machine, mut guest) = vmm
                .attach_box(&session, &tap, &machine, &pidfd, &mut Taken::from(&machine))
                .expect("the box is adopted");
            let mut exit = machine.exit();
            assert!((&mut exit).now_or_never().is_none(), "a running child has not ended");
            unsafe { libc::kill(pid, libc::SIGKILL) };
            tokio::time::timeout(Duration::from_secs(5), exit)
                .await
                .expect("the ended child is signalled")
                .expect("the end is confirmed");
            assert!(guest.receive().await.is_err(), "the guest reads end of file");
            let stopped = machine.stop().await.expect("the stop clears the box");
            assert!(stopped.contains("had already ended with signal 9"), "{stopped}");
            assert!(reaped(pid), "the stop reaps the child through its pin");
        },
    );
}

#[tokio::test]
async fn a_child_killed_after_its_pin_is_refused_reaped_and_its_descriptors_closed() {
    let vmm = firecracker("exit-before-attach");
    let tap = TapPool::new(4096, BOX).claim(BOX, ROOMY).expect("tap");
    let mut handed = handed(&vmm, 1, true);
    let id = std::process::Command::new("sleep")
        .arg("60")
        .stdin(std::process::Stdio::from(OwnedFd::from(
            handed.peer.try_clone().expect("a copy of the guest peer"),
        )))
        .spawn()
        .map(|child| child.id())
        .expect("sleep starts holding the guest peer");
    let pid = libc::pid_t::try_from(id).expect("a pid");
    handed.machine.process_id = NonZeroU32::new(id).expect("a pid");
    let pidfd = pin(pid).expect("the child is pinned");
    zombie(pid);
    let session = "session-1".try_into().expect("session id");
    let Err(error) = vmm.reattach(&session, &tap, &handed.machine) else {
        panic!("a child that ended after its pin is not adopted");
    };
    assert!(error.contains("ended during the handover with signal 9"), "{error}");
    assert!(reaped(pid), "the refused child is reaped through its pin");
    drop(pidfd);
    assert!(closed(&mut handed), "every handed descriptor is closed");
}

#[test]
fn the_report_refuses_a_user_manager_without_the_memory_controller() {
    let uid = own_uid();

    let refused = memory_controller(uid, "cpu pids\n").expect_err("no memory controller");

    assert!(
        refused.starts_with(&format!("user@{uid}.service runs without the memory controller")),
        "{refused}"
    );
    assert_eq!(
        memory_controller(uid, "cpu memory pids\n"),
        Ok("the user manager runs with the memory controller")
    );
}

#[tokio::test]
async fn the_console_reader_keeps_the_highest_restore_record_within_the_archive() {
    const WAIT: Duration = Duration::from_secs(5);
    let records = Records::new();
    records.expect(5 * 10_240 + 1);
    let tail = std::sync::Arc::new(std::sync::Mutex::new(std::collections::VecDeque::new()));
    let (mut console, reader) = tokio::io::duplex(64);
    keep_tail(reader, std::sync::Arc::clone(&tail), std::sync::Arc::clone(&records));
    let mut seen = records.seen.subscribe();
    let tail_ends_with = |marker: &'static str| {
        let tail = std::sync::Arc::clone(&tail);
        async move {
            while !tail
                .lock()
                .expect("tail")
                .iter()
                .copied()
                .collect::<Vec<u8>>()
                .ends_with(marker.as_bytes())
            {
                tokio::task::yield_now().await;
            }
        }
    };
    for part in [
        b"[    1.2] EXT4-fs (vdb): mounted filesystem r/w\n".as_slice(),
        b"tumpel-init: restore record 2\r\n",
        b"tumpel-init: rest",
        b"ore record 4\n",
    ] {
        tokio::io::AsyncWriteExt::write_all(&mut console, part)
            .await
            .expect("a console write");
    }
    let four = tokio::time::timeout(
        WAIT,
        seen.wait_for(|records| records.last().is_some_and(|record| record.0 == 4)),
    )
    .await
    .expect("record 4 within the wait")
    .expect("a record")
    .last()
    .map(|record| record.0);
    assert_eq!(four, Some(4));
    for part in [
        b"[   30.1] \xff\xfe clocksource: Long readout interval\n".as_slice(),
        b"tumpel-init: restore record 3\n",
        b"[ 31.0] tumpel-init: restore record 5\n",
        b"tumpel-init: restore record 7\n",
        b"tumpel-init: restore record x\n",
        b"tumpel-init: restore record \xff5\n",
        b"rejected lines read\n",
    ] {
        tokio::io::AsyncWriteExt::write_all(&mut console, part)
            .await
            .expect("a console write");
    }
    tokio::time::timeout(WAIT, tail_ends_with("rejected lines read\n"))
        .await
        .expect("the rejected lines are read within the wait");
    assert_eq!(seen.borrow_and_update().last().map(|record| record.0), Some(4));
    tokio::io::AsyncWriteExt::write_all(&mut console, b"tumpel-init: restore record 6\nthe end\n")
        .await
        .expect("a console write");
    let six = tokio::time::timeout(
        WAIT,
        seen.wait_for(|records| records.last().is_some_and(|record| record.0 == 6)),
    )
    .await
    .expect("record 6 within the wait")
    .expect("a record")
    .iter()
    .map(|record| record.0)
    .collect::<Vec<_>>();
    assert_eq!(six, [2, 4, 6]);
    tokio::time::timeout(WAIT, tail_ends_with("the end\n"))
        .await
        .expect("the console tail is kept within the wait");
    records.expect(0);
    assert!(seen.borrow().is_empty());
}

#[test]
fn a_default_131072_mib_overlay_stays_sparse_and_reports_zero_written_mib() {
    use std::os::unix::fs::MetadataExt;

    let vmm = firecracker("sparse-default-overlay");
    let session = EntityId::try_from("sparse-default").expect("session id");
    let dir = vmm.data.join("sessions").join(session.as_str());
    std::fs::create_dir_all(&dir).expect("session directory");
    let drive = dir.join(super::OVERLAY_DRIVE);
    let default_mib = u64::try_from(tumpel_protocol::types::BoxDiskLimit::DEFAULT_MIB).expect("positive default mib");
    assert_eq!(default_mib, 131_072);
    let bytes = default_mib * 1024 * 1024;
    super::create_private_file(&drive)
        .and_then(|file| file.set_len(bytes))
        .expect("sparse overlay");

    let metadata = std::fs::metadata(&drive).expect("overlay metadata");
    assert_eq!(metadata.len(), bytes);
    assert_eq!(metadata.blocks(), 0);
    assert_eq!(vmm.booted_disk(&session), Ok(NonZeroU32::new(131_072).expect("131072")));
    let sampled = crate::usage::disk(&vmm.data, &[session.to_string()], &[]).expect("usage disk");
    assert_eq!(sampled.written_mib, 0);
    std::fs::remove_dir_all(&vmm.data).expect("cleaning up sparse overlay test data");
}
