use std::io::BufRead;
use std::num::NonZeroU32;
use std::os::fd::{IntoRawFd, OwnedFd};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use serde_json::json;
use tumpel_api::types::{
    BoxRetention, ChannelHostMessage, EntityId, GuestImageManifest, Sequence, SupervisorHandover,
    SupervisorHandoverMachine, SupervisorRuntime, TurnFailureReason,
};

use super::tests::{answer_machine_config, firecracker, handed, handed_at, overlay};
use super::{scope_args, Firecracker, FirecrackerBox, Process, VsockGuest};
use crate::boot::{Boot, BootOrder};
use crate::images::ImageOrder;
use crate::lifecycle::{BoxTurn, Budgets, Command, Input, Lifecycle, Machine, Settings, Taken as Handover, Vmm};
use crate::pool::{Size, Tap, TapPool};
use crate::store::HttpStore;
use crate::update::Layout;
use crate::{fd_store, run};

const UNIT: &str = "tumpel-restart-test.service";
const SLICE_TEST_UNIT: &str = "tumpel-slice-test.service";
const BUDGET_MIB: u64 = 8192;
static MANAGER: std::sync::Mutex<()> = std::sync::Mutex::new(());

#[cfg(test)]
fn manager() -> std::sync::MutexGuard<'static, ()> {
    MANAGER.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[cfg(test)]
struct Scope(std::process::Child);

impl Drop for Scope {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(test)]
fn data(name: &str) -> PathBuf {
    PathBuf::from(std::env::var("HOME").expect("HOME"))
        .join("development")
        .join(".tmp")
        .join(name)
}

#[cfg(test)]
fn unit_path(unit: &str) -> PathBuf {
    std::env::var_os("XDG_CONFIG_HOME")
        .map_or_else(
            || PathBuf::from(std::env::var("HOME").expect("HOME")).join(".config"),
            PathBuf::from,
        )
        .join("systemd")
        .join("user")
        .join(unit)
}

#[cfg(test)]
fn assert_no_supervisor() {
    let shown = std::process::Command::new("systemctl")
        .args([
            "--user",
            "show",
            "--property=LoadState",
            "--value",
            "tumpel-supervisor.service",
        ])
        .output()
        .expect("systemctl starts");
    assert_eq!(
        String::from_utf8_lossy(&shown.stdout).trim(),
        "not-found",
        "this user manager runs tumpel-supervisor.service; run the host tests as a dedicated user that runs no supervisor"
    );
}

#[cfg(test)]
fn systemctl(args: &[&str]) {
    let status = std::process::Command::new("systemctl")
        .arg("--user")
        .args(args)
        .status()
        .expect("systemctl starts");
    assert!(
        status.success(),
        "systemctl --user {} exited with {status}",
        args.join(" ")
    );
}

#[cfg(test)]
fn written(path: &Path) -> String {
    let started = Instant::now();
    while started.elapsed() < Duration::from_secs(30) {
        if let Ok(text) = std::fs::read_to_string(path) {
            return text;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    panic!(
        "the stand-in supervisor wrote no {} within 30 s; see journalctl --user -u {UNIT}",
        path.display()
    );
}

#[tokio::test]
#[ignore = "the supervisor that a release older than the descriptor store exec'd into, for the restart host test; that test runs it as its systemd user unit"]
async fn exec_handed_supervisor() {
    let data = data("tumpel-host-restart-test");
    let received = unsafe { fd_store::received() }.expect("the descriptors systemd passed");
    if !received.is_empty() {
        let names: Vec<&str> = received.keys().map(String::as_str).collect();
        std::fs::write(data.join("received"), names.join(" ")).expect("writing the received names");
        std::future::pending::<()>().await;
    }
    let (guest, peer) = std::os::unix::net::UnixStream::pair().expect("a guest connection");
    #[expect(
        clippy::zombie_processes,
        reason = "the box outlives this stand-in supervisor, and the restart test ends it through its scope"
    )]
    let mut child = std::process::Command::new("sleep")
        .arg("infinity")
        .stdin(OwnedFd::from(peer))
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("the box an old release started as its child");
    let stdout = OwnedFd::from(child.stdout.take().expect("its standard output"));
    let stderr = OwnedFd::from(child.stderr.take().expect("its standard error"));
    let handed = SupervisorHandoverMachine {
        api_socket: data
            .join("box63")
            .join("api.sock")
            .display()
            .to_string()
            .try_into()
            .expect("a path"),
        console_tail: String::new().try_into().expect("an empty tail"),
        guest_buffer: String::new().try_into().expect("an empty buffer"),
        guest_fd: guest.into_raw_fd(),
        process_id: NonZeroU32::new(child.id()).expect("a pid"),
        stderr_fd: stderr.into_raw_fd(),
        stdout_fd: stdout.into_raw_fd(),
        vsock: data
            .join("box63")
            .join("v.sock")
            .display()
            .to_string()
            .try_into()
            .expect("a path"),
    };
    unsafe { fd_store::take_notify_socket(true) }.expect("the user manager's notify socket");
    let layout = Layout::new(data.join("tumpel-supervisor"), data.clone(), unit_path(UNIT));
    run::refresh_unit(&layout, BUDGET_MIB).await.expect("refresh the unit");
    let vmm = Firecracker {
        binary: data.join("firecracker"),
        images: data.clone(),
        data: data.clone(),
        vcpus: 1,
    };
    let mib = Size {
        memory_mib: NonZeroU32::new(512).expect("512"),
        disk_mib: NonZeroU32::new(64).expect("64"),
    };
    let mut pool = TapPool::new(1024, mib);
    let old_tap = pool.claim_device(63, mib).expect("tap 63");
    let old_session = "restart-test-old".try_into().expect("session id");
    let _old = vmm
        .reattach(&old_session, &old_tap, &handed)
        .expect("the supervisor takes the old box over");
    let new_tap = pool.claim_device(62, mib).expect("tap 62");
    let new_session = "restart-test-new".try_into().expect("session id");
    let mut new = vmm.machine(&new_session, &new_tap).expect("a new box");
    let api = new.api_socket();
    let started = data.join("firecracker-started");
    let (spawned, listener) = tokio::join!(new.spawn(), async {
        while !started.exists() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        std::os::unix::net::UnixListener::bind(&api)
    });
    let _listener = listener.expect("the stand-in API socket");
    spawned.expect("the new box starts");
    let new_pid = new.process.as_ref().and_then(Process::id).expect("the new box's pid");
    std::fs::write(data.join("box"), format!("{} {new_pid}", child.id())).expect("writing the box pids");
    std::future::pending::<()>().await;
}

#[test]
fn a_restart_keeps_the_boxes_an_exec_handed_over_and_started_and_no_box_inherits_the_notify_socket() {
    let _manager = manager();
    assert_no_supervisor();
    let data = data("tumpel-host-restart-test");
    if data.exists() {
        std::fs::remove_dir_all(&data).expect("clearing the last run");
    }
    std::fs::create_dir_all(&data).expect("the data directory");
    let mode = <std::fs::Permissions as std::os::unix::fs::PermissionsExt>::from_mode(0o755);
    let binary = data.join("tumpel-supervisor");
    std::fs::write(
        &binary,
        format!(
            "#!/bin/sh\nexec {} --exact firecracker::host_tests::exec_handed_supervisor --ignored --nocapture\n",
            std::env::current_exe().expect("this test binary").display()
        ),
    )
    .expect("the stand-in supervisor");
    std::fs::set_permissions(&binary, mode.clone()).expect("executable");
    let firecracker = data.join("firecracker");
    std::fs::write(
        &firecracker,
        format!(
            "#!/bin/sh\nprintf '%s' \"${{NOTIFY_SOCKET-unset}}\" > {data}/notify-socket-of-box\ntouch {data}/firecracker-started\nexec sleep infinity\n",
            data = data.display()
        ),
    )
    .expect("the stand-in Firecracker");
    std::fs::set_permissions(&firecracker, mode).expect("executable");
    let unit = unit_path(UNIT);
    std::fs::create_dir_all(unit.parent().expect("the unit directory")).expect("the unit directory");
    std::fs::write(&unit, format!("[Service]\nExecStart={} run\n", binary.display())).expect("the old unit");
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("a clock after 1970")
        .as_secs();
    systemctl(&["daemon-reload"]);
    systemctl(&["start", UNIT]);
    let pids = written(&data.join("box"));

    systemctl(&["restart", UNIT]);
    let received = written(&data.join("received"));
    let dropped = std::process::Command::new("journalctl")
        .args([
            "--user",
            "--no-pager",
            "--quiet",
            "--output=cat",
            "--grep=reception only permitted",
        ])
        .arg(format!("--user-unit={UNIT}"))
        .arg(format!("--since=@{since}"))
        .output()
        .expect("journalctl starts");
    let notify_socket = std::fs::read_to_string(data.join("notify-socket-of-box")).expect("the box's notify socket");
    let cgroups: Vec<String> = pids
        .split(' ')
        .map(|pid| std::fs::read_to_string(format!("/proc/{pid}/cgroup")).unwrap_or_default())
        .collect();

    systemctl(&["stop", UNIT, "tumpel-box62.scope", "tumpel-box63.scope"]);
    std::fs::remove_file(&unit).expect("removing the unit");
    systemctl(&["daemon-reload"]);
    std::fs::remove_dir_all(&data).expect("removing the test data");
    assert_eq!(notify_socket, "unset");
    assert_eq!(
        String::from_utf8_lossy(&dropped.stdout),
        "",
        "no child process notifies systemd for the unit"
    );
    assert_eq!(
        received,
        "box62-stderr box62-stdout box63-guest box63-stderr box63-stdout"
    );
    assert!(
        cgroups[0].lines().any(|line| line.ends_with("/tumpel-box63.scope")),
        "the handed box outlives the restart in its own scope: {}",
        cgroups[0]
    );
    assert!(
        cgroups[1].lines().any(|line| line.ends_with("/tumpel-box62.scope")),
        "the new box outlives the restart in its own scope: {}",
        cgroups[1]
    );
}

#[tokio::test]
#[expect(
    clippy::await_holding_lock,
    reason = "the user manager lock serialises the host tests on their single-threaded runtimes"
)]
async fn a_box_scope_runs_under_the_box_slice_capped_at_the_budget() {
    let _manager = manager();
    assert_no_supervisor();
    let data = data("tumpel-host-slice-test");
    std::fs::create_dir_all(&data).expect("the test directory");
    let layout = Layout::new(data.join("tumpel-supervisor"), data.clone(), unit_path(SLICE_TEST_UNIT));
    run::refresh_unit(&layout, BUDGET_MIB).await.expect("refresh the units");
    let mut sleeper = std::process::Command::new("systemd-run")
        .args(scope_args("tumpel-slice-test.scope"))
        .args(["--", "/bin/sh", "-c", "cat /proc/self/cgroup; exec sleep 60"])
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("systemd-run starts");
    let mut cgroup = String::new();
    std::io::BufReader::new(sleeper.stdout.take().expect("the scope's output"))
        .read_line(&mut cgroup)
        .expect("the scope prints its cgroup");
    let shown = std::process::Command::new("systemctl")
        .args([
            "--user",
            "show",
            "--property=ControlGroup",
            "--value",
            "tumpel-boxes.slice",
        ])
        .output()
        .expect("systemctl starts");
    let slice = String::from_utf8(shown.stdout)
        .expect("a cgroup path")
        .trim()
        .to_string();
    let memory_max = std::fs::read_to_string(format!("/sys/fs/cgroup{slice}/memory.max"));
    sleeper.kill().expect("sleep ends");
    sleeper.wait().expect("sleep is reaped");

    assert!(!slice.is_empty(), "systemd names the slice's control group");
    assert!(
        cgroup.starts_with(&format!("0::{slice}/")),
        "the scope runs under {slice}: {cgroup}"
    );
    assert_eq!(memory_max.expect("the slice's memory.max").trim(), "8589934592");
}

#[tokio::test]
#[expect(
    clippy::await_holding_lock,
    reason = "the user manager lock serialises the host tests on their single-threaded runtimes"
)]
#[expect(
    clippy::too_many_lines,
    reason = "the turn input stays beside the refusal it asserts"
)]
async fn a_live_pre_slice_box_adopted_at_start_keeps_the_memory_budget() {
    let _manager = manager();
    assert_no_supervisor();
    let data = data("tumpel-host-slice-test");
    std::fs::create_dir_all(&data).expect("the test directory");
    let layout = Layout::new(data.join("tumpel-supervisor"), data.clone(), unit_path(SLICE_TEST_UNIT));
    let size = Size {
        memory_mib: NonZeroU32::new(4096).expect("4096"),
        disk_mib: NonZeroU32::new(32_768).expect("32768"),
    };
    let Ok(pool) = run::box_pool(&layout, size).await else {
        panic!("the supervisor does not start");
    };
    assert!(pool.slice().is_some(), "the start finds the slice capped at the budget");
    let budget = u32::try_from(pool.budget_mib()).expect("a budget in MiB");
    let mut pre_slice = Scope(
        std::process::Command::new("systemd-run")
            .args([
                "--user",
                "--scope",
                "--quiet",
                "--collect",
                "--unit",
                "tumpel-box0.scope",
            ])
            .args(["--", "/bin/sh", "-c", "echo started; exec sleep 600"])
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("systemd-run starts"),
    );
    let mut started = String::new();
    std::io::BufReader::new(pre_slice.0.stdout.take().expect("the scope's output"))
        .read_line(&mut started)
        .expect("the pre-slice box starts");
    let pid = libc::pid_t::try_from(pre_slice.0.id()).expect("a process id");
    let vmm = firecracker("pre-slice-adoption");
    let handed = handed(&vmm, pid, true);
    let api = answer_machine_config(Path::new(&*handed.machine.api_socket), budget);
    overlay(&vmm.data, "pre-slice-session", 32_768);
    let digest = "a".repeat(64);
    let handover: SupervisorHandover = serde_json::from_value(json!({
        "handedAt": chrono::Utc::now().to_rfc3339(),
        "boxes": [{
            "boxId": "pre-slice-box",
            "boxRetention": "Auto",
            "dirty": false,
            "idleMilliseconds": 600_000,
            "image": { "kind": "Full", "manifest": {
                "imageDigest": digest, "kernelUrl": "https://example.com/vmlinux", "kernelDigest": digest,
                "baseRootfsUrl": "https://example.com/rootfs.squashfs", "baseRootfsDigest": digest,
                "harness": { "harness": "Shell", "harnessVersion": "1", "protocol": "ShellLines",
                    "command": ["/bin/sh", "-s"], "workingDirectory": "/root",
                    "environment": { "PATH": "/usr/bin:/bin" }, "fixedVariables": [], "cloneSeconds": 120 },
                "components": []
            } },
            "machine": handed.machine,
            "queued": [],
            "sessionId": "pre-slice-session",
            "state": { "kind": "Warm" },
            "tapIndex": 0
        }]
    }))
    .expect("a handover record");
    let settings = Settings {
        budgets: Budgets {
            boot: Duration::from_secs(30),
            first_line: Duration::from_secs(10),
            snapshot: Duration::from_secs(30),
        },
        layer_cache_mib: NonZeroU32::new(1024).expect("1024"),
    };
    let (out, mut received) = tokio::sync::mpsc::unbounded_channel();
    let mut lifecycle = Lifecycle::new(
        vmm,
        HttpStore::new().expect("a store"),
        settings,
        pool,
        out,
        data.join("boxes.json"),
    );
    lifecycle
        .start(Some((handover, Handover::Handed)))
        .expect("the start adopts the pre-slice box");
    api.join().expect("the box answered its machine config");
    let (commands, from_test) = tokio::sync::mpsc::unbounded_channel();
    let running = tokio::spawn(lifecycle.run(from_test, tokio::sync::mpsc::unbounded_channel().1));
    let expires_at = (chrono::Utc::now() + chrono::Duration::minutes(5)).to_rfc3339();
    commands
        .send(Input::Command(Command::Turn(Box::new(BoxTurn {
            turn_id: "above-budget-turn".try_into().expect("turn id"),
            session_id: "new-session".try_into().expect("session id"),
            box_id: "new-box".try_into().expect("box id"),
            image: BootOrder::Full(ImageOrder {
                download: serde_json::from_value(json!({
                    "kind": "Full",
                    "imageDigest": digest,
                    "kernelDigest": digest,
                    "manifestDigest": digest,
                    "imageUrl": "https://r2.example.test/image",
                    "kernelUrl": "https://r2.example.test/kernel",
                    "manifestUrl": "https://r2.example.test/manifest",
                    "downloadExpiresAt": expires_at,
                    "fetchSeconds": 600
                }))
                .expect("download"),
                harness: "Shell".to_string(),
                harness_version: "1".to_string(),
            }),
            model: "none".try_into().expect("model"),
            prompt: "echo one".to_string().try_into().expect("prompt"),
            credential: serde_json::from_value(json!({
                "credentialHandoverId": "host-test-credential",
                "expiresAt": expires_at,
                "variables": [],
                "connectors": []
            }))
            .expect("grant"),
            last_line_seq: Sequence(0),
            snapshots: Vec::new(),
            persona_files: Vec::new(),
            tools: Vec::new(),
            repository: "https://github.com/octocat/Hello-World.git"
                .try_into()
                .expect("repository"),
            git_author_name: "Tumpel Agent".try_into().expect("author name"),
            git_author_email: "agent@tumpel.invalid".try_into().expect("author email"),
            files_dir: data.join("persona-files"),
            prebuild_commit_sha: None,
            box_memory_mib: Some(4096),
            box_disk_mib: None,
            turn_seconds: NonZeroU32::new(300).expect("five minutes"),
            idle_seconds: NonZeroU32::new(900).expect("fifteen minutes"),
            box_retention: BoxRetention::Auto,
        }))))
        .expect("the lifecycle reads its inputs");
    let failed = loop {
        if let ChannelHostMessage::TurnFailed(failed) = received.recv().await.expect("the turn is answered") {
            break failed;
        }
    };
    running.abort();
    assert_eq!(failed.reason, TurnFailureReason::PoolExhausted, "{failed:?}");
    assert_eq!(
        failed.detail.to_string(),
        format!("this host's 1 boxes hold {budget} MiB of the {budget} MiB it gives boxes, so a box of 4096 MiB does not fit; the control plane offers the turn again")
    );
    drop(pre_slice);
}

#[cfg(test)]
fn box_scope(index: u8, limits: &[&str], script: &str) -> Scope {
    let mut scope = Scope(
        std::process::Command::new("systemd-run")
            .args(scope_args(&super::scope_of(index)))
            .args(limits)
            .args(["--", "/bin/sh", "-c", script])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .expect("systemd-run starts"),
    );
    let mut started = String::new();
    std::io::BufReader::new(scope.0.stdout.take().expect("the scope's output"))
        .read_line(&mut started)
        .expect("the box starts");
    scope
}

#[cfg(test)]
fn scope_collected(index: u8) -> bool {
    let shown = std::process::Command::new("systemctl")
        .args([
            "--user",
            "show",
            "--property=LoadState",
            "--value",
            &super::scope_of(index),
        ])
        .output()
        .expect("systemctl starts");
    String::from_utf8_lossy(&shown.stdout).trim() == "not-found"
}

#[tokio::test]
#[expect(
    clippy::await_holding_lock,
    reason = "the user manager lock serialises the host tests on their single-threaded runtimes"
)]
#[expect(
    clippy::too_many_lines,
    reason = "the handover input stays beside the failure it asserts"
)]
async fn an_oom_kill_in_one_box_scope_notes_the_slice_count_in_that_turn_and_the_other_box_runs_on() {
    use std::io::Write;

    let _manager = manager();
    assert_no_supervisor();
    let data = data("tumpel-host-oom-test");
    std::fs::create_dir_all(&data).expect("the test directory");
    let layout = Layout::new(data.join("tumpel-supervisor"), data.clone(), unit_path(SLICE_TEST_UNIT));
    let size = Size {
        memory_mib: NonZeroU32::new(2048).expect("2048"),
        disk_mib: NonZeroU32::new(32_768).expect("32768"),
    };
    let Ok(pool) = run::box_pool(&layout, size).await else {
        panic!("the supervisor does not start");
    };
    assert!(pool.slice().is_some(), "the start finds the slice capped at the budget");
    let mut victim = box_scope(
        0,
        &["-p", "MemoryMax=64M", "-p", "MemorySwapMax=0"],
        "echo started; read go; x=aaaaaaaaaaaaaaaa; while :; do x=$x$x; done",
    );
    let mut calm = box_scope(1, &[], "echo started; exec sleep 600");
    let vmm = firecracker("oom-two-scopes");
    let victim_pid = libc::pid_t::try_from(victim.0.id()).expect("a process id");
    let calm_pid = libc::pid_t::try_from(calm.0.id()).expect("a process id");
    let victim_handed = handed_at(&vmm, victim_pid, true, 0);
    let calm_handed = handed_at(&vmm, calm_pid, true, 1);
    let victim_api = answer_machine_config(Path::new(&*victim_handed.machine.api_socket), 2048);
    let calm_api = answer_machine_config(Path::new(&*calm_handed.machine.api_socket), 2048);
    overlay(&vmm.data, "victim-session", 32_768);
    overlay(&vmm.data, "calm-session", 32_768);
    let digest = "a".repeat(64);
    let image = json!({ "kind": "Full", "manifest": {
        "imageDigest": digest, "kernelUrl": "https://example.com/vmlinux", "kernelDigest": digest,
        "baseRootfsUrl": "https://example.com/rootfs.squashfs", "baseRootfsDigest": digest,
        "harness": { "harness": "Shell", "harnessVersion": "1", "protocol": "ShellLines",
            "command": ["/bin/sh", "-s"], "workingDirectory": "/root",
            "environment": { "PATH": "/usr/bin:/bin" }, "fixedVariables": [], "cloneSeconds": 120 },
        "components": []
    } });
    let turn = |turn_id: &str| {
        json!({ "kind": "Turn", "turnId": turn_id, "turnMilliseconds": 600_000, "firstLineMilliseconds": 600_000,
            "repositoryReady": true, "seenLine": true })
    };
    let handover: SupervisorHandover = serde_json::from_value(json!({
        "handedAt": chrono::Utc::now().to_rfc3339(),
        "boxes": [{
            "boxId": "victim-box", "boxRetention": "Auto", "dirty": false, "idleMilliseconds": 600_000,
            "image": image, "machine": victim_handed.machine, "queued": [], "sessionId": "victim-session",
            "state": turn("victim-turn"), "tapIndex": 0
        }, {
            "boxId": "calm-box", "boxRetention": "Auto", "dirty": false, "idleMilliseconds": 600_000,
            "image": image, "machine": calm_handed.machine, "queued": [], "sessionId": "calm-session",
            "state": turn("calm-turn"), "tapIndex": 1
        }]
    }))
    .expect("a handover record");
    let settings = Settings {
        budgets: Budgets {
            boot: Duration::from_secs(30),
            first_line: Duration::from_secs(600),
            snapshot: Duration::from_secs(30),
        },
        layer_cache_mib: NonZeroU32::new(1024).expect("1024"),
    };
    let (out, mut received) = tokio::sync::mpsc::unbounded_channel();
    let mut lifecycle = Lifecycle::new(
        vmm,
        HttpStore::new().expect("a store"),
        settings,
        pool,
        out,
        data.join("boxes.json"),
    );
    lifecycle
        .start(Some((handover, Handover::Handed)))
        .expect("the start adopts both boxes");
    victim_api.join().expect("the victim answered its machine config");
    calm_api.join().expect("the calm box answered its machine config");
    let (_commands, from_test) = tokio::sync::mpsc::unbounded_channel();
    let running = tokio::spawn(lifecycle.run(from_test, tokio::sync::mpsc::unbounded_channel().1));

    victim
        .0
        .stdin
        .take()
        .expect("the victim's input")
        .write_all(b"go\n")
        .expect("the victim starts filling its memory");
    let ended = victim.0.wait().expect("the OOM killer ends the victim");
    let started = Instant::now();
    while !scope_collected(0) {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "systemd collects the victim's scope"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    drop(victim_handed.peer);
    let failed = loop {
        let message = tokio::time::timeout(Duration::from_secs(60), received.recv())
            .await
            .expect("the victim's turn ends within 60 s")
            .expect("the lifecycle keeps its channel");
        if let ChannelHostMessage::TurnFailed(failed) = message {
            break failed;
        }
    };
    tokio::time::sleep(Duration::from_secs(1)).await;
    let calm_running = calm.0.try_wait().expect("the calm box is waited for").is_none();
    let later: Vec<String> = std::iter::from_fn(|| received.try_recv().ok())
        .filter_map(|message| match message {
            ChannelHostMessage::TurnFailed(failed) => Some(failed.turn_id.to_string()),
            _ => None,
        })
        .collect();
    running.abort();

    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&ended),
        Some(libc::SIGKILL)
    );
    assert_eq!(&*failed.turn_id, "victim-turn");
    assert_eq!(failed.reason, TurnFailureReason::HarnessExited);
    assert!(
        failed
            .detail
            .contains("tumpel-boxes.slice counted 1 OOM kills while this box ran; its boxes held "),
        "{}",
        *failed.detail
    );
    assert!(calm_running, "the other box keeps running");
    assert_eq!(later, Vec::<String>::new());
}

#[cfg(test)]
struct SuspendedBoot {
    vmm: Firecracker,
    image: Boot,
    pool: TapPool,
    size: Size,
    session: EntityId,
    data: PathBuf,
    _systemd: std::os::unix::net::UnixDatagram,
}

#[cfg(test)]
impl SuspendedBoot {
    async fn start(&mut self) -> (FirecrackerBox, VsockGuest, Tap) {
        let tap = self.pool.claim_device(0, self.size).expect("tap 0");
        let mut machine = self.vmm.machine(&self.session, &tap).expect("a box");
        let (guest, _) = tokio::time::timeout(Duration::from_secs(30), machine.start(&self.image, None))
            .await
            .expect("the box boots within 30 s")
            .expect("the box boots");
        (machine, guest, tap)
    }

    async fn stop(&mut self, machine: FirecrackerBox, guest: VsockGuest, tap: Tap) {
        drop(guest);
        let stopped = machine.stop().await;
        self.pool.release(tap);
        stopped.cleared.expect("the stopped box clears its state");
    }
}

#[cfg(test)]
fn suspended_boot(name: &str) -> Option<SuspendedBoot> {
    if std::env::var("TUMPEL_KVM").as_deref() != Ok("1") {
        eprintln!(
            "skipped: set TUMPEL_KVM=1 and TUMPEL_IMAGE_MANIFEST on a host with /dev/kvm and the TAP device tumpel0"
        );
        return None;
    }
    let manifest_path = PathBuf::from(
        std::env::var("TUMPEL_IMAGE_MANIFEST").expect("TUMPEL_IMAGE_MANIFEST names a Shell image manifest"),
    );
    let image: GuestImageManifest =
        serde_json::from_str(&std::fs::read_to_string(&manifest_path).expect("the Shell image manifest reads"))
            .expect("a GuestImageManifest");
    let data = data(name);
    if data.exists() {
        std::fs::remove_dir_all(&data).expect("clearing the last run");
    }
    std::fs::create_dir_all(&data).expect("the data directory");
    let systemd = std::os::unix::net::UnixDatagram::bind(data.join("notify.sock")).expect("a stand-in for systemd");
    std::env::set_var("NOTIFY_SOCKET", data.join("notify.sock"));
    unsafe { fd_store::take_notify_socket(false) }.expect("the stand-in notify socket");
    let runtime: SupervisorRuntime = serde_json::from_value(json!({
        "firecrackerPath": std::env::var("TUMPEL_FIRECRACKER").map_or_else(|_| PathBuf::from(std::env::var("HOME").expect("HOME")).join(".local/bin/firecracker"), PathBuf::from),
        "imageCacheDir": manifest_path.parent().expect("cache dir"),
        "dataDir": data.clone(),
        "boxCapacity": 1,
        "vcpuCount": 1,
        "memoryMib": 4096,
        "overlayMib": 1024,
        "layerCacheMib": 1024,
        "budgets": { "bootSeconds": 30, "firstLineSeconds": 10, "snapshotSeconds": 30 },
        "heartbeatIntervalSeconds": 10,
        "updateGraceSeconds": 600,
        "telemetryIntervalSeconds": 30
    }))
    .expect("runtime");
    let size = Size {
        memory_mib: NonZeroU32::new(4096).expect("4096"),
        disk_mib: NonZeroU32::new(1024).expect("1024"),
    };
    Some(SuspendedBoot {
        vmm: Firecracker::new(&runtime),
        image: Boot::Full(image),
        pool: TapPool::new(4096, size),
        size,
        session: "suspended-session".try_into().expect("a session id"),
        data,
        _systemd: systemd,
    })
}

#[cfg(test)]
fn file_identity(file: &std::fs::File) -> (u64, u64) {
    let metadata = file.metadata().expect("the overlay metadata reads");
    (metadata.dev(), metadata.ino())
}

#[tokio::test]
#[expect(
    clippy::await_holding_lock,
    reason = "the user manager lock serialises the host tests on their single-threaded runtimes"
)]
async fn a_new_vm_boots_the_retained_overlay_of_a_suspended_session() {
    let _manager = manager();
    let Some(mut fixture) = suspended_boot("tumpel-host-retained-overlay-test") else {
        return;
    };
    assert_no_supervisor();
    let (machine, guest, tap) = fixture.start().await;
    let drive = machine.drive();
    fixture.stop(machine, guest, tap).await;
    let retained = std::fs::File::open(&drive).expect("the suspended box retains its overlay");
    let retained_identity = file_identity(&retained);

    let (machine, guest, tap) = fixture.start().await;
    let upper = std::fs::File::open(&drive).expect("the next box has an overlay");
    assert_eq!(
        file_identity(&upper),
        retained_identity,
        "the next box boots the retained overlay file"
    );

    fixture.stop(machine, guest, tap).await;
    drop(upper);
    drop(retained);
    std::fs::remove_dir_all(&fixture.data).expect("removing the test data");
}

#[tokio::test]
#[expect(
    clippy::await_holding_lock,
    reason = "the user manager lock serialises the host tests on their single-threaded runtimes"
)]
async fn a_new_vm_boots_a_fresh_overlay_after_the_retained_disk_is_evicted() {
    let _manager = manager();
    let Some(mut fixture) = suspended_boot("tumpel-host-evicted-overlay-test") else {
        return;
    };
    assert_no_supervisor();
    let (machine, guest, tap) = fixture.start().await;
    let drive = machine.drive();
    fixture.stop(machine, guest, tap).await;
    let evicted = std::fs::File::open(&drive).expect("the suspended box retains its overlay");
    let evicted_identity = file_identity(&evicted);
    std::fs::remove_file(&drive).expect("evicting the retained overlay");

    let (machine, guest, tap) = fixture.start().await;
    let upper = std::fs::File::open(&drive).expect("the next box has an overlay");
    assert_ne!(
        file_identity(&upper),
        evicted_identity,
        "the next box boots a fresh overlay after eviction"
    );

    fixture.stop(machine, guest, tap).await;
    drop(upper);
    drop(evicted);
    std::fs::remove_dir_all(&fixture.data).expect("removing the test data");
}
