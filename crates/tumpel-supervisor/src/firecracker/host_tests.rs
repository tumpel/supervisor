use std::io::BufRead;
use std::num::NonZeroU32;
use std::os::fd::{IntoRawFd, OwnedFd};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use tumpel_api::types::SupervisorHandoverMachine;

use super::{scope_args, Firecracker, Process};
use crate::lifecycle::Vmm;
use crate::pool::{Size, TapPool};
use crate::update::Layout;
use crate::{fd_store, run};

const UNIT: &str = "tumpel-restart-test.service";
const SLICE_TEST_UNIT: &str = "tumpel-slice-test.service";
const BUDGET_MIB: u64 = 8192;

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
async fn a_box_scope_runs_under_the_box_slice_capped_at_the_budget() {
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

#[cfg(test)]
fn scoped(scope: &str, limits: &[&str], script: &str) -> (tokio::process::Child, libc::pid_t) {
    let mut child = tokio::process::Command::new("systemd-run")
        .args(scope_args(scope))
        .args(limits)
        .args(["--", "/bin/sh", "-c", script])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("systemd-run starts");
    let stdout = child
        .stdout
        .take()
        .expect("the scope's output")
        .into_owned_fd()
        .expect("the output pipe");
    let mut cgroup = String::new();
    std::io::BufReader::new(std::fs::File::from(stdout))
        .read_line(&mut cgroup)
        .expect("the scope prints its cgroup");
    assert!(
        cgroup.contains("/tumpel-boxes.slice/"),
        "{scope} runs under the slice: {cgroup}"
    );
    let pid = libc::pid_t::try_from(child.id().expect("a running scope")).expect("a pid");
    (child, pid)
}

#[cfg(test)]
fn collected(scope: &str) -> bool {
    let shown = std::process::Command::new("systemctl")
        .args(["--user", "show", "--property=LoadState", "--value", scope])
        .output()
        .expect("systemctl starts");
    String::from_utf8_lossy(&shown.stdout).trim() == "not-found"
}

#[tokio::test]
async fn an_oom_kill_in_one_box_scope_fails_that_box_alone_after_systemd_collects_its_scope() {
    use tokio::io::AsyncWriteExt;

    assert_no_supervisor();
    let data = data("tumpel-host-oom-test");
    std::fs::create_dir_all(&data).expect("the test directory");
    let layout = Layout::new(data.join("tumpel-supervisor"), data.clone(), unit_path(SLICE_TEST_UNIT));
    run::refresh_unit(&layout, BUDGET_MIB).await.expect("refresh the units");
    let (mut hog, hog_pid) = scoped(
        "tumpel-oom-test-hog.scope",
        &["-p", "MemoryMax=64M", "-p", "MemorySwapMax=0"],
        "cat /proc/self/cgroup; read go; x=aaaaaaaaaaaaaaaa; while :; do x=$x$x; done",
    );
    let (calm, calm_pid) = scoped(
        "tumpel-oom-test-calm.scope",
        &[],
        "cat /proc/self/cgroup; exec sleep 120",
    );
    let hog_baseline = super::baseline(hog_pid).expect("the hog's baseline");
    let calm_baseline = super::baseline(calm_pid).expect("the calm box's baseline");
    let mut hog_input = hog.stdin.take().expect("the hog's input");
    hog_input.write_all(b"go\n").await.expect("the hog starts");
    let ended = tokio::time::timeout(Duration::from_secs(60), hog.wait())
        .await
        .expect("the OOM killer ends the hog within 60 s")
        .expect("the hog is reaped");
    let started = Instant::now();
    while !collected("tumpel-oom-test-hog.scope") {
        assert!(
            started.elapsed() < Duration::from_secs(30),
            "systemd collects the hog's scope"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let mut hog = Process::Spawned(hog);
    let mut calm = Process::Spawned(calm);
    let size = NonZeroU32::new(2048).expect("a box size");

    let hog_failed = super::out_of_memory(&mut hog, &hog_baseline, 1, size);
    let calm_failed = super::out_of_memory(&mut calm, &calm_baseline, 2, size);
    let Process::Spawned(mut calm) = calm else {
        unreachable!("the calm box was spawned");
    };
    let calm_running = calm.try_wait().expect("the calm box is waited for").is_none();
    calm.kill().await.expect("the calm box ends");

    assert_eq!(
        std::os::unix::process::ExitStatusExt::signal(&ended),
        Some(libc::SIGKILL)
    );
    let hog_failed = hog_failed.expect("the hog's box failed HostOutOfMemory");
    assert!(hog_failed.contains("box 1 (2048 MiB)"), "{hog_failed}");
    assert!(hog_failed.contains("budget"), "{hog_failed}");
    assert_eq!(calm_failed, None);
    assert!(calm_running, "the other box keeps running");
}
