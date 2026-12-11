#![cfg(feature = "host-tests")]

use std::os::unix::fs::MetadataExt;
use std::path::PathBuf;
use std::time::{Duration, Instant};

use serde_json::json;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver};
use tumpel_api::types::{
    BoxRetention, ChannelBoxHold, ChannelHostMessage, GuestImageManifest, Sequence, SupervisorRuntime,
    TurnFailureReason,
};
use tumpel_supervisor::{
    restored_descriptors, sha256_file, take_notify_socket, BootOrder, BoxTurn, Budgets, Command, Ext4Upper,
    Firecracker, HttpStore, ImageOrder, Input, Lifecycle, Settings, Size, Store, Taken, TapPool, TeardownOrder,
    TransferError, Upper,
};

const BOX: Size = Size {
    memory_mib: std::num::NonZeroU32::new(4096).expect("a positive size"),
    disk_mib: std::num::NonZeroU32::new(1024).expect("a positive size"),
};

#[cfg(test)]
fn home() -> PathBuf {
    PathBuf::from(std::env::var("HOME").expect("HOME"))
}

#[cfg(test)]
fn turn(image: &GuestImageManifest, turn_id: &str, prompt: &str, last_line_seq: i64) -> Input {
    let expires_at = (chrono::Utc::now() + chrono::Duration::minutes(5)).to_rfc3339();
    Input::Command(Command::Turn(Box::new(BoxTurn {
        turn_id: turn_id.try_into().expect("turn id"),
        session_id: "host-test-session".try_into().expect("session id"),
        box_id: "host-test-box".try_into().expect("box id"),
        image: BootOrder::Full(ImageOrder {
            download: serde_json::from_value(json!({
                "kind": "Full",
                "imageDigest": *image.image_digest,
                "kernelDigest": *image.kernel_digest,
                "manifestDigest": "0".repeat(64),
                "imageUrl": "https://r2.example.test/image",
                "kernelUrl": "https://r2.example.test/kernel",
                "manifestUrl": "https://r2.example.test/manifest",
                "downloadExpiresAt": expires_at,
                "fetchSeconds": 600
            }))
            .expect("download"),
            harness: image.harness.harness.to_string(),
            harness_version: image.harness.harness_version.to_string(),
        }),
        model: "none".try_into().expect("model"),
        prompt: prompt.to_string().try_into().expect("prompt"),
        credential: serde_json::from_value(json!({
            "credentialHandoverId": "host-test-credential",
            "expiresAt": expires_at,
            "variables": [{ "name": "TUMPEL_PROBE", "value": "in-box-memory" }],
            "connectors": []
        }))
        .expect("grant"),
        last_line_seq: Sequence(last_line_seq),
        snapshots: Vec::new(),
        persona_files: Vec::new(),
        tools: Vec::new(),
        repository: "https://github.com/octocat/Hello-World.git"
            .try_into()
            .expect("repository"),
        git_author_name: "Tumpel Agent".try_into().expect("author name"),
        git_author_email: "agent@tumpel.invalid".try_into().expect("author email"),
        files_dir: home().join(".cache/tumpel-host-test/persona-files"),
        prebuild_commit_sha: None,
        box_memory_mib: None,
        box_disk_mib: None,
        turn_seconds: std::num::NonZeroU32::new(300).expect("five minutes"),
        idle_seconds: std::num::NonZeroU32::new(900).expect("fifteen minutes"),
        box_retention: BoxRetention::Auto,
    })))
}

#[cfg(test)]
async fn until_complete(received: &mut UnboundedReceiver<ChannelHostMessage>) -> Vec<String> {
    let mut seen = Vec::new();
    loop {
        let message = tokio::time::timeout(Duration::from_mins(1), received.recv())
            .await
            .expect("a message within 60 s")
            .expect("the channel stays open");
        let done = matches!(message, ChannelHostMessage::TurnComplete(_));
        seen.push(match message {
            ChannelHostMessage::TurnClaim(claim) => format!("claim {}", *claim.turn_id),
            ChannelHostMessage::TurnRepositoryReady(ready) => format!("ready {}", *ready.turn_id),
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
            ChannelHostMessage::TurnImageFetching(fetching) => format!("fetching {}", *fetching.image_digest),
            ChannelHostMessage::TurnComplete(done) => format!("complete {}", done.last_line_seq.0),
            other => panic!("unexpected {other:?}"),
        });
        if done {
            return seen;
        }
    }
}

#[tokio::test]
async fn a_shell_box_runs_a_turn_pauses_resumes_warm_and_its_drive_reads_back() {
    if std::env::var("TUMPEL_KVM").as_deref() != Ok("1") {
        eprintln!(
            "skipped: set TUMPEL_KVM=1 and TUMPEL_IMAGE_MANIFEST on a host with /dev/kvm and the TAP device tumpel0"
        );
        return;
    }
    let manifest_path = PathBuf::from(
        std::env::var("TUMPEL_IMAGE_MANIFEST").expect("TUMPEL_IMAGE_MANIFEST names a Shell image manifest"),
    );
    let image: GuestImageManifest = serde_json::from_str(&std::fs::read_to_string(&manifest_path).expect("manifest"))
        .expect("a GuestImageManifest");
    let data = home().join("development").join(".tmp").join("tumpel-host-test");
    if data.exists() {
        std::fs::remove_dir_all(&data).expect("clearing the last run");
    }
    std::fs::create_dir_all(&data).expect("the data directory");
    let _systemd = std::os::unix::net::UnixDatagram::bind(data.join("notify.sock")).expect("a stand-in for systemd");
    std::env::set_var("NOTIFY_SOCKET", data.join("notify.sock"));
    unsafe { take_notify_socket(false) }.expect("the stand-in notify socket");
    let runtime: SupervisorRuntime = serde_json::from_value(json!({
        "firecrackerPath": std::env::var("TUMPEL_FIRECRACKER").map_or_else(|_| home().join(".local/bin/firecracker"), PathBuf::from),
        "imageCacheDir": manifest_path.parent().expect("cache dir"),
        "dataDir": data,
        "boxCapacity": 1,
        "vcpuCount": 1,
        "memoryMib": 512,
        "overlayMib": 1024,
        "layerCacheMib": 1024,
        "budgets": { "bootSeconds": 30, "firstLineSeconds": 10, "snapshotSeconds": 30 },
        "heartbeatIntervalSeconds": 10,
        "updateGraceSeconds": 600,
        "telemetryIntervalSeconds": 30
    }))
    .expect("runtime");
    let settings = Settings {
        budgets: Budgets::from(&runtime.budgets),
        layer_cache_mib: runtime.layer_cache_mib,
    };
    let (out, mut received) = unbounded_channel();
    let lifecycle = Lifecycle::new(
        Firecracker::new(&runtime),
        HttpStore::new().expect("store"),
        settings,
        TapPool::new(4096, BOX),
        out,
        data.join("boxes.json"),
    );
    let (commands, from_test) = unbounded_channel();
    let running = tokio::spawn(lifecycle.run(from_test, unbounded_channel().1));

    let started = Instant::now();
    commands
        .send(turn(
            &image,
            "turn-1",
            "echo one\necho probe > /root/probe\necho \"$TUMPEL_PROBE\"",
            0,
        ))
        .expect("send");
    assert_eq!(
        until_complete(&mut received).await,
        [
            "claim turn-1",
            "ready turn-1",
            "line 1 one",
            "line 2 in-box-memory",
            "complete 2"
        ]
    );
    let cold = started.elapsed();

    tokio::time::sleep(Duration::from_millis(200)).await;
    let drive = data.join("sessions").join("host-test-session").join("overlay.ext4");
    let upper = Ext4Upper::load(&drive).expect("the paused box's drive reads as ext4");
    assert!(upper.scan().expect("scan").contains_key(b"root/probe".as_slice()));

    let started = Instant::now();
    commands.send(turn(&image, "turn-2", "echo four", 2)).expect("send");
    assert_eq!(
        until_complete(&mut received).await,
        ["claim turn-2", "ready turn-2", "line 3 four", "complete 3"]
    );
    let warm = started.elapsed();

    println!(
        "cold boot + turn {} ms, warm resume + turn {} ms",
        cold.as_millis(),
        warm.as_millis()
    );
    drop(commands);
    running
        .await
        .expect("the lifecycle stops")
        .expect("the lifecycle ends without an error");
    std::fs::remove_dir_all(&data).expect("removing the test data");
}

#[cfg(test)]
fn stored(
    socket: &std::os::unix::net::UnixDatagram,
    store: &mut std::collections::BTreeMap<String, std::os::fd::OwnedFd>,
) {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    socket.set_nonblocking(true).expect("non-blocking");
    loop {
        let mut data = [0u8; 256];
        let mut control = [0u8; 64];
        let mut iov = libc::iovec {
            iov_base: data.as_mut_ptr().cast(),
            iov_len: data.len(),
        };
        let mut message: libc::msghdr = unsafe { std::mem::zeroed() };
        message.msg_iov = &raw mut iov;
        message.msg_iovlen = 1;
        message.msg_control = control.as_mut_ptr().cast();
        message.msg_controllen = control.len();
        let Ok(read) = usize::try_from(unsafe { libc::recvmsg(socket.as_raw_fd(), &raw mut message, 0) }) else {
            let error = std::io::Error::last_os_error();
            assert_eq!(
                error.kind(),
                std::io::ErrorKind::WouldBlock,
                "reading the notify socket: {error}"
            );
            return;
        };
        let state = String::from_utf8_lossy(&data[..read]).into_owned();
        let name = state
            .lines()
            .find_map(|line| line.strip_prefix("FDNAME="))
            .expect("a named descriptor")
            .to_string();
        let header = unsafe { libc::CMSG_FIRSTHDR(&raw const message) };
        if state.starts_with("FDSTOREREMOVE=1") || header.is_null() {
            store.remove(&name);
            continue;
        }
        let mut raw = [0u8; 4];
        unsafe { std::ptr::copy_nonoverlapping(libc::CMSG_DATA(header), raw.as_mut_ptr(), 4) };
        store.insert(name, unsafe { OwnedFd::from_raw_fd(i32::from_ne_bytes(raw)) });
    }
}

#[cfg(test)]
fn crash_runtime(data: &std::path::Path, manifest_path: &std::path::Path) -> (SupervisorRuntime, Settings) {
    let runtime: SupervisorRuntime = serde_json::from_value(json!({
        "firecrackerPath": std::env::var("TUMPEL_FIRECRACKER").map_or_else(|_| home().join(".local/bin/firecracker"), PathBuf::from),
        "imageCacheDir": manifest_path.parent().expect("cache dir"),
        "dataDir": data,
        "boxCapacity": 1,
        "vcpuCount": 1,
        "memoryMib": 512,
        "overlayMib": 1024,
        "layerCacheMib": 1024,
        "budgets": { "bootSeconds": 30, "firstLineSeconds": 90, "snapshotSeconds": 30 },
        "heartbeatIntervalSeconds": 10,
        "updateGraceSeconds": 600,
        "telemetryIntervalSeconds": 30
    }))
    .expect("runtime");
    let settings = Settings {
        budgets: Budgets::from(&runtime.budgets),
        layer_cache_mib: runtime.layer_cache_mib,
    };
    (runtime, settings)
}

#[cfg(test)]
fn crash_paths() -> (PathBuf, PathBuf) {
    let manifest_path = PathBuf::from(
        std::env::var("TUMPEL_IMAGE_MANIFEST").expect("TUMPEL_IMAGE_MANIFEST names a Shell image manifest"),
    );
    (
        home().join("development").join(".tmp").join("tumpel-host-crash-test"),
        manifest_path,
    )
}

#[tokio::test]
#[ignore = "the crashing supervisor of the crash host test; that test starts it and kills it mid-turn"]
async fn crashing_supervisor() {
    unsafe { take_notify_socket(false) }.expect("the stand-in notify socket");
    let (data, manifest_path) = crash_paths();
    let image: GuestImageManifest = serde_json::from_str(&std::fs::read_to_string(&manifest_path).expect("manifest"))
        .expect("a GuestImageManifest");
    let (runtime, settings) = crash_runtime(&data, &manifest_path);
    let (out, mut received) = unbounded_channel();
    let mut lifecycle = Lifecycle::new(
        Firecracker::new(&runtime),
        HttpStore::new().expect("store"),
        settings,
        TapPool::new(4096, BOX),
        out,
        data.join("boxes.json"),
    );
    lifecycle.start(None).expect("the crashing supervisor starts");
    let (commands, from_test) = unbounded_channel();
    let _running = tokio::spawn(lifecycle.run(from_test, unbounded_channel().1));
    commands
        .send(turn(&image, "turn-1", "sleep 60\necho too late", 0))
        .expect("send");
    while let Some(message) = received.recv().await {
        if matches!(message, ChannelHostMessage::TurnRepositoryReady(_)) {
            println!("TURN RUNNING");
            std::future::pending::<()>().await;
        }
    }
}

#[tokio::test]
async fn a_supervisor_started_after_a_crash_takes_over_a_box_mid_turn_and_runs_its_next_turn() {
    if std::env::var("TUMPEL_KVM").as_deref() != Ok("1") {
        eprintln!(
            "skipped: set TUMPEL_KVM=1 and TUMPEL_IMAGE_MANIFEST on a host with /dev/kvm, a systemd user manager and the TAP device tumpel0"
        );
        return;
    }
    let (data, manifest_path) = crash_paths();
    let image: GuestImageManifest = serde_json::from_str(&std::fs::read_to_string(&manifest_path).expect("manifest"))
        .expect("a GuestImageManifest");
    if data.exists() {
        std::fs::remove_dir_all(&data).expect("clearing the last run");
    }
    std::fs::create_dir_all(&data).expect("the data directory");
    let systemd = std::os::unix::net::UnixDatagram::bind(data.join("notify.sock")).expect("a stand-in for systemd");
    let mut crashing = std::process::Command::new(std::env::current_exe().expect("this test binary"))
        .args(["--exact", "crashing_supervisor", "--ignored", "--nocapture"])
        .env("NOTIFY_SOCKET", data.join("notify.sock"))
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("the crashing supervisor starts");
    let output = crashing.stdout.take().expect("its output");
    let running = std::io::BufRead::lines(std::io::BufReader::new(output))
        .map_while(Result::ok)
        .any(|line| line == "TURN RUNNING");
    assert!(running, "the crashing supervisor reaches its sleeping turn");
    crashing.kill().expect("the supervisor crashes");
    crashing.wait().expect("the crashed supervisor is reaped");

    let standing = data.join("boxes.json");
    let record: tumpel_api::types::SupervisorHandover =
        serde_json::from_str(&std::fs::read_to_string(&standing).expect("boxes.json")).expect("a SupervisorHandover");
    let pid = record.boxes[0].machine.process_id;
    let cgroup = std::fs::read_to_string(format!("/proc/{pid}/cgroup")).expect("the box outlives its supervisor");
    assert!(
        cgroup.lines().any(|line| line.ends_with("/tumpel-box0.scope")),
        "the box runs in its own scope: {cgroup}"
    );

    std::env::set_var("NOTIFY_SOCKET", data.join("notify.sock"));
    unsafe { take_notify_socket(false) }.expect("the stand-in notify socket");
    let mut descriptors = std::collections::BTreeMap::new();
    stored(&systemd, &mut descriptors);
    let record = restored_descriptors(record, &mut descriptors);
    let (runtime, settings) = crash_runtime(&data, &manifest_path);
    let (out, mut received) = unbounded_channel();
    let mut taker = Lifecycle::new(
        Firecracker::new(&runtime),
        HttpStore::new().expect("store"),
        settings,
        TapPool::new(4096, BOX),
        out,
        standing.clone(),
    );
    taker
        .start(Some((record, Taken::Crashed)))
        .expect("the next supervisor takes the box over");
    let failed = received.recv().await.expect("the cut turn is reported");
    assert!(
        matches!(&failed, ChannelHostMessage::TurnFailed(failed) if *failed.turn_id == "turn-1"),
        "{failed:?}"
    );
    let (commands, from_test) = unbounded_channel();
    let running = tokio::spawn(taker.run(from_test, unbounded_channel().1));
    let started = Instant::now();
    commands.send(turn(&image, "turn-2", "echo two", 0)).expect("send");
    let seen = until_complete(&mut received).await;
    assert_eq!(seen.first().map(String::as_str), Some("claim turn-2"));
    assert!(seen.iter().any(|line| line.ends_with(" two")), "{seen:?}");
    assert!(
        started.elapsed() < Duration::from_secs(25),
        "the next turn did not wait for the cut turn's sleep"
    );
    let after: tumpel_api::types::SupervisorHandover =
        serde_json::from_str(&std::fs::read_to_string(&standing).expect("boxes.json")).expect("a SupervisorHandover");
    assert_eq!(
        after.boxes[0].machine.process_id, pid,
        "the next turn ran on the same Firecracker"
    );
    drop(commands);
    running
        .await
        .expect("the lifecycle stops")
        .expect("the lifecycle ends without an error");
    std::fs::remove_dir_all(&data).expect("removing the test data");
}

#[cfg(test)]
struct Bucket(std::collections::BTreeMap<String, PathBuf>);

impl Store for Bucket {
    fn upload(
        &self,
        url: &str,
        _: &std::path::Path,
    ) -> impl std::future::Future<Output = Result<(), TransferError>> + Send {
        std::future::ready(Err(TransferError::Refused(format!("PUT {url} is not served"))))
    }

    fn upload_checked(
        &self,
        url: &str,
        _: &std::path::Path,
        _: &str,
    ) -> impl std::future::Future<Output = Result<(), TransferError>> + Send {
        std::future::ready(Err(TransferError::Refused(format!("PUT {url} is not served"))))
    }

    fn download_bounded(
        &self,
        url: &str,
        file: &std::path::Path,
        max_bytes: Option<u64>,
    ) -> impl std::future::Future<Output = Result<(), TransferError>> + Send {
        std::future::ready((|| {
            let object = self
                .0
                .get(url)
                .ok_or_else(|| TransferError::Refused(format!("GET {url} answered 404 Not Found")))?;
            let size = std::fs::metadata(object)
                .map_err(|error| TransferError::Unreadable(error.to_string()))?
                .len();
            if max_bytes.is_some_and(|max| size > max) {
                return Err(TransferError::Refused(format!("GET {url} exceeds the download limit")));
            }
            std::fs::copy(object, file)
                .map(drop)
                .map_err(|error| TransferError::Unreadable(error.to_string()))
        })())
    }

    fn download_range(
        &self,
        url: &str,
        _: &std::path::Path,
        _: u64,
        _: u64,
    ) -> impl std::future::Future<Output = Result<(), TransferError>> + Send {
        std::future::ready(Err(TransferError::Refused(format!("GET {url} is not served"))))
    }
}

#[cfg(test)]
fn layered_turn(
    turn_id: &str,
    session: &str,
    base_manifest: &std::path::Path,
    layer: &std::path::Path,
    prompt: &str,
    last_line_seq: i64,
) -> Input {
    let expires_at = (chrono::Utc::now() + chrono::Duration::minutes(5)).to_rfc3339();
    let base: serde_json::Value =
        serde_json::from_slice(&std::fs::read(base_manifest).expect("the base manifest")).expect("a base manifest");
    let layer_manifest = layer.with_extension("json");
    let harness: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&layer_manifest).expect("the layer manifest")).expect("a layer manifest");
    let digest = base["imageDigest"].as_str().expect("a base digest");
    let url = |name: &str| format!("https://r2.example.test/{name}");
    let image = serde_json::from_value(json!({
        "kind": "Layered",
        "base": {
            "imageDigest": digest,
            "kernelDigest": base["kernelDigest"],
            "manifestDigest": sha256_file(base_manifest).expect("the base manifest hashes"),
            "imageUrl": url(digest),
            "kernelUrl": url("kernel"),
            "manifestUrl": url(&format!("{digest}.json"))
        },
        "layer": {
            "layer": {
                "harness": harness["harness"]["harness"],
                "harnessVersion": harness["harness"]["harnessVersion"],
                "architecture": harness["architecture"],
                "layerDigest": harness["layerDigest"],
                "manifestDigest": sha256_file(&layer_manifest).expect("the layer manifest hashes"),
                "sizeBytes": std::fs::metadata(layer).expect("the layer").len()
            },
            "layerUrl": url("layer"),
            "manifestUrl": url("layer.json")
        },
        "downloadExpiresAt": expires_at,
        "fetchSeconds": 600
    }))
    .expect("a layered boot");
    Input::Command(Command::Turn(Box::new(BoxTurn {
        turn_id: turn_id.try_into().expect("turn id"),
        session_id: session.try_into().expect("session id"),
        box_id: format!("{session}-box").try_into().expect("box id"),
        image: BootOrder::from_offer(
            image,
            harness["harness"]["harness"].as_str().expect("a harness").to_string(),
            harness["harness"]["harnessVersion"]
                .as_str()
                .expect("a harness version")
                .to_string(),
        )
        .expect("a known image"),
        model: "none".try_into().expect("model"),
        prompt: prompt.to_string().try_into().expect("prompt"),
        credential: serde_json::from_value(json!({
            "credentialHandoverId": "host-test-credential",
            "expiresAt": expires_at,
            "variables": [],
            "connectors": []
        }))
        .expect("grant"),
        last_line_seq: Sequence(last_line_seq),
        snapshots: Vec::new(),
        persona_files: Vec::new(),
        tools: Vec::new(),
        repository: "https://github.com/octocat/Hello-World.git"
            .try_into()
            .expect("repository"),
        git_author_name: "Tumpel Agent".try_into().expect("author name"),
        git_author_email: "agent@tumpel.invalid".try_into().expect("author email"),
        files_dir: home().join(".cache/tumpel-host-test/persona-files"),
        prebuild_commit_sha: None,
        box_memory_mib: None,
        box_disk_mib: None,
        turn_seconds: std::num::NonZeroU32::new(300).expect("five minutes"),
        idle_seconds: std::num::NonZeroU32::new(900).expect("fifteen minutes"),
        box_retention: BoxRetention::Auto,
    })))
}

#[cfg(test)]
fn discard(session: &str) -> Input {
    Input::Command(Command::Discard(TeardownOrder {
        session_id: session.try_into().expect("session id"),
        box_id: format!("{session}-box").try_into().expect("box id"),
    }))
}

#[cfg(test)]
fn suspend(session: &str) -> Input {
    Input::Command(Command::Suspend(TeardownOrder {
        session_id: session.try_into().expect("session id"),
        box_id: format!("{session}-box").try_into().expect("box id"),
    }))
}

#[cfg(test)]
fn with_idle(input: Input, idle_seconds: u32) -> Input {
    match input {
        Input::Command(Command::Turn(mut turn)) => {
            turn.idle_seconds = std::num::NonZeroU32::new(idle_seconds).expect("positive idle seconds");
            Input::Command(Command::Turn(turn))
        }
        other => other,
    }
}

#[cfg(test)]
fn clean_hold(session: &str, idle_seconds: u32) -> Input {
    let hold: ChannelBoxHold = serde_json::from_value(json!({
        "sessionId": session,
        "boxId": format!("{session}-box"),
        "boxRetention": "Auto",
        "idleSeconds": idle_seconds,
        "snapshotCurrent": true
    }))
    .expect("box hold");
    Input::Welcomed(52, Some(vec![hold]))
}

#[cfg(test)]
async fn until_suspended(received: &mut UnboundedReceiver<ChannelHostMessage>, session: &str) -> i64 {
    let message = tokio::time::timeout(Duration::from_mins(1), received.recv())
        .await
        .expect("a message within 60 s")
        .expect("the channel stays open");
    match message {
        ChannelHostMessage::BoxSuspended(suspended)
            if suspended.session_id.as_str() == session && suspended.box_id.as_str() == format!("{session}-box") =>
        {
            suspended.disk_bytes
        }
        other => panic!("suspending {session}: {other:?}"),
    }
}

#[cfg(test)]
async fn until_gone(received: &mut UnboundedReceiver<ChannelHostMessage>, session: &str) {
    let message = tokio::time::timeout(Duration::from_mins(1), received.recv())
        .await
        .expect("a message within 60 s")
        .expect("the channel stays open");
    assert!(
        matches!(&message, ChannelHostMessage::BoxGone(gone) if gone.session_id.as_str() == session),
        "discarding {session}: {message:?}"
    );
}

#[cfg(test)]
fn cached(images: &std::path::Path) -> std::collections::BTreeSet<String> {
    std::fs::read_dir(images)
        .expect("the image cache reads")
        .map(|entry| entry.expect("an entry").file_name().to_string_lossy().into_owned())
        .collect()
}

#[cfg(test)]
fn opened(pid: u32) -> std::collections::BTreeSet<String> {
    std::fs::read_dir(format!("/proc/{pid}/fd"))
        .expect("the box's descriptors list")
        .filter_map(|entry| std::fs::read_link(entry.ok()?.path()).ok())
        .filter_map(|path| Some(path.file_name()?.to_string_lossy().into_owned()))
        .collect()
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the host test walks a box from an ext4 base through the switch to a SquashFS base in order"
)]
async fn an_ext4_base_box_outlives_the_switch_to_a_squashfs_base_and_a_handover_and_its_base_goes_once_it_is_gone() {
    if std::env::var("TUMPEL_KVM").as_deref() != Ok("1") {
        eprintln!(
            "skipped: set TUMPEL_KVM=1, TUMPEL_BASE_MANIFEST, TUMPEL_BASE_TREE, TUMPEL_LAYER, TUMPEL_IMAGE_MANIFEST and TUMPEL_GUEST_DRIVE on a host with /dev/kvm and the TAP devices tumpel0 and tumpel1, with a test build made with the same TUMPEL_GUEST_DRIVE"
        );
        return;
    }
    let named = |name: &str| PathBuf::from(std::env::var(name).unwrap_or_else(|_| panic!("{name} is set")));
    let ext4_manifest = named("TUMPEL_BASE_MANIFEST");
    let tree = named("TUMPEL_BASE_TREE");
    let source_layer = named("TUMPEL_LAYER");
    let full_manifest = named("TUMPEL_IMAGE_MANIFEST");
    let guest_drive = named("TUMPEL_GUEST_DRIVE");
    let data = home().join("development").join(".tmp").join("tumpel-host-base-test");
    if data.exists() {
        std::fs::remove_dir_all(&data).expect("clearing the last run");
    }
    let images = data.join("images");
    let bucket = data.join("bucket");
    std::fs::create_dir_all(images.join("layers")).expect("the image cache");
    std::fs::create_dir_all(images.join("guest")).expect("the guest drive directory");
    std::fs::create_dir_all(&bucket).expect("the bucket");
    let ext4: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&ext4_manifest).expect("the base manifest")).expect("a base manifest");
    let ext4_digest = ext4["imageDigest"].as_str().expect("a base digest").to_string();
    let full: GuestImageManifest =
        serde_json::from_str(&std::fs::read_to_string(&full_manifest).expect("the image manifest"))
            .expect("an image manifest");
    let full_digest = full.image_digest.as_str().to_string();
    for (from, name) in [
        (&ext4_manifest, format!("{ext4_digest}.ext4")),
        (&ext4_manifest, format!("{ext4_digest}.json")),
        (
            &ext4_manifest,
            format!("{}.vmlinux", ext4["kernelDigest"].as_str().expect("a kernel digest")),
        ),
        (&full_manifest, format!("{full_digest}.ext4")),
        (&full_manifest, format!("{full_digest}.json")),
    ] {
        std::fs::copy(from.with_file_name(&name), images.join(&name)).expect("the cached image file copies");
    }
    let layer = images
        .join("layers")
        .join(source_layer.file_name().expect("a layer file"));
    std::fs::copy(&source_layer, &layer).expect("the layer copies");
    std::fs::copy(source_layer.with_extension("json"), layer.with_extension("json"))
        .expect("the layer manifest copies");
    let drive_digest = sha256_file(&guest_drive).expect("the guest drive hashes");
    std::fs::copy(
        &guest_drive,
        images.join("guest").join(format!("{drive_digest}.squashfs")),
    )
    .expect("the guest drive copies");
    let mut objects = std::collections::BTreeMap::new();
    let mut publish = |mkfs_time: &str| {
        let image = bucket.join(format!("base-{mkfs_time}.squashfs"));
        let packed = std::process::Command::new("mksquashfs")
            .arg(&tree)
            .arg(&image)
            .args([
                "-comp",
                "zstd",
                "-all-root",
                "-mkfs-time",
                mkfs_time,
                "-noappend",
                "-quiet",
                "-no-progress",
            ])
            .status()
            .expect("mksquashfs runs");
        assert!(packed.success(), "mksquashfs exited with {packed}");
        let digest = sha256_file(&image).expect("the base hashes");
        let mut manifest = ext4.clone();
        manifest["imageDigest"] = json!(digest);
        let manifest_path = bucket.join(format!("{digest}.json"));
        std::fs::write(&manifest_path, serde_json::to_vec(&manifest).expect("a manifest")).expect("the manifest");
        objects.insert(format!("https://r2.example.test/{digest}"), image);
        objects.insert(format!("https://r2.example.test/{digest}.json"), manifest_path.clone());
        (digest, manifest_path)
    };
    let (squashfs, squashfs_manifest) = publish("0");
    let (next, next_manifest) = publish("1");
    let (third, third_manifest) = publish("2");
    let systemd = std::os::unix::net::UnixDatagram::bind(data.join("notify.sock")).expect("a stand-in for systemd");
    std::env::set_var("NOTIFY_SOCKET", data.join("notify.sock"));
    unsafe { take_notify_socket(false) }.expect("the stand-in notify socket");
    let runtime: SupervisorRuntime = serde_json::from_value(json!({
        "firecrackerPath": std::env::var("TUMPEL_FIRECRACKER").map_or_else(|_| home().join(".local/bin/firecracker"), PathBuf::from),
        "imageCacheDir": images,
        "dataDir": data,
        "boxCapacity": 2,
        "vcpuCount": 1,
        "memoryMib": 512,
        "overlayMib": 1024,
        "layerCacheMib": 4096,
        "budgets": { "bootSeconds": 30, "firstLineSeconds": 90, "snapshotSeconds": 30 },
        "heartbeatIntervalSeconds": 10,
        "updateGraceSeconds": 600,
        "telemetryIntervalSeconds": 30
    }))
    .expect("runtime");
    let settings = || Settings {
        budgets: Budgets::from(&runtime.budgets),
        layer_cache_mib: runtime.layer_cache_mib,
    };
    let size = Size {
        memory_mib: std::num::NonZeroU32::new(512).expect("512"),
        disk_mib: std::num::NonZeroU32::new(1024).expect("1024"),
    };
    let standing = data.join("boxes.json");
    let (out, mut received) = unbounded_channel();
    let first = Lifecycle::new(
        Firecracker::new(&runtime),
        Bucket(objects.clone()),
        settings(),
        TapPool::new(1024, size),
        out,
        standing.clone(),
    );
    let (commands, from_test) = unbounded_channel();
    let running = tokio::spawn(first.run(from_test, unbounded_channel().1));

    commands
        .send(layered_turn(
            "ext4-turn-1",
            "ext4-session",
            &ext4_manifest,
            &layer,
            "echo on ext4",
            0,
        ))
        .expect("send");
    assert_eq!(
        until_complete(&mut received).await,
        ["claim ext4-turn-1", "ready ext4-turn-1", "line 1 on ext4", "complete 1"]
    );
    let mut descriptors = std::collections::BTreeMap::new();
    stored(&systemd, &mut descriptors);
    commands
        .send(layered_turn(
            "squashfs-turn-1",
            "squashfs-session",
            &squashfs_manifest,
            &layer,
            r#"awk '$2 == "/rom" && $3 == "squashfs" {print "on squashfs"}' /proc/mounts"#,
            0,
        ))
        .expect("send");
    assert_eq!(
        until_complete(&mut received).await,
        [
            "claim squashfs-turn-1".to_string(),
            format!("fetching {squashfs}"),
            "ready squashfs-turn-1".to_string(),
            "line 1 on squashfs".to_string(),
            "complete 1".to_string()
        ]
    );
    let after_first_fetch = cached(&images);
    assert!(
        after_first_fetch.contains(&format!("{squashfs}.squashfs")),
        "{after_first_fetch:?}"
    );
    assert!(
        !after_first_fetch.contains(&format!("{full_digest}.ext4")),
        "{after_first_fetch:?}"
    );
    assert!(
        !after_first_fetch.contains(&format!("{full_digest}.json")),
        "{after_first_fetch:?}"
    );

    let (reply, handed) = tokio::sync::oneshot::channel();
    commands.send(Input::HandOver(reply)).expect("send");
    let record = handed.await.expect("the boxes are handed over");
    running.abort();
    let pids: std::collections::BTreeMap<String, u32> = record
        .boxes
        .iter()
        .map(|handed| (handed.session_id.to_string(), handed.machine.process_id.get()))
        .collect();
    stored(&systemd, &mut descriptors);
    let record = restored_descriptors(record, &mut descriptors);
    let (out, mut received) = unbounded_channel();
    let mut second = Lifecycle::new(
        Firecracker::new(&runtime),
        Bucket(objects),
        settings(),
        TapPool::new(1024, size),
        out,
        standing,
    );
    second
        .start(Some((record, Taken::Handed)))
        .expect("the next supervisor takes both boxes over");
    let (commands, from_test) = unbounded_channel();
    let running = tokio::spawn(second.run(from_test, unbounded_channel().1));
    commands
        .send(layered_turn(
            "ext4-turn-2",
            "ext4-session",
            &ext4_manifest,
            &layer,
            "echo resumed",
            1,
        ))
        .expect("send");
    assert_eq!(
        until_complete(&mut received).await,
        ["claim ext4-turn-2", "ready ext4-turn-2", "line 2 resumed", "complete 2"]
    );
    assert!(opened(pids["ext4-session"]).contains(&format!("{ext4_digest}.ext4")));
    assert!(opened(pids["squashfs-session"]).contains(&format!("{squashfs}.squashfs")));

    commands.send(discard("squashfs-session")).expect("send");
    until_gone(&mut received, "squashfs-session").await;
    commands
        .send(layered_turn(
            "later-turn-1",
            "later-session",
            &next_manifest,
            &layer,
            "echo later",
            0,
        ))
        .expect("send");
    assert_eq!(
        until_complete(&mut received).await,
        [
            "claim later-turn-1".to_string(),
            format!("fetching {next}"),
            "ready later-turn-1".to_string(),
            "line 1 later".to_string(),
            "complete 1".to_string()
        ]
    );
    let while_held = cached(&images);
    assert!(while_held.contains(&format!("{ext4_digest}.ext4")), "{while_held:?}");
    assert!(while_held.contains(&format!("{ext4_digest}.json")), "{while_held:?}");

    stored(&systemd, &mut descriptors);
    commands.send(discard("ext4-session")).expect("send");
    until_gone(&mut received, "ext4-session").await;
    commands
        .send(layered_turn(
            "third-turn-1",
            "third-session",
            &third_manifest,
            &layer,
            "echo third",
            0,
        ))
        .expect("send");
    assert_eq!(
        until_complete(&mut received).await,
        [
            "claim third-turn-1".to_string(),
            format!("fetching {third}"),
            "ready third-turn-1".to_string(),
            "line 1 third".to_string(),
            "complete 1".to_string()
        ]
    );
    let after_gone = cached(&images);
    stored(&systemd, &mut descriptors);
    drop(commands);
    running
        .await
        .expect("the lifecycle stops")
        .expect("the lifecycle ends without an error");
    std::fs::remove_dir_all(&data).expect("removing the test data");
    assert!(!after_gone.contains(&format!("{ext4_digest}.ext4")), "{after_gone:?}");
    assert!(!after_gone.contains(&format!("{ext4_digest}.json")), "{after_gone:?}");
    assert!(after_gone.contains(&format!("{third}.squashfs")), "{after_gone:?}");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the retained and evicted wake commands stay beside their expected guest output"
)]
async fn a_layered_box_reads_its_retained_file_on_wake_and_starts_without_it_after_disk_removal() {
    assert_eq!(
        std::env::var("TUMPEL_KVM").as_deref(),
        Ok("1"),
        "run this required KVM test with TUMPEL_KVM=1, TUMPEL_BASE_MANIFEST, TUMPEL_LAYER and TUMPEL_GUEST_DRIVE on a host with /dev/kvm, a systemd user manager and the TAP device tumpel0"
    );
    let named = |name: &str| PathBuf::from(std::env::var(name).unwrap_or_else(|_| panic!("{name} is set")));
    let base_manifest = named("TUMPEL_BASE_MANIFEST");
    let source_layer = named("TUMPEL_LAYER");
    let guest_drive = named("TUMPEL_GUEST_DRIVE");
    let data = home()
        .join("development")
        .join(".tmp")
        .join("tumpel-host-suspended-test");
    if data.exists() {
        std::fs::remove_dir_all(&data).expect("clearing the last run");
    }
    let images = data.join("images");
    std::fs::create_dir_all(images.join("layers")).expect("the layer cache");
    std::fs::create_dir_all(images.join("guest")).expect("the guest drive cache");
    let base: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&base_manifest).expect("the base manifest")).expect("a base manifest");
    let base_digest = base["imageDigest"].as_str().expect("a base digest");
    let kernel_digest = base["kernelDigest"].as_str().expect("a kernel digest");
    let layer_manifest = source_layer.with_extension("json");
    let layer: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&layer_manifest).expect("the layer manifest")).expect("a layer manifest");
    let layer_digest = layer["layerDigest"].as_str().expect("a layer digest");
    for (from, to) in [
        (
            base_manifest.with_file_name(format!("{base_digest}.squashfs")),
            images.join(format!("{base_digest}.squashfs")),
        ),
        (
            base_manifest.with_file_name(format!("{kernel_digest}.vmlinux")),
            images.join(format!("{kernel_digest}.vmlinux")),
        ),
        (base_manifest.clone(), images.join(format!("{base_digest}.json"))),
        (
            source_layer.clone(),
            images.join("layers").join(format!("{layer_digest}.squashfs")),
        ),
        (
            layer_manifest,
            images.join("layers").join(format!("{layer_digest}.json")),
        ),
    ] {
        std::fs::copy(from, to).expect("the cached layered image file copies");
    }
    let drive_digest = sha256_file(&guest_drive).expect("the guest drive hashes");
    std::fs::copy(
        &guest_drive,
        images.join("guest").join(format!("{drive_digest}.squashfs")),
    )
    .expect("the guest drive copies");
    let systemd = std::os::unix::net::UnixDatagram::bind(data.join("notify.sock")).expect("a stand-in for systemd");
    std::env::set_var("NOTIFY_SOCKET", data.join("notify.sock"));
    unsafe { take_notify_socket(false) }.expect("the stand-in notify socket");
    let runtime: SupervisorRuntime = serde_json::from_value(json!({
        "firecrackerPath": std::env::var("TUMPEL_FIRECRACKER").map_or_else(|_| home().join(".local/bin/firecracker"), PathBuf::from),
        "imageCacheDir": images,
        "dataDir": data.clone(),
        "boxCapacity": 1,
        "vcpuCount": 1,
        "memoryMib": 512,
        "overlayMib": 1024,
        "layerCacheMib": 1024,
        "budgets": { "bootSeconds": 30, "firstLineSeconds": 90, "snapshotSeconds": 30 },
        "heartbeatIntervalSeconds": 10,
        "updateGraceSeconds": 600,
        "telemetryIntervalSeconds": 30
    }))
    .expect("runtime");
    let settings = Settings {
        budgets: Budgets::from(&runtime.budgets),
        layer_cache_mib: runtime.layer_cache_mib,
    };
    let size = Size {
        memory_mib: std::num::NonZeroU32::new(512).expect("512"),
        disk_mib: std::num::NonZeroU32::new(1024).expect("1024"),
    };
    let (out, mut received) = unbounded_channel();
    let lifecycle = Lifecycle::new(
        Firecracker::new(&runtime),
        Bucket(std::collections::BTreeMap::new()),
        settings,
        TapPool::new(1024, size),
        out,
        data.join("boxes.json"),
    );
    let (commands, from_test) = unbounded_channel();
    let running = tokio::spawn(lifecycle.run(from_test, unbounded_channel().1));
    let mut descriptors = std::collections::BTreeMap::new();
    let session = "suspended-session";
    let drive = data.join("sessions").join(session).join("overlay.ext4");

    commands
        .send(layered_turn(
            "wake-write",
            session,
            &base_manifest,
            &source_layer,
            "printf retained > /root/probe\necho wrote",
            0,
        ))
        .expect("send the initial layered turn");
    assert_eq!(
        until_complete(&mut received).await,
        ["claim wake-write", "ready wake-write", "line 1 wrote", "complete 1"]
    );
    stored(&systemd, &mut descriptors);
    let identity = std::fs::metadata(&drive).expect("the first box writes its overlay");
    let identity = (identity.dev(), identity.ino());
    let held = data.join("retained.ext4");
    std::fs::rename(&drive, &held).expect("the suspended overlay stays on the host");
    commands.send(discard(session)).expect("stop the first box");
    until_gone(&mut received, session).await;
    stored(&systemd, &mut descriptors);
    std::fs::create_dir_all(drive.parent().expect("the session directory")).expect("the retained session directory");
    std::fs::rename(&held, &drive).expect("the next offer finds the retained overlay");

    commands
        .send(layered_turn(
            "wake-retained",
            session,
            &base_manifest,
            &source_layer,
            "cat /root/probe",
            1,
        ))
        .expect("send the retained wake");
    assert_eq!(
        until_complete(&mut received).await,
        [
            "claim wake-retained",
            "ready wake-retained",
            "line 2 retained",
            "complete 2"
        ]
    );
    stored(&systemd, &mut descriptors);
    let woken = std::fs::metadata(&drive).expect("the retained wake has its overlay");
    assert_eq!(
        (woken.dev(), woken.ino()),
        identity,
        "the wake reuses the retained overlay file"
    );

    commands
        .send(discard(session))
        .expect("remove the retained box and disk");
    until_gone(&mut received, session).await;
    stored(&systemd, &mut descriptors);
    assert!(!drive.exists(), "the retained disk is gone before the fresh wake");

    let unreadable = "unreadable-retained-session";
    let unreadable_drive = data.join("sessions").join(unreadable).join("overlay.ext4");
    std::fs::create_dir_all(unreadable_drive.parent().expect("the unreadable session directory"))
        .expect("the unreadable retained session directory");
    let unreadable_bytes = b"retained bytes that are not an ext4 filesystem";
    std::fs::write(&unreadable_drive, unreadable_bytes).expect("the unreadable retained overlay");
    commands
        .send(layered_turn(
            "wake-unreadable",
            unreadable,
            &base_manifest,
            &source_layer,
            "echo must-not-run",
            0,
        ))
        .expect("send the unreadable retained wake");
    let failed = loop {
        let message = tokio::time::timeout(Duration::from_mins(1), received.recv())
            .await
            .expect("the unreadable retained wake fails within 60 s")
            .expect("the channel stays open");
        match message {
            ChannelHostMessage::TurnClaim(_) => {}
            ChannelHostMessage::TurnFailed(failed) => break failed,
            other => panic!("the unreadable retained disk must fail its boot: {other:?}"),
        }
    };
    assert_eq!(failed.reason, TurnFailureReason::BoxBootFailed);
    assert_eq!(
        std::fs::read(&unreadable_drive).expect("the failed retained wake leaves its disk readable"),
        unreadable_bytes
    );
    stored(&systemd, &mut descriptors);
    commands
        .send(discard(unreadable))
        .expect("remove the unreadable retained disk");
    until_gone(&mut received, unreadable).await;
    stored(&systemd, &mut descriptors);

    commands
        .send(layered_turn(
            "wake-fresh",
            session,
            &base_manifest,
            &source_layer,
            "if [ -e /root/probe ]; then echo present; else echo absent; fi",
            2,
        ))
        .expect("send the fresh wake");
    assert_eq!(
        until_complete(&mut received).await,
        ["claim wake-fresh", "ready wake-fresh", "line 3 absent", "complete 3"]
    );
    stored(&systemd, &mut descriptors);
    commands.send(discard(session)).expect("stop the fresh box");
    until_gone(&mut received, session).await;
    stored(&systemd, &mut descriptors);
    drop(commands);
    running
        .await
        .expect("the lifecycle stops")
        .expect("the lifecycle ends without an error");
    std::fs::remove_dir_all(&data).expect("removing the test data");
}

#[tokio::test]
#[expect(
    clippy::too_many_lines,
    reason = "the host test walks one Auto box through idle suspend, retained wake and BoxSuspend in order"
)]
async fn a_layered_auto_box_suspends_at_idle_seconds_and_on_box_suspend_keeping_its_overlay() {
    assert_eq!(
        std::env::var("TUMPEL_KVM").as_deref(),
        Ok("1"),
        "run this required KVM test with TUMPEL_KVM=1, TUMPEL_BASE_MANIFEST, TUMPEL_LAYER and TUMPEL_GUEST_DRIVE on a host with /dev/kvm, a systemd user manager and the TAP device tumpel0"
    );
    let named = |name: &str| PathBuf::from(std::env::var(name).unwrap_or_else(|_| panic!("{name} is set")));
    let base_manifest = named("TUMPEL_BASE_MANIFEST");
    let source_layer = named("TUMPEL_LAYER");
    let guest_drive = named("TUMPEL_GUEST_DRIVE");
    let data = home().join("development").join(".tmp").join("tumpel-host-suspend-test");
    if data.exists() {
        std::fs::remove_dir_all(&data).expect("clearing the last run");
    }
    let images = data.join("images");
    std::fs::create_dir_all(images.join("layers")).expect("the layer cache");
    std::fs::create_dir_all(images.join("guest")).expect("the guest drive cache");
    let base: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&base_manifest).expect("the base manifest")).expect("a base manifest");
    let base_digest = base["imageDigest"].as_str().expect("a base digest");
    let kernel_digest = base["kernelDigest"].as_str().expect("a kernel digest");
    let layer_manifest = source_layer.with_extension("json");
    let layer: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&layer_manifest).expect("the layer manifest")).expect("a layer manifest");
    let layer_digest = layer["layerDigest"].as_str().expect("a layer digest");
    for (from, to) in [
        (
            base_manifest.with_file_name(format!("{base_digest}.squashfs")),
            images.join(format!("{base_digest}.squashfs")),
        ),
        (
            base_manifest.with_file_name(format!("{kernel_digest}.vmlinux")),
            images.join(format!("{kernel_digest}.vmlinux")),
        ),
        (base_manifest.clone(), images.join(format!("{base_digest}.json"))),
        (
            source_layer.clone(),
            images.join("layers").join(format!("{layer_digest}.squashfs")),
        ),
        (
            layer_manifest,
            images.join("layers").join(format!("{layer_digest}.json")),
        ),
    ] {
        std::fs::copy(from, to).expect("the cached layered image file copies");
    }
    let drive_digest = sha256_file(&guest_drive).expect("the guest drive hashes");
    std::fs::copy(
        &guest_drive,
        images.join("guest").join(format!("{drive_digest}.squashfs")),
    )
    .expect("the guest drive copies");
    let systemd = std::os::unix::net::UnixDatagram::bind(data.join("notify.sock")).expect("a stand-in for systemd");
    std::env::set_var("NOTIFY_SOCKET", data.join("notify.sock"));
    unsafe { take_notify_socket(false) }.expect("the stand-in notify socket");
    let runtime: SupervisorRuntime = serde_json::from_value(json!({
        "firecrackerPath": std::env::var("TUMPEL_FIRECRACKER").map_or_else(|_| home().join(".local/bin/firecracker"), PathBuf::from),
        "imageCacheDir": images,
        "dataDir": data.clone(),
        "boxCapacity": 1,
        "vcpuCount": 1,
        "memoryMib": 512,
        "overlayMib": 1024,
        "layerCacheMib": 1024,
        "budgets": { "bootSeconds": 30, "firstLineSeconds": 90, "snapshotSeconds": 30 },
        "heartbeatIntervalSeconds": 10,
        "updateGraceSeconds": 600,
        "telemetryIntervalSeconds": 30
    }))
    .expect("runtime");
    let settings = Settings {
        budgets: Budgets::from(&runtime.budgets),
        layer_cache_mib: runtime.layer_cache_mib,
    };
    let size = Size {
        memory_mib: std::num::NonZeroU32::new(512).expect("512"),
        disk_mib: std::num::NonZeroU32::new(1024).expect("1024"),
    };
    let standing = data.join("boxes.json");
    let (out, mut received) = unbounded_channel();
    let lifecycle = Lifecycle::new(
        Firecracker::new(&runtime),
        Bucket(std::collections::BTreeMap::new()),
        settings,
        TapPool::new(1024, size),
        out,
        standing.clone(),
    );
    let mut warm = lifecycle.warm();
    let (commands, from_test) = unbounded_channel();
    let running = tokio::spawn(lifecycle.run(from_test, unbounded_channel().1));
    let mut descriptors = std::collections::BTreeMap::new();
    let session = "suspend-session";
    let drive = data.join("sessions").join(session).join("overlay.ext4");
    let recorded_boxes = || -> tumpel_api::types::SupervisorHandover {
        serde_json::from_str(&std::fs::read_to_string(&standing).expect("boxes.json")).expect("a SupervisorHandover")
    };
    let drive_bytes = || -> i64 {
        let metadata = std::fs::metadata(&drive).expect("the retained overlay metadata");
        let allocated = metadata.blocks().saturating_mul(512);
        let bytes = if allocated > 0 { allocated } else { metadata.len() };
        i64::try_from(bytes).expect("overlay bytes fit in i64")
    };

    commands
        .send(with_idle(
            layered_turn(
                "suspend-idle-write",
                session,
                &base_manifest,
                &source_layer,
                "printf retained > /root/probe\necho wrote",
                0,
            ),
            1,
        ))
        .expect("send the idle-suspend turn");
    assert_eq!(
        until_complete(&mut received).await,
        [
            "claim suspend-idle-write",
            "ready suspend-idle-write",
            "line 1 wrote",
            "complete 1"
        ]
    );
    tokio::time::timeout(Duration::from_secs(10), warm.wait_for(|count| *count == 1))
        .await
        .expect("the box pauses within 10 s")
        .expect("the lifecycle stays open");
    stored(&systemd, &mut descriptors);
    let pid = recorded_boxes().boxes[0].machine.process_id;
    assert!(
        std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "Firecracker is running before idle suspend"
    );
    let identity = std::fs::metadata(&drive).expect("the first box writes its overlay");
    let identity = (identity.dev(), identity.ino());

    commands.send(clean_hold(session, 1)).expect("welcome clean hold");
    let reported_bytes = until_suspended(&mut received, session).await;
    stored(&systemd, &mut descriptors);
    assert!(reported_bytes > 0, "BoxSuspended reports written overlay bytes");
    assert_eq!(reported_bytes, drive_bytes());
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "idle suspend stops the Firecracker process"
    );
    assert!(recorded_boxes().boxes.is_empty(), "idle suspend clears boxes.json");
    let kept = std::fs::metadata(&drive).expect("idle suspend keeps overlay.ext4");
    assert_eq!((kept.dev(), kept.ino()), identity);

    commands
        .send(layered_turn(
            "suspend-command-read",
            session,
            &base_manifest,
            &source_layer,
            "cat /root/probe",
            1,
        ))
        .expect("send the retained wake");
    assert_eq!(
        until_complete(&mut received).await,
        [
            "claim suspend-command-read",
            "ready suspend-command-read",
            "line 2 retained",
            "complete 2"
        ]
    );
    tokio::time::timeout(Duration::from_secs(10), warm.wait_for(|count| *count == 1))
        .await
        .expect("the woken box pauses within 10 s")
        .expect("the lifecycle stays open");
    stored(&systemd, &mut descriptors);
    let pid = recorded_boxes().boxes[0].machine.process_id;
    assert!(
        std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "Firecracker is running before BoxSuspend"
    );

    commands.send(clean_hold(session, 900)).expect("welcome clean hold");
    commands.send(suspend(session)).expect("send BoxSuspend");
    let reported_bytes = until_suspended(&mut received, session).await;
    stored(&systemd, &mut descriptors);
    assert!(reported_bytes > 0, "BoxSuspend reports written overlay bytes");
    assert_eq!(reported_bytes, drive_bytes());
    assert!(
        !std::path::Path::new(&format!("/proc/{pid}")).exists(),
        "BoxSuspend stops the Firecracker process"
    );
    assert!(recorded_boxes().boxes.is_empty(), "BoxSuspend clears boxes.json");
    let kept = std::fs::metadata(&drive).expect("BoxSuspend keeps overlay.ext4");
    assert_eq!((kept.dev(), kept.ino()), identity);

    commands.send(discard(session)).expect("remove the retained overlay");
    until_gone(&mut received, session).await;
    stored(&systemd, &mut descriptors);
    assert!(!drive.exists(), "discard removes the retained overlay");
    drop(commands);
    running
        .await
        .expect("the lifecycle stops")
        .expect("the lifecycle ends without an error");
    std::fs::remove_dir_all(&data).expect("removing the test data");
}
