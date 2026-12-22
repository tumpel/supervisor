use std::os::fd::AsFd;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

use tumpel_protocol::types::GuestSnapshotFailureReason;

#[test]
fn a_capture_that_outlives_its_limit_is_stopped_and_fails() {
    let root = tempfile::tempdir().expect("a scratch directory");
    let bin = root.path().join("bin");
    std::fs::create_dir_all(&bin).expect("the bin directory is created");
    let stalled = bin.join("mksquashfs");
    std::fs::write(&stalled, "#!/bin/sh\nsleep 60\n").expect("the stalled mksquashfs is written");
    std::fs::set_permissions(&stalled, std::fs::Permissions::from_mode(0o755)).expect("it is executable");
    let path = format!("{}:/usr/bin:/bin", bin.display());
    let (host, _peer) = UnixStream::pair().expect("a host connection");
    let began = Instant::now();

    let failure = super::layer(
        root.path(),
        &root.path().join("snapshot/snapshot-1"),
        &[("PATH".to_string(), path)],
        &super::Bound {
            ends: Instant::now() + Duration::from_millis(200),
            budget: "the test's limit",
            host: host.as_fd(),
        },
    )
    .expect_err("the stalled capture fails");

    assert!(began.elapsed() < Duration::from_secs(30), "{:?}", began.elapsed());
    assert_eq!(failure.reason, GuestSnapshotFailureReason::UpperDirectoryUnreadable);
    assert!(failure.detail.contains("did not finish"), "{}", failure.detail);
}

#[test]
fn a_capture_returns_by_its_deadline_when_a_process_outside_the_group_holds_its_output() {
    let root = tempfile::tempdir().expect("a scratch directory");
    let bin = root.path().join("bin");
    std::fs::create_dir_all(&bin).expect("the bin directory is created");
    let stalled = bin.join("mksquashfs");
    std::fs::write(&stalled, "#!/bin/sh\nsetsid sleep 60 &\nsleep 60\n").expect("the stalled mksquashfs is written");
    std::fs::set_permissions(&stalled, std::fs::Permissions::from_mode(0o755)).expect("it is executable");
    let path = format!("{}:/usr/bin:/bin", bin.display());
    let (host, _peer) = UnixStream::pair().expect("a host connection");
    let began = Instant::now();

    let failure = super::layer(
        root.path(),
        &root.path().join("snapshot/snapshot-1"),
        &[("PATH".to_string(), path)],
        &super::Bound {
            ends: Instant::now() + Duration::from_millis(200),
            budget: "the test's limit",
            host: host.as_fd(),
        },
    )
    .expect_err("the stalled capture fails");

    assert!(began.elapsed() < Duration::from_secs(30), "{:?}", began.elapsed());
    assert!(failure.detail.contains("did not finish"), "{}", failure.detail);
}

#[test]
fn a_capture_stops_when_the_host_hangs_up() {
    let root = tempfile::tempdir().expect("a scratch directory");
    let bin = root.path().join("bin");
    std::fs::create_dir_all(&bin).expect("the bin directory is created");
    let stalled = bin.join("mksquashfs");
    std::fs::write(&stalled, "#!/bin/sh\nsleep 60\n").expect("the stalled mksquashfs is written");
    std::fs::set_permissions(&stalled, std::fs::Permissions::from_mode(0o755)).expect("it is executable");
    let path = format!("{}:/usr/bin:/bin", bin.display());
    let (host, peer) = UnixStream::pair().expect("a host connection");
    let began = Instant::now();
    drop(peer);

    super::layer(
        root.path(),
        &root.path().join("snapshot/snapshot-1"),
        &[("PATH".to_string(), path)],
        &super::Bound {
            ends: Instant::now() + Duration::from_secs(3600),
            budget: "the test's limit",
            host: host.as_fd(),
        },
    )
    .expect_err("the capture stops");

    assert!(began.elapsed() < Duration::from_secs(30), "{:?}", began.elapsed());
}
