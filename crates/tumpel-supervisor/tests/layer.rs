#![cfg(feature = "host-tests")]

use std::ffi::CString;
use std::os::fd::AsFd;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

fn c_path(path: &Path) -> Result<CString, std::ffi::NulError> {
    CString::new(path.as_os_str().as_bytes())
}

fn listed(args: &[&str], file: &Path) -> Result<String, String> {
    let output = Command::new("unsquashfs")
        .args(args)
        .arg(file)
        .output()
        .map_err(|error| format!("starting unsquashfs: {error}"))?;
    if !output.status.success() {
        return Err(format!(
            "unsquashfs {args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&output.stdout).to_string())
}

#[test]
fn a_layer_snapshot_keeps_the_whiteout_and_the_opaque_directory_of_the_upper() {
    let root = std::env::temp_dir().join(format!("tumpel-layer-{}", std::process::id()));
    let upper = root.join("upper");
    std::fs::create_dir_all(upper.join("opaque")).expect("the upper is created");
    std::fs::write(upper.join("opaque/new.txt"), "new\n").expect("a file is written");
    std::fs::write(upper.join("kept.txt"), "kept\n").expect("a file is written");
    let whiteout = c_path(&upper.join("gone.txt")).expect("a path without NUL");
    assert_eq!(
        unsafe { libc::mknod(whiteout.as_ptr(), libc::S_IFCHR | 0o600, 0) },
        0,
        "mknod: {}",
        std::io::Error::last_os_error()
    );
    let opaque = c_path(&upper.join("opaque")).expect("a path without NUL");
    assert_eq!(
        unsafe {
            libc::setxattr(
                opaque.as_ptr(),
                c"trusted.overlay.opaque".as_ptr(),
                b"y".as_ptr().cast(),
                1,
                0,
            )
        },
        0,
        "setxattr: {}",
        std::io::Error::last_os_error()
    );
    let file = root.join("snapshot/snapshot-1");

    let environment = [("PATH".to_string(), "/usr/sbin:/usr/bin:/sbin:/bin".to_string())];
    let (host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");

    let written = tumpel_guest::snapshot::layer(
        &upper,
        &file,
        &environment,
        &tumpel_guest::snapshot::Bound {
            ends: Instant::now() + Duration::from_mins(1),
            budget: "the test's limit",
            host: host.as_fd(),
            now: &Instant::now,
        },
    )
    .expect("the layer is written");

    assert_eq!(
        written.size_bytes,
        std::fs::metadata(&file).expect("the layer exists").len()
    );
    assert_eq!(
        written.digest,
        tumpel_supervisor::sha256_file(&file).expect("the layer is read")
    );
    let listing = listed(&["-lls"], &file).expect("unsquashfs lists the layer");
    assert!(
        listing
            .lines()
            .any(|line| line.starts_with('c') && line.contains(" 0,  0 ") && line.ends_with("/gone.txt")),
        "{listing}"
    );
    assert!(
        listing
            .lines()
            .any(|line| line.starts_with('d') && line.ends_with("/opaque")),
        "{listing}"
    );
    let pseudo = listed(&["-pf", "-"], &file).expect("unsquashfs lists the xattrs");
    assert!(
        pseudo.lines().any(|line| line == "opaque x trusted.overlay.opaque=y"),
        "{pseudo}"
    );
    std::fs::remove_dir_all(&root).expect("the scratch directory is removed");
}

#[test]
fn a_layer_packed_in_time_is_refused_when_its_deadline_passes_while_it_is_finalized() {
    let root = std::env::temp_dir().join(format!("tumpel-late-layer-{}", std::process::id()));
    let upper = root.join("upper");
    std::fs::create_dir_all(&upper).expect("the upper is created");
    std::fs::write(upper.join("kept.txt"), "kept\n").expect("a file is written");
    let file = root.join("snapshot/snapshot-1");
    let (host, _peer) = std::os::unix::net::UnixStream::pair().expect("a host connection");
    let start = Instant::now();
    let packed = || std::fs::read(&file).is_ok_and(|layer| layer.starts_with(b"hsqs"));

    let failure = tumpel_guest::snapshot::layer(
        &upper,
        &file,
        &[("PATH".to_string(), "/usr/sbin:/usr/bin:/sbin:/bin".to_string())],
        &tumpel_guest::snapshot::Bound {
            ends: start + Duration::from_mins(1),
            budget: "the test's limit",
            host: host.as_fd(),
            now: &|| {
                if packed() {
                    start + Duration::from_mins(2)
                } else {
                    start
                }
            },
        },
    )
    .expect_err("the late layer is refused");

    assert!(failure.detail.starts_with("syncing and hashing"), "{}", failure.detail);
    std::fs::remove_dir_all(&root).expect("the scratch directory is removed");
}
