#![cfg(feature = "host-tests")]

use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::process::Command;
use std::sync::{Mutex, MutexGuard, PoisonError};

static CHILDREN: Mutex<()> = Mutex::new(());

fn sole_spawner() -> MutexGuard<'static, ()> {
    CHILDREN.lock().unwrap_or_else(PoisonError::into_inner)
}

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
    let _spawner = sole_spawner();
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

    let written = tumpel_guest::snapshot::layer(
        &upper,
        &file,
        &[("PATH".to_string(), "/usr/sbin:/usr/bin:/sbin:/bin".to_string())],
        std::time::Duration::from_mins(1),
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

#[cfg(test)]
fn shell(root: &Path, script: &str) -> String {
    let output = Command::new("sh")
        .args(["-euc", script])
        .current_dir(root)
        .output()
        .expect("sh runs");
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8_lossy(&output.stdout).to_string()
}

#[test]
fn a_box_killed_right_after_its_snapshot_wakes_with_an_intact_git_index() {
    let _spawner = sole_spawner();
    let root = std::env::temp_dir().join(format!("tumpel-wake-{}", std::process::id()));
    std::fs::create_dir_all(&root).expect("the scratch directory is created");
    shell(
        &root,
        "mkdir -p prebuild/workspace state drive box
        cd prebuild/workspace
        git init --quiet
        echo one > file
        git add file
        git -c user.name=box -c user.email=box@acme.test commit --quiet -m one
        git update-ref refs/remotes/origin/HEAD HEAD
        cd ../..
        truncate -s 64M drive.ext4
        mkfs.ext4 -q drive.ext4
        mount -o loop drive.ext4 drive
        mkdir drive/upper drive/work
        mount -t overlay overlay -o lowerdir=prebuild,upperdir=drive/upper,workdir=drive/work box
        touch -d yesterday box/workspace/file
        sync",
    );

    tumpel_guest::snapshot::work(
        &tumpel_guest::snapshot::Work {
            workspace: &root.join("box/workspace"),
            state: &root.join("state"),
            home: &root,
            state_paths: &[],
            environment: &[("PATH".to_string(), "/usr/sbin:/usr/bin:/sbin:/bin".to_string())],
            limit: std::time::Duration::from_mins(1),
        },
        &root.join("drive/snapshot/snapshot-1"),
    )
    .expect("the snapshot is written");
    std::fs::write(root.join("box/workspace/late"), "written after the snapshot").expect("a late write");
    std::fs::copy(root.join("drive.ext4"), root.join("live.ext4")).expect("the live drive is copied");
    let frozen = tumpel_guest::disk::freeze(&root.join("drive")).expect("the drive freezes");
    std::fs::copy(root.join("drive.ext4"), root.join("killed.ext4")).expect("the killed box leaves its drive");
    tumpel_guest::disk::thaw(&frozen).expect("the drive thaws");
    drop(frozen);
    assert_eq!(tumpel_supervisor::frozen(&root.join("live.ext4")), Ok(false));
    assert_eq!(tumpel_supervisor::frozen(&root.join("killed.ext4")), Ok(true));

    let status = shell(
        &root,
        "umount box drive
        mount -o loop killed.ext4 drive
        mount -t overlay overlay -o lowerdir=prebuild,upperdir=drive/upper,workdir=drive/work box
        test -s drive/upper/workspace/.git/index
        git -C box/workspace status --porcelain
        cat box/workspace/late
        umount box drive",
    );
    assert_eq!(status, "?? late\nwritten after the snapshot");
    std::fs::remove_dir_all(&root).expect("the scratch directory is removed");
}
