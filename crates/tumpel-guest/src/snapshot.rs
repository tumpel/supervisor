use std::ffi::OsStr;
use std::fs::File;
use std::os::fd::{AsRawFd, BorrowedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use tumpel_protocol::types::{GuestSnapshotFailureReason, PathText};

pub const STATE: &str = "var/lib/tumpel";
pub const WORK: &str = "work";
pub const HEAD: &str = "head";
pub const BUNDLE: &str = "commits.bundle";
pub const STAGED: &str = "staged.patch";
pub const UNSTAGED: &str = "unstaged.patch";
pub const UNTRACKED: &str = "untracked";
const HOME: &str = "root";
const DEFAULT_BRANCH: &str = "origin/HEAD";

#[derive(Debug)]
pub struct Written {
    pub size_bytes: u64,
    pub digest: String,
}

#[derive(Debug)]
pub struct Failure {
    pub reason: GuestSnapshotFailureReason,
    pub detail: String,
}

pub struct Work<'a> {
    pub workspace: &'a Path,
    pub state: &'a Path,
    pub home: &'a Path,
    pub state_paths: &'a [PathText],
    pub environment: &'a [(String, String)],
    pub bound: Bound<'a>,
}

pub struct Bound<'a> {
    pub ends: Instant,
    pub budget: &'static str,
    pub host: BorrowedFd<'a>,
    pub now: &'a dyn Fn() -> Instant,
}

impl Bound<'_> {
    fn remaining(&self) -> Duration {
        if self.host_gone() {
            return Duration::ZERO;
        }
        self.ends.saturating_duration_since((self.now)())
    }

    fn host_gone(&self) -> bool {
        let mut poll = libc::pollfd {
            fd: self.host.as_raw_fd(),
            events: libc::POLLRDHUP,
            revents: 0,
        };
        unsafe { libc::poll(&raw mut poll, 1, 0) > 0 }
    }
}

fn unwritable(detail: String) -> Failure {
    Failure {
        reason: GuestSnapshotFailureReason::SnapshotUnwritable,
        detail,
    }
}

fn run(
    program: &str,
    args: &[&OsStr],
    dir: &Path,
    environment: &[(String, String)],
    bound: &Bound,
) -> Result<Vec<u8>, String> {
    let shown = args
        .iter()
        .map(|arg| arg.to_string_lossy())
        .collect::<Vec<_>>()
        .join(" ");
    let child = Command::new(program)
        .args(args)
        .current_dir(dir)
        .env_clear()
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("starting {program} {shown}: {error}"))?;
    let output = crate::wait_while(child, || bound.remaining())
        .map_err(|error| format!("waiting for {program} {shown}: {error}"))?
        .ok_or_else(|| {
            format!(
                "{program} {shown} in {} did not finish before the capture's deadline ({}), so {program} was stopped",
                dir.display(),
                bound.budget
            )
        })?;
    if output.status.success() {
        return Ok(output.stdout);
    }
    Err(format!(
        "{program} {shown} in {} failed ({}): {}",
        dir.display(),
        output.status,
        crate::tail(String::from_utf8_lossy(&output.stderr).trim(), 8192)
    ))
}

fn fresh(file: &Path) -> Result<PathBuf, Failure> {
    let dir = file
        .parent()
        .ok_or_else(|| unwritable(format!("{} has no parent directory", file.display())))?;
    match std::fs::remove_dir_all(dir) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            return Err(unwritable(format!("clearing {}: {error}", dir.display())))
        }
        _ => {}
    }
    std::fs::create_dir_all(dir).map_err(|error| unwritable(format!("creating {}: {error}", dir.display())))?;
    Ok(dir.to_path_buf())
}

fn synced(file: &File, path: &Path, dir: &Path) -> Result<Written, Failure> {
    file.sync_all()
        .map_err(|error| unwritable(format!("syncing {}: {error}", path.display())))?;
    File::open(dir)
        .and_then(|dir| dir.sync_all())
        .map_err(|error| unwritable(format!("syncing {}: {error}", dir.display())))?;
    let size_bytes = file
        .metadata()
        .map_err(|error| unwritable(format!("reading {}: {error}", path.display())))?
        .len();
    Ok(Written {
        size_bytes,
        digest: crate::sha256_file(path).map_err(unwritable)?,
    })
}

pub fn work(work: &Work, file: &Path) -> Result<Written, Failure> {
    let dir = fresh(file)?;
    let unrestored = work.state.join(WORK).exists();
    let bundle = if unrestored {
        None
    } else {
        Some(
            tempfile::NamedTempFile::new_in(&dir)
                .map_err(|error| unwritable(format!("creating a bundle in {}: {error}", dir.display())))?,
        )
    };
    let mut tar = tar::Builder::new(
        File::create(file).map_err(|error| unwritable(format!("creating {}: {error}", file.display())))?,
    );
    tar.follow_symlinks(false);
    if let Some(bundle) = &bundle {
        append_work(&mut tar, work, bundle.path())?;
    }
    let tar_failed = |error: std::io::Error| unwritable(format!("writing {}: {error}", file.display()));
    tar.append_dir_all(STATE, work.state).map_err(tar_failed)?;
    for state_path in work.state_paths {
        let source = work.home.join(state_path.as_str());
        let name = Path::new(HOME).join(state_path.as_str());
        match std::fs::symlink_metadata(&source) {
            Ok(metadata) if metadata.is_dir() => tar.append_dir_all(name, &source).map_err(tar_failed)?,
            Ok(_) => tar.append_path_with_name(&source, name).map_err(tar_failed)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(unwritable(format!("reading {}: {error}", source.display()))),
        }
    }
    let written = tar.into_inner().map_err(tar_failed)?;
    synced(&written, file, &dir)
}

fn words<'a>(text: &[&'a str]) -> Vec<&'a OsStr> {
    text.iter().map(|word| OsStr::new(*word)).collect()
}

fn append_work(tar: &mut tar::Builder<File>, work: &Work, bundle: &Path) -> Result<(), Failure> {
    let git = |args: &[&OsStr]| {
        run("git", args, work.workspace, work.environment, &work.bound).map_err(|detail| Failure {
            reason: GuestSnapshotFailureReason::WorkUnreadable,
            detail,
        })
    };
    let commit = git(&words(&["rev-parse", "HEAD"]))?;
    let branch = git(&words(&["branch", "--show-current"]))?;
    let ahead = git(&words(&["rev-list", "--count", "HEAD", "--not", DEFAULT_BRANCH]))?;
    let staged = git(&words(&["diff", "--cached", "--binary", "--no-color", "--no-ext-diff"]))?;
    let unstaged = git(&words(&["diff", "--binary", "--no-color", "--no-ext-diff"]))?;
    let untracked = git(&words(&["ls-files", "--others", "--exclude-standard", "-z"]))?;
    let mut head = [commit.trim_ascii(), branch.trim_ascii()].join(&b"\n"[..]);
    head.push(b'\n');
    let root = Path::new(STATE).join(WORK);
    let tar_failed = |error: std::io::Error| unwritable(format!("writing the Work tar: {error}"));
    for (name, bytes) in [(HEAD, &head), (STAGED, &staged), (UNSTAGED, &unstaged)] {
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        tar.append_data(&mut header, root.join(name), bytes.as_slice())
            .map_err(tar_failed)?;
    }
    if ahead.trim_ascii() != b"0" {
        git(&[
            OsStr::new("bundle"),
            OsStr::new("create"),
            bundle.as_os_str(),
            OsStr::new("HEAD"),
            OsStr::new("--not"),
            OsStr::new(DEFAULT_BRANCH),
        ])?;
        tar.append_path_with_name(bundle, root.join(BUNDLE))
            .map_err(tar_failed)?;
    }
    for path in untracked.split(|byte| *byte == 0).filter(|path| !path.is_empty()) {
        let path = OsStr::from_bytes(path);
        tar.append_path_with_name(work.workspace.join(path), root.join(UNTRACKED).join(path))
            .map_err(tar_failed)?;
    }
    Ok(())
}

pub fn layer(upper: &Path, file: &Path, environment: &[(String, String)], bound: &Bound) -> Result<Written, Failure> {
    let dir = fresh(file)?;
    run(
        "mksquashfs",
        &[
            upper.as_os_str(),
            file.as_os_str(),
            OsStr::new("-comp"),
            OsStr::new("zstd"),
            OsStr::new("-xattrs"),
            OsStr::new("-noappend"),
            OsStr::new("-quiet"),
            OsStr::new("-no-progress"),
        ],
        &dir,
        environment,
        bound,
    )
    .map_err(|detail| Failure {
        reason: GuestSnapshotFailureReason::UpperDirectoryUnreadable,
        detail,
    })?;
    let written = File::open(file).map_err(|error| unwritable(format!("opening {}: {error}", file.display())))?;
    let written = synced(&written, file, &dir)?;
    if bound.remaining().is_zero() {
        return Err(unwritable(format!(
            "syncing and hashing {} did not finish before the capture's deadline ({})",
            file.display(),
            bound.budget
        )));
    }
    Ok(written)
}

#[cfg(test)]
mod tests;
