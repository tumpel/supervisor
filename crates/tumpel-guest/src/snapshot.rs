use std::ffi::OsStr;
use std::fs::File;
use std::io::Write;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use tempfile::NamedTempFile;
use tumpel_protocol::types::{GuestSnapshotFailureReason, PathText};

pub const STATE: &str = "var/lib/tumpel";
pub const WORK: &str = "work";
pub const HEAD: &str = "head";
pub const BUNDLE: &str = "commits.bundle";
pub const REFS: &str = "refs";
pub const STAGED: &str = "staged.patch";
pub const UNSTAGED: &str = "unstaged.patch";
pub const UNTRACKED: &str = "untracked";
pub const UNMERGED: &str = "unmerged";
pub const GIT_STATE: &str = "merge";
const MERGE_HEAD: &str = "MERGE_HEAD";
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
    pub limit: Duration,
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
    [stdin, stdout]: [Stdio; 2],
    (deadline, budget): (Instant, &str),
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
        .stdin(stdin)
        .stdout(stdout)
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| format!("starting {program} {shown}: {error}"))?;
    let output = crate::wait_within(child, deadline.saturating_duration_since(Instant::now()))
        .map_err(|error| format!("waiting for {program} {shown}: {error}"))?
        .ok_or_else(|| {
            format!(
                "{program} {shown} in {} did not finish before the capture's deadline ({budget}), so {program} was stopped",
                dir.display()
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
    let deadline = Instant::now() + work.limit;
    let dir = fresh(file)?;
    let unrestored = work.state.join(WORK).exists();
    let bundle = if unrestored {
        None
    } else {
        Some(
            NamedTempFile::new_in(&dir)
                .map_err(|error| unwritable(format!("creating a bundle in {}: {error}", dir.display())))?,
        )
    };
    let mut tar = tar::Builder::new(
        File::create(file).map_err(|error| unwritable(format!("creating {}: {error}", file.display())))?,
    );
    tar.follow_symlinks(false);
    if let Some(bundle) = &bundle {
        append_work(&mut tar, work, bundle, deadline)?;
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

pub fn unmerged_paths(entries: &[u8]) -> Vec<&OsStr> {
    let mut paths: Vec<&OsStr> = entries
        .split(|byte| *byte == 0)
        .filter_map(|entry| entry.splitn(2, |byte| *byte == b'\t').nth(1))
        .map(OsStr::from_bytes)
        .collect();
    paths.dedup();
    paths
}

fn merge_heads(workspace: &Path) -> Result<String, Failure> {
    let path = workspace.join(".git").join(MERGE_HEAD);
    match std::fs::read_to_string(&path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        read => read.map_err(|error| Failure {
            reason: GuestSnapshotFailureReason::WorkUnreadable,
            detail: format!("reading {}: {error}", path.display()),
        }),
    }
}

fn append_git_state(
    tar: &mut tar::Builder<File>,
    workspace: &Path,
    conflicted: &[&OsStr],
    root: &Path,
) -> Result<(), Failure> {
    use std::io::ErrorKind;
    let contents = conflicted
        .iter()
        .map(|path| (workspace.join(path), root.join(UNTRACKED).join(path)));
    let state = [MERGE_HEAD, "MERGE_MODE", "MERGE_MSG", "logs/refs/stash"]
        .map(|name| (workspace.join(".git").join(name), root.join(GIT_STATE).join(name)));
    for (source, name) in contents.chain(state) {
        match tar.append_path_with_name(source, name) {
            Err(error) if matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => {}
            appended => appended.map_err(|error| unwritable(format!("writing the Work tar: {error}")))?,
        }
    }
    Ok(())
}

fn append_work(
    tar: &mut tar::Builder<File>,
    work: &Work,
    bundle: &NamedTempFile,
    deadline: Instant,
) -> Result<(), Failure> {
    let git_with = |args: &[&OsStr], streams: [Stdio; 2]| {
        run(
            "git",
            &[&[OsStr::new("--no-replace-objects")][..], args].concat(),
            work.workspace,
            work.environment,
            streams,
            (deadline, "cloneSeconds of the harness"),
        )
        .map_err(|detail| Failure {
            reason: GuestSnapshotFailureReason::WorkUnreadable,
            detail,
        })
    };
    let git = |args: &[&OsStr]| git_with(args, [Stdio::null(), Stdio::piped()]);
    let commit = git(&words(&["rev-parse", "HEAD"]))?;
    let branch = git(&words(&["branch", "--show-current"]))?;
    let refs = git(&words(&[
        "for-each-ref",
        "--no-merged",
        DEFAULT_BRANCH,
        "--format=update %(refname) %(objectname)",
        "refs/heads",
        "refs/stash",
    ]))?;
    let stashes = git(&words(&["stash", "list", "--format=%H"]))?;
    let tips: String = String::from_utf8_lossy(&[refs.as_slice(), &stashes].concat())
        .lines()
        .filter_map(|line| line.rsplit(' ').next())
        .flat_map(|tip| [tip, "\n"])
        .collect();
    let range = format!("HEAD\n{tips}{}--not\n{DEFAULT_BRANCH}\n", merge_heads(work.workspace)?);
    let revisions: Vec<&OsStr> = range.lines().map(OsStr::new).collect();
    let listed = git(&[&words(&["rev-list", "--boundary"])[..], &revisions].concat())?;
    let (needed, ahead): (Vec<&[u8]>, Vec<&[u8]>) = listed
        .split_inclusive(|byte| *byte == b'\n')
        .partition(|line| line.starts_with(b"-"));
    let unmerged = git(&words(&["ls-files", "--unmerged", "-z"]))?;
    let conflicted = unmerged_paths(&unmerged);
    let options = ["diff", "--diff-filter=u", "--binary", "--no-color", "--no-ext-diff"];
    let diff = |side: &str| git(&words(&[&options[..], &[side]].concat()));
    let staged = diff("--cached")?;
    let unstaged = diff("-0")?;
    let untracked = git(&words(&["ls-files", "--others", "--exclude-standard", "-z"]))?;
    let mut head = [commit.trim_ascii(), branch.trim_ascii()].join(&b"\n"[..]);
    head.push(b'\n');
    let root = Path::new(STATE).join(WORK);
    let tar_failed = |error: std::io::Error| unwritable(format!("writing the Work tar: {error}"));
    for (name, bytes) in [
        (HEAD, &head),
        (REFS, &refs),
        (STAGED, &staged),
        (UNSTAGED, &unstaged),
        (UNMERGED, &unmerged),
    ] {
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o644);
        tar.append_data(&mut header, root.join(name), bytes.as_slice())
            .map_err(tar_failed)?;
    }
    if !ahead.is_empty() {
        let own = ["rev-list", "--objects", "--quiet", "--exclude-promisor-objects"];
        git(&[&words(&own)[..], &revisions].concat())?;
        let format = git(&words(&["rev-parse", "--show-object-format"]))?;
        let header = [
            &b"# v3 git bundle\n@object-format="[..],
            format.as_slice(),
            b"@filter=blob:none\n",
            &needed.concat(),
            commit.trim_ascii(),
            b" HEAD\n\n",
        ]
        .concat();
        let bundle_failed = |error: std::io::Error| unwritable(format!("writing {}: {error}", bundle.path().display()));
        bundle.as_file().write_all(&header).map_err(bundle_failed)?;
        let (packed, mut packed_writer) = std::io::pipe().map_err(bundle_failed)?;
        packed_writer.write_all(range.as_bytes()).map_err(bundle_failed)?;
        drop(packed_writer);
        let pack = bundle.as_file().try_clone().map_err(bundle_failed)?;
        git_with(
            &words(&[
                "pack-objects",
                "--quiet",
                "--revs",
                "--stdout",
                "--delta-base-offset",
                "--missing=allow-any",
            ]),
            [packed.into(), pack.into()],
        )?;
        tar.append_path_with_name(bundle.path(), root.join(BUNDLE))
            .map_err(tar_failed)?;
    }
    for path in untracked.split(|byte| *byte == 0).filter(|path| !path.is_empty()) {
        let path = OsStr::from_bytes(path);
        tar.append_path_with_name(work.workspace.join(path), root.join(UNTRACKED).join(path))
            .map_err(tar_failed)?;
    }
    append_git_state(tar, work.workspace, &conflicted, &root)
}

pub fn layer(upper: &Path, file: &Path, environment: &[(String, String)], limit: Duration) -> Result<Written, Failure> {
    let deadline = Instant::now() + limit;
    let dir = fresh(file)?;
    run(
        "mksquashfs",
        &[
            upper.as_os_str(),
            file.as_os_str(),
            OsStr::new("-comp"),
            OsStr::new("zstd"),
            OsStr::new("-Xcompression-level"),
            OsStr::new("1"),
            OsStr::new("-xattrs"),
            OsStr::new("-noappend"),
            OsStr::new("-quiet"),
            OsStr::new("-no-progress"),
        ],
        &dir,
        environment,
        [Stdio::null(), Stdio::piped()],
        (deadline, "turnSeconds of the prebuild's turn"),
    )
    .map_err(|detail| Failure {
        reason: GuestSnapshotFailureReason::UpperDirectoryUnreadable,
        detail,
    })?;
    let written = File::open(file).map_err(|error| unwritable(format!("opening {}: {error}", file.display())))?;
    synced(&written, file, &dir)
}

#[cfg(test)]
mod tests;
