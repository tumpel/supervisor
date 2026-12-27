use std::ffi::OsStr;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Command, Stdio};
use std::time::Duration;

use tumpel_protocol::types::{RepositoryCloneFailureCause, Sha256Digest};

use crate::harness::STDERR_TAIL;
use crate::memory::Confinement;

pub const TOKEN: &str = "GITHUB_TOKEN";
pub const GITHUB_URL: &str = "TUMPEL_GITHUB_URL";
pub const GH_WRAPPER: &str = include_str!("repository/gh.sh");
const OWNER_HELPER: &str = include_str!("repository/owner-helper.sh");
const HELPER_KEY: &str = "credential.https://github.com.helper";
const HELPER: &str =
    "!f() { test \"$1\" = get && printf 'username=x-access-token\\npassword=%s\\n' \"$GITHUB_TOKEN\"; }; f";
const PRE_PUSH: &str = include_str!("repository/pre-push.sh");
const ASKED: &str = "TUMPEL_CLONE_CREDENTIAL_LOG";
const RECORDER: &str = "credential.helper=!f() { printf '%s\\n' \"$1\" >> \"$TUMPEL_CLONE_CREDENTIAL_LOG\"; }; f";
const BLOB_FILTER: &str = "--filter=blob:none";
const PREBUILT: &str = ".git/tumpel-prebuilt";
const PREBUILD_INPUT: &str = ".git/tumpel-prebuild-input";
const CHECKOUT_DIGEST: &str = ".git/tumpel-prebuild-digest";
const PREBUILD_NOTICE: &str = ".git/tumpel-prebuild-notice";
const SET_ASIDE: &str = ".git/tumpel-setup";

#[derive(Debug)]
pub struct CloneFailure {
    pub cause: RepositoryCloneFailureCause,
    pub detail: String,
}

fn failure(cause: RepositoryCloneFailureCause, detail: String) -> CloneFailure {
    CloneFailure { cause, detail }
}

fn remove_file(path: &Path) -> Result<(), String> {
    match std::fs::remove_file(path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(format!("removing {}: {error}", path.display()))
        }
        _ => Ok(()),
    }
}

fn refused(log: &str) -> bool {
    let operations: Vec<&str> = log.lines().collect();
    operations.contains(&"get") && !operations.contains(&"store")
}

pub fn git_environment(
    author_name: &str,
    author_email: &str,
    token: Option<&str>,
    by_account: bool,
) -> Vec<(String, String)> {
    let mut environment: Vec<(String, String)> = [
        ("GIT_TERMINAL_PROMPT", "0"),
        ("GIT_AUTHOR_NAME", author_name),
        ("GIT_AUTHOR_EMAIL", author_email),
        ("GIT_COMMITTER_NAME", author_name),
        ("GIT_COMMITTER_EMAIL", author_email),
    ]
    .into_iter()
    .map(|(name, value)| (name.to_string(), value.to_string()))
    .collect();
    if let Some(token) = token {
        if by_account {
            environment.extend(
                [
                    ("GH_TOKEN", token),
                    ("GIT_CONFIG_COUNT", "2"),
                    ("GIT_CONFIG_KEY_0", HELPER_KEY),
                    ("GIT_CONFIG_VALUE_0", OWNER_HELPER.trim_end()),
                    ("GIT_CONFIG_KEY_1", "credential.https://github.com.useHttpPath"),
                    ("GIT_CONFIG_VALUE_1", "true"),
                ]
                .into_iter()
                .map(|(name, value)| (name.to_string(), value.to_string())),
            );
            return environment;
        }
        environment.extend(
            [
                ("GH_TOKEN", token),
                ("GIT_CONFIG_COUNT", "1"),
                ("GIT_CONFIG_KEY_0", HELPER_KEY),
                ("GIT_CONFIG_VALUE_0", HELPER),
            ]
            .into_iter()
            .map(|(name, value)| (name.to_string(), value.to_string())),
        );
    }
    environment
}

fn guard_pushes(dir: &Path) -> Result<(), CloneFailure> {
    let hooks = dir.join(".git/hooks");
    let hook = hooks.join("pre-push");
    let other = |detail: String| failure(RepositoryCloneFailureCause::Other, detail);
    std::fs::create_dir_all(&hooks).map_err(|error| other(format!("creating {}: {error}", hooks.display())))?;
    std::fs::write(&hook, PRE_PUSH).map_err(|error| other(format!("writing {}: {error}", hook.display())))?;
    std::fs::set_permissions(&hook, std::fs::Permissions::from_mode(0o755))
        .map_err(|error| other(format!("making {} executable: {error}", hook.display())))
}

pub fn prepare(
    dir: &Path,
    repository: &str,
    environment: &[(String, String)],
    confinement: &Confinement,
    limit: Duration,
    prebuild_commit: Option<&str>,
) -> Result<(), CloneFailure> {
    if !dir.join(".git").exists() {
        clone(dir, repository, environment, confinement, limit)?;
    }
    let index = dir.join(".git/index");
    if index.metadata().is_ok_and(|index| index.len() == 0) {
        eprintln!("tumpel-guest: {} is empty; rebuilding it from HEAD", index.display());
        git(dir, &["read-tree", "HEAD"], environment, confinement, limit)?;
    }
    let marker = dir.join(PREBUILT);
    if let Some(commit) = prebuild_commit {
        git(
            dir,
            &["reset", "--quiet", "--hard", commit],
            environment,
            confinement,
            limit,
        )?;
        std::fs::write(&marker, commit).map_err(|error| {
            failure(
                RepositoryCloneFailureCause::Other,
                format!("writing {}: {error}", marker.display()),
            )
        })?;
    } else if marker.exists() {
        git(dir, &["pull", "--quiet", "--ff-only"], environment, confinement, limit)?;
    }
    guard_pushes(dir)
}

pub fn prebuilt(dir: &Path) -> bool {
    dir.join(PREBUILT).exists() || dir.join(PREBUILD_INPUT).exists()
}

pub fn begin_start(dir: &Path) -> Result<(), CloneFailure> {
    discard_prebuild_notice(dir).map_err(|detail| failure(RepositoryCloneFailureCause::Other, detail))
}

pub fn finish_start(dir: &Path) -> Result<Option<Sha256Digest>, CloneFailure> {
    let other = |detail: String| failure(RepositoryCloneFailureCause::Other, detail);
    let digest = checkout_digest(&dir.join(CHECKOUT_DIGEST)).map_err(other)?;
    remove_file(&dir.join(PREBUILT)).map_err(other)?;
    Ok(digest)
}

pub fn prebuild_notice(dir: &Path) -> Result<Option<String>, CloneFailure> {
    let path = dir.join(PREBUILD_NOTICE);
    match std::fs::read_to_string(&path) {
        Ok(notice) => Ok(Some(notice.trim().to_string())),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(failure(
            RepositoryCloneFailureCause::Other,
            format!("reading {}: {error}", path.display()),
        )),
    }
}

fn discard_prebuild_notice(dir: &Path) -> Result<(), String> {
    remove_file(&dir.join(PREBUILD_NOTICE))
}

pub fn prebuild_notice_delivered(dir: &Path) {
    if let Err(error) = discard_prebuild_notice(dir) {
        eprintln!("tumpel-guest: {error}; the turn goes on and the next prompt repeats the notice");
    }
}

fn checkout_digest(path: &Path) -> Result<Option<Sha256Digest>, String> {
    let text = match std::fs::read_to_string(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        read => read.map_err(|error| format!("reading {}: {error}", path.display()))?,
    };
    let digest = text.trim().parse().map_err(|error| {
        format!(
            "{} holds no checkout digest ({error}); /opt/tumpel/prebuild.mjs start writes 64 lower-case hex characters there",
            path.display()
        )
    })?;
    remove_file(path)?;
    Ok(Some(digest))
}

pub fn restore(
    dir: &Path,
    work: &Path,
    environment: &[(String, String)],
    confinement: &Confinement,
    limit: Duration,
) -> Result<(), String> {
    use tumpel_guest::snapshot::{BRANCHES, BUNDLE, HEAD, STAGED};
    let head = match std::fs::read_to_string(work.join(HEAD)) {
        Ok(head) => head,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("reading {}: {error}", work.join(HEAD).display())),
    };
    let mut lines = head.lines();
    let (Some(commit), branch) = (lines.next(), lines.next().unwrap_or_default()) else {
        return Err(format!("{} names no commit", work.join(HEAD).display()));
    };
    let git = |args: &[&str]| git(dir, args, environment, confinement, limit).map_err(|failure| failure.detail);
    let bundle = work.join(BUNDLE);
    if bundle.exists() {
        let bundle = bundle.display().to_string();
        git(&["bundle", "unbundle", bundle.as_str()])?;
    }
    let output = |args: &[&OsStr], input: Option<&Path>| {
        let task = Task {
            fix: GIT_FIX,
            input,
            capture: true,
        };
        run(dir, "git", args, &task, environment, confinement, limit).map_err(|failure| failure.detail)
    };
    let branches = work.join(BRANCHES);
    if branches.exists() {
        output(&["update-ref", "--stdin"].map(OsStr::new), Some(&branches))?;
    }
    let at: &[&str] = if branch.is_empty() {
        &["checkout", "--quiet", "--force", "--detach", commit]
    } else {
        &["checkout", "--quiet", "--force", "-B", branch, commit]
    };
    git(at)?;
    git(&["reset", "--quiet", "--hard"])?;
    let staged = work.join(STAGED);
    let size = std::fs::metadata(&staged).map_err(|error| format!("reading {}: {error}", staged.display()))?;
    let numstat = if size.len() == 0 {
        Vec::new()
    } else {
        let numstat = ["apply", "--numstat", "-z"].map(OsStr::new);
        output(&[&numstat[..], &[staged.as_os_str()]].concat(), None)?
    };
    let paths = numstat_paths(&numstat)?;
    let collisions = if paths.is_empty() {
        Vec::new()
    } else {
        let listed = ["--literal-pathspecs", "ls-files", "-z", "--others", "--"].map(OsStr::new);
        output(&[&listed[..], &paths].concat(), None)?
    };
    let collisions: Vec<&OsStr> = collisions
        .split(|byte| *byte == 0)
        .filter(|path| !path.is_empty())
        .map(OsStr::from_bytes)
        .collect();
    let aside = dir.join(SET_ASIDE);
    move_paths(dir, &aside, &collisions)?;
    if let Err(error) = apply_work(dir, work, &git, &output) {
        git(&["reset", "--quiet"])
            .and_then(|()| move_paths(&aside, dir, &collisions))
            .map_err(|undo| format!("{error}; putting the setup files back: {undo}"))?;
        return Err(error);
    }
    match std::fs::remove_dir_all(&aside) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            return Err(format!("removing {}: {error}", aside.display()))
        }
        _ => {}
    }
    let done = work.with_extension("restored");
    match std::fs::remove_dir_all(&done) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            return Err(format!("removing {}: {error}", done.display()))
        }
        _ => {}
    }
    std::fs::rename(work, &done)
        .map_err(|error| format!("moving {} to {}: {error}", work.display(), done.display()))?;
    std::fs::remove_dir_all(&done).map_err(|error| format!("removing {}: {error}", done.display()))
}

type Output<'a> = &'a dyn Fn(&[&OsStr], Option<&Path>) -> Result<Vec<u8>, String>;

fn apply_work(
    dir: &Path,
    work: &Path,
    git: &dyn Fn(&[&str]) -> Result<(), String>,
    output: Output,
) -> Result<(), String> {
    use tumpel_guest::snapshot::{MERGE, STAGED, UNSTAGED, UNTRACKED};
    for (patch, index) in [(STAGED, true), (UNSTAGED, false)] {
        let patch = work.join(patch);
        let size = std::fs::metadata(&patch).map_err(|error| format!("reading {}: {error}", patch.display()))?;
        if size.len() == 0 {
            continue;
        }
        let patch = patch.display().to_string();
        if index {
            git(&["apply", "--index", patch.as_str()])?;
        } else {
            git(&["apply", patch.as_str()])?;
        }
    }
    unmerge(work, output)?;
    copy_tree(&work.join(UNTRACKED), dir)?;
    copy_tree(&work.join(MERGE), &dir.join(".git"))
}

fn unmerge(work: &Path, output: Output) -> Result<(), String> {
    use tumpel_guest::snapshot::{unmerged_paths, UNMERGED};
    let stages = work.join(UNMERGED);
    let entries = match std::fs::read(&stages) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        read => read.map_err(|error| format!("reading {}: {error}", stages.display()))?,
    };
    let paths = unmerged_paths(&entries);
    if paths.is_empty() {
        return Ok(());
    }
    let remove = ["--literal-pathspecs", "rm", "--force", "--ignore-unmatch", "--"].map(OsStr::new);
    output(&[&remove[..], &paths].concat(), None)?;
    output(&["update-index", "-z", "--index-info"].map(OsStr::new), Some(&stages)).map(drop)
}

fn numstat_paths(numstat: &[u8]) -> Result<Vec<&OsStr>, String> {
    let mut fields = numstat.split(|byte| *byte == 0);
    let mut paths = Vec::new();
    while let Some(field) = fields.next() {
        if field.is_empty() {
            continue;
        }
        let mut parts = field.splitn(3, |byte| *byte == b'\t');
        let (Some(_), Some(_), Some(path)) = (parts.next(), parts.next(), parts.next()) else {
            return Err(format!(
                "git apply --numstat printed {:?}, which is not added, deleted and path separated by tabs",
                String::from_utf8_lossy(field)
            ));
        };
        if !path.is_empty() {
            paths.push(OsStr::from_bytes(path));
            continue;
        }
        let (Some(source), Some(target)) = (fields.next(), fields.next()) else {
            return Err("git apply --numstat printed a rename without its source and destination".to_string());
        };
        paths.extend([source, target].map(OsStr::from_bytes));
    }
    Ok(paths)
}

fn move_paths(from: &Path, to: &Path, paths: &[&OsStr]) -> Result<(), String> {
    for path in paths {
        let (source, target) = (from.join(path), to.join(path));
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent).map_err(|error| format!("creating {}: {error}", parent.display()))?;
        }
        std::fs::rename(&source, &target)
            .map_err(|error| format!("moving {} to {}: {error}", source.display(), target.display()))?;
    }
    Ok(())
}

fn copy_tree(from: &Path, to: &Path) -> Result<(), String> {
    let entries = match std::fs::read_dir(from) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("reading {}: {error}", from.display())),
    };
    for entry in entries {
        let entry = entry.map_err(|error| format!("reading {}: {error}", from.display()))?;
        let source = entry.path();
        let target = to.join(entry.file_name());
        let kind = entry
            .file_type()
            .map_err(|error| format!("reading {}: {error}", source.display()))?;
        if kind.is_dir() {
            std::fs::create_dir_all(&target).map_err(|error| format!("creating {}: {error}", target.display()))?;
            copy_tree(&source, &target)?;
            continue;
        }
        let copied = if kind.is_symlink() {
            remove_file(&target)?;
            std::fs::read_link(&source).and_then(|link| std::os::unix::fs::symlink(link, &target))
        } else {
            std::fs::copy(&source, &target).map(drop)
        };
        copied.map_err(|error| format!("copying {} to {}: {error}", source.display(), target.display()))?;
    }
    Ok(())
}

struct Task<'a> {
    fix: &'a str,
    input: Option<&'a Path>,
    capture: bool,
}

const GIT_FIX: &str = "check that the guest image has git on its PATH and that the repository host answers from the box within cloneSeconds of the harness";

fn git(
    dir: &Path,
    args: &[&str],
    environment: &[(String, String)],
    confinement: &Confinement,
    limit: Duration,
) -> Result<(), CloneFailure> {
    let task = Task {
        fix: GIT_FIX,
        input: None,
        capture: false,
    };
    run(dir, "git", args, &task, environment, confinement, limit).map(drop)
}

pub fn git_output(
    dir: &Path,
    args: &[&str],
    environment: &[(String, String)],
    confinement: &Confinement,
    limit: Duration,
) -> Result<String, CloneFailure> {
    let task = Task {
        fix: GIT_FIX,
        input: None,
        capture: true,
    };
    let stdout = run(dir, "git", args, &task, environment, confinement, limit)?;
    String::from_utf8(stdout).map_err(|error| {
        failure(
            RepositoryCloneFailureCause::Other,
            format!("git {} printed invalid UTF-8: {error}", args.join(" ")),
        )
    })
}

fn run<S: AsRef<OsStr>>(
    dir: &Path,
    program: &str,
    args: &[S],
    task: &Task,
    environment: &[(String, String)],
    confinement: &Confinement,
    limit: Duration,
) -> Result<Vec<u8>, CloneFailure> {
    use RepositoryCloneFailureCause::{Other, TimedOut};
    let fix = task.fix;
    let shown = args
        .iter()
        .map(|arg| arg.as_ref().to_string_lossy())
        .collect::<Vec<_>>()
        .join(" ");
    let input = task.input.map_or(Ok(Stdio::null()), |path| {
        std::fs::File::open(path)
            .map(Stdio::from)
            .map_err(|error| failure(Other, format!("reading {}: {error}", path.display())))
    })?;
    let mut command = Command::new(program);
    confinement.apply(&mut command);
    let child = command
        .args(args)
        .current_dir(dir)
        .env_clear()
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .process_group(0)
        .stdin(input)
        .stdout(if task.capture { Stdio::piped() } else { Stdio::null() })
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| failure(Other, format!("starting {program} {shown}: {error}; {fix}")))?;
    let waited = tumpel_guest::wait_within(child, limit)
        .map_err(|error| failure(Other, format!("waiting for {program} {shown}: {error}")))?;
    let Some(output) = waited else {
        return Err(failure(
            TimedOut,
            format!(
                "{program} {shown} in {} did not finish within {} s, so {program} was stopped; {fix}",
                dir.display(),
                limit.as_secs()
            ),
        ));
    };
    if output.status.success() {
        return Ok(output.stdout);
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    Err(failure(
        Other,
        format!(
            "{program} {shown} in {} failed ({}); {program} reported: {}",
            dir.display(),
            output.status,
            tumpel_guest::tail(stderr.trim(), STDERR_TAIL)
        ),
    ))
}

fn clone(
    dir: &Path,
    repository: &str,
    environment: &[(String, String)],
    confinement: &Confinement,
    limit: Duration,
) -> Result<(), CloneFailure> {
    use RepositoryCloneFailureCause::{DirectoryNotEmpty, Other, Refused, TimedOut};
    match std::fs::read_dir(dir).map(|mut entries| entries.next().is_none()) {
        Ok(true) => {}
        Ok(false) => {
            return Err(failure(
                DirectoryNotEmpty,
                format!(
                    "the harness working directory {} holds files but no repository; rebuild the image so the directory starts empty",
                    dir.display()
                ),
            ))
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(failure(Other, format!("reading {}: {error}", dir.display()))),
    }
    let other = |detail: String| failure(Other, detail);
    let log = dir.with_file_name(format!(
        ".{}.clone-credentials",
        dir.file_name()
            .map_or_else(|| "workspace".into(), |name| name.to_string_lossy())
    ));
    remove_file(&log).map_err(other)?;
    let mut command = Command::new("git");
    confinement.apply(&mut command);
    let child = command
        .args(["-c", RECORDER, "clone", "--quiet", BLOB_FILTER, "--", repository])
        .arg(dir)
        .env_clear()
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .env(ASKED, &log)
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|error| {
            other(format!(
                "starting git to clone {repository}: {error}; the guest image needs git on its PATH"
            ))
        })?;
    let waited = tumpel_guest::wait_within(child, limit);
    let asked = match std::fs::read_to_string(&log) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(error) => return Err(other(format!("reading {}: {error}", log.display()))),
    };
    remove_file(&log).map_err(other)?;
    let waited = waited.map_err(|error| other(format!("waiting for git to clone {repository}: {error}")))?;
    let Some(output) = waited else {
        match std::fs::remove_dir_all(dir) {
            Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                return Err(other(format!(
                    "removing the stopped clone at {}: {error}",
                    dir.display()
                )))
            }
            _ => {}
        }
        return Err(failure(
            TimedOut,
            format!(
                "cloning {repository} did not finish within {} s (cloneSeconds of the harness), so git was stopped; check that the repository host answers from the box",
                limit.as_secs()
            ),
        ));
    };
    if output.status.success() {
        return Ok(());
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let reported = tumpel_guest::tail(stderr.trim(), STDERR_TAIL);
    let token = if environment.iter().any(|(name, _)| name == TOKEN) {
        "with"
    } else {
        "without"
    };
    let cause = if refused(&asked) { Refused } else { Other };
    Err(failure(
        cause,
        format!(
            "cloning {repository} {token} {TOKEN} failed ({}); git reported: {reported}",
            output.status
        ),
    ))
}

#[cfg(test)]
mod tests;
