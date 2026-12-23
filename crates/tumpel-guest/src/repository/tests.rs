use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use tumpel_protocol::types::{RepositoryCloneFailureCause, Sha256Digest};

use super::{git_environment, CloneFailure, GH_WRAPPER};
use crate::memory::Confinement;

const LIMIT: Duration = Duration::from_mins(1);

fn prepare(
    dir: &Path,
    repository: &str,
    environment: &[(String, String)],
    limit: Duration,
) -> Result<Option<Sha256Digest>, CloneFailure> {
    prepare_at(
        dir,
        repository,
        environment,
        limit,
        None,
        Path::new("/nonexistent/prebuild.mjs"),
    )
}

fn prepare_at(
    dir: &Path,
    repository: &str,
    environment: &[(String, String)],
    limit: Duration,
    prebuild_commit: Option<&str>,
    start: &Path,
) -> Result<Option<Sha256Digest>, CloneFailure> {
    let confinement = Confinement::Score {
        score: c"/proc/self/oom_score_adj".to_owned(),
    };
    super::prepare(dir, repository, environment, &confinement, limit, prebuild_commit)?;
    if prebuild_commit.is_some() || !super::prebuilt(dir) {
        return Ok(None);
    }
    let started = Command::new(start)
        .arg("start")
        .current_dir(dir)
        .env_clear()
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .status()
        .expect("the start runs");
    assert!(started.success(), "{started}");
    super::finish_start(dir)
}

fn scratch(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/guest-tests")
        .join(name);
    match std::fs::remove_dir_all(&dir) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => panic!("clearing {}: {error}", dir.display()),
        _ => {}
    }
    std::fs::create_dir_all(&dir).expect("the scratch directory is created");
    dir
}

fn box_environment(home: &Path, token: Option<&str>) -> Vec<(String, String)> {
    let mut environment = vec![
        ("PATH".to_string(), "/usr/local/bin:/usr/bin:/bin".to_string()),
        ("HOME".to_string(), home.display().to_string()),
        ("GIT_CONFIG_NOSYSTEM".to_string(), "1".to_string()),
    ];
    if let Some(token) = token {
        environment.push(("GITHUB_TOKEN".to_string(), token.to_string()));
    }
    environment.extend(git_environment(
        "Ticket Worker",
        "ticket-worker@acme.test",
        token,
        false,
    ));
    environment
}

fn git(dir: &Path, environment: &[(String, String)], args: &[&str]) -> Output {
    let output = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env_clear()
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .output()
        .expect("git runs");
    assert!(
        output.status.success(),
        "git {args:?} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    output
}

fn text(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

fn public_repository(root: &Path, environment: &[(String, String)]) -> PathBuf {
    let source = root.join("source");
    std::fs::create_dir_all(&source).expect("the source directory is created");
    git(&source, environment, &["init", "--quiet", "--initial-branch=trunk"]);
    std::fs::write(source.join("README.md"), "hello\n").expect("a file is written");
    git(&source, environment, &["add", "README.md"]);
    git(&source, environment, &["commit", "--quiet", "-m", "chore: start"]);
    git(&source, environment, &["switch", "--quiet", "-c", "feature"]);
    source
}

#[test]
fn a_public_repository_clones_at_its_default_branch_and_commits_carry_the_persona_identity() {
    let root = scratch("public");
    let environment = box_environment(&root, None);
    let source = public_repository(&root, &environment);
    git(&source, &environment, &["switch", "--quiet", "trunk"]);
    let work = root.join("workspace");
    let url = source.display().to_string();
    prepare(&work, &url, &environment, LIMIT).expect("the public repository clones without a token");
    assert_eq!(text(&git(&work, &environment, &["branch", "--show-current"])), "trunk");
    std::fs::write(work.join("CHANGE.md"), "change\n").expect("a file is written");
    git(&work, &environment, &["add", "CHANGE.md"]);
    git(&work, &environment, &["commit", "--quiet", "-m", "feat: change"]);
    assert_eq!(
        text(&git(
            &work,
            &environment,
            &["log", "-1", "--format=%an <%ae>|%cn <%ce>"]
        )),
        "Ticket Worker <ticket-worker@acme.test>|Ticket Worker <ticket-worker@acme.test>"
    );
}

fn asking_for_credentials() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a local port is bound");
    let port = listener.local_addr().expect("the port is known").port();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut reader = BufReader::new(stream.try_clone().expect("the stream is cloned"));
            let mut line = String::new();
            while reader.read_line(&mut line).is_ok_and(|read| read > 0) && line != "\r\n" {
                line.clear();
            }
            let _ = stream.write_all(
                b"HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Basic realm=\"acme\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            );
        }
    });
    port
}

#[test]
fn a_clone_the_host_refuses_without_a_token_fails_refused() {
    let root = scratch("private-without-token");
    let url = format!("http://127.0.0.1:{}/acme/app.git", asking_for_credentials());
    let error =
        prepare(&root.join("workspace"), &url, &box_environment(&root, None), LIMIT).expect_err("the clone is refused");
    assert_eq!(error.cause, RepositoryCloneFailureCause::Refused, "{}", error.detail);
    assert!(error.detail.contains("without GITHUB_TOKEN failed"), "{}", error.detail);
    assert!(!root.join(".workspace.clone-credentials").exists());
}

#[test]
fn a_clone_of_a_missing_repository_fails_other_and_carries_what_git_reported() {
    let root = scratch("missing-without-token");
    let missing = root.join("private.git").display().to_string();
    let error =
        prepare(&root.join("workspace"), &missing, &box_environment(&root, None), LIMIT).expect_err("the clone fails");
    assert_eq!(error.cause, RepositoryCloneFailureCause::Other, "{}", error.detail);
    assert!(error.detail.contains("git reported: fatal:"), "{}", error.detail);
}

#[test]
fn a_failed_clone_with_a_token_does_not_show_the_token() {
    let root = scratch("missing-with-token");
    let missing = root.join("private.git").display().to_string();
    let error = prepare(
        &root.join("workspace"),
        &missing,
        &box_environment(&root, Some("ghp-test")),
        LIMIT,
    )
    .expect_err("the clone fails");
    assert!(error.detail.contains(" with GITHUB_TOKEN failed"), "{}", error.detail);
    assert!(!error.detail.contains("ghp-test"), "{}", error.detail);
}

#[test]
fn a_working_directory_with_files_but_no_repository_fails_directory_not_empty() {
    let root = scratch("stray-files");
    let work = root.join("workspace");
    std::fs::create_dir_all(&work).expect("the working directory is made");
    std::fs::write(work.join("notes.txt"), "stray\n").expect("a file is written");
    let missing = root.join("gone.git").display().to_string();
    let error = prepare(&work, &missing, &box_environment(&root, None), LIMIT).expect_err("the clone is refused");
    assert_eq!(
        error.cause,
        RepositoryCloneFailureCause::DirectoryNotEmpty,
        "{}",
        error.detail
    );
}

#[test]
fn a_clone_from_a_host_that_never_answers_stops_at_its_limit_and_leaves_no_partial_clone() {
    let root = scratch("stalled");
    let listener = TcpListener::bind("127.0.0.1:0").expect("a local port is bound");
    let port = listener.local_addr().expect("the port is known").port();
    std::thread::spawn(move || {
        let held: Vec<_> = listener.incoming().collect();
        drop(held);
    });
    let work = root.join("workspace");
    let started = Instant::now();
    let error = prepare(
        &work,
        &format!("git://127.0.0.1:{port}/acme/app.git"),
        &box_environment(&root, None),
        Duration::from_secs(1),
    )
    .expect_err("the stalled clone is stopped");
    assert!(started.elapsed() < Duration::from_secs(10), "{:?}", started.elapsed());
    assert_eq!(error.cause, RepositoryCloneFailureCause::TimedOut, "{}", error.detail);
    assert!(
        error.detail.contains("did not finish within 1 s (cloneSeconds"),
        "{}",
        error.detail
    );
    assert!(!work.exists());
}

fn credential_fill(root: &Path, token: Option<&str>, host: &str) -> String {
    let mut child = Command::new("git")
        .args(["credential", "fill"])
        .current_dir(root)
        .env_clear()
        .envs(box_environment(root, token).iter().map(|(name, value)| (name, value)))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("git credential runs");
    child
        .stdin
        .take()
        .expect("git credential reads standard input")
        .write_all(format!("protocol=https\nhost={host}\npath=acme/app.git\n\n").as_bytes())
        .expect("the request is written");
    String::from_utf8_lossy(&child.wait_with_output().expect("git credential ends").stdout).to_string()
}

#[test]
fn the_credential_helper_answers_github_with_the_token_from_the_environment() {
    let root = scratch("credential-helper");
    let answer = credential_fill(&root, Some("ghp-from-env"), "github.com");
    assert!(answer.contains("username=x-access-token\n"), "{answer}");
    assert!(answer.contains("password=ghp-from-env\n"), "{answer}");
    assert!(!credential_fill(&root, Some("ghp-from-env"), "git.example.test").contains("ghp-from-env"));
    assert!(!credential_fill(&root, None, "github.com").contains("password="));
    assert!(!root.join(".git-credentials").exists());
}

#[test]
fn the_credential_helper_answers_each_owner_with_its_own_installation_token() {
    let (mine, _) = owner_fill("owner-helper-mine", None, "mvhenten/tumpel.git");
    assert!(mine.contains("password=ghs-mine\n"), "{mine}");
    let (org, _) = owner_fill("owner-helper-org", None, "Tumpel/protocol.git");
    assert!(org.contains("password=ghs-org\n"), "{org}");
    let (stranger, refused) = owner_fill("owner-helper-stranger", None, "acme/app.git");
    assert!(!stranger.contains("password="), "{stranger}");
    assert!(
        refused.contains("no GitHub App installation of this tenant covers github.com/acme"),
        "{refused}"
    );
}

#[test]
fn the_credential_helper_takes_a_fresh_token_from_the_forwarder_and_never_an_offered_one() {
    let url = token_forwarder();
    let (org, _) = owner_fill("owner-helper-fresh", Some(&url), "Tumpel/protocol.git");
    assert!(org.contains("password=ghs_fresh-org\n"), "{org}");
    let (down, reason) = owner_fill("owner-helper-down", Some(&url), "mvhenten/tumpel.git");
    assert!(!down.contains("password="), "{down}");
    assert!(reason.contains("GitHub answered 404: gone"), "{reason}");
}

fn token_forwarder() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").expect("the fake forwarder binds");
    let address = listener.local_addr().expect("the fake forwarder has an address");
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let mut stream = stream.expect("the fake forwarder accepts");
            let head: Vec<String> = BufReader::new(&stream)
                .lines()
                .map(|line| line.expect("a request header"))
                .take_while(|line| !line.is_empty())
                .collect();
            let (status, body) = match head[0].as_str() {
                "GET /github/token HTTP/1.1" => ("200 OK", "ghs_fresh-own"),
                "GET /github/tumpel/token HTTP/1.1" => ("200 OK", "ghs_fresh-org"),
                "GET /github/mvhenten/token HTTP/1.1" => ("503 Service Unavailable", "GitHub answered 404: gone"),
                _ => ("404 Not Found", "no installation covers it"),
            };
            write!(
                stream,
                "HTTP/1.1 {status}\r\nconnection: close\r\ncontent-length: {}\r\n\r\n{body}",
                body.len()
            )
            .expect("the fake forwarder answers");
        }
    });
    format!("http://{address}/github")
}

fn owner_fill(name: &str, url: Option<&str>, path: &str) -> (String, String) {
    let root = scratch(name);
    let mut environment = vec![
        ("PATH".to_string(), "/usr/local/bin:/usr/bin:/bin".to_string()),
        ("HOME".to_string(), root.display().to_string()),
        ("GIT_CONFIG_NOSYSTEM".to_string(), "1".to_string()),
        ("GITHUB_TOKEN".to_string(), "ghs-mine".to_string()),
        (
            "TUMPEL_GITHUB_TOKENS".to_string(),
            "mvhenten=ghs-mine tumpel=ghs-org".to_string(),
        ),
    ];
    environment.extend(git_environment(
        "Ticket Worker",
        "ticket-worker@acme.test",
        Some("ghs-mine"),
        true,
    ));
    environment.extend(url.map(|url| (super::GITHUB_URL.to_string(), url.to_string())));
    let mut child = Command::new("git")
        .args(["credential", "fill"])
        .current_dir(&root)
        .env_clear()
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("git credential runs");
    child
        .stdin
        .take()
        .expect("git credential reads standard input")
        .write_all(format!("protocol=https\nhost=github.com\npath={path}\n\n").as_bytes())
        .expect("the request is written");
    let output = child.wait_with_output().expect("git credential ends");
    (
        String::from_utf8_lossy(&output.stdout).to_string(),
        String::from_utf8_lossy(&output.stderr).to_string(),
    )
}

#[test]
fn gh_takes_a_fresh_token_from_the_forwarder_and_keeps_a_token_the_command_brings_for_an_uncovered_account() {
    let url = token_forwarder();
    for (name, repo, token, expected) in [
        (
            "gh-fresh-org",
            "Tumpel/protocol",
            "ghs_start",
            ("ghs_fresh-org ghs_fresh-org", true),
        ),
        (
            "gh-fresh-own",
            "acme/app",
            "ghs_start",
            ("ghs_fresh-own ghs_fresh-own", true),
        ),
        (
            "gh-brought",
            "acme/app",
            "github_pat_mine",
            ("github_pat_mine ghs-session", true),
        ),
        ("gh-down", "mvhenten/tumpel", "ghs_start", ("", false)),
    ] {
        let variables = [(super::GITHUB_URL, url.as_str()), ("GH_TOKEN", token)];
        let (printed, succeeded) = gh_with(name, &variables, false, &["pr", "list", "-R", repo]);
        assert_eq!((printed.as_str(), succeeded), expected, "{name}");
    }
}

fn wrapped_gh(name: &str, gh_repo: Option<&str>, in_checkout: bool, args: &[&str]) -> (String, bool) {
    let variables: Vec<(&str, &str)> = gh_repo.map(|repo| ("GH_REPO", repo)).into_iter().collect();
    gh_with(name, &variables, in_checkout, args)
}

fn gh_with(name: &str, variables: &[(&str, &str)], in_checkout: bool, args: &[&str]) -> (String, bool) {
    let root = scratch(name);
    let wrapper = root.join("wrapper");
    let real = root.join("real");
    let checkout = root.join("checkout");
    for dir in [&wrapper, &real, &checkout] {
        std::fs::create_dir_all(dir).expect("a fixture directory is created");
    }
    std::fs::write(wrapper.join("gh"), GH_WRAPPER).expect("the wrapper is written");
    std::fs::write(real.join("gh"), "#!/bin/sh\necho \"$GH_TOKEN $GITHUB_TOKEN\"\n").expect("a fake gh is written");
    for gh in [wrapper.join("gh"), real.join("gh")] {
        std::fs::set_permissions(&gh, std::os::unix::fs::PermissionsExt::from_mode(0o755)).expect("gh is executable");
    }
    let environment = box_environment(&root, None);
    git(&checkout, &environment, &["init", "--quiet"]);
    git(
        &checkout,
        &environment,
        &["remote", "add", "origin", "https://github.com/mvhenten/tumpel"],
    );
    let mut command = Command::new(wrapper.join("gh"));
    command
        .args(args)
        .current_dir(if in_checkout { &checkout } else { &root })
        .env_clear()
        .env(
            "PATH",
            format!("{}:{}:/usr/bin:/bin", wrapper.display(), real.display()),
        )
        .env("HOME", &root)
        .env(
            "GIT_CEILING_DIRECTORIES",
            root.parent().expect("the scratch directory has a parent"),
        )
        .env("GH_TOKEN", "ghs-session")
        .env("GITHUB_TOKEN", "ghs-session")
        .env("TUMPEL_GITHUB_TOKENS", "mvhenten=ghs-mine tumpel=ghs-org")
        .envs(variables.iter().copied());
    let output = command.output().expect("the wrapper runs");
    (
        String::from_utf8_lossy(&output.stdout).trim().to_string(),
        output.status.success(),
    )
}

#[test]
fn gh_in_a_clone_uses_the_token_of_its_origin_owner() {
    let picked = wrapped_gh("gh-origin", None, true, &["pr", "list"]);
    assert_eq!(picked, ("ghs-mine ghs-mine".to_string(), true));
}

#[test]
fn gh_with_a_repo_flag_uses_the_token_of_that_owner() {
    let picked = wrapped_gh("gh-repo-flag", None, true, &["pr", "list", "-R", "tumpel/protocol"]);
    assert_eq!(picked, ("ghs-org ghs-org".to_string(), true));
}

#[test]
fn gh_with_gh_repo_uses_the_token_of_that_owner() {
    let picked = wrapped_gh("gh-gh-repo", Some("tumpel/protocol"), true, &["auth", "token"]);
    assert_eq!(picked, ("ghs-org ghs-org".to_string(), true));
}

#[test]
fn gh_repo_with_an_owner_and_name_argument_uses_the_token_of_that_owner() {
    let picked = wrapped_gh("gh-repo-argument", None, true, &["repo", "view", "Tumpel/protocol"]);
    assert_eq!(picked, ("ghs-org ghs-org".to_string(), true));
}

#[test]
fn gh_with_a_github_url_argument_uses_the_token_of_that_owner() {
    let picked = wrapped_gh(
        "gh-url-argument",
        None,
        true,
        &["pr", "view", "https://github.com/tumpel/protocol/pull/1"],
    );
    assert_eq!(picked, ("ghs-org ghs-org".to_string(), true));
}

#[test]
fn gh_api_on_a_repository_path_beats_gh_repo() {
    let picked = wrapped_gh(
        "gh-api-path",
        Some("mvhenten/tumpel"),
        true,
        &["api", "repos/tumpel/protocol/pulls"],
    );
    assert_eq!(picked, ("ghs-org ghs-org".to_string(), true));
}

#[test]
fn gh_api_with_placeholders_uses_the_token_of_the_origin_owner() {
    let picked = wrapped_gh("gh-api-placeholder", None, true, &["api", "repos/{owner}/{repo}/pulls"]);
    assert_eq!(picked, ("ghs-mine ghs-mine".to_string(), true));
}

#[test]
fn gh_reads_no_target_from_an_option_value() {
    let picked = wrapped_gh(
        "gh-option-value",
        Some("tumpel/protocol"),
        true,
        &["repo", "create", "mine", "--source", "./app", "--private"],
    );
    assert_eq!(picked, ("ghs-org ghs-org".to_string(), true));
    let picked = wrapped_gh(
        "gh-body-url",
        None,
        true,
        &["pr", "create", "--body", "https://github.com/tumpel/protocol/pull/3"],
    );
    assert_eq!(picked, ("ghs-mine ghs-mine".to_string(), true));
}

#[test]
fn gh_without_an_owner_uses_the_session_token() {
    let picked = wrapped_gh("gh-no-owner", None, false, &["api", "user/repos"]);
    assert_eq!(picked, ("ghs-session ghs-session".to_string(), true));
}

#[test]
fn gh_on_an_owner_without_an_installation_uses_the_session_token() {
    let picked = wrapped_gh("gh-stranger", None, true, &["repo", "view", "cli/cli"]);
    assert_eq!(picked, ("ghs-session ghs-session".to_string(), true));
}

fn refused_push(dir: &Path, environment: &[(String, String)], args: &[&str]) -> String {
    let output = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env_clear()
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .output()
        .expect("git runs");
    assert!(!output.status.success(), "git {args:?} was not refused");
    String::from_utf8_lossy(&output.stderr).to_string()
}

#[test]
fn the_pre_push_hook_refuses_the_default_branch_and_force_pushes_and_lets_a_new_branch_through() {
    let root = scratch("pre-push");
    let environment = box_environment(&root, None);
    let source = public_repository(&root, &environment);
    let bare = root.join("origin.git");
    git(
        &root,
        &environment,
        &[
            "clone",
            "--quiet",
            "--bare",
            &source.display().to_string(),
            &bare.display().to_string(),
        ],
    );
    git(&bare, &environment, &["symbolic-ref", "HEAD", "refs/heads/trunk"]);
    let work = root.join("workspace");
    prepare(&work, &bare.display().to_string(), &environment, LIMIT).expect("the bare repository clones");
    std::fs::write(work.join("CHANGE.md"), "change\n").expect("a file is written");
    git(&work, &environment, &["add", "CHANGE.md"]);
    git(&work, &environment, &["commit", "--quiet", "-m", "feat: change"]);
    let refusal = refused_push(&work, &environment, &["push", "origin", "HEAD:trunk"]);
    assert!(
        refusal.contains(
            "Tumpel pushes to a branch and opens a draft pull request; the default branch is not pushed from a box"
        ),
        "{refusal}"
    );
    git(
        &work,
        &environment,
        &["push", "--quiet", "origin", "HEAD:refs/heads/tumpel-change"],
    );
    git(
        &work,
        &environment,
        &["commit", "--quiet", "--amend", "-m", "feat: rewritten"],
    );
    let forced = refused_push(
        &work,
        &environment,
        &["push", "--force", "origin", "HEAD:tumpel-change"],
    );
    assert!(forced.contains("Tumpel does not force-push from a box"), "{forced}");
    assert_eq!(
        text(&git(&bare, &environment, &["rev-parse", "trunk"])),
        text(&git(&source, &environment, &["rev-parse", "trunk"]))
    );
}

fn serving_with_token(project_root: &Path, token: &str) -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").expect("a local port is bound");
    let port = listener.local_addr().expect("the port is known").port();
    let project_root = project_root.to_path_buf();
    let authorization = format!("Basic {}", STANDARD.encode(format!("x-access-token:{token}")));
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut reader = BufReader::new(stream.try_clone().expect("the stream is cloned"));
            let mut request = String::new();
            reader.read_line(&mut request).expect("the request line is read");
            let mut headers = Vec::new();
            let mut line = String::new();
            while reader.read_line(&mut line).is_ok_and(|read| read > 0) && line != "\r\n" {
                if let Some((name, value)) = line.trim_end().split_once(": ") {
                    headers.push((name.to_ascii_lowercase(), value.to_string()));
                }
                line.clear();
            }
            let header = |name: &str| {
                headers
                    .iter()
                    .find(|(found, _)| found == name)
                    .map_or(String::new(), |(_, value)| value.clone())
            };
            if header("authorization") != authorization {
                let _ = stream.write_all(
                    b"HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Basic realm=\"acme\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                );
                continue;
            }
            let mut body = vec![0; header("content-length").parse().unwrap_or(0)];
            reader.read_exact(&mut body).expect("the request body is read");
            let mut parts = request.split_whitespace();
            let method = parts.next().expect("the request has a method");
            let target = parts.next().expect("the request has a target");
            let (path, query) = target.split_once('?').unwrap_or((target, ""));
            let mut backend = Command::new("git")
                .arg("http-backend")
                .env_clear()
                .env("PATH", "/usr/local/bin:/usr/bin:/bin")
                .env("GIT_CONFIG_NOSYSTEM", "1")
                .env("GIT_HTTP_EXPORT_ALL", "1")
                .env("GIT_PROJECT_ROOT", &project_root)
                .env("REQUEST_METHOD", method)
                .env("PATH_INFO", path)
                .env("QUERY_STRING", query)
                .env("CONTENT_TYPE", header("content-type"))
                .env("HTTP_CONTENT_ENCODING", header("content-encoding"))
                .env("GIT_PROTOCOL", header("git-protocol"))
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .expect("git http-backend runs");
            backend
                .stdin
                .take()
                .expect("git http-backend reads standard input")
                .write_all(&body)
                .expect("the request body is passed on");
            let output = backend.wait_with_output().expect("git http-backend ends");
            let _ = stream.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\n");
            let _ = stream.write_all(&output.stdout);
        }
    });
    port
}

#[test]
fn a_prebuild_pins_its_commit_and_the_first_turn_restored_from_it_pulls_the_branch_and_starts_once() {
    let root = scratch("prebuild");
    let port = serving_with_token(&root, "ghp-prebuild");
    let mut environment = box_environment(&root, Some("ghp-prebuild"));
    environment.retain(|(name, _)| name != "GIT_CONFIG_COUNT");
    environment.extend([
        ("GIT_CONFIG_COUNT".to_string(), "2".to_string()),
        (
            "GIT_CONFIG_KEY_1".to_string(),
            format!("credential.http://127.0.0.1:{port}.helper"),
        ),
        ("GIT_CONFIG_VALUE_1".to_string(), super::HELPER.to_string()),
    ]);
    let source = public_repository(&root, &environment);
    git(&source, &environment, &["switch", "--quiet", "trunk"]);
    let recorded = text(&git(&source, &environment, &["rev-parse", "HEAD"]));
    std::fs::write(source.join("README.md"), "later\n").expect("a file is written");
    git(&source, &environment, &["add", "README.md"]);
    git(&source, &environment, &["commit", "--quiet", "-m", "feat: later"]);
    let work = root.join("workspace");
    git(&source, &environment, &["config", "uploadpack.allowFilter", "true"]);
    let url = format!("http://127.0.0.1:{port}/source");
    let start = root.join("prebuild.mjs");
    std::fs::write(&start, "#!/bin/sh\ntest -f NEWEST.md && echo \"$1\" >> ../started\n")
        .expect("the start script is written");
    std::fs::set_permissions(&start, std::os::unix::fs::PermissionsExt::from_mode(0o755))
        .expect("the start script is executable");
    prepare_at(&work, &url, &environment, LIMIT, Some(&recorded), &start).expect("the prebuild clones at its commit");
    assert!(!root.join("started").exists());
    assert_eq!(text(&git(&work, &environment, &["rev-parse", "HEAD"])), recorded);
    assert_eq!(
        text(&git(
            &work,
            &environment,
            &["config", "remote.origin.partialclonefilter"]
        )),
        "blob:none"
    );
    assert_eq!(
        std::fs::read_to_string(work.join("README.md")).expect("the pinned file is checked out"),
        "hello\n"
    );
    assert_eq!(text(&git(&work, &environment, &["branch", "--show-current"])), "trunk");
    std::fs::write(source.join("NEWEST.md"), "newest\n").expect("a file is written");
    git(&source, &environment, &["add", "NEWEST.md"]);
    git(&source, &environment, &["commit", "--quiet", "-m", "feat: newest"]);
    let newest = text(&git(&source, &environment, &["rev-parse", "HEAD"]));
    prepare_at(&work, &url, &environment, LIMIT, None, &start).expect("the restored box pulls the branch");
    assert_eq!(text(&git(&work, &environment, &["rev-parse", "HEAD"])), newest);
    assert_eq!(
        std::fs::read_to_string(root.join("started")).expect("the start ran"),
        "start\n"
    );
    std::fs::write(work.join("CHANGE.md"), "change\n").expect("a file is written");
    git(&work, &environment, &["add", "CHANGE.md"]);
    git(&work, &environment, &["commit", "--quiet", "-m", "feat: change"]);
    let own = text(&git(&work, &environment, &["rev-parse", "HEAD"]));
    prepare_at(&work, &url, &environment, LIMIT, None, &start).expect("a later turn leaves the branch alone");
    assert_eq!(text(&git(&work, &environment, &["rev-parse", "HEAD"])), own);
    assert_eq!(
        std::fs::read_to_string(root.join("started")).expect("the start ran"),
        "start\n"
    );
}

#[test]
fn a_setup_turn_resets_behind_the_branch_head_and_the_next_turn_pulls_the_head_starts_and_reads_the_checkout_digest() {
    let root = scratch("setup-then-prompt");
    let environment = box_environment(&root, None);
    let source = public_repository(&root, &environment);
    git(&source, &environment, &["switch", "--quiet", "trunk"]);
    let pinned = text(&git(&source, &environment, &["rev-parse", "HEAD"]));
    std::fs::write(source.join("README.md"), "head\n").expect("a file is written");
    git(&source, &environment, &["add", "README.md"]);
    git(&source, &environment, &["commit", "--quiet", "-m", "feat: head"]);
    let head = text(&git(&source, &environment, &["rev-parse", "HEAD"]));
    let work = root.join("workspace");
    let url = source.display().to_string();
    let program = root.join("prebuild.mjs");
    std::fs::write(
        &program,
        "#!/bin/sh\necho \"$1 $(cat README.md)\" >> ../calls\ntest \"$1\" = run && mkdir -p node_modules && echo installed > node_modules/marker\ntest \"$1\" = start && echo 0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0 > .git/tumpel-prebuild-digest\nexit 0\n",
    )
    .expect("the setup program is written");
    std::fs::set_permissions(&program, std::os::unix::fs::PermissionsExt::from_mode(0o755))
        .expect("the setup program is executable");
    prepare_at(&work, &url, &environment, LIMIT, Some(&pinned), &program).expect("the setup turn resets to its commit");
    assert_eq!(text(&git(&work, &environment, &["rev-parse", "HEAD"])), pinned);
    assert_eq!(
        std::fs::read_to_string(work.join(".git/tumpel-prebuilt")).expect("the setup marker is written"),
        pinned
    );
    let setup = Command::new(&program)
        .arg("run")
        .current_dir(&work)
        .env_clear()
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .status()
        .expect("the setup command runs");
    assert!(setup.success());
    let digest =
        prepare_at(&work, &url, &environment, LIMIT, None, &program).expect("the prompt turn pulls the branch head");
    assert_eq!(
        digest.as_deref().map(String::as_str),
        Some("0f1e2d3c4b5a69788796a5b4c3d2e1f00f1e2d3c4b5a69788796a5b4c3d2e1f0")
    );
    assert!(!work.join(".git/tumpel-prebuild-digest").exists());
    assert_eq!(text(&git(&work, &environment, &["rev-parse", "HEAD"])), head);
    assert_eq!(
        std::fs::read_to_string(root.join("calls")).expect("the setup and start ran"),
        "run hello\nstart head\n"
    );
    assert_eq!(
        std::fs::read_to_string(work.join("node_modules/marker")).expect("the install survives the pull"),
        "installed\n"
    );
    assert!(!work.join(".git/tumpel-prebuilt").exists());
}

#[test]
fn after_a_failed_setup_command_the_next_turn_in_the_same_box_pulls_the_head_and_starts() {
    let root = scratch("setup-fails-then-prompt");
    let environment = box_environment(&root, None);
    let source = public_repository(&root, &environment);
    git(&source, &environment, &["switch", "--quiet", "trunk"]);
    let pinned = text(&git(&source, &environment, &["rev-parse", "HEAD"]));
    std::fs::write(source.join("README.md"), "head\n").expect("a file is written");
    git(&source, &environment, &["add", "README.md"]);
    git(&source, &environment, &["commit", "--quiet", "-m", "feat: head"]);
    let head = text(&git(&source, &environment, &["rev-parse", "HEAD"]));
    let work = root.join("workspace");
    let url = source.display().to_string();
    let program = root.join("prebuild.mjs");
    std::fs::write(
        &program,
        "#!/bin/sh\necho \"$1 $(cat README.md)\" >> ../calls\ntest \"$1\" = run && { echo 'npm ci failed' >&2; exit 1; }\nexit 0\n",
    )
    .expect("the setup program is written");
    std::fs::set_permissions(&program, std::os::unix::fs::PermissionsExt::from_mode(0o755))
        .expect("the setup program is executable");
    prepare_at(&work, &url, &environment, LIMIT, Some(&pinned), &program).expect("the setup turn resets to its commit");
    assert_eq!(text(&git(&work, &environment, &["rev-parse", "HEAD"])), pinned);
    let setup = Command::new(&program)
        .arg("run")
        .current_dir(&work)
        .env_clear()
        .envs(environment.iter().map(|(name, value)| (name, value)))
        .stderr(Stdio::null())
        .status()
        .expect("the setup command runs");
    assert_eq!(setup.code(), Some(1));
    assert!(work.join(".git/tumpel-prebuilt").exists());
    let digest =
        prepare_at(&work, &url, &environment, LIMIT, None, &program).expect("the prompt turn pulls the branch head");
    assert_eq!(digest, None);
    assert_eq!(text(&git(&work, &environment, &["rev-parse", "HEAD"])), head);
    assert_eq!(
        std::fs::read_to_string(root.join("calls")).expect("the setup and start ran"),
        "run hello\nstart head\n"
    );
    assert!(!work.join(".git/tumpel-prebuilt").exists());
}

fn archived(file: &Path) -> Vec<String> {
    tar::Archive::new(std::fs::File::open(file).expect("the tar opens"))
        .entries()
        .expect("the tar lists")
        .map(|entry| {
            entry
                .expect("an entry")
                .path()
                .expect("an entry path")
                .display()
                .to_string()
        })
        .collect()
}

#[test]
fn a_work_snapshot_restores_an_unpushed_commit_staged_and_unstaged_changes_and_an_untracked_file_into_a_fresh_clone() {
    let root = scratch("work-snapshot");
    let environment = box_environment(&root, None);
    let source = public_repository(&root, &environment);
    git(&source, &environment, &["switch", "--quiet", "trunk"]);
    std::fs::write(source.join(".gitignore"), "node_modules/\n").expect("a file is written");
    git(&source, &environment, &["add", ".gitignore"]);
    git(
        &source,
        &environment,
        &["commit", "--quiet", "-m", "chore: ignore node_modules"],
    );
    let url = source.display().to_string();
    let work = root.join("workspace");
    prepare(&work, &url, &environment, LIMIT).expect("the repository clones");
    git(&work, &environment, &["switch", "--quiet", "-c", "ticket"]);
    std::fs::write(work.join("CHANGE.md"), "unpushed\n").expect("a file is written");
    git(&work, &environment, &["add", "CHANGE.md"]);
    git(&work, &environment, &["commit", "--quiet", "-m", "feat: unpushed"]);
    std::fs::write(work.join("README.md"), "staged\n").expect("a file is written");
    git(&work, &environment, &["add", "README.md"]);
    std::fs::write(work.join("CHANGE.md"), "unpushed\nunstaged\n").expect("a file is written");
    std::fs::write(work.join("notes.txt"), "untracked\n").expect("a file is written");
    std::fs::create_dir_all(work.join("node_modules/left-pad")).expect("an ignored directory is created");
    std::fs::write(work.join("node_modules/left-pad/index.js"), "ignored\n").expect("a file is written");
    let state = root.join("state");
    std::fs::create_dir_all(&state).expect("the state directory is created");
    std::fs::write(state.join("line-seq"), "7").expect("a file is written");
    let home = root.join("home");
    std::fs::create_dir_all(home.join(".claude/projects/acme")).expect("the harness state is created");
    std::fs::write(home.join(".claude/projects/acme/session.jsonl"), "{}\n").expect("a file is written");
    let file = root.join("snapshot/snapshot-1");

    let written = tumpel_guest::snapshot::work(
        &tumpel_guest::snapshot::Work {
            workspace: &work,
            state: &state,
            home: &home,
            state_paths: &[".claude/projects".try_into().expect("a state path")],
            environment: &environment,
            limit: LIMIT,
        },
        &file,
    )
    .expect("the Work tar is written");

    assert_eq!(
        written.size_bytes,
        std::fs::metadata(&file).expect("the tar exists").len()
    );
    let names = archived(&file);
    assert!(names.iter().all(|name| !name.contains("node_modules")), "{names:?}");
    for expected in [
        "var/lib/tumpel/work/head",
        "var/lib/tumpel/work/commits.bundle",
        "var/lib/tumpel/work/staged.patch",
        "var/lib/tumpel/work/unstaged.patch",
        "var/lib/tumpel/work/untracked/notes.txt",
        "var/lib/tumpel/line-seq",
        "root/.claude/projects/acme/session.jsonl",
    ] {
        assert!(names.iter().any(|name| name == expected), "{expected} in {names:?}");
    }
    let upper = root.join("upper");
    tar::Archive::new(std::fs::File::open(&file).expect("the tar opens"))
        .unpack(&upper)
        .expect("the tar unpacks");
    let fresh = root.join("fresh");
    prepare(&fresh, &url, &environment, LIMIT).expect("a fresh clone");
    let confinement = Confinement::Score {
        score: c"/proc/self/oom_score_adj".to_owned(),
    };
    let restored = upper.join("var/lib/tumpel/work");
    super::restore(&fresh, &restored, &environment, &confinement, LIMIT).expect("the work restores");

    for args in [
        &["status", "--porcelain"][..],
        &["log", "--format=%H %s"][..],
        &["branch", "--show-current"][..],
        &["diff", "--cached"][..],
        &["diff"][..],
    ] {
        assert_eq!(
            text(&git(&fresh, &environment, args)),
            text(&git(&work, &environment, args)),
            "git {args:?}"
        );
    }
    for name in ["CHANGE.md", "README.md", "notes.txt"] {
        assert_eq!(
            std::fs::read_to_string(fresh.join(name)).expect("a restored file"),
            std::fs::read_to_string(work.join(name)).expect("an original file"),
            "{name}"
        );
    }
    assert!(!restored.exists());
}

#[test]
fn a_turn_on_an_emptied_index_rebuilds_it_and_its_snapshot_holds_the_work() {
    let root = scratch("emptied-index");
    let environment = box_environment(&root, None);
    let url = public_repository(&root, &environment).display().to_string();
    let work = root.join("workspace");
    prepare(&work, &url, &environment, LIMIT).expect("the repository clones");
    std::fs::write(work.join("README.md"), "changed\n").expect("a file is written");
    std::fs::write(work.join("notes.txt"), "new\n").expect("a file is written");
    git(&work, &environment, &["add", "README.md", "notes.txt"]);
    std::fs::write(work.join(".git/index"), "").expect("the index is emptied");

    prepare(&work, &url, &environment, LIMIT).expect("the next turn prepares the repository");

    assert_eq!(
        String::from_utf8_lossy(&git(&work, &environment, &["status", "--porcelain"]).stdout),
        " M README.md\n?? notes.txt\n"
    );
    let state = root.join("state");
    std::fs::create_dir_all(&state).expect("the state directory is created");
    let file = root.join("snapshot/snapshot-1");
    tumpel_guest::snapshot::work(
        &tumpel_guest::snapshot::Work {
            workspace: &work,
            state: &state,
            home: &root,
            state_paths: &[],
            environment: &environment,
            limit: LIMIT,
        },
        &file,
    )
    .expect("the Work tar is written");
    let stored = root.join("stored");
    tar::Archive::new(std::fs::File::open(&file).expect("the tar opens"))
        .unpack(&stored)
        .expect("the tar unpacks");
    let stored = stored.join("var/lib/tumpel/work");
    let unstaged = std::fs::read_to_string(stored.join("unstaged.patch")).expect("the unstaged patch");
    assert!(unstaged.contains("-hello\n+changed\n"), "{unstaged}");
    assert_eq!(
        std::fs::read_to_string(stored.join("untracked/notes.txt")).expect("the untracked file"),
        "new\n"
    );
}

#[test]
fn a_restore_that_fails_keeps_its_work_and_the_next_restore_applies_it_once() {
    let root = scratch("work-snapshot-retry");
    let environment = box_environment(&root, None);
    let source = public_repository(&root, &environment);
    let url = source.display().to_string();
    let work = root.join("workspace");
    prepare(&work, &url, &environment, LIMIT).expect("the repository clones");
    std::fs::write(work.join("README.md"), "staged\n").expect("a file is written");
    std::fs::write(work.join("ADDED.md"), "added\n").expect("a file is written");
    std::fs::write(work.join("report\tsetup.log"), "a tab in the name\n").expect("a file is written");
    git(
        &work,
        &environment,
        &["add", "README.md", "ADDED.md", "report\tsetup.log"],
    );
    std::fs::write(work.join("README.md"), "staged\nunstaged\n").expect("a file is written");
    std::fs::write(work.join("notes.txt"), "untracked\n").expect("a file is written");
    let state = root.join("state");
    std::fs::create_dir_all(&state).expect("the state directory is created");
    let file = root.join("snapshot/snapshot-1");
    tumpel_guest::snapshot::work(
        &tumpel_guest::snapshot::Work {
            workspace: &work,
            state: &state,
            home: &root,
            state_paths: &[],
            environment: &environment,
            limit: LIMIT,
        },
        &file,
    )
    .expect("the Work tar is written");
    let upper = root.join("upper");
    tar::Archive::new(std::fs::File::open(&file).expect("the tar opens"))
        .unpack(&upper)
        .expect("the tar unpacks");
    let restored = upper.join("var/lib/tumpel/work");
    let unstaged = restored.join("unstaged.patch");
    let patch = std::fs::read(&unstaged).expect("the unstaged patch");
    std::fs::write(&unstaged, "not a patch\n").expect("the unstaged patch is broken");
    let fresh = root.join("fresh");
    prepare(&fresh, &url, &environment, LIMIT).expect("a fresh clone");
    std::fs::write(fresh.join("setup.log"), "made by postStartCommand\n").expect("a setup file is written");
    std::fs::write(fresh.join("ADDED.md"), "made by postStartCommand\n").expect("a staged setup file is written");
    let confinement = Confinement::Score {
        score: c"/proc/self/oom_score_adj".to_owned(),
    };

    super::restore(&fresh, &restored, &environment, &confinement, LIMIT).expect_err("a broken patch fails");
    for name in ["head", "staged.patch", "untracked/notes.txt"] {
        assert!(restored.join(name).exists(), "{name} is kept");
    }
    assert_eq!(
        std::fs::read_to_string(fresh.join("ADDED.md")).expect("the staged setup file is kept"),
        "made by postStartCommand\n"
    );
    std::fs::write(&unstaged, patch).expect("the unstaged patch is mended");
    super::restore(&fresh, &restored, &environment, &confinement, LIMIT).expect("the work restores");

    for args in [&["diff", "--cached"][..], &["diff"][..]] {
        assert_eq!(
            text(&git(&fresh, &environment, args)),
            text(&git(&work, &environment, args)),
            "git {args:?}"
        );
    }
    assert_eq!(
        std::fs::read_to_string(fresh.join("setup.log")).expect("the setup file is kept"),
        "made by postStartCommand\n"
    );
    assert_eq!(
        std::fs::read_to_string(fresh.join("report\tsetup.log")).expect("the staged file with a tab is restored"),
        "a tab in the name\n"
    );
    assert!(!restored.exists());
}
