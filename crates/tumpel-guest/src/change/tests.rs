use std::path::Path;
use std::process::Command;
use std::time::{Duration, Instant};

use tumpel_protocol::types::MetricKind;

use crate::memory::Confinement;

use super::Counting;

fn git(directory: &Path, arguments: &[&str]) {
    let status = Command::new("git")
        .arg("-C")
        .arg(directory)
        .args(["-c", "user.name=Builder", "-c", "user.email=builder@acme.test"])
        .args(arguments)
        .status()
        .expect("git starts");
    assert!(status.success(), "git {arguments:?} failed");
}

fn commit(directory: &Path, message: &str, files: &[(&str, &str)]) {
    for (path, content) in files {
        let path = directory.join(path);
        std::fs::create_dir_all(path.parent().expect("the file has a directory")).expect("the directory is created");
        std::fs::write(path, content).expect("the file is written");
    }
    git(directory, &["add", "."]);
    git(directory, &["commit", "--quiet", "-m", message]);
}

#[test]
fn counts_the_lines_a_turn_pushed_by_kind_and_nothing_pushed_before_or_to_the_default_branch() {
    let root = tempfile::tempdir().expect("the scratch directory is created");
    let origin = root.path().join("origin.git");
    let seed = root.path().join("seed");
    let work = root.path().join("work");
    git(root.path(), &["init", "--quiet", "--bare", "-b", "main", "origin.git"]);
    git(root.path(), &["init", "--quiet", "-b", "main", "seed"]);
    commit(&seed, "seed", &[("README.md", "one\ntwo\nthree\n")]);
    git(
        &seed,
        &["remote", "add", "origin", origin.to_str().expect("the path is UTF-8")],
    );
    git(&seed, &["push", "--quiet", "origin", "main"]);
    git(
        root.path(),
        &["clone", "--quiet", origin.to_str().expect("the path is UTF-8"), "work"],
    );
    git(&work, &["switch", "--quiet", "-c", "earlier-turn"]);
    commit(&work, "earlier", &[("old.rs", "fn old() {}\n")]);
    git(&work, &["push", "--quiet", "origin", "earlier-turn"]);

    let counting = Counting::begin(
        work.clone(),
        vec![
            ("PATH".to_string(), "/usr/local/bin:/usr/bin:/bin".to_string()),
            ("HOME".to_string(), root.path().display().to_string()),
            ("GIT_CONFIG_NOSYSTEM".to_string(), "1".to_string()),
        ],
        Confinement::Score {
            score: c"/proc/self/oom_score_adj".to_owned(),
        },
        (None, Duration::from_secs(60)),
        Instant::now(),
    );
    assert!(
        counting.metrics().expect("the lines are counted").is_empty(),
        "a turn that pushed nothing counts nothing"
    );

    git(&work, &["switch", "--quiet", "-c", "this-turn"]);
    commit(
        &work,
        "feature",
        &[
            ("src/main.rs", "fn main() {\n    run();\n}\n"),
            ("docs/guide.md", "# Guide\n\nUse it.\n"),
        ],
    );
    commit(
        &work,
        "config and more code",
        &[
            ("src/main.rs", "fn main() {\n    run();\n    stop();\n}\n"),
            ("config/app.toml", "a = 1\nb = 2\nc = 3\nd = 4\n"),
            ("Makefile", "all:\n"),
        ],
    );
    git(&work, &["push", "--quiet", "origin", "this-turn"]);

    let counted = counting.metrics().expect("the lines are counted");
    assert!(counted
        .iter()
        .all(|point| point.metric.as_str() == "change.lines" && point.kind == MetricKind::Turn));
    assert_eq!(
        counted
            .iter()
            .map(|point| (point.dimensions["lineKind"].as_str(), point.value))
            .collect::<Vec<_>>(),
        vec![("Code", 5.0), ("Text", 7.0)]
    );
}
