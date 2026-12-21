use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use tumpel_protocol::types::GuestMetric;

use crate::memory::Confinement;
use crate::repository;
use crate::usage;

const LINES: (&str, &str, &str) = (
    "change.lines",
    "{line}",
    "Lines added in the commits a turn's session pushed, by lineKind",
);
const TEXT_EXTENSIONS: [&str; 17] = [
    "md", "mdx", "markdown", "txt", "rst", "adoc", "json", "yaml", "yml", "toml", "ini", "cfg", "conf", "env", "lock",
    "csv", "xml",
];

pub struct Counting {
    directory: PathBuf,
    environment: Vec<(String, String)>,
    confinement: Confinement,
    turn_limit: Option<Duration>,
    clone_limit: Duration,
    began: Instant,
    tips: Result<Vec<String>, String>,
}

impl Counting {
    pub fn begin(
        directory: PathBuf,
        environment: Vec<(String, String)>,
        confinement: Confinement,
        limits: (Option<Duration>, Duration),
        began: Instant,
    ) -> Self {
        let mut counting = Self {
            directory,
            environment,
            confinement,
            turn_limit: limits.0,
            clone_limit: limits.1,
            began,
            tips: Ok(Vec::new()),
        };
        counting.tips = counting
            .git(&["for-each-ref", "--format=%(objectname)", "refs/remotes"])
            .map(|tips| tips.lines().map(str::to_owned).collect());
        counting
    }

    fn git(&self, arguments: &[&str]) -> Result<String, String> {
        let limit = self
            .turn_limit
            .map_or(self.clone_limit, |limit| limit.saturating_sub(self.began.elapsed()));
        repository::git_output(&self.directory, arguments, &self.environment, &self.confinement, limit)
            .map_err(|failure| failure.detail)
    }

    pub fn metrics(&self) -> Result<Vec<GuestMetric>, String> {
        let before = self.tips.as_ref().map_err(Clone::clone)?;
        let mut arguments = vec![
            "log",
            "--numstat",
            "--format=",
            "--no-merges",
            "--no-renames",
            "--remotes",
            "--not",
            "--glob=refs/remotes/origin/HEAD",
        ];
        arguments.extend(before.iter().map(String::as_str));
        let numstat = self.git(&arguments)?;
        let (mut code, mut text) = (0_u32, 0_u32);
        for line in numstat.lines() {
            let mut fields = line.splitn(3, '\t');
            let (Some(added), Some(_), Some(path)) = (fields.next(), fields.next(), fields.next()) else {
                return Err(format!(
                    "git log --numstat printed {line:?}, which is not added, deleted and path separated by tabs"
                ));
            };
            if added == "-" {
                continue;
            }
            let added: u32 = added
                .parse()
                .map_err(|error| format!("git log --numstat printed {added:?} added lines for {path}: {error}"))?;
            if is_text(path) {
                text += added;
            } else {
                code += added;
            }
        }
        [("Code", code), ("Text", text)]
            .into_iter()
            .filter(|(_, added)| *added > 0)
            .map(|(kind, added)| usage::metric(LINES, f64::from(added), &[("lineKind", kind.to_owned())]))
            .collect()
    }
}

fn is_text(path: &str) -> bool {
    Path::new(path)
        .extension()
        .and_then(OsStr::to_str)
        .is_some_and(|extension| TEXT_EXTENSIONS.iter().any(|text| text.eq_ignore_ascii_case(extension)))
}

#[cfg(test)]
mod tests;
