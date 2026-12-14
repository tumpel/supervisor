use std::ffi::OsStr;
use std::path::Path;
use std::process::Command;

use tumpel_api::types::GuestMetric;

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

fn git(directory: &Path, arguments: &[&str]) -> Result<String, String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(directory)
        .args(arguments)
        .output()
        .map_err(|error| {
            format!(
                "starting git in {}: {error}; the guest image needs git on its PATH",
                directory.display()
            )
        })?;
    if !output.status.success() {
        return Err(format!(
            "git {} failed in {} ({}): {}",
            arguments.join(" "),
            directory.display(),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    String::from_utf8(output.stdout)
        .map_err(|error| format!("git {} printed invalid UTF-8: {error}", arguments.join(" ")))
}

pub fn remote_tips(directory: &Path) -> Result<Vec<String>, String> {
    let tips = git(directory, &["for-each-ref", "--format=%(objectname)", "refs/remotes"])?;
    Ok(tips.lines().map(str::to_owned).collect())
}

fn is_text(path: &str) -> bool {
    Path::new(path)
        .extension()
        .and_then(OsStr::to_str)
        .is_some_and(|extension| TEXT_EXTENSIONS.iter().any(|text| text.eq_ignore_ascii_case(extension)))
}

pub fn metrics(directory: &Path, before: &[String]) -> Result<Vec<GuestMetric>, String> {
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
    let numstat = git(directory, &arguments)?;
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

#[cfg(test)]
mod tests;
