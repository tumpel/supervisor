use std::cmp::Reverse;
use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::ops::Range;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use aho_corasick::AhoCorasick;
use rustix::fs::{openat2, statat, AtFlags, Dir, FileType, Mode, OFlags, ResolveFlags, CWD};
use rustix::io::Errno;
use rustix::time::Timespec;
use serde::de::IgnoredAny;
use serde::Deserialize;
use serde_json::{json, Value};
use tumpel_protocol::types::{ChannelDispatchGrant, ChannelDispatchVariable};

const MODE: u32 = 0o600;
const MASK_CHUNK: usize = 64 * 1024;
const RECOGNISED_BYTES: usize = 20;
pub const VIBE_HOOK_GRANT: &str = "/run/tumpel-vibe-hook.json";
const VIBE_PLUGIN: &str = r#"{"$schema": "https://agent-plugins.org/schemas/1.0.0/plugin.schema.json", "name": "tumpel", "version": "1.0.0", "description": "Tumpel", "extensions": {"ai.mistral.vibe": {"schemaVersion": 1}}}
"#;
const VIBE_HOOKS: &str = r#"[[hooks]]
name = "tumpel-redact"
type = "post_tool"
strict = true
command = "/opt/tumpel/guest/tumpel-guest vibe-post-tool"
"#;

pub fn write(target: &Path, contents: &str) -> Result<(), String> {
    if let Some(parent) = target.parent() {
        std::fs::create_dir_all(parent).map_err(|error| format!("creating {}: {error}", parent.display()))?;
    }
    match std::fs::remove_file(target) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            return Err(format!("replacing {}: {error}", target.display()))
        }
        _ => {}
    }
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(MODE)
        .open(target)
        .and_then(|mut file| file.write_all(contents.as_bytes()))
        .map_err(|error| format!("writing the credential file {}: {error}", target.display()))
}

pub fn take_changed(target: &Path, written: &str) -> Result<Option<String>, String> {
    let left = match std::fs::read_to_string(target) {
        Ok(left) => left,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("reading the credential file {}: {error}", target.display())),
    };
    std::fs::remove_file(target)
        .map_err(|error| format!("deleting the credential file {}: {error}", target.display()))?;
    Ok((!left.trim().is_empty() && left != written).then_some(left))
}

const OWNER_TOKENS: &str = "TUMPEL_GITHUB_TOKENS";

fn finding<'a>(patterns: impl Iterator<Item = &'a [u8]>) -> Result<AhoCorasick, String> {
    AhoCorasick::new(patterns).map_err(|error| format!("preparing credential redaction: {error}"))
}

struct Secret {
    value: String,
    label: String,
    whole_in_json: bool,
    fallbacks: Vec<usize>,
}

impl Secret {
    fn new(value: &str, label: &str, whole_in_json: bool) -> Self {
        let mut secret = Self {
            value: value.to_string(),
            label: label.to_string(),
            whole_in_json,
            fallbacks: vec![0; value.len() + 1],
        };
        let mut matched = 0;
        for (at, byte) in value.bytes().enumerate().skip(1) {
            matched = secret.advance(matched, byte);
            secret.fallbacks[at + 1] = matched;
        }
        secret
    }

    fn start(&self) -> &[u8] {
        &self.value.as_bytes()[..self.value.len().min(RECOGNISED_BYTES)]
    }

    fn advance(&self, mut matched: usize, byte: u8) -> usize {
        while self.value.as_bytes().get(matched) != Some(&byte) {
            if matched == 0 {
                return 0;
            }
            matched = self.fallbacks[matched];
        }
        matched + 1
    }

    fn printed(&self, text: &str, json: bool) -> Vec<Range<usize>> {
        let threshold = if json && self.whole_in_json {
            self.value.len()
        } else {
            self.start().len()
        };
        let mut spans: Vec<(Range<usize>, usize)> = Vec::new();
        let mut matched = 0;
        for (at, byte) in text.bytes().enumerate() {
            matched = self.advance(matched, byte);
            if matched < threshold {
                continue;
            }
            let end = at + 1;
            let whole = if matched == self.value.len() { end } else { 0 };
            match spans.last_mut() {
                Some((last, complete)) if end - matched < last.end => {
                    last.end = end;
                    *complete = whole.max(*complete);
                }
                _ => spans.push((end - matched..end, whole)),
            }
        }
        spans
            .into_iter()
            .map(|(span, complete)| {
                let end = text.floor_char_boundary(span.end);
                let shown = &text[span.start..end];
                let slashes = shown.len() - shown.trim_end_matches('\\').len();
                span.start..complete.max(end - slashes % 2)
            })
            .collect()
    }
}

pub struct CredentialRedaction {
    known: Mutex<Known>,
}

struct Known {
    grant: ChannelDispatchGrant,
    patterns: Patterns,
    vibe_grant: Option<PathBuf>,
}

impl CredentialRedaction {
    pub fn new(grant: &ChannelDispatchGrant, refreshed: Option<&str>) -> Result<Self, String> {
        let patterns = Patterns::new(grant, refreshed)?;
        let grant = ChannelDispatchGrant {
            connectors: Vec::new(),
            git_hub_accounts: Vec::new(),
            ..grant.clone()
        };
        Ok(Self {
            known: Mutex::new(Known {
                grant,
                patterns,
                vibe_grant: None,
            }),
        })
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        self.known.lock().unwrap_or_else(PoisonError::into_inner)
    }

    #[must_use]
    pub fn grant(&self) -> ChannelDispatchGrant {
        self.known().grant.clone()
    }

    pub fn learn(&self, name: &str, token: &str) -> Result<(), String> {
        let mut known = self.known();
        let mut variables = known.grant.variables.iter();
        if variables.any(|variable| variable.secret && variable.value.as_str() == token) {
            return Ok(());
        }
        let mut grant = known.grant.clone();
        grant.variables.push(ChannelDispatchVariable {
            name: name.try_into().map_err(|error| format!("naming {name}: {error}"))?,
            secret: true,
            value: token.try_into().map_err(|error| format!("reading {name}: {error}"))?,
        });
        let patterns = Patterns::new(&grant, None)?;
        if let Some(path) = &known.vibe_grant {
            write_vibe_grant(path, &grant)?;
        }
        known.grant = grant;
        known.patterns = patterns;
        Ok(())
    }

    pub fn share_with_vibe(&self, path: &Path) -> Result<(), String> {
        let mut known = self.known();
        write_vibe_grant(path, &known.grant)?;
        known.vibe_grant = Some(path.to_path_buf());
        Ok(())
    }

    #[must_use]
    pub fn apply(&self, text: &str) -> String {
        self.known().patterns.apply(text)
    }

    pub fn mask_changed(&self, upper: &Path, merged: &Path, work: &Path, began: Timespec) -> Result<(), String> {
        self.known().patterns.mask_changed(upper, merged, work, began)
    }
}

struct Patterns {
    whole: AhoCorasick,
    starts: AhoCorasick,
    secrets: Vec<Secret>,
}

impl Patterns {
    fn new(grant: &ChannelDispatchGrant, refreshed: Option<&str>) -> Result<Self, String> {
        let mut secrets = Vec::new();
        {
            let mut add = |value: &str, name: &str| -> Result<(), String> {
                if value.chars().take(8).count() < 8 {
                    return Ok(());
                }
                let label = format!("[redacted {name}]");
                let json = serde_json::to_string(value).map_err(|error| error.to_string())?;
                let escaped = &json[1..json.len() - 1];
                secrets.push(Secret::new(value, &label, escaped != value));
                if escaped != value {
                    secrets.push(Secret::new(escaped, &label, false));
                }
                Ok(())
            };
            for variable in &grant.variables {
                if !variable.secret {
                    continue;
                }
                let name = variable.name.as_str();
                if name == OWNER_TOKENS {
                    for (_, token) in variable
                        .value
                        .split_whitespace()
                        .filter_map(|pair| pair.split_once('='))
                    {
                        add(token, name)?;
                    }
                } else {
                    add(&variable.value, name)?;
                }
            }
            let original = grant.credential_file.as_ref().map(|file| file.value.as_str());
            for file in original.into_iter().chain(refreshed) {
                let mut add = |value: &str| add(value, "CREDENTIAL_FILE");
                match serde_json::from_str(file) {
                    Ok(value) => collect_strings(&value, false, &mut add)?,
                    Err(_) => add(file)?,
                }
            }
        }
        Ok(Self {
            whole: finding(secrets.iter().map(|secret| secret.value.as_bytes()))?,
            starts: finding(secrets.iter().map(Secret::start))?,
            secrets,
        })
    }

    fn apply(&self, text: &str) -> String {
        if !self.starts.is_match(text) {
            return text.to_string();
        }
        let json = serde_json::from_str::<IgnoredAny>(text).is_ok();
        let mut spans: Vec<(Range<usize>, &str)> = self
            .secrets
            .iter()
            .flat_map(|secret| {
                secret
                    .printed(text, json)
                    .into_iter()
                    .map(|span| (span, secret.label.as_str()))
            })
            .collect();
        spans.sort_by_key(|(span, _)| (span.start, Reverse(span.end)));
        let mut redacted = String::with_capacity(text.len());
        let mut done = 0;
        for (span, label) in spans {
            if span.start >= done {
                redacted.push_str(&text[done..span.start]);
                redacted.push_str(label);
            }
            done = done.max(span.end);
        }
        redacted.push_str(&text[done..]);
        redacted
    }

    fn mask_changed(&self, upper: &Path, merged: &Path, work: &Path, began: Timespec) -> Result<(), String> {
        if self.secrets.is_empty() {
            return Ok(());
        }
        let mut pending = vec![Path::new("").to_path_buf()];
        let mut masked = HashSet::new();
        let mut buffer = vec![0; MASK_CHUNK + self.whole.max_pattern_len() - 1];
        let stars = vec![b'*'; buffer.len()];
        while let Some(directory) = pending.pop() {
            let upper_directory = upper.join(&directory);
            let merged_directory = merged.join(&directory);
            let scan_error = |error| {
                format!(
                    "listing changed credential files in {}: {error}",
                    merged_directory.display()
                )
            };
            let opened = openat2(
                CWD,
                &upper_directory,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
                ResolveFlags::NO_SYMLINKS,
            )
            .and_then(|fd| Dir::read_from(&fd).map(|entries| (fd, entries)));
            let (fd, mut entries) = match opened {
                Err(Errno::NOENT | Errno::NOTDIR | Errno::LOOP) if directory != Path::new("") => continue,
                opened => opened.map_err(scan_error)?,
            };
            for entry in &mut entries {
                let entry = entry.map_err(scan_error)?;
                let name = entry.file_name();
                if matches!(name.to_bytes(), b"." | b"..") {
                    continue;
                }
                let relative = directory.join(OsStr::from_bytes(name.to_bytes()));
                let path = merged.join(&relative);
                if path.starts_with(work) {
                    continue;
                }
                let metadata = match statat(&fd, name, AtFlags::SYMLINK_NOFOLLOW) {
                    Err(Errno::NOENT) => continue,
                    checked => checked
                        .map_err(|error| format!("checking changed credential file {}: {error}", path.display()))?,
                };
                match FileType::from_raw_mode(metadata.st_mode) {
                    FileType::Directory => pending.push(relative),
                    FileType::RegularFile
                        if (i128::from(metadata.st_ctime), i128::from(metadata.st_ctime_nsec))
                            >= (i128::from(began.tv_sec), i128::from(began.tv_nsec))
                            && (metadata.st_nlink == 1 || !masked.contains(&(metadata.st_dev, metadata.st_ino))) =>
                    {
                        let opened = openat2(
                            &fd,
                            name,
                            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
                            Mode::empty(),
                            ResolveFlags::NO_SYMLINKS,
                        );
                        let file = match opened {
                            Err(Errno::NOENT | Errno::NXIO | Errno::LOOP) => continue,
                            opened => opened.map_err(|error| {
                                format!("opening changed credential file {}: {error}", path.display())
                            })?,
                        };
                        let file = File::from(file);
                        let mask_error = |error| format!("masking credentials in {}: {error}", path.display());
                        let opened = file.metadata().map_err(mask_error)?;
                        if !opened.is_file() {
                            continue;
                        }
                        self.mask_file(&file, &mut buffer, &stars).map_err(mask_error)?;
                        if opened.nlink() > 1 {
                            masked.insert((opened.dev(), opened.ino()));
                        }
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    fn mask_file(&self, file: &File, buffer: &mut [u8], stars: &[u8]) -> io::Result<()> {
        let mut writable = None;
        let mut offset = 0;
        let mut filled = 0;
        loop {
            while filled < buffer.len() {
                let read = file.read_at(&mut buffer[filled..], offset + filled as u64)?;
                if read == 0 {
                    break;
                }
                filled += read;
            }
            let eof = filled < buffer.len();
            let cutoff = if eof { filled } else { MASK_CHUNK };
            let mut spans: Vec<Range<usize>> = self
                .whole
                .find_overlapping_iter(&buffer[..filled])
                .map(|found| found.range())
                .filter(|span| span.start < cutoff)
                .collect();
            spans.sort_unstable_by_key(|span| span.start);
            let mut spans = spans.into_iter().peekable();
            while let Some(mut span) = spans.next() {
                while let Some(next) = spans.next_if(|next| next.start <= span.end) {
                    span.end = span.end.max(next.end);
                }
                let writable = match &writable {
                    Some(writable) => writable,
                    None => writable.insert(
                        OpenOptions::new()
                            .read(true)
                            .write(true)
                            .custom_flags(libc::O_NONBLOCK)
                            .open(format!("/proc/self/fd/{}", file.as_raw_fd()))?,
                    ),
                };
                writable.write_all_at(&stars[..span.len()], offset + span.start as u64)?;
            }
            if eof {
                return Ok(());
            }
            buffer.copy_within(cutoff..filled, 0);
            filled -= cutoff;
            offset += cutoff as u64;
        }
    }
}

#[derive(Deserialize)]
struct VibeToolResult {
    tool_output: Value,
    tool_output_text: String,
}

fn write_vibe_grant(path: &Path, grant: &ChannelDispatchGrant) -> Result<(), String> {
    let grant = serde_json::to_string(grant).map_err(|error| format!("encoding the Vibe hook's grant: {error}"))?;
    let next = path.with_extension("next");
    write(&next, &grant)?;
    std::fs::rename(&next, path).map_err(|error| format!("replacing {}: {error}", path.display()))
}

pub fn install_vibe_hook(home: &Path) -> Result<(), String> {
    let plugin = home.join(".vibe/plugins/tumpel");
    let extension = plugin.join("ai.mistral.vibe");
    std::fs::create_dir_all(&extension).map_err(|error| format!("creating {}: {error}", extension.display()))?;
    for (path, text) in [
        (plugin.join("plugin.json"), VIBE_PLUGIN),
        (extension.join("hooks.toml"), VIBE_HOOKS),
    ] {
        std::fs::write(&path, text).map_err(|error| format!("writing {}: {error}", path.display()))?;
    }
    Ok(())
}

pub fn remove_vibe_hook_grant() -> Result<(), String> {
    match std::fs::remove_file(VIBE_HOOK_GRANT) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => {
            Err(format!("deleting the Vibe hook's grant {VIBE_HOOK_GRANT}: {error}"))
        }
        _ => Ok(()),
    }
}

pub fn vibe_post_tool(input: impl Read, grant: &Path) -> Result<Option<Value>, String> {
    let result: VibeToolResult =
        serde_json::from_reader(input).map_err(|error| format!("reading the Vibe tool result: {error}"))?;
    let grant = std::fs::read_to_string(grant).map_err(|error| format!("reading the Vibe hook's grant: {error}"))?;
    let grant = serde_json::from_str(&grant).map_err(|error| format!("decoding the Vibe hook's grant: {error}"))?;
    let redaction = CredentialRedaction::new(&grant, None)?;
    let text = redaction.apply(&result.tool_output_text);
    let output = result.tool_output.to_string();
    if text == result.tool_output_text && redaction.apply(&output) == output {
        return Ok(None);
    }
    Ok(Some(json!({"decision": "deny", "reason": text})))
}

fn collect_strings(
    value: &Value,
    secret: bool,
    add: &mut impl FnMut(&str) -> Result<(), String>,
) -> Result<(), String> {
    match value {
        Value::String(value) if secret => add(value)?,
        Value::Array(values) => {
            for value in values {
                collect_strings(value, secret, add)?;
            }
        }
        Value::Object(entries) => {
            for (key, value) in entries {
                let key = key.to_ascii_lowercase();
                let secret = secret || ["token", "key", "secret"].iter().any(|part| key.contains(part));
                collect_strings(value, secret, add)?;
            }
        }
        _ => {}
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::UnixListener;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use super::*;
    use rustix::fs::{renameat_with, RenameFlags};
    use rustix::time::{clock_gettime, ClockId};

    fn scratch(name: &str) -> PathBuf {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/credential-file-tests")
            .join(format!("{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn the_file_is_written_for_its_owner_only_and_replaces_one_left_behind() {
        let target = scratch("written").join(".codex/auth.json");
        write(&target, "old").expect("first write");
        std::fs::set_permissions(&target, std::fs::Permissions::from_mode(0o644)).expect("loosened");
        write(&target, r#"{"tokens":{}}"#).expect("second write");
        assert_eq!(
            std::fs::read_to_string(&target).ok().as_deref(),
            Some(r#"{"tokens":{}}"#)
        );
        let mode = std::fs::metadata(&target).map(|meta| meta.permissions().mode() & 0o777);
        assert_eq!(mode.ok(), Some(0o600));
    }

    #[test]
    fn a_rewritten_file_comes_back_once_and_is_deleted() {
        let target = scratch("rewritten").join("auth.json");
        write(&target, "first").expect("written");
        std::fs::write(&target, "refreshed").expect("the harness rewrites it");
        assert_eq!(take_changed(&target, "first"), Ok(Some("refreshed".to_string())));
        assert!(!target.exists(), "the file does not outlive the turn");
        assert_eq!(take_changed(&target, "first"), Ok(None));
    }

    #[test]
    fn an_unchanged_or_emptied_file_comes_back_as_nothing_and_is_deleted() {
        let target = scratch("unchanged").join("auth.json");
        write(&target, "same").expect("written");
        assert_eq!(take_changed(&target, "same"), Ok(None));
        assert!(!target.exists());
        write(&target, "same").expect("written");
        std::fs::write(&target, "\n").expect("emptied");
        assert_eq!(take_changed(&target, "same"), Ok(None));
        assert!(!target.exists());
    }

    #[test]
    fn a_variable_marked_not_secret_stays_readable() {
        let grant = serde_json::from_value(json!({
            "credentialHandoverId": "grant-1",
            "expiresAt": "2026-11-14T12:00:00+01:00",
            "connectors": [],
            "variables": [
                {"name": "DATABASE_URL", "value": "example-value"},
                {"name": "TUMPEL_SESSION_ID", "value": "session-id-123", "secret": false}
            ],
            "credentialFile": {"path": "auth", "value": "original-value"}
        }))
        .expect("grant");
        let redaction = CredentialRedaction::new(&grant, None).expect("redaction");
        assert_eq!(
            redaction.apply("url=example-value session=session-id-123"),
            "url=[redacted DATABASE_URL] session=session-id-123"
        );
    }

    #[test]
    fn a_credential_cut_off_by_the_command_that_printed_it_is_redacted() {
        let grant = serde_json::from_value(json!({
            "credentialHandoverId": "grant-1",
            "expiresAt": "2026-11-14T12:00:00+01:00",
            "connectors": [],
            "variables": [
                {"name": "TUMPEL_GITHUB_TOKENS", "value": "acme=header-of-every-token.acme umbrella=header-of-every-token.umbrella"},
                {"name": "ACCENTED", "value": "a-long-example-passphrase-é"},
                {"name": "QUOTED", "value": "another-example-passphrase-\"quoted\""},
                {"name": "OVERLAPPING", "value": "every-token.umb and more"},
                {"name": "REPEATING", "value": "abababababababababababab-end"},
                {"name": "BACKSLASHED", "value": "a-long-example-ending-in-a-backslash\\"}
            ]
        }))
        .expect("grant");
        let redaction = CredentialRedaction::new(&grant, None).expect("redaction");
        for (printed, redacted) in [
            (
                "umbrella=header-of-every-token.umbr\nHOME=/root",
                "umbrella=[redacted TUMPEL_GITHUB_TOKENS]\nHOME=/root",
            ),
            ("the header-of-every request", "the header-of-every request"),
            ("a-long-example-passphrase-è", "[redacted ACCENTED]è"),
            (
                r#"{"out":"another-example-passphrase-\nnext"}"#,
                r#"{"out":"[redacted QUOTED]\nnext"}"#,
            ),
            (
                r#"{"out":"another-example-passphrase-"}"#,
                r#"{"out":"[redacted QUOTED]"}"#,
            ),
            (
                "header-of-every-token.umb and more.",
                "[redacted TUMPEL_GITHUB_TOKENS].",
            ),
            ("abababababababababababababab-end ababab", "[redacted REPEATING] ababab"),
            (
                r"a-long-example-ending-in-a-backslash\ next",
                "[redacted BACKSLASHED] next",
            ),
        ] {
            assert_eq!(redaction.apply(printed), redacted);
        }
    }

    #[test]
    fn vibe_saves_a_tool_result_with_its_credentials_redacted() {
        let grant = tempfile::NamedTempFile::new().expect("grant file");
        std::fs::write(
            grant.path(),
            json!({
                "credentialHandoverId": "grant-1",
                "expiresAt": "2026-11-14T12:00:00+01:00",
                "connectors": [],
                "variables": [{"name": "DATABASE_URL", "value": "example-value"}]
            })
            .to_string(),
        )
        .expect("grant");
        let printed =
            r#"{"tool_output": {"stdout": "url=example-value"}, "tool_output_text": "stdout: url=example-value"}"#;
        assert_eq!(
            vibe_post_tool(printed.as_bytes(), grant.path()),
            Ok(Some(
                json!({"decision": "deny", "reason": "stdout: url=[redacted DATABASE_URL]"})
            ))
        );
        let failed = r#"{"tool_output": null, "tool_output_text": "no such file"}"#;
        assert_eq!(vibe_post_tool(failed.as_bytes(), grant.path()), Ok(None));
    }

    #[test]
    fn a_token_fetched_during_the_turn_is_redacted_and_reaches_the_vibe_hook_without_the_credentials_that_fetch_one() {
        let credential = "c".repeat(43);
        let grant = serde_json::from_value(json!({
            "credentialHandoverId": "grant-1",
            "expiresAt": "2026-11-14T12:00:00+01:00",
            "connectors": [{
                "connectorId": "tumpel",
                "url": "https://tumpel.example.com/mcp",
                "tokenUrl": "https://tumpel.example.com/token",
                "tokenCredential": credential
            }],
            "gitHubAccounts": [{
                "owner": "acme",
                "tokenUrl": "https://tumpel.example.com/acme",
                "tokenCredential": credential
            }],
            "variables": [{"name": "DATABASE_URL", "value": "example-value"}]
        }))
        .expect("grant");
        let directory = tempfile::tempdir().expect("hook directory");
        let hook = directory.path().join("hook.json");
        let redaction = CredentialRedaction::new(&grant, None).expect("redaction");
        redaction.share_with_vibe(&hook).expect("the hook's grant");

        redaction.learn("GITHUB_TOKEN", "ghs_fetched").expect("learned");
        redaction.learn("GITHUB_TOKEN", "ghs_fetched").expect("known already");

        assert_eq!(
            redaction.apply("example-value ghs_fetched"),
            "[redacted DATABASE_URL] [redacted GITHUB_TOKEN]"
        );
        let printed = r#"{"tool_output": null, "tool_output_text": "ghs_fetched"}"#;
        assert_eq!(
            vibe_post_tool(printed.as_bytes(), &hook),
            Ok(Some(json!({"decision": "deny", "reason": "[redacted GITHUB_TOKEN]"})))
        );
        assert!(!std::fs::read_to_string(&hook)
            .expect("the hook's grant")
            .contains(&credential));
        assert_eq!(redaction.grant().variables.len(), 2);
        let next = CredentialRedaction::new(&redaction.grant(), Some("refreshed-value")).expect("redaction");
        assert_eq!(
            next.apply("ghs_fetched refreshed-value"),
            "[redacted GITHUB_TOKEN] [redacted CREDENTIAL_FILE]"
        );
    }

    #[test]
    fn masks_changed_files_in_place_across_a_read_boundary() {
        let overlay = tempfile::tempdir().expect("overlay");
        let root = overlay.path();
        let home = root.join("home");
        std::fs::create_dir(&home).expect("harness home");
        let work = home.join("workspace");
        let unchanged = home.join("unchanged");
        std::fs::write(&unchanged, b"example-value").expect("old file");
        let old = std::fs::metadata(&unchanged).expect("old file metadata");
        let deadline = Instant::now() + Duration::from_secs(1);
        let began = loop {
            let now = clock_gettime(ClockId::RealtimeCoarse);
            if (now.tv_sec, now.tv_nsec) > (old.ctime(), old.ctime_nsec()) {
                break now;
            }
            assert!(Instant::now() < deadline, "the file clock advanced");
            std::thread::sleep(Duration::from_millis(1));
        };

        let grant = serde_json::from_value(json!({
            "credentialHandoverId": "grant-1",
            "expiresAt": "2026-11-14T12:00:00+01:00",
            "connectors": [],
            "variables": [
                {"name": "DATABASE_URL", "value": "example-value"},
                {"name": "OVERLAPPING", "value": "value-and-more"}
            ],
            "credentialFile": {"path": "auth", "value": "original-value"}
        }))
        .expect("grant");
        let redaction = CredentialRedaction::new(&grant, Some(r#"{"apiKey":"refreshed-value"}"#)).expect("redaction");
        let history = home.join("history.jsonl");
        std::fs::write(
            &history,
            b"{\"text\":\"example-value-and-more original-value refreshed-value\"}\n",
        )
        .expect("turn history");
        let binary = root.join("binary");
        let mut bytes = vec![0xff; MASK_CHUNK - 2];
        bytes.extend_from_slice(b"example-value\0");
        std::fs::write(&binary, &bytes).expect("binary data");
        std::fs::create_dir(&work).expect("working directory");
        std::fs::write(work.join("file"), b"example-value").expect("working file");
        std::os::unix::fs::symlink(work.join("file"), home.join("link")).expect("link to the working file");

        redaction.mask_changed(root, root, &work, began).expect("mask files");

        assert_eq!(
            std::fs::read(&history).expect("masked history"),
            b"{\"text\":\"********************** ************** ***************\"}\n"
        );
        bytes[MASK_CHUNK - 2..MASK_CHUNK + 11].fill(b'*');
        assert_eq!(std::fs::read(&binary).expect("masked binary"), bytes);
        assert_eq!(std::fs::read(&unchanged).expect("old file"), b"example-value");
        assert_eq!(
            std::fs::read(work.join("file")).expect("working file"),
            b"example-value"
        );
    }

    #[test]
    fn masks_changed_files_that_a_mount_made_during_the_turn_hides() {
        let upper = tempfile::tempdir().expect("upper directory");
        let merged = tempfile::tempdir().expect("root with the mount over var/lib/docker");
        let hidden = upper.path().join("var/lib/docker");
        let mounted = merged.path().join("var/lib/docker");
        std::fs::create_dir_all(hidden.join("image/vfs")).expect("directory on the box disk");
        std::fs::create_dir_all(&mounted).expect("directory in the mount");
        std::fs::write(hidden.join("image/vfs/repositories.json"), b"example-value").expect("file only on the disk");
        std::fs::write(hidden.join("engine-id"), b"example-value").expect("file on the disk");
        std::fs::write(mounted.join("engine-id"), b"example-value").expect("file in the mount");
        let grant = serde_json::from_value(json!({
            "credentialHandoverId": "grant-1",
            "expiresAt": "2026-11-14T12:00:00+01:00",
            "connectors": [],
            "variables": [{"name": "DATABASE_URL", "value": "example-value"}]
        }))
        .expect("grant");
        let redaction = CredentialRedaction::new(&grant, None).expect("redaction");
        let began = Timespec { tv_sec: 0, tv_nsec: 0 };

        let scanned = redaction.mask_changed(upper.path(), merged.path(), &merged.path().join("workspace"), began);

        assert_eq!(scanned, Ok(()));
        for (file, content) in [
            (hidden.join("image/vfs/repositories.json"), "*************"),
            (hidden.join("engine-id"), "*************"),
            (mounted.join("engine-id"), "example-value"),
        ] {
            assert_eq!(
                std::fs::read_to_string(&file).expect("file"),
                content,
                "{}",
                file.display()
            );
        }
    }

    #[test]
    fn skips_only_what_disappears_during_the_scan() {
        let grant = serde_json::from_value(json!({
            "credentialHandoverId": "grant-1",
            "expiresAt": "2026-11-14T12:00:00+01:00",
            "connectors": [],
            "variables": [{"name": "DATABASE_URL", "value": "example-value"}]
        }))
        .expect("grant");
        let redaction = CredentialRedaction::new(&grant, None).expect("redaction");
        let disk = tempfile::tempdir().expect("upper directory");
        let scan = |upper: &Path| {
            let began = Timespec { tv_sec: 0, tv_nsec: 0 };
            redaction.mask_changed(upper, upper, &upper.join("workspace"), began)
        };
        let at = |name: &str| disk.path().join(name);
        for directory in ["directory", "linked-directory"] {
            std::fs::create_dir(at(directory)).expect("directory");
        }
        for file in ["no-directory", "file", "linked-file"] {
            std::fs::write(at(file), b"example-value").expect("file");
        }
        for link in ["link-to-directory", "link-to-file"] {
            std::os::unix::fs::symlink("nowhere", at(link)).expect("link");
        }
        let _socket = UnixListener::bind(at("no-file")).expect("something that is no file");
        let scanned = AtomicBool::new(false);

        let failures: BTreeSet<String> = std::thread::scope(|scope| {
            scope.spawn(|| {
                while !scanned.load(Ordering::Relaxed) {
                    std::fs::create_dir(at("deleted")).expect("directory");
                    std::fs::write(at("deleted/file"), b"example-value").expect("file");
                    std::fs::remove_dir_all(at("deleted")).expect("directory and file deleted");
                    for (seen, replacement) in [
                        ("directory", "no-directory"),
                        ("linked-directory", "link-to-directory"),
                        ("file", "no-file"),
                        ("linked-file", "link-to-file"),
                    ] {
                        renameat_with(CWD, at(seen), CWD, at(replacement), RenameFlags::EXCHANGE).expect("replaced");
                    }
                }
            });
            let failures = (0..20_000).filter_map(|_| scan(disk.path()).err()).collect();
            scanned.store(true, Ordering::Relaxed);
            failures
        });

        assert_eq!(failures, BTreeSet::new());
        assert!(scan(&disk.path().join("missing")).is_err());
    }
}
