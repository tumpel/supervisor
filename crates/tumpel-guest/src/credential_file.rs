use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io::{self, Read, Write};
use std::ops::Range;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::Path;

use aho_corasick::Input;
use rustix::fs::{openat2, statat, AtFlags, Dir, FileType, Mode, OFlags, ResolveFlags, CWD};
use rustix::time::Timespec;
use serde::Deserialize;
use serde_json::{json, Value};
use tumpel_protocol::types::ChannelDispatchGrant;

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

pub const OWNER_TOKENS: &str = "TUMPEL_GITHUB_TOKENS";

pub struct CredentialRedaction {
    matcher: aho_corasick::AhoCorasick,
    secrets: Vec<(String, String)>,
}

impl CredentialRedaction {
    pub fn new(grant: &ChannelDispatchGrant, refreshed: Option<&str>) -> Result<Self, String> {
        let mut secrets = Vec::new();
        {
            let mut add = |value: &str, name: &str| -> Result<(), String> {
                if value.chars().take(8).count() < 8 {
                    return Ok(());
                }
                let label = format!("[redacted {name}]");
                let json = serde_json::to_string(value).map_err(|error| error.to_string())?;
                let escaped = &json[1..json.len() - 1];
                secrets.push((value.to_string(), label.clone()));
                if escaped != value {
                    secrets.push((escaped.to_string(), label));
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
        let matcher = aho_corasick::AhoCorasick::builder()
            .match_kind(aho_corasick::MatchKind::LeftmostLongest)
            .build(
                secrets
                    .iter()
                    .map(|(value, _)| &value.as_bytes()[..value.len().min(RECOGNISED_BYTES)]),
            )
            .map_err(|error| format!("preparing credential redaction: {error}"))?;
        Ok(Self { matcher, secrets })
    }

    #[must_use]
    pub fn apply(&self, text: &str) -> String {
        let mut redacted = String::with_capacity(text.len());
        let mut done = 0;
        while let Some((found, label)) = self.find(text.as_bytes(), done) {
            redacted.push_str(&text[done..found.start]);
            redacted.push_str(label);
            done = text.floor_char_boundary(found.end);
        }
        redacted.push_str(&text[done..]);
        redacted
    }

    fn find(&self, bytes: &[u8], from: usize) -> Option<(Range<usize>, &str)> {
        let found = self.matcher.find(Input::new(bytes).range(from..))?;
        let start = found.start();
        let recognised = (found.end(), self.secrets[found.pattern()].1.as_str());
        let (end, label) = self.secrets.iter().fold(recognised, |longest, (value, label)| {
            let shown = value.bytes().zip(&bytes[start..]).take_while(|(a, b)| a == *b).count();
            if start + shown > longest.0 {
                (start + shown, label.as_str())
            } else {
                longest
            }
        });
        Some((start..end, label))
    }

    pub fn mask_changed(&self, upper: &Path, merged: &Path, work: &Path, began: Timespec) -> Result<(), String> {
        let Some(longest) = self.secrets.iter().map(|(value, _)| value.len()).max() else {
            return Ok(());
        };
        let mut pending = vec![Path::new("").to_path_buf()];
        let mut masked = HashSet::new();
        let mut buffer = vec![0; MASK_CHUNK + longest - 1];
        let stars = vec![b'*'; longest];
        while let Some(directory) = pending.pop() {
            let upper_directory = upper.join(&directory);
            let merged_directory = merged.join(&directory);
            let scan_error = |error| {
                format!(
                    "listing changed credential files in {}: {error}",
                    merged_directory.display()
                )
            };
            let fd = openat2(
                CWD,
                &upper_directory,
                OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC,
                Mode::empty(),
                ResolveFlags::NO_SYMLINKS,
            )
            .map_err(scan_error)?;
            let mut entries = Dir::read_from(&fd).map_err(scan_error)?;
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
                let metadata = statat(&fd, name, AtFlags::SYMLINK_NOFOLLOW)
                    .map_err(|error| format!("checking changed credential file {}: {error}", path.display()))?;
                match FileType::from_raw_mode(metadata.st_mode) {
                    FileType::Directory => pending.push(relative),
                    FileType::RegularFile
                        if (i128::from(metadata.st_ctime), i128::from(metadata.st_ctime_nsec))
                            >= (i128::from(began.tv_sec), i128::from(began.tv_nsec))
                            && (metadata.st_nlink == 1 || masked.insert((metadata.st_dev, metadata.st_ino))) =>
                    {
                        let file = openat2(
                            CWD,
                            &path,
                            OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
                            Mode::empty(),
                            ResolveFlags::NO_SYMLINKS,
                        )
                        .map_err(|error| format!("opening changed credential file {}: {error}", path.display()))?;
                        self.mask_file(&File::from(file), &mut buffer, &stars)
                            .map_err(|error| format!("masking credentials in {}: {error}", path.display()))?;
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
            let mut masked = 0;
            while let Some((found, _)) = self
                .find(&buffer[..filled], masked)
                .filter(|(found, _)| found.start < cutoff)
            {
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
                writable.write_all_at(&stars[..found.len()], offset + found.start as u64)?;
                masked = found.end;
            }
            if eof {
                return Ok(());
            }
            let consumed = cutoff.max(masked);
            buffer.copy_within(consumed..filled, 0);
            filled -= consumed;
            offset += consumed as u64;
        }
    }
}

#[derive(Deserialize)]
struct VibeToolResult {
    tool_output: Value,
    tool_output_text: String,
}

pub fn install_vibe_hook(home: &Path, grant: &ChannelDispatchGrant) -> Result<(), String> {
    let grant = ChannelDispatchGrant {
        connectors: Vec::new(),
        ..grant.clone()
    };
    let grant = serde_json::to_string(&grant).map_err(|error| format!("encoding the Vibe hook's grant: {error}"))?;
    write(Path::new(VIBE_HOOK_GRANT), &grant)?;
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
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::path::PathBuf;
    use std::time::{Duration, Instant};

    use super::*;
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
    fn a_credential_cut_off_by_the_command_that_printed_it_is_redacted_in_text_and_on_disk() {
        let grant = serde_json::from_value(json!({
            "credentialHandoverId": "grant-1",
            "expiresAt": "2026-11-14T12:00:00+01:00",
            "connectors": [],
            "variables": [
                {
                    "name": "TUMPEL_GITHUB_TOKENS",
                    "value": "acme=example-header-of-every-token.acme-claims.signature umbrella=example-header-of-every-token.umbrella-claims.signature"
                },
                {"name": "PASSPHRASE", "value": "a-long-example-passphrase-é"}
            ]
        }))
        .expect("grant");
        let redaction = CredentialRedaction::new(&grant, None).expect("redaction");
        assert_eq!(
            redaction.apply(
                "umbrella=example-header-of-every-token.umbrella-cl\nan example-header, a-long-example-passphrase-è"
            ),
            "umbrella=[redacted TUMPEL_GITHUB_TOKENS]\nan example-header, [redacted PASSPHRASE]è"
        );
        let overlay = tempfile::tempdir().expect("overlay");
        let root = overlay.path();
        let printed = root.join("printed");
        let before = "-".repeat(MASK_CHUNK - 30);
        std::fs::write(
            &printed,
            format!("{before}example-header-of-every-token.umbrella-cl\n{before}"),
        )
        .expect("tool output");
        let began = Timespec { tv_sec: 0, tv_nsec: 0 };

        redaction
            .mask_changed(root, root, &root.join("workspace"), began)
            .expect("mask files");

        assert_eq!(
            std::fs::read_to_string(&printed).expect("masked output"),
            format!("{before}{}\n{before}", "*".repeat(41))
        );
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
            "variables": [{"name": "DATABASE_URL", "value": "example-value"}],
            "credentialFile": {"path": "auth", "value": "original-value"}
        }))
        .expect("grant");
        let redaction = CredentialRedaction::new(&grant, Some(r#"{"apiKey":"refreshed-value"}"#)).expect("redaction");
        let history = home.join("history.jsonl");
        std::fs::write(
            &history,
            b"{\"text\":\"example-value original-value refreshed-value\"}\n",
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
            b"{\"text\":\"************* ************** ***************\"}\n"
        );
        bytes[MASK_CHUNK - 2..MASK_CHUNK + 11].fill(b'*');
        assert_eq!(std::fs::read(&binary).expect("masked binary"), bytes);
        assert_eq!(std::fs::read(&unchanged).expect("old file"), b"example-value");
        assert_eq!(
            std::fs::read(work.join("file")).expect("working file"),
            b"example-value"
        );
    }
}
