use std::collections::HashSet;
use std::ffi::OsStr;
use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use aho_corasick::{AhoCorasick, Match};
use ring::digest::{Context, SHA256};
use rustix::fs::{openat2, statat, AtFlags, Dir, FileType, Mode, OFlags, ResolveFlags, CWD};
use rustix::time::Timespec;
use serde_json::Value;
use tumpel_protocol::types::ChannelDispatchGrant;

const MODE: u32 = 0o600;
const MASK_CHUNK: usize = 64 * 1024;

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
    matcher: AhoCorasick,
    labels: Vec<String>,
}

impl CredentialRedaction {
    pub fn new(grant: &ChannelDispatchGrant, refreshed: Option<&str>) -> Result<Self, String> {
        let mut patterns = Vec::new();
        let mut labels = Vec::new();
        {
            let mut add = |value: &str, name: &str| -> Result<(), String> {
                if value.chars().take(8).count() < 8 {
                    return Ok(());
                }
                let label = format!("[redacted {name}]");
                let json = serde_json::to_string(value).map_err(|error| error.to_string())?;
                let escaped = &json[1..json.len() - 1];
                patterns.push(value.to_string());
                labels.push(label.clone());
                if escaped != value {
                    patterns.push(escaped.to_string());
                    labels.push(label);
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
        let matcher = AhoCorasick::builder()
            .match_kind(aho_corasick::MatchKind::LeftmostLongest)
            .build(patterns)
            .map_err(|error| format!("preparing credential redaction: {error}"))?;
        Ok(Self { matcher, labels })
    }

    #[must_use]
    pub fn apply(&self, text: &str) -> String {
        self.matcher.replace_all(text, &self.labels)
    }

    pub fn mask_changed(
        &self,
        upper: &Path,
        merged: &Path,
        work: &Path,
        stores: &[PathBuf],
        began: Timespec,
    ) -> Result<(), String> {
        if self.labels.is_empty() {
            return Ok(());
        }
        let stars = vec![b'*'; self.matcher.max_pattern_len()];
        let mut buffer = vec![0; MASK_CHUNK + self.matcher.max_pattern_len() - 1];
        let mut digests = Vec::new();
        visit_files(
            upper,
            merged,
            began,
            |path| !path.starts_with(work),
            |path| {
                let changed = overwrite(path, &self.matcher, |found| &stars[..found.len()], &mut buffer)?;
                if stores.iter().any(|store| path.starts_with(store)) {
                    rename_to_digest(path, &changed)?;
                    digests.extend(changed);
                }
                Ok(())
            },
        )?;
        while !digests.is_empty() {
            let (old, new): (Vec<String>, Vec<String>) = digests.drain(..).unzip();
            let matcher =
                AhoCorasick::new(old).map_err(|error| format!("preparing the digests of masked files: {error}"))?;
            let mut buffer = vec![0; MASK_CHUNK + matcher.max_pattern_len() - 1];
            visit_files(
                upper,
                merged,
                Timespec { tv_sec: 0, tv_nsec: 0 },
                |path| {
                    stores
                        .iter()
                        .any(|store| path.starts_with(store) || store.starts_with(path))
                },
                |path| {
                    let changed = overwrite(
                        path,
                        &matcher,
                        |found| new[found.pattern().as_usize()].as_bytes(),
                        &mut buffer,
                    )?;
                    rename_to_digest(path, &changed)?;
                    digests.extend(changed);
                    Ok(())
                },
            )?;
        }
        Ok(())
    }
}

fn visit_files(
    upper: &Path,
    merged: &Path,
    began: Timespec,
    selects: impl Fn(&Path) -> bool,
    mut visit: impl FnMut(&Path) -> Result<(), String>,
) -> Result<(), String> {
    let mut pending = vec![PathBuf::new()];
    let mut visited = HashSet::new();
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
            if !selects(&path) {
                continue;
            }
            let metadata = statat(&fd, name, AtFlags::SYMLINK_NOFOLLOW)
                .map_err(|error| format!("checking changed credential file {}: {error}", path.display()))?;
            match FileType::from_raw_mode(metadata.st_mode) {
                FileType::Directory => pending.push(relative),
                FileType::RegularFile
                    if (i128::from(metadata.st_ctime), i128::from(metadata.st_ctime_nsec))
                        >= (i128::from(began.tv_sec), i128::from(began.tv_nsec))
                        && (metadata.st_nlink == 1 || visited.insert((metadata.st_dev, metadata.st_ino))) =>
                {
                    visit(&path)?;
                }
                _ => {}
            }
        }
    }
    Ok(())
}

fn overwrite<'a>(
    path: &Path,
    matcher: &AhoCorasick,
    replacement: impl Fn(&Match) -> &'a [u8],
    buffer: &mut [u8],
) -> Result<Vec<(String, String)>, String> {
    let file = openat2(
        CWD,
        path,
        OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NONBLOCK,
        Mode::empty(),
        ResolveFlags::NO_SYMLINKS,
    )
    .map_err(|error| format!("opening changed credential file {}: {error}", path.display()))?;
    overwrite_file(&File::from(file), matcher, replacement, buffer)
        .map_err(|error| format!("masking credentials in {}: {error}", path.display()))
}

fn overwrite_file<'a>(
    file: &File,
    matcher: &AhoCorasick,
    replacement: impl Fn(&Match) -> &'a [u8],
    buffer: &mut [u8],
) -> io::Result<Vec<(String, String)>> {
    let mut changing = None;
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
        let mut consumed = cutoff;
        for found in matcher.find_iter(&buffer[..filled]) {
            if found.start() >= cutoff {
                break;
            }
            let (writable, _) = match &changing {
                Some(changing) => changing,
                None => changing.insert((
                    OpenOptions::new()
                        .read(true)
                        .write(true)
                        .custom_flags(libc::O_NONBLOCK)
                        .open(format!("/proc/self/fd/{}", file.as_raw_fd()))?,
                    digests(file)?,
                )),
            };
            writable.write_all_at(replacement(&found), offset + found.start() as u64)?;
            consumed = consumed.max(found.end());
        }
        if eof {
            let Some((_, old)) = changing else {
                return Ok(Vec::new());
            };
            return Ok(old
                .into_iter()
                .zip(digests(file)?)
                .filter(|(old, new)| old != new)
                .collect());
        }
        buffer.copy_within(consumed..filled, 0);
        filled -= consumed;
        offset += consumed as u64;
    }
}

fn digests(file: &File) -> io::Result<Vec<String>> {
    let mut context = Context::new(&SHA256);
    let mut buffer = vec![0; MASK_CHUNK];
    let mut last = None;
    let mut offset = 0;
    loop {
        let read = file.read_at(&mut buffer, offset)?;
        let Some((end, start)) = buffer[..read].split_last() else {
            break;
        };
        if let Some(last) = last.replace(*end) {
            context.update(&[last]);
        }
        context.update(start);
        offset += read as u64;
    }
    let without_newline = (last == Some(b'\n')).then(|| context.clone().finish());
    context.update(last.as_slice());
    Ok([Some(context.finish()), without_newline]
        .into_iter()
        .flatten()
        .map(|digest| crate::hex(digest.as_ref()))
        .collect())
}

fn rename_to_digest(path: &Path, changed: &[(String, String)]) -> Result<(), String> {
    let Some(name) = path.file_name().and_then(OsStr::to_str) else {
        return Ok(());
    };
    let Some((old, new)) = changed.iter().find(|(old, _)| name.contains(old.as_str())) else {
        return Ok(());
    };
    std::fs::rename(path, path.with_file_name(name.replace(old.as_str(), new)))
        .map_err(|error| format!("renaming masked file {}: {error}", path.display()))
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
    use std::time::{Duration, Instant};

    use super::*;
    use rustix::time::{clock_gettime, ClockId};
    use serde_json::json;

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
    fn a_masked_store_still_matches_the_digests_an_earlier_turn_recorded() {
        let overlay = tempfile::tempdir().expect("overlay");
        let root = overlay.path();
        let store = root.join("store");
        std::fs::create_dir(&store).expect("store");
        let sha256 = |body: &str| crate::hex(ring::digest::digest(&SHA256, body.as_bytes()).as_ref());
        let chunk = r#"["tok=example-value"]"#;
        let manifest = format!(r#"{{"chunks":["{}"]}}"#, sha256(chunk));
        let current = store.join("CURRENT");
        std::fs::write(store.join("manifest.json"), format!("{manifest}\n")).expect("manifest");
        std::fs::write(&current, sha256(&manifest)).expect("current");
        let earlier = std::fs::metadata(&current).expect("earlier turn");
        let began = loop {
            std::fs::write(store.join(format!("{}.json", sha256(chunk))), format!("{chunk}\n")).expect("chunk");
            let written = std::fs::metadata(store.join(format!("{}.json", sha256(chunk)))).expect("this turn");
            if (written.ctime(), written.ctime_nsec()) > (earlier.ctime(), earlier.ctime_nsec()) {
                break Timespec {
                    tv_sec: written.ctime(),
                    tv_nsec: written.ctime_nsec(),
                };
            }
        };
        let grant = serde_json::from_value(json!({
            "credentialHandoverId": "grant-1",
            "expiresAt": "2026-11-14T12:00:00+01:00",
            "connectors": [],
            "variables": [{"name": "DATABASE_URL", "value": "example-value"}]
        }))
        .expect("grant");

        CredentialRedaction::new(&grant, None)
            .expect("redaction")
            .mask_changed(root, root, &root.join("workspace"), std::slice::from_ref(&store), began)
            .expect("mask files");

        let chunk = r#"["tok=*************"]"#;
        let manifest = format!(r#"{{"chunks":["{}"]}}"#, sha256(chunk));
        assert_eq!(
            std::fs::read_to_string(store.join(format!("{}.json", sha256(chunk)))).ok(),
            Some(format!("{chunk}\n"))
        );
        assert_eq!(
            std::fs::read_to_string(store.join("manifest.json")).ok(),
            Some(format!("{manifest}\n"))
        );
        assert_eq!(std::fs::read_to_string(&current).ok(), Some(sha256(&manifest)));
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

        redaction
            .mask_changed(root, root, &work, &[], began)
            .expect("mask files");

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
