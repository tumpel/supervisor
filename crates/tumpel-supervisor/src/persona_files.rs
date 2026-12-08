use std::path::Path;

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use chrono::{DateTime, FixedOffset};
use ring::digest::{digest, SHA256};
use tokio::time::timeout_at;
use tumpel_api::types::{ChannelPersonaFileDownload, ChannelToolDownload, GuestPersonaFile, GuestTool, ToolLimit};

use crate::bounded::bounded;
use crate::lifecycle::remove_dir;
use crate::store::Store;

pub const DIR: &str = "persona-files";

struct Staged<'a>(&'a Path);

impl Drop for Staged<'_> {
    fn drop(&mut self) {
        if let Err(error) = remove_dir(self.0) {
            eprintln!("tumpel-supervisor: {error}");
        }
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes.iter().fold(String::with_capacity(64), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

fn sha256(bytes: &[u8]) -> String {
    hex(digest(&SHA256, bytes).as_ref())
}

async fn blob(
    store: &impl Store,
    dir: &Path,
    name: &str,
    wanted: &str,
    url: &str,
    expires_at: DateTime<FixedOffset>,
    size: u64,
) -> Result<Vec<u8>, String> {
    let staged = dir.join(wanted);
    let deadline = crate::lifecycle::instant_at(expires_at);
    timeout_at(deadline, store.download_bounded(url, &staged, Some(size)))
        .await
        .map_err(|_| {
            format!(
                "{name} did not download before its URL expired at {}; offer the turn again for a fresh URL",
                expires_at.to_rfc3339()
            )
        })?
        .map_err(|error| format!("{name} is unreadable: {error}"))?;
    let bytes = std::fs::read(&staged).map_err(|error| format!("reading {}: {error}", staged.display()))?;
    let actual_size = u64::try_from(bytes.len()).map_err(|error| error.to_string())?;
    if actual_size != size {
        return Err(format!(
            "{name} downloaded with {actual_size} bytes and the offer names {size}; upload it again"
        ));
    }
    let actual = sha256(&bytes);
    if actual != wanted {
        return Err(format!(
            "{name} downloaded with digest {actual}, and the offer names {wanted}; upload it again and register it by its own digest"
        ));
    }
    Ok(bytes)
}

#[derive(Default)]
pub struct Attachments {
    pub files: Vec<GuestPersonaFile>,
    pub tools: Vec<GuestTool>,
}

pub async fn fetch(
    store: &impl Store,
    dir: &Path,
    files: &[ChannelPersonaFileDownload],
    tools: &[ChannelToolDownload],
) -> Result<Attachments, String> {
    if tools.len() > usize::try_from(ToolLimit::TOOLS_PER_PERSONA).map_err(|error| error.to_string())? {
        return Err("the persona has too many tools".into());
    }
    let mut fetched = Attachments::default();
    if files.is_empty() && tools.is_empty() {
        return Ok(fetched);
    }
    std::fs::create_dir_all(dir).map_err(|error| format!("creating {}: {error}", dir.display()))?;
    let _staged = Staged(dir);
    for file in files {
        let name = format!("persona file {}", file.path);
        let bytes = blob(
            store,
            dir,
            &name,
            &file.digest,
            &file.download_url,
            file.download_expires_at,
            u64::try_from(file.size_bytes.0).map_err(|error| format!("{name} has an invalid size: {error}"))?,
        )
        .await?;
        fetched.files.push(GuestPersonaFile {
            content: bounded(&name, STANDARD.encode(bytes))?,
            digest: file.digest.clone(),
            path: file.path.clone(),
        });
    }
    let limit = u64::try_from(ToolLimit::VERSION_BYTES).map_err(|error| error.to_string())?;
    for tool in tools {
        let name = format!("tool {}", tool.name);
        let size = tool.size_bytes.0.get();
        if size > limit {
            return Err(format!(
                "{name} claims {size} bytes, above the {limit}-byte zip limit; upload a smaller zip"
            ));
        }
        let bytes = blob(
            store,
            dir,
            &name,
            &tool.digest,
            &tool.download_url,
            tool.download_expires_at,
            size,
        )
        .await?;
        fetched.tools.push(GuestTool {
            content: bounded(&name, STANDARD.encode(bytes))?,
            digest: tool.digest.clone(),
            name: tool.name.clone(),
        });
    }
    Ok(fetched)
}

#[cfg(test)]
mod tests;
