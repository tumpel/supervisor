use std::collections::HashSet;
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::{self, Cursor, Read};
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Component, Path};

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use rustix::fs::{renameat_with, RenameFlags, CWD};
use tumpel_api::types::{GuestTool, ToolLimit};
use zip::{CompressionMethod, ZipArchive};

fn extract(bytes: &[u8], root: &Path) -> Result<(), String> {
    if bytes.len() > usize::try_from(ToolLimit::VERSION_BYTES).map_err(|error| error.to_string())? {
        return Err("the zip exceeds the compressed byte limit".into());
    }
    let mut zip = ZipArchive::new(Cursor::new(bytes)).map_err(|error| error.to_string())?;
    if zip.len() > usize::try_from(ToolLimit::ENTRIES_PER_VERSION).map_err(|error| error.to_string())? {
        return Err("the zip has too many entries".into());
    }
    zip.validate_header_consistency().map_err(|error| error.to_string())?;
    let mut paths = HashSet::new();
    let mut remaining = u64::try_from(ToolLimit::UNPACKED_BYTES).map_err(|error| error.to_string())?;
    let mut has_bin = false;
    for index in 0..zip.len() {
        let mut entry = zip.by_index(index).map_err(|error| error.to_string())?;
        let name = entry.name().map_err(|error| error.to_string())?;
        let components = Path::new(name.as_ref()).components();
        if name.contains(['\\', '\0'])
            || name.as_bytes().get(1) == Some(&b':')
            || components
                .clone()
                .any(|component| matches!(component, Component::RootDir | Component::ParentDir))
        {
            return Err("the zip names a path outside the tool directory".into());
        }
        let path = components.collect::<std::path::PathBuf>();
        if path.as_os_str().is_empty() || !paths.insert(path.clone()) {
            return Err(format!("the zip repeats or leaves empty the path {}", path.display()));
        }
        let directory = entry.is_dir();
        let mode = entry.unix_mode().unwrap_or_default();
        let kind = mode & libc::S_IFMT;
        let expected = if directory { libc::S_IFDIR } else { libc::S_IFREG };
        if kind != 0 && kind != expected {
            return Err(format!("the zip entry {} is a link or special file", path.display()));
        }
        if !matches!(
            entry.compression(),
            CompressionMethod::Stored | CompressionMethod::Deflated
        ) {
            return Err(format!(
                "the zip entry {} uses an unsupported compression method",
                path.display()
            ));
        }
        let target = root.join(&path);
        if directory {
            if entry.read(&mut [0]).map_err(|error| error.to_string())? != 0 {
                return Err(format!("the zip directory {} contains data", path.display()));
            }
            fs::create_dir_all(&target).map_err(|error| format!("creating {}: {error}", target.display()))?;
            continue;
        }
        let parent = target.parent().ok_or("the tool entry has no parent directory")?;
        fs::create_dir_all(parent).map_err(|error| format!("creating {}: {error}", parent.display()))?;
        let mut output = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600 | (mode & 0o111))
            .open(&target)
            .map_err(|error| format!("creating {}: {error}", target.display()))?;
        let written = io::copy(&mut entry.take(remaining + 1), &mut output)
            .map_err(|error| format!("extracting {}: {error}", path.display()))?;
        remaining = remaining
            .checked_sub(written)
            .ok_or("the zip exceeds the unpacked byte limit")?;
        has_bin |= path.starts_with("bin") && path.components().count() > 1;
    }
    if !has_bin {
        return Err("the zip has no file under bin/".into());
    }
    Ok(())
}

pub fn publish(state: &Path, tools: &[GuestTool]) -> Result<(), String> {
    if tools.len() > usize::try_from(ToolLimit::TOOLS_PER_PERSONA).map_err(|error| error.to_string())? {
        return Err("the persona has too many tools".into());
    }
    let installed = state.join("tools");
    let exists = match fs::symlink_metadata(&installed) {
        Ok(metadata) if metadata.is_dir() => true,
        Ok(_) => return Err(format!("{} is not a tool directory", installed.display())),
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(format!("reading {}: {error}", installed.display())),
    };
    if tools.is_empty() && !exists {
        return Ok(());
    }

    fs::create_dir_all(state).map_err(|error| format!("creating {}: {error}", state.display()))?;
    let staging_dir =
        tempfile::tempdir_in(state).map_err(|error| format!("staging tools in {}: {error}", state.display()))?;
    let ready = staging_dir.path().join("tools");
    DirBuilder::new()
        .mode(0o700)
        .create(&ready)
        .map_err(|error| format!("creating {}: {error}", ready.display()))?;
    for tool in tools {
        let root = ready.join(tool.name.as_str());
        fs::create_dir(&root).map_err(|error| format!("creating {}: {error}", root.display()))?;
        let result = STANDARD
            .decode(tool.content.as_bytes())
            .map_err(|error| error.to_string())
            .and_then(|bytes| extract(&bytes, &root));
        result.map_err(|error| format!("extracting tool {}: {error}; upload a valid tool zip", tool.name))?;
    }
    if exists {
        renameat_with(CWD, &ready, CWD, &installed, RenameFlags::EXCHANGE)
            .map_err(|error| format!("replacing {}: {error}", installed.display()))?;
    } else {
        fs::rename(&ready, &installed).map_err(|error| format!("publishing {}: {error}", installed.display()))?;
    }
    Ok(())
}

pub fn path(state: &Path, base: &str, tools: &[GuestTool]) -> String {
    tools.iter().fold(base.to_string(), |path, tool| {
        format!("{path}:{}/tools/{}/bin", state.display(), tool.name)
    })
}

#[cfg(test)]
mod tests;
