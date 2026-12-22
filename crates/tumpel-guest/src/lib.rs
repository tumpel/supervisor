pub mod codex_login;
pub mod credential_file;
pub mod disk;
pub mod setup_output;
pub mod snapshot;

use std::fmt;
use std::io::Read;
use std::path::Path;
use std::process::{Child, Output};
use std::sync::mpsc;
use std::time::Duration;

use ring::digest::{Context, SHA256};
use serde::de::DeserializeOwned;
use serde::Serialize;

pub const GUEST_PORT: u32 = 1024;
pub const READY_PORT: u32 = 1025;
pub const GUEST_CID: u32 = 3;
pub const MAX_FRAME: usize = 4 * 1024 * 1024;
pub const PERSONA_FILE_MEDIA_PROTOCOL: u32 = 18;
const KILL_GRACE: Duration = Duration::from_secs(2);

#[must_use]
pub fn persona_file_is_text(media_type: &tumpel_protocol::types::PersonaFileMediaType) -> bool {
    let media_type = media_type.as_str().to_ascii_lowercase();
    let Some((kind, subtype)) = media_type.split_once('/') else {
        return false;
    };
    kind == "text"
        || matches!(subtype, "json" | "xml")
        || subtype.ends_with("+json")
        || subtype.ends_with("+xml")
        || (kind == "application"
            && matches!(
                subtype,
                "javascript" | "ecmascript" | "yaml" | "toml" | "csv" | "x-www-form-urlencoded"
            ))
}

#[must_use]
pub fn tail(text: &str, limit: usize) -> &str {
    let start = text.len().saturating_sub(limit);
    let start = (start..text.len())
        .find(|index| text.is_char_boundary(*index))
        .unwrap_or(text.len());
    &text[start..]
}

#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut text, byte| {
            let _ = write!(text, "{byte:02x}");
            text
        })
}

/// # Errors
/// Fails when the file cannot be opened or read.
pub fn sha256_file(path: &Path) -> Result<String, String> {
    let mut file = std::fs::File::open(path).map_err(|error| format!("opening {}: {error}", path.display()))?;
    let mut context = Context::new(&SHA256);
    let mut buffer = vec![0_u8; 1 << 20];
    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|error| format!("reading {}: {error}", path.display()))?;
        let Some(bytes) = buffer.get(..read) else {
            return Err(format!("reading {} returned more than its buffer", path.display()));
        };
        if bytes.is_empty() {
            return Ok(hex(context.finish().as_ref()));
        }
        context.update(bytes);
    }
}

/// Waits for `child`, spawned with `process_group(0)`, and kills its whole group once `limit` passes.
/// Returns `None` when the group was killed, at most `KILL_GRACE` later: a descendant outside the group
/// can hold an output pipe open, and a background thread then finishes the wait.
///
/// # Errors
/// Fails when the child's process id is not a `pid_t` or waiting for it fails.
pub fn wait_within(child: Child, limit: Duration) -> Result<Option<Output>, String> {
    let (sender, events) = mpsc::channel();
    Ok(match wait_or_stop::<()>(child, limit, sender, &events)? {
        Some(Event::Exited(output)) => Some(output),
        _ => None,
    })
}

pub enum Event<S> {
    Exited(Output),
    Stopped(S),
}

/// Waits like `wait_within`, and also kills the group once another holder of `sender` sends `Stopped`.
///
/// # Errors
/// Fails when the child's process id is not a `pid_t` or waiting for it fails.
pub fn wait_or_stop<S: Send + 'static>(
    child: Child,
    limit: Duration,
    sender: mpsc::Sender<Result<Event<S>, String>>,
    events: &mpsc::Receiver<Result<Event<S>, String>>,
) -> Result<Option<Event<S>>, String> {
    let group = libc::pid_t::try_from(child.id()).map_err(|error| format!("the process id: {error}"))?;
    std::thread::spawn(move || {
        let exited = child.wait_with_output();
        let _ = sender.send(exited.map(Event::Exited).map_err(|error| error.to_string()));
    });
    let event = match events.recv_timeout(limit) {
        Ok(event) => Some(event?),
        Err(_) => None,
    };
    if matches!(event, Some(Event::Exited(_))) {
        return Ok(event);
    }
    unsafe { libc::kill(-group, libc::SIGKILL) };
    Ok(match events.recv_timeout(KILL_GRACE) {
        Ok(Ok(Event::Stopped(stop))) if event.is_none() => Some(Event::Stopped(stop)),
        _ => event,
    })
}

#[derive(Debug, PartialEq, Eq)]
pub enum FrameError {
    TooLarge(usize),
    Json(String),
}

impl fmt::Display for FrameError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TooLarge(size) => write!(
                f,
                "a frame of {size} bytes exceeds the {MAX_FRAME}-byte limit of the guest protocol"
            ),
            Self::Json(reason) => write!(
                f,
                "a frame does not match the guest protocol in supervisor.tsp: {reason}"
            ),
        }
    }
}

impl std::error::Error for FrameError {}

pub fn encode<T: Serialize>(message: &T) -> Result<Vec<u8>, FrameError> {
    let body = serde_json::to_vec(message).map_err(|error| FrameError::Json(error.to_string()))?;
    if body.len() > MAX_FRAME {
        return Err(FrameError::TooLarge(body.len()));
    }
    let length = u32::try_from(body.len()).map_err(|_| FrameError::TooLarge(body.len()))?;
    let mut frame = Vec::with_capacity(body.len() + 4);
    frame.extend_from_slice(&length.to_be_bytes());
    frame.extend_from_slice(&body);
    Ok(frame)
}

#[derive(Default)]
pub struct Decoder {
    buffer: Vec<u8>,
}

impl Decoder {
    pub fn push(&mut self, bytes: &[u8]) {
        self.buffer.extend_from_slice(bytes);
    }

    #[must_use]
    pub fn buffered(&self) -> &[u8] {
        &self.buffer
    }

    pub fn take<T: DeserializeOwned>(&mut self) -> Result<Option<T>, FrameError> {
        let Some(header) = self.buffer.first_chunk::<4>() else {
            return Ok(None);
        };
        let length = u32::from_be_bytes(*header) as usize;
        if length > MAX_FRAME {
            return Err(FrameError::TooLarge(length));
        }
        if self.buffer.len() < length + 4 {
            return Ok(None);
        }
        let body: Vec<u8> = self.buffer.drain(..length + 4).skip(4).collect();
        serde_json::from_slice(&body)
            .map(Some)
            .map_err(|error| FrameError::Json(error.to_string()))
    }
}

#[cfg(test)]
mod tests;

pub const UPDATE_REQUIRED: &str =
    "the control plane sent something this supervisor doesn't recognise; update the supervisor";

pub fn update_required() {
    eprintln!("{UPDATE_REQUIRED}");
}
