use std::ffi::CStr;
use std::fs::File;
use std::io::{Read, Write};
use std::num::NonZeroU32;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

use crate::memory::Confinement;
use serde_json::json;
use tumpel_api::types::{
    GuestClaudeSetupCode, GuestClaudeSetupFailed, GuestClaudeSetupFailedType, GuestClaudeSetupFailureReason,
    GuestClaudeSetupStart, GuestClaudeSetupStored, GuestClaudeSetupStoredType, GuestClaudeSetupUrl,
    GuestClaudeSetupUrlType, GuestHarness, GuestInput, GuestMessage,
};
use tumpel_guest::codex_login::{access_token_expiry, device_prompt, DevicePrompt};
use tumpel_guest::setup_output::{
    google_refusal, minted_token, printed_lines, redacted, refusal, sign_in_url, strip_ansi,
};
use tumpel_guest::{encode, tail, Decoder};

const COLUMNS: u16 = 4000;
const SETTLE: Duration = Duration::from_millis(500);
const ECHO_SETTLE_LIMIT: Duration = Duration::from_secs(3);
const DETAIL_TAIL: usize = 2048;
const WRITE_TIMEOUT: Duration = Duration::from_secs(30);
const CODEX: &str = "Codex";
const GEMINI: &str = "Gemini";
const ANTIGRAVITY: &str = "Antigravity";
const ANTIGRAVITY_LOGIN: [&str; 2] = ["acp", "--login"];
const GEMINI_SETTINGS: &str = r#"{"security":{"auth":{"selectedType":"oauth-personal"}}}"#;
const NO_BROWSER: [(&str, &str); 1] = [("NO_BROWSER", "true")];
const CODEX_LOGIN: [&str; 4] = ["-c", "cli_auth_credentials_store=\"file\"", "login", "--device-auth"];
const CLAUDE_LOGIN: [&str; 1] = ["setup-token"];

struct Terminal {
    child: Child,
    master: File,
    output: Receiver<Vec<u8>>,
    text: String,
}

impl Drop for Terminal {
    fn drop(&mut self) {
        if let Ok(pid) = libc::pid_t::try_from(self.child.id()) {
            unsafe { libc::kill(-pid, libc::SIGKILL) };
        }
        let _ = self.child.wait();
    }
}

impl Terminal {
    fn read(&mut self, wait: Duration) -> Result<bool, ()> {
        match self.output.recv_timeout(wait) {
            Ok(bytes) => {
                self.text.push_str(&strip_ansi(&String::from_utf8_lossy(&bytes)));
                Ok(true)
            }
            Err(RecvTimeoutError::Timeout) => Ok(false),
            Err(RecvTimeoutError::Disconnected) => Err(()),
        }
    }

    fn wait_for_exit(&mut self, deadline: Option<Instant>) -> Result<Option<bool>, String> {
        let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, self.child.id(), 0) };
        if raw < 0 {
            return Err(last_error("opening the sign-in process descriptor"));
        }
        let raw = i32::try_from(raw).map_err(|error| format!("opening the sign-in process descriptor: {error}"))?;
        let process = unsafe { OwnedFd::from_raw_fd(raw) };
        let mut event = libc::pollfd {
            fd: process.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        let timeout = deadline.map_or(-1, |end| {
            i32::try_from(end.saturating_duration_since(Instant::now()).as_millis()).unwrap_or(i32::MAX)
        });
        match unsafe { libc::poll(&raw mut event, 1, timeout) } {
            0 => return Ok(None),
            -1 => return Err(last_error("waiting for the sign-in CLI to exit")),
            _ => {}
        }
        if deadline.is_some_and(|end| Instant::now() >= end) {
            return Ok(None);
        }
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        let flags = libc::WEXITED | libc::WNOWAIT | libc::WNOHANG;
        if unsafe { libc::waitid(libc::P_PID, self.child.id(), &raw mut info, flags) } != 0 {
            return Err(last_error("waiting for the sign-in CLI to exit"));
        }
        if unsafe { info.si_pid() } == 0 {
            return Err("the sign-in process descriptor became readable before the CLI exited".to_string());
        }
        let success = info.si_code == libc::CLD_EXITED && unsafe { info.si_status() } == 0;
        if !success {
            let until = Instant::now() + SETTLE;
            let until = deadline.map_or(until, |end| until.min(end));
            while Instant::now() < until && self.read(until.saturating_duration_since(Instant::now())) == Ok(true) {}
        }
        Ok(Some(success))
    }

    fn tail(&self) -> String {
        redacted(tail(&self.text, DETAIL_TAIL))
    }
}

fn last_error(doing: &str) -> String {
    format!("{doing}: {}", std::io::Error::last_os_error())
}

fn open_pty() -> Result<(File, OwnedFd), String> {
    let master = unsafe { libc::posix_openpt(libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC) };
    if master < 0 {
        return Err(last_error("opening a pseudo-terminal"));
    }
    let master = unsafe { OwnedFd::from_raw_fd(master) };
    if unsafe { libc::grantpt(master.as_raw_fd()) } != 0 || unsafe { libc::unlockpt(master.as_raw_fd()) } != 0 {
        return Err(last_error("unlocking the pseudo-terminal"));
    }
    let mut name = [0 as libc::c_char; 128];
    if unsafe { libc::ptsname_r(master.as_raw_fd(), name.as_mut_ptr(), name.len()) } != 0 {
        return Err(last_error("naming the pseudo-terminal"));
    }
    let size = libc::winsize {
        ws_row: 50,
        ws_col: COLUMNS,
        ws_xpixel: 0,
        ws_ypixel: 0,
    };
    if unsafe { libc::ioctl(master.as_raw_fd(), libc::TIOCSWINSZ, &size) } != 0 {
        return Err(last_error("sizing the pseudo-terminal"));
    }
    let path = unsafe { CStr::from_ptr(name.as_ptr()) };
    let slave = unsafe { libc::open(path.as_ptr(), libc::O_RDWR | libc::O_NOCTTY | libc::O_CLOEXEC) };
    if slave < 0 {
        return Err(last_error("opening the pseudo-terminal's other end"));
    }
    Ok((File::from(master), unsafe { OwnedFd::from_raw_fd(slave) }))
}

fn spawn(
    config: &GuestHarness,
    confinement: &Confinement,
    arguments: &[&str],
    variables: &[(&str, &str)],
) -> Result<Terminal, String> {
    let program = config
        .command
        .first()
        .ok_or("the image's guest.json names no harness command")?;
    let (master, slave) = open_pty()?;
    let duplicate = |fd: &OwnedFd| {
        fd.try_clone()
            .map(Stdio::from)
            .map_err(|error| format!("sharing the pseudo-terminal: {error}"))
    };
    let environment = &config.environment;
    let mut command = Command::new(program);
    command
        .args(arguments)
        .env_clear()
        .env("PATH", &*environment.path)
        .env("HOME", &*environment.home)
        .env("LANG", &*environment.lang)
        .envs(
            config
                .fixed_variables
                .iter()
                .map(|variable| (variable.name.as_str(), variable.value.as_str())),
        )
        .envs(variables.iter().copied())
        .env("TERM", "xterm-256color")
        .current_dir(&*environment.home)
        .stdin(duplicate(&slave)?)
        .stdout(duplicate(&slave)?)
        .stderr(duplicate(&slave)?);
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() < 0 || libc::ioctl(0, libc::TIOCSCTTY, 0) < 0 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    confinement.apply(&mut command);
    let child = command
        .spawn()
        .map_err(|error| format!("starting {program} {}: {error}", arguments.join(" ")))?;
    drop(slave);
    let mut reader = master
        .try_clone()
        .map_err(|error| format!("reading the pseudo-terminal: {error}"))?;
    let (sender, output) = mpsc::channel();
    std::thread::spawn(move || {
        let mut buffer = vec![0u8; 16 * 1024];
        while let Ok(read) = reader.read(&mut buffer) {
            if read == 0 || sender.send(buffer[..read].to_vec()).is_err() {
                return;
            }
        }
    });
    Ok(Terminal {
        child,
        master,
        output,
        text: String::new(),
    })
}

fn send(stream: &mut File, message: impl Into<GuestMessage>) -> Result<(), String> {
    let frame = encode(&message.into()).map_err(|error| error.to_string())?;
    stream
        .write_all(&frame)
        .map_err(|error| format!("writing to the host: {error}"))
}

fn fail(
    stream: &mut File,
    start: &GuestClaudeSetupStart,
    reason: GuestClaudeSetupFailureReason,
    detail: String,
) -> Result<(), String> {
    send(
        stream,
        GuestClaudeSetupFailed {
            claude_setup_id: start.claude_setup_id.clone(),
            detail: detail
                .try_into()
                .map_err(|error| format!("the Claude setup failure detail: {error}"))?,
            reason,
            type_: GuestClaudeSetupFailedType::ClaudeSetupFailed,
        },
    )
}

fn await_url(terminal: &mut Terminal) -> Option<String> {
    loop {
        if let Some(url) = sign_in_url(&terminal.text) {
            return Some(url);
        }
        terminal.read(SETTLE).ok()?;
    }
}

fn await_code(stream: &mut File, decoder: &mut Decoder) -> Result<Option<GuestClaudeSetupCode>, String> {
    let mut buffer = vec![0u8; 16 * 1024];
    loop {
        if let Some(input) = decoder.take::<GuestInput>().map_err(|error| error.to_string())? {
            match input {
                GuestInput::ClaudeSetupCode(code) => return Ok(Some(code)),
                GuestInput::Unrecognised(_) => tumpel_guest::update_required(),
                _ => {}
            }
            continue;
        }
        let read = stream
            .read(&mut buffer)
            .map_err(|error| format!("reading from the host: {error}"))?;
        if read == 0 {
            return Ok(None);
        }
        decoder.push(&buffer[..read]);
    }
}

enum Minted {
    Token(String),
    Refused(String),
    TimedOut(Vec<String>),
    Exited,
}

fn await_token(terminal: &mut Terminal, from: usize, budget: Duration) -> Minted {
    let deadline = Instant::now() + budget;
    loop {
        let printed = terminal.text.get(from..).unwrap_or_default();
        if let Some(token) = minted_token(printed) {
            return Minted::Token(token);
        }
        if let Some(line) = refusal(printed) {
            return Minted::Refused(line);
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Minted::TimedOut(printed_lines(printed));
        }
        if terminal.read(SETTLE.min(left)).is_err() {
            return Minted::Exited;
        }
    }
}

fn signed_in(path: &str) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    let creds: serde_json::Value = serde_json::from_str(&text).ok()?;
    creds["refresh_token"]
        .as_str()
        .is_some_and(|token| !token.is_empty())
        .then_some(text)
}

fn await_creds(terminal: &mut Terminal, from: usize, path: &str, budget: Duration) -> Minted {
    let deadline = Instant::now() + budget;
    loop {
        let left = deadline.saturating_duration_since(Instant::now());
        let exited = terminal.read(SETTLE.min(left)).is_err();
        if let Some(creds) = signed_in(path) {
            return Minted::Token(creds);
        }
        let printed = terminal.text.get(from..).unwrap_or_default();
        if let Some(line) = google_refusal(printed) {
            return Minted::Refused(line);
        }
        if exited {
            return Minted::Exited;
        }
        if left.is_zero() {
            return Minted::TimedOut(printed_lines(printed));
        }
    }
}

fn antigravity_expiry(file: &str) -> Result<Option<String>, String> {
    let stored: serde_json::Value =
        serde_json::from_str(file).map_err(|_| "Antigravity wrote an unreadable credential file".to_string())?;
    if stored
        .pointer("/token/refresh_token")
        .and_then(serde_json::Value::as_str)
        .is_none_or(str::is_empty)
    {
        return Err("Antigravity wrote no refresh token".to_string());
    }
    Ok(None)
}

fn antigravity_signed_in(terminal: &mut Terminal, from: usize, deadline: Instant) -> Result<Option<Minted>, String> {
    Ok(Some(match terminal.wait_for_exit(Some(deadline))? {
        Some(true) => return Ok(None),
        Some(false)
            if terminal.text[from..]
                .lines()
                .any(|line| line.starts_with(r#"couldn't log in: token exchange failed: oauth2: "invalid_grant""#)) =>
        {
            Minted::Refused("Google rejected the authorization code.".to_string())
        }
        Some(false) => Minted::Exited,
        None => {
            while terminal.read(Duration::ZERO) == Ok(true) {}
            Minted::TimedOut(printed_lines(terminal.text.get(from..).unwrap_or_default()))
        }
    }))
}

fn mint_timed_out(name: &str, seconds: NonZeroU32, lines: &[String]) -> String {
    let printed = if lines.is_empty() {
        format!("{name} printed nothing after the code")
    } else {
        format!("{name} printed after the code: {}", lines.join(" / "))
    };
    format!("{name} minted no token within mintBudgetSeconds {seconds} of the code. {printed}; start the Claude setup again")
}

fn store(start: &GuestClaudeSetupStart, token: &str, expires_at: Option<&str>) -> Result<(), String> {
    let client = reqwest::blocking::Client::builder()
        .timeout(WRITE_TIMEOUT)
        .build()
        .map_err(|error| format!("building the HTTP client: {error}"))?;
    let answer = client
        .post(start.token_url.as_str())
        .bearer_auth(&*start.token_credential)
        .json(&match expires_at {
            Some(expires_at) => json!({ "tenantId": *start.tenant_id, "value": token, "expiresAt": expires_at }),
            None => json!({ "tenantId": *start.tenant_id, "value": token }),
        })
        .send()
        .map_err(|error| format!("POST {} failed: {}", start.token_url, error.without_url()))?;
    let status = answer.status();
    if status.is_success() {
        return Ok(());
    }
    let body = answer.text().unwrap_or_default();
    Err(format!(
        "POST {} answered {status}: {}",
        start.token_url,
        redacted(tail(&body, DETAIL_TAIL))
    ))
}

fn store_login_file(
    start: &GuestClaudeSetupStart,
    path: &str,
    name: &str,
    expiry: impl FnOnce(&str) -> Result<Option<String>, String>,
) -> Result<(), String> {
    let file = std::fs::read_to_string(path)
        .map_err(|error| format!("{name} signed in but its credential file is unreadable: {error}"))?;
    std::fs::remove_file(path).map_err(|error| format!("removing the {name} credential file: {error}"))?;
    let expires_at = expiry(&file)?;
    store(start, &file, expires_at.as_deref())
}

fn stored(stream: &mut File, start: &GuestClaudeSetupStart, written: Result<(), String>) -> Result<(), String> {
    match written {
        Ok(()) => send(
            stream,
            GuestClaudeSetupStored {
                claude_setup_id: start.claude_setup_id.clone(),
                type_: GuestClaudeSetupStoredType::ClaudeSetupStored,
            },
        ),
        Err(detail) => fail(
            stream,
            start,
            GuestClaudeSetupFailureReason::TokenNotStored,
            format!("{detail}; the token was discarded with the box, start the Claude setup again"),
        ),
    }
}

fn await_prompt(terminal: &mut Terminal) -> Option<DevicePrompt> {
    loop {
        if let Some(prompt) = device_prompt(&terminal.text) {
            return Some(prompt);
        }
        terminal.read(SETTLE).ok()?;
    }
}

fn auth_file(config: &GuestHarness) -> String {
    config
        .fixed_variables
        .iter()
        .find(|variable| variable.name.as_str() == "CODEX_HOME")
        .map_or_else(
            || format!("{}/.codex/auth.json", *config.environment.home),
            |home| format!("{}/auth.json", home.value.as_str()),
        )
}

fn codex(
    start: &GuestClaudeSetupStart,
    config: &GuestHarness,
    confinement: &Confinement,
    stream: &mut File,
) -> Result<(), String> {
    let mut terminal = match spawn(config, confinement, &CODEX_LOGIN, &[]) {
        Ok(terminal) => terminal,
        Err(detail) => return fail(stream, start, GuestClaudeSetupFailureReason::UrlNotPrinted, detail),
    };
    let Some(prompt) = await_prompt(&mut terminal) else {
        let detail = format!(
            "codex login --device-auth exited without printing a sign-in URL and code: {}",
            terminal.tail()
        );
        return fail(stream, start, GuestClaudeSetupFailureReason::UrlNotPrinted, detail);
    };
    let user_code = prompt
        .code
        .try_into()
        .map_err(|error| format!("the one-time code Codex printed: {error}"))?;
    send(
        stream,
        GuestClaudeSetupUrl {
            claude_setup_id: start.claude_setup_id.clone(),
            sign_in_url: prompt
                .url
                .try_into()
                .map_err(|error| format!("the sign-in URL Codex printed: {error}"))?,
            type_: GuestClaudeSetupUrlType::ClaudeSetupUrl,
            user_code: Some(user_code),
        },
    )?;
    if terminal.wait_for_exit(None)? != Some(true) {
        let detail = format!(
            "codex login --device-auth exited without signing in: {}; start the Codex sign-in again and enter the new code",
            terminal.tail()
        );
        return fail(stream, start, GuestClaudeSetupFailureReason::ClaudeCodeExited, detail);
    }
    drop(terminal);
    let path = auth_file(config);
    stored(
        stream,
        start,
        store_login_file(start, &path, "Codex", |text| {
            access_token_expiry(text)
                .map(Some)
                .map_err(|detail| format!("Codex signed in but {detail}"))
        }),
    )
}

pub fn run(
    start: &GuestClaudeSetupStart,
    config: &GuestHarness,
    confinement: &Confinement,
    stream: &mut File,
    decoder: &mut Decoder,
) -> Result<(), String> {
    if config.harness.as_str() == CODEX {
        return codex(start, config, confinement, stream);
    }
    let gemini = config.harness.as_str() == GEMINI;
    let antigravity = config.harness.as_str() == ANTIGRAVITY;
    let (name, program, arguments, variables): (_, _, &[&str], &[(&str, &str)]) = if gemini {
        ("Gemini CLI", "gemini", &[], &NO_BROWSER)
    } else if antigravity {
        ("Antigravity", "agy acp --login", &ANTIGRAVITY_LOGIN, &[])
    } else {
        ("Claude Code", "claude setup-token", &CLAUDE_LOGIN, &[])
    };
    let home = &*config.environment.home;
    let creds = format!("{home}/.gemini/oauth_creds.json");
    if gemini {
        let settings = format!("{home}/.gemini/settings.json");
        let written = std::fs::create_dir_all(format!("{home}/.gemini"))
            .and_then(|()| std::fs::write(&settings, GEMINI_SETTINGS));
        if let Err(error) = written {
            let detail = format!("writing {settings}: {error}");
            return fail(stream, start, GuestClaudeSetupFailureReason::UrlNotPrinted, detail);
        }
    }
    let mut terminal = match spawn(config, confinement, arguments, variables) {
        Ok(terminal) => terminal,
        Err(detail) => return fail(stream, start, GuestClaudeSetupFailureReason::UrlNotPrinted, detail),
    };
    let Some(url) = await_url(&mut terminal) else {
        let detail = format!("{program} exited without printing a sign-in URL: {}", terminal.tail());
        return fail(stream, start, GuestClaudeSetupFailureReason::UrlNotPrinted, detail);
    };
    send(
        stream,
        GuestClaudeSetupUrl {
            claude_setup_id: start.claude_setup_id.clone(),
            sign_in_url: url
                .try_into()
                .map_err(|error| format!("the sign-in URL {name} printed: {error}"))?,
            type_: GuestClaudeSetupUrlType::ClaudeSetupUrl,
            user_code: None,
        },
    )?;
    let Some(code) = await_code(stream, decoder)? else {
        return Ok(());
    };
    let budget = Duration::from_secs(u64::from(code.mint_budget_seconds.get()));
    let deadline = Instant::now() + budget;
    while Instant::now() < deadline && terminal.read(Duration::ZERO) == Ok(true) {}
    let from = terminal.text.len();
    terminal
        .master
        .write_all(code.code.as_bytes())
        .map_err(|error| format!("typing the code into {program}: {error}"))?;
    let settled_by = (Instant::now() + ECHO_SETTLE_LIMIT).min(deadline);
    while Instant::now() < settled_by
        && terminal.read(SETTLE.min(settled_by.saturating_duration_since(Instant::now()))) == Ok(true)
    {}
    terminal
        .master
        .write_all(b"\r")
        .map_err(|error| format!("pressing Enter in {program}: {error}"))?;
    let left = deadline.saturating_duration_since(Instant::now());
    let minted = if antigravity {
        let Some(minted) = antigravity_signed_in(&mut terminal, from, deadline)? else {
            drop(terminal);
            let path = format!("{home}/.gemini/antigravity-cli/antigravity-oauth-token");
            return stored(stream, start, store_login_file(start, &path, name, antigravity_expiry));
        };
        minted
    } else if gemini {
        await_creds(&mut terminal, from, &creds, left)
    } else {
        await_token(&mut terminal, from, left)
    };
    drop(terminal);
    let token = match minted {
        Minted::Token(token) => token,
        Minted::Refused(line) => {
            let detail = format!("{name} refused the code: {line} Start the Claude setup again, sign in at its new sign-in URL and paste the code that page shows");
            return fail(stream, start, GuestClaudeSetupFailureReason::CodeRejected, detail);
        }
        Minted::TimedOut(lines) => {
            let detail = mint_timed_out(name, code.mint_budget_seconds, &lines);
            return fail(stream, start, GuestClaudeSetupFailureReason::MintTimedOut, detail);
        }
        Minted::Exited => {
            let detail = format!("{name} exited without signing in; start a new sign-in");
            return fail(stream, start, GuestClaudeSetupFailureReason::ClaudeCodeExited, detail);
        }
    };
    let written = store(start, &token, None);
    if gemini {
        let _ = std::fs::remove_file(&creds);
    }
    stored(stream, start, written)
}

#[cfg(test)]
mod tests;
