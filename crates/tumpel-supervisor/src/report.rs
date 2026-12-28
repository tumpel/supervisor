use std::io::{self, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::ExitCode;
use tokio::time::Instant;
use tumpel_guest::setup_output::{redacted, strip_ansi};
use tumpel_protocol::types::SupervisorHandover;

use crate::line::Line;
use crate::pressure::{swapped_in_pages, Reading};
use crate::run::start;
use crate::update::{BOXES_FILE, HANDOVER_FILE};
use crate::usage::PROC;
use crate::{dir, firecracker, guest_drive, lifecycle, line};

pub(crate) const CHANNEL_PROTOCOL_LINE: &str = "PASS channel protocol ";

pub fn report() -> ExitCode {
    match write_report(io::stdout().lock()) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) => {
            eprintln!("tumpel-supervisor: writing the report failed: {error}");
            ExitCode::FAILURE
        }
    }
}

fn write_report(mut out: impl Write) -> io::Result<bool> {
    let state = dir::supervisor_dir();
    let started = start();
    let runtime = started.as_ref().map(|started| &started.runtime);
    let unavailable = |_| "startup failed before the runtime settings could be checked".to_string();
    let mut passed = true;
    for (name, result) in [
        (
            "startup",
            started
                .as_ref()
                .map(|_| "host settings, host key and channel.json loaded")
                .map_err(ToString::to_string),
        ),
        (
            "memory controller",
            firecracker::memory_delegated(firecracker::own_uid()),
        ),
        (BOXES_FILE, read_boxes(&state.join(BOXES_FILE))),
        (HANDOVER_FILE, read_boxes(&state.join(HANDOVER_FILE))),
        (line::FILE, Line::new(state.join(line::FILE)).check()),
        ("guest drive", guest_drive::check()),
        (
            "image cache",
            runtime.map_err(unavailable).and_then(|runtime| {
                let cache = Path::new(&*runtime.image_cache_dir);
                std::fs::read_dir(cache).map_err(|error| format!("reading {} failed: {error}", cache.display()))?;
                guest_drive::check_writable(cache)
            }),
        ),
        (
            "Firecracker",
            runtime
                .map_err(unavailable)
                .and_then(|runtime| check_firecracker(Path::new(&*runtime.firecracker_path))),
        ),
        (
            "host pressure",
            runtime
                .map_err(unavailable)
                .and_then(|runtime| check_pressure(Path::new(PROC), Path::new(&*runtime.data_dir))),
        ),
    ] {
        match result {
            Ok(why) => writeln!(out, "PASS {name}: {why}")?,
            Err(why) => {
                passed = false;
                let why = redacted(&strip_ansi(&why)).replace(['\n', '\r'], " ");
                writeln!(out, "FAIL {name}: {why}")?;
            }
        }
    }
    writeln!(out, "{CHANNEL_PROTOCOL_LINE}{}", tumpel_channel::CHANNEL_VERSION)?;
    Ok(passed)
}

fn read_boxes(path: &Path) -> Result<&'static str, String> {
    let Some(record) = dir::read_json::<SupervisorHandover>(path, "SupervisorHandover")
        .map_err(|error| format!("{error:#}; restore a valid box record"))?
    else {
        return Ok("no saved record");
    };
    for handed in &record.boxes {
        lifecycle::decode_box(handed)
            .map_err(|error| format!("box {} has an invalid record: {error}", handed.box_id))?;
    }
    Ok("saved boxes decoded")
}

fn check_pressure(proc_dir: &Path, data_dir: &Path) -> Result<&'static str, String> {
    swapped_in_pages(proc_dir).map_err(|error| format!("{error:#}"))?;
    let reading = Reading::read(proc_dir, data_dir, Instant::now(), 0).map_err(|error| format!("{error:#}"))?;
    if reading.tripped().is_empty() {
        return Ok("memory, swap-in, memory pressure and disk read, none past its limit");
    }
    Ok("memory, swap-in, memory pressure and disk read, at least one past its limit")
}

fn check_firecracker(path: &Path) -> Result<&'static str, String> {
    let fix = "set firecrackerPath in runtime.json to an executable Firecracker binary";
    let metadata =
        std::fs::metadata(path).map_err(|error| format!("cannot read {}: {error}; {fix}", path.display()))?;
    if !metadata.is_file() || metadata.permissions().mode() & 0o111 == 0 {
        return Err(format!("{} is not an executable file; {fix}", path.display()));
    }
    Ok("configured binary is executable")
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::check_pressure;

    #[test]
    fn the_host_pressure_line_reads_the_proc_files_and_fails_without_memory_pressure() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/report-tests/pressure");
        if dir.exists() {
            std::fs::remove_dir_all(&dir).expect("clearing the last run");
        }
        std::fs::create_dir_all(dir.join("pressure")).expect("a proc directory");
        std::fs::write(
            dir.join("meminfo"),
            "MemTotal:       10240000 kB\nMemAvailable:    5120000 kB\n",
        )
        .expect("meminfo");
        std::fs::write(dir.join("vmstat"), "pswpin 48213\n").expect("vmstat");
        std::fs::write(
            dir.join("pressure/memory"),
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=6.50 avg60=0.00 avg300=0.00 total=0\n",
        )
        .expect("pressure");
        assert_eq!(
            check_pressure(&dir, &dir),
            Ok("memory, swap-in, memory pressure and disk read, at least one past its limit")
        );

        std::fs::remove_file(dir.join("pressure/memory")).expect("removing the pressure file");
        let failed = check_pressure(&dir, &dir).expect_err("the line fails");
        assert!(failed.contains("pressure/memory"), "{failed}");
    }
}
