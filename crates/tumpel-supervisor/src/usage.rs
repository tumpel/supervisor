use std::collections::BTreeSet;
use std::num::{NonZeroU32, NonZeroU64};
use std::os::unix::fs::{DirBuilderExt, MetadataExt};
use std::path::Path;

use anyhow::{anyhow, bail, Context, Result};
use tumpel_api::types::{HostArchitecture, HostDiskRoom, HostUsage};

use crate::firecracker::OVERLAY_DRIVE;
use crate::pool::{Disk, Held};

pub(crate) const PROC: &str = "/proc";

pub fn architecture() -> Result<HostArchitecture> {
    match std::env::consts::ARCH {
        "x86_64" => Ok(HostArchitecture::Amd64),
        "aarch64" => Ok(HostArchitecture::Arm64),
        other => bail!("this machine is {other}; tumpel hosts run on x86_64 or aarch64"),
    }
}

pub fn cpu_count() -> Result<NonZeroU32> {
    let count = std::thread::available_parallelism().context("counting the host's CPUs failed")?;
    NonZeroU32::new(u32::try_from(count.get()).unwrap_or(u32::MAX)).ok_or_else(|| anyhow!("the host reports no CPUs"))
}

pub(crate) fn read(path: &Path, what: &str) -> Result<String> {
    std::fs::read_to_string(path).with_context(|| format!("reading {} for {what} failed", path.display()))
}

pub(crate) fn meminfo_kib(meminfo: &str, field: &str) -> Result<u64> {
    meminfo
        .lines()
        .find_map(|line| line.strip_prefix(field)?.strip_prefix(':'))
        .and_then(|rest| rest.trim().trim_end_matches("kB").trim().parse::<u64>().ok())
        .ok_or_else(|| anyhow!("meminfo has no {field} line in kB"))
}

pub fn memory_bytes() -> Result<NonZeroU64> {
    let meminfo = read(&Path::new(PROC).join("meminfo"), "the host's memory")?;
    NonZeroU64::new(meminfo_kib(&meminfo, "MemTotal")? * 1024)
        .ok_or_else(|| anyhow!("{PROC}/meminfo reports no memory"))
}

fn written_blocks<'a>(sessions: &Path, drives: impl IntoIterator<Item = &'a str>) -> Result<u64> {
    let mut blocks = 0;
    for drive in drives {
        let drive = sessions.join(drive).join(OVERLAY_DRIVE);
        match std::fs::metadata(&drive) {
            Ok(metadata) => blocks += metadata.blocks(),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                return Err(error)
                    .with_context(|| format!("reading what the box disk {} holds failed", drive.display()))
            }
        }
    }
    Ok(blocks)
}

fn written_mib<S: AsRef<str>>(sessions: &Path, drives: &[S], suspended: &[S]) -> Result<(u64, u64)> {
    let live: BTreeSet<&str> = drives.iter().map(AsRef::as_ref).collect();
    let suspended: BTreeSet<&str> = suspended
        .iter()
        .map(AsRef::as_ref)
        .filter(|session| !live.contains(session))
        .collect();
    let live_blocks = written_blocks(sessions, live)?;
    let suspended_blocks = written_blocks(sessions, suspended)?;
    Ok((
        live_blocks.saturating_add(suspended_blocks) / 2048,
        suspended_blocks / 2048,
    ))
}

pub fn prepare_data_dir(data_dir: &Path) -> Result<Disk> {
    std::fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(data_dir)
        .with_context(|| {
            format!(
                "creating the data directory {} failed; set dataDir in runtime.json to a directory this user can write",
                data_dir.display()
            )
        })?;
    disk(data_dir, &[], &[])
}

pub fn disk(data_dir: &Path, drives: &[String], suspended: &[String]) -> Result<Disk> {
    let space = tumpel_guest::disk::space(data_dir).map_err(|error| anyhow!(error))?;
    let (written_mib, suspended_mib) = written_mib(&data_dir.join("sessions"), drives, suspended)?;
    Ok(Disk {
        total_mib: space.total_mib,
        free_mib: space.available_mib,
        written_mib,
        suspended_mib,
    })
}

fn load_averages(loadavg: &str) -> Result<[f64; 3]> {
    let loads: Vec<f64> = loadavg
        .split_whitespace()
        .take(3)
        .filter_map(|field| field.parse::<f64>().ok())
        .filter(|load| load.is_finite() && *load >= 0.0)
        .collect();
    <[f64; 3]>::try_from(loads).map_err(|_| {
        anyhow!("{PROC}/loadavg does not start with the one, five and fifteen minute load averages: {loadavg:?}")
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CpuTimes {
    busy: u64,
    total: u64,
}

impl CpuTimes {
    #[must_use]
    #[allow(clippy::cast_precision_loss)]
    pub fn busy_since(self, before: Self) -> Option<f64> {
        let total = self.total.checked_sub(before.total).filter(|total| *total > 0)?;
        let busy = self.busy.checked_sub(before.busy)?;
        Some(busy as f64 / total as f64)
    }
}

fn cpu_times(stat: &str) -> Result<CpuTimes> {
    let ticks: Vec<u64> = stat
        .lines()
        .find_map(|line| line.strip_prefix("cpu "))
        .map_or_else(Vec::new, |rest| {
            rest.split_whitespace()
                .take(8)
                .filter_map(|field| field.parse().ok())
                .collect()
        });
    let [user, nice, system, idle, iowait, irq, softirq, steal] =
        <[u64; 8]>::try_from(ticks).map_err(|_| anyhow!("{PROC}/stat has no cpu line with eight tick counts"))?;
    let busy = user + nice + system + irq + softirq + steal;
    Ok(CpuTimes {
        busy,
        total: busy + idle + iowait,
    })
}

pub struct HostStats {
    pub usage: HostUsage,
    pub disk_room: HostDiskRoom,
    pub boxes_warm: u32,
    pub memory_total_mib: u64,
    pub loads: [f64; 3],
    pub cpu: CpuTimes,
}

fn stats(boxes_warm: u32, disk: Disk, staging_mib: u64, held: &Held, procs: [&str; 3]) -> Result<HostStats> {
    let [meminfo, loadavg, stat] = procs;
    let loads = load_averages(loadavg)?;
    Ok(HostStats {
        boxes_warm,
        usage: HostUsage {
            load_average: loads[0],
            memory_available_mib: i64::try_from(meminfo_kib(meminfo, "MemAvailable")? / 1024).unwrap_or(i64::MAX),
            disk_budget_mib: i64::try_from(disk.budget_mib()).unwrap_or(i64::MAX),
            disk_held_mib: i64::try_from(disk.written_mib.saturating_sub(disk.suspended_mib) + held.disk_reserved_mib)
                .unwrap_or(i64::MAX),
            memory_budget_mib: i64::try_from(held.memory_budget_mib).unwrap_or(i64::MAX),
            memory_held_mib: i64::try_from(held.memory_held_mib).unwrap_or(i64::MAX),
            suspended_disk_mib: Some(i64::try_from(disk.suspended_mib).unwrap_or(i64::MAX)),
        },
        disk_room: HostDiskRoom {
            disk_available_mib: i64::try_from(disk.free_mib.saturating_sub(staging_mib)).unwrap_or(i64::MAX),
            disk_floor_mib: disk.floor_mib(),
        },
        memory_total_mib: meminfo_kib(meminfo, "MemTotal")? / 1024,
        loads,
        cpu: cpu_times(stat)?,
    })
}

pub fn sample(boxes_warm: u32, data_dir: &Path, staging_mib: u64, held: &Held) -> Result<HostStats> {
    let proc_dir = Path::new(PROC);
    let meminfo = read(&proc_dir.join("meminfo"), "the host's memory")?;
    let loadavg = read(&proc_dir.join("loadavg"), "the host's load")?;
    let stat = read(&proc_dir.join("stat"), "the host's CPU time")?;
    let disk = disk(data_dir, &held.drives, &held.suspended_drives)?;
    stats(boxes_warm, disk, staging_mib, held, [&meminfo, &loadavg, &stat])
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU32;
    use std::path::Path;

    use super::{cpu_times, disk, prepare_data_dir, stats, written_mib, Disk};
    use crate::pool::{Held, PoolExhausted, Size, TapPool};

    #[test]
    fn a_freshly_enrolled_host_without_a_data_directory_creates_it_and_reads_its_disk() {
        let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/usage-tests/fresh/tumpel-supervisor");
        if let Some(parent) = data.parent().filter(|parent| parent.exists()) {
            std::fs::remove_dir_all(parent).expect("clearing the last run");
        }
        assert!(
            disk(&data, &[], &[]).is_err(),
            "a host that never booted a box has no data directory yet"
        );
        let prepared = prepare_data_dir(&data).expect("the supervisor creates its data directory at start");
        assert!(prepared.total_mib > 0);
        assert_eq!(
            std::os::unix::fs::PermissionsExt::mode(&std::fs::metadata(&data).expect("the directory").permissions())
                & 0o777,
            0o700
        );
        assert!(disk(&data, &[], &[]).is_ok(), "the heartbeat reads its disk");
    }

    #[test]
    fn written_disk_counts_live_and_retained_suspended_drives_and_ignores_orphans() {
        let sessions = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/usage-tests/sessions");
        if sessions.exists() {
            std::fs::remove_dir_all(&sessions).expect("clearing the last run");
        }
        for (session, mib) in [("held", 3usize), ("suspended", 4), ("orphan", 5)] {
            std::fs::create_dir_all(sessions.join(session)).expect("a session directory");
            std::fs::write(
                sessions.join(session).join("overlay.ext4"),
                vec![1u8; mib * 1024 * 1024],
            )
            .expect("a drive");
        }
        assert_eq!(
            written_mib(&sessions, &["held", "booting"], &[]).expect("live written"),
            (3, 0)
        );
        assert_eq!(
            written_mib(&sessions, &["held", "booting"], &["suspended", "missing"]).expect("live and suspended"),
            (7, 4)
        );
        assert_eq!(
            written_mib(&sessions, &["held"], &["held", "suspended"]).expect("deduplicated"),
            (7, 4)
        );
        assert_eq!(
            written_mib(&sessions, &[], &["suspended"]).expect("suspended only"),
            (4, 4)
        );
    }

    const STAT: &str = "cpu  100 0 50 800 50 0 0 0 0 0\ncpu0 100 0 50 800 50 0 0 0 0 0\n";
    const LATER: &str = "cpu  160 0 70 880 70 0 0 0 0 0\ncpu0 160 0 70 880 70 0 0 0 0 0\n";

    #[test]
    fn stats_read_memory_in_mib_and_the_load_averages_from_captured_proc_files() {
        let disk = Disk {
            total_mib: 100_000,
            free_mib: 78_000,
            written_mib: 2000,
            suspended_mib: 0,
        };
        let held = Held {
            drives: Vec::new(),
            suspended_drives: Vec::new(),
            disk_reserved_mib: 8192,
            memory_budget_mib: 33_792,
            memory_held_mib: 6144,
        };
        let sampled = stats(
            0,
            disk,
            3000,
            &held,
            [include_str!("usage/meminfo"), include_str!("usage/loadavg"), STAT],
        )
        .expect("stats");
        assert_eq!(
            (
                sampled.usage.disk_budget_mib,
                sampled.usage.disk_held_mib,
                sampled.usage.suspended_disk_mib
            ),
            (70_000, 10_192, Some(0))
        );
        assert_eq!(
            (sampled.usage.memory_budget_mib, sampled.usage.memory_held_mib),
            (33_792, 6144)
        );
        assert_eq!(
            (
                sampled.disk_room.disk_available_mib,
                sampled.disk_room.disk_floor_mib.get()
            ),
            (75_000, 18_192)
        );
        assert_eq!(sampled.usage.memory_available_mib, 12_973_128 / 1024);
        assert_eq!(sampled.memory_total_mib, 16_375_664 / 1024);
        assert!((sampled.usage.load_average - 10.01).abs() < f64::EPSILON);
        assert_eq!(sampled.loads, [10.01, 6.83, 4.95]);
    }

    #[test]
    fn stats_split_live_and_suspended_disk_without_double_counting() {
        let disk = Disk {
            total_mib: 100_000,
            free_mib: 73_000,
            written_mib: 7000,
            suspended_mib: 5000,
        };
        let held = Held {
            drives: vec!["live".to_string()],
            suspended_drives: vec!["suspended".to_string()],
            disk_reserved_mib: 8192,
            memory_budget_mib: 33_792,
            memory_held_mib: 6144,
        };
        let sampled = stats(
            0,
            disk,
            3000,
            &held,
            [include_str!("usage/meminfo"), include_str!("usage/loadavg"), STAT],
        )
        .expect("stats");
        assert_eq!(
            (
                sampled.usage.disk_budget_mib,
                sampled.usage.disk_held_mib,
                sampled.usage.suspended_disk_mib
            ),
            (70_000, 10_192, Some(5000))
        );
    }

    #[test]
    fn suspended_disks_count_in_written_disk_usage_and_the_floor_check() {
        let data = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/usage-tests/suspended-floor");
        if data.exists() {
            std::fs::remove_dir_all(&data).expect("clearing the last run");
        }
        let session = data.join("sessions/suspended");
        std::fs::create_dir_all(&session).expect("a suspended session directory");

        let before = disk(&data, &[], &[]).expect("disk before suspended overlay");
        let room = before
            .free_mib
            .checked_sub(before.floor_mib().get())
            .filter(|room| *room >= 16)
            .expect("the test filesystem leaves room above its floor");
        let overlay = session.join("overlay.ext4");
        let bytes = vec![1u8; 16 * 1024 * 1024];
        let mut file = std::fs::File::create(&overlay).expect("a suspended drive");
        std::io::Write::write_all(&mut file, &bytes).expect("writing suspended bytes");
        file.sync_all().expect("flushing suspended bytes to the filesystem");
        drop(file);

        let after = disk(&data, &[], &["suspended".to_string()]).expect("disk after suspended overlay");
        assert_eq!((after.written_mib, after.suspended_mib), (16, 16));
        assert!(
            after.free_mib < before.free_mib,
            "writing a 16 MiB suspended overlay reduces measured free space: before={}, after={}",
            before.free_mib,
            after.free_mib
        );

        let held = Held {
            drives: Vec::new(),
            suspended_drives: vec!["suspended".to_string()],
            disk_reserved_mib: 0,
            memory_budget_mib: 33_792,
            memory_held_mib: 0,
        };
        let sampled = stats(
            0,
            after,
            0,
            &held,
            [include_str!("usage/meminfo"), include_str!("usage/loadavg"), STAT],
        )
        .expect("stats with suspended disk");
        assert_eq!(sampled.usage.disk_held_mib, 0);
        assert_eq!(sampled.usage.suspended_disk_mib, Some(16));
        assert_eq!(
            sampled.usage.disk_budget_mib,
            i64::try_from((after.free_mib + 16).saturating_sub(after.headroom_mib())).expect("budget")
        );
        assert_eq!(
            (
                sampled.disk_room.disk_available_mib,
                sampled.disk_room.disk_floor_mib.get()
            ),
            (
                i64::try_from(after.free_mib).expect("available"),
                after.floor_mib().get()
            )
        );

        let box_size = Size {
            memory_mib: NonZeroU32::new(4096).expect("4096"),
            disk_mib: NonZeroU32::new(32_768).expect("32768"),
        };
        let mut pool = TapPool::new(u64::MAX / 2, box_size);
        let mut remaining = room;
        let mut held_taps = Vec::new();
        let mut index = i32::from(crate::pool::TAP_POOL);
        while remaining > u64::from(crate::pool::BOX_DISK_RESERVE_MIB) {
            let take =
                u32::try_from(remaining.min(u64::from(crate::pool::BOX_DISK_RESERVE_MIB))).expect("reserve chunk");
            let chunk = Size {
                memory_mib: NonZeroU32::new(1).expect("1"),
                disk_mib: NonZeroU32::new(take).expect("positive chunk"),
            };
            held_taps.push(pool.claim_device(index, chunk).expect("reserving room up to the floor"));
            remaining -= u64::from(take);
            index += 1;
        }
        let requested = Size {
            memory_mib: NonZeroU32::new(1).expect("1"),
            disk_mib: NonZeroU32::new(u32::try_from(remaining).expect("remaining fits u32")).expect("positive reserve"),
        };
        let tap = pool
            .claim(requested, before)
            .expect("the host admits a box using the free space measured before the suspended overlay");
        pool.release(tap);
        assert_eq!(
            pool.claim(requested, after),
            Err(PoolExhausted::Disk {
                boxes: held_taps.len(),
                held_mib: pool.disk_reserved_mib(),
                disk: after,
                requested_mib: requested.disk_mib,
            })
        );
        for tap in held_taps {
            pool.release(tap);
        }
        std::fs::remove_dir_all(&data).expect("cleaning up the suspended floor test data");
    }

    #[test]
    fn cpu_busy_is_the_share_of_ticks_outside_idle_and_iowait_between_two_readings() {
        let before = cpu_times(STAT).expect("before");
        let after = cpu_times(LATER).expect("after");
        assert_eq!(after.busy_since(before), Some(80.0 / 180.0));
        assert_eq!(before.busy_since(before), None);
    }
}
