use std::path::Path;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use tokio::time::Instant;

use crate::pool::Disk;
use crate::usage::{disk, meminfo_kib, read};

pub const SAMPLE: Duration = Duration::from_secs(1);
pub const HOLD: Duration = Duration::from_secs(10);
pub const CALM: Duration = Duration::from_secs(60);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Health {
    Healthy,
    Holding(Instant),
    Tripped(Instant),
    Calm(Instant),
}

impl Health {
    #[must_use]
    pub fn observe(self, now: Instant, tripped: bool) -> Self {
        match (self, tripped) {
            (Self::Healthy, true) => Self::Holding(now),
            (Self::Holding(since), true) if now.duration_since(since) >= HOLD => Self::Tripped(since),
            (Self::Holding(_), false) => Self::Healthy,
            (Self::Tripped(_), false) => Self::Calm(now),
            (Self::Calm(_), true) => Self::Tripped(now),
            (Self::Calm(since), false) if now.duration_since(since) >= CALM => Self::Healthy,
            (health, _) => health,
        }
    }

    #[must_use]
    pub fn due(self, now: Instant) -> bool {
        matches!(self, Self::Tripped(since) if now.duration_since(since) >= HOLD)
    }

    #[must_use]
    pub fn acted(self, now: Instant) -> Self {
        match self {
            Self::Tripped(_) => Self::Tripped(now),
            health => health,
        }
    }

    #[must_use]
    pub fn deteriorated(self) -> bool {
        matches!(self, Self::Tripped(_) | Self::Calm(_))
    }
}

const SWAP_IN_PAGES_PER_SECOND: u64 = 1000;
const MEMORY_FULL_AVG10: f64 = 5.0;

#[must_use]
pub fn disk_low(disk: Disk) -> bool {
    disk.free_mib * 10 < disk.total_mib
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Signal {
    MemoryLow,
    SwappingIn,
    MemoryStalled,
    DiskLow,
}

#[derive(Clone, Copy, Debug)]
pub struct Reading {
    pub at: Instant,
    pub memory_available_mib: u64,
    pub memory_total_mib: u64,
    pub swap_in_pages_per_second: u64,
    pub memory_full_avg10: f64,
    pub disk: Disk,
}

impl Reading {
    pub fn read(proc_dir: &Path, data_dir: &Path, at: Instant, swap_in_pages_per_second: u64) -> Result<Self> {
        let meminfo = read(&proc_dir.join("meminfo"), "the host's memory")?;
        Ok(Self {
            at,
            memory_available_mib: meminfo_kib(&meminfo, "MemAvailable")? / 1024,
            memory_total_mib: meminfo_kib(&meminfo, "MemTotal")? / 1024,
            swap_in_pages_per_second,
            memory_full_avg10: memory_full_avg10(proc_dir)
                .context("run the host on a Linux kernel with pressure stall information enabled")?,
            disk: disk(data_dir, &[], &[])?,
        })
    }

    #[must_use]
    pub fn named(&self, signals: &[Signal]) -> String {
        signals
            .iter()
            .map(|signal| match signal {
                Signal::MemoryLow => format!(
                    "MemAvailable at {} of {} MiB",
                    self.memory_available_mib, self.memory_total_mib
                ),
                Signal::SwappingIn => format!("swap-in at {} pages a second", self.swap_in_pages_per_second),
                Signal::MemoryStalled => format!("memory PSI full avg10 at {}", self.memory_full_avg10),
                Signal::DiskLow => format!("free disk at {} of {} MiB", self.disk.free_mib, self.disk.total_mib),
            })
            .collect::<Vec<_>>()
            .join(", ")
    }

    #[must_use]
    pub fn tripped(&self) -> Vec<Signal> {
        [
            (
                self.memory_available_mib * 10 < self.memory_total_mib,
                Signal::MemoryLow,
            ),
            (
                self.swap_in_pages_per_second > SWAP_IN_PAGES_PER_SECOND,
                Signal::SwappingIn,
            ),
            (self.memory_full_avg10 > MEMORY_FULL_AVG10, Signal::MemoryStalled),
            (disk_low(self.disk), Signal::DiskLow),
        ]
        .into_iter()
        .filter_map(|(holds, signal)| holds.then_some(signal))
        .collect()
    }
}

pub fn swapped_in_pages(proc_dir: &Path) -> Result<u64> {
    let path = proc_dir.join("vmstat");
    read(&path, "the pages swapped in")?
        .lines()
        .find_map(|line| line.strip_prefix("pswpin "))
        .and_then(|count| count.trim().parse().ok())
        .ok_or_else(|| anyhow!("{} has no pswpin count", path.display()))
}

fn memory_full_avg10(proc_dir: &Path) -> Result<f64> {
    let path = proc_dir.join("pressure/memory");
    read(&path, "the host's memory pressure")?
        .lines()
        .find_map(|line| line.strip_prefix("full "))
        .and_then(|fields| fields.split_whitespace().find_map(|field| field.strip_prefix("avg10=")))
        .and_then(|avg10| avg10.parse().ok())
        .ok_or_else(|| anyhow!("{} has no full avg10 value", path.display()))
}

#[cfg(test)]
mod tests {
    use std::path::Path;
    use std::time::Duration;

    use tokio::time::Instant;

    use super::{swapped_in_pages, Health, Reading, Signal};
    use crate::pool::Disk;

    fn observed(mut health: Health, start: Instant, seconds: std::ops::RangeInclusive<u64>, tripped: bool) -> Health {
        for second in seconds {
            health = health.observe(start + Duration::from_secs(second), tripped);
        }
        health
    }

    #[test]
    fn nine_seconds_of_trips_stay_healthy() {
        let start = Instant::now();

        let health = observed(Health::Healthy, start, 0..=9, true);

        assert_eq!(health, Health::Holding(start));
        assert!(!health.deteriorated());
        assert!(!health.due(start + Duration::from_secs(9)));
    }

    #[test]
    fn ten_seconds_of_trips_deteriorate_and_a_stop_is_due() {
        let start = Instant::now();

        let health = observed(Health::Healthy, start, 0..=10, true);

        assert_eq!(health, Health::Tripped(start));
        assert!(health.deteriorated());
        assert!(health.due(start + Duration::from_secs(10)));
    }

    #[test]
    fn a_calm_reading_while_holding_is_healthy_again() {
        let start = Instant::now();

        let health = observed(Health::Healthy, start, 0..=9, true).observe(start + Duration::from_secs(10), false);

        assert_eq!(health, Health::Healthy);
    }

    #[test]
    fn fifty_nine_seconds_of_calm_stay_deteriorated() {
        let start = Instant::now();
        let tripped = observed(Health::Healthy, start, 0..=10, true);

        let health = observed(tripped, start, 11..=70, false);

        assert_eq!(health, Health::Calm(start + Duration::from_secs(11)));
        assert!(health.deteriorated());
        assert!(!health.due(start + Duration::from_secs(70)));
    }

    #[test]
    fn sixty_seconds_of_calm_recover() {
        let start = Instant::now();
        let tripped = observed(Health::Healthy, start, 0..=10, true);

        let health = observed(tripped, start, 11..=71, false);

        assert_eq!(health, Health::Healthy);
        assert!(!health.deteriorated());
    }

    #[test]
    fn a_trip_while_calm_deteriorates_again_without_a_stop_due() {
        let start = Instant::now();
        let tripped = observed(Health::Healthy, start, 0..=10, true);
        let calm = observed(tripped, start, 11..=20, false);

        let health = calm.observe(start + Duration::from_secs(21), true);

        assert_eq!(health, Health::Tripped(start + Duration::from_secs(21)));
        assert!(!health.due(start + Duration::from_secs(30)));
        assert!(health.due(start + Duration::from_secs(31)));
    }

    #[test]
    fn after_a_stop_the_next_is_due_ten_seconds_later() {
        let start = Instant::now();
        let tripped = observed(Health::Healthy, start, 0..=10, true);

        let acted = tripped.acted(start + Duration::from_secs(10));
        let health = observed(acted, start, 11..=19, true);

        assert!(!health.due(start + Duration::from_secs(19)));
        assert!(observed(health, start, 20..=20, true).due(start + Duration::from_secs(20)));
    }

    #[test]
    fn memory_trips_under_a_tenth_of_total_and_not_at_it() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/pressure-tests/memory");
        if dir.exists() {
            std::fs::remove_dir_all(&dir).expect("clearing the last run");
        }
        std::fs::create_dir_all(dir.join("pressure")).expect("a proc directory");
        std::fs::write(
            dir.join("meminfo"),
            "MemTotal:       10240000 kB\nMemFree:          100000 kB\nMemAvailable:    1024000 kB\n",
        )
        .expect("meminfo");
        std::fs::write(dir.join("vmstat"), "pswpin 0\n").expect("vmstat");
        std::fs::write(
            dir.join("pressure/memory"),
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
        )
        .expect("pressure");

        let at = Reading::read(&dir, &dir, Instant::now(), 0).expect("a reading");
        assert_eq!((at.memory_available_mib, at.memory_total_mib), (1000, 10_000));
        assert!(!at.tripped().contains(&Signal::MemoryLow));

        std::fs::write(
            dir.join("meminfo"),
            "MemTotal:       10240000 kB\nMemFree:          100000 kB\nMemAvailable:    1022976 kB\n",
        )
        .expect("meminfo");
        let under = Reading::read(&dir, &dir, Instant::now(), 0).expect("a reading");
        assert!(under.tripped().contains(&Signal::MemoryLow));
    }

    #[test]
    fn memory_stall_trips_above_a_full_avg10_of_five_and_not_at_it() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/pressure-tests/stall");
        if dir.exists() {
            std::fs::remove_dir_all(&dir).expect("clearing the last run");
        }
        std::fs::create_dir_all(dir.join("pressure")).expect("a proc directory");
        std::fs::write(
            dir.join("meminfo"),
            "MemTotal:       10240000 kB\nMemAvailable:    5120000 kB\n",
        )
        .expect("meminfo");
        std::fs::write(dir.join("vmstat"), "pswpin 0\n").expect("vmstat");
        std::fs::write(
            dir.join("pressure/memory"),
            "some avg10=40.00 avg60=0.00 avg300=0.00 total=9\nfull avg10=5.00 avg60=0.00 avg300=0.00 total=9\n",
        )
        .expect("pressure");

        let at = Reading::read(&dir, &dir, Instant::now(), 0).expect("a reading");
        assert!(!at.tripped().contains(&Signal::MemoryStalled));

        std::fs::write(
            dir.join("pressure/memory"),
            "some avg10=40.00 avg60=0.00 avg300=0.00 total=9\nfull avg10=5.01 avg60=0.00 avg300=0.00 total=9\n",
        )
        .expect("pressure");
        let above = Reading::read(&dir, &dir, Instant::now(), 0).expect("a reading");
        assert!(above.tripped().contains(&Signal::MemoryStalled));
    }

    #[test]
    fn swap_in_trips_above_a_thousand_pages_a_second_and_not_at_it() {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/pressure-tests/swap");
        if dir.exists() {
            std::fs::remove_dir_all(&dir).expect("clearing the last run");
        }
        std::fs::create_dir_all(dir.join("pressure")).expect("a proc directory");
        std::fs::write(
            dir.join("meminfo"),
            "MemTotal:       10240000 kB\nMemAvailable:    5120000 kB\n",
        )
        .expect("meminfo");
        std::fs::write(dir.join("vmstat"), "pgpgin 812\npswpin 48213\npswpout 90021\n").expect("vmstat");
        std::fs::write(
            dir.join("pressure/memory"),
            "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n",
        )
        .expect("pressure");

        assert_eq!(swapped_in_pages(&dir).expect("pswpin"), 48_213);
        let at = Reading::read(&dir, &dir, Instant::now(), 1000).expect("a reading");
        assert_eq!(at.tripped(), Vec::<Signal>::new());
        let above = Reading::read(&dir, &dir, Instant::now(), 1001).expect("a reading");
        assert_eq!(above.tripped(), vec![Signal::SwappingIn]);
    }

    #[test]
    fn disk_trips_under_a_tenth_free_and_not_at_it() {
        let reading = |free_mib| Reading {
            at: Instant::now(),
            memory_available_mib: 5000,
            memory_total_mib: 10_000,
            swap_in_pages_per_second: 0,
            memory_full_avg10: 0.0,
            disk: Disk {
                total_mib: 100_000,
                free_mib,
                written_mib: 0,
                suspended_mib: 0,
            },
        };
        assert_eq!(reading(10_000).tripped(), Vec::<Signal>::new());
        assert_eq!(reading(9999).tripped(), vec![Signal::DiskLow]);
    }
}
