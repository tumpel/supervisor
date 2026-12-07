use std::path::Path;

use anyhow::{anyhow, Context, Result};
use tokio::time::Instant;

use crate::pool::Disk;
use crate::usage::{disk, meminfo_kib};

const SWAP_IN_PAGES_PER_SECOND: u64 = 1000;
const MEMORY_FULL_AVG10: f64 = 5.0;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Signal {
    MemoryLow,
    SwappingIn,
    MemoryStalled,
    DiskLow,
}

#[derive(Clone, Copy, Debug)]
pub struct Reading {
    #[expect(
        dead_code,
        reason = "the lifecycle reads when each reading was taken once it keeps health"
    )]
    pub at: Instant,
    pub memory_available_mib: u64,
    pub memory_total_mib: u64,
    pub swap_in_pages_per_second: u64,
    pub memory_full_avg10: f64,
    pub disk: Disk,
}

impl Reading {
    pub fn read(proc_dir: &Path, data_dir: &Path, at: Instant, swap_in_pages_per_second: u64) -> Result<Self> {
        let meminfo = read(proc_dir, "meminfo", "the host's memory")?;
        Ok(Self {
            at,
            memory_available_mib: meminfo_kib(&meminfo, "MemAvailable")? / 1024,
            memory_total_mib: meminfo_kib(&meminfo, "MemTotal")? / 1024,
            swap_in_pages_per_second,
            memory_full_avg10: memory_full_avg10(proc_dir)?,
            disk: disk(data_dir, &[])?,
        })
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
            (self.disk.free_mib * 10 < self.disk.total_mib, Signal::DiskLow),
        ]
        .into_iter()
        .filter_map(|(holds, signal)| holds.then_some(signal))
        .collect()
    }
}

pub fn swapped_in_pages(proc_dir: &Path) -> Result<u64> {
    let path = proc_dir.join("vmstat");
    read(proc_dir, "vmstat", "the pages swapped in")?
        .lines()
        .find_map(|line| line.strip_prefix("pswpin "))
        .and_then(|count| count.trim().parse().ok())
        .ok_or_else(|| anyhow!("{} has no pswpin count", path.display()))
}

fn memory_full_avg10(proc_dir: &Path) -> Result<f64> {
    let path = proc_dir.join("pressure/memory");
    read(proc_dir, "pressure/memory", "the host's memory pressure")?
        .lines()
        .find_map(|line| line.strip_prefix("full "))
        .and_then(|fields| fields.split_whitespace().find_map(|field| field.strip_prefix("avg10=")))
        .and_then(|avg10| avg10.parse().ok())
        .ok_or_else(|| anyhow!("{} has no full avg10 value", path.display()))
}

fn read(proc_dir: &Path, file: &str, what: &str) -> Result<String> {
    let path = proc_dir.join(file);
    std::fs::read_to_string(&path).with_context(|| {
        format!(
            "reading {} for {what} failed; run the host on a Linux kernel with pressure stall information enabled",
            path.display()
        )
    })
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use tokio::time::Instant;

    use super::{swapped_in_pages, Reading, Signal};
    use crate::pool::Disk;

    fn proc_dir(name: &str, meminfo: &str, vmstat: &str, pressure: Option<&str>) -> PathBuf {
        let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target/pressure-tests")
            .join(name);
        if dir.exists() {
            std::fs::remove_dir_all(&dir).expect("clearing the last run");
        }
        std::fs::create_dir_all(dir.join("pressure")).expect("a proc directory");
        std::fs::write(dir.join("meminfo"), meminfo).expect("meminfo");
        std::fs::write(dir.join("vmstat"), vmstat).expect("vmstat");
        if let Some(pressure) = pressure {
            std::fs::write(dir.join("pressure/memory"), pressure).expect("pressure");
        }
        dir
    }

    fn read(dir: &Path, swap_in_pages_per_second: u64) -> Reading {
        Reading::read(dir, dir, Instant::now(), swap_in_pages_per_second).expect("a reading")
    }

    #[test]
    fn memory_trips_under_a_tenth_of_total_and_not_at_it() {
        let calm = "some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n";
        let at = proc_dir(
            "memory-at",
            "MemTotal:       10240000 kB\nMemFree:          100000 kB\nMemAvailable:    1024000 kB\n",
            "pswpin 0\n",
            Some(calm),
        );
        let under = proc_dir(
            "memory-under",
            "MemTotal:       10240000 kB\nMemFree:          100000 kB\nMemAvailable:    1022976 kB\n",
            "pswpin 0\n",
            Some(calm),
        );
        let reading = read(&at, 0);
        assert_eq!((reading.memory_available_mib, reading.memory_total_mib), (1000, 10_000));
        assert!(!reading.tripped().contains(&Signal::MemoryLow));
        assert!(read(&under, 0).tripped().contains(&Signal::MemoryLow));
    }

    #[test]
    fn memory_stall_trips_above_a_full_avg10_of_five_and_not_at_it() {
        let meminfo = "MemTotal:       10240000 kB\nMemAvailable:    5120000 kB\n";
        let at = proc_dir(
            "stall-at",
            meminfo,
            "pswpin 0\n",
            Some("some avg10=40.00 avg60=0.00 avg300=0.00 total=9\nfull avg10=5.00 avg60=0.00 avg300=0.00 total=9\n"),
        );
        let above = proc_dir(
            "stall-above",
            meminfo,
            "pswpin 0\n",
            Some("some avg10=40.00 avg60=0.00 avg300=0.00 total=9\nfull avg10=5.01 avg60=0.00 avg300=0.00 total=9\n"),
        );
        assert!(!read(&at, 0).tripped().contains(&Signal::MemoryStalled));
        assert!(read(&above, 0).tripped().contains(&Signal::MemoryStalled));
    }

    #[test]
    fn swap_in_trips_above_a_thousand_pages_a_second_and_not_at_it() {
        let dir = proc_dir(
            "swap",
            "MemTotal:       10240000 kB\nMemAvailable:    5120000 kB\n",
            "pgpgin 812\npswpin 48213\npswpout 90021\n",
            Some("some avg10=0.00 avg60=0.00 avg300=0.00 total=0\nfull avg10=0.00 avg60=0.00 avg300=0.00 total=0\n"),
        );
        assert_eq!(swapped_in_pages(&dir).expect("pswpin"), 48_213);
        assert_eq!(read(&dir, 1000).tripped(), Vec::<Signal>::new());
        assert_eq!(read(&dir, 1001).tripped(), vec![Signal::SwappingIn]);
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
            },
        };
        assert_eq!(reading(10_000).tripped(), Vec::<Signal>::new());
        assert_eq!(reading(9999).tripped(), vec![Signal::DiskLow]);
    }
}
