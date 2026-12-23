use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::{c_path, protect, victim, Confinement, Meter, Victim};

const SERVICE: &str = "system.slice/tumpel-guest.service";

fn scratch(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../target/guest-tests")
        .join(name);
    match std::fs::remove_dir_all(&dir) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => panic!("clearing {}: {error}", dir.display()),
        _ => {}
    }
    std::fs::create_dir_all(&dir).expect("the scratch directory is created");
    dir
}

fn fake_roots(name: &str, cgroup: &str, controllers: &str) -> (PathBuf, PathBuf) {
    let root = scratch(name);
    let proc_root = root.join("proc");
    let cgroup_root = root.join("cgroup");
    std::fs::create_dir_all(proc_root.join("self")).expect("the fake proc root is created");
    std::fs::write(proc_root.join("self/oom_score_adj"), "0").expect("the fake score is written");
    std::fs::write(proc_root.join("self/cgroup"), cgroup).expect("the fake cgroup is written");
    std::fs::create_dir_all(cgroup_root.join(SERVICE)).expect("the fake service cgroup is created");
    std::fs::write(cgroup_root.join(SERVICE).join("cgroup.controllers"), controllers)
        .expect("the fake controllers are written");
    (proc_root, cgroup_root)
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|error| panic!("reading {}: {error}", path.display()))
}

#[test]
fn the_agent_leaves_the_oom_killer_and_the_harness_gets_its_own_group_where_only_the_picked_process_dies() {
    let (proc_root, cgroup_root) = fake_roots("memory-group", &format!("0::/{SERVICE}\n"), "cpu memory pids\n");
    let confinement = protect(&proc_root, &cgroup_root, 4242).expect("the guest is protected");
    let own = cgroup_root.join(SERVICE);
    assert_eq!(read(&proc_root.join("self/oom_score_adj")), "-1000");
    assert_eq!(read(&own.join("agent/cgroup.procs")), "4242");
    assert_eq!(read(&own.join("cgroup.subtree_control")), "+memory");
    assert_eq!(
        confinement,
        Confinement::Group {
            score: c_path(&proc_root.join("self/oom_score_adj")).expect("a path"),
            procs: c_path(&own.join("harness/cgroup.procs")).expect("a path"),
        }
    );
}

#[test]
fn without_a_memory_controller_the_harness_only_gets_a_high_oom_score() {
    for (name, cgroup, controllers) in [
        ("memory-no-controller", format!("0::/{SERVICE}\n"), "cpu pids\n"),
        (
            "memory-no-unified",
            format!("4:memory:/{SERVICE}\n"),
            "cpu memory pids\n",
        ),
    ] {
        let (proc_root, cgroup_root) = fake_roots(name, &cgroup, controllers);
        let confinement = protect(&proc_root, &cgroup_root, 4242).expect("the guest is protected");
        assert_eq!(read(&proc_root.join("self/oom_score_adj")), "-1000", "{name}");
        assert!(!cgroup_root.join(SERVICE).join("harness").exists(), "{name}");
        assert_eq!(
            confinement,
            Confinement::Score {
                score: c_path(&proc_root.join("self/oom_score_adj")).expect("a path"),
            },
            "{name}"
        );
    }
}

#[test]
fn a_confined_child_joins_the_harness_group_with_score_500_before_it_runs() {
    let root = scratch("memory-child");
    let score = root.join("oom_score_adj");
    let procs = root.join("cgroup.procs");
    std::fs::write(&score, "-1000").expect("the fake score is written");
    std::fs::write(&procs, "").expect("the fake procs file is written");
    let confinement = Confinement::Group {
        score: c_path(&score).expect("a path"),
        procs: c_path(&procs).expect("a path"),
    };
    let mut command = Command::new("true");
    confinement.apply(&mut command);
    let status = command.status().expect("true runs");
    assert!(status.success());
    assert_eq!(read(&score), "500");
    assert_eq!(read(&procs), "0");
}

#[test]
fn the_latest_oom_kill_names_its_victim_whether_a_build_or_the_harness() {
    let build = "3,1520,8312450,-;Out of memory: Killed process 1234 (rustc) total-vm:812344kB, anon-rss:546012kB, file-rss:0kB, shmem-rss:0kB, UID:0 pgtables:1400kB oom_score_adj:500\n SUBSYSTEM=memory\n".to_string();
    let records = [
        "6,1500,8312000,-;rustc invoked oom-killer: gfp_mask=0x140cca(GFP_HIGHUSER_MOVABLE|__GFP_COMP), order=0, oom_score_adj=500\n".to_string(),
        build.clone(),
        "3,1521,8312455,-;Memory cgroup out of memory: Killed process 1100 (test-harness) total-vm:1200000kB, anon-rss:300000kB, file-rss:0kB, shmem-rss:0kB, UID:0 pgtables:900kB oom_score_adj:500\n".to_string(),
        "6,1522,8312460,-;virtio_blk virtio1: [vda] 4194304 512-byte logical blocks\n".to_string(),
    ];
    assert_eq!(
        victim(&records),
        Some(Victim {
            process: "test-harness".to_string(),
            line: "Memory cgroup out of memory: Killed process 1100 (test-harness) total-vm:1200000kB, anon-rss:300000kB, file-rss:0kB, shmem-rss:0kB, UID:0 pgtables:900kB oom_score_adj:500".to_string(),
        })
    );
    assert_eq!(
        victim(&[build]),
        Some(Victim {
            process: "rustc".to_string(),
            line: "Out of memory: Killed process 1234 (rustc) total-vm:812344kB, anon-rss:546012kB, file-rss:0kB, shmem-rss:0kB, UID:0 pgtables:1400kB oom_score_adj:500".to_string(),
        })
    );
}

#[test]
fn a_kernel_log_without_an_oom_kill_names_no_victim() {
    let records = [
        "6,1,100,-;Killed process 99 (sleep) by a signal\n".to_string(),
        "4,2,200,-;Out of memory: Killed process nope (rustc) total-vm:1kB\n".to_string(),
        "6,3,300,-;virtio_blk virtio1: [vda] 4194304 512-byte logical blocks\n".to_string(),
    ];
    assert_eq!(victim(&records), None);
}

fn write_meminfo(proc_root: &Path, text: &str) {
    let next = proc_root.join("meminfo.next");
    std::fs::write(&next, text).expect("the fake meminfo is written");
    std::fs::rename(&next, proc_root.join("meminfo")).expect("the fake meminfo is swapped in");
}

#[test]
fn the_memory_of_a_turn_is_its_highest_reading_without_the_file_cache() {
    let proc_root = scratch("memory-highest");
    write_meminfo(
        &proc_root,
        "MemTotal:        3067904 kB\nMemFree:          102400 kB\nMemAvailable:    2043904 kB\nCached:          1941504 kB\n",
    );
    let meter = Meter::start(proc_root.clone(), Duration::ZERO);
    let wait_for = |mib: u64| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while meter.highest_mib.load(Ordering::Relaxed) != mib {
            assert!(Instant::now() < deadline, "no reading of {mib} MiB");
            std::thread::yield_now();
        }
    };
    wait_for(1000);
    write_meminfo(&proc_root, "MemTotal: 3067904 kB\nMemAvailable: 507904 kB\n");
    wait_for(2500);
    for freed_mib in 1..=200 {
        let available = 507_904 + freed_mib * 1024;
        write_meminfo(
            &proc_root,
            &format!("MemTotal: 3067904 kB\nMemAvailable: {available} kB\n"),
        );
    }
    assert_eq!(meter.finish(), Ok(2500));
}

#[test]
fn a_reading_that_fails_leaves_the_turn_without_a_number() {
    let proc_root = scratch("memory-unreadable");
    write_meminfo(&proc_root, "MemTotal: 3067904 kB\n");
    let error = Meter::start(proc_root, Duration::ZERO).finish().expect_err("no number");
    assert!(error.ends_with("meminfo has no MemAvailable: line in kB"), "{error}");
}
