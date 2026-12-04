use std::ffi::CString;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::{Path, PathBuf};

use tokio::io::unix::AsyncFd;
use tokio::io::Interest;
use tokio::sync::watch;
use tokio::task::AbortHandle;

pub struct OomWatch {
    path: PathBuf,
    baseline: u64,
    seen: watch::Receiver<u64>,
    task: AbortHandle,
}

impl Drop for OomWatch {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub fn events_of(pid: libc::pid_t, cgroups: &Path) -> Result<PathBuf, String> {
    let listed = std::fs::read_to_string(format!("/proc/{pid}/cgroup"))
        .map_err(|error| format!("reading the cgroup of Firecracker process {pid}: {error}"))?;
    let group = listed
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .ok_or_else(|| format!("Firecracker process {pid} runs in no cgroup v2 group"))?;
    Ok(cgroups.join(group.trim_start_matches('/')).join("memory.events.local"))
}

fn oom_kills(path: &Path) -> Result<u64, String> {
    let events = std::fs::read_to_string(path).map_err(|error| format!("reading {}: {error}", path.display()))?;
    events
        .lines()
        .find_map(|line| line.strip_prefix("oom_kill "))
        .ok_or_else(|| format!("{} counts no oom_kill", path.display()))?
        .parse()
        .map_err(|error| format!("{} counts oom_kill as no number: {error}", path.display()))
}

fn read_events(fd: &OwnedFd, buffer: &mut [u8]) -> std::io::Result<usize> {
    let read = unsafe { libc::read(fd.as_raw_fd(), buffer.as_mut_ptr().cast(), buffer.len()) };
    usize::try_from(read).map_err(|_| std::io::Error::last_os_error())
}

impl OomWatch {
    pub fn start(path: PathBuf) -> Result<Self, String> {
        let raw = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        if raw < 0 {
            return Err(format!(
                "starting an inotify instance: {}",
                std::io::Error::last_os_error()
            ));
        }
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let named = CString::new(path.as_os_str().as_bytes())
            .map_err(|error| format!("{} is no C path: {error}", path.display()))?;
        if unsafe { libc::inotify_add_watch(fd.as_raw_fd(), named.as_ptr(), libc::IN_MODIFY) } < 0 {
            return Err(format!(
                "watching {}: {}",
                path.display(),
                std::io::Error::last_os_error()
            ));
        }
        let baseline = oom_kills(&path)?;
        let events = unsafe { AsyncFd::register_with_interest(fd, Interest::READABLE) }
            .map_err(|error| format!("watching {}: {error}", path.display()))?;
        let (counted, seen) = watch::channel(baseline);
        let watched = path.clone();
        let task = tokio::spawn(async move {
            let mut buffer = [0_u8; 4096];
            loop {
                let Ok(mut ready) = events.readable().await else {
                    return;
                };
                match ready.try_io(|fd| read_events(fd.get_ref(), &mut buffer)) {
                    Err(_would_block) => continue,
                    Ok(Err(_)) => return,
                    Ok(Ok(_)) => {}
                }
                let Ok(count) = oom_kills(&watched) else {
                    return;
                };
                counted.send_if_modified(|seen| {
                    let rose = count > *seen;
                    *seen = (*seen).max(count);
                    rose
                });
            }
        });
        Ok(Self {
            path,
            baseline,
            seen,
            task: task.abort_handle(),
        })
    }

    pub fn killed(&self) -> bool {
        let seen = *self.seen.borrow();
        oom_kills(&self.path).map_or(seen, |count| count.max(seen)) > self.baseline
    }
}

#[cfg(test)]
mod tests {
    use super::OomWatch;

    #[tokio::test]
    async fn an_oom_kill_in_the_watched_scope_is_kept_after_the_scope_is_collected() {
        let dir = std::env::temp_dir().join(format!("tumpel-oom-own-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a temp dir");
        let events = dir.join("memory.events.local");
        std::fs::write(&events, "low 0\nhigh 0\nmax 3\noom 1\noom_kill 1\noom_group_kill 0\n").expect("events");
        let mut watch = OomWatch::start(events.clone()).expect("a watch");
        assert!(!watch.killed());
        std::fs::write(&events, "low 0\nhigh 0\nmax 4\noom 2\noom_kill 2\noom_group_kill 0\n").expect("events");
        watch.seen.changed().await.expect("the watch saw the change");
        std::fs::remove_file(&events).expect("the scope is collected");
        assert!(watch.killed());
    }

    #[tokio::test]
    async fn an_oom_kill_in_another_scope_is_not_this_box_s() {
        let dir = std::env::temp_dir().join(format!("tumpel-oom-other-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("a temp dir");
        let own = dir.join("own");
        let other = dir.join("other");
        std::fs::write(&own, "oom 0\noom_kill 0\n").expect("events");
        std::fs::write(&other, "oom 0\noom_kill 0\n").expect("events");
        let watch = OomWatch::start(own.clone()).expect("a watch");
        std::fs::write(&other, "oom 1\noom_kill 1\n").expect("events");
        std::fs::write(&own, "oom 1\noom_kill 0\n").expect("events");
        assert!(!watch.killed());
    }
}
