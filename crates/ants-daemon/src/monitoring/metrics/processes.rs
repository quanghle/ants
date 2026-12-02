//! Sample the daemon and the direct harness processes on scrape, without a polling task or subprocess.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use ants_proto::UserId;

use super::{Ant, Exposition, Kind};
use crate::sync::MutexExt as _;

#[cfg(target_os = "linux")]
mod linux;
#[cfg(target_os = "macos")]
mod macos;
#[cfg(windows)]
mod windows;

#[cfg(target_os = "linux")]
use linux::read;
#[cfg(target_os = "macos")]
use macos::read;
#[cfg(windows)]
use windows::read;

pub(super) const SUPPORTED: bool = cfg!(any(target_os = "linux", target_os = "macos", windows));

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
fn read(_: u32) -> Option<Sample> {
    None
}

static LISTENERS: AtomicUsize = AtomicUsize::new(0);

/// Enable harness tracking while a metrics listener that reads processes is open.
pub(super) struct Tracking;

impl Tracking {
    pub(super) fn start() -> Self {
        LISTENERS.fetch_add(1, Ordering::Relaxed);
        Self
    }

    pub(super) fn active() -> bool {
        LISTENERS.load(Ordering::Relaxed) != 0
    }
}

impl Drop for Tracking {
    fn drop(&mut self) {
        LISTENERS.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy, Debug)]
struct Sample {
    /// The kernel's start time, compared only with samples of the same PID.
    born: u64,
    cpu: f64,
    rss: u64,
}

#[derive(Debug, Default)]
pub(crate) struct Processes(Mutex<Usage>);

#[derive(Debug, Default)]
struct Usage {
    cpu: f64,
    live: BTreeMap<u32, Sample>,
}

/// A direct harness process, registered until its owner releases it.
pub(crate) struct TrackedProcess {
    pid: u32,
    born: u64,
    processes: Arc<Processes>,
}

impl Drop for TrackedProcess {
    fn drop(&mut self) {
        let mut usage = self.processes.0.locked();
        if usage.live.get(&self.pid).is_some_and(|sample| sample.born == self.born) {
            usage.live.remove(&self.pid);
        }
    }
}

impl Processes {
    /// Register the child and capture its identity before its PID can be reused.
    pub(crate) fn track(self: &Arc<Self>, pid: u32) -> Option<TrackedProcess> {
        Some(self.register(pid, read(pid)?))
    }

    fn register(self: &Arc<Self>, pid: u32, sample: Sample) -> TrackedProcess {
        let mut usage = self.0.locked();
        usage.live.insert(pid, sample);
        usage.cpu += sample.cpu;
        TrackedProcess { pid, born: sample.born, processes: self.clone() }
    }

    fn measure(&self, read: impl Fn(u32) -> Option<Sample>) -> (f64, Option<u64>) {
        let pids: Vec<_> = self.0.locked().live.keys().copied().collect();
        let samples: Vec<_> = pids.into_iter().filter_map(|pid| read(pid).map(|s| (pid, s))).collect();
        let mut usage = self.0.locked();
        let mut rss = usage.live.is_empty().then_some(0u64);
        let Usage { cpu, live } = &mut *usage;
        for (pid, sample) in samples {
            if let Some(last) = live.get_mut(&pid).filter(|last| last.born == sample.born) {
                rss = Some(rss.unwrap_or_default().saturating_add(sample.rss));
                if sample.cpu > last.cpu {
                    *cpu += sample.cpu - last.cpu;
                    last.cpu = sample.cpu;
                }
            }
        }
        (*cpu, rss)
    }
}

pub(super) fn render(out: &mut Exposition, serving: &[(UserId, Arc<Ant>)]) {
    if !SUPPORTED {
        return;
    }
    if let Some(daemon) = read(std::process::id()) {
        out.single(
            "ants_daemon_cpu_seconds_total",
            Kind::Counter,
            "User and system CPU time of the daemon.",
            daemon.cpu,
        );
        out.single("ants_daemon_rss_bytes", Kind::Gauge, "Resident memory of the daemon, in bytes.", daemon.rss as f64);
    }
    let samples: Vec<_> = serving
        .iter()
        .map(|(ant, state)| (ant.as_str(), state.processes.get().map_or((0.0, Some(0)), |p| p.measure(read))))
        .collect();
    let cpu = "ants_harness_cpu_seconds_total";
    out.family(cpu, Kind::Counter, "Observed user and system CPU time of the ant's direct harness processes.");
    for (ant, (seconds, _)) in &samples {
        out.sample(cpu, &[("ant", ant)], *seconds);
    }
    let rss = "ants_harness_rss_bytes";
    out.family(rss, Kind::Gauge, "Sum of resident memory of the ant's sampled direct harness processes, in bytes.");
    for (ant, (_, bytes)) in samples {
        if let Some(bytes) = bytes {
            out.sample(rss, &[("ant", ant)], bytes as f64);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_retains_exited_harnesses_without_counting_reused_pids_or_stale_scrapes() {
        let processes = Arc::new(Processes::default());
        let sample = |born, cpu, rss| Sample { born, cpu, rss };
        let first = processes.register(10, sample(1, 0.5, 1000));
        let second = processes.register(11, sample(2, 1.0, 100));
        assert_eq!(
            processes.measure(|pid| match pid {
                10 => Some(sample(1, 2.0, 2000)),
                11 => Some(sample(2, 1.5, 200)),
                _ => None,
            }),
            (3.5, Some(2200))
        );
        assert_eq!(processes.measure(|pid| (pid == 10).then_some(sample(1, 1.0, 2000))), (3.5, Some(2000)));
        assert_eq!(processes.measure(|_| Some(sample(3, 5.0, 5000))), (3.5, None), "unrelated PIDs");
        let reused = processes.register(10, sample(3, 1.0, 3000));
        drop(first);
        drop(second);
        assert_eq!(processes.measure(|_| Some(sample(3, 2.0, 3000))), (5.5, Some(3000)));
        drop(reused);
        assert_eq!(processes.measure(|_| None), (5.5, Some(0)));
    }
}
