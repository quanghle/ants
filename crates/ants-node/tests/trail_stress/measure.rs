//! What the case measures: latencies as percentiles, and the test process's private memory, sampled in a thread of
//! its own, as `scripts/footprint.sh` reads a daemon's: RssAnon on Linux, the physical footprint on macOS.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Latencies of one kind.
#[derive(Debug, Default, Clone)]
pub struct Latencies(Vec<Duration>);

impl Latencies {
    pub fn push(&mut self, latency: Duration) {
        self.0.push(latency);
    }

    /// Add the samples of `other`.
    pub fn extend(&mut self, other: &Self) {
        self.0.extend_from_slice(&other.0);
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// The `p`th percentile, nearest rank; zero without samples.
    pub fn percentile(&self, p: f64) -> Duration {
        let mut sorted = self.0.clone();
        sorted.sort_unstable();
        let Some(last) = sorted.len().checked_sub(1) else { return Duration::ZERO };
        #[expect(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            clippy::cast_precision_loss,
            reason = "a rank within the samples"
        )]
        let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
        sorted[rank.saturating_sub(1).min(last)]
    }

    pub fn max(&self) -> Duration {
        self.0.iter().max().copied().unwrap_or_default()
    }

    /// `p50 …, p99 …, max … (n samples)`.
    pub fn summary(&self) -> String {
        format!(
            "p50 {:?}, p99 {:?}, max {:?} ({} samples)",
            self.percentile(50.0),
            self.percentile(99.0),
            self.max(),
            self.len()
        )
    }
}

/// The private memory of this process, sampled every 100 ms in a thread of its own until dropped: its baseline, and
/// the largest sample since.
pub struct Memory {
    baseline: Option<u64>,
    peak: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    sampling: Option<std::thread::JoinHandle<()>>,
}

impl Memory {
    /// Start sampling, the first sample as the baseline.
    pub fn start() -> Self {
        let baseline = private_kb();
        let peak = Arc::new(AtomicU64::new(baseline.unwrap_or_default()));
        let stop = Arc::new(AtomicBool::new(false));
        let sampling = baseline.map(|_| {
            let (peak, stop) = (peak.clone(), stop.clone());
            std::thread::spawn(move || {
                while !stop.load(Ordering::Relaxed) {
                    if let Some(kb) = private_kb() {
                        peak.fetch_max(kb, Ordering::Relaxed);
                    }
                    // The sampling period of a thread of its own, not a wait for anything.
                    std::thread::sleep(Duration::from_millis(100));
                }
            })
        });
        Self { baseline, peak, stop, sampling }
    }

    /// Print the private memory now, as of `phase`.
    pub fn phase(&self, phase: &str) {
        if let Some(kb) = private_kb() {
            #[expect(clippy::cast_precision_loss, reason = "MB to print")]
            let mb = kb as f64 / 1024.0;
            println!("trail_map: private memory {phase}: {mb:.1} MB");
        }
    }

    /// The baseline and the peak in MB, once sampling stopped; none on a system it is not measured on.
    pub fn stop(mut self) -> Option<(f64, f64)> {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(sampling) = self.sampling.take() {
            sampling.join().unwrap();
        }
        let baseline = self.baseline?;
        #[expect(clippy::cast_precision_loss, reason = "MB to print")]
        Some((baseline as f64 / 1024.0, self.peak.load(Ordering::Relaxed) as f64 / 1024.0))
    }
}

impl Drop for Memory {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// One reader's reads of the map at the size seeded, as a daemon reads it (`ants_daemon::trail::Map::read`): the
/// first, of the whole bucket, the next, of what was stored since, and how much the process's private memory grew
/// with the records kept between them.
pub struct ReadProbe {
    pub cold: Duration,
    pub warm: Duration,
    pub kept_mb: Option<f64>,
}

impl ReadProbe {
    pub async fn measure(js: &async_nats::jetstream::Context) -> Self {
        let before = private_kb();
        let map = ants_daemon::trail::Map::new(js, None, ants_test_support::user("prober")).await.unwrap();
        let read = std::time::Instant::now();
        drop(map.read(chrono::Utc::now()).await.unwrap());
        let cold = read.elapsed();
        let read = std::time::Instant::now();
        let folded = map.read(chrono::Utc::now()).await.unwrap();
        let warm = read.elapsed();
        drop(folded);
        #[expect(clippy::cast_precision_loss, reason = "MB to print")]
        let kept_mb = before.zip(private_kb()).map(|(before, after)| after.saturating_sub(before) as f64 / 1024.0);
        Self { cold, warm, kept_mb }
    }
}

/// The private memory of this process in KB.
#[cfg(target_os = "linux")]
fn private_kb() -> Option<u64> {
    let status = std::fs::read_to_string("/proc/self/status").ok()?;
    let line = status.lines().find(|l| l.starts_with("RssAnon:"))?;
    line.split_whitespace().nth(1)?.parse().ok()
}

/// The physical footprint of this process in KB, as `footprint` and `top` tell it.
#[cfg(target_os = "macos")]
fn private_kb() -> Option<u64> {
    let mut info = std::mem::MaybeUninit::<libc::rusage_info_v2>::zeroed();
    // SAFETY: proc_pid_rusage fills a rusage_info_v2 for flavor RUSAGE_INFO_V2, which `info` has room for.
    let filled = unsafe {
        libc::proc_pid_rusage(
            libc::getpid(),
            libc::RUSAGE_INFO_V2,
            info.as_mut_ptr().cast::<libc::rusage_info_t>().cast(),
        )
    };
    if filled != 0 {
        return None;
    }
    // SAFETY: filled by the call above, which succeeded.
    Some(unsafe { info.assume_init() }.ri_phys_footprint / 1024)
}

#[cfg(not(any(target_os = "linux", target_os = "macos")))]
fn private_kb() -> Option<u64> {
    None
}
