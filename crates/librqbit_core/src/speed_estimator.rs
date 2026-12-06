use std::{
    collections::VecDeque,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::{Duration, Instant},
};

use parking_lot::Mutex;

#[derive(Clone, Copy)]
struct ProgressSnapshot {
    progress_bytes: u64,
    instant: Instant,
}

/// Estimates download/upload speed in a sliding time window.
pub struct SpeedEstimator {
    latest_per_second_snapshots: Mutex<VecDeque<ProgressSnapshot>>,
    bytes_per_second: AtomicU64,
    time_remaining_millis: AtomicU64,
    still: AtomicBool,
}

impl Default for SpeedEstimator {
    fn default() -> Self {
        Self::new(5)
    }
}

impl SpeedEstimator {
    pub fn new(window_seconds: usize) -> Self {
        assert!(window_seconds > 1);
        Self {
            latest_per_second_snapshots: Mutex::new(VecDeque::with_capacity(window_seconds)),
            bytes_per_second: Default::default(),
            time_remaining_millis: Default::default(),
            still: Default::default(),
        }
    }

    pub fn time_remaining(&self) -> Option<Duration> {
        let tr = self.time_remaining_millis.load(Ordering::Relaxed);
        if tr == 0 {
            return None;
        }
        Some(Duration::from_millis(tr))
    }

    pub fn bps(&self) -> u64 {
        self.bytes_per_second.load(Ordering::Relaxed)
    }

    pub fn mbps(&self) -> f64 {
        self.bps() as f64 / 1024f64 / 1024f64
    }

    /// Whether the last snapshot had the same progress as the one it was measured against,
    /// the oldest of a full window, so every snapshot between them had it too. The speed and
    /// time remaining read 0 then, and more snapshots with that progress leave them at 0.
    pub fn is_still(&self) -> bool {
        self.still.load(Ordering::Relaxed)
    }

    /// Moves the window's snapshots to `every` apart, the last one `every` before `now`, as if
    /// they had been taken at that pace until `now`. A sampler that stopped while the window was
    /// still ([`Self::is_still`]) calls this before it samples again, so the next snapshot is
    /// measured against the same span as with no pause.
    pub fn restamp(&self, now: Instant, every: Duration) {
        let mut g = self.latest_per_second_snapshots.lock();
        let len = g.len() as u32;
        for (i, snapshot) in g.iter_mut().enumerate() {
            let back = every * (len - i as u32);
            snapshot.instant = now.checked_sub(back).unwrap_or(snapshot.instant);
        }
    }

    pub fn add_snapshot(
        &self,
        progress_bytes: u64,
        remaining_bytes: Option<u64>,
        instant: Instant,
    ) {
        let (first, full) = {
            let mut g = self.latest_per_second_snapshots.lock();

            let current = ProgressSnapshot {
                progress_bytes,
                instant,
            };

            if g.is_empty() {
                g.push_back(current);
                return;
            } else if g.len() < g.capacity() {
                g.push_back(current);
                (g.front().copied().unwrap(), false)
            } else {
                let first = g.pop_front().unwrap();
                g.push_back(current);
                (first, true)
            }
        };

        let downloaded_bytes_diff = progress_bytes - first.progress_bytes;
        self.still
            .store(full && downloaded_bytes_diff == 0, Ordering::Relaxed);
        let elapsed = instant - first.instant;
        let bps = downloaded_bytes_diff as f64 / elapsed.as_secs_f64();

        let time_remaining_millis_rounded: u64 = if downloaded_bytes_diff > 0 {
            let time_remaining_secs = remaining_bytes.unwrap_or_default() as f64 / bps;
            (time_remaining_secs * 1000f64) as u64
        } else {
            0
        };
        self.time_remaining_millis
            .store(time_remaining_millis_rounded, Ordering::Relaxed);
        self.bytes_per_second.store(bps as u64, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const EVERY: Duration = Duration::from_millis(100);

    /// A sampler that skips its snapshots while the window is still and progress doesn't move,
    /// and restamps the window when it moves again, reads the same speed and time remaining at
    /// every tick as one that never skips.
    #[test]
    fn a_sampler_that_skips_while_still_reads_as_one_that_never_skips() {
        let progress: [u64; 24] = [
            0, 10, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 30, 45, 90, 90, 90, 90, 90, 90, 90, 90,
            200, 260,
        ];
        let start = Instant::now();
        let always = SpeedEstimator::default();
        let skipping = SpeedEstimator::default();
        let (mut still, mut skipped, mut last) = (false, 0, None);
        for (tick, &p) in progress.iter().enumerate() {
            let now = start + EVERY * tick as u32;
            always.add_snapshot(p, Some(1000 - p), now);
            if still && last == Some(p) {
                skipped += 1;
            } else {
                if still {
                    skipping.restamp(now, EVERY);
                }
                skipping.add_snapshot(p, Some(1000 - p), now);
                still = skipping.is_still();
                last = Some(p);
            }
            assert_eq!(skipping.bps(), always.bps(), "speed at tick {tick}");
            assert_eq!(
                skipping.time_remaining(),
                always.time_remaining(),
                "time remaining at tick {tick}"
            );
        }
        assert_eq!(
            skipped, 7,
            "both still stretches skip after the window fills"
        );
    }

    #[test]
    fn still_once_measured_against_a_snapshot_of_the_same_progress() {
        let start = Instant::now();
        let estimator = SpeedEstimator::default();
        for tick in 0..6 {
            assert!(!estimator.is_still(), "still after {tick} snapshots");
            estimator.add_snapshot(7, None, start + EVERY * tick);
        }
        assert!(estimator.is_still());
        estimator.add_snapshot(8, None, start + EVERY * 6);
        assert!(!estimator.is_still());
    }
}
