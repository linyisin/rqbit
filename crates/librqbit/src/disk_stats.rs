// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-31: how busy the disk is
// (qBittorrent's "Performance statistics", libtorrent's disk.* and peer.num_peers_*_disk metrics).
// Licensed under Apache-2.0 like the rest of rqbit.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

/// Counts the blocking jobs of a session: writing, reading for uploads, checking. Shared by the
/// clones of a `BlockingSpawner`.
#[derive(Debug, Default)]
pub struct DiskStats {
    queued: AtomicU32,
    running: AtomicU32,
    /// Finished jobs, and how long they took together.
    finished: AtomicU64,
    finished_us: AtomicU64,
    peers_reading: AtomicU32,
    peers_writing: AtomicU32,
    request_latency_us: AtomicU64,
}

/// See [`crate::Session::disk_stats`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskStatsSnapshot {
    /// Jobs that wait for a thread.
    pub queued_jobs: u32,
    pub running_jobs: u32,
    pub finished_jobs: u64,
    /// How long a job took on average since the session was started, without the time it was
    /// queued. The full check of a torrent, which is one long job, isn't included.
    pub average_job_time: Duration,
    /// Peers whose upload waits for data from the disk.
    pub peers_waiting_to_read: u32,
    /// Peers that nothing is received from until the disk has caught up.
    pub peers_waiting_to_write: u32,
    /// From when the blocks of a peer are about to be sent until they were read; recent ones count
    /// more.
    pub request_latency: Duration,
    /// Received data in memory, and the part of it that is ready to be written. Of all sessions of
    /// the process.
    pub buffered_bytes: u64,
    pub queued_bytes: u64,
}

/// Takes one off the counter when it is dropped, so a task that is cancelled isn't counted forever.
#[derive(Debug)]
#[must_use]
pub(crate) struct Counted<'a>(&'a AtomicU32);

impl<'a> Counted<'a> {
    fn new(counter: &'a AtomicU32) -> Self {
        counter.fetch_add(1, Relaxed);
        Self(counter)
    }
}

impl Drop for Counted<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

/// A job that waits for a thread.
#[derive(Debug)]
#[must_use]
pub(crate) struct QueuedJob(Option<Arc<DiskStats>>);

impl QueuedJob {
    /// The job is done when the result is dropped.
    pub fn start(mut self) -> RunningJob {
        let stats = self.0.take();
        if let Some(stats) = &stats {
            stats.running.fetch_add(1, Relaxed);
            stats.queued.fetch_sub(1, Relaxed);
        }
        RunningJob {
            stats,
            started: Instant::now(),
            in_average: true,
        }
    }
}

impl Drop for QueuedJob {
    fn drop(&mut self) {
        if let Some(stats) = &self.0 {
            stats.queued.fetch_sub(1, Relaxed);
        }
    }
}

#[derive(Debug)]
#[must_use]
pub(crate) struct RunningJob {
    stats: Option<Arc<DiskStats>>,
    started: Instant,
    in_average: bool,
}

impl RunningJob {
    /// For a job that isn't comparable with the others.
    pub fn not_in_average(mut self) -> Self {
        self.in_average = false;
        self
    }
}

impl Drop for RunningJob {
    fn drop(&mut self) {
        let Some(stats) = &self.stats else { return };
        stats.running.fetch_sub(1, Relaxed);
        if self.in_average {
            stats.finished.fetch_add(1, Relaxed);
            stats
                .finished_us
                .fetch_add(micros(self.started.elapsed()), Relaxed);
        }
    }
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros().try_into().unwrap_or(u64::MAX)
}

impl DiskStats {
    pub(crate) fn queue(self: &Arc<Self>) -> QueuedJob {
        self.queued.fetch_add(1, Relaxed);
        QueuedJob(Some(self.clone()))
    }

    pub(crate) fn peer_waits_to_read(&self) -> Counted<'_> {
        Counted::new(&self.peers_reading)
    }

    pub(crate) fn peer_waits_to_write(&self) -> Counted<'_> {
        Counted::new(&self.peers_writing)
    }

    /// Like libtorrent's `blend_stats_counter(request_latency, disk_rtt, 5)`, but it starts with the
    /// first value.
    pub(crate) fn request_answered(&self, latency: Duration) {
        let new = micros(latency);
        let _ = self
            .request_latency_us
            .try_update(Relaxed, Relaxed, |old| match old {
                0 => Some(new),
                old => Some((old.saturating_mul(95).saturating_add(new.saturating_mul(5))) / 100),
            });
    }

    pub(crate) fn snapshot(&self) -> DiskStatsSnapshot {
        let finished_jobs = self.finished.load(Relaxed);
        let (buffered_bytes, queued_bytes) = crate::piece_writer::buffered();
        DiskStatsSnapshot {
            queued_jobs: self.queued.load(Relaxed),
            running_jobs: self.running.load(Relaxed),
            finished_jobs,
            average_job_time: Duration::from_micros(
                self.finished_us
                    .load(Relaxed)
                    .checked_div(finished_jobs)
                    .unwrap_or(0),
            ),
            peers_waiting_to_read: self.peers_reading.load(Relaxed),
            peers_waiting_to_write: self.peers_writing.load(Relaxed),
            request_latency: Duration::from_micros(self.request_latency_us.load(Relaxed)),
            buffered_bytes,
            queued_bytes,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jobs_are_counted_until_they_are_done_or_dropped() {
        let stats = Arc::new(DiskStats::default());
        let (a, b, c) = (stats.queue(), stats.queue(), stats.queue());
        assert_eq!(stats.snapshot().queued_jobs, 3);
        // Cancelled while it was waiting.
        drop(a);
        let b = b.start();
        let c = c.start().not_in_average();
        let s = stats.snapshot();
        assert_eq!((s.queued_jobs, s.running_jobs, s.finished_jobs), (0, 2, 0));
        std::thread::sleep(Duration::from_millis(5));
        drop(b);
        drop(c);
        let s = stats.snapshot();
        assert_eq!((s.queued_jobs, s.running_jobs, s.finished_jobs), (0, 0, 1));
        assert!(s.average_job_time >= Duration::from_millis(5));
    }

    #[test]
    fn waiting_peers_and_latency() {
        let stats = DiskStats::default();
        let (reading, writing) = (stats.peer_waits_to_read(), stats.peer_waits_to_write());
        let s = stats.snapshot();
        assert_eq!((s.peers_waiting_to_read, s.peers_waiting_to_write), (1, 1));
        drop((reading, writing));
        let s = stats.snapshot();
        assert_eq!((s.peers_waiting_to_read, s.peers_waiting_to_write), (0, 0));

        assert_eq!(s.request_latency, Duration::ZERO);
        stats.request_answered(Duration::from_micros(1000));
        assert_eq!(stats.snapshot().request_latency.as_micros(), 1000);
        stats.request_answered(Duration::from_micros(3000));
        assert_eq!(stats.snapshot().request_latency.as_micros(), 1100);
    }
}
