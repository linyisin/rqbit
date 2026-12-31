// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-31: the jobs are counted
// (DiskStats).
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::sync::Arc;
use tokio::sync::Semaphore;

use crate::disk_stats::DiskStats;

/// A tool to limit the number of blocking threads used concurrently to prevent
/// runtime starvation.
///
/// Also shortcuts for single-threaded tokio runtime to simply call the function, unlike
/// "tokio::task::block_in_place" which would panic.
#[derive(Clone, Debug)]
pub struct BlockingSpawner {
    allow_block_in_place: bool,
    concurrent_block_in_place_semaphore: Arc<Semaphore>,
    disk_stats: Arc<DiskStats>,
}

impl BlockingSpawner {
    pub fn new(max_blocking_threads: usize) -> Self {
        let handle = tokio::runtime::Handle::current();
        let allow_block_in_place = match handle.runtime_flavor() {
            tokio::runtime::RuntimeFlavor::CurrentThread => false,
            tokio::runtime::RuntimeFlavor::MultiThread => true,
            _ => true,
        };
        Self {
            allow_block_in_place,
            concurrent_block_in_place_semaphore: Arc::new(Semaphore::new(
                max_blocking_threads.max(1),
            )),
            disk_stats: Default::default(),
        }
    }

    /// Only call this if you can't call the async function block_in_place_with_semaphore
    /// E.g. if you you have non-send objects on the stack.
    pub fn block_in_place<F: FnOnce() -> R, R>(&self, f: F) -> R {
        if self.allow_block_in_place {
            return tokio::task::block_in_place(f);
        }

        f()
    }

    /// like "block_in_place" but limit concurrency.
    pub async fn block_in_place_with_semaphore<F: FnOnce() -> R, R>(&self, f: F) -> R {
        self.run(f, true).await
    }

    /// qbt-rs: the same for a job that takes as long as thousands of others, so that it doesn't
    /// distort the average.
    pub(crate) async fn block_in_place_for_long<F: FnOnce() -> R, R>(&self, f: F) -> R {
        self.run(f, false).await
    }

    async fn run<F: FnOnce() -> R, R>(&self, f: F, in_average: bool) -> R {
        let job = self.disk_stats.queue();
        let f = move || {
            let running = job.start();
            let _running = if in_average {
                running
            } else {
                running.not_in_average()
            };
            f()
        };
        if self.allow_block_in_place {
            let _permit = self
                .concurrent_block_in_place_semaphore
                .acquire()
                .await
                .unwrap();
            return tokio::task::block_in_place(f);
        }

        f()
    }

    /// qbt-rs
    pub(crate) fn disk_stats(&self) -> &Arc<DiskStats> {
        &self.disk_stats
    }

    pub fn semaphore(&self) -> Arc<Semaphore> {
        self.concurrent_block_in_place_semaphore.clone()
    }
}
