// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-22:
//   - Limit::acquire() takes amounts bigger than the limiter's burst (one second's worth) in
//     several steps, so limits below the 16 KiB chunk size no longer fail every request.
//   - 2026-12-29: the limiter and its rate change together. Raising a limit at the wrong moment
//     made acquire() fail, which ended the torrent's upload task for good.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use arc_swap::ArcSwapOption;
use governor::DefaultDirectRateLimiter as RateLimiter;
use governor::Quota;
use serde::Deserialize;
use serde::Serialize;
use std::num::NonZeroU32;
use std::sync::Arc;

#[derive(Default, Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub struct LimitsConfig {
    pub upload_bps: Option<NonZeroU32>,
    pub download_bps: Option<NonZeroU32>,
}

/// qbt-rs: a limiter and the rate it was made for, replaced together: governor refuses to wait
/// for more than one second's worth, so acquire() must know the rate of the limiter it uses.
struct RateLimit {
    limiter: RateLimiter,
    bps: NonZeroU32,
}

struct Limit(ArcSwapOption<RateLimit>);

impl Limit {
    fn new(bps: Option<NonZeroU32>) -> Self {
        let limit = Self(ArcSwapOption::empty());
        limit.set(bps);
        limit
    }

    async fn acquire(&self, size: NonZeroU32) -> crate::Result<()> {
        let Some(rl) = self.0.load_full() else {
            return Ok(());
        };
        let mut left = size.get();
        while let Some(step) = NonZeroU32::new(left.min(rl.bps.get())) {
            rl.limiter.until_n_ready(step).await?;
            left -= step.get();
        }
        Ok(())
    }

    fn set(&self, limit: Option<NonZeroU32>) {
        // The same limit again must not hand out a fresh burst.
        if limit == self.get() {
            return;
        }
        self.0.store(limit.map(|bps| {
            Arc::new(RateLimit {
                limiter: RateLimiter::direct(Quota::per_second(bps)),
                bps,
            })
        }));
    }

    fn get(&self) -> Option<NonZeroU32> {
        self.0.load().as_ref().map(|l| l.bps)
    }
}

pub struct Limits {
    down: Limit,
    up: Limit,
}

impl Limits {
    pub fn new(config: LimitsConfig) -> Self {
        Self {
            down: Limit::new(config.download_bps),
            up: Limit::new(config.upload_bps),
        }
    }

    pub async fn prepare_for_upload(&self, len: NonZeroU32) -> crate::Result<()> {
        self.up.acquire(len).await
    }

    pub async fn prepare_for_download(&self, len: NonZeroU32) -> crate::Result<()> {
        self.down.acquire(len).await
    }

    pub fn set_upload_bps(&self, bps: Option<NonZeroU32>) {
        self.up.set(bps);
    }

    pub fn set_download_bps(&self, bps: Option<NonZeroU32>) {
        self.down.set(bps);
    }

    pub fn get_upload_bps(&self) -> Option<NonZeroU32> {
        self.up.get()
    }

    pub fn get_download_bps(&self) -> Option<NonZeroU32> {
        self.down.get()
    }

    pub fn get_config(&self) -> LimitsConfig {
        LimitsConfig {
            upload_bps: self.get_upload_bps(),
            download_bps: self.get_download_bps(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // qbt-rs: a limit below one chunk used to fail with governor's InsufficientCapacity.
    #[tokio::test]
    async fn acquire_more_than_burst() {
        let limits = Limits::new(LimitsConfig {
            upload_bps: None,
            download_bps: NonZeroU32::new(8000),
        });
        let start = std::time::Instant::now();
        limits
            .prepare_for_download(NonZeroU32::new(16000).unwrap())
            .await
            .unwrap();
        assert!(start.elapsed() >= std::time::Duration::from_millis(900));
        assert_eq!(limits.get_download_bps(), NonZeroU32::new(8000));
    }
}
