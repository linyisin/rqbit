// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29.
// Licensed under Apache-2.0 like the rest of rqbit.

//! How many chunk requests are kept outstanding at one peer.
//!
//! A peer can send at most the window per round trip, so far away, fast peers need a large one. So
//! do peers with an upload limit: libtorrent sends what was requested in batches, several times a
//! second. Requesting too much only makes the peer's queue longer: other peers can't help with what
//! is in it (every piece is requested from one peer), and streams react late to seeks.
//!
//! So the window is twice what arrives in the time that an answer takes, which doubles it as long as
//! it is what limits the speed, but at most what arrives in a second.

use std::time::{Duration, Instant};

use librqbit_core::lengths::ChunkInfo;

/// The smallest window (if the peer accepts it), and the only one for peers that don't tell how
/// many requests they accept (reqq).
pub const START: usize = 128;

/// The same as qBittorrent's default (request queue size).
pub const MAX: usize = 500;

/// The speed is measured over this time, or that of an answer if that is longer.
const MEASURE: Duration = Duration::from_millis(100);

#[derive(Debug)]
pub struct RequestWindow {
    size: usize,
    max: usize,
    /// Chunks received since `since`.
    received: u32,
    since: Instant,
    /// A request whose answer is timed.
    probe: Option<(ChunkInfo, Instant)>,
    /// How long the last answers took. The shortest one counts: when a batch is sent, some requests
    /// are answered at once, and others wait for the next one.
    answers: [Duration; 4],
}

impl Default for RequestWindow {
    fn default() -> Self {
        Self::new(START, Instant::now())
    }
}

impl RequestWindow {
    pub fn new(max: usize, now: Instant) -> Self {
        Self {
            size: START.min(max),
            max: START.min(max),
            received: 0,
            since: now,
            probe: None,
            answers: [Duration::MAX; 4],
        }
    }

    pub fn set_max(&mut self, max: usize) {
        self.max = max;
        self.size = self.size.max(START).min(max);
    }

    pub fn size(&self) -> usize {
        self.size
    }

    /// Once the window is full, requests are sent when at most this many are left, so that several
    /// go out together.
    pub fn refill_at(&self) -> usize {
        self.size - (self.size / 8).clamp(1, 16)
    }

    pub fn on_request(&mut self, chunk: ChunkInfo, now: Instant) {
        // An answer that never comes (cancelled, rejected) must not end this.
        let is_over = |(_, sent): (_, Instant)| now.saturating_duration_since(sent).as_secs() >= 10;
        if self.probe.is_none_or(is_over) {
            self.probe = Some((chunk, now));
        }
    }

    pub fn on_chunk_received(&mut self, chunk: &ChunkInfo, now: Instant) {
        if let Some((probe, sent)) = self.probe
            && probe == *chunk
        {
            self.answers.rotate_right(1);
            self.answers[0] = now.saturating_duration_since(sent);
            self.probe = None;
        }
        self.received += 1;
        let elapsed = now.saturating_duration_since(self.since);
        let answer = self.answers.into_iter().min().unwrap_or_default();
        // The first answer may take longer than anything.
        let answer = answer.min(Duration::from_secs(1));
        if elapsed < MEASURE.max(answer) {
            return;
        }
        let per_second = f64::from(self.received) / elapsed.as_secs_f64();
        #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
        let wanted = (per_second * (2.0 * answer.as_secs_f64()).min(1.0)).ceil() as usize;
        // Slowly down: data comes in bursts.
        let size = wanted.max(self.size - self.size / 8).max(START);
        self.size = size.min(self.max);
        self.received = 0;
        self.since = now;
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use librqbit_core::lengths::Lengths;

    use super::*;

    /// The window after `seconds` at a peer that sends up to `rate` chunks per second, in batches
    /// every `batch` seconds, and is `round_trip` seconds away.
    fn window_after(seconds: f64, round_trip: f64, rate: f64, batch: f64) -> usize {
        let lengths = Lengths::new(1 << 40, 1 << 24).unwrap();
        let mut chunks = (0..lengths.total_pieces())
            .flat_map(|p| lengths.iter_chunk_infos(lengths.validate_piece_index(p).unwrap()));
        let start = Instant::now();
        let at = |t: f64| start + Duration::from_secs_f64(t);
        let mut w = RequestWindow::new(MAX, start);
        w.set_max(MAX);
        // Chunks and when they arrive.
        let mut in_flight = VecDeque::new();
        let mut now = 0.0;
        // When the peer could send the next one, and what is left of its batch.
        let mut next: f64 = 0.0;
        let mut left = rate * batch;
        while now < seconds {
            while in_flight.len() < w.size() {
                let chunk = chunks.next().unwrap();
                let received = now + round_trip / 2.0;
                if batch > 0.0 {
                    if received >= next + batch || left < 1.0 {
                        // All that the limit allows for the time since the last batch.
                        let batches = ((received - next) / batch).ceil().max(1.0);
                        next += batches * batch;
                        left = rate * batch;
                    }
                    left -= 1.0;
                } else {
                    next = next.max(received) + 1.0 / rate;
                }
                in_flight.push_back((chunk, next.max(received) + round_trip / 2.0));
                w.on_request(chunk, at(now));
            }
            let (chunk, arrives) = in_flight.pop_front().unwrap();
            now = arrives.max(now);
            w.on_chunk_received(&chunk, at(now));
        }
        w.size()
    }

    #[test]
    fn test_follows_the_speed() {
        // Slow, nearby or not: not more than a second's worth (or START).
        for round_trip in [0.0002, 0.05, 0.3] {
            assert_eq!(window_after(5.0, round_trip, 10.0, 0.0), START);
            assert_eq!(window_after(5.0, round_trip, 100.0, 0.0), START);
            let w = window_after(20.0, round_trip, 300.0, 0.0);
            assert!((280..=320).contains(&w), "{round_trip}: {w}");
        }
        // Fast and far away.
        assert_eq!(window_after(3.0, 0.1, 100_000.0, 0.0), MAX);
        assert_eq!(window_after(8.0, 0.5, 100_000.0, 0.0), MAX);
        // An upload limit of 50 MiB/s, one batch every 50 ms: START is less than a batch.
        assert_eq!(window_after(3.0, 0.0002, 3200.0, 0.05), MAX);
    }

    #[test]
    fn test_limits() {
        let now = Instant::now();
        let mut w = RequestWindow::new(MAX, now);
        assert_eq!((w.size(), w.refill_at()), (START, 112));
        assert_eq!(w.max, START, "the peer didn't say that it takes more");
        w.set_max(1);
        assert_eq!((w.size(), w.refill_at()), (1, 0));
        w.set_max(4);
        assert_eq!((w.size(), w.refill_at()), (4, 3));
        assert_eq!(RequestWindow::new(16, now).size(), 16);
    }
}
