// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-26: LEDBAT congestion control
// for uTP (BEP 29, RFC 6817), the controller qBittorrent gets from libtorrent. Licensed under
// Apache-2.0 like the rest of librqbit-utp.
//
// The algorithm follows libtorrent's `utp_socket_impl::do_ledbat`, `experienced_loss`, the
// timeout handling in `utp_socket_impl::tick` (src/utp_stream.cpp) and `timestamp_history`
// (src/timestamp_history.cpp), and its default settings (`utp_target_delay` 100 ms,
// `utp_gain_factor` 3000 bytes, `utp_loss_multiplier` 50 %, `utp_cwnd_reduce_timer` 100 ms).
// 2027-01-01: losses halve the window at most once per 100 ms, and the growth during recovery is
// kept, as in libtorrent. libtorrent's notice:
//
//   Copyright (c) 2010, 2014, 2016, 2018-2021, Arvid Norberg
//   Copyright (c) 2016-2017, Alden Torres
//   All rights reserved.
//
//   Redistribution and use in source and binary forms, with or without
//   modification, are permitted provided that the following conditions
//   are met:
//
//       * Redistributions of source code must retain the above copyright
//         notice, this list of conditions and the following disclaimer.
//       * Redistributions in binary form must reproduce the above copyright
//         notice, this list of conditions and the following disclaimer in
//         the documentation and/or other materials provided with the distribution.
//       * Neither the name of the author nor the names of its
//         contributors may be used to endorse or promote products derived
//         from this software without specific prior written permission.
//
//   THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
//   AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
//   IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE
//   ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT OWNER OR CONTRIBUTORS BE
//   LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR
//   CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF
//   SUBSTITUTE GOODS OR SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS
//   INTERRUPTION) HOWEVER CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN
//   CONTRACT, STRICT LIABILITY, OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE)
//   ARISING IN ANY WAY OUT OF THE USE OF THIS SOFTWARE, EVEN IF ADVISED OF THE
//   POSSIBILITY OF SUCH DAMAGE.

//! LEDBAT: keeps the queuing delay we add to the path near a target (100 ms), so uTP backs off
//! before TCP traffic sharing the link (web browsing, games) notices.
//!
//! The remote tells us, in every packet, how long our packets took to reach it
//! (`timestamp_difference_microseconds`). The clocks are not synchronized, so only changes
//! matter: the lowest value seen over the last minutes is the "base delay" (the path without
//! queues), and the sample minus the base is the queuing delay. Below the target the window
//! grows, above it the window shrinks, in proportion to the distance from the target.

use std::time::{Duration, Instant};

use crate::rtte::RttEstimator;

use super::CongestionController;

/// libtorrent `utp_target_delay` (milliseconds) — the queuing delay LEDBAT aims for.
pub const TARGET_DELAY: Duration = Duration::from_millis(100);
/// libtorrent `utp_gain_factor`: how many bytes per RTT the window grows at most.
const GAIN_BYTES: f64 = 3000.;
/// libtorrent `utp_loss_multiplier` (50 %): the window after a packet loss.
const LOSS_MULTIPLIER: f64 = 0.5;
// After an RTO while nothing is in flight libtorrent only decays the window to 2/3;
// librqbit-utp does not tell the controller that, so a timeout always resets to one MSS.

/// libtorrent `utp_cwnd_reduce_timer`: losses cut the window at most this often. On short paths a
/// few random losses would otherwise keep it at a few packets.
const REDUCE_INTERVAL: Duration = Duration::from_millis(100);

/// libtorrent `timestamp_history::history_size`: base delay is the minimum of this many minutes.
const HISTORY_SIZE: usize = 20;
const HISTORY_STEP: Duration = Duration::from_secs(60);
/// libtorrent: don't step the history unless there were this many samples in the minute.
const MIN_SAMPLES_PER_STEP: u16 = 120;
/// libtorrent `m_delay_sample_hist`: the delay used is the minimum of the last 3 samples.
const RECENT_SAMPLES: usize = 3;

/// `a < b` for wrapping 32-bit microsecond timestamps (libtorrent `compare_less_wrap`).
fn less_wrap(a: u32, b: u32) -> bool {
    let dist_down = a.wrapping_sub(b);
    let dist_up = b.wrapping_sub(a);
    dist_up < dist_down
}

/// The lowest delay sample per minute over the last `HISTORY_SIZE` minutes
/// (libtorrent `timestamp_history`).
#[derive(Clone, Copy, Debug, PartialEq)]
struct TimestampHistory {
    history: [u32; HISTORY_SIZE],
    index: usize,
    base: u32,
    num_samples: u16,
    initialized: bool,
}

impl TimestampHistory {
    fn new() -> Self {
        TimestampHistory {
            history: [0; HISTORY_SIZE],
            index: 0,
            base: 0,
            num_samples: 0,
            initialized: false,
        }
    }

    /// Adds a sample and returns it minus the base delay. `step`: a minute has passed.
    fn add_sample(&mut self, sample: u32, step: bool) -> u32 {
        if !self.initialized {
            self.history = [sample; HISTORY_SIZE];
            self.base = sample;
            self.initialized = true;
            self.num_samples = 0;
        }
        self.num_samples = self.num_samples.saturating_add(1);
        if less_wrap(sample, self.base) {
            self.base = sample;
            self.history[self.index] = sample;
        } else if less_wrap(sample, self.history[self.index]) {
            self.history[self.index] = sample;
        }
        let delay = sample.wrapping_sub(self.base);
        if step && self.num_samples > MIN_SAMPLES_PER_STEP {
            self.num_samples = 0;
            self.index = (self.index + 1) % HISTORY_SIZE;
            self.history[self.index] = sample;
            self.base = sample;
            for &h in &self.history {
                if less_wrap(h, self.base) {
                    self.base = h;
                }
            }
        }
        delay
    }
}

#[derive(Clone, Copy, PartialEq)]
pub struct Ledbat {
    /// Congestion window in bytes.
    cwnd: f64,
    /// Slow start threshold in bytes; infinite until the first congestion signal.
    ssthresh: f64,
    slow_start: bool,
    mss: usize,
    /// Remote receive window in bytes.
    rwnd: f64,
    history: TimestampHistory,
    last_step: Instant,
    /// The last queuing delays (microseconds); `None` until the first sample.
    recent: [Option<u32>; RECENT_SAMPLES],
    recent_index: usize,
    /// When a loss last cut the window.
    last_cut: Option<Instant>,
}

impl core::fmt::Debug for Ledbat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "cwnd={},slow_start={},sshthresh={:.0},queuing_delay_us={:?},mss={}",
            self.window(),
            self.slow_start,
            self.ssthresh,
            self.queuing_delay_us(),
            self.mss
        )
    }
}

impl Ledbat {
    pub fn new(now: Instant, mss: usize) -> Ledbat {
        Ledbat {
            cwnd: 2. * mss as f64,
            ssthresh: f64::INFINITY,
            slow_start: true,
            mss,
            rwnd: 0.,
            history: TimestampHistory::new(),
            last_step: now,
            recent: [None; RECENT_SAMPLES],
            recent_index: 0,
            last_cut: None,
        }
    }

    /// The queuing delay used for the window: the lowest of the last few samples.
    fn queuing_delay_us(&self) -> Option<u32> {
        self.recent.iter().flatten().copied().min()
    }

    fn mss_f(&self) -> f64 {
        self.mss as f64
    }
}

impl CongestionController for Ledbat {
    fn window(&self) -> usize {
        (self.cwnd.max(2. * self.mss_f()).min(self.rwnd)) as usize
    }

    fn sshthresh(&self) -> usize {
        if self.ssthresh.is_finite() {
            self.ssthresh as usize
        } else {
            usize::MAX
        }
    }

    fn set_mss(&mut self, mss: usize) {
        // The window is kept in bytes, so nothing to rescale.
        self.mss = mss;
    }

    fn smss(&self) -> usize {
        self.mss
    }

    /// The window was cut when the loss was noticed and has kept growing with the ACKs since then
    /// (libtorrent has no separate recovery phase). Don't throw that growth away.
    fn on_recovered(&mut self, new_cwnd_bytes: usize, _new_sshthresh: usize) {
        self.cwnd = self.cwnd.max((new_cwnd_bytes as f64).min(self.rwnd));
    }

    fn on_delay_sample(&mut self, now: Instant, delay_us: u32) {
        let step = now.saturating_duration_since(self.last_step) > HISTORY_STEP;
        if step {
            self.last_step = now;
        }
        let queuing = self.history.add_sample(delay_us, step);
        self.recent[self.recent_index] = Some(queuing);
        self.recent_index = (self.recent_index + 1) % RECENT_SAMPLES;
    }

    /// libtorrent `do_ledbat`.
    fn on_ack(&mut self, _now: Instant, len: usize, rtte: &RttEstimator) {
        if len == 0 {
            return;
        }
        let acked = len as f64;
        let target = TARGET_DELAY.as_micros() as f64;
        // Until the remote reports delays, behave as if there was no queue.
        // A one-way delay can't be longer than the round trip (libtorrent clamps it the same way).
        let rtt_us = rtte.roundtrip_time().as_micros().min(u32::MAX as u128) as u32;
        let delay = self.queuing_delay_us().unwrap_or(0).min(rtt_us.max(1)) as f64;

        // libtorrent scales by bytes in flight; the window is the closest thing we know of.
        let window_factor = acked / self.cwnd.max(acked);
        let delay_factor = (target - delay) / target;
        if delay >= target && self.slow_start {
            self.ssthresh = self.cwnd / 2.;
            self.slow_start = false;
        }
        let linear_gain = window_factor * delay_factor * GAIN_BYTES;
        let gain = if self.slow_start {
            // Mimic TCP slow start, but leave it before passing the threshold.
            if self.cwnd + acked > self.ssthresh {
                self.slow_start = false;
                linear_gain
            } else {
                acked.max(linear_gain)
            }
        } else {
            linear_gain
        };
        // RFC 6817: never below one MSS. Don't grow far past what the remote accepts.
        let ceiling = self.rwnd.max(2. * self.mss_f());
        self.cwnd = (self.cwnd + gain)
            .max(self.mss_f())
            .min(ceiling.max(self.cwnd));
    }

    /// Packet loss (libtorrent `experienced_loss`): cut the window in half.
    fn on_enter_recovery(&mut self, now: Instant) {
        let cut_recently = self
            .last_cut
            .is_some_and(|last| now.saturating_duration_since(last) < REDUCE_INTERVAL);
        if !cut_recently {
            self.last_cut = Some(now);
            self.cwnd = (self.cwnd * LOSS_MULTIPLIER).max(self.mss_f());
        }
        self.ssthresh = self.cwnd;
        self.slow_start = false;
    }

    /// A packet wasn't acknowledged in time: start again from one MSS.
    fn on_retransmission_timeout(&mut self, _now: Instant) {
        self.ssthresh = (self.cwnd * LOSS_MULTIPLIER).max(2. * self.mss_f());
        self.cwnd = self.mss_f();
        self.slow_start = true;
    }

    fn set_remote_window(&mut self, win: usize) {
        self.rwnd = win as f64;
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, Instant};

    use super::{HISTORY_STEP, Ledbat, TimestampHistory, less_wrap};
    use crate::{congestion::CongestionController, rtte::RttEstimator};

    const MSS: usize = 1400;

    fn ledbat(now: Instant) -> (Ledbat, RttEstimator) {
        let mut l = Ledbat::new(now, MSS);
        l.set_remote_window(10 * 1024 * 1024);
        let mut rtte = RttEstimator::default();
        rtte.sample(Duration::from_millis(400));
        (l, rtte)
    }

    /// One RTT worth of ACKs for a full window, each with the given one-way delay.
    fn one_rtt(l: &mut Ledbat, rtte: &RttEstimator, now: &mut Instant, delay_us: u32) {
        let packets = (l.window() / MSS).max(1);
        for _ in 0..packets {
            *now += Duration::from_millis(1);
            l.on_delay_sample(*now, delay_us);
            l.on_ack(*now, MSS, rtte);
        }
    }

    #[test]
    fn wrapping_compare() {
        assert!(less_wrap(1, 2));
        assert!(!less_wrap(2, 1));
        assert!(less_wrap(u32::MAX - 5, 3), "3 comes after the wrap");
    }

    #[test]
    fn base_delay_is_the_minimum() {
        let mut h = TimestampHistory::new();
        assert_eq!(
            h.add_sample(50_000, false),
            0,
            "the first sample is the base"
        );
        assert_eq!(h.add_sample(80_000, false), 30_000);
        assert_eq!(
            h.add_sample(40_000, false),
            0,
            "a lower sample becomes the base"
        );
        assert_eq!(h.add_sample(45_000, false), 5_000);
        // Clocks that wrap around keep working.
        let mut h = TimestampHistory::new();
        h.add_sample(u32::MAX - 1000, false);
        assert_eq!(h.add_sample(2000, false), 3001);
    }

    #[test]
    fn base_delay_forgets_old_minutes() {
        let mut h = TimestampHistory::new();
        h.add_sample(10_000, false);
        // 20 minutes of busy traffic at 30 ms: the old 10 ms minimum leaves the history.
        for _ in 0..super::HISTORY_SIZE {
            for _ in 0..200 {
                h.add_sample(30_000, false);
            }
            h.add_sample(30_000, true);
        }
        assert_eq!(h.add_sample(30_000, false), 0, "base moved up to 30 ms");
        // An idle connection (few samples) doesn't step.
        let mut h = TimestampHistory::new();
        h.add_sample(10_000, false);
        assert_eq!(h.add_sample(30_000, true), 20_000);
    }

    #[test]
    fn grows_below_target_and_shrinks_above() {
        let mut now = Instant::now();
        let (mut l, rtte) = ledbat(now);
        // Base delay 20 ms, no queue: slow start doubles the window every RTT.
        let start = l.window();
        one_rtt(&mut l, &rtte, &mut now, 20_000);
        assert!(
            l.window() >= 2 * start - MSS,
            "slow start: {start} -> {}",
            l.window()
        );
        for _ in 0..5 {
            one_rtt(&mut l, &rtte, &mut now, 20_000);
        }
        // Queue builds up to 150 ms (over the 100 ms target): leave slow start. The
        // delay is the minimum of the last 3 samples, so the first RTT can still grow.
        one_rtt(&mut l, &rtte, &mut now, 170_000);
        assert!(!l.slow_start);
        let big = l.window();
        one_rtt(&mut l, &rtte, &mut now, 170_000);
        let after = l.window();
        assert!(after < big, "{big} -> {after}");
        for _ in 0..20 {
            one_rtt(&mut l, &rtte, &mut now, 170_000);
        }
        assert!(l.window() < after, "keeps shrinking while over the target");

        // Exactly on target: no change.
        for _ in 0..3 {
            one_rtt(&mut l, &rtte, &mut now, 120_000);
        }
        let on_target = l.window();
        one_rtt(&mut l, &rtte, &mut now, 120_000);
        assert_eq!(l.window(), on_target);

        // Below target, out of slow start: linear growth, at most GAIN_BYTES per RTT.
        one_rtt(&mut l, &rtte, &mut now, 20_000);
        let grown = l.window() - on_target;
        assert!(
            grown > 0 && grown as f64 <= super::GAIN_BYTES + 1.,
            "{grown}"
        );
    }

    #[test]
    fn never_below_one_mss_and_loss_halves() {
        let mut now = Instant::now();
        let (mut l, rtte) = ledbat(now);
        for _ in 0..4 {
            one_rtt(&mut l, &rtte, &mut now, 20_000);
        }
        let before = l.cwnd;
        l.on_enter_recovery(now);
        assert_eq!(l.cwnd, before / 2.);
        // Huge delay for a long time: the window stops at one MSS.
        for _ in 0..200 {
            now += Duration::from_millis(5);
            l.on_delay_sample(now, 2_000_000);
            l.on_ack(now, MSS, &rtte);
        }
        assert!(l.cwnd >= MSS as f64);
        l.on_retransmission_timeout(now);
        assert_eq!(l.cwnd, MSS as f64);
        assert!(l.slow_start);
    }

    #[test]
    fn delay_is_clamped_by_rtt_and_steps_need_a_minute() {
        let mut now = Instant::now();
        let (mut l, mut rtte) = ledbat(now);
        rtte.sample(Duration::from_millis(30));
        l.on_delay_sample(now, 10_000);
        l.on_delay_sample(now, 500_000);
        // The minimum of the recent samples is 0 (the first sample is the base).
        assert_eq!(l.queuing_delay_us(), Some(0));
        now += HISTORY_STEP / 2;
        l.on_delay_sample(now, 10_000);
        assert_eq!(
            l.last_step + HISTORY_STEP / 2,
            now,
            "no step before a minute"
        );
    }

    #[test]
    fn respects_remote_window() {
        let now = Instant::now();
        let mut l = Ledbat::new(now, MSS);
        l.set_remote_window(3 * MSS);
        let rtte = RttEstimator::default();
        for _ in 0..100 {
            l.on_ack(now, MSS, &rtte);
        }
        assert_eq!(l.window(), 3 * MSS);
    }
}
