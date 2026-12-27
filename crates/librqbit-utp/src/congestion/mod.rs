// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-26: LEDBAT congestion
// control (ledbat.rs) and CongestionController::on_delay_sample, which receives the remote's
// one-way delay measurements. Licensed under Apache-2.0 like the rest of librqbit-utp; this
// notice satisfies section 4(b).

pub mod cubic;
pub mod ledbat;
pub mod tracing;

use std::time::Instant;

use crate::rtte::RttEstimator;

#[allow(unused_variables)]
pub trait CongestionController: Send + Sync + core::fmt::Debug {
    /// Returns the number of bytes that can be sent.
    fn window(&self) -> usize;

    fn sshthresh(&self) -> usize;

    fn set_mss(&mut self, mss: usize);

    fn smss(&self) -> usize;

    fn on_recovered(&mut self, new_cwnd_bytes: usize, new_sshthresh: usize);

    /// Increase the window on ACK
    fn on_ack(&mut self, now: Instant, len: usize, rtt: &RttEstimator);

    // NOT fast retransmit
    // flight_size per rfc5681
    fn on_retransmission_timeout(&mut self, now: Instant);

    fn on_enter_recovery(&mut self, now: Instant);

    fn set_remote_window(&mut self, win: usize);

    /// The remote's measurement of our one-way delay (BEP 29 "timestamp_difference_microseconds"
    /// of a packet it sent us), in microseconds. Delay-based controllers (LEDBAT) use it.
    fn on_delay_sample(&mut self, now: Instant, delay_us: u32) {}
}
