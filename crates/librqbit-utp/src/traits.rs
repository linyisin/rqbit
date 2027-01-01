// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2027-01-01: Transport::set_dont_fragment.
// Licensed under Apache-2.0 like the rest of librqbit-utp; this notice satisfies section 4(b).

use std::{
    future::Future,
    net::SocketAddr,
    task::{Context, Poll},
    time::Instant,
};

use dontfrag::UdpSocketExt;
use librqbit_dualstack_sockets::{PollSendToVectored, UdpSocket};
use tracing::trace;

use crate::metrics::METRICS;

/// An abstraction for underlying transport. UDP is default, but can be swapped to a custom transport.
///
/// Tests use mock transport.
pub trait Transport: PollSendToVectored + Send + Sync + Unpin + 'static {
    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> impl Future<Output = std::io::Result<(usize, SocketAddr)>> + Send + Sync + 'a;

    fn send_to<'a>(
        &'a self,
        buf: &'a [u8],
        target: SocketAddr,
    ) -> impl Future<Output = std::io::Result<usize>> + Send + Sync + 'a;

    fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        target: SocketAddr,
    ) -> Poll<std::io::Result<usize>>;

    // The local address transport is bound to. Used only for logging.
    fn bind_addr(&self) -> SocketAddr;

    /// Whether the network has to drop the following packets when they are too large, instead of
    /// fragmenting them. Off, except while an MTU probe is sent.
    fn set_dont_fragment(&self, _on: bool) {}
}

impl Transport for UdpSocket {
    fn recv_from<'a>(
        &'a self,
        buf: &'a mut [u8],
    ) -> impl Future<Output = std::io::Result<(usize, SocketAddr)>> + Send + Sync + 'a {
        UdpSocket::recv_from(self, buf)
    }

    fn send_to<'a>(
        &'a self,
        buf: &'a [u8],
        target: SocketAddr,
    ) -> impl Future<Output = std::io::Result<usize>> + Send + Sync + 'a {
        UdpSocket::send_to(self, buf, target)
    }

    fn poll_send_to(
        &self,
        cx: &mut Context<'_>,
        buf: &[u8],
        target: SocketAddr,
    ) -> Poll<std::io::Result<usize>> {
        let res = UdpSocket::poll_send_to(self, cx, buf, target);
        if res.is_pending() {
            METRICS.send_poll_pending.increment(1);
        }
        res
    }

    fn bind_addr(&self) -> SocketAddr {
        UdpSocket::bind_addr(self)
    }

    fn set_dont_fragment(&self, on: bool) {
        // IPv4 on a dual stack socket needs the IPv4 option.
        let v4 = self.socket().set_dontfrag_v4(on);
        let v6 = match UdpSocket::bind_addr(self) {
            SocketAddr::V4(_) => Ok(()),
            SocketAddr::V6(_) => self.socket().set_dontfrag_v6(on),
        };
        if let Err(e) = v4.and(v6) {
            trace!(on, "error setting DONTFRAG: {e:#}");
        }
    }
}

// A trait for mocking stuff in tests.
pub trait UtpEnvironment: Send + Sync + Unpin + 'static {
    fn now(&self) -> Instant;
    fn copy(&self) -> Self;
    fn random_u16(&self) -> u16;
}

#[derive(Default, Clone, Copy)]
pub struct DefaultUtpEnvironment {}

impl UtpEnvironment for DefaultUtpEnvironment {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn copy(&self) -> Self {
        *self
    }

    fn random_u16(&self) -> u16 {
        rand::random()
    }
}
