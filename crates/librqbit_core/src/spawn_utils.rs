// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29: spawn() has no periodic
//   timer unless TRACE logging is on.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{borrow::Cow, fmt::Display};

use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, error, trace};

/// Spawns a future with tracing instrumentation.
#[track_caller]
pub fn spawn<E: Display + Send + 'static>(
    span: tracing::Span,
    name: impl Into<Cow<'static, str>>,
    fut: impl std::future::Future<Output = Result<(), E>> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    let name = name.into();
    let fut = async move {
        trace!("started");
        tokio::pin!(fut);
        // qbt-rs: only when someone listens: every peer and every torrent has tasks, and each
        // would wake up every 5 seconds for nothing.
        let traced = tracing::enabled!(tracing::Level::TRACE);
        let mut trace_interval =
            traced.then(|| tokio::time::interval(std::time::Duration::from_secs(5)));

        let result = loop {
            tokio::select! {
                Some(_) = async { Some(trace_interval.as_mut()?.tick().await) }, if traced => {
                    trace!("still running")
                }
                r = &mut fut => break r,
            }
        };
        match result {
            Ok(_) => trace!("finished"),
            Err(e) => error!("{name} finished with error: {:#}", e),
        }
    }
    .instrument(span);
    tokio::task::spawn(fut)
}

#[track_caller]
pub fn spawn_with_cancel<E: Display + Send + 'static>(
    span: tracing::Span,
    name: impl Into<Cow<'static, str>>,
    cancellation_token: CancellationToken,
    fut: impl std::future::Future<Output = Result<(), E>> + Send + 'static,
) -> tokio::task::JoinHandle<()> {
    spawn(span, name, async move {
        tokio::select! {
            _ = cancellation_token.cancelled() => {
                debug!("task cancelled");
                Ok(())
            },
            r = fut => r
        }
    })
}
