// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-28: DiskBackedBitV counts the
// flushes it has queued and not yet written (PendingFlushes), so Session::stop can wait for them
// instead of hoping one second is enough (upstream #735).
// 2026-12-29: the bitfield isn't forced to the disk any more, see DiskBackedBitV.
// 2026-12-31: the flushing task and the open file exist only while there is something to write.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
};

use anyhow::Context;
use bitvec::{boxed::BitBox, order::Msb0, slice::BitSlice, vec::BitVec};
use parking_lot::Mutex;
use tracing::{Instrument, debug_span};

use crate::{spawn_utils::BlockingSpawner, storage::filesystem::OurFileExt};

pub trait BitV: Send + Sync {
    fn as_slice(&self) -> &BitSlice<u8, Msb0>;
    fn as_slice_mut(&mut self) -> &mut BitSlice<u8, Msb0>;
    fn into_dyn(self) -> Box<dyn BitV>;
    fn as_bytes(&self) -> &[u8];
    fn flush(&mut self, flush_async: bool) -> anyhow::Result<()>;
}

pub type BoxBitV = Box<dyn BitV>;

/// qbt-rs: bitfield flushes that were queued and not yet written to disk, for every
/// DiskBackedBitV of one store.
#[derive(Default)]
pub(crate) struct PendingFlushes {
    count: AtomicUsize,
    notify: tokio::sync::Notify,
}

impl PendingFlushes {
    fn add(&self) {
        self.count.fetch_add(1, Ordering::SeqCst);
    }

    fn done(&self, n: usize) {
        if n > 0 && self.count.fetch_sub(n, Ordering::SeqCst) == n {
            self.notify.notify_waiters();
        }
    }

    /// Returns once every flush queued so far has been written (or has failed).
    pub(crate) async fn wait(&self) {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.count.load(Ordering::SeqCst) == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// qbt-rs: written, but never fsynced. That was done after every 16 MiB of data, a forced disk
/// flush each time, and it was the wrong way round: the data itself isn't fsynced, so after a
/// power cut the bitfield could claim pieces the disk never got. Now the system writes both when
/// it sees fit. A crash of the process loses nothing either way.
pub struct DiskBackedBitV {
    bv: BitBox<u8, Msb0>,
    file: Arc<BitVFile>,
}

/// qbt-rs: what the flushes of a DiskBackedBitV need. The task that writes runs only while there
/// is something to write, and the file is open only then: every torrent has one of these.
struct BitVFile {
    filename: PathBuf,
    spawner: BlockingSpawner,
    pending: Arc<PendingFlushes>,
    runtime: tokio::runtime::Handle,
    flush: Mutex<Flush>,
}

#[derive(Default)]
struct Flush {
    /// The next one to write; a newer one replaces it.
    next: Option<BitBox<u8, Msb0>>,
    /// A task is writing, and will look for the next one when it is done.
    running: bool,
    /// Writing failed: the file was removed, and nothing more is written.
    failed: bool,
}

impl BitVFile {
    fn queue(self: &Arc<Self>, snapshot: BitBox<u8, Msb0>) -> anyhow::Result<()> {
        let mut flush = self.flush.lock();
        if flush.failed {
            anyhow::bail!("an earlier flush failed");
        }
        if flush.next.replace(snapshot).is_none() {
            self.pending.add();
        }
        if !flush.running {
            flush.running = true;
            let this = self.clone();
            self.runtime.spawn(
                async move { this.write_queued().await }
                    .instrument(debug_span!("diskbitv-flusher", filename = ?self.filename)),
            );
        }
        Ok(())
    }

    async fn write_queued(&self) {
        loop {
            let snapshot = {
                let mut flush = self.flush.lock();
                let Some(snapshot) = flush.next.take() else {
                    flush.running = false;
                    return;
                };
                snapshot
            };
            // Blocking file to avoid double-buffering and double-memcpy.
            let written = self
                .spawner
                .block_in_place_with_semaphore(|| {
                    // Not created: the torrent may have been deleted meanwhile.
                    let file = std::fs::OpenOptions::new().write(true).open(&self.filename);
                    match file {
                        Ok(file) => file.pwrite_all(0, snapshot.as_raw_slice()),
                        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                        Err(e) => Err(e.into()),
                    }
                })
                .await;
            let filename = &self.filename;
            if let Err(e) = written {
                tracing::error!(?filename, "error writing to bitv: {e:#}");
                if let Err(e) = tokio::fs::remove_file(filename).await {
                    tracing::error!(?filename, "error removing bitv: {e:#}");
                }
                let mut flush = self.flush.lock();
                flush.failed = true;
                // Nothing more will be written; that must not keep Session::stop waiting.
                if flush.next.take().is_some() {
                    self.pending.done(1);
                }
                self.pending.done(1);
                return;
            }
            self.pending.done(1);
        }
    }
}

impl DiskBackedBitV {
    fn send_flush(&self) -> anyhow::Result<()> {
        self.file.queue(self.bv.clone())
    }
}

impl Drop for DiskBackedBitV {
    fn drop(&mut self) {
        if self.send_flush().is_err() {
            tracing::warn!("error flushing bitv on drop: an earlier flush failed")
        }
    }
}

// NOTE on mmap. rqbit used it for a while, but it has issues on slow disks.
// We want writes to bitv to be instant in RAM. However when disk is slow, occasionally
// the writes stall which blocks the executor.
// Thus this separate "thread" of flushing was implemented.
impl DiskBackedBitV {
    pub(crate) async fn new(
        filename: PathBuf,
        spawner: BlockingSpawner,
        pending: Arc<PendingFlushes>,
    ) -> anyhow::Result<Self> {
        let buf = tokio::fs::read(&filename)
            .await
            .with_context(|| format!("error reading {filename:?}"))?;
        let bv = BitVec::from_vec(buf).into_boxed_bitslice();

        Ok(Self {
            bv,
            file: Arc::new(BitVFile {
                filename,
                spawner,
                pending,
                runtime: tokio::runtime::Handle::current(),
                flush: Default::default(),
            }),
        })
    }
}

#[async_trait::async_trait]
impl BitV for BitBox<u8, Msb0> {
    fn as_slice(&self) -> &BitSlice<u8, Msb0> {
        self.as_bitslice()
    }

    fn as_slice_mut(&mut self) -> &mut BitSlice<u8, Msb0> {
        self.as_mut_bitslice()
    }

    fn as_bytes(&self) -> &[u8] {
        self.as_raw_slice()
    }

    fn flush(&mut self, _flush_async: bool) -> anyhow::Result<()> {
        Ok(())
    }

    fn into_dyn(self) -> Box<dyn BitV> {
        Box::new(self)
    }
}

impl BitV for DiskBackedBitV {
    fn as_slice(&self) -> &BitSlice<u8, Msb0> {
        self.bv.as_bitslice()
    }

    fn as_slice_mut(&mut self) -> &mut BitSlice<u8, Msb0> {
        self.bv.as_mut_bitslice()
    }

    fn as_bytes(&self) -> &[u8] {
        self.bv.as_raw_slice()
    }

    fn flush(&mut self, _flush_async: bool) -> anyhow::Result<()> {
        self.send_flush()
    }

    fn into_dyn(self) -> Box<dyn BitV> {
        Box::new(self)
    }
}

impl BitV for Box<dyn BitV> {
    fn as_slice(&self) -> &BitSlice<u8, Msb0> {
        (**self).as_slice()
    }

    fn as_slice_mut(&mut self) -> &mut BitSlice<u8, Msb0> {
        (**self).as_slice_mut()
    }

    fn as_bytes(&self) -> &[u8] {
        (**self).as_bytes()
    }

    fn flush(&mut self, flush_async: bool) -> anyhow::Result<()> {
        (**self).flush(flush_async)
    }

    fn into_dyn(self) -> Box<dyn BitV> {
        self
    }
}
