// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-25: Probe also records
// set_file_naming() and preallocate(), and assert_forwards_defaults() checks them.
// 2026-12-29: and set_file_wanted(), will_read().
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

// A storage that records what reached it, to check the wrappers around one against.
//
// A middleware is transparent: anything it has no opinion about has to reach what it
// wraps. The methods that make that easy to get wrong are the ones [`TorrentStorage`]
// gives a default, because forgetting one still compiles and then answers something
// plausible of its own instead of asking the storage underneath.

use std::path::Path;

use librqbit_core::{
    constants::CHUNK_SIZE,
    lengths::{Lengths, ValidPieceIndex},
};
use parking_lot::Mutex;

use crate::{
    ManagedTorrentShared, TorrentMetadata,
    storage::{FileNaming, TorrentStorage},
};

pub(crate) const PIECE_LEN: u32 = CHUNK_SIZE * 2;
pub(crate) const NUM_PIECES: u32 = 2;

pub(crate) fn lengths() -> Lengths {
    Lengths::new(PIECE_LEN as u64 * NUM_PIECES as u64, PIECE_LEN).unwrap()
}

pub(crate) fn piece(id: u32) -> ValidPieceIndex {
    lengths().validate_piece_index(id).unwrap()
}

#[derive(Default)]
pub(crate) struct Probe {
    /// The pieces on_piece_completed() was called for, in order.
    pub completed: Mutex<Vec<u32>>,
    /// qbt-rs: what set_file_naming() was called with, in order.
    pub naming: Mutex<Vec<(usize, FileNaming)>>,
    /// qbt-rs: what preallocate() was called with, in order.
    pub preallocated: Mutex<Vec<(usize, u64)>>,
    /// qbt-rs: what will_read() was called with, in order.
    pub will_read: Mutex<Vec<(usize, u64, u64)>>,
    /// qbt-rs: what set_file_wanted() was called with, in order.
    pub wanted: Mutex<Vec<(usize, bool)>>,
}

impl TorrentStorage for Probe {
    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, _file_id: usize, _offset: u64, _buf: &mut [u8]) -> anyhow::Result<()> {
        Ok(())
    }

    fn pwrite_all(&self, _file_id: usize, _offset: u64, _buf: &[u8]) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_file(&self, _file_id: usize, _filename: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        anyhow::bail!("not used")
    }

    fn on_piece_completed(&self, piece_index: ValidPieceIndex) -> anyhow::Result<()> {
        self.completed.lock().push(piece_index.get());
        Ok(())
    }

    fn set_file_naming(&self, file_id: usize, naming: FileNaming) -> anyhow::Result<()> {
        self.naming.lock().push((file_id, naming));
        Ok(())
    }

    fn preallocate(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.preallocated.lock().push((file_id, length));
        Ok(())
    }

    fn set_file_wanted(&self, file_id: usize, wanted: bool) -> anyhow::Result<()> {
        self.wanted.lock().push((file_id, wanted));
        Ok(())
    }

    fn will_read(&self, file_id: usize, offset: u64, len: u64) {
        self.will_read.lock().push((file_id, offset, len));
    }
}

// Everything a wrapper has to pass through to the storage it wraps and can't decide on
// its own. Called from each middleware's own tests, where its private fields are.
pub(crate) fn assert_forwards_defaults<S: TorrentStorage>(storage: &S, probe: &Probe) {
    storage.on_piece_completed(piece(1)).unwrap();
    assert_eq!(
        *probe.completed.lock(),
        vec![1],
        "on_piece_completed() didn't reach the storage: a store that makes a piece \
         visible there never gets told"
    );
    let naming = FileNaming {
        incomplete: true,
        unwanted: false,
    };
    storage.set_file_naming(1, naming).unwrap();
    assert_eq!(
        *probe.naming.lock(),
        vec![(1, naming)],
        "set_file_naming() didn't reach the storage: files keep their old names on disk"
    );
    storage.preallocate(1, 10).unwrap();
    assert_eq!(
        *probe.preallocated.lock(),
        vec![(1, 10)],
        "preallocate() didn't reach the storage: the disk space is never reserved"
    );
    storage.set_file_wanted(1, false).unwrap();
    assert_eq!(
        *probe.wanted.lock(),
        vec![(1, false)],
        "set_file_wanted() didn't reach the storage: files nobody wants get created"
    );
    storage.will_read(1, 10, 20);
    assert_eq!(
        *probe.will_read.lock(),
        vec![(1, 10, 20)],
        "will_read() didn't reach the storage: uploads are read from the disk block by block"
    );
}
