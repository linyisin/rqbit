// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29.
// Licensed under Apache-2.0 like the rest of rqbit.

//! Turns the 16 KiB chunks of one piece into few, large writes, and hashes them on the way.
//!
//! Every in-flight piece has a [`PieceWriter`]. It collects chunks in memory, in segments of 1 MiB
//! (less when many pieces are being downloaded, see [`Buffers::segment_size`]), in whatever order they arrive (libtorrent sends blocks as its disk threads
//! finish reading them). Every chunk has a buffer of its own ([`Chunk`]), into which it is received
//! from the socket if possible, so the task of the peer doesn't even copy it. Hashing and writing are
//! [`PieceWriter::work`], which another thread does once the next segment of the piece is
//! complete, so the peer goes on sending meanwhile.
//!
//! So a piece isn't read back from the disk to check it, there is one write instead of 64 per MiB,
//! and the last segment of a piece that fails the check is never written.
//!
//! Without room in memory, chunks are written directly and read back when their segment is
//! complete.
//!
//! What is in memory is lost when the process dies, but so is any unfinished piece: only complete
//! pieces are recorded.

use std::{
    collections::BTreeMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering},
    },
    time::Duration,
};

use librqbit_core::{
    constants::CHUNK_SIZE,
    lengths::{ChunkInfo, ValidPieceIndex},
};
use parking_lot::{Mutex, MutexGuard};
use tokio::sync::Notify;

use crate::{
    disk_stats::DiskStats,
    file_ops::{FileOps, PieceHasher},
};

/// The most that is collected before it is hashed and written.
const MAX_SEGMENT: u32 = 1024 * 1024;

/// The most that all pieces may have in memory.
const MAX_BUFFERED: usize = 64 * 1024 * 1024;

/// With this much waiting to be hashed and written, peers aren't read from until there is less:
/// the disk is slower than they are. It is also about what a pause at that moment loses.
const MAX_WAITING: usize = 4 * 1024 * 1024;

/// Unused buffers that are kept: 4 MiB. New memory costs a page fault per 4 KiB.
const MAX_SPARE: usize = 256;

/// The memory of all pieces of the process.
static BUFFERS: Buffers = Buffers::new();

#[derive(Debug)]
struct Buffers {
    /// Bytes in memory.
    used: AtomicUsize,
    /// The part of `used` that is ready to be hashed and written.
    waiting: AtomicUsize,
    less_waiting: Notify,
    spare: Mutex<Vec<Box<[u8]>>>,
}

impl Buffers {
    const fn new() -> Self {
        Self {
            used: AtomicUsize::new(0),
            waiting: AtomicUsize::new(0),
            less_waiting: Notify::const_new(),
            spare: Mutex::new(Vec::new()),
        }
    }

    /// The size of the segments of the next piece. Every peer downloads its own piece, so with
    /// many peers there are many incomplete segments.
    fn segment_size(&self) -> u32 {
        let used = self.used.load(Ordering::Relaxed);
        if used < MAX_BUFFERED / 2 {
            MAX_SEGMENT
        } else if used < MAX_BUFFERED / 4 * 3 {
            256 * 1024
        } else {
            64 * 1024
        }
    }

    /// Memory for a chunk, if there is room.
    fn take(&'static self) -> Option<Buffer> {
        self.used
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
                Some(used + CHUNK_SIZE as usize).filter(|total| *total <= MAX_BUFFERED)
            })
            .ok()?;
        let spare = self.spare.lock().pop();
        Some(Buffer {
            data: spare.unwrap_or_else(|| vec![0; CHUNK_SIZE as usize].into()),
            buffers: self,
        })
    }

    /// The disk doesn't keep up: `wait_for_disk` would wait.
    fn is_disk_behind(&self) -> bool {
        let waiting = self.waiting.load(Ordering::Relaxed);
        let no_room = self.used.load(Ordering::Relaxed) + CHUNK_SIZE as usize > MAX_BUFFERED;
        // Only what is waiting is sure to go away: the other segments may need data from the very
        // peer that would wait.
        waiting >= MAX_WAITING || (no_room && waiting > 0)
    }

    async fn wait_for_disk(&self) {
        loop {
            let less = self.less_waiting.notified();
            if !self.is_disk_behind() {
                return;
            }
            less.await;
        }
    }
}

/// The memory for one chunk. Its contents are arbitrary at first.
struct Buffer {
    data: Box<[u8]>,
    buffers: &'static Buffers,
}

impl Drop for Buffer {
    fn drop(&mut self) {
        let left = self
            .buffers
            .used
            .fetch_sub(CHUNK_SIZE as usize, Ordering::Relaxed)
            - CHUNK_SIZE as usize;
        let mut spare = self.buffers.spare.lock();
        if left == 0 {
            // Nothing is being downloaded, or slowly.
            *spare = Vec::new();
        } else if spare.len() < MAX_SPARE {
            spare.push(std::mem::take(&mut self.data));
        }
    }
}

/// A chunk in memory, or where one is being received.
pub(crate) struct Chunk {
    pub info: ChunkInfo,
    buffer: Buffer,
}

impl Chunk {
    /// `None` if there is no room.
    pub fn new(info: ChunkInfo) -> Option<Self> {
        Self::new_in(&BUFFERS, info)
    }

    /// The same, but also `None` if the disk is behind. Nothing should be received then.
    pub fn new_to_receive(info: ChunkInfo) -> Option<Self> {
        if BUFFERS.is_disk_behind() {
            return None;
        }
        Self::new(info)
    }

    fn new_in(buffers: &'static Buffers, info: ChunkInfo) -> Option<Self> {
        let mut buffer = buffers.take()?;
        // In BitTorrent v2 torrents a chunk may end before its place in the piece does. The rest is
        // padding.
        buffer.data[info.size as usize..].fill(0);
        Some(Self { info, buffer })
    }

    pub fn data_mut(&mut self) -> &mut [u8] {
        &mut self.buffer.data[..self.info.size as usize]
    }

    /// The data is in two parts because it comes from a ring buffer.
    pub fn copy_from(&mut self, [first, second]: [&[u8]; 2]) {
        let (a, b) = self.data_mut().split_at_mut(first.len());
        a.copy_from_slice(first);
        b.copy_from_slice(second);
    }
}

/// The writer of an in-flight piece, shared by the peer task and the thread that writes.
#[derive(Debug, Default)]
pub struct SharedPieceWriter {
    /// The piece was given back or taken over by another peer. What this writer has is useless,
    /// and must not be written anymore: it could overwrite what the next one writes.
    abandoned: AtomicBool,
    received_chunks: AtomicU32,
    writer: Mutex<PieceWriter>,
}

impl SharedPieceWriter {
    pub(crate) fn on_chunk_received(&self) {
        self.received_chunks.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn received_chunks(&self) -> u32 {
        self.received_chunks.load(Ordering::Relaxed)
    }

    pub(crate) fn abandon(&self) {
        self.abandoned.store(true, Ordering::Release);
    }

    pub(crate) fn is_abandoned(&self) -> bool {
        self.abandoned.load(Ordering::Acquire)
    }

    pub(crate) fn lock(&self) -> MutexGuard<'_, PieceWriter> {
        self.writer.lock()
    }
}

pub struct PieceWriter {
    buffers: &'static Buffers,
    segment_size: u32,
    /// Segments that aren't hashed yet, by their position in the piece.
    segments: BTreeMap<u32, Segment>,
    received_chunks: u32,
    /// The segments before this one are complete.
    complete_until: u32,
    /// The segments before this one were taken by `work`.
    taken_until: u32,
    /// Has seen all segments before `taken_until`, unless `work` has it right now.
    hasher: Option<PieceHasher>,
    /// Somebody is doing `work`.
    working: bool,
    /// Set once all chunks are there: how long the download took.
    downloaded_in: Option<Duration>,
}

impl Default for PieceWriter {
    fn default() -> Self {
        Self::new(&BUFFERS)
    }
}

impl std::fmt::Debug for PieceWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PieceWriter")
            .field("received_chunks", &self.received_chunks)
            .field("written_segments", &self.taken_until)
            .finish()
    }
}

/// What to do with a received chunk.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Added {
    /// The writer has it. `piece_complete`: it was the last one.
    Taken { piece_complete: bool },
    /// It isn't needed.
    Duplicate,
}

/// The result of `work`.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Worked {
    /// The rest of the piece isn't there yet, or someone else is working on it, or it was
    /// abandoned.
    NotDone,
    /// The whole piece was checked. If its hash is right, all of it is written.
    Checked { ok: bool, downloaded_in: Duration },
}

impl PieceWriter {
    fn new(buffers: &'static Buffers) -> Self {
        Self {
            buffers,
            segment_size: buffers.segment_size(),
            segments: BTreeMap::new(),
            received_chunks: 0,
            complete_until: 0,
            taken_until: 0,
            hasher: None,
            working: false,
            downloaded_in: None,
        }
    }

    /// Takes a received chunk.
    pub(crate) fn add(&mut self, piece_length: u32, chunk: Chunk) -> Added {
        let Some((segment, index)) = self.segment_for(piece_length, &chunk.info) else {
            return Added::Duplicate;
        };
        segment.chunks[index] = Place::Memory(chunk.buffer);
        self.added(piece_length)
    }

    /// The chunk is on the disk already.
    pub(crate) fn written_directly(&mut self, piece_length: u32, chunk: &ChunkInfo) -> Added {
        let Some((segment, index)) = self.segment_for(piece_length, chunk) else {
            return Added::Duplicate;
        };
        segment.chunks[index] = Place::Disk;
        self.added(piece_length)
    }

    /// The segment of a chunk that wasn't received yet, and the chunk's index in it.
    fn segment_for(
        &mut self,
        piece_length: u32,
        chunk: &ChunkInfo,
    ) -> Option<(&mut Segment, usize)> {
        let size = self.segment_size;
        let index = chunk.offset / size;
        if index < self.complete_until {
            return None;
        }
        let segment = self
            .segments
            .entry(index)
            .or_insert_with(|| Segment::new((piece_length - index * size).min(size), self.buffers));
        let in_segment = (chunk.offset % size / CHUNK_SIZE) as usize;
        if !matches!(segment.chunks[in_segment], Place::Missing) {
            return None;
        }
        segment.missing -= 1;
        Some((segment, in_segment))
    }

    fn added(&mut self, piece_length: u32) -> Added {
        self.received_chunks += 1;
        while let Some(segment) = self.segments.get_mut(&self.complete_until)
            && segment.missing == 0
        {
            segment.wait();
            self.complete_until += 1;
        }
        Added::Taken {
            piece_complete: self.received_chunks == piece_length.div_ceil(CHUNK_SIZE),
        }
    }

    /// All chunks are there, and nobody else can get the piece while it is being checked.
    pub(crate) fn set_downloaded(&mut self, downloaded_in: Duration) {
        self.downloaded_in = Some(downloaded_in);
    }

    /// If this isn't 0, the caller has to see to it that `work` is called: about so many bytes are
    /// ready.
    pub(crate) fn start_working(&mut self) -> u32 {
        if self.working || self.taken_until == self.complete_until {
            return 0;
        }
        self.working = true;
        self.segments
            .range(self.taken_until..self.complete_until)
            .map(|(_, segment)| segment.len)
            .sum()
    }
}

/// Hashes and writes the segments that are complete, in order. To be called if `start_working`
/// says so. `piece_lock` keeps the writers of a piece that changes hands from writing at the same
/// time.
///
/// The error may be any that the storage returns.
pub(crate) fn work(
    shared: &Arc<SharedPieceWriter>,
    ops: &FileOps<'_>,
    piece: ValidPieceIndex,
    piece_lock: &parking_lot::RwLock<()>,
) -> anyhow::Result<Worked> {
    let piece_length = ops.piece_length(piece);
    loop {
        let (start, mut segment, mut hasher) = {
            let mut writer = shared.lock();
            if writer.taken_until == writer.complete_until {
                writer.working = false;
                return Ok(Worked::NotDone);
            }
            let index = writer.taken_until;
            writer.taken_until += 1;
            let Some(segment) = writer.segments.remove(&index) else {
                anyhow::bail!("bug: a complete segment is missing");
            };
            let hasher = writer.hasher.take().unwrap_or_else(|| ops.piece_hasher());
            (index * writer.segment_size, segment, hasher)
        };
        let is_last = start + segment.len == piece_length;

        let _guard = piece_lock.write();
        if shared.is_abandoned() {
            return Ok(Worked::NotDone);
        }
        segment.load(ops, piece, start)?;
        segment.hash(ops, &mut hasher, piece, start);
        if !is_last {
            segment.write(ops, piece, start)?;
            shared.lock().hasher = Some(hasher);
            continue;
        }
        let ok = ops.piece_hash_matches(piece, hasher)?;
        if ok {
            segment.write(ops, piece, start)?;
        }
        let downloaded_in = shared.lock().downloaded_in.unwrap_or_default();
        return Ok(Worked::Checked { ok, downloaded_in });
    }
}

/// Waits until the disk has caught up, if necessary.
pub(crate) async fn wait_for_disk(stats: &DiskStats) {
    if BUFFERS.is_disk_behind() {
        let _waiting = stats.peer_waits_to_write();
        BUFFERS.wait_for_disk().await
    }
}

/// Bytes in memory, and the part of them that is ready to be written.
pub(crate) fn buffered() -> (u64, u64) {
    let bytes = |counter: &AtomicUsize| counter.load(Ordering::Relaxed) as u64;
    (bytes(&BUFFERS.used), bytes(&BUFFERS.waiting))
}

enum Place {
    Missing,
    /// It isn't on the disk.
    Memory(Buffer),
    /// It was written directly.
    Disk,
    /// ... and read back.
    Loaded(Box<[u8]>),
}

struct Segment {
    len: u32,
    chunks: Vec<Place>,
    missing: usize,
    buffers: &'static Buffers,
    /// Bytes counted in `Buffers::waiting`.
    waiting: usize,
}

impl Segment {
    fn new(len: u32, buffers: &'static Buffers) -> Self {
        let chunks = len.div_ceil(CHUNK_SIZE) as usize;
        Self {
            len,
            chunks: std::iter::repeat_with(|| Place::Missing)
                .take(chunks)
                .collect(),
            missing: chunks,
            buffers,
            waiting: 0,
        }
    }

    fn wait(&mut self) {
        let in_memory = |c: &&Place| matches!(c, Place::Memory(_));
        self.waiting = self.chunks.iter().filter(in_memory).count() * CHUNK_SIZE as usize;
        self.buffers
            .waiting
            .fetch_add(self.waiting, Ordering::Relaxed);
    }

    /// Where the chunks start in the segment, and how long they are.
    fn places(&self) -> impl Iterator<Item = (u32, usize)> + use<> {
        let len = self.len;
        (0..len)
            .step_by(CHUNK_SIZE as usize)
            .map(move |start| (start, (len - start).min(CHUNK_SIZE) as usize))
    }

    /// Reads the chunks that were written directly.
    fn load(
        &mut self,
        ops: &FileOps<'_>,
        piece: ValidPieceIndex,
        start: u32,
    ) -> anyhow::Result<()> {
        for ((offset, len), chunk) in self.places().zip(&mut self.chunks) {
            if matches!(chunk, Place::Disk) {
                // It is short-lived, so it isn't counted.
                let mut data = vec![0; len].into_boxed_slice();
                ops.read(piece, start + offset, &mut data)?;
                *chunk = Place::Loaded(data);
            }
        }
        Ok(())
    }

    fn hash(
        &self,
        ops: &FileOps<'_>,
        hasher: &mut PieceHasher,
        piece: ValidPieceIndex,
        start: u32,
    ) {
        for ((offset, len), chunk) in self.places().zip(&self.chunks) {
            if let Place::Memory(Buffer { data, .. }) | Place::Loaded(data) = chunk {
                ops.hash_received(hasher, piece, start + offset, &data[..len]);
            }
        }
    }

    /// Writes the chunks that are only in memory.
    fn write(&self, ops: &FileOps<'_>, piece: ValidPieceIndex, start: u32) -> anyhow::Result<()> {
        let mut together: Vec<&[u8]> = Vec::with_capacity(self.chunks.len());
        let mut from = 0;
        for ((offset, len), chunk) in self.places().zip(&self.chunks) {
            if let Place::Memory(buffer) = chunk {
                if together.is_empty() {
                    from = offset;
                }
                together.push(&buffer.data[..len]);
            } else if !together.is_empty() {
                ops.write(piece, start + from, &together)?;
                together.clear();
            }
        }
        if !together.is_empty() {
            ops.write(piece, start + from, &together)?;
        }
        Ok(())
    }
}

impl Drop for Segment {
    fn drop(&mut self) {
        self.chunks.clear();
        if self.waiting > 0 {
            self.buffers
                .waiting
                .fetch_sub(self.waiting, Ordering::Relaxed);
            self.buffers.less_waiting.notify_waiters();
        }
    }
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use std::path::Path;

    use buffers::ByteBufOwned;
    use librqbit_core::torrent_metainfo::{
        TorrentMetaV1File, TorrentMetaV1Info, ValidatedTorrentMetaV1Info,
    };
    use parking_lot::RwLock;
    use sha1w::{ISha1, Sha1};

    use super::*;
    use crate::{
        ManagedTorrentShared, TorrentMetadata, file_info::FileInfo, storage::TorrentStorage,
        type_aliases::FileInfos,
    };

    const RUN: usize = MAX_SEGMENT as usize;
    const PIECE: usize = 2 * RUN;
    const A: usize = PIECE + RUN + 5000;
    const PADDING: usize = 2 * PIECE - A;
    const B: usize = 100_000;

    fn buffers() -> &'static Buffers {
        Box::leak(Box::new(Buffers::new()))
    }

    #[derive(Default)]
    struct Memory {
        files: Vec<Mutex<Vec<u8>>>,
        writes: AtomicUsize,
        reads: AtomicUsize,
    }

    impl TorrentStorage for Memory {
        fn init(&mut self, _: &ManagedTorrentShared, _: &TorrentMetadata) -> anyhow::Result<()> {
            Ok(())
        }
        fn pread_exact(&self, id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
            self.reads.fetch_add(1, Ordering::Relaxed);
            buf.copy_from_slice(&self.files[id].lock()[offset as usize..][..buf.len()]);
            Ok(())
        }
        fn pwrite_all(&self, id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
            if !buf.is_empty() {
                self.writes.fetch_add(1, Ordering::Relaxed);
                self.files[id].lock()[offset as usize..][..buf.len()].copy_from_slice(buf);
            }
            Ok(())
        }
        fn pwrite_all_vectored(
            &self,
            id: usize,
            offset: u64,
            bufs: &[std::io::IoSlice<'_>],
        ) -> anyhow::Result<usize> {
            let all = bufs.iter().flat_map(|b| b.iter().copied());
            let all: Vec<u8> = all.collect();
            self.pwrite_all(id, offset, &all)?;
            Ok(all.len())
        }
        fn remove_file(&self, _: usize, _: &Path) -> anyhow::Result<()> {
            Ok(())
        }
        fn remove_directory_if_empty(&self, _: &Path) -> anyhow::Result<()> {
            Ok(())
        }
        fn ensure_file_length(&self, _: usize, _: u64) -> anyhow::Result<()> {
            Ok(())
        }
        fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
            anyhow::bail!("not used")
        }
    }

    /// a.bin (ends inside piece 1), padding up to the end of piece 1, b.bin.
    struct Fixture {
        data: Vec<u8>,
        info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
        file_infos: FileInfos,
        storage: Memory,
        buffers: &'static Buffers,
    }

    impl Fixture {
        fn new() -> Self {
            let mut data: Vec<u8> = (0..A + PADDING + B)
                .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
                .collect();
            data[A..A + PADDING].fill(0);
            let pieces: Vec<u8> = data
                .chunks(PIECE)
                .flat_map(|p| {
                    let mut h = Sha1::new();
                    h.update(p);
                    h.finish()
                })
                .collect();
            let owned = |b: &[u8]| ByteBufOwned::from(b.to_vec());
            let file = |name: &str, length: usize, attr: Option<&str>| TorrentMetaV1File {
                length: length as u64,
                path: vec![owned(name.as_bytes())],
                attr: attr.map(|a| owned(a.as_bytes())),
                sha1: None,
                symlink_path: None,
            };
            let info = TorrentMetaV1Info {
                name: Some(owned(b"t")),
                pieces: owned(&pieces),
                piece_length: PIECE as u32,
                files: Some(vec![
                    file("a.bin", A, None),
                    file("pad", PADDING, Some("p")),
                    file("b.bin", B, None),
                ]),
                ..Default::default()
            }
            .validate()
            .unwrap();
            let file_infos: FileInfos = info
                .iter_file_details_ext()
                .map(|f| FileInfo {
                    relative_filename: f.details.filename.to_pathbuf(),
                    offset_in_torrent: f.offset,
                    piece_range: f.pieces,
                    attrs: f.details.attrs(),
                    len: f.details.len,
                })
                .collect();
            assert!(file_infos[1].attrs.padding);
            let storage = Memory {
                files: [A, PADDING, B].map(|len| Mutex::new(vec![0; len])).into(),
                ..Default::default()
            };
            Self {
                data,
                info,
                file_infos,
                storage,
                buffers: buffers(),
            }
        }

        fn writer(&self) -> Arc<SharedPieceWriter> {
            Arc::new(SharedPieceWriter {
                abandoned: AtomicBool::new(false),
                received_chunks: AtomicU32::new(0),
                writer: Mutex::new(PieceWriter::new(self.buffers)),
            })
        }

        fn ops(&self) -> FileOps<'_> {
            FileOps::new(&self.info, &self.storage, &self.file_infos)
        }

        fn piece(&self, id: u32) -> ValidPieceIndex {
            self.info.lengths().validate_piece_index(id).unwrap()
        }

        fn chunks(&self, piece: u32) -> Vec<ChunkInfo> {
            let piece = self.piece(piece);
            self.info.lengths().iter_chunk_infos(piece).collect()
        }

        /// Adds a chunk like receive_chunk() does; `damage` is XORed into its data. Returns
        /// whether there is work.
        fn add(&self, shared: &Arc<SharedPieceWriter>, chunk: &ChunkInfo, damage: u8) -> bool {
            let start = self.info.lengths().chunk_absolute_offset(chunk) as usize;
            let data: Vec<u8> = self.data[start..][..chunk.size as usize]
                .iter()
                .map(|b| b ^ damage)
                .collect();
            let piece_length = self.info.lengths().piece_length(chunk.piece_index);
            let in_memory = Chunk::new_in(self.buffers, *chunk);
            let mut writer = shared.lock();
            let added = if let Some(mut in_memory) = in_memory {
                let (first, second) = data.split_at(data.len() / 3);
                in_memory.copy_from([first, second]);
                writer.add(piece_length, in_memory)
            } else {
                self.ops()
                    .write(chunk.piece_index, chunk.offset, &[&data])
                    .unwrap();
                writer.written_directly(piece_length, chunk)
            };
            match added {
                Added::Taken { piece_complete } => {
                    if piece_complete {
                        writer.set_downloaded(TIME);
                    }
                    writer.start_working() > 0
                }
                Added::Duplicate => false,
            }
        }

        fn work(&self, shared: &Arc<SharedPieceWriter>, piece: u32) -> Worked {
            work(shared, &self.ops(), self.piece(piece), &RwLock::new(())).unwrap()
        }

        /// Adds the chunks and works whenever there is something to do. The last result.
        fn download<'a>(
            &self,
            piece: u32,
            chunks: impl IntoIterator<Item = &'a ChunkInfo>,
            damage: u8,
        ) -> Worked {
            let shared = self.writer();
            let mut result = Worked::NotDone;
            for chunk in chunks {
                assert_eq!(result, Worked::NotDone);
                if self.add(&shared, chunk, damage) {
                    result = self.work(&shared, piece);
                }
            }
            result
        }

        /// (writes, reads) since the last call.
        fn accesses(&self) -> (usize, usize) {
            let take = |n: &AtomicUsize| n.swap(0, Ordering::Relaxed);
            (take(&self.storage.writes), take(&self.storage.reads))
        }

        /// What was written of the piece is right, and nothing went to the padding file.
        fn assert_written(&self, piece: u32) {
            assert!(self.ops().check_piece(self.piece(piece)).unwrap());
            assert!(self.storage.files[1].lock().iter().all(|b| *b == 0));
            self.accesses();
        }
    }

    const TIME: Duration = Duration::from_secs(3);

    fn checked(ok: bool) -> Worked {
        Worked::Checked {
            ok,
            downloaded_in: TIME,
        }
    }

    #[test]
    fn test_pieces_need_few_writes_and_no_reads_in_any_order() {
        let f = Fixture::new();
        // Two segments; one segment and the 5000 bytes before the padding; one small piece.
        for (piece, writes) in [(0, 2), (1, 2), (2, 1)] {
            let in_order = f.chunks(piece);
            let mut swapped = f.chunks(piece);
            swapped.swap(1, 3);
            let mut reversed = f.chunks(piece);
            reversed.reverse();
            for order in [in_order, swapped, reversed] {
                assert_eq!(f.download(piece, &order, 0), checked(true));
                assert_eq!(f.accesses(), (writes, 0), "piece {piece}");
                f.assert_written(piece);
            }
        }
    }

    #[test]
    fn test_padding_that_is_not_zero_is_ignored() {
        let f = Fixture::new();
        let shared = f.writer();
        for chunk in f.chunks(1) {
            let start = f.info.lengths().chunk_absolute_offset(&chunk) as usize;
            f.add(&shared, &chunk, u8::from(start >= A));
        }
        assert_eq!(f.work(&shared, 1), checked(true));
        f.assert_written(1);
    }

    // BitTorrent v2: the chunk at the end of a file is shorter than its place, which ends with
    // padding. The buffer is an old one.
    #[test]
    fn test_what_follows_a_short_chunk_is_zero() {
        let f = Fixture::new();
        let mut info = f.chunks(0)[0];
        let mut other = f.buffers.take().unwrap();
        // Something else is in memory, so buffers are kept.
        let _other = f.buffers.take().unwrap();
        other.data.fill(0xff);
        drop(other);
        assert_eq!(f.buffers.spare.lock().len(), 1);
        info.size = 150;
        let mut chunk = Chunk::new_in(f.buffers, info).unwrap();
        chunk.copy_from([&[1; 100], &[2; 50]]);
        let data = &chunk.buffer.data;
        assert_eq!(data[..100], [1; 100]);
        assert_eq!(data[100..150], [2; 50]);
        assert!(data[150..].iter().all(|b| *b == 0));
    }

    #[test]
    fn test_bad_data_in_memory_is_not_written() {
        let f = Fixture::new();
        assert_eq!(f.download(2, &f.chunks(2), 1), checked(false));
        assert_eq!(f.accesses(), (0, 0));
        // The second segment of a larger piece isn't either.
        assert_eq!(f.download(0, &f.chunks(0), 1), checked(false));
        assert_eq!(f.accesses(), (1, 0));
    }

    #[test]
    fn test_only_one_works_on_a_piece() {
        let f = Fixture::new();
        let chunks = f.chunks(0);
        let shared = f.writer();
        let (first, second) = chunks.split_at(chunks.len() / 2);
        let started = |chunks: &[ChunkInfo]| chunks.iter().filter(|c| f.add(&shared, c, 0)).count();
        assert_eq!(started(first), 1);
        // Received again, and the second segment while the first one is still waiting.
        assert_eq!(started(first), 0);
        assert_eq!(started(second), 0);
        assert_eq!(f.work(&shared, 0), checked(true));
        f.assert_written(0);
    }

    // Another peer took the piece over: what the first one sent, maybe bad, isn't written over the
    // data of the second one.
    #[test]
    fn test_an_abandoned_writer_does_not_write() {
        let f = Fixture::new();
        let chunks = f.chunks(0);
        let old = f.writer();
        for chunk in &chunks {
            f.add(&old, chunk, 1);
        }
        old.abandon();
        assert_eq!(f.download(0, &chunks, 0), checked(true));
        f.accesses();
        assert_eq!(f.work(&old, 0), Worked::NotDone);
        assert_eq!(f.accesses(), (0, 0));
        f.assert_written(0);
    }

    #[test]
    fn test_without_room_in_memory_chunks_are_written_directly() {
        let f = Fixture::new();
        let chunks = f.chunks(0);
        let shared = f.writer();
        let (in_memory, direct) = chunks.split_at(10);
        for chunk in in_memory {
            f.add(&shared, chunk, 0);
        }
        f.buffers.used.fetch_add(MAX_BUFFERED, Ordering::Relaxed);
        for chunk in direct {
            f.add(&shared, chunk, 0);
        }
        f.buffers.used.fetch_sub(MAX_BUFFERED, Ordering::Relaxed);
        assert_eq!(f.work(&shared, 0), checked(true));
        // The ten chunks at once. The others are written one by one, and read back.
        assert_eq!(f.accesses(), (1 + direct.len(), direct.len()));
        f.assert_written(0);
    }

    #[test]
    fn test_many_pieces_get_smaller_segments() {
        for (used, size) in [
            (0, 1024 * 1024),
            (MAX_BUFFERED / 2, 256 * 1024),
            (MAX_BUFFERED / 4 * 3, 64 * 1024),
        ] {
            let f = Fixture::new();
            f.buffers.used.store(used, Ordering::Relaxed);
            for piece in 0..3 {
                assert_eq!(f.writer().lock().segment_size, size);
                assert_eq!(f.download(piece, &f.chunks(piece), 0), checked(true));
                if piece == 0 {
                    assert_eq!(f.accesses(), (PIECE / size as usize, 0));
                }
                f.assert_written(piece);
            }
            assert_eq!(f.buffers.used.load(Ordering::Relaxed), used);
        }
    }

    #[test]
    fn test_buffers_are_used_again() {
        let buffers = buffers();
        let take = |n: usize| -> Vec<_> { (0..n).map(|_| buffers.take().unwrap()).collect() };
        let spare = || buffers.spare.lock().len();
        let first = take(1);
        drop(take(3));
        assert_eq!(spare(), 3);
        drop(take(2));
        assert_eq!(spare(), 3);
        drop(take(MAX_SPARE + 10));
        assert_eq!(spare(), MAX_SPARE);
        // Nothing is being downloaded.
        drop(first);
        assert_eq!(spare(), 0);
        assert_eq!(buffers.used.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn test_memory_is_given_back() {
        let f = Fixture::new();
        let used = || f.buffers.used.load(Ordering::Relaxed);
        let waiting = || f.buffers.waiting.load(Ordering::Relaxed);
        let shared = f.writer();
        let chunks = f.chunks(0);
        for chunk in &chunks[..10] {
            f.add(&shared, chunk, 0);
        }
        assert_eq!(used(), 10 * CHUNK_SIZE as usize);
        assert_eq!(waiting(), 0);
        for chunk in &chunks[10..] {
            f.add(&shared, chunk, 0);
        }
        assert_eq!(waiting(), PIECE);
        drop(shared);
        assert_eq!(waiting(), 0);
        assert_eq!(used(), 0);
        assert!(f.buffers.spare.lock().is_empty());
    }

    #[tokio::test]
    async fn test_peers_wait_for_a_slow_disk_only() {
        let buffers = buffers();
        let waits = || async {
            tokio::time::timeout(Duration::from_millis(20), buffers.wait_for_disk())
                .await
                .is_err()
        };
        assert!(!waits().await);
        // All of the memory is in segments that wait for data: chunks are written directly.
        buffers.used.store(MAX_BUFFERED, Ordering::Relaxed);
        assert!(!waits().await);
        // One of them is complete: there will be room.
        let mut segment = Segment::new(CHUNK_SIZE, buffers);
        let info = Fixture::new().chunks(0)[0];
        buffers.used.store(0, Ordering::Relaxed);
        segment.chunks[0] = Place::Memory(Chunk::new_in(buffers, info).unwrap().buffer);
        buffers.used.store(MAX_BUFFERED, Ordering::Relaxed);
        segment.wait();
        assert!(waits().await);
        let (_, ()) = tokio::join!(buffers.wait_for_disk(), async { drop(segment) });
        // There is room, but the disk is far behind.
        buffers.used.store(MAX_WAITING, Ordering::Relaxed);
        buffers.waiting.store(MAX_WAITING, Ordering::Relaxed);
        assert!(waits().await);
        buffers.waiting.store(MAX_WAITING - 1, Ordering::Relaxed);
        assert!(!waits().await);
    }
}
