// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29.
// Licensed under Apache-2.0 like the rest of rqbit.

//! Turns the 16 KiB chunks of one piece into few, large writes, and hashes them on the way.
//!
//! Every in-flight piece has a [`PieceWriter`]. Chunks normally arrive in order: they are hashed
//! right away and collected in memory, and written once [`MAX_RUN`] bytes are there or the piece
//! is complete. So a piece isn't read back from the disk to check it, there is one write instead
//! of 64 per MiB, and what is still in memory of a piece that fails the check is never written.
//!
//! Chunks that arrive out of order are written directly, and the part of the piece behind the
//! first gap is read back when the piece is complete.
//!
//! What is in memory is lost when the process dies, but so is any unfinished piece: only complete
//! pieces are recorded.

use std::sync::atomic::{AtomicUsize, Ordering};

use librqbit_core::lengths::{ChunkInfo, ValidPieceIndex};

use crate::file_ops::{FileOps, PieceHasher};

/// The most that is collected for one piece before it is written.
const MAX_RUN: usize = 1024 * 1024;

/// The most that all pieces of the process may have in memory. Without room, chunks are written
/// directly (and still hashed as they arrive).
const MAX_BUFFERED: usize = 32 * 1024 * 1024;

static BUFFERED: AtomicUsize = AtomicUsize::new(0);

#[derive(Default)]
pub struct PieceWriter {
    /// Has seen the first `hashed` bytes of the piece. `None` before the first chunk.
    hasher: Option<PieceHasher>,
    hashed: u32,
    /// Bytes that aren't written yet. They end at `hashed`.
    run: Vec<u8>,
}

impl std::fmt::Debug for PieceWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PieceWriter")
            .field("hashed", &self.hashed)
            .field("unwritten", &self.run.len())
            .finish()
    }
}

impl Drop for PieceWriter {
    fn drop(&mut self) {
        self.clear_run();
    }
}

impl PieceWriter {
    /// Whether the chunk completes a write, or the piece, if the chunks arrive in order.
    pub(crate) fn will_write_after(piece_length: u32, chunk: &ChunkInfo) -> bool {
        let end = chunk.offset + chunk.size;
        end == piece_length || (end as usize).is_multiple_of(MAX_RUN)
    }

    /// Takes a received chunk if that needs no disk access, and returns whether it did. The data
    /// is in two parts because it comes from a ring buffer.
    pub(crate) fn add_in_memory(
        &mut self,
        ops: &FileOps<'_>,
        chunk: &ChunkInfo,
        data: [&[u8]; 2],
    ) -> bool {
        let len = data[0].len() + data[1].len();
        if chunk.offset != self.hashed || self.run.len() + len >= MAX_RUN || !reserve(len) {
            return false;
        }
        self.append(ops, chunk, data);
        true
    }

    /// Hashes and keeps the chunk that follows `hashed`. The room for it is reserved.
    fn append(&mut self, ops: &FileOps<'_>, chunk: &ChunkInfo, data: [&[u8]; 2]) {
        self.hash(ops, chunk, data);
        if self.run.capacity() == 0 {
            let piece_length = ops.piece_length(chunk.piece_index) as usize;
            self.run.reserve_exact(piece_length.min(MAX_RUN));
        }
        self.run.extend_from_slice(data[0]);
        self.run.extend_from_slice(data[1]);
    }

    fn hash(&mut self, ops: &FileOps<'_>, chunk: &ChunkInfo, data: [&[u8]; 2]) {
        let hasher = self.hasher.get_or_insert_with(|| ops.piece_hasher());
        ops.hash_received(hasher, chunk.piece_index, chunk.offset, data);
        self.hashed += chunk.size;
    }

    /// Takes a received chunk.
    pub(crate) fn add(
        &mut self,
        ops: &FileOps<'_>,
        chunk: &ChunkInfo,
        data: [&[u8]; 2],
    ) -> anyhow::Result<()> {
        if chunk.offset < self.hashed {
            // Sent again: the piece was taken over from a slower peer, whose data may be bad.
            self.write_run(ops, chunk.piece_index)?;
            self.hasher = None;
            self.hashed = 0;
        }
        if chunk.offset != self.hashed {
            return ops.write(chunk.piece_index, chunk.offset, data);
        }

        if !reserve(data[0].len() + data[1].len()) {
            self.write_run(ops, chunk.piece_index)?;
            self.hash(ops, chunk, data);
            return ops.write(chunk.piece_index, chunk.offset, data);
        }
        self.append(ops, chunk, data);
        if self.run.len() >= MAX_RUN {
            self.write_run(ops, chunk.piece_index)?;
        }
        Ok(())
    }

    /// Checks the piece once all of its chunks were added. If it's good, all of it has been
    /// written when this returns.
    pub(crate) fn finish(
        &mut self,
        ops: &FileOps<'_>,
        piece: ValidPieceIndex,
    ) -> anyhow::Result<bool> {
        let mut hasher = self.hasher.take().unwrap_or_else(|| ops.piece_hasher());
        ops.hash_written(&mut hasher, piece, self.hashed)?;
        let ok = ops.piece_hash_matches(piece, hasher)?;
        if ok {
            self.write_run(ops, piece)?;
        } else {
            self.clear_run();
        }
        Ok(ok)
    }

    fn write_run(&mut self, ops: &FileOps<'_>, piece: ValidPieceIndex) -> anyhow::Result<()> {
        if self.run.is_empty() {
            return Ok(());
        }
        #[allow(clippy::cast_possible_truncation)]
        let start = self.hashed - self.run.len() as u32;
        let result = ops.write(piece, start, [&self.run, &[]]);
        self.clear_run();
        result
    }

    fn clear_run(&mut self) {
        BUFFERED.fetch_sub(self.run.len(), Ordering::Relaxed);
        // Not clear(): that keeps the memory, which then nobody counts.
        self.run = Vec::new();
    }
}

fn reserve(len: usize) -> bool {
    BUFFERED
        .try_update(Ordering::Relaxed, Ordering::Relaxed, |used| {
            Some(used + len).filter(|total| *total <= MAX_BUFFERED)
        })
        .is_ok()
}

#[cfg(test)]
#[allow(clippy::cast_possible_truncation)]
mod tests {
    use std::path::Path;

    use buffers::ByteBufOwned;
    use librqbit_core::torrent_metainfo::{
        TorrentMetaV1File, TorrentMetaV1Info, ValidatedTorrentMetaV1Info,
    };
    use parking_lot::{Mutex, MutexGuard};
    use sha1w::{ISha1, Sha1};

    use super::*;
    use crate::{
        ManagedTorrentShared, TorrentMetadata, file_info::FileInfo, storage::TorrentStorage,
        type_aliases::FileInfos,
    };

    const PIECE: usize = 2 * MAX_RUN;
    const A: usize = PIECE + MAX_RUN + 5000;
    const PADDING: usize = 2 * PIECE - A;
    const B: usize = 100_000;

    /// `BUFFERED` is shared by the whole process.
    static ONE_AT_A_TIME: Mutex<()> = Mutex::new(());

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
            bufs: [std::io::IoSlice<'_>; 2],
        ) -> anyhow::Result<usize> {
            self.pwrite_all(id, offset, &[&*bufs[0], &*bufs[1]].concat())?;
            Ok(bufs[0].len() + bufs[1].len())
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
        _alone: MutexGuard<'static, ()>,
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
                _alone: ONE_AT_A_TIME.lock(),
            }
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

        /// Adds a chunk like write_to_disk() does; `damage` is XORed into its data.
        fn add(&self, writer: &mut PieceWriter, chunk: &ChunkInfo, damage: u8) {
            let start = self.info.lengths().chunk_absolute_offset(chunk) as usize;
            let data: Vec<u8> = self.data[start..][..chunk.size as usize]
                .iter()
                .map(|b| b ^ damage)
                .collect();
            let (first, second) = data.split_at(data.len() / 3);
            if !writer.add_in_memory(&self.ops(), chunk, [first, second]) {
                writer.add(&self.ops(), chunk, [first, second]).unwrap();
            }
        }

        fn finish(&self, mut writer: PieceWriter, piece: u32) -> bool {
            writer.finish(&self.ops(), self.piece(piece)).unwrap()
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

    #[test]
    fn test_in_order_pieces_need_few_writes_and_no_reads() {
        let f = Fixture::new();
        // Two runs; one run and the 5000 bytes before the padding; one small piece.
        for (piece, writes) in [(0, 2), (1, 2), (2, 1)] {
            let mut writer = PieceWriter::default();
            for chunk in f.chunks(piece) {
                f.add(&mut writer, &chunk, 0);
            }
            assert!(f.finish(writer, piece));
            assert_eq!(f.accesses(), (writes, 0), "piece {piece}");
            f.assert_written(piece);
        }
    }

    #[test]
    fn test_writes_happen_where_they_are_expected() {
        let f = Fixture::new();
        for piece in [0, 2] {
            let mut writer = PieceWriter::default();
            let piece_length = f.info.lengths().piece_length(f.piece(piece));
            for chunk in f.chunks(piece) {
                let data = vec![0; chunk.size as usize];
                let in_memory = writer.add_in_memory(&f.ops(), &chunk, [&data, &[]]);
                if !PieceWriter::will_write_after(piece_length, &chunk) {
                    assert!(in_memory, "{chunk:?}");
                } else if !in_memory {
                    writer.add(&f.ops(), &chunk, [&data, &[]]).unwrap();
                }
            }
        }
    }

    #[test]
    fn test_chunks_out_of_order() {
        let f = Fixture::new();
        for piece in 0..3 {
            let mut chunks = f.chunks(piece);
            chunks.swap(1, 3);
            let mut reversed = f.chunks(piece);
            reversed.reverse();
            for order in [chunks, reversed] {
                let mut writer = PieceWriter::default();
                for chunk in &order {
                    f.add(&mut writer, chunk, 0);
                }
                assert!(f.finish(writer, piece));
                f.assert_written(piece);
            }
        }
    }

    #[test]
    fn test_padding_that_is_not_zero_is_ignored() {
        let f = Fixture::new();
        let mut writer = PieceWriter::default();
        for chunk in f.chunks(1) {
            let start = f.info.lengths().chunk_absolute_offset(&chunk) as usize;
            f.add(&mut writer, &chunk, u8::from(start >= A));
        }
        assert!(f.finish(writer, 1));
        f.assert_written(1);
    }

    #[test]
    fn test_bad_data_in_memory_is_not_written() {
        let f = Fixture::new();
        let mut writer = PieceWriter::default();
        for chunk in f.chunks(2) {
            f.add(&mut writer, &chunk, 1);
        }
        assert!(!f.finish(writer, 2));
        assert_eq!(f.accesses(), (0, 0));
    }

    // The piece was taken over from a peer that had sent bad data: the new peer sends all of it
    // again, and the piece is complete as soon as the chunks nobody sent before are there.
    #[test]
    fn test_a_piece_taken_over_from_another_peer() {
        let f = Fixture::new();
        let chunks = f.chunks(0);
        for sent_before in [1, 10, 64, 100] {
            let mut writer = PieceWriter::default();
            for chunk in &chunks[..sent_before] {
                f.add(&mut writer, chunk, 1);
            }
            for chunk in &chunks {
                f.add(&mut writer, chunk, 0);
            }
            assert!(f.finish(writer, 0), "{sent_before} chunks sent before");
            f.assert_written(0);

            // Good data from both, but the new peer starts with what is missing.
            let mut writer = PieceWriter::default();
            for chunk in &chunks[..sent_before] {
                f.add(&mut writer, chunk, 0);
            }
            f.add(&mut writer, &chunks[0], 0);
            for chunk in &chunks[sent_before..] {
                f.add(&mut writer, chunk, 0);
            }
            assert!(f.finish(writer, 0), "{sent_before} chunks sent before");
            f.assert_written(0);
        }
    }

    #[test]
    fn test_without_room_in_memory_chunks_are_written_directly() {
        let f = Fixture::new();
        let chunks = f.chunks(0);
        let mut writer = PieceWriter::default();
        for chunk in &chunks[..10] {
            f.add(&mut writer, chunk, 0);
        }
        BUFFERED.fetch_add(MAX_BUFFERED, Ordering::Relaxed);
        for chunk in &chunks[10..] {
            f.add(&mut writer, chunk, 0);
        }
        BUFFERED.fetch_sub(MAX_BUFFERED, Ordering::Relaxed);
        assert!(f.finish(writer, 0));
        // The ten chunks at once, the others one by one, and still nothing is read back.
        assert_eq!(f.accesses(), (1 + chunks.len() - 10, 0));
        f.assert_written(0);
    }

    #[test]
    fn test_an_abandoned_piece_gives_its_memory_back() {
        let f = Fixture::new();
        let mut writer = PieceWriter::default();
        let chunks = f.chunks(0);
        for chunk in &chunks[..10] {
            f.add(&mut writer, chunk, 0);
        }
        assert_eq!(writer.run.len(), 10 * chunks[0].size as usize);
        let before = BUFFERED.load(Ordering::Relaxed);
        assert!(before >= writer.run.len());
        writer.clear_run();
        assert_eq!(writer.run.capacity(), 0);
        drop(writer);
        assert_eq!(f.accesses(), (0, 0));
    }
}
