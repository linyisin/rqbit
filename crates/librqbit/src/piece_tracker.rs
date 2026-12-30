// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-17:
//   - test_acquire_follows_file_priorities (test only).
//   - 2026-11-22: AcquireRequest::picking selects queued pieces rarest-first or sequentially
//     (crate::piece_picker); without it the upstream file order is used.
//   - 2026-11-22: release_piece_owned_by() (a peer rejected a request, Fast extension).
//   - 2026-12-28: pieces whose hash is being checked are kept in `hashing`, and into_chunks()
//     requeues them too, so pausing during a hash check doesn't lose the piece (upstream #773).
//   - 2026-12-29: a piece whose hash is being checked is not handed out again.
//   - 2026-12-29: every in-flight piece has a PieceWriter, which also knows the received chunks. A
//     piece that is stolen starts over with a new one.
//   - 2026-12-31: a piece is only stolen if its peer would really take much longer, going by what it
//     has sent of it (is_worth_stealing). Short pauses were enough before: libtorrent peers with an
//     upload limit send twice a second, so fast ones took each other's pieces over and over.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

//! Coordinates piece download state by wrapping ChunkTracker with inflight piece tracking.
//!
//! This module provides the [`PieceTracker`] type which encapsulates the relationship between
//! queued pieces (in ChunkTracker) and in-flight pieces (being downloaded by a peer).
//!
//! The key invariant maintained is: a piece is in exactly one state at any time:
//! - HAVE (completed)
//! - QUEUED (available to download)
//! - IN_FLIGHT (currently being downloaded)
//! - NOT_NEEDED (not selected for download)

use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::{Duration, Instant},
};

use librqbit_core::lengths::ValidPieceIndex;

use crate::{
    chunk_tracker::ChunkTracker,
    file_info::FileInfo,
    piece_writer::SharedPieceWriter,
    type_aliases::{FileInfos, FilePriorities, PeerHandle},
};

/// Tracks a piece currently being downloaded.
#[derive(Debug, Clone)]
pub struct InflightPiece {
    pub peer: PeerHandle,
    pub started: Instant,
    /// qbt-rs: what was received of the piece from this peer.
    pub writer: Arc<SharedPieceWriter>,
}

/// Result of attempting to acquire a piece.
#[derive(Debug)]
pub enum AcquireResult {
    /// A new piece was reserved from the queue.
    Reserved(ValidPieceIndex),
    /// A piece was stolen from a slower peer.
    Stolen {
        piece: ValidPieceIndex,
        from_peer: PeerHandle,
    },
    /// No pieces are available for this peer.
    NoneAvailable,
}

/// Parameters for acquiring a piece.
pub struct AcquireRequest<'a, I, P, S>
where
    I: Iterator<Item = ValidPieceIndex>,
    P: Fn(ValidPieceIndex) -> bool,
    S: Fn(ValidPieceIndex) -> bool,
{
    /// The peer requesting a piece.
    pub peer: PeerHandle,
    /// The peer's average piece download time (for steal calculations).
    pub peer_avg_time: Option<Duration>,
    /// Priority pieces to check first (e.g., for streaming).
    pub priority_pieces: I,
    /// File download priority ordering.
    pub file_priorities: &'a FilePriorities,
    /// File metadata for iterating pieces.
    pub file_infos: &'a FileInfos,
    /// Returns true if the peer has the given piece.
    pub peer_has_piece: P,
    /// Returns true if the piece can be stolen (e.g., not locked for writing).
    pub can_steal: S,
    /// qbt-rs: how to choose among the queued pieces (rarest first / sequential, piece
    /// priorities). `None` keeps the upstream order: file order, first and last piece first.
    pub picking: Option<crate::piece_picker::PickOptions<'a>>,
}

/// qbt-rs: how far the download of an in-flight piece is.
#[derive(Debug, Clone, Copy)]
struct Progress {
    elapsed: Duration,
    /// Chunks.
    received: u32,
    total: u32,
}

impl Progress {
    /// How long the rest will take if it goes on like this.
    fn time_left(&self) -> Duration {
        let left = self.total.saturating_sub(self.received);
        match self.received {
            0 => Duration::MAX,
            n => self.elapsed.mul_f64(f64::from(left) / f64::from(n)),
        }
    }
}

/// qbt-rs: whether to take a piece from a peer that is `threshold` times slower than one that
/// takes `my_avg` for a piece. What was received of it is thrown away.
fn is_worth_stealing(progress: &Progress, my_avg: Duration, threshold: f64) -> bool {
    // Peers with an upload limit send twice a second (libtorrent). If there is something else to
    // download (the higher threshold), there is even more time to wait for a peer.
    let patience = if threshold >= 10.0 { 2000 } else { 500 };
    let much_longer = my_avg.mul_f64(threshold);
    progress.elapsed >= much_longer.max(Duration::from_millis(patience))
        && progress.time_left() >= much_longer
}

/// Coordinates piece download state.
///
/// Wraps a [`ChunkTracker`] with tracking of which pieces are currently being downloaded
/// (in-flight) and by which peer. This ensures that:
///
/// - A piece is only assigned to one peer at a time (unless stolen)
/// - Pieces are properly requeued when a peer dies
/// - State transitions maintain invariants
pub struct PieceTracker {
    chunks: ChunkTracker,
    inflight: HashMap<ValidPieceIndex, InflightPiece>,
    /// qbt-rs: pieces taken out of `inflight` whose hash check hasn't reported yet (upstream
    /// #773). They are neither in-flight, queued nor have, so pausing must requeue them.
    hashing: HashSet<ValidPieceIndex>,
}

impl PieceTracker {
    // === CONSTRUCTION ===

    /// Create a new PieceTracker wrapping the given ChunkTracker.
    pub fn new(chunks: ChunkTracker) -> Self {
        Self {
            chunks,
            inflight: HashMap::new(),
            hashing: HashSet::new(),
        }
    }

    /// Read-only access to the underlying ChunkTracker.
    pub fn chunks(&self) -> &ChunkTracker {
        &self.chunks
    }

    /// Consume the PieceTracker, requeuing any in-flight pieces.
    ///
    /// This is used when pausing a torrent - any pieces that were being downloaded
    /// need to be put back in the queue so they can be re-downloaded on resume.
    pub fn into_chunks(mut self) -> ChunkTracker {
        // Requeue all in-flight pieces so they'll be re-downloaded on resume
        // qbt-rs: so are the pieces whose hash is still being checked; that result arrives after
        // the pause and is dropped (upstream #773).
        for (piece, info) in self.inflight {
            info.writer.abandon();
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        for piece in self.hashing {
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        self.chunks
    }

    // === PIECE ACQUISITION ===

    /// Attempt to acquire a piece for the requesting peer.
    ///
    /// The acquisition strategy is:
    /// 1. Try to steal a piece from a peer that's 10x slower
    /// 2. Try to reserve a piece from the queue (priority pieces first)
    /// 3. Try to steal a piece from a peer that's 3x slower
    ///
    /// If `Stolen` is returned, the caller MUST call `peers.on_steal()` to notify
    /// the old peer and update counters.
    pub fn acquire_piece<I, P, S>(&mut self, mut req: AcquireRequest<I, P, S>) -> AcquireResult
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        // 1. Try steal with 10x threshold (very slow peer)
        if let Some(result) = self.try_steal(&req, 10.0) {
            return result;
        }

        // 2. Try reserve from priority_pieces then queued pieces
        // First check priority pieces that aren't already downloaded or in-flight
        for piece in &mut req.priority_pieces {
            if !self.chunks.is_piece_have(piece)
                && self.is_available(piece)
                && (req.peer_has_piece)(piece)
            {
                return self.reserve_piece(piece, req.peer);
            }
        }

        // qbt-rs: libtorrent-style picking among the queued pieces the peer has.
        if let Some(picking) = &req.picking {
            let candidates = self
                .chunks
                .iter_queued_piece_ids()
                .filter(|p| (req.peer_has_piece)(*p));
            let picked = crate::piece_picker::pick(candidates, picking, |p| self.is_available(p));
            if let Some(piece) = picked {
                return self.reserve_piece(piece, req.peer);
            }
            if let Some(result) = self.try_steal(&req, 3.0) {
                return result;
            }
            return AcquireResult::NoneAvailable;
        }

        // Then check naturally ordered queued pieces
        // Note: iter_queued_pieces only returns pieces in queue_pieces (not in-flight)
        let queued = self
            .chunks
            .iter_queued_pieces(req.file_priorities, req.file_infos)
            .find(|p| self.is_available(*p) && (req.peer_has_piece)(*p));
        if let Some(piece) = queued {
            return self.reserve_piece(piece, req.peer);
        }

        // 3. Try steal with 3x threshold (moderately slow peer)
        if let Some(result) = self.try_steal(&req, 3.0) {
            return result;
        }

        AcquireResult::NoneAvailable
    }

    /// qbt-rs: nobody is downloading the piece, and its hash isn't being checked.
    fn is_available(&self, piece: ValidPieceIndex) -> bool {
        !self.inflight.contains_key(&piece) && !self.hashing.contains(&piece)
    }

    /// Reserve a piece: remove from queue, add to inflight.
    fn reserve_piece(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> AcquireResult {
        self.chunks.reserve_needed_piece(piece);
        self.inflight.insert(
            piece,
            InflightPiece {
                peer,
                started: Instant::now(),
                writer: Default::default(),
            },
        );
        AcquireResult::Reserved(piece)
    }

    /// Try to steal a piece from a slower peer.
    fn try_steal<I, P, S>(
        &mut self,
        req: &AcquireRequest<I, P, S>,
        threshold: f64,
    ) -> Option<AcquireResult>
    where
        I: Iterator<Item = ValidPieceIndex>,
        P: Fn(ValidPieceIndex) -> bool,
        S: Fn(ValidPieceIndex) -> bool,
    {
        let my_avg = req.peer_avg_time?;
        let lengths = *self.chunks.get_lengths();

        // Find the slowest piece from another peer that exceeds threshold
        // and that the stealing peer actually has (can download)
        let (piece, old_peer, _) = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer != req.peer)
            .filter(|(p, _)| (req.peer_has_piece)(**p))
            .map(|(p, info)| {
                let progress = Progress {
                    elapsed: info.started.elapsed(),
                    received: info.writer.received_chunks(),
                    total: lengths.chunks_per_piece(*p),
                };
                (*p, info.peer, progress)
            })
            .filter(|(_, _, progress)| is_worth_stealing(progress, my_avg, threshold))
            .max_by_key(|(_, _, progress)| (progress.time_left(), progress.elapsed))?;

        // Check can_steal (e.g., per_piece_lock)
        if !(req.can_steal)(piece) {
            return None;
        }

        // Update ownership (piece stays in inflight, just changes owner)
        let info = self.inflight.get_mut(&piece)?;
        info.peer = req.peer;
        info.started = Instant::now();
        // qbt-rs: the new peer is asked for the whole piece, and only its data counts: what the
        // old one sent wasn't checked.
        std::mem::take(&mut info.writer).abandon();

        Some(AcquireResult::Stolen {
            piece,
            from_peer: old_peer,
        })
    }

    // === PIECE COMPLETION ===

    /// Remove piece from inflight tracking (e.g., after all chunks received).
    ///
    /// qbt-rs: only if `writer` is the one that has the chunks: the piece may have been given to
    /// another peer meanwhile.
    ///
    /// Returns download duration if piece was in-flight.
    /// Note: Does NOT mark the piece as downloaded - caller should do hash check
    /// and then call `mark_piece_hash_ok` or `mark_piece_hash_failed`.
    pub fn take_inflight(
        &mut self,
        piece: ValidPieceIndex,
        writer: &Arc<SharedPieceWriter>,
    ) -> Option<Duration> {
        if !Arc::ptr_eq(&self.inflight.get(&piece)?.writer, writer) {
            return None;
        }
        let inflight = self.inflight.remove(&piece)?;
        self.hashing.insert(piece);
        Some(inflight.started.elapsed())
    }

    /// Mark piece as downloaded after successful hash verification.
    pub fn mark_piece_hash_ok(&mut self, piece: ValidPieceIndex) {
        self.hashing.remove(&piece);
        self.chunks.mark_piece_downloaded(piece);
    }

    /// Mark piece as failed after hash verification failure - requeues the piece.
    pub fn mark_piece_hash_failed(&mut self, piece: ValidPieceIndex) {
        self.hashing.remove(&piece);
        self.chunks.mark_piece_broken_if_not_have(piece);
    }

    /// qbt-rs: requeues a piece whose chunks were all received, but couldn't be checked.
    pub fn requeue_if_hashing(&mut self, piece: ValidPieceIndex) {
        if self.hashing.contains(&piece) {
            self.mark_piece_hash_failed(piece);
        }
    }

    /// Release all pieces owned by a peer (on peer death).
    ///
    /// Moves all pieces owned by the peer from IN_FLIGHT back to QUEUED.
    /// Returns the number of pieces released.
    pub fn release_pieces_owned_by(&mut self, peer: PeerHandle) -> usize {
        // Collect pieces to release (can't modify while iterating)
        let pieces_to_release: Vec<_> = self
            .inflight
            .iter()
            .filter(|(_, info)| info.peer == peer)
            .map(|(p, _)| *p)
            .collect();

        let count = pieces_to_release.len();
        for piece in pieces_to_release {
            if let Some(info) = self.inflight.remove(&piece) {
                info.writer.abandon();
            }
            self.chunks.mark_piece_broken_if_not_have(piece);
        }
        count
    }

    /// qbt-rs: gives one piece back to the queue if `peer` is downloading it.
    pub fn release_piece_owned_by(&mut self, piece: ValidPieceIndex, peer: PeerHandle) -> bool {
        if self.inflight.get(&piece).is_none_or(|i| i.peer != peer) {
            return false;
        }
        if let Some(info) = self.inflight.remove(&piece) {
            info.writer.abandon();
        }
        self.chunks.mark_piece_broken_if_not_have(piece);
        true
    }

    // === QUERIES ===

    /// Get the inflight info for a piece, if it's currently being downloaded.
    pub fn get_inflight(&self, piece: ValidPieceIndex) -> Option<&InflightPiece> {
        self.inflight.get(&piece)
    }

    /// Check if a piece is currently in-flight.
    #[allow(dead_code)]
    pub fn is_inflight(&self, piece: ValidPieceIndex) -> bool {
        self.inflight.contains_key(&piece)
    }

    /// Get the number of pieces currently in-flight.
    #[allow(dead_code)]
    pub fn inflight_count(&self) -> usize {
        self.inflight.len()
    }

    // === PASS-THROUGH METHODS ===

    /// Update which files are selected for download.
    pub fn update_only_files(
        &mut self,
        file_infos: &FileInfos,
        new_only_files: &HashSet<usize>,
    ) -> anyhow::Result<crate::chunk_tracker::HaveNeededSelected> {
        self.chunks.update_only_files(file_infos, new_only_files)
    }

    /// Update per-file have bytes when a piece completes. Returns remaining bytes for the file.
    pub fn update_file_have_on_piece_completed(
        &mut self,
        piece_id: ValidPieceIndex,
        file_id: usize,
        file_info: &FileInfo,
    ) -> u64 {
        self.chunks
            .update_file_have_on_piece_completed(piece_id, file_id, file_info)
    }

    /// Flush the have pieces bitfield to disk.
    pub fn flush_have_pieces(&mut self, flush_async: bool) -> anyhow::Result<()> {
        self.chunks.get_have_pieces_mut().flush(flush_async)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{bitv::BitV as BitVTrait, type_aliases::BF};
    use librqbit_core::lengths::Lengths;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    fn take_inflight(tracker: &mut PieceTracker, piece: ValidPieceIndex) -> Option<Duration> {
        let writer = tracker.get_inflight(piece)?.writer.clone();
        tracker.take_inflight(piece, &writer)
    }

    fn peer(id: u8) -> PeerHandle {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, id)), 6881)
    }

    /// Create a simple ChunkTracker for testing.
    /// Creates a torrent with the specified number of pieces, all selected.
    fn make_test_chunk_tracker(num_pieces: u32) -> ChunkTracker {
        // Create a simple single-file torrent
        let piece_length = 16384u32; // 16KB pieces
        let total_length = piece_length as u64 * num_pieces as u64;

        let lengths = Lengths::new(total_length, piece_length).unwrap();

        let bf_len = lengths.piece_bitfield_bytes();

        // No pieces downloaded yet (empty have)
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());

        // All pieces selected
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..num_pieces as usize {
            selected.set(i, true);
        }

        // Single file spanning all pieces
        let file_infos = vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: total_length,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }];

        ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap()
    }

    fn make_test_file_infos(num_pieces: u32) -> FileInfos {
        let piece_length = 16384u64;
        vec![crate::file_info::FileInfo {
            relative_filename: "test.dat".into(),
            offset_in_torrent: 0,
            len: piece_length * num_pieces as u64,
            piece_range: 0..num_pieces,
            attrs: Default::default(),
        }]
    }

    fn make_default_file_priorities(file_infos: &FileInfos) -> FilePriorities {
        (0..file_infos.len()).collect()
    }

    // qbt-rs: pieces are handed out file by file in the configured priority order.
    #[test]
    fn test_acquire_follows_file_priorities() {
        let piece_length = 16384u32;
        let lengths = Lengths::new(piece_length as u64 * 6, piece_length).unwrap();
        let bf_len = lengths.piece_bitfield_bytes();
        let have = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        let mut selected = BF::from_boxed_slice(vec![0u8; bf_len].into_boxed_slice());
        for i in 0..6 {
            selected.set(i, true);
        }
        // Three files, two pieces each: a.dat = 0..2, b.dat = 2..4, c.dat = 4..6.
        let file_infos: FileInfos = ["a.dat", "b.dat", "c.dat"]
            .iter()
            .zip(0u32..)
            .map(|(name, i)| crate::file_info::FileInfo {
                relative_filename: (*name).into(),
                offset_in_torrent: u64::from(piece_length) * 2 * u64::from(i),
                len: u64::from(piece_length) * 2,
                piece_range: i * 2..i * 2 + 2,
                attrs: Default::default(),
            })
            .collect();
        let chunks = ChunkTracker::new(have.into_dyn(), selected, lengths, &file_infos).unwrap();
        let mut tracker = PieceTracker::new(chunks);
        // a = normal, b = maximum, c = high -> b first, then c, then a.
        let file_priorities = crate::file_info::file_download_order(&file_infos, Some(&[1, 7, 6]));

        let mut got = Vec::new();
        for _ in 0..6 {
            match tracker.acquire_piece(AcquireRequest {
                peer: peer(1),
                peer_avg_time: None,
                priority_pieces: std::iter::empty(),
                picking: None,
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| false,
            }) {
                AcquireResult::Reserved(piece) => got.push(piece.get()),
                other => panic!("expected Reserved, got {other:?}"),
            }
        }
        assert_eq!(got, vec![2, 3, 4, 5, 0, 1]);
    }

    // qbt-rs: a piece whose hash is being checked isn't downloaded a second time.
    #[test]
    fn test_piece_being_hashed_is_not_handed_out() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(1));
        let file_infos = make_test_file_infos(1);
        let file_priorities = make_default_file_priorities(&file_infos);
        let only = tracker.chunks().get_lengths().validate_piece_index(0);
        let acquire = |tracker: &mut PieceTracker| {
            tracker.acquire_piece(AcquireRequest {
                peer: peer(1),
                peer_avg_time: None,
                // A stream reads it.
                priority_pieces: only.into_iter(),
                picking: None,
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| false,
            })
        };
        assert!(matches!(acquire(&mut tracker), AcquireResult::Reserved(_)));
        take_inflight(&mut tracker, only.unwrap());
        assert!(matches!(
            acquire(&mut tracker),
            AcquireResult::NoneAvailable
        ));
        tracker.mark_piece_hash_failed(only.unwrap());
        assert!(matches!(acquire(&mut tracker), AcquireResult::Reserved(_)));
    }

    // qbt-rs: a file deselected while a peer downloads it isn't queued when that peer leaves.
    #[test]
    fn test_deselected_inflight_piece_is_not_requeued() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(1));
        let file_infos = make_test_file_infos(1);
        let only = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();
        tracker.reserve_piece(only, peer(1));
        tracker
            .update_only_files(&file_infos, &HashSet::new())
            .unwrap();
        assert_eq!(tracker.release_pieces_owned_by(peer(1)), 1);
        assert_eq!(tracker.chunks().iter_queued_piece_ids().count(), 0);
        // Selected again: queued.
        tracker
            .update_only_files(&file_infos, &HashSet::from([0]))
            .unwrap();
        assert_eq!(tracker.chunks().iter_queued_piece_ids().count(), 1);
    }

    #[test]
    fn test_new_piece_tracker() {
        let chunks = make_test_chunk_tracker(10);
        let tracker = PieceTracker::new(chunks);
        assert_eq!(tracker.inflight_count(), 0);
    }

    #[test]
    fn test_reserve_piece_from_queue() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true, // Peer has all pieces
            can_steal: |_| true,
        });

        // Should reserve piece 0 (first in queue)
        match result {
            AcquireResult::Reserved(piece) => {
                assert_eq!(piece.get(), 0);
                assert!(tracker.is_inflight(piece));
                assert_eq!(tracker.inflight_count(), 1);
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_reserve_filters_by_peer_has_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer only has piece 2 and later
        // Note: iter_queued_pieces iterates in order: first, last, middle
        // So for 0..5: 0, 4, 1, 2, 3
        // With filter >= 2, we get 4 first (skips 0, takes 4)
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() >= 2,
            can_steal: |_| true,
        });

        match result {
            AcquireResult::Reserved(piece) => {
                // Got piece 4 (first one peer has in iteration order)
                assert!(piece.get() >= 2, "Should have gotten a piece >= 2");
            }
            _ => panic!("Expected Reserved, got {:?}", result),
        }
    }

    #[test]
    fn test_complete_piece() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve a piece first
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Complete the piece (take_inflight + hash check + mark_piece_hash_ok)
        let duration = take_inflight(&mut tracker, piece);
        assert!(duration.is_some());
        assert!(!tracker.is_inflight(piece));
        // Simulate successful hash check
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.chunks().is_piece_have(piece));
    }

    #[test]
    fn test_fail_piece_requeues() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        let piece = match result {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert!(tracker.is_inflight(piece));

        // Fail the piece (take_inflight + hash check fails + mark_piece_hash_failed)
        let duration = take_inflight(&mut tracker, piece);
        assert!(duration.is_some());
        // Simulate failed hash check
        tracker.mark_piece_hash_failed(piece);

        // Should no longer be in-flight
        assert!(!tracker.is_inflight(piece));
        // Should not be in have
        assert!(!tracker.chunks().is_piece_have(piece));
        // Should be back in queue - verify by trying to reserve it again
        let result2 = tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p == piece, // Only has the failed piece
            can_steal: |_| true,
        });

        match result2 {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            _ => panic!("Expected piece to be re-reservable after fail"),
        }
    }

    #[test]
    fn test_release_pieces_owned_by_peer() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves first two pieces (order: 0, 4, 1, 2, 3)
        // So peer A gets pieces 0 and 4
        let piece_a1 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };
        let piece_a2 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        // Peer B reserves next piece
        let piece_b = match tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => p,
            _ => panic!("Expected Reserved"),
        };

        assert_eq!(tracker.inflight_count(), 3);
        assert!(tracker.is_inflight(piece_a1));
        assert!(tracker.is_inflight(piece_a2));
        assert!(tracker.is_inflight(piece_b));

        // Peer A dies
        let released = tracker.release_pieces_owned_by(peer_a);
        assert_eq!(released, 2);
        assert_eq!(tracker.inflight_count(), 1); // Only peer B's piece remains

        // Verify peer B's piece is still in-flight
        assert!(tracker.is_inflight(piece_b));
        // Verify peer A's pieces are no longer in-flight
        assert!(!tracker.is_inflight(piece_a1));
        assert!(!tracker.is_inflight(piece_a2));
    }

    #[test]
    fn test_into_chunks_requeues_inflight() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Reserve pieces 0 and 1
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });
        tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        assert_eq!(tracker.inflight_count(), 2);

        // Convert back to chunks (simulates pause)
        let chunks = tracker.into_chunks();

        // Create a new tracker and verify pieces are back in queue
        let mut new_tracker = PieceTracker::new(chunks);
        let result = new_tracker.acquire_piece(AcquireRequest {
            peer: peer(2),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        });

        // Should get piece 0 again (was requeued)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 0),
            _ => panic!("Expected to reserve piece 0 after into_chunks"),
        }
    }

    /// qbt-rs (upstream #773): a piece paused between its last chunk and its hash result is
    /// queued again, not lost.
    #[test]
    fn test_into_chunks_requeues_piece_being_hashed() {
        let mut tracker = PieceTracker::new(make_test_chunk_tracker(3));
        let file_infos = make_test_file_infos(3);
        let file_priorities = make_default_file_priorities(&file_infos);
        let acquire = |tracker: &mut PieceTracker, p: u8| {
            tracker.acquire_piece(AcquireRequest {
                peer: peer(p),
                peer_avg_time: None,
                priority_pieces: std::iter::empty(),
                picking: None,
                file_priorities: &file_priorities,
                file_infos: &file_infos,
                peer_has_piece: |_| true,
                can_steal: |_| true,
            })
        };
        let piece = match acquire(&mut tracker, 1) {
            AcquireResult::Reserved(p) => p,
            r => panic!("expected a reserved piece, got {r:?}"),
        };
        assert!(take_inflight(&mut tracker, piece).is_some());

        // Paused while the hash is being checked; that result is dropped.
        let mut tracker = PieceTracker::new(tracker.into_chunks());
        assert!(tracker.chunks().iter_queued_piece_ids().any(|p| p == piece));
        match acquire(&mut tracker, 2) {
            AcquireResult::Reserved(p) => assert_eq!(p, piece),
            r => panic!("expected piece {piece} again, got {r:?}"),
        }

        // A hash result that does arrive takes the piece out of `hashing`.
        assert!(take_inflight(&mut tracker, piece).is_some());
        tracker.mark_piece_hash_ok(piece);
        assert!(tracker.hashing.is_empty());
        let chunks = tracker.into_chunks();
        assert!(chunks.is_piece_have(piece));
        assert!(!chunks.iter_queued_piece_ids().any(|p| p == piece));
    }

    #[test]
    fn test_priority_pieces_checked_first() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Priority pieces: piece 3, then piece 2
        let piece3 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(3)
            .unwrap();
        let piece2 = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(2)
            .unwrap();
        let priority = vec![piece3, piece2];

        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: priority.into_iter(),
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
            picking: None,
        });

        // Should get piece 3 (first priority piece)
        match result {
            AcquireResult::Reserved(p) => assert_eq!(p.get(), 3),
            _ => panic!("Expected Reserved(3), got {:?}", result),
        }
    }

    #[test]
    fn test_none_available_when_no_pieces() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        // Peer has no pieces
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer(1),
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| false, // Peer has nothing
            can_steal: |_| true,
        });

        match result {
            AcquireResult::NoneAvailable => {}
            _ => panic!("Expected NoneAvailable, got {:?}", result),
        }
    }

    #[test]
    fn test_take_inflight_nonexistent_piece_returns_none() {
        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);
        let piece = tracker
            .chunks()
            .get_lengths()
            .validate_piece_index(0)
            .unwrap();

        // Try to take a piece that's not in-flight
        let result = take_inflight(&mut tracker, piece);
        assert!(result.is_none());
    }

    #[test]
    fn test_is_worth_stealing() {
        let worth = |elapsed_ms, received, my_avg_ms, threshold| {
            let progress = Progress {
                elapsed: Duration::from_millis(elapsed_ms),
                received,
                total: 64,
            };
            is_worth_stealing(&progress, Duration::from_millis(my_avg_ms), threshold)
        };
        // Nothing arrives.
        assert!(worth(60_000, 0, 1000, 10.0));
        assert!(!worth(9_000, 0, 1000, 10.0));
        assert!(worth(9_000, 0, 1000, 3.0));
        // Slowly, but steadily: 64 s for the piece.
        assert!(worth(20_000, 20, 1000, 10.0));
        assert!(!worth(20_000, 20, 5000, 10.0), "not that much slower");
        assert!(!worth(60_000, 60, 1000, 10.0), "almost there");
        // Fast peers that pause between batches.
        assert!(!worth(499, 0, 2, 3.0));
        assert!(!worth(1999, 0, 2, 10.0));
        assert!(!worth(3000, 64, 2, 10.0));
    }

    #[test]
    fn test_steal_only_pieces_peer_has() {
        // This test verifies the fix for a bug where try_steal didn't check
        // if the stealing peer actually has the piece in their bitfield.
        // Without this check, a peer could "steal" a piece they can't download,
        // leaving it stuck in inflight forever.

        let chunks = make_test_chunk_tracker(5);
        let mut tracker = PieceTracker::new(chunks);

        let file_infos = make_test_file_infos(5);
        let file_priorities = make_default_file_priorities(&file_infos);

        let peer_a = peer(1);
        let peer_b = peer(2);

        // Peer A reserves pieces 0 and 4 (first two in iteration order)
        let piece_0 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 0);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        let piece_4 = match tracker.acquire_piece(AcquireRequest {
            peer: peer_a,
            peer_avg_time: None,
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |_| true,
            can_steal: |_| true,
        }) {
            AcquireResult::Reserved(p) => {
                assert_eq!(p.get(), 4);
                p
            }
            _ => panic!("Expected Reserved"),
        };

        // Let time pass so pieces become stealable
        for info in tracker.inflight.values_mut() {
            info.started -= Duration::from_secs(1);
        }

        // Peer B tries to acquire with:
        // - Very short avg_time (1ms), so 1 s is more than 3x of that, and than our patience
        // - peer_has_piece returns true ONLY for piece 4, NOT piece 0
        let result = tracker.acquire_piece(AcquireRequest {
            peer: peer_b,
            peer_avg_time: Some(Duration::from_millis(1)),
            priority_pieces: std::iter::empty(),
            picking: None,
            file_priorities: &file_priorities,
            file_infos: &file_infos,
            peer_has_piece: |p| p.get() == 4, // Peer B only has piece 4
            can_steal: |_| true,
        });

        // Should steal piece 4 (which peer B has), NOT piece 0 (which peer B doesn't have)
        match result {
            AcquireResult::Stolen { piece, from_peer } => {
                assert_eq!(piece, piece_4, "Should steal piece 4 (the one peer B has)");
                assert_eq!(from_peer, peer_a);
                // Verify piece 0 is still owned by peer A (wasn't stolen)
                assert_eq!(tracker.get_inflight(piece_0).unwrap().peer, peer_a);
            }
            _ => panic!("Expected Stolen, got {:?}", result),
        }
    }
}
