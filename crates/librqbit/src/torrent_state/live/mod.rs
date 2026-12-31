// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-17:
//   - file download order comes from file_info::file_download_order() and can be changed while
//     live (set_file_priorities), instead of being fixed to "sorted by filename".
//   - 2026-11-20: HTTP web seeds (BEP 19, see the `web_seed` submodule); write_to_disk moved to
//     module level so web seeds can share it.
//   - 2026-11-21: answers BitTorrent v2 hash requests (BEP 52, on_hash_request), and accepts
//     the shorter requests v2 peers send for the end of a file (on_download_request).
//   - 2026-11-22: uses the per-torrent limiter kept in ManagedTorrentShared, so limits can be
//     changed while live and survive pause/resume.
//   - 2026-11-22: records per-connection flags (interest, choke, direction, encryption) and peer
//     sources (PEX here; tracker/DHT/LSD in Session::make_peer_rx) for qBittorrent's peer flags.
//   - 2026-11-22: counts the "yourip" of extended handshakes (Session::external_ip).
//   - 2026-11-22: incoming peers are answered with the info hash they used (hybrid v2 hash).
//   - 2026-11-22: v2-only torrents: requests stop at the end of each file's data (BEP 52 peers
//     never send padding; libtorrent's piece_size_for_req), padding-only blocks are filled in
//     locally, and the shorter answers are accepted (on_received_piece).
//   - 2026-11-22: download limits (per torrent and global) are taken when a block arrives, not
//     when it is requested, so they take effect right away on busy swarms.
//   - 2026-11-22: piece availability (peers.availability) and libtorrent-style piece picking:
//     rarest first by default, optional sequential download and first/last piece priority
//     (set_piece_picking, crate::piece_picker).
//   - 2026-11-22: choking (crate::choker): peers start choked, are unchoked by the session's
//     choker or right away when a slot is free; requests from choked peers are ignored.
//   - 2026-11-22: the Fast extension (BEP 6, crate::fast_extension): have all / have none,
//     reject request (sent to choked or invalid requests, and for queued requests once a peer is
//     choked; received ones give the piece back), allowed fast in both directions; suggest piece
//     is accepted and ignored.
//   - 2026-11-22: peer exchange can be turned off for the session (SessionOptions::disable_pex).
//   - 2026-11-22: connection limits per torrent and for the session that can change while running
//     (crate::connection_limit, Session::set_connection_limits).
//   - 2026-11-22: disconnect_peers (a new IP filter, Session::set_ip_filter).
//   - 2026-11-27: peer exchange can also be turned off for one torrent (PeerSources).
//   - 2026-11-27: wasted bytes (redundant blocks, failed pieces) count in the session's
//     wasted_bytes (libtorrent's recv_redundant_bytes + recv_failed_bytes).
//   - 2026-11-26: blocked outgoing peers and disconnected ones are reported to the session
//     (Session::take_blocked_peers).
//   - 2026-11-24: the session's rate limits can skip uTP and local network peers
//     (Session::set_rate_limit_scope, libtorrent's peer classes); torrent limits still apply.
//   - 2026-11-22: super seeding (BEP 16, libtorrent's non-strict mode): set_super_seeding; peers
//     that connect while we super seed see no pieces, then two at a time (rarest first); "not
//     interested" is now recorded; "have" is sent to peers that have the piece too (libtorrent's
//     send_redundant_have); a peer's requester wakes up when the peer announces a piece.
//   - 2026-12-25: a file that completes is renamed as DiskOptions says (drops the ".!qB"
//     extension).
//   - 2026-12-28: pause() flushes the have bitfield (.bitv), so pieces verified since the last
//     periodic flush survive Session::stop (upstream #735); flush_bitv().
//   - 2026-12-28: a choke from a peer without the Fast extension rejects our requests (upstream
//     #797, libtorrent's bt_peer_connection::on_choke).
//   - 2026-12-29: review: files after an empty file get their progress and final name; an error
//     reading a piece back for its hash check stops the torrent instead of losing the piece;
//     PEX keeps local addresses from remote peers, runs once per connection, and "dropped"
//     peers aren't connected to; "cancel" is honoured and a peer's queued requests are bounded
//     (PeerExtensions::queued_uploads); peers known under another address are reconnected; a
//     changed file selection wakes idle peers at once.
//   - 2026-12-29: the speed estimators get one snapshot a second, not ten.
//   - 2026-12-29: less disk work: received data goes through a PieceWriter; what a peer is
//     downloading from us is loaded in larger parts (UPLOAD_READ_AHEAD).
//   - 2026-12-29: being unchoked wakes the requester (more_pieces_notify, was on_bitfield_notify).
//     After the allowed fast pieces it slept for up to 5 s.
//   - 2026-12-29: faster and with less CPU: pieces are hashed and written by other threads while
//     their peer goes on sending (receive_chunk, work_on_piece, were write_to_disk); the request
//     window follows the peer's speed (RequestWindow); without an upload limit, blocks go
//     straight to the peer's writer; chunks are received into the memory they are kept in
//     (chunk_to_receive).
//   - 2026-12-29: with an upload limit, the peers take turns (FairQueue); a silent peer is
//     disconnected after 120 s, not 10.
//   - 2026-12-31: the session samples the speeds (sample_speed) instead of a task per torrent;
//     the peer adder and the upload scheduler start when they are first needed.
//   - 2026-12-31: disk jobs of downloads are counted (DiskStats).
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

// The main logic of rqbit is here - connecting to peers, reading and writing messages
// to them, tracking peer state etc.
//
// ## Architecture
// There are many tasks cooperating to download the torrent. Tasks communicate both with message passing
// and shared memory.
//
// ### Shared locked state
// Shared state is access by almost all actors through RwLocks.
//
// There's one source of truth (TorrentStateLocked) for which chunks we have, need, and what peers are we waiting them from.
//
// Peer states that are important to the outsiders (tasks other than manage_peer) are in a sharded hash-map (DashMap)
//
// ### Tasks (actors)
// Peer adder task:
// - spawns new peers as they become known. It pulls them from a queue. The queue is filled in by DHT and torrent trackers.
//   Also gets updated when peers are reconnecting after errors.
//
// Each peer has one main task "manage_peer". It's composed of 2 futures running as one task through tokio::select:
// - "manage_peer" - this talks to the peer over network and calls callbacks on PeerHandler. The callbacks are not async,
//   and are supposed to finish quickly (apart from writing to disk, which is accounted for as "spawn_blocking").
// - "peer_chunk_requester" - this continuously sends requests for chunks to the peer.
//   it may steal chunks/pieces from other peers.
//
// ## Peer lifecycle
// State transitions:
// - queued (initial state) -> connected
// - connected -> live
// - ANY STATE -> dead (on error)
// - ANY STATE -> not_needed (when we don't need to talk to the peer anymore)
//
// When the peer dies, it's rescheduled with exponential backoff.
//
// > NOTE: deadlock notice:
// > peers and stateLocked are behind 2 different locks.
// > if you lock them in different order, this may deadlock.
// >
// > so don't lock them both at the same time at all, or at the worst lock them in the
// > same order (peers one first, then the global one).

pub mod peer;
pub mod peers;
pub mod stats;
// qbt-rs: HTTP web seeds (BEP 19).
mod web_seed;

use std::{
    borrow::Cow,
    collections::HashSet,
    net::{IpAddr, SocketAddr},
    num::NonZeroU32,
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use buffers::{ByteBuf, ByteBufOwned};
use clone_to_owned::CloneToOwned;
use librqbit_core::{
    constants::CHUNK_SIZE,
    hash_id::Id20,
    lengths::{ChunkInfo, Lengths, ValidPieceIndex},
    spawn_utils::spawn_with_cancel,
    speed_estimator::SpeedEstimator,
    torrent_metainfo::ValidatedTorrentMetaV1Info,
};
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};
use peer_binary_protocol::{
    Handshake, Message, Piece, Request,
    extended::{
        self, ExtendedMessage,
        handshake::ExtendedHandshake,
        ut_metadata::{UtMetadata, UtMetadataData},
        ut_pex::UtPex,
    },
};
use tokio::sync::{
    Notify,
    mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
};
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, debug, debug_span, error, info, trace, warn};

use crate::{
    Error,
    chunk_tracker::{ChunkTracker, HaveNeededSelected},
    file_info::files_in_range,
    file_ops::FileOps,
    limits::Limits,
    peer_connection::{
        PeerConnection, PeerConnectionHandler, PeerConnectionOptions, WriterRequest,
    },
    piece_tracker::{AcquireRequest, AcquireResult, PieceTracker},
    piece_writer::{self, Added, Chunk, PieceWriter, SharedPieceWriter, Worked},
    session::CheckedIncomingConnection,
    session_stats::SessionStats,
    stream_connect::ConnectionKind,
    torrent_state::{peer::Peer, utils::atomic_inc},
    type_aliases::{BF, FilePriorities, FileStorage, PeerHandle},
};

use self::{
    peer::{
        PeerRx, PeerState, PeerTx, RemoveInflightRequestResult,
        request_window::{self, RequestWindow},
        stats::{
            atomic::PeerCountersAtomic as AtomicPeerCounters,
            snapshot::{PeerStatsFilter, PeerStatsSnapshot},
        },
    },
    peers::{PeerStates, new_peer_table},
    stats::{atomic::AtomicStats, snapshot::StatsSnapshot},
};

use crate::fair_queue::FairQueue;

use super::{
    ManagedTorrentShared, TorrentMetadata,
    paused::TorrentStatePaused,
    streaming::TorrentStreams,
    utils::{TimedExistence, timeit},
};

fn make_piece_bitfield(lengths: &Lengths) -> BF {
    BF::from_boxed_slice(vec![0; lengths.piece_bitfield_bytes()].into_boxed_slice())
}

pub(crate) struct TorrentStateLocked {
    // Coordinates piece state: what chunks we have, need, and what pieces are in-flight.
    // If this is None, the torrent was paused, and this live state is useless, and needs to be dropped.
    pub(crate) pieces: Option<PieceTracker>,

    // The sorted file list in which order to download them.
    file_priorities: FilePriorities,

    /// qbt-rs: priority of every piece (file priorities, first/last pieces), see
    /// crate::piece_picker::piece_priorities.
    piece_priorities: Vec<u8>,
    /// qbt-rs: download in piece order instead of rarest first.
    sequential: bool,
    /// qbt-rs: random tie-break for rarest first, fixed for this live session.
    picker_seed: u64,

    // If this is None, then it was already used
    fatal_errors_tx: Option<tokio::sync::oneshot::Sender<anyhow::Error>>,

    unflushed_bitv_bytes: u64,
}

impl TorrentStateLocked {
    pub(crate) fn get_chunks(&self) -> crate::Result<&ChunkTracker> {
        self.pieces
            .as_ref()
            .map(|p| p.chunks())
            .ok_or(Error::ChunkTrackerEmpty)
    }

    pub(crate) fn get_pieces(&self) -> crate::Result<&PieceTracker> {
        self.pieces.as_ref().ok_or(Error::ChunkTrackerEmpty)
    }

    pub(crate) fn get_pieces_mut(&mut self) -> crate::Result<&mut PieceTracker> {
        self.pieces.as_mut().ok_or(Error::ChunkTrackerEmpty)
    }

    fn try_flush_bitv(&mut self, shared: &ManagedTorrentShared, flush_async: bool) {
        if self.unflushed_bitv_bytes == 0 {
            return;
        }
        trace!("trying to flush bitfield");
        if let Some(Err(e)) = self
            .pieces
            .as_mut()
            .map(|pt| pt.flush_have_pieces(flush_async))
        {
            warn!(id=?shared.id, info_hash = ?shared.info_hash, "error flushing bitfield: {e:#}");
        } else {
            trace!("flushed bitfield");
            self.unflushed_bitv_bytes = 0;
        }
    }
}

const FLUSH_BITV_EVERY_BYTES: u64 = 16 * 1024 * 1024;

pub enum AddIncomingPeerResult {
    Added,
    AlreadyActive,
    ConcurrencyLimitReached,
}

/// qbt-rs: the state of [`TorrentStateLive::sample_speed`].
#[derive(Default)]
struct SpeedSamples {
    /// Bytes fetched and uploaded.
    last: Option<(u64, u64)>,
    /// Samples to take after the last transfer, until the speed is 0 again.
    left: u32,
}

impl SpeedSamples {
    const INTERVAL: Duration = Duration::from_secs(1);
    /// The estimator's window.
    const KEEP: u32 = 5;
}

pub struct TorrentStateLive {
    peers: PeerStates,
    pub(crate) shared: Arc<ManagedTorrentShared>,
    metadata: Arc<TorrentMetadata>,
    _locked: RwLock<TorrentStateLocked>,

    pub(crate) files: FileStorage,

    per_piece_locks: Vec<RwLock<()>>,

    stats: AtomicStats,
    lengths: Lengths,

    // Limits how many active (occupying network resources) peers there are at a moment in time.
    /// qbt-rs: this torrent's connection limit (resizable, crate::connection_limit).
    peer_limit: crate::connection_limit::ConnectionLimit,

    // The queue for peer manager to connect to them.
    /// qbt-rs: this one and ratelimit_upload_tx are made, and the tasks that read them started,
    /// when they are first needed: most torrents have no peers, and with thousands of torrents
    /// that was a third of the memory.
    peer_queue_tx: OnceLock<UnboundedSender<SocketAddr>>,
    /// For starting tasks from threads that aren't the runtime's.
    runtime: tokio::runtime::Handle,

    finished_notify: Notify,
    new_pieces_notify: Notify,

    down_speed_estimator: SpeedEstimator,
    up_speed_estimator: SpeedEstimator,
    /// qbt-rs: see [`TorrentStateLive::sample_speed`].
    speed_samples: Mutex<SpeedSamples>,
    cancellation_token: CancellationToken,

    session_stats: Arc<SessionStats>,

    pub(crate) streams: Arc<TorrentStreams>,
    have_broadcast_tx: tokio::sync::broadcast::Sender<ValidPieceIndex>,

    ratelimit_upload_tx: OnceLock<UnboundedSender<QueuedUpload>>,
    ratelimits: Arc<Limits>,
    /// qbt-rs: super seeding is on (it only applies while we have every piece).
    super_seeding: AtomicBool,
}

/// qbt-rs: a block that waits for the upload limit, and where to send it then.
type QueuedUpload = (PeerHandle, PeerTx, ChunkInfo);

/// qbt-rs: tasks that don't keep the live state alive end with it, however it ends.
impl Drop for TorrentStateLive {
    fn drop(&mut self) {
        self.cancellation_token.cancel();
    }
}

impl TorrentStateLive {
    fn max_request_window(&self) -> usize {
        self.shared
            .options
            .peer_max_request_window
            .unwrap_or(request_window::MAX)
            .max(1)
    }

    pub(crate) fn new(
        paused: TorrentStatePaused,
        fatal_errors_tx: tokio::sync::oneshot::Sender<anyhow::Error>,
        cancellation_token: CancellationToken,
    ) -> anyhow::Result<Arc<Self>> {
        let session = paused
            .shared
            .session
            .upgrade()
            .context("session is dead, cannot start torrent")?;
        let session_stats = session.stats.clone();
        let down_speed_estimator = SpeedEstimator::default();
        let up_speed_estimator = SpeedEstimator::default();

        let have_bytes = paused.chunk_tracker.get_hns().have_bytes;
        let lengths = *paused.chunk_tracker.get_lengths();

        // qbt-rs: configurable through ManagedTorrent::set_file_priorities(); this is the default
        // order (by filename), the caller re-applies stored priorities right after creation.
        let file_priorities =
            crate::file_info::file_download_order(&paused.metadata.file_infos, None);

        // qbt-rs: a peer whose connection stalls misses the oldest "have"s once the channel is
        // full, so it holds as many pieces as is reasonable.
        let (have_broadcast_tx, _) =
            tokio::sync::broadcast::channel((lengths.total_pieces() as usize).clamp(16, 1024));

        let ratelimits = paused.shared.ratelimits.clone();

        let state = Arc::new(TorrentStateLive {
            shared: paused.shared.clone(),
            metadata: paused.metadata.clone(),
            peers: PeerStates {
                session_stats: session_stats.peers.clone(),
                stats: Default::default(),
                states: new_peer_table(),
                live_outgoing_peers: Default::default(),
                availability: crate::piece_picker::PieceAvailability::new(
                    lengths.total_pieces() as usize
                ),
                marks: paused.shared.marks.clone(),
            },
            _locked: RwLock::new(TorrentStateLocked {
                pieces: Some(PieceTracker::new(paused.chunk_tracker)),
                file_priorities,
                piece_priorities: crate::piece_picker::piece_priorities(
                    &paused.metadata.file_infos,
                    None,
                    false,
                    lengths.total_pieces() as usize,
                    lengths.default_piece_length() as u64,
                ),
                sequential: false,
                picker_seed: rand::random(),
                fatal_errors_tx: Some(fatal_errors_tx),
                unflushed_bitv_bytes: 0,
            }),
            files: paused.files,
            stats: AtomicStats {
                have_bytes: AtomicU64::new(have_bytes),
                ..Default::default()
            },
            lengths,
            peer_limit: crate::connection_limit::ConnectionLimit::new(
                paused.shared.options.peer_limit.or_else(|| {
                    paused
                        .shared
                        .session
                        .upgrade()
                        .map_or(Some(128), |s| *s.torrent_connections.read())
                }),
            ),
            new_pieces_notify: Notify::new(),
            peer_queue_tx: Default::default(),
            runtime: tokio::runtime::Handle::current(),
            finished_notify: Notify::new(),
            down_speed_estimator,
            up_speed_estimator,
            speed_samples: Default::default(),
            cancellation_token,
            have_broadcast_tx,
            session_stats,
            streams: paused.streams,
            per_piece_locks: (0..lengths.total_pieces())
                .map(|_| RwLock::new(()))
                .collect(),
            ratelimit_upload_tx: Default::default(),
            ratelimits,
            super_seeding: AtomicBool::new(false),
        });

        // qbt-rs: download from the torrent's web seeds too.
        state.start_web_seeds();
        Ok(state)
    }

    #[track_caller]
    pub(crate) fn spawn(
        &self,
        span: tracing::Span,
        name: impl Into<Cow<'static, str>>,
        fut: impl std::future::Future<Output = crate::Result<()>> + Send + 'static,
    ) {
        spawn_with_cancel(span, name, self.cancellation_token.clone(), fut);
    }

    /// qbt-rs: connect to this peer when there is a free connection slot.
    fn queue_peer(self: &Arc<Self>, addr: SocketAddr) -> crate::Result<()> {
        let tx = self.peer_queue_tx.get_or_init(|| {
            let (tx, rx) = unbounded_channel();
            let _runtime = self.runtime.enter();
            self.spawn(
                debug_span!(parent: self.shared.span.clone(), "peer_adder"),
                format!("[{}]peer_adder", self.shared.id),
                self.clone().task_peer_adder(rx),
            );
            tx
        });
        tx.send(addr).ok().ok_or(Error::TorrentIsNotLive)
    }

    /// qbt-rs: send this block when the upload limit allows.
    fn queue_upload(self: &Arc<Self>, upload: QueuedUpload) -> crate::Result<()> {
        let tx = self.ratelimit_upload_tx.get_or_init(|| {
            let (tx, rx) = unbounded_channel();
            let _runtime = self.runtime.enter();
            self.spawn(
                debug_span!(parent: self.shared.span.clone(), "upload_scheduler"),
                format!("[{}]upload_scheduler", self.shared.id),
                self.clone().task_upload_scheduler(rx),
            );
            tx
        });
        tx.send(upload).ok().ok_or(Error::TorrentIsNotLive)
    }

    /// qbt-rs: called by the session once a second as long as it returns true, and again when the
    /// torrent may transfer something (TorrentMarks::transfers), instead of a task per torrent.
    pub(crate) fn sample_speed(&self, now: Instant) -> bool {
        let fetched = self.stats.fetched_bytes.load(Ordering::Relaxed);
        let uploaded = self.stats.uploaded_bytes.load(Ordering::Relaxed);
        let mut samples = self.speed_samples.lock();
        let last = samples.last.replace((fetched, uploaded)).unwrap_or((0, 0));
        if last != (fetched, uploaded) {
            if samples.left == 0 {
                // Speeds are computed from the first sample on: what it was before the transfer.
                let before = now.checked_sub(SpeedSamples::INTERVAL).unwrap_or(now);
                self.down_speed_estimator.add_snapshot(last.0, None, before);
                self.up_speed_estimator.add_snapshot(last.1, None, before);
            }
            samples.left = SpeedSamples::KEEP;
        } else if samples.left > 0 {
            samples.left -= 1;
            if samples.left == 0 {
                self.down_speed_estimator.clear();
                self.up_speed_estimator.clear();
            }
        }
        if samples.left > 0 {
            let remaining = self
                .lock_read("get_remaining_bytes")
                .get_chunks()
                .ok()
                .map(|c| c.get_remaining_bytes());
            self.down_speed_estimator
                .add_snapshot(fetched, remaining, now);
            self.up_speed_estimator.add_snapshot(uploaded, None, now);
        }
        samples.left > 0 || self.peers.stats().live > 0
    }

    pub fn down_speed_estimator(&self) -> &SpeedEstimator {
        &self.down_speed_estimator
    }

    pub fn up_speed_estimator(&self) -> &SpeedEstimator {
        &self.up_speed_estimator
    }

    pub(crate) fn add_incoming_peer(
        self: &Arc<Self>,
        checked_peer: CheckedIncomingConnection,
    ) -> anyhow::Result<AddIncomingPeerResult> {
        use dashmap::mapref::entry::Entry;
        let (tx, rx) = unbounded_channel();
        // qbt-rs: the torrent's and the session's connection limits.
        let global = self
            .shared
            .session
            .upgrade()
            .and_then(|s| s.global_connections.try_acquire());
        let permit = match (self.peer_limit.try_acquire(), global) {
            (Some(torrent), Some(global)) => {
                crate::connection_limit::PeerPermit::new(torrent, global)
            }
            _ => {
                debug!("limit of live peers reached, dropping incoming peer");
                self.peers.with_peer(checked_peer.addr, |p| {
                    atomic_inc(&p.stats.counters.incoming_connections);
                });
                return Ok(AddIncomingPeerResult::ConcurrencyLimitReached);
            }
        };

        self.peers.make_room_for(checked_peer.addr);
        let counters = match self.peers.states.entry(checked_peer.addr) {
            Entry::Occupied(mut occ) => {
                let peer = occ.get_mut();
                if let Err(e) = peer.incoming_connection(
                    checked_peer.handshake.peer_id,
                    tx.clone(),
                    &self.peers,
                    checked_peer.kind,
                ) {
                    match e {
                        peer::IncomingConnectionResult::AlreadyActive => {
                            debug!(
                                addr = %checked_peer.addr,
                                kind = %checked_peer.kind,
                                "peer already active, ignoring incoming connection"
                            );
                            return Ok(AddIncomingPeerResult::AlreadyActive);
                        }
                    }
                }
                peer.stats.counters.clone()
            }
            Entry::Vacant(vac) => {
                atomic_inc(&self.peers.stats.seen);
                let peer = Peer::new_live_for_incoming_connection(
                    *vac.key(),
                    checked_peer.handshake.peer_id,
                    tx.clone(),
                    &self.peers,
                    checked_peer.kind,
                );
                let counters = peer.stats.counters.clone();
                vac.insert(peer);
                counters
            }
        };
        atomic_inc(&counters.incoming_connections);

        self.spawn(
            debug_span!(
                parent: self.shared.span.clone(),
                "manage_incoming_peer",
                addr = %checked_peer.addr
            ),
            format!(
                "[{}][addr={}]manage_incoming_peer",
                self.shared.id, checked_peer.addr
            ),
            aframe!(
                self.clone()
                    .task_manage_incoming_peer(checked_peer, counters, tx, rx, permit)
            ),
        );
        Ok(AddIncomingPeerResult::Added)
    }

    async fn task_upload_scheduler(
        self: Arc<Self>,
        mut rx: tokio::sync::mpsc::UnboundedReceiver<QueuedUpload>,
    ) -> crate::Result<()> {
        // qbt-rs: every peer in turn. In the order of arrival, one peer that requests a lot would
        // keep the others waiting until they give up.
        let mut queue = FairQueue::default();
        loop {
            if queue.is_empty() {
                let Some((addr, tx, ci)) = rx.recv().await else {
                    return Ok(());
                };
                queue.push(addr, (tx, ci));
            }
            while let Ok((addr, tx, ci)) = rx.try_recv() {
                queue.push(addr, (tx, ci));
            }
            let Some((addr, (tx, ci))) = queue.pop() else {
                continue;
            };
            // qbt-rs: cancelled requests are skipped. Requests still queued when the peer got
            // choked are rejected (Fast extension) or dropped.
            let send = self
                .peers
                .with_live_mut(addr, "upload_scheduler", |l| l.check_queued_upload(&ci))
                .unwrap_or(false);
            if !send {
                continue;
            }
            tokio::select! {
                _ = tx.closed() => {
                    continue;
                }
                res = self.ratelimits.prepare_for_upload(NonZeroU32::new(ci.size).unwrap()) => {
                    res?;
                }
            };
            if let Some(session) = self.shared.session.upgrade()
                && self.session_limits_apply(&session, addr)
            {
                tokio::select! {
                    _ = tx.closed() => {
                        continue;
                    }
                    res = session.ratelimits.prepare_for_upload(NonZeroU32::new(ci.size).unwrap()) => {
                        res?;
                    }
                }
            }
            let _ = tx.send(WriterRequest::ReadChunkRequest(ci));
        }
    }

    async fn task_manage_incoming_peer(
        self: Arc<Self>,
        checked_peer: CheckedIncomingConnection,
        counters: Arc<AtomicPeerCounters>,
        tx: PeerTx,
        rx: PeerRx,
        permit: crate::connection_limit::PeerPermit,
    ) -> crate::Result<()> {
        {
            use super::live::peer::stats::atomic::conn_flags;
            let mut bits = conn_flags::INCOMING;
            match checked_peer.encrypted {
                Some(true) => bits |= conn_flags::RC4,
                Some(false) => bits |= conn_flags::PLAINTEXT_ENCRYPTED,
                None => {}
            }
            counters.conn_flags.store(bits, Ordering::Relaxed);
        }
        let (work_failed, mut work_failure) = unbounded_channel();
        let handler = PeerHandler {
            addr: checked_peer.addr,
            incoming: true,
            more_pieces_notify: Default::default(),
            pex_started: AtomicBool::new(false),
            last_writer: Default::default(),
            work_failed,
            read_ahead: Default::default(),
            i_am_choked: AtomicBool::new(true),
            state: self.clone(),
            tx,
            counters,
            first_message_received: AtomicBool::new(false),
            cancel_token: self.cancellation_token.child_token(),
            client_name_and_version: self.shared.client_name_and_version().to_owned(),
        };
        let _token_guard = handler.cancel_token.clone().drop_guard();
        let options = PeerConnectionOptions {
            connect_timeout: self.shared.options.peer_connect_timeout,
            read_write_timeout: self.shared.options.peer_read_write_timeout,
            ..Default::default()
        };
        // qbt-rs: answer with the info hash the peer used (v1, or a hybrid torrent's v2 hash).
        let peer_connection = PeerConnection::new(
            checked_peer.addr,
            checked_peer.handshake.info_hash,
            self.shared.peer_id,
            &handler,
            Some(options),
            self.shared.spawner.clone(),
            self.shared.connector.clone(),
        );
        let requester = handler.task_peer_chunk_requester();

        let res = tokio::select! {
            r = requester => {r}
            e = work_failure.recv() => {Err(e.map_or(Error::PeerTaskDead, Error::Anyhow))}
            r = peer_connection.manage_peer_incoming(
                rx,
                checked_peer,
                self.have_broadcast_tx.subscribe()
            ) => {r}
        };

        match res {
            // We disconnected the peer ourselves as we don't need it
            Ok(()) => {
                handler.on_peer_died(None)?;
            }
            Err(e) => {
                debug!("error managing peer: {:#}", e);
                handler.on_peer_died(Some(e))?;
            }
        };
        drop(permit);
        Ok(())
    }

    async fn task_manage_outgoing_peer(
        self: Arc<Self>,
        addr: SocketAddr,
        permit: crate::connection_limit::PeerPermit,
    ) -> crate::Result<()> {
        let state = self;
        let (rx, tx) = state.peers.mark_peer_connecting(addr)?;
        let counters = state
            .peers
            .with_peer(addr, |p| p.stats.counters.clone())
            .ok_or(Error::BugPeerNotFound)?;

        counters.conn_flags.store(0, Ordering::Relaxed);
        let (work_failed, mut work_failure) = unbounded_channel();
        let handler = PeerHandler {
            addr,
            incoming: false,
            more_pieces_notify: Default::default(),
            pex_started: AtomicBool::new(false),
            last_writer: Default::default(),
            work_failed,
            read_ahead: Default::default(),
            i_am_choked: AtomicBool::new(true),
            state: state.clone(),
            tx,
            counters,
            first_message_received: AtomicBool::new(false),
            cancel_token: state.cancellation_token.child_token(),
            client_name_and_version: state.shared.client_name_and_version().to_owned(),
        };
        let _token_guard = handler.cancel_token.clone().drop_guard();

        let options = PeerConnectionOptions {
            connect_timeout: state.shared.options.peer_connect_timeout,
            read_write_timeout: state.shared.options.peer_read_write_timeout,
            ..Default::default()
        };
        let peer_connection = PeerConnection::new(
            addr,
            state.shared.info_hash,
            state.shared.peer_id,
            &handler,
            Some(options),
            state.shared.spawner.clone(),
            state.shared.connector.clone(),
        );
        let requester = aframe!(
            handler
                .task_peer_chunk_requester()
                .instrument(debug_span!("chunk_requester"))
        );
        let conn_manager = aframe!(
            peer_connection
                .manage_peer_outgoing(rx, state.have_broadcast_tx.subscribe())
                .instrument(debug_span!("peer_connection"))
        );

        handler
            .counters
            .outgoing_connection_attempts
            .fetch_add(1, Ordering::Relaxed);
        let res = tokio::select! {
            r = requester => {r}
            e = work_failure.recv() => {Err(e.map_or(Error::PeerTaskDead, Error::Anyhow))}
            r = conn_manager => {r}
        };

        match res {
            // We disconnected the peer ourselves as we don't need it
            Ok(()) => {
                handler.on_peer_died(None)?;
            }
            Err(e) => {
                debug!("error managing peer: {:#}", e);
                handler.on_peer_died(Some(e))?;
            }
        }
        drop(permit);
        Ok(())
    }

    async fn task_peer_adder(
        self: Arc<Self>,
        mut peer_queue_rx: UnboundedReceiver<SocketAddr>,
    ) -> crate::Result<()> {
        let state = self;
        loop {
            let addr = peer_queue_rx.recv().await.ok_or(Error::TorrentIsNotLive)?;
            if state.shared.options.disable_upload() && state.is_finished_and_no_active_streams() {
                debug!(?addr, "ignoring peer as we are finished");
                state.peers.mark_peer_not_needed(addr);
                continue;
            }

            let session = state
                .shared
                .session
                .upgrade()
                .ok_or(Error::SessionDestroyed)?;

            if session.ipv4_only && addr.is_ipv6() {
                debug!(?addr, "skipping ipv6 peer (ipv4_only=true)");
                continue;
            }

            if addr.port() == 0 {
                debug!(?addr, "skipping peer with port 0");
                continue;
            }

            if session.blocklist.load().has(addr.ip()) {
                session
                    .stats
                    .counters
                    .blocked_outgoing
                    .fetch_add(1, Ordering::Relaxed);
                debug!(?addr, "blocked outgoing connection (by the blacklist)");
                session.note_blocked_peer(addr, crate::session::BlockedPeerKind::Outgoing);
                continue;
            }

            if session
                .allowlist
                .as_ref()
                .is_some_and(|l| !l.has(addr.ip()))
            {
                session
                    .stats
                    .counters
                    .blocked_outgoing
                    .fetch_add(1, Ordering::Relaxed);
                debug!(?addr, "blocked outgoing connection (by the allowlist)");
                continue;
            }

            let torrent_permit = state.peer_limit.acquire().await?;
            let Some(session) = state.shared.session.upgrade() else {
                return Ok(());
            };
            let global_permit = session.global_connections.acquire().await?;
            drop(session);
            let permit = crate::connection_limit::PeerPermit::new(torrent_permit, global_permit);
            state.spawn(
                debug_span!(parent: state.shared.span.clone(), "manage_peer", peer = ?addr),
                format!("[{}][addr={addr}]manage_peer", state.shared.id),
                aframe!(state.clone().task_manage_outgoing_peer(addr, permit)),
            );
        }
    }

    pub fn torrent(&self) -> &ManagedTorrentShared {
        &self.shared
    }

    pub fn info(&self) -> &ValidatedTorrentMetaV1Info<ByteBufOwned> {
        &self.metadata.info
    }
    pub fn info_hash(&self) -> Id20 {
        self.shared.info_hash
    }
    pub fn peer_id(&self) -> Id20 {
        self.shared.peer_id
    }
    pub(crate) fn file_ops(&self) -> FileOps<'_> {
        FileOps::new(&self.metadata.info, &*self.files, &self.metadata.file_infos)
    }

    pub(crate) fn lock_read(
        &self,
        reason: &'static str,
    ) -> TimedExistence<RwLockReadGuard<'_, TorrentStateLocked>> {
        TimedExistence::new(timeit(reason, || self._locked.read()), reason)
    }
    pub(crate) fn lock_write(
        &self,
        reason: &'static str,
    ) -> TimedExistence<RwLockWriteGuard<'_, TorrentStateLocked>> {
        TimedExistence::new(timeit(reason, || self._locked.write()), reason)
    }

    fn set_peer_live(&self, handle: PeerHandle, h: Handshake, connection_kind: ConnectionKind) {
        let super_seed = self.super_seeding_active();
        self.peers.with_peer_mut(handle, "set_peer_live", |p| {
            p.connecting_to_live(h.peer_id, &self.peers, connection_kind);
            // qbt-rs: we always set the Fast extension bit, so the peer's bit decides. Incoming
            // peers are already live here.
            if let Some(live) = p.get_live_mut() {
                live.supports_fast = h.supports_fast();
                // qbt-rs: super seeding applies to the peers that connect while it is on.
                live.ext.superseed = super_seed.then_some([None, None]);
            }
        });
    }

    pub fn get_uploaded_bytes(&self) -> u64 {
        self.stats.uploaded_bytes.load(Ordering::Relaxed)
    }
    pub fn get_downloaded_bytes(&self) -> u64 {
        self.stats
            .downloaded_and_checked_bytes
            .load(Ordering::Acquire)
    }

    pub fn get_approx_have_bytes(&self) -> u64 {
        self.stats.have_bytes.load(Ordering::Relaxed)
    }

    pub fn get_hns(&self) -> Option<HaveNeededSelected> {
        self.lock_read("get_hns")
            .get_chunks()
            .ok()
            .map(|c| *c.get_hns())
    }

    fn transmit_haves(&self, index: ValidPieceIndex) {
        let _ = self.have_broadcast_tx.send(index);
    }

    pub(crate) fn add_peer_if_not_seen(self: &Arc<Self>, addr: SocketAddr) -> crate::Result<bool> {
        match self.peers.add_if_not_seen(addr) {
            Some(handle) => handle,
            None => return Ok(false),
        };

        self.queue_peer(addr)?;
        Ok(true)
    }

    pub fn stats_snapshot(&self) -> StatsSnapshot {
        use Ordering::*;
        let downloaded_bytes = self.stats.downloaded_and_checked_bytes.load(Relaxed);
        StatsSnapshot {
            downloaded_and_checked_bytes: downloaded_bytes,
            downloaded_and_checked_pieces: self.stats.downloaded_and_checked_pieces.load(Relaxed),
            fetched_bytes: self.stats.fetched_bytes.load(Relaxed),
            uploaded_bytes: self.stats.uploaded_bytes.load(Relaxed),
            total_piece_download_ms: self.stats.total_piece_download_ms.load(Relaxed),
            peer_stats: self.peers.stats(),
        }
    }

    pub fn per_peer_stats_snapshot(&self, filter: PeerStatsFilter) -> PeerStatsSnapshot {
        // qbt-rs: the pieces we don't have, for each peer's relevance.
        let missing: Option<BF> = self
            .lock_read("per_peer_stats_snapshot")
            .get_chunks()
            .ok()
            .map(|c| {
                let mut missing = make_piece_bitfield(&self.lengths);
                let total = self.lengths.total_pieces() as usize;
                missing[..total].fill(true);
                for (m, have) in missing
                    .as_raw_mut_slice()
                    .iter_mut()
                    .zip(c.get_have_pieces().as_bytes())
                {
                    *m &= !have;
                }
                missing
            });
        let missing_count = missing.as_ref().map_or(0, |m| m.count_ones());
        PeerStatsSnapshot {
            peers: self
                .peers
                .states
                .iter()
                .filter(|e| filter.state.matches(e.value().get_state()))
                .map(|e| {
                    let mut stats: peer::stats::snapshot::PeerStats = e.value().into();
                    if let (Some(missing), PeerState::Live(l)) = (&missing, e.value().get_state())
                        && !l.bitfield.is_empty()
                    {
                        let useful: u32 = missing
                            .as_raw_slice()
                            .iter()
                            .zip(l.bitfield.as_raw_slice())
                            .map(|(m, p)| (m & p).count_ones())
                            .sum();
                        stats.relevance = Some(if missing_count == 0 {
                            0.0
                        } else {
                            f64::from(useful) / missing_count as f64
                        });
                    }
                    let sources = self.shared.peer_sources.get(e.key());
                    {
                        use crate::peer_source::*;
                        stats.flags.from_tracker = sources & FROM_TRACKER != 0;
                        stats.flags.from_dht = sources & FROM_DHT != 0;
                        stats.flags.from_pex = sources & FROM_PEX != 0;
                        stats.flags.from_lsd = sources & FROM_LSD != 0;
                    }
                    (e.key().to_string(), stats)
                })
                .collect(),
        }
    }

    pub async fn wait_until_completed(&self) {
        // Registered before the check, so that finishing in between isn't missed.
        let finished = self.finished_notify.notified();
        if self.is_finished() {
            return;
        }
        finished.await;
    }

    /// qbt-rs: queue a write of the have bitfield (.bitv) now, e.g. before the computer is shut
    /// down (Session::flush_bitfields).
    pub(crate) fn flush_bitv(&self) {
        self.lock_write("flush_bitv")
            .try_flush_bitv(&self.shared, false);
    }

    pub fn pause(&self) -> anyhow::Result<TorrentStatePaused> {
        self.cancellation_token.cancel();

        let mut g = self.lock_write("pause");

        // It should be impossible to make a fatal error after pausing.
        g.fatal_errors_tx.take();

        // qbt-rs (upstream #735): save the pieces verified since the last periodic flush, or
        // they would be downloaded again after a restart (Session::stop only pauses).
        g.try_flush_bitv(&self.shared, false);

        let piece_tracker = g
            .pieces
            .take()
            .context("bug: pausing already paused torrent")?;
        // into_chunks() will requeue any in-flight pieces
        let chunk_tracker = piece_tracker.into_chunks();

        Ok(TorrentStatePaused {
            shared: self.shared.clone(),
            metadata: self.metadata.clone(),
            files: self.files.take()?,
            chunk_tracker,
            streams: self.streams.clone(),
        })
    }

    fn on_fatal_error(&self, e: anyhow::Error) -> anyhow::Result<()> {
        let mut g = self.lock_write("fatal_error");
        let tx = g
            .fatal_errors_tx
            .take()
            .context("fatal_errors_tx already taken")?;
        // qbt-rs: logged here: after a pause (no sender) a failed read or write is expected, the
        // files are gone.
        error!(
            id = self.shared.id,
            info_hash = ?self.shared.info_hash,
            "FATAL: {e:#}"
        );
        let res = anyhow::anyhow!("fatal error: {:?}", e);
        if tx.send(e).is_err() {
            warn!(id=self.shared.id, info_hash=?self.shared.info_hash, "there's nowhere to send fatal error, receiver is dead");
        }
        Err(res)
    }

    /// qbt-rs: how the next pieces are picked: file priorities (index = file index, `None` =
    /// all normal), sequential download and "first and last pieces first". Pieces already in
    /// flight are not affected.
    pub(crate) fn set_piece_picking(
        &self,
        file_priorities: Option<&[u8]>,
        sequential: bool,
        first_last: bool,
    ) {
        let order =
            crate::file_info::file_download_order(&self.metadata.file_infos, file_priorities);
        let priorities = crate::piece_picker::piece_priorities(
            &self.metadata.file_infos,
            file_priorities,
            first_last,
            self.lengths.total_pieces() as usize,
            self.lengths.default_piece_length() as u64,
        );
        let mut g = self.lock_write("set_piece_picking");
        g.file_priorities = order;
        g.piece_priorities = priorities;
        g.sequential = sequential;
    }

    /// qbt-rs: the live peers as the choker sees them (bytes since the last round).
    pub(crate) fn choke_candidates(&self) -> Vec<(PeerHandle, crate::choker::Candidate)> {
        use crate::choker::{Candidate, ChokeState};
        self.peers
            .states
            .iter()
            .filter_map(|e| {
                let peer = e.value();
                let live = peer.get_live()?;
                let fetched = peer.stats.counters.fetched_bytes.load(Ordering::Relaxed);
                let uploaded = peer.stats.counters.uploaded_bytes.load(Ordering::Relaxed);
                let state = match (live.am_unchoked, live.optimistic) {
                    (false, _) => ChokeState::Choked,
                    (true, false) => ChokeState::Unchoked,
                    (true, true) => ChokeState::Optimistic,
                };
                Some((
                    *e.key(),
                    Candidate {
                        torrent: 0,
                        interested: live.peer_interested,
                        state,
                        downloaded: fetched.saturating_sub(live.round_fetched),
                        uploaded: uploaded.saturating_sub(live.round_uploaded),
                        last_unchoke: live.last_unchoke,
                        last_optimistic: live.last_optimistic,
                    },
                ))
            })
            .collect()
    }

    /// qbt-rs: super seeding (BEP 16). Turning it on affects peers that connect from now on;
    /// turning it off shows every piece to the peers we were super seeding to.
    pub(crate) fn set_super_seeding(&self, on: bool) {
        if self.super_seeding.swap(on, Ordering::Relaxed) == on || on {
            return;
        }
        let total = self.lengths.total_pieces();
        let addrs: Vec<_> = self
            .peers
            .states
            .iter()
            .filter(|e| {
                e.value()
                    .get_live()
                    .is_some_and(|l| l.ext.superseed.is_some())
            })
            .map(|e| *e.key())
            .collect();
        for addr in addrs {
            self.peers.with_live_mut(addr, "end super seeding", |live| {
                live.ext.superseed = None;
                if live.supports_fast {
                    let _ = live.tx.send(WriterRequest::Message(Message::HaveAll));
                    return;
                }
                for piece in 0..total {
                    if !live.bitfield.get(piece as usize).is_some_and(|b| *b) {
                        let _ = live.tx.send(WriterRequest::Message(Message::Have(piece)));
                    }
                }
            });
        }
    }

    /// qbt-rs: disconnects the live peers whose IP matches `blocked` (a new IP filter). Returns how
    /// many.
    pub(crate) fn disconnect_peers(&self, blocked: impl Fn(IpAddr) -> bool) -> Vec<SocketAddr> {
        let mut disconnected = Vec::new();
        for e in self.peers.states.iter() {
            if let Some(live) = e.value().get_live()
                && blocked(e.key().ip().to_canonical())
                && live.tx.send(WriterRequest::Disconnect(Ok(()))).is_ok()
            {
                disconnected.push(*e.key());
            }
        }
        disconnected
    }

    /// qbt-rs: whether the session-wide rate limits apply to this peer (qBittorrent's "Apply rate
    /// limit to µTP protocol" / "to peers on LAN").
    pub(crate) fn session_limits_apply(&self, session: &crate::Session, addr: PeerHandle) -> bool {
        let (utp, lan) = session.rate_limit_scope();
        if !lan && is_local_network(addr.ip()) {
            return false;
        }
        if !utp
            && self
                .peers
                .with_live(addr, |l| matches!(l.connection_kind, ConnectionKind::Utp))
                .unwrap_or(false)
        {
            return false;
        }
        true
    }

    /// qbt-rs: changes this torrent's connection limit (`None` = unlimited).
    pub(crate) fn set_peer_limit(&self, limit: Option<usize>) {
        self.peer_limit.set(limit);
    }

    /// qbt-rs: peer exchange isn't turned off for the session, nor for this torrent.
    pub(crate) fn pex_enabled_for_session(&self) -> bool {
        self.shared.session.upgrade().is_none_or(|s| !s.disable_pex)
            && !self
                .shared
                .peer_sources
                .is_disabled(crate::peer_source::FROM_PEX)
    }

    /// qbt-rs: super seeding is on and we are a seed (libtorrent turns it off otherwise).
    pub(crate) fn super_seeding_active(&self) -> bool {
        if !self.super_seeding.load(Ordering::Relaxed) {
            return false;
        }
        let total = self.lengths.total_pieces() as usize;
        let g = self.lock_read("super_seeding_active");
        g.get_chunks()
            .ok()
            .and_then(|c| c.get_have_pieces().as_slice().get(..total).map(|h| h.all()))
            .unwrap_or(false)
    }

    /// A piece the peer doesn't have, as rare as possible, preferring pieces we aren't super
    /// seeding to anyone else; random among equals (libtorrent's get_piece_to_super_seed).
    fn pick_super_seed_piece(&self, peer_has: &BF) -> Option<u32> {
        use rand::RngExt;
        let mut superseeded = HashSet::new();
        for e in self.peers.states.iter() {
            if let Some(slots) = e.value().get_live().and_then(|l| l.ext.superseed) {
                superseeded.extend(slots.into_iter().flatten());
            }
        }
        let availability = self.peers.availability.snapshot();
        let mut best = Vec::new();
        let mut min = u32::MAX;
        for (piece, &avail) in (0u32..).zip(availability.iter()) {
            if peer_has.get(piece as usize).is_some_and(|b| *b) {
                continue;
            }
            let avail = if superseeded.contains(&piece) {
                999
            } else {
                avail
            };
            if avail < min {
                min = avail;
                best.clear();
            }
            if avail == min {
                best.push(piece);
            }
        }
        if best.is_empty() {
            return None;
        }
        Some(best[rand::rng().random_range(0..best.len())])
    }

    /// Announces one more piece to a peer we super seed to. `replace`: the peer now has this
    /// one of its announced pieces.
    fn offer_super_seed_piece(&self, addr: PeerHandle, replace: Option<u32>) {
        let Some(bitfield) = self
            .peers
            .with_live(addr, |l| l.ext.superseed.map(|_| l.bitfield.clone()))
            .flatten()
        else {
            return;
        };
        let new = self.pick_super_seed_piece(&bitfield);
        self.peers
            .with_live_mut(addr, "offer_super_seed_piece", |live| {
                let Some(slots) = live.ext.superseed.as_mut() else {
                    return;
                };
                if let Some(replace) = replace {
                    // Move the piece being replaced to the tail (libtorrent's superseed_piece).
                    if slots[0] == Some(replace) {
                        slots.swap(0, 1);
                    }
                    if slots[1] == Some(replace) {
                        slots[1] = None;
                    }
                }
                let Some(new) = new else { return };
                if live
                    .tx
                    .send(WriterRequest::Message(Message::Have(new)))
                    .is_ok()
                {
                    slots[1] = slots[0];
                    slots[0] = Some(new);
                }
            });
    }

    /// Makes sure a peer we super seed to has two pieces to download.
    fn super_seed_fill(&self, addr: PeerHandle) {
        for _ in 0..2 {
            let empty = self
                .peers
                .with_live(addr, |l| l.ext.superseed.is_some_and(|s| s.contains(&None)))
                .unwrap_or(false);
            if !empty {
                return;
            }
            let before = self.peers.with_live(addr, |l| l.ext.superseed).flatten();
            self.offer_super_seed_piece(addr, None);
            if self.peers.with_live(addr, |l| l.ext.superseed).flatten() == before {
                return; // nothing left to offer
            }
        }
    }

    pub(crate) fn has_live_peers(&self) -> bool {
        self.peers.stats.live.load(Ordering::Relaxed) > 0
    }

    /// qbt-rs: run by the choker every round: a peer that has not been interested for 10 s gets
    /// another piece (libtorrent's second_tick).
    pub(crate) fn super_seed_tick(&self) {
        let now = Instant::now();
        let idle: Vec<_> = self
            .peers
            .states
            .iter()
            .filter(|e| {
                e.value().get_live().is_some_and(|l| {
                    l.ext.superseed.is_some()
                        && !l.peer_interested
                        && l.ext
                            .became_uninterested
                            .is_some_and(|t| now.duration_since(t) >= Duration::from_secs(10))
                })
            })
            .map(|e| *e.key())
            .collect();
        for addr in idle {
            self.offer_super_seed_piece(addr, None);
        }
    }

    /// qbt-rs: every peer address this torrent knows (tests).
    #[cfg(test)]
    pub(crate) fn known_peers(&self) -> Vec<SocketAddr> {
        self.peers.states.iter().map(|e| *e.key()).collect()
    }

    /// qbt-rs: the pieces `addr` told us it has (tests).
    #[cfg(test)]
    pub(crate) fn peer_pieces(&self, addr: PeerHandle) -> Option<Vec<u32>> {
        self.peers.with_live(addr, |l| {
            (0u32..)
                .zip(l.bitfield.iter())
                .filter(|(_, b)| **b)
                .map(|(i, _)| i)
                .collect()
        })
    }

    /// qbt-rs: the pieces of the blocks we have requested from `addr` (tests).
    #[cfg(test)]
    pub(crate) fn inflight_request_pieces(&self, addr: PeerHandle) -> Option<Vec<u32>> {
        self.peers.with_live(addr, |l| {
            l.inflight_requests().map(|r| r.piece_index.get()).collect()
        })
    }

    /// qbt-rs: how many peers of this torrent we unchoke (tests).
    #[cfg(test)]
    pub(crate) fn unchoked_peers(&self) -> u32 {
        self.peers.stats.unchoked.load(Ordering::Relaxed)
    }

    /// qbt-rs: libtorrent's preemptive unchoke: a peer that becomes interested gets a free upload
    /// slot right away.
    pub(crate) fn unchoke_if_slot_free(&self, addr: PeerHandle) {
        if self.torrent().options.disable_upload() {
            return;
        }
        let Some(session) = self.torrent().session.upgrade() else {
            return;
        };
        let _assigning = session.upload_slots.assigning.lock();
        let (global, per_torrent) = session.upload_slots.get();
        let in_torrent = self.peers.stats.unchoked.load(Ordering::Relaxed);
        let in_session = self.peers.session_stats.unchoked.load(Ordering::Relaxed);
        if global.is_none_or(|g| in_session < g) && per_torrent.is_none_or(|p| in_torrent < p) {
            self.set_choke_state(addr, crate::choker::ChokeState::Unchoked, false);
        }
    }

    /// qbt-rs: choke or unchoke a live peer (sends the message when it changes). `new_round`
    /// starts a new byte-counting round for the choker.
    pub(crate) fn set_choke_state(
        &self,
        addr: PeerHandle,
        state: crate::choker::ChokeState,
        new_round: bool,
    ) {
        use peer::stats::atomic::conn_flags::{LOCAL_UNCHOKED, OPTIMISTIC};
        let peers = &self.peers;
        peers.with_peer_mut(addr, "set_choke_state", |peer| {
            let counters = peer.stats.counters.clone();
            let Some(live) = peer.get_live_mut() else {
                return;
            };
            if new_round {
                live.round_fetched = counters.fetched_bytes.load(Ordering::Relaxed);
                live.round_uploaded = counters.uploaded_bytes.load(Ordering::Relaxed);
            }
            let unchoke = state.is_unchoked();
            let optimistic = state == crate::choker::ChokeState::Optimistic;
            if optimistic && !live.optimistic {
                live.last_optimistic = Some(std::time::Instant::now());
            }
            live.optimistic = optimistic;
            counters.set_conn_flag(OPTIMISTIC, optimistic);
            if unchoke == live.am_unchoked {
                return;
            }
            let message = if unchoke {
                Message::Unchoke
            } else {
                Message::Choke
            };
            if live.tx.send(WriterRequest::Message(message)).is_err() {
                return;
            }
            live.am_unchoked = unchoke;
            if unchoke {
                live.last_unchoke = Some(std::time::Instant::now());
            }
            counters.set_conn_flag(LOCAL_UNCHOKED, unchoke);
            peers.stats.unchoked_changed(unchoke);
            peers.session_stats.unchoked_changed(unchoke);
        });
    }

    /// qbt-rs: how many connected peers have each piece.
    pub(crate) fn piece_availability(&self) -> Vec<u32> {
        self.peers.availability.snapshot()
    }

    /// qbt-rs: the current file download order (file indices). Used by tests.
    #[cfg(test)]
    pub(crate) fn file_download_order(&self) -> Vec<usize> {
        self.lock_read("file_download_order")
            .file_priorities
            .clone()
    }

    pub(crate) fn update_only_files(
        self: &Arc<Self>,
        only_files: &HashSet<usize>,
    ) -> anyhow::Result<()> {
        let hns = self
            .lock_write("update_only_files")
            .get_pieces_mut()?
            .update_only_files(&self.metadata.file_infos, only_files)?;
        // With the state lock released. A dying peer holds its shard of the peer table
        // while it asks whether the torrent is finished (on_peer_died), so touching the
        // table under the state lock is the reverse order, and the two deadlock.
        if !hns.finished() {
            self.reconnect_all_not_needed_peers();
        }
        // Peers with nothing to request, and web seeds, look again right away.
        self.new_pieces_notify.notify_waiters();
        Ok(())
    }

    // If we have all selected pieces but not necessarily all pieces.
    pub(crate) fn is_finished(&self) -> bool {
        self.get_hns().map(|h| h.finished()).unwrap_or_default()
    }

    fn has_active_streams_unfinished_files(&self, state: &TorrentStateLocked) -> bool {
        let chunks = match state.get_chunks() {
            Ok(c) => c,
            Err(_) => return false,
        };
        self.streams
            .streamed_file_ids()
            .any(|file_id| !chunks.is_file_finished(&self.metadata.file_infos[file_id]))
    }

    // We might have the torrent "finished" i.e. no selected files. But if someone is streaming files despite
    // them being selected, we aren't fully "finished".
    fn is_finished_and_no_active_streams(&self) -> bool {
        self.is_finished()
            && !self.has_active_streams_unfinished_files(
                &self.lock_read("is_finished_and_dont_need_peers"),
            )
    }

    fn on_piece_completed(&self, id: ValidPieceIndex) -> anyhow::Result<()> {
        if let Err(e) = self.files.on_piece_completed(id) {
            debug!(?id, "file storage errored in on_piece_completed(): {e:#}");
        }
        let mut g = self.lock_write("on_piece_completed");
        let locked = &mut **g;
        let pieces = locked.get_pieces_mut()?;

        for part in files_in_range(
            &self.metadata.file_infos,
            self.lengths.piece_offset(id),
            self.lengths.piece_length(id).into(),
        ) {
            let (idx, file_info) = (part.file_idx, part.file);
            let remaining = pieces.update_file_have_on_piece_completed(id, idx, file_info);
            // qbt-rs: a file that just completed loses its ".!qB" extension (qBittorrent's
            // TorrentImpl::handleFileCompleted()).
            if remaining == 0
                && !file_info.attrs.padding
                && let Some(session) = self.shared.session.upgrade()
            {
                let naming = session.disk_options().naming(
                    file_info.len,
                    file_info.len,
                    pieces.chunks().is_file_selected(idx),
                );
                if let Err(e) = self.files.set_file_naming(idx, naming) {
                    warn!(file = ?file_info.relative_filename, "error renaming completed file: {e:#}");
                }
            }
        }

        self.streams
            .wake_streams_on_piece_completed(id, self.metadata.lengths());

        locked.unflushed_bitv_bytes += self.metadata.lengths().piece_length(id) as u64;
        if locked.unflushed_bitv_bytes >= FLUSH_BITV_EVERY_BYTES {
            locked.try_flush_bitv(&self.shared, true)
        }

        let chunks = locked.get_chunks()?;
        if chunks.is_finished() {
            if chunks.get_selected_pieces()[id.get_usize()] {
                locked.try_flush_bitv(&self.shared, false);
                info!(id=self.shared.id, info_hash=?self.shared.info_hash, "torrent finished downloading");
            }
            self.finished_notify.notify_waiters();

            if !self.has_active_streams_unfinished_files(locked) {
                // prevent deadlocks.
                drop(g);
                // There is not point being connected to peers that have all the torrent, when
                // we don't need anything from them, and they don't need anything from us.
                self.disconnect_all_peers_that_have_full_torrent();
            }
        }
        Ok(())
    }

    fn disconnect_all_peers_that_have_full_torrent(&self) {
        for mut pe in self.peers.states.iter_mut() {
            if let PeerState::Live(l) = pe.value().get_state()
                && l.has_full_torrent(self.lengths.total_pieces() as usize)
            {
                let prev = pe.value_mut().set_not_needed(&self.peers);
                let _ = prev
                    .take_live_no_counters()
                    .unwrap()
                    .tx
                    .send(WriterRequest::Disconnect(Ok(())));
            }
        }
    }

    pub(crate) fn reconnect_all_not_needed_peers(self: &Arc<Self>) {
        let mut other_address = Vec::new();
        for mut p in self.peers.states.iter_mut() {
            let known_as = *p.key();
            let Some(addr) = p.value_mut().reconnect_not_needed_peer(&self.peers) else {
                continue;
            };
            if addr != known_as {
                other_address.push(addr);
            } else if self.queue_peer(addr).is_err() {
                return;
            }
        }
        // qbt-rs: these connected to us, and listen on another port than they called from: that
        // address isn't in the table yet. Added with no shard of the table locked.
        for addr in other_address {
            if self.add_peer_if_not_seen(addr).is_err() {
                return;
            }
        }
    }

    async fn task_send_pex_to_peer(
        self: Arc<Self>,
        this_peer_addr: SocketAddr,
        tx: PeerTx,
    ) -> anyhow::Result<()> {
        // As per BEP 11 we should not send more than 50 peers at once
        // (here it also applies to fist message, should be OK as we anyhow really have more)
        const MAX_SENT_PEERS: usize = 50;
        // As per BEP 11 recommended interval is min 60 seconds
        const PEX_MESSAGE_INTERVAL: Duration = Duration::from_secs(60);

        let mut connected = Vec::with_capacity(MAX_SENT_PEERS);
        let mut dropped = Vec::with_capacity(MAX_SENT_PEERS);
        let mut peer_view_of_live_peers = HashSet::new();

        // Wait 10 seconds before sending the first message to assure that peer will stay with us
        tokio::time::sleep(Duration::from_secs(10)).await;

        let mut interval = tokio::time::interval(PEX_MESSAGE_INTERVAL);

        // qbt-rs: not the peer itself, and no addresses of our local network to a peer outside it.
        let peer_is_local = is_local_network(this_peer_addr.ip());
        let sendable = |addr: &&SocketAddr| {
            **addr != this_peer_addr && (peer_is_local || !is_local_network(addr.ip()))
        };

        loop {
            interval.tick().await;

            // This task should die with the cancellation token, but check defensively just in case.
            if tx.is_closed() {
                return Ok(());
            }

            {
                let live_peers = self.peers.live_outgoing_peers.read();
                connected.clear();
                dropped.clear();

                connected.extend(
                    live_peers
                        .difference(&peer_view_of_live_peers)
                        .filter(sendable)
                        .take(MAX_SENT_PEERS)
                        .copied(),
                );
                dropped.extend(
                    peer_view_of_live_peers
                        .difference(&live_peers)
                        .take(MAX_SENT_PEERS)
                        .copied(),
                );
            }

            trace!(connected_len = connected.len(), dropped_len = dropped.len());

            // BEP 11 - Dont send closed if they are now in live
            // it's assured by mutual exclusion of two  above sets  if in sent_peers_live, it cannot be in addrs_live_to_sent,
            // and addrs_closed_to_sent are only filtered addresses from sent_peers_live

            if !connected.is_empty() || !dropped.is_empty() {
                let pex_msg = extended::ut_pex::UtPex::from_addrs(
                    connected.iter().copied(),
                    dropped.iter().copied(),
                );
                if tx.send(WriterRequest::UtPex(pex_msg)).is_err() {
                    return Ok(()); // Peer disconnected
                }

                for addr in &dropped {
                    peer_view_of_live_peers.remove(addr);
                }
                peer_view_of_live_peers.extend(connected.iter().copied());
            }
        }
    }
}

/// qbt-rs: the most requests one peer may have waiting (libtorrent's
/// max_allowed_in_request_queue).
const MAX_QUEUED_UPLOADS: usize = 2000;

/// qbt-rs: smaller parts of pieces are hashed and written by the task that receives them. That takes
/// less time than waking up another thread.
const MIN_WORK_IN_BACKGROUND: u32 = 128 * 1024;

/// qbt-rs: how much is loaded from the disk when a peer starts requesting a part of a piece.
const UPLOAD_READ_AHEAD: u64 = 1024 * 1024;

/// qbt-rs: ... in steps of this size. The first block can be sent when its step is there. Larger
/// steps make it wait longer, smaller ones need more disk accesses (disks take 512 KiB or more
/// at once).
const UPLOAD_READ_STEP: u64 = 512 * 1024;

/// qbt-rs: with this many blocks waiting to be sent to a peer (8 MiB), what it requests next
/// isn't loaded yet: at a low upload rate it could be dropped from memory again before it's sent.
const MAX_LOADED_UPLOADS: usize = 512;

/// qbt-rs: where the chunks of a piece go that `addr` is downloading. `None` if it isn't anymore.
fn inflight_writer(
    state: &TorrentStateLive,
    addr: PeerHandle,
    piece: ValidPieceIndex,
) -> crate::Result<Option<Arc<SharedPieceWriter>>> {
    let g = state.lock_read("inflight_writer");
    let inflight = g.get_pieces()?.get_inflight(piece);
    Ok(inflight
        .filter(|i| i.peer == addr)
        .map(|i| i.writer.clone()))
}

/// qbt-rs: takes a received chunk. If the result isn't 0, the caller has to see to it that
/// [`work_on_piece`] is called, for so many bytes.
fn receive_chunk(
    state: &TorrentStateLive,
    shared: &Arc<SharedPieceWriter>,
    chunk: &ChunkInfo,
    data: [&[u8]; 2],
) -> anyhow::Result<u32> {
    if let Some(mut in_memory) = Chunk::new(*chunk) {
        in_memory.copy_from(data);
        return add_chunk(state, shared, in_memory);
    }
    // There is no room.
    let piece = chunk.piece_index;
    let spawner = &state.shared.spawner;
    let job = spawner.disk_stats().queue();
    let result = spawner.block_in_place(|| {
        let _running = job.start();
        let _guard = state.per_piece_locks[piece.get_usize()].write();
        if shared.is_abandoned() {
            return Ok(());
        }
        state.file_ops().write(piece, chunk.offset, &data)
    });
    if let Err(e) = result {
        state.on_fatal_error(e.context("error writing chunk to disk"))?;
    }
    let mut writer = shared.lock();
    let added = writer.written_directly(state.lengths.piece_length(piece), chunk);
    on_chunk_added(state, shared, chunk, writer, added)
}

/// qbt-rs: the same for a chunk that is in memory already.
fn add_chunk(
    state: &TorrentStateLive,
    shared: &Arc<SharedPieceWriter>,
    chunk: Chunk,
) -> anyhow::Result<u32> {
    let info = chunk.info;
    let mut writer = shared.lock();
    let added = writer.add(state.lengths.piece_length(info.piece_index), chunk);
    on_chunk_added(state, shared, &info, writer, added)
}

fn on_chunk_added(
    state: &TorrentStateLive,
    shared: &Arc<SharedPieceWriter>,
    chunk: &ChunkInfo,
    mut writer: MutexGuard<'_, PieceWriter>,
    added: Added,
) -> anyhow::Result<u32> {
    let piece = chunk.piece_index;
    let Added::Taken { piece_complete } = added else {
        debug!(?chunk, "received this chunk before, ignoring");
        return Ok(0);
    };
    shared.on_chunk_received();
    if piece_complete {
        trace!(%piece, "all chunks received");
        // Not in-flight anymore, so that nobody takes it over while its hash is being checked.
        let taken = state
            .lock_write("piece received")
            .get_pieces_mut()?
            .take_inflight(piece, shared);
        match taken {
            Some(downloaded_in) => writer.set_downloaded(downloaded_in),
            None => {
                debug!(%piece, "the piece was given to another peer, ignoring");
                return Ok(0);
            }
        }
    }
    Ok(writer.start_working())
}

/// qbt-rs: hashes and writes what has been received of a piece. When that completes it, marks it
/// as downloaded or, if the hash is wrong, as needed again. Blocks.
fn work_on_piece(
    state: &TorrentStateLive,
    addr: PeerHandle,
    counters: &AtomicPeerCounters,
    piece: ValidPieceIndex,
    shared: &Arc<SharedPieceWriter>,
) -> anyhow::Result<()> {
    let piece_lock = &state.per_piece_locks[piece.get_usize()];
    let (ok, full_piece_download_time) =
        match piece_writer::work(shared, &state.file_ops(), piece, piece_lock) {
            Ok(Worked::NotDone) => return Ok(()),
            Ok(Worked::Checked { ok, downloaded_in }) => (ok, downloaded_in),
            Err(e) => {
                // The data can't be written or read back. If all of it was received, the piece is
                // in nobody's hands now, so requeue it. Then stop. When the torrent was paused
                // meanwhile there is no tracker: pausing requeued the piece.
                state
                    .lock_write("mark_piece_unreadable")
                    .get_pieces_mut()?
                    .requeue_if_hashing(piece);
                return state.on_fatal_error(e.context(format!("error writing piece={piece}")));
            }
        };
    if !ok {
        warn!(
            id = state.shared.id,
            info_hash = ?state.shared.info_hash,
            ?addr,
            "checksum for piece={piece} did not validate. disconnecting peer."
        );
        state
            .lock_write("mark_piece_broken")
            .get_pieces_mut()?
            .mark_piece_hash_failed(piece);
        // qbt-rs: the whole piece failed the hash check and is wasted.
        state.session_stats.counters.wasted_bytes.fetch_add(
            u64::from(state.lengths.piece_length(piece)),
            Ordering::Relaxed,
        );
        state.new_pieces_notify.notify_waiters();
        anyhow::bail!("i am probably a bogus peer. dying.")
    }

    state
        .lock_write("mark_piece_downloaded")
        .get_pieces_mut()?
        .mark_piece_hash_ok(piece);

    // Global piece counters.
    let piece_len = state.lengths.piece_length(piece) as u64;
    state
        .stats
        .downloaded_and_checked_bytes
        // This counter is used to compute "is_finished", so using
        // stronger ordering.
        .fetch_add(piece_len, Ordering::Release);
    state
        .stats
        .downloaded_and_checked_pieces
        // This counter is used to compute "is_finished", so using
        // stronger ordering.
        .fetch_add(1, Ordering::Release);
    state
        .stats
        .have_bytes
        .fetch_add(piece_len, Ordering::Relaxed);
    #[allow(clippy::cast_possible_truncation)]
    state.stats.total_piece_download_ms.fetch_add(
        full_piece_download_time.as_millis() as u64,
        Ordering::Relaxed,
    );

    // Per-peer piece counters.
    counters.on_piece_completed(piece_len, full_piece_download_time);
    state.peers.reset_peer_backoff(addr);

    trace!(%piece, "successfully downloaded and verified");

    state.on_piece_completed(piece)?;

    state.transmit_haves(piece);
    Ok(())
}

// All peer state that would never be used by other actors should pe put here.
// This state tracks a live peer.
struct PeerHandler {
    state: Arc<TorrentStateLive>,
    counters: Arc<AtomicPeerCounters>,
    i_am_choked: AtomicBool,

    // This is used to unpause chunk requester once the bitfield
    // is received.
    /// qbt-rs: more of the peer's pieces can be requested: it announced some, or unchoked us.
    more_pieces_notify: Notify,

    /// qbt-rs: the writer of the piece the last chunk was for.
    last_writer: Mutex<Option<(ValidPieceIndex, Weak<SharedPieceWriter>)>>,

    /// qbt-rs: ends the peer's task: what it sent, which other threads work on, is bad or can't be
    /// written. Not through `tx`: that would wait until all that is queued for the peer is sent.
    work_failed: UnboundedSender<anyhow::Error>,

    /// qbt-rs: the part of the torrent the disk was last told to load for this peer.
    read_ahead: Mutex<std::ops::Range<u64>>,

    /// qbt-rs: the task that sends PEX runs (peers may send the extended handshake again).
    pex_started: AtomicBool,

    addr: SocketAddr,
    incoming: bool,
    tx: PeerTx,

    first_message_received: AtomicBool,

    cancel_token: CancellationToken,

    client_name_and_version: String,
}

impl PeerConnectionHandler for &'_ PeerHandler {
    fn on_encrypted(&self, rc4: bool) {
        use peer::stats::atomic::conn_flags;
        self.counters.set_conn_flag(
            if rc4 {
                conn_flags::RC4
            } else {
                conn_flags::PLAINTEXT_ENCRYPTED
            },
            true,
        );
    }

    fn on_connected(&self, connection_time: Duration) {
        self.counters
            .outgoing_connections
            .fetch_add(1, Ordering::Relaxed);
        #[allow(clippy::cast_possible_truncation)]
        self.counters
            .total_time_connecting_ms
            .fetch_add(connection_time.as_millis() as u64, Ordering::Relaxed);
    }

    async fn on_received_message(&self, message: Message<'_>) -> anyhow::Result<()> {
        // The first message must be "bitfield", but if it's not sent,
        // assume the bitfield is all zeroes and was sent.
        if !matches!(
            &message,
            Message::Bitfield(..) | Message::HaveAll | Message::HaveNone
        ) && !self.first_message_received.swap(true, Ordering::Relaxed)
        {
            self.more_pieces_notify.notify_waiters();
            self.state.super_seed_fill(self.addr);
        }

        match message {
            Message::Request(request) => {
                self.on_download_request(request)
                    .context("on_download_request")?;
            }
            Message::Bitfield(b) => self
                .on_bitfield(b.clone_to_owned(None))
                .context("on_bitfield")?,
            Message::Choke => self.on_i_am_choked()?,
            Message::Unchoke => self.on_i_am_unchoked(),
            Message::Interested => self.on_peer_interested(),
            Message::Piece(piece) => self
                .on_received_piece(piece)
                .await
                .context("on_received_piece")?,
            Message::KeepAlive => {
                trace!("keepalive received");
            }
            Message::Have(h) => self.on_have(h),
            Message::NotInterested => {
                // qbt-rs: recorded for the choker and super seeding.
                self.state
                    .peers
                    .with_live_mut(self.addr, "not interested", |live| {
                        live.peer_interested = false;
                        live.ext.became_uninterested = Some(Instant::now());
                    });
            }
            Message::Cancel(request) => self.on_cancel(request),
            Message::Extended(ExtendedMessage::UtMetadata(UtMetadata::Request(
                metadata_piece_id,
            ))) => {
                if self.state.metadata.info.info().private {
                    warn!(
                        id = self.state.shared.id,
                        info_hash = ?self.state.shared.info_hash,
                        "received noncompliant ut_metadata message from {}, ignoring",
                        self.addr
                    );
                } else {
                    self.send_metadata_piece(metadata_piece_id)
                        .with_context(|| {
                            format!("error sending metadata piece {metadata_piece_id}")
                        })?;
                }
            }
            // qbt-rs: BitTorrent v2 (BEP 52) hash exchange. We have every piece hash of a
            // v2-only torrent from its .torrent file, so we answer requests but never send any.
            Message::HashRequest(request) => self.on_hash_request(request)?,
            Message::Hashes(_) | Message::HashReject(_) => {
                trace!("received hashes / hash reject, but we never ask for hashes");
            }
            // qbt-rs: Fast extension (BEP 6).
            Message::HaveAll => self.on_have_all_or_none(true)?,
            Message::HaveNone => self.on_have_all_or_none(false)?,
            Message::RejectRequest(request) => self.on_reject_request(request)?,
            Message::AllowedFast(index) => self.on_allowed_fast(index)?,
            Message::SuggestPiece(index) => {
                self.require_fast("suggest piece")?;
                trace!(
                    index,
                    "received suggest piece; suggestions are only advisory, ignoring"
                );
            }
            Message::Extended(ExtendedMessage::UtPex(_))
                if !self.state.pex_enabled_for_session() =>
            {
                trace!("peer exchange is off, ignoring PEX message");
            }
            Message::Extended(ExtendedMessage::UtPex(pex)) => {
                if self.state.metadata.info.info().private {
                    warn!(
                        id = self.state.shared.id,
                        info_hash = ?self.state.shared.info_hash,
                        "received noncompliant PEX message from {}, ignoring",
                        self.addr
                    );
                } else {
                    self.on_pex_message(pex);
                }
            }
            message => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    "received unsupported message {:?}, ignoring", message
                );
            }
        };
        Ok(())
    }

    fn serialize_bitfield_message_to_buf(
        &self,
        buf: &mut [u8],
        fast: bool,
    ) -> anyhow::Result<usize> {
        let g = self.state.lock_read("serialize_bitfield_message_to_buf");
        let have = g.get_chunks()?.get_have_pieces();
        let total = self.state.lengths.total_pieces() as usize;
        // qbt-rs: Fast extension: "have all" / "have none" instead of a full or empty bitfield.
        let msg = match have.as_slice().get(..total) {
            Some(h) if fast && h.all() => Message::HaveAll,
            Some(h) if fast && h.not_any() => Message::HaveNone,
            _ => Message::Bitfield(ByteBuf(have.as_bytes())),
        };
        let len = msg.serialize(buf, &Default::default)?;
        trace!("sending: {:?}, length={}", &msg, len);
        Ok(len)
    }

    fn on_handshake(&self, handshake: Handshake, ckind: ConnectionKind) -> anyhow::Result<()> {
        self.state.set_peer_live(self.addr, handshake, ckind);
        let max = self.state.max_request_window();
        self.state
            .peers
            .with_live_mut(self.addr, "request window", |live| {
                live.ext.request_window = RequestWindow::new(max, Instant::now());
            });
        Ok(())
    }

    fn on_uploaded_bytes(&self, bytes: u32) {
        self.counters
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.state
            .stats
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
        self.state
            .session_stats
            .counters
            .uploaded_bytes
            .fetch_add(bytes as u64, Ordering::Relaxed);
    }

    fn start_upload(&self, chunk: &ChunkInfo) -> bool {
        self.state
            .peers
            .with_live_mut(self.addr, "start_upload", |l| {
                l.check_queued_upload(chunk) && l.ext.queued_uploads.remove(chunk)
            })
            .unwrap_or(false)
    }

    fn read_chunk(&self, chunk: &ChunkInfo, buf: &mut [u8]) -> anyhow::Result<()> {
        self.state.file_ops().read_chunk(self.addr, chunk, buf)
    }

    fn on_extended_handshake(&self, hs: &ExtendedHandshake<ByteBuf>) -> anyhow::Result<()> {
        // qbt-rs: "yourip" is how the peer sees us (for the external IP in the status bar).
        if let (Some(yourip), Some(session)) = (hs.yourip, self.state.shared.session.upgrade()) {
            session.external_ip.vote(self.addr.ip(), yourip.0);
        }
        if let Some(client_name) = hs.v.as_ref().and_then(format_peer_client_name) {
            self.state
                .peers
                .with_live_mut(self.addr, "update peer client name", |live| {
                    live.client_name = Some(client_name);
                });
        }

        if let Some(reqq) = hs.reqq.and_then(|reqq| usize::try_from(reqq).ok())
            && reqq > 0
        {
            let max = reqq.min(self.state.max_request_window());
            debug!(reqq, max, "peer's request queue size");
            self.state
                .peers
                .with_live_mut(self.addr, "update request window", |live| {
                    live.ext.request_window.set_max(max)
                });
            self.notify_request_slots_changed();
        }

        if !self.state.metadata.info.info().private
            && hs.m.ut_pex.is_some()
            && self.state.pex_enabled_for_session()
            && !self.pex_started.swap(true, Ordering::Relaxed)
        {
            spawn_with_cancel(
                debug_span!(
                    parent: self.state.shared.span.clone(),
                    "sending_pex_to_peer",
                    peer = ?self.addr,
                ),
                format!(
                    "[{}][addr={}]sending_pex_to_peer",
                    self.state.shared.id, self.addr
                ),
                self.cancel_token.clone(),
                self.state
                    .clone()
                    .task_send_pex_to_peer(self.addr, self.tx.clone()),
            );
        }
        // Lets update outgoing Socket address for incoming connection
        if self.incoming
            && let Some(port) = hs.port()
        {
            let peer_ip = hs.ip_addr().unwrap_or(self.addr.ip());
            let outgoing_addr = SocketAddr::new(peer_ip, port);
            self.state
                .peers
                .with_peer_mut(self.addr, "update outgoing addr", |peer| {
                    peer.outgoing_address = Some(outgoing_addr)
                });
        }

        Ok(())
    }

    fn unchoke_on_connect(&self) -> bool {
        false
    }

    fn chunk_to_receive(&self, index: u32, begin: u32, length: u32) -> Option<Chunk> {
        let chunk = self.received_chunk_info(index, begin, length).ok()?;
        let is_expected = self
            .state
            .peers
            .with_live(self.addr, |live| live.is_requested(&chunk))
            .unwrap_or(false);
        is_expected.then(|| Chunk::new_to_receive(chunk)).flatten()
    }

    async fn on_received_chunk(&self, chunk: Chunk) -> anyhow::Result<()> {
        let info = chunk.info;
        if !self.on_chunk_arrived(&info).await? {
            return Ok(());
        }
        self.store_chunk(&info, |state, writer| add_chunk(state, writer, chunk))
            .await
            .with_context(|| format!("error processing received chunk {info:?}"))
    }

    /// libtorrent's peer_timeout. A peer that chokes us has nothing to say for a while, and who
    /// disconnects loses its chance to be unchoked.
    fn silence_timeout(&self) -> Duration {
        Duration::from_secs(120)
    }

    fn should_send_bitfield(&self) -> bool {
        if self.state.torrent().options.disable_upload() {
            return false;
        }
        // qbt-rs: super seeding: pretend to have nothing ("have none" with the fast extension).
        if self
            .state
            .peers
            .with_live(self.addr, |l| l.ext.superseed.is_some())
            .unwrap_or(false)
        {
            return false;
        }

        self.state.get_approx_have_bytes() > 0
    }

    fn should_transmit_have(&self, _id: ValidPieceIndex) -> bool {
        // Announce every completed piece, also one the peer's bitfield already claims. Leaving
        // such HAVEs out makes us look like a peer that doesn't report its progress, which
        // anti-leech tools (e.g. PeerBanHelper's ProgressCheatBlocker) take as a cheating
        // client and ban.
        !self.state.shared.options.disable_upload()
    }

    fn update_my_extended_handshake(
        &self,
        handshake: &mut ExtendedHandshake<ByteBuf>,
    ) -> anyhow::Result<()> {
        // qbt-rs: don't offer PEX when it is off.
        if !self.state.pex_enabled_for_session() {
            handshake.m.ut_pex = None;
        }
        let info_bytes = &self.state.metadata.info_bytes;
        if !info_bytes.is_empty()
            && let Ok(len) = info_bytes.len().try_into()
        {
            handshake.metadata_size = Some(len);
        }

        Ok(())
    }

    fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }
}

impl PeerHandler {
    fn on_peer_died(self, error: Option<crate::Error>) -> crate::Result<()> {
        let peers = &self.state.peers;
        let handle = self.addr;
        let mut pe = match peers.states.get_mut(&handle) {
            Some(peer) => TimedExistence::new(peer, "on_peer_died"),
            None => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    addr=?handle,
                    "bug: peer not found in table. Forgetting it forever"
                );
                return Ok(());
            }
        };
        let prev = pe.value_mut().take_state(peers);

        match prev {
            PeerState::Connecting(_) => {}
            PeerState::Live(live) => {
                let mut g = self.state.lock_write("mark_chunk_requests_canceled");

                // Release all pieces owned by this peer (fixes the bug where pieces
                // could be in both queue_pieces AND inflight_pieces after peer death)
                let Ok(pieces) = g.get_pieces_mut() else {
                    // qbt-rs: the torrent was paused, which requeued everything.
                    return Ok(());
                };
                let released = pieces.release_pieces_owned_by(self.addr);
                if released > 0 {
                    trace!(
                        "peer dead, released {} in-flight pieces back to queue",
                        released
                    );
                }

                // Also handle any active chunk-level inflight requests.
                let mut had_inflight = false;
                for req in live.inflight_requests() {
                    had_inflight = true;
                    trace!(
                        "peer dead, marking chunk request cancelled, index={}, chunk={}",
                        req.piece_index.get(),
                        req.chunk_index
                    );
                }

                if released > 0 || had_inflight {
                    self.state.new_pieces_notify.notify_waiters();
                }
            }
            PeerState::NotNeeded => {
                // Restore it as std::mem::take() replaced it above.
                pe.value_mut().set_state(PeerState::NotNeeded, peers);
                return Ok(());
            }
            s @ PeerState::Queued | s @ PeerState::Dead => {
                warn!(
                    id = self.state.shared.id,
                    info_hash = ?self.state.shared.info_hash,
                    addr = ?handle,
                    "bug: peer was in a wrong state {s:?}, ignoring it forever"
                );
                // Prevent deadlocks.
                drop(pe);
                self.state.peers.drop_peer(handle);
                return Ok(());
            }
        };

        // qbt-rs: Disconnect: we closed the connection, there is nothing wrong with the peer.
        if matches!(error, None | Some(Error::Disconnect)) {
            trace!("peer died without errors, not re-queueing");
            pe.value_mut().set_state(PeerState::NotNeeded, peers);
            // qbt-rs: more files were selected just now, too late for this peer to be found by
            // reconnect_all_not_needed_peers().
            if !self.state.is_finished_and_no_active_streams()
                && let Some(addr) = pe.value_mut().reconnect_not_needed_peer(peers)
            {
                drop(pe);
                if addr == handle {
                    let _ = self.state.queue_peer(addr);
                } else {
                    let _ = self.state.add_peer_if_not_seen(addr);
                }
            }
            return Ok(());
        }

        self.counters.errors.fetch_add(1, Ordering::Relaxed);

        if self.state.is_finished_and_no_active_streams() {
            debug!("torrent finished, not re-queueing");
            pe.value_mut().set_state(PeerState::NotNeeded, peers);
            return Ok(());
        }

        pe.value_mut().set_state(PeerState::Dead, peers);

        if self.incoming {
            // do not retry incoming peers
            debug!(
                peer = handle.to_string(),
                "incoming peer died, not re-queueing"
            );
            return Ok(());
        }

        let backoff = pe.value_mut().stats.backoff.next();

        // Prevent deadlocks.
        drop(pe);

        if let Some(dur) = backoff {
            if cfg!(feature = "_disable_reconnect_test") {
                return Ok(());
            }
            self.state.clone().spawn(
                debug_span!(
                    parent: self.state.shared.span.clone(),
                    "wait_for_peer",
                    peer = ?handle,
                    duration = format!("{dur:?}")
                ),
                format!("[{}][addr={}]wait_for_peer", self.state.shared.id, handle),
                async move {
                    trace!("waiting to reconnect again");
                    tokio::time::sleep(dur).await;
                    trace!("finished waiting");
                    let should_requeue = self
                        .state
                        .peers
                        .with_peer_mut(handle, "dead_to_queued", |peer| {
                            match peer.get_state() {
                                PeerState::Dead => {
                                    peer.set_state(PeerState::Queued, &self.state.peers);
                                    true
                                }
                                // Peer reconnected (e.g. via incoming connection) while we were
                                // waiting. No need to queue - it's already connected or queued.
                                PeerState::Live(_)
                                | PeerState::Connecting(_)
                                | PeerState::Queued => {
                                    trace!(
                                        state = peer.get_state().name(),
                                        "peer is no longer dead, skipping requeue"
                                    );
                                    false
                                }
                                // Don't need this peer anymore.
                                PeerState::NotNeeded => false,
                            }
                        })
                        .unwrap_or(false);
                    if should_requeue {
                        self.state.queue_peer(handle)?;
                    }
                    Ok::<_, Error>(())
                },
            );
        } else {
            debug!("dropping peer, backoff exhausted");
            self.state.peers.drop_peer(handle);
        };
        Ok(())
    }

    /// Acquire a piece for this peer: try steal (10x) → reserve → steal (3x).
    ///
    /// Returns the piece index to download, or None if no pieces are available.
    fn acquire_next_piece(&self) -> crate::Result<Option<ValidPieceIndex>> {
        // qbt-rs: while choked only the peer's allowed fast pieces may be requested (BEP 6).
        let choked = self.is_choked();

        // Steal info to process after releasing the peer lock
        let mut steal_info: Option<(SocketAddr, ValidPieceIndex)> = None;

        let result = self
            .state
            .peers
            .with_live_mut(self.addr, "acquire_next_piece", |live| {
                let mut g = self.state.lock_write("acquire_next_piece");

                if choked && live.ext.allowed_fast.is_empty() {
                    debug!("we are choked, can't acquire piece");
                    return Ok(None);
                }
                let bf = &live.bitfield;
                let allowed_fast = &live.ext.allowed_fast;
                // Extract references to disjoint fields
                let TorrentStateLocked {
                    pieces,
                    file_priorities,
                    piece_priorities,
                    sequential,
                    picker_seed,
                    ..
                } = &mut **g;
                let pieces = pieces.as_mut().ok_or(Error::ChunkTrackerEmpty)?;
                let result = pieces.acquire_piece(AcquireRequest {
                    peer: self.addr,
                    peer_avg_time: self.counters.average_piece_download_time(),
                    priority_pieces: self.state.streams.iter_next_pieces(&self.state.lengths),
                    file_priorities,
                    file_infos: &self.state.metadata.file_infos,
                    peer_has_piece: |p| {
                        bf.get(p.get() as usize).map(|v| *v) == Some(true)
                            && (!choked || allowed_fast.contains(&p.get()))
                    },
                    can_steal: |p| {
                        !choked
                            && self.state.per_piece_locks[p.get_usize()]
                                .try_write()
                                .is_some()
                    },
                    picking: Some(crate::piece_picker::PickOptions {
                        priorities: piece_priorities,
                        availability: &self.state.peers.availability,
                        sequential: *sequential,
                        seed: *picker_seed,
                    }),
                });

                match result {
                    AcquireResult::Reserved(piece) => {
                        trace!("reserved piece {}", piece);
                        Ok(Some(piece))
                    }
                    AcquireResult::Stolen { piece, from_peer } => {
                        debug!("stole piece {} from {}", piece, from_peer);
                        // Store steal info to process after releasing peer lock to avoid deadlock
                        steal_info = Some((from_peer, piece));
                        Ok(Some(piece))
                    }
                    AcquireResult::NoneAvailable => Ok(None),
                }
            })
            .transpose()
            .map(|r| r.flatten());

        // Process steal notification outside the peer lock to avoid deadlock
        if let Some((from_peer, piece)) = steal_info {
            self.state.peers.on_steal(from_peer, self.addr, piece);
        }

        result
    }

    fn on_download_request(&self, request: Request) -> anyhow::Result<()> {
        if self.state.torrent().options.disable_upload() {
            anyhow::bail!("upload disabled, but peer requested a piece")
        }
        let fast = self.peer_supports_fast();
        // qbt-rs: with the Fast extension bad requests are rejected instead of dropping the peer
        // (libtorrent's incoming_request).
        let reject = || -> anyhow::Result<()> {
            trace!(?request, "rejecting request");
            self.tx
                .send(WriterRequest::Message(Message::RejectRequest(request)))
                .map_err(|_| anyhow::anyhow!("peer writer is gone"))
        };
        // qbt-rs: requests from peers we choke are rejected (Fast extension) or ignored (like
        // libtorrent), except for the allowed fast pieces we offered.
        if self.counters.conn_flags.load(Ordering::Relaxed)
            & peer::stats::atomic::conn_flags::LOCAL_UNCHOKED
            == 0
            && !(fast && self.take_accept_fast(request.index))
        {
            trace!(?request, "request from a choked peer");
            return if fast { reject() } else { Ok(()) };
        }
        // qbt-rs: super seeding: only the pieces we announced to this peer.
        if let Some(slots) = self
            .state
            .peers
            .with_live(self.addr, |l| l.ext.superseed)
            .flatten()
            && !slots.contains(&Some(request.index))
        {
            trace!(
                ?request,
                "request for a piece we don't super seed to this peer"
            );
            return if fast { reject() } else { Ok(()) };
        }

        let piece_index = match self.state.lengths.validate_piece_index(request.index) {
            Some(p) => p,
            None if fast => return reject(),
            None => {
                anyhow::bail!(
                    "received {:?}, but it is not a valid chunk request (piece index is invalid). Ignoring.",
                    request
                );
            }
        };

        // BitTorrent v2: peers don't request the padding at the end of a file's last piece.
        let chunk_info = match self.chunk_info_for_request(piece_index, &request) {
            Some(d) => d,
            None if fast => return reject(),
            None => {
                anyhow::bail!(
                    "received {:?}, but it is not a valid chunk request (chunk data is invalid). Ignoring.",
                    request
                );
            }
        };

        if !self
            .state
            .lock_read("is_chunk_ready_to_upload")
            .get_chunks()?
            .is_chunk_ready_to_upload(&chunk_info)
        {
            if fast {
                return reject();
            }
            anyhow::bail!(
                "got request for a chunk that is not ready to upload. chunk {:?}",
                chunk_info
            );
        }

        // qbt-rs: libtorrent's max_allowed_in_request_queue. A block asked for twice is sent once.
        let queued = self
            .state
            .peers
            .with_live_mut(self.addr, "queue upload", |l| {
                let uploads = &mut l.ext.queued_uploads;
                (uploads.len() < MAX_QUEUED_UPLOADS)
                    .then(|| (uploads.insert(chunk_info), uploads.len()))
            })
            .flatten();
        match queued {
            Some((true, queued)) => {
                if queued <= MAX_LOADED_UPLOADS {
                    self.load_for_upload(&chunk_info);
                }
                if self.upload_is_limited() {
                    self.state
                        .queue_upload((self.addr, self.tx.clone(), chunk_info))?
                } else {
                    // qbt-rs: no detour through another task.
                    self.tx.send(WriterRequest::ReadChunkRequest(chunk_info))?
                }
            }
            Some((false, _)) => trace!(?request, "request is already queued"),
            None if fast => return reject(),
            None => debug!(?request, "too many queued requests, ignoring"),
        }
        Ok(())
    }

    fn upload_is_limited(&self) -> bool {
        self.state.ratelimits.get_upload_bps().is_some()
            || self
                .state
                .shared
                .session
                .upgrade()
                .is_some_and(|s| s.ratelimits.get_upload_bps().is_some())
    }

    /// qbt-rs: tells the disk to load the part of the piece that starts with this block, unless
    /// it was told so last. Peers download whole pieces, but which one is next isn't known, so
    /// it ends with the piece.
    fn load_for_upload(&self, chunk: &ChunkInfo) {
        let lengths = &self.state.lengths;
        let start = lengths.chunk_absolute_offset(chunk);
        let piece_end = lengths.piece_offset(chunk.piece_index)
            + u64::from(lengths.piece_length(chunk.piece_index));
        let end = piece_end.min(start + UPLOAD_READ_AHEAD);
        {
            let mut last = self.read_ahead.lock();
            if last.contains(&start) {
                return;
            }
            *last = start..end;
        }
        self.state.shared.spawner.block_in_place(|| {
            let ops = self.state.file_ops();
            let mut at = start;
            while at < end {
                let len = UPLOAD_READ_STEP.min(end - at);
                ops.will_read(at, len);
                at += len;
            }
        });
    }

    /// qbt-rs: the peer doesn't want a block anymore (libtorrent's incoming_cancel). One that is
    /// being sent already still arrives.
    fn on_cancel(&self, request: Request) {
        let Some(chunk) = self
            .state
            .lengths
            .validate_piece_index(request.index)
            .and_then(|piece| self.chunk_info_for_request(piece, &request))
        else {
            debug!(?request, "invalid cancel, ignoring");
            return;
        };
        self.state
            .peers
            .with_live_mut(self.addr, "on_cancel", |l| l.drop_queued_upload(&chunk));
    }

    fn on_have(&self, have: u32) {
        self.state
            .peers
            .with_live_mut(self.addr, "on_have", |live| {
                // If bitfield wasn't allocated yet, let's do it. Some clients start empty so they never
                // send bitfields.
                if live.bitfield.is_empty() {
                    live.bitfield = make_piece_bitfield(&self.state.lengths);
                }
                match live.bitfield.get_mut(have as usize) {
                    Some(mut v) => {
                        // qbt-rs: one more peer has this piece.
                        if !*v {
                            *v = true;
                            self.state.peers.availability.inc(have as usize);
                        }
                    }
                    None => {
                        warn!(
                            id = self.state.shared.id,
                            info_hash = ?self.state.shared.info_hash,
                            addr = ?self.addr,
                            "received have {} out of range",
                            have
                        );
                        return;
                    }
                };
                trace!("updated bitfield with have={}", have);
                self.state
                    .peers
                    .update_seeder_flag(live, self.state.lengths.total_pieces() as usize);
                if live.seeder {
                    debug!("peer has full torrent");
                }
            });
        self.more_pieces_notify.notify_waiters();
        // qbt-rs: super seeding: the peer finished one of the pieces we announced to it, so it
        // gets the next one (libtorrent's incoming_have).
        let superseeded = self
            .state
            .peers
            .with_live(self.addr, |l| {
                l.ext.superseed.is_some_and(|s| s.contains(&Some(have)))
            })
            .unwrap_or(false);
        if superseeded {
            self.state.offer_super_seed_piece(self.addr, Some(have));
        }
    }

    fn on_bitfield(&self, bitfield: ByteBufOwned) -> anyhow::Result<()> {
        if bitfield.as_ref().len() != self.state.lengths.piece_bitfield_bytes() {
            anyhow::bail!(
                "dropping peer as its bitfield has unexpected size. Got {}, expected {}",
                bitfield.as_ref().len(),
                self.state.lengths.piece_bitfield_bytes(),
            );
        }
        let bf = BF::from_boxed_slice(bitfield.0.to_vec().into_boxed_slice());
        if let Some(true) = bf
            .get(..self.state.lengths.total_pieces() as usize)
            .map(|s| s.all())
        {
            debug!("peer has full torrent");
        }
        self.state
            .peers
            .update_bitfield(self.addr, bf, self.state.lengths.total_pieces() as usize);
        self.more_pieces_notify.notify_waiters();
        self.state.super_seed_fill(self.addr);
        Ok(())
    }

    async fn wait_for_any_notify(&self, notify: &Notify, check: impl Fn() -> bool) {
        loop {
            // To remove possibility of races, we first grab a token, then check
            // if we need it, and only if so, await.
            let notified = notify.notified();
            if check() {
                return;
            }
            notified.await;
        }
    }

    async fn wait_for_bitfield(&self) {
        self.wait_for_any_notify(&self.more_pieces_notify, || {
            self.state
                .peers
                .with_live(self.addr, |live| !live.bitfield.is_empty())
                .unwrap_or_default()
        })
        .await;
    }

    async fn wait_for_request_slot(&self) {
        loop {
            let Some(notify) = self.request_slots_changed() else {
                return;
            };
            let notified = notify.notified();
            if self.can_send_request() {
                return;
            }
            notified.await;
        }
    }

    // The job of this is to request chunks and also to keep peer alive.
    // The moment this ends, the peer is disconnected.
    async fn task_peer_chunk_requester(&self) -> crate::Result<()> {
        let handle = self.addr;
        self.wait_for_bitfield().await;

        let mut update_interest = {
            let mut current = false;
            move |h: &PeerHandler, new_value: bool| -> crate::Result<()> {
                if new_value != current {
                    h.tx.send(if new_value {
                        WriterRequest::Message(Message::Interested)
                    } else {
                        WriterRequest::Message(Message::NotInterested)
                    })
                    .ok()
                    .ok_or(Error::PeerTaskDead)?;
                    current = new_value;
                    h.counters
                        .set_conn_flag(peer::stats::atomic::conn_flags::INTERESTING, new_value);
                }
                Ok(())
            }
        };

        loop {
            // Registered before looking at what there is to do, so that no change is missed.
            let new_piece_notify = self.state.new_pieces_notify.notified();

            // If we have full torrent, we don't need to request more pieces.
            // However we might still need to seed them to the peer.
            if self.state.is_finished_and_no_active_streams() {
                update_interest(self, false)?;
                if self
                    .state
                    .peers
                    .is_peer_not_interested_and_has_full_torrent(
                        self.addr,
                        self.state.lengths.total_pieces() as usize,
                    )
                {
                    debug!("nothing left to do, neither of us is interested, disconnecting peer");
                    self.tx
                        .send(WriterRequest::Disconnect(Ok(())))
                        .ok()
                        .ok_or(Error::PeerTaskDead)?;
                    // wait until the receiver gets the message so that it doesn't finish with an error.
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    return Ok(());
                } else {
                    // Woken up when the selected files change. New streams and the peer's interest
                    // are looked at every 5 s.
                    let _ = tokio::time::timeout(Duration::from_secs(5), new_piece_notify).await;
                    continue;
                }
            }

            update_interest(self, true)?;
            aframe!(self.wait_for_request_slot()).await;

            // Acquire a piece using the strategy: try steal (10x) → reserve → steal (3x).
            // qbt-rs: also wake up when this peer announces a piece (e.g. a super seeder showing
            // the next one) or unchokes us, instead of waiting for the 5 s timer.
            let peer_has_new = self.more_pieces_notify.notified();
            let next = match self.acquire_next_piece()? {
                Some(next) => next,
                None => {
                    debug!("no pieces to request");
                    match aframe!(tokio::time::timeout(
                        // Half of default rw timeout not to race with it.
                        Duration::from_secs(5),
                        async {
                            tokio::select! {
                                _ = new_piece_notify => {}
                                _ = peer_has_new => {}
                            }
                        }
                    ))
                    .await
                    {
                        Ok(()) => debug!("woken up, new pieces might be available"),
                        Err(_) => debug!("woken up by sleep timer"),
                    }
                    continue;
                }
            };

            // qbt-rs: BitTorrent v2: the data of this piece may end before the piece does.
            let v2_data_len = self
                .state
                .metadata
                .info
                .v2_hashes()
                .and_then(|h| h.piece_data_len(next.get()));
            for mut chunk in self.state.lengths.iter_chunk_infos(next) {
                if let Some(data_len) = v2_data_len {
                    if chunk.offset >= data_len {
                        // Only padding: nobody sends it, it is all zeros.
                        let zeros = vec![0u8; chunk.size as usize];
                        self.store_chunk(&chunk, |state, writer| {
                            receive_chunk(state, writer, &chunk, [&zeros, &[]])
                        })
                        .await
                        .context("error filling in v2 padding")
                        .map_err(Error::Anyhow)?;
                        continue;
                    }
                    chunk.size = chunk.size.min(data_len - chunk.offset);
                }
                let request = Request {
                    index: next.get(),
                    begin: chunk.offset,
                    length: chunk.size,
                };

                // qbt-rs: the download limit is applied when data arrives (on_received_piece), not
                // here: with up to 128 requests in flight per peer, limiting requests only slowed
                // things down after the whole backlog had arrived (tens of MiB on a busy swarm).
                aframe!(self.wait_for_request_slot()).await;

                match self
                    .state
                    .peers
                    .with_live_mut(handle, "add chunk request", |live| {
                        live.add_inflight_request(chunk)
                    }) {
                    Some(true) => {}
                    Some(false) => {
                        // This request was already in-flight for this peer for this chunk.
                        // This might happen in theory, but not very likely.
                        //
                        // Example:
                        // someone stole a piece from us, and then died, the piece became "needed" again, and we reserved it
                        // all before the piece request was processed by us.
                        warn!(
                            id = self.state.shared.id,
                            info_hash = ?self.state.shared.info_hash,
                            addr = ?self.addr,
                            "we already requested {:?} previously",
                            chunk
                        );
                        continue;
                    }
                    // peer died
                    None => return Ok(()),
                };

                if self
                    .tx
                    .send(WriterRequest::Message(Message::Request(request)))
                    .is_err()
                {
                    return Ok(());
                }
            }
        }
    }

    fn on_i_am_choked(&self) -> anyhow::Result<()> {
        self.i_am_choked.store(true, Ordering::Relaxed);
        self.counters
            .set_conn_flag(peer::stats::atomic::conn_flags::REMOTE_UNCHOKED, false);
        // qbt-rs (upstream #797, libtorrent bt_peer_connection::on_choke): a peer without the
        // Fast extension discards our requests when it chokes us and won't answer them after
        // unchoking. Take them as rejected: the pieces go back to the queue (for anyone), and
        // after the unchoke new requests are sent. With the extension the peer rejects each one
        // (on_reject_request) or still answers it.
        if !self.peer_supports_fast() {
            let pieces = self
                .state
                .peers
                .with_live_mut(self.addr, "choked: forget requests", |live| {
                    live.forget_all_inflight_requests()
                })
                .unwrap_or_default();
            if !pieces.is_empty() {
                let mut released = false;
                {
                    let mut g = self.state.lock_write("choked: release pieces");
                    let tracker = g.get_pieces_mut()?;
                    for piece in pieces {
                        released |= tracker.release_piece_owned_by(piece, self.addr);
                    }
                }
                if released {
                    self.state.new_pieces_notify.notify_waiters();
                }
            }
        }
        self.notify_request_slots_changed();
        Ok(())
    }

    fn on_peer_interested(&self) {
        trace!("peer is interested");
        self.state.peers.mark_peer_interested(self.addr, true);
        self.state.super_seed_fill(self.addr);
        self.send_allowed_fast_set();
        self.state.unchoke_if_slot_free(self.addr);
    }

    fn on_i_am_unchoked(&self) {
        trace!("we are unchoked");
        self.i_am_choked.store(false, Ordering::Relaxed);
        self.counters
            .set_conn_flag(peer::stats::atomic::conn_flags::REMOTE_UNCHOKED, true);
        self.notify_request_slots_changed();
        // qbt-rs: having used up the allowed fast pieces, the requester waits for more pieces, not
        // for a request slot.
        self.more_pieces_notify.notify_waiters();
    }

    async fn on_received_piece(&self, piece: Piece<ByteBuf<'_>>) -> anyhow::Result<()> {
        let length: u32 = piece.len().try_into().context("bug")?;
        let chunk = self.received_chunk_info(piece.index, piece.begin, length)?;
        if !self.on_chunk_arrived(&chunk).await? {
            return Ok(());
        }
        let (first, second) = piece.data();
        self.store_chunk(&chunk, |state, writer| {
            receive_chunk(state, writer, &chunk, [first, second])
        })
        .await
        .with_context(|| format!("error processing received chunk {chunk:?}"))
    }

    fn received_chunk_info(
        &self,
        index: u32,
        begin: u32,
        length: u32,
    ) -> anyhow::Result<ChunkInfo> {
        let lengths = &self.state.lengths;
        let piece_index = lengths
            .validate_piece_index(index)
            .with_context(|| format!("peer sent an invalid piece {index}"))?;
        // qbt-rs: BitTorrent v2: the last block of a file comes without its padding.
        let v2_data_len = self
            .state
            .metadata
            .info
            .v2_hashes()
            .and_then(|h| h.piece_data_len(index));
        match v2_data_len {
            Some(data_len) => {
                lengths.chunk_info_from_received_data_v2(piece_index, begin, length, data_len)
            }
            None => lengths.chunk_info_from_received_data(piece_index, begin, length),
        }
        .with_context(|| {
            format!("peer sent us an invalid chunk: piece {index}, begin {begin}, length {length}")
        })
    }

    /// Applies the limits and counts a received chunk. Returns whether we want it.
    async fn on_chunk_arrived(&self, chunk: &ChunkInfo) -> anyhow::Result<bool> {
        // qbt-rs: download limits are applied here, before the next message is read, so a
        // limited torrent stops reading the socket and TCP slows the peer down (libtorrent also
        // takes bandwidth quota before reading from the socket).
        if let Some(len) = NonZeroU32::new(chunk.size) {
            self.state.ratelimits.prepare_for_download(len).await?;
            if let Some(session) = self.state.torrent().session.upgrade()
                && self.state.session_limits_apply(&session, self.addr)
            {
                session.ratelimits.prepare_for_download(len).await?;
            }
        }

        // Peer chunk/byte counters.
        let len = u64::from(chunk.size);
        self.counters
            .fetched_bytes
            .fetch_add(len, Ordering::Relaxed);
        self.counters.fetched_chunks.fetch_add(1, Ordering::Relaxed);

        let session_counters = &self.state.session_stats.counters;
        let is_wanted = self
            .state
            .peers
            .with_live_mut(self.addr, "inflight_requests.remove", |h| {
                match h.remove_inflight_request(chunk) {
                    RemoveInflightRequestResult::Expected => Ok(true),
                    RemoveInflightRequestResult::LateCanceled => {
                        trace!(?chunk, "peer sent us a chunk we did not ask for");
                        // qbt-rs: a block we no longer wanted is wasted.
                        session_counters
                            .wasted_bytes
                            .fetch_add(len, Ordering::Relaxed);
                        Ok(false)
                    }
                    RemoveInflightRequestResult::Unexpected => anyhow::bail!(
                        "peer sent us a piece we did not ask. Inflight requests: {:?}. Got: {:?}",
                        h.inflight_requests_debug(),
                        chunk,
                    ),
                }
            })
            .context("peer not found")??;

        if is_wanted {
            // This one is used to calculate download speed.
            self.state
                .stats
                .fetched_bytes
                .fetch_add(len, Ordering::Relaxed);
            session_counters
                .fetched_bytes
                .fetch_add(len, Ordering::Relaxed);
        }
        Ok(is_wanted)
    }

    /// qbt-rs: keeps a chunk of a piece we are downloading, and has it hashed and written when there
    /// is enough of it.
    /// `store` is given what `receive_chunk` needs.
    async fn store_chunk(
        &self,
        chunk: &ChunkInfo,
        store: impl FnOnce(&TorrentStateLive, &Arc<SharedPieceWriter>) -> anyhow::Result<u32>,
    ) -> anyhow::Result<()> {
        let spawner = &self.state.shared.spawner;
        piece_writer::wait_for_disk(spawner.disk_stats()).await;
        let piece = chunk.piece_index;
        let last = self.last_writer.lock().clone();
        let writer = match last {
            Some((p, w)) if p == piece => w.upgrade().filter(|w| !w.is_abandoned()),
            _ => None,
        };
        let writer = match writer {
            Some(writer) => Some(writer),
            None => inflight_writer(&self.state, self.addr, piece)?,
        };
        let Some(writer) = writer else {
            debug!(%piece, "the piece was stolen or completed by someone else, ignoring");
            self.state
                .session_stats
                .counters
                .wasted_bytes
                .fetch_add(u64::from(chunk.size), Ordering::Relaxed);
            return Ok(());
        };
        *self.last_writer.lock() = Some((piece, Arc::downgrade(&writer)));

        let ready = store(&self.state, &writer)?;
        if ready == 0 {
            return Ok(());
        }
        let (state, addr, counters) = (self.state.clone(), self.addr, self.counters.clone());
        let work = move || work_on_piece(&state, addr, &counters, piece, &writer);
        if ready < MIN_WORK_IN_BACKGROUND {
            return spawner.block_in_place_with_semaphore(work).await;
        }
        let (semaphore, failed) = (spawner.semaphore(), self.work_failed.clone());
        let job = spawner.disk_stats().queue();
        tokio::spawn(async move {
            let Ok(_permit) = semaphore.acquire().await else {
                return;
            };
            let work = move || {
                let _running = job.start();
                work()
            };
            if let Ok(Err(e)) = tokio::task::spawn_blocking(work).await {
                let _ = failed.send(e);
            }
        });
        Ok(())
    }

    /// qbt-rs: answers a BEP 52 hash request from the piece layers we have (layers below the
    /// piece layer would have to be read from disk; those, and anything invalid, get a "hash
    /// reject", like libtorrent does).
    fn on_hash_request(&self, request: peer_binary_protocol::HashRequest) -> anyhow::Result<()> {
        let hashes = self.state.metadata.info.v2_hashes().and_then(|h| {
            h.get_hashes(
                &request.pieces_root,
                request.base,
                request.index,
                request.count,
                request.proof_layers,
            )
        });
        // The answer has to fit in one message buffer.
        let max_hashes =
            (peer_binary_protocol::MAX_MSG_LEN - 5 - peer_binary_protocol::HashRequest::LEN) / 32;
        let reply = match hashes {
            Some(hashes) if hashes.len() <= max_hashes => {
                WriterRequest::Hashes(request, hashes.concat().into())
            }
            _ => {
                debug!(?request, "rejecting hash request");
                WriterRequest::Message(Message::HashReject(request))
            }
        };
        self.tx
            .send(reply)
            .context("error answering hash request: channel closed")?;
        Ok(())
    }

    fn send_metadata_piece(&self, piece_id: u32) -> anyhow::Result<()> {
        let data = &self.state.metadata.info_bytes;
        let metadata_size = data.len();
        if metadata_size == 0 {
            anyhow::bail!("peer requested for info metadata but we don't have it")
        }
        let total_pieces: usize = (metadata_size as u64)
            .div_ceil(CHUNK_SIZE as u64)
            .try_into()?;

        if piece_id as usize >= total_pieces {
            bail!("piece out of bounds")
        }

        let offset = piece_id * CHUNK_SIZE;
        let end = (offset + CHUNK_SIZE).min(data.len().try_into()?);
        let total_size: u32 = data
            .len()
            .try_into()
            .context("can't send metadata: len doesn't fit into u32")?;
        let data = data.slice(offset as usize..end as usize);

        self.tx
            .send(WriterRequest::UtMetadata(UtMetadata::Data(
                UtMetadataData::from_bytes(piece_id, total_size, data.into()),
            )))
            .context("error sending UtMetadata: channel closed")?;
        Ok(())
    }

    fn on_pex_message(&self, msg: UtPex<ByteBuf<'_>>) {
        // qbt-rs: not the "dropped" ones, the sender lost its connection to those (libtorrent
        // doesn't add them either).
        for peer in msg.added_peers() {
            self.state
                .shared
                .peer_sources
                .mark(peer.addr, crate::peer_source::FROM_PEX);
            if let Err(e) = self.state.add_peer_if_not_seen(peer.addr) {
                debug!(?peer, "failed to add peer: {e:#}");
                return;
            }
        }
    }

    fn is_choked(&self) -> bool {
        self.i_am_choked.load(Ordering::Relaxed)
    }

    // qbt-rs: Fast extension (BEP 6) helpers.

    fn peer_supports_fast(&self) -> bool {
        self.state
            .peers
            .with_live(self.addr, |l| l.supports_fast)
            .unwrap_or(false)
    }

    fn require_fast(&self, what: &str) -> anyhow::Result<()> {
        // BEP 6: a peer receiving a fast extension message without the extension MUST close.
        if !self.peer_supports_fast() {
            anyhow::bail!("peer sent \"{what}\" without the fast extension");
        }
        Ok(())
    }

    fn on_have_all_or_none(&self, all: bool) -> anyhow::Result<()> {
        self.require_fast(if all { "have all" } else { "have none" })?;
        let total = self.state.lengths.total_pieces() as usize;
        let mut bf = make_piece_bitfield(&self.state.lengths);
        if all && let Some(s) = bf.get_mut(..total) {
            s.fill(true);
        }
        self.state.peers.update_bitfield(self.addr, bf, total);
        self.more_pieces_notify.notify_waiters();
        self.state.super_seed_fill(self.addr);
        Ok(())
    }

    /// The peer won't send a block we asked for: give the piece back so it can be fetched again
    /// (from anyone), and cancel the rest of it.
    fn on_reject_request(&self, request: Request) -> anyhow::Result<()> {
        self.require_fast("reject request")?;
        let Some(piece) = self.state.lengths.validate_piece_index(request.index) else {
            debug!(?request, "invalid reject, ignoring");
            return Ok(());
        };
        let Some(chunk) = self.chunk_info_for_request(piece, &request) else {
            debug!(?request, "invalid reject, ignoring");
            return Ok(());
        };
        let choked = self.is_choked();
        let ours = self
            .state
            .peers
            .with_live_mut(self.addr, "on_reject_request", |live| {
                // A choked peer that rejects an allowed fast piece won't serve it: don't ask
                // for it again until it unchokes us (libtorrent's incoming_reject_request).
                if choked {
                    live.ext.allowed_fast.retain(|p| *p != request.index);
                }
                live.forget_inflight_request(&chunk)
            })
            .unwrap_or(false);
        if !ours {
            // E.g. the answer to a cancel we sent.
            trace!(?request, "reject for a request we don't have in flight");
            return Ok(());
        }
        let released = self
            .state
            .lock_write("on_reject_request")
            .get_pieces_mut()?
            .release_piece_owned_by(piece, self.addr);
        self.state
            .peers
            .with_live_mut(self.addr, "cancel rejected piece", |live| {
                live.cancel_inflight_requests_for_piece(piece)
            });
        if released {
            self.state.new_pieces_notify.notify_waiters();
        }
        Ok(())
    }

    fn on_allowed_fast(&self, index: u32) -> anyhow::Result<()> {
        self.require_fast("allowed fast")?;
        let Some(piece) = self.state.lengths.validate_piece_index(index) else {
            debug!(index, "allowed fast for an invalid piece, ignoring");
            return Ok(());
        };
        let have = self
            .state
            .lock_read("on_allowed_fast")
            .get_chunks()?
            .get_have_pieces()
            .as_slice()
            .get(piece.get_usize())
            .is_some_and(|b| *b);
        if have {
            return Ok(());
        }
        self.state
            .peers
            .with_live_mut(self.addr, "on_allowed_fast", |live| {
                if live.ext.allowed_fast.len() < crate::fast_extension::MAX_ALLOWED_FAST_RECEIVED
                    && !live.ext.allowed_fast.contains(&index)
                {
                    live.ext.allowed_fast.push(index);
                }
            });
        self.notify_request_slots_changed();
        self.more_pieces_notify.notify_waiters();
        Ok(())
    }

    /// Whether the choking peer allowed us a piece that it has and we still need.
    fn has_allowed_fast_to_request(&self) -> bool {
        let Some(candidates) = self.state.peers.with_live(self.addr, |l| {
            l.ext
                .allowed_fast
                .iter()
                .copied()
                .filter(|p| l.bitfield.get(*p as usize).is_some_and(|b| *b))
                .collect::<Vec<_>>()
        }) else {
            return false;
        };
        if candidates.is_empty() {
            return false;
        }
        let g = self.state.lock_read("has_allowed_fast_to_request");
        let Ok(chunks) = g.get_chunks() else {
            return false;
        };
        let have = chunks.get_have_pieces();
        candidates
            .iter()
            .any(|p| !have.as_slice().get(*p as usize).is_some_and(|b| *b))
    }

    /// Sends our allowed fast set the first time the peer says it is interested (libtorrent
    /// defers it until then and skips pieces the peer has and peers that are seeds).
    fn send_allowed_fast_set(&self) {
        if self.state.torrent().options.disable_upload() {
            return;
        }
        let set = crate::fast_extension::allowed_fast_set(
            self.addr.ip(),
            &self.state.shared.info_hash,
            self.state.lengths.total_pieces(),
            crate::fast_extension::ALLOWED_FAST_SET_SIZE,
        );
        self.state
            .peers
            .with_live_mut(self.addr, "send_allowed_fast_set", |live| {
                // libtorrent sends no allowed fast set while super seeding.
                if !live.supports_fast
                    || live.sent_allowed_fast
                    || live.seeder
                    || live.ext.superseed.is_some()
                {
                    return;
                }
                live.sent_allowed_fast = true;
                for piece in set {
                    if live.bitfield.get(piece as usize).is_some_and(|b| *b) {
                        continue;
                    }
                    if live
                        .tx
                        .send(WriterRequest::Message(Message::AllowedFast(piece)))
                        .is_err()
                    {
                        return;
                    }
                    live.ext.accept_fast.push((piece, 0));
                }
            });
    }

    /// A choked peer requests a block of `index`: allowed if it is one of the allowed fast pieces
    /// we offered and it hasn't fetched it about 3 times already (libtorrent).
    fn take_accept_fast(&self, index: u32) -> bool {
        let limit = crate::fast_extension::ALLOWED_FAST_BLOCK_FACTOR
            * self.state.lengths.default_chunks_per_piece();
        self.state
            .peers
            .with_live_mut(self.addr, "take_accept_fast", |live| {
                match live.ext.accept_fast.iter_mut().find(|(p, _)| *p == index) {
                    Some((_, served)) if *served < limit => {
                        *served += 1;
                        true
                    }
                    _ => false,
                }
            })
            .unwrap_or(false)
    }

    fn chunk_info_for_request(
        &self,
        piece: ValidPieceIndex,
        request: &Request,
    ) -> Option<ChunkInfo> {
        let v2_data_len = self
            .state
            .metadata
            .info
            .v2_hashes()
            .and_then(|h| h.piece_data_len(piece.get()));
        match v2_data_len {
            Some(data_len) => self.state.lengths.chunk_info_from_received_data_v2(
                piece,
                request.begin,
                request.length,
                data_len,
            ),
            None => self.state.lengths.chunk_info_from_received_data(
                piece,
                request.begin,
                request.length,
            ),
        }
    }

    fn can_send_request(&self) -> bool {
        // qbt-rs: a choked peer may still serve its allowed fast pieces (BEP 6).
        if self.is_choked() && !self.has_allowed_fast_to_request() {
            return false;
        }
        self.state
            .peers
            .with_live(self.addr, |live| live.has_request_slot())
            .unwrap_or(false)
    }

    fn request_slots_changed(&self) -> Option<Arc<Notify>> {
        self.state
            .peers
            .with_live(self.addr, |live| live.request_slots_changed())
    }

    fn notify_request_slots_changed(&self) {
        if let Some(notify) = self.request_slots_changed() {
            notify.notify_waiters();
        }
    }
}

/// qbt-rs: libtorrent's `is_local` (ip_helpers.cpp): private, link-local, loopback and CGNAT IPv4;
/// loopback, link-local, site-local and unique local IPv6.
fn is_local_network(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(a) => {
            let ip = u32::from(a);
            (ip & 0xff00_0000) == 0x0a00_0000
                || (ip & 0xfff0_0000) == 0xac10_0000
                || (ip & 0xffff_0000) == 0xc0a8_0000
                || (ip & 0xffff_0000) == 0xa9fe_0000
                || (ip & 0xff00_0000) == 0x7f00_0000
                || (ip & 0xffc0_0000) == 0x6440_0000
        }
        IpAddr::V6(a) => {
            let s = a.segments();
            a.is_loopback()
                || (s[0] & 0xffc0) == 0xfe80
                || (s[0] & 0xffc0) == 0xfec0
                || (s[0] & 0xfe00) == 0xfc00
        }
    }
}

fn format_peer_client_name(value: &ByteBuf<'_>) -> Option<String> {
    let client_name = String::from_utf8_lossy(value.as_ref()).trim().to_string();
    if client_name.is_empty() {
        return None;
    }

    Some(client_name)
}

#[cfg(test)]
mod local_network_tests {
    use super::is_local_network;

    #[test]
    fn libtorrent_is_local() {
        for ip in [
            "10.1.2.3",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.1",
            "169.254.0.1",
            "127.0.0.1",
            "100.64.0.1",
            "::1",
            "fe80::1",
            "fec0::1",
            "fd00::1",
            "::ffff:192.168.0.2",
        ] {
            assert!(is_local_network(ip.parse().unwrap()), "{ip}");
        }
        for ip in [
            "8.8.8.8",
            "172.32.0.1",
            "100.128.0.1",
            "2001:db8::1",
            "::ffff:8.8.8.8",
        ] {
            assert!(!is_local_network(ip.parse().unwrap()), "{ip}");
        }
    }
}
