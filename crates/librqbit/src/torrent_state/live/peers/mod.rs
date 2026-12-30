// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-22: piece availability
// (PeerStates::availability), kept in sync with live peers' bitfields.
//   - 2026-12-28: a dead peer that a tracker, DHT or PEX names again is retried after a minute
//     instead of waiting out its whole backoff (upstream #363, libtorrent's min_reconnect_time).
//   - 2026-12-29: the peer table is bounded (make_room_for).
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{collections::HashSet, net::SocketAddr, sync::Arc};

use dashmap::DashMap;
use librqbit_core::lengths::ValidPieceIndex;
use parking_lot::RwLock;

use crate::{
    Error,
    torrent_state::utils::{TimedExistence, atomic_inc},
    type_aliases::{BF, PeerHandle},
};

use self::stats::{AggregatePeerStats, AggregatePeerStatsAtomic};

use super::peer::{LivePeerState, Peer, PeerRx, PeerState, PeerTx};

/// qbt-rs: how long a dead peer waits at least before a source naming it again gets it retried
/// (libtorrent's min_reconnect_time).
const MIN_RECONNECT_TIME: std::time::Duration = std::time::Duration::from_secs(60);

/// qbt-rs: the most peers a torrent remembers (libtorrent's max_peerlist_size). Every incoming
/// connection comes from a new port, so without a bound a torrent seeded for weeks only grows.
pub(crate) const MAX_KNOWN_PEERS: usize = 3000;

pub mod stats;

/// qbt-rs: the default is 4 shards per CPU thread, 8 KiB of empty tables for every running
/// torrent on a 16-thread machine. A torrent's peers don't need that many, and most have none.
pub(crate) fn new_peer_table() -> DashMap<PeerHandle, Peer> {
    DashMap::with_shard_amount(4)
}

pub(crate) struct PeerStates {
    pub session_stats: Arc<AggregatePeerStatsAtomic>,

    // This keeps track of live addresses we connected to, for PEX.
    pub live_outgoing_peers: RwLock<HashSet<PeerHandle>>,
    pub stats: AggregatePeerStatsAtomic,
    pub states: DashMap<PeerHandle, Peer>,
    /// qbt-rs: how many live peers have each piece (rarest-first picking, availability).
    /// Kept in sync on every change of a live peer's bitfield and on live state transitions.
    pub availability: crate::piece_picker::PieceAvailability,
    /// qbt-rs: marked when a peer connects or disconnects.
    pub marks: Arc<crate::torrent_marks::TorrentMarks>,
}

impl Drop for PeerStates {
    fn drop(&mut self) {
        for (_, p) in std::mem::take(&mut self.states).into_iter() {
            p.destroy(self);
        }
    }
}

impl PeerStates {
    pub fn stats(&self) -> AggregatePeerStats {
        self.stats.snapshot()
    }

    /// qbt-rs: when the table is full, forget the peers that are of least use to make room for
    /// `addr`: disconnected ones, first those that called us and whose address can't be connected
    /// to, then the ones dead for longest. Returns whether there is room (or `addr` is known).
    pub fn make_room_for(&self, addr: SocketAddr) -> bool {
        if self.states.len() < MAX_KNOWN_PEERS || self.states.contains_key(&addr) {
            return true;
        }
        let idle = |p: &Peer| matches!(p.get_state(), PeerState::Dead | PeerState::NotNeeded);
        let mut candidates: Vec<_> = self
            .states
            .iter()
            .filter(|e| idle(e.value()))
            .map(|e| {
                let p = e.value();
                let connectable = p.outgoing_address == Some(*e.key());
                // None (not dead, just not needed) goes last.
                let dead_since = p.stats.dead_since;
                ((connectable, dead_since.is_none(), dead_since), *e.key())
            })
            .collect();
        candidates.sort_unstable_by_key(|(key, _)| *key);
        let mut removed = 0usize;
        for (_, addr) in candidates.into_iter().take(MAX_KNOWN_PEERS / 10) {
            if let Some((_, p)) = self.states.remove_if(&addr, |_, p| idle(p)) {
                p.destroy(self);
                removed += 1;
            }
        }
        removed > 0
    }

    pub fn add_if_not_seen(&self, addr: SocketAddr) -> Option<PeerHandle> {
        use dashmap::mapref::entry::Entry;
        if !self.make_room_for(addr) {
            return None;
        }
        match self.states.entry(addr) {
            Entry::Occupied(mut occ) => {
                // qbt-rs (upstream #363): after the network was down for a while every peer has
                // failed a few times, and the backoff (x6 each time) keeps them dead for many
                // minutes. A source naming the peer again is a hint that it is reachable, like
                // libtorrent's peer_list::add_peer giving a peer from the tracker another try;
                // libtorrent waits min_reconnect_time (60 s) between attempts.
                let peer = occ.get_mut();
                let waited_enough = peer
                    .stats
                    .dead_since
                    .is_some_and(|t| t.elapsed() >= MIN_RECONNECT_TIME);
                if matches!(peer.get_state(), PeerState::Dead)
                    && waited_enough
                    && peer.outgoing_address == Some(addr)
                {
                    peer.set_state(PeerState::Queued, self);
                    return Some(addr);
                }
                None
            }
            Entry::Vacant(vac) => {
                vac.insert(Peer::new_with_outgoing_address(addr));
                atomic_inc(&self.stats.queued);
                atomic_inc(&self.session_stats.queued);

                atomic_inc(&self.stats.seen);
                atomic_inc(&self.session_stats.seen);
                Some(addr)
            }
        }
    }
    pub fn with_peer<R>(&self, addr: PeerHandle, f: impl FnOnce(&Peer) -> R) -> Option<R> {
        self.states.get(&addr).map(|e| f(e.value()))
    }

    pub fn with_peer_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut Peer) -> R,
    ) -> Option<R> {
        use crate::torrent_state::utils::timeit;
        timeit(reason, || self.states.get_mut(&addr))
            .map(|e| f(TimedExistence::new(e, reason).value_mut()))
    }

    pub fn with_live<R>(&self, addr: PeerHandle, f: impl FnOnce(&LivePeerState) -> R) -> Option<R> {
        self.with_peer(addr, |peer| peer.get_live().map(f))
            .flatten()
    }

    pub fn with_live_mut<R>(
        &self,
        addr: PeerHandle,
        reason: &'static str,
        f: impl FnOnce(&mut LivePeerState) -> R,
    ) -> Option<R> {
        self.with_peer_mut(addr, reason, |peer| peer.get_live_mut().map(f))
            .flatten()
    }

    /// qbt-rs: to be called after a live peer was added or removed.
    pub(crate) fn live_peers_changed(&self) {
        self.marks.changed.set();
        self.marks.transfers.set();
    }

    pub fn drop_peer(&self, handle: PeerHandle) -> Option<Peer> {
        let p = self.states.remove(&handle).map(|r| r.1)?;
        let s = p.get_state();
        self.stats.dec(s);
        self.session_stats.dec(s);
        self.live_peers_changed();

        Some(p)
    }

    pub fn is_peer_not_interested_and_has_full_torrent(
        &self,
        handle: PeerHandle,
        total_pieces: usize,
    ) -> bool {
        self.with_live(handle, |live| {
            !live.peer_interested && live.has_full_torrent(total_pieces)
        })
        .unwrap_or(false)
    }

    pub fn mark_peer_interested(&self, handle: PeerHandle, is_interested: bool) -> Option<bool> {
        self.with_live_mut(handle, "mark_peer_interested", |live| {
            let prev = live.peer_interested;
            live.peer_interested = is_interested;
            prev
        })
    }

    pub fn update_bitfield(
        &self,
        handle: PeerHandle,
        bitfield: BF,
        total_pieces: usize,
    ) -> Option<()> {
        self.with_live_mut(handle, "update_bitfield", |live| {
            self.availability.remove(&live.bitfield);
            self.availability.add(&bitfield);
            live.bitfield = bitfield;
            self.update_seeder_flag(live, total_pieces);
        })
    }

    // Recompute the cached "this peer has the full torrent" flag after its bitfield
    // changed, keeping the aggregate seeder counters in sync. Must be called on every
    // bitfield change of a live peer.
    pub fn update_seeder_flag(&self, live: &mut LivePeerState, total_pieces: usize) {
        let seeder = live.has_full_torrent(total_pieces);
        if seeder == live.seeder {
            return;
        }
        live.seeder = seeder;
        self.stats.seeder_flag_changed(seeder);
        self.session_stats.seeder_flag_changed(seeder);
    }

    pub fn mark_peer_connecting(&self, h: PeerHandle) -> crate::Result<(PeerRx, PeerTx)> {
        let rx = self
            .with_peer_mut(h, "mark_peer_connecting", |peer| {
                peer.idle_to_connecting(self)
                    .ok_or(Error::BugInvalidPeerState)
            })
            .ok_or(Error::BugPeerNotFound)??;
        Ok(rx)
    }

    pub fn reset_peer_backoff(&self, handle: PeerHandle) {
        self.with_peer_mut(handle, "reset_peer_backoff", |p| {
            p.stats.reset_backoff();
        });
    }

    pub fn mark_peer_not_needed(&self, handle: PeerHandle) -> Option<PeerState> {
        let prev = self.with_peer_mut(handle, "mark_peer_not_needed", |peer| {
            peer.set_not_needed(self)
        })?;
        Some(prev)
    }

    pub(crate) fn on_steal(
        &self,
        from_peer: SocketAddr,
        to_peer: SocketAddr,
        stolen_idx: ValidPieceIndex,
    ) {
        self.with_peer(to_peer, |p| {
            atomic_inc(&p.stats.counters.times_i_stole);
        });
        self.with_peer(from_peer, |p| {
            atomic_inc(&p.stats.counters.times_stolen_from_me);
        });
        self.stats.inc_steals();
        self.session_stats.inc_steals();

        self.with_live_mut(from_peer, "send_cancellations", |live| {
            live.cancel_inflight_requests_for_piece(stolen_idx);
        });
    }
}

#[cfg(test)]
mod tests {
    use librqbit_core::hash_id::Id20;

    use super::*;
    use crate::stream_connect::ConnectionKind;

    const TOTAL_PIECES: usize = 8;

    fn full_bitfield() -> BF {
        BF::from_boxed_slice(vec![0xffu8; 1].into_boxed_slice())
    }

    fn empty_bitfield() -> BF {
        BF::from_boxed_slice(vec![0u8; 1].into_boxed_slice())
    }

    fn make_peer_states() -> PeerStates {
        PeerStates {
            session_stats: Default::default(),
            live_outgoing_peers: Default::default(),
            stats: Default::default(),
            states: new_peer_table(),
            availability: Default::default(),
            marks: Default::default(),
        }
    }

    // Returns the peer handle, keeping the receiving end of the peer channel alive.
    fn add_live_peer(peers: &PeerStates, addr: &str) -> (PeerHandle, PeerRx) {
        let addr: SocketAddr = addr.parse().unwrap();
        peers.add_if_not_seen(addr).unwrap();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        peers
            .with_peer_mut(addr, "test", |peer| {
                peer.incoming_connection(Id20::default(), tx, peers, ConnectionKind::Tcp)
            })
            .unwrap()
            .unwrap();
        (addr, rx)
    }

    // qbt-rs: the table is bounded: disconnected peers make room for new ones, others stay.
    #[test]
    fn full_table_forgets_disconnected_peers() {
        let peers = make_peer_states();
        let addr = |i: usize| {
            let [a, b, c, d] = (0x0a00_0000 + u32::try_from(i).unwrap()).to_be_bytes();
            SocketAddr::from(([a, b, c, d], 6881))
        };
        for i in 0..MAX_KNOWN_PEERS {
            assert!(peers.add_if_not_seen(addr(i)).is_some());
        }
        let new: SocketAddr = "192.0.2.1:6881".parse().unwrap();
        assert_eq!(peers.add_if_not_seen(new), None, "everyone is queued");

        for i in 0..10 {
            peers.with_peer_mut(addr(i), "test", |p| p.set_state(PeerState::Dead, &peers));
        }
        assert_eq!(peers.add_if_not_seen(new), Some(new));
        assert_eq!(peers.states.len(), MAX_KNOWN_PEERS - 10 + 1);
        assert_eq!(peers.stats().dead, 0);
        assert_eq!(peers.stats().queued as usize, peers.states.len());
    }

    // qbt-rs (upstream #363): a dead peer named again by a source is queued once it has waited
    // a minute, not before.
    #[test]
    fn dead_peer_named_again_is_retried_after_a_minute() {
        let peers = make_peer_states();
        let addr: SocketAddr = "192.0.2.1:6881".parse().unwrap();
        assert_eq!(peers.add_if_not_seen(addr), Some(addr));
        peers.with_peer_mut(addr, "test", |p| p.set_state(PeerState::Dead, &peers));
        assert_eq!(peers.add_if_not_seen(addr), None, "just died: wait");

        let long_ago = std::time::Instant::now() - MIN_RECONNECT_TIME;
        peers.with_peer_mut(addr, "test", |p| p.stats.dead_since = Some(long_ago));
        assert_eq!(peers.add_if_not_seen(addr), Some(addr));
        assert!(
            peers
                .with_peer(addr, |p| matches!(p.get_state(), PeerState::Queued))
                .unwrap()
        );
        assert_eq!(peers.add_if_not_seen(addr), None, "already queued");
        assert_eq!(peers.stats().queued, 1, "counted once");
        assert_eq!(peers.stats().dead, 0);
    }

    fn live_seeders(peers: &PeerStates) -> (u32, u32) {
        (
            peers.stats().live_seeders,
            peers.session_stats.snapshot().live_seeders,
        )
    }

    #[test]
    fn full_bitfield_counts_as_seeder_and_is_uncounted_on_disconnect() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        assert_eq!(live_seeders(&peers), (0, 0));

        peers
            .update_bitfield(addr, empty_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));

        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        // Repeated updates must not double-count.
        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers.drop_peer(addr).unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));
    }

    #[test]
    fn bitfield_completed_piece_by_piece_counts_as_seeder() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        peers
            .update_bitfield(addr, empty_bitfield(), TOTAL_PIECES)
            .unwrap();

        for piece in 0..TOTAL_PIECES {
            peers
                .with_live_mut(addr, "test", |live| {
                    *live.bitfield.get_mut(piece).unwrap() = true;
                    peers.update_seeder_flag(live, TOTAL_PIECES);
                })
                .unwrap();
            let expected = u32::from(piece == TOTAL_PIECES - 1);
            assert_eq!(live_seeders(&peers), (expected, expected));
        }
    }

    #[test]
    fn seeder_is_uncounted_when_peer_leaves_live_state() {
        let peers = make_peer_states();
        let (addr, _rx) = add_live_peer(&peers, "127.0.0.1:1234");
        peers
            .update_bitfield(addr, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers.mark_peer_not_needed(addr).unwrap();
        assert_eq!(live_seeders(&peers), (0, 0));
    }

    #[test]
    fn seeders_are_counted_per_peer() {
        let peers = make_peer_states();
        let (a, _rx_a) = add_live_peer(&peers, "127.0.0.1:1234");
        let (b, _rx_b) = add_live_peer(&peers, "127.0.0.1:1235");

        peers
            .update_bitfield(a, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        peers
            .update_bitfield(b, empty_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));

        peers
            .update_bitfield(b, full_bitfield(), TOTAL_PIECES)
            .unwrap();
        assert_eq!(live_seeders(&peers), (2, 2));

        peers.drop_peer(a).unwrap();
        assert_eq!(live_seeders(&peers), (1, 1));
    }
}
