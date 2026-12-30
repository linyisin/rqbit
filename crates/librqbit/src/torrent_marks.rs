// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-31: which torrents changed since
// someone last looked, as libtorrent's `m_torrent_lists[torrent_state_updates]` (the source of
// `post_torrent_updates`). With thousands of torrents, looking at each of them every second is most
// of what an idle client does.
// Licensed under Apache-2.0 like the rest of rqbit.

use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

use parking_lot::Mutex;

use crate::session::TorrentId;

/// The marked torrents of a session, each of them once.
#[derive(Default)]
pub(crate) struct MarkedTorrents {
    ids: Mutex<Vec<TorrentId>>,
}

impl MarkedTorrents {
    pub fn is_empty(&self) -> bool {
        self.ids.lock().is_empty()
    }

    /// The caller has to [`clear`](Mark::clear) the marks before it looks at the torrents.
    pub fn take(&self) -> Vec<TorrentId> {
        std::mem::take(&mut *self.ids.lock())
    }
}

/// One torrent's place in a [`MarkedTorrents`].
#[derive(Default)]
pub(crate) struct Mark {
    id: TorrentId,
    marked: AtomicBool,
    all: Arc<MarkedTorrents>,
}

impl Mark {
    fn new(id: TorrentId, all: &Arc<MarkedTorrents>) -> Self {
        Self {
            id,
            marked: AtomicBool::new(false),
            all: all.clone(),
        }
    }

    /// To be called after the change, or while a lock is held that the reader needs too.
    pub fn set(&self) {
        if !self.marked.swap(true, Ordering::AcqRel) {
            self.all.ids.lock().push(self.id);
        }
    }

    pub fn clear(&self) {
        self.marked.swap(false, Ordering::AcqRel);
    }
}

#[derive(Default)]
pub(crate) struct TorrentMarks {
    /// Something of `TorrentActivity` changed, except for transferred bytes: a torrent with peers
    /// or web seeds has to be looked at anyway.
    pub changed: Mark,
    /// May transfer something: its speed has to be sampled.
    pub transfers: Mark,
}

/// The session's side of [`TorrentMarks`].
#[derive(Default)]
pub(crate) struct SessionMarks {
    pub changed: Arc<MarkedTorrents>,
    pub transfers: Arc<MarkedTorrents>,
}

impl SessionMarks {
    pub fn for_torrent(&self, id: TorrentId) -> Arc<TorrentMarks> {
        Arc::new(TorrentMarks {
            changed: Mark::new(id, &self.changed),
            transfers: Mark::new(id, &self.transfers),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_torrent_is_listed_once_until_it_is_looked_at() {
        let session = SessionMarks::default();
        let (a, b) = (session.for_torrent(1), session.for_torrent(2));
        a.changed.set();
        a.changed.set();
        b.transfers.set();
        assert_eq!(session.changed.take(), [1]);
        assert_eq!(session.transfers.take(), [2]);
        // Listed, but not looked at yet: that look will see this change too.
        a.changed.set();
        assert!(session.changed.take().is_empty());
        a.changed.clear();
        a.changed.set();
        assert_eq!(session.changed.take(), [1]);
    }
}
