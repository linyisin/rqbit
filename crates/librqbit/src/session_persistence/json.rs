// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-17:
//   - persist the current output folder (it can change with Session::move_storage).
//   - 2026-12-28: counts bitfield writes in flight, so Session::stop can wait for them (upstream
//     #735).
//   - 2026-12-29: every file is written next to its final name, synced and renamed, so a crash
//     or power cut can't leave half a .torrent or session.json. Restoring a session doesn't
//     rewrite what is already stored, and concurrent changes share one write of session.json.
//   - 2026-12-29: tracker tiers are stored; an update that comes after a torrent was deleted
//     does not bring it back.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{
    any::TypeId,
    collections::HashMap,
    path::{Path, PathBuf},
    sync::atomic::{AtomicU64, AtomicUsize, Ordering},
};

use crate::{
    api::TorrentIdOrHash,
    bitv::{BitV, DiskBackedBitV, PendingFlushes},
    bitv_factory::BitVFactory,
    session::TorrentId,
    spawn_utils::BlockingSpawner,
    storage::filesystem::FilesystemStorageFactory,
    torrent_state::ManagedTorrentHandle,
    type_aliases::BF,
};
use anyhow::{Context, bail};
use async_trait::async_trait;
use futures::{StreamExt, stream::BoxStream};
use itertools::Itertools;
use librqbit_core::Id20;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tracing::{debug, trace, warn};

use super::{SerializedTorrent, SessionPersistenceStore};

#[derive(Serialize, Deserialize, Default)]
struct SerializedSessionDatabase {
    torrents: HashMap<usize, SerializedTorrent>,
}

pub struct JsonSessionPersistenceStore {
    output_folder: PathBuf,
    db_filename: PathBuf,
    db_content: tokio::sync::RwLock<SerializedSessionDatabase>,
    // IDs must be allocated atomically, as torrents are only inserted into db_content
    // after next_id() returns, so concurrent adds would otherwise get the same ID.
    next_id: AtomicUsize,
    spawner: BlockingSpawner,
    /// qbt-rs: bitfield writes queued and not done yet (BitVFactory::wait_flushed).
    pending_flushes: std::sync::Arc<PendingFlushes>,
    /// qbt-rs: how many changes were made to db_content, and how many of them are on disk.
    changes: AtomicU64,
    flushed: tokio::sync::Mutex<u64>,
}

/// qbt-rs: replaces `path` with `content`: afterwards (also after a crash) it has either the old
/// content or all of the new one.
async fn write_atomically(path: &Path, content: &[u8]) -> anyhow::Result<()> {
    let mut tmp = path.as_os_str().to_owned();
    tmp.push(".tmp");
    let write = async {
        let mut f = tokio::fs::File::create(&tmp).await?;
        f.write_all(content).await?;
        f.sync_all().await?;
        tokio::fs::rename(&tmp, path).await
    };
    write
        .await
        .with_context(|| format!("error writing {path:?}"))
}

impl std::fmt::Debug for JsonSessionPersistenceStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "JSON database: {:?}", self.output_folder)
    }
}

impl JsonSessionPersistenceStore {
    pub async fn new(output_folder: PathBuf, spawner: BlockingSpawner) -> anyhow::Result<Self> {
        let db_filename = output_folder.join("session.json");
        tokio::fs::create_dir_all(&output_folder)
            .await
            .with_context(|| {
                format!("couldn't create directory {output_folder:?} for session storage")
            })?;

        let db = match tokio::fs::File::open(&db_filename).await {
            Ok(f) => {
                let mut buf = Vec::new();
                let mut rdr = tokio::io::BufReader::new(f);
                rdr.read_to_end(&mut buf).await?;

                serde_json::from_reader(&buf[..]).context("error deserializing session database")?
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Default::default(),
            Err(e) => {
                return Err(e).context(format!("error opening session file {db_filename:?}"));
            }
        };

        let db: SerializedSessionDatabase = db;
        let next_id = db
            .torrents
            .keys()
            .copied()
            .max()
            .map(|max| max + 1)
            .unwrap_or(0);

        Ok(Self {
            db_filename,
            output_folder,
            db_content: tokio::sync::RwLock::new(db),
            next_id: AtomicUsize::new(next_id),
            spawner,
            pending_flushes: Default::default(),
            changes: Default::default(),
            flushed: Default::default(),
        })
    }

    async fn to_hash(&self, id: TorrentIdOrHash) -> anyhow::Result<Id20> {
        match id {
            TorrentIdOrHash::Id(id) => self
                .db_content
                .read()
                .await
                .torrents
                .get(&id)
                .map(|v| *v.info_hash())
                .context("not found"),
            TorrentIdOrHash::Hash(h) => Ok(h),
        }
    }

    /// Writes the database, unless a write that started after the caller's change already did.
    async fn flush(&self) -> anyhow::Result<()> {
        let change = self.changes.fetch_add(1, Ordering::SeqCst) + 1;
        let mut flushed = self.flushed.lock().await;
        if *flushed >= change {
            return Ok(());
        }
        // Every change up to this one is in db_content already.
        let latest = self.changes.load(Ordering::SeqCst);
        let buf =
            serde_json::to_vec(&*self.db_content.read().await).context("error serializing")?;
        write_atomically(&self.db_filename, &buf).await?;
        *flushed = latest;
        trace!(filename=?self.db_filename, "wrote persistence");
        Ok(())
    }

    fn torrent_bytes_filename(&self, info_hash: &Id20) -> PathBuf {
        self.output_folder.join(format!("{info_hash:?}.torrent"))
    }

    fn bitv_filename(&self, info_hash: &Id20) -> PathBuf {
        self.output_folder.join(format!("{info_hash:?}.bitv"))
    }

    async fn update_db(
        &self,
        id: TorrentId,
        torrent: &ManagedTorrentHandle,
        write_torrent_file: bool,
    ) -> anyhow::Result<()> {
        if !torrent
            .shared
            .storage_factory
            .is_type_id(TypeId::of::<FilesystemStorageFactory>())
        {
            bail!("storages other than FilesystemStorageFactory are not supported");
        }

        // qbt-rs: built only once the lock is held (see below), so the newest state wins.
        let current = || {
            let trackers = torrent.trackers();
            SerializedTorrent {
                trackers: trackers.urls().map(|u| u.to_string()).collect(),
                tracker_tiers: Some(trackers.iter().map(|t| t.tier).collect()),
                info_hash: torrent.info_hash(),
                // we don't serialize this here, but to a file instead.
                torrent_bytes: Default::default(),
                only_files: torrent.only_files().clone(),
                is_paused: torrent.is_paused(),
                output_folder: torrent.output_folder(),
            }
        };

        let torrent_bytes_file = self.torrent_bytes_filename(&torrent.info_hash());
        if !write_torrent_file {
            // A torrent that was deleted meanwhile must not come back.
            {
                let mut db = self.db_content.write().await;
                let st = current();
                match db.torrents.get_mut(&id) {
                    Some(stored) if *stored != st => *stored = st,
                    _ => return Ok(()),
                }
            }
            return self.flush().await;
        }

        let st = current();
        if self.db_content.read().await.torrents.get(&id) == Some(&st)
            && tokio::fs::try_exists(&torrent_bytes_file).await?
        {
            // Nothing new, e.g. a torrent that was just restored from here.
            return Ok(());
        }

        let torrent_bytes = torrent
            .metadata
            .load()
            .as_ref()
            .map(|i| i.torrent_bytes.clone())
            .unwrap_or_default();

        if !torrent_bytes.is_empty() {
            write_atomically(&torrent_bytes_file, &torrent_bytes).await?;
        }

        self.db_content.write().await.torrents.insert(id, st);
        self.flush().await?;

        Ok(())
    }
}

#[async_trait::async_trait]
impl BitVFactory for JsonSessionPersistenceStore {
    async fn load(&self, id: TorrentIdOrHash) -> anyhow::Result<Option<Box<dyn BitV>>> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        match DiskBackedBitV::new(filename, self.spawner.clone(), self.pending_flushes.clone())
            .await
        {
            Ok(bitv) => Ok(Some(bitv.into_dyn())),
            Err(e) => {
                if let Some(e) = e.downcast_ref::<std::io::Error>()
                    && matches!(e.kind(), std::io::ErrorKind::NotFound)
                {
                    return Ok(None);
                }
                return Err(e);
            }
        }
    }

    async fn clear(&self, id: TorrentIdOrHash) -> anyhow::Result<()> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        tokio::fs::remove_file(&filename)
            .await
            .with_context(|| format!("error removing {filename:?}"))
    }

    async fn store_initial_check(
        &self,
        id: TorrentIdOrHash,
        b: BF,
    ) -> anyhow::Result<Box<dyn BitV>> {
        let h = self.to_hash(id).await?;
        let filename = self.bitv_filename(&h);
        write_atomically(&filename, b.as_raw_slice()).await?;
        trace!(?filename, "stored initial check bitfield");
        Ok(DiskBackedBitV::new(
            filename.clone(),
            self.spawner.clone(),
            self.pending_flushes.clone(),
        )
        .await
        .with_context(|| format!("error constructing MmapBitV from file {filename:?}"))?
        .into_dyn())
    }

    async fn wait_flushed(&self) {
        self.pending_flushes.wait().await
    }
}

#[async_trait]
impl SessionPersistenceStore for JsonSessionPersistenceStore {
    async fn next_id(&self) -> anyhow::Result<TorrentId> {
        Ok(self.next_id.fetch_add(1, Ordering::Relaxed))
    }

    async fn delete(&self, id: TorrentId) -> anyhow::Result<()> {
        debug!(?id, "attempting to delete");
        // BIG NOTE: DO NOT inline this variable. Otherwise Rust doesn't drop the lock and it deadlocks
        // when calling flush - because let bindings prolong the duration.
        let removed = self.db_content.write().await.torrents.remove(&id);
        if let Some(t) = removed {
            debug!(?id, "deleted from in-memory db, flushing");
            self.flush().await?;
            for tf in [
                self.torrent_bytes_filename(&t.info_hash),
                self.bitv_filename(&t.info_hash),
            ] {
                if let Err(e) = tokio::fs::remove_file(&tf).await {
                    warn!(error=?e, filename=?tf, "error removing");
                } else {
                    debug!(filename=?tf, "removed");
                }
            }
        } else {
            bail!("error deleting: didn't find torrent id={id}")
        }

        Ok(())
    }

    async fn get(&self, id: TorrentId) -> anyhow::Result<SerializedTorrent> {
        let mut st = self
            .db_content
            .read()
            .await
            .torrents
            .get(&id)
            .cloned()
            .context("no torrent found")?;
        let mut buf = Vec::new();
        let torrent_bytes_filename = self.torrent_bytes_filename(&st.info_hash);
        let mut torrent_bytes_file = match tokio::fs::File::open(&torrent_bytes_filename).await {
            Ok(f) => f,
            Err(e) => {
                warn!(error=?e, filename=?torrent_bytes_filename, "error opening torrent bytes file");
                return Ok(st);
            }
        };
        if let Err(e) = torrent_bytes_file.read_to_end(&mut buf).await {
            warn!(error=?e, filename=?torrent_bytes_filename, "error reading torrent bytes file");
        } else {
            st.torrent_bytes = buf.into();
        }
        return Ok(st);
    }

    async fn stream_all(
        &self,
    ) -> anyhow::Result<BoxStream<'_, anyhow::Result<(TorrentId, SerializedTorrent)>>> {
        let all_ids = self
            .db_content
            .read()
            .await
            .torrents
            .keys()
            .copied()
            .collect_vec();
        Ok(futures::stream::iter(all_ids)
            .then(move |id| async move { self.get(id).await.map(move |st| (id, st)) })
            .boxed())
    }

    async fn store(&self, id: TorrentId, torrent: &ManagedTorrentHandle) -> anyhow::Result<()> {
        self.update_db(id, torrent, true).await
    }

    async fn update_metadata(
        &self,
        id: TorrentId,
        torrent: &ManagedTorrentHandle,
    ) -> anyhow::Result<()> {
        self.update_db(id, torrent, false).await
    }
}
