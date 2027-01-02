// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-17:
//   - 2027-01-02: UPnP forwards the UDP port too when uTP is on.
//   - 2026-12-28: trackers get the bytes received from peers as `downloaded` (upstream #793).
//   - 2026-12-28: stop() also waits (up to 5 s) for the paused torrents' bitfields to be
//     written (upstream #735); flush_bitfields() writes them without stopping.
//   - 2026-12-28: the UDP tracker client follows ipv4_only (upstream #666).
//   - 2026-12-29: deleting a torrent removes its part file (with or without its files, as
//     qBittorrent does), and move_storage() moves it.
//   - recheck(): force a full recheck of a torrent's data (qBittorrent's "Force recheck").
//   - update_file_priorities(): per-file download priorities.
//   - incoming connections: detect and answer encrypted (MSE/PE) handshakes.
//   - per-torrent tracker statuses passed to TrackerComms (ManagedTorrent::tracker_statuses()).
//   - move_storage() and AddTorrentOptions::save_path; default_subfolder_for_torrent() moved to
//     a free function so torrents can compute their save path.
//   - 2026-11-22: torrents get their own runtime-adjustable rate limiter (ManagedTorrentShared).
//   - 2026-11-22: reannounce(): force every tracker of a torrent to announce now.
//   - 2026-11-22: peer streams record where each address came from (ManagedTorrentShared::
//     peer_sources); incoming connections remember whether they were encrypted.
//   - 2026-11-22: Session::external_ip (our address as peers report it).
//   - 2026-11-22: magnet links' "ws" parameters become web seeds.
//   - 2026-11-22: incoming peers may use a hybrid torrent's truncated v2 info hash.
//   - 2026-11-22: v2-only magnet links ("btmh" only): found under the truncated v2 hash, the
//     metadata is checked with SHA-256 and the piece layers come from the same peer.
//   - 2026-11-22: the choker task and upload slots (set_upload_slots, choke_interval option).
//   - 2026-11-22: SessionOptions::disable_pex (peer exchange off, like qBittorrent's setting).
//   - 2026-11-22: connection limits that can change while running (set_connection_limits).
//   - 2026-11-22: AddTorrentOptions::trackers also apply to magnet links and not to private
//     torrents.
//   - 2026-11-22: the blocklist can be replaced while running (set_ip_filter), disconnecting
//     peers it now blocks.
//   - 2026-11-24: the session's rate limits can skip uTP and local network peers
//     (set_rate_limit_scope).
//   - 2026-11-22: SessionOptions::anonymous_mode (libtorrent's anonymous_mode): a generic
//     User-Agent for trackers of public torrents and for web seeds, and no client version in
//     extension handshakes.
//   - 2026-11-24: AddTorrentOptions::excluded_file_names (qBittorrent's "excluded file names"),
//     applied after a magnet link's metadata arrives too.
//   - 2026-11-26: take_blocked_peers(): peers the IP filter kept out or disconnected (for
//     qBittorrent's "Blocked IPs" log, libtorrent's peer_blocked_alert).
//   - 2026-11-26: set_trackers() / reannounce_trackers(): change a torrent's trackers while
//     running and reannounce to some of them (qBittorrent's tracker list menu).
//   - 2026-11-27: set_peer_discovery(): DHT, PeX and LSD can be turned off for one torrent
//     (qBittorrent's torrent options), also while it runs.
//   - 2026-11-27: AddTorrentOptions::content_layout (qBittorrent's torrent content layout);
//     move_storage() keeps the torrent's own folder whatever the layout (content_root); the old
//     get_default_subfolder_for_torrent() helper went away (content_root_for_layout replaces it).
//   - 2026-12-25: SessionOptions::disk / set_disk_options(): ".!qB" extension for incomplete
//     files, ".unwanted" folder, preallocation. move_storage() and deleting a torrent's files
//     find the files under any of those names.
//   - 2026-12-26: a duplicate is found before a magnet link's metadata is fetched, and
//     AddTorrentOptions::merge_trackers_on_duplicate adds the new source's trackers and web seeds
//     to the torrent already in the session (qBittorrent's "Merge trackers to existing torrent").
//   - 2026-12-26: AddTorrentOptions::torrent_file_size_limit (qBittorrent's ".torrent file
//     size limit"): a .torrent downloaded from a URL larger than that is refused.
//   - 2026-12-29: review: a failed incoming handshake no longer stalls the others; a torrent that
//     can't be restored doesn't keep the session from starting; a private torrent always uses
//     the same (first) tracker; a failed copy to another disk leaves no partial file behind.
//   - 2026-12-29: tracker tiers (BEP 12): torrents keep an ordered TrackerList,
//     AddTorrentOptions::tracker_tiers / tracker_list, set_announce_rules(). Private torrents use
//     all of their trackers, one at a time (before: only the first), and never the session's.
//     Trackers added to a torrent that is still being checked aren't forgotten any more, and
//     set_trackers() saves the list. The tracker stream doesn't keep its session alive.
//   - 2026-12-31: torrents are found by info hash without looking through all of them;
//     take_changed_torrents(), torrent_count(); a session is restored on all threads.
//   - 2026-12-31: disk_stats() (qBittorrent's "Performance statistics").
//   - 2027-01-02: a torrent made from a folder with one file in it keeps that folder
//     (default_subfolder_for_torrent). Torrents already in the session stay where they are.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    io::Read,
    net::SocketAddr,
    path::{Component, Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use crate::{
    ApiError, CreateTorrentOptions, FileInfos, ManagedTorrent, ManagedTorrentShared,
    api::TorrentIdOrHash,
    api_error::WithStatus,
    bitv_factory::{BitVFactory, NonPersistentBitVFactory},
    create_torrent,
    create_torrent_file::CreateTorrentResult,
    dht_utils::{ReadMetainfoResult, read_metainfo_from_peer_receiver},
    ip_ranges::IpRanges,
    limits::{Limits, LimitsConfig},
    listen::{Accept, ListenerOptions},
    merge_streams::merge_streams,
    peer_connection::PeerConnectionOptions,
    read_buf::ReadBuf,
    session_persistence::{SessionPersistenceStore, json::JsonSessionPersistenceStore},
    session_stats::SessionStats,
    spawn_utils::BlockingSpawner,
    storage::{
        BoxStorageFactory, StorageFactoryExt, TorrentStorage, filesystem::FilesystemStorageFactory,
    },
    stream_connect::{
        ConnectionKind, ConnectionOptions, SocksProxyConfig, StreamConnector, StreamConnectorArgs,
    },
    torrent_state::{
        ManagedTorrentHandle, ManagedTorrentLocked, ManagedTorrentOptions, ManagedTorrentState,
        TorrentMetadata, TorrentStateLive, initializing::TorrentStateInitializing,
    },
    type_aliases::{BoxAsyncReadVectored, BoxAsyncWrite, PeerStream},
};
use anyhow::{Context, bail};
use arc_swap::ArcSwapOption;
use bencode::bencode_serialize_to_writer;
use buffers::{ByteBuf, ByteBufOwned};
use bytes::Bytes;
use clone_to_owned::CloneToOwned;
use dht::{Dht, DhtBuilder, DhtConfig, DhtPersistenceConfig, Id20, PersistentDht, dht_listen_addr};
use futures::{
    FutureExt, Stream, StreamExt, TryFutureExt,
    future::BoxFuture,
    stream::{BoxStream, FuturesUnordered},
};
use http::StatusCode;
use itertools::Itertools;
use librqbit_core::{
    crate_version,
    directories::get_configuration_directory,
    magnet::Magnet,
    peer_id::generate_azereus_style,
    spawn_utils::spawn_with_cancel,
    torrent_metainfo::{
        TorrentMetaV1, TorrentMetaV1Owned, ValidatedTorrentMetaV1Info, os_file_name,
    },
};
use librqbit_lsd::{LocalServiceDiscovery, LocalServiceDiscoveryOptions};
use librqbit_utp::BindDevice;
use parking_lot::RwLock;
use peer_binary_protocol::Handshake;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{Instrument, debug, debug_span, error, info, trace, warn};
use tracker_comms::{
    AnnounceRules, SharedAnnounceRules, Tracker, TrackerComms, TrackerList, TrackerStatuses,
    UdpTrackerClient,
};

pub const SUPPORTED_SCHEMES: [&str; 3] = ["http:", "https:", "magnet:"];

pub type TorrentId = usize;

struct ParsedTorrentFile {
    meta: TorrentMetaV1Owned,
    torrent_bytes: Bytes,
}

fn torrent_from_bytes(bytes: Bytes) -> anyhow::Result<ParsedTorrentFile> {
    trace!(
        "all fields in torrent: {:#?}",
        bencode::dyn_from_bytes::<ByteBuf>(&bytes)
    );
    let parsed = librqbit_core::torrent_metainfo::torrent_from_bytes(&bytes)?;
    Ok(ParsedTorrentFile {
        meta: parsed.clone_to_owned(Some(&bytes)),
        torrent_bytes: bytes,
    })
}

#[derive(Default)]
pub struct SessionDatabase {
    torrents: HashMap<TorrentId, ManagedTorrentHandle>,
    /// qbt-rs: looking through all torrents for one took long with thousands of them.
    by_hash: HashMap<Id20, TorrentId>,
}

impl SessionDatabase {
    fn add_torrent(&mut self, torrent: ManagedTorrentHandle, id: TorrentId) {
        self.by_hash.insert(torrent.info_hash(), id);
        self.torrents.insert(id, torrent);
    }

    fn remove_torrent(&mut self, id: TorrentId) -> Option<ManagedTorrentHandle> {
        let torrent = self.torrents.remove(&id)?;
        self.by_hash.remove(&torrent.info_hash());
        Some(torrent)
    }

    fn by_hash(&self, info_hash: &Id20) -> Option<&ManagedTorrentHandle> {
        self.torrents.get(self.by_hash.get(info_hash)?)
    }
}

pub struct Session {
    // Core state and services
    pub(crate) db: RwLock<SessionDatabase>,
    /// qbt-rs: see take_changed_torrents().
    marks: crate::torrent_marks::SessionMarks,
    next_id: AtomicUsize,
    pub(crate) bitv_factory: Arc<dyn BitVFactory>,
    spawner: BlockingSpawner,

    // Network
    peer_id: Id20,
    announce_port: Option<u16>,
    listen_addr: Option<SocketAddr>,
    dht: Option<Dht>,
    /// qbt-rs: our external address as peers see it (see external_ip.rs).
    pub external_ip: crate::external_ip::ExternalIpVoter,
    /// qbt-rs: upload slots for the choker (crate::choker).
    pub(crate) upload_slots: crate::choker::UploadSlots,
    /// qbt-rs: peer connections of the whole session.
    pub(crate) global_connections: crate::connection_limit::ConnectionLimit,
    /// qbt-rs: the per-torrent connection limit for torrents that don't set their own
    /// (`AddTorrentOptions::peer_limit`); `None` = unlimited.
    pub(crate) torrent_connections: parking_lot::RwLock<Option<usize>>,
    pub(crate) connector: Arc<StreamConnector>,
    pub(crate) reqwest_client: reqwest::Client,
    udp_tracker_client: UdpTrackerClient,
    disable_trackers: bool,

    // Lifecycle management
    cancellation_token: CancellationToken,
    _cancellation_token_drop_guard: DropGuard,

    // Runtime settings
    output_folder: PathBuf,
    peer_opts: PeerConnectionOptions,
    default_storage_factory: Option<BoxStorageFactory>,
    persistence: Option<Arc<dyn SessionPersistenceStore>>,
    trackers: HashSet<url::Url>,
    /// qbt-rs: for public torrents.
    announce_rules: SharedAnnounceRules,

    lsd: Option<LocalServiceDiscovery>,

    // Limits and throttling
    pub(crate) concurrent_initialize_semaphore: Arc<tokio::sync::Semaphore>,
    pub ratelimits: Limits,

    /// qbt-rs: replaceable while running (set_ip_filter).
    pub blocklist: arc_swap::ArcSwap<IpRanges>,
    pub allowlist: Option<IpRanges>,
    /// qbt-rs: recent peers the blocklist kept out (see take_blocked_peers).
    pub(crate) blocked_peers: parking_lot::Mutex<std::collections::VecDeque<BlockedPeer>>,

    // Monitoring / tracing / logging
    pub(crate) stats: Arc<SessionStats>,
    root_span: Option<tracing::Span>,

    // Feature flags
    #[cfg(feature = "disable-upload")]
    _disable_upload: bool,
    pub ipv4_only: bool,
    pub peer_limit: Option<usize>,
    client_name_and_version: String,
    /// qbt-rs: peer exchange is off.
    pub(crate) disable_pex: bool,
    /// qbt-rs: anonymous mode, and the HTTP client with a generic User-Agent it uses.
    pub(crate) anonymous_mode: bool,
    pub(crate) anonymous_reqwest_client: reqwest::Client,
    /// qbt-rs: whether the session's rate limits apply to uTP and to local network peers.
    rate_limit_utp: std::sync::atomic::AtomicBool,
    rate_limit_lan: std::sync::atomic::AtomicBool,
    /// qbt-rs: ".!qB" extension, ".unwanted" folder, preallocation.
    disk_options: parking_lot::RwLock<crate::storage::DiskOptions>,
}

/// A 40 character hex string is a v1 info hash. Checking the length alone
/// also matches URLs that happen to be 40 characters long, such as
/// https://nyaa.si/download/1234567.torrent.
fn is_bare_info_hash(s: &str) -> bool {
    s.len() == 40 && s.bytes().all(|b| b.is_ascii_hexdigit())
}

async fn torrent_from_url(
    reqwest_client: &reqwest::Client,
    url: &str,
    size_limit: Option<u64>,
) -> anyhow::Result<ParsedTorrentFile> {
    let mut response = reqwest_client
        .get(url)
        .send()
        .await
        .context("error downloading torrent metadata")?;
    if !response.status().is_success() {
        bail!("GET {} returned {}", url, response.status())
    }
    // qbt-rs: refuse files over the size limit, by the declared length and while reading.
    let b = match size_limit {
        None => response
            .bytes()
            .await
            .with_context(|| format!("error reading response body from {url}"))?,
        Some(limit) => {
            let too_big = || {
                anyhow::anyhow!(
                    "the torrent file from {url} is over the size limit of {limit} bytes"
                )
            };
            if response.content_length().is_some_and(|len| len > limit) {
                return Err(too_big());
            }
            let mut body = Vec::new();
            while let Some(chunk) = response
                .chunk()
                .await
                .with_context(|| format!("error reading response body from {url}"))?
            {
                if body.len() as u64 + chunk.len() as u64 > limit {
                    return Err(too_big());
                }
                body.extend_from_slice(&chunk);
            }
            bytes::Bytes::from(body)
        }
    };
    torrent_from_bytes(b).context("error decoding torrent")
}

fn compute_only_files_regex<ByteBuf: AsRef<[u8]>>(
    torrent: &ValidatedTorrentMetaV1Info<ByteBuf>,
    filename_re: &str,
) -> anyhow::Result<Vec<usize>> {
    let filename_re = regex::Regex::new(filename_re).context("filename regex is incorrect")?;
    let mut only_files = Vec::new();
    for (idx, fd) in torrent.iter_file_details().enumerate() {
        let full_path = fd.filename.to_pathbuf();
        if filename_re.is_match(full_path.to_str().unwrap()) {
            only_files.push(idx);
        }
    }
    if only_files.is_empty() {
        bail!("none of the filenames match the given regex")
    }
    Ok(only_files)
}

/// qbt-rs: qBittorrent's "excluded file names" (`SessionImpl::applyFilenameFilter`). A file is
/// not downloaded when a pattern matches its name or the name of any folder above it, including
/// a multi-file torrent's own folder, or, with `without_extension`, when its name has no
/// extension. Only used when neither `only_files` nor `only_files_regex` is given.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ExcludedFileNames {
    /// Regular expressions, matched case-insensitively against whole names (callers anchor them;
    /// qBittorrent turns its wildcards into anchored expressions).
    pub patterns: Vec<String>,
    #[serde(default)]
    pub without_extension: bool,
}

impl ExcludedFileNames {
    fn only_files<ByteBuf: AsRef<[u8]>>(
        &self,
        info: &ValidatedTorrentMetaV1Info<ByteBuf>,
    ) -> anyhow::Result<Option<Vec<usize>>> {
        let patterns = self
            .patterns
            .iter()
            .map(|p| {
                regex::RegexBuilder::new(p)
                    .case_insensitive(true)
                    .build()
                    .with_context(|| format!("excluded file name pattern {p:?} is incorrect"))
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let root = info.info().files.as_ref().and(info.name());
        let mut keep = Vec::new();
        let mut excluded_any = false;
        for (idx, fd) in info.iter_file_details().enumerate() {
            let mut names: Vec<String> = root.iter().map(|r| r.to_string()).collect();
            names.extend(fd.filename.iter_components().map(|c| c.into_owned()));
            let file_name = names.last().map(String::as_str).unwrap_or_default();
            // qBittorrent `Path::extension`: a dot that isn't the last character.
            let no_extension = !file_name
                .char_indices()
                .any(|(i, c)| c == '.' && i + 1 < file_name.len());
            let excluded = (self.without_extension && no_extension)
                || names
                    .iter()
                    .any(|name| patterns.iter().any(|re| re.is_match(name)));
            if excluded {
                excluded_any = true;
            } else {
                keep.push(idx);
            }
        }
        Ok(excluded_any.then_some(keep))
    }
}

fn compute_only_files(
    info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
    only_files: Option<Vec<usize>>,
    only_files_regex: Option<String>,
    excluded: Option<&ExcludedFileNames>,
    list_only: bool,
) -> anyhow::Result<Option<Vec<usize>>> {
    match (only_files, only_files_regex) {
        (None, None) if excluded.is_some() => match excluded {
            Some(excluded) => excluded.only_files(info),
            None => Ok(None),
        },
        (Some(_), Some(_)) => {
            bail!("only_files and only_files_regex are mutually exclusive");
        }
        (Some(only_files), None) => {
            let total_files = info.iter_file_lengths().count();
            for id in only_files.iter().copied() {
                if id >= total_files {
                    bail!("file id {} is out of range", id);
                }
            }
            Ok(Some(only_files))
        }
        (None, Some(filename_re)) => {
            let only_files = compute_only_files_regex(info, &filename_re)?;
            for (idx, fd) in info.iter_file_details().enumerate() {
                if !only_files.contains(&idx) {
                    continue;
                }
                if !list_only {
                    info!(filename=?fd.filename, "will download");
                }
            }
            Ok(Some(only_files))
        }
        (None, None) => Ok(None),
    }
}

fn merge_two_optional_streams<T>(
    s1: Option<impl Stream<Item = T> + Unpin + Send + 'static>,
    s2: Option<impl Stream<Item = T> + Unpin + Send + 'static>,
) -> Option<BoxStream<'static, T>> {
    match (s1, s2) {
        (Some(s1), None) => Some(Box::pin(s1)),
        (None, Some(s2)) => Some(Box::pin(s2)),
        (Some(s1), Some(s2)) => Some(Box::pin(merge_streams(s1, s2))),
        (None, None) => None,
    }
}

/// qbt-rs: qBittorrent's "torrent content layout": whether the files go into a folder of their
/// own under the save path.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum ContentLayout {
    /// As the torrent has it: multi-file torrents get a folder named after the torrent.
    #[default]
    Original,
    /// Always a folder: single-file torrents get one named after the file without its extension.
    Subfolder,
    /// Never a folder: a multi-file torrent's files go right into the save path.
    NoSubfolder,
}

/// qbt-rs: the folder a single-file torrent gets with `ContentLayout::Subfolder` (qBittorrent
/// `Path::addRootFolder(filePaths, filePaths.at(0).removedExtension())`).
pub(crate) fn single_file_root<B: AsRef<[u8]>>(
    info: &ValidatedTorrentMetaV1Info<B>,
) -> Option<PathBuf> {
    let mut files = info.iter_file_details().filter(|fd| !fd.attrs().padding);
    let first = files.next()?;
    if files.next().is_some() {
        return None;
    }
    let path = first.filename.to_pathbuf();
    let stem = path.file_stem()?.to_owned();
    let root = PathBuf::from(stem);
    root.components()
        .all(|c| matches!(c, Component::Normal(_)))
        .then_some(root)
}

/// qbt-rs: the folder the files go into under the save path for this layout.
pub(crate) fn content_root_for_layout(
    info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
    magnet_name: Option<&str>,
    layout: ContentLayout,
) -> anyhow::Result<Option<PathBuf>> {
    let original = default_subfolder_for_torrent(info, magnet_name)?;
    Ok(match layout {
        ContentLayout::Original => original,
        ContentLayout::NoSubfolder => None,
        ContentLayout::Subfolder => original.or_else(|| single_file_root(info)),
    })
}

/// qbt-rs: a peer the IP filter kept out (see Session::take_blocked_peers).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlockedPeer {
    pub addr: SocketAddr,
    pub kind: BlockedPeerKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockedPeerKind {
    /// It tried to connect to us.
    Incoming,
    /// We were about to connect to it (from a tracker, DHT, PEX...).
    Outgoing,
    /// It was connected and a new IP filter disconnected it.
    Disconnected,
}

/// Options for adding new torrents to the session.
//
// Serialize/deserialize is for Tauri.
#[derive(Default, Serialize, Deserialize)]
pub struct AddTorrentOptions {
    /// Start in paused state.
    #[serde(default)]
    pub paused: bool,
    /// A regex to only download files matching it.
    pub only_files_regex: Option<String>,
    /// An explicit list of file IDs to download.
    /// To see the file indices, run with "list_only".
    pub only_files: Option<Vec<usize>>,
    /// Allow writing on top of existing files, including when resuming a torrent.
    /// You probably want to set it, however for safety it's not default.
    ///
    /// Even when all the torrent pieces have been written, `overwrite` needs to
    /// be enabled in order to resume/seed the torrent.
    #[serde(default)]
    pub overwrite: bool,
    /// Only list the files in the torrent without starting it.
    #[serde(default)]
    pub list_only: bool,
    /// The output folder for the torrent. If not set, the session's default one will be used.
    pub output_folder: Option<String>,
    /// Sub-folder within session's default output folder. Will error if "output_folder" if also set.
    /// By default, multi-torrent files are downloaded to a sub-folder.
    pub sub_folder: Option<String>,
    /// Peer connection options, timeouts etc. If not set, session's defaults will be used.
    pub peer_opts: Option<PeerConnectionOptions>,

    /// Force a refresh interval for polling trackers.
    pub force_tracker_interval: Option<Duration>,

    #[serde(default)]
    pub disable_trackers: bool,

    #[serde(default)]
    pub ratelimits: LimitsConfig,

    /// Initial peers to start of with.
    pub initial_peers: Option<Vec<SocketAddr>>,

    /// Max concurrent connected peers.
    pub peer_limit: Option<usize>,

    /// This is used to restore the session from serialized state.
    pub preferred_id: Option<usize>,

    #[serde(skip)]
    pub storage_factory: Option<BoxStorageFactory>,

    // Custom trackers
    pub trackers: Option<Vec<String>>,
    /// qbt-rs: the tier of each of `trackers`, counted from the torrent's last one. Without it
    /// every one gets a tier of its own.
    pub tracker_tiers: Option<Vec<u32>>,
    /// qbt-rs: use exactly these, whatever the torrent has and `trackers` says (a restored one).
    #[serde(skip)]
    pub tracker_list: Option<TrackerList>,

    /// qbt-rs: whether the files get a folder of their own (qBittorrent's content layout).
    #[serde(default)]
    pub content_layout: ContentLayout,

    /// qbt-rs: files not to download when neither `only_files` nor `only_files_regex` is set.
    #[serde(default)]
    pub excluded_file_names: Option<ExcludedFileNames>,

    /// qbt-rs: like qBittorrent's "save path": the folder under which the torrent's content is
    /// placed, still getting the default per-torrent subfolder for multi-file torrents (unlike
    /// `output_folder`, which is used as-is). Can't be combined with `output_folder`.
    #[serde(default)]
    pub save_path: Option<String>,

    /// qbt-rs: when the torrent is already in the session, add this source's trackers and web
    /// seeds to it (qBittorrent's "Merge trackers to existing torrent"). Never for private
    /// torrents; `trackers` (the custom ones) are not merged. The response is still
    /// `AlreadyManaged`.
    #[serde(default)]
    pub merge_trackers_on_duplicate: bool,

    /// qbt-rs: the most bytes a .torrent file downloaded from an http(s) URL may have
    /// (qBittorrent's ".torrent file size limit"). `None` is no limit.
    #[serde(default)]
    pub torrent_file_size_limit: Option<u64>,
}

pub struct ListOnlyResponse {
    pub info_hash: Id20,
    pub info: ValidatedTorrentMetaV1Info<ByteBufOwned>,
    pub only_files: Option<Vec<usize>>,
    pub output_folder: PathBuf,
    pub seen_peers: Vec<SocketAddr>,
    pub torrent_bytes: Bytes,
}

#[allow(clippy::large_enum_variant)]
pub enum AddTorrentResponse {
    AlreadyManaged(TorrentId, ManagedTorrentHandle),
    ListOnly(ListOnlyResponse),
    Added(TorrentId, ManagedTorrentHandle),
}

impl AddTorrentResponse {
    pub fn into_handle(self) -> Option<ManagedTorrentHandle> {
        match self {
            Self::AlreadyManaged(_, handle) => Some(handle),
            Self::ListOnly(_) => None,
            Self::Added(_, handle) => Some(handle),
        }
    }
}

pub fn read_local_file_including_stdin(filename: &str) -> anyhow::Result<Vec<u8>> {
    let mut buf = Vec::new();
    if filename == "-" {
        std::io::stdin()
            .read_to_end(&mut buf)
            .context("error reading stdin")?;
    } else {
        std::fs::File::open(filename)
            .context("error opening")?
            .read_to_end(&mut buf)
            .context("error reading")?;
    }
    Ok(buf)
}

pub enum AddTorrent<'a> {
    Url(Cow<'a, str>),
    TorrentFileBytes(Bytes),
}

impl<'a> AddTorrent<'a> {
    // Don't call this from HTTP API.
    #[inline(never)]
    pub fn from_cli_argument(path: &'a str) -> anyhow::Result<Self> {
        if SUPPORTED_SCHEMES.iter().any(|s| path.starts_with(s)) {
            return Ok(Self::Url(Cow::Borrowed(path)));
        }
        if path.len() == 40 && !Path::new(path).exists() && Magnet::parse(path).is_ok() {
            return Ok(Self::Url(Cow::Borrowed(path)));
        }
        Self::from_local_filename(path)
    }

    pub fn from_url(url: impl Into<Cow<'a, str>>) -> Self {
        Self::Url(url.into())
    }

    pub fn from_bytes(bytes: impl Into<Bytes>) -> Self {
        Self::TorrentFileBytes(bytes.into())
    }

    // Don't call this from HTTP API.
    #[inline(never)]
    pub fn from_local_filename(filename: &str) -> anyhow::Result<Self> {
        let file = read_local_file_including_stdin(filename)
            .with_context(|| format!("error reading local file {filename:?}"))?;
        Ok(Self::TorrentFileBytes(file.into()))
    }

    pub fn into_bytes(self) -> Bytes {
        match self {
            Self::Url(s) => s.into_owned().into_bytes().into(),
            Self::TorrentFileBytes(b) => b,
        }
    }
}

pub enum SessionPersistenceConfig {
    /// The filename for persistence. By default uses an OS-specific folder.
    Json { folder: Option<PathBuf> },
    #[cfg(feature = "postgres")]
    Postgres { connection_string: String },
}

impl SessionPersistenceConfig {
    pub fn default_json_persistence_folder() -> anyhow::Result<PathBuf> {
        let dir = get_configuration_directory("session")?;
        Ok(dir.data_dir().to_owned())
    }
}

/// Configuration for the DHT subsystem.
/// Set to `None` in `SessionOptions::dht` to disable DHT entirely.
pub struct DhtSessionConfig {
    /// Bootstrap nodes (host:port or ip:port). Uses built-in defaults if None.
    pub bootstrap_addrs: Option<Vec<String>>,
    /// The DHT listen port. Priority: this explicit port -> persisted port
    /// (when persistence is enabled) -> random. The bind IP is derived from
    /// `SessionOptions::ipv4_only` (`0.0.0.0` if true, `[::]` otherwise).
    /// Use `SessionOptions::bind_device_name` to scope the bind to a specific
    /// network interface.
    pub port: Option<u16>,
    /// Persistence behavior. If None, persistence is disabled.
    pub persistence: Option<DhtPersistenceConfig>,
}

impl Default for DhtSessionConfig {
    fn default() -> Self {
        Self {
            bootstrap_addrs: None,
            port: None,
            persistence: Some(DhtPersistenceConfig::default()),
        }
    }
}

/// qbt-rs: libtorrent's User-Agent in anonymous mode (http_tracker_connection.cpp).
const ANONYMOUS_USER_AGENT: &str = "curl/7.81.0";

pub struct SessionOptions {
    /// DHT configuration. Set to None to disable DHT entirely.
    /// Defaults to DHT enabled with persistence.
    pub dht: Option<DhtSessionConfig>,

    /// What network device to bind to for DHT, BT-UDP, BT-TCP, trackers and LSD.
    /// On OSX will use IP(V6)_BOUND_IF, on Linux will use SO_BINDTODEVICE.
    pub bind_device_name: Option<String>,

    /// Disable tracker communication
    pub disable_trackers: bool,

    /// Enable fastresume, to restore state quickly after restart.
    pub fastresume: bool,

    /// Turn on to dump session contents into a file periodically, so that on next start
    /// all remembered torrents will continue where they left off.
    pub persistence: Option<SessionPersistenceConfig>,

    /// The peer ID to use. If not specified, a random one will be generated.
    pub peer_id: Option<Id20>,

    /// Options for listening on TCP and/or uTP for incoming connections.
    pub listen: Option<ListenerOptions>,
    /// Options for connecting to peers (for outgiong connections).
    pub connect: Option<ConnectionOptions>,

    pub default_storage_factory: Option<BoxStorageFactory>,

    pub cancellation_token: Option<CancellationToken>,

    /// how many concurrent torrent initializations can happen
    pub concurrent_init_limit: Option<usize>,

    /// How many blocking threads does the tokio runtime have.
    /// Will limit blocking work to that number to avoid starving the runtime.
    pub runtime_worker_threads: Option<usize>,

    /// the root span to use. If not set will be None.
    pub root_span: Option<tracing::Span>,

    pub ratelimits: LimitsConfig,

    pub blocklist_url: Option<String>,
    pub allowlist_url: Option<String>,

    // The list of tracker URLs to always use for each torrent.
    pub trackers: HashSet<url::Url>,

    /// qbt-rs: which trackers a public torrent announces to (see set_announce_rules).
    pub announce_rules: AnnounceRules,

    /// Default peer limit per torrent.
    pub peer_limit: Option<usize>,

    #[cfg(feature = "disable-upload")]
    pub disable_upload: bool,

    /// Disable LSD multicast
    pub disable_local_service_discovery: bool,

    /// Force IPv4 only.
    pub ipv4_only: bool,

    /// Override the client name and version used in User-Agent headers and
    /// peer extended handshakes. Defaults to "rqbit X.Y.Z".
    pub client_name_and_version: Option<String>,

    /// qbt-rs: how often the choker recalculates the unchoked peers (default 15 s,
    /// libtorrent's unchoke_interval; tests use shorter intervals).
    pub choke_interval: Option<Duration>,

    /// qbt-rs: turn off peer exchange (ut_pex, BEP 11): it is neither advertised, sent nor used.
    pub disable_pex: bool,

    /// qbt-rs: libtorrent's anonymous_mode (qBittorrent's "Enable anonymous mode").
    pub anonymous_mode: bool,

    /// qbt-rs: how files are kept on disk (see Session::set_disk_options).
    pub disk: crate::storage::DiskOptions,
}

impl Default for SessionOptions {
    fn default() -> Self {
        Self {
            dht: Some(DhtSessionConfig::default()),
            bind_device_name: None,
            disable_trackers: false,
            fastresume: false,
            persistence: None,
            peer_id: None,
            listen: None,
            connect: None,
            default_storage_factory: None,
            cancellation_token: None,
            concurrent_init_limit: None,
            runtime_worker_threads: None,
            root_span: None,
            ratelimits: LimitsConfig::default(),
            blocklist_url: None,
            allowlist_url: None,
            trackers: HashSet::new(),
            announce_rules: AnnounceRules::default(),
            peer_limit: None,
            #[cfg(feature = "disable-upload")]
            disable_upload: false,
            disable_local_service_discovery: false,
            ipv4_only: false,
            client_name_and_version: None,
            choke_interval: None,
            disable_pex: false,
            anonymous_mode: false,
            disk: Default::default(),
        }
    }
}

fn torrent_file_from_info_bytes(
    info_bytes: &[u8],
    trackers: &TrackerList,
    piece_layers: &crate::peer_info_reader::PieceLayers,
) -> anyhow::Result<Bytes> {
    #[derive(Serialize)]
    struct Tmp<'a> {
        announce: &'a str,
        #[serde(rename = "announce-list")]
        announce_list: Vec<Vec<&'a url::Url>>,
        info: bencode::raw_value::RawValue<&'a [u8]>,
        // qbt-rs: v2-only torrents need their piece layers (BEP 52).
        #[serde(rename = "piece layers", skip_serializing_if = "Option::is_none")]
        piece_layers: Option<bencode::raw_value::RawValue<&'a [u8]>>,
    }

    // A dict keyed by raw 32-byte roots (sorted, as bencode requires).
    let layers_raw = (!piece_layers.is_empty()).then(|| {
        let mut sorted: Vec<_> = piece_layers.iter().collect();
        sorted.sort_by_key(|(root, _)| *root);
        let mut out = b"d".to_vec();
        for (root, layer) in sorted {
            out.extend_from_slice(b"32:");
            out.extend_from_slice(root);
            out.extend_from_slice(format!("{}:", layer.len()).as_bytes());
            out.extend_from_slice(layer);
        }
        out.push(b'e');
        out
    });
    let mut w = Vec::new();
    let v = Tmp {
        info: bencode::raw_value::RawValue(info_bytes),
        announce: trackers.urls().next().map(|s| s.as_str()).unwrap_or(""),
        announce_list: trackers.tiers(),
        piece_layers: layers_raw.as_deref().map(bencode::raw_value::RawValue),
    };
    bencode_serialize_to_writer(&v, &mut w)?;
    Ok(w.into())
}

/// qbt-rs: the trackers of a .torrent file with their tiers (BEP 12).
pub(crate) fn trackers_of_torrent<B: AsRef<[u8]>>(torrent: &TorrentMetaV1<B>) -> TrackerList {
    let url = |t: &B| {
        let url = std::str::from_utf8(t.as_ref())
            .ok()
            .and_then(|t| t.parse().ok());
        if url.is_none() {
            warn!("cannot parse a tracker's url, ignoring");
        }
        url
    };
    let tiers = &torrent.announce_list;
    if tiers.iter().flatten().next().is_some() {
        TrackerList::from_tiers(tiers.iter().map(|tier| tier.iter().filter_map(url)))
    } else {
        TrackerList::from_tiers([torrent.announce.iter().filter_map(url)])
    }
}

pub(crate) struct CheckedIncomingConnection {
    pub kind: ConnectionKind,
    pub addr: SocketAddr,
    pub reader: BoxAsyncReadVectored,
    pub writer: BoxAsyncWrite,
    pub read_buf: ReadBuf,
    pub handshake: Handshake,
    /// qbt-rs: None = plaintext; Some(true) = RC4 stream; Some(false) = only the handshake.
    pub encrypted: Option<bool>,
}

struct InternalAddResult {
    info_hash: Id20,
    /// qbt-rs: the SHA-256 info hash of a v2-only magnet link (to check its metadata).
    info_hash_v2: Option<librqbit_core::Id32>,
    metadata: Option<TorrentMetadata>,
    /// Of the source, without AddTorrentOptions::trackers.
    trackers: TrackerList,
    /// qbt-rs: BEP 19 web seeds from the .torrent's "url-list".
    web_seeds: Vec<url::Url>,
    name: Option<String>,
}

impl Session {
    /// Create a new session with default options.
    /// The passed in folder will be used as a default unless overridden per torrent.
    /// It will run a DHT server/client, a TCP listener and .
    #[inline(never)]
    pub fn new(default_output_folder: PathBuf) -> BoxFuture<'static, anyhow::Result<Arc<Self>>> {
        Self::new_with_opts(default_output_folder, SessionOptions::default())
    }

    pub fn cancellation_token(&self) -> &CancellationToken {
        &self.cancellation_token
    }

    pub fn client_name_and_version(&self) -> &str {
        &self.client_name_and_version
    }

    /// Create a new session with options.
    #[inline(never)]
    pub fn new_with_opts(
        default_output_folder: PathBuf,
        mut opts: SessionOptions,
    ) -> BoxFuture<'static, anyhow::Result<Arc<Self>>> {
        async move {
            let peer_id = opts
                .peer_id
                .unwrap_or_else(|| generate_azereus_style(*b"rQ", crate_version!()));
            let token = opts.cancellation_token.take().unwrap_or_default();

            #[cfg(feature = "disable-upload")]
            if opts.disable_upload {
                warn!("uploading disabled");
            }

            let bind_device = match opts.bind_device_name.as_ref() {
                Some(name) => Some(
                    BindDevice::new_from_name(name)
                        .with_context(|| format!("error creating bind device {name}"))?,
                ),
                None => None,
            };

            let listen_result = if let Some(listen_opts) = opts.listen.take() {
                Some(
                    listen_opts
                        .start(
                            opts.root_span.as_ref().and_then(|s| s.id()),
                            token.child_token(),
                            bind_device.as_ref(),
                        )
                        .await
                        .context("error starting listeners")?,
                )
            } else {
                None
            };

            let dht = if let Some(dht_config) = opts.dht.take() {
                let dht = if let Some(persistence_config) = dht_config.persistence {
                    PersistentDht::create(
                        persistence_config,
                        dht_config.port,
                        opts.ipv4_only,
                        dht_config.bootstrap_addrs,
                        Some(token.clone()),
                        bind_device.as_ref(),
                    )
                    .await
                    .context("error initializing persistent DHT")?
                } else {
                    let listen_addr = dht_listen_addr(dht_config.port, None, opts.ipv4_only);
                    DhtBuilder::with_config(DhtConfig {
                        bootstrap_addrs: dht_config.bootstrap_addrs,
                        cancellation_token: Some(token.child_token()),
                        bind_device: bind_device.as_ref(),
                        listen_addr: Some(listen_addr),
                        ..Default::default()
                    })
                    .await
                    .context("error initializing DHT")?
                };

                Some(dht)
            } else {
                None
            };
            let peer_opts = opts
                .connect
                .as_ref()
                .and_then(|p| p.peer_opts)
                .unwrap_or_default();

            async fn persistence_factory(
                opts: &SessionOptions,
                spawner: BlockingSpawner,
            ) -> anyhow::Result<(
                Option<Arc<dyn SessionPersistenceStore>>,
                Arc<dyn BitVFactory>,
            )> {
                macro_rules! make_result {
                    ($store:expr) => {
                        if opts.fastresume {
                            Ok((Some($store.clone()), $store))
                        } else {
                            Ok((Some($store), Arc::new(NonPersistentBitVFactory {})))
                        }
                    };
                }

                match &opts.persistence {
                    Some(SessionPersistenceConfig::Json { folder }) => {
                        let folder = match folder.as_ref() {
                            Some(f) => f.clone(),
                            None => SessionPersistenceConfig::default_json_persistence_folder()?,
                        };

                        let s = Arc::new(
                            JsonSessionPersistenceStore::new(folder, spawner)
                                .await
                                .context("error initializing JsonSessionPersistenceStore")?,
                        );

                        make_result!(s)
                    }
                    #[cfg(feature = "postgres")]
                    Some(SessionPersistenceConfig::Postgres { connection_string }) => {
                        use crate::session_persistence::postgres::PostgresSessionStorage;
                        let p = Arc::new(PostgresSessionStorage::new(connection_string).await?);
                        make_result!(p)
                    }
                    None => Ok((None, Arc::new(NonPersistentBitVFactory {}))),
                }
            }

            const DEFAULT_BLOCKING_THREADS_IF_NOT_SET: usize = 8;
            let spawner = BlockingSpawner::new(
                opts.runtime_worker_threads
                    .unwrap_or(DEFAULT_BLOCKING_THREADS_IF_NOT_SET),
            );

            let (persistence, bitv_factory) = persistence_factory(&opts, spawner.clone())
                .await
                .context("error initializing session persistence store")?;

            let proxy_url = opts.connect.as_ref().and_then(|s| s.proxy_url.as_ref());
            let proxy_config = match proxy_url {
                Some(pu) => Some(
                    SocksProxyConfig::parse(pu)
                        .with_context(|| format!("error parsing proxy url {pu}"))?,
                ),
                None => None,
            };

            let client_name_and_version = opts
                .client_name_and_version
                .unwrap_or_else(|| crate::client_name_and_version().to_owned());

            // qbt-rs: the same client twice, the second one with libtorrent's generic User-Agent
            // for anonymous mode.
            let build_client = |user_agent: &str| -> anyhow::Result<reqwest::Client> {
                let builder = if let Some(proxy_url) = proxy_url {
                    let proxy = reqwest::Proxy::all(proxy_url)
                        .context("error creating the proxy for HTTP requests")?;
                    reqwest::Client::builder().proxy(proxy)
                } else {
                    #[allow(unused_mut)]
                    let mut b = reqwest::Client::builder();
                    #[cfg(not(windows))]
                    if let Some(bd) = opts.bind_device_name.as_ref() {
                        b = b.interface(bd);
                    }
                    b
                };

                builder
                    .user_agent(user_agent)
                    .build()
                    .context("error building HTTP(S) client")
            };
            let reqwest_client = build_client(&client_name_and_version)?;
            let anonymous_reqwest_client = build_client(ANONYMOUS_USER_AGENT)?;

            let stream_connector = Arc::new(
                StreamConnector::new(StreamConnectorArgs {
                    enable_tcp: opts.connect.as_ref().map(|c| c.enable_tcp).unwrap_or(true),
                    // qbt-rs: the proxy may be for tracker requests only.
                    socks_proxy_config: proxy_config
                        .filter(|_| !opts.connect.as_ref().is_some_and(|c| c.proxy_trackers_only)),
                    utp_socket: listen_result.as_ref().and_then(|l| l.utp_socket.clone()),
                    bind_device: bind_device.clone(),
                    ipv4_only: opts.ipv4_only,
                    encryption: opts
                        .connect
                        .as_ref()
                        .map(|c| c.encryption)
                        .unwrap_or_default(),
                })
                .await
                .context("error creating stream connector")?,
            );

            let blocklist = if let Some(blocklist_url) = opts.blocklist_url {
                info!(url = blocklist_url, "loading p2p blocklist");
                let bl = IpRanges::load_from_url(&reqwest_client, &blocklist_url)
                    .await
                    .with_context(|| format!("error reading blocklist from {blocklist_url}"))?;
                info!(len = bl.len(), "loaded blocklist");
                bl
            } else {
                IpRanges::default()
            };

            let allowlist = if let Some(allowlist_url) = opts.allowlist_url {
                info!(url = allowlist_url, "loading p2p allowlist");
                let al = IpRanges::load_from_url(&reqwest_client, &allowlist_url)
                    .await
                    .with_context(|| format!("error reading allowlist from {allowlist_url}"))?;
                info!(len = al.len(), "loaded allowlist");
                Some(al)
            } else {
                None
            };

            // qbt-rs (upstream #666): IPv4 only when asked, or when IPv6 is off on the machine.
            let udp_tracker_client =
                UdpTrackerClient::new(token.clone(), bind_device.as_ref(), opts.ipv4_only)
                    .await
                    .context("error creating UDP tracker client")?;

            let lsd = {
                if opts.disable_local_service_discovery {
                    None
                } else {
                    LocalServiceDiscovery::new(LocalServiceDiscoveryOptions {
                        cancel_token: token.clone(),
                        bind_device: bind_device.as_ref(),
                        ..Default::default()
                    })
                    .await
                    .inspect_err(|e| warn!("error starting local service discovery: {e:#}"))
                    .ok()
                }
            };

            let session = Arc::new(Self {
                marks: Default::default(),
                persistence,
                bitv_factory,
                peer_id,
                dht,
                external_ip: Default::default(),
                upload_slots: Default::default(),
                global_connections: crate::connection_limit::ConnectionLimit::new(None),
                torrent_connections: parking_lot::RwLock::new(opts.peer_limit.or(Some(128))),
                peer_opts,
                spawner: spawner.clone(),
                output_folder: default_output_folder,
                next_id: AtomicUsize::new(0),
                db: RwLock::new(Default::default()),
                _cancellation_token_drop_guard: token.clone().drop_guard(),
                cancellation_token: token,
                announce_port: listen_result.as_ref().and_then(|l| l.announce_port),
                listen_addr: listen_result.as_ref().map(|l| l.addr),
                default_storage_factory: opts.default_storage_factory,
                reqwest_client,
                connector: stream_connector,
                root_span: opts.root_span,
                stats: Arc::new(SessionStats::new()),
                concurrent_initialize_semaphore: Arc::new(tokio::sync::Semaphore::new(
                    opts.concurrent_init_limit.unwrap_or(3),
                )),
                udp_tracker_client,
                ratelimits: Limits::new(opts.ratelimits),
                ipv4_only: opts.ipv4_only,
                trackers: opts.trackers,
                announce_rules: Arc::new(RwLock::new(opts.announce_rules)),
                disable_trackers: opts.disable_trackers,
                peer_limit: opts.peer_limit,
                client_name_and_version,
                disable_pex: opts.disable_pex,
                anonymous_mode: opts.anonymous_mode,
                anonymous_reqwest_client,
                rate_limit_utp: std::sync::atomic::AtomicBool::new(true),
                rate_limit_lan: std::sync::atomic::AtomicBool::new(true),
                disk_options: parking_lot::RwLock::new(opts.disk),

                #[cfg(feature = "disable-upload")]
                _disable_upload: opts.disable_upload,
                blocklist: arc_swap::ArcSwap::from_pointee(blocklist),
                blocked_peers: parking_lot::Mutex::new(std::collections::VecDeque::new()),
                allowlist,
                lsd,
            });

            // qbt-rs: the choker (upload slots, optimistic unchoke) for all torrents.
            session.spawn(
                debug_span!(parent: session.rs(), "choker"),
                "choker",
                crate::choker::task_choker(
                    Arc::downgrade(&session),
                    opts.choke_interval
                        .unwrap_or(crate::choker::DEFAULT_CHOKE_INTERVAL),
                ),
            );

            if let Some(mut listen) = listen_result {
                if let Some(tcp) = listen.tcp_socket.take() {
                    let max_pending_incoming_handshake_checks =
                        listen.max_pending_incoming_handshake_checks;
                    session.spawn(
                        debug_span!(parent: session.rs(), "tcp_listen", addr = ?listen.addr),
                        "tcp_listen",
                        {
                            let this = session.clone();
                            async move {
                                this.task_listener(tcp, max_pending_incoming_handshake_checks)
                                    .await
                            }
                        },
                    );
                }
                let has_utp = listen.utp_socket.is_some();
                if let Some(utp) = listen.utp_socket.take() {
                    let max_pending_incoming_handshake_checks =
                        listen.max_pending_incoming_handshake_checks;
                    session.spawn(
                        debug_span!(parent: session.rs(), "utp_listen", addr = ?listen.addr),
                        "utp_listen",
                        {
                            let this = session.clone();
                            async move {
                                this.task_listener(utp, max_pending_incoming_handshake_checks)
                                    .await
                            }
                        },
                    );
                }
                if listen.enable_upnp_port_forwarding
                    && let Some(announce_port) = listen.announce_port
                {
                    info!(port = announce_port, "starting UPnP port forwarder");
                    let bind_device = bind_device.clone();
                    session.spawn(
                        debug_span!(parent: session.rs(), "upnp_forward", port = announce_port),
                        "upnp_forward",
                        // qbt-rs: uTP peers come in over UDP.
                        Self::task_upnp_port_forwarder(announce_port, has_utp, bind_device),
                    );
                }
                // qbt-rs: NAT-PMP (RFC 6886) at the default gateway.
                if listen.enable_natpmp_port_forwarding
                    && let Some(announce_port) = listen.announce_port
                {
                    info!(port = announce_port, "starting NAT-PMP port forwarder");
                    let weak = Arc::downgrade(&session);
                    session.spawn(
                        debug_span!(parent: session.rs(), "natpmp_forward", port = announce_port),
                        "natpmp_forward",
                        async move {
                            let gateway = crate::natpmp::default_gateway()?;
                            crate::natpmp::run_forever(
                                gateway,
                                vec![announce_port],
                                crate::natpmp::LEASE,
                                move |ip| {
                                    if let Some(session) = weak.upgrade() {
                                        session.external_ip.vote_router(ip.into());
                                    }
                                },
                            )
                            .await
                        },
                    );
                }
            }

            if let Some(persistence) = session.persistence.as_ref() {
                info!("will use {persistence:?} for session persistence");

                let mut ps = persistence.stream_all().await?;
                let mut added_all = false;
                // qbt-rs: tasks, so that they run on all threads (before: futures of this one).
                let mut futs = tokio::task::JoinSet::new();

                while !added_all || !futs.is_empty() {
                    // NOTE: this closure exists purely to workaround rustfmt screwing up when inlining it.
                    let add_torrent_span = |info_hash: &Id20| -> tracing::Span {
                        debug_span!(parent: session.rs(), "add_torrent", info_hash=?info_hash)
                    };
                    tokio::select! {
                        Some(res) = futs.join_next(), if !futs.is_empty() => {
                            if let Err(e) = res.map_err(anyhow::Error::from).flatten() {
                                error!("error adding torrent to session: {e:#}");
                            }
                        }
                        st = ps.next(), if !added_all => {
                            match st {
                                Some(st) => {
                                    // qbt-rs: one broken entry is skipped, not fatal.
                                    let restored = st.and_then(|(id, st)| {
                                        let span = add_torrent_span(st.info_hash());
                                        let (add, mut opts) = st.into_add_torrent()?;
                                        opts.preferred_id = Some(id);
                                        Ok((span, add, opts))
                                    });
                                    let (span, add_torrent, opts) = match restored {
                                        Ok(r) => r,
                                        Err(e) => {
                                            error!("error restoring a torrent: {e:#}");
                                            continue;
                                        }
                                    };
                                    if matches!(add_torrent, AddTorrent::Url(_)) {
                                        // qbt-rs: its .torrent file is gone. Getting the metadata
                                        // from peers can take forever, so don't wait for it.
                                        let weak = Arc::downgrade(&session);
                                        session.spawn(span, "restore_from_magnet", async move {
                                            if let Some(session) = weak.upgrade() {
                                                session.add_torrent(add_torrent, Some(opts)).await?;
                                            }
                                            Ok(())
                                        });
                                        continue;
                                    }
                                    let session = session.clone();
                                    let fut = async move {
                                        session.add_torrent(add_torrent, Some(opts)).await?;
                                        Ok(())
                                    };
                                    futs.spawn(fut.instrument(span));
                                },
                                None => added_all = true
                            };
                        }
                    };
                }
            }

            session.start_speed_estimator_updater();

            Ok(session)
        }
        .boxed()
    }

    async fn check_incoming_connection(
        self: Arc<Self>,
        addr: SocketAddr,
        kind: ConnectionKind,
        mut reader: BoxAsyncReadVectored,
        writer: BoxAsyncWrite,
    ) -> anyhow::Result<(Arc<TorrentStateLive>, CheckedIncomingConnection)> {
        let rwtimeout = self
            .peer_opts
            .read_write_timeout
            .unwrap_or_else(|| Duration::from_secs(10));

        let incoming_ip = addr.ip();
        if self.blocklist.load().has(incoming_ip) {
            self.stats
                .counters
                .blocked_incoming
                .fetch_add(1, Ordering::Relaxed);
            self.note_blocked_peer(addr, BlockedPeerKind::Incoming);
            bail!("Incoming ip {incoming_ip} is in blocklist");
        }
        if self.allowlist.as_ref().is_some_and(|l| !l.has(incoming_ip)) {
            self.stats
                .counters
                .blocked_incoming
                .fetch_add(1, Ordering::Relaxed);
            bail!("Incoming ip {incoming_ip} is not in allowlist");
        }

        // qbt-rs: a plaintext handshake starts with "\x13BitTorrent protocol"; anything else is an
        // encrypted (MSE/PE) handshake. Either way the bytes read here are put back in front.
        let policy = self.connector.encryption();
        let mut first = [0u8; 20];
        tokio::time::timeout(
            rwtimeout,
            tokio::io::AsyncReadExt::read_exact(&mut reader, &mut first),
        )
        .await
        .context("timeout reading handshake")?
        .context("error reading handshake")?;
        let mut encrypted = None;
        let (mut reader, writer): (BoxAsyncReadVectored, BoxAsyncWrite) =
            if &first == crate::mse::BT_HANDSHAKE_PREFIX {
                if policy == crate::mse::EncryptionPolicy::Required {
                    bail!("plaintext connection refused: encryption is required");
                }
                let reader = crate::mse::MseReader::new(reader, first.to_vec(), None);
                (Box::new(reader), writer)
            } else {
                if policy == crate::mse::EncryptionPolicy::Disabled {
                    bail!("not a BitTorrent handshake (protocol encryption is disabled)");
                }
                let candidates: Vec<([u8; 20], Id20)> = self
                    .db
                    .read()
                    .torrents
                    .values()
                    .flat_map(|t| t.handshake_info_hashes())
                    .map(|ih| (crate::mse::req2_hash(&ih), ih))
                    .collect();
                let mut writer = writer;
                let established = tokio::time::timeout(
                    rwtimeout,
                    crate::mse::respond(&mut reader, &mut writer, &first, policy, |h| {
                        candidates.iter().find(|(r, _)| r == h).map(|(_, ih)| *ih)
                    }),
                )
                .await
                .context("timeout during encrypted handshake")??;
                trace!(
                    ?addr,
                    selected = established.selected,
                    "encrypted handshake done"
                );
                encrypted = Some(established.selected == crate::mse::CRYPTO_RC4);
                let reader =
                    crate::mse::MseReader::new(reader, established.prefix, established.read_cipher);
                let writer = crate::mse::MseWriter::new(writer, established.write_cipher);
                (Box::new(reader), Box::new(writer))
            };

        let mut read_buf = ReadBuf::new();
        let h = read_buf
            .read_handshake(&mut reader, rwtimeout)
            .await
            .context("error reading handshake")?;
        trace!("received handshake from {addr}: {:?}", h);

        if h.peer_id == self.peer_id {
            bail!("seems like we are connecting to ourselves, ignoring");
        }

        let (id, torrent) = self
            .db
            .read()
            .torrents
            .iter()
            // qbt-rs: hybrid torrents also accept the truncated v2 info hash (BEP 52).
            .find(|(_, t)| t.handshake_info_hashes().contains(&h.info_hash))
            .map(|(id, t)| (*id, t.clone()))
            .with_context(|| format!("didn't find a matching torrent {:?}", h.info_hash))?;

        let live = torrent
            .live_wait_initializing(Duration::from_secs(5))
            .await
            .with_context(|| format!("torrent {id} is not live, ignoring connection"))?;

        Ok((
            live,
            CheckedIncomingConnection {
                addr,
                reader,
                writer,
                kind,
                handshake: h,
                read_buf,
                encrypted,
            },
        ))
    }

    async fn task_listener<A: Accept>(
        self: Arc<Self>,
        l: A,
        max_pending_incoming_handshake_checks: usize,
    ) -> anyhow::Result<()> {
        let mut futs = FuturesUnordered::new();
        let session = Arc::downgrade(&self);
        drop(self);
        let mut accept_after = tokio::time::Instant::now();

        loop {
            let accept = async {
                tokio::time::sleep_until(accept_after).await;
                l.accept().await
            };
            tokio::select! {
                r = accept, if futs.len() < max_pending_incoming_handshake_checks => {
                    match r {
                        Ok((addr, (read, write))) => {
                            trace!("accepted connection from {addr}");
                            let session = session.upgrade().context("session is dead")?;
                            let span = debug_span!(parent: session.rs(), "incoming", addr=%addr);
                            futs.push(
                                session.check_incoming_connection(addr, A::KIND, Box::new(read), Box::new(write))
                                    .map_err(|e| {
                                        debug!("error checking incoming connection: {e:#}");
                                        e
                                    })
                                    .instrument(span)
                            );
                        }
                        Err(e) => {
                            warn!("error accepting: {e:#}");
                            // Whatever is the reason, ensure we are not stuck trying to
                            // accept indefinitely. Handshakes in progress go on meanwhile.
                            accept_after = tokio::time::Instant::now() + Duration::from_secs(10);
                        }
                    }
                },
                // qbt-rs: errors have to match too: select! drops a branch whose pattern doesn't
                // match and waits for the others, so one failed handshake kept all the others
                // waiting until somebody new connected.
                Some(r) = futs.next(), if !futs.is_empty() => {
                    let Ok((live, checked)) = r else { continue };
                    let (addr, kind) = (checked.addr, checked.kind);
                    if let Err(e) = live.add_incoming_peer(checked) {
                        warn!(?addr, ?kind, "error handing over incoming connection: {e:#}");
                    }
                },
                else => continue,
            }
        }
    }

    async fn task_upnp_port_forwarder(
        port: u16,
        udp: bool,
        bind_device: Option<BindDevice>,
    ) -> anyhow::Result<()> {
        let pf = librqbit_upnp::UpnpPortForwarder::new(vec![port], None, bind_device)?.and_udp(udp);
        pf.run_forever().await
    }

    pub fn get_dht(&self) -> Option<&Dht> {
        self.dht.as_ref()
    }

    fn merge_peer_opts(&self, other: Option<PeerConnectionOptions>) -> PeerConnectionOptions {
        let other = match other {
            Some(o) => o,
            None => self.peer_opts,
        };
        PeerConnectionOptions {
            connect_timeout: other.connect_timeout.or(self.peer_opts.connect_timeout),
            read_write_timeout: other
                .read_write_timeout
                .or(self.peer_opts.read_write_timeout),
            keep_alive_interval: other
                .keep_alive_interval
                .or(self.peer_opts.keep_alive_interval),
            max_request_window: other
                .max_request_window
                .or(self.peer_opts.max_request_window),
        }
    }

    /// Spawn a task in the context of the session.
    #[track_caller]
    pub fn spawn(
        &self,
        span: tracing::Span,
        name: impl Into<Cow<'static, str>>,
        fut: impl std::future::Future<Output = anyhow::Result<()>> + Send + 'static,
    ) {
        spawn_with_cancel(span, name, self.cancellation_token.clone(), fut);
    }

    pub(crate) fn rs(&self) -> Option<tracing::Id> {
        self.root_span.as_ref().and_then(|s| s.id())
    }

    /// Stop the session and all managed tasks.
    pub async fn stop(&self) {
        let torrents = self
            .db
            .read()
            .torrents
            .values()
            .cloned()
            .collect::<Vec<_>>();
        for torrent in torrents {
            if let Err(e) = torrent.pause() {
                debug!("error pausing torrent: {e:#}");
            }
        }
        self.cancellation_token.cancel();
        // this sucks, but hopefully will be enough
        // qbt-rs (upstream #735): pausing queued a write of each torrent's bitfield; wait for
        // those too (they could take longer than the second on a slow disk), but not forever.
        let flushed =
            tokio::time::timeout(Duration::from_secs(5), self.bitv_factory.wait_flushed());
        let ((), flushed) = tokio::join!(tokio::time::sleep(Duration::from_secs(1)), flushed);
        if flushed.is_err() {
            warn!("timed out waiting for the bitfields to be written");
        }
    }

    /// qbt-rs: write every running torrent's bitfield (the pieces verified so far) to disk and
    /// wait for it (at most 5 s), without pausing anything. For when the process may be killed
    /// soon, e.g. before the computer is shut down. Only does something with session persistence.
    pub async fn flush_bitfields(&self) {
        let live = self
            .with_torrents(|torrents| torrents.filter_map(|(_, t)| t.live()).collect::<Vec<_>>());
        for torrent in live {
            torrent.flush_bitv();
        }
        if tokio::time::timeout(Duration::from_secs(5), self.bitv_factory.wait_flushed())
            .await
            .is_err()
        {
            warn!("timed out waiting for the bitfields to be written");
        }
    }

    /// qbt-rs: whether the session's rate limits apply to uTP peers and to peers on the local
    /// network (qBittorrent's "Apply rate limit to µTP protocol" / "to peers on LAN", both on by
    /// default). Per-torrent limits always apply.
    pub fn set_rate_limit_scope(&self, utp: bool, lan: bool) {
        self.rate_limit_utp
            .store(utp, std::sync::atomic::Ordering::Relaxed);
        self.rate_limit_lan
            .store(lan, std::sync::atomic::Ordering::Relaxed);
    }

    pub fn rate_limit_scope(&self) -> (bool, bool) {
        (
            self.rate_limit_utp
                .load(std::sync::atomic::Ordering::Relaxed),
            self.rate_limit_lan
                .load(std::sync::atomic::Ordering::Relaxed),
        )
    }

    /// qbt-rs: how files are kept on disk.
    pub fn disk_options(&self) -> crate::storage::DiskOptions {
        *self.disk_options.read()
    }

    /// qbt-rs: change how files are kept on disk. Like qBittorrent's
    /// handleAppendExtensionToggled() / handleUnwantedFolderToggled(), the files of every
    /// torrent are renamed right away; preallocation applies the next time a torrent starts
    /// or a file is selected.
    pub fn set_disk_options(&self, options: crate::storage::DiskOptions) {
        let old = std::mem::replace(&mut *self.disk_options.write(), options);
        if (old.append_extension, old.unwanted_folder)
            != (options.append_extension, options.unwanted_folder)
        {
            let torrents: Vec<_> = self.with_torrents(|t| t.map(|(_, t)| t.clone()).collect());
            for t in torrents {
                t.sync_file_names(None);
            }
        }
    }

    /// qbt-rs: the client name for extension handshakes; empty (left out) in anonymous mode.
    pub(crate) fn peer_client_name(&self) -> String {
        if self.anonymous_mode {
            String::new()
        } else {
            self.client_name_and_version.clone()
        }
    }

    /// qbt-rs: the HTTP client for web seeds (a generic User-Agent in anonymous mode).
    pub(crate) fn web_seed_client(&self) -> reqwest::Client {
        if self.anonymous_mode {
            self.anonymous_reqwest_client.clone()
        } else {
            self.reqwest_client.clone()
        }
    }

    /// qbt-rs: replaces the blocklist (qBittorrent's IP filter and banned IPs) with these inclusive
    /// ranges, and disconnects connected peers it blocks. Returns how many were disconnected.
    pub fn set_ip_filter(
        &self,
        ranges: impl IntoIterator<Item = std::ops::RangeInclusive<std::net::IpAddr>>,
    ) -> usize {
        let (mut v4, mut v6) = (Vec::new(), Vec::new());
        for range in ranges {
            match (*range.start(), *range.end()) {
                (std::net::IpAddr::V4(a), std::net::IpAddr::V4(b)) if a <= b => {
                    v4.push(a..std::net::Ipv4Addr::from_bits(b.to_bits().saturating_add(1)))
                }
                (std::net::IpAddr::V6(a), std::net::IpAddr::V6(b)) if a <= b => {
                    v6.push(a..std::net::Ipv6Addr::from_bits(b.to_bits().saturating_add(1)))
                }
                _ => {}
            }
        }
        let list = Arc::new(IpRanges::new(v4, v6));
        self.blocklist.store(list.clone());
        let lives: Vec<_> = self.with_torrents(|it| it.filter_map(|(_, t)| t.live()).collect());
        let disconnected: Vec<SocketAddr> = lives
            .iter()
            .flat_map(|live| live.disconnect_peers(|ip| list.has(ip)))
            .collect();
        for addr in &disconnected {
            self.note_blocked_peer(*addr, BlockedPeerKind::Disconnected);
        }
        disconnected.len()
    }

    /// qbt-rs: remember a peer the blocklist kept out. Only the most recent ones are kept.
    pub(crate) fn note_blocked_peer(&self, addr: SocketAddr, kind: BlockedPeerKind) {
        const MAX_BLOCKED_PEERS: usize = 1000;
        let mut list = self.blocked_peers.lock();
        if list.len() >= MAX_BLOCKED_PEERS {
            list.pop_front();
        }
        list.push_back(BlockedPeer { addr, kind });
    }

    /// qbt-rs: peers the IP filter kept out or disconnected since the last call, oldest first
    /// (libtorrent's peer_blocked_alert with reason ip_filter, which qBittorrent shows in its
    /// "Blocked IPs" log). At most the last 1000 are kept between calls.
    pub fn take_blocked_peers(&self) -> Vec<BlockedPeer> {
        self.blocked_peers.lock().drain(..).collect()
    }

    /// qbt-rs: the most peer connections (`None` = unlimited) for the whole session and per
    /// torrent (qBittorrent's MaxConnections / MaxConnectionsPerTorrent, defaults 500 and 100).
    /// Applies right away; lowering a limit doesn't drop connections, new ones wait until the
    /// count is below it. Torrents added with their own `peer_limit` keep it.
    pub fn set_connection_limits(&self, global: Option<usize>, per_torrent: Option<usize>) {
        self.global_connections.set(global);
        *self.torrent_connections.write() = per_torrent;
        let lives: Vec<_> = self.with_torrents(|it| it.filter_map(|(_, t)| t.live()).collect());
        for live in lives {
            if live.torrent().options.peer_limit.is_none() {
                live.set_peer_limit(per_torrent);
            }
        }
    }

    pub fn connection_limits(&self) -> (Option<usize>, Option<usize>) {
        (
            self.global_connections.get(),
            *self.torrent_connections.read(),
        )
    }

    /// qbt-rs: upload slots (`None` = unlimited) for the whole session and per torrent;
    /// defaults to qBittorrent's 20 and 4.
    pub fn set_upload_slots(&self, global: Option<u32>, per_torrent: Option<u32>) {
        self.upload_slots.set(global, per_torrent);
    }

    pub fn upload_slots(&self) -> (Option<u32>, Option<u32>) {
        self.upload_slots.get()
    }

    /// Run a callback given the currently managed torrents.
    pub fn with_torrents<R>(
        &self,
        callback: impl Fn(&mut dyn Iterator<Item = (TorrentId, &ManagedTorrentHandle)>) -> R,
    ) -> R {
        callback(&mut self.db.read().torrents.iter().map(|(id, t)| (*id, t)))
    }

    /// qbt-rs: how busy the disk is.
    pub fn disk_stats(&self) -> crate::DiskStatsSnapshot {
        self.spawner.disk_stats().snapshot()
    }

    /// qbt-rs: how many torrents there are.
    pub fn torrent_count(&self) -> usize {
        self.db.read().torrents.len()
    }

    /// qbt-rs: the torrents that were added, or whose [`ManagedTorrent::activity`] may have
    /// changed, since the last call, so that a program with thousands of torrents doesn't have to
    /// look at all of them. Transferred bytes don't count: torrents with peers or web seeds have
    /// to be looked at every time. For one caller only: each change is reported once.
    pub fn take_changed_torrents(&self) -> Vec<ManagedTorrentHandle> {
        self.marked(&self.marks.changed, |marks| &marks.changed)
    }

    /// qbt-rs: whether [`take_changed_torrents`](Self::take_changed_torrents) has something.
    pub fn has_changed_torrents(&self) -> bool {
        !self.marks.changed.is_empty()
    }

    pub(crate) fn take_transferring_torrents(&self) -> Vec<ManagedTorrentHandle> {
        self.marked(&self.marks.transfers, |marks| &marks.transfers)
    }

    fn marked(
        &self,
        all: &crate::torrent_marks::MarkedTorrents,
        mark: impl Fn(&crate::torrent_marks::TorrentMarks) -> &crate::torrent_marks::Mark,
    ) -> Vec<ManagedTorrentHandle> {
        let ids = all.take();
        let db = self.db.read();
        let torrents = ids.iter().filter_map(|id| db.torrents.get(id)).cloned();
        torrents
            .inspect(|t| mark(&t.shared.marks).clear())
            .collect()
    }

    /// Add a torrent to the session.
    #[inline(never)]
    pub fn add_torrent<'a>(
        self: &'a Arc<Self>,
        add: AddTorrent<'a>,
        opts: Option<AddTorrentOptions>,
    ) -> BoxFuture<'a, anyhow::Result<AddTorrentResponse>> {
        async move {
            let mut opts = opts.unwrap_or_default();
            let add_res = match add {
                AddTorrent::Url(magnet)
                    if magnet.starts_with("magnet:") || is_bare_info_hash(&magnet) =>
                {
                    let magnet = Magnet::parse(&magnet)
                        .context("provided path is not a valid magnet URL")?;
                    // qbt-rs: a v2-only magnet ("btmh" only) is found under the truncated v2
                    // hash (BEP 52); hybrid magnets use the v1 hash.
                    let info_hash = magnet
                        .as_id20()
                        .or_else(|| magnet.as_id32().map(|v2| v2.truncate_for_dht()))
                        .context("magnet link has no info hash")?;
                    let magnet_v2 = magnet
                        .as_id20()
                        .is_none()
                        .then(|| magnet.as_id32())
                        .flatten();
                    if let Some(so) = magnet.get_select_only() {
                        // Only overwrite opts.only_files if user didn't specify
                        if opts.only_files.is_none() {
                            opts.only_files = Some(so);
                        }
                    }

                    InternalAddResult {
                        info_hash,
                        info_hash_v2: magnet_v2,
                        // qbt-rs: each has a tier of its own, as in libtorrent.
                        trackers: TrackerList::from_strings(&magnet.trackers, None),
                        // qbt-rs: "ws" parameters (BEP 19) of the magnet link.
                        web_seeds: magnet
                            .web_seeds
                            .iter()
                            .filter_map(|w| url::Url::parse(w).ok())
                            .filter(|u| matches!(u.scheme(), "http" | "https"))
                            .collect(),
                        metadata: None,
                        name: magnet.name,
                    }
                }
                other => {
                    let torrent = match other {
                        AddTorrent::Url(url)
                            if url.starts_with("http://") || url.starts_with("https://") =>
                        {
                            torrent_from_url(
                                &self.reqwest_client,
                                &url,
                                opts.torrent_file_size_limit,
                            )
                            .await?
                        }
                        AddTorrent::Url(url) => {
                            bail!(
                                "unsupported URL {:?}. Supporting magnet:, http:, and https",
                                url
                            )
                        }
                        AddTorrent::TorrentFileBytes(bytes) => {
                            torrent_from_bytes(bytes).context("error decoding torrent")?
                        }
                    };

                    let web_seeds =
                        crate::web_seed::url_list_from_torrent_bytes(&torrent.torrent_bytes);
                    InternalAddResult {
                        info_hash: torrent.meta.info_hash,
                        info_hash_v2: None,
                        web_seeds,
                        trackers: trackers_of_torrent(&torrent.meta),
                        metadata: Some(TorrentMetadata::new(
                            torrent.meta.info.data.validate()?,
                            torrent.torrent_bytes,
                            torrent.meta.info.raw_bytes.0,
                        )?),
                        name: None,
                    }
                }
            };

            self.add_torrent_internal(add_res, opts).await
        }
        .instrument(debug_span!(parent: self.rs(), "add_torrent"))
        .boxed()
    }

    async fn add_torrent_internal(
        self: &Arc<Self>,
        add_res: InternalAddResult,
        mut opts: AddTorrentOptions,
    ) -> anyhow::Result<AddTorrentResponse> {
        let InternalAddResult {
            info_hash,
            info_hash_v2: magnet_v2,
            metadata,
            mut trackers,
            web_seeds,
            name,
        } = add_res;

        // qbt-rs: look for a duplicate first (qBittorrent does), so adding a magnet link of a torrent
        // we already have doesn't fetch its metadata from peers again.
        if !opts.list_only
            && let Some(handle) = self.db.read().by_hash(&info_hash).cloned()
        {
            if opts.merge_trackers_on_duplicate {
                self.merge_trackers_into(
                    &handle,
                    trackers.iter().cloned(),
                    web_seeds.iter().cloned(),
                    metadata.as_ref().is_some_and(|m| m.info.info().private),
                );
            }
            return Ok(AddTorrentResponse::AlreadyManaged(handle.id(), handle));
        }

        let private = metadata.as_ref().is_some_and(|m| m.info.info().private);
        if let Some(list) = opts.tracker_list.take() {
            trackers = list;
        } else if let Some(custom) = opts.trackers.take()
            && !private
        {
            // qbt-rs: like qBittorrent's "automatically add these trackers": also to magnet links,
            // not to private torrents, after the torrent's own.
            let custom = TrackerList::from_strings(custom, opts.tracker_tiers.as_deref());
            trackers.append(custom);
        }
        // qbt-rs: created before the torrent so the first announces are recorded too.
        let tracker_statuses = TrackerStatuses::default();
        let peer_sources = crate::peer_source::PeerSources::default();

        let make_peer_rx = || {
            self.make_peer_rx(
                info_hash,
                &trackers,
                !opts.paused && !opts.list_only,
                opts.force_tracker_interval,
                opts.initial_peers.clone().unwrap_or_default(),
                private,
                tracker_statuses.clone(),
                peer_sources.clone(),
            )
        };

        let mut seen_peers = Vec::new();

        let (metadata, peer_rx) = {
            match metadata {
                Some(metadata) => {
                    let mut peer_rx = None;
                    if !opts.paused && !opts.list_only {
                        peer_rx = make_peer_rx();
                    }
                    (metadata, peer_rx)
                }
                None => {
                    let peer_rx = make_peer_rx()
                        .filter(|_| self.has_peer_source(&trackers, &opts, &peer_sources))
                        .context(
                            "no known way to resolve peers (no DHT, no trackers, no initial_peers)",
                        )?;
                    let resolved_magnet = self
                        .resolve_magnet(info_hash, magnet_v2, peer_rx, &trackers, opts.peer_opts)
                        .await?;

                    // Add back seen_peers into the peer stream, as we consumed some peers
                    // while resolving the magnet.
                    seen_peers = resolved_magnet.seen_peers.clone();
                    let peer_rx = Some(
                        merge_streams(
                            resolved_magnet.peer_rx,
                            futures::stream::iter(resolved_magnet.seen_peers),
                        )
                        .boxed(),
                    );
                    (resolved_magnet.metadata, peer_rx)
                }
            }
        };

        trace!("Torrent metadata: {:#?}", &metadata.info.info());

        let only_files = compute_only_files(
            &metadata.info,
            opts.only_files,
            opts.only_files_regex,
            opts.excluded_file_names.as_ref(),
            opts.list_only,
        )?;

        if opts.save_path.is_some() && opts.output_folder.is_some() {
            bail!("you can't provide both output_folder and save_path")
        }
        let save_root = opts
            .save_path
            .as_ref()
            .map(PathBuf::from)
            .unwrap_or_else(|| self.output_folder.clone());
        let output_folder = match (opts.output_folder, opts.sub_folder) {
            // qbt-rs: no folder of its own means the save path itself (joining an empty path would
            // leave a trailing slash).
            (None, None) => {
                match content_root_for_layout(&metadata.info, name.as_deref(), opts.content_layout)?
                {
                    Some(root) => save_root.join(root),
                    None => save_root,
                }
            }
            (Some(o), None) => PathBuf::from(o),
            (Some(_), Some(_)) => {
                bail!("you can't provide both output_folder and sub_folder")
            }
            (None, Some(s)) => save_root.join(s),
        };

        if opts.list_only {
            return Ok(AddTorrentResponse::ListOnly(ListOnlyResponse {
                info_hash,
                info: metadata.info,
                only_files,
                output_folder,
                seen_peers,
                torrent_bytes: metadata.torrent_bytes,
            }));
        }

        let storage_factory = opts
            .storage_factory
            .take()
            .or_else(|| self.default_storage_factory.as_ref().map(|f| f.clone_box()))
            .unwrap_or_else(|| FilesystemStorageFactory::default().boxed());

        let id = if let Some(id) = opts.preferred_id {
            id
        } else if let Some(p) = self.persistence.as_ref() {
            p.next_id().await?
        } else {
            self.next_id
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        };

        let _permit = self.spawner.semaphore().acquire_owned().await?;

        let (managed_torrent, metadata) = {
            let mut g = self.db.write();
            if let Some(handle) = g.by_hash(&info_hash) {
                return Ok(AddTorrentResponse::AlreadyManaged(
                    handle.id(),
                    handle.clone(),
                ));
            }
            if let Some(existing) = g.torrents.get(&id) {
                bail!(
                    "torrent id {id} is already used by a different torrent {:?}",
                    existing.info_hash()
                );
            }

            let span = debug_span!(parent: self.rs(), "torrent", id);
            let peer_opts = self.merge_peer_opts(opts.peer_opts);
            let metadata = Arc::new(metadata);
            // qbt-rs
            let marks = self.marks.for_torrent(id);
            tracker_statuses.on_change({
                let marks = marks.clone();
                move || marks.changed.set()
            });
            let minfo = Arc::new(ManagedTorrentShared {
                id,
                marks,
                span,
                info_hash,
                trackers: parking_lot::RwLock::new(trackers),
                web_seeds: crate::web_seed::WebSeeds::new(web_seeds),
                tracker_statuses: tracker_statuses.clone(),
                spawner: self.spawner.clone(),
                peer_id: self.peer_id,
                storage_factory,
                options: ManagedTorrentOptions {
                    force_tracker_interval: opts.force_tracker_interval,
                    peer_connect_timeout: peer_opts.connect_timeout,
                    peer_read_write_timeout: peer_opts.read_write_timeout,
                    peer_max_request_window: peer_opts.max_request_window,
                    allow_overwrite: opts.overwrite,
                    output_folder: RwLock::new(output_folder),
                    initial_peers: opts.initial_peers.clone().unwrap_or_default(),
                    // qbt-rs: only the torrent's own limit; otherwise the session's current
                    // per-torrent limit applies (set_connection_limits).
                    peer_limit: opts.peer_limit,
                    #[cfg(feature = "disable-upload")]
                    _disable_upload: self._disable_upload,
                },
                ratelimits: Arc::new(Limits::new(opts.ratelimits)),
                peer_sources,
                connector: self.connector.clone(),
                session: Arc::downgrade(self),
                magnet_name: name,
                client_name_and_version: self.peer_client_name(),
            });

            let initializing = Arc::new(TorrentStateInitializing::new(
                minfo.clone(),
                metadata.clone(),
                only_files.clone(),
                self.spawner
                    .block_in_place(|| minfo.storage_factory.create_and_init(&minfo, &metadata))?,
                false,
            ));
            let handle = Arc::new(ManagedTorrent {
                locked: RwLock::new(ManagedTorrentLocked {
                    paused: opts.paused,
                    state: ManagedTorrentState::Initializing(initializing),
                    only_files,
                    file_priorities: None,
                    sequential: false,
                    first_last_piece: false,
                    super_seeding: false,
                }),
                state_change_notify: Notify::new(),
                shared: minfo,
                metadata: ArcSwapOption::new(Some(metadata.clone())),
                moving: Default::default(),
            });

            g.add_torrent(handle.clone(), id);
            handle.shared.marks.changed.set();
            (handle, metadata)
        };

        if let Some(p) = self.persistence.as_ref()
            && let Err(e) = p.store(id, &managed_torrent).await
        {
            self.db.write().remove_torrent(id);
            return Err(e);
        }

        let _e = managed_torrent.shared.span.clone().entered();

        managed_torrent
            .start(peer_rx, opts.paused)
            .context("error starting torrent")?;

        if let Some(name) = metadata.info.name() {
            info!(?name, "added torrent");
        }

        Ok(AddTorrentResponse::Added(id, managed_torrent))
    }

    pub fn get(&self, id: TorrentIdOrHash) -> Option<ManagedTorrentHandle> {
        match id {
            TorrentIdOrHash::Id(id) => self.db.read().torrents.get(&id).cloned(),
            TorrentIdOrHash::Hash(hash) => self.db.read().by_hash(&hash).cloned(),
        }
    }

    pub async fn delete(&self, id: TorrentIdOrHash, delete_files: bool) -> anyhow::Result<()> {
        let id = match id {
            TorrentIdOrHash::Id(id) => id,
            TorrentIdOrHash::Hash(h) => self
                .db
                .read()
                .by_hash(&h)
                .map(|t| t.id())
                .context("no such torrent in db")?,
        };
        let removed = self
            .db
            .write()
            .remove_torrent(id)
            .with_context(|| format!("torrent with id {id} did not exist"))?;

        if let Err(e) = removed.pause() {
            debug!("error pausing torrent before deletion: {e:#}")
        }

        let metadata = removed.metadata.load_full().expect("TODO");

        let storage = removed
            .with_state_mut(|s| match s.take() {
                ManagedTorrentState::Initializing(p) => p.files.take().ok(),
                ManagedTorrentState::Paused(p) => Some(p.files),
                ManagedTorrentState::Live(l) => l
                    .pause()
                    // inspect_err not available in 1.75
                    .map_err(|e| {
                        warn!(?id, "error pausing torrent: {e:#}");
                        e
                    })
                    .ok()
                    .map(|p| p.files),
                _ => None,
            })
            .map(Ok)
            .unwrap_or_else(|| {
                removed
                    .shared
                    .storage_factory
                    .create(removed.shared(), &metadata)
            });

        if let Some(p) = self.persistence.as_ref() {
            if let Err(e) = p.delete(id).await {
                error!(
                    ?id,
                    "error deleting torrent from persistence database: {e:#}"
                );
            } else {
                debug!(?id, "deleted torrent from persistence database")
            }
        }

        // qbt-rs: the part file (what files nobody wanted held of shared pieces) goes either
        // way: qBittorrent removes it with lt::session::delete_partfile when files are kept too.
        let part_file = removed
            .output_folder()
            .join(crate::storage::filesystem::part_file_name(
                &removed.info_hash(),
            ));
        match std::fs::remove_file(&part_file) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                warn!(?id, "error removing {part_file:?}: {e:#}")
            }
            _ => {}
        }

        match (storage, delete_files) {
            (Err(e), true) => return Err(e).context("torrent deleted, but could not delete files"),
            (Ok(storage), true) => {
                debug!("will delete files");
                self.spawner
                    .block_in_place(|| remove_files_and_dirs(&metadata.file_infos, &storage));
                if removed.output_folder() != self.output_folder
                    && let Err(e) = storage.remove_directory_if_empty(Path::new(""))
                {
                    warn!(?id, "error removing {:?}: {e:#}", removed.output_folder())
                }
            }
            (_, false) => {
                debug!("not deleting files")
            }
        };

        info!(id, "deleted torrent");
        Ok(())
    }

    pub fn make_peer_rx_managed_torrent(
        self: &Arc<Self>,
        t: &Arc<ManagedTorrent>,
        announce: bool,
    ) -> Option<PeerStream> {
        let is_private = t.with_metadata(|m| m.info.info().private).unwrap_or(false);
        self.make_peer_rx(
            t.info_hash(),
            &t.trackers(),
            announce,
            t.shared().options.force_tracker_interval,
            t.shared().options.initial_peers.clone(),
            is_private,
            t.shared().tracker_statuses.clone(),
            t.shared().peer_sources.clone(),
        )
    }

    /// qbt-rs: whether there is any way to find peers for a magnet link's metadata.
    fn has_peer_source(
        &self,
        trackers: &TrackerList,
        opts: &AddTorrentOptions,
        sources: &crate::peer_source::PeerSources,
    ) -> bool {
        use crate::peer_source::{FROM_DHT, FROM_LSD};
        (self.dht.is_some() && !sources.is_disabled(FROM_DHT))
            || (self.lsd.is_some() && !sources.is_disabled(FROM_LSD))
            || opts.initial_peers.as_ref().is_some_and(|p| !p.is_empty())
            || (!self.disable_trackers
                && self
                    .announce_list(trackers, false)
                    .iter()
                    .any(|t| t.is_supported()))
    }

    /// qbt-rs: the trackers to announce a torrent to: its own and the session's, which a private
    /// torrent must not be told to.
    fn announce_list(&self, trackers: &TrackerList, is_private: bool) -> TrackerList {
        let mut list = trackers.clone();
        if !is_private {
            list.append(TrackerList::from_tiers(
                self.trackers.iter().cloned().map(Some),
            ));
        }
        list
    }

    // Get a peer stream from both DHT and trackers.
    // qbt-rs: one more argument (tracker_statuses); same allowance as TrackerComms::start.
    #[allow(clippy::too_many_arguments)]
    fn make_peer_rx(
        self: &Arc<Self>,
        info_hash: Id20,
        trackers: &TrackerList,
        announce: bool,
        force_tracker_interval: Option<Duration>,
        initial_peers: Vec<SocketAddr>,
        is_private: bool,
        tracker_statuses: TrackerStatuses,
        sources: crate::peer_source::PeerSources,
    ) -> Option<PeerStream> {
        use crate::peer_source::{FROM_DHT, FROM_LSD, FROM_TRACKER};
        let tag = |source: u8| {
            let sources = sources.clone();
            move |addr: &SocketAddr| sources.mark(*addr, source)
        };
        // qbt-rs: a source turned off for this torrent isn't started, and one turned off later
        // ends at its next peer (set_peer_discovery).
        let still_on = |source: u8| {
            let sources = sources.clone();
            move |_: &SocketAddr| futures::future::ready(!sources.is_disabled(source))
        };
        let dht_rx = if is_private || sources.is_disabled(FROM_DHT) {
            None
        } else {
            self.dht.as_ref().map(|dht| {
                dht.get_peers(info_hash, if announce { self.announce_port } else { None })
                    .take_while(still_on(FROM_DHT))
                    .inspect(tag(FROM_DHT))
            })
        };

        let lsd_rx = if is_private || sources.is_disabled(FROM_LSD) {
            None
        } else {
            self.lsd.as_ref().map(|lsd| {
                lsd.announce(info_hash, if announce { self.announce_port } else { None })
                    .take_while(still_on(FROM_LSD))
                    .inspect(tag(FROM_LSD))
            })
        };

        tracker_statuses.set_list(self.announce_list(trackers, is_private));
        // qbt-rs: also when there are no trackers: some can be added while the torrent runs.
        let tracker_rx = (!self.disable_trackers).then(|| {
            TrackerComms::start(
                info_hash,
                self.peer_id,
                Box::new(PeerRxTorrentInfo {
                    info_hash,
                    session: Arc::downgrade(self),
                }),
                force_tracker_interval,
                // qbt-rs: BEP 27: only one tracker at a time, another one when it fails. (Peers
                // of the one before stay connected, as in libtorrent.)
                if is_private {
                    Arc::new(RwLock::new(AnnounceRules::ONE_AT_A_TIME))
                } else {
                    self.announce_rules.clone()
                },
                self.announce_port().unwrap_or(4240),
                // qbt-rs: anonymous mode hides the client from public torrents' trackers
                // (libtorrent keeps the real User-Agent for private trackers, some require it).
                if self.anonymous_mode && !is_private {
                    self.anonymous_reqwest_client.clone()
                } else {
                    self.reqwest_client.clone()
                },
                self.udp_tracker_client.clone(),
                tracker_statuses,
            )
            .inspect(tag(FROM_TRACKER))
        });

        let initial_peers_rx = if initial_peers.is_empty() {
            None
        } else {
            Some(futures::stream::iter(initial_peers))
        };
        merge_two_optional_streams(
            merge_two_optional_streams(
                merge_two_optional_streams(dht_rx, tracker_rx),
                initial_peers_rx,
            ),
            lsd_rx,
        )
    }

    pub(crate) async fn try_update_persistence_metadata(&self, handle: &ManagedTorrentHandle) {
        if let Some(p) = self.persistence.as_ref()
            && let Err(e) = p.update_metadata(handle.id(), handle).await
        {
            warn!(storage=?p, error=?e, "error updating metadata")
        }
    }

    pub async fn pause(&self, handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
        handle.pause()?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    pub async fn unpause(self: &Arc<Self>, handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
        let peer_rx = self.make_peer_rx_managed_torrent(handle, true);
        handle.start(peer_rx, false)?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    /// qbt-rs: force a full recheck of the data on disk (qBittorrent's "Force recheck").
    ///
    /// The torrent goes back to `initializing` and re-hashes every piece, ignoring the stored
    /// fastresume bitfield. A running torrent resumes afterwards; a paused one stays paused.
    pub async fn recheck(self: &Arc<Self>, handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
        let paused = handle.reset_for_recheck()?;
        let peer_rx = if paused {
            None
        } else {
            self.make_peer_rx_managed_torrent(handle, true)
        };
        handle.start(peer_rx, paused)?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    /// qbt-rs: qBittorrent's `handleDuplicateTorrent`: add trackers and web seeds of a new source
    /// to a torrent already in the session, unless either one is private. Returns whether they
    /// were merged.
    pub fn merge_trackers_into(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        trackers: impl IntoIterator<Item = Tracker>,
        web_seeds: impl IntoIterator<Item = url::Url>,
        new_source_private: bool,
    ) -> bool {
        let private = new_source_private
            || handle
                .with_metadata(|m| m.info.info().private)
                .unwrap_or(false);
        if private {
            return false;
        }
        let mut list = handle.trackers();
        list.extend(trackers);
        self.set_trackers(handle, list);
        for url in web_seeds {
            handle.add_web_seed(url);
        }
        true
    }

    /// qbt-rs: replace a torrent's trackers (qBittorrent's "Add trackers", "Edit tracker URL",
    /// "Remove tracker" and the tier changes). While the torrent runs, added ones start announcing
    /// right away and removed ones stop. The list is saved in the background.
    pub fn set_trackers(self: &Arc<Self>, handle: &ManagedTorrentHandle, list: TrackerList) {
        let is_private = handle
            .with_metadata(|m| m.info.info().private)
            .unwrap_or(false);
        {
            // Locked over both, so that two changes at once can't end up half and half.
            let mut current = handle.shared().trackers.write();
            if *current == list {
                return;
            }
            handle
                .shared()
                .tracker_statuses
                .set_list(self.announce_list(&list, is_private));
            *current = list;
        }
        let (session, handle) = (self.clone(), handle.clone());
        self.spawn(
            debug_span!(parent: handle.shared().span.clone(), "save_trackers"),
            "save_trackers",
            async move {
                session.try_update_persistence_metadata(&handle).await;
                Ok(())
            },
        );
    }

    /// qbt-rs: which trackers public torrents announce to (libtorrent's `announce_to_all_trackers`
    /// and `announce_to_all_tiers`). Counts from each torrent's next announce on, as there.
    pub fn set_announce_rules(&self, rules: AnnounceRules) {
        *self.announce_rules.write() = rules;
    }

    /// qbt-rs: turn DHT, PeX and LSD on or off for one torrent (qBittorrent's "Disable DHT / PeX /
    /// LSD for this torrent"). Turning one off stops using it (a running DHT or LSD lookup ends at
    /// its next peer); turning DHT or LSD back on while the torrent runs starts a new lookup.
    /// Private torrents never use them.
    pub fn set_peer_discovery(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        dht: bool,
        pex: bool,
        lsd: bool,
    ) {
        use crate::peer_source::{FROM_DHT, FROM_LSD, FROM_PEX};
        let sources = handle.shared().peer_sources.clone();
        let before = sources.disabled();
        let off = |on: bool, bit: u8| if on { 0 } else { bit };
        sources.set_disabled(off(dht, FROM_DHT) | off(pex, FROM_PEX) | off(lsd, FROM_LSD));
        let is_private = handle
            .with_metadata(|m| m.info.info().private)
            .unwrap_or(true);
        let Some(live) = handle.live().filter(|_| !is_private) else {
            return;
        };
        let info_hash = handle.info_hash();
        let still_on = |source: u8| {
            let sources = sources.clone();
            move |_: &SocketAddr| futures::future::ready(!sources.is_disabled(source))
        };
        if dht
            && before & FROM_DHT != 0
            && let Some(d) = self.dht.as_ref()
        {
            let stream = d
                .get_peers(info_hash, self.announce_port)
                .take_while(still_on(FROM_DHT))
                .boxed();
            self.feed_live(handle, &live, stream, FROM_DHT, "dht_turned_on");
        }
        if lsd
            && before & FROM_LSD != 0
            && let Some(l) = self.lsd.as_ref()
        {
            let stream = l
                .announce(info_hash, self.announce_port)
                .take_while(still_on(FROM_LSD))
                .boxed();
            self.feed_live(handle, &live, stream, FROM_LSD, "lsd_turned_on");
        }
    }

    /// qbt-rs: feed peers from a stream into a running torrent until either ends.
    fn feed_live(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        live: &Arc<TorrentStateLive>,
        mut stream: futures::stream::BoxStream<'static, SocketAddr>,
        source: u8,
        name: &'static str,
    ) {
        let sources = handle.shared().peer_sources.clone();
        let live = Arc::downgrade(live);
        self.spawn(
            debug_span!(parent: handle.shared().span.clone(), "feed_live", name),
            name,
            async move {
                while let Some(addr) = stream.next().await {
                    sources.mark(addr, source);
                    let Some(live) = live.upgrade() else { break };
                    if live.add_peer_if_not_seen(addr).is_err() {
                        break;
                    }
                }
                Ok(())
            },
        );
    }

    /// qbt-rs: reannounce to these trackers only (qBittorrent's "Force reannounce to selected").
    pub fn reannounce_trackers(&self, handle: &ManagedTorrentHandle, urls: &[url::Url]) {
        if handle.live().is_some() {
            handle.shared().tracker_statuses.reannounce_some(urls);
        }
    }

    /// qbt-rs: qBittorrent's "Force reannounce": every tracker announces now, ignoring its
    /// (min) interval (libtorrent `force_reannounce(0, -1, ignore_min_interval)`), and, for
    /// public torrents, one more DHT lookup (`force_dht_announce`) whose peers are added for a
    /// minute. Only does anything while the torrent is running.
    pub fn reannounce(self: &Arc<Self>, handle: &ManagedTorrentHandle) {
        let Some(live) = handle.live() else {
            return;
        };
        handle.shared().tracker_statuses.reannounce();
        let is_private = handle
            .with_metadata(|m| m.info.info().private)
            .unwrap_or(false);
        let Some(dht) = self.dht.clone().filter(|_| !is_private) else {
            return;
        };
        let mut peers = dht.get_peers(handle.info_hash(), self.announce_port);
        self.spawn(
            debug_span!(parent: handle.shared().span.clone(), "forced_dht_announce"),
            "forced_dht_announce",
            async move {
                let _ = tokio::time::timeout(Duration::from_secs(60), async {
                    while let Some(addr) = peers.next().await {
                        if live.add_peer_if_not_seen(addr).is_err() {
                            break;
                        }
                    }
                })
                .await;
                Ok(())
            },
        );
    }

    /// qbt-rs: move a torrent's files to a new save path (qBittorrent's "Set location").
    ///
    /// Multi-file torrents keep their content folder (the new output folder is
    /// `new_save_path/<subfolder>`). The torrent is stopped, files are moved (copy+delete across
    /// filesystems; nothing is overwritten; on failure everything already moved is moved back),
    /// then it is re-initialized from the fastresume data at the new location and restored to
    /// its previous running/paused state. `ManagedTorrent::is_moving()` is true meanwhile.
    pub async fn move_storage(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        new_save_path: PathBuf,
    ) -> anyhow::Result<()> {
        let metadata = handle
            .metadata
            .load_full()
            .context("cannot move a torrent without metadata")?;
        // qbt-rs: the torrent's own folder as it is on disk (any content layout).
        let subfolder = handle.content_root();
        let old_folder = handle.output_folder();
        let new_folder = match &subfolder {
            Some(sub) => new_save_path.join(sub),
            None => new_save_path,
        };
        if new_folder == old_folder {
            return Ok(());
        }
        if handle.moving.swap(true, Ordering::SeqCst) {
            bail!("torrent storage is already being moved");
        }
        struct ClearMoving<'a>(&'a std::sync::atomic::AtomicBool);
        impl Drop for ClearMoving<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        let clear_moving = ClearMoving(&handle.moving);

        let was_paused = handle.stop_for_move()?;
        // qbt-rs: each file under every name it can have on disk (".!qB", ".unwanted");
        // move_files() skips the ones that aren't there.
        let files: Vec<PathBuf> = metadata
            .file_infos
            .iter()
            .filter(|f| !f.attrs.padding)
            .flat_map(|f| {
                crate::storage::FileNaming::ALL
                    .iter()
                    .map(|n| n.apply(&f.relative_filename))
            })
            .chain(std::iter::once(PathBuf::from(
                crate::storage::filesystem::part_file_name(&handle.info_hash()),
            )))
            .collect();
        let (from, to) = (old_folder.clone(), new_folder.clone());
        let remove_root = subfolder.is_some();
        let moved =
            tokio::task::spawn_blocking(move || move_files(&from, &to, &files, remove_root))
                .await
                .context("file move task panicked")
                .and_then(|r| r);
        if moved.is_ok() {
            handle.set_output_folder(new_folder);
        }
        let restored = handle.restore_after_move();
        drop(clear_moving);
        restored?;
        let peer_rx = if was_paused {
            None
        } else {
            self.make_peer_rx_managed_torrent(handle, true)
        };
        handle.start(peer_rx, was_paused)?;
        self.try_update_persistence_metadata(handle).await;
        moved
    }

    /// qbt-rs: set per-file download priorities (see `ManagedTorrent::set_file_priorities`).
    pub async fn update_file_priorities(
        &self,
        handle: &ManagedTorrentHandle,
        priorities: Option<Vec<u8>>,
    ) -> anyhow::Result<()> {
        handle.set_file_priorities(priorities)
    }

    pub async fn update_only_files(
        self: &Arc<Self>,
        handle: &ManagedTorrentHandle,
        only_files: &HashSet<usize>,
    ) -> anyhow::Result<()> {
        handle.update_only_files(only_files)?;
        self.try_update_persistence_metadata(handle).await;
        Ok(())
    }

    pub fn listen_addr(&self) -> Option<SocketAddr> {
        self.listen_addr
    }

    pub fn announce_port(&self) -> Option<u16> {
        self.announce_port
    }

    async fn resolve_magnet(
        self: &Arc<Self>,
        info_hash: Id20,
        info_hash_v2: Option<librqbit_core::Id32>,
        peer_rx: PeerStream,
        trackers: &TrackerList,
        peer_opts: Option<PeerConnectionOptions>,
    ) -> anyhow::Result<ResolveMagnetResult> {
        match read_metainfo_from_peer_receiver(
            self.peer_id,
            info_hash,
            info_hash_v2,
            Default::default(),
            peer_rx,
            Some(self.merge_peer_opts(peer_opts)),
            self.connector.clone(),
            self.peer_client_name(),
        )
        .await
        {
            ReadMetainfoResult::Found {
                info,
                info_bytes,
                piece_layers,
                rx,
                seen,
            } => {
                trace!(?info, "received result from DHT");
                let info = info.validate()?;
                Ok(ResolveMagnetResult {
                    metadata: TorrentMetadata::new(
                        info,
                        torrent_file_from_info_bytes(info_bytes.as_ref(), trackers, &piece_layers)?,
                        info_bytes.0,
                    )?,
                    peer_rx: rx,
                    seen_peers: {
                        let seen = seen.into_iter().collect_vec();
                        for peer in &seen {
                            trace!(?peer, "seen")
                        }
                        seen
                    },
                })
            }
            ReadMetainfoResult::ChannelClosed { .. } => {
                bail!("input address stream exhausted, no way to discover torrent metainfo")
            }
        }
    }

    pub async fn create_and_serve_torrent(
        self: &Arc<Self>,
        path: &Path,
        opts: CreateTorrentOptions<'_>,
    ) -> Result<(CreateTorrentResult, ManagedTorrentHandle), ApiError> {
        if !path.exists() {
            return Err(ApiError::from((
                StatusCode::BAD_REQUEST,
                "path doesn't exist",
            )));
        }

        let torrent = create_torrent(path, opts, &self.spawner)
            .await
            .with_status(StatusCode::BAD_REQUEST)?;

        let bytes = torrent.as_bytes()?;

        let handle = self
            .add_torrent(
                AddTorrent::TorrentFileBytes(bytes.clone()),
                Some(AddTorrentOptions {
                    paused: false,
                    overwrite: true,
                    output_folder: Some(
                        torrent
                            .output_folder
                            .to_str()
                            .context("invalid utf-8")?
                            .to_owned(),
                    ),
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("error adding to session")?;

        Ok((torrent, handle))
    }
}

pub(crate) struct ResolveMagnetResult {
    pub metadata: TorrentMetadata,
    pub peer_rx: PeerStream,
    pub seen_peers: Vec<SocketAddr>,
}

/// The subfolder a torrent gets under its save path: none for single-file torrents, otherwise
/// the torrent name (or magnet name, or longest file stem).
///
/// qbt-rs: moved out of `Session` so that ManagedTorrent::save_path() and
/// Session::move_storage() can use it too. 2027-01-02: a list of files with one file in it is
/// not a single-file torrent (before, such a torrent's file went right into the save path, where
/// other clients don't look for it).
pub(crate) fn default_subfolder_for_torrent(
    info: &ValidatedTorrentMetaV1Info<ByteBufOwned>,
    magnet_name: Option<&str>,
) -> anyhow::Result<Option<PathBuf>> {
    let files = info
        .iter_file_details()
        .map(|fd| Ok((fd.filename.to_pathbuf(), fd.len)))
        .collect::<anyhow::Result<Vec<(PathBuf, u64)>>>()?;
    if !info.info().is_multi_file() {
        return Ok(None);
    }

    fn check_valid(pb: &Path) -> anyhow::Result<()> {
        if pb.components().any(|x| !matches!(x, Component::Normal(_))) {
            bail!("path traversal in torrent name detected")
        }
        Ok(())
    }

    if let Some(name) = info.name()
        && !name.is_empty()
    {
        let pb = PathBuf::from(&*os_file_name(name));
        check_valid(&pb)?;
        return Ok(Some(pb));
    };
    if let Some(name) = magnet_name {
        let pb = PathBuf::from(&*os_file_name(name.into()));
        check_valid(&pb)?;
        return Ok(Some(pb));
    }
    // Let the subfolder name be the longest filename
    let longest = files
        .iter()
        .max_by_key(|(_, l)| l)
        .unwrap()
        .0
        .file_stem()
        .context("can't determine longest filename")?;
    Ok::<_, anyhow::Error>(Some(PathBuf::from(longest)))
}

/// qbt-rs: move the given files from `from` to `to` (both are output folders, `files` are paths
/// relative to them). Refuses to overwrite anything, falls back to copy+delete across
/// filesystems, rolls back what it already moved if something fails, and removes the
/// directories left empty under `from` (and `from` itself when `remove_root`).
fn move_files(from: &Path, to: &Path, files: &[PathBuf], remove_root: bool) -> anyhow::Result<()> {
    for rel in files {
        let dst = to.join(rel);
        if dst.exists() {
            bail!("destination file already exists: {dst:?}");
        }
    }

    fn move_one(src: &Path, dst: &Path) -> std::io::Result<()> {
        if let Some(parent) = dst.parent() {
            std::fs::create_dir_all(parent)?;
        }
        match std::fs::rename(src, dst) {
            Ok(()) => Ok(()),
            Err(e) if e.kind() == std::io::ErrorKind::CrossesDevices => {
                if let Err(e) = std::fs::copy(src, dst) {
                    // E.g. the disk is full. dst didn't exist before (checked above).
                    let _ = std::fs::remove_file(dst);
                    return Err(e);
                }
                std::fs::remove_file(src)
            }
            Err(e) => Err(e),
        }
    }

    let mut moved: Vec<(PathBuf, PathBuf)> = Vec::new();
    for rel in files {
        let (src, dst) = (from.join(rel), to.join(rel));
        // Files that were never created (nothing downloaded yet, or deselected) are skipped.
        if !src.exists() {
            continue;
        }
        if let Err(e) = move_one(&src, &dst) {
            for (src, dst) in moved.iter().rev() {
                if let Err(e) = move_one(dst, src) {
                    warn!(?src, ?dst, error=?e, "could not move file back after a failed move");
                }
            }
            return Err(e).with_context(|| format!("error moving {src:?} to {dst:?}"));
        }
        moved.push((src, dst));
    }

    // Remove directories left empty under the old folder, deepest first.
    let mut dirs: Vec<PathBuf> = files
        .iter()
        .flat_map(|rel| {
            rel.ancestors()
                .skip(1)
                .filter(|p| *p != Path::new(""))
                .map(|p| from.join(p))
        })
        .collect::<HashSet<_>>()
        .into_iter()
        .collect();
    dirs.sort_unstable_by_key(|p| std::cmp::Reverse(p.as_os_str().len()));
    if remove_root {
        dirs.push(from.to_owned());
    }
    for dir in dirs {
        // Only empty directories; anything the user put there stays.
        let _ = std::fs::remove_dir(&dir);
    }
    Ok(())
}

fn remove_files_and_dirs(infos: &FileInfos, files: &dyn TorrentStorage) {
    let mut all_dirs = HashSet::new();
    // qbt-rs: the ".unwanted" folders files may be in; removed quietly if there are any.
    let mut unwanted_dirs = HashSet::new();
    for (id, fi) in infos.iter().enumerate() {
        if fi.attrs.padding {
            continue;
        }
        let mut fname = &*fi.relative_filename;
        unwanted_dirs.insert(
            crate::storage::FileNaming {
                incomplete: false,
                unwanted: true,
            }
            .apply(fname)
            .parent()
            .map(Path::to_owned)
            .unwrap_or_default(),
        );
        if let Err(e) = files.remove_file(id, fname) {
            warn!(?fi.relative_filename, error=?e, "could not delete file");
        } else {
            debug!(?fi.relative_filename, "deleted the file")
        }
        while let Some(parent) = fname.parent() {
            if parent != Path::new("") {
                all_dirs.insert(parent);
            }
            fname = parent;
        }
    }

    for dir in &unwanted_dirs {
        // Not a directory = there was no ".unwanted" folder there.
        if files.remove_directory_if_empty(dir).is_ok() {
            debug!("removed {dir:?}")
        }
    }
    let all_dirs = {
        let mut v = all_dirs.into_iter().collect::<Vec<_>>();
        v.sort_unstable_by_key(|p| std::cmp::Reverse(p.as_os_str().len()));
        v
    };
    for dir in all_dirs {
        if let Err(e) = files.remove_directory_if_empty(dir) {
            warn!("error removing {dir:?}: {e:#}");
        } else {
            debug!("removed {dir:?}")
        }
    }
}

// Ad adapter for converting stats into the format that tracker_comms accepts.
struct PeerRxTorrentInfo {
    info_hash: Id20,
    /// qbt-rs: weak, or the tracker stream would keep the session it runs in alive.
    session: Weak<Session>,
}

impl tracker_comms::TorrentStatsProvider for PeerRxTorrentInfo {
    fn get(&self) -> tracker_comms::TrackerCommsStats {
        let Some(session) = self.session.upgrade() else {
            return Default::default();
        };
        let mt = session.get(TorrentIdOrHash::Hash(self.info_hash));
        let mt = match mt {
            Some(mt) => mt,
            None => {
                trace!(info_hash=?self.info_hash, "can't find torrent in the session, using default stats");
                return Default::default();
            }
        };
        let stats = mt.stats();

        use crate::torrent_state::stats::TorrentStatsState as TS;
        use tracker_comms::TrackerCommsStatsState as S;

        tracker_comms::TrackerCommsStats {
            downloaded_bytes: stats.progress_bytes,
            // qbt-rs (upstream issue #793): announce what we received, not what we have.
            fetched_bytes: stats
                .live
                .as_ref()
                .map(|l| l.snapshot.fetched_bytes)
                .unwrap_or(0),
            total_bytes: stats.total_bytes,
            uploaded_bytes: stats.uploaded_bytes,
            torrent_state: match stats.state {
                TS::Initializing { .. } => S::Initializing,
                TS::Live => S::Live,
                TS::Paused => S::Paused,
                TS::Error => S::None,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use buffers::ByteBuf;
    use itertools::Itertools;
    use librqbit_core::torrent_metainfo::{TorrentMetaV1, torrent_from_bytes};

    use super::{is_bare_info_hash, torrent_file_from_info_bytes, trackers_of_torrent};

    #[test]
    fn test_is_bare_info_hash() {
        assert!(is_bare_info_hash(
            "08ada5a7a6183aae1e09d831df6748d566095a10"
        ));
        assert!(is_bare_info_hash(
            "08ADA5A7A6183AAE1E09D831DF6748D566095A10"
        ));
        // 40 characters, but a URL.
        assert!(!is_bare_info_hash(
            "https://nyaa.si/download/2164312.torrent"
        ));
        assert!(!is_bare_info_hash(
            "08ada5a7a6183aae1e09d831df6748d566095a1"
        ));
    }

    #[test]
    fn test_torrent_file_from_info_and_bytes() {
        fn get_trackers(info: &TorrentMetaV1<ByteBuf>) -> Vec<url::Url> {
            info.iter_announce()
                .filter_map(|t| std::str::from_utf8(t.as_ref()).ok().map(|t| t.to_owned()))
                .filter_map(|t| t.parse().ok())
                .collect_vec()
        }

        let orig_full_torrent =
            include_bytes!("../resources/ubuntu-21.04-desktop-amd64.iso.torrent");
        let parsed = torrent_from_bytes(&orig_full_torrent[..]).unwrap();
        let parsed_trackers = get_trackers(&parsed);

        let generated_torrent = torrent_file_from_info_bytes(
            parsed.info.raw_bytes.as_ref(),
            &trackers_of_torrent(&parsed),
            &Vec::new(),
        )
        .unwrap();
        let generated_parsed = torrent_from_bytes(generated_torrent.as_ref()).unwrap();
        assert_eq!(parsed.info_hash, generated_parsed.info_hash);
        assert_eq!(parsed.info, generated_parsed.info);
        assert_eq!(parsed_trackers, get_trackers(&generated_parsed));
        let tiers = trackers_of_torrent(&parsed);
        assert_eq!(tiers.tiers().len(), 2, "each in its own tier");
        assert_eq!(trackers_of_torrent(&generated_parsed), tiers);
    }
}
