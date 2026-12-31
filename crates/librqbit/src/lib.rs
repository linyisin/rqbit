// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-17:
//   - mse module (protocol encryption); re-export tracker status types; test modules for recheck, file priorities, move storage
//     and tracker status.
//   - 2026-11-20: web_seed module (BEP 19).
//   - 2026-11-21: BitTorrent v2 (BEP 52): V2_PIECE_LAYERS_MISSING and merkle re-exports, e2e test
//     module.
//   - 2026-11-22: peer_source, external_ip and torrent_creator modules; PeerFlags re-export.
//   - 2026-11-22: piece_picker, choker, fast_extension (BEP 6), natpmp (RFC 6886) and
//     connection_limit modules.
//   - 2026-11-24: ExcludedFileNames re-export.
//   - 2026-11-26: BlockedPeer, BlockedPeerKind re-exports.
//   - 2026-11-27: ContentLayout re-export.
//   - 2026-12-31: disk_stats and torrent_marks modules.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

//!
//! This crate provides everything necessary to download [torrents](https://en.wikipedia.org/wiki/BitTorrent).
//!
//! # Quick usage example
//!
//! ```no_run
//! use librqbit::*;
//!
//! tokio_test::block_on(async {
//!     let session = Session::new("/tmp/where-to-download".into()).await.unwrap();
//!     let managed_torrent_handle = session.add_torrent(
//!        AddTorrent::from_url("magnet:?xt=urn:btih:cab507494d02ebb1178b38f2e9d7be299c86b862"),
//!        None // options
//!     ).await.unwrap().into_handle().unwrap();
//!     managed_torrent_handle.wait_until_completed().await.unwrap();
//! })
//! ```
//!
//! # Overview
//! The main type to start off with is [`Session`].
//!
//! It also proved useful to use the [`Api`] when building the rqbit desktop app, as it provides
//! a facade that works with simple serializable types.
//!

#![warn(clippy::cast_possible_truncation)]

macro_rules! aframe {
    ($e:expr) => {{
        #[cfg(feature = "async-bt")]
        {
            async_backtrace::frame!($e)
        }
        #[cfg(not(feature = "async-bt"))]
        {
            $e
        }
    }};
}

#[macro_use]
mod stat_gen;

pub mod api;
mod api_error;
mod bitv;
mod bitv_factory;
mod choker;
mod chunk_tracker;
mod connection_limit;
mod create_torrent_file;
mod dht_utils;
mod disk_stats;
mod error;
pub mod external_ip;
mod fair_queue;
mod fast_extension;
pub mod file_info;
mod file_ops;
#[cfg(feature = "http-api")]
pub mod http_api;
#[cfg(feature = "http-api-client")]
pub mod http_api_client;
#[cfg(any(feature = "http-api", feature = "http-api-client"))]
pub mod http_api_types;
mod ip_ranges;
pub mod limits;
mod listen;
mod merge_streams;
pub mod mse;
mod natpmp;
mod peer_connection;
mod peer_info_reader;
pub mod peer_source;
mod piece_picker;
mod piece_tracker;
mod piece_writer;
mod read_buf;
mod session;
mod session_persistence;
pub mod session_stats;
pub mod spawn_utils;
pub mod torrent_creator;
pub mod web_seed;

pub mod storage;
mod stream_connect;
mod torrent_marks;
mod torrent_state;
#[cfg(feature = "tracing-subscriber-utils")]
pub mod tracing_subscriber_config_utils;
mod type_aliases;
#[cfg(all(feature = "http-api", feature = "upnp-serve-adapter"))]
pub mod upnp_server_adapter;
mod vectored_traits;
#[cfg(feature = "watch")]
pub mod watch;

pub use error::{Error, Result};

pub use api::Api;
pub use api_error::{ApiError, WithStatus, WithStatusError};
pub use create_torrent_file::{CreateTorrentOptions, CreateTorrentResult, create_torrent};
pub use dht;
pub use librqbit_core::spawn_utils::spawn as librqbit_spawn;
pub use listen::{ListenerMode, ListenerOptions};
pub use peer_connection::PeerConnectionOptions;
// qbt-rs
pub use disk_stats::DiskStatsSnapshot;
pub use session::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, BlockedPeer, BlockedPeerKind, ContentLayout,
    DhtSessionConfig, ExcludedFileNames, ListOnlyResponse, SUPPORTED_SCHEMES, Session,
    SessionOptions, SessionPersistenceConfig,
};
pub use stream_connect::ConnectionOptions;
pub use torrent_state::{
    ManagedTorrent, ManagedTorrentShared, ManagedTorrentState, TorrentActivity, TorrentMetadata,
    TorrentStats, TorrentStatsState, V2_PIECE_LAYERS_MISSING,
};
pub use type_aliases::FileInfos;
// qbt-rs: per-tracker status (see ManagedTorrent::tracker_statuses()) and tracker tiers.
pub use tracker_comms::{
    AnnounceRules, Tracker, TrackerList, TrackerStatus, TrackerStatusState, TrackerStatuses,
};
// qbt-rs: protocol encryption policy (see mse.rs).
pub use mse::EncryptionPolicy;
pub use web_seed::{WebSeedStatus, WebSeeds};
// qbt-rs: peer flags (qBittorrent's D d U u K ? I H X L E e) in per-peer stats.
pub use torrent_state::live::peer::stats::snapshot::PeerFlags;

pub use buffers::*;
pub use clone_to_owned::CloneToOwned;
pub use librqbit_core::magnet::*;
pub use librqbit_core::merkle;
pub use librqbit_core::peer_id::*;
pub use librqbit_core::torrent_metainfo::*;

#[cfg(test)]
mod tests;

/// The cargo version of librqbit.
pub const fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

pub const fn client_name_and_version() -> &'static str {
    concat!("rqbit ", env!("CARGO_PKG_VERSION"))
}

pub fn try_increase_nofile_limit() -> anyhow::Result<u64> {
    Ok(rlimit::increase_nofile_limit(1024 * 1024)?)
}
