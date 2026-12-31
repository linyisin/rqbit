// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-31: Session::take_changed_torrents.
// Licensed under Apache-2.0 like the rest of rqbit.

use std::{net::Ipv4Addr, time::Duration};

use anyhow::Context;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerMode, ListenerOptions,
    ManagedTorrent, Session, SessionOptions, TorrentActivity, create_torrent,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_new_file_with_random_content, setup_test_logging},
};

async fn session(folder: &std::path::Path) -> anyhow::Result<std::sync::Arc<Session>> {
    let options = SessionOptions {
        dht: None,
        persistence: None,
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
            ..Default::default()
        }),
        disable_local_service_discovery: true,
        ..Default::default()
    };
    Session::new_with_opts(folder.to_owned(), options).await
}

/// Looks at the only torrent when it is reported, and never otherwise.
struct Follower<'a> {
    session: &'a Session,
    seen: Option<TorrentActivity>,
}

impl Follower<'_> {
    fn look(&mut self) -> bool {
        let changed = self.session.take_changed_torrents();
        if let Some(torrent) = changed.last() {
            self.seen = Some(torrent.activity());
        }
        !changed.is_empty()
    }

    /// Nothing is reported for a while, and what was seen last is still true.
    async fn settle(&mut self, torrent: &ManagedTorrent) -> anyhow::Result<()> {
        let quiet = async {
            loop {
                tokio::time::sleep(Duration::from_millis(300)).await;
                if !self.look() && !torrent.live().is_some_and(|l| l.has_live_peers()) {
                    return;
                }
            }
        };
        timeout(Duration::from_secs(30), quiet)
            .await
            .context("changes should end")?;
        assert_eq!(self.seen, Some(torrent.activity()));
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn test_only_changed_torrents_are_reported() -> anyhow::Result<()> {
    setup_test_logging();
    let dir = tempfile::TempDir::with_prefix("rqbit_changed_seed").unwrap();
    let file = dir.path().join("data.bin");
    create_new_file_with_random_content(&file, 256 * 1024);
    let torrent = create_torrent(
        &file,
        CreateTorrentOptions::default(),
        &BlockingSpawner::new(1),
    )
    .await?;
    let bytes = torrent.as_bytes()?;
    let add = |peers| AddTorrentOptions {
        overwrite: true,
        disable_trackers: true,
        initial_peers: peers,
        ..Default::default()
    };

    let seeder = session(dir.path()).await?;
    let seed = seeder
        .add_torrent(AddTorrent::from_bytes(bytes.clone()), Some(add(None)))
        .await?
        .into_handle()
        .context("handle")?;
    assert_eq!(seeder.torrent_count(), 1);
    timeout(Duration::from_secs(20), seed.wait_until_completed()).await??;
    let mut follower = Follower {
        session: &seeder,
        seen: None,
    };
    follower.settle(&seed).await?;
    let idle = follower.seen;
    assert!(!seeder.has_changed_torrents());

    // A peer connects, downloads and goes away.
    let other = tempfile::TempDir::with_prefix("rqbit_changed_dl").unwrap();
    let client = session(other.path()).await?;
    let peers = Some(vec![seeder.listen_addr().context("listening")?]);
    let download = client
        .add_torrent(AddTorrent::from_bytes(bytes), Some(add(peers)))
        .await?
        .into_handle()
        .context("handle")?;
    timeout(Duration::from_secs(20), download.wait_until_completed()).await??;
    // Both used the disk: writing here, reading there.
    for session in [&client, &seeder] {
        assert!(session.disk_stats().finished_jobs > 0);
    }
    assert!(seeder.disk_stats().request_latency > Duration::ZERO);
    client.stop().await;
    follower.settle(&seed).await?;
    assert_ne!(follower.seen, idle, "uploaded something");

    let disk = seeder.disk_stats();
    let waiting = (
        disk.queued_jobs,
        disk.running_jobs,
        disk.peers_waiting_to_read,
        disk.peers_waiting_to_write,
    );
    assert_eq!(waiting, (0, 0, 0, 0));

    let running = follower.seen;
    seeder.pause(&seed).await?;
    follower.settle(&seed).await?;
    assert_ne!(follower.seen, running, "paused");
    seeder.stop().await;
    Ok(())
}
