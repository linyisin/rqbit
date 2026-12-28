// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-28: Session::stop saves the
// pieces verified since the last periodic bitfield flush (upstream issue #735), and so does
// Session::flush_bitfields without pausing. Licensed under Apache-2.0 like the rest of rqbit.

use std::{net::Ipv4Addr, num::NonZeroU32, time::Duration};

use anyhow::Context;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerMode, ListenerOptions, Session,
    SessionOptions, SessionPersistenceConfig, create_torrent,
    limits::LimitsConfig,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_new_file_with_random_content, setup_test_logging, wait_until},
};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_stop_saves_bitfield() -> anyhow::Result<()> {
    setup_test_logging();
    const PIECE: u32 = 64 * 1024;
    // Well under the 16 MiB between periodic flushes, so only stop() can save the pieces.
    const LEN: usize = 8 * 1024 * 1024;

    let seed_dir = tempfile::TempDir::with_prefix("rqbit_bitv_seed").unwrap();
    let file = seed_dir.path().join("data.bin");
    create_new_file_with_random_content(&file, LEN);
    let torrent = create_torrent(
        &file,
        CreateTorrentOptions {
            piece_length: Some(PIECE),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let bytes = torrent.as_bytes()?;
    let info_hash = torrent.info_hash();

    let listen = || ListenerOptions {
        mode: ListenerMode::TcpOnly,
        listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    };
    let seeder = Session::new_with_opts(
        seed_dir.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: Some(listen()),
            disable_local_service_discovery: true,
            disable_trackers: true,
            ..Default::default()
        },
    )
    .await?;
    let seeding = seeder
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("handle")?;
    timeout(Duration::from_secs(20), seeding.wait_until_completed())
        .await
        .context("seeder never finished checking")??;

    let dl_dir = tempfile::TempDir::with_prefix("rqbit_bitv_dl").unwrap();
    let state = dl_dir.path().join("state");
    let client = Session::new_with_opts(
        dl_dir.path().join("data"),
        SessionOptions {
            dht: None,
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(state.clone()),
            }),
            fastresume: true,
            listen: Some(listen()),
            disable_local_service_discovery: true,
            disable_trackers: true,
            // Slow enough to stop halfway: after the first MiB there are ~13 s left, so a test
            // thread starved by a loaded machine cannot let the download finish early.
            ratelimits: LimitsConfig {
                download_bps: NonZeroU32::new(512 * 1024),
                ..Default::default()
            },
            ..Default::default()
        },
    )
    .await?;
    let handle = client
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![seeder.listen_addr().context("seeder must listen")?]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("handle")?;

    // While initializing, progress_bytes counts the bytes *checked*, so wait for Live too.
    wait_until(
        || {
            let stats = handle.stats();
            let have = stats.progress_bytes;
            if matches!(stats.state, crate::TorrentStatsState::Live) && have >= 1024 * 1024 {
                Ok(())
            } else {
                anyhow::bail!("{:?}, only {have} bytes so far", stats.state)
            }
        },
        Duration::from_secs(30),
    )
    .await?;

    // flush_bitfields() saves them without pausing; the download goes on meanwhile.
    let bitv_file = state.join(format!("{info_hash:?}.bitv"));
    let saved_pieces = || -> anyhow::Result<u64> {
        let bitv = std::fs::read(&bitv_file)?;
        Ok(bitv.iter().map(|b| u64::from(b.count_ones())).sum())
    };
    let before = handle.stats().progress_bytes / u64::from(PIECE);
    client.flush_bitfields().await;
    let saved = saved_pieces()?;
    let after = handle.stats().progress_bytes / u64::from(PIECE);
    assert!(
        before <= saved && saved <= after,
        "flushed {saved} pieces, verified {before}..{after}"
    );
    assert!(
        matches!(handle.stats().state, crate::TorrentStatsState::Live),
        "still running"
    );

    // Let more pieces arrive, then stop.
    wait_until(
        || {
            let have = handle.stats().progress_bytes / u64::from(PIECE);
            if have > after + 4 {
                Ok(())
            } else {
                anyhow::bail!("{have} pieces")
            }
        },
        Duration::from_secs(30),
    )
    .await?;
    client.stop().await;

    let stats = handle.stats();
    assert!(
        !stats.finished,
        "the test must stop before the download finishes"
    );
    let verified = stats.progress_bytes / u64::from(PIECE);
    assert_eq!(
        saved_pieces()?,
        verified,
        "pieces in .bitv after stop vs pieces verified"
    );
    Ok(())
}
