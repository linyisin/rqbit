// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29: regression tests for the
// problems found in the engine review of that day. Licensed under Apache-2.0 like the rest of
// rqbit.

use std::{collections::HashSet, net::Ipv4Addr, path::Path, sync::Arc, time::Duration};

use anyhow::Context;
use tempfile::TempDir;
use tokio::{io::AsyncReadExt, time::timeout};

use super::fake_peer::{
    BLOCK, ClientOpts, FakePeer, PIECE_LEN, PIECES, SeederOpts, handshake_bytes, peer_id, run,
    start_client, start_seeder,
};
use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerOptions, Session, SessionOptions,
    SessionPersistenceConfig, TorrentStatsState, create_torrent,
    spawn_utils::BlockingSpawner,
    storage::DiskOptions,
    tests::test_util::{create_new_file_with_random_content, wait_until},
    torrent_state::ManagedTorrentHandle,
};

fn offline() -> SessionOptions {
    SessionOptions {
        dht: None,
        persistence: None,
        disable_local_service_discovery: true,
        ..Default::default()
    }
}

fn is_live(handle: &ManagedTorrentHandle) -> anyhow::Result<()> {
    let state = handle.stats().state;
    anyhow::ensure!(matches!(state, TorrentStatsState::Live), "{state:?}");
    Ok(())
}

/// A peer takes back a request: the block isn't sent (it used to be sent anyway).
#[tokio::test(flavor = "multi_thread")]
async fn test_cancelled_request_is_not_sent() -> anyhow::Result<()> {
    run(async {
        // One block per second, so that the cancel arrives while the block is still queued.
        let seed = start_seeder(SeederOpts {
            upload_bps: Some(BLOCK),
        })
        .await?;
        let mut peer =
            FakePeer::connect(seed.addr(), seed.info_hash, &peer_id(b"-FK0010-")).await?;
        peer.interested().await?;
        for (piece, begin) in [(0, 0), (0, BLOCK), (1, 0), (1, BLOCK)] {
            peer.request(piece, begin, BLOCK).await?;
        }
        peer.cancel(1, 0, BLOCK).await?;
        let got: Vec<_> = peer
            .expect_pieces(3, Duration::from_secs(10))
            .await?
            .into_iter()
            .map(|(piece, begin, _)| (piece, begin))
            .collect();
        assert_eq!(got, [(0, 0), (0, BLOCK), (1, BLOCK)]);
        assert!(
            peer.expect_pieces(1, Duration::from_secs(3)).await.is_err(),
            "nothing else is sent"
        );
        Ok(())
    })
    .await
}

/// One failed handshake must not keep the other new connections waiting.
#[tokio::test(flavor = "multi_thread")]
async fn test_failed_handshake_does_not_stall_others() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let mut slow = FakePeer::connect_without_handshake(seed.addr()).await?;
        let mut bad = FakePeer::connect_without_handshake(seed.addr()).await?;
        tokio::time::sleep(Duration::from_millis(200)).await;
        bad.send_raw(&[b'x'; 68]).await?;
        tokio::time::sleep(Duration::from_millis(300)).await;
        slow.send_raw(&handshake_bytes(seed.info_hash, &peer_id(b"-FK0011-")))
            .await?;
        let mut reply = [0u8; 68];
        timeout(Duration::from_secs(4), slow.stream.read_exact(&mut reply))
            .await
            .context("no answer to the handshake")??;
        Ok(())
    })
    .await
}

/// A peer that called us while we needed nothing is called back, at the port it listens on, once
/// more files are selected.
#[tokio::test(flavor = "multi_thread")]
async fn test_incoming_peer_is_reconnected_at_its_own_port() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let client = start_client(
            &seed,
            ClientOpts {
                listen: true,
                ..Default::default()
            },
        )
        .await?;
        client.handle.update_only_files(&HashSet::new())?;

        let listener = tokio::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let port = listener.local_addr()?.port();
        let mut peer =
            FakePeer::connect(client.addr(), seed.info_hash, &peer_id(b"-FK0012-")).await?;
        peer.extended_handshake(format!("d1:mde1:pi{port}ee").as_bytes())
            .await?;
        peer.bitfield(&[u8::MAX << (8 - PIECES)]).await?;
        peer.send(3, &[]).await?; // not interested
        peer.expect_closed(Duration::from_secs(15)).await?;

        client.handle.update_only_files(&HashSet::from([0]))?;
        timeout(Duration::from_secs(10), listener.accept())
            .await
            .context("the client didn't connect to the peer's port")??;
        Ok(())
    })
    .await
}

/// Files after an empty file, in the same piece, get their progress and their final name.
#[tokio::test(flavor = "multi_thread")]
async fn test_empty_files_do_not_hide_the_files_after_them() -> anyhow::Result<()> {
    run(async {
        let seed_dir = TempDir::with_prefix("rqbit_empty_seed")?;
        let root = seed_dir.path().join("t");
        std::fs::create_dir_all(&root)?;
        // The order in the torrent is the order the directory is read in: whatever it is, some
        // file comes after an empty one.
        for i in 0..6 {
            create_new_file_with_random_content(&root.join(format!("data{i}")), 1000 + i);
            std::fs::write(root.join(format!("empty{i}")), b"")?;
        }
        let bytes = create_torrent(
            &root,
            CreateTorrentOptions {
                piece_length: Some(PIECE_LEN),
                ..Default::default()
            },
            &BlockingSpawner::new(1),
        )
        .await?
        .as_bytes()?;
        let seeder = Session::new_with_opts(
            seed_dir.path().into(),
            SessionOptions {
                listen: Some(ListenerOptions {
                    listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                    ipv4_only: true,
                    ..Default::default()
                }),
                ..offline()
            },
        )
        .await?;
        let add = |peers| AddTorrentOptions {
            overwrite: true,
            initial_peers: peers,
            ..Default::default()
        };
        seeder
            .add_torrent(AddTorrent::from_bytes(bytes.clone()), Some(add(None)))
            .await?
            .into_handle()
            .context("handle")?
            .wait_until_completed()
            .await?;

        let dir = TempDir::with_prefix("rqbit_empty_client")?;
        let client = Session::new_with_opts(
            dir.path().into(),
            SessionOptions {
                disk: DiskOptions {
                    append_extension: true,
                    ..Default::default()
                },
                ..offline()
            },
        )
        .await?;
        let peers = Some(vec![seeder.listen_addr().context("listens")?]);
        let handle = client
            .add_torrent(AddTorrent::from_bytes(bytes), Some(add(peers)))
            .await?
            .into_handle()
            .context("handle")?;
        timeout(Duration::from_secs(20), handle.wait_until_completed()).await??;

        let lengths: Vec<u64> =
            handle.with_metadata(|m| m.file_infos.iter().map(|f| f.len).collect())?;
        assert_eq!(handle.stats().file_progress, lengths);
        for i in 0..6 {
            let name = format!("data{i}");
            assert!(
                handle.output_folder().join(&name).exists(),
                "{name} has its final name"
            );
        }
        Ok(())
    })
    .await
}

/// Starting or pausing a torrent while it is being checked counts when the check is done.
#[tokio::test(flavor = "multi_thread")]
async fn test_start_and_pause_while_checking() -> anyhow::Result<()> {
    run(async {
        let seed = start_seeder(SeederOpts::default()).await?;
        let dir = TempDir::with_prefix("rqbit_start_checking")?;
        let session = Session::new_with_opts(dir.path().into(), offline()).await?;
        // Nothing gets checked for as long as this is held.
        let hold = session
            .concurrent_initialize_semaphore
            .clone()
            .acquire_many_owned(3)
            .await?;
        let handle = session
            .add_torrent(
                AddTorrent::from_bytes(seed.torrent_bytes.clone()),
                Some(AddTorrentOptions {
                    paused: true,
                    overwrite: true, // for the recheck
                    ..Default::default()
                }),
            )
            .await?
            .into_handle()
            .context("handle")?;
        session.unpause(&handle).await?;
        drop(hold);
        wait_until(|| is_live(&handle), Duration::from_secs(10))
            .await
            .context("started while waiting for the check")?;

        let hold = session
            .concurrent_initialize_semaphore
            .clone()
            .acquire_many_owned(3)
            .await?;
        session.recheck(&handle).await?;
        session.pause(&handle).await?;
        session.unpause(&handle).await?;
        drop(hold);
        wait_until(|| is_live(&handle), Duration::from_secs(10))
            .await
            .context("paused and started again while waiting for the check")?;
        Ok(())
    })
    .await
}

/// A finished torrent in a session that is saved in `state`; the session is stopped again.
async fn saved_session(dir: &Path, trackers: Vec<String>) -> anyhow::Result<()> {
    let data = dir.join("data.bin");
    create_new_file_with_random_content(&data, (PIECE_LEN * PIECES) as usize);
    let torrent = create_torrent(
        &data,
        CreateTorrentOptions {
            piece_length: Some(PIECE_LEN),
            trackers,
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let session = saved(dir).await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("handle")?;
    timeout(Duration::from_secs(20), handle.wait_until_completed()).await??;
    session.stop().await;
    Ok(())
}

async fn saved(dir: &Path) -> anyhow::Result<Arc<Session>> {
    Session::new_with_opts(
        dir.into(),
        SessionOptions {
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(dir.join("state")),
            }),
            fastresume: true,
            ..offline()
        },
    )
    .await
}

/// Data that changed while the client wasn't running is noticed, not only data that can't be read.
#[tokio::test(flavor = "multi_thread")]
async fn test_fastresume_notices_changed_data() -> anyhow::Result<()> {
    run(async {
        let dir = TempDir::with_prefix("rqbit_changed_data")?;
        saved_session(dir.path(), vec![]).await?;
        let data = dir.path().join("data.bin");
        let mut content = std::fs::read(&data)?;
        content[0] ^= 0xff;
        std::fs::write(&data, content)?;

        let session = saved(dir.path()).await?;
        let handle = session.get(0.into()).context("restored")?;
        handle.wait_until_initialized().await?;
        let stats = handle.stats();
        assert!(!stats.finished);
        assert_eq!(stats.progress_bytes, u64::from(PIECE_LEN * (PIECES - 1)));
        Ok(())
    })
    .await
}

/// A torrent whose .torrent file got lost doesn't keep the session from starting (its metadata
/// has to come from peers again, which may never happen).
#[tokio::test(flavor = "multi_thread")]
async fn test_session_starts_without_a_torrent_file() -> anyhow::Result<()> {
    run(async {
        let dir = TempDir::with_prefix("rqbit_lost_torrent")?;
        // Nobody answers there.
        saved_session(dir.path(), vec!["udp://127.0.0.1:9/announce".to_owned()]).await?;
        let state = dir.path().join("state");
        let stored = || -> anyhow::Result<Vec<_>> {
            Ok(std::fs::read_dir(&state)?
                .collect::<Result<Vec<_>, _>>()?
                .into_iter()
                .map(|e| e.path())
                .filter(|p| p.extension().is_some_and(|e| e == "torrent" || e == "tmp"))
                .collect())
        };
        let files = stored()?;
        assert_eq!(files.len(), 1, "no temporary files are left: {files:?}");
        std::fs::remove_file(&files[0])?;

        let session = timeout(Duration::from_secs(10), saved(dir.path()))
            .await
            .context("the session doesn't start")??;
        session.stop().await;
        let db = std::fs::read_to_string(state.join("session.json"))?;
        assert!(db.contains("data.bin") || db.contains("info_hash"), "{db}");
        Ok(())
    })
    .await
}
