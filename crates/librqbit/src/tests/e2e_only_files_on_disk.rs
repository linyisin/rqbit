// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29: files that are not selected
// (only_files) are not created on disk, even when they share pieces with selected files; that
// data goes to the part file, and into the file once it is selected (like qBittorrent with
// libtorrent's part file). Licensed under Apache-2.0 like the rest of rqbit.

use std::{collections::HashSet, net::Ipv4Addr, path::Path, sync::Arc, time::Duration};

use anyhow::Context;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerMode, ListenerOptions, Session,
    SessionOptions, SessionPersistenceConfig, TorrentStatsState,
    api::TorrentIdOrHash,
    create_torrent,
    spawn_utils::BlockingSpawner,
    storage::filesystem::part_file_name,
    tests::test_util::{create_new_file_with_random_content, setup_test_logging, wait_until},
};

const PIECE: u32 = 64 * 1024;

fn listen() -> ListenerOptions {
    ListenerOptions {
        mode: ListenerMode::TcpOnly,
        listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
        ..Default::default()
    }
}

/// Every file under `dir`, relative to it, sorted.
fn files_under(dir: &Path) -> Vec<String> {
    let mut out: Vec<String> = walkdir::WalkDir::new(dir)
        .into_iter()
        .flatten()
        .filter(|e| e.file_type().is_file())
        .map(|e| {
            e.path()
                .strip_prefix(dir)
                .unwrap()
                .to_string_lossy()
                .replace('\\', "/")
        })
        .collect();
    out.sort();
    out
}

fn session_opts() -> SessionOptions {
    SessionOptions {
        dht: None,
        persistence: None,
        listen: Some(listen()),
        disable_local_service_discovery: true,
        disable_trackers: true,
        ..Default::default()
    }
}

/// Waits until `name` in `out` holds exactly what it holds in `src`.
async fn wait_same(out: &Path, src: &Path, name: &str) -> anyhow::Result<()> {
    wait_until(
        || {
            let got = std::fs::read(out.join(name)).with_context(|| name.to_owned())?;
            anyhow::ensure!(got == std::fs::read(src.join(name))?, "{name} differs");
            Ok(())
        },
        Duration::from_secs(30),
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_unselected_files_are_not_downloaded() -> anyhow::Result<()> {
    timeout(
        Duration::from_secs(120),
        unselected_files_are_not_downloaded(),
    )
    .await
    .context("timed out")?
}

async fn unselected_files_are_not_downloaded() -> anyhow::Result<()> {
    setup_test_logging();
    // Sizes that don't line up with pieces, so pieces are shared across file boundaries.
    let seed_dir = tempfile::TempDir::with_prefix("rqbit_only_seed").unwrap();
    let root = seed_dir.path().join("t");
    std::fs::create_dir_all(&root).unwrap();
    for (name, len) in [
        ("a.bin", 100 * 1024),
        ("b.bin", 300 * 1024),
        ("c.bin", 100 * 1024),
    ] {
        create_new_file_with_random_content(&root.join(name), len);
    }
    let torrent = create_torrent(
        &root,
        CreateTorrentOptions {
            piece_length: Some(PIECE),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let bytes = torrent.as_bytes()?;
    let part = part_file_name(&torrent.info_hash());

    let seeder = Session::new_with_opts(seed_dir.path().to_owned(), session_opts()).await?;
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
    timeout(Duration::from_secs(20), seeding.wait_until_completed()).await??;
    let seed_addr = seeder.listen_addr().context("seeder must listen")?;
    let names: Vec<String> = seeding.with_metadata(|m| {
        m.file_infos
            .iter()
            .map(|f| f.relative_filename.to_string_lossy().into_owned())
            .collect()
    })?;
    let index = |name: &str| names.iter().position(|n| n.ends_with(name)).unwrap();
    let (a, b, c) = (index("a.bin"), index("b.bin"), index("c.bin"));

    let dl_dir = tempfile::TempDir::with_prefix("rqbit_only_dl").unwrap();
    let client = Session::new_with_opts(dl_dir.path().to_owned(), session_opts()).await?;
    // Only b.bin, the one in the middle: both of its ends share a piece with an unselected
    // file (the files are stored in the order c, b, a).
    let add = || AddTorrentOptions {
        only_files: Some(vec![b]),
        overwrite: true,
        initial_peers: Some(vec![seed_addr]),
        ..Default::default()
    };
    let handle = client
        .add_torrent(AddTorrent::from_bytes(bytes.clone()), Some(add()))
        .await?
        .into_handle()
        .context("handle")?;
    timeout(Duration::from_secs(30), handle.wait_until_completed()).await??;
    let out = handle.output_folder();

    // 1. Only b.bin is on disk, whole; what the shared pieces hold of the others is in the
    //    part file.
    wait_same(&out, &root, "b.bin").await?;
    assert_eq!(files_under(&out), vec![part.clone(), "b.bin".to_owned()]);

    // 2. Selecting a.bin: what the part file had of it is copied over, the rest downloaded.
    client
        .update_only_files(&handle, &HashSet::from([a, b]))
        .await?;
    wait_same(&out, &root, "a.bin").await?;
    assert_eq!(
        files_under(&out),
        vec![part.clone(), "a.bin".to_owned(), "b.bin".to_owned()],
        "c.bin still isn't wanted"
    );

    // 3. Everything selected: the part file isn't needed any more.
    client
        .update_only_files(&handle, &HashSet::from([a, b, c]))
        .await?;
    wait_same(&out, &root, "c.bin").await?;
    wait_same(&out, &root, "a.bin").await?;
    wait_same(&out, &root, "b.bin").await?;
    assert_eq!(
        files_under(&out),
        vec!["a.bin".to_owned(), "b.bin".to_owned(), "c.bin".to_owned()]
    );

    // 4. After a restart the boundary pieces are read back from the part file: b.bin is
    //    complete without any peer. Then removing the torrent and keeping its files removes
    //    the part file (qBittorrent does). Another session: this one already has the torrent.
    let dl2_dir = tempfile::TempDir::with_prefix("rqbit_only_dl2").unwrap();
    let opts2 = || SessionOptions {
        persistence: Some(SessionPersistenceConfig::Json {
            folder: Some(dl2_dir.path().join("state")),
        }),
        fastresume: true,
        ..session_opts()
    };
    let client2 = Session::new_with_opts(dl2_dir.path().join("data"), opts2()).await?;
    let handle = client2
        .add_torrent(AddTorrent::from_bytes(bytes), Some(add()))
        .await?
        .into_handle()
        .context("handle")?;
    timeout(Duration::from_secs(30), handle.wait_until_completed()).await??;
    let other = handle.output_folder();
    wait_same(&other, &root, "b.bin").await?;
    let id = handle.id();
    client2.stop().await;
    drop(handle);
    drop(client2);

    // With fastresume, then with a full check (where c.bin's first piece, which isn't in
    // the part file, must not stop the check from finding the shared piece after it).
    let mut client2 = None;
    for fastresume in [true, false] {
        if let Some(c) = client2.take() {
            let c: Arc<Session> = c;
            c.stop().await;
        }
        let c = Session::new_with_opts(
            dl2_dir.path().join("data"),
            SessionOptions {
                fastresume,
                ..opts2()
            },
        )
        .await?;
        let handle = c.get(TorrentIdOrHash::Id(id)).context("restored torrent")?;
        wait_until(
            || {
                let s = handle.stats();
                anyhow::ensure!(
                    matches!(s.state, TorrentStatsState::Live) && s.finished,
                    "{:?} finished={} have {}",
                    s.state,
                    s.finished,
                    s.progress_bytes
                );
                Ok(())
            },
            Duration::from_secs(30),
        )
        .await
        .with_context(|| format!("fastresume={fastresume}"))?;
        assert_eq!(
            handle.stats().progress_bytes,
            384 * 1024,
            "b.bin's 6 pieces (fastresume={fastresume})"
        );
        assert_eq!(files_under(&other), vec![part.clone(), "b.bin".to_owned()]);
        client2 = Some(c);
    }
    let client2 = client2.context("session")?;
    client2.delete(TorrentIdOrHash::Id(id), false).await?;
    assert_eq!(files_under(&other), vec!["b.bin".to_owned()]);
    client2.stop().await;

    client.stop().await;
    seeder.stop().await;
    Ok(())
}
