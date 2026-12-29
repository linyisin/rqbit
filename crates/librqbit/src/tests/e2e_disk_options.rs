// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-25: end-to-end test for
// DiskOptions (qBittorrent's ".!qB" extension for incomplete files, ".unwanted" folder and
// preallocation). Licensed under Apache-2.0 like the rest of rqbit.
// 2026-12-29: a file that was never wanted isn't created at all (libtorrent's part file); the
// ".unwanted" folder is for files that have data, so b.bin is downloaded before it's unwanted.

use std::{
    collections::HashSet,
    net::Ipv4Addr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, CreateTorrentOptions, ListenerMode,
    ListenerOptions, ManagedTorrent, Session, SessionOptions, TorrentStatsState,
    api::TorrentIdOrHash,
    create_torrent,
    spawn_utils::BlockingSpawner,
    storage::DiskOptions,
    tests::test_util::{create_new_file_with_random_content, setup_test_logging, wait_until},
};

const PIECE: u32 = 16 * 1024;
// Whole pieces, so that no piece is shared between two files and a file that isn't
// downloaded gets no data at all.
#[cfg(target_os = "linux")]
const FILE_LEN: u64 = 2 * PIECE as u64;

/// Every file under `dir`, relative to it, sorted.
fn files_under(dir: &Path) -> Vec<String> {
    fn walk(dir: &Path, base: &Path, out: &mut Vec<String>) {
        let Ok(entries) = std::fs::read_dir(dir) else {
            return;
        };
        for e in entries.flatten() {
            let p = e.path();
            if p.is_dir() {
                walk(&p, base, out);
            } else {
                out.push(
                    p.strip_prefix(base)
                        .unwrap()
                        .to_string_lossy()
                        .replace('\\', "/"),
                );
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out.sort();
    out
}

async fn wait_files(dir: &Path, expected: &[&str]) -> anyhow::Result<()> {
    wait_until(
        || {
            let got = files_under(dir);
            anyhow::ensure!(got == expected, "files: {got:?}, want {expected:?}");
            Ok(())
        },
        Duration::from_secs(20),
    )
    .await
}

async fn wait_state(
    handle: &Arc<ManagedTorrent>,
    state: TorrentStatsState,
    finished: bool,
) -> anyhow::Result<()> {
    wait_until(
        || {
            let s = handle.stats();
            anyhow::ensure!(s.error.is_none(), "error: {:?}", s.error);
            anyhow::ensure!(
                std::mem::discriminant(&s.state) == std::mem::discriminant(&state)
                    && s.finished == finished,
                "state={:?} finished={}",
                s.state,
                s.finished
            );
            Ok(())
        },
        Duration::from_secs(30),
    )
    .await
}

/// Whether the first `len` bytes of the file have disk space reserved.
#[cfg(target_os = "linux")]
fn is_allocated(path: &Path, len: u64) -> bool {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).is_ok_and(|m| m.len() == len && m.blocks() * 512 >= len)
}

#[tokio::test(flavor = "multi_thread")]
async fn test_disk_options() -> anyhow::Result<()> {
    timeout(Duration::from_secs(120), disk_options())
        .await
        .context("disk options test timed out")?
}

async fn disk_options() -> anyhow::Result<()> {
    setup_test_logging();
    let seed_dir = tempfile::TempDir::with_prefix("rqbit_disk_seed").unwrap();
    let root = seed_dir.path().join("t");
    std::fs::create_dir_all(root.join("sub")).unwrap();
    for name in ["a.bin", "b.bin", "sub/c.bin"] {
        create_new_file_with_random_content(&root.join(name), 2 * PIECE as usize);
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

    let seeder = Session::new_with_opts(
        seed_dir.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: Some(ListenerOptions {
                mode: ListenerMode::TcpOnly,
                listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
                ..Default::default()
            }),
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let seed_handle = seeder
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                disable_trackers: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("seeder handle")?;
    timeout(Duration::from_secs(20), seed_handle.wait_until_completed())
        .await
        .context("seeder check")??;
    let seed_addr = seeder.listen_addr().context("seeder must listen")?;

    let dl_dir = tempfile::TempDir::with_prefix("rqbit_disk_dl").unwrap();
    let all_on = DiskOptions {
        append_extension: true,
        unwanted_folder: true,
        preallocate: true,
    };
    let session = Session::new_with_opts(
        dl_dir.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: None,
            disable_local_service_discovery: true,
            disk: all_on,
            ..Default::default()
        },
    )
    .await?;

    // Which index each file has in the torrent.
    let names: Vec<PathBuf> = match session
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(AddTorrentOptions {
                list_only: true,
                ..Default::default()
            }),
        )
        .await?
    {
        AddTorrentResponse::ListOnly(r) => r
            .info
            .iter_file_details()
            .map(|fd| fd.filename.to_pathbuf())
            .collect(),
        _ => anyhow::bail!("expected a list-only response"),
    };
    let index = |name: &str| {
        names
            .iter()
            .position(|n| n == Path::new(name))
            .unwrap_or_else(|| panic!("{name} not in {names:?}"))
    };
    let (a, b, c) = (index("a.bin"), index("b.bin"), index("sub/c.bin"));

    // Added paused, without b.bin.
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(AddTorrentOptions {
                paused: true,
                // Like qbt-rs; move_storage() re-opens the files that are already there.
                overwrite: true,
                disable_trackers: true,
                initial_peers: Some(vec![seed_addr]),
                only_files: Some(vec![a, c]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("leecher handle")?;
    let dl = handle.output_folder();
    wait_state(&handle, TorrentStatsState::Paused, false).await?;
    // 1. Nothing downloaded yet: the files being downloaded have the extension and are
    //    preallocated; b.bin isn't wanted, so it isn't created at all (like qBittorrent).
    wait_files(&dl, &["a.bin.!qB", "sub/c.bin.!qB"]).await?;
    #[cfg(target_os = "linux")]
    {
        assert!(is_allocated(&dl.join("a.bin.!qB"), FILE_LEN));
        assert!(is_allocated(&dl.join("sub/c.bin.!qB"), FILE_LEN));
    }

    // 2. Downloaded: complete files lose the extension.
    session.unpause(&handle).await?;
    wait_state(&handle, TorrentStatsState::Live, true).await?;
    wait_files(&dl, &["a.bin", "sub/c.bin"]).await?;
    for name in ["a.bin", "sub/c.bin"] {
        assert_eq!(
            std::fs::read(dl.join(name))?,
            std::fs::read(root.join(name))?,
            "{name}"
        );
    }

    // 3. b.bin downloaded and then unwanted: a file with data stays, in ".unwanted".
    session
        .update_only_files(&handle, &HashSet::from([a, b, c]))
        .await?;
    wait_state(&handle, TorrentStatsState::Live, true).await?;
    wait_files(&dl, &["a.bin", "b.bin", "sub/c.bin"]).await?;
    session
        .update_only_files(&handle, &HashSet::from([a, c]))
        .await?;
    wait_files(&dl, &[".unwanted/b.bin", "a.bin", "sub/c.bin"]).await?;

    // Turning the ".unwanted" folder off and on moves b.bin out and back in.
    session.set_disk_options(DiskOptions {
        unwanted_folder: false,
        ..all_on
    });
    wait_files(&dl, &["a.bin", "b.bin", "sub/c.bin"]).await?;
    assert!(
        !dl.join(".unwanted").exists(),
        "the empty folder is removed"
    );
    session.set_disk_options(all_on);
    wait_files(&dl, &[".unwanted/b.bin", "a.bin", "sub/c.bin"]).await?;

    // 4. Moving the storage takes b.bin's ".unwanted" folder along, and the torrent finds
    //    its files under those names again when it re-initializes.
    let moved_to = tempfile::TempDir::with_prefix("rqbit_disk_moved").unwrap();
    session
        .move_storage(&handle, moved_to.path().to_owned())
        .await?;
    wait_state(&handle, TorrentStatsState::Live, true).await?;
    let dl2 = handle.output_folder();
    assert_eq!(dl2, moved_to.path().join("t"));
    wait_files(&dl2, &[".unwanted/b.bin", "a.bin", "sub/c.bin"]).await?;
    assert!(!dl.exists(), "old content folder removed");

    // 5. Selecting b.bin: it leaves ".unwanted", complete.
    session
        .update_only_files(&handle, &HashSet::from([a, b, c]))
        .await?;
    wait_state(&handle, TorrentStatsState::Live, true).await?;
    wait_files(&dl2, &["a.bin", "b.bin", "sub/c.bin"]).await?;
    assert!(!dl2.join(".unwanted").exists());
    assert_eq!(
        std::fs::read(dl2.join("b.bin"))?,
        std::fs::read(root.join("b.bin"))?
    );

    // 6. Deleting with files removes them wherever they are, ".unwanted" folders included.
    session
        .update_only_files(&handle, &HashSet::from([a, c]))
        .await?;
    wait_files(&dl2, &[".unwanted/b.bin", "a.bin", "sub/c.bin"]).await?;
    session
        .delete(TorrentIdOrHash::Id(handle.id()), true)
        .await?;
    assert!(!dl2.exists(), "left behind: {:?}", files_under(&dl2));

    session.stop().await;
    seeder.stop().await;
    Ok(())
}
