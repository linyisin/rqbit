// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-26: test for adding a torrent
// that is already in the session (qBittorrent's "Merge trackers to existing torrent") and for
// exporting a .torrent file; the .torrent file size limit for URLs.
// Licensed under Apache-2.0 like the rest of rqbit.

use std::{collections::BTreeSet, time::Duration};

use anyhow::Context;
use tokio::time::timeout;

use crate::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, CreateTorrentOptions, Session,
    SessionOptions, TrackerList, create_torrent,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_new_file_with_random_content, setup_test_logging},
};

fn names(urls: impl IntoIterator<Item = url::Url>) -> BTreeSet<String> {
    urls.into_iter().map(|u| u.to_string()).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn test_merge_trackers_on_duplicate() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), merge_trackers())
        .await
        .context("merge trackers test timed out")?
}

async fn merge_trackers() -> anyhow::Result<()> {
    setup_test_logging();
    let dir = tempfile::TempDir::with_prefix("rqbit_merge_trackers").unwrap();
    let file = dir.path().join("a.bin");
    create_new_file_with_random_content(&file, 64 * 1024);
    let torrent = create_torrent(
        &file,
        CreateTorrentOptions {
            trackers: vec!["http://a.invalid/announce".into()],
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let info_hash = torrent.info_hash();
    // No network at all: no listener, no DHT, trackers never contacted.
    let session = Session::new_with_opts(
        dir.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let handle = session
        .add_torrent(
            AddTorrent::from_bytes(torrent.as_bytes()?),
            Some(AddTorrentOptions {
                paused: true,
                overwrite: true,
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("handle")?;
    let magnet = format!(
        "magnet:?xt=urn:btih:{}&tr=http%3A%2F%2Fb.invalid%2Fannounce&ws=http%3A%2F%2Fw.invalid%2Fa.bin",
        info_hash.as_string()
    );

    // Not merging: found before the magnet's metadata is looked for (there's no way to find it
    // here, so this would hang otherwise), nothing changes.
    let r = session
        .add_torrent(AddTorrent::from_url(&magnet), None)
        .await?;
    assert!(matches!(r, AddTorrentResponse::AlreadyManaged(..)));
    assert_eq!(
        names(handle.trackers().urls().cloned()),
        names(["http://a.invalid/announce".parse()?])
    );
    assert!(handle.web_seeds().is_empty());

    // Merging: the magnet's trackers and web seeds, not the custom ones.
    let r = session
        .add_torrent(
            AddTorrent::from_url(&magnet),
            Some(AddTorrentOptions {
                merge_trackers_on_duplicate: true,
                trackers: Some(vec!["http://custom.invalid/announce".into()]),
                ..Default::default()
            }),
        )
        .await?;
    assert!(matches!(r, AddTorrentResponse::AlreadyManaged(..)));
    assert_eq!(
        names(handle.trackers().urls().cloned()),
        names([
            "http://a.invalid/announce".parse()?,
            "http://b.invalid/announce".parse()?
        ])
    );
    let seeds: Vec<String> = handle.web_seeds().into_iter().map(|w| w.url).collect();
    assert_eq!(seeds, vec!["http://w.invalid/a.bin".to_string()]);

    // A private source is never merged.
    assert!(!session.merge_trackers_into(
        &handle,
        TrackerList::from_strings(["http://p.invalid/announce"], None),
        [],
        true
    ));
    assert_eq!(handle.trackers().len(), 2);

    // Exporting (qBittorrent's "Export .torrent"): same info hash, the current trackers and web
    // seeds.
    let exported = handle.export_torrent_bytes()?;
    let parsed = crate::torrent_from_bytes(&exported)?;
    assert_eq!(parsed.info_hash, info_hash);
    let announce: BTreeSet<String> = parsed
        .iter_announce()
        .map(|t| String::from_utf8(t.as_ref().to_vec()).unwrap())
        .collect();
    assert_eq!(
        announce,
        BTreeSet::from([
            "http://a.invalid/announce".to_string(),
            "http://b.invalid/announce".to_string()
        ])
    );
    assert_eq!(
        crate::web_seed::url_list_from_torrent_bytes(&exported),
        vec![url::Url::parse("http://w.invalid/a.bin")?]
    );
    // Adding it again is a duplicate, not a different torrent.
    let r = session
        .add_torrent(AddTorrent::from_bytes(exported), None)
        .await?;
    assert!(matches!(r, AddTorrentResponse::AlreadyManaged(..)));
    Ok(())
}

/// AddTorrentOptions::torrent_file_size_limit (qBittorrent's ".torrent file size limit"): a
/// .torrent served by a local HTTP server is refused when it is larger than the limit, both
/// with and without a Content-Length header.
#[tokio::test(flavor = "multi_thread")]
async fn test_torrent_file_size_limit() -> anyhow::Result<()> {
    timeout(Duration::from_secs(60), size_limit())
        .await
        .context("size limit test timed out")?
}

async fn size_limit() -> anyhow::Result<()> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    setup_test_logging();
    let dir = tempfile::TempDir::with_prefix("rqbit_size_limit").unwrap();
    let file = dir.path().join("a.bin");
    create_new_file_with_random_content(&file, 64 * 1024);
    let torrent = create_torrent(
        &file,
        CreateTorrentOptions::default(),
        &BlockingSpawner::new(1),
    )
    .await?;
    let bytes = torrent.as_bytes()?;
    let len = bytes.len() as u64;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let served = bytes.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                return;
            };
            let body = served.clone();
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..n]).to_string();
                // "/chunked" leaves out Content-Length, so the limit is checked while reading.
                let head = if request.starts_with("GET /chunked") {
                    "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_string()
                } else {
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    )
                };
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.write_all(&body).await;
            });
        }
    });

    let session = Session::new_with_opts(
        dir.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: None,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let add = |path: &str, limit: Option<u64>| {
        let session = session.clone();
        let url = format!("http://127.0.0.1:{port}/{path}");
        async move {
            session
                .add_torrent(
                    AddTorrent::from_url(url),
                    Some(AddTorrentOptions {
                        list_only: true,
                        torrent_file_size_limit: limit,
                        ..Default::default()
                    }),
                )
                .await
        }
    };
    for path in ["a.torrent", "chunked"] {
        let err = add(path, Some(len - 1))
            .await
            .err()
            .context("over the limit must fail")?;
        assert!(
            format!("{err:#}").contains("over the size limit"),
            "{path}: {err:#}"
        );
        assert!(
            matches!(add(path, Some(len)).await?, AddTorrentResponse::ListOnly(_)),
            "{path}: equal is fine"
        );
    }
    assert!(
        matches!(
            add("a.torrent", None).await?,
            AddTorrentResponse::ListOnly(_)
        ),
        "no limit"
    );
    Ok(())
}
