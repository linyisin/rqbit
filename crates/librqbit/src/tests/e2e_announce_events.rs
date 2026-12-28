// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-28: the events and byte counts
// that real sessions send to an HTTP tracker. A seeder of data it already had announces
// downloaded=0, left=0 and never "completed" (upstream issue #793); a downloader announces
// "started" once and "completed" once, right after it finishes. Licensed under Apache-2.0 like
// the rest of rqbit.

use std::{
    collections::HashMap,
    net::Ipv4Addr,
    sync::{Arc, Mutex},
    time::Duration,
};

use anyhow::Context;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

use crate::{
    AddTorrent, AddTorrentOptions, CreateTorrentOptions, ListenerMode, ListenerOptions, Session,
    SessionOptions, create_torrent,
    spawn_utils::BlockingSpawner,
    tests::test_util::{create_new_file_with_random_content, setup_test_logging, wait_until},
};

/// One announce as the tracker saw it: the query parameters.
type Announce = HashMap<String, String>;

/// HTTP tracker that records every announce and answers with no peers, interval 1800.
async fn recording_tracker(listener: TcpListener, seen: Arc<Mutex<Vec<Announce>>>) {
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let seen = seen.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 4096];
            let n = stream.read(&mut buf).await.unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]).into_owned();
            let path = request.split_whitespace().nth(1).unwrap_or("/");
            if let Some(query) = path.strip_prefix("/announce?") {
                let params = query
                    .split('&')
                    .filter_map(|kv| kv.split_once('='))
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect();
                seen.lock().unwrap().push(params);
            }
            let body = b"d8:intervali1800e5:peers0:e";
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.write_all(body).await;
        });
    }
}

fn announces_from(seen: &Mutex<Vec<Announce>>, port: u16) -> Vec<Announce> {
    let port = port.to_string();
    seen.lock()
        .unwrap()
        .iter()
        .filter(|a| a.get("port") == Some(&port))
        .cloned()
        .collect()
}

fn event(a: &Announce) -> &str {
    a.get("event").map(String::as_str).unwrap_or("")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_announce_events_and_downloaded_bytes() -> anyhow::Result<()> {
    setup_test_logging();
    const LEN: usize = 256 * 1024;
    let seen = Arc::new(Mutex::new(Vec::new()));
    let tracker = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
    let tracker_url = format!("http://{}/announce", tracker.local_addr()?);
    tokio::spawn(recording_tracker(tracker, seen.clone()));

    let seed_dir = tempfile::TempDir::with_prefix("rqbit_announce_seed").unwrap();
    let file = seed_dir.path().join("data.bin");
    create_new_file_with_random_content(&file, LEN);
    let torrent = create_torrent(
        &file,
        CreateTorrentOptions {
            piece_length: Some(16384),
            ..Default::default()
        },
        &BlockingSpawner::new(1),
    )
    .await?;
    let bytes = torrent.as_bytes()?;

    // On loopback a session announces port 4240 unless told otherwise; the tracker tells the two
    // sessions apart by the port they announce.
    const SEEDER_PORT: u16 = 40001;
    const CLIENT_PORT: u16 = 40002;
    let listen = |announce_port| ListenerOptions {
        mode: ListenerMode::TcpOnly,
        listen_addr: (Ipv4Addr::LOCALHOST, 0).into(),
        announce_port: Some(announce_port),
        ..Default::default()
    };
    let seeder = Session::new_with_opts(
        seed_dir.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: Some(listen(SEEDER_PORT)),
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let seeder_handle = seeder
        .add_torrent(
            AddTorrent::from_bytes(bytes.clone()),
            Some(AddTorrentOptions {
                overwrite: true,
                trackers: Some(vec![tracker_url.clone()]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("handle")?;
    timeout(
        Duration::from_secs(20),
        seeder_handle.wait_until_completed(),
    )
    .await
    .context("seeder never finished checking")??;
    let seeder_addr = seeder.listen_addr().context("seeder must listen")?;

    let dl_dir = tempfile::TempDir::with_prefix("rqbit_announce_dl").unwrap();
    let client = Session::new_with_opts(
        dl_dir.path().to_owned(),
        SessionOptions {
            dht: None,
            persistence: None,
            listen: Some(listen(CLIENT_PORT)),
            disable_local_service_discovery: true,
            ..Default::default()
        },
    )
    .await?;
    let client_port = CLIENT_PORT;
    let handle = client
        .add_torrent(
            AddTorrent::from_bytes(bytes),
            Some(AddTorrentOptions {
                initial_peers: Some(vec![seeder_addr]),
                trackers: Some(vec![tracker_url]),
                ..Default::default()
            }),
        )
        .await?
        .into_handle()
        .context("handle")?;
    timeout(Duration::from_secs(30), handle.wait_until_completed())
        .await
        .context("download never finished")??;

    // "completed" goes out soon after the download finishes, not at the next interval (1800 s).
    wait_until(
        || {
            let a = announces_from(&seen, client_port);
            if a.iter().any(|a| event(a) == "completed") {
                Ok(())
            } else {
                anyhow::bail!("no completed yet: {a:?}")
            }
        },
        Duration::from_secs(30),
    )
    .await?;

    let client_announces = announces_from(&seen, client_port);
    assert_eq!(
        event(&client_announces[0]),
        "started",
        "{client_announces:?}"
    );
    assert_eq!(
        client_announces[0].get("downloaded").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        client_announces
            .iter()
            .filter(|a| event(a) == "started")
            .count(),
        1
    );
    assert_eq!(
        client_announces
            .iter()
            .filter(|a| event(a) == "completed")
            .count(),
        1
    );
    let completed = client_announces
        .iter()
        .find(|a| event(a) == "completed")
        .unwrap();
    assert_eq!(completed.get("left").map(String::as_str), Some("0"));
    let downloaded: u64 = completed.get("downloaded").context("downloaded")?.parse()?;
    assert!(downloaded >= LEN as u64, "downloaded={downloaded}");

    // The seeder had the data already: it received nothing and never completed anything.
    let seeder_announces = announces_from(&seen, SEEDER_PORT);
    assert!(!seeder_announces.is_empty(), "the seeder announces too");
    for a in &seeder_announces {
        assert_eq!(a.get("downloaded").map(String::as_str), Some("0"), "{a:?}");
        assert_eq!(a.get("left").map(String::as_str), Some("0"), "{a:?}");
        assert_ne!(event(a), "completed", "{a:?}");
    }
    Ok(())
}
