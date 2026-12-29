// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29: end-to-end tests for tracker
// tiers (BEP 12) against a fake HTTP tracker on localhost. Licensed under Apache-2.0 like the
// rest of rqbit.

use std::{
    collections::HashSet,
    path::Path,
    sync::{Arc, Mutex, atomic::AtomicBool, atomic::AtomicU64},
    time::Duration,
};

use anyhow::Context;
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    time::timeout,
};

use super::{
    e2e_fast_extension::poll,
    test_util::{create_new_file_with_random_content, setup_test_logging},
};
use crate::{
    AddTorrent, AddTorrentOptions, AnnounceRules, ManagedTorrent, Session, SessionOptions,
    SessionPersistenceConfig, TrackerList, TrackerStatusState,
    torrent_creator::{TorrentCreatorOptions, create_torrent_file},
};

/// `/NAME/announce` for any name; the ones in `down` answer with an error.
struct Trackers {
    port: u16,
    announced: Arc<Mutex<Vec<String>>>,
    down: Arc<Mutex<HashSet<String>>>,
}

impl Trackers {
    async fn new(down: &[&str]) -> anyhow::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let this = Self {
            port: listener.local_addr()?.port(),
            announced: Default::default(),
            down: Arc::new(Mutex::new(down.iter().map(|s| s.to_string()).collect())),
        };
        let (announced, down) = (this.announced.clone(), this.down.clone());
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                let request = String::from_utf8_lossy(&buf[..n]).into_owned();
                let mut path = request
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .split(['/', '?']);
                let name = path.nth(1).unwrap_or("").to_owned();
                let body = if path.next() != Some("announce") {
                    "d5:filesdee"
                } else {
                    announced.lock().unwrap().push(name.clone());
                    if down.lock().unwrap().contains(&name) {
                        "d14:failure reason4:downe"
                    } else {
                        "d8:intervali1800e5:peers0:e"
                    }
                };
                let answer = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(answer.as_bytes()).await;
            }
        });
        Ok(this)
    }

    fn url(&self, name: &str) -> String {
        format!("http://127.0.0.1:{}/{name}/announce", self.port)
    }

    /// "a b, c": a and b in tier 0, c in tier 1.
    fn tiers(&self, text: &str) -> Vec<Vec<String>> {
        let tier = |t: &str| t.split_whitespace().map(|n| self.url(n)).collect();
        text.split(',').map(tier).collect()
    }

    fn list(&self, text: &str) -> TrackerList {
        let tiers = self.tiers(text).into_iter();
        TrackerList::from_tiers(tiers.map(|t| t.into_iter().map(|u| u.parse().unwrap())))
    }

    fn announced(&self) -> String {
        let mut names = self.announced.lock().unwrap().clone();
        names.sort();
        names.join(" ")
    }

    /// Waits for exactly these announces since the last call (names sorted).
    async fn expect(&self, names: &str) -> anyhow::Result<()> {
        let result = poll(names, Duration::from_secs(10), || {
            (self.announced() == names).then_some(())
        })
        .await;
        // Nobody else is asked after them.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(self.announced(), names);
        self.announced.lock().unwrap().clear();
        result
    }
}

fn torrent(
    dir: &Path,
    trackers: Vec<Vec<String>>,
    private: bool,
) -> anyhow::Result<AddTorrent<'static>> {
    let file = dir.join("data.bin");
    if !file.exists() {
        create_new_file_with_random_content(&file, 64 * 1024);
    }
    let options = TorrentCreatorOptions {
        private,
        trackers,
        ..Default::default()
    };
    let created =
        create_torrent_file(&file, &options, &AtomicU64::new(0), &AtomicBool::new(false))?;
    Ok(AddTorrent::from_bytes(created.bytes))
}

async fn session(dir: &Path) -> anyhow::Result<Arc<Session>> {
    Session::new_with_opts(
        dir.to_owned(),
        SessionOptions {
            dht: None,
            persistence: Some(SessionPersistenceConfig::Json {
                folder: Some(dir.join("state")),
            }),
            listen: None,
            disable_local_service_discovery: true,
            trackers: HashSet::new(),
            ..Default::default()
        },
    )
    .await
}

async fn add(
    session: &Arc<Session>,
    torrent: AddTorrent<'static>,
    opts: AddTorrentOptions,
) -> anyhow::Result<Arc<ManagedTorrent>> {
    let opts = AddTorrentOptions {
        overwrite: true,
        ..opts
    };
    session
        .add_torrent(torrent, Some(opts))
        .await?
        .into_handle()
        .context("handle")
}

fn state(t: &ManagedTorrent, url: &str) -> TrackerStatusState {
    let statuses = t.tracker_statuses();
    statuses
        .into_iter()
        .find(|(u, _)| u == url)
        .unwrap()
        .1
        .state
}

async fn run(test: impl Future<Output = anyhow::Result<()>>) -> anyhow::Result<()> {
    setup_test_logging();
    timeout(Duration::from_secs(60), test)
        .await
        .context("test timed out")?
}

#[tokio::test(flavor = "multi_thread")]
async fn test_one_tracker_of_every_tier() -> anyhow::Result<()> {
    run(async {
        let trackers = Trackers::new(&["bad"]).await?;
        let dir = TempDir::with_prefix("rqbit_tiers")?;
        let session = session(dir.path()).await?;
        let torrent = torrent(
            dir.path(),
            trackers.tiers("bad good spare, other rest"),
            false,
        )?;
        let t = add(&session, torrent, AddTorrentOptions::default()).await?;
        // The failed one is replaced right away.
        trackers.expect("bad good other").await?;
        use TrackerStatusState::*;
        assert_eq!(state(&t, &trackers.url("bad")), TrackerError);
        assert_eq!(state(&t, &trackers.url("good")), Working);
        assert_eq!(state(&t, &trackers.url("spare")), NotContacted);
        // The one that works stays in use.
        session.reannounce(&t);
        trackers.expect("good other").await?;
        // Selected ones announce anyway.
        session.reannounce_trackers(&t, &[trackers.url("spare").parse()?]);
        trackers.expect("spare").await?;

        // Another tier for the spare one: used as well from now on.
        session.set_trackers(&t, trackers.list("bad good, other rest, spare new"));
        session.reannounce(&t);
        trackers.expect("good other spare").await?;

        session.set_announce_rules(AnnounceRules {
            all_trackers: true,
            all_tiers: true,
        });
        session.reannounce(&t);
        trackers.expect("bad good new other rest spare").await?;
        session.stop().await;
        Ok(())
    })
    .await
}

/// BEP 27: one at a time, but the others are there when it fails; the session's trackers and the
/// ones added to new torrents never hear about it.
#[tokio::test(flavor = "multi_thread")]
async fn test_private_torrent_uses_one_tracker_at_a_time() -> anyhow::Result<()> {
    run(async {
        let trackers = Trackers::new(&["a"]).await?;
        let dir = TempDir::with_prefix("rqbit_tiers_private")?;
        let session = Session::new_with_opts(
            dir.path().to_owned(),
            SessionOptions {
                dht: None,
                persistence: None,
                listen: None,
                disable_local_service_discovery: true,
                trackers: [trackers.url("everywhere").parse()?].into(),
                ..Default::default()
            },
        )
        .await?;
        let custom = || AddTorrentOptions {
            trackers: Some(vec![trackers.url("custom")]),
            ..Default::default()
        };
        let private = torrent(dir.path(), trackers.tiers("a, b, c"), true)?;
        let t = add(&session, private, custom()).await?;
        trackers.expect("a b").await?;
        assert_eq!(t.trackers(), trackers.list("a, b, c"));
        let public = torrent(dir.path(), trackers.tiers("d, e"), false)?;
        add(&session, public, custom()).await?;
        trackers.expect("custom d e everywhere").await?;
        session.stop().await;
        Ok(())
    })
    .await
}

/// Trackers that are added before the torrent runs aren't forgotten, also if it had none.
#[tokio::test(flavor = "multi_thread")]
async fn test_trackers_added_while_the_torrent_starts() -> anyhow::Result<()> {
    run(async {
        let trackers = Trackers::new(&[]).await?;
        let dir = TempDir::with_prefix("rqbit_tiers_start")?;
        let session = session(dir.path()).await?;
        let none = torrent(dir.path(), vec![], false)?;
        let t = add(&session, none, AddTorrentOptions::default()).await?;
        // Not running yet, or just now: it doesn't matter.
        session.set_trackers(&t, trackers.list("a, b"));
        trackers.expect("a b").await?;
        // A pause ends the announces; the new list counts after it.
        session.pause(&t).await?;
        session.set_trackers(&t, trackers.list("c, d"));
        session.reannounce(&t);
        trackers.expect("").await?;
        session.unpause(&t).await?;
        trackers.expect("c d").await?;
        session.stop().await;
        Ok(())
    })
    .await
}

#[tokio::test(flavor = "multi_thread")]
async fn test_tiers_survive_a_restart_and_an_export() -> anyhow::Result<()> {
    run(async {
        let trackers = Trackers::new(&[]).await?;
        let dir = TempDir::with_prefix("rqbit_tiers_restart")?;
        let first = session(dir.path()).await?;
        let own = torrent(dir.path(), trackers.tiers("a b, c"), false)?;
        let opts = AddTorrentOptions {
            paused: true,
            trackers: Some(["d", "b", "e", "f"].map(|n| trackers.url(n)).to_vec()),
            tracker_tiers: Some(vec![0, 0, 0, 1]),
            ..Default::default()
        };
        let t = add(&first, own, opts).await?;
        // Added after the torrent's own tiers, without the one it has already.
        let expected = trackers.list("a b, c, d e, f");
        assert_eq!(t.trackers(), expected);
        let exported = crate::torrent_from_bytes(&t.export_torrent_bytes()?)?
            .announce_list
            .len();
        assert_eq!(exported, 4);
        first.stop().await;

        let second = session(dir.path()).await?;
        let t = second.get(0.into()).context("restored")?;
        assert_eq!(t.trackers(), expected);

        // Changed: so are the ones that were removed not asked once more after the next start.
        let changed = trackers.list("f, a");
        second.set_trackers(&t, changed.clone());
        let db = dir.path().join("state").join("session.json");
        poll("saved", Duration::from_secs(10), || {
            let saved = std::fs::read_to_string(&db).ok()?;
            (!saved.contains(&trackers.url("c"))).then_some(())
        })
        .await?;
        second.stop().await;
        let third = session(dir.path()).await?;
        let t = third.get(0.into()).context("restored again")?;
        assert_eq!(t.trackers(), changed);
        third.stop().await;
        Ok(())
    })
    .await
}

/// A list that is still being saved when its torrent is removed doesn't bring it back.
#[tokio::test(flavor = "multi_thread")]
async fn test_removed_right_after_a_change() -> anyhow::Result<()> {
    run(async {
        let trackers = Trackers::new(&[]).await?;
        let dir = TempDir::with_prefix("rqbit_tiers_removed")?;
        let session = session(dir.path()).await?;
        let db = dir.path().join("state").join("session.json");
        for _ in 0..50 {
            let torrent = torrent(dir.path(), vec![], false)?;
            let opts = AddTorrentOptions {
                paused: true,
                ..Default::default()
            };
            let t = add(&session, torrent, opts).await?;
            session.set_trackers(&t, trackers.list("a"));
            session.delete(t.id().into(), false).await?;
            // The same as a save that comes too late.
            session.try_update_persistence_metadata(&t).await;
            let saved = std::fs::read_to_string(&db)?;
            assert!(!saved.contains(&t.info_hash().as_string()), "{saved}");
        }
        session.stop().await;
        Ok(())
    })
    .await
}
