// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-17: per-tracker status
// (qBittorrent's tracker list) and scrape support. Licensed under Apache-2.0 like the rest of
// rqbit.
// 2026-11-22: TrackerStatuses also carries the "reannounce now" signal (qBittorrent's
// "Force reannounce", libtorrent force_reannounce with ignore_min_interval).
// 2026-11-26: trackers can be added and removed while running (qBittorrent's "Add trackers",
// "Edit tracker URL", "Remove tracker"), and a reannounce can target some trackers only
// ("Force reannounce to selected").
// 2026-12-29: TrackerStatuses holds the list of trackers to announce to (with tiers); a running
// TrackerComms follows it.
// 2026-12-31: TrackerStatuses::version(), on_change().

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::{Context, bail};
use bencode::BencodeValue;
use buffers::ByteBuf;
use librqbit_core::hash_id::Id20;
use parking_lot::{Mutex, RwLock};
use url::Url;

use crate::tracker_tiers::TrackerList;

/// How often to scrape a tracker (after a successful announce). Scrapes only add the
/// "times downloaded" number; seeders/leechers already come with every announce.
pub const SCRAPE_INTERVAL: Duration = Duration::from_secs(30 * 60);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum TrackerStatusState {
    /// No announce attempted yet (or the torrent never went live).
    #[default]
    NotContacted,
    /// An announce is in flight.
    Updating,
    /// The last announce succeeded.
    Working,
    /// The tracker replied with an error ("failure reason" / UDP error).
    TrackerError,
    /// The tracker could not be reached (DNS, connection, timeout, bad HTTP status).
    NotWorking,
}

/// What we know about one tracker of one torrent.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TrackerStatus {
    pub state: TrackerStatusState,
    /// Failure reason, "warning message", or the connection error.
    pub message: Option<String>,
    /// Seeders / leechers in the swarm according to the tracker (announce or scrape).
    pub seeders: Option<u32>,
    pub leechers: Option<u32>,
    /// "Times downloaded" (only available through scrape).
    pub downloaded: Option<u32>,
    /// Number of peers returned by the last announce.
    pub peers: Option<u32>,
    /// When the next announce is due.
    pub next_announce: Option<Instant>,
    /// Minimum announce interval the tracker asked for.
    pub min_interval: Option<Duration>,
    pub last_scrape: Option<Instant>,
}

/// Shared, cheaply clonable: the trackers one torrent announces to and what is known about each
/// (keyed by URL). A running TrackerComms follows the changes made here.
#[derive(Clone)]
pub struct TrackerStatuses {
    map: Arc<RwLock<HashMap<String, TrackerStatus>>>,
    requests: Arc<Mutex<Requests>>,
    /// Wakes the running TrackerComms after a change of `requests`.
    changed: Arc<tokio::sync::watch::Sender<()>>,
    version: Arc<AtomicU64>,
    #[allow(clippy::type_complexity)]
    listener: Arc<OnceLock<Box<dyn Fn() + Send + Sync>>>,
}

/// What a running TrackerComms has to do.
#[derive(Default)]
struct Requests {
    /// Goes up with every change; the reannounces below are the value they were made at.
    count: u64,
    list: TrackerList,
    /// The last reannounce to all trackers, and to single ones.
    reannounce_all: u64,
    reannounce: HashMap<Url, u64>,
}

/// The changes since the last call of [`TrackerStatuses::changes_since`].
pub(crate) struct Changes {
    /// For the next call.
    pub seen: u64,
    pub list: TrackerList,
    pub reannounce_all: bool,
    pub reannounce: HashSet<Url>,
}

impl Default for TrackerStatuses {
    fn default() -> Self {
        Self {
            map: Default::default(),
            requests: Default::default(),
            changed: Arc::new(tokio::sync::watch::channel(()).0),
            version: Default::default(),
            listener: Default::default(),
        }
    }
}

impl std::fmt::Debug for TrackerStatuses {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map().entries(self.map.read().iter()).finish()
    }
}

impl TrackerStatuses {
    /// Goes up whenever the list or a status changes.
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Acquire)
    }

    /// Calls `f` after every change of the version. Only the first call of this has an effect.
    pub fn on_change(&self, f: impl Fn() + Send + Sync + 'static) {
        let _ = self.listener.set(Box::new(f));
    }

    fn bump(&self) {
        self.version.fetch_add(1, Ordering::Release);
        if let Some(f) = self.listener.get() {
            f();
        }
    }

    fn request(&self, f: impl FnOnce(&mut Requests)) {
        {
            let mut r = self.requests.lock();
            r.count += 1;
            f(&mut r);
        }
        self.changed.send_replace(());
    }

    /// Ask every tracker in use to announce now, ignoring the tracker's (min) interval.
    pub fn reannounce(&self) {
        self.request(|r| r.reannounce_all = r.count);
    }

    /// Like [`reannounce`](Self::reannounce), for these trackers only, and also when they aren't
    /// in use because another one of their tier is.
    pub fn reannounce_some(&self, urls: &[Url]) {
        self.request(|r| {
            r.reannounce
                .extend(urls.iter().map(|u| (u.clone(), r.count)))
        });
    }

    /// The trackers to announce to. A running TrackerComms starts with the new ones right away
    /// and forgets the ones that are gone.
    pub fn set_list(&self, list: TrackerList) {
        {
            let mut map = self.map.write();
            let urls: HashSet<&str> = list.urls().map(Url::as_str).collect();
            map.retain(|url, _| urls.contains(url.as_str()));
            for url in urls {
                if !map.contains_key(url) {
                    map.insert(url.to_owned(), TrackerStatus::default());
                }
            }
        }
        self.bump();
        self.request(|r| {
            r.reannounce.retain(|url, _| list.urls().any(|u| u == url));
            r.list = list;
        });
    }

    /// The current list, and what was asked for after `seen`.
    pub(crate) fn changes_since(&self, seen: u64) -> Changes {
        let r = self.requests.lock();
        Changes {
            seen: r.count,
            list: r.list.clone(),
            reannounce_all: r.reannounce_all > seen,
            reannounce: r
                .reannounce
                .iter()
                .filter(|(_, n)| **n > seen)
                .map(|(url, _)| url.clone())
                .collect(),
        }
    }

    pub(crate) fn changed(&self) -> tokio::sync::watch::Receiver<()> {
        self.changed.subscribe()
    }

    /// All known trackers with their status, sorted by URL.
    pub fn snapshot(&self) -> Vec<(String, TrackerStatus)> {
        let mut v: Vec<_> = self
            .map
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        v.sort_by(|a, b| a.0.cmp(&b.0));
        v
    }

    pub fn get(&self, url: &Url) -> Option<TrackerStatus> {
        self.map.read().get(url.as_str()).cloned()
    }

    /// Does nothing for a tracker that isn't in the list (removed during its announce).
    pub fn update(&self, url: &Url, f: impl FnOnce(&mut TrackerStatus)) {
        if let Some(status) = self.map.write().get_mut(url.as_str()) {
            f(status);
        } else {
            return;
        }
        self.bump();
    }
}

/// BEP 48: the scrape URL is the announce URL with the last path segment's "announce" prefix
/// replaced by "scrape". Trackers whose URL doesn't follow that convention don't support scrape.
pub fn http_scrape_url(announce: &Url) -> Option<Url> {
    let mut url = announce.clone();
    let path = url.path().to_owned();
    let (dir, last) = path.rsplit_once('/')?;
    let rest = last.strip_prefix("announce")?;
    url.set_path(&format!("{dir}/scrape{rest}"));
    Some(url)
}

/// Counts from a scrape (BEP 48 / BEP 15 naming: complete = seeders, incomplete = leechers).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScrapeCounts {
    pub seeders: u32,
    pub downloaded: u32,
    pub leechers: u32,
}

/// Parse an HTTP scrape response: `d5:filesd20:<info hash>d8:completei..e10:downloadedi..e10:incompletei..eeee`.
pub fn parse_http_scrape(body: &[u8], info_hash: &Id20) -> anyhow::Result<ScrapeCounts> {
    let value: BencodeValue<ByteBuf<'_>> =
        bencode::dyn_from_bytes(body).map_err(|e| e.into_anyhow())?;
    let BencodeValue::Dict(top) = value else {
        bail!("scrape response is not a dictionary")
    };
    let key = |k: &'static [u8]| ByteBuf::from(k);
    if let Some(BencodeValue::Bytes(reason)) = top.get(&key(b"failure reason")) {
        bail!(
            "tracker returned failure: {}",
            String::from_utf8_lossy(reason.as_ref())
        );
    }
    let Some(BencodeValue::Dict(files)) = top.get(&key(b"files")) else {
        bail!("scrape response has no \"files\"")
    };
    let Some(BencodeValue::Dict(entry)) = files.get(&ByteBuf::from(&info_hash.0[..])) else {
        bail!("scrape response doesn't mention our info hash")
    };
    let number = |k: &'static [u8]| -> anyhow::Result<u32> {
        match entry.get(&key(k)) {
            Some(BencodeValue::Integer(i)) => {
                u32::try_from((*i).max(0)).context("scrape number out of range")
            }
            None => Ok(0),
            Some(_) => bail!("scrape field is not an integer"),
        }
    };
    Ok(ScrapeCounts {
        seeders: number(b"complete")?,
        downloaded: number(b"downloaded")?,
        leechers: number(b"incomplete")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scrape_urls_follow_bep48() {
        let u = |s: &str| Url::parse(s).unwrap();
        let s = |u: Option<Url>| u.map(|u| u.to_string());
        assert_eq!(
            s(http_scrape_url(&u("http://example.com/announce"))),
            Some("http://example.com/scrape".into())
        );
        assert_eq!(
            s(http_scrape_url(&u(
                "http://example.com/x/announce.php?passkey=abc"
            ))),
            Some("http://example.com/x/scrape.php?passkey=abc".into())
        );
        assert_eq!(
            s(http_scrape_url(&u("https://example.com/announce_v2"))),
            Some("https://example.com/scrape_v2".into())
        );
        assert_eq!(http_scrape_url(&u("http://example.com/a")), None);
        assert_eq!(http_scrape_url(&u("http://example.com/x/announce/y")), None);
    }

    #[test]
    fn parses_http_scrape() {
        let hash = Id20::new([7u8; 20]);
        let mut body = b"d5:filesd20:".to_vec();
        body.extend_from_slice(&hash.0);
        body.extend_from_slice(b"d8:completei5e10:downloadedi50e10:incompletei10eeee");
        assert_eq!(
            parse_http_scrape(&body, &hash).unwrap(),
            ScrapeCounts {
                seeders: 5,
                downloaded: 50,
                leechers: 10
            }
        );
        assert!(parse_http_scrape(&body, &Id20::new([8u8; 20])).is_err());
        assert!(parse_http_scrape(b"d14:failure reason4:nopee", &hash).is_err());
        assert!(parse_http_scrape(b"le", &hash).is_err());
    }

    fn url(s: &str) -> Url {
        Url::parse(s).unwrap()
    }

    #[test]
    fn requests_are_seen_once() {
        let s = TrackerStatuses::default();
        let [a, b] = ["http://a.example/announce", "http://b.example/announce"].map(url);
        s.set_list(TrackerList::from_tiers([[a.clone()], [b.clone()]]));
        let rx = s.changed();
        let seen = s.changes_since(0).seen;
        s.reannounce_some(std::slice::from_ref(&a));
        s.reannounce_some(std::slice::from_ref(&b));
        assert!(rx.has_changed().unwrap());
        // The second one didn't replace the first.
        let c = s.changes_since(seen);
        assert_eq!(c.reannounce, [a.clone(), b.clone()].into());
        assert!(!c.reannounce_all);
        s.reannounce();
        let c = s.changes_since(c.seen);
        assert!(c.reannounce.is_empty() && c.reannounce_all);
        assert!(!s.changes_since(c.seen).reannounce_all);
    }

    #[test]
    fn statuses_follow_the_list() {
        let s = TrackerStatuses::default();
        let a = url("udp://b.example:1/announce");
        let b = url("http://a.example/announce");
        s.set_list(TrackerList::from_tiers([[a.clone()], [b.clone()]]));
        let working = |st: &mut TrackerStatus| st.state = TrackerStatusState::Working;
        s.clone().update(&b, working);
        let snap = s.snapshot();
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[0].0, b.to_string());
        assert_eq!(snap[0].1.state, TrackerStatusState::Working);
        assert_eq!(s.get(&a).unwrap().state, TrackerStatusState::NotContacted);
        // An announce that was under way when its tracker was removed doesn't bring it back.
        s.set_list(TrackerList::from_tiers([[b.clone()]]));
        s.update(&a, working);
        assert_eq!(s.snapshot().len(), 1);
        assert_eq!(s.get(&b).unwrap().state, TrackerStatusState::Working);
    }
}
