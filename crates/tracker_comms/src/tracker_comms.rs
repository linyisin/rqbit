// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-17:
//   - record per-tracker status (TrackerStatuses) around every announce, and scrape (HTTP BEP 48,
//     UDP BEP 15) after a successful announce at most every 30 minutes.
//   - 2026-11-22: TrackerStatuses::reannounce() cuts the wait short (also the retry backoff), so
//     every tracker announces again right away.
//   - 2026-11-22: HTTP announces and scrapes give up after 30 seconds (libtorrent's
//     tracker_completion_timeout); the shared HTTP client has no timeout, so an unreachable
//     tracker used to stay "updating" until the OS gave up on the connection.
//   - 2026-11-26: trackers added while running (TrackerStatuses::add) start announcing right
//     away, removed ones stop before their next announce; a reannounce can target some trackers
//     only. The stream keeps running while it has no trackers left (more can be added).
//   - 2026-12-28: the next announce waits `interval` (with `min interval` as a lower bound), not
//     `min interval` (upstream issue #730), kept between 5 minutes and a week like libtorrent.
//   - 2026-12-28: announce events like libtorrent (AnnounceEvents): "started" once, "completed"
//     once and right away when the download finishes, none on regular announces (UDP used to
//     send started/completed every time); `downloaded` is the bytes received from peers
//     (upstream issue #793); UDP trackers honour force_tracker_interval like HTTP ones.
//   - 2026-12-29: HTTP and UDP trackers share one loop (monitor_tracker). After a failure every
//     tracker is retried with libtorrent's back-off (a UDP tracker that had worked before used
//     to wait its whole announce interval), a name that doesn't resolve shows as an error, and
//     answers over 1 MiB are refused.
//   - 2026-12-29: tiers (BEP 12): one schedule per torrent (TrackerComms::run, tracker_tiers.rs)
//     instead of a loop per tracker. By default one tracker of every tier is used, the next one
//     when it fails; before, all of them were.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::collections::HashMap;
use std::net::SocketAddr;
use std::net::SocketAddrV4;
use std::net::SocketAddrV6;
use std::sync::Arc;
use std::time::Duration;
use std::time::Instant;

use anyhow::Context;
use anyhow::bail;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::BoxFuture;
use futures::stream::BoxStream;
use futures::stream::FuturesUnordered;
use parking_lot::RwLock;
use tracing::Instrument;
use tracing::debug;
use tracing::debug_span;
use tracing::trace;
use url::Url;

use crate::tracker_comms_http;
use crate::tracker_comms_udp;
use crate::tracker_comms_udp::UdpTrackerClient;
use crate::tracker_status::{
    Changes, SCRAPE_INTERVAL, TrackerStatusState, TrackerStatuses, http_scrape_url,
    parse_http_scrape,
};
use crate::tracker_tiers::{Action, AnnounceRules, Candidate, Plan, TrackerList, plan};
use librqbit_core::hash_id::Id20;

pub struct TrackerComms {
    info_hash: Id20,
    peer_id: Id20,
    stats: Box<dyn TorrentStatsProvider>,
    force_tracker_interval: Option<Duration>,
    /// qbt-rs: can change while running.
    rules: SharedAnnounceRules,
    tx: Sender,
    // This MUST be set as trackers don't work with 0 port.
    announce_port: u16,
    reqwest_client: reqwest::Client,
    key: u32,
    /// qbt-rs: per-tracker status, shared with whoever started us.
    statuses: TrackerStatuses,
}

/// qbt-rs: an HTTP tracker answered with "failure reason".
#[derive(Debug)]
struct HttpTrackerFailure(String);

impl std::fmt::Display for HttpTrackerFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "tracker returned failure. Failure reason: {}", self.0)
    }
}

impl std::error::Error for HttpTrackerFailure {}

/// qbt-rs: how long one HTTP announce or scrape may take (libtorrent's tracker_completion_timeout).
const HTTP_TRACKER_TIMEOUT: Duration = Duration::from_secs(30);

/// qbt-rs: bounds for the announce interval a tracker asks for, like libtorrent
/// (`settings_pack::min_announce_interval`, 5 minutes, "mitigates hammering mis-configured
/// trackers"; at most a week, `udp_tracker_connection.cpp`).
const MIN_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(5 * 60);
const MAX_ANNOUNCE_INTERVAL: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// qbt-rs: the wait before the next regular announce. It is `interval`; `min interval` is only a
/// lower bound (upstream issue #730: rqbit used to announce every `min interval`).
fn announce_interval(interval: u64, min_interval: Option<u64>) -> Duration {
    Duration::from_secs(interval.max(min_interval.unwrap_or(0)))
        .clamp(MIN_ANNOUNCE_INTERVAL, MAX_ANNOUNCE_INTERVAL)
}

/// qbt-rs: the wait before trying again after `fails` failures in a row: libtorrent's
/// `announce_infohash::failed` with the default tracker_backoff of 250 (17 s, 55 s, 1 min 57 s,
/// ..., at most an hour).
fn retry_delay(fails: u32) -> Duration {
    const MIN: Duration = Duration::from_secs(5);
    const MAX: Duration = Duration::from_secs(60 * 60);
    const BACKOFF_PERCENT: u32 = 250;
    let fails = fails.min(127);
    (MIN + MIN * (fails * fails * BACKOFF_PERCENT) / 100).min(MAX)
}

/// qbt-rs: the longest answer read from an HTTP tracker (libtorrent's
/// tracker_maximum_response_length).
const MAX_HTTP_RESPONSE: usize = 1024 * 1024;

/// qbt-rs: sends a request to an HTTP tracker and reads its answer. The URL is left out of the
/// errors: it can contain the user's passkey, and they are shown in the UI.
async fn http_tracker_fetch(request: reqwest::RequestBuilder) -> anyhow::Result<Vec<u8>> {
    let mut response = request.send().await.map_err(reqwest::Error::without_url)?;
    if !response.status().is_success() {
        bail!("tracker responded with {:?}", response.status());
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(reqwest::Error::without_url)?
    {
        if body.len() + chunk.len() > MAX_HTTP_RESPONSE {
            bail!("the tracker's answer is too long");
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// qbt-rs: a GET to an HTTP tracker, with [`HTTP_TRACKER_TIMEOUT`]. The session's client is also
/// used for web seeds and big downloads, so the timeout is set per request.
fn http_tracker_get(client: &reqwest::Client, url: Url) -> reqwest::RequestBuilder {
    client.get(url).timeout(HTTP_TRACKER_TIMEOUT)
}

/// qbt-rs: whether an announce error came from the tracker itself or from not reaching it.
fn error_state(e: &anyhow::Error) -> TrackerStatusState {
    if e.downcast_ref::<HttpTrackerFailure>().is_some()
        || e.downcast_ref::<tracker_comms_udp::TrackerReplyError>()
            .is_some()
    {
        TrackerStatusState::TrackerError
    } else {
        TrackerStatusState::NotWorking
    }
}

fn error_message(e: &anyhow::Error) -> String {
    if let Some(f) = e.downcast_ref::<HttpTrackerFailure>() {
        return f.0.clone();
    }
    if let Some(f) = e.downcast_ref::<tracker_comms_udp::TrackerReplyError>() {
        return f.0.clone();
    }
    format!("{e:#}")
}

#[derive(Default)]
pub enum TrackerCommsStatsState {
    #[default]
    None,
    Initializing,
    Paused,
    Live,
}

#[derive(Default)]
pub struct TrackerCommsStats {
    pub uploaded_bytes: u64,
    /// Bytes we have (verified pieces): `left` and "completed" come from it.
    pub downloaded_bytes: u64,
    /// qbt-rs: bytes received from peers, reported as `downloaded` (upstream issue #793: seeding
    /// data we already had used to report the whole torrent as downloaded on every announce).
    pub fetched_bytes: u64,
    pub total_bytes: u64,
    pub torrent_state: TrackerCommsStatsState,
}

impl TrackerCommsStats {
    pub fn get_left_to_download_bytes(&self) -> u64 {
        let total = self.total_bytes;
        let down = self.downloaded_bytes;
        if total >= down {
            return total - down;
        }
        0
    }

    pub fn is_completed(&self) -> bool {
        self.downloaded_bytes >= self.total_bytes
    }
}

pub trait TorrentStatsProvider: Send + Sync {
    fn get(&self) -> TrackerCommsStats;
}

/// qbt-rs: the event of one announce (BEP 3 / BEP 15).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AnnounceEvent {
    None,
    Started,
    Completed,
    Stopped,
}

impl AnnounceEvent {
    fn http(self) -> Option<tracker_comms_http::TrackerRequestEvent> {
        use tracker_comms_http::TrackerRequestEvent as E;
        match self {
            AnnounceEvent::None => None,
            AnnounceEvent::Started => Some(E::Started),
            AnnounceEvent::Completed => Some(E::Completed),
            AnnounceEvent::Stopped => Some(E::Stopped),
        }
    }

    fn udp(self) -> u32 {
        use tracker_comms_udp::*;
        match self {
            AnnounceEvent::None => EVENT_NONE,
            AnnounceEvent::Started => EVENT_STARTED,
            AnnounceEvent::Completed => EVENT_COMPLETED,
            AnnounceEvent::Stopped => EVENT_STOPPED,
        }
    }
}

/// qbt-rs: which events one tracker still has to get, like libtorrent's `announce_infohash`
/// (`start_sent`, `complete_sent`) and `torrent::send_tracker_request`: "started" on the first
/// announce, "completed" once when the download finishes, nothing on the regular announces.
/// Upstream sent "started" on every UDP announce while downloading and "completed" on every UDP
/// announce while seeding, and never sent "completed" over HTTP.
#[derive(Default)]
struct AnnounceEvents {
    started_sent: bool,
    complete_sent: bool,
    /// Seen running without all the data: only such a torrent sends "completed". One that is
    /// complete when it starts running (added as a seed, or checked complete) doesn't; libtorrent
    /// then assumes it was sent when the data was downloaded.
    seen_downloading: bool,
}

impl AnnounceEvents {
    fn observe(&mut self, stats: &TrackerCommsStats) {
        if !matches!(stats.torrent_state, TrackerCommsStatsState::Live) {
            return;
        }
        if !stats.is_completed() {
            self.seen_downloading = true;
        } else if !self.seen_downloading {
            self.complete_sent = true;
        }
    }

    fn completed_due(&self, stats: &TrackerCommsStats) -> bool {
        !self.complete_sent
            && matches!(stats.torrent_state, TrackerCommsStatsState::Live)
            && stats.is_completed()
    }

    /// The event for the next announce.
    fn next(&mut self, stats: &TrackerCommsStats) -> AnnounceEvent {
        self.observe(stats);
        if matches!(stats.torrent_state, TrackerCommsStatsState::Paused) {
            AnnounceEvent::Stopped
        } else if !self.started_sent {
            AnnounceEvent::Started
        } else if self.completed_due(stats) {
            AnnounceEvent::Completed
        } else {
            AnnounceEvent::None
        }
    }

    /// The tracker answered an announce with this event.
    fn sent(&mut self, event: AnnounceEvent) {
        match event {
            AnnounceEvent::Started => self.started_sent = true,
            AnnounceEvent::Completed => self.complete_sent = true,
            AnnounceEvent::None | AnnounceEvent::Stopped => {}
        }
    }
}

/// qbt-rs: how often a downloading torrent is checked for "finished" between announces, so
/// "completed" goes out right away (libtorrent announces when a torrent finishes).
const COMPLETED_POLL_INTERVAL: Duration = Duration::from_secs(10);

impl TorrentStatsProvider for () {
    fn get(&self) -> TrackerCommsStats {
        Default::default()
    }
}

type Sender = tokio::sync::mpsc::Sender<SocketAddr>;

/// qbt-rs: the session's rules; a change counts from the next announce on.
pub type SharedAnnounceRules = Arc<RwLock<AnnounceRules>>;

enum SupportedTracker {
    Udp(Url),
    Http(Url),
}

impl SupportedTracker {
    fn from_url(url: Url) -> Option<Self> {
        match url.scheme() {
            "http" | "https" => Some(SupportedTracker::Http(url)),
            "udp" => Some(SupportedTracker::Udp(url)),
            _ => {
                debug!("unsupported tracker URL: {}", url);
                None
            }
        }
    }
}

impl SupportedTracker {
    fn url(&self) -> &Url {
        match self {
            SupportedTracker::Udp(url) | SupportedTracker::Http(url) => url,
        }
    }
}

impl std::fmt::Debug for SupportedTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            SupportedTracker::Udp(u) => std::fmt::Display::fmt(u, f),
            SupportedTracker::Http(u) => std::fmt::Display::fmt(u, f),
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum UdpTrackerAddrs {
    One(SocketAddr),
    Two(SocketAddrV4, SocketAddrV6),
}

impl UdpTrackerAddrs {
    fn first(self) -> SocketAddr {
        match self {
            UdpTrackerAddrs::One(addr) => addr,
            UdpTrackerAddrs::Two(v4, _) => v4.into(),
        }
    }
}

async fn udp_tracker_to_socket_addrs(
    host: url::Host<&str>,
    port: u16,
) -> anyhow::Result<UdpTrackerAddrs> {
    let res = match host {
        url::Host::Domain(name) => {
            // Use the first IPv4 and the first IPv6 addresses only.

            let mut v4: Option<SocketAddrV4> = None;
            let mut v6: Option<SocketAddrV6> = None;
            for addr in tokio::net::lookup_host((name, port))
                .await
                .with_context(|| format!("error looking up hostname {name}"))?
            {
                match (v4, v6, addr) {
                    (None, _, SocketAddr::V4(addr)) => v4 = Some(addr),
                    (_, None, SocketAddr::V6(addr)) => v6 = Some(addr),
                    _ => continue,
                }
            }
            let res = match (v4, v6) {
                (Some(v4), Some(v6)) => UdpTrackerAddrs::Two(v4, v6),
                (Some(v4), None) => UdpTrackerAddrs::One(v4.into()),
                (None, Some(v6)) => UdpTrackerAddrs::One(v6.into()),
                _ => anyhow::bail!("zero addresses returned looking up {name}"),
            };
            trace!(?res, "resolved");
            res
        }
        url::Host::Ipv4(addr) => UdpTrackerAddrs::One((addr, port).into()),
        url::Host::Ipv6(addr) => UdpTrackerAddrs::One((addr, port).into()),
    };
    Ok(res)
}

/// qbt-rs: one tracker of a running torrent.
struct ScheduledTracker {
    /// An answer is for this one, not for a tracker with the same URL that was here before.
    id: u64,
    tracker: Arc<SupportedTracker>,
    tier: u32,
    events: AnnounceEvents,
    /// Where a UDP tracker was last time.
    udp_addrs: Option<UdpTrackerAddrs>,
    /// In a row.
    fails: u32,
    updating: bool,
    forced: bool,
    /// A reannounce was asked for during an announce: another one follows it.
    again: bool,
    due: Instant,
    /// Not used, because others are (Action::Idle).
    idle: bool,
}

/// qbt-rs: the trackers of a running torrent, in the order they are tried: by tier, and in every
/// tier the failed ones last (BEP 12 moves the one that works to the front).
#[derive(Default)]
struct Schedule {
    trackers: Vec<ScheduledTracker>,
    last_id: u64,
}

impl Schedule {
    fn sort(&mut self) {
        self.trackers.sort_by_key(|t| (t.tier, t.fails > 0));
    }

    /// New trackers are due now; the others keep what is known about them.
    fn set_list(&mut self, list: &TrackerList, now: Instant) {
        let mut known: HashMap<Url, ScheduledTracker> = self
            .trackers
            .drain(..)
            .map(|t| (t.tracker.url().clone(), t))
            .collect();
        for new in list.iter() {
            if let Some(t) = known.remove(&new.url) {
                self.trackers.push(ScheduledTracker {
                    tier: new.tier,
                    ..t
                });
            } else if let Some(tracker) = SupportedTracker::from_url(new.url.clone()) {
                self.last_id += 1;
                self.trackers.push(ScheduledTracker {
                    id: self.last_id,
                    tracker: Arc::new(tracker),
                    tier: new.tier,
                    events: AnnounceEvents::default(),
                    udp_addrs: None,
                    fails: 0,
                    updating: false,
                    forced: false,
                    again: false,
                    due: now,
                    idle: false,
                });
            }
        }
        self.sort();
    }

    fn apply(&mut self, changes: &Changes, now: Instant) {
        self.set_list(&changes.list, now);
        for t in &mut self.trackers {
            if changes.reannounce_all {
                t.again = t.updating;
                t.due = now;
            }
            t.forced |= changes.reannounce.contains(t.tracker.url());
        }
    }

    fn plan(&self, now: Instant, rules: AnnounceRules) -> Plan {
        let candidates = self.trackers.iter().map(|t| Candidate {
            tier: t.tier,
            failed: t.fails > 0,
            updating: t.updating,
            forced: t.forced,
            due: t.due,
        });
        plan(candidates, now, rules)
    }

    /// Notes how an announce went. Returns when the next one is due, or `None` if the tracker was
    /// removed meanwhile.
    fn answered(
        &mut self,
        announced: &Announced,
        stats: &TrackerCommsStats,
        now: Instant,
    ) -> Option<Instant> {
        let i = self.trackers.iter().position(|t| t.id == announced.id)?;
        let t = &mut self.trackers[i];
        t.updating = false;
        t.udp_addrs = announced.udp_addrs;
        match announced.result {
            Ok(interval) => {
                t.fails = 0;
                t.due = now + interval;
                t.events.sent(announced.event);
                t.events.observe(stats);
                if t.events.completed_due(stats) {
                    // It finished during the announce.
                    t.due = now;
                }
            }
            Err(_) => {
                t.fails += 1;
                t.due = now + retry_delay(t.fails);
            }
        }
        if std::mem::take(&mut t.again) {
            t.due = now;
        }
        let due = t.due;
        if t.fails > 0 {
            // Behind the ones that failed before it.
            let failed = self.trackers.remove(i);
            self.trackers.push(failed);
        }
        self.sort();
        Some(due)
    }

    /// Looks whether the torrent has finished; "completed" is due then. Returns true once there
    /// is nothing more to look for.
    fn check_completed(&mut self, stats: &TrackerCommsStats, now: Instant) -> bool {
        for t in &mut self.trackers {
            t.events.observe(stats);
            if t.events.started_sent && t.events.completed_due(stats) && !t.updating {
                t.due = now;
            }
        }
        matches!(stats.torrent_state, TrackerCommsStatsState::Live) && stats.is_completed()
    }
}

/// qbt-rs: how an announce went.
struct Announced {
    id: u64,
    tracker: Arc<SupportedTracker>,
    event: AnnounceEvent,
    udp_addrs: Option<UdpTrackerAddrs>,
    /// The time until the next one.
    result: anyhow::Result<Duration>,
}

/// qbt-rs: why TrackerComms looks at its schedule.
enum Wake {
    Changed,
    Announced(Announced),
    Timer,
}

impl TrackerComms {
    /// Announces to the trackers in `statuses` (TrackerStatuses::set_list, also while running)
    /// until the stream of the peers they return is dropped.
    // TODO: fix too many args
    #[allow(clippy::too_many_arguments)]
    pub fn start(
        info_hash: Id20,
        peer_id: Id20,
        stats: Box<dyn TorrentStatsProvider>,
        force_interval: Option<Duration>,
        rules: SharedAnnounceRules,
        announce_port: u16,
        reqwest_client: reqwest::Client,
        udp_client: UdpTrackerClient,
        // qbt-rs: filled in with each tracker's status as announces/scrapes happen.
        statuses: TrackerStatuses,
    ) -> BoxStream<'static, SocketAddr> {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<SocketAddr>(16);

        let s = async_stream::stream! {
            let mut changed = statuses.changed();
            let comms = Self {
                info_hash,
                peer_id,
                stats,
                force_tracker_interval: force_interval,
                rules,
                tx,
                announce_port,
                reqwest_client,
                key: rand::random(),
                statuses,
            };
            let mut schedule = Schedule::default();
            let mut work = FuturesUnordered::<BoxFuture<'_, Option<Announced>>>::new();
            // Everything is due, whatever was asked for before.
            let mut seen = u64::MAX;
            let mut check_completed = Some(Instant::now() + COMPLETED_POLL_INTERVAL);
            let mut wake = Wake::Changed;
            // Runs until dropped (the torrent stops); trackers can be added meanwhile.
            loop {
                let now = Instant::now();
                match wake {
                    Wake::Changed => {
                        changed.mark_unchanged();
                        let changes = comms.statuses.changes_since(seen);
                        seen = changes.seen;
                        schedule.apply(&changes, now);
                    }
                    Wake::Announced(announced) => {
                        if comms.answered(&mut schedule, &announced, now) {
                            work.push(comms.scrape(announced, &udp_client));
                        }
                    }
                    Wake::Timer => {}
                }
                if check_completed.is_some_and(|t| t <= now) {
                    let finished = schedule.check_completed(&comms.stats.get(), now);
                    check_completed = (!finished).then(|| now + COMPLETED_POLL_INTERVAL);
                }
                let next = comms.announce_due(&mut schedule, &mut work, &udp_client, now);
                let until = [next, check_completed].into_iter().flatten().min();
                let timer = async {
                    match until {
                        Some(t) => tokio::time::sleep_until(t.into()).await,
                        None => std::future::pending().await,
                    }
                };
                tokio::pin!(timer);
                wake = loop {
                    tokio::select! {
                        addr = rx.recv() => {
                            if let Some(addr) = addr {
                                yield addr;
                            }
                        }
                        done = work.next(), if !work.is_empty() => {
                            // A scrape changes nothing here.
                            if let Some(Some(announced)) = done {
                                break Wake::Announced(announced);
                            }
                        }
                        // The sender is in `comms`.
                        _ = changed.changed() => break Wake::Changed,
                        _ = &mut timer => break Wake::Timer,
                    }
                };
            }
        };

        s.boxed()
    }

    /// qbt-rs: starts the announces that are due; returns when to look again.
    fn announce_due<'a>(
        &'a self,
        schedule: &mut Schedule,
        work: &mut FuturesUnordered<BoxFuture<'a, Option<Announced>>>,
        udp_client: &'a UdpTrackerClient,
        now: Instant,
    ) -> Option<Instant> {
        let plan = schedule.plan(now, *self.rules.read());
        for (t, action) in schedule.trackers.iter_mut().zip(plan.actions) {
            let was_idle = std::mem::replace(&mut t.idle, action == Action::Idle);
            let url = t.tracker.url();
            match action {
                Action::Announce => {
                    t.updating = true;
                    t.forced = false;
                    self.statuses
                        .update(url, |s| s.state = TrackerStatusState::Updating);
                    let event = t.events.next(&self.stats.get());
                    let (id, tracker, addrs) = (t.id, t.tracker.clone(), t.udp_addrs);
                    work.push(self.announce(id, tracker, event, addrs, udp_client));
                }
                Action::Wait if was_idle && !t.updating => {
                    let due = Some(t.due);
                    self.statuses.update(url, |s| s.next_announce = due);
                }
                Action::Idle if !was_idle => {
                    self.statuses.update(url, |s| s.next_announce = None);
                }
                Action::Wait | Action::Idle => {}
            }
        }
        plan.next
    }

    /// qbt-rs: returns whether the tracker answered and is still in the list.
    fn answered(&self, schedule: &mut Schedule, announced: &Announced, now: Instant) -> bool {
        let Some(due) = schedule.answered(announced, &self.stats.get(), now) else {
            return false;
        };
        self.statuses.update(announced.tracker.url(), |s| {
            s.next_announce = Some(due);
            if let Err(e) = &announced.result {
                s.state = error_state(e);
                s.message = Some(error_message(e));
            }
        });
        announced.result.is_ok()
    }

    fn span(&self, tracker: &SupportedTracker) -> tracing::Span {
        debug_span!(parent: None, "tracker", ?tracker, info_hash = ?self.info_hash)
    }

    fn announce<'a>(
        &'a self,
        id: u64,
        tracker: Arc<SupportedTracker>,
        event: AnnounceEvent,
        mut udp_addrs: Option<UdpTrackerAddrs>,
        udp_client: &'a UdpTrackerClient,
    ) -> BoxFuture<'a, Option<Announced>> {
        let span = self.span(&tracker);
        async move {
            let result = match &*tracker {
                SupportedTracker::Http(url) => self.announce_http(url, event).await,
                SupportedTracker::Udp(url) => {
                    self.announce_udp(url, udp_client, &mut udp_addrs, event)
                        .await
                }
            };
            if let Err(e) = &result {
                debug!("announce failed: {e:#}");
            }
            Some(Announced {
                id,
                tracker,
                event,
                udp_addrs,
                result: result.map(|interval| self.force_tracker_interval.unwrap_or(interval)),
            })
        }
        .instrument(span)
        .boxed()
    }

    fn scrape<'a>(
        &'a self,
        announced: Announced,
        udp_client: &'a UdpTrackerClient,
    ) -> BoxFuture<'a, Option<Announced>> {
        let span = self.span(&announced.tracker);
        async move {
            match (&*announced.tracker, announced.udp_addrs) {
                (SupportedTracker::Http(url), _) => self.maybe_scrape_http(url).await,
                (SupportedTracker::Udp(url), Some(addrs)) => {
                    self.maybe_scrape_udp(url, addrs.first(), udp_client).await
                }
                (SupportedTracker::Udp(_), None) => {}
            }
            None
        }
        .instrument(span)
        .boxed()
    }

    async fn announce_http(
        &self,
        tracker_url: &Url,
        event: AnnounceEvent,
    ) -> anyhow::Result<Duration> {
        let stats = self.stats.get();
        let request = tracker_comms_http::TrackerRequest {
            info_hash: &self.info_hash,
            peer_id: &self.peer_id,
            port: self.announce_port,
            uploaded: stats.uploaded_bytes,
            downloaded: stats.fetched_bytes,
            left: stats.get_left_to_download_bytes(),
            compact: true,
            no_peer_id: false,
            event: event.http(),
            ip: None,
            numwant: None,
            key: Some(self.key),
            trackerid: None,
        };

        let mut url = tracker_url.clone();

        let mut queries = request.as_querystring();
        if let Some(url_query) = url.query() {
            queries.push_str(&format!("&{}", url_query));
        }
        url.set_query(Some(&queries));

        let bytes = http_tracker_fetch(http_tracker_get(&self.reqwest_client, url)).await?;
        if let Ok((error, _)) =
            bencode::from_bytes_with_rest::<tracker_comms_http::TrackerError>(&bytes)
        {
            return Err(HttpTrackerFailure(error.failure_reason.to_string()).into());
        };
        let response = bencode::from_bytes_with_rest::<tracker_comms_http::TrackerResponse>(&bytes)
            .map_err(|e| {
                tracing::trace!("error deserializing TrackerResponse: {e:#}");
                e.into_kind()
            })?
            .0;

        let peers: Vec<SocketAddr> = response.iter_peers().collect();
        self.statuses.update(tracker_url, |s| {
            s.state = TrackerStatusState::Working;
            s.message = response
                .warning_message
                .as_ref()
                .map(|m| String::from_utf8_lossy(m.as_ref()).into_owned());
            s.seeders = u32::try_from(response.complete).ok();
            s.leechers = u32::try_from(response.incomplete).ok();
            s.peers = u32::try_from(peers.len()).ok();
            s.min_interval = response.min_interval.map(Duration::from_secs);
        });
        for peer in peers {
            self.tx.send(peer).await?;
        }
        Ok(announce_interval(response.interval, response.min_interval))
    }

    /// qbt-rs: scrape (BEP 48) at most every SCRAPE_INTERVAL, for the "times downloaded" count.
    async fn maybe_scrape_http(&self, tracker_url: &Url) {
        let due = self
            .statuses
            .get(tracker_url)
            .and_then(|s| s.last_scrape)
            .is_none_or(|t| t.elapsed() >= SCRAPE_INTERVAL);
        let Some(scrape_url) = http_scrape_url(tracker_url).filter(|_| due) else {
            return;
        };
        self.statuses.update(tracker_url, |s| {
            s.last_scrape = Some(std::time::Instant::now())
        });
        let mut url = scrape_url;
        let mut query = format!(
            "info_hash={}",
            urlencoding::encode_binary(&self.info_hash.0)
        );
        if let Some(q) = url.query() {
            query.push('&');
            query.push_str(q);
        }
        url.set_query(Some(&query));
        let result: anyhow::Result<crate::ScrapeCounts> = async {
            let bytes = http_tracker_fetch(http_tracker_get(&self.reqwest_client, url)).await?;
            parse_http_scrape(&bytes, &self.info_hash)
        }
        .await;
        match result {
            Ok(c) => self.statuses.update(tracker_url, |s| {
                s.seeders = Some(c.seeders);
                s.leechers = Some(c.leechers);
                s.downloaded = Some(c.downloaded);
            }),
            Err(e) => debug!("scrape failed: {e:#}"),
        }
    }

    /// Announces to a UDP tracker, over IPv4 and IPv6 if it has both; one that works is enough.
    /// `addrs`: where it was last time, used if its name can't be resolved now.
    async fn announce_udp(
        &self,
        url: &Url,
        client: &UdpTrackerClient,
        addrs: &mut Option<UdpTrackerAddrs>,
        event: AnnounceEvent,
    ) -> anyhow::Result<Duration> {
        let host = url.host().context("missing host")?;
        let port = url.port().context("missing port")?;
        let resolved = match udp_tracker_to_socket_addrs(host, port).await {
            Ok(a) => a,
            Err(e) => addrs.ok_or(e)?,
        };
        *addrs = Some(resolved);
        match resolved {
            UdpTrackerAddrs::One(addr) => {
                self.tracker_one_request_udp(url, addr, client, event).await
            }
            UdpTrackerAddrs::Two(v4, v6) => {
                let (r4, r6) = tokio::join!(
                    self.tracker_one_request_udp(url, v4.into(), client, event),
                    self.tracker_one_request_udp(url, v6.into(), client, event)
                );
                if r4.is_err() && r6.is_ok() {
                    // Scrape where it works.
                    *addrs = Some(UdpTrackerAddrs::One(v6.into()));
                }
                r4.or(r6)
            }
        }
    }

    /// qbt-rs: UDP scrape (BEP 15) at most every SCRAPE_INTERVAL.
    async fn maybe_scrape_udp(&self, url: &Url, addr: SocketAddr, client: &UdpTrackerClient) {
        let due = self
            .statuses
            .get(url)
            .and_then(|s| s.last_scrape)
            .is_none_or(|t| t.elapsed() >= SCRAPE_INTERVAL);
        if !due {
            return;
        }
        self.statuses
            .update(url, |s| s.last_scrape = Some(std::time::Instant::now()));
        match client.scrape(addr, self.info_hash).await {
            Ok(c) => self.statuses.update(url, |s| {
                s.seeders = Some(c.seeders);
                s.leechers = Some(c.leechers);
                s.downloaded = Some(c.downloaded);
            }),
            Err(e) => debug!(?addr, "scrape failed: {e:#}"),
        }
    }

    async fn tracker_one_request_udp(
        &self,
        url: &Url,
        addr: SocketAddr,
        client: &UdpTrackerClient,
        event: AnnounceEvent,
    ) -> anyhow::Result<Duration> {
        use tracker_comms_udp::*;

        let stats = self.stats.get();
        let request = AnnounceFields {
            info_hash: self.info_hash,
            peer_id: self.peer_id,
            downloaded: stats.fetched_bytes,
            left: stats.get_left_to_download_bytes(),
            uploaded: stats.uploaded_bytes,
            event: event.udp(),
            key: self.key,
            port: self.announce_port,
        };

        match client.announce(addr, request).await {
            Ok(response) => {
                trace!(len = response.addrs.len(), "received announce response");
                self.statuses.update(url, |s| {
                    s.state = TrackerStatusState::Working;
                    s.message = None;
                    s.seeders = Some(response.seeders);
                    s.leechers = Some(response.leechers);
                    s.peers = u32::try_from(response.addrs.len()).ok();
                    s.min_interval = None;
                });
                for addr in response.addrs {
                    self.tx.send(addr).await.context("rx closed")?;
                }
                Ok(announce_interval(response.interval.into(), None))
            }
            Err(e) => {
                debug!(?addr, "error reading announce response: {e:#}");
                Err(e)
            }
        }
    }
}

#[cfg(test)]
mod http_timeout_tests {
    use super::*;

    #[test]
    fn tracker_requests_have_a_timeout() {
        let client = reqwest::Client::new();
        let request = http_tracker_get(&client, Url::parse("http://127.0.0.1:1/announce").unwrap())
            .build()
            .unwrap();
        assert_eq!(request.timeout(), Some(&HTTP_TRACKER_TIMEOUT));
    }
}

#[cfg(test)]
mod announce_interval_tests {
    use super::*;

    #[test]
    fn retry_delay_grows_like_libtorrent() {
        let secs: Vec<_> = [1, 2, 3, 4, 16, 17, 1000]
            .map(|n| retry_delay(n).as_secs())
            .to_vec();
        assert_eq!(secs, [17, 55, 117, 205, 3205, 3600, 3600]);
    }

    #[test]
    fn interval_wins_over_min_interval() {
        // Upstream issue #730: interval 1800, min interval 300 used to announce every 5 minutes.
        assert_eq!(
            announce_interval(1800, Some(300)),
            Duration::from_secs(1800)
        );
        assert_eq!(announce_interval(1800, None), Duration::from_secs(1800));
        // min interval is a lower bound.
        assert_eq!(announce_interval(600, Some(900)), Duration::from_secs(900));
    }

    #[test]
    fn interval_is_kept_in_bounds() {
        // A tracker answering 0 must not make us announce in a tight loop.
        assert_eq!(announce_interval(0, None), MIN_ANNOUNCE_INTERVAL);
        assert_eq!(announce_interval(5, Some(1)), MIN_ANNOUNCE_INTERVAL);
        assert_eq!(announce_interval(u64::MAX, None), MAX_ANNOUNCE_INTERVAL);
    }
}

#[cfg(test)]
mod announce_event_tests {
    use super::*;

    fn stats(state: TrackerCommsStatsState, have: u64) -> TrackerCommsStats {
        TrackerCommsStats {
            downloaded_bytes: have,
            total_bytes: 100,
            torrent_state: state,
            ..Default::default()
        }
    }

    #[test]
    fn started_once_then_completed_once_when_the_download_finishes() {
        use TrackerCommsStatsState::*;
        let mut e = AnnounceEvents::default();
        let ev = e.next(&stats(Live, 10));
        assert_eq!(ev, AnnounceEvent::Started);
        // Not answered: the retry is "started" again.
        assert_eq!(e.next(&stats(Live, 10)), AnnounceEvent::Started);
        e.sent(AnnounceEvent::Started);
        assert_eq!(e.next(&stats(Live, 50)), AnnounceEvent::None);
        assert!(!e.completed_due(&stats(Live, 99)));
        assert!(e.completed_due(&stats(Live, 100)));
        let ev = e.next(&stats(Live, 100));
        assert_eq!(ev, AnnounceEvent::Completed);
        e.sent(ev);
        // Seeding: regular announces have no event.
        assert_eq!(e.next(&stats(Live, 100)), AnnounceEvent::None);
        assert!(!e.completed_due(&stats(Live, 100)));
    }

    #[test]
    fn no_completed_for_a_torrent_that_was_complete_when_it_started() {
        use TrackerCommsStatsState::*;
        // Added as a seed.
        let mut e = AnnounceEvents::default();
        let ev = e.next(&stats(Live, 100));
        assert_eq!(ev, AnnounceEvent::Started);
        e.sent(ev);
        assert_eq!(e.next(&stats(Live, 100)), AnnounceEvent::None);
        assert!(e.complete_sent, "nothing left to wait for");

        // First announce while checking (part of the data checked so far), then the check ends
        // with everything there.
        let mut e = AnnounceEvents::default();
        let ev = e.next(&stats(Initializing, 30));
        assert_eq!(ev, AnnounceEvent::Started);
        e.sent(ev);
        e.observe(&stats(Initializing, 60));
        e.observe(&stats(Live, 100));
        assert!(!e.completed_due(&stats(Live, 100)));
        assert_eq!(e.next(&stats(Live, 100)), AnnounceEvent::None);
    }

    #[test]
    fn events_on_the_wire() {
        assert_eq!(AnnounceEvent::None.udp(), tracker_comms_udp::EVENT_NONE);
        assert_eq!(
            AnnounceEvent::Completed.udp(),
            tracker_comms_udp::EVENT_COMPLETED
        );
        assert!(AnnounceEvent::None.http().is_none());
        assert!(matches!(
            AnnounceEvent::Completed.http(),
            Some(tracker_comms_http::TrackerRequestEvent::Completed)
        ));
        let mut e = AnnounceEvents::default();
        assert_eq!(
            e.next(&stats(TrackerCommsStatsState::Paused, 10)),
            AnnounceEvent::Stopped
        );
    }
}

#[cfg(test)]
mod schedule_tests {
    use super::*;
    use std::collections::HashSet;

    fn url(name: &str) -> Url {
        Url::parse(&format!("http://{name}.example/announce")).unwrap()
    }

    fn tiers(tiers: &[&[&str]]) -> TrackerList {
        TrackerList::from_tiers(tiers.iter().map(|t| t.iter().map(|n| url(n))))
    }

    fn running() -> TrackerCommsStats {
        TrackerCommsStats {
            total_bytes: 100,
            torrent_state: TrackerCommsStatsState::Live,
            ..Default::default()
        }
    }

    impl Schedule {
        fn order(&self) -> String {
            let name = |t: &ScheduledTracker| t.tracker.url().host_str().unwrap()[..1].to_owned();
            self.trackers.iter().map(name).collect()
        }

        /// Starts what is due, like TrackerComms::announce_due.
        fn start(&mut self, now: Instant) -> Vec<Announced> {
            let actions = self.plan(now, AnnounceRules::default()).actions;
            let mut started = Vec::new();
            for (t, action) in self.trackers.iter_mut().zip(actions) {
                if action == Action::Announce {
                    t.updating = true;
                    t.forced = false;
                    started.push(Announced {
                        id: t.id,
                        tracker: t.tracker.clone(),
                        event: t.events.next(&running()),
                        udp_addrs: None,
                        result: Ok(Duration::from_secs(1800)),
                    });
                }
            }
            started
        }
    }

    fn name(a: &Announced) -> &str {
        &a.tracker.url().host_str().unwrap()[..1]
    }

    #[test]
    fn a_failed_tracker_is_replaced_and_the_one_that_works_stays() {
        let now = Instant::now();
        let mut s = Schedule::default();
        s.set_list(&tiers(&[&["a", "b", "c"], &["d"]]), now);
        let mut started = s.start(now);
        assert_eq!(started.iter().map(name).collect::<String>(), "ad");
        assert!(s.start(now).is_empty(), "waiting for the answers");
        started[0].result = Err(anyhow::anyhow!("down"));
        let retry = s.answered(&started[0], &running(), now);
        assert_eq!(retry, Some(now + retry_delay(1)));
        s.answered(&started[1], &running(), now);
        assert_eq!(s.order(), "bcad");

        // The next one in the tier takes over at once, and fails too; then the third works.
        for (expected, works, order) in [("b", false, "cabd"), ("c", true, "cabd")] {
            let mut started = s.start(now);
            assert_eq!(started.iter().map(name).collect::<String>(), expected);
            if !works {
                started[0].result = Err(anyhow::anyhow!("down"));
            }
            s.answered(&started[0], &running(), now);
            assert_eq!(s.order(), order);
        }
        // The failed ones are left alone from now on.
        let later = now + Duration::from_secs(1000);
        assert!(s.start(later).is_empty());
        let next = s.plan(later, AnnounceRules::default()).next;
        assert_eq!(next, Some(now + Duration::from_secs(1800)));
    }

    #[test]
    fn a_tracker_that_works_again_comes_first() {
        let now = Instant::now();
        let mut s = Schedule::default();
        s.set_list(&tiers(&[&["a", "b"]]), now);
        for _ in 0..2 {
            let mut started = s.start(now);
            started[0].result = Err(anyhow::anyhow!("down"));
            s.answered(&started[0], &running(), now);
        }
        assert_eq!(s.order(), "ab");
        // Both are tried again; the second one works.
        let later = now + Duration::from_secs(60);
        let mut started = s.start(later);
        assert_eq!(started.len(), 2);
        started[0].result = Err(anyhow::anyhow!("still down"));
        s.answered(&started[0], &running(), later);
        s.answered(&started[1], &running(), later);
        assert_eq!(s.order(), "ba");
    }

    #[test]
    fn changing_the_list_keeps_what_is_known() {
        let now = Instant::now();
        let mut s = Schedule::default();
        s.set_list(&tiers(&[&["a"], &["b"]]), now);
        let started = s.start(now);
        s.answered(&started[0], &running(), now);
        // b is asked while it is removed and added back: its old answer doesn't count.
        s.set_list(&tiers(&[&["a"]]), now);
        s.set_list(&tiers(&[&["c"], &["b"], &["a"]]), now);
        assert_eq!(s.answered(&started[1], &running(), now), None);
        let started = s.start(now);
        assert_eq!(started.iter().map(name).collect::<String>(), "cb");
        assert!(started.iter().all(|a| a.event == AnnounceEvent::Started));
        // Moved to the same tier: the first one is enough.
        for a in &started {
            s.answered(a, &running(), now);
        }
        s.set_list(&tiers(&[&["c", "a", "b"]]), now);
        let plan = s.plan(now, AnnounceRules::default());
        assert_eq!(plan.actions, [Action::Wait, Action::Idle, Action::Idle]);
    }

    #[test]
    fn reannounce_to_all_or_to_some() {
        let now = Instant::now();
        let mut s = Schedule::default();
        let list = tiers(&[&["a", "b"], &["c"]]);
        s.set_list(&list, now);
        for a in s.start(now) {
            s.answered(&a, &running(), now);
        }
        let changes = |all, some: &[&str]| Changes {
            seen: 0,
            list: list.clone(),
            reannounce_all: all,
            reannounce: some.iter().map(|n| url(n)).collect::<HashSet<_>>(),
        };
        s.apply(&changes(true, &[]), now);
        let started = s.start(now);
        assert_eq!(started.iter().map(name).collect::<String>(), "ac");
        for a in &started {
            s.answered(a, &running(), now);
        }
        s.apply(&changes(false, &["b"]), now);
        let started = s.start(now);
        assert_eq!(started.iter().map(name).collect::<String>(), "b");
        s.answered(&started[0], &running(), now);
        assert!(s.start(now).is_empty(), "once");

        // Asked for during an announce: not forgotten, another one follows.
        s.apply(&changes(true, &[]), now);
        let started = s.start(now);
        s.apply(&changes(true, &["b"]), now);
        s.apply(&changes(false, &["a"]), now);
        assert_eq!(s.start(now).iter().map(name).collect::<String>(), "b");
        for a in &started {
            s.answered(a, &running(), now);
        }
        let started = s.start(now);
        assert_eq!(started.iter().map(name).collect::<String>(), "ac");
        for a in &started {
            s.answered(a, &running(), now);
        }
        assert!(s.start(now).is_empty(), "once");
    }

    #[test]
    fn completed_goes_to_the_trackers_in_use_right_away() {
        let now = Instant::now();
        let mut s = Schedule::default();
        s.set_list(&tiers(&[&["a", "b"], &["c"]]), now);
        let started = s.start(now);
        s.answered(&started[0], &running(), now);
        assert!(!s.check_completed(&running(), now));
        let finished = TrackerCommsStats {
            downloaded_bytes: 100,
            ..running()
        };
        assert!(s.check_completed(&finished, now));
        assert_eq!(s.start(now).iter().map(name).collect::<String>(), "a");
        // c was being asked when it finished.
        assert_eq!(s.answered(&started[1], &finished, now), Some(now));
        assert_eq!(s.start(now).iter().map(name).collect::<String>(), "c");
    }
}
