// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29: tracker tiers (BEP 12).
//   - TrackerList: a torrent's trackers in order, each with its tier.
//   - plan(): which trackers announce now and when the next one is due. The rules are those of
//     libtorrent's torrent::announce_with_tracker() and update_tracker_timer() (src/torrent.cpp),
//     tracker_list::deprioritize_tracker() (src/tracker_list.cpp).
// Licensed under Apache-2.0 like the rest of rqbit.
//
// libtorrent (torrent.cpp has more authors, listed in that file):
//   Copyright (c) 2003-2022, Arvid Norberg
//   Copyright (c) 2015-2020, Steven Siloti
//   Copyright (c) 2016-2021, Alden Torres
//   Copyright (c) 2025, Vladimir Golovnev (glassez)
//   All rights reserved. BSD-3-Clause (see ref/libtorrent/LICENSE).

use std::collections::HashSet;
use std::time::Instant;

use url::Url;

/// One tracker of a torrent. The lower the tier, the earlier it is tried.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Tracker {
    pub url: Url,
    pub tier: u32,
}

impl Tracker {
    /// Whether we speak its protocol; others stay in the list but aren't announced to.
    pub fn is_supported(&self) -> bool {
        matches!(self.url.scheme(), "http" | "https" | "udp")
    }
}

/// A torrent's trackers, ordered by tier; every URL is there once.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TrackerList(Vec<Tracker>);

impl TrackerList {
    /// The groups of an "announce-list" (BEP 12): the first one is tier 0.
    pub fn from_tiers<T: IntoIterator<Item = Url>>(tiers: impl IntoIterator<Item = T>) -> Self {
        (0..)
            .zip(tiers)
            .flat_map(|(tier, urls)| urls.into_iter().map(move |url| Tracker { url, tier }))
            .collect()
    }

    /// URLs and their tiers in separate lists, like libtorrent's `add_torrent_params`. Without a
    /// tier (they are optional there too), a tracker gets one of its own after the others, like
    /// the trackers of a magnet link. Invalid URLs are skipped.
    pub fn from_strings<S: AsRef<str>>(
        urls: impl IntoIterator<Item = S>,
        tiers: Option<&[u32]>,
    ) -> Self {
        let tiers = tiers.unwrap_or_default();
        let mut own = tiers.iter().max().map_or(0, |t| t.saturating_add(1));
        urls.into_iter()
            .enumerate()
            .filter_map(|(i, url)| {
                let url = Url::parse(url.as_ref()).ok()?;
                let tier = tiers.get(i).copied().unwrap_or_else(|| {
                    let tier = own;
                    own = own.saturating_add(1);
                    tier
                });
                Some(Tracker { url, tier })
            })
            .collect()
    }

    pub fn iter(&self) -> std::slice::Iter<'_, Tracker> {
        self.0.iter()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn urls(&self) -> impl Iterator<Item = &Url> {
        self.0.iter().map(|t| &t.url)
    }

    /// The first tier after all that are used.
    pub fn next_tier(&self) -> u32 {
        self.0.last().map_or(0, |t| t.tier.saturating_add(1))
    }

    /// Adds these trackers as tiers of their own after the ones that are here (as qBittorrent
    /// does with the trackers it adds to new torrents).
    pub fn append(&mut self, other: impl IntoIterator<Item = Tracker>) {
        let base = self.next_tier();
        self.extend(other.into_iter().map(|t| Tracker {
            tier: t.tier.saturating_add(base),
            ..t
        }));
    }

    /// The URLs of each tier, for an "announce-list"; unused tiers are left out.
    pub fn tiers(&self) -> Vec<Vec<&Url>> {
        self.0
            .chunk_by(|a, b| a.tier == b.tier)
            .map(|tier| tier.iter().map(|t| &t.url).collect())
            .collect()
    }
}

/// A URL that is in the list already is skipped (libtorrent's `tracker_list::add_tracker`).
impl Extend<Tracker> for TrackerList {
    fn extend<T: IntoIterator<Item = Tracker>>(&mut self, iter: T) {
        let mut seen: HashSet<Url> = self.urls().cloned().collect();
        self.0
            .extend(iter.into_iter().filter(|t| seen.insert(t.url.clone())));
        self.0.sort_by_key(|t| t.tier);
    }
}

impl IntoIterator for TrackerList {
    type Item = Tracker;
    type IntoIter = std::vec::IntoIter<Tracker>;

    fn into_iter(self) -> Self::IntoIter {
        self.0.into_iter()
    }
}

impl FromIterator<Tracker> for TrackerList {
    fn from_iter<T: IntoIterator<Item = Tracker>>(iter: T) -> Self {
        let mut list = Self::default();
        list.extend(iter);
        list
    }
}

/// Which trackers a torrent announces to. The defaults are qBittorrent's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AnnounceRules {
    /// Every tracker of a tier instead of the first one that works.
    pub all_trackers: bool,
    /// Every tier instead of the first one with a tracker that works.
    pub all_tiers: bool,
}

impl AnnounceRules {
    /// One tracker at a time, the next one when it fails: what BEP 27 asks of private torrents.
    pub const ONE_AT_A_TIME: Self = Self {
        all_trackers: false,
        all_tiers: false,
    };
}

impl Default for AnnounceRules {
    fn default() -> Self {
        Self {
            all_trackers: false,
            all_tiers: true,
        }
    }
}

/// What [`plan`] has to know about a tracker.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Candidate {
    pub tier: u32,
    /// The last announce failed.
    pub failed: bool,
    /// An announce is under way.
    pub updating: bool,
    /// Asked for by the user: announces whatever the other trackers do.
    pub forced: bool,
    /// When the next announce is due.
    pub due: Instant,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    Announce,
    /// For the next announce to be due, or for the answer to the one under way.
    Wait,
    /// Not used, because others are.
    Idle,
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Plan {
    /// One for each candidate.
    pub actions: Vec<Action>,
    /// When to plan again, unless something else happens first.
    pub next: Option<Instant>,
}

/// The candidates have to be ordered by tier, the failed ones last in theirs.
pub(crate) fn plan(
    candidates: impl IntoIterator<Item = Candidate>,
    now: Instant,
    rules: AnnounceRules,
) -> Plan {
    let mut plan = Plan::default();
    // The tier of the last tracker that isn't known to fail.
    let mut tier = None;
    // There is an announce in that tier, or (without such a tracker yet) in any.
    let mut announced = false;
    let mut done = false;
    let one = !rules.all_trackers && !rules.all_tiers;
    for c in candidates {
        let served = announced
            && tier.is_some_and(|t| {
                if rules.all_tiers {
                    !rules.all_trackers && c.tier <= t
                } else {
                    c.tier > t
                }
            });
        if done || served {
            plan.actions.push(match c {
                Candidate { updating: true, .. } => Action::Wait,
                Candidate { forced: true, .. } => Action::Announce,
                _ => Action::Idle,
            });
            continue;
        }
        if !c.failed {
            tier = Some(c.tier);
            announced = false;
        }
        if !c.updating && (c.forced || c.due <= now) {
            plan.actions.push(Action::Announce);
            announced = true;
        } else {
            plan.actions.push(Action::Wait);
            if !c.updating {
                plan.next = Some(plan.next.map_or(c.due, |n| n.min(c.due)));
            }
            announced |= !c.failed;
        }
        done = one && !c.failed;
    }
    plan
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn url(name: &str) -> Url {
        Url::parse(&format!("http://{name}.example/announce")).unwrap()
    }

    fn tracker(name: &str, tier: u32) -> Tracker {
        Tracker {
            url: url(name),
            tier,
        }
    }

    fn names(list: &TrackerList) -> Vec<(String, u32)> {
        list.iter()
            .map(|t| {
                let host = t.url.host_str().unwrap();
                (host.trim_end_matches(".example").to_owned(), t.tier)
            })
            .collect()
    }

    fn is(list: &TrackerList, expected: &[(&str, u32)]) {
        let expected: Vec<_> = expected.iter().map(|(n, t)| (n.to_string(), *t)).collect();
        assert_eq!(names(list), expected);
    }

    #[test]
    fn lists_are_ordered_by_tier_without_duplicates() {
        let mut list = TrackerList::from_tiers([vec![url("b"), url("a")], vec![], vec![url("c")]]);
        is(&list, &[("b", 0), ("a", 0), ("c", 2)]);
        assert_eq!(
            list.tiers(),
            vec![vec![&url("b"), &url("a")], vec![&url("c")]]
        );
        // Added to its tier after the ones there; a known URL keeps its tier.
        list.extend([tracker("d", 0), tracker("c", 0), tracker("e", 1)]);
        is(&list, &[("b", 0), ("a", 0), ("d", 0), ("e", 1), ("c", 2)]);
        list.append([tracker("f", 0), tracker("g", 1), tracker("a", 0)]);
        assert_eq!(names(&list)[5..], [("f".into(), 3), ("g".into(), 4)]);
        assert_eq!(list.next_tier(), 5);
        assert_eq!(TrackerList::default().next_tier(), 0);
    }

    #[test]
    fn missing_tiers_become_tiers_of_their_own() {
        let list =
            |tiers| TrackerList::from_strings(["a", "b", "c"].map(url).map(String::from), tiers);
        is(&list(None), &[("a", 0), ("b", 1), ("c", 2)]);
        is(&list(Some(&[1, 0, 0])), &[("b", 0), ("c", 0), ("a", 1)]);
        is(&list(Some(&[4])), &[("a", 4), ("b", 5), ("c", 6)]);
        // The highest tier there is doesn't overflow.
        let max = u32::MAX;
        is(&list(Some(&[max])), &[("a", max), ("b", max), ("c", max)]);
        // The tiers still belong to the right URLs.
        let list = TrackerList::from_strings(["", url("a").as_str()], Some(&[0, 7]));
        is(&list, &[("a", 7)]);
    }

    const DEFAULT: AnnounceRules = AnnounceRules {
        all_trackers: false,
        all_tiers: true,
    };
    const ONE: AnnounceRules = AnnounceRules::ONE_AT_A_TIME;
    const ALL: AnnounceRules = AnnounceRules {
        all_trackers: true,
        all_tiers: true,
    };
    const WHOLE_TIER: AnnounceRules = AnnounceRules {
        all_trackers: true,
        all_tiers: false,
    };

    /// Trackers as text, tiers separated by a space. `n`: new (due now), `w`: works, next
    /// announce in 100 s; `u`: updating; `f`: failed, due now; `x`: failed, due in 10 s;
    /// `F`: works, forced. The result: `!` announce, `.` wait, `-` idle; and the seconds until the
    /// next one.
    fn check(rules: AnnounceRules, trackers: &str, expected: &str, next: Option<u64>) {
        let now = Instant::now();
        let mut tier = 0;
        let mut candidates = Vec::new();
        for c in trackers.chars() {
            if c == ' ' {
                tier += 1;
                continue;
            }
            let wait = match c {
                'w' | 'F' => 100,
                'x' => 10,
                _ => 0,
            };
            candidates.push(Candidate {
                tier,
                failed: matches!(c, 'f' | 'x'),
                updating: c == 'u',
                forced: c == 'F',
                due: now + Duration::from_secs(wait),
            });
        }
        let p = plan(candidates, now, rules);
        let mut actions = p.actions.iter();
        let result: String = trackers
            .chars()
            .map(|c| match c {
                ' ' => ' ',
                _ => match actions.next().unwrap() {
                    Action::Announce => '!',
                    Action::Wait => '.',
                    Action::Idle => '-',
                },
            })
            .collect();
        assert_eq!(result, expected, "{rules:?} {trackers:?}");
        assert_eq!(
            p.next.map(|n| (n - now).as_secs()),
            next,
            "{rules:?} {trackers:?}"
        );
    }

    #[test]
    fn default_rules_use_one_tracker_of_every_tier() {
        check(DEFAULT, "nn n nnn", "!- ! !--", None);
        // While it is asked or works, the others in its tier wait.
        check(DEFAULT, "un wn", ".- .-", Some(100));
        // One failed: the next one takes over, and the failed one isn't tried any more.
        check(DEFAULT, "nf n", "!- !", None);
        check(DEFAULT, "wf w", ".- .", Some(100));
        // All of a tier failed: each is tried again when its wait is over.
        check(DEFAULT, "xx w", ".. .", Some(10));
        check(DEFAULT, "fx w", "!. .", Some(10));
        check(DEFAULT, "ff n", "!! !", None);
        check(DEFAULT, "w ff n", ". !! !", Some(100));
        check(DEFAULT, "", "", None);
    }

    #[test]
    fn one_at_a_time_uses_the_first_tracker_that_works() {
        check(ONE, "nn n", "!- -", None);
        check(ONE, "un n", ".- -", None);
        check(ONE, "wn n", ".- -", Some(100));
        // The next tier only when the whole tier fails, which is still tried again.
        check(ONE, "xx n n", ".. ! -", Some(10));
        check(ONE, "ff w n", "!! . -", Some(100));
        check(ONE, "xx xx", ".. ..", Some(10));
    }

    #[test]
    fn whole_tiers_and_everything() {
        check(WHOLE_TIER, "nn nn", "!! --", None);
        check(WHOLE_TIER, "wx n", ".. -", Some(10));
        check(WHOLE_TIER, "xx nn n", ".. !! -", Some(10));
        check(ALL, "nw xf", "!. .!", Some(10));
    }

    #[test]
    fn a_forced_announce_ignores_the_others() {
        check(DEFAULT, "wF w", ".! .", Some(100));
        check(DEFAULT, "Fw w", "!- .", Some(100));
        check(ONE, "wn F", ".- !", Some(100));
    }
}
