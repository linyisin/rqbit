// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29: SerializedTorrent can be
// compared (json.rs doesn't write what is stored already).
// 2026-12-29: the trackers keep their order and tiers, and a restored torrent gets the saved ones
// (before: those of its .torrent file, without the ones that were added to it).
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

pub mod json;
#[cfg(feature = "postgres")]
pub mod postgres;

use std::path::PathBuf;

use anyhow::Context;
use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::BoxStream;
use librqbit_core::Id20;
use librqbit_core::magnet::Magnet;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
    AddTorrent, AddTorrentOptions, bitv_factory::BitVFactory, session::TorrentId,
    torrent_state::ManagedTorrentHandle,
};
use tracker_comms::TrackerList;

#[derive(Serialize, Deserialize, Clone, PartialEq)]
pub struct SerializedTorrent {
    #[serde(
        serialize_with = "serialize_info_hash",
        deserialize_with = "deserialize_info_hash"
    )]
    info_hash: Id20,
    #[serde(skip)]
    torrent_bytes: Bytes,
    trackers: Vec<String>,
    /// qbt-rs: the tier of each of `trackers`. Missing in data of older versions, where the
    /// trackers have no meaningful order either.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tracker_tiers: Option<Vec<u32>>,
    output_folder: PathBuf,
    only_files: Option<Vec<usize>>,
    is_paused: bool,
}

impl SerializedTorrent {
    pub fn info_hash(&self) -> &Id20 {
        &self.info_hash
    }

    pub fn into_add_torrent(self) -> anyhow::Result<(AddTorrent<'static>, AddTorrentOptions)> {
        let tracker_list = match &self.tracker_tiers {
            Some(tiers) => Some(TrackerList::from_strings(&self.trackers, Some(tiers))),
            None => trackers_of_old_magnet(&self.torrent_bytes),
        };
        let add_torrent = if !self.torrent_bytes.is_empty() {
            AddTorrent::TorrentFileBytes(self.torrent_bytes)
        } else {
            let magnet = Magnet::from_id20(self.info_hash, self.trackers, self.only_files.clone())
                .to_string();
            AddTorrent::from_url(magnet)
        };

        let opts = AddTorrentOptions {
            paused: self.is_paused,
            output_folder: Some(
                self.output_folder
                    .to_str()
                    .context("broken path")?
                    .to_owned(),
            ),
            only_files: self.only_files,
            overwrite: true,
            tracker_list,
            ..Default::default()
        };

        Ok((add_torrent, opts))
    }
}

/// qbt-rs: older versions put all the trackers of a magnet link into one tier of the .torrent file
/// they made of it, and announced to all of them. That needs a tier for each now, which is also
/// what a magnet link means. `None` if the file wasn't made that way.
fn trackers_of_old_magnet(torrent_bytes: &[u8]) -> Option<TrackerList> {
    use bencode::BencodeValue;
    let BencodeValue::Dict(torrent) =
        bencode::dyn_from_bytes::<buffers::ByteBuf<'_>>(torrent_bytes).ok()?
    else {
        return None;
    };
    // Nothing of what a .torrent file usually has besides these.
    let made_by_us = torrent.keys().all(|k| {
        matches!(
            k.0,
            b"announce" | b"announce-list" | b"info" | b"piece layers"
        )
    });
    let list = crate::session::trackers_of_torrent(&crate::torrent_from_bytes(torrent_bytes).ok()?);
    (made_by_us && list.next_tier() == 1)
        .then(|| TrackerList::from_tiers(list.into_iter().map(|t| Some(t.url))))
}

// TODO: make this info_hash first, ID-second.
#[async_trait]
pub trait SessionPersistenceStore: core::fmt::Debug + Send + Sync + BitVFactory {
    async fn next_id(&self) -> anyhow::Result<TorrentId>;
    async fn store(&self, id: TorrentId, torrent: &ManagedTorrentHandle) -> anyhow::Result<()>;
    async fn delete(&self, id: TorrentId) -> anyhow::Result<()>;
    async fn get(&self, id: TorrentId) -> anyhow::Result<SerializedTorrent>;
    async fn update_metadata(
        &self,
        id: TorrentId,
        torrent: &ManagedTorrentHandle,
    ) -> anyhow::Result<()>;
    async fn stream_all(
        &self,
    ) -> anyhow::Result<BoxStream<'_, anyhow::Result<(TorrentId, SerializedTorrent)>>>;
}

fn serialize_info_hash<S>(id: &Id20, serializer: S) -> Result<S::Ok, S::Error>
where
    S: Serializer,
{
    id.as_string().serialize(serializer)
}

fn deserialize_info_hash<'de, D>(deserializer: D) -> Result<Id20, D::Error>
where
    D: Deserializer<'de>,
{
    Id20::deserialize(deserializer)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn saved(json: &str) -> SerializedTorrent {
        serde_json::from_str(json).unwrap()
    }

    fn tiers(torrent: SerializedTorrent) -> Option<Vec<(String, u32)>> {
        let (_, opts) = torrent.into_add_torrent().unwrap();
        let list = opts.tracker_list?;
        Some(list.iter().map(|t| (t.url.to_string(), t.tier)).collect())
    }

    const REST: &str = r#""info_hash":"08ada5a7a6183aae1e09d831df6748d566095a10",
        "output_folder":"/tmp","only_files":null,"is_paused":true"#;

    #[test]
    fn tiers_are_restored_and_older_data_is_read() {
        let list = r#""trackers":["udp://a.example:1/x","udp://b.example:1/x"]"#;
        let new = saved(&format!(r#"{{{list},"tracker_tiers":[0,2],{REST}}}"#));
        let expected = |tier| {
            Some(vec![
                ("udp://a.example:1/x".to_owned(), 0),
                ("udp://b.example:1/x".to_owned(), tier),
            ])
        };
        assert_eq!(tiers(new), expected(2));
        // Without tiers: what the .torrent file says.
        let old = saved(&format!(r#"{{{list},{REST}}}"#));
        assert!(old.tracker_tiers.is_none());
        assert_eq!(tiers(old), None);

        // Unless we made that file of a magnet link.
        let torrent = |extra: &str| {
            let list = "13:announce-listll19:udp://a.example:1/x19:udp://b.example:1/xee";
            let info = "4:infod6:lengthi1e4:name1:a12:piece lengthi16384e6:pieces20:";
            let hash = "aaaaaaaaaaaaaaaaaaaa";
            Bytes::from(format!("d8:announce0:{list}{extra}{info}{hash}ee"))
        };
        let mut old = saved(&format!(r#"{{{list},{REST}}}"#));
        old.torrent_bytes = torrent("");
        assert_eq!(tiers(old.clone()), expected(1));
        old.torrent_bytes = torrent("7:comment2:hi");
        assert_eq!(tiers(old), None);
    }
}
