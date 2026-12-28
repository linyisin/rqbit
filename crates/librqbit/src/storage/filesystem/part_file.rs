// Added by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29: the part file, where the
// parts of files the user doesn't want that share a piece with wanted files are kept, so those
// files are never created (like qBittorrent). Licensed under Apache-2.0 like the rest of rqbit.
//
// Same layout as libtorrent's part_file (src/part_file.cpp), so the file means the same thing
// to both: a header of the number of pieces and the piece size (big-endian u32), then the slot
// of every piece (big-endian i32, -1 = not stored), rounded up to 1 KiB; then the slots, one
// piece size each, holding a piece's bytes at their offset in the piece.
//
// libtorrent:
//   Copyright (c) 2014-2022, Arvid Norberg
//   Copyright (c) 2016-2018, 2020-2021, Alden Torres
//   Copyright (c) 2016-2017, Steven Siloti
//   Copyright (c) 2018, d-komarov
//   All rights reserved. BSD-3-Clause (see ref/libtorrent/LICENSE).

use std::{collections::HashMap, fs::File, path::PathBuf};

use anyhow::Context;
use parking_lot::Mutex;

use super::opened_file::OurFileExt;

/// The part file of a torrent: `.<info hash>.parts` (libtorrent's name), in the torrent's
/// output folder.
pub(crate) fn part_file_name(info_hash: &librqbit_core::Id20) -> String {
    format!(".{}.parts", info_hash.as_string())
}

/// A read asked for a piece the part file doesn't have. Not an I/O error: the piece just
/// isn't there (the initial check must not give up on the rest of the file because of it).
#[derive(Debug, thiserror::Error)]
#[error("piece {0} is not in the part file")]
pub(crate) struct NotInPartFile(pub u32);

#[derive(Default)]
struct State {
    file: Option<File>,
    /// piece -> slot.
    slots: HashMap<u32, u32>,
    allocated: u32,
}

pub(crate) struct PartFile {
    path: PathBuf,
    num_pieces: u32,
    piece_len: u32,
    header_len: u64,
    state: Mutex<State>,
}

fn header_len(num_pieces: u32) -> u64 {
    // libtorrent: round_up((2 + num_pieces) * 4) to a multiple of 1024.
    ((2 + u64::from(num_pieces)) * 4 + 1023) & !1023
}

impl PartFile {
    /// Opens the part file at `path` if there is one for this many pieces of this size;
    /// otherwise starts empty (and overwrites it on the first write, like libtorrent).
    pub fn open(path: PathBuf, num_pieces: u32, piece_len: u32) -> Self {
        let header_len = header_len(num_pieces);
        let mut state = State::default();
        if let Ok(file) = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&path)
            && let Ok(header_len) = usize::try_from(header_len)
        {
            let mut header = vec![0u8; header_len];
            if file.pread_exact(0, &mut header).is_ok() {
                let word =
                    |i: usize| u32::from_be_bytes(header[i * 4..i * 4 + 4].try_into().unwrap());
                if word(0) == num_pieces && word(1) == piece_len {
                    for piece in 0..num_pieces {
                        let slot = word(2 + piece as usize) as i32;
                        if slot >= 0 && (slot as u32) < num_pieces {
                            state.slots.insert(piece, slot as u32);
                            state.allocated = state.allocated.max(slot as u32 + 1);
                        }
                    }
                    state.file = Some(file);
                }
            }
        }
        Self {
            path,
            num_pieces,
            piece_len,
            header_len,
            state: Mutex::new(state),
        }
    }

    fn slot_offset(&self, slot: u32) -> u64 {
        self.header_len + u64::from(slot) * u64::from(self.piece_len)
    }

    fn check(&self, piece: u32, offset: u32, len: usize) -> anyhow::Result<()> {
        if piece >= self.num_pieces || u64::from(offset) + len as u64 > u64::from(self.piece_len) {
            anyhow::bail!(
                "bug: part file access out of range (piece {piece}, offset {offset}, {len} bytes)"
            );
        }
        Ok(())
    }

    /// Writes `buf` at `offset` in `piece`.
    pub fn write(&self, piece: u32, offset: u32, buf: &[u8]) -> anyhow::Result<()> {
        self.check(piece, offset, buf.len())?;
        let mut g = self.state.lock();
        if g.file.is_none() {
            if let Some(parent) = self.path.parent() {
                std::fs::create_dir_all(parent)
                    .with_context(|| format!("error creating {parent:?}"))?;
            }
            let file = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .read(true)
                .write(true)
                .open(&self.path)
                .with_context(|| format!("error creating {:?}", self.path))?;
            let mut header = vec![0u8; usize::try_from(self.header_len)?];
            header[0..4].copy_from_slice(&self.num_pieces.to_be_bytes());
            header[4..8].copy_from_slice(&self.piece_len.to_be_bytes());
            for p in 0..self.num_pieces as usize {
                header[8 + p * 4..12 + p * 4].copy_from_slice(&(-1i32).to_be_bytes());
            }
            file.pwrite_all(0, &header)?;
            g.slots.clear();
            g.allocated = 0;
            g.file = Some(file);
        }
        let slot = match g.slots.get(&piece) {
            Some(slot) => *slot,
            None => {
                let slot = g.allocated;
                // The slot entry goes to disk first: if the data never makes it, the piece
                // fails its hash check and is downloaded again.
                let file = g.file.as_ref().context("bug: no part file")?;
                file.pwrite_all(8 + u64::from(piece) * 4, &(slot as i32).to_be_bytes())?;
                g.allocated += 1;
                g.slots.insert(piece, slot);
                slot
            }
        };
        let file = g.file.as_ref().context("bug: no part file")?;
        file.pwrite_all(self.slot_offset(slot) + u64::from(offset), buf)
    }

    /// Reads `buf.len()` bytes at `offset` in `piece`; [`NotInPartFile`] if it isn't stored.
    pub fn read(&self, piece: u32, offset: u32, buf: &mut [u8]) -> anyhow::Result<()> {
        self.check(piece, offset, buf.len())?;
        let g = self.state.lock();
        let (Some(file), Some(slot)) = (g.file.as_ref(), g.slots.get(&piece)) else {
            return Err(NotInPartFile(piece).into());
        };
        file.pread_exact(self.slot_offset(*slot) + u64::from(offset), buf)
            .with_context(|| format!("error reading piece {piece} from {:?}", self.path))
    }

    /// Whether anything is stored.
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.state.lock().slots.is_empty()
    }

    /// Deletes the part file (when no file uses it any more).
    pub fn remove(&self) -> anyhow::Result<()> {
        let mut g = self.state.lock();
        *g = State::default();
        match std::fs::remove_file(&self.path) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                Err(e).with_context(|| format!("error removing {:?}", self.path))
            }
            _ => Ok(()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_part_file_round_trip_and_reopen() {
        let dir = tempfile::TempDir::with_prefix("rqbit_part_file").unwrap();
        let path = dir.path().join("sub").join(".x.parts");
        let part = PartFile::open(path.clone(), 10, 1024);
        assert!(part.is_empty());
        let mut buf = [0u8; 4];
        let missing = part.read(3, 0, &mut buf).unwrap_err();
        assert!(missing.downcast_ref::<NotInPartFile>().is_some());
        assert!(!path.exists(), "nothing written, nothing created");

        part.write(7, 1000, b"tail").unwrap();
        part.write(2, 0, b"head").unwrap();
        part.write(7, 0, b"7777").unwrap();
        assert!(
            part.write(7, 1022, b"xyz").is_err(),
            "past the end of the piece"
        );
        assert!(part.write(10, 0, b"x").is_err(), "no such piece");

        // Slots in the order pieces arrived, after a 1 KiB header (libtorrent's layout).
        let raw = std::fs::read(&path).unwrap();
        assert_eq!(&raw[0..8], &[0, 0, 0, 10, 0, 0, 4, 0]);
        assert_eq!(&raw[8 + 7 * 4..8 + 8 * 4], &0i32.to_be_bytes());
        assert_eq!(&raw[8 + 2 * 4..8 + 3 * 4], &1i32.to_be_bytes());
        assert_eq!(&raw[8..12], &(-1i32).to_be_bytes());
        assert_eq!(&raw[1024 + 1000..1024 + 1004], b"tail");
        assert_eq!(&raw[1024 + 1024..1024 + 1028], b"head");

        let again = PartFile::open(path.clone(), 10, 1024);
        again.read(7, 1000, &mut buf).unwrap();
        assert_eq!(&buf, b"tail");
        again.read(2, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"head");
        again.write(5, 0, b"five").unwrap();
        again.read(5, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"five");
        again.read(7, 0, &mut buf).unwrap();
        assert_eq!(&buf, b"7777", "a new piece doesn't overwrite the old slots");

        // Another torrent's part file (other piece size) is not used.
        let other = PartFile::open(path.clone(), 10, 2048);
        assert!(other.read(7, 0, &mut buf).is_err());

        again.remove().unwrap();
        assert!(!path.exists());
        assert!(again.is_empty());
    }
}
