// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-17:
//   - file_download_order(): configurable per-file download priorities.
//   - 2026-12-29: files_in_range(), used wherever a part of the torrent is mapped to its files.
//   - 2026-12-29: resolve_name_collisions().
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{collections::HashSet, path::PathBuf};

use librqbit_core::torrent_metainfo::FileDetailsAttrs;

#[derive(Debug, Clone)]
pub struct FileInfo {
    pub relative_filename: PathBuf,
    pub offset_in_torrent: u64,
    pub piece_range: std::ops::Range<u32>,
    pub attrs: FileDetailsAttrs,
    pub len: u64,
}

/// qbt-rs: a part of a torrent that is in one file.
#[derive(Debug, Clone, Copy)]
pub(crate) struct FilePart<'a> {
    pub file_idx: usize,
    pub file: &'a FileInfo,
    /// Offset inside the file.
    pub offset: u64,
    pub len: u64,
}

/// qbt-rs: the files that bytes `offset..offset + len` of the torrent are in, in order.
/// Empty files are never among them. Every block read or written goes through here, so the
/// first file is found with a binary search (torrents can have 100k files).
pub(crate) fn files_in_range(
    file_infos: &[FileInfo],
    offset: u64,
    len: u64,
) -> impl Iterator<Item = FilePart<'_>> {
    let end = offset + len;
    let first = file_infos.partition_point(|f| f.offset_in_torrent + f.len <= offset);
    file_infos[first..]
        .iter()
        .zip(first..)
        .take_while(move |(f, _)| f.offset_in_torrent < end)
        .map(move |(file, file_idx)| {
            let start = offset.max(file.offset_in_torrent);
            let stop = end.min(file.offset_in_torrent + file.len);
            FilePart {
                file_idx,
                file,
                offset: start - file.offset_in_torrent,
                len: stop - start,
            }
        })
        .filter(|part| part.len > 0)
}

/// qbt-rs: give every file a name of its own, for systems where "A" and "a" are the same file
/// (Windows, macOS). The later one becomes "name.1.ext", as in libtorrent
/// (resolve_duplicate_filenames). Without this both would be written to one file on disk.
#[cfg_attr(not(any(windows, target_os = "macos")), allow(dead_code))]
pub(crate) fn resolve_name_collisions(file_infos: &mut [FileInfo]) {
    // By components: Windows takes both "/" and "\\".
    let key = |p: &std::path::Path| {
        p.iter()
            .map(|c| c.to_string_lossy().to_lowercase())
            .collect::<Vec<_>>()
            .join("/")
    };
    // Folders first: a file can't have the name of a folder either.
    let mut taken: HashSet<String> = file_infos
        .iter()
        .filter(|f| !f.attrs.padding)
        .flat_map(|f| f.relative_filename.ancestors().skip(1))
        .map(key)
        .collect();
    for file in file_infos.iter_mut().filter(|f| !f.attrs.padding) {
        if taken.insert(key(&file.relative_filename)) {
            continue;
        }
        let stem = file.relative_filename.file_stem().unwrap_or_default();
        let extension = file.relative_filename.extension();
        let renamed = (1u32..).find_map(|n| {
            let mut name = stem.to_owned();
            name.push(format!(".{n}"));
            if let Some(extension) = extension {
                name.push(".");
                name.push(extension);
            }
            let path = file.relative_filename.with_file_name(name);
            taken.insert(key(&path)).then_some(path)
        });
        if let Some(path) = renamed {
            file.relative_filename = path;
        }
    }
}

/// qbt-rs: the order in which files are downloaded.
///
/// Files with a higher priority come first; files with the same priority keep the previous
/// order (sorted by filename, because many torrents have a random file order). `priorities`
/// is indexed by file index; missing entries count as priority 1 ("normal"). With no
/// priorities at all this is exactly the old behaviour.
pub(crate) fn file_download_order(
    file_infos: &[FileInfo],
    priorities: Option<&[u8]>,
) -> Vec<usize> {
    let mut order = (0..file_infos.len()).collect::<Vec<usize>>();
    order.sort_by(|a, b| {
        let priority = |id: &usize| priorities.and_then(|p| p.get(*id)).copied().unwrap_or(1);
        priority(b).cmp(&priority(a)).then_with(|| {
            file_infos[*a]
                .relative_filename
                .cmp(&file_infos[*b].relative_filename)
        })
    });
    order
}

// Iterate file pieces in the following order: first, last, everything else from start to end.
fn iter_piece_priorities(range: std::ops::Range<usize>) -> impl Iterator<Item = usize> {
    // First and last of each file first, then the rest of pieces in that file.
    let r = range;
    use std::iter::once;

    let first = once(r.start);
    let last = once(r.start + r.len().overflowing_sub(1).0); // it's ok if it repeats, doesn't matter
    let mid = r.clone().skip(1).take(r.len().overflowing_sub(2).0);

    // The take(r.len()) is to not yield start/end pieces in case of 0 and 1 lengths.
    first.chain(last).chain(mid).take(r.len())
}

impl FileInfo {
    pub fn piece_range_usize(&self) -> std::ops::Range<usize> {
        self.piece_range.start as usize..self.piece_range.end as usize
    }

    pub fn iter_piece_priorities(&self) -> impl Iterator<Item = usize> {
        iter_piece_priorities(self.piece_range_usize())
    }
}

#[cfg(test)]
mod tests {
    use super::iter_piece_priorities;

    #[test]
    fn test_iter_piece_priorities() {
        let it = |r: std::ops::Range<usize>| -> Vec<usize> { iter_piece_priorities(r).collect() };
        assert_eq!(it(0..0), Vec::<usize>::new());

        assert_eq!(it(0..1), vec![0]);
        assert_eq!(it(0..2), vec![0, 1]);
        assert_eq!(it(0..3), vec![0, 2, 1]);
        assert_eq!(it(0..4), vec![0, 3, 1, 2]);
    }

    // qbt-rs: tests for file_download_order().
    fn infos(names: &[&str]) -> Vec<super::FileInfo> {
        names
            .iter()
            .zip(0u32..)
            .map(|(n, i)| super::FileInfo {
                relative_filename: (*n).into(),
                offset_in_torrent: u64::from(i),
                piece_range: i..i + 1,
                attrs: Default::default(),
                len: 1,
            })
            .collect()
    }

    #[test]
    fn test_resolve_name_collisions() {
        let mut files = infos(&[
            "d/Read.txt",
            "d/read.TXT",
            "d/read.1.txt",
            "D",
            "e/read.txt",
            "Ä",
            "ä",
        ]);
        super::resolve_name_collisions(&mut files);
        let names: Vec<String> = files
            .iter()
            .map(|f| f.relative_filename.to_string_lossy().replace('\\', "/"))
            .collect();
        assert_eq!(
            names,
            [
                "d/Read.txt",
                "d/read.1.TXT",
                "d/read.1.1.txt",
                "D.1",
                "e/read.txt",
                "Ä",
                "ä.1"
            ]
        );
    }

    #[test]
    fn test_files_in_range() {
        // a: 0..10, empty: 10..10, pad: 10..16, b: 16..56, c: 56..66
        let mut offset = 0;
        let files: Vec<super::FileInfo> =
            [("a", 10u64), ("e", 0), ("pad", 6), ("b", 40), ("c", 10)]
                .into_iter()
                .map(|(name, len)| {
                    let f = super::FileInfo {
                        relative_filename: name.into(),
                        offset_in_torrent: offset,
                        piece_range: 0..1,
                        attrs: Default::default(),
                        len,
                    };
                    offset += len;
                    f
                })
                .collect();
        let parts = |offset, len| -> Vec<(usize, u64, u64)> {
            super::files_in_range(&files, offset, len)
                .map(|p| (p.file_idx, p.offset, p.len))
                .collect()
        };
        // The empty file is skipped and doesn't hide the files after it.
        assert_eq!(parts(0, 32), vec![(0, 0, 10), (2, 0, 6), (3, 0, 16)]);
        // Starting exactly where a file starts.
        assert_eq!(parts(10, 1), vec![(2, 0, 1)]);
        assert_eq!(parts(16, 16), vec![(3, 0, 16)]);
        assert_eq!(parts(48, 100), vec![(3, 32, 8), (4, 0, 10)]);
        assert_eq!(parts(66, 10), vec![]);
        assert_eq!(parts(5, 0), vec![]);
    }

    #[test]
    fn test_file_download_order_defaults_to_filename_order() {
        let files = infos(&["c", "a", "b"]);
        assert_eq!(super::file_download_order(&files, None), vec![1, 2, 0]);
    }

    #[test]
    fn test_file_download_order_follows_priorities() {
        let files = infos(&["c", "a", "b", "d"]);
        // c=1, a=7, b=6, d=7 -> a, d (7, by name) then b (6) then c (1).
        assert_eq!(
            super::file_download_order(&files, Some(&[1, 7, 6, 7])),
            vec![1, 3, 2, 0]
        );
        // Missing entries count as 1.
        assert_eq!(
            super::file_download_order(&files, Some(&[0, 6])),
            vec![1, 2, 3, 0]
        );
    }
}
