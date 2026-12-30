// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-25: OpenedFile::path() and
// rename_to() (files are renamed on disk for the ".!qB" extension and the ".unwanted" folder);
// skip_marking_sparse() on Windows for preallocated files.
// 2026-12-29: a file can be pending (new_pending(), ensure_created()): it isn't created until
// something is written to it, so files the user didn't select are never created. A write that
// was cut short (disk full) is completed or reported, instead of failing the piece's hash check.
// 2026-12-29: OurFileExt::will_read(), OpenedFile::one_writer().
// 2026-12-31: pwrite_all_vectored() takes any number of buffers.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{
    fs::File,
    io::IoSlice,
    ops::{Deref, DerefMut},
    path::PathBuf,
};

use anyhow::Context;
use parking_lot::{Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::Error;

pub trait OurFileExt {
    fn pwrite_all_vectored(&self, offset: u64, bufs: &[IoSlice<'_>]) -> anyhow::Result<usize>;
    fn pread_exact(&self, offset: u64, buf: &mut [u8]) -> anyhow::Result<()>;
    fn pwrite_all(&self, offset: u64, buf: &[u8]) -> anyhow::Result<()>;
    /// qbt-rs: asks the system to load a part of the file into its cache, without waiting.
    fn will_read(&self, offset: u64, len: u64);
}

impl OurFileExt for File {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn will_read(&self, offset: u64, len: u64) {
        use nix::libc;
        use std::os::fd::AsRawFd;
        if let (Ok(offset), Ok(len)) = (offset.try_into(), len.try_into()) {
            // SAFETY: only takes numbers, and the file is open.
            unsafe {
                libc::posix_fadvise(self.as_raw_fd(), offset, len, libc::POSIX_FADV_WILLNEED)
            };
        }
    }

    #[cfg(target_os = "macos")]
    fn will_read(&self, offset: u64, len: u64) {
        use nix::libc;
        use std::os::fd::AsRawFd;
        if let (Ok(ra_offset), Ok(ra_count)) = (offset.try_into(), len.try_into()) {
            let advice = libc::radvisory {
                ra_offset,
                ra_count,
            };
            // SAFETY: the file is open, and the struct lives until the call returns.
            unsafe { libc::fcntl(self.as_raw_fd(), libc::F_RDADVISE, &advice) };
        }
    }

    // Windows has no such call for ordinary reads; its cache manager reads ahead by itself.
    #[cfg(not(any(target_os = "linux", target_os = "android", target_os = "macos")))]
    fn will_read(&self, _offset: u64, _len: u64) {}

    #[cfg(unix)]
    fn pwrite_all_vectored(&self, offset: u64, bufs: &[IoSlice<'_>]) -> anyhow::Result<usize> {
        // The system takes no more at once (IOV_MAX).
        const MAX_BUFS: usize = 1024;
        let mut total = 0;
        for bufs in bufs.chunks(MAX_BUFS) {
            let offset = offset + total as u64;
            // off_t is 32 bits on 32-bit Android (and on 32-bit Linux built without
            // _FILE_OFFSET_BITS=64), so pwritev cannot address anything past 2 GiB there.
            // pwrite_all goes through pwrite64 and takes the u64 as is, so past that point
            // write the buffers one after the other instead.
            let written = match nix::libc::off_t::try_from(offset) {
                Ok(off) => {
                    nix::sys::uio::pwritev(self, bufs, off).context("error calling pwritev")?
                }
                Err(_) => 0,
            };
            // qbt-rs: pwritev may write only a part, e.g. when the disk gets full. Write the
            // rest, which also reports why it was cut short.
            total += pwrite_all_unvectored(self, offset, bufs, written)?;
        }
        Ok(total)
    }

    #[cfg(not(unix))]
    fn pwrite_all_vectored(&self, offset: u64, bufs: &[IoSlice<'_>]) -> anyhow::Result<usize> {
        if let [buf] = bufs {
            self.pwrite_all(offset, buf)?;
            return Ok(buf.len());
        }
        // concatenate the buffers in memory so that we issue one write call
        let mut all = Vec::with_capacity(bufs.iter().map(|b| b.len()).sum());
        for buf in bufs {
            all.extend_from_slice(buf);
        }
        self.pwrite_all(offset, &all)?;
        Ok(all.len())
    }

    #[cfg(unix)]
    fn pread_exact(&self, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        use std::os::unix::fs::FileExt;

        Ok(self.read_exact_at(buf, offset)?)
    }

    #[cfg(windows)]
    fn pread_exact(&self, mut offset: u64, mut buf: &mut [u8]) -> anyhow::Result<()> {
        use std::os::windows::fs::FileExt;
        while !buf.is_empty() {
            let n = self.seek_read(buf, offset)?;
            if n == 0 {
                return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "eof").into());
            }
            offset += n as u64;
            buf = &mut buf[n..];
        }
        Ok(())
    }

    #[cfg(not(any(windows, unix)))]
    fn pread_exact(&self, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        anyhow::bail!("pread_exact not implemented for your platform")
    }

    #[cfg(unix)]
    fn pwrite_all(&self, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        use std::os::unix::fs::FileExt;
        Ok(self.write_all_at(buf, offset)?)
    }

    #[cfg(windows)]
    fn pwrite_all(&self, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        use std::os::windows::fs::FileExt;

        let mut remaining = buf.len();
        let mut buf = buf;
        let mut offset = offset;
        while remaining > 0 {
            let written = self.seek_write(&buf[..remaining], offset)?;
            remaining -= written;
            offset += written as u64;
            buf = &buf[written..];
        }
        Ok(())
    }

    #[cfg(not(any(windows, unix)))]
    fn pwrite_all(&self, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        anyhow::bail!("pwrite_all not implemented for your platform")
    }
}

/// What pwrite_all_vectored() falls back to when the offset does not fit the platform's
/// pwritev, or if that wrote only the first `written` bytes: plain positional writes. Returns the
/// length of all buffers.
#[cfg(unix)]
fn pwrite_all_unvectored(
    file: &File,
    offset: u64,
    bufs: &[IoSlice<'_>],
    written: usize,
) -> anyhow::Result<usize> {
    let mut start = 0;
    for buf in bufs {
        let done = written.saturating_sub(start).min(buf.len());
        if done < buf.len() {
            file.pwrite_all(offset + (start + done) as u64, &buf[done..])?;
        }
        start += buf.len();
    }
    Ok(start)
}

#[derive(Default, Debug)]
struct OpenedFileLocked {
    path: PathBuf,
    fd: Option<File>,
    /// qbt-rs: not created yet; `path` is where it will be.
    pending: bool,
    #[cfg(windows)]
    tried_marking_sparse: bool,
}

impl Deref for OpenedFileLocked {
    type Target = Option<File>;

    fn deref(&self) -> &Self::Target {
        &self.fd
    }
}

impl DerefMut for OpenedFileLocked {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.fd
    }
}

#[derive(Debug)]
pub(crate) struct OpenedFile {
    file: RwLock<OpenedFileLocked>,
    writing: Mutex<()>,
}

impl OpenedFile {
    pub fn new(path: PathBuf, f: File) -> Self {
        Self {
            file: RwLock::new(OpenedFileLocked {
                path,
                fd: Some(f),
                pending: false,
                #[cfg(windows)]
                tried_marking_sparse: false,
            }),
            writing: Mutex::new(()),
        }
    }

    /// qbt-rs: a file that isn't on disk yet; ensure_created() creates it at `path`.
    pub fn new_pending(path: PathBuf) -> Self {
        Self {
            file: RwLock::new(OpenedFileLocked {
                path,
                fd: None,
                pending: true,
                #[cfg(windows)]
                tried_marking_sparse: false,
            }),
            writing: Mutex::new(()),
        }
    }

    /// qbt-rs: whether the file is not created yet.
    pub fn is_pending(&self) -> bool {
        self.file.read().pending
    }

    /// qbt-rs: create a pending file (and its folder). Does nothing for other files.
    pub fn ensure_created(&self) -> anyhow::Result<()> {
        if !self.file.read().pending {
            return Ok(());
        }
        let mut g = self.file.write();
        if !g.pending {
            return Ok(());
        }
        if let Some(parent) = g.path.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("error creating {parent:?}"))?;
        }
        let f = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&g.path)
            .with_context(|| format!("error creating {:?}", g.path))?;
        g.fd = Some(f);
        g.pending = false;
        Ok(())
    }

    /// qbt-rs: close the file and make it pending again (it was removed from disk).
    pub fn make_pending(&self) {
        let mut g = self.file.write();
        if g.fd.take().is_some() {
            g.pending = true;
        }
    }

    pub fn new_dummy() -> Self {
        Self {
            file: RwLock::new(Default::default()),
            writing: Mutex::new(()),
        }
    }

    /// qbt-rs: to be held while writing. The system lets only one thread write to a file at a time
    /// anyway, but on Linux the others wait for that by spinning (inode lock): with 3 peers, that
    /// took half of the CPU time of a download.
    pub fn one_writer(&self) -> MutexGuard<'_, ()> {
        self.writing.lock()
    }

    /// qbt-rs: where the file is on disk (or will be, if it's pending); None for a dummy
    /// (padding file, or one whose file was handed over with take_clone()).
    pub fn path(&self) -> Option<PathBuf> {
        let g = self.file.read();
        (g.fd.is_some() || g.pending).then(|| g.path.clone())
    }

    /// qbt-rs: move the file to `target` (creating its folder) and keep using it there.
    /// Returns where it was, or None if it already is there or is a dummy. Refuses to
    /// overwrite a file that is already at `target`.
    ///
    /// The file stays open: renaming an open file works on Unix, and on Windows because
    /// std opens files with FILE_SHARE_DELETE. Reads and writes wait for the rename.
    pub fn rename_to(&self, target: PathBuf) -> anyhow::Result<Option<PathBuf>> {
        let mut g = self.file.write();
        if g.pending && g.path != target {
            // Not on disk: only where it will be created changes.
            return Ok(Some(std::mem::replace(&mut g.path, target)));
        }
        if g.fd.is_none() || g.path == target {
            return Ok(None);
        }
        if std::fs::symlink_metadata(&target).is_ok() {
            anyhow::bail!("{target:?} already exists");
        }
        if let Some(parent) = target.parent() {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("error creating {parent:?}"))?;
        }
        std::fs::rename(&g.path, &target)
            .with_context(|| format!("error renaming {:?} to {target:?}", g.path))?;
        Ok(Some(std::mem::replace(&mut g.path, target)))
    }

    /// qbt-rs: never mark this file sparse (it's preallocated; libtorrent opens such files
    /// without the sparse flag too).
    #[cfg(windows)]
    pub fn skip_marking_sparse(&self) {
        self.file.write().tried_marking_sparse = true;
    }

    pub fn take_clone(&self) -> anyhow::Result<Self> {
        let f = std::mem::take(&mut *self.file.write());
        Ok(Self {
            file: RwLock::new(f),
            writing: Mutex::new(()),
        })
    }

    pub fn lock_read(&self) -> crate::Result<impl Deref<Target = File>> {
        RwLockReadGuard::try_map(self.file.read(), |f| f.as_ref())
            .ok()
            .ok_or(Error::FsFileIsNone)
    }

    #[allow(dead_code)]
    pub fn lock_write(&self) -> crate::Result<impl DerefMut<Target = File>> {
        RwLockWriteGuard::try_map(self.file.write(), |f| f.as_mut())
            .ok()
            .ok_or(Error::FsFileIsNone)
    }

    #[cfg(windows)]
    pub fn try_mark_sparse(&self) -> crate::Result<impl Deref<Target = File>> {
        {
            let g = self.file.read();
            if g.tried_marking_sparse {
                return RwLockReadGuard::try_map(g, |f| f.fd.as_ref())
                    .ok()
                    .ok_or(Error::FsFileIsNone);
            }
        }
        let mut g = self.file.write();
        if !g.tried_marking_sparse {
            g.tried_marking_sparse = true;
            let f = g.fd.as_ref().ok_or(Error::FsFileIsNone)?;
            let marked = super::sparse::mark_file_sparse(f);
            tracing::debug!(path=?g.path, marked, "marking sparse");
        }
        let g = parking_lot::RwLockWriteGuard::downgrade(g);
        Ok(RwLockReadGuard::try_map(g, |f| f.fd.as_ref()).ok().unwrap())
    }
}

#[cfg(test)]
mod tests {
    use std::io::{IoSlice, Read};

    use librqbit_core::constants::CHUNK_SIZE;
    use tempfile::TempDir;

    use crate::storage::filesystem::opened_file::OurFileExt;

    // Writes every split of a random buffer at `offset` with `write`, and checks the file
    // holds exactly those bytes there.
    fn check_pwrite_all_vectored(
        name: &str,
        offset: u64,
        write: impl Fn(&std::fs::File, u64, &[IoSlice<'_>]) -> anyhow::Result<usize>,
    ) {
        use std::io::Seek;

        let td = TempDir::with_prefix(name).unwrap();
        let mut tmp_buf = [0u8; CHUNK_SIZE as usize];
        for bufsize in [10000usize, CHUNK_SIZE as usize] {
            let mut buf = vec![0u8; bufsize];
            rand::fill(&mut buf[..]);
            for parts in [1, 2, 7, bufsize] {
                let path = td.path().join(format!("file_{bufsize}_{parts}"));
                let file = std::fs::OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&path)
                    .unwrap();
                let mut bufs = vec![IoSlice::new(&[])];
                bufs.extend(buf.chunks(bufsize.div_ceil(parts)).map(IoSlice::new));
                assert_eq!(write(&file, offset, &bufs).unwrap(), bufsize, "{path:?}");

                let mut file = std::fs::File::open(&path).unwrap();
                assert_eq!(
                    file.metadata().unwrap().len(),
                    offset + bufsize as u64,
                    "{path:?}"
                );
                file.seek(std::io::SeekFrom::Start(offset)).unwrap();
                file.read_exact(&mut tmp_buf[..bufsize]).unwrap();
                assert_eq!(&tmp_buf[..bufsize], buf);
            }
        }
    }

    #[test]
    fn test_pwrite_all_vectored() {
        check_pwrite_all_vectored("test_pwrite_all_vectored", 0, |f, offset, bufs| {
            f.pwrite_all_vectored(offset, bufs)
        });
    }

    // 2 GiB is where a 32-bit off_t runs out. On a 64-bit host this still goes through
    // pwritev, so it cannot reproduce the 32-bit failure; on a 32-bit target the same
    // test takes the fallback.
    //
    // Unix only, and not because the code under test is: writing at this offset leaves a
    // 2 GiB hole, which is free where files are sparse by default and is not on NTFS,
    // where Windows zero-fills it -- six files of it, more than a CI runner has room or
    // time for. Windows takes the seek_write path below, whose offset is a u64 with no
    // such boundary, so there is nothing there for this test to find.
    #[cfg(unix)]
    #[test]
    fn test_pwrite_all_vectored_past_2gib() {
        check_pwrite_all_vectored(
            "test_pwrite_all_vectored_past_2gib",
            1u64 << 31,
            |f, offset, bufs| f.pwrite_all_vectored(offset, bufs),
        );
    }

    // The fallback itself, at an offset a 32-bit off_t cannot hold: the path a 32-bit
    // Android device takes for every write past 2 GiB into a file.
    #[cfg(unix)]
    #[test]
    fn test_pwrite_all_unvectored_past_2gib() {
        check_pwrite_all_vectored(
            "test_pwrite_all_unvectored_past_2gib",
            (1u64 << 31) + 12345,
            |f, offset, bufs| super::pwrite_all_unvectored(f, offset, bufs, 0),
        );
    }

    #[cfg(unix)]
    #[test]
    fn test_the_rest_of_a_partial_write() {
        check_pwrite_all_vectored("test_partial_write", 0, |f, offset, bufs| {
            // A part that ends within a buffer (if it can).
            let written = 3001;
            let mut left = written;
            let mut at = offset;
            for buf in bufs {
                let now = left.min(buf.len());
                f.pwrite_all(at, &buf[..now])?;
                left -= now;
                at += now as u64;
            }
            super::pwrite_all_unvectored(f, offset, bufs, written)
        });
    }
}
