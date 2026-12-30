// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-17:
//   - read the output folder through its lock (it can change with Session::move_storage).
//   - 2026-12-25: files can be named differently on disk (FileNaming: ".!qB" extension,
//     ".unwanted" folder): init() finds them under any of those names, set_file_naming()
//     renames them, remove_file() removes them where they are. preallocate() reserves the
//     disk space (after libtorrent's file_handle, see below).
//   - 2026-12-29: files are created when something is first written to them, not at init.
//     set_file_wanted(): a file the user doesn't want is never created; what pieces shared
//     with wanted files hold of it goes to the torrent's part file (part_file.rs), and is
//     copied into the file if it is wanted later. Like libtorrent's mmap_storage
//     (use_partfile(), set_file_priority()).
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{
    fs::OpenOptions,
    io::IoSlice,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::Context;
use parking_lot::RwLock;
use tracing::warn;

use crate::{
    storage::{
        FileNaming, StorageFactoryExt, UNWANTED_FOLDER_NAME, filesystem::opened_file::OurFileExt,
    },
    torrent_state::{ManagedTorrentShared, TorrentMetadata},
};

use crate::storage::{StorageFactory, TorrentStorage};

use super::opened_file::OpenedFile;
use super::part_file::{PartFile, part_file_name};

#[derive(Default, Clone, Copy)]
pub struct FilesystemStorageFactory {}

impl StorageFactory for FilesystemStorageFactory {
    type Storage = FilesystemStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<FilesystemStorage> {
        Ok(FilesystemStorage {
            output_folder: shared.options.output_folder.read().clone(),
            opened_files: Default::default(),
            file_paths: Default::default(),
            parts: None,
        })
    }

    fn clone_box(&self) -> crate::storage::BoxStorageFactory {
        self.boxed()
    }
}

pub struct FilesystemStorage {
    pub(crate) output_folder: PathBuf,
    pub(crate) opened_files: Vec<OpenedFile>,
    /// qbt-rs: each file's path in the torrent, relative to the output folder. Where it is on
    /// disk can differ (see FileNaming); OpenedFile knows that.
    pub(crate) file_paths: Vec<PathBuf>,
    /// qbt-rs: the part file, and which files use it. None until init().
    parts: Option<Arc<Parts>>,
}

/// qbt-rs: the part file (with the lock that keeps it so), or the file itself.
enum Route<'a> {
    Part(
        &'a Parts,
        #[allow(dead_code)] parking_lot::RwLockReadGuard<'a, Vec<bool>>,
    ),
    File(#[allow(dead_code)] Option<parking_lot::RwLockReadGuard<'a, Vec<bool>>>),
}

/// qbt-rs: the torrent's part file and the files whose data goes there.
struct Parts {
    file: PartFile,
    piece_len: u64,
    /// Each file's offset in the torrent, and length.
    files: Vec<(u64, u64)>,
    /// Per file: reads and writes go to the part file (it's unwanted and not on disk).
    /// Every read and write holds this for reading, so that set_file_wanted() can move a
    /// file's data out of the part file without a write landing in the wrong place.
    use_part: RwLock<Vec<bool>>,
}

impl Parts {
    /// Calls `op` for each piece that bytes `offset..offset + len` of `file_id` fall in,
    /// with the piece, the offset in it and the range of those bytes.
    fn for_each_piece(
        &self,
        file_id: usize,
        offset: u64,
        len: usize,
        mut op: impl FnMut(u32, u32, std::ops::Range<usize>) -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        let (file_offset, file_len) = *self.files.get(file_id).context("no such file")?;
        if offset + len as u64 > file_len {
            anyhow::bail!("bug: past the end of the file");
        }
        let mut done = 0usize;
        while done < len {
            let pos = file_offset + offset + done as u64;
            let in_piece = pos % self.piece_len;
            let n = usize::try_from(self.piece_len - in_piece)?.min(len - done);
            op(
                (pos / self.piece_len).try_into()?,
                in_piece.try_into()?,
                done..done + n,
            )?;
            done += n;
        }
        Ok(())
    }

    fn read(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.for_each_piece(file_id, offset, buf.len(), |piece, at, range| {
            self.file.read(piece, at, &mut buf[range])
        })
    }

    fn write(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        self.for_each_piece(file_id, offset, buf.len(), |piece, at, range| {
            self.file.write(piece, at, &buf[range])
        })
    }

    /// Copies what the part file has of `file_id` into `to` (libtorrent's
    /// part_file::export_file()).
    fn export(&self, file_id: usize, to: &std::fs::File) -> anyhow::Result<()> {
        let (file_offset, file_len) = *self.files.get(file_id).context("no such file")?;
        let mut buf = Vec::new();
        let mut offset = 0u64;
        while offset < file_len {
            let in_piece = (file_offset + offset) % self.piece_len;
            let n = usize::try_from((self.piece_len - in_piece).min(file_len - offset))?;
            buf.resize(n, 0);
            match self.read(file_id, offset, &mut buf) {
                Ok(()) => to.pwrite_all(offset, &buf)?,
                Err(e)
                    if e.downcast_ref::<super::part_file::NotInPartFile>()
                        .is_some() => {}
                Err(e) => return Err(e),
            }
            offset += n as u64;
        }
        Ok(())
    }
}

impl FilesystemStorage {
    #[allow(dead_code)]
    pub(crate) fn take_fs(&self) -> anyhow::Result<Self> {
        Ok(Self {
            opened_files: self
                .opened_files
                .iter()
                .map(|f| f.take_clone())
                .collect::<anyhow::Result<Vec<_>>>()?,
            output_folder: self.output_folder.clone(),
            file_paths: self.file_paths.clone(),
            parts: self.parts.clone(),
        })
    }

    /// qbt-rs: where reads and writes of `file_id` go. Hold it for the whole read or write.
    fn route(&self, file_id: usize) -> Route<'_> {
        match self.parts.as_deref() {
            None => Route::File(None),
            Some(parts) => {
                let g = parts.use_part.read();
                if g.get(file_id).copied().unwrap_or(false) {
                    Route::Part(parts, g)
                } else {
                    Route::File(Some(g))
                }
            }
        }
    }

    fn opened(&self, file_id: usize) -> anyhow::Result<&OpenedFile> {
        self.opened_files.get(file_id).context("no such file")
    }
}

impl TorrentStorage for FilesystemStorage {
    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        let _route = match self.route(file_id) {
            Route::Part(parts, _) => return parts.read(file_id, offset, buf),
            route => route,
        };
        self.opened(file_id)?.lock_read()?.pread_exact(offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let _route = match self.route(file_id) {
            Route::Part(parts, _) => return parts.write(file_id, offset, buf),
            route => route,
        };
        let of = self.opened(file_id)?;
        of.ensure_created()?;
        let _one_writer = of.one_writer();
        #[cfg(windows)]
        return of.try_mark_sparse()?.pwrite_all(offset, buf);
        #[cfg(not(windows))]
        return of.lock_read()?.pwrite_all(offset, buf);
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: &[IoSlice<'_>],
    ) -> anyhow::Result<usize> {
        let _route = match self.route(file_id) {
            Route::Part(parts, _) => {
                let mut written = 0;
                for buf in bufs {
                    parts.write(file_id, offset + written as u64, buf)?;
                    written += buf.len();
                }
                return Ok(written);
            }
            route => route,
        };
        let of = self.opened(file_id)?;
        of.ensure_created()?;
        let _one_writer = of.one_writer();
        #[cfg(windows)]
        return of.try_mark_sparse()?.pwrite_all_vectored(offset, bufs);
        #[cfg(not(windows))]
        return of.lock_read()?.pwrite_all_vectored(offset, bufs);
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        // qbt-rs: where the file is now; it may have the ".!qB" extension or be in ".unwanted".
        // A file that was never created (pending) isn't there to remove.
        if let Some(path) = self.opened_files.get(file_id).and_then(|f| f.path()) {
            return match std::fs::remove_file(path) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
                r => Ok(r?),
            };
        }
        for naming in FileNaming::ALL {
            let path = self.output_folder.join(naming.apply(filename));
            if std::fs::symlink_metadata(&path).is_ok() {
                return Ok(std::fs::remove_file(path)?);
            }
        }
        Ok(std::fs::remove_file(self.output_folder.join(filename))?)
    }

    fn set_file_naming(&self, file_id: usize, naming: FileNaming) -> anyhow::Result<()> {
        let (Some(file), Some(relative)) =
            (self.opened_files.get(file_id), self.file_paths.get(file_id))
        else {
            anyhow::bail!("no such file")
        };
        let target = self.output_folder.join(naming.apply(relative));
        if let Some(old) = file.rename_to(target)? {
            // Moved out of a ".unwanted" folder: remove the folder if that left it empty
            // (qBittorrent's TorrentImpl::handleFileRenamed()).
            if let Some(parent) = old.parent()
                && parent.file_name() == Some(std::ffi::OsStr::new(UNWANTED_FOLDER_NAME))
            {
                let _ = std::fs::remove_dir(parent);
            }
        }
        Ok(())
    }

    fn will_read(&self, file_id: usize, offset: u64, len: u64) {
        if let Route::Part(..) = self.route(file_id) {
            return;
        }
        if let Ok(of) = self.opened(file_id)
            && let Ok(file) = of.lock_read()
        {
            file.will_read(offset, len);
        }
    }

    fn set_file_wanted(&self, file_id: usize, wanted: bool) -> anyhow::Result<()> {
        let Some(parts) = self.parts.as_deref() else {
            return Ok(());
        };
        let file = self.opened(file_id)?;
        let Some(path) = file.path() else {
            // Padding.
            return Ok(());
        };
        let (_, len) = *parts.files.get(file_id).context("no such file")?;
        let mut use_part = parts.use_part.write();
        let Some(uses) = use_part.get(file_id).copied() else {
            anyhow::bail!("no such file")
        };
        match (wanted, uses) {
            (false, false) if len > 0 => {
                if file.is_pending() {
                    use_part[file_id] = true;
                } else if file.lock_read()?.metadata()?.len() == 0 {
                    // Created empty (by an earlier version, which created every file): nothing
                    // to keep. A file that has data stays and is used as it is (libtorrent
                    // does the same).
                    file.make_pending();
                    match std::fs::remove_file(&path) {
                        Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                            warn!(?path, "error removing empty unwanted file: {e:#}")
                        }
                        _ => {}
                    }
                    use_part[file_id] = true;
                }
            }
            (true, true) => {
                file.ensure_created()?;
                parts.export(file_id, &*file.lock_read()?)?;
                use_part[file_id] = false;
                if !use_part.iter().any(|u| *u) {
                    parts.file.remove()?;
                }
            }
            _ => {}
        }
        Ok(())
    }

    fn preallocate(&self, file_id: usize, len: u64) -> anyhow::Result<()> {
        let _route = match self.route(file_id) {
            Route::Part(..) => return Ok(()),
            route => route,
        };
        let f = self.opened(file_id)?;
        f.ensure_created()?;
        #[cfg(windows)]
        f.skip_marking_sparse();
        let file = f.lock_read()?;
        file.set_len(len)?;
        reserve_space(&file, len)
    }

    fn ensure_file_length(&self, file_id: usize, len: u64) -> anyhow::Result<()> {
        // A file whose data is in the part file isn't created.
        let _route = match self.route(file_id) {
            Route::Part(..) => return Ok(()),
            route => route,
        };
        let f = self.opened(file_id)?;
        f.ensure_created()?;
        #[cfg(windows)]
        f.try_mark_sparse()?;
        Ok(f.lock_read()?.set_len(len)?)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(Self {
            opened_files: self
                .opened_files
                .iter()
                .map(|f| f.take_clone())
                .collect::<anyhow::Result<Vec<_>>>()?,
            output_folder: self.output_folder.clone(),
            file_paths: self.file_paths.clone(),
            parts: self.parts.clone(),
        }))
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        let path = self.output_folder.join(path);
        if !path.is_dir() {
            anyhow::bail!("cannot remove dir: {path:?} is not a directory")
        }
        if std::fs::read_dir(&path)?.count() == 0 {
            std::fs::remove_dir(&path).with_context(|| format!("error removing {path:?}"))
        } else {
            warn!("did not remove {path:?} as it was not empty");
            Ok(())
        }
    }

    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        let mut files = Vec::<OpenedFile>::new();
        // qbt-rs: a file may be on disk under any of its FileNaming names (from an earlier
        // run, maybe with other settings); use the one that's there. A new file starts with
        // the ".!qB" extension if the session says so; the check that follows renames files
        // to what they should be called.
        let disk_options = shared
            .session
            .upgrade()
            .map(|s| s.disk_options())
            .unwrap_or_default();
        self.file_paths = metadata
            .file_infos
            .iter()
            .map(|f| f.relative_filename.clone())
            .collect();
        for file_details in metadata.file_infos.iter() {
            let relative_path = &file_details.relative_filename;
            let full_path = FileNaming::ALL
                .iter()
                .map(|n| self.output_folder.join(n.apply(relative_path)))
                .find(|p| std::fs::symlink_metadata(p).is_ok())
                .unwrap_or_else(|| {
                    self.output_folder.join(
                        disk_options
                            .naming(file_details.len, 0, true)
                            .apply(relative_path),
                    )
                });

            if file_details.attrs.padding {
                files.push(OpenedFile::new_dummy());
                continue;
            };
            // qbt-rs: a file that isn't there is created when something is written to it
            // (never, if the user doesn't want it; see set_file_wanted()).
            if std::fs::symlink_metadata(&full_path).is_err() {
                files.push(OpenedFile::new_pending(full_path));
                continue;
            }
            let f = if shared.options.allow_overwrite {
                OpenOptions::new()
                    .create(true)
                    .truncate(false)
                    .read(true)
                    .write(true)
                    .open(&full_path)
                    .with_context(|| format!("error opening {full_path:?} in read/write mode"))?
            } else {
                // create_new does not seem to work with read(true), so calling this twice.
                OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .open(&full_path)
                    .with_context(|| {
                        format!(
                            "error creating a new file (because allow_overwrite = false) {:?}",
                            full_path
                        )
                    })?;
                OpenOptions::new().read(true).write(true).open(&full_path)?
            };
            files.push(OpenedFile::new(full_path.clone(), f));
        }

        self.opened_files = files;

        // qbt-rs: no file uses the part file until set_file_wanted() says so.
        let lengths = metadata.lengths();
        self.parts = Some(Arc::new(Parts {
            file: PartFile::open(
                self.output_folder.join(part_file_name(&shared.info_hash)),
                lengths.total_pieces(),
                lengths.default_piece_length(),
            ),
            piece_len: lengths.default_piece_length().into(),
            files: metadata
                .file_infos
                .iter()
                .map(|f| (f.offset_in_torrent, f.len))
                .collect(),
            use_part: RwLock::new(vec![false; metadata.file_infos.len()]),
        }));
        Ok(())
    }
}

/// qbt-rs: reserve the disk space for the first `len` bytes of `file` (its length is already
/// `len`). Follows libtorrent's file_handle (src/file.cpp, storage_mode_allocate):
/// posix_fallocate() where there is one, and filesystems that can't do it are left sparse.
/// On Windows not marking the file sparse is all it takes (SetEndOfFile allocates); other
/// systems only get the length.
///
/// libtorrent: Copyright (c) 2004-2005, 2007-2022, Arvid Norberg, and others; BSD-3-Clause, full
/// text in LICENSE-libtorrent at the repository root.
fn reserve_space(file: &std::fs::File, len: u64) -> anyhow::Result<()> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        use nix::libc;
        use std::os::fd::AsRawFd;
        let Ok(len) = libc::off_t::try_from(len) else {
            return Ok(());
        };
        if len == 0 {
            return Ok(());
        }
        // SAFETY: the fd is open for as long as `file` is borrowed.
        let ret = unsafe { libc::posix_fallocate(file.as_raw_fd(), 0, len) };
        if ret != 0 && ret != libc::EINVAL && ret != libc::EOPNOTSUPP {
            return Err(std::io::Error::from_raw_os_error(ret))
                .context("error reserving disk space");
        }
    }
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    let _ = (file, len);
    Ok(())
}
