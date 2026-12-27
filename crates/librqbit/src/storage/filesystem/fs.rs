// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-11-17:
//   - read the output folder through its lock (it can change with Session::move_storage).
//   - 2026-12-25: files can be named differently on disk (FileNaming: ".!qB" extension,
//     ".unwanted" folder): init() finds them under any of those names, set_file_naming()
//     renames them, remove_file() removes them where they are. preallocate() reserves the
//     disk space (after libtorrent's file_handle, see below).
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

use std::{
    fs::OpenOptions,
    io::IoSlice,
    path::{Path, PathBuf},
};

use anyhow::Context;
use tracing::warn;

use crate::{
    storage::{
        FileNaming, StorageFactoryExt, UNWANTED_FOLDER_NAME, filesystem::opened_file::OurFileExt,
    },
    torrent_state::{ManagedTorrentShared, TorrentMetadata},
};

use crate::storage::{StorageFactory, TorrentStorage};

use super::opened_file::OpenedFile;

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
        })
    }
}

impl TorrentStorage for FilesystemStorage {
    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        self.opened_files
            .get(file_id)
            .context("no such file")?
            .lock_read()?
            .pread_exact(offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        let of = self.opened_files.get(file_id).context("no such file")?;
        #[cfg(windows)]
        return of.try_mark_sparse()?.pwrite_all(offset, buf);
        #[cfg(not(windows))]
        return of.lock_read()?.pwrite_all(offset, buf);
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: [IoSlice<'_>; 2],
    ) -> anyhow::Result<usize> {
        let of = self.opened_files.get(file_id).context("no such file")?;
        #[cfg(windows)]
        return of.try_mark_sparse()?.pwrite_all_vectored(offset, bufs);
        #[cfg(not(windows))]
        return of.lock_read()?.pwrite_all_vectored(offset, bufs);
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        // qbt-rs: where the file is now; it may have the ".!qB" extension or be in ".unwanted".
        if let Some(path) = self.opened_files.get(file_id).and_then(|f| f.path()) {
            return Ok(std::fs::remove_file(path)?);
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

    fn preallocate(&self, file_id: usize, len: u64) -> anyhow::Result<()> {
        let f = self.opened_files.get(file_id).context("no such file")?;
        #[cfg(windows)]
        f.skip_marking_sparse();
        let file = f.lock_read()?;
        file.set_len(len)?;
        reserve_space(&file, len)
    }

    fn ensure_file_length(&self, file_id: usize, len: u64) -> anyhow::Result<()> {
        let f = &self.opened_files.get(file_id).context("no such file")?;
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
            std::fs::create_dir_all(full_path.parent().context("bug: no parent")?)?;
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
        Ok(())
    }
}

/// qbt-rs: reserve the disk space for the first `len` bytes of `file` (its length is already
/// `len`). Follows libtorrent's file_handle (src/file.cpp, storage_mode_allocate):
/// posix_fallocate() where there is one, and filesystems that can't do it are left sparse.
/// On Windows not marking the file sparse is all it takes (SetEndOfFile allocates); other
/// systems only get the length.
///
/// libtorrent: Copyright (c) 2004-2005, 2007-2022, Arvid Norberg, and others; BSD-3-Clause.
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
