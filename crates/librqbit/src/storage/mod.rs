// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-25:
//   - FileNaming, TorrentStorage::set_file_naming() and TorrentStorage::preallocate():
//     qBittorrent's ".!qB" extension for incomplete files, ".unwanted" folder for files not
//     downloaded, and preallocation of disk space.
//   - 2026-12-29: TorrentStorage::set_file_wanted(): files the user didn't select aren't
//     created; their share of pieces that other files need goes to a part file instead.
//   - 2026-12-29: TorrentStorage::will_read().
//   - 2026-12-31: pwrite_all_vectored() takes any number of buffers, not two.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

//! Storage engine for torrent data.
//!
//! This is deliberately sync, not async by design, for several reasons.
//!
//! Reason 1. Performance: avoiding copying.
//!
//! Torrent files are large so memcpy costs can compound. Tokio FS does all file writes in a thread
//! pool. To do those writes it has a buffer per file. When you call e.g. "write", your request is first
//! memcpy'ed to that buffer, and only then written to the file.
//!
//! On the write path (download), we write straight from the peer's socket buffer into the file.
//! On the read path (upload), we read straight into the peer's socket buffer also.
//!
//! Reason 2. Memory use: memory bloat would be a problem if tokio::fs was used.
//!
//! The said buffers above default to 2MB. We have a lot of files open, so this can compound into a pretty large
//! memory use.
//!
//! Reason 3. Performance: advanced FS APIs.
//!
//! We use positioned vectored writes (pwritev). Tokio doesn't support that.
//! Positioned so that writing can be done to files in parallel without locks.
//! Vectored so that we issue 1 write call for a potentially non-contiguous chunk.

pub mod filesystem;

#[cfg(feature = "storage_examples")]
pub mod examples;

#[cfg(feature = "storage_middleware")]
pub mod middleware;

#[cfg(test)]
pub(crate) mod test_util;

use std::{
    any::{Any, TypeId},
    io::IoSlice,
    path::{Path, PathBuf},
};

use librqbit_core::lengths::ValidPieceIndex;

use crate::torrent_state::{ManagedTorrentShared, TorrentMetadata};

pub trait StorageFactory: Send + Sync + Any {
    type Storage: TorrentStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage>;
    fn create_and_init(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        let mut storage = self.create(shared, metadata)?;
        storage.init(shared, metadata)?;
        Ok(storage)
    }

    /// Whether this factory, or the one it ultimately wraps, is of the given type.
    ///
    /// It has to survive both wrapping and boxing: this is how e.g. session persistence
    /// asks whether it's dealing with a FilesystemStorageFactory, and a middleware in
    /// between must not hide it. A middleware forwards this to what it wraps.
    fn is_type_id(&self, type_id: TypeId) -> bool {
        Self::type_id(self) == type_id
    }
    fn clone_box(&self) -> BoxStorageFactory;
}

pub type BoxStorageFactory = Box<dyn StorageFactory<Storage = Box<dyn TorrentStorage>>>;

pub trait StorageFactoryExt {
    fn boxed(self) -> BoxStorageFactory;
}

impl<SF: StorageFactory> StorageFactoryExt for SF {
    fn boxed(self) -> BoxStorageFactory {
        struct Wrapper<SF> {
            sf: SF,
        }

        impl<SF: StorageFactory> StorageFactory for Wrapper<SF> {
            type Storage = Box<dyn TorrentStorage>;

            fn create(
                &self,
                shared: &ManagedTorrentShared,
                metadata: &TorrentMetadata,
            ) -> anyhow::Result<Self::Storage> {
                let s = self.sf.create(shared, metadata)?;
                Ok(Box::new(s))
            }

            fn is_type_id(&self, type_id: TypeId) -> bool {
                self.sf.is_type_id(type_id)
            }

            fn clone_box(&self) -> BoxStorageFactory {
                self.sf.clone_box()
            }
        }

        Box::new(Wrapper { sf: self })
    }
}

impl<U: StorageFactory + ?Sized> StorageFactory for Box<U> {
    type Storage = U::Storage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<U::Storage> {
        (**self).create(shared, metadata)
    }

    fn is_type_id(&self, type_id: TypeId) -> bool {
        (**self).is_type_id(type_id)
    }

    fn clone_box(&self) -> BoxStorageFactory {
        (**self).clone_box()
    }
}

/// qbt-rs: session-wide choices about files on disk (qBittorrent's Session settings
/// AddExtensionToIncompleteFiles, UseUnwantedFolder and Preallocation, all off by default).
/// See Session::set_disk_options().
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct DiskOptions {
    /// Incomplete files end with [`INCOMPLETE_FILE_EXTENSION`] until they are complete.
    pub append_extension: bool,
    /// Files that aren't being downloaded go into an [`UNWANTED_FOLDER_NAME`] folder.
    pub unwanted_folder: bool,
    /// Reserve the disk space of the files being downloaded when a torrent starts (and when
    /// a file gets selected), instead of letting the files grow as pieces arrive.
    pub preallocate: bool,
}

impl DiskOptions {
    /// How a file should be named: `have` of its `len` bytes are downloaded and checked,
    /// `selected` = the user wants it downloaded. Follows qBittorrent's
    /// TorrentImpl::makeActualPath() (an empty file never gets the extension).
    pub fn naming(&self, len: u64, have: u64, selected: bool) -> FileNaming {
        FileNaming {
            incomplete: self.append_extension && len > 0 && have < len,
            unwanted: self.unwanted_folder && !selected,
        }
    }
}

/// qbt-rs: the extension an incomplete file gets on disk (qBittorrent's `QB_EXT`).
pub const INCOMPLETE_FILE_EXTENSION: &str = ".!qB";
/// qbt-rs: the folder that files not being downloaded go into (qBittorrent's
/// `UNWANTED_FOLDER_NAME`), next to where the file belongs.
pub const UNWANTED_FOLDER_NAME: &str = ".unwanted";

/// qbt-rs: how a file is named on disk, as opposed to its path in the torrent. Both parts
/// follow qBittorrent's TorrentImpl::makeActualPath().
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct FileNaming {
    /// Ends with [`INCOMPLETE_FILE_EXTENSION`].
    pub incomplete: bool,
    /// Sits in an [`UNWANTED_FOLDER_NAME`] folder in the folder the file belongs in.
    pub unwanted: bool,
}

impl FileNaming {
    /// Every way a file can be named, the plain name first.
    pub const ALL: [FileNaming; 4] = [
        FileNaming {
            incomplete: false,
            unwanted: false,
        },
        FileNaming {
            incomplete: true,
            unwanted: false,
        },
        FileNaming {
            incomplete: false,
            unwanted: true,
        },
        FileNaming {
            incomplete: true,
            unwanted: true,
        },
    ];

    /// The path on disk, relative to the output folder, of the file whose path in the
    /// torrent is `relative`.
    pub fn apply(self, relative: &Path) -> PathBuf {
        let mut path = relative.to_owned();
        if self.incomplete {
            let mut name = path.file_name().unwrap_or_default().to_owned();
            name.push(INCOMPLETE_FILE_EXTENSION);
            path.set_file_name(name);
        }
        if self.unwanted {
            let name = path.file_name().unwrap_or_default().to_owned();
            path.set_file_name(UNWANTED_FOLDER_NAME);
            path.push(name);
        }
        path
    }
}

pub trait TorrentStorage: Send + Sync {
    // Create/open files etc.
    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()>;

    /// Given a file_id (which you can get more info from in init_storage() through torrent info)
    /// read buf.len() bytes into buf at offset.
    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()>;

    /// Given a file_id (which you can get more info from in init_storage() through torrent info)
    /// write buf.len() bytes into the file at offset.
    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()>;

    /// write the buffers into the file at offset, one after the other.
    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: &[IoSlice<'_>],
    ) -> anyhow::Result<usize> {
        let mut offset = offset;
        let mut size = 0;

        for ioslice in bufs {
            self.pwrite_all(file_id, offset, ioslice)?;
            offset += ioslice.len() as u64;
            size += ioslice.len();
        }

        Ok(size)
    }

    /// Remove a file from the storage. If not supported, or it doesn't matter, just return Ok(())
    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()>;

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()>;

    /// E.g. for filesystem backend ensure that the file has a certain length, and grow/shrink as needed.
    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()>;

    /// Replace the current storage with a dummy, and return a new one that should be used instead.
    /// This is used to make the underlying object useless when e.g. pausing the torrent.
    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>>;

    /// Callback called every time a piece has completed and has been validated.
    /// Default implementation does nothing, but can be override in trait implementations.
    fn on_piece_completed(&self, _piece_index: ValidPieceIndex) -> anyhow::Result<()> {
        Ok(())
    }

    /// qbt-rs: name the file on disk as `naming` says (renaming it if it is named otherwise
    /// now). Storages that have no file names ignore it.
    fn set_file_naming(&self, _file_id: usize, _naming: FileNaming) -> anyhow::Result<()> {
        Ok(())
    }

    /// qbt-rs: whether the user wants the file. A file nobody wants isn't created on disk:
    /// what pieces shared with wanted files hold of it is kept elsewhere (the filesystem
    /// storage keeps it in a part file, like libtorrent), and moves into the file when it is
    /// wanted again. Called for every file before the first read, and whenever the
    /// selection changes. Storages without such files ignore it.
    fn set_file_wanted(&self, _file_id: usize, _wanted: bool) -> anyhow::Result<()> {
        Ok(())
    }

    /// qbt-rs: like ensure_file_length(), but also reserve the disk space for the whole file
    /// (qBittorrent's "Pre-allocate disk space for all files", libtorrent's
    /// storage_mode_allocate). Storages that can't reserve space just set the length.
    fn preallocate(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        self.ensure_file_length(file_id, length)
    }

    /// qbt-rs: this part of the file is about to be read in small blocks, so loading all of it
    /// at once saves disk accesses. Only a hint.
    fn will_read(&self, _file_id: usize, _offset: u64, _len: u64) {}
}

impl<U: TorrentStorage + ?Sized> TorrentStorage for Box<U> {
    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        (**self).pread_exact(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        (**self).pwrite_all(file_id, offset, buf)
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: &[IoSlice<'_>],
    ) -> anyhow::Result<usize> {
        (**self).pwrite_all_vectored(file_id, offset, bufs)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> anyhow::Result<()> {
        (**self).remove_file(file_id, filename)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        (**self).ensure_file_length(file_id, length)
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        (**self).take()
    }

    fn remove_directory_if_empty(&self, path: &Path) -> anyhow::Result<()> {
        (**self).remove_directory_if_empty(path)
    }

    fn init(
        &mut self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        (**self).init(shared, metadata)
    }

    fn on_piece_completed(&self, piece_id: ValidPieceIndex) -> anyhow::Result<()> {
        (**self).on_piece_completed(piece_id)
    }

    fn set_file_naming(&self, file_id: usize, naming: FileNaming) -> anyhow::Result<()> {
        (**self).set_file_naming(file_id, naming)
    }

    fn set_file_wanted(&self, file_id: usize, wanted: bool) -> anyhow::Result<()> {
        (**self).set_file_wanted(file_id, wanted)
    }

    fn will_read(&self, file_id: usize, offset: u64, len: u64) {
        (**self).will_read(file_id, offset, len)
    }

    fn preallocate(&self, file_id: usize, length: u64) -> anyhow::Result<()> {
        (**self).preallocate(file_id, length)
    }
}

#[cfg(test)]
mod tests {
    use std::any::TypeId;

    use super::{
        BoxStorageFactory, StorageFactory, StorageFactoryExt,
        filesystem::FilesystemStorageFactory,
        test_util::{Probe, assert_forwards_defaults},
    };
    use crate::torrent_state::{ManagedTorrentShared, TorrentMetadata};

    // A middleware like the ones in storage::middleware: it wraps another factory and
    // forwards is_type_id, so that what it wraps stays recognizable through it.
    #[derive(Clone)]
    struct Middleware<U> {
        underlying_factory: U,
    }

    impl<U: StorageFactory + Clone> StorageFactory for Middleware<U> {
        type Storage = U::Storage;

        fn create(
            &self,
            shared: &ManagedTorrentShared,
            metadata: &TorrentMetadata,
        ) -> anyhow::Result<Self::Storage> {
            self.underlying_factory.create(shared, metadata)
        }

        fn is_type_id(&self, type_id: TypeId) -> bool {
            self.underlying_factory.is_type_id(type_id)
        }

        fn clone_box(&self) -> BoxStorageFactory {
            self.clone().boxed()
        }
    }

    #[test]
    fn test_is_type_id_survives_boxing() {
        let fs = TypeId::of::<FilesystemStorageFactory>();

        assert!(FilesystemStorageFactory::default().is_type_id(fs));
        // Box<U> has to forward, or the answer is the TypeId of the box itself.
        assert!(FilesystemStorageFactory::default().boxed().is_type_id(fs));

        // And boxed() has to forward too, or every middleware's override is lost and the
        // answer is the middleware's own type.
        let wrapped = Middleware {
            underlying_factory: FilesystemStorageFactory::default(),
        };
        assert!(wrapped.is_type_id(fs));
        assert!(wrapped.clone().boxed().is_type_id(fs));
        assert!(wrapped.boxed().clone_box().is_type_id(fs));

        // A factory that isn't the one asked about still says so.
        assert!(
            !Middleware {
                underlying_factory: FilesystemStorageFactory::default(),
            }
            .boxed()
            .is_type_id(TypeId::of::<Middleware<FilesystemStorageFactory>>())
        );
    }

    // What a torrent holds is a Box<dyn TorrentStorage>, so a method this impl doesn't
    // forward is one no storage in rqbit ever gets asked.
    #[test]
    fn test_disk_options_naming() {
        use super::{DiskOptions, FileNaming};
        let plain = FileNaming::default();
        // Off: always the plain name.
        assert_eq!(DiskOptions::default().naming(10, 0, false), plain);
        let on = DiskOptions {
            append_extension: true,
            unwanted_folder: true,
            preallocate: false,
        };
        assert_eq!(
            on.naming(10, 9, true),
            FileNaming {
                incomplete: true,
                unwanted: false
            }
        );
        assert_eq!(on.naming(10, 10, true), plain);
        // An empty file is complete as soon as it exists.
        assert_eq!(on.naming(0, 0, true), plain);
        assert_eq!(
            on.naming(10, 10, false),
            FileNaming {
                incomplete: false,
                unwanted: true
            }
        );
    }

    #[test]
    fn test_file_naming() {
        use super::FileNaming;
        use std::path::Path;
        let names: Vec<_> = FileNaming::ALL
            .iter()
            .map(|n| n.apply(Path::new("dir/a.iso")))
            .collect();
        assert_eq!(
            names,
            [
                Path::new("dir/a.iso"),
                Path::new("dir/a.iso.!qB"),
                Path::new("dir/.unwanted/a.iso"),
                Path::new("dir/.unwanted/a.iso.!qB"),
            ]
        );
        // A file at the top of the output folder.
        assert_eq!(
            FileNaming::ALL[3].apply(Path::new("a")),
            Path::new(".unwanted/a.!qB")
        );
    }

    #[test]
    fn test_the_defaulted_methods_survive_boxing() {
        let boxed: Box<Probe> = Box::default();
        assert_forwards_defaults(&boxed, &boxed);
    }
}
