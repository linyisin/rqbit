// Modified by qbt-rs (https://github.com/linyisin/qbt-rs), 2026-12-29: the part file
// (part_file.rs), and its name for the session.
// Licensed under Apache-2.0 like the rest of rqbit; this notice satisfies section 4(b).

mod fs;
mod opened_file;
mod part_file;
mod sparse;

pub use fs::{FilesystemStorage, FilesystemStorageFactory};
pub use opened_file::OurFileExt;
pub(crate) use part_file::{NotInPartFile, part_file_name};
