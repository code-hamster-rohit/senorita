//! Virtual file system (plan section 7.1).
//!
//! Every disk operation of the engine goes through [`Vfs`]. That gives one
//! place to get durability right on each OS ([`OsVfs`]) and lets tests swap
//! in [`MemVfs`], which simulates power loss, torn writes, failed `fsync`
//! calls and full disks exactly where a test wants them.
//!
//! Durability contract, the same for every implementation:
//! * Written data is durable only after [`VfsFile::sync_data`] or
//!   [`VfsFile::sync_all`] returns `Ok`.
//! * Creating, renaming or removing a file is durable only after
//!   [`Vfs::sync_dir`] on its directory returns `Ok`.
//! * A failed sync means the data may be lost. Callers must treat it as fatal
//!   and recover from the WAL instead of retrying (plan section 8.5).
//! * A sector that the disk cannot read any more is damage, just as if it had
//!   given something else than what was written (`unreadable`).

use std::fmt::{Debug, Display};
use std::io;
use std::path::Path;

use crate::error::Error;

mod mem;
mod os;
#[cfg(test)]
mod tests;

pub use mem::{Crash, Faults, MemVfs};
pub use os::OsVfs;

/// How [`Vfs::open`] treats a file that exists or not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OpenMode {
    /// Open an existing file; fail with `NotFound` otherwise.
    Open,
    /// Create a new file; fail with `AlreadyExists` if it exists.
    CreateNew,
    /// Open the file, creating it if needed.
    OpenOrCreate,
}

/// An open file, always read and written at explicit offsets, so several
/// threads can share one handle.
pub trait VfsFile: Send + Sync + Debug {
    /// Read up to `buf.len()` bytes at `offset`; `Ok(0)` at or past the end.
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize>;

    /// Write all of `buf` at `offset`, extending the file if needed.
    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()>;

    /// Current size in bytes.
    fn size(&self) -> io::Result<u64>;

    /// From here on the file reads as zeros only, because nothing was ever
    /// written there. Its size, if the system does not say.
    fn written_end(&self) -> io::Result<u64> {
        self.size()
    }

    /// Truncate or extend (with zeros) to `len` bytes.
    fn set_len(&self, len: u64) -> io::Result<()>;

    /// Make written data (and the size needed to read it) durable.
    fn sync_data(&self) -> io::Result<()>;

    /// Make data and all file metadata durable.
    fn sync_all(&self) -> io::Result<()>;

    /// Read exactly `buf.len()` bytes at `offset`, or fail with `UnexpectedEof`.
    fn read_exact_at(&self, mut buf: &mut [u8], mut offset: u64) -> io::Result<()> {
        while !buf.is_empty() {
            match self.read_at(buf, offset) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "read past the end of the file",
                    ));
                }
                Ok(n) => {
                    buf = &mut buf[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }
}

/// Held while a process owns a cluster. Dropping it releases the lock.
pub trait VfsLock: Send + Sync + Debug {}

/// A file system: real ([`OsVfs`]) or simulated ([`MemVfs`]).
pub trait Vfs: Send + Sync + Debug {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn VfsFile>>;

    fn exists(&self, path: &Path) -> io::Result<bool>;

    fn remove_file(&self, path: &Path) -> io::Result<()>;

    /// Rename `from` to `to`, atomically replacing `to` if it exists.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;

    fn create_dir_all(&self, path: &Path) -> io::Result<()>;

    /// Names of the entries in a directory, sorted.
    fn list_dir(&self, path: &Path) -> io::Result<Vec<String>>;

    /// Make creates, renames and removals in this directory durable.
    fn sync_dir(&self, path: &Path) -> io::Result<()>;

    /// Take the exclusive lock at `path` without waiting.
    ///
    /// Fails with `WouldBlock` when another holder has it; the error message
    /// includes the holder's `owner` text when it can be read.
    fn try_lock(&self, path: &Path, owner: &str) -> io::Result<Box<dyn VfsLock>>;
}

/// Reading `what` failed. If the disk cannot read its sector any more, that is
/// damage. Everything else may pass, such as a loose cable.
pub(crate) fn unreadable(e: io::Error, what: impl Display) -> Error {
    match e.raw_os_error() {
        // ERROR_CRC, ERROR_SECTOR_NOT_FOUND, ERROR_DATA_CHECKSUM_ERROR
        Some(23 | 27 | 323) => {
            Error::Corruption(format!("the disk cannot read {what} any more ({e})"))
        }
        _ => Error::Io(e),
    }
}

/// Replace the file at `path` with `data` so that a crash leaves either the
/// old contents or the new contents, never a mix.
///
/// Writes `<path>.tmp`, syncs it, renames it over `path`, then syncs the
/// directory.
pub fn write_file_atomic(vfs: &dyn Vfs, path: &Path, data: &[u8]) -> io::Result<()> {
    let name = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no file name"))?;
    let mut tmp_name = name.to_os_string();
    tmp_name.push(".tmp");
    let tmp = path.with_file_name(tmp_name);
    {
        let file = vfs.open(&tmp, OpenMode::OpenOrCreate)?;
        file.set_len(0)?;
        file.write_all_at(data, 0)?;
        file.sync_all()?;
    }
    vfs.rename(&tmp, path)?;
    vfs.sync_dir(path.parent().unwrap_or_else(|| Path::new("")))
}

/// Read a whole file.
pub fn read_file(vfs: &dyn Vfs, path: &Path) -> io::Result<Vec<u8>> {
    let file = vfs.open(path, OpenMode::Open)?;
    let size = usize::try_from(file.size()?).unwrap_or(usize::MAX);
    let mut data = Vec::new();
    // The files read whole are small, but this one may be damaged, and an
    // allocation that fails ends the whole process.
    data.try_reserve_exact(size).map_err(|_| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!("{} is too large for memory: {size} bytes", path.display()),
        )
    })?;
    data.resize(size, 0);
    file.read_exact_at(&mut data, 0)?;
    Ok(data)
}

pub(crate) fn locked_error(path: &Path, holder: &str) -> io::Error {
    let holder = holder.trim();
    let detail = if holder.is_empty() {
        String::new()
    } else {
        format!(" (held by {holder})")
    };
    io::Error::new(
        io::ErrorKind::WouldBlock,
        format!("{} is locked by another process{detail}", path.display()),
    )
}
