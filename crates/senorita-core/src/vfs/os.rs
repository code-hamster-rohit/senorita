//! The real file system (Windows), with durability done right.

#[cfg(not(windows))]
compile_error!("Senorita supports Windows only (see the readme, Supported platforms)");

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::os::windows::fs::FileExt;
use std::path::{Path, PathBuf};

use super::{OpenMode, Vfs, VfsFile, VfsLock, locked_error};

/// The operating system's file system.
///
/// * Syncs are `FlushFileBuffers`, which also writes the file's metadata and
///   the NTFS log up to it. Directories cannot be synced: NTFS journals their
///   changes, and a later file sync makes them durable too.
/// * Locks are OS file locks (`LockFileEx`). Windows releases them when the
///   process exits, even after a crash, so a stale lock cannot remain.
#[derive(Clone, Copy, Debug, Default)]
pub struct OsVfs;

impl OsVfs {
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

#[derive(Debug)]
struct OsFile {
    file: File,
}

impl VfsFile for OsFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.file.seek_read(buf, offset)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        let (mut buf, mut offset) = (buf, offset);
        while !buf.is_empty() {
            match self.file.seek_write(buf, offset) {
                Ok(0) => {
                    return Err(io::Error::new(
                        io::ErrorKind::WriteZero,
                        "failed to write the whole buffer",
                    ));
                }
                Ok(n) => {
                    buf = &buf[n..];
                    offset += n as u64;
                }
                Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.file.set_len(len)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.file.sync_data()
    }

    fn sync_all(&self) -> io::Result<()> {
        self.file.sync_all()
    }
}

#[derive(Debug)]
struct OsLock {
    _file: File,
}

impl VfsLock for OsLock {}

fn owner_path(path: &Path) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(".owner");
    path.with_file_name(name)
}

/// `Path::new("")` means the current directory.
fn dir_or_current(path: &Path) -> &Path {
    if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        path
    }
}

impl Vfs for OsVfs {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn VfsFile>> {
        let mut options = OpenOptions::new();
        options.read(true).write(true);
        match mode {
            OpenMode::Open => {}
            OpenMode::CreateNew => {
                options.create_new(true);
            }
            OpenMode::OpenOrCreate => {
                options.create(true).truncate(false);
            }
        }
        // On Windows, std opens with FILE_SHARE_READ | WRITE | DELETE, so files
        // can still be renamed or deleted while open (readme section 10.4).
        Ok(Box::new(OsFile {
            file: options.open(path)?,
        }))
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        path.try_exists()
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        fs::create_dir_all(path)
    }

    fn list_dir(&self, path: &Path) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(dir_or_current(path))? {
            names.push(entry?.file_name().to_string_lossy().into_owned());
        }
        names.sort();
        Ok(names)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        // Windows cannot sync a directory; see `OsVfs`.
        if dir_or_current(path).is_dir() {
            Ok(())
        } else {
            Err(io::Error::new(
                io::ErrorKind::NotFound,
                "directory not found",
            ))
        }
    }

    fn try_lock(&self, path: &Path, owner: &str) -> io::Result<Box<dyn VfsLock>> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => {
                // The owner text lives in a separate file: the locked file
                // itself cannot be read by other processes.
                let holder = fs::read_to_string(owner_path(path)).unwrap_or_default();
                return Err(locked_error(path, &holder));
            }
            Err(TryLockError::Error(e)) => return Err(e),
        }
        // Diagnostics only, so it is not synced.
        fs::write(owner_path(path), owner)?;
        Ok(Box::new(OsLock { _file: file }))
    }
}
