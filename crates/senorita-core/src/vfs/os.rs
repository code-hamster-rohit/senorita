//! The real file system (Windows), with durability done right.

#[cfg(not(windows))]
compile_error!("Senorita supports Windows only (see the readme, Supported platforms)");

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io;
use std::os::windows::fs::{FileExt, OpenOptionsExt};
use std::os::windows::io::AsRawHandle;
use std::path::{Path, PathBuf};
use std::ptr;
use std::thread;
use std::time::Duration;

use windows_sys::Win32::Foundation::{
    ERROR_ACCESS_DENIED, ERROR_INVALID_FUNCTION, ERROR_INVALID_PARAMETER, ERROR_NOT_SUPPORTED,
    ERROR_SHARING_VIOLATION,
};
use windows_sys::Win32::Storage::FileSystem::{FILE_ADD_FILE, FILE_FLAG_BACKUP_SEMANTICS};
use windows_sys::Win32::System::IO::DeviceIoControl;
use windows_sys::Win32::System::Ioctl::{
    FILE_REGION_INFO, FILE_REGION_INPUT, FILE_REGION_OUTPUT, FILE_REGION_USAGE_VALID_CACHED_DATA,
    FSCTL_QUERY_FILE_REGIONS,
};

use super::{OpenMode, Vfs, VfsFile, VfsLock, locked_error};

/// The operating system's file system.
///
/// * Syncs are `FlushFileBuffers`. For a file it also writes the file's
///   metadata. For a directory it writes the NTFS log, and with it every
///   create, rename and removal so far (measured with NTFS's own counters; M7
///   design, step 8).
/// * Locks are OS file locks (`LockFileEx`). Windows releases them when the
///   process exits, even after a crash, so a stale lock cannot remain.
/// * Virus scanners, indexers and backup programs open files for a moment, and
///   some do not share them. Opening, renaming and removing wait for that.
#[derive(Clone, Copy, Debug, Default)]
pub struct OsVfs;

impl OsVfs {
    #[must_use]
    pub fn new() -> Self {
        Self
    }
}

/// Whether the system error of `e` is one of `codes`.
fn is_one_of(e: &io::Error, codes: &[u32]) -> bool {
    e.raw_os_error()
        .is_some_and(|code| codes.contains(&code.cast_unsigned()))
}

/// Do something that fails with one of `codes` while another program holds the
/// file: try for 0.6 s in all, waiting longer each time. (SQLite does the same
/// on Windows, for the same reason.)
fn patiently<T>(codes: &[u32], attempt: impl Fn() -> io::Result<T>) -> io::Result<T> {
    let mut wait = Duration::from_millis(5);
    loop {
        match attempt() {
            Err(e) if is_one_of(&e, codes) && wait < Duration::from_millis(500) => {
                thread::sleep(wait);
                wait *= 2;
            }
            done => return done,
        }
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

    fn written_end(&self) -> io::Result<u64> {
        let size = self.size()?;
        Ok(valid_data_length(&self.file).map_or(size, |end| end.min(size)))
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

/// How far a file was ever written. NTFS keeps that, and gives zeros for all
/// that follows, without a look at the disk. `None`: another file system, which
/// does not say.
///
/// (NTFS cannot know what a program writes through a file mapped into its
/// memory. No file here is written that way.)
#[allow(unsafe_code)]
fn valid_data_length(file: &File) -> Option<u64> {
    /// `FILE_REGION_OUTPUT` with room for both regions: up to there, and from
    /// there on.
    #[repr(C)]
    #[derive(Default)]
    struct Regions {
        head: FILE_REGION_OUTPUT,
        second: FILE_REGION_INFO,
    }
    let ask = FILE_REGION_INPUT {
        FileOffset: 0,
        Length: i64::MAX,
        DesiredUsage: FILE_REGION_USAGE_VALID_CACHED_DATA,
    };
    let mut regions = Regions::default();
    let mut returned = 0;
    // SAFETY: the handle is open, both buffers are what this request wants,
    // each is given with its own size, and nothing uses them afterwards.
    let answered = unsafe {
        DeviceIoControl(
            file.as_raw_handle(),
            FSCTL_QUERY_FILE_REGIONS,
            (&raw const ask).cast(),
            size_of_val(&ask) as u32,
            (&raw mut regions).cast(),
            size_of_val(&regions) as u32,
            &raw mut returned,
            ptr::null_mut(),
        )
    };
    let first = regions.head.Region[0];
    if answered == 0 || regions.head.RegionEntryCount == 0 || first.FileOffset != 0 {
        return None;
    }
    if first.Usage & FILE_REGION_USAGE_VALID_CACHED_DATA == 0 {
        return Some(0); // the only region is the unwritten one
    }
    u64::try_from(first.Length).ok()
}

#[derive(Debug)]
struct OsLock {
    file: File,
}

impl VfsLock for OsLock {}

impl Drop for OsLock {
    /// Closing the file unlocks it as well, but Windows may take its time.
    fn drop(&mut self) {
        let _ = self.file.unlock();
    }
}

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

/// Write a directory's changes to the disk.
pub(super) fn flush_dir(dir: &Path) -> io::Result<()> {
    // Backup semantics are how Windows opens a directory, and flushing one
    // needs the right to add files to it.
    OpenOptions::new()
        .access_mode(FILE_ADD_FILE)
        .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
        .open(dir)?
        .sync_all()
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
        // can still be renamed or deleted while open (plan section 10.4).
        Ok(Box::new(OsFile {
            file: patiently(&[ERROR_SHARING_VIOLATION], || options.open(path))?,
        }))
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        path.try_exists()
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        patiently(&[ERROR_SHARING_VIOLATION, ERROR_ACCESS_DENIED], || {
            fs::remove_file(path)
        })
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        patiently(&[ERROR_SHARING_VIOLATION, ERROR_ACCESS_DENIED], || {
            fs::rename(from, to)
        })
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
        // Another file system (a network share, a USB stick) may not know this.
        const UNSUPPORTED: [u32; 5] = [
            ERROR_ACCESS_DENIED,
            ERROR_INVALID_FUNCTION,
            ERROR_INVALID_PARAMETER,
            ERROR_NOT_SUPPORTED,
            ERROR_SHARING_VIOLATION,
        ];
        let dir = dir_or_current(path);
        match flush_dir(dir) {
            Err(e) if is_one_of(&e, &UNSUPPORTED) && dir.is_dir() => Ok(()),
            done => done,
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
        // Diagnostics only: it is not synced, and a full disk or a program that
        // holds this file is no reason not to open the cluster.
        let _ = fs::write(owner_path(path), owner);
        Ok(Box::new(OsLock { file }))
    }
}
