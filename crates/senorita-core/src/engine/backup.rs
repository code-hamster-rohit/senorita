//! Copying a cluster while it is in use (M5 design, section 4).
//!
//! The data file plus the log since the last checkpoint recovers to every
//! durable commit: that is what a crash leaves behind. A backup makes such a
//! pair on purpose. It copies the pages in any order while commits go on, and
//! then the log from that checkpoint to a moment after the last page was read.
//! A page that changed meanwhile is in that log whole at its first change,
//! before any record of only its changed bytes (M6 design, step 7), so it does
//! not matter if a page was copied before, after, or in the middle of a change.
//!
//! An incremental backup has only the pages changed since the *checkpoint* of
//! the backup before it. Since its end would not do: that backup's copy of a
//! page that changed in between may be half written.
//!
//! The caller writes the manifest ([`MANIFEST`]) last. Until then,
//! [`INCOMPLETE`] marks the folder.

use std::path::Path;

use sha2::{Digest, Sha256};

use super::{Engine, Holder, TIME_SLOT, Ts, lock};
use crate::crypto::KeySource;
use crate::crypto::{KEY_BACKUP, KEY_FILE};
use crate::error::{Error, Result};
use crate::pager::{FIRST_DATA_PAGE, History, Lsn, PageId};
use crate::store::{Copying, DATA_FILE, WAL_DIR};
use crate::vfs::{OpenMode, Vfs, VfsFile, write_file_atomic};
use crate::wal::copy_log;

/// Describes a complete backup.
pub const MANIFEST: &str = "BACKUP.json";
/// Marks a backup that is not complete.
pub const INCOMPLETE: &str = "BACKUP.incomplete";
/// The pages of an incremental backup: [`PAGES_MAGIC`], a version byte
/// ([`PAGES_VERSION`]), two zero bytes and the page size (u32); then for each
/// page its id (u64) and its bytes as they are on the disk: the two meta
/// pages, then the data pages in ascending order.
pub(crate) const PAGES_FILE: &str = "pages.sdb";
pub(crate) const PAGES_MAGIC: &[u8; 9] = b"SNRTPAGES";
pub(crate) const PAGES_VERSION: u8 = 1;
pub(crate) const PAGES_HEADER: usize = 16;

/// Bytes written at a time.
const PIECE: usize = 1 << 20;

#[must_use]
pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A file of a backup, for its manifest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupFile {
    /// Relative to the backup, with `/`.
    pub name: String,
    pub size: u64,
    /// SHA-256, in hexadecimal.
    pub sha256: String,
}

/// What a backup holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BackupReport {
    /// The cluster's history, in hexadecimal.
    pub history: String,
    /// The log in the backup: from its checkpoint...
    pub from: Lsn,
    /// ...to here. Restoring gives the state at this point.
    pub to: Lsn,
    pub page_size: usize,
    /// Pages of the data file at the checkpoint.
    pub page_count: u64,
    /// Pages copied, without the two meta pages.
    pub pages: u64,
    /// The last commit in the backup, and when it happened.
    pub last_ts: Ts,
    pub last_time: u64,
    pub encrypted: bool,
    pub files: Vec<BackupFile>,
}

/// Writes a file from front to back and hashes it.
struct Output {
    file: Box<dyn VfsFile>,
    name: String,
    at: u64,
    piece: Vec<u8>,
    hash: Sha256,
}

impl Output {
    fn create(vfs: &dyn Vfs, dir: &Path, name: &str) -> Result<Self> {
        Ok(Self {
            file: vfs.open(&dir.join(name), OpenMode::CreateNew)?,
            name: name.to_owned(),
            at: 0,
            piece: Vec::with_capacity(PIECE),
            hash: Sha256::new(),
        })
    }

    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.piece.extend_from_slice(bytes);
        if self.piece.len() >= PIECE {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        self.file.write_all_at(&self.piece, self.at)?;
        self.hash.update(&self.piece);
        self.at += self.piece.len() as u64;
        self.piece.clear();
        Ok(())
    }

    fn finish(mut self) -> Result<BackupFile> {
        self.flush()?;
        self.file.sync_all()?;
        Ok(BackupFile {
            name: self.name,
            size: self.at,
            sha256: hex(&self.hash.finalize()),
        })
    }
}

/// Read a file of a backup again and hash it.
fn describe(vfs: &dyn Vfs, dir: &Path, name: String) -> Result<BackupFile> {
    let file = vfs.open(&dir.join(&name), OpenMode::Open)?;
    let size = file.size()?;
    let mut hash = Sha256::new();
    let mut piece = vec![0; PIECE];
    let mut at = 0;
    while at < size {
        let n = usize::try_from((size - at).min(PIECE as u64)).expect("a piece");
        file.read_exact_at(&mut piece[..n], at)?;
        hash.update(&piece[..n]);
        at += n as u64;
    }
    Ok(BackupFile {
        name,
        size,
        sha256: hex(&hash.finalize()),
    })
}

/// A copy being made, and with it the old data keys that it may need.
struct Copy<'a> {
    engine: &'a Engine,
    copying: Option<Copying>,
}

impl<'a> Copy<'a> {
    fn start(engine: &'a Engine) -> Result<Self> {
        let copying = Some(engine.store.start_copy()?);
        Ok(Self { engine, copying })
    }
}

impl Drop for Copy<'_> {
    fn drop(&mut self) {
        self.copying = None;
        self.engine.forget_keys_of_copies();
    }
}

impl Engine {
    /// Says which copies of the cluster belong together.
    #[must_use]
    pub fn history(&self) -> History {
        self.store.pager().history()
    }

    /// Copy the cluster into `dir`, which must be empty or missing. Commits go
    /// on meanwhile.
    ///
    /// `since`: copy only pages changed since there: the `from` of the backup
    /// that this one builds on. `key` opens the copy of an encrypted cluster,
    /// instead of what opens the cluster itself; its recovery key opens both.
    pub fn backup(
        &self,
        dir: &Path,
        since: Option<Lsn>,
        key: Option<&KeySource>,
    ) -> Result<BackupReport> {
        let vfs = self.vfs.as_ref();
        vfs.create_dir_all(dir)?;
        if !vfs.list_dir(dir)?.is_empty() {
            return Err(Error::InvalidArgument(format!(
                "{} is not empty: every backup needs a folder of its own",
                dir.display()
            )));
        }
        let keys_before = lock(&self.keys)
            .as_ref()
            .map(crate::crypto::Keys::duplicate);
        if key.is_some() && keys_before.is_none() {
            return Err(Error::InvalidArgument(
                "a backup is encrypted if the cluster is, and this one is not: use \
                 cluster.encryption.enable() first"
                    .into(),
            ));
        }
        write_file_atomic(vfs, &dir.join(INCOMPLETE), b"")?;
        let wal_dir = dir.join(WAL_DIR);
        vfs.create_dir_all(&wal_dir)?;

        // So that there is little log to copy. If the disk is full or worse,
        // the last checkpoint will do.
        let _ = self.checkpoint();
        let copy = Copy::start(self)?;
        let copying = copy.copying.as_ref().expect("until it is dropped");
        let saved = copying.saved;
        let pager = self.store.pager();
        let mut reader = pager.raw_reader(vfs, &self.dir.join(DATA_FILE))?;
        let name = if since.is_none() {
            DATA_FILE
        } else {
            PAGES_FILE
        };
        let mut out = Output::create(vfs, dir, name)?;
        if since.is_some() {
            let size = u32::try_from(pager.page_size()).expect("page sizes are small");
            out.write(PAGES_MAGIC)?;
            out.write(&[PAGES_VERSION, 0, 0])?;
            out.write(&size.to_le_bytes())?;
        }
        let mut put = |id: PageId, page: &[u8]| {
            if since.is_some() {
                out.write(&id.to_le_bytes())?;
            }
            out.write(page)
        };
        for (slot, page) in copying.meta_pages.iter().enumerate() {
            put(slot as PageId, page)?;
        }
        let mut pages = 0;
        let mut stored = Vec::new();
        for id in FIRST_DATA_PAGE..saved.page_count {
            let changed = match reader.read(id, &mut stored) {
                Ok(lsn) => lsn,
                Err(Error::Corruption(why)) => {
                    self.report_damage(&why);
                    return Err(Error::Corruption(format!(
                        "{why}. The backup was given up: try cluster.repair(), or bring what is \
                         left into a new cluster with senorita.salvage()"
                    )));
                }
                Err(e) => return Err(e),
            };
            if since.is_none_or(|since| changed >= since) {
                put(id, &stored)?;
                pages += 1;
            }
        }
        let mut files = vec![out.finish()?];

        // Every page was read by now, so it is older than this point.
        let (mut end, mut last_ts, mut last_time) = {
            let _w = self.exclusive(Holder::Other);
            (
                self.store.wal().next_lsn(),
                self.last_ts(),
                pager.root(TIME_SLOT),
            )
        };
        if self.store.wal().sync(end).is_err() {
            // The log takes nothing more. What is durable is still good.
            end = self.store.wal().durable_lsn();
            (last_ts, last_time) = (self.visible_ts(), 0);
        }
        for path in copy_log(self.store.wal(), vfs, saved.checkpoint_lsn, end, &wal_dir)? {
            let file = path.file_name().unwrap_or_default().to_string_lossy();
            files.push(describe(vfs, dir, format!("{WAL_DIR}/{file}"))?);
        }
        // A data key may have been replaced since the first page was read, more
        // than once even, or encryption was turned on.
        let keys = self.keys_of_copy(keys_before.as_ref())?;
        drop(copy);

        let encrypted = keys.is_some();
        if let Some(mut keys) = keys {
            if let Some(key) = key {
                keys.set_source(key)?;
            }
            keys.save(vfs, dir)?;
            for name in [KEY_FILE, KEY_BACKUP] {
                files.push(describe(vfs, dir, name.to_owned())?);
            }
        }
        Ok(BackupReport {
            history: hex(&saved.history),
            from: saved.checkpoint_lsn,
            to: end,
            page_size: pager.page_size(),
            page_count: saved.page_count,
            pages,
            last_ts,
            last_time,
            encrypted,
            files,
        })
    }
}
