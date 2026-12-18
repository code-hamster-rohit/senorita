//! A durable page store: the pager plus the write-ahead log.
//!
//! ```text
//! <dir>/data.sdb      pages (pager)
//! <dir>/wal/*.wal     write-ahead log segments
//! ```
//!
//! Changes happen inside a [`WriteTxn`]. Committing writes **one** WAL record
//! holding the final image of every page the transaction changed, plus the
//! pager's meta state, and waits for it to be durable. Recovery restores those
//! images in order. Whole-page images also repair pages torn by a crash
//! during a checkpoint, so no separate torn-page mechanism is needed.
//!
//! Images are zero-run compressed: slotted pages are often half empty, and
//! the empty half is zeros. Logging only the changed bytes of each page is a
//! later optimisation.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::crypto::KeyRing;
use crate::error::{Error, Result};
use crate::pager::{Lsn, MetaState, PageId, PageImages, Pager, PagerOptions, ROOT_SLOTS, Saved};
use crate::vfs::Vfs;
use crate::wal::{Hold, KIND_COMMIT, Record, Replay, Wal, WalLog, WalOptions, WalRecovery};

/// The same tests again, on encrypted files.
#[cfg(test)]
#[path = "tests.rs"]
mod encrypted_tests;
#[cfg(test)]
mod tests;

pub const DATA_FILE: &str = "data.sdb";
/// The data file while a store is being made. It gets its real name once it is
/// complete, so a crash in between leaves nothing that looks like a store.
pub const NEW_DATA_FILE: &str = "data.sdb.new";
pub const WAL_DIR: &str = "wal";
const COMMIT_FORMAT: u8 = 1;

#[derive(Clone, Copy, Debug, Default)]
pub struct StoreOptions {
    pub pager: PagerOptions,
    pub wal: WalOptions,
    /// Delete nothing of the log until [`Store::release_log`]: after a crash,
    /// its end may not be in the archive yet.
    pub keep_log: bool,
}

/// What [`Store::open`] did to bring the store up to date.
pub type Recovery = WalRecovery;

/// Pages plus WAL. Thread-safe; one write transaction at a time.
#[derive(Debug)]
pub struct Store {
    pager: Arc<Pager>,
    wal: Arc<Wal>,
    writer: Mutex<()>,
    /// Copies being made of the data file, which must not get shorter then.
    copies: Arc<AtomicUsize>,
    /// See [`StoreOptions::keep_log`].
    kept: Mutex<Option<Hold>>,
    dir: PathBuf,
}

/// A copy being made ([`Store::start_copy`]). While it lives, the log from its
/// checkpoint on stays, and so does the length of the data file.
#[derive(Debug)]
pub struct Copying {
    /// What the last checkpoint saved, and its two meta pages.
    pub saved: Saved,
    pub meta_pages: [Vec<u8>; 2],
    _hold: Hold,
    copies: Arc<AtomicUsize>,
}

impl Drop for Copying {
    fn drop(&mut self) {
        self.copies.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Store {
    /// Create a new store in `dir` (created if needed; must not hold a store).
    /// `keys` encrypts its pages and its log.
    pub fn create(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        options: StoreOptions,
        keys: Arc<KeyRing>,
    ) -> Result<Self> {
        Self::create_as(vfs, dir, DATA_FILE, options, keys)
    }

    /// [`Store::create`], with another name for the data file.
    pub fn create_as(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        file: &str,
        options: StoreOptions,
        keys: Arc<KeyRing>,
    ) -> Result<Self> {
        vfs.create_dir_all(dir)?;
        let data = dir.join(file);
        let ring = Arc::clone(&keys);
        let pager = Pager::create_with_keys(vfs.as_ref(), &data, options.pager, ring)?;
        let wal = Arc::new(Wal::create(
            Arc::clone(&vfs),
            &dir.join(WAL_DIR),
            options.wal,
            0,
            keys,
        )?);
        vfs.sync_dir(dir)?;
        Ok(Self::assemble(pager, wal, dir))
    }

    /// Open an existing store, replaying the WAL from the last checkpoint and
    /// then checkpointing, so the store starts clean.
    pub fn open(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        options: StoreOptions,
        keys: Arc<KeyRing>,
    ) -> Result<(Self, Recovery)> {
        Self::open_until(vfs, dir, DATA_FILE, options, keys, &mut |_, _| false)
    }

    /// [`Store::open`], with another name for the data file, and for going
    /// back in time: the log is replayed up to the first commit that `stop`
    /// says yes to (given its LSN and what it makes of the meta state), and
    /// what follows is erased.
    pub fn open_until(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        file: &str,
        options: StoreOptions,
        keys: Arc<KeyRing>,
        stop: &mut dyn FnMut(Lsn, &MetaState) -> bool,
    ) -> Result<(Self, Recovery)> {
        let data = dir.join(file);
        let ring = Arc::clone(&keys);
        let pager = Pager::open_with_keys(vfs.as_ref(), &data, options.pager, ring)?;
        let from = pager.checkpoint_lsn();
        let (wal, report) = Wal::recover(
            Arc::clone(&vfs),
            &dir.join(WAL_DIR),
            options.wal,
            from,
            keys,
            |record| apply_commit(&pager, &record, stop),
        )?;
        let store = Self::assemble(pager, Arc::new(wal), dir);
        if options.keep_log {
            *store.kept.lock().unwrap_or_else(PoisonError::into_inner) = Some(store.wal.hold(0));
        }
        store.checkpoint()?;
        Ok((store, report))
    }

    /// The log need not be kept any more for who asked for it when the store
    /// was opened ([`StoreOptions::keep_log`]).
    pub fn release_log(&self) {
        *self.kept.lock().unwrap_or_else(PoisonError::into_inner) = None;
    }

    fn assemble(pager: Pager, wal: Arc<Wal>, dir: &Path) -> Self {
        let pager = Arc::new(pager.with_log(Box::new(WalLog(Arc::clone(&wal)))));
        Self {
            pager,
            wal,
            writer: Mutex::new(()),
            copies: Arc::new(AtomicUsize::new(0)),
            kept: Mutex::new(None),
            dir: dir.to_path_buf(),
        }
    }

    #[must_use]
    pub fn pager(&self) -> &Arc<Pager> {
        &self.pager
    }

    #[must_use]
    pub fn wal(&self) -> &Arc<Wal> {
        &self.wal
    }

    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    fn writer_lock(&self) -> MutexGuard<'_, ()> {
        self.writer.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Start the write transaction. Waits while another one is open.
    pub fn begin(&self) -> Result<WriteTxn<'_>> {
        let guard = self.writer_lock();
        self.pager.begin_batch()?;
        Ok(WriteTxn {
            store: self,
            _guard: guard,
            done: false,
        })
    }

    /// Write every committed page to the data file, record the checkpoint and
    /// drop the WAL segments recovery no longer needs.
    ///
    /// Holding the writer mutex keeps appends out meanwhile, which
    /// [`Wal::remove_segments_before`] needs: transactions that appended
    /// earlier may still be syncing ([`WriteTxn::append`]).
    pub fn checkpoint(&self) -> Result<()> {
        let _guard = self.writer_lock();
        let lsn = self.wal.next_lsn();
        self.pager.set_checkpoint_lsn(lsn);
        self.pager.flush()?;
        if self.copies.load(Ordering::Acquire) == 0 {
            self.pager.trim()?;
        }
        self.wal.remove_segments_before(lsn)
    }

    /// Start to copy the store while it is in use. The pages that the last
    /// checkpoint saved and the log from there on make a copy that recovers
    /// to the moment where that log ends.
    pub fn start_copy(&self) -> Result<Copying> {
        let _guard = self.writer_lock(); // no checkpoint in between
        let (saved, meta_pages) = self.pager.saved()?;
        self.copies.fetch_add(1, Ordering::AcqRel);
        Ok(Copying {
            saved,
            meta_pages,
            _hold: self.wal.hold(saved.checkpoint_lsn),
            copies: Arc::clone(&self.copies),
        })
    }
}

/// The open write transaction. Dropping it without committing rolls it back.
pub struct WriteTxn<'a> {
    store: &'a Store,
    _guard: MutexGuard<'a, ()>,
    done: bool,
}

impl WriteTxn<'_> {
    #[must_use]
    pub fn pager(&self) -> &Arc<Pager> {
        &self.store.pager
    }

    /// Append the transaction's WAL record and keep its changes, without
    /// waiting for the record to be durable. Returns the LSN just past the
    /// record: sync the log up to it ([`Wal::sync`]) before treating the
    /// transaction as durable. The caller may release its own locks first,
    /// so that transactions appended meanwhile share that sync (group
    /// commit); until then the write-ahead rule keeps the changed pages out
    /// of the data file. On error the changes are rolled back.
    pub fn append(mut self) -> Result<Lsn> {
        self.done = true;
        let pager = &self.store.pager;
        let result = pager.batch_images().and_then(|(meta, images)| {
            let payload = encode_commit(&meta, &images, pager.page_size())?;
            self.store.wal.append(KIND_COMMIT, &payload)
        });
        match result {
            Ok(record) => {
                pager.end_batch(Some(record.lsn));
                Ok(record.end)
            }
            Err(e) => {
                pager.end_batch(None);
                Err(e)
            }
        }
    }

    /// Make every change durable, atomically: append, then wait for the sync
    /// (no other transaction can share it, since this one holds the writer
    /// mutex throughout). On error the changes are rolled back in memory; if
    /// the WAL's fsync failed, whether the commit reached disk is unknown
    /// until the store is reopened and recovered.
    pub fn commit(mut self) -> Result<Lsn> {
        self.done = true;
        let pager = &self.store.pager;
        let result = pager.batch_images().and_then(|(meta, images)| {
            let payload = encode_commit(&meta, &images, pager.page_size())?;
            self.store.wal.commit(KIND_COMMIT, &payload)
        });
        match result {
            Ok(lsn) => {
                pager.end_batch(Some(lsn));
                Ok(lsn)
            }
            Err(e) => {
                pager.end_batch(None);
                Err(e)
            }
        }
    }

    /// Undo every change made in this transaction.
    pub fn rollback(mut self) {
        self.done = true;
        self.store.pager.end_batch(None);
    }
}

impl Drop for WriteTxn<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.store.pager.end_batch(None);
        }
    }
}

// --- commit record --------------------------------------------------------------------
//
// u8 format | u64 page_count | u64 free_head | u64 free_count | 8 x u64 roots
// | u32 page count n | n x (u64 page id | u32 compressed length | bytes)

fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_u32(out: &mut Vec<u8>, v: usize) -> Result<()> {
    let v = u32::try_from(v)
        .map_err(|_| Error::InvalidArgument("commit record field too large".into()))?;
    out.extend_from_slice(&v.to_le_bytes());
    Ok(())
}

pub(crate) fn encode_commit(
    meta: &MetaState,
    images: &[(PageId, Vec<u8>)],
    page_size: usize,
) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(128 + images.len() * page_size / 2);
    out.push(COMMIT_FORMAT);
    put_u64(&mut out, meta.page_count);
    put_u64(&mut out, meta.free_head);
    put_u64(&mut out, meta.free_count);
    for root in meta.roots {
        put_u64(&mut out, root);
    }
    put_u32(&mut out, images.len())?;
    for (id, image) in images {
        put_u64(&mut out, *id);
        let packed = compress_zeros(image)?;
        put_u32(&mut out, packed.len())?;
        out.extend_from_slice(&packed);
    }
    Ok(out)
}

struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
    lsn: Lsn,
}

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8]> {
        let end = self.pos.checked_add(n).filter(|&e| e <= self.data.len());
        let Some(end) = end else {
            return Err(Error::Corruption(format!(
                "WAL commit record at LSN {} is truncated",
                self.lsn
            )));
        };
        let slice = &self.data[self.pos..end];
        self.pos = end;
        Ok(slice)
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?.try_into().expect("8 bytes"),
        ))
    }

    fn u32(&mut self) -> Result<usize> {
        Ok(u32::from_le_bytes(self.take(4)?.try_into().expect("4 bytes")) as usize)
    }
}

pub(crate) fn decode_commit(record: &Record, page_size: usize) -> Result<(MetaState, PageImages)> {
    let (meta, packed) = split_commit(record)?;
    let images = packed
        .into_iter()
        .map(|(id, image)| Ok((id, expand_zeros(&image, page_size, record.lsn)?)))
        .collect::<Result<_>>()?;
    Ok((meta, images))
}

/// The page images in a commit record, still packed: [`unpack_image`] makes
/// pages of them. For salvage.
pub(crate) fn packed_images(record: &Record) -> Result<PageImages> {
    if record.kind != KIND_COMMIT {
        return Ok(Vec::new());
    }
    Ok(split_commit(record)?.1)
}

pub(crate) fn unpack_image(packed: &[u8], page_size: usize, lsn: Lsn) -> Result<Vec<u8>> {
    expand_zeros(packed, page_size, lsn)
}

/// The size of the page that a packed image makes. For salvage, when nothing
/// else tells the page size.
pub(crate) fn image_size(packed: &[u8]) -> Option<usize> {
    let mut r = Reader {
        data: packed,
        pos: 0,
        lsn: 0,
    };
    let mut size = 0usize;
    while r.pos < packed.len() {
        let literal = r.u32().ok()?;
        r.take(literal).ok()?;
        size = size.checked_add(literal)?.checked_add(r.u32().ok()?)?;
    }
    Some(size)
}

fn split_commit(record: &Record) -> Result<(MetaState, PageImages)> {
    let mut r = Reader {
        data: &record.payload,
        pos: 0,
        lsn: record.lsn,
    };
    let format = r.take(1)?[0];
    if format != COMMIT_FORMAT {
        return Err(Error::Format(format!(
            "unknown commit record format {format} at LSN {}",
            record.lsn
        )));
    }
    let page_count = r.u64()?;
    let free_head = r.u64()?;
    let free_count = r.u64()?;
    let mut roots = [0; ROOT_SLOTS];
    for root in &mut roots {
        *root = r.u64()?;
    }
    let n = r.u32()?;
    let mut images = Vec::with_capacity(n.min(1 << 16));
    for _ in 0..n {
        let id = r.u64()?;
        let len = r.u32()?;
        images.push((id, r.take(len)?.to_vec()));
    }
    Ok((
        MetaState {
            page_count,
            free_head,
            free_count,
            roots,
        },
        images,
    ))
}

fn apply_commit(
    pager: &Pager,
    record: &Record,
    stop: &mut dyn FnMut(Lsn, &MetaState) -> bool,
) -> Result<Replay> {
    if record.kind != KIND_COMMIT {
        return Err(Error::Format(format!(
            "unknown WAL record kind {} at LSN {}",
            record.kind, record.lsn
        )));
    }
    let (meta, images) = decode_commit(record, pager.page_size())?;
    if stop(record.lsn, &meta) {
        return Ok(Replay::Stop);
    }
    pager.set_meta_state(meta);
    for (id, image) in images {
        pager.restore_page(id, &image, record.lsn)?;
    }
    Ok(Replay::Continue)
}

/// `[u32 literal length][literal][u32 zero run]...`, repeated to the end.
fn compress_zeros(page: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(page.len() / 2);
    let mut pos = 0;
    while pos < page.len() {
        let literal_start = pos;
        // A literal ends at the next run of at least 8 zeros (shorter runs
        // cost more to encode than to copy).
        let mut zeros_at = page.len();
        let mut i = pos;
        while i < page.len() {
            if page[i] == 0 {
                let run = page[i..].iter().take_while(|&&b| b == 0).count();
                if run >= 8 || i + run == page.len() {
                    zeros_at = i;
                    break;
                }
                i += run;
            } else {
                i += 1;
            }
        }
        let run = page[zeros_at..].iter().take_while(|&&b| b == 0).count();
        put_u32(&mut out, zeros_at - literal_start)?;
        out.extend_from_slice(&page[literal_start..zeros_at]);
        put_u32(&mut out, run)?;
        pos = zeros_at + run;
    }
    Ok(out)
}

fn expand_zeros(packed: &[u8], page_size: usize, lsn: Lsn) -> Result<Vec<u8>> {
    let bad = || Error::Corruption(format!("damaged page image in the WAL record at LSN {lsn}"));
    let mut out = Vec::with_capacity(page_size);
    let mut r = Reader {
        data: packed,
        pos: 0,
        lsn,
    };
    while r.pos < packed.len() {
        let literal = r.u32()?;
        out.extend_from_slice(r.take(literal)?);
        let zeros = r.u32()?;
        if out.len() + zeros > page_size {
            return Err(bad());
        }
        out.resize(out.len() + zeros, 0);
    }
    if out.len() != page_size {
        return Err(bad());
    }
    Ok(out)
}
