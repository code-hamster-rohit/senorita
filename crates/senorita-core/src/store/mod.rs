//! A durable page store: the pager plus the write-ahead log.
//!
//! ```text
//! <dir>/data.sdb      pages (pager)
//! <dir>/wal/*.wal     write-ahead log segments
//! ```
//!
//! Changes happen inside a [`WriteTxn`]. Committing writes **one** WAL record
//! holding every page the transaction changed, plus the pager's meta state,
//! and waits for it to be durable. Recovery applies those records in order.
//!
//! A page goes in whole the first time it changes after the redo point of the
//! last checkpoint, where replay starts; after that only the bytes that each
//! commit changed go in (M6 design, step 7; [`crate::pager::delta`]). So
//! replay meets every page whole before any change of it, and the whole page
//! also repairs a page torn by a crash while it was being written: no separate
//! torn-page mechanism is needed. Whole pages are zero-run compressed:
//! slotted pages are often half empty, and the empty half is zeros.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::crypto::KeyRing;
use crate::error::{Error, Result};
use crate::pager::{
    CheckpointStart, FIRST_DATA_PAGE, Lsn, MAX_PAGES, MetaState, PageId, Pager, PagerOptions,
    ROOT_SLOTS, Saved, delta, page,
};
use crate::vfs::Vfs;
use crate::wal::{
    Hold, KIND_COMMIT, Pending, Record, Replay, Wal, WalLog, WalOptions, WalRecovery,
};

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
/// The commit record's format: 2 (M6) logs changed bytes of pages; records
/// of format 1 hold every page whole, and are still read.
const COMMIT_FORMAT: u8 = 2;
const WHOLE_PAGES_FORMAT: u8 = 1;
/// How a page is in a record of format 2.
const PAGE_WHOLE: u8 = 0;
const PAGE_DELTA: u8 = 1;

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
    /// Held while a checkpoint that does not hold the writer mutex saves
    /// itself and deletes old log ([`Store::finish_checkpoint`]), and while a
    /// copy starts ([`Store::start_copy`]): a copy never begins in between.
    saving: Mutex<()>,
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

    /// Open an existing store ([`Store::recover`]), and checkpoint, so that it
    /// starts clean.
    pub fn open(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        options: StoreOptions,
        keys: Arc<KeyRing>,
    ) -> Result<(Self, Recovery)> {
        let (store, report) = Self::recover(vfs, dir, DATA_FILE, options, keys, &mut |_, _| false)?;
        store.checkpoint()?;
        Ok((store, report))
    }

    /// Open an existing store whose data file is `file`, and replay the log
    /// from the last checkpoint on. For going back in time, only up to the
    /// first commit that `stop` says yes to (given its LSN and what it makes
    /// of the meta state); what follows is erased.
    ///
    /// The changes are in memory and in the log then. The caller checkpoints;
    /// if that fails, on a full disk for instance, the store works all the
    /// same.
    pub fn recover(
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
            saving: Mutex::new(()),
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
        lock_unpoisoned(&self.writer)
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
    /// drop the WAL segments recovery no longer needs, if that is possible
    /// ([`Wal::undeleted`]).
    ///
    /// Holding the writer mutex keeps appends out meanwhile, which
    /// [`Wal::remove_segments_before`] needs: transactions that appended
    /// earlier may still be syncing ([`WriteTxn::append`]).
    pub fn checkpoint(&self) -> Result<()> {
        let _guard = self.writer_lock();
        let lsn = self.wal.next_lsn();
        self.pager.set_checkpoint_lsn(lsn);
        self.pager.flush()?;
        if !self.is_copied() {
            self.pager.trim()?;
        }
        self.wal.remove_segments_before(lsn)
    }

    /// Begin a checkpoint at the end of the log ([`Pager::begin_checkpoint`]).
    /// The caller holds the engine's latch alone. Then: make the log durable
    /// up to [`CheckpointStart::redo_lsn`], write the pages
    /// ([`Pager::checkpoint_copy`], [`Pager::checkpoint_write`]), and
    /// [`Store::finish_checkpoint`]. Unlike [`Store::checkpoint`], none of it
    /// needs the writer mutex, so commits go on meanwhile (M7 design, step 1).
    /// But no other checkpoint may run from here to the end: it would write
    /// newer versions of the pages, and the copies would then replace them.
    pub fn begin_checkpoint(&self) -> Result<CheckpointStart> {
        self.pager.begin_checkpoint(self.wal.next_lsn())
    }

    /// Save a checkpoint whose pages were written, then delete the log that
    /// recovery no longer needs.
    ///
    /// A page that was dirty when the checkpoint began and changed after it
    /// was not written, unless it is new: only the log has it, whole from its
    /// first change after the redo point on. So the log is made durable to its
    /// end before the meta page names that point. Otherwise a crash could lose
    /// that change, and with it the page as the redo point left it.
    pub fn finish_checkpoint(&self, start: &CheckpointStart) -> Result<()> {
        self.wal.sync(self.wal.next_lsn())?;
        let _saving = lock_unpoisoned(&self.saving);
        self.pager.save_checkpoint(start)?;
        self.wal.remove_segments_ending_before(start.redo_lsn())
    }

    /// Whether a copy is being made ([`Store::start_copy`]).
    #[must_use]
    pub fn is_copied(&self) -> bool {
        self.copies.load(Ordering::Acquire) > 0
    }

    /// Start to copy the store while it is in use. The pages that the last
    /// checkpoint saved and the log from there on make a copy that recovers
    /// to the moment where that log ends.
    pub fn start_copy(&self) -> Result<Copying> {
        // No checkpoint in between: neither one that saves itself now, nor
        // one that holds the writer mutex.
        let _saving = lock_unpoisoned(&self.saving);
        let _guard = self.writer_lock();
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

fn lock_unpoisoned<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The open write transaction. Dropping it without committing rolls it back.
pub struct WriteTxn<'a> {
    store: &'a Store,
    _guard: MutexGuard<'a, ()>,
    done: bool,
}

impl<'a> WriteTxn<'a> {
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
        let result =
            encode_commit(pager).and_then(|payload| self.store.wal.append(KIND_COMMIT, &payload));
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

    /// [`WriteTxn::append`], but the record is only placed ([`Wal::place`]):
    /// the caller writes it with [`Pending::write`] once it has let its own
    /// locks go, so that a slow write holds up nobody else (M7 design, step
    /// 1b). The changes stay from now on: if that write fails, the log refuses
    /// all work until the store is opened again and recovered.
    pub fn place(mut self) -> Result<Pending<'a>> {
        self.done = true;
        let store = self.store;
        let pager = &store.pager;
        let result =
            encode_commit(pager).and_then(|payload| store.wal.place(KIND_COMMIT, &payload));
        match result {
            Ok(pending) => {
                pager.end_batch(Some(pending.lsn()));
                Ok(pending)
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
        let result =
            encode_commit(pager).and_then(|payload| self.store.wal.commit(KIND_COMMIT, &payload));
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
// | u32 page count n | n x page      (nothing after the last page)
//
// format 2 page: u64 page id | u8 PAGE_WHOLE | u32 length | zero-run packed page
//                u64 page id | u8 PAGE_DELTA | u32 base crc | u32 length | runs
// format 1 page: u64 page id | u32 length | zero-run packed page

fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}

fn put_u32(out: &mut Vec<u8>, v: usize) -> Result<()> {
    let v = u32::try_from(v)
        .map_err(|_| Error::InvalidArgument("commit record field too large".into()))?;
    out.extend_from_slice(&v.to_le_bytes());
    Ok(())
}

/// A page in a commit record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum PageChange {
    /// The page whole, zero-run packed ([`unpack_image`] makes it a page).
    Whole(Vec<u8>),
    /// The runs of bytes that changed ([`delta`]), and the checksum of the
    /// version they were made to.
    Delta { base_crc: u32, runs: Vec<u8> },
}

/// The commit record of the pager's open batch.
fn encode_commit(pager: &Pager) -> Result<Vec<u8>> {
    let redo = pager.redo_lsn();
    let page_size = pager.page_size();
    let mut pages = Vec::new();
    let mut count = 0usize;
    let meta = pager.batch_changes(&mut |id, before, now| {
        count += 1;
        put_u64(&mut pages, id);
        // Changed since the redo point: replay meets the page whole before.
        let base = page::lsn(before);
        if base != 0 && base >= redo {
            let start = pages.len();
            pages.push(PAGE_DELTA);
            pages.extend_from_slice(&delta::base_crc(before).to_le_bytes());
            pages.extend_from_slice(&[0; 4]); // the length, below
            delta::diff(before, now, &mut pages);
            let length = pages.len() - start - 9;
            if length <= page_size / 2 {
                let at = start + 5;
                put_u32_at(&mut pages, at, length)?;
                return Ok(());
            }
            pages.truncate(start); // most of the page changed: log it whole
        }
        pages.push(PAGE_WHOLE);
        let packed = compress_zeros(now)?;
        put_u32(&mut pages, packed.len())?;
        pages.extend_from_slice(&packed);
        Ok(())
    })?;
    let mut out = Vec::with_capacity(128 + pages.len());
    out.push(COMMIT_FORMAT);
    put_u64(&mut out, meta.page_count);
    put_u64(&mut out, meta.free_head);
    put_u64(&mut out, meta.free_count);
    for root in meta.roots {
        put_u64(&mut out, root);
    }
    put_u32(&mut out, count)?;
    out.extend_from_slice(&pages);
    Ok(out)
}

fn put_u32_at(out: &mut [u8], at: usize, v: usize) -> Result<()> {
    let v = u32::try_from(v)
        .map_err(|_| Error::InvalidArgument("commit record field too large".into()))?;
    out[at..at + 4].copy_from_slice(&v.to_le_bytes());
    Ok(())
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

/// The pages of a commit record, as they are in it. For salvage, which
/// rebuilds pages from the log.
pub(crate) fn page_changes(record: &Record) -> Result<Vec<(PageId, PageChange)>> {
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

fn split_commit(record: &Record) -> Result<(MetaState, Vec<(PageId, PageChange)>)> {
    let mut r = Reader {
        data: &record.payload,
        pos: 0,
        lsn: record.lsn,
    };
    let format = r.take(1)?[0];
    if format != COMMIT_FORMAT && format != WHOLE_PAGES_FORMAT {
        return Err(Error::Format(format!(
            "unknown commit record format {format} at LSN {}",
            record.lsn
        )));
    }
    let page_count = r.u64()?;
    if !(FIRST_DATA_PAGE..=MAX_PAGES).contains(&page_count) {
        let what = if page_count > MAX_PAGES {
            "more than a file can have"
        } else {
            "fewer than any file has"
        };
        return Err(Error::Corruption(format!(
            "the WAL commit record at LSN {} counts {page_count} pages, {what}",
            record.lsn
        )));
    }
    let free_head = r.u64()?;
    let free_count = r.u64()?;
    let mut roots = [0; ROOT_SLOTS];
    for root in &mut roots {
        *root = r.u64()?;
    }
    let n = r.u32()?;
    let mut pages = Vec::with_capacity(n.min(1 << 16));
    for _ in 0..n {
        let id = r.u64()?;
        let how = if format == WHOLE_PAGES_FORMAT {
            PAGE_WHOLE
        } else {
            r.take(1)?[0]
        };
        let change = match how {
            PAGE_WHOLE => {
                let len = r.u32()?;
                PageChange::Whole(r.take(len)?.to_vec())
            }
            PAGE_DELTA => {
                let base_crc = u32::from_le_bytes(r.take(4)?.try_into().expect("4 bytes"));
                let len = r.u32()?;
                PageChange::Delta {
                    base_crc,
                    runs: r.take(len)?.to_vec(),
                }
            }
            other => {
                return Err(Error::Corruption(format!(
                    "unknown kind of page {other} in the WAL record at LSN {}",
                    record.lsn
                )));
            }
        };
        pages.push((id, change));
    }
    if r.pos != r.data.len() {
        return Err(Error::Corruption(format!(
            "the WAL commit record at LSN {} goes on for {} bytes after its last page",
            record.lsn,
            r.data.len() - r.pos
        )));
    }
    Ok((
        MetaState {
            page_count,
            free_head,
            free_count,
            roots,
        },
        pages,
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
    let (meta, pages) = split_commit(record)?;
    if stop(record.lsn, &meta) {
        return Ok(Replay::Stop);
    }
    pager.set_meta_state(meta);
    for (id, change) in pages {
        match change {
            PageChange::Whole(packed) => {
                let image = expand_zeros(&packed, pager.page_size(), record.lsn)?;
                pager.restore_page(id, &image, record.lsn)?;
            }
            PageChange::Delta { base_crc, runs } => {
                pager.patch_page(id, base_crc, &runs, record.lsn)?;
            }
        }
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
