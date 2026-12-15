//! The pager: a database file as an array of fixed-size, checksummed pages,
//! cached in a buffer pool (readme section 8.4).
//!
//! Pages 0 and 1 are the two **meta pages**. Each save of the meta state
//! goes to the slot that does not hold the newest copy, with a higher
//! counter. On open, the valid meta page with the highest counter wins, so a
//! crash in the middle of a meta write falls back to the previous version.
//!
//! [`Pager::flush`] writes dirty pages, syncs, then writes and syncs the meta
//! page. Until the WAL exists (M1 step 5), changes made after the last flush
//! are lost in a crash, and a page overwritten in place can be torn; the WAL's
//! full page images fix that.
//!
//! Encryption happens here, between the buffer pool and the file: everything
//! above works on plain pages ([`Disk`]).

use std::fmt;
use std::io;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLockReadGuard, RwLockWriteGuard};

use crate::crypto::KeyRing;
use crate::error::{Error, Result};
use crate::vfs::{OpenMode, Vfs, VfsFile};

pub mod page;
mod pool;
#[cfg(test)]
mod tests;

pub use page::{DEFAULT_PAGE_SIZE, HEADER_SIZE, Lsn, PageId, PageType, TRAILER_SIZE};
use page::{MAX_PAGE_SIZE, MIN_PAGE_SIZE};
pub use pool::PoolStats;
use pool::{Load, Pool};

/// Version of the on-disk format. Version 2 (M3): every B+tree holds
/// multi-version keys, and root slot 1 holds the last commit timestamp.
/// Version 3 (M4): pages end with a trailer for encryption. Files of any other
/// version are refused.
pub const FORMAT_VERSION: u32 = 3;
const MAGIC: &[u8; 8] = b"SENORITA";
/// Number of root page slots in the meta page (catalog, free-space map...).
pub const ROOT_SLOTS: usize = 8;
/// The first page id that holds data; 0 and 1 are the meta pages.
pub const FIRST_DATA_PAGE: PageId = 2;

/// Asked to make the WAL durable up to an LSN before a page with that LSN is
/// written (the write-ahead rule).
pub trait LogSync: Send + Sync {
    fn flush_to(&self, lsn: Lsn) -> io::Result<()>;

    /// Everything before this LSN is durable already: a page with an older
    /// LSN can be written without waiting for a sync. Eviction prefers such
    /// pages. The default, for logs that never wait, is everything.
    fn durable_lsn(&self) -> Lsn {
        Lsn::MAX
    }
}

/// For a pager without a WAL: nothing to wait for.
#[derive(Debug, Default)]
pub struct NoLog;

impl LogSync for NoLog {
    fn flush_to(&self, _lsn: Lsn) -> io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
pub struct PagerOptions {
    /// Page size for a new file; ignored when opening (the file decides).
    pub page_size: usize,
    /// Buffer pool size, in pages.
    pub cache_pages: usize,
}

impl Default for PagerOptions {
    fn default() -> Self {
        Self {
            page_size: DEFAULT_PAGE_SIZE,
            cache_pages: 1024,
        }
    }
}

/// Raw page I/O: what the buffer pool reads from and writes to. Pages are
/// encrypted on the way out and decrypted on the way in.
pub(crate) struct Disk {
    file: Box<dyn VfsFile>,
    page_size: usize,
    log: Box<dyn LogSync>,
    keys: Arc<KeyRing>,
}

impl Disk {
    fn offset(&self, id: PageId) -> u64 {
        id * self.page_size as u64
    }

    pub(crate) fn read_page(&self, id: PageId, buf: &mut [u8]) -> Result<()> {
        match self.file.read_exact_at(buf, self.offset(id)) {
            Ok(()) => page::open(buf, id, &self.keys),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Err(Error::Corruption(format!(
                "page {id} is past the end of the file"
            ))),
            Err(e) => Err(e.into()),
        }
    }

    /// Everything before this LSN is durable in the log ([`LogSync::durable_lsn`]).
    pub(crate) fn durable_lsn(&self) -> Lsn {
        self.log.durable_lsn()
    }

    /// Enforce the write-ahead rule, then write the page.
    pub(crate) fn write_page(&self, id: PageId, buf: &mut [u8]) -> Result<()> {
        self.log.flush_to(page::lsn(buf))?;
        self.put(id, buf)
    }

    /// Finish the page ([`page::seal`]) and write it.
    fn put(&self, id: PageId, buf: &mut [u8]) -> Result<()> {
        page::set_id(buf, id);
        // Always a copy: the page in memory must stay readable. Looking first
        // whether there is a key would not do, as one can appear at any moment
        // (`Engine::enable_encryption`).
        let mut sealed = buf.to_vec();
        page::seal(&mut sealed, id, &self.keys)?;
        self.file.write_all_at(&sealed, self.offset(id))?;
        Ok(())
    }

    /// The data key that protects page `id` on disk; 0 for none. Reads only
    /// the end of the page, and checks nothing.
    pub(crate) fn key_of(&self, id: PageId) -> Result<u32> {
        let mut trailer = [0; TRAILER_SIZE];
        let at = self.offset(id + 1) - TRAILER_SIZE as u64;
        self.file.read_exact_at(&mut trailer, at)?;
        Ok(page::stamp(&trailer).key)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Meta {
    counter: u64,
    page_count: u64,
    free_head: PageId,
    free_count: u64,
    checkpoint_lsn: Lsn,
    roots: [PageId; ROOT_SLOTS],
}

// Meta body layout (offsets from the start of the body).
const M_MAGIC: usize = 0;
const M_VERSION: usize = 8;
const M_PAGE_SIZE: usize = 12;
const M_COUNTER: usize = 16;
const M_PAGE_COUNT: usize = 24;
const M_FREE_HEAD: usize = 32;
const M_FREE_COUNT: usize = 40;
const M_CHECKPOINT: usize = 48;
const M_ROOTS: usize = 56;

impl Meta {
    fn encode(&self, page_size: usize) -> Vec<u8> {
        let mut buf = vec![0u8; page_size];
        page::set_page_type(&mut buf, PageType::Meta);
        let body = &mut buf[HEADER_SIZE..];
        body[M_MAGIC..M_MAGIC + 8].copy_from_slice(MAGIC);
        page::write_u32(body, M_VERSION, FORMAT_VERSION);
        page::write_u32(
            body,
            M_PAGE_SIZE,
            u32::try_from(page_size).expect("page size fits in u32"),
        );
        page::write_u64(body, M_COUNTER, self.counter);
        page::write_u64(body, M_PAGE_COUNT, self.page_count);
        page::write_u64(body, M_FREE_HEAD, self.free_head);
        page::write_u64(body, M_FREE_COUNT, self.free_count);
        page::write_u64(body, M_CHECKPOINT, self.checkpoint_lsn);
        for (i, root) in self.roots.iter().enumerate() {
            page::write_u64(body, M_ROOTS + i * 8, *root);
        }
        buf
    }

    /// Refuse a file of another format version. Its checksums or encryption
    /// may differ, so this looks at a page that did not pass the checks too.
    fn check_version(buf: &[u8]) -> Result<()> {
        let body = &buf[HEADER_SIZE..];
        let version = page::read_u32(body, M_VERSION);
        if version > FORMAT_VERSION {
            return Err(Error::Format(format!(
                "written by a newer Senorita (format version {version}; this build reads up to {FORMAT_VERSION})"
            )));
        }
        if version < FORMAT_VERSION {
            return Err(Error::Format(format!(
                "written by an older Senorita build (format version {version}; this build reads \
                 only version {FORMAT_VERSION}). Export the data with the build that wrote it \
                 (NDJSON), then import it into a new cluster with this one"
            )));
        }
        Ok(())
    }

    /// Decode a meta page that passed the checks of [`page::open`]. `None`
    /// means "not a meta page at this page size".
    fn decode(buf: &[u8], page_size: usize) -> Option<Self> {
        let body = &buf[HEADER_SIZE..];
        if &body[M_MAGIC..M_MAGIC + 8] != MAGIC
            || page::page_type(buf) != Some(PageType::Meta)
            || page::read_u32(body, M_PAGE_SIZE) as usize != page_size
        {
            return None;
        }
        let mut roots = [0; ROOT_SLOTS];
        for (i, root) in roots.iter_mut().enumerate() {
            *root = page::read_u64(body, M_ROOTS + i * 8);
        }
        Some(Self {
            counter: page::read_u64(body, M_COUNTER),
            page_count: page::read_u64(body, M_PAGE_COUNT),
            free_head: page::read_u64(body, M_FREE_HEAD),
            free_count: page::read_u64(body, M_FREE_COUNT),
            checkpoint_lsn: page::read_u64(body, M_CHECKPOINT),
            roots,
        })
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// A database file of checksummed pages behind a buffer pool. Thread-safe.
///
/// A thread must not hold a [`PageMut`] while it reads or writes the same
/// page again, or while it calls [`Pager::flush`]: both wait for that page's
/// lock and would deadlock.
pub struct Pager {
    disk: Disk,
    pool: Pool,
    meta: Mutex<Meta>,
    flush_lock: Mutex<()>,
    batch: Mutex<Batch>,
}

/// The part of the meta state that a commit changes and the WAL records.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MetaState {
    pub page_count: u64,
    pub free_head: PageId,
    pub free_count: u64,
    pub roots: [PageId; ROOT_SLOTS],
}

/// Full page images, as carried by a WAL commit record.
pub type PageImages = Vec<(PageId, Vec<u8>)>;

/// A page changed by the open batch: its frame (kept pinned, so it cannot be
/// evicted before commit) and its contents before the batch touched it.
struct Touched {
    frame: usize,
    pre_image: Box<[u8]>,
    was_dirty: bool,
}

#[derive(Default)]
struct Batch {
    active: bool,
    meta_before: Option<MetaState>,
    pages: std::collections::BTreeMap<PageId, Touched>,
}

impl fmt::Debug for Pager {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pager")
            .field("page_size", &self.disk.page_size)
            .field("page_count", &self.page_count())
            .field("cache_pages", &self.pool.capacity())
            .finish_non_exhaustive()
    }
}

impl Pager {
    /// Create a new database file, not encrypted. Fails if `path` already exists.
    pub fn create(vfs: &dyn Vfs, path: &Path, options: PagerOptions) -> Result<Self> {
        Self::create_with_keys(vfs, path, options, KeyRing::new(None))
    }

    /// Create a new database file whose pages `keys` encrypts.
    pub fn create_with_keys(
        vfs: &dyn Vfs,
        path: &Path,
        options: PagerOptions,
        keys: Arc<KeyRing>,
    ) -> Result<Self> {
        page::validate_page_size(options.page_size)?;
        let file = vfs.open(path, OpenMode::CreateNew)?;
        let meta = Meta {
            counter: 1,
            page_count: FIRST_DATA_PAGE,
            free_head: 0,
            free_count: 0,
            checkpoint_lsn: 0,
            roots: [0; ROOT_SLOTS],
        };
        let disk = Disk {
            file,
            page_size: options.page_size,
            log: Box::new(NoLog),
            keys,
        };
        disk.put(0, &mut meta.encode(options.page_size))?;
        let older = Meta { counter: 0, ..meta };
        disk.put(1, &mut older.encode(options.page_size))?;
        disk.file.sync_all()?;
        vfs.sync_dir(path.parent().unwrap_or_else(|| Path::new("")))?;
        Ok(Self::assemble(disk, options.cache_pages, meta))
    }

    /// Open an existing database file that is not encrypted.
    pub fn open(vfs: &dyn Vfs, path: &Path, options: PagerOptions) -> Result<Self> {
        Self::open_with_keys(vfs, path, options, KeyRing::new(None))
    }

    /// Open an existing database file that `keys` decrypts.
    pub fn open_with_keys(
        vfs: &dyn Vfs,
        path: &Path,
        options: PagerOptions,
        keys: Arc<KeyRing>,
    ) -> Result<Self> {
        let file = vfs.open(path, OpenMode::Open)?;
        let (page_size, meta) = Self::read_meta(file.as_ref(), &keys)?;
        let disk = Disk {
            file,
            page_size,
            log: Box::new(NoLog),
            keys,
        };
        Ok(Self::assemble(disk, options.cache_pages, meta))
    }

    fn assemble(disk: Disk, cache_pages: usize, meta: Meta) -> Self {
        Self {
            pool: Pool::new(cache_pages, disk.page_size),
            disk,
            meta: Mutex::new(meta),
            flush_lock: Mutex::new(()),
            batch: Mutex::new(Batch::default()),
        }
    }

    /// Find the newest valid meta page. The page size is not known yet, so
    /// try every legal size.
    fn read_meta(file: &dyn VfsFile, keys: &KeyRing) -> Result<(usize, Meta)> {
        let mut best: Option<(usize, Meta)> = None;
        let mut saw_magic = false;
        // Why there is none, if a page says: one with the right checksum that
        // does not open (it is encrypted and the key is missing, or somebody
        // changed it), or one that seems to be of another version.
        let mut refused = None;
        let mut size = MIN_PAGE_SIZE;
        while size <= MAX_PAGE_SIZE {
            let mut buf = vec![0u8; size];
            for slot in 0..2u64 {
                if file.read_exact_at(&mut buf, slot * size as u64).is_err() {
                    continue;
                }
                let intact = page::check_crc(&buf, slot).is_ok();
                let encrypted = intact && page::stamp(&buf).key != 0;
                let opened = page::open(&mut buf, slot, keys);
                if &buf[HEADER_SIZE..HEADER_SIZE + 8] == MAGIC {
                    saw_magic = true;
                    if let Err(e) = Meta::check_version(&buf) {
                        if intact {
                            return Err(e);
                        }
                        // Or this page is damaged just there, and the other
                        // one is good.
                        refused = Some(e);
                        continue;
                    }
                }
                match opened {
                    Ok(()) => {
                        if let Some(meta) = Meta::decode(&buf, size)
                            && best.is_none_or(|(_, b)| meta.counter > b.counter)
                        {
                            best = Some((size, meta));
                        }
                    }
                    Err(_) if encrypted && keys.active_key() == 0 => {
                        refused = Some(Error::Key(
                            "this cluster is encrypted, but its key file (KEYS) is missing".into(),
                        ));
                    }
                    Err(e) if intact => refused = Some(e),
                    Err(_) => {} // damaged, or not this page size
                }
            }
            size *= 2;
        }
        best.ok_or_else(|| match refused {
            Some(e) => e,
            // With a key file beside it, it can only be a Senorita database.
            None if saw_magic || keys.active_key() != 0 => {
                Error::Corruption("both meta pages are corrupt".into())
            }
            None => Error::Format("not a Senorita database file".into()),
        })
    }

    /// Install the WAL hook used to enforce the write-ahead rule.
    #[must_use]
    pub fn with_log(mut self, log: Box<dyn LogSync>) -> Self {
        self.disk.log = log;
        self
    }

    #[must_use]
    pub fn page_size(&self) -> usize {
        self.disk.page_size
    }

    /// Usable bytes per page, between the header and the trailer.
    #[must_use]
    pub fn body_size(&self) -> usize {
        self.disk.page_size - HEADER_SIZE - TRAILER_SIZE
    }

    /// The data key that protects page `id` on disk ([`Disk::key_of`]).
    pub fn key_on_disk(&self, id: PageId) -> Result<u32> {
        self.disk.key_of(id)
    }

    /// Pages in use, including the two meta pages and free pages.
    #[must_use]
    pub fn page_count(&self) -> u64 {
        lock(&self.meta).page_count
    }

    #[must_use]
    pub fn free_count(&self) -> u64 {
        lock(&self.meta).free_count
    }

    #[must_use]
    pub fn root(&self, slot: usize) -> PageId {
        lock(&self.meta).roots[slot]
    }

    pub fn set_root(&self, slot: usize, page: PageId) {
        lock(&self.meta).roots[slot] = page;
    }

    #[must_use]
    pub fn checkpoint_lsn(&self) -> Lsn {
        lock(&self.meta).checkpoint_lsn
    }

    pub fn set_checkpoint_lsn(&self, lsn: Lsn) {
        lock(&self.meta).checkpoint_lsn = lsn;
    }

    #[must_use]
    pub fn stats(&self) -> PoolStats {
        self.pool.stats()
    }

    fn check_id(&self, id: PageId) -> Result<()> {
        let count = self.page_count();
        if id < FIRST_DATA_PAGE || id >= count {
            return Err(Error::InvalidArgument(format!(
                "page {id} is not a data page (valid: {FIRST_DATA_PAGE}..{count})"
            )));
        }
        Ok(())
    }

    /// Pin a page for reading.
    pub fn read(&self, id: PageId) -> Result<PageRef<'_>> {
        self.check_id(id)?;
        let frame = self.pool.pin(&self.disk, id, Load::FromDisk)?;
        let guard = self
            .pool
            .frame(frame)
            .data
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        Ok(PageRef {
            pager: self,
            frame,
            id,
            guard: Some(guard),
        })
    }

    /// Pin a page for writing. The page is marked dirty.
    pub fn write(&self, id: PageId) -> Result<PageMut<'_>> {
        self.check_id(id)?;
        let frame = self.pool.pin(&self.disk, id, Load::FromDisk)?;
        Ok(self.page_mut(frame, id))
    }

    fn page_mut(&self, frame: usize, id: PageId) -> PageMut<'_> {
        let f = self.pool.frame(frame);
        let guard = f.data.write().unwrap_or_else(PoisonError::into_inner);
        {
            let mut batch = lock(&self.batch);
            if batch.active && !batch.pages.contains_key(&id) {
                // First change in this batch: keep the page pinned until the
                // batch ends, and remember its contents for rollback.
                self.pool.pin_again(frame);
                batch.pages.insert(
                    id,
                    Touched {
                        frame,
                        pre_image: guard.clone(),
                        was_dirty: f.dirty.load(Ordering::Acquire),
                    },
                );
            }
        }
        f.dirty.store(true, Ordering::Release);
        PageMut {
            pager: self,
            frame,
            id,
            guard: Some(guard),
        }
    }

    /// Allocate a page of type `kind` with a zeroed body, reusing a free page
    /// when there is one.
    pub fn allocate(&self, kind: PageType) -> Result<PageMut<'_>> {
        let mut meta = lock(&self.meta);
        let (id, frame) = if meta.free_head == 0 {
            let id = meta.page_count;
            let frame = self.pool.pin(&self.disk, id, Load::Fresh)?;
            meta.page_count += 1;
            (id, frame)
        } else {
            let id = meta.free_head;
            let frame = self.pool.pin(&self.disk, id, Load::FromDisk)?;
            let next = {
                let data = self
                    .pool
                    .frame(frame)
                    .data
                    .read()
                    .unwrap_or_else(PoisonError::into_inner);
                if page::page_type(&data) != Some(PageType::Free) {
                    drop(data);
                    self.pool.unpin(frame);
                    return Err(Error::Corruption(format!(
                        "free list points at page {id}, which is not free"
                    )));
                }
                page::read_u64(&data, HEADER_SIZE)
            };
            meta.free_head = next;
            meta.free_count -= 1;
            (id, frame)
        };
        drop(meta);
        let mut page = self.page_mut(frame, id);
        page.guard_mut().fill(0);
        page.set_page_type(kind);
        Ok(page)
    }

    /// Return a page to the free list. Its contents are discarded.
    pub fn free(&self, id: PageId) -> Result<()> {
        self.check_id(id)?;
        let mut meta = lock(&self.meta);
        // Not `self.write(id)`: that locks `meta` again to check the id.
        let frame = self.pool.pin(&self.disk, id, Load::FromDisk)?;
        let mut page = self.page_mut(frame, id);
        if page.page_type() == PageType::Free {
            return Err(Error::InvalidArgument(format!("page {id} is already free")));
        }
        let lsn = page.lsn();
        page.guard_mut().fill(0);
        page.set_page_type(PageType::Free);
        page.set_lsn(lsn);
        page::write_u64(page.guard_mut(), HEADER_SIZE, meta.free_head);
        meta.free_head = id;
        meta.free_count += 1;
        Ok(())
    }

    /// Write every dirty page, sync, then save and sync the meta page.
    pub fn flush(&self) -> Result<()> {
        let _flushing = lock(&self.flush_lock);
        if lock(&self.batch).active {
            return Err(Error::InvalidArgument(
                "cannot flush while a batch is open: commit or roll it back first".into(),
            ));
        }
        for frame in self.pool.dirty_frames() {
            self.pool.write_back(&self.disk, frame)?;
        }
        self.disk.file.sync_data()?;
        let snapshot = {
            let mut meta = lock(&self.meta);
            meta.counter += 1;
            *meta
        };
        let slot = snapshot.counter % 2;
        self.disk
            .put(slot, &mut snapshot.encode(self.disk.page_size))?;
        self.disk.file.sync_data()?;
        Ok(())
    }
}

/// Batches: the unit of atomic change that the WAL commits (readme 8.5).
///
/// Between [`Pager::begin_batch`] and [`Pager::end_batch`], every page the
/// caller changes stays pinned, so an uncommitted change can never reach the
/// data file. The data file therefore only ever holds committed data, and
/// the WAL never needs undo records.
impl Pager {
    /// Start tracking changes. Only one batch can be open at a time.
    pub fn begin_batch(&self) -> Result<()> {
        // Lock order is meta -> batch (free() holds meta while it changes a
        // page), so read the meta state before taking the batch lock.
        let meta_before = self.meta_state();
        let mut batch = lock(&self.batch);
        if batch.active {
            return Err(Error::InvalidArgument("a batch is already open".into()));
        }
        batch.active = true;
        batch.meta_before = Some(meta_before);
        batch.pages.clear();
        Ok(())
    }

    /// The meta state and the current image of every page the open batch
    /// changed: the contents of the WAL commit record.
    pub fn batch_images(&self) -> Result<(MetaState, PageImages)> {
        let touched: Vec<(PageId, usize)> = {
            let batch = lock(&self.batch);
            if !batch.active {
                return Err(Error::InvalidArgument("no batch is open".into()));
            }
            batch.pages.iter().map(|(&id, t)| (id, t.frame)).collect()
        };
        let images = touched
            .into_iter()
            .map(|(id, frame)| {
                let data = self
                    .pool
                    .frame(frame)
                    .data
                    .read()
                    .unwrap_or_else(PoisonError::into_inner);
                (id, data.to_vec())
            })
            .collect();
        Ok((self.meta_state(), images))
    }

    /// Close the open batch.
    ///
    /// * `Some(lsn)`: committed at `lsn`. The pages keep their changes, get
    ///   `lsn` as their page LSN and may now be written back.
    /// * `None`: rolled back. Pages and meta state return to how they were.
    pub fn end_batch(&self, commit_lsn: Option<Lsn>) {
        let (pages, meta_before) = {
            let mut batch = lock(&self.batch);
            batch.active = false;
            (std::mem::take(&mut batch.pages), batch.meta_before.take())
        };
        for (_, touched) in pages {
            let frame = self.pool.frame(touched.frame);
            {
                let mut data = frame.data.write().unwrap_or_else(PoisonError::into_inner);
                match commit_lsn {
                    Some(lsn) => page::set_lsn(&mut data, lsn),
                    None => {
                        data.copy_from_slice(&touched.pre_image);
                        frame.dirty.store(touched.was_dirty, Ordering::Release);
                    }
                }
            }
            self.pool.unpin(touched.frame);
        }
        if commit_lsn.is_none()
            && let Some(meta) = meta_before
        {
            self.set_meta_state(meta);
        }
    }

    /// Pages changed by the open batch so far.
    #[must_use]
    pub fn batch_len(&self) -> usize {
        lock(&self.batch).pages.len()
    }

    #[must_use]
    pub fn meta_state(&self) -> MetaState {
        let meta = lock(&self.meta);
        MetaState {
            page_count: meta.page_count,
            free_head: meta.free_head,
            free_count: meta.free_count,
            roots: meta.roots,
        }
    }

    /// Recovery: adopt the meta state recorded in a WAL commit.
    pub fn set_meta_state(&self, state: MetaState) {
        let mut meta = lock(&self.meta);
        meta.page_count = state.page_count;
        meta.free_head = state.free_head;
        meta.free_count = state.free_count;
        meta.roots = state.roots;
    }

    /// Recovery: replace page `id` with an image from the WAL. The page on
    /// disk is never read, because it may be torn.
    pub fn restore_page(&self, id: PageId, image: &[u8], lsn: Lsn) -> Result<()> {
        if image.len() != self.disk.page_size {
            return Err(Error::Corruption(format!(
                "WAL image of page {id} has {} bytes, expected {}",
                image.len(),
                self.disk.page_size
            )));
        }
        self.check_id(id)?;
        let frame = self.pool.pin(&self.disk, id, Load::Fresh)?;
        let f = self.pool.frame(frame);
        {
            let mut data = f.data.write().unwrap_or_else(PoisonError::into_inner);
            data.copy_from_slice(image);
            page::set_lsn(&mut data, lsn);
        }
        f.dirty.store(true, Ordering::Release);
        self.pool.unpin(frame);
        Ok(())
    }
}

fn body_of(buf: &[u8]) -> &[u8] {
    &buf[HEADER_SIZE..buf.len() - TRAILER_SIZE]
}

/// A pinned page, readable. Several readers can hold the same page.
pub struct PageRef<'a> {
    pager: &'a Pager,
    frame: usize,
    id: PageId,
    guard: Option<RwLockReadGuard<'a, Box<[u8]>>>,
}

impl PageRef<'_> {
    fn bytes(&self) -> &[u8] {
        self.guard.as_ref().expect("guard held until drop")
    }

    #[must_use]
    pub fn id(&self) -> PageId {
        self.id
    }

    #[must_use]
    pub fn page_type(&self) -> PageType {
        page::page_type(self.bytes()).expect("verified when loaded")
    }

    #[must_use]
    pub fn lsn(&self) -> Lsn {
        page::lsn(self.bytes())
    }

    #[must_use]
    pub fn body(&self) -> &[u8] {
        body_of(self.bytes())
    }
}

impl Drop for PageRef<'_> {
    fn drop(&mut self) {
        self.guard.take();
        self.pager.pool.unpin(self.frame);
    }
}

/// A pinned page, writable and exclusive. Changes reach disk on the next
/// flush or eviction.
pub struct PageMut<'a> {
    pager: &'a Pager,
    frame: usize,
    id: PageId,
    guard: Option<RwLockWriteGuard<'a, Box<[u8]>>>,
}

impl PageMut<'_> {
    fn bytes(&self) -> &[u8] {
        self.guard.as_ref().expect("guard held until drop")
    }

    fn guard_mut(&mut self) -> &mut [u8] {
        self.guard.as_mut().expect("guard held until drop")
    }

    #[must_use]
    pub fn id(&self) -> PageId {
        self.id
    }

    #[must_use]
    pub fn page_type(&self) -> PageType {
        page::page_type(self.bytes()).unwrap_or(PageType::Raw)
    }

    pub fn set_page_type(&mut self, kind: PageType) {
        page::set_page_type(self.guard_mut(), kind);
    }

    #[must_use]
    pub fn lsn(&self) -> Lsn {
        page::lsn(self.bytes())
    }

    /// Record the WAL position of the change being made to this page.
    pub fn set_lsn(&mut self, lsn: Lsn) {
        page::set_lsn(self.guard_mut(), lsn);
    }

    #[must_use]
    pub fn body(&self) -> &[u8] {
        body_of(self.bytes())
    }

    pub fn body_mut(&mut self) -> &mut [u8] {
        let buf = self.guard_mut();
        let end = buf.len() - TRAILER_SIZE;
        &mut buf[HEADER_SIZE..end]
    }
}

impl Drop for PageMut<'_> {
    fn drop(&mut self) {
        self.guard.take();
        self.pager.pool.unpin(self.frame);
    }
}
