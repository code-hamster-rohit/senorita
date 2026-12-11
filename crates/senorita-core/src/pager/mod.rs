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

use std::fmt;
use std::io;
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::{Mutex, MutexGuard, PoisonError, RwLockReadGuard, RwLockWriteGuard};

use crate::error::{Error, Result};
use crate::vfs::{OpenMode, Vfs, VfsFile};

pub mod page;
mod pool;
#[cfg(test)]
mod tests;

pub use page::{DEFAULT_PAGE_SIZE, HEADER_SIZE, Lsn, PageId, PageType};
use page::{MAX_PAGE_SIZE, MIN_PAGE_SIZE};
pub use pool::PoolStats;
use pool::{Load, Pool};

/// Version of the on-disk page and meta format.
pub const FORMAT_VERSION: u32 = 1;
const MAGIC: &[u8; 8] = b"SENORITA";
/// Number of root page slots in the meta page (catalog, free-space map...).
pub const ROOT_SLOTS: usize = 8;
/// The first page id that holds data; 0 and 1 are the meta pages.
pub const FIRST_DATA_PAGE: PageId = 2;

/// Asked to make the WAL durable up to an LSN before a page with that LSN is
/// written (the write-ahead rule). Step 5 connects the real WAL.
pub trait LogSync: Send + Sync {
    fn flush_to(&self, lsn: Lsn) -> io::Result<()>;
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

/// Raw page I/O: what the buffer pool reads from and writes to.
pub(crate) struct Disk {
    file: Box<dyn VfsFile>,
    page_size: usize,
    log: Box<dyn LogSync>,
}

impl Disk {
    fn offset(&self, id: PageId) -> u64 {
        id * self.page_size as u64
    }

    pub(crate) fn read_page(&self, id: PageId, buf: &mut [u8]) -> Result<()> {
        match self.file.read_exact_at(buf, self.offset(id)) {
            Ok(()) => page::verify(buf, id),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Err(Error::Corruption(format!(
                "page {id} is past the end of the file"
            ))),
            Err(e) => Err(e.into()),
        }
    }

    /// Enforce the write-ahead rule, stamp the checksum, write the page.
    pub(crate) fn write_page(&self, id: PageId, buf: &mut [u8]) -> Result<()> {
        self.log.flush_to(page::lsn(buf))?;
        page::seal(buf, id);
        self.file.write_all_at(buf, self.offset(id))?;
        Ok(())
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
    fn encode(&self, page_size: usize, slot: PageId) -> Vec<u8> {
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
        page::seal(&mut buf, slot);
        buf
    }

    /// Decode a meta page read with page size `page_size` at `slot`.
    /// `Ok(None)` means "not a valid meta page at this size".
    fn decode(buf: &[u8], page_size: usize, slot: PageId) -> Result<Option<Self>> {
        let body = &buf[HEADER_SIZE..];
        if &body[M_MAGIC..M_MAGIC + 8] != MAGIC {
            return Ok(None);
        }
        let version = page::read_u32(body, M_VERSION);
        if version > FORMAT_VERSION {
            return Err(Error::Format(format!(
                "written by a newer Senorita (format version {version}; this build reads up to {FORMAT_VERSION})"
            )));
        }
        if page::verify(buf, slot).is_err()
            || page::page_type(buf) != Some(PageType::Meta)
            || page::read_u32(body, M_PAGE_SIZE) as usize != page_size
        {
            return Ok(None);
        }
        let mut roots = [0; ROOT_SLOTS];
        for (i, root) in roots.iter_mut().enumerate() {
            *root = page::read_u64(body, M_ROOTS + i * 8);
        }
        Ok(Some(Self {
            counter: page::read_u64(body, M_COUNTER),
            page_count: page::read_u64(body, M_PAGE_COUNT),
            free_head: page::read_u64(body, M_FREE_HEAD),
            free_count: page::read_u64(body, M_FREE_COUNT),
            checkpoint_lsn: page::read_u64(body, M_CHECKPOINT),
            roots,
        }))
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
    /// Create a new database file. Fails if `path` already exists.
    pub fn create(vfs: &dyn Vfs, path: &Path, options: PagerOptions) -> Result<Self> {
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
        file.write_all_at(&meta.encode(options.page_size, 0), 0)?;
        let older = Meta { counter: 0, ..meta };
        file.write_all_at(
            &older.encode(options.page_size, 1),
            options.page_size as u64,
        )?;
        file.sync_all()?;
        vfs.sync_dir(path.parent().unwrap_or_else(|| Path::new("")))?;
        Ok(Self::assemble(
            file,
            options.page_size,
            options.cache_pages,
            meta,
        ))
    }

    /// Open an existing database file.
    pub fn open(vfs: &dyn Vfs, path: &Path, options: PagerOptions) -> Result<Self> {
        let file = vfs.open(path, OpenMode::Open)?;
        let (page_size, meta) = Self::read_meta(file.as_ref())?;
        Ok(Self::assemble(file, page_size, options.cache_pages, meta))
    }

    fn assemble(file: Box<dyn VfsFile>, page_size: usize, cache_pages: usize, meta: Meta) -> Self {
        Self {
            disk: Disk {
                file,
                page_size,
                log: Box::new(NoLog),
            },
            pool: Pool::new(cache_pages, page_size),
            meta: Mutex::new(meta),
            flush_lock: Mutex::new(()),
        }
    }

    /// Find the newest valid meta page. The page size is not known yet, so
    /// try every legal size.
    fn read_meta(file: &dyn VfsFile) -> Result<(usize, Meta)> {
        let mut best: Option<(usize, Meta)> = None;
        let mut saw_magic = false;
        let mut size = MIN_PAGE_SIZE;
        while size <= MAX_PAGE_SIZE {
            let mut buf = vec![0u8; size];
            for slot in 0..2u64 {
                if file.read_exact_at(&mut buf, slot * size as u64).is_err() {
                    continue;
                }
                saw_magic |= &buf[HEADER_SIZE..HEADER_SIZE + 8] == MAGIC;
                if let Some(meta) = Meta::decode(&buf, size, slot)?
                    && best.is_none_or(|(_, b)| meta.counter > b.counter)
                {
                    best = Some((size, meta));
                }
            }
            size *= 2;
        }
        best.ok_or_else(|| {
            if saw_magic {
                Error::Corruption("both meta pages are corrupt".into())
            } else {
                Error::Format("not a Senorita database file".into())
            }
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

    /// Usable bytes per page after the header.
    #[must_use]
    pub fn body_size(&self) -> usize {
        self.disk.page_size - HEADER_SIZE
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
        let buf = snapshot.encode(self.disk.page_size, slot);
        self.disk.file.write_all_at(&buf, self.disk.offset(slot))?;
        self.disk.file.sync_data()?;
        Ok(())
    }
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
        &self.bytes()[HEADER_SIZE..]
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
        &self.bytes()[HEADER_SIZE..]
    }

    pub fn body_mut(&mut self) -> &mut [u8] {
        &mut self.guard_mut()[HEADER_SIZE..]
    }
}

impl Drop for PageMut<'_> {
    fn drop(&mut self) {
        self.guard.take();
        self.pager.pool.unpin(self.frame);
    }
}
