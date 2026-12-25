//! The pager: a database file as an array of fixed-size, checksummed pages,
//! cached in a buffer pool (plan section 8.4).
//!
//! Pages 0 and 1 are the two **meta pages**. Each save of the meta state
//! goes to the slot that does not hold the newest copy, with a higher
//! counter. On open, the valid meta page with the highest counter wins, so a
//! crash in the middle of a meta write falls back to the previous version.
//!
//! [`Pager::flush`] writes dirty pages, syncs, then writes and syncs the meta
//! page. A checkpoint does the same in steps ([`Pager::begin_checkpoint`]).
//! What changed since the last one is only in the log, and a page overwritten
//! in place can be torn by a crash; the log has it whole.
//!
//! Encryption happens here, between the buffer pool and the file: everything
//! above works on plain pages ([`Disk`]).
//!
//! **A failed sync is fatal** ([`Pager::failure`]): afterwards the operating
//! system may take pages for written that are not, so a second flush could
//! report success, and the log that can still repair those pages would be
//! deleted. Nothing is flushed any more until the file is opened again. Until
//! then, the disk may also have an old version of such a page, whole and with a
//! good checksum. The pager knows which one it should have ([`Unsynced`]), and
//! takes no other.

use std::cell::Cell;
use std::collections::HashMap;
use std::fmt;
use std::io;
use std::marker::PhantomData;
use std::mem;
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLockReadGuard, RwLockWriteGuard};
use std::time::Duration;

use crate::crypto::{KeyRing, random};
use crate::error::{Error, Result};
use crate::vfs::{OpenMode, Vfs, VfsFile, unreadable};

pub(crate) mod delta;
pub mod page;
mod pool;
mod space;
#[cfg(test)]
mod tests;

pub use page::{DEFAULT_PAGE_SIZE, HEADER_SIZE, Lsn, PageId, PageType, TRAILER_SIZE};
use page::{MAX_PAGE_SIZE, MIN_PAGE_SIZE};
pub use pool::PoolStats;
use pool::{ByPage, Load, Pool, Writing};
pub use space::PageMap;
use space::{Count, Mode, Space};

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
/// More pages than a file can have, because a position in one is below 2^63.
/// A larger count is false, however good its checksum.
pub const MAX_PAGES: u64 = (1 << 63) / MAX_PAGE_SIZE as u64;
/// Root slot that says (1) that free pages exist which the free list does not
/// have: a compaction took the list apart ([`Pager::unlist_free_pages`]).
pub const SPACE_SLOT: usize = 3;

/// Says which copies of a file belong together. A restored file gets a new one.
pub type History = [u8; 16];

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

thread_local! {
    /// How many [`CacheOnly`] this thread has.
    static CACHE_ONLY: Cell<u32> = const { Cell::new(0) };
}

/// While it lives, its thread does not wait for the disk: reading a page that
/// is not in the cache is [`Error::NotInCache`].
pub(crate) struct CacheOnly(PhantomData<*const ()>); // it cannot leave the thread

impl CacheOnly {
    pub(crate) fn new() -> Self {
        CACHE_ONLY.set(CACHE_ONLY.get() + 1);
        Self(PhantomData)
    }

    /// Whether this thread has one.
    fn here() -> bool {
        CACHE_ONLY.get() > 0
    }
}

impl Drop for CacheOnly {
    fn drop(&mut self) {
        CACHE_ONLY.set(CACHE_ONLY.get() - 1);
    }
}

/// Threads that can read pages from the disk at the same time.
const READERS: usize = 8;

/// Raw page I/O: what the buffer pool reads from and writes to. Pages are
/// encrypted on the way out and decrypted on the way in.
///
/// The system does one thing at a time with a file handle. So a sync, a third
/// of a second for 64 MiB of changed pages, would hold up every read and write
/// through its handle: each kind has its own (M7 design, step 8).
pub(crate) struct Disk {
    readers: Vec<Box<dyn VfsFile>>,
    /// The reader whose turn it is, counted on and on.
    turn: AtomicUsize,
    writer: Box<dyn VfsFile>,
    syncer: Box<dyn VfsFile>,
    page_size: usize,
    log: Box<dyn LogSync>,
    keys: Arc<KeyRing>,
    unsynced: Mutex<Unsynced>,
    /// One sync at a time.
    syncing: Mutex<()>,
    /// The failed sync, or the lost write, after which nothing is flushed any
    /// more.
    failed: Mutex<Option<String>>,
}

/// The pages that were written since the last sync, each with its LSN at that
/// time: until a sync succeeds, the system may drop what it was given. They
/// are no more than the log since the last checkpoint has.
#[derive(Default)]
struct Unsynced {
    pages: HashMap<PageId, Lsn, ByPage>,
    /// Those from before the sync began that is under way, or that failed.
    before_sync: HashMap<PageId, Lsn, ByPage>,
}

impl Unsynced {
    fn lsn(&self, id: PageId) -> Option<Lsn> {
        let newest = self.pages.get(&id);
        newest.or_else(|| self.before_sync.get(&id)).copied()
    }

    /// `before_sync` is empty, because the last sync succeeded. Both keep the
    /// room that they have, so as not to grow anew each time.
    fn begin_sync(&mut self) {
        mem::swap(&mut self.pages, &mut self.before_sync);
    }
}

impl Disk {
    /// For the file at `path`, which `writer` has open.
    fn new(
        vfs: &dyn Vfs,
        path: &Path,
        writer: Box<dyn VfsFile>,
        page_size: usize,
        keys: Arc<KeyRing>,
    ) -> Result<Self> {
        let readers: io::Result<_> = (0..READERS)
            .map(|_| vfs.open(path, OpenMode::Open))
            .collect();
        Ok(Self {
            readers: readers?,
            turn: AtomicUsize::new(0),
            writer,
            syncer: vfs.open(path, OpenMode::Open)?,
            page_size,
            log: Box::new(NoLog),
            keys,
            unsynced: Mutex::default(),
            syncing: Mutex::new(()),
            failed: Mutex::new(None),
        })
    }

    fn offset(&self, id: PageId) -> u64 {
        id * self.page_size as u64
    }

    fn reader(&self) -> &dyn VfsFile {
        let turn = self.turn.fetch_add(1, Ordering::Relaxed);
        self.readers[turn % self.readers.len()].as_ref()
    }

    pub(crate) fn read_page(&self, id: PageId, buf: &mut [u8]) -> Result<()> {
        // Nobody writes the page meanwhile: it is not in the cache yet.
        let written = lock(&self.unsynced).lsn(id);
        let result = match self.reader().read_exact_at(buf, self.offset(id)) {
            Ok(()) => page::open(buf, id, &self.keys),
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => Err(Error::Corruption(format!(
                "page {id} is past the end of the file"
            ))),
            Err(e) => Err(unreadable(e, format_args!("page {id}"))),
        };
        match (&result, written) {
            (Ok(()), Some(lsn)) if page::lsn(buf) != lsn => Err(self.lost_write(id)),
            (Err(Error::Corruption(_)), Some(_)) => Err(self.lost_write(id)),
            _ => result,
        }
    }

    /// The disk does not have page `id` as it was written since the last sync.
    /// That is no damage: the log has the page, so the next recovery makes it
    /// again, unless a checkpoint went through now.
    fn lost_write(&self, id: PageId) -> Error {
        self.fail(&format!(
            "page {id} was written, but the disk does not have it"
        ))
    }

    /// From now on, nothing is flushed any more.
    fn fail(&self, what: &str) -> Error {
        let why = format!(
            "{what}; there are no more checkpoints until the database is reopened, which \
             recovers the data file from the log"
        );
        lock(&self.failed).get_or_insert_with(|| why.clone());
        Error::Io(io::Error::other(why))
    }

    /// An error once something failed.
    fn usable(&self) -> Result<()> {
        match &*lock(&self.failed) {
            Some(why) => Err(Error::Io(io::Error::other(why.clone()))),
            None => Ok(()),
        }
    }

    /// Make everything durable that was written before.
    fn sync(&self) -> Result<()> {
        let _one_at_a_time = lock(&self.syncing);
        self.usable()?;
        lock(&self.unsynced).begin_sync();
        if let Err(e) = self.syncer.sync_data() {
            return Err(self.fail(&format!("a sync of the data file failed ({e})")));
        }
        // Whatever the system says: somebody may have read meanwhile that a
        // write was lost.
        self.usable()?;
        lock(&self.unsynced).before_sync.clear();
        Ok(())
    }

    /// Everything before this LSN is durable in the log ([`LogSync::durable_lsn`]).
    pub(crate) fn durable_lsn(&self) -> Lsn {
        self.log.durable_lsn()
    }

    /// Enforce the write-ahead rule, then write a copy of the page.
    pub(crate) fn write_page(&self, id: PageId, copy: Vec<u8>) -> Result<()> {
        debug_assert_eq!(page::read_u64(&copy, 8), id, "a page has its id");
        let lsn = page::lsn(&copy);
        self.log.flush_to(lsn)?;
        self.put(id, copy)?;
        // After the write, so that no sync that begins between the two is
        // taken for one that has it.
        lock(&self.unsynced).pages.insert(id, lsn);
        Ok(())
    }

    /// Finish a page for the disk ([`page::seal`]), and write it. Always a
    /// copy, since the page in memory must stay readable. Looking first
    /// whether there is a key would not do, as one can appear at any moment
    /// (`Engine::enable_encryption`).
    fn put(&self, id: PageId, mut copy: Vec<u8>) -> Result<()> {
        page::set_id(&mut copy, id);
        page::seal(&mut copy, id, &self.keys)?;
        self.writer.write_all_at(&copy, self.offset(id))?;
        Ok(())
    }

    /// The data key that protects page `id` on disk; 0 for none. Reads only
    /// the end of the page, and checks nothing.
    pub(crate) fn key_of(&self, id: PageId) -> Result<u32> {
        let mut trailer = [0; TRAILER_SIZE];
        let at = self.offset(id + 1) - TRAILER_SIZE as u64;
        self.reader()
            .read_exact_at(&mut trailer, at)
            .map_err(|e| unreadable(e, format_args!("page {id}")))?;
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
    history: History,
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
const M_HISTORY: usize = M_ROOTS + 8 * ROOT_SLOTS; // zero before M5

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
        body[M_HISTORY..][..16].copy_from_slice(&self.history);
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
        let page_count = page::read_u64(body, M_PAGE_COUNT);
        if !(FIRST_DATA_PAGE..=MAX_PAGES).contains(&page_count) {
            return None;
        }
        let mut roots = [0; ROOT_SLOTS];
        for (i, root) in roots.iter_mut().enumerate() {
            *root = page::read_u64(body, M_ROOTS + i * 8);
        }
        Some(Self {
            counter: page::read_u64(body, M_COUNTER),
            page_count,
            free_head: page::read_u64(body, M_FREE_HEAD),
            free_count: page::read_u64(body, M_FREE_COUNT),
            checkpoint_lsn: page::read_u64(body, M_CHECKPOINT),
            roots,
            history: body[M_HISTORY..][..16].try_into().expect("16 bytes"),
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
    /// Held for moments only, never while a page is read or written: every
    /// reader of a root wants it.
    meta: Mutex<Meta>,
    /// The page count of `meta`: every access to a page asks for it.
    page_count: AtomicU64,
    /// Pages are allocated and freed one at a time.
    allocating: Mutex<()>,
    /// The newest meta page on the disk: where recovery would start.
    saved: Mutex<Meta>,
    space: Mutex<Space>,
    /// The file may be longer than its pages ([`Pager::trim`]).
    excess: AtomicBool,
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

/// What [`Pager::batch_changes`] calls for each page that the open batch
/// changed: with its id, its contents before the batch, and now.
pub type EachChange<'a> = dyn FnMut(PageId, &[u8], &[u8]) -> Result<()> + 'a;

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
    /// The memory of earlier pre-images, up to [`SPARE_IMAGES`]: to get that of
    /// a page from the heap, and give it back, takes longer than to fill it.
    spare: Vec<Box<[u8]>>,
}

const SPARE_IMAGES: usize = 64;

impl Batch {
    /// A copy of `page`.
    fn image_of(&mut self, page: &[u8]) -> Box<[u8]> {
        match self.spare.pop() {
            Some(mut image) => {
                image.copy_from_slice(page);
                image
            }
            None => page.into(),
        }
    }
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
            history: random()?,
        };
        let disk = Disk::new(vfs, path, file, options.page_size, keys)?;
        disk.put(0, meta.encode(options.page_size))?;
        let older = Meta { counter: 0, ..meta };
        disk.put(1, older.encode(options.page_size))?;
        disk.syncer.sync_all()?;
        vfs.sync_dir(path.parent().unwrap_or_else(|| Path::new("")))?;
        Self::assemble(disk, options.cache_pages, meta)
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
        let (page_size, mut meta) = Self::read_meta(file.as_ref(), &keys)?;
        if meta.history == History::default() {
            meta.history = random()?; // stored with the next flush
        }
        let disk = Disk::new(vfs, path, file, page_size, keys)?;
        Self::assemble(disk, options.cache_pages, meta)
    }

    fn assemble(disk: Disk, cache_pages: usize, meta: Meta) -> Result<Self> {
        Ok(Self {
            pool: Pool::new(cache_pages, disk.page_size)?,
            disk,
            meta: Mutex::new(meta),
            page_count: AtomicU64::new(meta.page_count),
            allocating: Mutex::new(()),
            saved: Mutex::new(meta),
            space: Mutex::new(Space::default()),
            excess: AtomicBool::new(false),
            flush_lock: Mutex::new(()),
            batch: Mutex::new(Batch::default()),
        })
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
                match file.read_exact_at(&mut buf, slot * size as u64) {
                    Ok(()) => {}
                    Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => continue,
                    Err(e) => {
                        // Unless the other one is good.
                        refused = Some(unreadable(e, format_args!("page {slot}")));
                        continue;
                    }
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

    /// The page size and the roots of a file, if it has a good meta page. For
    /// salvage.
    pub(crate) fn probe(file: &dyn VfsFile, keys: &KeyRing) -> Option<(usize, [PageId; 8])> {
        let (size, meta) = Self::read_meta(file, keys).ok()?;
        Some((size, meta.roots))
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

    /// The bytes of all the pages that the cache holds at most.
    #[must_use]
    pub fn cache_size(&self) -> usize {
        self.pool.capacity() * self.disk.page_size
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
        self.page_count.load(Ordering::Acquire)
    }

    fn set_page_count(&self, meta: &mut Meta, count: u64) {
        meta.page_count = count;
        self.page_count.store(count, Ordering::Release);
    }

    #[must_use]
    pub fn free_count(&self) -> u64 {
        let meta = *lock(&self.meta);
        let space = lock(&self.space);
        if space.mode == Mode::Mapped {
            meta.page_count.saturating_sub(space.used.map.len())
        } else {
            meta.free_count
        }
    }

    #[must_use]
    pub fn root(&self, slot: usize) -> PageId {
        lock(&self.meta).roots[slot]
    }

    pub fn set_root(&self, slot: usize, page: PageId) {
        lock(&self.meta).roots[slot] = page;
    }

    /// Where recovery would start: what the last flush saved.
    #[must_use]
    pub fn checkpoint_lsn(&self) -> Lsn {
        lock(&self.saved).checkpoint_lsn
    }

    pub fn set_checkpoint_lsn(&self, lsn: Lsn) {
        lock(&self.meta).checkpoint_lsn = lsn;
    }

    /// Where replay starts if the store crashes now: the checkpoint begun
    /// last (it may still be in progress). A page changed after it for the
    /// first time is logged whole (M6 design, step 7).
    #[must_use]
    pub fn redo_lsn(&self) -> Lsn {
        let started = lock(&self.meta).checkpoint_lsn;
        started.max(lock(&self.saved).checkpoint_lsn)
    }

    #[must_use]
    pub fn stats(&self) -> PoolStats {
        self.pool.stats()
    }

    /// Cached pages that are not on the disk yet.
    #[must_use]
    pub fn dirty_pages(&self) -> usize {
        self.pool.dirty_frames(PageId::MAX).len()
    }

    #[must_use]
    pub fn history(&self) -> History {
        lock(&self.meta).history
    }

    /// Part ways with every other copy of this file.
    pub fn start_new_history(&self) -> Result<()> {
        lock(&self.meta).history = random()?;
        Ok(())
    }

    /// Why nothing can be flushed any more, if there is a reason: a sync
    /// failed, or a page is not on the disk that was written there.
    #[must_use]
    pub fn failure(&self) -> Option<String> {
        lock(&self.disk.failed).clone()
    }

    /// Page ids come from the file itself (a child, a chain, a root, the free
    /// list, the log) or from allocation, never from a user, so one that is
    /// not a data page means that what named it is damaged (M7 design, step 6).
    pub(crate) fn check_id(&self, id: PageId) -> Result<()> {
        let count = self.page_count();
        if id < FIRST_DATA_PAGE || id >= count {
            return Err(Error::Corruption(format!(
                "page {id} is not a data page (valid: {FIRST_DATA_PAGE}..{count})"
            )));
        }
        Ok(())
    }

    /// Pin a page for reading.
    pub fn read(&self, id: PageId) -> Result<PageRef<'_>> {
        self.check_id(id)?;
        let frame = self.pool.pin(&self.disk, id, Load::FromDisk)?;
        Ok(PageRef {
            pager: self,
            frame,
            id,
            guard: Some(self.pool.frame(frame).read()),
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
        let guard = f.write();
        {
            let mut batch = lock(&self.batch);
            if batch.active && !batch.pages.contains_key(&id) {
                // First change in this batch: keep the page pinned until the
                // batch ends, and remember its contents for rollback.
                self.pool.pin_again(frame);
                let touched = Touched {
                    frame,
                    pre_image: batch.image_of(&guard),
                    was_dirty: f.is_dirty(),
                };
                batch.pages.insert(id, touched);
            }
        }
        f.changed();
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
        let _one_at_a_time = lock(&self.allocating);
        let (end, head) = {
            let meta = lock(&self.meta);
            (meta.page_count, meta.free_head)
        };
        let mapped = {
            let mut space = lock(&self.space);
            (space.mode == Mode::Mapped).then(|| space.used.map.lowest_free(end))
        };
        let mut page = if let Some(Some(id)) = mapped {
            self.fresh(id)?
        } else if mapped.is_some() || head == 0 {
            let page = self.fresh(end)?;
            self.set_page_count(&mut lock(&self.meta), end + 1);
            page
        } else {
            self.take_from_list(head)?
        };
        lock(&self.space).note(page.id, true);
        page.set_page_type(kind);
        Ok(page)
    }

    /// An empty page in a place where none is in use.
    fn fresh(&self, id: PageId) -> Result<PageMut<'_>> {
        let frame = self.pool.pin(&self.disk, id, Load::Fresh)?;
        Ok(self.page_mut(frame, id))
    }

    /// The first page of the free list, emptied, and not on the list any more.
    fn take_from_list(&self, id: PageId) -> Result<PageMut<'_>> {
        let mut page = self.write(id).map_err(|e| in_free_list(id, e))?;
        if page.page_type() != PageType::Free {
            return Err(not_free(id));
        }
        let next = page::read_u64(page.bytes(), HEADER_SIZE);
        let mut meta = lock(&self.meta);
        let count = meta.free_count;
        meta.free_count = count
            .checked_sub(1)
            .ok_or_else(|| free_list_too_long(count))?;
        meta.free_head = next;
        drop(meta);
        page.clear();
        Ok(page)
    }

    /// Return a page to the free list. Its contents are discarded.
    pub fn free(&self, id: PageId) -> Result<()> {
        let _one_at_a_time = lock(&self.allocating);
        let mut page = self.write(id)?;
        if page.page_type() == PageType::Free {
            // Ids come from the file: something there refers to a free page.
            return Err(Error::Corruption(format!(
                "page {id} is free already, but was in use somewhere"
            )));
        }
        let lsn = page.lsn();
        page.clear();
        page.set_lsn(lsn);
        let mut meta = lock(&self.meta);
        let mut space = lock(&self.space);
        if space.mode != Mode::Mapped {
            page::write_u64(page.guard_mut(), HEADER_SIZE, meta.free_head);
            meta.free_head = id;
            meta.free_count += 1;
        }
        space.note(id, false);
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
        self.disk.usable()?;
        // Pages that a compaction cut off.
        self.pool.forget_from(self.page_count());
        for frame in self.pool.dirty_frames(PageId::MAX) {
            self.pool.write_back(&self.disk, frame)?;
        }
        self.disk.sync()?;
        let mut next = *lock(&self.meta);
        next.counter += 1;
        let slot = next.counter % 2;
        self.disk.put(slot, next.encode(self.disk.page_size))?;
        self.disk.sync()?;
        // Only now: a failed attempt must try the same slot again, because
        // the other one holds the only good copy.
        lock(&self.meta).counter = next.counter;
        *lock(&self.saved) = next;
        Ok(())
    }

    /// Make the file, and earlier changes of its folder, durable.
    pub fn sync_file(&self) -> Result<()> {
        self.disk.sync()
    }

    /// Whether a compaction has cut off pages that the file may still have.
    #[must_use]
    pub fn has_excess(&self) -> bool {
        self.excess.load(Ordering::Acquire)
    }

    /// Shorten the file to the pages that it has now, or that the last
    /// checkpoint saved: recovery would need those. Nobody else writes pages
    /// meanwhile.
    pub fn trim(&self) -> Result<()> {
        let count = self.page_count();
        let pages = lock(&self.saved).page_count.max(count);
        let wanted = pages * self.disk.page_size as u64;
        if self.disk.writer.size()? > wanted {
            self.disk.writer.set_len(wanted)?;
        }
        // As long as the last checkpoint saved more, there is more to come.
        self.excess.store(pages > count, Ordering::Release);
        Ok(())
    }
}

/// Where a checkpoint began ([`Pager::begin_checkpoint`]): the meta page it
/// will write, and the pages that were dirty then.
#[derive(Debug)]
pub struct CheckpointStart {
    meta: Meta,
    frames: Vec<usize>,
}

/// A checkpoint's copy of a page ([`Pager::checkpoint_copy`]). While it
/// exists, the page stays in the cache, and nobody else writes it to the disk:
/// eviction could write a newer version, which the copy would then replace.
pub struct PageCopy<'a>(Writing<'a>);

impl fmt::Debug for PageCopy<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PageCopy({})", self.0.id())
    }
}

impl CheckpointStart {
    /// Where replay starts once the checkpoint is saved.
    #[must_use]
    pub fn redo_lsn(&self) -> Lsn {
        self.meta.checkpoint_lsn
    }

    /// The pages to write: [`Pager::checkpoint_copy`] takes `0..pages()`.
    #[must_use]
    pub fn pages(&self) -> usize {
        self.frames.len()
    }
}

/// Checkpoints that do not hold the engine's latch for their writes and syncs
/// (M7 design, step 1): [`Pager::flush`] does it all at once instead.
impl Pager {
    /// Begin a checkpoint at `redo`, the end of the log. The caller holds the
    /// engine's latch alone, so no batch is open: the meta state now is what
    /// the log up to `redo` made of it, and that is what the meta page will
    /// say. From now on, a page's first change is logged whole
    /// ([`Pager::redo_lsn`]).
    pub fn begin_checkpoint(&self, redo: Lsn) -> Result<CheckpointStart> {
        if lock(&self.batch).active {
            return Err(Error::InvalidArgument(
                "cannot checkpoint while a batch is open: commit or roll it back first".into(),
            ));
        }
        let meta = {
            let mut meta = lock(&self.meta);
            meta.checkpoint_lsn = redo;
            *meta
        };
        Ok(CheckpointStart {
            meta,
            // Without those that a compaction has cut off.
            frames: self.pool.dirty_frames(meta.page_count),
        })
    }

    /// Copy page `i` of the checkpoint, unless it changed since the
    /// checkpoint began: then the log has it from there, whole. A new page
    /// that the disk does not have yet is copied all the same, as it is now.
    /// The caller holds the engine's latch, shared at least, so no batch is
    /// open; it writes the copy with [`Pager::checkpoint_write`] after letting
    /// the latch go, so that a slow write holds up nobody (M7 design, step 1b).
    #[must_use]
    pub fn checkpoint_copy(&self, start: &CheckpointStart, i: usize) -> Option<PageCopy<'_>> {
        self.pool
            .checkpoint_copy(start.frames[i], start.redo_lsn())
            .map(PageCopy)
    }

    /// Write a copy from [`Pager::checkpoint_copy`]. The caller has made the
    /// log durable up to the redo point, so the write waits for no sync, unless
    /// it is of a new page that changed after that point.
    pub fn checkpoint_write(&self, mut copy: PageCopy<'_>) -> Result<()> {
        self.disk.usable()?;
        copy.0.write(&self.disk)
    }

    /// Finish a checkpoint whose pages were written: sync them, then write and
    /// sync the meta page that names the redo point. If a checkpoint that
    /// began later was saved meanwhile, this one writes nothing.
    ///
    /// Once it is saved, the disk has a whole version of every page that the
    /// meta page counts. Recovery does not need that, because the log has every
    /// page that changed since. But a backup and the scrubber read them all, and
    /// take one that they cannot read for damage.
    pub fn save_checkpoint(&self, start: &CheckpointStart) -> Result<()> {
        let _flushing = lock(&self.flush_lock);
        // A later one, not one at the same point: a checkpoint with no log
        // since the last one still saves what changed besides, such as a new
        // history (`Engine::start_archive`).
        if lock(&self.saved).checkpoint_lsn > start.redo_lsn() {
            return Ok(());
        }
        self.disk.sync()?;
        let mut next = start.meta;
        next.counter = lock(&self.meta).counter + 1;
        let slot = next.counter % 2;
        self.disk.put(slot, next.encode(self.disk.page_size))?;
        self.disk.sync()?;
        // As in `flush`: only now, so that a failed attempt tries this slot again.
        lock(&self.meta).counter = next.counter;
        *lock(&self.saved) = next;
        Ok(())
    }
}

/// Copies of the file while it is in use (M5 design, section 4).
impl Pager {
    /// What the last flush saved, and the two meta pages that say so, ready
    /// for the disk.
    pub fn saved(&self) -> Result<(Saved, [Vec<u8>; 2])> {
        let newest = *lock(&self.saved);
        let older = Meta {
            counter: newest.counter.saturating_sub(1),
            ..newest
        };
        let page = |slot: u64| {
            let meta = if newest.counter % 2 == slot {
                newest
            } else {
                older
            };
            let mut buf = meta.encode(self.disk.page_size);
            page::set_id(&mut buf, slot);
            page::seal(&mut buf, slot, &self.disk.keys)?;
            Ok::<_, Error>(buf)
        };
        let saved = Saved {
            checkpoint_lsn: newest.checkpoint_lsn,
            page_count: newest.page_count,
            roots: newest.roots,
            history: newest.history,
        };
        Ok((saved, [page(0)?, page(1)?]))
    }

    /// Reads pages from the disk, past the cache.
    pub fn raw_reader(&self, vfs: &dyn Vfs, path: &Path) -> Result<RawReader> {
        Ok(RawReader {
            file: vfs.open(path, OpenMode::Open)?,
            page_size: self.disk.page_size,
            keys: Arc::clone(&self.disk.keys),
            plain: Vec::new(),
            ahead: Vec::new(),
            first: 0,
            left: 0..0,
        })
    }

    /// A [`RawReader`] found page `id` damaged on the disk, which is what
    /// `why` says. But if it was written since the last sync, only that write
    /// was lost.
    #[must_use]
    pub fn damaged(&self, id: PageId, why: String) -> Error {
        let written = lock(&self.disk.unsynced).lsn(id);
        match written {
            Some(_) => self.disk.lost_write(id),
            None => Error::Corruption(why),
        }
    }

    /// Write page `id` to the disk again, if it is cached. Returns whether it
    /// was. No batch may be open: it would write what is not committed.
    pub fn rewrite(&self, id: PageId) -> Result<bool> {
        self.pool.rewrite(&self.disk, id)
    }
}

/// What the last flush saved ([`Pager::saved`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Saved {
    pub checkpoint_lsn: Lsn,
    pub page_count: u64,
    pub roots: [PageId; ROOT_SLOTS],
    pub history: History,
}

/// Reads pages from the disk through a handle of its own, so it neither fills
/// the cache nor holds up its reads.
pub struct RawReader {
    file: Box<dyn VfsFile>,
    page_size: usize,
    keys: Arc<KeyRing>,
    plain: Vec<u8>,
    /// What was read ahead ([`RawReader::read_on`]), and from which page on.
    ahead: Vec<u8>,
    first: PageId,
    /// The pages that were not asked for since.
    left: Range<PageId>,
}

/// How often a page is read again before it counts as damaged: while somebody
/// writes it, half of it can be old.
const ATTEMPTS: u32 = 6;

/// Pages that are read at a time by who reads them all.
const AHEAD: u64 = if cfg!(test) { 3 } else { 64 };

impl RawReader {
    /// Read page `id` into `stored`, exactly as it is on the disk, and check
    /// everything about it. Returns its LSN.
    pub fn read(&mut self, id: PageId, stored: &mut Vec<u8>) -> Result<Lsn> {
        stored.resize(self.page_size, 0);
        let mut attempt = 0;
        loop {
            match self.file.read_exact_at(stored, id * self.page_size as u64) {
                Ok(()) => {}
                Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => {
                    return Err(Error::Corruption(format!(
                        "page {id} is past the end of the file"
                    )));
                }
                Err(e) => return Err(unreadable(e, format_args!("page {id}"))),
            }
            match self.check(id, stored) {
                Err(Error::Corruption(_)) if attempt < ATTEMPTS => {
                    std::thread::sleep(Duration::from_millis(1 << attempt));
                    attempt += 1;
                }
                result => return result,
            }
        }
    }

    /// [`RawReader::read`] for who reads one page after the other right now, up
    /// to `end`: it reads many at a time, and hands out each of them once.
    pub fn read_on(&mut self, id: PageId, end: PageId, stored: &mut Vec<u8>) -> Result<Lsn> {
        let size = self.page_size;
        if !self.left.contains(&id) {
            let pages = end.saturating_sub(id).clamp(1, AHEAD);
            (self.first, self.left) = (id, id..id + pages);
            self.ahead.resize(pages as usize * size, 0);
            if self
                .file
                .read_exact_at(&mut self.ahead, id * size as u64)
                .is_err()
            {
                self.ahead.clear(); // each of them by itself, then
            }
        }
        self.left.start = id + 1;
        let at = (id - self.first) as usize * size;
        if let Some(page) = self.ahead.get(at..at + size) {
            stored.clear();
            stored.extend_from_slice(page);
            match self.check(id, stored) {
                Err(Error::Corruption(_)) => {} // or it was just being written
                result => return result,
            }
        }
        self.read(id, stored)
    }

    fn check(&mut self, id: PageId, stored: &[u8]) -> Result<Lsn> {
        self.plain.clear();
        self.plain.extend_from_slice(stored);
        page::open(&mut self.plain, id, &self.keys)?;
        Ok(page::lsn(&self.plain))
    }
}

/// Free space while a compaction runs (see `space.rs`). The caller holds the
/// engine's latch alone, except for [`Pager::mark_used`].
impl Pager {
    /// Start to learn which pages are in use.
    pub fn learn_space(&self) {
        let mut space = lock(&self.space);
        space.reset(Mode::Learning);
        for id in 0..FIRST_DATA_PAGE {
            space.used.map.insert(id);
        }
    }

    /// The walk found this page in use. Returns `false` if it had found it
    /// before.
    pub fn mark_used(&self, id: PageId) -> bool {
        lock(&self.space).used.map.insert(id)
    }

    /// Go back to the free list alone. The pages behind the end of the file,
    /// if it was cut, leave the cache: nobody writes them any more.
    pub fn forget_space(&self) {
        lock(&self.space).reset(Mode::Listed);
        self.pool.forget_from(self.page_count());
    }

    /// Pages in use, as far as the map knows.
    #[must_use]
    pub fn used_pages(&self) -> u64 {
        lock(&self.space).used.map.len()
    }

    #[must_use]
    pub fn is_used(&self, id: PageId) -> bool {
        lock(&self.space).used.map.contains(id)
    }

    /// In the open batch: take the free list apart. Once the batch is
    /// committed, [`Pager::allocate_from_map`].
    pub fn unlist_free_pages(&self) {
        let mut meta = lock(&self.meta);
        meta.free_head = 0;
        meta.free_count = 0;
        meta.roots[SPACE_SLOT] = 1;
        lock(&self.space).relisted();
    }

    /// From now on, every page that is not marked is free.
    pub fn allocate_from_map(&self) {
        lock(&self.space).mode = Mode::Mapped;
    }

    /// Like [`Pager::allocate`], but only a free page before `limit`.
    pub fn allocate_below(&self, kind: PageType, limit: PageId) -> Result<Option<PageMut<'_>>> {
        let room = {
            let mut space = lock(&self.space);
            space.mode == Mode::Mapped && space.used.map.lowest_free(limit).is_some()
        };
        if room {
            self.allocate(kind).map(Some)
        } else {
            Ok(None)
        }
    }

    /// In the open batch: end the file behind its last page in use, and make a
    /// new list of the free pages before it. Returns `false`, and changes
    /// nothing, if there are more than `most` of those. Once the batch is
    /// committed, [`Pager::forget_space`].
    pub fn cut(&self, most: usize) -> Result<bool> {
        let _one_at_a_time = lock(&self.allocating);
        let (end, free) = {
            let space = lock(&self.space);
            let end = space
                .used
                .map
                .highest()
                .map_or(FIRST_DATA_PAGE, |id| id + 1);
            let free: Vec<_> = space.used.map.free_below(end).take(most + 1).collect();
            (end, free)
        };
        if free.len() > most {
            return Ok(false);
        }
        let mut head = 0;
        for &id in free.iter().rev() {
            let mut page = self.fresh(id)?; // a free one
            page::write_u64(page.guard_mut(), HEADER_SIZE, head);
            head = id;
        }
        self.excess.store(true, Ordering::Release);
        let mut meta = lock(&self.meta);
        self.set_page_count(&mut meta, end);
        meta.free_head = head;
        meta.free_count = free.len() as u64;
        meta.roots[SPACE_SLOT] = 0;
        lock(&self.space).relisted();
        Ok(true)
    }

    /// Begin a census. From now on it is noted which pages are allocated and
    /// freed. Hold the engine's latch, so that no batch is open.
    pub fn start_census(&self) -> Census<'_> {
        let mut count = Count::default();
        for id in 0..FIRST_DATA_PAGE {
            count.used.map.insert(id);
        }
        lock(&self.space).census = Some(count);
        Census { pager: self }
    }
}

/// Accounts for every page of the file while commits go on: it is in use at
/// one place in one tree, or on the free list, or lost. There can be one at a
/// time. Hold the engine's latch for each call, but not in between.
///
/// Walk over all trees first, and show it their pages ([`Census::found`]).
/// Then let it look at the free list, and in the same hold as the end of that,
/// ask for the [`Census::sum`].
#[derive(Debug)]
pub struct Census<'a> {
    pager: &'a Pager,
}

/// What the pages of a cluster are used for ([`Census::sum`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpaceUse {
    pub used: u64,
    /// On the free list.
    pub free: u64,
    /// Neither: lost until the next compaction.
    pub lost: u64,
}

impl Census<'_> {
    fn with<R>(&self, change: impl FnOnce(&mut Count) -> R) -> R {
        change(lock(&self.pager.space).census.get_or_insert_default())
    }

    /// A tree has this page. `again`: the walk over the tree knows that it
    /// came by this page before.
    pub fn found(&self, id: PageId, again: bool) -> Result<()> {
        let new = self.with(|count| {
            count.used.map.insert(id);
            count.found.insert(id)
        });
        if new || again {
            Ok(())
        } else {
            Err(used_twice(id))
        }
    }

    /// Look at the pages of the free list, until there was `enough`, or none
    /// is left. Then it returns `true`; otherwise call it again.
    pub fn look_at_free_list(&self, enough: &mut dyn FnMut() -> bool) -> Result<bool> {
        let (head, count, listed) = {
            let meta = lock(&self.pager.meta);
            let listed = meta.roots[SPACE_SLOT] == 0;
            (meta.free_head, meta.free_count, listed)
        };
        if !listed {
            return Ok(true); // a compaction has no list
        }
        let (mut id, mut left) = self.with(|count| count.next_free).unwrap_or((head, count));
        while left > 0 {
            if self.with(|count| count.used.map.contains(id)) {
                return Err(used_twice(id));
            }
            let page = self.pager.read(id).map_err(|e| in_free_list(id, e))?;
            if page.page_type() != PageType::Free {
                return Err(not_free(id));
            }
            (id, left) = (page::read_u64(page.body(), 0), left - 1);
            if enough() {
                self.with(|count| count.next_free = Some((id, left)));
                return Ok(false);
            }
        }
        if id == 0 {
            Ok(true)
        } else {
            Err(free_list_too_long(count))
        }
    }

    /// Every page, once the trees and the free list were seen.
    pub fn sum(&self) -> Result<SpaceUse> {
        let (used, highest) = self.with(|count| (count.used.map.len(), count.used.map.highest()));
        let (count, free, listed) = {
            let meta = lock(&self.pager.meta);
            let listed = meta.roots[SPACE_SLOT] == 0;
            (meta.page_count, meta.free_count, listed)
        };
        if highest.is_some_and(|id| id >= count) {
            return Err(Error::Corruption(format!(
                "a tree has pages behind the end of the file, at page {count}"
            )));
        }
        let rest = count - used;
        // Without a list, a compaction is sorting out what is free.
        let free = if listed { free } else { rest };
        let lost = rest.checked_sub(free).ok_or_else(|| {
            Error::Corruption(format!(
                "{used} pages are in use and {free} free, of {count}"
            ))
        })?;
        Ok(SpaceUse { used, free, lost })
    }
}

impl Drop for Census<'_> {
    fn drop(&mut self) {
        lock(&self.pager.space).census = None;
    }
}

fn used_twice(id: PageId) -> Error {
    Error::Corruption(format!("page {id} is used in two places"))
}

fn in_free_list(id: PageId, e: Error) -> Error {
    match e {
        Error::Corruption(why) => {
            Error::Corruption(format!("the free list points at page {id}: {why}"))
        }
        e => e,
    }
}

fn not_free(id: PageId) -> Error {
    Error::Corruption(format!(
        "the free list points at page {id}, which is not free"
    ))
}

fn free_list_too_long(count: u64) -> Error {
    Error::Corruption(format!(
        "the free list is longer than the {count} pages it should have"
    ))
}

/// Batches: the unit of atomic change that the WAL commits (plan 8.5).
///
/// Between [`Pager::begin_batch`] and [`Pager::end_batch`], every page the
/// caller changes stays pinned, so an uncommitted change can never reach the
/// data file. The data file therefore only ever holds committed data, and
/// the WAL never needs undo records.
impl Pager {
    /// Start tracking changes. Only one batch can be open at a time.
    pub fn begin_batch(&self) -> Result<()> {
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

    /// Call `each` with every page the open batch changed: its id, its
    /// contents before the batch, and now. Then returns the meta state. For
    /// the WAL commit record.
    pub fn batch_changes(&self, each: &mut EachChange<'_>) -> Result<MetaState> {
        {
            let batch = lock(&self.batch);
            if !batch.active {
                return Err(Error::InvalidArgument("no batch is open".into()));
            }
            for (&id, touched) in &batch.pages {
                let data = self.pool.frame(touched.frame).read();
                each(id, &touched.pre_image, &data)?;
            }
        }
        Ok(self.meta_state())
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
        let undo = meta_before.filter(|_| commit_lsn.is_none());
        let end = undo.map_or(PageId::MAX, |meta| meta.page_count);
        let mut images = Vec::with_capacity(pages.len().min(SPARE_IMAGES));
        for (id, touched) in pages {
            let frame = self.pool.frame(touched.frame);
            {
                let mut data = frame.write();
                match commit_lsn {
                    Some(lsn) => {
                        // A change even if the commit made no other, as
                        // re-encryption does. The next one is logged as a
                        // difference to the version with this LSN, so the
                        // cache must not go back to the one on the disk.
                        page::set_lsn(&mut data, lsn);
                        frame.changed();
                    }
                    None => {
                        data.copy_from_slice(&touched.pre_image);
                        frame.rolled_back(touched.was_dirty);
                    }
                }
            }
            self.pool.unpin(touched.frame);
            if id >= end {
                // Nothing may write it: the file does not have it any more,
                // and growing for it fails on a full disk.
                self.pool.forget(touched.frame, id);
            }
            if images.len() < SPARE_IMAGES {
                images.push(touched.pre_image);
            }
        }
        // The batch took what there was before it needed more, so together
        // they are not more than that either.
        lock(&self.batch).spare.append(&mut images);
        if let Some(meta) = undo {
            self.set_meta_state(meta);
        }
        lock(&self.space).end_batch(commit_lsn.is_some());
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
        self.set_page_count(&mut meta, state.page_count);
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
        check_replayed(image, id, lsn)?;
        let frame = self.pool.pin(&self.disk, id, Load::Fresh)?;
        let f = self.pool.frame(frame);
        {
            let mut data = f.write();
            data.copy_from_slice(image);
            page::set_lsn(&mut data, lsn);
            f.changed();
        }
        self.pool.unpin(frame);
        Ok(())
    }
}

impl Pager {
    /// Replay: change a page by the runs of a delta ([`delta`]), and give it
    /// the LSN of the WAL record that holds them. `base_crc` names the version
    /// that the change was made to; any other is corruption.
    pub fn patch_page(&self, id: PageId, base_crc: u32, runs: &[u8], lsn: Lsn) -> Result<()> {
        self.check_id(id)?;
        let frame = self.pool.pin(&self.disk, id, Load::FromDisk)?;
        let f = self.pool.frame(frame);
        let result = {
            let mut data = f.write();
            if delta::base_crc(&data) != base_crc {
                Err(Error::Corruption(format!(
                    "the WAL record at LSN {lsn} changes page {id}, but not the version of it \
                     that the change was made to"
                )))
            } else {
                // A change that is refused leaves the page as it was.
                delta::header_after(&data, runs)
                    .ok_or_else(|| {
                        Error::Corruption(format!(
                            "damaged change of page {id} in the WAL record at LSN {lsn}"
                        ))
                    })
                    .and_then(|header| check_replayed(&header, id, lsn))
                    .map(|()| {
                        delta::patch(&mut data, runs);
                        page::set_lsn(&mut data, lsn);
                        f.changed();
                    })
            }
        };
        self.pool.unpin(frame);
        result
    }
}

/// A page that recovery makes from a WAL record, or its header, checked as a
/// page read from the disk is: the buffer pool does not check it again, and a
/// reader takes its type as known (M7 design, step 6).
fn check_replayed(page: &[u8], id: PageId, lsn: Lsn) -> Result<()> {
    page::check_identity(page, id).map_err(|e| match e {
        Error::Corruption(why) => {
            Error::Corruption(format!("{why}, in the WAL record at LSN {lsn}"))
        }
        other => other,
    })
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
    /// The whole page, header and trailer included.
    pub(crate) fn bytes(&self) -> &[u8] {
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

    /// The tree that the page belongs to; 0 if the page does not say.
    #[must_use]
    pub fn owner(&self) -> u64 {
        page::owner(self.bytes())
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

    pub fn set_owner(&mut self, owner: u64) {
        page::set_owner(self.guard_mut(), owner);
    }

    /// Become a copy of another page, in this place.
    pub fn copy_from(&mut self, other: &PageRef<'_>) {
        let id = self.id;
        let data = self.guard_mut();
        data.copy_from_slice(other.bytes());
        page::set_id(data, id);
    }

    /// Become an empty free page.
    fn clear(&mut self) {
        let id = self.id;
        page::renew(self.guard_mut(), id);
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
