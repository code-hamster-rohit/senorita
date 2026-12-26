//! Buffer pool: a fixed set of page frames with S3-FIFO eviction.
//!
//! S3-FIFO ("FIFO queues are all you need for cache eviction", SOSP 2023) is
//! scan-resistant: new pages enter a small FIFO and are evicted from it
//! quickly unless they are accessed again, so a full scan cannot push the hot
//! working set out of the main FIFO. Evicted page ids are remembered in a ghost
//! queue; a page that comes back soon goes straight to the main queue.
//!
//! Locking: one mutex guards the page table and the queues, for moments only.
//! Pages are read and written without it, so a slow disk holds up nobody whose
//! page is in memory. Each frame's bytes sit behind their own `RwLock`. Three
//! rules make that safe:
//!
//! * A frame with a non-zero pin count is never evicted, and nobody holds the
//!   lock of a frame's bytes, or waits for it, without a pin. So that lock is
//!   free while a frame is not pinned, and may be taken under the mutex.
//! * One thread reads a page. Others that want it meanwhile find the frame
//!   `loading`, and wait for the lock of its bytes.
//! * One thread at a time writes a page, from a copy that it makes when it has
//!   the turn ([`Writing`]): of two versions, the older one could land last
//!   otherwise. The page stays dirty until the write is done, and after it if
//!   it changed meanwhile. The copy that an eviction writes is made while no
//!   batch has the page, since a batch keeps its pages pinned: an uncommitted
//!   change never reaches the disk.
//!
//! Eviction prefers frames that can be written back at once: a dirty page
//! whose WAL record is not durable yet would make the miss wait for a log
//! sync (the write-ahead rule). With group commit such pages exist between a
//! commit's append and its sync, so they are passed over like pinned frames
//! and taken only when nothing else can go.

use std::collections::{HashMap, HashSet, TryReserveError, VecDeque};
use std::hash::{BuildHasherDefault, Hasher};
use std::io;
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{
    Condvar, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard,
    TryLockError,
};

use super::page::{self, Lsn, PageId};
use super::{CacheOnly, Disk};
use crate::error::{Error, Result};

const NO_PAGE: u64 = u64::MAX;
const MAX_FREQ: u8 = 3;

/// Frames that the search for a victim passes over, besides pinned ones.
#[derive(Clone, Copy)]
enum Skip {
    Nothing,
    /// Dirty frames whose page would need a WAL sync before it is written:
    /// those changed at this LSN or later.
    NeedsSync(Lsn),
    /// Every dirty frame.
    Dirty,
}

#[derive(Default)]
pub(crate) struct Frame {
    /// Empty until the frame gets its first page.
    data: RwLock<Box<[u8]>>,
    page: AtomicU64,
    pins: AtomicU32,
    /// The page is on its way from the disk.
    loading: AtomicBool,
    /// Somebody has the turn to write the page ([`Writing`]).
    writing: AtomicBool,
    dirty: AtomicBool,
    /// The disk may have no whole version of the page: it is new, or writing
    /// it failed.
    unwritten: AtomicBool,
    /// Goes up with every change of the page.
    changes: AtomicU64,
    freq: AtomicU8,
}

impl Frame {
    pub(crate) fn read(&self) -> RwLockReadGuard<'_, Box<[u8]>> {
        self.data.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Who changes the page calls [`Frame::changed`] too, before letting go.
    pub(crate) fn write(&self) -> RwLockWriteGuard<'_, Box<[u8]>> {
        self.data.write().unwrap_or_else(PoisonError::into_inner)
    }

    /// The page changes, and the disk has another version of it. The caller
    /// has the bytes locked for writing.
    pub(crate) fn changed(&self) {
        self.changes.fetch_add(1, Ordering::AcqRel);
        self.dirty.store(true, Ordering::Release);
    }

    /// The page is as it was before a batch, and as `dirty` as then. The
    /// caller has the bytes locked for writing.
    pub(crate) fn rolled_back(&self, dirty: bool) {
        self.changes.fetch_add(1, Ordering::AcqRel);
        self.dirty.store(dirty, Ordering::SeqCst);
        // If a write failed meanwhile, only the cache has a good copy. In this
        // order, one that fails at this moment is not missed: either it is
        // seen here, or it marks the page after this did.
        if self.unwritten.load(Ordering::SeqCst) {
            self.dirty.store(true, Ordering::SeqCst);
        }
    }

    pub(crate) fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    /// Writing the page, as it was at `version`, ended.
    fn written(&self, version: u64, ok: bool) {
        if !ok {
            // Half of it may be on the disk. The page here is the only good
            // copy until it is written, and must not be dropped.
            self.unwritten.store(true, Ordering::SeqCst);
            self.dirty.store(true, Ordering::SeqCst);
            return;
        }
        // Not waiting for the lock: who has it may wait for a frame, and for
        // this write to end. The page is changing then, and stays dirty.
        let _unchanging = match self.data.try_read() {
            Ok(data) => data,
            Err(TryLockError::Poisoned(e)) => e.into_inner(),
            Err(TryLockError::WouldBlock) => return,
        };
        self.unwritten.store(false, Ordering::Release);
        if self.changes.load(Ordering::Acquire) == version {
            self.dirty.store(false, Ordering::Release);
        }
    }
}

/// How [`Pool::pin`] fills a frame on a miss.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Load {
    /// Read and verify the page from disk.
    FromDisk,
    /// A brand-new page: an empty free one ([`page::renew`]), whatever the
    /// cache or the disk have in its place.
    Fresh,
}

/// Counters for observability and tests.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct PoolStats {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub writes: u64,
}

#[derive(Default)]
struct Counters {
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
    writes: AtomicU64,
}

/// Hashes page ids with one multiplication. The table is asked for every page
/// that anything reads, and the default hash took a quarter of that time.
#[derive(Default)]
pub(super) struct PageHasher(u64);

impl Hasher for PageHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, _bytes: &[u8]) {
        unreachable!("a page id is a u64");
    }

    fn write_u64(&mut self, id: u64) {
        let product = u128::from(id ^ 0x2545_F491_4F6C_DD1D) * 0x9E37_79B9_7F4A_7C15;
        self.0 = (product >> 64) as u64 ^ product as u64;
    }
}

pub(super) type ByPage = BuildHasherDefault<PageHasher>;

struct State {
    map: HashMap<PageId, usize, ByPage>,
    /// The first frame that never had a page; those after it did not either.
    unused: usize,
    /// Empty frames that are in no queue.
    spare: Vec<usize>,
    small: VecDeque<usize>,
    main: VecDeque<usize>,
    ghost: VecDeque<PageId>,
    ghost_set: HashSet<PageId, ByPage>,
    small_capacity: usize,
    ghost_capacity: usize,
    /// Pages being written ([`Writing`]).
    writes: usize,
}

pub(crate) struct Pool {
    frames: Box<[Frame]>,
    page_size: usize,
    state: Mutex<State>,
    /// Notified whenever the write of a page ended.
    written: Condvar,
    counters: Counters,
}

/// The turn to write a frame's page, and the copy of it to write. The frame
/// stays pinned until the turn ends.
pub(crate) struct Writing<'a> {
    pool: &'a Pool,
    index: usize,
    id: PageId,
    copy: Vec<u8>,
    /// [`Frame::changes`] when the copy was made.
    version: u64,
    ended: bool,
}

impl<'a> Writing<'a> {
    /// The caller has the table locked, and nobody else has the turn.
    fn begin(pool: &'a Pool, st: &mut State, index: usize) -> Self {
        let frame = &pool.frames[index];
        frame.writing.store(true, Ordering::Release);
        frame.pins.fetch_add(1, Ordering::AcqRel);
        st.writes += 1;
        Self {
            pool,
            index,
            id: frame.page.load(Ordering::Acquire),
            copy: Vec::new(),
            version: 0,
            ended: false,
        }
    }

    fn frame(&self) -> &'a Frame {
        &self.pool.frames[self.index]
    }

    pub(crate) fn id(&self) -> PageId {
        self.id
    }

    /// Copy the page, whose bytes the caller has locked.
    fn copy(&mut self, data: &[u8]) {
        self.version = self.frame().changes.load(Ordering::Acquire);
        self.copy = data.to_vec();
    }

    /// Write the copy. The page is clean then, unless it changed meanwhile.
    pub(crate) fn write(&mut self, disk: &Disk) -> Result<()> {
        let result = disk.write_page(self.id, mem::take(&mut self.copy));
        self.frame().written(self.version, result.is_ok());
        if result.is_ok() {
            self.pool.counters.writes.fetch_add(1, Ordering::Relaxed);
        }
        result
    }

    /// End the turn, and go on with the table locked.
    fn end(mut self) -> MutexGuard<'a, State> {
        let mut st = lock(&self.pool.state);
        self.give_back(&mut st);
        st
    }

    fn give_back(&mut self, st: &mut State) {
        self.ended = true;
        self.frame().writing.store(false, Ordering::Release);
        self.pool.unpin(self.index);
        st.writes -= 1;
        self.pool.written.notify_all();
    }
}

impl Drop for Writing<'_> {
    fn drop(&mut self) {
        if !self.ended {
            let mut st = lock(&self.pool.state);
            self.give_back(&mut st);
        }
    }
}

/// A frame whose page is on its way. If it does not arrive, the frame is empty
/// again, and who waited for the page tries for itself.
struct Loading<'a> {
    pool: &'a Pool,
    index: usize,
    id: PageId,
    /// Locked until the page is there: others wait for that.
    data: Option<RwLockWriteGuard<'a, Box<[u8]>>>,
    arrived: bool,
}

impl Drop for Loading<'_> {
    fn drop(&mut self) {
        let frame = &self.pool.frames[self.index];
        if self.arrived {
            frame.loading.store(false, Ordering::Release);
            return;
        }
        // Its place in the queues stays: an empty frame is a fine victim.
        self.pool
            .empty(&mut lock(&self.pool.state), self.index, self.id);
        frame.loading.store(false, Ordering::Release);
        self.data = None;
        self.pool.unpin(self.index);
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn no_memory(_: TryReserveError) -> Error {
    Error::Io(io::Error::new(
        io::ErrorKind::OutOfMemory,
        "there is not enough memory for the page cache; a smaller cache_size would fit",
    ))
}

impl Pool {
    pub(crate) fn new(capacity: usize, page_size: usize) -> Result<Self> {
        let capacity = capacity.max(2);
        let mut frames = Vec::new();
        frames.try_reserve_exact(capacity).map_err(no_memory)?;
        frames.extend((0..capacity).map(|_| Frame {
            page: AtomicU64::new(NO_PAGE),
            ..Frame::default()
        }));
        // At their full size at once: growing a large table later would hold
        // up everybody.
        let mut st = State {
            map: HashMap::default(),
            unused: 0,
            spare: Vec::new(),
            small: VecDeque::new(),
            main: VecDeque::new(),
            ghost: VecDeque::new(),
            ghost_set: HashSet::default(),
            small_capacity: (capacity / 10).max(1),
            ghost_capacity: capacity,
            writes: 0,
        };
        st.map
            .try_reserve(capacity)
            .and_then(|()| st.small.try_reserve_exact(capacity))
            .and_then(|()| st.main.try_reserve_exact(capacity))
            .and_then(|()| st.ghost.try_reserve_exact(capacity + 1))
            .and_then(|()| st.ghost_set.try_reserve(capacity + 1))
            .map_err(no_memory)?;
        Ok(Self {
            frames: frames.into_boxed_slice(),
            page_size,
            state: Mutex::new(st),
            written: Condvar::new(),
            counters: Counters::default(),
        })
    }

    pub(crate) fn frame(&self, index: usize) -> &Frame {
        &self.frames[index]
    }

    pub(crate) fn capacity(&self) -> usize {
        self.frames.len()
    }

    pub(crate) fn stats(&self) -> PoolStats {
        PoolStats {
            hits: self.counters.hits.load(Ordering::Relaxed),
            misses: self.counters.misses.load(Ordering::Relaxed),
            evictions: self.counters.evictions.load(Ordering::Relaxed),
            writes: self.counters.writes.load(Ordering::Relaxed),
        }
    }

    /// Pin the frame that holds page `id`, loading it on a miss, unless the
    /// thread is not to wait for the disk ([`CacheOnly`]).
    pub(crate) fn pin(&self, disk: &Disk, id: PageId, load: Load) -> Result<usize> {
        let mut st = lock(&self.state);
        loop {
            if let Some(&index) = st.map.get(&id) {
                let frame = &self.frames[index];
                frame.pins.fetch_add(1, Ordering::AcqRel);
                let freq = frame.freq.load(Ordering::Relaxed);
                frame
                    .freq
                    .store((freq + 1).min(MAX_FREQ), Ordering::Relaxed);
                let loading = frame.loading.load(Ordering::Acquire);
                drop(st);
                if loading {
                    if CacheOnly::here() {
                        self.unpin(index);
                        return Err(Error::NotInCache(None));
                    }
                    // Another thread reads it, with its bytes locked.
                    drop(frame.read());
                    if frame.page.load(Ordering::Acquire) != id {
                        // It could not. Perhaps this one can.
                        self.unpin(index);
                        st = lock(&self.state);
                        continue;
                    }
                }
                if load == Load::Fresh {
                    // Added again, after a rolled-back batch had added it, or
                    // a compaction had freed it or cut it off. What the disk
                    // may have in its place is not a version of this page.
                    let mut data = frame.write();
                    page::renew(&mut data, id);
                    frame.changed();
                    frame.unwritten.store(true, Ordering::Release);
                }
                self.counters.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(index);
            }

            if load == Load::FromDisk && CacheOnly::here() {
                return Err(Error::NotInCache(None));
            }
            let empty;
            (st, empty) = self.vacate(st, disk);
            if st.map.contains_key(&id) {
                // Another thread brought the page while this one wrote.
                if let Ok(Some(index)) = empty {
                    st.spare.push(index);
                }
                continue;
            }
            let Some(index) = empty? else { continue };
            self.counters.misses.fetch_add(1, Ordering::Relaxed);
            let frame = &self.frames[index];
            frame.page.store(id, Ordering::Release);
            frame.pins.store(1, Ordering::Release);
            frame.loading.store(true, Ordering::Release);
            frame.freq.store(0, Ordering::Relaxed);
            frame.dirty.store(load == Load::Fresh, Ordering::Release);
            frame
                .unwritten
                .store(load == Load::Fresh, Ordering::Release);
            st.map.insert(id, index);
            if st.ghost_set.remove(&id) {
                st.main.push_back(index); // recently evicted and wanted again
            } else {
                st.small.push_back(index);
            }
            let mut loading = Loading {
                pool: self,
                index,
                id,
                data: Some(frame.write()),
                arrived: false,
            };
            drop(st);
            self.fill(&mut loading, disk, load)?;
            return Ok(index);
        }
    }

    fn fill(&self, loading: &mut Loading<'_>, disk: &Disk, load: Load) -> Result<()> {
        let data = loading.data.as_mut().expect("locked until it is dropped");
        if data.is_empty() {
            // The frame's first page. The cache takes its memory as it fills:
            // all at once, that took longer than the rest of opening a
            // database, and a small one never needs it.
            let mut bytes = Vec::new();
            bytes.try_reserve_exact(self.page_size).map_err(no_memory)?;
            bytes.resize(self.page_size, 0);
            **data = bytes.into_boxed_slice();
        }
        match load {
            Load::FromDisk => disk.read_page(loading.id, data)?,
            Load::Fresh => page::renew(data, loading.id),
        }
        loading.arrived = true;
        Ok(())
    }

    /// Add a pin to a frame the caller already has pinned.
    pub(crate) fn pin_again(&self, index: usize) {
        self.frames[index].pins.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn unpin(&self, index: usize) {
        self.frames[index].pins.fetch_sub(1, Ordering::AcqRel);
    }

    /// An empty frame for another page, out of the queues. If the page in it
    /// changed, it is written back first, with the table unlocked. `None`: no
    /// frame came of it, but the table changed meanwhile, so look again.
    fn vacate<'a>(
        &'a self,
        mut st: MutexGuard<'a, State>,
        disk: &Disk,
    ) -> (MutexGuard<'a, State>, Result<Option<usize>>) {
        let Some(index) = self.victim(&mut st, disk) else {
            if st.writes == 0 {
                return (st, Err(Error::PoolExhausted));
            }
            return (self.wait(st), Ok(None)); // a frame may be free then
        };
        let frame = &self.frames[index];
        let mut result = Ok(());
        if frame.is_dirty() {
            let mut writing = Writing::begin(self, &mut st, index);
            let data = frame.read(); // before anybody else can change the page
            drop(st);
            writing.copy(&data);
            drop(data);
            result = writing.write(disk);
            st = writing.end();
        }
        if frame.pins.load(Ordering::Acquire) == 0 && !frame.is_dirty() {
            self.evict(&mut st, index);
            return (st, Ok(Some(index)));
        }
        // Wanted again meanwhile, or it could not be written.
        st.main.push_back(index);
        let Err(e) = result else {
            return (st, Ok(None));
        };
        // Most likely the disk is full. The changed page stays, and one that
        // did not change goes instead: reading must go on working.
        let Some(index) = self.search(&mut st, Skip::Dirty) else {
            return (st, Err(e));
        };
        self.evict(&mut st, index);
        (st, Ok(Some(index)))
    }

    /// Wait until the write of a page ended.
    fn wait<'a>(&self, st: MutexGuard<'a, State>) -> MutexGuard<'a, State> {
        self.written
            .wait(st)
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Let go of a frame's page, if it has one: the disk has it too.
    fn evict(&self, st: &mut State, index: usize) {
        let id = self.frames[index].page.load(Ordering::Acquire);
        if id != NO_PAGE {
            self.empty(st, index, id);
            self.counters.evictions.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn empty(&self, st: &mut State, index: usize, id: PageId) {
        st.map.remove(&id);
        let frame = &self.frames[index];
        frame.page.store(NO_PAGE, Ordering::Release);
        frame.dirty.store(false, Ordering::Release);
        frame.unwritten.store(false, Ordering::Release);
    }

    /// Choose an unpinned frame to reuse, removing it from the queues. First
    /// without frames that would need a WAL sync to be written back; then,
    /// if no other frame can go, with them.
    fn victim(&self, st: &mut State, disk: &Disk) -> Option<usize> {
        if let Some(index) = st.spare.pop() {
            return Some(index);
        }
        if st.unused < self.frames.len() {
            st.unused += 1;
            return Some(st.unused - 1);
        }
        let durable = disk.durable_lsn();
        if durable != Lsn::MAX
            && let Some(index) = self.search(st, Skip::NeedsSync(durable))
        {
            return Some(index);
        }
        self.search(st, Skip::Nothing)
    }

    /// Whether to pass over the frame, which is not pinned.
    fn passes_over(frame: &Frame, skip: Skip) -> bool {
        frame.is_dirty()
            && match skip {
                Skip::Nothing => false,
                Skip::Dirty => true,
                Skip::NeedsSync(durable) => page::lsn(&frame.read()) >= durable,
            }
    }

    /// The S3-FIFO search for a victim among the queues. Frames that `skip`
    /// describes are passed over like pinned ones.
    fn search(&self, st: &mut State, skip: Skip) -> Option<usize> {
        // Each frame can be passed over a few times (pinned, or frequency to
        // burn down); beyond that, every frame must be pinned.
        let mut budget = self.frames.len() * (usize::from(MAX_FREQ) + 2) * 2;
        // Pinned frames passed over in a row in the main queue. Once a whole
        // round of it is pinned, look at the small queue whatever its size.
        let mut main_pinned_run = 0usize;
        while budget > 0 {
            budget -= 1;
            let from_small = !st.small.is_empty()
                && (st.small.len() >= st.small_capacity
                    || st.main.is_empty()
                    || main_pinned_run >= st.main.len());
            if from_small {
                let Some(index) = st.small.pop_front() else {
                    continue;
                };
                main_pinned_run = 0;
                let frame = &self.frames[index];
                if frame.pins.load(Ordering::Acquire) > 0 {
                    // In use right now, so it is hot: promote it. Putting it
                    // back into the small queue could cycle forever when every
                    // small-queue frame is pinned (the cause of PoolExhausted
                    // with free frames in main, seen under real parallelism).
                    st.main.push_back(index);
                } else if frame.freq.load(Ordering::Relaxed) > 0 {
                    frame.freq.store(0, Ordering::Relaxed);
                    st.main.push_back(index); // accessed again: promote
                } else if Self::passes_over(frame, skip) {
                    // Just written by a commit, for example, and it cannot go
                    // before the log is synced: keep it, in main, like a
                    // pinned frame.
                    // (Requeuing it here could cycle through a small queue
                    // full of such frames and never look at main.)
                    st.main.push_back(index);
                } else {
                    let page = frame.page.load(Ordering::Acquire);
                    if page != NO_PAGE && st.ghost_set.insert(page) {
                        st.ghost.push_back(page);
                        while st.ghost.len() > st.ghost_capacity {
                            if let Some(old) = st.ghost.pop_front() {
                                st.ghost_set.remove(&old);
                            }
                        }
                    }
                    return Some(index);
                }
            } else {
                let Some(index) = st.main.pop_front() else {
                    continue;
                };
                let frame = &self.frames[index];
                let freq = frame.freq.load(Ordering::Relaxed);
                if frame.pins.load(Ordering::Acquire) > 0 {
                    main_pinned_run += 1;
                    frame.freq.store(freq.saturating_sub(1), Ordering::Relaxed);
                    st.main.push_back(index);
                } else if freq > 0 {
                    main_pinned_run = 0;
                    frame.freq.store(freq - 1, Ordering::Relaxed);
                    st.main.push_back(index);
                } else if Self::passes_over(frame, skip) {
                    main_pinned_run += 1; // as good as pinned, for now
                    st.main.push_back(index);
                } else {
                    return Some(index);
                }
            }
        }
        None
    }

    /// Drop the pages from `first` on without writing them: they are not
    /// part of the file any more.
    pub(crate) fn forget_from(&self, first: PageId) {
        let mut st = lock(&self.state);
        for (index, frame) in self.frames.iter().enumerate() {
            let id = frame.page.load(Ordering::Acquire);
            if id != NO_PAGE && id >= first {
                self.forget_unpinned(&mut st, index, id);
            }
        }
    }

    /// Drop page `id` from its frame without writing it.
    pub(crate) fn forget(&self, index: usize, id: PageId) {
        self.forget_unpinned(&mut lock(&self.state), index, id);
    }

    fn forget_unpinned(&self, st: &mut State, index: usize, id: PageId) {
        let frame = &self.frames[index];
        if frame.pins.load(Ordering::Acquire) == 0 && frame.page.load(Ordering::Acquire) == id {
            // Its place in the queues stays: an empty frame is a fine victim.
            self.empty(st, index, id);
        }
    }

    /// Frames that hold dirty pages with an id below `end`.
    pub(crate) fn dirty_frames(&self, end: PageId) -> Vec<usize> {
        let _st = lock(&self.state); // stable view of frame assignments
        (0..self.frames.len())
            .filter(|&i| {
                let frame = &self.frames[i];
                frame.is_dirty() && frame.page.load(Ordering::Acquire) < end
            })
            .collect()
    }

    /// Take the turn to write the page of the frame that `find` names, once
    /// nobody else has it. `None` if it names none, or one without a page.
    fn turn(&self, find: impl Fn(&State) -> Option<usize>) -> Option<Writing<'_>> {
        let mut st = lock(&self.state);
        loop {
            let index = find(&st)?;
            let frame = &self.frames[index];
            if frame.page.load(Ordering::Acquire) == NO_PAGE
                || frame.loading.load(Ordering::Acquire)
            {
                return None;
            }
            if !frame.writing.load(Ordering::Acquire) {
                return Some(Writing::begin(self, &mut st, index));
            }
            st = self.wait(st);
        }
    }

    fn turn_if_dirty(&self, index: usize) -> Option<Writing<'_>> {
        self.turn(|_| self.frames[index].is_dirty().then_some(index))
    }

    /// A checkpoint's copy of frame `index`'s page, if it is dirty and was
    /// last changed before `redo`. One changed since is passed over: the log
    /// has it whole from its first change after `redo`. But not one that the
    /// disk may not have, such as a new one: a saved checkpoint promises some
    /// whole version of every page to those who read the disk, such as
    /// backups.
    pub(crate) fn checkpoint_copy(&self, index: usize, redo: Lsn) -> Option<Writing<'_>> {
        let mut writing = self.turn_if_dirty(index)?;
        let frame = writing.frame();
        let data = frame.read();
        if page::lsn(&data) >= redo && !frame.unwritten.load(Ordering::Acquire) {
            return None;
        }
        writing.copy(&data);
        Some(writing)
    }

    /// Write a frame's page to disk if it is dirty.
    pub(crate) fn write_back(&self, disk: &Disk, index: usize) -> Result<()> {
        match self.turn_if_dirty(index) {
            Some(writing) => Self::write_now(writing, disk),
            None => Ok(()),
        }
    }

    /// Write page `id` to the disk again, if it is cached. Returns whether it
    /// was.
    pub(crate) fn rewrite(&self, disk: &Disk, id: PageId) -> Result<bool> {
        match self.turn(|st| st.map.get(&id).copied()) {
            Some(writing) => Self::write_now(writing, disk).map(|()| true),
            None => Ok(false),
        }
    }

    fn write_now(mut writing: Writing<'_>, disk: &Disk) -> Result<()> {
        let frame = writing.frame();
        writing.copy(&frame.read());
        writing.write(disk)
    }
}
