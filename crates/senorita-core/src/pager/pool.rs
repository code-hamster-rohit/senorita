//! Buffer pool: a fixed set of page frames with S3-FIFO eviction.
//!
//! S3-FIFO ("FIFO queues are all you need for cache eviction", SOSP 2023) is
//! scan-resistant: new pages enter a small FIFO and are evicted from it
//! quickly unless they are accessed again, so a full scan cannot push the hot
//! working set out of the main FIFO. Evicted page ids are remembered in a ghost
//! queue; a page that comes back soon goes straight to the main queue.
//!
//! Locking: one mutex guards the page table and queues. Each frame's bytes
//! sit behind their own `RwLock`. A frame with a non-zero pin count is never
//! evicted. Misses do their I/O while holding the table mutex, which keeps
//! the code simple; finer-grained loading can come later.
//!
//! Eviction prefers frames that can be written back at once: a dirty page
//! whose WAL record is not durable yet would make the miss wait for a log
//! sync (the write-ahead rule). With group commit such pages exist between a
//! commit's append and its sync, so they are passed over like pinned frames
//! and taken only when nothing else can go.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError, RwLock, TryLockError};

use super::Disk;
use super::page::{self, Lsn, PageId};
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

pub(crate) struct Frame {
    pub(crate) data: RwLock<Box<[u8]>>,
    page: AtomicU64,
    pins: AtomicU32,
    pub(crate) dirty: AtomicBool,
    /// The disk may have no whole version of the page: it is new, or writing
    /// it failed.
    unwritten: AtomicBool,
    freq: AtomicU8,
}

impl Frame {
    /// Writing the page failed, which may have left half of it on the disk.
    /// The one here is the only good copy, until it is written.
    pub(crate) fn write_failed(&self) {
        self.dirty.store(true, Ordering::Release);
        self.unwritten.store(true, Ordering::Release);
    }
}

/// How [`Pool::pin`] fills a frame on a miss.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Load {
    /// Read and verify the page from disk.
    FromDisk,
    /// A brand-new page: zero-filled, never read.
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

struct State {
    map: HashMap<PageId, usize>,
    free_frames: Vec<usize>,
    small: VecDeque<usize>,
    main: VecDeque<usize>,
    ghost: VecDeque<PageId>,
    ghost_set: HashSet<PageId>,
    small_capacity: usize,
    ghost_capacity: usize,
}

pub(crate) struct Pool {
    frames: Box<[Frame]>,
    state: Mutex<State>,
    counters: Counters,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

impl Pool {
    pub(crate) fn new(capacity: usize, page_size: usize) -> Self {
        let capacity = capacity.max(2);
        let frames = (0..capacity)
            .map(|_| Frame {
                data: RwLock::new(vec![0u8; page_size].into_boxed_slice()),
                page: AtomicU64::new(NO_PAGE),
                pins: AtomicU32::new(0),
                dirty: AtomicBool::new(false),
                unwritten: AtomicBool::new(false),
                freq: AtomicU8::new(0),
            })
            .collect();
        Self {
            frames,
            state: Mutex::new(State {
                map: HashMap::with_capacity(capacity),
                free_frames: (0..capacity).rev().collect(),
                small: VecDeque::new(),
                main: VecDeque::new(),
                ghost: VecDeque::new(),
                ghost_set: HashSet::new(),
                small_capacity: (capacity / 10).max(1),
                ghost_capacity: capacity,
            }),
            counters: Counters::default(),
        }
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

    /// Pin the frame that holds page `id`, loading it on a miss.
    pub(crate) fn pin(&self, disk: &Disk, id: PageId, load: Load) -> Result<usize> {
        let mut st = lock(&self.state);
        if let Some(&index) = st.map.get(&id) {
            let frame = &self.frames[index];
            frame.pins.fetch_add(1, Ordering::AcqRel);
            let freq = frame.freq.load(Ordering::Relaxed);
            frame
                .freq
                .store((freq + 1).min(MAX_FREQ), Ordering::Relaxed);
            if load == Load::Fresh {
                // Added again, after a rolled-back batch had added it or a
                // compaction had cut it off. What the disk may have in its
                // place is not a version of this page.
                frame.unwritten.store(true, Ordering::Release);
            }
            self.counters.hits.fetch_add(1, Ordering::Relaxed);
            return Ok(index);
        }
        self.counters.misses.fetch_add(1, Ordering::Relaxed);

        let index = self.vacate(&mut st, disk)?;
        let frame = &self.frames[index];
        let mut data = frame.data.write().unwrap_or_else(PoisonError::into_inner);
        let loaded = match load {
            Load::FromDisk => disk.read_page(id, &mut data),
            Load::Fresh => {
                data.fill(0);
                Ok(())
            }
        };
        if let Err(e) = loaded {
            frame.page.store(NO_PAGE, Ordering::Release);
            drop(data);
            st.free_frames.push(index);
            return Err(e);
        }
        frame.page.store(id, Ordering::Release);
        frame.pins.store(1, Ordering::Release);
        frame.freq.store(0, Ordering::Relaxed);
        frame.dirty.store(load == Load::Fresh, Ordering::Release);
        frame
            .unwritten
            .store(load == Load::Fresh, Ordering::Release);
        drop(data);

        st.map.insert(id, index);
        if st.ghost_set.remove(&id) {
            st.main.push_back(index); // recently evicted and wanted again
        } else {
            st.small.push_back(index);
        }
        Ok(index)
    }

    /// Add a pin to a frame the caller already has pinned.
    pub(crate) fn pin_again(&self, index: usize) {
        self.frames[index].pins.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn unpin(&self, index: usize) {
        self.frames[index].pins.fetch_sub(1, Ordering::AcqRel);
    }

    /// Empty a frame for another page: choose one and write its page back if
    /// it changed.
    fn vacate(&self, st: &mut State, disk: &Disk) -> Result<usize> {
        let index = self.victim(st, disk)?;
        let Err(e) = self.write_out(st, disk, index) else {
            return Ok(index);
        };
        // Most likely the disk is full. The changed page stays, and one that
        // did not change goes instead: reading must go on working.
        st.main.push_back(index);
        let Ok(index) = self.search(st, Skip::Dirty) else {
            return Err(e);
        };
        self.write_out(st, disk, index)?;
        Ok(index)
    }

    /// Write the frame's page back if it changed, and let go of it.
    fn write_out(&self, st: &mut State, disk: &Disk, index: usize) -> Result<()> {
        let frame = &self.frames[index];
        let old = frame.page.load(Ordering::Acquire);
        if old == NO_PAGE {
            return Ok(());
        }
        let mut data = frame.data.write().unwrap_or_else(PoisonError::into_inner);
        if frame.dirty.load(Ordering::Acquire) {
            self.write(disk, frame, old, &mut data)?;
        }
        frame.page.store(NO_PAGE, Ordering::Release);
        st.map.remove(&old);
        self.counters.evictions.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Choose an unpinned frame to reuse, removing it from the queues. First
    /// without frames that would need a WAL sync to be written back; then,
    /// if no other frame can go, with them.
    fn victim(&self, st: &mut State, disk: &Disk) -> Result<usize> {
        if let Some(index) = st.free_frames.pop() {
            return Ok(index);
        }
        let durable = disk.durable_lsn();
        if durable == Lsn::MAX {
            return self.search(st, Skip::Nothing);
        }
        self.search(st, Skip::NeedsSync(durable))
            .or_else(|_| self.search(st, Skip::Nothing))
    }

    /// Whether to pass over the frame. One being written right now (by a
    /// flush) counts as busy.
    fn passes_over(frame: &Frame, skip: Skip) -> bool {
        if !frame.dirty.load(Ordering::Acquire) {
            return false;
        }
        let durable = match skip {
            Skip::Nothing => return false,
            Skip::Dirty => return true,
            Skip::NeedsSync(durable) => durable,
        };
        match frame.data.try_read() {
            Ok(data) => page::lsn(&data) >= durable,
            Err(TryLockError::Poisoned(e)) => page::lsn(&e.into_inner()) >= durable,
            Err(TryLockError::WouldBlock) => true,
        }
    }

    /// The S3-FIFO search for a victim among the queues. Frames that `skip`
    /// describes are passed over like pinned ones.
    fn search(&self, st: &mut State, skip: Skip) -> Result<usize> {
        // Each frame can be passed over a few times (pinned, or frequency to
        // burn down); beyond that, every frame must be pinned.
        let mut budget = self.frames.len() * (usize::from(MAX_FREQ) + 2) * 2;
        // Pinned frames passed over in a row in the main queue. Once a whole
        // round of it is pinned, look at the small queue whatever its size.
        let mut main_pinned_run = 0usize;
        loop {
            if budget == 0 {
                return Err(Error::PoolExhausted);
            }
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
                    if st.ghost_set.insert(page) {
                        st.ghost.push_back(page);
                        while st.ghost.len() > st.ghost_capacity {
                            if let Some(old) = st.ghost.pop_front() {
                                st.ghost_set.remove(&old);
                            }
                        }
                    }
                    return Ok(index);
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
                    return Ok(index);
                }
            }
        }
    }

    /// Drop the pages from `first` on without writing them: they are not
    /// part of the file any more.
    pub(crate) fn forget_from(&self, first: PageId) {
        let mut st = lock(&self.state);
        st.map.retain(|&id, index| {
            let frame = &self.frames[*index];
            if id < first || frame.pins.load(Ordering::Acquire) > 0 {
                return true;
            }
            // Its place in the queues stays: an empty frame is a fine victim.
            frame.page.store(NO_PAGE, Ordering::Release);
            frame.dirty.store(false, Ordering::Release);
            frame.unwritten.store(false, Ordering::Release);
            false
        });
    }

    /// Pin the frame that holds page `id`, if one does.
    pub(crate) fn pin_cached(&self, id: PageId) -> Option<usize> {
        let st = lock(&self.state);
        let index = *st.map.get(&id)?;
        self.frames[index].pins.fetch_add(1, Ordering::AcqRel);
        Some(index)
    }

    /// Frames that currently hold dirty pages.
    pub(crate) fn dirty_frames(&self) -> Vec<usize> {
        let _st = lock(&self.state); // stable view of frame assignments
        (0..self.frames.len())
            .filter(|&i| self.frames[i].dirty.load(Ordering::Acquire))
            .collect()
    }

    /// A checkpoint's copy of frame `index`'s page, if it is dirty and was
    /// last changed before `redo`: its id and bytes. One changed since is
    /// passed over: the log has it whole from its first change after `redo`.
    /// But not one that the disk may not have, such as a new one: a saved
    /// checkpoint promises some whole version of every page to those who read
    /// the disk, such as backups.
    ///
    /// The frame stays pinned, so that eviction cannot write a newer version
    /// that the copy would then overwrite: give it back with
    /// [`Pool::checkpoint_written`] (M7 design, step 1b).
    pub(crate) fn checkpoint_copy(&self, index: usize, redo: Lsn) -> Option<(PageId, Box<[u8]>)> {
        let frame = &self.frames[index];
        {
            let _st = lock(&self.state); // no eviction picks it meanwhile
            if frame.page.load(Ordering::Acquire) == NO_PAGE {
                return None;
            }
            frame.pins.fetch_add(1, Ordering::AcqRel);
        }
        let data = frame.data.read().unwrap_or_else(PoisonError::into_inner);
        let id = frame.page.load(Ordering::Acquire);
        let passed_over = page::lsn(&data) >= redo && !frame.unwritten.load(Ordering::Acquire);
        if id == NO_PAGE || !frame.dirty.load(Ordering::Acquire) || passed_over {
            drop(data);
            self.unpin(index);
            return None;
        }
        // Now, not after the write: the page may be added anew meanwhile.
        frame.unwritten.store(false, Ordering::Release);
        Some((id, data.clone()))
    }

    /// The copy of [`Pool::checkpoint_copy`] was written (`ok`): the page is
    /// clean, unless it changed meanwhile. Its bytes are compared, since a
    /// commit changes them before it sets the page's LSN. Unpins the frame.
    pub(crate) fn checkpoint_written(&self, index: usize, id: PageId, copy: &[u8], ok: bool) {
        let frame = &self.frames[index];
        if ok {
            let data = frame.data.write().unwrap_or_else(PoisonError::into_inner);
            if frame.page.load(Ordering::Acquire) == id && data[..] == copy[..] {
                frame.dirty.store(false, Ordering::Release);
                self.counters.writes.fetch_add(1, Ordering::Relaxed);
            }
        } else {
            frame.write_failed();
        }
        self.unpin(index);
    }

    /// Write a frame's page to disk if it is dirty.
    pub(crate) fn write_back(&self, disk: &Disk, index: usize) -> Result<()> {
        let frame = &self.frames[index];
        let mut data = frame.data.write().unwrap_or_else(PoisonError::into_inner);
        let id = frame.page.load(Ordering::Acquire);
        if id == NO_PAGE || !frame.dirty.load(Ordering::Acquire) {
            return Ok(());
        }
        self.write(disk, frame, id, &mut data)
    }

    /// Write page `id` from its frame, whose lock the caller holds.
    fn write(&self, disk: &Disk, frame: &Frame, id: PageId, data: &mut [u8]) -> Result<()> {
        if let Err(e) = disk.write_page(id, data) {
            frame.write_failed();
            return Err(e);
        }
        frame.dirty.store(false, Ordering::Release);
        frame.unwritten.store(false, Ordering::Release);
        self.counters.writes.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}
