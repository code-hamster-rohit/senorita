//! Making the data file smaller while the cluster is in use (M5 design,
//! section 6).
//!
//! Vacuum frees pages for reuse, but they stay where they are. A compaction
//! moves pages from the end of the file into the gaps and cuts the file:
//!
//! 1. **Learn** which pages are in use, by walking all trees, which verifies
//!    them on the way. Commits go on in between; the pager keeps the map right
//!    (`pager/space.rs`).
//! 2. **Switch** from the free list to the map. Root slot [`SPACE_SLOT`] says
//!    so, because after a crash the list is gone: then free pages are lost,
//!    not damaged, and the next open starts a compaction to find them.
//! 3. **Move** what lies behind the new end of the file, tree by tree.
//! 4. **Cut** the file, and make a new list of what is still free.
//!
//! It works in slices, as vacuum does: the structure latch is held for about
//! half a millisecond at a time. What has to be read from the disk is read
//! with the latch shared, before a slice holds it alone.

use std::sync::Arc;
use std::time::Instant;

use super::vacuum::{SLICE_PAGES, SLICE_TIME};
use super::walk::{PART, Pages, Position, Spot};
use super::{DIRECTORY_SLOT, Engine, Holder, PATIENCE, dir_key, lock, read, root_value};
use crate::btree::{Along, BTree, Progress};
use crate::error::Result;
use crate::pager::{PageId, Pager};

/// Pages a step looks at for each one it may move.
const LOOKS: usize = 8;
/// How often to go through the trees again for pages that were allocated
/// behind the new end meanwhile.
const PASSES: u32 = 4;

/// Looks for a leaf that has pages from `limit` on: itself, on the way to it,
/// or with its values. It stops there.
struct Behind {
    limit: PageId,
    started: Instant,
    looked: usize,
    found: bool,
    /// Where it stopped, if it found one. `None`: in a tree without keys.
    key: Option<Vec<u8>>,
}

impl Along for Behind {
    fn begin(&mut self) {
        self.started = Instant::now();
    }

    fn page(&mut self, id: PageId, _again: bool) -> Result<()> {
        self.looked += 1;
        self.found |= id >= self.limit;
        Ok(())
    }

    fn enough(&mut self, key: &[u8]) -> bool {
        if self.found {
            self.key = Some(key.to_vec());
        }
        self.found || self.started.elapsed() >= PART
    }
}

#[derive(Debug)]
enum Phase {
    Learn(Position),
    Switch,
    /// Pages from `limit` on move before it.
    Move {
        at: Position,
        limit: PageId,
        pass: u32,
    },
    Cut {
        pass: u32,
    },
}

#[derive(Debug)]
pub(super) struct Compaction {
    phase: Phase,
    moved: u64,
    looked: u64,
}

impl Compaction {
    pub(super) fn start(pager: &Pager) -> Self {
        pager.learn_space();
        Self {
            phase: Phase::Learn(Position::START),
            moved: 0,
            looked: 0,
        }
    }
}

/// How far a compaction got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Compacted {
    pub finished: bool,
    /// Pages that were moved so far.
    pub moved: u64,
    /// Pages looked at so far. At the end, about twice as many as are in use.
    pub looked: u64,
    /// Pages of the file now.
    pub pages: u64,
}

impl Engine {
    /// Start a compaction, unless one is running. [`Engine::compact_step`]
    /// does the work.
    pub fn start_compaction(&self) {
        let mut state = lock(&self.compaction);
        if state.is_none() {
            let _r = read(&self.latch);
            *state = Some(Compaction::start(self.store.pager()));
        }
    }

    /// Whether a compaction is under way.
    #[must_use]
    pub fn is_compacting(&self) -> bool {
        lock(&self.compaction).is_some()
    }

    /// Go on with a compaction: look at some pages, or move about `budget` of
    /// them. Call it until it says that it is finished; reads and commits go
    /// on in between.
    pub fn compact_step(&self, budget: usize) -> Result<Compacted> {
        let mut state = lock(&self.compaction);
        let pager = self.store.pager();
        let Some(compaction) = state.as_mut() else {
            return Ok(Compacted {
                finished: true,
                moved: 0,
                looked: 0,
                pages: pager.page_count(),
            });
        };
        let budget = budget.clamp(1, (self.options.store.pager.cache_pages / 2).max(1));
        let done = match self.compact(compaction, budget) {
            Ok(done) => done,
            Err(e) => {
                // The list is still in charge: nothing happened. Otherwise the
                // map stays, and the next step tries again.
                if matches!(compaction.phase, Phase::Learn(_) | Phase::Switch) {
                    pager.forget_space();
                    *state = None;
                }
                return Err(e);
            }
        };
        let compacted = Compacted {
            finished: done,
            moved: compaction.moved,
            looked: compaction.looked,
            pages: pager.page_count(),
        };
        if done {
            *state = None;
        }
        Ok(compacted)
    }

    /// One step. Returns whether it was the last one.
    fn compact(&self, state: &mut Compaction, budget: usize) -> Result<bool> {
        let pager = self.store.pager();
        match &mut state.phase {
            Phase::Learn(at) => {
                let mut left = budget * LOOKS;
                let end = loop {
                    if left == 0 {
                        break false;
                    }
                    let mut looked = 0;
                    let mut pages = Pages::new(|id, _| {
                        pager.mark_used(id);
                        looked += 1;
                        Ok(())
                    });
                    if self.walk_on(at, &mut pages)?.is_none() {
                        break true;
                    }
                    state.looked += looked as u64;
                    left = left.saturating_sub(looked);
                };
                if end {
                    state.phase = Phase::Switch;
                }
                Ok(false)
            }
            Phase::Switch => {
                let record = {
                    let _w = self.exclusive(Holder::Compaction);
                    let txn = self.store.begin()?;
                    pager.unlist_free_pages();
                    let record = txn.place()?;
                    pager.allocate_from_map();
                    record
                };
                state.phase = Phase::Move {
                    at: Position::START,
                    limit: pager.used_pages(),
                    pass: 1,
                };
                record.write()?;
                Ok(false)
            }
            Phase::Move { at, limit, pass } => {
                let (limit, pass) = (*limit, *pass);
                let mut left = budget * LOOKS;
                let most = state.moved + budget as u64;
                let end = loop {
                    if left == 0 || state.moved >= most {
                        break false;
                    }
                    let mut next = Behind {
                        limit,
                        started: Instant::now(),
                        looked: 0,
                        found: false,
                        key: None,
                    };
                    let Some(spot) = self.walk_on(at, &mut next)? else {
                        break true;
                    };
                    state.looked += next.looked as u64;
                    left = left.saturating_sub(next.looked);
                    if next.found
                        && self.move_leaf(spot, next.key.as_deref(), limit, &mut state.moved)?
                    {
                        break true;
                    }
                };
                if end {
                    state.phase = Phase::Cut { pass };
                }
                Ok(false)
            }
            Phase::Cut { pass } => {
                let _w = self.exclusive(Holder::Compaction);
                let used = pager.used_pages();
                let gaps = pager.page_count().saturating_sub(used);
                // Commits may have taken pages behind the limit meanwhile.
                let worth_it = gaps > (used / 100).max(64);
                let txn = self.store.begin()?;
                if (worth_it && *pass < PASSES) || !pager.cut(budget)? {
                    txn.rollback();
                    let pass = *pass + 1;
                    state.phase = Phase::Move {
                        at: Position::START,
                        limit: used,
                        pass,
                    };
                    return Ok(false);
                }
                let record = txn.place()?;
                pager.forget_space();
                drop(_w);
                record.write()?;
                // The file gets shorter once a checkpoint has saved that
                // nothing needs its end. If this one fails, the next one does.
                let _ = self.checkpoint();
                Ok(true)
            }
        }
    }

    /// Move the pages from `limit` on that belong to the leaf of `key` in the
    /// tree at `spot`. Returns whether no page before `limit` is free any more.
    pub(super) fn move_leaf(
        &self,
        spot: Spot,
        key: Option<&[u8]>,
        limit: PageId,
        moved: &mut u64,
    ) -> Result<bool> {
        loop {
            let progress = self.move_slice(spot, key, limit, moved)?;
            self.checkpoint_backstop(); // without the latch
            match progress {
                Progress::More => self.let_waiters_in(PATIENCE),
                Progress::Done => return Ok(false),
                Progress::Full => return Ok(true),
            }
        }
    }

    /// One slice of that: one hold of the latch, one log record.
    fn move_slice(
        &self,
        spot: Spot,
        key: Option<&[u8]>,
        limit: PageId,
        moved: &mut u64,
    ) -> Result<Progress> {
        let _w = self.exclusive(Holder::Compaction);
        let started = Instant::now();
        // The tree may be gone by now.
        let Some((_, root)) = self.tree_from(spot)?.filter(|&(found, _)| found == spot) else {
            return Ok(Progress::Done);
        };
        let txn = self.store.begin()?;
        let pager = txn.pager();
        let mut tree = BTree::open(Arc::clone(pager), root)?.with_owner(spot.owner());
        let mut count = 0;
        // Every slice moves something, however long it takes to get there.
        let progress = tree.move_leaf(key, limit, &mut count, &mut || {
            let changed = pager.batch_len();
            changed >= SLICE_PAGES || (changed > 0 && started.elapsed() >= SLICE_TIME)
        })?;
        if pager.batch_len() == 0 {
            txn.rollback();
            return Ok(progress);
        }
        let new_root = (tree.root() != root).then(|| tree.root());
        match (spot, new_root) {
            (_, None) => {}
            (Spot::Directory, Some(root)) => pager.set_root(DIRECTORY_SLOT, root),
            // The same version again, with its root's new place.
            (Spot::Tree { number, ts }, Some(root)) => {
                self.directory()?
                    .put(&dir_key(number), ts, &root_value(root))?;
            }
        }
        let record = txn.place()?;
        if let (Spot::Tree { number, .. }, Some(_)) = (spot, new_root) {
            lock(&self.directory_cache).remove(&number);
        }
        *moved += count;
        drop(_w);
        record.write()?;
        Ok(progress)
    }
}
