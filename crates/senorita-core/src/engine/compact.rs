//! Making the data file smaller while the cluster is in use (M5 design,
//! section 6).
//!
//! Vacuum frees pages for reuse, but they stay where they are. A compaction
//! moves pages from the end of the file into the gaps and cuts the file:
//!
//! 1. **Learn** which pages are in use, by walking all trees. Commits go on in
//!    between; the pager keeps the map right (`pager/space.rs`).
//! 2. **Switch** from the free list to the map. Root slot [`SPACE_SLOT`] says
//!    so, because after a crash the list is gone: then free pages are lost,
//!    not damaged, and the next open starts a compaction to find them.
//! 3. **Move** what lies behind the new end of the file, tree by tree.
//! 4. **Cut** the file, and make a new list of what is still free.
//!
//! Every step holds the structure latch for a few milliseconds at most.

use std::ops::Bound;
use std::sync::Arc;

use super::{DIRECTORY_OWNER, DIRECTORY_SLOT, Engine, dir_key, lock, owner_of, read, root_value};
use super::{Holder, TreeId, parse_root, tree_number};
use crate::btree::{BTree, Progress};
use crate::error::{Error, Result};
use crate::mvcc::{self, Ts};
use crate::pager::{PageId, PageMap, Pager, SPACE_SLOT};

/// Pages a step looks at for each one it may change.
const LOOKS: usize = 8;
/// How often to go through the trees again for pages that were allocated
/// behind the new end meanwhile.
const PASSES: u32 = 4;

/// A tree on the way through all of them. Trees that were dropped but not yet
/// freed count too.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Spot {
    /// The tree that has the roots of all others.
    Directory,
    /// The version of a tree that was created at `ts`.
    Tree { number: TreeId, ts: Ts },
}

impl Spot {
    /// Where to look for the next one.
    fn after(self) -> Self {
        match self {
            Self::Directory => Self::Tree {
                number: 0,
                ts: Ts::MAX,
            },
            Self::Tree { number, ts: 0 } => Self::Tree {
                number: number + 1,
                ts: Ts::MAX,
            },
            Self::Tree { number, ts } => Self::Tree { number, ts: ts - 1 },
        }
    }

    fn owner(self) -> u64 {
        match self {
            Self::Directory => DIRECTORY_OWNER,
            Self::Tree { number, .. } => owner_of(number),
        }
    }
}

/// How far a walk over all trees got: in this tree, at the leaf of this key.
#[derive(Clone, Debug)]
struct Position {
    spot: Spot,
    key: Option<Vec<u8>>,
}

impl Position {
    const START: Self = Self {
        spot: Spot::Directory,
        key: None,
    };

    fn next_tree(&mut self) {
        *self = Self {
            spot: self.spot.after(),
            key: None,
        };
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

/// What the pages of a cluster are used for ([`Engine::check_space`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Space {
    pub used: u64,
    /// On the free list.
    pub free: u64,
    /// Neither: lost until the next compaction.
    pub lost: u64,
}

impl Engine {
    /// The tree at `spot`, or the next one after it, and its root page.
    /// Caller holds the latch.
    fn tree_from(&self, spot: Spot) -> Result<Option<(Spot, PageId)>> {
        let Spot::Tree { number, ts } = spot else {
            return Ok(Some((spot, self.store.pager().root(DIRECTORY_SLOT))));
        };
        let directory = self.directory()?;
        let from = mvcc::escape(&dir_key(number));
        for group in directory.groups(Bound::Included(&from))? {
            let group = group?;
            let found = tree_number(&group.escaped)?;
            for stored in group.versions {
                let created = stored.version.ts;
                if stored.version.tombstone || (found == number && created > ts) {
                    continue;
                }
                let root = parse_root(&directory.payload(stored.value)?, found)?;
                let spot = Spot::Tree {
                    number: found,
                    ts: created,
                };
                return Ok(Some((spot, root)));
            }
        }
        Ok(None)
    }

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
                // Readers may go on: this only looks.
                let _r = read(&self.latch);
                let mut left = budget * LOOKS;
                while left > 0 {
                    let Some((spot, root)) = self.tree_from(at.spot)? else {
                        state.phase = Phase::Switch;
                        break;
                    };
                    if spot != at.spot {
                        *at = Position { spot, key: None };
                    }
                    let tree = BTree::open(Arc::clone(pager), root)?;
                    let mut seen = 0;
                    let next = tree.visit_pages(at.key.as_deref(), left, &mut |id| {
                        pager.mark_used(id);
                        seen += 1;
                    })?;
                    left = left.saturating_sub(seen.max(1));
                    state.looked += seen as u64;
                    match next {
                        Some(key) => at.key = Some(key),
                        None => at.next_tree(),
                    }
                }
                Ok(false)
            }
            Phase::Switch => {
                let _w = self.exclusive(Holder::Compaction);
                let txn = self.store.begin()?;
                pager.unlist_free_pages();
                txn.append()?;
                pager.allocate_from_map();
                state.phase = Phase::Move {
                    at: Position::START,
                    limit: pager.used_pages(),
                    pass: 1,
                };
                Ok(false)
            }
            Phase::Move { at, limit, pass } => {
                let _w = self.exclusive(Holder::Compaction);
                let mut left = budget * LOOKS;
                let end = self.move_some(at, *limit, budget, &mut left, &mut state.moved)?;
                state.looked += (budget * LOOKS - left) as u64;
                if end {
                    let pass = *pass;
                    state.phase = Phase::Cut { pass };
                }
                drop(_w);
                self.checkpoint_backstop(); // without the latch
                Ok(false)
            }
            Phase::Cut { pass } => {
                // For the checkpoint at the end, before the latch.
                let mut turn = lock(&self.checkpointing);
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
                txn.append()?;
                pager.forget_space();
                let _ = self.run_checkpoint(&mut turn); // shortens the file
                Ok(true)
            }
        }
    }

    /// Move pages from `limit` on before it, in one log transaction. Returns
    /// whether the walk is over: at its end, or because no page before `limit`
    /// is free any more. Caller holds the latch alone.
    fn move_some(
        &self,
        at: &mut Position,
        limit: PageId,
        budget: usize,
        left: &mut usize,
        moved: &mut u64,
    ) -> Result<bool> {
        let mut here = at.clone();
        let mut count = 0;
        let mut changed = Vec::new();
        let txn = self.store.begin()?;
        let pager = txn.pager();
        let over = loop {
            if pager.batch_len() >= budget || *left == 0 {
                break false;
            }
            let Some((spot, root)) = self.tree_from(here.spot)? else {
                break true;
            };
            if spot != here.spot {
                here = Position { spot, key: None };
            }
            let mut tree = BTree::open(Arc::clone(pager), root)?.with_owner(spot.owner());
            let progress = tree.move_pages(here.key.take(), limit, budget, left, &mut count)?;
            if tree.root() != root {
                match spot {
                    Spot::Directory => pager.set_root(DIRECTORY_SLOT, tree.root()),
                    Spot::Tree { number, ts } => {
                        // The same version again, with its root's new place.
                        let root = root_value(tree.root());
                        self.directory()?.put(&dir_key(number), ts, &root)?;
                        changed.push(number);
                    }
                }
            }
            match progress {
                Progress::More(key) => {
                    here.key = key;
                    break false;
                }
                Progress::Done => here.next_tree(),
                Progress::Full => break true,
            }
        };
        if pager.batch_len() == 0 {
            txn.rollback();
        } else {
            txn.append()?;
        }
        let mut cache = lock(&self.directory_cache);
        for tree in changed {
            cache.remove(&tree);
        }
        *moved += count;
        *at = here;
        Ok(over)
    }

    /// Account for every page: used by exactly one place in one tree, or on
    /// the free list, or lost. Anything else is damage. Commits wait until it
    /// is done.
    pub fn check_space(&self) -> Result<Space> {
        let _r = read(&self.latch);
        let pager = self.store.pager();
        let count = pager.page_count();
        let mut map = PageMap::default();
        map.insert(0);
        map.insert(1);
        let mut twice = None;
        let mut spot = Spot::Directory;
        while let Some((found, root)) = self.tree_from(spot)? {
            // The walk comes by inner pages many times, once for each leaf.
            let mut this = PageMap::default();
            BTree::open(Arc::clone(pager), root)?.visit_pages(None, usize::MAX, &mut |id| {
                if this.insert(id) && !map.insert(id) {
                    twice.get_or_insert(id);
                }
            })?;
            spot = found.after();
        }
        let used = map.len();
        let mut free = 0;
        let listed = pager.root(SPACE_SLOT) == 0;
        if listed {
            pager.walk_free_list(|id| {
                free += 1;
                if !map.insert(id) {
                    twice.get_or_insert(id);
                }
                Ok(())
            })?;
        }
        if let Some(id) = twice {
            return Err(Error::Corruption(format!(
                "page {id} is used in two places"
            )));
        }
        if map.highest().is_some_and(|id| id >= count) {
            return Err(Error::Corruption(format!(
                "a tree has pages behind the end of the file, at page {count}"
            )));
        }
        let rest = count - map.len();
        Ok(if listed {
            let lost = rest;
            Space { used, free, lost }
        } else {
            // A compaction is sorting that out.
            Space {
                used,
                free: rest,
                lost: 0,
            }
        })
    }
}
