//! Walking over the pages of all trees while the cluster is in use.
//!
//! It goes in parts, each with the latch shared for [`PART`] or so, and
//! commits get in between them. Every part verifies what it walks over
//! (`btree/check.rs`), so whoever learns something from the pages knows that
//! the trees are whole.

use std::sync::Arc;
use std::time::{Duration, Instant};

use super::{DIRECTORY_OWNER, DIRECTORY_SLOT, Engine, HOLD, TreeId};
use super::{dir_key, owner_of, parse_root, tree_number};
use crate::btree::{Along, BTree};
use crate::error::Result;
use crate::mvcc::{self, Ts};
use crate::pager::PageId;

/// How long a part takes. In this crate's tests it ends wherever it may.
pub(super) const PART: Duration = if cfg!(test) { Duration::ZERO } else { HOLD };

/// A tree on the way through all of them. Trees that were dropped but not yet
/// freed count too.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Spot {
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

    pub(super) fn owner(self) -> u64 {
        match self {
            Self::Directory => DIRECTORY_OWNER,
            Self::Tree { number, .. } => owner_of(number),
        }
    }
}

/// How far a walk over all trees got: in this tree, at this key.
#[derive(Clone, Debug)]
pub(super) struct Position {
    pub(super) spot: Spot,
    pub(super) key: Option<Vec<u8>>,
}

impl Position {
    pub(super) const START: Self = Self {
        spot: Spot::Directory,
        key: None,
    };

    pub(super) fn next_tree(&mut self) {
        *self = Self {
            spot: self.spot.after(),
            key: None,
        };
    }
}

/// Shows every page to `see`, with whether the part before came by it, too.
pub(super) struct Pages<F> {
    see: F,
    started: Instant,
}

impl<F: FnMut(PageId, bool) -> Result<()>> Pages<F> {
    pub(super) fn new(see: F) -> Self {
        let started = Instant::now();
        Self { see, started }
    }
}

impl<F: FnMut(PageId, bool) -> Result<()>> Along for Pages<F> {
    fn begin(&mut self) {
        self.started = Instant::now();
    }

    fn page(&mut self, id: PageId, again: bool) -> Result<()> {
        (self.see)(id, again)
    }

    fn enough(&mut self, _: &[u8]) -> bool {
        self.started.elapsed() >= PART
    }
}

impl Engine {
    /// The tree at `spot`, or the next one after it, and its root page.
    /// Caller holds the latch.
    pub(super) fn tree_from(&self, spot: Spot) -> Result<Option<(Spot, PageId)>> {
        let Spot::Tree { number, ts } = spot else {
            return Ok(Some((spot, self.store.pager().root(DIRECTORY_SLOT))));
        };
        let directory = self.directory()?;
        let from = mvcc::escape(&dir_key(number));
        for group in directory.groups(Some(&from))? {
            let group = group?;
            let found = tree_number(&group.escaped)?;
            for stored in group.versions {
                let created = stored.version.ts;
                if stored.version.tombstone || (found == number && created > ts) {
                    continue;
                }
                let root = parse_root(&stored.value, found)?;
                let spot = Spot::Tree {
                    number: found,
                    ts: created,
                };
                return Ok(Some((spot, root)));
            }
        }
        Ok(None)
    }

    /// Go on with a walk over all trees for one part, until `along` has
    /// enough or the tree ends. Returns the tree that it was in, or `None`
    /// if there is none left.
    pub(super) fn walk_on(&self, at: &mut Position, along: &mut dyn Along) -> Result<Option<Spot>> {
        let _r = self.next_reader();
        let Some((spot, root)) = self.tree_from(at.spot)? else {
            return Ok(None);
        };
        if spot != at.spot {
            *at = Position { spot, key: None };
        }
        let tree = BTree::open(Arc::clone(self.store.pager()), root)?;
        at.key = tree.check_part(at.key.as_deref(), along)?.1;
        if at.key.is_none() {
            at.next_tree();
        }
        Ok(Some(spot))
    }
}
