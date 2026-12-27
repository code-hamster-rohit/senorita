//! Verifying a tree, whole or in parts, with commits in between.
//!
//! A part goes on after the last key that the one before checked, and begins
//! in the leaf where that key is or would be. So every leaf is compared with
//! the next one within one part, whatever was committed since.

use super::node::{Cells, ValueRef};
use super::{BTree, MAX_DEPTH, below, overflow};
use crate::error::{Error, Result};
use crate::pager::{PageId, PageRef, PageType};

/// Shape of a tree, from [`BTree::check`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TreeStats {
    pub depth: usize,
    pub entries: u64,
    pub leaf_pages: u64,
    pub internal_pages: u64,
    pub overflow_pages: u64,
}

/// Who goes along with a check, and says how long it goes on.
pub(crate) trait Along {
    /// A part begins.
    fn begin(&mut self) {}

    /// The tree has this page, and it could be read. `again`: the part before
    /// came by it, too.
    fn page(&mut self, _id: PageId, _again: bool) -> Result<()> {
        Ok(())
    }

    /// The tree has this entry.
    fn entry(&mut self, _key: &[u8], _value: ValueRef<'_>) -> Result<()> {
        Ok(())
    }

    /// Whether to stop here, after this key. Asked after each leaf that has
    /// keys, and after each overflow chain.
    fn enough(&mut self, _key: &[u8]) -> bool {
        false
    }
}

/// Nobody: the whole tree, at once.
impl Along for () {}

/// The keys that a page may have: from the first on, and before the second.
#[derive(Clone, Copy)]
struct Bounds<'k>(Option<&'k [u8]>, Option<&'k [u8]>);

impl Bounds<'_> {
    fn have(self, key: &[u8]) -> bool {
        self.0.is_none_or(|low| key >= low) && self.1.is_none_or(|high| key < high)
    }
}

/// One part of a check on its way.
struct Part<'a> {
    tree: &'a BTree,
    /// The parts before checked everything up to this key.
    after: Option<&'a [u8]>,
    along: &'a mut dyn Along,
    stats: TreeStats,
    /// The last leaf, and the one that it names as the next.
    last: Option<(PageId, PageId)>,
    /// `along` had enough: the last key that was checked.
    stopped: Option<Vec<u8>>,
}

impl BTree {
    /// Verify the whole tree: key order, separator bounds, equal leaf depth,
    /// sibling links and overflow chains.
    pub fn check(&self) -> Result<TreeStats> {
        self.check_part(None, &mut ()).map(|(stats, _)| stats)
    }

    /// [`BTree::check`], after the key `after` and until `along` has enough.
    /// Returns the shape of what it checked, and the last key: the next part
    /// goes on after that. `None`: this was the last part.
    pub(crate) fn check_part(
        &self,
        after: Option<&[u8]>,
        along: &mut dyn Along,
    ) -> Result<(TreeStats, Option<Vec<u8>>)> {
        let _r = self.read_lock();
        along.begin();
        let mut part = Part {
            tree: self,
            after,
            along,
            stats: TreeStats::default(),
            last: None,
            stopped: None,
        };
        part.node(self.root, Bounds(None, None), 1)?;
        match part.last {
            Some((leaf, next)) if next != 0 && part.stopped.is_none() => Err(Error::Corruption(
                format!("B+tree page {leaf}: the last leaf says that {next} comes after it"),
            )),
            _ => Ok((part.stats, part.stopped)),
        }
    }
}

impl Part<'_> {
    /// Check page `id` and what is below it.
    fn node(&mut self, id: PageId, bounds: Bounds<'_>, depth: usize) -> Result<()> {
        // A damaged tree can have a loop, and every level takes some stack.
        if depth > MAX_DEPTH + 1 {
            return Err(bad(id, &format!("deeper than {MAX_DEPTH} levels")));
        }
        // Read first: a damaged parent can name a page far behind the end of
        // the file.
        let page = self.tree.pager.read(id)?;
        // The way to the first leaf of a part, and that leaf.
        let again = self.after.is_some() && self.last.is_none();
        self.along.page(id, again)?;
        if page.page_type() == PageType::BTreeLeaf {
            return self.leaf(&page, bounds, depth);
        }
        drop(page);
        let (entries, rightmost) = self.tree.load_internal(id)?;
        if entries.is_empty() {
            return Err(bad(id, "internal node without separators"));
        }
        self.stats.internal_pages += 1;
        let mut low = bounds.0;
        for (key, child) in &entries {
            if !bounds.have(key) {
                return Err(bad(id, "separator outside its parent's range"));
            }
            if self.after.is_none_or(|after| after < key.as_slice()) {
                self.node(*child, Bounds(low, Some(key)), depth + 1)?;
                if self.stopped.is_some() {
                    return Ok(());
                }
            }
            low = Some(key);
        }
        self.node(rightmost, Bounds(low, bounds.1), depth + 1)
    }

    fn leaf(&mut self, page: &PageRef<'_>, bounds: Bounds<'_>, depth: usize) -> Result<()> {
        let (id, body) = (page.id(), page.body());
        let cells = Cells::new(body, id)?;
        cells.check(PageType::BTreeLeaf)?;
        if self.stats.depth == 0 {
            self.stats.depth = depth;
        } else if self.stats.depth != depth {
            let others = self.stats.depth;
            let what = format!("leaf at depth {depth}, others at {others}");
            return Err(bad(id, &what));
        }
        // The links follow the order of the leaves in the tree.
        let (before, named) = match self.last.replace((id, cells.link())) {
            Some(last) => last,
            None if self.after.is_some() => (cells.prev(), id), // the part before did that
            None => (0, id),
        };
        if cells.prev() != before || named != id {
            let prev = cells.prev();
            let what = format!(
                "it comes after leaf {before}, which names {named} as the next one, and it \
                 names {prev} as the one before"
            );
            return Err(bad(id, &what));
        }
        self.stats.leaf_pages += 1;
        let Some(last) = cells.len().checked_sub(1) else {
            return Ok(()); // the root of an empty tree
        };
        // The keys between these two increase.
        if !bounds.have(cells.leaf_key(0)?) || !bounds.have(cells.leaf_key(last)?) {
            return Err(bad(id, "key outside its parent's separator range"));
        }
        let first = match self.after {
            Some(after) => below(&cells, after, true)?,
            None => 0,
        };
        for i in first..=last {
            let cell = cells.leaf_cell(i)?;
            let key = cell.key(body);
            self.stats.entries += 1;
            self.along.entry(key, cell.value(body))?;
            if let Some((len, first)) = cell.chain {
                let mut page = |id| self.along.page(id, false);
                let pages = overflow::check_chain(&self.tree.pager, first, len, &mut page)?;
                self.stats.overflow_pages += pages as u64;
            } else if i < last {
                continue;
            }
            // Only here: every part gets at least one key further.
            if self.along.enough(key) {
                self.stopped = Some(key.to_vec());
                break;
            }
        }
        Ok(())
    }
}

fn bad(id: PageId, what: &str) -> Error {
    Error::Corruption(format!("B+tree page {id}: {what}"))
}
