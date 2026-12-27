//! Moving the pages of a tree, for a compaction (M5 design, section 6).
//!
//! It goes leaf by leaf: the pages on the way to it, the leaf itself, and the
//! overflow pages of its values. Moving a page is complete in itself (its
//! copy, the pointer to it and its neighbours' links), so it may stop between
//! any two pages.

use super::node::{self, Cells};
use super::{BTree, Path, To};
use crate::error::{Error, Result};
use crate::pager::page::{read_u64, write_u64};
use crate::pager::{PageId, PageType};

/// How far [`BTree::move_leaf`] got.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Progress {
    /// Call it again, in another batch.
    More,
    /// All of them are done.
    Done,
    /// No free page is left before the limit.
    Full,
}

impl BTree {
    /// The entries of a leaf whose values are in overflow chains: each one's
    /// position, its length, and where its chain starts.
    fn chains_of(&self, leaf: PageId) -> Result<Vec<(usize, (u32, PageId))>> {
        let page = self.pager.read(leaf)?;
        let cells = Cells::new(page.body(), leaf)?;
        let mut chains = Vec::new();
        for i in 0..cells.len() {
            if let Some(chain) = cells.leaf_cell(i)?.chain {
                chains.push((i, chain));
            }
        }
        Ok(chains)
    }

    /// Move the pages that belong to the leaf of `key` (`None`: to the first
    /// one) and lie from `limit` on: to free pages before it
    /// ([`crate::pager::Pager::allocate_below`]), and until `enough`, which is
    /// asked before each overflow page. Adds the number of pages to `moved`.
    ///
    /// The root can move as well: whoever keeps its id must look at
    /// [`BTree::root`] afterwards.
    pub(crate) fn move_leaf(
        &mut self,
        key: Option<&[u8]>,
        limit: PageId,
        moved: &mut u64,
        enough: &mut dyn FnMut() -> bool,
    ) -> Result<Progress> {
        let mut path = Path::new();
        let mut leaf = self
            .descend(key.map_or(To::First, To::Key), Some(&mut path))?
            .id();
        // From the top, so the page that points to the next one is where it
        // will stay.
        for depth in 0..=path.len() {
            let id = path.get(depth).map_or(leaf, |&(id, _)| id);
            if id < limit {
                continue;
            }
            let above = depth.checked_sub(1).map(|above| path[above]);
            let Some(new) = self.move_node(id, above, limit)? else {
                return Ok(Progress::Full);
            };
            *moved += 1;
            match path.get_mut(depth) {
                Some(step) => step.0 = new,
                None => leaf = new,
            }
        }
        for (index, chain) in self.chains_of(leaf)? {
            match self.move_chain((leaf, index), chain, limit, moved, enough)? {
                Progress::Done => {}
                stopped => return Ok(stopped),
            }
        }
        Ok(Progress::Done)
    }

    /// Move one node. `above`: the page that points to it, and which of its
    /// pointers does; `None` for the root.
    fn move_node(
        &mut self,
        id: PageId,
        above: Option<(PageId, usize)>,
        limit: PageId,
    ) -> Result<Option<PageId>> {
        let Some(new) = self.copy_below(id, limit)? else {
            return Ok(None);
        };
        let (prev, next) = {
            let page = self.pager.read(new)?;
            let cells = Cells::new(page.body(), new)?;
            match page.page_type() {
                PageType::BTreeLeaf => (cells.prev(), cells.link()),
                _ => (0, 0), // internal nodes have no neighbours
            }
        };
        if prev != 0 {
            self.relink(prev, None, Some(new))?;
        }
        if next != 0 {
            self.relink(next, Some(new), None)?;
        }
        match above {
            Some((above, index)) => {
                node::set_child(self.write(above)?.body_mut(), index, new, above)?;
            }
            None => self.root = new,
        }
        self.pager.free(id)?;
        Ok(Some(new))
    }

    /// Copy page `id` to a free page before `limit`.
    fn copy_below(&self, id: PageId, limit: PageId) -> Result<Option<PageId>> {
        let kind = self.pager.read(id)?.page_type();
        let Some(mut copy) = self.pager.allocate_below(kind, limit)? else {
            return Ok(None);
        };
        copy.copy_from(&self.pager.read(id)?);
        if self.owner != 0 {
            copy.set_owner(self.owner);
        }
        Ok(Some(copy.id()))
    }

    /// Move the overflow pages of one value: the one at `index` in `leaf`, of
    /// `len` bytes, whose chain starts at `first`.
    fn move_chain(
        &self,
        (leaf, index): (PageId, usize),
        (len, first): (u32, PageId),
        limit: PageId,
        moved: &mut u64,
        enough: &mut dyn FnMut() -> bool,
    ) -> Result<Progress> {
        let mut id = first;
        let mut before = None;
        for _ in 0..self.pager.page_count() {
            if id == 0 {
                return Ok(Progress::Done);
            }
            let next = read_u64(self.pager.read(id)?.body(), 0);
            let mut at = id;
            if id >= limit {
                if enough() {
                    return Ok(Progress::More);
                }
                let Some(new) = self.copy_below(id, limit)? else {
                    return Ok(Progress::Full);
                };
                match before {
                    Some(before) => write_u64(self.pager.write(before)?.body_mut(), 0, new),
                    None => {
                        node::set_chain(self.write(leaf)?.body_mut(), index, (len, new), leaf)?;
                    }
                }
                self.pager.free(id)?;
                *moved += 1;
                at = new;
            }
            before = Some(at);
            id = next;
        }
        Err(Error::Corruption(format!(
            "the overflow chain of a value in leaf {leaf} loops"
        )))
    }
}
