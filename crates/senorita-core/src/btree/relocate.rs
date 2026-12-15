//! Walking and moving the pages of a tree, for a compaction (M5 design,
//! section 6).
//!
//! Both go leaf by leaf in key order and can stop after any of them: the key
//! where the next leaf starts says where to go on, whatever was committed in
//! between. Moving a page is complete in itself (its copy, the pointer to it
//! and its neighbours' links), so it may also stop between two pages.

use super::node::Cells;
use super::{BTree, Node, Path, Value, overflow, set_pointer};
use crate::error::{Error, Result};
use crate::pager::page::{read_u64, write_u64};
use crate::pager::{PageId, PageType};

/// How far [`BTree::move_pages`] got.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Progress {
    /// Call again with this key, in another batch.
    More(Option<Vec<u8>>),
    /// The whole tree is done.
    Done,
    /// No free page is left before the limit.
    Full,
}

impl BTree {
    /// The way to the leaf that holds (or would hold) `key`, `None` for the
    /// first one, and the key where the next leaf starts, if there is one.
    fn leaf_at(&self, key: Option<&[u8]>) -> Result<(Path, PageId, Option<Vec<u8>>)> {
        let mut path = Path::new();
        let mut next = None;
        let mut id = self.root;
        for _ in 0..=64 {
            let page = self.pager.read(id)?;
            match page.page_type() {
                PageType::BTreeLeaf => return Ok((path, id, next)),
                PageType::BTreeInternal => {
                    let cells = Cells::new(page.body(), id)?;
                    let (index, child) = match key {
                        Some(key) => cells.child_for(key)?,
                        None if cells.len() == 0 => (0, cells.link()),
                        None => (0, cells.internal(0)?.1),
                    };
                    if index < cells.len() {
                        next = Some(cells.internal(index)?.0.to_vec());
                    }
                    path.push((id, index));
                    id = child;
                }
                other => {
                    return Err(Error::Corruption(format!(
                        "B+tree page {id}: expected a B+tree page, found {other:?}"
                    )));
                }
            }
        }
        Err(Error::Corruption("B+tree is deeper than 64 levels".into()))
    }

    /// Hand every page of the tree to `visit`, from the leaf of `from` on
    /// (`None`: from the first), until about `budget` pages were visited.
    /// Inner pages come more than once. Returns the key to go on from, or
    /// `None` at the end.
    pub fn visit_pages(
        &self,
        from: Option<&[u8]>,
        budget: usize,
        visit: &mut dyn FnMut(PageId),
    ) -> Result<Option<Vec<u8>>> {
        let _r = self.read_lock();
        let mut from = from.map(<[u8]>::to_vec);
        let mut visited = 0;
        loop {
            let (path, leaf, next) = self.leaf_at(from.as_deref())?;
            for (id, _) in path {
                visit(id);
            }
            visit(leaf);
            visited += 1;
            for (_, first) in self.chains_of(leaf)? {
                visited += overflow::visit_chain(&self.pager, first, visit)?;
            }
            match next {
                None => return Ok(None),
                next if visited >= budget => return Ok(next),
                next => from = next,
            }
        }
    }

    /// The entries of a leaf whose values are in overflow chains: each one's
    /// position, and where its chain starts.
    fn chains_of(&self, leaf: PageId) -> Result<Vec<(usize, PageId)>> {
        let page = self.pager.read(leaf)?;
        let cells = Cells::new(page.body(), leaf)?;
        let mut chains = Vec::new();
        for i in 0..cells.len() {
            if let (_, Value::Overflow { first, .. }) = cells.leaf_entry(i)? {
                chains.push((i, first));
            }
        }
        Ok(chains)
    }

    /// Move pages from `limit` on to free pages before it ([`crate::pager::Pager::allocate_below`]),
    /// from the leaf of `from` on, until about `budget` pages changed in the
    /// open batch or `looks` pages were looked at (which it counts down). Adds
    /// the number of pages moved to `moved`.
    ///
    /// The root can move as well: whoever keeps its id must look at
    /// [`BTree::root`] afterwards.
    pub fn move_pages(
        &mut self,
        from: Option<Vec<u8>>,
        limit: PageId,
        budget: usize,
        looks: &mut usize,
        moved: &mut u64,
    ) -> Result<Progress> {
        let mut from = from;
        loop {
            *looks = looks.saturating_sub(1);
            let (mut path, mut leaf, next) = self.leaf_at(from.as_deref())?;
            // From the top, so the page that points to the next one is where
            // it will stay.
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
            for (index, first) in self.chains_of(leaf)? {
                match self.move_chain((leaf, index), first, limit, budget, moved)? {
                    Progress::Done => {}
                    Progress::More(_) => return Ok(Progress::More(from)),
                    Progress::Full => return Ok(Progress::Full),
                }
            }
            match next {
                None => return Ok(Progress::Done),
                next if *looks == 0 || self.pager.batch_len() >= budget => {
                    return Ok(Progress::More(next));
                }
                next => from = next,
            }
        }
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
        if let Node::Leaf { prev, next, .. } = self.load(new)? {
            if prev != 0 {
                self.relink(prev, None, Some(new))?;
            }
            if next != 0 {
                self.relink(next, Some(new), None)?;
            }
        }
        match above {
            Some((above, index)) => {
                let mut node = self.load(above)?;
                set_pointer(&mut node, index, new);
                self.store(above, &node)?;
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

    /// Move the overflow pages of one value: the one at `index` in `leaf`,
    /// whose chain starts at `first`.
    fn move_chain(
        &self,
        (leaf, index): (PageId, usize),
        first: PageId,
        limit: PageId,
        budget: usize,
        moved: &mut u64,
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
                if self.pager.batch_len() >= budget {
                    return Ok(Progress::More(None));
                }
                let Some(new) = self.copy_below(id, limit)? else {
                    return Ok(Progress::Full);
                };
                match before {
                    Some(before) => write_u64(self.pager.write(before)?.body_mut(), 0, new),
                    None => {
                        let mut node = self.load(leaf)?;
                        if let Node::Leaf { entries, .. } = &mut node
                            && let Value::Overflow { first, .. } = &mut entries[index].1
                        {
                            *first = new;
                        }
                        self.store(leaf, &node)?;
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
