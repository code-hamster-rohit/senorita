//! B+tree of byte-string keys and values (plan section 8.4).
//!
//! * Keys sort by plain byte comparison; Senorita's key encoding
//!   (`senorita.keys`) makes that order match value order.
//! * The root page id never changes, except when a compaction moves the root
//!   (`BTree::move_leaf`), so a tree is identified by its root.
//! * Inserts split full nodes by bytes; deletes merge an underfull node into a
//!   sibling when both fit in one page.
//! * Values too large for a leaf live in overflow chains.
//! * One tree-level lock: many readers or one writer. A walk over a range
//!   holds the read side until dropped. In the engine the lock is always free:
//!   there the structure latch keeps readers and writers apart.
//!
//! **Nodes stay where they are** (M7 design, steps 1 and 8). A descent
//! binary-searches the slot array of each internal node, and a walk hands out
//! the entries of a leaf where they lie: nothing is copied on the way. Writes
//! change only what they must: an insert that fits beside the slot array, a
//! value replaced by one of the same size, a delete, a leaf that takes the
//! cells of its underfull neighbour, a neighbour's link, a parent's pointers.
//! That is a few hundred bytes, and what the log records, instead of whole
//! pages. Only a node that must be packed or split, and merges of internal
//! nodes, are decoded, changed and encoded again.
//!
//! **Pages stay full.** Keys often come in order: ids are made from the time,
//! and so are the entries of an index for records with the same value. A split
//! then leaves the page behind the run almost full instead of half empty for
//! good ([`split_point`]). And the nodes above hold no more of a key than it
//! takes to tell two leaves apart ([`separator`]).

use std::ops::{Bound, Range};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::error::{Error, Result};
use crate::pager::{PageId, PageMut, PageRef, PageType, Pager};

mod check;
mod node;
mod overflow;
mod relocate;
#[cfg(test)]
mod tests;

pub(crate) use check::Along;
pub use check::TreeStats;
pub(crate) use node::ValueRef;
use node::{Cells, LEAF_CELL_FIXED, LeafCell, NODE_HEADER, Node, Run, SLOT};
pub use relocate::Progress;

/// For salvage, which reads pages without a pager or a whole tree.
pub(crate) mod raw {
    pub(crate) use super::node::{Cells, Value};
    pub(crate) use super::overflow::OVERFLOW_HEADER;
}

/// Internal nodes on the way to a leaf, at most. No tree of whole pages gets
/// near it: one that is deeper has a loop.
const MAX_DEPTH: usize = 64;

/// A path from the root: each internal page and the pointer index taken.
type Path = Vec<(PageId, usize)>;

/// What [`BTree::delete_run`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Deleted {
    /// It deleted this many keys. 0: the first one does not exist.
    Keys(usize),
    /// Nothing yet, but the value of the first key is shorter now.
    Shorter,
}

/// Where a descent goes.
#[derive(Clone, Copy)]
enum To<'k> {
    /// To the leaf that holds this key, or would hold it.
    Key(&'k [u8]),
    First,
    Last,
}

/// An ordered map from byte keys to byte values, stored in pages.
#[derive(Debug)]
pub struct BTree {
    pager: Arc<Pager>,
    root: PageId,
    /// Written into the header of every page: which tree it belongs to.
    owner: u64,
    lock: RwLock<()>,
    max_cell: usize,
}

/// Where to split a node that has no room for all of its cells: how many of
/// them go to the left page. `sizes` are theirs, and a page has `room` for
/// cells. Each page gets one at least. Of an internal node (`up` is 1, for a
/// leaf it is 0) the cell at the split goes up to the parent. `None`: there is
/// no such split, which happens only to a damaged node, whose cells can be
/// larger than any that is written.
///
/// The halves are as even as they can be, unless keys come in order (`run`: the
/// way, and the cell that came just now): then the page that the run leaves
/// behind keeps its cells, because nothing more will come for it. A sixteenth
/// of it stays free, for new versions of what is in it.
fn split_point(
    sizes: &[usize],
    room: usize,
    up: usize,
    run: Option<(Run, usize)>,
) -> Option<usize> {
    let total: usize = sizes.iter().sum();
    let mut left = 0;
    // (cells on the left, their bytes, the bytes on the right)
    let splits: Vec<(usize, usize, usize)> = (1..sizes.len().saturating_sub(up))
        .map(|at| {
            left += sizes[at - 1];
            (at, left, total - left - up * sizes[at])
        })
        .filter(|&(_, left, right)| left.max(right) <= room)
        .collect();
    let full = room - room / 16;
    let behind_the_run = match run {
        Some((Run::Up, new)) => splits
            .iter()
            .rfind(|&&(at, left, _)| at <= new + 1 && left <= full),
        Some((Run::Down, new)) => splits
            .iter()
            .find(|&&(at, _, right)| at >= new && right <= full),
        None => None,
    };
    behind_the_run
        .or_else(|| splits.iter().min_by_key(|(_, left, right)| left.max(right)))
        .map(|&(at, ..)| at)
}

/// What goes between two leaves, the last key of one and the first of the next:
/// the shortest key that is greater than `left`, and not greater than `right`.
///
/// Short, so a node above holds many. And low: keys that will come between the
/// two go to the right leaf where they can. So does a new version of its first
/// key, which sorts before the others, and a read of that key looks there at
/// once, and not at the end of the left leaf first.
fn separator<'k>(left: &[u8], right: &'k [u8]) -> &'k [u8] {
    let same = left.iter().zip(right).take_while(|(l, r)| l == r).count();
    &right[..right.len().min(same + 1)]
}

/// A new cell, as the split that makes room for it sees it.
struct New {
    /// Which cell of the node it is.
    at: usize,
    /// The run of inserts that it goes on with, and their number.
    seen: Option<(Run, usize)>,
    /// Whether no node comes before this one, and none after it.
    edges: (bool, bool),
}

impl New {
    /// Which way keys come in, in a node that has `len` cells now. The first
    /// key of a tree and its last one count as part of a run whatever came
    /// before them. Anywhere else a run must have brought a quarter of the
    /// cells: a few keys in order, in a tree that grows everywhere, are none.
    fn run(&self, len: usize) -> Option<Run> {
        match self.edges {
            (_, true) if self.at + 1 == len => Some(Run::Up),
            (true, _) if self.at == 0 => Some(Run::Down),
            _ => self
                .seen
                .filter(|(_, number)| number * 4 >= len)
                .map(|(run, _)| run),
        }
    }
}

/// How many keys of a leaf are less than `key`, or equal to it if `equal`.
fn below(cells: &Cells<'_>, key: &[u8], equal: bool) -> Result<usize> {
    Ok(match cells.search(key)? {
        Ok(i) => i + usize::from(equal),
        Err(i) => i,
    })
}

impl BTree {
    /// Create an empty tree (a single empty leaf as root).
    pub fn create(pager: Arc<Pager>) -> Result<Self> {
        Self::create_owned(pager, 0)
    }

    /// Like [`BTree::create`]; every page of the tree will say that it belongs
    /// to `owner`.
    pub fn create_owned(pager: Arc<Pager>, owner: u64) -> Result<Self> {
        let root = {
            let mut page = pager.allocate(PageType::BTreeLeaf)?;
            page.set_owner(owner);
            Node::Leaf {
                entries: Vec::new(),
                prev: 0,
                next: 0,
            }
            .encode(page.body_mut());
            page.id()
        };
        Ok(Self::with_root(pager, root).with_owner(owner))
    }

    /// Pages written from now on say that they belong to `owner`.
    #[must_use]
    pub fn with_owner(mut self, owner: u64) -> Self {
        self.owner = owner;
        self
    }

    /// Open the tree whose root is `root`.
    pub fn open(pager: Arc<Pager>, root: PageId) -> Result<Self> {
        let kind = pager.read(root)?.page_type();
        if !matches!(kind, PageType::BTreeLeaf | PageType::BTreeInternal) {
            return Err(Error::Corruption(format!(
                "page {root} is not a B+tree root (found {kind:?})"
            )));
        }
        Ok(Self::with_root(pager, root))
    }

    fn with_root(pager: Arc<Pager>, root: PageId) -> Self {
        // Four cells must always fit in a node, so splits leave both halves valid.
        let max_cell = (pager.body_size() - NODE_HEADER) / 4;
        Self {
            pager,
            root,
            owner: 0,
            lock: RwLock::new(()),
            max_cell,
        }
    }

    #[must_use]
    pub fn root(&self) -> PageId {
        self.root
    }

    /// Longest key the tree accepts (about a quarter of a page).
    #[must_use]
    pub fn max_key_len(&self) -> usize {
        self.max_cell - LEAF_CELL_FIXED - 8 - SLOT
    }

    fn read_lock(&self) -> RwLockReadGuard<'_, ()> {
        self.lock.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write_lock(&self) -> RwLockWriteGuard<'_, ()> {
        self.lock.write().unwrap_or_else(PoisonError::into_inner)
    }

    fn check_key(&self, key: &[u8]) -> Result<()> {
        if key.len() > self.max_key_len() {
            return Err(Error::InvalidArgument(format!(
                "key of {} bytes exceeds the maximum of {} for this page size",
                key.len(),
                self.max_key_len()
            )));
        }
        Ok(())
    }

    fn body_size(&self) -> usize {
        self.pager.body_size()
    }

    /// Below this many bytes, a node other than the root is underfull.
    fn min_fill(&self) -> usize {
        self.body_size() / 4
    }

    // --- pages ---------------------------------------------------------------------

    /// Leaf `id`, which another page names as one.
    fn leaf(&self, id: PageId) -> Result<PageRef<'_>> {
        let page = self.pager.read(id)?;
        if page.page_type() != PageType::BTreeLeaf {
            return Err(Error::Corruption(format!(
                "leaf sibling link points at non-leaf page {id}"
            )));
        }
        Ok(page)
    }

    fn load(&self, id: PageId) -> Result<Node> {
        let page = self.pager.read(id)?;
        Node::decode(page.page_type(), page.body(), id)
    }

    /// Page `id`, to be changed, and marked as one of this tree (pages from
    /// before M5 do not say so).
    fn write(&self, id: PageId) -> Result<PageMut<'_>> {
        let mut page = self.pager.write(id)?;
        if self.owner != 0 {
            page.set_owner(self.owner);
        }
        Ok(page)
    }

    fn store(&self, id: PageId, node: &Node) -> Result<()> {
        self.check_size(node)?;
        let mut page = self.write(id)?;
        page.set_page_type(node.page_type());
        node.encode(page.body_mut());
        Ok(())
    }

    fn allocate(&self, node: &Node) -> Result<PageId> {
        self.check_size(node)?;
        let mut page = self.pager.allocate(node.page_type())?;
        page.set_owner(self.owner);
        node.encode(page.body_mut());
        Ok(page.id())
    }

    /// Every node made of whole ones fits. One made of a damaged one, with a
    /// cell larger than any that is written, may not.
    fn check_size(&self, node: &Node) -> Result<()> {
        if node.size() <= self.body_size() {
            return Ok(());
        }
        Err(self.oversized())
    }

    fn oversized(&self) -> Error {
        Error::Corruption(format!(
            "the B+tree with root page {} has a cell that is larger than any that is written",
            self.root
        ))
    }

    /// The bytes of a value.
    fn read_value(&self, value: ValueRef<'_>) -> Result<Vec<u8>> {
        match value {
            ValueRef::Inline(data) => Ok(data.to_vec()),
            ValueRef::Overflow { len, first } => {
                overflow::read_chain(&self.pager, first, len, None)
            }
        }
    }

    /// The bytes after the first one of a value in an overflow chain, of which
    /// an entry gave the length and the first page. The first one must be
    /// `mark`.
    pub(crate) fn read_marked(&self, len: u32, first: PageId, mark: u8) -> Result<Vec<u8>> {
        overflow::read_chain(&self.pager, first, len, Some(mark))
    }

    /// Walk from the root to a leaf, which comes pinned. Internal nodes are
    /// searched where they lie. Records the path when given one.
    fn descend(&self, to: To<'_>, mut path: Option<&mut Path>) -> Result<PageRef<'_>> {
        let mut page = self.pager.read(self.root)?;
        for _ in 0..=MAX_DEPTH {
            let id = page.id();
            let (index, child) = match page.page_type() {
                PageType::BTreeLeaf => return Ok(page),
                PageType::BTreeInternal => {
                    let cells = Cells::new(page.body(), id)?;
                    match to {
                        To::Key(key) => cells.child_for(key)?,
                        To::First => (0, cells.child(0)?),
                        To::Last => (cells.len(), cells.link()),
                    }
                }
                other => {
                    return Err(Error::Corruption(format!(
                        "B+tree page {id}: expected a B+tree page, found {other:?}"
                    )));
                }
            };
            if let Some(path) = path.as_deref_mut() {
                path.push((id, index));
            }
            drop(page); // one page at a time: a small cache has few to spare
            page = self.pager.read(child)?;
        }
        Err(Error::Corruption(format!(
            "B+tree is deeper than {MAX_DEPTH} levels"
        )))
    }

    // --- reads ---------------------------------------------------------------------

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let _r = self.read_lock();
        let page = self.descend(To::Key(key), None)?;
        let cells = Cells::new(page.body(), page.id())?;
        match cells.search(key)? {
            Ok(i) => Ok(Some(self.read_value(cells.leaf(i)?.1)?)),
            Err(_) => Ok(None),
        }
    }

    /// Hand the first entry at or after `from` to `read`, where it lies: its
    /// key and its value. `None` if there is none. The fast path of point
    /// reads of versioned keys.
    pub(crate) fn seek<R>(
        &self,
        from: &[u8],
        read: impl FnOnce(&[u8], ValueRef<'_>) -> Result<R>,
    ) -> Result<Option<R>> {
        let _r = self.read_lock();
        self.find(from, read)
    }

    /// [`BTree::seek`], for a caller that holds the tree's lock.
    fn find<R>(
        &self,
        from: &[u8],
        read: impl FnOnce(&[u8], ValueRef<'_>) -> Result<R>,
    ) -> Result<Option<R>> {
        let mut page = self.descend(To::Key(from), None)?;
        let mut at = below(&Cells::new(page.body(), page.id())?, from, false)?;
        // `from` may sort after every key of its leaf: then the first key of a
        // following leaf is meant. Bounded, in case links loop.
        for _ in 0..self.pager.page_count() {
            let next = {
                let cells = Cells::new(page.body(), page.id())?;
                if at < cells.len() {
                    let (key, value) = cells.leaf(at)?;
                    return read(key, value).map(Some);
                }
                cells.link()
            };
            if next == 0 {
                return Ok(None);
            }
            drop(page);
            page = self.leaf(next)?;
            at = 0;
        }
        Err(Error::Corruption("leaf chain loops".into()))
    }

    /// Walk over the entries with keys in `[lo, hi]` (per the bounds),
    /// ascending or descending, where they lie.
    pub(crate) fn walk(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
    ) -> Result<Walk<'_>> {
        let (from, end) = if reverse { (hi, lo) } else { (lo, hi) };
        let mut walk = Walk {
            tree: self,
            _guard: self.read_lock(),
            reverse,
            leaf: None,
            cells: 0..0,
            current: None,
            from: from.map(<[u8]>::to_vec),
            end: end.map(<[u8]>::to_vec),
            ended: false,
            leaves: self.pager.page_count(),
        };
        walk.start()?;
        Ok(walk)
    }

    /// Iterate over copies of the entries with keys in `[lo, hi]` (per the
    /// bounds), ascending or descending.
    pub fn range(&self, lo: Bound<&[u8]>, hi: Bound<&[u8]>, reverse: bool) -> Result<Entries<'_>> {
        Ok(Entries {
            walk: self.walk(lo, hi, reverse)?,
            done: false,
        })
    }

    /// Iterate over every entry in key order.
    pub fn iter(&self) -> Result<Entries<'_>> {
        self.range(Bound::Unbounded, Bound::Unbounded, false)
    }

    // --- writes --------------------------------------------------------------------

    /// Insert or replace. Returns `true` if the key already existed.
    pub fn insert(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        Ok(self.insert_with(key, value, &[])?.0)
    }

    /// Insert or replace the first of `entries`, and insert those after it for as
    /// long as their keys ascend, and each belongs in the same leaf and fits there.
    /// Returns how many it did. Whoever has many entries calls this until all are in
    /// the tree: that looks for a leaf once, and not for each key.
    pub fn insert_run(&self, entries: &[(&[u8], &[u8])]) -> Result<usize> {
        let Some((&(key, value), more)) = entries.split_first() else {
            return Ok(0);
        };
        Ok(1 + self.insert_with(key, value, more)?.1)
    }

    /// Insert or replace, and go on with `more` ([`BTree::insert_run`]). Returns
    /// whether the key already existed, and how many of `more` it did.
    fn insert_with(
        &self,
        key: &[u8],
        value: &[u8],
        more: &[(&[u8], &[u8])],
    ) -> Result<(bool, usize)> {
        self.check_key(key)?;
        let _w = self.write_lock();
        let value = if node::leaf_cell_size(key, ValueRef::Inline(value)) <= self.max_cell {
            ValueRef::Inline(value)
        } else {
            let len = u32::try_from(value.len())
                .map_err(|_| Error::InvalidArgument("value larger than 4 GiB".into()))?;
            ValueRef::Overflow {
                len,
                first: overflow::write_chain(&self.pager, self.owner, value)?,
            }
        };
        let (leaf_id, found, at_the_end) = {
            let page = self.descend(To::Key(key), None)?;
            let cells = Cells::new(page.body(), page.id())?;
            let found = cells.search(key)?;
            (page.id(), found, found == Err(cells.len()))
        };
        let fence = match at_the_end && !more.is_empty() {
            true => self.fence(key)?,
            false => None,
        };
        let (Ok(i) | Err(i)) = found;
        // In place if the leaf has room: the new cell and the slots after it
        // change, and nothing else.
        let (old, done, others) = {
            let mut page = self.write(leaf_id)?;
            let body = page.body_mut();
            let replaced = found.is_ok() && node::replace_leaf_value(body, i, value, leaf_id)?;
            let old = match found {
                Ok(_) if !replaced => node::remove_leaf_cell(body, i, leaf_id)?,
                _ => None,
            };
            let done = replaced || node::insert_leaf_cell(body, i, key, value, leaf_id)?;
            let others = match done {
                true => self.insert_after(body, leaf_id, (i, key), more, fence.as_deref())?,
                false => 0,
            };
            (old, done, others)
        };
        if !done {
            self.pack_or_split(leaf_id, i, key, value)?;
        }
        if let Some(first) = old {
            overflow::free_chain(&self.pager, first)?;
        }
        Ok((found.is_ok(), others))
    }

    /// The separator behind the leaf of `key`: keys less than that belong in the leaf.
    /// `None` for the last leaf of the tree.
    fn fence(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let mut path = Path::new();
        self.descend(To::Key(key), Some(&mut path))?;
        for (id, index) in path.into_iter().rev() {
            let page = self.pager.read(id)?;
            let cells = Cells::new(page.body(), id)?;
            if index < cells.len() {
                return Ok(Some(cells.internal(index)?.0.to_vec()));
            }
        }
        Ok(None)
    }

    /// Go on in leaf `id`, after the key `last` at slot `i`, with those of `more` that
    /// [`BTree::insert_run`] can do there. Returns how many these are. Without the
    /// `fence` behind the leaf, it stops where the leaf ends.
    fn insert_after<'e>(
        &self,
        body: &mut [u8],
        id: PageId,
        (mut i, mut last): (usize, &'e [u8]),
        more: &[(&'e [u8], &[u8])],
        fence: Option<&[u8]>,
    ) -> Result<usize> {
        for (n, &(key, value)) in more.iter().enumerate() {
            let value = ValueRef::Inline(value);
            if key <= last
                || self.check_key(key).is_err()
                || node::leaf_cell_size(key, value) > self.max_cell
            {
                return Ok(n);
            }
            let cells = Cells::new(body, id)?;
            let Err(at) = cells.search_from(i + 1, key)? else {
                return Ok(n); // to be replaced
            };
            // Between two keys of the leaf, it belongs there. After all of them, only
            // before the fence, or if there is no leaf after this one.
            if at == cells.len() && cells.link() != 0 && fence.is_none_or(|fence| key >= fence) {
                return Ok(n);
            }
            if !node::insert_leaf_cell(body, at, key, value, id)? {
                return Ok(n);
            }
            (i, last) = (at, key);
        }
        Ok(more.len())
    }

    /// Insert an entry at `i` into a leaf that has no room for it beside its
    /// slots: encode the leaf again, which packs it, or split it.
    fn pack_or_split(&self, id: PageId, i: usize, key: &[u8], value: ValueRef<'_>) -> Result<()> {
        let (seen, node) = {
            let page = self.pager.read(id)?;
            let seen = Cells::new(page.body(), id)?.run(i);
            (seen, Node::decode(page.page_type(), page.body(), id)?)
        };
        let Node::Leaf {
            mut entries,
            prev,
            next,
        } = node
        else {
            return Err(Error::Corruption(format!(
                "B+tree page {id} should be a leaf"
            )));
        };
        entries.insert(i, (key.to_vec(), value.to_value()));
        let sizes: Vec<usize> = entries
            .iter()
            .map(|(k, v)| node::leaf_cell_size(k, v.as_ref()))
            .collect();
        if NODE_HEADER + sizes.iter().sum::<usize>() <= self.body_size() {
            let packed = Node::Leaf {
                entries,
                prev,
                next,
            };
            self.store(id, &packed)?;
            return self.note_run(id, i, seen);
        }
        let new = New {
            at: i,
            seen,
            edges: (prev == 0, next == 0),
        };
        let at = self.split_at(&sizes, 0, &new)?;
        let between = separator(&entries[at - 1].0, &entries[at].0).to_vec();
        let right_entries = entries.split_off(at);

        if id == self.root {
            // The root keeps its page: move both halves into new children.
            let left_id = self.allocate(&Node::Leaf {
                entries,
                prev: 0,
                next: 0,
            })?;
            let right_id = self.allocate(&Node::Leaf {
                entries: right_entries,
                prev: left_id,
                next: 0,
            })?;
            self.relink(left_id, None, Some(right_id))?;
            self.note_split((left_id, right_id), (at, 0), &new)?;
            return self.store(
                self.root,
                &Node::Internal {
                    entries: vec![(between, left_id)],
                    rightmost: right_id,
                },
            );
        }

        let right_id = self.allocate(&Node::Leaf {
            entries: right_entries,
            prev: id,
            next,
        })?;
        if next != 0 {
            self.relink(next, Some(right_id), None)?;
        }
        self.store(
            id,
            &Node::Leaf {
                entries,
                prev,
                next: right_id,
            },
        )?;
        self.note_split((id, right_id), (at, 0), &new)?;
        let mut path = Path::new();
        self.descend(To::Key(key), Some(&mut path))?;
        self.insert_into_parent(path, between, id, right_id)
    }

    /// Where to split a node with cells of these `sizes`, one of them new.
    fn split_at(&self, sizes: &[usize], up: usize, new: &New) -> Result<usize> {
        let run = new.run(sizes.len()).map(|run| (run, new.at));
        split_point(sizes, self.body_size() - NODE_HEADER, up, run).ok_or_else(|| self.oversized())
    }

    /// Node `id` was encoded again, with a new cell at slot `i`: let it say so,
    /// and which run that was.
    fn note_run(&self, id: PageId, i: usize, seen: Option<(Run, usize)>) -> Result<()> {
        node::set_run(self.write(id)?.body_mut(), i, seen);
        Ok(())
    }

    /// The same for the page that got the new cell in a split: the first `at`
    /// cells went to the left one, and `up` (1 or 0) of the others to the
    /// parent. So a run that goes on from page to page is known in each of them.
    fn note_split(
        &self,
        (left, right): (PageId, PageId),
        (at, up): (usize, usize),
        new: &New,
    ) -> Result<()> {
        if new.at < at {
            return self.note_run(left, new.at, new.seen);
        }
        match new.at.checked_sub(at + up) {
            Some(i) => self.note_run(right, i, new.seen),
            None => Ok(()),
        }
    }

    /// Update a leaf's sibling links.
    fn relink(&self, id: PageId, prev: Option<PageId>, next: Option<PageId>) -> Result<()> {
        drop(self.leaf(id)?); // the links of anything else are something else
        node::set_links(self.write(id)?.body_mut(), prev, next);
        Ok(())
    }

    /// After `left` split into `left` and `right`, add the separator above.
    fn insert_into_parent(
        &self,
        mut path: Path,
        separator: Vec<u8>,
        left: PageId,
        right: PageId,
    ) -> Result<()> {
        let Some((parent_id, index)) = path.pop() else {
            return Err(Error::Corruption(format!(
                "B+tree page {left} has no parent, but is not the root"
            )));
        };
        let seen = {
            let mut page = self.write(parent_id)?;
            let body = page.body_mut();
            let seen = Cells::new(body, parent_id)?.run(index);
            if node::insert_child(body, index, &separator, (left, right), parent_id)? {
                return Ok(());
            }
            seen
        };
        let mut parent = self.load(parent_id)?;
        let Node::Internal { entries, rightmost } = &mut parent else {
            return Err(Error::Corruption(format!(
                "page {parent_id} should be an internal node"
            )));
        };
        // The pointer that led to `left` now leads to `right`, and a new cell
        // (separator -> left) goes just before it.
        match entries.get_mut(index) {
            Some(entry) => entry.1 = right,
            None => *rightmost = right,
        }
        entries.insert(index, (separator, left));
        if parent.size() <= self.body_size() {
            self.store(parent_id, &parent)?;
            return self.note_run(parent_id, index, seen);
        }
        // Internal nodes do not know their neighbours. They have so many cells
        // that a new one is rarely at an end, unless keys come in order.
        let new = New {
            at: index,
            seen,
            edges: (true, true),
        };
        self.split_internal(path, parent_id, parent, &new)
    }

    fn split_internal(&self, path: Path, id: PageId, node: Node, new: &New) -> Result<()> {
        let Node::Internal {
            mut entries,
            rightmost,
        } = node
        else {
            unreachable!("split_internal takes an internal node")
        };
        let sizes: Vec<usize> = entries
            .iter()
            .map(|(k, _)| node::internal_cell_size(k))
            .collect();
        let at = self.split_at(&sizes, 1, new)?;
        let mut right_entries = entries.split_off(at);
        let (up_key, up_child) = right_entries.remove(0);
        let left = Node::Internal {
            entries,
            rightmost: up_child,
        };
        let right = Node::Internal {
            entries: right_entries,
            rightmost,
        };
        if id == self.root {
            let left_id = self.allocate(&left)?;
            let right_id = self.allocate(&right)?;
            self.note_split((left_id, right_id), (at, 1), new)?;
            return self.store(
                self.root,
                &Node::Internal {
                    entries: vec![(up_key, left_id)],
                    rightmost: right_id,
                },
            );
        }
        let right_id = self.allocate(&right)?;
        self.store(id, &left)?;
        self.note_split((id, right_id), (at, 1), new)?;
        self.insert_into_parent(path, up_key, id, right_id)
    }

    /// Delete `key`. Returns `true` if it existed.
    pub fn delete(&self, key: &[u8]) -> Result<bool> {
        Ok(self.delete_run(&[key], usize::MAX, 0)? == Deleted::Keys(1))
    }

    /// Delete the first of `keys`, and those after it for as long as each is in
    /// the same leaf. Whoever deletes many keys calls this until all are gone,
    /// and can stop in between: a run changes few pages. It ends after a value
    /// that had an overflow chain, and a chain of more than `most` pages does
    /// not go at once: its value only loses the first `most`, and begins with
    /// the byte `mark` from then on ([`Deleted::Shorter`]).
    ///
    /// In place: the slots of the cells leave the leaf, and their bytes become
    /// zeros. Then the leaf is merged with a sibling if it became underfull.
    pub fn delete_run<K: AsRef<[u8]>>(&self, keys: &[K], most: usize, mark: u8) -> Result<Deleted> {
        let Some(first) = keys.first().map(AsRef::as_ref) else {
            return Ok(Deleted::Keys(0));
        };
        let long = |&(len, _): &(u32, PageId)| overflow::pages_for(&self.pager, len) > most;
        let _w = self.write_lock();
        let (leaf_id, mut i, chain) = {
            let page = self.descend(To::Key(first), None)?;
            let cells = Cells::new(page.body(), page.id())?;
            let Ok(i) = cells.search(first)? else {
                return Ok(Deleted::Keys(0));
            };
            (page.id(), i, cells.leaf_cell(i)?.chain)
        };
        if let Some(chain) = chain.filter(long)
            && let Some(rest) = overflow::free_front(&self.pager, chain, most, mark)?
        {
            node::set_chain(self.write(leaf_id)?.body_mut(), i, rest, leaf_id)?;
            return Ok(Deleted::Shorter);
        }
        let mut gone = 0;
        let (chain, size) = {
            let mut page = self.write(leaf_id)?;
            let body = page.body_mut();
            let chain = loop {
                let chain = node::remove_leaf_cell(body, i, leaf_id)?;
                gone += 1;
                let next = keys.get(gone).filter(|_| chain.is_none());
                let Some(next) = next else { break chain };
                let cells = Cells::new(body, leaf_id)?;
                match cells.search(next.as_ref())? {
                    Ok(at) if !cells.leaf_cell(at)?.chain.as_ref().is_some_and(long) => i = at,
                    _ => break None,
                }
            };
            let cells = Cells::new(body, leaf_id)?;
            (chain, cells.packed_size(PageType::BTreeLeaf)?)
        };
        if let Some(chain) = chain {
            overflow::free_chain(&self.pager, chain)?;
        }
        if size < self.min_fill() && leaf_id != self.root {
            let mut path = Path::new();
            self.descend(To::Key(first), Some(&mut path))?;
            self.rebalance(path, leaf_id, size)?;
        }
        Ok(Deleted::Keys(gone))
    }

    /// Node `id`, at the end of `path`, needs only `size` bytes of its page
    /// since something was deleted. Merge it with a sibling if it is underfull
    /// and both fit in one page, then go on with the node above, which lost a
    /// separator.
    fn rebalance(&self, mut path: Path, mut id: PageId, mut size: usize) -> Result<()> {
        while let Some((parent_id, index)) = path.pop() {
            if size >= self.min_fill() {
                return Ok(());
            }
            // The pair: this node and the one after it, or before it if it is
            // the last one under this parent.
            let (at, separator, left, right) = {
                let parent = self.pager.read(parent_id)?;
                let cells = Cells::new(parent.body(), parent_id)?;
                let Some(last) = cells.len().checked_sub(1) else {
                    return Ok(()); // no sibling
                };
                let at = index.min(last);
                let (separator, left) = cells.internal(at)?;
                (at, separator.to_vec(), left, cells.child(at + 1)?)
            };
            let (kind, other_kind, other_size) = {
                let kind = self.pager.read(id)?.page_type();
                let other = self.pager.read(if left == id { right } else { left })?;
                let cells = Cells::new(other.body(), other.id())?;
                (
                    kind,
                    other.page_type(),
                    cells.packed_size(other.page_type())?,
                )
            };
            if kind != other_kind || left == right {
                return Err(Error::Corruption(format!(
                    "siblings {left} and {right} are not two nodes of one level"
                )));
            }
            let mut both = size + other_size - NODE_HEADER;
            if kind == PageType::BTreeInternal {
                both += node::internal_cell_size(&separator); // it comes down
            }
            if both > self.body_size() {
                // Either may stay underfull, but an inner node needs a separator.
                let lonely = size.min(other_size) == NODE_HEADER;
                if lonely && kind == PageType::BTreeInternal {
                    return self.borrow(path, parent_id, at, (left, right));
                }
                return Ok(());
            }
            let stays = match kind {
                PageType::BTreeLeaf => {
                    let left_is_fuller = (left == id) == (size >= other_size);
                    self.merge_leaves(left, right, left_is_fuller)?
                }
                _ => self.merge_internal(left, separator, right)?,
            };
            let mut parent = self.write(parent_id)?;
            node::remove_child(parent.body_mut(), at, stays, parent_id)?;
            let cells = Cells::new(parent.body(), parent_id)?;
            size = cells.packed_size(PageType::BTreeInternal)?;
            id = parent_id;
        }
        self.collapse_root()
    }

    /// Put the entries of two neighbouring leaves, which fit into one, into one
    /// of them: into the left one if `keep_left`. Returns the one that stays.
    fn merge_leaves(&self, left: PageId, right: PageId, keep_left: bool) -> Result<PageId> {
        let (stays, goes) = if keep_left {
            (left, right)
        } else {
            (right, left)
        };
        // The leaf that was beyond the one that goes.
        let beyond = {
            let from = self.leaf(goes)?;
            let mut into = self.write(stays)?;
            let ids = (stays, goes);
            if !node::add_cells(into.body_mut(), from.body(), !keep_left, ids)? {
                // There is room, but in holes: pack them.
                let mut packed = Node::decode(PageType::BTreeLeaf, into.body(), stays)?;
                let moving = Node::decode(PageType::BTreeLeaf, from.body(), goes)?;
                if let (Node::Leaf { entries, .. }, Node::Leaf { entries: more, .. }) =
                    (&mut packed, moving)
                {
                    let place = if keep_left { entries.len() } else { 0 };
                    entries.splice(place..place, more);
                }
                self.check_size(&packed)?;
                packed.encode(into.body_mut());
            }
            let links = Cells::new(from.body(), goes)?;
            if keep_left {
                node::set_links(into.body_mut(), None, Some(links.link()));
                links.link()
            } else {
                node::set_links(into.body_mut(), Some(links.prev()), None);
                links.prev()
            }
        };
        match beyond {
            0 => {}
            next if keep_left => self.relink(next, Some(stays), None)?,
            prev => self.relink(prev, None, Some(stays))?,
        }
        self.pager.free(goes)?;
        Ok(stays)
    }

    /// Put two neighbouring internal nodes, and the separator between them,
    /// into the left one's page, which is returned.
    fn merge_internal(&self, left: PageId, separator: Vec<u8>, right: PageId) -> Result<PageId> {
        let (mut entries, middle) = self.load_internal(left)?;
        let (more, rightmost) = self.load_internal(right)?;
        entries.push((separator, middle));
        entries.extend(more);
        self.store(left, &Node::Internal { entries, rightmost })?;
        self.pager.free(right)?;
        Ok(left)
    }

    fn load_internal(&self, id: PageId) -> Result<(Vec<node::InternalEntry>, PageId)> {
        match self.load(id)? {
            Node::Internal { entries, rightmost } => Ok((entries, rightmost)),
            Node::Leaf { .. } => Err(Error::Corruption(format!(
                "page {id} should be an internal node"
            ))),
        }
    }

    /// Of two internal nodes side by side under `parent_id`, with separator
    /// `at` between them, one has no separator left, and the two do not fit in
    /// one page. The lonely one takes the nearest child of the other through
    /// the parent, whose separator changes: it is split if it does not fit any
    /// more.
    fn borrow(
        &self,
        path: Path,
        parent_id: PageId,
        at: usize,
        (left_id, right_id): (PageId, PageId),
    ) -> Result<()> {
        let (mut up, up_rightmost) = self.load_internal(parent_id)?;
        let (mut l, l_right) = self.load_internal(left_id)?;
        let (mut r, r_right) = self.load_internal(right_id)?;
        let separator = &mut up[at].0;
        let (left, right) = if l.is_empty() {
            // The right one's first child comes over, below the old separator.
            let (key, child) = r.remove(0);
            let old = std::mem::replace(separator, key);
            let left = Node::Internal {
                entries: vec![(old, l_right)],
                rightmost: child,
            };
            let right = Node::Internal {
                entries: r,
                rightmost: r_right,
            };
            (left, right)
        } else {
            // The left one's last child comes over.
            let (key, child) = l.pop().expect("not empty");
            let old = std::mem::replace(separator, key);
            let left = Node::Internal {
                entries: l,
                rightmost: child,
            };
            let right = Node::Internal {
                entries: vec![(old, l_right)],
                rightmost: r_right,
            };
            (left, right)
        };
        self.store(left_id, &left)?;
        self.store(right_id, &right)?;
        let parent = Node::Internal {
            entries: up,
            rightmost: up_rightmost,
        };
        if parent.size() <= self.body_size() {
            return self.store(parent_id, &parent);
        }
        let changed = New {
            at,
            seen: None,
            edges: (false, false),
        };
        self.split_internal(path, parent_id, parent, &changed)
    }

    /// While the root is an internal node with a single child, pull that
    /// child up into the root page.
    fn collapse_root(&self) -> Result<()> {
        loop {
            let child = {
                let page = self.pager.read(self.root)?;
                let cells = Cells::new(page.body(), self.root)?;
                if page.page_type() == PageType::BTreeLeaf || cells.len() > 0 {
                    return Ok(());
                }
                cells.link()
            };
            if child == self.root {
                return Err(Error::Corruption(format!(
                    "B+tree page {child} is its own child"
                )));
            }
            let mut node = self.load(child)?;
            if let Node::Leaf { prev, next, .. } = &mut node {
                *prev = 0;
                *next = 0;
            }
            self.store(self.root, &node)?;
            self.pager.free(child)?;
        }
    }

    /// Free every page of the tree, including the root.
    pub fn destroy(self) -> Result<()> {
        let _w = self.write_lock();
        let mut stack = vec![self.root];
        while let Some(id) = stack.pop() {
            let mut chains = Vec::new();
            {
                let page = self.pager.read(id)?;
                let cells = Cells::new(page.body(), id)?;
                match page.page_type() {
                    PageType::BTreeInternal => {
                        for i in 0..=cells.len() {
                            stack.push(cells.child(i)?);
                        }
                    }
                    PageType::BTreeLeaf => {
                        for i in 0..cells.len() {
                            chains.extend(cells.leaf_cell(i)?.chain);
                        }
                    }
                    other => {
                        return Err(
                            cells.corrupt(&format!("expected a B+tree page, found {other:?}"))
                        );
                    }
                }
            }
            for (_, first) in chains {
                overflow::free_chain(&self.pager, first)?;
            }
            self.pager.free(id)?;
        }
        Ok(())
    }
}

/// A walk over the entries of a range, from [`BTree::walk`]: [`Walk::advance`]
/// goes to the next one, and [`Walk::entry`] reads it where it lies. The leaf
/// that it is in stays pinned, and the tree locked for writers until the walk
/// is dropped: keep it short.
///
/// What it hands out is in the range, and each key lies beyond the one before.
/// A damaged tree ends the walk with an error, never with a key that comes
/// twice: whoever goes on after the last key could then go on for ever.
pub(crate) struct Walk<'a> {
    tree: &'a BTree,
    _guard: RwLockReadGuard<'a, ()>,
    reverse: bool,
    /// The leaf that it is in; `None` at the end.
    leaf: Option<PageRef<'a>>,
    /// The cells of the leaf that are still to come.
    cells: Range<usize>,
    /// The cell that it is at, if it was at one in this leaf already.
    current: Option<LeafCell>,
    /// What the first key of the leaf must lie beyond.
    from: Bound<Vec<u8>>,
    /// The other end of the range.
    end: Bound<Vec<u8>>,
    /// The range ends in this leaf.
    ended: bool,
    /// How many leaves there can still be, in case links loop.
    leaves: u64,
}

impl Walk<'_> {
    /// Find the leaf where the range begins.
    fn start(&mut self) -> Result<()> {
        self.leaf = None; // one page at a time
        self.current = None;
        self.ended = false;
        let leaf = self.tree.descend(
            match &self.from {
                Bound::Included(key) | Bound::Excluded(key) => To::Key(key),
                Bound::Unbounded if self.reverse => To::Last,
                Bound::Unbounded => To::First,
            },
            None,
        )?;
        let cells = Cells::new(leaf.body(), leaf.id())?;
        let len = cells.len();
        let at = match &self.from {
            Bound::Included(key) => below(&cells, key, self.reverse)?,
            Bound::Excluded(key) => below(&cells, key, !self.reverse)?,
            Bound::Unbounded if self.reverse => len,
            Bound::Unbounded => 0,
        };
        self.cells = if self.reverse { 0..at } else { at..len };
        self.leaf = Some(leaf);
        self.cut()
    }

    /// Leave out the cells of the leaf that are beyond the end of the range.
    fn cut(&mut self) -> Result<()> {
        let Some(leaf) = &self.leaf else {
            return Ok(());
        };
        let (end, equal) = match &self.end {
            Bound::Unbounded => return Ok(()),
            Bound::Included(key) => (key.as_slice(), !self.reverse),
            Bound::Excluded(key) => (key.as_slice(), self.reverse),
        };
        let cells = Cells::new(leaf.body(), leaf.id())?;
        let Some(last) = cells.len().checked_sub(1) else {
            return Ok(());
        };
        // Most leaves lie in the range as a whole: their far key says so.
        let far = cells.leaf_key(if self.reverse { 0 } else { last })?;
        if if self.reverse { far > end } else { far < end } {
            return Ok(());
        }
        self.ended = true;
        let at = below(&cells, end, equal)?;
        if self.reverse {
            self.cells.start = self.cells.start.max(at);
        } else {
            self.cells.end = self.cells.end.min(at);
        }
        Ok(())
    }

    /// Go to the next leaf. Returns `false` at the end of the range.
    fn turn(&mut self) -> Result<bool> {
        let Some(leaf) = self.leaf.take() else {
            return Ok(false);
        };
        let cells = Cells::new(leaf.body(), leaf.id())?;
        let next = if self.reverse {
            cells.prev()
        } else {
            cells.link()
        };
        if self.ended || next == 0 {
            return Ok(false);
        }
        if let Some(current) = self.current.take() {
            // The buffer is the one of the leaf before.
            let mut key = match std::mem::replace(&mut self.from, Bound::Unbounded) {
                Bound::Included(key) | Bound::Excluded(key) => key,
                Bound::Unbounded => Vec::new(),
            };
            key.clear();
            key.extend_from_slice(current.key(leaf.body()));
            self.from = Bound::Excluded(key);
        }
        let Some(leaves) = self.leaves.checked_sub(1) else {
            return Err(Error::Corruption("leaf chain loops".into()));
        };
        self.leaves = leaves;
        drop(leaf);
        let leaf = self.tree.leaf(next)?;
        self.cells = 0..Cells::new(leaf.body(), next)?.len();
        self.leaf = Some(leaf);
        self.cut()?;
        Ok(true)
    }

    /// Go to the next entry. Returns `false` if there is none.
    pub(crate) fn advance(&mut self) -> Result<bool> {
        while self.cells.is_empty() {
            if !self.turn()? {
                self.current = None;
                return Ok(false);
            }
        }
        let leaf = self.leaf.as_ref().expect("it has cells to come");
        let cells = Cells::new(leaf.body(), leaf.id())?;
        let i = if self.reverse {
            self.cells.end - 1
        } else {
            self.cells.start
        };
        let cell = cells.leaf_cell(i)?;
        let key = cell.key(leaf.body());
        let (before, may_be_equal) = match (&self.current, &self.from) {
            (Some(current), _) => (Some(current.key(leaf.body())), false),
            (None, Bound::Included(from)) => (Some(from.as_slice()), true),
            (None, Bound::Excluded(from)) => (Some(from.as_slice()), false),
            (None, Bound::Unbounded) => (None, true),
        };
        if let Some(before) = before {
            let (low, high) = if self.reverse {
                (key, before)
            } else {
                (before, key)
            };
            if low > high || (low == high && !may_be_equal) {
                return Err(cells.corrupt(node::UNSORTED));
            }
        }
        if self.reverse {
            self.cells.end = i;
        } else {
            self.cells.start = i + 1;
        }
        self.current = Some(cell);
        Ok(true)
    }

    /// The entry that the walk is at: [`Walk::advance`] said that there is one.
    pub(crate) fn entry(&self) -> (&[u8], ValueRef<'_>) {
        let (Some(leaf), Some(cell)) = (&self.leaf, self.current) else {
            panic!("the walk is at no entry");
        };
        (cell.key(leaf.body()), cell.value(leaf.body()))
    }

    /// [`BTree::seek`], wherever the walk is.
    pub(crate) fn seek<R>(
        &self,
        from: &[u8],
        read: impl FnOnce(&[u8], ValueRef<'_>) -> Result<R>,
    ) -> Result<Option<R>> {
        self.tree.find(from, read)
    }

    /// Pass over everything before `from`, which must lie ahead: the walk goes
    /// on from there. For ranges of keys that nobody asks for: a descent costs
    /// as much as walking over some dozens of entries.
    pub(crate) fn skip_to(&mut self, from: Bound<Vec<u8>>) -> Result<()> {
        self.from = from;
        self.start()
    }
}

/// An iterator over copies of the entries of a range, from [`BTree::range`].
/// It keeps the tree locked for writers until it is dropped.
pub struct Entries<'a> {
    walk: Walk<'a>,
    done: bool,
}

impl Entries<'_> {
    fn copy(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        if !self.walk.advance()? {
            return Ok(None);
        }
        let (key, value) = self.walk.entry();
        Ok(Some((key.to_vec(), self.walk.tree.read_value(value)?)))
    }
}

impl Iterator for Entries<'_> {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = self.copy().transpose();
        self.done = !matches!(item, Some(Ok(_)));
        item
    }
}
