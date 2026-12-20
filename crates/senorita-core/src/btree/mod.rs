//! B+tree of byte-string keys and values (readme section 8.4).
//!
//! * Keys sort by plain byte comparison; Senorita's key encoding
//!   (`senorita.keys`) makes that order match value order.
//! * The root page id never changes, so a tree is identified by its root.
//! * Inserts split full nodes by bytes; deletes merge an underfull node into a
//!   sibling when both fit in one page.
//! * Values too large for a leaf live in overflow chains.
//! * One tree-level lock: many readers or one writer. Range iterators hold the
//!   read side until dropped. Fine-grained latching can replace it later.
//!
//! Lookups search nodes in place: a descent binary-searches each internal
//! node's slot array and copies nothing until it reaches the cells it needs.
//! Most writes to a leaf are in place too (M7 design, step 1): an insert that
//! fits beside the slot array, a value replaced by one of the same size, and
//! a delete. They change a few hundred bytes, which is what the log records,
//! instead of the whole page. The rest decode the node, change it and encode
//! it again: a leaf that must be packed or split, merges, inner nodes.

use std::ops::Bound;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::error::{Error, Result};
use crate::pager::{PageId, PageType, Pager};

mod node;
mod overflow;
mod relocate;
#[cfg(test)]
mod tests;

use node::{InternalEntry, LEAF_CELL_FIXED, LeafEntry, NODE_HEADER, Node, SLOT, Value};
pub use relocate::Progress;

/// For salvage, which reads pages without a pager or a whole tree.
pub(crate) mod raw {
    pub(crate) use super::node::{Cells, Value};
    pub(crate) use super::overflow::OVERFLOW_HEADER;
}

/// A path from the root: each internal page and the pointer index taken.
type Path = Vec<(PageId, usize)>;

/// A value as its leaf stores it: inline bytes, or the start of an overflow
/// chain that is read only when asked ([`BTree::read_raw`]). Lets callers
/// skip entries without paying for their large values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawValue(Value);

impl RawValue {
    /// The bytes, when they sit in the leaf (no overflow chain).
    #[must_use]
    pub fn inline(&self) -> Option<&[u8]> {
        match &self.0 {
            Value::Inline(data) => Some(data),
            Value::Overflow { .. } => None,
        }
    }
}

/// Shape of a tree, from [`BTree::check`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TreeStats {
    pub depth: usize,
    pub entries: u64,
    pub leaf_pages: u64,
    pub internal_pages: u64,
    pub overflow_pages: u64,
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

fn pointer(entries: &[InternalEntry], rightmost: PageId, index: usize) -> PageId {
    entries.get(index).map_or(rightmost, |(_, child)| *child)
}

fn set_pointer(node: &mut Node, index: usize, child: PageId) {
    if let Node::Internal { entries, rightmost } = node {
        match entries.get_mut(index) {
            Some(entry) => entry.1 = child,
            None => *rightmost = child,
        }
    }
}

/// Split point so that the left part holds about half of the bytes.
fn split_point(sizes: impl Iterator<Item = usize>, total: usize, len: usize) -> usize {
    let mut acc = 0;
    let mut at = 0;
    for size in sizes {
        if acc + size > total / 2 && at > 0 {
            break;
        }
        acc += size;
        at += 1;
    }
    at.clamp(1, len - 1)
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

    fn load(&self, id: PageId) -> Result<Node> {
        let page = self.pager.read(id)?;
        Node::decode(page.page_type(), page.body(), id)
    }

    fn store(&self, id: PageId, node: &Node) -> Result<()> {
        let mut page = self.pager.write(id)?;
        page.set_page_type(node.page_type());
        if self.owner != 0 {
            page.set_owner(self.owner); // pages from before M5 have none
        }
        node.encode(page.body_mut());
        Ok(())
    }

    fn allocate(&self, node: &Node) -> Result<PageId> {
        let mut page = self.pager.allocate(node.page_type())?;
        page.set_owner(self.owner);
        node.encode(page.body_mut());
        Ok(page.id())
    }

    fn read_value(&self, value: Value) -> Result<Vec<u8>> {
        match value {
            Value::Inline(data) => Ok(data),
            Value::Overflow { len, first } => overflow::read_chain(&self.pager, first, len),
        }
    }

    /// The bytes of a value from [`BTree::range_raw`], reading its overflow
    /// chain if it has one.
    pub fn read_raw(&self, value: RawValue) -> Result<Vec<u8>> {
        self.read_value(value.0)
    }

    /// Walk from the root to the leaf that holds (or would hold) `key`, or
    /// to the leftmost or rightmost leaf when `key` is `None`. Internal nodes
    /// are searched in place, never decoded. Records the path when given one.
    fn descend_to(
        &self,
        key: Option<&[u8]>,
        rightmost: bool,
        mut path: Option<&mut Path>,
    ) -> Result<PageId> {
        let mut id = self.root;
        for _ in 0..=64 {
            let page = self.pager.read(id)?;
            match page.page_type() {
                PageType::BTreeLeaf => return Ok(id),
                PageType::BTreeInternal => {
                    let cells = node::Cells::new(page.body(), id)?;
                    let (index, child) = match key {
                        Some(key) => cells.child_for(key)?,
                        None if rightmost || cells.len() == 0 => (cells.len(), cells.link()),
                        None => (0, cells.internal(0)?.1),
                    };
                    if let Some(path) = path.as_deref_mut() {
                        path.push((id, index));
                    }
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

    /// Walk from the root to the leaf that holds (or would hold) `key`.
    fn descend(&self, key: &[u8]) -> Result<(Path, PageId, Node)> {
        let mut path = Path::new();
        let id = self.descend_to(Some(key), false, Some(&mut path))?;
        Ok((path, id, self.load(id)?))
    }

    /// The leftmost or rightmost leaf.
    fn edge_leaf(&self, leftmost: bool) -> Result<(PageId, Node)> {
        let id = self.descend_to(None, !leftmost, None)?;
        Ok((id, self.load(id)?))
    }

    // --- reads ---------------------------------------------------------------------

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let _r = self.read_lock();
        let id = self.descend_to(Some(key), false, None)?;
        let value = {
            let page = self.pager.read(id)?;
            let cells = node::Cells::new(page.body(), id)?;
            match cells.search(key)? {
                Ok(i) => cells.leaf_entry(i)?.1,
                Err(_) => return Ok(None),
            }
        };
        Ok(Some(self.read_value(value)?))
    }

    /// The first entry with `from <= key <= to`, its value unread. Reads only
    /// the cells it needs: the fast path for point reads of versioned keys.
    pub fn first_in(&self, from: &[u8], to: &[u8]) -> Result<Option<(Vec<u8>, RawValue)>> {
        let _r = self.read_lock();
        let mut id = self.descend_to(Some(from), false, None)?;
        let mut position = None;
        // `from` may sort after every key of its leaf: then the candidate is
        // the first key of a following leaf. Bounded, in case links loop.
        for _ in 0..self.pager.page_count() {
            let page = self.pager.read(id)?;
            if page.page_type() != PageType::BTreeLeaf {
                return Err(Error::Corruption(format!(
                    "leaf sibling link points at non-leaf page {id}"
                )));
            }
            let cells = node::Cells::new(page.body(), id)?;
            let at = match position {
                Some(at) => at,
                None => cells.search(from)?.unwrap_or_else(|at| at),
            };
            if at < cells.len() {
                let (key, value) = cells.leaf_entry(at)?;
                return Ok((key.as_slice() <= to).then_some((key, RawValue(value))));
            }
            match cells.link() {
                0 => return Ok(None),
                next => (id, position) = (next, Some(0)),
            }
        }
        Err(Error::Corruption("leaf chain loops".into()))
    }

    /// Iterate over keys in `[lo, hi]` (per the bounds), ascending or descending.
    pub fn range(&self, lo: Bound<&[u8]>, hi: Bound<&[u8]>, reverse: bool) -> Result<Range<'_>> {
        Ok(Range(self.walk(lo, hi, reverse)?))
    }

    /// Like [`BTree::range`], but values come unread: see [`RawValue`].
    pub fn range_raw(
        &self,
        lo: Bound<&[u8]>,
        hi: Bound<&[u8]>,
        reverse: bool,
    ) -> Result<RawRange<'_>> {
        Ok(RawRange(self.walk(lo, hi, reverse)?))
    }

    fn walk(&self, lo: Bound<&[u8]>, hi: Bound<&[u8]>, reverse: bool) -> Result<Walk<'_>> {
        let guard = self.read_lock();
        let start = if reverse { &hi } else { &lo };
        let (_, leaf) = match start {
            Bound::Included(k) | Bound::Excluded(k) => {
                let (_, id, node) = self.descend(k)?;
                (id, node)
            }
            Bound::Unbounded => self.edge_leaf(!reverse)?,
        };
        let Node::Leaf {
            entries,
            prev,
            next,
        } = leaf
        else {
            unreachable!("ranges start at a leaf")
        };
        let pos = if reverse {
            match hi {
                Bound::Included(h) => entries.partition_point(|(k, _)| k.as_slice() <= h),
                Bound::Excluded(h) => entries.partition_point(|(k, _)| k.as_slice() < h),
                Bound::Unbounded => entries.len(),
            }
        } else {
            match lo {
                Bound::Included(l) => entries.partition_point(|(k, _)| k.as_slice() < l),
                Bound::Excluded(l) => entries.partition_point(|(k, _)| k.as_slice() <= l),
                Bound::Unbounded => 0,
            }
        };
        Ok(Walk {
            tree: self,
            _guard: guard,
            entries,
            prev,
            next,
            pos,
            reverse,
            lo: lo.map(<[u8]>::to_vec),
            hi: hi.map(<[u8]>::to_vec),
            done: false,
        })
    }

    /// Number of entries. Walks the leaves without reading any value.
    pub fn count(&self) -> Result<u64> {
        let _r = self.read_lock();
        let (mut id, mut leaf) = self.edge_leaf(true)?;
        let mut total = 0u64;
        let limit = self.pager.page_count();
        for _ in 0..limit {
            let Node::Leaf { entries, next, .. } = leaf else {
                return Err(Error::Corruption(format!("page {id} should be a leaf")));
            };
            total += entries.len() as u64;
            if next == 0 {
                return Ok(total);
            }
            id = next;
            leaf = self.load(id)?;
        }
        Err(Error::Corruption("leaf chain loops".into()))
    }

    /// Iterate over every entry in key order.
    pub fn iter(&self) -> Result<Range<'_>> {
        self.range(Bound::Unbounded, Bound::Unbounded, false)
    }

    // --- writes --------------------------------------------------------------------

    /// Insert or replace. Returns `true` if the key already existed.
    pub fn insert(&self, key: &[u8], value: &[u8]) -> Result<bool> {
        self.check_key(key)?;
        let _w = self.write_lock();
        let inline = Value::Inline(value.to_vec());
        let value = if node::leaf_cell_size(key, &inline) <= self.max_cell {
            inline
        } else {
            let len = u32::try_from(value.len())
                .map_err(|_| Error::InvalidArgument("value larger than 4 GiB".into()))?;
            Value::Overflow {
                len,
                first: overflow::write_chain(&self.pager, self.owner, value)?,
            }
        };

        let mut path = Path::new();
        let leaf_id = self.descend_to(Some(key), false, Some(&mut path))?;
        // In place if the leaf has room (M7 design, step 1): the new cell and
        // the slots after it change, and nothing else.
        let found = {
            let page = self.pager.read(leaf_id)?;
            node::Cells::new(page.body(), leaf_id)?.search(key)?
        };
        {
            let mut page = self.pager.write(leaf_id)?;
            let done = match found {
                Ok(i) => node::replace_leaf_value(page.body_mut(), i, &value, leaf_id)?,
                Err(i) => node::insert_leaf_cell(page.body_mut(), i, key, &value, leaf_id)?,
            };
            if done {
                if self.owner != 0 {
                    page.set_owner(self.owner); // pages from before M5 have none
                }
                return Ok(found.is_ok());
            }
        }
        // Encode the leaf again, which packs it, or split it.
        let mut leaf = self.load(leaf_id)?;
        let Node::Leaf { entries, .. } = &mut leaf else {
            return Err(Error::Corruption(format!(
                "B+tree page {leaf_id} should be a leaf"
            )));
        };
        let (replaced, old) = match entries.binary_search_by(|(k, _)| k.as_slice().cmp(key)) {
            Ok(i) => (true, Some(std::mem::replace(&mut entries[i].1, value))),
            Err(i) => {
                entries.insert(i, (key.to_vec(), value));
                (false, None)
            }
        };
        if leaf.size() <= self.body_size() {
            self.store(leaf_id, &leaf)?;
        } else {
            self.split_leaf(path, leaf_id, leaf)?;
        }
        if let Some(Value::Overflow { first, .. }) = old {
            overflow::free_chain(&self.pager, first)?;
        }
        Ok(replaced)
    }

    fn split_leaf(&self, path: Path, id: PageId, node: Node) -> Result<()> {
        let Node::Leaf {
            mut entries,
            prev,
            next,
        } = node
        else {
            unreachable!("split_leaf takes a leaf")
        };
        let total: usize = entries
            .iter()
            .map(|(k, v)| node::leaf_cell_size(k, v))
            .sum();
        let at = split_point(
            entries.iter().map(|(k, v)| node::leaf_cell_size(k, v)),
            total,
            entries.len(),
        );
        let right_entries = entries.split_off(at);
        let separator = right_entries[0].0.clone();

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
            return self.store(
                self.root,
                &Node::Internal {
                    entries: vec![(separator, left_id)],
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
        self.insert_into_parent(path, separator, id, right_id)
    }

    /// Update a leaf's sibling links.
    fn relink(&self, id: PageId, prev: Option<PageId>, next: Option<PageId>) -> Result<()> {
        let mut node = self.load(id)?;
        if let Node::Leaf {
            prev: p, next: n, ..
        } = &mut node
        {
            if let Some(prev) = prev {
                *p = prev;
            }
            if let Some(next) = next {
                *n = next;
            }
        }
        self.store(id, &node)
    }

    /// After `left` split into `left` and `right`, add the separator above.
    fn insert_into_parent(
        &self,
        mut path: Path,
        separator: Vec<u8>,
        left: PageId,
        right: PageId,
    ) -> Result<()> {
        let (parent_id, index) = path.pop().expect("a non-root node has a parent");
        let mut parent = self.load(parent_id)?;
        // The pointer that led to `left` now leads to `right`, and a new cell
        // (separator -> left) goes just before it.
        set_pointer(&mut parent, index, right);
        if let Node::Internal { entries, .. } = &mut parent {
            entries.insert(index, (separator, left));
        }
        if parent.size() <= self.body_size() {
            self.store(parent_id, &parent)
        } else {
            self.split_internal(path, parent_id, parent)
        }
    }

    fn split_internal(&self, path: Path, id: PageId, node: Node) -> Result<()> {
        let Node::Internal {
            mut entries,
            rightmost,
        } = node
        else {
            unreachable!("split_internal takes an internal node")
        };
        let total: usize = entries
            .iter()
            .map(|(k, _)| node::internal_cell_size(k))
            .sum();
        let mid = split_point(
            entries.iter().map(|(k, _)| node::internal_cell_size(k)),
            total,
            entries.len(),
        );
        let mut right_entries = entries.split_off(mid);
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
        self.insert_into_parent(path, up_key, id, right_id)
    }

    /// Delete `key`. Returns `true` if it existed.
    ///
    /// In place (M7 design, step 1): the cell's slot leaves the leaf and its
    /// bytes become zeros, without decoding the leaf. Only a leaf that
    /// becomes underfull is merged with a sibling, which decodes them.
    pub fn delete(&self, key: &[u8]) -> Result<bool> {
        let _w = self.write_lock();
        let mut path = Path::new();
        let leaf_id = self.descend_to(Some(key), false, Some(&mut path))?;
        let found = {
            let page = self.pager.read(leaf_id)?;
            node::Cells::new(page.body(), leaf_id)?.search(key)?
        };
        let Ok(i) = found else {
            return Ok(false);
        };
        let (overflow, size) = {
            let mut page = self.pager.write(leaf_id)?;
            if self.owner != 0 {
                page.set_owner(self.owner); // pages from before M5 have none
            }
            let overflow = node::remove_leaf_cell(page.body_mut(), i, leaf_id)?;
            let size = node::Cells::new(page.body(), leaf_id)?.packed_size(PageType::BTreeLeaf)?;
            (overflow, size)
        };
        if let Some(first) = overflow {
            overflow::free_chain(&self.pager, first)?;
        }
        if leaf_id != self.root && size < self.min_fill() {
            self.rebalance(path, leaf_id)?;
        }
        Ok(true)
    }

    /// Below this many bytes, a node other than the root is underfull.
    fn min_fill(&self) -> usize {
        self.body_size() / 4
    }

    /// Bytes node `id` needs in a page, read in place: [`Node::size`]
    /// without decoding it.
    fn node_size(&self, id: PageId) -> Result<usize> {
        let page = self.pager.read(id)?;
        node::Cells::new(page.body(), id)?.packed_size(page.page_type())
    }

    /// Merge underfull nodes into a sibling, walking up the path.
    fn rebalance(&self, mut path: Path, mut id: PageId) -> Result<()> {
        let min_fill = self.min_fill();
        loop {
            if id == self.root {
                return self.collapse_root();
            }
            if self.node_size(id)? >= min_fill {
                return Ok(());
            }
            let (parent_id, index) = path.pop().expect("a non-root node has a parent");
            let Node::Internal { entries, rightmost } = self.load(parent_id)? else {
                return Err(Error::Corruption(format!(
                    "page {parent_id} should be an internal node"
                )));
            };
            // Merge the pair (left_index, left_index + 1) under this parent.
            let left_index = if index < entries.len() {
                index
            } else if index > 0 {
                index - 1
            } else {
                return Ok(()); // no sibling
            };
            let left_id = pointer(&entries, rightmost, left_index);
            let right_id = pointer(&entries, rightmost, left_index + 1);
            let separator = entries[left_index].0.clone();
            let (left, right) = (self.load(left_id)?, self.load(right_id)?);
            let merged = match (left.clone(), right.clone()) {
                (
                    Node::Leaf {
                        entries: mut l,
                        prev,
                        ..
                    },
                    Node::Leaf {
                        entries: r, next, ..
                    },
                ) => {
                    l.extend(r);
                    Node::Leaf {
                        entries: l,
                        prev,
                        next,
                    }
                }
                (
                    Node::Internal {
                        entries: mut l,
                        rightmost: l_right,
                    },
                    Node::Internal {
                        entries: r,
                        rightmost: r_right,
                    },
                ) => {
                    l.push((separator, l_right));
                    l.extend(r);
                    Node::Internal {
                        entries: l,
                        rightmost: r_right,
                    }
                }
                _ => {
                    return Err(Error::Corruption(format!(
                        "siblings {left_id} and {right_id} are at different levels"
                    )));
                }
            };
            if merged.size() > self.body_size() {
                // The pair does not fit in one page. Either may stay underfull,
                // but an inner node needs a separator.
                let parent = Node::Internal { entries, rightmost };
                let pair = ((left_id, left), (right_id, right));
                return self.borrow(path, parent_id, parent, left_index, pair);
            }
            if let Node::Leaf { next, .. } = &merged
                && *next != 0
            {
                self.relink(*next, Some(left_id), None)?;
            }
            self.store(left_id, &merged)?;
            self.pager.free(right_id)?;

            let mut parent = Node::Internal { entries, rightmost };
            if let Node::Internal { entries, .. } = &mut parent {
                entries.remove(left_index);
            }
            set_pointer(&mut parent, left_index, left_id);
            self.store(parent_id, &parent)?;
            id = parent_id;
        }
    }

    /// Of two inner nodes side by side under `parent`, with separator `at`
    /// between them, one has no separator left, and the two do not fit in one
    /// page. The lonely one takes the nearest child of the other through the
    /// parent, whose separator changes: it is split if it does not fit any
    /// more. Anything else is left as it is.
    fn borrow(
        &self,
        path: Path,
        parent_id: PageId,
        mut parent: Node,
        at: usize,
        ((left_id, left), (right_id, right)): ((PageId, Node), (PageId, Node)),
    ) -> Result<()> {
        let (
            Node::Internal {
                entries: mut l,
                rightmost: l_right,
            },
            Node::Internal {
                entries: mut r,
                rightmost: r_right,
            },
        ) = (left, right)
        else {
            return Ok(()); // leaves may stay underfull
        };
        let Node::Internal { entries: up, .. } = &mut parent else {
            unreachable!("a parent is an internal node")
        };
        let separator = &mut up[at].0;
        let (left, right) = if l.is_empty() && !r.is_empty() {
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
        } else if r.is_empty() && !l.is_empty() {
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
        } else {
            return Ok(());
        };
        self.store(left_id, &left)?;
        self.store(right_id, &right)?;
        if parent.size() <= self.body_size() {
            self.store(parent_id, &parent)
        } else {
            self.split_internal(path, parent_id, parent)
        }
    }

    /// While the root is an internal node with a single child, pull that
    /// child up into the root page.
    fn collapse_root(&self) -> Result<()> {
        loop {
            let Node::Internal { entries, rightmost } = self.load(self.root)? else {
                return Ok(());
            };
            if !entries.is_empty() {
                return Ok(());
            }
            let mut child = self.load(rightmost)?;
            if let Node::Leaf { prev, next, .. } = &mut child {
                *prev = 0;
                *next = 0;
            }
            self.store(self.root, &child)?;
            self.pager.free(rightmost)?;
        }
    }

    /// Free every page of the tree, including the root.
    pub fn destroy(self) -> Result<()> {
        let _w = self.write_lock();
        let mut stack = vec![self.root];
        while let Some(id) = stack.pop() {
            match self.load(id)? {
                Node::Internal { entries, rightmost } => {
                    stack.extend(entries.iter().map(|(_, child)| *child));
                    stack.push(rightmost);
                }
                Node::Leaf { entries, .. } => {
                    for (_, value) in entries {
                        if let Value::Overflow { first, .. } = value {
                            overflow::free_chain(&self.pager, first)?;
                        }
                    }
                }
            }
            self.pager.free(id)?;
        }
        Ok(())
    }

    // --- integrity -------------------------------------------------------------------

    /// Verify the whole tree: key order, separator bounds, equal leaf depth,
    /// sibling links and overflow chains.
    pub fn check(&self) -> Result<TreeStats> {
        let _r = self.read_lock();
        let mut stats = TreeStats::default();
        let mut leaves = Vec::new();
        self.check_node(self.root, None, None, 1, &mut stats, &mut leaves)?;
        // Sibling links must follow the in-order sequence of leaves.
        for (i, &(id, prev, next)) in leaves.iter().enumerate() {
            let want_prev = if i == 0 { 0 } else { leaves[i - 1].0 };
            let want_next = leaves.get(i + 1).map_or(0, |l| l.0);
            if prev != want_prev || next != want_next {
                return Err(Error::Corruption(format!(
                    "leaf {id}: sibling links ({prev}, {next}) should be ({want_prev}, {want_next})"
                )));
            }
        }
        Ok(stats)
    }

    fn check_node(
        &self,
        id: PageId,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        depth: usize,
        stats: &mut TreeStats,
        leaves: &mut Vec<(PageId, PageId, PageId)>,
    ) -> Result<()> {
        let bad = |what: String| Error::Corruption(format!("B+tree page {id}: {what}"));
        let in_bounds = |key: &[u8]| lo.is_none_or(|l| key >= l) && hi.is_none_or(|h| key < h);
        match self.load(id)? {
            Node::Leaf {
                entries,
                prev,
                next,
            } => {
                if stats.depth == 0 {
                    stats.depth = depth;
                } else if stats.depth != depth {
                    return Err(bad(format!(
                        "leaf at depth {depth}, others at {}",
                        stats.depth
                    )));
                }
                stats.leaf_pages += 1;
                stats.entries += entries.len() as u64;
                for (key, value) in &entries {
                    if !in_bounds(key) {
                        return Err(bad("key outside its parent's separator range".into()));
                    }
                    if let Value::Overflow { len, first } = value {
                        stats.overflow_pages += overflow::chain_pages(&self.pager, *first)? as u64;
                        overflow::read_chain(&self.pager, *first, *len)?;
                    }
                }
                leaves.push((id, prev, next));
            }
            Node::Internal { entries, rightmost } => {
                if entries.is_empty() {
                    return Err(bad("internal node without separators".into()));
                }
                stats.internal_pages += 1;
                let mut low = lo;
                for (key, child) in &entries {
                    if !in_bounds(key) {
                        return Err(bad("separator outside its parent's range".into()));
                    }
                    self.check_node(*child, low, Some(key), depth + 1, stats, leaves)?;
                    low = Some(key);
                }
                self.check_node(rightmost, low, hi, depth + 1, stats, leaves)?;
            }
        }
        Ok(())
    }
}

/// An iterator over a key range. Holds the tree's read lock until dropped,
/// so writers wait; keep iterations short or collect what you need.
pub struct Range<'a>(Walk<'a>);

impl Iterator for Range<'_> {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        let item = match self.0.next_entry()? {
            Ok((key, value)) => self.0.tree.read_value(value).map(|value| (key, value)),
            Err(e) => Err(e),
        };
        if item.is_err() {
            self.0.done = true;
        }
        Some(item)
    }
}

/// Like [`Range`], but yields values unread ([`RawValue`]).
pub struct RawRange<'a>(Walk<'a>);

impl Iterator for RawRange<'_> {
    type Item = Result<(Vec<u8>, RawValue)>;

    fn next(&mut self) -> Option<Self::Item> {
        Some(
            self.0
                .next_entry()?
                .map(|(key, value)| (key, RawValue(value))),
        )
    }
}

/// The leaf walk behind [`Range`] and [`RawRange`].
struct Walk<'a> {
    tree: &'a BTree,
    _guard: RwLockReadGuard<'a, ()>,
    entries: Vec<LeafEntry>,
    prev: PageId,
    next: PageId,
    pos: usize,
    reverse: bool,
    lo: Bound<Vec<u8>>,
    hi: Bound<Vec<u8>>,
    done: bool,
}

impl Walk<'_> {
    fn load_leaf(&mut self, id: PageId) -> Result<()> {
        let Node::Leaf {
            entries,
            prev,
            next,
        } = self.tree.load(id)?
        else {
            return Err(Error::Corruption(format!(
                "leaf sibling link points at non-leaf page {id}"
            )));
        };
        self.pos = if self.reverse { entries.len() } else { 0 };
        self.entries = entries;
        self.prev = prev;
        self.next = next;
        Ok(())
    }

    /// The next entry in range. Each entry is visited once, so it is moved
    /// out of the decoded leaf rather than copied.
    fn step(&mut self) -> Result<Option<LeafEntry>> {
        loop {
            let entry = if self.reverse {
                if self.pos == 0 {
                    if self.prev == 0 {
                        return Ok(None);
                    }
                    self.load_leaf(self.prev)?;
                    continue;
                }
                self.pos -= 1;
                &mut self.entries[self.pos]
            } else {
                if self.pos == self.entries.len() {
                    if self.next == 0 {
                        return Ok(None);
                    }
                    self.load_leaf(self.next)?;
                    continue;
                }
                self.pos += 1;
                &mut self.entries[self.pos - 1]
            };
            let key = entry.0.as_slice();
            let past_end = if self.reverse {
                match &self.lo {
                    Bound::Included(l) => key < l.as_slice(),
                    Bound::Excluded(l) => key <= l.as_slice(),
                    Bound::Unbounded => false,
                }
            } else {
                match &self.hi {
                    Bound::Included(h) => key > h.as_slice(),
                    Bound::Excluded(h) => key >= h.as_slice(),
                    Bound::Unbounded => false,
                }
            };
            if past_end {
                return Ok(None);
            }
            let key = std::mem::take(&mut entry.0);
            let value = std::mem::replace(&mut entry.1, Value::Inline(Vec::new()));
            return Ok(Some((key, value)));
        }
    }

    fn next_entry(&mut self) -> Option<Result<LeafEntry>> {
        if self.done {
            return None;
        }
        let item = self.step().transpose();
        if !matches!(item, Some(Ok(_))) {
            self.done = true;
        }
        item
    }
}
