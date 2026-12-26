//! B+tree node layout inside a page body (slotted page).
//!
//! ```text
//! body offset  size  field
//!           0     2  cell count
//!           2     2  start of the cell area (cells are packed at the end)
//!           4     2  the slot after that of the last insert (0: none)
//!           6     2  signed: how many inserts in a row, up to that one, went
//!                    right after the one before (negative: right before it)
//!           8     8  leaf: next leaf id   | internal: rightmost child id
//!          16     8  leaf: previous leaf  | internal: unused (0)
//!          24  2*n  slot array: cell offsets, in key order
//!            ...    free space
//!            ...    cells
//!
//! leaf cell:      u16 key_len | u8 flags | u32 value_len | key | value
//!                 (flags bit 0: value is an overflow chain; then the value
//!                  field is the u64 id of its first page, and value_len the
//!                  length of the whole value. No other bit is defined: a
//!                  reader refuses a cell with one.)
//! internal cell:  u16 key_len | u64 child | key
//! ```
//! An internal cell `(key, child)` means: `child` holds the keys `< key`
//! (and `>=` the previous cell's key). The rightmost child holds the rest.
//!
//! [`Node::encode`] packs the cells at the end of the body, in slot order.
//! Writes in place change only what they must (M7 design, step 1): an insert
//! ([`insert_leaf_cell`], [`insert_child`]) puts its cell in front of the
//! others, and a delete ([`remove_leaf_cell`], [`remove_child`]) leaves a hole
//! of zeros, until the next encode packs the cells again. Cells are found only
//! through their slots, so they may be in any order, and free space may come in
//! more than one piece. What the header says about the last inserts is a hint
//! for the next split ([`Cells::run`]), and may be wrong.

use std::ops::Range;

use crate::error::{Error, Result};
use crate::pager::page::{read_u64, write_u64};
use crate::pager::{PageId, PageType};

pub(crate) const NODE_HEADER: usize = 24;
pub(crate) const SLOT: usize = 2;
pub(crate) const LEAF_CELL_FIXED: usize = 2 + 1 + 4;
pub(crate) const INTERNAL_CELL_FIXED: usize = 2 + 8;
const FLAG_OVERFLOW: u8 = 1;
/// Where the hints for the next split are.
const LAST: usize = 4;
const RUN: usize = 6;
/// Where a leaf's links are: to the next leaf, and to the one before.
const NEXT: usize = 8;
const PREV: usize = 16;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Value {
    Inline(Vec<u8>),
    Overflow { len: u32, first: PageId },
}

/// A value where it lies in its leaf: its bytes, or the length and the first
/// page of its overflow chain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ValueRef<'a> {
    Inline(&'a [u8]),
    Overflow { len: u32, first: PageId },
}

impl Value {
    pub(crate) fn as_ref(&self) -> ValueRef<'_> {
        match self {
            Self::Inline(data) => ValueRef::Inline(data),
            &Self::Overflow { len, first } => ValueRef::Overflow { len, first },
        }
    }
}

impl ValueRef<'_> {
    pub(crate) fn to_value(self) -> Value {
        match self {
            Self::Inline(data) => Value::Inline(data.to_vec()),
            Self::Overflow { len, first } => Value::Overflow { len, first },
        }
    }

    /// The bytes that it takes in a leaf.
    fn len(self) -> usize {
        match self {
            Self::Inline(data) => data.len(),
            Self::Overflow { .. } => 8,
        }
    }
}

/// The way that keys come in, if they come in order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Run {
    /// Each one right after the one before it.
    Up,
    /// Each one right before the one before it.
    Down,
}

pub(crate) type LeafEntry = (Vec<u8>, Value);
pub(crate) type InternalEntry = (Vec<u8>, PageId);

#[derive(Clone, Debug)]
pub(crate) enum Node {
    Leaf {
        entries: Vec<LeafEntry>,
        prev: PageId,
        next: PageId,
    },
    Internal {
        entries: Vec<InternalEntry>,
        rightmost: PageId,
    },
}

/// Where a leaf cell is in its node's body, as its header says.
#[derive(Clone, Copy, Debug)]
pub(crate) struct LeafCell {
    at: usize,
    key_len: usize,
    /// The bytes of the cell, without its slot.
    len: usize,
    /// If the value is in an overflow chain: its length, and the first page.
    pub(crate) chain: Option<(u32, PageId)>,
}

impl LeafCell {
    pub(crate) fn key(self, body: &[u8]) -> &[u8] {
        &body[self.at + LEAF_CELL_FIXED..][..self.key_len]
    }

    pub(crate) fn value(self, body: &[u8]) -> ValueRef<'_> {
        match self.chain {
            Some((len, first)) => ValueRef::Overflow { len, first },
            None => ValueRef::Inline(&body[self.value_at()..self.end()]),
        }
    }

    fn value_at(self) -> usize {
        self.at + LEAF_CELL_FIXED + self.key_len
    }

    fn end(self) -> usize {
        self.at + self.len
    }
}

/// The bytes that a leaf cell takes in a node, its slot included.
pub(crate) fn leaf_cell_size(key: &[u8], value: ValueRef<'_>) -> usize {
    LEAF_CELL_FIXED + key.len() + value.len() + SLOT
}

pub(crate) fn internal_cell_size(key: &[u8]) -> usize {
    INTERNAL_CELL_FIXED + key.len() + SLOT
}

fn read_u16(buf: &[u8], at: usize) -> usize {
    usize::from(u16::from_le_bytes([buf[at], buf[at + 1]]))
}

fn write_u16(buf: &mut [u8], at: usize, value: usize) {
    let value = u16::try_from(value).expect("node offsets fit in u16");
    buf[at..at + 2].copy_from_slice(&value.to_le_bytes());
}

fn corrupt(id: PageId, what: &str) -> Error {
    Error::Corruption(format!("B+tree page {id}: {what}"))
}

impl Node {
    pub(crate) fn page_type(&self) -> PageType {
        match self {
            Self::Leaf { .. } => PageType::BTreeLeaf,
            Self::Internal { .. } => PageType::BTreeInternal,
        }
    }

    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Leaf { entries, .. } => entries.len(),
            Self::Internal { entries, .. } => entries.len(),
        }
    }

    /// Bytes this node needs in a page body.
    pub(crate) fn size(&self) -> usize {
        NODE_HEADER
            + match self {
                Self::Leaf { entries, .. } => entries
                    .iter()
                    .map(|(k, v)| leaf_cell_size(k, v.as_ref()))
                    .sum::<usize>(),
                Self::Internal { entries, .. } => {
                    entries.iter().map(|(k, _)| internal_cell_size(k)).sum()
                }
            }
    }

    pub(crate) fn encode(&self, body: &mut [u8]) {
        assert!(self.size() <= body.len(), "node does not fit in its page");
        body.fill(0);
        let mut end = body.len();
        match self {
            Self::Leaf {
                entries,
                prev,
                next,
            } => {
                for (i, (key, value)) in entries.iter().enumerate() {
                    end -= leaf_cell_size(key, value.as_ref()) - SLOT;
                    put_leaf_cell(body, end, key, value.as_ref());
                    write_u16(body, NODE_HEADER + i * SLOT, end);
                }
                write_u64(body, NEXT, *next);
                write_u64(body, PREV, *prev);
            }
            Self::Internal { entries, rightmost } => {
                for (i, (key, child)) in entries.iter().enumerate() {
                    end -= internal_cell_size(key) - SLOT;
                    put_internal_cell(body, end, key, *child);
                    write_u16(body, NODE_HEADER + i * SLOT, end);
                }
                write_u64(body, NEXT, *rightmost);
            }
        }
        write_u16(body, 0, self.len());
        write_u16(body, 2, end);
    }

    /// Decode and sanity-check a node. Every offset is bounds-checked, so a
    /// damaged page yields `Corruption`, never a panic. A node that decodes
    /// also encodes: its cells take no more than the page has.
    pub(crate) fn decode(kind: PageType, body: &[u8], id: PageId) -> Result<Self> {
        let cells = Cells::new(body, id)?;
        cells.check(kind)?;
        Ok(match kind {
            PageType::BTreeLeaf => Self::Leaf {
                entries: (0..cells.len())
                    .map(|i| {
                        let (key, value) = cells.leaf(i)?;
                        Ok((key.to_vec(), value.to_value()))
                    })
                    .collect::<Result<_>>()?,
                next: cells.link(),
                prev: cells.prev(),
            },
            _ => Self::Internal {
                entries: (0..cells.len())
                    .map(|i| cells.internal(i).map(|(key, child)| (key.to_vec(), child)))
                    .collect::<Result<_>>()?,
                rightmost: cells.link(),
            },
        })
    }
}

pub(crate) const UNSORTED: &str = "keys are not in strictly increasing order";

/// A node's cells, read in place: a lookup binary-searches the slot array
/// and copies only the cell it needs, instead of decoding the whole node.
/// Every offset is bounds-checked, like [`Node::decode`].
pub(crate) struct Cells<'a> {
    body: &'a [u8],
    count: usize,
    /// Where the cells begin: free space lies between the slots and there.
    start: usize,
    id: PageId,
}

impl<'a> Cells<'a> {
    pub(crate) fn new(body: &'a [u8], id: PageId) -> Result<Self> {
        let count = read_u16(body, 0);
        let start = match count {
            0 => body.len(),
            _ => read_u16(body, 2),
        };
        if NODE_HEADER + count * SLOT > start || start > body.len() {
            return Err(corrupt(id, "slot array overlaps the cells"));
        }
        Ok(Self {
            body,
            count,
            start,
            id,
        })
    }

    pub(crate) fn len(&self) -> usize {
        self.count
    }

    /// Leaf: the next leaf's id. Internal node: the rightmost child.
    pub(crate) fn link(&self) -> PageId {
        read_u64(self.body, NEXT)
    }

    /// Leaf: the id of the leaf before.
    pub(crate) fn prev(&self) -> PageId {
        read_u64(self.body, PREV)
    }

    /// The error of a caller that found the node damaged.
    pub(crate) fn corrupt(&self, what: &str) -> Error {
        corrupt(self.id, what)
    }

    fn slice(&self, at: usize, len: usize) -> Result<&'a [u8]> {
        self.body
            .get(at..at + len)
            .ok_or_else(|| corrupt(self.id, "cell runs past the end of the page"))
    }

    fn cell(&self, i: usize) -> Result<usize> {
        if i >= self.count {
            return Err(corrupt(self.id, "cell index past the cell count"));
        }
        // The next insert would write over one that lies before the start.
        let at = read_u16(self.body, NODE_HEADER + i * SLOT);
        if at < self.start || at >= self.body.len() {
            return Err(corrupt(self.id, "cell offset out of bounds"));
        }
        Ok(at)
    }

    /// Whether a leaf cell with these flags keeps its value in an overflow
    /// chain. No other flag is defined: a cell with one is damaged.
    fn overflow(&self, flags: u8) -> Result<bool> {
        if flags & !FLAG_OVERFLOW != 0 {
            return Err(corrupt(
                self.id,
                &format!("leaf cell with unknown flags {flags:#04x}"),
            ));
        }
        Ok(flags == FLAG_OVERFLOW)
    }

    /// Key of leaf cell `i`.
    pub(crate) fn leaf_key(&self, i: usize) -> Result<&'a [u8]> {
        let at = self.cell(i)?;
        let key_len = read_u16(self.slice(at, LEAF_CELL_FIXED)?, 0);
        self.slice(at + LEAF_CELL_FIXED, key_len)
    }

    /// Leaf cell `i`: where it is.
    pub(crate) fn leaf_cell(&self, i: usize) -> Result<LeafCell> {
        let at = self.cell(i)?;
        let head = self.slice(at, LEAF_CELL_FIXED)?;
        let key_len = read_u16(head, 0);
        let overflow = self.overflow(head[2])?;
        let value_len = u32::from_le_bytes([head[3], head[4], head[5], head[6]]);
        let len = LEAF_CELL_FIXED + key_len + if overflow { 8 } else { value_len as usize };
        let cell = self.slice(at, len)?;
        Ok(LeafCell {
            at,
            key_len,
            len,
            chain: overflow.then(|| (value_len, read_u64(cell, len - 8))),
        })
    }

    /// Key and value of leaf cell `i`.
    pub(crate) fn leaf(&self, i: usize) -> Result<(&'a [u8], ValueRef<'a>)> {
        let cell = self.leaf_cell(i)?;
        Ok((cell.key(self.body), cell.value(self.body)))
    }

    /// Key and child of internal cell `i`.
    pub(crate) fn internal(&self, i: usize) -> Result<(&'a [u8], PageId)> {
        let at = self.cell(i)?;
        let head = self.slice(at, INTERNAL_CELL_FIXED)?;
        let key = self.slice(at + INTERNAL_CELL_FIXED, read_u16(head, 0))?;
        Ok((key, read_u64(head, 2)))
    }

    /// Internal node: the child that pointer `i` leads to. The one after the
    /// last cell is the rightmost child.
    pub(crate) fn child(&self, i: usize) -> Result<PageId> {
        if i == self.count {
            return Ok(self.link());
        }
        Ok(self.internal(i)?.1)
    }

    /// Internal node: the index of the child pointer to follow for `key` (the
    /// first separator greater than `key`), and that child.
    pub(crate) fn child_for(&self, key: &[u8]) -> Result<(usize, PageId)> {
        let (mut lo, mut hi) = (0, self.count);
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            if self.internal(mid)?.0 <= key {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        Ok((lo, self.child(lo)?))
    }

    /// Leaf: `Ok(i)` if cell `i` holds `key`, else `Err(i)`, the position
    /// where it would go.
    pub(crate) fn search(&self, key: &[u8]) -> Result<std::result::Result<usize, usize>> {
        self.search_from(0, key)
    }

    /// [`Cells::search`] for a key that comes after those of the first `lo` cells.
    pub(crate) fn search_from(
        &self,
        mut lo: usize,
        key: &[u8],
    ) -> Result<std::result::Result<usize, usize>> {
        let mut hi = self.count;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.leaf_key(mid)?.cmp(key) {
                std::cmp::Ordering::Less => lo = mid + 1,
                std::cmp::Ordering::Greater => hi = mid,
                std::cmp::Ordering::Equal => return Ok(Ok(mid)),
            }
        }
        Ok(Err(lo))
    }

    /// The free bytes beside the slot array.
    fn room(&self) -> usize {
        self.start - (NODE_HEADER + self.count * SLOT)
    }

    /// The run of inserts that one at slot `i` goes on with, and how many it is
    /// with that one, not counting the first.
    pub(crate) fn run(&self, i: usize) -> Option<(Run, usize)> {
        let run = i16::from_le_bytes([self.body[RUN], self.body[RUN + 1]]);
        let and_one = |run: i16| 1 + usize::from(run.unsigned_abs());
        match read_u16(self.body, LAST) {
            0 => None,
            last if last == i => Some((Run::Up, and_one(run.max(0)))),
            last if last == i + 1 => Some((Run::Down, and_one(run.min(0)))),
            _ => None,
        }
    }

    /// Check the whole node: its cells are whole and do not overlap, and its
    /// keys increase.
    pub(crate) fn check(&self, kind: PageType) -> Result<()> {
        let mut before: Option<&[u8]> = None;
        let mut places = Vec::with_capacity(self.count);
        for i in 0..self.count {
            let (key, place) = match kind {
                PageType::BTreeLeaf => {
                    let cell = self.leaf_cell(i)?;
                    (cell.key(self.body), (cell.at, cell.end()))
                }
                PageType::BTreeInternal => {
                    let (key, _) = self.internal(i)?;
                    let at = self.cell(i)?;
                    (key, (at, at + INTERNAL_CELL_FIXED + key.len()))
                }
                _ => break,
            };
            if before.is_some_and(|before| before >= key) {
                return Err(self.corrupt(UNSORTED));
            }
            before = Some(key);
            places.push(place);
        }
        if !matches!(kind, PageType::BTreeLeaf | PageType::BTreeInternal) {
            return Err(self.corrupt(&format!("expected a B+tree page, found {kind:?}")));
        }
        places.sort_unstable();
        if places.windows(2).any(|pair| pair[0].1 > pair[1].0) {
            return Err(self.corrupt("two cells overlap"));
        }
        Ok(())
    }

    /// Bytes the node needs in a page body, as [`Node::size`] counts them
    /// once it is decoded; read from the cells' headers alone.
    pub(crate) fn packed_size(&self, kind: PageType) -> Result<usize> {
        let mut total = NODE_HEADER;
        for i in 0..self.count {
            total += SLOT
                + match kind {
                    PageType::BTreeLeaf => self.leaf_cell(i)?.len,
                    PageType::BTreeInternal => {
                        let at = self.cell(i)?;
                        let key_len = read_u16(self.slice(at, INTERNAL_CELL_FIXED)?, 0);
                        self.slice(at, INTERNAL_CELL_FIXED + key_len)?.len()
                    }
                    other => {
                        return Err(corrupt(
                            self.id,
                            &format!("expected a B+tree page, found {other:?}"),
                        ));
                    }
                };
        }
        Ok(total)
    }
}

/// Write the leaf cell of `key` and `value` at `body[at..]`, laid out as the
/// module's documentation says.
fn put_leaf_cell(body: &mut [u8], at: usize, key: &[u8], value: ValueRef<'_>) {
    write_u16(body, at, key.len());
    let key_at = at + LEAF_CELL_FIXED;
    body[key_at..key_at + key.len()].copy_from_slice(key);
    let value_at = key_at + key.len();
    match value {
        ValueRef::Inline(data) => {
            body[at + 2] = 0;
            let len = u32::try_from(data.len()).expect("inline value fits");
            body[at + 3..at + 7].copy_from_slice(&len.to_le_bytes());
            body[value_at..value_at + data.len()].copy_from_slice(data);
        }
        ValueRef::Overflow { len, first } => {
            body[at + 2] = FLAG_OVERFLOW;
            body[at + 3..at + 7].copy_from_slice(&len.to_le_bytes());
            write_u64(body, value_at, first);
        }
    }
}

/// The same for the internal cell of `key` and `child`.
fn put_internal_cell(body: &mut [u8], at: usize, key: &[u8], child: PageId) {
    write_u16(body, at, key.len());
    write_u64(body, at + 2, child);
    body[at + INTERNAL_CELL_FIXED..][..key.len()].copy_from_slice(key);
}

/// Make room for a cell of `len` bytes at slot `i`, if the free space between
/// the slot array and the cells holds it and its slot: the cell goes in front
/// of the others, its slot into the slot array, and no other cell moves.
/// Returns where the caller has to write the cell. `None`, with nothing
/// changed, if there is not room enough there: the free space in holes left by
/// deletes counts only once the node is encoded again.
fn insert_slot(body: &mut [u8], i: usize, len: usize, id: PageId) -> Result<Option<usize>> {
    let cells = Cells::new(body, id)?;
    let (count, start, seen) = (cells.count, cells.start, cells.run(i));
    if i > count {
        return Err(corrupt(id, "cell index past the cell count"));
    }
    if cells.room() < len + SLOT {
        return Ok(None);
    }
    let at = start - len;
    let slot = NODE_HEADER + i * SLOT;
    body.copy_within(slot..NODE_HEADER + count * SLOT, slot + SLOT);
    write_u16(body, slot, at);
    write_u16(body, 0, count + 1);
    write_u16(body, 2, at);
    set_run(body, i, seen);
    Ok(Some(at))
}

/// Let the header say that the last insert went to slot `i`, and which run it
/// went on with ([`Cells::run`]). A node that is encoded has forgotten it.
pub(crate) fn set_run(body: &mut [u8], i: usize, seen: Option<(Run, usize)>) {
    let number = |n: usize| i16::try_from(n).unwrap_or(i16::MAX);
    let run = match seen {
        None => 0,
        Some((Run::Up, n)) => number(n),
        Some((Run::Down, n)) => -number(n),
    };
    write_u16(body, LAST, i + 1);
    body[RUN..RUN + 2].copy_from_slice(&run.to_le_bytes());
}

/// Take slot `i` out of the slot array, and make its cell `body[cell]` zeros: a
/// hole that the next [`Node::encode`] packs away. Nothing else of the node is
/// moved.
fn remove_slot(body: &mut [u8], i: usize, cell: Range<usize>) {
    let count = read_u16(body, 0);
    let slot = NODE_HEADER + i * SLOT;
    let slots_end = NODE_HEADER + count * SLOT;
    body.copy_within(slot + SLOT..slots_end, slot);
    body[slots_end - SLOT..slots_end].fill(0);
    body[cell.clone()].fill(0);
    let count = count - 1;
    write_u16(body, 0, count);
    // The cell area begins later if this cell was its first: a hole there
    // is free space next to the slot array.
    if count == 0 {
        write_u16(body, 2, body.len());
    } else if cell.start == read_u16(body, 2) {
        write_u16(body, 2, cell.end);
    }
}

/// Insert a leaf cell at slot `i` in place, if there is room beside the slot
/// array. The caller has found `i` with [`Cells::search`]. Returns `false`,
/// and changes nothing, if not.
pub(crate) fn insert_leaf_cell(
    body: &mut [u8],
    i: usize,
    key: &[u8],
    value: ValueRef<'_>,
    id: PageId,
) -> Result<bool> {
    let len = leaf_cell_size(key, value) - SLOT;
    let Some(at) = insert_slot(body, i, len, id)? else {
        return Ok(false);
    };
    put_leaf_cell(body, at, key, value);
    Ok(true)
}

/// The child that pointer `i` of an internal node leads to was split: it is
/// `left` now, and `right` comes after it, with the keys from `key` on.
/// Returns `false`, and changes nothing, if there is no room for that beside
/// the slot array.
pub(crate) fn insert_child(
    body: &mut [u8],
    i: usize,
    key: &[u8],
    (left, right): (PageId, PageId),
    id: PageId,
) -> Result<bool> {
    // It is there, before anything is changed.
    Cells::new(body, id)?.child(i)?;
    let len = internal_cell_size(key) - SLOT;
    let Some(at) = insert_slot(body, i, len, id)? else {
        return Ok(false);
    };
    put_internal_cell(body, at, key, left);
    set_child(body, i + 1, right, id)?;
    Ok(true)
}

/// Let pointer `i` of an internal node lead to `child`.
pub(crate) fn set_child(body: &mut [u8], i: usize, child: PageId, id: PageId) -> Result<()> {
    let cells = Cells::new(body, id)?;
    let at = if i == cells.len() {
        NEXT
    } else {
        cells.internal(i)?; // whole
        cells.cell(i)? + 2
    };
    write_u64(body, at, child);
    Ok(())
}

/// The children that pointers `i` and `i + 1` of an internal node lead to are
/// one now, `child`: the separator between them goes.
pub(crate) fn remove_child(body: &mut [u8], i: usize, child: PageId, id: PageId) -> Result<()> {
    let cells = Cells::new(body, id)?;
    let at = cells.cell(i)?;
    let len = internal_cell_size(cells.internal(i)?.0) - SLOT;
    cells.child(i + 1)?;
    remove_slot(body, i, at..at + len);
    set_child(body, i, child, id)
}

/// Copy the cells of leaf `from` into leaf `into`, all of them before its own
/// ones (`front`) or after them. Returns `false`, and changes nothing, if there
/// is no room for them beside the slot array.
pub(crate) fn add_cells(
    into: &mut [u8],
    from: &[u8],
    front: bool,
    (into_id, from_id): (PageId, PageId),
) -> Result<bool> {
    let new = Cells::new(from, from_id)?;
    let own = Cells::new(into, into_id)?;
    if new.packed_size(PageType::BTreeLeaf)? - NODE_HEADER > own.room() {
        return Ok(false);
    }
    let first = if front { 0 } else { own.len() };
    for i in 0..new.len() {
        let (key, value) = new.leaf(i)?;
        insert_leaf_cell(into, first + i, key, value, into_id)?;
    }
    write_u16(into, LAST, 0); // that was no run of inserts
    write_u16(into, RUN, 0);
    Ok(true)
}

/// Let a leaf name another leaf as the one before or after it.
pub(crate) fn set_links(body: &mut [u8], prev: Option<PageId>, next: Option<PageId>) {
    if let Some(prev) = prev {
        write_u64(body, PREV, prev);
    }
    if let Some(next) = next {
        write_u64(body, NEXT, next);
    }
}

/// Let the value of leaf cell `i`, whose overflow chain changed, name its new
/// length and its new first page.
pub(crate) fn set_chain(
    body: &mut [u8],
    i: usize,
    (len, first): (u32, PageId),
    id: PageId,
) -> Result<()> {
    let cell = Cells::new(body, id)?.leaf_cell(i)?;
    if cell.chain.is_none() {
        return Err(corrupt(id, "a value without an overflow chain"));
    }
    body[cell.at + 3..cell.at + 7].copy_from_slice(&len.to_le_bytes());
    write_u64(body, cell.value_at(), first);
    Ok(())
}

/// Write `value` over the value of leaf cell `i`, if both are inline and of
/// the same length. Returns `false`, and changes nothing, otherwise.
pub(crate) fn replace_leaf_value(
    body: &mut [u8],
    i: usize,
    value: ValueRef<'_>,
    id: PageId,
) -> Result<bool> {
    let ValueRef::Inline(data) = value else {
        return Ok(false);
    };
    let cell = Cells::new(body, id)?.leaf_cell(i)?;
    let old = &mut body[cell.value_at()..cell.end()];
    if cell.chain.is_some() || old.len() != data.len() {
        return Ok(false);
    }
    old.copy_from_slice(data);
    Ok(true)
}

/// Remove leaf cell `i` in place: its slot leaves the slot array, and its
/// bytes become zeros. Nothing else of the node is read or moved. Returns the
/// first page of the value's overflow chain, if it had one: the caller frees
/// the chain.
pub(crate) fn remove_leaf_cell(body: &mut [u8], i: usize, id: PageId) -> Result<Option<PageId>> {
    let cell = Cells::new(body, id)?.leaf_cell(i)?;
    remove_slot(body, i, cell.at..cell.end());
    Ok(cell.chain.map(|(_, first)| first))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BODY: usize = 4000;
    const ID: PageId = 9;

    fn entries(n: u8) -> Vec<LeafEntry> {
        (0..n)
            .map(|i| {
                (
                    vec![i; 3],
                    Value::Inline(vec![i + 100; 40 + usize::from(i)]),
                )
            })
            .collect()
    }

    fn leaf_body(entries: &[LeafEntry]) -> Vec<u8> {
        let mut body = vec![0xAA; BODY]; // encode must clear it
        Node::Leaf {
            entries: entries.to_vec(),
            prev: 3,
            next: 5,
        }
        .encode(&mut body);
        body
    }

    fn decoded(body: &[u8]) -> Vec<LeafEntry> {
        match Node::decode(PageType::BTreeLeaf, body, ID).unwrap() {
            Node::Leaf {
                entries,
                prev,
                next,
            } => {
                assert_eq!((prev, next), (3, 5), "the links stay");
                entries
            }
            Node::Internal { .. } => panic!("a leaf decodes as a leaf"),
        }
    }

    /// Offset of each cell, by key.
    fn offsets(body: &[u8]) -> Vec<(Vec<u8>, usize)> {
        let cells = Cells::new(body, ID).unwrap();
        (0..cells.len())
            .map(|i| (cells.leaf_key(i).unwrap().to_vec(), cells.cell(i).unwrap()))
            .collect()
    }

    #[test]
    fn removing_cells_in_place_leaves_zeros_and_moves_nothing_else() {
        let mut want = entries(10);
        let mut body = leaf_body(&want);
        // Cells are written from the end in slot order: the last one starts
        // the cell area, the first one ends the page. Then one in the middle.
        for i in [9, 4, 0] {
            let cell = Cells::new(&body, ID).unwrap().leaf_cell(i).unwrap();
            let mut stay = offsets(&body);
            stay.remove(i);
            assert_eq!(remove_leaf_cell(&mut body, i, ID).unwrap(), None);
            want.remove(i);
            assert!(
                body[cell.at..cell.end()].iter().all(|&b| b == 0),
                "cell {i}"
            );
            assert_eq!(offsets(&body), stay, "the other cells stay where they were");
            assert_eq!(decoded(&body), want);
            let packed = Node::decode(PageType::BTreeLeaf, &body, ID).unwrap().size();
            let cells = Cells::new(&body, ID).unwrap();
            assert_eq!(cells.packed_size(PageType::BTreeLeaf).unwrap(), packed);
        }
        // The first removal moved the start of the cell area past its hole.
        let lowest = offsets(&body).iter().map(|(_, at)| *at).min().unwrap();
        assert_eq!(read_u16(&body, 2), lowest);
        // Encoding the node again packs the cells.
        let again = leaf_body(&decoded(&body));
        let cells: usize = want
            .iter()
            .map(|(k, v)| leaf_cell_size(k, v.as_ref()) - SLOT)
            .sum();
        assert_eq!(read_u16(&again, 2), BODY - cells);
    }

    #[test]
    fn inserting_in_place_puts_the_cell_in_front_and_moves_nothing_else() {
        let mut want = entries(6);
        let mut body = leaf_body(&want);
        let start = read_u16(&body, 2);
        let before = offsets(&body);
        // Between the keys [2, 2, 2] and [3, 3, 3].
        let (key, value) = (vec![2, 2, 2, 9], Value::Inline(vec![7; 30]));
        let i = Cells::new(&body, ID)
            .unwrap()
            .search(&key)
            .unwrap()
            .unwrap_err();
        assert_eq!(i, 3);
        assert!(insert_leaf_cell(&mut body, i, &key, value.as_ref(), ID).unwrap());
        want.insert(i, (key.clone(), value.clone()));
        assert_eq!(decoded(&body), want);
        let len = leaf_cell_size(&key, value.as_ref()) - SLOT;
        assert_eq!(read_u16(&body, 2), start - len, "in front of the others");
        let mut after = offsets(&body);
        assert_eq!(after.remove(i), (key, start - len));
        assert_eq!(after, before, "the other cells stay where they were");
        let packed = Node::decode(PageType::BTreeLeaf, &body, ID).unwrap().size();
        let cells = Cells::new(&body, ID).unwrap();
        assert_eq!(cells.packed_size(PageType::BTreeLeaf).unwrap(), packed);
    }

    #[test]
    fn inserting_without_room_beside_the_slots_changes_nothing() {
        // 50 cells of 70 bytes: 376 bytes free beside the slots. With a hole
        // of 70 more there would be room after packing, but not in place.
        let mut want: Vec<LeafEntry> = (0..50u8)
            .map(|i| (vec![i; 3], Value::Inline(vec![i; 60])))
            .collect();
        let mut body = leaf_body(&want);
        remove_leaf_cell(&mut body, 10, ID).unwrap();
        want.remove(10);
        let before = body.clone();
        let key = [200; 3];
        let i = Cells::new(&body, ID)
            .unwrap()
            .search(&key)
            .unwrap()
            .unwrap_err();
        let value = ValueRef::Inline(&[1; 400]);
        assert!(!insert_leaf_cell(&mut body, i, &key, value, ID).unwrap());
        assert_eq!(body, before);
        assert_eq!(decoded(&body), want);
    }

    #[test]
    fn a_value_of_the_same_size_is_replaced_in_place() {
        let mut want = entries(5);
        let mut body = leaf_body(&want);
        let before = offsets(&body);
        let same = ValueRef::Inline(&[9; 42]); // entry 2 has 42 bytes
        assert!(replace_leaf_value(&mut body, 2, same, ID).unwrap());
        want[2].1 = same.to_value();
        assert_eq!(decoded(&body), want);
        assert_eq!(offsets(&body), before);
        let snapshot = body.clone();
        let longer = ValueRef::Inline(&[9; 43]);
        assert!(!replace_leaf_value(&mut body, 2, longer, ID).unwrap());
        let chain = ValueRef::Overflow { len: 42, first: 3 };
        assert!(!replace_leaf_value(&mut body, 2, chain, ID).unwrap());
        assert_eq!(body, snapshot);
    }

    #[test]
    fn removing_every_cell_leaves_an_empty_leaf() {
        let mut body = leaf_body(&entries(6));
        for _ in 0..6 {
            remove_leaf_cell(&mut body, 0, ID).unwrap();
        }
        assert_eq!(read_u16(&body, 0), 0);
        assert_eq!(read_u16(&body, 2), BODY);
        assert!(body[NODE_HEADER..].iter().all(|&b| b == 0));
        assert!(decoded(&body).is_empty());
        let cells = Cells::new(&body, ID).unwrap();
        assert_eq!(cells.packed_size(PageType::BTreeLeaf).unwrap(), NODE_HEADER);
        // The same as an empty leaf encoded from scratch.
        assert_eq!(body, leaf_body(&[]));
    }

    #[test]
    fn removing_an_overflow_cell_returns_its_chain() {
        let mut want = entries(3);
        // Between the keys [0, 0, 0] and [1, 1, 1].
        want.insert(
            1,
            (
                vec![0, 0, 0, 1],
                Value::Overflow {
                    len: 90_000,
                    first: 77,
                },
            ),
        );
        let mut body = leaf_body(&want);
        assert_eq!(remove_leaf_cell(&mut body, 1, ID).unwrap(), Some(77));
        want.remove(1);
        assert_eq!(decoded(&body), want);
    }

    #[test]
    fn packed_size_matches_the_decoded_size() {
        let internal = Node::Internal {
            entries: (0..20u8)
                .map(|i| (vec![i; usize::from(i) + 1], u64::from(i) + 10))
                .collect(),
            rightmost: 99,
        };
        let mut body = vec![0; BODY];
        internal.encode(&mut body);
        let cells = Cells::new(&body, ID).unwrap();
        assert_eq!(
            cells.packed_size(PageType::BTreeInternal).unwrap(),
            internal.size()
        );
        assert!(matches!(
            cells.packed_size(PageType::Free),
            Err(Error::Corruption(_))
        ));
    }

    #[test]
    fn a_damaged_cell_is_refused_and_the_page_left_alone() {
        let mut body = leaf_body(&entries(5));
        write_u16(&mut body, NODE_HEADER + 2 * SLOT, 0xFFFF); // slot 2 points outside
        let before = body.clone();
        assert!(matches!(
            remove_leaf_cell(&mut body, 2, ID),
            Err(Error::Corruption(_))
        ));
        assert!(matches!(
            remove_leaf_cell(&mut body, 7, ID),
            Err(Error::Corruption(_))
        ));
        assert_eq!(body, before);
        // A value that claims to run past the page.
        let mut body = leaf_body(&entries(5));
        let at = Cells::new(&body, ID).unwrap().cell(1).unwrap();
        body[at + 3..at + 7].copy_from_slice(&u32::MAX.to_le_bytes());
        let before = body.clone();
        assert!(matches!(
            remove_leaf_cell(&mut body, 1, ID),
            Err(Error::Corruption(_))
        ));
        assert_eq!(body, before);
    }

    fn refused<T: std::fmt::Debug>(result: Result<T>, what: &str) {
        match result {
            Err(Error::Corruption(said)) => assert!(said.contains(what), "{said}"),
            other => panic!("{what}: {other:?}"),
        }
    }

    /// Such cells can add up to more than a page has: encoding the node again
    /// was a panic (M7 design, step 8).
    #[test]
    fn cells_that_overlap_are_refused() {
        // Whole cells in order, but the second one lies in the first one's value.
        let mut body = leaf_body(&[(vec![1], Value::Inline(vec![0; 200]))]);
        let at = Cells::new(&body, ID).unwrap().cell(0).unwrap();
        put_leaf_cell(&mut body, at + 50, &[2], ValueRef::Inline(&[0; 100]));
        write_u16(&mut body, NODE_HEADER + SLOT, at + 50);
        write_u16(&mut body, 0, 2);
        let cells = Cells::new(&body, ID).unwrap();
        assert_eq!(cells.leaf_key(1).unwrap(), [2]);
        refused(Node::decode(PageType::BTreeLeaf, &body, ID), "overlap");
        refused(cells.check(PageType::BTreeLeaf), "overlap");

        let node = Node::Internal {
            entries: vec![(vec![1; 200], 7)],
            rightmost: 8,
        };
        node.encode(&mut body);
        let at = Cells::new(&body, ID).unwrap().cell(0).unwrap();
        put_internal_cell(&mut body, at + 50, &[2], 9);
        write_u16(&mut body, NODE_HEADER + SLOT, at + 50);
        write_u16(&mut body, 0, 2);
        refused(Node::decode(PageType::BTreeInternal, &body, ID), "overlap");
        // Side by side, without a byte between them, they are in order.
        let end = at + 50 + INTERNAL_CELL_FIXED + 1;
        put_internal_cell(&mut body, end, &[3], 9);
        write_u16(&mut body, NODE_HEADER, at + 50);
        write_u16(&mut body, NODE_HEADER + SLOT, end);
        assert!(Node::decode(PageType::BTreeInternal, &body, ID).is_ok());
        // Keys that do not increase are refused, too, and pages of other kinds.
        write_u16(&mut body, NODE_HEADER, end);
        write_u16(&mut body, NODE_HEADER + SLOT, at + 50);
        refused(Node::decode(PageType::BTreeInternal, &body, ID), UNSORTED);
        refused(Node::decode(PageType::Overflow, &body, ID), "Overflow");
    }

    #[test]
    fn a_cell_outside_the_cell_area_is_refused() {
        // An insert relies on the header for where there is room.
        let body = leaf_body(&entries(3));
        let decode = |start: usize| {
            let mut body = body.clone();
            write_u16(&mut body, 2, start);
            Node::decode(PageType::BTreeLeaf, &body, ID).map(|_| ())
        };
        let (slots_end, first) = (NODE_HEADER + 3 * SLOT, read_u16(&body, 2));
        for start in [slots_end, first - 1, first] {
            decode(start).unwrap(); // free space that is not used, at worst
        }
        for start in [slots_end - 1, first + 1, BODY - 1, BODY, BODY + 1, 65_535] {
            refused(decode(start), "cell");
        }
        // Without cells, all of it is free, whatever the header says.
        let mut empty = leaf_body(&[]);
        write_u16(&mut empty, 2, 1);
        assert!(insert_leaf_cell(&mut empty, 0, &[1], ValueRef::Inline(&[2]), ID).unwrap());
        assert_eq!(decoded(&empty), [(vec![1], Value::Inline(vec![2]))]);
    }

    #[test]
    fn the_header_counts_inserts_in_a_row() {
        let mut body = leaf_body(&[]);
        let insert = |body: &mut Vec<u8>, key: u8| {
            let cells = Cells::new(body, ID).unwrap();
            let i = cells.search(&[key]).unwrap().unwrap_err();
            let seen = cells.run(i);
            assert!(insert_leaf_cell(body, i, &[key], ValueRef::Inline(b"v"), ID).unwrap());
            (i, seen)
        };
        assert_eq!(insert(&mut body, 100).1, None);
        for (n, key) in (101..110).enumerate() {
            assert_eq!(insert(&mut body, key).1, Some((Run::Up, n + 1)));
        }
        // Another one begins somewhere else, or goes the other way.
        assert_eq!(insert(&mut body, 50).1, None);
        for (n, key) in (40..50).rev().enumerate() {
            assert_eq!(insert(&mut body, key).1, Some((Run::Down, n + 1)));
        }
        assert_eq!(insert(&mut body, 30).1, Some((Run::Down, 11)));
        assert_eq!(insert(&mut body, 35).1, Some((Run::Up, 1)));
        assert_eq!(insert(&mut body, 33).1, Some((Run::Down, 1)));
        assert_eq!(insert(&mut body, 90).1, None);
        // Encoding forgets, unless it is said again.
        let mut packed = leaf_body(&decoded(&body));
        assert_eq!(insert(&mut packed.clone(), 91), (15, None));
        set_run(&mut packed, 14, Some((Run::Up, 4)));
        assert_eq!(insert(&mut packed.clone(), 91), (15, Some((Run::Up, 5))));
        assert_eq!(insert(&mut packed.clone(), 89), (14, Some((Run::Down, 1))));
        set_run(&mut packed, 14, None);
        assert_eq!(insert(&mut packed.clone(), 91), (15, Some((Run::Up, 1))));
        // It stops counting before the number is too large for its place.
        let most = usize::from(i16::MAX.unsigned_abs());
        for run in [Run::Up, Run::Down] {
            set_run(&mut packed, 14, Some((run, 100_000)));
            let (key, i) = if run == Run::Up { (91, 15) } else { (89, 14) };
            assert_eq!(insert(&mut packed.clone(), key), (i, Some((run, most + 1))));
        }
    }

    #[test]
    fn a_leaf_takes_the_cells_of_a_neighbour_in_place() {
        let all = entries(30);
        for front in [false, true] {
            let (own, more) = if front {
                (&all[12..], &all[..12])
            } else {
                (&all[..18], &all[18..])
            };
            let (mut body, from) = (leaf_body(own), leaf_body(more));
            let before = offsets(&body);
            assert!(add_cells(&mut body, &from, front, (ID, 8)).unwrap());
            assert_eq!(decoded(&body), all, "front: {front}");
            let mut after = offsets(&body);
            after.retain(|(key, _)| own.iter().any(|(k, _)| k == key));
            assert_eq!(after, before, "its own cells stay where they were");
            for i in 0..=all.len() {
                assert_eq!(Cells::new(&body, ID).unwrap().run(i), None);
            }
            // What has no room beside the slots changes nothing. Another 60
            // bytes would be free in a hole.
            remove_leaf_cell(&mut body, 5, ID).unwrap();
            let room = Cells::new(&body, ID).unwrap().room();
            let value = Value::Inline(vec![1; room - LEAF_CELL_FIXED - 2 - SLOT + 1]);
            let (large, full) = (leaf_body(&[(vec![99; 2], value)]), body.clone());
            assert!(!add_cells(&mut body, &large, front, (ID, 8)).unwrap());
            assert_eq!(body, full);
            let value = Value::Inline(vec![1; room - LEAF_CELL_FIXED - 2 - SLOT]);
            let fits = leaf_body(&[(vec![99; 2], value)]);
            assert!(add_cells(&mut body, &fits, false, (ID, 8)).unwrap());
            assert_eq!(Cells::new(&body, ID).unwrap().room(), 0);
        }
    }

    #[test]
    fn pointers_change_in_place() {
        let node = |keys: &[u8], children: &[PageId]| Node::Internal {
            entries: keys
                .iter()
                .map(|&k| vec![k; 3])
                .zip(children.iter().copied())
                .collect(),
            rightmost: children[children.len() - 1],
        };
        let read = |body: &[u8]| match Node::decode(PageType::BTreeInternal, body, ID).unwrap() {
            Node::Internal { entries, rightmost } => {
                let (keys, mut children): (Vec<u8>, Vec<PageId>) =
                    entries.iter().map(|(key, child)| (key[0], *child)).unzip();
                children.push(rightmost);
                (keys, children)
            }
            Node::Leaf { .. } => panic!("not a leaf"),
        };
        let mut body = vec![0; BODY];
        node(&[10, 20, 30], &[1, 2, 3, 4]).encode(&mut body);
        // Child 2 was split, then the last one.
        assert!(insert_child(&mut body, 1, &[15; 3], (2, 5), ID).unwrap());
        assert!(insert_child(&mut body, 4, &[40; 3], (4, 6), ID).unwrap());
        let (keys, children) = (vec![10, 15, 20, 30, 40], vec![1, 2, 5, 3, 4, 6]);
        assert_eq!(read(&body), (keys, children));
        // Two merged, in the middle and at the end; two moved.
        remove_child(&mut body, 1, 5, ID).unwrap();
        remove_child(&mut body, 3, 4, ID).unwrap();
        assert_eq!(read(&body), (vec![10, 20, 30], vec![1, 5, 3, 4]));
        set_child(&mut body, 0, 11, ID).unwrap();
        set_child(&mut body, 3, 14, ID).unwrap();
        assert_eq!(read(&body), (vec![10, 20, 30], vec![11, 5, 3, 14]));
        // There is no pointer after the last one, and no separator after it.
        let before = body.clone();
        refused(set_child(&mut body, 4, 9, ID), "index");
        refused(insert_child(&mut body, 4, &[50; 3], (9, 9), ID), "index");
        refused(remove_child(&mut body, 3, 9, ID), "index");
        assert_eq!(body, before);
        // Nor is anything changed without room.
        let long = vec![40; Cells::new(&body, ID).unwrap().room() - INTERNAL_CELL_FIXED - 1];
        assert!(!insert_child(&mut body, 3, &long, (9, 9), ID).unwrap());
        assert_eq!(body, before);
    }

    #[test]
    fn a_chain_that_changed_gets_its_new_length_and_first_page() {
        let mut want = entries(3);
        want[1].1 = Value::Overflow {
            len: 90_000,
            first: 77,
        };
        let mut body = leaf_body(&want);
        set_chain(&mut body, 1, (80_000, 78), ID).unwrap();
        want[1].1 = Value::Overflow {
            len: 80_000,
            first: 78,
        };
        assert_eq!(decoded(&body), want);
        // Its bytes would become a page number.
        let result = set_chain(&mut body, 0, (70_000, 79), ID);
        refused(result, "without an overflow chain");
        assert_eq!(decoded(&body), want);
    }

    #[test]
    fn a_cell_with_an_unknown_flag_is_refused() {
        for flags in [0x02, 0x80, FLAG_OVERFLOW | 0x04] {
            let mut body = leaf_body(&entries(4));
            let at = Cells::new(&body, ID).unwrap().cell(2).unwrap();
            body[at + 2] = flags;
            let why = "unknown flags";
            refused(Node::decode(PageType::BTreeLeaf, &body, ID), why);
            {
                let cells = Cells::new(&body, ID).unwrap();
                refused(cells.leaf(2), why);
                refused(cells.packed_size(PageType::BTreeLeaf), why);
                assert!(cells.leaf(1).is_ok(), "the other cells still read");
            }
            let before = body.clone();
            refused(remove_leaf_cell(&mut body, 2, ID), why);
            assert_eq!(body, before, "nothing is changed");
        }
    }
}
