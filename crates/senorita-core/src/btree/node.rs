//! B+tree node layout inside a page body (slotted page).
//!
//! ```text
//! body offset  size  field
//!           0     2  cell count
//!           2     2  start of the cell area (cells are packed at the end)
//!           4     4  reserved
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
//! ([`insert_leaf_cell`]) puts its cell in front of the others, and a delete
//! ([`remove_leaf_cell`]) leaves a hole of zeros, until the next encode packs
//! the cells again. Cells are found only through their slots, so they may be
//! in any order, and free space may come in more than one piece.

use crate::error::{Error, Result};
use crate::pager::page::{read_u64, write_u64};
use crate::pager::{PageId, PageType};

pub(crate) const NODE_HEADER: usize = 24;
pub(crate) const SLOT: usize = 2;
pub(crate) const LEAF_CELL_FIXED: usize = 2 + 1 + 4;
pub(crate) const INTERNAL_CELL_FIXED: usize = 2 + 8;
const FLAG_OVERFLOW: u8 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Value {
    Inline(Vec<u8>),
    Overflow { len: u32, first: PageId },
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

pub(crate) fn leaf_cell_size(key: &[u8], value: &Value) -> usize {
    let value_bytes = match value {
        Value::Inline(data) => data.len(),
        Value::Overflow { .. } => 8,
    };
    LEAF_CELL_FIXED + key.len() + value_bytes + SLOT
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
                    .map(|(k, v)| leaf_cell_size(k, v))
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
                    end -= leaf_cell_size(key, value) - SLOT;
                    put_leaf_cell(body, end, key, value);
                    write_u16(body, NODE_HEADER + i * SLOT, end);
                }
                write_u64(body, 8, *next);
                write_u64(body, 16, *prev);
            }
            Self::Internal { entries, rightmost } => {
                for (i, (key, child)) in entries.iter().enumerate() {
                    end -= internal_cell_size(key) - SLOT;
                    write_u16(body, end, key.len());
                    write_u64(body, end + 2, *child);
                    body[end + INTERNAL_CELL_FIXED..][..key.len()].copy_from_slice(key);
                    write_u16(body, NODE_HEADER + i * SLOT, end);
                }
                write_u64(body, 8, *rightmost);
            }
        }
        write_u16(body, 0, self.len());
        write_u16(body, 2, end);
    }

    /// Decode and sanity-check a node. Every offset is bounds-checked, so a
    /// damaged page yields `Corruption`, never a panic.
    pub(crate) fn decode(kind: PageType, body: &[u8], id: PageId) -> Result<Self> {
        let cells = Cells::new(body, id)?;
        let node = match kind {
            PageType::BTreeLeaf => Self::Leaf {
                entries: (0..cells.len())
                    .map(|i| cells.leaf_entry(i))
                    .collect::<Result<_>>()?,
                next: cells.link(),
                prev: read_u64(body, 16),
            },
            PageType::BTreeInternal => Self::Internal {
                entries: (0..cells.len())
                    .map(|i| cells.internal(i).map(|(key, child)| (key.to_vec(), child)))
                    .collect::<Result<_>>()?,
                rightmost: cells.link(),
            },
            other => {
                return Err(corrupt(
                    id,
                    &format!("expected a B+tree page, found {other:?}"),
                ));
            }
        };
        let sorted = match &node {
            Self::Leaf { entries, .. } => entries.windows(2).all(|w| w[0].0 < w[1].0),
            Self::Internal { entries, .. } => entries.windows(2).all(|w| w[0].0 < w[1].0),
        };
        if !sorted {
            return Err(corrupt(id, "keys are not in strictly increasing order"));
        }
        Ok(node)
    }
}

/// A node's cells, read in place: a lookup binary-searches the slot array
/// and copies only the cell it needs, instead of decoding the whole node.
/// Every offset is bounds-checked, like [`Node::decode`].
pub(crate) struct Cells<'a> {
    body: &'a [u8],
    count: usize,
    id: PageId,
}

impl<'a> Cells<'a> {
    pub(crate) fn new(body: &'a [u8], id: PageId) -> Result<Self> {
        let count = read_u16(body, 0);
        let cells_start = read_u16(body, 2);
        if NODE_HEADER + count * SLOT > cells_start.min(body.len()) && count > 0 {
            return Err(corrupt(id, "slot array overlaps the cells"));
        }
        Ok(Self { body, count, id })
    }

    pub(crate) fn len(&self) -> usize {
        self.count
    }

    /// Leaf: the next leaf's id. Internal node: the rightmost child.
    pub(crate) fn link(&self) -> PageId {
        read_u64(self.body, 8)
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
        let at = read_u16(self.body, NODE_HEADER + i * SLOT);
        if at < NODE_HEADER + self.count * SLOT || at >= self.body.len() {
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

    /// Leaf cell `i`, copied out.
    pub(crate) fn leaf_entry(&self, i: usize) -> Result<LeafEntry> {
        let at = self.cell(i)?;
        let head = self.slice(at, LEAF_CELL_FIXED)?;
        let key_len = read_u16(head, 0);
        let overflow = self.overflow(head[2])?;
        let value_len = u32::from_le_bytes([head[3], head[4], head[5], head[6]]);
        let key = self.slice(at + LEAF_CELL_FIXED, key_len)?.to_vec();
        let value_at = at + LEAF_CELL_FIXED + key_len;
        let value = if !overflow {
            Value::Inline(self.slice(value_at, value_len as usize)?.to_vec())
        } else {
            Value::Overflow {
                len: value_len,
                first: read_u64(self.slice(value_at, 8)?, 0),
            }
        };
        Ok((key, value))
    }

    /// Key and child of internal cell `i`.
    pub(crate) fn internal(&self, i: usize) -> Result<(&'a [u8], PageId)> {
        let at = self.cell(i)?;
        let head = self.slice(at, INTERNAL_CELL_FIXED)?;
        let key = self.slice(at + INTERNAL_CELL_FIXED, read_u16(head, 0))?;
        Ok((key, read_u64(head, 2)))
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
        let child = if lo < self.count {
            self.internal(lo)?.1
        } else {
            self.link()
        };
        Ok((lo, child))
    }

    /// Leaf: `Ok(i)` if cell `i` holds `key`, else `Err(i)`, the position
    /// where it would go.
    pub(crate) fn search(&self, key: &[u8]) -> Result<std::result::Result<usize, usize>> {
        let (mut lo, mut hi) = (0, self.count);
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

    /// Leaf cell `i`: where it starts, how many bytes it has (without its
    /// slot), and the first page of its value's overflow chain, if any.
    fn leaf_cell(&self, i: usize) -> Result<(usize, usize, Option<PageId>)> {
        let at = self.cell(i)?;
        let head = self.slice(at, LEAF_CELL_FIXED)?;
        let key_len = read_u16(head, 0);
        let overflow = self.overflow(head[2])?;
        let value_len = if overflow {
            8
        } else {
            u32::from_le_bytes([head[3], head[4], head[5], head[6]]) as usize
        };
        let len = LEAF_CELL_FIXED + key_len + value_len;
        let cell = self.slice(at, len)?;
        let first = overflow.then(|| read_u64(cell, LEAF_CELL_FIXED + key_len));
        Ok((at, len, first))
    }

    /// Bytes the node needs in a page body, as [`Node::size`] counts them
    /// once it is decoded; read from the cells' headers alone.
    pub(crate) fn packed_size(&self, kind: PageType) -> Result<usize> {
        let mut total = NODE_HEADER;
        for i in 0..self.count {
            total += SLOT
                + match kind {
                    PageType::BTreeLeaf => self.leaf_cell(i)?.1,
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
fn put_leaf_cell(body: &mut [u8], at: usize, key: &[u8], value: &Value) {
    write_u16(body, at, key.len());
    let key_at = at + LEAF_CELL_FIXED;
    body[key_at..key_at + key.len()].copy_from_slice(key);
    let value_at = key_at + key.len();
    match value {
        Value::Inline(data) => {
            body[at + 2] = 0;
            let len = u32::try_from(data.len()).expect("inline value fits");
            body[at + 3..at + 7].copy_from_slice(&len.to_le_bytes());
            body[value_at..value_at + data.len()].copy_from_slice(data);
        }
        Value::Overflow { len, first } => {
            body[at + 2] = FLAG_OVERFLOW;
            body[at + 3..at + 7].copy_from_slice(&len.to_le_bytes());
            write_u64(body, value_at, *first);
        }
    }
}

/// Insert a leaf cell at slot `i` in place, if the free space between the
/// slot array and the cells holds it and its slot: the cell goes in front of
/// the others, its slot into the slot array, and no other cell moves. The
/// caller has found `i` with [`Cells::search`]. Returns `false`, and changes
/// nothing, if there is not room enough there: the free space in holes left
/// by deletes counts only once the node is encoded again.
pub(crate) fn insert_leaf_cell(
    body: &mut [u8],
    i: usize,
    key: &[u8],
    value: &Value,
    id: PageId,
) -> Result<bool> {
    let count = Cells::new(body, id)?.len();
    if i > count {
        return Err(corrupt(id, "cell index past the cell count"));
    }
    let start = read_u16(body, 2).min(body.len());
    let slots_end = NODE_HEADER + (count + 1) * SLOT;
    let len = leaf_cell_size(key, value) - SLOT;
    if start < slots_end + len {
        return Ok(false);
    }
    let at = start - len;
    put_leaf_cell(body, at, key, value);
    let slot = NODE_HEADER + i * SLOT;
    body.copy_within(slot..slots_end - SLOT, slot + SLOT);
    write_u16(body, slot, at);
    write_u16(body, 0, count + 1);
    write_u16(body, 2, at);
    Ok(true)
}

/// Write `value` over the value of leaf cell `i`, if both are inline and of
/// the same length. Returns `false`, and changes nothing, otherwise.
pub(crate) fn replace_leaf_value(
    body: &mut [u8],
    i: usize,
    value: &Value,
    id: PageId,
) -> Result<bool> {
    let Value::Inline(data) = value else {
        return Ok(false);
    };
    let (at, len, first) = Cells::new(body, id)?.leaf_cell(i)?;
    let value_at = at + LEAF_CELL_FIXED + read_u16(body, at);
    if first.is_some() || at + len - value_at != data.len() {
        return Ok(false);
    }
    body[value_at..at + len].copy_from_slice(data);
    Ok(true)
}

/// Remove leaf cell `i` in place: its slot leaves the slot array, and its
/// bytes become zeros, a hole that the next [`Node::encode`] packs away.
/// Nothing else of the node is read or moved. Returns the first page of the
/// value's overflow chain, if it had one: the caller frees the chain.
pub(crate) fn remove_leaf_cell(body: &mut [u8], i: usize, id: PageId) -> Result<Option<PageId>> {
    let (count, at, len, first) = {
        let cells = Cells::new(body, id)?;
        let (at, len, first) = cells.leaf_cell(i)?;
        (cells.len(), at, len, first)
    };
    let slot = NODE_HEADER + i * SLOT;
    let slots_end = NODE_HEADER + count * SLOT;
    body.copy_within(slot + SLOT..slots_end, slot);
    body[slots_end - SLOT..slots_end].fill(0);
    body[at..at + len].fill(0);
    let count = count - 1;
    write_u16(body, 0, count);
    // The cell area begins later if this cell was its first: a hole there
    // is free space next to the slot array.
    let start = read_u16(body, 2);
    if count == 0 {
        write_u16(body, 2, body.len());
    } else if at == start {
        write_u16(body, 2, at + len);
    }
    Ok(first)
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
            let (at, len, first) = Cells::new(&body, ID).unwrap().leaf_cell(i).unwrap();
            let mut stay = offsets(&body);
            stay.remove(i);
            assert_eq!(remove_leaf_cell(&mut body, i, ID).unwrap(), first);
            assert_eq!(first, None);
            want.remove(i);
            assert!(body[at..at + len].iter().all(|&b| b == 0), "cell {i}");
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
        let cells: usize = want.iter().map(|(k, v)| leaf_cell_size(k, v) - SLOT).sum();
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
        assert!(insert_leaf_cell(&mut body, i, &key, &value, ID).unwrap());
        want.insert(i, (key.clone(), value.clone()));
        assert_eq!(decoded(&body), want);
        let len = leaf_cell_size(&key, &value) - SLOT;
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
        let (key, value) = (vec![200; 3], Value::Inline(vec![1; 400]));
        let i = Cells::new(&body, ID)
            .unwrap()
            .search(&key)
            .unwrap()
            .unwrap_err();
        assert!(!insert_leaf_cell(&mut body, i, &key, &value, ID).unwrap());
        assert_eq!(body, before);
        assert_eq!(decoded(&body), want);
    }

    #[test]
    fn a_value_of_the_same_size_is_replaced_in_place() {
        let mut want = entries(5);
        let mut body = leaf_body(&want);
        let before = offsets(&body);
        let same = Value::Inline(vec![9; 42]); // entry 2 has 42 bytes
        assert!(replace_leaf_value(&mut body, 2, &same, ID).unwrap());
        want[2].1 = same;
        assert_eq!(decoded(&body), want);
        assert_eq!(offsets(&body), before);
        let snapshot = body.clone();
        let longer = Value::Inline(vec![9; 43]);
        assert!(!replace_leaf_value(&mut body, 2, &longer, ID).unwrap());
        let chain = Value::Overflow { len: 42, first: 3 };
        assert!(!replace_leaf_value(&mut body, 2, &chain, ID).unwrap());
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

    #[test]
    fn a_cell_with_an_unknown_flag_is_refused() {
        for flags in [0x02, 0x80, FLAG_OVERFLOW | 0x04] {
            let mut body = leaf_body(&entries(4));
            let at = Cells::new(&body, ID).unwrap().cell(2).unwrap();
            body[at + 2] = flags;
            let refused = |result: Result<()>| matches!(result, Err(Error::Corruption(_)));
            assert!(refused(
                Node::decode(PageType::BTreeLeaf, &body, ID).map(|_| ())
            ));
            {
                let cells = Cells::new(&body, ID).unwrap();
                assert!(refused(cells.leaf_entry(2).map(|_| ())));
                assert!(refused(cells.leaf_cell(2).map(|_| ())));
                assert!(refused(cells.packed_size(PageType::BTreeLeaf).map(|_| ())));
                assert!(cells.leaf_entry(1).is_ok(), "the other cells still read");
            }
            let before = body.clone();
            assert!(refused(remove_leaf_cell(&mut body, 2, ID).map(|_| ())));
            assert_eq!(body, before, "nothing is changed");
        }
    }
}
