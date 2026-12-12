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
//!                  field is the u64 id of its first page)
//! internal cell:  u16 key_len | u64 child | key
//! ```
//! An internal cell `(key, child)` means: `child` holds the keys `< key`
//! (and `>=` the previous cell's key). The rightmost child holds the rest.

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
        let mut put_cell = |index: usize, cell: &[u8], body: &mut [u8]| {
            end -= cell.len();
            body[end..end + cell.len()].copy_from_slice(cell);
            write_u16(body, NODE_HEADER + index * SLOT, end);
        };
        match self {
            Self::Leaf {
                entries,
                prev,
                next,
            } => {
                for (i, (key, value)) in entries.iter().enumerate() {
                    let mut cell = Vec::with_capacity(leaf_cell_size(key, value));
                    cell.extend_from_slice(
                        &u16::try_from(key.len())
                            .expect("key length checked")
                            .to_le_bytes(),
                    );
                    match value {
                        Value::Inline(data) => {
                            cell.push(0);
                            cell.extend_from_slice(
                                &u32::try_from(data.len())
                                    .expect("inline value fits")
                                    .to_le_bytes(),
                            );
                            cell.extend_from_slice(key);
                            cell.extend_from_slice(data);
                        }
                        Value::Overflow { len, first } => {
                            cell.push(FLAG_OVERFLOW);
                            cell.extend_from_slice(&len.to_le_bytes());
                            cell.extend_from_slice(key);
                            cell.extend_from_slice(&first.to_le_bytes());
                        }
                    }
                    put_cell(i, &cell, body);
                }
                write_u64(body, 8, *next);
                write_u64(body, 16, *prev);
            }
            Self::Internal { entries, rightmost } => {
                for (i, (key, child)) in entries.iter().enumerate() {
                    let mut cell = Vec::with_capacity(internal_cell_size(key));
                    cell.extend_from_slice(
                        &u16::try_from(key.len())
                            .expect("key length checked")
                            .to_le_bytes(),
                    );
                    cell.extend_from_slice(&child.to_le_bytes());
                    cell.extend_from_slice(key);
                    put_cell(i, &cell, body);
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
        let flags = head[2];
        let value_len = u32::from_le_bytes([head[3], head[4], head[5], head[6]]);
        let key = self.slice(at + LEAF_CELL_FIXED, key_len)?.to_vec();
        let value_at = at + LEAF_CELL_FIXED + key_len;
        let value = if flags & FLAG_OVERFLOW == 0 {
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
}
