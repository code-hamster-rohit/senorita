//! On-disk page layout (format version 1).
//!
//! ```text
//! offset  size  field
//!      0     4  CRC32C of bytes 4..page_size
//!      4     1  page type
//!      5     3  reserved (zero)
//!      8     8  page id      (covered by the checksum: catches misdirected writes)
//!     16     8  page LSN     (last WAL record that changed the page)
//!     24     8  reserved (zero; room for encryption key id / nonce)
//!     32     .  body
//! ```
//! All integers are little-endian.

use crate::checksum::crc32c;
use crate::error::{Error, Result};

pub type PageId = u64;
/// Log sequence number: a position in the write-ahead log.
pub type Lsn = u64;

pub const HEADER_SIZE: usize = 32;
pub const MIN_PAGE_SIZE: usize = 4096;
pub const MAX_PAGE_SIZE: usize = 65536;
pub const DEFAULT_PAGE_SIZE: usize = 16384;

#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageType {
    Meta = 1,
    Free = 2,
    BTreeLeaf = 3,
    BTreeInternal = 4,
    Overflow = 5,
    /// General-purpose page for callers and tests.
    Raw = 6,
}

impl PageType {
    #[must_use]
    pub fn from_u8(value: u8) -> Option<Self> {
        Some(match value {
            1 => Self::Meta,
            2 => Self::Free,
            3 => Self::BTreeLeaf,
            4 => Self::BTreeInternal,
            5 => Self::Overflow,
            6 => Self::Raw,
            _ => return None,
        })
    }
}

pub fn validate_page_size(size: usize) -> Result<()> {
    if size.is_power_of_two() && (MIN_PAGE_SIZE..=MAX_PAGE_SIZE).contains(&size) {
        Ok(())
    } else {
        Err(Error::InvalidArgument(format!(
            "page size {size} must be a power of two between {MIN_PAGE_SIZE} and {MAX_PAGE_SIZE}"
        )))
    }
}

pub(crate) fn read_u64(buf: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(buf[at..at + 8].try_into().expect("8 bytes"))
}

pub(crate) fn write_u64(buf: &mut [u8], at: usize, value: u64) {
    buf[at..at + 8].copy_from_slice(&value.to_le_bytes());
}

pub(crate) fn read_u32(buf: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(buf[at..at + 4].try_into().expect("4 bytes"))
}

pub(crate) fn write_u32(buf: &mut [u8], at: usize, value: u32) {
    buf[at..at + 4].copy_from_slice(&value.to_le_bytes());
}

pub(crate) fn page_type(buf: &[u8]) -> Option<PageType> {
    PageType::from_u8(buf[4])
}

pub(crate) fn set_page_type(buf: &mut [u8], kind: PageType) {
    buf[4] = kind as u8;
}

pub(crate) fn lsn(buf: &[u8]) -> Lsn {
    read_u64(buf, 16)
}

pub(crate) fn set_lsn(buf: &mut [u8], lsn: Lsn) {
    write_u64(buf, 16, lsn);
}

/// Stamp the page id and checksum just before the page goes to disk.
pub(crate) fn seal(buf: &mut [u8], id: PageId) {
    write_u64(buf, 8, id);
    let crc = crc32c(&buf[4..]);
    write_u32(buf, 0, crc);
}

/// Check a page read from disk at the position of page `id`.
pub(crate) fn verify(buf: &[u8], id: PageId) -> Result<()> {
    let stored = read_u32(buf, 0);
    if stored != crc32c(&buf[4..]) {
        let detail = if buf.iter().all(|&b| b == 0) {
            "it is all zeros (never written, or lost)"
        } else {
            "checksum mismatch (torn write or bit rot)"
        };
        return Err(Error::Corruption(format!("page {id}: {detail}")));
    }
    let found = read_u64(buf, 8);
    if found != id {
        return Err(Error::Corruption(format!(
            "page {id} holds the contents of page {found} (misdirected write)"
        )));
    }
    if page_type(buf).is_none() {
        return Err(Error::Corruption(format!(
            "page {id} has unknown page type {}",
            buf[4]
        )));
    }
    Ok(())
}
