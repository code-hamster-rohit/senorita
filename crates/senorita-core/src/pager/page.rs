//! On-disk page layout (format version 3).
//!
//! ```text
//! offset  size  field
//!      0     4  CRC32C of everything after it, as stored
//!      4     1  page type
//!      5     3  reserved (zero)
//!      8     8  page id      (catches misdirected writes)
//!     16     8  page LSN     (last WAL record that changed the page)
//!     24     8  owner: the tree of a B+tree or overflow page (0: unknown)
//!     32     .  body
//!   P-48    24  nonce
//!   P-24    16  tag
//!    P-8     4  number of the data key; 0: the page is not encrypted
//!    P-4     4  reserved (zero)
//! ```
//! All integers are little-endian. With a key, bytes 4 to P-48 are encrypted.
//! The checksum stays outside: a wrong one means a damaged disk, and a right
//! one on a page that does not decrypt means that somebody changed it. In
//! memory, pages are never encrypted and their trailer is zero.

use crate::checksum::crc32c;
use crate::crypto::{KeyRing, NONCE_LEN, Place, Stamp, TAG_LEN};
use crate::error::{Error, Result};

pub type PageId = u64;
/// Log sequence number: a position in the write-ahead log.
pub type Lsn = u64;

pub const HEADER_SIZE: usize = 32;
/// After the body: how the page is encrypted.
pub const TRAILER_SIZE: usize = 48;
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

pub(crate) fn owner(buf: &[u8]) -> u64 {
    read_u64(buf, 24)
}

pub(crate) fn set_owner(buf: &mut [u8], owner: u64) {
    write_u64(buf, 24, owner);
}

pub(crate) fn set_id(buf: &mut [u8], id: PageId) {
    write_u64(buf, 8, id);
}

/// Make the page an empty free one. Every page in memory has its id from its
/// first moment on, before anything is logged or written: a commit that logs
/// only the bytes it changed names the version it changed, and replay would
/// not find that if the id came later. And it is always a page that can be
/// read back, also after a rolled-back batch.
pub(crate) fn renew(buf: &mut [u8], id: PageId) {
    buf.fill(0);
    set_page_type(buf, PageType::Free);
    set_id(buf, id);
}

/// What is encrypted: all but the checksum and the trailer.
fn content(buf: &mut [u8]) -> &mut [u8] {
    let end = buf.len() - TRAILER_SIZE;
    &mut buf[4..end]
}

/// How a page read from disk is encrypted.
pub(crate) fn stamp(buf: &[u8]) -> Stamp {
    let trailer = &buf[buf.len() - TRAILER_SIZE..];
    let (nonce, rest) = trailer.split_at(NONCE_LEN);
    Stamp {
        key: read_u32(rest, TAG_LEN),
        nonce: nonce.try_into().expect("a nonce"),
        tag: rest[..TAG_LEN].try_into().expect("a tag"),
    }
}

/// Finish a page for the disk: encrypt it, if the cluster is, and add the
/// checksum. Its id must be set.
pub(crate) fn seal(buf: &mut [u8], id: PageId, keys: &KeyRing) -> Result<()> {
    let stamp = keys.seal(Place::Page(id), content(buf))?;
    let trailer = buf.len() - TRAILER_SIZE;
    let trailer = &mut buf[trailer..];
    trailer[..NONCE_LEN].copy_from_slice(&stamp.nonce);
    trailer[NONCE_LEN..][..TAG_LEN].copy_from_slice(&stamp.tag);
    write_u32(trailer, NONCE_LEN + TAG_LEN, stamp.key);
    let crc = crc32c(&buf[4..]);
    write_u32(buf, 0, crc);
    Ok(())
}

/// Check a page read from disk at the position of page `id`, and decrypt it.
pub(crate) fn open(buf: &mut [u8], id: PageId, keys: &KeyRing) -> Result<()> {
    check_crc(buf, id)?;
    let stamp = stamp(buf);
    keys.open(Place::Page(id), &stamp, content(buf))
        .map_err(|why| Error::Corruption(format!("page {id} {why}")))?;
    let trailer = buf.len() - TRAILER_SIZE;
    buf[trailer..].fill(0);
    check_identity(buf, id)
}

pub(crate) fn check_crc(buf: &[u8], id: PageId) -> Result<()> {
    let stored = read_u32(buf, 0);
    if stored != crc32c(&buf[4..]) {
        let detail = if buf.iter().all(|&b| b == 0) {
            "it is all zeros (never written, or lost)"
        } else {
            "checksum mismatch (torn write or bit rot)"
        };
        return Err(Error::Corruption(format!("page {id}: {detail}")));
    }
    Ok(())
}

/// The page holds page `id`, and its type is one this build knows: what every
/// read from the disk checks, and recovery checks of the pages it makes.
pub(crate) fn check_identity(buf: &[u8], id: PageId) -> Result<()> {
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
