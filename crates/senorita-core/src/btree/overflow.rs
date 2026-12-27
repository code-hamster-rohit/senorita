//! Overflow chains: values too large to sit in a leaf.
//!
//! Each overflow page body is `u64 next page (0 = end) | u32 length | data`.

use crate::error::{Error, Result};
use crate::pager::page::{read_u32, read_u64, write_u32, write_u64};
use crate::pager::{PageId, PageType, Pager};

pub(crate) const OVERFLOW_HEADER: usize = 12;

/// Write `data` to a new chain of pages that belong to `owner`; return the
/// first page id.
pub(crate) fn write_chain(pager: &Pager, owner: u64, data: &[u8]) -> Result<PageId> {
    let capacity = pager.body_size() - OVERFLOW_HEADER;
    let mut next: PageId = 0;
    // Write back to front, so each page already knows its successor.
    for chunk in data.chunks(capacity).rev() {
        let mut page = pager.allocate(PageType::Overflow)?;
        page.set_owner(owner);
        let body = page.body_mut();
        write_u64(body, 0, next);
        write_u32(
            body,
            8,
            u32::try_from(chunk.len()).expect("chunk fits in a page"),
        );
        body[OVERFLOW_HEADER..OVERFLOW_HEADER + chunk.len()].copy_from_slice(chunk);
        next = page.id();
    }
    Ok(next)
}

fn corrupt(id: PageId, what: &str) -> Error {
    Error::Corruption(format!("overflow page {id}: {what}"))
}

/// Visit the pages of a chain, or only the first `most`: `(page id, data)`.
/// Returns how many they were, and which one comes next: 0 at the end.
fn walk(
    pager: &Pager,
    first: PageId,
    most: usize,
    mut visit: impl FnMut(PageId, &[u8]) -> Result<()>,
) -> Result<(usize, PageId)> {
    let mut id = first;
    let mut pages = 0usize;
    let limit = pager.page_count();
    while id != 0 && pages < most {
        pages += 1;
        if pages as u64 > limit {
            return Err(corrupt(first, "the chain loops"));
        }
        let page = pager.read(id)?;
        if page.page_type() != PageType::Overflow {
            return Err(corrupt(id, "not an overflow page"));
        }
        let body = page.body();
        let len = read_u32(body, 8) as usize;
        if OVERFLOW_HEADER + len > body.len() {
            return Err(corrupt(id, "length runs past the page"));
        }
        visit(id, &body[OVERFLOW_HEADER..OVERFLOW_HEADER + len])?;
        id = read_u64(body, 0);
    }
    Ok((pages, id))
}

/// Read a value; `len` is the length recorded in the leaf. If a `mark` is
/// given, the value must begin with that byte, and comes without it.
pub(crate) fn read_chain(
    pager: &Pager,
    first: PageId,
    len: u32,
    mut mark: Option<u8>,
) -> Result<Vec<u8>> {
    let len = len as usize;
    // The leaf may be damaged, and an allocation that fails ends the whole
    // process: ask for no more than the file can hold, and be told if there
    // is not that much (M7 design, step 6).
    let most = pager
        .page_count()
        .saturating_mul((pager.body_size() - OVERFLOW_HEADER) as u64);
    let mut data = Vec::new();
    if len as u64 > most || data.try_reserve_exact(len).is_err() {
        return Err(corrupt(
            first,
            &format!("the leaf says that its chain holds {len} bytes"),
        ));
    }
    let mut held = 0;
    walk(pager, first, usize::MAX, |_, mut chunk| {
        if chunk.len() > len - held {
            return Err(corrupt(
                first,
                &format!("the chain holds more than the {len} bytes that the leaf says"),
            ));
        }
        held += chunk.len();
        if let (Some(wanted), Some((&found, rest))) = (mark, chunk.split_first()) {
            if found != wanted {
                return Err(corrupt(first, &format!("a value that begins with {found}")));
            }
            (mark, chunk) = (None, rest);
        }
        data.extend_from_slice(chunk);
        Ok(())
    })?;
    check_length(first, held, len)?;
    if mark.is_some() {
        return Err(corrupt(first, "an empty value"));
    }
    Ok(data)
}

fn check_length(first: PageId, held: usize, len: usize) -> Result<()> {
    if held == len {
        return Ok(());
    }
    Err(corrupt(
        first,
        &format!("the chain holds {held} bytes, the leaf says {len}"),
    ))
}

/// Check a whole chain: it must hold the `len` bytes that its leaf says.
/// Hands every page of it to `visit`, and returns how many there are.
pub(crate) fn check_chain(
    pager: &Pager,
    first: PageId,
    len: u32,
    visit: &mut dyn FnMut(PageId) -> Result<()>,
) -> Result<usize> {
    let mut held = 0;
    let (pages, _) = walk(pager, first, usize::MAX, |id, chunk| {
        held += chunk.len();
        visit(id)
    })?;
    check_length(first, held, len as usize)?;
    Ok(pages)
}

/// Return every page of a chain to the free list.
pub(crate) fn free_chain(pager: &Pager, first: PageId) -> Result<()> {
    let mut ids = Vec::new();
    walk(pager, first, usize::MAX, |id, _| {
        ids.push(id);
        Ok(())
    })?;
    for id in ids {
        pager.free(id)?;
    }
    Ok(())
}

/// Pages in the chain of a value of `len` bytes.
pub(crate) fn pages_for(pager: &Pager, len: u32) -> usize {
    (len as usize).div_ceil(pager.body_size() - OVERFLOW_HEADER)
}

/// Return the first `most` pages of a chain, which has more by its length, to
/// the free list, and let what is left begin with the byte `mark`. Takes and
/// returns the length of the value, and the first page. `None`: the chain ends
/// before that, so its leaf is wrong, and nothing changed.
pub(crate) fn free_front(
    pager: &Pager,
    (len, first): (u32, PageId),
    most: usize,
    mark: u8,
) -> Result<Option<(u32, PageId)>> {
    let (mut ids, mut gone) = (Vec::new(), 0);
    let (_, rest) = walk(pager, first, most, |id, data| {
        ids.push(id);
        gone += data.len();
        Ok(())
    })?;
    if rest == 0 {
        return Ok(None);
    }
    {
        let mut page = pager.write(rest)?;
        if page.page_type() != PageType::Overflow {
            return Err(corrupt(rest, "not an overflow page"));
        }
        page.body_mut()[OVERFLOW_HEADER] = mark;
    }
    for id in ids {
        pager.free(id)?;
    }
    // More pages than these hold it, so something is left.
    let gone = u32::try_from(gone).expect("less than the length");
    Ok(Some((len - gone, rest)))
}
