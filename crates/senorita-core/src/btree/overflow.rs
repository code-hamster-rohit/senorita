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

/// Visit every page of a chain: `(page id, body)`.
fn walk(
    pager: &Pager,
    first: PageId,
    mut visit: impl FnMut(PageId, &[u8]) -> Result<()>,
) -> Result<usize> {
    let mut id = first;
    let mut pages = 0usize;
    let limit = pager.page_count();
    while id != 0 {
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
    Ok(pages)
}

/// Read a whole value; `len` is the length recorded in the leaf.
pub(crate) fn read_chain(pager: &Pager, first: PageId, len: u32) -> Result<Vec<u8>> {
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
    walk(pager, first, |_, chunk| {
        if chunk.len() > len - data.len() {
            return Err(corrupt(
                first,
                &format!("the chain holds more than the {len} bytes that the leaf says"),
            ));
        }
        data.extend_from_slice(chunk);
        Ok(())
    })?;
    if data.len() != len {
        return Err(corrupt(
            first,
            &format!("the chain holds {} bytes, the leaf says {len}", data.len()),
        ));
    }
    Ok(data)
}

/// Number of pages in a chain (for integrity checks).
pub(crate) fn chain_pages(pager: &Pager, first: PageId) -> Result<usize> {
    walk(pager, first, |_, _| Ok(()))
}

/// Hand every page of a chain to `visit`. Returns how many there are.
pub(crate) fn visit_chain(
    pager: &Pager,
    first: PageId,
    visit: &mut dyn FnMut(PageId),
) -> Result<usize> {
    walk(pager, first, |id, _| {
        visit(id);
        Ok(())
    })
}

/// Return every page of a chain to the free list.
pub(crate) fn free_chain(pager: &Pager, first: PageId) -> Result<()> {
    let mut ids = Vec::new();
    walk(pager, first, |id, _| {
        ids.push(id);
        Ok(())
    })?;
    for id in ids {
        pager.free(id)?;
    }
    Ok(())
}
