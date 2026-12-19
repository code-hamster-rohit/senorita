//! The bytes of a page that a commit changed (M6 design, step 7): the WAL
//! logs them (`store`), and replay applies them ([`super::Pager::patch_page`]).
//!
//! A commit logs a page whole the first time it changes after the redo point
//! of the last checkpoint, and after that only the runs of bytes that the
//! commit changed: a delta. Replay starts at a redo point, so it always finds
//! the whole page before any delta of it: that is also what repairs a page
//! torn by a crash while it was being written. A delta names its base by a
//! checksum, so replay finds out if it is about to patch any other version of
//! the page than the one the change was made to.
//!
//! ```text
//! runs: [u32 offset | u32 length | bytes]...   ascending, apart
//! ```

use crate::checksum::crc32c;

/// The page's own checksum, at its start: a page in memory does not keep it
/// up to date, so it is not part of what names a base.
const UNNAMED: usize = 4;
/// Runs fewer than this many equal bytes apart are one run: describing a run
/// costs 8 bytes.
const GAP: usize = 16;

/// The checksum that names a delta's base: all of the page but its own
/// checksum, page LSN included.
#[must_use]
pub(crate) fn base_crc(page: &[u8]) -> u32 {
    crc32c(&page[UNNAMED..])
}

/// Add to `out` the runs of `now` that differ from `before` (pages of one
/// size), the page's own checksum aside.
pub(crate) fn diff(before: &[u8], now: &[u8], out: &mut Vec<u8>) {
    debug_assert_eq!(before.len(), now.len());
    let size = now.len();
    let mut at = UNNAMED;
    while at < size {
        // The next difference, a word at a time while the words are equal.
        while at + 8 <= size && before[at..at + 8] == now[at..at + 8] {
            at += 8;
        }
        while at < size && before[at] == now[at] {
            at += 1;
        }
        if at == size {
            return;
        }
        // A run goes on until GAP equal bytes in a row, or the end.
        let start = at;
        let mut end = at + 1;
        let mut look = end;
        while look < size && look - end < GAP {
            if before[look] != now[look] {
                end = look + 1;
            }
            look += 1;
        }
        // Offsets and lengths fit: a page has at most 64 KiB.
        out.extend_from_slice(&(start as u32).to_le_bytes());
        out.extend_from_slice(&((end - start) as u32).to_le_bytes());
        out.extend_from_slice(&now[start..end]);
        at = end;
    }
}

/// Apply `runs` to `page`. `None` if they do not describe changes of a
/// page of this size.
pub(crate) fn patch(page: &mut [u8], runs: &[u8]) -> Option<()> {
    let mut at = 0;
    let mut last_end = 0;
    while at < runs.len() {
        let offset = u32::from_le_bytes(runs.get(at..at + 4)?.try_into().ok()?) as usize;
        let length = u32::from_le_bytes(runs.get(at + 4..at + 8)?.try_into().ok()?) as usize;
        let bytes = runs.get(at + 8..(at + 8).checked_add(length)?)?;
        if offset < last_end.max(UNNAMED) || length == 0 {
            return None; // out of order, overlapping, empty, or on the checksum
        }
        let end = offset.checked_add(length)?;
        page.get_mut(offset..end)?.copy_from_slice(bytes);
        last_end = end;
        at += 8 + length;
    }
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(before: &[u8], now: &[u8]) -> usize {
        let mut runs = Vec::new();
        diff(before, now, &mut runs);
        let mut patched = before.to_vec();
        patch(&mut patched, &runs).expect("well formed");
        assert_eq!(patched[UNNAMED..], now[UNNAMED..]);
        runs.len()
    }

    #[test]
    fn deltas_rebuild_the_page() {
        let before = vec![0u8; 4096];
        assert_eq!(roundtrip(&before, &before), 0, "no change, no run");
        let mut now = before.clone();
        now[100] = 1;
        assert_eq!(roundtrip(&before, &now), 9);
        now[110] = 2; // within GAP: the same run
        assert_eq!(roundtrip(&before, &now), 8 + 11);
        now[4095] = 3; // far away, at the very end
        assert_eq!(roundtrip(&before, &now), 8 + 11 + 9);
        let everything = vec![9u8; 4096];
        assert_eq!(roundtrip(&before, &everything), 8 + 4096 - UNNAMED);
    }

    #[test]
    fn random_changes_rebuild_the_page() {
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        for _ in 0..500 {
            let size = 4096;
            let before: Vec<u8> = (0..size).map(|_| next() as u8).collect();
            let mut now = before.clone();
            for _ in 0..next() % 20 {
                let at = (next() % size as u64) as usize;
                let len = ((next() % 64) as usize).min(size - at);
                for byte in &mut now[at..at + len] {
                    *byte = next() as u8;
                }
            }
            roundtrip(&before, &now);
        }
    }

    #[test]
    fn malformed_runs_are_refused() {
        let mut page = vec![0u8; 4096];
        let run = |offset: u32, length: u32, bytes: &[u8]| {
            let mut out = offset.to_le_bytes().to_vec();
            out.extend_from_slice(&length.to_le_bytes());
            out.extend_from_slice(bytes);
            out
        };
        assert!(
            patch(&mut page, &run(4090, 8, &[1; 8])).is_none(),
            "past the end"
        );
        assert!(
            patch(&mut page, &run(10, 8, &[1; 4])).is_none(),
            "cut short"
        );
        assert!(
            patch(&mut page, &run(0, 2, &[1; 2])).is_none(),
            "on the checksum"
        );
        assert!(patch(&mut page, &run(10, 0, &[])).is_none(), "empty");
        let mut both = run(100, 4, &[1; 4]);
        both.extend(run(50, 4, &[1; 4]));
        assert!(patch(&mut page, &both).is_none(), "out of order");
        assert!(patch(&mut page, &[1, 2, 3]).is_none(), "a broken header");
        assert!(patch(&mut page, &run(100, 4, &[7; 4])).is_some());
        assert_eq!(&page[100..104], &[7; 4]);
    }

    #[test]
    fn the_base_checksum_ignores_only_the_page_checksum() {
        let mut page = vec![5u8; 4096];
        let crc = base_crc(&page);
        page[0] = 0; // the page's own checksum
        assert_eq!(base_crc(&page), crc);
        page[16] = 0; // the page LSN
        assert_ne!(base_crc(&page), crc);
    }
}
