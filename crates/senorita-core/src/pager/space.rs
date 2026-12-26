//! Free space: the list on the disk, and the map a compaction uses instead
//! (M5 design, section 6).
//!
//! Free pages normally form a linked list through the file, and nothing is
//! kept in memory. A compaction needs to know which pages are in use, and
//! wants the lowest free page rather than the last one freed:
//!
//! 1. [`Mode::Learning`]: the list is still in charge. The engine walks all
//!    trees and marks their pages. Allocating and freeing change the marks
//!    too, so they are right at the end of the walk, whatever was committed
//!    meanwhile.
//! 2. [`Mode::Mapped`]: the list is gone, and every page without a mark is free.
//!
//! A [`Census`] learns the same way which pages are in use, to compare that
//! with the list. It keeps a map of its own, so it does not matter whether a
//! compaction runs, begins or ends meanwhile.

use super::page::PageId;

/// A set of pages, one bit each.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PageMap {
    words: Vec<u64>,
    len: u64,
    /// Every word before this one is full.
    full: usize,
}

fn split(id: PageId) -> (usize, u64) {
    let word = usize::try_from(id / 64).expect("the map of a file fits in memory");
    (word, 1 << (id % 64))
}

impl PageMap {
    #[must_use]
    pub fn contains(&self, id: PageId) -> bool {
        let (word, bit) = split(id);
        self.words.get(word).is_some_and(|w| w & bit != 0)
    }

    /// Returns whether the page is new to the set.
    pub fn insert(&mut self, id: PageId) -> bool {
        let (word, bit) = split(id);
        if word >= self.words.len() {
            self.words.resize(word + 1, 0);
        }
        let new = self.words[word] & bit == 0;
        self.words[word] |= bit;
        self.len += u64::from(new);
        new
    }

    /// Returns whether the page was in the set.
    pub fn remove(&mut self, id: PageId) -> bool {
        if !self.contains(id) {
            return false;
        }
        let (word, bit) = split(id);
        self.words[word] &= !bit;
        self.len -= 1;
        self.full = self.full.min(word);
        true
    }

    /// Pages in the set.
    #[must_use]
    pub fn len(&self) -> u64 {
        self.len
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// The lowest page that is not in the set, if it is below `limit`.
    pub fn lowest_free(&mut self, limit: PageId) -> Option<PageId> {
        while self.words.get(self.full) == Some(&u64::MAX) {
            self.full += 1;
        }
        let word = self.words.get(self.full).copied().unwrap_or(0);
        let id = self.full as u64 * 64 + u64::from(word.trailing_ones());
        (id < limit).then_some(id)
    }

    /// The highest page in the set.
    #[must_use]
    pub fn highest(&self) -> Option<PageId> {
        let word = self.words.iter().rposition(|&w| w != 0)?;
        Some(word as u64 * 64 + 63 - u64::from(self.words[word].leading_zeros()))
    }

    /// The pages below `limit` that are not in the set, in order.
    pub fn free_below(&self, limit: PageId) -> impl Iterator<Item = PageId> + '_ {
        (self.full as u64 * 64..limit).filter(|&id| !self.contains(id))
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum Mode {
    #[default]
    Listed,
    Learning,
    Mapped,
}

/// The pages in use.
#[derive(Debug, Default)]
pub(super) struct Used {
    pub(super) map: PageMap,
    /// What the open batch changed in the map (the page, and whether it was in
    /// use before), to undo if the batch is rolled back.
    journal: Vec<(PageId, bool)>,
}

impl Used {
    /// A page was allocated (`used`) or freed.
    fn note(&mut self, id: PageId, used: bool) {
        let changed = if used {
            self.map.insert(id)
        } else {
            self.map.remove(id)
        };
        if changed {
            self.journal.push((id, !used));
        }
    }

    /// The open batch ended.
    fn end_batch(&mut self, committed: bool) {
        for (id, used) in std::mem::take(&mut self.journal).into_iter().rev() {
            if committed {
                break;
            }
            if used {
                self.map.insert(id);
            } else {
                self.map.remove(id);
            }
        }
    }
}

/// What a census knows so far.
#[derive(Debug, Default)]
pub(super) struct Count {
    /// Found in a tree, or allocated since the census began.
    pub(super) used: Used,
    /// Found in a tree, and neither freed nor allocated since.
    pub(super) found: PageMap,
    /// The page of the free list to look at next, and how many the list has
    /// from there on. `None`: begin at its head.
    ///
    /// The list only changes at its head. So what lies behind this page stays
    /// as it is until this page is allocated.
    pub(super) next_free: Option<(PageId, u64)>,
}

/// The pager's knowledge of free space.
#[derive(Debug, Default)]
pub(super) struct Space {
    pub(super) mode: Mode,
    pub(super) used: Used,
    pub(super) census: Option<Count>,
}

impl Space {
    /// Start over: an empty map, used as `mode` says.
    pub(super) fn reset(&mut self, mode: Mode) {
        self.mode = mode;
        self.used = Used::default();
    }

    /// A page was allocated (`used`) or freed.
    pub(super) fn note(&mut self, id: PageId, used: bool) {
        if self.mode != Mode::Listed {
            self.used.note(id, used);
        }
        if let Some(census) = &mut self.census {
            census.used.note(id, used);
            census.found.remove(id);
            census.next_free.take_if(|(next, _)| *next == id);
        }
    }

    /// There is no free list any more, or a new one.
    pub(super) fn relisted(&mut self) {
        if let Some(census) = &mut self.census {
            census.next_free = None;
        }
    }

    /// The open batch ended.
    pub(super) fn end_batch(&mut self, committed: bool) {
        self.used.end_batch(committed);
        if let Some(census) = &mut self.census {
            census.used.end_batch(committed);
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn a_map_is_a_set_of_pages() {
        let mut map = PageMap::default();
        let mut model = BTreeSet::new();
        let mut x = 7u64;
        for step in 0..20_000 {
            x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let id = (x >> 33) % 500;
            if x >> 62 < 2 {
                assert_eq!(map.insert(id), model.insert(id));
            } else {
                assert_eq!(map.remove(id), model.remove(&id));
            }
            if step % 50 == 0 {
                assert_eq!(map.len(), model.len() as u64);
                assert_eq!(map.highest(), model.last().copied());
                assert_eq!(map.contains(id), model.contains(&id));
                let free: Vec<u64> = (0..600).filter(|id| !model.contains(id)).collect();
                assert_eq!(map.lowest_free(600), free.first().copied());
                assert_eq!(map.free_below(600).collect::<Vec<_>>(), free);
                assert_eq!(map.lowest_free(free[0]), None);
            }
        }
    }

    #[test]
    fn rolling_back_restores_the_map() {
        let mut space = Space::default();
        space.note(5, true);
        assert!(
            space.used.map.is_empty(),
            "nothing is kept while the list is used"
        );
        space.reset(Mode::Learning);
        space.note(5, true);
        space.end_batch(true);
        space.note(6, true);
        space.note(5, false);
        space.note(5, true);
        space.note(6, false);
        space.note(7, true);
        space.end_batch(false);
        let used: Vec<_> = (0..10).filter(|&id| space.used.map.contains(id)).collect();
        assert_eq!(used, [5]);
    }
}
