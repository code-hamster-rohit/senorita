//! Vacuum: removing versions that no snapshot can read any more, and freeing
//! dropped trees (design doc `docs/design/m3-transactions.md`, section 4.5).
//!
//! A call works in slices (M7 design, step 1). Each slice holds the structure
//! latch once, for about [`SLICE_TIME`] of work and at most [`SLICE_PAGES`]
//! changed pages, and writes its own log record. Between two slices, the
//! threads waiting for the latch go first. However much vacuum has to do, a
//! read or a commit waits for it about a millisecond at most.

use std::ops::Bound;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use super::{Engine, Holder, PATIENCE, TreeId, dir_key, lock, parse_root, tree_number};
use crate::btree::{BTree, Deleted};
use crate::error::{Error, Result};
use crate::mvcc::{
    self, Fate, Garbage, Group, KIND_REST, SUFFIX_LEN, StoredVersion, Ts, Version, garbage_from,
};
use crate::pager::{PageId, SPACE_SLOT};
use crate::wal::Pending;

/// Versions examined before the deletions found so far are applied: a tree
/// cannot change under its own iterator, so vacuum collects a chunk, applies
/// it, then seeks on. Few in this crate's tests, so that a pass stops between
/// two versions of a key there all the time.
const CHUNK: usize = if cfg!(test) { 7 } else { 256 };

/// A slice stops at the first point where it may, once it has worked this
/// long.
pub(super) const SLICE_TIME: Duration = Duration::from_micros(500);

/// The most pages a slice changes. Its log record holds them all, and is made
/// while the slice holds the latch.
pub(super) const SLICE_PAGES: usize = 16;

/// Where an unfinished pass resumes.
#[derive(Clone, Debug)]
pub(super) struct Cursor {
    /// The tree to resume at; a pass visits trees in number order.
    tree: TreeId,
    at: Place,
}

/// How far a pass came in the live version of a tree. It can stop anywhere,
/// also between two versions of one key: a key can have more of them than a
/// slice may look at. What was committed since then changes nothing about what
/// it says: garbage stays garbage, and new versions come before the old ones.
#[derive(Clone, Debug, Default)]
struct Place {
    /// The stored key of the version looked at last; empty: none.
    last: Vec<u8>,
    /// What is known about the other versions of the same key.
    rule: Garbage,
    /// The version of that key which hides the others, and must go after them.
    hiding: Option<Vec<u8>>,
    /// Garbage that was found and is not deleted yet.
    garbage: Vec<Vec<u8>>,
    /// Every version was looked at.
    finished: bool,
}

/// What one [`Engine::vacuum`] call did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct VacuumReport {
    /// Stored versions looked at.
    pub examined: u64,
    /// Stored versions deleted.
    pub removed: u64,
    /// Dropped trees whose pages were freed.
    pub trees_freed: u64,
    /// Dropped trees that were given up because they are damaged. Their pages
    /// are lost until a compaction finds them, which was started.
    pub abandoned: u64,
    /// The pass reached the last tree: the next call starts a new one.
    pub finished: bool,
}

impl VacuumReport {
    /// Add what a slice did.
    fn add(&mut self, slice: &Self) {
        self.examined += slice.examined;
        self.removed += slice.removed;
        self.trees_freed += slice.trees_freed;
        self.abandoned += slice.abandoned;
        self.finished = slice.finished;
    }
}

impl Engine {
    /// Remove versions that no snapshot can read any more, and free the
    /// pages of dropped trees.
    ///
    /// Let `oldest` be the timestamp of the oldest registered snapshot, or the
    /// newest visible commit when none is registered. For each key, vacuum
    /// keeps every version newer than `oldest` and the newest one at or
    /// before it, and deletes the rest; a key whose kept version is a
    /// tombstone disappears entirely. A dropped tree that no snapshot can see
    /// is emptied and freed. Reads and commits at timestamps before `oldest`
    /// are refused from then on ([`crate::Error::SnapshotTooOld`]).
    ///
    /// Incremental: a call looks at about `budget` versions, then remembers
    /// where it stopped. [`VacuumReport::finished`] says when a pass over
    /// every tree is complete.
    ///
    /// The call works in slices (see the module's documentation). Each slice
    /// is one WAL transaction, appended without waiting for a sync, so vacuum
    /// never holds the latch through an `fsync`. That is safe because it
    /// removes only what no snapshot can read: a slice lost in a crash leaves
    /// invisible garbage that a later pass removes again. The log becomes
    /// durable as a prefix, so any later commit's sync covers the record, and
    /// the write-ahead rule keeps its pages out of the data file until then.
    pub fn vacuum(&self, budget: usize) -> Result<VacuumReport> {
        let budget = u64::try_from(budget.max(1)).unwrap_or(u64::MAX);
        let mut report = VacuumReport::default();
        loop {
            let (slice, record) =
                self.vacuum_slice(budget.saturating_sub(report.examined).max(1))?;
            if let Some(record) = record {
                record.write()?; // without the latch (step 1b)
            }
            report.add(&slice);
            // Not inside the slice: a checkpoint holds the latch alone only
            // to begin.
            self.checkpoint_backstop();
            if report.finished || report.examined >= budget {
                break;
            }
            self.let_waiters_in(PATIENCE);
        }
        if report.abandoned > 0 {
            self.start_compaction(); // needs the latch to be free
        }
        Ok(report)
    }

    /// One slice of [`Engine::vacuum`]: one hold of the latch, one WAL
    /// transaction. It stops where a call stopped before slices, when its
    /// budget ran out, so stopping is just as safe. Returns its log record,
    /// placed: the caller writes it once the latch is free.
    fn vacuum_slice(&self, budget: u64) -> Result<(VacuumReport, Option<Pending<'_>>)> {
        let _w = self.exclusive(Holder::Vacuum);
        let started = Instant::now();
        // `visible_ts` is read under the registry lock, like in `snapshot()`,
        // so a snapshot being registered can never fall behind `oldest`.
        let oldest = lock(&self.snapshots)
            .oldest()
            .unwrap_or_else(|| self.visible_ts());
        self.horizon.fetch_max(oldest, Ordering::AcqRel);
        let mut cursor = lock(&self.vacuum_cursor);
        let txn = self.store.begin()?;
        let mut work = Work {
            engine: self,
            oldest,
            budget,
            page_budget: SLICE_PAGES
                .min(self.options.store.pager.cache_pages / 2)
                .max(1),
            started,
            report: VacuumReport::default(),
            dir_deletes: Vec::new(),
            forgotten: Vec::new(),
        };
        let next = work.pass(cursor.clone())?;
        let directory = self.directory()?;
        for key in &work.dir_deletes {
            directory.remove(key)?;
        }
        if work.report.abandoned > 0 {
            self.store.pager().set_root(SPACE_SLOT, 1);
        }
        let record = if self.store.pager().batch_len() == 0 {
            txn.rollback(); // nothing changed: no WAL record
            None
        } else {
            Some(txn.place()?) // no sync: see above
        };
        {
            let mut cache = lock(&self.directory_cache);
            for tree in &work.forgotten {
                cache.remove(tree);
            }
        }
        let mut report = work.report;
        report.finished = next.is_none();
        *cursor = next;
        Ok((report, record))
    }
}

/// The budget and running tally of one slice.
struct Work<'e> {
    engine: &'e Engine,
    /// The oldest timestamp a snapshot may read at.
    oldest: Ts,
    budget: u64,
    /// Pages the WAL transaction may change: they stay pinned in the cache
    /// until it commits.
    page_budget: usize,
    /// When the slice took the latch.
    started: Instant,
    report: VacuumReport,
    /// Directory versions to delete once the directory walk is over.
    dir_deletes: Vec<Vec<u8>>,
    /// Trees left without any directory version.
    forgotten: Vec<TreeId>,
}

impl Work<'_> {
    /// Whether the slice should stop now. Its time runs out only once it has
    /// looked at something. Whoever asks makes sure that every slice gets a
    /// step further before it stops.
    fn exhausted(&self) -> bool {
        self.report.examined >= self.budget
            || self.pages_full()
            || (self.report.examined > 0 && self.started.elapsed() >= SLICE_TIME)
    }

    /// Whether to end a chunk early, of which `seen` entries were looked at:
    /// if their pages have to come from the disk, a chunk takes far longer
    /// than a slice may. The first entries are always for free.
    fn late(&self, seen: usize) -> bool {
        seen % 4 == 3 && self.started.elapsed() >= SLICE_TIME
    }

    /// The transaction changed as many pages as it may. Asked before every
    /// single removal: a chunk of them can change many pages, and the slice's
    /// log record, made under the latch, holds them all.
    fn pages_full(&self) -> bool {
        self.engine.store.pager().batch_len() >= self.page_budget
    }

    /// Walk the directory from `resume`, vacuuming tree after tree until the
    /// budget runs out. Returns where the next call resumes (`None`: the pass
    /// is complete).
    fn pass(&mut self, mut resume: Option<Cursor>) -> Result<Option<Cursor>> {
        let directory = self.engine.directory()?;
        let start = resume.as_ref().map(|c| mvcc::escape(&dir_key(c.tree)));
        for group in directory.groups(start.as_deref())? {
            let group = group?;
            let tree = tree_number(&group.escaped)?;
            // The tree may be gone since the last slice: then this is another.
            let at = match resume.take() {
                Some(cursor) if cursor.tree == tree => cursor.at,
                _ => Place::default(),
            };
            if self.exhausted() {
                return Ok(Some(Cursor { tree, at }));
            }
            if let Some(at) = self.tree_pass(tree, group, at)? {
                return Ok(Some(Cursor { tree, at }));
            }
        }
        Ok(None)
    }

    /// Vacuum one tree: its directory versions, its dropped versions that
    /// nobody can read any more, and its live version, which goes on from `at`.
    /// Returns where to resume if the budget ran out.
    fn tree_pass(&mut self, tree: TreeId, group: Group, at: Place) -> Result<Option<Place>> {
        let versions: Vec<Version> = group.versions.iter().map(|v| v.version).collect();
        self.report.examined += versions.len() as u64;
        let cut = garbage_from(&versions, self.oldest);
        let mut kept = group.versions;
        let mut garbage = kept.split_off(cut);
        // With nothing kept, the first garbage version is a tombstone that
        // hides every older one: deleting it before them would bring an old
        // version of the tree back. It goes last.
        let hiding = if cut == 0 && !garbage.is_empty() {
            Some(garbage.remove(0))
        } else {
            None
        };
        for stored in garbage {
            if !stored.version.tombstone {
                let root = parse_root(&stored.value, tree)?;
                match self.drain(root) {
                    Ok(true) => self.report.trees_freed += 1,
                    Ok(false) => return Ok(Some(at)),
                    // Nobody can read this tree any more, so its damage harms
                    // nobody, but it would keep vacuum from ever finishing.
                    Err(Error::Corruption(_)) => self.report.abandoned += 1,
                    Err(e) => return Err(e),
                }
            }
            // In the same transaction as the drain: a freed root page must
            // never be reachable from the directory.
            self.delete_dir_version(stored);
        }
        if let Some(stored) = hiding {
            self.delete_dir_version(stored);
            self.forgotten.push(tree);
        }
        // The tree's live version: its newest directory version, if kept and
        // not a drop.
        match kept.into_iter().next() {
            Some(newest) if !newest.version.tombstone => {
                self.vacuum_tree(parse_root(&newest.value, tree)?, at)
            }
            _ => Ok(None),
        }
    }

    fn delete_dir_version(&mut self, stored: StoredVersion) {
        self.dir_deletes.push(stored.key);
        self.report.removed += 1;
    }

    /// Empty a dropped tree that no snapshot can see, a chunk at a time, and
    /// free its last page. Returns whether it is gone; `false` means the
    /// budget ran out first. Nobody can read this tree, so it may stop after
    /// any key.
    fn drain(&mut self, root: PageId) -> Result<bool> {
        let tree = self.engine.tree(root)?.into_btree();
        loop {
            let mut keys = Vec::new();
            {
                let mut walk = tree.walk(Bound::Unbounded, Bound::Unbounded, false)?;
                while keys.len() < CHUNK && !self.late(keys.len()) && walk.advance()? {
                    keys.push(walk.entry().0.to_vec());
                }
            }
            if keys.is_empty() {
                tree.destroy()?;
                return Ok(true);
            }
            self.report.examined += keys.len() as u64;
            let found = keys.len() as u64;
            let removed = self.report.removed;
            let all = self.delete(&tree, &mut keys)?;
            if self.report.removed - removed + (keys.len() as u64) < found {
                // It would never become empty.
                return Err(Error::Corruption(format!(
                    "keys of the B+tree with root page {root} are not where a search looks"
                )));
            }
            if !all || self.exhausted() {
                return Ok(false);
            }
        }
    }

    /// Delete the versions of a live tree that no snapshot can read, from `at`
    /// on. Returns how far it came if the budget ran out first: always further
    /// than `at`, however little time is left, or the pass would never end.
    fn vacuum_tree(&mut self, root: PageId, mut at: Place) -> Result<Option<Place>> {
        let tree = self.engine.tree(root)?;
        let mut further = !at.garbage.is_empty();
        loop {
            if !self.delete(tree.btree(), &mut at.garbage)? {
                return Ok(Some(at));
            }
            if at.finished {
                return Ok(None);
            }
            if further && self.exhausted() {
                return Ok(Some(at));
            }
            self.look(&tree, &mut at)?;
            further = true;
        }
    }

    /// Look at the next versions of a tree, and note the garbage among them.
    ///
    /// Of a key that nobody can see at all, the newest version, a tombstone,
    /// goes last: until then it hides the others from every snapshot, so the
    /// pass may stop anywhere. Garbage below a version that stays is hidden by
    /// that one, and can go in any order.
    fn look(&mut self, tree: &mvcc::VersionedTree, at: &mut Place) -> Result<()> {
        let from = match at.last.as_slice() {
            [] => Bound::Unbounded,
            last => Bound::Excluded(last),
        };
        let mut versions = tree.versions(from)?;
        for seen in 0..CHUNK {
            if self.late(seen) {
                break;
            }
            if !versions.advance()? {
                at.garbage.extend(at.hiding.take());
                at.finished = true;
                break;
            }
            self.report.examined += 1;
            let stored = versions.entry()?;
            let key_len = at.last.len().saturating_sub(SUFFIX_LEN);
            if at.last[..key_len] != *stored.escaped {
                at.garbage.extend(at.hiding.take());
                at.rule = Garbage::default();
            }
            match at.rule.fate(stored.version, self.oldest) {
                Fate::Stay => {}
                Fate::Go => at.garbage.push(stored.key.to_vec()),
                Fate::GoLast => at.hiding = Some(stored.key.to_vec()),
            }
            at.last.clear();
            at.last.extend_from_slice(stored.key);
        }
        Ok(())
    }

    /// Delete stored versions, those that lie together at once, and take them
    /// off the list. Returns `false` if the slice may not change more pages:
    /// then the rest of the list is for the next one.
    fn delete(&mut self, tree: &BTree, garbage: &mut Vec<Vec<u8>>) -> Result<bool> {
        let mut done = 0;
        while done < garbage.len() && !self.pages_full() {
            match tree.delete_run(&garbage[done..], self.page_budget, KIND_REST)? {
                Deleted::Keys(gone) => {
                    self.report.removed += gone as u64;
                    // One that is not there any more counts as done: since the
                    // last slice, the tree can have been dropped and made again.
                    done += gone.max(1);
                }
                Deleted::Shorter => {} // and this slice is full
            }
        }
        garbage.drain(..done);
        Ok(garbage.is_empty())
    }
}

#[cfg(test)]
mod tests {
    use super::super::Op;
    use super::super::tests::{commit, open, open_with, options, put};
    use super::*;
    use crate::vfs::{Crash, MemVfs};

    #[test]
    fn a_place_in_a_tree_that_is_gone_says_nothing_about_the_next_one() {
        let engine = open(&MemVfs::new(), true).unwrap();
        commit(&engine, &[put(2, "a", "old"), put(2, "b", "old")]);
        let ts = commit(&engine, &[put(2, "a", "new"), put(2, "b", "new")]);
        // As if the last call had stopped in a tree 1, with work left to do.
        let stays = mvcc::version_key(&mvcc::escape(b"b"), ts);
        *lock(&engine.vacuum_cursor) = Some(Cursor {
            tree: 1,
            at: Place {
                last: stays.clone(),
                garbage: vec![stays],
                ..Place::default()
            },
        });
        let report = engine.vacuum(1000).unwrap();
        assert_eq!((report.finished, report.removed), (true, 2));
        for key in [b"a", b"b"] {
            assert_eq!(engine.get(2, key, None).unwrap(), Some(b"new".to_vec()));
        }
    }

    #[test]
    fn a_slice_stops_in_the_middle_of_a_chunk_that_changes_many_pages() {
        let engine = open(&MemVfs::new(), true).unwrap();
        for n in 0..40 {
            // In an overflow chain, so each version has pages of its own.
            commit(&engine, &[put(1, "hot", &format!("{n:03}").repeat(1000))]);
        }
        let _w = engine.exclusive(Holder::Vacuum);
        let txn = engine.store.begin().unwrap();
        let mut work = Work {
            engine: &engine,
            oldest: engine.visible_ts(),
            budget: u64::MAX,
            page_budget: 3,
            started: Instant::now() + Duration::from_secs(3600), // not for its time
            report: VacuumReport::default(),
            dir_deletes: Vec::new(),
            forgotten: Vec::new(),
        };
        let stopped = work.pass(None).unwrap().expect("there is more to do");
        let changed = engine.store.pager().batch_len();
        assert!((3..=5).contains(&changed), "{changed} pages");
        assert!(!stopped.at.garbage.is_empty(), "the rest of the chunk");
        txn.rollback();
    }

    #[test]
    fn a_slice_looks_at_the_clock_before_the_end_of_a_chunk() {
        let engine = open(&MemVfs::new(), true).unwrap();
        for n in 0..20 {
            commit(
                &engine,
                &[put(1, "hot", &n.to_string()), put(2, "cold", "x")],
            );
        }
        commit(&engine, &[Op::DropTree { tree: 1 }]);
        let _w = engine.exclusive(Holder::Vacuum);
        // First in a dropped tree, then in one that is there.
        for (tree, stays) in [(1, 20), (2, 20)] {
            let txn = engine.store.begin().unwrap();
            let mut work = Work {
                engine: &engine,
                oldest: engine.visible_ts(),
                budget: u64::MAX,
                page_budget: 16,
                started: Instant::now() - SLICE_TIME, // its time is over already
                report: VacuumReport::default(),
                dir_deletes: Vec::new(),
                forgotten: Vec::new(),
            };
            let at = Place::default();
            let stopped = work.pass(Some(Cursor { tree, at })).unwrap();
            assert_eq!(stopped.expect("there is more to do").tree, tree);
            // Not a whole chunk, but something.
            let report = work.report;
            assert!((1..CHUNK as u64).contains(&report.examined), "{report:?}");
            assert!(report.removed < stays);
            txn.rollback();
        }
    }

    #[test]
    fn a_long_value_goes_in_slices_with_a_crash_between_them() {
        let vfs = MemVfs::new();
        let long = "long".repeat(60_000); // 59 pages
        let engine = open(&vfs, true).unwrap();
        let stays = put(3, "c", &long);
        commit(&engine, &[put(1, "a", &long), put(2, "b", &long), stays]);
        commit(&engine, &[put(1, "a", "new"), Op::DropTree { tree: 2 }]);
        drop(engine);
        // Its pages would not fit into this cache.
        let mut small = options();
        small.store.pager.cache_pages = 48;
        let mut slices = 0;
        loop {
            let engine = open_with(&vfs, small);
            let before = engine.check_space().unwrap();
            let (report, record) = engine.vacuum_slice(u64::MAX).unwrap();
            record.map(Pending::write).transpose().unwrap();
            engine.check().unwrap();
            let after = engine.check_space().unwrap();
            let freed = after.free - before.free;
            assert!(freed <= 2 * SLICE_PAGES as u64, "{freed} pages at once");
            assert_eq!(after.lost, 0);
            assert_eq!(engine.get(1, b"a", None).unwrap(), Some(b"new".to_vec()));
            let other = engine.get(3, b"c", None).unwrap();
            assert_eq!(other.as_deref(), Some(long.as_bytes()));
            slices += 1;
            if report.finished {
                break;
            }
            if slices % 2 == 0 {
                commit(&engine, &[put(4, "durable", "now")]);
            }
            drop(engine);
            vfs.crash(Crash::Random(slices));
        }
        assert!(slices >= 2 * 59 / SLICE_PAGES as u64, "{slices}");
        let engine = open(&vfs, false).unwrap();
        assert!(engine.check_space().unwrap().free >= 2 * 59);
    }
}
