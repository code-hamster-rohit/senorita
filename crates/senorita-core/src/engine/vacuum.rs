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
use crate::error::{Error, Result};
use crate::mvcc::{self, Group, StoredVersion, Ts, Version, VersionedTree, garbage_from};
use crate::pager::{PageId, SPACE_SLOT};
use crate::wal::Pending;

/// Versions examined before the deletions found so far are applied: a tree
/// cannot change under its own iterator, so vacuum collects a chunk, applies
/// it, then seeks on.
const CHUNK: usize = 256;

/// A slice stops at the first point where it may, once it has worked this
/// long: after a chunk, or between two trees.
const SLICE_TIME: Duration = Duration::from_micros(500);

/// The most pages a slice changes. Its log record holds them all, and is
/// written while the slice holds the latch.
const SLICE_PAGES: usize = 16;

/// Where an unfinished pass resumes.
#[derive(Clone, Debug)]
pub(super) struct Cursor {
    /// The tree to resume at; a pass visits trees in number order.
    tree: TreeId,
    /// In that tree's live version: the escaped key vacuumed last.
    after: Option<Vec<u8>>,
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
                self.store.wal().write(record)?; // without the latch (step 1b)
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
    fn vacuum_slice(&self, budget: u64) -> Result<(VacuumReport, Option<Pending>)> {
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
    /// looked at something, so that every slice makes progress.
    fn exhausted(&self) -> bool {
        self.report.examined >= self.budget
            || self.pages_full()
            || (self.report.examined > 0 && self.started.elapsed() >= SLICE_TIME)
    }

    /// The transaction changed as many pages as it may. Asked before every
    /// single removal: a chunk of them can change many pages, and the slice's
    /// log record, written under the latch, holds them all.
    fn pages_full(&self) -> bool {
        self.engine.store.pager().batch_len() >= self.page_budget
    }

    /// Walk the directory from `resume`, vacuuming tree after tree until the
    /// budget runs out. Returns where the next call resumes (`None`: the pass
    /// is complete).
    fn pass(&mut self, resume: Option<Cursor>) -> Result<Option<Cursor>> {
        let directory = self.engine.directory()?;
        let start = resume.as_ref().map(|c| mvcc::escape(&dir_key(c.tree)));
        let mut resume_after = resume.and_then(|c| Some((c.tree, c.after?)));
        let from = start.as_deref().map_or(Bound::Unbounded, Bound::Included);
        for group in directory.groups(from)? {
            let group = group?;
            let tree = tree_number(&group.escaped)?;
            if self.exhausted() {
                return Ok(Some(Cursor { tree, after: None }));
            }
            let after = resume_after
                .take()
                .filter(|(resume_tree, _)| *resume_tree == tree)
                .map(|(_, after)| after);
            if let Some(stop) = self.tree_pass(&directory, tree, group, after)? {
                return Ok(Some(stop));
            }
        }
        Ok(None)
    }

    /// Vacuum one tree: its directory versions, its dropped versions that
    /// nobody can read any more, and its live version. Returns where to
    /// resume if the budget ran out.
    fn tree_pass(
        &mut self,
        directory: &VersionedTree,
        tree: TreeId,
        group: Group,
        after: Option<Vec<u8>>,
    ) -> Result<Option<Cursor>> {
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
                let root = parse_root(&directory.payload(stored.value.clone())?, tree)?;
                match self.drain(root) {
                    Ok(true) => self.report.trees_freed += 1,
                    Ok(false) => return Ok(Some(Cursor { tree, after: None })),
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
                let root = parse_root(&directory.payload(newest.value)?, tree)?;
                let stop = self.vacuum_tree(root, after)?;
                Ok(stop.map(|after| Cursor { tree, after }))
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
    /// budget ran out first.
    fn drain(&mut self, root: PageId) -> Result<bool> {
        let tree = self.engine.tree(root)?.into_btree();
        loop {
            let mut keys = Vec::new();
            let mut more = false;
            for entry in tree.range_raw(Bound::Unbounded, Bound::Unbounded, false)? {
                if keys.len() == CHUNK {
                    more = true;
                    break;
                }
                keys.push(entry?.0);
            }
            // Nobody can read this tree, so the call may stop after any key.
            for key in &keys {
                if self.pages_full() {
                    return Ok(false);
                }
                tree.delete(key)?;
                self.report.examined += 1;
                self.report.removed += 1;
            }
            if !more {
                tree.destroy()?;
                return Ok(true);
            }
            if self.exhausted() {
                return Ok(false);
            }
        }
    }

    /// Delete the versions of a live tree that no snapshot can read, starting
    /// just after the escaped key `after` (`None`: at the start). Returns where
    /// to resume, in the same terms, if the budget ran out.
    fn vacuum_tree(
        &mut self,
        root: PageId,
        mut after: Option<Vec<u8>>,
    ) -> Result<Option<Option<Vec<u8>>>> {
        let tree = self.engine.tree(root)?;
        loop {
            let mut chunk = Vec::new();
            let mut examined = 0usize;
            let mut more = false;
            let from = after.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
            for group in tree.groups(from)? {
                let Group { escaped, versions } = group?;
                examined += versions.len();
                let cut = garbage_from(
                    &versions.iter().map(|v| v.version).collect::<Vec<_>>(),
                    self.oldest,
                );
                // Oldest first. Until the newest of them goes, it hides the
                // others from every snapshot, so the call may stop after any
                // of them; a tombstone that went first would bring them back.
                let garbage = versions.into_iter().skip(cut).rev().map(|v| v.key);
                chunk.push((escaped, garbage.collect::<Vec<_>>()));
                if examined >= CHUNK {
                    more = true;
                    break;
                }
            }
            self.report.examined += examined as u64;
            for (escaped, garbage) in chunk {
                for key in &garbage {
                    if self.pages_full() {
                        return Ok(Some(after)); // this key again
                    }
                    tree.remove(key)?;
                    self.report.removed += 1;
                }
                after = Some(escaped);
            }
            if !more {
                return Ok(None);
            }
            if self.exhausted() {
                return Ok(Some(after));
            }
        }
    }
}
