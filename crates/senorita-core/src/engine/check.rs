//! Verifying a cluster while it is in use (M5 design, section 5.1).
//!
//! A tree can be larger than the memory, and reading all of it takes minutes.
//! So a check goes in parts, each with the latch shared for [`PART`] or so,
//! and commits get in between them (M7 design, step 8). Only the directory of
//! all trees is checked in one go: it is small.

use std::collections::HashSet;
use std::time::Instant;

use super::walk::{PART, Pages, Position, Spot};
use super::{Engine, Snapshot, TreeId, lock, parse_root, read, tree_number};
use crate::error::{Error, Result};
use crate::mvcc::{Step, Stored, Ts};
use crate::pager::{PageId, SpaceUse};

/// A snapshot that is released in the end, whatever happens.
struct Held<'a> {
    engine: &'a Engine,
    snapshot: Snapshot,
}

impl<'a> Held<'a> {
    fn new(engine: &'a Engine) -> Self {
        let snapshot = engine.snapshot();
        Self { engine, snapshot }
    }
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        self.engine.release(self.snapshot.id);
    }
}

/// Counts the keys of a tree that have a value at `ts`.
struct Keys {
    ts: Ts,
    /// The last one that it has decided about, escaped.
    key: Vec<u8>,
    count: u64,
}

impl Keys {
    const fn at(ts: Ts) -> Self {
        Self {
            ts,
            key: Vec::new(),
            count: 0,
        }
    }

    /// The next version, in the order of the tree: the newest of a key first.
    fn see(&mut self, stored: &Stored<'_>) {
        if stored.version.ts <= self.ts && stored.escaped != self.key {
            self.key.clear();
            self.key.extend_from_slice(stored.escaped);
            self.count += u64::from(!stored.version.tombstone);
        }
    }
}

impl Engine {
    /// Verify every tree, including every version of every key and dropped
    /// trees that vacuum has not freed yet. Returns the trees that exist at
    /// the newest visible timestamp, with their number of keys.
    pub fn check(&self) -> Result<Vec<(TreeId, u64)>> {
        let held = Held::new(self); // what is counted stays until the end
        let ts = held.snapshot.ts;
        self.check_directory()?;
        let mut trees = Vec::new();
        let mut at = Position::START;
        at.next_tree(); // the directory is done
        let mut keys = Keys::at(ts);
        loop {
            let _r = self.next_reader();
            let Some((spot, root)) = self.tree_from(at.spot)? else {
                return Ok(trees);
            };
            if spot != at.spot {
                at = Position { spot, key: None };
                keys = Keys::at(ts);
            }
            let after = at.key.take();
            at.key = self.check_versions(root, after.as_deref(), &mut |stored| keys.see(stored))?;
            if at.key.is_some() {
                continue;
            }
            if let Spot::Tree { number, .. } = spot
                && self.root_at(number, ts)? == Some(root)
            {
                trees.push((number, keys.count));
            }
            at.next_tree();
            keys = Keys::at(ts);
        }
    }

    /// Verify one tree as of `ts`, with every version of every key in it.
    /// `ts` must be a snapshot's.
    pub fn check_one(&self, tree: TreeId, ts: Option<Ts>) -> Result<()> {
        let held = Held::new(self);
        let ts = ts.unwrap_or(held.snapshot.ts);
        let mut after = None;
        loop {
            let _r = self.next_reader();
            let Some(root) = self.root_at(tree, self.read_ts(Some(ts))?)? else {
                return Ok(());
            };
            after = self.check_versions(root, after.as_deref(), &mut |_| ())?;
            if after.is_none() {
                return Ok(());
            }
        }
    }

    /// Verify a part of the tree at `root`, after the stored key `after`, and
    /// show its versions to `see`. Returns the key to go on after, or `None`
    /// at the end. Caller holds the latch.
    fn check_versions(
        &self,
        root: PageId,
        after: Option<&[u8]>,
        see: &mut dyn FnMut(&Stored<'_>),
    ) -> Result<Option<Vec<u8>>> {
        let last = self.last_ts();
        let started = Instant::now();
        self.tree(root)?.check_part(
            after,
            &mut |stored| {
                check_version_ts(stored.version.ts, last, || {
                    format!("a version in the tree rooted at page {root}")
                })?;
                see(stored);
                Ok(())
            },
            &mut || started.elapsed() >= PART,
        )
    }

    /// Verify the directory: its tree, and that every entry in it names a
    /// root page of its own.
    fn check_directory(&self) -> Result<()> {
        let _r = read(&self.latch);
        let last = self.last_ts();
        let directory = self.directory()?;
        directory.btree().check()?;
        let mut roots = HashSet::new();
        for group in directory.groups(None)? {
            let group = group?;
            let tree = tree_number(&group.escaped)?;
            for stored in group.versions {
                check_version_ts(stored.version.ts, last, || {
                    format!("the directory entry of tree {tree}")
                })?;
                if stored.version.tombstone {
                    continue;
                }
                let root = parse_root(&stored.value, tree)?;
                if !roots.insert(root) {
                    return Err(Error::Corruption(format!(
                        "two directory entries share root page {root}"
                    )));
                }
            }
        }
        Ok(())
    }

    /// The trees that exist as of `ts`, from a directory that is verified.
    pub fn trees(&self, ts: Option<Ts>) -> Result<Vec<TreeId>> {
        let _r = read(&self.latch);
        let ts = self.read_ts(ts)?;
        let directory = self.directory()?;
        directory.btree().check()?;
        let mut scan = directory.scan(None, None, false, ts)?;
        let mut trees = Vec::new();
        while scan.advance()? != Step::End {
            trees.push(tree_number(scan.entry()?.0)?);
        }
        Ok(trees)
    }

    /// Account for every page: used by exactly one place in one tree, or on
    /// the free list, or lost. Anything else is damage. Verifies the structure
    /// of every tree on the way.
    pub fn check_space(&self) -> Result<SpaceUse> {
        self.take_census(true)
    }

    /// Verify the free list alone. This is for a cluster with a damaged tree,
    /// where nobody can tell which pages are used.
    pub fn check_free_list(&self) -> Result<()> {
        self.take_census(false).map(drop)
    }

    fn take_census(&self, with_trees: bool) -> Result<SpaceUse> {
        let _one_at_a_time = lock(&self.census);
        let census = {
            let _r = read(&self.latch); // no batch is open
            self.store.pager().start_census()
        };
        if with_trees {
            let mut at = Position::START;
            let mut pages = Pages::new(|id, again| census.found(id, again));
            while self.walk_on(&mut at, &mut pages)?.is_some() {}
        }
        loop {
            let _r = self.next_reader();
            let started = Instant::now();
            if census.look_at_free_list(&mut || started.elapsed() >= PART)? {
                return census.sum();
            }
        }
    }
}

/// A version must carry a commit timestamp that was actually handed out.
fn check_version_ts(ts: Ts, last: Ts, what: impl FnOnce() -> String) -> Result<()> {
    if ts == 0 || ts > last {
        return Err(Error::Corruption(format!(
            "{} has commit timestamp {ts}, but the last commit is {last}",
            what()
        )));
    }
    Ok(())
}
