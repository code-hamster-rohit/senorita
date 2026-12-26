//! Multi-version keys: snapshot reads on a plain B+tree (design doc
//! `docs/design/m3-transactions.md`, section 4).
//!
//! A write adds a **version** of a key instead of replacing the key:
//!
//! ```text
//! stored key   = escape(user key) + be64(u64::MAX - commit_ts)
//! stored value = u8 kind (0 = value, 1 = tombstone, 2 = the rest of a value
//!                that vacuum is removing) + value bytes
//! escape(k)    = k with 0x00 -> 0x00 0xFF, then the terminator 0x00 0x01
//! ```
//!
//! * **Escaping** makes stored keys prefix-free, whatever bytes the caller
//!   uses. The version suffix then never changes the order between user keys,
//!   and a user range `[lo, hi)` is the stored range `[escape(lo), escape(hi))`.
//! * **Newest first:** the inverted timestamp sorts a key's versions newest
//!   first, so a read at `ts` is one seek to `escape(key) + be64(MAX - ts)`.
//! * **Deletes** write a tombstone version. A tombstone is one byte, so it is
//!   always inline and is recognised without reading an overflow chain.
//! * Old versions go only when vacuum removes them, once no snapshot can read
//!   them ([`Garbage`]).
//!
//! Reads look at stored versions where they lie in their leaves (M7 design,
//! step 8): a scan copies no key and no value, and a key with thousands of
//! versions costs it a descent or two, not a walk over all of them.

use std::ops::Bound;
use std::sync::Arc;

use crate::btree::{Along, BTree, ValueRef, Walk};
use crate::error::{Error, Result};
use crate::pager::{PageId, Pager};
use crate::room::reserve;

#[cfg(test)]
mod tests;

/// A commit timestamp. Commits are numbered 1, 2, 3...; 0 means "before the
/// first commit".
pub type Ts = u64;

/// Bytes a version adds after the escaped key.
pub const SUFFIX_LEN: usize = 8;
const TERMINATOR: [u8; 2] = [0x00, 0x01];
const ESCAPED_ZERO: [u8; 2] = [0x00, 0xFF];
const KIND_VALUE: u8 = 0;
const KIND_TOMBSTONE: u8 = 1;
/// A long value goes in steps ([`BTree::delete_run`]): this is the end of one
/// that no snapshot can read any more. It is always in an overflow chain.
pub(crate) const KIND_REST: u8 = 2;
/// [`VersionedTree::put_many`] makes about this many bytes ready at once, and no more
/// entries than this: they stay in the cache of the processor.
const SOME_BYTES: usize = 64 << 10;
const SOME: usize = 1024;
/// A scan that met this many versions of one key which it does not want looks
/// for the end of them with a descent.
const MANY: usize = 48;

fn malformed(what: &str) -> Error {
    Error::Corruption(format!("malformed versioned entry: {what}"))
}

/// Length of `escape(key)`.
#[must_use]
pub fn escaped_len(key: &[u8]) -> usize {
    key.len() + key.iter().filter(|&&b| b == 0).count() + TERMINATOR.len()
}

/// Length of the stored key of any version of `key`.
#[must_use]
pub fn stored_len(key: &[u8]) -> usize {
    escaped_len(key) + SUFFIX_LEN
}

/// `escape(key)`, with room left for a version suffix.
#[must_use]
pub fn escape(key: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(stored_len(key));
    escape_into(key, &mut out);
    out
}

fn escape_into(key: &[u8], out: &mut Vec<u8>) {
    let mut parts = key.split(|&b| b == 0);
    if let Some(first) = parts.next() {
        out.extend_from_slice(first);
    }
    for part in parts {
        out.extend_from_slice(&ESCAPED_ZERO);
        out.extend_from_slice(part);
    }
    out.extend_from_slice(&TERMINATOR);
}

/// The user key behind an escaped key.
pub fn unescape(escaped: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(escaped.len());
    unescape_into(escaped, &mut out)?;
    Ok(out)
}

/// [`unescape`], added to `out`.
pub(crate) fn unescape_into(escaped: &[u8], out: &mut Vec<u8>) -> Result<()> {
    let mut rest = escaped;
    loop {
        let zero = rest
            .iter()
            .position(|&b| b == 0)
            .ok_or_else(|| malformed("key without a terminator"))?;
        out.extend_from_slice(&rest[..zero]);
        match rest.get(zero + 1) {
            Some(0xFF) => {
                out.push(0);
                rest = &rest[zero + 2..];
            }
            Some(0x01) if zero + 2 == rest.len() => return Ok(()),
            _ => return Err(malformed("bad escape sequence in a key")),
        }
    }
}

/// The stored key of the version of `escaped` committed at `ts`.
#[must_use]
pub fn version_key(escaped: &[u8], ts: Ts) -> Vec<u8> {
    let mut out = Vec::with_capacity(escaped.len() + SUFFIX_LEN);
    out.extend_from_slice(escaped);
    out.extend_from_slice(&suffix(ts));
    out
}

fn suffix(ts: Ts) -> [u8; SUFFIX_LEN] {
    (Ts::MAX - ts).to_be_bytes()
}

/// Split a stored key into its escaped user key and commit timestamp.
pub fn split_version(stored: &[u8]) -> Result<(&[u8], Ts)> {
    let cut = stored
        .len()
        .checked_sub(SUFFIX_LEN)
        .ok_or_else(|| malformed("key shorter than its version suffix"))?;
    let (escaped, suffix) = stored.split_at(cut);
    if !escaped.ends_with(&TERMINATOR) {
        return Err(malformed("key without a terminator"));
    }
    let inverted = u64::from_be_bytes(suffix.try_into().expect("8 bytes"));
    Ok((escaped, Ts::MAX - inverted))
}

/// What a stored value is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Payload<B> {
    /// A value.
    Bytes(B),
    /// A value in an overflow chain, which begins at page `first`. `len` counts
    /// the kind byte, too.
    Chain { len: u32, first: PageId },
    /// The key was deleted.
    Tombstone,
}

impl<'a> Payload<&'a [u8]> {
    fn of(value: ValueRef<'a>) -> Result<Self> {
        match value {
            ValueRef::Inline([KIND_VALUE, bytes @ ..]) => Ok(Self::Bytes(bytes)),
            ValueRef::Inline([KIND_TOMBSTONE]) => Ok(Self::Tombstone),
            ValueRef::Inline(_) => Err(malformed("unknown version kind")),
            // Long, so never a tombstone. Its kind byte is checked when it is
            // read.
            ValueRef::Overflow { len, first } => Ok(Self::Chain { len, first }),
        }
    }

    fn to_owned(self) -> Payload<Vec<u8>> {
        match self {
            Self::Bytes(bytes) => Payload::Bytes(bytes.to_vec()),
            Self::Chain { len, first } => Payload::Chain { len, first },
            Self::Tombstone => Payload::Tombstone,
        }
    }

    fn is_tombstone(self) -> bool {
        matches!(self, Self::Tombstone)
    }
}

/// When a version was committed, and whether it is a tombstone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version {
    pub ts: Ts,
    pub tombstone: bool,
}

/// One stored version, copied: for the tree directory, which is small.
#[derive(Clone, Debug)]
pub struct StoredVersion {
    /// The stored key: escaped user key plus version suffix.
    pub key: Vec<u8>,
    pub version: Version,
    /// Empty if it is a tombstone.
    pub value: Vec<u8>,
}

/// Every version of one user key, newest first.
#[derive(Clone, Debug)]
pub struct Group {
    /// The escaped user key.
    pub escaped: Vec<u8>,
    pub versions: Vec<StoredVersion>,
}

/// What vacuum may do with a version.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fate {
    Stay,
    Go,
    /// It hides older versions, and nothing else will once it is gone: they
    /// must go before it.
    GoLast,
}

/// Which versions of one key vacuum may delete: asked for each of them, newest
/// first. `oldest` is the oldest timestamp any snapshot may read at.
///
/// Every version newer than `oldest` stays, and so does the newest one at or
/// before it: that is what a read at `oldest` sees. If that one is a tombstone
/// with nothing newer, no snapshot can see the key at all, so every version
/// goes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Garbage {
    /// A version newer than `oldest` was there.
    newer: bool,
    /// The one that a read at `oldest` sees was there: the rest is older.
    found: bool,
}

impl Garbage {
    pub(crate) fn fate(&mut self, version: Version, oldest: Ts) -> Fate {
        if self.found {
            return Fate::Go;
        }
        if version.ts > oldest {
            self.newer = true;
            return Fate::Stay;
        }
        self.found = true;
        if version.tombstone && !self.newer {
            Fate::GoLast
        } else {
            Fate::Stay
        }
    }
}

/// The versions of one key that vacuum may delete: `versions[cut..]` for the
/// returned `cut`. `versions` are all of them, newest first ([`Garbage`]).
#[must_use]
pub fn garbage_from(versions: &[Version], oldest: Ts) -> usize {
    let mut rule = Garbage::default();
    versions
        .iter()
        .position(|&version| rule.fate(version, oldest) != Fate::Stay)
        .unwrap_or(versions.len())
}

/// A B+tree whose entries are versions of user keys.
#[derive(Debug)]
pub struct VersionedTree {
    tree: BTree,
}

impl VersionedTree {
    /// Create an empty tree.
    pub fn create(pager: Arc<Pager>) -> Result<Self> {
        Ok(Self {
            tree: BTree::create(pager)?,
        })
    }

    /// Open the tree whose root is `root`.
    pub fn open(pager: Arc<Pager>, root: PageId) -> Result<Self> {
        Ok(Self {
            tree: BTree::open(pager, root)?,
        })
    }

    /// [`VersionedTree::create`], for the tree that its pages will name as
    /// their `owner` ([`BTree::create_owned`]).
    pub fn create_owned(pager: Arc<Pager>, owner: u64) -> Result<Self> {
        Ok(Self {
            tree: BTree::create_owned(pager, owner)?,
        })
    }

    /// Pages written from now on say that they belong to `owner`.
    #[must_use]
    pub fn with_owner(self, owner: u64) -> Self {
        Self {
            tree: self.tree.with_owner(owner),
        }
    }

    #[must_use]
    pub fn root(&self) -> PageId {
        self.tree.root()
    }

    /// The underlying B+tree of stored versions.
    #[must_use]
    pub fn btree(&self) -> &BTree {
        &self.tree
    }

    #[must_use]
    pub fn into_btree(self) -> BTree {
        self.tree
    }

    /// Look at the newest version of `key` committed at or before `ts`, where
    /// it lies: its timestamp, and what it holds. `None` if there is none.
    fn look<R>(
        &self,
        key: &[u8],
        ts: Ts,
        read: impl FnOnce(Ts, Payload<&[u8]>) -> R,
    ) -> Result<Option<R>> {
        let mut from = Vec::with_capacity(stored_len(key));
        escape_into(key, &mut from);
        let escaped = from.len();
        from.extend_from_slice(&suffix(ts));
        let found = self.tree.seek(&from, |stored, value| {
            // If the key has no such version, this is one of another key.
            if stored.len() != from.len() || stored[..escaped] != from[..escaped] {
                return Ok(None);
            }
            let (_, ts) = split_version(stored)?;
            Ok(Some(read(ts, Payload::of(value)?)))
        })?;
        Ok(found.flatten())
    }

    /// The value of `key` as of `ts`: its newest version committed at or
    /// before `ts`, unless that is a tombstone.
    pub fn get(&self, key: &[u8], ts: Ts) -> Result<Option<Vec<u8>>> {
        match self.look(key, ts, |_, payload| payload.to_owned())? {
            Some(payload) => self.value(payload),
            None => Ok(None),
        }
    }

    /// Hand the value of `key` as of `ts` to `read`, where it lies in its leaf,
    /// or read from its overflow chain, and whether it is in one. `None` if the
    /// key has none.
    pub(crate) fn with_value<R>(
        &self,
        key: &[u8],
        ts: Ts,
        read: impl FnOnce(&[u8], bool) -> Result<R>,
    ) -> Result<Option<R>> {
        let mut read = Some(read);
        let mut show = |value: &[u8], large| match read.take() {
            Some(read) => read(value, large).map(Some),
            None => Ok(None),
        };
        let mut chain = None;
        let shown = self.look(key, ts, |_, payload| match payload {
            Payload::Bytes(value) => show(value, false),
            Payload::Chain { len, first } => {
                chain = Some((len, first)); // read once the leaf is free
                Ok(None)
            }
            Payload::Tombstone => Ok(None),
        })?;
        match chain {
            Some((len, first)) => show(&self.tree.read_marked(len, first, KIND_VALUE)?, true),
            None => shown.unwrap_or(Ok(None)),
        }
    }

    /// The newest version of `key`, whatever its timestamp.
    pub fn newest(&self, key: &[u8]) -> Result<Option<Version>> {
        self.look(key, Ts::MAX, |ts, payload| Version {
            ts,
            tombstone: payload.is_tombstone(),
        })
    }

    /// [`VersionedTree::newest`]: its timestamp and its value, `None` if it is
    /// a tombstone.
    pub fn newest_value(&self, key: &[u8]) -> Result<Option<(Ts, Option<Vec<u8>>)>> {
        match self.look(key, Ts::MAX, |ts, payload| (ts, payload.to_owned()))? {
            Some((ts, payload)) => Ok(Some((ts, self.value(payload)?))),
            None => Ok(None),
        }
    }

    /// The value of a version, read from its chain if it is in one. `None` for
    /// a tombstone.
    fn value(&self, payload: Payload<Vec<u8>>) -> Result<Option<Vec<u8>>> {
        match payload {
            Payload::Bytes(bytes) => Ok(Some(bytes)),
            Payload::Chain { len, first } => {
                self.tree.read_marked(len, first, KIND_VALUE).map(Some)
            }
            Payload::Tombstone => Ok(None),
        }
    }

    /// Write a version of `key` holding `value`, committed at `ts`. A second
    /// write of the key at the same `ts` replaces the first.
    pub fn put(&self, key: &[u8], ts: Ts, value: &[u8]) -> Result<()> {
        self.write(key, ts, KIND_VALUE, value)
    }

    /// [`VersionedTree::put`] for each of `entries`, one after another. Returns how
    /// many they are. If their keys ascend, this is much quicker than one by one.
    pub fn put_many<'a>(
        &self,
        entries: impl Iterator<Item = (&'a [u8], &'a [u8])>,
        ts: Ts,
    ) -> Result<usize> {
        let mut entries = entries.fuse(); // it is asked again after its end
        // The stored keys and values of some of them, one after another, and where
        // each key begins and ends, and its value ends.
        let (mut stored, mut places) = (Vec::new(), Vec::new());
        let mut number = 0;
        loop {
            stored.clear();
            places.clear();
            while stored.len() < SOME_BYTES
                && places.len() < SOME
                && let Some((key, value)) = entries.next()
            {
                let start = stored.len();
                reserve(&mut stored, stored_len(key) + 1 + value.len());
                escape_into(key, &mut stored);
                stored.extend_from_slice(&suffix(ts));
                let cut = stored.len();
                stored.push(KIND_VALUE);
                stored.extend_from_slice(value);
                places.push((start, cut, stored.len()));
            }
            if places.is_empty() {
                return Ok(number);
            }
            number += places.len();
            let pairs: Vec<(&[u8], &[u8])> = places
                .iter()
                .map(|&(start, cut, end)| (&stored[start..cut], &stored[cut..end]))
                .collect();
            let mut rest = pairs.as_slice();
            while !rest.is_empty() {
                rest = &rest[self.tree.insert_run(rest)?..];
            }
        }
    }

    /// Write a tombstone version of `key`, committed at `ts`.
    pub fn put_tombstone(&self, key: &[u8], ts: Ts) -> Result<()> {
        self.write(key, ts, KIND_TOMBSTONE, &[])
    }

    fn write(&self, key: &[u8], ts: Ts, kind: u8, value: &[u8]) -> Result<()> {
        // The stored key and the stored value, one after the other.
        let mut stored = Vec::with_capacity(stored_len(key) + 1 + value.len());
        escape_into(key, &mut stored);
        stored.extend_from_slice(&suffix(ts));
        let cut = stored.len();
        stored.push(kind);
        stored.extend_from_slice(value);
        let (key, value) = stored.split_at(cut);
        self.tree.insert(key, value)?;
        Ok(())
    }

    /// Delete one stored version for good (vacuum). Returns whether it existed.
    pub fn remove(&self, stored_key: &[u8]) -> Result<bool> {
        self.tree.delete(stored_key)
    }

    /// Walk over the keys with `lo <= key < hi` (each bound optional) that have
    /// a value as of `ts`, in key order (descending when `reverse`).
    pub(crate) fn scan(
        &self,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        ts: Ts,
    ) -> Result<Scan<'_>> {
        let lo = lo.map(escape);
        let hi = hi.map(escape);
        let walk = self.tree.walk(
            lo.as_deref().map_or(Bound::Unbounded, Bound::Included),
            hi.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
            reverse,
        )?;
        Ok(Scan {
            tree: &self.tree,
            walk,
            ts,
            reverse,
            current: Held::default(),
            decided: false,
            done: Held::default(),
            same: 0,
            looked: 0,
            pause: usize::MAX,
            waiting: false,
        })
    }

    /// Number of keys that have a value as of `ts`. Reads no values.
    pub fn count(&self, ts: Ts) -> Result<u64> {
        Ok(self.count_from(None, None, usize::MAX, ts)?.0)
    }

    /// Part of [`VersionedTree::count`]: the keys from `from` on (`None`: from
    /// the first), and before `to` (`None`: up to the last). Stops between two
    /// keys, once it has looked at `budget` versions, and returns where to go on:
    /// pass that as `from`.
    pub fn count_from(
        &self,
        from: Option<&[u8]>,
        to: Option<&[u8]>,
        budget: usize,
        ts: Ts,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        let mut scan = self.scan(from, to, false, ts)?.pausing(budget);
        let mut count = 0;
        loop {
            match scan.advance()? {
                Step::Entry => count += 1,
                Step::Pause => return Ok((count, scan.rest()?)),
                Step::End => return Ok((count, None)),
            }
        }
    }

    /// Walk over every stored version from the stored key `from` on: key by
    /// key, the versions of each newest first.
    pub(crate) fn versions(&self, from: Bound<&[u8]>) -> Result<Versions<'_>> {
        Ok(Versions {
            walk: self.tree.walk(from, Bound::Unbounded, false)?,
        })
    }

    /// Verify the tree and every version in it, after the stored key `after`
    /// and until `enough`, which is asked after each leaf and each long value.
    /// Hands the versions to `see`. Returns the stored key to go on after, or
    /// `None` at the end.
    pub(crate) fn check_part(
        &self,
        after: Option<&[u8]>,
        see: &mut dyn FnMut(&Stored<'_>) -> Result<()>,
        enough: &mut dyn FnMut() -> bool,
    ) -> Result<Option<Vec<u8>>> {
        let mut along = Checked {
            see,
            enough,
            key: Vec::new(),
        };
        self.tree
            .check_part(after, &mut along)
            .map(|(_, rest)| rest)
    }

    /// Every stored version, grouped by user key, in key order, from the
    /// escaped key `from` on. Copied: for the tree directory.
    pub fn groups(&self, from: Option<&[u8]>) -> Result<Groups<'_>> {
        Ok(Groups {
            tree: self,
            versions: self.versions(from.map_or(Bound::Unbounded, Bound::Included))?,
            pending: None,
            done: false,
        })
    }
}

/// What [`Scan::advance`] came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// A key that has a value: see [`Scan::entry`].
    Entry,
    /// Nothing, but it has looked at so many versions that the caller may want
    /// to stop here ([`Scan::rest`]), or go on.
    Pause,
    End,
}

/// A key, and the version of it that is visible.
#[derive(Debug, Default)]
struct Held {
    /// Escaped; empty before the first one (an escaped key never is: it ends
    /// with the terminator).
    key: Vec<u8>,
    /// Backwards only: the newest visible version so far. If it is in the leaf,
    /// its bytes are in `bytes`.
    payload: Option<Payload<()>>,
    bytes: Vec<u8>,
}

/// A walk over the keys visible at one timestamp, from [`VersionedTree::scan`].
/// Pages stay pinned and the tree locked while it lives, so it stops now and
/// then ([`Scan::pausing`]) to ask whether it should go on.
pub(crate) struct Scan<'t> {
    tree: &'t BTree,
    walk: Walk<'t>,
    ts: Ts,
    reverse: bool,
    /// The key whose versions the walk is at.
    current: Held,
    /// Forwards only: it is known whether that key has a value.
    decided: bool,
    /// Backwards only: the key before that one, which is decided.
    done: Held,
    /// How many versions of the current key came that are not wanted.
    same: usize,
    /// How many versions it looked at since the last pause, and how many it may.
    looked: usize,
    pause: usize,
    /// The walk is at the first version of a new key, not looked at yet.
    waiting: bool,
}

impl Scan<'_> {
    /// Let it pause between two keys, whenever it has looked at `versions` of
    /// them since the last time.
    pub(crate) fn pausing(mut self, versions: usize) -> Self {
        self.pause = versions.max(1);
        self
    }

    /// Go to the next key that has a value.
    pub(crate) fn advance(&mut self) -> Result<Step> {
        if self.reverse {
            self.backward()
        } else {
            self.forward()
        }
    }

    /// The versions of a key arrive newest first: skip the ones newer than
    /// `ts`; the first one left is visible, and the key's remaining versions
    /// are older.
    fn forward(&mut self) -> Result<Step> {
        loop {
            if !std::mem::take(&mut self.waiting) && !self.walk.advance()? {
                return Ok(Step::End);
            }
            let (stored, value) = self.walk.entry();
            let (escaped, ts) = split_version(stored)?;
            if escaped == self.current.key.as_slice() {
                self.looked += 1;
                if self.decided || ts > self.ts {
                    self.same += 1;
                    if self.same >= MANY {
                        self.same = 0;
                        // Behind its last version, or to the visible one.
                        let next = if self.decided {
                            Bound::Excluded(version_key(escaped, 0))
                        } else {
                            Bound::Included(version_key(escaped, self.ts))
                        };
                        self.walk.skip_to(next)?;
                    }
                    continue;
                }
            } else {
                if self.looked >= self.pause {
                    self.looked = 0;
                    self.waiting = true;
                    return Ok(Step::Pause);
                }
                self.looked += 1;
                self.same = 0;
                self.current.key.clear();
                self.current.key.extend_from_slice(escaped);
                self.decided = false;
                if ts > self.ts {
                    continue;
                }
            }
            self.decided = true;
            if !Payload::of(value)?.is_tombstone() {
                return Ok(Step::Entry);
            }
        }
    }

    /// The versions of a key arrive oldest first: the visible one is the last
    /// at or before `ts`, known only when the key's versions end. So each one
    /// is copied when it comes: the walk may leave its page before that.
    fn backward(&mut self) -> Result<Step> {
        loop {
            if !std::mem::take(&mut self.waiting) && !self.walk.advance()? {
                // The last key is decided now, unless there is none any more.
                if self.current.key.is_empty() {
                    return Ok(Step::End);
                }
                return Ok(match self.decide() {
                    true => Step::Entry,
                    false => Step::End,
                });
            }
            let (stored, value) = self.walk.entry();
            let (escaped, ts) = split_version(stored)?;
            if escaped != self.current.key.as_slice() {
                self.waiting = true; // for the next round
                if !self.current.key.is_empty() {
                    if self.decide() {
                        return Ok(Step::Entry);
                    }
                    continue;
                }
                if self.looked >= self.pause {
                    self.looked = 0;
                    return Ok(Step::Pause);
                }
                self.waiting = false;
                self.same = 0;
                self.current.key.extend_from_slice(escaped);
            }
            self.looked += 1;
            self.same += 1;
            if ts <= self.ts {
                self.current.payload = Some(match Payload::of(value)? {
                    Payload::Bytes(bytes) => {
                        self.current.bytes.clear();
                        self.current.bytes.extend_from_slice(bytes);
                        Payload::Bytes(())
                    }
                    Payload::Chain { len, first } => Payload::Chain { len, first },
                    Payload::Tombstone => Payload::Tombstone,
                });
            }
            if self.same < MANY {
                continue;
            }
            let next = if ts > self.ts {
                // Before its first version: all those to come are newer.
                Bound::Excluded(version_key(escaped, Ts::MAX))
            } else if self.same == MANY {
                // To the visible one, the newest that may be read.
                let from = version_key(escaped, self.ts);
                let visible = self.walk.seek(&from, |stored, _| Ok(stored.to_vec()))?;
                Bound::Included(visible.unwrap_or(from))
            } else {
                continue; // that one comes now
            };
            self.walk.skip_to(next)?;
        }
    }

    /// Backwards: the current key is complete. Returns whether it has a value.
    fn decide(&mut self) -> bool {
        std::mem::swap(&mut self.current, &mut self.done);
        self.current.key.clear();
        self.current.payload = None;
        !matches!(self.done.payload, None | Some(Payload::Tombstone))
    }

    /// The key that [`Step::Entry`] came to, escaped, and its value.
    pub(crate) fn entry(&self) -> Result<(&[u8], Payload<&[u8]>)> {
        if !self.reverse {
            let (stored, value) = self.walk.entry();
            return Ok((split_version(stored)?.0, Payload::of(value)?));
        }
        let payload = match self.done.payload {
            Some(Payload::Bytes(())) => Payload::Bytes(self.done.bytes.as_slice()),
            Some(Payload::Chain { len, first }) => Payload::Chain { len, first },
            _ => Payload::Tombstone,
        };
        Ok((&self.done.key, payload))
    }

    /// Read a value that is in an overflow chain ([`Payload::Chain`]).
    pub(crate) fn read_chain(&self, len: u32, first: PageId) -> Result<Vec<u8>> {
        self.tree.read_marked(len, first, KIND_VALUE)
    }

    /// Where the rest of the range begins, after a key, a pause or an error: the
    /// lower bound for a new scan of it, or the upper one if this goes
    /// backwards. `None`: the error came before anything else, so all of it is
    /// left.
    pub(crate) fn rest(&self) -> Result<Option<Vec<u8>>> {
        let passed = if self.reverse {
            &self.done.key
        } else {
            &self.current.key
        };
        if passed.is_empty() {
            return Ok(None);
        }
        let mut key = unescape(passed)?;
        // Forwards, the error may have come between two versions of the key.
        if !self.reverse && (self.decided || self.waiting) {
            key.push(0); // the smallest key after it
        }
        Ok(Some(key))
    }

    /// The same, with the key that [`Step::Entry`] came to: its value could not
    /// be read.
    pub(crate) fn rest_with_entry(&self) -> Result<Vec<u8>> {
        let mut key = unescape(self.entry()?.0)?;
        if self.reverse {
            key.push(0);
        }
        Ok(key)
    }
}

/// A walk over stored versions, from [`VersionedTree::versions`].
pub(crate) struct Versions<'t> {
    walk: Walk<'t>,
}

/// A stored version where it lies.
pub(crate) struct Stored<'a> {
    /// The stored key: escaped user key plus version suffix.
    pub(crate) key: &'a [u8],
    pub(crate) escaped: &'a [u8],
    pub(crate) version: Version,
    payload: Payload<&'a [u8]>,
}

impl Versions<'_> {
    /// Go to the next version. Returns `false` if there is none.
    pub(crate) fn advance(&mut self) -> Result<bool> {
        self.walk.advance()
    }

    /// The version that the walk is at.
    pub(crate) fn entry(&self) -> Result<Stored<'_>> {
        let (key, value) = self.walk.entry();
        Stored::of(key, value)
    }
}

impl<'a> Stored<'a> {
    fn of(key: &'a [u8], value: ValueRef<'a>) -> Result<Self> {
        let (escaped, ts) = split_version(key)?;
        let payload = Payload::of(value)?;
        Ok(Self {
            key,
            escaped,
            version: Version {
                ts,
                tombstone: payload.is_tombstone(),
            },
            payload,
        })
    }
}

/// Goes along with a check of the tree, and checks its versions.
struct Checked<'a> {
    see: &'a mut dyn FnMut(&Stored<'_>) -> Result<()>,
    enough: &'a mut dyn FnMut() -> bool,
    /// The user key, made here to see that it can be.
    key: Vec<u8>,
}

impl Along for Checked<'_> {
    fn entry(&mut self, key: &[u8], value: ValueRef<'_>) -> Result<()> {
        let stored = Stored::of(key, value)?;
        self.key.clear();
        unescape_into(stored.escaped, &mut self.key)?;
        (self.see)(&stored)
    }

    fn enough(&mut self, _: &[u8]) -> bool {
        (self.enough)()
    }
}

/// Stored versions grouped by user key, from [`VersionedTree::groups`].
pub struct Groups<'t> {
    tree: &'t VersionedTree,
    versions: Versions<'t>,
    /// The first version of the next group, already read.
    pending: Option<(Vec<u8>, StoredVersion)>,
    done: bool,
}

impl Groups<'_> {
    fn read(&mut self) -> Result<Option<(Vec<u8>, StoredVersion)>> {
        if !self.versions.advance()? {
            return Ok(None);
        }
        let stored = self.versions.entry()?;
        let version = StoredVersion {
            key: stored.key.to_vec(),
            version: stored.version,
            value: self
                .tree
                .value(stored.payload.to_owned())?
                .unwrap_or_default(),
        };
        Ok(Some((stored.escaped.to_vec(), version)))
    }

    fn next_group(&mut self) -> Result<Option<Group>> {
        let (escaped, first) = match self.pending.take() {
            Some(pending) => pending,
            None => match self.read()? {
                Some(read) => read,
                None => return Ok(None),
            },
        };
        let mut versions = vec![first];
        while let Some((next_escaped, next)) = self.read()? {
            if next_escaped == escaped {
                versions.push(next);
            } else {
                self.pending = Some((next_escaped, next));
                break;
            }
        }
        Ok(Some(Group { escaped, versions }))
    }
}

impl Iterator for Groups<'_> {
    type Item = Result<Group>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = self.next_group().transpose();
        self.done = !matches!(item, Some(Ok(_)));
        item
    }
}
