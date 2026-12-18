//! Multi-version keys: snapshot reads on a plain B+tree (design doc
//! `docs/design/m3-transactions.md`, section 4).
//!
//! A write adds a **version** of a key instead of replacing the key:
//!
//! ```text
//! stored key   = escape(user key) + be64(u64::MAX - commit_ts)
//! stored value = u8 kind (0 = value, 1 = tombstone) + value bytes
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
//!   them ([`garbage_from`]).

use std::ops::Bound;
use std::sync::Arc;

use crate::btree::{BTree, RawRange, RawValue};
use crate::error::{Error, Result};
use crate::pager::{PageId, Pager};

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
    let mut parts = key.split(|&b| b == 0);
    if let Some(first) = parts.next() {
        out.extend_from_slice(first);
    }
    for part in parts {
        out.extend_from_slice(&ESCAPED_ZERO);
        out.extend_from_slice(part);
    }
    out.extend_from_slice(&TERMINATOR);
    out
}

/// The user key behind an escaped key.
pub fn unescape(escaped: &[u8]) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(escaped.len());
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
            Some(0x01) if zero + 2 == rest.len() => return Ok(out),
            _ => return Err(malformed("bad escape sequence in a key")),
        }
    }
}

/// The stored key of the version of `escaped` committed at `ts`.
#[must_use]
pub fn version_key(escaped: &[u8], ts: Ts) -> Vec<u8> {
    let mut out = Vec::with_capacity(escaped.len() + SUFFIX_LEN);
    out.extend_from_slice(escaped);
    out.extend_from_slice(&(Ts::MAX - ts).to_be_bytes());
    out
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

fn encode_value(value: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(1 + value.len());
    out.push(KIND_VALUE);
    out.extend_from_slice(value);
    out
}

/// Whether a stored value is a tombstone. Values in overflow chains are
/// long, so never tombstones; [`read_payload`] checks their kind byte.
fn is_tombstone(value: &RawValue) -> Result<bool> {
    match value.inline() {
        None | Some([KIND_VALUE, ..]) => Ok(false),
        Some([KIND_TOMBSTONE]) => Ok(true),
        Some(_) => Err(malformed("unknown version kind")),
    }
}

/// The bytes of a value version (its kind byte removed).
fn read_payload(tree: &BTree, value: RawValue) -> Result<Vec<u8>> {
    let mut bytes = tree.read_raw(value)?;
    if bytes.first() != Some(&KIND_VALUE) {
        return Err(malformed("expected a value version"));
    }
    bytes.remove(0);
    Ok(bytes)
}

/// When a version was committed, and whether it is a tombstone.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Version {
    pub ts: Ts,
    pub tombstone: bool,
}

/// One stored version, as vacuum and integrity checks see it.
#[derive(Clone, Debug)]
pub struct StoredVersion {
    /// The stored key: escaped user key plus version suffix.
    pub key: Vec<u8>,
    pub version: Version,
    /// The stored value, unread.
    pub value: RawValue,
}

/// Every version of one user key, newest first.
#[derive(Clone, Debug)]
pub struct Group {
    /// The escaped user key.
    pub escaped: Vec<u8>,
    pub versions: Vec<StoredVersion>,
}

/// Which versions of one key vacuum may delete: `versions[cut..]` for the
/// returned `cut`. `versions` are newest first, and `oldest` is the oldest
/// timestamp any snapshot may read at.
///
/// Every version newer than `oldest` stays, and so does the newest one at or
/// before it: that is what a read at `oldest` sees. If that one is a
/// tombstone with nothing newer, no snapshot can see the key at all, so every
/// version goes.
#[must_use]
pub fn garbage_from(versions: &[Version], oldest: Ts) -> usize {
    match versions.iter().position(|v| v.ts <= oldest) {
        None => versions.len(),
        Some(0) if versions[0].tombstone => 0,
        Some(keep) => keep + 1,
    }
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

    /// The first stored version of `escaped` committed at or before `ts`.
    fn first_version(&self, escaped: &[u8], ts: Ts) -> Result<Option<(Vec<u8>, RawValue)>> {
        let from = version_key(escaped, ts);
        let to = version_key(escaped, 0);
        self.tree.first_in(&from, &to)
    }

    /// The value of `key` as of `ts`: its newest version committed at or
    /// before `ts`, unless that is a tombstone.
    pub fn get(&self, key: &[u8], ts: Ts) -> Result<Option<Vec<u8>>> {
        match self.first_version(&escape(key), ts)? {
            Some((_, value)) if !is_tombstone(&value)? => {
                Ok(Some(read_payload(&self.tree, value)?))
            }
            _ => Ok(None),
        }
    }

    /// The newest version of `key`, whatever its timestamp, with its value
    /// unread ([`VersionedTree::payload`] reads it).
    pub fn newest(&self, key: &[u8]) -> Result<Option<(Version, RawValue)>> {
        let Some((stored, value)) = self.first_version(&escape(key), Ts::MAX)? else {
            return Ok(None);
        };
        let (_, ts) = split_version(&stored)?;
        let tombstone = is_tombstone(&value)?;
        Ok(Some((Version { ts, tombstone }, value)))
    }

    /// The bytes of a value version from [`VersionedTree::newest`] or
    /// [`VersionedTree::groups`].
    pub fn payload(&self, value: RawValue) -> Result<Vec<u8>> {
        read_payload(&self.tree, value)
    }

    /// Write a version of `key` holding `value`, committed at `ts`. A second
    /// write of the key at the same `ts` replaces the first.
    pub fn put(&self, key: &[u8], ts: Ts, value: &[u8]) -> Result<()> {
        self.tree
            .insert(&version_key(&escape(key), ts), &encode_value(value))?;
        Ok(())
    }

    /// Write a tombstone version of `key`, committed at `ts`.
    pub fn put_tombstone(&self, key: &[u8], ts: Ts) -> Result<()> {
        self.tree
            .insert(&version_key(&escape(key), ts), &[KIND_TOMBSTONE])?;
        Ok(())
    }

    /// Delete one stored version for good (vacuum). Returns whether it existed.
    pub fn remove(&self, stored_key: &[u8]) -> Result<bool> {
        self.tree.delete(stored_key)
    }

    /// The keys with `lo <= key < hi` (each bound optional) as of `ts`, and
    /// their values, in key order (descending when `reverse`).
    pub fn scan(
        &self,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        ts: Ts,
    ) -> Result<Scan<'_>> {
        let lo = lo.map(escape);
        let hi = hi.map(escape);
        let range = self.tree.range_raw(
            lo.as_deref().map_or(Bound::Unbounded, Bound::Included),
            hi.as_deref().map_or(Bound::Unbounded, Bound::Excluded),
            reverse,
        )?;
        Ok(Scan {
            tree: &self.tree,
            range,
            ts,
            reverse,
            current: Vec::new(),
            candidate: None,
            done: false,
        })
    }

    /// Number of keys that have a value as of `ts`. Reads no values.
    pub fn count(&self, ts: Ts) -> Result<u64> {
        Ok(self.count_from(None, usize::MAX, ts)?.0)
    }

    /// Part of [`VersionedTree::count`]: the keys from `from` on (`None`:
    /// from the first). Stops at the first new key after examining `budget`
    /// versions, and returns that key: pass it as `from` to go on counting.
    pub fn count_from(
        &self,
        from: Option<&[u8]>,
        budget: usize,
        ts: Ts,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        let from = from.map(escape);
        let mut count = 0;
        // The key being read; empty until the first one (an escaped key never
        // is: it ends with the terminator). `decided` once its visible
        // version, the newest one at or before `ts`, was seen.
        let mut current = Vec::new();
        let mut decided = false;
        let range = self.tree.range_raw(
            from.as_deref().map_or(Bound::Unbounded, Bound::Included),
            Bound::Unbounded,
            false,
        )?;
        for (examined, entry) in range.enumerate() {
            let (stored, value) = entry?;
            let (escaped, version_ts) = split_version(&stored)?;
            if escaped != current.as_slice() {
                if examined >= budget {
                    return Ok((count, Some(unescape(escaped)?)));
                }
                current.clear();
                current.extend_from_slice(escaped);
                decided = false;
            }
            if decided || version_ts > ts {
                continue;
            }
            decided = true;
            if !is_tombstone(&value)? {
                count += 1;
            }
        }
        Ok((count, None))
    }

    /// Every stored version, grouped by user key, in key order. `from` bounds
    /// the escaped user keys: `Included(e)` starts at `e`, `Excluded(e)` just
    /// after it.
    pub fn groups(&self, from: Bound<&[u8]>) -> Result<Groups<'_>> {
        let lo = match from {
            Bound::Unbounded => Bound::Unbounded,
            Bound::Included(escaped) => Bound::Included(escaped.to_vec()),
            // Past the stored key of its oldest possible version.
            Bound::Excluded(escaped) => Bound::Excluded(version_key(escaped, 0)),
        };
        let range = self
            .tree
            .range_raw(lo.as_ref().map(Vec::as_slice), Bound::Unbounded, false)?;
        Ok(Groups {
            range,
            pending: None,
        })
    }
}

/// The keys visible at one timestamp, from [`VersionedTree::scan`]. Yields
/// `(user key, value)`.
pub struct Scan<'t> {
    tree: &'t BTree,
    range: RawRange<'t>,
    ts: Ts,
    reverse: bool,
    /// The escaped key being decided; empty before the first one.
    current: Vec<u8>,
    /// Reverse scans: the newest version at or before `ts` seen so far for
    /// `current`.
    candidate: Option<RawValue>,
    done: bool,
}

impl Scan<'_> {
    fn emit(&self, escaped: &[u8], value: RawValue) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        if is_tombstone(&value)? {
            return Ok(None);
        }
        Ok(Some((unescape(escaped)?, read_payload(self.tree, value)?)))
    }

    /// Versions arrive newest first: skip the ones newer than `ts`; the first
    /// one left is visible, and the key's remaining versions are older.
    fn forward(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        while let Some(entry) = self.range.next() {
            let (stored, value) = entry?;
            let (escaped, ts) = split_version(&stored)?;
            if ts > self.ts || escaped == self.current.as_slice() {
                continue;
            }
            self.current.clear();
            self.current.extend_from_slice(escaped);
            if let Some(item) = self.emit(escaped, value)? {
                return Ok(Some(item));
            }
        }
        Ok(None)
    }

    /// Versions arrive oldest first: the visible one is the last at or before
    /// `ts`, known only when the key's versions end.
    fn backward(&mut self) -> Result<Option<(Vec<u8>, Vec<u8>)>> {
        loop {
            let Some(entry) = self.range.next() else {
                let Some(value) = self.candidate.take() else {
                    return Ok(None);
                };
                let escaped = std::mem::take(&mut self.current);
                return self.emit(&escaped, value);
            };
            let (stored, value) = entry?;
            let (escaped, ts) = split_version(&stored)?;
            if escaped == self.current.as_slice() {
                if ts <= self.ts {
                    self.candidate = Some(value);
                }
                continue;
            }
            let finished = self.candidate.take();
            let previous = std::mem::replace(&mut self.current, escaped.to_vec());
            if ts <= self.ts {
                self.candidate = Some(value);
            }
            if let Some(value) = finished
                && let Some(item) = self.emit(&previous, value)?
            {
                return Ok(Some(item));
            }
        }
    }
}

impl Iterator for Scan<'_> {
    type Item = Result<(Vec<u8>, Vec<u8>)>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let item = if self.reverse {
            self.backward()
        } else {
            self.forward()
        }
        .transpose();
        if !matches!(item, Some(Ok(_))) {
            self.done = true;
        }
        item
    }
}

/// Stored versions grouped by user key, from [`VersionedTree::groups`].
pub struct Groups<'t> {
    range: RawRange<'t>,
    /// The first version of the next group, already read.
    pending: Option<(Vec<u8>, StoredVersion)>,
}

impl Groups<'_> {
    fn read(&mut self) -> Result<Option<(Vec<u8>, StoredVersion)>> {
        let Some(entry) = self.range.next() else {
            return Ok(None);
        };
        let (key, value) = entry?;
        let (escaped, ts) = split_version(&key)?;
        let escaped = escaped.to_vec();
        let version = Version {
            ts,
            tombstone: is_tombstone(&value)?,
        };
        Ok(Some((
            escaped,
            StoredVersion {
                key,
                version,
                value,
            },
        )))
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
        self.next_group().transpose()
    }
}
