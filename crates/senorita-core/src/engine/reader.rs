//! Reads under one shared hold of the structure latch, at one timestamp.
//!
//! Entries are looked at where they lie in their pages, and only those that are
//! wanted are copied, one after the other into one buffer ([`Rows`]).
//!
//! Commits wait while a reader lives, so a long read runs in parts: each stops
//! at its [`Limits`] and says where the next one begins, and
//! [`Engine::read_on`] goes on with the next one.

use std::sync::RwLockReadGuard;
use std::time::{Duration, Instant};

use super::{Engine, TreeId};
use crate::error::{Error, Result};
use crate::mvcc::{Payload, Scan, Step, Ts, VersionedTree, unescape_into};
use crate::pager::CacheOnly;

/// Versions looked at between two looks at the clock.
const PAUSE: usize = 64;

/// The same for entries of an index: the record of each one is somewhere else,
/// and may have to come from the disk.
const PAUSE_BY_INDEX: usize = 8;

/// How long one reader lives at most when a read takes several
/// ([`Engine::read_on`]): a commit that comes in between waits about that long.
pub const HOLD: Duration = Duration::from_micros(500);

/// The buffer of [`Rows`] grows as any vector does up to this many bytes, and
/// from there in one step to [`LARGE_ROOM`].
///
/// For each size between the two, the allocator has pages of 4 MiB, and a thread
/// keeps those that it has used once. A long list went through three sizes: that
/// was 12 MiB for each thread that had ever read one. What is larger than 512 KiB
/// has a page of its own, which goes back at once.
const SMALL_ROOM: usize = 60 << 10;
const LARGE_ROOM: usize = 1 << 20;

/// Entries that were read, one after the other in one buffer: two vectors for
/// each of them would take longer to make than the reading.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rows {
    bytes: Vec<u8>,
    /// Where the key of each entry ends, and where its value does.
    ends: Vec<(usize, usize)>,
}

impl Rows {
    #[must_use]
    pub fn len(&self) -> usize {
        self.ends.len()
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// Bytes of all keys and values.
    #[must_use]
    pub fn size(&self) -> usize {
        self.bytes.len()
    }

    /// Bytes of memory that it has for its entries, used or not.
    #[must_use]
    pub fn room(&self) -> usize {
        self.bytes.capacity() + self.ends.capacity() * size_of::<(usize, usize)>()
    }

    /// Forgets the entries, and keeps the room for the next ones.
    pub fn clear(&mut self) {
        self.bytes.clear();
        self.ends.clear();
    }

    /// Each entry's key and value.
    pub fn iter(&self) -> impl Iterator<Item = (&[u8], &[u8])> {
        let mut start = 0;
        self.ends.iter().map(move |&(key, value)| {
            let row = (&self.bytes[start..key], &self.bytes[key..value]);
            start = value;
            row
        })
    }

    /// Adds an entry at the end.
    pub fn push(&mut self, key: Key<'_>, value: &[u8]) -> Result<()> {
        let needed = self.bytes.len() + key.len() + value.len();
        if needed > self.bytes.capacity() {
            let mut room = needed.max(2 * self.bytes.capacity());
            if room > SMALL_ROOM {
                room = room.max(LARGE_ROOM);
            }
            self.bytes.reserve_exact(room - self.bytes.len());
        }
        key.append_to(&mut self.bytes)?;
        let key = self.bytes.len();
        self.bytes.extend_from_slice(value);
        self.ends.push((key, self.bytes.len()));
        Ok(())
    }

    /// The entries as pairs.
    #[must_use]
    pub fn to_vec(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.iter().map(|(k, v)| (k.to_vec(), v.to_vec())).collect()
    }
}

/// The key of an entry as the reader comes by it.
#[derive(Clone, Copy, Debug)]
pub enum Key<'a> {
    /// As it is in the tree. Whoever wants to know it has to make it.
    Escaped(&'a [u8]),
    Plain(&'a [u8]),
}

impl Key<'_> {
    /// How long it is, or a little more.
    const fn len(self) -> usize {
        match self {
            Key::Escaped(key) | Key::Plain(key) => key.len(),
        }
    }

    /// Adds the key to `out`.
    pub fn append_to(self, out: &mut Vec<u8>) -> Result<()> {
        match self {
            Key::Escaped(key) => unescape_into(key, out),
            Key::Plain(key) => {
                out.extend_from_slice(key);
                Ok(())
            }
        }
    }
}

/// What a read goes through: the entries of `tree` with `lo <= key < hi` (each
/// bound optional), in key order, or against it if `reverse`.
#[derive(Clone, Copy, Debug, Default)]
pub struct Span<'a> {
    pub tree: TreeId,
    pub lo: Option<&'a [u8]>,
    pub hi: Option<&'a [u8]>,
    pub reverse: bool,
    /// `tree` is an index: the value of each of its entries is the key of a
    /// record in this tree. The read goes through these records instead.
    pub records: Option<TreeId>,
    /// As of when; `None`: the newest visible commit.
    pub ts: Option<Ts>,
}

impl<'a> Span<'a> {
    /// What is left of it if the rest begins there ([`Reader::read`]); `None`:
    /// all of it.
    #[must_use]
    pub fn rest_from(mut self, rest: Option<&'a [u8]>) -> Self {
        if rest.is_some() {
            if self.reverse {
                self.hi = rest;
            } else {
                self.lo = rest;
            }
        }
        self
    }
}

/// What a read does with an entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Want {
    /// Pass over it.
    No,
    /// Copy it.
    Copy,
    /// Count it, and copy nothing.
    Count,
}

/// What was found so far, in one part of a read after the other.
#[derive(Clone, Debug, Default)]
pub struct Found {
    /// The entries that were copied.
    pub rows: Rows,
    /// How many were wanted: copied, or only counted.
    pub wanted: usize,
    /// How many versions it looked at, about.
    pub looked: usize,
}

/// How far a read goes at most. It gets one step further in any case.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// Entries that were wanted.
    pub rows: usize,
    /// Bytes of those that were copied: it stops with the one that reaches them.
    pub bytes: usize,
    /// Versions looked at, wanted or not.
    pub versions: usize,
    /// Looked at now and then: it can take a few microseconds longer, or as
    /// long as it takes to read one large value.
    pub time: Duration,
}

impl Limits {
    pub const NONE: Self = Self {
        rows: usize::MAX,
        bytes: usize::MAX,
        versions: usize::MAX,
        time: Duration::MAX,
    };

    /// Whether what was found reaches one of them; the time is not among it.
    fn reached(&self, found: &Found) -> bool {
        found.wanted >= self.rows
            || found.rows.size() >= self.bytes
            || found.looked >= self.versions
    }
}

/// Reads under one shared hold of the structure latch: no commit, vacuum or
/// checkpoint changes pages while it lives. Get one from [`Engine::reader`]
/// or [`Engine::try_reader`], and drop it soon: commits wait for it.
pub struct Reader<'a> {
    pub(super) engine: &'a Engine,
    pub(super) _latch: RwLockReadGuard<'a, ()>,
    /// It does not wait for the disk either: see [`Error::NotInCache`].
    pub(super) _cached: Option<CacheOnly>,
}

impl Reader<'_> {
    /// `tree` as it is at `ts`, and that timestamp; no tree if there was none.
    fn tree(&self, tree: TreeId, ts: Option<Ts>) -> Result<(Option<VersionedTree>, Ts)> {
        let engine = self.engine;
        let ts = engine.read_ts(ts)?;
        let root = engine.root_at(tree, ts)?;
        Ok((root.map(|root| engine.tree(root)).transpose()?, ts))
    }

    /// The value of `key` in `tree`.
    pub fn get(&self, tree: TreeId, key: &[u8], ts: Option<Ts>) -> Result<Option<Vec<u8>>> {
        match self.tree(tree, ts)? {
            (Some(tree), ts) => tree.get(key, ts),
            (None, _) => Ok(None),
        }
    }

    /// Go through the entries of `span`, and show each one to `want`, its key and
    /// its value, where it lies: what that says is done with it, and added to
    /// `found`.
    ///
    /// Stops at one of the `limits`, which count what `found` holds already, and
    /// returns where the rest of the range begins: the `lo` of the next read, or
    /// its `hi` if it goes backwards. `None`: that was all of it. There can be a
    /// rest with nothing in it.
    ///
    /// [`Error::NotInCache`] says it, too: `found` has what came before the page
    /// that is missing. `None` there means that all of the range is left.
    pub fn read(
        &self,
        span: &Span<'_>,
        limits: &Limits,
        found: &mut Found,
        mut want: impl FnMut(Key<'_>, &[u8]) -> Want,
    ) -> Result<Option<Vec<u8>>> {
        let (Some(tree), ts) = self.tree(span.tree, span.ts)? else {
            return Ok(None);
        };
        let records = match span.records {
            Some(records) => match self.tree(records, Some(ts))? {
                (Some(records), _) => Some(records),
                (None, _) => return Ok(None),
            },
            None => None,
        };
        let started = Instant::now();
        let pause = match records {
            Some(_) => PAUSE_BY_INDEX,
            None => PAUSE,
        }
        .min(limits.versions.saturating_sub(found.looked));
        let mut scan = tree
            .scan(span.lo, span.hi, span.reverse, ts)?
            .pausing(pause);
        loop {
            let step = match scan.advance() {
                Err(Error::NotInCache(_)) => return Err(Error::NotInCache(scan.rest()?)),
                step => step?,
            };
            match step {
                Step::Entry => {}
                Step::Pause => {
                    found.looked += pause;
                    if limits.reached(found) || started.elapsed() >= limits.time {
                        return scan.rest();
                    }
                    continue;
                }
                Step::End => return Ok(None),
            }
            let mut take = |key: Key<'_>, value: &[u8]| {
                let wanted = want(key, value);
                if wanted == Want::Copy {
                    found.rows.push(key, value)?;
                }
                found.wanted += usize::from(wanted != Want::No);
                Result::Ok(wanted != Want::No)
            };
            let shown = with_value(&scan, |escaped, value, large| match &records {
                None => Ok((take(Key::Escaped(escaped), value)?, large)),
                Some(records) => {
                    let record = records.with_value(value, ts, |record, large| {
                        Ok((take(Key::Plain(value), record)?, large))
                    })?;
                    // In a snapshot, every entry of an index has its record.
                    Ok(record.unwrap_or((false, large)))
                }
            });
            let (taken, large) = match shown {
                Err(Error::NotInCache(_)) => {
                    return Err(Error::NotInCache(Some(scan.rest_with_entry()?)));
                }
                shown => shown?,
            };
            // A large value takes as long to read as thousands of small ones.
            if taken && limits.reached(found) || large && started.elapsed() >= limits.time {
                return scan.rest();
            }
        }
    }

    /// Entries with `lo <= key < hi` (each bound optional), at most `limit`
    /// of them.
    pub fn scan(
        &self,
        tree: TreeId,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        limit: Option<usize>,
        ts: Option<Ts>,
    ) -> Result<Rows> {
        let mut found = Found::default();
        let limits = Limits {
            rows: limit.unwrap_or(usize::MAX),
            ..Limits::NONE
        };
        if limits.rows > 0 {
            let span = Span {
                tree,
                lo,
                hi,
                reverse,
                records: None,
                ts,
            };
            self.read(&span, &limits, &mut found, |_, _| Want::Copy)?;
        }
        Ok(found.rows)
    }

    /// Several point reads at one timestamp, in the order of `keys`. Stops
    /// once the values read hold `max_bytes`, after `time`, or where it would
    /// have to wait for the disk ([`Engine::try_reader`]), but not before it has
    /// read one: the result then covers only the first keys.
    pub fn get_many(
        &self,
        tree: TreeId,
        keys: &[Vec<u8>],
        max_bytes: usize,
        time: Duration,
        ts: Option<Ts>,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let (Some(tree), ts) = self.tree(tree, ts)? else {
            return Ok(vec![None; keys.len()]);
        };
        let started = Instant::now();
        let mut values = Vec::new();
        let mut bytes = 0;
        for key in keys {
            let value = match tree.get(key, ts) {
                Err(Error::NotInCache(_)) if !values.is_empty() => break,
                value => value?,
            };
            bytes += value.as_ref().map_or(0, Vec::len);
            values.push(value);
            let looked_at = values.len().is_multiple_of(PAUSE_BY_INDEX);
            if bytes >= max_bytes || looked_at && started.elapsed() >= time {
                break;
            }
        }
        Ok(values)
    }

    /// Number of keys in `tree`. Walks every version, reading no values.
    pub fn count(&self, tree: TreeId, ts: Option<Ts>) -> Result<u64> {
        match self.tree(tree, ts)? {
            (Some(tree), ts) => tree.count(ts),
            (None, _) => Ok(0),
        }
    }

    /// Part of [`Reader::count`]: the keys from `from` on, and before `to`,
    /// until about `budget` versions were examined. Also returns the key to go
    /// on from, or `None` at the end.
    ///
    /// Counting a big tree takes long, and commits wait while a reader lives:
    /// count it in slices, each with a reader from [`Engine::next_reader`], at
    /// one registered `ts`.
    pub fn count_from(
        &self,
        tree: TreeId,
        from: Option<&[u8]>,
        to: Option<&[u8]>,
        budget: usize,
        ts: Option<Ts>,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        match self.tree(tree, ts)? {
            (Some(tree), ts) => tree.count_from(from, to, budget, ts),
            (None, _) => Ok((0, None)),
        }
    }
}

impl Engine {
    /// [`Reader::get_many`] in parts, each with a reader of its own, which lives
    /// for [`HOLD`] at most: `ts` must be a snapshot's, unless the keys are few.
    pub fn get_many(
        &self,
        tree: TreeId,
        keys: &[Vec<u8>],
        max_bytes: usize,
        time: Duration,
        ts: Option<Ts>,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let started = Instant::now();
        let mut values: Vec<Option<Vec<u8>>> = Vec::with_capacity(keys.len());
        let mut left = max_bytes;
        while values.len() < keys.len() {
            let keys = &keys[values.len()..];
            let part = self
                .next_reader()
                .get_many(tree, keys, left, HOLD.min(time), ts)?;
            let bytes: usize = part.iter().flatten().map(Vec::len).sum();
            values.extend(part);
            left = left.saturating_sub(bytes);
            if left == 0 || started.elapsed() >= time {
                break;
            }
        }
        Ok(values)
    }

    /// [`Reader::read`] on and on, until the end of the range or one of the
    /// `limits`: each part with a reader of its own, which lives for [`HOLD`] at
    /// most. Commits get in between them, so `span.ts` must be a snapshot's.
    pub fn read_on(
        &self,
        span: &Span<'_>,
        limits: &Limits,
        found: &mut Found,
        mut want: impl FnMut(Key<'_>, &[u8]) -> Want,
    ) -> Result<Option<Vec<u8>>> {
        let started = Instant::now();
        let mut rest: Option<Vec<u8>> = None;
        loop {
            let part = span.rest_from(rest.as_deref());
            let left = limits.time.saturating_sub(started.elapsed());
            let hold = Limits {
                time: left.min(HOLD),
                ..*limits
            };
            rest = self.next_reader().read(&part, &hold, found, &mut want)?;
            if rest.is_none() || limits.reached(found) || started.elapsed() >= limits.time {
                return Ok(rest);
            }
        }
    }
}

/// Hand the entry that a scan is at to `read`: its escaped key, its value,
/// where it lies in its leaf, or read from its overflow chain, and whether it
/// is in such a chain.
fn with_value<R>(scan: &Scan<'_>, read: impl FnOnce(&[u8], &[u8], bool) -> Result<R>) -> Result<R> {
    match scan.entry()? {
        (escaped, Payload::Bytes(value)) => read(escaped, value, false),
        (escaped, Payload::Chain { len, first }) => {
            read(escaped, &scan.read_chain(len, first)?, true)
        }
        (_, Payload::Tombstone) => unreachable!("a scan passes over deleted keys"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_pass_over_the_sizes_that_a_thread_would_keep() {
        for size in [0, 40, 300, 5_000, 40_000, 70_000, 600_000, 1_500_000] {
            let (mut rows, mut sizes) = (Rows::default(), Vec::new());
            let value = vec![7; size];
            for i in 0u32.. {
                rows.push(Key::Plain(&i.to_be_bytes()), &value).unwrap();
                let room = rows.bytes.capacity();
                assert!(room <= SMALL_ROOM || room >= LARGE_ROOM, "{size}: {room}");
                assert!(room <= LARGE_ROOM.max(2 * rows.size()), "{size}: {room}");
                if sizes.last() != Some(&room) {
                    sizes.push(room);
                }
                if rows.size() > 3 * LARGE_ROOM {
                    break;
                }
            }
            assert!(sizes.len() < 20, "it grows by leaps: {sizes:?}");
            assert!(rows.iter().all(|(key, v)| key.len() == 4 && v == value));

            let (room, held) = (rows.room(), rows.size());
            assert!(room >= held + 16 * rows.len());
            rows.clear();
            assert!(rows.is_empty() && rows.size() == 0 && rows.room() == room);
            assert_eq!(rows.iter().count(), 0);
        }
    }
}
