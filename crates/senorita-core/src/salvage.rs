//! Reading what is left of a damaged cluster (M5 design, section 5.4).
//!
//! Opening a cluster needs its meta pages, its log and the inner pages of its
//! trees. This needs none of them. It looks at every page there is, in the
//! data file and in the log, takes the newest valid copy of each, and sorts
//! the leaves by the tree that they name as their owner. Nothing is written to
//! the data file or the log.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::iter::Peekable;
use std::path::Path;
use std::sync::Arc;
use std::vec::IntoIter;

use crate::btree::raw::{Cells, OVERFLOW_HEADER, Value};
use crate::crypto::KeyRing;
use crate::engine::{
    DIRECTORY_OWNER, DIRECTORY_SLOT, KeyOptions, LOCK_FILE, TreeId, keys, owner_of,
};
use crate::error::{Error, Result};
use crate::mvcc;
use crate::pager::page::{self, MAX_PAGE_SIZE, MIN_PAGE_SIZE};
use crate::pager::{
    FIRST_DATA_PAGE, HEADER_SIZE, Lsn, PageId, PageType, Pager, TRAILER_SIZE, delta,
};
use crate::store::{self, DATA_FILE, PageChange, WAL_DIR};
use crate::vfs::{OpenMode, Vfs, VfsFile, VfsLock, read_file};
use crate::wal;

/// What [`Salvage::open`] found.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Found {
    /// Pages looked at, and those without any valid copy.
    pub pages: u64,
    pub damaged_pages: u64,
    /// Leaves with entries whose tree could not be found out.
    pub unknown_leaves: u64,
    /// Commits read from the log, and places where something in it was
    /// damaged or is missing.
    pub log_records: u64,
    pub log_gaps: u64,
    /// Bytes at the end of the log that cannot be read: a commit that a crash
    /// cut off while it was written, or damage. Either way, it is not here.
    pub log_tail: u64,
}

/// What one segment of the log held ([`Salvage::read_segment`]).
struct SegmentRead {
    /// Its first LSN, if its header or its first record says so.
    first: Option<Lsn>,
    /// The LSN just past the last record that could be read.
    end: Lsn,
    /// Bytes behind that record that are not zero.
    unreadable: u64,
}

/// Entries of a tree, from [`Salvage::rows`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rescued {
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
    /// Keys whose value could not be read.
    pub lost: u64,
    /// Keys of `rows` whose value may be older than it was, or deleted since:
    /// the first key of a leaf whose leaf before is damaged. A key's newer
    /// versions come before its older ones, so they may have been there.
    pub unsure: Vec<Vec<u8>>,
    /// There are no more.
    pub done: bool,
}

/// The newest valid copy of every page.
struct Pages {
    file: Option<Box<dyn VfsFile>>,
    size: usize,
    keys: Arc<KeyRing>,
    /// From the log: the changes of each page since its newest whole image,
    /// with the LSNs of their records.
    logged: HashMap<PageId, Vec<(Lsn, PageChange)>>,
    count: u64,
}

impl Pages {
    /// The page size, as the whole images in the log tell it.
    fn logged_page_size(&self) -> Option<usize> {
        let valid =
            |size: &usize| size.is_power_of_two() && (MIN_PAGE_SIZE..=MAX_PAGE_SIZE).contains(size);
        let mut changes = self.logged.values().flatten();
        changes.find_map(|(_, change)| match change {
            PageChange::Whole(packed) => store::image_size(packed).filter(valid),
            PageChange::Delta { .. } => None,
        })
    }

    fn read(&self, id: PageId) -> Option<Vec<u8>> {
        let on_disk = self.file.as_ref().and_then(|file| {
            let mut buf = vec![0; self.size];
            file.read_exact_at(&mut buf, id * self.size as u64).ok()?;
            page::open(&mut buf, id, &self.keys).ok()?;
            Some(buf)
        });
        let Some(changes) = self.logged.get(&id) else {
            return on_disk;
        };
        // The newer copy: the log's, unless the data file's is as new.
        let logged = self.rebuild(changes, on_disk.as_deref());
        match (on_disk, logged) {
            (Some(page), Some(logged)) if page::lsn(&page) >= page::lsn(&logged) => Some(page),
            (page, logged) => logged.or(page),
        }
    }

    /// The page as the log makes it, as replay would: its newest whole image,
    /// then each change after it, as long as each finds the version that it
    /// was made to. Without a whole image, the changes may start from the data
    /// file's copy, if that is what the first was made to.
    fn rebuild(&self, changes: &[(Lsn, PageChange)], on_disk: Option<&[u8]>) -> Option<Vec<u8>> {
        let whole = changes
            .iter()
            .rposition(|(_, change)| matches!(change, PageChange::Whole(_)));
        let mut page = match whole.map(|i| &changes[i]) {
            Some((lsn, PageChange::Whole(packed))) => {
                let mut page = store::unpack_image(packed, self.size, *lsn).ok()?;
                page::set_lsn(&mut page, *lsn);
                page
            }
            _ => on_disk?.to_vec(),
        };
        for (lsn, change) in &changes[whole.map_or(0, |i| i + 1)..] {
            let PageChange::Delta { base_crc, runs } = change else {
                break;
            };
            if delta::base_crc(&page) != *base_crc || delta::patch(&mut page, runs).is_none() {
                break; // a change of the log is missing: keep what was made
            }
            page::set_lsn(&mut page, *lsn);
        }
        Some(page)
    }
}

fn body(page: &[u8]) -> &[u8] {
    &page[HEADER_SIZE..page.len() - TRAILER_SIZE]
}

/// A leaf as the scan found it.
struct Leaf {
    first: Vec<u8>,
    prev: PageId,
    next: PageId,
}

/// A leaf of a tree: its first stored key, its page, and whether the leaf
/// before it is damaged.
type Sorted = (Vec<u8>, PageId, bool);

/// A walk over the entries of one tree.
struct Walk {
    leaves: Peekable<IntoIter<Sorted>>,
    /// Entries of the leaves opened so far, by their stored key.
    pending: BTreeMap<Vec<u8>, Value>,
    /// The escaped key whose newest version was seen last.
    decided: Option<Vec<u8>>,
    /// Escaped keys whose newer versions may have been on a damaged leaf.
    unsure: HashSet<Vec<u8>>,
}

/// A damaged cluster, opened for reading.
pub struct Salvage {
    pages: Pages,
    leaves: BTreeMap<TreeId, Vec<Sorted>>,
    /// Trees with a leaf that cannot be read, as far as those beside it say.
    torn: HashSet<TreeId>,
    found: Found,
    walk: Option<Walk>,
    _lock: Box<dyn VfsLock>,
}

impl std::fmt::Debug for Salvage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Salvage")
            .field("found", &self.found)
            .finish_non_exhaustive()
    }
}

/// The page size at which most of some pages of the file are valid.
fn guess_page_size(file: &dyn VfsFile) -> Option<usize> {
    let length = file.size().ok()?;
    let mut best = None;
    let mut size = MIN_PAGE_SIZE;
    while size <= MAX_PAGE_SIZE {
        let count = length / size as u64;
        let step = (count / 200).max(1);
        let mut buf = vec![0; size];
        let valid = (0..count)
            .step_by(usize::try_from(step).unwrap_or(usize::MAX))
            .filter(|id| {
                file.read_exact_at(&mut buf, id * size as u64).is_ok()
                    && page::check_crc(&buf, *id).is_ok()
            })
            .count();
        if valid > best.map_or(0, |(valid, _)| valid) {
            best = Some((valid, size));
        }
        size *= 2;
    }
    best.map(|(_, size)| size)
}

impl Salvage {
    /// Look at everything in `dir`. `key` is needed if the cluster is
    /// encrypted.
    pub fn open(vfs: &dyn Vfs, dir: &Path, owner: &str, key: Option<&KeyOptions>) -> Result<Self> {
        let lock = vfs.try_lock(&dir.join(LOCK_FILE), owner)?;
        let keys = keys::unlock(vfs, dir, true, MIN_PAGE_SIZE, key)?;
        let ring = KeyRing::new(keys.as_ref());
        let data = dir.join(DATA_FILE);
        let file = if vfs.exists(&data)? {
            Some(vfs.open(&data, OpenMode::Open)?)
        } else {
            None
        };
        let meta = file
            .as_ref()
            .and_then(|file| Pager::probe(file.as_ref(), &ring));
        let mut salvage = Self {
            pages: Pages {
                file,
                size: 0, // below
                keys: ring,
                logged: HashMap::new(),
                count: 0,
            },
            leaves: BTreeMap::new(),
            torn: HashSet::new(),
            found: Found::default(),
            walk: None,
            _lock: lock,
        };
        salvage.read_log(vfs, &dir.join(WAL_DIR))?;
        let pages = &salvage.pages;
        let size = keys
            .as_ref()
            .map(crate::crypto::Keys::page_size)
            .or(meta.map(|(size, _)| size))
            .or_else(|| pages.logged_page_size())
            .or_else(|| guess_page_size(pages.file.as_deref()?))
            .ok_or_else(|| {
                Error::Corruption(format!("nothing in {} can be read", dir.display()))
            })?;
        salvage.pages.size = size;
        let on_disk = match &salvage.pages.file {
            Some(file) => file.size()?.div_ceil(size as u64),
            None => 0,
        };
        let logged = salvage.pages.logged.keys().max().map_or(0, |id| id + 1);
        salvage.pages.count = on_disk.max(logged);
        salvage.sort_leaves(meta.map(|(_, roots)| roots[DIRECTORY_SLOT]));
        Ok(salvage)
    }

    #[must_use]
    pub fn found(&self) -> Found {
        self.found
    }

    /// The trees that have leaves with entries.
    #[must_use]
    pub fn trees(&self) -> Vec<TreeId> {
        self.leaves.keys().copied().collect()
    }

    /// Whether a leaf of `tree` is missing, and with it what was in it. The
    /// leaves beside it say so: nothing tells of the only leaf of a tree.
    #[must_use]
    pub fn is_torn(&self, tree: TreeId) -> bool {
        self.torn.contains(&tree)
    }

    /// Take the newest image of every page from the log.
    fn read_log(&mut self, vfs: &dyn Vfs, dir: &Path) -> Result<()> {
        if !vfs.exists(dir)? {
            return Ok(());
        }
        let mut segments: Vec<(u64, String)> = vfs
            .list_dir(dir)?
            .into_iter()
            .filter_map(|name| Some((wal::parse_segment_name(&name)?, name)))
            .collect();
        segments.sort_unstable();
        // Where the segment before ended, unless it ended in damage.
        let mut reached = None;
        for (n, (_, name)) in segments.iter().enumerate() {
            let Ok(bytes) = read_file(vfs, &dir.join(name)) else {
                self.found.log_gaps += 1;
                reached = None;
                continue;
            };
            let read = self.read_segment(&bytes);
            if reached.is_some_and(|end| read.first.is_some_and(|first| first != end)) {
                self.found.log_gaps += 1; // a segment in between is missing
            }
            reached = Some(read.end);
            if read.unreadable == 0 {
                continue;
            }
            if n + 1 == segments.len() {
                self.found.log_tail = read.unreadable;
            } else {
                // A segment is begun only once the one before is complete and
                // durable, so this is damage.
                self.found.log_gaps += 1;
                reached = None;
            }
        }
        Ok(())
    }

    fn read_segment(&mut self, bytes: &[u8]) -> SegmentRead {
        let start = wal::SEGMENT_HEADER;
        let lsn_at = |pos: usize| -> Lsn {
            bytes
                .get(pos + 8..pos + 16)
                .map_or(0, |b| u64::from_le_bytes(b.try_into().expect("8 bytes")))
        };
        let header = bytes
            .get(..start)
            .and_then(|h| wal::parse_segment_header(h).ok().flatten());
        // Every record says where it is, so the first one will do.
        let first = header.map_or_else(|| lsn_at(start), |(_, first)| first);
        let expect = |pos: usize| first.wrapping_add((pos - start) as u64);
        let length = |pos: usize| {
            (lsn_at(pos) == expect(pos))
                .then(|| wal::record_length(bytes.get(pos..)?, expect(pos)))
                .flatten()
        };
        let known = header.is_some() || length(start).is_some();
        let mut pos = start;
        let mut end = start;
        loop {
            if let Some(length) = length(pos) {
                if self.take_images(&bytes[pos..pos + length]).is_ok() {
                    self.found.log_records += 1;
                } else {
                    self.found.log_gaps += 1;
                }
                pos += length;
                end = pos;
                continue;
            }
            // Damaged, or the end. Is there anything behind it?
            let last = bytes.len().saturating_sub(wal::RECORD_HEADER);
            let Some(next) = (pos + 1..last).find(|&pos| length(pos).is_some()) else {
                break;
            };
            self.found.log_gaps += 1;
            pos = next;
        }
        let rest = bytes.get(end..).unwrap_or_default();
        SegmentRead {
            first: known.then_some(first),
            end: expect(end),
            unreadable: rest.iter().filter(|&&b| b != 0).count() as u64,
        }
    }

    fn take_images(&mut self, stored: &[u8]) -> Result<()> {
        let record = wal::open_stored(stored, &self.pages.keys)?;
        for (id, change) in store::page_changes(&record)? {
            let changes = self.pages.logged.entry(id).or_default();
            if changes.iter().any(|(lsn, _)| *lsn == record.lsn) {
                continue; // the same record again
            }
            let whole = matches!(change, PageChange::Whole(_));
            changes.push((record.lsn, change));
            changes.sort_by_key(|(lsn, _)| *lsn);
            if whole {
                // What came before the newest whole image changes nothing.
                let newest = changes
                    .iter()
                    .rposition(|(_, change)| matches!(change, PageChange::Whole(_)))
                    .unwrap_or_default();
                changes.drain(..newest);
            }
        }
        Ok(())
    }

    /// Look at every page, and find out which tree each leaf belongs to.
    fn sort_leaves(&mut self, directory: Option<PageId>) {
        let mut leaves: HashMap<PageId, Leaf> = HashMap::new();
        // Every leaf that can be read, also an empty one, and the owner it names.
        let mut readable: HashMap<PageId, u64> = HashMap::new();
        let mut owners: HashMap<PageId, u64> = HashMap::new();
        let mut children: HashMap<PageId, Vec<PageId>> = HashMap::new();
        for id in FIRST_DATA_PAGE..self.pages.count {
            self.found.pages += 1;
            let Some(page) = self.pages.read(id) else {
                self.found.damaged_pages += 1;
                continue;
            };
            let kind = page::page_type(&page);
            let Ok(cells) = Cells::new(body(&page), id) else {
                continue;
            };
            if kind == Some(PageType::BTreeInternal) {
                let mut below: Vec<_> = (0..cells.len())
                    .filter_map(|i| cells.internal(i).ok().map(|(_, child)| child))
                    .collect();
                below.push(cells.link());
                children.insert(id, below);
            } else if kind == Some(PageType::BTreeLeaf) {
                if cells.len() == 0 {
                    readable.insert(id, page::owner(&page));
                    continue;
                }
                let Ok(first) = cells.leaf_key(0) else {
                    self.found.damaged_pages += 1;
                    continue;
                };
                readable.insert(id, page::owner(&page));
                leaves.insert(
                    id,
                    Leaf {
                        first: first.to_vec(),
                        next: cells.link(),
                        prev: page::read_u64(body(&page), 16),
                    },
                );
                if page::owner(&page) != 0 {
                    owners.insert(id, page::owner(&page));
                }
            }
        }
        // Leaves from before M5 do not name their tree. Come down to them from
        // the roots, as far as the inner pages are there.
        let reach = |from: PageId, owner: u64, owners: &mut HashMap<PageId, u64>| {
            let mut stack = vec![from];
            let mut seen = HashSet::new();
            while let Some(id) = stack.pop() {
                if !seen.insert(id) {
                    continue;
                }
                if leaves.contains_key(&id) {
                    owners.entry(id).or_insert(owner);
                }
                stack.extend(children.get(&id).into_iter().flatten());
            }
        };
        if let Some(root) = directory {
            reach(root, DIRECTORY_OWNER, &mut owners);
        }
        // A leaf beside one that names `owner` is damaged, or now belongs to
        // another tree.
        let missing = |near: PageId, owner: u64| {
            near != 0
                && readable
                    .get(&near)
                    .is_none_or(|&other| other != 0 && owner != 0 && other != owner)
        };
        // A key's newer versions come before its older ones, so those of the
        // first key of a leaf may be on the leaf before it.
        let cut_off = |leaf: &Leaf, owner: u64| missing(leaf.prev, owner);
        let mut dropped = HashSet::new();
        let mut newest: BTreeMap<TreeId, (mvcc::Ts, bool)> = BTreeMap::new();
        let of_directory: Vec<PageId> = owners
            .iter()
            .filter(|&(_, &owner)| owner == DIRECTORY_OWNER)
            .map(|(&id, _)| id)
            .collect();
        for id in of_directory {
            let cut = leaves
                .get(&id)
                .is_some_and(|leaf| cut_off(leaf, DIRECTORY_OWNER));
            let entries = self.directory_entries(id);
            let first = entries.first().map(|(tree, _, _)| *tree);
            for (tree, ts, root) in entries {
                if let Some(root) = root {
                    reach(root, owner_of(tree), &mut owners);
                }
                if cut && Some(tree) == first {
                    // Whether it was dropped since is not known: keep it.
                    continue;
                }
                let known = newest.entry(tree).or_insert((ts, root.is_none()));
                if ts >= known.0 {
                    *known = (ts, root.is_none());
                }
            }
        }
        dropped.extend(
            newest
                .iter()
                .filter(|(_, (_, gone))| *gone)
                .map(|(t, _)| *t),
        );
        // Neighbours belong to the same tree.
        let mut known: Vec<PageId> = owners.keys().copied().collect();
        while let Some(id) = known.pop() {
            let (Some(leaf), Some(&owner)) = (leaves.get(&id), owners.get(&id)) else {
                continue;
            };
            for near in [leaf.prev, leaf.next] {
                if leaves.contains_key(&near) && !owners.contains_key(&near) {
                    owners.insert(near, owner);
                    known.push(near);
                }
            }
        }
        for (id, leaf) in leaves {
            match owners.get(&id) {
                None => self.found.unknown_leaves += 1,
                Some(&DIRECTORY_OWNER) => {}
                Some(owner) => {
                    let tree = owner - owner_of(0);
                    if !dropped.contains(&tree) {
                        let cut = cut_off(&leaf, readable[&id]);
                        if cut || missing(leaf.next, readable[&id]) {
                            self.torn.insert(tree);
                        }
                        let of_tree = self.leaves.entry(tree).or_default();
                        of_tree.push((leaf.first, id, cut));
                    }
                }
            }
        }
        for leaves in self.leaves.values_mut() {
            leaves.sort_unstable();
        }
    }

    /// What a leaf of the directory says: the tree, when that version was
    /// written, and its root (`None`: it was dropped).
    fn directory_entries(&self, id: PageId) -> Vec<(TreeId, mvcc::Ts, Option<PageId>)> {
        let mut out = Vec::new();
        for (stored, value) in self.entries(id) {
            let entry = mvcc::split_version(&stored).ok().and_then(|(key, ts)| {
                let key: [u8; 8] = mvcc::unescape(key).ok()?.try_into().ok()?;
                let root = match self.value(&value)? {
                    Some(root) => Some(PageId::from_le_bytes(root.try_into().ok()?)),
                    None => None,
                };
                Some((TreeId::from_be_bytes(key), ts, root))
            });
            out.extend(entry);
        }
        out
    }

    /// The entries of a leaf, as far as they can be read.
    fn entries(&self, id: PageId) -> Vec<(Vec<u8>, Value)> {
        let Some(page) = self.pages.read(id) else {
            return Vec::new();
        };
        let Ok(cells) = Cells::new(body(&page), id) else {
            return Vec::new();
        };
        (0..cells.len())
            .filter_map(|i| cells.leaf(i).ok())
            .map(|(key, value)| (key.to_vec(), value.to_value()))
            .collect()
    }

    /// The value of a version: `Some(None)` for a tombstone, `None` if it
    /// cannot be read.
    fn value(&self, value: &Value) -> Option<Option<Vec<u8>>> {
        let bytes = match value {
            Value::Inline(bytes) => bytes.clone(),
            Value::Overflow { len, first } => {
                let mut bytes = Vec::new();
                let mut id = *first;
                while id != 0 && bytes.len() < *len as usize {
                    let page = self.pages.read(id)?;
                    if page::page_type(&page) != Some(PageType::Overflow) {
                        return None;
                    }
                    let body = body(&page);
                    let length = page::read_u32(body, 8) as usize;
                    bytes.extend_from_slice(body.get(OVERFLOW_HEADER..)?.get(..length)?);
                    if length == 0 {
                        return None; // it would go on for ever
                    }
                    id = page::read_u64(body, 0);
                }
                if bytes.len() != *len as usize || id != 0 {
                    return None;
                }
                bytes
            }
        };
        match bytes.split_first() {
            Some((0, value)) => Some(Some(value.to_vec())),
            Some((1, [])) => Some(None),
            _ => None,
        }
    }

    /// Start to read the entries of `tree`: call [`Salvage::rows`] until it is
    /// done.
    pub fn start(&mut self, tree: TreeId) {
        let leaves = self.leaves.get(&tree).cloned().unwrap_or_default();
        self.walk = Some(Walk {
            leaves: leaves.into_iter().peekable(),
            pending: BTreeMap::new(),
            decided: None,
            unsure: HashSet::new(),
        });
    }

    /// The next entries in key order, each in its newest version: about
    /// `limit` of them, or `max_bytes`.
    pub fn rows(&mut self, limit: usize, max_bytes: usize) -> Rescued {
        let mut out = Rescued::default();
        let Some(mut walk) = self.walk.take() else {
            out.done = true;
            return out;
        };
        let mut bytes = 0;
        while out.rows.len() < limit && bytes < max_bytes {
            // Open every leaf that may hold the lowest key. Normally that is
            // the next one, but an old copy of a leaf can overlap a newer one.
            while let Some((first, id, cut_off)) = walk.leaves.peek() {
                let lowest = walk.pending.first_key_value().map(|(key, _)| key);
                if lowest.is_some_and(|lowest| first > lowest) {
                    break;
                }
                let entries = self.entries(*id);
                if *cut_off
                    && let Some((stored, _)) = entries.first()
                    && let Ok((escaped, _)) = mvcc::split_version(stored)
                {
                    walk.unsure.insert(escaped.to_vec());
                }
                for (key, value) in entries {
                    walk.pending.entry(key).or_insert(value);
                }
                walk.leaves.next();
            }
            let Some((stored, value)) = walk.pending.pop_first() else {
                out.done = true;
                return out;
            };
            let Ok((escaped, _)) = mvcc::split_version(&stored) else {
                out.lost += 1;
                continue;
            };
            if walk.decided.as_deref() == Some(escaped) {
                continue; // an older version
            }
            walk.decided = Some(escaped.to_vec());
            match (mvcc::unescape(escaped), self.value(&value)) {
                (Ok(key), Some(Some(value))) => {
                    bytes += key.len() + value.len();
                    if walk.unsure.contains(escaped) {
                        out.unsure.push(key.clone());
                    }
                    out.rows.push((key, value));
                }
                (Ok(_), Some(None)) => {} // deleted
                _ => out.lost += 1,
            }
        }
        self.walk = Some(walk);
        out
    }
}

#[cfg(test)]
#[path = "salvage_tests.rs"]
mod tests;
