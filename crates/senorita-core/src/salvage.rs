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
use crate::pager::{FIRST_DATA_PAGE, HEADER_SIZE, Lsn, PageId, PageType, Pager, TRAILER_SIZE};
use crate::store::{self, DATA_FILE, WAL_DIR};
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
    /// damaged.
    pub log_records: u64,
    pub log_gaps: u64,
}

/// Entries of a tree, from [`Salvage::rows`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Rescued {
    pub rows: Vec<(Vec<u8>, Vec<u8>)>,
    /// Keys whose value could not be read.
    pub lost: u64,
    /// There are no more.
    pub done: bool,
}

/// The newest valid copy of every page.
struct Pages {
    file: Option<Box<dyn VfsFile>>,
    size: usize,
    keys: Arc<KeyRing>,
    /// From the log: the LSN of the newest image, and the image, still packed.
    logged: HashMap<PageId, (Lsn, Vec<u8>)>,
    count: u64,
}

impl Pages {
    fn read(&self, id: PageId) -> Option<Vec<u8>> {
        let on_disk = self.file.as_ref().and_then(|file| {
            let mut buf = vec![0; self.size];
            file.read_exact_at(&mut buf, id * self.size as u64).ok()?;
            page::open(&mut buf, id, &self.keys).ok()?;
            Some(buf)
        });
        match (on_disk, self.logged.get(&id)) {
            (Some(page), Some((lsn, _))) if page::lsn(&page) >= *lsn => Some(page),
            (page, Some((lsn, packed))) => {
                store::unpack_image(packed, self.size, *lsn).ok().or(page)
            }
            (page, None) => page,
        }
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

/// A walk over the entries of one tree.
struct Walk {
    leaves: Peekable<IntoIter<(Vec<u8>, PageId)>>,
    /// Entries of the leaves opened so far, by their stored key.
    pending: BTreeMap<Vec<u8>, Value>,
    /// The escaped key whose newest version was seen last.
    decided: Option<Vec<u8>>,
}

/// A damaged cluster, opened for reading.
pub struct Salvage {
    pages: Pages,
    leaves: BTreeMap<TreeId, Vec<(Vec<u8>, PageId)>>,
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
        let size = keys
            .as_ref()
            .map(crate::crypto::Keys::page_size)
            .or(meta.map(|(size, _)| size))
            .or_else(|| guess_page_size(file.as_deref()?))
            .ok_or_else(|| {
                Error::Corruption(format!("nothing in {} can be read", dir.display()))
            })?;
        let mut salvage = Self {
            pages: Pages {
                file,
                size,
                keys: ring,
                logged: HashMap::new(),
                count: 0,
            },
            leaves: BTreeMap::new(),
            found: Found::default(),
            walk: None,
            _lock: lock,
        };
        salvage.read_log(vfs, &dir.join(WAL_DIR))?;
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

    /// Take the newest image of every page from the log.
    fn read_log(&mut self, vfs: &dyn Vfs, dir: &Path) -> Result<()> {
        if !vfs.exists(dir)? {
            return Ok(());
        }
        for name in vfs.list_dir(dir)? {
            if wal::parse_segment_name(&name).is_none() {
                continue;
            }
            let Ok(bytes) = read_file(vfs, &dir.join(&name)) else {
                self.found.log_gaps += 1;
                continue;
            };
            self.read_segment(&bytes);
        }
        Ok(())
    }

    fn read_segment(&mut self, bytes: &[u8]) {
        let start = wal::SEGMENT_HEADER;
        let lsn_at = |pos: usize| -> Lsn {
            bytes
                .get(pos + 8..pos + 16)
                .map_or(0, |b| u64::from_le_bytes(b.try_into().expect("8 bytes")))
        };
        let first = match bytes.get(..start).map(wal::parse_segment_header) {
            Some(Ok(Some((_, first)))) => first,
            // Every record says where it is, so the first one will do.
            _ => lsn_at(start),
        };
        let expect = |pos: usize| first.wrapping_add((pos - start) as u64);
        let length = |pos: usize| {
            (lsn_at(pos) == expect(pos))
                .then(|| wal::record_length(&bytes[pos..], expect(pos)))
                .flatten()
        };
        let mut pos = start;
        loop {
            if let Some(length) = length(pos) {
                if self.take_images(&bytes[pos..pos + length]).is_ok() {
                    self.found.log_records += 1;
                } else {
                    self.found.log_gaps += 1;
                }
                pos += length;
                continue;
            }
            // Damaged, or the end. Is there anything behind it?
            let last = bytes.len().saturating_sub(wal::RECORD_HEADER);
            let Some(next) = (pos + 1..last).find(|&pos| length(pos).is_some()) else {
                return;
            };
            self.found.log_gaps += 1;
            pos = next;
        }
    }

    fn take_images(&mut self, stored: &[u8]) -> Result<()> {
        let record = wal::open_stored(stored, &self.pages.keys)?;
        for (id, image) in store::packed_images(&record)? {
            let newest = self
                .pages
                .logged
                .entry(id)
                .or_insert_with(|| (record.lsn, Vec::new()));
            if record.lsn >= newest.0 {
                *newest = (record.lsn, image);
            }
        }
        Ok(())
    }

    /// Look at every page, and find out which tree each leaf belongs to.
    fn sort_leaves(&mut self, directory: Option<PageId>) {
        let mut leaves: HashMap<PageId, Leaf> = HashMap::new();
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
            } else if kind == Some(PageType::BTreeLeaf) && cells.len() > 0 {
                let Ok(first) = cells.leaf_key(0) else {
                    self.found.damaged_pages += 1;
                    continue;
                };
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
        let mut dropped = HashSet::new();
        let mut newest: BTreeMap<TreeId, (mvcc::Ts, bool)> = BTreeMap::new();
        let of_directory: Vec<PageId> = owners
            .iter()
            .filter(|&(_, &owner)| owner == DIRECTORY_OWNER)
            .map(|(&id, _)| id)
            .collect();
        for id in of_directory {
            for (tree, ts, root) in self.directory_entries(id) {
                if let Some(root) = root {
                    reach(root, owner_of(tree), &mut owners);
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
                        let of_tree = self.leaves.entry(tree).or_default();
                        of_tree.push((leaf.first, id));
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
            .filter_map(|i| cells.leaf_entry(i).ok())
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
            while let Some((first, id)) = walk.leaves.peek() {
                let lowest = walk.pending.first_key_value().map(|(key, _)| key);
                if lowest.is_some_and(|lowest| first > lowest) {
                    break;
                }
                for (key, value) in self.entries(*id) {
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
