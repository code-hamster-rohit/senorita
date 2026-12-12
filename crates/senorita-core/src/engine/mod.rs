//! The `btree` storage engine: numbered trees on a durable store.
//!
//! This is what Python's `StorageEngine` interface talks to (readme 8.2):
//! ordered byte keys in numbered trees, atomic write batches and reads.
//!
//! * A **directory tree** (root slot 0) maps each tree number to the root page
//!   of its B+tree. Trees appear on their first write and are freed on drop.
//! * [`Engine::apply`] runs a whole batch in one WAL transaction: all of it
//!   is committed, or none of it.
//! * An engine-wide read/write lock means readers never see a half-applied
//!   batch. Range reads copy their whole range while holding the read side,
//!   so they are consistent; true snapshots without copying need MVCC (M3).
//! * The cluster directory is locked with an OS lock for as long as the
//!   engine is open.

use std::collections::HashMap;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard};

use crate::btree::BTree;
use crate::error::{Error, Result};
use crate::pager::{Lsn, PageId, PoolStats};
use crate::store::{DATA_FILE, Recovery, Store, StoreOptions};
use crate::vfs::{Vfs, VfsLock};

#[cfg(test)]
mod tests;

pub type TreeId = u64;
/// A key range `[lo, hi)`; `None` means unbounded.
pub type KeyRange = (Option<Vec<u8>>, Option<Vec<u8>>);
/// Key/value pairs read from a tree.
pub type Rows = Vec<(Vec<u8>, Vec<u8>)>;
pub const LOCK_FILE: &str = "LOCK";
/// Optional configuration file a cluster directory may hold (Python reads it).
pub const CONFIG_FILE: &str = "senorita.toml";
const DIRECTORY_SLOT: usize = 0;

#[derive(Clone, Copy, Debug)]
pub struct EngineOptions {
    pub store: StoreOptions,
    /// Checkpoint automatically once the WAL holds this many bytes.
    pub checkpoint_wal_size: u64,
}

impl Default for EngineOptions {
    fn default() -> Self {
        Self {
            store: StoreOptions::default(),
            checkpoint_wal_size: 1 << 30,
        }
    }
}

/// One write in a batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Put {
        tree: TreeId,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        tree: TreeId,
        key: Vec<u8>,
    },
    DropTree {
        tree: TreeId,
    },
}

/// Numbers for observability and tests.
#[derive(Clone, Copy, Debug)]
pub struct EngineStats {
    pub page_size: usize,
    pub page_count: u64,
    pub free_pages: u64,
    pub trees: u64,
    pub wal_lsn: Lsn,
    pub checkpoint_lsn: Lsn,
    pub wal_segments: usize,
    pub cache: PoolStats,
    pub recovery: Recovery,
}

pub struct Engine {
    store: Store,
    rw: RwLock<()>,
    roots: Mutex<HashMap<TreeId, PageId>>,
    options: EngineOptions,
    recovery: Recovery,
    dir: PathBuf,
    _lock: Box<dyn VfsLock>,
}

impl std::fmt::Debug for Engine {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Engine")
            .field("dir", &self.dir)
            .finish_non_exhaustive()
    }
}

fn read<T>(l: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    l.read().unwrap_or_else(PoisonError::into_inner)
}

fn write<T>(l: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    l.write().unwrap_or_else(PoisonError::into_inner)
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn root_value(root: PageId) -> [u8; 8] {
    root.to_le_bytes()
}

fn parse_root(value: &[u8], tree: TreeId) -> Result<PageId> {
    let bytes: [u8; 8] = value.try_into().map_err(|_| {
        Error::Corruption(format!("directory entry for tree {tree} is not a page id"))
    })?;
    Ok(PageId::from_le_bytes(bytes))
}

impl Engine {
    /// Open the cluster in `dir`, or create it when `create` is true and
    /// there is none. Creating refuses a directory that already holds other
    /// files, so a cluster never scatters into a folder of the user's.
    pub fn open(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        options: EngineOptions,
        create: bool,
        owner: &str,
    ) -> Result<Self> {
        let exists = vfs.exists(&dir.join(DATA_FILE))?;
        if !exists {
            if !create {
                return Err(Error::InvalidArgument(format!(
                    "no Senorita cluster at {}",
                    dir.display()
                )));
            }
            if vfs.exists(dir)?
                && vfs
                    .list_dir(dir)?
                    .iter()
                    // A lock file or a prepared senorita.toml may already be there.
                    .any(|name| {
                        name != LOCK_FILE && !name.starts_with("LOCK.") && name != CONFIG_FILE
                    })
            {
                return Err(Error::InvalidArgument(format!(
                    "{} is not empty and is not a Senorita cluster",
                    dir.display()
                )));
            }
            vfs.create_dir_all(dir)?;
        }
        let lock = vfs.try_lock(&dir.join(LOCK_FILE), owner)?;

        let (store, recovery) = if exists {
            Store::open(Arc::clone(&vfs), dir, options.store)?
        } else {
            let store = Store::create(Arc::clone(&vfs), dir, options.store)?;
            {
                let txn = store.begin()?;
                let directory = BTree::create(Arc::clone(txn.pager()))?;
                txn.pager().set_root(DIRECTORY_SLOT, directory.root());
                txn.commit()?;
            }
            store.checkpoint()?;
            (store, Recovery::default())
        };
        Ok(Self {
            store,
            rw: RwLock::new(()),
            roots: Mutex::new(HashMap::new()),
            options,
            recovery,
            dir: dir.to_path_buf(),
            _lock: lock,
        })
    }

    fn directory(&self) -> Result<BTree> {
        BTree::open(
            Arc::clone(self.store.pager()),
            self.store.pager().root(DIRECTORY_SLOT),
        )
    }

    /// Root page of `tree`, if it exists. Caller holds `rw`.
    fn root_of(&self, tree: TreeId) -> Result<Option<PageId>> {
        if let Some(&root) = lock(&self.roots).get(&tree) {
            return Ok(Some(root));
        }
        let Some(value) = self.directory()?.get(&tree.to_be_bytes())? else {
            return Ok(None);
        };
        let root = parse_root(&value, tree)?;
        lock(&self.roots).insert(tree, root);
        Ok(Some(root))
    }

    fn tree(&self, root: PageId) -> Result<BTree> {
        BTree::open(Arc::clone(self.store.pager()), root)
    }

    pub fn get(&self, tree: TreeId, key: &[u8]) -> Result<Option<Vec<u8>>> {
        let _r = read(&self.rw);
        match self.root_of(tree)? {
            Some(root) => self.tree(root)?.get(key),
            None => Ok(None),
        }
    }

    /// Entries with `lo <= key < hi` (each bound optional), at most `limit` of
    /// them, copied out in one consistent read.
    pub fn scan(
        &self,
        tree: TreeId,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>> {
        let _r = read(&self.rw);
        let Some(root) = self.root_of(tree)? else {
            return Ok(Vec::new());
        };
        let tree = self.tree(root)?;
        let lo = lo.map_or(Bound::Unbounded, Bound::Included);
        let hi = hi.map_or(Bound::Unbounded, Bound::Excluded);
        tree.range(lo, hi, reverse)?
            .take(limit.unwrap_or(usize::MAX))
            .collect()
    }

    /// Several point reads in one consistent read.
    pub fn get_many(&self, tree: TreeId, keys: &[Vec<u8>]) -> Result<Vec<Option<Vec<u8>>>> {
        let _r = read(&self.rw);
        let Some(root) = self.root_of(tree)? else {
            return Ok(vec![None; keys.len()]);
        };
        let tree = self.tree(root)?;
        keys.iter().map(|key| tree.get(key)).collect()
    }

    /// Read index entries in `ranges` and fetch the record each one points
    /// to, all in one consistent read. Index values are primary keys.
    ///
    /// Ranges are `[lo, hi)` and visited in order (reversed when `reverse`).
    /// With `dedupe`, a record reached by several entries (a multikey index)
    /// is returned once. At most `limit` records are returned. Returns the
    /// records and the number of index entries examined.
    pub fn index_fetch(
        &self,
        index: TreeId,
        primary: TreeId,
        ranges: &[KeyRange],
        reverse: bool,
        dedupe: bool,
        limit: Option<usize>,
    ) -> Result<(Rows, u64)> {
        let limit = limit.unwrap_or(usize::MAX);
        let _r = read(&self.rw);
        let (Some(index_root), Some(primary_root)) = (self.root_of(index)?, self.root_of(primary)?)
        else {
            return Ok((Vec::new(), 0));
        };
        let index = self.tree(index_root)?;
        let primary = self.tree(primary_root)?;
        let mut seen = std::collections::HashSet::new();
        let mut out = Vec::new();
        let mut examined = 0u64;
        let ordered: Box<dyn Iterator<Item = &KeyRange>> = if reverse {
            Box::new(ranges.iter().rev())
        } else {
            Box::new(ranges.iter())
        };
        'ranges: for (lo, hi) in ordered {
            let lo = lo.as_deref().map_or(Bound::Unbounded, Bound::Included);
            let hi = hi.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
            for entry in index.range(lo, hi, reverse)? {
                let (_, pk) = entry?;
                examined += 1;
                if dedupe && !seen.insert(pk.clone()) {
                    continue;
                }
                if let Some(raw) = primary.get(&pk)? {
                    out.push((pk, raw));
                    if out.len() >= limit {
                        break 'ranges;
                    }
                }
            }
        }
        Ok((out, examined))
    }

    pub fn count(&self, tree: TreeId) -> Result<u64> {
        let _r = read(&self.rw);
        match self.root_of(tree)? {
            Some(root) => self.tree(root)?.count(),
            None => Ok(0),
        }
    }

    /// Apply a batch atomically and durably. Returns its LSN.
    pub fn apply(&self, ops: &[Op]) -> Result<Lsn> {
        let _w = write(&self.rw);
        let txn = self.store.begin()?;
        let directory = self.directory()?;
        // Root changes made by this batch; they reach the cache only on commit.
        let mut overlay: HashMap<TreeId, Option<PageId>> = HashMap::new();
        let current =
            |tree: TreeId, overlay: &HashMap<TreeId, Option<PageId>>| match overlay.get(&tree) {
                Some(root) => Ok(*root),
                None => self.root_of(tree),
            };
        for op in ops {
            match op {
                Op::Put { tree, key, value } => {
                    let root = match current(*tree, &overlay)? {
                        Some(root) => root,
                        None => {
                            let created = BTree::create(Arc::clone(txn.pager()))?;
                            directory.insert(&tree.to_be_bytes(), &root_value(created.root()))?;
                            overlay.insert(*tree, Some(created.root()));
                            created.root()
                        }
                    };
                    self.tree(root)?.insert(key, value)?;
                }
                Op::Delete { tree, key } => {
                    if let Some(root) = current(*tree, &overlay)? {
                        self.tree(root)?.delete(key)?;
                    }
                }
                Op::DropTree { tree } => {
                    if let Some(root) = current(*tree, &overlay)? {
                        self.tree(root)?.destroy()?;
                        directory.delete(&tree.to_be_bytes())?;
                        overlay.insert(*tree, None);
                    }
                }
            }
        }
        let lsn = txn.commit()?;
        {
            let mut roots = lock(&self.roots);
            for (tree, root) in overlay {
                match root {
                    Some(root) => roots.insert(tree, root),
                    None => roots.remove(&tree),
                };
            }
        }
        let pager = self.store.pager();
        if self.store.wal().next_lsn() - pager.checkpoint_lsn() >= self.options.checkpoint_wal_size
        {
            self.store.checkpoint()?;
        }
        Ok(lsn)
    }

    pub fn checkpoint(&self) -> Result<()> {
        let _w = write(&self.rw);
        self.store.checkpoint()
    }

    /// Verify every tree; returns the number of entries per tree.
    pub fn check(&self) -> Result<Vec<(TreeId, u64)>> {
        let _r = read(&self.rw);
        let directory = self.directory()?;
        directory.check()?;
        let mut out = Vec::new();
        for entry in directory.iter()? {
            let (key, value) = entry?;
            let tree = TreeId::from_be_bytes(
                key.as_slice()
                    .try_into()
                    .map_err(|_| Error::Corruption("directory key is not a tree number".into()))?,
            );
            let stats = self.tree(parse_root(&value, tree)?)?.check()?;
            out.push((tree, stats.entries));
        }
        Ok(out)
    }

    #[must_use]
    pub fn stats(&self) -> EngineStats {
        let _r = read(&self.rw);
        let pager = self.store.pager();
        EngineStats {
            page_size: pager.page_size(),
            page_count: pager.page_count(),
            free_pages: pager.free_count(),
            trees: self.directory().and_then(|d| d.count()).unwrap_or(0),
            wal_lsn: self.store.wal().next_lsn(),
            checkpoint_lsn: pager.checkpoint_lsn(),
            wal_segments: self.store.wal().segment_count(),
            cache: pager.stats(),
            recovery: self.recovery,
        }
    }

    /// What recovery did when the engine was opened.
    #[must_use]
    pub fn recovery(&self) -> Recovery {
        self.recovery
    }

    /// Checkpoint and release the cluster. Dropping without closing is safe
    /// too: the WAL is replayed on the next open.
    pub fn close(self) -> Result<()> {
        self.checkpoint()
    }
}
