//! The `btree` storage engine: numbered trees of multi-version keys on a
//! durable store (plan 8.2 and 8.6; design in `docs/design/m3-transactions.md`).
//!
//! * A **directory tree** (root slot 0) maps each tree number to the root page
//!   of its B+tree. Trees appear on their first write. The directory is
//!   versioned like every other tree, so a tree created after a snapshot, or
//!   dropped before it, is invisible to that snapshot. A dropped tree keeps
//!   its pages until vacuum frees them.
//! * **Every key is versioned** ([`crate::mvcc`]). Reads take a timestamp and
//!   see the newest version at or before it, so a reader sees one moment of
//!   the database however long it reads.
//! * [`Engine::commit`] checks a batch against the commits made since its
//!   snapshot (first committer wins), gives it the next commit timestamp and
//!   writes it as new versions in one WAL transaction: all of it, or none.
//! * The last commit timestamp lives in pager root slot 1. Every WAL commit
//!   record carries the root slots, so recovery restores it.
//! * [`Engine::snapshot`] registers a read timestamp; [`Engine::vacuum`]
//!   removes only versions that no registered snapshot can read.
//! * A **structure latch** keeps readers off pages while a commit or vacuum
//!   changes them. A commit appends its WAL record under it, then waits for
//!   the log sync after releasing it (group commit): readers never wait for
//!   the disk, and commits that arrive meanwhile share one sync. A commit
//!   becomes visible once it is durable.
//! * A **relaxed** commit ([`Durability::Relaxed`]) returns, and is visible,
//!   as soon as its WAL record is written; a background thread syncs the log
//!   at least every [`EngineOptions::sync_interval`].
//! * The cluster directory is locked with an OS lock for as long as the
//!   engine is open.
//! * An **encrypted** cluster has a key file beside its data (`keys.rs`). Pages
//!   and log records are encrypted below the buffer pool, so nothing in this
//!   module sees the difference.
//! * Looking after a cluster in use: `backup.rs`, `compact.rs`, `scrub.rs`.

use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{
    Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError,
};
use std::time::{Duration, Instant};

use crate::btree::BTree;
use crate::crypto::{KEY_FILE, KeyRing, Keys};
use crate::error::{Error, Result};
use crate::metrics::Summary;
use crate::mvcc::{self, SUFFIX_LEN, VersionedTree};
use crate::pager::{History, Lsn, PageId, Pager, PoolStats, SPACE_SLOT};
use crate::store::{DATA_FILE, NEW_DATA_FILE, Recovery, Store, StoreOptions, WAL_DIR};
use crate::vfs::{Vfs, VfsLock};
use crate::wal::Archive;

pub use crate::mvcc::Ts;
pub use backup::{BackupFile, BackupReport, hex};
pub use compact::{Compacted, Space};
pub use keys::{EncryptionInfo, KeyOptions, Reencryption};
pub use latch::{HOLDERS, Holder, LatchStats};
pub use scrub::Scrubbed;
pub use vacuum::VacuumReport;

pub(crate) mod backup;
#[cfg(test)]
mod care_tests;
mod compact;
/// The same tests again, on encrypted files.
#[cfg(test)]
#[path = "tests.rs"]
mod encrypted_tests;
mod flusher;
pub(crate) mod keys;
#[cfg(test)]
mod keys_tests;
mod latch;
mod scrub;
#[cfg(test)]
mod tests;
mod vacuum;

use flusher::Flusher;
use latch::{Exclusive, LatchTimes};

pub type TreeId = u64;
pub type SnapshotId = u64;
/// A key range `[lo, hi)`; `None` means unbounded.
pub type KeyRange = (Option<Vec<u8>>, Option<Vec<u8>>);
/// Key/value pairs read from a tree.
pub type Rows = Vec<(Vec<u8>, Vec<u8>)>;
pub const LOCK_FILE: &str = "LOCK";
/// Optional configuration file a cluster directory may hold (Python reads it).
pub const CONFIG_FILE: &str = "senorita.toml";
pub(crate) const DIRECTORY_SLOT: usize = 0;
/// Root slot holding the last commit timestamp (a number, not a page id).
pub(crate) const TIMESTAMP_SLOT: usize = 1;
/// Root slot holding the time of the last commit: microseconds since 1970, UTC
/// (0 before M5). Every commit record in the log carries the root slots, so
/// the log says when each commit happened.
pub(crate) const TIME_SLOT: usize = 2;

/// What the pages of the directory tree name as their owner.
pub(crate) const DIRECTORY_OWNER: u64 = 1;

/// What the pages of tree `tree` name as their owner. 0 means unknown.
pub(crate) fn owner_of(tree: TreeId) -> u64 {
    tree + 2
}

/// The time now, as [`TIME_SLOT`] has it.
pub fn system_clock() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .ok()
        .and_then(|d| u64::try_from(d.as_micros()).ok())
        .unwrap_or(0)
}

#[derive(Clone, Copy, Debug)]
pub struct EngineOptions {
    pub store: StoreOptions,
    /// Checkpoint once the WAL holds this many bytes: whoever looks after the
    /// engine calls [`Engine::checkpoint_if_due`]. Commits and vacuum do it
    /// themselves at twice the size, in case nobody does.
    pub checkpoint_wal_size: u64,
    /// When [`Engine::commit`] returns.
    pub durability: Durability,
    /// How often the log is synced in the background after relaxed commits:
    /// about the most of them a power loss can lose.
    pub sync_interval: Duration,
    /// Tells the time of a commit. Tests bring their own.
    pub clock: fn() -> u64,
}

impl Default for EngineOptions {
    fn default() -> Self {
        Self {
            store: StoreOptions::default(),
            checkpoint_wal_size: 1 << 30,
            durability: Durability::Group,
            sync_interval: Duration::from_millis(100),
            clock: system_clock,
        }
    }
}

/// When a commit returns (design doc section 5.7).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Durability {
    /// Once its WAL record is durable; concurrent commits share syncs.
    #[default]
    Group,
    /// As soon as its WAL record is written to the operating system. The
    /// log is synced in the background at least every
    /// [`EngineOptions::sync_interval`]: a crash of the process loses
    /// nothing, a power loss about the last interval of commits.
    Relaxed,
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
    /// An empty tree, if there is none of that number: so that concurrent
    /// first writes into it conflict only on their keys. Like the other ops,
    /// it conflicts with a commit after `read_ts` that created or dropped the
    /// tree.
    CreateTree {
        tree: TreeId,
    },
    /// Not a write: a key the batch's writes depend on. With a `read_ts`, the
    /// commit fails if the key was written after it, exactly as if the batch
    /// wrote the key, but nothing is written.
    Check {
        tree: TreeId,
        key: Vec<u8>,
    },
}

impl Op {
    #[must_use]
    pub fn tree(&self) -> TreeId {
        match self {
            Self::Put { tree, .. }
            | Self::Delete { tree, .. }
            | Self::DropTree { tree }
            | Self::CreateTree { tree }
            | Self::Check { tree, .. } => *tree,
        }
    }

    /// Whether the op changes anything (every op but [`Op::Check`]).
    #[must_use]
    pub fn writes(&self) -> bool {
        !matches!(self, Self::Check { .. })
    }
}

/// A registered read timestamp. Vacuum keeps every version a read at `ts`
/// needs until the snapshot is released ([`Engine::release`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub id: SnapshotId,
    pub ts: Ts,
}

/// Numbers for observability and tests.
#[derive(Clone, Copy, Debug)]
pub struct EngineStats {
    pub page_size: usize,
    pub page_count: u64,
    pub free_pages: u64,
    /// Trees that exist at `visible_ts`.
    pub trees: u64,
    pub wal_lsn: Lsn,
    pub checkpoint_lsn: Lsn,
    pub wal_segments: usize,
    pub cache: PoolStats,
    pub recovery: Recovery,
    /// Timestamp of the newest commit.
    pub last_ts: Ts,
    /// Newest timestamp whose commit, and every earlier one, is durable:
    /// what new snapshots read.
    pub visible_ts: Ts,
    /// Registered snapshots.
    pub snapshots: usize,
    /// Timestamp of the oldest registered snapshot.
    pub oldest_snapshot_ts: Option<Ts>,
    /// Commits since the engine opened.
    pub commits: u64,
    /// Log syncs since the engine opened. Concurrent commits share them
    /// (group commit), so there can be far fewer than commits.
    pub wal_syncs: u64,
    /// How long those took.
    pub sync_times: Summary,
    /// How long the structure latch was held alone and waited for, by whom.
    pub latch: LatchStats,
    /// Bytes written to the log since the engine opened.
    pub wal_written: u64,
    /// When the last commit happened (see [`TIME_SLOT`]).
    pub last_commit_time: u64,
    /// Cached pages that are not in the data file yet.
    pub dirty_pages: usize,
    pub history: History,
}

/// How the checkpoints went since the engine opened.
#[derive(Clone, Debug)]
pub struct Checkpoints {
    pub done: u64,
    pub failed: u64,
    /// The error of the last one, if it failed. A failed checkpoint loses
    /// nothing: the log keeps what it did not get to write. Also why the log
    /// from before it is still there, if it could not be deleted.
    pub failure: Option<String>,
    /// When the last one succeeded, or when the engine opened.
    pub last: Instant,
    /// How long it took.
    pub took: Duration,
    /// After a failure: not before the log got this far.
    retry_at: Lsn,
}

/// Why the cluster should not be written to any more.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Trouble {
    /// Something stored is damaged. Writing could make it worse.
    Damage(String),
    /// A sync failed, so nothing can be made durable until the cluster is
    /// opened again.
    FailedSync(String),
}

/// How the log archive goes on from what it had ([`Engine::start_archive`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ArchiveStart {
    /// From where it ended, or it is new.
    Continued,
    /// Later: the log in between is gone. A backup from before cannot be
    /// brought beyond that point.
    Gap,
    /// In a new folder. The old one has the log of another past: somebody put
    /// back an older copy of the cluster's files.
    NewHistory,
}

/// The registered snapshots: what vacuum must keep readable.
#[derive(Debug, Default)]
struct Registry {
    next_id: SnapshotId,
    by_id: HashMap<SnapshotId, Ts>,
    /// Snapshot count per timestamp, for the oldest one.
    by_ts: BTreeMap<Ts, usize>,
}

impl Registry {
    fn register(&mut self, ts: Ts) -> SnapshotId {
        self.next_id += 1;
        self.by_id.insert(self.next_id, ts);
        *self.by_ts.entry(ts).or_default() += 1;
        self.next_id
    }

    fn release(&mut self, id: SnapshotId) -> bool {
        let Some(ts) = self.by_id.remove(&id) else {
            return false;
        };
        if let Some(count) = self.by_ts.get_mut(&ts) {
            *count -= 1;
            if *count == 0 {
                self.by_ts.remove(&ts);
            }
        }
        true
    }

    fn oldest(&self) -> Option<Ts> {
        self.by_ts.keys().next().copied()
    }
}

/// The newest directory version of a tree: when it was committed (0 if the
/// tree never existed) and the tree's root page (`None` once dropped).
#[derive(Clone, Copy, Debug)]
struct DirEntry {
    ts: Ts,
    root: Option<PageId>,
}

/// How long one of several reads in a row lets waiting commits go first.
const PATIENCE: Duration = Duration::from_millis(2);

/// The turn to checkpoint, behind [`Engine::checkpointing`]. What runs a
/// checkpoint asks for it, so none can start while another one runs. A
/// checkpoint writes copies of pages after it let the latch go; they would
/// replace newer versions that a second one wrote meanwhile, and whose log it
/// deleted.
#[derive(Debug)]
struct Turn;

/// The most pages one slice of a checkpoint copies, holding the latch shared
/// (M7 design, step 1): commits wait for a slice at most.
const CHECKPOINT_SLICE_PAGES: usize = 32;
/// A slice stops before its next page once it has worked this long.
const CHECKPOINT_SLICE_TIME: Duration = Duration::from_micros(500);

const NO_TREE: DirEntry = DirEntry { ts: 0, root: None };

pub struct Engine {
    /// First, so it stops before the store and the lock go.
    flusher: Flusher,
    store: Store,
    /// Structure latch: reads share it; commits, vacuum and checkpoints hold
    /// it alone while they change pages.
    latch: RwLock<()>,
    /// Threads waiting to hold the latch alone ([`Engine::exclusive`]).
    waiting: AtomicUsize,
    /// Readers waiting for the latch ([`Engine::reader`]).
    readers_waiting: AtomicUsize,
    /// How long the latch is held and waited for ([`EngineStats::latch`]).
    latch_times: LatchTimes,
    /// Newest directory version per tree, filled on first use.
    directory_cache: Mutex<HashMap<TreeId, DirEntry>>,
    last_ts: AtomicU64,
    visible_ts: AtomicU64,
    /// Reads and commits must use timestamps at or after this one: vacuum
    /// may have removed versions an older timestamp would need.
    horizon: AtomicU64,
    /// Commits since the engine opened.
    commits: AtomicU64,
    snapshots: Mutex<Registry>,
    vacuum_cursor: Mutex<Option<vacuum::Cursor>>,
    /// Longest stored key (escaped key plus version suffix) a tree takes.
    max_stored_key: usize,
    options: EngineOptions,
    recovery: Recovery,
    vfs: Arc<dyn Vfs>,
    dir: PathBuf,
    /// The keys of an encrypted cluster, and what the store uses of them.
    keys: Mutex<Option<Keys>>,
    ring: Arc<KeyRing>,
    /// Data keys that were forgotten while a backup ran: it may have copied
    /// what they protect.
    keys_for_copies: Mutex<Option<Keys>>,
    /// Where re-encrypting after a change of the data key goes on.
    reencrypt_at: Mutex<keys::Phase>,
    compaction: Mutex<Option<compact::Compaction>>,
    scrubber: Mutex<Option<scrub::Scrubber>>,
    archive: Mutex<Option<Archive>>,
    checkpoints: Mutex<Checkpoints>,
    /// Held through every checkpoint, so that one runs at a time. Never waited
    /// for while the latch is held: a checkpoint takes the latch inside it.
    checkpointing: Mutex<Turn>,
    damage: Mutex<Option<String>>,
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

/// A shared hold of `l` if one is free right now; `None` if a writer holds
/// it or waits for it.
fn try_read<T>(l: &RwLock<T>) -> Option<RwLockReadGuard<'_, T>> {
    match l.try_read() {
        Ok(guard) => Some(guard),
        Err(TryLockError::Poisoned(e)) => Some(e.into_inner()),
        Err(TryLockError::WouldBlock) => None,
    }
}

fn write<T>(l: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    l.write().unwrap_or_else(PoisonError::into_inner)
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// `m` if nobody holds it right now.
fn try_lock<T>(m: &Mutex<T>) -> Option<MutexGuard<'_, T>> {
    match m.try_lock() {
        Ok(guard) => Some(guard),
        Err(TryLockError::Poisoned(e)) => Some(e.into_inner()),
        Err(TryLockError::WouldBlock) => None,
    }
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

/// The directory key of a tree: its number, big-endian, so trees sort by number.
fn dir_key(tree: TreeId) -> [u8; 8] {
    tree.to_be_bytes()
}

/// The tree number behind an escaped directory key.
fn tree_number(escaped: &[u8]) -> Result<TreeId> {
    let key: [u8; 8] = mvcc::unescape(escaped)?
        .try_into()
        .map_err(|_| Error::Corruption("directory key is not a tree number".into()))?;
    Ok(TreeId::from_be_bytes(key))
}

/// Whether a directory with these entries may become a cluster: it may hold
/// settings, a lock file, and what a crash left of an earlier attempt.
fn may_become_a_cluster(names: &[String]) -> bool {
    let interrupted = names.iter().any(|name| name == NEW_DATA_FILE);
    names.iter().all(|name| {
        let known = [CONFIG_FILE, NEW_DATA_FILE].contains(&name.as_str());
        let family = [LOCK_FILE, KEY_FILE].iter().any(|&file| {
            name.strip_prefix(file)
                .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
        });
        // A log alone may be all that is left of a cluster: hands off.
        known || family || (interrupted && name == WAL_DIR)
    })
}

/// Make a cluster in `dir`. Its data file gets its name last, so a crash in
/// between leaves something that the next attempt recognises and clears away.
fn create_store(
    vfs: &Arc<dyn Vfs>,
    dir: &Path,
    options: StoreOptions,
    ring: &Arc<KeyRing>,
) -> Result<Store> {
    let new = dir.join(NEW_DATA_FILE);
    if vfs.exists(&new)? {
        let wal = dir.join(WAL_DIR);
        if vfs.exists(&wal)? {
            for name in vfs.list_dir(&wal)? {
                vfs.remove_file(&wal.join(name))?;
            }
        }
        vfs.remove_file(&new)?;
    }
    let store = Store::create_as(
        Arc::clone(vfs),
        dir,
        NEW_DATA_FILE,
        options,
        Arc::clone(ring),
    )?;
    {
        let txn = store.begin()?;
        let directory = VersionedTree::create_owned(Arc::clone(txn.pager()), DIRECTORY_OWNER)?;
        txn.pager().set_root(DIRECTORY_SLOT, directory.root());
        txn.commit()?;
    }
    store.checkpoint()?;
    give_name(vfs.as_ref(), dir)?;
    Ok(store)
}

/// The checkpoint with which a cluster opens: it brings what the log had to
/// the data file. A full disk is no reason not to open: everything is in the
/// log, so the cluster works without. Returns why it failed then.
fn first_checkpoint(store: &Store) -> Result<Option<String>> {
    match store.checkpoint() {
        Ok(()) => Ok(old_log(store)),
        // After a failed sync, only the next recovery knows what is on the disk.
        Err(Error::Io(e))
            if store.wal().failure().is_none() && store.pager().failure().is_none() =>
        {
            Ok(Some(e.to_string()))
        }
        Err(e) => Err(e),
    }
}

/// After a checkpoint: why the log before it is still there.
fn old_log(store: &Store) -> Option<String> {
    let why = store.wal().undeleted()?;
    Some(format!(
        "the checkpoint is done, but the log before it is still there: {why}. The next one tries \
         again"
    ))
}

/// The new data file is complete: give it its name, durably.
pub(crate) fn give_name(vfs: &dyn Vfs, dir: &Path) -> Result<()> {
    vfs.rename(&dir.join(NEW_DATA_FILE), &dir.join(DATA_FILE))?;
    Ok(vfs.sync_dir(dir)?)
}

fn conflict(what: &str, ts: Ts, read_ts: Ts) -> Error {
    Error::WriteConflict(format!(
        "{what} by a commit at timestamp {ts}, after this batch's snapshot at {read_ts}; \
         retry on a new snapshot"
    ))
}

impl Engine {
    /// Open the cluster in `dir`, or create it when `create` is true and
    /// there is none. Creating refuses a directory that already holds other
    /// files, so a cluster never scatters into a folder of the user's.
    ///
    /// `key` opens an encrypted cluster, and encrypts a new one.
    pub fn open(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        mut options: EngineOptions,
        create: bool,
        owner: &str,
        key: Option<&KeyOptions>,
    ) -> Result<Self> {
        if [backup::MANIFEST, backup::INCOMPLETE]
            .iter()
            .any(|name| vfs.exists(&dir.join(name)).unwrap_or(false))
        {
            return Err(Error::InvalidArgument(format!(
                "{} is a backup: opening it would change it. Restore it first",
                dir.display()
            )));
        }
        let exists = vfs.exists(&dir.join(DATA_FILE))?;
        if !exists {
            if !create {
                return Err(Error::InvalidArgument(format!(
                    "no Senorita cluster at {}",
                    dir.display()
                )));
            }
            if vfs.exists(dir)? && !may_become_a_cluster(&vfs.list_dir(dir)?) {
                return Err(Error::InvalidArgument(format!(
                    "{} is not empty and is not a Senorita cluster",
                    dir.display()
                )));
            }
            vfs.create_dir_all(dir)?;
        }
        let lock = vfs.try_lock(&dir.join(LOCK_FILE), owner)?;

        let page_size = options.store.pager.page_size;
        let keys = keys::unlock(vfs.as_ref(), dir, exists, page_size, key)?;
        if let Some(keys) = &keys {
            options.store.pager.page_size = keys.page_size();
        }
        let ring = KeyRing::new(keys.as_ref());
        let (store, recovery, failure) = if exists {
            let (store, recovery) = Store::recover(
                Arc::clone(&vfs),
                dir,
                DATA_FILE,
                options.store,
                Arc::clone(&ring),
                &mut |_, _| false,
            )?;
            let failure = first_checkpoint(&store)?;
            (store, recovery, failure)
        } else {
            let store = create_store(&vfs, dir, options.store, &ring)?;
            (store, Recovery::default(), None)
        };
        let pager = store.pager();
        let max_stored_key =
            BTree::open(Arc::clone(pager), pager.root(DIRECTORY_SLOT))?.max_key_len();
        // Every recovered commit is durable. Snapshots do not survive a
        // restart, so no read may go back before this point.
        let last = pager.root(TIMESTAMP_SLOT);
        // A crash interrupted a compaction: free pages were lost, and only
        // going through all trees again finds them.
        let compaction = (pager.root(SPACE_SLOT) != 0).then(|| compact::Compaction::start(pager));
        let flusher = Flusher::start(Arc::clone(store.wal()), options.sync_interval)?;
        Ok(Self {
            flusher,
            store,
            latch: RwLock::new(()),
            waiting: AtomicUsize::new(0),
            readers_waiting: AtomicUsize::new(0),
            latch_times: LatchTimes::default(),
            directory_cache: Mutex::new(HashMap::new()),
            last_ts: AtomicU64::new(last),
            visible_ts: AtomicU64::new(last),
            horizon: AtomicU64::new(last),
            commits: AtomicU64::new(0),
            snapshots: Mutex::new(Registry::default()),
            vacuum_cursor: Mutex::new(None),
            max_stored_key,
            options,
            recovery,
            vfs,
            dir: dir.to_path_buf(),
            keys: Mutex::new(keys),
            ring,
            keys_for_copies: Mutex::new(None),
            reencrypt_at: Mutex::new(keys::Phase::START),
            compaction: Mutex::new(compaction),
            scrubber: Mutex::new(None),
            archive: Mutex::new(None),
            checkpoints: Mutex::new(Checkpoints {
                done: 0,
                failed: 0,
                failure,
                last: Instant::now(),
                took: Duration::ZERO,
                retry_at: 0,
            }),
            checkpointing: Mutex::new(Turn),
            damage: Mutex::new(None),
            _lock: lock,
        })
    }

    // --- timestamps and snapshots ----------------------------------------------------

    /// Timestamp of the newest commit.
    #[must_use]
    pub fn last_ts(&self) -> Ts {
        self.last_ts.load(Ordering::Acquire)
    }

    /// Newest timestamp whose commit, and every earlier one, is durable.
    #[must_use]
    pub fn visible_ts(&self) -> Ts {
        self.visible_ts.load(Ordering::Acquire)
    }

    /// Register a snapshot at the newest visible timestamp. Vacuum keeps what
    /// it reads until [`Engine::release`].
    pub fn snapshot(&self) -> Snapshot {
        let mut registry = lock(&self.snapshots);
        // Read under the registry lock: vacuum computes its horizon under it
        // too, so it never passes a snapshot being registered.
        let ts = self.visible_ts();
        Snapshot {
            id: registry.register(ts),
            ts,
        }
    }

    /// Release a snapshot. Returns `false` if it was not registered (already
    /// released, for instance).
    pub fn release(&self, id: SnapshotId) -> bool {
        lock(&self.snapshots).release(id)
    }

    /// Check that `ts` can be read at. Call with the latch held.
    fn check_ts(&self, ts: Ts) -> Result<()> {
        let visible = self.visible_ts();
        if ts > visible {
            return Err(Error::InvalidArgument(format!(
                "timestamp {ts} is in the future: the newest visible commit is {visible}"
            )));
        }
        let horizon = self.horizon.load(Ordering::Acquire);
        if ts < horizon {
            return Err(Error::SnapshotTooOld(format!(
                "timestamp {ts} is older than {horizon}, the oldest one still readable: vacuum \
                 may have removed versions it needs. Register snapshots with snapshot() and \
                 release them when done"
            )));
        }
        Ok(())
    }

    /// The timestamp a read uses: `ts`, or the newest visible one when
    /// `None`. Call with the latch held.
    fn read_ts(&self, ts: Option<Ts>) -> Result<Ts> {
        match ts {
            Some(ts) => {
                self.check_ts(ts)?;
                Ok(ts)
            }
            None => Ok(self.visible_ts()),
        }
    }

    // --- trees -------------------------------------------------------------------------

    fn directory(&self) -> Result<VersionedTree> {
        let pager = self.store.pager();
        let tree = VersionedTree::open(Arc::clone(pager), pager.root(DIRECTORY_SLOT))?;
        Ok(tree.with_owner(DIRECTORY_OWNER))
    }

    /// A tree to read from.
    fn tree(&self, root: PageId) -> Result<VersionedTree> {
        VersionedTree::open(Arc::clone(self.store.pager()), root)
    }

    /// A tree to write to: its new pages will name it.
    fn tree_to_write(&self, tree: TreeId, root: PageId) -> Result<VersionedTree> {
        Ok(self.tree(root)?.with_owner(owner_of(tree)))
    }

    /// The newest directory version of `tree`, whatever its timestamp.
    /// Caller holds the latch.
    fn newest_dir(&self, tree: TreeId) -> Result<DirEntry> {
        if let Some(&entry) = lock(&self.directory_cache).get(&tree) {
            return Ok(entry);
        }
        let directory = self.directory()?;
        let entry = match directory.newest(&dir_key(tree))? {
            None => NO_TREE,
            Some((version, _)) if version.tombstone => DirEntry {
                ts: version.ts,
                root: None,
            },
            Some((version, value)) => DirEntry {
                ts: version.ts,
                root: Some(parse_root(&directory.payload(value)?, tree)?),
            },
        };
        lock(&self.directory_cache).insert(tree, entry);
        Ok(entry)
    }

    /// Root page of `tree` as of `ts`, if it existed then. Caller holds the latch.
    fn root_at(&self, tree: TreeId, ts: Ts) -> Result<Option<PageId>> {
        let newest = self.newest_dir(tree)?;
        if newest.ts <= ts {
            return Ok(newest.root);
        }
        // Created or dropped after `ts`: ask the directory about that moment.
        self.directory()?
            .get(&dir_key(tree), ts)?
            .map(|value| parse_root(&value, tree))
            .transpose()
    }

    // --- reads ---------------------------------------------------------------------------
    //
    // Every read takes `ts`: read as of that timestamp, or as of the newest
    // visible commit when `None`. Explicit timestamps should come from
    // registered snapshots ([`Engine::snapshot`]): vacuum may clean up what
    // older timestamps need. The reads themselves are [`Reader`] methods; the
    // `Engine` ones below wait for the structure latch, then read.

    /// Hold the structure latch alone, once every reader is done. The wait
    /// and the hold count for `holder` ([`EngineStats::latch`]).
    fn exclusive(&self, holder: Holder) -> Exclusive<'_> {
        let asked = Instant::now();
        self.waiting.fetch_add(1, Ordering::AcqRel);
        let latch = write(&self.latch);
        self.waiting.fetch_sub(1, Ordering::AcqRel);
        Exclusive::taken(&self.latch_times, holder, asked, latch)
    }

    /// A [`Reader`] for one of several reads in a row, such as the slices of
    /// a count: commits that wait for the latch go first.
    ///
    /// The locks of Windows are not fair. A thread that takes the latch again
    /// right after releasing it gets in before a commit that was already
    /// waiting, and can keep it out until its last read.
    pub fn next_reader(&self) -> Reader<'_> {
        self.let_writers_in(PATIENCE);
        self.reader()
    }

    /// Wait until no thread waits to hold the latch alone, for `patience` at
    /// most: under a steady stream of commits there is always one.
    fn let_writers_in(&self, patience: Duration) {
        self.let_in(patience, || self.waiting.load(Ordering::Acquire));
    }

    /// Wait until no thread waits for the latch at all, readers included, for
    /// `patience` at most. For a writer that holds the latch again and again,
    /// like vacuum's slices, so that everybody else gets in in between.
    fn let_waiters_in(&self, patience: Duration) {
        self.let_in(patience, || {
            self.waiting.load(Ordering::Acquire) + self.readers_waiting.load(Ordering::Acquire)
        });
    }

    fn let_in(&self, patience: Duration, waiting: impl Fn() -> usize) {
        if waiting() == 0 {
            return;
        }
        let start = Instant::now();
        while waiting() > 0 && start.elapsed() < patience {
            std::thread::yield_now(); // the latch is free: one takes it within microseconds
        }
    }

    /// A [`Reader`], once no commit, vacuum or checkpoint holds the
    /// structure latch. A wait for it is counted ([`LatchStats::read_waited`]).
    pub fn reader(&self) -> Reader<'_> {
        let latch = try_read(&self.latch).unwrap_or_else(|| {
            let start = Instant::now();
            self.readers_waiting.fetch_add(1, Ordering::AcqRel);
            let latch = read(&self.latch);
            self.readers_waiting.fetch_sub(1, Ordering::AcqRel);
            self.latch_times.read_waited(start);
            latch
        });
        Reader {
            engine: self,
            _latch: latch,
        }
    }

    /// A [`Reader`] if the structure latch is free right now; `None`, without
    /// waiting, while a commit, vacuum or checkpoint holds it or waits for it.
    pub fn try_reader(&self) -> Option<Reader<'_>> {
        Some(Reader {
            engine: self,
            _latch: try_read(&self.latch)?,
        })
    }

    /// [`Reader::get`] as soon as the latch is free.
    pub fn get(&self, tree: TreeId, key: &[u8], ts: Option<Ts>) -> Result<Option<Vec<u8>>> {
        self.reader().get(tree, key, ts)
    }

    /// [`Reader::scan`] as soon as the latch is free.
    pub fn scan(
        &self,
        tree: TreeId,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        limit: Option<usize>,
        ts: Option<Ts>,
    ) -> Result<Rows> {
        self.reader().scan(tree, lo, hi, reverse, limit, ts)
    }

    /// [`Reader::get_many`] as soon as the latch is free, without a size limit.
    pub fn get_many(
        &self,
        tree: TreeId,
        keys: &[Vec<u8>],
        ts: Option<Ts>,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        self.reader().get_many(tree, keys, usize::MAX, ts)
    }

    /// [`Reader::index_fetch`] as soon as the latch is free.
    #[allow(clippy::too_many_arguments)]
    pub fn index_fetch(
        &self,
        index: TreeId,
        primary: TreeId,
        ranges: &[KeyRange],
        reverse: bool,
        dedupe: bool,
        limit: Option<usize>,
        ts: Option<Ts>,
    ) -> Result<(Rows, u64)> {
        self.reader()
            .index_fetch(index, primary, ranges, reverse, dedupe, limit, ts)
    }

    /// [`Reader::count`] as soon as the latch is free.
    pub fn count(&self, tree: TreeId, ts: Option<Ts>) -> Result<u64> {
        self.reader().count(tree, ts)
    }

    // --- writes ------------------------------------------------------------------------

    /// Commit a batch atomically and durably as new versions; returns its
    /// commit timestamp.
    ///
    /// With `read_ts` (the timestamp of the snapshot the batch was built
    /// from), the batch fails with [`Error::WriteConflict`] if a commit after
    /// `read_ts` wrote any key it writes or checks ([`Op::Check`]), or created
    /// or dropped any tree it touches: first committer wins. `None` writes
    /// blindly, without that check; only internal maintenance should do that.
    ///
    /// A delete of a key that has no value writes nothing, and so does a drop
    /// of a tree that does not exist. A batch without writes (empty, or only
    /// [`Op::Check`]s) commits nothing and returns the newest visible
    /// timestamp.
    ///
    /// **Group commit:** the batch is validated, applied and appended to the
    /// WAL under the latch; the wait for the log sync comes after the latch
    /// is released, so commits arriving meanwhile share one sync and readers
    /// never wait for the disk. The commit becomes visible, and this returns,
    /// once it is durable. Pending (appended, not yet durable) commits count
    /// for conflicts: first committer wins.
    ///
    /// The engine's [`EngineOptions::durability`] decides when this returns;
    /// [`Engine::commit_with`] chooses per commit.
    pub fn commit(&self, ops: &[Op], read_ts: Option<Ts>) -> Result<Ts> {
        self.commit_with(ops, read_ts, self.options.durability)
    }

    /// [`Engine::commit`], returning as `durability` says. A relaxed commit
    /// is visible at once. It also makes visible every commit before it,
    /// durable or not, so mixing modes relaxes visibility for everyone
    /// (never durability: a [`Durability::Group`] commit still returns only
    /// once durable).
    pub fn commit_with(
        &self,
        ops: &[Op],
        read_ts: Option<Ts>,
        durability: Durability,
    ) -> Result<Ts> {
        let latch = self.exclusive(Holder::Commit);
        if let Some(read_ts) = read_ts {
            self.check_ts(read_ts)?;
        }
        if !ops.iter().any(Op::writes) {
            return Ok(self.visible_ts());
        }
        self.check_keys(ops)?;
        if let Some(read_ts) = read_ts
            && let Some((what, winner)) = self.validate(ops, read_ts)?
        {
            // The winner may still be syncing. Report the conflict once it is
            // visible, so that a retry on a new snapshot sees it: otherwise a
            // retry could fail again, against the same invisible commit.
            let pending = (self.last_ts(), self.store.wal().next_lsn());
            drop(latch);
            if winner > self.visible_ts() {
                match durability {
                    Durability::Group => self.publish(pending.0, pending.1)?,
                    // Relaxed: visible without waiting for a sync, once its
                    // record and those before it are written.
                    Durability::Relaxed => {
                        self.store.wal().wait_written(pending.1)?;
                        self.visible_ts.fetch_max(pending.0, Ordering::AcqRel);
                    }
                }
            }
            return Err(conflict(&what, winner, read_ts));
        }
        let commit_ts = self.last_ts() + 1;
        let txn = self.store.begin()?;
        let created = self.apply_versions(txn.pager(), ops, commit_ts)?;
        txn.pager().set_root(TIMESTAMP_SLOT, commit_ts);
        // Clocks are set back sometimes. The log's time never goes back.
        let time = (self.options.clock)().max(txn.pager().root(TIME_SLOT));
        txn.pager().set_root(TIME_SLOT, time);
        let record = txn.place()?;
        let end = record.end();
        {
            let mut cache = lock(&self.directory_cache);
            for (tree, root) in created {
                cache.insert(
                    tree,
                    DirEntry {
                        ts: commit_ts,
                        root,
                    },
                );
            }
        }
        self.last_ts.store(commit_ts, Ordering::Release);
        self.commits.fetch_add(1, Ordering::Relaxed);
        drop(latch);
        // Written without the latch (M7 design, step 1b): a write can wait
        // behind a slow sync of the log, and nobody else should.
        record.write()?;
        match durability {
            Durability::Group => self.publish(commit_ts, end)?,
            Durability::Relaxed => {
                // Visible once it and every record before it are written; the
                // flusher makes it durable soon.
                self.store.wal().wait_written(end)?;
                self.visible_ts.fetch_max(commit_ts, Ordering::AcqRel);
                self.flusher.wanted();
            }
        }
        self.checkpoint_backstop();
        Ok(commit_ts)
    }

    /// Wait until the WAL is durable up to `end`, then make every commit up
    /// to `ts` visible. `(ts, end)` must have been read together under the
    /// latch: a commit's record, and those of every earlier commit, end at or
    /// before `end`.
    ///
    /// No list of pending commits is needed. Commit timestamps and WAL
    /// positions are both assigned under the exclusive latch, so they rise
    /// together, and the log becomes durable as a prefix. Once `end` is
    /// durable, so is every commit up to `ts`, even one whose own thread has
    /// not returned yet, so snapshots always see a durable prefix of history.
    fn publish(&self, ts: Ts, end: Lsn) -> Result<()> {
        self.store.wal().sync(end)?;
        self.visible_ts.fetch_max(ts, Ordering::AcqRel);
        Ok(())
    }

    /// Refuse keys too long for a page, before anything is written.
    fn check_keys(&self, ops: &[Op]) -> Result<()> {
        for op in ops {
            if let Op::Put { key, .. } = op
                && mvcc::stored_len(key) > self.max_stored_key
            {
                let max = self.max_stored_key - SUFFIX_LEN - 2;
                return Err(Error::InvalidArgument(format!(
                    "key of {} bytes exceeds the maximum of {max} bytes for this page size \
                     (each zero byte counts twice)",
                    key.len()
                )));
            }
        }
        Ok(())
    }

    /// First committer wins: a commit after `read_ts` that wrote a key the
    /// batch writes, or created or dropped a tree it touches, is a conflict.
    /// Returns the first one found (what it did, and its timestamp), or
    /// `None`. Pending commits count. Caller holds the latch alone, so no
    /// commit can slip in between.
    fn validate(&self, ops: &[Op], read_ts: Ts) -> Result<Option<(String, Ts)>> {
        let mut trees: HashMap<TreeId, Option<VersionedTree>> = HashMap::new();
        let mut keys: HashSet<(TreeId, &[u8])> = HashSet::new();
        for op in ops {
            let tree = op.tree();
            let versions = match trees.entry(tree) {
                Entry::Occupied(known) => known.into_mut(),
                Entry::Vacant(first) => {
                    let entry = self.newest_dir(tree)?;
                    if entry.ts > read_ts {
                        let what = format!("tree {tree} was created or dropped");
                        return Ok(Some((what, entry.ts)));
                    }
                    first.insert(entry.root.map(|root| self.tree(root)).transpose()?)
                }
            };
            let (Op::Put { key, .. } | Op::Delete { key, .. } | Op::Check { key, .. }) = op else {
                continue;
            };
            if !keys.insert((tree, key.as_slice())) {
                continue;
            }
            if let Some(versions) = versions
                && let Some((newest, _)) = versions.newest(key)?
                && newest.ts > read_ts
            {
                let what = format!("a key this batch writes in tree {tree} was written");
                return Ok(Some((what, newest.ts)));
            }
        }
        Ok(None)
    }

    /// Write `ops` as versions committed at `commit_ts`, inside the open
    /// store transaction. Returns the trees whose directory entry changed,
    /// with their new root (`None`: dropped).
    fn apply_versions(
        &self,
        pager: &Arc<Pager>,
        ops: &[Op],
        commit_ts: Ts,
    ) -> Result<HashMap<TreeId, Option<PageId>>> {
        /// A directory change made by this batch.
        struct Change {
            root: Option<PageId>,
            /// The tree was created by this batch, so nobody else can see it.
            created: bool,
        }
        let directory = self.directory()?;
        let mut changes: HashMap<TreeId, Change> = HashMap::new();
        let current = |tree: TreeId, changes: &HashMap<TreeId, Change>| match changes.get(&tree) {
            Some(change) => Ok(change.root),
            None => self.newest_dir(tree).map(|entry| entry.root),
        };
        for op in ops {
            match op {
                Op::Put { tree, key, value } => {
                    let root = match current(*tree, &changes)? {
                        Some(root) => root,
                        None => {
                            let created =
                                VersionedTree::create_owned(Arc::clone(pager), owner_of(*tree))?;
                            directory.put(
                                &dir_key(*tree),
                                commit_ts,
                                &root_value(created.root()),
                            )?;
                            changes.insert(
                                *tree,
                                Change {
                                    root: Some(created.root()),
                                    created: true,
                                },
                            );
                            created.root()
                        }
                    };
                    self.tree_to_write(*tree, root)?
                        .put(key, commit_ts, value)?;
                }
                Op::Delete { tree, key } => {
                    if let Some(root) = current(*tree, &changes)? {
                        let versions = self.tree_to_write(*tree, root)?;
                        if versions
                            .newest(key)?
                            .is_some_and(|(newest, _)| !newest.tombstone)
                        {
                            versions.put_tombstone(key, commit_ts)?;
                        }
                    }
                }
                Op::DropTree { tree } => {
                    if let Some(root) = current(*tree, &changes)? {
                        // Older snapshots may still read a tree that existed
                        // before this batch: vacuum frees it later. One this
                        // batch created is invisible to everyone: free it now.
                        if changes.get(tree).is_some_and(|change| change.created) {
                            self.tree(root)?.into_btree().destroy()?;
                        }
                        directory.put_tombstone(&dir_key(*tree), commit_ts)?;
                        changes.insert(
                            *tree,
                            Change {
                                root: None,
                                created: false,
                            },
                        );
                    }
                }
                Op::CreateTree { tree } => {
                    if current(*tree, &changes)?.is_none() {
                        let created =
                            VersionedTree::create_owned(Arc::clone(pager), owner_of(*tree))?;
                        directory.put(&dir_key(*tree), commit_ts, &root_value(created.root()))?;
                        changes.insert(
                            *tree,
                            Change {
                                root: Some(created.root()),
                                created: true,
                            },
                        );
                    }
                }
                Op::Check { .. } => {} // validated, never written
            }
        }
        Ok(changes
            .into_iter()
            .map(|(tree, change)| (tree, change.root))
            .collect())
    }

    /// Whether the WAL has grown past `times` × `checkpoint_wal_size` since
    /// the last checkpoint. (Read without the latch, a checkpoint may run in
    /// between: hence the saturating subtraction.)
    fn checkpoint_due(&self, times: u64) -> bool {
        let end = self.store.wal().next_lsn();
        let since = end.saturating_sub(self.store.pager().checkpoint_lsn());
        since >= self.options.checkpoint_wal_size.saturating_mul(times)
            && end >= lock(&self.checkpoints).retry_at
    }

    /// Checkpoint if the WAL has grown past `checkpoint_wal_size` since the
    /// last one, and no checkpoint is running. Returns whether it did. For
    /// the maintenance job: commits checkpoint only at twice that size
    /// ([`Engine::checkpoint_backstop`]), so that no request waits for one.
    pub fn checkpoint_if_due(&self) -> Result<bool> {
        if !self.checkpoint_due(1) {
            return Ok(false);
        }
        let Some(mut turn) = try_lock(&self.checkpointing) else {
            return Ok(false); // one is running
        };
        self.checkpoint_unlatched(&mut turn).map(|()| true)
    }

    /// After a commit or a slice of vacuum: checkpoint if nobody did, and the
    /// WAL has grown to twice `checkpoint_wal_size`. Takes the latch, so call
    /// it without.
    ///
    /// Who calls this has committed already. That the checkpoint fails does
    /// not change that, so it only shows in [`Engine::checkpoints`].
    fn checkpoint_backstop(&self) {
        if self.checkpoint_due(2)
            && let Some(mut turn) = try_lock(&self.checkpointing)
        {
            let _ = self.checkpoint_unlatched(&mut turn);
        }
    }

    /// Checkpoint, for a caller that holds the latch: the whole checkpoint
    /// happens under it. For those that must shorten the file, write both
    /// meta pages or start a new log; every other checkpoint is
    /// [`Engine::checkpoint_unlatched`]. The caller took its turn before the
    /// latch.
    fn run_checkpoint(&self, _turn: &mut Turn) -> Result<()> {
        let start = Instant::now();
        let result = self.store.checkpoint();
        self.count_checkpoint(start, &result);
        result
    }

    /// The checkpoint is done, or failed: remember how it went.
    fn count_checkpoint(&self, start: Instant, result: &Result<()>) {
        let mut state = lock(&self.checkpoints);
        match result {
            Ok(()) => {
                state.done += 1;
                state.failure = old_log(&self.store);
                state.retry_at = 0;
                state.last = Instant::now();
                state.took = start.elapsed();
            }
            Err(e) => {
                state.failed += 1;
                state.failure = Some(e.to_string());
                // Every commit would try again otherwise.
                let pause = self.options.checkpoint_wal_size / 8;
                state.retry_at = self.store.wal().next_lsn() + pause;
            }
        }
    }

    /// A checkpoint that holds the latch alone only to begin (M7 design, step
    /// 1). It copies its pages in slices under the shared latch, so reads go
    /// on and commits wait for a slice at most, and writes and syncs without
    /// the latch.
    fn checkpoint_unlatched(&self, _turn: &mut Turn) -> Result<()> {
        let start = Instant::now();
        let result = self.checkpoint_steps();
        self.count_checkpoint(start, &result);
        result
    }

    fn checkpoint_steps(&self) -> Result<()> {
        let begun = {
            let _w = self.exclusive(Holder::Checkpoint);
            self.store.begin_checkpoint()?
        };
        // Then no page write waits for a sync of the log, except that of a new
        // page that changes from now on.
        self.store.wal().sync(begun.redo_lsn())?;
        let pager = self.store.pager();
        let mut next = 0;
        while next < begun.pages() {
            // Copied under the shared latch, written after it (step 1b): a
            // slow write holds up no commit, and no reader of the page.
            let mut copies = Vec::with_capacity(CHECKPOINT_SLICE_PAGES);
            {
                let _reader = self.next_reader();
                let slice = Instant::now();
                let end = (next + CHECKPOINT_SLICE_PAGES).min(begun.pages());
                while next < end && slice.elapsed() < CHECKPOINT_SLICE_TIME {
                    copies.extend(pager.checkpoint_copy(&begun, next));
                    next += 1;
                }
            }
            let mut failed = None;
            for copy in copies {
                // Every copy is given back, even after a failure.
                if let Err(e) = pager.checkpoint_write(copy) {
                    failed.get_or_insert(e);
                }
            }
            if let Some(e) = failed {
                return Err(e);
            }
        }
        self.store.finish_checkpoint(&begun)
    }

    /// A checkpoint: what recovery needs moves from the log to the data
    /// file, and the log before it goes. Reads and commits go on meanwhile
    /// ([`Engine::checkpoint_unlatched`]).
    pub fn checkpoint(&self) -> Result<()> {
        let mut turn = lock(&self.checkpointing);
        self.checkpoint_unlatched(&mut turn)
    }

    /// A checkpoint under the latch, start to end, which also starts a new
    /// log segment: re-encryption needs that.
    fn checkpoint_latched(&self) -> Result<()> {
        let mut turn = lock(&self.checkpointing);
        let _w = self.exclusive(Holder::Checkpoint);
        self.run_checkpoint(&mut turn)
    }

    /// Checkpoint if the last one is at least `age` ago and something was
    /// written since. Returns whether it did.
    pub fn checkpoint_if_older_than(&self, age: Duration) -> Result<bool> {
        let written = self.store.wal().next_lsn() > self.store.pager().checkpoint_lsn();
        if !written || lock(&self.checkpoints).last.elapsed() < age {
            return Ok(false);
        }
        self.checkpoint().map(|()| true)
    }

    #[must_use]
    pub fn checkpoints(&self) -> Checkpoints {
        lock(&self.checkpoints).clone()
    }

    // --- trouble -----------------------------------------------------------------------

    /// Why the cluster should not be written to any more, if there is a reason.
    #[must_use]
    pub fn trouble(&self) -> Option<Trouble> {
        let failed = self.store.wal().failure();
        if let Some(why) = failed.or_else(|| self.store.pager().failure()) {
            return Some(Trouble::FailedSync(why));
        }
        lock(&self.damage).clone().map(Trouble::Damage)
    }

    /// Remember that something stored is damaged. Who gets an
    /// [`Error::Corruption`] from the engine reports it here; only the first
    /// one is kept, because the others may follow from it.
    pub fn report_damage(&self, what: &str) {
        lock(&self.damage).get_or_insert_with(|| what.to_owned());
    }

    /// The damage was repaired, or somebody decided to go on regardless.
    pub fn forget_damage(&self) {
        *lock(&self.damage) = None;
    }

    // --- the log archive ----------------------------------------------------------------

    /// Keep a copy of the log in `dir`, in a folder named after this cluster's
    /// history. [`Engine::archive_step`] brings it up to date, and the log
    /// stays here until then.
    ///
    /// Open the engine with [`StoreOptions::keep_log`], or the end of the log
    /// before a crash could be gone by now.
    pub fn start_archive(&self, dir: &Path) -> Result<ArchiveStart> {
        let open = || {
            let dir = dir.join(backup::hex(&self.history()));
            Archive::open(self.store.wal(), Arc::clone(&self.vfs), &dir)
        };
        let (archive, start) = match open()? {
            Some(archive) if archive.has_gap() => (archive, ArchiveStart::Gap),
            Some(archive) => (archive, ArchiveStart::Continued),
            None => {
                self.store.pager().start_new_history()?;
                self.checkpoint()?; // remembers it
                let archive = open()?.ok_or_else(|| {
                    Error::InvalidArgument("the log archive is not empty for a new history".into())
                })?;
                (archive, ArchiveStart::NewHistory)
            }
        };
        *lock(&self.archive) = Some(archive);
        self.store.release_log(); // the archive holds on to what it needs
        Ok(start)
    }

    /// Copy to the archive what became durable since the last time.
    pub fn archive_step(&self) -> Result<()> {
        match lock(&self.archive).as_mut() {
            Some(archive) => archive.step(self.store.wal()),
            None => Ok(()),
        }
    }

    /// Bytes of the log that the archive does not have yet; `None` without one.
    #[must_use]
    pub fn archive_behind(&self) -> Option<u64> {
        let end = self.store.wal().next_lsn();
        lock(&self.archive)
            .as_ref()
            .map(|archive| end.saturating_sub(archive.upto()))
    }

    /// Where the log that the archive does not have yet begins: everything
    /// before it is archived, and the log keeps the rest until it is. `None`
    /// without an archive.
    #[must_use]
    pub fn archive_upto(&self) -> Option<Lsn> {
        lock(&self.archive).as_ref().map(Archive::upto)
    }

    // --- integrity and statistics ----------------------------------------------------

    /// Verify every tree, including every version of every key and dropped
    /// trees that vacuum has not freed yet. Returns the trees that exist at
    /// the newest visible timestamp, with their number of keys.
    pub fn check(&self) -> Result<Vec<(TreeId, u64)>> {
        let _r = read(&self.latch);
        let last = self.last_ts();
        let visible = self.visible_ts();
        let directory = self.directory()?;
        directory.btree().check()?;
        let mut roots = HashSet::new();
        let mut out = Vec::new();
        for group in directory.groups(Bound::Unbounded)? {
            let group = group?;
            let tree = tree_number(&group.escaped)?;
            // The version visible at `visible`: the first one at or before it.
            let mut visible_root: Option<Option<PageId>> = None;
            for stored in group.versions {
                let ts = stored.version.ts;
                check_version_ts(ts, last, || format!("the directory entry of tree {tree}"))?;
                let root = if stored.version.tombstone {
                    None
                } else {
                    let root = parse_root(&directory.payload(stored.value)?, tree)?;
                    if !roots.insert(root) {
                        return Err(Error::Corruption(format!(
                            "two directory entries share root page {root}"
                        )));
                    }
                    self.check_tree(root, last)?;
                    Some(root)
                };
                if visible_root.is_none() && ts <= visible {
                    visible_root = Some(root);
                }
            }
            if let Some(Some(root)) = visible_root {
                out.push((tree, self.tree(root)?.count(visible)?));
            }
        }
        Ok(out)
    }

    /// The trees that exist as of `ts`.
    pub fn trees(&self, ts: Option<Ts>) -> Result<Vec<TreeId>> {
        let _r = read(&self.latch);
        let ts = self.read_ts(ts)?;
        let directory = self.directory()?;
        directory.btree().check()?;
        directory
            .scan(None, None, false, ts)?
            .map(|row| {
                let key = row?
                    .0
                    .try_into()
                    .map_err(|_| Error::Corruption("directory key is not a tree number".into()))?;
                Ok(TreeId::from_be_bytes(key))
            })
            .collect()
    }

    /// Verify one tree as of `ts`, with every version of every key in it.
    pub fn check_one(&self, tree: TreeId, ts: Option<Ts>) -> Result<()> {
        let _r = read(&self.latch);
        match self.root_at(tree, self.read_ts(ts)?)? {
            Some(root) => self.check_tree(root, self.last_ts()),
            None => Ok(()),
        }
    }

    /// Do without the free list from now on, because it is damaged: the pages
    /// on it are lost until a compaction finds them.
    pub fn give_up_free_list(&self) -> Result<()> {
        let _w = self.exclusive(Holder::Other);
        let txn = self.store.begin()?;
        txn.pager().unlist_free_pages();
        txn.append()?;
        Ok(())
    }

    fn check_tree(&self, root: PageId, last: Ts) -> Result<()> {
        let tree = self.tree(root)?;
        tree.btree().check()?;
        for group in tree.groups(Bound::Unbounded)? {
            let group = group?;
            mvcc::unescape(&group.escaped)?;
            for stored in &group.versions {
                check_version_ts(stored.version.ts, last, || {
                    format!("a version in the tree rooted at page {root}")
                })?;
            }
        }
        Ok(())
    }

    /// Pages of the data file.
    #[must_use]
    pub fn page_count(&self) -> u64 {
        self.store.pager().page_count()
    }

    #[must_use]
    pub fn stats(&self) -> EngineStats {
        let _r = read(&self.latch);
        let pager = self.store.pager();
        let visible = self.visible_ts();
        let (snapshots, oldest_snapshot_ts) = {
            let registry = lock(&self.snapshots);
            (registry.by_id.len(), registry.oldest())
        };
        EngineStats {
            page_size: pager.page_size(),
            page_count: pager.page_count(),
            free_pages: pager.free_count(),
            trees: self.directory().and_then(|d| d.count(visible)).unwrap_or(0),
            wal_lsn: self.store.wal().next_lsn(),
            checkpoint_lsn: pager.checkpoint_lsn(),
            wal_segments: self.store.wal().segment_count(),
            cache: pager.stats(),
            recovery: self.recovery,
            last_ts: self.last_ts(),
            visible_ts: visible,
            snapshots,
            oldest_snapshot_ts,
            commits: self.commits.load(Ordering::Relaxed),
            wal_syncs: self.store.wal().sync_count(),
            sync_times: self.store.wal().sync_times().summary(),
            latch: self.latch_times.summary(),
            wal_written: self.store.wal().appended_bytes(),
            last_commit_time: pager.root(TIME_SLOT),
            dirty_pages: pager.dirty_pages(),
            history: pager.history(),
        }
    }

    /// What recovery did when the engine was opened.
    #[must_use]
    pub fn recovery(&self) -> Recovery {
        self.recovery
    }

    /// Make every commit durable, also the relaxed ones, and checkpoint.
    /// Returns why the checkpoint failed, if it did. That loses nothing: the
    /// log has everything, and the next open replays it.
    pub fn finish(&self) -> Result<Option<Error>> {
        self.store.wal().sync(self.store.wal().next_lsn())?;
        // What the archive cannot get now, it gets after the next open.
        let _ = self.archive_step();
        Ok(self.checkpoint().err())
    }

    /// [`Engine::finish`], and release the cluster. Dropping without closing
    /// is safe too, as after a crash.
    pub fn close(self) -> Result<Option<Error>> {
        self.finish()
    }
}

/// Reads under one shared hold of the structure latch: no commit, vacuum or
/// checkpoint changes pages while it lives. Get one from [`Engine::reader`]
/// or [`Engine::try_reader`], and drop it soon: commits wait for it.
pub struct Reader<'a> {
    engine: &'a Engine,
    _latch: RwLockReadGuard<'a, ()>,
}

impl Reader<'_> {
    /// The value of `key` in `tree`.
    pub fn get(&self, tree: TreeId, key: &[u8], ts: Option<Ts>) -> Result<Option<Vec<u8>>> {
        let engine = self.engine;
        let ts = engine.read_ts(ts)?;
        match engine.root_at(tree, ts)? {
            Some(root) => engine.tree(root)?.get(key, ts),
            None => Ok(None),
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
        let limit = limit.unwrap_or(usize::MAX);
        Ok(self.chunk(tree, lo, hi, reverse, limit, usize::MAX, ts)?.0)
    }

    /// [`Reader::scan`], stopping once the entries read hold `max_bytes`:
    /// however big the values are, a chunk holds at most one entry more than
    /// that. Also returns whether it stopped early, so that entries may be
    /// left after the last one returned.
    #[allow(clippy::too_many_arguments)]
    pub fn chunk(
        &self,
        tree: TreeId,
        lo: Option<&[u8]>,
        hi: Option<&[u8]>,
        reverse: bool,
        limit: usize,
        max_bytes: usize,
        ts: Option<Ts>,
    ) -> Result<(Rows, bool)> {
        let engine = self.engine;
        let ts = engine.read_ts(ts)?;
        let mut rows = Vec::new();
        if limit == 0 {
            return Ok((rows, true));
        }
        let Some(root) = engine.root_at(tree, ts)? else {
            return Ok((rows, false));
        };
        let tree = engine.tree(root)?;
        let mut bytes = 0;
        for row in tree.scan(lo, hi, reverse, ts)? {
            let row = row?;
            bytes += row.0.len() + row.1.len();
            rows.push(row);
            if rows.len() >= limit || bytes >= max_bytes {
                return Ok((rows, true));
            }
        }
        Ok((rows, false))
    }

    /// Several point reads at one timestamp, in the order of `keys`. Stops
    /// once the values read hold `max_bytes`, after at least one key: the
    /// result then covers only the first keys.
    pub fn get_many(
        &self,
        tree: TreeId,
        keys: &[Vec<u8>],
        max_bytes: usize,
        ts: Option<Ts>,
    ) -> Result<Vec<Option<Vec<u8>>>> {
        let engine = self.engine;
        let ts = engine.read_ts(ts)?;
        let Some(root) = engine.root_at(tree, ts)? else {
            return Ok(vec![None; keys.len()]);
        };
        let tree = engine.tree(root)?;
        let mut values = Vec::new();
        let mut bytes = 0;
        for key in keys {
            let value = tree.get(key, ts)?;
            bytes += value.as_ref().map_or(0, Vec::len);
            values.push(value);
            if bytes >= max_bytes {
                break;
            }
        }
        Ok(values)
    }

    /// Read index entries in `ranges` and fetch the record each one points
    /// to, all at one timestamp. Index values are primary keys.
    ///
    /// Ranges are `[lo, hi)` and visited in order (reversed when `reverse`).
    /// With `dedupe`, a record reached by several entries (a multikey index)
    /// is returned once. At most `limit` records are returned. Returns the
    /// records and the number of index entries examined.
    #[allow(clippy::too_many_arguments)]
    pub fn index_fetch(
        &self,
        index: TreeId,
        primary: TreeId,
        ranges: &[KeyRange],
        reverse: bool,
        dedupe: bool,
        limit: Option<usize>,
        ts: Option<Ts>,
    ) -> Result<(Rows, u64)> {
        let engine = self.engine;
        let limit = limit.unwrap_or(usize::MAX);
        let ts = engine.read_ts(ts)?;
        let (Some(index_root), Some(primary_root)) =
            (engine.root_at(index, ts)?, engine.root_at(primary, ts)?)
        else {
            return Ok((Vec::new(), 0));
        };
        let index = engine.tree(index_root)?;
        let primary = engine.tree(primary_root)?;
        let mut seen = HashSet::new();
        let mut out = Vec::new();
        let mut examined = 0u64;
        let ordered: Box<dyn Iterator<Item = &KeyRange>> = if reverse {
            Box::new(ranges.iter().rev())
        } else {
            Box::new(ranges.iter())
        };
        'ranges: for (lo, hi) in ordered {
            for entry in index.scan(lo.as_deref(), hi.as_deref(), reverse, ts)? {
                let (_, pk) = entry?;
                examined += 1;
                if dedupe && !seen.insert(pk.clone()) {
                    continue;
                }
                if let Some(raw) = primary.get(&pk, ts)? {
                    out.push((pk, raw));
                    if out.len() >= limit {
                        break 'ranges;
                    }
                }
            }
        }
        Ok((out, examined))
    }

    /// Number of keys in `tree`. Walks every version, reading no values.
    pub fn count(&self, tree: TreeId, ts: Option<Ts>) -> Result<u64> {
        let engine = self.engine;
        let ts = engine.read_ts(ts)?;
        match engine.root_at(tree, ts)? {
            Some(root) => engine.tree(root)?.count(ts),
            None => Ok(0),
        }
    }

    /// Part of [`Reader::count`]: the keys from `from` on, until about
    /// `budget` versions were examined. Also returns the key to go on from,
    /// or `None` at the end.
    ///
    /// Counting a big tree takes long, and commits wait while a reader lives:
    /// count it in slices, each with a reader from [`Engine::next_reader`], at
    /// one registered `ts`.
    pub fn count_from(
        &self,
        tree: TreeId,
        from: Option<&[u8]>,
        budget: usize,
        ts: Option<Ts>,
    ) -> Result<(u64, Option<Vec<u8>>)> {
        let engine = self.engine;
        let ts = engine.read_ts(ts)?;
        match engine.root_at(tree, ts)? {
            Some(root) => engine.tree(root)?.count_from(from, budget, ts),
            None => Ok((0, None)),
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
