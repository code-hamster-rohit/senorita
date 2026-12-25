//! An in-memory file system that simulates power loss and disk faults.
//!
//! It tracks two versions of everything: what the program currently sees,
//! and what has been made durable by a sync. [`MemVfs::crash`] throws away
//! what was never synced, the way a power cut does:
//!
//! * File data: each unsynced write is split at 512-byte sector boundaries,
//!   and each sector independently survives or is lost. That produces torn
//!   writes and out-of-order persistence. Unsynced size changes may or may not
//!   survive.
//! * Directory changes (create, rename, remove, mkdir): a journaling file
//!   system commits metadata in order, so a random *prefix* of the unsynced
//!   changes survives. A rename is therefore atomic: after a crash the file
//!   has either its old name or its new one.
//!
//! [`Faults`] injects failed syncs, reads and writes, and a full disk. File syncs
//! are counted ([`MemVfs::sync_count`]), and each kind of I/O can be held, to
//! stop a commit inside its `fsync`, for example ([`MemVfs::hold_syncs`]).
//!
//! As on Windows, a file handle does one I/O at a time: a sync in progress,
//! or held, holds up that handle's reads and writes, but not another
//! handle's. (Windows serializes I/O on a synchronous handle. The WAL and the
//! pager sync through a handle of their own for that reason, and this makes the
//! tests notice if they stop doing so.)

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::io;
use std::path::{Component, Path};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};

use super::{OpenMode, Vfs, VfsFile, VfsLock, locked_error};

const SECTOR: u64 = 512;

/// Faults to inject. Counters decrease each time a fault fires.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Faults {
    /// Fail this many upcoming syncs (`sync_data`, `sync_all`, `sync_dir`).
    pub fail_syncs: u32,
    /// Fail this many upcoming writes, half-way: some of the first sectors
    /// are written.
    pub fail_writes: u32,
    /// Fail this many upcoming reads.
    pub fail_reads: u32,
    /// Give this many upcoming reads a wrong byte, as when somebody writes
    /// there just then.
    pub spoil_reads: u32,
    /// Fail this many upcoming removals of a file, as when another program
    /// has it open.
    pub fail_removes: u32,
    /// Total bytes all files may hold; growing past it fails with
    /// `StorageFull`. A write puts there what fits.
    pub space_limit: Option<u64>,
    /// Let this many more changes through (writes, syncs, creates, renames,
    /// removals), then fail every one. Followed by [`MemVfs::crash`], this is
    /// a crash at a chosen moment.
    pub stop_after: Option<u32>,
}

/// What a simulated crash keeps.
#[derive(Clone, Copy, Debug)]
pub enum Crash {
    /// Random, but reproducible from the seed: some unsynced changes survive.
    Random(u64),
    /// The worst case: every unsynced change is lost.
    LoseUnsynced,
    /// The luckiest case: every unsynced change survives.
    KeepUnsynced,
}

/// A simulated file system. Clones share the same state, like two handles to
/// one disk.
#[derive(Clone, Debug, Default)]
pub struct MemVfs {
    state: Arc<Mutex<State>>,
    syncs: Arc<Gate>,
    reads: Arc<Gate>,
    writes: Arc<Gate>,
}

/// Counts file I/O of one kind, and holds it while a test wants.
#[derive(Debug, Default)]
struct Gate {
    count: AtomicU64,
    held: Mutex<Held>,
    released: Condvar,
}

#[derive(Debug, Default)]
struct Held {
    on: bool,
    /// How many wait for the release.
    waiting: usize,
}

impl Gate {
    fn held(&self) -> MutexGuard<'_, Held> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn hold(&self) {
        self.held().on = true;
    }

    fn release(&self) {
        self.held().on = false;
        self.released.notify_all();
    }

    /// One I/O passes, after waiting while they are held.
    fn pass(&self) {
        let mut held = self.held();
        if held.on {
            held.waiting += 1;
            while held.on {
                held = self
                    .released
                    .wait(held)
                    .unwrap_or_else(PoisonError::into_inner);
            }
            held.waiting -= 1;
        }
        drop(held);
        self.count.fetch_add(1, Ordering::SeqCst);
    }
}

#[derive(Debug, Default)]
struct State {
    generation: u64,
    next_inode: u64,
    inodes: HashMap<u64, Inode>,
    durable_ns: Namespace,
    current_ns: Namespace,
    pending_ns: Vec<NsOp>,
    locks: HashSet<String>,
    faults: Faults,
}

#[derive(Clone, Debug, Default)]
struct Namespace {
    files: BTreeMap<String, u64>,
    dirs: BTreeSet<String>,
}

#[derive(Debug)]
enum NsOp {
    Create(String, u64),
    Remove(String),
    Rename(String, String),
    Mkdir(String),
}

impl Namespace {
    fn apply(&mut self, op: &NsOp) {
        match op {
            NsOp::Create(path, inode) => {
                self.files.insert(path.clone(), *inode);
            }
            NsOp::Remove(path) => {
                self.files.remove(path);
            }
            NsOp::Rename(from, to) => {
                if let Some(inode) = self.files.remove(from) {
                    self.files.insert(to.clone(), inode);
                }
            }
            NsOp::Mkdir(path) => {
                self.dirs.insert(path.clone());
            }
        }
    }

    fn is_dir(&self, key: &str) -> bool {
        key.is_empty() || self.dirs.contains(key)
    }
}

#[derive(Debug, Default)]
struct Inode {
    durable: Vec<u8>,
    current: Vec<u8>,
    pending: Vec<DataOp>,
    /// Where the sectors begin that cannot be read ([`MemVfs::break_sector`]).
    bad: Vec<u64>,
}

#[derive(Debug)]
enum DataOp {
    Write { offset: u64, data: Vec<u8> },
    SetLen(u64),
}

/// `splitmix64`: tiny, fast and good enough to pick crash outcomes.
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
}

/// Decides, during a crash, which unsynced changes survive.
struct Survival {
    rng: Option<Rng>,
    keep_all: bool,
}

impl Survival {
    fn new(how: Crash) -> Self {
        match how {
            Crash::Random(seed) => Self {
                rng: Some(Rng(seed)),
                keep_all: false,
            },
            Crash::LoseUnsynced => Self {
                rng: None,
                keep_all: false,
            },
            Crash::KeepUnsynced => Self {
                rng: None,
                keep_all: true,
            },
        }
    }

    fn survives(&mut self) -> bool {
        match &mut self.rng {
            Some(rng) => rng.next() & 1 == 1,
            None => self.keep_all,
        }
    }

    /// How many of `n` ordered changes survive.
    fn prefix(&mut self, n: usize) -> usize {
        match &mut self.rng {
            Some(rng) => usize::try_from(rng.next() % (n as u64 + 1)).unwrap_or(n),
            None if self.keep_all => n,
            None => 0,
        }
    }
}

fn key(path: &Path) -> io::Result<String> {
    let mut parts = Vec::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => parts.push(part.to_str().ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "path is not valid UTF-8")
            })?),
            Component::CurDir => {}
            _ => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "MemVfs paths must be relative, without '..'",
                ));
            }
        }
    }
    Ok(parts.join("/"))
}

fn parent(key: &str) -> &str {
    key.rsplit_once('/').map_or("", |(dir, _)| dir)
}

fn not_found(what: &str) -> io::Error {
    io::Error::new(io::ErrorKind::NotFound, format!("{what} not found"))
}

fn write_into(content: &mut Vec<u8>, offset: u64, data: &[u8]) -> io::Result<()> {
    let start = usize::try_from(offset)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "offset too large"))?;
    let end = start + data.len();
    if content.len() < end {
        content.resize(end, 0);
    }
    content[start..end].copy_from_slice(data);
    Ok(())
}

fn to_usize(len: u64) -> io::Result<usize> {
    usize::try_from(len).map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "size too large"))
}

impl MemVfs {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // A panic while holding the lock cannot leave the state half-updated in
        // a way that matters for tests, so recover from poisoning.
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Let every read fail from now on that touches byte `at` of the file at
    /// `path`, or another one of its sector.
    pub fn break_sector(&self, path: &Path, at: u64) {
        let sector = at / SECTOR * SECTOR;
        self.state().inode_at(path).bad.push(sector);
    }

    /// Drop what was written to the file at `path` since its last sync, as a
    /// system may do if the disk does not take it. Who has the file open goes
    /// on with what the disk has.
    pub fn lose_unsynced(&self, path: &Path) {
        let mut st = self.state();
        let inode = st.inode_at(path);
        inode.current.clone_from(&inode.durable);
        inode.pending.clear();
    }

    /// Replace the fault settings.
    pub fn set_faults(&self, faults: Faults) {
        self.state().faults = faults;
    }

    /// The current fault settings, including counters already used up.
    #[must_use]
    pub fn faults(&self) -> Faults {
        self.state().faults.clone()
    }

    /// File syncs (`sync_data`, `sync_all`) started so far.
    #[must_use]
    pub fn sync_count(&self) -> u64 {
        self.syncs.count.load(Ordering::SeqCst)
    }

    /// Make every file sync wait until [`MemVfs::release_syncs`].
    pub fn hold_syncs(&self) {
        self.syncs.hold();
    }

    /// Let held syncs, and later ones, go ahead.
    pub fn release_syncs(&self) {
        self.syncs.release();
    }

    /// Syncs waiting right now because syncs are held.
    #[must_use]
    pub fn held_syncs(&self) -> usize {
        self.syncs.held().waiting
    }

    /// Make every read of a file wait until [`MemVfs::release_reads`].
    pub fn hold_reads(&self) {
        self.reads.hold();
    }

    pub fn release_reads(&self) {
        self.reads.release();
    }

    /// Reads waiting right now because reads are held.
    #[must_use]
    pub fn held_reads(&self) -> usize {
        self.reads.held().waiting
    }

    /// Make every write to a file wait until [`MemVfs::release_writes`].
    pub fn hold_writes(&self) {
        self.writes.hold();
    }

    pub fn release_writes(&self) {
        self.writes.release();
    }

    /// Writes waiting right now because writes are held.
    #[must_use]
    pub fn held_writes(&self) -> usize {
        self.writes.held().waiting
    }

    /// Simulate a power cut and restart.
    ///
    /// Unsynced changes are kept or lost according to `how`. All open file
    /// handles and locks become invalid, as they would after a reboot.
    pub fn crash(&self, how: Crash) {
        let mut st = self.state();
        let mut survival = Survival::new(how);

        let kept = survival.prefix(st.pending_ns.len());
        let mut ns = st.durable_ns.clone();
        for op in &st.pending_ns[..kept] {
            ns.apply(op);
        }
        st.durable_ns = ns.clone();
        st.current_ns = ns;
        st.pending_ns.clear();

        let mut ids: Vec<u64> = st.inodes.keys().copied().collect();
        ids.sort_unstable(); // deterministic for a given seed
        for id in ids {
            let inode = st.inodes.get_mut(&id).expect("inode listed above");
            let mut content = inode.durable.clone();
            for op in &inode.pending {
                match op {
                    DataOp::Write { offset, data } => {
                        let mut pos = 0usize;
                        while pos < data.len() {
                            let at = offset + pos as u64;
                            let to_boundary = (at / SECTOR + 1) * SECTOR - at;
                            let end = data
                                .len()
                                .min(pos + usize::try_from(to_boundary).unwrap_or(usize::MAX));
                            if survival.survives() {
                                // Offsets were validated when the write happened.
                                let _ = write_into(&mut content, at, &data[pos..end]);
                            }
                            pos = end;
                        }
                    }
                    DataOp::SetLen(len) => {
                        if survival.survives() {
                            content.resize(usize::try_from(*len).unwrap_or(content.len()), 0);
                        }
                    }
                }
            }
            inode.current.clone_from(&content);
            inode.durable = content;
            inode.pending.clear();
        }

        st.generation += 1;
        st.locks.clear();
    }
}

impl State {
    /// Called before every change to the disk.
    fn change(&mut self) -> io::Result<()> {
        match &mut self.faults.stop_after {
            Some(0) => Err(io::Error::other("injected stop")),
            Some(left) => {
                *left -= 1;
                Ok(())
            }
            None => Ok(()),
        }
    }

    fn inode_at(&mut self, path: &Path) -> &mut Inode {
        let inode = self.current_ns.files[&key(path).expect("a path of the tests")];
        self.inodes.entry(inode).or_default()
    }

    fn take_sync_fault(&mut self) -> io::Result<()> {
        self.change()?;
        if self.faults.fail_syncs > 0 {
            self.faults.fail_syncs -= 1;
            return Err(io::Error::other("injected fsync failure"));
        }
        Ok(())
    }

    fn length(&self, inode: u64) -> u64 {
        self.inodes[&inode].current.len() as u64
    }

    /// How long a file can be: as long as it is, or longer if there is space.
    fn room(&self, inode: u64) -> u64 {
        let Some(limit) = self.faults.space_limit else {
            return u64::MAX;
        };
        let files = self.current_ns.files.values();
        let others: u64 = files
            .filter(|&&other| other != inode)
            .map(|&other| self.length(other))
            .sum();
        limit.saturating_sub(others).max(self.length(inode))
    }

    fn write(&mut self, inode: u64, offset: u64, data: &[u8]) -> io::Result<()> {
        let inode = self.inodes.get_mut(&inode).expect("open inode exists");
        write_into(&mut inode.current, offset, data)?;
        inode.pending.push(DataOp::Write {
            offset,
            data: data.to_vec(),
        });
        Ok(())
    }

    /// A write that fails on the way: whole sectors of it, up to position
    /// `end` of the file, are written.
    fn write_some(&mut self, inode: u64, offset: u64, data: &[u8], end: u64) -> io::Result<()> {
        let sectors = (end / SECTOR * SECTOR).saturating_sub(offset);
        let some = usize::try_from(sectors).map_or(data.len(), |n| n.min(data.len()));
        if some > 0 {
            self.write(inode, offset, &data[..some])?;
        }
        Ok(())
    }
}

fn disk_full() -> io::Error {
    io::Error::new(io::ErrorKind::StorageFull, "injected disk full")
}

#[derive(Debug)]
struct MemFile {
    vfs: MemVfs,
    inode: u64,
    generation: u64,
    /// Held for each I/O on this handle (see the module docs).
    busy: Mutex<()>,
}

impl MemFile {
    fn busy(&self) -> MutexGuard<'_, ()> {
        self.busy.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// One I/O on this handle: it waits for the handle's other I/O.
    fn with_inode<T>(&self, f: impl FnOnce(&mut State) -> io::Result<T>) -> io::Result<T> {
        let _busy = self.busy();
        self.inode_op(f)
    }

    /// The same for I/O that can be held: the handle stays busy meanwhile.
    fn through<T>(
        &self,
        gate: &Gate,
        f: impl FnOnce(&mut State) -> io::Result<T>,
    ) -> io::Result<T> {
        let _busy = self.busy();
        gate.pass();
        self.inode_op(f)
    }

    fn inode_op<T>(&self, f: impl FnOnce(&mut State) -> io::Result<T>) -> io::Result<T> {
        let mut st = self.vfs.state();
        if st.generation != self.generation {
            return Err(io::Error::other(
                "stale file handle: the simulated machine crashed",
            ));
        }
        f(&mut st)
    }
}

impl VfsFile for MemFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> io::Result<usize> {
        self.through(&self.vfs.reads, |st| {
            if st.faults.fail_reads > 0 {
                st.faults.fail_reads -= 1;
                return Err(io::Error::other("injected read failure"));
            }
            let inode = &st.inodes[&self.inode];
            let end = offset.saturating_add(buf.len() as u64);
            if inode.bad.iter().any(|&at| at < end && offset < at + SECTOR) {
                return Err(io::Error::from_raw_os_error(23)); // ERROR_CRC
            }
            let content = &inode.current;
            let Ok(start) = usize::try_from(offset) else {
                return Ok(0);
            };
            if start >= content.len() {
                return Ok(0);
            }
            let n = buf.len().min(content.len() - start);
            buf[..n].copy_from_slice(&content[start..start + n]);
            if st.faults.spoil_reads > 0 {
                st.faults.spoil_reads -= 1;
                buf[n / 2] ^= 1;
            }
            Ok(n)
        })
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        self.through(&self.vfs.writes, |st| {
            st.change()?;
            let end = offset
                .checked_add(buf.len() as u64)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "offset overflow"))?;
            let room = st.room(self.inode);
            if st.faults.fail_writes > 0 {
                st.faults.fail_writes -= 1;
                let half = offset + buf.len() as u64 / 2;
                st.write_some(self.inode, offset, buf, half.min(room))?;
                return Err(io::Error::other("injected write failure"));
            }
            if end > room {
                st.write_some(self.inode, offset, buf, room)?;
                return Err(disk_full());
            }
            st.write(self.inode, offset, buf)?;
            // The disk takes another sector for one that is written anew.
            let inode = st.inodes.entry(self.inode).or_default();
            inode.bad.retain(|&at| at < offset || at + SECTOR > end);
            Ok(())
        })
    }

    fn size(&self) -> io::Result<u64> {
        self.with_inode(|st| Ok(st.length(self.inode)))
    }

    /// As early as it can be: whoever takes this for the end of a record that
    /// ends with zeros is to be noticed.
    fn written_end(&self) -> io::Result<u64> {
        const ZEROS: [u8; 4096] = [0; 4096];
        self.with_inode(|st| {
            let mut content = st.inodes[&self.inode].current.as_slice();
            while let Some(rest) = content.strip_suffix(&ZEROS) {
                content = rest;
            }
            let last = content.iter().rposition(|&b| b != 0);
            Ok(last.map_or(0, |last| last as u64 + 1))
        })
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.with_inode(|st| {
            let new_len = to_usize(len)?;
            st.change()?;
            if len > st.room(self.inode) {
                return Err(disk_full());
            }
            let inode = st.inodes.get_mut(&self.inode).expect("open inode exists");
            inode.current.resize(new_len, 0);
            inode.pending.push(DataOp::SetLen(len));
            Ok(())
        })
    }

    fn sync_data(&self) -> io::Result<()> {
        self.through(&self.vfs.syncs, |st| {
            st.take_sync_fault()?;
            let inode = st.inodes.get_mut(&self.inode).expect("open inode exists");
            inode.durable.clone_from(&inode.current);
            inode.pending.clear();
            Ok(())
        })
    }

    fn sync_all(&self) -> io::Result<()> {
        self.sync_data()
    }
}

#[derive(Debug)]
struct MemLock {
    vfs: MemVfs,
    key: String,
    generation: u64,
}

impl VfsLock for MemLock {}

impl Drop for MemLock {
    fn drop(&mut self) {
        let mut st = self.vfs.state();
        if st.generation == self.generation {
            st.locks.remove(&self.key);
        }
    }
}

impl Vfs for MemVfs {
    fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Box<dyn VfsFile>> {
        let key = key(path)?;
        let mut st = self.state();
        if !st.current_ns.is_dir(parent(&key)) {
            return Err(not_found("parent directory"));
        }
        if st.current_ns.dirs.contains(&key) {
            return Err(io::Error::new(
                io::ErrorKind::IsADirectory,
                "path is a directory",
            ));
        }
        let inode = match (st.current_ns.files.get(&key).copied(), mode) {
            (Some(_), OpenMode::CreateNew) => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "file already exists",
                ));
            }
            (Some(inode), _) => inode,
            (None, OpenMode::Open) => return Err(not_found("file")),
            (None, _) => {
                st.change()?;
                st.next_inode += 1;
                let inode = st.next_inode;
                st.inodes.insert(inode, Inode::default());
                st.current_ns.files.insert(key.clone(), inode);
                st.pending_ns.push(NsOp::Create(key, inode));
                inode
            }
        };
        Ok(Box::new(MemFile {
            vfs: self.clone(),
            inode,
            generation: st.generation,
            busy: Mutex::new(()),
        }))
    }

    fn exists(&self, path: &Path) -> io::Result<bool> {
        let key = key(path)?;
        let st = self.state();
        Ok(st.current_ns.files.contains_key(&key) || st.current_ns.is_dir(&key))
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        let key = key(path)?;
        let mut st = self.state();
        st.change()?;
        if !st.current_ns.files.contains_key(&key) {
            return Err(not_found("file"));
        }
        if st.faults.fail_removes > 0 {
            st.faults.fail_removes -= 1;
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "injected sharing violation",
            ));
        }
        st.current_ns.files.remove(&key);
        st.pending_ns.push(NsOp::Remove(key));
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let (from, to) = (key(from)?, key(to)?);
        let mut st = self.state();
        if !st.current_ns.is_dir(parent(&to)) {
            return Err(not_found("target directory"));
        }
        st.change()?;
        let Some(inode) = st.current_ns.files.remove(&from) else {
            return Err(not_found("file"));
        };
        st.current_ns.files.insert(to.clone(), inode);
        st.pending_ns.push(NsOp::Rename(from, to));
        Ok(())
    }

    fn create_dir_all(&self, path: &Path) -> io::Result<()> {
        let key = key(path)?;
        let mut st = self.state();
        let mut prefix = String::new();
        for part in key.split('/').filter(|p| !p.is_empty()) {
            if !prefix.is_empty() {
                prefix.push('/');
            }
            prefix.push_str(part);
            if st.current_ns.files.contains_key(&prefix) {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "a file is in the way",
                ));
            }
            if st.current_ns.dirs.insert(prefix.clone()) {
                st.pending_ns.push(NsOp::Mkdir(prefix.clone()));
            }
        }
        Ok(())
    }

    fn list_dir(&self, path: &Path) -> io::Result<Vec<String>> {
        let key = key(path)?;
        let st = self.state();
        if !st.current_ns.is_dir(&key) {
            return Err(not_found("directory"));
        }
        let ns = &st.current_ns;
        let mut names: Vec<String> = ns
            .files
            .keys()
            .chain(ns.dirs.iter())
            .filter(|entry| parent(entry) == key)
            .map(|entry| entry.rsplit('/').next().unwrap_or(entry).to_string())
            .collect();
        names.sort();
        Ok(names)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        let key = key(path)?;
        let mut st = self.state();
        if !st.current_ns.is_dir(&key) {
            return Err(not_found("directory"));
        }
        st.take_sync_fault()?;
        // Like a journal commit, this makes every earlier metadata change durable.
        st.durable_ns = st.current_ns.clone();
        st.pending_ns.clear();
        Ok(())
    }

    fn try_lock(&self, path: &Path, _owner: &str) -> io::Result<Box<dyn VfsLock>> {
        let key = key(path)?;
        let mut st = self.state();
        if !st.locks.insert(key.clone()) {
            return Err(locked_error(path, ""));
        }
        Ok(Box::new(MemLock {
            vfs: self.clone(),
            key,
            generation: st.generation,
        }))
    }
}
