//! Write-ahead log (readme section 8.5).
//!
//! The log is a sequence of records in preallocated segment files
//! (`wal/<segment number in hex>.wal`). An LSN is a record's byte position in
//! the whole log, so LSNs only grow.
//!
//! ```text
//! segment header (32 bytes): magic "SNRTAWAL" | u32 version | u32 crc
//!                            | u64 segment number | u64 LSN of its first record
//! record: u32 payload length | u32 crc | u64 LSN | u8 kind | u32 data key
//!         | payload   (the crc covers everything but itself)
//! ```
//!
//! With a data key other than 0, the payload is encrypted: it is a nonce (24
//! bytes), a tag (16) and the ciphertext, and its length counts all three.
//!
//! * **Group commit:** [`Wal::sync`] makes one thread the leader; it syncs
//!   once for every record appended so far, and the others wait for it.
//!   Callers append under their own lock and sync after releasing it, so
//!   several commits can share one sync.
//! * **Failed `fsync` is fatal:** after one, the log refuses all work until
//!   the process restarts and recovers (the PostgreSQL "fsyncgate" lesson).
//! * **Recovery** reads forward from the checkpoint and stops at the first
//!   record that is incomplete or damaged: a crash can tear the unsynced
//!   tail. If a later segment exists, the earlier one was fully synced before
//!   it was created, so damage there is reported as corruption instead. So is
//!   a record with the right checksum that does not decrypt: no crash makes
//!   one.
//! * **Segments are made ahead** ([`Wal::prepare_segment`]): the file of the
//!   next one exists, at its full size and durable, before it is needed, and
//!   gets its header only when it starts. One that never started has no
//!   valid header, so recovery deletes it, as a segment whose creation a
//!   crash interrupted.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::time::Instant;

use crate::checksum::{crc32c, crc32c_append};
use crate::crypto::{KeyRing, NONCE_LEN, Place, Stamp, TAG_LEN};
use crate::error::{Error, Result};
use crate::metrics::Histogram;
use crate::pager::{LogSync, Lsn};
use crate::vfs::{OpenMode, Vfs, VfsFile};

mod archive;
pub use archive::{Archive, Hold, copy_log};

/// The same tests again, on encrypted files.
#[cfg(test)]
#[path = "tests.rs"]
mod encrypted_tests;
#[cfg(test)]
mod tests;

pub const RECORD_HEADER: usize = 21;
/// What encryption adds to a payload: the nonce and the tag before it.
const SEAL_LEN: usize = NONCE_LEN + TAG_LEN;
pub(crate) const SEGMENT_HEADER: usize = 32;
const SEGMENT_MAGIC: &[u8; 8] = b"SNRTAWAL";
/// Version 2 (M4): records name their data key, and can be encrypted.
const WAL_VERSION: u32 = 2;

/// Record kind for a transaction commit.
pub const KIND_COMMIT: u8 = 1;

/// Where a record was appended.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Appended {
    pub lsn: Lsn,
    /// The LSN just past the record: sync up to it to make it durable.
    pub end: Lsn,
}

#[derive(Clone, Copy, Debug)]
pub struct WalOptions {
    /// Size each segment is preallocated to. A single larger record still fits:
    /// its segment simply grows.
    pub segment_size: u64,
}

impl Default for WalOptions {
    fn default() -> Self {
        Self {
            segment_size: 64 * 1024 * 1024,
        }
    }
}

/// A record read back during recovery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub lsn: Lsn,
    pub kind: u8,
    pub payload: Vec<u8>,
}

/// What to do after a record that recovery handed out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Replay {
    Continue,
    /// The log ends before this record: it and all that follows are erased.
    Stop,
}

/// What recovery found.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct WalRecovery {
    /// The checkpoint LSN recovery started from.
    pub start_lsn: Lsn,
    /// The end of the valid log; new records continue from here.
    pub end_lsn: Lsn,
    /// Records at or after `start_lsn` handed to the caller.
    pub records: u64,
    /// Non-zero bytes after the end of the log: a torn tail from a crash. They
    /// are erased so they can never be mistaken for records later.
    pub trailing_garbage: u64,
}

struct Segment {
    number: u64,
    first_lsn: Lsn,
}

struct Writer {
    /// The current segment, for appends.
    file: Arc<dyn VfsFile>,
    /// A second handle to the same segment, for syncs. Windows serializes
    /// I/O on a synchronous handle, so a sync through `file` would hold up the
    /// next append (made inside the engine's latch) until it finished, and
    /// no two commits would ever share a sync. A sync flushes the whole file,
    /// whichever handle wrote to it.
    sync_file: Arc<dyn VfsFile>,
    number: u64,
    offset: u64,
    next_lsn: Lsn,
    segments: Vec<Segment>,
    /// Records that have their place in the log but are not written yet
    /// ([`Wal::place`]), by LSN: all in the current segment.
    placed: BTreeSet<Lsn>,
}

impl Writer {
    /// Everything before this LSN is written to the operating system.
    fn written_upto(&self) -> Lsn {
        self.placed.first().copied().unwrap_or(self.next_lsn)
    }
}

/// A record with its place in the log, to be written with [`Wal::write`]
/// (M7 design, step 1b): the engine places records while it holds its
/// latch, and writes them after letting it go.
#[must_use = "a placed record must be written, or the log stops there"]
pub struct Pending {
    lsn: Lsn,
    end: Lsn,
    file: Arc<dyn VfsFile>,
    offset: u64,
    /// `None`: written already, when it was placed.
    bytes: Option<Vec<u8>>,
}

impl Pending {
    /// The record's LSN.
    #[must_use]
    pub fn lsn(&self) -> Lsn {
        self.lsn
    }

    /// The LSN just past the record: sync up to it to make it durable.
    #[must_use]
    pub fn end(&self) -> Lsn {
        self.end
    }
}

struct SyncState {
    durable: Lsn,
    syncing: bool,
    failed: Option<String>,
}

/// The next segment, made ahead ([`Wal::prepare_segment`]): its file has
/// its size and is durable, but its header is still empty.
struct Spare {
    number: u64,
    file: Arc<dyn VfsFile>,
    sync_file: Arc<dyn VfsFile>,
}

/// The write-ahead log. Thread-safe.
pub struct Wal {
    vfs: Arc<dyn Vfs>,
    dir: PathBuf,
    options: WalOptions,
    keys: Arc<KeyRing>,
    writer: Mutex<Writer>,
    /// The number of the segment that appends go to: [`Writer::number`], for
    /// [`Wal::prepare_segment`], which never waits for the writer. It changes
    /// only while `spare` is locked.
    current: AtomicU64,
    /// The next segment, if it was made ahead. Locked after `writer`, never
    /// before it.
    spare: Mutex<Option<Spare>>,
    /// Signalled, with `writer`, whenever a placed record is written.
    written: Condvar,
    sync_state: Mutex<SyncState>,
    synced: Condvar,
    /// Syncs that made records durable (group commits and segment changes).
    syncs: AtomicU64,
    /// How long those took.
    sync_times: Histogram,
    /// Bytes of records since the log was opened.
    appended: AtomicU64,
    /// Positions from which somebody still needs the log ([`Wal::hold`]).
    holds: Mutex<BTreeMap<u64, Lsn>>,
}

impl std::fmt::Debug for Wal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Wal")
            .field("dir", &self.dir)
            .field("next_lsn", &self.next_lsn())
            .finish_non_exhaustive()
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

fn segment_path(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("{number:016x}.wal"))
}

pub(crate) fn parse_segment_name(name: &str) -> Option<u64> {
    let hex = name.strip_suffix(".wal")?;
    (hex.len() == 16)
        .then(|| u64::from_str_radix(hex, 16).ok())
        .flatten()
}

fn segment_header(number: u64, first_lsn: Lsn) -> [u8; SEGMENT_HEADER] {
    let mut h = [0u8; SEGMENT_HEADER];
    h[0..8].copy_from_slice(SEGMENT_MAGIC);
    h[8..12].copy_from_slice(&WAL_VERSION.to_le_bytes());
    h[16..24].copy_from_slice(&number.to_le_bytes());
    h[24..32].copy_from_slice(&first_lsn.to_le_bytes());
    let crc = header_crc(&h);
    h[12..16].copy_from_slice(&crc.to_le_bytes());
    h
}

fn header_crc(h: &[u8]) -> u32 {
    crate::checksum::crc32c_append(crc32c(&h[0..12]), &h[16..32])
}

/// `Ok(None)` for a header that is not valid (torn or never written).
pub(crate) fn parse_segment_header(h: &[u8]) -> Result<Option<(u64, Lsn)>> {
    if h.len() < SEGMENT_HEADER || &h[0..8] != SEGMENT_MAGIC {
        return Ok(None);
    }
    let version = u32::from_le_bytes(h[8..12].try_into().expect("4 bytes"));
    if version != WAL_VERSION {
        let age = if version > WAL_VERSION {
            "a newer"
        } else {
            "an older"
        };
        return Err(Error::Format(format!(
            "WAL written by {age} Senorita (WAL version {version}; this build reads only \
             version {WAL_VERSION})"
        )));
    }
    let crc = u32::from_le_bytes(h[12..16].try_into().expect("4 bytes"));
    if crc != header_crc(h) {
        return Ok(None);
    }
    let number = u64::from_le_bytes(h[16..24].try_into().expect("8 bytes"));
    let first = u64::from_le_bytes(h[24..32].try_into().expect("8 bytes"));
    Ok(Some((number, first)))
}

/// The checksum of a whole record: of everything but the checksum itself.
fn record_crc(head: &[u8], payload: &[u8]) -> u32 {
    let crc = crc32c_append(crc32c(&head[..4]), &head[8..]);
    crc32c_append(crc, payload)
}

/// The bytes of a record, encrypted if the cluster is.
fn encode_record(lsn: Lsn, kind: u8, payload: &[u8], keys: &KeyRing) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(RECORD_HEADER + SEAL_LEN + payload.len());
    out.resize(RECORD_HEADER, 0);
    if keys.active_key() == 0 {
        out.extend_from_slice(payload);
    } else {
        out.resize(RECORD_HEADER + SEAL_LEN, 0);
        out.extend_from_slice(payload);
        let (head, data) = out.split_at_mut(RECORD_HEADER + SEAL_LEN);
        let stamp = keys.seal(Place::Record { lsn, kind }, data)?;
        head[17..21].copy_from_slice(&stamp.key.to_le_bytes());
        head[RECORD_HEADER..][..NONCE_LEN].copy_from_slice(&stamp.nonce);
        head[RECORD_HEADER + NONCE_LEN..].copy_from_slice(&stamp.tag);
    }
    let len = u32::try_from(out.len() - RECORD_HEADER)
        .map_err(|_| Error::InvalidArgument("WAL record larger than 4 GiB".into()))?;
    out[0..4].copy_from_slice(&len.to_le_bytes());
    out[8..16].copy_from_slice(&lsn.to_le_bytes());
    out[16] = kind;
    let (head, stored) = out.split_at(RECORD_HEADER);
    let crc = record_crc(head, stored);
    out[4..8].copy_from_slice(&crc.to_le_bytes());
    Ok(out)
}

/// A record as it was read, and the LSN just past it.
type Found = (Record, Lsn);

/// A record as it is stored: its header, and its payload, maybe encrypted.
type Stored = ([u8; RECORD_HEADER], Vec<u8>);

/// Read the record at `pos` if its checksum is right and it has LSN `expect`.
fn read_stored(file: &dyn VfsFile, size: u64, pos: u64, expect: Lsn) -> Result<Option<Stored>> {
    if pos + RECORD_HEADER as u64 > size {
        return Ok(None);
    }
    let mut head = [0u8; RECORD_HEADER];
    file.read_exact_at(&mut head, pos)?;
    let len = u32::from_le_bytes(head[0..4].try_into().expect("4 bytes"));
    let crc = u32::from_le_bytes(head[4..8].try_into().expect("4 bytes"));
    let lsn = u64::from_le_bytes(head[8..16].try_into().expect("8 bytes"));
    if lsn != expect || len == 0 || pos + RECORD_HEADER as u64 + u64::from(len) > size {
        return Ok(None);
    }
    let mut payload = vec![0u8; len as usize];
    file.read_exact_at(&mut payload, pos + RECORD_HEADER as u64)?;
    if crc != record_crc(&head, &payload) {
        return Ok(None);
    }
    Ok(Some((head, payload)))
}

/// Read the record at `pos` if it is valid and has LSN `expect`, and decrypt
/// it.
fn read_record(
    file: &dyn VfsFile,
    size: u64,
    pos: u64,
    expect: Lsn,
    keys: &KeyRing,
) -> Result<Option<Found>> {
    let Some((head, payload)) = read_stored(file, size, pos, expect)? else {
        return Ok(None);
    };
    let end = expect + (RECORD_HEADER + payload.len()) as u64;
    Ok(Some((decrypt(&head, payload, keys)?, end)))
}

/// The length of the record that `bytes` start with, if it is valid and has
/// LSN `expect`. For salvage, which has the segment in memory.
pub(crate) fn record_length(bytes: &[u8], expect: Lsn) -> Option<usize> {
    let head: &[u8; RECORD_HEADER] = bytes.first_chunk()?;
    let len = u32::from_le_bytes(head[0..4].try_into().expect("4 bytes")) as usize;
    let crc = u32::from_le_bytes(head[4..8].try_into().expect("4 bytes"));
    let lsn = u64::from_le_bytes(head[8..16].try_into().expect("8 bytes"));
    let payload = bytes.get(RECORD_HEADER..)?.get(..len)?;
    (len > 0 && lsn == expect && crc == record_crc(head, payload)).then_some(RECORD_HEADER + len)
}

/// The record in `stored`, all of its bytes ([`record_length`]).
pub(crate) fn open_stored(stored: &[u8], keys: &KeyRing) -> Result<Record> {
    let (head, payload) = stored
        .split_first_chunk::<RECORD_HEADER>()
        .ok_or_else(|| Error::Corruption("a WAL record is too short".into()))?;
    decrypt(head, payload.to_vec(), keys)
}

/// The record behind a stored one whose checksum is right.
fn decrypt(head: &[u8; RECORD_HEADER], mut payload: Vec<u8>, keys: &KeyRing) -> Result<Record> {
    let lsn = u64::from_le_bytes(head[8..16].try_into().expect("8 bytes"));
    let kind = head[16];
    let mut stamp = Stamp {
        key: u32::from_le_bytes(head[17..21].try_into().expect("4 bytes")),
        ..Stamp::PLAIN
    };
    let refused = |why: String| Error::Corruption(format!("the WAL record at LSN {lsn} {why}"));
    if stamp.key != 0 {
        if payload.len() < SEAL_LEN {
            return Err(refused("is too short to be encrypted".into()));
        }
        let data = payload.split_off(SEAL_LEN);
        stamp.nonce.copy_from_slice(&payload[..NONCE_LEN]);
        stamp.tag.copy_from_slice(&payload[NONCE_LEN..]);
        payload = data;
    }
    keys.open(Place::Record { lsn, kind }, &stamp, &mut payload)
        .map_err(|why| refused(why.to_string()))?;
    Ok(Record { lsn, kind, payload })
}

/// Count non-zero bytes in `file[from..size]`.
fn nonzero_bytes(file: &dyn VfsFile, from: u64, size: u64) -> Result<u64> {
    let mut count = 0u64;
    let mut buf = vec![0u8; 64 * 1024];
    let mut pos = from;
    while pos < size {
        let n = usize::try_from((size - pos).min(buf.len() as u64)).expect("bounded by buffer");
        file.read_exact_at(&mut buf[..n], pos)?;
        count += buf[..n].iter().filter(|&&b| b != 0).count() as u64;
        pos += n as u64;
    }
    Ok(count)
}

impl Wal {
    /// A new segment: its append handle and its sync handle.
    fn create_segment(&self, number: u64, first_lsn: Lsn) -> Result<SegmentHandles> {
        let file = create_segment(
            self.vfs.as_ref(),
            &self.dir,
            &self.options,
            number,
            first_lsn,
        )?;
        Ok((file, sync_handle(self.vfs.as_ref(), &self.dir, number)?))
    }

    /// Create an empty log whose first record will get LSN `start_lsn`, and
    /// whose records `keys` encrypts.
    pub fn create(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        options: WalOptions,
        start_lsn: Lsn,
        keys: Arc<KeyRing>,
    ) -> Result<Self> {
        vfs.create_dir_all(dir)?;
        let file = create_segment(vfs.as_ref(), dir, &options, 0, start_lsn)?;
        let sync_file = sync_handle(vfs.as_ref(), dir, 0)?;
        Ok(Self::assemble(
            vfs,
            dir,
            options,
            keys,
            Writer {
                file,
                sync_file,
                number: 0,
                offset: SEGMENT_HEADER as u64,
                next_lsn: start_lsn,
                segments: vec![Segment {
                    number: 0,
                    first_lsn: start_lsn,
                }],
                placed: BTreeSet::new(),
            },
        ))
    }

    fn assemble(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        options: WalOptions,
        keys: Arc<KeyRing>,
        writer: Writer,
    ) -> Self {
        let durable = writer.next_lsn;
        Self {
            vfs,
            dir: dir.to_path_buf(),
            options,
            keys,
            current: AtomicU64::new(writer.number),
            spare: Mutex::new(None),
            written: Condvar::new(),
            writer: Mutex::new(writer),
            sync_state: Mutex::new(SyncState {
                durable,
                syncing: false,
                failed: None,
            }),
            synced: Condvar::new(),
            syncs: AtomicU64::new(0),
            sync_times: Histogram::default(),
            appended: AtomicU64::new(0),
            holds: Mutex::new(BTreeMap::new()),
        }
    }

    /// Open an existing log and hand every valid record with an LSN at or
    /// after `from_lsn` to `apply`, in order, until it says [`Replay::Stop`].
    pub fn recover(
        vfs: Arc<dyn Vfs>,
        dir: &Path,
        options: WalOptions,
        from_lsn: Lsn,
        keys: Arc<KeyRing>,
        mut apply: impl FnMut(Record) -> Result<Replay>,
    ) -> Result<(Self, WalRecovery)> {
        vfs.create_dir_all(dir)?;
        let mut numbers: Vec<u64> = vfs
            .list_dir(dir)?
            .iter()
            .filter_map(|name| parse_segment_name(name))
            .collect();
        numbers.sort_unstable();

        // Read headers. A damaged header is only acceptable on the newest
        // segment: a crash while it was being created.
        let mut segments: Vec<(Segment, Arc<dyn VfsFile>, u64)> = Vec::new();
        for (i, &number) in numbers.iter().enumerate() {
            let path = segment_path(dir, number);
            let file: Arc<dyn VfsFile> = Arc::from(vfs.open(&path, OpenMode::Open)?);
            let size = file.size()?;
            let mut head = [0u8; SEGMENT_HEADER];
            let parsed = if size >= SEGMENT_HEADER as u64 {
                file.read_exact_at(&mut head, 0)?;
                parse_segment_header(&head)?
            } else {
                None
            };
            match parsed {
                Some((n, first_lsn)) if n == number => {
                    segments.push((Segment { number, first_lsn }, file, size));
                }
                _ if i + 1 == numbers.len() => {
                    drop(file);
                    vfs.remove_file(&path)?;
                    vfs.sync_dir(dir)?;
                }
                _ => {
                    return Err(Error::Corruption(format!(
                        "WAL segment {number} has a damaged header but newer segments exist"
                    )));
                }
            }
        }

        let mut report = WalRecovery {
            start_lsn: from_lsn,
            end_lsn: from_lsn,
            ..WalRecovery::default()
        };
        if segments.is_empty() {
            let wal = Self::create(vfs, dir, options, from_lsn, keys)?;
            return Ok((wal, report));
        }
        let Some(start) = segments
            .iter()
            .rposition(|(s, _, _)| s.first_lsn <= from_lsn)
        else {
            return Err(Error::Corruption(format!(
                "the WAL starts at LSN {}, after the checkpoint at {from_lsn}: segments are missing",
                segments[0].0.first_lsn
            )));
        };
        // Segments before `start` stay listed, so the next checkpoint deletes them.
        let mut expect = segments[start].0.first_lsn;
        let mut end = (start, SEGMENT_HEADER as u64);
        let mut stopped = false;
        for index in start..segments.len() {
            let (segment, file, size) = &segments[index];
            if segment.first_lsn != expect {
                return Err(Error::Corruption(format!(
                    "WAL segment {} starts at LSN {}, expected {expect}",
                    segment.number, segment.first_lsn
                )));
            }
            let mut pos = SEGMENT_HEADER as u64;
            while let Some((record, record_end)) =
                read_record(file.as_ref(), *size, pos, expect, &keys)?
            {
                if record.lsn >= from_lsn {
                    if apply(record)? == Replay::Stop {
                        stopped = true;
                        break;
                    }
                    report.records += 1;
                }
                pos += record_end - expect;
                expect = record_end;
            }
            end = (index, pos);
            if stopped {
                break;
            }
            if index + 1 < segments.len() {
                // A newer segment exists, so this one was synced in full before
                // it was created: anything but zeros here is real damage.
                if nonzero_bytes(file.as_ref(), pos, *size)? > 0 {
                    return Err(Error::Corruption(format!(
                        "WAL damaged at LSN {expect} in segment {}, and newer segments exist",
                        segment.number
                    )));
                }
            }
        }

        let (index, pos) = end;
        if stopped {
            for (segment, file, _) in segments.drain(index + 1..) {
                drop(file);
                vfs.remove_file(&segment_path(dir, segment.number))?;
            }
            vfs.sync_dir(dir)?;
        }
        let (segment, file, size) = &segments[index];
        report.end_lsn = expect;
        let left = nonzero_bytes(file.as_ref(), pos, *size)?;
        report.trailing_garbage = if stopped { 0 } else { left };
        if left > 0 {
            // Erase the torn tail, so a later recovery cannot misread it.
            let zeros = vec![0u8; usize::try_from(*size - pos).unwrap_or(0)];
            file.write_all_at(&zeros, pos)?;
            file.sync_data()?;
        }
        let writer = Writer {
            file: Arc::clone(file),
            sync_file: sync_handle(vfs.as_ref(), dir, segment.number)?,
            number: segment.number,
            offset: pos,
            next_lsn: expect,
            segments: segments
                .iter()
                .map(|(s, _, _)| Segment {
                    number: s.number,
                    first_lsn: s.first_lsn,
                })
                .collect(),
            placed: BTreeSet::new(),
        };
        Ok((Self::assemble(vfs, dir, options, keys, writer), report))
    }

    /// LSN the next record will get (= end of the log).
    #[must_use]
    pub fn next_lsn(&self) -> Lsn {
        lock(&self.writer).next_lsn
    }

    /// Everything before this LSN is durable.
    #[must_use]
    pub fn durable_lsn(&self) -> Lsn {
        lock(&self.sync_state).durable
    }

    /// How long those syncs took.
    #[must_use]
    pub fn sync_times(&self) -> &Histogram {
        &self.sync_times
    }

    /// Bytes appended since the log was opened.
    #[must_use]
    pub fn appended_bytes(&self) -> u64 {
        self.appended.load(Ordering::Relaxed)
    }

    /// The failed sync after which the log refuses all work, if there was one.
    #[must_use]
    pub fn failure(&self) -> Option<String> {
        lock(&self.sync_state).failed.clone()
    }

    /// Syncs that made records durable since the log was opened. With group
    /// commit, concurrent commits share them, so there can be far fewer than
    /// commits.
    #[must_use]
    pub fn sync_count(&self) -> u64 {
        self.syncs.load(Ordering::Relaxed)
    }

    fn check_failed(&self) -> Result<()> {
        match &lock(&self.sync_state).failed {
            Some(msg) => Err(Error::Io(io::Error::other(msg.clone()))),
            None => Ok(()),
        }
    }

    /// `what` failed: from now on the log refuses all work.
    fn mark_failed(&self, what: &str, e: &io::Error) -> Error {
        let msg = format!(
            "{what} failed ({e}); the log refuses further writes until the database is reopened \
             and recovered"
        );
        let mut s = lock(&self.sync_state);
        s.failed = Some(msg.clone());
        s.syncing = false;
        self.synced.notify_all();
        Error::Io(io::Error::other(msg))
    }

    /// Append a record: [`Wal::place`] it and [`Wal::write`] it at once. Not
    /// durable until [`Wal::sync`].
    pub fn append(&self, kind: u8, payload: &[u8]) -> Result<Appended> {
        let pending = self.place(kind, payload)?;
        let appended = Appended {
            lsn: pending.lsn,
            end: pending.end,
        };
        self.write(pending)?;
        Ok(appended)
    }

    /// Give a record its place in the log (M7 design, step 1b): its LSN and
    /// where in the current segment it goes, and its bytes, so that a change
    /// of keys before it is written changes nothing. Records are placed one
    /// at a time (the engine holds its latch), and written in any order
    /// ([`Wal::write`]); a sync makes durable only what lies before the first
    /// record that is not written yet.
    ///
    /// A record too big for the room the segment was given is written here
    /// at once: that write grows the file, which can fail for want of space,
    /// and then the caller can still undo its changes.
    pub fn place(&self, kind: u8, payload: &[u8]) -> Result<Pending> {
        self.check_failed()?;
        let mut w = lock(&self.writer);
        let record = encode_record(w.next_lsn, kind, payload, &self.keys)?;
        let length = record.len() as u64;
        if w.offset > SEGMENT_HEADER as u64 && w.offset + length > self.options.segment_size {
            // What was placed in this segment is written before it is synced
            // and the next one starts.
            while !w.placed.is_empty() {
                self.check_failed()?;
                w = self.written.wait(w).unwrap_or_else(PoisonError::into_inner);
            }
            self.rotate(&mut w)?;
        }
        let room = self.options.segment_size.max(SEGMENT_HEADER as u64);
        let bytes = if w.offset + length <= room {
            let lsn = w.next_lsn;
            w.placed.insert(lsn);
            Some(record)
        } else {
            w.file.write_all_at(&record, w.offset)?;
            self.appended.fetch_add(length, Ordering::Relaxed);
            None
        };
        let pending = Pending {
            lsn: w.next_lsn,
            end: w.next_lsn + length,
            file: Arc::clone(&w.file),
            offset: w.offset,
            bytes,
        };
        w.offset += length;
        w.next_lsn += length;
        Ok(pending)
    }

    /// Write a record that [`Wal::place`] placed. If the write fails, the log
    /// refuses all work from then on, as after a failed sync: its caller has
    /// let its changes stand, and the log will never have them.
    pub fn write(&self, pending: Pending) -> Result<()> {
        let Some(bytes) = pending.bytes else {
            return Ok(()); // written when it was placed
        };
        let result = pending.file.write_all_at(&bytes, pending.offset);
        let failure = match &result {
            // First: nobody waiting may take the gap for written.
            Err(e) => Some(self.mark_failed("a write of the WAL", e)),
            Ok(()) => {
                self.appended
                    .fetch_add(bytes.len() as u64, Ordering::Relaxed);
                None
            }
        };
        lock(&self.writer).placed.remove(&pending.lsn);
        self.written.notify_all();
        failure.map_or(Ok(()), Err)
    }

    /// Wait until every record before `end` is written to the operating
    /// system: not durable, but a crash of the process loses none of it.
    pub fn wait_written(&self, end: Lsn) -> Result<()> {
        let mut w = lock(&self.writer);
        while w.written_upto() < end {
            self.check_failed()?;
            w = self.written.wait(w).unwrap_or_else(PoisonError::into_inner);
        }
        drop(w);
        self.check_failed()
    }

    /// Start a new segment. The old one is synced first, which is what lets
    /// recovery treat damage in a non-final segment as corruption.
    ///
    /// The engine appends while it holds its latch. A segment made ahead
    /// ([`Wal::prepare_segment`]) needs only its header then; otherwise the
    /// segment is created here, which takes two more syncs.
    fn rotate(&self, w: &mut Writer) -> Result<()> {
        debug_assert!(w.placed.is_empty(), "what is placed is written first");
        self.sync_file(w.sync_file.as_ref())?;
        {
            let mut s = lock(&self.sync_state);
            s.durable = s.durable.max(w.next_lsn);
        }
        let number = w.number + 1;
        let mut spare = lock(&self.spare);
        (w.file, w.sync_file) = match spare.take().filter(|made| made.number == number) {
            // The header becomes durable with the first sync of the segment,
            // and with it its first records. Until then a crash leaves a
            // segment whose header is not valid, which recovery deletes.
            Some(made) => {
                made.file
                    .write_all_at(&segment_header(number, w.next_lsn), 0)?;
                (made.file, made.sync_file)
            }
            None => self.create_segment(number, w.next_lsn)?,
        };
        self.current.store(number, Ordering::Release);
        drop(spare);
        w.number = number;
        w.offset = SEGMENT_HEADER as u64;
        w.segments.push(Segment {
            number,
            first_lsn: w.next_lsn,
        });
        Ok(())
    }

    /// Wait until every record before `target` is durable. Concurrent callers
    /// share one `fsync` (group commit).
    pub fn sync(&self, target: Lsn) -> Result<()> {
        // Nothing past the end of the log can become durable.
        let target = target.min(self.next_lsn());
        let mut s = lock(&self.sync_state);
        loop {
            if let Some(msg) = &s.failed {
                return Err(Error::Io(io::Error::other(msg.clone())));
            }
            if s.durable >= target {
                return Ok(());
            }
            if s.syncing {
                s = self.synced.wait(s).unwrap_or_else(PoisonError::into_inner);
                continue;
            }
            s.syncing = true;
            drop(s);
            // Only what is written can be synced: the records placed before
            // `target` are written first (M7 design, step 1b).
            let (file, upto) = {
                let mut w = lock(&self.writer);
                while w.written_upto() < target && self.failure().is_none() {
                    w = self.written.wait(w).unwrap_or_else(PoisonError::into_inner);
                }
                (Arc::clone(&w.sync_file), w.written_upto())
            };
            if let Some(why) = self.failure() {
                let mut s = lock(&self.sync_state);
                s.syncing = false;
                self.synced.notify_all();
                return Err(Error::Io(io::Error::other(why)));
            }
            self.sync_file(file.as_ref())?;
            s = lock(&self.sync_state);
            s.syncing = false;
            s.durable = s.durable.max(upto);
            self.synced.notify_all();
        }
    }

    fn sync_file(&self, file: &dyn VfsFile) -> Result<()> {
        let start = Instant::now();
        if let Err(e) = file.sync_data() {
            return Err(self.mark_failed("WAL fsync", &e));
        }
        self.sync_times.since(start);
        self.syncs.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    /// Append a record and wait until it is durable.
    pub fn commit(&self, kind: u8, payload: &[u8]) -> Result<Lsn> {
        let record = self.append(kind, payload)?;
        self.sync(record.end)?;
        Ok(record.lsn)
    }

    /// After a checkpoint at `lsn`: start a fresh segment and delete every
    /// older one, none of which recovery needs any more, unless somebody else
    /// does ([`Wal::hold`]).
    ///
    /// Call it while nothing can be appended (the store holds its writer
    /// mutex). It first makes the whole log durable, which also waits out any
    /// sync in flight; after that every sync returns at once, so none can
    /// still be using a segment this deletes.
    pub fn remove_segments_before(&self, lsn: Lsn) -> Result<()> {
        self.check_failed()?;
        self.sync(self.next_lsn())?;
        let mut w = lock(&self.writer);
        if lsn > w.next_lsn {
            return Err(Error::InvalidArgument(format!(
                "checkpoint LSN {lsn} is past the end of the log ({})",
                w.next_lsn
            )));
        }
        if w.offset > SEGMENT_HEADER as u64 {
            self.rotate(&mut w)?;
        }
        // A segment can go once the next one starts where the log is still
        // needed, or before.
        let needed = lsn.min(self.held_from());
        let old = w
            .segments
            .iter()
            .skip(1)
            .take_while(|next| next.first_lsn <= needed)
            .count();
        for _ in 0..old {
            let number = w.segments[0].number;
            self.vfs.remove_file(&segment_path(&self.dir, number))?;
            w.segments.remove(0);
        }
        if old > 0 {
            self.vfs.sync_dir(&self.dir)?;
        }
        Ok(())
    }

    /// After a checkpoint that began at `lsn` and was saved: delete the
    /// segments that end before it, unless somebody still needs them
    /// ([`Wal::hold`]). Unlike [`Wal::remove_segments_before`], no segment is
    /// started, so appends go on meanwhile; the segment that holds `lsn` stays
    /// until a later checkpoint (M7 design, step 1).
    pub fn remove_segments_ending_before(&self, lsn: Lsn) -> Result<()> {
        self.check_failed()?;
        // Waits out a sync in flight, like `remove_segments_before`.
        self.sync(self.next_lsn())?;
        let needed = lsn.min(self.held_from());
        let old: Vec<u64> = {
            let mut w = lock(&self.writer);
            let count = w
                .segments
                .iter()
                .skip(1)
                .take_while(|next| next.first_lsn <= needed)
                .count();
            w.segments.drain(..count).map(|s| s.number).collect()
        };
        for number in &old {
            self.vfs.remove_file(&segment_path(&self.dir, *number))?;
        }
        if !old.is_empty() {
            self.vfs.sync_dir(&self.dir)?;
        }
        Ok(())
    }

    /// Make the next segment ahead, once the current one is half full: create
    /// its file, give it its size, and sync it and its folder (M7 design, step
    /// 1). Starting it then costs a header ([`Wal::rotate`]), and the engine's
    /// latch is not held through those syncs. Its header stays empty until
    /// then, so one that a crash leaves behind looks like a segment whose
    /// creation was interrupted, which recovery deletes. A failure here only
    /// means that the segment is made when it is needed, as before.
    pub fn prepare_segment(&self) -> Result<()> {
        let (number, offset) = {
            let w = lock(&self.writer);
            (w.number + 1, w.offset)
        };
        if offset < self.options.segment_size / 2 {
            return Ok(());
        }
        let mut spare = lock(&self.spare);
        // A segment was started meanwhile: the next look prepares its successor.
        if self.current.load(Ordering::Acquire) + 1 != number
            || spare.as_ref().is_some_and(|made| made.number == number)
        {
            return Ok(());
        }
        *spare = None;
        // Holding `spare`, no segment can start: nothing else makes this file.
        let path = segment_path(&self.dir, number);
        if self.vfs.exists(&path)? {
            self.vfs.remove_file(&path)?; // what an attempt that failed left
        }
        let made = (|| {
            let file: Arc<dyn VfsFile> = Arc::from(self.vfs.open(&path, OpenMode::CreateNew)?);
            file.set_len(self.options.segment_size.max(SEGMENT_HEADER as u64))?;
            file.sync_all()?;
            self.vfs.sync_dir(&self.dir)?;
            let sync_file = sync_handle(self.vfs.as_ref(), &self.dir, number)?;
            Ok::<_, Error>(Spare {
                number,
                file,
                sync_file,
            })
        })();
        match made {
            Ok(made) => {
                *spare = Some(made);
                Ok(())
            }
            Err(e) => {
                let _ = self.vfs.remove_file(&path);
                Err(e)
            }
        }
    }

    /// Whether the next segment was made ahead.
    #[must_use]
    pub fn has_spare_segment(&self) -> bool {
        lock(&self.spare).is_some()
    }

    /// Number of segment files the log currently uses.
    #[must_use]
    pub fn segment_count(&self) -> usize {
        lock(&self.writer).segments.len()
    }
}

/// A segment's append handle and sync handle (see [`Writer::sync_file`]).
type SegmentHandles = (Arc<dyn VfsFile>, Arc<dyn VfsFile>);

/// A second handle to segment `number`, used only for syncs.
fn sync_handle(vfs: &dyn Vfs, dir: &Path, number: u64) -> Result<Arc<dyn VfsFile>> {
    Ok(Arc::from(
        vfs.open(&segment_path(dir, number), OpenMode::Open)?,
    ))
}

fn create_segment(
    vfs: &dyn Vfs,
    dir: &Path,
    options: &WalOptions,
    number: u64,
    first_lsn: Lsn,
) -> Result<Arc<dyn VfsFile>> {
    let path = segment_path(dir, number);
    if vfs.exists(&path)? {
        vfs.remove_file(&path)?; // left over from a crash during creation
    }
    let file: Arc<dyn VfsFile> = Arc::from(vfs.open(&path, OpenMode::CreateNew)?);
    file.write_all_at(&segment_header(number, first_lsn), 0)?;
    // Preallocate, so appends never change the file size and a data-only
    // sync is enough.
    file.set_len(options.segment_size.max(SEGMENT_HEADER as u64))?;
    file.sync_all()?;
    vfs.sync_dir(dir)?;
    Ok(file)
}

/// Lets the pager enforce the write-ahead rule against this log.
#[derive(Debug)]
pub struct WalLog(pub Arc<Wal>);

impl LogSync for WalLog {
    fn flush_to(&self, lsn: Lsn) -> io::Result<()> {
        // A page with LSN `lsn` was changed by the record starting at `lsn`, so
        // the log must be durable past that point.
        let target = (lsn + 1).min(self.0.next_lsn());
        self.0.sync(target).map_err(|e| match e {
            Error::Io(e) => e,
            other => io::Error::other(other.to_string()),
        })
    }

    fn durable_lsn(&self) -> Lsn {
        self.0.durable_lsn()
    }
}
