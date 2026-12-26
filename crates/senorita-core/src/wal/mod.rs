//! Write-ahead log (plan section 8.5).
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
//!   tail. If a later segment exists, the earlier one was synced whole before
//!   that one started, so damage there is reported as corruption instead. So
//!   is a record with the right checksum that does not decrypt: no crash makes
//!   one. Every record is durable before it is handed out. (Only the program
//!   may have ended before, not the machine: then the end of the log is not on
//!   the disk yet, and pages made from it must not get there first.)
//! * **A segment starts with its header.** Its file is there before, at its
//!   full size, mostly made ahead ([`Wal::prepare_segment`]), and has zeros in
//!   that place. If it still does when the log is opened, the segment never
//!   started, or a power loss took it before its first sync: recovery deletes
//!   it. Any other header that is not valid is damage.
//! * **The log always has a segment.** Old ones are deleted only once the
//!   header of a later one is durable, so a log without any was damaged, or
//!   somebody deleted its files.

use std::collections::{BTreeMap, BTreeSet, TryReserveError};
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
use crate::room::reserve;
use crate::vfs::{OpenMode, Vfs, VfsFile, unreadable};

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

/// Bytes read or copied at a time.
const PIECE: usize = 1 << 20;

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

impl WalOptions {
    /// The size of a new segment's file.
    fn room(&self) -> u64 {
        self.segment_size.max(SEGMENT_HEADER as u64)
    }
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

#[derive(Clone, Copy)]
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
    /// The size of the current segment's file.
    room: u64,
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

/// A record with its place in the log ([`Wal::place`]), to be written with
/// [`Pending::write`] (M7 design, step 1b): the engine places records while it
/// holds its latch, and writes them after letting it go.
///
/// Nothing after it can become durable before it is written. So if it is
/// dropped instead, the log refuses all work from then on, as after a write
/// that failed: everybody would wait for it forever otherwise.
#[must_use = "a placed record must be written, or the log stops there"]
pub struct Pending<'a> {
    wal: &'a Wal,
    lsn: Lsn,
    end: Lsn,
    file: Arc<dyn VfsFile>,
    offset: u64,
    bytes: Vec<u8>,
    settled: bool,
}

impl Pending<'_> {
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

    /// Write the record. If that fails, the log refuses all work from then
    /// on, as after a failed sync: the caller has let its changes stand, and
    /// the log will never have them.
    pub fn write(mut self) -> Result<()> {
        let result = self.file.write_all_at(&self.bytes, self.offset);
        self.settle(result)
    }

    fn settle(&mut self, result: io::Result<()>) -> Result<()> {
        self.settled = true;
        let result = match result {
            Ok(()) => {
                let length = self.bytes.len() as u64;
                self.wal.appended.fetch_add(length, Ordering::Relaxed);
                Ok(())
            }
            // First: nobody waiting may take the gap for written.
            Err(e) => Err(self.wal.mark_failed("a write of the WAL", &e)),
        };
        lock(&self.wal.writer).placed.remove(&self.lsn);
        self.wal.written.notify_all();
        result
    }
}

impl Drop for Pending<'_> {
    fn drop(&mut self) {
        if !self.settled {
            let _ = self.settle(Err(io::Error::other("its record was given up")));
        }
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
    /// [`Wal::undeleted`]. Locked by who deletes segments, one at a time.
    undeleted: Mutex<Option<String>>,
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

fn no_memory(_: TryReserveError) -> Error {
    Error::Io(io::Error::new(
        io::ErrorKind::OutOfMemory,
        "there is not enough memory to read a record of the log",
    ))
}

/// What a log that failed says to whoever still wants something of it.
fn refused(why: &str) -> Error {
    Error::Io(io::Error::other(why))
}

pub(crate) fn segment_path(dir: &Path, number: u64) -> PathBuf {
    dir.join(format!("{number:016x}.wal"))
}

/// The numbers of the segments in `dir`, ascending.
fn segment_numbers(vfs: &dyn Vfs, dir: &Path) -> Result<Vec<u64>> {
    let names = vfs.list_dir(dir)?;
    let mut numbers: Vec<u64> = names.iter().filter_map(|n| parse_segment_name(n)).collect();
    numbers.sort_unstable();
    Ok(numbers)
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

/// What a segment's file has where its header goes.
enum Header {
    /// Zeros, or the file ends before: the segment never started, or a power
    /// loss took it before its first sync. Nobody was promised anything in it.
    Missing,
    Damaged,
    /// Valid: the LSN of the segment's first record.
    Starts(Lsn),
}

fn bad_log(e: io::Error) -> Error {
    unreadable(e, "a part of the log")
}

fn read_header(file: &dyn VfsFile, size: u64, number: u64) -> Result<Header> {
    let mut head = [0u8; SEGMENT_HEADER];
    if size >= SEGMENT_HEADER as u64 {
        file.read_exact_at(&mut head, 0).map_err(bad_log)?;
    }
    if head == [0; SEGMENT_HEADER] {
        return Ok(Header::Missing);
    }
    Ok(match parse_segment_header(&head)? {
        Some((found, first_lsn)) if found == number => Header::Starts(first_lsn),
        _ => Header::Damaged,
    })
}

/// A segment in a folder that is not an open log.
pub(crate) struct Found {
    pub number: u64,
    pub path: PathBuf,
    pub size: u64,
    /// The LSN of its first record, if its header says that.
    pub first_lsn: Option<Lsn>,
}

impl Found {
    /// Whether the file goes on beyond `lsn`, which is not before its start.
    pub fn goes_beyond(&self, lsn: Lsn) -> bool {
        let from = self.first_lsn.map_or(lsn, |first| lsn - first);
        self.size.saturating_sub(SEGMENT_HEADER as u64) > from
    }

    /// Its first record, if that can be read.
    pub fn first_record(&self, vfs: &dyn Vfs, keys: &KeyRing) -> Option<Record> {
        let first = self.first_lsn?;
        let file = vfs.open(&self.path, OpenMode::Open).ok()?;
        let mut records = Records::new(file.as_ref(), self.size, first, first)?;
        open_stored(records.next().ok()??, keys).ok()
    }
}

/// The segments in `dir`, ascending.
pub(crate) fn find_segments(vfs: &dyn Vfs, dir: &Path) -> Result<Vec<Found>> {
    let numbers = segment_numbers(vfs, dir)?.into_iter();
    numbers
        .map(|number| {
            let path = segment_path(dir, number);
            let file = vfs.open(&path, OpenMode::Open)?;
            let size = file.size()?;
            let first_lsn = match read_header(file.as_ref(), size, number)? {
                Header::Starts(first_lsn) => Some(first_lsn),
                Header::Missing | Header::Damaged => None,
            };
            Ok(Found {
                number,
                path,
                size,
                first_lsn,
            })
        })
        .collect()
}

/// The checksum of a whole record: of everything but the checksum itself.
fn record_crc(head: &[u8], payload: &[u8]) -> u32 {
    let crc = crc32c_append(crc32c(&head[..4]), &head[8..]);
    crc32c_append(crc, payload)
}

/// The bytes of a record, encrypted if the cluster is.
fn encode_record(lsn: Lsn, kind: u8, payload: &[u8], keys: &KeyRing) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    reserve(&mut out, RECORD_HEADER + SEAL_LEN + payload.len());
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

/// The length that the header of a record with LSN `expect` gives the record,
/// header included. `None`: no such record starts here.
fn length_in(head: &[u8; RECORD_HEADER], expect: Lsn) -> Option<usize> {
    let len = u32::from_le_bytes(head[0..4].try_into().expect("4 bytes")) as usize;
    let lsn = u64::from_le_bytes(head[8..16].try_into().expect("8 bytes"));
    (len > 0 && lsn == expect).then_some(RECORD_HEADER + len)
}

/// The length of the record that `bytes` start with, if it is valid and has
/// LSN `expect`.
pub(crate) fn record_length(bytes: &[u8], expect: Lsn) -> Option<usize> {
    let head: &[u8; RECORD_HEADER] = bytes.first_chunk()?;
    let crc = u32::from_le_bytes(head[4..8].try_into().expect("4 bytes"));
    let length = length_in(head, expect)?;
    let payload = bytes.get(RECORD_HEADER..length)?;
    (crc == record_crc(head, payload)).then_some(length)
}

/// Reads the records of a segment one after another, in pieces: most are far
/// smaller than what a read of the file costs.
struct Records<'a> {
    file: &'a dyn VfsFile,
    size: u64,
    /// Where the next record starts, in the file and in the log.
    at: u64,
    lsn: Lsn,
    /// What was read last, from position `from` of the file on.
    piece: Vec<u8>,
    from: u64,
}

impl<'a> Records<'a> {
    /// From LSN `lsn` on, in the segment whose first record has `first_lsn`.
    /// `None`: the file ends before.
    fn new(file: &'a dyn VfsFile, size: u64, first_lsn: Lsn, lsn: Lsn) -> Option<Self> {
        let at = (lsn - first_lsn).checked_add(SEGMENT_HEADER as u64)?;
        (at <= size).then_some(Self {
            file,
            size,
            at,
            lsn,
            piece: Vec::new(),
            from: at,
        })
    }

    /// The next `length` bytes of the file, which it has.
    fn peek(&mut self, length: usize) -> Result<&[u8]> {
        let start = usize::try_from(self.at - self.from).expect("within a piece");
        if self.piece.len() < start + length {
            let left = usize::try_from(self.size - self.at).unwrap_or(usize::MAX);
            let wanted = length.max(PIECE).min(left);
            self.piece.clear();
            self.piece.try_reserve_exact(wanted).map_err(no_memory)?;
            self.piece.resize(wanted, 0);
            self.file
                .read_exact_at(&mut self.piece, self.at)
                .map_err(bad_log)?;
            self.from = self.at;
            return Ok(&self.piece[..length]);
        }
        Ok(&self.piece[start..][..length])
    }

    /// The next record as it is stored, if a valid one follows.
    fn next(&mut self) -> Result<Option<&[u8]>> {
        let left = self.size - self.at;
        if left < RECORD_HEADER as u64 {
            return Ok(None);
        }
        let lsn = self.lsn;
        let head = self.peek(RECORD_HEADER)?.first_chunk().expect("its length");
        let Some(length) = length_in(head, lsn).filter(|&length| length as u64 <= left) else {
            return Ok(None);
        };
        if record_length(self.peek(length)?, lsn).is_none() {
            return Ok(None);
        }
        let start = usize::try_from(self.at - self.from).expect("within a piece");
        self.at += length as u64;
        self.lsn += length as u64;
        Ok(Some(&self.piece[start..][..length]))
    }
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

/// Read `file[from..to]` in pieces, and hand out each with its position.
fn read_pieces(
    file: &dyn VfsFile,
    from: u64,
    to: u64,
    mut each: impl FnMut(u64, &[u8]) -> Result<()>,
) -> Result<()> {
    let length = |at: u64| usize::try_from((to - at).min(PIECE as u64)).expect("a piece");
    let mut piece = vec![0; length(from.min(to))];
    let mut at = from;
    while at < to {
        let piece = &mut piece[..length(at)];
        file.read_exact_at(piece, at).map_err(bad_log)?;
        each(at, piece)?;
        at += piece.len() as u64;
    }
    Ok(())
}

fn nonzero(piece: &[u8]) -> u64 {
    piece.iter().filter(|&&b| b != 0).count() as u64
}

/// Count the bytes from position `from` of the file on that are not zero. Most
/// of a segment can be empty: what was never written is not read.
fn nonzero_bytes(file: &dyn VfsFile, from: u64) -> Result<u64> {
    let mut count = 0;
    read_pieces(file, from, file.written_end()?, |_, piece| {
        count += nonzero(piece);
        Ok(())
    })?;
    Ok(count)
}

/// Make everything from position `from` of the file on zeros again, durably.
/// Returns how many bytes were something else.
fn erase(file: &dyn VfsFile, from: u64) -> Result<u64> {
    let zeros = vec![0; PIECE];
    let mut count = 0;
    read_pieces(file, from, file.written_end()?, |at, piece| {
        let found = nonzero(piece);
        if found > 0 {
            file.write_all_at(&zeros[..piece.len()], at)?;
        }
        count += found;
        Ok(())
    })?;
    if count > 0 {
        file.sync_data()?;
    }
    Ok(count)
}

fn ends_early(segment: &Segment, from_lsn: Lsn) -> Error {
    Error::Corruption(format!(
        "the WAL ends in segment {}, before the checkpoint at LSN {from_lsn}",
        segment.number
    ))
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
                room: options.room(),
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
            undeleted: Mutex::new(None),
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
        let mut segments: Vec<(Segment, Arc<dyn VfsFile>, u64)> = Vec::new();
        // The newest ones may never have started. There can be two: one that
        // started but was not synced, and one that was made ahead of it.
        let mut never_started = Vec::new();
        let mut lost = 0; // what is in those all the same
        for number in segment_numbers(vfs.as_ref(), dir)?.into_iter().rev() {
            let path = segment_path(dir, number);
            let file: Arc<dyn VfsFile> = Arc::from(vfs.open(&path, OpenMode::Open)?);
            let size = file.size()?;
            match read_header(file.as_ref(), size, number)? {
                Header::Starts(first_lsn) => {
                    segments.push((Segment { number, first_lsn }, file, size));
                }
                Header::Missing if segments.is_empty() => {
                    lost += nonzero_bytes(file.as_ref(), SEGMENT_HEADER as u64)?;
                    never_started.push(path);
                }
                _ => {
                    return Err(Error::Corruption(format!(
                        "the header of WAL segment {number} is damaged"
                    )));
                }
            }
        }
        segments.reverse();

        let mut report = WalRecovery {
            start_lsn: from_lsn,
            end_lsn: from_lsn,
            ..WalRecovery::default()
        };
        if segments.is_empty() {
            // Only before anything was ever written.
            if from_lsn > 0 || lost > 0 {
                return Err(Error::Corruption(format!(
                    "the WAL has no segment to go on from the checkpoint at LSN {from_lsn}: its \
                     files were deleted or damaged"
                )));
            }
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
        // Segments before `start` stay listed, so the next checkpoint deletes
        // them. In that one, what lies before the checkpoint does not matter
        // any more, and is not read. But if something was in a segment without
        // a header, make sure that it did not have the checkpoint in it: then
        // the rest of the log ends before that.
        let mut lsn = if lost == 0 {
            from_lsn
        } else {
            segments[start].0.first_lsn
        };
        let mut last = start;
        let mut stopped = false;
        let mut durable = false;
        for (index, (segment, file, size)) in segments.iter().enumerate().skip(start) {
            if index > start && segment.first_lsn != lsn {
                return Err(Error::Corruption(format!(
                    "WAL segment {} starts at LSN {}, expected {lsn}",
                    segment.number, segment.first_lsn
                )));
            }
            last = index;
            let newest = index + 1 == segments.len();
            let Some(mut records) = Records::new(file.as_ref(), *size, segment.first_lsn, lsn)
            else {
                return Err(ends_early(segment, from_lsn));
            };
            while let Some(stored) = records.next()? {
                let record = open_stored(stored, &keys)?;
                if record.lsn >= from_lsn {
                    if newest && !durable {
                        // The older segments were synced before this one started.
                        file.sync_data()?;
                        durable = true;
                    }
                    if apply(record)? == Replay::Stop {
                        stopped = true;
                        break;
                    }
                    report.records += 1;
                }
                lsn = records.lsn;
            }
            if stopped {
                break;
            }
            if !newest && nonzero_bytes(file.as_ref(), records.at)? > 0 {
                return Err(Error::Corruption(format!(
                    "WAL damaged at LSN {lsn} in segment {}, and newer segments exist",
                    segment.number
                )));
            }
        }
        if lsn < from_lsn {
            return Err(ends_early(&segments[last].0, from_lsn));
        }

        if stopped {
            for (segment, file, _) in segments.drain(last + 1..) {
                drop(file);
                vfs.remove_file(&segment_path(dir, segment.number))?;
            }
            vfs.sync_dir(dir)?;
        }
        for path in never_started {
            // If this one cannot be deleted now, the segment that gets its
            // number replaces it.
            let _ = vfs.remove_file(&path);
        }
        let (segment, file, size) = &segments[last];
        let offset = SEGMENT_HEADER as u64 + (lsn - segment.first_lsn);
        report.end_lsn = lsn;
        // Erase the torn tail, so a later recovery cannot misread it.
        let torn = erase(file.as_ref(), offset)?;
        report.trailing_garbage = if stopped { 0 } else { torn + lost };
        let writer = Writer {
            file: Arc::clone(file),
            sync_file: sync_handle(vfs.as_ref(), dir, segment.number)?,
            number: segment.number,
            offset,
            room: *size,
            next_lsn: lsn,
            segments: segments.iter().map(|(segment, _, _)| *segment).collect(),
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
            Some(why) => Err(refused(why)),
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
        s.failed.get_or_insert_with(|| msg.clone()); // the first is the cause
        self.synced.notify_all();
        refused(&msg)
    }

    /// Append a record: [`Wal::place`] it and [`Pending::write`] it at once.
    /// Not durable until [`Wal::sync`].
    pub fn append(&self, kind: u8, payload: &[u8]) -> Result<Appended> {
        let pending = self.place(kind, payload)?;
        let appended = Appended {
            lsn: pending.lsn,
            end: pending.end,
        };
        pending.write()?;
        Ok(appended)
    }

    /// Give a record its place in the log (M7 design, step 1b): its LSN and
    /// where in the current segment it goes, and its bytes, so that a change
    /// of keys before it is written changes nothing. Records are placed one
    /// at a time (the engine holds its latch), and written in any order
    /// ([`Pending::write`]); a sync makes durable only what lies before the
    /// first record that is not written yet.
    ///
    /// For a record that is too big for its segment, the file grows here, not
    /// with the write: for want of space that can fail, and the caller can
    /// still undo its changes now.
    pub fn place(&self, kind: u8, payload: &[u8]) -> Result<Pending<'_>> {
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
        if w.offset + length > w.room {
            let room = (w.offset + length).max(self.options.room());
            w.file.set_len(room)?;
            w.room = room;
        }
        let pending = Pending {
            wal: self,
            lsn: w.next_lsn,
            end: w.next_lsn + length,
            file: Arc::clone(&w.file),
            offset: w.offset,
            bytes: record,
            settled: false,
        };
        w.placed.insert(pending.lsn);
        w.offset += length;
        w.next_lsn += length;
        Ok(pending)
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
        self.made_durable(&mut lock(&self.sync_state), w.next_lsn)?;
        let (number, first_lsn) = (w.number + 1, w.next_lsn);
        let mut spare = lock(&self.spare);
        let started = match spare.take().filter(|made| made.number == number) {
            // The header becomes durable with the first sync of the segment,
            // and with it its first records.
            Some(made) => made
                .file
                .write_all_at(&segment_header(number, first_lsn), 0)
                .map(|()| (made.file, made.sync_file))
                .map_err(Error::from),
            None => self.create_segment(number, first_lsn),
        };
        let handles = started.map_err(|e| {
            // The log goes on in the segment before. If this one had its
            // header, recovery would find the log going on behind it, and take
            // that for damage.
            match self.remove_segment(number) {
                Ok(()) => e,
                Err(e) => self.mark_failed("starting a new log segment", &e),
            }
        })?;
        (w.file, w.sync_file) = handles;
        self.current.store(number, Ordering::Release);
        drop(spare);
        w.number = number;
        w.offset = SEGMENT_HEADER as u64;
        w.room = self.options.room();
        w.segments.push(Segment { number, first_lsn });
        Ok(())
    }

    /// Delete a segment's file, durably.
    fn remove_segment(&self, number: u64) -> io::Result<()> {
        match self.vfs.remove_file(&segment_path(&self.dir, number)) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => Err(e),
            _ => self.vfs.sync_dir(&self.dir),
        }
    }

    /// A sync that made everything before `upto` durable ended. That holds
    /// only if none failed before it: the system may have dropped what a
    /// failed one should have written, and the next one then succeeds.
    fn made_durable(&self, s: &mut SyncState, upto: Lsn) -> Result<()> {
        if let Some(why) = &s.failed {
            return Err(refused(why));
        }
        s.durable = s.durable.max(upto);
        Ok(())
    }

    /// Wait until every record before `target` is durable. Concurrent callers
    /// share one `fsync` (group commit).
    pub fn sync(&self, target: Lsn) -> Result<()> {
        // Nothing past the end of the log can become durable.
        let target = target.min(self.next_lsn());
        let mut s = lock(&self.sync_state);
        loop {
            // Asked first: what is durable stays so, whatever failed since.
            if s.durable >= target {
                return Ok(());
            }
            s = if s.syncing {
                self.synced.wait(s).unwrap_or_else(PoisonError::into_inner)
            } else {
                self.lead(s, target)?
            };
        }
    }

    /// Take the turn to sync, which one thread has at a time: sync the
    /// current segment once every record before `target` is written.
    fn lead<'a>(
        &'a self,
        mut s: MutexGuard<'a, SyncState>,
        target: Lsn,
    ) -> Result<MutexGuard<'a, SyncState>> {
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
        let result = self
            .check_failed()
            .and_then(|()| self.sync_file(file.as_ref()));
        let mut s = lock(&self.sync_state);
        s.syncing = false;
        self.synced.notify_all();
        result?;
        self.made_durable(&mut s, upto)?;
        Ok(s)
    }

    /// Sync the current segment even if all of its records are durable: its
    /// header may not be ([`Wal::rotate`]). After that, no sync of an older
    /// segment is in progress either.
    fn sync_current(&self) -> Result<()> {
        let mut s = lock(&self.sync_state);
        while s.syncing {
            s = self.synced.wait(s).unwrap_or_else(PoisonError::into_inner);
        }
        self.lead(s, 0).map(drop)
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

    /// After a checkpoint at `lsn`: delete every segment before it, and the
    /// current one too, for which a fresh one starts. Those that somebody else
    /// needs stay ([`Wal::hold`]).
    ///
    /// Call it while nothing can be appended (the store holds its writer
    /// mutex). That something could not be deleted, or no new segment could
    /// start because the disk is full, takes nothing from the checkpoint: see
    /// [`Wal::undeleted`].
    pub fn remove_segments_before(&self, lsn: Lsn) -> Result<()> {
        self.check_failed()?;
        let end = self.next_lsn();
        if lsn > end {
            return Err(Error::InvalidArgument(format!(
                "checkpoint LSN {lsn} is past the end of the log ({end})"
            )));
        }
        self.sync(end)?;
        // First, so that a full disk has room for the new segment.
        self.remove_segments_ending_before(lsn)?;
        let mut w = lock(&self.writer);
        if w.offset > SEGMENT_HEADER as u64 {
            let started = self.rotate(&mut w);
            drop(w);
            if let Err(e) = started {
                self.check_failed()?; // more than a full disk
                *lock(&self.undeleted) = Some(format!("no new segment could be started: {e}"));
                return Ok(());
            }
            self.remove_segments_ending_before(lsn)?;
        }
        Ok(())
    }

    /// After a checkpoint that began at `lsn` and was saved: delete the
    /// segments that end before it, oldest first, unless somebody still needs
    /// them ([`Wal::hold`]). Unlike [`Wal::remove_segments_before`], no segment
    /// is started, so appends go on meanwhile; the segment that holds `lsn`
    /// stays until a later checkpoint (M7 design, step 1).
    ///
    /// If one cannot be deleted, because another program reads it for example,
    /// it stays with all after it, so that they remain one stretch of the log.
    /// The next checkpoint tries again. See [`Wal::undeleted`].
    pub fn remove_segments_ending_before(&self, lsn: Lsn) -> Result<()> {
        self.check_failed()?;
        let mut undeleted = lock(&self.undeleted);
        *undeleted = None;
        // Asked with the writer locked: who holds the log from now on
        // ([`Wal::hold`]) finds only segments that stay.
        let oldest_is_over = |w: &Writer| {
            let needed = lsn.min(self.held_from());
            w.segments
                .get(1)
                .is_some_and(|next| next.first_lsn <= needed)
        };
        if !oldest_is_over(&lock(&self.writer)) {
            return Ok(());
        }
        // The segment that stays needs its header, and no sync may be using
        // one that goes.
        self.sync_current()?;
        loop {
            let oldest = {
                let mut w = lock(&self.writer);
                if !oldest_is_over(&w) {
                    return Ok(());
                }
                w.segments.remove(0)
            };
            if let Err(e) = self.remove_segment(oldest.number) {
                let path = segment_path(&self.dir, oldest.number);
                *undeleted = Some(format!("{} could not be deleted: {e}", path.display()));
                lock(&self.writer).segments.insert(0, oldest);
                return Ok(());
            }
        }
    }

    /// Why log from before the last checkpoint is still there, if it should
    /// not be.
    #[must_use]
    pub fn undeleted(&self) -> Option<String> {
        lock(&self.undeleted).clone()
    }

    /// Make the next segment ahead, once the current one is half full: create
    /// its file, give it its size, and sync it and its folder (M7 design, step
    /// 1). Starting it then costs a header ([`Wal::rotate`]), and the engine's
    /// latch is not held through those syncs. A failure here only means that
    /// the segment is made when it is needed.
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
        let made = (|| {
            let file = segment_file(self.vfs.as_ref(), &self.dir, &self.options, number)?;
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
                // It has no header, so it may stay if it must.
                let _ = self.vfs.remove_file(&segment_path(&self.dir, number));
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

/// Make the file of segment `number` at its full size, in place of one that
/// never started: appends never change its size then, and need only their data
/// synced.
fn segment_file(
    vfs: &dyn Vfs,
    dir: &Path,
    options: &WalOptions,
    number: u64,
) -> Result<Arc<dyn VfsFile>> {
    let path = segment_path(dir, number);
    if vfs.exists(&path)? {
        vfs.remove_file(&path)?;
    }
    let file: Arc<dyn VfsFile> = Arc::from(vfs.open(&path, OpenMode::CreateNew)?);
    file.set_len(options.room())?;
    Ok(file)
}

fn create_segment(
    vfs: &dyn Vfs,
    dir: &Path,
    options: &WalOptions,
    number: u64,
    first_lsn: Lsn,
) -> Result<Arc<dyn VfsFile>> {
    let file = segment_file(vfs, dir, options, number)?;
    // Only once it has its size, for which there may be no space.
    file.write_all_at(&segment_header(number, first_lsn), 0)?;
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
        // the log must be durable past that point. (`sync` stops at the end
        // of the log.)
        self.0.sync(lsn.saturating_add(1)).map_err(|e| match e {
            Error::Io(e) => e,
            other => io::Error::other(other.to_string()),
        })
    }

    fn durable_lsn(&self) -> Lsn {
        self.0.durable_lsn()
    }
}
