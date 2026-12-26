//! Copies of the log: for a backup, and the archive that restoring to a
//! chosen moment needs (M5 design, sections 4.1 and 4.4).
//!
//! Segments are copied byte for byte, under their own names, so a copy is a
//! log like any other. While somebody copies, a [`Hold`] keeps the segments
//! from being deleted.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::{
    Header, PIECE, Records, SEGMENT_HEADER, Wal, lock, read_header, read_pieces, segment_numbers,
    segment_path,
};
use crate::error::Result;
use crate::pager::Lsn;
use crate::vfs::{OpenMode, Vfs, VfsFile};

/// Keeps the log from a position on, until it is dropped.
#[derive(Debug)]
pub struct Hold {
    wal: Arc<Wal>,
    id: u64,
}

impl Hold {
    /// What comes before `lsn` is not needed any more.
    pub fn advance(&self, lsn: Lsn) {
        lock(&self.wal.holds).insert(self.id, lsn);
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        lock(&self.wal.holds).remove(&self.id);
    }
}

impl Wal {
    /// Keep every segment that has something from `lsn` on.
    pub fn hold(self: &Arc<Self>, lsn: Lsn) -> Hold {
        let mut holds = lock(&self.holds);
        let id = holds.last_key_value().map_or(0, |(id, _)| id + 1);
        holds.insert(id, lsn);
        Hold {
            wal: Arc::clone(self),
            id,
        }
    }

    /// The oldest position somebody needs.
    pub(super) fn held_from(&self) -> Lsn {
        lock(&self.holds)
            .values()
            .copied()
            .min()
            .unwrap_or(Lsn::MAX)
    }

    /// The segments on the disk, oldest first: number, and the LSN of the
    /// first record.
    pub(super) fn segments(&self) -> Vec<(u64, Lsn)> {
        let writer = lock(&self.writer);
        writer
            .segments
            .iter()
            .map(|s| (s.number, s.first_lsn))
            .collect()
    }

    /// The LSN where the oldest segment on the disk starts.
    #[must_use]
    pub fn first_lsn(&self) -> Lsn {
        self.segments().first().map_or(0, |&(_, lsn)| lsn)
    }
}

/// Which part of which segment to copy.
struct Part {
    number: u64,
    first_lsn: Lsn,
    /// Positions in the file.
    from: u64,
    to: u64,
}

/// The parts of the segments that hold the log from `from` to `to`. They start
/// with the segment's header, unless `from` is further on and `skip` says that
/// what comes before is not needed.
fn parts(wal: &Wal, from: Lsn, to: Lsn, skip: bool) -> Vec<Part> {
    let segments = wal.segments();
    let at = |first_lsn: Lsn, lsn: Lsn| SEGMENT_HEADER as u64 + (lsn - first_lsn);
    let mut out = Vec::new();
    for (i, &(number, first_lsn)) in segments.iter().enumerate() {
        let end = segments.get(i + 1).map_or(to, |next| next.1.min(to));
        // A copy of the log has a segment even if there is nothing in it yet.
        let empty = !skip && first_lsn == from && end == from;
        if end < first_lsn || (end <= from && !empty) {
            continue;
        }
        out.push(Part {
            number,
            first_lsn,
            from: if skip && from > first_lsn {
                at(first_lsn, from)
            } else {
                0
            },
            to: at(first_lsn, end),
        });
    }
    out
}

/// Copy a part of a file to the same place in another one.
fn copy(from: &dyn VfsFile, to: &dyn VfsFile, start: u64, end: u64) -> Result<()> {
    read_pieces(
        from,
        start,
        end,
        |at, piece| Ok(to.write_all_at(piece, at)?),
    )
}

/// Copy the log from `from` to `to`, which must be durable and held, into the
/// new folder `dir`. Returns the files. Without any, there is no folder either:
/// many ways to copy a backup pass over an empty one.
pub fn copy_log(wal: &Wal, vfs: &dyn Vfs, from: Lsn, to: Lsn, dir: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for part in parts(wal, from, to, false) {
        if files.is_empty() {
            vfs.create_dir_all(dir)?;
        }
        let source = vfs.open(&segment_path(&wal.dir, part.number), OpenMode::Open)?;
        let path = segment_path(dir, part.number);
        let target = vfs.open(&path, OpenMode::CreateNew)?;
        copy(source.as_ref(), target.as_ref(), 0, part.to)?;
        target.sync_all()?;
        files.push(path);
    }
    if !files.is_empty() {
        vfs.sync_dir(dir)?;
    }
    Ok(files)
}

/// The archive of an open log.
#[derive(Debug)]
pub struct Archive {
    vfs: Arc<dyn Vfs>,
    dir: PathBuf,
    /// What the archive does not have yet must stay.
    hold: Hold,
    /// Everything before this is in the archive.
    upto: Lsn,
    /// The archive does not continue what it had before.
    gap: bool,
}

/// Where the valid records of a segment end that starts at `first_lsn`.
fn end_of(file: &dyn VfsFile, size: u64, first_lsn: Lsn) -> Result<Lsn> {
    let mut records = Records::new(file, size, first_lsn, first_lsn).expect("it has a header");
    while records.next()?.is_some() {}
    Ok(records.lsn)
}

/// Whether `copy`, segment `number` in an archive with the log from `first` to
/// `end`, holds the same as the log itself.
fn same_log(
    wal: &Wal,
    vfs: &dyn Vfs,
    number: u64,
    copy: &dyn VfsFile,
    (first, end): (Lsn, Lsn),
) -> Result<bool> {
    let segments = wal.segments();
    let Some(&(_, ours)) = segments.iter().find(|&&(n, _)| n == number) else {
        // Deleted here, unless the numbers of the two logs do not match.
        return Ok(segments.first().is_none_or(|&(_, oldest)| end <= oldest));
    };
    if ours != first {
        return Ok(false);
    }
    let file = vfs.open(&segment_path(&wal.dir, number), OpenMode::Open)?;
    let size = SEGMENT_HEADER as u64 + (end - first);
    let (mut a, mut b) = (vec![0; PIECE], vec![0; PIECE]);
    let mut at = 0;
    while at < size {
        let n = usize::try_from((size - at).min(PIECE as u64)).expect("a piece");
        file.read_exact_at(&mut a[..n], at)?;
        copy.read_exact_at(&mut b[..n], at)?;
        if a[..n] != b[..n] {
            return Ok(false);
        }
        at += n as u64;
    }
    Ok(true)
}

impl Archive {
    /// Archive `wal` in `dir`, from where the segments there end.
    ///
    /// `None`: those are from a log that went another way. Somebody put back an
    /// older copy of the cluster's files, and what it did since is not what
    /// it had done before.
    pub fn open(wal: &Arc<Wal>, vfs: Arc<dyn Vfs>, dir: &Path) -> Result<Option<Self>> {
        let hold = wal.hold(0); // nothing may go while this looks around
        vfs.create_dir_all(dir)?;
        let mut archived = None;
        for number in segment_numbers(vfs.as_ref(), dir)?.into_iter().rev() {
            let path = segment_path(dir, number);
            let file = vfs.open(&path, OpenMode::Open)?;
            let size = file.size()?;
            match read_header(file.as_ref(), size, number)? {
                Header::Starts(first) => {
                    let end = end_of(file.as_ref(), size, first)?;
                    if end > wal.next_lsn()
                        || !same_log(wal, vfs.as_ref(), number, file.as_ref(), (first, end))?
                    {
                        return Ok(None);
                    }
                    archived = Some(end);
                    break;
                }
                // Nobody else has it any more, so it stays. It counts as
                // missing.
                Header::Damaged if wal.segments().iter().all(|&(n, _)| n != number) => {}
                // A crash while it was being created, or it is copied again.
                _ => {
                    drop(file);
                    vfs.remove_file(&path)?;
                }
            }
        }
        let oldest = wal.first_lsn();
        let (upto, gap) = match archived {
            Some(end) if end >= oldest => (end, false),
            Some(_) => (oldest, true),
            None => (oldest, false),
        };
        hold.advance(upto);
        Ok(Some(Self {
            vfs,
            dir: dir.to_path_buf(),
            hold,
            upto,
            gap,
        }))
    }

    /// Everything before this is in the archive.
    #[must_use]
    pub fn upto(&self) -> Lsn {
        self.upto
    }

    /// Whether log is missing between what the archive had when it was opened
    /// and what it got since. Restoring cannot cross that.
    #[must_use]
    pub fn has_gap(&self) -> bool {
        self.gap
    }

    /// Copy what became durable since the last time.
    pub fn step(&mut self, wal: &Wal) -> Result<()> {
        let end = wal.durable_lsn();
        if end <= self.upto {
            return Ok(());
        }
        for part in parts(wal, self.upto, end, true) {
            let source = self
                .vfs
                .open(&segment_path(&wal.dir, part.number), OpenMode::Open)?;
            let path = segment_path(&self.dir, part.number);
            let target = self.vfs.open(&path, OpenMode::OpenOrCreate)?;
            // Somebody may have tidied up there. All of this segment still
            // exists here, so it can be copied again.
            let from = if target.size()? < part.from {
                0
            } else {
                part.from
            };
            // After a failed attempt, the same bytes are written once more.
            copy(source.as_ref(), target.as_ref(), from, part.to)?;
            target.sync_data()?;
            self.vfs.sync_dir(&self.dir)?;
            self.upto = part.first_lsn + (part.to - SEGMENT_HEADER as u64);
            self.hold.advance(self.upto);
        }
        Ok(())
    }
}
