//! Making a cluster from backups, as it was at their end or at a moment that
//! the log archive reaches (M5 design, section 4).

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::crypto::{KEY_BACKUP, KEY_FILE, KeyRing};
use crate::engine::backup::{PAGES_FILE, PAGES_HEADER, PAGES_MAGIC, PAGES_VERSION};
use crate::engine::{EngineOptions, KeyOptions, TIME_SLOT, TIMESTAMP_SLOT, Ts, give_name, keys};
use crate::error::{Error, Result};
use crate::pager::{FIRST_DATA_PAGE, Lsn, MetaState, PageId, page};
use crate::store::{self, DATA_FILE, NEW_DATA_FILE, Store, WAL_DIR};
use crate::vfs::{OpenMode, Vfs, VfsFile};
use crate::wal::{Wal, find_segments, segment_path};

/// How far to go on after the last backup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Until {
    /// Every commit up to this time (microseconds since 1970, UTC).
    Time(u64),
    /// Every commit up to this one.
    Ts(Ts),
}

impl Until {
    /// Whether the commit that made `meta` comes after it.
    fn is_before(self, meta: &MetaState) -> bool {
        match self {
            Self::Time(time) => meta.roots[TIME_SLOT] > time,
            Self::Ts(ts) => meta.roots[TIMESTAMP_SLOT] > ts,
        }
    }
}

/// What to restore.
pub struct Plan<'a> {
    /// A full backup, and the incremental ones that build on it, in order.
    pub backups: &'a [PathBuf],
    /// Where the log of the last one ends: its [`crate::engine::BackupReport::to`].
    pub end: Lsn,
    /// Where to find the log after that: the folder of the cluster's history
    /// in its archive.
    pub archive: Option<&'a Path>,
    /// Without it, everything there is.
    pub until: Option<Until>,
    pub key: Option<&'a KeyOptions>,
    pub options: EngineOptions,
}

/// The cluster that [`restore`] made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Restored {
    /// Its last commit, and when that happened.
    pub last_ts: Ts,
    pub last_time: u64,
    /// Whether this is all there was up to [`Plan::until`]. If not, the log
    /// ended before, and commits may be missing.
    pub reached: bool,
    /// Log records that were replayed.
    pub records: u64,
}

const PIECE: usize = 1 << 20;

fn copy_file(vfs: &dyn Vfs, from: &Path, to: &Path) -> Result<()> {
    let source = vfs.open(from, OpenMode::Open)?;
    let target = vfs.open(to, OpenMode::OpenOrCreate)?;
    target.set_len(0)?;
    let size = source.size()?;
    let mut piece = vec![0; PIECE];
    let mut at = 0;
    while at < size {
        let n = usize::try_from((size - at).min(PIECE as u64)).expect("a piece");
        source.read_exact_at(&mut piece[..n], at)?;
        target.write_all_at(&piece[..n], at)?;
        at += n as u64;
    }
    target.sync_all()?;
    Ok(())
}

/// Put the pages of an incremental backup where they belong
/// ([`PAGES_FILE`] says how they are stored).
fn apply_pages(vfs: &dyn Vfs, from: &Path, data: &dyn VfsFile) -> Result<()> {
    let damaged = |what: &str| Error::Corruption(format!("{} is damaged: {what}", from.display()));
    let file = vfs.open(from, OpenMode::Open)?;
    let size = file.size()?;
    let mut head = [0; PAGES_HEADER];
    file.read_exact_at(&mut head, 0)
        .map_err(|_| damaged("it is too short"))?;
    if head[..PAGES_MAGIC.len()] != *PAGES_MAGIC {
        return Err(damaged("it does not start like a pages file"));
    }
    let version = head[PAGES_MAGIC.len()];
    if version > PAGES_VERSION {
        return Err(Error::Format(format!(
            "{} was written by a newer Senorita (version {version}; this build reads version \
             {PAGES_VERSION})",
            from.display()
        )));
    }
    if version != PAGES_VERSION || head[10..12] != [0, 0] {
        return Err(damaged("its header is not one this build wrote"));
    }
    let page_size = u32::from_le_bytes(head[12..16].try_into().expect("4 bytes")) as usize;
    page::validate_page_size(page_size).map_err(|_| damaged("its page size is not valid"))?;
    let entry = 8 + page_size;
    let mut left = size - PAGES_HEADER as u64;
    if !left.is_multiple_of(entry as u64) {
        return Err(damaged("its last page is cut short"));
    }
    // The two meta pages come first, then the data pages in ascending order.
    // Those past the end of the data so far follow one another: a page left
    // out there would be in no backup, and an id must not make the file as
    // long as it says (M7 design, step 6).
    let mut next: PageId = 0;
    let mut pages = data.size()? / page_size as u64;
    let mut piece = vec![0; (PIECE / entry).max(1) * entry];
    // Those that follow one another are written together, up to page `next`.
    let mut run = Vec::with_capacity(piece.len());
    let write = |run: &mut Vec<u8>, next: PageId| -> Result<()> {
        data.write_all_at(run, next * page_size as u64 - run.len() as u64)?;
        run.clear();
        Ok(())
    };
    while left > 0 {
        let n = usize::try_from(left).map_or(piece.len(), |left| left.min(piece.len()));
        file.read_exact_at(&mut piece[..n], size - left)?;
        left -= n as u64;
        for entry in piece[..n].chunks_exact(entry) {
            let (id, page) = entry.split_first_chunk().expect("an id");
            let id = u64::from_le_bytes(*id);
            let in_order = id == next || (id > next && next >= FIRST_DATA_PAGE);
            if !in_order || id > pages {
                return Err(damaged(&format!("page {id} is out of place")));
            }
            if id != next {
                write(&mut run, next)?;
            }
            run.extend_from_slice(page);
            next = id + 1;
            pages = pages.max(next);
        }
        write(&mut run, next)?;
    }
    if next < FIRST_DATA_PAGE {
        return Err(damaged("its meta pages are missing"));
    }
    Ok(())
}

/// Collect the log for the new cluster in the folder `wal`: that of the last
/// backup, and what the archive has beyond it, up to where replay will stop.
/// Returns whether there is any: a backup in which nothing was committed after
/// its checkpoint has none.
fn collect_log(
    vfs: &dyn Vfs,
    plan: &Plan<'_>,
    last: &Path,
    wal: &Path,
    keys: &KeyRing,
) -> Result<bool> {
    let own = last.join(WAL_DIR);
    let mut log = if vfs.exists(&own)? {
        find_segments(vfs, &own)?
    } else {
        Vec::new()
    };
    // Where the backup ends, the archive goes on in the last segment that
    // starts there or before. The backup can have a part of it.
    let mut beyond = Vec::new();
    if let Some(archive) = plan.archive {
        beyond = find_segments(vfs, archive)?;
        let starts_before = |lsn: Option<Lsn>| lsn.is_some_and(|lsn| lsn <= plan.end);
        if let Some(at) = beyond.iter().rposition(|s| starts_before(s.first_lsn)) {
            let ends_before = !beyond[at].goes_beyond(plan.end);
            beyond.drain(..at + usize::from(ends_before));
        }
    }
    if let Some(first) = beyond.first() {
        log.retain(|segment| segment.number < first.number);
    }
    log.append(&mut beyond);
    for segment in &log {
        copy_file(vfs, &segment.path, &segment_path(wal, segment.number))?;
        // The archive can have weeks of log after the moment to go back to.
        let first = segment.first_record(vfs, keys);
        let first = first.and_then(|record| store::meta_after(&record).ok());
        if first.is_some_and(|meta| plan.until.is_some_and(|until| until.is_before(&meta))) {
            break;
        }
    }
    Ok(!log.is_empty())
}

/// Make the cluster that `plan` describes in `target`, an empty or missing
/// folder. It starts a history of its own.
pub fn restore(vfs: &Arc<dyn Vfs>, target: &Path, plan: &Plan<'_>) -> Result<Restored> {
    let files = vfs.as_ref();
    let (Some(first), Some(last)) = (plan.backups.first(), plan.backups.last()) else {
        return Err(Error::InvalidArgument(
            "there is no backup to restore".into(),
        ));
    };
    files.create_dir_all(target)?;
    if !files.list_dir(target)?.is_empty() {
        return Err(Error::InvalidArgument(format!(
            "{} is not empty: restore into a folder of its own",
            target.display()
        )));
    }

    // 1. The pages, oldest backup first.
    let data = target.join(NEW_DATA_FILE);
    copy_file(files, &first.join(DATA_FILE), &data)?;
    {
        let file = files.open(&data, OpenMode::Open)?;
        for backup in &plan.backups[1..] {
            apply_pages(files, &backup.join(PAGES_FILE), file.as_ref())?;
        }
        file.sync_all()?;
    }

    // 2. The keys.
    for name in [KEY_FILE, KEY_BACKUP] {
        if files.exists(&last.join(name))? {
            copy_file(files, &last.join(name), &target.join(name))?;
        }
    }
    let page_size = plan.options.store.pager.page_size;
    let keys = keys::unlock(files, target, true, page_size, plan.key)?;
    let ring = KeyRing::new(keys.as_ref());

    // 3. The log: of the last backup, then what the archive has beyond it.
    let wal = target.join(WAL_DIR);
    files.create_dir_all(&wal)?;
    if !collect_log(files, plan, last, &wal, &ring)? {
        // A log that starts where the pages are.
        let (vfs, ring) = (Arc::clone(vfs), Arc::clone(&ring));
        Wal::create(vfs, &wal, plan.options.store.wal, plan.end, ring)?;
    }

    // 4. Replay the log.
    let mut too_new = false;
    let mut stopped = false;
    let mut stop = |lsn: Lsn, meta: &MetaState| {
        let over = plan.until.is_some_and(|until| until.is_before(meta));
        // The pages can be as new as the end of the backup, so this is the
        // earliest state that it can give.
        too_new |= over && lsn < plan.end;
        stopped |= over;
        over
    };
    let (store, recovery) = Store::recover(
        Arc::clone(vfs),
        target,
        NEW_DATA_FILE,
        plan.options.store,
        ring,
        &mut stop,
    )
    .map_err(|e| match e {
        Error::Corruption(why) if plan.archive.is_some() => Error::Corruption(format!(
            "{why}. The log archive cannot bring this backup further forward: log is missing in \
             it, or the data key was changed. Try a newer backup"
        )),
        e => e,
    })?;
    let pager = store.pager();
    let state = pager.meta_state();
    if too_new || plan.until.is_some_and(|until| until.is_before(&state)) {
        return Err(Error::InvalidArgument(
            "the backup is newer than the moment to go back to: use an older one".into(),
        ));
    }

    // 5. From here on it goes its own way.
    pager.start_new_history()?;
    store.checkpoint()?;
    give_name(files, target)?;
    let last_ts = pager.root(TIMESTAMP_SLOT);
    Ok(Restored {
        last_ts,
        last_time: pager.root(TIME_SLOT),
        reached: stopped
            || match plan.until {
                None => true,
                Some(Until::Time(_)) => false,
                Some(Until::Ts(ts)) => last_ts == ts,
            },
        records: recovery.records,
    })
}
