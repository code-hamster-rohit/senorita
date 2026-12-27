//! Looking after a cluster in use: backups and restoring, compaction,
//! scrubbing, and a disk that misbehaves. Everything runs on plain and on
//! encrypted clusters.

use std::sync::atomic::AtomicBool;

use super::*;
use crate::crypto::{Cipher, KeySource, Secret};
use crate::pager::{FIRST_DATA_PAGE, PagerOptions};
use crate::restore::{Plan, Restored, Until, restore};
use crate::vfs::{Crash, Faults, MemVfs, OpenMode, VfsFile, read_file};
use crate::wal::WalOptions;

const PS: usize = 4096;
const TREES: std::ops::RangeInclusive<TreeId> = 1..=4;

/// Every commit gets a time of its own.
fn clock() -> u64 {
    static NOW: AtomicU64 = AtomicU64::new(1_000_000);
    NOW.fetch_add(1_000, Ordering::Relaxed)
}

fn options() -> EngineOptions {
    EngineOptions {
        store: StoreOptions {
            pager: PagerOptions {
                page_size: PS,
                cache_pages: 64,
            },
            wal: WalOptions {
                segment_size: 64 * 1024,
            },
            keep_log: false,
        },
        checkpoint_wal_size: 256 * 1024,
        clock,
        ..EngineOptions::default()
    }
}

fn some_key(n: u8) -> KeyOptions {
    KeyOptions {
        source: KeySource::Key(Secret::new([n; 32])),
        recovery: None,
        cipher: Cipher::best(),
    }
}

fn both() -> [Option<KeyOptions>; 2] {
    [None, Some(some_key(1))]
}

fn dir() -> &'static Path {
    Path::new("cluster")
}

fn open_dir(vfs: &MemVfs, dir: &Path, key: Option<&KeyOptions>) -> Result<Engine> {
    Engine::open(Arc::new(vfs.clone()), dir, options(), true, "test", key)
}

fn open(vfs: &MemVfs, key: Option<&KeyOptions>) -> Engine {
    open_dir(vfs, dir(), key).unwrap()
}

/// For a cluster with an archive: its log stays until the archive has it.
fn open_to_archive(vfs: &MemVfs, key: Option<&KeyOptions>) -> Engine {
    let mut options = options();
    options.store.keep_log = true;
    Engine::open(Arc::new(vfs.clone()), dir(), options, true, "test", key).unwrap()
}

/// `splitmix64`.
struct Rng(u64);

impl Rng {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        (z ^ (z >> 31)) % n
    }
}

type Contents = BTreeMap<(TreeId, Vec<u8>), Vec<u8>>;

/// Everything that was committed, by timestamp.
type History = BTreeMap<Ts, Vec<Op>>;

fn apply(contents: &mut Contents, ops: &[Op]) {
    for op in ops {
        match op {
            Op::Put { tree, key, value } => {
                contents.insert((*tree, key.clone()), value.clone());
            }
            Op::Delete { tree, key } => {
                contents.remove(&(*tree, key.clone()));
            }
            Op::DropTree { tree } => contents.retain(|(t, _), _| t != tree),
            Op::CreateTree { .. } | Op::Check { .. } => {}
        }
    }
}

/// The contents after every commit up to `ts`.
fn model(history: &History, ts: Ts) -> Contents {
    let mut out = Contents::new();
    for ops in history.range(..=ts).map(|(_, ops)| ops) {
        apply(&mut out, ops);
    }
    out
}

fn contents_at(engine: &Engine, ts: Option<Ts>) -> Contents {
    TREES
        .flat_map(|tree| {
            let rows = engine.scan(tree, None, None, false, None, ts).unwrap();
            rows.into_iter().map(move |(k, v)| ((tree, k), v))
        })
        .collect()
}

fn contents(engine: &Engine) -> Contents {
    contents_at(engine, None)
}

/// A few random writes: mostly small values, some of several pages.
fn random_ops(rng: &mut Rng) -> Vec<Op> {
    (0..=rng.below(4))
        .map(|_| {
            let tree = 1 + rng.below(4);
            let key = format!("key-{:04}", rng.below(120)).into_bytes();
            match rng.below(100) {
                0 => Op::DropTree { tree },
                1..=25 => Op::Delete { tree, key },
                kind => {
                    let length = if kind > 94 { 20_000 } else { 900 };
                    let filler = vec![b'a' + (kind % 26) as u8; rng.below(length) as usize];
                    let value = [&rng.below(u64::MAX).to_le_bytes()[..], &filler].concat();
                    Op::Put { tree, key, value }
                }
            }
        })
        .collect()
}

fn churn(engine: &Engine, rng: &mut Rng, history: &Mutex<History>) -> Ts {
    let ops = random_ops(rng);
    let ts = engine.commit(&ops, None).unwrap();
    lock(history).insert(ts, ops);
    ts
}

/// Vacuum until a whole pass ran.
fn vacuum_all(engine: &Engine) {
    for _ in 0..2 {
        while !engine.vacuum(1000).unwrap().finished {}
    }
}

fn verify(engine: &Engine) {
    engine.check().unwrap();
    assert_eq!(engine.check_space().unwrap().lost, 0);
}

/// Restore backups, and return the result and what is in it.
fn restored(
    vfs: &MemVfs,
    target: &str,
    chain: &[(&str, &BackupReport)],
    archive: Option<&Path>,
    until: Option<Until>,
    key: Option<&KeyOptions>,
) -> Result<(Restored, Contents)> {
    let backups: Vec<PathBuf> = chain.iter().map(|(name, _)| PathBuf::from(name)).collect();
    let plan = Plan {
        backups: &backups,
        end: chain.last().unwrap().1.to,
        archive,
        until,
        key,
        options: options(),
    };
    let files: Arc<dyn Vfs> = Arc::new(vfs.clone());
    let facts = restore(&files, Path::new(target), &plan)?;
    let engine = open_dir(vfs, Path::new(target), key).unwrap();
    verify(&engine);
    let contents = contents(&engine);
    engine.close().unwrap();
    Ok((facts, contents))
}

// --- backups ------------------------------------------------------------------------------

#[test]
fn backups_taken_during_writes_restore_to_their_end() {
    for key in both() {
        let vfs = MemVfs::new();
        let engine = open(&vfs, key.as_ref());
        let history = Mutex::new(History::new());
        let mut rng = Rng(1);
        for _ in 0..150 {
            churn(&engine, &mut rng, &history);
        }
        let done = AtomicBool::new(false);
        let mut reports: Vec<(String, BackupReport)> = Vec::new();
        std::thread::scope(|s| {
            for seed in 2..4 {
                let (engine, history, done) = (&engine, &history, &done);
                s.spawn(move || {
                    let mut rng = Rng(seed);
                    while !done.load(Ordering::Relaxed) {
                        churn(engine, &mut rng, history);
                        if rng.below(10) == 0 {
                            engine.vacuum(200).unwrap();
                        }
                    }
                });
            }
            for n in 0..5 {
                let since = reports.last().map(|(_, report)| report.from);
                let name = format!("backup-{n}");
                let report = engine.backup(Path::new(&name), since, None).unwrap();
                reports.push((name, report));
            }
            // And another full one, which must not depend on the others.
            let report = engine.backup(Path::new("full"), None, None).unwrap();
            reports.push(("full".into(), report));
            done.store(true, Ordering::Relaxed);
        });
        let history = history.into_inner().unwrap();
        let (full, chain) = reports.split_last().unwrap();
        let chain: Vec<_> = chain.iter().map(|(n, r)| (n.as_str(), r)).collect();
        for n in 1..=chain.len() {
            let (name, report) = chain[n - 1];
            let target = format!("restored-{name}");
            let (facts, now) =
                restored(&vfs, &target, &chain[..n], None, None, key.as_ref()).unwrap();
            assert_eq!(facts.last_ts, report.last_ts, "{name}");
            assert_eq!(facts.last_time, report.last_time, "{name}");
            assert!(now == model(&history, report.last_ts), "{name}");
        }
        let alone = [(full.0.as_str(), &full.1)];
        let (_, now) = restored(&vfs, "alone", &alone, None, None, key.as_ref()).unwrap();
        assert!(now == model(&history, full.1.last_ts));
        assert_eq!(full.1.encrypted, key.is_some());
        // Every file is as described.
        for (name, report) in &reports {
            for file in &report.files {
                let bytes = read_file(&vfs, &Path::new(name).join(&file.name)).unwrap();
                assert_eq!(bytes.len() as u64, file.size);
            }
        }
        verify(&engine);
    }
}

#[test]
fn an_incremental_backup_has_only_what_changed() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, None);
    let history = Mutex::new(History::new());
    let mut rng = Rng(5);
    for _ in 0..400 {
        churn(&engine, &mut rng, &history);
    }
    let full = engine.backup(Path::new("full"), None, None).unwrap();
    assert_eq!(full.pages, full.page_count - FIRST_DATA_PAGE);
    let op = Op::Put {
        tree: 1,
        key: b"one".to_vec(),
        value: b"more".to_vec(),
    };
    engine.commit(&[op], None).unwrap();
    let next = engine.backup(Path::new("next"), Some(full.from), None);
    let next = next.unwrap();
    assert!(next.pages < 12, "{} of {}", next.pages, full.pages);
    assert_eq!(next.history, full.history);
}

#[test]
fn a_damaged_or_newer_pages_file_is_refused() {
    use super::backup::{PAGES_FILE, PAGES_HEADER};
    let vfs = MemVfs::new();
    let engine = open(&vfs, None);
    let history = Mutex::new(History::new());
    let mut rng = Rng(6);
    for _ in 0..100 {
        churn(&engine, &mut rng, &history);
    }
    let full = engine.backup(Path::new("full"), None, None).unwrap();
    for _ in 0..20 {
        churn(&engine, &mut rng, &history);
    }
    let next = engine
        .backup(Path::new("next"), Some(full.from), None)
        .unwrap();
    engine.close().unwrap();
    let chain = [("full", &full), ("next", &next)];
    restored(&vfs, "good", &chain, None, None, None).unwrap();

    let path = Path::new("next").join(PAGES_FILE);
    let good = read_file(&vfs, &path).unwrap();
    let entry = 8 + PS;
    let id_at = |n: usize| PAGES_HEADER + n * entry;
    let entries = (good.len() - PAGES_HEADER) / entry;
    assert!(entries >= 3, "two meta pages and a changed one");
    let id_of = |n: usize| u64::from_le_bytes(good[id_at(n)..id_at(n) + 8].try_into().unwrap());
    let with_id = |n: usize, id: u64| {
        let mut bytes = good.clone();
        bytes[id_at(n)..id_at(n) + 8].copy_from_slice(&id.to_le_bytes());
        bytes
    };
    let mut newer = good.clone();
    newer[9] = 2;
    let mut no_size = good.clone();
    no_size[12..16].copy_from_slice(&1000u32.to_le_bytes());
    let cases = [
        ("newer", newer),
        ("no size", no_size),
        ("meta pages swapped", with_id(0, 1)),
        ("a data page first", with_id(0, 5)),
        ("one meta page", with_id(1, 2)),
        ("a page twice", with_id(entries - 1, id_of(entries - 2))),
        // Its offset does not fit in 64 bits.
        ("far away", with_id(entries - 1, u64::MAX / 2)),
        // It does, but no disk is that large (M7 design, step 6).
        ("past every disk", with_id(entries - 1, 1 << 40)),
        (
            "a page left out",
            with_id(entries - 1, full.page_count.max(next.page_count) + 1),
        ),
        ("cut short", good[..id_at(1) + 100].to_vec()),
        ("no meta pages", good[..PAGES_HEADER].to_vec()),
    ];
    for (what, bytes) in cases {
        crate::vfs::write_file_atomic(&vfs, &path, &bytes).unwrap();
        let target = format!("bad {what}");
        match restored(&vfs, &target, &chain, None, None, None) {
            Err(Error::Format(why)) if what == "newer" => {
                assert!(why.contains("newer Senorita"), "{why}");
            }
            Err(Error::Corruption(why)) if what != "newer" => {
                assert!(why.contains("pages.sdb is damaged"), "{what}: {why}");
            }
            other => panic!("{what}: {other:?}"),
        }
    }
}

#[test]
fn every_moment_after_a_backup_can_be_restored() {
    for key in both() {
        let vfs = MemVfs::new();
        let mut engine = open_to_archive(&vfs, key.as_ref());
        engine.start_archive(Path::new("archive")).unwrap();
        let archive = Path::new("archive").join(hex(&engine.history()));
        let history = Mutex::new(History::new());
        let mut rng = Rng(11);
        for _ in 0..60 {
            churn(&engine, &mut rng, &history);
        }
        let backup = engine.backup(Path::new("backup"), None, None).unwrap();
        let mut times = BTreeMap::new();
        for n in 0..160 {
            let ts = churn(&engine, &mut rng, &history);
            times.insert(ts, engine.stats().last_commit_time);
            match n % 20 {
                3 => engine.archive_step().unwrap(),
                7 => drop(engine.vacuum(300).unwrap()),
                11 => engine.checkpoint().unwrap(),
                13 => engine.start_compaction(),
                14..=19 => drop(engine.compact_step(8).unwrap()),
                _ => {}
            }
            if n == 80 || n == 120 {
                // A crash: what the archive did not get yet is still here.
                drop(engine);
                vfs.crash(Crash::Random(n));
                engine = open_to_archive(&vfs, key.as_ref());
                let start = engine.start_archive(Path::new("archive")).unwrap();
                assert_eq!(start, ArchiveStart::Continued);
            }
        }
        let last = engine.last_ts();
        engine.close().unwrap();
        let history = history.into_inner().unwrap();
        let chain = [("backup", &backup)];
        let mut n = 0;
        let mut go_back = |until| {
            n += 1;
            let target = format!("restored-{n}");
            restored(&vfs, &target, &chain, Some(&archive), until, key.as_ref())
        };
        for ts in (backup.last_ts..=last).step_by(9) {
            let (facts, now) = go_back(Some(Until::Ts(ts))).unwrap();
            assert_eq!((facts.last_ts, facts.reached), (ts, true));
            assert!(now == model(&history, ts), "at {ts}");
            if let Some(&time) = times.get(&ts) {
                let (facts, now) = go_back(Some(Until::Time(time + 1))).unwrap();
                assert_eq!((facts.last_ts, facts.last_time), (ts, time));
                assert!(now == model(&history, ts), "at {ts}, by time");
            }
        }
        let (facts, now) = go_back(None).unwrap();
        assert_eq!((facts.last_ts, facts.reached), (last, true));
        assert!(now == model(&history, last));
        // The log says nothing about the time after its last commit.
        for until in [Until::Ts(last + 1), Until::Time(u64::MAX)] {
            let (facts, _) = go_back(Some(until)).unwrap();
            assert_eq!((facts.last_ts, facts.reached), (last, false));
        }
        // Not before the backup.
        for until in [Until::Ts(backup.last_ts - 1), Until::Time(5)] {
            let err = go_back(Some(until)).unwrap_err();
            assert!(err.to_string().contains("use an older one"), "{err}");
        }
    }
}

#[test]
fn an_archive_that_somebody_emptied_goes_on() {
    let vfs = MemVfs::new();
    let engine = open_to_archive(&vfs, None);
    engine.start_archive(Path::new("archive")).unwrap();
    let archive = Path::new("archive").join(hex(&engine.history()));
    let history = Mutex::new(History::new());
    let mut rng = Rng(6);
    for n in 0..60 {
        churn(&engine, &mut rng, &history);
        if n % 10 == 0 {
            engine.archive_step().unwrap();
        }
    }
    let segments = vfs.list_dir(&archive).unwrap();
    assert!(segments.len() > 1);
    for name in segments {
        vfs.remove_file(&archive.join(name)).unwrap();
    }
    let backup = engine.backup(Path::new("backup"), None, None).unwrap();
    for _ in 0..40 {
        churn(&engine, &mut rng, &history);
        engine.archive_step().unwrap();
    }
    assert_eq!(engine.archive_behind(), Some(0));
    let chain = [("backup", &backup)];
    let (facts, now) = restored(&vfs, "copy", &chain, Some(&archive), None, None).unwrap();
    assert_eq!(facts.last_ts, engine.last_ts());
    assert!(now == model(&lock(&history), facts.last_ts));
}

/// The files of the cluster, with their contents.
fn cluster_files(vfs: &MemVfs) -> Vec<(PathBuf, Vec<u8>)> {
    let mut out = Vec::new();
    for folder in [dir().to_path_buf(), dir().join(WAL_DIR)] {
        for name in vfs.list_dir(&folder).unwrap() {
            let path = folder.join(name);
            if path != dir().join(WAL_DIR) && path != dir().join(LOCK_FILE) {
                let bytes = read_file(vfs, &path).unwrap();
                out.push((path, bytes));
            }
        }
    }
    out
}

#[test]
fn an_old_copy_put_back_by_hand_gets_an_archive_of_its_own() {
    for (seed, longer) in [(1, false), (2, true)] {
        let vfs = MemVfs::new();
        let folder = Path::new("archive");
        let engine = open_to_archive(&vfs, None);
        let history = Mutex::new(History::new());
        let mut rng = Rng(seed);
        engine.start_archive(folder).unwrap();
        for _ in 0..30 {
            churn(&engine, &mut rng, &history);
        }
        engine.close().unwrap();
        let old = cluster_files(&vfs);
        let common = lock(&history).clone();

        // One future...
        let engine = open_to_archive(&vfs, None);
        assert_eq!(
            engine.start_archive(folder).unwrap(),
            ArchiveStart::Continued
        );
        let first = folder.join(hex(&engine.history()));
        let backup = engine.backup(Path::new("backup"), None, None).unwrap();
        for _ in 0..30 {
            churn(&engine, &mut rng, &history);
        }
        let last = engine.last_ts();
        engine.close().unwrap();

        // ...and another one, from the same past.
        for (path, _) in cluster_files(&vfs) {
            vfs.remove_file(&path).unwrap();
        }
        for (path, bytes) in &old {
            let file = vfs.open(path, OpenMode::CreateNew).unwrap();
            file.write_all_at(bytes, 0).unwrap();
            file.sync_all().unwrap();
        }
        let engine = open_to_archive(&vfs, None);
        let other = Mutex::new(common);
        if longer {
            // It ran without the archive, until its log was longer.
            for _ in 0..90 {
                churn(&engine, &mut rng, &other);
            }
        }
        assert_eq!(
            engine.start_archive(folder).unwrap(),
            ArchiveStart::NewHistory
        );
        let second = folder.join(hex(&engine.history()));
        assert_ne!(first, second);
        let after = engine.backup(Path::new("after"), None, None).unwrap();
        for _ in 0..30 {
            churn(&engine, &mut rng, &other);
        }
        let other_last = engine.last_ts();
        engine.close().unwrap();
        for (name, report, archive, commits, last) in [
            ("backup", &backup, &first, &history, last),
            ("after", &after, &second, &other, other_last),
        ] {
            let target = format!("from-{name}");
            let chain = [(name, report)];
            let (facts, now) = restored(&vfs, &target, &chain, Some(archive), None, None).unwrap();
            assert_eq!(facts.last_ts, last, "{name}");
            assert!(now == model(&lock(commits), last), "{name}");
        }
    }
}

#[test]
fn what_the_archive_lacks_is_known_before_it_starts() {
    let vfs = MemVfs::new();
    let engine = open_to_archive(&vfs, None);
    let history = Mutex::new(History::new());
    let mut rng = Rng(9);
    let mut before = engine.archive_behind().unwrap();
    for _ in 0..4 {
        for _ in 0..10 {
            churn(&engine, &mut rng, &history);
        }
        engine.checkpoint().unwrap(); // which deletes none of it
        let behind = engine.archive_behind().unwrap();
        assert!(behind > before);
        before = behind;
    }
    assert_eq!(engine.archive_upto(), None);
    engine.start_archive(Path::new("archive")).unwrap();
    engine.archive_step().unwrap();
    assert_eq!(engine.archive_behind(), Some(0));
    engine.close().unwrap();
    // Without an archive, there is nothing to lack.
    assert_eq!(open(&vfs, None).archive_behind(), None);
}

#[test]
fn a_gap_in_the_archive_is_noticed() {
    let vfs = MemVfs::new();
    let folder = Path::new("archive");
    let engine = open(&vfs, None);
    let history = Mutex::new(History::new());
    let mut rng = Rng(8);
    engine.start_archive(folder).unwrap();
    for _ in 0..30 {
        churn(&engine, &mut rng, &history);
    }
    engine.close().unwrap();
    let engine = open(&vfs, None); // for a while without the archive
    for _ in 0..150 {
        churn(&engine, &mut rng, &history);
    }
    engine.close().unwrap();
    let engine = open(&vfs, None);
    assert_eq!(engine.start_archive(folder).unwrap(), ArchiveStart::Gap);
    // A backup from after the gap does not mind.
    let archive = folder.join(hex(&engine.history()));
    let backup = engine.backup(Path::new("backup"), None, None).unwrap();
    for _ in 0..30 {
        churn(&engine, &mut rng, &history);
    }
    engine.archive_step().unwrap();
    let chain = [("backup", &backup)];
    let (facts, now) = restored(&vfs, "copy", &chain, Some(&archive), None, None).unwrap();
    assert_eq!(facts.last_ts, engine.last_ts());
    assert!(now == model(&lock(&history), facts.last_ts));
}

#[test]
fn a_restored_cluster_goes_its_own_way() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, None);
    let history = Mutex::new(History::new());
    let mut rng = Rng(3);
    for _ in 0..30 {
        churn(&engine, &mut rng, &history);
    }
    let backup = engine.backup(Path::new("backup"), None, None).unwrap();
    restored(&vfs, "copy", &[("backup", &backup)], None, None, None).unwrap();
    let copy = open_dir(&vfs, Path::new("copy"), None).unwrap();
    assert_ne!(copy.history(), engine.history());
    let before = copy.history();
    drop(copy);
    let copy = open_dir(&vfs, Path::new("copy"), None).unwrap();
    assert_eq!(copy.history(), before);

    // A backup is not a cluster, nor a place for one. Nor is a log alone: it
    // may be all that is left of a cluster.
    for name in ["backup", "cluster/wal"] {
        let err = open_dir(&vfs, Path::new(name), None).unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    }
    let err = engine.backup(Path::new("copy"), None, None).unwrap_err();
    assert!(err.to_string().contains("not empty"), "{err}");
}

#[test]
fn a_backup_can_have_a_key_of_its_own_and_outlives_key_changes() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, Some(&some_key(1)));
    let history = Mutex::new(History::new());
    let mut rng = Rng(8);
    for _ in 0..150 {
        churn(&engine, &mut rng, &history);
    }
    engine.rotate_data_key().unwrap();
    engine.reencrypt_step(4).unwrap(); // in the middle of it
    let other = some_key(2);
    let backup = engine.backup(Path::new("backup"), None, Some(&other.source));
    let backup = backup.unwrap();
    while !engine.reencrypt_step(64).unwrap().finished {}
    let next = engine.backup(Path::new("next"), Some(backup.from), Some(&other.source));
    let next = next.unwrap();
    let want = model(&lock(&history), next.last_ts);
    let chain = [("backup", &backup), ("next", &next)];
    for n in [1, 2] {
        let target = format!("restored-{n}");
        let (_, now) = restored(&vfs, &target, &chain[..n], None, None, Some(&other)).unwrap();
        assert!(now == want, "{n}");
        let target = format!("wrong-{n}");
        let wrong = restored(&vfs, &target, &chain[..n], None, None, Some(&some_key(1)));
        assert!(matches!(wrong, Err(Error::Key(_))));
    }
    let plain = MemVfs::new();
    let engine = open(&plain, None);
    let err = engine.backup(Path::new("b"), None, Some(&other.source));
    assert!(err.unwrap_err().to_string().contains("enable()"));
}

/// A disk that stops when `path` is created, until the test has done
/// something: it waits for the barrier twice.
#[derive(Debug)]
struct Stops {
    vfs: MemVfs,
    path: PathBuf,
    barrier: std::sync::Barrier,
}

impl Vfs for Stops {
    fn open(&self, path: &Path, mode: OpenMode) -> std::io::Result<Box<dyn VfsFile>> {
        if path == self.path && mode == OpenMode::CreateNew {
            self.barrier.wait();
            self.barrier.wait();
        }
        self.vfs.open(path, mode)
    }

    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        self.vfs.exists(path)
    }

    fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        self.vfs.remove_file(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.vfs.rename(from, to)
    }

    fn create_dir_all(&self, path: &Path) -> std::io::Result<()> {
        self.vfs.create_dir_all(path)
    }

    fn list_dir(&self, path: &Path) -> std::io::Result<Vec<String>> {
        self.vfs.list_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
        self.vfs.sync_dir(path)
    }

    fn try_lock(&self, path: &Path, owner: &str) -> std::io::Result<Box<dyn VfsLock>> {
        self.vfs.try_lock(path, owner)
    }
}

/// `meanwhile` runs for turns 1 to 3, each after a commit, when a backup has
/// begun but not copied a page yet.
fn backup_while(
    vfs: &MemVfs,
    key: Option<&KeyOptions>,
    meanwhile: impl Fn(&Engine, u32),
) -> (Engine, History, Result<BackupReport>) {
    let stops = Arc::new(Stops {
        vfs: vfs.clone(),
        path: Path::new("backup").join(DATA_FILE),
        barrier: std::sync::Barrier::new(2),
    });
    let disk: Arc<dyn Vfs> = Arc::clone(&stops) as Arc<dyn Vfs>;
    let engine = Engine::open(disk, dir(), options(), true, "test", key).unwrap();
    let history = Mutex::new(History::new());
    let mut rng = Rng(12);
    for _ in 0..50 {
        churn(&engine, &mut rng, &history);
    }
    let result = std::thread::scope(|s| {
        let backup = s.spawn(|| engine.backup(Path::new("backup"), None, None));
        stops.barrier.wait();
        for turn in 1..=3 {
            churn(&engine, &mut rng, &history);
            meanwhile(&engine, turn);
        }
        stops.barrier.wait();
        backup.join().unwrap()
    });
    (engine, history.into_inner().unwrap(), result)
}

/// Enable encryption, or change the data key, and go on with that until only
/// the backup that is being made keeps it from ending.
fn change_key(engine: &Engine, key: &KeyOptions) {
    if engine.encryption().is_none() {
        engine.enable_encryption(key).unwrap();
    } else {
        engine.rotate_data_key().unwrap();
    }
    for _ in 0..1000 {
        let step = engine.reencrypt_step(64).unwrap();
        assert!(!step.finished);
        if step.waiting {
            return;
        }
    }
    panic!("it does not get further");
}

/// Nothing keeps the change of keys from ending any more.
fn finish_change(engine: &Engine) {
    assert!(engine.encryption().unwrap().rotating);
    let steps = (0..1000).find(|_| engine.reencrypt_step(64).unwrap().finished);
    assert!(steps.is_some() && !engine.encryption().unwrap().rotating);
}

#[test]
fn a_backup_has_the_keys_that_came_while_it_was_made() {
    let key = some_key(1);
    for start in both() {
        let vfs = MemVfs::new();
        let (engine, history, result) =
            backup_while(&vfs, start.as_ref(), |engine, _| change_key(engine, &key));
        let report = result.unwrap();
        assert!(report.encrypted);
        let chain = [("backup", &report)];
        let (_, now) = restored(&vfs, "restored", &chain, None, None, Some(&key)).unwrap();
        assert!(now == model(&history, report.last_ts));
        // The cluster itself needs only the last one from now on.
        finish_change(&engine);
    }
}

#[test]
fn a_change_of_keys_ends_after_a_backup_that_was_given_up() {
    let vfs = MemVfs::new();
    let key = some_key(1);
    let (engine, _, result) = backup_while(&vfs, Some(&key), |engine, turn| {
        change_key(engine, &key);
        vfs.set_faults(Faults {
            fail_writes: u32::from(turn == 3), // the next one is the backup's
            ..Faults::default()
        });
    });
    assert!(matches!(result, Err(Error::Io(_))));
    finish_change(&engine);
}

fn flip(vfs: &MemVfs, page: PageId, at: u64) {
    let file = vfs.open(&dir().join(DATA_FILE), OpenMode::Open).unwrap();
    let mut byte = [0];
    let at = page * PS as u64 + at;
    file.read_exact_at(&mut byte, at).unwrap();
    file.write_all_at(&[byte[0] ^ 0x20], at).unwrap();
}

#[test]
fn a_damaged_page_stops_a_backup() {
    for key in both() {
        let vfs = MemVfs::new();
        let engine = open(&vfs, key.as_ref());
        let history = Mutex::new(History::new());
        let mut rng = Rng(21);
        for _ in 0..200 {
            churn(&engine, &mut rng, &history);
        }
        engine.close().unwrap();
        flip(&vfs, 20, 1000);
        let engine = open(&vfs, key.as_ref());
        let err = engine.backup(Path::new("backup"), None, None).unwrap_err();
        assert!(
            matches!(&err, Error::Corruption(m) if m.contains("page 20") && m.contains("salvage"))
        );
        assert!(matches!(engine.trouble(), Some(Trouble::Damage(_))));
        assert!(vfs.exists(Path::new("backup/BACKUP.incomplete")).unwrap());
        // The log is free again.
        engine.checkpoint().unwrap();
        assert_eq!(engine.stats().wal_segments, 1);
    }
}

// --- compaction -----------------------------------------------------------------------------

/// A cluster that is mostly free pages, with the live ones all over the file.
fn sparse(vfs: &MemVfs, key: Option<&KeyOptions>, seed: u64) -> (Engine, Mutex<History>, Rng) {
    let engine = open(vfs, key);
    let history = Mutex::new(History::new());
    let mut rng = Rng(seed);
    for _ in 0..300 {
        churn(&engine, &mut rng, &history);
    }
    for (tree, key) in contents(&engine).into_keys() {
        if rng.below(10) < 8 {
            let ops = vec![Op::Delete { tree, key }];
            let ts = engine.commit(&ops, None).unwrap();
            lock(&history).insert(ts, ops);
        }
    }
    vacuum_all(&engine);
    (engine, history, rng)
}

#[test]
fn compaction_shortens_the_file_while_the_cluster_is_used() {
    let seeds = std::env::var("SENORITA_TEST_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(6);
    for seed in 0..seeds {
        let key = both().into_iter().nth(seed as usize % 2).unwrap();
        let vfs = MemVfs::new();
        let (engine, history, mut rng) = sparse(&vfs, key.as_ref(), seed);
        let before = engine.stats();
        assert!(before.free_pages > before.page_count / 2);
        let snapshot = engine.snapshot();
        let frozen = contents(&engine);
        engine.start_compaction();
        let mut steps = 0;
        loop {
            let step = engine.compact_step(16).unwrap();
            steps += 1;
            if rng.below(3) == 0 {
                churn(&engine, &mut rng, &history);
            }
            if rng.below(12) == 0 {
                engine.vacuum(100).unwrap();
            }
            if rng.below(12) == 0 {
                engine.check().unwrap();
                assert!(contents(&engine) == model(&lock(&history), engine.last_ts()));
                assert!(contents_at(&engine, Some(snapshot.ts)) == frozen);
            }
            if step.finished {
                assert!(step.moved > 0);
                break;
            }
        }
        assert!(steps > 5, "{steps}");
        let after = engine.stats();
        assert!(
            after.page_count < before.page_count * 2 / 3,
            "seed {seed}: {} of {} pages left",
            after.page_count,
            before.page_count
        );
        verify(&engine);
        assert!(!engine.is_compacting());
        assert!(contents_at(&engine, Some(snapshot.ts)) == frozen);
        engine.release(snapshot.id);
        // Allocating, freeing and another compaction go on as usual.
        for _ in 0..60 {
            churn(&engine, &mut rng, &history);
        }
        vacuum_all(&engine);
        verify(&engine);
        engine.start_compaction();
        while !engine.compact_step(64).unwrap().finished {}
        let space = engine.check_space().unwrap();
        assert_eq!((space.free, space.lost), (0, 0));
        let pages = engine.stats().page_count;
        assert_eq!(space.used, pages);
        engine.close().unwrap();
        let size = read_file(&vfs, &dir().join(DATA_FILE)).unwrap().len();
        assert_eq!(size as u64, pages * PS as u64);
        let engine = open(&vfs, key.as_ref());
        verify(&engine);
        assert!(contents(&engine) == model(&lock(&history), engine.last_ts()));
    }
}

/// Tells the other threads to stop, also when this one fails.
struct Stop<'a>(&'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Release);
    }
}

#[test]
fn a_cluster_is_checked_while_it_is_used() {
    for (seed, key) in (0..).zip(both()) {
        let vfs = MemVfs::new();
        let (engine, history, mut rng) = sparse(&vfs, key.as_ref(), seed);
        let done = AtomicBool::new(false);
        std::thread::scope(|threads| {
            threads.spawn(|| {
                while !done.load(Ordering::Acquire) {
                    for _ in 0..5 {
                        churn(&engine, &mut rng, &history);
                    }
                    match rng.below(40) {
                        0 => engine.start_compaction(),
                        1..5 => drop(engine.vacuum(50).unwrap()),
                        5 => engine.checkpoint().unwrap(),
                        6..20 => drop(engine.compact_step(16).unwrap()),
                        _ => {}
                    }
                }
            });
            let _stop = Stop(&done);
            let start = engine.visible_ts();
            while engine.visible_ts() == start {
                std::thread::yield_now();
            }
            // Four checks. On a busy computer, all of them can be over before the writer
            // gets a processor again: then it takes more to see that they let it in.
            let (mut checks, mut most) = (0, 0);
            while checks < 4 || most <= 5 && checks < 200 {
                checks += 1;
                let before = engine.visible_ts();
                let trees = engine.check().unwrap();
                let after = engine.visible_ts();
                most = most.max(after - before);
                while lock(&history)
                    .last_key_value()
                    .is_none_or(|(&ts, _)| ts < after)
                {
                    std::thread::yield_now();
                }
                // It counted the keys of one moment.
                let trees: Vec<_> = trees.into_iter().filter(|&(_, keys)| keys > 0).collect();
                let history = lock(&history);
                let mut then = model(&history, before);
                let same = (before..=after).any(|ts| {
                    if ts > before {
                        history
                            .get(&ts)
                            .into_iter()
                            .for_each(|ops| apply(&mut then, ops));
                    }
                    let mut counts = BTreeMap::new();
                    for (tree, _) in then.keys() {
                        *counts.entry(*tree).or_insert(0) += 1;
                    }
                    counts.into_iter().eq(trees.iter().copied())
                });
                assert!(same, "{trees:?}");
                drop(history);
                assert_eq!(engine.check_space().unwrap().lost, 0);
                for tree in TREES {
                    engine.check_one(tree, None).unwrap();
                }
            }
            assert!(most > 5, "commits go on during a check: {most}");
        });
        while !engine.compact_step(64).unwrap().finished {}
        verify(&engine);
        assert_eq!(engine.stats().snapshots, 0, "it released its own");
    }
}

#[test]
fn a_crash_during_a_compaction_loses_nothing() {
    let long = std::env::var_os("SENORITA_TEST_SEEDS").is_some();
    for key in both() {
        let clean = MemVfs::new();
        let (engine, history, _) = sparse(&clean, key.as_ref(), 4);
        engine.close().unwrap();
        let files = all_files(&clean);
        let (mut finished, mut resumed) = (0, 0);
        for stop in (0..700).step_by(if long { 1 } else { 13 }) {
            let vfs = with_files(&files);
            let engine = open(&vfs, key.as_ref());
            let mut history = lock(&history).clone();
            let mut rng = Rng(u64::from(stop));
            vfs.set_faults(Faults {
                stop_after: Some(stop),
                ..Faults::default()
            });
            engine.start_compaction();
            let mut unsure = None;
            let done = loop {
                match engine.compact_step(8) {
                    Ok(step) if step.finished => break true,
                    Ok(_) => {}
                    Err(_) => break false,
                }
                if rng.below(4) == 0 {
                    let ops = random_ops(&mut rng);
                    if let Ok(ts) = engine.commit(&ops, None) {
                        history.insert(ts, ops);
                    } else {
                        unsure = Some(ops);
                        break false;
                    }
                }
            };
            finished += u32::from(done);
            drop(engine);
            vfs.set_faults(Faults::default());
            vfs.crash(Crash::Random(u64::from(stop)));

            let engine = open(&vfs, key.as_ref());
            engine
                .check()
                .unwrap_or_else(|e| panic!("after {stop}: {e}"));
            let last = engine.last_ts();
            let acknowledged = *history.last_key_value().unwrap().0;
            assert!(last >= acknowledged, "after {stop}: commits are missing");
            if last > acknowledged {
                // Durable after all, though nobody was told.
                history.insert(last, unsure.expect("only a failed commit"));
            }
            assert!(contents(&engine) == model(&history, last), "after {stop}");
            if engine.is_compacting() {
                resumed += 1;
                while !engine.compact_step(64).unwrap().finished {}
            }
            verify(&engine);
            assert!(contents(&engine) == model(&history, last), "after {stop}");
        }
        assert!(finished > 0 && resumed > 0, "{finished} and {resumed}");
    }
}

fn all_files(vfs: &MemVfs) -> Vec<(PathBuf, Vec<u8>)> {
    let mut out = Vec::new();
    for dir in [dir().to_path_buf(), dir().join(WAL_DIR)] {
        for name in vfs.list_dir(&dir).unwrap() {
            let path = dir.join(name);
            if let Ok(bytes) = read_file(vfs, &path) {
                out.push((path, bytes));
            }
        }
    }
    out
}

fn with_files(files: &[(PathBuf, Vec<u8>)]) -> MemVfs {
    let vfs = MemVfs::new();
    vfs.create_dir_all(&dir().join(WAL_DIR)).unwrap();
    for (path, bytes) in files {
        let file = vfs.open(path, OpenMode::CreateNew).unwrap();
        file.write_all_at(bytes, 0).unwrap();
        file.sync_all().unwrap();
    }
    vfs.sync_dir(dir()).unwrap();
    vfs
}

#[test]
fn a_backup_during_a_compaction_is_complete() {
    let vfs = MemVfs::new();
    let (engine, history, mut rng) = sparse(&vfs, None, 9);
    engine.start_compaction();
    for _ in 0..12 {
        engine.compact_step(8).unwrap();
    }
    let done = AtomicBool::new(false);
    let report = std::thread::scope(|s| {
        s.spawn(|| {
            while !engine.compact_step(8).unwrap().finished {}
            while !done.load(Ordering::Relaxed) {
                churn(&engine, &mut rng, &history);
                engine.checkpoint().unwrap(); // would shorten the file
            }
        });
        let report = engine.backup(Path::new("backup"), None, None).unwrap();
        done.store(true, Ordering::Relaxed);
        report
    });
    let (_, now) = restored(&vfs, "r", &[("backup", &report)], None, None, None).unwrap();
    assert!(now == model(&lock(&history), report.last_ts));
}

// --- scrubbing ------------------------------------------------------------------------------

fn scrub_all(engine: &Engine) -> Scrubbed {
    let mut all = Scrubbed::default();
    let mut next = Some(0);
    while let Some(at) = next {
        let step = engine.scrub(at, 7).unwrap();
        all.checked += step.checked;
        all.healed.extend(step.healed);
        all.damaged.extend(step.damaged);
        next = step.next;
    }
    all
}

#[test]
fn scrubbing_heals_pages_that_are_cached_and_reports_the_others() {
    for key in both() {
        let vfs = MemVfs::new();
        let engine = open(&vfs, key.as_ref());
        let op = |n: usize| Op::Put {
            tree: 1,
            key: format!("k{n}").into_bytes(),
            value: vec![7; 900],
        };
        engine
            .commit(&(0..100).map(op).collect::<Vec<_>>(), None)
            .unwrap();
        engine.checkpoint().unwrap();
        let pages = engine.stats().page_count;
        assert!(pages < 60, "they all fit in the cache");
        let all = scrub_all(&engine);
        assert_eq!(
            (all.checked, all.healed.len(), all.damaged.len()),
            (pages, 0, 0)
        );
        for id in 0..pages {
            flip(&vfs, id, 100 + id * 7);
            let all = scrub_all(&engine);
            assert_eq!((all.healed, all.damaged), (vec![id], vec![]), "page {id}");
        }
        // Between two steps, too: none reads what only the next one looks at.
        for id in 4..12 {
            let step = engine.scrub(id - 1, 1).unwrap();
            assert_eq!(step.healed.len(), usize::from(id > 4));
            assert_eq!((step.checked, step.next), (1, Some(id)));
            flip(&vfs, id, 100);
        }
        let end = engine.scrub(pages, 1).unwrap(); // the file may have become shorter
        assert_eq!((end.checked, end.next), (0, None));
        assert_eq!(scrub_all(&engine).healed, [11]);
        assert_eq!(engine.trouble(), None);
        engine.close().unwrap();

        // Nothing is cached after opening it again, except what that reads.
        let engine = open(&vfs, key.as_ref());
        let victim = pages - 1;
        flip(&vfs, victim, 2000);
        let all = scrub_all(&engine);
        if all.healed.is_empty() {
            assert_eq!(all.damaged, [victim]);
            assert!(matches!(engine.trouble(), Some(Trouble::Damage(_))));
            engine.forget_damage();
            assert_eq!(engine.trouble(), None);
        }
    }
}

// --- a disk that misbehaves -----------------------------------------------------------------

#[test]
fn a_sector_that_the_disk_cannot_read_is_damage() {
    let data = dir().join(DATA_FILE);
    let bad = |result: Result<()>, what: &str| match result {
        Err(Error::Corruption(why)) if why.contains(what) => {}
        other => panic!("{other:?} instead of {what:?}"),
    };
    for key in both() {
        let vfs = MemVfs::new();
        let engine = open(&vfs, key.as_ref());
        let op = |n: usize| Op::Put {
            tree: 1,
            key: format!("k{n}").into_bytes(),
            value: vec![7; 900],
        };
        let ops: Vec<_> = (0..100).map(op).collect();
        engine.commit(&ops, None).unwrap();
        engine.checkpoint().unwrap();
        let pages = engine.stats().page_count;
        // A page that is written again gets another sector of the disk.
        for id in 0..pages {
            vfs.break_sector(&data, id * PS as u64);
            let all = scrub_all(&engine);
            assert_eq!((all.healed, all.damaged), (vec![id], vec![]), "page {id}");
        }
        assert_eq!(engine.trouble(), None);
        engine.close().unwrap();

        // There is no other copy of one that is not in the cache.
        let engine = open(&vfs, key.as_ref());
        let victim = pages - 1;
        vfs.break_sector(&data, victim * PS as u64);
        assert_eq!(scrub_all(&engine).damaged, [victim]);
        assert!(matches!(engine.trouble(), Some(Trouble::Damage(_))));
        let what = format!("the disk cannot read page {victim} any more");
        bad(engine.check().map(|_| ()), &what);
        bad(engine.backup(Path::new("b"), None, None).map(|_| ()), &what);
        drop(engine);

        // Nor of the log since the last checkpoint.
        let vfs = MemVfs::new();
        let engine = open(&vfs, key.as_ref());
        engine.commit(&ops, None).unwrap();
        drop(engine);
        let log = dir().join(WAL_DIR);
        let segment = log.join(&vfs.list_dir(&log).unwrap()[0]);
        vfs.break_sector(&segment, 3 * 4096);
        bad(
            open_dir(&vfs, dir(), key.as_ref()).map(|_| ()),
            "the disk cannot read a part of the log",
        );
    }
}

#[test]
fn no_checkpoint_follows_a_failed_sync_of_the_data_file() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, None);
    let history = Mutex::new(History::new());
    let mut rng = Rng(31);
    for _ in 0..20 {
        churn(&engine, &mut rng, &history);
    }
    vfs.set_faults(Faults {
        fail_syncs: 1, // the log is synced already, so this is the data file's
        ..Faults::default()
    });
    assert!(engine.checkpoint().is_err());
    assert!(matches!(engine.trouble(), Some(Trouble::FailedSync(_))));
    // The operating system may have dropped those pages. If a checkpoint went
    // through now, the log that can repair them would be gone.
    assert!(engine.checkpoint().is_err());
    let segments = engine.stats().wal_segments;
    churn(&engine, &mut rng, &history);
    assert!(engine.stats().wal_segments >= segments);
    // Closing cannot checkpoint either. That is no reason to fail: every
    // commit is in the log.
    assert!(engine.close().unwrap().is_some());
    vfs.crash(Crash::LoseUnsynced);
    let engine = open(&vfs, None);
    verify(&engine);
    assert!(contents(&engine) == model(&lock(&history), engine.last_ts()));
    assert_eq!(engine.trouble(), None);
}

/// A cluster with more changed pages since its last checkpoint than fit in
/// the cache.
fn with_unsynced_pages(
    vfs: &MemVfs,
    key: Option<&KeyOptions>,
    seed: u64,
) -> (Engine, Mutex<History>, Rng) {
    let options = EngineOptions {
        checkpoint_wal_size: 1 << 40, // when the test says
        ..options()
    };
    let engine = Engine::open(Arc::new(vfs.clone()), dir(), options, true, "test", key).unwrap();
    let history = Mutex::new(History::new());
    let mut rng = Rng(seed);
    for round in 0..300 {
        if round == 200 {
            engine.checkpoint().unwrap();
        }
        churn(&engine, &mut rng, &history);
    }
    (engine, history, rng)
}

#[test]
fn what_the_disk_lost_is_an_error_and_never_an_old_answer() {
    let lost = |e: Error| match e {
        Error::Io(e) if e.to_string().contains("the disk does not have it") => 1,
        e => panic!("{e}"),
    };
    for (seed, key) in (0..3).flat_map(|seed| both().map(|key| (seed, key))) {
        let vfs = MemVfs::new();
        let (engine, history, mut rng) = with_unsynced_pages(&vfs, key.as_ref(), seed);
        if seed > 0 {
            vfs.set_faults(Faults {
                fail_syncs: 1,
                ..Faults::default()
            });
            engine.checkpoint().unwrap_err();
        }
        vfs.lose_unsynced(&dir().join(DATA_FILE));

        let (mut right, mut wrong) = (0, 0);
        let mut now = model(&lock(&history), engine.visible_ts());
        for round in 0..300 {
            let tree = 1 + rng.below(4);
            let name = format!("key-{:04}", rng.below(120)).into_bytes();
            match engine.get(tree, &name, None) {
                Ok(found) => {
                    assert!(found.as_ref() == now.get(&(tree, name)));
                    right += 1;
                }
                Err(e) => wrong += lost(e),
            }
            if round < 200 {
                continue; // until surely one was noticed
            }
            let ops = random_ops(&mut rng);
            match engine.commit(&ops, None) {
                Ok(ts) => {
                    apply(&mut now, &ops);
                    lock(&history).insert(ts, ops);
                }
                Err(e) => wrong += lost(e),
            }
            if let Err(e) = engine.vacuum(20) {
                wrong += lost(e);
            }
        }
        assert!(right > 20 && wrong > 20, "{right} {wrong}");
        assert!(matches!(engine.trouble(), Some(Trouble::FailedSync(_))));
        engine.checkpoint().unwrap_err();

        // The log has it all.
        assert!(engine.close().unwrap().is_some());
        vfs.crash(Crash::Random(seed));
        let engine = open(&vfs, key.as_ref());
        verify(&engine);
        assert!(contents(&engine) == model(&lock(&history), engine.last_ts()));
        assert_eq!(engine.trouble(), None);
    }
}

#[test]
fn a_lost_write_is_no_damage_for_who_reads_the_disk_itself() {
    for key in both() {
        let vfs = MemVfs::new();
        let (engine, history, _) = with_unsynced_pages(&vfs, key.as_ref(), 7);
        vfs.set_faults(Faults {
            fail_syncs: 1,
            ..Faults::default()
        });
        engine.checkpoint().unwrap_err();
        vfs.lose_unsynced(&dir().join(DATA_FILE));

        // Old versions do for a backup: its log has what came later.
        let backup = engine.backup(Path::new("backup"), None, None).unwrap();
        let chain = [("backup", &backup)];
        let (_, now) = restored(&vfs, "restored", &chain, None, None, key.as_ref()).unwrap();
        assert!(now == model(&lock(&history), backup.last_ts));

        // Half a page does not.
        let pager = engine.store.pager();
        let end = pager.saved().unwrap().0.page_count;
        let half = (FIRST_DATA_PAGE..end)
            .find(|&id| matches!(pager.read(id), Err(Error::Io(_))))
            .unwrap();
        flip(&vfs, half, 900);
        for err in [
            engine.backup(Path::new("another"), None, None).unwrap_err(),
            engine.scrub(0, u64::MAX).unwrap_err(),
        ] {
            assert!(matches!(err, Error::Io(_)), "{err}");
            let why = format!("page {half} was written, but the disk does not have it");
            assert!(err.to_string().contains(&why), "{err}");
        }
        assert!(matches!(engine.trouble(), Some(Trouble::FailedSync(_))));
        assert_eq!(*lock(&engine.damage), None);

        assert!(engine.close().unwrap().is_some());
        let engine = open(&vfs, key.as_ref());
        verify(&engine);
        assert!(contents(&engine) == model(&lock(&history), engine.last_ts()));
    }
}

#[test]
fn a_failed_checkpoint_does_not_fail_the_commit_and_reading_goes_on() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, None);
    let history = Mutex::new(History::new());
    let mut rng = Rng(32);
    for _ in 0..150 {
        churn(&engine, &mut rng, &history);
    }
    let used: u64 = all_files(&vfs).iter().map(|(_, b)| b.len() as u64).sum();
    // Room for a few segments of the log, but none for new pages.
    vfs.set_faults(Faults {
        space_limit: Some(used + 400 * 1024),
        ..Faults::default()
    });
    let mut full = false;
    for _ in 0..400 {
        let ops = random_ops(&mut rng);
        match engine.commit(&ops, None) {
            Ok(ts) => drop(lock(&history).insert(ts, ops)),
            Err(Error::Io(e)) => {
                assert_eq!(e.kind(), std::io::ErrorKind::StorageFull);
                full = true;
                break;
            }
            Err(e) => panic!("{e}"),
        }
    }
    assert!(full, "the disk never got full");
    // Reading needs room in the cache, and changed pages cannot be written.
    assert!(contents(&engine) == model(&lock(&history), engine.last_ts()));
    vfs.set_faults(Faults::default());
    churn(&engine, &mut rng, &history);
    engine.checkpoint().unwrap();
    assert!(engine.checkpoints().failure.is_none());
    verify(&engine);
    assert!(contents(&engine) == model(&lock(&history), engine.last_ts()));
}

#[test]
fn checkpoints_go_by_time_too() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, None);
    let long = Duration::from_secs(3600);
    assert!(!engine.checkpoint_if_older_than(Duration::ZERO).unwrap());
    let history = Mutex::new(History::new());
    churn(&engine, &mut Rng(1), &history);
    assert!(!engine.checkpoint_if_older_than(long).unwrap());
    assert!(engine.checkpoint_if_older_than(Duration::ZERO).unwrap());
    assert!(!engine.checkpoint_if_older_than(Duration::ZERO).unwrap());
    assert_eq!(engine.checkpoints().done, 1);
}

#[test]
fn the_time_of_a_commit_never_goes_back() {
    fn backwards() -> u64 {
        static NOW: AtomicU64 = AtomicU64::new(1_000_000);
        NOW.fetch_sub(10, Ordering::Relaxed)
    }
    let vfs = MemVfs::new();
    let options = EngineOptions {
        clock: backwards,
        ..options()
    };
    let engine = Engine::open(Arc::new(vfs), dir(), options, true, "test", None).unwrap();
    let history = Mutex::new(History::new());
    for n in 0..5 {
        churn(&engine, &mut Rng(n), &history);
        assert_eq!(engine.stats().last_commit_time, 1_000_000);
    }
}

#[test]
fn creating_a_cluster_can_be_tried_again_after_any_crash() {
    for key in both() {
        let (mut created, mut left_over) = (0, 0);
        for stop in 0..80 {
            let vfs = MemVfs::new();
            vfs.create_dir_all(dir()).unwrap();
            vfs.sync_dir(dir()).unwrap();
            vfs.set_faults(Faults {
                stop_after: Some(stop),
                ..Faults::default()
            });
            created += u32::from(open_dir(&vfs, dir(), key.as_ref()).is_ok());
            vfs.set_faults(Faults::default());
            vfs.crash(Crash::Random(u64::from(stop)));
            left_over += u32::from(vfs.exists(&dir().join(NEW_DATA_FILE)).unwrap());
            let engine = open(&vfs, key.as_ref());
            let history = Mutex::new(History::new());
            let ts = churn(&engine, &mut Rng(1), &history);
            drop(engine);
            assert!(!vfs.exists(&dir().join(NEW_DATA_FILE)).unwrap());
            let engine = open(&vfs, key.as_ref());
            assert!(contents(&engine) == model(&lock(&history), ts));
        }
        assert!(created > 0 && left_over > 0, "{created} and {left_over}");
    }
}

#[test]
fn a_log_without_its_data_file_is_left_alone() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, None);
    churn(&engine, &mut Rng(1), &Mutex::new(History::new()));
    drop(engine);
    vfs.remove_file(&dir().join(DATA_FILE)).unwrap();
    let err = open_dir(&vfs, dir(), None).unwrap_err();
    assert!(err.to_string().contains("is not empty"), "{err}");
}

#[test]
fn a_damaged_dropped_tree_does_not_stop_vacuum() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, None);
    let put = |tree, n: usize| Op::Put {
        tree,
        key: format!("k{n:04}").into_bytes(),
        value: vec![n as u8; 600],
    };
    for tree in [1, 2] {
        let ops: Vec<_> = (0..150).map(|n| put(tree, n)).collect();
        for some in ops.chunks(30) {
            engine.commit(some, None).unwrap();
        }
    }
    let kept = contents(&engine);
    let kept: Contents = kept.into_iter().filter(|((t, _), _)| *t == 2).collect();
    engine.commit(&[Op::DropTree { tree: 1 }], None).unwrap();
    engine.close().unwrap();
    // A leaf of tree 1, somewhere in the middle.
    let victim = {
        let engine = open(&vfs, None);
        let pager = engine.store.pager();
        let mut page = (FIRST_DATA_PAGE..pager.page_count()).filter(|&id| {
            let page = pager.read(id).unwrap();
            page.page_type() == crate::pager::PageType::BTreeLeaf && page.owner() == owner_of(1)
        });
        page.nth(6).unwrap()
    };
    flip(&vfs, victim, 500);
    let engine = open(&vfs, None);
    let mut abandoned = 0;
    for _ in 0..2 {
        loop {
            let report = engine.vacuum(1000).unwrap();
            abandoned += report.abandoned;
            if report.finished {
                break;
            }
        }
    }
    assert_eq!(abandoned, 1);
    // Its pages are found again.
    assert!(engine.is_compacting());
    while !engine.compact_step(32).unwrap().finished {}
    verify(&engine);
    assert!(contents(&engine) == kept);
}

/// A key that lies where no search looks cannot be deleted: a dropped tree would
/// never become empty, and vacuum would find the same keys for ever.
#[test]
fn a_tree_whose_keys_a_search_does_not_find_does_not_stop_vacuum() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, None);
    for tree in [1, 2] {
        for round in 0..2 {
            let ops: Vec<_> = (0..150)
                .map(|n| Op::Put {
                    tree,
                    key: format!("k{n:04}").into_bytes(),
                    value: vec![round; 600],
                })
                .collect();
            for some in ops.chunks(30) {
                engine.commit(some, None).unwrap();
            }
        }
    }
    // In both trees, two separators become the same: a search passes over the
    // leaf between them.
    let pager = engine.store.pager();
    for tree in [1, 2] {
        let root = (FIRST_DATA_PAGE..pager.page_count()).find(|&id| {
            let page = pager.read(id).unwrap();
            page.page_type() == crate::pager::PageType::BTreeInternal
                && page.owner() == owner_of(tree)
        });
        let mut page = pager.write(root.unwrap()).unwrap();
        let (before, after) = {
            let cells = crate::btree::raw::Cells::new(page.body(), 0).unwrap();
            let keys: Vec<Vec<u8>> = (3..cells.len())
                .map(|i| cells.internal(i).unwrap().0.to_vec())
                .collect();
            let same = keys.windows(2).find(|two| two[0].len() == two[1].len());
            let two = same.expect("some neighbours have the same length");
            (two[0].clone(), two[1].clone())
        };
        let body = page.body_mut();
        let at = body.windows(after.len()).position(|bytes| bytes == after);
        body[at.unwrap()..][..after.len()].copy_from_slice(&before);
    }
    engine.commit(&[Op::DropTree { tree: 1 }], None).unwrap();
    let (mut calls, mut abandoned) = (0, 0);
    loop {
        let report = engine.vacuum(50).unwrap();
        abandoned += report.abandoned;
        calls += 1;
        assert!(calls < 200, "it goes on for ever");
        if report.finished {
            break;
        }
    }
    assert_eq!(abandoned, 1, "the dropped one");
}

// --- everything at once ---------------------------------------------------------------------

/// A disk that takes its time for a write or a sync now and then, so that
/// what runs at the same time meets in many orders.
#[derive(Debug)]
struct Slow(MemVfs);

#[derive(Debug)]
struct SlowFile(Box<dyn VfsFile>);

/// Wait a little, one time in four.
fn dawdle() {
    static TURNS: AtomicU64 = AtomicU64::new(0);
    let mut rng = Rng(TURNS.fetch_add(1, Ordering::Relaxed));
    if rng.below(4) == 0 {
        let time = Duration::from_micros(rng.below(400));
        let start = Instant::now();
        while start.elapsed() < time {
            std::thread::yield_now(); // a sleep takes a millisecond at least
        }
    }
}

impl Vfs for Slow {
    fn open(&self, path: &Path, mode: OpenMode) -> std::io::Result<Box<dyn VfsFile>> {
        Ok(Box::new(SlowFile(self.0.open(path, mode)?)))
    }

    fn exists(&self, path: &Path) -> std::io::Result<bool> {
        self.0.exists(path)
    }

    fn remove_file(&self, path: &Path) -> std::io::Result<()> {
        self.0.remove_file(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> std::io::Result<()> {
        self.0.rename(from, to)
    }

    fn create_dir_all(&self, path: &Path) -> std::io::Result<()> {
        self.0.create_dir_all(path)
    }

    fn list_dir(&self, path: &Path) -> std::io::Result<Vec<String>> {
        self.0.list_dir(path)
    }

    fn sync_dir(&self, path: &Path) -> std::io::Result<()> {
        self.0.sync_dir(path)
    }

    fn try_lock(&self, path: &Path, owner: &str) -> std::io::Result<Box<dyn VfsLock>> {
        self.0.try_lock(path, owner)
    }
}

impl VfsFile for SlowFile {
    fn read_at(&self, buf: &mut [u8], offset: u64) -> std::io::Result<usize> {
        self.0.read_at(buf, offset)
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> std::io::Result<()> {
        dawdle();
        self.0.write_all_at(buf, offset)
    }

    fn size(&self) -> std::io::Result<u64> {
        self.0.size()
    }

    fn set_len(&self, len: u64) -> std::io::Result<()> {
        self.0.set_len(len)
    }

    fn sync_data(&self) -> std::io::Result<()> {
        dawdle();
        self.0.sync_data()
    }

    fn sync_all(&self) -> std::io::Result<()> {
        dawdle();
        self.0.sync_all()
    }
}

/// Records that were not there before, so that the file grows, and now and
/// then the end of most of them, so that a compaction has something to do.
fn grow(engine: &Engine, n: u64, history: &Mutex<History>) {
    let key = |n: u64| format!("new-{n:06}").into_bytes();
    let ops: Vec<Op> = if n % 100 == 99 {
        (n - 99..n)
            .filter(|n| n % 8 > 0)
            .map(|n| Op::Delete {
                tree: 4,
                key: key(n),
            })
            .collect()
    } else {
        vec![Op::Put {
            tree: 4,
            key: key(n),
            value: vec![b'n'; 1500],
        }]
    };
    let ts = engine.commit(&ops, None).unwrap();
    lock(history).insert(ts, ops);
}

/// Everything that may run at the same time does: two writers, a reader,
/// checkpoints, compactions, vacuum, the scrubber, backups and changes of the
/// key. Nobody may see a page that is not there or not right, and no commit
/// may be lost: not while it runs, not in a backup, and not after a crash.
///
/// In half of the rounds the cache is much smaller than the data, and pages
/// are written all the time. The other half is calm: everything is cached, and
/// only the backups checkpoint, so what a checkpoint leaves out stays out.
#[test]
fn everything_at_once_loses_nothing() {
    let seeds = std::env::var("SENORITA_TEST_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4);
    for seed in 0..seeds {
        let key = both().into_iter().nth(seed as usize % 2).unwrap();
        let vfs = MemVfs::new();
        let slow = Arc::new(Slow(vfs.clone()));
        let calm = seed % 4 >= 2;
        let mut options = options();
        if calm {
            options.store.pager.cache_pages = 2048;
            options.checkpoint_wal_size = 1 << 30;
        }
        let engine = Engine::open(slow, dir(), options, true, "test", key.as_ref()).unwrap();
        let history = Mutex::new(History::new());
        let mut rng = Rng(seed);
        for _ in 0..100 {
            churn(&engine, &mut rng, &history);
        }
        let writing = AtomicU64::new(2);
        let mut backups: Vec<(String, BackupReport)> = Vec::new();
        std::thread::scope(|s| {
            let (engine, history, writing) = (&engine, &history, &writing);
            let until_written = move |what: &dyn Fn()| {
                while writing.load(Ordering::Acquire) > 0 {
                    what();
                }
            };
            for n in 1..3 {
                s.spawn(move || {
                    let mut rng = Rng(seed * 1000 + n);
                    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                        for i in 0..400 {
                            if n == 1 {
                                churn(engine, &mut rng, history);
                            } else {
                                grow(engine, i, history);
                            }
                        }
                    }));
                    writing.fetch_sub(1, Ordering::Release); // or the others go on for ever
                    result.unwrap();
                });
            }
            if !calm {
                s.spawn(move || until_written(&|| engine.checkpoint().unwrap()));
                s.spawn(move || {
                    until_written(&|| {
                        engine.start_compaction();
                        while !engine.compact_step(16).unwrap().finished {}
                        engine.vacuum(500).unwrap();
                    });
                });
            }
            s.spawn(move || {
                let at = std::cell::Cell::new(0);
                until_written(&|| {
                    let step = engine.scrub(at.get(), 3).unwrap();
                    assert_eq!((step.healed, step.damaged), (vec![], vec![]));
                    at.set(step.next.unwrap_or(0));
                });
            });
            s.spawn(move || {
                until_written(&|| {
                    engine.check().unwrap();
                    assert_eq!(engine.check_space().unwrap().lost, 0);
                });
            });
            s.spawn(move || {
                until_written(&|| {
                    let snapshot = engine.snapshot();
                    let before = contents_at(engine, Some(snapshot.ts));
                    std::thread::yield_now();
                    assert!(contents_at(engine, Some(snapshot.ts)) == before);
                    engine.release(snapshot.id);
                });
            });
            if key.is_some() {
                s.spawn(move || {
                    until_written(&|| {
                        engine.rotate_data_key().unwrap();
                        while !engine.reencrypt_step(8).unwrap().finished {}
                    });
                });
            }
            while writing.load(Ordering::Acquire) > 0 {
                let since = backups.last().map(|(_, report)| report.from);
                let name = format!("backup-{}", backups.len());
                let report = engine.backup(Path::new(&name), since, None).unwrap();
                backups.push((name, report));
            }
        });
        assert_eq!(engine.trouble(), None);
        while !engine.compact_step(64).unwrap().finished {}
        verify(&engine);
        let history = history.into_inner().unwrap();
        let last = engine.last_ts();
        assert_eq!(history.keys().next_back(), Some(&last));
        assert!(contents(&engine) == model(&history, last), "seed {seed}");
        let chain: Vec<_> = backups.iter().map(|(n, r)| (n.as_str(), r)).collect();
        for n in 1..=chain.len() {
            let (name, report) = chain[n - 1];
            let target = format!("restored-{name}");
            let (_, now) = restored(&vfs, &target, &chain[..n], None, None, key.as_ref()).unwrap();
            assert!(
                now == model(&history, report.last_ts),
                "seed {seed}: {name}"
            );
        }
        drop(engine);
        vfs.crash(match seed % 4 {
            0 | 1 => Crash::KeepUnsynced,
            2 => Crash::LoseUnsynced,
            _ => Crash::Random(seed),
        });
        let engine = open(&vfs, key.as_ref());
        assert_eq!(engine.last_ts(), last, "seed {seed}");
        assert!(contents(&engine) == model(&history, last), "seed {seed}");
        verify(&engine);
    }
}

// --- found in the review (M7 design, step 8) ------------------------------------------------

#[test]
fn a_cluster_opens_on_a_full_disk() {
    for key in both() {
        let vfs = MemVfs::new();
        let engine = open(&vfs, key.as_ref());
        let history = Mutex::new(History::new());
        let mut rng = Rng(33);
        for _ in 0..60 {
            churn(&engine, &mut rng, &history);
        }
        engine.checkpoint_latched().unwrap(); // a fresh segment: it has room
        let put = |engine: &Engine, name: &[u8], length: usize| {
            let ops = vec![Op::Put {
                tree: 1,
                key: name.to_vec(),
                value: vec![7; length],
            }];
            let ts = engine.commit(&ops, None).unwrap();
            lock(&history).insert(ts, ops);
        };
        put(&engine, b"needs new pages", 20_000);
        drop(engine); // the program was killed
        let used: u64 = all_files(&vfs).iter().map(|(_, b)| b.len() as u64).sum();
        vfs.set_faults(Faults {
            space_limit: Some(used),
            ..Faults::default()
        });

        let engine = open(&vfs, key.as_ref());
        let why = engine.checkpoints().failure.expect("there is no room");
        assert!(why.contains("disk full"), "{why}");
        assert_eq!(engine.trouble(), None);
        assert!(contents(&engine) == model(&lock(&history), engine.last_ts()));
        // The log has room for small commits, and somebody makes space.
        put(&engine, b"small", 10);
        vfs.set_faults(Faults::default());
        engine.checkpoint().unwrap();
        assert_eq!(engine.checkpoints().failure, None);
        verify(&engine);
        drop(engine);
        vfs.crash(Crash::LoseUnsynced);
        let engine = open(&vfs, key.as_ref());
        assert_eq!(engine.checkpoints().failure, None);
        assert!(contents(&engine) == model(&lock(&history), engine.last_ts()));
    }
}

#[test]
fn log_that_cannot_be_deleted_is_reported_until_it_is_gone() {
    let vfs = MemVfs::new();
    let history = Mutex::new(History::new());
    let mut rng = Rng(34);
    let refuse = |fail_removes| {
        vfs.set_faults(Faults {
            fail_removes,
            ..Faults::default()
        });
    };
    let failure = |engine: &Engine| engine.checkpoints().failure.unwrap_or_default();
    let mut write = |engine: &Engine| {
        while engine.stats().wal_segments < 3 {
            churn(engine, &mut rng, &history);
        }
    };

    let engine = open(&vfs, None);
    write(&engine);
    refuse(1);
    engine.checkpoint().unwrap(); // another program reads the log
    assert_eq!(engine.checkpoints().done, 1);
    assert!(failure(&engine).contains("could not be deleted"));
    engine.checkpoint().unwrap();
    assert_eq!(engine.checkpoints().failure, None);
    assert_eq!(engine.stats().wal_segments, 1);

    // It does not keep the cluster closed either.
    write(&engine);
    drop(engine);
    refuse(9);
    let engine = open(&vfs, None);
    assert!(failure(&engine).contains("could not be deleted"));
    refuse(0);
    engine.checkpoint().unwrap();
    assert_eq!(engine.checkpoints().failure, None);
    assert!(contents(&engine) == model(&lock(&history), engine.last_ts()));
}

/// A cluster with an archive, both with everything up to now, and a backup in
/// which nothing was committed after its checkpoint: it has no log.
fn archived(vfs: &MemVfs, rng: &mut Rng, history: &Mutex<History>) -> (Engine, PathBuf) {
    let engine = open_to_archive(vfs, None);
    engine.start_archive(Path::new("archive")).unwrap();
    let archive = Path::new("archive").join(hex(&engine.history()));
    for _ in 0..120 {
        churn(&engine, rng, history);
    }
    engine.archive_step().unwrap();
    assert!(vfs.list_dir(&archive).unwrap().len() > 2);
    (engine, archive)
}

fn log_in_backup(vfs: &MemVfs) -> usize {
    let dir = Path::new("backup").join(WAL_DIR);
    if !vfs.exists(&dir).unwrap() {
        return 0;
    }
    let files = vfs.list_dir(&dir).unwrap().len();
    assert!(files > 0, "an empty folder gets lost in a copy");
    files
}

#[test]
fn a_backup_ahead_of_the_archive_is_restored_alone() {
    let vfs = MemVfs::new();
    let history = Mutex::new(History::new());
    let mut rng = Rng(35);
    let (engine, archive) = archived(&vfs, &mut rng, &history);
    for _ in 0..5 {
        churn(&engine, &mut rng, &history); // the archive does not get these
    }
    let backup = engine.backup(Path::new("backup"), None, None).unwrap();
    assert_eq!(log_in_backup(&vfs), 0);
    let last = engine.last_ts();
    drop(engine);
    let chain = [("backup", &backup)];
    let (facts, now) = restored(&vfs, "copy", &chain, Some(&archive), None, None).unwrap();
    assert_eq!(facts.last_ts, last);
    assert!(now == model(&lock(&history), last));

    // Its log goes on from there, also over a crash.
    let copy = Path::new("copy");
    let engine = open_dir(&vfs, copy, None).unwrap();
    assert!(engine.stats().wal_lsn >= backup.to);
    for _ in 0..20 {
        churn(&engine, &mut rng, &history);
    }
    let last = engine.last_ts();
    drop(engine);
    vfs.crash(Crash::LoseUnsynced);
    let engine = open_dir(&vfs, copy, None).unwrap();
    verify(&engine);
    assert!(contents(&engine) == model(&lock(&history), last));
}

#[test]
fn restoring_needs_the_archive_only_from_the_end_of_the_backup_on() {
    let vfs = MemVfs::new();
    let history = Mutex::new(History::new());
    let mut rng = Rng(36);
    let (engine, archive) = archived(&vfs, &mut rng, &history);
    let backup = engine.backup(Path::new("backup"), None, None).unwrap();
    assert_eq!(log_in_backup(&vfs), 0);
    for _ in 0..100 {
        churn(&engine, &mut rng, &history);
    }
    engine.archive_step().unwrap();
    // What it had before does not matter, whatever it looks like.
    let oldest = &vfs.list_dir(&archive).unwrap()[0];
    let file = vfs.open(&archive.join(oldest), OpenMode::Open).unwrap();
    file.write_all_at(&[0xEE; 64], 0).unwrap();
    let chain = [("backup", &backup)];
    let (facts, now) = restored(&vfs, "copy", &chain, Some(&archive), None, None).unwrap();
    assert_eq!(facts.last_ts, engine.last_ts());
    assert!(now == model(&lock(&history), facts.last_ts));
}

#[test]
fn going_back_to_a_moment_copies_only_the_log_up_to_it() {
    for key in both() {
        let vfs = MemVfs::new();
        let history = Mutex::new(History::new());
        let mut rng = Rng(37);
        let engine = open_to_archive(&vfs, key.as_ref());
        engine.start_archive(Path::new("archive")).unwrap();
        let archive = Path::new("archive").join(hex(&engine.history()));
        churn(&engine, &mut rng, &history);
        let backup = engine.backup(Path::new("backup"), None, None).unwrap();
        for _ in 0..10 {
            churn(&engine, &mut rng, &history);
        }
        let then = engine.last_ts();
        for _ in 0..400 {
            churn(&engine, &mut rng, &history);
        }
        engine.archive_step().unwrap();
        engine.close().unwrap();
        // There is not enough space for all of the log in the archive.
        let size = |dir: &Path| -> u64 {
            let files = vfs.list_dir(dir).unwrap().into_iter();
            files
                .filter_map(|name| read_file(&vfs, &dir.join(name)).ok())
                .map(|bytes| bytes.len() as u64)
                .sum()
        };
        let backup_dir = Path::new("backup");
        let folders = [dir(), &dir().join(WAL_DIR), &archive, backup_dir];
        let used: u64 = folders.into_iter().map(size).sum();
        assert_eq!(log_in_backup(&vfs), 0);
        let room = 512 * 1024;
        assert!(size(&archive) > 2 * room, "{}", size(&archive));
        vfs.set_faults(Faults {
            space_limit: Some(used + room),
            ..Faults::default()
        });
        let plan = Plan {
            backups: &[PathBuf::from("backup")],
            end: backup.to,
            archive: Some(&archive),
            until: Some(Until::Ts(then)),
            key: key.as_ref(),
            options: options(),
        };
        let files: Arc<dyn Vfs> = Arc::new(vfs.clone());
        let facts = restore(&files, Path::new("copy"), &plan).unwrap();
        assert_eq!((facts.last_ts, facts.reached), (then, true));
        vfs.set_faults(Faults::default());
        // The time of a commit is a moment at which it had happened.
        let plan = Plan {
            until: Some(Until::Time(facts.last_time)),
            ..plan
        };
        let same = restore(&files, Path::new("same"), &plan).unwrap();
        assert_eq!((same.last_ts, same.last_time), (then, facts.last_time));
        let engine = open_dir(&vfs, Path::new("copy"), key.as_ref()).unwrap();
        assert!(contents(&engine) == model(&lock(&history), then));
    }
}

#[test]
fn a_damaged_end_of_the_archive_is_copied_again() {
    for still_here in [true, false] {
        let vfs = MemVfs::new();
        let history = Mutex::new(History::new());
        let mut rng = Rng(37);
        let (engine, archive) = archived(&vfs, &mut rng, &history);
        let newest = archive.join(vfs.list_dir(&archive).unwrap().last().unwrap());
        drop(engine);
        let engine = if still_here {
            open_to_archive(&vfs, None)
        } else {
            open(&vfs, None)
        };
        if !still_here {
            // The cluster ran without the archive for a while.
            let segment = engine.stats().wal_segments;
            while engine.stats().wal_segments == segment {
                churn(&engine, &mut rng, &history);
            }
            engine.checkpoint().unwrap();
        }
        let file = vfs.open(&newest, OpenMode::Open).unwrap();
        file.write_all_at(&[0xEE; 8], 0).unwrap();
        let start = engine.start_archive(Path::new("archive")).unwrap();
        if still_here {
            assert_eq!(start, ArchiveStart::Continued);
            engine.archive_step().unwrap();
            let mut head = [0; 8];
            let file = vfs.open(&newest, OpenMode::Open).unwrap();
            file.read_exact_at(&mut head, 0).unwrap();
            assert_ne!(head, [0xEE; 8]);
        } else {
            // Nobody has it any more, so nobody deletes what is left of it.
            assert_eq!(start, ArchiveStart::Gap);
            assert!(vfs.exists(&newest).unwrap());
        }
    }
}
