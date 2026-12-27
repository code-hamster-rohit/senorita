//! Damage everywhere, and what is left. Whatever is rescued must be right, and
//! only what the damaged page held may be missing.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::*;
use crate::crypto::{Cipher, KeySource, Secret};
use crate::engine::{Engine, EngineOptions, Op};
use crate::pager::PagerOptions;
use crate::store::StoreOptions;
use crate::vfs::{MemVfs, read_file};
use crate::wal::WalOptions;

const PS: usize = 4096;
const TREES: [TreeId; 3] = [1, 2, 3];

type Files = Vec<(PathBuf, Vec<u8>)>;
type Contents = BTreeMap<(TreeId, Vec<u8>), Vec<u8>>;

fn dir() -> &'static Path {
    Path::new("cluster")
}

fn options(checkpoint_wal_size: u64) -> EngineOptions {
    EngineOptions {
        store: StoreOptions {
            pager: PagerOptions {
                page_size: PS,
                cache_pages: 128,
            },
            wal: WalOptions {
                segment_size: 128 * 1024,
            },
            ..StoreOptions::default()
        },
        checkpoint_wal_size,
        ..EngineOptions::default()
    }
}

fn key() -> KeyOptions {
    KeyOptions {
        source: KeySource::Key(Secret::new([1; 32])),
        recovery: None,
        cipher: Cipher::best(),
    }
}

/// Three trees: many small values, values of several pages, and one that is
/// rewritten and deleted from. Tree 9 was dropped. Returns the files and what
/// is in them.
fn cluster(key: Option<&KeyOptions>, closed: bool) -> (Files, Contents) {
    let vfs = MemVfs::new();
    let engine = Engine::open(
        Arc::new(vfs.clone()),
        dir(),
        options(1 << 30),
        true,
        "test",
        key,
    )
    .unwrap();
    let mut model = Contents::new();
    let mut put = |tree: TreeId, n: usize, size: usize| {
        let key = format!("{tree}-{n:04}").into_bytes();
        let value = [format!("{n}/{size}/").into_bytes(), vec![n as u8; size]].concat();
        model.insert((tree, key.clone()), value.clone());
        Op::Put { tree, key, value }
    };
    let mut batches = Vec::new();
    for n in (0..240).step_by(12) {
        batches.push((n..n + 12).map(|n| put(1, n, 150)).collect::<Vec<_>>());
    }
    for n in 0..12 {
        batches.push(vec![put(2, n, 9_000 + n * 700)]);
    }
    for round in 0..3 {
        batches.push((0..40).map(|n| put(3, n, 100 + round)).collect());
    }
    for (n, batch) in batches.iter().enumerate() {
        engine.commit(batch, None).unwrap();
        if n == 10 {
            let other = Op::Put {
                tree: 9,
                key: b"gone".to_vec(),
                value: b"gone".to_vec(),
            };
            engine.commit(&[other], None).unwrap();
            engine.commit(&[Op::DropTree { tree: 9 }], None).unwrap();
            engine.checkpoint().unwrap();
        }
    }
    let gone: Vec<_> = (0..40)
        .step_by(3)
        .map(|n| Op::Delete {
            tree: 3,
            key: format!("3-{n:04}").into_bytes(),
        })
        .collect();
    engine.commit(&gone, None).unwrap();
    for op in gone {
        if let Op::Delete { tree, key } = op {
            model.remove(&(tree, key));
        }
    }
    if closed {
        engine.close().unwrap();
    } else {
        drop(engine); // the last commits are only in the log
    }
    (files_of(&vfs), model)
}

/// The files of the cluster, with their contents.
fn files_of(vfs: &MemVfs) -> Files {
    let mut files = Vec::new();
    for dir in [dir().to_path_buf(), dir().join(WAL_DIR)] {
        for name in vfs.list_dir(&dir).unwrap() {
            let path = dir.join(name);
            if let Ok(bytes) = read_file(vfs, &path) {
                files.push((path, bytes));
            }
        }
    }
    files
}

/// Without the log. A closed cluster does not need it, but it is still there,
/// with copies of most pages (M7 design, step 1), so damage to the data file
/// would cost nothing.
fn without_log((mut files, model): (Files, Contents)) -> (Files, Contents) {
    files.retain(|(path, _)| path.extension().is_none_or(|e| e != "wal"));
    (files, model)
}

fn disk(files: &Files) -> MemVfs {
    let vfs = MemVfs::new();
    vfs.create_dir_all(&dir().join(WAL_DIR)).unwrap();
    for (path, bytes) in files {
        let file = vfs.open(path, OpenMode::CreateNew).unwrap();
        file.write_all_at(bytes, 0).unwrap();
    }
    vfs
}

fn data(files: &mut Files) -> &mut Vec<u8> {
    let found = files.iter_mut().find(|(path, _)| path.ends_with(DATA_FILE));
    &mut found.unwrap().1
}

/// Keys whose value may be older than it was.
type Unsure = BTreeSet<(TreeId, Vec<u8>)>;

/// Everything that can be rescued, of every tree that is found, and how many
/// values were lost.
fn rescue_all(files: &Files, key: Option<&KeyOptions>) -> (Contents, u64, Found, Unsure) {
    let mut salvage = Salvage::open(&disk(files), dir(), "test", key).unwrap();
    let mut out = Contents::new();
    let mut unsure = Unsure::new();
    let mut lost = 0;
    for tree in salvage.trees() {
        salvage.start(tree);
        loop {
            let some = salvage.rows(17, 1 << 20);
            lost += some.lost;
            for key in some.unsure {
                assert!(some.rows.iter().any(|(k, _)| *k == key));
                unsure.insert((tree, key));
            }
            for (key, value) in some.rows {
                let twice = out.insert((tree, key), value);
                assert!(twice.is_none());
            }
            if some.done {
                break;
            }
        }
    }
    (out, lost, salvage.found(), unsure)
}

/// The same, where tree 9 stays dropped.
fn rescue(files: &Files, key: Option<&KeyOptions>) -> (Contents, u64, Found) {
    let (out, lost, found, _) = rescue_all(files, key);
    if let Some(((tree, _), _)) = out.iter().find(|((tree, _), _)| !TREES.contains(tree)) {
        panic!("tree {tree} does not exist any more");
    }
    (out, lost, found)
}

#[test]
fn a_healthy_cluster_is_rescued_completely() {
    for key in [None, Some(key())] {
        for closed in [true, false] {
            let all = cluster(key.as_ref(), closed);
            let mut variants = vec![all.clone()];
            if closed {
                variants.push(without_log(all));
            }
            for (files, model) in variants {
                let (rescued, lost, found, unsure) = rescue_all(&files, key.as_ref());
                assert!(rescued == model && unsure.is_empty(), "closed: {closed}");
                assert_eq!((lost, found.damaged_pages), (0, 0));
                assert_eq!((found.unknown_leaves, found.log_gaps), (0, 0));
                assert_eq!(found.log_tail, 0);
            }
        }
    }
}

#[test]
fn a_damaged_page_costs_only_what_it_held() {
    for key in [None, Some(key())] {
        let (files, model) = without_log(cluster(key.as_ref(), true));
        let pages = data(&mut files.clone()).len() / PS;
        let intact = Salvage::open(&disk(&files), dir(), "test", key.as_ref()).unwrap();
        let gone = Contents::from([((9, b"gone".to_vec()), b"gone".to_vec())]);
        let (mut harmless, mut reported) = (0, 0);
        for id in 0..pages {
            let mut files = files.clone();
            data(&mut files)[id * PS + 777] ^= 1;
            let (mut rescued, lost, found, unsure) = rescue_all(&files, key.as_ref());
            // Only the directory says that tree 9 was dropped: without its
            // leaf, the tree comes back as it was.
            let dropped: Contents = rescued
                .iter()
                .filter(|((tree, _), _)| !TREES.contains(tree))
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            rescued.retain(|(tree, _), _| TREES.contains(tree));
            if !dropped.is_empty() {
                let owner = intact
                    .pages
                    .read(id as PageId)
                    .map(|page| page::owner(&page));
                assert_eq!(owner, Some(DIRECTORY_OWNER), "page {id}");
                assert!(dropped == gone, "page {id}");
            }
            // A value can be outdated only if it is the first of the leaf after
            // the damaged one, and then it is reported.
            let wrong = rescued.iter().find(|(k, v)| model.get(k) != Some(v));
            assert!(wrong.is_none_or(|(k, _)| unsure.contains(k)), "page {id}");
            assert!(unsure.len() <= 1, "page {id}: {unsure:?}");
            reported += unsure.len();
            let missing = model.len() - rescued.len();
            let (held, kind) = match intact.pages.read(id as PageId) {
                Some(page) if id >= 2 => {
                    (intact.entries(id as PageId).len(), page::page_type(&page))
                }
                _ => (0, None),
            };
            let expected = match kind {
                Some(PageType::BTreeLeaf) => held,
                Some(PageType::Overflow) => 1,
                _ => 0,
            };
            assert!(missing <= expected, "page {id} {kind:?}: {missing} missing");
            if kind == Some(PageType::Overflow) {
                assert_eq!((missing, lost), (1, 1), "page {id}");
            }
            assert_eq!(found.damaged_pages, u64::from(id >= 2));
            harmless += usize::from(missing == 0);
        }
        assert!(harmless >= 4, "the meta pages and inner pages cost nothing");
        assert!(reported > 0, "some key has versions on two leaves");
    }
}

#[test]
fn a_tree_without_one_of_its_leaves_is_torn() {
    for closed in [true, false] {
        let (files, _) = cluster(None, closed);
        let whole = Salvage::open(&disk(&files), dir(), "test", None).unwrap();
        assert!(whole.torn.is_empty(), "closed: {closed}: {:?}", whole.torn);
    }
    let (files, _) = without_log(cluster(None, true));
    let intact = Salvage::open(&disk(&files), dir(), "test", None).unwrap();
    assert!(intact.torn.is_empty());
    let mut several = 0;
    for (&tree, leaves) in &intact.leaves {
        for &(_, id, _) in leaves {
            let mut files = files.clone();
            data(&mut files)[usize::try_from(id).unwrap() * PS + 777] ^= 1;
            let salvage = Salvage::open(&disk(&files), dir(), "test", None).unwrap();
            let torn: Vec<TreeId> = salvage.torn.iter().copied().collect();
            if leaves.len() > 1 {
                assert_eq!(torn, [tree], "page {id}");
                assert!(salvage.is_torn(tree) && !salvage.is_torn(tree + 1));
                several += 1;
            } else {
                assert!(torn.is_empty(), "nothing is left that could tell");
            }
        }
    }
    assert!(several > 5);
}

#[test]
fn inner_pages_are_not_needed() {
    let (files, model) = without_log(cluster(None, true));
    let intact = Salvage::open(&disk(&files), dir(), "test", None).unwrap();
    let mut files = files;
    for id in 0..intact.pages.count {
        let inner = id < 2
            || intact.pages.read(id).is_some_and(|page| {
                page::page_type(&page) == Some(PageType::BTreeInternal)
                    || page::owner(&page) == DIRECTORY_OWNER
            });
        if inner {
            let at = usize::try_from(id).unwrap() * PS;
            data(&mut files)[at..at + PS].fill(0xEE);
        }
    }
    // Without the directory, nothing says that tree 9 was dropped. It has no
    // pages any more only if vacuum freed them, and nobody vacuumed.
    let mut salvage = Salvage::open(&disk(&files), dir(), "test", None).unwrap();
    let mut rescued = Contents::new();
    for tree in TREES {
        salvage.start(tree);
        let all = salvage.rows(usize::MAX, usize::MAX);
        assert!(all.done && all.lost == 0);
        rescued.extend(all.rows.into_iter().map(|(k, v)| ((tree, k), v)));
    }
    assert!(rescued == model);
}

#[test]
fn damage_in_the_log_is_stepped_over() {
    for key in [None, Some(key())] {
        let (files, model) = cluster(key.as_ref(), false);
        let mut logs: Vec<usize> = (0..files.len())
            .filter(|&i| files[i].0.extension().is_some_and(|e| e == "wal"))
            .collect();
        logs.sort_by(|&a, &b| files[a].0.cmp(&files[b].0));
        assert!(logs.len() > 1, "an older segment ends in a commit, too");
        let newest = logs[logs.len() - 1];
        for &log in &logs {
            let end = files[log].1.iter().rposition(|&b| b != 0).unwrap_or(0);
            let last = last_record(&files[log].1);
            for at in (40..end).step_by((end / 12).max(1)) {
                let mut files = files.clone();
                files[log].1[at] ^= 0x10;
                let (rescued, _, found) = rescue(&files, key.as_ref());
                if log == newest && at >= last {
                    // It cannot be told from a commit that a crash cut off.
                    assert_eq!(found.log_gaps, 0, "byte {at}");
                    assert!(found.log_tail > 0, "byte {at}");
                } else {
                    assert!(found.log_gaps > 0, "byte {at}");
                    assert_eq!(found.log_tail, 0, "byte {at}");
                }
                // The page images in one commit are lost at most. Older copies
                // of those pages may be all there is, so a value can be
                // outdated or missing, but never mixed up.
                not_mixed_up(&rescued);
                assert!(rescued.len() + 60 >= model.len(), "byte {at}");
            }
        }
        // Nor is the first record, to find the others.
        for &log in &logs {
            let mut files = files.clone();
            files[log].1[..wal::SEGMENT_HEADER + 100].fill(0xAA);
            let (rescued, _, found) = rescue(&files, key.as_ref());
            assert!(found.log_gaps > 0 || found.log_tail > 0);
            not_mixed_up(&rescued);
            assert!(rescued.len() + 60 >= model.len());
        }
        // The header of a segment is not needed at all.
        for &log in &logs {
            let mut files = files.clone();
            files[log].1[..32].fill(0xAA);
            let (rescued, lost, found) = rescue(&files, key.as_ref());
            assert!(rescued == model && lost == 0);
            assert_eq!((found.log_gaps, found.log_tail), (0, 0));
        }
    }
}

#[test]
fn a_bad_sector_costs_only_what_it_held() {
    const SECTOR: usize = 512; // of `MemVfs`
    for key in [None, Some(key())] {
        let (files, model) = cluster(key.as_ref(), false);
        for (path, bytes) in &files {
            if path.extension().is_none_or(|e| e != "wal") {
                continue;
            }
            let end = bytes.iter().rposition(|&b| b != 0).unwrap_or(0);
            let more = (end + 2 * 4096).min(bytes.len() - 1); // behind the log
            for at in (0..end).step_by((end / 6).max(1)).chain([more]) {
                let vfs = disk(&files);
                vfs.break_sector(path, at as u64);
                assert!(read_file(&vfs, path).is_err());
                let salvage = Salvage::open(&vfs, dir(), "test", key.as_ref()).unwrap();
                let found = salvage.found();
                assert!(found.log_gaps > 0 || found.log_tail > 0, "byte {at}");
                // As if the 4 KiB around it were damaged, and nothing else.
                let mut files = files.clone();
                let damaged = files.iter_mut().find(|(other, _)| other == path);
                let from = at / 4096 * 4096;
                damaged.unwrap().1[from..][..4096].fill(UNREADABLE);
                let (rescued, _, same) = rescue(&files, key.as_ref());
                assert_eq!(found, same, "byte {at}");
                not_mixed_up(&rescued);
                assert!(rescued.len() + 100 >= model.len(), "byte {at}");
            }
            assert_eq!(bytes.len() % SECTOR, 0);
        }
    }
}

#[test]
fn a_commit_that_a_crash_cut_off_is_no_damage() {
    let (mut files, _) = cluster(None, false);
    let newest = files
        .iter()
        .filter(|(path, _)| path.extension().is_some_and(|e| e == "wal"))
        .max()
        .unwrap();
    let (path, bytes) = newest.clone();
    let name = path.file_name().unwrap().to_str().unwrap();
    let next = wal::segment_path(
        path.parent().unwrap(),
        wal::parse_segment_name(name).unwrap() + 1,
    );
    let last = last_record(&bytes);
    let log = files.iter_mut().find(|(other, _)| *other == path).unwrap();
    log.1[last + 30..].fill(0);
    let (without, _, found) = rescue(&files, None);
    assert_eq!(found.log_gaps, 0);
    assert!(found.log_tail > 0);
    // The segment made ahead of the next one says nothing.
    files.push((next.clone(), vec![0; bytes.len()]));
    let (rescued, _, same) = rescue(&files, None);
    assert!(rescued == without);
    assert_eq!(found, same);
    // But one that was begun does: the one before was complete then.
    for at in [10, 100] {
        let begun = &mut files.last_mut().unwrap().1;
        begun.fill(0);
        begun[at] = 1;
        let (_, _, found) = rescue(&files, None);
        assert_eq!((found.log_gaps, found.log_tail), (1, 1), "byte {at}");
    }
}

#[test]
fn changes_of_a_page_can_come_in_any_order() {
    let whole = |n: u8| PageChange::Whole(vec![n].into());
    let delta = |n: u8| PageChange::Delta {
        base_crc: u32::from(n),
        runs: Vec::new().into(),
    };
    let changes = [
        (10, delta(1)),
        (20, whole(2)),
        (30, delta(3)),
        (40, whole(4)),
        (50, delta(5)),
        (60, delta(6)),
    ];
    let mut rng = 1u64;
    for _ in 0..200 {
        let mut pages = Pages {
            file: None,
            size: 0,
            keys: KeyRing::new(None),
            logged: HashMap::new(),
            count: 0,
        };
        for _ in 0..60 {
            rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            let (lsn, change) = &changes[(rng >> 33) as usize % changes.len()];
            pages.add(7, *lsn, change.clone());
        }
        for (lsn, change) in &changes {
            pages.add(7, *lsn, change.clone()); // each at least once
        }
        assert_eq!(pages.logged[&7], changes[3..]);
    }
}

#[test]
fn the_log_is_not_held_in_memory_if_the_data_file_has_it() {
    for key in [None, Some(key())] {
        for closed in [true, false] {
            let (files, _) = cluster(key.as_ref(), closed);
            let salvage = Salvage::open(&disk(&files), dir(), "test", key.as_ref()).unwrap();
            assert!(salvage.found.log_records > 0);
            assert_eq!(salvage.pages.logged.is_empty(), closed);
        }
    }
}

/// The data file can have a newer version than the last whole image in the
/// log, and the log a newer one than the data file.
#[test]
fn a_page_goes_on_from_the_newest_version_there_is() {
    let page = |lsn: Lsn, n: u8| {
        let mut page = vec![n; PS];
        page[4] = 4; // a type
        page[PS - TRAILER_SIZE..].fill(0); // not encrypted
        page[8..16].copy_from_slice(&2u64.to_le_bytes());
        page::set_lsn(&mut page, lsn);
        page
    };
    let versions = [page(10, 1), page(20, 2), page(30, 3), page(40, 4)];
    let delta = |n: usize| {
        let mut runs = Vec::new();
        delta::diff(&versions[n - 1], &versions[n], &mut runs);
        PageChange::Delta {
            base_crc: delta::base_crc(&versions[n - 1]),
            runs: runs.into(),
        }
    };
    let whole = |n: usize| {
        let packed = [&(PS as u32).to_le_bytes()[..], &versions[n], &[0; 4]].concat();
        PageChange::Whole(packed.into())
    };
    let read = |on_disk: Option<usize>, logged: Vec<(Lsn, PageChange<'static>)>| {
        let vfs = MemVfs::new();
        let file = vfs.open(Path::new("data"), OpenMode::CreateNew).unwrap();
        if let Some(n) = on_disk {
            let mut page = versions[n].clone();
            let crc = crate::checksum::crc32c(&page[4..]);
            page[..4].copy_from_slice(&crc.to_le_bytes());
            file.write_all_at(&page, 2 * PS as u64).unwrap();
        }
        let pages = Pages {
            file: Some(file),
            size: PS,
            keys: KeyRing::new(None),
            logged: HashMap::from([(2, logged)]),
            count: 3,
        };
        pages.read(2).map(|page| page::lsn(&page))
    };
    let all = vec![
        (10, whole(0)),
        (20, delta(1)),
        (30, delta(2)),
        (40, delta(3)),
    ];
    assert_eq!(read(None, all.clone()), Some(40));
    for n in 0..4 {
        assert_eq!(read(Some(n), all.clone()), Some(40), "version {n} on disk");
        // Without the whole image, the changes after the version on disk.
        assert_eq!(read(Some(n), all[1..].to_vec()), Some(40), "{n}");
    }
    // The second change is missing.
    let gap = vec![(10, whole(0)), (20, delta(1)), (40, delta(3))];
    assert_eq!(read(None, gap.clone()), Some(20));
    assert_eq!(read(Some(0), gap.clone()), Some(20));
    assert_eq!(read(Some(2), gap.clone()), Some(40));
    assert_eq!(read(Some(1), gap[1..].to_vec()), Some(20));
    assert_eq!(read(None, gap[1..].to_vec()), None);
}

/// A leaf that passes its checksum, but is not in order: a mistake of a
/// program, or made on purpose.
#[test]
fn a_leaf_that_is_not_in_order_is_reported() {
    let (files, model) = without_log(cluster(None, true));
    let intact = Salvage::open(&disk(&files), dir(), "test", None).unwrap();
    let id = usize::try_from(intact.leaves[&1][1].1).unwrap();
    let held = intact.entries(id as PageId).len();
    let changed = |change: &dyn Fn(&mut [u8])| {
        let mut files = files.clone();
        let page = &mut data(&mut files)[id * PS..][..PS];
        change(page);
        let crc = crate::checksum::crc32c(&page[4..]);
        page[..4].copy_from_slice(&crc.to_le_bytes());
        rescue(&files, None)
    };
    // It counts more cells than it has room for.
    let (rescued, _, found) = changed(&|page| page[HEADER_SIZE..][..2].fill(0xFF));
    assert_eq!(found.damaged_pages, 1);
    assert_eq!(rescued.len(), model.len() - held);
    // Its first cell says that its key is longer than the cell: only that is lost.
    let (rescued, _, found) = changed(&|page| {
        let slot = HEADER_SIZE + 24; // behind the header of the node
        let at = usize::from(u16::from_le_bytes(page[slot..slot + 2].try_into().unwrap()));
        page[HEADER_SIZE + at..][..2].fill(0xFF);
    });
    assert_eq!(found.damaged_pages, 0);
    assert_eq!(rescued.len(), model.len() - 1);
}

/// Where the last record of a segment of the log starts.
fn last_record(segment: &[u8]) -> usize {
    let first = u64::from_le_bytes(segment[24..32].try_into().unwrap());
    let lsn = |pos: usize| first + (pos - wal::SEGMENT_HEADER) as u64;
    let (mut pos, mut last) = (wal::SEGMENT_HEADER, wal::SEGMENT_HEADER);
    while let Some(length) = wal::record_length(&segment[pos..], lsn(pos)) {
        last = pos;
        pos += length;
    }
    last
}

/// Every value is one that its key had: it starts with the number in the key.
fn not_mixed_up(rescued: &Contents) {
    for ((tree, name), value) in rescued {
        let text = String::from_utf8_lossy(value);
        let n: usize = text.split('/').next().unwrap().parse().unwrap();
        assert_eq!(String::from_utf8_lossy(name), format!("{tree}-{n:04}"));
    }
}

#[test]
fn a_missing_segment_is_a_gap() {
    let vfs = MemVfs::new();
    let mut options = options(1 << 30);
    options.store.wal.segment_size = 16 * 1024;
    let engine = Engine::open(Arc::new(vfs.clone()), dir(), options, true, "test", None);
    let engine = engine.unwrap();
    let mut model = Contents::new();
    for n in 0..120 {
        let key = format!("1-{n:04}").into_bytes();
        let value = format!("{n}/{}", "x".repeat(n)).into_bytes();
        model.insert((1, key.clone()), value.clone());
        engine
            .commit(
                &[Op::Put {
                    tree: 1,
                    key,
                    value,
                }],
                None,
            )
            .unwrap();
    }
    drop(engine); // all of it is only in the log
    let mut files = files_of(&vfs);
    let mut logs: Vec<PathBuf> = files.iter().map(|(path, _)| path.clone()).collect();
    logs.retain(|path| path.extension().is_some_and(|e| e == "wal"));
    logs.sort();
    assert!(logs.len() >= 3, "{logs:?}");
    let (rescued, _, found) = rescue(&files, None);
    assert!(rescued == model);
    assert_eq!((found.log_gaps, found.log_tail), (0, 0));
    files.retain(|(path, _)| *path != logs[1]);
    let (rescued, _, found) = rescue(&files, None);
    assert_eq!((found.log_gaps, found.log_tail), (1, 0));
    not_mixed_up(&rescued);
    assert!(rescued.iter().all(|(k, v)| model.get(k) == Some(v)));
}

#[test]
fn the_page_size_comes_from_the_log_if_need_be() {
    let (mut files, model) = cluster(None, false);
    data(&mut files).fill(0xFF);
    let (rescued, _, found) = rescue(&files, None);
    assert!(found.log_records > 0);
    assert_eq!((found.log_gaps, found.log_tail), (0, 0));
    // This log goes back to the start, so it has everything.
    assert!(rescued == model);
}

#[test]
fn leaves_that_do_not_name_their_tree_are_found_from_the_roots() {
    let (mut files, model) = without_log(cluster(None, true));
    // As M4 wrote them.
    let bytes = data(&mut files);
    for page in bytes.chunks_mut(PS).skip(2) {
        page[24..32].fill(0);
        let crc = crate::checksum::crc32c(&page[4..]);
        page[..4].copy_from_slice(&crc.to_le_bytes());
    }
    let (rescued, lost, found) = rescue(&files, None);
    assert!(rescued == model);
    assert_eq!((lost, found.unknown_leaves), (0, 0));
}

#[test]
fn the_page_size_is_guessed_if_need_be() {
    let (mut files, model) = cluster(None, true);
    data(&mut files)[..2 * PS].fill(0);
    let (rescued, _, _) = rescue(&files, None);
    assert!(rescued == model);
}

#[test]
fn nothing_is_made_up() {
    let vfs = MemVfs::new();
    vfs.create_dir_all(dir()).unwrap();
    let file = vfs.open(&dir().join(DATA_FILE), OpenMode::CreateNew);
    file.unwrap().write_all_at(&[0x5A; 100_000], 0).unwrap();
    assert!(Salvage::open(&vfs, dir(), "test", None).is_err());
    let (files, _) = cluster(Some(&key()), true);
    for key in [None, Some(some_other_key())] {
        assert!(Salvage::open(&disk(&files), dir(), "test", key.as_ref()).is_err());
    }
}

fn some_other_key() -> KeyOptions {
    KeyOptions {
        source: KeySource::Key(Secret::new([2; 32])),
        ..key()
    }
}
