use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, OnceLock};

use super::*;
use crate::btree::BTree;
use crate::crypto::{Cipher, KeySource, Keys, Secret};
use crate::pager::{FIRST_DATA_PAGE, PageCopy, PageType};
use crate::vfs::{Crash, Faults, MemVfs, OpenMode, Vfs};

fn dir() -> &'static Path {
    Path::new("db")
}

fn options() -> StoreOptions {
    StoreOptions {
        pager: PagerOptions {
            page_size: 4096,
            // A transaction keeps every page it touches pinned, so the cache
            // bounds transaction size (see a_transaction_larger_than_the_cache).
            cache_pages: 512,
        },
        wal: WalOptions {
            segment_size: 64 * 1024,
        },
        ..StoreOptions::default()
    }
}

/// The keys of the files in these tests. This file is compiled twice: as
/// `tests`, without encryption, and as `encrypted_tests`.
fn ring() -> Arc<KeyRing> {
    static RING: OnceLock<Arc<KeyRing>> = OnceLock::new();
    let ring = RING.get_or_init(|| {
        let encrypted = module_path!().ends_with("encrypted_tests");
        let source = KeySource::Key(Secret::new([7; 32]));
        let keys = encrypted.then(|| Keys::create(Cipher::best(), 4096, &source).unwrap());
        KeyRing::new(keys.as_ref())
    });
    Arc::clone(ring)
}

fn vfs_arc(vfs: &MemVfs) -> Arc<dyn Vfs> {
    Arc::new(vfs.clone())
}

fn create(vfs: &MemVfs) -> Store {
    Store::create(vfs_arc(vfs), dir(), options(), ring()).unwrap()
}

fn reopen(vfs: &MemVfs) -> (Store, Recovery) {
    Store::open(vfs_arc(vfs), dir(), options(), ring()).unwrap()
}

/// Create a store with an empty tree whose root is in root slot 0.
fn with_tree(vfs: &MemVfs) -> Store {
    let store = create(vfs);
    let txn = store.begin().unwrap();
    let tree = BTree::create(Arc::clone(txn.pager())).unwrap();
    txn.pager().set_root(0, tree.root());
    txn.commit().unwrap();
    store
}

fn tree_of(store: &Store) -> BTree {
    BTree::open(Arc::clone(store.pager()), store.pager().root(0)).unwrap()
}

fn contents(tree: &BTree) -> BTreeMap<Vec<u8>, Vec<u8>> {
    tree.iter()
        .unwrap()
        .collect::<Result<BTreeMap<_, _>>>()
        .unwrap()
}

fn compressed(page: &[u8]) -> Vec<u8> {
    let mut out = vec![9]; // what was there before stays
    compress_zeros(page, &mut out).unwrap();
    assert_eq!(out.remove(0), 9);
    out
}

#[test]
fn zero_run_compression_roundtrips() {
    let mut cases: Vec<Vec<u8>> = vec![
        vec![0; 4096],
        vec![7; 4096],
        {
            let mut v = vec![0; 4096];
            v[0] = 1;
            v[4095] = 2;
            v[100..110].copy_from_slice(&[0, 1, 0, 0, 2, 0, 0, 0, 0, 3]);
            v
        },
        (0..4096u32).map(|i| (i % 3) as u8).collect(),
    ];
    // Runs of every length at every place in a word, also at the very end.
    for length in 0..40 {
        for at in (0..8).chain(4096 - length - 8..=4096 - length) {
            let mut page = vec![5; 4096];
            page[at..at + length].fill(0);
            page[2000 + at % 8..][..length].fill(0);
            cases.push(page);
        }
    }
    let mut rng = Rng(1);
    for _ in 0..200 {
        let mut page = vec![0; 4096];
        for _ in 0..rng.below(60) {
            let (at, length) = (rng.below(4096) as usize, rng.below(90) as usize);
            page[at..(at + length).min(4096)].fill(rng.below(3) as u8);
        }
        cases.push(page);
    }
    for page in cases {
        let packed = compressed(&page);
        assert_eq!(expand_zeros(&packed, 4096, 0).unwrap(), page);
        // Every zero word is left out, and each run costs 8 bytes at most.
        let words = page.chunks(8).filter(|word| *word != [0; 8]).count();
        let runs = page
            .chunks(8)
            .collect::<Vec<_>>()
            .chunk_by(|a, b| (*a == [0; 8]) == (*b == [0; 8]))
            .count();
        assert!(packed.len() <= words * 8 + 8 * (runs + 1));
    }
    assert_eq!(compressed(&[0; 4096]).len(), 8);
}

#[test]
fn a_large_commit_does_not_keep_the_room_for_its_record() {
    let ways: [fn(WriteTxn<'_>); 3] = [
        |txn| assert!(txn.commit().is_ok()),
        |txn| assert!(txn.append().is_ok()),
        |txn| txn.place().unwrap().write().unwrap(),
    ];
    for finish in ways {
        let vfs = MemVfs::new();
        let store = with_tree(&vfs);
        let tree = tree_of(&store);
        let room = || lock_unpoisoned(&store.writer).capacity();
        assert!(room() > 0, "it is kept for the next one");
        let txn = store.begin().unwrap();
        tree.insert(b"large", &[7; 1_500_000]).unwrap();
        finish(txn);
        assert!(store.wal().appended_bytes() > 1_500_000);
        assert!(room() <= KEPT_ROOM, "{}", room());
    }
}

#[test]
fn committed_changes_survive_a_crash_without_any_checkpoint() {
    let vfs = MemVfs::new();
    let store = with_tree(&vfs);
    let tree = tree_of(&store);
    for i in 0..500u32 {
        let txn = store.begin().unwrap();
        tree.insert(&i.to_be_bytes(), &[1u8; 50]).unwrap();
        txn.commit().unwrap();
    }
    drop(tree);
    drop(store);
    vfs.crash(Crash::LoseUnsynced); // the data file never got these pages

    let (store, recovery) = reopen(&vfs);
    assert!(recovery.records >= 500, "{recovery:?}");
    let tree = tree_of(&store);
    assert_eq!(tree.check().unwrap().entries, 500);
}

#[test]
fn rollback_restores_pages_free_list_and_page_count() {
    let vfs = MemVfs::new();
    let store = with_tree(&vfs);
    let tree = tree_of(&store);
    {
        let txn = store.begin().unwrap();
        for i in 0..300u32 {
            tree.insert(&i.to_be_bytes(), &[2u8; 40]).unwrap();
        }
        txn.commit().unwrap();
    }
    let pager = Arc::clone(store.pager());
    let before = (pager.meta_state(), contents(&tree));
    {
        let txn = store.begin().unwrap();
        for i in 0..300u32 {
            tree.delete(&i.to_be_bytes()).unwrap(); // frees pages
        }
        for i in 1000..1400u32 {
            tree.insert(&i.to_be_bytes(), &[3u8; 40]).unwrap(); // allocates pages
        }
        tree.insert(b"big", &[9u8; 20_000]).unwrap();
        txn.rollback();
    }
    assert_eq!((pager.meta_state(), contents(&tree)), before);
    tree.check().unwrap();

    // Dropping a transaction without committing also rolls back.
    {
        let _txn = store.begin().unwrap();
        tree.insert(b"dropped", b"x").unwrap();
    }
    assert_eq!(tree.get(b"dropped").unwrap(), None);
}

#[test]
fn uncommitted_pages_never_reach_the_data_file() {
    let vfs = MemVfs::new();
    let store = with_tree(&vfs);
    let tree = tree_of(&store);
    store.checkpoint().unwrap();
    let txn = store.begin().unwrap();
    for i in 0..40u32 {
        tree.insert(&i.to_be_bytes(), &[4u8; 50]).unwrap();
    }
    // Writing many other pages would evict them, but they are pinned.
    let stats_before = store.pager().stats();
    assert!(store.pager().batch_len() > 0);
    drop(txn);
    assert_eq!(store.pager().stats().writes, stats_before.writes);
    drop(tree);
    drop(store);
    vfs.crash(Crash::KeepUnsynced);
    let (store, _) = reopen(&vfs);
    assert!(contents(&tree_of(&store)).is_empty());
}

#[test]
fn a_transaction_larger_than_the_cache_fails_cleanly() {
    let vfs = MemVfs::new();
    let store = Store::create(
        vfs_arc(&vfs),
        dir(),
        StoreOptions {
            pager: PagerOptions {
                page_size: 4096,
                cache_pages: 8,
            },
            ..options()
        },
        ring(),
    )
    .unwrap();
    let txn = store.begin().unwrap();
    let mut failed = false;
    for _ in 0..20 {
        match txn.pager().allocate(PageType::Raw) {
            Ok(_) => {}
            Err(Error::PoolExhausted) => {
                failed = true;
                break;
            }
            Err(e) => panic!("{e}"),
        }
    }
    assert!(
        failed,
        "a batch can only pin as many pages as the cache holds"
    );
    txn.rollback();
    assert_eq!(store.pager().page_count(), FIRST_DATA_PAGE);
    store.pager().allocate(PageType::Raw).unwrap(); // usable again
}

#[test]
fn checkpoint_truncates_the_wal_and_recovery_starts_there() {
    let vfs = MemVfs::new();
    let store = with_tree(&vfs);
    let tree = tree_of(&store);
    // Enough for more than one segment, also when most commits log only the
    // bytes they changed.
    for i in 0..600u32 {
        let txn = store.begin().unwrap();
        tree.insert(&i.to_be_bytes(), &[5u8; 200]).unwrap();
        txn.commit().unwrap();
    }
    assert!(store.wal().segment_count() > 1);
    store.checkpoint().unwrap();
    assert_eq!(store.wal().segment_count(), 1);
    let txn = store.begin().unwrap();
    tree.insert(b"after", b"checkpoint").unwrap();
    txn.commit().unwrap();
    drop(tree);
    drop(store);
    vfs.crash(Crash::LoseUnsynced);
    let (store, recovery) = reopen(&vfs);
    assert_eq!(recovery.records, 1, "only the commit after the checkpoint");
    let tree = tree_of(&store);
    assert_eq!(tree.check().unwrap().entries, 601);
}

#[test]
fn a_failed_commit_fsync_is_atomic_after_recovery() {
    for seed in 0..40 {
        let vfs = MemVfs::new();
        let store = with_tree(&vfs);
        let tree = tree_of(&store);
        {
            let txn = store.begin().unwrap();
            for i in 0..100u32 {
                tree.insert(&i.to_be_bytes(), b"committed").unwrap();
            }
            txn.commit().unwrap();
        }
        let committed = contents(&tree);
        vfs.set_faults(Faults {
            fail_syncs: 1,
            ..Faults::default()
        });
        let txn = store.begin().unwrap();
        for i in 50..250u32 {
            tree.insert(&i.to_be_bytes(), b"maybe").unwrap();
        }
        let after_attempt = contents(&tree);
        assert!(txn.commit().is_err());
        assert_eq!(contents(&tree), committed, "rolled back in memory");
        // The WAL is now unusable, by design.
        assert!(store.begin().unwrap().commit().is_err());
        drop(tree);
        drop(store);
        vfs.crash(Crash::Random(seed));

        let (store, _) = reopen(&vfs);
        let tree = tree_of(&store);
        tree.check().unwrap();
        let got = contents(&tree);
        assert!(
            got == committed || got == after_attempt,
            "seed {seed}: the failed commit was applied partially"
        );
    }
}

#[test]
fn a_crash_during_checkpoint_is_repaired_from_the_wal() {
    for seed in 0..40 {
        let vfs = MemVfs::new();
        let store = with_tree(&vfs);
        let tree = tree_of(&store);
        for round in 0..5u32 {
            let txn = store.begin().unwrap();
            for i in 0..80u32 {
                tree.insert(&(round * 1000 + i).to_be_bytes(), &[6u8; 120])
                    .unwrap();
            }
            txn.commit().unwrap();
        }
        let expected = contents(&tree);
        // The checkpoint writes pages in place, then fails to sync them: a
        // crash now can leave torn data pages and an old meta page.
        vfs.set_faults(Faults {
            fail_syncs: 1,
            ..Faults::default()
        });
        assert!(store.checkpoint().is_err());
        drop(tree);
        drop(store);
        vfs.crash(Crash::Random(seed));

        let (store, _) = reopen(&vfs);
        let tree = tree_of(&store);
        tree.check().unwrap();
        assert_eq!(contents(&tree), expected, "seed {seed}");
    }
}

/// splitmix64
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

#[test]
fn random_transactions_and_crashes_never_lose_committed_data() {
    // SENORITA_TEST_SEEDS=200 searches longer.
    let seeds: u64 = std::env::var("SENORITA_TEST_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(10);
    let mut seeds_without_crash = 0u64;
    for seed in 0..seeds {
        let mut rng = Rng(seed);
        let vfs = MemVfs::new();
        let mut store = with_tree(&vfs);
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut crashes = 0;
        for step in 0..150 {
            match rng.below(20) {
                0 => store.checkpoint().unwrap(),
                1 => {
                    // Power cut, then restart.
                    drop(store);
                    vfs.crash(Crash::Random(rng.next()));
                    store = reopen(&vfs).0;
                    crashes += 1;
                    let tree = tree_of(&store);
                    tree.check().unwrap();
                    assert_eq!(contents(&tree), model, "seed {seed} step {step}");
                }
                _ => {
                    let tree = tree_of(&store);
                    let txn = store.begin().unwrap();
                    let mut pending = model.clone();
                    for _ in 0..rng.below(30) + 1 {
                        let key = format!("key{:04}", rng.below(800)).into_bytes();
                        if rng.below(3) == 0 {
                            tree.delete(&key).unwrap();
                            pending.remove(&key);
                        } else {
                            let len = if rng.below(25) == 0 {
                                5000 + rng.below(10_000)
                            } else {
                                rng.below(150)
                            };
                            let value = vec![u8::try_from(rng.below(256)).unwrap(); len as usize];
                            tree.insert(&key, &value).unwrap();
                            pending.insert(key, value);
                        }
                    }
                    if rng.below(5) == 0 {
                        txn.rollback();
                    } else {
                        txn.commit().unwrap();
                        model = pending;
                    }
                    assert_eq!(contents(&tree), model, "seed {seed} step {step}");
                }
            }
        }
        // About 1 seed in 2,000 draws no power cut in its 150 steps, so count
        // them instead of failing; the final power cut below covers every seed.
        seeds_without_crash += u64::from(crashes == 0);
        drop(store);
        vfs.crash(Crash::Random(seed ^ 0xFFFF));
        let (store, _) = reopen(&vfs);
        let tree = tree_of(&store);
        tree.check().unwrap();
        assert_eq!(contents(&tree), model, "seed {seed} final");
    }
    // Most seeds must cut the power mid-run, or the test checks little.
    assert!(
        seeds_without_crash <= seeds / 100 + 1,
        "{seeds_without_crash} of {seeds} seeds never crashed mid-run"
    );
}

#[test]
fn pages_are_logged_whole_after_the_redo_point_then_by_their_changes() {
    let vfs = MemVfs::new();
    let store = with_tree(&vfs);
    let tree = tree_of(&store);
    let put = |key: u32| {
        let before = store.wal().next_lsn();
        let txn = store.begin().unwrap();
        tree.insert(&key.to_be_bytes(), &[7u8; 80]).unwrap();
        txn.commit().unwrap();
        store.wal().next_lsn() - before
    };
    for key in 0..30 {
        put(key); // most of the one leaf is records now
    }
    store.checkpoint().unwrap();
    let whole = put(100);
    let changed = put(101);
    assert!(
        changed * 4 < whole,
        "the leaf whole: {whole} bytes, its changes: {changed}"
    );
    store.checkpoint().unwrap();
    let again = put(102);
    assert!(
        again > changed * 4,
        "after a checkpoint, the leaf whole again: {again}"
    );
    let more = put(103);
    drop(tree);
    drop(store);
    vfs.crash(Crash::LoseUnsynced);
    let (store, recovery) = reopen(&vfs);
    assert_eq!(
        recovery.records, 2,
        "the commits after the last checkpoint: {more} bytes"
    );
    let tree = tree_of(&store);
    let keys: Vec<u32> = contents(&tree)
        .into_keys()
        .map(|k| u32::from_be_bytes(k.try_into().unwrap()))
        .collect();
    assert_eq!(
        keys,
        [(0..30).collect::<Vec<_>>(), vec![100, 101, 102, 103]].concat()
    );
    assert_eq!(tree.check().unwrap().entries, 34);
}

#[test]
fn a_new_page_written_out_between_two_changes_is_replayed() {
    // A new page gets its id on the way to the disk, too. The commit after
    // that logs only its changes, made to the page with its id, so the whole
    // page in the log must have the id as well: found by the soak test.
    let vfs = MemVfs::new();
    let store = with_tree(&vfs); // a page of LSN 0 is always logged whole
    store.checkpoint().unwrap();
    let txn = store.begin().unwrap();
    let id = {
        let mut page = txn.pager().allocate(PageType::Raw).unwrap();
        page.body_mut().fill(7); // not zeros: the whole page is big in the log
        page.body_mut()[0] = 1;
        page.id()
    };
    txn.commit().unwrap();
    assert!(store.pager().rewrite(id).unwrap()); // as eviction would
    let txn = store.begin().unwrap();
    txn.pager().write(id).unwrap().body_mut()[1] = 2;
    let before = store.wal().next_lsn();
    txn.commit().unwrap();
    let logged = store.wal().next_lsn() - before;
    assert!(logged < 1000, "its changes only: {logged} bytes");
    drop(store);
    vfs.crash(Crash::LoseUnsynced);
    let (store, recovery) = reopen(&vfs);
    assert_eq!(recovery.records, 2);
    let page = store.pager().read(id).unwrap();
    assert_eq!(page::read_u64(page.bytes(), 8), id, "the id in the page");
    assert_eq!(&page.body()[..3], &[1, 2, 7]);
}

/// A store whose cache [`push_out`] can empty.
fn with_small_cache(vfs: &MemVfs) -> Store {
    let mut options = options();
    options.pager.cache_pages = 8;
    let store = Store::create(vfs_arc(vfs), dir(), options, ring()).unwrap();
    add_page(&store); // a page of LSN 0 is always logged whole
    store.checkpoint().unwrap();
    store
}

fn add_page(store: &Store) -> PageId {
    let txn = store.begin().unwrap();
    let id = {
        let mut page = txn.pager().allocate(PageType::Raw).unwrap();
        page.body_mut().fill(7);
        page.id()
    };
    txn.commit().unwrap();
    id
}

fn change_page(store: &Store, id: PageId, at: usize) {
    let txn = store.begin().unwrap();
    txn.pager().write(id).unwrap().body_mut()[at] = 1;
    txn.commit().unwrap();
}

/// Use other pages, each more than once, until page `id` is not cached.
fn push_out(store: &Store, id: PageId) {
    for _ in 0..100 {
        let other = add_page(store);
        change_page(store, other, 0);
        change_page(store, other, 1);
    }
    assert!(!store.pager().rewrite(id).unwrap(), "it is still cached");
}

/// Every page that a checkpoint would write now.
fn copies<'a>(store: &'a Store, begun: &CheckpointStart) -> Vec<PageCopy<'a>> {
    (0..begun.pages())
        .filter_map(|i| store.pager().checkpoint_copy(begun, i))
        .collect()
}

#[test]
fn a_page_written_between_a_touch_and_its_commit_is_replayed() {
    // A commit may touch a page and change nothing, as re-encryption does,
    // and the page gets the commit's LSN all the same. If a checkpoint writes
    // the page in between, the disk has the version before. Had the cache let
    // go of the newer one, the next change would be logged as a difference to
    // the older one, and recovery, which has both commits, would refuse it.
    let vfs = MemVfs::new();
    let store = with_small_cache(&vfs);
    let id = add_page(&store);
    let begun = store.begin_checkpoint().unwrap();
    change_page(&store, id, 1);
    let copies = copies(&store, &begun);
    assert_eq!(copies.len(), 1, "it is new, so it is written as it is now");
    let txn = store.begin().unwrap();
    drop(txn.pager().write(id).unwrap());
    for copy in copies {
        store.pager().checkpoint_write(copy).unwrap();
    }
    txn.commit().unwrap();
    store.finish_checkpoint(&begun).unwrap();
    push_out(&store, id);
    change_page(&store, id, 2); // read from the disk again
    drop(store);
    vfs.crash(Crash::LoseUnsynced);
    let (store, _) = reopen(&vfs);
    let page = store.pager().read(id).unwrap();
    assert_eq!(&page.body()[..4], &[7, 1, 1, 7]);
}

#[test]
fn a_checkpoint_writes_a_page_whose_last_write_failed() {
    let vfs = MemVfs::new();
    let store = with_small_cache(&vfs);
    let id = add_page(&store);
    store.checkpoint().unwrap();
    // A page of which the disk has a version is left to the log if it changes
    // after the checkpoint began.
    let copied = |failed: bool| {
        let begun = store.begin_checkpoint().unwrap();
        change_page(&store, id, 1);
        let copies = copies(&store, &begun);
        assert_eq!(copies.len(), usize::from(failed));
        for copy in copies {
            store.pager().checkpoint_write(copy).unwrap();
        }
        store.finish_checkpoint(&begun).unwrap();
    };
    change_page(&store, id, 2);
    copied(false);
    // But a failed write may have left half of it there.
    let begun = store.begin_checkpoint().unwrap();
    let copy = copies(&store, &begun).pop().unwrap();
    vfs.set_faults(Faults {
        fail_writes: 1,
        ..Faults::default()
    });
    store.pager().checkpoint_write(copy).unwrap_err();
    copied(true);
    change_page(&store, id, 3);
    copied(false);
}

#[test]
fn a_page_that_cannot_be_repaired_stays_in_the_cache() {
    let vfs = MemVfs::new();
    let store = with_small_cache(&vfs);
    let id = add_page(&store);
    store.checkpoint().unwrap();
    let file = vfs.open(&dir().join(DATA_FILE), OpenMode::Open).unwrap();
    file.write_all_at(&[0xFF; 64], id * 4096 + 512).unwrap();
    vfs.set_faults(Faults {
        fail_writes: 1,
        ..Faults::default()
    });
    store.pager().rewrite(id).unwrap_err();
    // It did not change, but only the cache has a good copy.
    push_out(&store, id);
    assert_eq!(store.pager().read(id).unwrap().body()[0], 7);
}

#[test]
fn a_change_made_to_another_version_of_a_page_is_corruption() {
    let vfs = MemVfs::new();
    let store = with_tree(&vfs);
    let pager = store.pager();
    let id = pager.root(0);
    let err = pager.patch_page(id, 0xDEAD_BEEF, &[], 999).unwrap_err();
    assert!(matches!(err, Error::Corruption(_)), "{err:?}");
    // The version it was made to: the change applies, with the record's LSN.
    let page = pager.read(id).unwrap().bytes().to_vec();
    let mut runs = 100u32.to_le_bytes().to_vec();
    runs.extend_from_slice(&1u32.to_le_bytes());
    runs.push(page[100] ^ 0xFF);
    pager
        .patch_page(id, delta::base_crc(&page), &runs, 999)
        .unwrap();
    let patched = pager.read(id).unwrap().bytes().to_vec();
    assert_eq!(patched[100], page[100] ^ 0xFF);
    assert_eq!(page::lsn(&patched), 999);
}

/// A page that replay makes is checked as a page read from the disk: a reader
/// of the pool takes its type as known (M7 design, step 6, finding 1).
#[test]
fn a_replayed_page_of_an_unknown_type_or_of_another_page_is_corruption() {
    let vfs = MemVfs::new();
    let store = with_tree(&vfs);
    let pager = store.pager();
    let id = pager.root(0);
    let good = pager.read(id).unwrap().bytes().to_vec();
    let mut unknown_type = good.clone();
    unknown_type[4] = 99;
    let mut other_page = good.clone();
    other_page[8..16].copy_from_slice(&(id + 1).to_le_bytes());
    for image in [&unknown_type, &other_page] {
        let err = pager.restore_page(id, image, 999).unwrap_err();
        assert!(
            matches!(&err, Error::Corruption(m) if m.contains("LSN 999")),
            "{err:?}"
        );
        assert_eq!(pager.read(id).unwrap().bytes(), &good[..], "the page stays");
    }
    // A delta that makes the page one of an unknown type: the same.
    let mut runs = 4u32.to_le_bytes().to_vec();
    runs.extend_from_slice(&1u32.to_le_bytes());
    runs.push(99);
    let err = pager
        .patch_page(id, delta::base_crc(&good), &runs, 999)
        .unwrap_err();
    assert!(
        matches!(&err, Error::Corruption(m) if m.contains("LSN 999")),
        "{err:?}"
    );
    assert_eq!(pager.read(id).unwrap().bytes(), &good[..], "the page stays");
}

/// The same through recovery: a log changed on purpose, its checksums written
/// again, with the image of a page of an unknown type. Opening reports damage;
/// before the fix, the next read of the page panicked.
#[test]
fn recovery_refuses_a_page_image_of_an_unknown_type() {
    let vfs = MemVfs::new();
    let store = with_tree(&vfs);
    let id = store.pager().root(0);
    let mut image = store.pager().read(id).unwrap().bytes().to_vec();
    image[4] = 99;
    let meta = store.pager().meta_state();
    let mut payload = vec![COMMIT_FORMAT];
    for value in [meta.page_count, meta.free_head, meta.free_count]
        .into_iter()
        .chain(meta.roots)
    {
        payload.extend_from_slice(&value.to_le_bytes());
    }
    payload.extend_from_slice(&1u32.to_le_bytes());
    payload.extend_from_slice(&id.to_le_bytes());
    payload.push(PAGE_WHOLE);
    let packed = compressed(&image);
    payload.extend_from_slice(&u32::try_from(packed.len()).unwrap().to_le_bytes());
    payload.extend_from_slice(&packed);
    store.wal().commit(KIND_COMMIT, &payload).unwrap();
    drop(store);
    let err = Store::open(vfs_arc(&vfs), dir(), options(), ring()).unwrap_err();
    assert!(
        matches!(&err, Error::Corruption(m) if m.contains("unknown page type 99")),
        "{err:?}"
    );
}

/// Finding 12 of the fuzzing (M7, step 6). The size in bytes overflowed, and in
/// a build without checks the file would have been cut short.
#[test]
fn recovery_refuses_a_commit_that_counts_pages_as_no_file_has_them() {
    // Fewer than the two meta pages: the next new page would become one of them.
    for (count, why) in [
        (MAX_PAGES + 1, "more than a file can have"),
        (FIRST_DATA_PAGE - 1, "fewer than any file has"),
    ] {
        let vfs = MemVfs::new();
        let store = with_tree(&vfs);
        let mut payload = vec![COMMIT_FORMAT];
        for value in [count, 0, 0].into_iter().chain([0; ROOT_SLOTS]) {
            payload.extend_from_slice(&value.to_le_bytes());
        }
        payload.extend_from_slice(&0u32.to_le_bytes());
        store.wal().commit(KIND_COMMIT, &payload).unwrap();
        drop(store);
        let err = Store::open(vfs_arc(&vfs), dir(), options(), ring()).unwrap_err();
        assert!(
            matches!(&err, Error::Corruption(m) if m.contains(why)),
            "{err:?}"
        );
    }
}

/// A commit record with these pages, in which each byte is `fill`.
fn record_of(page_count: u64, pages: &[(PageId, u8)]) -> Vec<u8> {
    let mut payload = vec![COMMIT_FORMAT];
    for value in [page_count, 0, 0].into_iter().chain([0; ROOT_SLOTS]) {
        payload.extend_from_slice(&value.to_le_bytes());
    }
    payload.extend_from_slice(&u32::try_from(pages.len()).unwrap().to_le_bytes());
    for (id, fill) in pages {
        let mut page = vec![0; 4096];
        page[4] = PageType::Raw as u8;
        page[8..16].copy_from_slice(&id.to_le_bytes());
        page[100..200].fill(*fill);
        let packed = compressed(&page);
        payload.extend_from_slice(&id.to_le_bytes());
        payload.push(PAGE_WHOLE);
        payload.extend_from_slice(&u32::try_from(packed.len()).unwrap().to_le_bytes());
        payload.extend_from_slice(&packed);
    }
    payload
}

/// Replay makes each page once, with all of its changes. It is one of the file
/// at that time, but the file can be shorter by now.
#[test]
fn a_page_is_replayed_if_the_file_still_has_it() {
    let replayed = |records: &[Vec<u8>]| {
        let vfs = MemVfs::new();
        let store = create(&vfs);
        for payload in records {
            store.wal().commit(KIND_COMMIT, payload).unwrap();
        }
        drop(store);
        Store::open(vfs_arc(&vfs), dir(), options(), ring()).map(|(store, _)| store)
    };
    let shorter = [
        record_of(10, &[(3, 1), (9, 1)]),
        record_of(10, &[(3, 2), (9, 2)]),
        record_of(4, &[(2, 3)]),
    ];
    let store = replayed(&shorter).unwrap();
    assert_eq!(store.pager().page_count(), 4);
    assert_eq!(store.pager().read(3).unwrap().bytes()[150], 2);
    // It got longer again: that is a new page 9.
    let longer = [&shorter[..], &[record_of(10, &[(9, 4)])]].concat();
    let store = replayed(&longer).unwrap();
    assert_eq!(store.pager().read(9).unwrap().bytes()[150], 4);
    // Page 9 of a file with four pages is damage, whatever comes later.
    let wrong = [record_of(4, &[(9, 1)]), record_of(10, &[(9, 2)])];
    let err = replayed(&wrong).unwrap_err();
    assert!(
        matches!(&err, Error::Corruption(m) if m.contains("page 9 is not a data page")),
        "{err:?}"
    );
}

#[test]
fn replay_holds_only_so_much_of_the_log() {
    let vfs = MemVfs::new();
    let store = create(&vfs);
    let mut redo = Redo::new(store.pager());
    let mut most = 0;
    for lsn in 1..1000 {
        let record = Record {
            lsn,
            kind: KIND_COMMIT,
            payload: record_of(10, &[(2 + lsn % 8, lsn as u8)]),
        };
        redo.add(record, &mut |_, _| false).unwrap();
        most = most.max(redo.held);
        assert_eq!(redo.held == 0, redo.records.is_empty());
    }
    assert!((Redo::MOST / 2..Redo::MOST).contains(&most), "{most}");
}

#[test]
fn replay_reads_and_writes_a_page_once_for_many_changes() {
    let vfs = MemVfs::new();
    let store = with_tree(&vfs);
    let tree = tree_of(&store);
    let mut rng = Rng(9);
    for i in 0..1200u32 {
        let txn = store.begin().unwrap();
        let key = rng.next().to_be_bytes();
        tree.insert(&key, &[i as u8; 60]).unwrap();
        txn.append().unwrap();
    }
    let all = contents(&tree);
    let pages = store.pager().page_count();
    let log = store.wal().next_lsn();
    drop((tree, store));
    let mut small = options();
    small.pager.cache_pages = 10; // far fewer than there are pages
    let (store, recovery) = Store::recover(
        vfs_arc(&vfs),
        dir(),
        DATA_FILE,
        small,
        ring(),
        &mut |_, _| false,
    )
    .unwrap();
    assert!(recovery.records > 1200);
    let stats = store.pager().stats();
    let lots = log / Redo::MOST as u64 + 1;
    assert!(pages > 25 && lots < 8, "{pages} pages, {lots} lots");
    assert!(stats.misses <= pages * lots, "{stats:?}");
    assert!(stats.writes <= pages * lots, "{stats:?}");
    assert!(contents(&tree_of(&store)) == all);
}

#[test]
fn records_of_the_first_format_are_still_read() {
    let image: Vec<u8> = (0..4096u32).map(|i| (i % 7) as u8).collect();
    let packed = compressed(&image);
    let mut payload = vec![WHOLE_PAGES_FORMAT];
    for value in [10u64, 0, 0].into_iter().chain([0; ROOT_SLOTS]) {
        payload.extend_from_slice(&value.to_le_bytes());
    }
    payload.extend_from_slice(&1u32.to_le_bytes());
    payload.extend_from_slice(&5u64.to_le_bytes());
    payload.extend_from_slice(&u32::try_from(packed.len()).unwrap().to_le_bytes());
    payload.extend_from_slice(&packed);
    let record = Record {
        lsn: 77,
        kind: KIND_COMMIT,
        payload,
    };
    let (meta, pages) = split_commit(&record).unwrap();
    assert_eq!(meta.page_count, 10);
    assert_eq!(pages, vec![(5, PageChange::Whole(packed[..].into()))]);
    assert_eq!(unpack_image(&packed, 4096, 77).unwrap(), image);
}

#[test]
fn a_commit_record_ends_with_its_last_page() {
    let mut payload = vec![COMMIT_FORMAT];
    for value in [10u64, 0, 0].into_iter().chain([0; ROOT_SLOTS]) {
        payload.extend_from_slice(&value.to_le_bytes());
    }
    payload.extend_from_slice(&1u32.to_le_bytes());
    payload.extend_from_slice(&5u64.to_le_bytes());
    payload.push(PAGE_DELTA);
    payload.extend_from_slice(&0xABCDu32.to_le_bytes()); // the base's checksum
    let runs: Vec<u8> = [
        &100u32.to_le_bytes()[..],
        &2u32.to_le_bytes()[..],
        &[7u8, 8][..],
    ]
    .concat();
    payload.extend_from_slice(&u32::try_from(runs.len()).unwrap().to_le_bytes());
    payload.extend_from_slice(&runs);
    let record = |payload: Vec<u8>| Record {
        lsn: 77,
        kind: KIND_COMMIT,
        payload,
    };
    let complete = record(payload.clone());
    let (_, pages) = split_commit(&complete).unwrap();
    assert_eq!(
        pages,
        vec![(
            5,
            PageChange::Delta {
                base_crc: 0xABCD,
                runs: runs.into()
            }
        )]
    );
    for extra in [&[0u8][..], &[1u8, 2, 3][..]] {
        let longer = [&payload[..], extra].concat();
        match split_commit(&record(longer)) {
            Err(Error::Corruption(why)) => assert!(why.contains("after its last page"), "{why}"),
            other => panic!("trailing bytes were taken: {other:?}"),
        }
    }
}

#[test]
fn a_power_loss_during_recovery_leaves_a_state_that_was_committed() {
    // First only the program ends, so the end of the log is in the system's
    // cache. The next one makes pages from it, writes some, and then the power
    // fails: the pages must not have got to the disk before the log.
    let key = |i: u32| (i * 7919 % 1000).to_be_bytes().to_vec();
    let small = StoreOptions {
        pager: PagerOptions {
            cache_pages: 12,
            ..options().pager
        },
        ..options()
    };
    let mut lost = 0;
    for seed in 0..80 {
        let vfs = MemVfs::new();
        let store = with_tree(&vfs);
        let tree = tree_of(&store);
        let add = |i: u32, durable: bool| {
            let txn = store.begin().unwrap();
            tree.insert(&key(i), &[i as u8; 150]).unwrap();
            if durable {
                txn.commit().unwrap();
            } else {
                txn.append().unwrap();
            }
        };
        (0..100).for_each(|i| add(i, true));
        store.checkpoint().unwrap();
        (100..220).for_each(|i| add(i, false));
        drop((tree, store));

        vfs.set_faults(Faults {
            stop_after: Some(seed as u32 % 40),
            ..Faults::default()
        });
        let _ = Store::open(vfs_arc(&vfs), dir(), small, ring());
        vfs.set_faults(Faults::default());
        vfs.crash(Crash::Random(seed));

        let (store, _) = reopen(&vfs);
        let tree = tree_of(&store);
        tree.check().unwrap();
        let found = contents(&tree);
        let count = u32::try_from(found.len()).unwrap();
        assert!(count >= 100, "seed {seed}");
        let expected = (0..count).map(|i| (key(i), vec![i as u8; 150])).collect();
        assert!(found == expected, "seed {seed}: not the first {count}");
        lost += u32::from(count < 220);
    }
    assert!(lost > 0, "the power loss never took anything");
}
