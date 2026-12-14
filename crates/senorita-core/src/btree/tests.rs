use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

use super::*;
use crate::pager::{Pager, PagerOptions};
use crate::vfs::{Crash, MemVfs};

fn pager_on(vfs: &MemVfs, cache_pages: usize) -> Arc<Pager> {
    Arc::new(
        Pager::create(
            vfs,
            Path::new("t.sdb"),
            PagerOptions {
                page_size: 4096,
                cache_pages,
            },
        )
        .unwrap(),
    )
}

fn new_tree(cache_pages: usize) -> (MemVfs, BTree) {
    let vfs = MemVfs::new();
    let tree = BTree::create(pager_on(&vfs, cache_pages)).unwrap();
    (vfs, tree)
}

fn all(tree: &BTree) -> Vec<(Vec<u8>, Vec<u8>)> {
    tree.iter().unwrap().collect::<Result<_>>().unwrap()
}

/// splitmix64, so the random tests are reproducible.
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

    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next() as u8).collect()
    }
}

#[test]
fn empty_tree() {
    let (_vfs, tree) = new_tree(16);
    assert_eq!(tree.get(b"x").unwrap(), None);
    assert!(!tree.delete(b"x").unwrap());
    assert!(all(&tree).is_empty());
    let stats = tree.check().unwrap();
    assert_eq!((stats.depth, stats.entries, stats.leaf_pages), (1, 0, 1));
}

#[test]
fn insert_get_replace_delete() {
    let (_vfs, tree) = new_tree(16);
    assert!(!tree.insert(b"b", b"2").unwrap());
    assert!(!tree.insert(b"a", b"1").unwrap());
    assert!(!tree.insert(b"", b"empty key").unwrap());
    assert!(tree.insert(b"a", b"one").unwrap());
    assert_eq!(tree.get(b"a").unwrap().unwrap(), b"one");
    assert_eq!(tree.get(b"").unwrap().unwrap(), b"empty key");
    assert!(tree.delete(b"b").unwrap());
    assert_eq!(
        all(&tree),
        vec![
            (b"".to_vec(), b"empty key".to_vec()),
            (b"a".to_vec(), b"one".to_vec())
        ]
    );
    tree.check().unwrap();
}

#[test]
fn many_sequential_inserts_split_into_a_deep_tree() {
    let (_vfs, tree) = new_tree(32);
    for i in 0..20_000u32 {
        tree.insert(&i.to_be_bytes(), &[7u8; 40]).unwrap();
    }
    let stats = tree.check().unwrap();
    assert_eq!(stats.entries, 20_000);
    assert!(stats.depth >= 3, "{stats:?}");
    for i in (0..20_000u32).step_by(997) {
        assert_eq!(tree.get(&i.to_be_bytes()).unwrap().unwrap(), [7u8; 40]);
    }
    let keys: Vec<u32> = all(&tree)
        .into_iter()
        .map(|(k, _)| u32::from_be_bytes(k.try_into().unwrap()))
        .collect();
    assert!(keys.windows(2).all(|w| w[0] < w[1]));
    assert_eq!(keys.len(), 20_000);
}

#[test]
fn deleting_everything_collapses_to_one_leaf_and_frees_pages() {
    let (_vfs, tree) = new_tree(32);
    let pager = Arc::clone(&tree.pager);
    for i in 0..5000u32 {
        tree.insert(&i.to_be_bytes(), &[1u8; 60]).unwrap();
    }
    let grown = tree.check().unwrap();
    assert!(grown.depth > 1);
    for i in 0..5000u32 {
        assert!(tree.delete(&i.to_be_bytes()).unwrap());
    }
    let stats = tree.check().unwrap();
    assert_eq!((stats.depth, stats.entries, stats.leaf_pages), (1, 0, 1));
    assert_eq!(
        pager.free_count() + 1, // + the root
        pager.page_count() - crate::pager::FIRST_DATA_PAGE,
        "every page except the root returns to the free list"
    );
}

#[test]
fn large_values_use_overflow_chains_and_are_freed() {
    let (_vfs, tree) = new_tree(16);
    let pager = Arc::clone(&tree.pager);
    let big: Vec<u8> = (0..50_000u32).map(|i| (i % 251) as u8).collect();
    tree.insert(b"big", &big).unwrap();
    tree.insert(b"small", b"x").unwrap();
    assert_eq!(tree.get(b"big").unwrap().unwrap(), big);
    let stats = tree.check().unwrap();
    assert!(stats.overflow_pages >= 12, "{stats:?}");

    tree.insert(b"big", b"now small").unwrap(); // replacing frees the chain
    assert_eq!(pager.free_count() as usize, stats.overflow_pages as usize);
    assert_eq!(tree.get(b"big").unwrap().unwrap(), b"now small");
    tree.insert(b"big", &big).unwrap(); // reuses the freed pages
    assert_eq!(pager.free_count(), 0);
    assert!(tree.delete(b"big").unwrap());
    assert_eq!(pager.free_count() as usize, stats.overflow_pages as usize);
    assert_eq!(tree.check().unwrap().overflow_pages, 0);
}

#[test]
fn key_size_limit() {
    let (_vfs, tree) = new_tree(16);
    let max = tree.max_key_len();
    assert!(max > 900, "{max}");
    tree.insert(&vec![1u8; max], b"ok").unwrap();
    let err = tree.insert(&vec![1u8; max + 1], b"no").unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)));
    // Many maximum-size keys still split correctly.
    for i in 0..200u8 {
        let mut key = vec![i; max];
        key[0] = i;
        tree.insert(&key, &[i; 3000]).unwrap();
    }
    tree.check().unwrap();
}

#[test]
fn ranges_match_btreemap_in_both_directions() {
    let (_vfs, tree) = new_tree(32);
    let mut model = BTreeMap::new();
    for i in (0..3000u32).step_by(3) {
        let key = i.to_be_bytes().to_vec();
        tree.insert(&key, &key).unwrap();
        model.insert(key.clone(), key);
    }
    let points: Vec<Vec<u8>> = [0u32, 1, 2, 3, 1500, 1501, 2997, 2998, 5000]
        .iter()
        .map(|i| i.to_be_bytes().to_vec())
        .collect();
    let bounds = |p: &Vec<u8>| {
        [
            Bound::Included(p.clone()),
            Bound::Excluded(p.clone()),
            Bound::Unbounded,
        ]
    };
    for a in &points {
        for b in &points {
            for lo in bounds(a) {
                for hi in bounds(b) {
                    if let (
                        Bound::Included(l) | Bound::Excluded(l),
                        Bound::Included(h) | Bound::Excluded(h),
                    ) = (&lo, &hi)
                        && (l > h
                            || (l == h
                                && matches!((&lo, &hi), (Bound::Excluded(_), Bound::Excluded(_)))))
                    {
                        continue; // BTreeMap panics on these empty ranges
                    }
                    let expected: Vec<_> = model
                        .range((lo.clone(), hi.clone()))
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect();
                    for reverse in [false, true] {
                        let got: Vec<_> = tree
                            .range(
                                lo.as_ref().map(Vec::as_slice),
                                hi.as_ref().map(Vec::as_slice),
                                reverse,
                            )
                            .unwrap()
                            .collect::<Result<_>>()
                            .unwrap();
                        let mut want = expected.clone();
                        if reverse {
                            want.reverse();
                        }
                        assert_eq!(got, want, "{lo:?}..{hi:?} reverse={reverse}");
                    }
                }
            }
        }
    }
}

#[test]
fn random_operations_match_a_btreemap() {
    // SENORITA_TEST_SEEDS=500 runs a much longer search for bugs.
    let seeds: u64 = std::env::var("SENORITA_TEST_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(12);
    for seed in 0..seeds {
        let (_vfs, tree) = new_tree(24);
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        let mut rng = Rng(seed);
        for step in 0..4000 {
            let key = {
                // A small key space, so replaces and deletes hit existing keys.
                let n = rng.below(1500);
                let mut key = format!("k{n:05}").into_bytes();
                key.extend(
                    rng.bytes(usize::try_from(n % 7).unwrap())
                        .iter()
                        .map(|_| b'x'),
                );
                key
            };
            match rng.below(10) {
                0..=5 => {
                    let len = match rng.below(20) {
                        0 => 3000 + usize::try_from(rng.below(20_000)).unwrap(), // overflow
                        _ => usize::try_from(rng.below(200)).unwrap(),
                    };
                    let value = rng.bytes(len);
                    let replaced = tree.insert(&key, &value).unwrap();
                    assert_eq!(replaced, model.insert(key, value).is_some());
                }
                6..=8 => {
                    assert_eq!(tree.delete(&key).unwrap(), model.remove(&key).is_some());
                }
                _ => {
                    assert_eq!(tree.get(&key).unwrap().as_ref(), model.get(&key));
                }
            }
            if step % 500 == 499 {
                let stats = tree.check().unwrap();
                assert_eq!(
                    stats.entries as usize,
                    model.len(),
                    "seed {seed} step {step}"
                );
            }
        }
        let expected: Vec<_> = model.into_iter().collect();
        assert_eq!(all(&tree), expected, "seed {seed}");
    }
}

#[test]
fn tree_survives_flush_reopen_and_crash() {
    let vfs = MemVfs::new();
    let pager = pager_on(&vfs, 32);
    let tree = BTree::create(Arc::clone(&pager)).unwrap();
    let root = tree.root();
    for i in 0..3000u32 {
        tree.insert(&i.to_be_bytes(), &i.to_le_bytes().repeat(10))
            .unwrap();
    }
    pager.set_root(0, root);
    pager.flush().unwrap();
    drop(tree);
    drop(pager);
    vfs.crash(Crash::Random(7));

    let pager = Arc::new(Pager::open(&vfs, Path::new("t.sdb"), PagerOptions::default()).unwrap());
    let tree = BTree::open(Arc::clone(&pager), pager.root(0)).unwrap();
    assert_eq!(tree.check().unwrap().entries, 3000);
    assert_eq!(
        tree.get(&1234u32.to_be_bytes()).unwrap().unwrap(),
        1234u32.to_le_bytes().repeat(10)
    );
}

#[test]
fn open_rejects_a_non_tree_page() {
    let (_vfs, tree) = new_tree(16);
    let page = tree.pager.allocate(PageType::Raw).unwrap().id();
    let err = BTree::open(Arc::clone(&tree.pager), page).unwrap_err();
    assert!(matches!(err, Error::Corruption(_)));
}

#[test]
fn destroy_frees_every_page() {
    let (_vfs, tree) = new_tree(32);
    let pager = Arc::clone(&tree.pager);
    for i in 0..2000u32 {
        tree.insert(&i.to_be_bytes(), &[3u8; 100]).unwrap();
    }
    tree.insert(b"big", &[9u8; 30_000]).unwrap();
    tree.destroy().unwrap();
    assert_eq!(
        pager.free_count(),
        pager.page_count() - crate::pager::FIRST_DATA_PAGE
    );
}

#[test]
fn corrupt_node_is_reported_not_panicked() {
    let (_vfs, tree) = new_tree(16);
    for i in 0..10u32 {
        tree.insert(&i.to_be_bytes(), b"v").unwrap();
    }
    {
        let mut page = tree.pager.write(tree.root()).unwrap();
        page.body_mut()[NODE_HEADER] = 0xFF; // first slot offset -> out of bounds
        page.body_mut()[NODE_HEADER + 1] = 0xFF;
    }
    // Point reads check the cells they visit; the search for key 0 visits cell 0.
    let zero = 0u32.to_be_bytes();
    assert!(matches!(tree.get(&zero).unwrap_err(), Error::Corruption(_)));
    assert!(matches!(
        tree.first_in(&zero, &zero).unwrap_err(),
        Error::Corruption(_)
    ));
    // Range reads decode whole leaves.
    assert!(matches!(tree.iter().err(), Some(Error::Corruption(_))));
}

#[test]
fn first_in_finds_the_first_key_of_a_closed_range() {
    let (_vfs, tree) = new_tree(32);
    let mut model = BTreeMap::new();
    for i in (0..6000u32).step_by(3) {
        let key = i.to_be_bytes().to_vec();
        tree.insert(&key, &[7u8; 40]).unwrap();
        model.insert(key, ());
    }
    assert!(tree.check().unwrap().leaf_pages > 20); // many leaf boundaries to cross
    let mut rng = Rng(5);
    for _ in 0..3000 {
        let from = u32::try_from(rng.below(6100))
            .unwrap()
            .to_be_bytes()
            .to_vec();
        let to = u32::try_from(rng.below(6100))
            .unwrap()
            .to_be_bytes()
            .to_vec();
        let want = model
            .range(from.clone()..)
            .next()
            .map(|(k, ())| k.clone())
            .filter(|k| *k <= to);
        let got = tree.first_in(&from, &to).unwrap().map(|(key, value)| {
            assert_eq!(tree.read_raw(value).unwrap(), [7u8; 40]);
            key
        });
        assert_eq!(got, want, "{from:?}..={to:?}");
    }
}

#[test]
fn concurrent_readers_with_a_writer() {
    let (_vfs, tree) = new_tree(64);
    for i in 0..2000u32 {
        tree.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
    }
    std::thread::scope(|s| {
        for _ in 0..4 {
            s.spawn(|| {
                for i in (0..2000u32).step_by(7) {
                    assert_eq!(
                        tree.get(&i.to_be_bytes()).unwrap().unwrap(),
                        i.to_be_bytes()
                    );
                }
                assert!(tree.iter().unwrap().count() >= 2000);
            });
        }
        s.spawn(|| {
            for i in 2000..4000u32 {
                tree.insert(&i.to_be_bytes(), &i.to_be_bytes()).unwrap();
            }
        });
    });
    assert_eq!(tree.check().unwrap().entries, 4000);
}
