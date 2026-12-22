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

/// Found by fuzzing (M7 design, step 6): 4 GiB were allocated because a leaf
/// said so, and an allocation that fails ends the process.
#[test]
fn a_wrong_length_of_a_chain_is_damage() {
    let (_vfs, tree) = new_tree(16);
    let big = vec![7; 50_000];
    let first = overflow::write_chain(&tree.pager, tree.root(), &big).unwrap();
    let read = |len: u32| overflow::read_chain(&tree.pager, first, len);
    assert_eq!(read(50_000).unwrap(), big);
    for (len, why) in [
        (u32::MAX, "its chain holds 4294967295 bytes"),
        (50_001, "holds 50000 bytes"),
        (49_999, "more than the 49999 bytes"),
        (0, "more than the 0 bytes"),
    ] {
        match read(len) {
            Err(Error::Corruption(said)) => assert!(said.contains(why), "{len}: {said}"),
            other => panic!("{len}: {:?}", other.map(|data| data.len())),
        }
    }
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

#[test]
fn deletes_keep_every_inner_node_whole() {
    // Long keys, so an inner node holds only a few: a merge below can leave
    // one with a single child, next to a sibling too full to merge with.
    let seeds: u64 = std::env::var("SENORITA_TEST_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(12);
    for seed in 0..seeds {
        let (_vfs, tree) = new_tree(256);
        let mut rng = Rng(seed);
        let longest = tree.max_key_len();
        let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for n in 0..600u64 {
            let mut key = format!("{:08}", rng.below(100_000_000)).into_bytes();
            // Any length, or (every other seed) short and longest keys mixed,
            // so that a borrowed separator can be too long for its new place.
            let len = match (seed % 2, rng.below(2)) {
                (0, _) => rng.below(longest as u64 - 8),
                (_, 0) => rng.below(8),
                _ => longest as u64 - 8,
            };
            key.extend(std::iter::repeat_n(b'k', usize::try_from(len).unwrap()));
            let value = n.to_le_bytes().to_vec();
            tree.insert(&key, &value).unwrap();
            model.insert(key, value);
        }
        tree.check().unwrap();
        let mut keys: Vec<Vec<u8>> = model.keys().cloned().collect();
        // Delete in a random order, checking the whole tree each time.
        while !keys.is_empty() {
            let key = keys.swap_remove(usize::try_from(rng.below(keys.len() as u64)).unwrap());
            assert!(tree.delete(&key).unwrap());
            model.remove(&key);
            let stats = tree
                .check()
                .unwrap_or_else(|e| panic!("seed {seed}, {} keys left: {e}", model.len()));
            assert_eq!(stats.entries as usize, model.len());
        }
    }
}

/// A tree of depth 3, built by hand: inner nodes under the root, each with its
/// leaves, each with its keys. Separators are the first keys to their right.
fn build(tree: &BTree, layout: &[Vec<Vec<Vec<u8>>>]) {
    let leaf = |keys: &[Vec<u8>], prev, next| Node::Leaf {
        entries: keys
            .iter()
            .map(|k| (k.clone(), Value::Inline(k[..6].to_vec())))
            .collect(),
        prev,
        next,
    };
    let leaves: Vec<&Vec<Vec<u8>>> = layout.iter().flatten().collect();
    let ids: Vec<PageId> = leaves
        .iter()
        .map(|keys| tree.allocate(&leaf(keys, 0, 0)).unwrap())
        .collect();
    for (i, keys) in leaves.iter().enumerate() {
        let prev = if i == 0 { 0 } else { ids[i - 1] };
        let next = ids.get(i + 1).copied().unwrap_or(0);
        tree.store(ids[i], &leaf(keys, prev, next)).unwrap();
    }
    let inner = |children: &[(Vec<u8>, PageId)]| Node::Internal {
        entries: children
            .windows(2)
            .map(|pair| (pair[1].0.clone(), pair[0].1))
            .collect(),
        rightmost: children[children.len() - 1].1,
    };
    let mut ids = ids.into_iter();
    let mut tops = Vec::new();
    for node in layout {
        let children: Vec<_> = node
            .iter()
            .map(|keys| (keys[0].clone(), ids.next().unwrap()))
            .collect();
        tops.push((
            node[0][0].clone(),
            tree.allocate(&inner(&children)).unwrap(),
        ));
    }
    tree.store(tree.root(), &inner(&tops)).unwrap();
}

/// Keys in order, short or of the longest kind, for [`build`].
struct Keys {
    n: usize,
    longest: usize,
}

impl Keys {
    fn key(&mut self, long: bool) -> Vec<u8> {
        self.n += 1;
        let mut key = format!("{:06}", self.n).into_bytes();
        if long {
            key.resize(self.longest, b'x');
        }
        key
    }

    /// A leaf of two keys.
    fn leaf(&mut self, first_long: bool) -> Vec<Vec<u8>> {
        vec![self.key(first_long), self.key(false)]
    }

    /// An inner node whose separators are long or short as `longs` says.
    fn inner(&mut self, first_long: bool, longs: &[bool]) -> Vec<Vec<Vec<u8>>> {
        let mut leaves = vec![self.leaf(first_long)];
        leaves.extend(longs.iter().map(|&long| self.leaf(long)));
        leaves
    }
}

#[test]
fn a_lonely_inner_node_borrows_even_if_its_parent_must_split() {
    // Too rare to come up at random. Under the root, `c` loses its only
    // separator when its two leaves merge, and cannot merge with its
    // neighbour `s`, which is full: it takes a child of `s`. A separator of
    // `s` goes up to replace a short one, so the root does not fit any more.
    // An inner node holds four separators of the longest kind and a short one.
    for borrow_from_right in [true, false] {
        let (_vfs, tree) = new_tree(256);
        let mut keys = Keys {
            n: 0,
            longest: tree.max_key_len(),
        };
        // `s` is full, and the separator that goes up from it is long.
        let longs: &[bool] = if borrow_from_right {
            &[true, true, true, true, false]
        } else {
            &[false, true, true, true, true]
        };
        let mut layout = vec![keys.inner(false, &[false])];
        if borrow_from_right {
            // a, b, d, e, c and s: the root's separator before `s` is short.
            for _ in 0..4 {
                layout.push(keys.inner(true, &[false]));
            }
            layout.push(keys.inner(false, longs));
        } else {
            // a, b, d, e, s and c: the one before `c` is short.
            for _ in 0..3 {
                layout.push(keys.inner(true, &[false]));
            }
            layout.push(keys.inner(true, longs));
            layout.push(keys.inner(false, &[false]));
        }
        build(&tree, &layout);
        assert_eq!(tree.check().unwrap().depth, 3);
        let mut model: Vec<Vec<u8>> = layout.iter().flatten().flatten().cloned().collect();
        // A key of `c` goes, so its two leaves merge.
        let c = if borrow_from_right {
            layout.len() - 2
        } else {
            layout.len() - 1
        };
        let gone = layout[c][1][1].clone();
        assert!(tree.delete(&gone).unwrap());
        model.retain(|k| *k != gone);
        assert_eq!(tree.check().unwrap().depth, 4, "the root split");
        let found: Vec<Vec<u8>> = all(&tree).into_iter().map(|(k, _)| k).collect();
        assert_eq!(found, model);
    }
}
