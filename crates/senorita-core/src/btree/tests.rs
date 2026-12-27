use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

use super::node::Value;
use super::*;
use crate::pager::page::read_u64;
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

/// Goes along with a check, stops when it is told to, and remembers what it saw.
#[derive(Default)]
struct Seen<'a> {
    keys: Vec<Vec<u8>>,
    pages: HashSet<PageId>,
    /// Pages that came again though no part began there.
    twice: Vec<PageId>,
    stop: Option<&'a mut dyn FnMut() -> bool>,
}

impl Along for Seen<'_> {
    fn page(&mut self, id: PageId, again: bool) -> Result<()> {
        if !self.pages.insert(id) && !again {
            self.twice.push(id);
        }
        Ok(())
    }

    fn entry(&mut self, key: &[u8], _: ValueRef<'_>) -> Result<()> {
        self.keys.push(key.to_vec());
        Ok(())
    }

    fn enough(&mut self, key: &[u8]) -> bool {
        assert_eq!(self.keys.last().map(Vec::as_slice), Some(key));
        self.stop.as_mut().is_some_and(|stop| stop())
    }
}

/// Check the tree in one go, and in parts as small as they get. Both must see
/// the same. It is damage, too, if a page is in the tree twice.
fn checked(tree: &BTree) -> Result<TreeStats> {
    let whole = tree.check();
    let mut always = || true;
    let mut seen = Seen {
        stop: Some(&mut always),
        ..Seen::default()
    };
    let mut after: Option<Vec<u8>> = None;
    let parts = loop {
        match tree.check_part(after.as_deref(), &mut seen) {
            Ok((_, None)) => break Ok(()),
            Ok((_, last)) => {
                assert!(last > after, "every part gets further");
                assert_eq!(last.as_ref(), seen.keys.last());
                after = last;
            }
            Err(e) => break Err(e),
        }
    };
    match (&whole, &parts) {
        (Ok(stats), Ok(())) => {
            assert!(seen.keys.is_sorted());
            assert_eq!(seen.keys.len() as u64, stats.entries);
            if let Some(id) = seen.twice.first() {
                return Err(Error::Corruption(format!("page {id} comes twice")));
            }
            let pages = stats.leaf_pages + stats.internal_pages + stats.overflow_pages;
            assert_eq!(seen.pages.len() as u64, pages);
        }
        (Err(_), Err(_)) => {}
        _ => panic!("at once: {whole:?}, in parts: {parts:?}"),
    }
    let end = tree.pager.page_count();
    assert!(
        seen.pages.iter().all(|&id| id < end),
        "no page that is not there"
    );
    whole
}

#[test]
fn empty_tree() {
    let (_vfs, tree) = new_tree(16);
    assert_eq!(tree.get(b"x").unwrap(), None);
    assert!(!tree.delete(b"x").unwrap());
    assert!(all(&tree).is_empty());
    let stats = checked(&tree).unwrap();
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
    checked(&tree).unwrap();
}

#[test]
fn many_sequential_inserts_split_into_a_deep_tree() {
    let (_vfs, tree) = new_tree(32);
    for i in 0..20_000u32 {
        tree.insert(&i.to_be_bytes(), &[7u8; 40]).unwrap();
    }
    let stats = checked(&tree).unwrap();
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
    let grown = checked(&tree).unwrap();
    assert!(grown.depth > 1);
    for i in 0..5000u32 {
        assert!(tree.delete(&i.to_be_bytes()).unwrap());
    }
    let stats = checked(&tree).unwrap();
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
    let stats = checked(&tree).unwrap();
    assert!(stats.overflow_pages >= 12, "{stats:?}");

    tree.insert(b"big", b"now small").unwrap(); // replacing frees the chain
    assert_eq!(pager.free_count() as usize, stats.overflow_pages as usize);
    assert_eq!(tree.get(b"big").unwrap().unwrap(), b"now small");
    tree.insert(b"big", &big).unwrap(); // reuses the freed pages
    assert_eq!(pager.free_count(), 0);
    assert!(tree.delete(b"big").unwrap());
    assert_eq!(pager.free_count() as usize, stats.overflow_pages as usize);
    assert_eq!(checked(&tree).unwrap().overflow_pages, 0);
}

/// Found by fuzzing (M7 design, step 6): 4 GiB were allocated because a leaf
/// said so, and an allocation that fails ends the process.
#[test]
fn a_wrong_length_of_a_chain_is_damage() {
    let (_vfs, tree) = new_tree(16);
    let big = vec![7; 50_000];
    let first = overflow::write_chain(&tree.pager, tree.root(), &big).unwrap();
    let read = |len: u32| overflow::read_chain(&tree.pager, first, len, None);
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
        let checked = overflow::check_chain(&tree.pager, first, len, &mut |_| Ok(()));
        says(checked, &format!("holds 50000 bytes, the leaf says {len}"));
    }
    let pages = overflow::check_chain(&tree.pager, first, 50_000, &mut |_| Ok(())).unwrap();
    assert_eq!(
        pages,
        50_000usize.div_ceil(4096 - overflow::OVERFLOW_HEADER - 80)
    );
}

#[test]
fn key_size_limit() {
    let (_vfs, tree) = new_tree(16);
    let max = tree.max_key_len();
    assert!(max > 900, "{max}");
    tree.insert(&vec![1u8; max], b"ok").unwrap();
    let err = tree.insert(&vec![1u8; max + 1], b"no").unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)));
    // Many maximum-size keys still split correctly, whether they differ in
    // their first byte or only in the last one: then the nodes above hold them
    // whole.
    for i in 0..200u8 {
        tree.insert(&vec![i; max], &[i; 3000]).unwrap();
        let mut key = vec![7; max];
        key[max - 1] = i;
        tree.insert(&key, &[i; 3000]).unwrap();
    }
    assert!(checked(&tree).unwrap().depth >= 4);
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
                let stats = checked(&tree).unwrap();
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
    assert_eq!(checked(&tree).unwrap().entries, 3000);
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
    let sought = tree.seek(&zero, |_, _| Ok(()));
    assert!(matches!(sought.unwrap_err(), Error::Corruption(_)));
    // So does a walk, which then ends.
    let mut entries = tree.iter().unwrap();
    assert!(matches!(entries.next(), Some(Err(Error::Corruption(_)))));
    assert!(entries.next().is_none());
    assert!(matches!(checked(&tree), Err(Error::Corruption(_))));
}

#[test]
fn seek_finds_the_first_key_from_somewhere_on() {
    let (_vfs, tree) = new_tree(32);
    let mut model = BTreeMap::new();
    for i in (0..6000u32).step_by(3) {
        let key = i.to_be_bytes().to_vec();
        tree.insert(&key, &[7u8; 40]).unwrap();
        model.insert(key, ());
    }
    assert!(checked(&tree).unwrap().leaf_pages > 20); // many leaf boundaries to cross
    let mut rng = Rng(5);
    for _ in 0..3000 {
        let from = u32::try_from(rng.below(6100))
            .unwrap()
            .to_be_bytes()
            .to_vec();
        let want = model.range(from.clone()..).next().map(|(k, ())| k.clone());
        let got = tree
            .seek(&from, |key, value| {
                assert_eq!(value, ValueRef::Inline(&[7; 40]));
                Ok(key.to_vec())
            })
            .unwrap();
        assert_eq!(got, want, "{from:?}..");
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
    assert_eq!(checked(&tree).unwrap().entries, 4000);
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
            // In each group of keys a long beginning is the same, and with it
            // the separators are long. How long: anything, or (every other
            // seed) short in one group and the longest in the next, so that a
            // borrowed separator can be too long for its new place.
            let group = rng.below(80);
            let len = match (seed % 2, group % 2) {
                (0, _) => group * 7919 % (longest as u64 - 8),
                (_, 0) => group % 8,
                _ => longest as u64 - 8,
            };
            let mut key = format!("{group:02}").into_bytes();
            key.extend(std::iter::repeat_n(b'k', usize::try_from(len).unwrap()));
            key.extend(format!("{:06}", rng.below(1_000_000)).into_bytes());
            let value = n.to_le_bytes().to_vec();
            tree.insert(&key, &value).unwrap();
            model.insert(key, value);
        }
        checked(&tree).unwrap();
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
        assert_eq!(checked(&tree).unwrap().depth, 3);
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
        assert_eq!(checked(&tree).unwrap().depth, 4, "the root split");
        let found: Vec<Vec<u8>> = all(&tree).into_iter().map(|(k, _)| k).collect();
        assert_eq!(found, model);
    }
}

// --- the review of the tree (M7 design, step 8) ----------------------------------

/// How often the random tests below run: `SENORITA_TEST_SEEDS`, or `usual`.
fn seeds(usual: u64) -> u64 {
    std::env::var("SENORITA_TEST_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(usual)
}

fn number(rng: &mut Rng, below: usize) -> usize {
    usize::try_from(rng.below(below as u64)).unwrap()
}

/// The leaves, from the first one on.
fn leaves(tree: &BTree) -> Vec<PageId> {
    let mut id = tree.descend(To::First, None).unwrap().id();
    let mut ids = Vec::new();
    while id != 0 {
        ids.push(id);
        let page = tree.leaf(id).unwrap();
        id = Cells::new(page.body(), id).unwrap().link();
    }
    ids
}

/// The bytes that the cells of leaf `id` take.
fn used(tree: &BTree, id: PageId) -> usize {
    let page = tree.leaf(id).unwrap();
    let cells = Cells::new(page.body(), id).unwrap();
    cells.packed_size(PageType::BTreeLeaf).unwrap() - NODE_HEADER
}

/// How full the leaves are, in percent.
fn fullness(tree: &BTree) -> usize {
    let ids = leaves(tree);
    let bytes: usize = ids.iter().map(|&id| used(tree, id)).sum();
    100 * bytes / ((tree.body_size() - NODE_HEADER) * ids.len())
}

/// The body of a page.
fn body(tree: &BTree, id: PageId) -> Vec<u8> {
    tree.pager.read(id).unwrap().body().to_vec()
}

fn says(result: Result<impl std::fmt::Debug>, what: &str) {
    match result {
        Err(Error::Corruption(said)) => assert!(said.contains(what), "{said}"),
        other => panic!("{what}: {other:?}"),
    }
}

#[test]
fn keys_in_order_fill_their_pages() {
    // A split in the middle leaves a page half empty, and keys that come in
    // order never fill the half that they leave behind.
    let ends: Vec<u32> = (0..100).map(|i| i * 1_000_000).collect();
    let with_ends = |run: Vec<u32>| ends.iter().copied().chain(run).collect::<Vec<u32>>();
    let mut shuffled: Vec<u32> = (0..12_000).collect();
    let mut rng = Rng(3);
    for i in (1..shuffled.len()).rev() {
        shuffled.swap(i, number(&mut rng, i + 1));
    }
    // An index of a field with few values: one run for each value, all of
    // them growing at the same time.
    let runs = |down: bool| {
        (0..400)
            .flat_map(|n| (0..30).map(move |run| (run, if down { 400 - n } else { n })))
            .map(|(run, n)| run * 1_000_000 + n)
            .collect::<Vec<u32>>()
    };
    for (name, keys, full) in [
        ("up", (0..12_000).collect(), 92..=95),
        ("down", (0..12_000).rev().collect(), 92..=95),
        (
            "up between others",
            with_ends((50_000_001..50_012_000).collect()),
            90..=95,
        ),
        (
            "down between others",
            with_ends((50_000_001..50_012_000).rev().collect()),
            87..=95,
        ),
        ("many runs up", runs(false), 80..=95),
        ("many runs down", runs(true), 80..=95),
        ("in no order", shuffled, 62..=80),
    ] {
        let (_vfs, tree) = new_tree(64);
        for key in &keys {
            assert!(!tree.insert(&key.to_be_bytes(), &[7; 40]).unwrap());
        }
        let stats = checked(&tree).unwrap();
        assert_eq!(stats.entries as usize, keys.len(), "{name}");
        let percent = fullness(&tree);
        assert!(full.contains(&percent), "{name}: {percent}% full");
        // A node above holds about 250 separators of 4 bytes.
        assert!(
            stats.internal_pages <= 1 + stats.leaf_pages.div_ceil(100),
            "{name}: {stats:?}"
        );
    }
}

#[test]
fn a_separator_is_as_short_as_it_can_be() {
    for (left, right, between) in [
        ("apple", "banana", "b"),
        ("banana", "bandana", "band"),
        ("ban", "banana", "bana"),
        ("a", "a\0", "a\0"),
        ("", "x", "x"),
        ("k1-aaaaaaaaaaaaaaa", "k2-aaaaaaaaaaaaaaa", "k2"),
    ] {
        let found = separator(left.as_bytes(), right.as_bytes());
        assert_eq!(found, between.as_bytes(), "{left:?} {right:?}");
    }
    let mut rng = Rng(3);
    for _ in 0..2000 {
        let [left, right] = [(); 2].map(|()| -> Vec<u8> {
            let len = rng.below(6);
            (0..len).map(|_| rng.below(3) as u8).collect()
        });
        if left < right {
            let between = separator(&left, &right);
            assert!(left.as_slice() < between && between <= right.as_slice());
            let shorter = &right[..between.len() - 1];
            assert!(shorter <= left.as_slice(), "{left:?} {right:?}");
        }
    }
    // The nodes above hold so little of long keys that two levels are enough.
    let (_vfs, tree) = new_tree(16);
    for i in 0..2000 {
        let key = format!("{i:05}{}", "x".repeat(300));
        tree.insert(key.as_bytes(), b"v").unwrap();
    }
    let stats = checked(&tree).unwrap();
    assert_eq!((stats.depth, stats.entries), (2, 2000), "{stats:?}");
}

#[test]
fn where_a_node_is_split() {
    let cells = [100; 17];
    let up = |new| Some((Run::Up, new));
    let down = |new| Some((Run::Down, new));
    // In the middle, unless keys come in order.
    assert_eq!(split_point(&cells, 1600, 0, None), Some(8));
    assert_eq!(split_point(&cells, 1600, 1, None), Some(8));
    // Behind a run, a page stays full to 15/16. The page with the new cell, at
    // its end, is the one that the next key goes to.
    assert_eq!(split_point(&cells, 1600, 0, up(16)), Some(15));
    assert_eq!(split_point(&cells, 1600, 0, up(7)), Some(8));
    assert_eq!(split_point(&cells, 1600, 0, down(0)), Some(2));
    assert_eq!(split_point(&cells, 1600, 0, down(9)), Some(9));
    // Of an internal node, the cell at the split goes up.
    assert_eq!(split_point(&cells, 1600, 1, up(16)), Some(15));
    assert_eq!(split_point(&cells, 1600, 1, down(0)), Some(1));
    // A run that begins at the first cell, or at the last one, leaves nothing
    // behind that a page could be filled with.
    assert_eq!(split_point(&[900, 900], 1600, 0, up(0)), Some(1));
    assert_eq!(split_point(&[900, 900], 1600, 0, down(1)), Some(1));
    assert_eq!(split_point(&[1550, 200], 1600, 0, up(1)), Some(1));
    // Cells of a size that no write makes.
    assert_eq!(split_point(&[10, 1700, 10], 1600, 0, None), None);
    assert_eq!(split_point(&[900, 900], 1600, 1, None), None);
    assert_eq!(split_point(&[900], 1600, 0, up(0)), None);
    assert_eq!(split_point(&[], 1600, 0, None), None);

    // Whatever is written has a split, with a cell on either side.
    let mut rng = Rng(11);
    for _ in 0..20_000 {
        let (room, largest) = (4000, 1 + number(&mut rng, 1000));
        let mut sizes = Vec::new();
        while sizes.iter().sum::<usize>() <= room {
            sizes.push(1 + number(&mut rng, largest));
        }
        let new = number(&mut rng, sizes.len());
        let run = match rng.below(3) {
            0 => up(new),
            1 => down(new),
            _ => None,
        };
        let inner = number(&mut rng, 2);
        let at = split_point(&sizes, room, inner, run).unwrap();
        let (left, right) = (&sizes[..at], &sizes[at + inner..]);
        for half in [left, right] {
            assert!(!half.is_empty() && half.iter().sum::<usize>() <= room);
        }
    }
}

#[test]
fn what_counts_as_a_run() {
    let run = |at, seen, edges, len| New { at, seen, edges }.run(len);
    let (up, down) = (Some(Run::Up), Some(Run::Down));
    // At the outer ends of the tree, one key is enough.
    assert_eq!(run(99, None, (false, true), 100), up);
    assert_eq!(run(98, None, (false, true), 100), None);
    assert_eq!(run(0, None, (true, false), 100), down);
    assert_eq!(run(1, None, (true, false), 100), None);
    assert_eq!(run(99, None, (true, false), 100), None);
    assert_eq!(run(0, None, (false, true), 100), None);
    // Anywhere else, a quarter of the cells.
    let middle = (false, false);
    assert_eq!(run(50, Some((Run::Up, 25)), middle, 100), up);
    assert_eq!(run(50, Some((Run::Up, 24)), middle, 100), None);
    assert_eq!(run(50, Some((Run::Down, 25)), middle, 100), down);
    assert_eq!(run(50, Some((Run::Down, 24)), middle, 100), None);
    assert_eq!(run(50, None, middle, 100), None);
}

#[test]
fn a_split_tells_the_page_of_the_new_cell_about_the_run() {
    let (_vfs, tree) = new_tree(16);
    // Ten cells, of which the first four go left. The cell at the split goes to
    // the parent if they are those of an internal node (`up`).
    for (new, up, place) in [
        (0, 0, Some((0, 0))),
        (3, 0, Some((0, 3))),
        (4, 0, Some((1, 0))),
        (9, 0, Some((1, 5))),
        (3, 1, Some((0, 3))),
        (4, 1, None),
        (5, 1, Some((1, 0))),
        (9, 1, Some((1, 4))),
    ] {
        let node = Node::Leaf {
            entries: Vec::new(),
            prev: 0,
            next: 0,
        };
        let pages = [(); 2].map(|()| tree.allocate(&node).unwrap());
        let cell = New {
            at: new,
            seen: Some((Run::Up, 7)),
            edges: (false, false),
        };
        let halves = (pages[0], pages[1]);
        tree.note_split(halves, (4, up), &cell).unwrap();
        for (which, id) in pages.into_iter().enumerate() {
            let body = body(&tree, id);
            let cells = Cells::new(&body, id).unwrap();
            let runs: Vec<usize> = (0..12)
                .filter(|&i| matches!(cells.run(i), Some((Run::Up, 8))))
                .collect();
            let want = place.filter(|&(page, _)| page == which);
            let want: Vec<usize> = want.map(|(_, at)| at + 1).into_iter().collect();
            assert_eq!(runs, want, "cell {new}, page {which}, up {up}");
        }
    }
}

#[test]
fn a_run_of_inserts_makes_the_same_tree_as_one_by_one() {
    let mut in_runs = 0;
    for seed in 0..seeds(12) {
        let [(_v, one), (_w, many)] = [new_tree(64), new_tree(64)];
        let mut rng = Rng(seed);
        // Keys that are long and begin alike make a tree of many levels.
        let (prefix, steps, most) = match seed % 3 {
            0 => (vec![b'k'; one.max_key_len() / 2], 20, 60),
            _ => (Vec::new(), 60, 300),
        };
        for step in 0..steps {
            // Keys close together or far apart, most often in order. Some come twice, or
            // are in the tree already. A few values need a chain.
            let (from, apart) = (rng.below(20_000), 1 + rng.below(400));
            let mut entries: Vec<(Vec<u8>, Vec<u8>)> = (0..rng.below(most))
                .map(|_| {
                    let place = from + rng.below(most) * apart;
                    let key = [&prefix[..], &place.to_be_bytes()].concat();
                    let len = match rng.below(60) {
                        0 => 1000 + number(&mut rng, 9000),
                        _ => number(&mut rng, 100),
                    };
                    (key, rng.bytes(len))
                })
                .collect();
            if rng.below(5) != 0 {
                entries.sort_by(|a, b| a.0.cmp(&b.0));
            }
            for (key, value) in &entries {
                one.insert(key, value).unwrap();
            }
            let pairs: Vec<(&[u8], &[u8])> =
                entries.iter().map(|(k, v)| (&k[..], &v[..])).collect();
            let mut rest = pairs.as_slice();
            while !rest.is_empty() {
                let done = many.insert_run(rest).unwrap();
                in_runs += done - 1;
                rest = &rest[done..];
            }
            let pages = leaves(&one);
            assert_eq!(pages, leaves(&many), "seed {seed} step {step}");
            for id in pages {
                assert!(body(&one, id) == body(&many, id), "seed {seed} step {step}");
            }
        }
        assert_eq!(all(&one), all(&many));
        assert_eq!(checked(&one).unwrap(), checked(&many).unwrap());
    }
    assert!(in_runs > 0);
}

#[test]
fn a_run_of_inserts_looks_for_each_leaf_once() {
    let (_vfs, tree) = new_tree(64);
    let keys: Vec<[u8; 4]> = (0..10_000u32).map(u32::to_be_bytes).collect();
    let insert = |keys: &[[u8; 4]], value: &[u8]| {
        let pairs: Vec<(&[u8], &[u8])> = keys.iter().map(|k| (&k[..], value)).collect();
        let (mut rest, mut calls) = (pairs.as_slice(), 0);
        while !rest.is_empty() {
            rest = &rest[tree.insert_run(rest).unwrap()..];
            calls += 1;
        }
        calls
    };
    // Every tenth key, in many leaves, and then those between them. A leaf takes a call
    // for the keys before its last one, another for those behind that, and one for each
    // split.
    let (some, others): (Vec<_>, Vec<_>) = (0..10_000).partition(|n| n % 10 == 0);
    for (numbers, value) in [(some, &[7; 400][..]), (others, &[7])] {
        let numbers: Vec<_> = numbers.iter().map(|&n: &usize| keys[n]).collect();
        let calls = insert(&numbers, value);
        let leaves = leaves(&tree).len();
        assert!(calls <= 3 * leaves, "{calls} calls for {leaves} leaves");
    }
    assert_eq!(checked(&tree).unwrap().entries, 10_000);
}

#[test]
fn a_run_of_inserts_ends_at_the_next_leaf() {
    // Long keys that begin alike make a tree of several levels, so the next leaf can hang
    // on another node.
    let key = |n: u32| [&[b'k'; 900][..], &n.to_be_bytes()].concat();
    let (_vfs, tree) = new_tree(64);
    let mut numbers = BTreeSet::new();
    let mut rng = Rng(3);
    while numbers.len() < 600 {
        let n = u32::try_from(rng.below(1000)).unwrap() * 100;
        tree.insert(&key(n), b"").unwrap();
        numbers.insert(n);
    }
    for id in leaves(&tree) {
        let body = body(&tree, id);
        let cells = Cells::new(&body, id).unwrap();
        let last = cells.leaf_key(cells.len() - 1).unwrap();
        let last = u32::from_be_bytes(*last.last_chunk().unwrap());
        // Two keys behind the last one of the leaf, and one that belongs in the next.
        let Some(&next) = numbers.range(last + 1..).next() else {
            continue;
        };
        let more = [last + 1, last + 2, next + 1];
        let keys = more.map(key);
        let entries = keys.each_ref().map(|key| (&key[..], &b""[..]));
        let mut rest = &entries[..];
        while !rest.is_empty() {
            let done = tree.insert_run(rest).unwrap();
            assert!(done < 3, "the leaf after {last}");
            rest = &rest[done..];
        }
        numbers.extend(more);
    }
    let keys: Vec<_> = numbers.into_iter().map(|n| (key(n), Vec::new())).collect();
    assert!(all(&tree) == keys);
    assert_eq!(checked(&tree).unwrap().entries, keys.len() as u64);
}

#[test]
fn a_run_of_inserts_ends_where_it_has_to() {
    let (_vfs, tree) = new_tree(16);
    assert_eq!(tree.insert_run(&[]).unwrap(), 0);
    tree.insert(b"c", b"0").unwrap();
    let long = vec![b'x'; tree.max_key_len() + 1];
    let large = vec![1; 5000];
    let entries: [(&[u8], &[u8]); 8] = [
        (b"a", b"1"),
        (b"b", b"2"),
        (b"c", b"3"), // is there: only the first one of a call replaces another
        (b"d", b"4"),
        (b"d", b"5"), // twice
        (b"b", b"6"), // back
        (b"e", &large),
        (&long, b"7"),
    ];
    let mut rest = &entries[..];
    let mut runs = Vec::new();
    while rest.len() > 1 {
        let done = tree.insert_run(rest).unwrap();
        runs.push(done);
        rest = &rest[done..];
    }
    assert_eq!(runs, [2, 2, 1, 1, 1]);
    let too_long = tree.insert_run(rest);
    assert!(
        matches!(too_long, Err(Error::InvalidArgument(_))),
        "{too_long:?}"
    );
    let want: [(&[u8], &[u8]); 5] = [
        (b"a", b"1"),
        (b"b", b"6"),
        (b"c", b"3"),
        (b"d", b"5"),
        (b"e", &large),
    ];
    let want = want.map(|(key, value)| (key.to_vec(), value.to_vec()));
    assert_eq!(all(&tree), want);
}

#[test]
fn a_run_of_deletes_matches_deleting_one_by_one() {
    let (seeds, mut shortened) = (seeds(12), 0);
    for seed in 0..seeds {
        let (_vfs, tree) = new_tree(64);
        let in_page = tree.pager.body_size() - overflow::OVERFLOW_HEADER;
        let mut rng = Rng(seed);
        // Each value, and whether it is in an overflow chain.
        let mut model = BTreeMap::new();
        for n in 0..1500u32 {
            let key = (n * 2).to_be_bytes().to_vec();
            let large = rng.below(25) == 0;
            let len = if large {
                1500 + number(&mut rng, 30_000)
            } else {
                number(&mut rng, 120)
            };
            let value = rng.bytes(len);
            tree.insert(&key, &value).unwrap();
            model.insert(key, (value, large));
        }
        let leaf_of = |key: &[u8]| tree.descend(To::Key(key), None).unwrap().id();
        while !model.is_empty() {
            // Some keys after one another; now and then one that is not there.
            let (first, most) = (number(&mut rng, 3000), 1 + number(&mut rng, 200));
            let keys: Vec<Vec<u8>> = (first..3000)
                .filter(|n| n % 2 == 0 || rng.below(60) == 0)
                .take(most)
                .map(|n| u32::try_from(n).unwrap().to_be_bytes().to_vec())
                .collect();
            let places: Vec<PageId> = keys.iter().map(|key| leaf_of(key)).collect();
            // The first pages of a long chain go, and then the others.
            let pages = 1 + number(&mut rng, 6);
            let long = |(value, large): &(Vec<u8>, bool)| *large && value.len() > pages * in_page;
            match tree.delete_run(&keys, pages, 0xAB).unwrap() {
                Deleted::Shorter => {
                    let first = model.get_mut(&keys[0]).expect("it was there");
                    assert!(long(first));
                    first.0.drain(..pages * in_page);
                    first.0[0] = 0xAB;
                    shortened += 1;
                }
                Deleted::Keys(gone) => {
                    let removed: Vec<(Vec<u8>, bool)> = keys[..gone]
                        .iter()
                        .map(|key| model.remove(key).expect("it was there"))
                        .collect();
                    // It stopped for a reason, and never went on past one.
                    assert!(!removed.iter().any(long));
                    assert!(removed.iter().rev().skip(1).all(|(_, large)| !large));
                    assert!(places[..gone].windows(2).all(|pair| pair[0] == pair[1]));
                    if let Some(next) = keys.get(gone) {
                        assert!(
                            model.get(next).is_none_or(long)
                                || removed.last().is_some_and(|(_, large)| *large)
                                || places[gone] != places[gone - 1],
                            "seed {seed}: {gone} of {} were deleted",
                            keys.len()
                        );
                    }
                }
            }
            if rng.below(10) == 0 {
                let entries = model
                    .iter()
                    .map(|(key, (value, _))| (key.clone(), value.clone()));
                assert_eq!(all(&tree), entries.collect::<Vec<_>>());
                let stats = checked(&tree).unwrap();
                assert_eq!(stats.entries as usize, model.len());
                let chains = model.values().filter(|(_, large)| *large);
                let pages: usize = chains.map(|(value, _)| value.len().div_ceil(in_page)).sum();
                assert_eq!(stats.overflow_pages as usize, pages, "what went is free");
            }
        }
        let stats = checked(&tree).unwrap();
        assert_eq!(
            (stats.depth, stats.entries, stats.overflow_pages),
            (1, 0, 0)
        );
        let nothing = tree.delete_run::<&[u8]>(&[], 1, 0).unwrap();
        assert_eq!(nothing, Deleted::Keys(0));
    }
    assert!(shortened > 20 * seeds, "{shortened} with {seeds} seeds");
}

#[test]
fn a_long_value_whose_chain_ends_too_early_can_be_deleted() {
    let (_vfs, tree) = new_tree(64);
    tree.insert(b"key", &[7; 50_000]).unwrap();
    let pages = |tree: &BTree| {
        let leaf = tree.leaf(tree.root()).unwrap();
        let cells = Cells::new(leaf.body(), leaf.id()).unwrap();
        let (_, mut next) = cells.leaf_cell(0).unwrap().chain.unwrap();
        let mut ids = Vec::new();
        while next != 0 {
            ids.push(next);
            next = read_u64(tree.pager.read(next).unwrap().body(), 0);
        }
        ids
    };
    let ids = pages(&tree);
    assert!(ids.len() > 10);
    // The chain has only five pages, whatever the leaf says.
    tree.pager.write(ids[4]).unwrap().body_mut()[..8].fill(0);
    assert_eq!(pages(&tree), ids[..5]);
    let free = tree.pager.free_count();
    for left in [3, 1] {
        let gone = tree.delete_run(&[b"key"], 2, 0xAB).unwrap();
        assert_eq!(gone, Deleted::Shorter);
        assert_eq!(pages(&tree).len(), left);
    }
    let gone = tree.delete_run(&[b"key"], 2, 0xAB).unwrap();
    assert_eq!(gone, Deleted::Keys(1));
    assert_eq!(tree.pager.free_count(), free + 5);
    assert_eq!(tree.check().unwrap().entries, 0);
}

#[test]
fn a_leaf_that_takes_its_neighbours_cells_keeps_its_own_where_they_are() {
    // Leaves of whole pages, then one of them loses cell after cell until the
    // rest fits into its neighbour: the one after it, or the one before it if
    // it is the last.
    for last in [false, true] {
        let (_vfs, tree) = new_tree(64);
        for i in 0..400u32 {
            tree.insert(&i.to_be_bytes(), &[7; 40]).unwrap();
        }
        let ids = leaves(&tree);
        assert!(ids.len() > 4);
        let (going, taking) = if last {
            (ids.len() - 1, ids.len() - 2)
        } else {
            (1, 2)
        };
        let keys: Vec<Vec<u8>> = {
            let page = tree.leaf(ids[going]).unwrap();
            let cells = Cells::new(page.body(), ids[going]).unwrap();
            (0..cells.len())
                .map(|i| cells.leaf_key(i).unwrap().to_vec())
                .collect()
        };
        let before = body(&tree, ids[taking]);
        let start = usize::from(u16::from_le_bytes([before[2], before[3]]));
        let mut left = keys.len();
        for key in &keys {
            assert!(tree.delete(key).unwrap());
            left -= 1;
            if leaves(&tree).len() < ids.len() {
                break;
            }
        }
        assert!(left > 0, "it did not become empty first");
        let mut stay = ids.clone();
        stay.remove(going);
        assert_eq!(leaves(&tree), stay, "last: {last}");
        let after = body(&tree, ids[taking]);
        assert_eq!(after[start..], before[start..], "last: {last}");
        assert_ne!(after[..start], before[..start]);
        checked(&tree).unwrap();
        for key in &keys[keys.len() - left..] {
            assert_eq!(tree.get(key).unwrap().unwrap(), [7; 40]);
        }
    }
}

#[test]
fn a_walk_can_pass_over_keys() {
    let (_vfs, tree) = new_tree(32);
    let mut model = BTreeMap::new();
    for i in (0..6000u32).step_by(3) {
        let key = i.to_be_bytes().to_vec();
        tree.insert(&key, &[7; 40]).unwrap();
        model.insert(key, ());
    }
    let key_of = |n: u64| u32::try_from(n).unwrap().to_be_bytes().to_vec();
    let mut rng = Rng(8);
    for round in 0..600 {
        let reverse = round % 2 == 1;
        let (lo, hi) = {
            let (a, b) = (rng.below(6100), rng.below(6100));
            (key_of(a.min(b)), key_of(a.max(b)))
        };
        let mut walk = tree
            .walk(Bound::Included(&lo), Bound::Excluded(&hi), reverse)
            .unwrap();
        // What is still to come.
        let mut rest: Vec<Vec<u8>> = if lo < hi {
            model.range(lo..hi).map(|(key, ())| key.clone()).collect()
        } else {
            Vec::new()
        };
        if reverse {
            rest.reverse();
        }
        let mut rest = rest.into_iter().peekable();
        loop {
            for _ in 0..rng.below(200) {
                let there = walk.advance().unwrap();
                assert_eq!(there.then(|| walk.entry().0.to_vec()), rest.next());
                if !there {
                    break;
                }
            }
            let Some(next) = rest.peek() else {
                assert!(!walk.advance().unwrap());
                break;
            };
            // Somewhere ahead, a key that is there or not, itself included or
            // not. A look at another key in between changes nothing.
            let ahead = u64::from(u32::from_be_bytes(next[..].try_into().unwrap()));
            let to = key_of(if reverse {
                ahead - rng.below(ahead + 1).min(700)
            } else {
                ahead + rng.below(700)
            });
            walk.seek(&key_of(rng.below(6100)), |_, _| Ok(())).unwrap();
            let with = rng.below(2) == 0;
            let passed = |key: &Vec<u8>| {
                let before = if reverse { *key > to } else { *key < to };
                before || (*key == to && !with)
            };
            while rest.next_if(passed).is_some() {}
            walk.skip_to(if with {
                Bound::Included(to)
            } else {
                Bound::Excluded(to)
            })
            .unwrap();
        }
    }
}

/// A tree of three leaves or more, whose nodes a test then damages.
fn small_tree() -> (MemVfs, BTree, Vec<PageId>) {
    let (vfs, tree) = new_tree(64);
    for i in 0..300u32 {
        tree.insert(&i.to_be_bytes(), &[7; 40]).unwrap();
    }
    assert_eq!(checked(&tree).unwrap().depth, 2);
    let ids = leaves(&tree);
    assert!(ids.len() > 3);
    (vfs, tree, ids)
}

#[test]
fn a_node_that_is_its_own_child_is_damage() {
    // The check went round until the stack was full, which ends the process.
    for pointer in [0, usize::MAX] {
        let (_vfs, tree, _) = small_tree();
        let root = tree.root();
        // Nothing but the pointers says that something is wrong.
        let empty = tree
            .allocate(&Node::Leaf {
                entries: Vec::new(),
                prev: 0,
                next: 0,
            })
            .unwrap();
        let (child, rightmost) = if pointer == 0 {
            (root, empty)
        } else {
            (empty, root)
        };
        let node = Node::Internal {
            entries: vec![(b"m".to_vec(), child)],
            rightmost,
        };
        tree.store(root, &node).unwrap();
        says(checked(&tree), "");
        let key: &[u8] = if pointer == 0 { b"a" } else { b"z" };
        says(tree.get(key), "deeper than 64 levels");
        says(tree.insert(key, b""), "deeper than 64 levels");
        says(tree.delete(key), "deeper than 64 levels");
        let reverse = pointer != 0;
        let walk = tree.range(Bound::Unbounded, Bound::Unbounded, reverse);
        says(walk.map(|_| ()), "deeper than 64 levels");
        says(tree.destroy(), "");
    }
    // The first leaf of this one is too deep. Nothing else is wrong before it.
    let (_vfs, tree) = new_tree(256);
    let mut top = tree.root();
    for level in 0..=MAX_DEPTH as u8 {
        let node = Node::Internal {
            entries: vec![(vec![level + 1], top)],
            rightmost: top,
        };
        top = tree.allocate(&node).unwrap();
    }
    let tree = BTree::open(Arc::clone(&tree.pager), top).unwrap();
    says(checked(&tree), "deeper than 64 levels");
}

#[test]
fn wrong_links_between_leaves_are_damage() {
    let (_vfs, tree, ids) = small_tree();
    let good = checked(&tree).unwrap();
    assert_eq!(good.leaf_pages as usize, ids.len());
    let link = |id, prev, next| node::set_links(tree.write(id).unwrap().body_mut(), prev, next);
    let last = ids.len() - 1;
    for (leaf, prev, next, right) in [
        (1, Some(ids[2]), None, (Some(ids[0]), None)),
        (1, None, Some(ids[3]), (None, Some(ids[2]))),
        (1, None, Some(0), (None, Some(ids[2]))),
        (0, Some(ids[last]), None, (Some(0), None)),
        (last, None, Some(ids[0]), (None, Some(0))),
    ] {
        link(ids[leaf], prev, next);
        says(checked(&tree), "leaf");
        link(ids[leaf], right.0, right.1);
        assert_eq!(checked(&tree).unwrap(), good);
    }
}

#[test]
fn a_walk_never_goes_back() {
    // Whoever goes on after the last key would go round for ever.
    let (_vfs, tree, ids) = small_tree();
    let walked = |reverse: bool| {
        let mut keys = Vec::new();
        for entry in tree
            .range(Bound::Unbounded, Bound::Unbounded, reverse)
            .unwrap()
        {
            match entry {
                Ok((key, _)) => keys.push(key),
                Err(Error::Corruption(said)) => return (keys, Some(said)),
                Err(other) => panic!("{other}"),
            }
        }
        (keys, None)
    };
    let (up, None) = walked(false) else {
        panic!("it is whole")
    };
    assert_eq!(up.len(), 300);
    let sorted = |keys: &[Vec<u8>]| keys.windows(2).all(|pair| pair[0] < pair[1]);
    // The leaves are a ring.
    let last = ids[ids.len() - 1];
    node::set_links(tree.write(last).unwrap().body_mut(), None, Some(ids[0]));
    node::set_links(tree.write(ids[0]).unwrap().body_mut(), Some(last), None);
    for reverse in [false, true] {
        let (mut keys, said) = walked(reverse);
        if reverse {
            keys.reverse();
        }
        assert_eq!(keys, up, "all that is there, once");
        assert!(said.unwrap().contains(node::UNSORTED));
    }
    // A leaf names itself, and is empty.
    let (_vfs, tree, ids) = small_tree();
    tree.store(
        ids[1],
        &Node::Leaf {
            entries: Vec::new(),
            prev: ids[1],
            next: ids[1],
        },
    )
    .unwrap();
    for reverse in [false, true] {
        let entries = tree.range(Bound::Unbounded, Bound::Unbounded, reverse);
        let last = entries.unwrap().last().unwrap();
        says(last, "leaf chain loops");
    }
    let gap = {
        let page = tree.leaf(ids[0]).unwrap();
        let cells = Cells::new(page.body(), ids[0]).unwrap();
        cells.leaf_key(cells.len() - 1).unwrap().to_vec()
    };
    says(
        tree.seek(&[&gap[..], &[0]].concat(), |_, _| Ok(())),
        "leaf chain loops",
    );
    // Two keys changed places in one leaf.
    let (_vfs, tree, ids) = small_tree();
    let mut page = tree.write(ids[1]).unwrap();
    page.body_mut()[NODE_HEADER..NODE_HEADER + 4].rotate_left(2);
    drop(page);
    for reverse in [false, true] {
        let entries = tree.range(Bound::Unbounded, Bound::Unbounded, reverse);
        let mut keys = Vec::new();
        let said = entries.unwrap().find_map(|entry| match entry {
            Ok((key, _)) => {
                keys.push(key);
                None
            }
            Err(said) => Some(said),
        });
        says(Err::<(), _>(said.unwrap()), node::UNSORTED);
        if reverse {
            keys.reverse();
        }
        assert!(sorted(&keys));
    }
}

#[test]
fn a_link_to_a_page_of_another_kind_changes_nothing_there() {
    let (_vfs, tree, ids) = small_tree();
    let root = tree.root();
    node::set_links(tree.write(ids[0]).unwrap().body_mut(), None, Some(root));
    let before = body(&tree, root);
    // Keys for the first leaf, until it must be split.
    let refused = (0..200u32).find_map(|i| {
        let key = [&0u32.to_be_bytes()[..], &i.to_be_bytes()].concat();
        tree.insert(&key, &[2; 40]).err()
    });
    says(Err::<(), _>(refused.unwrap()), "points at non-leaf page");
    assert_eq!(body(&tree, root), before);
}

#[test]
fn siblings_that_are_one_page_are_not_merged() {
    let (_vfs, tree, ids) = small_tree();
    let root = tree.root();
    node::set_child(tree.write(root).unwrap().body_mut(), 1, ids[0], root).unwrap();
    let refused = (0..300u32).find_map(|i| tree.delete(&i.to_be_bytes()).err());
    says(
        Err::<(), _>(refused.unwrap()),
        "are not two nodes of one level",
    );
}

#[test]
fn a_key_too_long_for_the_nodes_above_is_damage() {
    // A node above can hold a separator that takes the whole page, though no
    // write puts any there. A second one does not fit beside it, and a node
    // with two cannot be split.
    let (_vfs, tree) = new_tree(64);
    let empty = |prev, next| Node::Leaf {
        entries: Vec::new(),
        prev,
        next,
    };
    let first = tree.allocate(&empty(0, 0)).unwrap();
    let second = tree.allocate(&empty(first, 0)).unwrap();
    tree.relink(first, None, Some(second)).unwrap();
    let node = Node::Internal {
        entries: vec![(vec![b'm'; tree.body_size() - 60], first)],
        rightmost: second,
    };
    tree.store(tree.root(), &node).unwrap();
    checked(&tree).unwrap();
    // Keys for the first leaf that differ only at their end, until it must be
    // split.
    let refused = (0..100u32).find_map(|i| {
        let key = [&[b'a'; 100][..], &i.to_be_bytes()].concat();
        tree.insert(&key, &[2; 40]).err()
    });
    says(
        Err::<(), _>(refused.unwrap()),
        "larger than any that is written",
    );
}

/// Change something in a page of `tree`, as no write would.
fn damage(tree: &BTree, rng: &mut Rng) {
    let first = crate::pager::FIRST_DATA_PAGE;
    let any = |rng: &mut Rng| first + rng.below(tree.pager.page_count() - first);
    let (id, other) = (any(rng), any(rng));
    let copy = body(tree, other);
    let copied = tree.pager.read(other).unwrap().page_type();
    let mut page = tree.pager.write(id).unwrap();
    let kind = page.page_type();
    let len = page.body().len();
    match rng.below(8) {
        0 => {
            for _ in 0..=rng.below(8) {
                page.body_mut()[number(rng, len)] = rng.next().to_le_bytes()[0];
            }
        }
        // The header and the first slots.
        1 | 2 => page.body_mut()[number(rng, 64)] = rng.next().to_le_bytes()[0],
        3 => {
            page.body_mut().copy_from_slice(&copy);
            page.set_page_type(copied);
        }
        4 | 5 if kind == PageType::BTreeInternal => {
            let pointers = Cells::new(page.body(), id).map_or(1, |cells| cells.len() + 1);
            let i = number(rng, pointers);
            let _ = node::set_child(page.body_mut(), i, other, id);
        }
        4 => node::set_links(page.body_mut(), Some(other), None),
        5 => node::set_links(page.body_mut(), None, Some(other)),
        6 => {
            // Two cells change places, or one is there twice.
            let (a, b) = (number(rng, 6), number(rng, 6));
            let slot = |i: usize| NODE_HEADER + i * SLOT;
            let moved: [u8; 2] = page.body()[slot(a)..][..2].try_into().unwrap();
            page.body_mut()[slot(b)..][..2].copy_from_slice(&moved);
        }
        _ => page.set_page_type(
            [
                PageType::BTreeLeaf,
                PageType::BTreeInternal,
                PageType::Overflow,
                PageType::Free,
            ][number(rng, 4)],
        ),
    }
}

/// Pages have checksums, so damage is rare. Whatever it is: there is an answer
/// or an error, never a panic, a loop without an end or a full stack.
#[test]
fn damage_gives_an_answer_or_an_error() {
    let mut refused = 0;
    for seed in 0..seeds(400) {
        let (_vfs, mut tree) = new_tree(256);
        let mut rng = Rng(seed);
        // Two groups of keys: short ones, and long ones that differ only at
        // their end, of which a few hundred make a tree of three levels.
        let key = |rng: &mut Rng| {
            let n = rng.below(400);
            let len = if n.is_multiple_of(2) { 850 } else { 2 };
            let mut key = vec![b'k'; len];
            key.extend(format!("{n:03}").into_bytes());
            key
        };
        for _ in 0..250 {
            let key = key(&mut rng);
            let len = if rng.below(12) == 0 {
                5000
            } else {
                number(&mut rng, 300)
            };
            tree.insert(&key, &vec![1; len]).unwrap();
        }
        assert!(checked(&tree).unwrap().depth >= 3);
        for _ in 0..=rng.below(3) {
            damage(&tree, &mut rng);
        }
        let mut done = |result: Result<()>| match result {
            Ok(()) => {}
            Err(Error::Corruption(_)) => refused += 1,
            Err(other) => panic!("seed {seed}: {other}"),
        };
        done(checked(&tree).map(|_| ()));
        for _ in 0..80 {
            let (a, b) = (key(&mut rng), key(&mut rng));
            done(match rng.below(12) {
                0..=3 => {
                    let len = if rng.below(12) == 0 {
                        5000
                    } else {
                        number(&mut rng, 300)
                    };
                    tree.insert(&a, &vec![2; len]).map(|_| ())
                }
                4..=6 => tree.delete(&a).map(|_| ()),
                7 => tree.delete_run(&[a, b], 1, 2).map(|_| ()),
                8 => tree.get(&a).map(|_| ()),
                9 => tree.seek(&a, |_, _| Ok(())).map(|_| ()),
                10 => {
                    let reverse = rng.below(2) == 0;
                    let walk = tree.range(Bound::Included(&a), Bound::Unbounded, reverse);
                    walk.and_then(|mut entries| entries.try_for_each(|entry| entry.map(|_| ())))
                }
                _ => {
                    let from = (rng.below(2) == 0).then_some(a);
                    let limit = 10 + rng.below(30);
                    tree.move_leaf(from.as_deref(), limit, &mut 0, &mut || false)
                        .map(|_| ())
                }
            });
        }
        done(checked(&tree).map(|_| ()));
        done(tree.destroy());
    }
    assert!(refused > 100, "most of the damage was seen: {refused}");
}

#[test]
fn a_check_goes_on_in_a_tree_that_changed_meanwhile() {
    for seed in 0..seeds(20) {
        let (_vfs, tree) = new_tree(512);
        let mut rng = Rng(seed);
        // Some entries stay as they are, and others come and go around them.
        let key = |number: u64, stays: bool| {
            let mut key = number.to_be_bytes().to_vec();
            key.push(u8::from(stays));
            key
        };
        let value = |rng: &mut Rng| {
            let len = if rng.below(20) == 0 {
                9000
            } else {
                rng.below(300)
            };
            rng.bytes(len as usize)
        };
        let mut stays = Vec::new();
        for i in 0..400 {
            stays.push(key(i * 1000, true));
            tree.insert(&stays[i as usize], &value(&mut rng)).unwrap();
        }
        let mut others: Vec<Vec<u8>> = Vec::new();
        let mut stopping = Rng(seed + 1000);
        let mut stop = || stopping.below(3) == 0;
        let mut seen = Seen {
            stop: Some(&mut stop),
            ..Seen::default()
        };
        let mut after = None;
        let mut parts = 0;
        loop {
            (_, after) = tree.check_part(after.as_deref(), &mut seen).unwrap();
            parts += 1;
            if after.is_none() {
                break;
            }
            // Many come at one place, so that leaves split, or many go.
            let place = rng.below(400_000);
            for _ in 0..rng.below(40) {
                let key = key(place + rng.below(3000), false);
                tree.insert(&key, &value(&mut rng)).unwrap();
                others.push(key);
            }
            if rng.below(2) == 0 {
                for _ in 0..rng.below(1 + others.len() as u64) {
                    let at = rng.below(others.len() as u64) as usize;
                    tree.delete(&others.swap_remove(at)).unwrap();
                }
            }
        }
        assert!(parts > 5, "{parts}");
        assert!(seen.keys.is_sorted_by(|a, b| a < b), "no key comes twice");
        let seen: Vec<_> = seen.keys.into_iter().filter(|key| key[8] == 1).collect();
        assert!(seen == stays, "seed {seed}");
        checked(&tree).unwrap();
    }
}

#[test]
fn a_chain_that_two_values_share_comes_by_twice() {
    let (_vfs, tree, ids) = small_tree();
    for i in [3u32, 200] {
        tree.insert(&i.to_be_bytes(), &[i as u8; 20_000]).unwrap();
    }
    checked(&tree).unwrap();
    // Point the second value to the pages of the first one.
    let mut chain = None;
    for id in leaves(&tree) {
        let Node::Leaf {
            mut entries,
            prev,
            next,
        } = tree.load(id).unwrap()
        else {
            panic!("a leaf");
        };
        for (_, value) in &mut entries {
            if let Value::Overflow { first, .. } = value {
                *first = *chain.get_or_insert(*first);
            }
        }
        tree.store(
            id,
            &Node::Leaf {
                entries,
                prev,
                next,
            },
        )
        .unwrap();
    }
    assert!(!ids.is_empty());
    let stats = tree.check().unwrap(); // its structure is fine
    assert!(stats.overflow_pages > 0);
    let mut seen = Seen::default();
    tree.check_part(None, &mut seen).unwrap();
    assert_eq!(seen.twice.len() as u64, stats.overflow_pages / 2);
}
