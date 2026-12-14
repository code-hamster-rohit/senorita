use std::collections::{BTreeMap, HashSet};
use std::ops::Bound;
use std::path::Path;
use std::sync::Arc;

use super::*;
use crate::pager::{Pager, PagerOptions};
use crate::vfs::MemVfs;

fn new_tree() -> (MemVfs, VersionedTree) {
    let vfs = MemVfs::new();
    let pager = Pager::create(
        &vfs,
        Path::new("t.sdb"),
        PagerOptions {
            page_size: 4096,
            cache_pages: 256,
        },
    )
    .unwrap();
    let tree = VersionedTree::create(Arc::new(pager)).unwrap();
    (vfs, tree)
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

    /// Short keys over an alphabet with the bytes escaping cares about.
    fn key(&mut self) -> Vec<u8> {
        let alphabet = [0x00, 0x01, 0xFF, b'a', b'b'];
        (0..self.below(4))
            .map(|_| alphabet[self.below(5) as usize])
            .collect()
    }
}

/// Every key of up to `max_len` bytes over `alphabet`.
fn all_keys(alphabet: &[u8], max_len: usize) -> Vec<Vec<u8>> {
    let mut keys = vec![Vec::new()];
    let mut last = vec![Vec::new()];
    for _ in 0..max_len {
        last = last
            .iter()
            .flat_map(|k: &Vec<u8>| {
                alphabet.iter().map(move |&b| {
                    let mut next = k.clone();
                    next.push(b);
                    next
                })
            })
            .collect();
        keys.extend(last.iter().cloned());
    }
    keys
}

#[test]
fn escaping_keeps_order_and_is_prefix_free() {
    let keys = all_keys(&[0x00, 0x01, 0xFF, b'a'], 4);
    let escaped: Vec<Vec<u8>> = keys.iter().map(|k| escape(k)).collect();
    for (a, ea) in keys.iter().zip(&escaped) {
        assert_eq!(unescape(ea).unwrap(), *a);
        assert_eq!(escaped_len(a), ea.len());
        for (b, eb) in keys.iter().zip(&escaped) {
            assert_eq!(a.cmp(b), ea.cmp(eb), "{a:?} vs {b:?}");
            if a != b {
                assert!(
                    !eb.starts_with(ea),
                    "{a:?} is a prefix of {b:?} once escaped"
                );
                // So the version suffix never changes the order between keys.
                for (ta, tb) in [(0, Ts::MAX), (Ts::MAX, 0), (1, 2)] {
                    assert_eq!(
                        version_key(ea, ta).cmp(&version_key(eb, tb)),
                        a.cmp(b),
                        "{a:?}@{ta} vs {b:?}@{tb}"
                    );
                }
            }
        }
    }
}

#[test]
fn unescape_rejects_damaged_keys() {
    for bad in [
        &b""[..],
        b"a",
        b"\x00",
        b"a\x00\x02",
        b"\x00\x01a",
        b"\x00\xFF",
    ] {
        assert!(
            matches!(unescape(bad), Err(Error::Corruption(_))),
            "{bad:?}"
        );
    }
    assert!(split_version(b"\x00\x01").is_err()); // no room for a suffix
    assert!(split_version(&[b'a'; 12]).is_err()); // no terminator
}

#[test]
fn versions_sort_newest_first_and_split_back() {
    let e = escape(b"key");
    assert!(version_key(&e, 9) < version_key(&e, 3));
    assert!(version_key(&e, Ts::MAX) < version_key(&e, 0));
    let stored = version_key(&e, 7);
    assert_eq!(split_version(&stored).unwrap(), (e.as_slice(), 7));
    assert_eq!(stored.len(), stored_len(b"key"));
}

#[test]
fn garbage_rule_keeps_what_the_oldest_snapshot_reads() {
    let v = |ts| Version {
        ts,
        tombstone: false,
    };
    let t = |ts| Version {
        ts,
        tombstone: true,
    };
    assert_eq!(garbage_from(&[], 5), 0);
    // Everything newer than the oldest snapshot stays.
    assert_eq!(garbage_from(&[v(9), v(7)], 5), 2);
    // The newest version at or before it stays; older ones go.
    assert_eq!(garbage_from(&[v(9), v(4), v(2), t(1)], 5), 2);
    assert_eq!(garbage_from(&[v(5), v(2)], 5), 1);
    // A tombstone nobody reads past removes the whole key...
    assert_eq!(garbage_from(&[t(4), v(2)], 5), 0);
    // ...but stays while a newer version needs it to hide older ones.
    assert_eq!(garbage_from(&[v(9), t(4), v(2)], 5), 2);
}

#[test]
fn reads_at_every_timestamp_match_a_model() {
    type Model = BTreeMap<Vec<u8>, Vec<(Ts, Option<Vec<u8>>)>>;
    let as_of = |model: &Model, ts: Ts| -> BTreeMap<Vec<u8>, Vec<u8>> {
        model
            .iter()
            .filter_map(|(key, versions)| {
                let (_, value) = versions.iter().rev().find(|(t, _)| *t <= ts)?;
                Some((key.clone(), value.clone()?))
            })
            .collect()
    };
    for seed in 0..4 {
        let mut rng = Rng(seed);
        let (_vfs, tree) = new_tree();
        let mut model = Model::new();
        let commits = 60;
        for ts in 1..=commits {
            let mut written = HashSet::new();
            for _ in 0..=rng.below(6) {
                let key = rng.key();
                if !written.insert(key.clone()) {
                    continue;
                }
                if rng.below(4) == 0 {
                    tree.put_tombstone(&key, ts).unwrap();
                    model.entry(key).or_default().push((ts, None));
                } else {
                    // Some values are long enough for an overflow chain.
                    let len = if rng.below(15) == 0 {
                        6000
                    } else {
                        rng.below(40)
                    };
                    let value = rng.bytes(usize::try_from(len).unwrap());
                    tree.put(&key, ts, &value).unwrap();
                    model.entry(key).or_default().push((ts, Some(value)));
                }
            }
        }
        tree.btree().check().unwrap();
        let collect =
            |scan: Scan<'_>| -> Vec<(Vec<u8>, Vec<u8>)> { scan.collect::<Result<_>>().unwrap() };
        for ts in 0..=commits {
            let want = as_of(&model, ts);
            let all: Vec<_> = want.clone().into_iter().collect();
            assert_eq!(collect(tree.scan(None, None, false, ts).unwrap()), all);
            let mut back = collect(tree.scan(None, None, true, ts).unwrap());
            back.reverse();
            assert_eq!(back, all, "seed {seed} ts {ts}: reverse scan");
            assert_eq!(tree.count(ts).unwrap(), want.len() as u64);
            for key in model.keys() {
                assert_eq!(tree.get(key, ts).unwrap().as_ref(), want.get(key));
            }
            for _ in 0..6 {
                let (mut lo, mut hi) = (rng.key(), rng.key());
                if lo > hi {
                    std::mem::swap(&mut lo, &mut hi);
                }
                let lo = (rng.below(4) != 0).then_some(lo);
                let hi = (rng.below(4) != 0).then_some(hi);
                let bounds = (
                    lo.clone().map_or(Bound::Unbounded, Bound::Included),
                    hi.clone().map_or(Bound::Unbounded, Bound::Excluded),
                );
                let expected: Vec<_> = want
                    .range::<Vec<u8>, _>(bounds)
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                let reverse = rng.below(2) == 0;
                let mut got = collect(
                    tree.scan(lo.as_deref(), hi.as_deref(), reverse, ts)
                        .unwrap(),
                );
                if reverse {
                    got.reverse();
                }
                assert_eq!(got, expected, "seed {seed} ts {ts} {lo:?}..{hi:?}");
            }
        }
        for (key, versions) in &model {
            let (ts, value) = versions.last().unwrap();
            let (newest, _) = tree.newest(key).unwrap().unwrap();
            let want = Version {
                ts: *ts,
                tombstone: value.is_none(),
            };
            assert_eq!(newest, want);
        }
        assert_eq!(tree.newest(b"never written").unwrap(), None);
    }
}

#[test]
fn a_second_write_at_the_same_timestamp_replaces_the_first() {
    let (_vfs, tree) = new_tree();
    tree.put(b"k", 1, b"old").unwrap();
    tree.put(b"k", 2, b"first").unwrap();
    tree.put_tombstone(b"k", 2).unwrap();
    assert_eq!(tree.get(b"k", 2).unwrap(), None);
    assert_eq!(tree.get(b"k", 1).unwrap(), Some(b"old".to_vec()));
    tree.put(b"k", 2, b"second").unwrap();
    assert_eq!(tree.get(b"k", 2).unwrap(), Some(b"second".to_vec()));
    assert_eq!(tree.btree().check().unwrap().entries, 2);
}

#[test]
fn groups_list_versions_newest_first_and_resume_by_key() {
    let (_vfs, tree) = new_tree();
    tree.put(b"a", 1, b"1").unwrap();
    tree.put(b"b", 1, b"1").unwrap();
    tree.put(b"a\x00", 2, b"z").unwrap();
    tree.put(b"c", 2, b"2").unwrap();
    tree.put_tombstone(b"a", 3).unwrap();
    let groups = |from: Bound<&[u8]>| -> Vec<(Vec<u8>, Vec<Version>)> {
        tree.groups(from)
            .unwrap()
            .map(|group| {
                let group = group.unwrap();
                let versions = group.versions.iter().map(|v| v.version).collect();
                (unescape(&group.escaped).unwrap(), versions)
            })
            .collect()
    };
    let value = |ts| Version {
        ts,
        tombstone: false,
    };
    let all = groups(Bound::Unbounded);
    assert_eq!(
        all,
        [
            (
                b"a".to_vec(),
                vec![
                    Version {
                        ts: 3,
                        tombstone: true
                    },
                    value(1)
                ]
            ),
            (b"a\x00".to_vec(), vec![value(2)]),
            (b"b".to_vec(), vec![value(1)]),
            (b"c".to_vec(), vec![value(2)]),
        ]
    );
    let after_a = groups(Bound::Excluded(escape(b"a").as_slice()));
    assert_eq!(after_a, all[1..]);
    let from_b = groups(Bound::Included(escape(b"b").as_slice()));
    assert_eq!(from_b, all[2..]);

    // Removing a version for good: here the tombstone, so "a" reappears.
    let first = tree
        .groups(Bound::Unbounded)
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    assert!(tree.remove(&first.versions[0].key).unwrap());
    assert_eq!(tree.get(b"a", 3).unwrap(), Some(b"1".to_vec()));
}
