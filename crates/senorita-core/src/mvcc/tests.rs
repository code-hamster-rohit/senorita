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

/// Everything that a scan comes to.
fn rows(mut scan: Scan<'_>) -> Vec<(Vec<u8>, Vec<u8>)> {
    let mut rows = Vec::new();
    while scan.advance().unwrap() != Step::End {
        let (escaped, payload) = scan.entry().unwrap();
        let value = match payload {
            Payload::Bytes(bytes) => bytes.to_vec(),
            Payload::Chain { len, first } => scan.read_chain(len, first).unwrap(),
            Payload::Tombstone => panic!("a deleted key"),
        };
        rows.push((unescape(escaped).unwrap(), value));
    }
    assert_eq!(scan.advance().unwrap(), Step::End, "it stays at the end");
    rows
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
        for ts in 0..=commits {
            let want = as_of(&model, ts);
            let all: Vec<_> = want.clone().into_iter().collect();
            assert_eq!(rows(tree.scan(None, None, false, ts).unwrap()), all);
            let mut back = rows(tree.scan(None, None, true, ts).unwrap());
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
                let mut got = rows(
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
            let want = Version {
                ts: *ts,
                tombstone: value.is_none(),
            };
            assert_eq!(tree.newest(key).unwrap(), Some(want));
            let newest = tree.newest_value(key).unwrap();
            assert_eq!(newest, Some((*ts, value.clone())));
        }
        assert_eq!(tree.newest(b"never written").unwrap(), None);
        assert_eq!(tree.newest_value(b"never written").unwrap(), None);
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
fn many_puts_are_like_one_after_another() {
    let mut rng = Rng(5);
    let ([(_v, one), (_w, many)], mut most) = ([new_tree(), new_tree()], 0);
    for ts in 1..=40 {
        // In no order, some keys twice: the last value counts.
        let entries: Vec<(Vec<u8>, Vec<u8>)> = (0..rng.below(400))
            .map(|_| {
                let len = match rng.below(20) {
                    0 => rng.below(5000),
                    _ => rng.below(300),
                };
                let key = [rng.key(), rng.key()].concat();
                (key, rng.bytes(len as usize))
            })
            .collect();
        for (key, value) in &entries {
            one.put(key, ts, value).unwrap();
        }
        let pairs = entries.iter().map(|(k, v)| (k.as_slice(), v.as_slice()));
        assert_eq!(many.put_many(pairs, ts).unwrap(), entries.len());
        most = most.max(entries.iter().map(|(k, v)| k.len() + v.len()).sum());
        let all = |tree: &VersionedTree| tree.btree().iter().unwrap().collect::<Result<Vec<_>>>();
        assert_eq!(all(&one).unwrap(), all(&many).unwrap());
        many.btree().check().unwrap();
    }
    assert!(most > SOME_BYTES, "some come in more than one part");
}

#[test]
fn groups_list_versions_newest_first_and_resume_by_key() {
    let (_vfs, tree) = new_tree();
    tree.put(b"a", 1, b"1").unwrap();
    tree.put(b"b", 1, b"1").unwrap();
    tree.put(b"a\x00", 2, b"z").unwrap();
    tree.put(b"c", 2, b"2").unwrap();
    tree.put_tombstone(b"a", 3).unwrap();
    let groups = |from: Option<&[u8]>| -> Vec<(Vec<u8>, Vec<Version>)> {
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
    let all = groups(None);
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
    assert_eq!(groups(Some(&escape(b"b"))), all[2..]);

    // Removing a version for good: here the tombstone, so "a" reappears.
    let first = tree.groups(None).unwrap().next().unwrap().unwrap();
    assert_eq!(first.versions[0].value, b"", "a tombstone holds nothing");
    assert_eq!(first.versions[1].value, b"1");
    assert!(tree.remove(&first.versions[0].key).unwrap());
    assert_eq!(tree.get(b"a", 3).unwrap(), Some(b"1".to_vec()));
}

// --- the review of the versions (M7 design, step 8) ------------------------------

/// Everything that a scan comes to, and how many versions it looked at.
fn looked(tree: &VersionedTree, reverse: bool, ts: Ts) -> (Vec<Vec<u8>>, usize) {
    let mut scan = tree.scan(None, None, reverse, ts).unwrap();
    let mut keys = Vec::new();
    while scan.advance().unwrap() != Step::End {
        keys.push(unescape(scan.entry().unwrap().0).unwrap());
    }
    if reverse {
        keys.reverse();
    }
    (keys, scan.looked)
}

/// A record that is written all the time, while a snapshot holds its old
/// versions, made every scan and count walk over all of them.
#[test]
fn many_versions_of_a_key_cost_a_scan_few_looks() {
    let (_vfs, tree) = new_tree();
    let last = 6000;
    tree.put(b"a", 1, b"first").unwrap();
    tree.put(b"z", 1, b"last").unwrap();
    for ts in 2..=last {
        match ts % 1000 {
            0 => tree.put_tombstone(b"hot", ts).unwrap(),
            _ => tree.put(b"hot", ts, &ts.to_le_bytes()).unwrap(),
        }
    }
    for ts in [0, 1, 2, 3, 999, 1000, 1001, 3500, 5999, 6000, 9000] {
        let hot = ts > 1 && !ts.min(last).is_multiple_of(1000);
        let want: Vec<Vec<u8>> = [(ts > 0).then_some("a"), hot.then_some("hot")]
            .into_iter()
            .chain([(ts > 0).then_some("z")])
            .flatten()
            .map(|key| key.as_bytes().to_vec())
            .collect();
        for reverse in [false, true] {
            let (keys, looks) = looked(&tree, reverse, ts);
            assert_eq!(keys, want, "at {ts}");
            assert!(looks <= 2 * MANY + 5, "at {ts}, reverse {reverse}: {looks}");
        }
        assert_eq!(tree.count(ts).unwrap(), want.len() as u64);
    }
}

#[test]
fn a_scan_passes_over_any_number_of_versions() {
    // Around the number where it stops walking, and at every moment.
    let numbers = [1, 2, 3, 30].into_iter().chain(46..=52).chain(94..=100);
    for n in numbers.map(|n| n as u64).chain([240]) {
        let (_vfs, tree) = new_tree();
        let mut model = Vec::new();
        for key in [&b"k"[..], b"k\0", b"l"] {
            for ts in 1..=n {
                let value = (ts % 7 != 0).then(|| [key, &ts.to_le_bytes()].concat());
                match &value {
                    Some(value) => tree.put(key, ts, value).unwrap(),
                    None => tree.put_tombstone(key, ts).unwrap(),
                }
                model.push((key.to_vec(), ts, value));
            }
        }
        for ts in 0..=n + 1 {
            let want: Vec<(Vec<u8>, Vec<u8>)> = model
                .iter()
                .filter(|(_, at, _)| *at == ts.min(n))
                .filter_map(|(key, _, value)| Some((key.clone(), value.clone()?)))
                .collect();
            for reverse in [false, true] {
                let mut got = rows(tree.scan(None, None, reverse, ts).unwrap());
                if reverse {
                    got.reverse();
                }
                assert_eq!(got, want, "{n} versions, at {ts}, reverse {reverse}");
            }
        }
    }
}

#[test]
fn a_scan_can_stop_anywhere_and_go_on() {
    let mut rng = Rng(21);
    let (_vfs, tree) = new_tree();
    for ts in 1..=400 {
        for _ in 0..4 {
            // A few keys get most of the versions.
            let key = if rng.below(3) == 0 {
                vec![b'a'; 1 + ts as usize % 2]
            } else {
                rng.key()
            };
            match rng.below(4) {
                0 => tree.put_tombstone(&key, ts).unwrap(),
                _ => {
                    let len = if rng.below(40) == 0 {
                        3000
                    } else {
                        rng.below(30)
                    };
                    let value = rng.bytes(usize::try_from(len).unwrap());
                    tree.put(&key, ts, &value).unwrap();
                }
            }
        }
    }
    for ts in [0, 1, 57, 200, 399, 400] {
        for reverse in [false, true] {
            let all = rows(tree.scan(None, None, reverse, ts).unwrap());
            for (pause, most) in (1..=60).map(|n| (n, usize::MAX)).chain([
                (usize::MAX, 1),
                (usize::MAX, 7),
                (3, 2),
                (100, 3),
                (1000, usize::MAX),
            ]) {
                let mut got = Vec::new();
                let (mut lo, mut hi) = (None::<Vec<u8>>, None::<Vec<u8>>);
                for round in 0.. {
                    assert!(round < 2000, "it goes on for ever");
                    let mut scan = tree
                        .scan(lo.as_deref(), hi.as_deref(), reverse, ts)
                        .unwrap()
                        .pausing(pause);
                    let mut here = 0;
                    let more = loop {
                        match scan.advance().unwrap() {
                            Step::End => break false,
                            Step::Pause => break true,
                            Step::Entry => {}
                        }
                        let (escaped, payload) = scan.entry().unwrap();
                        let value = match payload {
                            Payload::Bytes(bytes) => bytes.to_vec(),
                            Payload::Chain { len, first } => scan.read_chain(len, first).unwrap(),
                            Payload::Tombstone => panic!("a deleted key"),
                        };
                        got.push((unescape(escaped).unwrap(), value));
                        here += 1;
                        if here == most {
                            break true;
                        }
                    };
                    if !more {
                        break;
                    }
                    let rest = scan.rest().unwrap();
                    assert!(rest.is_some());
                    let side = if reverse { &mut hi } else { &mut lo };
                    *side = rest;
                }
                assert_eq!(got, all, "at {ts}, reverse {reverse}, {pause} and {most}");
            }
            // The same for a count, which has no direction.
            for budget in (1..=60).filter(|_| !reverse) {
                let bound = |n: usize| (n < all.len()).then(|| all[n].0.clone());
                let inner = (budget / 3).min(all.len().saturating_sub(1));
                for (first, end) in [(0, all.len()), (0, budget), (inner, budget)] {
                    let (mut from, to) = (bound(first).filter(|_| first > 0), bound(end));
                    let mut count = 0;
                    loop {
                        let (more, next) = tree
                            .count_from(from.as_deref(), to.as_deref(), budget, ts)
                            .unwrap();
                        assert!(more <= budget as u64);
                        count += more;
                        from = next;
                        if from.is_none() {
                            break;
                        }
                    }
                    let want = end.min(all.len()).saturating_sub(first);
                    assert_eq!(count, want as u64, "{first} to {end} at {ts}");
                }
            }
        }
    }
}

/// Every key with up to five versions, and every oldest snapshot: whatever
/// vacuum has deleted so far, no snapshot sees a difference.
#[test]
fn garbage_is_what_no_snapshot_can_read() {
    let sees = |versions: &[Version], ts: Ts| {
        let visible = versions.iter().find(|version| version.ts <= ts)?;
        (!visible.tombstone).then_some(visible.ts)
    };
    for number in 0..=5u32 {
        for tombstones in 0..1u32 << number {
            let versions: Vec<Version> = (0..number)
                .rev()
                .map(|n| Version {
                    ts: Ts::from(2 * n + 2),
                    tombstone: tombstones >> n & 1 == 1,
                })
                .collect();
            for oldest in 0..=2 * Ts::from(number) + 2 {
                let mut rule = Garbage::default();
                let fates: Vec<Fate> = versions
                    .iter()
                    .map(|&version| rule.fate(version, oldest))
                    .collect();
                let same = |left: &[Version], what: &str| {
                    for ts in oldest..=2 * Ts::from(number) + 3 {
                        assert_eq!(
                            sees(left, ts),
                            sees(&versions, ts),
                            "{versions:?}, oldest {oldest}: {what} at {ts}"
                        );
                    }
                };
                // Any of those that may go in any order, before the last one.
                let go: Vec<usize> = (0..versions.len())
                    .filter(|&i| fates[i] == Fate::Go)
                    .collect();
                for some in 0..1u32 << go.len() {
                    let mut left = versions.clone();
                    for (n, &i) in go.iter().enumerate().rev() {
                        if some >> n & 1 == 1 {
                            left.remove(i);
                        }
                    }
                    same(&left, "some are gone");
                }
                let left: Vec<Version> = versions
                    .iter()
                    .zip(&fates)
                    .filter(|(_, fate)| **fate == Fate::Stay)
                    .map(|(version, _)| *version)
                    .collect();
                same(&left, "all are gone");
                // And nothing stays that could go.
                assert!(left.iter().filter(|version| version.ts <= oldest).count() <= 1);
                assert!(fates.iter().filter(|fate| **fate == Fate::GoLast).count() <= 1);
                assert_eq!(garbage_from(&versions, oldest), left.len());
            }
        }
    }
}

#[test]
fn an_unknown_kind_of_version_is_damage() {
    let damaged = |result: Result<()>| matches!(result, Err(Error::Corruption(_)));
    // Inline values, a tombstone with something in it, and one in a chain.
    for stored in [vec![], vec![2], vec![1, 0], vec![2; 50], vec![1; 5000]] {
        let (_vfs, tree) = new_tree();
        let key = version_key(&escape(b"k"), 5);
        tree.btree().insert(&key, &stored).unwrap();
        assert!(damaged(tree.get(b"k", 9).map(|_| ())), "{stored:?}");
        assert!(damaged(tree.newest_value(b"k").map(|_| ())));
        assert!(damaged(
            tree.groups(None).unwrap().next().unwrap().map(|_| ())
        ));
        for reverse in [false, true] {
            let mut scan = tree.scan(None, None, reverse, 9).unwrap();
            assert!(damaged(scan.advance().and_then(|_| {
                match scan.entry()? {
                    (_, Payload::Chain { len, first }) => scan.read_chain(len, first).map(|_| ()),
                    _ => Ok(()),
                }
            })));
        }
    }
}
