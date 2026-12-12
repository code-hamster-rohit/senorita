use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;

use super::*;
use crate::pager::PagerOptions;
use crate::vfs::{Crash, MemVfs, OpenMode, Vfs};
use crate::wal::WalOptions;

fn dir() -> &'static Path {
    Path::new("cluster")
}

fn options() -> EngineOptions {
    EngineOptions {
        store: StoreOptions {
            pager: PagerOptions {
                page_size: 4096,
                cache_pages: 512,
            },
            wal: WalOptions {
                segment_size: 64 * 1024,
            },
        },
        checkpoint_wal_size: 256 * 1024,
    }
}

fn open(vfs: &MemVfs, create: bool) -> Result<Engine> {
    Engine::open(Arc::new(vfs.clone()), dir(), options(), create, "test")
}

fn put(tree: TreeId, key: &str, value: &str) -> Op {
    Op::Put {
        tree,
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

fn keys(engine: &Engine, tree: TreeId) -> Vec<String> {
    engine
        .scan(tree, None, None, false, None)
        .unwrap()
        .into_iter()
        .map(|(k, _)| String::from_utf8(k).unwrap())
        .collect()
}

#[test]
fn trees_appear_on_first_write() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    assert_eq!(engine.get(0, b"a").unwrap(), None);
    assert_eq!(engine.count(5).unwrap(), 0);
    engine
        .apply(&[put(0, "a", "1"), put(5, "b", "2"), put(5, "a", "3")])
        .unwrap();
    assert_eq!(engine.get(0, b"a").unwrap().unwrap(), b"1");
    assert_eq!(keys(&engine, 5), ["a", "b"]);
    assert_eq!(engine.count(5).unwrap(), 2);
    assert_eq!(engine.stats().trees, 2);
}

#[test]
fn scan_bounds_and_direction() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let ops: Vec<Op> = ["a", "b", "c", "d"].iter().map(|k| put(1, k, k)).collect();
    engine.apply(&ops).unwrap();
    let scan = |lo: Option<&str>, hi: Option<&str>, reverse| -> Vec<String> {
        engine
            .scan(
                1,
                lo.map(str::as_bytes),
                hi.map(str::as_bytes),
                reverse,
                None,
            )
            .unwrap()
            .into_iter()
            .map(|(k, _)| String::from_utf8(k).unwrap())
            .collect()
    };
    assert_eq!(scan(Some("b"), Some("d"), false), ["b", "c"]); // lo inclusive, hi exclusive
    assert_eq!(scan(Some("b"), None, true), ["d", "c", "b"]);
    assert_eq!(scan(None, Some("b"), false), ["a"]);
}

#[test]
fn scan_limit() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let ops: Vec<Op> = (0..50).map(|i| put(1, &format!("k{i:02}"), "v")).collect();
    engine.apply(&ops).unwrap();
    let first = engine.scan(1, None, None, false, Some(3)).unwrap();
    assert_eq!(first.len(), 3);
    assert_eq!(first[2].0, b"k02");
    let last = engine.scan(1, None, None, true, Some(2)).unwrap();
    assert_eq!(last[0].0, b"k49");
    assert_eq!(
        engine
            .scan(1, Some(b"k48"), None, false, Some(10))
            .unwrap()
            .len(),
        2
    );
    assert!(
        engine
            .scan(1, None, None, false, Some(0))
            .unwrap()
            .is_empty()
    );
}

#[test]
fn get_many_and_index_fetch() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    // Primary tree 1, and index tree 2 whose values are primary keys.
    let mut ops = vec![
        put(1, "a", "rec-a"),
        put(1, "b", "rec-b"),
        put(1, "c", "rec-c"),
    ];
    for (entry, pk) in [
        ("x|a", "a"),
        ("x|b", "b"),
        ("y|a", "a"),
        ("y|c", "c"),
        ("z|gone", "gone"),
    ] {
        ops.push(put(2, entry, pk));
    }
    engine.apply(&ops).unwrap();

    let got = engine
        .get_many(1, &[b"b".to_vec(), b"zzz".to_vec(), b"a".to_vec()])
        .unwrap();
    assert_eq!(
        got,
        [Some(b"rec-b".to_vec()), None, Some(b"rec-a".to_vec())]
    );
    assert_eq!(engine.get_many(9, &[b"a".to_vec()]).unwrap(), [None]);

    let range = |lo: &str, hi: &str| (Some(lo.as_bytes().to_vec()), Some(hi.as_bytes().to_vec()));
    let pks = |rows: Vec<(Vec<u8>, Vec<u8>)>| -> Vec<String> {
        rows.into_iter()
            .map(|(pk, _)| String::from_utf8(pk).unwrap())
            .collect()
    };
    let (rows, examined) = engine
        .index_fetch(
            2,
            1,
            &[range("x", "y"), range("y", "z")],
            false,
            false,
            None,
        )
        .unwrap();
    assert_eq!(
        (pks(rows), examined),
        (vec!["a".into(), "b".into(), "a".into(), "c".into()], 4)
    );
    let (rows, _) = engine
        .index_fetch(2, 1, &[range("x", "y"), range("y", "z")], false, true, None)
        .unwrap();
    assert_eq!(pks(rows), ["a", "b", "c"]); // deduplicated
    let (rows, _) = engine
        .index_fetch(2, 1, &[range("x", "y"), range("y", "z")], true, false, None)
        .unwrap();
    assert_eq!(pks(rows), ["c", "a", "b", "a"]); // ranges and entries reversed
    let (rows, examined) = engine
        .index_fetch(2, 1, &[range("z", "{")], false, false, None)
        .unwrap();
    assert_eq!((rows.len(), examined), (0, 1)); // the dangling entry is skipped
    assert_eq!(
        engine
            .index_fetch(7, 1, &[(None, None)], false, false, None)
            .unwrap()
            .0
            .len(),
        0
    );
    // The limit counts returned records, after de-duplication.
    let (rows, _) = engine
        .index_fetch(
            2,
            1,
            &[range("x", "y"), range("y", "z")],
            false,
            true,
            Some(2),
        )
        .unwrap();
    assert_eq!(pks(rows), ["a", "b"]);
}

#[test]
fn delete_and_drop_tree() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    engine
        .apply(&[put(1, "a", "1"), put(1, "b", "2"), put(2, "x", "y")])
        .unwrap();
    engine
        .apply(&[
            Op::Delete {
                tree: 1,
                key: b"a".to_vec(),
            },
            Op::Delete {
                tree: 9,
                key: b"missing tree".to_vec(),
            },
            Op::DropTree { tree: 2 },
            Op::DropTree { tree: 99 },
        ])
        .unwrap();
    assert_eq!(keys(&engine, 1), ["b"]);
    assert_eq!(engine.count(2).unwrap(), 0);
    assert_eq!(engine.stats().trees, 1);
    // A dropped tree can be written again, as a fresh tree.
    engine.apply(&[put(2, "new", "1")]).unwrap();
    assert_eq!(keys(&engine, 2), ["new"]);
}

#[test]
fn a_failing_batch_changes_nothing() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    engine.apply(&[put(1, "keep", "1")]).unwrap();
    let huge_key = Op::Put {
        tree: 1,
        key: vec![b'k'; 100_000],
        value: vec![],
    };
    let err = engine
        .apply(&[
            put(1, "a", "1"),
            put(7, "new tree", "x"),
            Op::DropTree { tree: 1 },
            huge_key,
        ])
        .unwrap_err();
    assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    assert_eq!(keys(&engine, 1), ["keep"]);
    assert_eq!(engine.count(7).unwrap(), 0);
    assert_eq!(engine.stats().trees, 1);
    engine.check().unwrap();
}

#[test]
fn reopen_after_close_and_after_crash() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    engine.apply(&[put(1, "closed", "cleanly")]).unwrap();
    engine.close().unwrap();
    let engine = open(&vfs, false).unwrap();
    assert_eq!(
        engine.recovery().records,
        0,
        "close checkpointed everything"
    );
    engine.apply(&[put(1, "after", "crash")]).unwrap();
    drop(engine); // no checkpoint
    vfs.crash(Crash::LoseUnsynced);
    let engine = open(&vfs, false).unwrap();
    assert_eq!(engine.recovery().records, 1);
    assert_eq!(keys(&engine, 1), ["after", "closed"]);
}

#[test]
fn the_cluster_is_locked_while_open() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let err = open(&vfs, false).unwrap_err();
    assert!(
        matches!(&err, Error::Io(e) if e.kind() == ErrorKind::WouldBlock),
        "{err}"
    );
    drop(engine);
    open(&vfs, false).unwrap();
}

#[test]
fn open_and_create_rules() {
    let vfs = MemVfs::new();
    assert!(matches!(
        open(&vfs, false).unwrap_err(),
        Error::InvalidArgument(_)
    ));
    vfs.create_dir_all(dir()).unwrap();
    vfs.open(&dir().join("my-notes.txt"), OpenMode::CreateNew)
        .unwrap();
    let err = open(&vfs, true).unwrap_err();
    assert!(
        matches!(&err, Error::InvalidArgument(m) if m.contains("not empty")),
        "{err}"
    );

    let empty = MemVfs::new();
    empty.create_dir_all(dir()).unwrap();
    open(&empty, true).unwrap(); // an existing empty directory is fine
}

#[test]
fn automatic_checkpoints_keep_the_wal_small() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    for i in 0..400 {
        engine
            .apply(&[put(1, &format!("k{i:04}"), &"v".repeat(500))])
            .unwrap();
    }
    let stats = engine.stats();
    assert!(stats.checkpoint_lsn > 0, "{stats:?}");
    assert!(stats.wal_lsn - stats.checkpoint_lsn < 256 * 1024 + 64 * 1024);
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
}

#[test]
fn random_batches_and_crashes_match_a_model() {
    let seeds: u64 = std::env::var("SENORITA_TEST_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);
    for seed in 0..seeds {
        let mut rng = Rng(seed);
        let vfs = MemVfs::new();
        let mut engine = open(&vfs, true).unwrap();
        let mut model: BTreeMap<TreeId, BTreeMap<Vec<u8>, Vec<u8>>> = BTreeMap::new();
        for step in 0..120 {
            if rng.next().is_multiple_of(12) {
                drop(engine);
                vfs.crash(Crash::Random(rng.next()));
                engine = open(&vfs, false).unwrap();
                engine.check().unwrap();
            } else {
                let mut ops = Vec::new();
                let mut next = model.clone();
                for _ in 0..rng.next() % 12 + 1 {
                    let tree = rng.next() % 4;
                    let key = format!("{:03}", rng.next() % 200).into_bytes();
                    match rng.next() % 10 {
                        0 => {
                            ops.push(Op::DropTree { tree });
                            next.remove(&tree);
                        }
                        1..=3 => {
                            ops.push(Op::Delete {
                                tree,
                                key: key.clone(),
                            });
                            if let Some(t) = next.get_mut(&tree) {
                                t.remove(&key);
                            }
                        }
                        _ => {
                            let len = if rng.next().is_multiple_of(30) {
                                9000
                            } else {
                                rng.next() % 100
                            };
                            let value =
                                vec![(rng.next() % 256) as u8; usize::try_from(len).unwrap()];
                            ops.push(Op::Put {
                                tree,
                                key: key.clone(),
                                value: value.clone(),
                            });
                            next.entry(tree).or_default().insert(key, value);
                        }
                    }
                }
                engine.apply(&ops).unwrap();
                model = next;
            }
            for tree in 0..4 {
                let got: BTreeMap<_, _> = engine
                    .scan(tree, None, None, false, None)
                    .unwrap()
                    .into_iter()
                    .collect();
                let want = model.get(&tree).cloned().unwrap_or_default();
                assert_eq!(got, want, "seed {seed} step {step} tree {tree}");
            }
        }
    }
}
