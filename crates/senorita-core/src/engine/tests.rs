use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::crypto::{Cipher, KeySource, Secret};
use crate::pager::{FIRST_DATA_PAGE, PageType, PagerOptions};
use crate::vfs::{Crash, Faults, MemVfs, OpenMode, Vfs};
use crate::wal::WalOptions;

fn dir() -> &'static Path {
    Path::new("cluster")
}

pub(super) fn options() -> EngineOptions {
    EngineOptions {
        store: StoreOptions {
            pager: PagerOptions {
                page_size: 4096,
                cache_pages: 512,
            },
            wal: WalOptions {
                segment_size: 64 * 1024,
            },
            ..StoreOptions::default()
        },
        checkpoint_wal_size: 256 * 1024,
        ..EngineOptions::default()
    }
}

/// This file is compiled twice: as `tests`, without encryption, and as
/// `encrypted_tests`, where every cluster has this key.
fn key() -> Option<KeyOptions> {
    let encrypted = module_path!().ends_with("encrypted_tests");
    encrypted.then(|| KeyOptions {
        source: KeySource::Key(Secret::new([7; 32])),
        recovery: None,
        cipher: Cipher::best(),
    })
}

pub(super) fn open(vfs: &MemVfs, create: bool) -> Result<Engine> {
    let vfs = Arc::new(vfs.clone());
    Engine::open(vfs, dir(), options(), create, "test", key().as_ref())
}

pub(super) fn put(tree: TreeId, key: &str, value: &str) -> Op {
    Op::Put {
        tree,
        key: key.as_bytes().to_vec(),
        value: value.as_bytes().to_vec(),
    }
}

fn del(tree: TreeId, key: &str) -> Op {
    Op::Delete {
        tree,
        key: key.as_bytes().to_vec(),
    }
}

/// Commit without a conflict check.
pub(super) fn commit(engine: &Engine, ops: &[Op]) -> Ts {
    engine.commit(ops, None).unwrap()
}

fn keys_at(engine: &Engine, tree: TreeId, ts: Option<Ts>) -> Vec<String> {
    engine
        .scan(tree, None, None, false, None, ts)
        .unwrap()
        .into_iter()
        .map(|(k, _)| String::from_utf8(k).unwrap())
        .collect()
}

fn keys(engine: &Engine, tree: TreeId) -> Vec<String> {
    keys_at(engine, tree, None)
}

fn get(engine: &Engine, tree: TreeId, key: &str, ts: Option<Ts>) -> Option<String> {
    engine
        .get(tree, key.as_bytes(), ts)
        .unwrap()
        .map(|v| String::from_utf8(v).unwrap())
}

/// Every stored version: of each tree the directory points to, and of the
/// directory itself.
fn stored_versions(engine: &Engine) -> u64 {
    let directory = engine.directory().unwrap();
    let mut total = directory.btree().check().unwrap().entries;
    for group in directory.groups(None).unwrap() {
        for stored in group.unwrap().versions {
            if !stored.version.tombstone {
                let root = parse_root(&stored.value, 0).unwrap();
                total += engine.tree(root).unwrap().btree().check().unwrap().entries;
            }
        }
    }
    total
}

/// Finish the pass in progress, if any, then run a whole pass over every
/// tree. Returns the sum of the reports.
fn vacuum_all(engine: &Engine) -> VacuumReport {
    let mut total = VacuumReport::default();
    let fresh = lock(&engine.vacuum_cursor).is_none();
    for _ in 0..if fresh { 1 } else { 2 } {
        loop {
            let report = engine.vacuum(1000).unwrap();
            total.examined += report.examined;
            total.removed += report.removed;
            total.trees_freed += report.trees_freed;
            if report.finished {
                break;
            }
        }
    }
    total
}

#[test]
fn trees_appear_on_first_write() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    assert_eq!(engine.get(0, b"a", None).unwrap(), None);
    assert_eq!(engine.count(5, None).unwrap(), 0);
    assert_eq!(engine.last_ts(), 0);
    let ts = commit(
        &engine,
        &[put(0, "a", "1"), put(5, "b", "2"), put(5, "a", "3")],
    );
    assert_eq!(ts, 1);
    assert_eq!(get(&engine, 0, "a", None).unwrap(), "1");
    assert_eq!(keys(&engine, 5), ["a", "b"]);
    assert_eq!(engine.count(5, None).unwrap(), 2);
    assert_eq!(engine.stats().trees, 2);
    // Timestamps count commits.
    assert_eq!(commit(&engine, &[put(0, "a", "4")]), 2);
    assert_eq!((engine.last_ts(), engine.visible_ts()), (2, 2));
}

#[test]
fn scan_bounds_and_direction() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let ops: Vec<Op> = ["a", "b", "c", "d"].iter().map(|k| put(1, k, k)).collect();
    commit(&engine, &ops);
    let scan = |lo: Option<&str>, hi: Option<&str>, reverse| -> Vec<String> {
        engine
            .scan(
                1,
                lo.map(str::as_bytes),
                hi.map(str::as_bytes),
                reverse,
                None,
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
    commit(&engine, &ops);
    // Old versions and deleted keys do not count towards the limit.
    commit(&engine, &[put(1, "k00", "w"), del(1, "k01")]);
    let first = engine.scan(1, None, None, false, Some(3), None).unwrap();
    assert_eq!(first.len(), 3);
    assert_eq!(first[0], (b"k00".to_vec(), b"w".to_vec()));
    assert_eq!(first[2].0, b"k03");
    let last = engine.scan(1, None, None, true, Some(2), None).unwrap();
    assert_eq!(last[0].0, b"k49");
    assert_eq!(
        engine
            .scan(1, Some(b"k48"), None, false, Some(10), None)
            .unwrap()
            .len(),
        2
    );
    assert!(
        engine
            .scan(1, None, None, false, Some(0), None)
            .unwrap()
            .is_empty()
    );
}

/// The whole tree read with [`Reader::read`], each part with a new reader.
fn read_in_chunks(
    engine: &Engine,
    tree: TreeId,
    reverse: bool,
    limit: usize,
    max_bytes: usize,
    ts: Option<Ts>,
) -> Vec<(Vec<u8>, Vec<u8>)> {
    let span = Span {
        tree,
        reverse,
        ts,
        ..Span::default()
    };
    // Few versions at a time: some parts find nothing, and are not the last.
    let limits = Limits {
        rows: limit,
        bytes: max_bytes,
        versions: 100,
        ..Limits::NONE
    };
    read_in_parts(engine, span, limits, |_, _| Want::Copy).0
}

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// [`Reader::read`] again and again, until nothing is left. Returns the
/// entries, in the order of the read, and the number of parts.
fn read_in_parts(
    engine: &Engine,
    span: Span<'_>,
    limits: Limits,
    want: impl Fn(Key<'_>, &[u8]) -> Want,
) -> (Pairs, usize) {
    let (mut all, mut parts) = (Vec::new(), 0);
    let mut begins: Option<Vec<u8>> = None;
    loop {
        let (mut found, part) = (Found::default(), span.rest_from(begins.as_deref()));
        let rest = engine
            .reader()
            .read(&part, &limits, &mut found, &want)
            .unwrap();
        assert!(found.rows.len() <= limits.rows.max(1));
        assert!(found.wanted >= found.rows.len());
        all.extend(found.rows.to_vec());
        parts += 1;
        if rest.is_none() {
            return (all, parts);
        }
        assert!(begins != rest, "no progress");
        begins = rest;
    }
}

/// [`Engine::count`] made of slices, each with a new reader.
fn count_in_slices(engine: &Engine, tree: TreeId, budget: usize, ts: Option<Ts>) -> u64 {
    let (mut total, mut from) = (0, None::<Vec<u8>>);
    loop {
        let (count, next) = engine
            .reader()
            .count_from(tree, from.as_deref(), None, budget, ts)
            .unwrap();
        total += count;
        assert!(next.is_none() || next > from, "no progress");
        from = next;
        if from.is_none() {
            return total;
        }
    }
}

#[test]
fn chunks_stop_at_a_size() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let ops: Vec<Op> = (0..10)
        .map(|i| put(1, &format!("k{i}"), &"v".repeat(1000)))
        .collect();
    commit(&engine, &ops);
    commit(&engine, &[put(1, "k5", &"w".repeat(50_000))]); // an overflow chain
    let chunk = |lo: &str, limit, max_bytes| {
        let span = Span {
            tree: 1,
            lo: Some(lo.as_bytes()),
            ..Span::default()
        };
        let limits = Limits {
            rows: limit,
            bytes: max_bytes,
            ..Limits::NONE
        };
        let mut found = Found::default();
        let rest = engine
            .reader()
            .read(&span, &limits, &mut found, |_, _| Want::Copy);
        (found.rows.len(), rest.unwrap().is_some())
    };
    assert_eq!(chunk("k0", 100, 2500), (3, true)); // one entry past the size, at most
    assert_eq!(chunk("k0", 2, 2500), (2, true));
    assert_eq!(chunk("k5", 100, 2500), (1, true)); // a big entry comes alone
    assert_eq!(chunk("k8", 100, 2500), (2, false));
    assert_eq!(chunk("k8", 2, 2500), (2, true)); // may be the end: the next one is empty
    assert_eq!(chunk("k9x", 100, 2500), (0, false));
    assert_eq!(chunk("k0", 100, 0), (1, true)); // always at least one
    assert_eq!(chunk("k0", 0, 2500), (1, true));
    let whole = engine.scan(1, None, None, false, None, None).unwrap();
    assert_eq!(read_in_chunks(&engine, 1, false, 4, 2500, None), whole);

    let keys: Vec<Vec<u8>> = ["k1", "gone", "k5", "k6", "k7"]
        .iter()
        .map(|k| k.as_bytes().to_vec())
        .collect();
    let lengths = |keys: &[Vec<u8>], max_bytes| -> Vec<Option<usize>> {
        let values = engine
            .reader()
            .get_many(1, keys, max_bytes, Duration::MAX, None)
            .unwrap();
        values.into_iter().map(|v| v.map(|v| v.len())).collect()
    };
    assert_eq!(
        lengths(&keys, 2500),
        [Some(1000), None, Some(50_000)] // the rest is for the next call
    );
    assert_eq!(lengths(&keys[3..], 2500), [Some(1000), Some(1000)]);
    assert_eq!(lengths(&keys[3..], 0), [Some(1000)]);
}

#[test]
fn counting_in_slices_lets_commits_in() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    for round in 0..30 {
        // One key with many versions, one deleted, and one new key each time.
        commit(
            &engine,
            &[
                put(1, "busy", &round.to_string()),
                put(1, &format!("k{round:02}"), "v"),
            ],
        );
    }
    commit(&engine, &[del(1, "k07")]);
    let snapshot = engine.snapshot();
    let (first, next) = engine
        .reader()
        .count_from(1, None, None, 1, Some(snapshot.ts))
        .unwrap();
    // A slice never ends inside a key: all 30 versions of "busy" are one key.
    assert_eq!((first, next.as_deref()), (1, Some(b"busy\0".as_slice())));
    // Commits between two slices change nothing for this snapshot.
    commit(
        &engine,
        &[del(1, "k20"), put(1, "k99", "v"), put(1, "a", "v")],
    );
    let (rest, end) = engine
        .reader()
        .count_from(1, next.as_deref(), None, 1000, Some(snapshot.ts))
        .unwrap();
    assert_eq!((first + rest, end), (30, None));
    for budget in [1, 3, 1000] {
        assert_eq!(count_in_slices(&engine, 1, budget, Some(snapshot.ts)), 30);
        assert_eq!(count_in_slices(&engine, 1, budget, None), 31);
    }
    assert_eq!(
        engine.reader().count_from(9, None, None, 1, None).unwrap(),
        (0, None)
    );
}

#[test]
fn a_waiting_commit_goes_before_the_next_read_of_a_series() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(&engine, &[put(1, "a", "1")]);
    for round in 0..50 {
        let before = engine.last_ts();
        std::thread::scope(|s| {
            let reader = engine.reader();
            s.spawn(|| commit(&engine, &[put(1, "a", "2")]));
            wait_until("the commit waits for the latch", || {
                engine.waiting.load(Ordering::Acquire) == 1
            });
            drop(reader);
            // Without this, the next read gets the latch back at once.
            engine.let_writers_in(Duration::from_secs(60));
            let _next = engine.reader();
            assert_eq!(engine.last_ts(), before + 1, "round {round}");
        });
    }
    // With no commit waiting, or one that never gets in, reads go on.
    drop(engine.next_reader());
    let held = engine.reader();
    std::thread::scope(|s| {
        s.spawn(|| commit(&engine, &[put(1, "a", "3")]));
        wait_until("the commit waits for the latch", || {
            engine.waiting.load(Ordering::Acquire) == 1
        });
        engine.let_writers_in(PATIENCE); // gives up
        drop(held);
    });
}

#[test]
fn get_many_and_records_by_index() {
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
    commit(&engine, &ops);

    let many = |tree, keys: &[&[u8]]| {
        let keys: Vec<Vec<u8>> = keys.iter().map(|key| key.to_vec()).collect();
        let values = engine.get_many(tree, &keys, usize::MAX, Duration::MAX, None);
        values.unwrap()
    };
    let got = many(1, &[b"b", b"zzz", b"a"]);
    assert_eq!(
        got,
        [Some(b"rec-b".to_vec()), None, Some(b"rec-a".to_vec())]
    );
    assert_eq!(many(9, &[b"a"]), [None]);

    let read = |lo: &str, hi: &str, reverse, rows| {
        let span = Span {
            tree: 2,
            lo: Some(lo.as_bytes()),
            hi: Some(hi.as_bytes()),
            reverse,
            records: Some(1),
            ts: None,
        };
        let limits = Limits {
            rows,
            ..Limits::NONE
        };
        let mut found = Found::default();
        let mut shown = Vec::new();
        let rest = engine
            .reader()
            .read(&span, &limits, &mut found, |_, record| {
                shown.push(record.to_vec());
                Want::Copy
            })
            .unwrap();
        let records: Vec<_> = found
            .rows
            .iter()
            .map(|(_, record)| record.to_vec())
            .collect();
        assert_eq!(records, shown);
        let keys = found.rows.iter().map(|(key, record)| {
            assert_eq!(record, [b"rec-", key].concat());
            String::from_utf8(key.to_vec()).unwrap()
        });
        (keys.collect::<Vec<_>>(), rest)
    };
    let all = usize::MAX;
    assert_eq!(read("x", "z", false, all).0, ["a", "b", "a", "c"]);
    assert_eq!(read("x", "z", true, all).0, ["c", "a", "b", "a"]);
    assert_eq!(read("x", "y", false, all).0, ["a", "b"]);
    // An entry without its record is passed over: only damage makes one.
    assert_eq!(read("y|b", "{", false, all), (vec!["c".to_string()], None));
    // It goes on in the index, not in the records.
    let (keys, rest) = read("x", "z", false, 3);
    assert_eq!(keys, ["a", "b", "a"]);
    assert_eq!(rest.as_deref(), Some(b"y|a\0".as_slice()));
    assert_eq!(
        read("x", "z", true, 1).1.as_deref(),
        Some(b"y|c".as_slice())
    );
    // Without the index, or without the records, there is nothing.
    for (tree, records) in [(7, 1), (2, 7)] {
        let span = Span {
            tree,
            records: Some(records),
            ..Span::default()
        };
        let mut found = Found::default();
        let rest = engine
            .reader()
            .read(&span, &Limits::NONE, &mut found, |_, _| Want::Copy);
        assert_eq!((rest.unwrap(), found.wanted), (None, 0));
    }
}

#[test]
fn delete_and_drop_tree() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(
        &engine,
        &[put(1, "a", "1"), put(1, "b", "2"), put(2, "x", "y")],
    );
    commit(
        &engine,
        &[
            del(1, "a"),
            del(9, "missing tree"),
            Op::DropTree { tree: 2 },
            Op::DropTree { tree: 99 },
        ],
    );
    assert_eq!(keys(&engine, 1), ["b"]);
    assert_eq!(engine.count(2, None).unwrap(), 0);
    assert_eq!(engine.stats().trees, 1);
    // A dropped tree can be written again, as a fresh tree.
    commit(&engine, &[put(2, "new", "1")]);
    assert_eq!(keys(&engine, 2), ["new"]);
    engine.check().unwrap();
}

#[test]
fn a_failing_batch_changes_nothing() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(&engine, &[put(1, "keep", "1")]);
    let before = (engine.last_ts(), engine.stats().page_count);

    // Refused before anything is written: a key too long for a page.
    let huge_key = Op::Put {
        tree: 1,
        key: vec![b'k'; 100_000],
        value: vec![],
    };
    let err = engine
        .commit(&[put(1, "a", "1"), put(7, "new tree", "x"), huge_key], None)
        .unwrap_err();
    assert!(
        matches!(&err, Error::InvalidArgument(m) if m.contains("key")),
        "{err}"
    );

    // Fails halfway: more pages than the cache holds (one overflow page per
    // value). Everything done so far is rolled back.
    let mut ops = vec![put(7, "new tree", "x"), Op::DropTree { tree: 1 }];
    ops.extend((0..600).map(|i| Op::Put {
        tree: 3,
        key: format!("{i:04}").into_bytes(),
        value: vec![b'v'; 3000],
    }));
    let err = engine.commit(&ops, None).unwrap_err();
    assert!(matches!(err, Error::PoolExhausted), "{err}");

    assert_eq!(keys(&engine, 1), ["keep"]);
    assert_eq!(engine.count(7, None).unwrap(), 0);
    assert_eq!(engine.count(3, None).unwrap(), 0);
    assert_eq!(engine.stats().trees, 1);
    assert_eq!((engine.last_ts(), engine.stats().page_count), before);
    engine.check().unwrap();
    // The engine keeps working, and timestamps carry on from the last commit.
    assert_eq!(commit(&engine, &[put(1, "next", "2")]), before.0 + 1);
}

#[test]
fn reopen_after_close_and_after_crash() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(&engine, &[put(1, "closed", "cleanly")]);
    commit(&engine, &[put(1, "second", "commit")]);
    engine.close().unwrap();
    let engine = open(&vfs, false).unwrap();
    assert_eq!(
        engine.recovery().records,
        0,
        "close checkpointed everything"
    );
    assert_eq!((engine.last_ts(), engine.visible_ts()), (2, 2));
    assert_eq!(commit(&engine, &[put(1, "after", "crash")]), 3);
    drop(engine); // no checkpoint
    vfs.crash(Crash::LoseUnsynced);
    let engine = open(&vfs, false).unwrap();
    assert_eq!(engine.recovery().records, 1);
    // The last timestamp came back with the WAL record of commit 3.
    assert_eq!(engine.last_ts(), 3);
    assert_eq!(keys(&engine, 1), ["after", "closed", "second"]);
    // Snapshots do not survive a restart: old timestamps are not readable.
    let err = engine.get(1, b"closed", Some(2)).unwrap_err();
    assert!(matches!(err, Error::SnapshotTooOld(_)), "{err}");
    assert_eq!(commit(&engine, &[put(1, "more", "!")]), 4);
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
        commit(&engine, &[put(1, &format!("k{i:04}"), &"v".repeat(500))]);
    }
    let stats = engine.stats();
    assert!(stats.checkpoint_lsn > 0, "{stats:?}");
    assert!(stats.wal_lsn - stats.checkpoint_lsn < 256 * 1024 + 64 * 1024);
}

#[test]
fn keys_with_zero_bytes_keep_their_order_and_long_keys_are_refused() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let keys: Vec<Vec<u8>> = [
        &b""[..],
        b"\x00",
        b"\x00\x00",
        b"\x00\x01",
        b"a",
        b"a\x00",
        b"b",
    ]
    .iter()
    .map(|k| k.to_vec())
    .collect();
    let ops: Vec<Op> = keys
        .iter()
        .rev()
        .map(|key| Op::Put {
            tree: 1,
            key: key.clone(),
            value: key.clone(),
        })
        .collect();
    commit(&engine, &ops);
    let rows = engine.scan(1, None, None, false, None, None).unwrap();
    assert_eq!(
        rows.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
        keys
    );
    assert!(rows.iter().all(|(k, v)| k == v));
    let range = engine
        .scan(1, Some(b"\x00"), Some(b"a"), false, None, None)
        .unwrap();
    assert_eq!(range.len(), 3); // "\0", "\0\0", "\0\x01"
    assert_eq!(
        engine.get(1, b"\x00", None).unwrap(),
        Some(b"\x00".to_vec())
    );

    // The limit: escaped key plus version suffix must fit a quarter page.
    let max = engine.max_stored_key - SUFFIX_LEN - 2;
    let long = |key: Vec<u8>| Op::Put {
        tree: 1,
        key,
        value: b"v".to_vec(),
    };
    commit(&engine, &[long(vec![b'k'; max])]);
    for key in [vec![b'k'; max + 1], vec![0; max / 2 + 1]] {
        let err = engine.commit(&[long(key)], None).unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{err}");
    }
    engine.check().unwrap();
}

#[test]
fn snapshots_read_one_moment() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(
        &engine,
        &[
            put(1, "a", "a1"),
            put(1, "b", "b1"),
            put(2, "x|a", "a"),
            put(2, "y|b", "b"),
            put(4, "gone", "soon"),
        ],
    );
    let snap = engine.snapshot();
    assert_eq!(snap.ts, 1);
    commit(
        &engine,
        &[
            put(1, "a", "a2"),
            del(1, "b"),
            put(1, "c", "c2"),
            del(2, "y|b"),
            put(2, "z|c", "c"),
            Op::DropTree { tree: 4 },
            put(5, "new", "tree"),
        ],
    );
    let then = Some(snap.ts);
    assert_eq!(keys_at(&engine, 1, then), ["a", "b"]);
    assert_eq!(get(&engine, 1, "a", then).unwrap(), "a1");
    assert_eq!(keys(&engine, 1), ["a", "c"]);
    assert_eq!(get(&engine, 1, "a", None).unwrap(), "a2");
    let back: Vec<_> = engine
        .scan(1, None, None, true, None, then)
        .unwrap()
        .into_iter()
        .map(|(k, v)| (String::from_utf8(k).unwrap(), String::from_utf8(v).unwrap()))
        .collect();
    assert_eq!(back, [("b".into(), "b1".into()), ("a".into(), "a1".into())]);
    assert_eq!(engine.count(1, then).unwrap(), 2);
    assert_eq!(
        engine
            .get_many(
                1,
                &[b"b".to_vec(), b"c".to_vec()],
                usize::MAX,
                Duration::MAX,
                then
            )
            .unwrap(),
        [Some(b"b1".to_vec()), None]
    );
    let by_index = Span {
        tree: 2,
        records: Some(1),
        ts: then,
        ..Span::default()
    };
    assert_eq!(
        read_in_parts(&engine, by_index, Limits::NONE, |_, _| Want::Copy).0,
        [
            (b"a".to_vec(), b"a1".to_vec()),
            (b"b".to_vec(), b"b1".to_vec())
        ]
    );
    // Trees dropped after the snapshot are still there for it; trees
    // created after it are not.
    assert_eq!(keys_at(&engine, 4, then), ["gone"]);
    assert_eq!(keys(&engine, 4), Vec::<String>::new());
    assert_eq!(keys_at(&engine, 5, then), Vec::<String>::new());
    assert_eq!(keys(&engine, 5), ["new"]);
    // Timestamp 0 sees the empty database.
    assert_eq!(keys_at(&engine, 1, Some(0)), Vec::<String>::new());

    let stats = engine.stats();
    assert_eq!((stats.snapshots, stats.oldest_snapshot_ts), (1, Some(1)));
    assert!(engine.release(snap.id));
    assert!(!engine.release(snap.id)); // idempotent
    assert_eq!(engine.stats().snapshots, 0);

    let err = engine.get(1, b"a", Some(99)).unwrap_err();
    assert!(
        matches!(&err, Error::InvalidArgument(m) if m.contains("future")),
        "{err}"
    );
    engine.check().unwrap();
}

#[test]
fn first_committer_wins() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(
        &engine,
        &[put(1, "a", "0"), put(1, "b", "0"), put(2, "x", "0")],
    );
    let is_conflict = |r: Result<Ts>| matches!(r, Err(Error::WriteConflict(_)));

    // Two batches from one snapshot write the same key: the second loses
    // and changes nothing.
    let s = engine.snapshot().ts;
    engine.commit(&[put(1, "a", "first")], Some(s)).unwrap();
    let last = engine.last_ts();
    assert!(is_conflict(
        engine.commit(&[put(1, "c", "x"), put(1, "a", "second")], Some(s))
    ));
    assert_eq!(engine.last_ts(), last);
    assert_eq!(get(&engine, 1, "a", None).unwrap(), "first");
    assert_eq!(get(&engine, 1, "c", None), None);
    // A delete conflicts like a put, and disjoint keys never conflict.
    assert!(is_conflict(engine.commit(&[del(1, "a")], Some(s))));
    engine.commit(&[put(1, "b", "fine")], Some(s)).unwrap();
    // A batch built after the winner committed goes through.
    let s2 = engine.snapshot().ts;
    engine.commit(&[put(1, "a", "third")], Some(s2)).unwrap();

    // Writing into a tree dropped since the snapshot conflicts: the write
    // would bring the tree back.
    let s = engine.visible_ts();
    engine.commit(&[Op::DropTree { tree: 2 }], Some(s)).unwrap();
    assert!(is_conflict(engine.commit(&[put(2, "y", "1")], Some(s))));
    // Dropping a tree written to since the snapshot does not: the drop
    // removes that write too, exactly as if it had run second.
    let s = engine.visible_ts();
    engine.commit(&[put(1, "d", "1")], Some(s)).unwrap();
    engine.commit(&[Op::DropTree { tree: 1 }], Some(s)).unwrap();
    assert_eq!(keys(&engine, 1), Vec::<String>::new());
    // Two batches creating the same tree conflict.
    engine.commit(&[put(8, "k", "1")], Some(s)).unwrap();
    assert!(is_conflict(engine.commit(&[put(8, "j", "1")], Some(s))));

    // Deleting a missing key or dropping a missing tree writes nothing, so a
    // later write of it from the same snapshot does not conflict.
    let s = engine.visible_ts();
    engine
        .commit(&[del(8, "never"), Op::DropTree { tree: 9 }], Some(s))
        .unwrap();
    engine
        .commit(&[put(8, "never", "now"), put(9, "k", "v")], Some(s))
        .unwrap();
    // Blind writes skip the check.
    engine.commit(&[put(1, "a", "blind")], None).unwrap();
    engine.check().unwrap();
}

fn check(tree: TreeId, key: &str) -> Op {
    Op::Check {
        tree,
        key: key.as_bytes().to_vec(),
    }
}

#[test]
fn checks_conflict_like_writes_but_write_nothing() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(&engine, &[put(0, "meta", "v1"), put(1, "a", "1")]);
    let is_conflict = |r: Result<Ts>| matches!(r, Err(Error::WriteConflict(_)));

    // A batch whose writes depend on "meta" fails once "meta" changed.
    let s = engine.snapshot().ts;
    engine.commit(&[put(0, "meta", "v2")], Some(s)).unwrap();
    assert!(is_conflict(
        engine.commit(&[check(0, "meta"), put(1, "a", "2")], Some(s))
    ));
    assert_eq!(get(&engine, 1, "a", None).unwrap(), "1");

    // Checks never conflict with each other, and write nothing.
    let s = engine.snapshot().ts;
    engine
        .commit(&[check(0, "meta"), put(1, "b", "1")], Some(s))
        .unwrap();
    engine
        .commit(&[check(0, "meta"), put(1, "c", "1")], Some(s))
        .unwrap();
    assert_eq!(get(&engine, 0, "meta", None).unwrap(), "v2");
    // ...so a later write of the checked key from that snapshot still goes through.
    engine.commit(&[put(0, "meta", "v3")], Some(s)).unwrap();

    // A batch of checks alone commits nothing, and blind batches skip them.
    let last = engine.last_ts();
    assert_eq!(engine.commit(&[check(0, "meta")], Some(s)).unwrap(), last);
    assert_eq!(engine.last_ts(), last);
    engine
        .commit(&[check(0, "meta"), put(1, "d", "1")], None)
        .unwrap();
    engine.check().unwrap();
}

#[test]
fn a_tree_created_ahead_takes_first_writes_that_conflict_only_on_their_keys() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(&engine, &[put(0, "meta", "v1")]);
    let is_conflict = |r: Result<Ts>| matches!(r, Err(Error::WriteConflict(_)));
    let create = |tree| Op::CreateTree { tree };

    // Without it, two first writes into a new tree conflict, whatever their
    // keys: the first one created the tree.
    let s = engine.snapshot().ts;
    engine.commit(&[put(1, "a", "1")], Some(s)).unwrap();
    assert!(is_conflict(engine.commit(&[put(1, "b", "1")], Some(s))));

    // Created ahead, the tree is there and empty...
    let trees = engine.stats().trees;
    commit(&engine, &[create(2)]);
    assert_eq!(engine.stats().trees, trees + 1);
    assert_eq!(engine.count(2, None).unwrap(), 0);
    // ...and first writes from one snapshot conflict only on their keys.
    let s = engine.snapshot().ts;
    engine.commit(&[put(2, "a", "1")], Some(s)).unwrap();
    engine.commit(&[put(2, "b", "1")], Some(s)).unwrap();
    assert!(is_conflict(engine.commit(&[put(2, "a", "2")], Some(s))));
    assert_eq!(keys(&engine, 2), ["a", "b"]);

    // Creating a tree that is there changes nothing.
    let s = engine.snapshot().ts;
    engine
        .commit(&[create(2), put(2, "c", "1")], Some(s))
        .unwrap();
    assert_eq!(keys(&engine, 2), ["a", "b", "c"]);
    // Two batches that create one tree from one snapshot: the second conflicts.
    let s = engine.snapshot().ts;
    engine.commit(&[create(3)], Some(s)).unwrap();
    assert!(is_conflict(engine.commit(&[create(3)], Some(s))));
    // A tree created and dropped by one batch leaves nothing behind.
    commit(
        &engine,
        &[create(4), put(4, "x", "1"), Op::DropTree { tree: 4 }],
    );
    assert_eq!(engine.count(4, None).unwrap(), 0);
    vacuum_all(&engine);
    engine.check().unwrap();

    // Recovery replays it: an empty tree comes back empty.
    commit(&engine, &[create(5)]);
    drop(engine); // no checkpoint
    vfs.crash(Crash::LoseUnsynced);
    let engine = open(&vfs, false).unwrap();
    assert_eq!(engine.count(5, None).unwrap(), 0);
    assert_eq!(keys(&engine, 2), ["a", "b", "c"]);
    let s = engine.snapshot().ts;
    engine.commit(&[put(5, "a", "1")], Some(s)).unwrap();
    engine.commit(&[put(5, "b", "1")], Some(s)).unwrap();
    engine.check().unwrap();
}

#[test]
fn timestamps_before_the_vacuum_horizon_are_refused() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(&engine, &[put(1, "a", "1")]);
    commit(&engine, &[put(1, "a", "2")]);
    // Nothing registered: vacuum may clean up everything before now.
    vacuum_all(&engine);
    let err = engine.get(1, b"a", Some(1)).unwrap_err();
    assert!(matches!(err, Error::SnapshotTooOld(_)), "{err}");
    let err = engine.commit(&[put(1, "a", "3")], Some(1)).unwrap_err();
    assert!(matches!(err, Error::SnapshotTooOld(_)), "{err}");
    assert_eq!(get(&engine, 1, "a", Some(2)).unwrap(), "2");
}

#[test]
fn vacuum_keeps_what_snapshots_read_and_reclaims_the_rest() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(&engine, &[put(1, "k", "v1"), put(1, "gone", "x")]);
    commit(&engine, &[put(1, "k", "v2")]);
    let snap = engine.snapshot();
    commit(&engine, &[put(1, "k", "v3")]);
    commit(&engine, &[put(1, "k", "v4")]);
    commit(&engine, &[del(1, "gone")]);
    // The snapshot reads v2 and x: only v1 is unreadable. Everything newer
    // than the oldest snapshot stays (design doc 4.5).
    assert_eq!(vacuum_all(&engine).removed, 1);
    assert_eq!(get(&engine, 1, "k", Some(snap.ts)).unwrap(), "v2");
    assert_eq!(get(&engine, 1, "gone", Some(snap.ts)).unwrap(), "x");
    assert_eq!(get(&engine, 1, "k", None).unwrap(), "v4");
    assert_eq!(get(&engine, 1, "gone", None), None);

    engine.release(snap.id);
    // v2 and v3, and both versions of "gone": its newest is a tombstone.
    assert_eq!(vacuum_all(&engine).removed, 4);
    assert_eq!(get(&engine, 1, "k", None).unwrap(), "v4");
    assert_eq!(get(&engine, 1, "gone", None), None);
    // One directory version, one version of "k".
    assert_eq!(stored_versions(&engine), 2);
    assert_eq!(vacuum_all(&engine).removed, 0);
    engine.check().unwrap();
}

#[test]
fn dropped_trees_stay_readable_for_older_snapshots_until_vacuum_frees_them() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let big: Vec<Op> = (0..2000)
        .map(|i| put(3, &format!("key{i:05}"), &"x".repeat(100)))
        .collect();
    commit(&engine, &big);
    commit(&engine, &[put(1, "other", "tree")]);
    let pages_with_tree = engine.stats().page_count;
    let snap = engine.snapshot();
    commit(&engine, &[Op::DropTree { tree: 3 }]);
    // Recreated after the drop: a separate tree as far as anyone can see.
    commit(&engine, &[put(3, "fresh", "start")]);
    assert_eq!(vacuum_all(&engine).trees_freed, 0);
    assert_eq!(engine.count(3, Some(snap.ts)).unwrap(), 2000);
    assert_eq!(keys(&engine, 3), ["fresh"]);

    engine.release(snap.id);
    // A small budget: freeing the old tree takes several calls.
    let mut calls = 0;
    let mut freed = 0;
    loop {
        calls += 1;
        let report = engine.vacuum(300).unwrap();
        freed += report.trees_freed;
        engine.check().unwrap();
        if report.finished {
            break;
        }
    }
    assert!(calls > 3, "{calls}");
    assert_eq!(freed, 1);
    assert_eq!(keys(&engine, 3), ["fresh"]);
    assert_eq!(keys(&engine, 1), ["other"]);
    let stats = engine.stats();
    assert!(
        stats.free_pages * 2 > pages_with_tree,
        "{stats:?} {pages_with_tree}"
    );
    // The freed pages are reused rather than growing the file.
    commit(&engine, &big);
    assert!(engine.stats().page_count <= pages_with_tree + 10);
    engine.check().unwrap();
}

#[test]
fn vacuum_fits_in_a_small_cache_and_may_stop_anywhere() {
    // Each slice changes at most half of the cache's pages, even when one
    // chunk of versions spans more pages than the whole cache: a slice that
    // failed for that reason would fail again every time. Small budgets end
    // the calls often, so the data is looked at between many of them.
    let vfs = MemVfs::new();
    let mut options = options();
    options.store.pager.cache_pages = 16;
    let engine = Engine::open(Arc::new(vfs), dir(), options, true, "test", key().as_ref()).unwrap();
    let value = |n: usize| format!("{n:0900}");
    // A key with 300 versions under a tombstone, keys with one version each,
    // and a dropped tree.
    for n in 0..300 {
        let cold = format!("cold{n:03}");
        commit(
            &engine,
            &[put(1, "hot", &value(n)), put(1, &cold, &value(n))],
        );
    }
    commit(&engine, &[del(1, "hot")]);
    for n in 0..100 {
        commit(&engine, &[put(2, &format!("k{n:03}"), &value(n))]);
    }
    commit(&engine, &[Op::DropTree { tree: 2 }]);
    let want = keys(&engine, 1);
    let mut calls = 0;
    loop {
        calls += 1;
        let report = engine.vacuum(40).unwrap();
        // The tombstone goes last, so no older version comes back meanwhile.
        assert_eq!(get(&engine, 1, "hot", None), None, "after {calls} calls");
        assert_eq!(keys(&engine, 1), want, "after {calls} calls");
        if report.finished {
            break;
        }
    }
    assert!(calls > 5, "{calls}");
    engine.check().unwrap();
    // One directory version, and the 300 keys with one version.
    assert_eq!(stored_versions(&engine), 1 + 300);
}

#[test]
fn space_stays_bounded_under_updates_with_vacuum() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let mut sizes = Vec::new();
    for round in 0..40 {
        let ops: Vec<Op> = (0..100)
            .map(|i| put(1, &format!("k{i:03}"), &format!("{round:0200}")))
            .collect();
        commit(&engine, &ops);
        vacuum_all(&engine);
        sizes.push(engine.stats().page_count - engine.stats().free_pages);
    }
    // Without vacuum, 40 rounds would need about 40 times the pages.
    assert!(sizes[39] <= 2 * sizes[4], "{sizes:?}");
    assert_eq!(stored_versions(&engine), 1 + 100);
}

#[test]
fn concurrent_transfers_keep_every_snapshot_consistent() {
    const ACCOUNTS: u64 = 16;
    let vfs = MemVfs::new();
    let engine = Arc::new(open(&vfs, true).unwrap());
    let account = |i: u64| Op::Put {
        tree: 1,
        key: i.to_be_bytes().to_vec(),
        value: 100u64.to_le_bytes().to_vec(),
    };
    commit(&engine, &(0..ACCOUNTS).map(account).collect::<Vec<_>>());
    let balance = |raw: &[u8]| u64::from_le_bytes(raw.try_into().unwrap());
    let conflicts = Arc::new(AtomicU64::new(0));

    std::thread::scope(|s| {
        for writer in 0..3u64 {
            let engine = Arc::clone(&engine);
            let conflicts = Arc::clone(&conflicts);
            s.spawn(move || {
                let mut rng = Rng(writer + 100);
                for _ in 0..150 {
                    let from = rng.next() % ACCOUNTS;
                    let to = (from + 1 + rng.next() % (ACCOUNTS - 1)) % ACCOUNTS;
                    loop {
                        let snap = engine.snapshot();
                        let keys = [from.to_be_bytes().to_vec(), to.to_be_bytes().to_vec()];
                        let got = engine
                            .get_many(1, &keys, usize::MAX, Duration::MAX, Some(snap.ts))
                            .unwrap();
                        let (a, b) = (
                            balance(got[0].as_ref().unwrap()),
                            balance(got[1].as_ref().unwrap()),
                        );
                        let amount = (rng.next() % 10).min(a);
                        let ops = [
                            Op::Put {
                                tree: 1,
                                key: keys[0].clone(),
                                value: (a - amount).to_le_bytes().to_vec(),
                            },
                            Op::Put {
                                tree: 1,
                                key: keys[1].clone(),
                                value: (b + amount).to_le_bytes().to_vec(),
                            },
                        ];
                        let result = engine.commit(&ops, Some(snap.ts));
                        engine.release(snap.id);
                        match result {
                            Ok(_) => break,
                            Err(Error::WriteConflict(_)) => {
                                conflicts.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(e) => panic!("{e}"),
                        }
                    }
                }
            });
        }
        for _ in 0..3 {
            let engine = Arc::clone(&engine);
            s.spawn(move || {
                for _ in 0..300 {
                    let snap = engine.snapshot();
                    let rows = engine
                        .scan(1, None, None, false, None, Some(snap.ts))
                        .unwrap();
                    assert_eq!(rows.len() as u64, ACCOUNTS);
                    let total: u64 = rows.iter().map(|(_, v)| balance(v)).sum();
                    assert_eq!(total, ACCOUNTS * 100, "a snapshot saw half a transfer");
                    engine.release(snap.id);
                }
            });
        }
        let engine = Arc::clone(&engine);
        s.spawn(move || {
            for _ in 0..100 {
                engine.vacuum(64).unwrap();
            }
        });
    });
    let rows = engine.scan(1, None, None, false, None, None).unwrap();
    let total: u64 = rows.iter().map(|(_, v)| balance(v)).sum();
    assert_eq!(total, ACCOUNTS * 100);
    assert_eq!(engine.last_ts(), 1 + 3 * 150);
    engine.check().unwrap();
}

#[test]
fn a_batch_is_written_in_the_order_of_its_keys() {
    let order = |ops: &[Op]| -> Vec<usize> {
        let place = |op: &Op| ops.iter().position(|other| std::ptr::eq(op, other));
        in_order(ops)
            .into_iter()
            .map(|op| place(op).unwrap())
            .collect()
    };
    let mut ops = vec![
        put(2, "b", "1"),
        put(1, "z", "2"),
        check(1, "a"),
        put(2, "a", "3"),
        del(2, "b"),
        put(1, "y", "4"),
        put(2, "b", "5"),
    ];
    // What happens to one key stays in its order.
    assert_eq!(order(&ops), [5, 1, 3, 0, 4, 6]);
    for op in [Op::DropTree { tree: 3 }, Op::CreateTree { tree: 3 }] {
        ops.push(op);
        assert_eq!(
            order(&ops),
            [0, 1, 3, 4, 5, 6, 7],
            "nothing changes its place"
        );
        ops.pop();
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
}

type Trees = BTreeMap<TreeId, BTreeMap<Vec<u8>, Vec<u8>>>;

/// The engine's semantics in plain maps: contents after every commit, and
/// what first-committer-wins validation looks at.
#[derive(Default)]
struct Model {
    /// `history[ts]`: every tree after commit `ts` (`history[0]` is empty).
    history: Vec<Trees>,
    /// Timestamp of the newest version of each key in its tree's current
    /// incarnation.
    key_ts: HashMap<(TreeId, Vec<u8>), Ts>,
    /// Timestamp of each tree's newest creation or drop.
    dir_ts: HashMap<TreeId, Ts>,
}

impl Model {
    fn new() -> Self {
        Self {
            history: vec![Trees::new()],
            ..Self::default()
        }
    }

    fn now(&self) -> &Trees {
        self.history.last().unwrap()
    }

    fn conflicts(&self, ops: &[Op], read_ts: Ts) -> bool {
        ops.iter().any(|op| {
            let tree = op.tree();
            let key_ts = match op {
                Op::Put { key, .. } | Op::Delete { key, .. } | Op::Check { key, .. } => {
                    self.key_ts.get(&(tree, key.clone())).copied()
                }
                Op::DropTree { .. } | Op::CreateTree { .. } => None,
            };
            self.dir_ts.get(&tree).copied().unwrap_or(0) > read_ts || key_ts.unwrap_or(0) > read_ts
        })
    }

    fn apply(&mut self, ops: &[Op]) {
        let ts = self.history.len() as Ts;
        let mut trees = self.now().clone();
        for op in ops {
            match op {
                Op::Put { tree, key, value } => {
                    if !trees.contains_key(tree) {
                        trees.insert(*tree, BTreeMap::new());
                        self.dir_ts.insert(*tree, ts);
                    }
                    trees
                        .get_mut(tree)
                        .unwrap()
                        .insert(key.clone(), value.clone());
                    self.key_ts.insert((*tree, key.clone()), ts);
                }
                Op::Delete { tree, key } => {
                    if trees.get_mut(tree).is_some_and(|t| t.remove(key).is_some()) {
                        self.key_ts.insert((*tree, key.clone()), ts);
                    }
                }
                Op::DropTree { tree } => {
                    if trees.remove(tree).is_some() {
                        self.dir_ts.insert(*tree, ts);
                        self.key_ts.retain(|(t, _), _| t != tree);
                    }
                }
                Op::CreateTree { tree } => {
                    if !trees.contains_key(tree) {
                        trees.insert(*tree, BTreeMap::new());
                        self.dir_ts.insert(*tree, ts);
                    }
                }
                Op::Check { .. } => {}
            }
        }
        self.history.push(trees);
    }
}

fn assert_reads_match(engine: &Engine, want: &Trees, ts: Option<Ts>, context: &str) {
    for tree in 0..4 {
        let empty = BTreeMap::new();
        let want = want.get(&tree).unwrap_or(&empty);
        let got: BTreeMap<_, _> = engine
            .scan(tree, None, None, false, None, ts)
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(&got, want, "{context} tree {tree}");
        let mut back = engine.scan(tree, None, None, true, None, ts).unwrap();
        back.reverse();
        assert!(
            back.into_iter().eq(want.clone()),
            "{context} tree {tree}: reverse"
        );
        assert_eq!(engine.count(tree, ts).unwrap(), want.len() as u64);
        // In pieces of changing sizes, the same.
        let size = want.len() % 11 + 1;
        let limit = if size.is_multiple_of(2) { size } else { 1000 };
        let forward = read_in_chunks(engine, tree, false, limit, size * 40, ts);
        assert!(
            forward.into_iter().eq(want.clone()),
            "{context} tree {tree}"
        );
        let mut back = read_in_chunks(engine, tree, true, limit, size * 40, ts);
        back.reverse();
        assert!(back.into_iter().eq(want.clone()), "{context} tree {tree}");
        assert_eq!(count_in_slices(engine, tree, size, ts), want.len() as u64);
    }
}

#[test]
fn random_batches_snapshots_vacuum_and_crashes_match_a_model() {
    let seeds: u64 = std::env::var("SENORITA_TEST_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(8);
    let mut conflicts = 0;
    for seed in 0..seeds {
        let mut rng = Rng(seed);
        let vfs = MemVfs::new();
        let mut engine = open(&vfs, true).unwrap();
        let mut model = Model::new();
        let mut snapshots: Vec<Snapshot> = Vec::new();
        for step in 0..150 {
            let context = format!("seed {seed} step {step}");
            match rng.next() % 20 {
                0 => {
                    drop(engine);
                    vfs.crash(Crash::Random(rng.next()));
                    engine = open(&vfs, false).unwrap();
                    engine.check().unwrap();
                    // Every acknowledged commit survives; snapshots do not.
                    assert_eq!(engine.last_ts(), model.history.len() as Ts - 1, "{context}");
                    snapshots.clear();
                }
                1 | 2 => snapshots.push(engine.snapshot()),
                3 if !snapshots.is_empty() => {
                    let i = usize::try_from(rng.next()).unwrap() % snapshots.len();
                    assert!(engine.release(snapshots.swap_remove(i).id));
                }
                4 => {
                    let budget = usize::try_from(rng.next() % 400).unwrap() + 1;
                    engine.vacuum(budget).unwrap();
                }
                _ => {
                    let mut ops = Vec::new();
                    // Now and then a big batch, and then of writes to keys alone.
                    let big = rng.next().is_multiple_of(8);
                    for _ in 0..rng.next() % (if big { 300 } else { 12 }) + 1 {
                        let tree = rng.next() % 4;
                        // Three of the keys are written all the time.
                        let keys = if rng.next().is_multiple_of(3) { 3 } else { 200 };
                        let key = format!("{:03}", rng.next() % keys).into_bytes();
                        match rng.next() % 11 {
                            0 if !big => ops.push(Op::DropTree { tree }),
                            1..=2 => ops.push(Op::Delete { tree, key }),
                            3 => ops.push(Op::Check { tree, key }),
                            4 if !big => ops.push(Op::CreateTree { tree }),
                            _ => {
                                let len = if rng.next().is_multiple_of(30) {
                                    9000
                                } else {
                                    rng.next() % 100
                                };
                                let value =
                                    vec![(rng.next() % 256) as u8; usize::try_from(len).unwrap()];
                                ops.push(Op::Put { tree, key, value });
                            }
                        }
                    }
                    // Build half of the batches on a registered snapshot,
                    // which may be stale: the model predicts the conflicts.
                    let read_ts = if rng.next().is_multiple_of(2) && !snapshots.is_empty() {
                        let i = usize::try_from(rng.next()).unwrap() % snapshots.len();
                        Some(snapshots[i].ts)
                    } else {
                        None
                    };
                    let expect_conflict = read_ts.is_some_and(|ts| model.conflicts(&ops, ts));
                    match engine.commit(&ops, read_ts) {
                        Ok(ts) => {
                            if ops.iter().any(Op::writes) {
                                assert!(!expect_conflict, "{context}: missed a conflict");
                                model.apply(&ops);
                            } // a batch of checks alone is not even validated
                            assert_eq!(ts, model.history.len() as Ts - 1, "{context}");
                        }
                        Err(Error::WriteConflict(_)) => {
                            assert!(expect_conflict, "{context}: false conflict");
                            conflicts += 1;
                        }
                        Err(e) => panic!("{context}: {e}"),
                    }
                }
            }
            assert_reads_match(&engine, model.now(), None, &context);
            for snap in &snapshots {
                let then = &model.history[usize::try_from(snap.ts).unwrap()];
                assert_reads_match(&engine, then, Some(snap.ts), &context);
            }
        }
        // With no snapshot left, a full vacuum leaves one version per live
        // key and per live tree.
        for snap in snapshots.drain(..) {
            engine.release(snap.id);
        }
        vacuum_all(&engine);
        let live: usize = model.now().values().map(|t| t.len() + 1).sum();
        assert_eq!(stored_versions(&engine), live as u64, "seed {seed}");
        assert_reads_match(&engine, model.now(), None, &format!("seed {seed} end"));
        engine.check().unwrap();
    }
    assert!(seeds < 4 || conflicts > 0, "no conflict was exercised");
}

// --- group commit ----------------------------------------------------------------------

/// Wait, at most ten seconds, until `condition` holds.
fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !condition() {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting until {what}"
        );
        std::thread::sleep(std::time::Duration::from_millis(1));
    }
}

/// Holds syncs until dropped. Create it inside the `thread::scope` closure:
/// if the test fails, unwinding releases the syncs before the scope waits for
/// the committers, so a failure reports instead of hanging.
struct HeldSyncs<'a>(&'a MemVfs);

impl<'a> HeldSyncs<'a> {
    fn new(vfs: &'a MemVfs) -> Self {
        vfs.hold_syncs();
        Self(vfs)
    }
}

impl Drop for HeldSyncs<'_> {
    fn drop(&mut self) {
        self.0.release_syncs();
    }
}

#[test]
fn concurrent_commits_share_syncs_and_appear_together() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let base = commit(&engine, &[put(1, "base", "0")]);
    let syncs = engine.stats().wal_syncs;
    std::thread::scope(|s| {
        let held = HeldSyncs::new(&vfs);
        let engine = &engine;
        let committers: Vec<_> = (0..8)
            .map(|i| s.spawn(move || commit(engine, &[put(1, &format!("k{i}"), "v")])))
            .collect();
        // Every commit is appended while the first one's sync is held, and
        // none is visible yet. Readers do not wait for the sync.
        wait_until("eight commits are appended", || {
            engine.last_ts() == base + 8
        });
        assert_eq!(engine.visible_ts(), base);
        assert_eq!(keys(engine, 1), ["base"]);
        assert!(committers.iter().all(|c| !c.is_finished()));
        drop(held);
        let mut stamps: Vec<Ts> = committers.into_iter().map(|c| c.join().unwrap()).collect();
        stamps.sort_unstable();
        assert_eq!(stamps, (base + 1..=base + 8).collect::<Vec<_>>());
    });
    assert_eq!(engine.visible_ts(), base + 8);
    assert_eq!(keys(&engine, 1).len(), 9);
    let stats = engine.stats();
    assert_eq!(stats.commits, 9);
    // The held sync covered at most the records appended before it started;
    // one more sync covered all the others.
    let used = stats.wal_syncs - syncs;
    assert!((1..=2).contains(&used), "{used} syncs for 8 commits");
}

#[test]
fn a_commit_is_invisible_until_durable_and_conflicts_wait_for_it() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let base = commit(&engine, &[put(1, "a", "0")]);
    let snapshot = engine.snapshot();
    std::thread::scope(|s| {
        let held = HeldSyncs::new(&vfs);
        let engine = &engine;
        let winner = s.spawn(move || engine.commit(&[put(1, "a", "winner")], Some(snapshot.ts)));
        wait_until("the winner is appended", || engine.last_ts() == base + 1);
        // Appended but not durable: reads and new snapshots don't see it.
        assert_eq!(get(engine, 1, "a", None).as_deref(), Some("0"));
        assert_eq!(engine.visible_ts(), base);
        // A conflicting commit loses, but says so only once the winner is
        // visible, so a retry on a new snapshot sees the winner.
        let loser = s.spawn(move || {
            let result = engine.commit(&[put(1, "a", "loser")], Some(snapshot.ts));
            (result, engine.visible_ts())
        });
        // A disjoint commit is not held up by the conflict: it is appended
        // and waits for its sync like the winner.
        let other = s.spawn(move || engine.commit(&[put(1, "b", "other")], Some(snapshot.ts)));
        wait_until("the disjoint commit is appended", || {
            engine.last_ts() == base + 2
        });
        assert!(!loser.is_finished() && !winner.is_finished());
        drop(held);
        assert_eq!(winner.join().unwrap().unwrap(), base + 1);
        let (result, visible) = loser.join().unwrap();
        assert!(matches!(result, Err(Error::WriteConflict(_))), "{result:?}");
        assert!(
            visible > base,
            "the conflict came before the winner was visible"
        );
        assert_eq!(other.join().unwrap().unwrap(), base + 2);
    });
    engine.release(snapshot.id);
    assert_eq!(get(&engine, 1, "a", None).as_deref(), Some("winner"));
    assert_eq!(get(&engine, 1, "b", None).as_deref(), Some("other"));
}

#[test]
fn a_failed_sync_fails_every_pending_commit_and_shows_none() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let base = commit(&engine, &[put(1, "kept", "0")]);
    vfs.set_faults(Faults {
        fail_syncs: 1,
        ..Faults::default()
    });
    std::thread::scope(|s| {
        let held = HeldSyncs::new(&vfs);
        let engine = &engine;
        let pending: Vec<_> = (0..3)
            .map(|i| s.spawn(move || engine.commit(&[put(1, &format!("lost{i}"), "x")], None)))
            .collect();
        wait_until("three commits are appended", || {
            engine.last_ts() == base + 3
        });
        drop(held);
        for handle in pending {
            let result = handle.join().unwrap();
            assert!(matches!(result, Err(Error::Io(_))), "{result:?}");
        }
    });
    // None became visible, and the log refuses more work until reopened.
    assert_eq!(engine.visible_ts(), base);
    assert_eq!(keys(&engine, 1), ["kept"]);
    let err = engine.commit(&[put(1, "after", "x")], None).unwrap_err();
    assert!(matches!(err, Error::Io(_)), "{err}");
    drop(engine);
    vfs.crash(Crash::LoseUnsynced);
    let engine = open(&vfs, false).unwrap();
    assert_eq!(keys(&engine, 1), ["kept"]);
    assert_eq!(commit(&engine, &[put(1, "again", "1")]), base + 1);
}

#[test]
fn vacuum_holds_the_latch_in_slices() {
    // M7 design, step 1: a call holds the latch in slices of a few pages,
    // never for all of its work at once, and removes all the same.
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    for round in 0..2 {
        let ops: Vec<Op> = (0..2000)
            .map(|i| put(1, &format!("k{i:04}"), &format!("{round:0100}")))
            .collect();
        commit(&engine, &ops);
    }
    let vacuum = Holder::ALL
        .iter()
        .position(|&h| h == Holder::Vacuum)
        .unwrap();
    let holds = || engine.stats().latch.held[vacuum].count;
    let before = holds();
    // The old versions of 2,000 keys lie on dozens of pages; a slice changes 16.
    let report = vacuum_all(&engine);
    assert_eq!(report.removed, 2000);
    assert!(holds() - before >= 4, "{} holds", holds() - before);
    assert_eq!(keys(&engine, 1).len(), 2000);
    assert_eq!(get(&engine, 1, "k1999", None), Some(format!("{:0100}", 1)));
    engine.check().unwrap();
    assert_eq!(stored_versions(&engine), 1 + 2000);
}

/// M7 design, step 8: vacuum collected all versions of a key at once, however
/// many there were, while everybody else waited for the latch.
#[test]
fn a_key_with_many_versions_is_vacuumed_in_parts() {
    let vfs = MemVfs::new();
    let mut engine = open(&vfs, true).unwrap();
    commit(&engine, &[put(1, "a", "first"), put(1, "z", "last")]);
    let mut snapshot = None;
    for n in 0..600 {
        commit(&engine, &[put(1, "hot", &n.to_string())]);
        if n == 400 {
            snapshot = Some(engine.snapshot());
        }
    }
    let snapshot = snapshot.unwrap();
    let hot = |engine: &Engine, ts| get(engine, 1, "hot", ts);
    let (mut calls, mut removed) = (0, 0);
    loop {
        // One look at a few versions, then somebody writes the key again.
        let report = engine.vacuum(1).unwrap();
        assert!(report.examined < 10, "{report:?}");
        removed += report.removed;
        calls += 1;
        let now = format!("later {calls}");
        commit(&engine, &[put(1, "hot", &now)]);
        assert_eq!(hot(&engine, None), Some(now));
        assert_eq!(hot(&engine, Some(snapshot.ts)).unwrap(), "400");
        if report.finished {
            break;
        }
    }
    assert!(calls > 600 / 10, "{calls}");
    assert_eq!(removed, 400, "those before the snapshot's");
    engine.check().unwrap();

    // Now the key is deleted. Until its last version is gone, something must
    // hide the others: from readers, and after a crash, which may or may not
    // take some of vacuum's work with it.
    engine.release(snapshot.id);
    commit(&engine, &[del(1, "hot")]);
    let mut slices = 0;
    loop {
        let report = engine.vacuum(1).unwrap();
        slices += 1;
        assert_eq!(hot(&engine, None), None, "after {slices} slices");
        assert_eq!(keys(&engine, 1), ["a", "z"]);
        if report.finished {
            break;
        }
        if slices <= 60 && slices % 5 == 0 {
            if slices % 2 == 0 {
                commit(&engine, &[put(1, "a", "again")]); // its sync covers vacuum's work
            }
            drop(engine);
            vfs.crash(Crash::Random(slices));
            engine = open(&vfs, false).unwrap();
            engine.check().unwrap();
            assert_eq!(hot(&engine, None), None, "after a crash");
        }
    }
    vacuum_all(&engine);
    assert_eq!(stored_versions(&engine), 1 + 2);
    engine.check().unwrap();
}

/// A tree 1 with 1,000 records, of which every tenth begins with a plus, an
/// index 2 that has them in the opposite order, a tree 3 of large values, and an
/// index 4 of these.
fn records_with_an_index() -> (MemVfs, Engine) {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let ops: Vec<Op> = (0..1000)
        .flat_map(|n: usize| {
            let sign = if n.is_multiple_of(10) { "+" } else { "-" };
            let key = format!("{n:04}");
            [
                put(1, &key, &format!("{sign}{n:099}")),
                put(2, &format!("{:04}", 1000 - n), &key),
            ]
        })
        .collect();
    commit(&engine, &ops);
    let ops: Vec<Op> = (0..20)
        .flat_map(|n| {
            let key = format!("{n:04}");
            [put(3, &key, &"w".repeat(9000)), put(4, &key, &key)]
        })
        .collect();
    commit(&engine, &ops);
    (vfs, engine)
}

#[test]
fn a_read_shows_the_key_of_each_entry() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    // Some keys are stored in another form than they come in.
    let keys = ["a", "a\0", "a\0b", "\0", "", "b\0\0c", "d"];
    let ops = keys.map(|key| {
        [
            put(1, key, &format!("{key}!")),
            put(2, &format!("x{key}"), key),
        ]
    });
    commit(&engine, &ops.concat());
    for (tree, records) in [(1, None), (2, Some(1))] {
        for reverse in [false, true] {
            let span = Span {
                tree,
                records,
                reverse,
                ..Span::default()
            };
            let shown = RefCell::new(Pairs::new());
            let look = |key: Key<'_>, value: &[u8]| {
                let mut plain = b"before".to_vec();
                key.append_to(&mut plain).unwrap();
                let key = plain.strip_prefix(b"before").unwrap().to_vec();
                shown.borrow_mut().push((key, value.to_vec()));
                Want::Copy
            };
            let (rows, _) = read_in_parts(&engine, span, Limits::NONE, look);
            assert_eq!(rows.len(), keys.len());
            assert_eq!(shown.into_inner(), rows);
        }
    }
}

/// Copy the values that begin with a plus.
fn plus(_: Key<'_>, value: &[u8]) -> Want {
    if value[0] == b'+' {
        Want::Copy
    } else {
        Want::No
    }
}

#[test]
fn a_read_stops_at_each_of_its_limits() {
    let (_vfs, engine) = records_with_an_index();
    let all = engine.scan(1, None, None, false, None, None).unwrap();
    let mut wanted = all.clone();
    wanted.retain(|(_, value)| value[0] == b'+');
    assert_eq!((all.len(), wanted.len()), (1000, 100));
    let none = Limits::NONE;
    let at_once = Limits {
        time: Duration::ZERO,
        ..none
    };
    for (index, reverse) in [(false, false), (false, true), (true, false), (true, true)] {
        let span = Span {
            tree: if index { 2 } else { 1 },
            records: index.then_some(1),
            reverse,
            ..Span::default()
        };
        // Through the index, they come in the opposite order.
        let mut want = wanted.clone();
        if index != reverse {
            want.reverse();
        }
        let read = |limits| read_in_parts(&engine, span, limits, plus);
        assert_eq!(read(none), (want.clone(), 1));
        // Only what is wanted counts as a row, or as bytes of one: an entry has
        // 104 of them.
        assert_eq!(read(Limits { rows: 7, ..none }), (want.clone(), 15));
        assert_eq!(
            read(Limits {
                bytes: 1040,
                ..none
            }),
            (want.clone(), 11)
        );
        assert_eq!(
            read(Limits {
                bytes: 1041,
                ..none
            }),
            (want.clone(), 10)
        );
        // All that it looked at counts as a version, and as time.
        let (rows, parts) = read(Limits {
            versions: 128,
            ..none
        });
        assert_eq!(rows, want);
        assert!((8..=9).contains(&parts), "{parts}");
        let (rows, parts) = read(Limits {
            versions: 10,
            ..none
        });
        assert_eq!(rows, want);
        let most = if index { 16 } else { 10 }; // two looks at the limit, or one
        assert!((1000 / most..=1000 / most + 1).contains(&parts), "{parts}");
        let (rows, parts) = read(at_once);
        assert_eq!(rows, want);
        let pauses = if index { 1000 / 8 } else { 1000 / 64 };
        assert!((pauses - 1..=pauses + 1).contains(&parts), "{parts}");
        // Whatever the limits are, each read gets one step further.
        for (rows, bytes, versions) in [(0, 0, 0), (1, 1, 1), (3, 500, 2)] {
            let limits = Limits {
                rows,
                bytes,
                versions,
                ..at_once
            };
            assert_eq!(read(limits).0, want);
        }
        // Those that are only counted are rows, too.
        let counted = |_: Key<'_>, value: &[u8]| match value {
            [b'+', .., b'0', b'0'] => Want::Copy,
            [b'+', ..] => Want::Count,
            _ => Want::No,
        };
        let (rows, parts) = read_in_parts(&engine, span, Limits { rows: 7, ..none }, counted);
        assert_eq!((rows.len(), parts), (10, 15));
        let mut found = Found::default();
        let rest = engine.reader().read(&span, &none, &mut found, counted);
        assert_eq!(
            (rest.unwrap(), found.rows.len(), found.wanted),
            (None, 10, 100)
        );
    }
    // Nobody wants the large values, but reading them takes time.
    for (tree, records) in [(3, None), (4, Some(3))] {
        let span = Span {
            tree,
            records,
            ..Span::default()
        };
        let nothing = |limits| read_in_parts(&engine, span, limits, |_, _| Want::No);
        assert_eq!(nothing(at_once), (Vec::new(), 21));
        assert_eq!(nothing(none), (Vec::new(), 1));
    }
    // Keys that were deleted: nothing to show, yet a read ends after some of
    // them, and says where the next one begins.
    let ops: Vec<Op> = (100..900).map(|n| del(1, &format!("{n:04}"))).collect();
    commit(&engine, &ops);
    let left: Vec<_> = [&all[..100], &all[900..]].concat();
    for reverse in [false, true] {
        let mut got = read_in_chunks(&engine, 1, reverse, 1000, usize::MAX, None);
        if reverse {
            got.reverse();
        }
        assert_eq!(got, left);
    }
}

#[test]
fn a_read_in_parts_finds_what_one_read_finds() {
    let (_vfs, engine) = records_with_an_index();
    let snapshot = engine.snapshot();
    commit(
        &engine,
        &[put(1, "0005", "+later"), del(1, "0010"), del(2, "0500")],
    );
    for (index, reverse) in [(false, false), (false, true), (true, false), (true, true)] {
        let span = Span {
            tree: if index { 2 } else { 1 },
            records: index.then_some(1),
            reverse,
            ts: Some(snapshot.ts),
            ..Span::default()
        };
        let (want, _) = read_in_parts(&engine, span, Limits::NONE, plus);
        assert_eq!(want.len(), 100);
        // Between any two entries it may have to stop, because its time is up.
        let slow = |key: Key<'_>, value: &[u8]| {
            let start = Instant::now();
            while start.elapsed() < Duration::from_micros(20) {
                std::hint::spin_loop();
            }
            plus(key, value)
        };
        let mut found = Found::default();
        let rest = engine.read_on(&span, &Limits::NONE, &mut found, slow);
        assert_eq!((rest.unwrap(), found.rows.to_vec()), (None, want.clone()));
        // The limits hold for all parts together.
        for limits in [
            Limits {
                rows: 30,
                ..Limits::NONE
            },
            Limits {
                bytes: 3000,
                ..Limits::NONE
            },
            Limits {
                versions: 300,
                ..Limits::NONE
            },
            Limits {
                time: Duration::from_millis(3),
                ..Limits::NONE
            },
        ] {
            let mut found = Found::default();
            let rest = engine.read_on(&span, &limits, &mut found, slow).unwrap();
            let rest = rest.expect("it stops before the end");
            let got = found.rows.to_vec();
            assert!(got.len() <= 40, "{limits:?}: {}", got.len());
            assert!(got[..] == want[..got.len()] && !got.is_empty());
            // And it goes on from there.
            let more = span.rest_from(Some(&rest));
            let mut found = Found::default();
            let end = engine.read_on(&more, &Limits::NONE, &mut found, plus);
            assert_eq!(end.unwrap(), None);
            assert_eq!([got, found.rows.to_vec()].concat(), want);
        }
    }
}

/// M7 design, step 8: a read that keeps the GIL held up all of Python while it
/// waited for the disk. Now it stops there, and another one goes on.
#[test]
fn a_reader_that_does_not_wait_for_the_disk_says_where_it_stopped() {
    let vfs = Arc::new(MemVfs::new());
    let mut options = options();
    options.store.pager.cache_pages = 24;
    let engine = Engine::open(vfs, dir(), options, true, "test", key().as_ref()).unwrap();
    let mut random = 7u64;
    let mut below = |n: usize| {
        random = random.wrapping_mul(6_364_136_223_846_793_005) + 1;
        (random >> 33) as usize % n
    };
    // Some keys have many versions, and some values are in overflow chains. The
    // index has the records in the opposite order.
    let name = |n: usize| format!("{n:03}");
    let mut snapshots = Vec::new();
    for n in 0..400 {
        commit(&engine, &[put(2, &name(400 - n), &name(n))]);
    }
    for round in 0..1200 {
        let n = match below(4) {
            0 => 100 + below(3) * 40,
            _ => below(400),
        };
        let op = match below(12) {
            0 => del(1, &name(n)),
            kind => {
                let long = if kind == 1 { 9000 } else { 20 + below(300) };
                put(1, &name(n), &["+", "-", "#"][below(3)].repeat(long))
            }
        };
        commit(&engine, &[op]);
        if round % 200 == 199 {
            snapshots.push(engine.snapshot().ts);
        }
    }
    let want = |_: Key<'_>, value: &[u8]| match value[0] {
        b'+' => Want::Copy,
        b'#' => Want::Count,
        _ => Want::No,
    };
    let (mut at_once, mut after, mut at) = (0, 0, 0);
    for round in 0..600 {
        let bounds = [(); 2].map(|()| (below(3) > 0).then(|| name(below(400)).into_bytes()));
        let index = below(3) == 0;
        let span = Span {
            tree: if index { 2 } else { 1 },
            records: index.then_some(1),
            lo: bounds[0].as_deref(),
            hi: bounds[1].as_deref(),
            reverse: below(2) == 0,
            ts: Some(snapshots[below(snapshots.len())]),
        };
        let mut all = Found::default();
        let end = engine
            .reader()
            .read(&span, &Limits::NONE, &mut all, want)
            .unwrap();
        assert_eq!(end, None);
        for _ in 0..below(30) {
            engine.get(1, name(below(400)).as_bytes(), None).unwrap(); // other pages
        }
        let (mut found, mut begins) = (Found::default(), None::<Vec<u8>>);
        loop {
            let part = span.rest_from(begins.as_deref());
            let quick = engine.try_reader(false).unwrap();
            match quick.read(&part, &Limits::NONE, &mut found, want) {
                Err(Error::NotInCache(None)) => at_once += 1,
                Err(Error::NotInCache(Some(rest))) => {
                    // After a key, or at one: its own version is still to come.
                    *(if rest.last() == Some(&0) {
                        &mut after
                    } else {
                        &mut at
                    }) += 1;
                    begins = Some(rest);
                }
                done => {
                    assert_eq!(done.unwrap(), None);
                    break;
                }
            }
            drop(quick);
            // One step with the disk.
            let part = span.rest_from(begins.as_deref());
            let step = Limits {
                versions: found.looked + 1,
                ..Limits::NONE
            };
            begins = engine.read_on(&part, &step, &mut found, want).unwrap();
            if begins.is_none() {
                break;
            }
        }
        let got = (found.rows.to_vec(), found.wanted);
        assert!(got == (all.rows.to_vec(), all.wanted), "{round}: {span:?}");
    }
    let stops = [at_once, after, at];
    assert!(stops.iter().all(|&n| n > 20), "{stops:?}");

    // Point reads have the values that came before the missing page.
    let ts = snapshots.last().copied();
    let keys: Vec<Vec<u8>> = (0..400).map(|n| name(n * 7 % 400).into_bytes()).collect();
    let all = engine
        .get_many(1, &keys, usize::MAX, Duration::MAX, ts)
        .unwrap();
    let (mut values, mut parts, mut missing) = (Vec::new(), 0, 0);
    while values.len() < keys.len() {
        let left = &keys[values.len()..];
        let quick = engine.try_reader(false).unwrap();
        match quick.get_many(1, left, usize::MAX, Duration::MAX, ts) {
            Err(Error::NotInCache(_)) => {
                drop(quick);
                values.push(engine.get(1, &left[0], ts).unwrap());
                missing += 1;
            }
            part => {
                let part = part.unwrap();
                assert!(!part.is_empty());
                values.extend(part);
                parts += 1;
            }
        }
    }
    assert!(
        values == all && parts > 20 && missing > 20,
        "{parts} {missing}"
    );
}

#[test]
fn many_point_reads_in_parts() {
    let (_vfs, engine) = records_with_an_index();
    let keys: Vec<Vec<u8>> = (0..3000)
        .map(|n| format!("{:04}", n * 7 % 1500).into_bytes())
        .collect();
    let all = engine
        .get_many(1, &keys, usize::MAX, Duration::MAX, None)
        .unwrap();
    assert_eq!(all.len(), keys.len());
    for (key, value) in keys.iter().zip(&all) {
        assert_eq!(*value, engine.get(1, key, None).unwrap());
    }
    // However little time there is, some are read each time.
    for time in [Duration::ZERO, Duration::from_micros(300)] {
        let (mut values, mut parts) = (Vec::new(), 0);
        while values.len() < keys.len() {
            let left = &keys[values.len()..];
            let part = engine.get_many(1, left, usize::MAX, time, None).unwrap();
            assert!(!part.is_empty() && part.len() <= left.len());
            values.extend(part);
            parts += 1;
        }
        assert!(values == all && parts > 1, "{parts} parts");
    }
    // It stops at a size over all parts: 100 bytes a value, and none for the
    // keys that are not there.
    let some = engine
        .get_many(1, &keys, 25_000, Duration::MAX, None)
        .unwrap();
    assert_eq!(some.iter().flatten().count(), 250);
    assert_eq!(some[..], all[..some.len()]);
}

#[test]
fn commits_do_not_wait_for_a_long_read() {
    let (_vfs, engine) = records_with_an_index();
    let snapshot = engine.snapshot();
    let reading = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        let long = s.spawn(|| {
            let span = Span {
                tree: 1,
                ts: Some(snapshot.ts),
                ..Span::default()
            };
            let mut found = Found::default();
            let rest = engine.read_on(&span, &Limits::NONE, &mut found, |_, _| {
                reading.store(true, Ordering::Release);
                std::thread::sleep(Duration::from_micros(200)); // half a second or more in all
                Want::Count
            });
            assert_eq!((rest.unwrap(), found.wanted), (None, 1000));
        });
        wait_until("it reads", || reading.load(Ordering::Acquire));
        let mut commits = 0;
        while !long.is_finished() {
            commit(&engine, &[put(1, "0500", "new")]);
            commits += 1;
        }
        long.join().unwrap();
        assert!(commits >= 5, "{commits} commits while it read");
    });
}

#[test]
fn vacuum_never_waits_for_a_sync() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    for i in 0..20 {
        commit(&engine, &[put(1, "k", &i.to_string())]);
    }
    let before = (engine.stats().wal_syncs, vfs.sync_count());
    assert!(vacuum_all(&engine).removed > 0);
    assert_eq!((engine.stats().wal_syncs, vfs.sync_count()), before);
    // A vacuum lost in a crash leaves only garbage, which vacuum removes again.
    drop(engine);
    vfs.crash(Crash::LoseUnsynced);
    let engine = open(&vfs, false).unwrap();
    assert_eq!(get(&engine, 1, "k", None).as_deref(), Some("19"));
    engine.check().unwrap();
    assert!(vacuum_all(&engine).removed > 0);
    assert_eq!(get(&engine, 1, "k", None).as_deref(), Some("19"));
}

#[test]
fn checkpoints_run_while_commits_sync() {
    // The real file system: a checkpoint deletes WAL segments while other
    // threads may be syncing outside the latch.
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("cluster");
    let vfs: Arc<dyn Vfs> = Arc::new(crate::vfs::OsVfs::new());
    let engine = Engine::open(
        Arc::clone(&vfs),
        &path,
        options(),
        true,
        "test",
        key().as_ref(),
    )
    .unwrap();
    let done = AtomicU64::new(0);
    std::thread::scope(|s| {
        for t in 0..4 {
            let (engine, done) = (&engine, &done);
            s.spawn(move || {
                for i in 0..150 {
                    let value = "v".repeat(300); // the WAL rotates and checkpoints often
                    commit(engine, &[put(1, &format!("t{t}-{i:03}"), &value)]);
                }
                done.fetch_add(1, Ordering::SeqCst);
            });
        }
        s.spawn(|| {
            // Every few milliseconds, as a busy server might: back to back,
            // checkpoints would keep the latch from the committers. Bounded,
            // so a failing committer cannot leave this running.
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(120);
            while done.load(Ordering::SeqCst) < 4 && std::time::Instant::now() < deadline {
                engine.checkpoint().unwrap();
                std::thread::sleep(std::time::Duration::from_millis(3));
            }
        });
    });
    let stats = engine.stats();
    assert_eq!(stats.commits, 600);
    assert!(stats.checkpoint_lsn > 0, "{stats:?}");
    assert_eq!(keys(&engine, 1).len(), 600);
    engine.check().unwrap();
    engine.close().unwrap();
    let engine = Engine::open(vfs, &path, options(), false, "test", key().as_ref()).unwrap();
    assert_eq!(keys(&engine, 1).len(), 600);
}

#[test]
fn crashes_during_concurrent_commits_keep_a_prefix_of_them() {
    for seed in 0..24u64 {
        let vfs = MemVfs::new();
        let engine = open(&vfs, true).unwrap();
        let acknowledged = std::sync::Mutex::new(Vec::new());
        std::thread::scope(|s| {
            for t in 0..4 {
                let (engine, acknowledged) = (&engine, &acknowledged);
                s.spawn(move || {
                    for i in 0..100_000 {
                        let key = format!("t{t}-{i:05}");
                        if engine.commit(&[put(1, &key, "v")], None).is_err() {
                            return; // the power went out
                        }
                        lock(acknowledged).push(key);
                    }
                });
            }
            std::thread::sleep(std::time::Duration::from_millis(2 + seed % 8));
            vfs.crash(Crash::Random(seed));
        });
        drop(engine);
        let engine = open(&vfs, false).unwrap();
        engine.check().unwrap();
        let recovered = keys(&engine, 1);
        // Every acknowledged commit survived...
        let acknowledged = acknowledged.into_inner().unwrap();
        for key in &acknowledged {
            assert!(
                recovered.binary_search(key).is_ok(),
                "seed {seed}: {key} lost"
            );
        }
        // ...and what survived is a prefix of the commits: each wrote one
        // key, so N recovered commits hold exactly N keys.
        assert_eq!(recovered.len() as u64, engine.last_ts(), "seed {seed}");
    }
}

// --- relaxed durability ------------------------------------------------------------------

/// Relaxed commits, with a short background sync interval.
fn relaxed() -> EngineOptions {
    EngineOptions {
        durability: Durability::Relaxed,
        sync_interval: std::time::Duration::from_millis(20),
        ..options()
    }
}

pub(super) fn open_with(vfs: &MemVfs, options: EngineOptions) -> Engine {
    let vfs = Arc::new(vfs.clone());
    Engine::open(vfs, dir(), options, true, "test", key().as_ref()).unwrap()
}

#[test]
fn relaxed_commits_return_before_their_sync_and_the_flusher_syncs_them() {
    let vfs = MemVfs::new();
    let engine = open_with(&vfs, relaxed());
    let wal = Arc::clone(engine.store.wal());
    let held = HeldSyncs::new(&vfs);
    // Returns, and is visible, although no sync can complete.
    let ts = commit(&engine, &[put(1, "a", "1")]);
    assert_eq!(engine.visible_ts(), ts);
    assert_eq!(get(&engine, 1, "a", None).as_deref(), Some("1"));
    assert!(wal.durable_lsn() < wal.next_lsn());
    drop(held);
    wait_until("the flusher syncs the log", || {
        wal.durable_lsn() == wal.next_lsn()
    });
}

#[test]
fn a_relaxed_loser_does_not_wait_for_the_winners_sync() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap(); // durable by default
    let base = commit(&engine, &[put(1, "a", "0")]);
    let snapshot = engine.snapshot();
    std::thread::scope(|s| {
        let held = HeldSyncs::new(&vfs);
        let engine = &engine;
        let winner = s.spawn(move || engine.commit(&[put(1, "a", "winner")], Some(snapshot.ts)));
        wait_until("the winner is appended", || engine.last_ts() == base + 1);
        // The relaxed loser reports its conflict at once, and makes the
        // winner visible without a sync.
        let err = engine
            .commit_with(
                &[put(1, "a", "loser")],
                Some(snapshot.ts),
                Durability::Relaxed,
            )
            .unwrap_err();
        assert!(matches!(err, Error::WriteConflict(_)), "{err}");
        assert_eq!(engine.visible_ts(), base + 1);
        // The winner itself still returns only once durable.
        assert!(!winner.is_finished());
        drop(held);
        assert_eq!(winner.join().unwrap().unwrap(), base + 1);
    });
    engine.release(snapshot.id);
}

#[test]
fn a_power_cut_loses_only_the_unsynced_relaxed_commits() {
    let vfs = MemVfs::new();
    let engine = open_with(&vfs, relaxed());
    let wal = Arc::clone(engine.store.wal());
    for i in 0..5 {
        commit(&engine, &[put(1, &format!("k{i}"), "v")]);
    }
    wait_until("the flusher syncs them", || {
        wal.durable_lsn() == wal.next_lsn()
    });
    let held = HeldSyncs::new(&vfs);
    for i in 5..10 {
        commit(&engine, &[put(1, &format!("k{i}"), "v")]);
    }
    // The power goes out before the next background sync completes.
    vfs.crash(Crash::LoseUnsynced);
    drop(held); // the flusher's sync now fails on the dead handle, and it stops
    drop(engine);
    let engine = open(&vfs, false).unwrap();
    assert_eq!(keys(&engine, 1), ["k0", "k1", "k2", "k3", "k4"]);
    engine.check().unwrap();
}

#[test]
fn relaxed_commits_survive_a_crash_of_the_process() {
    // A process that dies keeps what it wrote to the operating system: here,
    // no simulated power cut, and no background sync either.
    let vfs = MemVfs::new();
    let options = EngineOptions {
        sync_interval: std::time::Duration::from_secs(3600),
        ..relaxed()
    };
    let engine = open_with(&vfs, options);
    let syncs = vfs.sync_count();
    for i in 0..10 {
        commit(&engine, &[put(1, &format!("k{i:02}"), "v")]);
    }
    assert_eq!(vfs.sync_count(), syncs, "relaxed commits wait for no sync");
    drop(engine); // no close, so no checkpoint
    let engine = open(&vfs, false).unwrap();
    assert_eq!(keys(&engine, 1).len(), 10);
}

// --- checkpoints that do not hold the latch (M7 design, step 1) ------------------------------

#[test]
fn reads_and_commits_go_on_while_a_checkpoint_waits_for_the_disk() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    for i in 0..100 {
        commit(&engine, &[put(1, &format!("k{i:03}"), "v")]);
    }
    std::thread::scope(|s| {
        let held = HeldSyncs::new(&vfs);
        let engine = &engine;
        let checkpoint = s.spawn(move || engine.checkpoint());
        wait_until("the checkpoint wrote its pages and syncs", || {
            vfs.held_syncs() > 0 && engine.stats().dirty_pages == 0
        });
        // In a thread of its own: if they waited for the latch, the test
        // reports it, instead of waiting forever.
        let (went_on, wait) = std::sync::mpsc::channel();
        s.spawn(move || {
            let read = get(engine, 1, "k007", None);
            // A relaxed commit waits for no sync: only for the latch.
            engine
                .commit_with(&[put(1, "new", "x")], None, Durability::Relaxed)
                .unwrap();
            went_on.send(read).unwrap();
        });
        let read = wait.recv_timeout(std::time::Duration::from_secs(30));
        let waiting = !checkpoint.is_finished();
        drop(held);
        let read = read.expect("a read or a commit waited for the checkpoint");
        assert_eq!(read.as_deref(), Some("v"));
        assert!(waiting, "the checkpoint was still syncing");
        checkpoint.join().unwrap().unwrap();
    });
    assert_eq!(get(&engine, 1, "new", None).as_deref(), Some("x"));
    engine.close().unwrap();
    let engine = open(&vfs, false).unwrap();
    assert_eq!(keys(&engine, 1).len(), 101);
    engine.check().unwrap();
}

#[test]
fn a_checkpoint_passes_over_pages_changed_after_it_began() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    for i in 0..200 {
        commit(&engine, &[put(1, &format!("k{i:03}"), "first")]);
    }
    engine.checkpoint().unwrap(); // the disk has a version of each page
    let change = |i: usize, value: &str| commit(&engine, &[put(1, &format!("k{i:03}"), value)]);
    for i in [50, 100, 150] {
        change(i, "before");
    }
    let begun = {
        let _w = engine.exclusive(Holder::Checkpoint);
        engine.store.begin_checkpoint().unwrap()
    };
    // Committed after the checkpoint began: its leaf goes into the log whole,
    // and the checkpoint leaves it to the log.
    commit(&engine, &[put(1, "k100", "after")]);
    engine.store.wal().sync(begun.redo_lsn()).unwrap();
    let mut written = 0;
    for i in 0..begun.pages() {
        let copy = engine.store.pager().checkpoint_copy(&begun, i);
        if let Some(copy) = copy {
            engine.store.pager().checkpoint_write(copy).unwrap();
            written += 1;
        }
    }
    assert!(written < begun.pages(), "{written} of {}", begun.pages());
    engine.store.finish_checkpoint(&begun).unwrap();
    assert_eq!(engine.stats().checkpoint_lsn, begun.redo_lsn());
    assert!(engine.stats().dirty_pages > 0);
    // Recovery starts at the checkpoint and finds the leaf in the log.
    drop(engine);
    vfs.crash(Crash::LoseUnsynced);
    let engine = open(&vfs, false).unwrap();
    for (key, value) in [("k050", "before"), ("k100", "after"), ("k101", "first")] {
        assert_eq!(get(&engine, 1, key, None).as_deref(), Some(value));
    }
    assert_eq!(keys(&engine, 1).len(), 200);
    engine.check().unwrap();
}

/// Read every page that the last checkpoint counts from the disk, as a backup
/// does.
fn read_the_disk(engine: &Engine, vfs: &MemVfs) -> Vec<Lsn> {
    let pager = engine.store.pager();
    let count = pager.saved().unwrap().0.page_count;
    let mut reader = pager.raw_reader(vfs, &dir().join(DATA_FILE)).unwrap();
    let mut stored = Vec::new();
    (0..count)
        .map(|id| match reader.read(id, &mut stored) {
            Ok(lsn) => lsn,
            Err(e) => panic!("page {id} of {count}: {e}"),
        })
        .collect()
}

#[test]
fn a_checkpoint_writes_every_new_page_also_if_it_changed_since() {
    // Found by a backup during writes (M7 design, step 7): pages added since
    // the last checkpoint that changed after this one began were left to the
    // log, like others, but the disk had nothing in their place. The backup
    // took that for damage, and the cluster went read-only.
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let write_all = |value: &str| {
        let ops: Vec<Op> = (0..800)
            .map(|i| put(1, &format!("k{i:03}"), value))
            .collect();
        commit(&engine, &ops);
    };
    write_all("before");
    let checkpoint_with = |meanwhile: &dyn Fn()| {
        let begun = {
            let _w = engine.exclusive(Holder::Checkpoint);
            engine.store.begin_checkpoint().unwrap()
        };
        engine.store.wal().sync(begun.redo_lsn()).unwrap();
        meanwhile();
        let mut written = 0;
        for i in 0..begun.pages() {
            if let Some(copy) = engine.store.pager().checkpoint_copy(&begun, i) {
                engine.store.pager().checkpoint_write(copy).unwrap();
                written += 1;
            }
        }
        engine.store.finish_checkpoint(&begun).unwrap();
        (written, begun.pages())
    };
    let (written, pages) = checkpoint_with(&|| write_all("during"));
    assert_eq!(written, pages, "all of them were new");
    let count = read_the_disk(&engine, &vfs).len();
    assert!(count > 8, "only {count} pages");
    let scrubbed = engine.scrub(0, u64::MAX).unwrap();
    assert!(scrubbed.next.is_none() && scrubbed.healed.is_empty() && scrubbed.damaged.is_empty());
    // Now the disk has a version of each, so the log is enough again.
    write_all("before the next");
    let (written, pages) = checkpoint_with(&|| write_all("during the next"));
    assert!(written < pages, "{written} of {pages}");
    read_the_disk(&engine, &vfs);
    drop(engine);
    vfs.crash(Crash::LoseUnsynced);
    let engine = open(&vfs, false).unwrap();
    assert_eq!(keys(&engine, 1).len(), 800);
    assert_eq!(
        get(&engine, 1, "k123", None).as_deref(),
        Some("during the next")
    );
    engine.check().unwrap();
}

#[test]
fn a_page_added_again_after_a_rollback_is_new() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    commit(&engine, &[put(1, "k", "v")]);
    engine.checkpoint().unwrap();
    let store = &engine.store;
    let add = |keep: bool| {
        let _w = engine.exclusive(Holder::Other);
        let txn = store.begin().unwrap();
        let id = txn.pager().allocate(PageType::Overflow).unwrap().id();
        if keep {
            txn.append().unwrap();
        } else {
            txn.rollback();
        }
        id
    };
    let steps = |meanwhile: &dyn Fn()| {
        let begun = {
            let _w = engine.exclusive(Holder::Checkpoint);
            store.begin_checkpoint().unwrap()
        };
        store.wal().sync(begun.redo_lsn()).unwrap();
        meanwhile();
        for i in 0..begun.pages() {
            if let Some(copy) = store.pager().checkpoint_copy(&begun, i) {
                store.pager().checkpoint_write(copy).unwrap();
            }
        }
        store.finish_checkpoint(&begun).unwrap();
    };
    // The checkpoint finds the page that was given up, and may write it.
    let given_up = add(false);
    steps(&|| {});
    let id = add(true);
    assert_eq!(id, given_up);
    let added = store.wal().next_lsn();
    steps(&|| {
        let _w = engine.exclusive(Holder::Other);
        let txn = store.begin().unwrap();
        txn.pager().write(id).unwrap().body_mut()[0] = 1;
        txn.append().unwrap();
    });
    // What the disk has there now is the page that was added, not the other.
    let on_disk = read_the_disk(&engine, &vfs);
    let lsn = on_disk[usize::try_from(id).unwrap()];
    assert!(lsn > 0 && lsn <= added, "LSN {lsn}, added before {added}");
}

#[test]
fn a_checkpoint_makes_the_log_of_the_pages_it_passed_over_durable() {
    // A page that was dirty when the checkpoint began and changed after it is
    // not written: only the log has it. A relaxed commit leaves that log
    // unsynced; were it lost after the meta page names the new redo point,
    // the page as that point left it would be lost too. So the power goes out
    // after every single step with which the checkpoint finishes.
    for steps in 0.. {
        let vfs = MemVfs::new();
        let options = EngineOptions {
            sync_interval: std::time::Duration::from_secs(3600),
            ..relaxed()
        };
        let engine = open_with(&vfs, options);
        for i in 0..200 {
            commit(&engine, &[put(1, &format!("k{i:03}"), "first")]);
        }
        engine.checkpoint().unwrap(); // a new page would be written all the same
        commit(&engine, &[put(1, "k099", "before")]);
        commit(&engine, &[put(1, "k100", "before")]);
        let begun = {
            let _w = engine.exclusive(Holder::Checkpoint);
            engine.store.begin_checkpoint().unwrap()
        };
        let wal = engine.store.wal();
        wal.sync(begun.redo_lsn()).unwrap(); // before the commit, or it syncs that, too
        commit(&engine, &[put(1, "k100", "after")]);
        let mut written = 0;
        for i in 0..begun.pages() {
            if let Some(copy) = engine.store.pager().checkpoint_copy(&begun, i) {
                engine.store.pager().checkpoint_write(copy).unwrap();
                written += 1;
            }
        }
        assert!(written < begun.pages(), "{written} of {}", begun.pages());
        assert!(wal.durable_lsn() < wal.next_lsn(), "nothing else synced it");
        vfs.set_faults(Faults {
            stop_after: Some(steps),
            ..Faults::default()
        });
        let finished = engine.store.finish_checkpoint(&begun).is_ok();
        drop(engine);
        vfs.crash(Crash::LoseUnsynced);
        vfs.set_faults(Faults::default());
        let engine = open(&vfs, false).unwrap();
        engine.check().unwrap();
        for (key, value) in [("k099", "before"), ("k101", "first")] {
            let found = get(&engine, 1, key, None);
            assert_eq!(found.as_deref(), Some(value), "after {steps} steps");
        }
        // The relaxed commit itself may be lost, but not by a checkpoint.
        let found = get(&engine, 1, "k100", None);
        let allowed = ["after", if finished { "after" } else { "before" }];
        assert!(allowed.contains(&found.as_deref().unwrap()), "{found:?}");
        assert_eq!(keys(&engine, 1).len(), 200);
        if finished {
            assert!(steps > 3, "only {steps} steps");
            break;
        }
    }
}

/// `wants_another` needs a checkpoint that holds the latch from start to end.
/// It runs in a thread of its own at the worst moment of one that does not:
/// that one has copied its pages, a commit changed one of them since, and the
/// copies are not written yet. If it did not wait, it would write the changed
/// page and delete its log, and the older copy would then replace the page.
/// `patience`: when it would be done, if it did not wait.
fn another_checkpoint_waits(
    vfs: MemVfs,
    engine: Engine,
    patience: std::time::Duration,
    wants_another: impl Fn(&Engine) + Sync,
) {
    commit(&engine, &[put(1, "changing", "before")]);
    let waits = std::thread::scope(|s| {
        // As `Engine::checkpoint` does it.
        let running = lock(&engine.checkpointing);
        let begun = {
            let _w = engine.exclusive(Holder::Checkpoint);
            engine.store.begin_checkpoint().unwrap()
        };
        engine.store.wal().sync(begun.redo_lsn()).unwrap();
        let pager = engine.store.pager();
        let copies: Vec<_> = (0..begun.pages())
            .filter_map(|i| pager.checkpoint_copy(&begun, i))
            .collect();
        commit(&engine, &[put(1, "changing", "after")]);
        let other = s.spawn(|| wants_another(&engine));
        std::thread::sleep(patience);
        let waits = !other.is_finished(); // and commits go on meanwhile
        if waits {
            commit(&engine, &[put(1, "meanwhile", "v")]);
        }
        for copy in copies {
            pager.checkpoint_write(copy).unwrap();
        }
        engine.store.finish_checkpoint(&begun).unwrap();
        drop(running);
        other.join().unwrap();
        waits
    });
    drop(engine);
    vfs.crash(Crash::KeepUnsynced); // the late copies, too
    let engine = open(&vfs, false).unwrap();
    let found = get(&engine, 1, "changing", None);
    assert_eq!(found.as_deref(), Some("after"), "a commit was lost");
    assert!(waits, "two checkpoints ran at once");
    engine.check().unwrap();
}

#[test]
fn a_compaction_waits_for_a_running_checkpoint_to_cut_the_file() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    for tree in 1..3 {
        let ops: Vec<Op> = (0..400)
            .map(|i| put(tree, &format!("k{i:03}"), &"v".repeat(100)))
            .collect();
        commit(&engine, &ops);
    }
    commit(&engine, &[Op::DropTree { tree: 2 }]);
    while !engine.vacuum(10_000).unwrap().finished {}
    engine.start_compaction();
    let at_the_cut = || format!("{:?}", lock(&engine.compaction)).contains("Cut");
    while !at_the_cut() {
        assert!(!engine.compact_step(64).unwrap().finished);
    }
    let patience = std::time::Duration::from_millis(50);
    another_checkpoint_waits(vfs, engine, patience, |engine| {
        while !engine.compact_step(64).unwrap().finished {}
    });
}

#[test]
fn the_scrubber_waits_for_a_running_checkpoint_to_repair_a_meta_page() {
    for id in 0..FIRST_DATA_PAGE {
        let vfs = MemVfs::new();
        let engine = open(&vfs, true).unwrap();
        commit(&engine, &[put(1, "k", "v")]);
        engine.checkpoint().unwrap();
        let file = vfs.open(&dir().join(DATA_FILE), OpenMode::Open).unwrap();
        file.write_all_at(&[0xFF; 64], id * 4096 + 512).unwrap();
        // It reads a damaged page several times, with pauses.
        let patience = std::time::Duration::from_millis(500);
        another_checkpoint_waits(vfs, engine, patience, |engine| {
            // Unless the running checkpoint wrote that very page meanwhile.
            let done = engine.scrub(id, 1).unwrap();
            assert!(done.damaged.is_empty(), "{done:?}");
        });
    }
}

#[test]
fn the_maintenance_job_checkpoints_at_the_size_and_commits_at_twice_it() {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let size = options().checkpoint_wal_size;
    let since = || {
        let stats = engine.stats();
        stats.wal_lsn - stats.checkpoint_lsn
    };
    let value = "x".repeat(1500);
    let mut n = 0;
    let mut commit_one = || {
        commit(&engine, &[put(1, &format!("k{n:05}"), &value)]);
        n += 1;
        assert!(n < 100_000, "the log does not grow");
    };
    assert!(!engine.checkpoint_if_due().unwrap());
    while since() < size {
        commit_one();
    }
    assert_eq!(
        engine.checkpoints().done,
        0,
        "commits wait for twice the size"
    );
    assert!(engine.checkpoint_if_due().unwrap());
    assert_eq!(engine.checkpoints().done, 1);
    assert!(!engine.checkpoint_if_due().unwrap());
    // Nobody calls it now: commits do it themselves, at twice the size.
    let mut most = 0;
    while engine.checkpoints().done == 1 {
        most = most.max(since());
        commit_one();
    }
    assert!(most > 2 * size - 64 * 1024, "{most} of {}", 2 * size);
    engine.check().unwrap();
}

#[test]
fn an_update_logs_the_bytes_that_changed_not_the_page() {
    // A write in place changes a few hundred bytes of its leaf: the new cell,
    // the slots after it and the leaf's header. The log holds those.
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    let ops: Vec<Op> = (0..300)
        .map(|i| put(1, &format!("k{i:03}"), &"v".repeat(60)))
        .collect();
    commit(&engine, &ops);
    engine.checkpoint().unwrap();
    // The first change of a page after a checkpoint logs it whole.
    commit(&engine, &[put(1, "k150", &"w".repeat(60))]);
    let before = engine.stats().wal_written;
    commit(&engine, &[put(1, "k150", &"x".repeat(60))]);
    let logged = engine.stats().wal_written - before;
    assert!(logged < 1024, "{logged} bytes, for pages of 4096");
}

#[test]
fn a_page_that_changes_while_its_copy_is_written_stays_dirty() {
    // M7 design, step 1b: a checkpoint writes a copy of a page after letting
    // the latch go. A commit may change the page meanwhile; then the page is
    // not marked clean, and its change is not lost.
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    for i in 0..50 {
        commit(&engine, &[put(1, &format!("k{i:02}"), "v")]);
    }
    let begun = {
        let _w = engine.exclusive(Holder::Checkpoint);
        engine.store.begin_checkpoint().unwrap()
    };
    engine.store.wal().sync(begun.redo_lsn()).unwrap();
    let pager = engine.store.pager();
    let copies: Vec<_> = (0..begun.pages())
        .filter_map(|i| pager.checkpoint_copy(&begun, i))
        .collect();
    assert!(!copies.is_empty());
    commit(&engine, &[put(1, "k10", "changed")]);
    for copy in copies {
        pager.checkpoint_write(copy).unwrap();
    }
    assert!(
        engine.stats().dirty_pages > 0,
        "the changed leaf stays dirty"
    );
    engine.store.finish_checkpoint(&begun).unwrap();
    engine.checkpoint().unwrap();
    assert_eq!(engine.stats().dirty_pages, 0);
    drop(engine);
    vfs.crash(Crash::LoseUnsynced);
    let engine = open(&vfs, false).unwrap();
    assert_eq!(get(&engine, 1, "k10", None).as_deref(), Some("changed"));
    assert_eq!(keys(&engine, 1).len(), 50);
    engine.check().unwrap();
}
