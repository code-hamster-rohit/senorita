//! Walking over all trees while they change (`walk.rs`): checks, the census of
//! the pages, and compactions.

use super::tests::{commit, open, put};
use super::walk::{Pages, Position, Spot};
use super::*;
use crate::btree::Along;
use crate::pager::{PageType, SPACE_SLOT};
use crate::vfs::{MemVfs, OpenMode};

/// Trees 1 to 3, each with some leaves.
fn three_trees() -> (MemVfs, Engine) {
    let vfs = MemVfs::new();
    let engine = open(&vfs, true).unwrap();
    for tree in 1..=3 {
        let op = |n| put(tree, &format!("key-{n:03}"), &"x".repeat(100));
        commit(&engine, &(0..200).map(op).collect::<Vec<_>>());
    }
    (vfs, engine)
}

/// Walk on until it is in the middle of tree 2.
fn walk_into_tree_2(engine: &Engine, at: &mut Position, along: &mut dyn Along) {
    let there = |at: &Position| {
        matches!(at.spot, Spot::Tree { number: 2, .. })
            && at.key.as_deref().is_some_and(|key| key > b"key-1")
    };
    while !there(at) {
        engine
            .walk_on(at, along)
            .unwrap()
            .expect("it comes to tree 2");
    }
}

/// Drop tree 2, and free its pages.
fn lose_tree_2(engine: &Engine) {
    commit(engine, &[Op::DropTree { tree: 2 }]);
    let mut freed = 0;
    for _ in 0..2 {
        while {
            let report = engine.vacuum(1000).unwrap();
            freed += report.trees_freed;
            !report.finished
        } {}
    }
    assert_eq!(freed, 1);
}

#[test]
fn a_page_that_two_trees_have_is_damage() {
    let (_vfs, engine) = three_trees();
    assert_eq!(engine.check_space().unwrap().lost, 0);
    let ts = engine.last_ts();
    let root = engine.root_at(1, ts).unwrap().unwrap();
    let txn = engine.store.begin().unwrap();
    let directory = engine.directory().unwrap();
    directory.put(&dir_key(9), ts, &root_value(root)).unwrap();
    txn.commit().unwrap();
    let err = engine.check_space().unwrap_err();
    let what = format!("page {root} is used in two places");
    assert!(err.to_string().contains(&what), "{err}");
    let err = engine.check().unwrap_err();
    assert!(err.to_string().contains("share root page"), "{err}");
}

#[test]
fn a_walk_goes_on_with_the_next_tree_when_its_own_is_gone() {
    let (_vfs, engine) = three_trees();
    let census = engine.store.pager().start_census();
    let mut pages = Pages::new(|id, again| census.found(id, again));
    let mut at = Position::START;
    walk_into_tree_2(&engine, &mut at, &mut pages);
    lose_tree_2(&engine);
    // It sees all of tree 3, and not only what comes after that key.
    while engine.walk_on(&mut at, &mut pages).unwrap().is_some() {}
    assert!(census.look_at_free_list(&mut || false).unwrap());
    let sum = census.sum().unwrap();
    drop(census);
    assert_eq!(sum.lost, 0);
    assert_eq!(engine.check_space().unwrap(), sum);
}

#[test]
fn a_leaf_of_a_tree_that_is_gone_is_not_moved() {
    let (_vfs, engine) = three_trees();
    let mut at = Position::START;
    walk_into_tree_2(&engine, &mut at, &mut Pages::new(|_, _| Ok(())));
    lose_tree_2(&engine);
    // As if a compaction had just found it there.
    engine.start_compaction();
    let pager = engine.store.pager();
    while pager.root(SPACE_SLOT) == 0 {
        assert!(!engine.compact_step(1).unwrap().finished);
    }
    let (tree, limit) = (engine.root_at(3, engine.last_ts()), pager.used_pages());
    assert!(limit < pager.page_count() - 5, "there is room to move to");
    let mut moved = 0;
    let key = at.key.as_deref();
    assert!(!engine.move_leaf(at.spot, key, limit, &mut moved).unwrap());
    assert_eq!(moved, 0);
    assert_eq!(
        engine.root_at(3, engine.last_ts()).unwrap(),
        tree.unwrap(),
        "tree 3 is where it was"
    );
    while !engine.compact_step(64).unwrap().finished {}
    let trees = engine.check().unwrap();
    assert_eq!(trees, [(1, 200), (3, 200)]);
    let space = engine.check_space().unwrap();
    assert_eq!((space.free, space.lost), (0, 0));
}

#[test]
fn checks_that_run_at_once_do_not_confuse_each_other() {
    let (_vfs, engine) = three_trees();
    let alone = engine.check_space().unwrap();
    std::thread::scope(|threads| {
        for _ in 0..3 {
            threads.spawn(|| {
                for _ in 0..5 {
                    assert_eq!(engine.check_space().unwrap(), alone);
                }
            });
        }
    });
}

#[test]
fn a_compaction_that_meets_damage_is_given_up() {
    let (vfs, engine) = three_trees();
    lose_tree_2(&engine);
    let root = engine.root_at(3, engine.last_ts()).unwrap().unwrap();
    let page_size = engine.store.pager().page_size();
    engine.close().unwrap();
    let file = vfs.open(&dir().join(DATA_FILE), OpenMode::Open).unwrap();
    let mut good = vec![0; page_size];
    let at = root * page_size as u64;
    file.read_exact_at(&mut good, at).unwrap();
    file.write_all_at(&vec![7; page_size], at).unwrap();

    let engine = open(&vfs, false).unwrap();
    let free = engine.stats().free_pages;
    assert!(free > 5);
    for _ in 0..2 {
        engine.start_compaction();
        let err = loop {
            match engine.compact_step(64) {
                Ok(step) => assert!(!step.finished),
                Err(e) => break e,
            }
        };
        assert!(matches!(err, Error::Corruption(_)), "{err}");
        // It has changed nothing, and does not come back by itself.
        assert!(!engine.is_compacting());
        assert_eq!(engine.stats().free_pages, free);
    }
    // New pages come from the list, which is right.
    commit(&engine, &[put(1, "large", &"y".repeat(9_000))]);
    assert!(engine.stats().free_pages < free);
    engine.close().unwrap();
    file.write_all_at(&good, at).unwrap();
    let engine = open(&vfs, false).unwrap();
    engine.start_compaction();
    while !engine.compact_step(64).unwrap().finished {}
    assert_eq!(engine.check().unwrap(), [(1, 201), (3, 200)]);
    let space = engine.check_space().unwrap();
    assert_eq!((space.free, space.lost), (0, 0));
}

#[test]
fn the_free_list_can_be_checked_alone() {
    let (vfs, engine) = three_trees();
    lose_tree_2(&engine);
    engine.check_free_list().unwrap();
    let root = engine.root_at(3, engine.last_ts()).unwrap().unwrap();
    let pager = engine.store.pager();
    let page_size = pager.page_size();
    // The next new page comes from the head of the list.
    let txn = engine.store.begin().unwrap();
    let free = pager.allocate(PageType::BTreeLeaf).unwrap().id();
    txn.rollback();
    engine.close().unwrap();
    let file = vfs.open(&dir().join(DATA_FILE), OpenMode::Open).unwrap();
    let spoil = |page: PageId| {
        file.write_all_at(&vec![7; page_size], page * page_size as u64)
            .unwrap();
    };

    spoil(root);
    let engine = open(&vfs, false).unwrap();
    engine.check_space().unwrap_err();
    engine.check_free_list().unwrap(); // which has nothing to do with that
    engine.close().unwrap();

    spoil(free);
    let engine = open(&vfs, false).unwrap();
    let err = engine.check_free_list().unwrap_err().to_string();
    let what = format!("the free list points at page {free}");
    assert!(err.contains(&what), "{err}");
    engine.give_up_free_list().unwrap();
    engine.check_free_list().unwrap(); // there is none
}

fn dir() -> &'static Path {
    Path::new("cluster")
}
