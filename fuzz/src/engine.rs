//! The engine's targets (M7 design, step 6, targets 1 to 11).
//!
//! Files are put on the in-memory file system and opened through the
//! engine's public entry points, so that every check that a real file meets
//! is in the path. A damaged or changed file may make the engine say
//! `Corruption`, `Format` or `Key` ([`refused`]); anything else, and any
//! panic, is a finding.

use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};

use senorita_core::btree::BTree;
use senorita_core::checksum::crc32c;
use senorita_core::crypto::{
    Cipher, KEY_BACKUP, KEY_FILE, KeyRing, KeySource, Keys, Secret, Unlock,
};
use senorita_core::engine::{BackupReport, Engine, EngineOptions, Op, hex};
use senorita_core::mvcc;
use senorita_core::pager::{PageType, Pager, PagerOptions};
use senorita_core::restore::{Plan, restore};
use senorita_core::salvage::Salvage;
use senorita_core::store::{Store, StoreOptions};
use senorita_core::vfs::{Crash, MemVfs, Vfs, read_file, write_file_atomic};
use senorita_core::wal::{KIND_COMMIT, Replay, Wal, WalOptions};
use senorita_core::{Error, Result};

use crate::input::Input;

const PAGE: usize = 4096;
/// The smallest log segments the engine's own tests use.
const SEGMENT: u64 = 64 * 1024;
const OWNER: &str = "fuzz";
/// The key of the encrypted 1.0.0 fixture (`tests/compat/1.0.0/make.py`):
/// the SHA-256 of "senorita 1.0.0 compatibility fixture". Its key files are
/// seeds of [`keyfile`], which opens them with it.
const FIXTURE_KEY: [u8; 32] = [
    0xE7, 0x63, 0x98, 0xCC, 0xF1, 0x34, 0x60, 0xB9, 0xCB, 0x89, 0x39, 0x7C, 0x89, 0xA5, 0x13, 0xBF,
    0x14, 0x65, 0x6A, 0x2B, 0xE8, 0xC0, 0xE3, 0x45, 0x3D, 0xB6, 0x1C, 0xD4, 0xCB, 0xB5, 0x16, 0x4F,
];

/// What a damaged or changed file may make the engine say.
fn refused(error: &Error) -> bool {
    matches!(
        error,
        Error::Corruption(_) | Error::Format(_) | Error::Key(_)
    )
}

/// The value, or `None` for a refusal; any other error is a finding.
fn check<T>(what: &str, result: Result<T>) -> Option<T> {
    match result {
        Ok(value) => Some(value),
        Err(error) if refused(&error) => None,
        Err(error) => panic!("{what}: a damaged file made the engine say {error:?}"),
    }
}

fn pager_options() -> PagerOptions {
    PagerOptions {
        page_size: PAGE,
        cache_pages: 64,
    }
}

fn store_options() -> StoreOptions {
    StoreOptions {
        pager: pager_options(),
        wal: WalOptions {
            segment_size: SEGMENT,
        },
        ..StoreOptions::default()
    }
}

fn engine_options() -> EngineOptions {
    EngineOptions {
        store: store_options(),
        checkpoint_wal_size: 4 * SEGMENT,
        ..EngineOptions::default()
    }
}

/// Write a file, and its folder.
fn put(vfs: &MemVfs, path: &Path, data: &[u8]) {
    if let Some(dir) = path.parent().filter(|dir| !dir.as_os_str().is_empty()) {
        vfs.create_dir_all(dir)
            .expect("the in-memory file system makes any folder");
    }
    write_file_atomic(vfs, path, data).expect("the in-memory file system takes any file");
}

/// Copy the folder `dir` of `from`, with everything in it, into `to`.
fn copy_tree(from: &MemVfs, to: &MemVfs, dir: &Path) {
    to.create_dir_all(dir).expect("a folder");
    for name in from.list_dir(dir).expect("a folder of the template") {
        let path = dir.join(&name);
        match read_file(from, &path) {
            Ok(data) => put(to, &path, &data),
            Err(_) => copy_tree(from, to, &path),
        }
    }
}

/// A new data file, with one page of `kind` in it, whose id it returns.
fn one_page(kind: PageType) -> (Arc<Pager>, u64) {
    let vfs = MemVfs::new();
    let pager =
        Pager::create(&vfs, Path::new("data.sdb"), pager_options()).expect("a new data file");
    let id = pager.allocate(kind).expect("a page of a new file").id();
    (Arc::new(pager), id)
}

/// `image`, the size of a page, made to say that it is page `id` of `kind`,
/// as every page that the engine writes says; the rest is the input's.
fn as_page(image: &[u8], id: u64, kind: PageType) -> Vec<u8> {
    let mut page = image.to_vec();
    page.resize(PAGE, 0);
    page[4] = kind as u8;
    page[8..16].copy_from_slice(&id.to_le_bytes());
    page
}

/// Target 1: a data file, opened by the pager. Every page is read, and every
/// one that is a B+tree node is checked as the root of a tree.
pub fn data_file(data: &[u8]) {
    let vfs = MemVfs::new();
    let path = Path::new("data.sdb");
    put(&vfs, path, data);
    let Some(pager) = check("open", Pager::open(&vfs, path, pager_options())) else {
        return;
    };
    let pager = Arc::new(pager);
    let mut trees = 0;
    for id in 2..pager.page_count().min(512) {
        let Some(kind) = check("read", pager.read(id).map(|page| page.page_type())) else {
            continue;
        };
        if matches!(kind, PageType::BTreeLeaf | PageType::BTreeInternal) && trees < 16 {
            trees += 1;
            if let Some(tree) = check("open a tree", BTree::open(Arc::clone(&pager), id)) {
                check("check a tree", tree.check());
            }
        }
    }
}

/// Target 2: one page image as the root of a tree. It goes into a new data
/// file the way recovery puts a page from the log, so no checksum stands
/// before the node decoder. The first byte chooses a leaf or an internal node,
/// then comes a key to search for, then the page. The tree is read, and then
/// changed with that key: no change may panic either, whatever the page holds.
pub fn node(data: &[u8]) {
    let mut input = Input::new(data);
    let kind = if input.flag() {
        PageType::BTreeInternal
    } else {
        PageType::BTreeLeaf
    };
    let probe = input.piece(64).to_vec();
    let (pager, id) = one_page(kind);
    let image = as_page(input.rest(), id, kind);
    pager
        .restore_page(id, &image, 1)
        .expect("an image of the right type and id");
    let Some(tree) = check("open", BTree::open(Arc::clone(&pager), id)) else {
        return;
    };
    let sound = check("check", tree.check()).is_some();
    check("get", tree.get(&probe));
    for reverse in [false, true] {
        let (from, to) = (Bound::Included(&probe[..]), Bound::Unbounded);
        if let Some(entries) = check("range", tree.range(from, to, reverse)) {
            // Wrong links can lead in a circle, so it may not end.
            for entry in entries.take(1000) {
                if check("next", entry).is_none() {
                    break;
                }
            }
        }
    }
    check("delete", tree.delete(&probe));
    for len in [0, 100, PAGE] {
        let value = vec![0xAB; len];
        let done = check("insert", tree.insert(&probe, &value));
        if sound {
            done.expect("a sound tree takes it");
            tree.check().expect("and stays sound");
            assert_eq!(tree.get(&probe).expect("a sound tree"), Some(value));
        }
    }
    let done = check("delete", tree.delete(&probe));
    if sound {
        assert_eq!(done, Some(true));
        tree.check().expect("still sound");
    }
}

/// Target 3: a log segment, opened and read record by record.
pub fn wal_segment(data: &[u8]) {
    let vfs = Arc::new(MemVfs::new());
    put(&vfs, Path::new("wal/0000000000000001.wal"), data);
    check(
        "recover",
        Wal::recover(
            vfs,
            Path::new("wal"),
            WalOptions {
                segment_size: SEGMENT,
            },
            0,
            KeyRing::new(None),
            |_record| Ok(Replay::Continue),
        ),
    );
}

/// The format of a commit record (docs/format.md, section 4.3): its first
/// byte, and how a page in it is changed.
const COMMIT_FORMAT: u8 = 2;
const PAGE_WHOLE: u8 = 0;
const PAGE_DELTA: u8 = 1;

/// Target 4: a store's log, replayed. The input is a list of steps on a store
/// with one tree: commits that write to the tree, checkpoints, and records
/// that the input writes into the log itself, among them commit records of
/// its own making. Then the process "crashes", and the store is opened again:
/// recovery replays what the log holds.
pub fn store(data: &[u8]) {
    let mut input = Input::new(data);
    let vfs = MemVfs::new();
    let files = || -> Arc<dyn Vfs> { Arc::new(vfs.clone()) };
    let dir = Path::new("cluster");
    let store =
        Store::create(files(), dir, store_options(), KeyRing::new(None)).expect("a new store");
    {
        let txn = store.begin().expect("a batch");
        let tree = BTree::create(Arc::clone(txn.pager())).expect("a tree");
        txn.pager().set_root(0, tree.root());
        txn.commit().expect("its commit");
    }
    let mut steps = 0;
    while !input.is_empty() && steps < 32 {
        steps += 1;
        // A step that fails, as a commit too large for the tree, does no harm.
        match input.byte() % 6 {
            0 | 1 => {
                let key = input.piece(64).to_vec();
                let value = input.piece(2 * PAGE).to_vec();
                let _ = write(&store, |tree| tree.insert(&key, &value).map(drop));
            }
            2 => {
                let key = input.piece(64).to_vec();
                let _ = write(&store, |tree| tree.delete(&key).map(drop));
            }
            3 => {
                let _ = store.checkpoint();
            }
            4 => {
                let kind = if input.flag() {
                    KIND_COMMIT
                } else {
                    input.byte()
                };
                let payload = input.piece(2 * PAGE).to_vec();
                let _ = store.wal().commit(kind, &payload);
            }
            _ => {
                let payload = commit_record(&store, &mut input);
                let _ = store.wal().commit(KIND_COMMIT, &payload);
            }
        }
    }
    let crash = match input.byte() % 3 {
        0 => Crash::LoseUnsynced,
        1 => Crash::KeepUnsynced,
        seed => Crash::Random(u64::from(seed)),
    };
    drop(store);
    vfs.crash(crash);
    let Some((store, _)) = check(
        "recover",
        Store::open(files(), dir, store_options(), KeyRing::new(None)),
    ) else {
        return;
    };
    let pager = Arc::clone(store.pager());
    if let Some(tree) = check("open the tree", BTree::open(pager, store.pager().root(0))) {
        check("check the tree", tree.check());
    }
}

/// Run `change` on the store's tree in a batch, and commit it.
fn write(store: &Store, change: impl FnOnce(&BTree) -> Result<()>) -> Result<()> {
    let txn = store.begin()?;
    let tree = BTree::open(Arc::clone(txn.pager()), txn.pager().root(0))?;
    change(&tree)?;
    txn.pager().set_root(0, tree.root());
    txn.commit().map(drop)
}

/// A commit record of the current format: the store's state, with the input's
/// changes to some of its pages, whole or as deltas.
fn commit_record(store: &Store, input: &mut Input<'_>) -> Vec<u8> {
    let meta = store.pager().meta_state();
    let mut payload = vec![COMMIT_FORMAT];
    for value in [meta.page_count, meta.free_head, meta.free_count]
        .into_iter()
        .chain(meta.roots)
    {
        payload.extend_from_slice(&value.to_le_bytes());
    }
    let changes = u32::from(input.byte() % 3) + 1;
    payload.extend_from_slice(&changes.to_le_bytes());
    for _ in 0..changes {
        let id = u64::from(input.u16()) % meta.page_count.max(1);
        payload.extend_from_slice(&id.to_le_bytes());
        if input.flag() {
            // The page whole, packed: its bytes, then zeros to the end.
            payload.push(PAGE_WHOLE);
            let bytes = input.piece(PAGE);
            let mut packed = Vec::with_capacity(bytes.len() + 8);
            packed.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            packed.extend_from_slice(bytes);
            packed.extend_from_slice(&((PAGE - bytes.len()) as u32).to_le_bytes());
            payload.extend_from_slice(&(packed.len() as u32).to_le_bytes());
            payload.extend_from_slice(&packed);
        } else {
            payload.push(PAGE_DELTA);
            payload.extend_from_slice(&input.u32().to_le_bytes());
            let runs = input.piece(PAGE);
            payload.extend_from_slice(&(runs.len() as u32).to_le_bytes());
            payload.extend_from_slice(runs);
        }
    }
    payload
}

/// Target 5: page deltas, applied to a page as replay applies them. The first
/// byte says whether the delta names the version of the page that is there,
/// or a checksum of the input's; then come that checksum, the runs, and the
/// page.
pub fn delta(data: &[u8]) {
    let mut input = Input::new(data);
    let names_the_page = input.flag();
    let named = input.u32();
    let runs = input.piece(2 * PAGE).to_vec();
    let (pager, id) = one_page(PageType::Raw);
    let mut page = as_page(input.rest(), id, PageType::Raw);
    pager
        .restore_page(id, &page, 1)
        .expect("an image of the right type and id");
    // What the pool holds now: the image, with the LSN of its record.
    page[16..24].copy_from_slice(&1u64.to_le_bytes());
    let base = if names_the_page {
        crc32c(&page[4..])
    } else {
        named
    };
    if check("patch", pager.patch_page(id, base, &runs, 2)).is_some() {
        // Of any type that there is: a page that was free can become a node.
        let _ = pager
            .read(id)
            .expect("a page that replay accepted")
            .page_type();
    }
}

/// Target 6: a key file, opened with the fixture's key. The first byte: bit 0
/// writes the file's checksum again, so that what follows it is read; bit 1
/// writes the file as `KEYS.bak` as well.
pub fn keyfile(data: &[u8]) {
    let mut input = Input::new(data);
    let flags = input.byte();
    let mut file = input.rest().to_vec();
    if flags & 1 == 1 && file.len() >= 16 {
        let crc = crc32c(&file[16..]);
        file[12..16].copy_from_slice(&crc.to_le_bytes());
    }
    let vfs = MemVfs::new();
    let dir = Path::new("cluster");
    put(&vfs, &dir.join(KEY_FILE), &file);
    if flags & 2 == 2 {
        put(&vfs, &dir.join(KEY_BACKUP), &file);
    }
    let source = KeySource::Key(Secret::new(FIXTURE_KEY));
    check("load", Keys::load(&vfs, dir, &Unlock::Source(&source)));
}

/// Target 7: the text of a recovery key, given to a key file that has one.
pub fn recovery_key(data: &[u8]) {
    static FILES: OnceLock<MemVfs> = OnceLock::new();
    let dir = Path::new("cluster");
    let vfs = FILES.get_or_init(|| {
        let vfs = MemVfs::new();
        let source = KeySource::Key(Secret::new(FIXTURE_KEY));
        let mut keys = Keys::create(Cipher::best(), PAGE, &source).expect("new keys");
        keys.create_recovery_key().expect("a recovery key");
        vfs.create_dir_all(dir).expect("a folder");
        keys.save(&vfs, dir).expect("the key file");
        vfs
    });
    let text = String::from_utf8_lossy(data);
    check("load", Keys::load(vfs, dir, &Unlock::Recovery(&text)));
}

/// A cluster's backups and the log archive, made once and copied for each
/// input: a full backup, an incremental one on top of it, and the archived
/// log from after the full one.
struct Backups {
    files: MemVfs,
    full: BackupReport,
    incremental: BackupReport,
    archive: PathBuf,
}

fn backups() -> &'static Backups {
    static BACKUPS: OnceLock<Backups> = OnceLock::new();
    BACKUPS.get_or_init(|| {
        let files = MemVfs::new();
        let engine = Engine::open(
            Arc::new(files.clone()),
            Path::new("cluster"),
            engine_options(),
            true,
            OWNER,
            None,
        )
        .expect("a new cluster");
        engine
            .start_archive(Path::new("archive"))
            .expect("the archive");
        let archive = Path::new("archive").join(hex(&engine.history()));
        let commit = |from: u32, to: u32, size: usize| {
            for i in from..to {
                let ops = [Op::Put {
                    tree: 1,
                    key: i.to_be_bytes().to_vec(),
                    value: vec![(i % 251) as u8; size],
                }];
                engine.commit(&ops, None).expect("a commit");
            }
        };
        commit(0, 100, 200);
        let full = engine
            .backup(Path::new("full"), None, None)
            .expect("a full backup");
        commit(50, 150, 300);
        let incremental = engine
            .backup(Path::new("incremental"), Some(full.from), None)
            .expect("an incremental backup");
        // Enough log after the backups to fill segments, all archived.
        commit(100, 400, 600);
        for _ in 0..16 {
            engine.archive_step().expect("archiving");
        }
        engine.close().expect("closed");
        Backups {
            files,
            full,
            incremental,
            archive,
        }
    })
}

/// `data` changes the file `path` of a copy of the backups' folders `dirs`:
/// replaces it (first byte even), or changes some of its bytes, each given by
/// its offset and its new value (odd).
fn changed(dirs: [&str; 2], path: &Path, data: &[u8]) -> MemVfs {
    let template = backups();
    let vfs = MemVfs::new();
    for dir in dirs {
        copy_tree(&template.files, &vfs, Path::new(dir));
    }
    let mut input = Input::new(data);
    if input.flag() {
        let mut file = read_file(&vfs, path).unwrap_or_default();
        while !input.is_empty() && !file.is_empty() {
            let at = input.u32() as usize % file.len();
            file[at] = input.byte();
        }
        put(&vfs, path, &file);
    } else {
        put(&vfs, path, input.rest());
    }
    vfs
}

/// Target 8: an incremental backup's pages file, changed, restored on top of
/// its full backup.
pub fn backup(data: &[u8]) {
    let template = backups();
    let vfs = changed(
        ["full", "incremental"],
        Path::new("incremental/pages.sdb"),
        data,
    );
    let chain = [PathBuf::from("full"), PathBuf::from("incremental")];
    let plan = Plan {
        backups: &chain,
        end: template.incremental.to,
        archive: None,
        until: None,
        key: None,
        options: engine_options(),
    };
    check(
        "restore",
        restore(
            &(Arc::new(vfs) as Arc<dyn Vfs>),
            Path::new("restored"),
            &plan,
        ),
    );
}

/// Target 9: the log archive, one of its segments changed, read by a restore
/// that goes on from the full backup.
pub fn archive(data: &[u8]) {
    let template = backups();
    let mut segments = template
        .files
        .list_dir(&template.archive)
        .expect("the archive");
    segments.sort();
    let Some(name) =
        segments.get(usize::from(data.first().copied().unwrap_or(0)) % segments.len().max(1))
    else {
        return;
    };
    let vfs = changed(
        ["full", "archive"],
        &template.archive.join(name),
        data.get(1..).unwrap_or_default(),
    );
    let chain = [PathBuf::from("full")];
    let plan = Plan {
        backups: &chain,
        end: template.full.to,
        archive: Some(&template.archive),
        until: None,
        key: None,
        options: engine_options(),
    };
    check(
        "restore",
        restore(
            &(Arc::new(vfs) as Arc<dyn Vfs>),
            Path::new("restored"),
            &plan,
        ),
    );
}

/// Target 10: a damaged cluster's folder, salvaged: a data file, and log
/// segments, from the input.
pub fn salvage(data: &[u8]) {
    let mut input = Input::new(data);
    let data_file = input.piece(usize::from(u16::MAX)).to_vec();
    let vfs = MemVfs::new();
    let dir = Path::new("cluster");
    put(&vfs, &dir.join("data.sdb"), &data_file);
    for number in 1..=2 {
        let segment = input.piece(usize::from(u16::MAX));
        if !segment.is_empty() {
            put(&vfs, &dir.join(format!("wal/{number:016x}.wal")), segment);
        }
    }
    let Some(mut salvage) = check("open", Salvage::open(&vfs, dir, OWNER, None)) else {
        return;
    };
    let _ = salvage.found();
    for tree in salvage.trees().into_iter().take(8) {
        salvage.start(tree);
        for _ in 0..64 {
            if salvage.rows(64, 1 << 20).done {
                break;
            }
        }
    }
}

/// Target 11: multi-version keys. Any key escapes and comes back, in the order
/// of the keys; its versions come back, newest first; and any bytes are a key
/// or a refusal.
pub fn mvcc_keys(data: &[u8]) {
    let mut input = Input::new(data);
    let ts = input.u64();
    let a = input.piece(256).to_vec();
    let b = input.rest().to_vec();
    for key in [&a, &b] {
        let escaped = mvcc::escape(key);
        assert_eq!(
            &mvcc::unescape(&escaped).expect("an escaped key"),
            key,
            "unescape(escape(key))"
        );
        for at in [0, 1, ts, u64::MAX] {
            let stored = mvcc::version_key(&escaped, at);
            let (back, back_ts) = mvcc::split_version(&stored).expect("a version key");
            assert_eq!(
                (back, back_ts),
                (&escaped[..], at),
                "split_version(version_key)"
            );
        }
    }
    let (ea, eb) = (mvcc::escape(&a), mvcc::escape(&b));
    assert_eq!(ea.cmp(&eb), a.cmp(&b), "escaping keeps the order of keys");
    let (older, newer) = (ts.min(u64::MAX - 1), ts.min(u64::MAX - 1) + 1);
    assert!(
        mvcc::version_key(&ea, newer) < mvcc::version_key(&ea, older),
        "a newer version comes first"
    );
    if a != b {
        assert_eq!(
            mvcc::version_key(&ea, ts).cmp(&mvcc::version_key(&eb, newer)),
            a.cmp(&b),
            "versions of different keys keep the order of the keys"
        );
    }
    check("unescape", mvcc::unescape(data));
    check("split_version", mvcc::split_version(data));
}
