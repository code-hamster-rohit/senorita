use std::cell::Cell;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

use super::*;
use crate::crypto::{Cipher, KeySource, Keys, Secret};
use crate::vfs::{Crash, Faults, MemVfs, OpenMode, Vfs};

const PS: usize = 4096;

fn opts(cache_pages: usize) -> PagerOptions {
    PagerOptions {
        page_size: PS,
        cache_pages,
    }
}

fn db() -> &'static Path {
    Path::new("test.sdb")
}

/// Allocate `n` raw pages whose bodies start with their own page id.
fn fill(pager: &Pager, n: usize) -> Vec<PageId> {
    (0..n)
        .map(|_| {
            let mut page = pager.allocate(PageType::Raw).unwrap();
            let id = page.id();
            page.body_mut()[..8].copy_from_slice(&id.to_le_bytes());
            id
        })
        .collect()
}

fn check(pager: &Pager, ids: &[PageId]) {
    for &id in ids {
        let page = pager.read(id).unwrap();
        assert_eq!(page.page_type(), PageType::Raw);
        assert_eq!(&page.body()[..8], &id.to_le_bytes(), "page {id}");
    }
}

fn corrupt(vfs: &MemVfs, offset: u64, bytes: &[u8]) {
    let file = vfs.open(db(), OpenMode::Open).unwrap();
    file.write_all_at(bytes, offset).unwrap();
}

#[test]
fn create_flush_reopen_roundtrip() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(64)).unwrap();
    assert_eq!(pager.page_count(), FIRST_DATA_PAGE);
    let ids = fill(&pager, 10);
    pager.set_root(0, ids[3]);
    pager.set_checkpoint_lsn(77);
    pager.flush().unwrap();
    drop(pager);

    let pager = Pager::open(&vfs, db(), opts(64)).unwrap();
    assert_eq!(pager.page_size(), PS);
    assert_eq!(pager.page_count(), FIRST_DATA_PAGE + 10);
    assert_eq!(pager.root(0), ids[3]);
    assert_eq!(pager.checkpoint_lsn(), 77);
    check(&pager, &ids);
}

#[test]
fn page_size_is_detected_on_open() {
    for size in [4096, 16384, 65536] {
        let vfs = MemVfs::new();
        let pager = Pager::create(
            &vfs,
            db(),
            PagerOptions {
                page_size: size,
                cache_pages: 8,
            },
        )
        .unwrap();
        let ids = fill(&pager, 3);
        pager.flush().unwrap();
        drop(pager);
        let pager = Pager::open(&vfs, db(), opts(8)).unwrap();
        assert_eq!(pager.page_size(), size);
        assert_eq!(pager.body_size(), size - HEADER_SIZE - TRAILER_SIZE);
        check(&pager, &ids);
    }
}

#[test]
fn invalid_page_sizes() {
    for size in [0, 1000, 2048, 131_072, 5000] {
        let err = Pager::create(
            &MemVfs::new(),
            db(),
            PagerOptions {
                page_size: size,
                cache_pages: 8,
            },
        )
        .unwrap_err();
        assert!(matches!(err, Error::InvalidArgument(_)), "{size}: {err}");
    }
}

#[test]
fn create_refuses_existing_file() {
    let vfs = MemVfs::new();
    Pager::create(&vfs, db(), opts(8)).unwrap();
    assert!(matches!(
        Pager::create(&vfs, db(), opts(8)).unwrap_err(),
        Error::Io(e) if e.kind() == io::ErrorKind::AlreadyExists
    ));
}

#[test]
fn not_a_senorita_file() {
    let vfs = MemVfs::new();
    let file = vfs.open(db(), OpenMode::CreateNew).unwrap();
    file.write_all_at(&[0xAB; 3 * PS], 0).unwrap();
    assert!(matches!(
        Pager::open(&vfs, db(), opts(8)).unwrap_err(),
        Error::Format(_)
    ));
    let empty = MemVfs::new();
    empty.open(db(), OpenMode::CreateNew).unwrap();
    assert!(matches!(
        Pager::open(&empty, db(), opts(8)).unwrap_err(),
        Error::Format(_)
    ));
}

/// Rewrite the format version in both meta pages (and re-seal them).
fn set_format_version(vfs: &MemVfs, version: u32) {
    for slot in 0..2u64 {
        let file = vfs.open(db(), OpenMode::Open).unwrap();
        let mut buf = vec![0u8; PS];
        file.read_exact_at(&mut buf, slot * PS as u64).unwrap();
        page::write_u32(&mut buf, HEADER_SIZE + M_VERSION, version);
        page::seal(&mut buf, slot, &KeyRing::new(None)).unwrap();
        file.write_all_at(&buf, slot * PS as u64).unwrap();
    }
}

#[test]
fn newer_format_version_is_refused() {
    let vfs = MemVfs::new();
    Pager::create(&vfs, db(), opts(8)).unwrap();
    set_format_version(&vfs, FORMAT_VERSION + 1);
    let err = Pager::open(&vfs, db(), opts(8)).unwrap_err();
    assert!(
        matches!(&err, Error::Format(m) if m.contains("newer")),
        "{err}"
    );
}

#[test]
fn older_format_version_is_refused() {
    // Formats 1 (M1/M2: plain keys) and 2 (M3: pages without a trailer).
    let vfs = MemVfs::new();
    Pager::create(&vfs, db(), opts(8)).unwrap();
    for version in [1, 2] {
        set_format_version(&vfs, version);
        let err = Pager::open(&vfs, db(), opts(8)).unwrap_err();
        assert!(
            matches!(&err, Error::Format(m) if m.contains("older") && m.contains("Export")),
            "{err}"
        );
    }
}

#[test]
fn a_damaged_version_number_in_one_meta_page_does_no_harm() {
    let version = (HEADER_SIZE + 8) as u64;
    let vfs = MemVfs::new();
    Pager::create(&vfs, db(), opts(8)).unwrap();
    corrupt(&vfs, version, &[0x40]); // one page only, and its checksum shows it
    Pager::open(&vfs, db(), opts(8)).unwrap();
    corrupt(&vfs, PS as u64 + version, &[0x40]);
    assert!(Pager::open(&vfs, db(), opts(8)).is_err());
}

#[test]
fn checksum_mismatch_is_detected() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(8)).unwrap();
    let ids = fill(&pager, 3);
    pager.flush().unwrap();
    drop(pager);
    corrupt(&vfs, ids[1] * PS as u64 + 100, &[0xFF]); // one flipped byte
    let pager = Pager::open(&vfs, db(), opts(8)).unwrap();
    let err = pager.read(ids[1]).err().unwrap();
    assert!(
        matches!(&err, Error::Corruption(m) if m.contains("checksum")),
        "{err}"
    );
    check(&pager, &[ids[0], ids[2]]);
}

#[test]
fn misdirected_write_is_detected() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(8)).unwrap();
    let ids = fill(&pager, 2);
    pager.flush().unwrap();
    drop(pager);
    // Copy page a's bytes over page b: a valid page, in the wrong place.
    let file = vfs.open(db(), OpenMode::Open).unwrap();
    let mut buf = vec![0u8; PS];
    file.read_exact_at(&mut buf, ids[0] * PS as u64).unwrap();
    file.write_all_at(&buf, ids[1] * PS as u64).unwrap();
    let pager = Pager::open(&vfs, db(), opts(8)).unwrap();
    let err = pager.read(ids[1]).err().unwrap();
    assert!(
        matches!(&err, Error::Corruption(m) if m.contains("misdirected")),
        "{err}"
    );
}

fn encrypted() -> Arc<KeyRing> {
    let source = KeySource::Key(Secret::new([1; 32]));
    let keys = Keys::create(Cipher::best(), PS, &source).unwrap();
    KeyRing::new(Some(&keys))
}

fn page_nine() -> Vec<u8> {
    let mut page = vec![0; PS];
    page::set_page_type(&mut page, PageType::Raw);
    page::set_id(&mut page, 9);
    page
}

#[test]
fn writing_a_page_leaves_it_as_it_was_in_memory() {
    // Not even its checksum is filled in. A key can appear at any moment, and
    // whatever is done to a page on its way out is then encryption.
    for keys in [KeyRing::new(None), encrypted()] {
        let vfs = MemVfs::new();
        let pager = Pager::create_with_keys(&vfs, db(), opts(8), Arc::clone(&keys)).unwrap();
        let id = fill(&pager, 1)[0];
        let before = pager.read(id).unwrap().bytes().to_vec();
        pager.flush().unwrap();
        assert!(pager.read(id).unwrap().bytes() == before);
        drop(pager);
        let pager = Pager::open_with_keys(&vfs, db(), opts(8), keys).unwrap();
        assert!(pager.read(id).unwrap().bytes()[4..] == before[4..]);
    }
}

#[test]
fn a_change_to_any_byte_of_an_encrypted_page_is_refused() {
    let ring = encrypted();
    let mut page = page_nine();
    page::seal(&mut page, 9, &ring).unwrap();
    page::open(&mut page.clone(), 9, &ring).unwrap();
    for at in 4..PS {
        let mut changed = page.clone();
        changed[at] ^= 0x10;
        // As by somebody who knows the format, not by a damaged disk.
        let crc = crate::checksum::crc32c(&changed[4..]);
        changed[..4].copy_from_slice(&crc.to_le_bytes());
        let opened = page::open(&mut changed, 9, &ring);
        // The last four bytes are reserved, and nothing reads them.
        assert_eq!(opened.is_err(), at < PS - 4, "byte {at}");
    }
}

#[test]
fn newest_meta_page_wins_and_a_corrupt_one_falls_back() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(8)).unwrap();
    fill(&pager, 1);
    pager.flush().unwrap(); // counter 2 -> slot 0
    fill(&pager, 1);
    pager.flush().unwrap(); // counter 3 -> slot 1
    drop(pager);
    assert_eq!(Pager::open(&vfs, db(), opts(8)).unwrap().page_count(), 4);

    corrupt(&vfs, PS as u64 + 50, &[0x55]); // damage slot 1, the newest
    let pager = Pager::open(&vfs, db(), opts(8)).unwrap();
    assert_eq!(pager.page_count(), 3, "fell back to the previous meta page");
    drop(pager);

    corrupt(&vfs, 50, &[0x55]); // damage slot 0 as well
    let err = Pager::open(&vfs, db(), opts(8)).unwrap_err();
    assert!(
        matches!(&err, Error::Corruption(m) if m.contains("both meta")),
        "{err}"
    );
}

/// Finding 12 of the fuzzing (M7, step 6). The size in bytes overflowed. With
/// fewer than the two meta pages, the next new page would become one of them.
#[test]
fn a_meta_page_that_counts_pages_as_no_file_has_them_is_not_used() {
    for count in [MAX_PAGES + 1, FIRST_DATA_PAGE - 1, 0] {
        let vfs = MemVfs::new();
        let pager = Pager::create(&vfs, db(), opts(8)).unwrap();
        fill(&pager, 1);
        pager.flush().unwrap(); // slot 0
        fill(&pager, 1);
        lock(&pager.meta).page_count = count;
        pager.flush().unwrap(); // slot 1
        drop(pager);
        let pager = Pager::open(&vfs, db(), opts(8)).unwrap();
        assert_eq!(pager.page_count(), 3, "fell back to the previous meta page");
        pager.trim().unwrap();
    }
}

#[test]
fn a_file_that_cannot_be_read_is_not_taken_for_another_kind_of_file() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(8)).unwrap();
    pager.flush().unwrap();
    drop(pager);
    let failing = |fail_reads| Faults {
        fail_reads,
        ..Faults::default()
    };
    vfs.set_faults(failing(u32::MAX));
    let err = Pager::open(&vfs, db(), opts(8)).unwrap_err();
    assert!(
        matches!(&err, Error::Io(e) if e.to_string().contains("read failure")),
        "{err}"
    );
    // One bad place in the file, under one of the two meta pages.
    vfs.set_faults(failing(1));
    Pager::open(&vfs, db(), opts(8)).unwrap();
}

#[test]
fn flushed_state_survives_crashes_and_unflushed_state_never_half_appears() {
    for seed in 0..50 {
        let vfs = MemVfs::new();
        let pager = Pager::create(&vfs, db(), opts(16)).unwrap();
        let ids = fill(&pager, 5);
        pager.flush().unwrap();
        fill(&pager, 5); // allocated after the flush, never flushed
        drop(pager);
        vfs.crash(Crash::Random(seed));
        let pager = Pager::open(&vfs, db(), opts(16)).unwrap();
        assert_eq!(pager.page_count(), FIRST_DATA_PAGE + 5, "seed {seed}");
        check(&pager, &ids);
    }
}

#[test]
fn free_list_reuses_pages_and_persists() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(16)).unwrap();
    let ids = fill(&pager, 6);
    pager.free(ids[1]).unwrap();
    pager.free(ids[4]).unwrap();
    assert_eq!(pager.free_count(), 2);
    // Page ids come from the file: something in it refers to a free page.
    assert!(matches!(
        pager.free(ids[4]).unwrap_err(),
        Error::Corruption(m) if m.contains("free already")
    ));
    pager.flush().unwrap();
    drop(pager);

    let pager = Pager::open(&vfs, db(), opts(16)).unwrap();
    assert_eq!(pager.free_count(), 2);
    let a = pager.allocate(PageType::Raw).unwrap().id();
    let b = pager.allocate(PageType::Raw).unwrap().id();
    assert_eq!((a, b), (ids[4], ids[1]), "most recently freed first");
    assert!(
        pager
            .allocate(PageType::Raw)
            .unwrap()
            .body()
            .iter()
            .all(|&x| x == 0)
    );
    assert_eq!(pager.free_count(), 0);
    assert_eq!(pager.page_count(), FIRST_DATA_PAGE + 7);
}

#[test]
fn a_free_list_that_is_wrong_is_corruption() {
    let pager = Pager::create(&MemVfs::new(), db(), opts(16)).unwrap();
    let ids = fill(&pager, 4);
    pager.free(ids[1]).unwrap();
    for (head, count, why) in [
        (ids[1], 0, "longer than the 0 pages"),
        (ids[2], 1, "not free"),
        (99, 1, "not a data page"),
        (1 << 60, 1, "not a data page"), // its place in bytes overflows
    ] {
        {
            let mut meta = lock(&pager.meta);
            meta.free_head = head;
            meta.free_count = count;
        }
        let err = pager.allocate(PageType::Raw).err().unwrap();
        assert!(
            matches!(&err, Error::Corruption(m) if m.contains("free list") && m.contains(why)),
            "{err}"
        );
    }
}

#[test]
fn a_page_whose_allocation_was_rolled_back_can_be_read_from_the_disk() {
    // A compaction takes free pages anywhere in the file. The scrubber and
    // backups read them all, and take one that is no page for damage.
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(16)).unwrap();
    let ids = fill(&pager, 5);
    pager.free(ids[1]).unwrap();
    pager.flush().unwrap();
    drop(pager);
    let pager = Pager::open(&vfs, db(), opts(16)).unwrap(); // nothing is cached
    pager.learn_space();
    for &id in ids.iter().filter(|&&id| id != ids[1]) {
        pager.mark_used(id);
    }
    pager.unlist_free_pages();
    pager.allocate_from_map();
    pager.begin_batch().unwrap();
    assert_eq!(pager.allocate(PageType::Raw).unwrap().id(), ids[1]);
    pager.end_batch(None);
    pager.flush().unwrap();
    let mut reader = pager.raw_reader(&vfs, db()).unwrap();
    for id in 0..pager.page_count() {
        reader.read(id, &mut Vec::new()).unwrap();
    }
}

#[test]
fn a_checkpoint_does_not_need_room_for_pages_that_were_rolled_back() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(16)).unwrap();
    let ids = fill(&pager, 3);
    pager.flush().unwrap();
    pager.begin_batch().unwrap();
    fill(&pager, 4);
    pager.end_batch(None); // because the disk is full, for example
    vfs.set_faults(Faults {
        space_limit: Some(0),
        ..Faults::default()
    });
    let begun = pager.begin_checkpoint(1).unwrap();
    for i in 0..begun.pages() {
        if let Some(copy) = pager.checkpoint_copy(&begun, i) {
            pager.checkpoint_write(copy).unwrap();
        }
    }
    pager.save_checkpoint(&begun).unwrap();
    assert_eq!(pager.dirty_pages(), 0);
    check(&pager, &ids);
}

#[test]
fn reused_page_comes_back_zeroed() {
    let pager = Pager::create(&MemVfs::new(), db(), opts(16)).unwrap();
    let ids = fill(&pager, 1);
    pager.free(ids[0]).unwrap();
    let page = pager.allocate(PageType::BTreeLeaf).unwrap();
    assert_eq!(page.id(), ids[0]);
    assert_eq!(page.page_type(), PageType::BTreeLeaf);
    assert!(page.body().iter().all(|&b| b == 0));
}

#[test]
fn meta_pages_and_unallocated_pages_are_off_limits() {
    let pager = Arc::new(Pager::create(&MemVfs::new(), db(), opts(8)).unwrap());
    // Page ids come from the file, never from a user: one that is not a data
    // page is damage in what named it (M7 design, step 6, finding 2).
    for id in [0, 1, 2, 99] {
        assert!(matches!(
            pager.read(id).err().unwrap(),
            Error::Corruption(m) if m.contains("not a data page")
        ));
        // As when a tree's root or child is one.
        assert!(matches!(
            crate::btree::BTree::open(Arc::clone(&pager), id).unwrap_err(),
            Error::Corruption(_)
        ));
    }
}

#[test]
fn eviction_writes_back_dirty_pages() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(16)).unwrap();
    let ids = fill(&pager, 200); // far more than the 16 frames
    let stats = pager.stats();
    assert!(stats.evictions >= 184, "{stats:?}");
    assert!(stats.writes >= 184, "{stats:?}");
    check(&pager, &ids); // re-read evicted pages from disk
    pager.flush().unwrap();
    drop(pager);
    check(&Pager::open(&vfs, db(), opts(16)).unwrap(), &ids);
}

#[test]
fn scan_does_not_evict_the_hot_set() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(64)).unwrap();
    let ids = fill(&pager, 1000);
    pager.flush().unwrap();
    let (hot, cold) = ids.split_at(8);
    for _ in 0..3 {
        check(&pager, hot); // hot pages earn frequency and move to main
    }
    check(&pager, cold); // one full scan of cold pages
    let before = pager.stats();
    check(&pager, hot);
    let after = pager.stats();
    assert_eq!(after.misses, before.misses, "the scan pushed out hot pages");
}

#[test]
fn a_pinned_page_in_the_small_queue_does_not_exhaust_the_pool() {
    // Regression: a CI run hit PoolExhausted in concurrent_readers_and_writers
    // when every frame in S3-FIFO's small queue was pinned, although the main
    // queue had frames to evict. This builds that state without threads.
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(10)).unwrap(); // small queue: 1 frame
    let ids = fill(&pager, 30);
    pager.flush().unwrap();
    drop(pager);
    let pager = Pager::open(&vfs, db(), opts(10)).unwrap(); // empty pool
    let (hot, rest) = ids.split_at(10);
    check(&pager, hot); // ten frames, all in the small queue
    check(&pager, hot); // hits: each has frequency 1
    check(&pager, &rest[..1]); // promotes all ten to main; rest[0] enters small
    let held = pager.read(rest[0]).unwrap(); // the only small-queue frame, pinned
    check(&pager, &rest[1..]); // every miss must still find a victim in main
    drop(held);
}

#[test]
fn pool_exhaustion_is_an_error_not_a_hang() {
    let pager = Pager::create(&MemVfs::new(), db(), opts(4)).unwrap();
    let ids = fill(&pager, 5);
    let pinned: Vec<_> = ids[..4].iter().map(|&id| pager.read(id).unwrap()).collect();
    assert!(matches!(
        pager.read(ids[4]).err().unwrap(),
        Error::PoolExhausted
    ));
    drop(pinned);
    pager.read(ids[4]).unwrap();
}

#[test]
fn io_errors_surface() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(8)).unwrap();
    fill(&pager, 2);
    vfs.set_faults(crate::vfs::Faults {
        fail_syncs: 1,
        ..Default::default()
    });
    assert!(matches!(pager.flush().unwrap_err(), Error::Io(_)));
}

#[derive(Default)]
struct RecordingLog {
    max_requested: AtomicU64,
}

impl LogSync for Arc<RecordingLog> {
    fn flush_to(&self, lsn: Lsn) -> io::Result<()> {
        self.max_requested.fetch_max(lsn, Ordering::SeqCst);
        Ok(())
    }
}

struct FailingLog;

impl LogSync for FailingLog {
    fn flush_to(&self, _lsn: Lsn) -> io::Result<()> {
        Err(io::Error::other("wal unavailable"))
    }
}

#[test]
fn write_ahead_rule_is_enforced() {
    let log = Arc::new(RecordingLog::default());
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(8))
        .unwrap()
        .with_log(Box::new(Arc::clone(&log)));
    {
        let mut page = pager.allocate(PageType::Raw).unwrap();
        page.set_lsn(42);
    }
    pager.flush().unwrap();
    assert_eq!(log.max_requested.load(Ordering::SeqCst), 42);

    // If the WAL cannot be made durable, the page must not be written.
    let pager = Pager::open(&vfs, db(), opts(8))
        .unwrap()
        .with_log(Box::new(FailingLog));
    pager.write(FIRST_DATA_PAGE).unwrap().set_lsn(43);
    assert!(matches!(pager.flush().unwrap_err(), Error::Io(_)));
}

/// A log whose durable point the test sets; it records the syncs it is asked for.
#[derive(Default)]
struct DurableLog {
    durable: AtomicU64,
    synced_to: AtomicU64,
}

impl LogSync for Arc<DurableLog> {
    fn flush_to(&self, lsn: Lsn) -> io::Result<()> {
        if lsn >= self.durable.load(Ordering::SeqCst) {
            self.synced_to.fetch_max(lsn, Ordering::SeqCst);
            self.durable.fetch_max(lsn + 1, Ordering::SeqCst);
        }
        Ok(())
    }

    fn durable_lsn(&self) -> Lsn {
        self.durable.load(Ordering::SeqCst)
    }
}

#[test]
fn eviction_prefers_pages_that_need_no_log_sync() {
    let log = Arc::new(DurableLog::default());
    log.durable.store(100, Ordering::SeqCst);
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(8))
        .unwrap()
        .with_log(Box::new(Arc::clone(&log)));
    let ids = fill(&pager, 16);
    pager.flush().unwrap();
    // Eight frames: four dirty pages whose WAL records are durable (LSN 50),
    // and four whose records are not yet (LSN 200 and up).
    for (n, &id) in ids[..8].iter().enumerate() {
        let lsn = if n % 2 == 0 { 50 } else { 200 + n as u64 };
        pager.write(id).unwrap().set_lsn(lsn);
    }
    // Four misses evict the four pages that need no sync.
    let held: Vec<_> = ids[8..12]
        .iter()
        .map(|&id| pager.read(id).unwrap())
        .collect();
    assert_eq!(
        log.synced_to.load(Ordering::SeqCst),
        0,
        "evicted a page that waits for the log"
    );
    // With every other frame pinned, a miss has to sync the log and take one.
    pager.read(ids[12]).unwrap();
    assert!(log.synced_to.load(Ordering::SeqCst) >= 200);
    drop(held);
    pager.flush().unwrap();
    check(&pager, &ids);
}

#[test]
fn concurrent_readers_and_writers() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(32)).unwrap();
    let ids = fill(&pager, 64);
    pager.flush().unwrap();
    std::thread::scope(|s| {
        for t in 0..8u8 {
            let pager = &pager;
            let ids = &ids;
            s.spawn(move || {
                for round in 0..50usize {
                    let id = ids[(usize::from(t) * 8 + round) % ids.len()];
                    if round % 3 == 0 {
                        let mut page = pager.write(id).unwrap();
                        page.body_mut()[8] = t;
                    } else {
                        let page = pager.read(id).unwrap();
                        assert_eq!(&page.body()[..8], &id.to_le_bytes());
                    }
                }
            });
        }
        s.spawn(|| {
            for _ in 0..5 {
                pager.flush().unwrap();
            }
        });
    });
    pager.flush().unwrap();
    check(&pager, &ids);
}

// --- pages are read and written without the pool's lock (M7 design, step 8) ---------------------

/// Whether `f` ends while something else is held up. `release` lets go of
/// that afterwards, so that a failure of the test is no hang.
fn goes_on(f: impl FnOnce() + Send, release: impl FnOnce()) -> bool {
    let (done, ended) = std::sync::mpsc::channel();
    std::thread::scope(|s| {
        s.spawn(move || {
            f();
            let _ = done.send(());
        });
        let in_time = ended.recv_timeout(Duration::from_secs(5)).is_ok();
        release();
        in_time
    })
}

/// Wait until `n` of something are held up. `false` if they never are.
fn until(n: usize, held: impl Fn() -> usize) -> bool {
    for _ in 0..5000 {
        if held() >= n {
            return true;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    false
}

/// A pager with 16 frames and 60 pages: the last ones are cached.
fn with_sixty_pages(vfs: &MemVfs) -> (Pager, Vec<PageId>) {
    let pager = Pager::create(vfs, db(), opts(16)).unwrap();
    let ids = fill(&pager, 60);
    pager.flush().unwrap();
    (pager, ids)
}

#[test]
fn a_slow_read_holds_up_only_who_wants_that_page() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    vfs.hold_reads();
    std::thread::scope(|s| {
        let slow = s.spawn(|| check(&pager, &ids[..1]));
        assert!(until(1, || vfs.held_reads()));
        let others = || {
            check(&pager, &ids[55..]);
            pager.allocate(PageType::Raw).unwrap(); // takes the frame of another
        };
        assert!(goes_on(others, || vfs.release_reads()));
        slow.join().unwrap();
    });
}

#[test]
fn a_page_on_its_way_out_holds_up_nobody() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    for &id in &ids[44..] {
        pager.write(id).unwrap().body_mut()[8] = 1; // the whole cache is dirty
    }
    vfs.hold_writes();
    std::thread::scope(|s| {
        let slow = s.spawn(|| check(&pager, &ids[..1]));
        assert!(until(1, || vfs.held_writes()));
        // Every page in the cache, also the one being written, and changing it.
        let others = || {
            for &id in &ids[44..] {
                pager.write(id).unwrap().body_mut()[8] = 2;
            }
        };
        assert!(goes_on(others, || vfs.release_writes()));
        slow.join().unwrap();
    });
    // The one being written changed meanwhile: it was not let go.
    check(&pager, &ids);
    for &id in &ids[44..] {
        assert_eq!(pager.read(id).unwrap().body()[8], 2, "page {id}");
    }
}

#[test]
fn a_sync_of_the_file_holds_up_no_read_and_no_write_of_a_page() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    vfs.hold_syncs();
    std::thread::scope(|s| {
        let slow = s.spawn(|| pager.flush().unwrap());
        assert!(until(1, || vfs.held_syncs()));
        let others = || {
            for &id in &ids {
                // Reads each page from the disk, and writes it to make room.
                pager.write(id).unwrap().body_mut()[8] = 1;
            }
        };
        assert!(goes_on(others, || vfs.release_syncs()));
        slow.join().unwrap();
    });
    assert!(pager.stats().writes > 60);
}

const LOST: &str = "was written, but the disk does not have it";

/// Change each of the pages once more, with an LSN of its own.
fn change(pager: &Pager, ids: &[PageId], value: u8) {
    for &id in ids {
        let mut page = pager.write(id).unwrap();
        page.body_mut()[8] = value;
        page.set_lsn(u64::from(value) * 1000 + id);
    }
}

/// The pages that the disk does not have as they were written. The others are
/// right.
fn lost(pager: &Pager, ids: &[PageId], value: u8) -> Vec<PageId> {
    let read = |&&id: &&PageId| match pager.read(id) {
        Ok(page) => {
            assert_eq!(page.body()[8], value, "page {id}");
            false
        }
        Err(e) => {
            assert!(matches!(e, Error::Io(_)), "{e}");
            assert!(e.to_string().contains(LOST), "{e}");
            true
        }
    };
    ids.iter().filter(read).copied().collect()
}

#[test]
fn a_page_whose_write_was_lost_is_not_read_in_an_old_version() {
    // The system says that a page is written once it has the bytes itself. If
    // the disk does not take them, it may go back to what the disk has.
    for sync_fails in [false, true] {
        let vfs = MemVfs::new();
        let (pager, ids) = with_sixty_pages(&vfs);
        change(&pager, &ids, 1);
        if sync_fails {
            vfs.set_faults(Faults {
                fail_syncs: 1,
                ..Faults::default()
            });
            pager.flush().unwrap_err();
        }
        vfs.lose_unsynced(db());
        // What is in the cache goes on, and what is written from now on.
        change(&pager, &ids[55..], 2);
        assert_eq!(lost(&pager, &ids[55..], 2), []);
        let gone = lost(&pager, &ids[..55], 1);
        assert!((44..=55).contains(&gone.len()), "{gone:?}");
        change(&pager, &ids[55..], 3);
        assert_eq!(lost(&pager, &ids[55..], 3), []);

        // A checkpoint would throw away the log that still has those pages.
        let why = pager.failure().unwrap();
        assert_eq!(why.contains("a sync of the data file failed"), sync_fails);
        assert_eq!(why.contains(LOST), !sync_fails);
        let err = pager.flush().unwrap_err();
        assert!(err.to_string().contains(&why), "{err}");
        let start = pager.begin_checkpoint(5000).unwrap();
        pager.save_checkpoint(&start).unwrap_err();
        drop(pager);
        let pager = Pager::open(&vfs, db(), opts(16)).unwrap();
        assert_eq!(pager.checkpoint_lsn(), 0);
    }
}

#[test]
fn nothing_is_synced_any_more_after_a_failed_sync() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    change(&pager, &ids, 1);
    let start = pager.begin_checkpoint(5000).unwrap();
    vfs.set_faults(Faults {
        fail_syncs: 1,
        ..Faults::default()
    });
    pager.sync_file().unwrap_err();
    change(&pager, &ids, 2);
    let syncs = vfs.sync_count();
    for again in [
        pager.sync_file(),
        pager.flush(),
        pager.save_checkpoint(&start),
    ] {
        let err = again.unwrap_err();
        assert!(err.to_string().contains("injected fsync failure"), "{err}");
    }
    assert_eq!(vfs.sync_count(), syncs);
    // Nothing was lost this time, and nothing is said to be.
    assert_eq!(lost(&pager, &ids, 2), []);
}

#[test]
fn a_page_that_the_disk_has_spoiled_is_damage_once_it_was_synced() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    let spoil = |id: PageId| corrupt(&vfs, id * PS as u64 + 100, &[0xEE; 700]);
    change(&pager, &ids, 1);
    pager.flush().unwrap();
    spoil(ids[3]);
    let err = pager.read(ids[3]).err().unwrap();
    assert!(matches!(err, Error::Corruption(_)), "{err}");
    let err = pager.damaged(ids[3], "why".into());
    assert!(matches!(err, Error::Corruption(why) if why == "why"));
    assert_eq!(pager.failure(), None);

    // Written since: the log has it.
    change(&pager, &ids[4..], 2);
    spoil(ids[4]);
    let err = pager.damaged(ids[4], "why".into());
    assert!(err.to_string().contains(LOST), "{err}");
    assert_eq!(lost(&pager, &ids[4..5], 2), [ids[4]]);
    assert!(pager.failure().unwrap().contains(LOST));
}

#[test]
fn a_loss_that_is_noticed_during_a_sync_stops_the_checkpoint() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    change(&pager, &ids, 1);
    let start = pager.begin_checkpoint(5000).unwrap();
    vfs.hold_syncs();
    std::thread::scope(|s| {
        let checkpoint = s.spawn(|| pager.save_checkpoint(&start));
        assert!(until(1, || vfs.held_syncs()));
        vfs.lose_unsynced(db());
        assert_eq!(lost(&pager, &ids[..1], 1), [ids[0]]);
        vfs.release_syncs();
        let err = checkpoint.join().unwrap().unwrap_err();
        assert!(err.to_string().contains(LOST), "{err}");
    });
    drop(pager);
    let pager = Pager::open(&vfs, db(), opts(16)).unwrap();
    assert_eq!(pager.checkpoint_lsn(), 0, "the log is needed from there");
}

/// M7 design, step 8: a read that keeps the GIL held up all of Python while it
/// waited for the disk.
#[test]
fn who_does_not_wait_for_the_disk_has_what_is_in_the_cache() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    let missing = |id| matches!(pager.read(id), Err(Error::NotInCache(None)));
    let before = pager.stats();
    {
        let _cached = CacheOnly::new();
        drop(CacheOnly::new()); // it ends with the last one
        check(&pager, &ids[55..]);
        assert!(missing(ids[0]) && missing(ids[0]));
        // Other threads wait as ever, and what they bring is there.
        std::thread::scope(|s| {
            s.spawn(|| check(&pager, &ids[1..2]));
        });
        check(&pager, &ids[1..2]);
    }
    assert_eq!(pager.stats().misses - before.misses, 1);
    check(&pager, &ids);
}

#[test]
fn a_page_on_its_way_is_not_in_the_cache_yet() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    // More often than there are frames: none stays pinned.
    for id in ids[..20].chunks(1) {
        vfs.hold_reads();
        std::thread::scope(|s| {
            let slow = s.spawn(|| check(&pager, id));
            assert!(until(1, || vfs.held_reads()));
            let quick = || {
                let _cached = CacheOnly::new();
                matches!(pager.read(id[0]), Err(Error::NotInCache(None)))
            };
            assert!(goes_on(|| assert!(quick()), || vfs.release_reads()));
            slow.join().unwrap();
            assert!(!quick());
        });
    }
}

#[test]
fn pages_are_read_side_by_side() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    vfs.hold_reads();
    std::thread::scope(|s| {
        for id in ids[..READERS].chunks(1) {
            s.spawn(|| check(&pager, id));
        }
        let all_at_once = until(READERS, || vfs.held_reads());
        vfs.release_reads();
        assert!(all_at_once);
    });
}

#[test]
fn a_page_that_many_want_is_read_once() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    let before = pager.stats();
    vfs.hold_reads();
    std::thread::scope(|s| {
        for _ in 0..6 {
            s.spawn(|| check(&pager, &ids[..1]));
        }
        assert!(until(1, || vfs.held_reads()));
        std::thread::sleep(Duration::from_millis(50)); // for the others
        vfs.release_reads();
    });
    let after = pager.stats();
    assert_eq!(after.misses - before.misses, 1);
    assert_eq!(after.hits - before.hits, 5);
}

#[test]
fn who_waits_for_a_page_that_cannot_be_read_tries_for_itself() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    vfs.set_faults(Faults {
        fail_reads: 1,
        ..Faults::default()
    });
    vfs.hold_reads();
    let failed: usize = std::thread::scope(|s| {
        let all: Vec<_> = (0..4)
            .map(|_| {
                s.spawn(|| match pager.read(ids[0]) {
                    Ok(page) => {
                        assert_eq!(&page.body()[..8], &ids[0].to_le_bytes());
                        0
                    }
                    Err(_) => 1,
                })
            })
            .collect();
        assert!(until(1, || vfs.held_reads()));
        std::thread::sleep(Duration::from_millis(50));
        vfs.release_reads();
        all.into_iter().map(|t| t.join().unwrap()).sum()
    });
    assert_eq!(failed, 1, "the one that read it when the disk failed");
    // And no frame got lost.
    let held: Vec<_> = ids[..16].iter().map(|&id| pager.read(id)).collect();
    assert!(held.iter().all(Result::is_ok));
}

#[test]
fn who_finds_every_page_in_use_waits_for_one_being_written() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    let in_use: Vec<_> = ids[44..59]
        .iter()
        .map(|&id| pager.read(id).unwrap())
        .collect();
    pager.write(ids[59]).unwrap().body_mut()[8] = 1; // the only one not in use
    let begun = pager.begin_checkpoint(1).unwrap();
    let copy = pager.checkpoint_copy(&begun, 0).unwrap();
    std::thread::scope(|s| {
        let waiting = s.spawn(|| check(&pager, &ids[..1]));
        std::thread::sleep(Duration::from_millis(50));
        assert!(!waiting.is_finished());
        pager.checkpoint_write(copy).unwrap();
        waiting.join().unwrap();
    });
    drop(in_use);
}

/// A log whose next sync waits until the test lets it go.
#[derive(Default)]
struct HeldLog {
    armed: AtomicBool,
    waiting: AtomicBool,
    released: AtomicBool,
}

impl LogSync for Arc<HeldLog> {
    fn flush_to(&self, _lsn: Lsn) -> io::Result<()> {
        if self.armed.swap(false, Ordering::SeqCst) {
            self.waiting.store(true, Ordering::SeqCst);
            while !self.released.load(Ordering::SeqCst) {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        Ok(())
    }
}

#[test]
fn of_two_versions_of_a_page_the_older_one_never_lands_last() {
    // An eviction has copied a page and waits for the log. The page changes,
    // and a checkpoint wants to write it too.
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    let log = Arc::new(HeldLog::default());
    let pager = pager.with_log(Box::new(Arc::clone(&log)));
    for &id in &ids[44..] {
        pager.write(id).unwrap().body_mut()[8] = 1;
    }
    log.armed.store(true, Ordering::SeqCst);
    let begun = std::thread::scope(|s| {
        let evicting = s.spawn(|| check(&pager, &ids[..1]));
        assert!(until(1, || log.waiting.load(Ordering::SeqCst).into()));
        for &id in &ids[44..] {
            pager.write(id).unwrap().body_mut()[8] = 2;
        }
        let checkpoint = s.spawn(|| {
            let begun = pager.begin_checkpoint(1).unwrap();
            for i in 0..begun.pages() {
                if let Some(copy) = pager.checkpoint_copy(&begun, i) {
                    pager.checkpoint_write(copy).unwrap();
                }
            }
            begun
        });
        std::thread::sleep(Duration::from_millis(100));
        log.released.store(true, Ordering::SeqCst);
        evicting.join().unwrap();
        checkpoint.join().unwrap()
    });
    pager.save_checkpoint(&begun).unwrap();
    drop(pager);
    vfs.crash(Crash::LoseUnsynced);
    let pager = Pager::open(&vfs, db(), opts(16)).unwrap();
    for &id in &ids[44..] {
        assert_eq!(pager.read(id).unwrap().body()[8], 2, "page {id}");
    }
}

#[test]
fn the_cache_takes_its_memory_as_it_fills() {
    let pager = Pager::create(&MemVfs::new(), db(), opts(100)).unwrap();
    fill(&pager, 3);
    let taken = (0..100).filter(|&i| !pager.pool.frame(i).read().is_empty());
    assert_eq!(taken.count(), 3);
}

#[test]
fn a_cache_that_does_not_fit_in_memory_is_an_error() {
    let err = Pager::create(&MemVfs::new(), db(), opts(usize::MAX / 2)).unwrap_err();
    assert!(
        matches!(&err, Error::Io(e) if e.kind() == io::ErrorKind::OutOfMemory),
        "{err}"
    );
}

/// A log whose syncs take a moment, more or less: a page is written after it.
struct UnsteadyLog(AtomicU64);

impl LogSync for UnsteadyLog {
    fn flush_to(&self, _lsn: Lsn) -> io::Result<()> {
        for _ in 0..self.0.fetch_add(1, Ordering::Relaxed) % 7 {
            std::thread::yield_now();
        }
        Ok(())
    }
}

#[test]
fn no_change_is_lost_in_a_cache_much_smaller_than_the_work() {
    const PAGES: usize = 48;
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(16))
        .unwrap()
        .with_log(Box::new(UnsteadyLog(AtomicU64::new(0))));
    let ids = fill(&pager, PAGES);
    pager.flush().unwrap();
    // How often each page was changed: known while its bytes are locked.
    let truth: Vec<AtomicU64> = (0..PAGES).map(|_| AtomicU64::new(0)).collect();
    let count = |body: &[u8]| u64::from_le_bytes(body[8..16].try_into().unwrap());
    let busy = AtomicU64::new(6);
    std::thread::scope(|s| {
        for t in 0..6u64 {
            let (pager, ids, truth, busy) = (&pager, &ids, &truth, &busy);
            s.spawn(move || {
                let mut x = t + 1;
                for _ in 0..4000 {
                    x = x.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
                    let n = (x >> 33) as usize % PAGES;
                    if x >> 62 == 0 {
                        let mut page = pager.write(ids[n]).unwrap();
                        let now = count(page.body()) + 1;
                        page.body_mut()[8..16].copy_from_slice(&now.to_le_bytes());
                        assert_eq!(truth[n].fetch_add(1, Ordering::SeqCst) + 1, now);
                    } else {
                        let page = pager.read(ids[n]).unwrap();
                        assert_eq!(count(page.body()), truth[n].load(Ordering::SeqCst));
                    }
                }
                busy.fetch_sub(1, Ordering::SeqCst);
            });
        }
        s.spawn(|| {
            while busy.load(Ordering::SeqCst) > 0 {
                let begun = pager.begin_checkpoint(1).unwrap();
                for i in 0..begun.pages() {
                    if let Some(copy) = pager.checkpoint_copy(&begun, i) {
                        pager.checkpoint_write(copy).unwrap();
                    }
                }
                pager.save_checkpoint(&begun).unwrap();
            }
        });
    });
    pager.flush().unwrap();
    assert_eq!(pager.dirty_pages(), 0);
    drop(pager);
    vfs.crash(Crash::LoseUnsynced);
    let pager = Pager::open(&vfs, db(), opts(16)).unwrap();
    for (n, &id) in ids.iter().enumerate() {
        let page = pager.read(id).unwrap();
        assert_eq!(count(page.body()), truth[n].load(Ordering::SeqCst));
    }
}

#[test]
fn a_large_batch_does_not_keep_all_of_its_memory() {
    let vfs = MemVfs::new();
    let options = PagerOptions {
        page_size: 4096,
        cache_pages: 512,
    };
    let pager = Pager::create(&vfs, Path::new("large.sdb"), options).unwrap();
    for round in 1..=3u8 {
        pager.begin_batch().unwrap();
        for _ in 0..100 {
            pager.allocate(PageType::Raw).unwrap().body_mut()[0] = round;
        }
        pager.end_batch(Some(u64::from(round)));
        assert_eq!(lock(&pager.batch).spare.len(), SPARE_IMAGES);
    }
}

/// Whether this failed because of damage that says `what`.
fn damage<T: std::fmt::Debug>(result: Result<T>, what: &str) {
    match result {
        Err(Error::Corruption(why)) if why.contains(what) => {}
        other => panic!("{other:?} instead of {what:?}"),
    }
}

#[test]
fn a_census_accounts_for_every_page() {
    let pager = Pager::create(&MemVfs::new(), db(), opts(64)).unwrap();
    let ids = fill(&pager, 10);
    let (free, used) = ids.split_at(3);
    for &id in free {
        pager.free(id).unwrap();
    }
    let all = |census: &Census<'_>, used: &[PageId]| {
        for &id in used {
            census.found(id, false).unwrap();
        }
        assert!(census.look_at_free_list(&mut || false).unwrap());
        let sum = census.sum().unwrap();
        (sum.used, sum.free, sum.lost)
    };
    let census = pager.start_census();
    assert_eq!(all(&census, used), (2 + 7, 3, 0)); // with the two meta pages
    census.found(used[0], true).unwrap();
    damage(census.found(used[0], false), "two places");
    damage(
        census.found(1, false).and(census.found(1, false)),
        "two places",
    );
    drop(census);
    assert_eq!(all(&pager.start_census(), &used[1..]), (2 + 6, 3, 1));
    // A tree has a page that is on the list.
    let census = pager.start_census();
    census.found(free[1], false).unwrap();
    damage(census.look_at_free_list(&mut || false), "two places");
    drop(census);
    // A tree has a page that the file does not have.
    let census = pager.start_census();
    census.found(pager.page_count(), false).unwrap();
    damage(census.sum(), "behind the end");
    drop(census);
    // The list has fewer pages than it should, or more.
    let count = lock(&pager.meta).free_count;
    for (wrong, what) in [(count - 1, "goes on after"), (count + 1, "not free")] {
        lock(&pager.meta).free_count = wrong;
        let said = pager.start_census().look_at_free_list(&mut || false);
        assert!(
            matches!(said, Err(Error::Corruption(_))),
            "{what}: {said:?}"
        );
    }
}

#[test]
fn a_census_looks_at_the_free_list_while_it_changes() {
    let pager = Pager::create(&MemVfs::new(), db(), opts(64)).unwrap();
    let ids = fill(&pager, 6);
    for &id in ids.iter().rev() {
        pager.free(id).unwrap(); // the list is in their order
    }
    let one = || true;
    let end = |census: &Census<'_>| {
        let mut steps = 1;
        while !census.look_at_free_list(&mut one.clone()).unwrap() {
            steps += 1;
            assert!(steps < 100);
        }
        steps
    };
    let batch = |change: &dyn Fn(), keep: bool| {
        pager.begin_batch().unwrap();
        change();
        pager.end_batch(keep.then_some(1));
    };
    let taken = Cell::new(0);
    let take = || {
        taken.set(pager.allocate(PageType::Raw).unwrap().id());
        taken.get()
    };

    // Pages that it has seen go, and others come before them.
    let census = pager.start_census();
    assert!(!census.look_at_free_list(&mut one.clone()).unwrap());
    batch(&|| assert_eq!(take(), ids[0]), true);
    assert_eq!(end(&census), 6, "five are left");
    assert_eq!(
        census.sum().unwrap(),
        SpaceUse {
            used: 3,
            free: 5,
            lost: 0
        }
    );
    batch(&|| pager.free(ids[0]).unwrap(), true);
    assert_eq!(
        census.sum().unwrap(),
        SpaceUse {
            used: 2,
            free: 6,
            lost: 0
        }
    );
    drop(census);

    // The next one that it wants to see goes, and comes back elsewhere.
    for keep in [true, false] {
        let census = pager.start_census();
        assert!(!census.look_at_free_list(&mut one.clone()).unwrap());
        batch(
            &|| {
                let taken = [take(), take()];
                for id in taken {
                    pager.free(id).unwrap();
                }
            },
            keep,
        );
        assert_eq!(end(&census), 7, "all six again");
        assert_eq!(
            census.sum().unwrap(),
            SpaceUse {
                used: 2,
                free: 6,
                lost: 0
            }
        );
    }

    // A page of a tree that was rolled back is no page of the tree.
    let census = pager.start_census();
    batch(&|| assert!(take() > 0), false);
    assert_eq!(census.sum().unwrap().used, 2);
    // A page that one tree gave back, and another one took.
    batch(&|| assert!(take() > 0), true);
    let id = taken.get();
    census.found(id, false).unwrap();
    batch(&|| pager.free(id).unwrap(), true);
    batch(&|| assert_eq!(take(), id), true);
    census.found(id, false).unwrap();
    damage(census.found(id, false), "two places");
}

#[test]
fn a_census_begins_again_when_there_is_a_new_free_list() {
    let pager = Pager::create(&MemVfs::new(), db(), opts(64)).unwrap();
    let ids = fill(&pager, 12);
    // The last pages are free, too, and the second one of the list is there.
    let (used, last) = (&ids[5..9], ids[10]);
    for id in [
        ids[11], ids[9], ids[1], ids[4], ids[3], ids[2], last, ids[0],
    ] {
        pager.free(id).unwrap();
    }
    let census = pager.start_census();
    for &id in used {
        census.found(id, false).unwrap();
    }
    assert!(!census.look_at_free_list(&mut || true).unwrap());
    // A compaction finds nothing to move, and cuts the last pages off.
    pager.learn_space();
    for &id in used {
        pager.mark_used(id);
    }
    pager.begin_batch().unwrap();
    pager.unlist_free_pages();
    pager.end_batch(Some(1));
    pager.allocate_from_map();
    assert!(census.look_at_free_list(&mut || true).unwrap());
    pager.begin_batch().unwrap();
    assert!(pager.cut(8).unwrap());
    pager.end_batch(Some(2));
    pager.forget_space();
    assert!(last >= pager.page_count());
    while !census.look_at_free_list(&mut || true).unwrap() {}
    assert_eq!(
        census.sum().unwrap(),
        SpaceUse {
            used: 2 + 4,
            free: 5,
            lost: 0
        }
    );
}

#[test]
fn a_file_that_was_cut_is_shortened_once_nobody_needs_its_end() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(64)).unwrap();
    let ids = fill(&pager, 12);
    pager.flush().unwrap();
    let pages = || {
        let file = vfs.open(db(), OpenMode::Open).unwrap();
        file.size().unwrap() / PS as u64
    };
    let long = pages();
    assert_eq!(long, pager.page_count());
    // A compaction has moved everything to the front, and cuts the rest off.
    pager.learn_space();
    for &id in &ids[..4] {
        pager.mark_used(id);
    }
    pager.unlist_free_pages();
    pager.allocate_from_map();
    pager.begin_batch().unwrap();
    assert!(pager.cut(8).unwrap());
    pager.end_batch(Some(1));
    pager.forget_space();
    let short = pager.page_count();
    assert_eq!(short, long - 8);
    // The last checkpoint counts them all, and recovery would start there.
    pager.trim().unwrap();
    assert_eq!(pages(), long);
    assert!(pager.has_excess());
    let checkpoint = |save: bool| {
        let begun = pager.begin_checkpoint(1).unwrap();
        for i in 0..begun.pages() {
            if let Some(copy) = pager.checkpoint_copy(&begun, i) {
                pager.checkpoint_write(copy).unwrap();
            }
        }
        if save {
            pager.save_checkpoint(&begun).unwrap();
        }
    };
    checkpoint(true);
    // By now there are new pages, and the disk has them.
    let new = fill(&pager, 3);
    assert_eq!(new[0], short);
    checkpoint(false);
    pager.trim().unwrap();
    assert_eq!(pages(), short + 3);
    assert!(!pager.has_excess());
    let mut reader = pager.raw_reader(&vfs, db()).unwrap();
    for id in 0..pager.page_count() {
        reader.read(id, &mut Vec::new()).unwrap();
    }
}

#[test]
fn a_page_that_is_being_written_is_read_again() {
    let vfs = MemVfs::new();
    let (pager, ids) = with_sixty_pages(&vfs);
    let mut reader = pager.raw_reader(&vfs, db()).unwrap();
    let mut stored = Vec::new();
    let spoil = |spoil_reads| {
        vfs.set_faults(Faults {
            spoil_reads,
            ..Faults::default()
        });
    };
    spoil(2);
    reader.read(ids[0], &mut stored).unwrap();
    assert_eq!(vfs.faults().spoil_reads, 0);
    spoil(2); // of these, the first one reads ahead
    let id = ids[AHEAD as usize / 2]; // the wrong byte is in the middle of it
    for id in ids[0]..=id {
        reader.read_on(id, pager.page_count(), &mut stored).unwrap();
    }
    assert_eq!(vfs.faults().spoil_reads, 0);
    // Some time or other, it is damage.
    spoil(u32::MAX);
    damage(reader.read(ids[0], &mut stored), "page");
}

#[test]
fn pages_that_are_read_ahead_are_as_they_are_on_the_disk() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(64)).unwrap();
    let ids = fill(&pager, 20);
    pager.flush().unwrap();
    let end = pager.page_count();
    let mut reader = pager.raw_reader(&vfs, db()).unwrap();
    let mut alone = pager.raw_reader(&vfs, db()).unwrap();
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for id in 0..end {
        let lsn = reader.read_on(id, end, &mut a).unwrap();
        assert_eq!(lsn, alone.read(id, &mut b).unwrap());
        assert!(a == b, "page {id}");
    }
    // One of them cannot be read, and those beside it can.
    let bad = ids[7];
    vfs.break_sector(db(), bad * PS as u64);
    for id in 0..end {
        let read = reader.read_on(id, end, &mut a);
        if id == bad {
            damage(read, "the disk cannot read page");
        } else {
            read.unwrap();
        }
    }
    damage(alone.read(bad, &mut b), "the disk cannot read page");
    // It changes on the disk: whoever begins again sees it.
    let file = vfs.open(db(), OpenMode::Open).unwrap();
    file.write_all_at(&[7; PS], bad * PS as u64).unwrap();
    damage(reader.read_on(bad, bad + 1, &mut a), "page");
    file.write_all_at(&[7; PS], ids[8] * PS as u64).unwrap();
    damage(reader.read_on(ids[8], end, &mut a), "page");
    for _ in 0..2 {
        reader.read_on(ids[9], end, &mut a).unwrap();
    }
    file.write_all_at(&[7; PS], ids[9] * PS as u64).unwrap();
    damage(reader.read_on(ids[9], end, &mut a), "page");
}
