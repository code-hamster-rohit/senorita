use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use super::*;
use crate::crypto::{Cipher, KeySource, Keys, Secret};
use crate::vfs::{Crash, MemVfs, OpenMode, Vfs};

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
        let disk = Disk {
            file: vfs.open(db(), OpenMode::CreateNew).unwrap(),
            page_size: PS,
            log: Box::new(NoLog),
            keys,
        };
        let mut page = page_nine();
        disk.write_page(9, &mut page).unwrap();
        assert!(page == page_nine());
        let mut read = vec![0; PS];
        disk.read_page(9, &mut read).unwrap();
        assert!(read[4..] == page[4..]);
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

/// Finding 12 of the fuzzing (M7, step 6). The size in bytes overflowed.
#[test]
fn a_meta_page_that_counts_more_pages_than_a_file_can_have_is_not_used() {
    let vfs = MemVfs::new();
    let pager = Pager::create(&vfs, db(), opts(8)).unwrap();
    fill(&pager, 1);
    pager.flush().unwrap(); // slot 0
    fill(&pager, 1);
    lock(&pager.meta).page_count = MAX_PAGES + 1;
    pager.flush().unwrap(); // slot 1
    drop(pager);
    let pager = Pager::open(&vfs, db(), opts(8)).unwrap();
    assert_eq!(pager.page_count(), 3, "fell back to the previous meta page");
    pager.trim().unwrap();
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
    assert!(matches!(
        pager.free(ids[4]).unwrap_err(),
        Error::InvalidArgument(_)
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
    // Regression: CI on Linux hit PoolExhausted in concurrent_readers_and_writers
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
