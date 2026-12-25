//! Opening encrypted clusters, what their files show, and changing their keys.
//! (`tests.rs` also runs as a whole on an encrypted cluster.)

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;

use super::*;
use crate::crypto::{Cipher, KEY_BACKUP, KeySource, Secret};
use crate::pager::{FIRST_DATA_PAGE, PagerOptions};
use crate::vfs::{Crash, Faults, MemVfs, OpenMode, Vfs, read_file, write_file_atomic};
use crate::wal::WalOptions;

/// In every value stored, and nowhere else.
const MARKER: &[u8] = b"planted-value";
const PS: usize = 4096;

fn dir() -> &'static Path {
    Path::new("cluster")
}

fn data_file() -> PathBuf {
    dir().join(DATA_FILE)
}

fn options() -> EngineOptions {
    EngineOptions {
        store: StoreOptions {
            pager: PagerOptions {
                page_size: PS,
                cache_pages: 64, // less than the cluster: pages come and go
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

fn key_number(n: u8) -> KeyOptions {
    KeyOptions {
        source: KeySource::Key(Secret::new([n; 32])),
        recovery: None,
        cipher: Cipher::best(),
    }
}

fn open(vfs: &MemVfs, key: Option<&KeyOptions>) -> Result<Engine> {
    Engine::open(Arc::new(vfs.clone()), dir(), options(), true, "test", key)
}

fn refusal(result: Result<Engine>) -> String {
    match result {
        Err(Error::Key(message)) => message,
        Err(e) => panic!("another error: {e}"),
        Ok(_) => panic!("it opened"),
    }
}

type Contents = BTreeMap<Vec<u8>, Vec<u8>>;

fn contents(engine: &Engine) -> Contents {
    let rows = engine.scan(1, None, None, false, None, None).unwrap();
    rows.into_iter().collect()
}

fn value(n: usize) -> Vec<u8> {
    let filler = vec![b'a' + (n % 26) as u8; n * 37 % 1500];
    [MARKER, n.to_string().as_bytes(), &filler].concat()
}

fn put(engine: &Engine, n: usize) -> Result<()> {
    let op = Op::Put {
        tree: 1,
        key: format!("key-{:04}", n % 300).into_bytes(),
        value: value(n),
    };
    engine.commit(&[op], None).map(|_| ())
}

/// A cluster of a few hundred pages, closed.
fn filled(key: Option<&KeyOptions>) -> (MemVfs, Contents) {
    let vfs = MemVfs::new();
    let engine = open(&vfs, key).unwrap();
    for n in 0..400 {
        put(&engine, n).unwrap();
    }
    let all = contents(&engine);
    engine.close().unwrap();
    (vfs, all)
}

/// Every file of the cluster.
fn files(vfs: &MemVfs) -> Vec<(String, Vec<u8>)> {
    let mut out = Vec::new();
    for dir in [dir().to_path_buf(), dir().join("wal")] {
        for name in vfs.list_dir(&dir).unwrap() {
            if let Ok(bytes) = read_file(vfs, &dir.join(&name)) {
                out.push((name, bytes));
            }
        }
    }
    out
}

fn files_with(vfs: &MemVfs, needle: &[u8]) -> Vec<String> {
    files(vfs)
        .into_iter()
        .filter(|(_, bytes)| bytes.windows(needle.len()).any(|w| w == needle))
        .map(|(name, _)| name)
        .collect()
}

#[test]
fn the_files_show_nothing_of_the_data() {
    for key in [None, Some(key_number(1))] {
        let (vfs, _) = filled(key.as_ref());
        let engine = open(&vfs, key.as_ref()).unwrap();
        for n in 400..420 {
            put(&engine, n).unwrap(); // stays in the log
        }
        for needle in [MARKER, b"key-0107"] {
            let found = files_with(&vfs, needle);
            if key.is_some() {
                assert_eq!(found, [""; 0]);
            } else {
                assert!(found.iter().any(|name| name == DATA_FILE), "{found:?}");
                assert!(found.iter().any(|name| name.contains(".wal")), "{found:?}");
            }
        }
        // Equal pages would show that their contents are equal.
        if key.is_some() {
            let bytes = read_file(&vfs, &data_file()).unwrap();
            let pages: HashSet<_> = bytes.chunks(PS).map(|page| &page[..64]).collect();
            assert_eq!(pages.len(), bytes.len().div_ceil(PS));
        }
    }
}

#[test]
fn only_the_right_key_opens_it() {
    let (vfs, all) = filled(Some(&key_number(1)));
    assert!(refusal(open(&vfs, None)).contains("open it with its key"));
    assert!(refusal(open(&vfs, Some(&key_number(2)))).contains("does not open"));
    assert_eq!(contents(&open(&vfs, Some(&key_number(1))).unwrap()), all);

    // Without its key file it is lost, and says why.
    vfs.remove_file(&dir().join(KEY_FILE)).unwrap();
    drop(open(&vfs, Some(&key_number(1))).unwrap()); // from the second copy
    vfs.remove_file(&dir().join(KEY_FILE)).unwrap();
    vfs.remove_file(&dir().join(KEY_BACKUP)).unwrap();
    assert!(refusal(open(&vfs, None)).contains("key file (KEYS) is missing"));
    assert!(refusal(open(&vfs, Some(&key_number(1)))).contains("not encrypted"));
}

#[test]
fn a_plain_cluster_cannot_take_its_place() {
    let key = key_number(1);
    let (vfs, _) = filled(Some(&key));
    let (plain, _) = filled(None);
    let theirs = read_file(&plain, &data_file()).unwrap();
    write_file_atomic(&vfs, &data_file(), &theirs).unwrap();
    let err = open(&vfs, Some(&key)).unwrap_err();
    assert!(err.to_string().contains("is not encrypted, but"), "{err}");
    // Nor with the key file gone, for a program that gives its key.
    assert!(refusal(open(&plain, Some(&key))).contains("exchanged"));
    assert!(open(&plain, None).is_ok());
}

/// Change the stored page `id`, and make its checksum fit again.
fn tamper(vfs: &MemVfs, id: PageId, change: impl FnOnce(&mut [u8])) {
    let file = vfs.open(&data_file(), OpenMode::Open).unwrap();
    let mut page = vec![0; PS];
    file.read_exact_at(&mut page, id * PS as u64).unwrap();
    change(&mut page);
    let crc = crate::checksum::crc32c(&page[4..]);
    page[..4].copy_from_slice(&crc.to_le_bytes());
    file.write_all_at(&page, id * PS as u64).unwrap();
}

#[test]
fn a_changed_page_is_refused() {
    let key = key_number(1);
    let (vfs, all) = filled(Some(&key));
    let pages = read_file(&vfs, &data_file()).unwrap().len() / PS;
    let first = usize::try_from(FIRST_DATA_PAGE).unwrap();
    let damage = |id: usize, at: usize| {
        let copy = MemVfs::new();
        copy.create_dir_all(&dir().join("wal")).unwrap();
        for (name, bytes) in files(&vfs) {
            let wal = name.contains(".wal");
            let path = if wal { dir().join("wal") } else { dir().into() };
            write_file_atomic(&copy, &path.join(name), &bytes).unwrap();
        }
        tamper(&copy, id as u64, |page| page[at] ^= 1);
        let result = open(&copy, Some(&key)).and_then(|engine| {
            engine.check()?;
            let rows = engine.scan(1, None, None, false, None, None)?;
            Ok(rows.into_iter().collect::<Contents>())
        });
        match result {
            Err(Error::Corruption(_)) => {}
            // A free page is never read. Nothing changed may come out.
            Ok(rows) => assert_eq!(rows, all, "page {id} byte {at}"),
            Err(e) => panic!("page {id} byte {at}: {e}"),
        }
    };
    let spots = [4, 8, 16, 40, 2000, PS - 49, PS - 48, PS - 24, PS - 8];
    for (i, id) in (first..pages).enumerate() {
        damage(id, spots[i % spots.len()]);
    }
    for at in spots {
        damage(first + 1, at);
    }
}

#[test]
fn pages_cannot_be_exchanged() {
    let key = key_number(1);
    let (vfs, _) = filled(Some(&key));
    let bytes = read_file(&vfs, &data_file()).unwrap();
    let page = |id: usize| bytes[id * PS..(id + 1) * PS].to_vec();
    let other = page(9);
    tamper(&vfs, 8, |page| page.copy_from_slice(&other));
    let engine = open(&vfs, Some(&key)).unwrap();
    let err = engine.check().unwrap_err();
    assert!(err.to_string().contains("belongs somewhere else"), "{err}");
}

/// Re-encrypt to the end, with `between` after every step.
fn reencrypt(engine: &Engine, mut between: impl FnMut() -> Result<()>) -> Result<()> {
    while !engine.reencrypt_step(8)?.finished {
        between()?;
    }
    Ok(())
}

fn keys_on_disk(engine: &Engine) -> HashSet<u32> {
    let pager = engine.store.pager();
    (0..pager.page_count())
        .map(|id| pager.key_on_disk(id).unwrap())
        .collect()
}

#[test]
fn a_new_data_key_reaches_everything() {
    let key = key_number(1);
    let (vfs, _) = filled(Some(&key));
    let engine = open(&vfs, Some(&key)).unwrap();
    assert!(engine.reencrypt_step(8).unwrap().finished); // nothing to do
    let snapshot = engine.snapshot();
    let before = contents(&engine);
    engine.rotate_data_key().unwrap();
    let info = engine.encryption().unwrap();
    assert!(info.rotating && info.data_key == 2);
    let mut n = 1000;
    reencrypt(&engine, || {
        // Reads and writes go on, and old snapshots still see their moment.
        n += 1;
        put(&engine, n)?;
        let rows = engine.scan(1, None, None, false, None, Some(snapshot.ts))?;
        assert_eq!(rows.into_iter().collect::<Contents>(), before);
        Ok(())
    })
    .unwrap();
    assert!(n > 1010, "only {} steps", n - 1000);
    assert!(!engine.encryption().unwrap().rotating);
    engine.checkpoint().unwrap();
    assert_eq!(keys_on_disk(&engine), HashSet::from([2]));
    let all = contents(&engine);
    engine.close().unwrap();
    let engine = open(&vfs, Some(&key)).unwrap();
    assert_eq!(contents(&engine), all);
    engine.check().unwrap();
}

#[test]
fn a_change_of_the_data_key_waits_for_a_running_step() {
    // The last step of one change forgets the keys that are not the newest.
    // Another change at that moment would make it forget the one in use.
    let key = key_number(1);
    let (vfs, _) = filled(Some(&key));
    let engine = open(&vfs, Some(&key)).unwrap();
    let step = lock(&engine.reencrypt_at);
    std::thread::scope(|s| {
        let change = s.spawn(|| engine.rotate_data_key());
        std::thread::sleep(Duration::from_millis(50));
        assert_eq!(engine.encryption().unwrap().data_key, 1);
        drop(step);
        change.join().unwrap().unwrap();
    });
    assert_eq!(engine.encryption().unwrap().data_key, 2);
}

#[test]
fn pages_that_a_compaction_cut_off_need_no_new_key() {
    // Re-encryption finds pages without the latch, and changes them under it.
    // A compaction may shorten the file in between; that is no damage.
    let key = key_number(1);
    let (vfs, all) = filled(Some(&key));
    let engine = open(&vfs, Some(&key)).unwrap();
    engine.rotate_data_key().unwrap();
    let end = engine.store.pager().page_count();
    engine.change_pages(&[end - 1, end, end + 7]).unwrap();
    while !engine.reencrypt_step(64).unwrap().finished {}
    assert_eq!(engine.trouble(), None);
    assert_eq!(contents(&engine), all);
    engine.check().unwrap();
}

#[test]
fn changes_of_the_data_key_may_overlap() {
    let key = key_number(1);
    let (vfs, all) = filled(Some(&key));
    let engine = open(&vfs, Some(&key)).unwrap();
    std::thread::scope(|s| {
        for _ in 0..3 {
            s.spawn(|| {
                for _ in 0..10 {
                    engine.rotate_data_key().unwrap();
                    while !engine.reencrypt_step(1000).unwrap().finished {}
                }
            });
        }
    });
    assert_eq!(engine.encryption().unwrap().data_key, 31);
    assert!(!engine.encryption().unwrap().rotating);
    drop(engine); // nothing is in the cache any more
    let engine = open(&vfs, Some(&key)).unwrap();
    assert_eq!(contents(&engine), all);
    engine.check().unwrap();
}

#[test]
fn pages_stay_readable_while_encryption_is_turned_on() {
    // With a small cache, readers write changed pages out all the time, also
    // at the moment the key appears.
    let key = key_number(1);
    for round in 0..20 {
        let (vfs, _) = filled(None);
        let engine = open(&vfs, None).unwrap();
        let done = std::sync::atomic::AtomicBool::new(false);
        std::thread::scope(|s| {
            for t in 0..3 {
                let (engine, done) = (&engine, &done);
                s.spawn(move || {
                    let mut n = t;
                    while !done.load(Ordering::Relaxed) {
                        n += 3;
                        put(engine, n).unwrap();
                        engine.scan(1, None, None, false, None, None).unwrap();
                    }
                });
            }
            std::thread::sleep(Duration::from_millis(round % 5));
            engine.enable_encryption(&key).unwrap();
            reencrypt(&engine, || Ok(())).unwrap();
            done.store(true, Ordering::Relaxed);
        });
        engine.check().unwrap();
        assert_eq!(files_with(&vfs, MARKER), [""; 0]);
    }
}

#[test]
fn a_plain_cluster_can_be_encrypted() {
    let key = key_number(1);
    let (vfs, _) = filled(None);
    let engine = open(&vfs, None).unwrap();
    assert!(engine.encryption().is_none());
    assert!(engine.rotate_data_key().is_err());
    engine.enable_encryption(&key).unwrap();
    assert!(engine.enable_encryption(&key).is_err());
    let mut n = 1000;
    reencrypt(&engine, || {
        n += 1;
        put(&engine, n)
    })
    .unwrap();
    let all = contents(&engine);
    engine.close().unwrap();
    assert_eq!(files_with(&vfs, MARKER), [""; 0]);
    assert!(refusal(open(&vfs, None)).contains("is encrypted"));
    let engine = open(&vfs, Some(&key)).unwrap();
    assert_eq!(contents(&engine), all);
    assert_eq!(keys_on_disk(&engine), HashSet::from([1]));
}

/// Crash at every stage of a change of keys, then finish it.
fn crash_while(start_encrypted: bool) {
    let key = key_number(1);
    let initial = start_encrypted.then_some(&key);
    let (clean, _) = filled(initial);
    let clean = files(&clean);
    let mut finished = 0;
    // SENORITA_TEST_SEEDS: every moment, instead of every ninth.
    let long = std::env::var_os("SENORITA_TEST_SEEDS").is_some();
    let stops = (0..900).step_by(if long { 1 } else { 9 });
    let rounds = stops.len();
    for (round, stop) in stops.enumerate() {
        let vfs = MemVfs::new();
        vfs.create_dir_all(&dir().join("wal")).unwrap();
        for (name, bytes) in &clean {
            let wal = name.contains(".wal");
            let path = if wal { dir().join("wal") } else { dir().into() };
            write_file_atomic(&vfs, &path.join(name), bytes).unwrap();
        }
        vfs.sync_dir(&dir().join("wal")).unwrap();
        let engine = open(&vfs, initial).unwrap();
        let mut acknowledged = contents(&engine);
        vfs.set_faults(Faults {
            stop_after: Some(stop),
            ..Faults::default()
        });
        let mut n = 5000;
        let result = if start_encrypted {
            engine.rotate_data_key()
        } else {
            engine.enable_encryption(&key)
        }
        .and_then(|()| {
            reencrypt(&engine, || {
                n += 1;
                put(&engine, n)?;
                let name = format!("key-{:04}", n % 300).into_bytes();
                acknowledged.insert(name, value(n));
                Ok(())
            })
        });
        finished += u32::from(result.is_ok());
        drop(engine);
        vfs.set_faults(Faults::default());
        vfs.crash(Crash::Random(round as u64));

        let when = format!("stopped after {stop} changes");
        let engine = match open(&vfs, Some(&key)) {
            Ok(engine) => engine,
            // It had not begun: still a plain cluster.
            Err(Error::Key(_)) if !start_encrypted => {
                assert!(result.is_err(), "{when}");
                open(&vfs, None).unwrap()
            }
            Err(e) => panic!("{when}: {e}"),
        };
        engine.check().unwrap_or_else(|e| panic!("{when}: {e}"));
        let now = contents(&engine);
        // The last commit may have become durable without being acknowledged.
        let lost: Vec<_> = acknowledged
            .iter()
            .filter(|(name, value)| now.get(*name) != Some(value) && !is_last_commit(name, n))
            .collect();
        assert!(lost.is_empty(), "{when}: {} lost", lost.len());
        if engine.encryption().is_some() {
            reencrypt(&engine, || Ok(())).unwrap();
            assert_eq!(contents(&engine), now, "{when}");
            assert_eq!(keys_on_disk(&engine).len(), 1, "{when}");
            assert!(!engine.encryption().unwrap().rotating, "{when}");
        }
    }
    assert!(finished > 0, "no round got to the end");
    let rounds = u32::try_from(rounds).unwrap();
    assert!(finished < rounds / 10 * 9, "hardly any was interrupted");
}

fn is_last_commit(name: &[u8], n: usize) -> bool {
    name == format!("key-{:04}", n % 300).as_bytes()
}

#[test]
fn a_crash_while_changing_the_data_key_loses_nothing() {
    crash_while(true);
}

#[test]
fn a_crash_while_encrypting_a_plain_cluster_loses_nothing() {
    crash_while(false);
}

#[test]
fn the_ways_to_open_it_can_change() {
    let (vfs, all) = filled(Some(&key_number(1)));
    let engine = open(&vfs, Some(&key_number(1))).unwrap();
    assert!(!engine.encryption().unwrap().has_recovery_key);
    let recovery = engine.create_recovery_key().unwrap();
    engine.set_key_source(&key_number(2).source).unwrap();
    assert!(engine.encryption().unwrap().has_recovery_key);
    drop(engine);
    assert!(open(&vfs, Some(&key_number(1))).is_err());
    drop(open(&vfs, Some(&key_number(2))).unwrap());

    // The recovery key opens it, and the key given with it does from then on.
    let with_recovery = KeyOptions {
        recovery: Some(recovery.clone()),
        ..key_number(3)
    };
    drop(open(&vfs, Some(&with_recovery)).unwrap());
    assert!(open(&vfs, Some(&key_number(2))).is_err());
    let engine = open(&vfs, Some(&key_number(3))).unwrap();

    // A new master key needs a new recovery key.
    let newer = engine
        .rotate_master_key(&key_number(4).source)
        .unwrap()
        .expect("there was one");
    assert_eq!(contents(&engine), all);
    drop(engine);
    assert!(open(&vfs, Some(&with_recovery)).is_err());
    let with_newer = KeyOptions {
        recovery: Some(newer),
        ..key_number(5)
    };
    let engine = open(&vfs, Some(&with_newer)).unwrap();
    assert_eq!(contents(&engine), all);
}

#[test]
fn keys_that_could_not_be_stored_are_not_used() {
    let key = key_number(1);
    let (vfs, _) = filled(Some(&key));
    let engine = open(&vfs, Some(&key)).unwrap();
    vfs.set_faults(Faults {
        fail_writes: 1,
        ..Faults::default()
    });
    assert!(engine.rotate_data_key().is_err());
    let info = engine.encryption().unwrap();
    assert_eq!((info.data_key, info.rotating), (1, false));
    put(&engine, 77).unwrap();
    let all = contents(&engine);
    drop(engine);
    assert_eq!(contents(&open(&vfs, Some(&key)).unwrap()), all);
}

#[test]
fn a_crash_while_creating_can_be_tried_again() {
    let key = key_number(1);
    let mut created = 0;
    for stop in 0..60 {
        let vfs = MemVfs::new();
        vfs.create_dir_all(dir()).unwrap();
        vfs.sync_dir(dir()).unwrap();
        vfs.set_faults(Faults {
            stop_after: Some(stop),
            ..Faults::default()
        });
        created += u32::from(open(&vfs, Some(&key)).is_ok());
        vfs.set_faults(Faults::default());
        vfs.crash(Crash::Random(u64::from(stop)));
        let engine = open(&vfs, Some(&key)).unwrap();
        put(&engine, 1).unwrap();
        drop(engine);
        assert_eq!(contents(&open(&vfs, Some(&key)).unwrap()).len(), 1);
        assert!(open(&vfs, Some(&key_number(2))).is_err());
    }
    assert!(created > 0, "the test never got to the end of creating one");
}

#[test]
fn encrypting_waits_for_whoever_needs_the_old_log() {
    let key = key_number(1);
    let (vfs, _) = filled(None);
    let engine = open(&vfs, None).unwrap();
    engine.start_archive(Path::new("archive")).unwrap();
    engine.archive_step().unwrap();
    put(&engine, 1).unwrap(); // the log has a plain record, and the archive not yet
    let all = contents(&engine);
    engine.enable_encryption(&key).unwrap();
    let copy = engine.store.start_copy().unwrap();
    let step = || engine.reencrypt_step(1000).unwrap();
    let mut steps = 0;
    while !step().waiting {
        steps += 1;
        assert!(steps < 100);
    }
    // Everything is encrypted, except for the log.
    let plain = files_with(&vfs, MARKER);
    assert!(!plain.is_empty() && plain.iter().all(|name| name.ends_with(".wal")));
    // First the archive gets it, and then the copy is done.
    engine.archive_step().unwrap();
    for _ in 0..3 {
        let step = step();
        assert!(step.waiting && !step.finished);
        assert!(engine.encryption().unwrap().rotating);
    }
    drop(copy);
    // Nothing else has to happen: no commit, no checkpoint.
    let done = engine.checkpoints().done;
    assert!(!step().waiting);
    reencrypt(&engine, || Ok(())).unwrap();
    assert_eq!(engine.checkpoints().done, done);
    assert_eq!(files_with(&vfs, MARKER), [""; 0]);
    assert_eq!(contents(&engine), all);
}

#[test]
fn encrypting_waits_for_the_end_of_a_file_that_was_cut() {
    let key = key_number(1);
    let (vfs, _) = filled(None);
    let engine = open(&vfs, None).unwrap();
    engine.commit(&[Op::DropTree { tree: 1 }], None).unwrap();
    engine.checkpoint().unwrap();
    let pages = || {
        let file = vfs.open(&data_file(), OpenMode::Open).unwrap();
        file.size().unwrap() / PS as u64
    };
    // The compaction frees the end of the file, but it is being copied.
    let copy = engine.store.start_copy().unwrap();
    let before = pages();
    assert_eq!(copy.saved.page_count, before);
    while !engine.vacuum(1000).unwrap().finished {}
    engine.start_compaction();
    while !engine.compact_step(1000).unwrap().finished {}
    assert!(engine.page_count() < before);
    engine.enable_encryption(&key).unwrap();
    while !engine.reencrypt_step(1000).unwrap().waiting {}
    assert_eq!(pages(), before);
    // The next copy needs neither the old log nor the end of the file. But the
    // file keeps its length for that one, too.
    let next = engine.store.start_copy().unwrap();
    drop(copy);
    for _ in 0..3 {
        let step = engine.reencrypt_step(1000).unwrap();
        assert!(step.waiting && !step.finished);
    }
    assert_eq!(files_with(&vfs, MARKER), [DATA_FILE]);
    assert_eq!(pages(), before);
    drop(next);
    reencrypt(&engine, || Ok(())).unwrap();
    assert_eq!(files_with(&vfs, MARKER), [""; 0]);
    assert_eq!(pages(), engine.page_count());
}

#[test]
fn encrypting_is_not_done_while_the_old_log_is_there() {
    let key = key_number(1);
    let (vfs, _) = filled(None);
    let engine = open(&vfs, None).unwrap();
    put(&engine, 1).unwrap(); // the log has a plain record
    engine.enable_encryption(&key).unwrap();
    vfs.set_faults(Faults {
        fail_removes: u32::MAX, // another program has the log open
        ..Faults::default()
    });
    for _ in 0..2 {
        let err = reencrypt(&engine, || Ok(())).unwrap_err();
        assert!(err.to_string().contains("still there"), "{err}");
        assert!(engine.encryption().unwrap().rotating);
    }
    vfs.set_faults(Faults::default());
    reencrypt(&engine, || Ok(())).unwrap();
    assert!(!engine.encryption().unwrap().rotating);
    engine.check().unwrap();
    assert_eq!(files_with(&vfs, MARKER), [""; 0]);
}
