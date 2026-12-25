use std::fs;
use std::io::ErrorKind;
use std::os::windows::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::Duration;

use super::*;

// --- conformance: OsVfs and MemVfs must behave the same --------------------------

fn conformance(vfs: &dyn Vfs, root: &Path) {
    let p = |name: &str| root.join(name);
    vfs.create_dir_all(&p("db")).unwrap();
    assert!(vfs.exists(&p("db")).unwrap());

    // open modes
    assert_eq!(
        vfs.open(&p("db/a"), OpenMode::Open).unwrap_err().kind(),
        ErrorKind::NotFound
    );
    let a = vfs.open(&p("db/a"), OpenMode::CreateNew).unwrap();
    assert_eq!(
        vfs.open(&p("db/a"), OpenMode::CreateNew)
            .unwrap_err()
            .kind(),
        ErrorKind::AlreadyExists
    );
    assert_eq!(
        vfs.open(&p("missing/a"), OpenMode::OpenOrCreate)
            .unwrap_err()
            .kind(),
        ErrorKind::NotFound
    );

    // positional I/O
    a.write_all_at(b"hello", 0).unwrap();
    a.write_all_at(b"world", 10).unwrap(); // leaves a zero-filled gap
    assert_eq!(a.size().unwrap(), 15);
    let mut buf = [0u8; 15];
    a.read_exact_at(&mut buf, 0).unwrap();
    assert_eq!(&buf, b"hello\0\0\0\0\0world");
    let mut short = [0u8; 4];
    assert_eq!(a.read_at(&mut short, 13).unwrap(), 2);
    assert_eq!(a.read_at(&mut short, 15).unwrap(), 0);
    assert_eq!(
        a.read_exact_at(&mut short, 13).unwrap_err().kind(),
        ErrorKind::UnexpectedEof
    );
    a.set_len(5000).unwrap();
    let end = usize::try_from(a.written_end().unwrap()).unwrap();
    assert!((15..=5000).contains(&end));
    let mut rest = vec![1; 5000 - end];
    a.read_exact_at(&mut rest, end as u64).unwrap();
    assert!(rest.iter().all(|&b| b == 0));
    a.set_len(5).unwrap();
    assert_eq!(a.size().unwrap(), 5);
    assert_eq!(a.written_end().unwrap(), 5);
    a.sync_data().unwrap();
    a.sync_all().unwrap();
    drop(a);

    // a second handle sees the same data
    let again = vfs.open(&p("db/a"), OpenMode::OpenOrCreate).unwrap();
    assert_eq!(again.size().unwrap(), 5);
    drop(again);

    // rename replaces atomically; listing is sorted
    write_file_atomic(vfs, &p("db/b"), b"old").unwrap();
    write_file_atomic(vfs, &p("db/b"), b"new").unwrap();
    assert_eq!(read_file(vfs, &p("db/b")).unwrap(), b"new");
    vfs.rename(&p("db/a"), &p("db/c")).unwrap();
    vfs.create_dir_all(&p("db/sub")).unwrap();
    assert_eq!(vfs.list_dir(&p("db")).unwrap(), ["b", "c", "sub"]);
    vfs.sync_dir(&p("db")).unwrap();
    assert_eq!(
        vfs.sync_dir(&p("missing")).unwrap_err().kind(),
        ErrorKind::NotFound
    );

    vfs.remove_file(&p("db/c")).unwrap();
    assert!(!vfs.exists(&p("db/c")).unwrap());
    assert_eq!(
        vfs.remove_file(&p("db/c")).unwrap_err().kind(),
        ErrorKind::NotFound
    );

    // exclusive lock
    let lock = vfs.try_lock(&p("db/LOCK"), "pid 1").unwrap();
    let err = vfs.try_lock(&p("db/LOCK"), "pid 2").unwrap_err();
    assert_eq!(err.kind(), ErrorKind::WouldBlock);
    drop(lock);
    let _relock = vfs.try_lock(&p("db/LOCK"), "pid 3").unwrap();
}

#[test]
fn os_vfs_conformance() {
    let dir = tempfile::tempdir().unwrap();
    conformance(&OsVfs::new(), dir.path());
}

#[test]
fn mem_vfs_conformance() {
    conformance(&MemVfs::new(), Path::new(""));
}

#[test]
fn os_lock_error_names_the_holder() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = OsVfs::new();
    let path = dir.path().join("LOCK");
    let _held = vfs.try_lock(&path, "pid 4242 on build-box").unwrap();
    let err = vfs.try_lock(&path, "pid 1").unwrap_err();
    assert!(err.to_string().contains("pid 4242 on build-box"), "{err}");
}

#[test]
fn an_os_lock_does_without_its_owner_text() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = OsVfs::new();
    let path = dir.path().join("LOCK");
    fs::create_dir(dir.path().join("LOCK.owner")).unwrap(); // so it cannot be written
    let held = vfs.try_lock(&path, "pid 1").unwrap();
    let err = vfs.try_lock(&path, "pid 2").unwrap_err();
    assert_eq!(err.kind(), ErrorKind::WouldBlock);
    drop(held);
    vfs.try_lock(&path, "pid 3").unwrap();
}

#[test]
fn os_sync_dir_flushes_the_directory() {
    OsVfs::new().sync_dir(Path::new("")).unwrap();
    // `sync_dir` lets a file system pass that cannot do it. NTFS can.
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("new"), b"").unwrap();
    os::flush_dir(dir.path()).unwrap();
}

#[test]
fn os_files_say_how_far_they_were_written() {
    // NTFS does. It spares opening a cluster reading a log segment that is
    // mostly empty.
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a");
    let vfs = OsVfs::new();
    let file = vfs.open(&path, OpenMode::CreateNew).unwrap();
    assert_eq!(file.written_end().unwrap(), 0);
    file.set_len(1 << 26).unwrap();
    assert_eq!(file.written_end().unwrap(), 0);
    file.write_all_at(b"the end", 100_000).unwrap();
    file.write_all_at(b"the start", 0).unwrap();
    let written = 100_007..=110_000;
    assert!(written.contains(&file.written_end().unwrap()));
    let another = vfs.open(&path, OpenMode::Open).unwrap();
    assert!(written.contains(&another.written_end().unwrap()));
    drop((file, another));
    let file = vfs.open(&path, OpenMode::Open).unwrap();
    let end = file.written_end().unwrap();
    assert!(written.contains(&end));
    let mut rest = vec![1; 1 << 20];
    file.read_exact_at(&mut rest, end).unwrap();
    assert!(rest.iter().all(|&b| b == 0));
    // Zeros that were written count too.
    file.write_all_at(&[0; 5000], 200_000).unwrap();
    assert!(file.written_end().unwrap() >= 205_000);
}

#[test]
fn os_files_that_others_hold_for_a_moment_are_waited_for() {
    let dir = tempfile::tempdir().unwrap();
    let vfs = OsVfs::new();
    let path = dir.path().join("held");
    // As a virus scanner may: nobody else can open, rename or remove it.
    let hold = || {
        fs::write(&path, b"x").unwrap();
        fs::OpenOptions::new()
            .read(true)
            .share_mode(0)
            .open(&path)
            .unwrap()
    };
    let hold_for_a_moment = || {
        let held = hold();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            drop(held);
        })
    };
    let holder = hold_for_a_moment();
    vfs.open(&path, OpenMode::Open).unwrap();
    holder.join().unwrap();
    let holder = hold_for_a_moment();
    vfs.rename(&path, &dir.path().join("renamed")).unwrap();
    holder.join().unwrap();
    let holder = hold_for_a_moment();
    vfs.remove_file(&path).unwrap();
    holder.join().unwrap();
    // Not for ever: a program may never let go.
    let _held = hold();
    assert!(vfs.open(&path, OpenMode::Open).is_err());
}

// --- crash simulation ---------------------------------------------------------------

fn path(name: &str) -> PathBuf {
    PathBuf::from(name)
}

fn read_or_none(vfs: &MemVfs, name: &str) -> Option<Vec<u8>> {
    match read_file(vfs, &path(name)) {
        Ok(data) => Some(data),
        Err(e) if e.kind() == ErrorKind::NotFound => None,
        Err(e) => panic!("{e}"),
    }
}

#[test]
fn synced_data_survives_every_crash() {
    for seed in 0..200 {
        let vfs = MemVfs::new();
        let f = vfs.open(&path("f"), OpenMode::CreateNew).unwrap();
        f.write_all_at(&[7u8; 3000], 0).unwrap();
        f.sync_data().unwrap();
        vfs.sync_dir(Path::new("")).unwrap();
        f.write_all_at(&[9u8; 100], 5000).unwrap(); // never synced
        vfs.crash(Crash::Random(seed));
        let data = read_or_none(&vfs, "f").unwrap();
        assert_eq!(&data[..3000], &[7u8; 3000][..], "seed {seed}");
    }
}

#[test]
fn unsynced_data_is_lost_in_the_worst_case() {
    let vfs = MemVfs::new();
    let f = vfs.open(&path("f"), OpenMode::CreateNew).unwrap();
    f.write_all_at(b"durable", 0).unwrap();
    f.sync_data().unwrap();
    vfs.sync_dir(Path::new("")).unwrap();
    f.write_all_at(b"VOLATILE", 0).unwrap();
    vfs.crash(Crash::LoseUnsynced);
    assert_eq!(read_or_none(&vfs, "f").unwrap(), b"durable");
}

#[test]
fn torn_writes_mix_old_and_new_sectors() {
    let mut saw_mixed = false;
    for seed in 0..100 {
        let vfs = MemVfs::new();
        let f = vfs.open(&path("f"), OpenMode::CreateNew).unwrap();
        f.write_all_at(&[b'o'; 2048], 0).unwrap();
        f.sync_data().unwrap();
        vfs.sync_dir(Path::new("")).unwrap();
        f.write_all_at(&[b'n'; 2048], 0).unwrap(); // four sectors, unsynced
        vfs.crash(Crash::Random(seed));
        let data = read_or_none(&vfs, "f").unwrap();
        for sector in data.chunks(512) {
            let first = sector[0];
            assert!(sector.iter().all(|&b| b == first), "a sector was split");
        }
        saw_mixed |= data.contains(&b'o') && data.contains(&b'n');
    }
    assert!(
        saw_mixed,
        "random crashes should sometimes tear a multi-sector write"
    );
}

#[test]
fn new_file_needs_a_directory_sync() {
    let mut lost = 0;
    for seed in 0..100 {
        let vfs = MemVfs::new();
        let f = vfs.open(&path("f"), OpenMode::CreateNew).unwrap();
        f.write_all_at(b"data", 0).unwrap();
        f.sync_data().unwrap(); // data synced, directory entry not
        vfs.crash(Crash::Random(seed));
        if read_or_none(&vfs, "f").is_none() {
            lost += 1;
        }
    }
    assert!(
        lost > 0,
        "a file whose directory was never synced must sometimes vanish"
    );

    let vfs = MemVfs::new();
    let f = vfs.open(&path("f"), OpenMode::CreateNew).unwrap();
    f.write_all_at(b"data", 0).unwrap();
    f.sync_data().unwrap();
    vfs.sync_dir(Path::new("")).unwrap();
    vfs.crash(Crash::LoseUnsynced);
    assert_eq!(read_or_none(&vfs, "f").unwrap(), b"data");
}

#[test]
fn atomic_write_leaves_old_or_new_never_a_mix() {
    let mut outcomes = std::collections::BTreeSet::new();
    for seed in 0..200 {
        let vfs = MemVfs::new();
        write_file_atomic(&vfs, &path("meta"), &[b'A'; 1500]).unwrap();
        // Crash in the middle of the second replacement: after the rename,
        // before the directory sync.
        let tmp = vfs.open(&path("meta.tmp"), OpenMode::OpenOrCreate).unwrap();
        tmp.write_all_at(&[b'B'; 1500], 0).unwrap();
        tmp.sync_all().unwrap();
        vfs.rename(&path("meta.tmp"), &path("meta")).unwrap();
        vfs.crash(Crash::Random(seed));
        let data = read_or_none(&vfs, "meta").expect("meta always exists");
        assert!(
            data == [b'A'; 1500] || data == [b'B'; 1500],
            "seed {seed}: partial file"
        );
        outcomes.insert(data[0]);
    }
    assert_eq!(outcomes.len(), 2, "both outcomes should occur across seeds");
}

#[test]
fn crash_is_reproducible_from_the_seed() {
    let run = |seed| {
        let vfs = MemVfs::new();
        let f = vfs.open(&path("f"), OpenMode::CreateNew).unwrap();
        vfs.sync_dir(Path::new("")).unwrap();
        for i in 0..20u8 {
            f.write_all_at(&[i; 700], u64::from(i) * 300).unwrap();
        }
        vfs.crash(Crash::Random(seed));
        read_or_none(&vfs, "f")
    };
    assert_eq!(run(42), run(42));
}

#[test]
fn crash_invalidates_handles_and_locks() {
    let vfs = MemVfs::new();
    let f = vfs.open(&path("f"), OpenMode::CreateNew).unwrap();
    let lock = vfs.try_lock(&path("LOCK"), "me").unwrap();
    vfs.crash(Crash::KeepUnsynced);
    let mut buf = [0u8; 1];
    assert!(f.read_at(&mut buf, 0).is_err());
    let _relock = vfs.try_lock(&path("LOCK"), "after reboot").unwrap();
    drop(lock); // must not release the new lock
    assert!(vfs.try_lock(&path("LOCK"), "third").is_err());
}

// --- fault injection --------------------------------------------------------------------

#[test]
fn failed_sync_does_not_make_data_durable() {
    let vfs = MemVfs::new();
    let f = vfs.open(&path("f"), OpenMode::CreateNew).unwrap();
    vfs.sync_dir(Path::new("")).unwrap();
    f.write_all_at(b"data", 0).unwrap();
    vfs.set_faults(Faults {
        fail_syncs: 1,
        ..Faults::default()
    });
    assert!(f.sync_data().is_err());
    assert_eq!(vfs.faults().fail_syncs, 0);
    vfs.crash(Crash::LoseUnsynced);
    assert_eq!(read_or_none(&vfs, "f").unwrap(), b"");
}

#[test]
fn injected_write_failure() {
    let vfs = MemVfs::new();
    let f = vfs.open(&path("f"), OpenMode::CreateNew).unwrap();
    vfs.set_faults(Faults {
        fail_writes: 1,
        ..Faults::default()
    });
    assert!(f.write_all_at(b"x", 0).is_err());
    f.write_all_at(b"y", 0).unwrap();
    assert_eq!(read_or_none(&vfs, "f").unwrap(), b"y");
}

#[test]
fn disk_full() {
    let vfs = MemVfs::new();
    vfs.set_faults(Faults {
        space_limit: Some(1000),
        ..Faults::default()
    });
    let f = vfs.open(&path("f"), OpenMode::CreateNew).unwrap();
    f.write_all_at(&[1; 800], 0).unwrap();
    f.write_all_at(&[2; 100], 0).unwrap(); // overwriting needs no new space
    let err = f.write_all_at(&[3; 300], 800).unwrap_err();
    assert_eq!(err.kind(), ErrorKind::StorageFull);
    assert_eq!(f.set_len(2000).unwrap_err().kind(), ErrorKind::StorageFull);
    f.set_len(100).unwrap(); // shrinking frees space
    f.write_all_at(&[4; 500], 100).unwrap();
}

#[test]
fn mem_vfs_rejects_escaping_paths() {
    let vfs = MemVfs::new();
    for bad in ["../x", "/abs"] {
        assert_eq!(
            vfs.open(Path::new(bad), OpenMode::OpenOrCreate)
                .unwrap_err()
                .kind(),
            ErrorKind::InvalidInput,
            "{bad}"
        );
    }
}

#[test]
fn a_failing_write_leaves_whole_sectors_of_its_first_half() {
    let vfs = MemVfs::new();
    let file = vfs.open(&path("a"), OpenMode::CreateNew).unwrap();
    file.set_len(4096).unwrap();
    for (offset, length, written) in [(0, 32, 0), (0, 2100, 1024), (300, 1000, 212)] {
        vfs.set_faults(Faults {
            fail_writes: 1,
            ..Faults::default()
        });
        file.write_all_at(&[0; 4096], 0).unwrap_err();
        file.write_all_at(&[0; 4096], 0).unwrap();
        vfs.set_faults(Faults {
            fail_writes: 1,
            ..Faults::default()
        });
        file.write_all_at(&vec![1; length], offset).unwrap_err();
        let mut found = [0; 4096];
        file.read_exact_at(&mut found, 0).unwrap();
        let ones = found.iter().filter(|&&b| b == 1).count();
        assert_eq!(ones, written, "{length} bytes at {offset}");
    }
}

#[test]
fn a_full_disk_takes_what_fits_and_has_room_again_after_a_removal() {
    let vfs = MemVfs::new();
    vfs.set_faults(Faults {
        space_limit: Some(3000),
        ..Faults::default()
    });
    let a = vfs.open(&path("a"), OpenMode::CreateNew).unwrap();
    let b = vfs.open(&path("b"), OpenMode::CreateNew).unwrap();
    a.write_all_at(&[1; 1000], 0).unwrap();
    let full = b.write_all_at(&[2; 5000], 0).unwrap_err();
    assert_eq!(full.kind(), ErrorKind::StorageFull);
    assert_eq!(b.size().unwrap(), 1536);
    assert!(b.set_len(2001).is_err());
    vfs.remove_file(&path("a")).unwrap();
    b.set_len(3000).unwrap();
}

#[test]
fn a_file_can_refuse_to_go() {
    let vfs = MemVfs::new();
    drop(vfs.open(&path("a"), OpenMode::CreateNew).unwrap());
    vfs.set_faults(Faults {
        fail_removes: 1,
        ..Faults::default()
    });
    vfs.remove_file(&path("a")).unwrap_err();
    assert!(vfs.exists(&path("a")).unwrap());
    vfs.remove_file(&path("a")).unwrap();
}

#[test]
fn a_disk_that_cannot_read_a_sector_is_damage_and_other_errors_are_not() {
    let error = |code| unreadable(std::io::Error::from_raw_os_error(code), "page 7");
    for code in [23, 27, 323] {
        let Error::Corruption(why) = error(code) else {
            panic!("{code} is damage");
        };
        assert!(why.contains("cannot read page 7"), "{why}");
    }
    // No permission, a share that went away, a device that did not answer.
    for code in [5, 59, 1117] {
        assert!(matches!(error(code), Error::Io(_)), "{code}");
    }
}
