use std::path::Path;
use std::sync::{Arc, OnceLock};

use super::*;
use crate::crypto::{Cipher, KeySource, Keys, Secret};
use crate::vfs::{Crash, Faults, MemVfs, OpenMode};

fn dir() -> &'static Path {
    Path::new("wal")
}

fn small() -> WalOptions {
    WalOptions { segment_size: 4096 }
}

/// The keys of the files in these tests. This file is compiled twice: as
/// `tests`, without encryption, and as `encrypted_tests`.
fn ring() -> Arc<KeyRing> {
    static RING: OnceLock<Arc<KeyRing>> = OnceLock::new();
    let ring = RING.get_or_init(|| {
        let encrypted = module_path!().ends_with("encrypted_tests");
        let source = KeySource::Key(Secret::new([7; 32]));
        let keys = encrypted.then(|| Keys::create(Cipher::best(), 4096, &source).unwrap());
        KeyRing::new(keys.as_ref())
    });
    Arc::clone(ring)
}

fn recover_all(vfs: &MemVfs, from: Lsn) -> (Wal, WalRecovery, Vec<Record>) {
    let mut records = Vec::new();
    let (wal, report) = Wal::recover(Arc::new(vfs.clone()), dir(), small(), from, ring(), |r| {
        records.push(r);
        Ok(Replay::Continue)
    })
    .unwrap();
    (wal, report, records)
}

fn payload(i: u32) -> Vec<u8> {
    let len = 10 + (i as usize * 37) % 300;
    (0..len).map(|j| (i as usize + j) as u8).collect()
}

#[test]
fn commit_and_recover_roundtrip_across_segments() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    let mut lsns = Vec::new();
    for i in 0..100 {
        lsns.push(wal.commit(KIND_COMMIT, &payload(i)).unwrap());
    }
    assert!(wal.segment_count() > 3, "small segments should rotate");
    assert!(lsns.windows(2).all(|w| w[0] < w[1]));
    let end = wal.next_lsn();
    assert_eq!(wal.durable_lsn(), end);
    drop(wal);

    vfs.crash(Crash::LoseUnsynced);
    let (wal, report, records) = recover_all(&vfs, 0);
    assert_eq!(report.records, 100);
    assert_eq!(report.end_lsn, end);
    assert_eq!(report.trailing_garbage, 0);
    for (i, record) in records.iter().enumerate() {
        assert_eq!(record.lsn, lsns[i]);
        assert_eq!(record.kind, KIND_COMMIT);
        assert_eq!(record.payload, payload(i as u32));
    }
    // The recovered log keeps going from where it ended.
    assert_eq!(wal.commit(KIND_COMMIT, b"after").unwrap(), end);
}

#[test]
fn recovery_skips_records_before_the_checkpoint() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    let mut lsns = Vec::new();
    for i in 0..40 {
        lsns.push(wal.commit(KIND_COMMIT, &payload(i)).unwrap());
    }
    drop(wal);
    let (_, report, records) = recover_all(&vfs, lsns[25]);
    assert_eq!(report.records, 15);
    assert_eq!(records[0].lsn, lsns[25]);
}

#[test]
fn unsynced_tail_is_dropped_and_synced_records_always_survive() {
    for seed in 0..100 {
        let vfs = MemVfs::new();
        let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
        for i in 0..20 {
            wal.commit(KIND_COMMIT, &payload(i)).unwrap();
        }
        let durable = wal.next_lsn();
        for i in 20..30 {
            wal.append(KIND_COMMIT, &payload(i)).unwrap(); // never synced
        }
        drop(wal);
        vfs.crash(Crash::Random(seed));

        let (wal, report, records) = recover_all(&vfs, 0);
        assert!(records.len() >= 20, "seed {seed}: lost a synced record");
        for (i, record) in records.iter().enumerate() {
            assert_eq!(record.payload, payload(i as u32), "seed {seed}");
        }
        assert!(report.end_lsn >= durable);
        // The torn tail is erased, so a second recovery sees exactly the same.
        wal.commit(KIND_COMMIT, b"next").unwrap();
        drop(wal);
        let (_, again, records2) = recover_all(&vfs, 0);
        assert_eq!(records2.len(), records.len() + 1, "seed {seed}");
        assert_eq!(again.trailing_garbage, 0);
    }
}

#[test]
fn torn_tail_is_reported() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    wal.commit(KIND_COMMIT, b"good").unwrap();
    let tail = wal.next_lsn();
    drop(wal);
    // Write half a record by hand after the end of the log.
    let file = vfs.open(&segment_path(dir(), 0), OpenMode::Open).unwrap();
    let record = encode_record(tail, KIND_COMMIT, &[7u8; 100], &ring()).unwrap();
    file.write_all_at(&record[..60], SEGMENT_HEADER as u64 + tail)
        .unwrap();
    let (_, report, records) = recover_all(&vfs, 0);
    assert_eq!(records.len(), 1);
    assert!(report.trailing_garbage > 0, "{report:?}");
}

#[test]
fn damage_before_a_newer_segment_is_corruption() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    for i in 0..60 {
        wal.commit(KIND_COMMIT, &payload(i)).unwrap();
    }
    assert!(wal.segment_count() >= 2);
    drop(wal);
    let file = vfs.open(&segment_path(dir(), 0), OpenMode::Open).unwrap();
    file.write_all_at(&[0xEE; 4], SEGMENT_HEADER as u64 + 200)
        .unwrap();
    let err = Wal::recover(Arc::new(vfs.clone()), dir(), small(), 0, ring(), |_| {
        Ok(Replay::Continue)
    })
    .unwrap_err();
    assert!(
        matches!(&err, Error::Corruption(m) if m.contains("newer segments")),
        "{err}"
    );
}

/// Change one byte of the first record and make its checksum fit again.
fn tamper(vfs: &MemVfs, at: usize) {
    let file = vfs.open(&segment_path(dir(), 0), OpenMode::Open).unwrap();
    let mut head = [0; RECORD_HEADER];
    file.read_exact_at(&mut head, SEGMENT_HEADER as u64)
        .unwrap();
    let len = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
    let mut record = vec![0; RECORD_HEADER + len];
    file.read_exact_at(&mut record, SEGMENT_HEADER as u64)
        .unwrap();
    record[at] ^= 1;
    let (head, payload) = record.split_at(RECORD_HEADER);
    let crc = record_crc(head, payload);
    record[4..8].copy_from_slice(&crc.to_le_bytes());
    file.write_all_at(&record, SEGMENT_HEADER as u64).unwrap();
}

#[test]
fn a_record_changed_on_purpose_is_corruption() {
    if ring().active_key() == 0 {
        return; // nothing protects a plain log from that
    }
    // Its kind, its key number, and then the nonce, the tag and the payload.
    for at in [16, 17, 20, 21, 40, 45, 60, 61, 64] {
        let vfs = MemVfs::new();
        let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
        wal.commit(KIND_COMMIT, b"good").unwrap();
        drop(wal);
        tamper(&vfs, at);
        // Never taken for the torn end of the log, which is cut off silently.
        let opened = Wal::recover(Arc::new(vfs), dir(), small(), 0, ring(), |_| {
            Ok(Replay::Continue)
        });
        let err = opened.unwrap_err();
        assert!(matches!(&err, Error::Corruption(_)), "byte {at}: {err}");
    }
}

#[test]
fn missing_segments_are_corruption() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 1000, ring()).unwrap();
    wal.commit(KIND_COMMIT, b"x").unwrap();
    drop(wal);
    let err = Wal::recover(Arc::new(vfs.clone()), dir(), small(), 10, ring(), |_| {
        Ok(Replay::Continue)
    })
    .unwrap_err();
    assert!(
        matches!(&err, Error::Corruption(m) if m.contains("missing")),
        "{err}"
    );
}

#[test]
fn torn_segment_header_on_the_newest_segment_is_discarded() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    wal.commit(KIND_COMMIT, b"kept").unwrap();
    drop(wal);
    // A crash while the next segment was being created: junk header.
    let junk = vfs
        .open(&segment_path(dir(), 1), OpenMode::CreateNew)
        .unwrap();
    junk.write_all_at(&[0xAB; 10], 0).unwrap();
    let (_, report, records) = recover_all(&vfs, 0);
    assert_eq!(records.len(), 1);
    assert_eq!(report.records, 1);
    assert!(!vfs.exists(&segment_path(dir(), 1)).unwrap());
}

#[test]
fn checkpoint_removes_old_segments() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    for i in 0..60 {
        wal.commit(KIND_COMMIT, &payload(i)).unwrap();
    }
    let checkpoint = wal.next_lsn();
    wal.remove_segments_before(checkpoint).unwrap();
    assert_eq!(wal.segment_count(), 1);
    assert_eq!(vfs.list_dir(dir()).unwrap().len(), 1);
    wal.commit(KIND_COMMIT, b"after checkpoint").unwrap();
    drop(wal);
    let (_, report, records) = recover_all(&vfs, checkpoint);
    assert_eq!(report.records, 1);
    assert_eq!(records[0].payload, b"after checkpoint");
}

#[test]
fn failed_fsync_is_fatal() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    wal.commit(KIND_COMMIT, b"ok").unwrap();
    vfs.set_faults(Faults {
        fail_syncs: 1,
        ..Faults::default()
    });
    assert!(wal.commit(KIND_COMMIT, b"fails").is_err());
    // Even though the disk works again, the log refuses to continue.
    let err = wal.commit(KIND_COMMIT, b"refused").unwrap_err();
    assert!(err.to_string().contains("refuses further writes"), "{err}");
    assert!(wal.append(KIND_COMMIT, b"refused").is_err());
}

#[test]
fn group_commit_from_many_threads() {
    let vfs = MemVfs::new();
    let wal = Wal::create(
        Arc::new(vfs.clone()),
        dir(),
        WalOptions {
            segment_size: 1 << 20,
        },
        0,
        ring(),
    )
    .unwrap();
    let mut all: Vec<(Lsn, Vec<u8>)> = std::thread::scope(|s| {
        let handles: Vec<_> = (0..8u32)
            .map(|t| {
                let wal = &wal;
                s.spawn(move || {
                    (0..50u32)
                        .map(|i| {
                            let data = payload(t * 1000 + i);
                            let lsn = wal.commit(KIND_COMMIT, &data).unwrap();
                            assert!(wal.durable_lsn() > lsn, "returned before durable");
                            (lsn, data)
                        })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        handles
            .into_iter()
            .flat_map(|h| h.join().unwrap())
            .collect()
    });
    all.sort();
    drop(wal);
    vfs.crash(Crash::LoseUnsynced);
    let (_, _, records) = recover_all(&vfs, 0);
    assert_eq!(records.len(), 400);
    for (record, (lsn, data)) in records.iter().zip(&all) {
        assert_eq!((&record.lsn, &record.payload), (lsn, data));
    }
}

#[test]
fn a_record_larger_than_a_segment_still_fits() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    let big = vec![5u8; 20_000];
    wal.commit(KIND_COMMIT, b"before").unwrap();
    wal.commit(KIND_COMMIT, &big).unwrap();
    wal.commit(KIND_COMMIT, b"after").unwrap();
    drop(wal);
    let (_, _, records) = recover_all(&vfs, 0);
    let payloads: Vec<_> = records.iter().map(|r| r.payload.len()).collect();
    assert_eq!(payloads, [6, 20_000, 5]);
}

// --- segments made ahead (M7 design, step 1) ----------------------------------------------------

/// Commit records until the current segment is half full.
fn fill_half(wal: &Wal, lsns: &mut Vec<Lsn>) {
    while lock(&wal.writer).offset < small().segment_size / 2 {
        let i = u32::try_from(lsns.len()).unwrap();
        lsns.push(wal.commit(KIND_COMMIT, &payload(i)).unwrap());
    }
}

#[test]
fn a_segment_made_ahead_starts_with_one_sync() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    wal.prepare_segment().unwrap();
    assert!(
        !wal.has_spare_segment(),
        "not before the segment is half full"
    );
    let mut lsns = Vec::new();
    fill_half(&wal, &mut lsns);
    wal.prepare_segment().unwrap();
    assert!(wal.has_spare_segment());
    wal.prepare_segment().unwrap(); // once is enough
    assert!(vfs.exists(&segment_path(dir(), 1)).unwrap());
    // The commit that starts it: a sync of the old segment, and one of the new
    // one for the commit itself. Without the spare, the new file and its folder
    // would be synced too.
    loop {
        let syncs = vfs.sync_count();
        let i = u32::try_from(lsns.len()).unwrap();
        lsns.push(wal.commit(KIND_COMMIT, &payload(i)).unwrap());
        if wal.segment_count() == 2 {
            assert_eq!(vfs.sync_count() - syncs, 2);
            break;
        }
    }
    assert!(!wal.has_spare_segment());
    let end = wal.next_lsn();
    drop(wal);
    vfs.crash(Crash::LoseUnsynced);
    let (wal, report, records) = recover_all(&vfs, 0);
    assert_eq!(records.len(), lsns.len());
    assert_eq!(report.end_lsn, end);
    assert_eq!(wal.segment_count(), 2);
}

#[test]
fn a_segment_made_ahead_and_never_started_is_deleted_by_recovery() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    let mut lsns = Vec::new();
    fill_half(&wal, &mut lsns);
    wal.prepare_segment().unwrap();
    drop(wal);
    vfs.crash(Crash::LoseUnsynced);
    let (wal, report, records) = recover_all(&vfs, 0);
    assert_eq!(records.len(), lsns.len());
    assert_eq!(report.trailing_garbage, 0);
    assert!(!vfs.exists(&segment_path(dir(), 1)).unwrap());
    // And the log goes on: the next segment gets that number again.
    fill_half(&wal, &mut lsns);
    wal.prepare_segment().unwrap();
    assert!(vfs.exists(&segment_path(dir(), 1)).unwrap());
}

#[test]
fn a_crash_before_the_new_segment_is_synced_loses_only_what_was_not_synced() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    let mut lsns = Vec::new();
    fill_half(&wal, &mut lsns);
    wal.prepare_segment().unwrap();
    // Appended, never synced: the rotation syncs the old segment, nothing
    // syncs the new one, whose header is lost with its records.
    let durable = lsns.len();
    while wal.segment_count() == 1 {
        wal.append(KIND_COMMIT, &payload(7)).unwrap();
    }
    wal.append(KIND_COMMIT, b"lost").unwrap();
    drop(wal);
    vfs.crash(Crash::LoseUnsynced);
    let (wal, _, records) = recover_all(&vfs, 0);
    assert!(records.len() >= durable, "{} < {durable}", records.len());
    assert!(records.iter().all(|r| r.payload != b"lost"));
    assert_eq!(wal.segment_count(), 1);
    assert!(!vfs.exists(&segment_path(dir(), 1)).unwrap());
}

#[test]
fn a_checkpoint_that_starts_no_segment_deletes_the_ones_before_it() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    for i in 0.. {
        wal.commit(KIND_COMMIT, &payload(i)).unwrap();
        if wal.segment_count() > 3 {
            break;
        }
    }
    let checkpoint = wal.next_lsn();
    wal.commit(KIND_COMMIT, b"after checkpoint").unwrap();
    wal.remove_segments_ending_before(checkpoint).unwrap();
    // The segment that holds the checkpoint stays, and so do appends to it.
    assert_eq!(wal.segment_count(), 1);
    assert_eq!(vfs.list_dir(dir()).unwrap().len(), 1);
    wal.commit(KIND_COMMIT, b"later").unwrap();
    drop(wal);
    let (_, _, records) = recover_all(&vfs, checkpoint);
    let payloads: Vec<&[u8]> = records.iter().map(|r| r.payload.as_slice()).collect();
    assert_eq!(payloads, [&b"after checkpoint"[..], b"later"]);
}

// --- records placed, then written (M7 design, step 1b) ------------------------------------------

#[test]
fn records_written_out_of_order_become_durable_as_a_prefix() {
    let vfs = MemVfs::new();
    let options = WalOptions {
        segment_size: 1 << 20,
    };
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), options, 0, ring()).unwrap();
    let first = wal.place(KIND_COMMIT, b"first").unwrap();
    let second = wal.place(KIND_COMMIT, b"second").unwrap();
    let end = second.end();
    second.write().unwrap();
    std::thread::scope(|s| {
        // Nothing is durable past a record that is not written yet.
        let syncing = s.spawn(|| wal.sync(end));
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert!(!syncing.is_finished());
        assert_eq!(wal.durable_lsn(), 0);
        first.write().unwrap();
        syncing.join().unwrap().unwrap();
    });
    assert_eq!(wal.durable_lsn(), end);
    drop(wal);
    vfs.crash(Crash::LoseUnsynced);
    let (_, _, records) = recover_all(&vfs, 0);
    let payloads: Vec<&[u8]> = records.iter().map(|r| r.payload.as_slice()).collect();
    assert_eq!(payloads, [&b"first"[..], b"second"]);
}

#[test]
fn a_crash_keeps_only_the_records_before_the_first_one_not_written() {
    let vfs = MemVfs::new();
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap();
    wal.commit(KIND_COMMIT, b"kept").unwrap();
    let lost = wal.place(KIND_COMMIT, b"never written").unwrap();
    let after = wal.place(KIND_COMMIT, b"written after it").unwrap();
    after.write().unwrap();
    drop(lost);
    drop(wal); // the process ends: what it wrote stays, nothing was synced
    let (_, report, records) = recover_all(&vfs, 0);
    let payloads: Vec<&[u8]> = records.iter().map(|r| r.payload.as_slice()).collect();
    assert_eq!(payloads, [&b"kept"[..]]);
    assert!(
        report.trailing_garbage > 0,
        "the record after the gap is erased"
    );
}

// --- found in the review (M7 design, step 8) ----------------------------------------------------

fn create(vfs: &MemVfs) -> Wal {
    Wal::create(Arc::new(vfs.clone()), dir(), small(), 0, ring()).unwrap()
}

/// What opening the log says.
fn refusal(vfs: &MemVfs, from: Lsn) -> String {
    let opened = Wal::recover(Arc::new(vfs.clone()), dir(), small(), from, ring(), |_| {
        Ok(Replay::Continue)
    });
    match opened {
        Err(Error::Corruption(why)) => why,
        other => panic!("{other:?}"),
    }
}

fn payloads(records: &[Record]) -> Vec<&[u8]> {
    records.iter().map(|r| r.payload.as_slice()).collect()
}

/// Commit until the log has more than `n` segments; the payloads.
fn commit_until(wal: &Wal, n: usize) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    while wal.segment_count() <= n {
        out.push(payload(u32::try_from(out.len()).unwrap()));
        wal.commit(KIND_COMMIT, out.last().unwrap()).unwrap();
    }
    out
}

fn numbers(vfs: &MemVfs) -> Vec<u64> {
    segment_numbers(vfs, dir()).unwrap()
}

/// Leave the disk `more` bytes of room.
fn fill_disk(vfs: &MemVfs, more: u64) {
    let size = |number| {
        let path = segment_path(dir(), number);
        vfs.open(&path, OpenMode::Open).unwrap().size().unwrap()
    };
    let used: u64 = numbers(vfs).into_iter().map(size).sum();
    vfs.set_faults(Faults {
        space_limit: Some(used + more),
        ..Faults::default()
    });
}

fn is_full(e: &Error) -> bool {
    matches!(e, Error::Io(e) if e.kind() == io::ErrorKind::StorageFull)
}

#[test]
fn recovery_hands_out_only_what_is_durable() {
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    for i in 0..6 {
        wal.append(KIND_COMMIT, &payload(i)).unwrap(); // written, never synced
    }
    drop(wal); // the program ends, not the machine
    let syncs = vfs.sync_count();
    let mut given = 0;
    let (wal, _) = Wal::recover(Arc::new(vfs.clone()), dir(), small(), 0, ring(), |_| {
        assert!(vfs.sync_count() > syncs, "handed out before the sync");
        given += 1;
        Ok(Replay::Continue)
    })
    .unwrap();
    assert_eq!(given, 6);
    assert_eq!(wal.durable_lsn(), wal.next_lsn());
    drop(wal);
    vfs.crash(Crash::LoseUnsynced);
    assert_eq!(recover_all(&vfs, 0).2.len(), 6);
}

#[test]
fn a_damaged_header_is_corruption_on_the_newest_segment_too() {
    for at in [0, 7, 12, 15, 16, 24, 31] {
        let vfs = MemVfs::new();
        let wal = create(&vfs);
        commit_until(&wal, 2);
        let newest = segment_path(dir(), lock(&wal.writer).number);
        drop(wal);
        let file = vfs.open(&newest, OpenMode::Open).unwrap();
        let mut byte = [0];
        file.read_exact_at(&mut byte, at).unwrap();
        file.write_all_at(&[byte[0] ^ 0x10], at).unwrap();
        let why = refusal(&vfs, 0);
        assert!(why.contains("header"), "byte {at}: {why}");
        assert!(vfs.exists(&newest).unwrap(), "it has commits");
    }
}

#[test]
fn a_power_loss_can_take_two_segments_that_were_never_synced() {
    for seed in 0..60 {
        let vfs = MemVfs::new();
        let wal = create(&vfs);
        let mut sent = 0;
        let mut append = |wal: &Wal| {
            wal.append(KIND_COMMIT, &payload(sent)).unwrap();
            sent += 1;
        };
        while lock(&wal.writer).offset < small().segment_size / 2 {
            append(&wal);
        }
        wal.prepare_segment().unwrap();
        while wal.segment_count() == 1 {
            append(&wal); // the last one starts segment 1, and syncs segment 0
        }
        let durable = wal.durable_lsn();
        while lock(&wal.writer).offset < small().segment_size / 2 {
            append(&wal);
        }
        wal.prepare_segment().unwrap();
        assert_eq!(numbers(&vfs), [0, 1, 2]);
        drop(wal);
        vfs.crash(match seed {
            0 => Crash::LoseUnsynced,
            seed => Crash::Random(seed),
        });
        let (wal, report, records) = recover_all(&vfs, 0);
        assert!(report.end_lsn >= durable, "seed {seed}");
        for (i, record) in (0..).zip(&records) {
            assert_eq!(record.payload, payload(i), "seed {seed}");
        }
        assert_eq!(numbers(&vfs).len(), wal.segment_count(), "seed {seed}");
        wal.commit(KIND_COMMIT, b"later").unwrap();
        drop(wal);
        assert_eq!(recover_all(&vfs, 0).2.len(), records.len() + 1);
    }
}

#[test]
fn a_log_without_segments_is_corruption() {
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    wal.commit(KIND_COMMIT, b"one").unwrap();
    let checkpoint = wal.next_lsn();
    wal.commit(KIND_COMMIT, b"two").unwrap();
    drop(wal);
    let path = segment_path(dir(), 0);
    let file = vfs.open(&path, OpenMode::Open).unwrap();
    // Its first sector reads as zeros, as if it had never started.
    file.write_all_at(&[0; SEGMENT_HEADER], 0).unwrap();
    for from in [0, checkpoint] {
        assert!(refusal(&vfs, from).contains("no segment"));
        assert!(vfs.exists(&path).unwrap());
    }
    vfs.remove_file(&path).unwrap();
    assert!(refusal(&vfs, checkpoint).contains("no segment"));
    assert_eq!(numbers(&vfs), [0; 0], "and no new log starts");
    // Except where nothing was ever written: creating it was interrupted.
    assert_eq!(recover_all(&vfs, 0).2, []);
}

#[test]
fn a_lost_segment_that_had_the_checkpoint_is_noticed() {
    // The setting was larger once, so the file of the older segment is long
    // enough for the checkpoint, though its records end before.
    let vfs = MemVfs::new();
    let options = WalOptions {
        segment_size: 64 * 1024,
    };
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), options, 0, ring()).unwrap();
    wal.commit(KIND_COMMIT, b"first").unwrap();
    drop(wal);
    let wal = Arc::new(recover_all(&vfs, 0).0);
    let hold = wal.hold(0); // for an archive, say: the older segment stays
    commit_until(&wal, 1);
    let checkpoint = wal.next_lsn();
    wal.commit(KIND_COMMIT, b"after the checkpoint").unwrap();
    wal.remove_segments_ending_before(checkpoint).unwrap();
    assert_eq!(numbers(&vfs), [0, 1]);
    drop((hold, wal));
    let file = vfs.open(&segment_path(dir(), 1), OpenMode::Open).unwrap();
    file.write_all_at(&[0; SEGMENT_HEADER], 0).unwrap();
    assert!(refusal(&vfs, checkpoint).contains("before the checkpoint"));
    assert_eq!(numbers(&vfs), [0, 1], "nothing was deleted");
}

#[test]
fn damage_before_the_checkpoint_does_not_end_the_log() {
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    for i in 0..5 {
        wal.commit(KIND_COMMIT, &payload(i)).unwrap();
    }
    let checkpoint = wal.next_lsn();
    for i in 5..8 {
        wal.commit(KIND_COMMIT, &payload(i)).unwrap();
    }
    let end = wal.next_lsn();
    drop(wal);
    let file = vfs.open(&segment_path(dir(), 0), OpenMode::Open).unwrap();
    file.write_all_at(&[0xEE; 8], SEGMENT_HEADER as u64 + 30)
        .unwrap();
    let (_, report, records) = recover_all(&vfs, checkpoint);
    assert_eq!(records.len(), 3);
    assert_eq!((report.end_lsn, report.trailing_garbage), (end, 0));
    // A checkpoint behind the end of the file is not one of this log.
    assert!(refusal(&vfs, 4096).contains("before the checkpoint"));
    assert!(refusal(&vfs, Lsn::MAX).contains("before the checkpoint"));
}

#[test]
fn a_segment_that_cannot_be_deleted_waits_for_the_next_checkpoint() {
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    let sent = commit_until(&wal, 3);
    let checkpoint = wal.next_lsn();
    vfs.set_faults(Faults {
        fail_removes: 1,
        ..Faults::default()
    });
    wal.remove_segments_ending_before(checkpoint).unwrap();
    let why = wal.undeleted().unwrap();
    assert!(why.contains("0000000000000000.wal"), "{why}");
    // It stays, and what follows it too: one stretch of the log.
    assert_eq!(numbers(&vfs), [0, 1, 2, 3]);
    assert_eq!(wal.segment_count(), 4);
    wal.commit(KIND_COMMIT, b"goes on").unwrap();
    drop(wal);
    let (wal, _, records) = recover_all(&vfs, 0);
    assert_eq!(records.len(), sent.len() + 1);
    wal.remove_segments_ending_before(checkpoint).unwrap();
    assert_eq!(wal.undeleted(), None);
    assert_eq!(numbers(&vfs), [3]);
}

#[test]
fn a_checkpoint_on_a_full_disk_makes_room_first() {
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    commit_until(&wal, 3);
    fill_disk(&vfs, 0);
    wal.remove_segments_before(wal.next_lsn()).unwrap();
    assert_eq!((wal.undeleted(), numbers(&vfs)), (None, vec![4]));

    // With nothing to delete, the log goes on in the segment that it has.
    wal.commit(KIND_COMMIT, b"one").unwrap();
    fill_disk(&vfs, 0);
    wal.remove_segments_before(wal.next_lsn()).unwrap();
    let why = wal.undeleted().unwrap();
    assert!(why.contains("disk full"), "{why}");
    assert_eq!(numbers(&vfs), [4]);
    let checkpoint = wal.next_lsn();
    wal.commit(KIND_COMMIT, b"two").unwrap();
    drop(wal);
    let (_, _, records) = recover_all(&vfs, checkpoint);
    assert_eq!(payloads(&records), [b"two"]);
}

#[test]
fn a_segment_that_could_not_start_leaves_nothing_behind() {
    // Room for a header, but not for a segment; and one made ahead whose
    // header cannot be written.
    for made_ahead in [false, true] {
        let vfs = MemVfs::new();
        let wal = create(&vfs);
        wal.commit(KIND_COMMIT, &[1; 2500]).unwrap();
        if made_ahead {
            wal.prepare_segment().unwrap();
            vfs.set_faults(Faults {
                fail_writes: 1,
                ..Faults::default()
            });
        } else {
            fill_disk(&vfs, 100);
        }
        wal.append(KIND_COMMIT, &[2; 2500]).unwrap_err();
        assert_eq!(numbers(&vfs), [0]);
        // A smaller one still fits into the old segment.
        wal.commit(KIND_COMMIT, b"small").unwrap();
        drop(wal);
        vfs.set_faults(Faults::default());
        let (wal, _, records) = recover_all(&vfs, 0);
        assert_eq!(payloads(&records), [&[1; 2500][..], b"small"]);
        wal.commit(KIND_COMMIT, &[2; 2500]).unwrap();
        assert_eq!(numbers(&vfs), [0, 1]);
    }
}

#[test]
fn a_segment_that_neither_starts_nor_goes_stops_the_log() {
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    wal.commit(KIND_COMMIT, &[1; 2500]).unwrap();
    wal.prepare_segment().unwrap();
    vfs.set_faults(Faults {
        fail_writes: 1,
        fail_removes: 1,
        ..Faults::default()
    });
    wal.append(KIND_COMMIT, &[2; 2500]).unwrap_err();
    assert!(wal.failure().is_some());
    wal.append(KIND_COMMIT, b"small").unwrap_err();
}

#[test]
fn a_record_that_does_not_fit_on_the_disk_leaves_no_trace() {
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    wal.commit(KIND_COMMIT, b"before").unwrap();
    fill_disk(&vfs, 9000); // a segment more, but not the record
    let err = wal.append(KIND_COMMIT, &[0xAB; 20_000]).unwrap_err();
    assert!(is_full(&err), "{err}");
    vfs.set_faults(Faults::default());
    let sent = commit_until(&wal, 4);
    drop(wal);
    let (_, report, records) = recover_all(&vfs, 0);
    assert_eq!(records.len(), sent.len() + 1);
    assert_eq!(report.trailing_garbage, 0);
}

#[test]
fn a_record_larger_than_a_segment_is_written_after_it_is_placed() {
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    let big = wal.place(KIND_COMMIT, &[7; 20_000]).unwrap();
    let end = big.end();
    assert_eq!(wal.appended_bytes(), 0);
    big.write().unwrap();
    wal.sync(end).unwrap();
    drop(wal);
    vfs.crash(Crash::LoseUnsynced);
    assert_eq!(recover_all(&vfs, 0).2[0].payload, [7; 20_000]);
}

#[test]
fn a_placed_record_that_is_never_written_stops_the_log() {
    for given_up in [false, true] {
        let vfs = MemVfs::new();
        let wal = create(&vfs);
        wal.commit(KIND_COMMIT, b"kept").unwrap();
        let first = wal.place(KIND_COMMIT, b"first").unwrap();
        let second = wal.place(KIND_COMMIT, b"second").unwrap();
        let end = second.end();
        second.write().unwrap();
        std::thread::scope(|s| {
            let syncing = s.spawn(|| wal.sync(end));
            let waiting = s.spawn(|| wal.wait_written(end));
            std::thread::sleep(std::time::Duration::from_millis(20));
            if given_up {
                drop(first);
            } else {
                vfs.set_faults(Faults {
                    fail_writes: 1,
                    ..Faults::default()
                });
                first.write().unwrap_err();
            }
            syncing.join().unwrap().unwrap_err();
            waiting.join().unwrap().unwrap_err();
        });
        wal.append(KIND_COMMIT, b"later").unwrap_err();
        drop(wal);
        let (_, _, records) = recover_all(&vfs, 0);
        assert_eq!(payloads(&records), [b"kept"]);
    }
}

#[test]
fn what_is_durable_stays_so_when_the_log_fails() {
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    let first = wal.append(KIND_COMMIT, b"first").unwrap();
    wal.sync(first.end).unwrap();
    let second = wal.append(KIND_COMMIT, b"second").unwrap();
    vfs.set_faults(Faults {
        fail_syncs: 1,
        ..Faults::default()
    });
    wal.sync(second.end).unwrap_err();
    // Its commit succeeded, though another one asks only now.
    wal.sync(first.end).unwrap();
    wal.sync(second.end).unwrap_err();
}

#[test]
fn a_sync_that_works_after_a_failed_one_proves_nothing() {
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    let record = wal.append(KIND_COMMIT, b"lost").unwrap();
    vfs.hold_syncs();
    std::thread::scope(|s| {
        let syncing = s.spawn(|| wal.sync(record.end));
        while vfs.held_syncs() == 0 {
            std::thread::yield_now();
        }
        // Meanwhile a sync of the same file fails somewhere else.
        let _ = wal.mark_failed("a sync", &io::Error::other("a bad disk"));
        vfs.release_syncs();
        syncing.join().unwrap().unwrap_err();
    });
    assert_eq!(wal.durable_lsn(), 0);
    let why = wal.failure().unwrap();
    assert!(why.contains("a bad disk"), "{why}");
}

#[test]
fn what_somebody_holds_is_never_deleted() {
    let vfs = MemVfs::new();
    let wal = Arc::new(create(&vfs));
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|s| {
        s.spawn(|| {
            for i in 0..3000 {
                wal.append(KIND_COMMIT, &payload(i)).unwrap();
                wal.remove_segments_ending_before(wal.next_lsn()).unwrap();
            }
            done.store(true, Ordering::Relaxed);
        });
        while !done.load(Ordering::Relaxed) {
            let hold = wal.hold(0);
            for (number, _) in wal.segments() {
                let path = segment_path(dir(), number);
                vfs.open(&path, OpenMode::Open).expect("it is held");
            }
            drop(hold);
        }
    });
}

#[test]
fn records_of_any_size_are_read_back() {
    let vfs = MemVfs::new();
    let options = WalOptions {
        segment_size: 4 * PIECE as u64,
    };
    let sizes = [
        1,
        PIECE - RECORD_HEADER - 30,
        300,
        PIECE - RECORD_HEADER,
        PIECE,
        PIECE + 1,
        2,
        5 * PIECE,
        3,
    ];
    let wal = Wal::create(Arc::new(vfs.clone()), dir(), options, 0, ring()).unwrap();
    for (i, size) in (0..).zip(sizes) {
        wal.append(KIND_COMMIT, &vec![i; size]).unwrap();
    }
    drop(wal);
    let (_, report, records) = recover_all(&vfs, 0);
    assert_eq!(report.records, 9);
    for (i, (record, size)) in (0..).zip(records.iter().zip(sizes)) {
        assert!(record.payload == vec![i; size], "record {i}");
    }
}

#[test]
fn a_segment_can_be_smaller_than_the_setting() {
    // The setting grew, or a restored log has only what was in it.
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    wal.commit(KIND_COMMIT, b"small").unwrap();
    drop(wal);
    let options = WalOptions {
        segment_size: 64 * 1024,
    };
    let open = || {
        Wal::recover(Arc::new(vfs.clone()), dir(), options, 0, ring(), |_| {
            Ok(Replay::Continue)
        })
        .unwrap()
    };
    let (wal, _) = open();
    for i in 0..100 {
        wal.commit(KIND_COMMIT, &payload(i)).unwrap();
    }
    assert_eq!(wal.segment_count(), 1);
    drop(wal);
    vfs.crash(Crash::LoseUnsynced);
    assert_eq!(open().1.records, 101);
}

#[test]
fn the_only_segment_left_is_durable() {
    // One made ahead starts with an unsynced header. A checkpoint must not
    // delete the others before that is on the disk.
    let vfs = MemVfs::new();
    let wal = create(&vfs);
    let mut lsns = Vec::new();
    fill_half(&wal, &mut lsns);
    wal.prepare_segment().unwrap();
    assert!(wal.has_spare_segment());
    let checkpoint = wal.next_lsn();
    wal.remove_segments_before(checkpoint).unwrap();
    assert_eq!(numbers(&vfs), [1]);
    drop(wal);
    vfs.crash(Crash::LoseUnsynced);
    let (wal, _, records) = recover_all(&vfs, checkpoint);
    assert_eq!(records, []);
    assert_eq!((numbers(&vfs), wal.next_lsn()), (vec![1], checkpoint));
}
