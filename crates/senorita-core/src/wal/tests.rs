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
