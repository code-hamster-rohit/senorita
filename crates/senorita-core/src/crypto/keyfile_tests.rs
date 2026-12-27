use super::*;
use crate::vfs::{Crash, Faults, MemVfs};

const CHEAP: Cost = Cost {
    memory: 64,
    passes: 1,
    lanes: 1,
};

fn passphrase(text: &str) -> KeySource {
    KeySource::Passphrase {
        text: Zeroizing::new(text.as_bytes().to_vec()),
        cost: CHEAP,
    }
}

fn sources() -> [KeySource; 3] {
    [
        KeySource::Account,
        passphrase("correct horse"),
        KeySource::Key(Secret::new([5; 32])),
    ]
}

fn dir() -> &'static Path {
    Path::new("cluster")
}

fn stored(source: &KeySource) -> (MemVfs, Keys) {
    let vfs = MemVfs::new();
    vfs.create_dir_all(dir()).unwrap();
    let mut keys = Keys::create(Cipher::best(), 4096, source).unwrap();
    keys.save(&vfs, dir()).unwrap();
    (vfs, keys)
}

fn load(vfs: &MemVfs, source: &KeySource) -> Result<Keys> {
    Keys::load(vfs, dir(), &Unlock::Source(source))
}

fn recover(vfs: &MemVfs, text: &str) -> Result<Keys> {
    Keys::load(vfs, dir(), &Unlock::Recovery(text))
}

fn sealer(keys: &Keys, number: u32) -> Option<Arc<Sealer>> {
    let found = keys.sealers().find(|(n, _)| *n == number);
    found.map(|(_, sealer)| Arc::clone(sealer))
}

/// Whether both seal alike: the only thing that matters about a key.
fn same_key(a: &Sealer, b: &Sealer) -> bool {
    let seal = |s: &Sealer| s.seal(&[1; NONCE_LEN], b"", &mut [0; 8]);
    seal(a) == seal(b)
}

fn refusal(result: Result<Keys>) -> String {
    match result {
        Err(Error::Key(message)) => message,
        Err(e) => panic!("another error: {e}"),
        Ok(_) => panic!("it opened"),
    }
}

#[test]
fn each_source_opens_its_own_cluster_only() {
    for (i, source) in sources().iter().enumerate() {
        let (vfs, keys) = stored(source);
        let again = load(&vfs, source).unwrap();
        assert!(same_key(keys.active().1, again.active().1));
        assert_eq!((again.page_size(), again.active().0), (4096, 1));
        assert_eq!(again.cluster_id(), keys.cluster_id());
        for (j, other) in sources().iter().enumerate() {
            assert_eq!(load(&vfs, other).is_ok(), i == j, "{i} {j}");
        }
    }
    let (vfs, _) = stored(&passphrase("correct horse"));
    let wrong = refusal(load(&vfs, &passphrase("correct horsf")));
    assert!(wrong.contains("passphrase does not open"));
    let other = refusal(load(&vfs, &KeySource::Account));
    assert!(other.contains("\"keyring\"") && other.contains("set up with: passphrase"));
    let (vfs, _) = stored(&KeySource::Key(Secret::new([5; 32])));
    assert!(refusal(load(&vfs, &KeySource::Key(Secret::new([6; 32])))).contains("key does not"));
    // One cluster's slot does not open another, even for the same account.
    let (one, two) = (stored(&KeySource::Account).0, stored(&KeySource::Account).0);
    let parse = |vfs| File::parse(read_file(vfs, &dir().join(KEY_FILE)).unwrap()).unwrap();
    let mut file = parse(&one);
    file.slots = parse(&two).slots;
    refusal(file.unlock(&Unlock::Source(&KeySource::Account)));
}

#[test]
fn the_recovery_key() {
    let (vfs, mut keys) = stored(&KeySource::Account);
    assert!(!keys.has_recovery_key());
    assert!(refusal(recover(&vfs, "0000")).contains("no recovery key"));
    let text = keys.create_recovery_key().unwrap();
    keys.save(&vfs, dir()).unwrap();
    let recovered = recover(&vfs, &text).unwrap();
    assert!(recovered.has_recovery_key());
    assert!(same_key(recovered.active().1, keys.active().1));
    assert!(refusal(recover(&vfs, "7ZQ4")).contains("mistyped"));
    let newer = keys.create_recovery_key().unwrap();
    keys.save(&vfs, dir()).unwrap();
    assert!(refusal(recover(&vfs, &text)).contains("replaced"));
    assert!(recover(&vfs, &newer).is_ok());
    assert!(load(&vfs, &KeySource::Account).is_ok());
}

#[test]
fn keys_can_be_replaced() {
    let (vfs, mut keys) = stored(&passphrase("old"));
    let recovery = keys.create_recovery_key().unwrap();
    keys.set_source(&passphrase("new")).unwrap();
    keys.save(&vfs, dir()).unwrap();
    assert!(load(&vfs, &passphrase("old")).is_err());
    assert!(recover(&vfs, &recovery).is_ok());
    let mut keys = load(&vfs, &passphrase("new")).unwrap();
    assert_eq!(keys.provider(), "passphrase");

    // A new data key: the old one still reads, until it is dropped.
    let first = Arc::clone(keys.active().1);
    keys.rotate_data().unwrap();
    keys.allow_plaintext();
    keys.save(&vfs, dir()).unwrap();
    let mut keys = load(&vfs, &passphrase("new")).unwrap();
    assert_eq!(keys.active().0, 2);
    assert!(keys.is_rotating() && keys.has_plaintext());
    assert!(same_key(&sealer(&keys, 1).unwrap(), &first));
    assert!(!same_key(keys.active().1, &first));
    keys.drop_retired();
    assert!(!keys.is_rotating() && !keys.has_plaintext());
    assert!(sealer(&keys, 1).is_none() && sealer(&keys, 2).is_some());

    // A new master key: the data keys stay, the recovery key does not.
    let second = Arc::clone(keys.active().1);
    keys.rotate_master(&KeySource::Account).unwrap();
    keys.save(&vfs, dir()).unwrap();
    let keys = load(&vfs, &KeySource::Account).unwrap();
    assert!(same_key(keys.active().1, &second) && !keys.has_recovery_key());
    assert!(load(&vfs, &passphrase("new")).is_err());
    assert!(recover(&vfs, &recovery).is_err());
}

#[test]
fn every_changed_byte_is_noticed() {
    let source = KeySource::Key(Secret::new([5; 32]));
    let (_, mut keys) = stored(&source);
    keys.create_recovery_key().unwrap();
    let bytes = keys.to_bytes();
    let open = |bytes: Vec<u8>| File::parse(bytes)?.unlock(&Unlock::Source(&source));
    assert!(open(bytes.clone()).is_ok());
    for at in 0..bytes.len() {
        let mut changed = bytes.clone();
        changed[at] ^= 0x41;
        assert!(open(changed.clone()).is_err(), "byte {at}");
        // With a checksum that fits, as someone changing it on purpose would.
        if at >= 16 {
            let crc = crc32c(&changed[16..]);
            changed[12..16].copy_from_slice(&crc.to_le_bytes());
            assert!(open(changed).is_err(), "byte {at}, with the right checksum");
        }
    }
    for length in 0..bytes.len() {
        assert!(open(bytes[..length].to_vec()).is_err(), "{length} bytes");
    }
}

#[test]
fn the_file_holds_no_key() {
    let key = [0x5A; 32];
    let (_, keys) = stored(&KeySource::Key(Secret::new(key)));
    let bytes = keys.to_bytes();
    for secret in [&key, keys.master.expose(), keys.data[0].key.expose()] {
        assert!(!bytes.windows(8).any(|w| w == &secret[..8]));
    }
    assert!(!format!("{keys:?} {:?}", keys.master).contains("90"));
}

#[test]
fn one_good_copy_is_enough_and_repairs_the_other() {
    let source = passphrase("p");
    for (lost, other) in [(KEY_FILE, KEY_BACKUP), (KEY_BACKUP, KEY_FILE)] {
        for damage in [None, Some(b"garbage".as_slice())] {
            let (vfs, _) = stored(&source);
            match damage {
                None => vfs.remove_file(&dir().join(lost)).unwrap(),
                Some(bytes) => write_file_atomic(&vfs, &dir().join(lost), bytes).unwrap(),
            }
            load(&vfs, &source).unwrap();
            vfs.remove_file(&dir().join(other)).unwrap();
            load(&vfs, &source).unwrap(); // from the repaired copy alone
        }
    }
    let (vfs, _) = stored(&source);
    vfs.remove_file(&dir().join(KEY_FILE)).unwrap();
    vfs.remove_file(&dir().join(KEY_BACKUP)).unwrap();
    assert!(!Keys::exist(&vfs, dir()).unwrap());
    assert!(refusal(load(&vfs, &source)).contains("missing"));
}

#[test]
fn a_copy_that_cannot_be_read_leaves_the_other() {
    let source = passphrase("p");
    let (vfs, _) = stored(&source);
    let fail_reads = |count| {
        vfs.set_faults(Faults {
            fail_reads: count,
            ..Faults::default()
        });
    };
    fail_reads(1); // KEYS, as on a bad sector
    load(&vfs, &source).unwrap();
    assert_eq!(vfs.faults().fail_reads, 0);
    fail_reads(2);
    assert!(matches!(load(&vfs, &source), Err(Error::Io(_))));
    load(&vfs, &source).unwrap();
}

#[test]
fn the_newer_of_two_copies_wins() {
    let source = passphrase("p");
    for outdated in [KEY_FILE, KEY_BACKUP] {
        let (vfs, mut keys) = stored(&source);
        let old = read_file(&vfs, &dir().join(outdated)).unwrap();
        keys.create_recovery_key().unwrap();
        keys.save(&vfs, dir()).unwrap();
        write_file_atomic(&vfs, &dir().join(outdated), &old).unwrap();
        for _ in 0..2 {
            assert!(load(&vfs, &source).unwrap().has_recovery_key());
        }
        let copies = [KEY_FILE, KEY_BACKUP].map(|name| read_file(&vfs, &dir().join(name)).unwrap());
        assert!(copies[0] == copies[1] && copies[0] != old);
    }
}

#[test]
fn a_crash_while_saving_leaves_keys_that_open() {
    let mut completed = false;
    for stop in 0..30 {
        for seed in 0..10 {
            let (vfs, mut keys) = stored(&passphrase("old"));
            keys.set_source(&passphrase("new")).unwrap();
            vfs.set_faults(Faults {
                stop_after: Some(stop),
                ..Faults::default()
            });
            let saved = keys.save(&vfs, dir()).is_ok();
            completed |= saved;
            vfs.set_faults(Faults::default());
            vfs.crash(Crash::Random(seed));
            let old = load(&vfs, &passphrase("old")).is_ok();
            let new = load(&vfs, &passphrase("new")).is_ok();
            let when = format!("stop {stop} seed {seed}");
            assert!(old != new, "{when}: exactly one of them opens");
            assert!(new || !saved, "{when}: what was saved must open");
        }
    }
    assert!(completed, "the test never got to the end of a save");
}
