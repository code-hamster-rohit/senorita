//! The key file: the keys of an encrypted cluster, themselves encrypted.
//!
//! It is stored twice (`KEYS` and `KEYS.bak`), because losing it means losing
//! the data. All integers are little-endian.
//!
//! ```text
//! magic "SNRTKEYS" | u32 version | u32 CRC32C of all that follows
//! | u64 generation | 16 bytes cluster id | u32 page size | u8 cipher
//! | u8 flags | u16 slots | u16 data keys
//! slot:      u8 kind | u16 length | parameters | wrapped master key
//! data key:  u32 number | u8 state | wrapped data key
//! wrapped:   24 bytes nonce | 32 bytes key, encrypted | 16 bytes tag
//! at the end: HMAC-SHA256 of everything before it, keyed from the master key
//! ```
//!
//! A slot is one way to open the cluster: the provider's, and the recovery
//! key's. Only this structure can be read without a key. The HMAC covers it,
//! so a change to any of it is noticed as soon as a key opens the file.

use std::cmp::Reverse;
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;

use hmac::{Hmac, KeyInit, Mac};
use sha2::Sha256;
use zeroize::{Zeroize, Zeroizing};

use super::kdf::{Cost, SALT_LEN, derive, from_passphrase};
use super::memory::{protect, unprotect};
use super::recovery::{self, RECOVERY_LEN};
use super::{Cipher, KEY_LEN, NONCE_LEN, Sealer, Secret, TAG_LEN, random};
use crate::checksum::crc32c;
use crate::error::{Error, Result};
use crate::vfs::{Vfs, read_file, write_file_atomic};

pub const KEY_FILE: &str = "KEYS";
pub const KEY_BACKUP: &str = "KEYS.bak";

const MAGIC: &[u8; 8] = b"SNRTKEYS";
const VERSION: u32 = 1;
const MAC_LEN: usize = 32;
/// Flag: pages and log records without encryption may still exist, because
/// the cluster is being encrypted.
const HAS_PLAINTEXT: u8 = 1;

/// Where the key that opens a cluster comes from.
pub enum KeySource {
    /// The Windows account running the process, on this machine (DPAPI).
    Account,
    Passphrase {
        text: Zeroizing<Vec<u8>>,
        /// For a new slot; an existing one says what it was made with.
        cost: Cost,
    },
    /// Random bytes kept elsewhere, such as in an environment variable.
    Key(Secret<KEY_LEN>),
}

/// What a cluster is opened with.
pub enum Unlock<'a> {
    Source(&'a KeySource),
    /// The text that [`Keys::create_recovery_key`] returned.
    Recovery(&'a str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Kind {
    Account = 1,
    Passphrase = 2,
    Key = 3,
    Recovery = 4,
}

impl Kind {
    fn from_u8(value: u8) -> Option<Self> {
        [Self::Account, Self::Passphrase, Self::Key, Self::Recovery]
            .into_iter()
            .find(|kind| *kind as u8 == value)
    }

    /// The name of the key provider, as the Python API has it.
    fn name(self) -> &'static str {
        match self {
            Self::Account => "keyring",
            Self::Passphrase => "passphrase",
            Self::Key => "env",
            Self::Recovery => "recovery key",
        }
    }
}

impl KeySource {
    fn kind(&self) -> Kind {
        match self {
            Self::Account => Kind::Account,
            Self::Passphrase { .. } => Kind::Passphrase,
            Self::Key(_) => Kind::Key,
        }
    }
}

fn damaged(what: &str) -> Error {
    Error::Corruption(format!("the key file is damaged: {what}"))
}

/// A key encrypted with another one.
#[derive(Clone)]
struct Wrapped {
    nonce: [u8; NONCE_LEN],
    key: [u8; KEY_LEN],
    tag: [u8; TAG_LEN],
}

impl Wrapped {
    /// `context` says what the key is for, so one cannot pass for another.
    fn new(with: &Secret<KEY_LEN>, context: &[u8], key: &Secret<KEY_LEN>) -> Result<Self> {
        let nonce = random()?;
        let mut key = *key.expose(); // encrypted in place, right below
        let tag = Sealer::new(Cipher::XChaCha20Poly1305, with).seal(&nonce, context, &mut key);
        Ok(Self { nonce, key, tag })
    }

    fn open(&self, with: &Secret<KEY_LEN>, context: &[u8]) -> Option<Secret<KEY_LEN>> {
        let mut key = self.key;
        let opened = Sealer::new(Cipher::XChaCha20Poly1305, with)
            .open(&self.nonce, context, &mut key, &self.tag)
            .then(|| Secret::new(key));
        key.zeroize();
        opened
    }
}

/// One way to open the cluster.
#[derive(Clone)]
struct Slot {
    kind: Kind,
    /// What is needed besides the secret: a salt and a cost, or DPAPI's output.
    params: Vec<u8>,
    master: Wrapped,
}

fn slot_context(cluster_id: &[u8; 16], kind: Kind, params: &[u8]) -> Vec<u8> {
    let what = b"senorita master key".as_slice();
    [what, cluster_id, &[kind as u8], params].concat()
}

fn data_context(cluster_id: &[u8; 16], number: u32) -> Vec<u8> {
    let what = b"senorita data key".as_slice();
    [what, cluster_id, &number.to_le_bytes()].concat()
}

/// DPAPI opens a blob only for who names its purpose. This is no secret: it
/// keeps another program's or cluster's blob from being accepted here.
fn account_purpose(cluster_id: &[u8; 16]) -> Vec<u8> {
    [b"senorita cluster key".as_slice(), cluster_id].concat()
}

const ENV_PURPOSE: &[u8] = b"senorita env key";
const RECOVERY_PURPOSE: &[u8] = b"senorita recovery key";

impl Slot {
    fn new(source: &KeySource, cluster_id: &[u8; 16], master: &Secret<KEY_LEN>) -> Result<Self> {
        let salt: [u8; SALT_LEN] = random()?;
        let (params, key) = match source {
            KeySource::Account => {
                let key = Secret::random()?;
                let params = protect(key.expose(), &account_purpose(cluster_id))?;
                (params, key)
            }
            KeySource::Passphrase { text, cost } => {
                let mut params = salt.to_vec();
                for n in [cost.memory, cost.passes, cost.lanes] {
                    params.extend_from_slice(&n.to_le_bytes());
                }
                (params, from_passphrase(text, &salt, *cost)?)
            }
            KeySource::Key(key) => (salt.to_vec(), derive(key.expose(), &salt, ENV_PURPOSE)),
        };
        Self::wrap(source.kind(), params, &key, cluster_id, master)
    }

    fn for_recovery(
        secret: &Secret<RECOVERY_LEN>,
        cluster_id: &[u8; 16],
        master: &Secret<KEY_LEN>,
    ) -> Result<Self> {
        let salt: [u8; SALT_LEN] = random()?;
        let key = derive(secret.expose(), &salt, RECOVERY_PURPOSE);
        Self::wrap(Kind::Recovery, salt.to_vec(), &key, cluster_id, master)
    }

    fn wrap(
        kind: Kind,
        params: Vec<u8>,
        key: &Secret<KEY_LEN>,
        cluster_id: &[u8; 16],
        master: &Secret<KEY_LEN>,
    ) -> Result<Self> {
        let master = Wrapped::new(key, &slot_context(cluster_id, kind, &params), master)?;
        Ok(Self {
            kind,
            params,
            master,
        })
    }

    fn salt(&self) -> Result<&[u8; SALT_LEN]> {
        self.params
            .first_chunk()
            .ok_or_else(|| damaged("a slot without its salt"))
    }

    fn cost(&self) -> Result<Cost> {
        let words: Vec<u32> = self
            .params
            .get(SALT_LEN..)
            .unwrap_or_default()
            .as_chunks()
            .0
            .iter()
            .map(|word| u32::from_le_bytes(*word))
            .collect();
        match words[..] {
            [memory, passes, lanes] => Some(Cost {
                memory,
                passes,
                lanes,
            }),
            _ => None,
        }
        .filter(|cost| cost.is_sane())
        .ok_or_else(|| damaged("impossible passphrase settings"))
    }

    /// The master key, with the secret that this slot was made for.
    fn open(&self, with: &Unlock<'_>, cluster_id: &[u8; 16]) -> Result<Secret<KEY_LEN>> {
        const NOT_THIS_ACCOUNT: &str = "this Windows account cannot open the cluster's key. Only \
             the account that set it up can, on the same machine. After a move, or if an \
             administrator reset the account's password, open the cluster with the recovery key";
        let (key, wrong) = match with {
            Unlock::Source(KeySource::Account) => {
                let key = unprotect(&self.params, &account_purpose(cluster_id))
                    .ok()
                    .and_then(|bytes| bytes.as_slice().try_into().ok().map(Secret::new))
                    .ok_or_else(|| Error::Key(NOT_THIS_ACCOUNT.into()))?;
                (key, NOT_THIS_ACCOUNT)
            }
            Unlock::Source(KeySource::Passphrase { text, .. }) => (
                from_passphrase(text, self.salt()?, self.cost()?)?,
                "the passphrase does not open this cluster",
            ),
            Unlock::Source(KeySource::Key(key)) => (
                derive(key.expose(), self.salt()?, ENV_PURPOSE),
                "the key does not open this cluster",
            ),
            Unlock::Recovery(text) => (
                derive(
                    recovery::parse(text)?.expose(),
                    self.salt()?,
                    RECOVERY_PURPOSE,
                ),
                "the recovery key does not open this cluster: it belongs to another one, or a \
                 newer one replaced it",
            ),
        };
        self.master
            .open(&key, &slot_context(cluster_id, self.kind, &self.params))
            .ok_or_else(|| Error::Key(wrong.into()))
    }
}

struct DataKey {
    number: u32,
    /// Replaced by a newer key: it only reads what it still protects.
    retiring: bool,
    key: Secret<KEY_LEN>,
    wrapped: Wrapped,
    sealer: Arc<Sealer>,
}

impl DataKey {
    fn new(
        number: u32,
        cipher: Cipher,
        cluster_id: &[u8; 16],
        master: &Secret<KEY_LEN>,
    ) -> Result<Self> {
        let key = Secret::random()?;
        let wrapped = Wrapped::new(master, &data_context(cluster_id, number), &key)?;
        Ok(Self {
            number,
            retiring: false,
            sealer: Arc::new(Sealer::new(cipher, &key)),
            key,
            wrapped,
        })
    }
}

/// The keys of an open cluster.
pub struct Keys {
    generation: u64,
    cluster_id: [u8; 16],
    page_size: u32,
    cipher: Cipher,
    has_plaintext: bool,
    slots: Vec<Slot>,
    data: Vec<DataKey>,
    master: Secret<KEY_LEN>,
}

impl std::fmt::Debug for Keys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Keys")
            .field("cipher", &self.cipher)
            .field("provider", &self.provider())
            .finish_non_exhaustive()
    }
}

impl Keys {
    /// The keys of a new cluster. Nothing is stored until [`Keys::save`].
    pub fn create(cipher: Cipher, page_size: usize, source: &KeySource) -> Result<Self> {
        let cluster_id = random()?;
        let master = Secret::random()?;
        Ok(Self {
            generation: 0,
            cluster_id,
            page_size: u32::try_from(page_size).expect("page sizes are small"),
            cipher,
            has_plaintext: false,
            slots: vec![Slot::new(source, &cluster_id, &master)?],
            data: vec![DataKey::new(1, cipher, &cluster_id, &master)?],
            master,
        })
    }

    /// A copy, to change and store before it takes the place of this one.
    #[must_use]
    pub fn duplicate(&self) -> Self {
        Self {
            generation: self.generation,
            cluster_id: self.cluster_id,
            page_size: self.page_size,
            cipher: self.cipher,
            has_plaintext: self.has_plaintext,
            slots: self.slots.clone(),
            data: self
                .data
                .iter()
                .map(|key| DataKey {
                    number: key.number,
                    retiring: key.retiring,
                    key: Secret::new(*key.key.expose()),
                    wrapped: key.wrapped.clone(),
                    sealer: Arc::clone(&key.sealer),
                })
                .collect(),
            master: Secret::new(*self.master.expose()),
        }
    }

    /// Whether the cluster in `dir` has a key file: whether it is encrypted.
    pub fn exist(vfs: &dyn Vfs, dir: &Path) -> Result<bool> {
        Ok(vfs.exists(&dir.join(KEY_FILE))? || vfs.exists(&dir.join(KEY_BACKUP))?)
    }

    /// Read and open the key file in `dir`.
    pub fn load(vfs: &dyn Vfs, dir: &Path, with: &Unlock<'_>) -> Result<Self> {
        let mut copies = Vec::new();
        let mut problem = None;
        for name in [KEY_FILE, KEY_BACKUP] {
            let bytes = read_file(vfs, &dir.join(name)).map_err(Error::from);
            match bytes.and_then(File::parse) {
                Ok(file) => copies.push(file),
                Err(Error::Io(e)) if e.kind() == ErrorKind::NotFound => {}
                // Damaged, or it cannot be read, as on a bad sector: that is
                // what the other copy is for. Both are complete, because no
                // key is used before both copies of the file have it.
                Err(e) => problem = Some(e),
            }
        }
        // A crash while the keys were being saved leaves two generations.
        copies.sort_by_key(|file| Reverse(file.generation));
        let same = copies.len() == 2 && copies[0].generation == copies[1].generation;
        let Some(file) = copies.into_iter().next() else {
            return Err(problem.unwrap_or_else(|| Error::Key("the key file is missing".into())));
        };
        let keys = file.unlock(with)?;
        if !same {
            keys.write(vfs, dir)?; // repairs the other copy
        }
        Ok(keys)
    }

    /// Store both copies. Once this returns, the keys open after any crash.
    pub fn save(&mut self, vfs: &dyn Vfs, dir: &Path) -> Result<()> {
        self.generation += 1;
        self.write(vfs, dir)
    }

    fn write(&self, vfs: &dyn Vfs, dir: &Path) -> Result<()> {
        let bytes = self.to_bytes();
        for name in [KEY_FILE, KEY_BACKUP] {
            write_file_atomic(vfs, &dir.join(name), &bytes)?;
        }
        Ok(())
    }

    #[must_use]
    pub fn cluster_id(&self) -> &[u8; 16] {
        &self.cluster_id
    }

    #[must_use]
    pub fn page_size(&self) -> usize {
        self.page_size as usize
    }

    #[must_use]
    pub fn cipher(&self) -> Cipher {
        self.cipher
    }

    /// The name of the provider that opens the cluster.
    #[must_use]
    pub fn provider(&self) -> &'static str {
        self.slots
            .iter()
            .find(|slot| slot.kind != Kind::Recovery)
            .map_or("none", |slot| slot.kind.name())
    }

    #[must_use]
    pub fn has_recovery_key(&self) -> bool {
        self.slots.iter().any(|slot| slot.kind == Kind::Recovery)
    }

    /// Whether data without encryption may still exist.
    #[must_use]
    pub fn has_plaintext(&self) -> bool {
        self.has_plaintext
    }

    /// The number of the key for everything written from now on, and the key.
    #[must_use]
    pub fn active(&self) -> (u32, &Arc<Sealer>) {
        let key = self
            .data
            .iter()
            .find(|key| !key.retiring)
            .expect("there is always an active key");
        (key.number, &key.sealer)
    }

    /// Every data key, with its number.
    pub fn sealers(&self) -> impl Iterator<Item = (u32, &Arc<Sealer>)> {
        self.data.iter().map(|key| (key.number, &key.sealer))
    }

    /// Whether older keys, or none, still protect some of the data.
    #[must_use]
    pub fn is_rotating(&self) -> bool {
        self.has_plaintext || self.data.len() > 1
    }

    // --- changes: each needs a `save()` ---------------------------------------------

    /// Open the cluster with `source` from now on, instead of what did before.
    /// The recovery key keeps working.
    pub fn set_source(&mut self, source: &KeySource) -> Result<()> {
        let slot = Slot::new(source, &self.cluster_id, &self.master)?;
        self.slots.retain(|slot| slot.kind == Kind::Recovery);
        self.slots.insert(0, slot);
        Ok(())
    }

    /// A new recovery key, as text to write down. It replaces the old one.
    pub fn create_recovery_key(&mut self) -> Result<Zeroizing<String>> {
        let secret = Secret::random()?;
        let slot = Slot::for_recovery(&secret, &self.cluster_id, &self.master)?;
        self.slots.retain(|slot| slot.kind != Kind::Recovery);
        self.slots.push(slot);
        Ok(recovery::format(&secret))
    }

    /// A new master key. `source` opens it, and the recovery key no longer does.
    pub fn rotate_master(&mut self, source: &KeySource) -> Result<()> {
        let master = Secret::random()?;
        let slot = Slot::new(source, &self.cluster_id, &master)?;
        let wrapped = self
            .data
            .iter()
            .map(|key| {
                let context = data_context(&self.cluster_id, key.number);
                Wrapped::new(&master, &context, &key.key)
            })
            .collect::<Result<Vec<_>>>()?;
        // Nothing can fail from here on, so the keys never change halfway.
        for (key, wrapped) in self.data.iter_mut().zip(wrapped) {
            key.wrapped = wrapped;
        }
        self.slots = vec![slot];
        self.master = master;
        Ok(())
    }

    /// A new data key for everything written from now on. The others stay for
    /// what they still protect, until [`Keys::drop_retired`].
    pub fn rotate_data(&mut self) -> Result<()> {
        let newest = self.data.iter().map(|key| key.number).max().unwrap_or(0);
        let number = newest
            .checked_add(1)
            .ok_or_else(|| Error::InvalidArgument("no more key numbers".into()))?;
        let key = DataKey::new(number, self.cipher, &self.cluster_id, &self.master)?;
        for old in &mut self.data {
            old.retiring = true;
        }
        self.data.push(key);
        Ok(())
    }

    /// Take over the data keys of `other` that are missing here, for what they
    /// still protect. Both belong to the same cluster.
    pub fn adopt(&mut self, other: &Self) -> Result<()> {
        for key in &other.data {
            if self.data.iter().any(|known| known.number == key.number) {
                continue;
            }
            let context = data_context(&self.cluster_id, key.number);
            self.data.push(DataKey {
                number: key.number,
                retiring: true,
                key: Secret::new(*key.key.expose()),
                wrapped: Wrapped::new(&self.master, &context, &key.key)?,
                sealer: Arc::clone(&key.sealer),
            });
        }
        self.has_plaintext |= other.has_plaintext;
        Ok(())
    }

    /// Accept data without encryption for now: the cluster is being encrypted.
    pub fn allow_plaintext(&mut self) {
        self.has_plaintext = true;
    }

    /// Nothing is protected by an older key any more: forget them.
    pub fn drop_retired(&mut self) {
        self.data.retain(|key| !key.retiring);
        self.has_plaintext = false;
    }

    fn to_bytes(&self) -> Vec<u8> {
        fn wrapped(out: &mut Vec<u8>, w: &Wrapped) {
            out.extend_from_slice(&w.nonce);
            out.extend_from_slice(&w.key);
            out.extend_from_slice(&w.tag);
        }
        let short = |n: usize| u16::try_from(n).expect("few and short").to_le_bytes();
        let mut out = Vec::with_capacity(512);
        out.extend_from_slice(MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&[0; 4]); // the checksum, below
        out.extend_from_slice(&self.generation.to_le_bytes());
        out.extend_from_slice(&self.cluster_id);
        out.extend_from_slice(&self.page_size.to_le_bytes());
        out.push(self.cipher as u8);
        out.push(if self.has_plaintext { HAS_PLAINTEXT } else { 0 });
        out.extend_from_slice(&short(self.slots.len()));
        out.extend_from_slice(&short(self.data.len()));
        for slot in &self.slots {
            out.push(slot.kind as u8);
            out.extend_from_slice(&short(slot.params.len()));
            out.extend_from_slice(&slot.params);
            wrapped(&mut out, &slot.master);
        }
        for key in &self.data {
            out.extend_from_slice(&key.number.to_le_bytes());
            out.push(u8::from(key.retiring));
            wrapped(&mut out, &key.wrapped);
        }
        // The HMAC is made with the checksum field still zero, because the
        // checksum covers the HMAC.
        let mac = mac_over(&self.master, &self.cluster_id, &out).finalize();
        out.extend_from_slice(&mac.into_bytes());
        let crc = crc32c(&out[16..]);
        out[12..16].copy_from_slice(&crc.to_le_bytes());
        out
    }
}

fn mac_over(master: &Secret<KEY_LEN>, cluster_id: &[u8; 16], signed: &[u8]) -> Hmac<Sha256> {
    let key = derive(master.expose(), cluster_id, b"senorita key file");
    let mut mac = Hmac::<Sha256>::new_from_slice(key.expose()).expect("any length will do");
    mac.update(signed);
    mac
}

/// The key file as it was read, still locked.
struct File {
    generation: u64,
    cluster_id: [u8; 16],
    page_size: u32,
    cipher: Cipher,
    has_plaintext: bool,
    slots: Vec<Slot>,
    data: Vec<(u32, bool, Wrapped)>,
    /// What the HMAC covers, and the HMAC.
    signed: Vec<u8>,
    mac: [u8; MAC_LEN],
}

/// Reads a byte slice from front to back.
struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    fn bytes(&mut self, n: usize) -> Option<&'a [u8]> {
        let (head, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(head)
    }

    fn array<const N: usize>(&mut self) -> Option<[u8; N]> {
        self.bytes(N)?.try_into().ok()
    }

    fn byte(&mut self) -> Option<u8> {
        self.array().map(|[b]| b)
    }

    fn wrapped(&mut self) -> Option<Wrapped> {
        Some(Wrapped {
            nonce: self.array()?,
            key: self.array()?,
            tag: self.array()?,
        })
    }
}

impl File {
    fn parse(mut bytes: Vec<u8>) -> Result<Self> {
        let mut head = Cursor(&bytes);
        if head.bytes(8) != Some(MAGIC.as_slice()) {
            return Err(damaged("it does not start like one"));
        }
        let version = head.array().map_or(0, u32::from_le_bytes);
        if version > VERSION {
            return Err(Error::Format(format!(
                "key file written by a newer Senorita (version {version}; this build reads up \
                 to {VERSION})"
            )));
        }
        let crc = head.array().map(u32::from_le_bytes);
        if version == 0 || crc != Some(crc32c(head.0)) {
            return Err(damaged("checksum mismatch"));
        }
        let mut file = Self::read(&mut head).ok_or_else(|| damaged("it makes no sense"))?;
        bytes.truncate(bytes.len() - MAC_LEN);
        bytes[12..16].fill(0); // as it was when the HMAC was made
        file.signed = bytes;
        Ok(file)
    }

    fn read(at: &mut Cursor<'_>) -> Option<Self> {
        let generation = u64::from_le_bytes(at.array()?);
        let cluster_id = at.array()?;
        let page_size = u32::from_le_bytes(at.array()?);
        let cipher = Cipher::from_u8(at.byte()?)?;
        let has_plaintext = match at.byte()? {
            0 => false,
            HAS_PLAINTEXT => true,
            _ => return None,
        };
        let slot_count = u16::from_le_bytes(at.array()?);
        let key_count = u16::from_le_bytes(at.array()?);
        let mut slots = Vec::new();
        for _ in 0..slot_count {
            let kind = Kind::from_u8(at.byte()?)?;
            let length = u16::from_le_bytes(at.array()?);
            slots.push(Slot {
                kind,
                params: at.bytes(length.into())?.to_vec(),
                master: at.wrapped()?,
            });
        }
        let mut data = Vec::new();
        for _ in 0..key_count {
            let number = u32::from_le_bytes(at.array()?);
            let retiring = match at.byte()? {
                0 => false,
                1 => true,
                _ => return None,
            };
            data.push((number, retiring, at.wrapped()?));
        }
        let mac = at.array()?;
        let one_active = data.iter().filter(|(_, retiring, _)| !retiring).count() == 1;
        (at.0.is_empty() && one_active).then_some(Self {
            generation,
            cluster_id,
            page_size,
            cipher,
            has_plaintext,
            slots,
            data,
            signed: Vec::new(),
            mac,
        })
    }

    fn unlock(self, with: &Unlock<'_>) -> Result<Keys> {
        let kind = match with {
            Unlock::Source(source) => source.kind(),
            Unlock::Recovery(_) => Kind::Recovery,
        };
        let Some(slot) = self.slots.iter().find(|slot| slot.kind == kind) else {
            let names: Vec<_> = self.slots.iter().map(|slot| slot.kind.name()).collect();
            return Err(Error::Key(match kind {
                Kind::Recovery => "this cluster has no recovery key".into(),
                _ => format!(
                    "the key provider {:?} does not open this cluster; it was set up with: {}",
                    kind.name(),
                    names.join(", ")
                ),
            }));
        };
        let master = slot.open(with, &self.cluster_id)?;
        mac_over(&master, &self.cluster_id, &self.signed)
            .verify_slice(&self.mac)
            .map_err(|_| damaged("it was changed"))?;
        let mut data = Vec::new();
        for (number, retiring, wrapped) in self.data {
            let key = wrapped
                .open(&master, &data_context(&self.cluster_id, number))
                .ok_or_else(|| damaged("a data key does not open"))?;
            data.push(DataKey {
                number,
                retiring,
                sealer: Arc::new(Sealer::new(self.cipher, &key)),
                key,
                wrapped,
            });
        }
        Ok(Keys {
            generation: self.generation,
            cluster_id: self.cluster_id,
            page_size: self.page_size,
            cipher: self.cipher,
            has_plaintext: self.has_plaintext,
            slots: self.slots,
            data,
            master,
        })
    }
}

#[cfg(test)]
#[path = "keyfile_tests.rs"]
mod tests;
