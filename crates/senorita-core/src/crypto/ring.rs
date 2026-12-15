//! The data keys in use, shared by the pager and the write-ahead log.
//!
//! They can change while the cluster runs: rotating adds a key for everything
//! written from then on, and forgets the old ones once nothing needs them.

use std::fmt;
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard};

use super::{Keys, NONCE_LEN, Sealer, TAG_LEN, random};
use crate::error::Result;

/// What a piece of data is, and where it belongs. It is authenticated with the
/// data, so a page or a log record that was moved, or exchanged with another
/// one, does not open.
#[derive(Clone, Copy, Debug)]
pub enum Place {
    Page(u64),
    Record { lsn: u64, kind: u8 },
}

impl Place {
    fn context(self, cluster_id: &[u8; 16], key: u32) -> [u8; 30] {
        let (what, number, kind) = match self {
            Self::Page(id) => (b'P', id, 0),
            Self::Record { lsn, kind } => (b'R', lsn, kind),
        };
        let mut out = [0; 30];
        out[0] = what;
        out[1] = kind;
        out[2..18].copy_from_slice(cluster_id);
        out[18..22].copy_from_slice(&key.to_le_bytes());
        out[22..30].copy_from_slice(&number.to_le_bytes());
        out
    }
}

/// What is stored beside encrypted data. Key 0 means that it is not encrypted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stamp {
    pub key: u32,
    pub nonce: [u8; NONCE_LEN],
    pub tag: [u8; TAG_LEN],
}

impl Stamp {
    pub const PLAIN: Self = Self {
        key: 0,
        nonce: [0; NONCE_LEN],
        tag: [0; TAG_LEN],
    };
}

/// Why data did not open. Reads as the end of "page 7 ...".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Refused {
    NotEncrypted,
    UnknownKey(u32),
    Changed,
}

impl fmt::Display for Refused {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotEncrypted => f.write_str("is not encrypted, but the cluster is"),
            Self::UnknownKey(n) => write!(
                f,
                "is encrypted with data key {n}, which the key file does not have"
            ),
            Self::Changed => f.write_str("was changed, or belongs somewhere else"),
        }
    }
}

struct Ring {
    cluster_id: [u8; 16],
    /// For everything written from now on. `None`: it is not encrypted.
    active: Option<(u32, Arc<Sealer>)>,
    /// Everything that may be needed to read, the active key included.
    all: Vec<(u32, Arc<Sealer>)>,
    /// Whether data that is not encrypted may be read.
    plaintext: bool,
}

impl Ring {
    fn new(keys: Option<&Keys>) -> Self {
        let Some(keys) = keys else {
            return Self {
                cluster_id: [0; 16],
                active: None,
                all: Vec::new(),
                plaintext: true,
            };
        };
        let (number, sealer) = keys.active();
        Self {
            cluster_id: *keys.cluster_id(),
            active: Some((number, Arc::clone(sealer))),
            all: keys.sealers().map(|(n, s)| (n, Arc::clone(s))).collect(),
            plaintext: keys.has_plaintext(),
        }
    }
}

pub struct KeyRing {
    ring: RwLock<Ring>,
}

impl fmt::Debug for KeyRing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let active = self.active_key();
        f.debug_struct("KeyRing").field("active", &active).finish()
    }
}

impl KeyRing {
    /// The keys of a cluster; `None` if it is not encrypted.
    #[must_use]
    pub fn new(keys: Option<&Keys>) -> Arc<Self> {
        Arc::new(Self {
            ring: RwLock::new(Ring::new(keys)),
        })
    }

    /// Go on with other keys. They must still include every one that reads
    /// something stored.
    pub fn replace(&self, keys: &Keys) {
        let ring = Ring::new(Some(keys));
        *self.ring.write().unwrap_or_else(PoisonError::into_inner) = ring;
    }

    fn ring(&self) -> RwLockReadGuard<'_, Ring> {
        self.ring.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// The number of the key for everything written now; 0 for none.
    #[must_use]
    pub fn active_key(&self) -> u32 {
        self.ring().active.as_ref().map_or(0, |(number, _)| *number)
    }

    /// Encrypt `data` in place, for `place`. Without a key it stays as it is.
    pub fn seal(&self, place: Place, data: &mut [u8]) -> Result<Stamp> {
        let ring = self.ring();
        let Some((key, sealer)) = &ring.active else {
            return Ok(Stamp::PLAIN);
        };
        let nonce = random()?;
        let tag = sealer.seal(&nonce, &place.context(&ring.cluster_id, *key), data);
        Ok(Stamp {
            key: *key,
            nonce,
            tag,
        })
    }

    /// Decrypt `data` in place, as it was read from `place`.
    pub fn open(
        &self,
        place: Place,
        stamp: &Stamp,
        data: &mut [u8],
    ) -> std::result::Result<(), Refused> {
        let ring = self.ring();
        if stamp.key == 0 {
            return if ring.plaintext {
                Ok(())
            } else {
                Err(Refused::NotEncrypted)
            };
        }
        let (_, sealer) = ring
            .all
            .iter()
            .find(|(number, _)| *number == stamp.key)
            .ok_or(Refused::UnknownKey(stamp.key))?;
        let context = place.context(&ring.cluster_id, stamp.key);
        if sealer.open(&stamp.nonce, &context, data, &stamp.tag) {
            Ok(())
        } else {
            Err(Refused::Changed)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crypto::{Cipher, KeySource, Secret};

    fn keys() -> Keys {
        Keys::create(Cipher::best(), 4096, &KeySource::Key(Secret::new([1; 32]))).unwrap()
    }

    #[test]
    fn data_opens_only_in_its_place() {
        let keys = keys();
        let ring = KeyRing::new(Some(&keys));
        let places = [
            Place::Page(7),
            Place::Page(8),
            Place::Record { lsn: 7, kind: 0 },
            Place::Record { lsn: 7, kind: 1 },
            Place::Record { lsn: 8, kind: 0 },
        ];
        for (i, &place) in places.iter().enumerate() {
            let mut sealed = *b"some data";
            let stamp = ring.seal(place, &mut sealed).unwrap();
            assert_eq!(stamp.key, 1);
            assert_ne!(&sealed, b"some data");
            for (j, &other) in places.iter().enumerate() {
                let mut data = sealed;
                let opened = ring.open(other, &stamp, &mut data);
                assert_eq!(
                    opened,
                    if i == j {
                        Ok(())
                    } else {
                        Err(Refused::Changed)
                    }
                );
                assert_eq!(&data == b"some data", i == j);
            }
            // Nor in another cluster, even with the same data key.
            ring.ring.write().unwrap().cluster_id[3] ^= 1;
            assert!(ring.open(place, &stamp, &mut { sealed }).is_err());
            ring.ring.write().unwrap().cluster_id[3] ^= 1;
        }
    }

    #[test]
    fn old_keys_read_until_they_are_dropped() {
        let mut keys = keys();
        let ring = KeyRing::new(Some(&keys));
        let place = Place::Page(3);
        let mut old = *b"old";
        let stamp = ring.seal(place, &mut old).unwrap();
        keys.rotate_data().unwrap();
        ring.replace(&keys);
        assert_eq!(ring.active_key(), 2);
        assert_eq!(ring.seal(place, &mut [0; 3]).unwrap().key, 2);
        assert_eq!(ring.open(place, &stamp, &mut { old }), Ok(()));
        keys.drop_retired();
        ring.replace(&keys);
        assert_eq!(
            ring.open(place, &stamp, &mut { old }),
            Err(Refused::UnknownKey(1))
        );
    }

    #[test]
    fn plain_data_is_read_only_where_it_is_expected() {
        let mut data = *b"plain";
        let place = Place::Page(3);
        let plain = KeyRing::new(None);
        let stamp = plain.seal(place, &mut data).unwrap();
        assert_eq!((stamp, &data), (Stamp::PLAIN, b"plain"));
        assert_eq!(plain.open(place, &stamp, &mut data), Ok(()));
        let mut keys = keys();
        let ring = KeyRing::new(Some(&keys));
        assert_eq!(
            ring.open(place, &stamp, &mut data),
            Err(Refused::NotEncrypted)
        );
        keys.allow_plaintext(); // while the cluster is being encrypted
        ring.replace(&keys);
        assert_eq!(ring.open(place, &stamp, &mut data), Ok(()));
        // A plain cluster cannot read what a key protects.
        let sealed = ring.seal(place, &mut data).unwrap();
        assert_eq!(
            plain.open(place, &sealed, &mut data),
            Err(Refused::UnknownKey(1))
        );
    }
}
