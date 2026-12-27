//! Keys made from passphrases and from other keys.

use std::io;

use argon2::{Algorithm, Argon2, Params, Version};
use hkdf::Hkdf;
use sha2::Sha256;
use zeroize::Zeroize;

use super::{KEY_LEN, Secret};
use crate::error::{Error, Result};

pub const SALT_LEN: usize = 16;

/// What one guess at a passphrase costs (Argon2id). Stored with the salt, so
/// it can be raised later.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Cost {
    /// Memory, in KiB.
    pub memory: u32,
    pub passes: u32,
    pub lanes: u32,
}

impl Default for Cost {
    /// The second choice RFC 9106 recommends (its first needs 2 GiB): above
    /// the OWASP minimum of 19 MiB and 2 passes. About 0.1 s, once per open.
    fn default() -> Self {
        Self {
            memory: 64 * 1024,
            passes: 3,
            lanes: 4,
        }
    }
}

impl Cost {
    /// Whether a cost read from a file is one this code would write. A
    /// changed file must not make opening take all memory, or for ever.
    #[must_use]
    pub fn is_sane(self) -> bool {
        (1..=64).contains(&self.passes)
            && (1..=16).contains(&self.lanes)
            // Argon2 needs 8 KiB for each lane.
            && (8 * self.lanes..=4 * 1024 * 1024).contains(&self.memory)
    }
}

/// The key a passphrase stands for.
pub fn from_passphrase(
    passphrase: &[u8],
    salt: &[u8; SALT_LEN],
    cost: Cost,
) -> Result<Secret<KEY_LEN>> {
    let failed = |e: argon2::Error| match e {
        argon2::Error::OutOfMemory => Error::Io(io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!(
                "not enough memory to make the key from the passphrase: it takes {} MiB",
                cost.memory.div_ceil(1024)
            ),
        )),
        e => Error::InvalidArgument(format!("cannot derive a key: {e}")),
    };
    let params =
        Params::new(cost.memory, cost.passes, cost.lanes, Some(KEY_LEN)).map_err(failed)?;
    let mut key = [0; KEY_LEN];
    Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
        .hash_password_into(passphrase, salt, &mut key)
        .map_err(failed)?;
    let secret = Secret::new(key);
    key.zeroize();
    Ok(secret)
}

/// A key for one `purpose`, from a secret that is random already.
#[must_use]
pub fn derive(secret: &[u8], salt: &[u8; SALT_LEN], purpose: &[u8]) -> Secret<KEY_LEN> {
    let mut key = [0; KEY_LEN];
    Hkdf::<Sha256>::new(Some(salt), secret)
        .expand(purpose, &mut key)
        .expect("32 bytes are within HKDF's limit");
    let derived = Secret::new(key);
    key.zeroize();
    derived
}

#[cfg(test)]
mod tests {
    use super::*;

    const CHEAP: Cost = Cost {
        memory: 64,
        passes: 1,
        lanes: 1,
    };

    #[test]
    fn every_input_matters() {
        let key = |pass: &[u8], salt, cost| *from_passphrase(pass, &salt, cost).unwrap().expose();
        let base = key(b"correct horse", [1; 16], CHEAP);
        assert_eq!(base, key(b"correct horse", [1; 16], CHEAP));
        assert_ne!(base, key(b"correct horsf", [1; 16], CHEAP));
        assert_ne!(base, key(b"correct horse", [2; 16], CHEAP));
        assert_ne!(
            base,
            key(b"correct horse", [1; 16], Cost { passes: 2, ..CHEAP })
        );
        let derived =
            |secret: &[u8], salt, purpose: &[u8]| *derive(secret, &salt, purpose).expose();
        let base = derived(b"secret", [1; 16], b"a");
        assert_ne!(base, derived(b"secres", [1; 16], b"a"));
        assert_ne!(base, derived(b"secret", [2; 16], b"a"));
        assert_ne!(base, derived(b"secret", [1; 16], b"b"));
    }

    #[test]
    fn costs_from_a_file_are_bounded() {
        assert!(Cost::default().is_sane() && CHEAP.is_sane());
        for cost in [
            Cost {
                memory: u32::MAX,
                ..CHEAP
            },
            Cost { memory: 0, ..CHEAP },
            Cost { passes: 0, ..CHEAP },
            Cost {
                passes: 1000,
                ..CHEAP
            },
            Cost { lanes: 0, ..CHEAP },
            Cost {
                lanes: 1000,
                ..CHEAP
            },
            Cost { lanes: 9, ..CHEAP }, // of 64 KiB, less than 8 for each
        ] {
            assert!(!cost.is_sane(), "{cost:?}");
        }
    }
}
