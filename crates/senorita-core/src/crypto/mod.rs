//! Encryption at rest: ciphers, keys and the key file (M4 design, section 6).
//!
//! ```text
//! unlock key    from DPAPI, a passphrase or an environment variable   ┐ each wraps
//! recovery key  kept offline                                          ┘ the master key
//! master key    random: wraps the data keys
//! data key      random, numbered: encrypts pages and WAL records
//! ```
//!
//! Nothing here is an invention: the ciphers, Argon2id, HKDF and HMAC come
//! from the RustCrypto crates, and the one construction put together here
//! (XAES-256-GCM, in `cipher.rs`) is a published one, tested against its
//! published vectors.
//!
//! Keys live in [`Secret`]s: kept out of the page file where Windows allows
//! it, wiped when dropped, and never printed.

use std::fmt;
use std::io;

use crate::error::{Error, Result};

mod cipher;
mod kdf;
mod keyfile;
mod memory;
mod recovery;
mod ring;

pub use cipher::{Cipher, Sealer};
pub use kdf::Cost;
pub use keyfile::{KEY_BACKUP, KEY_FILE, KeySource, Keys, Unlock};
pub use ring::{KeyRing, Place, Refused, Stamp};
/// Wiped when dropped. For callers that pass secrets in.
pub use zeroize::Zeroizing;

use memory::Guarded;

/// Bytes of every key except the recovery key.
pub const KEY_LEN: usize = 32;
pub const NONCE_LEN: usize = 24;
pub const TAG_LEN: usize = 16;

/// Random bytes from Windows.
pub fn random<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    fill_random(&mut bytes)?;
    Ok(bytes)
}

fn fill_random(bytes: &mut [u8]) -> Result<()> {
    getrandom::fill(bytes).map_err(|e| Error::Io(io::Error::other(e)))
}

/// `N` secret bytes.
pub struct Secret<const N: usize>(Guarded<[u8; N]>);

impl<const N: usize> Secret<N> {
    #[must_use]
    pub fn new(bytes: [u8; N]) -> Self {
        Self(Guarded::new(bytes))
    }

    pub fn random() -> Result<Self> {
        let mut secret = Self::new([0; N]);
        fill_random(&mut *secret.0)?;
        Ok(secret)
    }

    /// The bytes themselves. Do not keep a copy.
    #[must_use]
    pub fn expose(&self) -> &[u8; N] {
        &self.0
    }
}

impl<const N: usize> fmt::Debug for Secret<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Secret(..)")
    }
}
