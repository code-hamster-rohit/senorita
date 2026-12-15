//! The two ciphers: authenticated, with 256-bit keys and 192-bit nonces.
//!
//! The nonces are random. With 192 bits a repeat is out of the question,
//! whatever happens to the files: a counter, the usual choice for AES-GCM's
//! 96-bit nonces, would be reset by restoring an old copy of the folder, and
//! one repeated nonce breaks AES-GCM.

use aes::Aes256;
use aes_gcm::Aes256Gcm;
use aes_gcm::aead::{AeadInOut, KeyInit, inout::InOutBuf};
use aes_gcm::aes::cipher::BlockCipherEncrypt;
use chacha20poly1305::XChaCha20Poly1305;
use zeroize::Zeroize;

use super::memory::Guarded;
use super::{KEY_LEN, NONCE_LEN, Secret, TAG_LEN};

/// How a cluster is encrypted. Fixed when it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum Cipher {
    /// AES-256-GCM, with a key of its own for every nonce: the published
    /// XAES-256-GCM construction (<https://c2sp.org/XAES-256-GCM>).
    Aes256Gcm = 1,
    XChaCha20Poly1305 = 2,
}

impl Cipher {
    /// AES where the processor has instructions for it: without them it is
    /// slow, and its timing can leak the key. Otherwise XChaCha20-Poly1305.
    #[must_use]
    pub fn best() -> Self {
        #[cfg(target_arch = "x86_64")]
        let hardware = std::arch::is_x86_feature_detected!("aes")
            && std::arch::is_x86_feature_detected!("pclmulqdq");
        #[cfg(target_arch = "aarch64")]
        let hardware = std::arch::is_aarch64_feature_detected!("aes")
            && std::arch::is_aarch64_feature_detected!("pmull");
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        let hardware = false;
        if hardware {
            Self::Aes256Gcm
        } else {
            Self::XChaCha20Poly1305
        }
    }

    #[must_use]
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            1 => Some(Self::Aes256Gcm),
            2 => Some(Self::XChaCha20Poly1305),
            _ => None,
        }
    }
}

/// A key made ready for use. There are only a few, each in memory of its own.
#[allow(clippy::large_enum_variant)]
enum Schedule {
    Aes(Xaes),
    ChaCha(XChaCha20Poly1305),
}

/// Encrypts and decrypts with one key. Thread-safe.
pub struct Sealer {
    schedule: Guarded<Schedule>,
}

impl Sealer {
    #[must_use]
    pub fn new(cipher: Cipher, key: &Secret<KEY_LEN>) -> Self {
        Self {
            schedule: Guarded::new(match cipher {
                Cipher::Aes256Gcm => Schedule::Aes(Xaes::new(key.expose())),
                Cipher::XChaCha20Poly1305 => {
                    Schedule::ChaCha(XChaCha20Poly1305::new(key.expose().into()))
                }
            }),
        }
    }

    /// Encrypt `data` in place and return the tag. `context` is not stored,
    /// but `open` must be given the same.
    pub fn seal(&self, nonce: &[u8; NONCE_LEN], context: &[u8], data: &mut [u8]) -> [u8; TAG_LEN] {
        let data = InOutBuf::from(data);
        let tag = match &*self.schedule {
            Schedule::Aes(xaes) => {
                let (gcm, iv) = xaes.for_nonce(nonce);
                gcm.encrypt_inout_detached(&iv.into(), context, data)
            }
            Schedule::ChaCha(chacha) => chacha.encrypt_inout_detached(nonce.into(), context, data),
        };
        tag.expect("only fails for more than 64 GiB").into()
    }

    /// Decrypt `data` in place. `false` if it is not what was sealed with this
    /// key, nonce and context: then `data` holds nothing of use.
    #[must_use]
    pub fn open(
        &self,
        nonce: &[u8; NONCE_LEN],
        context: &[u8],
        data: &mut [u8],
        tag: &[u8; TAG_LEN],
    ) -> bool {
        let data = InOutBuf::from(data);
        match &*self.schedule {
            Schedule::Aes(xaes) => {
                let (gcm, iv) = xaes.for_nonce(nonce);
                gcm.decrypt_inout_detached(&iv.into(), context, data, tag.into())
            }
            Schedule::ChaCha(chacha) => {
                chacha.decrypt_inout_detached(nonce.into(), context, data, tag.into())
            }
        }
        .is_ok()
    }
}

/// XAES-256-GCM: the first half of the nonce and the key make a new AES key
/// (a CMAC-based derivation), and the second half is AES-GCM's nonce.
struct Xaes {
    aes: Aes256,
    k1: [u8; 16],
}

impl Xaes {
    fn new(key: &[u8; KEY_LEN]) -> Self {
        let aes = Aes256::new(key.into());
        let mut l = [0u8; 16];
        aes.encrypt_block((&mut l).into());
        // k1 = l doubled in GF(2^128), without branching on the key.
        let mut k1 = [0u8; 16];
        for i in 0..16 {
            k1[i] = (l[i] << 1) | l.get(i + 1).map_or(0, |next| next >> 7);
        }
        k1[15] ^= (l[0] >> 7) * 0x87;
        l.zeroize();
        Self { aes, k1 }
    }

    fn for_nonce(&self, nonce: &[u8; NONCE_LEN]) -> (Aes256Gcm, [u8; 12]) {
        let (first, iv) = nonce.split_at(12);
        let mut key = [0u8; KEY_LEN];
        for (half, number) in key.as_chunks_mut::<16>().0.iter_mut().zip(1u8..) {
            half[..4].copy_from_slice(&[0, number, b'X', 0]);
            half[4..].copy_from_slice(first);
            for (byte, k) in half.iter_mut().zip(self.k1) {
                *byte ^= k;
            }
            self.aes.encrypt_block(half.into());
        }
        let gcm = Aes256Gcm::new((&key).into());
        key.zeroize();
        (gcm, iv.try_into().expect("12 bytes"))
    }
}

impl Drop for Xaes {
    fn drop(&mut self) {
        self.k1.zeroize(); // `aes` wipes itself
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hex(text: &str) -> Vec<u8> {
        (0..text.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
            .collect()
    }

    fn sealed(cipher: Cipher, key: &[u8], nonce: &[u8], context: &[u8], text: &[u8]) -> Vec<u8> {
        let sealer = Sealer::new(cipher, &Secret::new(key.try_into().unwrap()));
        let mut data = text.to_vec();
        let tag = sealer.seal(nonce.try_into().unwrap(), context, &mut data);
        data.extend_from_slice(&tag);
        data
    }

    /// The vectors published with the construction.
    #[test]
    fn xaes_256_gcm_matches_its_specification() {
        let nonce = b"ABCDEFGHIJKLMNOPQRSTUVWX";
        assert_eq!(
            sealed(Cipher::Aes256Gcm, &[1; 32], nonce, b"", b"XAES-256-GCM"),
            hex("ce546ef63c9cc60765923609b33a9a1974e96e52daf2fcf7075e2271")
        );
        assert_eq!(
            sealed(
                Cipher::Aes256Gcm,
                &[3; 32],
                nonce,
                b"c2sp.org/XAES-256-GCM",
                b"XAES-256-GCM"
            ),
            hex("986ec1832593df5443a179437fd083bf3fdb41abd740a21f71eb769d")
        );
    }

    /// draft-irtf-cfrg-xchacha-03, appendix A.3.1.
    #[test]
    fn xchacha20_poly1305_matches_its_specification() {
        let key: Vec<u8> = (0x80..0xa0).collect();
        let nonce: Vec<u8> = (0x40..0x58).collect();
        let text = b"Ladies and Gentlemen of the class of '99: If I could offer you only one \
                     tip for the future, sunscreen would be it.";
        let got = sealed(
            Cipher::XChaCha20Poly1305,
            &key,
            &nonce,
            &hex("50515253c0c1c2c3c4c5c6c7"),
            text,
        );
        assert_eq!(
            got,
            hex(
                "bd6d179d3e83d43b9576579493c0e939572a1700252bfaccbed2902c21396cbb\
                 731c7f1b0b4aa6440bf3a82f4eda7e39ae64c6708c54c216cb96b72e1213b452\
                 2f8c9ba40db5d945b11b69b982c1bb9e3f3fac2bc369488f76b2383565d3fff9\
                 21f9664c97637da9768812f615c68b13b52e\
                 c0875924c1c7987947deafd8780acf49"
            )
        );
    }

    #[test]
    fn anything_changed_is_refused() {
        for cipher in [Cipher::Aes256Gcm, Cipher::XChaCha20Poly1305] {
            let sealer = Sealer::new(cipher, &Secret::new([7; 32]));
            let (nonce, text) = ([9; NONCE_LEN], [5u8; 100]);
            let mut data = text;
            let tag = sealer.seal(&nonce, b"page 7", &mut data);
            let open = |sealer: &Sealer,
                        nonce: &[u8; NONCE_LEN],
                        context: &[u8],
                        data: &[u8],
                        tag: &[u8; TAG_LEN]| {
                let mut copy = data.to_vec();
                sealer.open(nonce, context, &mut copy, tag).then_some(copy)
            };
            assert_eq!(
                open(&sealer, &nonce, b"page 7", &data, &tag).as_deref(),
                Some(text.as_slice())
            );
            assert_eq!(open(&sealer, &nonce, b"page 8", &data, &tag), None);
            let other = Sealer::new(cipher, &Secret::new([8; 32]));
            assert_eq!(open(&other, &nonce, b"page 7", &data, &tag), None);
            for bit in 0..8 {
                for at in 0..data.len() {
                    let mut changed = data;
                    changed[at] ^= 1 << bit;
                    assert_eq!(open(&sealer, &nonce, b"page 7", &changed, &tag), None);
                }
                for at in 0..TAG_LEN {
                    let mut changed = tag;
                    changed[at] ^= 1 << bit;
                    assert_eq!(open(&sealer, &nonce, b"page 7", &data, &changed), None);
                }
                for at in 0..NONCE_LEN {
                    let mut changed = nonce;
                    changed[at] ^= 1 << bit;
                    assert_eq!(open(&sealer, &changed, b"page 7", &data, &tag), None);
                }
            }
        }
    }
}
