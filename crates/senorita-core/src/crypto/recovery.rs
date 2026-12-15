//! The recovery key as text: seven groups of four characters, to write down.
//!
//! It holds 128 random bits and 12 bits of checksum in Crockford's base 32,
//! which has no letter that looks like a digit. The checksum tells a typing
//! mistake from a key that is simply the wrong one.

use sha2::{Digest, Sha256};
use zeroize::{Zeroize, Zeroizing};

use super::Secret;
use crate::error::{Error, Result};

pub const RECOVERY_LEN: usize = 16;
/// Characters, of 5 bits each, without the dashes.
const LENGTH: usize = 28;
/// No I, L, O or U.
const ALPHABET: &[u8; 32] = b"0123456789ABCDEFGHJKMNPQRSTVWXYZ";

/// The first 12 bits of a hash, in two bytes.
fn checksum(secret: &[u8; RECOVERY_LEN]) -> [u8; 2] {
    let hash = Sha256::new()
        .chain_update(b"senorita recovery key")
        .chain_update(secret)
        .finalize();
    [hash[0], hash[1] & 0xF0]
}

pub fn format(secret: &Secret<RECOVERY_LEN>) -> Zeroizing<String> {
    let mut bits = [0u8; RECOVERY_LEN + 2];
    bits[..RECOVERY_LEN].copy_from_slice(secret.expose());
    bits[RECOVERY_LEN..].copy_from_slice(&checksum(secret.expose()));
    // Big enough from the start: growing would leave a copy behind.
    let mut text = Zeroizing::new(String::with_capacity(LENGTH + LENGTH / 4));
    for i in 0..LENGTH {
        if i > 0 && i % 4 == 0 {
            text.push('-');
        }
        let value = (5 * i..5 * i + 5).fold(0usize, |value, bit| {
            (value << 1) | usize::from((bits[bit / 8] >> (7 - bit % 8)) & 1)
        });
        text.push(char::from(ALPHABET[value]));
    }
    bits.zeroize();
    text
}

/// The key that `text` stands for, however it is spaced or capitalised.
pub fn parse(text: &str) -> Result<Secret<RECOVERY_LEN>> {
    let mistyped = || {
        Error::Key(format!(
            "the recovery key is mistyped: it has {LENGTH} letters and digits"
        ))
    };
    let mut bits = [0u8; RECOVERY_LEN + 2];
    let mut count = 0;
    for c in text.chars().filter(|c| !c.is_whitespace() && *c != '-') {
        let c = match c.to_ascii_uppercase() {
            'O' => '0',
            'I' | 'L' => '1',
            other => other,
        };
        let value = ALPHABET.iter().position(|&a| char::from(a) == c);
        let Some(value) = value.filter(|_| count < LENGTH) else {
            return Err(mistyped());
        };
        for i in 0..5 {
            if (value >> (4 - i)) & 1 == 1 {
                let bit = 5 * count + i;
                bits[bit / 8] |= 1 << (7 - bit % 8);
            }
        }
        count += 1;
    }
    let (secret, check) = bits
        .split_first_chunk::<RECOVERY_LEN>()
        .expect("longer than the key");
    let right = count == LENGTH && checksum(secret) == check;
    let secret = Secret::new(*secret);
    bits.zeroize();
    if right { Ok(secret) } else { Err(mistyped()) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_and_key_match() {
        for seed in 0..50u8 {
            let bytes: [u8; RECOVERY_LEN] =
                std::array::from_fn(|i| seed.wrapping_mul(37).wrapping_add(i as u8 * 11));
            let text = format(&Secret::new(bytes));
            assert_eq!(text.len(), LENGTH + 6);
            assert_eq!(parse(&text).unwrap().expose(), &bytes);
            // However it was written down.
            let sloppy = text
                .to_lowercase()
                .replace('-', " ")
                .replace('0', "o")
                .replace('1', "l");
            assert_eq!(parse(&sloppy).unwrap().expose(), &bytes);
        }
    }

    #[test]
    fn mistakes_are_noticed() {
        let text = format(&Secret::new([0xA5; RECOVERY_LEN]));
        let mut missed = 0;
        for at in (0..text.len()).filter(|at| at % 5 != 4) {
            for wrong in ALPHABET {
                let mut typo = text.as_bytes().to_vec();
                if typo[at] != *wrong {
                    typo[at] = *wrong;
                    missed += u32::from(parse(std::str::from_utf8(&typo).unwrap()).is_ok());
                }
            }
        }
        // Of 868 possible mistakes, 12 bits of checksum let through about 0.2.
        assert!(missed <= 2, "{missed}");
        for bad in ["", "7ZQ4", &format!("{}7", *text), "é", "U"] {
            assert!(matches!(parse(bad), Err(Error::Key(_))));
        }
    }
}
