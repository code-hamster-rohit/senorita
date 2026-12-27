//! Checksums for pages and WAL records.
//!
//! CRC32C (Castagnoli), the checksum used by iSCSI, LevelDB, WiredTiger
//! and many other databases. It detects torn writes and bit rot (plan section 8.4).
//!
//! x86-64 processors have an instruction for it (SSE4.2), about six times as
//! fast as the portable table-driven implementation ("slicing-by-8"), and so
//! do arm64 processors (the CRC instructions of ARMv8.1 and later). Each is
//! used when the processor has it, the table otherwise. On x86-64, longer data
//! goes through three such calculations side by side, which takes little more
//! time than one. All give the same result.

const POLY: u32 = 0x82F6_3B78; // reversed Castagnoli polynomial

const TABLES: [[u32; 256]; 8] = build_tables();

const fn build_tables() -> [[u32; 256]; 8] {
    let mut tables = [[0u32; 256]; 8];
    let mut i = 0;
    while i < 256 {
        let mut crc = i as u32;
        let mut bit = 0;
        while bit < 8 {
            crc = if crc & 1 != 0 {
                (crc >> 1) ^ POLY
            } else {
                crc >> 1
            };
            bit += 1;
        }
        tables[0][i] = crc;
        i += 1;
    }
    let mut t = 1;
    while t < 8 {
        let mut i = 0;
        while i < 256 {
            let prev = tables[t - 1][i];
            tables[t][i] = (prev >> 8) ^ tables[0][(prev & 0xFF) as usize];
            i += 1;
        }
        t += 1;
    }
    tables
}

/// Extend a running CRC32C with more data. Start from 0.
///
/// `crc32c_append(crc32c(a), b) == crc32c(a ++ b)`.
#[must_use]
pub fn crc32c_append(crc: u32, data: &[u8]) -> u32 {
    #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
    if let Some(crc) = hardware::append(crc, data) {
        return crc;
    }
    portable(crc, data)
}

#[cfg(target_arch = "x86_64")]
mod hardware {
    #![allow(unsafe_code)]

    use std::arch::is_x86_feature_detected;
    use std::arch::x86_64::{
        _mm_clmulepi64_si128, _mm_crc32_u8, _mm_crc32_u64, _mm_cvtsi64_si128, _mm_cvtsi128_si64,
    };

    use super::POLY;

    /// The bytes of one lane ([`lanes`]): many for a page, few for a record of
    /// the log.
    const LONG: usize = 1024;
    const SHORT: usize = 128;

    /// The checksum, if this processor has the instruction.
    pub fn append(crc: u32, data: &[u8]) -> Option<u32> {
        if data.len() >= 3 * SHORT
            && is_x86_feature_detected!("sse4.2")
            && is_x86_feature_detected!("pclmulqdq")
        {
            // SAFETY: the processor has both, all that `side_by_side` needs.
            Some(unsafe { side_by_side(crc, data) })
        } else if is_x86_feature_detected!("sse4.2") {
            // SAFETY: the processor has SSE4.2, all that `run` needs.
            Some(unsafe { run(crc, data) })
        } else {
            None
        }
    }

    #[target_feature(enable = "sse4.2,pclmulqdq")]
    fn side_by_side(crc: u32, data: &[u8]) -> u32 {
        let (crc, rest) = lanes::<LONG>(!crc, data);
        let (crc, rest) = lanes::<SHORT>(crc, rest);
        run(!crc, rest)
    }

    /// The instruction takes three cycles, but a processor can begin one in
    /// each. So three pieces of `N` bytes that follow one another (`N`: a
    /// multiple of 8) are done at the same time, as if each began the data,
    /// and joined after that. Returns what is less than three pieces.
    #[target_feature(enable = "sse4.2,pclmulqdq")]
    fn lanes<const N: usize>(crc: u32, data: &[u8]) -> (u32, &[u8]) {
        let mut crc = u64::from(crc);
        let mut blocks = data.chunks_exact(3 * N);
        for block in &mut blocks {
            let (first, rest) = block.split_at(N);
            let (second, third) = rest.split_at(N);
            let words = first.as_chunks().0.iter().zip(second.as_chunks().0);
            let (mut of_second, mut of_third) = (0, 0);
            for ((a, b), c) in words.zip(third.as_chunks().0) {
                crc = _mm_crc32_u64(crc, u64::from_le_bytes(*a));
                of_second = _mm_crc32_u64(of_second, u64::from_le_bytes(*b));
                of_third = _mm_crc32_u64(of_third, u64::from_le_bytes(*c));
            }
            crc = before(crc, const { power(2 * N) })
                ^ before(of_second, const { power(N) })
                ^ of_third;
        }
        (crc as u32, blocks.remainder())
    }

    /// `crc` as it is once as many zeros follow as `by` stands for ([`power`]).
    ///
    /// As polynomials over GF(2), bit 31 being x^0, `n` zero bytes multiply it
    /// by x^(8n). The instruction multiplies by x^32, and a product of two
    /// numbers of 32 bits lies one bit off in 64: that is another x.
    #[target_feature(enable = "sse4.2,pclmulqdq")]
    fn before(crc: u64, by: u32) -> u64 {
        let (crc, by) = (crc.cast_signed(), i64::from(by));
        let product = _mm_clmulepi64_si128::<0>(_mm_cvtsi64_si128(crc), _mm_cvtsi64_si128(by));
        _mm_crc32_u64(0, _mm_cvtsi128_si64(product).cast_unsigned())
    }

    /// x^(8n - 33) modulo the polynomial: what [`before`] needs for `n` zeros.
    const fn power(n: usize) -> u32 {
        let mut value = 1 << 31; // x^0
        let mut left = 8 * n - 33;
        while left > 0 {
            let carry = value & 1 != 0;
            value >>= 1;
            if carry {
                value ^= POLY;
            }
            left -= 1;
        }
        value
    }

    #[target_feature(enable = "sse4.2")]
    fn run(crc: u32, data: &[u8]) -> u32 {
        let (chunks, remainder) = data.as_chunks::<8>();
        let mut wide = u64::from(!crc);
        for chunk in chunks {
            wide = _mm_crc32_u64(wide, u64::from_le_bytes(*chunk));
        }
        let mut crc = wide as u32; // the upper half is always zero
        for &byte in remainder {
            crc = _mm_crc32_u8(crc, byte);
        }
        !crc
    }
}

#[cfg(target_arch = "aarch64")]
mod hardware {
    #![allow(unsafe_code)]

    use std::arch::aarch64::{__crc32cb, __crc32cd};
    use std::arch::is_aarch64_feature_detected;

    /// The checksum, if this processor has the CRC instructions.
    pub fn append(crc: u32, data: &[u8]) -> Option<u32> {
        if is_aarch64_feature_detected!("crc") {
            // SAFETY: the processor has the CRC instructions, all that `run` needs.
            Some(unsafe { run(crc, data) })
        } else {
            None
        }
    }

    #[target_feature(enable = "crc")]
    fn run(crc: u32, data: &[u8]) -> u32 {
        let (chunks, remainder) = data.as_chunks::<8>();
        let mut crc = !crc;
        for chunk in chunks {
            crc = __crc32cd(crc, u64::from_le_bytes(*chunk));
        }
        for &byte in remainder {
            crc = __crc32cb(crc, byte);
        }
        !crc
    }
}

fn portable(crc: u32, data: &[u8]) -> u32 {
    let mut crc = !crc;
    let (chunks, remainder) = data.as_chunks::<8>();
    for chunk in chunks {
        let lo = u32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]) ^ crc;
        let hi = u32::from_le_bytes([chunk[4], chunk[5], chunk[6], chunk[7]]);
        crc = TABLES[7][(lo & 0xFF) as usize]
            ^ TABLES[6][((lo >> 8) & 0xFF) as usize]
            ^ TABLES[5][((lo >> 16) & 0xFF) as usize]
            ^ TABLES[4][(lo >> 24) as usize]
            ^ TABLES[3][(hi & 0xFF) as usize]
            ^ TABLES[2][((hi >> 8) & 0xFF) as usize]
            ^ TABLES[1][((hi >> 16) & 0xFF) as usize]
            ^ TABLES[0][(hi >> 24) as usize];
    }
    for &byte in remainder {
        crc = (crc >> 8) ^ TABLES[0][((crc ^ u32::from(byte)) & 0xFF) as usize];
    }
    !crc
}

/// CRC32C of `data`.
#[must_use]
pub fn crc32c(data: &[u8]) -> u32 {
    crc32c_append(0, data)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Bit-by-bit reference implementation, obviously correct and slow.
    fn reference(data: &[u8]) -> u32 {
        let mut crc = !0u32;
        for &byte in data {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = if crc & 1 != 0 {
                    (crc >> 1) ^ POLY
                } else {
                    crc >> 1
                };
            }
        }
        !crc
    }

    #[test]
    fn standard_check_value() {
        // The CRC catalogue "check" value for CRC-32C.
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn rfc3720_vectors() {
        // iSCSI (RFC 3720, appendix B.4) test vectors.
        assert_eq!(crc32c(&[0u8; 32]), 0x8A91_36AA);
        assert_eq!(crc32c(&[0xFFu8; 32]), 0x62A8_AB43);
        let ascending: Vec<u8> = (0u8..32).collect();
        assert_eq!(crc32c(&ascending), 0x46DD_794E);
        let descending: Vec<u8> = (0u8..32).rev().collect();
        assert_eq!(crc32c(&descending), 0x113F_DB5C);
    }

    #[test]
    fn both_implementations_agree() {
        let data: Vec<u8> = (0..5000u32).map(|i| (i * 31 % 251) as u8).collect();
        for start in 0..9 {
            for length in [0, 1, 7, 8, 9, 63, 64, 1000, 4096] {
                let part = &data[start..start + length];
                for crc in [0, 1, u32::MAX, 0xE306_9283] {
                    assert_eq!(crc32c_append(crc, part), portable(crc, part));
                }
            }
        }
    }

    /// Longer data goes through three lanes, in blocks of two sizes.
    #[test]
    fn data_is_joined_from_its_lanes() {
        let data: Vec<u8> = (0..70_000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 21) as u8)
            .collect();
        let borders = [384, 768, 3072, 3072 + 384, 6144, 16_384, 65_536];
        for border in borders {
            for length in border - 9..border + 10 {
                let part = &data[length % 5..][..length];
                for crc in [0, 0x1234_5678] {
                    assert_eq!(crc32c_append(crc, part), portable(crc, part), "{length}");
                }
            }
        }
    }

    #[test]
    fn empty_input() {
        assert_eq!(crc32c(b""), 0);
    }

    #[test]
    fn matches_reference_for_every_length_and_offset() {
        let data: Vec<u8> = (0..300u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
            .collect();
        for start in 0..9 {
            for end in start..data.len() {
                assert_eq!(crc32c(&data[start..end]), reference(&data[start..end]));
            }
        }
    }

    #[test]
    fn append_is_incremental() {
        let data = b"the quick brown fox jumps over the lazy dog";
        for split in 0..=data.len() {
            let (a, b) = data.split_at(split);
            assert_eq!(crc32c_append(crc32c(a), b), crc32c(data));
        }
    }

    /// Prints how fast the checksum of a page is, with the processor's
    /// instructions and with the table. It checks nothing: the arm64 CI job
    /// runs it, so that its log shows the numbers (M7 design, step 5). Run it with
    /// `cargo test --release -p senorita-core --lib checksum::tests::speed -- --ignored --nocapture`.
    #[test]
    #[ignore = "prints speeds and checks nothing"]
    fn speed() {
        use std::hint::black_box;
        use std::time::Instant;

        #[cfg(any(target_arch = "x86_64", target_arch = "aarch64"))]
        let hardware = hardware::append(0, &[]).is_some();
        #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
        let hardware = false;
        println!("crc32c: the processor's instructions are used: {hardware}");

        type Checksum = fn(u32, &[u8]) -> u32;
        let page: Vec<u8> = (0..4096u32).map(|i| (i * 7 % 251) as u8).collect();
        let pages = 100_000;
        let implementations: [(&str, Checksum); 2] =
            [("selected", crc32c_append), ("table", portable)];
        for (name, checksum) in implementations {
            let mut best = f64::MAX;
            for _ in 0..5 {
                let start = Instant::now();
                let mut crc = 0;
                for _ in 0..pages {
                    crc = checksum(crc, black_box(&page));
                }
                black_box(crc);
                best = best.min(start.elapsed().as_secs_f64());
            }
            let per_page = best / f64::from(pages) * 1e9;
            let rate = 4096.0 * f64::from(pages) / best / 1e9;
            println!("crc32c {name}: {per_page:.0} ns per 4 KiB page, {rate:.2} GB/s");
        }
    }
}
