//! CRC-32 (IEEE 802.3, zlib polynomial 0xEDB88320) used by `.dsp` delta
//! segment trailers. Matches `crc32()` in drivers/ts-sqlite/src/deltastream/wal.ts.
//!
//! Note: this is NOT the CRC32C (Castagnoli) used by netvfs page checksums.

const POLY: u32 = 0xEDB8_8320;

const fn make_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut n = 0usize;
    while n < 256 {
        let mut c = n as u32;
        let mut k = 0;
        while k < 8 {
            c = if c & 1 != 0 { POLY ^ (c >> 1) } else { c >> 1 };
            k += 1;
        }
        table[n] = c;
        n += 1;
    }
    table
}

static TABLE: [u32; 256] = make_table();

pub fn crc32_update(seed: u32, data: &[u8]) -> u32 {
    let mut c = seed ^ 0xFFFF_FFFF;
    for &b in data {
        c = TABLE[((c ^ b as u32) & 0xFF) as usize] ^ (c >> 8);
    }
    c ^ 0xFFFF_FFFF
}

pub fn crc32(data: &[u8]) -> u32 {
    crc32_update(0, data)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn standard_vector() {
        assert_eq!(crc32(b"123456789"), 0xCBF4_3926);
        assert_eq!(crc32(b""), 0);
    }

    #[test]
    fn seeded_update_matches_single_pass() {
        let data = b"the quick brown fox jumps over the lazy dog";
        let expected = crc32(data);
        let split = crc32_update(crc32(&data[..10]), &data[10..]);
        assert_eq!(expected, split);
    }
}
