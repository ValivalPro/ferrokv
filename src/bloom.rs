use crate::codec::{put_u32, Cursor};

const MAX_HASHES: u32 = 30;

pub struct BloomFilter {
    bits: Vec<u8>,
    hashes: u32,
}

impl BloomFilter {
    pub fn new(keys: usize, bits_per_key: usize) -> Self {
        let bits_per_key = bits_per_key.max(1);
        let nbits = keys.max(1).saturating_mul(bits_per_key).max(64);
        let hashes = ((bits_per_key as f64) * std::f64::consts::LN_2)
            .round()
            .clamp(1.0, MAX_HASHES as f64) as u32;
        Self {
            bits: vec![0; (nbits + 7) / 8],
            hashes,
        }
    }

    fn bit_positions(&self, hash: (u64, u64)) -> impl Iterator<Item = u64> {
        let nbits = self.bits.len() as u64 * 8;
        (0..self.hashes as u64).map(move |i| hash.0.wrapping_add(i.wrapping_mul(hash.1)) % nbits)
    }

    pub fn insert_hash(&mut self, hash: (u64, u64)) {
        let positions: Vec<u64> = self.bit_positions(hash).collect();
        for bit in positions {
            self.bits[(bit / 8) as usize] |= 1 << (bit % 8);
        }
    }

    pub fn may_contain(&self, key: &[u8]) -> bool {
        self.bit_positions(hash_key(key))
            .all(|bit| self.bits[(bit / 8) as usize] & (1 << (bit % 8)) != 0)
    }

    pub fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(4 + self.bits.len());
        put_u32(&mut buf, self.hashes);
        buf.extend_from_slice(&self.bits);
        buf
    }

    pub fn decode(data: &[u8]) -> Option<Self> {
        let hashes = Cursor::new(data).u32()?;
        let bits = data.get(4..)?.to_vec();
        if bits.is_empty() || hashes == 0 || hashes > MAX_HASHES {
            return None;
        }
        Some(Self { bits, hashes })
    }
}

pub fn hash_key(key: &[u8]) -> (u64, u64) {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for &byte in key {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    let h1 = mix(hash);
    let h2 = mix(h1 ^ 0x9e37_79b9_7f4a_7c15) | 1;
    (h1, h2)
}

fn mix(mut x: u64) -> u64 {
    x ^= x >> 30;
    x = x.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x ^= x >> 27;
    x = x.wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn has_no_false_negatives_and_few_false_positives() {
        let mut bloom = BloomFilter::new(1000, 10);
        for i in 0..1000 {
            bloom.insert_hash(hash_key(format!("key{i}").as_bytes()));
        }
        for i in 0..1000 {
            assert!(bloom.may_contain(format!("key{i}").as_bytes()));
        }
        let false_positives = (0..10_000)
            .filter(|i| bloom.may_contain(format!("other{i}").as_bytes()))
            .count();
        assert!(false_positives < 500, "false positives: {false_positives}");
    }

    #[test]
    fn survives_encode_decode() {
        let mut bloom = BloomFilter::new(10, 10);
        bloom.insert_hash(hash_key(b"hello"));
        let decoded = BloomFilter::decode(&bloom.encode()).unwrap();
        assert!(decoded.may_contain(b"hello"));
    }
}
