/// Fixed-size Bloom filter using FNV-1a + SplitMix64 double hashing.
#[derive(Debug, Clone)]
pub struct BloomFilter {
    bits: Vec<u64>,
    num_bits: usize,
    num_hashes: u32,
}

impl BloomFilter {
    pub fn new(expected_items: usize, bits_per_item: usize) -> Self {
        let bpi = bits_per_item.max(1);
        let num_bits = expected_items.saturating_mul(bpi).max(64);
        let words = num_bits.div_ceil(64);
        let num_hashes = ((bpi as f64) * std::f64::consts::LN_2)
            .round()
            .clamp(1.0, 16.0) as u32;
        Self {
            bits: vec![0; words],
            num_bits,
            num_hashes,
        }
    }

    pub fn insert(&mut self, key: &[u8]) {
        let (h1, h2) = hashes(key);
        for i in 0..self.num_hashes {
            let idx = probe(h1, h2, i, self.num_bits);
            self.bits[idx / 64] |= 1u64 << (idx % 64);
        }
    }

    pub fn may_contain(&self, key: &[u8]) -> bool {
        let (h1, h2) = hashes(key);
        for i in 0..self.num_hashes {
            let idx = probe(h1, h2, i, self.num_bits);
            if (self.bits[idx / 64] & (1u64 << (idx % 64))) == 0 {
                return false;
            }
        }
        true
    }

    pub fn num_bits(&self) -> usize {
        self.num_bits
    }

    pub fn num_hashes(&self) -> u32 {
        self.num_hashes
    }
}

fn hashes(key: &[u8]) -> (u64, u64) {
    let h1 = fnv1a_64(key);
    // Force odd step so successive probes avoid collapsing on power-of-two bitsets.
    let h2 = splitmix64(h1 ^ 0x9E37_79B9_7F4A_7C15) | 1;
    (h1, h2)
}

fn probe(h1: u64, h2: u64, i: u32, num_bits: usize) -> usize {
    (h1.wrapping_add((i as u64).wrapping_mul(h2)) % (num_bits as u64)) as usize
}

fn fnv1a_64(bytes: &[u8]) -> u64 {
    let mut h = 0xCBF2_9CE4_8422_2325u64;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x0100_0000_01B3);
    }
    h
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9E37_79B9_7F4A_7C15);
    x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    x ^ (x >> 31)
}

#[cfg(test)]
mod tests {
    use super::BloomFilter;

    #[test]
    fn bloom_zero_false_negatives_and_reasonable_fpr() {
        let n = 1_000;
        let mut bf = BloomFilter::new(n, 10);
        for i in 0..n {
            bf.insert(format!("key-{i}").as_bytes());
        }
        for i in 0..n {
            assert!(bf.may_contain(format!("key-{i}").as_bytes()));
        }
        let false_positives = (n..n * 3)
            .filter(|i| bf.may_contain(format!("key-{i}").as_bytes()))
            .count();
        assert!(
            false_positives < 100,
            "expected <5% FPR over 2000 probes, got {false_positives}"
        );
    }
}
