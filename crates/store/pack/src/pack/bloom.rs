//! Lock-free Bloom filter using BLAKE3 key bytes directly as hash functions.
//!
//! Since our keys are BLAKE3 hashes (32 bytes of uniformly distributed random
//! bits), we use different byte ranges of the key as independent hash functions.
//! No hash computation needed — just bit indexing.
//!
//! Thread-safe via atomic bit operations. No locks on read or write.

use std::sync::atomic::{AtomicU64, Ordering};

use caci_store::Key;

/// Number of hash functions (bit probes per key).
const K: usize = 4;

/// A lock-free Bloom filter optimized for BLAKE3 keys.
pub struct BloomFilter {
    /// Bit array stored as atomic u64s.
    bits: Box<[AtomicU64]>,
    /// Number of bits in the filter (always a power of 2).
    num_bits: usize,
    /// Bit mask for fast modulo (num_bits - 1).
    mask: usize,
}

impl BloomFilter {
    /// Create a new Bloom filter sized for `expected_items` with target false
    /// positive rate of ~1%.
    ///
    /// Uses ~10 bits per item. For 1M items = ~1.25 MB.
    pub fn new(expected_items: usize) -> Self {
        // ~10 bits per item for ~1% FP rate with k=4
        let num_bits = (expected_items * 10).next_power_of_two().max(64);
        let num_u64s = num_bits / 64;
        let bits: Vec<AtomicU64> = (0..num_u64s).map(|_| AtomicU64::new(0)).collect();

        Self {
            bits: bits.into_boxed_slice(),
            num_bits,
            mask: num_bits - 1,
        }
    }

    /// Extract K bit positions from a BLAKE3 key.
    /// Uses bytes 0-3, 4-7, 8-11, 12-15 as four independent u32 hash values.
    #[inline]
    fn positions(&self, key: &Key) -> [usize; K] {
        [
            u32::from_le_bytes([key[0], key[1], key[2], key[3]]) as usize & self.mask,
            u32::from_le_bytes([key[4], key[5], key[6], key[7]]) as usize & self.mask,
            u32::from_le_bytes([key[8], key[9], key[10], key[11]]) as usize & self.mask,
            u32::from_le_bytes([key[12], key[13], key[14], key[15]]) as usize & self.mask,
        ]
    }

    /// Insert a key into the filter. Lock-free (atomic OR).
    #[inline]
    pub fn insert(&self, key: &Key) {
        for pos in self.positions(key) {
            let word = pos / 64;
            let bit = pos % 64;
            self.bits[word].fetch_or(1 << bit, Ordering::Relaxed);
        }
    }

    /// Check if a key might be in the filter. Lock-free (atomic load).
    /// Returns false = definitely not present, true = probably present.
    #[inline]
    pub fn maybe_contains(&self, key: &Key) -> bool {
        for pos in self.positions(key) {
            let word = pos / 64;
            let bit = pos % 64;
            if self.bits[word].load(Ordering::Relaxed) & (1 << bit) == 0 {
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::hash;

    #[test]
    fn insert_and_check() {
        let bloom = BloomFilter::new(1000);
        let key = hash(b"hello");
        assert!(!bloom.maybe_contains(&key));
        bloom.insert(&key);
        assert!(bloom.maybe_contains(&key));
    }

    #[test]
    fn no_false_negatives() {
        let bloom = BloomFilter::new(10000);
        let keys: Vec<Key> = (0u32..5000).map(|i| hash(&i.to_le_bytes())).collect();
        for key in &keys {
            bloom.insert(key);
        }
        for key in &keys {
            assert!(bloom.maybe_contains(key), "false negative detected");
        }
    }

    #[test]
    fn low_false_positive_rate() {
        let bloom = BloomFilter::new(10000);
        let keys: Vec<Key> = (0u32..5000).map(|i| hash(&i.to_le_bytes())).collect();
        for key in &keys {
            bloom.insert(key);
        }
        // Check keys that were NOT inserted
        let mut false_positives = 0;
        let check_count = 10000;
        for i in 5000u32..5000 + check_count {
            let key = hash(&i.to_le_bytes());
            if bloom.maybe_contains(&key) {
                false_positives += 1;
            }
        }
        let fp_rate = false_positives as f64 / check_count as f64;
        assert!(fp_rate < 0.05, "false positive rate too high: {fp_rate:.3}");
    }
}
