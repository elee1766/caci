//! Pack index with xor filter for fast membership testing.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

use xorf::{Filter as XorFilter, Xor8};

use caci_store::Key;

/// A loaded pack's filter, ready for lookups.
pub struct PackFilter {
    filter: Xor8,
}

impl PackFilter {
    pub fn build(keys: &[Key]) -> Option<Self> {
        if keys.is_empty() {
            return None;
        }
        let hashes: Vec<u64> = keys.iter().map(|k| key_hash(k)).collect();
        let filter = Xor8::from(&hashes);
        Some(Self { filter })
    }

    pub fn maybe_contains(&self, key: &Key) -> bool {
        let h = key_hash(key);
        self.filter.contains(&h)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        buf.extend_from_slice(&self.filter.seed.to_le_bytes());
        buf.extend_from_slice(&(self.filter.block_length as u64).to_le_bytes());
        buf.extend_from_slice(&(self.filter.fingerprints.len() as u64).to_le_bytes());
        buf.extend_from_slice(&self.filter.fingerprints);
        buf
    }

    pub fn from_bytes(buf: &[u8]) -> Option<Self> {
        if buf.len() < 24 {
            return None;
        }
        let seed = u64::from_le_bytes(buf[0..8].try_into().unwrap());
        let block_length = u64::from_le_bytes(buf[8..16].try_into().unwrap()) as usize;
        let fp_len = u64::from_le_bytes(buf[16..24].try_into().unwrap()) as usize;
        if buf.len() < 24 + fp_len {
            return None;
        }
        let fingerprints = buf[24..24 + fp_len].to_vec();
        let filter = Xor8 {
            seed,
            block_length,
            fingerprints: fingerprints.into(),
        };
        Some(Self { filter })
    }
}

fn key_hash(key: &Key) -> u64 {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::hash;

    #[test]
    fn build_and_query() {
        let keys: Vec<Key> = (0u32..1000).map(|i| hash(&i.to_le_bytes())).collect();
        let filter = PackFilter::build(&keys).expect("build should succeed for non-empty keys");
        for key in &keys {
            assert!(filter.maybe_contains(key));
        }
        let mut false_positives = 0;
        for i in 1000u32..2000 {
            let key = hash(&i.to_le_bytes());
            if filter.maybe_contains(&key) {
                false_positives += 1;
            }
        }
        assert!(false_positives < 50, "too many false positives: {false_positives}");
    }

    #[test]
    fn serialize_roundtrip() {
        let keys: Vec<Key> = (0u32..100).map(|i| hash(&i.to_le_bytes())).collect();
        let filter = PackFilter::build(&keys).expect("build should succeed for non-empty keys");
        let bytes = filter.to_bytes();
        let restored = PackFilter::from_bytes(&bytes).expect("failed to deserialize filter");
        for key in &keys {
            assert!(restored.maybe_contains(key));
        }
    }

    #[test]
    fn empty_keys() {
        assert!(PackFilter::build(&[]).is_none());
    }
}
