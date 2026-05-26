//! Tiered blob store — chains multiple BlobStore backends with read-through
//! caching and configurable write policies.

use caci_store::{BlobStore, Result};
use caci_store::Key;

/// Write policy for a tiered store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WritePolicy {
    /// Write only to L1 (local).
    WriteLocal,
    /// Write to all tiers simultaneously.
    WriteThrough,
}

/// A tiered blob store that chains multiple backends.
pub struct TieredStore {
    tiers: Vec<Box<dyn BlobStore + Send + Sync>>,
    write_policy: WritePolicy,
}

impl TieredStore {
    pub fn new(tiers: Vec<Box<dyn BlobStore + Send + Sync>>, write_policy: WritePolicy) -> Self {
        assert!(!tiers.is_empty(), "tiered store needs at least one tier");
        Self { tiers, write_policy }
    }

    pub fn two_tier(
        local: impl BlobStore + Send + Sync + 'static,
        remote: impl BlobStore + Send + Sync + 'static,
        write_policy: WritePolicy,
    ) -> Self {
        Self::new(
            vec![Box::new(local), Box::new(remote)],
            write_policy,
        )
    }

    pub fn tier_count(&self) -> usize {
        self.tiers.len()
    }
}

impl BlobStore for TieredStore {
    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>> {
        for (i, tier) in self.tiers.iter().enumerate() {
            match tier.get(key)? {
                Some(data) => {
                    for promote_tier in &self.tiers[..i] {
                        let _ = promote_tier.put(key, &data);
                    }
                    return Ok(Some(data));
                }
                None => continue,
            }
        }
        Ok(None)
    }

    fn has(&self, key: &Key) -> Result<bool> {
        for tier in &self.tiers {
            if tier.has(key)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn put(&self, key: &Key, data: &[u8]) -> Result<()> {
        match self.write_policy {
            WritePolicy::WriteLocal => self.tiers[0].put(key, data),
            WritePolicy::WriteThrough => {
                for tier in &self.tiers {
                    tier.put(key, data)?;
                }
                Ok(())
            }
        }
    }

    fn delete(&self, key: &Key) -> Result<bool> {
        let mut deleted = false;
        for tier in &self.tiers {
            if tier.delete(key)? {
                deleted = true;
            }
        }
        Ok(deleted)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::hash;
    use caci_store_file::FileStore;
    use std::path::PathBuf;

    fn temp_file_store(name: &str) -> FileStore {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = PathBuf::from("/tmp/opencode/caci_test_tiered")
            .join(format!("{}_{}_{}", std::process::id(), name, id));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).ok();
        }
        FileStore::new(&dir).unwrap()
    }

    #[test]
    fn read_through_promotion() {
        let l1 = temp_file_store("l1");
        let l2 = temp_file_store("l2");
        let data = b"remote data";
        let key = l2.store(data).unwrap();
        assert!(!l1.has(&key).unwrap());
        let tiered = TieredStore::two_tier(l1, l2, WritePolicy::WriteLocal);
        let result = tiered.get(&key).unwrap().unwrap();
        assert_eq!(result, data);
        assert!(tiered.tiers[0].has(&key).unwrap());
    }

    #[test]
    fn write_local_only() {
        let l1 = temp_file_store("l1");
        let l2 = temp_file_store("l2");
        let tiered = TieredStore::two_tier(l1, l2, WritePolicy::WriteLocal);
        let data = b"local only";
        let key = tiered.store(data).unwrap();
        assert!(tiered.tiers[0].has(&key).unwrap());
        assert!(!tiered.tiers[1].has(&key).unwrap());
    }

    #[test]
    fn write_through() {
        let l1 = temp_file_store("l1");
        let l2 = temp_file_store("l2");
        let tiered = TieredStore::two_tier(l1, l2, WritePolicy::WriteThrough);
        let data = b"everywhere";
        let key = tiered.store(data).unwrap();
        assert!(tiered.tiers[0].has(&key).unwrap());
        assert!(tiered.tiers[1].has(&key).unwrap());
    }

    #[test]
    fn miss_all_tiers() {
        let l1 = temp_file_store("l1");
        let l2 = temp_file_store("l2");
        let tiered = TieredStore::two_tier(l1, l2, WritePolicy::WriteLocal);
        let missing = hash(b"not stored");
        assert!(tiered.get(&missing).unwrap().is_none());
        assert!(!tiered.has(&missing).unwrap());
    }

    #[test]
    fn three_tiers() {
        let l1 = temp_file_store("l1");
        let l2 = temp_file_store("l2");
        let l3 = temp_file_store("l3");
        let data = b"deep data";
        let key = l3.store(data).unwrap();
        let tiered = TieredStore::new(
            vec![Box::new(l1), Box::new(l2), Box::new(l3)],
            WritePolicy::WriteLocal,
        );
        let result = tiered.get(&key).unwrap().unwrap();
        assert_eq!(result, data);
        assert!(tiered.tiers[0].has(&key).unwrap());
        assert!(tiered.tiers[1].has(&key).unwrap());
    }
}
