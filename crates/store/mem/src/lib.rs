//! In-memory blob store with LRU eviction and size limits.
//!
//! Useful as an L1 cache layer in a tiered store. Blobs exceeding
//! `max_blob_size` are not cached (pass-through). When total memory
//! usage exceeds `max_capacity`, the least-recently-used entries are
//! evicted.

use std::collections::HashMap;
use caci_store::Mutex;

use caci_store::{BlobStore, Bytes, Key, Result, StoreError, ZERO_KEY, hash, key_to_hex};
use caci_store::{GetRequest, HasRequest, PutRequest, DeleteRequest};
#[cfg(test)]
use caci_store::StoreRequest;

/// Configuration for the memory store.
#[derive(Debug, Clone)]
pub struct MemStoreConfig {
    /// Maximum size of a single blob that will be cached. Blobs larger
    /// than this are rejected from the cache (not an error — they just
    /// aren't stored). Set to 0 for unlimited.
    pub max_blob_size: usize,
    /// Maximum total bytes stored in the cache. When exceeded, LRU
    /// entries are evicted. Set to 0 for unlimited.
    pub max_capacity: usize,
}

impl Default for MemStoreConfig {
    fn default() -> Self {
        Self {
            max_blob_size: 1024 * 1024, // 1 MB
            max_capacity: 256 * 1024 * 1024, // 256 MB
        }
    }
}

/// An entry in the LRU cache.
struct Entry {
    data: Bytes,
    /// Position in the LRU order. Higher = more recently used.
    generation: u64,
}

/// In-memory blob store with LRU eviction.
pub struct MemStore {
    config: MemStoreConfig,
    inner: Mutex<Inner>,
}

struct Inner {
    entries: HashMap<Key, Entry>,
    total_bytes: usize,
    generation: u64,
}

impl MemStore {
    /// Create a new memory store with the given configuration.
    pub fn new(config: MemStoreConfig) -> Self {
        Self {
            config,
            inner: Mutex::new(Inner {
                entries: HashMap::new(),
                total_bytes: 0,
                generation: 0,
            }),
        }
    }

    /// Create a memory store with default configuration (1MB max blob, 256MB capacity).
    pub fn with_defaults() -> Self {
        Self::new(MemStoreConfig::default())
    }

    /// Create an unbounded memory store (no size limits).
    pub fn unbounded() -> Self {
        Self::new(MemStoreConfig {
            max_blob_size: 0,
            max_capacity: 0,
        })
    }

    /// Current number of entries in the cache.
    pub fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    /// Whether the cache is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Current total bytes stored.
    pub fn total_bytes(&self) -> usize {
        self.inner.lock().total_bytes
    }

    /// Returns true if a blob of this size would be accepted into the cache.
    fn accepts_size(&self, size: usize) -> bool {
        self.config.max_blob_size == 0 || size <= self.config.max_blob_size
    }

    /// Evict LRU entries until total_bytes is at or below the target.
    fn evict_to_fit(inner: &mut Inner, target: usize) {
        if target == 0 {
            return; // unlimited
        }
        while inner.total_bytes > target && !inner.entries.is_empty() {
            // Find the entry with the lowest generation (LRU)
            let lru_key = inner
                .entries
                .iter()
                .min_by_key(|(_, e)| e.generation)
                .map(|(k, _)| *k);

            if let Some(key) = lru_key {
                if let Some(entry) = inner.entries.remove(&key) {
                    inner.total_bytes -= entry.data.len();
                }
            }
        }
    }
}

impl BlobStore for MemStore {
    fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> {
        let mut inner = self.inner.lock();
        if !inner.entries.contains_key(req.key) {
            return Ok(None);
        }
        inner.generation += 1;
        let current_gen = inner.generation;
        // Safety: we just confirmed the key exists via contains_key above
        let entry = inner.entries.get_mut(req.key).expect("entry disappeared after contains_key");
        entry.generation = current_gen;
        Ok(Some(entry.data.clone()))
    }

    fn has(&self, req: &HasRequest) -> Result<bool> {
        Ok(self.inner.lock().entries.contains_key(req.key))
    }

    fn put(&self, req: &PutRequest) -> Result<()> {
        if *req.key == ZERO_KEY {
            return Err(StoreError::KeyMismatch {
                expected: "non-zero key".into(),
                actual: "zero key".into(),
            });
        }

        // Skip blobs that are too large for this cache
        if !self.accepts_size(req.data.len()) {
            return Ok(());
        }

        // Verify key (skip if caller already verified, e.g. from store())
        if !req.verified {
            let computed = hash(req.data);
            if computed != *req.key {
                return Err(StoreError::KeyMismatch {
                    expected: key_to_hex(req.key),
                    actual: key_to_hex(&computed),
                });
            }
        }

        let mut inner = self.inner.lock();

        // Dedup
        if inner.entries.contains_key(req.key) {
            let next_gen = inner.generation + 1;
            inner.generation = next_gen;
            // Safety: we just confirmed the key exists via contains_key above
            inner.entries.get_mut(req.key).expect("entry disappeared after contains_key").generation = next_gen;
            return Ok(());
        }

        // Evict if needed to make room
        if self.config.max_capacity > 0 {
            let needed = inner.total_bytes + req.data.len();
            if needed > self.config.max_capacity {
                Self::evict_to_fit(&mut inner, self.config.max_capacity.saturating_sub(req.data.len()));
            }
        }

        inner.generation += 1;
        let next_gen = inner.generation;
        inner.total_bytes += req.data.len();
        inner.entries.insert(*req.key, Entry {
            data: Bytes::copy_from_slice(req.data),
            generation: next_gen,
        });

        Ok(())
    }

    fn delete(&self, req: &DeleteRequest) -> Result<bool> {
        let mut inner = self.inner.lock();
        if let Some(entry) = inner.entries.remove(req.key) {
            inner.total_bytes -= entry.data.len();
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type E = Box<dyn std::error::Error>;

    #[test]
    fn put_and_get() -> std::result::Result<(), E> {
        let store = MemStore::with_defaults();
        let data = b"hello memory store";
        let key = store.store(&StoreRequest::new(data))?;

        assert!(store.has(&HasRequest::new(&key))?);
        assert_eq!(&store.get(&GetRequest::new(&key))?.unwrap()[..], &data[..]);
        assert_eq!(store.len(), 1);
        Ok(())
    }

    #[test]
    fn dedup() -> std::result::Result<(), E> {
        let store = MemStore::with_defaults();
        let data = b"duplicate";
        let key = hash(data);

        store.put(&PutRequest::new(&key, data))?;
        store.put(&PutRequest::new(&key, data))?;

        assert_eq!(store.len(), 1);
        Ok(())
    }

    #[test]
    fn delete() -> std::result::Result<(), E> {
        let store = MemStore::with_defaults();
        let data = b"delete me";
        let key = store.store(&StoreRequest::new(data))?;

        assert!(store.delete(&DeleteRequest::new(&key))?);
        assert!(!store.has(&HasRequest::new(&key))?);
        assert_eq!(store.len(), 0);
        assert_eq!(store.total_bytes(), 0);
        Ok(())
    }

    #[test]
    fn max_blob_size_skip() -> std::result::Result<(), E> {
        let store = MemStore::new(MemStoreConfig {
            max_blob_size: 10,
            max_capacity: 0,
        });

        // Small blob: accepted
        let small = b"tiny";
        let small_key = store.store(&StoreRequest::new(small))?;
        assert!(store.has(&HasRequest::new(&small_key))?);

        // Large blob: silently skipped (not an error)
        let large = vec![0u8; 100];
        let large_key = hash(&large);
        store.put(&PutRequest::new(&large_key, &large))?;
        assert!(!store.has(&HasRequest::new(&large_key))?);
        Ok(())
    }

    #[test]
    fn lru_eviction() -> std::result::Result<(), E> {
        let store = MemStore::new(MemStoreConfig {
            max_blob_size: 0, // unlimited blob size
            max_capacity: 100, // 100 bytes total
        });

        // Fill with 5 entries of 30 bytes each = 150 total, will trigger eviction
        let mut keys = Vec::new();
        for i in 0u8..5 {
            let data = vec![i; 30];
            let key = store.store(&StoreRequest::new(&data))?;
            keys.push(key);
        }

        // Some early entries should have been evicted
        assert!(store.total_bytes() <= 100);

        // The most recent entries should still be present
        let last_key = keys.last().expect("keys should not be empty");
        assert!(store.has(&HasRequest::new(last_key))?);
        Ok(())
    }

    #[test]
    fn lru_touch_on_get() -> std::result::Result<(), E> {
        let store = MemStore::new(MemStoreConfig {
            max_blob_size: 0,
            max_capacity: 80,
        });

        // Insert A (30 bytes), B (30 bytes)
        let a = vec![0xAA; 30];
        let b = vec![0xBB; 30];
        let key_a = store.store(&StoreRequest::new(&a))?;
        let _key_b = store.store(&StoreRequest::new(&b))?;

        // Touch A (makes it recently used)
        store.get(&GetRequest::new(&key_a))?;

        // Insert C (30 bytes) — should evict B (LRU), not A
        let c = vec![0xCC; 30];
        let _key_c = store.store(&StoreRequest::new(&c))?;

        assert!(store.has(&HasRequest::new(&key_a))?, "A should survive (was touched)");
        // B may or may not be evicted depending on exact capacity math,
        // but A should definitely still be there
        Ok(())
    }

    #[test]
    fn unbounded() -> std::result::Result<(), E> {
        let store = MemStore::unbounded();
        for i in 0u32..1000 {
            store.store(&StoreRequest::new(&i.to_le_bytes()))?;
        }
        assert_eq!(store.len(), 1000);
        Ok(())
    }

    #[test]
    fn key_mismatch() {
        let store = MemStore::with_defaults();
        let wrong_key = hash(b"wrong");
        let err = store.put(&PutRequest::new(&wrong_key, b"data")).unwrap_err();
        assert!(matches!(err, StoreError::KeyMismatch { .. }));
    }

    #[test]
    fn miss() -> std::result::Result<(), E> {
        let store = MemStore::with_defaults();
        let missing = hash(b"not stored");
        assert!(store.get(&GetRequest::new(&missing))?.is_none());
        assert!(!store.has(&HasRequest::new(&missing))?);
        Ok(())
    }
}
