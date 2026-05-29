//! Slab-based blob store with pinned buffer access for zero-copy I/O.
//!
//! Uses a pre-allocated mmap'd arena of fixed-size slots. Each slot holds
//! one blob at a stable virtual address. Consumers can acquire a `BufLease`
//! that pins the slot (prevents eviction) and provides a raw pointer for
//! direct I/O — no memcpy needed.
//!
//! Designed for use with ublk zero-copy, io_uring registered buffers,
//! FUSE passthrough, or any DMA-capable consumer.

mod arena;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;

use caci_store::{
    BlobStore, BlobStorePinned, BufLease, Bytes, GetRequest, HasRequest, Key,
    Mutex, PutRequest, DeleteRequest, Result, StoreError,
    hash, key_to_hex,
};
use rustc_hash::FxHashMap;

use arena::Arena;

/// Metadata for a single slot in the slab.
struct SlotMeta {
    /// The content-addressed key for the data in this slot.
    key: Key,
    /// Size of the data in bytes (may be less than slot_size).
    len: u32,
    /// Number of active leases pinning this slot. Slot cannot be evicted
    /// while refcount > 0. Wrapped in Arc so the release callback can hold a reference.
    refcount: Arc<AtomicU32>,
    /// LRU generation — higher means more recently used.
    generation: u64,
}

/// Inner state protected by a mutex.
struct Inner {
    /// Map from content key to slot index.
    index: FxHashMap<Key, u32>,
    /// Metadata for each slot.
    slots: Vec<Option<SlotMeta>>,
    /// Free slot indices.
    free: Vec<u32>,
    /// LRU generation counter.
    generation: u64,
}

/// Configuration for the slab store.
pub struct SlabStoreConfig {
    /// Size of each slot in bytes. All blobs must fit in one slot.
    pub slot_size: usize,
    /// Total number of slots.
    pub slot_count: u32,
}

impl Default for SlabStoreConfig {
    fn default() -> Self {
        Self {
            slot_size: 128 * 1024, // 128KB
            slot_count: 16384,     // 2GB total
        }
    }
}

/// A slab-based blob store with pinned zero-copy access.
pub struct SlabStore {
    arena: Arena,
    inner: Mutex<Inner>,
    slot_size: usize,
}

impl SlabStore {
    /// Create a new slab store with the given configuration.
    pub fn new(config: SlabStoreConfig) -> std::result::Result<Self, std::io::Error> {
        let arena = Arena::new(config.slot_size, config.slot_count)?;

        let mut slots = Vec::with_capacity(config.slot_count as usize);
        let mut free = Vec::with_capacity(config.slot_count as usize);
        for i in (0..config.slot_count).rev() {
            slots.push(None);
            free.push(i);
        }

        Ok(Self {
            arena,
            inner: Mutex::new(Inner {
                index: FxHashMap::default(),
                slots,
                free,
                generation: 0,
            }),
            slot_size: config.slot_size,
        })
    }

    /// Number of occupied slots.
    pub fn len(&self) -> usize {
        let inner = self.inner.lock();
        inner.index.len()
    }

    /// Whether the store is empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Evict the least recently used unpinned slot. Returns the freed slot index.
    fn evict_lru(inner: &mut Inner) -> Option<u32> {
        let mut best: Option<(u32, u64)> = None; // (slot_idx, generation)

        for (&_key, &slot_idx) in &inner.index {
            if let Some(meta) = &inner.slots[slot_idx as usize] {
                // Can't evict pinned slots
                if meta.refcount.load(Ordering::Relaxed) > 0 {
                    continue;
                }
                match best {
                    None => best = Some((slot_idx, meta.generation)),
                    Some((_, best_gen)) if meta.generation < best_gen => {
                        best = Some((slot_idx, meta.generation));
                    }
                    _ => {}
                }
            }
        }

        if let Some((slot_idx, _)) = best {
            // Remove from index
            if let Some(meta) = &inner.slots[slot_idx as usize] {
                inner.index.remove(&meta.key);
            }
            inner.slots[slot_idx as usize] = None;
            inner.free.push(slot_idx);
            Some(slot_idx)
        } else {
            None
        }
    }

    /// Acquire a free slot, evicting LRU if necessary.
    fn alloc_slot(inner: &mut Inner) -> Option<u32> {
        if let Some(idx) = inner.free.pop() {
            return Some(idx);
        }
        // Evict LRU to free a slot
        Self::evict_lru(inner)
    }
}

impl BlobStore for SlabStore {
    fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> {
        let inner = self.inner.lock();
        let slot_idx = match inner.index.get(req.key) {
            Some(&idx) => idx,
            None => return Ok(None),
        };
        let meta = inner.slots[slot_idx as usize].as_ref().unwrap();
        let data = self.arena.slot_slice(slot_idx, meta.len as usize);
        Ok(Some(Bytes::copy_from_slice(data)))
    }

    fn has(&self, req: &HasRequest) -> Result<bool> {
        Ok(self.inner.lock().index.contains_key(req.key))
    }

    fn put(&self, req: &PutRequest) -> Result<()> {
        if req.data.len() > self.slot_size {
            return Err(StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("blob size {} exceeds slot size {}", req.data.len(), self.slot_size),
            )));
        }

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
        if inner.index.contains_key(req.key) {
            // Touch LRU
            let slot_idx = inner.index[req.key];
            inner.generation += 1;
            let new_gen = inner.generation;
            if let Some(meta) = inner.slots[slot_idx as usize].as_mut() {
                meta.generation = new_gen;
            }
            return Ok(());
        }

        // Allocate slot
        let slot_idx = match Self::alloc_slot(&mut inner) {
            Some(idx) => idx,
            None => return Err(StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::OutOfMemory,
                "all slots pinned, cannot evict",
            ))),
        };

        // Copy data into arena slot
        let slot = self.arena.slot_mut(slot_idx, self.slot_size);
        slot[..req.data.len()].copy_from_slice(req.data);

        inner.generation += 1;
        inner.slots[slot_idx as usize] = Some(SlotMeta {
            key: *req.key,
            len: req.data.len() as u32,
            refcount: Arc::new(AtomicU32::new(0)),
            generation: inner.generation,
        });
        inner.index.insert(*req.key, slot_idx);

        Ok(())
    }

    fn delete(&self, req: &DeleteRequest) -> Result<bool> {
        let mut inner = self.inner.lock();
        if let Some(slot_idx) = inner.index.remove(req.key) {
            if let Some(meta) = &inner.slots[slot_idx as usize] {
                if meta.refcount.load(Ordering::Relaxed) > 0 {
                    // Can't delete pinned slot — put it back
                    inner.index.insert(*req.key, slot_idx);
                    return Ok(false);
                }
            }
            inner.slots[slot_idx as usize] = None;
            inner.free.push(slot_idx);
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

impl BlobStorePinned for SlabStore {
    fn get_pinned(&self, req: &GetRequest) -> Result<Option<BufLease>> {
        let inner = self.inner.lock();
        let slot_idx = match inner.index.get(req.key) {
            Some(&idx) => idx,
            None => return Ok(None),
        };

        let meta = inner.slots[slot_idx as usize].as_ref().unwrap();
        let len = meta.len as usize;

        // Increment refcount to pin
        meta.refcount.fetch_add(1, Ordering::Relaxed);

        let ptr = self.arena.slot_ptr(slot_idx);
        let refcount = meta.refcount.clone(); // Arc clone — no heap alloc

        let lease = unsafe {
            BufLease::new(ptr, len, refcount)
        };

        Ok(Some(lease))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::StoreRequest;

    type E = Box<dyn std::error::Error>;

    fn store() -> SlabStore {
        SlabStore::new(SlabStoreConfig {
            slot_size: 4096,
            slot_count: 16,
        }).unwrap()
    }

    #[test]
    fn put_and_get() -> std::result::Result<(), E> {
        let s = store();
        let data = b"hello slab store";
        let key = s.store(&StoreRequest::new(data))?;
        let got = s.get(&GetRequest::new(&key))?.unwrap();
        assert_eq!(&got[..], data);
        Ok(())
    }

    #[test]
    fn dedup() -> std::result::Result<(), E> {
        let s = store();
        let data = b"dedup test";
        let key = s.store(&StoreRequest::new(data))?;
        s.store(&StoreRequest::new(data))?;
        assert_eq!(s.len(), 1);
        assert!(s.has(&HasRequest::new(&key))?);
        Ok(())
    }

    #[test]
    fn pinned_access() -> std::result::Result<(), E> {
        let s = store();
        let data = b"pinned data";
        let key = s.store(&StoreRequest::new(data))?;

        let lease = s.get_pinned(&GetRequest::new(&key))?.unwrap();
        assert_eq!(&lease[..data.len()], data);

        // Pointer should be stable
        let ptr1 = lease.as_ptr();
        drop(lease);

        let lease2 = s.get_pinned(&GetRequest::new(&key))?.unwrap();
        let ptr2 = lease2.as_ptr();
        assert_eq!(ptr1, ptr2, "pointer should be stable across leases");
        Ok(())
    }

    #[test]
    fn eviction_respects_pins() -> std::result::Result<(), E> {
        let s = SlabStore::new(SlabStoreConfig {
            slot_size: 64,
            slot_count: 2,
        })?;

        let key1 = s.store(&StoreRequest::new(b"first"))?;
        let key2 = s.store(&StoreRequest::new(b"second"))?;

        // Pin key1
        let _lease = s.get_pinned(&GetRequest::new(&key1))?.unwrap();

        // Fill store — should evict key2 (unpinned), not key1 (pinned)
        let key3 = s.store(&StoreRequest::new(b"third"))?;
        assert!(s.has(&HasRequest::new(&key1))?, "pinned key1 should survive");
        assert!(!s.has(&HasRequest::new(&key2))?, "unpinned key2 should be evicted");
        assert!(s.has(&HasRequest::new(&key3))?);
        Ok(())
    }

    #[test]
    fn delete() -> std::result::Result<(), E> {
        let s = store();
        let key = s.store(&StoreRequest::new(b"delete me"))?;
        assert!(s.delete(&DeleteRequest::new(&key))?);
        assert!(!s.has(&HasRequest::new(&key))?);
        Ok(())
    }

    #[test]
    fn delete_pinned_fails() -> std::result::Result<(), E> {
        let s = store();
        let key = s.store(&StoreRequest::new(b"pinned"))?;
        let _lease = s.get_pinned(&GetRequest::new(&key))?.unwrap();
        assert!(!s.delete(&DeleteRequest::new(&key))?, "should not delete pinned slot");
        assert!(s.has(&HasRequest::new(&key))?);
        Ok(())
    }
}
