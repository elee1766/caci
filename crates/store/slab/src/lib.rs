//! Slab-based blob store with pinned buffer access for zero-copy I/O.
//!
//! Uses pre-allocated mmap'd arenas of fixed-size slots organized by size class.
//! Small blobs go to small-slot arenas, chunks go to chunk-sized arenas,
//! oversized blobs fall back to heap allocation. All entries share a single
//! index for O(1) lookup regardless of where the data lives.
//!
//! Supports `BlobStorePinned` for slab entries — the returned `BufLease` holds
//! a stable pointer into the mmap'd arena. Heap entries cannot be pinned.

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

// ---------------------------------------------------------------------------
// Types
// ---------------------------------------------------------------------------

/// Where a blob's data lives.
enum Location {
    /// In a slab arena: (arena index, slot index, data length).
    Slab {
        arena_idx: usize,
        slot_idx: u32,
        len: u32,
        refcount: Option<Arc<AtomicU32>>,
    },
    /// On the heap (oversized or slab overflow).
    Heap(Bytes),
}

/// Metadata stored in the index for each blob.
struct Entry {
    location: Location,
    /// LRU generation — higher means more recently used.
    generation: u64,
}

impl Entry {
    fn is_pinned(&self) -> bool {
        match &self.location {
            Location::Slab { refcount: Some(rc), .. } => rc.load(Ordering::Relaxed) > 0,
            _ => false,
        }
    }

    fn slab_slot(&self) -> Option<(usize, u32)> {
        match &self.location {
            Location::Slab { arena_idx, slot_idx, .. } => Some((*arena_idx, *slot_idx)),
            _ => None,
        }
    }
}

/// A size class — one arena with fixed-size slots.
struct SizeClass {
    arena: Arena,
    slot_size: usize,
    free: Vec<u32>,
}

impl SizeClass {
    fn new(slot_size: usize, slot_count: u32) -> std::result::Result<Self, std::io::Error> {
        let arena = Arena::new(slot_size, slot_count)?;
        let free = (0..slot_count).rev().collect();
        Ok(Self { arena, slot_size, free })
    }

    fn alloc(&mut self) -> Option<u32> {
        self.free.pop()
    }

    fn dealloc(&mut self, slot_idx: u32) {
        self.free.push(slot_idx);
    }
}

/// Inner state protected by mutex.
struct Inner {
    index: FxHashMap<Key, Entry>,
    generation: u64,
}

// ---------------------------------------------------------------------------
// Configuration
// ---------------------------------------------------------------------------

/// Configuration for a single size class.
pub struct SizeClassConfig {
    /// Slot size in bytes. Blobs up to this size can use this class.
    pub slot_size: usize,
    /// Number of slots in this arena.
    pub slot_count: u32,
}

/// Configuration for the slab store.
pub struct SlabStoreConfig {
    /// Size classes, ordered by slot_size ascending.
    pub classes: Vec<SizeClassConfig>,
}

impl SlabStoreConfig {
    /// Single size class (backwards compatible).
    pub fn single(slot_size: usize, slot_count: u32) -> Self {
        Self {
            classes: vec![SizeClassConfig { slot_size, slot_count }],
        }
    }

    /// Two size classes: small metadata + chunk-sized data.
    pub fn two_class(
        small_size: usize, small_count: u32,
        chunk_size: usize, chunk_count: u32,
    ) -> Self {
        Self {
            classes: vec![
                SizeClassConfig { slot_size: small_size, slot_count: small_count },
                SizeClassConfig { slot_size: chunk_size, slot_count: chunk_count },
            ],
        }
    }
}

// ---------------------------------------------------------------------------
// SlabStore
// ---------------------------------------------------------------------------

/// A blob store with mmap'd slab arenas and heap overflow.
///
/// All entries are indexed by a single HashMap for O(1) lookup.
/// Slab entries support pinned zero-copy access via `BlobStorePinned`.
pub struct SlabStore {
    classes: Mutex<Vec<SizeClass>>,
    /// Sorted list of (slot_size, class_index) for fast size-class selection.
    class_sizes: Vec<(usize, usize)>,
    inner: Mutex<Inner>,
}

impl SlabStore {
    pub fn new(config: SlabStoreConfig) -> std::result::Result<Self, std::io::Error> {
        let mut classes = Vec::with_capacity(config.classes.len());
        let mut class_sizes = Vec::with_capacity(config.classes.len());

        for (i, cfg) in config.classes.iter().enumerate() {
            classes.push(SizeClass::new(cfg.slot_size, cfg.slot_count)?);
            class_sizes.push((cfg.slot_size, i));
        }
        class_sizes.sort_by_key(|(size, _)| *size);

        Ok(Self {
            classes: Mutex::new(classes),
            class_sizes,
            inner: Mutex::new(Inner {
                index: FxHashMap::default(),
                generation: 0,
            }),
        })
    }

    /// Number of stored blobs.
    pub fn len(&self) -> usize {
        self.inner.lock().index.len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Find the smallest size class that fits `data_len`.
    fn class_for_size(&self, data_len: usize) -> Option<usize> {
        for &(slot_size, class_idx) in &self.class_sizes {
            if data_len <= slot_size {
                return Some(class_idx);
            }
        }
        None
    }

    /// Evict the LRU unpinned slab entry. Returns true if something was evicted.
    fn evict_lru(inner: &mut Inner, classes: &mut [SizeClass]) -> bool {
        let mut best: Option<(Key, u64)> = None;

        for (key, entry) in inner.index.iter() {
            if entry.is_pinned() { continue; }
            if entry.slab_slot().is_none() { continue; } // don't evict heap entries via LRU
            match best {
                None => best = Some((*key, entry.generation)),
                Some((_, best_gen)) if entry.generation < best_gen => {
                    best = Some((*key, entry.generation));
                }
                _ => {}
            }
        }

        if let Some((key, _)) = best {
            if let Some(entry) = inner.index.remove(&key) {
                if let Location::Slab { arena_idx, slot_idx, .. } = entry.location {
                    classes[arena_idx].dealloc(slot_idx);
                }
                return true;
            }
        }
        false
    }
}

impl BlobStore for SlabStore {
    fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> {
        let inner = self.inner.lock();
        let entry = match inner.index.get(req.key) {
            Some(e) => e,
            None => return Ok(None),
        };
        match &entry.location {
            Location::Slab { arena_idx, slot_idx, len, .. } => {
                let classes = self.classes.lock();
                let data = classes[*arena_idx].arena.slot_slice(*slot_idx, *len as usize);
                Ok(Some(Bytes::copy_from_slice(data)))
            }
            Location::Heap(data) => Ok(Some(data.clone())),
        }
    }

    fn has(&self, req: &HasRequest) -> Result<bool> {
        Ok(self.inner.lock().index.contains_key(req.key))
    }

    fn put(&self, req: &PutRequest) -> Result<()> {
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

        // Dedup — single lookup
        if inner.index.contains_key(req.key) {
            inner.generation += 1;
            let new_gen = inner.generation;
            inner.index.get_mut(req.key).unwrap().generation = new_gen;
            return Ok(());
        }

        inner.generation += 1;
        let generation = inner.generation;

        // Try to allocate a slab slot
        if let Some(class_idx) = self.class_for_size(req.data.len()) {
            let mut classes = self.classes.lock();

            // Try alloc, evict LRU if needed
            let slot_idx = if let Some(idx) = classes[class_idx].alloc() {
                idx
            } else if Self::evict_lru(&mut inner, &mut classes) {
                // Retry after eviction
                classes[class_idx].alloc().unwrap_or_else(|| {
                    // All slots still occupied (pinned) — fall through to heap
                    u32::MAX
                })
            } else {
                u32::MAX
            };

            if slot_idx != u32::MAX {
                let slot = classes[class_idx].arena.slot_mut(slot_idx, req.data.len());
                slot.copy_from_slice(req.data);

                inner.index.insert(*req.key, Entry {
                    location: Location::Slab {
                        arena_idx: class_idx,
                        slot_idx,
                        len: req.data.len() as u32,
                        refcount: None,
                    },
                    generation,
                });
                return Ok(());
            }
        }

        // Heap fallback — either no matching size class or slabs full
        inner.index.insert(*req.key, Entry {
            location: Location::Heap(Bytes::copy_from_slice(req.data)),
            generation,
        });
        Ok(())
    }

    fn delete(&self, req: &DeleteRequest) -> Result<bool> {
        let mut inner = self.inner.lock();
        if let Some(entry) = inner.index.get(req.key) {
            if entry.is_pinned() {
                return Ok(false);
            }
        }
        if let Some(entry) = inner.index.remove(req.key) {
            if let Location::Slab { arena_idx, slot_idx, .. } = entry.location {
                self.classes.lock()[arena_idx].dealloc(slot_idx);
            }
            Ok(true)
        } else {
            Ok(false)
        }
    }
}

impl BlobStorePinned for SlabStore {
    fn get_pinned(&self, req: &GetRequest) -> Result<Option<BufLease>> {
        let mut inner = self.inner.lock();
        let entry = match inner.index.get_mut(req.key) {
            Some(e) => e,
            None => return Ok(None),
        };

        match &mut entry.location {
            Location::Slab { arena_idx, slot_idx, len, refcount } => {
                let rc = refcount
                    .get_or_insert_with(|| Arc::new(AtomicU32::new(0)))
                    .clone();
                rc.fetch_add(1, Ordering::Relaxed);

                let classes = self.classes.lock();
                let ptr = classes[*arena_idx].arena.slot_ptr(*slot_idx);
                let data_len = *len as usize;

                let lease = unsafe { BufLease::new(ptr, data_len, rc) };
                Ok(Some(lease))
            }
            Location::Heap(_) => {
                // Heap entries can't be pinned — pointer isn't stable
                Ok(None)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::StoreRequest;

    type E = Box<dyn std::error::Error>;

    fn store() -> SlabStore {
        SlabStore::new(SlabStoreConfig::single(4096, 16)).unwrap()
    }

    fn two_class_store() -> SlabStore {
        SlabStore::new(SlabStoreConfig::two_class(
            256, 64,      // small: 256B slots x 64
            131072, 16,   // large: 128KB slots x 16
        )).unwrap()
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

        let ptr1 = lease.as_ptr();
        drop(lease);

        let lease2 = s.get_pinned(&GetRequest::new(&key))?.unwrap();
        let ptr2 = lease2.as_ptr();
        assert_eq!(ptr1, ptr2, "pointer should be stable across leases");
        Ok(())
    }

    #[test]
    fn eviction_respects_pins() -> std::result::Result<(), E> {
        let s = SlabStore::new(SlabStoreConfig::single(64, 2))?;

        let key1 = s.store(&StoreRequest::new(b"first"))?;
        let key2 = s.store(&StoreRequest::new(b"second"))?;

        let _lease = s.get_pinned(&GetRequest::new(&key1))?.unwrap();

        let key3 = s.store(&StoreRequest::new(b"third"))?;
        assert!(s.has(&HasRequest::new(&key1))?, "pinned key1 should survive");
        assert!(!s.has(&HasRequest::new(&key2))?, "unpinned key2 should be evicted");
        assert!(s.has(&HasRequest::new(&key3))?);
        Ok(())
    }

    #[test]
    fn heap_overflow() -> std::result::Result<(), E> {
        let s = SlabStore::new(SlabStoreConfig::single(64, 2))?;

        // Fill slab
        let k1 = s.store(&StoreRequest::new(b"one"))?;
        let k2 = s.store(&StoreRequest::new(b"two"))?;
        let _l1 = s.get_pinned(&GetRequest::new(&k1))?;
        let _l2 = s.get_pinned(&GetRequest::new(&k2))?;

        // Both pinned, slab full — should overflow to heap
        let k3 = s.store(&StoreRequest::new(b"three"))?;
        assert!(s.has(&HasRequest::new(&k3))?);
        let got = s.get(&GetRequest::new(&k3))?.unwrap();
        assert_eq!(&got[..], b"three");

        // Heap entries can't be pinned
        assert!(s.get_pinned(&GetRequest::new(&k3))?.is_none());
        Ok(())
    }

    #[test]
    fn oversized_goes_to_heap() -> std::result::Result<(), E> {
        let s = SlabStore::new(SlabStoreConfig::single(64, 16))?;
        let big = vec![0xAA; 128]; // bigger than 64-byte slots
        let key = s.store(&StoreRequest::new(&big))?;
        let got = s.get(&GetRequest::new(&key))?.unwrap();
        assert_eq!(&got[..], &big[..]);
        // Can't pin heap entries
        assert!(s.get_pinned(&GetRequest::new(&key))?.is_none());
        Ok(())
    }

    #[test]
    fn two_size_classes() -> std::result::Result<(), E> {
        let s = two_class_store();

        // Small blob → small slab
        let small_key = s.store(&StoreRequest::new(b"tiny"))?;
        assert!(s.get_pinned(&GetRequest::new(&small_key))?.is_some());

        // Large blob → large slab
        let big = vec![0xBB; 65536];
        let big_key = s.store(&StoreRequest::new(&big))?;
        assert!(s.get_pinned(&GetRequest::new(&big_key))?.is_some());

        // Both retrievable from single index
        assert!(s.has(&HasRequest::new(&small_key))?);
        assert!(s.has(&HasRequest::new(&big_key))?);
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

    #[test]
    fn various_sizes() -> std::result::Result<(), E> {
        let s = two_class_store();
        for size in [1, 16, 64, 128, 255, 256, 1024, 4096, 65536, 131072] {
            let data: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();
            let key = s.store(&StoreRequest::new(&data))?;
            let got = s.get(&GetRequest::new(&key))?.ok_or("missing")?;
            assert_eq!(&got[..], &data[..], "roundtrip failed for size={size}");
        }
        Ok(())
    }
}
