//! PackManager — manages pack lifecycle, indexing, and tiered backends.
//!
//! This is the core pack engine. It owns:
//! - Active writer(s) for appending new blobs
//! - Sealed pack index (in-memory HashMap for O(1) lookup)
//! - Bloom filter for fast negative lookups
//! - Backend(s) for storing/retrieving pack files
//! - Pack lifecycle: create → append → seal → persist
//!
//! `PackStore` is a thin `BlobStore` wrapper around this.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use arc_swap::ArcSwapOption;
use hashbrown::HashMap;

use caci_store::{Bytes, Key, Mutex};

use super::backend::{MmapPack, PackBackend};
use super::bloom::BloomFilter;
use super::format;
use super::writer::{IdentityBuildHasher, PackWriter, SealedPack};

pub const DEFAULT_PACK_TARGET_SIZE: usize = 512 * 1024 * 1024;

/// Compact location record: pack ID index + offset + length.
#[derive(Clone, Copy)]
struct BlobLoc {
    /// Index into the sealed packs vec.
    pack_idx: u32,
    offset: u64,
    length: u32,
}

/// A sealed pack loaded into memory.
struct LoadedPack {
    pack_id: String,
    mmap: Option<MmapPack>,
}

/// Configuration for the PackManager.
pub struct PackManagerConfig {
    /// Target pack size before sealing.
    pub target_size: usize,
    /// Expected number of keys for Bloom filter sizing.
    pub bloom_capacity: usize,
}

impl Default for PackManagerConfig {
    fn default() -> Self {
        Self {
            target_size: DEFAULT_PACK_TARGET_SIZE,
            bloom_capacity: 1_000_000,
        }
    }
}

/// The core pack management engine.
pub struct PackManager {
    /// Primary backend for reads/writes. For tiered setups, use CachedBackend.
    backend: Box<dyn PackBackend>,
    /// Active writer — lock-free swap for concurrent access.
    active: ArcSwapOption<PackWriter>,
    /// Lock-free Bloom filter for dedup. Covers all keys (active + sealed).
    bloom: BloomFilter,
    /// Global key → location index. Single HashMap lookup for any blob.
    index: Mutex<HashMap<Key, BlobLoc, IdentityBuildHasher>>,
    /// Sealed packs with mmap'd data.
    sealed: Mutex<Vec<LoadedPack>>,
    target_size: usize,
    next_pack_id: AtomicU64,
    create_lock: Mutex<()>,
}

impl PackManager {
    pub fn new(
        backend: Box<dyn PackBackend>,
        config: PackManagerConfig,
    ) -> std::io::Result<Self> {
        let target = if config.target_size == 0 {
            DEFAULT_PACK_TARGET_SIZE
        } else {
            config.target_size
        };
        let mgr = Self {
            backend,
            active: ArcSwapOption::new(None),
            bloom: BloomFilter::new(config.bloom_capacity),
            index: Mutex::new(HashMap::with_hasher(IdentityBuildHasher)),
            sealed: Mutex::new(Vec::new()),
            target_size: target,
            next_pack_id: AtomicU64::new(0),
            create_lock: Mutex::new(()),
        };
        mgr.load_existing_packs()?;
        Ok(mgr)
    }

    // -----------------------------------------------------------------------
    // Read operations
    // -----------------------------------------------------------------------

    /// Check if a key exists. Lock-free Bloom filter check.
    #[inline]
    pub fn has(&self, key: &Key) -> bool {
        self.bloom.maybe_contains(key)
    }

    /// Get a blob by key. Returns the raw data bytes.
    pub fn get(&self, key: &Key) -> std::io::Result<Option<Bytes>> {
        if !self.bloom.maybe_contains(key) {
            return Ok(None);
        }

        // Check active writer
        {
            let guard = self.active.load();
            if let Some(ref writer) = *guard {
                if writer.contains(key) {
                    let pack_id = writer.pack_id().to_string();
                    let entries = writer.entries_snapshot();
                    if let Some(entry) = entries.iter().find(|e| &e.key == key) {
                        return self.read_from_backend(&pack_id, entry.offset, entry.length, key)
                            .map(|opt| opt.map(Bytes::from));
                    }
                }
            }
        }

        // Check sealed packs via global index
        let loc = {
            let idx = self.index.lock();
            idx.get(key).copied()
        };

        if let Some(loc) = loc {
            let sealed = self.sealed.lock();
            if let Some(pack) = sealed.get(loc.pack_idx as usize) {
                // Try mmap read first
                if let Some(ref mmap) = pack.mmap {
                    let entry_data = mmap.read_range(
                        loc.offset,
                        format::PACK_ENTRY_HEADER_SIZE as u32 + loc.length,
                    );
                    if let Some(entry_data) = entry_data {
                        if let Some((found_key, data)) = format::read_pack_entry(entry_data, 0, loc.length) {
                            if &found_key == key {
                                return Ok(Some(Bytes::copy_from_slice(data)));
                            }
                        }
                    }
                }
                // Fallback to backend read
                let pack_id = pack.pack_id.clone();
                drop(sealed);
                return self.read_from_backend(&pack_id, loc.offset, loc.length, key)
                    .map(|opt| opt.map(Bytes::from));
            }
        }

        Ok(None)
    }

    // -----------------------------------------------------------------------
    // Write operations
    // -----------------------------------------------------------------------

    /// Append a blob. Lock-free on the hot path.
    /// Returns Ok(true) if the active pack should be sealed.
    pub fn put(&self, key: &Key, data: &[u8]) -> std::io::Result<bool> {
        // Lock-free dedup
        if self.bloom.maybe_contains(key) {
            return Ok(false);
        }

        let writer = self.get_or_create_writer()?;
        let should_seal = writer.append(key, data)?;
        drop(writer);

        self.bloom.insert(key);
        Ok(should_seal)
    }

    /// Seal the active pack, persist index + filter, load for reads.
    pub fn seal(&self) -> std::io::Result<Option<SealedInfo>> {
        let _lock = self.create_lock.lock();
        let old = self.active.swap(None);
        let writer = match old {
            Some(w) if !w.is_empty() => w,
            other => {
                if let Some(w) = other {
                    self.active.store(Some(w));
                }
                return Ok(None);
            }
        };
        drop(_lock);

        // Wait for in-flight appends
        let mut arc = writer;
        let writer = loop {
            match Arc::try_unwrap(arc) {
                Ok(w) => break w,
                Err(a) => {
                    std::hint::spin_loop();
                    arc = a;
                }
            }
        };

        let sealed = writer.seal();

        // Persist index + filter (pack data already written to local file)
        self.backend.write_file(
            &format!("{}.idx", sealed.pack_id),
            &sealed.index_data,
        )?;
        self.backend.write_file(
            &format!("{}.filter", sealed.pack_id),
            &sealed.filter_data,
        )?;

        // Push pack data to remote if backend supports it (e.g., CachedBackend → S3)
        self.backend.on_pack_sealed(&sealed.pack_id)?;

        // Load into memory for reads
        let pack_idx = self.load_sealed_pack(&sealed)?;

        let info = SealedInfo {
            pack_id: sealed.pack_id,
            entry_count: sealed.entry_count,
            pack_size: sealed.pack_size,
            pack_idx,
        };

        Ok(Some(info))
    }

    /// Sync all data to durable storage.
    pub fn sync(&self) -> std::io::Result<()> {
        // Seal active pack if non-empty
        self.seal()?;
        Ok(())
    }

    // -----------------------------------------------------------------------
    // Pack listing and stats
    // -----------------------------------------------------------------------

    /// Number of known keys.
    pub fn key_count(&self) -> usize {
        self.index.lock().len()
    }

    /// Number of sealed packs.
    pub fn pack_count(&self) -> usize {
        self.sealed.lock().len()
    }

    /// List all pack IDs.
    pub fn pack_ids(&self) -> Vec<String> {
        self.sealed.lock().iter().map(|p| p.pack_id.clone()).collect()
    }

    // -----------------------------------------------------------------------
    // Internal
    // -----------------------------------------------------------------------

    fn get_or_create_writer(&self) -> std::io::Result<Arc<PackWriter>> {
        if let Some(writer) = self.active.load_full() {
            return Ok(writer);
        }
        let _lock = self.create_lock.lock();
        if let Some(writer) = self.active.load_full() {
            return Ok(writer);
        }
        let id = self.next_pack_id.fetch_add(1, Ordering::Relaxed) + 1;
        let pack_id = format!("{id:016x}");
        let file = self.backend.open_pack(&pack_id)?;
        let writer = Arc::new(PackWriter::new(file, pack_id, self.target_size)?);
        self.active.store(Some(writer.clone()));
        Ok(writer)
    }

    fn read_from_backend(
        &self,
        pack_id: &str,
        offset: u64,
        length: u32,
        key: &Key,
    ) -> std::io::Result<Option<Vec<u8>>> {
        let entry_data = self.backend.read_range(
            pack_id,
            offset,
            format::PACK_ENTRY_HEADER_SIZE as u32 + length,
        )?;
        match format::read_pack_entry(&entry_data, 0, length) {
            Some((found_key, data)) if &found_key == key => Ok(Some(data.to_vec())),
            _ => Ok(None),
        }
    }

    fn load_sealed_pack(&self, sealed: &SealedPack) -> std::io::Result<u32> {
        let mmap = self.backend.mmap_pack(&sealed.pack_id).ok();

        // Parse index into the global key→location map
        let count = format::validate_index_header(&sealed.index_data).unwrap_or(0) as usize;
        let entries_start = format::INDEX_HEADER_SIZE + format::INDEX_HASH_TABLE_SIZE;

        let mut packs = self.sealed.lock();
        let pack_idx = packs.len() as u32;
        packs.push(LoadedPack {
            pack_id: sealed.pack_id.clone(),
            mmap,
        });
        drop(packs);

        let mut index = self.index.lock();
        for i in 0..count {
            let off = entries_start + i * format::INDEX_ENTRY_SIZE;
            if off + format::INDEX_ENTRY_SIZE <= sealed.index_data.len() {
                let mut key = [0u8; 32];
                key.copy_from_slice(&sealed.index_data[off..off + 32]);
                let offset = u64::from_le_bytes(sealed.index_data[off + 32..off + 40].try_into().unwrap());
                let length = u32::from_le_bytes(sealed.index_data[off + 40..off + 44].try_into().unwrap());
                index.insert(key, BlobLoc { pack_idx, offset, length });
                self.bloom.insert(&key);
            }
        }

        Ok(pack_idx)
    }

    fn load_existing_packs(&self) -> std::io::Result<()> {
        let pack_ids = match self.backend.list_pack_ids() {
            Ok(ids) => ids,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        for id_hex in &pack_ids {
            let index_data = match self.backend.read_file(&format!("{id_hex}.idx")) {
                Ok(d) => d,
                Err(_) => continue,
            };
            if format::validate_index_header(&index_data).is_err() {
                continue;
            }
            // Create a minimal SealedPack for loading
            let filter_data = self.backend
                .read_file(&format!("{id_hex}.filter"))
                .unwrap_or_default();
            let sealed = SealedPack {
                index_data,
                filter_data,
                pack_id: id_hex.clone(),
                entry_count: 0,
                pack_size: 0,
            };
            self.load_sealed_pack(&sealed)?;
        }
        Ok(())
    }
}

/// Info about a sealed pack.
pub struct SealedInfo {
    pub pack_id: String,
    pub entry_count: usize,
    pub pack_size: u64,
    pub pack_idx: u32,
}
