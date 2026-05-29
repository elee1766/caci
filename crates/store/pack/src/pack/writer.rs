//! Pack writer — appends blob entries directly to a pack file via pwrite.
//!
//! No in-memory buffer — writes go straight to the kernel page cache.
//! The writer tracks entries (key, offset, length) for building the index on seal.

use core::hash::{BuildHasher, Hasher};
use hashbrown::HashSet;
use caci_store::{Key, hash as blake3_hash};
use super::backend::PackFile;
use super::format::{self, IndexEntry, PACK_HEADER_SIZE, PACK_ENTRY_HEADER_SIZE};
use super::index::PackFilter;

/// A hasher that uses BLAKE3 key bytes directly — zero cost since
/// our keys are already uniformly distributed hashes.
#[derive(Default)]
pub struct IdentityHasher(u64);

impl Hasher for IdentityHasher {
    fn write(&mut self, bytes: &[u8]) {
        if bytes.len() >= 8 {
            self.0 = u64::from_le_bytes(bytes[..8].try_into().unwrap());
        } else {
            let mut buf = [0u8; 8];
            buf[..bytes.len()].copy_from_slice(bytes);
            self.0 = u64::from_le_bytes(buf);
        }
    }
    fn finish(&self) -> u64 {
        self.0
    }
}

#[derive(Default, Clone)]
pub struct IdentityBuildHasher;

impl BuildHasher for IdentityBuildHasher {
    type Hasher = IdentityHasher;
    fn build_hasher(&self) -> Self::Hasher {
        IdentityHasher(0)
    }
}

pub type KeySet = HashSet<Key, IdentityBuildHasher>;

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;
use caci_store::Mutex;

/// Maximum entries per pack. Pre-allocated at writer creation.
/// 512MB / 36B min entry = ~14M entries max. 256K is plenty for typical use.
const MAX_ENTRIES: usize = 256 * 1024;

/// A pack being written to via direct file I/O.
/// The file handle and offset are shared — multiple threads can
/// reserve offsets atomically and pwrite concurrently.
pub struct PackWriter {
    file: Arc<dyn PackFile>,
    /// Atomic write offset — threads do fetch_add to reserve space.
    offset: AtomicU64,
    /// Pre-allocated entry array. Atomic counter tracks how many are filled.
    entries: Box<[std::cell::UnsafeCell<IndexEntry>]>,
    entry_count: AtomicU32,
    /// Bloom filter for O(1) contains() — lock-free.
    key_bloom: super::bloom::BloomFilter,
    target_size: usize,
    pack_id: String,
}

// Safety: entries are written once per slot (unique index from atomic counter),
// read only after all writes complete (during seal). No concurrent read/write
// on the same slot.
unsafe impl Send for PackWriter {}
unsafe impl Sync for PackWriter {}

/// The result of sealing a pack.
pub struct SealedPack {
    pub index_data: Vec<u8>,
    pub filter_data: Vec<u8>,
    pub pack_id: String,
    pub entry_count: usize,
    pub pack_size: u64,
}

impl PackWriter {
    /// Create a new writer backed by a file. Writes the pack header immediately.
    pub fn new(
        file: Box<dyn PackFile>,
        pack_id: String,
        target_size: usize,
    ) -> std::io::Result<Self> {
        let mut header = Vec::new();
        format::write_pack_header(&mut header);
        file.write_at(0, &header)?;

        let file: Arc<dyn PackFile> = Arc::from(file);

        // Pre-allocate entry slots
        let entries: Vec<std::cell::UnsafeCell<IndexEntry>> = (0..MAX_ENTRIES)
            .map(|_| std::cell::UnsafeCell::new(IndexEntry {
                key: [0; 32],
                offset: 0,
                length: 0,
            }))
            .collect();

        Ok(Self {
            file,
            offset: AtomicU64::new(PACK_HEADER_SIZE as u64),
            entries: entries.into_boxed_slice(),
            entry_count: AtomicU32::new(0),
            key_bloom: super::bloom::BloomFilter::new(MAX_ENTRIES),
            target_size,
            pack_id,
        })
    }

    pub fn size(&self) -> u64 {
        self.offset.load(Ordering::Relaxed)
    }

    pub fn should_seal(&self) -> bool {
        self.size() as usize >= self.target_size
    }

    pub fn entry_count(&self) -> usize {
        self.entry_count.load(Ordering::Relaxed) as usize
    }

    pub fn is_empty(&self) -> bool {
        self.entry_count() == 0
    }

    /// Append a blob. Entirely lock-free:
    /// 1. Atomic offset reservation
    /// 2. pwritev at reserved offset
    /// 3. Atomic entry slot reservation + write
    /// 4. Bloom filter insert
    pub fn append(&self, key: &Key, data: &[u8]) -> std::io::Result<bool> {
        let total = PACK_ENTRY_HEADER_SIZE + data.len();

        // 1. Reserve file offset — atomic
        let entry_offset = self.offset.fetch_add(total as u64, Ordering::Relaxed);

        // 2. Write to file — lock-free, concurrent pwritev at different offsets
        let mut header = [0u8; PACK_ENTRY_HEADER_SIZE];
        header[..32].copy_from_slice(key);
        header[32..36].copy_from_slice(&(data.len() as u32).to_le_bytes());

        if total <= 4096 {
            let mut buf = [0u8; 4096];
            buf[..PACK_ENTRY_HEADER_SIZE].copy_from_slice(&header);
            buf[PACK_ENTRY_HEADER_SIZE..total].copy_from_slice(data);
            self.file.write_at(entry_offset, &buf[..total])?;
        } else {
            self.file.write_vectored_at(entry_offset, &[&header, data])?;
        }

        // 3. Reserve entry slot — atomic
        let slot = self.entry_count.fetch_add(1, Ordering::Relaxed) as usize;
        if slot < MAX_ENTRIES {
            // Safety: each slot is written exactly once (unique index from atomic counter)
            unsafe {
                let entry = &mut *self.entries[slot].get();
                entry.key = *key;
                entry.offset = entry_offset;
                entry.length = data.len() as u32;
            }
        }

        // 4. Bloom filter — lock-free atomic ORs
        self.key_bloom.insert(key);

        Ok(self.should_seal())
    }

    /// O(1) lock-free membership check via Bloom filter.
    pub fn contains(&self, key: &Key) -> bool {
        self.key_bloom.maybe_contains(key)
    }

    pub fn pack_id(&self) -> &str {
        &self.pack_id
    }

    /// Get a snapshot of entries. Only fully safe to call when no appends are in flight.
    pub fn entries_snapshot(&self) -> Vec<IndexEntry> {
        let count = self.entry_count.load(Ordering::Acquire).min(MAX_ENTRIES as u32) as usize;
        let mut out = Vec::with_capacity(count);
        for i in 0..count {
            // Safety: slots 0..count were written by append() which completed before this read
            let entry = unsafe { &*self.entries[i].get() };
            out.push(*entry);
        }
        out
    }

    /// Seal the pack — build index and filter. The pack file is already written.
    /// Does NOT fsync — caller should use explicit flush() for durability.
    pub fn seal(self) -> SealedPack {
        let mut entries = self.entries_snapshot();
        let keys: Vec<Key> = entries.iter().map(|e| e.key).collect();
        let index_data = format::build_index(&mut entries);
        let filter_data = PackFilter::build(&keys)
            .map(|f| f.to_bytes())
            .unwrap_or_default();
        let entry_count = entries.len();
        let pack_size = self.offset.load(Ordering::Relaxed);
        SealedPack {
            index_data,
            filter_data,
            pack_id: self.pack_id,
            entry_count,
            pack_size,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::hash;
    use std::sync::Mutex;

    /// In-memory PackFile for testing.
    struct MemPackFile {
        data: Mutex<Vec<u8>>,
    }

    impl MemPackFile {
        fn new() -> Self {
            Self { data: Mutex::new(vec![0u8; 2 * 1024 * 1024]) }
        }
    }

    impl PackFile for MemPackFile {
        fn write_at(&self, offset: u64, data: &[u8]) -> std::io::Result<()> {
            let mut buf = self.data.lock().unwrap();
            let off = offset as usize;
            if off + data.len() > buf.len() {
                buf.resize(off + data.len(), 0);
            }
            buf[off..off + data.len()].copy_from_slice(data);
            Ok(())
        }
        fn size(&self) -> std::io::Result<u64> {
            Ok(self.data.lock().unwrap().len() as u64)
        }
        fn sync(&self) -> std::io::Result<()> { Ok(()) }
    }

    type E = Box<dyn std::error::Error>;

    #[test]
    fn write_and_seal() -> std::result::Result<(), E> {
        let file = Box::new(MemPackFile::new());
        let mut writer = PackWriter::new(file, "test".into(), 1024 * 1024)?;
        let data = b"test blob data";
        let key = hash(data);
        writer.append(&key, data)?;
        assert_eq!(writer.entry_count(), 1);
        let sealed = writer.seal();
        assert_eq!(sealed.entry_count, 1);
        let count = format::validate_index_header(&sealed.index_data).map_err(|e| e.to_string())?;
        assert_eq!(count, 1);
        let loc = format::search_index(&sealed.index_data, &key).expect("key not found");
        assert_eq!(loc.length, data.len() as u32);
        Ok(())
    }

    #[test]
    fn seal_triggers_at_target_size() -> std::result::Result<(), E> {
        let file = Box::new(MemPackFile::new());
        let mut writer = PackWriter::new(file, "test".into(), 200)?;
        let data = [0xAA; 100];
        let key1 = hash(&data);
        assert!(!writer.append(&key1, &data)?);
        let data2 = [0xBB; 100];
        let key2 = hash(&data2);
        assert!(writer.append(&key2, &data2)?);
        Ok(())
    }

    #[test]
    fn many_entries() -> std::result::Result<(), E> {
        let file = Box::new(MemPackFile::new());
        let mut writer = PackWriter::new(file, "test".into(), 1024 * 1024)?;
        for i in 0u32..500 {
            let data = i.to_le_bytes();
            let key = hash(&data);
            writer.append(&key, &data)?;
        }
        let sealed = writer.seal();
        assert_eq!(sealed.entry_count, 500);
        Ok(())
    }

    #[test]
    fn contains_o1() -> std::result::Result<(), E> {
        let file = Box::new(MemPackFile::new());
        let mut writer = PackWriter::new(file, "test".into(), 1024 * 1024)?;
        let data = b"lookup test";
        let key = hash(data);
        assert!(!writer.contains(&key));
        writer.append(&key, data)?;
        assert!(writer.contains(&key));
        Ok(())
    }
}
