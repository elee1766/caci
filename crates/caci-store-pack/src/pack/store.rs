//! PackStore — a BlobStore implementation backed by pack files.

use std::path::PathBuf;
use std::sync::Mutex;

use caci_store::{BlobStore, StoreError};
use caci_store::{Key, ZERO_KEY, hash, key_to_hex};

use super::backend::{LocalBackend, PackBackend};
use super::format;
use super::index::PackFilter;
use super::writer::{PackWriter, SealedPack};

pub const DEFAULT_PACK_TARGET_SIZE: usize = 128 * 1024 * 1024;
pub const CI_PACK_TARGET_SIZE: usize = 8 * 1024 * 1024;

struct LoadedPack {
    pack_id: String,
    pack_data: Option<Vec<u8>>,
    index_data: Vec<u8>,
    filter: Option<PackFilter>,
}

impl LoadedPack {
    fn has(&self, key: &Key) -> bool {
        if let Some(ref filter) = self.filter {
            if !filter.maybe_contains(key) {
                return false;
            }
        }
        format::search_index(&self.index_data, key).is_some()
    }

    fn get_from_memory(&self, key: &Key) -> GetResult {
        if let Some(ref filter) = self.filter {
            if !filter.maybe_contains(key) {
                return GetResult::NotHere;
            }
        }
        let loc = match format::search_index(&self.index_data, key) {
            Some(loc) => loc,
            None => return GetResult::NotHere,
        };
        match &self.pack_data {
            Some(data) => match format::read_pack_entry(data, loc.offset, loc.length) {
                Some((found_key, blob_data)) if &found_key == key => {
                    GetResult::Found(blob_data.to_vec())
                }
                _ => GetResult::NotHere,
            },
            None => GetResult::NeedFetch {
                pack_id: self.pack_id.clone(),
                offset: loc.offset,
                length: loc.length,
            },
        }
    }
}

enum GetResult {
    Found(Vec<u8>),
    NotHere,
    NeedFetch {
        pack_id: String,
        offset: u64,
        length: u32,
    },
}

/// Pack-based blob store.
pub struct PackStore {
    backend: Box<dyn PackBackend>,
    active: Mutex<PackWriter>,
    sealed: Mutex<Vec<LoadedPack>>,
    target_size: usize,
}

impl PackStore {
    pub fn new(dir: impl Into<PathBuf>, target_size: usize) -> caci_store::Result<Self> {
        let dir = dir.into();
        let backend = LocalBackend::new(&dir)?;
        Self::with_backend(Box::new(backend), target_size)
    }

    pub fn with_backend(
        backend: Box<dyn PackBackend>,
        target_size: usize,
    ) -> caci_store::Result<Self> {
        let target = if target_size == 0 {
            DEFAULT_PACK_TARGET_SIZE
        } else {
            target_size
        };
        let store = Self {
            backend,
            active: Mutex::new(PackWriter::new(target)),
            sealed: Mutex::new(Vec::new()),
            target_size: target,
        };
        store.load_existing_packs()?;
        Ok(store)
    }

    pub fn flush(&self) -> caci_store::Result<Option<SealedPack>> {
        let mut active = self.active.lock().unwrap();
        if active.is_empty() {
            return Ok(None);
        }
        let writer = std::mem::replace(&mut *active, PackWriter::new(self.target_size));
        drop(active);
        let sealed = writer.seal();
        self.persist_sealed_pack(&sealed)?;
        self.load_sealed_pack(&sealed, true)?;
        Ok(Some(sealed))
    }

    pub fn has_many(&self, keys: &[Key]) -> caci_store::Result<Vec<bool>> {
        let mut results = vec![false; keys.len()];
        {
            let active = self.active.lock().unwrap();
            for (i, key) in keys.iter().enumerate() {
                if active.contains(key) {
                    results[i] = true;
                }
            }
        }
        let sealed = self.sealed.lock().unwrap();
        for (i, key) in keys.iter().enumerate() {
            if results[i] {
                continue;
            }
            for pack in sealed.iter() {
                if pack.has(key) {
                    results[i] = true;
                    break;
                }
            }
        }
        Ok(results)
    }

    fn persist_sealed_pack(&self, sealed: &SealedPack) -> caci_store::Result<()> {
        let id_hex = hex16(&sealed.pack_id);
        self.backend
            .write_file(&format!("{id_hex}.pack"), &sealed.pack_data)?;
        self.backend
            .write_file(&format!("{id_hex}.idx"), &sealed.index_data)?;
        self.backend
            .write_file(&format!("{id_hex}.filter"), &sealed.filter_data)?;
        tracing::info!(
            pack_id = id_hex,
            entries = sealed.entry_count,
            pack_size = sealed.pack_data.len(),
            "sealed pack"
        );
        Ok(())
    }

    fn load_sealed_pack(
        &self,
        sealed: &SealedPack,
        keep_data: bool,
    ) -> caci_store::Result<()> {
        let filter = if sealed.filter_data.is_empty() {
            None
        } else {
            PackFilter::from_bytes(&sealed.filter_data)
        };
        let loaded = LoadedPack {
            pack_id: hex16(&sealed.pack_id),
            pack_data: if keep_data {
                Some(sealed.pack_data.clone())
            } else {
                None
            },
            index_data: sealed.index_data.clone(),
            filter,
        };
        self.sealed.lock().unwrap().push(loaded);
        Ok(())
    }

    fn load_existing_packs(&self) -> caci_store::Result<()> {
        let pack_ids = match self.backend.list_pack_ids() {
            Ok(ids) => ids,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        for id_hex in &pack_ids {
            let index_data = match self.backend.read_file(&format!("{id_hex}.idx")) {
                Ok(d) => d,
                Err(_) => continue,
            };
            let filter_data = self
                .backend
                .read_file(&format!("{id_hex}.filter"))
                .unwrap_or_default();
            if format::validate_index_header(&index_data).is_err() {
                continue;
            }
            let filter = if filter_data.is_empty() {
                None
            } else {
                PackFilter::from_bytes(&filter_data)
            };
            let loaded = LoadedPack {
                pack_id: id_hex.clone(),
                pack_data: None,
                index_data,
                filter,
            };
            self.sealed.lock().unwrap().push(loaded);
        }
        tracing::debug!(count = pack_ids.len(), "loaded existing packs");
        Ok(())
    }

    fn fetch_from_backend(
        &self,
        pack_id: &str,
        offset: u64,
        length: u32,
        key: &Key,
    ) -> caci_store::Result<Option<Vec<u8>>> {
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
}

impl BlobStore for PackStore {
    fn get(&self, key: &Key) -> caci_store::Result<Option<Vec<u8>>> {
        {
            let active = self.active.lock().unwrap();
            if active.contains(key) {
                let buf = active.buf_ref();
                let entries = active.entries_ref();
                for entry in entries {
                    if entry.key == *key {
                        if let Some((_, data)) =
                            format::read_pack_entry(buf, entry.offset, entry.length)
                        {
                            return Ok(Some(data.to_vec()));
                        }
                    }
                }
            }
        }
        let sealed = self.sealed.lock().unwrap();
        for pack in sealed.iter().rev() {
            match pack.get_from_memory(key) {
                GetResult::Found(data) => return Ok(Some(data)),
                GetResult::NeedFetch {
                    pack_id,
                    offset,
                    length,
                } => {
                    drop(sealed);
                    return self.fetch_from_backend(&pack_id, offset, length, key);
                }
                GetResult::NotHere => continue,
            }
        }
        Ok(None)
    }

    fn has(&self, key: &Key) -> caci_store::Result<bool> {
        {
            let active = self.active.lock().unwrap();
            if active.contains(key) {
                return Ok(true);
            }
        }
        let sealed = self.sealed.lock().unwrap();
        for pack in sealed.iter().rev() {
            if pack.has(key) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn put(&self, key: &Key, data: &[u8]) -> caci_store::Result<()> {
        if *key == ZERO_KEY {
            return Err(StoreError::KeyMismatch {
                expected: "non-zero key".into(),
                actual: "zero key".into(),
            });
        }
        if self.has(key)? {
            return Ok(());
        }
        let computed = hash(data);
        if computed != *key {
            return Err(StoreError::KeyMismatch {
                expected: key_to_hex(key),
                actual: key_to_hex(&computed),
            });
        }
        let should_seal = {
            let mut active = self.active.lock().unwrap();
            active.append(key, data)
        };
        if should_seal {
            self.flush()?;
        }
        Ok(())
    }

    fn delete(&self, _key: &Key) -> caci_store::Result<bool> {
        Ok(false)
    }
}

fn hex16(id: &[u8; 16]) -> String {
    id.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_pack_store(target_size: usize) -> PackStore {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = PathBuf::from("/tmp/opencode/caci_test_packstore")
            .join(format!("{}_{}", std::process::id(), id));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).ok();
        }
        PackStore::new(&dir, target_size).unwrap()
    }

    #[test]
    fn put_and_get() {
        let store = temp_pack_store(1024 * 1024);
        let data = b"hello pack store";
        let key = store.store(data).unwrap();
        let retrieved = store.get(&key).unwrap().unwrap();
        assert_eq!(retrieved, data);
    }

    #[test]
    fn has() {
        let store = temp_pack_store(1024 * 1024);
        let data = b"test";
        let key = store.store(data).unwrap();
        assert!(store.has(&key).unwrap());
        assert!(!store.has(&hash(b"nope")).unwrap());
    }

    #[test]
    fn dedup() {
        let store = temp_pack_store(1024 * 1024);
        let data = b"duplicate";
        let key = hash(data);
        store.put(&key, data).unwrap();
        store.put(&key, data).unwrap();
        assert!(store.has(&key).unwrap());
    }

    #[test]
    fn auto_seal() {
        let store = temp_pack_store(500);
        for i in 0u32..20 {
            let data = i.to_le_bytes();
            store.store(&data).unwrap();
        }
        let sealed = store.sealed.lock().unwrap();
        assert!(!sealed.is_empty());
        drop(sealed);
        for i in 0u32..20 {
            let data = i.to_le_bytes();
            let key = hash(&data);
            assert!(store.has(&key).unwrap());
            assert_eq!(store.get(&key).unwrap().unwrap(), data);
        }
    }

    #[test]
    fn flush_and_reload() {
        let dir = PathBuf::from("/tmp/opencode/caci_test_packstore")
            .join(format!("{}_reload", std::process::id()));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).ok();
        }
        let keys: Vec<Key>;
        {
            let store = PackStore::new(&dir, 1024 * 1024).unwrap();
            keys = (0u32..50)
                .map(|i| store.store(&i.to_le_bytes()).unwrap())
                .collect();
            store.flush().unwrap();
        }
        {
            let store = PackStore::new(&dir, 1024 * 1024).unwrap();
            for (i, key) in keys.iter().enumerate() {
                assert!(store.has(key).unwrap(), "missing key at index {i}");
                let data = store.get(key).unwrap().unwrap();
                assert_eq!(data, (i as u32).to_le_bytes());
            }
        }
    }

    #[test]
    fn key_mismatch() {
        let store = temp_pack_store(1024 * 1024);
        let wrong_key = hash(b"wrong");
        let err = store.put(&wrong_key, b"data").unwrap_err();
        assert!(matches!(err, StoreError::KeyMismatch { .. }));
    }
}
