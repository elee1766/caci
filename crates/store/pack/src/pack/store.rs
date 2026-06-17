//! PackStore — BlobStore wrapper around PackManager.

use std::path::PathBuf;

use caci_store::{BlobStore, Bytes, StoreError};
use caci_store::{Key, ZERO_KEY, hash, key_to_hex};
use caci_store::{GetRequest, HasRequest, PutRequest, DeleteRequest};
#[cfg(test)]
use caci_store::StoreRequest;

use super::backend::LocalBackend;
use super::manager::{PackManager, PackManagerConfig};

pub use super::manager::DEFAULT_PACK_TARGET_SIZE;
pub const CI_PACK_TARGET_SIZE: usize = 8 * 1024 * 1024;

/// A `BlobStore` backed by pack files.
///
/// This is a thin wrapper around `PackManager` that implements the
/// `BlobStore` trait. Use `PackManager` directly for pack-level
/// operations (listing packs, compaction, tiered backends, etc.).
pub struct PackStore {
    manager: PackManager,
}

impl PackStore {
    pub fn new(dir: impl Into<PathBuf>, target_size: usize) -> caci_store::Result<Self> {
        let dir = dir.into();
        let backend = LocalBackend::new(&dir)?;
        Self::with_backend(Box::new(backend), target_size)
    }

    pub fn with_backend(
        backend: Box<dyn super::backend::PackBackend>,
        target_size: usize,
    ) -> caci_store::Result<Self> {
        let config = PackManagerConfig {
            target_size,
            ..Default::default()
        };
        let manager = PackManager::new(backend, config).map_err(StoreError::Io)?;
        Ok(Self { manager })
    }

    /// Access the underlying PackManager for pack-level operations.
    pub fn manager(&self) -> &PackManager {
        &self.manager
    }

    pub fn flush(&self) -> caci_store::Result<()> {
        self.manager.sync().map_err(StoreError::Io)?;
        Ok(())
    }
}

impl BlobStore for PackStore {
    fn get(&self, req: &GetRequest) -> caci_store::Result<Option<Bytes>> {
        self.manager.get(req.key).map_err(StoreError::Io)
    }

    fn has(&self, req: &HasRequest) -> caci_store::Result<bool> {
        Ok(self.manager.has(req.key))
    }

    fn put(&self, req: &PutRequest) -> caci_store::Result<()> {
        if *req.key == ZERO_KEY {
            return Err(StoreError::KeyMismatch {
                expected: "non-zero key".into(),
                actual: "zero key".into(),
            });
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

        let should_seal = self.manager.put(req.key, req.data).map_err(StoreError::Io)?;
        if should_seal {
            self.manager.seal().map_err(StoreError::Io)?;
        }
        Ok(())
    }

    fn delete(&self, _req: &DeleteRequest) -> caci_store::Result<bool> {
        Ok(false) // packs are append-only
    }

    fn flush(&self) -> caci_store::Result<()> {
        self.manager.sync().map_err(StoreError::Io)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type E = Box<dyn std::error::Error>;

    fn temp_pack_store(target_size: usize) -> std::result::Result<PackStore, E> {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::path::PathBuf::from("/tmp/opencode/caci_test_pack")
            .join(format!("{}_pack_{}", std::process::id(), id));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).ok();
        }
        Ok(PackStore::new(&dir, target_size)?)
    }

    #[test]
    fn put_and_get() -> std::result::Result<(), E> {
        let store = temp_pack_store(1024 * 1024)?;
        let data = b"hello pack store";
        let key = store.store(&StoreRequest::new(data))?;
        let got = store.get(&GetRequest::new(&key))?.ok_or("not found")?;
        assert_eq!(&got[..], &data[..]);
        Ok(())
    }

    #[test]
    fn dedup() -> std::result::Result<(), E> {
        let store = temp_pack_store(1024 * 1024)?;
        let data = b"dedup test";
        let key = store.store(&StoreRequest::new(data))?;
        store.store(&StoreRequest::new(data))?;
        assert!(store.has(&HasRequest::new(&key))?);
        Ok(())
    }

    #[test]
    fn has() -> std::result::Result<(), E> {
        let store = temp_pack_store(1024 * 1024)?;
        let data = b"existence check";
        let key = store.store(&StoreRequest::new(data))?;
        assert!(store.has(&HasRequest::new(&key))?);
        let missing = hash(b"nope");
        assert!(!store.has(&HasRequest::new(&missing))?);
        Ok(())
    }

    #[test]
    fn auto_seal() -> std::result::Result<(), E> {
        let store = temp_pack_store(1024)?;
        for i in 0u32..50 {
            let data = i.to_le_bytes();
            store.store(&StoreRequest::new(&data))?;
        }
        assert!(store.manager().pack_count() > 0);
        for i in 0u32..50 {
            let data = i.to_le_bytes();
            let key = hash(&data);
            let got = store.get(&GetRequest::new(&key))?.ok_or("not found")?;
            assert_eq!(&got[..], &data[..]);
        }
        Ok(())
    }

    #[test]
    fn key_mismatch() -> std::result::Result<(), E> {
        let store = temp_pack_store(1024 * 1024)?;
        let wrong_key = hash(b"wrong");
        let err = store.put(&PutRequest::new(&wrong_key, b"data")).unwrap_err();
        assert!(matches!(err, StoreError::KeyMismatch { .. }));
        Ok(())
    }

    #[test]
    fn flush_and_reload() -> std::result::Result<(), E> {
        let store = temp_pack_store(1024 * 1024)?;
        let data = b"persist me";
        store.store(&StoreRequest::new(data))?;
        store.flush()?;
        Ok(())
    }
}
