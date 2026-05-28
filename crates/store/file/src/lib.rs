//! File-backed blob store implementation.

use std::fs;
use std::io;
use std::path::PathBuf;

use caci_store::{BlobStore, Bytes, BlobStorePath, Result, StoreError};
use caci_store::{Key, ZERO_KEY, hash, key_to_hex};
use caci_store::{GetRequest, HasRequest, PutRequest, DeleteRequest};
#[cfg(test)]
use caci_store::StoreRequest;

/// File-backed blob store. Each blob is stored as a file in a two-level
/// directory structure sharded by the first two hex characters of the key.
pub struct FileStore {
    root: PathBuf,
}

impl FileStore {
    /// Create a new FileStore rooted at the given directory.
    pub fn new(root: impl Into<PathBuf>) -> Result<Self> {
        let root = root.into();
        fs::create_dir_all(&root)?;
        Ok(Self { root })
    }

    /// Get the filesystem path for a given blob key.
    /// Useful for opening the blob file directly (e.g., for FUSE passthrough).
    pub fn blob_path(&self, key: &Key) -> PathBuf {
        let hex = key_to_hex(key);
        let shard = &hex[..2];
        self.root.join(shard).join(&hex)
    }

    fn ensure_shard(&self, key: &Key) -> Result<()> {
        let hex = key_to_hex(key);
        let shard = &hex[..2];
        let shard_dir = self.root.join(shard);
        // Use create_dir_all unconditionally — it's idempotent and handles
        // the race where multiple threads check exists() then create.
        fs::create_dir_all(&shard_dir)?;
        Ok(())
    }
}

impl BlobStore for FileStore {
    fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> {
        let path = self.blob_path(req.key);
        match fs::read(&path) {
            Ok(data) => Ok(Some(Bytes::from(data))),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    fn has(&self, req: &HasRequest) -> Result<bool> {
        let path = self.blob_path(req.key);
        Ok(path.exists())
    }

    fn put(&self, req: &PutRequest) -> Result<()> {
        if *req.key == ZERO_KEY {
            return Err(StoreError::KeyMismatch {
                expected: "non-zero key".into(),
                actual: "zero key".into(),
            });
        }

        if self.has(&HasRequest::new(req.key))? {
            return Ok(());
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

        self.ensure_shard(req.key)?;
        let path = self.blob_path(req.key);

        let tmp_path = path.with_extension("tmp");
        fs::write(&tmp_path, req.data)?;
        fs::rename(&tmp_path, &path)?;

        Ok(())
    }

    fn delete(&self, req: &DeleteRequest) -> Result<bool> {
        let path = self.blob_path(req.key);
        match fs::remove_file(&path) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
    }
}

impl BlobStorePath for FileStore {
    fn blob_path(&self, key: &Key) -> Option<std::path::PathBuf> {
        let path = self.blob_path(key);
        if path.exists() { Some(path) } else { None }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    type E = Box<dyn std::error::Error>;

    fn temp_store() -> std::result::Result<(FileStore, PathBuf), E> {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = PathBuf::from("/tmp/opencode/caci_test_store")
            .join(format!("{}_{}", std::process::id(), id));
        if dir.exists() {
            fs::remove_dir_all(&dir).ok();
        }
        let store = FileStore::new(&dir)?;
        Ok((store, dir))
    }

    #[test]
    fn store_and_get() -> std::result::Result<(), E> {
        let (store, _dir) = temp_store()?;
        let data = b"hello content addressed world";
        let key = store.store(&StoreRequest::new(data))?;
        assert_ne!(key, ZERO_KEY);
        let retrieved = store.get(&GetRequest::new(&key))?.unwrap();
        assert_eq!(&retrieved[..], &data[..]);
        Ok(())
    }

    #[test]
    fn has_and_not_found() -> std::result::Result<(), E> {
        let (store, _dir) = temp_store()?;
        let missing = hash(b"nonexistent");
        assert!(!store.has(&HasRequest::new(&missing))?);
        assert!(store.get(&GetRequest::new(&missing))?.is_none());
        Ok(())
    }

    #[test]
    fn put_dedup() -> std::result::Result<(), E> {
        let (store, _dir) = temp_store()?;
        let data = b"duplicate data";
        let key = hash(data);
        store.put(&PutRequest::new(&key, data))?;
        store.put(&PutRequest::new(&key, data))?;
        assert!(store.has(&HasRequest::new(&key))?);
        Ok(())
    }

    #[test]
    fn put_key_mismatch() -> std::result::Result<(), E> {
        let (store, _dir) = temp_store()?;
        let data = b"some data";
        let wrong_key = hash(b"different data");
        let err = store.put(&PutRequest::new(&wrong_key, data)).unwrap_err();
        assert!(matches!(err, StoreError::KeyMismatch { .. }));
        Ok(())
    }

    #[test]
    fn delete_existing() -> std::result::Result<(), E> {
        let (store, _dir) = temp_store()?;
        let data = b"delete me";
        let key = store.store(&StoreRequest::new(data))?;
        assert!(store.delete(&DeleteRequest::new(&key))?);
        assert!(!store.has(&HasRequest::new(&key))?);
        Ok(())
    }

    #[test]
    fn delete_nonexistent() -> std::result::Result<(), E> {
        let (store, _dir) = temp_store()?;
        let key = hash(b"never stored");
        assert!(!store.delete(&DeleteRequest::new(&key))?);
        Ok(())
    }
}
