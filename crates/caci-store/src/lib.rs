//! CACI Store — content-addressed blob storage core types and traits.

pub mod chunker;
pub mod types;

use std::io;
// Re-export key types at crate root
pub use types::{Key, ZERO_KEY, hash, key_to_hex, key_from_hex, key_to_ino};

/// Errors from blob store operations.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("blob not found")]
    NotFound,
    #[error("key mismatch: expected {expected}, got {actual}")]
    KeyMismatch { expected: String, actual: String },
}

pub type Result<T> = std::result::Result<T, StoreError>;

/// Trait for a content-addressed blob store.
pub trait BlobStore {
    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>>;
    fn has(&self, key: &Key) -> Result<bool>;
    fn put(&self, key: &Key, data: &[u8]) -> Result<()>;

    fn store(&self, data: &[u8]) -> Result<Key> {
        let key = hash(data);
        self.put(&key, data)?;
        Ok(key)
    }

    fn delete(&self, key: &Key) -> Result<bool>;
}

/// Optional extension trait for stores that can provide a filesystem path
/// to a blob's backing file. Used for FUSE passthrough (zero-copy reads).
pub trait BlobStorePath: BlobStore {
    /// Get the filesystem path for a blob. Returns None if the blob doesn't
    /// exist or the store doesn't support path-based access.
    fn blob_path(&self, key: &Key) -> Option<std::path::PathBuf>;
}

/// Optional extension trait for stores that can provide a raw file descriptor
/// to a blob's backing data. Used for FUSE passthrough when the store can
/// deliver fds directly (e.g., via Unix socket SCM_RIGHTS).
///
/// This is more general than `BlobStorePath` — it works for remote stores
/// that pass fds over Unix sockets, not just local filesystem stores.
pub trait BlobStoreFd: BlobStore {
    /// Get a file descriptor for a blob. The fd refers to the blob data and
    /// can be passed to FUSE passthrough for zero-copy reads.
    /// Returns (fd, size) or None if not available.
    ///
    /// The caller takes ownership of the fd and is responsible for closing it
    /// (or passing ownership to the kernel via FUSE passthrough).
    fn blob_fd(&self, key: &Key) -> Option<(std::os::unix::io::OwnedFd, u64)>;
}

/// Blanket impl: `Box<dyn BlobStore>` delegates to the inner store.
impl<T: BlobStore + ?Sized> BlobStore for Box<T> {
    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>> {
        (**self).get(key)
    }
    fn has(&self, key: &Key) -> Result<bool> {
        (**self).has(key)
    }
    fn put(&self, key: &Key, data: &[u8]) -> Result<()> {
        (**self).put(key, data)
    }
    fn store(&self, data: &[u8]) -> Result<Key> {
        (**self).store(data)
    }
    fn delete(&self, key: &Key) -> Result<bool> {
        (**self).delete(key)
    }
}

/// Blanket impl: `Arc<T>` delegates to the inner store.
impl<T: BlobStore + ?Sized> BlobStore for std::sync::Arc<T> {
    fn get(&self, key: &Key) -> Result<Option<Vec<u8>>> {
        (**self).get(key)
    }
    fn has(&self, key: &Key) -> Result<bool> {
        (**self).has(key)
    }
    fn put(&self, key: &Key, data: &[u8]) -> Result<()> {
        (**self).put(key, data)
    }
    fn store(&self, data: &[u8]) -> Result<Key> {
        (**self).store(data)
    }
    fn delete(&self, key: &Key) -> Result<bool> {
        (**self).delete(key)
    }
}

pub use chunker::{ChunkResult, chunk_fixed, read_chunks, DEFAULT_CHUNK_SIZE};

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    pub struct MemStore {
        data: Mutex<HashMap<Key, Vec<u8>>>,
    }

    impl MemStore {
        pub fn new() -> Self {
            Self { data: Mutex::new(HashMap::new()) }
        }
    }

    impl BlobStore for MemStore {
        fn get(&self, key: &Key) -> Result<Option<Vec<u8>>> {
            Ok(self.data.lock().unwrap().get(key).cloned())
        }
        fn has(&self, key: &Key) -> Result<bool> {
            Ok(self.data.lock().unwrap().contains_key(key))
        }
        fn put(&self, key: &Key, data: &[u8]) -> Result<()> {
            self.data.lock().unwrap().insert(*key, data.to_vec());
            Ok(())
        }
        fn delete(&self, key: &Key) -> Result<bool> {
            Ok(self.data.lock().unwrap().remove(key).is_some())
        }
    }
}
