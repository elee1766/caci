//! CACI Store — content-addressed blob storage core types and traits.

pub mod chunker;
pub mod ctx;
pub mod sync;
pub mod types;

use std::io;
pub use bytes::Bytes;
// Re-export key types at crate root
pub use types::{Key, ZERO_KEY, hash, key_to_hex, key_from_hex, key_to_ino};
pub use sync::Mutex;
pub use ctx::{CancelToken, Ctx};

/// Errors from blob store operations.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("I/O error: {0}")]
    Io(#[from] io::Error),
    #[error("blob not found")]
    NotFound,
    #[error("key mismatch: expected {expected}, got {actual}")]
    KeyMismatch { expected: String, actual: String },
    #[error("operation cancelled")]
    Cancelled,
}

pub type Result<T> = std::result::Result<T, StoreError>;

// ---------------------------------------------------------------------------
// Request structs
// ---------------------------------------------------------------------------

/// Request to retrieve a blob by key.
#[derive(Debug, Clone)]
pub struct GetRequest<'a> {
    pub key: &'a Key,
    /// Request context (cancellation, deadline). Defaults to a never-cancelled
    /// background context when constructed via [`GetRequest::new`].
    pub ctx: &'a Ctx,
}

impl<'a> GetRequest<'a> {
    pub fn new(key: &'a Key) -> Self {
        Self { key, ctx: Ctx::shared() }
    }

    /// Attach a request context (builder style).
    pub fn with_ctx(mut self, ctx: &'a Ctx) -> Self {
        self.ctx = ctx;
        self
    }
}

/// Request to check if a blob exists.
#[derive(Debug, Clone)]
pub struct HasRequest<'a> {
    pub key: &'a Key,
    pub ctx: &'a Ctx,
}

impl<'a> HasRequest<'a> {
    pub fn new(key: &'a Key) -> Self {
        Self { key, ctx: Ctx::shared() }
    }

    /// Attach a request context (builder style).
    pub fn with_ctx(mut self, ctx: &'a Ctx) -> Self {
        self.ctx = ctx;
        self
    }
}

/// Request to store a blob with a known key.
///
/// `hints` carries opaque metadata bytes that storage backends can interpret
/// however they want (priority, grouping, compression preferences, etc.).
///
/// `verified` indicates the caller has already verified that `hash(data) == key`.
/// Stores can skip re-hashing for verification when this is set.
#[derive(Debug, Clone)]
pub struct PutRequest<'a> {
    pub key: &'a Key,
    pub data: &'a [u8],
    pub hints: &'a [u8],
    pub verified: bool,
    pub ctx: &'a Ctx,
}

impl<'a> PutRequest<'a> {
    pub fn new(key: &'a Key, data: &'a [u8]) -> Self {
        Self { key, data, hints: &[], verified: false, ctx: Ctx::shared() }
    }

    pub fn with_hints(key: &'a Key, data: &'a [u8], hints: &'a [u8]) -> Self {
        Self { key, data, hints, verified: false, ctx: Ctx::shared() }
    }

    /// Attach a request context (builder style).
    pub fn with_ctx(mut self, ctx: &'a Ctx) -> Self {
        self.ctx = ctx;
        self
    }
}

/// Request to store a blob, computing its content hash.
///
/// `hints` carries opaque metadata bytes that storage backends can interpret
/// however they want.
#[derive(Debug, Clone)]
pub struct StoreRequest<'a> {
    pub data: &'a [u8],
    pub hints: &'a [u8],
    pub ctx: &'a Ctx,
}

impl<'a> StoreRequest<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, hints: &[], ctx: Ctx::shared() }
    }

    pub fn with_hints(data: &'a [u8], hints: &'a [u8]) -> Self {
        Self { data, hints, ctx: Ctx::shared() }
    }

    /// Attach a request context (builder style).
    pub fn with_ctx(mut self, ctx: &'a Ctx) -> Self {
        self.ctx = ctx;
        self
    }
}

/// Request to delete a blob by key.
#[derive(Debug, Clone)]
pub struct DeleteRequest<'a> {
    pub key: &'a Key,
    pub ctx: &'a Ctx,
}

impl<'a> DeleteRequest<'a> {
    pub fn new(key: &'a Key) -> Self {
        Self { key, ctx: Ctx::shared() }
    }

    /// Attach a request context (builder style).
    pub fn with_ctx(mut self, ctx: &'a Ctx) -> Self {
        self.ctx = ctx;
        self
    }
}

// ---------------------------------------------------------------------------
// BlobStore trait
// ---------------------------------------------------------------------------

/// Trait for a content-addressed blob store.
pub trait BlobStore {
    fn get(&self, req: &GetRequest) -> Result<Option<Bytes>>;
    fn has(&self, req: &HasRequest) -> Result<bool>;
    fn put(&self, req: &PutRequest) -> Result<()>;

    fn store(&self, req: &StoreRequest) -> Result<Key> {
        let key = hash(req.data);
        self.put(&PutRequest {
            key: &key,
            data: req.data,
            hints: req.hints,
            verified: true,
            ctx: req.ctx,
        })?;
        Ok(key)
    }

    fn delete(&self, req: &DeleteRequest) -> Result<bool>;

    /// Flush any buffered/pending writes to durable storage.
    /// Default is a no-op for stores that write synchronously.
    fn flush(&self) -> Result<()> {
        Ok(())
    }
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
pub trait BlobStoreFd: BlobStore {
    fn blob_fd(&self, key: &Key) -> Option<(std::os::unix::io::OwnedFd, u64)>;
}

/// A lease on a pinned buffer in a store. The underlying memory address is
/// stable and won't be evicted or relocated while this guard is alive.
///
/// This enables zero-copy I/O: ublk, io_uring, RDMA, or any DMA-capable
/// consumer can read directly from the returned pointer without copying.
///
/// Dropping the lease decrements the refcount, allowing the slot to be evicted.
pub struct BufLease {
    ptr: *const u8,
    len: usize,
    /// Refcount to decrement on drop. Arc ensures Send + Sync.
    refcount: std::sync::Arc<std::sync::atomic::AtomicU32>,
}

// Safety: BufLease holds a pinned reference — the memory won't move
// while the lease is alive. The store guarantees this via refcounting.
unsafe impl Send for BufLease {}
unsafe impl Sync for BufLease {}

impl BufLease {
    /// Create a new buffer lease from a pinned slot.
    ///
    /// # Safety
    /// The caller must guarantee that `ptr` points to `len` bytes of valid
    /// memory that will remain at the same address while any clone of
    /// `refcount` has a non-zero value.
    pub unsafe fn new(
        ptr: *const u8,
        len: usize,
        refcount: std::sync::Arc<std::sync::atomic::AtomicU32>,
    ) -> Self {
        Self { ptr, len, refcount }
    }

    /// Raw pointer to the pinned buffer. Stable for the lifetime of this lease.
    pub fn as_ptr(&self) -> *const u8 {
        self.ptr
    }

    /// Length of the buffer in bytes.
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether the buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }
}

impl Drop for BufLease {
    fn drop(&mut self) {
        self.refcount.fetch_sub(1, std::sync::atomic::Ordering::Release);
    }
}

impl std::ops::Deref for BufLease {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl AsRef<[u8]> for BufLease {
    fn as_ref(&self) -> &[u8] {
        self
    }
}

/// Optional extension trait for stores that can provide pinned, zero-copy
/// access to blob data. The returned `BufLease` holds a reference that
/// prevents the buffer from being evicted or relocated.
///
/// This is the memory-buffer equivalent of `BlobStorePath` (file path for
/// kernel passthrough) and `BlobStoreFd` (fd for SCM_RIGHTS).
pub trait BlobStorePinned: BlobStore {
    /// Get a pinned reference to a blob's data. The returned `BufLease`
    /// provides a stable pointer that can be used for zero-copy I/O.
    /// Returns None if the blob doesn't exist or can't be pinned.
    fn get_pinned(&self, req: &GetRequest) -> Result<Option<BufLease>>;
}

/// Blanket impl: `Box<dyn BlobStore>` delegates to the inner store.
impl<T: BlobStore + ?Sized> BlobStore for Box<T> {
    fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> {
        (**self).get(req)
    }
    fn has(&self, req: &HasRequest) -> Result<bool> {
        (**self).has(req)
    }
    fn put(&self, req: &PutRequest) -> Result<()> {
        (**self).put(req)
    }
    fn store(&self, req: &StoreRequest) -> Result<Key> {
        (**self).store(req)
    }
    fn delete(&self, req: &DeleteRequest) -> Result<bool> {
        (**self).delete(req)
    }
    fn flush(&self) -> Result<()> {
        (**self).flush()
    }
}

/// Blanket impl: `Arc<T>` delegates to the inner store.
impl<T: BlobStore + ?Sized> BlobStore for std::sync::Arc<T> {
    fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> {
        (**self).get(req)
    }
    fn has(&self, req: &HasRequest) -> Result<bool> {
        (**self).has(req)
    }
    fn put(&self, req: &PutRequest) -> Result<()> {
        (**self).put(req)
    }
    fn store(&self, req: &StoreRequest) -> Result<Key> {
        (**self).store(req)
    }
    fn delete(&self, req: &DeleteRequest) -> Result<bool> {
        (**self).delete(req)
    }
    fn flush(&self) -> Result<()> {
        (**self).flush()
    }
}

pub use chunker::{ChunkResult, chunk_fixed, read_chunks, DEFAULT_CHUNK_SIZE};

#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use std::collections::HashMap;

    pub struct MemStore {
        data: Mutex<HashMap<Key, Vec<u8>>>,
    }

    impl MemStore {
        pub fn new() -> Self {
            Self { data: Mutex::new(HashMap::new()) }
        }
    }

    impl BlobStore for MemStore {
        fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> {
            Ok(self.data.lock().get(req.key).map(|v| Bytes::from(v.clone())))
        }
        fn has(&self, req: &HasRequest) -> Result<bool> {
            Ok(self.data.lock().contains_key(req.key))
        }
        fn put(&self, req: &PutRequest) -> Result<()> {
            self.data.lock().insert(*req.key, req.data.to_vec());
            Ok(())
        }
        fn delete(&self, req: &DeleteRequest) -> Result<bool> {
            Ok(self.data.lock().remove(req.key).is_some())
        }
    }
}
