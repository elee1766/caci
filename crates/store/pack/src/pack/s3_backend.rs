//! S3-compatible backend for pack storage.
//!
//! Implements PackBackend using any S3-compatible object store
//! (AWS S3, MinIO, R2, GCS with S3 compatibility, etc.).
//!
//! Pack files are stored as S3 objects:
//!   s3://{bucket}/{prefix}/{pack_id}.pack
//!   s3://{bucket}/{prefix}/{pack_id}.idx
//!   s3://{bucket}/{prefix}/{pack_id}.filter
//!
//! Reads use S3 range reads for efficient partial fetches.
//! Writes use single PutObject (packs < 5GB) or multipart upload.
//!
//! Note: This module defines the interface. The actual S3 client
//! is injected via the `S3Client` trait to avoid hard dependency
//! on a specific AWS SDK.

use std::io;
use super::backend::{MmapPack, PackBackend, PackFile};

/// Trait for S3 operations — implement with your preferred SDK.
pub trait S3Client: Send + Sync {
    /// Download an object.
    fn get_object(&self, key: &str) -> io::Result<Vec<u8>>;

    /// Download a byte range of an object.
    fn get_object_range(&self, key: &str, offset: u64, length: u32) -> io::Result<Vec<u8>>;

    /// Upload an object.
    fn put_object(&self, key: &str, data: &[u8]) -> io::Result<()>;

    /// List objects with a given prefix.
    fn list_objects(&self, prefix: &str) -> io::Result<Vec<String>>;

    /// Check if an object exists.
    fn head_object(&self, key: &str) -> io::Result<bool>;
}

/// S3 backend configuration.
pub struct S3BackendConfig {
    /// S3 bucket name.
    pub bucket: String,
    /// Key prefix (e.g., "caci/packs/").
    pub prefix: String,
}

/// PackBackend backed by S3-compatible object storage.
pub struct S3Backend {
    client: Box<dyn S3Client>,
    prefix: String,
}

impl S3Backend {
    pub fn new(client: Box<dyn S3Client>, config: S3BackendConfig) -> Self {
        let prefix = if config.prefix.ends_with('/') {
            config.prefix
        } else if config.prefix.is_empty() {
            String::new()
        } else {
            format!("{}/", config.prefix)
        };
        Self { client, prefix }
    }

    fn key(&self, name: &str) -> String {
        format!("{}{}", self.prefix, name)
    }
}

impl PackBackend for S3Backend {
    fn read_range(&self, pack_id: &str, offset: u64, length: u32) -> io::Result<Vec<u8>> {
        let key = self.key(&format!("{pack_id}.pack"));
        self.client.get_object_range(&key, offset, length)
    }

    fn read_pack(&self, pack_id: &str) -> io::Result<Vec<u8>> {
        let key = self.key(&format!("{pack_id}.pack"));
        self.client.get_object(&key)
    }

    fn write_file(&self, name: &str, data: &[u8]) -> io::Result<()> {
        let key = self.key(name);
        self.client.put_object(&key, data)
    }

    fn list_pack_ids(&self) -> io::Result<Vec<String>> {
        let objects = self.client.list_objects(&self.prefix)?;
        let mut ids = Vec::new();
        for obj in objects {
            let name = obj.strip_prefix(&self.prefix).unwrap_or(&obj);
            if let Some(id) = name.strip_suffix(".pack") {
                ids.push(id.to_string());
            }
        }
        Ok(ids)
    }

    fn read_file(&self, name: &str) -> io::Result<Vec<u8>> {
        let key = self.key(name);
        self.client.get_object(&key)
    }

    fn open_pack(&self, pack_id: &str) -> io::Result<Box<dyn PackFile>> {
        // S3 doesn't support random writes. Buffer locally and upload on sync.
        let buf = Vec::with_capacity(512 * 1024 * 1024);
        Ok(Box::new(S3PackFile {
            client: &*self.client as *const dyn S3Client,
            key: self.key(&format!("{pack_id}.pack")),
            buf: caci_store::Mutex::new(buf),
        }))
    }

    fn mmap_pack(&self, _pack_id: &str) -> io::Result<MmapPack> {
        // Can't mmap S3 — use CachedBackend to download + mmap locally
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "cannot mmap S3 objects directly — use CachedBackend",
        ))
    }
}

/// An in-memory buffer that uploads to S3 on sync.
struct S3PackFile {
    client: *const dyn S3Client,
    key: String,
    buf: caci_store::Mutex<Vec<u8>>,
}

unsafe impl Send for S3PackFile {}
unsafe impl Sync for S3PackFile {}

impl PackFile for S3PackFile {
    fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        let mut buf = self.buf.lock();
        let end = offset as usize + data.len();
        if end > buf.len() {
            buf.resize(end, 0);
        }
        buf[offset as usize..end].copy_from_slice(data);
        Ok(())
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.buf.lock().len() as u64)
    }

    fn sync(&self) -> io::Result<()> {
        let buf = self.buf.lock();
        if buf.is_empty() {
            return Ok(());
        }
        // Upload to S3
        let client = unsafe { &*self.client };
        client.put_object(&self.key, &buf)
    }
}
