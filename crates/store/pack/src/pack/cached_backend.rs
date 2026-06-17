//! Cached backend — wraps a remote backend with a local disk cache.
//!
//! Writes go to both local and remote. Reads check local first,
//! fetch from remote on miss and cache locally. Sealed packs are
//! downloaded once and cached as local files for mmap.

use std::io;
use std::path::PathBuf;

use super::backend::{LocalBackend, MmapPack, PackBackend, PackFile};

/// A caching layer that sits in front of a remote backend.
/// Local cache is a directory on fast storage (SSD/tmpfs).
/// Remote is any PackBackend (S3, HTTP, another CACI server, etc.).
pub struct CachedBackend {
    local: LocalBackend,
    remote: Box<dyn PackBackend>,
    cache_dir: PathBuf,
}

impl CachedBackend {
    pub fn new(
        cache_dir: impl Into<PathBuf>,
        remote: Box<dyn PackBackend>,
    ) -> io::Result<Self> {
        let cache_dir = cache_dir.into();
        let local = LocalBackend::new(&cache_dir)?;
        Ok(Self { local, remote, cache_dir })
    }

    /// Ensure a remote file is cached locally.
    fn ensure_cached(&self, name: &str) -> io::Result<()> {
        let local_path = self.cache_dir.join(name);
        if local_path.exists() {
            return Ok(());
        }
        // Download from remote
        let data = self.remote.read_file(name)?;
        self.local.write_file(name, &data)?;
        Ok(())
    }

    /// Ensure a remote pack is cached locally.
    fn ensure_pack_cached(&self, pack_id: &str) -> io::Result<()> {
        let pack_name = format!("{pack_id}.pack");
        let local_path = self.cache_dir.join(&pack_name);
        if local_path.exists() {
            return Ok(());
        }
        let data = self.remote.read_pack(pack_id)?;
        self.local.write_file(&pack_name, &data)?;
        Ok(())
    }
}

impl PackBackend for CachedBackend {
    fn read_range(&self, pack_id: &str, offset: u64, length: u32) -> io::Result<Vec<u8>> {
        // Try local cache first
        match self.local.read_range(pack_id, offset, length) {
            Ok(data) => return Ok(data),
            Err(_) => {}
        }
        // Fetch from remote — either range read or full download + cache
        match self.remote.read_range(pack_id, offset, length) {
            Ok(data) => Ok(data),
            Err(_) => {
                // Fallback: download full pack and cache
                self.ensure_pack_cached(pack_id)?;
                self.local.read_range(pack_id, offset, length)
            }
        }
    }

    fn read_pack(&self, pack_id: &str) -> io::Result<Vec<u8>> {
        self.ensure_pack_cached(pack_id)?;
        self.local.read_pack(pack_id)
    }

    fn write_file(&self, name: &str, data: &[u8]) -> io::Result<()> {
        // Write to both local cache and remote
        self.local.write_file(name, data)?;
        self.remote.write_file(name, data)?;
        Ok(())
    }

    fn list_pack_ids(&self) -> io::Result<Vec<String>> {
        // Merge local and remote pack IDs
        let mut ids = self.remote.list_pack_ids()?;
        if let Ok(local_ids) = self.local.list_pack_ids() {
            for id in local_ids {
                if !ids.contains(&id) {
                    ids.push(id);
                }
            }
        }
        Ok(ids)
    }

    fn read_file(&self, name: &str) -> io::Result<Vec<u8>> {
        // Try local first
        match self.local.read_file(name) {
            Ok(data) => return Ok(data),
            Err(_) => {}
        }
        // Fetch from remote and cache
        self.ensure_cached(name)?;
        self.local.read_file(name)
    }

    fn open_pack(&self, pack_id: &str) -> io::Result<Box<dyn PackFile>> {
        // Write to local cache — will be pushed to remote on seal
        self.local.open_pack(pack_id)
    }

    fn mmap_pack(&self, pack_id: &str) -> io::Result<MmapPack> {
        // Ensure pack is cached locally, then mmap the local copy
        self.ensure_pack_cached(pack_id)?;
        self.local.mmap_pack(pack_id)
    }

    fn on_pack_sealed(&self, pack_id: &str) -> io::Result<()> {
        // Push the locally-written pack file to remote
        let pack_name = format!("{pack_id}.pack");
        let data = self.local.read_file(&pack_name)?;
        self.remote.write_file(&pack_name, &data)?;
        Ok(())
    }
}
