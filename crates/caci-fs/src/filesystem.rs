//! Userspace filesystem API — the same operations as FUSE but callable
//! directly without kernel round-trips.
//!
//! Both the FUSE handler and direct userspace callers (import, export,
//! CLI tools) use this as the shared filesystem implementation.

use std::collections::HashMap;
use std::sync::Arc;

use caci_store::{BlobStore, BlobStorePath, GetRequest, StoreRequest, PutRequest, Key, ZERO_KEY, hash};
use caci_store::Mutex;

use crate::generated::caci::fs as schema;
use crate::metadata::MetadataStore;
use crate::tree::{self, DirEntry};

/// Filesystem error type.
#[derive(Debug, thiserror::Error)]
pub enum FsError {
    #[error("not found")]
    NotFound,
    #[error("already exists")]
    AlreadyExists,
    #[error("is a directory")]
    IsDirectory,
    #[error("not a directory")]
    NotADirectory,
    #[error("not empty")]
    NotEmpty,
    #[error("read-only")]
    ReadOnly,
    #[error("I/O error: {0}")]
    Io(String),
}

impl FsError {
    pub fn to_errno(&self) -> i32 {
        match self {
            FsError::NotFound => libc::ENOENT,
            FsError::AlreadyExists => libc::EEXIST,
            FsError::IsDirectory => libc::EISDIR,
            FsError::NotADirectory => libc::ENOTDIR,
            FsError::NotEmpty => libc::ENOTEMPTY,
            FsError::ReadOnly => libc::EROFS,
            FsError::Io(_) => libc::EIO,
        }
    }
}

pub type Result<T> = std::result::Result<T, FsError>;

/// File metadata for userspace API.
#[derive(Debug, Clone)]
pub struct FileStat {
    pub size: u64,
    pub mode: u32,
    pub uid: u32,
    pub gid: u32,
    pub mtime_ns: u64,
    pub is_dir: bool,
    pub is_symlink: bool,
}

/// A content-addressed filesystem that can be used from userspace or FUSE.
///
/// All directory state is maintained in-memory as `dirty_trees` (HashMap
/// per directory). Changes are flushed to CAS on explicit `flush()`.
pub struct CaciFilesystem {
    store: Box<dyn BlobStore + Send + Sync>,
    meta: MetadataStore,
    dirty_trees: Mutex<HashMap<u64, HashMap<String, DirEntry>>>,
    /// child ino → (parent ino, entry name) for bottom-up flush
    ino_parent: Mutex<HashMap<u64, (u64, String)>>,
    /// Cached empty tree key (content-addressed: always the same)
    empty_tree_key: Key,
    chunk_size: usize,
}

const ROOT_INO: u64 = 1;

impl CaciFilesystem {
    /// Open an existing filesystem or create a new one.
    pub fn open(
        store: Box<dyn BlobStore + Send + Sync>,
        meta: MetadataStore,
        chunk_size: usize,
    ) -> Result<Self> {
        // Build the empty tree blob once (content-addressed: always identical)
        let empty_tree_key = tree::build_tree(store.as_ref(), &mut []).map_err(|e| {
            FsError::Io(format!("init empty tree: {e}"))
        })?;

        // Ensure HEAD exists
        if meta.get_head().is_err() {
            meta.set_head(&empty_tree_key).map_err(|e| {
                FsError::Io(format!("set head: {e}"))
            })?;
        }

        Ok(Self {
            store,
            meta,
            dirty_trees: Mutex::new(HashMap::new()),
            ino_parent: Mutex::new(HashMap::new()),
            empty_tree_key,
            chunk_size,

        })
    }

    /// Get the root tree key.
    fn head(&self) -> Result<Key> {
        self.meta.get_head().map_err(|e| FsError::Io(format!("get head: {e}")))
    }

    /// Load directory entries from CAS.
    fn load_from_cas(&self, tree_key: &Key) -> Result<HashMap<String, DirEntry>> {
        let data = self.store.get(&GetRequest::new(tree_key))
            .map_err(|e| FsError::Io(format!("store read: {e}")))?
            .ok_or(FsError::NotFound)?;
        let entries = tree::read_tree_entries(&data)
            .map_err(|e| FsError::Io(format!("bad tree: {e}")))?;
        Ok(entries.into_iter().map(|e| (e.name.clone(), e)).collect())
    }

    /// Get or load directory entries for a path.
    fn dir_entries(&self, dir_key: &Key) -> Result<HashMap<String, DirEntry>> {
        self.load_from_cas(dir_key)
    }

    /// Split a path into components.
    fn split_path(path: &str) -> Vec<String> {
        path.trim_matches('/')
            .split('/')
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .collect()
    }

    /// Create a file and write its contents in one call.
    pub fn write_file(&self, path: &str, data: &[u8], mode: u32) -> Result<()> {
        let parts = Self::split_path(path);
        if parts.is_empty() {
            return Err(FsError::IsDirectory);
        }

        let name = parts.last().unwrap().clone();
        let dir_parts = &parts[..parts.len() - 1];

        // Ensure parent directories exist
        let parent_ino = self.ensure_dirs(dir_parts)?;

        // Store file data
        let (data_ref, data_key) = self.store_data(data)?;

        let now = now_ns();
        let entry = DirEntry {
            name: name.clone(),
            file_type: schema::FileType::Regular,
            mode,
            size: data.len() as u64,
            mtime_ns: now,
            uid: 0,
            gid: 0,
            data_ref,
            data_key,
            inode_key: ZERO_KEY,
        };

        let mut dirty = self.dirty_trees.lock();
        let dir = dirty.entry(parent_ino).or_insert_with(|| {
            self.load_dir_for_ino(parent_ino).unwrap_or_default()
        });
        dir.insert(name, entry);

        Ok(())
    }

    /// Insert a file entry with a pre-stored data key (data already in CAS).
    ///
    /// Used by the pipelined import path where hashing + store.put() happen
    /// on a separate thread. Only does ensure_dirs + dirty tree insert.
    pub fn insert_file(&self, path: &str, data_key: Key, size: u64, mode: u32) -> Result<()> {
        let parts = Self::split_path(path);
        if parts.is_empty() {
            return Err(FsError::IsDirectory);
        }

        let name = parts.last().unwrap().clone();
        let dir_parts = &parts[..parts.len() - 1];
        let parent_ino = self.ensure_dirs(dir_parts)?;

        let data_ref = if size == 0 {
            crate::generated::caci::fs::DataRef::None
        } else {
            crate::generated::caci::fs::DataRef::Direct
        };

        let entry = DirEntry {
            name: name.clone(),
            file_type: crate::generated::caci::fs::FileType::Regular,
            mode,
            size,
            mtime_ns: now_ns(),
            uid: 0,
            gid: 0,
            data_ref,
            data_key,
            inode_key: ZERO_KEY,
        };

        let mut dirty = self.dirty_trees.lock();
        let dir = dirty.entry(parent_ino).or_insert_with(|| {
            self.load_dir_for_ino(parent_ino).unwrap_or_default()
        });
        dir.insert(name, entry);
        Ok(())
    }

    /// Get a reference to the underlying store (for pipelined import).
    pub fn store(&self) -> &dyn BlobStore {
        self.store.as_ref()
    }

    /// Create a directory (and parents if needed).
    pub fn mkdir_p(&self, path: &str) -> Result<()> {
        let parts = Self::split_path(path);
        self.ensure_dirs(&parts)?;
        Ok(())
    }

    /// Create a symlink.
    pub fn symlink(&self, path: &str, target: &str) -> Result<()> {
        let parts = Self::split_path(path);
        if parts.is_empty() {
            return Err(FsError::AlreadyExists);
        }

        let name = parts.last().unwrap().clone();
        let dir_parts = &parts[..parts.len() - 1];
        let parent_ino = self.ensure_dirs(dir_parts)?;

        let now = now_ns();

        // Build inode with symlink target
        let inode_key = tree::build_inode(
            self.store.as_ref(),
            libc::S_IFLNK as u32 | 0o777,
            0, 0, 0, now, now, now, 1,
            schema::DataRef::None, &ZERO_KEY,
            Some(target),
        ).map_err(|e| FsError::Io(format!("build symlink inode: {e}")))?;

        let entry = DirEntry {
            name: name.clone(),
            file_type: schema::FileType::Symlink,
            mode: libc::S_IFLNK as u32 | 0o777,
            size: 0,
            mtime_ns: now,
            uid: 0,
            gid: 0,
            data_ref: schema::DataRef::None,
            data_key: ZERO_KEY,
            inode_key,
        };

        let mut dirty = self.dirty_trees.lock();
        let dir = dirty.entry(parent_ino).or_insert_with(|| {
            self.load_dir_for_ino(parent_ino).unwrap_or_default()
        });
        // Replace existing entry if present (unlink + symlink pattern)
        dir.insert(name, entry);
        Ok(())
    }

    /// Read a file's contents.
    pub fn read_file(&self, path: &str) -> Result<Vec<u8>> {
        let parts = Self::split_path(path);
        if parts.is_empty() {
            return Err(FsError::IsDirectory);
        }

        let name = parts.last().unwrap();
        let dir_parts = &parts[..parts.len() - 1];
        let parent_ino = self.resolve_ino(dir_parts)?;

        let dirty = self.dirty_trees.lock();
        let entry = if let Some(dir) = dirty.get(&parent_ino) {
            dir.get(name.as_str()).cloned().ok_or(FsError::NotFound)?
        } else {
            drop(dirty);
            let key = if parent_ino == ROOT_INO {
                self.head()?
            } else {
                return Err(FsError::NotFound);
            };
            let entries = self.load_from_cas(&key)?;
            entries.get(name.as_str()).cloned().ok_or(FsError::NotFound)?
        };

        if entry.file_type == schema::FileType::Directory {
            return Err(FsError::IsDirectory);
        }

        self.read_entry_data(&entry)
    }

    /// Get file/directory metadata without reading data.
    pub fn stat(&self, path: &str) -> Result<FileStat> {
        let parts = Self::split_path(path);

        if parts.is_empty() {
            // Root directory
            return Ok(FileStat {
                size: 0,
                mode: libc::S_IFDIR as u32 | 0o755,
                uid: 0,
                gid: 0,
                mtime_ns: 0,
                is_dir: true,
                is_symlink: false,
            });
        }

        let name = parts.last().unwrap();
        let dir_parts = &parts[..parts.len() - 1];
        let parent_ino = self.resolve_ino(dir_parts)?;

        let dirty = self.dirty_trees.lock();
        let entry = if let Some(dir) = dirty.get(&parent_ino) {
            dir.get(name.as_str()).cloned().ok_or(FsError::NotFound)?
        } else {
            drop(dirty);
            let key = if parent_ino == ROOT_INO {
                self.head()?
            } else {
                return Err(FsError::NotFound);
            };
            let entries = self.load_from_cas(&key)?;
            entries.get(name.as_str()).cloned().ok_or(FsError::NotFound)?
        };

        Ok(FileStat {
            size: entry.size,
            mode: entry.mode,
            uid: entry.uid,
            gid: entry.gid,
            mtime_ns: entry.mtime_ns,
            is_dir: entry.file_type == schema::FileType::Directory,
            is_symlink: entry.file_type == schema::FileType::Symlink,
        })
    }

    /// Check if a path exists.
    pub fn exists(&self, path: &str) -> bool {
        self.stat(path).is_ok()
    }

    /// Remove a file.
    pub fn unlink(&self, path: &str) -> Result<()> {
        let parts = Self::split_path(path);
        if parts.is_empty() {
            return Err(FsError::NotFound);
        }

        let name = parts.last().unwrap();
        let dir_parts = &parts[..parts.len() - 1];
        let parent_ino = self.resolve_ino(dir_parts)?;

        let mut dirty = self.dirty_trees.lock();
        let dir = dirty.entry(parent_ino).or_insert_with(|| {
            self.load_dir_for_ino(parent_ino).unwrap_or_default()
        });
        dir.remove(name.as_str()).ok_or(FsError::NotFound)?;
        Ok(())
    }

    /// List directory entries.
    pub fn readdir(&self, path: &str) -> Result<Vec<DirEntry>> {
        let parts = Self::split_path(path);
        let ino = self.resolve_ino(&parts)?;

        let dirty = self.dirty_trees.lock();
        if let Some(entries) = dirty.get(&ino) {
            return Ok(entries.values().cloned().collect());
        }
        drop(dirty);

        let key = if ino == ROOT_INO {
            self.head()?
        } else {
            return Err(FsError::Io("ino lookup not implemented for non-root".into()));
        };
        let entries = self.load_from_cas(&key)?;
        Ok(entries.into_values().collect())
    }

    /// Flush all dirty trees to CAS, update HEAD.
    ///
    /// Walks bottom-up: deepest directories are serialized first, then their
    /// parent entries are updated with the new tree keys, repeating until
    /// the root is reached and HEAD is set.
    pub fn flush(&self) -> Result<()> {
        let mut working = {
            let mut d = self.dirty_trees.lock();
            std::mem::take(&mut *d)
        };
        if working.is_empty() {
            return Ok(());
        }

        let parents = {
            let p = self.ino_parent.lock();
            p.clone()
        };

        // Compute depth of each dirty ino (distance to ROOT_INO)
        let mut depths: HashMap<u64, usize> = HashMap::new();
        for &ino in working.keys() {
            compute_depth(ino, &parents, &mut depths);
        }

        let mut processed: std::collections::HashSet<u64> = std::collections::HashSet::new();

        loop {
            let mut todo: Vec<u64> = working.keys()
                .filter(|ino| !processed.contains(ino))
                .copied()
                .collect();
            if todo.is_empty() {
                break;
            }

            // Ensure depths are computed for any newly added entries
            for &ino in &todo {
                if !depths.contains_key(&ino) {
                    compute_depth(ino, &parents, &mut depths);
                }
            }

            // Sort deepest first
            todo.sort_by(|a, b| {
                depths.get(b).unwrap_or(&0).cmp(depths.get(a).unwrap_or(&0))
            });

            for ino in todo {
                let entries_map = match working.remove(&ino) {
                    Some(e) => e,
                    None => continue,
                };

                let mut entries_vec: Vec<DirEntry> = entries_map.into_values().collect();
                let tree_key = tree::build_tree(self.store.as_ref(), &mut entries_vec)
                    .map_err(|e| FsError::Io(format!("flush build_tree: {e}")))?;

                if ino == ROOT_INO {
                    self.meta.set_head(&tree_key)
                        .map_err(|e| FsError::Io(format!("flush set_head: {e}")))?;
                    processed.insert(ino);
                    continue;
                }

                // Propagate new tree key up to parent
                if let Some((parent_ino, entry_name)) = parents.get(&ino) {
                    let parent_entries = if let Some(pe) = working.get_mut(parent_ino) {
                        pe
                    } else {
                        // Parent wasn't dirty yet — load from CAS and make it dirty
                        let loaded = self.load_dir_for_ino(*parent_ino).unwrap_or_default();
                        working.insert(*parent_ino, loaded);
                        working.get_mut(parent_ino).expect("just inserted")
                    };

                    if let Some(e) = parent_entries.get_mut(entry_name.as_str()) {
                        e.data_key = tree_key;
                    }
                }

                processed.insert(ino);
            }
        }

        // Flush the underlying store (seals packs, syncs data)
        self.store.flush().map_err(|e| FsError::Io(format!("store flush: {e}")))?;

        Ok(())
    }

    // --- Internal helpers ---

    fn read_entry_data(&self, entry: &DirEntry) -> Result<Vec<u8>> {
        match entry.data_ref {
            schema::DataRef::None => Ok(Vec::new()),
            schema::DataRef::Direct => {
                let data = self.store.get(&GetRequest::new(&entry.data_key))
                    .map_err(|e| FsError::Io(format!("store read: {e}")))?
                    .ok_or(FsError::NotFound)?;
                Ok(data.to_vec())
            }
            schema::DataRef::ChunkList => {
                let cl_data = self.store.get(&GetRequest::new(&entry.data_key))
                    .map_err(|e| FsError::Io(format!("store read chunk list: {e}")))?
                    .ok_or(FsError::NotFound)?;
                let chunk_list = tree::read_chunk_list(&cl_data)
                    .map_err(|e| FsError::Io(format!("bad chunk list: {e}")))?;
                let raw_keys = chunk_list.keys().ok_or(FsError::Io("no chunk keys".into()))?;
                let raw_bytes = raw_keys.bytes();
                let num_keys = raw_bytes.len() / 32;
                let mut keys = Vec::with_capacity(num_keys);
                for i in 0..num_keys {
                    let mut key = [0u8; 32];
                    key.copy_from_slice(&raw_bytes[i * 32..(i + 1) * 32]);
                    keys.push(key);
                }
                caci_store::read_chunks(self.store.as_ref(), &keys)
                    .map_err(|e| FsError::Io(format!("read chunks: {e}")))
            }
            _ => Err(FsError::Io("unsupported data ref type".into())),
        }
    }

    fn store_data(&self, data: &[u8]) -> Result<(schema::DataRef, Key)> {
        if data.is_empty() {
            return Ok((schema::DataRef::None, ZERO_KEY));
        }
        if data.len() <= self.chunk_size {
            let key = self.store.store(&StoreRequest::new(data))
                .map_err(|e| FsError::Io(format!("store: {e}")))?;
            Ok((schema::DataRef::Direct, key))
        } else {
            let result = caci_store::chunk_fixed(self.store.as_ref(), data, self.chunk_size)
                .map_err(|e| FsError::Io(format!("chunk: {e}")))?;
            match result {
                caci_store::ChunkResult::Single(key) => Ok((schema::DataRef::Direct, key)),
                caci_store::ChunkResult::Multiple(keys) => {
                    let cl_key = tree::build_chunk_list(
                        self.store.as_ref(),
                        schema::ChunkAlgorithm::Fixed,
                        self.chunk_size as u32,
                        &keys,
                    ).map_err(|e| FsError::Io(format!("build chunk list: {e}")))?;
                    Ok((schema::DataRef::ChunkList, cl_key))
                }
            }
        }
    }

    fn ensure_dirs(&self, parts: &[String]) -> Result<u64> {
        if parts.is_empty() {
            return Ok(ROOT_INO);
        }

        let mut current_ino = ROOT_INO;
        let mut dirty = self.dirty_trees.lock();
        // Collect new parent→child relationships to register after releasing the lock
        let mut new_parents: Vec<(u64, u64, String)> = Vec::new();

        for part in parts {
            let dir = dirty.entry(current_ino).or_insert_with(|| {
                self.load_dir_for_ino(current_ino).unwrap_or_default()
            });

            if let Some(entry) = dir.get(part.as_str()) {
                if entry.file_type != schema::FileType::Directory {
                    return Err(FsError::NotADirectory);
                }
                let ref_key = if entry.inode_key != ZERO_KEY { entry.inode_key } else { entry.data_key };
                current_ino = caci_store::key_to_ino(&ref_key);
            } else {
                // Create directory.
                // Use a unique inode_key so each directory gets a distinct ino,
                // even though all empty directories share the same data_key
                // (content-addressed: same empty tree = same key).
                let now = now_ns();
                let dir_ino_key = hash(format!("{current_ino}/{part}/{now}").as_bytes());
                let new_ino = caci_store::key_to_ino(&dir_ino_key);

                let entry = DirEntry {
                    name: part.clone(),
                    file_type: schema::FileType::Directory,
                    mode: libc::S_IFDIR as u32 | 0o755,
                    size: 0,
                    mtime_ns: now,
                    uid: 0,
                    gid: 0,
                    data_ref: schema::DataRef::Direct,
                    data_key: self.empty_tree_key,
                    inode_key: dir_ino_key,
                };
                dir.insert(part.clone(), entry);
                new_parents.push((new_ino, current_ino, part.clone()));
                current_ino = new_ino;
            }
        }
        drop(dirty);

        if !new_parents.is_empty() {
            let mut parents = self.ino_parent.lock();
            for (child_ino, parent_ino, name) in new_parents {
                parents.insert(child_ino, (parent_ino, name));
            }
        }

        Ok(current_ino)
    }

    fn resolve_ino(&self, parts: &[String]) -> Result<u64> {
        if parts.is_empty() {
            return Ok(ROOT_INO);
        }
        // For now, just walk the dirty tree
        let mut current_ino = ROOT_INO;
        let dirty = self.dirty_trees.lock();

        for part in parts {
            let dir = dirty.get(&current_ino)
                .ok_or(FsError::NotFound)?;
            let entry = dir.get(part.as_str())
                .ok_or(FsError::NotFound)?;
            let ref_key = if entry.inode_key != ZERO_KEY { entry.inode_key } else { entry.data_key };
            current_ino = caci_store::key_to_ino(&ref_key);
        }
        Ok(current_ino)
    }

    fn load_dir_for_ino(&self, ino: u64) -> Result<HashMap<String, DirEntry>> {
        if ino == ROOT_INO {
            let key = self.head()?;
            return self.load_from_cas(&key);
        }
        // For non-root, we'd need ino → key mapping.
        // For the userspace API, we primarily work with paths, so this is rarely needed.
        Ok(HashMap::new())
    }
}

/// Compute depth of an ino in the parent chain (ROOT_INO = 0).
fn compute_depth(
    ino: u64,
    parents: &HashMap<u64, (u64, String)>,
    depths: &mut HashMap<u64, usize>,
) {
    if depths.contains_key(&ino) {
        return;
    }
    if ino == ROOT_INO {
        depths.insert(ino, 0);
        return;
    }
    if let Some((parent_ino, _)) = parents.get(&ino) {
        compute_depth(*parent_ino, parents, depths);
        let parent_depth = depths.get(parent_ino).copied().unwrap_or(0);
        depths.insert(ino, parent_depth + 1);
    } else {
        depths.insert(ino, 0);
    }
}

fn now_ns() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::DEFAULT_CHUNK_SIZE;

    fn temp_fs() -> CaciFilesystem {
        use caci_store_file::FileStore;
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::path::PathBuf::from("/tmp/opencode/caci-fs-api-test")
            .join(format!("{}_{}", std::process::id(), id));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(dir.join("blobs")).unwrap();
        let store = FileStore::new(dir.join("blobs")).unwrap();
        let meta = MetadataStore::open(dir.join("meta")).unwrap();
        CaciFilesystem::open(Box::new(store), meta, DEFAULT_CHUNK_SIZE).unwrap()
    }

    #[test]
    fn write_and_readdir() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        fs.write_file("/hello.txt", b"hello world", 0o644)?;
        let entries = fs.readdir("/")?;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].name, "hello.txt");
        assert_eq!(entries[0].size, 11);
        Ok(())
    }

    #[test]
    fn mkdir_and_nested_write() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        fs.write_file("/a/b/c/file.txt", b"nested", 0o644)?;
        let root = fs.readdir("/")?;
        assert!(root.iter().any(|e| e.name == "a"));
        Ok(())
    }

    #[test]
    fn symlink_create() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        fs.write_file("/target.txt", b"target", 0o644)?;
        fs.symlink("/link.txt", "target.txt")?;
        let entries = fs.readdir("/")?;
        assert_eq!(entries.len(), 2);
        let link = entries.iter().find(|e| e.name == "link.txt").unwrap();
        assert_eq!(link.file_type, schema::FileType::Symlink);
        Ok(())
    }

    #[test]
    fn unlink_file() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        fs.write_file("/deleteme.txt", b"gone", 0o644)?;
        assert_eq!(fs.readdir("/")?.len(), 1);
        fs.unlink("/deleteme.txt")?;
        assert_eq!(fs.readdir("/")?.len(), 0);
        Ok(())
    }

    #[test]
    fn flush_persists() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        fs.write_file("/persist.txt", b"saved", 0o644)?;
        fs.flush()?;
        // After flush, the data should be in CAS
        let entries = fs.readdir("/")?;
        assert_eq!(entries.len(), 1);
        Ok(())
    }

    #[test]
    fn read_file_roundtrip() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        let data = b"hello content-addressed world";
        fs.write_file("/test.txt", data, 0o644)?;
        let got = fs.read_file("/test.txt")?;
        assert_eq!(&got, data);
        Ok(())
    }

    #[test]
    fn read_large_file() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        let data: Vec<u8> = (0..500_000).map(|i| (i % 256) as u8).collect();
        fs.write_file("/big.bin", &data, 0o644)?;
        let got = fs.read_file("/big.bin")?;
        assert_eq!(got.len(), data.len());
        assert_eq!(got, data);
        Ok(())
    }

    #[test]
    fn stat_file() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        fs.write_file("/hello.txt", b"hello", 0o644)?;
        let st = fs.stat("/hello.txt")?;
        assert_eq!(st.size, 5);
        assert!(!st.is_dir);
        assert!(!st.is_symlink);
        Ok(())
    }

    #[test]
    fn stat_dir() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        fs.mkdir_p("/mydir")?;
        let st = fs.stat("/mydir")?;
        assert!(st.is_dir);
        Ok(())
    }

    #[test]
    fn stat_root() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        let st = fs.stat("/")?;
        assert!(st.is_dir);
        Ok(())
    }

    #[test]
    fn stat_not_found() {
        let fs = temp_fs();
        assert!(fs.stat("/nope").is_err());
    }

    #[test]
    fn exists_check() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        assert!(!fs.exists("/foo.txt"));
        fs.write_file("/foo.txt", b"x", 0o644)?;
        assert!(fs.exists("/foo.txt"));
        Ok(())
    }

    #[test]
    fn read_after_flush() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        fs.write_file("/persist.txt", b"saved data", 0o644)?;
        fs.flush()?;
        let got = fs.read_file("/persist.txt")?;
        assert_eq!(&got, b"saved data");
        Ok(())
    }

    #[test]
    fn symlink_replaces_file() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let fs = temp_fs();
        fs.write_file("/foo.txt", b"regular file", 0o644)?;
        fs.symlink("/foo.txt", "target")?;
        let entries = fs.readdir("/")?;
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].file_type, schema::FileType::Symlink);
        Ok(())
    }
}
