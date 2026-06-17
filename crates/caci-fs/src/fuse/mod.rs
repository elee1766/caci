//! FUSE filesystem implementation for CACI using fuser.

pub mod helpers;

use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use caci_store::Mutex;
use std::time::Duration;

use fuser::{
    AccessFlags, Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags,
    Generation, INodeNo, KernelConfig, LockOwner, MountOption, OpenFlags, ReplyAttr,
    ReplyCreate, ReplyData, ReplyDirectory, ReplyDirectoryPlus, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyWrite,
    RenameFlags, Request, SessionACL, TimeOrNow, WriteFlags,
};
use std::time::SystemTime;
use tracing::{debug, error, info, warn};

use crate::generated::caci::fs as schema;
use crate::metadata::MetadataStore;
use crate::tree::{self, DirEntry};
use caci_store::{BlobStore, BlobStorePath, ChunkResult, Key, ZERO_KEY, chunk_fixed, key_to_ino, read_chunks};
use caci_store::GetRequest;

use helpers::{
    OpenFile, dir_attr, entry_to_attr, inode_to_attr,
    mode_to_schema_filetype, now_ns, schema_to_filetype,
};

/// Cache timeout for entry and attribute lookups.
/// Content-addressed data is immutable, so we can cache aggressively.
/// The kernel won't re-ask for lookups/attrs until this expires.
const TTL: Duration = Duration::from_secs(3600); // 1 hour
const GEN0: Generation = Generation(0);
const ROOT_INO: u64 = 1;
const SNAPSHOTS_DIR_INO: u64 = 2;
const SNAPSHOT_INO_FLAG: u64 = 0x4000_0000_0000_0000;

/// Convert an i32 errno to fuser Errno.
fn errno(e: i32) -> Errno {
    Errno::from(io::Error::from_raw_os_error(e))
}

pub struct CaciFs {
    store: Box<dyn BlobStore + Send + Sync>,
    passthrough_store: Option<Arc<dyn BlobStorePath + Send + Sync>>,
    /// Store that can provide raw fds for passthrough (e.g., Unix socket client).
    fd_store: Option<Arc<dyn caci_store::BlobStoreFd + Send + Sync>>,
    meta: MetadataStore,
    open_files: Mutex<HashMap<u64, OpenFile>>,
    next_fh: AtomicU64,
    ino_to_key: Mutex<HashMap<u64, Key>>,
    ino_parent: Mutex<HashMap<u64, (u64, String)>>,
    snapshot_roots: Mutex<HashMap<u64, (String, Key)>>,
    chunk_size: usize,
    /// In-memory directory trees modified since last flush to CAS.
    /// Dirty directory trees — modified since last flush to CAS.
    /// Keyed by inode number, value is name → entry map for O(1) lookups.
    dirty_trees: Mutex<HashMap<u64, HashMap<String, DirEntry>>>,
    /// Cached DirEntry for each known inode.
    ino_to_entry: Mutex<HashMap<u64, DirEntry>>,
    /// Cached tree blobs: ino → parsed directory entries.
    /// Avoids re-reading + deserializing tree blobs from CAS on every
    /// LOOKUP and readdir continuation. CAS data is immutable so this
    /// cache never needs invalidation (only dirty trees override it).
    tree_cache: Mutex<HashMap<u64, HashMap<String, DirEntry>>>,
    /// Whether to expose the virtual `.snapshots` directory in the root.
    /// Defaults to false; enable with `--snapshots-dir` on mount.
    show_snapshots: bool,
}

impl CaciFs {
    fn new(
        store: Box<dyn BlobStore + Send + Sync>,
        passthrough_store: Option<Arc<dyn BlobStorePath + Send + Sync>>,
        fd_store: Option<Arc<dyn caci_store::BlobStoreFd + Send + Sync>>,
        meta: MetadataStore,
        chunk_size: usize,
        show_snapshots: bool,
    ) -> Self {
        Self {
            store,
            passthrough_store,
            fd_store,
            meta,
            open_files: Mutex::new(HashMap::new()),
            next_fh: AtomicU64::new(1),
            ino_to_key: Mutex::new(HashMap::new()),
            ino_parent: Mutex::new(HashMap::new()),
            snapshot_roots: Mutex::new(HashMap::new()),
            chunk_size,
            dirty_trees: Mutex::new(HashMap::new()),
            ino_to_entry: Mutex::new(HashMap::new()),
            tree_cache: Mutex::new(HashMap::new()),
            show_snapshots,
        }
    }

    fn is_snapshot_ino(&self, ino: u64) -> bool {
        ino == SNAPSHOTS_DIR_INO || (ino & SNAPSHOT_INO_FLAG) != 0
    }

    fn snapshot_ino(key: &Key) -> u64 {
        key_to_ino(key) | SNAPSHOT_INO_FLAG
    }

    fn snapshot_root_tree_key(&self, ino: u64) -> Option<Key> {
        self.snapshot_roots.lock().get(&ino).map(|(_, k)| *k)
    }

    fn alloc_fh(&self) -> u64 {
        self.next_fh.fetch_add(1, Ordering::Relaxed)
    }

    fn ino_key(&self, ino: u64) -> Option<Key> {
        if ino == ROOT_INO {
            return self.meta.get_head().ok();
        }
        self.ino_to_key.lock().get(&ino).copied()
    }

    fn register_ino(&self, key: &Key, ino: u64) {
        self.ino_to_key.lock().insert(ino, *key);
    }

    fn register_parent(&self, child_ino: u64, parent_ino: u64, name: &str) {
        self.ino_parent
            .lock()
            .insert(child_ino, (parent_ino, name.to_string()));
    }

    fn cache_entry(&self, ino: u64, entry: &DirEntry) {
        self.ino_to_entry.lock().insert(ino, entry.clone());
    }

    fn cached_entry(&self, ino: u64) -> Option<DirEntry> {
        self.ino_to_entry.lock().get(&ino).cloned()
    }

    fn read_inode_data(&self, inode_key: &Key) -> Result<Vec<u8>, i32> {
        self.store
            .get(&GetRequest::new(inode_key))
            .map_err(|e| {
                error!("store get error: {e}");
                libc::EIO
            })?
            .map(|b| b.to_vec())
            .ok_or(libc::ENOENT)
    }

    fn inode_attr(&self, ino: u64, _inode_key: &Key) -> Result<FileAttr, i32> {
        if let Some(entry) = self.cached_entry(ino) {
            return Ok(entry_to_attr(ino, &entry));
        }
        let data = self.read_inode_data(_inode_key)?;
        let inode = tree::read_inode(&data).map_err(|e| {
            error!("invalid inode data: {e}");
            libc::EIO
        })?;
        Ok(inode_to_attr(ino, &inode))
    }

    /// Read file data using the given data_ref/data_key pair.
    fn read_data_by_ref(
        &self,
        data_ref: schema::DataRef,
        data_key: &Key,
    ) -> Result<Vec<u8>, i32> {
        match data_ref {
            schema::DataRef::None => Ok(Vec::new()),
            schema::DataRef::Direct => {
                if *data_key == ZERO_KEY {
                    return Ok(Vec::new());
                }
                self.store
                    .get(&GetRequest::new(data_key))
                    .map_err(|e| {
                        error!("store read: {e}");
                        libc::EIO
                    })?
                    .map(|b| b.to_vec())
                    .ok_or_else(|| {
                        error!("data blob missing");
                        libc::EIO
                    })
            }
            schema::DataRef::ChunkList => {
                if *data_key == ZERO_KEY {
                    return Ok(Vec::new());
                }
                let cl_data = self
                    .store
                    .get(&GetRequest::new(data_key))
                    .map_err(|e| {
                        error!("store read chunklist: {e}");
                        libc::EIO
                    })?
                    .ok_or_else(|| {
                        error!("chunk list blob missing");
                        libc::EIO
                    })?;
                let cl = tree::read_chunk_list(&cl_data).map_err(|e| {
                    error!("invalid chunk list: {e}");
                    libc::EIO
                })?;
                let keys = tree::extract_chunk_keys(&cl).map_err(|e| {
                    error!("bad chunk keys: {e}");
                    libc::EIO
                })?;
                read_chunks(&self.store, &keys).map_err(|e| {
                    error!("read chunks: {e}");
                    libc::EIO
                })
            }
            _ => {
                error!("unknown data_ref variant");
                Err(libc::EIO)
            }
        }
    }

    fn read_file_data_for_ino(&self, ino: u64) -> Result<Vec<u8>, i32> {
        if let Some(entry) = self.cached_entry(ino) {
            return self.read_data_by_ref(entry.data_ref, &entry.data_key);
        }
        let inode_key = self.ino_key(ino).ok_or(libc::ENOENT)?;
        let inode_data = self.read_inode_data(&inode_key)?;
        let inode = tree::read_inode(&inode_data).map_err(|e| {
            error!("invalid inode: {e}");
            libc::EIO
        })?;
        let data_key = tree::extract_key(inode.data_key()).map_err(|e| {
            error!("bad data_key: {e}");
            libc::EIO
        })?;
        self.read_data_by_ref(inode.data_ref(), &data_key)
    }

    /// Legacy: read file data via inode key (used by setattr truncation).
    fn read_file_data(&self, inode_key: &Key) -> Result<Vec<u8>, i32> {
        let inode_data = self.read_inode_data(inode_key)?;
        let inode = tree::read_inode(&inode_data).map_err(|e| {
            error!("invalid inode: {e}");
            libc::EIO
        })?;
        let data_key = tree::extract_key(inode.data_key()).map_err(|e| {
            error!("bad data_key: {e}");
            libc::EIO
        })?;
        self.read_data_by_ref(inode.data_ref(), &data_key)
    }

    fn dir_tree_key(&self, ino: u64) -> Result<Key, i32> {
        if ino == ROOT_INO {
            return self.meta.get_head().map_err(|e| {
                error!("get_head: {e}");
                libc::EIO
            });
        }
        if ino == SNAPSHOTS_DIR_INO {
            return Err(libc::ENOENT);
        }
        if let Some(tree_key) = self.snapshot_root_tree_key(ino) {
            return Ok(tree_key);
        }
        if let Some(entry) = self.cached_entry(ino) {
            return Ok(entry.data_key);
        }
        let inode_key = self.ino_key(ino).ok_or(libc::ENOENT)?;
        let data = self.read_inode_data(&inode_key)?;
        let inode = tree::read_inode(&data).map_err(|e| {
            error!("bad inode: {e}");
            libc::EIO
        })?;
        tree::extract_key(inode.data_key()).map_err(|e| {
            error!("bad data key: {e}");
            libc::EIO
        })
    }

    fn load_tree_entries_from_cas(&self, tree_key: &Key) -> Result<HashMap<String, DirEntry>, i32> {
        let data = self
            .store
            .get(&GetRequest::new(tree_key))
            .map_err(|e| {
                error!("store read tree: {e}");
                libc::EIO
            })?
            .ok_or(libc::ENOENT)?;
        let entries_vec = tree::read_tree_entries(&data).map_err(|e| {
            error!("bad tree: {e}");
            libc::EIO
        })?;
        Ok(entries_vec.into_iter().map(|e| (e.name.clone(), e)).collect())
    }

    /// Read directory entries for an ino, checking caches in order:
    /// 1. dirty_trees (in-memory modifications)
    /// 2. tree_cache (previously loaded from CAS)
    /// 3. CAS (cold read, result cached in tree_cache)
    fn read_tree_entries_for_ino(&self, ino: u64) -> Result<HashMap<String, DirEntry>, i32> {
        if let Some(entries) = self.dirty_trees.lock().get(&ino) {
            return Ok(entries.clone());
        }
        // Check tree cache
        if let Some(entries) = self.tree_cache.lock().get(&ino) {
            return Ok(entries.clone());
        }
        let tree_key = self.dir_tree_key(ino)?;
        let entries = self.load_tree_entries_from_cas(&tree_key)?;
        // Cache for future lookups
        self.tree_cache.lock().insert(ino, entries.clone());
        Ok(entries)
    }

    /// Look up a single entry by name in a directory, using caches.
    fn lookup_entry_for_ino(&self, dir_ino: u64, name: &str) -> Result<DirEntry, i32> {
        if let Some(entries) = self.dirty_trees.lock().get(&dir_ino) {
            return entries.get(name).cloned().ok_or(libc::ENOENT);
        }
        // Check tree cache
        {
            let cache = self.tree_cache.lock();
            if let Some(entries) = cache.get(&dir_ino) {
                return entries.get(name).cloned().ok_or(libc::ENOENT);
            }
        }
        // Cold path: load from CAS and cache the full tree
        let tree_key = self.dir_tree_key(dir_ino)?;
        let entries = self.load_tree_entries_from_cas(&tree_key)?;
        let result = entries.get(name).cloned().ok_or(libc::ENOENT);
        self.tree_cache.lock().insert(dir_ino, entries);
        result
    }

    fn store_file_data(&self, data: &[u8]) -> Result<(schema::DataRef, Key), i32> {
        if data.is_empty() {
            return Ok((schema::DataRef::None, ZERO_KEY));
        }
        let result = chunk_fixed(&self.store, data, self.chunk_size).map_err(|e| {
            error!("chunking error: {e}");
            libc::EIO
        })?;
        match result {
            ChunkResult::Single(key) => Ok((schema::DataRef::Direct, key)),
            ChunkResult::Multiple(keys) => {
                let cl_key = tree::build_chunk_list(
                    &self.store,
                    schema::ChunkAlgorithm::Fixed,
                    self.chunk_size as u32,
                    &keys,
                )
                .map_err(|e| {
                    error!("build chunk list: {e}");
                    libc::EIO
                })?;
                Ok((schema::DataRef::ChunkList, cl_key))
            }
        }
    }

    fn rebuild_inode_with_data(
        &self,
        old_inode_key: &Key,
        data_ref: schema::DataRef,
        data_key: &Key,
        new_size: u64,
    ) -> Result<Key, i32> {
        let old_data = self.read_inode_data(old_inode_key)?;
        let old = tree::read_inode(&old_data).map_err(|e| {
            error!("bad inode: {e}");
            libc::EIO
        })?;
        let now = now_ns();
        tree::build_inode(
            &self.store,
            old.mode(),
            old.uid(),
            old.gid(),
            new_size,
            now,
            old.atime_ns(),
            now,
            old.nlink(),
            data_ref,
            data_key,
            old.symlink_target(),
        )
        .map_err(|e| {
            error!("build inode: {e}");
            libc::EIO
        })
    }

    fn update_entry_full(
        &self,
        parent_ino: u64,
        name: &str,
        new_entry: Option<DirEntry>,
    ) -> Result<(), i32> {
        let mut dirty = self.dirty_trees.lock();
        let entries = if let Some(existing) = dirty.get_mut(&parent_ino) {
            existing
        } else {
            let tree_key = self.dir_tree_key(parent_ino)?;
            let loaded = self.load_tree_entries_from_cas(&tree_key)?;
            dirty.insert(parent_ino, loaded);
            dirty.get_mut(&parent_ino).expect("just inserted")
        };
        match new_entry {
            None => {
                if entries.remove(name).is_none() {
                    return Err(libc::ENOENT);
                }
            }
            Some(entry) => {
                entries.insert(name.to_string(), entry);
            }
        }
        Ok(())
    }

    fn update_entry(
        &self,
        parent_ino: u64,
        name: &str,
        new_inode_key: Option<Key>,
        file_type: schema::FileType,
    ) -> Result<(), i32> {
        let key = match new_inode_key {
            None => return self.update_entry_full(parent_ino, name, None),
            Some(k) => k,
        };
        let mut dirty = self.dirty_trees.lock();
        let entries = if let Some(existing) = dirty.get_mut(&parent_ino) {
            existing
        } else {
            let tree_key = self.dir_tree_key(parent_ino)?;
            let loaded = self.load_tree_entries_from_cas(&tree_key)?;
            dirty.insert(parent_ino, loaded);
            dirty.get_mut(&parent_ino).expect("just inserted")
        };
        if let Some(existing) = entries.get_mut(name) {
            existing.inode_key = key;
            existing.file_type = file_type;
        } else {
            entries.insert(name.to_string(), DirEntry {
                name: name.to_string(),
                file_type,
                mode: 0,
                size: 0,
                mtime_ns: 0,
                uid: 0,
                gid: 0,
                data_ref: schema::DataRef::None,
                data_key: ZERO_KEY,
                inode_key: key,
            });
        }
        Ok(())
    }

    /// Flush all dirty open files, then rebuild all dirty trees and propagate
    /// COW changes up to root, updating HEAD exactly once.
    pub(crate) fn flush_to_cas(&self) -> Result<(), i32> {
        self.flush_all_dirty_open_files()?;

        let dirty = {
            let mut d = self.dirty_trees.lock();
            std::mem::take(&mut *d)
        };
        if dirty.is_empty() {
            return Ok(());
        }

        let mut depths: HashMap<u64, usize> = HashMap::new();
        for &ino in dirty.keys() {
            self.compute_depth(ino, &mut depths);
        }

        let mut new_tree_keys: HashMap<u64, Key> = HashMap::new();
        let mut working_trees = dirty;
        let mut processed: HashSet<u64> = HashSet::new();

        loop {
            let mut todo: Vec<u64> = working_trees
                .keys()
                .filter(|ino| !processed.contains(ino))
                .copied()
                .collect();
            if todo.is_empty() {
                break;
            }
            for &ino in &todo {
                if !depths.contains_key(&ino) {
                    self.compute_depth(ino, &mut depths);
                }
            }
            todo.sort_by(|a, b| {
                depths.get(b).unwrap_or(&0).cmp(depths.get(a).unwrap_or(&0))
            });

            for ino in todo {
                let entries_map = match working_trees.remove(&ino) {
                    Some(e) => e,
                    None => continue,
                };
                // Convert HashMap to Vec for build_tree
                let mut entries_vec: Vec<DirEntry> = entries_map.into_values().collect();
                let tree_key =
                    tree::build_tree(&self.store, &mut entries_vec).map_err(|e| {
                        error!("flush build_tree: {e}");
                        libc::EIO
                    })?;
                new_tree_keys.insert(ino, tree_key);

                if ino == ROOT_INO {
                    processed.insert(ino);
                    continue;
                }

                self.register_ino(&tree_key, ino);
                self.ino_to_key.lock().insert(ino, tree_key);

                {
                    let mut cache = self.ino_to_entry.lock();
                    if let Some(entry) = cache.get_mut(&ino) {
                        entry.data_key = tree_key;
                    }
                }

                let parent_info = self.ino_parent.lock().get(&ino).cloned();
                if let Some((parent_ino, entry_name)) = parent_info {
                    let parent_entries = if let Some(pe) = working_trees.get_mut(&parent_ino) {
                        pe
                    } else {
                        let parent_tree_key = self.dir_tree_key(parent_ino)?;
                        let loaded = self.load_tree_entries_from_cas(&parent_tree_key)?;
                        working_trees.insert(parent_ino, loaded);
                        working_trees.get_mut(&parent_ino).expect("just inserted")
                    };
                    if let Some(e) = parent_entries.get_mut(&entry_name) {
                        e.data_key = tree_key;
                    } else {
                        if let Some(cached) = self.cached_entry(ino) {
                            let mut new_entry = cached.clone();
                            new_entry.data_key = tree_key;
                            parent_entries.insert(entry_name.clone(), new_entry);
                        } else {
                            error!(
                                "flush: parent entry '{}' not found in parent ino {} and no cache",
                                entry_name, parent_ino
                            );
                        }
                    }
                }
                processed.insert(ino);
            }
        }

        if let Some(&root_tree_key) = new_tree_keys.get(&ROOT_INO) {
            self.meta.set_head(&root_tree_key).map_err(|e| {
                error!("flush set_head: {e}");
                libc::EIO
            })?;
        } else if working_trees.contains_key(&ROOT_INO) {
            let entries_map = working_trees.remove(&ROOT_INO).expect("just checked contains_key");
            let mut entries: Vec<DirEntry> = entries_map.into_values().collect();
            let tree_key = tree::build_tree(&self.store, &mut entries).map_err(|e| {
                error!("flush build root tree: {e}");
                libc::EIO
            })?;
            self.meta.set_head(&tree_key).map_err(|e| {
                error!("flush set_head: {e}");
                libc::EIO
            })?;
        }

        // Invalidate tree cache for all flushed inos — their tree keys changed
        {
            let mut cache = self.tree_cache.lock();
            for &ino in &processed {
                cache.remove(&ino);
            }
        }

        Ok(())
    }

    fn compute_depth(&self, ino: u64, depths: &mut HashMap<u64, usize>) {
        if depths.contains_key(&ino) {
            return;
        }
        if ino == ROOT_INO {
            depths.insert(ROOT_INO, 0);
            return;
        }
        let parent_info = self.ino_parent.lock().get(&ino).cloned();
        match parent_info {
            Some((parent_ino, _)) => {
                self.compute_depth(parent_ino, depths);
                let parent_depth = depths.get(&parent_ino).copied().unwrap_or(0);
                depths.insert(ino, parent_depth + 1);
            }
            None => {
                depths.insert(ino, 0);
            }
        }
    }

    fn flush_all_dirty_open_files(&self) -> Result<(), i32> {
        let dirty_fhs: Vec<u64> = {
            let files = self.open_files.lock();
            files
                .iter()
                .filter(|(_, of)| of.dirty)
                .map(|(&fh, _)| fh)
                .collect()
        };
        for fh in dirty_fhs {
            self.flush_open_file_data(fh)?;
        }
        Ok(())
    }

    fn flush_open_file_data(&self, fh: u64) -> Result<(), i32> {
        let (old_key, ino, data, dirty) = {
            let files = self.open_files.lock();
            match files.get(&fh) {
                Some(of) => {
                    let ino = key_to_ino(&of.key);
                    (of.key, ino, of.data.clone(), of.dirty)
                }
                None => return Ok(()),
            }
        };
        if !dirty {
            return Ok(());
        }
        let file_data = data.unwrap_or_default();
        let (data_ref, data_key) = self.store_file_data(&file_data)?;
        let new_size = file_data.len() as u64;
        let now = now_ns();

        let updated_entry = {
            let mut cache = self.ino_to_entry.lock();
            if let Some(entry) = cache.get_mut(&ino) {
                entry.data_ref = data_ref;
                entry.data_key = data_key;
                entry.size = new_size;
                entry.mtime_ns = now;
                Some(entry.clone())
            } else {
                None
            }
        };

        let parent_info = self.ino_parent.lock().get(&ino).cloned();
        if let Some((parent_ino, ref entry_name)) = parent_info {
            if let Some(ref entry) = updated_entry {
                self.update_entry_full(parent_ino, entry_name, Some(entry.clone()))?;
            } else {
                let new_inode_key =
                    self.rebuild_inode_with_data(&old_key, data_ref, &data_key, new_size)?;
                let new_ino = key_to_ino(&new_inode_key);
                self.register_ino(&new_inode_key, new_ino);
                self.ino_to_key.lock().insert(ino, new_inode_key);
                self.register_parent(new_ino, parent_ino, entry_name);
                self.update_entry(
                    parent_ino,
                    entry_name,
                    Some(new_inode_key),
                    schema::FileType::Regular,
                )?;
                {
                    let mut files = self.open_files.lock();
                    if let Some(of) = files.get_mut(&fh) {
                        of.key = new_inode_key;
                        of.dirty = false;
                    }
                }
                return Ok(());
            }
        }

        {
            let mut files = self.open_files.lock();
            if let Some(of) = files.get_mut(&fh) {
                of.dirty = false;
            }
        }
        Ok(())
    }

    fn flush_open_file(&self, fh: u64) -> Result<(), i32> {
        // Only flush the file's data to CAS and update dirty_trees.
        // Do NOT call flush_to_cas here — tree propagation is deferred
        // to fsync/destroy to avoid races between concurrent file releases.
        self.flush_open_file_data(fh)
    }

    fn create_node(
        &self,
        req: &Request,
        parent: u64,
        name: &str,
        mode: u32,
        file_type: schema::FileType,
        symlink_target: Option<&str>,
    ) -> Result<(Key, u64, FileAttr), i32> {
        let entries = self.read_tree_entries_for_ino(parent)?;
        if entries.contains_key(name) {
            return Err(libc::EEXIST);
        }
        let now = now_ns();
        let uid = req.uid();
        let gid = req.gid();
        let (data_ref, data_key) = if file_type == schema::FileType::Directory {
            let empty_tree_key = tree::build_tree(&self.store, &mut []).map_err(|e| {
                error!("build empty tree: {e}");
                libc::EIO
            })?;
            (schema::DataRef::Direct, empty_tree_key)
        } else {
            (schema::DataRef::None, ZERO_KEY)
        };

        let inode_key = if symlink_target.is_some() {
            let nlink = 1;
            tree::build_inode(
                &self.store,
                mode,
                uid,
                gid,
                0,
                now,
                now,
                now,
                nlink,
                data_ref,
                &data_key,
                symlink_target,
            )
            .map_err(|e| {
                error!("build inode: {e}");
                libc::EIO
            })?
        } else {
            ZERO_KEY
        };

        let dir_entry = DirEntry {
            name: name.to_string(),
            file_type,
            mode,
            size: 0,
            mtime_ns: now,
            uid,
            gid,
            data_ref,
            data_key,
            inode_key,
        };

        let ino_key = if inode_key != ZERO_KEY {
            inode_key
        } else if file_type == schema::FileType::Directory {
            caci_store::hash(format!("{parent}/{name}/{now}").as_bytes())
        } else {
            let nlink = 1;
            tree::build_inode(
                &self.store,
                mode,
                uid,
                gid,
                0,
                now,
                now,
                now,
                nlink,
                data_ref,
                &data_key,
                None,
            )
            .map_err(|e| {
                error!("build inode: {e}");
                libc::EIO
            })?
        };

        let ino = key_to_ino(&ino_key);
        self.register_ino(&ino_key, ino);
        self.register_parent(ino, parent, name);
        self.cache_entry(ino, &dir_entry);
        let mut entry_with_inode = dir_entry.clone();
        entry_with_inode.inode_key = ino_key;
        self.update_entry_full(parent, name, Some(entry_with_inode))?;
        let attr = entry_to_attr(ino, &dir_entry);
        Ok((ino_key, ino, attr))
    }
    /// Try to get a backing file for passthrough reads.
    /// For Direct refs: returns the blob file directly.
    /// For ChunkList refs: assembles chunks into an O_TMPFILE in /dev/shm using splice.
    fn try_passthrough_file(&self, entry: &DirEntry) -> Option<std::fs::File> {
        let store = self.passthrough_store.as_ref()?;

        match entry.data_ref {
            schema::DataRef::Direct => {
                let path = store.blob_path(&entry.data_key)?;
                std::fs::File::open(path).ok()
            }
            schema::DataRef::ChunkList => {
                self.assemble_chunklist_tmpfile(store, &entry.data_key)
            }
            _ => None,
        }
    }

    /// Assemble a ChunkList into a single O_TMPFILE using splice for zero-copy.
    fn assemble_chunklist_tmpfile(
        &self,
        path_store: &Arc<dyn BlobStorePath + Send + Sync>,
        chunk_list_key: &Key,
    ) -> Option<std::fs::File> {
        use std::os::unix::io::{AsRawFd, FromRawFd};

        // Read the chunk list blob to get individual chunk keys
        let cl_data = self.store.get(&GetRequest::new(chunk_list_key)).ok()??;
        let cl = tree::read_chunk_list(&cl_data).ok()?;
        let chunk_keys = tree::extract_chunk_keys(&cl).ok()?;

        if chunk_keys.is_empty() {
            return None;
        }

        // Create O_TMPFILE in /dev/shm (RAM-backed, invisible)
        let tmpfd = unsafe {
            libc::open(
                b"/dev/shm\0".as_ptr() as *const libc::c_char,
                libc::O_RDWR | libc::O_TMPFILE | libc::O_EXCL,
                libc::S_IRUSR | libc::S_IWUSR,
            )
        };
        if tmpfd < 0 {
            // /dev/shm might not exist, try /tmp
            let tmpfd = unsafe {
                libc::open(
                    b"/tmp\0".as_ptr() as *const libc::c_char,
                    libc::O_RDWR | libc::O_TMPFILE | libc::O_EXCL,
                    libc::S_IRUSR | libc::S_IWUSR,
                )
            };
            if tmpfd < 0 {
                debug!("O_TMPFILE not supported");
                return None;
            }
            return self.splice_chunks_into_fd(tmpfd, path_store, &chunk_keys);
        }

        self.splice_chunks_into_fd(tmpfd, path_store, &chunk_keys)
    }

    /// Splice chunk blob files into a destination fd using pipe-based zero-copy.
    fn splice_chunks_into_fd(
        &self,
        dest_fd: i32,
        path_store: &Arc<dyn BlobStorePath + Send + Sync>,
        chunk_keys: &[Key],
    ) -> Option<std::fs::File> {
        use std::os::unix::io::FromRawFd;

        // Create pipe for splice
        let mut pipe_fds = [0i32; 2];
        if unsafe { libc::pipe(pipe_fds.as_mut_ptr()) } < 0 {
            unsafe { libc::close(dest_fd); }
            return None;
        }

        // Expand pipe buffer to 1MB
        unsafe { libc::fcntl(pipe_fds[0], libc::F_SETPIPE_SZ, 1024 * 1024); }

        let mut dest_offset: libc::loff_t = 0;

        for key in chunk_keys {
            let path = match path_store.blob_path(key) {
                Some(p) => p,
                None => {
                    // Chunk not on local disk — can't do passthrough for this file
                    unsafe {
                        libc::close(pipe_fds[0]);
                        libc::close(pipe_fds[1]);
                        libc::close(dest_fd);
                    }
                    return None;
                }
            };

            let src_fd = unsafe {
                libc::open(
                    std::ffi::CString::new(path.to_str()?).ok()?.as_ptr(),
                    libc::O_RDONLY,
                )
            };
            if src_fd < 0 {
                unsafe {
                    libc::close(pipe_fds[0]);
                    libc::close(pipe_fds[1]);
                    libc::close(dest_fd);
                }
                return None;
            }

            // Splice: src_fd → pipe → dest_fd
            loop {
                let spliced_to_pipe = unsafe {
                    libc::splice(
                        src_fd,
                        std::ptr::null_mut(),
                        pipe_fds[1],
                        std::ptr::null_mut(),
                        1024 * 1024,
                        libc::SPLICE_F_MOVE | libc::SPLICE_F_MORE,
                    )
                };
                if spliced_to_pipe <= 0 {
                    break; // EOF or error
                }

                let mut remaining = spliced_to_pipe as usize;
                while remaining > 0 {
                    let spliced_to_dest = unsafe {
                        libc::splice(
                            pipe_fds[0],
                            std::ptr::null_mut(),
                            dest_fd,
                            &mut dest_offset,
                            remaining,
                            libc::SPLICE_F_MOVE | libc::SPLICE_F_MORE,
                        )
                    };
                    if spliced_to_dest <= 0 {
                        unsafe {
                            libc::close(src_fd);
                            libc::close(pipe_fds[0]);
                            libc::close(pipe_fds[1]);
                            libc::close(dest_fd);
                        }
                        return None;
                    }
                    remaining -= spliced_to_dest as usize;
                }
            }

            unsafe { libc::close(src_fd); }
        }

        unsafe {
            libc::close(pipe_fds[0]);
            libc::close(pipe_fds[1]);
        }

        // Seek back to beginning for reading
        unsafe { libc::lseek(dest_fd, 0, libc::SEEK_SET); }

        // Convert raw fd to owned File
        let file = unsafe { std::fs::File::from_raw_fd(dest_fd) };
        debug!("assembled {} chunks via splice into tmpfile", chunk_keys.len());
        Some(file)
    }
}

// ---------------------------------------------------------------------------
// Filesystem trait implementation (fuser 0.17)
// ---------------------------------------------------------------------------

impl Filesystem for CaciFs {
    fn init(&mut self, _req: &Request, config: &mut KernelConfig) -> io::Result<()> {
        // Request performance capabilities from the kernel.
        let mut perf_flags = fuser::InitFlags::FUSE_WRITEBACK_CACHE    // kernel buffers writes
            | fuser::InitFlags::FUSE_DO_READDIRPLUS               // readdirplus support
            | fuser::InitFlags::FUSE_READDIRPLUS_AUTO             // auto readdirplus
            | fuser::InitFlags::FUSE_PARALLEL_DIROPS              // parallel directory ops
            | fuser::InitFlags::FUSE_CACHE_SYMLINKS               // cache readlink results
            // NOTE: no FUSE_AUTO_INVAL_DATA — CAS data is immutable,
            // so we never need the kernel to auto-invalidate page cache.
            // Removing this avoids unnecessary GETATTR calls to check sizes.
            | fuser::InitFlags::FUSE_NO_OPENDIR_SUPPORT;          // skip opendir/releasedir roundtrips

        // Try to enable passthrough first. If it works, we need open() calls
        // to attach BackingIds. If it doesn't, skip open/release entirely.
        let mut passthrough_available = false;
        if self.passthrough_store.is_some() {
            if config.add_capabilities(fuser::InitFlags::FUSE_PASSTHROUGH).is_ok() {
                let _ = config.set_max_stack_depth(2);
                passthrough_available = true;
                info!("init: FUSE passthrough enabled");
            }
        }

        if !passthrough_available {
            // No passthrough — skip open/release roundtrips for faster reads
            perf_flags |= fuser::InitFlags::FUSE_NO_OPEN_SUPPORT;
            info!("init: using NO_OPEN mode (no passthrough)");
        }

        if let Err(unsupported) = config.add_capabilities(perf_flags) {
            debug!("init: some perf flags not supported: {unsupported:?}");
        }

        let _ = config.set_max_readahead(1024 * 1024);
        info!("init: capabilities configured");
        Ok(())
    }

    fn destroy(&mut self) {
        debug!("destroy: flushing all dirty state to CAS");
        if let Err(e) = self.flush_to_cas() {
            error!("destroy flush_to_cas failed: {e}");
        }
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let parent = parent.0;
        let name = match name.to_str() {
            Some(n) => n,
            None => { reply.error(Errno::ENOENT); return; }
        };
        debug!("lookup(parent={parent}, name={name:?})");

        // Virtual .snapshots directory
        if self.show_snapshots && parent == ROOT_INO && name == ".snapshots" {
            let attr = dir_attr(SNAPSHOTS_DIR_INO, 0o555);
            reply.entry(&TTL, &attr, GEN0);
            return;
        }

        // Snapshot name lookup
        if self.show_snapshots && parent == SNAPSHOTS_DIR_INO {
            let snap_ref = match self.meta.get_snapshot(name) {
                Ok(r) => r,
                Err(_) => { reply.error(Errno::ENOENT); return; }
            };
            let snap_blob = match self.store.get(&GetRequest::new(&snap_ref.snapshot_key)) {
                Ok(Some(d)) => d,
                _ => { reply.error(Errno::EIO); return; }
            };
            let snap = match tree::read_snapshot(&snap_blob) {
                Ok(s) => s,
                Err(_) => { reply.error(Errno::EIO); return; }
            };
            let root_key = match tree::extract_key(snap.root_key()) {
                Ok(k) => k,
                Err(_) => { reply.error(Errno::EIO); return; }
            };
            let snap_ino = Self::snapshot_ino(&snap_ref.snapshot_key);
            self.snapshot_roots
                .lock()
                .insert(snap_ino, (name.to_string(), root_key));
            let attr = dir_attr(snap_ino, 0o555);
            reply.entry(&TTL, &attr, GEN0);
            return;
        }

        // Normal tree lookup
        let entry = match self.lookup_entry_for_ino(parent, name) {
            Ok(e) => e,
            Err(e) => { reply.error(errno(e)); return; }
        };
        let ref_key = if entry.inode_key != ZERO_KEY {
            entry.inode_key
        } else {
            entry.data_key
        };
        let ino = if self.is_snapshot_ino(parent) {
            key_to_ino(&ref_key) | SNAPSHOT_INO_FLAG
        } else {
            key_to_ino(&ref_key)
        };
        self.register_ino(&ref_key, ino);
        self.register_parent(ino, parent, name);
        self.cache_entry(ino, &entry);
        let attr = entry_to_attr(ino, &entry);
        reply.entry(&TTL, &attr, GEN0);
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        let ino = ino.0;
        debug!("getattr(ino={ino})");
        if ino == ROOT_INO {
            reply.attr(&TTL, &dir_attr(ROOT_INO, 0o755));
            return;
        }
        if self.show_snapshots && ino == SNAPSHOTS_DIR_INO {
            reply.attr(&TTL, &dir_attr(SNAPSHOTS_DIR_INO, 0o555));
            return;
        }
        if self.show_snapshots && self.snapshot_roots.lock().contains_key(&ino) {
            reply.attr(&TTL, &dir_attr(ino, 0o555));
            return;
        }
        if let Some(entry) = self.cached_entry(ino) {
            reply.attr(&TTL, &entry_to_attr(ino, &entry));
            return;
        }
        let inode_key = match self.ino_key(ino) {
            Some(k) => k,
            None => { reply.error(Errno::ENOENT); return; }
        };
        match self.inode_attr(ino, &inode_key) {
            Ok(attr) => reply.attr(&TTL, &attr),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn setattr(
        &self,
        _req: &Request,
        ino: INodeNo,
        mode: Option<u32>,
        uid: Option<u32>,
        gid: Option<u32>,
        size: Option<u64>,
        _atime: Option<TimeOrNow>,
        mtime: Option<TimeOrNow>,
        _ctime: Option<SystemTime>,
        _fh: Option<FileHandle>,
        _crtime: Option<SystemTime>,
        _chgtime: Option<SystemTime>,
        _bkuptime: Option<SystemTime>,
        _flags: Option<fuser::BsdFileFlags>,
        reply: ReplyAttr,
    ) {
        let ino = ino.0;
        debug!("setattr(ino={ino})");
        if self.is_snapshot_ino(ino) {
            reply.error(Errno::EROFS);
            return;
        }
        if ino == ROOT_INO {
            reply.attr(&TTL, &dir_attr(ROOT_INO, 0o755));
            return;
        }

        // Fast path: mtime-only update with cached entry — no CAS read, minimal locking.
        // This is the hot path during tar extract (utimensat on every file).
        let is_mtime_only = mtime.is_some() && mode.is_none() && uid.is_none()
            && gid.is_none() && size.is_none();

        if is_mtime_only {
            if let Some(mut cached) = self.cached_entry(ino) {
                let new_mtime = match mtime.unwrap() {
                    TimeOrNow::SpecificTime(t) => {
                        t.duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or(Duration::ZERO)
                            .as_nanos() as u64
                    }
                    TimeOrNow::Now => now_ns(),
                };
                cached.mtime_ns = new_mtime;
                self.cache_entry(ino, &cached);

                // Update dirty tree entry if parent is dirty
                if let Some((parent_ino, _)) = self.ino_parent.lock().get(&ino) {
                    let parent_ino = *parent_ino;
                    let mut dirty = self.dirty_trees.lock();
                    if let Some(entries) = dirty.get_mut(&parent_ino) {
                        if let Some(e) = entries.get_mut(&cached.name) {
                            e.mtime_ns = new_mtime;
                        }
                    }
                }

                let attr = entry_to_attr(ino, &cached);
                reply.attr(&TTL, &attr);
                return;
            }
        }

        // Full path: read from cache or CAS, rebuild entry.
        let cached = self.cached_entry(ino);
        let now_ns_val = now_ns();

        let (old_mode, old_uid, old_gid, old_size, old_mtime_ns, old_data_ref, old_data_key) =
            if let Some(ref ce) = cached {
                (ce.mode, ce.uid, ce.gid, ce.size, ce.mtime_ns, ce.data_ref, ce.data_key)
            } else {
                let inode_key = match self.ino_key(ino) {
                    Some(k) => k,
                    None => { reply.error(Errno::ENOENT); return; }
                };
                let inode_data = match self.read_inode_data(&inode_key) {
                    Ok(d) => d,
                    Err(e) => { reply.error(errno(e)); return; }
                };
                let old = match tree::read_inode(&inode_data) {
                    Ok(i) => i,
                    Err(e) => {
                        error!("bad inode: {e}");
                        reply.error(Errno::EIO);
                        return;
                    }
                };
                let dk = match tree::extract_key(old.data_key()) {
                    Ok(k) => k,
                    Err(e) => {
                        error!("extract data key: {e}");
                        reply.error(Errno::EIO);
                        return;
                    }
                };
                (old.mode(), old.uid(), old.gid(), old.size(), old.mtime_ns(), old.data_ref(), dk)
            };

        let new_mode = mode.unwrap_or(old_mode);
        let new_uid = uid.unwrap_or(old_uid);
        let new_gid = gid.unwrap_or(old_gid);
        let new_mtime = match mtime {
            Some(TimeOrNow::SpecificTime(t)) => {
                t.duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or(Duration::ZERO)
                    .as_nanos() as u64
            }
            Some(TimeOrNow::Now) => now_ns_val,
            None => old_mtime_ns,
        };

        let (new_size, new_data_ref, new_data_key) = if let Some(sz) = size {
            if sz == 0 {
                (0u64, schema::DataRef::None, ZERO_KEY)
            } else if sz < old_size {
                let mut file_data = match self.read_file_data_for_ino(ino) {
                    Ok(d) => d,
                    Err(e) => { reply.error(errno(e)); return; }
                };
                file_data.truncate(sz as usize);
                match self.store_file_data(&file_data) {
                    Ok((dr, dk)) => (sz, dr, dk),
                    Err(e) => { reply.error(errno(e)); return; }
                }
            } else if sz > old_size {
                let mut file_data = match self.read_file_data_for_ino(ino) {
                    Ok(d) => d,
                    Err(e) => { reply.error(errno(e)); return; }
                };
                file_data.resize(sz as usize, 0);
                match self.store_file_data(&file_data) {
                    Ok((dr, dk)) => (sz, dr, dk),
                    Err(e) => { reply.error(errno(e)); return; }
                }
            } else {
                (old_size, old_data_ref, old_data_key)
            }
        } else {
            (old_size, old_data_ref, old_data_key)
        };

        let ft = mode_to_schema_filetype(new_mode);

        let parent_info = self.ino_parent.lock().get(&ino).cloned();
        let entry_name = parent_info.as_ref().map(|(_, n)| n.clone()).unwrap_or_default();

        let updated = DirEntry {
            name: entry_name.clone(),
            file_type: ft,
            mode: new_mode,
            size: new_size,
            mtime_ns: new_mtime,
            uid: new_uid,
            gid: new_gid,
            data_ref: new_data_ref,
            data_key: new_data_key,
            inode_key: cached.as_ref().map(|c| c.inode_key).unwrap_or(ZERO_KEY),
        };

        self.cache_entry(ino, &updated);

        if let Some((parent_ino, ref entry_name)) = parent_info {
            // Only update if the entry still exists (may have been unlinked)
            let still_exists = self.dirty_trees.lock()
                .get(&parent_ino)
                .map(|entries| entries.contains_key(entry_name.as_str()))
                .unwrap_or(true);
            if still_exists {
                if let Err(e) = self.update_entry_full(parent_ino, entry_name, Some(updated.clone())) {
                    reply.error(errno(e));
                    return;
                }
            }
        }

        // Update open file buffers for truncation.
        if let Some(sz) = size {
            let mut files = self.open_files.lock();
            for of in files.values_mut() {
                if key_to_ino(&of.key) == ino {
                    if let Some(ref mut buf) = of.data {
                        buf.resize(sz as usize, 0);
                    }
                }
            }
        }

        let attr = entry_to_attr(ino, &updated);
        reply.attr(&TTL, &attr);
    }

    fn readdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        let ino = ino.0;
        debug!("readdir(ino={ino}, offset={offset})");

        if self.show_snapshots && ino == SNAPSHOTS_DIR_INO {
            let mut all: Vec<(u64, FileType, String)> = vec![
                (SNAPSHOTS_DIR_INO, FileType::Directory, ".".to_string()),
                (ROOT_INO, FileType::Directory, "..".to_string()),
            ];
            if let Ok(snaps) = self.meta.list_snapshots() {
                for s in &snaps {
                    let snap_blob = match self.store.get(&GetRequest::new(&s.snapshot_key)) {
                        Ok(Some(d)) => d,
                        _ => continue,
                    };
                    let snap = match tree::read_snapshot(&snap_blob) {
                        Ok(s) => s,
                        Err(_) => continue,
                    };
                    let root_key = match tree::extract_key(snap.root_key()) {
                        Ok(k) => k,
                        Err(_) => continue,
                    };
                    let snap_ino = Self::snapshot_ino(&s.snapshot_key);
                    self.snapshot_roots
                        .lock()
                        .insert(snap_ino, (s.name.clone(), root_key));
                    all.push((snap_ino, FileType::Directory, s.name.clone()));
                }
            }
            for (i, (entry_ino, kind, name)) in all.iter().enumerate() {
                let entry_offset = (i + 1) as u64;
                if entry_offset <= offset {
                    continue;
                }
                if reply.add(INodeNo(*entry_ino), entry_offset, *kind, name) {
                    break;
                }
            }
            reply.ok();
            return;
        }

        let entries = match self.read_tree_entries_for_ino(ino) {
            Ok(e) => e,
            Err(e) => { reply.error(errno(e)); return; }
        };
        let mut all: Vec<(u64, FileType, String)> = Vec::with_capacity(entries.len() + 3);
        all.push((ino, FileType::Directory, ".".to_string()));
        let parent_ino = if ino == ROOT_INO {
            ROOT_INO
        } else {
            self.ino_parent
                .lock()
                .get(&ino)
                .map(|(p, _)| *p)
                .unwrap_or(ROOT_INO)
        };
        all.push((parent_ino, FileType::Directory, "..".to_string()));
        if self.show_snapshots && ino == ROOT_INO {
            all.push((
                SNAPSHOTS_DIR_INO,
                FileType::Directory,
                ".snapshots".to_string(),
            ));
        }
        let is_snap = self.is_snapshot_ino(ino);
        for e in entries.values() {
            let ref_key = if e.inode_key != ZERO_KEY {
                e.inode_key
            } else {
                e.data_key
            };
            let child_ino = if is_snap {
                key_to_ino(&ref_key) | SNAPSHOT_INO_FLAG
            } else {
                key_to_ino(&ref_key)
            };
            self.register_ino(&ref_key, child_ino);
            self.register_parent(child_ino, ino, &e.name);
            self.cache_entry(child_ino, e);
            let kind = schema_to_filetype(e.file_type);
            all.push((child_ino, kind, e.name.clone()));
        }
        for (i, (entry_ino, kind, name)) in all.iter().enumerate() {
            let entry_offset = (i + 1) as u64;
            if entry_offset <= offset {
                continue;
            }
            if reply.add(INodeNo(*entry_ino), entry_offset, *kind, name) {
                break;
            }
        }
        reply.ok();
    }

    fn readdirplus(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectoryPlus,
    ) {
        let ino = ino.0;
        debug!("readdirplus(ino={ino}, offset={offset})");

        // For .snapshots, fall back to regular readdir behavior
        if self.show_snapshots && ino == SNAPSHOTS_DIR_INO {
            reply.error(Errno::ENOSYS);
            return;
        }

        let entries = match self.read_tree_entries_for_ino(ino) {
            Ok(e) => e,
            Err(e) => { reply.error(errno(e)); return; }
        };

        let mut all: Vec<(u64, FileAttr, String)> = Vec::with_capacity(entries.len() + 3);

        // "." entry
        all.push((ino, dir_attr(ino, 0o755), ".".to_string()));
        // ".." entry
        let parent_ino = if ino == ROOT_INO {
            ROOT_INO
        } else {
            self.ino_parent.lock().get(&ino).map(|(p, _)| *p).unwrap_or(ROOT_INO)
        };
        all.push((parent_ino, dir_attr(parent_ino, 0o755), "..".to_string()));

        // .snapshots virtual dir in root
        if self.show_snapshots && ino == ROOT_INO {
            all.push((SNAPSHOTS_DIR_INO, dir_attr(SNAPSHOTS_DIR_INO, 0o555), ".snapshots".to_string()));
        }

        let is_snap = self.is_snapshot_ino(ino);
        for e in entries.values() {
            let ref_key = if e.inode_key != ZERO_KEY { e.inode_key } else { e.data_key };
            let child_ino = if is_snap {
                key_to_ino(&ref_key) | SNAPSHOT_INO_FLAG
            } else {
                key_to_ino(&ref_key)
            };
            self.register_ino(&ref_key, child_ino);
            self.register_parent(child_ino, ino, &e.name);
            self.cache_entry(child_ino, e);
            let attr = entry_to_attr(child_ino, e);
            all.push((child_ino, attr, e.name.clone()));
        }

        for (i, (entry_ino, attr, name)) in all.iter().enumerate() {
            let entry_offset = (i + 1) as u64;
            if entry_offset <= offset {
                continue;
            }
            if reply.add(INodeNo(*entry_ino), entry_offset, name, &TTL, attr, GEN0) {
                break;
            }
        }
        reply.ok();
    }

    fn read(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        let ino = ino.0;
        let fh = fh.0;
        debug!("read(ino={ino}, fh={fh}, offset={offset}, size={size})");
        // Check if data is buffered in an open file handle.
        {
            let files = self.open_files.lock();
            if let Some(of) = files.get(&fh) {
                if let Some(ref data) = of.data {
                    let start = offset as usize;
                    if start >= data.len() {
                        reply.data(&[]);
                        return;
                    }
                    let end = (start + size as usize).min(data.len());
                    reply.data(&data[start..end]);
                    return;
                }
            }
        }
        let data = match self.read_file_data_for_ino(ino) {
            Ok(d) => d,
            Err(e) => { reply.error(errno(e)); return; }
        };
        let start = offset as usize;
        if start >= data.len() {
            reply.data(&[]);
            return;
        }
        let end = (start + size as usize).min(data.len());
        reply.data(&data[start..end]);
    }

    fn write(
        &self,
        _req: &Request,
        ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        data: &[u8],
        _write_flags: WriteFlags,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyWrite,
    ) {
        let ino = ino.0;
        let fh = fh.0;
        debug!("write(ino={ino}, fh={fh}, offset={offset}, size={})", data.len());
        if self.is_snapshot_ino(ino) {
            reply.error(Errno::EROFS);
            return;
        }

        let mut files = self.open_files.lock();
        let of = match files.get_mut(&fh) {
            Some(of) => of,
            None => { reply.error(Errno::ENOENT); return; }
        };
        if of.data.is_none() {
            let inode_key = of.key;
            drop(files);
            let current = match self.read_file_data(&inode_key) {
                Ok(d) => d,
                Err(e) => { reply.error(errno(e)); return; }
            };
            let mut files = self.open_files.lock();
            let of = match files.get_mut(&fh) {
                Some(of) => of,
                None => { reply.error(Errno::ENOENT); return; }
            };
            if of.data.is_none() {
                of.data = Some(current);
            }
            let buf = of.data.as_mut().expect("just set to Some");
            let off = offset as usize;
            let end = off + data.len();
            if end > buf.len() {
                buf.resize(end, 0);
            }
            buf[off..end].copy_from_slice(data);
            of.dirty = true;
            reply.written(data.len() as u32);
            return;
        }
        // of.data.is_none() was false, so data is Some
        let buf = of.data.as_mut().expect("checked is_some above");
        let off = offset as usize;
        let end = off + data.len();
        if end > buf.len() {
            buf.resize(end, 0);
        }
        buf[off..end].copy_from_slice(data);
        of.dirty = true;
        reply.written(data.len() as u32);
    }

    fn create(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        _umask: u32,
        _flags: i32,
        reply: ReplyCreate,
    ) {
        let parent = parent.0;
        let name = match name.to_str() {
            Some(n) => n,
            None => { reply.error(Errno::ENOENT); return; }
        };
        debug!("create(parent={parent}, name={name:?}, mode={mode:#o})");
        if self.is_snapshot_ino(parent) {
            reply.error(Errno::EROFS);
            return;
        }
        let (inode_key, _ino, attr) = match self.create_node(req, parent, name, mode, schema::FileType::Regular, None) {
            Ok(v) => v,
            Err(e) => { reply.error(errno(e)); return; }
        };
        let fh = self.alloc_fh();
        self.open_files.lock().insert(
            fh,
            OpenFile {
                key: inode_key,
                data: Some(Vec::new()),
                dirty: false,
                backing_id: None,
            },
        );
        reply.created(&TTL, &attr, GEN0, FileHandle(fh), FopenFlags::empty());
    }

    fn mkdir(
        &self,
        req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        _umask: u32,
        reply: ReplyEntry,
    ) {
        let parent = parent.0;
        let name = match name.to_str() {
            Some(n) => n,
            None => { reply.error(Errno::ENOENT); return; }
        };
        debug!("mkdir(parent={parent}, name={name:?}, mode={mode:#o})");
        if self.is_snapshot_ino(parent) {
            reply.error(Errno::EROFS);
            return;
        }
        let dir_mode = mode | libc::S_IFDIR;
        match self.create_node(req, parent, name, dir_mode, schema::FileType::Directory, None) {
            Ok((_key, _ino, attr)) => reply.entry(&TTL, &attr, GEN0),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn unlink(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let parent = parent.0;
        let name = match name.to_str() {
            Some(n) => n,
            None => { reply.error(Errno::ENOENT); return; }
        };
        debug!("unlink(parent={parent}, name={name:?})");
        if self.is_snapshot_ino(parent) {
            reply.error(Errno::EROFS);
            return;
        }
        let entry = match self.lookup_entry_for_ino(parent, name) {
            Ok(e) => e,
            Err(e) => { reply.error(errno(e)); return; }
        };
        if entry.file_type == schema::FileType::Directory {
            reply.error(Errno::EISDIR);
            return;
        }
        match self.update_entry(parent, name, None, schema::FileType::Regular) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn rmdir(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        let parent = parent.0;
        let name = match name.to_str() {
            Some(n) => n,
            None => { reply.error(Errno::ENOENT); return; }
        };
        debug!("rmdir(parent={parent}, name={name:?})");
        if self.is_snapshot_ino(parent) {
            reply.error(Errno::EROFS);
            return;
        }
        let entry = match self.lookup_entry_for_ino(parent, name) {
            Ok(e) => e,
            Err(e) => { reply.error(errno(e)); return; }
        };
        if entry.file_type != schema::FileType::Directory {
            reply.error(Errno::ENOTDIR);
            return;
        }
        let ref_key = if entry.inode_key != ZERO_KEY {
            entry.inode_key
        } else {
            entry.data_key
        };
        let dir_ino = key_to_ino(&ref_key);
        let dir_entries = match self.read_tree_entries_for_ino(dir_ino) {
            Ok(e) => e,
            Err(_) => match self.load_tree_entries_from_cas(&entry.data_key) {
                Ok(e) => e,
                Err(e) => { reply.error(errno(e)); return; }
            },
        };
        if !dir_entries.is_empty() {
            reply.error(Errno::ENOTEMPTY);
            return;
        }
        match self.update_entry_full(parent, name, None) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn rename(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        _flags: RenameFlags,
        reply: ReplyEmpty,
    ) {
        let parent = parent.0;
        let newparent = newparent.0;
        let name = match name.to_str() {
            Some(n) => n,
            None => { reply.error(Errno::ENOENT); return; }
        };
        let newname = match newname.to_str() {
            Some(n) => n,
            None => { reply.error(Errno::ENOENT); return; }
        };
        debug!("rename(parent={parent}, name={name:?}, newparent={newparent}, newname={newname:?})");
        if self.is_snapshot_ino(parent) || self.is_snapshot_ino(newparent) {
            reply.error(Errno::EROFS);
            return;
        }
        let entry = match self.lookup_entry_for_ino(parent, name) {
            Ok(e) => e,
            Err(e) => { reply.error(errno(e)); return; }
        };
        if let Err(e) = self.update_entry_full(parent, name, None) {
            reply.error(errno(e));
            return;
        }
        let mut new_entry = entry.clone();
        new_entry.name = newname.to_string();
        if let Err(e) = self.update_entry_full(newparent, newname, Some(new_entry)) {
            reply.error(errno(e));
            return;
        }
        let ref_key = if entry.inode_key != ZERO_KEY {
            entry.inode_key
        } else {
            entry.data_key
        };
        let ino = key_to_ino(&ref_key);
        self.register_parent(ino, newparent, newname);
        reply.ok();
    }

    fn open(&self, _req: &Request, ino: INodeNo, _flags: OpenFlags, reply: ReplyOpen) {
        let ino = ino.0;
        debug!("open(ino={ino})");
        let inode_key = match self.ino_key(ino) {
            Some(k) => k,
            None => { reply.error(Errno::ENOENT); return; }
        };
        let fh = self.alloc_fh();

        // Attempt kernel passthrough for zero-copy reads.
        if let Some(entry) = self.cached_entry(ino) {
            let is_regular = entry.file_type == schema::FileType::Regular;
            let has_data = entry.data_key != ZERO_KEY && entry.size > 0;
            let is_direct = entry.data_ref == schema::DataRef::Direct;

            if is_regular && has_data && is_direct {
                if let Some(backing_file) = self.try_passthrough_file(&entry) {
                    let backing_size = backing_file.metadata().map(|m| m.len()).unwrap_or(0);
                    if backing_size == entry.size {
                        match reply.open_backing(&backing_file) {
                            Ok(backing_id) => {
                                debug!("open(ino={ino}): passthrough ok, size={}", entry.size);
                                // Store backing_id in OpenFile — it MUST stay alive
                                // until release(). Drop calls BACKING_CLOSE.
                                let mut files = self.open_files.lock();
                                files.insert(
                                    fh,
                                    OpenFile {
                                        key: inode_key,
                                        data: None,
                                        dirty: false,
                                        backing_id: Some(backing_id),
                                    },
                                );
                                let bid = files.get(&fh)
                                    .expect("just inserted")
                                    .backing_id.as_ref()
                                    .expect("just set to Some");
                                reply.opened_passthrough(FileHandle(fh), FopenFlags::FOPEN_KEEP_CACHE, bid);
                                return;
                            }
                            Err(e) => {
                                debug!("open(ino={ino}): open_backing failed: {e}");
                            }
                        }
                    }
                }
            }
        }

        // No passthrough — regular open with kernel page cache retention
        self.open_files.lock().insert(
            fh,
            OpenFile {
                key: inode_key,
                data: None,
                dirty: false,
                backing_id: None,
            },
        );
        reply.opened(FileHandle(fh), FopenFlags::FOPEN_KEEP_CACHE);
    }

    fn release(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        _flush: bool,
        reply: ReplyEmpty,
    ) {
        let fh = _fh.0;
        debug!("release(fh={fh})");
        if let Err(e) = self.flush_open_file(fh) {
            reply.error(errno(e));
            return;
        }
        self.open_files.lock().remove(&fh);
        reply.ok();
    }

    fn flush(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _lock_owner: LockOwner,
        reply: ReplyEmpty,
    ) {
        let fh = fh.0;
        debug!("flush(fh={fh})");
        match self.flush_open_file(fh) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn readlink(&self, _req: &Request, ino: INodeNo, reply: ReplyData) {
        let ino = ino.0;
        debug!("readlink(ino={ino})");
        let inode_key = match self.ino_key(ino) {
            Some(k) => k,
            None => { reply.error(Errno::ENOENT); return; }
        };
        let data = match self.read_inode_data(&inode_key) {
            Ok(d) => d,
            Err(e) => { reply.error(errno(e)); return; }
        };
        let inode = match tree::read_inode(&data) {
            Ok(i) => i,
            Err(e) => {
                error!("bad inode: {e}");
                reply.error(Errno::EIO);
                return;
            }
        };
        match inode.symlink_target() {
            Some(target) => reply.data(target.as_bytes()),
            None => reply.error(Errno::EINVAL),
        }
    }

    fn symlink(
        &self,
        req: &Request,
        parent: INodeNo,
        link_name: &OsStr,
        target: &Path,
        reply: ReplyEntry,
    ) {
        let parent = parent.0;
        let link_name = match link_name.to_str() {
            Some(n) => n,
            None => { reply.error(Errno::ENOENT); return; }
        };
        let target_str = match target.to_str() {
            Some(t) => t,
            None => { reply.error(Errno::ENOENT); return; }
        };
        debug!("symlink(parent={parent}, link={link_name:?}, target={target_str:?})");
        if self.is_snapshot_ino(parent) {
            reply.error(Errno::EROFS);
            return;
        }
        let mode = libc::S_IFLNK | 0o777;
        match self.create_node(req, parent, link_name, mode, schema::FileType::Symlink, Some(target_str)) {
            Ok((_key, _ino, attr)) => reply.entry(&TTL, &attr, GEN0),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn fsync(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        let fh = fh.0;
        debug!("fsync(fh={fh})");
        match self.flush_open_file(fh) {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(errno(e)),
        }
    }

    fn access(&self, _req: &Request, _ino: INodeNo, _mask: AccessFlags, reply: ReplyEmpty) {
        // Allow all access — we don't implement permission checks.
        reply.ok();
    }
}

// ---------------------------------------------------------------------------
// Mount entry point
// ---------------------------------------------------------------------------

/// Mount the CACI filesystem at the given mountpoint.
pub fn mount(
    store: Box<dyn BlobStore + Send + Sync>,
    passthrough_store: Option<Arc<dyn BlobStorePath + Send + Sync>>,
    fd_store: Option<Arc<dyn caci_store::BlobStoreFd + Send + Sync>>,
    meta: MetadataStore,
    mountpoint: &Path,
    chunk_size: usize,
    root_key: Option<Key>,
    show_snapshots: bool,
) -> anyhow::Result<()> {
    if let Some(key) = root_key {
        meta.set_head(&key)?;
    }
    let fs = CaciFs::new(store, passthrough_store, fd_store, meta, chunk_size, show_snapshots);
    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::FSName("caci".to_string()),
        MountOption::AutoUnmount,
    ];
    config.acl = SessionACL::All;
    info!("FUSE mounting at {}", mountpoint.display());
    fuser::mount2(fs, mountpoint, &config)?;
    info!("FUSE unmounted");
    Ok(())
}
