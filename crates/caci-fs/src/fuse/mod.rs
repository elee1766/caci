//! FUSE filesystem implementation for CACI using fuse-backend-rs.

pub mod helpers;

use std::collections::{HashMap, HashSet};
use std::ffi::CStr;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fuse_backend_rs::abi::fuse_abi::{CreateIn, stat64};
use fuse_backend_rs::api::filesystem::{
    Context, DirEntry as FuseDirEntry, Entry, FileSystem, FsOptions, OpenOptions, SetattrValid,
    ZeroCopyReader, ZeroCopyWriter,
};
use fuse_backend_rs::api::server::Server;
use fuse_backend_rs::transport::{FuseChannel, FuseSession};
use tracing::{debug, error, info};

use crate::generated::caci::fs as schema;
use crate::metadata::MetadataStore;
use crate::tree::{self, DirEntry};
use caci_store::{BlobStore, BlobStorePath, ChunkResult, Key, ZERO_KEY, chunk_fixed, key_to_ino, read_chunks};

use helpers::{
    OpenFile, dir_stat, entry_to_stat, inode_to_stat,
    mode_to_schema_filetype, now_ns, schema_to_dtype,
};

const TTL: Duration = Duration::from_secs(1);
const ROOT_INO: u64 = 1;
const SNAPSHOTS_DIR_INO: u64 = 2;
const SNAPSHOT_INO_FLAG: u64 = 0x4000_0000_0000_0000;

pub struct CaciFs {
    store: Box<dyn BlobStore + Send + Sync>,
    passthrough_store: Option<Arc<dyn BlobStorePath + Send + Sync>>,
    meta: MetadataStore,
    open_files: Mutex<HashMap<u64, OpenFile>>,
    next_fh: AtomicU64,
    ino_to_key: Mutex<HashMap<u64, Key>>,
    ino_parent: Mutex<HashMap<u64, (u64, String)>>,
    snapshot_roots: Mutex<HashMap<u64, (String, Key)>>,
    chunk_size: usize,
    /// In-memory directory trees modified since last flush to CAS.
    dirty_trees: Mutex<HashMap<u64, Vec<DirEntry>>>,
    /// Cached DirEntry for each known inode.
    ino_to_entry: Mutex<HashMap<u64, DirEntry>>,
}

impl CaciFs {
    fn new(
        store: Box<dyn BlobStore + Send + Sync>,
        passthrough_store: Option<Arc<dyn BlobStorePath + Send + Sync>>,
        meta: MetadataStore,
        chunk_size: usize,
    ) -> Self {
        Self {
            store,
            passthrough_store,
            meta,
            open_files: Mutex::new(HashMap::new()),
            next_fh: AtomicU64::new(1),
            ino_to_key: Mutex::new(HashMap::new()),
            ino_parent: Mutex::new(HashMap::new()),
            snapshot_roots: Mutex::new(HashMap::new()),
            chunk_size,
            dirty_trees: Mutex::new(HashMap::new()),
            ino_to_entry: Mutex::new(HashMap::new()),
        }
    }

    fn is_snapshot_ino(&self, ino: u64) -> bool {
        ino == SNAPSHOTS_DIR_INO || (ino & SNAPSHOT_INO_FLAG) != 0
    }

    fn snapshot_ino(key: &Key) -> u64 {
        key_to_ino(key) | SNAPSHOT_INO_FLAG
    }

    fn snapshot_root_tree_key(&self, ino: u64) -> Option<Key> {
        self.snapshot_roots.lock().unwrap().get(&ino).map(|(_, k)| *k)
    }

    fn alloc_fh(&self) -> u64 {
        self.next_fh.fetch_add(1, Ordering::Relaxed)
    }

    fn ino_key(&self, ino: u64) -> Option<Key> {
        if ino == ROOT_INO {
            return self.meta.get_head().ok();
        }
        self.ino_to_key.lock().unwrap().get(&ino).copied()
    }

    fn register_ino(&self, key: &Key, ino: u64) {
        self.ino_to_key.lock().unwrap().insert(ino, *key);
    }

    fn register_parent(&self, child_ino: u64, parent_ino: u64, name: &str) {
        self.ino_parent
            .lock()
            .unwrap()
            .insert(child_ino, (parent_ino, name.to_string()));
    }

    fn cache_entry(&self, ino: u64, entry: &DirEntry) {
        self.ino_to_entry.lock().unwrap().insert(ino, entry.clone());
    }

    fn cached_entry(&self, ino: u64) -> Option<DirEntry> {
        self.ino_to_entry.lock().unwrap().get(&ino).cloned()
    }

    fn read_inode_data(&self, inode_key: &Key) -> Result<Vec<u8>, i32> {
        self.store
            .get(inode_key)
            .map_err(|e| {
                error!("store get error: {e}");
                libc::EIO
            })?
            .ok_or(libc::ENOENT)
    }

    fn inode_stat(&self, ino: u64, _inode_key: &Key) -> Result<stat64, i32> {
        if let Some(entry) = self.cached_entry(ino) {
            return Ok(entry_to_stat(ino, &entry));
        }
        let data = self.read_inode_data(_inode_key)?;
        let inode = tree::read_inode(&data).map_err(|e| {
            error!("invalid inode data: {e}");
            libc::EIO
        })?;
        Ok(inode_to_stat(ino, &inode))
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
                    .get(data_key)
                    .map_err(|e| {
                        error!("store read: {e}");
                        libc::EIO
                    })?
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
                    .get(data_key)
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

    fn load_tree_entries_from_cas(&self, tree_key: &Key) -> Result<Vec<DirEntry>, i32> {
        let data = self
            .store
            .get(tree_key)
            .map_err(|e| {
                error!("store read tree: {e}");
                libc::EIO
            })?
            .ok_or(libc::ENOENT)?;
        tree::read_tree_entries(&data).map_err(|e| {
            error!("bad tree: {e}");
            libc::EIO
        })
    }

    fn read_tree_entries_for_ino(&self, ino: u64) -> Result<Vec<DirEntry>, i32> {
        if let Some(entries) = self.dirty_trees.lock().unwrap().get(&ino) {
            return Ok(entries.clone());
        }
        let tree_key = self.dir_tree_key(ino)?;
        self.load_tree_entries_from_cas(&tree_key)
    }

    fn lookup_entry_for_ino(&self, dir_ino: u64, name: &str) -> Result<DirEntry, i32> {
        if let Some(entries) = self.dirty_trees.lock().unwrap().get(&dir_ino) {
            return entries
                .iter()
                .find(|e| e.name == name)
                .cloned()
                .ok_or(libc::ENOENT);
        }
        let tree_key = self.dir_tree_key(dir_ino)?;
        let data = self
            .store
            .get(&tree_key)
            .map_err(|e| {
                error!("store get: {e}");
                libc::EIO
            })?
            .ok_or(libc::ENOENT)?;
        let tree_fb = tree::read_tree(&data).map_err(|e| {
            error!("read_tree: {e}");
            libc::EIO
        })?;
        let entry = tree::lookup_entry(&tree_fb, name).map_err(|_| libc::ENOENT)?;
        tree::dir_entry_from_fb(&entry).map_err(|e| {
            error!("bad tree entry: {e}");
            libc::EIO
        })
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
        let mut dirty = self.dirty_trees.lock().unwrap();
        let entries = if let Some(existing) = dirty.get_mut(&parent_ino) {
            existing
        } else {
            let tree_key = self.dir_tree_key(parent_ino)?;
            let loaded = self.load_tree_entries_from_cas(&tree_key)?;
            dirty.insert(parent_ino, loaded);
            dirty.get_mut(&parent_ino).unwrap()
        };
        match new_entry {
            None => {
                let before_len = entries.len();
                entries.retain(|e| e.name != name);
                if entries.len() == before_len {
                    return Err(libc::ENOENT);
                }
            }
            Some(entry) => {
                if let Some(existing) = entries.iter_mut().find(|e| e.name == name) {
                    *existing = entry;
                } else {
                    entries.push(entry);
                }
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
        if new_inode_key.is_none() {
            return self.update_entry_full(parent_ino, name, None);
        }
        let key = new_inode_key.unwrap();
        let mut dirty = self.dirty_trees.lock().unwrap();
        let entries = if let Some(existing) = dirty.get_mut(&parent_ino) {
            existing
        } else {
            let tree_key = self.dir_tree_key(parent_ino)?;
            let loaded = self.load_tree_entries_from_cas(&tree_key)?;
            dirty.insert(parent_ino, loaded);
            dirty.get_mut(&parent_ino).unwrap()
        };
        if let Some(existing) = entries.iter_mut().find(|e| e.name == name) {
            existing.inode_key = key;
            existing.file_type = file_type;
        } else {
            entries.push(DirEntry {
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
    fn flush_to_cas(&self) -> Result<(), i32> {
        self.flush_all_dirty_open_files()?;

        let dirty = {
            let mut d = self.dirty_trees.lock().unwrap();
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
                let mut entries = match working_trees.remove(&ino) {
                    Some(e) => e,
                    None => continue,
                };
                let tree_key =
                    tree::build_tree(&self.store, &mut entries).map_err(|e| {
                        error!("flush build_tree: {e}");
                        libc::EIO
                    })?;
                new_tree_keys.insert(ino, tree_key);

                if ino == ROOT_INO {
                    processed.insert(ino);
                    continue;
                }

                self.register_ino(&tree_key, ino);
                self.ino_to_key.lock().unwrap().insert(ino, tree_key);

                {
                    let mut cache = self.ino_to_entry.lock().unwrap();
                    if let Some(entry) = cache.get_mut(&ino) {
                        entry.data_key = tree_key;
                    }
                }

                let parent_info = self.ino_parent.lock().unwrap().get(&ino).cloned();
                if let Some((parent_ino, entry_name)) = parent_info {
                    let parent_entries = if let Some(pe) = working_trees.get_mut(&parent_ino) {
                        pe
                    } else {
                        let parent_tree_key = self.dir_tree_key(parent_ino)?;
                        let loaded = self.load_tree_entries_from_cas(&parent_tree_key)?;
                        working_trees.insert(parent_ino, loaded);
                        working_trees.get_mut(&parent_ino).unwrap()
                    };
                    if let Some(e) = parent_entries.iter_mut().find(|e| e.name == entry_name) {
                        e.data_key = tree_key;
                    } else {
                        error!(
                            "flush: parent entry '{}' not found in parent ino {}",
                            entry_name, parent_ino
                        );
                        return Err(libc::EIO);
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
        let parent_info = self.ino_parent.lock().unwrap().get(&ino).cloned();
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
            let files = self.open_files.lock().unwrap();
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
            let files = self.open_files.lock().unwrap();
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
            let mut cache = self.ino_to_entry.lock().unwrap();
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

        let parent_info = self.ino_parent.lock().unwrap().get(&ino).cloned();
        if let Some((parent_ino, ref entry_name)) = parent_info {
            if let Some(ref entry) = updated_entry {
                self.update_entry_full(parent_ino, entry_name, Some(entry.clone()))?;
            } else {
                let new_inode_key =
                    self.rebuild_inode_with_data(&old_key, data_ref, &data_key, new_size)?;
                let new_ino = key_to_ino(&new_inode_key);
                self.register_ino(&new_inode_key, new_ino);
                self.ino_to_key.lock().unwrap().insert(ino, new_inode_key);
                self.register_parent(new_ino, parent_ino, entry_name);
                self.update_entry(
                    parent_ino,
                    entry_name,
                    Some(new_inode_key),
                    schema::FileType::Regular,
                )?;
                {
                    let mut files = self.open_files.lock().unwrap();
                    if let Some(of) = files.get_mut(&fh) {
                        of.key = new_inode_key;
                        of.dirty = false;
                    }
                }
                return Ok(());
            }
        }

        {
            let mut files = self.open_files.lock().unwrap();
            if let Some(of) = files.get_mut(&fh) {
                of.dirty = false;
            }
        }
        Ok(())
    }

    fn flush_open_file(&self, fh: u64) -> Result<(), i32> {
        self.flush_open_file_data(fh)?;
        self.flush_to_cas()
    }

    fn create_node(
        &self,
        ctx: &Context,
        parent: u64,
        name: &str,
        mode: u32,
        file_type: schema::FileType,
        symlink_target: Option<&str>,
    ) -> Result<(Key, u64, stat64), i32> {
        let entries = self.read_tree_entries_for_ino(parent)?;
        if entries.iter().any(|e| e.name == name) {
            return Err(libc::EEXIST);
        }
        let now = now_ns();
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
                ctx.uid,
                ctx.gid,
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
            uid: ctx.uid,
            gid: ctx.gid,
            data_ref,
            data_key,
            inode_key,
        };

        let ino_key = if inode_key != ZERO_KEY {
            inode_key
        } else if file_type == schema::FileType::Directory {
            data_key
        } else {
            let nlink = 1;
            tree::build_inode(
                &self.store,
                mode,
                ctx.uid,
                ctx.gid,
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
        let st = entry_to_stat(ino, &dir_entry);
        Ok((ino_key, ino, st))
    }

    /// Build an `Entry` from a stat64 for returning from lookup/create etc.
    fn make_entry(&self, st: stat64) -> Entry {
        Entry {
            inode: st.st_ino,
            generation: 0,
            attr: st,
            attr_flags: 0,
            attr_timeout: TTL,
            entry_timeout: TTL,
        }
    }

    /// Convert an i32 errno to io::Error.
    fn io_err(errno: i32) -> io::Error {
        io::Error::from_raw_os_error(errno)
    }

    /// Try to open the backing blob file for passthrough I/O.
    /// Returns the raw fd as u32 if successful.
    fn try_passthrough_fd(&self, entry: &DirEntry) -> Option<u32> {
        let store = self.passthrough_store.as_ref()?;

        // Only attempt passthrough for non-dirty data stored in the CAS.
        if entry.data_key == ZERO_KEY {
            return None;
        }

        match entry.data_ref {
            schema::DataRef::Direct => {
                let path = store.blob_path(&entry.data_key)?;
                let fd = std::fs::File::open(path).ok()?;
                // Leak the fd so the kernel keeps it open for passthrough.
                // The kernel will close it when the file is released.
                let raw = std::os::unix::io::IntoRawFd::into_raw_fd(fd);
                Some(raw as u32)
            }
            // For ChunkList, we could assemble into a tmpfile, but for now
            // fall back to regular read path.
            _ => None,
        }
    }
}

// ---------------------------------------------------------------------------
// FileSystem trait implementation
// ---------------------------------------------------------------------------

impl FileSystem for CaciFs {
    type Inode = u64;
    type Handle = u64;

    fn init(&self, capable: FsOptions) -> io::Result<FsOptions> {
        let mut opts = FsOptions::empty();
        if capable.contains(FsOptions::FD_PASSTHROUGH) {
            opts |= FsOptions::FD_PASSTHROUGH;
        }
        Ok(opts)
    }

    fn destroy(&self) {
        debug!("destroy: flushing all dirty state to CAS");
        if let Err(e) = self.flush_to_cas() {
            error!("destroy flush_to_cas failed: {e}");
        }
    }

    fn lookup(&self, _ctx: &Context, parent: u64, name: &CStr) -> io::Result<Entry> {
        let name = name.to_str().map_err(|_| Self::io_err(libc::ENOENT))?;
        debug!("lookup(parent={parent}, name={name:?})");

        // Virtual .snapshots directory
        if parent == ROOT_INO && name == ".snapshots" {
            let st = dir_stat(SNAPSHOTS_DIR_INO, 0o555);
            return Ok(self.make_entry(st));
        }

        // Snapshot name lookup
        if parent == SNAPSHOTS_DIR_INO {
            let snap_ref = self
                .meta
                .get_snapshot(name)
                .map_err(|_| Self::io_err(libc::ENOENT))?;
            let snap_blob = self
                .store
                .get(&snap_ref.snapshot_key)
                .map_err(|_| Self::io_err(libc::EIO))?
                .ok_or_else(|| Self::io_err(libc::EIO))?;
            let snap = tree::read_snapshot(&snap_blob).map_err(|_| Self::io_err(libc::EIO))?;
            let root_key =
                tree::extract_key(snap.root_key()).map_err(|_| Self::io_err(libc::EIO))?;
            let snap_ino = Self::snapshot_ino(&snap_ref.snapshot_key);
            self.snapshot_roots
                .lock()
                .unwrap()
                .insert(snap_ino, (name.to_string(), root_key));
            let st = dir_stat(snap_ino, 0o555);
            return Ok(self.make_entry(st));
        }

        // Normal tree lookup
        let entry =
            self.lookup_entry_for_ino(parent, name)
                .map_err(Self::io_err)?;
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
        let st = entry_to_stat(ino, &entry);
        Ok(self.make_entry(st))
    }

    fn getattr(
        &self,
        _ctx: &Context,
        ino: u64,
        _handle: Option<u64>,
    ) -> io::Result<(stat64, Duration)> {
        debug!("getattr(ino={ino})");
        if ino == ROOT_INO {
            return Ok((dir_stat(ROOT_INO, 0o755), TTL));
        }
        if ino == SNAPSHOTS_DIR_INO {
            return Ok((dir_stat(SNAPSHOTS_DIR_INO, 0o555), TTL));
        }
        if self.snapshot_roots.lock().unwrap().contains_key(&ino) {
            return Ok((dir_stat(ino, 0o555), TTL));
        }
        if let Some(entry) = self.cached_entry(ino) {
            return Ok((entry_to_stat(ino, &entry), TTL));
        }
        let inode_key = self.ino_key(ino).ok_or_else(|| Self::io_err(libc::ENOENT))?;
        let st = self.inode_stat(ino, &inode_key).map_err(Self::io_err)?;
        Ok((st, TTL))
    }

    fn setattr(
        &self,
        _ctx: &Context,
        ino: u64,
        attr: stat64,
        _handle: Option<u64>,
        valid: SetattrValid,
    ) -> io::Result<(stat64, Duration)> {
        debug!("setattr(ino={ino}, valid={valid:?})");
        if self.is_snapshot_ino(ino) {
            return Err(Self::io_err(libc::EROFS));
        }
        if ino == ROOT_INO {
            return Ok((dir_stat(ROOT_INO, 0o755), TTL));
        }

        let cached = self.cached_entry(ino);
        let now_ns_val = now_ns();

        let (old_mode, old_uid, old_gid, old_size, old_mtime_ns, old_data_ref, old_data_key) =
            if let Some(ref ce) = cached {
                (ce.mode, ce.uid, ce.gid, ce.size, ce.mtime_ns, ce.data_ref, ce.data_key)
            } else {
                let inode_key = self.ino_key(ino).ok_or_else(|| Self::io_err(libc::ENOENT))?;
                let inode_data = self.read_inode_data(&inode_key).map_err(Self::io_err)?;
                let old =
                    tree::read_inode(&inode_data).map_err(|e| {
                        error!("bad inode: {e}");
                        Self::io_err(libc::EIO)
                    })?;
                let dk = tree::extract_key(old.data_key()).map_err(|e| {
                    error!("extract data key: {e}");
                    Self::io_err(libc::EIO)
                })?;
                (old.mode(), old.uid(), old.gid(), old.size(), old.mtime_ns(), old.data_ref(), dk)
            };

        let new_mode = if valid.contains(SetattrValid::MODE) {
            attr.st_mode
        } else {
            old_mode
        };
        let new_uid = if valid.contains(SetattrValid::UID) {
            attr.st_uid
        } else {
            old_uid
        };
        let new_gid = if valid.contains(SetattrValid::GID) {
            attr.st_gid
        } else {
            old_gid
        };
        let new_mtime = if valid.contains(SetattrValid::MTIME_NOW) {
            now_ns_val
        } else if valid.contains(SetattrValid::MTIME) {
            (attr.st_mtime as u64) * 1_000_000_000 + (attr.st_mtime_nsec as u64)
        } else {
            old_mtime_ns
        };

        let (new_size, new_data_ref, new_data_key) = if valid.contains(SetattrValid::SIZE) {
            let sz = attr.st_size as u64;
            if sz == 0 {
                (0u64, schema::DataRef::None, ZERO_KEY)
            } else if sz < old_size {
                let mut file_data = self.read_file_data_for_ino(ino).map_err(Self::io_err)?;
                file_data.truncate(sz as usize);
                let (dr, dk) = self.store_file_data(&file_data).map_err(Self::io_err)?;
                (sz, dr, dk)
            } else if sz > old_size {
                let mut file_data = self.read_file_data_for_ino(ino).map_err(Self::io_err)?;
                file_data.resize(sz as usize, 0);
                let (dr, dk) = self.store_file_data(&file_data).map_err(Self::io_err)?;
                (sz, dr, dk)
            } else {
                (old_size, old_data_ref, old_data_key)
            }
        } else {
            (old_size, old_data_ref, old_data_key)
        };

        let ft = mode_to_schema_filetype(new_mode);

        let parent_info = self.ino_parent.lock().unwrap().get(&ino).cloned();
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
            self.update_entry_full(parent_ino, entry_name, Some(updated.clone()))
                .map_err(Self::io_err)?;
        }

        // Update open file buffers for truncation.
        if valid.contains(SetattrValid::SIZE) {
            let sz = attr.st_size as u64;
            let mut files = self.open_files.lock().unwrap();
            for of in files.values_mut() {
                if key_to_ino(&of.key) == ino {
                    if let Some(ref mut buf) = of.data {
                        buf.resize(sz as usize, 0);
                    }
                }
            }
        }

        let st = entry_to_stat(ino, &updated);
        Ok((st, TTL))
    }

    fn readdir(
        &self,
        _ctx: &Context,
        ino: u64,
        _handle: u64,
        _size: u32,
        offset: u64,
        add_entry: &mut dyn FnMut(FuseDirEntry) -> io::Result<usize>,
    ) -> io::Result<()> {
        debug!("readdir(ino={ino}, offset={offset})");

        if ino == SNAPSHOTS_DIR_INO {
            let mut all: Vec<(u64, u32, String)> = vec![
                (SNAPSHOTS_DIR_INO, libc::DT_DIR as u32, ".".to_string()),
                (ROOT_INO, libc::DT_DIR as u32, "..".to_string()),
            ];
            if let Ok(snaps) = self.meta.list_snapshots() {
                for s in &snaps {
                    let snap_blob = match self.store.get(&s.snapshot_key) {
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
                        .unwrap()
                        .insert(snap_ino, (s.name.clone(), root_key));
                    all.push((snap_ino, libc::DT_DIR as u32, s.name.clone()));
                }
            }
            for (i, (entry_ino, dtype, name)) in all.iter().enumerate() {
                let entry_offset = (i + 1) as u64;
                if entry_offset <= offset {
                    continue;
                }
                match add_entry(FuseDirEntry {
                    ino: *entry_ino,
                    offset: entry_offset,
                    type_: *dtype,
                    name: name.as_bytes(),
                }) {
                    Ok(0) => break,
                    Ok(_) => {}
                    Err(e) if e.raw_os_error() == Some(libc::ENOSPC) => break,
                    Err(e) => return Err(e),
                }
            }
            return Ok(());
        }

        let entries = self
            .read_tree_entries_for_ino(ino)
            .map_err(Self::io_err)?;
        let mut all: Vec<(u64, u32, String)> = Vec::with_capacity(entries.len() + 3);
        all.push((ino, libc::DT_DIR as u32, ".".to_string()));
        let parent_ino = if ino == ROOT_INO {
            ROOT_INO
        } else {
            self.ino_parent
                .lock()
                .unwrap()
                .get(&ino)
                .map(|(p, _)| *p)
                .unwrap_or(ROOT_INO)
        };
        all.push((parent_ino, libc::DT_DIR as u32, "..".to_string()));
        if ino == ROOT_INO {
            all.push((
                SNAPSHOTS_DIR_INO,
                libc::DT_DIR as u32,
                ".snapshots".to_string(),
            ));
        }
        let is_snap = self.is_snapshot_ino(ino);
        for e in &entries {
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
            let dtype = schema_to_dtype(e.file_type);
            all.push((child_ino, dtype, e.name.clone()));
        }
        for (i, (entry_ino, dtype, name)) in all.iter().enumerate() {
            let entry_offset = (i + 1) as u64;
            if entry_offset <= offset {
                continue;
            }
            match add_entry(FuseDirEntry {
                ino: *entry_ino,
                offset: entry_offset,
                type_: *dtype,
                name: name.as_bytes(),
            }) {
                Ok(0) => break,
                Ok(_) => {}
                Err(e) if e.raw_os_error() == Some(libc::ENOSPC) => break,
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn read(
        &self,
        _ctx: &Context,
        ino: u64,
        fh: u64,
        w: &mut dyn ZeroCopyWriter,
        size: u32,
        offset: u64,
        _lock_owner: Option<u64>,
        _flags: u32,
    ) -> io::Result<usize> {
        debug!("read(ino={ino}, fh={fh}, offset={offset}, size={size})");
        // Check if data is buffered in an open file handle.
        {
            let files = self.open_files.lock().unwrap();
            if let Some(of) = files.get(&fh) {
                if let Some(ref data) = of.data {
                    let start = offset as usize;
                    if start >= data.len() {
                        return Ok(0);
                    }
                    let end = (start + size as usize).min(data.len());
                    return w.write(&data[start..end]);
                }
            }
        }
        let data = self.read_file_data_for_ino(ino).map_err(Self::io_err)?;
        let start = offset as usize;
        if start >= data.len() {
            return Ok(0);
        }
        let end = (start + size as usize).min(data.len());
        w.write(&data[start..end])
    }

    fn write(
        &self,
        _ctx: &Context,
        ino: u64,
        fh: u64,
        r: &mut dyn ZeroCopyReader,
        size: u32,
        offset: u64,
        _lock_owner: Option<u64>,
        _delayed_write: bool,
        _flags: u32,
        _fuse_flags: u32,
    ) -> io::Result<usize> {
        debug!("write(ino={ino}, fh={fh}, offset={offset}, size={size})");
        if self.is_snapshot_ino(ino) {
            return Err(Self::io_err(libc::EROFS));
        }

        // Read the incoming data from the ZeroCopyReader.
        let mut incoming = vec![0u8; size as usize];
        r.read_exact(&mut incoming)?;

        let mut files = self.open_files.lock().unwrap();
        let of = files
            .get_mut(&fh)
            .ok_or_else(|| Self::io_err(libc::ENOENT))?;
        if of.data.is_none() {
            let inode_key = of.key;
            drop(files);
            let current = self.read_file_data(&inode_key).map_err(Self::io_err)?;
            let mut files = self.open_files.lock().unwrap();
            let of = files.get_mut(&fh).unwrap();
            if of.data.is_none() {
                of.data = Some(current);
            }
            let buf = of.data.as_mut().unwrap();
            let off = offset as usize;
            let end = off + incoming.len();
            if end > buf.len() {
                buf.resize(end, 0);
            }
            buf[off..end].copy_from_slice(&incoming);
            of.dirty = true;
            return Ok(incoming.len());
        }
        let buf = of.data.as_mut().unwrap();
        let off = offset as usize;
        let end = off + incoming.len();
        if end > buf.len() {
            buf.resize(end, 0);
        }
        buf[off..end].copy_from_slice(&incoming);
        of.dirty = true;
        Ok(incoming.len())
    }

    fn create(
        &self,
        ctx: &Context,
        parent: u64,
        name: &CStr,
        args: CreateIn,
    ) -> io::Result<(Entry, Option<u64>, OpenOptions, Option<u32>)> {
        let name = name.to_str().map_err(|_| Self::io_err(libc::ENOENT))?;
        debug!("create(parent={parent}, name={name:?}, mode={:#o})", args.mode);
        if self.is_snapshot_ino(parent) {
            return Err(Self::io_err(libc::EROFS));
        }
        let (inode_key, _ino, st) = self
            .create_node(ctx, parent, name, args.mode, schema::FileType::Regular, None)
            .map_err(Self::io_err)?;
        let fh = self.alloc_fh();
        self.open_files.lock().unwrap().insert(
            fh,
            OpenFile {
                key: inode_key,
                data: Some(Vec::new()),
                dirty: false,
            },
        );
        let entry = self.make_entry(st);
        Ok((entry, Some(fh), OpenOptions::empty(), None))
    }

    fn mkdir(
        &self,
        ctx: &Context,
        parent: u64,
        name: &CStr,
        mode: u32,
        _umask: u32,
    ) -> io::Result<Entry> {
        let name = name.to_str().map_err(|_| Self::io_err(libc::ENOENT))?;
        debug!("mkdir(parent={parent}, name={name:?}, mode={mode:#o})");
        if self.is_snapshot_ino(parent) {
            return Err(Self::io_err(libc::EROFS));
        }
        let dir_mode = mode | libc::S_IFDIR;
        let (_key, _ino, st) = self
            .create_node(ctx, parent, name, dir_mode, schema::FileType::Directory, None)
            .map_err(Self::io_err)?;
        Ok(self.make_entry(st))
    }

    fn unlink(&self, _ctx: &Context, parent: u64, name: &CStr) -> io::Result<()> {
        let name = name.to_str().map_err(|_| Self::io_err(libc::ENOENT))?;
        debug!("unlink(parent={parent}, name={name:?})");
        if self.is_snapshot_ino(parent) {
            return Err(Self::io_err(libc::EROFS));
        }
        let entry = self.lookup_entry_for_ino(parent, name).map_err(Self::io_err)?;
        if entry.file_type == schema::FileType::Directory {
            return Err(Self::io_err(libc::EISDIR));
        }
        self.update_entry(parent, name, None, schema::FileType::Regular)
            .map_err(Self::io_err)
    }

    fn rmdir(&self, _ctx: &Context, parent: u64, name: &CStr) -> io::Result<()> {
        let name = name.to_str().map_err(|_| Self::io_err(libc::ENOENT))?;
        debug!("rmdir(parent={parent}, name={name:?})");
        if self.is_snapshot_ino(parent) {
            return Err(Self::io_err(libc::EROFS));
        }
        let entry = self.lookup_entry_for_ino(parent, name).map_err(Self::io_err)?;
        if entry.file_type != schema::FileType::Directory {
            return Err(Self::io_err(libc::ENOTDIR));
        }
        let ref_key = if entry.inode_key != ZERO_KEY {
            entry.inode_key
        } else {
            entry.data_key
        };
        let dir_ino = key_to_ino(&ref_key);
        let dir_entries = match self.read_tree_entries_for_ino(dir_ino) {
            Ok(e) => e,
            Err(_) => self
                .load_tree_entries_from_cas(&entry.data_key)
                .map_err(Self::io_err)?,
        };
        if !dir_entries.is_empty() {
            return Err(Self::io_err(libc::ENOTEMPTY));
        }
        self.update_entry_full(parent, name, None)
            .map_err(Self::io_err)
    }

    fn rename(
        &self,
        _ctx: &Context,
        parent: u64,
        name: &CStr,
        newparent: u64,
        newname: &CStr,
        _flags: u32,
    ) -> io::Result<()> {
        let name = name.to_str().map_err(|_| Self::io_err(libc::ENOENT))?;
        let newname = newname.to_str().map_err(|_| Self::io_err(libc::ENOENT))?;
        debug!("rename(parent={parent}, name={name:?}, newparent={newparent}, newname={newname:?})");
        if self.is_snapshot_ino(parent) || self.is_snapshot_ino(newparent) {
            return Err(Self::io_err(libc::EROFS));
        }
        let entry = self.lookup_entry_for_ino(parent, name).map_err(Self::io_err)?;
        self.update_entry_full(parent, name, None).map_err(Self::io_err)?;
        let mut new_entry = entry.clone();
        new_entry.name = newname.to_string();
        self.update_entry_full(newparent, newname, Some(new_entry))
            .map_err(Self::io_err)?;
        let ref_key = if entry.inode_key != ZERO_KEY {
            entry.inode_key
        } else {
            entry.data_key
        };
        let ino = key_to_ino(&ref_key);
        self.register_parent(ino, newparent, newname);
        Ok(())
    }

    fn open(
        &self,
        _ctx: &Context,
        ino: u64,
        _flags: u32,
        _fuse_flags: u32,
    ) -> io::Result<(Option<u64>, OpenOptions, Option<u32>)> {
        debug!("open(ino={ino})");
        let inode_key = self.ino_key(ino).ok_or_else(|| Self::io_err(libc::ENOENT))?;
        let fh = self.alloc_fh();
        self.open_files.lock().unwrap().insert(
            fh,
            OpenFile {
                key: inode_key,
                data: None,
                dirty: false,
            },
        );

        // Attempt passthrough fd for zero-copy reads.
        if let Some(entry) = self.cached_entry(ino) {
            if let Some(passthrough_fd) = self.try_passthrough_fd(&entry) {
                return Ok((Some(fh), OpenOptions::empty(), Some(passthrough_fd)));
            }
        }

        Ok((Some(fh), OpenOptions::empty(), None))
    }

    fn release(
        &self,
        _ctx: &Context,
        _ino: u64,
        _flags: u32,
        fh: u64,
        _flush: bool,
        _flock_release: bool,
        _lock_owner: Option<u64>,
    ) -> io::Result<()> {
        debug!("release(fh={fh})");
        self.flush_open_file(fh).map_err(Self::io_err)?;
        self.open_files.lock().unwrap().remove(&fh);
        Ok(())
    }

    fn flush(
        &self,
        _ctx: &Context,
        _ino: u64,
        fh: u64,
        _lock_owner: u64,
    ) -> io::Result<()> {
        debug!("flush(fh={fh})");
        self.flush_open_file(fh).map_err(Self::io_err)
    }

    fn readlink(&self, _ctx: &Context, ino: u64) -> io::Result<Vec<u8>> {
        debug!("readlink(ino={ino})");
        let inode_key = self.ino_key(ino).ok_or_else(|| Self::io_err(libc::ENOENT))?;
        let data = self.read_inode_data(&inode_key).map_err(Self::io_err)?;
        let inode = tree::read_inode(&data).map_err(|e| {
            error!("bad inode: {e}");
            Self::io_err(libc::EIO)
        })?;
        match inode.symlink_target() {
            Some(target) => Ok(target.as_bytes().to_vec()),
            None => Err(Self::io_err(libc::EINVAL)),
        }
    }

    fn symlink(
        &self,
        ctx: &Context,
        linkname: &CStr,
        parent: u64,
        name: &CStr,
    ) -> io::Result<Entry> {
        let link_name = name.to_str().map_err(|_| Self::io_err(libc::ENOENT))?;
        let target_str = linkname.to_str().map_err(|_| Self::io_err(libc::ENOENT))?;
        debug!("symlink(parent={parent}, link={link_name:?}, target={target_str:?})");
        if self.is_snapshot_ino(parent) {
            return Err(Self::io_err(libc::EROFS));
        }
        let mode = libc::S_IFLNK | 0o777;
        let (_key, _ino, st) = self
            .create_node(ctx, parent, link_name, mode, schema::FileType::Symlink, Some(target_str))
            .map_err(Self::io_err)?;
        Ok(self.make_entry(st))
    }

    fn fsync(
        &self,
        _ctx: &Context,
        _ino: u64,
        _datasync: bool,
        fh: u64,
    ) -> io::Result<()> {
        debug!("fsync(fh={fh})");
        self.flush_open_file(fh).map_err(Self::io_err)
    }

    fn access(&self, _ctx: &Context, _ino: u64, _mask: u32) -> io::Result<()> {
        // Allow all access — we don't implement permission checks.
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Mount entry point
// ---------------------------------------------------------------------------

/// Mount the CACI filesystem at the given mountpoint.
pub fn mount(
    store: Box<dyn BlobStore + Send + Sync>,
    passthrough_store: Option<Arc<dyn BlobStorePath + Send + Sync>>,
    meta: MetadataStore,
    mountpoint: &Path,
    chunk_size: usize,
    root_key: Option<Key>,
) -> anyhow::Result<()> {
    if let Some(key) = root_key {
        meta.set_head(&key)?;
    }
    let fs = CaciFs::new(store, passthrough_store, meta, chunk_size);
    let fs = Arc::new(fs);
    let server = Arc::new(Server::new(fs));

    let mut se = FuseSession::new(mountpoint, "caci", "", false)
        .map_err(|e| anyhow::anyhow!("FuseSession::new: {e}"))?;
    se.mount()
        .map_err(|e| anyhow::anyhow!("FuseSession mount: {e}"))?;

    info!("FUSE mounted at {}", mountpoint.display());

    // Use multiple worker threads for parallelism.
    let num_threads = std::thread::available_parallelism()
        .map(|n| n.get().min(8))
        .unwrap_or(4);

    let mut handles = Vec::with_capacity(num_threads);
    for i in 0..num_threads {
        let mut ch: FuseChannel = se
            .new_channel()
            .map_err(|e| anyhow::anyhow!("new_channel: {e}"))?;
        let server = server.clone();
        handles.push(std::thread::Builder::new()
            .name(format!("fuse-worker-{i}"))
            .stack_size(64 * 1024 * 1024) // 64 MB stack for deep COW recursion
            .spawn(move || {
            debug!("FUSE worker thread {i} started");
            loop {
                match ch.get_request() {
                    Ok(Some((reader, writer))) => {
                        if let Err(e) =
                            server.handle_message(reader, writer.into(), None, None)
                        {
                            error!("handle_message error: {e}");
                            break;
                        }
                    }
                    Ok(None) => {
                        debug!("FUSE worker thread {i}: session ended");
                        break;
                    }
                    Err(e) => {
                        error!("FUSE worker thread {i} get_request error: {e}");
                        break;
                    }
                }
            }
        }).map_err(|e| anyhow::anyhow!("spawn worker thread: {e}"))?);
    }

    // Block until all worker threads exit (which happens on unmount).
    for h in handles {
        let _ = h.join();
    }

    se.umount()
        .map_err(|e| anyhow::anyhow!("umount error: {e}"))?;
    info!("FUSE unmounted");
    Ok(())
}
