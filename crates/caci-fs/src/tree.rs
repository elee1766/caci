//! Tree and Inode operations for the content-addressed filesystem.

use flatbuffers::FlatBufferBuilder;

use crate::generated::caci::fs as schema;
use caci_store::{BlobStore, Key, ZERO_KEY};
use caci_store::{GetRequest, StoreRequest};

/// Errors from tree operations.
#[derive(Debug, thiserror::Error)]
pub enum TreeError {
    #[error("store error: {0}")]
    Store(#[from] caci_store::StoreError),
    #[error("invalid flatbuffer data")]
    InvalidData,
    #[error("entry not found: {0}")]
    EntryNotFound(String),
    #[error("invalid key length: expected 32, got {0}")]
    InvalidKeyLength(usize),
}

pub type Result<T> = std::result::Result<T, TreeError>;

// ---------------------------------------------------------------------------
// Reading helpers
// ---------------------------------------------------------------------------

pub fn read_inode(buf: &[u8]) -> Result<schema::Inode<'_>> {
    flatbuffers::root::<schema::Inode>(buf).map_err(|_| TreeError::InvalidData)
}

pub fn read_tree<'a>(buf: &'a [u8]) -> Result<schema::Tree<'a>> {
    flatbuffers::root::<schema::Tree>(buf).map_err(|_| TreeError::InvalidData)
}

pub fn read_chunk_list<'a>(buf: &'a [u8]) -> Result<schema::ChunkList<'a>> {
    flatbuffers::root::<schema::ChunkList>(buf).map_err(|_| TreeError::InvalidData)
}

pub fn read_snapshot<'a>(buf: &'a [u8]) -> Result<schema::Snapshot<'a>> {
    flatbuffers::root::<schema::Snapshot>(buf).map_err(|_| TreeError::InvalidData)
}

pub fn extract_key(bytes: Option<flatbuffers::Vector<'_, u8>>) -> Result<Key> {
    match bytes {
        Some(v) if v.len() == 32 => {
            let mut key = ZERO_KEY;
            key.copy_from_slice(v.bytes());
            Ok(key)
        }
        Some(v) => Err(TreeError::InvalidKeyLength(v.len())),
        None => Ok(ZERO_KEY),
    }
}

pub fn extract_chunk_keys(chunk_list: &schema::ChunkList<'_>) -> Result<Vec<Key>> {
    let count = chunk_list.count() as usize;
    let keys_data = chunk_list.keys().ok_or(TreeError::InvalidData)?;
    let bytes = keys_data.bytes();
    if bytes.len() != count * 32 {
        return Err(TreeError::InvalidKeyLength(bytes.len()));
    }
    let mut keys = Vec::with_capacity(count);
    for i in 0..count {
        let mut key = ZERO_KEY;
        key.copy_from_slice(&bytes[i * 32..(i + 1) * 32]);
        keys.push(key);
    }
    Ok(keys)
}

// ---------------------------------------------------------------------------
// Building helpers
// ---------------------------------------------------------------------------

/// Entry data for building a Tree.
/// Contains inline metadata so that stat() after lookup() never needs an extra
/// CAS read.  The `inode_key` is kept for backward compat / symlinks that need
/// the full Inode blob (atime, ctime, nlink, symlink_target, xattrs).
#[derive(Debug, Clone)]
pub struct DirEntry {
    pub name: String,
    pub file_type: schema::FileType,
    pub mode: u32,
    pub size: u64,
    pub mtime_ns: u64,
    pub uid: u32,
    pub gid: u32,
    pub data_ref: schema::DataRef,
    pub data_key: Key,
    pub inode_key: Key,
}

pub fn build_tree(store: &dyn BlobStore, entries: &mut [DirEntry]) -> Result<Key> {
    entries.sort_by(|a, b| a.name.cmp(&b.name));
    let mut builder = FlatBufferBuilder::new();
    let fb_entries: Vec<_> = entries
        .iter()
        .map(|e| {
            let name = builder.create_string(&e.name);
            let data_key_vec = builder.create_vector(&e.data_key);
            let inode_key_vec = builder.create_vector(&e.inode_key);
            schema::TreeEntry::create(
                &mut builder,
                &schema::TreeEntryArgs {
                    name: Some(name),
                    file_type: e.file_type,
                    mode: e.mode,
                    size: e.size,
                    mtime_ns: e.mtime_ns,
                    uid: e.uid,
                    gid: e.gid,
                    data_ref: e.data_ref,
                    data_key: Some(data_key_vec),
                    inode_key: Some(inode_key_vec),
                },
            )
        })
        .collect();
    let entries_vec = builder.create_vector(&fb_entries);
    let tree = schema::Tree::create(
        &mut builder,
        &schema::TreeArgs {
            entries: Some(entries_vec),
        },
    );
    builder.finish(tree, None);
    let data = builder.finished_data();
    let key = store.store(&StoreRequest::new(data))?;
    Ok(key)
}

pub fn build_inode(
    store: &dyn BlobStore,
    mode: u32,
    uid: u32,
    gid: u32,
    size: u64,
    mtime_ns: u64,
    atime_ns: u64,
    ctime_ns: u64,
    nlink: u32,
    data_ref: schema::DataRef,
    data_key: &Key,
    symlink_target: Option<&str>,
) -> Result<Key> {
    let mut builder = FlatBufferBuilder::new();
    let data_key_vec = builder.create_vector(data_key);
    let symlink = symlink_target.map(|s| builder.create_string(s));
    let inode = schema::Inode::create(
        &mut builder,
        &schema::InodeArgs {
            mode,
            uid,
            gid,
            size,
            mtime_ns,
            atime_ns,
            ctime_ns,
            nlink,
            data_ref,
            data_key: Some(data_key_vec),
            symlink_target: symlink,
        },
    );
    builder.finish(inode, None);
    let data = builder.finished_data();
    let key = store.store(&StoreRequest::new(data))?;
    Ok(key)
}

pub fn build_chunk_list(
    store: &dyn BlobStore,
    algorithm: schema::ChunkAlgorithm,
    chunk_size: u32,
    keys: &[Key],
) -> Result<Key> {
    let mut builder = FlatBufferBuilder::new();
    let mut packed = Vec::with_capacity(keys.len() * 32);
    for k in keys {
        packed.extend_from_slice(k);
    }
    let keys_vec = builder.create_vector(&packed);
    let chunk_list = schema::ChunkList::create(
        &mut builder,
        &schema::ChunkListArgs {
            algorithm,
            chunk_size,
            count: keys.len() as u32,
            keys: Some(keys_vec),
        },
    );
    builder.finish(chunk_list, None);
    let data = builder.finished_data();
    let key = store.store(&StoreRequest::new(data))?;
    Ok(key)
}

pub fn build_snapshot(
    store: &dyn BlobStore,
    root_key: &Key,
    parent_key: Option<&Key>,
    timestamp_ns: u64,
    message: &str,
) -> Result<Key> {
    let mut builder = FlatBufferBuilder::new();
    let root_vec = builder.create_vector(root_key);
    let parent_vec = parent_key.map(|k| builder.create_vector(k));
    let msg = builder.create_string(message);
    let snapshot = schema::Snapshot::create(
        &mut builder,
        &schema::SnapshotArgs {
            root_key: Some(root_vec),
            parent_key: parent_vec,
            timestamp_ns,
            message: Some(msg),
        },
    );
    builder.finish(snapshot, None);
    let data = builder.finished_data();
    let key = store.store(&StoreRequest::new(data))?;
    Ok(key)
}

/// Extract a `DirEntry` from a parsed FlatBuffer `TreeEntry`.
pub fn dir_entry_from_fb(e: &schema::TreeEntry<'_>) -> Result<DirEntry> {
    let data_key = extract_key(e.data_key())?;
    let inode_key = extract_key(e.inode_key())?;
    Ok(DirEntry {
        name: e.name().to_string(),
        file_type: e.file_type(),
        mode: e.mode(),
        size: e.size(),
        mtime_ns: e.mtime_ns(),
        uid: e.uid(),
        gid: e.gid(),
        data_ref: e.data_ref(),
        data_key,
        inode_key,
    })
}

/// Read all `DirEntry` values from a tree blob.
pub fn read_tree_entries(buf: &[u8]) -> Result<Vec<DirEntry>> {
    let tree = read_tree(buf)?;
    let entries_fb = match tree.entries() {
        Some(e) => e,
        None => return Ok(Vec::new()),
    };
    let mut entries = Vec::with_capacity(entries_fb.len());
    for i in 0..entries_fb.len() {
        entries.push(dir_entry_from_fb(&entries_fb.get(i))?);
    }
    Ok(entries)
}

// ---------------------------------------------------------------------------
// Tree traversal
// ---------------------------------------------------------------------------

pub fn lookup_entry<'a>(
    tree: &schema::Tree<'a>,
    name: &str,
) -> Result<schema::TreeEntry<'a>> {
    let entries = tree.entries().ok_or(TreeError::InvalidData)?;
    for i in 0..entries.len() {
        let entry = entries.get(i);
        if entry.name() == name {
            return Ok(entry);
        }
    }
    Err(TreeError::EntryNotFound(name.to_string()))
}

pub fn resolve_path(
    store: &dyn BlobStore,
    root_tree_key: &Key,
    path: &[&str],
) -> Result<Key> {
    if path.is_empty() {
        return Ok(*root_tree_key);
    }
    let mut current_tree_key = *root_tree_key;
    for (i, component) in path.iter().enumerate() {
        let tree_data = store
            .get(&GetRequest::new(&current_tree_key))?
            .ok_or(TreeError::Store(caci_store::StoreError::NotFound))?;
        let tree = read_tree(&tree_data)?;
        let entry = lookup_entry(&tree, component)?;
        let dir_entry = dir_entry_from_fb(&entry)?;
        if i == path.len() - 1 {
            // Return the inode_key for the final component (backward compat).
            return Ok(dir_entry.inode_key);
        }
        // For intermediate directory components, use the inline data_key
        // which points to the child Tree blob directly.
        current_tree_key = dir_entry.data_key;
    }
    Ok(current_tree_key)
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::hash;
    use caci_store_file::FileStore;

    fn temp_store() -> std::result::Result<FileStore, Box<dyn std::error::Error>> {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::path::PathBuf::from("/tmp/opencode/caci_test_tree")
            .join(format!("{}_{}", std::process::id(), id));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).ok();
        }
        Ok(FileStore::new(&dir)?)
    }

    fn make_file_entry(name: &str, data_key: Key, inode_key: Key) -> DirEntry {
        DirEntry {
            name: name.into(),
            file_type: schema::FileType::Regular,
            mode: 0o100644,
            size: 42,
            mtime_ns: 1_000_000,
            uid: 1000,
            gid: 1000,
            data_ref: schema::DataRef::Direct,
            data_key,
            inode_key,
        }
    }

    fn make_dir_entry(name: &str, data_key: Key, inode_key: Key) -> DirEntry {
        DirEntry {
            name: name.into(),
            file_type: schema::FileType::Directory,
            mode: 0o40755,
            size: 0,
            mtime_ns: 0,
            uid: 0,
            gid: 0,
            data_ref: schema::DataRef::Direct,
            data_key,
            inode_key,
        }
    }

    #[test]
    fn build_and_read_tree() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let store = temp_store()?;
        let inode_key = hash(b"dummy inode");
        let data_key = hash(b"dummy data");
        let mut entries = vec![
            make_file_entry("hello.txt", data_key, inode_key),
            make_file_entry("world.txt", data_key, inode_key),
        ];
        let tree_key = build_tree(&store, &mut entries)?;
        let tree_data = store.get(&GetRequest::new(&tree_key))?.ok_or("missing tree blob")?;
        let parsed = read_tree_entries(&tree_data)?;
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].name, "hello.txt");
        assert_eq!(parsed[1].name, "world.txt");
        assert_eq!(parsed[0].mode, 0o100644);
        assert_eq!(parsed[0].size, 42);
        assert_eq!(parsed[0].uid, 1000);
        assert_eq!(parsed[0].data_key, data_key);
        assert_eq!(parsed[0].inode_key, inode_key);
        Ok(())
    }

    #[test]
    fn build_and_read_inode() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let store = temp_store()?;
        let data_key = hash(b"file data");
        let inode_key = build_inode(
            &store,
            0o100644, 1000, 1000, 42, 1_000_000, 2_000_000, 3_000_000, 1,
            schema::DataRef::Direct, &data_key, None,
        )?;
        let inode_data = store.get(&GetRequest::new(&inode_key))?.ok_or("missing inode blob")?;
        let inode = flatbuffers::root::<schema::Inode>(&inode_data)?;
        assert_eq!(inode.mode(), 0o100644);
        assert_eq!(inode.size(), 42);
        assert_eq!(inode.data_ref(), schema::DataRef::Direct);
        let retrieved_key = extract_key(inode.data_key())?;
        assert_eq!(retrieved_key, data_key);
        Ok(())
    }

    #[test]
    fn build_and_read_chunk_list() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let store = temp_store()?;
        let chunk_keys: Vec<Key> = (0..5).map(|i| hash(&[i])).collect();
        let cl_key =
            build_chunk_list(&store, schema::ChunkAlgorithm::Fixed, 4096, &chunk_keys)?;
        let cl_data = store.get(&GetRequest::new(&cl_key))?.ok_or("missing chunk list blob")?;
        let cl = read_chunk_list(&cl_data)?;
        assert_eq!(cl.count(), 5);
        assert_eq!(cl.chunk_size(), 4096);
        let extracted = extract_chunk_keys(&cl)?;
        assert_eq!(extracted, chunk_keys);
        Ok(())
    }

    #[test]
    fn build_and_read_snapshot() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let store = temp_store()?;
        let root_key = hash(b"root tree");
        let snap_key =
            build_snapshot(&store, &root_key, None, 1_700_000_000_000_000_000, "initial snapshot")?;
        let snap_data = store.get(&GetRequest::new(&snap_key))?.ok_or("missing snapshot blob")?;
        let snap = read_snapshot(&snap_data)?;
        assert_eq!(extract_key(snap.root_key())?, root_key);
        assert_eq!(snap.message(), Some("initial snapshot"));
        Ok(())
    }

    #[test]
    fn lookup_entry_in_tree() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let store = temp_store()?;
        let inode_key = hash(b"some inode");
        let data_key = hash(b"some data");
        let mut entries = vec![
            make_file_entry("b.txt", data_key, inode_key),
            make_file_entry("a.txt", data_key, inode_key),
        ];
        let tree_key = build_tree(&store, &mut entries)?;
        let tree_data = store.get(&GetRequest::new(&tree_key))?.ok_or("missing tree blob")?;
        let tree = read_tree(&tree_data)?;
        let entry = lookup_entry(&tree, "a.txt")?;
        assert_eq!(entry.name(), "a.txt");
        let de = dir_entry_from_fb(&entry)?;
        assert_eq!(de.inode_key, inode_key);
        assert_eq!(de.data_key, data_key);
        assert!(lookup_entry(&tree, "nonexistent").is_err());
        Ok(())
    }

    #[test]
    fn resolve_nested_path() -> std::result::Result<(), Box<dyn std::error::Error>> {
        let store = temp_store()?;
        let file_data = b"file contents";
        let file_blob_key = store.store(&StoreRequest::new(file_data))?;
        let file_inode_key = build_inode(
            &store,
            0o100644, 0, 0, file_data.len() as u64, 0, 0, 0, 1,
            schema::DataRef::Direct, &file_blob_key, None,
        )?;
        let mut sub_entries = vec![
            make_file_entry("file.txt", file_blob_key, file_inode_key),
        ];
        let sub_tree_key = build_tree(&store, &mut sub_entries)?;
        let dir_inode_key = build_inode(
            &store,
            0o40755, 0, 0, 0, 0, 0, 0, 2,
            schema::DataRef::Direct, &sub_tree_key, None,
        )?;
        let mut root_entries = vec![
            make_dir_entry("subdir", sub_tree_key, dir_inode_key),
        ];
        let root_tree_key = build_tree(&store, &mut root_entries)?;
        let resolved = resolve_path(&store, &root_tree_key, &["subdir", "file.txt"])?;
        assert_eq!(resolved, file_inode_key);
        Ok(())
    }
}
