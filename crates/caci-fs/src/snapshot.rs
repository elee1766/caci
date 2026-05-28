//! Snapshot operations — create, list, and restore filesystem snapshots.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::metadata::MetadataStore;
use crate::tree;
use caci_store::{BlobStore, Key, key_to_hex, ZERO_KEY};
use caci_store::GetRequest;

/// A snapshot with its metadata.
#[derive(Debug, Clone)]
pub struct SnapshotInfo {
    pub name: String,
    pub snapshot_key: Key,
    pub root_key: Key,
    pub parent_key: Option<Key>,
    pub timestamp_ns: u64,
    pub message: String,
    pub created_at: u64,
}

/// Create a snapshot of the current HEAD.
pub fn create(
    store: &dyn BlobStore,
    meta: &MetadataStore,
    name: &str,
    message: &str,
) -> anyhow::Result<SnapshotInfo> {
    let root_key = meta.get_head()?;
    let snapshots = meta.list_snapshots()?;
    let parent_key = snapshots.last().map(|s| s.snapshot_key);
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let timestamp_ns = now.as_nanos() as u64;
    let snapshot_key = tree::build_snapshot(
        store,
        &root_key,
        parent_key.as_ref(),
        timestamp_ns,
        message,
    )?;
    meta.create_snapshot(name, &snapshot_key, now.as_secs())?;
    tracing::info!(
        name,
        snapshot_key = key_to_hex(&snapshot_key),
        root_key = key_to_hex(&root_key),
        "snapshot created"
    );
    Ok(SnapshotInfo {
        name: name.to_string(),
        snapshot_key,
        root_key,
        parent_key,
        timestamp_ns,
        message: message.to_string(),
        created_at: now.as_secs(),
    })
}

/// List all snapshots with their full metadata.
pub fn list(
    store: &dyn BlobStore,
    meta: &MetadataStore,
) -> anyhow::Result<Vec<SnapshotInfo>> {
    let refs = meta.list_snapshots()?;
    let mut infos = Vec::with_capacity(refs.len());
    for snap_ref in refs {
        let info = load_snapshot_info(store, &snap_ref)?;
        infos.push(info);
    }
    Ok(infos)
}

/// Get a single snapshot by name with full metadata.
pub fn get(
    store: &dyn BlobStore,
    meta: &MetadataStore,
    name: &str,
) -> anyhow::Result<SnapshotInfo> {
    let snap_ref = meta.get_snapshot(name)?;
    load_snapshot_info(store, &snap_ref)
}

/// Restore a snapshot — set HEAD to the snapshot's root tree key.
pub fn restore(
    store: &dyn BlobStore,
    meta: &MetadataStore,
    name: &str,
) -> anyhow::Result<SnapshotInfo> {
    let info = get(store, meta, name)?;
    meta.set_head(&info.root_key)?;
    tracing::info!(
        name,
        root_key = key_to_hex(&info.root_key),
        "snapshot restored"
    );
    Ok(info)
}

/// Delete a snapshot reference.
pub fn delete(meta: &MetadataStore, name: &str) -> anyhow::Result<bool> {
    let deleted = meta.delete_snapshot(name)?;
    if deleted {
        tracing::info!(name, "snapshot deleted");
    }
    Ok(deleted)
}

fn load_snapshot_info(
    store: &dyn BlobStore,
    snap_ref: &crate::metadata::SnapshotRef,
) -> anyhow::Result<SnapshotInfo> {
    let blob = store
        .get(&GetRequest::new(&snap_ref.snapshot_key))?
        .ok_or_else(|| anyhow::anyhow!("snapshot blob not found"))?;
    let snap = tree::read_snapshot(&blob)?;
    let root_key = tree::extract_key(snap.root_key())?;
    let parent_key = snap
        .parent_key()
        .map(|v| tree::extract_key(Some(v)))
        .transpose()?
        .filter(|k| *k != ZERO_KEY);
    Ok(SnapshotInfo {
        name: snap_ref.name.clone(),
        snapshot_key: snap_ref.snapshot_key,
        root_key,
        parent_key,
        timestamp_ns: snap.timestamp_ns(),
        message: snap.message().unwrap_or("").to_string(),
        created_at: snap_ref.created_at,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::hash;
    use caci_store_file::FileStore;
    use crate::generated::caci::fs as schema;
    use crate::metadata::MetadataStore;
    use crate::tree::{build_tree, DirEntry, build_inode};
    use std::path::PathBuf;

    fn setup() -> anyhow::Result<(FileStore, MetadataStore)> {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = PathBuf::from("/tmp/opencode/caci_test_snapshot")
            .join(format!("{}_{}", std::process::id(), id));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).ok();
        }
        let store = FileStore::new(dir.join("blobs"))?;
        let meta = MetadataStore::open(dir.join("meta.db"))?;
        let root_key = build_tree(&store, &mut [])?;
        meta.set_head(&root_key)?;
        Ok((store, meta))
    }

    #[test]
    fn create_and_list() -> anyhow::Result<()> {
        let (store, meta) = setup()?;
        let snap = create(&store, &meta, "v1", "first snapshot")?;
        assert_eq!(snap.name, "v1");
        assert_eq!(snap.message, "first snapshot");
        assert!(snap.parent_key.is_none());
        let snaps = list(&store, &meta)?;
        assert_eq!(snaps.len(), 1);
        assert_eq!(snaps[0].name, "v1");
        Ok(())
    }

    #[test]
    fn create_multiple_with_parent_chain() -> anyhow::Result<()> {
        let (store, meta) = setup()?;
        let s1 = create(&store, &meta, "v1", "first")?;
        let s2 = create(&store, &meta, "v2", "second")?;
        assert!(s1.parent_key.is_none());
        assert_eq!(s2.parent_key, Some(s1.snapshot_key));
        Ok(())
    }

    #[test]
    fn get_snapshot() -> anyhow::Result<()> {
        let (store, meta) = setup()?;
        create(&store, &meta, "v1", "test")?;
        let info = get(&store, &meta, "v1")?;
        assert_eq!(info.name, "v1");
        assert_eq!(info.message, "test");
        Ok(())
    }

    #[test]
    fn restore_snapshot() -> anyhow::Result<()> {
        let (store, meta) = setup()?;
        let s1 = create(&store, &meta, "v1", "empty")?;
        let original_root = s1.root_key;
        let data_key = hash(b"hello");
        let inode_key = build_inode(
            &store, 0o100644, 0, 0, 5, 0, 0, 0, 1,
            schema::DataRef::Direct, &data_key, None,
        )?;
        let mut entries = vec![DirEntry {
            name: "file.txt".into(),
            file_type: schema::FileType::Regular,
            mode: 0o100644,
            size: 5,
            mtime_ns: 0,
            uid: 0,
            gid: 0,
            data_ref: schema::DataRef::Direct,
            data_key,
            inode_key,
        }];
        let new_root = build_tree(&store, &mut entries)?;
        meta.set_head(&new_root)?;
        assert_ne!(meta.get_head()?, original_root);
        restore(&store, &meta, "v1")?;
        assert_eq!(meta.get_head()?, original_root);
        Ok(())
    }

    #[test]
    fn delete_snapshot() -> anyhow::Result<()> {
        let (store, meta) = setup()?;
        create(&store, &meta, "v1", "test")?;
        assert!(delete(&meta, "v1")?);
        assert!(!delete(&meta, "v1")?);
        let snaps = list(&store, &meta)?;
        assert!(snaps.is_empty());
        Ok(())
    }
}
