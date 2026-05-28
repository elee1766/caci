//! LMDB-backed metadata store for mutable filesystem state.
//!
//! Stores mutable pointers that the content-addressed store can't:
//! - HEAD: the current root tree key
//! - Snapshots: named references to snapshot blob keys

use std::path::Path;

use heed::types::{Bytes, Str};
use heed::{Database, Env, EnvOpenOptions};

use caci_store::Key;

/// Errors from metadata store operations.
#[derive(Debug, thiserror::Error)]
pub enum MetadataError {
    #[error("lmdb error: {0}")]
    Lmdb(#[from] heed::Error),
    #[error("head not set")]
    HeadNotSet,
    #[error("snapshot not found: {0}")]
    SnapshotNotFound(String),
}

pub type Result<T> = std::result::Result<T, MetadataError>;

/// A named snapshot reference.
#[derive(Debug, Clone)]
pub struct SnapshotRef {
    pub name: String,
    pub snapshot_key: Key,
    pub created_at: u64,
}

/// Snapshot value stored in LMDB: [32-byte key][8-byte created_at LE]
const SNAPSHOT_VALUE_SIZE: usize = 40;

fn encode_snapshot_value(snapshot_key: &Key, created_at: u64) -> [u8; SNAPSHOT_VALUE_SIZE] {
    let mut buf = [0u8; SNAPSHOT_VALUE_SIZE];
    buf[..32].copy_from_slice(snapshot_key);
    buf[32..40].copy_from_slice(&created_at.to_le_bytes());
    buf
}

fn decode_snapshot_value(name: &str, buf: &[u8]) -> Option<SnapshotRef> {
    if buf.len() < SNAPSHOT_VALUE_SIZE {
        return None;
    }
    let mut snapshot_key = [0u8; 32];
    snapshot_key.copy_from_slice(&buf[..32]);
    let created_at = u64::from_le_bytes(
        buf[32..40]
            .try_into()
            .expect("slice is exactly 8 bytes"),
    );
    Some(SnapshotRef {
        name: name.to_string(),
        snapshot_key,
        created_at,
    })
}

/// LMDB-backed metadata store.
pub struct MetadataStore {
    env: Env,
    /// Single-value store: key "HEAD" → 32-byte root tree key.
    head_db: Database<Str, Bytes>,
    /// Snapshot refs: name (string) → [32-byte snapshot_key][8-byte created_at LE].
    snapshots_db: Database<Str, Bytes>,
}

// SAFETY: heed::Env is Send + Sync, and our Database handles are just type markers.
// The Env handles thread safety internally via LMDB's MVCC.
unsafe impl Send for MetadataStore {}
unsafe impl Sync for MetadataStore {}

impl MetadataStore {
    /// Open or create a metadata store at the given directory path.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path = path.as_ref();
        std::fs::create_dir_all(path).map_err(|e| {
            heed::Error::Io(e)
        })?;

        let env = unsafe {
            EnvOpenOptions::new()
                .map_size(64 * 1024 * 1024) // 64 MB max (sparse, doesn't allocate upfront)
                .max_dbs(2)
                .open(path)?
        };

        let mut wtxn = env.write_txn()?;
        let head_db = env.create_database(&mut wtxn, Some("head"))?;
        let snapshots_db = env.create_database(&mut wtxn, Some("snapshots"))?;
        wtxn.commit()?;

        Ok(Self {
            env,
            head_db,
            snapshots_db,
        })
    }

    // -- HEAD --

    /// Get the current HEAD root tree key.
    pub fn get_head(&self) -> Result<Key> {
        let rtxn = self.env.read_txn()?;
        let val = self.head_db.get(&rtxn, "HEAD")?;
        match val {
            Some(bytes) if bytes.len() >= 32 => {
                let mut key = [0u8; 32];
                key.copy_from_slice(&bytes[..32]);
                Ok(key)
            }
            _ => Err(MetadataError::HeadNotSet),
        }
    }

    /// Set the HEAD root tree key.
    pub fn set_head(&self, root_key: &Key) -> Result<()> {
        let mut wtxn = self.env.write_txn()?;
        self.head_db.put(&mut wtxn, "HEAD", root_key.as_slice())?;
        wtxn.commit()?;
        Ok(())
    }

    // -- Snapshots --

    /// Create a named snapshot reference.
    pub fn create_snapshot(&self, name: &str, snapshot_key: &Key, created_at: u64) -> Result<()> {
        let val = encode_snapshot_value(snapshot_key, created_at);
        let mut wtxn = self.env.write_txn()?;
        self.snapshots_db.put(&mut wtxn, name, val.as_slice())?;
        wtxn.commit()?;
        Ok(())
    }

    /// Get a snapshot reference by name.
    pub fn get_snapshot(&self, name: &str) -> Result<SnapshotRef> {
        let rtxn = self.env.read_txn()?;
        let val = self.snapshots_db.get(&rtxn, name)?;
        match val.and_then(|b| decode_snapshot_value(name, b)) {
            Some(snap) => Ok(snap),
            None => Err(MetadataError::SnapshotNotFound(name.to_string())),
        }
    }

    /// List all snapshot references, sorted by name.
    pub fn list_snapshots(&self) -> Result<Vec<SnapshotRef>> {
        let rtxn = self.env.read_txn()?;
        let mut snapshots = Vec::new();
        let iter = self.snapshots_db.iter(&rtxn)?;
        for result in iter {
            let (name, val) = result?;
            if let Some(snap) = decode_snapshot_value(name, val) {
                snapshots.push(snap);
            }
        }
        // Sort by created_at for consistent ordering
        snapshots.sort_by_key(|s| s.created_at);
        Ok(snapshots)
    }

    /// Delete a snapshot reference by name. Returns true if it existed.
    pub fn delete_snapshot(&self, name: &str) -> Result<bool> {
        let mut wtxn = self.env.write_txn()?;
        let existed = self.snapshots_db.delete(&mut wtxn, name)?;
        wtxn.commit()?;
        Ok(existed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::hash;

    fn temp_store() -> Result<MetadataStore> {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = std::path::PathBuf::from("/tmp/opencode/caci_test_meta_lmdb")
            .join(format!("{}_{}", std::process::id(), id));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).ok();
        }
        MetadataStore::open(&dir)
    }

    #[test]
    fn head_set_and_get() -> Result<()> {
        let store = temp_store()?;
        let key = hash(b"root tree");
        store.set_head(&key)?;
        assert_eq!(store.get_head()?, key);
        Ok(())
    }

    #[test]
    fn head_update() -> Result<()> {
        let store = temp_store()?;
        let key1 = hash(b"root1");
        let key2 = hash(b"root2");
        store.set_head(&key1)?;
        store.set_head(&key2)?;
        assert_eq!(store.get_head()?, key2);
        Ok(())
    }

    #[test]
    fn head_not_set() -> Result<()> {
        let store = temp_store()?;
        assert!(matches!(store.get_head(), Err(MetadataError::HeadNotSet)));
        Ok(())
    }

    #[test]
    fn snapshot_crud() -> Result<()> {
        let store = temp_store()?;
        let key = hash(b"snapshot data");
        store.create_snapshot("v1.0", &key, 1000)?;
        let snap = store.get_snapshot("v1.0")?;
        assert_eq!(snap.name, "v1.0");
        assert_eq!(snap.snapshot_key, key);
        assert_eq!(snap.created_at, 1000);
        let list = store.list_snapshots()?;
        assert_eq!(list.len(), 1);
        assert!(store.delete_snapshot("v1.0")?);
        assert!(!store.delete_snapshot("v1.0")?);
        Ok(())
    }

    #[test]
    fn snapshot_not_found() -> Result<()> {
        let store = temp_store()?;
        assert!(matches!(
            store.get_snapshot("nope"),
            Err(MetadataError::SnapshotNotFound(_))
        ));
        Ok(())
    }
}
