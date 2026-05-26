//! Pluggable file chunking for splitting files into content-addressed blobs.

use crate::{BlobStore, Result};
use crate::types::Key;

/// Default chunk size: 64 KiB.
pub const DEFAULT_CHUNK_SIZE: usize = 64 * 1024;

/// Result of chunking a file's data.
pub enum ChunkResult {
    /// File fits in a single blob.
    Single(Key),
    /// File was split into multiple chunks.
    Multiple(Vec<Key>),
}

/// Split data into fixed-size chunks and store each in the blob store.
pub fn chunk_fixed(store: &dyn BlobStore, data: &[u8], chunk_size: usize) -> Result<ChunkResult> {
    let chunk_size = if chunk_size == 0 { DEFAULT_CHUNK_SIZE } else { chunk_size };

    if data.len() <= chunk_size {
        let key = store.store(data)?;
        return Ok(ChunkResult::Single(key));
    }

    let mut keys = Vec::with_capacity((data.len() + chunk_size - 1) / chunk_size);
    for chunk in data.chunks(chunk_size) {
        let key = store.store(chunk)?;
        keys.push(key);
    }

    Ok(ChunkResult::Multiple(keys))
}

/// Reassemble a file from its chunks.
pub fn read_chunks(store: &dyn BlobStore, keys: &[Key]) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    for key in keys {
        let chunk = store.get(key)?.ok_or(crate::StoreError::NotFound)?;
        data.extend_from_slice(&chunk);
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::MemStore;

    fn temp_store() -> MemStore {
        MemStore::new()
    }

    #[test]
    fn small_file_single_blob() {
        let store = temp_store();
        let data = b"small file content";
        match chunk_fixed(&store, data, 1024).unwrap() {
            ChunkResult::Single(key) => {
                let retrieved = store.get(&key).unwrap().unwrap();
                assert_eq!(retrieved, data);
            }
            ChunkResult::Multiple(_) => panic!("expected single blob"),
        }
    }

    #[test]
    fn exact_chunk_size_single() {
        let store = temp_store();
        let data = vec![0xAA; 1024];
        match chunk_fixed(&store, &data, 1024).unwrap() {
            ChunkResult::Single(key) => {
                let retrieved = store.get(&key).unwrap().unwrap();
                assert_eq!(retrieved, data);
            }
            ChunkResult::Multiple(_) => panic!("expected single blob"),
        }
    }

    #[test]
    fn large_file_multiple_chunks() {
        let store = temp_store();
        let data: Vec<u8> = (0..=255).cycle().take(10_000).collect();
        match chunk_fixed(&store, &data, 4096).unwrap() {
            ChunkResult::Multiple(keys) => {
                assert_eq!(keys.len(), 3);
                let reassembled = read_chunks(&store, &keys).unwrap();
                assert_eq!(reassembled, data);
            }
            ChunkResult::Single(_) => panic!("expected multiple chunks"),
        }
    }

    #[test]
    fn dedup_identical_chunks() {
        let store = temp_store();
        let data = vec![0u8; 4096 * 3];
        match chunk_fixed(&store, &data, 4096).unwrap() {
            ChunkResult::Multiple(keys) => {
                assert_eq!(keys.len(), 3);
                assert_eq!(keys[0], keys[1]);
                assert_eq!(keys[1], keys[2]);
            }
            ChunkResult::Single(_) => panic!("expected multiple chunks"),
        }
    }

    #[test]
    fn empty_file() {
        let store = temp_store();
        match chunk_fixed(&store, &[], 4096).unwrap() {
            ChunkResult::Single(key) => {
                let retrieved = store.get(&key).unwrap().unwrap();
                assert!(retrieved.is_empty());
            }
            ChunkResult::Multiple(_) => panic!("expected single blob"),
        }
    }

    #[test]
    fn default_chunk_size_used() {
        let store = temp_store();
        let data = vec![0xBB; DEFAULT_CHUNK_SIZE + 1];
        match chunk_fixed(&store, &data, 0).unwrap() {
            ChunkResult::Multiple(keys) => {
                assert_eq!(keys.len(), 2);
                let reassembled = read_chunks(&store, &keys).unwrap();
                assert_eq!(reassembled, data);
            }
            ChunkResult::Single(_) => panic!("expected multiple chunks"),
        }
    }
}
