//! Block pointer type — the leaf value stored in the patricia tree.
//!
//! Inspired by ZFS `blkptr_t`: each entry stores the CAS key for a data block
//! plus metadata for compression and snapshot diffing.

use caci_store::Key;

/// Compression algorithm for a stored block.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockCompression {
    None = 0,
    Zstd = 1,
}

impl BlockCompression {
    pub fn from_u8(v: u8) -> Option<Self> {
        match v {
            0 => Some(Self::None),
            1 => Some(Self::Zstd),
            _ => None,
        }
    }
}

/// Block pointer — the value stored at each leaf of the block map.
///
/// This is what maps a block number to its data in the CAS.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlockPtr {
    /// Content hash — the CAS key for this block's data.
    pub key: Key,
    /// Transaction generation this block was written in.
    /// Enables fast snapshot diffing: if `birth_gen <= snapshot_gen`,
    /// this block hasn't changed since that snapshot.
    pub birth_gen: u64,
    /// Logical (uncompressed) size in bytes.
    pub lsize: u32,
    /// Physical (compressed) size in bytes. Same as lsize if uncompressed.
    pub psize: u32,
    /// Compression algorithm.
    pub comp: BlockCompression,
}

/// A well-known key representing an all-zero block.
/// Any block that is entirely zeros maps to this key, avoiding storage.
pub static ZERO_BLOCK_PTR: BlockPtr = BlockPtr {
    key: caci_store::ZERO_KEY,
    birth_gen: 0,
    lsize: 0,
    psize: 0,
    comp: BlockCompression::None,
};

impl BlockPtr {
    /// Create a new uncompressed block pointer.
    pub fn new(key: Key, birth_gen: u64, size: u32) -> Self {
        Self {
            key,
            birth_gen,
            lsize: size,
            psize: size,
            comp: BlockCompression::None,
        }
    }

    /// Create a compressed block pointer.
    pub fn compressed(key: Key, birth_gen: u64, lsize: u32, psize: u32, comp: BlockCompression) -> Self {
        Self {
            key,
            birth_gen,
            lsize,
            psize,
            comp,
        }
    }

    /// Returns true if this block pointer refers to the zero block.
    pub fn is_zero(&self) -> bool {
        self.key == caci_store::ZERO_KEY
    }
}
