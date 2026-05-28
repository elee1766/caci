//! Pack file format definitions.

use caci_store::Key;

pub const PACK_MAGIC: &[u8; 8] = b"CACIPAK\0";
pub const INDEX_MAGIC: &[u8; 8] = b"CACIIDX\0";
pub const FORMAT_VERSION: u32 = 1;
pub const PACK_HEADER_SIZE: usize = 16;
pub const INDEX_HEADER_SIZE: usize = 16;
pub const PACK_ENTRY_HEADER_SIZE: usize = 36;
pub const INDEX_ENTRY_SIZE: usize = 44;

/// A pack entry's location within a pack file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BlobLocation {
    pub offset: u64,
    pub length: u32,
}

/// A 16-byte pack identifier.
pub type PackId = [u8; 16];

/// An index entry: key -> location.
#[derive(Debug, Clone, Copy)]
pub struct IndexEntry {
    pub key: Key,
    pub offset: u64,
    pub length: u32,
}

pub fn write_pack_header(buf: &mut Vec<u8>) {
    buf.extend_from_slice(PACK_MAGIC);
    buf.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    buf.extend_from_slice(&0u32.to_le_bytes());
}

pub fn validate_pack_header(buf: &[u8]) -> Result<(), &'static str> {
    if buf.len() < PACK_HEADER_SIZE {
        return Err("pack header too short");
    }
    if &buf[..8] != PACK_MAGIC {
        return Err("invalid pack magic");
    }
    let version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
    if version != FORMAT_VERSION {
        return Err("unsupported pack version");
    }
    Ok(())
}

pub fn write_pack_entry(buf: &mut Vec<u8>, key: &Key, data: &[u8]) -> u64 {
    let offset = buf.len() as u64;
    buf.extend_from_slice(key);
    buf.extend_from_slice(&(data.len() as u32).to_le_bytes());
    buf.extend_from_slice(data);
    offset
}

pub fn read_pack_entry(buf: &[u8], offset: u64, length: u32) -> Option<(Key, &[u8])> {
    let off = offset as usize;
    if off + PACK_ENTRY_HEADER_SIZE > buf.len() {
        return None;
    }
    let mut key = [0u8; 32];
    key.copy_from_slice(&buf[off..off + 32]);
    let stored_len = u32::from_le_bytes(buf[off + 32..off + 36].try_into().unwrap());
    if stored_len != length {
        return None;
    }
    let data_start = off + PACK_ENTRY_HEADER_SIZE;
    let data_end = data_start + length as usize;
    if data_end > buf.len() {
        return None;
    }
    Some((key, &buf[data_start..data_end]))
}

pub fn build_index(entries: &mut [IndexEntry]) -> Vec<u8> {
    entries.sort_by(|a, b| a.key.cmp(&b.key));
    let mut buf = Vec::with_capacity(INDEX_HEADER_SIZE + entries.len() * INDEX_ENTRY_SIZE);
    buf.extend_from_slice(INDEX_MAGIC);
    buf.extend_from_slice(&FORMAT_VERSION.to_le_bytes());
    buf.extend_from_slice(&(entries.len() as u32).to_le_bytes());
    for entry in entries.iter() {
        buf.extend_from_slice(&entry.key);
        buf.extend_from_slice(&entry.offset.to_le_bytes());
        buf.extend_from_slice(&(entry.length).to_le_bytes());
    }
    buf
}

pub fn validate_index_header(buf: &[u8]) -> Result<u32, &'static str> {
    if buf.len() < INDEX_HEADER_SIZE {
        return Err("index header too short");
    }
    if &buf[..8] != INDEX_MAGIC {
        return Err("invalid index magic");
    }
    let version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
    if version != FORMAT_VERSION {
        return Err("unsupported index version");
    }
    let count = u32::from_le_bytes(buf[12..16].try_into().unwrap());
    Ok(count)
}

pub fn search_index(buf: &[u8], key: &Key) -> Option<BlobLocation> {
    let count = validate_index_header(buf).ok()? as usize;
    let entries_start = INDEX_HEADER_SIZE;
    let expected_len = entries_start + count * INDEX_ENTRY_SIZE;
    if buf.len() < expected_len {
        return None;
    }

    let mut lo = 0usize;
    let mut hi = count;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let entry_offset = entries_start + mid * INDEX_ENTRY_SIZE;
        let mut entry_key = [0u8; 32];
        entry_key.copy_from_slice(&buf[entry_offset..entry_offset + 32]);
        match entry_key.cmp(key) {
            std::cmp::Ordering::Equal => {
                let offset = u64::from_le_bytes(
                    buf[entry_offset + 32..entry_offset + 40].try_into().unwrap(),
                );
                let length = u32::from_le_bytes(
                    buf[entry_offset + 40..entry_offset + 44].try_into().unwrap(),
                );
                return Some(BlobLocation { offset, length });
            }
            std::cmp::Ordering::Less => lo = mid + 1,
            std::cmp::Ordering::Greater => hi = mid,
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::hash;

    type E = Box<dyn std::error::Error>;

    #[test]
    fn pack_header_roundtrip() -> std::result::Result<(), E> {
        let mut buf = Vec::new();
        write_pack_header(&mut buf);
        assert_eq!(buf.len(), PACK_HEADER_SIZE);
        validate_pack_header(&buf).map_err(|e| e.to_string())?;
        Ok(())
    }

    #[test]
    fn pack_entry_roundtrip() {
        let mut buf = Vec::new();
        write_pack_header(&mut buf);
        let data = b"hello world";
        let key = hash(data);
        let offset = write_pack_entry(&mut buf, &key, data);
        let (read_key, read_data) = read_pack_entry(&buf, offset, data.len() as u32)
            .expect("failed to read pack entry");
        assert_eq!(read_key, key);
        assert_eq!(read_data, data);
    }

    #[test]
    fn index_build_and_search() -> std::result::Result<(), E> {
        let keys: Vec<Key> = (0..100).map(|i| hash(&[i])).collect();
        let mut entries: Vec<IndexEntry> = keys
            .iter()
            .enumerate()
            .map(|(i, key)| IndexEntry {
                key: *key,
                offset: (i * 100) as u64,
                length: 50,
            })
            .collect();
        let index_buf = build_index(&mut entries);
        let count = validate_index_header(&index_buf).map_err(|e| e.to_string())?;
        assert_eq!(count, 100);
        for key in &keys {
            let loc = search_index(&index_buf, key).expect("key not found in index");
            assert_eq!(loc.length, 50);
        }
        let missing = hash(b"not in index");
        assert!(search_index(&index_buf, &missing).is_none());
        Ok(())
    }
}
