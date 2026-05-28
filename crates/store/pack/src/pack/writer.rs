//! Pack writer — buffers blob entries and seals them into a pack + index + filter.

use caci_store::{Key, hash as blake3_hash};
use super::format::{self, IndexEntry};
use super::index::PackFilter;

/// A pack being built.
pub struct PackWriter {
    buf: Vec<u8>,
    entries: Vec<IndexEntry>,
    keys: Vec<Key>,
    target_size: usize,
}

/// The result of sealing a pack.
pub struct SealedPack {
    pub pack_data: Vec<u8>,
    pub index_data: Vec<u8>,
    pub filter_data: Vec<u8>,
    pub pack_id: [u8; 16],
    pub entry_count: usize,
}

impl PackWriter {
    pub fn new(target_size: usize) -> Self {
        let mut buf = Vec::with_capacity(target_size);
        format::write_pack_header(&mut buf);
        Self {
            buf,
            entries: Vec::new(),
            keys: Vec::new(),
            target_size,
        }
    }

    pub fn size(&self) -> usize {
        self.buf.len()
    }

    pub fn should_seal(&self) -> bool {
        self.buf.len() >= self.target_size
    }

    pub fn entry_count(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn append(&mut self, key: &Key, data: &[u8]) -> bool {
        let offset = format::write_pack_entry(&mut self.buf, key, data);
        self.entries.push(IndexEntry {
            key: *key,
            offset,
            length: data.len() as u32,
        });
        self.keys.push(*key);
        self.should_seal()
    }

    pub fn contains(&self, key: &Key) -> bool {
        self.keys.iter().any(|k| k == key)
    }

    pub fn buf_ref(&self) -> &[u8] {
        &self.buf
    }

    pub fn entries_ref(&self) -> &[IndexEntry] {
        &self.entries
    }

    pub fn seal(mut self) -> SealedPack {
        let pack_data = self.buf;
        let index_data = format::build_index(&mut self.entries);
        let filter_data = PackFilter::build(&self.keys)
            .map(|f| f.to_bytes())
            .unwrap_or_default();
        let full_hash = blake3_hash(&pack_data);
        let mut pack_id = [0u8; 16];
        pack_id.copy_from_slice(&full_hash[..16]);
        let entry_count = self.entries.len();
        SealedPack {
            pack_data,
            index_data,
            filter_data,
            pack_id,
            entry_count,
        }
    }

    pub fn reset(&mut self) {
        self.buf.clear();
        format::write_pack_header(&mut self.buf);
        self.entries.clear();
        self.keys.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::hash;

    type E = Box<dyn std::error::Error>;

    #[test]
    fn write_and_seal() -> std::result::Result<(), E> {
        let mut writer = PackWriter::new(1024 * 1024);
        let data = b"test blob data";
        let key = hash(data);
        assert!(!writer.append(&key, data));
        assert_eq!(writer.entry_count(), 1);
        let sealed = writer.seal();
        assert_eq!(sealed.entry_count, 1);
        format::validate_pack_header(&sealed.pack_data).map_err(|e| e.to_string())?;
        let count = format::validate_index_header(&sealed.index_data).map_err(|e| e.to_string())?;
        assert_eq!(count, 1);
        let loc = format::search_index(&sealed.index_data, &key).expect("key not found in index");
        let (rk, rd) = format::read_pack_entry(&sealed.pack_data, loc.offset, loc.length)
            .expect("failed to read pack entry");
        assert_eq!(rk, key);
        assert_eq!(rd, data);
        let filter = PackFilter::from_bytes(&sealed.filter_data).expect("failed to deserialize filter");
        assert!(filter.maybe_contains(&key));
        Ok(())
    }

    #[test]
    fn seal_triggers_at_target_size() {
        let mut writer = PackWriter::new(200);
        let data = [0xAA; 100];
        let key1 = hash(&data);
        assert!(!writer.append(&key1, &data));
        let data2 = [0xBB; 100];
        let key2 = hash(&data2);
        assert!(writer.append(&key2, &data2));
    }

    #[test]
    fn many_entries() {
        let mut writer = PackWriter::new(1024 * 1024);
        for i in 0u32..500 {
            let data = i.to_le_bytes();
            let key = hash(&data);
            writer.append(&key, &data);
        }
        let sealed = writer.seal();
        assert_eq!(sealed.entry_count, 500);
        for i in [0u32, 100, 499] {
            let data = i.to_le_bytes();
            let key = hash(&data);
            let loc = format::search_index(&sealed.index_data, &key)
                .expect("key not found in index");
            let (rk, rd) =
                format::read_pack_entry(&sealed.pack_data, loc.offset, loc.length)
                    .expect("failed to read pack entry");
            assert_eq!(rk, key);
            assert_eq!(rd, &data);
        }
    }
}
