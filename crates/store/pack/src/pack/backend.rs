//! PackBackend trait and LocalBackend implementation.

use std::io;
use std::path::PathBuf;

/// Where pack data lives. Abstracts local filesystem vs remote storage.
pub trait PackBackend: Send + Sync {
    fn read_range(&self, pack_id: &str, offset: u64, length: u32) -> io::Result<Vec<u8>>;
    fn read_pack(&self, pack_id: &str) -> io::Result<Vec<u8>>;
    fn write_file(&self, name: &str, data: &[u8]) -> io::Result<()>;
    fn list_pack_ids(&self) -> io::Result<Vec<String>>;
    fn read_file(&self, name: &str) -> io::Result<Vec<u8>>;
}

/// Local filesystem backend.
pub struct LocalBackend {
    dir: PathBuf,
}

impl LocalBackend {
    pub fn new(dir: impl Into<PathBuf>) -> io::Result<Self> {
        let dir = dir.into();
        std::fs::create_dir_all(&dir)?;
        Ok(Self { dir })
    }
}

impl PackBackend for LocalBackend {
    fn read_range(&self, pack_id: &str, offset: u64, length: u32) -> io::Result<Vec<u8>> {
        use std::io::Read;
        use std::io::Seek;
        let path = self.dir.join(format!("{pack_id}.pack"));
        let mut f = std::fs::File::open(&path)?;
        f.seek(std::io::SeekFrom::Start(offset))?;
        let mut buf = vec![0u8; length as usize];
        f.read_exact(&mut buf)?;
        Ok(buf)
    }

    fn read_pack(&self, pack_id: &str) -> io::Result<Vec<u8>> {
        std::fs::read(self.dir.join(format!("{pack_id}.pack")))
    }

    fn read_file(&self, name: &str) -> io::Result<Vec<u8>> {
        std::fs::read(self.dir.join(name))
    }

    fn write_file(&self, name: &str, data: &[u8]) -> io::Result<()> {
        std::fs::write(self.dir.join(name), data)
    }

    fn list_pack_ids(&self) -> io::Result<Vec<String>> {
        let mut ids = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let name = name.to_string_lossy();
            if let Some(id) = name.strip_suffix(".pack") {
                ids.push(id.to_string());
            }
        }
        Ok(ids)
    }
}
