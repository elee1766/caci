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

    /// Open (or create) a pack file for direct appending. Returns an opaque handle.
    fn open_pack(&self, pack_id: &str) -> io::Result<Box<dyn PackFile>>;

    /// Memory-map a sealed pack file for zero-syscall reads.
    fn mmap_pack(&self, pack_id: &str) -> io::Result<MmapPack>;
}

/// A memory-mapped pack file. Reads are direct memory accesses — no syscalls.
pub struct MmapPack {
    ptr: *const u8,
    len: usize,
}

unsafe impl Send for MmapPack {}
unsafe impl Sync for MmapPack {}

impl MmapPack {
    /// Read a range from the mmap'd pack. No syscall, just pointer arithmetic.
    #[inline]
    pub fn read_range(&self, offset: u64, length: u32) -> Option<&[u8]> {
        let off = offset as usize;
        let end = off + length as usize;
        if end > self.len {
            return None;
        }
        Some(unsafe { std::slice::from_raw_parts(self.ptr.add(off), length as usize) })
    }

    pub fn len(&self) -> usize {
        self.len
    }
}

impl Drop for MmapPack {
    fn drop(&mut self) {
        if !self.ptr.is_null() && self.len > 0 {
            unsafe { libc::munmap(self.ptr as *mut libc::c_void, self.len) };
        }
    }
}

/// A pack file open for writing. Supports direct pwrite for zero-copy appends.
pub trait PackFile: Send + Sync {
    /// Write data at the given offset. Uses pwrite — no intermediate buffer.
    fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<()>;
    /// Scatter-gather write: write multiple buffers at an offset in a single syscall.
    fn write_vectored_at(&self, offset: u64, bufs: &[&[u8]]) -> io::Result<()> {
        // Default: fallback to sequential writes
        let mut off = offset;
        for buf in bufs {
            self.write_at(off, buf)?;
            off += buf.len() as u64;
        }
        Ok(())
    }
    /// Current file size (for tracking the append offset).
    fn size(&self) -> io::Result<u64>;
    /// Sync to disk.
    fn sync(&self) -> io::Result<()>;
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

/// A local file open for direct writes.
struct LocalPackFile {
    file: std::fs::File,
}

impl PackFile for LocalPackFile {
    fn write_at(&self, offset: u64, data: &[u8]) -> io::Result<()> {
        use std::os::unix::fs::FileExt;
        self.file.write_all_at(data, offset)
    }

    fn write_vectored_at(&self, offset: u64, bufs: &[&[u8]]) -> io::Result<()> {
        use std::os::unix::io::AsRawFd;
        let iovecs: Vec<libc::iovec> = bufs.iter().map(|b| libc::iovec {
            iov_base: b.as_ptr() as *mut libc::c_void,
            iov_len: b.len(),
        }).collect();
        let ret = unsafe {
            libc::pwritev(
                self.file.as_raw_fd(),
                iovecs.as_ptr(),
                iovecs.len() as libc::c_int,
                offset as libc::off_t,
            )
        };
        if ret < 0 {
            Err(io::Error::last_os_error())
        } else {
            Ok(())
        }
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.file.metadata()?.len())
    }

    fn sync(&self) -> io::Result<()> {
        self.file.sync_data()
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

    fn mmap_pack(&self, pack_id: &str) -> io::Result<MmapPack> {
        use std::os::unix::io::AsRawFd;
        let path = self.dir.join(format!("{pack_id}.pack"));
        let file = std::fs::File::open(&path)?;
        let len = file.metadata()?.len() as usize;
        if len == 0 {
            return Ok(MmapPack { ptr: std::ptr::null(), len: 0 });
        }
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ,
                libc::MAP_PRIVATE | libc::MAP_POPULATE,
                file.as_raw_fd(),
                0,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }
        // Advise sequential access for readahead
        unsafe { libc::madvise(ptr, len, libc::MADV_SEQUENTIAL) };
        Ok(MmapPack { ptr: ptr as *const u8, len })
    }

    fn open_pack(&self, pack_id: &str) -> io::Result<Box<dyn PackFile>> {
        use std::os::unix::io::AsRawFd;
        let path = self.dir.join(format!("{pack_id}.pack"));
        let file = std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(&path)?;
        // Pre-allocate space to avoid filesystem metadata updates during writes.
        // fallocate reserves blocks without zeroing — fast on ext4/btrfs/xfs.
        unsafe {
            libc::fallocate(file.as_raw_fd(), 0, 0, 512 * 1024 * 1024);
        }
        Ok(Box::new(LocalPackFile { file }))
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
