//! FUSE helper types and conversion functions for fuser.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use fuser::{FileAttr, FileType};

use crate::generated::caci::fs as schema;
use caci_store::Key;

pub const BLOCK_SIZE: u32 = 512;

/// Open file state tracked per file handle.
pub struct OpenFile {
    pub key: Key,
    pub data: Option<Vec<u8>>,
    pub dirty: bool,
    /// Passthrough backing ID — must be kept alive for the duration of the open.
    /// When this is dropped, the kernel releases its reference to the backing file.
    pub backing_id: Option<fuser::BackingId>,
}

/// Build a `FileAttr` from a full inode FlatBuffer.
pub fn inode_to_attr(ino: u64, inode: &schema::Inode<'_>) -> FileAttr {
    let kind = mode_to_filetype(inode.mode());
    let perm = (inode.mode() & 0o7777) as u16;
    FileAttr {
        ino: fuser::INodeNo(ino),
        size: inode.size(),
        blocks: (inode.size() + 511) / 512,
        atime: ns_to_systime(inode.atime_ns()),
        mtime: ns_to_systime(inode.mtime_ns()),
        ctime: ns_to_systime(inode.ctime_ns()),
        crtime: UNIX_EPOCH,
        kind,
        perm,
        nlink: inode.nlink(),
        uid: inode.uid(),
        gid: inode.gid(),
        rdev: 0,
        blksize: BLOCK_SIZE,
        flags: 0,
    }
}

/// Build a `FileAttr` from inline `DirEntry` metadata, avoiding a CAS
/// read for the full inode blob.
pub fn entry_to_attr(ino: u64, entry: &crate::tree::DirEntry) -> FileAttr {
    let nlink: u32 = if mode_is_dir(entry.mode) { 2 } else { 1 };
    let kind = mode_to_filetype(entry.mode);
    let perm = (entry.mode & 0o7777) as u16;
    let mtime = ns_to_systime(entry.mtime_ns);

    FileAttr {
        ino: fuser::INodeNo(ino),
        size: entry.size,
        blocks: (entry.size + 511) / 512,
        atime: mtime,
        mtime,
        ctime: mtime,
        crtime: UNIX_EPOCH,
        kind,
        perm,
        nlink,
        uid: entry.uid,
        gid: entry.gid,
        rdev: 0,
        blksize: BLOCK_SIZE,
        flags: 0,
    }
}

/// Build a minimal FileAttr for a read-only virtual directory (root, .snapshots, snapshot roots).
pub fn dir_attr(ino: u64, perm: u16) -> FileAttr {
    let now = SystemTime::now();
    FileAttr {
        ino: fuser::INodeNo(ino),
        size: 0,
        blocks: 0,
        atime: now,
        mtime: now,
        ctime: now,
        crtime: UNIX_EPOCH,
        kind: FileType::Directory,
        perm,
        nlink: 2,
        uid: unsafe { libc::getuid() },
        gid: unsafe { libc::getgid() },
        rdev: 0,
        blksize: BLOCK_SIZE,
        flags: 0,
    }
}

pub fn mode_is_dir(mode: u32) -> bool {
    (mode & libc::S_IFMT) == libc::S_IFDIR
}

pub fn mode_is_symlink(mode: u32) -> bool {
    (mode & libc::S_IFMT) == libc::S_IFLNK
}

/// Convert a mode to a fuser FileType.
pub fn mode_to_filetype(mode: u32) -> FileType {
    if mode_is_dir(mode) {
        FileType::Directory
    } else if mode_is_symlink(mode) {
        FileType::Symlink
    } else {
        FileType::RegularFile
    }
}

/// Convert a schema FileType to a fuser FileType for readdir.
pub fn schema_to_filetype(ft: schema::FileType) -> FileType {
    match ft {
        schema::FileType::Directory => FileType::Directory,
        schema::FileType::Symlink => FileType::Symlink,
        _ => FileType::RegularFile,
    }
}

/// Convert a mode to a schema FileType.
pub fn mode_to_schema_filetype(mode: u32) -> schema::FileType {
    if mode_is_dir(mode) {
        schema::FileType::Directory
    } else if mode_is_symlink(mode) {
        schema::FileType::Symlink
    } else {
        schema::FileType::Regular
    }
}

fn ns_to_systime(ns: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_nanos(ns)
}

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_nanos() as u64
}
