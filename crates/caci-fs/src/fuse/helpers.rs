//! FUSE helper types and conversion functions for fuse-backend-rs.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::generated::caci::fs as schema;
use caci_store::Key;

pub const BLOCK_SIZE: u32 = 512;

/// Open file state tracked per file handle.
pub struct OpenFile {
    pub key: Key,
    pub data: Option<Vec<u8>>,
    pub dirty: bool,
}

/// Build a `libc::stat64` from a full inode FlatBuffer.
pub fn inode_to_stat(ino: u64, inode: &schema::Inode<'_>) -> libc::stat64 {
    let mode = inode.mode();
    let size = inode.size() as i64;
    let blocks = ((inode.size() + 511) / 512) as i64;
    let atime = ns_to_timespec(inode.atime_ns());
    let mtime = ns_to_timespec(inode.mtime_ns());
    let ctime = ns_to_timespec(inode.ctime_ns());

    let mut st: libc::stat64 = unsafe { std::mem::zeroed() };
    st.st_ino = ino;
    st.st_mode = mode;
    st.st_nlink = inode.nlink() as u64;
    st.st_uid = inode.uid();
    st.st_gid = inode.gid();
    st.st_size = size;
    st.st_blocks = blocks;
    st.st_blksize = BLOCK_SIZE as i64;
    st.st_atime = atime.tv_sec;
    st.st_atime_nsec = atime.tv_nsec;
    st.st_mtime = mtime.tv_sec;
    st.st_mtime_nsec = mtime.tv_nsec;
    st.st_ctime = ctime.tv_sec;
    st.st_ctime_nsec = ctime.tv_nsec;
    st
}

/// Build a `libc::stat64` from inline `DirEntry` metadata, avoiding a CAS
/// read for the full inode blob.
pub fn entry_to_stat(ino: u64, entry: &crate::tree::DirEntry) -> libc::stat64 {
    let nlink: u64 = if mode_is_dir(entry.mode) { 2 } else { 1 };
    let mtime = ns_to_timespec(entry.mtime_ns);

    let mut st: libc::stat64 = unsafe { std::mem::zeroed() };
    st.st_ino = ino;
    st.st_mode = entry.mode;
    st.st_nlink = nlink;
    st.st_uid = entry.uid;
    st.st_gid = entry.gid;
    st.st_size = entry.size as i64;
    st.st_blocks = ((entry.size + 511) / 512) as i64;
    st.st_blksize = BLOCK_SIZE as i64;
    st.st_atime = mtime.tv_sec;
    st.st_atime_nsec = mtime.tv_nsec;
    st.st_mtime = mtime.tv_sec;
    st.st_mtime_nsec = mtime.tv_nsec;
    st.st_ctime = mtime.tv_sec;
    st.st_ctime_nsec = mtime.tv_nsec;
    st
}

/// Build a minimal stat64 for a read-only virtual directory (root, .snapshots, snapshot roots).
pub fn dir_stat(ino: u64, perm: u32) -> libc::stat64 {
    let now = now_ns();
    let ts = ns_to_timespec(now);
    let mut st: libc::stat64 = unsafe { std::mem::zeroed() };
    st.st_ino = ino;
    st.st_mode = libc::S_IFDIR | perm;
    st.st_nlink = 2;
    st.st_uid = unsafe { libc::getuid() };
    st.st_gid = unsafe { libc::getgid() };
    st.st_blksize = BLOCK_SIZE as i64;
    st.st_atime = ts.tv_sec;
    st.st_atime_nsec = ts.tv_nsec;
    st.st_mtime = ts.tv_sec;
    st.st_mtime_nsec = ts.tv_nsec;
    st.st_ctime = ts.tv_sec;
    st.st_ctime_nsec = ts.tv_nsec;
    st
}

pub fn mode_is_dir(mode: u32) -> bool {
    (mode & libc::S_IFMT) == libc::S_IFDIR
}

pub fn mode_is_symlink(mode: u32) -> bool {
    (mode & libc::S_IFMT) == libc::S_IFLNK
}

/// Convert a schema FileType to a `libc::DT_*` constant for readdir.
pub fn schema_to_dtype(ft: schema::FileType) -> u32 {
    match ft {
        schema::FileType::Directory => libc::DT_DIR as u32,
        schema::FileType::Symlink => libc::DT_LNK as u32,
        _ => libc::DT_REG as u32,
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

fn ns_to_timespec(ns: u64) -> libc::timespec {
    libc::timespec {
        tv_sec: (ns / 1_000_000_000) as i64,
        tv_nsec: (ns % 1_000_000_000) as i64,
    }
}

pub fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or(Duration::ZERO)
        .as_nanos() as u64
}
