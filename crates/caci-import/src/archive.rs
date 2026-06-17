//! Import tarballs (.tar, .tar.gz, .tar.xz, .tar.zst) into a CACI filesystem.
//!
//! Reads each tar entry and maps it to the CaciFilesystem API:
//! - Regular files → `write_file(path, data, mode)`
//! - Directories → `mkdir_p(path)`
//! - Symlinks → `symlink(path, target)`
//! - Hard links → `write_file(path, <resolved data>, mode)`
//!
//! Decompression is detected from the file extension or can be specified.

use std::io::{BufReader, Read};
use std::path::Path;

use caci_fs::CaciFilesystem;
use tar::Archive;
use tracing::{debug, info, warn};

use crate::{ImportError, ImportStats, Result};

/// Compression format for the archive.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compression {
    None,
    Gzip,
    Xz,
    Zstd,
}

impl Compression {
    /// Detect compression from file extension.
    pub fn from_path(path: &Path) -> Self {
        let name = path.to_string_lossy();
        if name.ends_with(".tar.gz") || name.ends_with(".tgz") {
            Compression::Gzip
        } else if name.ends_with(".tar.xz") || name.ends_with(".txz") {
            Compression::Xz
        } else if name.ends_with(".tar.zst") || name.ends_with(".tar.zstd") {
            Compression::Zstd
        } else {
            Compression::None
        }
    }
}

/// Options for archive import.
#[derive(Debug, Clone)]
pub struct ArchiveImportOptions {
    /// Compression format (auto-detected from path if not set).
    pub compression: Option<Compression>,
    /// Strip leading path components (like `tar --strip-components`).
    pub strip_components: usize,
    /// Prefix to prepend to all paths in the filesystem.
    pub prefix: String,
}

impl Default for ArchiveImportOptions {
    fn default() -> Self {
        Self {
            compression: None,
            strip_components: 0,
            prefix: String::new(),
        }
    }
}

/// Import a tarball from a file path.
pub fn import_archive(
    fs: &CaciFilesystem,
    path: &Path,
    opts: &ArchiveImportOptions,
) -> Result<ImportStats> {
    let file = std::fs::File::open(path)
        .map_err(|e| ImportError::Io(e))?;
    let reader = BufReader::with_capacity(256 * 1024, file);
    let compression = opts.compression.unwrap_or_else(|| Compression::from_path(path));
    import_archive_reader(fs, reader, compression, opts)
}

/// Import a tarball from any reader.
pub fn import_archive_reader<R: Read>(
    fs: &CaciFilesystem,
    reader: R,
    compression: Compression,
    opts: &ArchiveImportOptions,
) -> Result<ImportStats> {
    match compression {
        Compression::None => import_tar(fs, reader, opts),
        Compression::Gzip => {
            let dec = flate2::read::GzDecoder::new(reader);
            import_tar(fs, dec, opts)
        }
        Compression::Xz => {
            let dec = xz2::read::XzDecoder::new(reader);
            import_tar(fs, dec, opts)
        }
        Compression::Zstd => {
            let dec = zstd::stream::read::Decoder::new(reader)
                .map_err(|e| ImportError::Io(e))?;
            import_tar(fs, dec, opts)
        }
    }
}

/// Process a tar archive with a pipelined architecture:
///
/// 1. Main thread reads tar entries (I/O bound: xz decompression)
/// 2. Store thread hashes + writes blobs to pack (CPU bound: BLAKE3)
/// 3. Main thread inserts metadata (cheap: HashMap ops)
///
/// The pipeline overlaps xz decompression of entry N+1 with BLAKE3
/// hashing of entry N.
fn import_tar<R: Read>(
    fs: &CaciFilesystem,
    reader: R,
    opts: &ArchiveImportOptions,
) -> Result<ImportStats> {
    use std::sync::mpsc;
    use caci_store::{hash, PutRequest, Key};

    let mut archive = Archive::new(reader);
    archive.set_unpack_xattrs(false);
    archive.set_preserve_permissions(false);
    archive.set_preserve_mtime(false);

    // Channel: reader -> store worker (bounded to limit memory)
    let (tx_store, rx_store) = mpsc::sync_channel::<(String, Vec<u8>, u32)>(64);
    // Channel: store worker -> main thread for metadata insertion
    let (tx_meta, rx_meta) = mpsc::sync_channel::<(String, Key, u64, u32)>(64);

    // SAFETY: fs (and its store) outlives the spawned thread because we
    // join the handle before returning from this function.
    let store_ref: &dyn caci_store::BlobStore = fs.store();
    // Erase the pointer type to avoid Send check on fat pointer — we
    // transmit two usizes (data ptr + vtable ptr) and reconstruct on the
    // other side.
    let (store_data, store_vtable) = {
        let ptr = store_ref as *const dyn caci_store::BlobStore;
        let raw: [usize; 2] = unsafe { std::mem::transmute(ptr) };
        (raw[0], raw[1])
    };

    // Store worker: hash + put, runs until channel closes
    let store_handle = std::thread::spawn(move || -> Result<()> {
        let store: &dyn caci_store::BlobStore = unsafe {
            let raw: [usize; 2] = [store_data, store_vtable];
            &*std::mem::transmute::<[usize; 2], *const dyn caci_store::BlobStore>(raw)
        };
        while let Ok((path, data, mode)) = rx_store.recv() {
            let size = data.len() as u64;
            if data.is_empty() {
                tx_meta.send((path, caci_store::ZERO_KEY, 0, mode))
                    .map_err(|_| ImportError::Archive("meta channel closed".into()))?;
                continue;
            }
            let key = hash(&data);
            store.put(&PutRequest { key: &key, data: &data, hints: &[], verified: true, ctx: caci_store::Ctx::shared() })
                .map_err(|e| ImportError::Archive(format!("store put: {e}")))?;
            tx_meta.send((path, key, size, mode))
                .map_err(|_| ImportError::Archive("meta channel closed".into()))?;
        }
        Ok(())
    });

    let mut stats = ImportStats::default();
    let mut pending_files: usize = 0;

    let entries = archive.entries()
        .map_err(|e| ImportError::Archive(format!("reading entries: {e}")))?;

    for entry_result in entries {
        // Drain completed store operations (non-blocking)
        while let Ok((path, key, size, mode)) = rx_meta.try_recv() {
            fs.insert_file(&path, key, size, mode)?;
            pending_files -= 1;
        }

        let mut entry = entry_result
            .map_err(|e| ImportError::Archive(format!("entry: {e}")))?;

        let raw_path = entry.path()
            .map_err(|e| ImportError::Archive(format!("entry path: {e}")))?
            .to_path_buf();

        // Strip components
        let components: Vec<_> = raw_path.components()
            .filter_map(|c| match c {
                std::path::Component::Normal(s) => Some(s.to_string_lossy().into_owned()),
                _ => None,
            })
            .collect();

        if components.len() <= opts.strip_components {
            stats.skipped += 1;
            continue;
        }
        let stripped: Vec<&str> = components[opts.strip_components..].iter().map(|s| s.as_str()).collect();
        let rel_path = stripped.join("/");

        // Build full path with prefix
        let full_path = if opts.prefix.is_empty() {
            format!("/{rel_path}")
        } else {
            let prefix = opts.prefix.trim_end_matches('/');
            format!("{prefix}/{rel_path}")
        };

        let header = entry.header();
        let entry_type = header.entry_type();
        let mode = header.mode().unwrap_or(0o644);

        match entry_type {
            tar::EntryType::Regular | tar::EntryType::Continuous => {
                let size = header.size().unwrap_or(0);
                let mut data = Vec::with_capacity(size as usize);
                entry.read_to_end(&mut data)
                    .map_err(|e| ImportError::Io(e))?;

                stats.files += 1;
                stats.bytes += data.len() as u64;

                // Send to store worker for async hash + put
                tx_store.send((full_path, data, mode))
                    .map_err(|_| ImportError::Archive("store channel closed".into()))?;
                pending_files += 1;
            }
            tar::EntryType::Directory => {
                fs.mkdir_p(&full_path).map_err(|e| {
                    ImportError::Archive(format!("mkdir_p {full_path}: {e}"))
                })?;
                stats.directories += 1;
            }
            tar::EntryType::Symlink => {
                let target = entry.link_name()
                    .map_err(|e| ImportError::Archive(format!("symlink target: {e}")))?
                    .ok_or_else(|| ImportError::Archive("symlink with no target".into()))?;
                let target_str = target.to_string_lossy();
                fs.symlink(&full_path, &target_str)?;
                stats.symlinks += 1;
            }
            tar::EntryType::Link => {
                // Hard link needs the target to be already inserted.
                // Drain all pending store ops first.
                while pending_files > 0 {
                    let (path, key, size, mode) = rx_meta.recv()
                        .map_err(|_| ImportError::Archive("meta channel closed during hardlink drain".into()))?;
                    fs.insert_file(&path, key, size, mode)?;
                    pending_files -= 1;
                }

                let target = entry.link_name()
                    .map_err(|e| ImportError::Archive(format!("hard link target: {e}")))?
                    .ok_or_else(|| ImportError::Archive("hard link with no target".into()))?;

                let target_components: Vec<_> = target.components()
                    .filter_map(|c| match c {
                        std::path::Component::Normal(s) => Some(s.to_string_lossy().into_owned()),
                        _ => None,
                    })
                    .collect();
                let target_stripped: Vec<&str> = if target_components.len() > opts.strip_components {
                    target_components[opts.strip_components..].iter().map(|s| s.as_str()).collect()
                } else {
                    target_components.iter().map(|s| s.as_str()).collect()
                };
                let target_rel = target_stripped.join("/");

                let target_path = if opts.prefix.is_empty() {
                    format!("/{target_rel}")
                } else {
                    let prefix = opts.prefix.trim_end_matches('/');
                    format!("{prefix}/{target_rel}")
                };
                match fs.read_file(&target_path) {
                    Ok(data) => {
                        // Send hard link data through the store pipeline too
                        tx_store.send((full_path, data.clone(), mode))
                            .map_err(|_| ImportError::Archive("store channel closed".into()))?;
                        pending_files += 1;
                        stats.files += 1;
                        stats.bytes += data.len() as u64;
                    }
                    Err(_) => {
                        warn!(path = %full_path, target = %target_rel, "hardlink target not found, skipping");
                        stats.skipped += 1;
                    }
                }
            }
            _ => {
                stats.skipped += 1;
            }
        }
    }

    // Close the store channel to signal the worker to finish
    drop(tx_store);

    // Drain remaining metadata insertions
    while pending_files > 0 {
        let (path, key, size, mode) = rx_meta.recv()
            .map_err(|_| ImportError::Archive("meta channel closed during final drain".into()))?;
        fs.insert_file(&path, key, size, mode)?;
        pending_files -= 1;
    }

    // Wait for store worker to finish
    store_handle.join()
        .map_err(|_| ImportError::Archive("store worker panicked".into()))??;

    info!(%stats, "archive import complete");
    Ok(stats)
}
