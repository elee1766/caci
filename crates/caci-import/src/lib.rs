//! Import data sources into a CACI filesystem.
//!
//! Supports tarballs (.tar, .tar.gz, .tar.xz, .tar.zst) and OCI container
//! images. Uses the `CaciFilesystem` userspace API for zero-FUSE-overhead
//! ingestion.

pub mod archive;
pub mod oci;

#[derive(Debug, thiserror::Error)]
pub enum ImportError {
    #[error("filesystem error: {0}")]
    Fs(#[from] caci_fs::filesystem::FsError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("archive error: {0}")]
    Archive(String),
    #[error("OCI error: {0}")]
    Oci(String),
}

pub type Result<T> = std::result::Result<T, ImportError>;

/// Import statistics.
#[derive(Debug, Default)]
pub struct ImportStats {
    pub files: usize,
    pub directories: usize,
    pub symlinks: usize,
    pub bytes: u64,
    pub skipped: usize,
}

impl std::fmt::Display for ImportStats {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} files, {} dirs, {} symlinks, {} bytes, {} skipped",
            self.files, self.directories, self.symlinks, self.bytes, self.skipped
        )
    }
}
