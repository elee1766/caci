//! CACI Filesystem — a content-addressed, copy-on-write filesystem.

#[allow(unused_imports, dead_code, clippy::all)]
#[path = "caci_fs_generated.rs"]
#[allow(unused_imports, dead_code, clippy::all)]
pub mod generated;

pub mod filesystem;
pub mod fuse;
pub mod metadata;
pub mod snapshot;
pub mod tree;

// Re-exports
pub use filesystem::CaciFilesystem;
pub use metadata::MetadataStore;
pub use fuse::mount;
