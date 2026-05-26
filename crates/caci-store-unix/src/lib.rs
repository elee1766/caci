//! Unix socket BlobStore — zero-copy local transport with fd passing.
//!
//! Uses Unix domain sockets with SCM_RIGHTS to pass file descriptors
//! for blob data, enabling true zero-copy reads when combined with
//! FUSE passthrough.
//!
//! Two components:
//! - `UnixServer`: wraps any BlobStore + BlobStorePath backend, listens on a socket
//! - `UnixClient`: implements BlobStore, connects to a server

pub mod server;
pub mod client;

pub use server::UnixServer;
pub use client::UnixClient;
