//! CAS-backed block device using ublk.
//!
//! Exposes a standard Linux block device (`/dev/ublkbN`) where every block
//! is content-addressed in a CACI `BlobStore`. Block numbers are mapped to
//! CAS keys via a patricia tree with generation tracking for instant snapshots.

pub mod blockptr;
pub mod bufpool;
pub mod patricia;
pub mod target;
