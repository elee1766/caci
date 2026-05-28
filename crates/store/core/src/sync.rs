//! Re-export `parking_lot` synchronization primitives.
//!
//! `parking_lot::Mutex` has no poisoning — `.lock()` always returns the
//! guard directly. It's also faster than `std::sync::Mutex` due to
//! adaptive spinning before falling back to a syscall.

pub use parking_lot::Mutex;
