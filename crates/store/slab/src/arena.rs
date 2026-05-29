//! mmap'd arena for fixed-size slot allocation.
//!
//! Allocates a contiguous region of virtual memory using `mmap`. Each slot
//! has a fixed size and a stable virtual address for the lifetime of the arena.

use std::io;
use std::ptr;

/// A contiguous mmap'd region divided into fixed-size slots.
pub struct Arena {
    base: *mut u8,
    slot_size: usize,
    slot_count: u32,
    total_size: usize,
}

// Safety: the mmap'd region is a raw memory buffer — no aliasing concerns
// as long as callers respect slot boundaries and the Mutex in SlabStore.
unsafe impl Send for Arena {}
unsafe impl Sync for Arena {}

impl Arena {
    /// Create a new arena with `slot_count` slots of `slot_size` bytes each.
    pub fn new(slot_size: usize, slot_count: u32) -> io::Result<Self> {
        let total_size = slot_size * slot_count as usize;
        if total_size == 0 {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "zero-size arena"));
        }

        let base = unsafe {
            libc::mmap(
                ptr::null_mut(),
                total_size,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | libc::MAP_POPULATE,
                -1,
                0,
            )
        };

        if base == libc::MAP_FAILED {
            return Err(io::Error::last_os_error());
        }

        Ok(Self {
            base: base as *mut u8,
            slot_size,
            slot_count,
            total_size,
        })
    }

    /// Raw pointer to the start of a slot.
    #[inline]
    pub fn slot_ptr(&self, slot_idx: u32) -> *const u8 {
        debug_assert!((slot_idx as usize) < self.slot_count as usize);
        unsafe { self.base.add(slot_idx as usize * self.slot_size) }
    }

    /// Mutable pointer to the start of a slot.
    #[inline]
    pub fn slot_ptr_mut(&self, slot_idx: u32) -> *mut u8 {
        debug_assert!((slot_idx as usize) < self.slot_count as usize);
        unsafe { self.base.add(slot_idx as usize * self.slot_size) }
    }

    /// Immutable slice of `len` bytes from a slot.
    #[inline]
    pub fn slot_slice(&self, slot_idx: u32, len: usize) -> &[u8] {
        debug_assert!(len <= self.slot_size);
        unsafe { std::slice::from_raw_parts(self.slot_ptr(slot_idx), len) }
    }

    /// Mutable slice of `len` bytes from a slot.
    #[inline]
    pub fn slot_mut(&self, slot_idx: u32, len: usize) -> &mut [u8] {
        debug_assert!(len <= self.slot_size);
        unsafe { std::slice::from_raw_parts_mut(self.slot_ptr_mut(slot_idx), len) }
    }

    /// The base pointer of the entire arena. Useful for io_uring buffer
    /// registration which needs a contiguous region.
    pub fn base_ptr(&self) -> *const u8 {
        self.base
    }

    /// Total size of the arena in bytes.
    pub fn total_size(&self) -> usize {
        self.total_size
    }

    /// Slot size in bytes.
    pub fn slot_size(&self) -> usize {
        self.slot_size
    }
}

impl Drop for Arena {
    fn drop(&mut self) {
        unsafe {
            libc::munmap(self.base as *mut libc::c_void, self.total_size);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_and_write() {
        let arena = Arena::new(4096, 4).unwrap();
        let slot = arena.slot_mut(0, 4096);
        slot[0] = 42;
        assert_eq!(arena.slot_slice(0, 1)[0], 42);
    }

    #[test]
    fn slots_are_independent() {
        let arena = Arena::new(4096, 4).unwrap();
        arena.slot_mut(0, 4096)[0] = 1;
        arena.slot_mut(1, 4096)[0] = 2;
        arena.slot_mut(2, 4096)[0] = 3;
        assert_eq!(arena.slot_slice(0, 1)[0], 1);
        assert_eq!(arena.slot_slice(1, 1)[0], 2);
        assert_eq!(arena.slot_slice(2, 1)[0], 3);
    }

    #[test]
    fn stable_pointers() {
        let arena = Arena::new(4096, 4).unwrap();
        let ptr1 = arena.slot_ptr(2);
        let ptr2 = arena.slot_ptr(2);
        assert_eq!(ptr1, ptr2);
    }
}
