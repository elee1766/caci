//! Pre-allocated buffer pool to avoid per-block memory allocation.
//!
//! Each buffer is a fixed-size `Vec<u8>` that gets reused instead of
//! allocating and freeing 128KB on every block write. This eliminates
//! page faults, page zeroing, and malloc/free overhead.

use caci_store::Mutex;

/// A pool of pre-allocated byte buffers.
pub struct BufPool {
    bufs: Mutex<Vec<Vec<u8>>>,
    buf_size: usize,
}

impl BufPool {
    /// Create a new pool with `count` pre-allocated buffers of `buf_size` bytes.
    pub fn new(buf_size: usize, count: usize) -> Self {
        let mut bufs = Vec::with_capacity(count);
        for _ in 0..count {
            let mut buf = Vec::with_capacity(buf_size);
            buf.resize(buf_size, 0);
            // Touch every page to fault them in now, not during I/O
            for page in buf.chunks_mut(4096) {
                page[0] = 0;
            }
            bufs.push(buf);
        }
        Self {
            bufs: Mutex::new(bufs),
            buf_size,
        }
    }

    /// Get a buffer from the pool. Allocates a new one if the pool is empty.
    pub fn get(&self) -> Vec<u8> {
        let mut pool = self.bufs.lock();
        if let Some(mut buf) = pool.pop() {
            buf.resize(self.buf_size, 0);
            buf
        } else {
            vec![0u8; self.buf_size]
        }
    }

    /// Return a buffer to the pool for reuse.
    pub fn put(&self, buf: Vec<u8>) {
        let mut pool = self.bufs.lock();
        // Only keep buffers of the right capacity to avoid fragmentation
        if buf.capacity() >= self.buf_size {
            pool.push(buf);
        }
    }
}
