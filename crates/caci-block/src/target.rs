//! ublk target implementation — wires the block device to the CAS store.

use std::rc::Rc;
use std::sync::Arc;

use caci_store::Mutex;
use libublk::ctrl::{UblkCtrl, UblkCtrlBuilder};
use libublk::io::{UblkDev, UblkQueue};
use libublk::{BufDesc, UblkError, UblkFlags};

use caci_store::{BlobStore, BlobStorePinned};
use caci_store::GetRequest;

use crate::blockptr::BlockPtr;
use crate::patricia::PatriciaTree;

/// Configuration for the CAS block device.
pub struct CasBlockConfig {
    /// Block size in bytes (e.g., 128KB = 131072).
    pub block_size: u32,
    /// Device size in bytes.
    pub dev_size: u64,
    /// Number of I/O queues.
    pub nr_queues: u16,
    /// Queue depth (concurrent I/Os per queue).
    pub queue_depth: u16,
}

impl Default for CasBlockConfig {
    fn default() -> Self {
        Self {
            block_size: 128 * 1024,
            dev_size: 1_u64 << 30, // 1 GB default
            nr_queues: 1,
            queue_depth: 64,
        }
    }
}

use caci_store::{Bytes, HasRequest, PutRequest, StoreRequest, hash};

/// Shared state between all queue threads.
struct SharedState {
    store: Box<dyn BlobStore + Send + Sync>,
    /// Optional pinned store for zero-copy reads. If available, reads
    /// go directly from the arena to the ublk buffer (one copy).
    /// If not, reads go through `store.get()` (Bytes alloc + two copies).
    pinned: Option<Box<dyn BlobStorePinned + Send + Sync>>,
    tree: Mutex<PatriciaTree>,
    block_size: u32,
}

/// Pre-computed zero block for reads of unallocated regions.
fn zero_block(size: usize) -> Vec<u8> {
    vec![0u8; size]
}

/// Run the CAS block device target.
///
/// This blocks until the device is stopped (e.g., via Ctrl+C or `kill_dev`).
pub fn run(
    store: Box<dyn BlobStore + Send + Sync>,
    pinned: Option<Box<dyn BlobStorePinned + Send + Sync>>,
    config: CasBlockConfig,
) -> Result<(), UblkError> {
    let state = Arc::new(SharedState {
        store,
        pinned,
        tree: Mutex::new(PatriciaTree::new()),
        block_size: config.block_size,
    });

    let ctrl = Arc::new(
        UblkCtrlBuilder::default()
            .name("caci-cas")
            .nr_queues(config.nr_queues)
            .depth(config.queue_depth)
            .io_buf_bytes(1024 * 1024)
            .dev_flags(UblkFlags::UBLK_DEV_F_ADD_DEV)
            .build()?,
    );

    // Kill device on Ctrl+C — create a fresh control handle on the signal
    // thread since the io_uring control ring is thread-local.
    let dev_id = ctrl.dev_info().dev_id as i32;
    let _ = ctrlc::set_handler(move || {
        match UblkCtrl::new_simple(dev_id) {
            Ok(ctrl) => {
                if let Err(e) = ctrl.kill_dev() {
                    log::error!("failed to kill device on signal: {e}");
                }
            }
            Err(e) => log::error!("failed to create control handle for shutdown: {e}"),
        }
    });

    let dev_size = config.dev_size;

    ctrl.run_target(
        // Target init
        move |dev: &mut UblkDev| {
            dev.set_default_params(dev_size);
            Ok(())
        },
        // Queue handler — runs in a thread per queue
        move |qid: u16, dev: &UblkDev| {
            queue_handler(qid, dev, &state);
        },
        // Post-start
        |ctrl| {
            ctrl.dump();
        },
    )?;

    ctrl.del_dev()?;
    Ok(())
}

/// Per-queue I/O handler — sync buffered path.
fn queue_handler(qid: u16, dev: &UblkDev, state: &Arc<SharedState>) {
    use libublk::io::{UblkIOCtx, BufDescList};

    let state: &'static SharedState = unsafe {
        &*(Arc::as_ptr(&state.clone()))
    };
    let zero: &'static [u8] = {
        let v = zero_block(state.block_size as usize);
        Box::leak(v.into_boxed_slice())
    };

    let bufs_rc = Rc::new(dev.alloc_queue_io_bufs());
    let bufs = bufs_rc.clone();

    let io_handler = move |q: &UblkQueue, tag: u16, _io: &UblkIOCtx| {
        let iod = q.get_iod(tag);
        let op = iod.op_flags & 0xff;
        let offset = (iod.start_sector << 9) as u64;
        let bytes = (iod.nr_sectors << 9) as u32;

        let result = match op {
            libublk::sys::UBLK_IO_OP_READ => handle_read(state, &bufs[tag as usize], offset, bytes, zero),
            libublk::sys::UBLK_IO_OP_WRITE => handle_write(state, &bufs[tag as usize], offset, bytes),
            libublk::sys::UBLK_IO_OP_FLUSH => {
                    match state.store.flush() {
                        Ok(()) => 0,
                        Err(e) => { log::error!("flush: {e}"); -libc::EIO }
                    }
                }
            libublk::sys::UBLK_IO_OP_DISCARD => handle_discard(state, offset, bytes),
            _ => -libc::EINVAL,
        };

        if let Err(e) = q.complete_io_cmd_unified(
            tag, BufDesc::Slice(bufs[tag as usize].as_slice()),
            Ok(libublk::UblkIORes::Result(result)),
        ) {
            log::error!("queue {qid} tag {tag}: complete error: {e}");
        }
    };

    let queue = UblkQueue::new(qid, dev)
        .unwrap()
        .submit_fetch_commands_unified(BufDescList::Slices(Some(&bufs_rc)))
        .unwrap();
    queue.wait_and_handle_io(io_handler);
}

/// Handle a read request.
///
/// Looks up each block in the patricia tree, fetches from CAS, copies into buffer.
fn handle_read(
    state: &SharedState,
    buf: &libublk::helpers::IoBuf<u8>,
    offset: u64,
    bytes: u32,
    zero: &[u8],
) -> i32 {
    let bs = state.block_size as u64;
    let start_block = offset / bs;
    let end_block = (offset + bytes as u64 + bs - 1) / bs;
    let buf_slice = unsafe {
        std::slice::from_raw_parts_mut(buf.as_slice().as_ptr() as *mut u8, buf.as_slice().len())
    };

    let tree = state.tree.lock();
    let mut buf_offset = 0usize;

    for block_num in start_block..end_block {
        let block_start = block_num * bs;
        let inner_off = if block_start < offset {
            (offset - block_start) as usize
        } else {
            0
        };
        let inner_end = std::cmp::min(bs as usize, (offset + bytes as u64 - block_start) as usize);
        let copy_len = inner_end - inner_off;

        match tree.get(block_num) {
            None | Some(BlockPtr { key: caci_store::ZERO_KEY, .. }) => {
                buf_slice[buf_offset..buf_offset + copy_len]
                    .copy_from_slice(&zero[inner_off..inner_off + copy_len]);
            }
            Some(bp) => {
                // Try pinned path first (zero-alloc, single memcpy)
                let req = GetRequest::new(&bp.key);
                if let Some(pinned) = &state.pinned {
                    match pinned.get_pinned(&req) {
                        Ok(Some(lease)) => {
                            buf_slice[buf_offset..buf_offset + copy_len]
                                .copy_from_slice(&lease[inner_off..inner_off + copy_len]);
                            buf_offset += copy_len;
                            continue;
                        }
                        _ => {} // fall through to regular get
                    }
                }
                // Regular path (Bytes alloc + copy)
                match state.store.get(&req) {
                    Ok(Some(data)) => {
                        buf_slice[buf_offset..buf_offset + copy_len]
                            .copy_from_slice(&data[inner_off..inner_off + copy_len]);
                    }
                    Ok(None) => {
                        log::error!("block {block_num}: CAS key not found");
                        return -libc::EIO;
                    }
                    Err(e) => {
                        log::error!("block {block_num}: CAS error: {e}");
                        return -libc::EIO;
                    }
                }
            }
        }
        buf_offset += copy_len;
    }

    bytes as i32
}

/// Handle a write request.
///
/// Hashes blocks in parallel (rayon), then stores and updates tree sequentially.
fn handle_write(
    state: &SharedState,
    buf: &libublk::helpers::IoBuf<u8>,
    offset: u64,
    bytes: u32,
) -> i32 {
    use rayon::prelude::*;
    use caci_store::Key;

    let bs = state.block_size as u64;
    let start_block = offset / bs;
    let end_block = (offset + bytes as u64 + bs - 1) / bs;
    let num_blocks = (end_block - start_block) as usize;
    let buf_slice = buf.as_slice();

    if num_blocks == 0 {
        return bytes as i32;
    }

    use smallvec::SmallVec;

    // Build a list of (block_num, buf_start, buf_len, is_full_block) descriptors
    struct BlockDesc {
        block_num: u64,
        buf_start: usize,
        copy_len: usize,
        inner_off: usize,
        inner_end: usize,
        is_full: bool,
    }

    // Stack-allocate for up to 8 blocks (1MB / 128KB). Spills to heap for larger requests.
    let mut descs: SmallVec<[BlockDesc; 8]> = SmallVec::new();
    let mut buf_offset = 0usize;
    for block_num in start_block..end_block {
        let block_start = block_num * bs;
        let inner_off = if block_start < offset { (offset - block_start) as usize } else { 0 };
        let inner_end = std::cmp::min(bs as usize, (offset + bytes as u64 - block_start) as usize);
        let copy_len = inner_end - inner_off;
        let is_full = inner_off == 0 && inner_end == bs as usize;
        descs.push(BlockDesc { block_num, buf_start: buf_offset, copy_len, inner_off, inner_end, is_full });
        buf_offset += copy_len;
    }

    // Phase 1: hash blocks. Use rayon for multi-block requests, sequential for single.
    let mut hashes: SmallVec<[Option<Key>; 8]> = SmallVec::new();
    if num_blocks > 1 {
        // Multi-block: hash in parallel
        let par_hashes: Vec<Option<Key>> = descs.par_iter()
            .map(|d| {
                if d.is_full {
                    Some(hash(&buf_slice[d.buf_start..d.buf_start + d.copy_len]))
                } else {
                    None
                }
            })
            .collect();
        hashes.extend(par_hashes);
    } else {
        // Single block: hash inline, no rayon overhead
        for d in descs.iter() {
            if d.is_full {
                hashes.push(Some(hash(&buf_slice[d.buf_start..d.buf_start + d.copy_len])));
            } else {
                hashes.push(None);
            }
        }
    }

    // Phase 2: store and build tree entries
    let generation = state.tree.lock().generation();
    let mut new_entries: SmallVec<[(u64, BlockPtr); 8]> = SmallVec::new();

    for (i, desc) in descs.iter().enumerate() {
        let (key, size) = if let Some(key) = hashes[i] {
            // Full block — hash already computed. put() handles dedup internally.
            let slice = &buf_slice[desc.buf_start..desc.buf_start + desc.copy_len];
            let put_req = PutRequest { key: &key, data: slice, hints: &[], verified: true, ctx: caci_store::Ctx::shared() };
            if let Err(e) = state.store.put(&put_req) {
                log::error!("block {}: CAS store error: {e}", desc.block_num);
                return -libc::EIO;
            }
            if let Some(pinned) = &state.pinned {
                let _ = pinned.put(&put_req);
            }
            (key, desc.copy_len as u32)
        } else {
            // Partial write — read-modify-write
            let mut full_block = match state.tree.lock().get(desc.block_num) {
                Some(bp) if !bp.is_zero() => {
                    match state.store.get(&GetRequest::new(&bp.key)) {
                        Ok(Some(data)) => data.to_vec(),
                        _ => vec![0u8; bs as usize],
                    }
                }
                _ => vec![0u8; bs as usize],
            };
            full_block[desc.inner_off..desc.inner_end]
                .copy_from_slice(&buf_slice[desc.buf_start..desc.buf_start + desc.copy_len]);
            let req = StoreRequest::new(&full_block);
            let key = match state.store.store(&req) {
                Ok(k) => k,
                Err(e) => {
                    log::error!("block {}: CAS store error: {e}", desc.block_num);
                    return -libc::EIO;
                }
            };
            if let Some(pinned) = &state.pinned {
                let _ = pinned.put(&PutRequest { key: &key, data: &full_block, hints: &[], verified: true, ctx: caci_store::Ctx::shared() });
            }
            (key, full_block.len() as u32)
        };

        new_entries.push((desc.block_num, BlockPtr::new(key, generation, size)));
    }

    let mut tree = state.tree.lock();
    for (block_num, bp) in new_entries {
        tree.insert(block_num, bp);
    }

    bytes as i32
}

/// Handle a discard/trim request.
fn handle_discard(state: &SharedState, offset: u64, bytes: u32) -> i32 {
    let bs = state.block_size as u64;
    let start_block = offset / bs;
    let end_block = (offset + bytes as u64) / bs;

    let mut tree = state.tree.lock();
    for block_num in start_block..end_block {
        tree.remove(block_num);
    }

    0
}
