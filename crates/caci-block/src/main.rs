//! Test binary for the CAS-backed block device.

use caci_block::target::{CasBlockConfig, run};
use caci_store_slab::{SlabStore, SlabStoreConfig};

fn main() {
    env_logger::init();

    let block_size = 128 * 1024;
    let slot_count = 32768_u32; // 4GB / 128KB

    // Single slab store: mmap'd arena with pre-faulted pages.
    // No heap allocation per block, no page faults on the hot path.
    let slab = SlabStore::new(SlabStoreConfig {
        slot_size: block_size,
        slot_count,
    }).expect("create slab store");

    let nr_cpus = std::thread::available_parallelism()
        .map(|n| n.get() as u16)
        .unwrap_or(4)
        .min(8);
    let config = CasBlockConfig {
        block_size: block_size as u32,
        dev_size: 4_u64 * 1024 * 1024 * 1024,
        nr_queues: nr_cpus,
        queue_depth: 128,
    };

    println!("Starting CAS block device: 4GB, 128KB blocks");
    println!("Slab: {} slots x {}KB = {}MB pinned arena",
        slot_count, block_size / 1024, slot_count as usize * block_size / 1024 / 1024);
    println!("Press Ctrl+C to stop");

    if let Err(e) = run(Box::new(slab), None, config) {
        eprintln!("Error: {e}");
        std::process::exit(1);
    }
}
