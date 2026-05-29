//! Test binary for the CAS-backed block device.

use caci_block::target::{CasBlockConfig, run};
use caci_store_file::FileStore;
use caci_store_mem::{MemStore, MemStoreConfig};
use caci_store_slab::{SlabStore, SlabStoreConfig};
use caci_store_tiered::{TieredStore, WritePolicy};

fn main() {
    env_logger::init();

    let store_dir = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "/dev/shm/caci-block-test".to_string());
    let blobs_dir = format!("{store_dir}/blobs");

    std::fs::create_dir_all(&blobs_dir).expect("create store dir");

    let block_size = 128 * 1024;

    // L1: in-memory LRU (256MB, unlimited blob size)
    let mem = MemStore::new(MemStoreConfig {
        max_blob_size: 0,
        max_capacity: 256 * 1024 * 1024,
    });

    // L2: file store on tmpfs for durability
    let file = FileStore::new(std::path::Path::new(&blobs_dir)).expect("create file store");

    // Tiered: writes go to memory, flush to file async
    let store = TieredStore::two_tier(mem, file, WritePolicy::WriteBack);

    // Slab store for pinned zero-copy reads
    let slab = SlabStore::new(SlabStoreConfig {
        slot_size: block_size,
        slot_count: 32768, // 4GB / 128KB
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
    println!("Store: memory L1 (256MB) + file L2 ({blobs_dir})");
    println!("Slab:  {} slots x {}KB = {}MB pinned arena",
        32768, block_size / 1024, 32768 * block_size / 1024 / 1024);
    println!("Press Ctrl+C to stop");

    if let Err(e) = run(Box::new(store), Some(Box::new(slab)), config) {
        eprintln!("Error: {e}");
        std::process::exit(1);
    }
}
