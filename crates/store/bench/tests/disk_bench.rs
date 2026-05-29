//! Benchmark pack vs file store on real disk (SATA).
//! Run: cargo test -p caci-store-bench --release -- disk_ --nocapture

use caci_store_bench::*;
use caci_store_file::FileStore;
use caci_store_mem::{MemStore, MemStoreConfig};
use caci_store_pack::PackStore;
use caci_store_tiered::{TieredStore, WritePolicy};

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

const SATA_BASE: &str = "/mnt/sata/tmp/caci-bench";
const NVME_BASE: &str = "/mnt/ext4/tmp/caci-bench";

fn disk_dir(base: &str, name: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = PathBuf::from(base)
        .join(format!("{}_{}_{}", std::process::id(), name, id));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn cleanup() {
    let _ = std::fs::remove_dir_all(SATA_BASE);
    let _ = std::fs::remove_dir_all(NVME_BASE);
}

fn run_comparison(label: &str, base: &str) {
    let file_dir = disk_dir(base, "file");
    let pack_dir = disk_dir(base, "pack");

    let file_store = FileStore::new(&file_dir).unwrap();
    let pack_store = PackStore::new(&pack_dir, 512 * 1024 * 1024).unwrap();

    let config = BenchConfig {
        num_blobs: 5000,
        blob_sizes: vec![64, 1024, 4096, 131072],
        test_random_read: true,
    };

    println!("\n=== {label}: FileStore ===");
    let file_results = store_benchmark(&file_store, &config);
    print_results(&format!("FileStore ({label})"), &file_results);

    println!("=== {label}: PackStore ===");
    let pack_results = store_benchmark(&pack_store, &config);
    print_results(&format!("PackStore ({label}, 512MB)"), &pack_results);

    println!("=== {label}: Pack vs File ===");
    println!("{:<30} {:>12} {:>12} {:>8}", "operation", "file ops/s", "pack ops/s", "ratio");
    for fr in &file_results {
        if let Some(pr) = pack_results.iter().find(|r| r.name == fr.name) {
            let ratio = pr.ops_per_sec() / fr.ops_per_sec();
            println!("{:<30} {:>12.0} {:>12.0} {:>7.1}x",
                fr.name, fr.ops_per_sec(), pr.ops_per_sec(), ratio);
        }
    }
}

#[test]
fn disk_sata_file_vs_pack() {
    run_comparison("SATA ext4", SATA_BASE);
    cleanup();
}

#[test]
fn disk_nvme_file_vs_pack() {
    run_comparison("NVMe ext4", NVME_BASE);
    cleanup();
}

fn unlimited_mem() -> MemStore {
    MemStore::new(MemStoreConfig { max_blob_size: 0, max_capacity: 0 })
}

#[test]
fn disk_nvme_tiered() {
    let config = BenchConfig {
        num_blobs: 5000,
        blob_sizes: vec![64, 1024, 4096, 131072],
        test_random_read: true,
    };

    // Mem + FileStore (write-through)
    let mem_file = TieredStore::two_tier(
        unlimited_mem(),
        FileStore::new(&disk_dir(NVME_BASE, "mem-file")).unwrap(),
        WritePolicy::WriteThrough,
    );
    println!("\n=== NVMe: Mem + FileStore (write-through) ===");
    let mf_results = store_benchmark(&mem_file, &config);
    print_results("Mem+File (NVMe)", &mf_results);

    // Mem + PackStore (write-through)
    let mem_pack = TieredStore::two_tier(
        unlimited_mem(),
        PackStore::new(&disk_dir(NVME_BASE, "mem-pack"), 512 * 1024 * 1024).unwrap(),
        WritePolicy::WriteThrough,
    );
    println!("=== NVMe: Mem + PackStore (write-through) ===");
    let mp_results = store_benchmark(&mem_pack, &config);
    print_results("Mem+Pack (NVMe)", &mp_results);

    // Comparison
    println!("=== NVMe Tiered: Mem+Pack vs Mem+File ===");
    println!("{:<30} {:>12} {:>12} {:>8}", "operation", "mem+file", "mem+pack", "ratio");
    for mf in &mf_results {
        if let Some(mp) = mp_results.iter().find(|r| r.name == mf.name) {
            let ratio = mp.ops_per_sec() / mf.ops_per_sec().max(1.0);
            println!("{:<30} {:>12.0} {:>12.0} {:>7.1}x",
                mf.name, mf.ops_per_sec(), mp.ops_per_sec(), ratio);
        }
    }

    cleanup();
}

#[test]
fn disk_sata_tiered() {
    let config = BenchConfig {
        num_blobs: 5000,
        blob_sizes: vec![64, 1024, 4096, 131072],
        test_random_read: true,
    };

    let mem_file = TieredStore::two_tier(
        unlimited_mem(),
        FileStore::new(&disk_dir(SATA_BASE, "mem-file")).unwrap(),
        WritePolicy::WriteThrough,
    );
    println!("\n=== SATA: Mem + FileStore (write-through) ===");
    let mf_results = store_benchmark(&mem_file, &config);
    print_results("Mem+File (SATA)", &mf_results);

    let mem_pack = TieredStore::two_tier(
        unlimited_mem(),
        PackStore::new(&disk_dir(SATA_BASE, "mem-pack"), 512 * 1024 * 1024).unwrap(),
        WritePolicy::WriteThrough,
    );
    println!("=== SATA: Mem + PackStore (write-through) ===");
    let mp_results = store_benchmark(&mem_pack, &config);
    print_results("Mem+Pack (SATA)", &mp_results);

    println!("=== SATA Tiered: Mem+Pack vs Mem+File ===");
    println!("{:<30} {:>12} {:>12} {:>8}", "operation", "mem+file", "mem+pack", "ratio");
    for mf in &mf_results {
        if let Some(mp) = mp_results.iter().find(|r| r.name == mf.name) {
            let ratio = mp.ops_per_sec() / mf.ops_per_sec().max(1.0);
            println!("{:<30} {:>12.0} {:>12.0} {:>7.1}x",
                mf.name, mf.ops_per_sec(), mp.ops_per_sec(), ratio);
        }
    }

    cleanup();
}
