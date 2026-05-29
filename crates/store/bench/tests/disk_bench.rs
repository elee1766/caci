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

fn run_tiered_comparison(label: &str, base: &str) {
    let config = BenchConfig {
        num_blobs: 5000,
        blob_sizes: vec![64, 1024, 4096, 131072],
        test_random_read: false,
    };

    struct Variant {
        name: &'static str,
        policy: WritePolicy,
    }

    let variants = vec![
        Variant { name: "WriteThrough", policy: WritePolicy::WriteThrough },
        Variant { name: "WriteBack", policy: WritePolicy::WriteBack },
        Variant { name: "Custom(>4KB=WT)", policy: WritePolicy::Custom(Box::new(|len| len > 4096)) },
        Variant { name: "Custom(>64KB=WT)", policy: WritePolicy::Custom(Box::new(|len| len > 65536)) },
    ];

    // Baseline: Mem + FileStore (write-through)
    let mem_file = TieredStore::two_tier(
        unlimited_mem(),
        FileStore::new(&disk_dir(base, "baseline-file")).unwrap(),
        WritePolicy::WriteThrough,
    );
    println!("\n=== {label}: Baseline Mem+File (WT) ===");
    let baseline = store_benchmark(&mem_file, &config);
    print_results(&format!("Mem+File WT ({label})"), &baseline);

    let mut all_results: Vec<(&str, Vec<BenchResult>)> = vec![("Mem+File WT", baseline.clone())];

    for v in &variants {
        let store = TieredStore::two_tier(
            unlimited_mem(),
            PackStore::new(&disk_dir(base, &format!("pack-{}", v.name)), 512 * 1024 * 1024).unwrap(),
            match &v.policy {
                WritePolicy::WriteThrough => WritePolicy::WriteThrough,
                WritePolicy::WriteBack => WritePolicy::WriteBack,
                WritePolicy::WriteLocal => WritePolicy::WriteLocal,
                WritePolicy::Custom(f) => {
                    // Can't clone Box<dyn Fn>, recreate based on name
                    match v.name {
                        "Custom(>4KB=WT)" => WritePolicy::Custom(Box::new(|len| len > 4096)),
                        "Custom(>64KB=WT)" => WritePolicy::Custom(Box::new(|len| len > 65536)),
                        _ => WritePolicy::WriteThrough,
                    }
                }
            },
        );
        println!("\n=== {label}: Mem+Pack ({}) ===", v.name);
        let results = store_benchmark(&store, &config);
        print_results(&format!("Mem+Pack {} ({label})", v.name), &results);
        all_results.push((v.name, results));
    }

    // Summary table
    println!("\n=== {label}: All Variants — seq_write ops/s ===");
    println!("{:<25} {:>10} {:>10} {:>10} {:>10}", "variant", "64B", "1KB", "4KB", "128KB");
    for (name, results) in &all_results {
        let w64 = results.iter().find(|r| r.name == "seq_write_64B").map(|r| r.ops_per_sec()).unwrap_or(0.0);
        let w1k = results.iter().find(|r| r.name == "seq_write_1024B").map(|r| r.ops_per_sec()).unwrap_or(0.0);
        let w4k = results.iter().find(|r| r.name == "seq_write_4096B").map(|r| r.ops_per_sec()).unwrap_or(0.0);
        let w128k = results.iter().find(|r| r.name == "seq_write_131072B").map(|r| r.ops_per_sec()).unwrap_or(0.0);
        println!("{:<25} {:>10.0} {:>10.0} {:>10.0} {:>10.0}", name, w64, w1k, w4k, w128k);
    }
}

#[test]
fn disk_sata_tiered() {
    run_tiered_comparison("SATA ext4", SATA_BASE);
    cleanup();
}

#[test]
fn disk_nvme_tiered() {
    run_tiered_comparison("NVMe ext4", NVME_BASE);
    cleanup();
}
