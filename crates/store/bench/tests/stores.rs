//! Correctness and benchmark tests for all store configurations.

use caci_store_bench::*;

use caci_store_file::FileStore;
use caci_store_mem::{MemStore, MemStoreConfig};
use caci_store_pack::PackStore;
use caci_store_routed::RoutedStore;
use caci_store_slab::{SlabStore, SlabStoreConfig};
use caci_store_tiered::{TieredStore, WritePolicy};

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

fn temp_dir(name: &str) -> PathBuf {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let id = COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = PathBuf::from("/tmp/opencode/caci-store-bench")
        .join(format!("{}_{}_{}", std::process::id(), name, id));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

// ---------------------------------------------------------------------------
// Correctness tests
// ---------------------------------------------------------------------------

#[test]
fn correctness_mem() -> TestResult {
    let store = MemStore::with_defaults();
    store_correctness_suite(&store)
}

#[test]
fn correctness_file() -> TestResult {
    let store = FileStore::new(&temp_dir("file"))?;
    store_correctness_suite(&store)
}

#[test]
fn correctness_slab() -> TestResult {
    let store = SlabStore::new(SlabStoreConfig::single(131072, 1024))?;
    store_correctness_suite(&store)
}

#[test]
fn correctness_pack() -> TestResult {
    let store = PackStore::new(&temp_dir("pack"), 1024 * 1024)?;
    store_correctness_suite(&store)
}

#[test]
fn correctness_tiered_write_local() -> TestResult {
    let store = TieredStore::two_tier(
        MemStore::with_defaults(),
        FileStore::new(&temp_dir("tiered-l2"))?,
        WritePolicy::WriteLocal,
    );
    store_correctness_suite(&store)
}

#[test]
fn correctness_tiered_write_through() -> TestResult {
    let store = TieredStore::two_tier(
        MemStore::with_defaults(),
        FileStore::new(&temp_dir("tiered-wt-l2"))?,
        WritePolicy::WriteThrough,
    );
    store_correctness_suite(&store)
}

#[test]
fn correctness_tiered_write_back() -> TestResult {
    let store = TieredStore::two_tier(
        MemStore::with_defaults(),
        FileStore::new(&temp_dir("tiered-wb-l2"))?,
        WritePolicy::WriteBack,
    );
    store_correctness_suite(&store)
}

#[test]
fn correctness_routed() -> TestResult {
    let store = RoutedStore::builder()
        .route(4096, MemStore::with_defaults())
        .fallback(MemStore::with_defaults());
    store_correctness_suite(&store)
}

#[test]
fn correctness_routed_slab_mem() -> TestResult {
    let store = RoutedStore::builder()
        .route(4096, SlabStore::new(SlabStoreConfig::single(4096, 1024))?)
        .fallback(MemStore::with_defaults());
    store_correctness_suite(&store)
}

// ---------------------------------------------------------------------------
// Benchmarks (run with: cargo test -p caci-store-bench --release -- --nocapture bench_)
// ---------------------------------------------------------------------------

#[test]
fn bench_slab_vs_mem_crossover() {
    // Test various blob sizes to find where slab loses to mem
    let sizes = vec![16, 32, 64, 128, 256, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536, 131072];

    println!("\n=== Slab (4KB slot) vs MemStore: ops/s by blob size ===");
    println!("{:<10} {:>12} {:>12} {:>8}", "size", "slab_4k", "mem", "winner");

    for &size in &sizes {
        if size > 4096 { continue; } // skip sizes that don't fit in 4KB slab

        let slab = SlabStore::new(SlabStoreConfig::single(4096, 8192)).unwrap();
        let mem = MemStore::new(MemStoreConfig { max_blob_size: 0, max_capacity: 0 });

        let config = BenchConfig {
            num_blobs: 10_000,
            blob_sizes: vec![size],
            test_random_read: false,
        };

        let slab_results = store_benchmark(&slab, &config);
        let mem_results = store_benchmark(&mem, &config);

        let Some(slab_write) = slab_results.iter().find(|r| r.name.starts_with("seq_write")) else { continue };
        let Some(mem_write) = mem_results.iter().find(|r| r.name.starts_with("seq_write")) else { continue };

        let winner = if slab_write.ops_per_sec() > mem_write.ops_per_sec() { "slab" } else { "mem" };
        println!("{:<10} {:>12.0} {:>12.0} {:>8}",
            size, slab_write.ops_per_sec(), mem_write.ops_per_sec(), winner);
    }

    println!("\n=== Slab (128KB slot) vs MemStore: ops/s by blob size ===");
    println!("{:<10} {:>12} {:>12} {:>8}", "size", "slab_128k", "mem", "winner");

    for &size in &sizes {
        let slab = SlabStore::new(SlabStoreConfig::single(131072, 8192)).unwrap();
        let mem = MemStore::new(MemStoreConfig { max_blob_size: 0, max_capacity: 0 });

        let config = BenchConfig {
            num_blobs: 5_000,
            blob_sizes: vec![size],
            test_random_read: false,
        };

        let slab_results = store_benchmark(&slab, &config);
        let mem_results = store_benchmark(&mem, &config);

        let Some(slab_write) = slab_results.iter().find(|r| r.name.starts_with("seq_write")) else { continue };
        let Some(mem_write) = mem_results.iter().find(|r| r.name.starts_with("seq_write")) else { continue };

        let winner = if slab_write.ops_per_sec() > mem_write.ops_per_sec() { "slab" } else { "mem" };
        println!("{:<10} {:>12.0} {:>12.0} {:>8}",
            size, slab_write.ops_per_sec(), mem_write.ops_per_sec(), winner);
    }
}

#[test]
fn bench_mem() {
    // Needs enough capacity for 5000 x 131072 = 655MB of 128KB blobs
    // plus smaller sizes. Use 0 for unlimited.
    let store = MemStore::new(MemStoreConfig {
        max_blob_size: 0,
        max_capacity: 0, // unlimited
    });
    let config = BenchConfig { num_blobs: 5000, ..Default::default() };
    let results = store_benchmark(&store, &config);
    print_results("MemStore", &results);
}

#[test]
fn bench_file() {
    let store = FileStore::new(&temp_dir("bench-file")).unwrap();
    let config = BenchConfig { num_blobs: 5000, ..Default::default() };
    let results = store_benchmark(&store, &config);
    print_results("FileStore", &results);
}

#[test]
fn bench_slab_128k() {
    let store = SlabStore::new(SlabStoreConfig::single(131072, 8192)).unwrap();
    let config = BenchConfig { num_blobs: 5000, ..Default::default() };
    let results = store_benchmark(&store, &config);
    print_results("SlabStore (128KB slots)", &results);
}

#[test]
fn bench_slab_4k() {
    let store = SlabStore::new(SlabStoreConfig::single(4096, 16384)).unwrap();
    let config = BenchConfig {
        num_blobs: 5000,
        blob_sizes: vec![64, 1024, 4096],
        ..Default::default()
    };
    let results = store_benchmark(&store, &config);
    print_results("SlabStore (4KB slots)", &results);
}

#[test]
fn bench_tiered_mem_file() {
    let store = TieredStore::two_tier(
        MemStore::new(MemStoreConfig {
            max_blob_size: 0,
            max_capacity: 256 * 1024 * 1024,
        }),
        FileStore::new(&temp_dir("bench-tiered-l2")).unwrap(),
        WritePolicy::WriteBack,
    );
    let config = BenchConfig { num_blobs: 5000, ..Default::default() };
    let results = store_benchmark(&store, &config);
    print_results("TieredStore (Mem + File, WriteBack)", &results);
}

#[test]
#[test]
fn bench_pack() {
    let store = PackStore::new(&temp_dir("bench-pack"), 512 * 1024 * 1024).unwrap();
    let config = BenchConfig { num_blobs: 5000, ..Default::default() };
    let results = store_benchmark(&store, &config);
    print_results("PackStore (512MB target)", &results);
}

#[test]
fn bench_routed_slab_mem() {
    let store = RoutedStore::builder()
        .route(4096, SlabStore::new(SlabStoreConfig::single(4096, 16384)).unwrap())
        .route(131072, SlabStore::new(SlabStoreConfig::single(131072, 8192)).unwrap())
        .fallback(MemStore::new(MemStoreConfig {
            max_blob_size: 0,
            max_capacity: 256 * 1024 * 1024,
        }));
    let config = BenchConfig { num_blobs: 5000, ..Default::default() };
    let results = store_benchmark(&store, &config);
    print_results("RoutedStore (Slab 4KB + Slab 128KB + Mem)", &results);
}
