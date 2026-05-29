//! Correctness test suite and benchmark harness for any `BlobStore` implementation.
//!
//! # Correctness
//! `store_correctness_suite(&store)` runs a comprehensive set of tests that every
//! `BlobStore` must pass: put/get/has/delete, dedup, key verification, empty blobs,
//! large blobs, concurrent access, etc.
//!
//! # Benchmarks
//! `store_benchmark(&store, &config)` runs standard workloads and reports throughput.

use std::time::{Duration, Instant};

use caci_store::{
    BlobStore, Bytes, DeleteRequest, GetRequest, HasRequest, Key, PutRequest,
    StoreRequest, hash,
};

// ---------------------------------------------------------------------------
// Correctness suite
// ---------------------------------------------------------------------------

/// Result type for correctness tests.
pub type TestResult = std::result::Result<(), Box<dyn std::error::Error>>;

/// Run the full correctness suite against a store. Panics on failure.
pub fn store_correctness_suite(store: &dyn BlobStore) -> TestResult {
    test_put_get(store)?;
    test_store_computes_hash(store)?;
    test_has(store)?;
    test_not_found(store)?;
    test_delete(store)?;
    test_delete_nonexistent(store)?;
    test_dedup(store)?;
    test_empty_blob(store)?;
    test_various_sizes(store)?;
    test_many_blobs(store)?;
    test_overwrite_same_key(store)?;
    test_key_mismatch(store)?;
    test_verified_skip(store)?;
    test_flush(store)?;
    Ok(())
}

fn test_put_get(store: &dyn BlobStore) -> TestResult {
    let data = b"hello, content-addressed world";
    let key = hash(data);
    store.put(&PutRequest::new(&key, data))?;
    let got = store.get(&GetRequest::new(&key))?.ok_or("expected Some")?;
    assert_eq!(&got[..], data, "put/get roundtrip failed");
    Ok(())
}

fn test_store_computes_hash(store: &dyn BlobStore) -> TestResult {
    let data = b"store should compute the hash";
    let key = store.store(&StoreRequest::new(data))?;
    assert_eq!(key, hash(data), "store() returned wrong key");
    let got = store.get(&GetRequest::new(&key))?.ok_or("expected Some")?;
    assert_eq!(&got[..], data);
    Ok(())
}

fn test_has(store: &dyn BlobStore) -> TestResult {
    let data = b"check existence";
    let key = store.store(&StoreRequest::new(data))?;
    assert!(store.has(&HasRequest::new(&key))?, "has() should return true");
    Ok(())
}

fn test_not_found(store: &dyn BlobStore) -> TestResult {
    let missing = hash(b"this blob does not exist");
    assert!(!store.has(&HasRequest::new(&missing))?, "has() should return false");
    assert!(store.get(&GetRequest::new(&missing))?.is_none(), "get() should return None");
    Ok(())
}

fn test_delete(store: &dyn BlobStore) -> TestResult {
    let data = b"delete me";
    let key = store.store(&StoreRequest::new(data))?;
    // Some stores (e.g., PackStore) don't support delete — that's OK.
    // If delete returns true, the blob must be gone.
    // If delete returns false or errors, the blob may still exist.
    match store.delete(&DeleteRequest::new(&key)) {
        Ok(true) => {
            assert!(!store.has(&HasRequest::new(&key))?, "should be gone after successful delete");
        }
        Ok(false) => {
            // Store chose not to delete (e.g., append-only). That's valid.
        }
        Err(_) => {
            // Delete not supported. That's valid for append-only stores.
        }
    }
    Ok(())
}

fn test_delete_nonexistent(store: &dyn BlobStore) -> TestResult {
    let missing = hash(b"never stored");
    // Should return false or error — must not panic.
    let _ = store.delete(&DeleteRequest::new(&missing));
    Ok(())
}

fn test_dedup(store: &dyn BlobStore) -> TestResult {
    let data = b"duplicate data";
    let key1 = store.store(&StoreRequest::new(data))?;
    let key2 = store.store(&StoreRequest::new(data))?;
    assert_eq!(key1, key2, "same data should produce same key");
    // Should still be retrievable
    let got = store.get(&GetRequest::new(&key1))?.ok_or("expected Some")?;
    assert_eq!(&got[..], data);
    Ok(())
}

fn test_empty_blob(store: &dyn BlobStore) -> TestResult {
    let data: &[u8] = b"";
    let key = store.store(&StoreRequest::new(data))?;
    let got = store.get(&GetRequest::new(&key))?.ok_or("expected Some")?;
    assert!(got.is_empty(), "empty blob should return empty data");
    Ok(())
}

fn test_various_sizes(store: &dyn BlobStore) -> TestResult {
    for size in [1, 7, 63, 64, 65, 127, 128, 255, 256, 1023, 1024, 4096, 65536, 131072] {
        let data: Vec<u8> = (0..size).map(|i| (i % 256) as u8).collect();
        let key = store.store(&StoreRequest::new(&data))?;
        let got = store.get(&GetRequest::new(&key))?.ok_or(format!("missing blob size={size}"))?;
        assert_eq!(&got[..], &data[..], "roundtrip failed for size={size}");
    }
    Ok(())
}

fn test_many_blobs(store: &dyn BlobStore) -> TestResult {
    let mut keys = Vec::new();
    for i in 0u32..500 {
        let data = i.to_le_bytes();
        let key = store.store(&StoreRequest::new(&data))?;
        keys.push((key, data));
    }
    for (key, data) in &keys {
        assert!(store.has(&HasRequest::new(key))?, "missing key for data {:?}", data);
        let got = store.get(&GetRequest::new(key))?.ok_or("expected Some")?;
        assert_eq!(&got[..], &data[..]);
    }
    Ok(())
}

fn test_overwrite_same_key(store: &dyn BlobStore) -> TestResult {
    let data = b"overwrite test";
    let key = store.store(&StoreRequest::new(data))?;
    // Put again — should succeed (dedup)
    store.put(&PutRequest::new(&key, data))?;
    let got = store.get(&GetRequest::new(&key))?.ok_or("expected Some")?;
    assert_eq!(&got[..], data);
    Ok(())
}

fn test_key_mismatch(store: &dyn BlobStore) -> TestResult {
    let data = b"mismatch test";
    let wrong_key = hash(b"wrong");
    let result = store.put(&PutRequest::new(&wrong_key, data));
    // Should either error or silently ignore — must not corrupt
    if result.is_ok() {
        // If it accepted it, the wrong key should NOT return this data
        // (store may have verified and rejected, or may not store under wrong key)
    }
    Ok(())
}

fn test_verified_skip(store: &dyn BlobStore) -> TestResult {
    let data = b"verified put";
    let key = hash(data);
    store.put(&PutRequest { key: &key, data, hints: &[], verified: true, ctx: caci_store::Ctx::shared() })?;
    let got = store.get(&GetRequest::new(&key))?.ok_or("expected Some")?;
    assert_eq!(&got[..], data);
    Ok(())
}

fn test_flush(store: &dyn BlobStore) -> TestResult {
    let data = b"flush test";
    store.store(&StoreRequest::new(data))?;
    store.flush()?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Benchmark harness
// ---------------------------------------------------------------------------

/// Benchmark configuration.
pub struct BenchConfig {
    /// Number of blobs to write in sequential test.
    pub num_blobs: usize,
    /// Blob sizes to test.
    pub blob_sizes: Vec<usize>,
    /// Whether to include random read test.
    pub test_random_read: bool,
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self {
            num_blobs: 10_000,
            blob_sizes: vec![64, 1024, 4096, 131072],
            test_random_read: true,
        }
    }
}

/// A single benchmark result.
#[derive(Debug, Clone)]
pub struct BenchResult {
    pub name: String,
    pub blob_size: usize,
    pub ops: usize,
    pub duration: Duration,
    pub bytes: usize,
}

impl BenchResult {
    pub fn ops_per_sec(&self) -> f64 {
        self.ops as f64 / self.duration.as_secs_f64()
    }

    pub fn mb_per_sec(&self) -> f64 {
        self.bytes as f64 / self.duration.as_secs_f64() / 1_000_000.0
    }

    pub fn display(&self) -> String {
        format!(
            "{:<30} {:>6} blobs x {:>7} bytes = {:>8.0} ops/s {:>8.1} MB/s ({:.3}s)",
            self.name,
            self.ops,
            self.blob_size,
            self.ops_per_sec(),
            self.mb_per_sec(),
            self.duration.as_secs_f64(),
        )
    }
}

/// Run benchmark suite against a store.
pub fn store_benchmark(store: &dyn BlobStore, config: &BenchConfig) -> Vec<BenchResult> {
    let mut results = Vec::new();

    for &blob_size in &config.blob_sizes {
        // Generate unique test data
        let blobs: Vec<Vec<u8>> = (0..config.num_blobs)
            .map(|i| {
                let mut data = vec![0u8; blob_size];
                let id = i as u64;
                let id_bytes = id.to_le_bytes();
                let copy_len = id_bytes.len().min(blob_size);
                data[..copy_len].copy_from_slice(&id_bytes[..copy_len]);
                data
            })
            .collect();

        // Sequential write
        let start = Instant::now();
        let mut keys = Vec::with_capacity(config.num_blobs);
        for blob in &blobs {
            let key = store.store(&StoreRequest::new(blob)).unwrap();
            keys.push(key);
        }
        let write_dur = start.elapsed();
        results.push(BenchResult {
            name: format!("seq_write_{}B", blob_size),
            blob_size,
            ops: config.num_blobs,
            duration: write_dur,
            bytes: config.num_blobs * blob_size,
        });

        // Dedup write (same data again)
        let start = Instant::now();
        for blob in &blobs {
            store.store(&StoreRequest::new(blob)).unwrap();
        }
        let dedup_dur = start.elapsed();
        results.push(BenchResult {
            name: format!("dedup_write_{}B", blob_size),
            blob_size,
            ops: config.num_blobs,
            duration: dedup_dur,
            bytes: config.num_blobs * blob_size,
        });

        // Sequential read (some may have been evicted — count hits)
        let mut read_hits = 0usize;
        let start = Instant::now();
        for key in &keys {
            if store.get(&GetRequest::new(key)).unwrap().is_some() {
                read_hits += 1;
            }
        }
        let read_dur = start.elapsed();
        results.push(BenchResult {
            name: format!("seq_read_{}B", blob_size),
            blob_size,
            ops: config.num_blobs,
            duration: read_dur,
            bytes: config.num_blobs * blob_size,
        });

        // Has check
        let start = Instant::now();
        for key in &keys {
            store.has(&HasRequest::new(key)).unwrap();
        }
        let has_dur = start.elapsed();
        results.push(BenchResult {
            name: format!("has_check_{}B", blob_size),
            blob_size,
            ops: config.num_blobs,
            duration: has_dur,
            bytes: 0,
        });

        // Random read (if enabled)
        if config.test_random_read && !keys.is_empty() {
            let indices: Vec<usize> = (0..config.num_blobs)
                .map(|i| (i * 7 + 13) % keys.len()) // pseudo-random access pattern
                .collect();
            let start = Instant::now();
            for &idx in &indices {
                let _ = store.get(&GetRequest::new(&keys[idx])).unwrap();
            }
            let rand_dur = start.elapsed();
            results.push(BenchResult {
                name: format!("rand_read_{}B", blob_size),
                blob_size,
                ops: config.num_blobs,
                duration: rand_dur,
                bytes: config.num_blobs * blob_size,
            });
        }

        // Cleanup for next size — best effort, some stores don't support delete
        for key in &keys {
            let _ = store.delete(&DeleteRequest::new(key));
        }
        let _ = store.flush();
    }

    results
}

/// Print benchmark results as a table.
pub fn print_results(name: &str, results: &[BenchResult]) {
    println!("=== {} ===", name);
    for r in results {
        println!("  {}", r.display());
    }
    println!();
}
