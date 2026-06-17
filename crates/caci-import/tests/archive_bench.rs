//! Benchmark: CACI archive import+flush vs raw `tar xf` on SATA ext4.
//!
//! Run: cargo test -p caci-import --release -- bench_archive_import --nocapture --ignored

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use caci_fs::{CaciFilesystem, MetadataStore};
use caci_import::archive::{import_archive, ArchiveImportOptions};
use caci_store::DEFAULT_CHUNK_SIZE;

const SATA_ROOT: &str = "/mnt/sata/tmp/caci-import-bench";
const TARBALL: &str = "/mnt/sata/tmp/project-tarballs/node-v22.0.0.tar.xz";

fn ensure_tarball() {
    let p = Path::new(TARBALL);
    if !p.exists() {
        panic!(
            "tarball not found: {TARBALL}\n\
             Download it first:\n  \
             mkdir -p /mnt/sata/tmp/project-tarballs\n  \
             curl -L -o {TARBALL} https://nodejs.org/dist/v22.0.0/node-v22.0.0.tar.xz"
        );
    }
}

fn clean_dir(p: &Path) {
    let _ = std::fs::remove_dir_all(p);
    std::fs::create_dir_all(p).unwrap();
}

// ---- Store constructors ----

fn make_filestore_fs(root: &Path) -> CaciFilesystem {
    let blobs = root.join("blobs");
    std::fs::create_dir_all(&blobs).unwrap();
    let store = caci_store_file::FileStore::new(&blobs).unwrap();
    let meta = MetadataStore::open(root.join("meta")).unwrap();
    CaciFilesystem::open(Box::new(store), meta, DEFAULT_CHUNK_SIZE).unwrap()
}

fn make_packstore_fs(root: &Path) -> CaciFilesystem {
    let packs = root.join("packs");
    std::fs::create_dir_all(&packs).unwrap();
    let store = caci_store_pack::PackStore::new(&packs, caci_store_pack::DEFAULT_PACK_TARGET_SIZE).unwrap();
    let meta = MetadataStore::open(root.join("meta")).unwrap();
    CaciFilesystem::open(Box::new(store), meta, DEFAULT_CHUNK_SIZE).unwrap()
}

fn make_tiered_mem_pack_fs(root: &Path) -> CaciFilesystem {
    let packs = root.join("packs");
    std::fs::create_dir_all(&packs).unwrap();

    let mem = caci_store_mem::MemStore::new(caci_store_mem::MemStoreConfig {
        max_blob_size: 1024 * 1024,
        max_capacity: 512 * 1024 * 1024,
    });
    let pack = caci_store_pack::PackStore::new(&packs, caci_store_pack::DEFAULT_PACK_TARGET_SIZE).unwrap();
    let tiered = caci_store_tiered::TieredStore::two_tier(
        mem,
        pack,
        caci_store_tiered::WritePolicy::WriteThrough,
    );
    let meta = MetadataStore::open(root.join("meta")).unwrap();
    CaciFilesystem::open(Box::new(tiered), meta, DEFAULT_CHUNK_SIZE).unwrap()
}

// ---- Benchmark runner ----

struct BenchResult {
    name: String,
    elapsed_ms: u128,
    files: usize,
    dirs: usize,
    symlinks: usize,
    bytes: u64,
    store_size_bytes: u64,
}

impl std::fmt::Display for BenchResult {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mb = self.bytes as f64 / (1024.0 * 1024.0);
        let store_mb = self.store_size_bytes as f64 / (1024.0 * 1024.0);
        let throughput = mb / (self.elapsed_ms as f64 / 1000.0);
        write!(
            f,
            "{:<30} {:>6}ms  {:>6} files  {:>4} dirs  {:>4} sym  {:>8.1} MB data  {:>8.1} MB store  {:>6.1} MB/s",
            self.name, self.elapsed_ms, self.files, self.dirs, self.symlinks, mb, store_mb, throughput
        )
    }
}

fn dir_size(p: &Path) -> u64 {
    if !p.exists() {
        return 0;
    }
    let output = Command::new("du")
        .args(["-sb", p.to_str().unwrap()])
        .output()
        .unwrap();
    let s = String::from_utf8_lossy(&output.stdout);
    s.split_whitespace().next().unwrap_or("0").parse().unwrap_or(0)
}

fn bench_caci_import(label: &str, root: &Path, fs: CaciFilesystem) -> BenchResult {
    let tarball = Path::new(TARBALL);
    let opts = ArchiveImportOptions {
        strip_components: 0,
        ..Default::default()
    };

    let start = Instant::now();
    let stats = import_archive(&fs, tarball, &opts).unwrap();
    fs.flush().unwrap();
    let elapsed = start.elapsed();

    // Force the store to flush/sync
    drop(fs);

    let store_size = dir_size(root);

    BenchResult {
        name: label.to_string(),
        elapsed_ms: elapsed.as_millis(),
        files: stats.files,
        dirs: stats.directories,
        symlinks: stats.symlinks,
        bytes: stats.bytes,
        store_size_bytes: store_size,
    }
}

fn bench_tar_extract(label: &str, dest: &Path) -> BenchResult {
    let tarball = Path::new(TARBALL);

    let start = Instant::now();
    let output = Command::new("tar")
        .args(["xf", tarball.to_str().unwrap(), "-C", dest.to_str().unwrap()])
        .output()
        .unwrap();
    // sync to ensure data is on disk
    Command::new("sync").status().unwrap();
    let elapsed = start.elapsed();

    if !output.status.success() {
        panic!(
            "tar extract failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    // Count files
    let mut files = 0u64;
    let mut dirs = 0u64;
    let mut symlinks = 0u64;
    let mut bytes = 0u64;
    count_recursive(dest, &mut files, &mut dirs, &mut symlinks, &mut bytes);

    let store_size = dir_size(dest);

    BenchResult {
        name: label.to_string(),
        elapsed_ms: elapsed.as_millis(),
        files: files as usize,
        dirs: dirs as usize,
        symlinks: symlinks as usize,
        bytes,
        store_size_bytes: store_size,
    }
}

fn count_recursive(p: &Path, files: &mut u64, dirs: &mut u64, symlinks: &mut u64, bytes: &mut u64) {
    let Ok(entries) = std::fs::read_dir(p) else { return };
    for entry in entries.flatten() {
        let ft = match entry.metadata() {
            Ok(m) => {
                if m.is_symlink() || entry.path().is_symlink() {
                    *symlinks += 1;
                    continue;
                }
                m
            }
            Err(_) => continue,
        };
        if ft.is_dir() {
            *dirs += 1;
            count_recursive(&entry.path(), files, dirs, symlinks, bytes);
        } else if ft.is_file() {
            *files += 1;
            *bytes += ft.len();
        }
    }
}

#[test]
#[ignore] // Run explicitly: cargo test --release -p caci-import -- bench_archive_import --nocapture --ignored
fn bench_archive_import() {
    ensure_tarball();

    let base = PathBuf::from(SATA_ROOT);
    clean_dir(&base);

    println!("\n=== Archive Import Benchmark ===");
    println!("Tarball: {TARBALL}");
    println!("SATA root: {SATA_ROOT}");
    println!();

    let mut results: Vec<BenchResult> = Vec::new();

    // --- 1. Baseline: tar xf to SATA ext4 ---
    {
        let dest = base.join("baseline-ext4");
        clean_dir(&dest);
        // Drop caches before baseline
        let _ = Command::new("sh").args(["-c", "echo 3 > /proc/sys/vm/drop_caches"]).status();
        let r = bench_tar_extract("tar xf → SATA ext4", &dest);
        println!("{r}");
        results.push(r);
    }

    // --- 2. CACI import → FileStore on SATA ---
    {
        let root = base.join("caci-filestore");
        clean_dir(&root);
        let _ = Command::new("sh").args(["-c", "echo 3 > /proc/sys/vm/drop_caches"]).status();
        let fs = make_filestore_fs(&root);
        let r = bench_caci_import("caci import → FileStore", &root, fs);
        println!("{r}");
        results.push(r);
    }

    // --- 3. CACI import → PackStore on SATA ---
    {
        let root = base.join("caci-packstore");
        clean_dir(&root);
        let _ = Command::new("sh").args(["-c", "echo 3 > /proc/sys/vm/drop_caches"]).status();
        let fs = make_packstore_fs(&root);
        let r = bench_caci_import("caci import → PackStore", &root, fs);
        println!("{r}");
        results.push(r);
    }

    // --- 4. CACI import → Mem+Pack tiered on SATA ---
    {
        let root = base.join("caci-tiered");
        clean_dir(&root);
        let _ = Command::new("sh").args(["-c", "echo 3 > /proc/sys/vm/drop_caches"]).status();
        let fs = make_tiered_mem_pack_fs(&root);
        let r = bench_caci_import("caci import → Mem+Pack", &root, fs);
        println!("{r}");
        results.push(r);
    }

    // --- Summary ---
    println!();
    println!("=== Summary ===");
    let baseline_ms = results[0].elapsed_ms as f64;
    for r in &results {
        let ratio = r.elapsed_ms as f64 / baseline_ms;
        let store_ratio = if results[0].store_size_bytes > 0 {
            r.store_size_bytes as f64 / results[0].store_size_bytes as f64
        } else {
            0.0
        };
        println!(
            "{:<30} {:>6}ms  {:.2}x baseline  {:.1}% storage",
            r.name,
            r.elapsed_ms,
            ratio,
            store_ratio * 100.0,
        );
    }
}
