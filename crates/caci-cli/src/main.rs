use std::path::{Path, PathBuf};
use std::time::Instant;

use clap::{Parser, Subcommand};
use mimalloc::MiMalloc;
use tracing_subscriber::EnvFilter;

use caci_store::key_to_hex;

mod config;
use config::Config;

#[global_allocator]
static GLOBAL: MiMalloc = MiMalloc;

#[derive(Parser)]
#[command(name = "caci", about = "Content-addressed filesystem")]
struct Cli {
    /// Path to config file (default: <store_dir>/caci.yaml)
    #[arg(short, long, global = true)]
    config: Option<String>,

    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Initialize a new store
    Init {
        store_dir: String,
    },

    /// Mount the filesystem
    Mount {
        store_dir: String,
        mount_point: String,
        /// Mount a specific root hash instead of HEAD
        #[arg(long)]
        root: Option<String>,
        /// Expose the virtual .snapshots directory in the mount root
        #[arg(long)]
        snapshots_dir: bool,
    },

    /// Snapshot operations
    Snapshot {
        #[command(subcommand)]
        command: SnapshotCommand,
    },

    /// Import an archive or OCI image into the store
    Import {
        store_dir: String,
        /// Archive file (.tar, .tar.gz, .tar.xz, .tar.zst) or OCI image reference
        source: String,
        /// Source type: auto, archive, oci (default: auto-detect)
        #[arg(long, default_value = "auto")]
        source_type: String,
        /// Strip leading path components from archive entries
        #[arg(long, default_value_t = 0)]
        strip_components: usize,
        /// Prefix to prepend to all imported paths
        #[arg(long, default_value = "")]
        prefix: String,
        /// Allow insecure (HTTP) OCI registries
        #[arg(long)]
        insecure: bool,
    },

    /// Print the default configuration
    DefaultConfig,
}

#[derive(Subcommand)]
enum SnapshotCommand {
    /// Create a snapshot of the current HEAD
    Create {
        store_dir: String,
        name: String,
        #[arg(short, long)]
        message: Option<String>,
    },
    /// List all snapshots
    List {
        store_dir: String,
    },
    /// Restore a snapshot (set HEAD to snapshot root)
    Restore {
        store_dir: String,
        name: String,
    },
    /// Delete a snapshot reference
    Delete {
        store_dir: String,
        name: String,
    },
}

fn load_config(cli_config: &Option<String>, store_dir: &str) -> anyhow::Result<Config> {
    let config_path = match cli_config {
        Some(p) => PathBuf::from(p),
        None => PathBuf::from(store_dir).join("caci.yaml"),
    };
    Config::load(&config_path)
}

fn open_store(
    config: &Config,
    store_dir: &str,
) -> anyhow::Result<(Box<dyn caci_store::BlobStore + Send + Sync>, caci_fs::MetadataStore)> {
    let base_dir = PathBuf::from(store_dir);
    std::fs::create_dir_all(&base_dir)?;
    let store = config.build_store(&base_dir)?;
    let meta_path = config.metadata_path(&base_dir);
    let meta = caci_fs::MetadataStore::open(&meta_path)?;
    Ok((store, meta))
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    let cli = Cli::parse();

    match cli.command {
        Command::DefaultConfig => {
            print_default_config();
        }

        Command::Init { ref store_dir } => {
            let config = load_config(&cli.config, store_dir)?;
            let (store, meta) = open_store(&config, store_dir)?;
            if meta.get_head().is_ok() {
                eprintln!("Store already initialized.");
                return Ok(());
            }
            let root_key = caci_fs::tree::build_tree(store.as_ref(), &mut [])?;
            meta.set_head(&root_key)?;
            println!("Initialized empty store at {store_dir}");
            println!("Root tree: {}", key_to_hex(&root_key));
        }

        Command::Mount {
            ref store_dir,
            ref mount_point,
            ref root,
            snapshots_dir,
        } => {
            let config = load_config(&cli.config, store_dir)?;
            let (store, meta) = open_store(&config, store_dir)?;
            let mount_point = PathBuf::from(mount_point);
            let root_key = root.as_deref().and_then(caci_store::key_from_hex);

            if root_key.is_none() && meta.get_head().is_err() {
                let empty_root = caci_fs::tree::build_tree(store.as_ref(), &mut [])?;
                meta.set_head(&empty_root)?;
                tracing::info!("initialized empty root tree");
            }

            let chunk_size = config.mount.chunk_size;

            if let Some(ref rk) = root_key {
                tracing::info!(
                    root = key_to_hex(rk),
                    "mounting with explicit root at {}",
                    mount_point.display()
                );
            } else {
                tracing::info!("mounting at {}", mount_point.display());
            }

            let passthrough = config.build_passthrough_store(Path::new(store_dir))?;
            caci_fs::mount(store, passthrough, None, meta, &mount_point, chunk_size, root_key, snapshots_dir)?;
        }

        Command::Import {
            ref store_dir,
            ref source,
            ref source_type,
            strip_components,
            ref prefix,
            insecure,
        } => {
            let config = load_config(&cli.config, store_dir)?;
            let (store, meta) = open_store(&config, store_dir)?;
            let chunk_size = config.mount.chunk_size;
            let fs = caci_fs::CaciFilesystem::open(store, meta, chunk_size)?;

            let is_oci = match source_type.as_str() {
                "oci" => true,
                "archive" => false,
                _ => {
                    // Auto-detect: if source looks like a file path, treat as archive
                    let p = Path::new(source);
                    !p.exists()
                        && !source.ends_with(".tar")
                        && !source.ends_with(".tar.gz")
                        && !source.ends_with(".tgz")
                        && !source.ends_with(".tar.xz")
                        && !source.ends_with(".tar.zst")
                }
            };

            let start = Instant::now();

            let stats = if is_oci {
                let opts = caci_import::oci::OciImportOptions {
                    insecure,
                    ..Default::default()
                };
                caci_import::oci::import_image(&fs, source, &opts)?
            } else {
                let opts = caci_import::archive::ArchiveImportOptions {
                    strip_components,
                    prefix: prefix.clone(),
                    ..Default::default()
                };
                caci_import::archive::import_archive(&fs, Path::new(source), &opts)?
            };

            let flush_start = Instant::now();
            fs.flush()?;
            let flush_elapsed = flush_start.elapsed();
            let total_elapsed = start.elapsed();

            println!("Imported: {stats}");
            println!(
                "Time: {}ms total ({}ms import + {}ms flush)",
                total_elapsed.as_millis(),
                (total_elapsed - flush_elapsed).as_millis(),
                flush_elapsed.as_millis(),
            );
        }

        Command::Snapshot { command } => match command {
            SnapshotCommand::Create {
                ref store_dir,
                ref name,
                ref message,
            } => {
                let config = load_config(&cli.config, store_dir)?;
                let (store, meta) = open_store(&config, store_dir)?;
                let message = message.as_deref().unwrap_or("");
                let info = caci_fs::snapshot::create(store.as_ref(), &meta, name, message)?;
                println!("Created snapshot '{}'", info.name);
                println!("  Root:     {}", key_to_hex(&info.root_key));
                println!("  Snapshot: {}", key_to_hex(&info.snapshot_key));
                if let Some(parent) = info.parent_key {
                    println!("  Parent:   {}", key_to_hex(&parent));
                }
            }
            SnapshotCommand::List { ref store_dir } => {
                let config = load_config(&cli.config, store_dir)?;
                let (store, meta) = open_store(&config, store_dir)?;
                let snaps = caci_fs::snapshot::list(store.as_ref(), &meta)?;
                if snaps.is_empty() {
                    println!("No snapshots.");
                } else {
                    for s in &snaps {
                        let msg = if s.message.is_empty() {
                            String::new()
                        } else {
                            format!(" — {}", s.message)
                        };
                        println!(
                            "{:<20} {} {}{msg}",
                            s.name,
                            &key_to_hex(&s.snapshot_key)[..12],
                            s.created_at
                        );
                    }
                }
            }
            SnapshotCommand::Restore {
                ref store_dir,
                ref name,
            } => {
                let config = load_config(&cli.config, store_dir)?;
                let (store, meta) = open_store(&config, store_dir)?;
                let info = caci_fs::snapshot::restore(store.as_ref(), &meta, name)?;
                println!("Restored snapshot '{}' → HEAD", info.name);
                println!("  Root: {}", key_to_hex(&info.root_key));
            }
            SnapshotCommand::Delete {
                ref store_dir,
                ref name,
            } => {
                let config = load_config(&cli.config, store_dir)?;
                let (_, meta) = open_store(&config, store_dir)?;
                if caci_fs::snapshot::delete(&meta, name)? {
                    println!("Deleted snapshot '{name}'");
                } else {
                    println!("Snapshot '{name}' not found");
                }
            }
        },
    }

    Ok(())
}

fn print_default_config() {
    println!(
        r#"# CACI configuration
store:
  tiers:
    # L1: In-memory LRU cache (fast, volatile)
    # - type: memory
    #   max_blob_size: 1048576    # 1 MB — skip blobs larger than this
    #   max_capacity: 268435456   # 256 MB — total cache size

    # L2: Local file store (one file per blob)
    - type: file
      path: blobs

    # L3: Pack store (blobs packed into larger files, good for S3)
    # - type: pack
    #   path: packs
    #   target_size: 134217728   # 128 MB — seal pack when it reaches this size

  # write_local: write only to first tier
  # write_through: write to all tiers
  write_policy: write_local

mount:
  chunk_size: 131072  # 128 KB — file chunking size

metadata:
  path: metadata.db"#
    );
}
