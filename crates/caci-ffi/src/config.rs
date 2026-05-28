//! Minimal store configuration for the FFI crate.
//!
//! Supports memory, file, and pack tiers (no proxy — that requires QUIC/TLS).
//! Loads from `<store_dir>/caci.yaml` or uses defaults.

use std::path::Path;

use caci_store::BlobStore;
use caci_store_file::FileStore;
use caci_store_mem::{MemStore, MemStoreConfig};
use caci_store_pack::PackStore;
use caci_store_tiered::{TieredStore, WritePolicy};

// ---------------------------------------------------------------------------
// Config types (duplicated from caci-cli to avoid pulling in QUIC deps)
// ---------------------------------------------------------------------------

/// Top-level FFI config. Only the store section is needed.
#[derive(Debug, serde::Deserialize)]
#[serde(default)]
pub struct FfiConfig {
    pub store: StoreConfig,
}

impl Default for FfiConfig {
    fn default() -> Self {
        Self {
            store: StoreConfig::default(),
        }
    }
}

#[derive(Debug, serde::Deserialize)]
#[serde(default)]
pub struct StoreConfig {
    pub tiers: Vec<TierConfig>,
    pub write_policy: WritePolicyConfig,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            tiers: vec![TierConfig::File {
                path: "blobs".into(),
            }],
            write_policy: WritePolicyConfig::WriteLocal,
        }
    }
}

#[derive(Debug, serde::Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WritePolicyConfig {
    #[default]
    WriteLocal,
    WriteThrough,
}

#[derive(Debug, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TierConfig {
    Memory {
        #[serde(default = "default_max_blob_size")]
        max_blob_size: usize,
        #[serde(default = "default_max_capacity")]
        max_capacity: usize,
    },
    File {
        path: String,
    },
    Pack {
        path: String,
        #[serde(default = "default_pack_target_size")]
        target_size: usize,
    },
}

fn default_max_blob_size() -> usize {
    1024 * 1024
}
fn default_max_capacity() -> usize {
    256 * 1024 * 1024
}
fn default_pack_target_size() -> usize {
    caci_store_pack::DEFAULT_PACK_TARGET_SIZE
}

// ---------------------------------------------------------------------------
// Loading & building
// ---------------------------------------------------------------------------

pub fn load_config(store_dir: &Path) -> anyhow::Result<FfiConfig> {
    let config_path = store_dir.join("caci.yaml");
    if !config_path.exists() {
        return Ok(FfiConfig::default());
    }
    let contents = std::fs::read_to_string(&config_path)?;
    let config: FfiConfig = yaml_serde::from_str(&contents)?;
    Ok(config)
}

pub fn build_store(
    config: &FfiConfig,
    base_dir: &Path,
) -> anyhow::Result<Box<dyn BlobStore + Send + Sync>> {
    let tiers: Vec<Box<dyn BlobStore + Send + Sync>> = config
        .store
        .tiers
        .iter()
        .map(|tier| build_tier(tier, base_dir))
        .collect::<anyhow::Result<Vec<_>>>()?;

    if tiers.is_empty() {
        anyhow::bail!("no storage tiers configured");
    }

    if tiers.len() == 1 {
        return Ok(tiers.into_iter().next().unwrap());
    }

    let policy = match config.store.write_policy {
        WritePolicyConfig::WriteLocal => WritePolicy::WriteLocal,
        WritePolicyConfig::WriteThrough => WritePolicy::WriteThrough,
    };

    Ok(Box::new(TieredStore::new(tiers, policy)))
}

fn build_tier(
    tier: &TierConfig,
    base_dir: &Path,
) -> anyhow::Result<Box<dyn BlobStore + Send + Sync>> {
    match tier {
        TierConfig::Memory {
            max_blob_size,
            max_capacity,
        } => Ok(Box::new(MemStore::new(MemStoreConfig {
            max_blob_size: *max_blob_size,
            max_capacity: *max_capacity,
        }))),
        TierConfig::File { path } => {
            let full_path = base_dir.join(path);
            Ok(Box::new(FileStore::new(&full_path)?))
        }
        TierConfig::Pack { path, target_size } => {
            let full_path = base_dir.join(path);
            Ok(Box::new(PackStore::new(&full_path, *target_size)?))
        }
    }
}
