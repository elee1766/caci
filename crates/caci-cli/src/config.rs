//! YAML configuration for CACI.
//!
//! Example config file:
//!
//! ```yaml
//! store:
//!   tiers:
//!     - type: memory
//!       max_blob_size: 524288    # 512 KB
//!       max_capacity: 134217728  # 128 MB
//!
//!     - type: file
//!       path: ./blobs
//!
//!     - type: pack
//!       path: ./packs
//!       target_size: 16777216   # 16 MB
//!
//!   write_policy: write_through  # or write_local
//!
//! mount:
//!   chunk_size: 131072  # 128 KB
//!
//! metadata:
//!   path: ./metadata.db
//! ```

use std::path::{Path, PathBuf};

use serde::Deserialize;

use caci_store::BlobStore;
use caci_store_file::FileStore;
use caci_store_mem::{MemStore, MemStoreConfig};
use caci_store_pack::PackStore;
use caci_store_proxy::ProxyStore;
use caci_store_tiered::{TieredStore, WritePolicy};

/// Top-level configuration.
#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct Config {
    pub store: StoreConfig,
    pub mount: MountConfig,
    pub metadata: MetadataConfig,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            store: StoreConfig::default(),
            mount: MountConfig::default(),
            metadata: MetadataConfig::default(),
        }
    }
}

/// Store tier configuration.
#[derive(Debug, Deserialize)]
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

/// Write policy.
#[derive(Debug, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum WritePolicyConfig {
    #[default]
    WriteLocal,
    WriteThrough,
}

/// A single storage tier.
#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum TierConfig {
    /// In-memory LRU cache.
    Memory {
        #[serde(default = "default_max_blob_size")]
        max_blob_size: usize,
        #[serde(default = "default_max_capacity")]
        max_capacity: usize,
    },
    /// Local file store (one file per blob).
    File {
        path: String,
    },
    /// Pack-based store (blobs packed into larger files).
    Pack {
        path: String,
        #[serde(default = "default_pack_target_size")]
        target_size: usize,
    },
    /// Remote CACI server proxy (QUIC).
    Proxy {
        /// Server address (host:port).
        server: String,
        /// Server name for TLS verification (default: "localhost").
        #[serde(default = "default_server_name")]
        server_name: String,
        /// Whether to accept self-signed certificates (dev mode).
        #[serde(default)]
        insecure: bool,
    },
}

fn default_server_name() -> String {
    "localhost".into()
}

fn default_max_blob_size() -> usize {
    1024 * 1024 // 1 MB
}

fn default_max_capacity() -> usize {
    256 * 1024 * 1024 // 256 MB
}

fn default_pack_target_size() -> usize {
    caci_store_pack::DEFAULT_PACK_TARGET_SIZE
}

/// Mount configuration.
#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct MountConfig {
    pub chunk_size: usize,
}

impl Default for MountConfig {
    fn default() -> Self {
        Self {
            chunk_size: caci_store::DEFAULT_CHUNK_SIZE,
        }
    }
}

/// Metadata store configuration.
#[derive(Debug, Deserialize)]
#[serde(default)]
pub struct MetadataConfig {
    pub path: String,
}

impl Default for MetadataConfig {
    fn default() -> Self {
        Self {
            path: "metadata".into(),
        }
    }
}

impl Config {
    /// Load config from a YAML file. Returns default config if file doesn't exist.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        if !path.exists() {
            return Ok(Self::default());
        }
        let contents = std::fs::read_to_string(path)?;
        let config: Config = yaml_serde::from_str(&contents)?;
        Ok(config)
    }

    /// Build a BlobStore from the tier configuration.
    /// Paths in the config are resolved relative to `base_dir`.
    pub fn build_store(&self, base_dir: &Path) -> anyhow::Result<Box<dyn BlobStore + Send + Sync>> {
        let tiers: Vec<Box<dyn BlobStore + Send + Sync>> = self
            .store
            .tiers
            .iter()
            .map(|tier| build_tier(tier, base_dir))
            .collect::<anyhow::Result<Vec<_>>>()?;

        if tiers.is_empty() {
            anyhow::bail!("no storage tiers configured");
        }

        if tiers.len() == 1 {
            return Ok(tiers.into_iter().next().expect("len == 1 guarantees an element"));
        }

        let policy = match self.store.write_policy {
            WritePolicyConfig::WriteLocal => WritePolicy::WriteLocal,
            WritePolicyConfig::WriteThrough => WritePolicy::WriteThrough,
        };

        Ok(Box::new(TieredStore::new(tiers, policy)))
    }

    /// Build a passthrough store for FUSE zero-copy reads.
    /// Returns a FileStore if the first file tier is configured, None otherwise.
    pub fn build_passthrough_store(
        &self,
        base_dir: &Path,
    ) -> anyhow::Result<Option<std::sync::Arc<dyn caci_store::BlobStorePath + Send + Sync>>> {
        // Find the first file tier — it has blob files on local disk
        for tier in &self.store.tiers {
            if let TierConfig::File { path } = tier {
                let full_path = base_dir.join(path);
                let store = FileStore::new(&full_path)?;
                return Ok(Some(std::sync::Arc::new(store)));
            }
        }
        Ok(None)
    }

    /// Resolve the metadata DB path relative to base_dir.
    pub fn metadata_path(&self, base_dir: &Path) -> PathBuf {
        base_dir.join(&self.metadata.path)
    }
}

fn build_tier(
    tier: &TierConfig,
    base_dir: &Path,
) -> anyhow::Result<Box<dyn BlobStore + Send + Sync>> {
    match tier {
        TierConfig::Memory {
            max_blob_size,
            max_capacity,
        } => {
            let store = MemStore::new(MemStoreConfig {
                max_blob_size: *max_blob_size,
                max_capacity: *max_capacity,
            });
            tracing::info!(
                max_blob_size,
                max_capacity,
                "configured memory cache tier"
            );
            Ok(Box::new(store))
        }
        TierConfig::File { path } => {
            let full_path = base_dir.join(path);
            let store = FileStore::new(&full_path)?;
            tracing::info!(path = %full_path.display(), "configured file store tier");
            Ok(Box::new(store))
        }
        TierConfig::Pack { path, target_size } => {
            let full_path = base_dir.join(path);
            let store = PackStore::new(&full_path, *target_size)?;
            tracing::info!(
                path = %full_path.display(),
                target_size,
                "configured pack store tier"
            );
            Ok(Box::new(store))
        }
        TierConfig::Proxy {
            server,
            server_name,
            insecure,
        } => {
            let addr: std::net::SocketAddr = server.parse()
                .map_err(|e| anyhow::anyhow!("invalid proxy server address '{server}': {e}"))?;

            let rt = tokio::runtime::Handle::try_current()
                .or_else(|_| {
                    // If no runtime exists, create one
                    tokio::runtime::Runtime::new().map(|rt| {
                        let handle = rt.handle().clone();
                        // Leak the runtime so it lives for the process
                        std::mem::forget(rt);
                        handle
                    })
                })
                .map_err(|e| anyhow::anyhow!("failed to create tokio runtime: {e}"))?;

            let store = rt.block_on(async {
                // For now, use insecure verifier for both modes.
                // TODO: add proper cert verification with rustls-native-certs
                let _ = insecure;
                let crypto = rustls::ClientConfig::builder()
                    .dangerous()
                    .with_custom_certificate_verifier(std::sync::Arc::new(InsecureVerifier))
                    .with_no_client_auth();
                let client_config = quinn::ClientConfig::new(std::sync::Arc::new(
                    quinn::crypto::rustls::QuicClientConfig::try_from(crypto)?,
                ));

                ProxyStore::connect(addr, server_name, client_config).await
            })?;

            tracing::info!(
                server,
                server_name,
                insecure,
                "configured proxy store tier"
            );
            Ok(Box::new(store))
        }
    }
}

/// TLS certificate verifier that accepts any certificate (for development).
#[derive(Debug)]
struct InsecureVerifier;

impl rustls::client::danger::ServerCertVerifier for InsecureVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use caci_store::{GetRequest, HasRequest, StoreRequest};

    #[test]
    fn default_config() {
        let config = Config::default();
        assert_eq!(config.store.tiers.len(), 1);
        assert!(matches!(config.store.tiers[0], TierConfig::File { .. }));
    }

    #[test]
    fn parse_yaml() -> Result<(), Box<dyn std::error::Error>> {
        let yaml = r#"
store:
  tiers:
    - type: memory
      max_blob_size: 1024
      max_capacity: 4096

    - type: file
      path: ./my-blobs

    - type: pack
      path: ./my-packs
      target_size: 8388608

  write_policy: write_through

mount:
  chunk_size: 32768

metadata:
  path: my-meta.db
"#;
        let config: Config = yaml_serde::from_str(yaml)?;
        assert_eq!(config.store.tiers.len(), 3);
        assert!(matches!(config.store.tiers[0], TierConfig::Memory { max_blob_size: 1024, .. }));
        assert!(matches!(config.store.tiers[1], TierConfig::File { .. }));
        assert!(matches!(config.store.tiers[2], TierConfig::Pack { target_size: 8388608, .. }));
        assert!(matches!(config.store.write_policy, WritePolicyConfig::WriteThrough));
        assert_eq!(config.mount.chunk_size, 32768);
        assert_eq!(config.metadata.path, "my-meta.db");
        Ok(())
    }

    #[test]
    fn build_single_tier() -> Result<(), Box<dyn std::error::Error>> {
        let config = Config::default();
        let dir = PathBuf::from("/tmp/opencode/caci_test_config");
        let _ = std::fs::remove_dir_all(&dir);
        let store = config.build_store(&dir)?;
        // Should work — single file tier
        let key = store.store(&StoreRequest::new(b"test"))?;
        assert!(store.has(&HasRequest::new(&key))?);
        Ok(())
    }

    #[test]
    fn build_multi_tier() -> Result<(), Box<dyn std::error::Error>> {
        let yaml = r#"
store:
  tiers:
    - type: memory
      max_blob_size: 0
      max_capacity: 0
    - type: file
      path: blobs
  write_policy: write_through
"#;
        let config: Config = yaml_serde::from_str(yaml)?;
        let dir = PathBuf::from("/tmp/opencode/caci_test_config_multi");
        let _ = std::fs::remove_dir_all(&dir);
        let store = config.build_store(&dir)?;
        let key = store.store(&StoreRequest::new(b"multi tier test"))?;
        assert!(store.has(&HasRequest::new(&key))?);
        Ok(())
    }

    #[test]
    fn missing_file_returns_default() -> Result<(), Box<dyn std::error::Error>> {
        let config = Config::load(Path::new("/nonexistent/caci.yaml"))?;
        assert_eq!(config.store.tiers.len(), 1);
        Ok(())
    }
}
