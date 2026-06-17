//! Import OCI container images into a CACI filesystem.
//!
//! Each layer is a tarball (usually gzip-compressed) applied in order.
//! Whiteout files (`.wh.` prefix) are handled to match container semantics:
//! - `.wh.foo` → delete `foo` in the current directory
//! - `.wh..wh..opq` → opaque whiteout: delete all entries in the directory
//!
//! The image config (environment, entrypoint, labels) is stored as JSON
//! at `/.caci/image.json` for inspection.

use std::io::{Cursor, Read};

use oci_distribution::client::{ClientConfig, ClientProtocol};
use oci_distribution::secrets::RegistryAuth;
use oci_distribution::Reference;
use tracing::{debug, info, warn};

use caci_fs::CaciFilesystem;

use crate::archive::Compression;
use crate::{ImportError, ImportStats, Result};

/// Options for OCI image import.
#[derive(Debug, Clone)]
pub struct OciImportOptions {
    /// Registry authentication.
    pub auth: OciAuth,
    /// Only import specific layers by index (empty = all).
    pub layer_filter: Vec<usize>,
    /// Store image config JSON at /.caci/image.json.
    pub store_config: bool,
    /// Platform to select for multi-arch images.
    pub platform_os: String,
    /// Platform architecture.
    pub platform_arch: String,
    /// Allow insecure (HTTP) registries.
    pub insecure: bool,
}

impl Default for OciImportOptions {
    fn default() -> Self {
        Self {
            auth: OciAuth::Anonymous,
            layer_filter: Vec::new(),
            store_config: true,
            platform_os: "linux".into(),
            platform_arch: std::env::consts::ARCH.into(),
            insecure: false,
        }
    }
}

/// Registry authentication method.
#[derive(Debug, Clone)]
pub enum OciAuth {
    Anonymous,
    Basic { username: String, password: String },
}

impl OciAuth {
    fn to_registry_auth(&self) -> RegistryAuth {
        match self {
            OciAuth::Anonymous => RegistryAuth::Anonymous,
            OciAuth::Basic { username, password } => {
                RegistryAuth::Basic(username.clone(), password.clone())
            }
        }
    }
}

/// Import an OCI image by reference (e.g. "ubuntu:22.04", "ghcr.io/foo/bar:latest").
pub fn import_image(
    fs: &CaciFilesystem,
    image_ref: &str,
    opts: &OciImportOptions,
) -> Result<ImportStats> {
    // Build a tokio runtime for the async OCI client
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| ImportError::Oci(format!("tokio runtime: {e}")))?;

    rt.block_on(import_image_async(fs, image_ref, opts))
}

async fn import_image_async(
    fs: &CaciFilesystem,
    image_ref: &str,
    opts: &OciImportOptions,
) -> Result<ImportStats> {
    let reference: Reference = image_ref.parse()
        .map_err(|e| ImportError::Oci(format!("invalid image reference '{image_ref}': {e}")))?;

    let protocol = if opts.insecure {
        ClientProtocol::Http
    } else {
        ClientProtocol::Https
    };

    let client_config = ClientConfig {
        protocol,
        ..Default::default()
    };

    let client = oci_distribution::Client::new(client_config);
    let auth = opts.auth.to_registry_auth();

    // Pull the image manifest and config
    // Returns (manifest, digest, config_json_string)
    let (manifest, _digest, config_json) = client
        .pull_manifest_and_config(&reference, &auth)
        .await
        .map_err(|e| ImportError::Oci(format!("pull manifest: {e}")))?;

    // Store image config if requested
    if opts.store_config {
        fs.write_file("/.caci/image.json", config_json.as_bytes(), 0o644)?;
        debug!("stored image config at /.caci/image.json");
    }

    let layers = &manifest.layers;

    info!(image = %image_ref, layer_count = layers.len(), "importing OCI image");

    let mut total_stats = ImportStats::default();

    for (idx, layer) in layers.iter().enumerate() {
        if !opts.layer_filter.is_empty() && !opts.layer_filter.contains(&idx) {
            debug!(layer = idx, "skipping (filtered)");
            continue;
        }

        let media_type = &layer.media_type;
        let compression = layer_compression(media_type);

        info!(layer = idx, media_type = %media_type, "pulling layer");

        // pull_blob writes to an AsyncWrite sink — use a Vec<u8>
        let mut layer_data: Vec<u8> = Vec::new();
        client
            .pull_blob(&reference, layer, &mut layer_data)
            .await
            .map_err(|e| ImportError::Oci(format!("pull layer {idx}: {e}")))?;

        info!(layer = idx, bytes = layer_data.len(), "applying layer");

        let layer_stats = apply_oci_layer(fs, &layer_data, compression)?;

        total_stats.files += layer_stats.files;
        total_stats.directories += layer_stats.directories;
        total_stats.symlinks += layer_stats.symlinks;
        total_stats.bytes += layer_stats.bytes;
        total_stats.skipped += layer_stats.skipped;
    }

    info!(%total_stats, image = %image_ref, "OCI import complete");
    Ok(total_stats)
}

/// Apply a single OCI layer (a tarball) to the filesystem.
///
/// Handles whiteout files:
/// - `.wh.<name>` → delete `<name>` from the directory
/// - `.wh..wh..opq` → opaque whiteout: clear the directory first
fn apply_oci_layer(
    fs: &CaciFilesystem,
    data: &[u8],
    compression: Compression,
) -> Result<ImportStats> {
    // Decompress the layer fully so we can do a single-pass with whiteout handling
    let decompressed = decompress_to_vec(data, compression)?;
    let cursor = Cursor::new(&decompressed);
    let mut archive = tar::Archive::new(cursor);
    let mut stats = ImportStats::default();

    let entries = archive.entries()
        .map_err(|e| ImportError::Archive(format!("layer entries: {e}")))?;

    for entry_result in entries {
        let mut entry = entry_result
            .map_err(|e| ImportError::Archive(format!("layer entry: {e}")))?;

        let raw_path = entry.path()
            .map_err(|e| ImportError::Archive(format!("layer path: {e}")))?
            .to_path_buf();

        let path_str = raw_path.to_string_lossy().into_owned();
        // Normalize: strip leading "./" or "/"
        let clean_path = path_str
            .trim_start_matches("./")
            .trim_start_matches('/');

        if clean_path.is_empty() || clean_path == "." {
            continue;
        }

        let file_name = raw_path.file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();

        let parent = if let Some(p) = raw_path.parent() {
            let ps = p.to_string_lossy().into_owned();
            let trimmed = ps.trim_start_matches("./").trim_start_matches('/');
            if trimmed.is_empty() {
                "/".to_string()
            } else {
                trimmed.to_string()
            }
        } else {
            "/".to_string()
        };

        // Handle opaque whiteout — delete all existing entries in this directory
        if file_name == ".wh..wh..opq" {
            let dir_path = if parent == "/" {
                "/".to_string()
            } else {
                format!("/{parent}")
            };
            match fs.readdir(&dir_path) {
                Ok(existing) => {
                    for e in existing {
                        let entry_path = if parent == "/" {
                            format!("/{}", e.name)
                        } else {
                            format!("/{parent}/{}", e.name)
                        };
                        let _ = fs.unlink(&entry_path);
                    }
                    debug!(dir = %dir_path, "opaque whiteout applied");
                }
                Err(_) => {
                    debug!(dir = %dir_path, "opaque whiteout: dir not found, nothing to clear");
                }
            }
            stats.skipped += 1;
            continue;
        }

        // Handle regular whiteout
        if let Some(name) = file_name.strip_prefix(".wh.") {
            let target_path = if parent == "/" {
                format!("/{name}")
            } else {
                format!("/{parent}/{name}")
            };
            match fs.unlink(&target_path) {
                Ok(()) => debug!(path = %target_path, "whiteout delete"),
                Err(_) => debug!(path = %target_path, "whiteout: target not found"),
            }
            stats.skipped += 1;
            continue;
        }

        let full_path = format!("/{clean_path}");
        let header = entry.header();
        let entry_type = header.entry_type();
        let mode = header.mode().unwrap_or(0o644);

        match entry_type {
            tar::EntryType::Regular | tar::EntryType::Continuous => {
                let size = header.size().unwrap_or(0);
                let mut data = Vec::with_capacity(size as usize);
                entry.read_to_end(&mut data)
                    .map_err(ImportError::Io)?;
                fs.write_file(&full_path, &data, mode)?;
                stats.files += 1;
                stats.bytes += data.len() as u64;
            }
            tar::EntryType::Directory => {
                fs.mkdir_p(&full_path)?;
                stats.directories += 1;
            }
            tar::EntryType::Symlink => {
                let target = entry.link_name()
                    .map_err(|e| ImportError::Archive(format!("symlink target: {e}")))?
                    .ok_or_else(|| ImportError::Archive("symlink with no target".into()))?;
                fs.symlink(&full_path, &target.to_string_lossy())?;
                stats.symlinks += 1;
            }
            tar::EntryType::Link => {
                // Hard link — read target data from filesystem
                let target = entry.link_name()
                    .map_err(|e| ImportError::Archive(format!("hardlink target: {e}")))?
                    .ok_or_else(|| ImportError::Archive("hardlink with no target".into()))?;
                let target_str = target.to_string_lossy();
                let target_clean = target_str.trim_start_matches("./").trim_start_matches('/');
                let target_path = format!("/{target_clean}");

                match fs.read_file(&target_path) {
                    Ok(data) => {
                        fs.write_file(&full_path, &data, mode)?;
                        stats.files += 1;
                        stats.bytes += data.len() as u64;
                    }
                    Err(_) => {
                        warn!(path = %full_path, target = %target_path, "hardlink target not found");
                        stats.skipped += 1;
                    }
                }
            }
            _ => {
                stats.skipped += 1;
            }
        }
    }

    Ok(stats)
}

/// Decompress data based on compression type.
fn decompress_to_vec(data: &[u8], compression: Compression) -> Result<Vec<u8>> {
    match compression {
        Compression::None => Ok(data.to_vec()),
        Compression::Gzip => {
            let mut buf = Vec::new();
            let mut dec = flate2::read::GzDecoder::new(data);
            dec.read_to_end(&mut buf).map_err(ImportError::Io)?;
            Ok(buf)
        }
        Compression::Xz => {
            let mut buf = Vec::new();
            let mut dec = xz2::read::XzDecoder::new(data);
            dec.read_to_end(&mut buf).map_err(ImportError::Io)?;
            Ok(buf)
        }
        Compression::Zstd => {
            let mut buf = Vec::new();
            let mut dec = zstd::stream::read::Decoder::new(data)
                .map_err(ImportError::Io)?;
            dec.read_to_end(&mut buf).map_err(ImportError::Io)?;
            Ok(buf)
        }
    }
}

/// Detect compression from OCI media type.
fn layer_compression(media_type: &str) -> Compression {
    if media_type.contains("gzip") || media_type.contains("+gzip") {
        Compression::Gzip
    } else if media_type.contains("zstd") || media_type.contains("+zstd") {
        Compression::Zstd
    } else {
        // Uncompressed or unknown — try as raw tar
        Compression::None
    }
}
