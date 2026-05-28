//! CACI Proxy Store — a BlobStore that connects to a remote CACI server
//! over QUIC and forwards all operations.
//!
//! Uses Mode 2 (stream-per-request): each get/has/put opens a new bidi
//! QUIC stream. No head-of-line blocking between concurrent requests.
//!
//! This is protocol-aware: it understands CACI packet semantics and
//! translates BlobStore calls to/from wire packets. The server does
//! dedup on Put (returns Ok immediately if it has the key), so no
//! unnecessary data is transferred.

use std::net::SocketAddr;
use std::sync::Arc;

use quinn::{ClientConfig, Connection, Endpoint};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::runtime::Handle;

use caci_protocol::{
    DataPacket, KeyDataPacket, KeyPacket, KeyRefPacket, Packet, PacketType, RefPacket,
    WirePacket, parse, ref_direct, ref_direct_data, DATA_BUF_MAX, REF_DIRECT_MAX_DATA,
};
use caci_store::{BlobStore, Bytes, Key, Result, StoreError};
use caci_store::{GetRequest, HasRequest, PutRequest, DeleteRequest};

/// A BlobStore that proxies all operations to a remote CACI server via QUIC.
///
/// Must be used within a tokio runtime context (e.g. from a `#[tokio::main]`
/// function or a `tokio::runtime::Runtime::block_on` call).
pub struct ProxyStore {
    connection: Connection,
}

impl ProxyStore {
    /// Connect to a CACI server. Must be called from an async context.
    pub async fn connect(
        addr: SocketAddr,
        server_name: &str,
        client_config: ClientConfig,
    ) -> anyhow::Result<Self> {
        let mut endpoint = Endpoint::client("0.0.0.0:0".parse()?)?;
        endpoint.set_default_client_config(client_config);
        let connection = endpoint.connect(addr, server_name)?.await?;
        tracing::info!(remote = %addr, "connected to CACI server");
        Ok(Self { connection })
    }

    /// Send a request packet on a new bidi stream and read the response.
    async fn request_async(&self, request_bytes: &[u8]) -> Result<Vec<u8>> {
        let (mut send, mut recv) = self.connection.open_bi().await.map_err(io_err)?;

        send.write_all(request_bytes).await.map_err(io_err)?;
        send.finish().map_err(io_err)?;

        read_response(&mut recv).await
    }

    /// Synchronous wrapper — blocks on the async request using the current
    /// tokio runtime handle.
    fn request(&self, request_bytes: &[u8]) -> Result<Vec<u8>> {
        let handle = Handle::try_current().map_err(|e| {
            StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("ProxyStore must be used within a tokio runtime: {e}"),
            ))
        })?;

        // Use spawn_blocking to avoid blocking the async executor,
        // then await the async request from within that blocking context.
        // Actually, we need the opposite: block_on from a sync context.
        // Since we're called from BlobStore (sync trait), but need async,
        // we can use tokio::task::block_in_place + handle.block_on.
        tokio::task::block_in_place(|| handle.block_on(self.request_async(request_bytes)))
    }

    /// Parse a response into a result indicating success/not-found/error.
    fn parse_response(response: &[u8]) -> Result<Packet<'_>> {
        let (parsed, _) = parse(response).ok_or_else(|| {
            StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "invalid response from server",
            ))
        })?;
        Ok(parsed)
    }
}

impl BlobStore for ProxyStore {
    fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> {
        let pkt = KeyPacket::new(PacketType::Get, *req.key);
        let response = self.request(pkt.as_bytes())?;
        let parsed = Self::parse_response(&response)?;

        match parsed {
            Packet::Ref(r) => {
                // Small data in Direct ref (≤126 bytes)
                let data = ref_direct_data(&r.reference).unwrap_or(&[]);
                Ok(Some(Bytes::from(data.to_vec())))
            }
            Packet::Data(d) => {
                // Larger data in DataPacket (≤4096 bytes)
                Ok(Some(Bytes::from(d.data().to_vec())))
            }
            Packet::TypeOnly(t) if t.typ.get() == PacketType::NotFound as u16 => Ok(None),
            Packet::Err(_) => Ok(None),
            _ => Err(io_err("unexpected response type for Get")),
        }
    }

    fn has(&self, req: &HasRequest) -> Result<bool> {
        let pkt = KeyPacket::new(PacketType::Has, *req.key);
        let response = self.request(pkt.as_bytes())?;
        let parsed = Self::parse_response(&response)?;

        match parsed {
            Packet::TypeOnly(t) if t.typ.get() == PacketType::Ok as u16 => Ok(true),
            Packet::TypeOnly(t) if t.typ.get() == PacketType::NotFound as u16 => Ok(false),
            _ => Ok(false),
        }
    }

    fn put(&self, req: &PutRequest) -> Result<()> {
        // Choose the most efficient packet format for the data size
        let request_bytes = if req.data.len() <= REF_DIRECT_MAX_DATA {
            // Small: fits in a 128-byte Direct ref
            let reference = ref_direct(req.data);
            KeyRefPacket::new(PacketType::Put, *req.key, reference)
                .as_bytes()
                .to_vec()
        } else if req.data.len() <= DATA_BUF_MAX {
            // Medium: fits in a DataPacket (up to 4096 bytes)
            KeyDataPacket::new(PacketType::PutData, *req.key, req.data)
                .wire_bytes()
                .to_vec()
        } else {
            // Too large for inline — the caller should be using chunking
            return Err(StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "blob too large for proxy inline transfer ({} bytes, max {}). \
                     Use chunking to split large blobs.",
                    req.data.len(),
                    DATA_BUF_MAX
                ),
            )));
        };

        let response = self.request(&request_bytes)?;
        let parsed = Self::parse_response(&response)?;

        match parsed {
            Packet::TypeOnly(t) if t.typ.get() == PacketType::Ok as u16 => Ok(()),
            Packet::Err(e) => Err(StoreError::Io(std::io::Error::new(
                std::io::ErrorKind::Other,
                format!("server error code {}", e.code),
            ))),
            _ => Err(io_err("unexpected response type for Put")),
        }
    }

    fn delete(&self, req: &DeleteRequest) -> Result<bool> {
        let pkt = KeyPacket::new(PacketType::Delete, *req.key);
        let response = self.request(pkt.as_bytes())?;
        let parsed = Self::parse_response(&response)?;

        match parsed {
            Packet::TypeOnly(t) if t.typ.get() == PacketType::Ok as u16 => Ok(true),
            Packet::TypeOnly(t) if t.typ.get() == PacketType::NotFound as u16 => Ok(false),
            _ => Ok(false),
        }
    }
}

/// Read a full CACI response from a QUIC recv stream.
async fn read_response(recv: &mut quinn::RecvStream) -> Result<Vec<u8>> {
    let mut type_buf = [0u8; 2];
    recv.read_exact(&mut type_buf).await.map_err(io_err)?;

    let pkt_type = PacketType::from_le_bytes(&type_buf).ok_or_else(|| {
        StoreError::Io(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "unknown response packet type",
        ))
    })?;

    let header_size = caci_protocol::packet_header_size(pkt_type);
    let max_size = caci_protocol::packet_max_size(pkt_type);

    let mut buf = vec![0u8; max_size];
    buf[0..2].copy_from_slice(&type_buf);

    if header_size > 2 {
        recv.read_exact(&mut buf[2..header_size])
            .await
            .map_err(io_err)?;
    }

    // For variable-size packets, read the data portion
    let wire_size = match pkt_type {
        PacketType::DataBuf | PacketType::StoreData => {
            let data_len = u32::from_le_bytes(buf[2..6].try_into().unwrap()) as usize;
            let wire = 6 + data_len;
            if wire > header_size {
                recv.read_exact(&mut buf[header_size..wire])
                    .await
                    .map_err(io_err)?;
            }
            wire
        }
        _ => header_size,
    };

    Ok(buf[..wire_size].to_vec())
}

/// Create a client config that trusts a specific server certificate (for dev/testing).
pub fn dev_client_config(server_cert_der: &[u8]) -> anyhow::Result<ClientConfig> {
    let mut root_store = rustls::RootCertStore::empty();
    root_store.add(server_cert_der.to_vec().into())?;

    let mut client_crypto = rustls::ClientConfig::builder()
        .with_root_certificates(root_store)
        .with_no_client_auth();
    client_crypto.alpn_protocols = vec![b"caci/1".to_vec()];

    let client_config = ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(client_crypto)?,
    ));

    Ok(client_config)
}

fn io_err<E: std::fmt::Display>(e: E) -> StoreError {
    StoreError::Io(std::io::Error::new(
        std::io::ErrorKind::Other,
        e.to_string(),
    ))
}
