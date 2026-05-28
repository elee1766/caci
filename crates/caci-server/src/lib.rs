//! CACI Server — serves a BlobStore over QUIC using the CACI protocol.
//!
//! Each client request arrives on a new bidirectional QUIC stream (Mode 2).
//! The server reads the request packet, dispatches to the underlying store,
//! and writes the response packet back on the same stream.

use std::net::SocketAddr;
use std::sync::Arc;

use quinn::{Endpoint, ServerConfig};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use caci_protocol::{
    DataPacket, ErrPacket, KeyPacket, KeyRefPacket, Packet, PacketType, RefPacket, TypeOnly,
    WirePacket, parse, ref_direct, ref_direct_data, DATA_BUF_MAX,
};
use caci_store::{BlobStore, Key};
use caci_store::{GetRequest, HasRequest, PutRequest, DeleteRequest, StoreRequest};

/// Run the CACI server on the given address.
/// Blocks (async) until the server is shut down.
pub async fn serve(
    store: Arc<dyn BlobStore + Send + Sync>,
    addr: SocketAddr,
    server_config: ServerConfig,
) -> anyhow::Result<()> {
    let endpoint = Endpoint::server(server_config, addr)?;
    tracing::info!("CACI server listening on {addr}");

    while let Some(incoming) = endpoint.accept().await {
        let store = store.clone();
        tokio::spawn(async move {
            match incoming.await {
                Ok(conn) => {
                    tracing::debug!(remote = %conn.remote_address(), "client connected");
                    if let Err(e) = handle_connection(store, conn).await {
                        tracing::warn!("connection error: {e}");
                    }
                }
                Err(e) => tracing::warn!("accept error: {e}"),
            }
        });
    }

    Ok(())
}

/// Handle a single QUIC connection. Public for integration testing.
pub async fn handle_connection_pub(
    store: Arc<dyn BlobStore + Send + Sync>,
    conn: quinn::Connection,
) -> anyhow::Result<()> {
    handle_connection(store, conn).await
}

async fn handle_connection(
    store: Arc<dyn BlobStore + Send + Sync>,
    conn: quinn::Connection,
) -> anyhow::Result<()> {
    loop {
        let (send, recv) = match conn.accept_bi().await {
            Ok(s) => s,
            Err(quinn::ConnectionError::ApplicationClosed(_)) => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let store = store.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_stream(store, send, recv).await {
                tracing::debug!("stream error: {e}");
            }
        });
    }
}

async fn handle_stream(
    store: Arc<dyn BlobStore + Send + Sync>,
    mut send: quinn::SendStream,
    mut recv: quinn::RecvStream,
) -> anyhow::Result<()> {
    // Read the request packet. First read 2 bytes (packet type), then the rest.
    let mut type_buf = [0u8; 2];
    recv.read_exact(&mut type_buf).await?;

    let pkt_type = PacketType::from_le_bytes(&type_buf)
        .ok_or_else(|| anyhow::anyhow!("unknown packet type"))?;

    let header_size = caci_protocol::packet_header_size(pkt_type);
    let max_size = caci_protocol::packet_max_size(pkt_type);

    // Read the full packet
    let mut pkt_buf = vec![0u8; max_size];
    pkt_buf[0..2].copy_from_slice(&type_buf);
    recv.read_exact(&mut pkt_buf[2..header_size]).await?;

    // For variable-size packets, read the data portion
    let wire_size = match pkt_type {
        PacketType::StoreData | PacketType::DataBuf => {
            let data_len = u32::from_le_bytes(pkt_buf[2..6].try_into()?) as usize;
            let wire = 6 + data_len;
            if data_len > 0 && wire > header_size {
                recv.read_exact(&mut pkt_buf[header_size..wire]).await?;
            }
            wire
        }
        PacketType::PutData => {
            let data_len = u32::from_le_bytes(pkt_buf[34..38].try_into()?) as usize;
            let wire = 38 + data_len;
            if data_len > 0 && wire > header_size {
                recv.read_exact(&mut pkt_buf[header_size..wire]).await?;
            }
            wire
        }
        _ => header_size,
    };

    let (packet, _) = parse(&pkt_buf[..wire_size])
        .ok_or_else(|| anyhow::anyhow!("failed to parse packet"))?;

    let response = dispatch(&store, &packet, &mut recv).await?;
    send.write_all(&response).await?;
    send.finish()?;

    Ok(())
}

async fn dispatch(
    store: &Arc<dyn BlobStore + Send + Sync>,
    packet: &Packet<'_>,
    recv: &mut quinn::RecvStream,
) -> anyhow::Result<Vec<u8>> {
    match packet {
        Packet::Key(pkt) => {
            let pkt_type = match PacketType::from_u16(pkt.typ.get()) {
                Some(t) => t,
                None => return Ok(err_response(1)),
            };
            match pkt_type {
                PacketType::Get => handle_get(store, &pkt.key),
                PacketType::Has => handle_has(store, &pkt.key),
                PacketType::Delete => handle_delete(store, &pkt.key),
                _ => Ok(err_response(1)),
            }
        }
        Packet::Ref(pkt) => {
            // Store: data in the ref (Direct ref)
            let data = ref_direct_data(&pkt.reference).unwrap_or(&[]);
            handle_store(store, data)
        }
        Packet::KeyRef(pkt) => {
            // Put: key + data in the ref (Direct ref)
            let data = ref_direct_data(&pkt.reference).unwrap_or(&[]);
            handle_put(store, &pkt.key, data)
        }
        Packet::Data(pkt) => {
            // StoreData: inline data
            handle_store(store, pkt.data())
        }
        Packet::KeyData(pkt) => {
            // PutData: key + inline data
            handle_put(store, &pkt.key, pkt.data())
        }
        _ => Ok(err_response(1)),
    }
}

fn handle_get(store: &dyn BlobStore, key: &Key) -> anyhow::Result<Vec<u8>> {
    match store.get(&GetRequest::new(key))? {
        Some(data) => {
            if data.len() <= caci_protocol::REF_DIRECT_MAX_DATA {
                // Fits in a Direct ref
                let reference = ref_direct(&data);
                let pkt = RefPacket::new(PacketType::Data, reference);
                Ok(pkt.as_bytes().to_vec())
            } else if data.len() <= DATA_BUF_MAX {
                // Fits in a DataPacket
                let pkt = DataPacket::new(PacketType::DataBuf, &data);
                Ok(pkt.wire_bytes().to_vec())
            } else {
                // Too large for inline — send error for now
                // (future: stream ref)
                Ok(err_response(2))
            }
        }
        None => Ok(TypeOnly::new(PacketType::NotFound).as_bytes().to_vec()),
    }
}

fn handle_has(store: &dyn BlobStore, key: &Key) -> anyhow::Result<Vec<u8>> {
    if store.has(&HasRequest::new(key))? {
        Ok(TypeOnly::new(PacketType::Ok).as_bytes().to_vec())
    } else {
        Ok(TypeOnly::new(PacketType::NotFound).as_bytes().to_vec())
    }
}

fn handle_put(store: &dyn BlobStore, key: &Key, data: &[u8]) -> anyhow::Result<Vec<u8>> {
    // Dedup check
    if store.has(&HasRequest::new(key))? {
        return Ok(TypeOnly::new(PacketType::Ok).as_bytes().to_vec());
    }
    store.put(&PutRequest::new(key, data))?;
    Ok(TypeOnly::new(PacketType::Ok).as_bytes().to_vec())
}

fn handle_store(store: &dyn BlobStore, data: &[u8]) -> anyhow::Result<Vec<u8>> {
    let key = store.store(&StoreRequest::new(data))?;
    // Return the key as inline data
    let reference = ref_direct(&key);
    let pkt = RefPacket::new(PacketType::Data, reference);
    Ok(pkt.as_bytes().to_vec())
}

fn handle_delete(store: &dyn BlobStore, key: &Key) -> anyhow::Result<Vec<u8>> {
    if store.delete(&DeleteRequest::new(key))? {
        Ok(TypeOnly::new(PacketType::Ok).as_bytes().to_vec())
    } else {
        Ok(TypeOnly::new(PacketType::NotFound).as_bytes().to_vec())
    }
}

fn err_response(code: u8) -> Vec<u8> {
    ErrPacket::new(code).as_bytes().to_vec()
}

/// Generate a self-signed certificate for testing/development.
pub fn dev_server_config() -> anyhow::Result<(ServerConfig, Vec<u8>)> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let cert_der = cert.cert.der().clone();
    let key_der = rustls::pki_types::PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der());

    let mut server_crypto = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(
            vec![cert_der.clone().into()],
            key_der.into(),
        )?;
    server_crypto.alpn_protocols = vec![b"caci/1".to_vec()];

    let server_config = ServerConfig::with_crypto(Arc::new(
        quinn::crypto::rustls::QuicServerConfig::try_from(server_crypto)?,
    ));

    Ok((server_config, cert_der.to_vec()))
}
