//! Unix socket client — BlobStore that connects to a UnixServer.
//! Receives blob file descriptors via SCM_RIGHTS for zero-copy reads.

use std::io::{self, Read, Write};
use std::os::unix::io::{FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use caci_store::Mutex;

use caci_protocol::{
    DataPacket, KeyDataPacket, KeyPacket, KeyRefPacket, Packet, PacketType, RefPacket,
    WirePacket, parse, ref_direct, ref_direct_data, DATA_BUF_MAX, REF_DIRECT_MAX_DATA,
};
use caci_store::{BlobStore, Bytes, BlobStorePath, Key, Result, StoreError, hash};
use caci_store::{GetRequest, HasRequest, PutRequest, DeleteRequest};

/// A BlobStore that connects to a local Unix socket server.
/// Supports receiving blob fds via SCM_RIGHTS for zero-copy passthrough.
pub struct UnixClient {
    stream: Mutex<UnixStream>,
    socket_path: PathBuf,
}

impl UnixClient {
    /// Connect to a Unix socket server.
    pub fn connect(socket_path: impl AsRef<Path>) -> io::Result<Self> {
        let path = socket_path.as_ref().to_path_buf();
        let stream = UnixStream::connect(&path)?;
        tracing::info!("connected to Unix socket server at {:?}", path);
        Ok(Self {
            stream: Mutex::new(stream),
            socket_path: path,
        })
    }

    /// Send a request and read the response.
    fn request(&self, request_bytes: &[u8]) -> Result<Vec<u8>> {
        let mut stream = self.stream.lock();
        stream.write_all(request_bytes).map_err(io_err)?;

        // Read response
        read_response(&mut *stream)
    }

    /// Send a Get request and try to receive an fd via SCM_RIGHTS.
    /// Returns either the data or an fd for zero-copy access.
    fn get_with_fd(&self, key: &Key) -> Result<GetResult> {
        let pkt = KeyPacket::new(PacketType::Get, *key);
        let mut stream = self.stream.lock();
        stream.write_all(pkt.as_bytes()).map_err(io_err)?;

        // Try to receive with ancillary data (fd)
        match recv_with_fd(&mut *stream) {
            Ok(RecvResult::WithFd(header, raw_fd)) => {
                // header is [TypeOnly(Ok)][8 bytes size LE]
                if header.len() >= 10 {
                    let size = u64::from_le_bytes(header[2..10].try_into().unwrap());
                    // SAFETY: the fd was just received via SCM_RIGHTS and is valid.
                    // We take ownership — OwnedFd will close it on drop.
                    let owned = unsafe { OwnedFd::from_raw_fd(raw_fd) };
                    Ok(GetResult::Fd(owned, size))
                } else {
                    // Fallback: parse as normal response
                    Ok(GetResult::Data(parse_get_response(&header)?))
                }
            }
            Ok(RecvResult::DataOnly(data)) => {
                Ok(GetResult::Data(parse_get_response(&data)?))
            }
            Err(e) => Err(io_err(e)),
        }
    }
}

/// Result of a Get operation — either inline data or an fd.
pub enum GetResult {
    Data(Option<Vec<u8>>),
    /// An owned fd received via SCM_RIGHTS + the file size.
    /// This fd can be passed directly to FUSE passthrough for zero-copy reads.
    /// The fd refers to the same kernel file description as the server's blob file —
    /// reads go through the shared page cache with zero protocol overhead.
    Fd(OwnedFd, u64),
}

impl BlobStore for UnixClient {
    fn get(&self, req: &GetRequest) -> Result<Option<Bytes>> {
        match self.get_with_fd(req.key)? {
            GetResult::Data(d) => Ok(d.map(Bytes::from)),
            GetResult::Fd(fd, size) => {
                // Read from the owned fd
                let mut file = std::fs::File::from(fd);
                let mut buf = vec![0u8; size as usize];
                file.read_exact(&mut buf).map_err(io_err)?;
                Ok(Some(Bytes::from(buf)))
            }
        }
    }

    fn has(&self, req: &HasRequest) -> Result<bool> {
        let pkt = KeyPacket::new(PacketType::Has, *req.key);
        let response = self.request(pkt.as_bytes())?;
        let (parsed, _) = parse(&response).ok_or_else(|| io_err("invalid response"))?;
        match parsed {
            Packet::TypeOnly(t) if t.typ.get() == PacketType::Ok as u16 => Ok(true),
            _ => Ok(false),
        }
    }

    fn put(&self, req: &PutRequest) -> Result<()> {
        let request_bytes = if req.data.len() <= REF_DIRECT_MAX_DATA {
            let reference = ref_direct(req.data);
            KeyRefPacket::new(PacketType::Put, *req.key, reference)
                .as_bytes()
                .to_vec()
        } else if req.data.len() <= DATA_BUF_MAX {
            KeyDataPacket::new(PacketType::PutData, *req.key, req.data)
                .wire_bytes()
                .to_vec()
        } else {
            return Err(StoreError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "blob too large for inline transfer",
            )));
        };

        let response = self.request(&request_bytes)?;
        let (parsed, _) = parse(&response).ok_or_else(|| io_err("invalid response"))?;
        match parsed {
            Packet::TypeOnly(t) if t.typ.get() == PacketType::Ok as u16 => Ok(()),
            _ => Err(io_err("put failed")),
        }
    }

    fn delete(&self, req: &DeleteRequest) -> Result<bool> {
        let pkt = KeyPacket::new(PacketType::Delete, *req.key);
        let response = self.request(pkt.as_bytes())?;
        let (parsed, _) = parse(&response).ok_or_else(|| io_err("invalid response"))?;
        match parsed {
            Packet::TypeOnly(t) if t.typ.get() == PacketType::Ok as u16 => Ok(true),
            _ => Ok(false),
        }
    }
}

/// BlobStoreFd — returns an fd received via SCM_RIGHTS from the server.
/// This fd can be passed directly to FUSE passthrough: the kernel reads
/// from the shared page cache with zero copies through userspace.
impl caci_store::BlobStoreFd for UnixClient {
    fn blob_fd(&self, key: &Key) -> Option<(OwnedFd, u64)> {
        match self.get_with_fd(key).ok()? {
            GetResult::Fd(owned_fd, size) => Some((owned_fd, size)),
            GetResult::Data(_) => None,
        }
    }
}

fn read_response(stream: &mut UnixStream) -> Result<Vec<u8>> {
    let mut type_buf = [0u8; 2];
    stream.read_exact(&mut type_buf).map_err(io_err)?;

    let pkt_type = PacketType::from_le_bytes(&type_buf)
        .ok_or_else(|| io_err("unknown response type"))?;

    let header_size = caci_protocol::packet_header_size(pkt_type);
    let max_size = caci_protocol::packet_max_size(pkt_type);

    let mut buf = vec![0u8; max_size];
    buf[0..2].copy_from_slice(&type_buf);
    if header_size > 2 {
        stream.read_exact(&mut buf[2..header_size]).map_err(io_err)?;
    }

    let wire_size = match pkt_type {
        PacketType::DataBuf | PacketType::StoreData => {
            let data_len = u32::from_le_bytes(buf[2..6].try_into().unwrap()) as usize;
            let wire = 6 + data_len;
            if wire > header_size {
                stream.read_exact(&mut buf[header_size..wire]).map_err(io_err)?;
            }
            wire
        }
        _ => header_size,
    };

    Ok(buf[..wire_size].to_vec())
}

fn parse_get_response(response: &[u8]) -> Result<Option<Vec<u8>>> {
    let (parsed, _) = parse(response).ok_or_else(|| io_err("invalid response"))?;
    match parsed {
        Packet::Ref(r) => {
            let data = ref_direct_data(&r.reference).unwrap_or(&[]);
            Ok(Some(data.to_vec()))
        }
        Packet::Data(d) => Ok(Some(d.data().to_vec())),
        Packet::TypeOnly(t) if t.typ.get() == PacketType::NotFound as u16 => Ok(None),
        _ => Ok(None),
    }
}

enum RecvResult {
    WithFd(Vec<u8>, RawFd),
    DataOnly(Vec<u8>),
}

fn recv_with_fd(stream: &mut UnixStream) -> io::Result<RecvResult> {
    use std::os::unix::io::AsRawFd;

    let mut buf = [0u8; 4096];
    let mut iov = libc::iovec {
        iov_base: buf.as_mut_ptr() as *mut _,
        iov_len: buf.len(),
    };

    let cmsg_space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) } as usize;
    let mut cmsg_buf = vec![0u8; cmsg_space];

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov as *mut _;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.as_mut_ptr() as *mut _;
    msg.msg_controllen = cmsg_space as _;

    let size = unsafe { libc::recvmsg(stream.as_raw_fd(), &mut msg, 0) };
    if size < 0 {
        return Err(io::Error::last_os_error());
    }
    if size == 0 {
        return Err(io::Error::new(io::ErrorKind::UnexpectedEof, "connection closed"));
    }

    let mut received_fd: Option<RawFd> = None;
    let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(&msg) };
    while !cmsg.is_null() {
        unsafe {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let mut fd: RawFd = 0;
                std::ptr::copy_nonoverlapping(
                    libc::CMSG_DATA(cmsg),
                    &mut fd as *mut RawFd as *mut u8,
                    std::mem::size_of::<RawFd>(),
                );
                received_fd = Some(fd);
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }

    let data = buf[..size as usize].to_vec();
    match received_fd {
        Some(fd) => Ok(RecvResult::WithFd(data, fd)),
        None => Ok(RecvResult::DataOnly(data)),
    }
}

fn io_err<E: std::fmt::Display>(e: E) -> StoreError {
    StoreError::Io(io::Error::new(io::ErrorKind::Other, e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::UnixServer;
    use caci_store_file::FileStore;
    use std::sync::Arc;

    type E = Box<dyn std::error::Error>;

    fn temp_store() -> std::result::Result<(FileStore, PathBuf), E> {
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let dir = PathBuf::from("/tmp/opencode/caci_test_unix")
            .join(format!("{}_{}", std::process::id(), id));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).ok();
        }
        let store = FileStore::new(dir.join("blobs"))?;
        Ok((store, dir))
    }

    #[test]
    fn put_and_get_via_unix_socket() -> std::result::Result<(), E> {
        let (store, dir) = temp_store()?;
        let socket_path = dir.join("caci.sock");
        let store = Arc::new(store);
        let path_store: Arc<dyn BlobStorePath + Send + Sync> = store.clone();

        // Start server in background thread
        let server = UnixServer::new(
            store.clone(),
            Some(path_store),
            socket_path.clone(),
        );
        let handle = std::thread::spawn(move || server.run());

        // Wait for socket to be ready
        std::thread::sleep(std::time::Duration::from_millis(100));

        // Connect client
        let client = UnixClient::connect(&socket_path)?;

        // Put
        let data = b"hello unix socket";
        let key = hash(data);
        client.put(&PutRequest::new(&key, data))?;

        // Has
        assert!(client.has(&HasRequest::new(&key))?);

        // Get
        let retrieved = client.get(&GetRequest::new(&key))?.unwrap();
        assert_eq!(&retrieved[..], &data[..]);

        // Not found
        let missing = hash(b"nope");
        assert!(!client.has(&HasRequest::new(&missing))?);
        assert!(client.get(&GetRequest::new(&missing))?.is_none());
        Ok(())
    }
}
