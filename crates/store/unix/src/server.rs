//! Unix socket server — serves a BlobStore over a Unix domain socket,
//! passing blob file descriptors via SCM_RIGHTS for zero-copy reads.

use std::io::{self, Read, Write};
use std::os::unix::io::{AsRawFd, IntoRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use caci_protocol::{
    KeyPacket, PacketType, RefPacket, TypeOnly, ErrPacket, WirePacket,
    ref_direct, DATA_BUF_MAX, DataPacket,
};
use caci_store::{BlobStore, BlobStorePath, Key};
use caci_store::{GetRequest, HasRequest, PutRequest, DeleteRequest};

/// A server that wraps a BlobStore and serves it over a Unix domain socket.
/// When the backing store supports `BlobStorePath`, blob file descriptors
/// are passed via SCM_RIGHTS for zero-copy reads.
pub struct UnixServer {
    store: Arc<dyn BlobStore + Send + Sync>,
    path_store: Option<Arc<dyn BlobStorePath + Send + Sync>>,
    socket_path: PathBuf,
}

impl UnixServer {
    pub fn new(
        store: Arc<dyn BlobStore + Send + Sync>,
        path_store: Option<Arc<dyn BlobStorePath + Send + Sync>>,
        socket_path: impl Into<PathBuf>,
    ) -> Self {
        Self {
            store,
            path_store,
            socket_path: socket_path.into(),
        }
    }

    /// Run the server, blocking until stopped.
    pub fn run(&self) -> io::Result<()> {
        // Remove stale socket
        let _ = std::fs::remove_file(&self.socket_path);

        let listener = UnixListener::bind(&self.socket_path)?;
        tracing::info!("Unix socket server listening at {:?}", self.socket_path);

        for stream in listener.incoming() {
            match stream {
                Ok(stream) => {
                    let store = self.store.clone();
                    let path_store = self.path_store.clone();
                    std::thread::spawn(move || {
                        if let Err(e) = handle_connection(store, path_store, stream) {
                            tracing::debug!("connection error: {e}");
                        }
                    });
                }
                Err(e) => tracing::warn!("accept error: {e}"),
            }
        }

        Ok(())
    }

    /// Get the socket path.
    pub fn socket_path(&self) -> &Path {
        &self.socket_path
    }
}

impl Drop for UnixServer {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

fn handle_connection(
    store: Arc<dyn BlobStore + Send + Sync>,
    path_store: Option<Arc<dyn BlobStorePath + Send + Sync>>,
    mut stream: UnixStream,
) -> io::Result<()> {
    loop {
        // Read packet type (2 bytes)
        let mut type_buf = [0u8; 2];
        match stream.read_exact(&mut type_buf) {
            Ok(()) => {}
            Err(e) if e.kind() == io::ErrorKind::UnexpectedEof => return Ok(()),
            Err(e) => return Err(e),
        }

        let pkt_type = match PacketType::from_le_bytes(&type_buf) {
            Some(t) => t,
            None => return Err(io::Error::new(io::ErrorKind::InvalidData, "unknown packet type")),
        };

        // Read rest of packet
        let header_size = caci_protocol::packet_header_size(pkt_type);
        let max_size = caci_protocol::packet_max_size(pkt_type);
        let mut pkt_buf = vec![0u8; max_size];
        pkt_buf[0..2].copy_from_slice(&type_buf);
        if header_size > 2 {
            stream.read_exact(&mut pkt_buf[2..header_size])?;
        }

        // For variable-size packets, read data portion
        match pkt_type {
            PacketType::PutData => {
                let data_len = u32::from_le_bytes(pkt_buf[34..38].try_into().unwrap()) as usize;
                if data_len > 0 {
                    let wire = 38 + data_len;
                    stream.read_exact(&mut pkt_buf[38..wire])?;
                }
            }
            PacketType::StoreData | PacketType::DataBuf => {
                let data_len = u32::from_le_bytes(pkt_buf[2..6].try_into().unwrap()) as usize;
                if data_len > 0 {
                    let wire = 6 + data_len;
                    stream.read_exact(&mut pkt_buf[6..wire])?;
                }
            }
            _ => {}
        }

        let response = dispatch(&store, &path_store, pkt_type, &pkt_buf, &stream)?;

        // Send response (may include fd via SCM_RIGHTS)
        match response {
            Response::Data(bytes) => {
                stream.write_all(&bytes)?;
            }
            Response::WithFd(bytes, fd) => {
                send_with_fd(&stream, &bytes, fd.as_raw_fd())?;
                // fd (OwnedFd) is dropped here, which closes it safely
            }
        }
    }
}

enum Response {
    /// Regular data response.
    Data(Vec<u8>),
    /// Response with an fd passed via SCM_RIGHTS.
    /// The OwnedFd is closed automatically after sending.
    WithFd(Vec<u8>, OwnedFd),
}

fn dispatch(
    store: &Arc<dyn BlobStore + Send + Sync>,
    path_store: &Option<Arc<dyn BlobStorePath + Send + Sync>>,
    pkt_type: PacketType,
    pkt_buf: &[u8],
    _stream: &UnixStream,
) -> io::Result<Response> {
    match pkt_type {
        PacketType::Get => {
            let pkt = KeyPacket::from_bytes(pkt_buf)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad Get packet"))?;

            // Try to send fd directly via SCM_RIGHTS (zero-copy path)
            if let Some(ps) = path_store {
                if let Some(path) = ps.blob_path(&pkt.key) {
                    let file = std::fs::File::open(&path)?;
                    let size = file.metadata()?.len();
                    let fd_marker = make_fd_response(&pkt.key, size);
                    // File converts to OwnedFd — sendmsg borrows it, then Drop closes it
                    return Ok(Response::WithFd(fd_marker, OwnedFd::from(file)));
                }
            }

            // Fallback: send data inline
            match store.get(&GetRequest::new(&pkt.key)) {
                Ok(Some(data)) => {
                    if data.len() <= caci_protocol::REF_DIRECT_MAX_DATA {
                        let reference = ref_direct(&data);
                        let resp = RefPacket::new(PacketType::Data, reference);
                        Ok(Response::Data(resp.as_bytes().to_vec()))
                    } else if data.len() <= DATA_BUF_MAX {
                        let resp = DataPacket::new(PacketType::DataBuf, &data);
                        Ok(Response::Data(resp.wire_bytes().to_vec()))
                    } else {
                        Ok(Response::Data(ErrPacket::new(2).as_bytes().to_vec()))
                    }
                }
                Ok(None) => Ok(Response::Data(TypeOnly::new(PacketType::NotFound).as_bytes().to_vec())),
                Err(_) => Ok(Response::Data(ErrPacket::new(1).as_bytes().to_vec())),
            }
        }
        PacketType::Has => {
            let pkt = KeyPacket::from_bytes(pkt_buf)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad Has packet"))?;
            let resp = match store.has(&HasRequest::new(&pkt.key)) {
                Ok(true) => TypeOnly::new(PacketType::Ok),
                _ => TypeOnly::new(PacketType::NotFound),
            };
            Ok(Response::Data(resp.as_bytes().to_vec()))
        }
        PacketType::Delete => {
            let pkt = KeyPacket::from_bytes(pkt_buf)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad Delete packet"))?;
            let resp = match store.delete(&DeleteRequest::new(&pkt.key)) {
                Ok(true) => TypeOnly::new(PacketType::Ok),
                _ => TypeOnly::new(PacketType::NotFound),
            };
            Ok(Response::Data(resp.as_bytes().to_vec()))
        }
        PacketType::Put => {
            let pkt = caci_protocol::KeyRefPacket::from_bytes(pkt_buf)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad Put packet"))?;
            let data = caci_protocol::ref_direct_data(&pkt.reference).unwrap_or(&[]);
            if store.has(&HasRequest::new(&pkt.key)).unwrap_or(false) {
                return Ok(Response::Data(TypeOnly::new(PacketType::Ok).as_bytes().to_vec()));
            }
            match store.put(&PutRequest::new(&pkt.key, data)) {
                Ok(()) => Ok(Response::Data(TypeOnly::new(PacketType::Ok).as_bytes().to_vec())),
                Err(_) => Ok(Response::Data(ErrPacket::new(1).as_bytes().to_vec())),
            }
        }
        PacketType::PutData => {
            let pkt = caci_protocol::KeyDataPacket::from_bytes(pkt_buf)
                .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "bad PutData packet"))?;
            if store.has(&HasRequest::new(&pkt.key)).unwrap_or(false) {
                return Ok(Response::Data(TypeOnly::new(PacketType::Ok).as_bytes().to_vec()));
            }
            match store.put(&PutRequest::new(&pkt.key, pkt.data())) {
                Ok(()) => Ok(Response::Data(TypeOnly::new(PacketType::Ok).as_bytes().to_vec())),
                Err(_) => Ok(Response::Data(ErrPacket::new(1).as_bytes().to_vec())),
            }
        }
        _ => Ok(Response::Data(ErrPacket::new(0xFF).as_bytes().to_vec())),
    }
}

/// Create a marker response indicating "fd follows via SCM_RIGHTS".
/// We use a special convention: TypeOnly(Ok) followed by 8 bytes of size LE.
/// The client knows to expect an fd via ancillary data.
fn make_fd_response(key: &Key, size: u64) -> Vec<u8> {
    // Use a DataBuf packet type with a special marker:
    // [TypeOnly(Ok)] [8 bytes size LE] = 10 bytes total
    let mut buf = Vec::with_capacity(10);
    buf.extend_from_slice(TypeOnly::new(PacketType::Ok).as_bytes());
    buf.extend_from_slice(&size.to_le_bytes());
    buf
}

/// Send data with an fd via SCM_RIGHTS using raw libc.
fn send_with_fd(stream: &UnixStream, data: &[u8], fd: RawFd) -> io::Result<()> {
    let iov = libc::iovec {
        iov_base: data.as_ptr() as *mut _,
        iov_len: data.len(),
    };

    // Build cmsg buffer for SCM_RIGHTS
    let cmsg_space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<RawFd>() as u32) } as usize;
    let mut cmsg_buf = vec![0u8; cmsg_space];

    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &iov as *const _ as *mut _;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.as_mut_ptr() as *mut _;
    msg.msg_controllen = cmsg_space as _;

    let cmsg = unsafe { libc::CMSG_FIRSTHDR(&msg) };
    if cmsg.is_null() {
        return Err(io::Error::new(io::ErrorKind::Other, "CMSG_FIRSTHDR returned null"));
    }
    unsafe {
        (*cmsg).cmsg_level = libc::SOL_SOCKET;
        (*cmsg).cmsg_type = libc::SCM_RIGHTS;
        (*cmsg).cmsg_len = libc::CMSG_LEN(std::mem::size_of::<RawFd>() as u32) as _;
        std::ptr::copy_nonoverlapping(
            &fd as *const RawFd as *const u8,
            libc::CMSG_DATA(cmsg),
            std::mem::size_of::<RawFd>(),
        );
    }

    let ret = unsafe { libc::sendmsg(stream.as_raw_fd(), &msg, 0) };
    if ret < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    // Integration tests are in client.rs
}
