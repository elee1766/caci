//! QUIC transport framing for the CACI protocol.

use core::mem::size_of;

use bytemuck::{Pod, Zeroable, bytes_of, try_from_bytes};

use crate::packet::{Le32, Packet, parse};

// ---------------------------------------------------------------------------
// Mode 1: Shared command stream
// ---------------------------------------------------------------------------

/// Frame header for Mode 1 (shared command stream).
#[repr(C, packed)]
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
pub struct CommandFrame {
    pub request_id: Le32,
}

impl CommandFrame {
    pub const SIZE: usize = size_of::<Self>();

    pub const fn new(request_id: u32) -> Self {
        Self {
            request_id: Le32::new(request_id),
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        bytes_of(self)
    }

    pub fn from_bytes(buf: &[u8]) -> Option<&Self> {
        if buf.len() < Self::SIZE {
            return None;
        }
        try_from_bytes(&buf[..Self::SIZE]).ok()
    }

    pub fn request_id(&self) -> u32 {
        self.request_id.get()
    }
}

/// Parse a Mode 1 framed packet from a buffer.
pub fn parse_command_frame(buf: &[u8]) -> Option<(u32, Packet<'_>, usize)> {
    if buf.len() < CommandFrame::SIZE + 2 {
        return None;
    }
    let hdr = CommandFrame::from_bytes(buf)?;
    let pkt_buf = &buf[CommandFrame::SIZE..];
    let (pkt, pkt_size) = parse(pkt_buf)?;
    Some((hdr.request_id(), pkt, CommandFrame::SIZE + pkt_size))
}

// ---------------------------------------------------------------------------
// Mode 2: Stream-per-request
// ---------------------------------------------------------------------------

/// Parse a Mode 2 packet from a per-request bidi stream.
pub fn parse_stream_packet(buf: &[u8]) -> Option<(Packet<'_>, usize)> {
    parse(buf)
}

// ---------------------------------------------------------------------------
// Data streams
// ---------------------------------------------------------------------------

/// Header written at the start of every data stream.
#[repr(C, packed)]
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
pub struct DataStreamHeader {
    pub ref_id_le: [u8; 8],
}

impl DataStreamHeader {
    pub const SIZE: usize = size_of::<Self>();

    pub const fn new(ref_id: u64) -> Self {
        Self {
            ref_id_le: ref_id.to_le_bytes(),
        }
    }

    pub fn as_bytes(&self) -> &[u8] {
        bytes_of(self)
    }

    pub fn from_bytes(buf: &[u8]) -> Option<&Self> {
        if buf.len() < Self::SIZE {
            return None;
        }
        try_from_bytes(&buf[..Self::SIZE]).ok()
    }

    pub fn ref_id(&self) -> u64 {
        u64::from_le_bytes(self.ref_id_le)
    }
}
