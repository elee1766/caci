//! Packet types and wire format for the CACI protocol.
//!
//! All packets are fixed-size (with DataPacket/KeyDataPacket being variable on
//! the wire but fixed in memory). Bytes 0-1 are always the packet type (LE u16).

use alloc::vec::Vec;
use core::mem::size_of;

use bytemuck::{Pod, Zeroable, bytes_of, try_from_bytes, try_from_bytes_mut};

use crate::refs::{Key, Ref128};

/// Maximum inline data for DataPacket / KeyDataPacket.
pub const DATA_BUF_MAX: usize = 4096;

// ---------------------------------------------------------------------------
// Little-endian wire types
// ---------------------------------------------------------------------------

/// Little-endian u32, stored as raw bytes. No alignment requirement.
#[repr(C, packed)]
#[derive(Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
pub struct Le32([u8; 4]);

impl Le32 {
    pub const fn new(v: u32) -> Self {
        Self(v.to_le_bytes())
    }
    pub const fn get(self) -> u32 {
        u32::from_le_bytes(self.0)
    }
}

impl core::fmt::Debug for Le32 {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "{}", self.get())
    }
}

/// Little-endian u16, stored as raw bytes. No alignment requirement.
#[repr(C, packed)]
#[derive(Clone, Copy, PartialEq, Eq, Pod, Zeroable)]
pub struct Le16([u8; 2]);

impl Le16 {
    pub const fn new(v: u16) -> Self {
        Self(v.to_le_bytes())
    }
    pub const fn get(self) -> u16 {
        u16::from_le_bytes(self.0)
    }
}

impl core::fmt::Debug for Le16 {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        write!(f, "0x{:04X}", self.get())
    }
}

// ---------------------------------------------------------------------------
// Packet type discriminant (bytes 0-1 of every packet, LE u16)
// ---------------------------------------------------------------------------

/// Define a `#[repr(u16)]` enum with an auto-generated `from_u16` method.
macro_rules! u16_enum {
    (
        $(#[$meta:meta])*
        $vis:vis enum $Name:ident {
            $(
                $(#[$vmeta:meta])*
                $Variant:ident = $val:expr
            ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[repr(u16)]
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        $vis enum $Name {
            $(
                $(#[$vmeta])*
                $Variant = $val,
            )+
        }

        impl $Name {
            pub fn from_u16(v: u16) -> Option<$Name> {
                match v {
                    $( $val => Some(Self::$Variant), )+
                    _ => None,
                }
            }
        }
    };
}

u16_enum! {
    /// Every packet on the wire starts with these two bytes (LE u16).
    /// High bit (0x8000) distinguishes responses from requests.
    pub enum PacketType {
        // -- Requests: key-only (KeyPacket) --
        Get = 0x0000,
        Has = 0x0001,
        Delete = 0x0002,

        // -- Requests: key + ref (KeyRefPacket) --
        Put = 0x0100,

        // -- Requests: key + data buf (KeyDataPacket) --
        PutData = 0x0101,

        // -- Requests: ref-only (RefPacket) --
        Store = 0x0200,

        // -- Requests: data buf only (DataPacket) --
        StoreData = 0x0201,

        // -- Responses: status (TypeOnly / ErrPacket) --
        Ok = 0x8000,
        NotFound = 0x8001,
        Err = 0x8002,

        // -- Responses: ref (RefPacket) --
        Data = 0x8100,

        // -- Responses: data buf (DataPacket) --
        DataBuf = 0x8101,
    }
}

impl PacketType {
    /// Read the type from the first two bytes of a buffer (little-endian).
    pub fn from_le_bytes(buf: &[u8]) -> Option<PacketType> {
        if buf.len() < 2 {
            return None;
        }
        let v = u16::from_le_bytes([buf[0], buf[1]]);
        Self::from_u16(v)
    }

    /// The LE wire representation.
    pub const fn to_le16(self) -> Le16 {
        Le16::new(self as u16)
    }

    /// Returns true if this is a response type (high bit set).
    pub const fn is_response(self) -> bool {
        (self as u16) & 0x8000 != 0
    }
}

// ---------------------------------------------------------------------------
// WirePacket trait — safe zero-copy via bytemuck
// ---------------------------------------------------------------------------

/// Safe trait for fixed-size wire packets. Provides zero-copy serialization
/// via bytemuck. All implementors must be `#[repr(C, packed)]` and derive
/// `Pod + Zeroable`.
pub trait WirePacket: Pod {
    const SIZE: usize = size_of::<Self>();

    fn as_bytes(&self) -> &[u8] {
        bytes_of(self)
    }

    fn from_bytes(buf: &[u8]) -> Option<&Self> {
        if buf.len() < Self::SIZE {
            return None;
        }
        try_from_bytes(&buf[..Self::SIZE]).ok()
    }

    fn from_bytes_mut(buf: &mut [u8]) -> Option<&mut Self> {
        if buf.len() < Self::SIZE {
            return None;
        }
        try_from_bytes_mut(&mut buf[..Self::SIZE]).ok()
    }

    fn write_to(&self, buf: &mut [u8]) -> Option<usize> {
        if buf.len() < Self::SIZE {
            return None;
        }
        buf[..Self::SIZE].copy_from_slice(self.as_bytes());
        Some(Self::SIZE)
    }

    fn packet_type(&self) -> Option<PacketType> {
        PacketType::from_le_bytes(self.as_bytes())
    }
}

// ---------------------------------------------------------------------------
// Wire struct shapes
// ---------------------------------------------------------------------------

/// Shape: just a u16 type, no payload.
/// Used by: Ok (0x8000), NotFound (0x8001)
#[repr(C, packed)]
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
pub struct TypeOnly {
    pub typ: Le16,
}

impl WirePacket for TypeOnly {}

impl TypeOnly {
    pub const fn new(typ: PacketType) -> Self {
        Self { typ: typ.to_le16() }
    }
}

/// Shape: u16 type + u8 error code.
/// Used by: Err (0x8002)
#[repr(C, packed)]
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
pub struct ErrPacket {
    pub typ: Le16,
    pub code: u8,
}

impl WirePacket for ErrPacket {}

impl ErrPacket {
    pub const fn new(code: u8) -> Self {
        Self {
            typ: PacketType::Err.to_le16(),
            code,
        }
    }
}

/// Shape: u16 type + 32-byte key.
/// Used by: Get (0x0000), Has (0x0001), Delete (0x0002)
#[repr(C, packed)]
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
pub struct KeyPacket {
    pub typ: Le16,
    pub key: Key,
}

impl WirePacket for KeyPacket {}

impl KeyPacket {
    pub const fn new(typ: PacketType, key: Key) -> Self {
        Self {
            typ: typ.to_le16(),
            key,
        }
    }
}

/// Shape: u16 type + 128-byte ref.
/// Used by: Store (0x0200), Data (0x8100)
#[repr(C, packed)]
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
pub struct RefPacket {
    pub typ: Le16,
    pub reference: Ref128,
}

impl WirePacket for RefPacket {}

impl RefPacket {
    pub const fn new(typ: PacketType, reference: Ref128) -> Self {
        Self {
            typ: typ.to_le16(),
            reference,
        }
    }
}

/// Shape: u16 type + 32-byte key + 128-byte ref.
/// Used by: Put (0x0100)
#[repr(C, packed)]
#[derive(Debug, Clone, Copy, Pod, Zeroable)]
pub struct KeyRefPacket {
    pub typ: Le16,
    pub key: Key,
    pub reference: Ref128,
}

impl WirePacket for KeyRefPacket {}

impl KeyRefPacket {
    pub const fn new(typ: PacketType, key: Key, reference: Ref128) -> Self {
        Self {
            typ: typ.to_le16(),
            key,
            reference,
        }
    }
}

/// Shape: u16 type + u32 LE len + up to 4096 bytes of data.
/// Variable wire size: struct is fixed in memory, only `6 + len` bytes on wire.
#[repr(C, packed)]
#[derive(Clone, Copy, Pod, Zeroable)]
pub struct DataPacket {
    pub typ: Le16,
    pub len: Le32,
    pub buf: [u8; DATA_BUF_MAX],
}

impl WirePacket for DataPacket {}

impl DataPacket {
    pub const HEADER_SIZE: usize = 6;
    pub const MAX_SIZE: usize = Self::HEADER_SIZE + DATA_BUF_MAX;
    pub const SIZE: usize = size_of::<Self>();

    pub fn new(typ: PacketType, data: &[u8]) -> Self {
        assert!(
            data.len() <= DATA_BUF_MAX,
            "data exceeds {} bytes",
            DATA_BUF_MAX
        );
        let mut pkt = Self {
            typ: typ.to_le16(),
            len: Le32::new(data.len() as u32),
            buf: [0u8; DATA_BUF_MAX],
        };
        pkt.buf[..data.len()].copy_from_slice(data);
        pkt
    }

    pub fn data_len(&self) -> usize {
        self.len.get() as usize
    }

    pub fn data(&self) -> &[u8] {
        let len = self.data_len().min(DATA_BUF_MAX);
        &self.buf[..len]
    }

    pub fn wire_size(&self) -> usize {
        Self::HEADER_SIZE + self.data_len()
    }

    pub fn wire_bytes(&self) -> Vec<u8> {
        let full = self.as_bytes();
        full[..self.wire_size()].to_vec()
    }
}

impl core::fmt::Debug for DataPacket {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("DataPacket")
            .field("typ", &self.typ)
            .field("len", &self.len)
            .field("data", &self.data())
            .finish()
    }
}

/// Shape: u16 type + 32-byte key + u32 LE len + up to 4096 bytes of data.
/// Used by: PutData (0x0101)
#[repr(C, packed)]
#[derive(Clone, Copy, Pod, Zeroable)]
pub struct KeyDataPacket {
    pub typ: Le16,
    pub key: Key,
    pub len: Le32,
    pub buf: [u8; DATA_BUF_MAX],
}

impl WirePacket for KeyDataPacket {}

impl KeyDataPacket {
    pub const HEADER_SIZE: usize = 38;
    pub const MAX_SIZE: usize = Self::HEADER_SIZE + DATA_BUF_MAX;
    pub const SIZE: usize = size_of::<Self>();

    pub fn new(typ: PacketType, key: Key, data: &[u8]) -> Self {
        assert!(
            data.len() <= DATA_BUF_MAX,
            "data exceeds {} bytes",
            DATA_BUF_MAX
        );
        let mut pkt = Self {
            typ: typ.to_le16(),
            key,
            len: Le32::new(data.len() as u32),
            buf: [0u8; DATA_BUF_MAX],
        };
        pkt.buf[..data.len()].copy_from_slice(data);
        pkt
    }

    pub fn data_len(&self) -> usize {
        self.len.get() as usize
    }

    pub fn data(&self) -> &[u8] {
        let len = self.data_len().min(DATA_BUF_MAX);
        &self.buf[..len]
    }

    pub fn wire_size(&self) -> usize {
        Self::HEADER_SIZE + self.data_len()
    }

    pub fn wire_bytes(&self) -> Vec<u8> {
        let full = self.as_bytes();
        full[..self.wire_size()].to_vec()
    }
}

impl core::fmt::Debug for KeyDataPacket {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("KeyDataPacket")
            .field("typ", &self.typ)
            .field("key", &self.key)
            .field("len", &self.len)
            .field("data", &self.data())
            .finish()
    }
}

// ---------------------------------------------------------------------------
// Packet size helpers
// ---------------------------------------------------------------------------

/// Returns the max wire size for a given packet type.
pub const fn packet_max_size(typ: PacketType) -> usize {
    match typ {
        PacketType::Ok | PacketType::NotFound => TypeOnly::SIZE,
        PacketType::Err => ErrPacket::SIZE,
        PacketType::Get | PacketType::Has | PacketType::Delete => KeyPacket::SIZE,
        PacketType::Store | PacketType::Data => RefPacket::SIZE,
        PacketType::Put => KeyRefPacket::SIZE,
        PacketType::StoreData | PacketType::DataBuf => DataPacket::MAX_SIZE,
        PacketType::PutData => KeyDataPacket::MAX_SIZE,
    }
}

/// Alias for backward compat.
pub const fn packet_size(typ: PacketType) -> usize {
    packet_max_size(typ)
}

/// Returns the minimum wire bytes needed to determine the full wire size.
pub const fn packet_header_size(typ: PacketType) -> usize {
    match typ {
        PacketType::Ok | PacketType::NotFound => TypeOnly::SIZE,
        PacketType::Err => ErrPacket::SIZE,
        PacketType::Get | PacketType::Has | PacketType::Delete => KeyPacket::SIZE,
        PacketType::Store | PacketType::Data => RefPacket::SIZE,
        PacketType::Put => KeyRefPacket::SIZE,
        PacketType::StoreData | PacketType::DataBuf => DataPacket::HEADER_SIZE,
        PacketType::PutData => KeyDataPacket::HEADER_SIZE,
    }
}

// ---------------------------------------------------------------------------
// Parsed packet enum
// ---------------------------------------------------------------------------

/// Parsed packet. Fixed-size variants borrow from the input buffer.
#[derive(Debug, Clone)]
pub enum Packet<'a> {
    TypeOnly(&'a TypeOnly),
    Err(&'a ErrPacket),
    Key(&'a KeyPacket),
    Ref(&'a RefPacket),
    KeyRef(&'a KeyRefPacket),
    Data(DataPacket),
    KeyData(KeyDataPacket),
}

impl<'a> Packet<'a> {
    pub fn packet_type(&self) -> PacketType {
        let le = match self {
            Packet::TypeOnly(p) => p.typ,
            Packet::Err(p) => p.typ,
            Packet::Key(p) => p.typ,
            Packet::Ref(p) => p.typ,
            Packet::KeyRef(p) => p.typ,
            Packet::Data(p) => p.typ,
            Packet::KeyData(p) => p.typ,
        };
        PacketType::from_u16(le.get()).unwrap()
    }

    pub fn wire_size(&self) -> usize {
        match self {
            Packet::TypeOnly(_) => TypeOnly::SIZE,
            Packet::Err(_) => ErrPacket::SIZE,
            Packet::Key(_) => KeyPacket::SIZE,
            Packet::Ref(_) => RefPacket::SIZE,
            Packet::KeyRef(_) => KeyRefPacket::SIZE,
            Packet::Data(p) => p.wire_size(),
            Packet::KeyData(p) => p.wire_size(),
        }
    }

    pub fn wire_bytes(&self) -> Vec<u8> {
        match self {
            Packet::TypeOnly(p) => p.as_bytes().to_vec(),
            Packet::Err(p) => p.as_bytes().to_vec(),
            Packet::Key(p) => p.as_bytes().to_vec(),
            Packet::Ref(p) => p.as_bytes().to_vec(),
            Packet::KeyRef(p) => p.as_bytes().to_vec(),
            Packet::Data(p) => p.wire_bytes(),
            Packet::KeyData(p) => p.wire_bytes(),
        }
    }
}

// ---------------------------------------------------------------------------
// Parse
// ---------------------------------------------------------------------------

/// Parse the first packet from a byte slice.
pub fn parse(buf: &[u8]) -> Option<(Packet<'_>, usize)> {
    let typ = PacketType::from_le_bytes(buf)?;

    match typ {
        PacketType::Ok | PacketType::NotFound => {
            let p = TypeOnly::from_bytes(buf)?;
            Some((Packet::TypeOnly(p), TypeOnly::SIZE))
        }
        PacketType::Err => {
            let p = ErrPacket::from_bytes(buf)?;
            Some((Packet::Err(p), ErrPacket::SIZE))
        }
        PacketType::Get | PacketType::Has | PacketType::Delete => {
            let p = KeyPacket::from_bytes(buf)?;
            Some((Packet::Key(p), KeyPacket::SIZE))
        }
        PacketType::Store | PacketType::Data => {
            let p = RefPacket::from_bytes(buf)?;
            Some((Packet::Ref(p), RefPacket::SIZE))
        }
        PacketType::Put => {
            let p = KeyRefPacket::from_bytes(buf)?;
            Some((Packet::KeyRef(p), KeyRefPacket::SIZE))
        }
        PacketType::StoreData | PacketType::DataBuf => {
            if buf.len() < DataPacket::HEADER_SIZE {
                return None;
            }
            let len_bytes = [buf[2], buf[3], buf[4], buf[5]];
            let data_len = u32::from_le_bytes(len_bytes) as usize;
            if data_len > DATA_BUF_MAX {
                return None;
            }
            let total = DataPacket::HEADER_SIZE + data_len;
            if buf.len() < total {
                return None;
            }
            let mut pkt = DataPacket {
                typ: Le16([buf[0], buf[1]]),
                len: Le32(len_bytes),
                buf: [0u8; DATA_BUF_MAX],
            };
            pkt.buf[..data_len].copy_from_slice(&buf[DataPacket::HEADER_SIZE..total]);
            Some((Packet::Data(pkt), total))
        }
        PacketType::PutData => {
            if buf.len() < KeyDataPacket::HEADER_SIZE {
                return None;
            }
            let mut key = [0u8; 32];
            key.copy_from_slice(&buf[2..34]);
            let len_bytes = [buf[34], buf[35], buf[36], buf[37]];
            let data_len = u32::from_le_bytes(len_bytes) as usize;
            if data_len > DATA_BUF_MAX {
                return None;
            }
            let total = KeyDataPacket::HEADER_SIZE + data_len;
            if buf.len() < total {
                return None;
            }
            let mut pkt = KeyDataPacket {
                typ: Le16([buf[0], buf[1]]),
                key,
                len: Le32(len_bytes),
                buf: [0u8; DATA_BUF_MAX],
            };
            pkt.buf[..data_len].copy_from_slice(&buf[KeyDataPacket::HEADER_SIZE..total]);
            Some((Packet::KeyData(pkt), total))
        }
    }
}
