//! Reference types for the CACI protocol.
//!
//! The 128-byte ref field is self-describing: byte 0 is a ref type discriminant.

/// 32-byte BLAKE3 digest.
pub type Key = [u8; 32];

/// 128-byte self-describing reference field.
pub type Ref128 = [u8; 128];

// ---------------------------------------------------------------------------
// Ref type discriminant
// ---------------------------------------------------------------------------

/// Ref type discriminant. Byte 0 of every ref field.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RefType {
    /// Inline data. Byte 1 = length (0-126). Bytes 2..2+len = data.
    Direct = 0x00,
    /// File reference. Data at offset+length in a named file.
    File = 0x40,
    /// Stream reference. Data on a separate transport stream.
    Stream = 0x41,
    /// File descriptor reference. Unix-only.
    Fd = 0x42,
    /// Extended ref type. Bytes 1-2 are a u16 LE extended type ID.
    Extended = 0xFF,
}

impl RefType {
    pub fn from_byte(b: u8) -> Option<RefType> {
        match b {
            0x00 => Some(Self::Direct),
            0x40 => Some(Self::File),
            0x41 => Some(Self::Stream),
            0x42 => Some(Self::Fd),
            0xFF => Some(Self::Extended),
            _ => None,
        }
    }

    pub const fn is_protocol_defined(byte: u8) -> bool {
        byte <= 0x3F
    }

    pub const fn is_registered(byte: u8) -> bool {
        byte >= 0x40 && byte <= 0xBF
    }

    pub const fn is_private(byte: u8) -> bool {
        byte >= 0xC0 && byte <= 0xFE
    }
}

// ---------------------------------------------------------------------------
// Direct ref (0x00)
// ---------------------------------------------------------------------------

/// Maximum inline data size in a Direct ref.
pub const REF_DIRECT_MAX_DATA: usize = 126;

/// Build a Direct ref: inline data in the ref field.
pub fn ref_direct(data: &[u8]) -> Ref128 {
    assert!(
        data.len() <= REF_DIRECT_MAX_DATA,
        "direct ref data exceeds 126 bytes"
    );
    let mut r = [0u8; 128];
    r[0] = RefType::Direct as u8;
    r[1] = data.len() as u8;
    r[2..2 + data.len()].copy_from_slice(data);
    r
}

/// Read inline data from a Direct ref.
pub fn ref_direct_data(r: &Ref128) -> Option<&[u8]> {
    if r[0] != RefType::Direct as u8 {
        return None;
    }
    let len = r[1] as usize;
    if len > REF_DIRECT_MAX_DATA {
        return None;
    }
    Some(&r[2..2 + len])
}

// ---------------------------------------------------------------------------
// File ref (0x40)
// ---------------------------------------------------------------------------

/// Maximum file path length in a File ref.
pub const REF_FILE_MAX_PATH: usize = 111;

/// Parsed File ref data.
#[derive(Debug, Clone)]
pub struct FileRef {
    pub offset: u64,
    pub length: u64,
    pub path: Vec<u8>,
}

impl FileRef {
    pub fn new(offset: u64, length: u64, path: &[u8]) -> Ref128 {
        assert!(
            path.len() <= REF_FILE_MAX_PATH,
            "file ref path exceeds 111 bytes"
        );
        let mut r = [0u8; 128];
        r[0] = RefType::File as u8;
        r[1..9].copy_from_slice(&offset.to_le_bytes());
        r[9..17].copy_from_slice(&length.to_le_bytes());
        r[17..17 + path.len()].copy_from_slice(path);
        r
    }

    pub fn from_ref(r: &Ref128) -> Option<Self> {
        if r[0] != RefType::File as u8 {
            return None;
        }
        let offset = u64::from_le_bytes(r[1..9].try_into().unwrap());
        let length = u64::from_le_bytes(r[9..17].try_into().unwrap());
        let path_raw = &r[17..];
        let end = path_raw.iter().rposition(|&b| b != 0).map_or(0, |i| i + 1);
        Some(Self {
            offset,
            length,
            path: path_raw[..end].to_vec(),
        })
    }

    pub fn offset(&self) -> u64 {
        self.offset
    }
    pub fn length(&self) -> u64 {
        self.length
    }
    pub fn path_bytes(&self) -> &[u8] {
        &self.path
    }
}

// ---------------------------------------------------------------------------
// Stream ref (0x41)
// ---------------------------------------------------------------------------

/// Parsed Stream ref data.
#[derive(Debug, Clone, Copy)]
pub struct StreamRef {
    pub ref_id: u64,
    pub length: u64,
}

impl StreamRef {
    pub fn new(ref_id: u64, length: u64) -> Ref128 {
        let mut r = [0u8; 128];
        r[0] = RefType::Stream as u8;
        r[1..9].copy_from_slice(&ref_id.to_le_bytes());
        r[9..17].copy_from_slice(&length.to_le_bytes());
        r
    }

    pub fn from_ref(r: &Ref128) -> Option<Self> {
        if r[0] != RefType::Stream as u8 {
            return None;
        }
        let ref_id = u64::from_le_bytes(r[1..9].try_into().unwrap());
        let length = u64::from_le_bytes(r[9..17].try_into().unwrap());
        Some(Self { ref_id, length })
    }

    pub fn ref_id(&self) -> u64 {
        self.ref_id
    }
    pub fn length(&self) -> u64 {
        self.length
    }
}

// ---------------------------------------------------------------------------
// Fd ref (0x42)
// ---------------------------------------------------------------------------

/// Parsed Fd ref data.
#[derive(Debug, Clone, Copy)]
pub struct FdRef {
    pub ref_id: u64,
    pub offset: u64,
    pub length: u64,
}

impl FdRef {
    pub fn new(ref_id: u64, offset: u64, length: u64) -> Ref128 {
        let mut r = [0u8; 128];
        r[0] = RefType::Fd as u8;
        r[1..9].copy_from_slice(&ref_id.to_le_bytes());
        r[9..17].copy_from_slice(&offset.to_le_bytes());
        r[17..25].copy_from_slice(&length.to_le_bytes());
        r
    }

    pub fn from_ref(r: &Ref128) -> Option<Self> {
        if r[0] != RefType::Fd as u8 {
            return None;
        }
        let ref_id = u64::from_le_bytes(r[1..9].try_into().unwrap());
        let offset = u64::from_le_bytes(r[9..17].try_into().unwrap());
        let length = u64::from_le_bytes(r[17..25].try_into().unwrap());
        Some(Self {
            ref_id,
            offset,
            length,
        })
    }
}
