//! Reference types for the CACI protocol.
//!
//! The 128-byte ref field is self-describing: byte 0 is a ref type discriminant.

use alloc::vec::Vec;

/// 32-byte BLAKE3 digest.
pub type Key = [u8; 32];

/// 128-byte self-describing reference field.
pub type Ref128 = [u8; 128];

// ---------------------------------------------------------------------------
// Macros
// ---------------------------------------------------------------------------

/// Define a `#[repr(u8)]` enum with an auto-generated `from_byte` method.
macro_rules! byte_enum {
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
        #[repr(u8)]
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        $vis enum $Name {
            $(
                $(#[$vmeta])*
                $Variant = $val,
            )+
        }

        impl $Name {
            pub fn from_byte(b: u8) -> Option<$Name> {
                match b {
                    $( $val => Some(Self::$Variant), )+
                    _ => None,
                }
            }
        }
    };
}

/// Define a ref‑type struct that packs/unpacks fixed‑width fields into a [`Ref128`].
///
/// Each field is declared as `name: Type` where `Type` is one of:
///   - `u8`  — single byte
///   - `u32` — 4 bytes LE
///   - `u64` — 8 bytes LE
///   - `Compression` — single‑byte enum, parsed via `Compression::from_byte`
///
/// The macro generates:
///   - A public struct with the listed fields.
///   - `new(…) -> Ref128` that writes discriminant + fields at sequential offsets.
///   - `from_ref(&Ref128) -> Option<Self>` that validates discriminant then reads.
///   - A trivial getter for every field.
///
/// Fields are packed starting at byte 1 (byte 0 is the discriminant).
macro_rules! ref_struct {
    (
        $(#[$meta:meta])*
        $vis:vis struct $Name:ident [ $($disc:tt)+ ] {
            $(
                $(#[$fmeta:meta])*
                $field:ident : $ty:tt
            ),+ $(,)?
        }
    ) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        $vis struct $Name {
            $( $(#[$fmeta])* pub $field: $ty, )+
        }

        impl $Name {
            /// Pack fields into a [`Ref128`].
            #[allow(unused_assignments)]
            pub fn new( $( $field: $ty ),+ ) -> Ref128 {
                let mut r = [0u8; 128];
                r[0] = $($disc)+ as u8;
                let mut off: usize = 1;
                $(
                    ref_struct!(@write r, off, $field, $ty);
                )+
                r
            }

            /// Parse from a [`Ref128`], returning `None` on discriminant mismatch
            /// or invalid enum fields.
            #[allow(unused_assignments)]
            pub fn from_ref(r: &Ref128) -> Option<Self> {
                if r[0] != $($disc)+ as u8 { return None; }
                let mut off: usize = 1;
                $(
                    let $field: $ty = ref_struct!(@read r, off, $ty)?;
                )+
                Some(Self { $( $field, )+ })
            }

            // Getters
            $( pub fn $field(&self) -> $ty { self.$field } )+
        }
    };

    // ---- write helpers ----
    (@write $r:ident, $off:ident, $field:ident, u8) => {
        $r[$off] = $field;
        $off += 1;
    };
    (@write $r:ident, $off:ident, $field:ident, u32) => {
        $r[$off..$off + 4].copy_from_slice(&$field.to_le_bytes());
        $off += 4;
    };
    (@write $r:ident, $off:ident, $field:ident, u64) => {
        $r[$off..$off + 8].copy_from_slice(&$field.to_le_bytes());
        $off += 8;
    };
    (@write $r:ident, $off:ident, $field:ident, Compression) => {
        $r[$off] = $field as u8;
        $off += 1;
    };

    // ---- read helpers (return Option for `?`) ----
    (@read $r:ident, $off:ident, u8) => {{
        let v = $r[$off];
        $off += 1;
        Some(v)
    }};
    (@read $r:ident, $off:ident, u32) => {{
        let v = u32::from_le_bytes($r[$off..$off + 4].try_into().unwrap());
        $off += 4;
        Some(v)
    }};
    (@read $r:ident, $off:ident, u64) => {{
        let v = u64::from_le_bytes($r[$off..$off + 8].try_into().unwrap());
        $off += 8;
        Some(v)
    }};
    (@read $r:ident, $off:ident, Compression) => {{
        let v = Compression::from_byte($r[$off])?;
        $off += 1;
        Some(v)
    }};
}

// ---------------------------------------------------------------------------
// Ref type discriminant
// ---------------------------------------------------------------------------

byte_enum! {
    /// Ref type discriminant. Byte 0 of every ref field.
    pub enum RefType {
        /// Inline data. Byte 1 = length (0-126). Bytes 2..2+len = data.
        Direct = 0x00,
        /// Compressed inline data. Byte 1 = algorithm, bytes 2-5 = uncompressed
        /// length (u32 LE), byte 6 = compressed length, bytes 7..7+clen = data.
        CompressedDirect = 0x10,
        /// File reference. Data at offset+length in a named file.
        File = 0x40,
        /// Stream reference. Data on a separate transport stream.
        Stream = 0x41,
        /// File descriptor reference. Unix-only.
        Fd = 0x42,
        /// Compressed stream reference. Data on a separate stream, compressed.
        CompressedStream = 0x43,
        /// Extended ref type. Bytes 1-2 are a u16 LE extended type ID.
        Extended = 0xFF,
    }
}

impl RefType {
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
// Compression algorithm
// ---------------------------------------------------------------------------

byte_enum! {
    /// Compression algorithm identifier used in compressed ref types.
    pub enum Compression {
        Zstd = 0x00,
    }
}

// ---------------------------------------------------------------------------
// Direct ref (0x00) — variable-length inline, hand-written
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
// Compressed Direct ref (0x10) — variable-length inline, hand-written
// ---------------------------------------------------------------------------

/// Maximum compressed data size in a CompressedDirect ref.
/// Layout: [0]=type, [1]=algo, [2..6]=uncompressed_len, [6]=compressed_len, [7..]=data
pub const REF_COMPRESSED_DIRECT_MAX_DATA: usize = 121;

/// Parsed CompressedDirect ref data.
#[derive(Debug, Clone)]
pub struct CompressedDirectRef {
    pub algorithm: Compression,
    pub uncompressed_len: u32,
    pub data: Vec<u8>,
}

impl CompressedDirectRef {
    /// Build a CompressedDirect ref with inline compressed data.
    pub fn new(algorithm: Compression, uncompressed_len: u32, compressed: &[u8]) -> Ref128 {
        assert!(
            compressed.len() <= REF_COMPRESSED_DIRECT_MAX_DATA,
            "compressed direct ref data exceeds {} bytes",
            REF_COMPRESSED_DIRECT_MAX_DATA
        );
        let mut r = [0u8; 128];
        r[0] = RefType::CompressedDirect as u8;
        r[1] = algorithm as u8;
        r[2..6].copy_from_slice(&uncompressed_len.to_le_bytes());
        r[6] = compressed.len() as u8;
        r[7..7 + compressed.len()].copy_from_slice(compressed);
        r
    }

    /// Parse a CompressedDirect ref.
    pub fn from_ref(r: &Ref128) -> Option<Self> {
        if r[0] != RefType::CompressedDirect as u8 {
            return None;
        }
        let algorithm = Compression::from_byte(r[1])?;
        let uncompressed_len = u32::from_le_bytes(r[2..6].try_into().unwrap());
        let compressed_len = r[6] as usize;
        if compressed_len > REF_COMPRESSED_DIRECT_MAX_DATA {
            return None;
        }
        Some(Self {
            algorithm,
            uncompressed_len,
            data: r[7..7 + compressed_len].to_vec(),
        })
    }
}

// ---------------------------------------------------------------------------
// File ref (0x40) — variable-length path, hand-written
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
// Fixed-field ref types — generated by ref_struct!
// ---------------------------------------------------------------------------

ref_struct! {
    /// Stream reference. Data on a separate transport stream.
    pub struct StreamRef [RefType::Stream] {
        ref_id: u64,
        length: u64,
    }
}

ref_struct! {
    /// File descriptor reference. Unix-only.
    pub struct FdRef [RefType::Fd] {
        ref_id: u64,
        offset: u64,
        length: u64,
    }
}

ref_struct! {
    /// Compressed stream reference.
    /// The stream carries `compressed_len` bytes of compressed data that
    /// decompresses to `uncompressed_len` bytes.
    pub struct CompressedStreamRef [RefType::CompressedStream] {
        algorithm: Compression,
        ref_id: u64,
        compressed_len: u64,
        uncompressed_len: u64,
    }
}
