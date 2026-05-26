//! Core types shared across the store implementation.

/// A 32-byte BLAKE3 content hash.
pub type Key = [u8; 32];

/// The zero key (all zeros), used as a sentinel for "no key".
pub const ZERO_KEY: Key = [0u8; 32];

/// Compute the BLAKE3 hash of the given data.
pub fn hash(data: &[u8]) -> Key {
    *blake3::hash(data).as_bytes()
}

/// Format a key as a hex string.
pub fn key_to_hex(key: &Key) -> String {
    key.iter().map(|b| format!("{b:02x}")).collect()
}

/// Parse a hex string into a key. Returns None if invalid.
pub fn key_from_hex(s: &str) -> Option<Key> {
    if s.len() != 64 {
        return None;
    }
    let mut key = ZERO_KEY;
    for (i, chunk) in s.as_bytes().chunks(2).enumerate() {
        let hi = hex_digit(chunk[0])?;
        let lo = hex_digit(chunk[1])?;
        key[i] = (hi << 4) | lo;
    }
    Some(key)
}

/// Derive a stable FUSE inode number from a content key.
/// Uses the first 8 bytes of the BLAKE3 hash as a u64.
/// Inode 1 is reserved for the root, so we ensure the result is >= 2.
/// Reserved inode numbers and flag bits that key_to_ino must avoid.
/// Bit 62 is used by FUSE snapshot browsing to mark read-only inodes.
/// Inodes 0, 1, 2 are reserved (0=invalid, 1=root, 2=.snapshots).
const INO_RESERVED_MASK: u64 = 0x4000_0000_0000_0000;

pub fn key_to_ino(key: &Key) -> u64 {
    let raw = u64::from_le_bytes(key[..8].try_into().unwrap());
    // Clear the snapshot flag bit so regular inodes never collide
    let ino = raw & !INO_RESERVED_MASK;
    // Avoid reserved inodes 0, 1, 2
    if ino < 3 { ino.wrapping_add(3) } else { ino }
}

fn hex_digit(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_deterministic() {
        let data = b"hello world";
        let h1 = hash(data);
        let h2 = hash(data);
        assert_eq!(h1, h2);
        assert_ne!(h1, ZERO_KEY);
    }

    #[test]
    fn hex_roundtrip() {
        let key = hash(b"test");
        let hex = key_to_hex(&key);
        assert_eq!(hex.len(), 64);
        let parsed = key_from_hex(&hex).unwrap();
        assert_eq!(parsed, key);
    }

    #[test]
    fn hex_invalid() {
        assert!(key_from_hex("too_short").is_none());
        assert!(key_from_hex(&"zz".repeat(32)).is_none());
    }

    #[test]
    fn key_to_ino_stable() {
        let key = hash(b"test");
        let ino1 = key_to_ino(&key);
        let ino2 = key_to_ino(&key);
        assert_eq!(ino1, ino2);
        assert!(ino1 >= 2);
    }

    #[test]
    fn key_to_ino_different_keys() {
        let key1 = hash(b"a");
        let key2 = hash(b"b");
        assert_ne!(key_to_ino(&key1), key_to_ino(&key2));
    }
}
