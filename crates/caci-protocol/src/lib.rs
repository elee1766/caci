//! CACI Protocol — Content Addressed Communication Interface
//!
//! A minimal protocol for request/response of content-addressed blobs.
//! Wire format uses raw C structs. Bytes 0-1 are always the packet type (LE u16).
//!
//! This crate is `no_std` + `alloc` — it can be used in embedded systems,
//! WebAssembly, or kernel modules.

#![no_std]
extern crate alloc;

pub mod packet;
pub mod refs;
pub mod transport;

// Re-exports for convenience
pub use packet::{
    DataPacket, ErrPacket, KeyDataPacket, KeyPacket, KeyRefPacket, Le16, Le32, Packet, PacketType,
    RefPacket, TypeOnly, WirePacket, parse, packet_header_size, packet_max_size, packet_size,
    DATA_BUF_MAX,
};
pub use refs::{
    Compression, CompressedDirectRef, CompressedStreamRef,
    FdRef, FileRef, Key, Ref128, RefType, StreamRef, ref_direct, ref_direct_data,
    REF_COMPRESSED_DIRECT_MAX_DATA, REF_DIRECT_MAX_DATA, REF_FILE_MAX_PATH,
};
pub use transport::{CommandFrame, DataStreamHeader, parse_command_frame, parse_stream_packet};

#[cfg(test)]
mod tests {
    extern crate alloc;
    use alloc::boxed::Box;
    use super::*;

    #[test]
    fn roundtrip_get() -> Result<(), Box<dyn core::error::Error>> {
        let key = [0xABu8; 32];
        let pkt = KeyPacket::new(PacketType::Get, key);
        assert_eq!(pkt.as_bytes().len(), 34);
        assert_eq!(pkt.packet_type(), Some(PacketType::Get));

        let (parsed, consumed) = parse(pkt.as_bytes()).ok_or("parse failed")?;
        assert_eq!(consumed, 34);
        assert_eq!(parsed.packet_type(), PacketType::Get);
        assert_eq!(parsed.wire_size(), 34);
        match parsed {
            Packet::Key(g) => assert_eq!(g.key, key),
            _ => panic!("expected Key"),
        }
        Ok(())
    }

    #[test]
    fn roundtrip_has() -> Result<(), Box<dyn core::error::Error>> {
        let key = [0x11u8; 32];
        let pkt = KeyPacket::new(PacketType::Has, key);
        let (parsed, _) = parse(pkt.as_bytes()).ok_or("parse failed")?;
        assert_eq!(parsed.packet_type(), PacketType::Has);
        match parsed {
            Packet::Key(h) => assert_eq!(h.key, key),
            _ => panic!("expected Key"),
        }
        Ok(())
    }

    #[test]
    fn roundtrip_delete() -> Result<(), Box<dyn core::error::Error>> {
        let key = [0x22u8; 32];
        let pkt = KeyPacket::new(PacketType::Delete, key);
        let (parsed, _) = parse(pkt.as_bytes()).ok_or("parse failed")?;
        assert_eq!(parsed.packet_type(), PacketType::Delete);
        match parsed {
            Packet::Key(d) => assert_eq!(d.key, key),
            _ => panic!("expected Key"),
        }
        Ok(())
    }

    #[test]
    fn roundtrip_put_direct() -> Result<(), Box<dyn core::error::Error>> {
        let key = [0xCDu8; 32];
        let data = [0xEFu8; 32];
        let reference = ref_direct(&data);
        let pkt = KeyRefPacket::new(PacketType::Put, key, reference);
        assert_eq!(pkt.as_bytes().len(), 162);

        let (parsed, consumed) = parse(pkt.as_bytes()).ok_or("parse failed")?;
        assert_eq!(consumed, 162);
        assert_eq!(parsed.packet_type(), PacketType::Put);
        match parsed {
            Packet::KeyRef(p) => {
                assert_eq!(p.key, key);
                let inline = ref_direct_data(&p.reference).ok_or("ref_direct_data failed")?;
                assert_eq!(inline, &data);
            }
            _ => panic!("expected KeyRef"),
        }
        Ok(())
    }

    #[test]
    fn roundtrip_store_direct() -> Result<(), Box<dyn core::error::Error>> {
        let data = [0x42u8; 32];
        let reference = ref_direct(&data);
        let pkt = RefPacket::new(PacketType::Store, reference);
        assert_eq!(pkt.as_bytes().len(), 130);

        let (parsed, consumed) = parse(pkt.as_bytes()).ok_or("parse failed")?;
        assert_eq!(consumed, 130);
        assert_eq!(parsed.packet_type(), PacketType::Store);
        match parsed {
            Packet::Ref(s) => {
                let inline = ref_direct_data(&s.reference).ok_or("ref_direct_data failed")?;
                assert_eq!(inline, &data);
            }
            _ => panic!("expected Ref"),
        }
        Ok(())
    }

    #[test]
    fn roundtrip_ok_and_not_found() -> Result<(), Box<dyn core::error::Error>> {
        let ok = TypeOnly::new(PacketType::Ok);
        let (parsed, consumed) = parse(ok.as_bytes()).ok_or("parse failed")?;
        assert_eq!(consumed, 2);
        assert_eq!(parsed.packet_type(), PacketType::Ok);

        let nf = TypeOnly::new(PacketType::NotFound);
        let (parsed, consumed) = parse(nf.as_bytes()).ok_or("parse failed")?;
        assert_eq!(consumed, 2);
        assert_eq!(parsed.packet_type(), PacketType::NotFound);
        Ok(())
    }

    #[test]
    fn roundtrip_err() -> Result<(), Box<dyn core::error::Error>> {
        let pkt = ErrPacket::new(42);
        let (parsed, consumed) = parse(pkt.as_bytes()).ok_or("parse failed")?;
        assert_eq!(consumed, 3);
        assert_eq!(parsed.packet_type(), PacketType::Err);
        match parsed {
            Packet::Err(e) => assert_eq!(e.code, 42),
            _ => panic!("expected Err"),
        }
        Ok(())
    }

    #[test]
    fn data_packet_roundtrip() -> Result<(), Box<dyn core::error::Error>> {
        let payload = b"content addressed";
        let pkt = DataPacket::new(PacketType::StoreData, payload);
        let wire = pkt.wire_bytes();
        let mut read_buf = [0u8; 4102];
        read_buf[..wire.len()].copy_from_slice(&wire);
        let (parsed, consumed) = parse(&read_buf).ok_or("parse failed")?;
        assert_eq!(consumed, 6 + payload.len());
        assert_eq!(parsed.packet_type(), PacketType::StoreData);
        match parsed {
            Packet::Data(p) => assert_eq!(p.data(), payload.as_slice()),
            _ => panic!("expected Data"),
        }
        Ok(())
    }

    #[test]
    fn key_data_packet_roundtrip() -> Result<(), Box<dyn core::error::Error>> {
        let key = [0xAAu8; 32];
        let payload = b"put this data";
        let pkt = KeyDataPacket::new(PacketType::PutData, key, payload);
        let wire = pkt.wire_bytes();
        let mut read_buf = [0u8; 4134];
        read_buf[..wire.len()].copy_from_slice(&wire);
        let (parsed, consumed) = parse(&read_buf).ok_or("parse failed")?;
        assert_eq!(consumed, 38 + payload.len());
        assert_eq!(parsed.packet_type(), PacketType::PutData);
        match parsed {
            Packet::KeyData(p) => {
                assert_eq!(p.key, key);
                assert_eq!(p.data(), payload.as_slice());
            }
            _ => panic!("expected KeyData"),
        }
        Ok(())
    }

    #[test]
    fn packet_size_matches() {
        assert_eq!(packet_size(PacketType::Ok), 2);
        assert_eq!(packet_size(PacketType::NotFound), 2);
        assert_eq!(packet_size(PacketType::Err), 3);
        assert_eq!(packet_size(PacketType::Get), 34);
        assert_eq!(packet_size(PacketType::Has), 34);
        assert_eq!(packet_size(PacketType::Delete), 34);
        assert_eq!(packet_size(PacketType::Store), 130);
        assert_eq!(packet_size(PacketType::Data), 130);
        assert_eq!(packet_size(PacketType::Put), 162);
        assert_eq!(packet_size(PacketType::StoreData), 4102);
        assert_eq!(packet_size(PacketType::DataBuf), 4102);
        assert_eq!(packet_size(PacketType::PutData), 4134);
    }

    #[test]
    fn all_struct_memory_sizes() {
        assert_eq!(TypeOnly::SIZE, 2);
        assert_eq!(ErrPacket::SIZE, 3);
        assert_eq!(KeyPacket::SIZE, 34);
        assert_eq!(RefPacket::SIZE, 130);
        assert_eq!(KeyRefPacket::SIZE, 162);
        assert_eq!(DataPacket::SIZE, 4102);
        assert_eq!(KeyDataPacket::SIZE, 4134);
    }

    #[test]
    fn response_bit() {
        assert!(PacketType::Ok.is_response());
        assert!(PacketType::NotFound.is_response());
        assert!(PacketType::Err.is_response());
        assert!(PacketType::Data.is_response());
        assert!(!PacketType::Get.is_response());
        assert!(!PacketType::Has.is_response());
        assert!(!PacketType::Delete.is_response());
        assert!(!PacketType::Put.is_response());
        assert!(!PacketType::Store.is_response());
    }

    #[test]
    fn direct_ref_empty() -> Result<(), Box<dyn core::error::Error>> {
        let r = ref_direct(&[]);
        assert_eq!(r[0], 0x00);
        assert_eq!(r[1], 0x00);
        let data = ref_direct_data(&r).ok_or("ref_direct_data failed")?;
        assert_eq!(data.len(), 0);
        Ok(())
    }

    #[test]
    fn direct_ref_max() -> Result<(), Box<dyn core::error::Error>> {
        let data = [0xBBu8; 126];
        let r = ref_direct(&data);
        let out = ref_direct_data(&r).ok_or("ref_direct_data failed")?;
        assert_eq!(out, &data);
        Ok(())
    }

    #[test]
    #[should_panic(expected = "direct ref data exceeds 126 bytes")]
    fn direct_ref_too_large() {
        let data = [0u8; 127];
        ref_direct(&data);
    }

    #[test]
    fn file_ref_roundtrip() -> Result<(), Box<dyn core::error::Error>> {
        let r = FileRef::new(1024, 4096, b"/tmp/blob.dat");
        let fr = FileRef::from_ref(&r).ok_or("FileRef::from_ref failed")?;
        assert_eq!(fr.offset(), 1024);
        assert_eq!(fr.length(), 4096);
        assert_eq!(fr.path_bytes(), b"/tmp/blob.dat");
        Ok(())
    }

    #[test]
    fn stream_ref_roundtrip() -> Result<(), Box<dyn core::error::Error>> {
        let r = StreamRef::new(42, 1_000_000);
        let sr = StreamRef::from_ref(&r).ok_or("StreamRef::from_ref failed")?;
        assert_eq!(sr.ref_id(), 42);
        assert_eq!(sr.length(), 1_000_000);
        Ok(())
    }

    #[test]
    fn mode1_command_frame_roundtrip() -> Result<(), Box<dyn core::error::Error>> {
        let key = [0xAAu8; 32];
        let pkt = KeyPacket::new(PacketType::Get, key);
        let frame_hdr = CommandFrame::new(7);
        let mut buf = [0u8; 256];
        buf[..CommandFrame::SIZE].copy_from_slice(frame_hdr.as_bytes());
        pkt.write_to(&mut buf[CommandFrame::SIZE..]).ok_or("write_to failed")?;
        let (req_id, parsed, consumed) = parse_command_frame(&buf).ok_or("parse_command_frame failed")?;
        assert_eq!(req_id, 7);
        assert_eq!(consumed, CommandFrame::SIZE + KeyPacket::SIZE);
        assert_eq!(parsed.packet_type(), PacketType::Get);
        Ok(())
    }

    #[test]
    fn data_stream_header_roundtrip() -> Result<(), Box<dyn core::error::Error>> {
        let hdr = DataStreamHeader::new(99);
        let bytes = hdr.as_bytes();
        assert_eq!(bytes.len(), 8);
        let parsed = DataStreamHeader::from_bytes(bytes).ok_or("from_bytes failed")?;
        assert_eq!(parsed.ref_id(), 99);
        Ok(())
    }

    #[test]
    fn unknown_type_returns_none() {
        let buf = [0xFF, 0xFF];
        assert!(parse(&buf).is_none());
    }

    #[test]
    fn incomplete_buffer_returns_none() {
        let buf = [0x00; 10];
        assert!(parse(&buf).is_none());
    }

    #[test]
    fn compressed_direct_ref_roundtrip() -> Result<(), Box<dyn core::error::Error>> {
        let compressed = [0xAA; 50];
        let r = CompressedDirectRef::new(Compression::Zstd, 1024, &compressed);
        assert_eq!(r[0], RefType::CompressedDirect as u8);
        let parsed = CompressedDirectRef::from_ref(&r).ok_or("from_ref failed")?;
        assert_eq!(parsed.algorithm, Compression::Zstd);
        assert_eq!(parsed.uncompressed_len, 1024);
        assert_eq!(parsed.data, compressed);
        Ok(())
    }

    #[test]
    fn compressed_direct_ref_empty() -> Result<(), Box<dyn core::error::Error>> {
        let r = CompressedDirectRef::new(Compression::Zstd, 0, &[]);
        let parsed = CompressedDirectRef::from_ref(&r).ok_or("from_ref failed")?;
        assert_eq!(parsed.uncompressed_len, 0);
        assert!(parsed.data.is_empty());
        Ok(())
    }

    #[test]
    fn compressed_direct_ref_max() -> Result<(), Box<dyn core::error::Error>> {
        let data = [0xBB; REF_COMPRESSED_DIRECT_MAX_DATA];
        let r = CompressedDirectRef::new(Compression::Zstd, 99999, &data);
        let parsed = CompressedDirectRef::from_ref(&r).ok_or("from_ref failed")?;
        assert_eq!(parsed.data.len(), REF_COMPRESSED_DIRECT_MAX_DATA);
        assert_eq!(parsed.uncompressed_len, 99999);
        Ok(())
    }

    #[test]
    #[should_panic(expected = "compressed direct ref data exceeds")]
    fn compressed_direct_ref_too_large() {
        let data = [0u8; REF_COMPRESSED_DIRECT_MAX_DATA + 1];
        CompressedDirectRef::new(Compression::Zstd, 0, &data);
    }

    #[test]
    fn compressed_stream_ref_roundtrip() -> Result<(), Box<dyn core::error::Error>> {
        let r = CompressedStreamRef::new(Compression::Zstd, 42, 5000, 10000);
        assert_eq!(r[0], RefType::CompressedStream as u8);
        let parsed = CompressedStreamRef::from_ref(&r).ok_or("from_ref failed")?;
        assert_eq!(parsed.algorithm, Compression::Zstd);
        assert_eq!(parsed.ref_id(), 42);
        assert_eq!(parsed.compressed_len(), 5000);
        assert_eq!(parsed.uncompressed_len(), 10000);
        Ok(())
    }

    #[test]
    fn compressed_stream_ref_wrong_type() {
        let r = StreamRef::new(42, 1000);
        assert!(CompressedStreamRef::from_ref(&r).is_none());
    }

    #[test]
    fn ref_type_discriminant_ranges() {
        // Protocol-defined: 0x00-0x3F
        assert!(RefType::is_protocol_defined(0x00)); // Direct
        assert!(RefType::is_protocol_defined(0x10)); // CompressedDirect
        assert!(RefType::is_protocol_defined(0x3F));
        assert!(!RefType::is_protocol_defined(0x40));

        // Registered: 0x40-0xBF
        assert!(RefType::is_registered(0x40)); // File
        assert!(RefType::is_registered(0x41)); // Stream
        assert!(RefType::is_registered(0x42)); // Fd
        assert!(RefType::is_registered(0x43)); // CompressedStream

        // All new types parse
        assert_eq!(RefType::from_byte(0x10), Some(RefType::CompressedDirect));
        assert_eq!(RefType::from_byte(0x43), Some(RefType::CompressedStream));
    }
}
