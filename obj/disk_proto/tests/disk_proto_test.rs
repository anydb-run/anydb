use core::error::Error;

use anydb_obj_disk_proto::{
  FRAME_FLAG_BLOCK_CRC32C, FRAME_FLAG_HIGH_ENTROPY, FrameHeader, FrameMeta, SEAL_MAGIC,
  SEAL_PROTO_VERSION, SUPERBLOCK_GUARD_SIZE, SUPERBLOCK_SLOT_OFFSETS, SUPERBLOCK_VERSION,
  SealFooter, SealMetaExt, SegProtoErr, SegmentHeader, Superblock,
  verify_raw_volume_safe_to_format,
};
use anydb_spi_obj::{CodecKind, StreamClass};
use zerocopy::IntoBytes;

#[test]
fn disk_proto_standalone_wire_roundtrip_and_guards() -> Result<(), Box<dyn Error>> {
  let mut sb = Superblock::new([0x11_u8; 16], [0x22_u8; 16], 1 << 24, 1 << 20, 4096);
  assert_eq!(sb.version.get(), SUPERBLOCK_VERSION);
  assert_eq!(Superblock::decode_slot(&sb.to_bytes_for_copy(0), 0), Ok(sb));

  let sh = SegmentHeader::new(3, 8 * 1024 * 1024, 9, 1, StreamClass::Journal, 0);
  assert_eq!(SegmentHeader::decode(sh.as_bytes()), Ok(sh));

  let payload = b"disk-proto-payload";
  let key = b"proto/k1";
  let fh = FrameHeader::new(
    FrameMeta {
      key_len: key.len() as u16,
      codec: CodecKind::Raw,
      stream_class: StreamClass::Fresh,
      tier_id: 0,
      dict_id: 0,
      flags: FRAME_FLAG_HIGH_ENTROPY | FRAME_FLAG_BLOCK_CRC32C,
      raw_len: payload.len() as u32,
    },
    key,
    payload,
  );
  let decoded = FrameHeader::decode(fh.as_bytes())?;
  assert!(decoded.has_block_crc32c());
  assert_eq!(decoded.verify_record(key, payload), Ok(()));

  let mut footer = SealFooter {
    magic: SEAL_MAGIC,
    version: SEAL_PROTO_VERSION.into(),
    incompat_flags: 0.into(),
    seg_id: 3.into(),
    seg_gen: 7.into(),
    meta_start: 4096.into(),
    committed_end: 2048.into(),
    live_count: 4.into(),
    ext_len: 0.into(),
    meta_crc32c: 0.into(),
    crc32c: 0.into(),
  };
  let raw_footer = footer.to_bytes_sealed();
  let parsed_footer = SealFooter::decode(&raw_footer)?;
  assert_eq!(parsed_footer.validate_bounds(4096 + 64), Ok((4096, 0)));

  let ext = SealMetaExt {
    tier_id: Some(2),
    dict_id: Some(42),
  };
  assert_eq!(SealMetaExt::decode(&ext.encode()), Ok(ext));

  let blank = vec![0_u8; SUPERBLOCK_GUARD_SIZE];
  assert_eq!(verify_raw_volume_safe_to_format(&blank), Ok(()));

  let mut with_sb = blank;
  let off = SUPERBLOCK_SLOT_OFFSETS[0] as usize;
  with_sb[off..off + 256].copy_from_slice(sb.as_bytes());
  assert!(verify_raw_volume_safe_to_format(&with_sb).is_err());

  let mut bad_footer = footer;
  bad_footer.committed_end = 5000.into();
  assert_eq!(
    bad_footer.validate_bounds(4096 + 64),
    Err(SegProtoErr::InvalidField("committed_end"))
  );
  Ok(())
}
