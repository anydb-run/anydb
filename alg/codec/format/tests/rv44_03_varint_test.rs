//! Regression tests for RV44_03 canonical LEB128 validation in `anydb_kv_format`.

use anydb_kv_format::{
  BlockHandle, FORMAT_VER, FormatErr, INDEX_HEADER_LEN, INDEX_MAGIC, IndexEntry, SstIndex,
  SstIndexRef, crc32c,
};
use prefix_block::{BlockBuilder, DEFAULT_RESTART_INTERVAL};

fn build_raw_index_frame(sep_key: &[u8], raw_handle_val: &[u8]) -> Vec<u8> {
  let mut builder = BlockBuilder::with_restart_interval(DEFAULT_RESTART_INTERVAL);
  builder.push(sep_key, raw_handle_val).expect("push entry");
  let payload = builder.finish().expect("valid restart layout");

  let mut out = Vec::with_capacity(INDEX_HEADER_LEN + payload.len() + 4);
  out.extend_from_slice(&INDEX_MAGIC);
  out.extend_from_slice(&FORMAT_VER.to_le_bytes());
  out.push(0);
  out.extend_from_slice(&1_u32.to_le_bytes());
  out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
  out.extend_from_slice(&payload);
  let sum = crc32c(&out);
  out.extend_from_slice(&sum.to_le_bytes());
  out
}

#[test]
fn rejects_non_canonical_varint_block_handle() {
  for bad_val in [
    // Overlong zero in offset: [0x80, 0x00], len = 4.
    &[0x80, 0x00, 0x04][..],
    // Multi-byte overlong trailing zero in offset: [0x81, 0x80, 0x00], len = 4.
    &[0x81, 0x80, 0x00, 0x04][..],
    // Overlong trailing zero in length: off = 4, len = [0x80, 0x00].
    &[0x04, 0x80, 0x00][..],
    // 11-byte overflow in offset.
    &[
      0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01, 0x04,
    ][..],
  ] {
    let frame = build_raw_index_frame(b"k1", bad_val);
    let idx_ref = SstIndexRef::decode_checked(&frame).expect("frame CRC and layout valid");
    assert!(matches!(
      idx_ref.find_handle(b"k1"),
      Err(FormatErr::InvalidBlock(_))
    ));
    assert!(matches!(idx_ref.get(0), Err(FormatErr::InvalidBlock(_))));
    assert!(matches!(
      idx_ref.cursor().entry(),
      Err(FormatErr::InvalidBlock(_))
    ));
    assert!(matches!(
      SstIndex::decode_checked(&frame),
      Err(FormatErr::InvalidBlock(_))
    ));
  }
}

#[test]
fn round_trips_canonical_varint_block_handles() {
  let index = SstIndex {
    entry_li: vec![
      IndexEntry {
        sep_key: b"a".to_vec(),
        handle: BlockHandle { off: 0, len: 0 },
      },
      IndexEntry {
        sep_key: b"b".to_vec(),
        handle: BlockHandle { off: 127, len: 128 },
      },
      IndexEntry {
        sep_key: b"c".to_vec(),
        handle: BlockHandle {
          off: u64::MAX,
          len: u32::MAX,
        },
      },
    ],
  };

  let raw = index.encode_checked().expect("encode canonical handles");
  let decoded = SstIndex::decode_checked(&raw).expect("decode canonical handles");
  assert_eq!(decoded, index);

  let idx_ref = SstIndexRef::decode_checked(&raw).expect("ref decode");
  assert_eq!(
    idx_ref.find_handle(b"b").expect("find b"),
    Some(BlockHandle { off: 127, len: 128 })
  );
  assert_eq!(
    idx_ref.find_handle(b"c").expect("find c"),
    Some(BlockHandle {
      off: u64::MAX,
      len: u32::MAX,
    })
  );
}
