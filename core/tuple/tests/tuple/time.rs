//! Row v2 integer widths.

use anydb_tuple::{decode_v2_i64, decode_v2_u64, encode_v2_i64, encode_v2_u64};

use super::TestResult;

#[test]
fn v2_integer_uses_the_minimal_width() -> TestResult {
  let signed_li: [(i64, &[u8]); 6] = [
    (0, &[0x00]),
    (-1, &[0xFF]),
    (127, &[0x7F]),
    (-128, &[0x80]),
    (128, &[0x80, 0x00]),
    (32_768, &[0x00, 0x80, 0x00, 0x00]),
  ];
  for (value, expected) in signed_li {
    let mut raw = Vec::new();
    encode_v2_i64(value, &mut raw);
    assert_eq!(raw, expected, "{value}");
    assert_eq!(decode_v2_i64(&raw)?, value);
  }

  let unsigned_li: [(u64, &[u8]); 4] = [
    (0, &[0x00]),
    (255, &[0xFF]),
    (256, &[0x00, 0x01]),
    (u32::MAX as u64 + 1, &[0, 0, 0, 0, 1, 0, 0, 0]),
  ];
  for (value, expected) in unsigned_li {
    let mut raw = Vec::new();
    encode_v2_u64(value, &mut raw);
    assert_eq!(raw, expected, "{value}");
    assert_eq!(decode_v2_u64(&raw)?, value);
  }
  Ok(())
}

#[test]
fn v2_integer_rejects_corrupt_width() {
  assert!(decode_v2_i64(&[1, 2, 3]).is_err());
  assert!(decode_v2_u64(&[1, 2, 3, 4, 5]).is_err());
}
