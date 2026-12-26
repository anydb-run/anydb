//! Row v2 minimal-width integer codecs and date wire mapping.

use anydb_tuple::{
  Error, decode_date_wire, decode_v2_i64, decode_v2_u64, encode_date_wire, encode_v2_i64,
  encode_v2_u64,
};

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
  assert!(matches!(
    decode_v2_i64(&[1, 2, 3]),
    Err(Error::InvalidLength {
      kind: "signed v2 integer",
      actual: 3,
    })
  ));
  assert!(matches!(
    decode_v2_u64(&[1, 2, 3, 4, 5]),
    Err(Error::InvalidLength {
      kind: "unsigned v2 integer",
      actual: 5,
    })
  ));
}

#[test]
fn date_wire_roundtrip_order_and_rejects_boundaries() {
  let valid_li = [i32::MIN, i32::MIN + 1, 0, i32::MAX - 1, i32::MAX];
  let wire_li: Vec<i64> = valid_li.iter().map(|&day| encode_date_wire(day)).collect();
  for pair in wire_li.windows(2) {
    assert!(pair[0] < pair[1], "date wire must be strictly ascending");
  }
  for (&day, &wire) in valid_li.iter().zip(&wire_li) {
    assert_eq!(decode_date_wire(wire), Some(day), "day={day} wire={wire}");
  }

  let invalid_li = [
    i64::from(i32::MIN),
    i64::from(i32::MAX),
    i64::from(i32::MIN) - 1,
    i64::from(i32::MAX) + 1,
    i64::MIN + 1,
    i64::MAX - 1,
  ];
  for wire in invalid_li {
    assert_eq!(decode_date_wire(wire), None, "wire={wire}");
  }
}
