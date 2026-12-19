//! Public TiKV varint round trips and canonical shortest-encoding guards.

use anydb_tuple::{Error, decode_var_i64, decode_var_u64, encode_var_i64, encode_var_u64};

use super::TestResult;

#[test]
fn unsigned_round_trip_covers_every_seven_bit_boundary() -> TestResult {
  let mut case_li = vec![(0_u64, 1_usize), (1, 1), (u64::MAX, 10)];
  for group in 1..=9_u32 {
    let boundary = 1_u64 << (group * 7);
    let len = group as usize;
    case_li.push((boundary - 1, len));
    case_li.push((boundary, len + 1));
  }
  for (value, expected_len) in case_li {
    let mut raw = Vec::new();
    encode_var_u64(value, &mut raw);
    assert_eq!(raw.len(), expected_len, "{value}");
    assert_eq!(decode_var_u64(&raw)?, (value, expected_len), "{value}");
  }
  Ok(())
}

#[test]
fn signed_round_trip_covers_zigzag_extremes() -> TestResult {
  for (value, expected_len) in [
    (0_i64, 1_usize),
    (-1, 1),
    (1, 1),
    (-64, 1),
    (63, 1),
    (-65, 2),
    (64, 2),
    (i64::MIN, 10),
    (i64::MAX, 10),
    (-9_000_000_000, 5),
  ] {
    let mut raw = Vec::new();
    encode_var_i64(value, &mut raw);
    assert_eq!(raw.len(), expected_len, "{value}");
    assert_eq!(decode_var_i64(&raw)?, (value, expected_len), "{value}");
  }
  Ok(())
}

#[test]
fn overlong_zero_encodings_are_rejected() -> TestResult {
  for prefix_len in 0..=9_usize {
    let mut raw = vec![0x80_u8; prefix_len];
    raw.push(0x00);
    if prefix_len == 0 {
      assert_eq!(decode_var_u64(&raw)?, (0, 1));
      assert_eq!(decode_var_i64(&raw)?, (0, 1));
    } else {
      assert!(
        matches!(decode_var_u64(&raw), Err(Error::VarInt)),
        "prefix_len={prefix_len}"
      );
      assert!(
        matches!(decode_var_i64(&raw), Err(Error::VarInt)),
        "prefix_len={prefix_len}"
      );
    }
  }
  Ok(())
}

#[test]
fn redundant_nonzero_terminator_is_rejected() {
  for raw in [
    &[0x81_u8, 0x00][..],
    &[0xFF, 0x00][..],
    &[0x81, 0x80, 0x00][..],
    &[0xFF, 0xFF, 0x80, 0x00][..],
  ] {
    assert!(matches!(decode_var_u64(raw), Err(Error::VarInt)), "{raw:?}");
    assert!(matches!(decode_var_i64(raw), Err(Error::VarInt)), "{raw:?}");
  }
}

#[test]
fn tenth_byte_must_equal_one() {
  for prefix in [0x80_u8, 0xFF_u8] {
    for last in [0x00_u8, 0x02_u8, 0xFF_u8] {
      let mut raw = vec![prefix; 9];
      raw.push(last);
      assert!(
        matches!(decode_var_u64(&raw), Err(Error::VarInt)),
        "prefix={prefix:#x} last={last:#x}"
      );
    }
  }
  assert!(matches!(decode_var_u64(&[]), Err(Error::VarInt)));
  assert!(matches!(decode_var_u64(&[0x80]), Err(Error::VarInt)));
}

#[test]
fn valid_ten_byte_value_decodes() -> TestResult {
  let mut raw = vec![0xFF_u8; 9];
  raw.push(0x01);
  assert_eq!(decode_var_u64(&raw)?, (u64::MAX, 10));
  let mut min_ten = vec![0x80_u8; 9];
  min_ten.push(0x01);
  assert_eq!(decode_var_u64(&min_ten)?, (1_u64 << 63, 10));
  Ok(())
}
