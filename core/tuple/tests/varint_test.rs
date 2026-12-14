//! Public TiKV varint round trips and the tenth-byte overflow guard.

use anydb_tuple::{Error, decode_var_i64, decode_var_u64, encode_var_i64, encode_var_u64};

type TestResult = Result<(), Error>;

#[test]
fn unsigned_round_trip_covers_boundaries() -> TestResult {
  for value in [
    0_u64,
    1,
    127,
    128,
    16_383,
    16_384,
    u64::from(u32::MAX),
    u64::MAX >> 1,
    u64::MAX,
  ] {
    let mut raw = Vec::new();
    encode_var_u64(value, &mut raw);
    assert!(raw.len() <= 10, "{value}");
    assert_eq!(decode_var_u64(&raw)?, (value, raw.len()), "{value}");
  }
  Ok(())
}

#[test]
fn signed_round_trip_covers_zigzag_extremes() -> TestResult {
  for value in [0_i64, -1, 1, -63, 64, i64::MIN, i64::MAX, -9_000_000_000] {
    let mut raw = Vec::new();
    encode_var_i64(value, &mut raw);
    assert_eq!(decode_var_i64(&raw)?, (value, raw.len()), "{value}");
  }
  Ok(())
}

#[test]
fn tenth_byte_above_one_is_rejected() {
  let mut over = vec![0x80_u8; 9];
  over.push(0x02);
  assert!(matches!(decode_var_u64(&over), Err(Error::VarInt)));
  let mut continuation = vec![0x80_u8; 10];
  continuation[9] = 0x80;
  assert!(matches!(decode_var_u64(&continuation), Err(Error::VarInt)));
  assert!(matches!(decode_var_u64(&[0xFF; 10]), Err(Error::VarInt)));
  assert!(matches!(decode_var_u64(&[0x80]), Err(Error::VarInt)));
}

#[test]
fn valid_ten_byte_value_decodes() -> TestResult {
  let mut raw = vec![0xFF_u8; 9];
  raw.push(0x01);
  assert_eq!(decode_var_u64(&raw)?, (u64::MAX, 10));
  Ok(())
}
