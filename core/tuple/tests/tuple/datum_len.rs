//! Non-allocating datum measurement agrees with the encoder.

use std::borrow::Cow;

use anydb_tuple::{
  KeyDatum, VectorFloat32Ref, datum_len, encode_decimal, encode_key, encode_value,
};

use super::TestResult;

#[test]
fn key_form_widths_match_the_encoder() -> TestResult {
  let mut numeric = Vec::new();
  encode_decimal(b"123.45", &mut numeric)?;
  for value in [
    KeyDatum::Null,
    KeyDatum::Min,
    KeyDatum::Max,
    KeyDatum::Int(i64::MIN),
    KeyDatum::Uint(u64::MAX),
    KeyDatum::Float(-1.5),
    KeyDatum::Duration(-7),
    KeyDatum::Bytea(Cow::Borrowed(b"")),
    KeyDatum::Bytea(Cow::Borrowed(b"abcdefghij")),
    KeyDatum::Decimal(&numeric),
    KeyDatum::Vector(VectorFloat32Ref::from_f32(&[1.5, -2.5])?),
  ] {
    let mut encoded = Vec::new();
    encode_key(&value, &mut encoded)?;
    assert_eq!(datum_len(&encoded)?, encoded.len(), "{value:?}");
  }
  Ok(())
}

#[test]
fn value_form_widths_match_the_encoder() -> TestResult {
  for value in [
    KeyDatum::Null,
    KeyDatum::Int(-9),
    KeyDatum::Uint(9),
    KeyDatum::Bytea(Cow::Borrowed(b"hello")),
  ] {
    let mut encoded = Vec::new();
    encode_value(&value, &mut encoded)?;
    assert_eq!(datum_len(&encoded)?, encoded.len());
  }
  Ok(())
}

#[test]
fn truncated_datums_are_rejected() -> TestResult {
  assert!(datum_len(&[]).is_err());
  assert!(datum_len(&[0x03, 1, 2]).is_err());
  assert!(datum_len(&[0x01, 1, 2]).is_err());
  // Truncated COMPACT_BYTEA_TAG payload must fail bounds validation instead of returning OOB width.
  let mut compact = Vec::new();
  encode_value(&KeyDatum::Bytea(Cow::Borrowed(b"hello")), &mut compact)?;
  compact.pop();
  assert!(datum_len(&compact).is_err());

  // Multi-byte varint COMPACT_BYTEA_TAG: exact width succeeds, truncated fails.
  let long_byte_li = vec![b'x'; 200];
  let mut multi = Vec::new();
  encode_value(&KeyDatum::Bytea(Cow::Borrowed(&long_byte_li)), &mut multi)?;
  assert_eq!(datum_len(&multi)?, multi.len());
  multi.pop();
  assert!(datum_len(&multi).is_err());

  // Negative zigzag varint length (0x01 => -1) under COMPACT_BYTEA_TAG must be rejected.
  assert!(datum_len(&[0x02, 0x01, 0x00]).is_err());
  Ok(())
}
