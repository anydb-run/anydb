//! Strong-domain datum decoding and non-allocating width measurement.

use std::borrow::Cow;

use anydb_tuple::{
  BYTEA_TAG, INT_TAG, KeyDatum, UINT_TAG, VectorFloat32Ref, decode_key, decode_value,
  encode_decimal, encode_key, encode_value, key_datum_len, value_datum_len,
};

use super::TestResult;

const COMPACT_BYTEA_TAG: u8 = 0x02;
const VAR_INT_TAG: u8 = 0x08;
const VAR_UINT_TAG: u8 = 0x09;
const VECTOR_FLOAT32_TAG: u8 = 0x14;
const VECTOR_KEY_TAG: u8 = 0x15;

#[test]
fn key_form_widths_match_the_encoder() -> TestResult {
  let mut numeric = Vec::new();
  encode_decimal(b"123.45", &mut numeric)?;
  for value in [
    KeyDatum::Null,
    KeyDatum::Int(i64::MIN),
    KeyDatum::Uint(u64::MAX),
    KeyDatum::Float(-1.5),
    KeyDatum::Duration(-7),
    KeyDatum::Bytea(Cow::Borrowed(b"")),
    KeyDatum::Bytea(Cow::Borrowed(b"abcdefghij")),
    KeyDatum::Decimal(&numeric),
    KeyDatum::Json(&[0x04, 0x01]),
    KeyDatum::Vector(VectorFloat32Ref::from_f32(&[1.5, -2.5])?),
  ] {
    let mut encoded = Vec::new();
    encode_key(&value, &mut encoded)?;
    assert_eq!(key_datum_len(&encoded)?, encoded.len(), "{value:?}");
    let mut cursor = encoded.as_slice();
    assert_eq!(decode_key(&mut cursor)?, value, "{value:?}");
    assert!(cursor.is_empty(), "{value:?}");
  }
  Ok(())
}

#[test]
fn value_form_widths_match_the_encoder() -> TestResult {
  let mut numeric = Vec::new();
  encode_decimal(b"123.45", &mut numeric)?;
  for value in [
    KeyDatum::Null,
    KeyDatum::Int(-9),
    KeyDatum::Uint(9),
    KeyDatum::Float(2.5),
    KeyDatum::Duration(12),
    KeyDatum::Bytea(Cow::Borrowed(b"hello")),
    KeyDatum::Decimal(&numeric),
    KeyDatum::Json(&[0x04, 0x01]),
    KeyDatum::Vector(VectorFloat32Ref::from_f32(&[1.5, -2.5])?),
  ] {
    let mut encoded = Vec::new();
    encode_value(&value, &mut encoded)?;
    assert_eq!(value_datum_len(&encoded)?, encoded.len(), "{value:?}");
    let mut cursor = encoded.as_slice();
    assert_eq!(decode_value(&mut cursor)?, value, "{value:?}");
    assert!(cursor.is_empty(), "{value:?}");
  }
  Ok(())
}

#[test]
fn strong_domain_rejects_cross_domain_tags_and_sentinels() -> TestResult {
  let vector = VectorFloat32Ref::from_f32(&[1.0, 2.0])?;
  let mut value_only_li = Vec::new();
  for value in [
    KeyDatum::Int(-7),
    KeyDatum::Uint(42),
    KeyDatum::Bytea(Cow::Borrowed(b"abc")),
    KeyDatum::Vector(vector),
  ] {
    let mut encoded = Vec::new();
    encode_value(&value, &mut encoded)?;
    value_only_li.push(encoded);
  }
  assert_eq!(
    value_only_li.iter().map(|raw| raw[0]).collect::<Vec<_>>(),
    vec![
      VAR_INT_TAG,
      VAR_UINT_TAG,
      COMPACT_BYTEA_TAG,
      VECTOR_FLOAT32_TAG
    ]
  );
  for raw in value_only_li {
    assert!(
      key_datum_len(&raw).is_err(),
      "key_datum_len accepted {raw:?}"
    );
    let mut cursor = raw.as_slice();
    assert!(
      decode_key(&mut cursor).is_err(),
      "decode_key accepted {raw:?}"
    );
  }
  for sentinel in [vec![BYTEA_TAG], vec![0xFA]] {
    assert!(
      key_datum_len(&sentinel).is_err(),
      "key_datum_len accepted sentinel {sentinel:?}"
    );
    let mut cursor = sentinel.as_slice();
    assert!(
      decode_key(&mut cursor).is_err(),
      "decode_key accepted sentinel {sentinel:?}"
    );
  }

  let mut key_only_li = Vec::new();
  for value in [
    KeyDatum::Int(-7),
    KeyDatum::Uint(42),
    KeyDatum::Bytea(Cow::Borrowed(b"abc")),
    KeyDatum::Vector(vector),
  ] {
    let mut encoded = Vec::new();
    encode_key(&value, &mut encoded)?;
    key_only_li.push(encoded);
  }
  assert_eq!(
    key_only_li.iter().map(|raw| raw[0]).collect::<Vec<_>>(),
    vec![INT_TAG, UINT_TAG, BYTEA_TAG, VECTOR_KEY_TAG]
  );
  for raw in key_only_li {
    assert!(
      value_datum_len(&raw).is_err(),
      "value_datum_len accepted {raw:?}"
    );
    let mut cursor = raw.as_slice();
    assert!(
      decode_value(&mut cursor).is_err(),
      "decode_value accepted {raw:?}"
    );
  }
  for sentinel in [vec![BYTEA_TAG], vec![0xFA]] {
    assert!(
      value_datum_len(&sentinel).is_err(),
      "value_datum_len accepted sentinel {sentinel:?}"
    );
    let mut cursor = sentinel.as_slice();
    assert!(
      decode_value(&mut cursor).is_err(),
      "decode_value accepted sentinel {sentinel:?}"
    );
  }

  Ok(())
}

#[test]
fn truncated_datums_are_rejected() -> TestResult {
  assert!(key_datum_len(&[]).is_err());
  assert!(value_datum_len(&[]).is_err());
  assert!(key_datum_len(&[0x03, 1, 2]).is_err());
  assert!(key_datum_len(&[0x01, 1, 2]).is_err());
  // Truncated COMPACT_BYTEA_TAG payload must fail bounds validation instead of returning OOB width.
  let mut compact = Vec::new();
  encode_value(&KeyDatum::Bytea(Cow::Borrowed(b"hello")), &mut compact)?;
  compact.pop();
  assert!(value_datum_len(&compact).is_err());

  // Multi-byte varint COMPACT_BYTEA_TAG: exact width succeeds, truncated fails.
  let long_byte_li = vec![b'x'; 200];
  let mut multi = Vec::new();
  encode_value(&KeyDatum::Bytea(Cow::Borrowed(&long_byte_li)), &mut multi)?;
  assert_eq!(value_datum_len(&multi)?, multi.len());
  multi.pop();
  assert!(value_datum_len(&multi).is_err());

  // Negative zigzag varint length (0x01 => -1) under COMPACT_BYTEA_TAG must be rejected.
  assert!(value_datum_len(&[0x02, 0x01, 0x00]).is_err());
  Ok(())
}

#[test]
fn decimal_width_and_decoding_reject_the_same_short_payload() {
  let raw = [0x06, 1, 0];
  let mut key = raw.as_slice();
  let mut value = raw.as_slice();
  assert!(key_datum_len(&raw).is_err());
  assert!(value_datum_len(&raw).is_err());
  assert!(decode_key(&mut key).is_err());
  assert!(decode_value(&mut value).is_err());
  assert_eq!(key, raw);
  assert_eq!(value, raw);
}
