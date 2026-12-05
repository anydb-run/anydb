//! Comparable datum vectors and PostgreSQL float ordering.

use std::borrow::Cow;

use anydb_base::Error as AnydbBaseError;
use anydb_tuple::{
  Error, KeyDatum, VectorFloat32, decode, decode_comparable_f64, encode_key, encode_key_li,
  encode_value, encode_value_li,
};

const NIL_TAG: u8 = 0x00;
const BYTES_TAG: u8 = 0x01;
const COMPACT_BYTES_TAG: u8 = 0x02;
const INT_TAG: u8 = 0x03;
const UINT_TAG: u8 = 0x04;
const FLOAT_TAG: u8 = 0x05;
const DECIMAL_TAG: u8 = 0x06;
const DURATION_TAG: u8 = 0x07;
const VAR_INT_TAG: u8 = 0x08;
const VAR_UINT_TAG: u8 = 0x09;
const JSON_TAG: u8 = 0x0A;
const VECTOR_FLOAT32_TAG: u8 = 0x14;
const MAX_TAG: u8 = 0xFA;

type TestResult = Result<(), Error>;

#[test]
fn wire_tag_golden() -> TestResult {
  let decimal = [1_u8, 0, 129];
  let json = [0x04_u8, 0x01];
  let vector = VectorFloat32::from_f32(&[1.0])?;
  let value_li = [
    (KeyDatum::Null, NIL_TAG),
    (KeyDatum::Bytea(Cow::Borrowed(b"x".as_slice())), BYTES_TAG),
    (KeyDatum::Int(1), INT_TAG),
    (KeyDatum::Uint(1), UINT_TAG),
    (KeyDatum::Float(1.0), FLOAT_TAG),
    (KeyDatum::Decimal(&decimal), DECIMAL_TAG),
    (KeyDatum::Duration(1), DURATION_TAG),
    (KeyDatum::Json(&json), JSON_TAG),
    (KeyDatum::Vector(vector.as_ref()), VECTOR_FLOAT32_TAG),
    (KeyDatum::Max, MAX_TAG),
  ];
  for (value, tag) in value_li {
    let mut out = Vec::new();
    encode_key(&value, &mut out)?;
    assert_eq!(out[0], tag);
  }

  let mut out = Vec::new();
  encode_value(&KeyDatum::Int(1), &mut out)?;
  assert_eq!(out[0], VAR_INT_TAG);
  out.clear();
  encode_value(&KeyDatum::Uint(1), &mut out)?;
  assert_eq!(out[0], VAR_UINT_TAG);
  out.clear();
  encode_value(&KeyDatum::Bytea(Cow::Borrowed(b"x".as_slice())), &mut out)?;
  assert_eq!(out[0], COMPACT_BYTES_TAG);
  Ok(())
}

#[test]
fn float_order_matches_postgres_nan() -> TestResult {
  let value_li = [
    f64::NEG_INFINITY,
    -1.0,
    -0.0,
    0.0,
    1.0,
    f64::INFINITY,
    f64::NAN,
  ];
  let mut encoded_li: Vec<Vec<u8>> = Vec::new();
  for value in value_li {
    let mut out = Vec::new();
    encode_key(&KeyDatum::Float(value), &mut out)?;
    encoded_li.push(out);
  }
  for pair in encoded_li.windows(2) {
    assert!(pair[0] <= pair[1], "float ordering must be ascending");
  }
  assert_eq!(encoded_li[2], encoded_li[3]);

  let negative_nan = f64::from_bits(0xFFF8_0000_0000_0001);
  assert!(negative_nan.is_nan());
  let mut negative_key = Vec::new();
  encode_key(&KeyDatum::Float(negative_nan), &mut negative_key)?;
  assert_eq!(&negative_key[1..], &encoded_li[6][1..]);
  let mut nan_raw = [0_u8; 8];
  nan_raw.copy_from_slice(&encoded_li[6][1..]);
  let decoded = decode_comparable_f64(u64::from_be_bytes(nan_raw));
  assert!(decoded.is_nan());
  assert!(decoded.is_sign_positive());
  assert!(encoded_li[6] > encoded_li[5]);
  Ok(())
}

#[test]
fn integer_and_float_round_trip() -> TestResult {
  let value_li = [
    KeyDatum::Int(i64::MIN),
    KeyDatum::Int(-1),
    KeyDatum::Int(0),
    KeyDatum::Int(i64::MAX),
    KeyDatum::Uint(u64::MAX),
    KeyDatum::Float(-1.5),
    KeyDatum::Duration(-34),
    KeyDatum::Null,
    KeyDatum::Max,
  ];
  for value in value_li {
    let mut encoded = Vec::new();
    encode_key(&value, &mut encoded)?;
    let mut cursor = encoded.as_slice();
    let decoded = decode(&mut cursor)?;
    assert_eq!(value, decoded);
    assert!(cursor.is_empty());
  }

  let mut encoded = Vec::new();
  encode_key(&KeyDatum::Float(f64::NAN), &mut encoded)?;
  let mut cursor = encoded.as_slice();
  assert!(matches!(
    decode(&mut cursor)?,
    KeyDatum::Float(value) if value.is_nan() && value.is_sign_positive()
  ));
  assert!(cursor.is_empty());
  Ok(())
}

#[test]
fn compact_byte_length_uses_signed_varint() -> TestResult {
  let mut encoded = Vec::new();
  encode_value(
    &KeyDatum::Bytea(Cow::Borrowed(b"hello".as_slice())),
    &mut encoded,
  )?;
  assert_eq!(
    encoded,
    vec![COMPACT_BYTES_TAG, 10, 104, 101, 108, 108, 111]
  );

  let mut cursor = encoded.as_slice();
  assert_eq!(
    decode(&mut cursor)?,
    KeyDatum::Bytea(Cow::Owned(b"hello".to_vec()))
  );
  assert!(cursor.is_empty());
  Ok(())
}

#[test]
fn value_float_preserves_negative_zero() -> TestResult {
  let mut negative = Vec::new();
  encode_value(&KeyDatum::Float(-0.0), &mut negative)?;
  assert_eq!(
    negative,
    vec![FLOAT_TAG, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
  );

  let mut positive = Vec::new();
  encode_value(&KeyDatum::Float(0.0), &mut positive)?;
  assert_eq!(positive, vec![FLOAT_TAG, 0x80, 0, 0, 0, 0, 0, 0, 0]);
  assert_ne!(negative, positive);

  let mut cursor = negative.as_slice();
  assert!(matches!(
    decode(&mut cursor)?,
    KeyDatum::Float(value) if value == 0.0 && value.is_sign_negative()
  ));
  assert!(cursor.is_empty());
  Ok(())
}

#[test]
fn compact_value_round_trip() -> TestResult {
  let value_li = [
    KeyDatum::Bytea(Cow::Borrowed(b"hello".as_slice())),
    KeyDatum::Int(-123_456),
    KeyDatum::Uint(u64::MAX),
  ];
  let mut encoded = Vec::new();
  for value in &value_li {
    encode_value(value, &mut encoded)?;
  }
  let mut cursor = encoded.as_slice();
  for value in &value_li {
    assert_eq!(&decode(&mut cursor)?, value);
  }
  assert!(cursor.is_empty());
  Ok(())
}

#[test]
fn memcomparable_byte_golden() -> TestResult {
  let mut encoded = Vec::new();
  encode_key(
    &KeyDatum::Bytea(Cow::Borrowed(b"abc".as_slice())),
    &mut encoded,
  )?;
  assert_eq!(encoded, vec![BYTES_TAG, 97, 98, 99, 0, 0, 0, 0, 0, 250]);

  let mut eight = Vec::new();
  encode_key(
    &KeyDatum::Bytea(Cow::Borrowed(b"12345678".as_slice())),
    &mut eight,
  )?;
  assert_eq!(
    eight,
    vec![
      BYTES_TAG, 49, 50, 51, 52, 53, 54, 55, 56, 255, 0, 0, 0, 0, 0, 0, 0, 0, 247,
    ]
  );

  let decoded = {
    let mut cursor = encoded.as_slice();
    decode(&mut cursor)?
  };
  assert_eq!(decoded, KeyDatum::Bytea(Cow::Owned(b"abc".to_vec())));
  Ok(())
}

#[test]
fn decode_multiple_datum() -> TestResult {
  let vector = VectorFloat32::from_f32(&[1.0, 2.0])?;
  let value_li = [
    KeyDatum::Int(7),
    KeyDatum::Bytea(Cow::Borrowed(b"ab".as_slice())),
    KeyDatum::Null,
    KeyDatum::Max,
    KeyDatum::Vector(vector.as_ref()),
  ];
  let mut encoded = Vec::new();
  encode_key_li(&value_li, &mut encoded)?;
  let mut remaining = encoded.as_slice();
  for value in &value_li {
    assert_eq!(&decode(&mut remaining)?, value);
  }
  assert!(remaining.is_empty());
  Ok(())
}

#[test]
fn varint_golden() -> TestResult {
  let mut encoded = Vec::new();
  encode_value(&KeyDatum::Int(0), &mut encoded)?;
  assert_eq!(encoded, vec![VAR_INT_TAG, 0]);

  encoded.clear();
  encode_value(&KeyDatum::Int(1), &mut encoded)?;
  assert_eq!(encoded, vec![VAR_INT_TAG, 2]);

  encoded.clear();
  encode_value(&KeyDatum::Int(-1), &mut encoded)?;
  assert_eq!(encoded, vec![VAR_INT_TAG, 1]);

  encoded.clear();
  encode_value(&KeyDatum::Int(300), &mut encoded)?;
  assert_eq!(encoded, vec![VAR_INT_TAG, 0xD8, 0x04]);
  let mut cursor = encoded.as_slice();
  assert_eq!(decode(&mut cursor)?, KeyDatum::Int(300));
  assert!(cursor.is_empty());
  Ok(())
}

#[test]
fn decimal_and_json_payload() -> TestResult {
  let decimal = [1_u8, 0, 129];
  let json = [0x04_u8, 0x01];
  for value in [KeyDatum::Decimal(&decimal), KeyDatum::Json(&json)] {
    let mut encoded = Vec::new();
    encode_key(&value, &mut encoded)?;
    let mut cursor = encoded.as_slice();
    assert_eq!(decode(&mut cursor)?, value);
    assert!(cursor.is_empty());
  }
  Ok(())
}

#[test]
fn decimal_and_json_reject_trailing_or_short_payload() {
  let decimal = [1_u8, 0, 129, 0];
  let mut out = Vec::new();
  assert!(encode_key(&KeyDatum::Decimal(&decimal), &mut out).is_err());

  let json = [0x04_u8, 0x01, 0x00];
  out.clear();
  assert!(encode_key(&KeyDatum::Json(&json), &mut out).is_err());

  let short_object = [0x01_u8, 0, 0, 0, 0, 4, 0, 0, 0];
  out.clear();
  assert!(encode_key(&KeyDatum::Json(&short_object), &mut out).is_err());
}

#[test]
fn vector_rejects_non_finite() {
  assert!(VectorFloat32::from_f32(&[1.0, f32::NAN]).is_err());
  assert!(VectorFloat32::from_f32(&[1.0, f32::INFINITY]).is_err());
  assert!(VectorFloat32::from_f32(&[1.0, f32::NEG_INFINITY]).is_err());
}

#[test]
fn invalid_tag_is_rejected() {
  let mut cursor = [0x7F_u8].as_slice();
  assert!(decode(&mut cursor).is_err());
}

#[test]
fn decode_rejects_truncated_and_malformed_frame() {
  let bad_li = [
    &[BYTES_TAG, 1, 2, 3][..],
    &[BYTES_TAG, 1, 2, 3, 4, 5, 6, 7, 8, 0xFF][..],
    &[BYTES_TAG, 1, 2, 3, 4, 5, 6, 7, 8, 0x00][..],
  ];
  for bad in bad_li {
    let mut cursor = bad;
    assert!(decode(&mut cursor).is_err(), "{bad:?}");
  }
}

#[test]
fn truncated_fixed_width_datum_reports_eof() {
  for tag in [INT_TAG, UINT_TAG, FLOAT_TAG, DURATION_TAG] {
    let mut raw = vec![tag];
    raw.extend_from_slice(&[0; 7]);
    let mut cursor = raw.as_slice();
    let error = decode(&mut cursor).unwrap_err();
    assert!(matches!(error, Error::UnexpectedEof(_)), "{tag:#04x}");
    assert!(matches!(
      AnydbBaseError::from(error),
      AnydbBaseError::Codec(_)
    ));
  }
}

#[test]
fn varint_rejects_overflow_above_64_bits() -> TestResult {
  let mut raw = [0x80_u8; 10];
  raw[9] = 0x02;
  let mut encoded = Vec::new();
  encoded.push(VAR_INT_TAG);
  encoded.extend_from_slice(&raw);
  let mut cursor = encoded.as_slice();
  assert!(decode(&mut cursor).is_err());

  raw[9] = 0x01;
  encoded.truncate(1);
  encoded.extend_from_slice(&raw);
  let mut cursor = encoded.as_slice();
  assert_eq!(decode(&mut cursor)?, KeyDatum::Int(1_i64 << 62));
  assert!(cursor.is_empty());
  Ok(())
}

#[test]
fn lone_bytes_tag_decodes_as_min() -> TestResult {
  let mut cursor = [BYTES_TAG].as_slice();
  assert_eq!(decode(&mut cursor)?, KeyDatum::Min);
  assert!(cursor.is_empty());
  Ok(())
}

#[test]
fn min_must_be_the_last_datum() -> TestResult {
  let bad = [KeyDatum::Min, KeyDatum::Int(7)];
  let mut out = Vec::new();
  assert!(matches!(
    encode_key_li(&bad, &mut out),
    Err(Error::MinNotLast)
  ));
  assert!(matches!(
    encode_value_li(&bad, &mut out),
    Err(Error::MinNotLast)
  ));
  assert!(encode_key_li(&[KeyDatum::Min], &mut out).is_ok());
  Ok(())
}

#[test]
fn decimal_rejects_zero_and_oversized_precision() {
  for raw in [&[0_u8, 0][..], &[82_u8, 0][..]] {
    let mut out = Vec::new();
    assert!(encode_key(&KeyDatum::Decimal(raw), &mut out).is_err());
  }
}
