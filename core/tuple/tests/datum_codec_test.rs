//! Comparable datum vector and PostgreSQL float ordering.

use std::borrow::Cow;

use anydb_tuple::{
  BYTES_TAG, COMPACT_BYTES_TAG, DECIMAL_TAG, DURATION_TAG, Error, FLOAT_TAG, INT_TAG, JSON_TAG,
  KeyDatum, MAX_TAG, NIL_TAG, UINT_TAG, VAR_INT_TAG, VAR_UINT_TAG, VECTOR_FLOAT32_TAG,
  VectorFloat32, decode, decode_comparable_f64, decode_var_i64, decode_var_u64,
  encode_comparable_f64, encode_key, encode_key_li, encode_value, encode_value_li, split_datum,
};

type TestResult = Result<(), anydb_tuple::Error>;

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
  assert_eq!(
    encode_comparable_f64(negative_nan),
    encode_comparable_f64(f64::NAN)
  );
  let decoded = decode_comparable_f64(encode_comparable_f64(f64::NAN));
  assert!(decoded.is_nan());
  assert!(decoded.is_sign_positive());
  assert!(encode_comparable_f64(f64::NAN) > encode_comparable_f64(f64::INFINITY));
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
fn split_multiple_datum() -> TestResult {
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
    let (head, tail) = split_datum(remaining)?;
    remaining = tail;
    let mut head_cursor = head;
    assert_eq!(&decode(&mut head_cursor)?, value);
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
  assert_eq!(decode_var_i64(&encoded[1..])?, (300, 2));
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
  assert!(split_datum(&[0x7F]).is_err());
}

#[test]
fn split_datum_rejects_truncated_and_malformed_frame() {
  let bad_li = [
    &[BYTES_TAG, 1, 2, 3][..],
    &[BYTES_TAG, 1, 2, 3, 4, 5, 6, 7, 8, 0xFF][..],
    &[BYTES_TAG, 1, 2, 3, 4, 5, 6, 7, 8, 0x00][..],
  ];
  for bad in bad_li {
    assert!(split_datum(bad).is_err(), "{bad:?}");
  }
}

#[test]
fn varint_rejects_overflow_above_64_bits() -> TestResult {
  let mut raw = [0x80_u8; 10];
  raw[9] = 0x02;
  assert!(decode_var_u64(&raw).is_err());
  raw[9] = 0x01;
  assert_eq!(decode_var_u64(&raw)?, (1_u64 << 63, 10));
  Ok(())
}

#[test]
fn lone_bytes_tag_decodes_as_min() -> TestResult {
  let mut cursor = [BYTES_TAG].as_slice();
  assert_eq!(decode(&mut cursor)?, KeyDatum::Min);
  assert!(cursor.is_empty());

  let (head, tail) = split_datum(&[BYTES_TAG])?;
  assert_eq!(head, &[BYTES_TAG]);
  assert!(tail.is_empty());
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
