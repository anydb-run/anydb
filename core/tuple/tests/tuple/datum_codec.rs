//! Comparable datum vectors and PostgreSQL float ordering.

use std::borrow::Cow;

use anydb_base::Error as AnydbBaseError;
use anydb_spi_type::InetAddr;
use anydb_tuple::{
  Error, KeyDatum, VectorFloat32Ref, decode_bool_i64, decode_key, decode_value,
  encode_inet_key_into, encode_key, encode_key_li, encode_value,
};
use ordkey::decode_f64_arr;

use super::TestResult;

const NIL_TAG: u8 = 0x00;
const BYTEA_TAG: u8 = 0x01;
const COMPACT_BYTEA_TAG: u8 = 0x02;
const INT_TAG: u8 = 0x03;
const UINT_TAG: u8 = 0x04;
const FLOAT_TAG: u8 = 0x05;
const DECIMAL_TAG: u8 = 0x06;
const DURATION_TAG: u8 = 0x07;
const VAR_INT_TAG: u8 = 0x08;
const VAR_UINT_TAG: u8 = 0x09;
const JSON_TAG: u8 = 0x0A;
const VECTOR_FLOAT32_TAG: u8 = 0x14;
const VECTOR_KEY_TAG: u8 = 0x15;

#[test]
fn wire_tag_golden() -> TestResult {
  let decimal = [1_u8, 0, 129];
  let json = [0x04_u8, 0x01];
  let vector = VectorFloat32Ref::from_f32(&[1.0])?;
  let value_li = [
    (KeyDatum::Null, NIL_TAG),
    (KeyDatum::Bytea(Cow::Borrowed(b"x".as_slice())), BYTEA_TAG),
    (KeyDatum::Int(1), INT_TAG),
    (KeyDatum::Uint(1), UINT_TAG),
    (KeyDatum::Float(1.0), FLOAT_TAG),
    (KeyDatum::Decimal(&decimal), DECIMAL_TAG),
    (KeyDatum::Duration(1), DURATION_TAG),
    (KeyDatum::Json(&json), JSON_TAG),
    (KeyDatum::Vector(vector), VECTOR_KEY_TAG),
  ];
  for (value, tag) in value_li {
    let mut out = Vec::new();
    encode_key(&value, &mut out)?;
    assert_eq!(out[0], tag, "{value:?}");
    let mut cursor = out.as_slice();
    assert_eq!(decode_key(&mut cursor)?, value);
    assert!(cursor.is_empty(), "{value:?}");
  }

  for (value, tag) in [
    (KeyDatum::Uint(1), VAR_UINT_TAG),
    (KeyDatum::Bytea(Cow::Borrowed(b"x")), COMPACT_BYTEA_TAG),
  ] {
    let mut out = Vec::new();
    encode_value(&value, &mut out)?;
    assert_eq!(out[0], tag, "{value:?}");
  }

  let value_vector = KeyDatum::Vector(VectorFloat32Ref::from_f32(&[1.0])?);
  let mut value_out = Vec::new();
  encode_value(&value_vector, &mut value_out)?;
  assert_eq!(value_out[0], VECTOR_FLOAT32_TAG);
  let mut value_cursor = value_out.as_slice();
  assert_eq!(decode_value(&mut value_cursor)?, value_vector);
  assert!(value_cursor.is_empty());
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
  let decoded = decode_f64_arr(nan_raw);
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
  ];
  for value in value_li {
    let mut encoded = Vec::new();
    encode_key(&value, &mut encoded)?;
    let mut cursor = encoded.as_slice();
    let decoded = decode_key(&mut cursor)?;
    assert_eq!(value, decoded);
    assert!(cursor.is_empty());
  }

  let mut encoded = Vec::new();
  encode_key(&KeyDatum::Float(f64::NAN), &mut encoded)?;
  let mut cursor = encoded.as_slice();
  assert!(matches!(
    decode_key(&mut cursor)?,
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
    vec![COMPACT_BYTEA_TAG, 10, 104, 101, 108, 108, 111]
  );

  let mut cursor = encoded.as_slice();
  assert_eq!(
    decode_value(&mut cursor)?,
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
    decode_value(&mut cursor)?,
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
    assert_eq!(&decode_value(&mut cursor)?, value);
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
  assert_eq!(encoded, vec![BYTEA_TAG, 97, 98, 99, 0, 0]);

  let mut eight = Vec::new();
  encode_key(
    &KeyDatum::Bytea(Cow::Borrowed(b"12345678".as_slice())),
    &mut eight,
  )?;
  assert_eq!(eight, vec![BYTEA_TAG, 49, 50, 51, 52, 53, 54, 55, 56, 0, 0]);

  let mut with_nul = Vec::new();
  encode_key(
    &KeyDatum::Bytea(Cow::Borrowed(b"a\x00b".as_slice())),
    &mut with_nul,
  )?;
  assert_eq!(with_nul, vec![BYTEA_TAG, 97, 0, 255, 98, 0, 0]);

  let decoded = {
    let mut cursor = encoded.as_slice();
    decode_key(&mut cursor)?
  };
  assert_eq!(decoded, KeyDatum::Bytea(Cow::Owned(b"abc".to_vec())));
  let decoded_nul = {
    let mut cursor = with_nul.as_slice();
    decode_key(&mut cursor)?
  };
  assert_eq!(decoded_nul, KeyDatum::Bytea(Cow::Owned(b"a\x00b".to_vec())));
  Ok(())
}

#[test]
fn decode_multiple_datum() -> TestResult {
  let vector = VectorFloat32Ref::from_f32(&[1.0, 2.0])?;
  let value_li = [
    KeyDatum::Int(7),
    KeyDatum::Bytea(Cow::Borrowed(b"ab".as_slice())),
    KeyDatum::Null,
    KeyDatum::Vector(vector),
  ];
  let mut encoded = Vec::new();
  encode_key_li(&value_li, &mut encoded)?;
  let mut remaining = encoded.as_slice();
  for value in &value_li {
    assert_eq!(&decode_key(&mut remaining)?, value);
  }
  assert!(remaining.is_empty());
  Ok(())
}

#[test]
fn varint_golden() -> TestResult {
  let case_li: [(i64, &[u8]); 4] = [
    (0, &[VAR_INT_TAG, 0]),
    (1, &[VAR_INT_TAG, 2]),
    (-1, &[VAR_INT_TAG, 1]),
    (300, &[VAR_INT_TAG, 0xD8, 0x04]),
  ];
  for (value, expected) in case_li {
    let mut encoded = Vec::new();
    encode_value(&KeyDatum::Int(value), &mut encoded)?;
    assert_eq!(encoded, expected, "{value}");
    let mut cursor = encoded.as_slice();
    assert_eq!(decode_value(&mut cursor)?, KeyDatum::Int(value));
    assert!(cursor.is_empty(), "{value}");
  }
  Ok(())
}

#[test]
fn decimal_and_json_reject_trailing_or_short_payload() {
  let decimal = [1_u8, 0, 129, 0];
  let mut out = Vec::new();
  assert!(matches!(
    encode_key(&KeyDatum::Decimal(&decimal), &mut out),
    Err(Error::Decimal)
  ));

  let json = [0x04_u8, 0x01, 0x00];
  out.clear();
  assert!(matches!(
    encode_key(&KeyDatum::Json(&json), &mut out),
    Err(Error::Json)
  ));

  let short_object = [0x01_u8, 0, 0, 0, 0, 4, 0, 0, 0];
  out.clear();
  assert!(matches!(
    encode_key(&KeyDatum::Json(&short_object), &mut out),
    Err(Error::Json)
  ));
}

#[test]
fn invalid_tag_is_rejected() {
  let mut cursor = [0x7F_u8].as_slice();
  assert!(matches!(
    decode_key(&mut cursor),
    Err(Error::InvalidTag(0x7F))
  ));
}

#[test]
fn decode_rejects_truncated_and_malformed_frame() {
  let bad_eof_li = [
    &[BYTEA_TAG, 1, 2, 3][..],
    &[BYTEA_TAG, 1, 2, 0x00][..],
    &[BYTEA_TAG, 1, 2, 0x00, 0xFE][..],
  ];
  for bad in bad_eof_li {
    let mut cursor = bad;
    assert!(
      matches!(
        decode_key(&mut cursor),
        Err(Error::UnexpectedEof("memcomparable bytes"))
      ),
      "{bad:?}"
    );
  }
}

#[test]
fn truncated_fixed_width_datum_reports_eof() {
  for tag in [INT_TAG, UINT_TAG, FLOAT_TAG, DURATION_TAG] {
    let mut raw = vec![tag];
    raw.extend_from_slice(&[0; 7]);
    let mut cursor = raw.as_slice();
    let error = decode_key(&mut cursor).unwrap_err();
    assert!(matches!(error, Error::UnexpectedEof(_)), "{tag:#04x}");
    assert!(matches!(
      AnydbBaseError::from(error),
      AnydbBaseError::Codec(_)
    ));
  }
}

#[test]
fn varint_rejects_overflow_beyond_u64() -> TestResult {
  let mut raw = [0x80_u8; 10];
  raw[9] = 0x02;
  let mut encoded = Vec::new();
  encoded.push(VAR_INT_TAG);
  encoded.extend_from_slice(&raw);
  let mut cursor = encoded.as_slice();
  assert!(matches!(decode_value(&mut cursor), Err(Error::VarInt)));

  raw[9] = 0x01;
  encoded.truncate(1);
  encoded.extend_from_slice(&raw);
  let mut cursor = encoded.as_slice();
  assert_eq!(decode_value(&mut cursor)?, KeyDatum::Int(1_i64 << 62));
  assert!(cursor.is_empty());
  Ok(())
}

#[test]
fn decimal_rejects_zero_and_oversized_precision() {
  for raw in [&[0_u8, 0][..], &[82_u8, 0][..]] {
    let mut out = Vec::new();
    assert!(matches!(
      encode_key(&KeyDatum::Decimal(raw), &mut out),
      Err(Error::Decimal)
    ));
  }
}

#[test]
fn decode_bool_i64_accepts_only_zero_and_one() {
  assert_eq!(decode_bool_i64(0), Some(false));
  assert_eq!(decode_bool_i64(1), Some(true));
  for bad in [-1_i64, 2, i64::MIN, i64::MAX] {
    assert_eq!(decode_bool_i64(bad), None, "bad={bad}");
  }
}

#[test]
fn vector_key_rejects_noncanonical_negative_zero() -> TestResult {
  let mut key = Vec::new();
  encode_key(
    &KeyDatum::Vector(VectorFloat32Ref::from_f32(&[-0.0])?),
    &mut key,
  )?;
  decode_key(&mut key.as_slice())?;

  // Tamper order section to carry non-canonical `-0.0` bits under ordkey framing.
  let mut bad_order = vec![VECTOR_KEY_TAG];
  ordkey::encode_bytes(&ordkey::encode_f32_arr(-0.0), &mut bad_order);
  bad_order.extend_from_slice(&0.0_f32.to_le_bytes());
  assert!(matches!(
    decode_key(&mut bad_order.as_slice()),
    Err(Error::InvalidLength { .. })
  ));

  // Tamper canonical raw section to carry `-0.0` while order section stays `+0.0`.
  let raw_start = key.len() - 4;
  key[raw_start..].copy_from_slice(&(-0.0_f32).to_le_bytes());
  assert!(matches!(
    decode_key(&mut key.as_slice()),
    Err(Error::InvalidLength { .. })
  ));
  Ok(())
}

#[test]
fn inet_key_preserves_pg_prefix_order() -> TestResult {
  let mut inet_a = Vec::new();
  let mut inet_b = Vec::new();
  encode_inet_key_into(
    InetAddr::V4 {
      addr: [10, 0, 0, 1],
      prefix: 8,
    },
    &mut inet_a,
  )?;
  encode_inet_key_into(
    InetAddr::V4 {
      addr: [10, 0, 0, 0],
      prefix: 32,
    },
    &mut inet_b,
  )?;
  assert!(inet_a < inet_b);
  Ok(())
}
