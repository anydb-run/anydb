//! Comparable datum vectors and PostgreSQL float ordering.

use std::borrow::Cow;

use anydb_base::Error as AnydbBaseError;
use anydb_spi_type::InetAddr;
use anydb_tuple::{
  Error, KeyDatum, VectorFloat32Ref, VectorFloat32Val, decode_bool_i64, decode_key, decode_value,
  encode_inet_key_into, encode_key, encode_key_li, encode_value, key_datum_len,
};
use ordkey::{decode_f64_arr, encode_f64_arr};

use super::TestResult;

const NIL_TAG: u8 = 0x00;
const BYTEA_TAG: u8 = 0x01;
const COMPACT_BYTEA_TAG: u8 = 0x02;
const INT_TAG: u8 = 0x03;
const UINT_TAG: u8 = 0x04;
const FLOAT_TAG: u8 = 0x05;
const VAR_INT_TAG: u8 = 0x08;
const VAR_UINT_TAG: u8 = 0x09;
const VECTOR_FLOAT32_TAG: u8 = 0x14;
const VECTOR_KEY_TAG: u8 = 0x15;

#[test]
fn wire_tag_golden() -> TestResult {
  let vector = VectorFloat32Ref::from_f32(&[1.0])?;
  let value_li = [
    (KeyDatum::Null, NIL_TAG),
    (KeyDatum::Bytea(Cow::Borrowed(b"x".as_slice())), BYTEA_TAG),
    (KeyDatum::Int(1), INT_TAG),
    (KeyDatum::Uint(1), UINT_TAG),
    (KeyDatum::Float(1.0), FLOAT_TAG),
    (KeyDatum::Vector(vector.into()), VECTOR_KEY_TAG),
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

  let value_vector = KeyDatum::Vector(VectorFloat32Ref::from_f32(&[1.0])?.into());
  let mut value_out = Vec::new();
  encode_value(&value_vector, &mut value_out)?;
  assert_eq!(value_out[0], VECTOR_FLOAT32_TAG);
  let mut value_cursor = value_out.as_slice();
  let decoded_value = decode_value(&mut value_cursor)?;
  assert!(matches!(
    decoded_value,
    KeyDatum::Vector(VectorFloat32Val::Borrowed(_))
  ));
  assert_eq!(decoded_value, value_vector);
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
fn compact_byte_length_uses_unsigned_varint() -> TestResult {
  let mut encoded = Vec::new();
  encode_value(
    &KeyDatum::Bytea(Cow::Borrowed(b"hello".as_slice())),
    &mut encoded,
  )?;
  assert_eq!(encoded, vec![COMPACT_BYTEA_TAG, 5, 104, 101, 108, 108, 111]);

  let mut cursor = encoded.as_slice();
  assert_eq!(
    decode_value(&mut cursor)?,
    KeyDatum::Bytea(Cow::Owned(b"hello".to_vec()))
  );
  assert!(cursor.is_empty());

  // 64-byte payload fits in a 1-byte unsigned varint (0x40), not 2-byte zigzag.
  let payload_64 = vec![b'a'; 64];
  let mut encoded_64 = Vec::new();
  encode_value(
    &KeyDatum::Bytea(Cow::Borrowed(&payload_64)),
    &mut encoded_64,
  )?;
  assert_eq!(encoded_64[0], COMPACT_BYTEA_TAG);
  assert_eq!(encoded_64[1], 64);
  assert_eq!(encoded_64.len(), 66);
  let mut cursor_64 = encoded_64.as_slice();
  assert_eq!(
    decode_value(&mut cursor_64)?,
    KeyDatum::Bytea(Cow::Borrowed(payload_64.as_slice()))
  );
  assert!(cursor_64.is_empty());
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
    KeyDatum::Vector(vector.into()),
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
  let int_case_li: [(i64, &[u8]); 4] = [
    (0, &[VAR_INT_TAG, 0]),
    (1, &[VAR_INT_TAG, 2]),
    (-1, &[VAR_INT_TAG, 1]),
    (300, &[VAR_INT_TAG, 0xD8, 0x04]),
  ];
  for (value, expected) in int_case_li {
    let mut encoded = Vec::new();
    encode_value(&KeyDatum::Int(value), &mut encoded)?;
    assert_eq!(encoded, expected, "{value}");
    let mut cursor = encoded.as_slice();
    assert_eq!(decode_value(&mut cursor)?, KeyDatum::Int(value));
    assert!(cursor.is_empty(), "{value}");
  }

  let uint_case_li: [(u64, &[u8]); 6] = [
    (0, &[VAR_UINT_TAG, 0x00]),
    (1, &[VAR_UINT_TAG, 0x01]),
    (127, &[VAR_UINT_TAG, 0x7F]),
    (128, &[VAR_UINT_TAG, 0x80, 0x01]),
    (300, &[VAR_UINT_TAG, 0xAC, 0x02]),
    (
      u64::MAX,
      &[
        VAR_UINT_TAG,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0xFF,
        0x01,
      ],
    ),
  ];
  for (value, expected) in uint_case_li {
    let mut encoded = Vec::new();
    encode_value(&KeyDatum::Uint(value), &mut encoded)?;
    assert_eq!(encoded, expected, "{value}");
    let mut cursor = encoded.as_slice();
    assert_eq!(decode_value(&mut cursor)?, KeyDatum::Uint(value));
    assert!(cursor.is_empty(), "{value}");
  }
  Ok(())
}

#[test]
fn invalid_and_removed_tikv_tags_are_rejected() {
  for bad_tag in [0x06_u8, 0x07, 0x0A, 0x7F] {
    let raw = [bad_tag, 0x01, 0x02, 0x03];
    let mut key_cursor = raw.as_slice();
    let mut val_cursor = raw.as_slice();
    assert!(
      matches!(decode_key(&mut key_cursor), Err(Error::InvalidTag(tag)) if tag == bad_tag),
      "decode_key accepted {bad_tag:#04x}"
    );
    assert!(
      matches!(decode_value(&mut val_cursor), Err(Error::InvalidTag(tag)) if tag == bad_tag),
      "decode_value accepted {bad_tag:#04x}"
    );
    assert_eq!(key_cursor, raw.as_slice());
    assert_eq!(val_cursor, raw.as_slice());
  }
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
  for tag in [INT_TAG, UINT_TAG, FLOAT_TAG] {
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
  for tag in [VAR_INT_TAG, VAR_UINT_TAG] {
    let mut encoded = Vec::new();
    encoded.push(tag);
    encoded.extend_from_slice(&raw);
    encode_value(&KeyDatum::Int(7), &mut encoded)?;
    let mut cursor = encoded.as_slice();
    assert!(matches!(decode_value(&mut cursor), Err(Error::VarInt)));
    assert_eq!(cursor, encoded.as_slice());
  }

  raw[9] = 0x01;
  let mut encoded = Vec::new();
  encoded.push(VAR_INT_TAG);
  encoded.extend_from_slice(&raw);
  let mut cursor = encoded.as_slice();
  assert_eq!(decode_value(&mut cursor)?, KeyDatum::Int(1_i64 << 62));
  assert!(cursor.is_empty());

  encoded.clear();
  encoded.push(VAR_UINT_TAG);
  encoded.extend_from_slice(&raw);
  let mut uint_cursor = encoded.as_slice();
  assert_eq!(decode_value(&mut uint_cursor)?, KeyDatum::Uint(1_u64 << 63));
  assert!(uint_cursor.is_empty());
  Ok(())
}

#[test]
fn varint_rejects_truncated_without_advancing_cursor() -> TestResult {
  let truncated_case_li: [&[u8]; 4] = [
    &[VAR_INT_TAG],
    &[VAR_UINT_TAG],
    &[VAR_INT_TAG, 0xD8],
    &[VAR_UINT_TAG, 0xAC],
  ];
  for raw in truncated_case_li {
    let mut cursor = raw;
    assert!(
      matches!(decode_value(&mut cursor), Err(Error::VarInt)),
      "{raw:?}"
    );
    assert_eq!(cursor, raw, "{raw:?}");
  }

  // Segmented input: truncated first varint segment leaves cursor intact and next segment decodes.
  let mut next_seg = Vec::new();
  encode_value(&KeyDatum::Uint(99), &mut next_seg)?;
  for first_value in [KeyDatum::Int(300), KeyDatum::Uint(300)] {
    let mut first_seg = Vec::new();
    encode_value(&first_value, &mut first_seg)?;
    let truncated = &first_seg[..first_seg.len() - 1];
    let mut first_cursor = truncated;
    assert!(matches!(
      decode_value(&mut first_cursor),
      Err(Error::VarInt)
    ));
    assert_eq!(first_cursor, truncated);

    let mut next_cursor = next_seg.as_slice();
    assert_eq!(decode_value(&mut next_cursor)?, KeyDatum::Uint(99));
    assert!(next_cursor.is_empty());
  }

  // Concatenated input: truncated varint followed by NULL or 10th-byte overflow fails without consuming next field.
  for prefix in [&[VAR_INT_TAG, 0xD8][..], &[VAR_UINT_TAG, 0xAC][..]] {
    let mut combined = prefix.to_vec();
    encode_value(&KeyDatum::Null, &mut combined)?;
    let mut cursor = combined.as_slice();
    assert!(matches!(decode_value(&mut cursor), Err(Error::VarInt)));
    assert_eq!(cursor, combined.as_slice());
  }

  for tag in [VAR_INT_TAG, VAR_UINT_TAG] {
    let mut combined = vec![tag];
    combined.extend_from_slice(&[0x80_u8; 10]);
    encode_value(&KeyDatum::Int(7), &mut combined)?;
    let mut cursor = combined.as_slice();
    assert!(matches!(decode_value(&mut cursor), Err(Error::VarInt)));
    assert_eq!(cursor, combined.as_slice());
  }
  Ok(())
}

#[test]
fn varint_contiguous_and_segmented_decode_match() -> TestResult {
  let value_li = [
    KeyDatum::Int(0),
    KeyDatum::Uint(0),
    KeyDatum::Int(-1),
    KeyDatum::Int(300),
    KeyDatum::Uint(300),
    KeyDatum::Int(i64::MIN),
    KeyDatum::Int(i64::MAX),
    KeyDatum::Uint(u64::MAX),
    KeyDatum::Null,
    KeyDatum::Bytea(Cow::Borrowed(b"tail".as_slice())),
  ];

  let mut contiguous = Vec::new();
  let mut segment_li = Vec::with_capacity(value_li.len());
  for value in &value_li {
    encode_value(value, &mut contiguous)?;
    let mut seg = Vec::new();
    encode_value(value, &mut seg)?;
    segment_li.push(seg);
  }

  let mut contiguous_cursor = contiguous.as_slice();
  let mut from_contiguous = Vec::with_capacity(value_li.len());
  while !contiguous_cursor.is_empty() {
    from_contiguous.push(decode_value(&mut contiguous_cursor)?);
  }
  assert!(contiguous_cursor.is_empty());

  let mut from_segmented = Vec::with_capacity(value_li.len());
  for seg in &segment_li {
    let mut seg_cursor = seg.as_slice();
    from_segmented.push(decode_value(&mut seg_cursor)?);
    assert!(seg_cursor.is_empty());
  }

  assert_eq!(from_contiguous, from_segmented);
  assert_eq!(from_contiguous, value_li);
  Ok(())
}

#[test]
fn varint_rejects_noncanonical_trailing_zero() -> TestResult {
  let noncanonical_li: [&[u8]; 2] = [&[0x80, 0x00], &[0x81, 0x80, 0x00]];
  for tag in [VAR_INT_TAG, VAR_UINT_TAG] {
    for body in noncanonical_li {
      let mut encoded = Vec::with_capacity(1 + body.len() + 2);
      encoded.push(tag);
      encoded.extend_from_slice(body);
      let mut cursor = encoded.as_slice();
      assert!(
        matches!(decode_value(&mut cursor), Err(Error::VarInt)),
        "tag={tag:#04x}, body={body:?}"
      );
      assert_eq!(cursor, encoded.as_slice());

      encode_value(&KeyDatum::Int(42), &mut encoded)?;
      let mut with_tail_cursor = encoded.as_slice();
      assert!(
        matches!(decode_value(&mut with_tail_cursor), Err(Error::VarInt)),
        "tag={tag:#04x}, body={body:?}"
      );
      assert_eq!(with_tail_cursor, encoded.as_slice());
    }
  }
  Ok(())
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
    &KeyDatum::Vector(VectorFloat32Ref::from_f32(&[-0.0])?.into()),
    &mut key,
  )?;
  let mut cursor = key.as_slice();
  let KeyDatum::Vector(VectorFloat32Val::Owned(decoded)) = decode_key(&mut cursor)? else {
    return Err(Error::VectorLength(0));
  };
  assert!(cursor.is_empty());
  assert_eq!(decoded.as_raw(), 0.0_f32.to_le_bytes());

  // Tamper order section to carry non-canonical `-0.0` bits under ordkey framing.
  let mut bad_order = vec![VECTOR_KEY_TAG];
  ordkey::encode_bytes(&ordkey::encode_f32_arr(-0.0), &mut bad_order);
  assert!(matches!(
    decode_key(&mut bad_order.as_slice()),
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

#[test]
fn float_key_rejects_non_canonical_negative_zero_and_nans() {
  for non_canonical in [
    -0.0_f64,
    f64::from_bits(0xFFF8_0000_0000_0001),
    f64::from_bits(0x7FF8_0000_0000_0001),
    f64::from_bits(0x7FF0_0000_0000_0001),
  ] {
    let mut raw = vec![FLOAT_TAG];
    raw.extend_from_slice(&encode_f64_arr(non_canonical));
    assert!(matches!(
      decode_key(&mut raw.as_slice()),
      Err(Error::InvalidLength {
        kind: "float key payload",
        actual: 8
      })
    ));
    assert!(matches!(
      key_datum_len(&raw),
      Err(Error::InvalidLength {
        kind: "float key payload",
        actual: 8
      })
    ));
  }
}
