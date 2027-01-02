//! Strong-domain datum decoding and non-allocating width measurement.

use std::borrow::Cow;

use anydb_tuple::{
  BYTEA_TAG, Error, INT_TAG, KeyDatum, UINT_TAG, VectorFloat32Ref, decode_key, decode_value,
  encode_key, encode_value, key_datum_len, value_datum_len,
};

use super::TestResult;

const COMPACT_BYTEA_TAG: u8 = 0x02;
const VAR_INT_TAG: u8 = 0x08;
const VAR_UINT_TAG: u8 = 0x09;
const VECTOR_FLOAT32_TAG: u8 = 0x14;
const VECTOR_KEY_TAG: u8 = 0x15;

#[test]
fn key_form_widths_match_the_encoder() -> TestResult {
  for value in [
    KeyDatum::Null,
    KeyDatum::Int(i64::MIN),
    KeyDatum::Uint(u64::MAX),
    KeyDatum::Float(-1.5),
    KeyDatum::Bytea(Cow::Borrowed(b"")),
    KeyDatum::Bytea(Cow::Borrowed(b"abcdefghij")),
    KeyDatum::Vector(VectorFloat32Ref::from_f32(&[1.5, -2.5])?.into()),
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
  for value in [
    KeyDatum::Null,
    KeyDatum::Int(-9),
    KeyDatum::Uint(9),
    KeyDatum::Float(2.5),
    KeyDatum::Bytea(Cow::Borrowed(b"hello")),
    KeyDatum::Vector(VectorFloat32Ref::from_f32(&[1.5, -2.5])?.into()),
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
    KeyDatum::Vector(vector.into()),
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
      matches!(key_datum_len(&raw), Err(Error::InvalidTag(_))),
      "key_datum_len accepted {raw:?}"
    );
    let mut cursor = raw.as_slice();
    assert!(
      matches!(decode_key(&mut cursor), Err(Error::InvalidTag(_))),
      "decode_key accepted {raw:?}"
    );
  }
  assert!(matches!(
    key_datum_len(&[BYTEA_TAG]),
    Err(Error::UnexpectedEof("memcomparable bytes"))
  ));
  assert!(matches!(
    decode_key(&mut [BYTEA_TAG].as_slice()),
    Err(Error::UnexpectedEof("memcomparable bytes"))
  ));
  assert!(matches!(
    key_datum_len(&[0xFA]),
    Err(Error::InvalidTag(0xFA))
  ));
  assert!(matches!(
    decode_key(&mut [0xFA].as_slice()),
    Err(Error::InvalidTag(0xFA))
  ));

  let mut key_only_li = Vec::new();
  for value in [
    KeyDatum::Int(-7),
    KeyDatum::Uint(42),
    KeyDatum::Bytea(Cow::Borrowed(b"abc")),
    KeyDatum::Vector(vector.into()),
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
      matches!(value_datum_len(&raw), Err(Error::InvalidTag(_))),
      "value_datum_len accepted {raw:?}"
    );
    let mut cursor = raw.as_slice();
    assert!(
      matches!(decode_value(&mut cursor), Err(Error::InvalidTag(_))),
      "decode_value accepted {raw:?}"
    );
  }
  assert!(matches!(
    value_datum_len(&[BYTEA_TAG]),
    Err(Error::InvalidTag(BYTEA_TAG))
  ));
  assert!(matches!(
    decode_value(&mut [BYTEA_TAG].as_slice()),
    Err(Error::InvalidTag(BYTEA_TAG))
  ));
  assert!(matches!(
    value_datum_len(&[0xFA]),
    Err(Error::InvalidTag(0xFA))
  ));
  assert!(matches!(
    decode_value(&mut [0xFA].as_slice()),
    Err(Error::InvalidTag(0xFA))
  ));

  Ok(())
}

#[test]
fn truncated_datums_are_rejected() -> TestResult {
  assert!(matches!(
    key_datum_len(&[]),
    Err(Error::UnexpectedEof("datum tag"))
  ));
  assert!(matches!(
    value_datum_len(&[]),
    Err(Error::UnexpectedEof("datum tag"))
  ));
  assert!(matches!(
    key_datum_len(&[0x03, 1, 2]),
    Err(Error::UnexpectedEof("fixed-width datum"))
  ));
  assert!(matches!(
    key_datum_len(&[0x01, 1, 2]),
    Err(Error::UnexpectedEof("memcomparable bytes"))
  ));
  // Truncated COMPACT_BYTEA_TAG payload must fail bounds validation instead of returning OOB width.
  let mut compact = Vec::new();
  encode_value(&KeyDatum::Bytea(Cow::Borrowed(b"hello")), &mut compact)?;
  compact.pop();
  assert!(matches!(
    value_datum_len(&compact),
    Err(Error::InvalidLength {
      kind: "compact bytes",
      ..
    })
  ));

  // Multi-byte varint COMPACT_BYTEA_TAG: exact width succeeds, truncated fails.
  let long_byte_li = vec![b'x'; 200];
  let mut multi = Vec::new();
  encode_value(&KeyDatum::Bytea(Cow::Borrowed(&long_byte_li)), &mut multi)?;
  assert_eq!(value_datum_len(&multi)?, multi.len());
  multi.pop();
  assert!(matches!(
    value_datum_len(&multi),
    Err(Error::InvalidLength {
      kind: "compact bytes",
      ..
    })
  ));

  // Unsigned varint length under COMPACT_BYTEA_TAG: `[0x02, 0x01, 0x00]` has len 1,
  // while `[0x02, 0x02, 0x00]` is truncated and overlong varints fail.
  assert_eq!(value_datum_len(&[0x02, 0x01, 0x00])?, 3);
  assert!(matches!(
    value_datum_len(&[0x02, 0x02, 0x00]),
    Err(Error::InvalidLength {
      kind: "compact bytes",
      ..
    })
  ));
  assert!(matches!(
    value_datum_len(&[0x02, 0x80, 0x00]),
    Err(Error::VarInt)
  ));
  Ok(())
}

#[test]
fn legacy_tikv_tags_are_rejected_as_invalid_tag() {
  let sample_li: [&[u8]; 6] = [
    &[0x06],
    &[0x06, 1, 0],
    &[0x07],
    &[0x07, 0, 0, 0, 0, 0, 0, 0, 1],
    &[0x0A],
    &[0x0A, 0x04, 0x01],
  ];
  for raw in sample_li {
    let expected_tag = raw[0];
    let mut key = raw;
    let mut value = raw;
    assert!(
      matches!(key_datum_len(raw), Err(Error::InvalidTag(tag)) if tag == expected_tag),
      "key_datum_len: {raw:?}"
    );
    assert!(
      matches!(value_datum_len(raw), Err(Error::InvalidTag(tag)) if tag == expected_tag),
      "value_datum_len: {raw:?}"
    );
    assert!(
      matches!(decode_key(&mut key), Err(Error::InvalidTag(tag)) if tag == expected_tag),
      "decode_key: {raw:?}"
    );
    assert!(
      matches!(decode_value(&mut value), Err(Error::InvalidTag(tag)) if tag == expected_tag),
      "decode_value: {raw:?}"
    );
    assert_eq!(key, raw);
    assert_eq!(value, raw);
  }
}
