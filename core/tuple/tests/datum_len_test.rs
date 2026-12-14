//! Non-allocating datum measurement agrees with the encoder.

use std::borrow::Cow;

use anydb_tuple::{
  Error, KeyDatum, VectorFloat32Ref, datum_len, encode_decimal, encode_key, encode_value,
};

type TestResult<T = ()> = Result<T, Error>;

fn measured(value: &KeyDatum<'_>) -> TestResult<usize> {
  let mut encoded = Vec::new();
  encode_key(value, &mut encoded)?;
  let len = datum_len(&encoded)?;
  assert_eq!(len, encoded.len());
  Ok(len)
}

#[test]
fn key_form_widths_match_the_encoder() -> TestResult {
  measured(&KeyDatum::Null)?;
  measured(&KeyDatum::Min)?;
  measured(&KeyDatum::Max)?;
  measured(&KeyDatum::Int(i64::MIN))?;
  measured(&KeyDatum::Uint(u64::MAX))?;
  measured(&KeyDatum::Float(-1.5))?;
  measured(&KeyDatum::Duration(-7))?;
  measured(&KeyDatum::Bytea(Cow::Borrowed(b"")))?;
  measured(&KeyDatum::Bytea(Cow::Borrowed(b"abcdefghij")))?;
  let numeric = encode_numeric_key_str("123.45")?;
  measured(&KeyDatum::Decimal(&numeric))?;
  measured(&KeyDatum::Vector(VectorFloat32Ref::from_f32(&[1.5, -2.5])?))?;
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
fn truncated_datums_are_rejected() {
  assert!(datum_len(&[]).is_err());
  assert!(datum_len(&[0x03, 1, 2]).is_err());
  assert!(datum_len(&[0x01, 1, 2]).is_err());
}

/// Encodes a MyDecimal payload for a plain numeric literal.
fn encode_numeric_key_str(text: &str) -> TestResult<Vec<u8>> {
  let mut out = Vec::new();
  encode_decimal(text.as_bytes(), &mut out)?;
  Ok(out)
}
