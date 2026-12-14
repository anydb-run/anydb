//! Self-describing decimal datum payloads for finite and non-finite values.

use anydb_base::SqlDecimal;
use anydb_tuple::{
  DECIMAL_INFINITY, DECIMAL_NAN, DECIMAL_NEG_INFINITY, Error, decode_decimal, encode_decimal,
  encode_decimal_value,
};

type TestResult = Result<(), Error>;

#[test]
fn finite_bytes_stay_tikv_compatible() -> TestResult {
  let value: SqlDecimal = "-123.4500".parse().expect("decimal");
  let mut binary = Vec::new();
  encode_decimal_value(&value, &mut binary)?;
  let mut text = Vec::new();
  encode_decimal(b"-123.4500", &mut text)?;
  assert_eq!(binary, text);
  assert_eq!(decode_decimal(&binary)?, value);
  Ok(())
}

#[test]
fn non_finite_values_use_one_byte_markers() -> TestResult {
  for (value, marker) in [
    (SqlDecimal::NegInfinity, DECIMAL_NEG_INFINITY),
    (SqlDecimal::Infinity, DECIMAL_INFINITY),
    (SqlDecimal::NaN, DECIMAL_NAN),
  ] {
    let mut raw = Vec::new();
    encode_decimal_value(&value, &mut raw)?;
    assert_eq!(raw, vec![marker]);
    assert_eq!(decode_decimal(&raw)?, value);
  }
  Ok(())
}

#[test]
fn markers_require_the_exact_length() {
  assert!(matches!(
    decode_decimal(&[DECIMAL_NAN, 0]),
    Err(Error::Decimal)
  ));
  assert!(matches!(
    decode_decimal(&[DECIMAL_NEG_INFINITY, 0]),
    Err(Error::Decimal)
  ));
  assert!(matches!(decode_decimal(&[]), Err(Error::Decimal)));
}

#[test]
fn wide_precision_round_trips() -> TestResult {
  for text in [
    "0",
    "-0.00",
    "0.5",
    "1234567890123456789012345678901234567890.12345",
    "99999999999999999999999999999999999999999999999999999999999999999999999999999",
  ] {
    let value: SqlDecimal = text.parse().expect("decimal");
    let mut raw = Vec::new();
    encode_decimal_value(&value, &mut raw)?;
    assert_eq!(decode_decimal(&raw)?, value, "{text}");
  }
  Ok(())
}

#[test]
fn negative_zero_decodes_to_positive_zero() -> TestResult {
  let value: SqlDecimal = "-0.00".parse().expect("decimal");
  let mut raw = Vec::new();
  encode_decimal_value(&value, &mut raw)?;
  assert_eq!(decode_decimal(&raw)?, SqlDecimal::small(0, 0));
  Ok(())
}
