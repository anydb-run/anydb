//! TiKV `MyDecimal` wire vectors and PostgreSQL `numeric` key ordering.

use anydb_base::SqlDecimal;
use anydb_tuple::{decode_numeric, encode_decimal, encode_numeric_key};

type TestResult = Result<(), anydb_tuple::Error>;

#[test]
fn my_decimal_layout_matches_tikv() -> TestResult {
  let case_li: [(&str, &[u8]); 6] = [
    ("0", &[1, 0, 0x80]),
    ("0.5", &[1, 1, 0x85]),
    ("-0.001", &[3, 3, 0x7F, 0xFE]),
    ("1.5", &[2, 1, 0x81, 0x05]),
    ("-1.5", &[2, 1, 0x7E, 0xFA]),
    ("123.4500", &[7, 4, 0x80, 0x7B, 0x11, 0x94]),
  ];
  for (text, expected) in case_li {
    let mut raw = Vec::new();
    encode_decimal(text.as_bytes(), &mut raw)?;
    assert_eq!(raw, expected, "{text}");
    let expected_value: SqlDecimal = text.parse().unwrap();
    assert_eq!(decode_numeric(&raw)?, expected_value, "{text}");
  }
  Ok(())
}

#[test]
fn negative_zero_uses_the_positive_mask() -> TestResult {
  let case_li: [(&str, &[u8]); 2] = [("-0", &[1, 0, 0x80]), ("-0.00", &[2, 2, 0x80])];
  for (text, expected) in case_li {
    let mut raw = Vec::new();
    encode_decimal(text.as_bytes(), &mut raw)?;
    assert_eq!(raw, expected, "{text}");
  }
  let negative_zero: SqlDecimal = "-0.00".parse().unwrap();
  assert_eq!(
    encode_numeric_key(&negative_zero),
    encode_numeric_key(&SqlDecimal::small(0, 0))
  );
  Ok(())
}

#[test]
fn my_decimal_negative_word_sign_extend() -> TestResult {
  for text in [
    "-1.5",
    "-123.4500",
    "-12345.6",
    "-123456789.1",
    "-123456789012345678.9",
  ] {
    let mut raw = Vec::new();
    encode_decimal(text.as_bytes(), &mut raw)?;
    let expected: SqlDecimal = text.parse().unwrap();
    assert!(expected.is_negative(), "{text}");
    assert_eq!(decode_numeric(&raw)?, expected, "{text}");
  }
  Ok(())
}

#[test]
fn my_decimal_rejects_out_of_range_text() {
  let long_frac = format!("0.{}", "1".repeat(31));
  let long_int = format!("9{}", "0".repeat(81));
  for text in [long_frac.as_str(), long_int.as_str(), "1..2", "-", "1e3"] {
    let mut raw = Vec::new();
    assert!(encode_decimal(text.as_bytes(), &mut raw).is_err(), "{text}");
    assert!(raw.is_empty(), "{text}");
  }
}

#[test]
fn decimal_payload_requires_the_exact_length() -> TestResult {
  let mut raw = Vec::new();
  encode_decimal(b"12.3", &mut raw)?;
  assert!(decode_numeric(&raw).is_ok());
  raw.push(0);
  assert!(decode_numeric(&raw).is_err());
  Ok(())
}

#[test]
fn leading_integer_group_rejects_a_hidden_digit() {
  // precision=2, fraction=0 holds one two-digit word; 100 does not fit and must
  // be rejected instead of silently dropping its leading digit.
  assert!(decode_numeric(&[2, 0, 0xE4]).is_err());
}

#[test]
fn decimal_rejects_a_tenth_word() -> TestResult {
  let too_wide = format!("{}.5", "1".repeat(73));
  let mut raw = Vec::new();
  assert!(encode_decimal(too_wide.as_bytes(), &mut raw).is_err());
  assert!(raw.is_empty());

  let widest = "1".repeat(81);
  assert!(encode_decimal(widest.as_bytes(), &mut raw).is_ok());

  assert!(decode_numeric(&[74, 1]).is_err());
  Ok(())
}

#[test]
fn numeric_key_orders_and_normalizes() {
  let key = |text: &str| encode_numeric_key(&text.parse::<SqlDecimal>().unwrap());
  assert_eq!(key("1.5"), key("1.50"));
  assert_eq!(key("-1.5"), key("-1.50"));
  assert_eq!(key("0"), key("-0"));
  assert!(key("-2") < key("-1"));
  assert!(key("-1") < key("0"));
  assert!(key("0") < key("1"));
  assert!(key("1.5") < key("1.51"));
  assert!(key("9") < key("10"));
  assert_eq!(
    encode_numeric_key(&SqlDecimal::small(150, 2)),
    encode_numeric_key(&SqlDecimal::small(15, 1))
  );
  assert!(
    encode_numeric_key(&SqlDecimal::small(-15, 1)) < encode_numeric_key(&SqlDecimal::small(15, 1))
  );
}

#[test]
fn numeric_key_handles_i128_edges() {
  let min = encode_numeric_key(&SqlDecimal::small(i128::MIN, 0));
  let max = encode_numeric_key(&SqlDecimal::small(i128::MAX, 0));
  assert!(min < max);
  assert!(min[0] < max[0]);
}
