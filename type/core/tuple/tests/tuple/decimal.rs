//! Compact nine-word decimal wire vectors and PostgreSQL `numeric` key ordering.

use anydb_base::SqlDecimal;
use anydb_tuple::{Error, KeyBuf, decode_numeric, encode_decimal, encode_numeric_key_into};

use super::TestResult;

/// Builds the order-preserving key of one numeric value.
fn numeric_key(value: &SqlDecimal) -> Vec<u8> {
  let mut out = Vec::new();
  encode_numeric_key_into(value, &mut out).expect("numeric key");
  out
}

#[test]
fn compact_decimal_layout_round_trips() -> TestResult {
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
    numeric_key(&negative_zero),
    numeric_key(&SqlDecimal::small(0, 0))
  );
  Ok(())
}

#[test]
fn compact_decimal_negative_word_sign_extend() -> TestResult {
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
fn compact_decimal_rejects_out_of_range_text() {
  let long_frac = format!("0.{}", "1".repeat(31));
  let long_int = format!("9{}", "0".repeat(81));
  for text in [long_frac.as_str(), long_int.as_str(), "1..2", "-", "1e3"] {
    let mut raw = Vec::new();
    assert!(
      matches!(
        encode_decimal(text.as_bytes(), &mut raw),
        Err(Error::Decimal)
      ),
      "{text}"
    );
    assert!(raw.is_empty(), "{text}");
  }
}

#[test]
fn decimal_payload_requires_the_exact_length() -> TestResult {
  let mut raw = Vec::new();
  encode_decimal(b"12.3", &mut raw)?;
  assert_eq!(decode_numeric(&raw)?, "12.3".parse::<SqlDecimal>().unwrap());
  raw.push(0);
  assert!(matches!(decode_numeric(&raw), Err(Error::Decimal)));
  Ok(())
}

#[test]
fn leading_integer_group_rejects_a_hidden_digit() {
  // precision=2, fraction=0 holds one two-digit word; 100 does not fit and must
  // be rejected instead of silently dropping its leading digit.
  assert!(matches!(decode_numeric(&[2, 0, 0xE4]), Err(Error::Decimal)));
}

#[test]
fn decimal_rejects_a_tenth_word() -> TestResult {
  let too_wide = format!("{}.5", "1".repeat(73));
  let mut raw = Vec::new();
  assert!(matches!(
    encode_decimal(too_wide.as_bytes(), &mut raw),
    Err(Error::Decimal)
  ));
  assert!(raw.is_empty());

  let widest = "1".repeat(81);
  encode_decimal(widest.as_bytes(), &mut raw)?;
  assert_eq!(decode_numeric(&raw)?, widest.parse::<SqlDecimal>().unwrap());

  assert!(matches!(decode_numeric(&[74, 1]), Err(Error::Decimal)));
  Ok(())
}

#[test]
fn numeric_key_orders_and_normalizes() {
  let key = |text: &str| numeric_key(&text.parse::<SqlDecimal>().unwrap());
  assert_eq!(key("1.5"), key("1.50"));
  assert_eq!(key("-1.5"), key("-1.50"));
  assert_eq!(key("0"), key("-0"));
  assert!(key("-2") < key("-1"));
  assert!(key("-1") < key("0"));
  assert!(key("0") < key("1"));
  assert!(key("1.5") < key("1.51"));
  assert!(key("9") < key("10"));
  assert_eq!(
    numeric_key(&SqlDecimal::small(150, 2)),
    numeric_key(&SqlDecimal::small(15, 1))
  );
  assert!(numeric_key(&SqlDecimal::small(-15, 1)) < numeric_key(&SqlDecimal::small(15, 1)));
}

#[test]
fn numeric_key_handles_i128_edge() {
  let min = numeric_key(&SqlDecimal::small(i128::MIN, 0));
  let max = numeric_key(&SqlDecimal::small(i128::MAX, 0));
  assert!(min < max);
  assert!(min[0] < max[0]);
}

#[test]
fn numeric_key_into_reuses_a_stack_buffer() -> TestResult {
  let text_li = [
    "0",
    "-0.00",
    "1.5",
    "-1.50",
    "123456789012345678901234567890123456",
    "-0.000000000000000000001",
    "Infinity",
    "-Infinity",
    "NaN",
  ];
  let mut key = KeyBuf::new();
  for text in text_li {
    let value: SqlDecimal = text.parse().unwrap();
    key.clear();
    encode_numeric_key_into(&value, &mut key)?;
    assert_eq!(key.as_slice(), numeric_key(&value).as_slice(), "{text}");
  }

  // `encode_numeric_key_into` must preserve any existing prefix bytes for composite keys.
  let mut composite = KeyBuf::from_slice(&[0xAA, 0xBB]);
  let num: SqlDecimal = "-12.5".parse().unwrap();
  encode_numeric_key_into(&num, &mut composite)?;
  assert_eq!(&composite.as_slice()[..2], &[0xAA, 0xBB]);
  assert_eq!(&composite.as_slice()[2..], numeric_key(&num).as_slice());
  Ok(())
}

#[test]
fn numeric_key_preserves_negative_and_big_exponent_boundaries() {
  let ordered_texts = [
    "-Infinity",
    &format!("-1{}", "0".repeat(50)),
    "-1234567890123456789012345678901234567890.5",
    "-0.01",
    "-0.001",
    &format!("-0.{}1", "0".repeat(49)),
    "0",
    &format!("0.{}1", "0".repeat(49)),
    "0.001",
    "0.01",
    "1234567890123456789012345678901234567890.5",
    &format!("1{}", "0".repeat(50)),
    "Infinity",
    "NaN",
  ];
  let keys: Vec<Vec<u8>> = ordered_texts
    .iter()
    .map(|text| numeric_key(&text.parse::<SqlDecimal>().unwrap()))
    .collect();
  for pair in keys.windows(2) {
    assert!(pair[0] < pair[1], "{pair:?}");
  }

  // Positive 0.5 = 0.50 * 100^0 => rank 0x03, exp100 = 0 (0x8000..0000), digit 50 => 0x33, term 0x00.
  let pos_half = numeric_key(&"0.5".parse::<SqlDecimal>().unwrap());
  assert_eq!(pos_half, &[0x03, 0x80, 0, 0, 0, 0, 0, 0, 0, 0x33, 0x00]);
  // Positive 0.05 = 0.05 * 100^0 => rank 0x03, exp100 = 0 (0x8000..0000), digit 5 => 0x06, term 0x00.
  let pos_frac = numeric_key(&"0.05".parse::<SqlDecimal>().unwrap());
  assert_eq!(pos_frac, &[0x03, 0x80, 0, 0, 0, 0, 0, 0, 0, 0x06, 0x00]);
  // Positive 0.005 = 0.50 * 100^-1 => rank 0x03, exp100 = -1 (0x7FFF..FFFF), digit 50 => 0x33, term 0x00.
  let pos_milli = numeric_key(&"0.005".parse::<SqlDecimal>().unwrap());
  assert_eq!(
    pos_milli,
    &[
      0x03, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x33, 0x00
    ]
  );
  // Negative -0.5 complements exponent 0, digit 50 (0x33), and terminator 0x00.
  let neg_half = numeric_key(&"-0.5".parse::<SqlDecimal>().unwrap());
  assert_eq!(
    neg_half,
    &[
      0x01, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, !0x33_u8, 0xFF
    ]
  );
}
