//! Self-describing decimal datum payloads for finite and non-finite values.

use anydb_base::SqlDecimal;
use anydb_tuple::{
  DECIMAL_INFINITY, DECIMAL_NAN, DECIMAL_NEG_INFINITY, Error, decode_decimal, decode_numeric,
  encode_decimal, encode_decimal_value, encode_numeric_key_into,
};

use super::TestResult;

#[test]
fn finite_bytes_use_compact_wire_layout() -> TestResult {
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
    let decoded = decode_decimal(&raw)?;
    assert_eq!(decoded, value, "{text}");
    if text == "-0.00" {
      assert_eq!(decoded, SqlDecimal::small(0, 0));
      assert!(!decoded.is_negative());
    }
  }
  Ok(())
}

#[test]
fn r9k17_extended_numeric_survives_and_stays_out_of_the_compact_path() -> TestResult {
  let wide_int = format!("1{}", "0".repeat(85));
  let long_frac = format!("0.{}", "12345678901234567890123456789012345");
  for text in [wide_int.as_str(), long_frac.as_str()] {
    let value: SqlDecimal = text.parse().expect("decimal");
    let mut raw = Vec::new();
    encode_decimal_value(&value, &mut raw)?;
    // Marker 82 is outside the 1..=81 compact precision range.
    assert_eq!(raw[0], 82, "{text}");
    assert_eq!(decode_decimal(&raw)?, value, "{text}");
    assert!(
      matches!(decode_numeric(&raw), Err(Error::Decimal)),
      "{text}"
    );
    let mut compact = Vec::new();
    assert!(
      matches!(
        encode_decimal(text.as_bytes(), &mut compact),
        Err(Error::Decimal)
      ),
      "{text}"
    );

    let mut truncated = raw.clone();
    truncated.pop();
    assert!(
      matches!(decode_decimal(&truncated), Err(Error::Decimal)),
      "{text}"
    );
  }

  // Values inside the compact nine-word domain keep the exact compact bytes.
  let compact_text = format!("{}.123", "1234567890".repeat(7));
  let compact_value: SqlDecimal = compact_text.parse().expect("decimal");
  let mut value_raw = Vec::new();
  encode_decimal_value(&compact_value, &mut value_raw)?;
  let mut expected = Vec::new();
  encode_decimal(compact_text.as_bytes(), &mut expected)?;
  assert_eq!(value_raw, expected);
  assert_eq!(decode_numeric(&value_raw)?, compact_value);
  Ok(())
}

#[test]
fn inline_small_binary_matches_canonical_compact_bytes() -> TestResult {
  for (coef, scale) in [
    (0_i128, 0_i16),
    (0, 2),
    (0, 10),
    (5, 1),
    (-1, 3),
    (1_234_500, 4),
    (-1_234_567_890_123_456_789, 1),
    (1, 30),
    (i128::MAX, 0),
    (i128::MIN, 0),
    (i128::MIN, 30),
    (i128::MAX, 30),
    (123_456_789, 31),
    (-1, 38),
    (0, 35),
  ] {
    let value = SqlDecimal::small(coef, scale);
    let mut binary = Vec::new();
    encode_decimal_value(&value, &mut binary)?;
    assert_eq!(decode_decimal(&binary)?, value, "coef={coef} scale={scale}");
    if scale <= 30 {
      let mut text_encoded = Vec::new();
      encode_decimal(value.to_string().as_bytes(), &mut text_encoded)?;
      assert_eq!(binary, text_encoded, "coef={coef} scale={scale}");
    } else {
      assert_eq!(binary[0], 82, "coef={coef} scale={scale}");
    }
  }
  Ok(())
}

#[test]
fn sy1_06_compact_bounds_extended_fallback_and_key_order() -> TestResult {
  let max_compact = "9".repeat(81);
  let over_82_digits = format!("1{}", "0".repeat(81));
  let neg_max_compact = format!("-{max_compact}");
  let neg_over_82_digits = format!("-{over_82_digits}");
  let nine_word_split = format!("{}.{}", "1".repeat(72), "9".repeat(9));
  let ten_word_split = format!("{}.1", "1".repeat(73));
  let frac_30 = format!("0.{}1", "0".repeat(29));
  let frac_31 = format!("0.{}1", "0".repeat(30));

  let boundary_li: [(&str, bool); 8] = [
    (neg_over_82_digits.as_str(), false),
    (neg_max_compact.as_str(), true),
    (frac_31.as_str(), false),
    (frac_30.as_str(), true),
    (nine_word_split.as_str(), true),
    (max_compact.as_str(), true),
    (over_82_digits.as_str(), false),
    (ten_word_split.as_str(), false),
  ];

  // Validate deterministic single-track encoding, round-trip, and extended fallback over 3 rounds.
  let mut keys_first = Vec::new();
  for round in 0..3 {
    let mut keys_round = Vec::new();
    for &(text, expect_compact) in &boundary_li {
      let value: SqlDecimal = text.parse().expect("valid decimal");
      let mut encoded = Vec::new();
      encode_decimal_value(&value, &mut encoded)?;
      assert_eq!(
        encoded[0] <= 81,
        expect_compact,
        "round {round} text={text} head={}",
        encoded[0]
      );
      if !expect_compact {
        assert_eq!(encoded[0], 82, "round {round} text={text}");
      }
      assert_eq!(
        decode_decimal(&encoded)?,
        value,
        "round {round} text={text}"
      );
      let mut key = Vec::new();
      encode_numeric_key_into(&value, &mut key)?;
      keys_round.push(key);
    }
    if round == 0 {
      keys_first = keys_round;
    } else {
      assert_eq!(keys_round, keys_first, "round {round} key drift");
    }
  }

  let ordered_li = [
    neg_over_82_digits.as_str(),
    neg_max_compact.as_str(),
    "0",
    frac_31.as_str(),
    frac_30.as_str(),
    nine_word_split.as_str(),
    ten_word_split.as_str(),
    max_compact.as_str(),
    over_82_digits.as_str(),
  ];
  let ordered_keys: Vec<Vec<u8>> = ordered_li
    .iter()
    .map(|text| {
      let value: SqlDecimal = text.parse().expect("ordered decimal");
      let mut key = Vec::new();
      encode_numeric_key_into(&value, &mut key).expect("ordered key");
      key
    })
    .collect();
  for pair in ordered_keys.windows(2) {
    assert!(pair[0] < pair[1], "sort order violated across boundary");
  }
  Ok(())
}
