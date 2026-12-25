//! TiKV `MyDecimal` wire vectors and PostgreSQL `numeric` key ordering.

use anydb_base::SqlDecimal;
use anydb_tuple::{
  Error, KeyBuf, decode_chunk_decimal, decode_chunk_decimal_parts, decode_numeric, encode_decimal,
  encode_numeric_key_into,
};

use super::TestResult;

/// Builds the order-preserving key of one numeric value.
fn numeric_key(value: &SqlDecimal) -> Vec<u8> {
  let mut out = Vec::new();
  encode_numeric_key_into(value, &mut out).expect("numeric key");
  out
}

/// Bytes in one TiKV chunk `#[repr(C)]` decimal struct.
const CHUNK_DECIMAL_LEN: usize = 40;

/// Builds one chunk decimal struct from its word list.
fn chunk_decimal(
  int_cnt: u8,
  frac_cnt: u8,
  negative: u8,
  word_li: &[u32],
) -> [u8; CHUNK_DECIMAL_LEN] {
  let mut raw = [0_u8; CHUNK_DECIMAL_LEN];
  raw[0] = int_cnt;
  raw[1] = frac_cnt;
  raw[3] = negative;
  for (index, word) in word_li.iter().enumerate() {
    let start = 4 + index * 4;
    raw[start..start + 4].copy_from_slice(&word.to_le_bytes());
  }
  raw
}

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
    numeric_key(&negative_zero),
    numeric_key(&SqlDecimal::small(0, 0))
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
fn chunk_decimal_layout_matches_tikv() -> TestResult {
  let case_li: [(&str, [u8; CHUNK_DECIMAL_LEN]); 3] = [
    ("1.5", chunk_decimal(1, 1, 0, &[1, 500_000_000])),
    ("0.12345", chunk_decimal(1, 5, 0, &[0, 123_450_000])),
    (
      "-12345678901234567890.005",
      chunk_decimal(20, 3, 1, &[12, 345_678_901, 234_567_890, 5_000_000]),
    ),
  ];
  for (text, raw) in case_li {
    assert_eq!(
      decode_chunk_decimal(&raw)?,
      text.parse::<SqlDecimal>().unwrap(),
      "{text}"
    );
  }

  let zero = decode_chunk_decimal(&chunk_decimal(1, 0, 0, &[0]))?;
  assert_eq!(zero, SqlDecimal::small(0, 0));

  let mut raw = chunk_decimal(1, 1, 0, &[1, 500_000_000]);
  raw[2] = 200;
  assert_eq!(
    decode_chunk_decimal(&raw)?,
    "1.5".parse::<SqlDecimal>().unwrap()
  );
  Ok(())
}

#[test]
fn chunk_decimal_negative_zero_is_positive() -> TestResult {
  let raw_li = [
    chunk_decimal(1, 0, 1, &[0]),
    chunk_decimal(1, 2, 1, &[0, 0]),
    chunk_decimal(0, 0, 1, &[]),
  ];
  for raw in raw_li {
    let value = decode_chunk_decimal(&raw)?;
    assert_eq!(value, SqlDecimal::small(0, 0));
    assert!(!value.is_negative());
  }
  Ok(())
}

#[test]
fn chunk_decimal_decodes_multi_word_fraction() -> TestResult {
  let int_text = "123456789".repeat(7);
  let frac_text = "1234567890";
  let word_li = [
    123_456_789,
    123_456_789,
    123_456_789,
    123_456_789,
    123_456_789,
    123_456_789,
    123_456_789,
    123_456_789,
    0,
  ];
  let value = decode_chunk_decimal(&chunk_decimal(63, 10, 0, &word_li))?;
  assert_eq!(
    value,
    format!("{int_text}.{frac_text}")
      .parse::<SqlDecimal>()
      .unwrap()
  );
  assert!(!value.is_small());
  Ok(())
}

#[test]
fn chunk_decimal_rejects_malformed_struct() {
  assert!(matches!(
    decode_chunk_decimal(&[0_u8; 39]),
    Err(Error::Decimal)
  ));
  assert!(matches!(
    decode_chunk_decimal(&[0_u8; 41]),
    Err(Error::Decimal)
  ));

  let mut raw = chunk_decimal(1, 0, 0, &[1]);
  raw[3] = 2;
  assert!(matches!(decode_chunk_decimal(&raw), Err(Error::Decimal)));

  raw[3] = 0;
  raw[0] = 82;
  assert!(matches!(decode_chunk_decimal(&raw), Err(Error::Decimal)));

  raw[0] = 50;
  raw[1] = 50;
  assert!(matches!(decode_chunk_decimal(&raw), Err(Error::Decimal)));

  let oversized = chunk_decimal(9, 0, 0, &[1_000_000_000]);
  assert!(matches!(
    decode_chunk_decimal(&oversized),
    Err(Error::Decimal)
  ));

  let hidden = chunk_decimal(2, 0, 0, &[100]);
  assert!(matches!(decode_chunk_decimal(&hidden), Err(Error::Decimal)));

  let wide = chunk_decimal(76, 5, 0, &[0; 9]);
  assert!(matches!(decode_chunk_decimal(&wide), Err(Error::Decimal)));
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
    encode_numeric_key_into(&value, &mut key)?;
    assert_eq!(key.as_slice(), numeric_key(&value).as_slice(), "{text}");
  }
  Ok(())
}

#[test]
fn chunk_decimal_fast_path_covers_the_38_digit_limit() -> TestResult {
  // 38 digits split into five words: a two-digit lead and four nine-digit
  // groups, which is the widest coefficient the `i128` fast path accepts.
  let raw = chunk_decimal(
    38,
    0,
    0,
    &[12, 345_678_901, 234_567_890, 123_456_789, 987_654_321],
  );
  let decoded = decode_chunk_decimal(&raw)?;
  assert_eq!(
    decoded,
    "12345678901234567890123456789987654321"
      .parse::<SqlDecimal>()
      .unwrap()
  );
  Ok(())
}

#[test]
fn chunk_decimal_fast_path_boundaries_and_fallback() -> TestResult {
  let case_li: [(&str, [u8; CHUNK_DECIMAL_LEN]); 16] = [
    ("0", chunk_decimal(0, 0, 0, &[])),
    ("0", chunk_decimal(0, 0, 1, &[])),
    ("0.00", chunk_decimal(0, 2, 0, &[0])),
    ("0.00", chunk_decimal(0, 2, 1, &[0])),
    ("0.00", chunk_decimal(1, 2, 1, &[0, 0])),
    ("-123.45", chunk_decimal(3, 2, 1, &[123, 450_000_000])),
    ("0.000000001", chunk_decimal(0, 9, 0, &[1])),
    ("-0.000000001", chunk_decimal(0, 9, 1, &[1])),
    // Truncates garbage digits past `frac_cnt`.
    ("12.34", chunk_decimal(2, 2, 0, &[12, 349_999_999])),
    ("0.56", chunk_decimal(0, 2, 0, &[567_890_123])),
    ("999999999", chunk_decimal(9, 0, 0, &[999_999_999])),
    ("-999999999", chunk_decimal(9, 0, 1, &[999_999_999])),
    (
      "999999999.999999999",
      chunk_decimal(9, 9, 0, &[999_999_999, 999_999_999]),
    ),
    (
      "-999999999.999999999",
      chunk_decimal(9, 9, 1, &[999_999_999, 999_999_999]),
    ),
    // > 9 integer or fractional digits fall back to the multi-word path.
    (
      "1234567890123.45",
      chunk_decimal(13, 2, 0, &[1_234, 567_890_123, 450_000_000]),
    ),
    (
      "-12.0123456789",
      chunk_decimal(2, 10, 1, &[12, 12_345_678, 900_000_000]),
    ),
  ];
  for (text, raw) in case_li {
    let decoded = decode_chunk_decimal(&raw)?;
    assert_eq!(decoded, text.parse::<SqlDecimal>().unwrap(), "{text}");
    if text == "0" || text == "0.00" {
      assert!(!decoded.is_negative(), "{text}");
    }
  }
  // 10+10 fallback case.
  let wide_both = chunk_decimal(10, 10, 0, &[1, 234_567_890, 987_654_321, 500_000_000]);
  assert_eq!(
    decode_chunk_decimal(&wide_both)?,
    "1234567890.9876543215".parse::<SqlDecimal>().unwrap()
  );
  // Every `int_cnt` 1..=9 rejects `w0 == 10^int_cnt`, and invalid `wf`/`negative` fail.
  for int_cnt in 1..=9_u8 {
    let bad = chunk_decimal(int_cnt, 0, 0, &[10_u32.pow(u32::from(int_cnt))]);
    assert!(
      matches!(decode_chunk_decimal(&bad), Err(Error::Decimal)),
      "int_cnt={int_cnt}"
    );
  }
  assert!(matches!(
    decode_chunk_decimal(&chunk_decimal(0, 2, 0, &[1_000_000_000])),
    Err(Error::Decimal)
  ));
  assert!(matches!(
    decode_chunk_decimal(&chunk_decimal(1, 2, 0, &[1, 1_000_000_000])),
    Err(Error::Decimal)
  ));
  assert!(matches!(
    decode_chunk_decimal(&chunk_decimal(1, 2, 2, &[1, 500_000_000])),
    Err(Error::Decimal)
  ));
  Ok(())
}

#[test]
fn chunk_decimal_barrett_division_and_fixed_parts() -> TestResult {
  for frac_cnt in 1..=8_u8 {
    let divisor = 10_u32.pow(u32::from(9 - frac_cnt));
    for word in [0, 1, 9, 10, 99, 100_000_000, 123_456_789, 999_999_999] {
      let raw = chunk_decimal(0, frac_cnt, 0, &[word]);
      let decoded = decode_chunk_decimal(&raw)?;
      let expected = SqlDecimal::small(i128::from(word / divisor), i16::from(frac_cnt));
      assert_eq!(decoded, expected, "frac={frac_cnt} word={word}");
      let parts = decode_chunk_decimal_parts(&raw)?;
      assert_eq!(
        parts,
        Some((i128::from(word / divisor), i16::from(frac_cnt), frac_cnt))
      );
    }
  }
  let wide = chunk_decimal(20, 0, 0, &[12, 345_678_901, 234_567_890]);
  assert_eq!(
    decode_chunk_decimal_parts(&wide)?,
    Some((12_345_678_901_234_567_890_i128, 0, 20))
  );
  let too_wide = chunk_decimal(
    39,
    0,
    0,
    &[12, 345_678_901, 234_567_890, 123_456_789, 987_654_321],
  );
  assert_eq!(decode_chunk_decimal_parts(&too_wide)?, None);
  assert!(matches!(
    decode_chunk_decimal_parts(&[0_u8; 39]),
    Err(Error::Decimal)
  ));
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

  // Positive 0.5 has exponent 0 => rank 0x03, ordkey::encode_i64_arr(0) = 0x8000...0000.
  let pos_half = numeric_key(&"0.5".parse::<SqlDecimal>().unwrap());
  assert_eq!(&pos_half[..9], &[0x03, 0x80, 0, 0, 0, 0, 0, 0, 0]);
  // Positive 0.05 has exponent -1 => ordkey::encode_i64_arr(-1) = 0x7FFF...FFFF.
  let pos_frac = numeric_key(&"0.05".parse::<SqlDecimal>().unwrap());
  assert_eq!(
    &pos_frac[..9],
    &[0x03, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
  );
  // Negative -0.5 complements exponent 0 -> 0x7FFF...FFFF.
  let neg_half = numeric_key(&"-0.5".parse::<SqlDecimal>().unwrap());
  assert_eq!(
    &neg_half[..9],
    &[0x01, 0x7F, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF]
  );
}
