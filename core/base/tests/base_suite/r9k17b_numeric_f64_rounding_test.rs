//! Exact decimal-to-f64 rounding (r9k17b): high-precision finite values must
//! match a correctly rounded decimal parse bit for bit.

use std::str::FromStr;

use anydb_base::SqlDecimal;

fn assert_matches_parse(text: &str) {
  let numeric = SqlDecimal::from_str(text).expect("numeric literal");
  let parsed = text.parse::<f64>().expect("float literal");
  let converted = numeric.to_f64_lossy().expect("finite float");
  assert_eq!(
    converted.to_bits(),
    parsed.to_bits(),
    "mismatch for {text}: got {:?}, expected {:?}",
    converted,
    parsed
  );
}

#[test]
fn r9k17b_small_high_precision_fraction_matches_parse() {
  let cases = [
    "413012830777375581.2",
    "103137688777144919.6",
    "959170923399249020.0",
    "-242016183158942242.9",
    "9007199254740993.5",
    "12345678901234567890.123456789",
  ];
  for text in cases {
    let numeric = SqlDecimal::from_str(text).expect("numeric literal");
    assert!(numeric.is_small(), "{text} should stay inline");
    assert_matches_parse(text);
  }
}

#[test]
fn r9k17b_big_precision_and_extremes_match_parse() {
  let cases = [
    "1234567890123456789012345678901234567890.1234567890123456789",
    "0.123456789012345678901234567890123456789012345",
    "-0.00000000000000000000000000000000000000000000000001",
    "1e300",
    "1.7976931348623157e308",
    "1.7976931348623159e308",
    "1e309",
    "-1e400",
    "5e-324",
    "2.4703282292062327e-324",
    "1e-400",
    "-1e-400",
  ];
  for text in cases {
    let numeric = SqlDecimal::from_str(text).expect("numeric literal");
    assert_matches_parse(text);
  }
}

#[test]
fn r9k17b_ordinary_and_special_values_preserved() {
  assert_eq!(
    SqlDecimal::small(1234, 2).to_f64_lossy().map(f64::to_bits),
    Some(12.34_f64.to_bits())
  );
  assert_eq!(SqlDecimal::small(0, 5).to_f64_lossy(), Some(0.0));
  assert!(SqlDecimal::NaN.to_f64_lossy().unwrap().is_nan());
  assert_eq!(SqlDecimal::Infinity.to_f64_lossy(), Some(f64::INFINITY));
  assert_eq!(
    SqlDecimal::NegInfinity.to_f64_lossy(),
    Some(f64::NEG_INFINITY)
  );
}
