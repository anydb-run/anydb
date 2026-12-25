//! PostgreSQL numeric edge cases: overflow-safe division, modulo special
//! values, plain decimal output and wide inline comparison.

use std::str::FromStr;

use anydb_base::{Error, SqlDecimal};

#[test]
fn zero_scale_compares_equal() {
  assert_eq!(SqlDecimal::small(0, 0), SqlDecimal::small(0, 2));
  assert_eq!(
    SqlDecimal::from_str("0.00").unwrap(),
    SqlDecimal::from_str("0").unwrap()
  );
}

#[test]
fn minimum_divided_by_negative_one_falls_back_without_trapping() {
  let minimum = SqlDecimal::small(i128::MIN, 0);
  let quotient = minimum
    .div_ref(&SqlDecimal::small(-1, 0))
    .expect("finite divisor");
  assert_eq!(
    quotient.to_string(),
    "170141183460469231731687303715884105728"
  );
}

#[test]
fn modulo_matches_numeric_mod_safe() {
  let zero = SqlDecimal::from(0_i32);
  let one = SqlDecimal::from(1_i32);
  let two = SqlDecimal::from(2_i32);
  let five = SqlDecimal::from(5_i32);

  assert!(SqlDecimal::NaN.rem_ref(&one).unwrap().is_nan());
  assert!(SqlDecimal::NaN.rem_ref(&zero).unwrap().is_nan());
  assert!(SqlDecimal::Infinity.rem_ref(&two).unwrap().is_nan());
  assert!(SqlDecimal::NegInfinity.rem_ref(&two).unwrap().is_nan());
  assert_eq!(five.rem_ref(&SqlDecimal::Infinity), Some(five.clone()));
  assert_eq!(five.rem_ref(&SqlDecimal::NegInfinity), Some(five.clone()));
  assert_eq!(five.rem_ref(&zero), None);
}

#[test]
fn modulo_zero_divisor_rejects_infinity_but_keeps_nan() {
  let zero = SqlDecimal::from(0_i32);
  let five = SqlDecimal::from(5_i32);

  assert_eq!(SqlDecimal::Infinity.rem_ref(&zero), None);
  assert_eq!(SqlDecimal::NegInfinity.rem_ref(&zero), None);
  assert!(SqlDecimal::NaN.rem_ref(&zero).unwrap().is_nan());
  assert_eq!(five.rem_ref(&SqlDecimal::Infinity), Some(five.clone()));
}

#[test]
fn wide_value_print_plain_decimal_without_scientific_notation() {
  let wide = SqlDecimal::from_str("1e50").unwrap();
  let text = wide.to_string();
  assert!(!text.contains('E') && !text.contains('e'), "{text}");
  assert_eq!(text.len(), 51);
  assert!(text.starts_with('1'));

  let tiny = SqlDecimal::from_str("1e-40").unwrap();
  let text = tiny.to_string();
  assert!(!text.contains('E') && !text.contains('e'), "{text}");
  assert!(text.starts_with("0."), "{text}");
  assert!(text.ends_with('1'));
}

#[test]
fn from_str_rejects_underscore_and_unbounded_exponent() {
  for bad in ["1_000", "1e1000000000", "1e999999999999999999999"] {
    assert!(
      matches!(
        SqlDecimal::from_str(bad),
        Err(Error::NumericInvalid("invalid numeric literal"))
      ),
      "literal {bad:?}"
    );
  }
  let p50 = SqlDecimal::from_str("1e50").expect("1e50 valid");
  assert!(p50.is_finite());
  assert_eq!(p50.scale(), Some(-50));
  let n40 = SqlDecimal::from_str("1e-40").expect("1e-40 valid");
  assert!(n40.is_finite());
  assert_eq!(n40.scale(), Some(40));
}

#[test]
fn inline_decimal_scale_is_validated_on_construction() {
  // A negative scale is normalized into a non-negative inline scale.
  let normalized = match SqlDecimal::small(1, -1) {
    SqlDecimal::Small(inline) => inline,
    other => panic!("unexpected {other:?}"),
  };
  assert_eq!(normalized.coef(), 10);
  assert_eq!(normalized.scale(), 0);

  let inline = match SqlDecimal::small(12, 3) {
    SqlDecimal::Small(inline) => inline,
    other => panic!("unexpected {other:?}"),
  };
  assert_eq!(inline.coef(), 12);
  assert_eq!(inline.scale(), 3);

  // An out-of-range scale spills to the arbitrary-precision form instead of
  // producing an invalid inline value.
  assert!(!SqlDecimal::small(1, 39).is_small());
  assert!(!SqlDecimal::small(1, i16::MIN).is_small());
}

#[test]
fn decimal_scale_reports_inline_and_spilled_forms() {
  assert_eq!(SqlDecimal::small(1200, 2).scale(), Some(2));
  assert_eq!(SqlDecimal::small(-350, 2).scale(), Some(2));
  let spilled: SqlDecimal = "0.0000000000000000000000000000000000000001"
    .parse()
    .expect("wide numeric literal");
  assert!(!spilled.is_small());
  assert_eq!(spilled.scale(), Some(40));
  assert_eq!(SqlDecimal::NaN.scale(), None);
  assert_eq!(SqlDecimal::Infinity.scale(), None);
}

#[test]
fn inline_comparison_handles_scale_alignment_without_overflow() {
  assert_eq!(SqlDecimal::small(10, 1), SqlDecimal::small(100, 2));
  assert!(SqlDecimal::small(1, 0) < SqlDecimal::small(11, 1));
  assert!(SqlDecimal::small(-1, 0) > SqlDecimal::small(-11, 1));
  // A full-width coefficient compared against a fractional value must not
  // multiply past `i128`.
  assert!(SqlDecimal::small(i128::MAX, 0) > SqlDecimal::small(1, 1));
  assert!(SqlDecimal::small(i128::MIN, 0) < SqlDecimal::small(-1, 1));
}
