//! PostgreSQL numeric edge cases: overflow-safe division, modulo special
//! values, plain decimal output and wide inline comparison.

use std::str::FromStr;

use anydb_base::PgNumeric;

#[test]
fn minimum_divided_by_negative_one_falls_back_without_trapping() {
  let minimum = PgNumeric::small(i128::MIN, 0);
  let quotient = minimum
    .div_ref(&PgNumeric::small(-1, 0))
    .expect("finite divisor");
  assert_eq!(
    quotient.to_string(),
    "170141183460469231731687303715884105728"
  );
}

#[test]
fn modulo_matches_numeric_mod_safe() {
  let zero = PgNumeric::from(0_i32);
  let one = PgNumeric::from(1_i32);
  let two = PgNumeric::from(2_i32);
  let five = PgNumeric::from(5_i32);

  assert!(PgNumeric::NaN.rem_ref(&one).unwrap().is_nan());
  assert!(PgNumeric::NaN.rem_ref(&zero).unwrap().is_nan());
  assert!(PgNumeric::Infinity.rem_ref(&two).unwrap().is_nan());
  assert!(PgNumeric::NegInfinity.rem_ref(&two).unwrap().is_nan());
  assert_eq!(five.rem_ref(&PgNumeric::Infinity), Some(five.clone()));
  assert_eq!(five.rem_ref(&PgNumeric::NegInfinity), Some(five.clone()));
  assert_eq!(five.rem_ref(&zero), None);
}

#[test]
fn wide_values_print_plain_decimal_without_scientific_notation() {
  let wide = PgNumeric::from_str("1e50").unwrap();
  let text = wide.to_string();
  assert!(!text.contains('E') && !text.contains('e'), "{text}");
  assert_eq!(text.len(), 51);
  assert!(text.starts_with('1'));

  let tiny = PgNumeric::from_str("1e-40").unwrap();
  let text = tiny.to_string();
  assert!(!text.contains('E') && !text.contains('e'), "{text}");
  assert!(text.starts_with("0."), "{text}");
  assert!(text.ends_with('1'));
}

#[test]
fn from_str_rejects_underscores_and_unbounded_exponents() {
  assert!(PgNumeric::from_str("1_000").is_err());
  assert!(PgNumeric::from_str("1e1000000000").is_err());
  assert!(PgNumeric::from_str("1e999999999999999999999").is_err());
  assert!(PgNumeric::from_str("1e50").is_ok());
  assert!(PgNumeric::from_str("1e-40").is_ok());
}

#[test]
fn inline_comparison_handles_scale_alignment_without_overflow() {
  assert_eq!(PgNumeric::small(10, 1), PgNumeric::small(100, 2));
  assert!(PgNumeric::small(1, 0) < PgNumeric::small(11, 1));
  assert!(PgNumeric::small(-1, 0) > PgNumeric::small(-11, 1));
  // A full-width coefficient compared against a fractional value must not
  // multiply past `i128`.
  assert!(PgNumeric::small(i128::MAX, 0) > PgNumeric::small(1, 1));
  assert!(PgNumeric::small(i128::MIN, 0) < PgNumeric::small(-1, 1));
}
