use core::mem::size_of;
use std::str::FromStr;

use anydb_base::PgNumeric;
use anydb_int::{Int128, Uint128};
use bigdecimal::num_bigint::BigInt;

#[test]
fn special_value_parse_case_insensitively() {
  assert_eq!(PgNumeric::from_str("NaN").ok(), Some(PgNumeric::NaN));
  assert_eq!(PgNumeric::from_str(" nan ").ok(), Some(PgNumeric::NaN));
  assert_eq!(
    PgNumeric::from_str("Infinity").ok(),
    Some(PgNumeric::Infinity)
  );
  assert_eq!(PgNumeric::from_str("+inf").ok(), Some(PgNumeric::Infinity));
  assert_eq!(
    PgNumeric::from_str("-Infinity").ok(),
    Some(PgNumeric::NegInfinity)
  );
  assert_eq!(
    PgNumeric::from_str("-inf").ok(),
    Some(PgNumeric::NegInfinity)
  );
  assert!(PgNumeric::from_str("not a number").is_err());
}

#[test]
fn ordering_follows_postgres() {
  let nan = PgNumeric::NaN;
  let positive = PgNumeric::Infinity;
  let negative = PgNumeric::NegInfinity;
  let finite = PgNumeric::from(42_i128);

  assert_eq!(nan, PgNumeric::NaN);
  assert!(nan > positive);
  assert!(positive > finite);
  assert!(finite > negative);
  assert!(negative < nan);
  assert!(!nan.is_finite());
  assert!(nan.is_nan());
  assert!(positive.is_infinite());
  assert!(finite.is_finite());
}

#[test]
fn finite_arithmetic_keeps_scale() {
  let value = PgNumeric::from_str("12.34").unwrap();
  assert_eq!(value.to_string(), "12.34");
  assert_eq!(value.unscaled(), Some((BigInt::from(1234), 2)));
  assert_eq!(value.with_scale(4).to_string(), "12.3400");
  assert_eq!(
    PgNumeric::from_str("12.9")
      .unwrap()
      .with_scale(0)
      .to_string(),
    "13"
  );
}

#[test]
fn rounding_is_half_away_from_zero() {
  let below = PgNumeric::from_str("2.5").unwrap();
  let negative = PgNumeric::from_str("-2.5").unwrap();
  let above = PgNumeric::from_str("3.5").unwrap();
  assert_eq!(below.round(0).to_string(), "3");
  assert_eq!(negative.round(0).to_string(), "-3");
  assert_eq!(above.round(0).to_string(), "4");
  assert!(PgNumeric::NaN.round(0).is_nan());
  assert_eq!(PgNumeric::Infinity.round(0), PgNumeric::Infinity);
}

#[test]
fn extension_integer_converts_losslessly() {
  assert_eq!(PgNumeric::from(Int128::new(-5)).to_string(), "-5");
  assert_eq!(
    PgNumeric::from(Uint128::new(u128::MAX)).to_string(),
    u128::MAX.to_string()
  );
}

#[test]
fn small_inline_arithmetic_and_size() {
  assert!(size_of::<PgNumeric>() <= 32);
  let a = PgNumeric::from_str("123.45").unwrap();
  let b = PgNumeric::from_str("0.550").unwrap();
  assert!(a.is_small());
  assert!(b.is_small());
  let sum = a.add_ref(&b);
  assert!(sum.is_small());
  assert_eq!(sum.to_string(), "124.000");
  assert_eq!(sum, PgNumeric::from_str("124").unwrap());

  let diff = a.sub_ref(&b);
  assert_eq!(diff.to_string(), "122.900");

  let prod = PgNumeric::from_str("12.5")
    .unwrap()
    .mul_ref(&PgNumeric::from_str("0.04").unwrap());
  assert!(prod.is_small());
  assert_eq!(prod, PgNumeric::from_str("0.5").unwrap());

  let quot = PgNumeric::from_str("3")
    .unwrap()
    .div_ref(&PgNumeric::from_str("2").unwrap())
    .unwrap();
  assert!(quot.is_small());
  assert_eq!(quot.to_string(), "1.5");

  let big = PgNumeric::from_str("1234567890123456789012345678901234567890.1234567890").unwrap();
  assert!(!big.is_small());
  assert_eq!(
    big.add_ref(&PgNumeric::from(1_i32)).to_string(),
    "1234567890123456789012345678901234567891.1234567890"
  );
}
