use core::mem::size_of;
use std::str::FromStr;

use anydb_base::SqlDecimal;
use anydb_int::{Int128, Uint128};
use bigdecimal::num_bigint::BigInt;

#[test]
fn special_value_parse_case_insensitively() {
  assert_eq!(SqlDecimal::from_str("NaN").ok(), Some(SqlDecimal::NaN));
  assert_eq!(SqlDecimal::from_str(" nan ").ok(), Some(SqlDecimal::NaN));
  assert_eq!(
    SqlDecimal::from_str("Infinity").ok(),
    Some(SqlDecimal::Infinity)
  );
  assert_eq!(
    SqlDecimal::from_str("+inf").ok(),
    Some(SqlDecimal::Infinity)
  );
  assert_eq!(
    SqlDecimal::from_str("-Infinity").ok(),
    Some(SqlDecimal::NegInfinity)
  );
  assert_eq!(
    SqlDecimal::from_str("-inf").ok(),
    Some(SqlDecimal::NegInfinity)
  );
  assert!(SqlDecimal::from_str("not a number").is_err());
}

#[test]
fn ordering_follows_postgres() {
  let nan = SqlDecimal::NaN;
  let positive = SqlDecimal::Infinity;
  let negative = SqlDecimal::NegInfinity;
  let finite = SqlDecimal::from(42_i128);

  assert_eq!(nan, SqlDecimal::NaN);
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
  let value = SqlDecimal::from_str("12.34").unwrap();
  assert_eq!(value.to_string(), "12.34");
  assert_eq!(value.unscaled(), Some((BigInt::from(1234), 2)));
  assert_eq!(value.with_scale(4).to_string(), "12.3400");
  assert_eq!(
    SqlDecimal::from_str("12.9")
      .unwrap()
      .with_scale(0)
      .to_string(),
    "13"
  );
}

#[test]
fn rounding_is_half_away_from_zero() {
  let below = SqlDecimal::from_str("2.5").unwrap();
  let negative = SqlDecimal::from_str("-2.5").unwrap();
  let above = SqlDecimal::from_str("3.5").unwrap();
  assert_eq!(below.round(0).to_string(), "3");
  assert_eq!(negative.round(0).to_string(), "-3");
  assert_eq!(above.round(0).to_string(), "4");
  assert!(SqlDecimal::NaN.round(0).is_nan());
  assert_eq!(SqlDecimal::Infinity.round(0), SqlDecimal::Infinity);
}

#[test]
fn extension_integer_converts_losslessly() {
  assert_eq!(SqlDecimal::from(Int128::new(-5)).to_string(), "-5");
  assert_eq!(
    SqlDecimal::from(Uint128::new(u128::MAX)).to_string(),
    u128::MAX.to_string()
  );
}

#[test]
fn small_inline_arithmetic_and_size() {
  assert!(size_of::<SqlDecimal>() <= 32);
  let a = SqlDecimal::from_str("123.45").unwrap();
  let b = SqlDecimal::from_str("0.550").unwrap();
  assert!(a.is_small());
  assert!(b.is_small());
  let sum = a.add_ref(&b);
  assert!(sum.is_small());
  assert_eq!(sum.to_string(), "124.000");
  assert_eq!(sum, SqlDecimal::from_str("124").unwrap());

  let diff = a.sub_ref(&b);
  assert_eq!(diff.to_string(), "122.900");

  let prod = SqlDecimal::from_str("12.5")
    .unwrap()
    .mul_ref(&SqlDecimal::from_str("0.04").unwrap());
  assert!(prod.is_small());
  assert_eq!(prod, SqlDecimal::from_str("0.5").unwrap());

  let quot = SqlDecimal::from_str("3")
    .unwrap()
    .div_ref(&SqlDecimal::from_str("2").unwrap())
    .unwrap();
  assert!(quot.is_small());
  assert_eq!(quot.to_string(), "1.5");

  let big = SqlDecimal::from_str("1234567890123456789012345678901234567890.1234567890").unwrap();
  assert!(!big.is_small());
  assert_eq!(
    big.add_ref(&SqlDecimal::from(1_i32)).to_string(),
    "1234567890123456789012345678901234567891.1234567890"
  );
}
