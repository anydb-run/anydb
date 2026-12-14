//! Special-value arithmetic for [`SqlDecimal`].

use super::SqlDecimal;

pub(super) fn sign_product(left: &SqlDecimal, right: &SqlDecimal) -> SqlDecimal {
  let neg_left = left.is_negative();
  let neg_right = right.is_negative();
  if neg_left ^ neg_right {
    SqlDecimal::NegInfinity
  } else {
    SqlDecimal::Infinity
  }
}

pub(super) fn special_add(left: &SqlDecimal, right: &SqlDecimal) -> SqlDecimal {
  if left.is_nan() || right.is_nan() {
    return SqlDecimal::NaN;
  }
  match (left, right) {
    (SqlDecimal::Infinity, SqlDecimal::NegInfinity)
    | (SqlDecimal::NegInfinity, SqlDecimal::Infinity) => SqlDecimal::NaN,
    (SqlDecimal::NegInfinity, _) | (_, SqlDecimal::NegInfinity) => SqlDecimal::NegInfinity,
    _ => SqlDecimal::Infinity,
  }
}

pub(super) fn special_sub(left: &SqlDecimal, right: &SqlDecimal) -> SqlDecimal {
  if left.is_nan() || right.is_nan() {
    return SqlDecimal::NaN;
  }
  match (left, right) {
    (SqlDecimal::Infinity, SqlDecimal::Infinity)
    | (SqlDecimal::NegInfinity, SqlDecimal::NegInfinity) => SqlDecimal::NaN,
    (SqlDecimal::NegInfinity, _) | (_, SqlDecimal::Infinity) => SqlDecimal::NegInfinity,
    _ => SqlDecimal::Infinity,
  }
}

pub(super) fn special_mul(left: &SqlDecimal, right: &SqlDecimal) -> SqlDecimal {
  if left.is_nan() || right.is_nan() || left.is_zero() || right.is_zero() {
    SqlDecimal::NaN
  } else {
    sign_product(left, right)
  }
}
