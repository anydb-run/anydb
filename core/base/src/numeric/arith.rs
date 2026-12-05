//! Special-value arithmetic for [`PgNumeric`].

use super::PgNumeric;

pub(super) fn sign_product(left: &PgNumeric, right: &PgNumeric) -> PgNumeric {
  let neg_left = left.is_negative();
  let neg_right = right.is_negative();
  if neg_left ^ neg_right {
    PgNumeric::NegInfinity
  } else {
    PgNumeric::Infinity
  }
}

pub(super) fn special_add(left: &PgNumeric, right: &PgNumeric) -> PgNumeric {
  if left.is_nan() || right.is_nan() {
    return PgNumeric::NaN;
  }
  match (left, right) {
    (PgNumeric::Infinity, PgNumeric::NegInfinity)
    | (PgNumeric::NegInfinity, PgNumeric::Infinity) => PgNumeric::NaN,
    (PgNumeric::NegInfinity, _) | (_, PgNumeric::NegInfinity) => PgNumeric::NegInfinity,
    _ => PgNumeric::Infinity,
  }
}

pub(super) fn special_sub(left: &PgNumeric, right: &PgNumeric) -> PgNumeric {
  if left.is_nan() || right.is_nan() {
    return PgNumeric::NaN;
  }
  match (left, right) {
    (PgNumeric::Infinity, PgNumeric::Infinity)
    | (PgNumeric::NegInfinity, PgNumeric::NegInfinity) => PgNumeric::NaN,
    (PgNumeric::NegInfinity, _) | (_, PgNumeric::Infinity) => PgNumeric::NegInfinity,
    _ => PgNumeric::Infinity,
  }
}

pub(super) fn special_mul(left: &PgNumeric, right: &PgNumeric) -> PgNumeric {
  if left.is_nan() || right.is_nan() || left.is_zero() || right.is_zero() {
    PgNumeric::NaN
  } else {
    sign_product(left, right)
  }
}
