//! MariaDB integer arithmetic: unsigned subtraction and exact integer division.

use anydb_base::SqlDecimal;
use anydb_sql_dialect::MariaDbInt;

use crate::error::{Error, Result};

/// Scale MariaDB adds to an integer `/` result (`div_precision_increment`).
pub const DIV_PRECISION_INCREMENT: i16 = 4;

/// Result of an unsigned subtraction under either `sql_mode` setting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MariaDbDifference {
  /// `NO_UNSIGNED_SUBTRACTION` is set, so the result lives in the signed domain.
  Signed(i128),
  /// Default mode keeps the result unsigned and wraps on underflow.
  Unsigned(u128),
}

/// Subtracts two unsigned 64-bit values with MariaDB `sql_mode` semantics.
///
/// Without `NO_UNSIGNED_SUBTRACTION` MariaDB keeps the expression unsigned, so
/// an underflow wraps modulo `2^width`. With the flag the expression is
/// evaluated in the signed domain and may be negative. `width` is the declared
/// storage width in bits and must be `1..=64`.
pub fn unsigned_subtract(
  left: u64,
  right: u64,
  width: u32,
  no_unsigned_subtraction: bool,
) -> Result<MariaDbDifference> {
  if width == 0 || width > 64 {
    return Err(Error::InvalidArgument("unsigned width must be 1..=64"));
  }
  if no_unsigned_subtraction {
    return Ok(MariaDbDifference::Signed(
      i128::from(left) - i128::from(right),
    ));
  }
  let raw = u128::from(left).wrapping_sub(u128::from(right));
  Ok(MariaDbDifference::Unsigned(mask_to_width(raw, width)))
}

/// Masks an unsigned value to its declared storage width.
const fn mask_to_width(value: u128, width: u32) -> u128 {
  if width >= 128 {
    value
  } else {
    value & ((1_u128 << width) - 1)
  }
}

/// Checks that `value` fits the signed or unsigned range of `kind`.
pub fn check_integer_range(kind: MariaDbInt, unsigned: bool, value: i128) -> Result<()> {
  if unsigned {
    let Ok(raw) = u128::try_from(value) else {
      return Err(Error::NumericOutOfRange("unsigned integer"));
    };
    if kind.fits_unsigned(raw) {
      Ok(())
    } else {
      Err(Error::NumericOutOfRange("unsigned integer"))
    }
  } else if kind.fits_signed(value) {
    Ok(())
  } else {
    Err(Error::NumericOutOfRange("signed integer"))
  }
}

/// Divides two integers with MariaDB's exact `DECIMAL` result.
///
/// MariaDB never truncates integer `/` to an integer; it produces a `DECIMAL`
/// with [`DIV_PRECISION_INCREMENT`] extra fractional digits.
pub fn integer_divide(left: i128, right: i128) -> Result<SqlDecimal> {
  if right == 0 {
    return Err(Error::DivisionByZero);
  }
  let quotient = SqlDecimal::small(left, 0)
    .div_ref(&SqlDecimal::small(right, 0))
    .ok_or(Error::DivisionByZero)?;
  Ok(quotient.round(i64::from(DIV_PRECISION_INCREMENT)))
}
