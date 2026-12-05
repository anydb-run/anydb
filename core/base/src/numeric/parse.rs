//! Numeric literal parsing and primitive conversions.

use core::str::FromStr;

use anydb_int::{Int128, Uint128};
use bigdecimal::BigDecimal;

use super::{
  MAX_SMALL_SCALE, SqlDecimal,
  small::{CompactI128, POW10},
};
use crate::error::Error;

/// PostgreSQL maximum number of digits before the decimal point.
const MAX_INTEGER_DIGIT_LEN: usize = 131_072;

/// PostgreSQL maximum number of digits after the decimal point.
const MAX_FRACTION_DIGIT_LEN: usize = 16_383;

/// Fast zero-allocation parser for decimal literals up to 38 digits.
fn parse_small_ascii(raw: &[u8]) -> Option<SqlDecimal> {
  if raw.is_empty() || raw.len() > 64 {
    return None;
  }
  let mut idx = 0_usize;
  let negative = match raw[idx] {
    b'-' => {
      idx += 1;
      true
    }
    b'+' => {
      idx += 1;
      false
    }
    _ => false,
  };
  let mut coef: u128 = 0;
  let mut frac_digit_cnt: i32 = 0;
  let mut seen_dot = false;
  let mut seen_digit = false;
  while idx < raw.len() {
    let byte = raw[idx];
    if byte == b'_' {
      return None;
    }
    if byte.is_ascii_digit() {
      seen_digit = true;
      coef = coef.checked_mul(10)?.checked_add(u128::from(byte - b'0'))?;
      if seen_dot {
        frac_digit_cnt += 1;
      }
      idx += 1;
    } else if byte == b'.' && !seen_dot {
      seen_dot = true;
      idx += 1;
    } else if byte == b'e' || byte == b'E' {
      break;
    } else {
      return None;
    }
  }
  if !seen_digit {
    return None;
  }
  let mut exp_adjust: i32 = 0;
  if idx < raw.len() {
    idx += 1;
    if idx >= raw.len() {
      return None;
    }
    let exp_neg = match raw[idx] {
      b'-' => {
        idx += 1;
        true
      }
      b'+' => {
        idx += 1;
        false
      }
      _ => false,
    };
    if idx >= raw.len() {
      return None;
    }
    let mut exp_val: i32 = 0;
    while idx < raw.len() {
      let byte = raw[idx];
      if !byte.is_ascii_digit() {
        return None;
      }
      exp_val = exp_val
        .checked_mul(10)?
        .checked_add(i32::from(byte - b'0'))?;
      if exp_val > 100 {
        return None;
      }
      idx += 1;
    }
    exp_adjust = if exp_neg { -exp_val } else { exp_val };
  }
  let mut scale = frac_digit_cnt - exp_adjust;
  if scale < 0 {
    let shift = (-scale) as usize;
    if shift > MAX_SMALL_SCALE as usize {
      return None;
    }
    coef = coef.checked_mul(POW10[shift] as u128)?;
    scale = 0;
  }
  if scale > i32::from(MAX_SMALL_SCALE) {
    return None;
  }
  let signed = if negative {
    let mag = i128::try_from(coef).ok()?;
    mag.checked_neg()?
  } else {
    i128::try_from(coef).ok()?
  };
  Some(SqlDecimal::Small {
    coef: CompactI128::new(signed),
    scale: scale as i16,
  })
}

/// Validates a literal that fell back to arbitrary precision.
///
/// Rejects underscores, which `BigDecimal::from_str` would accept, and bounds
/// the exponent so a later formatting or arithmetic pass cannot allocate
/// gigabytes from a literal such as `1e1000000000`.
fn validate_wide_literal(raw: &str) -> bool {
  let raw_byte = raw.as_bytes();
  let mut idx = usize::from(matches!(raw_byte.first(), Some(b'+' | b'-')));
  let mut int_len = 0_usize;
  let mut frac_len = 0_usize;
  let mut seen_digit = false;
  while idx < raw_byte.len() && raw_byte[idx].is_ascii_digit() {
    seen_digit = true;
    int_len += 1;
    idx += 1;
  }
  if raw_byte.get(idx) == Some(&b'.') {
    idx += 1;
    while idx < raw_byte.len() && raw_byte[idx].is_ascii_digit() {
      seen_digit = true;
      frac_len += 1;
      idx += 1;
    }
  }
  if !seen_digit {
    return false;
  }
  let mut exp = 0_i64;
  if idx < raw_byte.len() {
    if !matches!(raw_byte[idx], b'e' | b'E') {
      return false;
    }
    idx += 1;
    let exp_negative = match raw_byte.get(idx) {
      Some(b'-') => {
        idx += 1;
        true
      }
      Some(b'+') => {
        idx += 1;
        false
      }
      _ => false,
    };
    let exp_start = idx;
    while idx < raw_byte.len() {
      let byte = raw_byte[idx];
      if !byte.is_ascii_digit() {
        return false;
      }
      exp = match exp
        .checked_mul(10)
        .and_then(|value| value.checked_add(i64::from(byte - b'0')))
      {
        Some(value) => value,
        None => return false,
      };
      if exp > (MAX_INTEGER_DIGIT_LEN + MAX_FRACTION_DIGIT_LEN) as i64 {
        return false;
      }
      idx += 1;
    }
    if idx == exp_start {
      return false;
    }
    if exp_negative {
      exp = -exp;
    }
  }
  let scale = i64::try_from(frac_len).unwrap_or(i64::MAX) - exp;
  let int_digit = i64::try_from(int_len).unwrap_or(i64::MAX) + exp;
  scale <= MAX_FRACTION_DIGIT_LEN as i64 && int_digit <= MAX_INTEGER_DIGIT_LEN as i64
}

impl FromStr for SqlDecimal {
  type Err = Error;

  fn from_str(text: &str) -> Result<Self, Self::Err> {
    let trimmed = text.trim_ascii();
    if trimmed.eq_ignore_ascii_case("nan") {
      return Ok(Self::NaN);
    }
    if trimmed.eq_ignore_ascii_case("infinity")
      || trimmed.eq_ignore_ascii_case("+infinity")
      || trimmed.eq_ignore_ascii_case("inf")
      || trimmed.eq_ignore_ascii_case("+inf")
    {
      return Ok(Self::Infinity);
    }
    if trimmed.eq_ignore_ascii_case("-infinity") || trimmed.eq_ignore_ascii_case("-inf") {
      return Ok(Self::NegInfinity);
    }
    if let Some(small) = parse_small_ascii(trimmed.as_bytes()) {
      return Ok(small);
    }
    if trimmed.contains('_') || !validate_wide_literal(trimmed) {
      return Err(Error::NumericInvalid("invalid numeric literal"));
    }
    BigDecimal::from_str(trimmed)
      .map(Self::finite)
      .map_err(|_| Error::NumericInvalid("invalid numeric literal"))
  }
}

impl From<BigDecimal> for SqlDecimal {
  #[inline]
  fn from(value: BigDecimal) -> Self {
    Self::finite(value)
  }
}

macro_rules! from_integer {
  ($($ty:ty),* $(,)?) => {
    $(
      impl From<$ty> for SqlDecimal {
        #[inline]
        fn from(value: $ty) -> Self {
          Self::Small {
            coef: CompactI128::new(i128::from(value)),
            scale: 0,
          }
        }
      }
    )*
  };
}

from_integer!(i8, i16, i32, i64, u8, u16, u32, u64);

impl From<i128> for SqlDecimal {
  #[inline]
  fn from(value: i128) -> Self {
    Self::Small {
      coef: CompactI128::new(value),
      scale: 0,
    }
  }
}

impl From<u128> for SqlDecimal {
  #[inline]
  fn from(value: u128) -> Self {
    match i128::try_from(value) {
      Ok(signed) => Self::Small {
        coef: CompactI128::new(signed),
        scale: 0,
      },
      Err(_) => Self::Big(Box::new(BigDecimal::from(value))),
    }
  }
}

impl From<Int128> for SqlDecimal {
  #[inline]
  fn from(value: Int128) -> Self {
    Self::Small {
      coef: CompactI128::new(value.get()),
      scale: 0,
    }
  }
}

impl From<Uint128> for SqlDecimal {
  #[inline]
  fn from(value: Uint128) -> Self {
    Self::from(value.get())
  }
}
