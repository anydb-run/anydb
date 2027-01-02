//! Order-preserving Base-100 BCD encoding for arbitrary-precision `numeric` keys.
//!
//! Total order: `-Infinity (0x00) < negative (0x01) < zero (0x02) < positive (0x03)
//! < Infinity (0x04) < NaN (0x05)`.
//!
//! Finite non-zero numbers are normalized as `0.d_1 d_2 ... d_k * 100^exp100`
//! with `1 <= d_1 <= 99`, `0 <= d_i <= 99`, `d_k != 0`. Each Base-100 digit
//! `d_i` is stored as `d_i + 1` (`0x01..=0x64`) followed by a `0x00` terminator.
//! Negative bodies (exponent, digits, terminator) are bitwise complemented so
//! larger magnitudes sort first while equal values (`1.5` and `1.50`) share one key.

use crate::{error::Error, prim::encode_i64_arr, sink::KeySink};

/// Rank byte for `-Infinity` in a numeric order key.
pub const NUMERIC_KEY_NEG_INFINITY: u8 = 0x00;
/// Rank byte for a negative finite value in a numeric order key.
pub const NUMERIC_KEY_NEGATIVE: u8 = 0x01;
/// Rank byte for zero (`0`, `-0.0`, `0.00`) in a numeric order key.
pub const NUMERIC_KEY_ZERO: u8 = 0x02;
/// Rank byte for a positive finite value in a numeric order key.
pub const NUMERIC_KEY_POSITIVE: u8 = 0x03;
/// Rank byte for `+Infinity` in a numeric order key.
pub const NUMERIC_KEY_INFINITY: u8 = 0x04;
/// Rank byte for `NaN` in a numeric order key.
pub const NUMERIC_KEY_NAN: u8 = 0x05;

#[inline]
fn emit_body_byte(negative: bool, byte: u8, out: &mut impl KeySink) {
  out.push(if negative { !byte } else { byte });
}

/// Emits normalized Base-100 pairs (`0..=99`, MSD to LSB) for `0.pairs * 100^exp100`.
pub fn emit_base100_pairs(
  negative: bool,
  exp100: i64,
  pairs_msd_to_lsb: &[u8],
  out: &mut impl KeySink,
) -> Result<(), Error> {
  for &pair in pairs_msd_to_lsb {
    if pair >= 100 {
      return Err(Error::InvalidNumeric);
    }
  }
  let Some(start) = pairs_msd_to_lsb.iter().position(|&pair| pair != 0) else {
    out.push(NUMERIC_KEY_ZERO);
    return Ok(());
  };
  let start_i64 = i64::try_from(start).map_err(|_| Error::NumericExponent)?;
  let adj_exp = exp100
    .checked_sub(start_i64)
    .ok_or(Error::NumericExponent)?;
  let mut end = pairs_msd_to_lsb.len();
  while end > start + 1 && pairs_msd_to_lsb[end - 1] == 0 {
    end -= 1;
  }

  out.reserve(1 + 8 + (end - start) + 1);
  out.push(if negative {
    NUMERIC_KEY_NEGATIVE
  } else {
    NUMERIC_KEY_POSITIVE
  });
  for byte in encode_i64_arr(adj_exp) {
    emit_body_byte(negative, byte, out);
  }
  for &pair in &pairs_msd_to_lsb[start..end] {
    emit_body_byte(negative, pair + 1, out);
  }
  emit_body_byte(negative, 0, out);
  Ok(())
}

/// Encodes `coef * 10^(-scale)` into Base-100 BCD order-preserving bytes without allocation.
pub fn encode_decimal_i128_base100(
  coef: i128,
  scale: i64,
  out: &mut impl KeySink,
) -> Result<(), Error> {
  if coef == 0 {
    out.push(NUMERIC_KEY_ZERO);
    return Ok(());
  }
  let negative = coef < 0;
  let mut mag = coef.unsigned_abs();
  let e10 = scale.checked_neg().ok_or(Error::NumericExponent)?;
  let mut rev = [0_u8; 20];
  let mut len = 0_usize;
  let lsb_100 = if e10.rem_euclid(2) != 0 {
    let low_digit = (mag % 10) as u8;
    mag /= 10;
    rev[len] = low_digit * 10;
    len += 1;
    e10
      .checked_sub(1)
      .ok_or(Error::NumericExponent)?
      .div_euclid(2)
  } else {
    e10.div_euclid(2)
  };
  while mag > 0 {
    rev[len] = (mag % 100) as u8;
    mag /= 100;
    len += 1;
  }
  rev[..len].reverse();
  let len_i64 = i64::try_from(len).map_err(|_| Error::NumericExponent)?;
  let exp100 = lsb_100.checked_add(len_i64).ok_or(Error::NumericExponent)?;
  emit_base100_pairs(negative, exp100, &rev[..len], out)
}

#[inline]
fn digit_at_pow(int_digits: &[u8], frac_digits: &[u8], pow: i64) -> u8 {
  if pow >= 0 {
    let Ok(idx_from_right) = usize::try_from(pow) else {
      return 0;
    };
    if idx_from_right < int_digits.len() {
      int_digits[int_digits.len() - 1 - idx_from_right] - b'0'
    } else {
      0
    }
  } else {
    let Ok(idx) = usize::try_from(pow.unsigned_abs() - 1) else {
      return 0;
    };
    if idx < frac_digits.len() {
      frac_digits[idx] - b'0'
    } else {
      0
    }
  }
}

/// Encodes validated ASCII decimal integer/fraction digit slices directly into
/// Base-100 BCD order-preserving bytes with zero heap allocation.
pub fn encode_decimal_ascii_base100(
  negative: bool,
  int_digits: &[u8],
  frac_digits: &[u8],
  out: &mut impl KeySink,
) -> Result<(), Error> {
  if !int_digits.iter().all(u8::is_ascii_digit) || !frac_digits.iter().all(u8::is_ascii_digit) {
    return Err(Error::InvalidNumeric);
  }
  let first_pow = if let Some(idx) = int_digits.iter().position(|&b| b != b'0') {
    i64::try_from(int_digits.len() - 1 - idx).map_err(|_| Error::NumericExponent)?
  } else if let Some(idx) = frac_digits.iter().position(|&b| b != b'0') {
    let pos = i64::try_from(idx + 1).map_err(|_| Error::NumericExponent)?;
    -pos
  } else {
    out.push(NUMERIC_KEY_ZERO);
    return Ok(());
  };

  let last_pow = if let Some(idx) = frac_digits.iter().rposition(|&b| b != b'0') {
    let pos = i64::try_from(idx + 1).map_err(|_| Error::NumericExponent)?;
    -pos
  } else if let Some(idx) = int_digits.iter().rposition(|&b| b != b'0') {
    i64::try_from(int_digits.len() - 1 - idx).map_err(|_| Error::NumericExponent)?
  } else {
    out.push(NUMERIC_KEY_ZERO);
    return Ok(());
  };

  let top_100 = first_pow.div_euclid(2);
  let bot_100 = last_pow.div_euclid(2);
  let exp100 = top_100.checked_add(1).ok_or(Error::NumericExponent)?;
  let pair_cnt = usize::try_from(top_100 - bot_100 + 1).map_err(|_| Error::NumericExponent)?;

  out.reserve(1 + 8 + pair_cnt + 1);
  out.push(if negative {
    NUMERIC_KEY_NEGATIVE
  } else {
    NUMERIC_KEY_POSITIVE
  });
  for byte in encode_i64_arr(exp100) {
    emit_body_byte(negative, byte, out);
  }
  let mut hi_pow = top_100 * 2 + 1;
  for _ in 0..pair_cnt {
    let hi = digit_at_pow(int_digits, frac_digits, hi_pow);
    let lo = digit_at_pow(int_digits, frac_digits, hi_pow - 1);
    emit_body_byte(negative, hi * 10 + lo + 1, out);
    hi_pow -= 2;
  }
  emit_body_byte(negative, 0, out);
  Ok(())
}
