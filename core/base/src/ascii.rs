//! Strict ASCII integer and floating-point parsing shared by the wire
//! protocols.
//!
//! The parsers accept only canonical decimal text: no surrounding whitespace,
//! no leading plus sign, no redundant leading zeroes and no negative zero. A
//! protocol that needs a different grammar normalizes the bytes before calling
//! here, so a malformed payload never becomes a silently truncated value.

use core::str;

/// Parses one canonical signed 64-bit integer.
#[inline]
pub fn parse_i64(raw: &[u8]) -> Option<i64> {
  let (negative, digits) = match raw.split_first() {
    Some((b'-', rest)) => (true, rest),
    Some((b'+', _)) => return None,
    _ => (false, raw),
  };
  if !canonical_digits(digits) || (negative && digits == b"0") {
    return None;
  }
  let text = str::from_utf8(raw).ok()?;
  text.parse::<i64>().ok()
}

/// Parses one canonical unsigned 64-bit integer.
#[inline]
pub fn parse_u64(raw: &[u8]) -> Option<u64> {
  if !canonical_digits(raw) {
    return None;
  }
  str::from_utf8(raw).ok()?.parse::<u64>().ok()
}

/// Parses one finite decimal floating-point number.
///
/// The value must be ASCII and finite, so `inf`, `NaN` and an overflowing
/// exponent are rejected before they reach a numeric comparison.
#[inline]
pub fn parse_f64(raw: &[u8]) -> Option<f64> {
  if raw.is_empty() || !raw.is_ascii() {
    return None;
  }
  let value = str::from_utf8(raw).ok()?.parse::<f64>().ok()?;
  value.is_finite().then_some(value)
}

/// Whether `digits` is a non-empty run of ASCII digits without a leading zero
/// unless the whole run is exactly `"0"`.
#[inline]
fn canonical_digits(digits: &[u8]) -> bool {
  if digits.is_empty() {
    return false;
  }
  if digits.len() > 1 && digits[0] == b'0' {
    return false;
  }
  digits.iter().all(u8::is_ascii_digit)
}
