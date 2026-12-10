//! Integer and float parsing shared by the String and Hash commands.

use core::str;

use zmij::Buffer as ZmijBuffer;

use crate::{Error, Result};

/// Parses one canonical signed 64-bit integer.
///
/// Leading zeroes, explicit plus signs and negative zero are rejected like
/// Valkey rejects them, so a stored value is always in canonical form.
pub(crate) fn parse_i64(raw: &[u8]) -> Result<i64> {
  let text = str::from_utf8(raw).map_err(|_| Error::BadInteger)?;
  let bytes = text.as_bytes();
  let (negative, digits) = match bytes.first() {
    Some(b'-') => (true, bytes.get(1..).ok_or(Error::BadInteger)?),
    Some(b'+') => return Err(Error::BadInteger),
    Some(_) => (false, bytes),
    None => return Err(Error::BadInteger),
  };
  if digits.is_empty()
    || (digits.len() > 1 && digits.first() == Some(&b'0'))
    || (negative && digits == b"0")
    || !digits.iter().all(u8::is_ascii_digit)
  {
    return Err(Error::BadInteger);
  }
  text.parse::<i64>().map_err(|_| Error::BadInteger)
}

/// Parses one finite floating-point number.
pub(crate) fn parse_f64(raw: &[u8]) -> Result<f64> {
  let text = str::from_utf8(raw).map_err(|_| Error::BadFloat)?;
  let value = text.parse::<f64>().map_err(|_| Error::BadFloat)?;
  if value.is_finite() {
    Ok(value)
  } else {
    Err(Error::BadFloat)
  }
}

/// Maps negative zero onto positive zero so no caller observes `-0.0`.
#[inline]
pub(crate) fn normalize_zero(value: f64) -> f64 {
  if value == 0.0 { 0.0 } else { value }
}

/// Formats a float the way Valkey stores arithmetic results.
///
/// `zmij` emits the shortest round-trippable form (at most 17 significant
/// digits) with the same `0` special case Valkey uses.
pub(crate) fn format_float(value: f64) -> String {
  if value == 0.0 {
    String::from("0")
  } else {
    ZmijBuffer::new().format_finite(value).to_owned()
  }
}
