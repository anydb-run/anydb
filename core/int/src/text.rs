//! Stack-backed decimal text formatting and parsing helpers.

use core::{cmp::Ordering, fmt, mem::MaybeUninit, slice, str};

use itoa::Buffer;

use crate::{ExtIntError, TEXT_MAX_LEN};

/// 10^19, the largest power of ten that fits a `u64`.
const POW10_19: u128 = 10_000_000_000_000_000_000;

/// Decimal text stored right-aligned in a fixed stack buffer.
#[derive(Clone, Copy)]
pub struct IntText {
  buf: [MaybeUninit<u8>; TEXT_MAX_LEN],
  start: u8,
}

impl IntText {
  /// Formats a signed value into its decimal representation.
  pub(crate) fn from_signed(value: i128) -> Self {
    let mut buffer = Buffer::new();
    Self::from_ascii(buffer.format(value))
  }

  /// Formats an unsigned value into its decimal representation.
  pub(crate) fn from_unsigned(value: u128) -> Self {
    let mut buffer = Buffer::new();
    Self::from_ascii(buffer.format(value))
  }

  /// Copies the right-aligned ASCII text into the stack buffer.
  fn from_ascii(text: &str) -> Self {
    let raw = text.as_bytes();
    let start = TEXT_MAX_LEN - raw.len();
    let mut buf = [MaybeUninit::<u8>::uninit(); TEXT_MAX_LEN];
    for (slot, byte) in buf[start..].iter_mut().zip(raw) {
      slot.write(*byte);
    }
    Self {
      buf,
      start: start as u8,
    }
  }

  /// Returns the decimal text.
  #[inline]
  pub fn as_str(&self) -> &str {
    let start = usize::from(self.start);
    // SAFETY: `from_ascii` initialised `start..TEXT_MAX_LEN` with ASCII bytes
    // and only that range is ever exposed.
    let raw = unsafe {
      slice::from_raw_parts(
        self.buf.as_ptr().cast::<u8>().add(start),
        TEXT_MAX_LEN - start,
      )
    };
    // SAFETY: the exposed bytes are ASCII according to the invariant above.
    unsafe { str::from_utf8_unchecked(raw) }
  }
}

impl fmt::Display for IntText {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.pad(self.as_str())
  }
}

impl fmt::Debug for IntText {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self.as_str(), f)
  }
}

impl PartialEq for IntText {
  #[inline]
  fn eq(&self, other: &Self) -> bool {
    self.as_str() == other.as_str()
  }
}

impl Eq for IntText {}

impl PartialEq<str> for IntText {
  #[inline]
  fn eq(&self, other: &str) -> bool {
    self.as_str() == other
  }
}

impl PartialEq<&str> for IntText {
  #[inline]
  fn eq(&self, other: &&str) -> bool {
    self.as_str() == *other
  }
}

impl AsRef<str> for IntText {
  #[inline]
  fn as_ref(&self) -> &str {
    self.as_str()
  }
}

/// A parsed sign and its remaining digit slice.
struct SignSplit<'a> {
  negative: bool,
  digit_li: &'a [u8],
}

/// Trims ASCII whitespace and splits an optional sign from the digits.
fn split_sign(text: &str) -> Result<SignSplit<'_>, ExtIntError> {
  let raw = text.trim_ascii().as_bytes();
  let (negative, digit_li) = match raw {
    [b'+', rest @ ..] => (false, rest),
    [b'-', rest @ ..] => (true, rest),
    _ => (false, raw),
  };
  if digit_li.is_empty() {
    return Err(ExtIntError::InvalidInput);
  }
  Ok(SignSplit { negative, digit_li })
}

/// Reports an overflow after confirming whether the trailing bytes are digits.
///
/// A non-digit byte always wins so malformed text keeps the same
/// `InvalidInput` error regardless of how many leading digits it carries.
fn overflow_or_invalid(raw: &[u8]) -> Result<u128, ExtIntError> {
  if raw.iter().all(u8::is_ascii_digit) {
    Err(ExtIntError::OutOfRange)
  } else {
    Err(ExtIntError::InvalidInput)
  }
}

/// Accumulates at most 19 ASCII digits into a `u64` without overflow checks.
#[inline]
fn parse_chunk(chunk: &[u8]) -> Result<u64, ExtIntError> {
  let mut part = 0_u64;
  for &byte in chunk {
    let digit = byte.wrapping_sub(b'0');
    if digit >= 10 {
      return Err(ExtIntError::InvalidInput);
    }
    // At most 19 digits stay below 10^19, which fits a `u64`.
    part = part * 10 + u64::from(digit);
  }
  Ok(part)
}

/// Accumulates ASCII decimal digits into a checked `u128`.
///
/// Up to 19 significant digits use plain 64-bit arithmetic. Wider inputs are
/// folded in 19-digit `u64` chunks, so at most two `u128` multiplications run
/// for the 20..=39 digit range.
fn parse_digit_li(digit_li: &[u8]) -> Result<u128, ExtIntError> {
  let first = digit_li
    .iter()
    .position(|&byte| byte != b'0')
    .unwrap_or(digit_li.len());
  let sig = &digit_li[first..];
  if sig.len() <= 19 {
    return parse_chunk(sig).map(u128::from);
  }
  if sig.len() > 39 {
    return overflow_or_invalid(sig);
  }
  let first_len = match sig.len() % 19 {
    0 => 19,
    rem => rem,
  };
  let (head, mut rest) = sig.split_at(first_len);
  let mut value = u128::from(parse_chunk(head)?);
  while !rest.is_empty() {
    let (chunk, tail) = rest.split_at(19);
    let part = parse_chunk(chunk)?;
    value = match value
      .checked_mul(POW10_19)
      .and_then(|acc| acc.checked_add(u128::from(part)))
    {
      Some(next) => next,
      None => return overflow_or_invalid(tail),
    };
    rest = tail;
  }
  Ok(value)
}

/// Parses a signed decimal literal bounded by `min` and `max`.
pub(crate) fn parse_signed(text: &str, min: i128, max: i128) -> Result<i128, ExtIntError> {
  let split = split_sign(text)?;
  let magnitude = parse_digit_li(split.digit_li)?;

  if split.negative {
    let limit = min.unsigned_abs();
    match magnitude.cmp(&limit) {
      Ordering::Greater => Err(ExtIntError::OutOfRange),
      Ordering::Equal => Ok(min),
      Ordering::Less => Ok(-(magnitude as i128)),
    }
  } else if magnitude > max as u128 {
    Err(ExtIntError::OutOfRange)
  } else {
    Ok(magnitude as i128)
  }
}

/// Parses an unsigned decimal literal bounded by `max`.
pub(crate) fn parse_unsigned(text: &str, max: u128) -> Result<u128, ExtIntError> {
  let split = split_sign(text)?;
  if split.negative {
    return Err(ExtIntError::InvalidInput);
  }
  let magnitude = parse_digit_li(split.digit_li)?;
  if magnitude > max {
    Err(ExtIntError::OutOfRange)
  } else {
    Ok(magnitude)
  }
}
