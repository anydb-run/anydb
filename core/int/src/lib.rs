//! Checked fixed-width integer core shared by the anydb engine and the
//! PostgreSQL extension.
//!
//! Seven widths are covered: `i8`, `u8`, `u16`, `u32`, `u64`, `i128` and
//! `u128`. Every arithmetic operation is checked: an overflow yields
//! [`ExtIntError::OutOfRange`], a zero divisor yields
//! [`ExtIntError::DivisionByZero`] and an out-of-range shift yields
//! [`ExtIntError::InvalidShift`].
//!
//! Text parsing follows the `pguint` rules: optional sign, decimal digits
//! only, ASCII whitespace trimmed, unsigned widths reject a leading `-`.
//! Formatting writes into a stack buffer and never allocates. Binary I/O is
//! fixed-width big-endian.

#![no_std]

use core::{cmp::Ordering, error::Error as CoreError, fmt, hash::Hash, str};

/// Maximum decimal length of a signed 128-bit value including the sign.
pub const TEXT_MAX_LEN: usize = 40;

/// Failure of an integer operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ExtIntError {
  /// Text is not a valid decimal integer literal.
  InvalidInput,
  /// A value or result does not fit the requested width.
  OutOfRange,
  /// The divisor is zero.
  DivisionByZero,
  /// The shift count is not smaller than the bit width.
  InvalidShift,
  /// The destination buffer cannot hold the encoded value.
  BufferTooSmall,
}

impl fmt::Display for ExtIntError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      Self::InvalidInput => "invalid integer text",
      Self::OutOfRange => "integer out of range",
      Self::DivisionByZero => "division by zero",
      Self::InvalidShift => "invalid shift count",
      Self::BufferTooSmall => "integer buffer too small",
    })
  }
}

impl CoreError for ExtIntError {}

/// Decimal text stored right-aligned in a fixed stack buffer.
#[derive(Clone, Copy)]
pub struct IntText {
  buf: [u8; TEXT_MAX_LEN],
  start: u8,
}

impl IntText {
  /// Formats a signed value into its decimal representation.
  fn from_signed(value: i128) -> Self {
    Self::from_part(value < 0, value.unsigned_abs())
  }

  /// Formats an unsigned value into its decimal representation.
  fn from_unsigned(value: u128) -> Self {
    Self::from_part(false, value)
  }

  /// Formats `magnitude` with an optional leading minus sign.
  fn from_part(negative: bool, magnitude: u128) -> Self {
    let mut buf = [0_u8; TEXT_MAX_LEN];
    let mut start = write_decimal(magnitude, &mut buf);
    if negative {
      start -= 1;
      buf[start] = b'-';
    }
    Self {
      buf,
      start: start as u8,
    }
  }

  /// Returns the decimal text.
  pub fn as_str(&self) -> &str {
    let raw = &self.buf[self.start as usize..];
    // SAFETY: `write_decimal` and `from_part` only ever store ASCII digits
    // and a leading minus sign, so the slice is valid UTF-8.
    unsafe { str::from_utf8_unchecked(raw) }
  }
}

impl fmt::Display for IntText {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.as_str())
  }
}

impl fmt::Debug for IntText {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self.as_str(), f)
  }
}

impl PartialEq for IntText {
  fn eq(&self, other: &Self) -> bool {
    self.as_str() == other.as_str()
  }
}

impl Eq for IntText {}

impl PartialEq<str> for IntText {
  fn eq(&self, other: &str) -> bool {
    self.as_str() == other
  }
}

impl PartialEq<&str> for IntText {
  fn eq(&self, other: &&str) -> bool {
    self.as_str() == *other
  }
}

impl AsRef<str> for IntText {
  fn as_ref(&self) -> &str {
    self.as_str()
  }
}

/// Writes decimal digits into the tail of `buf` and returns the start index.
///
/// Values that fit a `u64` use 64-bit division, which is measurably cheaper
/// than `u128` division on 64-bit targets.
fn write_decimal(magnitude: u128, buf: &mut [u8; TEXT_MAX_LEN]) -> usize {
  match u64::try_from(magnitude) {
    Ok(value) => write_digits_u64(value, buf),
    Err(_) => write_digits_u128(magnitude, buf),
  }
}

macro_rules! write_digits {
  ($value:expr, $buf:expr) => {{
    let mut value = $value;
    let mut pos = TEXT_MAX_LEN;
    loop {
      pos -= 1;
      $buf[pos] = b'0' + (value % 10) as u8;
      value /= 10;
      if value == 0 {
        break;
      }
    }
    pos
  }};
}

/// Writes a `u64` decimal into the tail of `buf`.
fn write_digits_u64(value: u64, buf: &mut [u8; TEXT_MAX_LEN]) -> usize {
  write_digits!(value, buf)
}

/// Writes a `u128` decimal into the tail of `buf`.
fn write_digits_u128(value: u128, buf: &mut [u8; TEXT_MAX_LEN]) -> usize {
  write_digits!(value, buf)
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

/// Accumulates ASCII decimal digits into a checked `u128`.
fn parse_digit_li(digit_li: &[u8]) -> Result<u128, ExtIntError> {
  let mut magnitude = 0_u128;
  for &digit in digit_li {
    if !digit.is_ascii_digit() {
      return Err(ExtIntError::InvalidInput);
    }
    magnitude = magnitude
      .checked_mul(10)
      .and_then(|value| value.checked_add(u128::from(digit - b'0')))
      .ok_or(ExtIntError::OutOfRange)?;
  }
  Ok(magnitude)
}

/// Parses a signed decimal literal bounded by `min` and `max`.
fn parse_signed(text: &str, min: i128, max: i128) -> Result<i128, ExtIntError> {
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
fn parse_unsigned(text: &str, max: u128) -> Result<u128, ExtIntError> {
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

/// Narrows an unsigned value through `TryFrom`, mapping every rejection to
/// [`ExtIntError::OutOfRange`].
fn narrow_unsigned<T>(value: u128) -> Result<T, ExtIntError>
where
  T: TryFrom<u128>,
{
  T::try_from(value).map_err(|_| ExtIntError::OutOfRange)
}

/// A checked fixed-width integer.
///
/// `checked_*` methods mirror the standard library and return `None` when the
/// result does not fit or the divisor is zero. The `try_*` methods keep the
/// reason in an [`ExtIntError`].
pub trait ExtInt: Copy + Ord + Hash + fmt::Debug + fmt::Display + Default + 'static {
  /// Width in bits.
  const BIT_LEN: u32;
  /// Width in bytes.
  const BYTE_LEN: usize;
  /// Whether the type carries a sign bit.
  const SIGNED: bool;
  /// Smallest value as decimal text.
  const MIN_TEXT: &'static str;
  /// Largest value as decimal text.
  const MAX_TEXT: &'static str;
  /// Additive identity.
  const ZERO: Self;

  /// Checked addition.
  fn checked_add(self, rhs: Self) -> Option<Self>;
  /// Checked subtraction.
  fn checked_sub(self, rhs: Self) -> Option<Self>;
  /// Checked multiplication.
  fn checked_mul(self, rhs: Self) -> Option<Self>;
  /// Checked division. Returns `None` for a zero divisor or the signed
  /// minimum divided by `-1`.
  fn checked_div(self, rhs: Self) -> Option<Self>;
  /// Checked remainder. A signed minimum modulo `-1` is `0`, as SQL requires.
  fn checked_rem(self, rhs: Self) -> Option<Self>;
  /// Checked unary negation.
  fn checked_neg(self) -> Option<Self>;
  /// Bitwise AND.
  fn bit_and(self, rhs: Self) -> Self;
  /// Bitwise OR.
  fn bit_or(self, rhs: Self) -> Self;
  /// Bitwise XOR.
  fn bit_xor(self, rhs: Self) -> Self;
  /// Bitwise NOT.
  fn bit_not(self) -> Self;
  /// Checked left shift.
  fn checked_shl(self, shift: u32) -> Option<Self>;
  /// Checked right shift: arithmetic for signed types, logical for unsigned.
  fn checked_shr(self, shift: u32) -> Option<Self>;

  /// Parses decimal text with optional surrounding ASCII whitespace and sign.
  fn parse_text(text: &str) -> Result<Self, ExtIntError>;
  /// Formats the value as stack-backed decimal text.
  fn text(self) -> IntText;
  /// Writes the fixed-width big-endian representation into `out`.
  fn encode_be(self, out: &mut [u8]) -> Result<(), ExtIntError>;
  /// Reads the fixed-width big-endian representation.
  fn decode_be(raw: &[u8]) -> Result<Self, ExtIntError>;

  /// Widens to `i128`; returns `None` when the value exceeds `i128::MAX`.
  fn to_i128(self) -> Option<i128>;
  /// Widens to `u128`; returns `None` for negative signed values.
  fn to_u128(self) -> Option<u128>;
  /// Converts from `i128` with an exact range check.
  fn from_i128(value: i128) -> Result<Self, ExtIntError>;
  /// Converts from `u128` with an exact range check.
  fn from_u128(value: u128) -> Result<Self, ExtIntError>;
  /// Converts to another width, preserving the value or reporting overflow.
  fn convert<T: ExtInt>(self) -> Result<T, ExtIntError> {
    match self.to_i128() {
      Some(value) => T::from_i128(value),
      None => T::from_u128(self.to_u128().ok_or(ExtIntError::OutOfRange)?),
    }
  }
  /// Folds the value to the 32-bit input of PostgreSQL's `hash_uint32`.
  fn hash32(self) -> u32;

  /// Whether the value is zero.
  fn is_zero(self) -> bool {
    self == Self::ZERO
  }

  /// Whether the value is negative.
  fn is_negative(self) -> bool {
    self.to_i128().is_some_and(|value| value < 0)
  }

  /// Compares against an `i128`.
  ///
  /// Only an unsigned value above `i128::MAX` has no `i128` form, and it is
  /// necessarily greater than any `i128`.
  fn cmp_i128(self, other: i128) -> Ordering {
    self
      .to_i128()
      .map_or(Ordering::Greater, |value| value.cmp(&other))
  }

  /// Checked addition with the reason preserved.
  fn try_add(self, rhs: Self) -> Result<Self, ExtIntError> {
    self.checked_add(rhs).ok_or(ExtIntError::OutOfRange)
  }

  /// Checked subtraction with the reason preserved.
  fn try_sub(self, rhs: Self) -> Result<Self, ExtIntError> {
    self.checked_sub(rhs).ok_or(ExtIntError::OutOfRange)
  }

  /// Checked multiplication with the reason preserved.
  fn try_mul(self, rhs: Self) -> Result<Self, ExtIntError> {
    self.checked_mul(rhs).ok_or(ExtIntError::OutOfRange)
  }

  /// Checked division distinguishing a zero divisor from overflow.
  fn try_div(self, rhs: Self) -> Result<Self, ExtIntError> {
    if rhs.is_zero() {
      Err(ExtIntError::DivisionByZero)
    } else {
      self.checked_div(rhs).ok_or(ExtIntError::OutOfRange)
    }
  }

  /// Checked remainder distinguishing a zero divisor from overflow.
  fn try_rem(self, rhs: Self) -> Result<Self, ExtIntError> {
    if rhs.is_zero() {
      Err(ExtIntError::DivisionByZero)
    } else {
      self.checked_rem(rhs).ok_or(ExtIntError::OutOfRange)
    }
  }

  /// Checked negation with the reason preserved.
  fn try_neg(self) -> Result<Self, ExtIntError> {
    self.checked_neg().ok_or(ExtIntError::OutOfRange)
  }

  /// Checked left shift with the reason preserved.
  fn try_shl(self, shift: u32) -> Result<Self, ExtIntError> {
    self.checked_shl(shift).ok_or(ExtIntError::InvalidShift)
  }

  /// Checked right shift with the reason preserved.
  fn try_shr(self, shift: u32) -> Result<Self, ExtIntError> {
    self.checked_shr(shift).ok_or(ExtIntError::InvalidShift)
  }
}

macro_rules! define_ext_int {
  (
    signed $name:ident, $raw:ty, $bit_len:literal, $byte_len:literal,
    $min_text:literal, $max_text:literal, $hash32:expr
  ) => {
    #[doc = concat!("Checked ", stringify!($bit_len), "-bit signed integer.")]
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
    #[repr(transparent)]
    pub struct $name(pub $raw);

    impl $name {
      /// Wraps a raw value.
      #[inline]
      pub const fn new(value: $raw) -> Self {
        Self(value)
      }

      /// Returns the raw value.
      #[inline]
      pub const fn get(self) -> $raw {
        self.0
      }
    }

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text().as_str())
      }
    }

    impl From<$name> for $raw {
      #[inline]
      fn from(value: $name) -> Self {
        value.0
      }
    }

    impl ExtInt for $name {
      const BIT_LEN: u32 = $bit_len;
      const BYTE_LEN: usize = $byte_len;
      const SIGNED: bool = true;
      const MIN_TEXT: &'static str = $min_text;
      const MAX_TEXT: &'static str = $max_text;
      const ZERO: Self = Self(0);

      #[inline]
      fn checked_add(self, rhs: Self) -> Option<Self> {
        self.0.checked_add(rhs.0).map(Self)
      }

      #[inline]
      fn checked_sub(self, rhs: Self) -> Option<Self> {
        self.0.checked_sub(rhs.0).map(Self)
      }

      #[inline]
      fn checked_mul(self, rhs: Self) -> Option<Self> {
        self.0.checked_mul(rhs.0).map(Self)
      }

      #[inline]
      fn checked_div(self, rhs: Self) -> Option<Self> {
        self.0.checked_div(rhs.0).map(Self)
      }

      fn checked_rem(self, rhs: Self) -> Option<Self> {
        if rhs.0 == 0 {
          None
        } else if rhs.0 == -1 {
          Some(Self(0))
        } else {
          Some(Self(self.0 % rhs.0))
        }
      }

      #[inline]
      fn checked_neg(self) -> Option<Self> {
        self.0.checked_neg().map(Self)
      }

      #[inline]
      fn bit_and(self, rhs: Self) -> Self {
        Self(self.0 & rhs.0)
      }

      #[inline]
      fn bit_or(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
      }

      #[inline]
      fn bit_xor(self, rhs: Self) -> Self {
        Self(self.0 ^ rhs.0)
      }

      #[inline]
      fn bit_not(self) -> Self {
        Self(!self.0)
      }

      #[inline]
      fn checked_shl(self, shift: u32) -> Option<Self> {
        self.0.checked_shl(shift).map(Self)
      }

      #[inline]
      fn checked_shr(self, shift: u32) -> Option<Self> {
        self.0.checked_shr(shift).map(Self)
      }

      fn parse_text(text: &str) -> Result<Self, ExtIntError> {
        parse_signed(text, <$raw>::MIN as i128, <$raw>::MAX as i128)
          .map(|value| Self(value as $raw))
      }

      fn text(self) -> IntText {
        IntText::from_signed(self.0 as i128)
      }

      fn encode_be(self, out: &mut [u8]) -> Result<(), ExtIntError> {
        if out.len() < Self::BYTE_LEN {
          return Err(ExtIntError::BufferTooSmall);
        }
        out[..Self::BYTE_LEN].copy_from_slice(&self.0.to_be_bytes());
        Ok(())
      }

      fn decode_be(raw: &[u8]) -> Result<Self, ExtIntError> {
        let field: [u8; $byte_len] = raw.try_into().map_err(|_| ExtIntError::InvalidInput)?;
        Ok(Self(<$raw>::from_be_bytes(field)))
      }

      #[inline]
      fn to_i128(self) -> Option<i128> {
        Some(self.0 as i128)
      }

      #[inline]
      fn to_u128(self) -> Option<u128> {
        u128::try_from(self.0).ok()
      }

      fn from_i128(value: i128) -> Result<Self, ExtIntError> {
        let range = <$raw>::MIN as i128..=<$raw>::MAX as i128;
        if range.contains(&value) {
          Ok(Self(value as $raw))
        } else {
          Err(ExtIntError::OutOfRange)
        }
      }

      fn from_u128(value: u128) -> Result<Self, ExtIntError> {
        if value > i128::MAX as u128 {
          Err(ExtIntError::OutOfRange)
        } else {
          Self::from_i128(value as i128)
        }
      }

      #[inline]
      fn hash32(self) -> u32 {
        ($hash32)(self.0)
      }
    }

    impl TryFrom<i128> for $name {
      type Error = ExtIntError;

      #[inline]
      fn try_from(value: i128) -> Result<Self, Self::Error> {
        Self::from_i128(value)
      }
    }

    impl TryFrom<u128> for $name {
      type Error = ExtIntError;

      #[inline]
      fn try_from(value: u128) -> Result<Self, Self::Error> {
        Self::from_u128(value)
      }
    }
  };

  (
    unsigned $name:ident, $raw:ty, $bit_len:literal, $byte_len:literal,
    $min_text:literal, $max_text:literal, $hash32:expr
  ) => {
    #[doc = concat!("Checked ", stringify!($bit_len), "-bit unsigned integer.")]
    #[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
    #[repr(transparent)]
    pub struct $name(pub $raw);

    impl $name {
      /// Wraps a raw value.
      #[inline]
      pub const fn new(value: $raw) -> Self {
        Self(value)
      }

      /// Returns the raw value.
      #[inline]
      pub const fn get(self) -> $raw {
        self.0
      }
    }

    impl fmt::Display for $name {
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.text().as_str())
      }
    }

    impl From<$name> for $raw {
      #[inline]
      fn from(value: $name) -> Self {
        value.0
      }
    }

    impl ExtInt for $name {
      const BIT_LEN: u32 = $bit_len;
      const BYTE_LEN: usize = $byte_len;
      const SIGNED: bool = false;
      const MIN_TEXT: &'static str = $min_text;
      const MAX_TEXT: &'static str = $max_text;
      const ZERO: Self = Self(0);

      #[inline]
      fn checked_add(self, rhs: Self) -> Option<Self> {
        self.0.checked_add(rhs.0).map(Self)
      }

      #[inline]
      fn checked_sub(self, rhs: Self) -> Option<Self> {
        self.0.checked_sub(rhs.0).map(Self)
      }

      #[inline]
      fn checked_mul(self, rhs: Self) -> Option<Self> {
        self.0.checked_mul(rhs.0).map(Self)
      }

      #[inline]
      fn checked_div(self, rhs: Self) -> Option<Self> {
        self.0.checked_div(rhs.0).map(Self)
      }

      #[inline]
      fn checked_rem(self, rhs: Self) -> Option<Self> {
        self.0.checked_rem(rhs.0).map(Self)
      }

      fn checked_neg(self) -> Option<Self> {
        if self.0 == 0 { Some(Self(0)) } else { None }
      }

      #[inline]
      fn bit_and(self, rhs: Self) -> Self {
        Self(self.0 & rhs.0)
      }

      #[inline]
      fn bit_or(self, rhs: Self) -> Self {
        Self(self.0 | rhs.0)
      }

      #[inline]
      fn bit_xor(self, rhs: Self) -> Self {
        Self(self.0 ^ rhs.0)
      }

      #[inline]
      fn bit_not(self) -> Self {
        Self(!self.0)
      }

      #[inline]
      fn checked_shl(self, shift: u32) -> Option<Self> {
        self.0.checked_shl(shift).map(Self)
      }

      #[inline]
      fn checked_shr(self, shift: u32) -> Option<Self> {
        self.0.checked_shr(shift).map(Self)
      }

      fn parse_text(text: &str) -> Result<Self, ExtIntError> {
        parse_unsigned(text, <$raw>::MAX as u128).map(|value| Self(value as $raw))
      }

      fn text(self) -> IntText {
        IntText::from_unsigned(self.0 as u128)
      }

      fn encode_be(self, out: &mut [u8]) -> Result<(), ExtIntError> {
        if out.len() < Self::BYTE_LEN {
          return Err(ExtIntError::BufferTooSmall);
        }
        out[..Self::BYTE_LEN].copy_from_slice(&self.0.to_be_bytes());
        Ok(())
      }

      fn decode_be(raw: &[u8]) -> Result<Self, ExtIntError> {
        let field: [u8; $byte_len] = raw.try_into().map_err(|_| ExtIntError::InvalidInput)?;
        Ok(Self(<$raw>::from_be_bytes(field)))
      }

      fn to_i128(self) -> Option<i128> {
        i128::try_from(self.0).ok()
      }

      #[inline]
      fn to_u128(self) -> Option<u128> {
        Some(self.0 as u128)
      }

      fn from_i128(value: i128) -> Result<Self, ExtIntError> {
        if value < 0 {
          Err(ExtIntError::OutOfRange)
        } else {
          Self::from_u128(value as u128)
        }
      }

      fn from_u128(value: u128) -> Result<Self, ExtIntError> {
        narrow_unsigned::<$raw>(value).map(Self)
      }

      #[inline]
      fn hash32(self) -> u32 {
        ($hash32)(self.0)
      }
    }

    impl TryFrom<i128> for $name {
      type Error = ExtIntError;

      #[inline]
      fn try_from(value: i128) -> Result<Self, Self::Error> {
        Self::from_i128(value)
      }
    }

    impl TryFrom<u128> for $name {
      type Error = ExtIntError;

      #[inline]
      fn try_from(value: u128) -> Result<Self, Self::Error> {
        Self::from_u128(value)
      }
    }
  };
}

define_ext_int!(
  signed Int8,
  i8,
  8,
  1,
  "-128",
  "127",
  |value: i8| value as i32 as u32
);
define_ext_int!(
  unsigned Uint8,
  u8,
  8,
  1,
  "0",
  "255",
  |value: u8| u32::from(value)
);
define_ext_int!(
  unsigned Uint16,
  u16,
  16,
  2,
  "0",
  "65535",
  |value: u16| u32::from(value)
);
define_ext_int!(
  unsigned Uint32,
  u32,
  32,
  4,
  "0",
  "4294967295",
  |value: u32| value
);
define_ext_int!(
  unsigned Uint64,
  u64,
  64,
  8,
  "0",
  "18446744073709551615",
  |value: u64| (value as u32) ^ ((value >> 32) as u32)
);
define_ext_int!(
  signed Int128,
  i128,
  128,
  16,
  "-170141183460469231731687303715884105728",
  "170141183460469231731687303715884105727",
  |value: i128| {
    let raw = value as u128;
    let folded =
      (raw as u32) ^ ((raw >> 32) as u32) ^ ((raw >> 64) as u32) ^ ((raw >> 96) as u32);
    // PostgreSQL inverts the high half for negative `int8` values, so the
    // folded i128 hash must invert the whole sign-extended result to stay
    // byte-compatible with `hashint8` across the shared integer hash family.
    if value < 0 { !folded } else { folded }
  }
);
define_ext_int!(
  unsigned Uint128,
  u128,
  128,
  16,
  "0",
  "340282366920938463463374607431768211455",
  |value: u128| {
    (value as u32) ^ ((value >> 32) as u32) ^ ((value >> 64) as u32) ^ ((value >> 96) as u32)
  }
);
