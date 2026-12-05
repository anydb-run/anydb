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
//! fixed-width big-endian; [`ExtInt::encode_memcmp`] adds the order-preserving
//! variant used by TiKV keys, indexes and MariaDB `UNSIGNED` payloads.

#![no_std]

mod error;
mod text;

use core::{cmp::Ordering, fmt, hash::Hash};

pub use error::ExtIntError;
pub use text::IntText;

/// Maximum decimal length of a signed 128-bit value including the sign.
pub const TEXT_MAX_LEN: usize = 40;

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
  /// Writes the order-preserving big-endian representation into `out`.
  ///
  /// Signed widths flip the sign bit so that `-1 < 0 < 1` maps to increasing
  /// byte slices; unsigned widths equal [`Self::encode_be`]. This is the
  /// memcomparable encoding shared by TiKV indexes, MariaDB `UNSIGNED`
  /// payloads and Valkey sorted sets.
  #[inline]
  fn encode_memcmp(self, out: &mut [u8]) -> Result<(), ExtIntError> {
    self.encode_be(out)?;
    if Self::SIGNED {
      out[0] ^= 0x80;
    }
    Ok(())
  }
  /// Reads the order-preserving big-endian representation.
  #[inline]
  fn decode_memcmp(raw: &[u8]) -> Result<Self, ExtIntError> {
    if raw.len() != Self::BYTE_LEN {
      return Err(ExtIntError::InvalidInput);
    }
    let mut field = [0_u8; 16];
    let slot = &mut field[..Self::BYTE_LEN];
    slot.copy_from_slice(raw);
    if Self::SIGNED {
      slot[0] ^= 0x80;
    }
    Self::decode_be(slot)
  }

  /// Widens to `i128`; returns `None` when the value exceeds `i128::MAX`.
  fn to_i128(self) -> Option<i128>;
  /// Widens to `u128`; returns `None` for negative signed values.
  fn to_u128(self) -> Option<u128>;
  /// Converts from `i128` with an exact range check.
  fn from_i128(value: i128) -> Result<Self, ExtIntError>;
  /// Converts from `u128` with an exact range check.
  fn from_u128(value: u128) -> Result<Self, ExtIntError>;
  /// Converts to another width, preserving the value or reporting overflow.
  #[inline]
  fn convert<T: ExtInt>(self) -> Result<T, ExtIntError> {
    match self.to_i128() {
      Some(value) => T::from_i128(value),
      None => T::from_u128(self.to_u128().ok_or(ExtIntError::OutOfRange)?),
    }
  }
  /// Folds the value to the 32-bit input of PostgreSQL's `hash_uint32`.
  fn hash32(self) -> u32;

  /// Whether the value is zero.
  #[inline]
  fn is_zero(self) -> bool {
    self == Self::ZERO
  }

  /// Whether the value is negative.
  #[inline]
  fn is_negative(self) -> bool {
    Self::SIGNED && self.to_i128().is_some_and(|value| value < 0)
  }

  /// Compares against an `i128`.
  ///
  /// Only an unsigned value above `i128::MAX` has no `i128` form, and it is
  /// necessarily greater than any `i128`.
  #[inline]
  fn cmp_i128(self, other: i128) -> Ordering {
    self
      .to_i128()
      .map_or(Ordering::Greater, |value| value.cmp(&other))
  }

  /// Checked addition with the reason preserved.
  #[inline]
  fn try_add(self, rhs: Self) -> Result<Self, ExtIntError> {
    self.checked_add(rhs).ok_or(ExtIntError::OutOfRange)
  }

  /// Checked subtraction with the reason preserved.
  #[inline]
  fn try_sub(self, rhs: Self) -> Result<Self, ExtIntError> {
    self.checked_sub(rhs).ok_or(ExtIntError::OutOfRange)
  }

  /// Checked multiplication with the reason preserved.
  #[inline]
  fn try_mul(self, rhs: Self) -> Result<Self, ExtIntError> {
    self.checked_mul(rhs).ok_or(ExtIntError::OutOfRange)
  }

  /// Checked division distinguishing a zero divisor from overflow.
  #[inline]
  fn try_div(self, rhs: Self) -> Result<Self, ExtIntError> {
    if rhs.is_zero() {
      Err(ExtIntError::DivisionByZero)
    } else {
      self.checked_div(rhs).ok_or(ExtIntError::OutOfRange)
    }
  }

  /// Checked remainder distinguishing a zero divisor from overflow.
  #[inline]
  fn try_rem(self, rhs: Self) -> Result<Self, ExtIntError> {
    if rhs.is_zero() {
      Err(ExtIntError::DivisionByZero)
    } else {
      self.checked_rem(rhs).ok_or(ExtIntError::OutOfRange)
    }
  }

  /// Checked negation with the reason preserved.
  #[inline]
  fn try_neg(self) -> Result<Self, ExtIntError> {
    self.checked_neg().ok_or(ExtIntError::OutOfRange)
  }

  /// Checked left shift with the reason preserved.
  #[inline]
  fn try_shl(self, shift: u32) -> Result<Self, ExtIntError> {
    self.checked_shl(shift).ok_or(ExtIntError::InvalidShift)
  }

  /// Checked right shift with the reason preserved.
  #[inline]
  fn try_shr(self, shift: u32) -> Result<Self, ExtIntError> {
    self.checked_shr(shift).ok_or(ExtIntError::InvalidShift)
  }
}

/// Sign-specific inherent trait methods shared by the macro below.
macro_rules! ext_int_sign_body {
  (signed, $name:ident, $raw:ty) => {
    #[inline]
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
    fn parse_text(text: &str) -> Result<Self, ExtIntError> {
      crate::text::parse_signed(text, <$raw>::MIN as i128, <$raw>::MAX as i128)
        .map(|value| Self(value as $raw))
    }

    #[inline]
    fn text(self) -> IntText {
      IntText::from_signed(self.0 as i128)
    }

    #[inline]
    fn to_i128(self) -> Option<i128> {
      Some(self.0 as i128)
    }

    #[inline]
    fn to_u128(self) -> Option<u128> {
      u128::try_from(self.0).ok()
    }

    #[inline]
    fn from_i128(value: i128) -> Result<Self, ExtIntError> {
      <$raw>::try_from(value)
        .map(Self)
        .map_err(|_| ExtIntError::OutOfRange)
    }

    #[inline]
    fn from_u128(value: u128) -> Result<Self, ExtIntError> {
      <$raw>::try_from(value)
        .map(Self)
        .map_err(|_| ExtIntError::OutOfRange)
    }
  };
  (unsigned, $name:ident, $raw:ty) => {
    #[inline]
    fn checked_rem(self, rhs: Self) -> Option<Self> {
      self.0.checked_rem(rhs.0).map(Self)
    }

    #[inline]
    fn checked_neg(self) -> Option<Self> {
      if self.0 == 0 { Some(Self(0)) } else { None }
    }

    #[inline]
    fn parse_text(text: &str) -> Result<Self, ExtIntError> {
      crate::text::parse_unsigned(text, <$raw>::MAX as u128).map(|value| Self(value as $raw))
    }

    #[inline]
    fn text(self) -> IntText {
      IntText::from_unsigned(self.0 as u128)
    }

    #[inline]
    fn to_i128(self) -> Option<i128> {
      i128::try_from(self.0).ok()
    }

    #[inline]
    fn to_u128(self) -> Option<u128> {
      Some(self.0 as u128)
    }

    #[inline]
    fn from_i128(value: i128) -> Result<Self, ExtIntError> {
      <$raw>::try_from(value)
        .map(Self)
        .map_err(|_| ExtIntError::OutOfRange)
    }

    #[inline]
    fn from_u128(value: u128) -> Result<Self, ExtIntError> {
      <$raw>::try_from(value)
        .map(Self)
        .map_err(|_| ExtIntError::OutOfRange)
    }
  };
}

/// Expands one fixed-width integer wrapper around `$raw`.
macro_rules! define_ext_int_impl {
  (
    $name:ident, $raw:ty, $signed:literal, $sign:ident,
    $min_text:literal, $max_text:literal, $hash32:expr
  ) => {
    #[doc = concat!("Checked fixed-width integer backed by `", stringify!($raw), "`.")]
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
      #[inline]
      fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if f.width().is_none() && !f.sign_plus() {
          let mut buffer = itoa::Buffer::new();
          f.write_str(buffer.format(self.0))
        } else {
          fmt::Display::fmt(&self.0, f)
        }
      }
    }

    impl From<$name> for $raw {
      #[inline]
      fn from(value: $name) -> Self {
        value.0
      }
    }

    impl ExtInt for $name {
      const BIT_LEN: u32 = <$raw>::BITS;
      const BYTE_LEN: usize = core::mem::size_of::<$raw>();
      const SIGNED: bool = $signed;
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

      #[inline]
      fn encode_be(self, out: &mut [u8]) -> Result<(), ExtIntError> {
        if out.len() < Self::BYTE_LEN {
          return Err(ExtIntError::BufferTooSmall);
        }
        out[..Self::BYTE_LEN].copy_from_slice(&self.0.to_be_bytes());
        Ok(())
      }

      #[inline]
      fn decode_be(raw: &[u8]) -> Result<Self, ExtIntError> {
        let field: [u8; core::mem::size_of::<$raw>()] =
          raw.try_into().map_err(|_| ExtIntError::InvalidInput)?;
        Ok(Self(<$raw>::from_be_bytes(field)))
      }

      #[inline]
      fn hash32(self) -> u32 {
        ($hash32)(self.0)
      }

      ext_int_sign_body!($sign, $name, $raw);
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

macro_rules! define_ext_int {
  (
    signed $name:ident, $raw:ty, $min_text:literal, $max_text:literal,
    $hash32:expr
  ) => {
    define_ext_int_impl!($name, $raw, true, signed, $min_text, $max_text, $hash32);
  };
  (
    unsigned $name:ident, $raw:ty, $min_text:literal, $max_text:literal,
    $hash32:expr
  ) => {
    define_ext_int_impl!($name, $raw, false, unsigned, $min_text, $max_text, $hash32);
  };
}

define_ext_int!(
  signed Int8,
  i8,
  "-128",
  "127",
  |value: i8| value as i32 as u32
);
define_ext_int!(unsigned Uint8, u8, "0", "255", |value: u8| u32::from(value));
define_ext_int!(
  unsigned Uint16,
  u16,
  "0",
  "65535",
  |value: u16| u32::from(value)
);
define_ext_int!(
  unsigned Uint32,
  u32,
  "0",
  "4294967295",
  |value: u32| value
);
define_ext_int!(
  unsigned Uint64,
  u64,
  "0",
  "18446744073709551615",
  |value: u64| (value as u32) ^ ((value >> 32) as u32)
);
define_ext_int!(
  signed Int128,
  i128,
  "-170141183460469231731687303715884105728",
  "170141183460469231731687303715884105727",
  |value: i128| {
    let raw = value as u128;
    let folded = (raw as u32)
      ^ ((raw >> 32) as u32)
      ^ ((raw >> 64) as u32)
      ^ ((raw >> 96) as u32);
    // PostgreSQL inverts the high half for negative `int8` values, so the
    // folded i128 hash must invert the whole sign-extended result to stay
    // byte-compatible with `hashint8` across the shared integer hash family.
    if value < 0 { !folded } else { folded }
  }
);
define_ext_int!(
  unsigned Uint128,
  u128,
  "0",
  "340282366920938463463374607431768211455",
  |value: u128| {
    (value as u32)
      ^ ((value >> 32) as u32)
      ^ ((value >> 64) as u32)
      ^ ((value >> 96) as u32)
  }
);
