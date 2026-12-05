//! Checked fixed-width integer core for the anydb engine.
//!
//! Ten widths are covered: `i8`, `u8`, `i16`, `u16`, `i32`, `u32`, `i64`,
//! `u64`, `i128` and `u128`. Every wrapper name carries its bit width
//! (`Int16` is 16 bits wide). Dialects that name integer types by byte length
//! are intentionally not mirrored here.
//!
//! Every arithmetic operation is checked: an overflow yields
//! [`ExtIntError::OutOfRange`], a zero divisor yields
//! [`ExtIntError::DivisionByZero`] and an out-of-range shift yields
//! [`ExtIntError::InvalidShift`].
//!
//! Decimal parsing accepts an optional sign and ASCII whitespace, and unsigned
//! widths reject a leading `-`. Binary I/O is fixed-width big-endian;
//! [`ExtInt::encode_memcmp`] adds the order-preserving variant shared by
//! engine index keys and other multi-engine payloads.

#![no_std]

mod error;
mod text;

use core::{fmt, hash::Hash};

pub use error::ExtIntError;

/// A checked fixed-width integer.
///
/// `checked_*` methods mirror the standard library and return `None` when the
/// result does not fit or the divisor is zero. The `try_*` methods keep the
/// reason in an [`ExtIntError`].
pub trait ExtInt: Copy + Ord + Hash + fmt::Debug + fmt::Display + Default + 'static {
  /// Width in bytes.
  const BYTE_LEN: usize;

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
  /// Writes the fixed-width big-endian representation into `out`.
  fn encode_be(self, out: &mut [u8]) -> Result<(), ExtIntError>;
  /// Reads the fixed-width big-endian representation.
  fn decode_be(raw: &[u8]) -> Result<Self, ExtIntError>;
  /// Writes the order-preserving big-endian representation into `out`.
  ///
  /// Signed widths flip the sign bit so that `-1 < 0 < 1` maps to increasing
  /// byte slices; unsigned widths equal [`Self::encode_be`]. This is the
  /// memcomparable encoding shared by engine index keys and other
  /// multi-engine payloads.
  fn encode_memcmp(self, out: &mut [u8]) -> Result<(), ExtIntError>;
  /// Reads the order-preserving big-endian representation.
  fn decode_memcmp(raw: &[u8]) -> Result<Self, ExtIntError>;

  /// Widens to `i128`; returns `None` when the value exceeds `i128::MAX`.
  fn to_i128(self) -> Option<i128>;
  /// Widens to `u128`; returns `None` for negative signed values.
  fn to_u128(self) -> Option<u128>;
  /// Converts from `i128` with an exact range check.
  fn from_i128(value: i128) -> Result<Self, ExtIntError>;
  /// Converts from `u128` with an exact range check.
  fn from_u128(value: u128) -> Result<Self, ExtIntError>;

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
    if rhs == Self::default() {
      Err(ExtIntError::DivisionByZero)
    } else {
      self.checked_div(rhs).ok_or(ExtIntError::OutOfRange)
    }
  }

  /// Checked remainder distinguishing a zero divisor from overflow.
  #[inline]
  fn try_rem(self, rhs: Self) -> Result<Self, ExtIntError> {
    if rhs == Self::default() {
      Err(ExtIntError::DivisionByZero)
    } else {
      self.checked_rem(rhs).ok_or(ExtIntError::OutOfRange)
    }
  }
}

/// Trait methods shared by every signed wrapper.
macro_rules! ext_int_signed_body {
  ($raw:ty) => {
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
}

/// Trait methods shared by every unsigned wrapper.
macro_rules! ext_int_unsigned_body {
  ($raw:ty) => {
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
  ($name:ident, $raw:ty, $signed:literal, $body:ident) => {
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

    impl ExtInt for $name {
      const BYTE_LEN: usize = core::mem::size_of::<$raw>();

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
      fn encode_memcmp(self, out: &mut [u8]) -> Result<(), ExtIntError> {
        self.encode_be(out)?;
        if $signed {
          out[0] ^= 0x80;
        }
        Ok(())
      }

      #[inline]
      fn decode_memcmp(raw: &[u8]) -> Result<Self, ExtIntError> {
        let mut field: [u8; core::mem::size_of::<$raw>()] =
          raw.try_into().map_err(|_| ExtIntError::InvalidInput)?;
        if $signed {
          field[0] ^= 0x80;
        }
        Ok(Self(<$raw>::from_be_bytes(field)))
      }

      $body!($raw);
    }
  };
}

macro_rules! define_ext_int {
  (signed $name:ident, $raw:ty) => {
    define_ext_int_impl!($name, $raw, true, ext_int_signed_body);
  };
  (unsigned $name:ident, $raw:ty) => {
    define_ext_int_impl!($name, $raw, false, ext_int_unsigned_body);
  };
}

define_ext_int!(signed Int8, i8);
define_ext_int!(unsigned Uint8, u8);
define_ext_int!(signed Int16, i16);
define_ext_int!(unsigned Uint16, u16);
define_ext_int!(signed Int32, i32);
define_ext_int!(unsigned Uint32, u32);
define_ext_int!(signed Int64, i64);
define_ext_int!(unsigned Uint64, u64);
define_ext_int!(signed Int128, i128);
define_ext_int!(unsigned Uint128, u128);
