//! Fixed-width binary hash values for the anydb engine and PostgreSQL extension.
//!
//! [`Hash16`] (16 bytes) and [`Hash32`] (32 bytes) wrap [`FixedHash<N>`] with
//! `#[repr(transparent)]`, 1-byte alignment, zero-allocation hex codecs and
//! exact byte ordering matching PostgreSQL's `bytea` lexicographic order.

#![no_std]
#![forbid(unsafe_code)]

mod siphash;

use core::{cmp::Ordering, error::Error, fmt, str};

pub use siphash::SipHash24;

/// Error returned when parsing text or converting a byte slice into [`FixedHash`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HashError {
  /// Text is not valid fixed-length hexadecimal (with optional `\x` prefix).
  InvalidText,
  /// Raw byte slice length does not match the fixed width.
  InvalidLength {
    /// Required byte width.
    expected: usize,
    /// Provided byte width.
    actual: usize,
  },
}

impl fmt::Display for HashError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::InvalidText => f.write_str("invalid fixed-width hash hex input"),
      Self::InvalidLength { expected, actual } => {
        write!(f, "expected {expected} bytes, got {actual}")
      }
    }
  }
}

impl Error for HashError {}

/// Fixed-width binary hash value backed by `[u8; N]` with 1-byte alignment.
#[derive(Clone, Copy, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub struct FixedHash<const N: usize>(pub [u8; N]);

/// 16-byte fixed-width binary hash (`hash16`).
pub type Hash16 = FixedHash<16>;

/// 32-byte fixed-width binary hash (`hash32`).
pub type Hash32 = FixedHash<32>;

impl<const N: usize> FixedHash<N> {
  /// Width in raw bytes.
  pub const BYTE_LEN: usize = N;
  /// Width in hexadecimal characters without prefix.
  pub const HEX_LEN: usize = N * 2;
  /// Width in PostgreSQL `\x<hex>` text representation.
  pub const PG_TEXT_LEN: usize = N * 2 + 2;
  /// All-zero hash value.
  pub const ZERO: Self = Self([0; N]);

  /// Wraps a fixed-width byte array.
  #[inline]
  #[must_use]
  pub const fn new(raw: [u8; N]) -> Self {
    Self(raw)
  }

  /// Unwraps the inner byte array.
  #[inline]
  #[must_use]
  pub const fn into_bytes(self) -> [u8; N] {
    self.0
  }

  /// Borrows the inner fixed-width byte array.
  #[inline]
  #[must_use]
  pub const fn as_bytes(&self) -> &[u8; N] {
    &self.0
  }

  /// Borrows the raw bytes as a slice.
  #[inline]
  #[must_use]
  pub const fn as_slice(&self) -> &[u8] {
    &self.0
  }

  /// Constructs a fixed-width hash from a slice whose length must equal `N`.
  #[inline]
  pub fn from_slice(raw: &[u8]) -> Result<Self, HashError> {
    let field: [u8; N] = raw.try_into().map_err(|_| HashError::InvalidLength {
      expected: N,
      actual: raw.len(),
    })?;
    Ok(Self(field))
  }

  /// Parses ASCII hex text with optional surrounding whitespace and `\x` / `\X` prefix.
  ///
  /// Accepts both lowercase and uppercase hexadecimal digits and rejects any
  /// length other than exactly `2 * N` digits after the optional prefix.
  pub fn parse_text(text: &str) -> Result<Self, HashError> {
    Self::parse_bytes_hex(text.as_bytes())
  }

  /// Parses ASCII hex bytes with optional surrounding whitespace and `\x` / `\X` prefix.
  pub fn parse_bytes_hex(raw: &[u8]) -> Result<Self, HashError> {
    let trimmed = raw.trim_ascii();
    let body = match trimmed {
      [b'\\', b'x' | b'X', rest @ ..] => rest,
      other => other,
    };
    byte_hex::decode_hex_array::<N>(body)
      .map(Self)
      .ok_or(HashError::InvalidText)
  }

  /// Writes `\x` followed by `2 * N` lowercase hex bytes into `out`.
  ///
  /// Returns `HashError::InvalidLength` without mutating `out` if `out` is
  /// shorter than [`Self::PG_TEXT_LEN`].
  #[inline]
  pub fn try_write_pg_hex_buf(&self, out: &mut [u8]) -> Result<usize, HashError> {
    let Some(target) = out.get_mut(..Self::PG_TEXT_LEN) else {
      return Err(HashError::InvalidLength {
        expected: Self::PG_TEXT_LEN,
        actual: out.len(),
      });
    };
    target[0] = b'\\';
    target[1] = b'x';
    let _ = byte_hex::encode_hex_slice(&self.0, &mut target[2..]);
    Ok(Self::PG_TEXT_LEN)
  }

  /// Writes `\x` followed by `2 * N` lowercase hex bytes into `out`.
  ///
  /// Returns the number of bytes written (`2 * N + 2`), or `0` without panicking
  /// if `out` is shorter than [`Self::PG_TEXT_LEN`].
  #[inline]
  pub fn write_pg_hex_buf(&self, out: &mut [u8]) -> usize {
    self.try_write_pg_hex_buf(out).unwrap_or_default()
  }

  /// Formats `\x` followed by `2 * N` lowercase hex digits using a stack buffer.
  pub fn fmt_pg_hex(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("\\x")?;
    byte_hex::fmt_hex(&self.0, f)
  }
}

impl<const N: usize> Default for FixedHash<N> {
  #[inline]
  fn default() -> Self {
    Self::ZERO
  }
}

impl<const N: usize> PartialOrd for FixedHash<N> {
  #[inline]
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl<const N: usize> Ord for FixedHash<N> {
  #[inline]
  fn cmp(&self, other: &Self) -> Ordering {
    // Specialize 16-byte and 32-byte comparisons onto big-endian u128 words;
    // LLVM constant-folds the const `N` match to straight-line register ops.
    match (N, self.0.as_chunks::<16>().0, other.0.as_chunks::<16>().0) {
      (16, [a], [b]) => u128::from_be_bytes(*a).cmp(&u128::from_be_bytes(*b)),
      (32, [a0, a1], [b0, b1]) => u128::from_be_bytes(*a0)
        .cmp(&u128::from_be_bytes(*b0))
        .then_with(|| u128::from_be_bytes(*a1).cmp(&u128::from_be_bytes(*b1))),
      _ => self.0.cmp(&other.0),
    }
  }
}

impl<const N: usize> fmt::Display for FixedHash<N> {
  #[inline]
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.fmt_pg_hex(f)
  }
}

impl<const N: usize> fmt::Debug for FixedHash<N> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("FixedHash(")?;
    self.fmt_pg_hex(f)?;
    f.write_str(")")
  }
}

impl<const N: usize> From<[u8; N]> for FixedHash<N> {
  #[inline]
  fn from(raw: [u8; N]) -> Self {
    Self(raw)
  }
}

impl<const N: usize> From<FixedHash<N>> for [u8; N] {
  #[inline]
  fn from(value: FixedHash<N>) -> Self {
    value.0
  }
}

impl<const N: usize> AsRef<[u8]> for FixedHash<N> {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    &self.0
  }
}

impl<const N: usize> str::FromStr for FixedHash<N> {
  type Err = HashError;

  #[inline]
  fn from_str(text: &str) -> Result<Self, Self::Err> {
    Self::parse_text(text)
  }
}
