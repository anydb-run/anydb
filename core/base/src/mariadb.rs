//! MariaDB scalar type metadata: integer widths, `YEAR` normalization and
//! `VECTOR(N)` dimension bounds.
//!
//! The shared [`SqlType`] table cannot represent MariaDB's 24-bit `MEDIUMINT`
//! as a distinct variant, so [`MariaDbInt`] carries the exact width and range
//! while the storage type stays `Int4`.

use crate::sql_type::SqlType;

/// MariaDB integer family with its exact storage width.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MariaDbInt {
  /// `TINYINT`, 8-bit.
  Tiny,
  /// `SMALLINT`, 16-bit.
  Small,
  /// `MEDIUMINT`, 24-bit.
  Medium,
  /// `INT` / `INTEGER`, 32-bit.
  Int,
  /// `BIGINT`, 64-bit.
  Big,
}

impl MariaDbInt {
  /// Maps a MariaDB type spelling to its integer family.
  pub fn from_name(name: &str) -> Option<Self> {
    Some(match name.trim().to_ascii_lowercase().as_str() {
      "tinyint" => Self::Tiny,
      "smallint" => Self::Small,
      "mediumint" => Self::Medium,
      "int" | "integer" => Self::Int,
      "bigint" => Self::Big,
      _ => return None,
    })
  }

  /// Maps a shared scalar type to the integer family that stores it.
  ///
  /// `Int4` may be either `MEDIUMINT` or `INT`; the wider spelling is returned
  /// because a bare `Int4` no longer carries the dialect width.
  pub const fn from_sql_type(kind: SqlType) -> Option<Self> {
    Some(match kind {
      SqlType::Int1 | SqlType::Uint1 => Self::Tiny,
      SqlType::Int2 | SqlType::Uint2 => Self::Small,
      SqlType::Int4 | SqlType::Uint4 => Self::Int,
      SqlType::Int8 | SqlType::Uint8 => Self::Big,
      _ => return None,
    })
  }

  /// Shared scalar type that stores this family.
  pub const fn sql_type(self, unsigned: bool) -> SqlType {
    match (self, unsigned) {
      (Self::Tiny, false) => SqlType::Int1,
      (Self::Tiny, true) => SqlType::Uint1,
      (Self::Small, false) => SqlType::Int2,
      (Self::Small, true) => SqlType::Uint2,
      (Self::Medium | Self::Int, false) => SqlType::Int4,
      (Self::Medium | Self::Int, true) => SqlType::Uint4,
      (Self::Big, false) => SqlType::Int8,
      (Self::Big, true) => SqlType::Uint8,
    }
  }

  /// Storage width in bits.
  pub const fn bit_width(self) -> u32 {
    match self {
      Self::Tiny => 8,
      Self::Small => 16,
      Self::Medium => 24,
      Self::Int => 32,
      Self::Big => 64,
    }
  }

  /// Inclusive signed bound.
  pub const fn signed_bound(self) -> (i128, i128) {
    match self {
      Self::Tiny => (i8::MIN as i128, i8::MAX as i128),
      Self::Small => (i16::MIN as i128, i16::MAX as i128),
      Self::Medium => (-8_388_608, 8_388_607),
      Self::Int => (i32::MIN as i128, i32::MAX as i128),
      Self::Big => (i64::MIN as i128, i64::MAX as i128),
    }
  }

  /// Inclusive unsigned bound; the lower bound is always zero.
  pub const fn unsigned_bound(self) -> (u128, u128) {
    match self {
      Self::Tiny => (0, u8::MAX as u128),
      Self::Small => (0, u16::MAX as u128),
      Self::Medium => (0, 16_777_215),
      Self::Int => (0, u32::MAX as u128),
      Self::Big => (0, u64::MAX as u128),
    }
  }

  /// Whether a value fits the signed range.
  pub const fn fits_signed(self, value: i128) -> bool {
    let (min, max) = self.signed_bound();
    value >= min && value <= max
  }

  /// Whether a value fits the unsigned range.
  pub const fn fits_unsigned(self, value: u128) -> bool {
    let (min, max) = self.unsigned_bound();
    value >= min && value <= max
  }
}

/// Lowest four-digit `YEAR` value MariaDB accepts.
pub const MIN_YEAR: i32 = 1901;
/// Highest four-digit `YEAR` value MariaDB accepts.
pub const MAX_YEAR: i32 = 2155;

/// Normalizes a numeric `YEAR` input to its stored value.
///
/// Two-digit values `0..=69` map to `2000..=2069` and `70..=99` map to
/// `1970..=1999`. The four-digit range is `1901..=2155`, while the literal `0`
/// stays the special zero year. Every other input is rejected.
pub const fn normalize_year(raw: i32) -> Option<i32> {
  if raw == 0 {
    return Some(0);
  }
  if let 1..=69 = raw {
    return Some(2000 + raw);
  }
  if let 70..=99 = raw {
    return Some(1900 + raw);
  }
  if let MIN_YEAR..=MAX_YEAR = raw {
    return Some(raw);
  }
  None
}

/// Normalizes a textual `YEAR` input, distinguishing two-digit `00` from
/// the four-digit zero year.
pub fn normalize_year_text(raw: &str) -> Option<i32> {
  let text = raw.trim();
  let digit_str = text.strip_prefix('+').unwrap_or(text);
  if digit_str.is_empty() || !digit_str.bytes().all(|byte| byte.is_ascii_digit()) {
    return None;
  }
  let value: i32 = digit_str.parse().ok()?;
  match digit_str.len() {
    1 | 2 => {
      if value == 0 {
        Some(2000)
      } else {
        normalize_year(value)
      }
    }
    // Only the literal zero year and an in-range four-digit year are stored
    // verbatim; the two-digit pivot must not reinterpret `0001..=0099`.
    4 => (value == 0 || (MIN_YEAR..=MAX_YEAR).contains(&value)).then_some(value),
    _ => None,
  }
}

/// Largest dimension MariaDB allows in `VECTOR(N)`.
pub const MAX_VECTOR_DIM: u32 = 16_383;

/// Validates a `VECTOR(N)` declaration.
///
/// MariaDB requires at least one dimension; the upper bound keeps the dense
/// `float4` payload addressable by a `u32` length header.
pub const fn validate_vector_dim(dim: u32) -> Option<u32> {
  if let 1..=MAX_VECTOR_DIM = dim {
    Some(dim)
  } else {
    None
  }
}
