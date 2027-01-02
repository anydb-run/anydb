//! Flat packed PostgreSQL array representation with `O(1)` random indexing.
//!
//! Layout inside a single contiguous [`LocalHipByt`] buffer:
//! - Header (12 bytes):
//!   - `flag: u8` (`FLAG_HAS_NULL = 1`, `FLAG_FIXED = 2`, `FLAG_HAS_DIM = 4`)
//!   - `ndim: u8` (`0..=6`)
//!   - `elem_width: u16_le` (fixed byte width when `FLAG_FIXED`, `0` for varlen)
//!   - `elem_type_id: u32_le` (`SqlType::type_id`)
//!   - `len: u32_le` (total element count)
//! - Optional dimensions (`FLAG_HAS_DIM`): `ndim * (dim_len: i32_le, lbound: i32_le)`
//! - Optional null bitmap (`FLAG_HAS_NULL`): `len.div_ceil(8)` bytes, LSB-first (`1` = present, `0` = NULL)
//! - Payload:
//!   - `FLAG_FIXED`: `len * elem_width` bytes little-endian (NULL slots zeroed)
//!   - `!FLAG_FIXED`: `(len + 1)` cumulative `u32_le` byte offsets + contiguous varlen blob.

mod builder;
mod elem;
mod parse;
mod reader;
mod temporal;
mod text;
mod validate;

use core::{cmp::Ordering, fmt, str::from_utf8};

use anydb_spi_type::SqlType;
pub use builder::SqlArrayBuilder;
use hipstr::LocalHipByt;
pub use parse::{ParsedArrayText, parse_array_text};
pub use reader::SqlArrayRef;

use self::elem::is_valid_varlen_elem;
pub use self::elem::{fixed_elem_width, is_text_like_elem};
use crate::{
  datum::{Datum, OwnedDatum},
  error::Error,
};

pub(crate) const HEADER_LEN: usize = 12;
pub(crate) const FLAG_HAS_NULL: u8 = 1;
pub(crate) const FLAG_FIXED: u8 = 2;
pub(crate) const FLAG_HAS_DIM: u8 = 4;
pub(crate) const FLAG_KNOWN: u8 = FLAG_HAS_NULL | FLAG_FIXED | FLAG_HAS_DIM;
pub(crate) const MAX_ARRAY_DIM: usize = 6;

/// Whether `ty` has a fixed-width or varlen array element representation.
#[inline]
const fn is_array_elem(ty: SqlType) -> bool {
  fixed_elem_width(ty).is_some() || is_valid_varlen_elem(ty)
}

/// Rejects an element type that cannot occupy either array element layout.
#[inline]
fn ensure_elem_ty(elem_ty: SqlType) -> Result<(), Error> {
  if is_array_elem(elem_ty) {
    Ok(())
  } else {
    Err(Error::DatumType)
  }
}

/// Owned flat packed PostgreSQL array stored in one contiguous byte buffer.
#[derive(Debug, Clone)]
pub struct SqlArray(LocalHipByt<'static>);

impl SqlArray {
  /// Empty zero-dimensional array for element type `elem_ty`.
  ///
  /// An element type without a valid array representation (a pseudo type or an
  /// array type id) falls back to `text`: an empty array carries no element
  /// payload, so only the placeholder tag changes.
  pub fn empty(elem_ty: SqlType) -> Self {
    let elem_ty = if is_array_elem(elem_ty) {
      elem_ty
    } else {
      SqlType::Text
    };
    SqlArrayBuilder::empty(elem_ty).finish_empty()
  }

  /// Packs a slice of `i32` values into a single buffer with zero NULLs.
  pub fn from_i32_slice(val_li: &[i32]) -> Result<Self, Error> {
    let mut builder = SqlArrayBuilder::with_capacity(SqlType::Int4, val_li.len(), false, 0)?;
    for &val in val_li {
      builder.push_fixed_bytes(&val.to_le_bytes())?;
    }
    builder.finish()
  }

  /// Packs a slice of `f64` values into a single buffer with zero NULLs.
  pub fn from_f64_slice(val_li: &[f64]) -> Result<Self, Error> {
    let mut builder = SqlArrayBuilder::with_capacity(SqlType::Float8, val_li.len(), false, 0)?;
    for &val in val_li {
      builder.push_fixed_bytes(&val.to_le_bytes())?;
    }
    builder.finish()
  }

  /// Packs a slice of `&str` values into a single buffer with an `O(1)` offset table.
  pub fn from_text_slice(val_li: &[&str]) -> Result<Self, Error> {
    let total_byte_len = val_li.iter().map(|s| s.len()).sum();
    let mut builder =
      SqlArrayBuilder::with_capacity(SqlType::Text, val_li.len(), false, total_byte_len)?;
    for &val in val_li {
      builder.push_varlen_bytes(val.as_bytes())?;
    }
    builder.finish()
  }

  /// Packs borrowed [`Datum`] elements for element type `elem_ty`.
  pub fn from_datum_slice(elem_ty: SqlType, item_li: &[Datum<'_>]) -> Result<Self, Error> {
    ensure_elem_ty(elem_ty)?;
    if item_li.is_empty() {
      return Ok(Self::empty(elem_ty));
    }
    // The builder enables the null bitmap on the first null instead of
    // pre-scanning every element to predict it.
    let mut builder = SqlArrayBuilder::with_capacity(elem_ty, item_li.len(), false, 0)?;
    for &item in item_li {
      builder.push_datum(item)?;
    }
    builder.finish()
  }

  /// Packs owned [`OwnedDatum`] elements for element type `elem_ty`.
  pub fn from_owned_slice(elem_ty: SqlType, item_li: &[OwnedDatum]) -> Result<Self, Error> {
    ensure_elem_ty(elem_ty)?;
    if item_li.is_empty() {
      return Ok(Self::empty(elem_ty));
    }
    // The builder enables the null bitmap on the first null instead of
    // pre-scanning every element to predict it.
    let mut builder = SqlArrayBuilder::with_capacity(elem_ty, item_li.len(), false, 0)?;
    for item in item_li {
      builder.push_datum(item.as_datum())?;
    }
    builder.finish()
  }

  /// Wraps an already encoded flat buffer after validating its container layout.
  #[inline]
  pub fn from_raw_bytes(raw: LocalHipByt<'static>) -> Option<Self> {
    SqlArrayRef::from_bytes(raw.as_slice())?;
    Some(Self(raw))
  }

  /// Wraps a buffer whose invariants a builder or a validated reader already checked.
  #[inline]
  pub(crate) fn from_validated(raw: LocalHipByt<'static>) -> Self {
    Self(raw)
  }

  /// Parses PostgreSQL array text literal `{...}` for element type `elem_ty`.
  pub fn parse_pg_text(elem_ty: SqlType, raw: &[u8]) -> Result<Self, Error> {
    ensure_elem_ty(elem_ty)?;
    let text = from_utf8(raw).map_err(|_| Error::InvalidText("invalid utf-8 array text"))?;
    let trimmed = text.trim_ascii();
    if trimmed == "{}" {
      return Ok(Self::empty(elem_ty));
    }
    let parsed = parse_array_text(trimmed)?;
    if parsed.item_li.is_empty() {
      return Ok(Self::empty(elem_ty));
    }
    // The builder enables the null bitmap on the first null instead of
    // pre-scanning the parsed elements to predict it.
    let mut builder =
      SqlArrayBuilder::with_dim_li(elem_ty, &parsed.dim_li, &parsed.lbound_li, false, 0)?;
    for item in parsed.item_li {
      match item {
        None => builder.push_null()?,
        Some(elem_str) => builder.push_elem_text(&elem_str)?,
      }
    }
    builder.finish()
  }

  /// Borrows a zero-copy reader over this packed array.
  #[inline]
  pub fn as_ref(&self) -> SqlArrayRef<'_> {
    SqlArrayRef::from_validated(self.0.as_slice())
  }

  /// Borrows the complete binary buffer.
  #[inline]
  pub fn as_bytes(&self) -> &[u8] {
    self.0.as_slice()
  }

  /// Consumes the array into its backing buffer.
  #[inline]
  pub fn into_bytes(self) -> LocalHipByt<'static> {
    self.0
  }
}

impl PartialEq for SqlArray {
  fn eq(&self, other: &Self) -> bool {
    self.as_ref() == other.as_ref()
  }
}

impl Eq for SqlArray {}

impl PartialOrd for SqlArray {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for SqlArray {
  fn cmp(&self, other: &Self) -> Ordering {
    self.as_ref().cmp(&other.as_ref())
  }
}

impl fmt::Display for SqlArray {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.as_ref(), f)
  }
}
