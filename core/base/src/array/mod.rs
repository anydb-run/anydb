//! Flat packed PostgreSQL array representation with `O(1)` random indexing.
//!
//! Layout inside a single contiguous [`LocalHipByt`] buffer:
//! - Header (12 bytes):
//!   - `flag: u8` (`FLAG_HAS_NULL = 1`, `FLAG_FIXED = 2`, `FLAG_HAS_DIM = 4`)
//!   - `ndim: u8` (`0..=6`)
//!   - `elem_width: u16_le` (fixed byte width when `FLAG_FIXED`, `0` for varlen)
//!   - `elem_oid: u32_le` (`SqlType::oid`)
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

use core::{cmp::Ordering, fmt, str::from_utf8};

pub use builder::PgArrayBuilder;
pub use elem::fixed_elem_width;
use hipstr::LocalHipByt;
pub use parse::{ParsedArrayText, parse_array_text};
pub use reader::PgArrayRef;

use crate::{
  datum::{Datum, OwnedDatum},
  error::Error,
  sql_type::SqlType,
};

pub(crate) const HEADER_LEN: usize = 12;
pub(crate) const FLAG_HAS_NULL: u8 = 1;
pub(crate) const FLAG_FIXED: u8 = 2;
pub(crate) const FLAG_HAS_DIM: u8 = 4;
pub(crate) const FLAG_KNOWN: u8 = FLAG_HAS_NULL | FLAG_FIXED | FLAG_HAS_DIM;
pub(crate) const MAX_ARRAY_DIM: usize = 6;

/// Owned flat packed PostgreSQL array stored in one contiguous byte buffer.
#[derive(Debug, Clone)]
pub struct PgArray(LocalHipByt<'static>);

impl PgArray {
  /// Empty zero-dimensional array for element type `elem_ty`.
  pub fn empty(elem_ty: SqlType) -> Self {
    PgArrayBuilder::empty(elem_ty).finish_empty()
  }

  /// Packs a slice of `i32` values into a single buffer with zero NULLs.
  pub fn from_i32_slice(val_li: &[i32]) -> Self {
    let mut builder = PgArrayBuilder::with_capacity(SqlType::Int4, val_li.len(), false, 0)
      .expect("slice length fits the array layout");
    for &val in val_li {
      builder.push_fixed_bytes(&val.to_le_bytes());
    }
    builder.finish().expect("every fixed slot is written once")
  }

  /// Packs a slice of `f64` values into a single buffer with zero NULLs.
  pub fn from_f64_slice(val_li: &[f64]) -> Self {
    let mut builder = PgArrayBuilder::with_capacity(SqlType::Float8, val_li.len(), false, 0)
      .expect("slice length fits the array layout");
    for &val in val_li {
      builder.push_fixed_bytes(&val.to_le_bytes());
    }
    builder.finish().expect("every fixed slot is written once")
  }

  /// Packs a slice of `&str` values into a single buffer with an `O(1)` offset table.
  pub fn from_text_slice(val_li: &[&str]) -> Self {
    let total_byte_len: usize = val_li.iter().map(|s| s.len()).sum();
    let mut builder =
      PgArrayBuilder::with_capacity(SqlType::Text, val_li.len(), false, total_byte_len)
        .expect("slice length fits the array layout");
    for &val in val_li {
      builder.push_varlen_bytes(val.as_bytes());
    }
    builder.finish().expect("every varlen slot is written once")
  }

  /// Packs borrowed [`Datum`] elements for element type `elem_ty`.
  pub fn from_datum_slice(elem_ty: SqlType, item_li: &[Datum<'_>]) -> Result<Self, Error> {
    if item_li.is_empty() {
      return Ok(Self::empty(elem_ty));
    }
    let has_null = item_li.iter().any(|item| item.is_null());
    let mut builder = PgArrayBuilder::with_capacity(elem_ty, item_li.len(), has_null, 0)?;
    for &item in item_li {
      builder.push_datum(item)?;
    }
    builder.finish()
  }

  /// Packs owned [`OwnedDatum`] elements for element type `elem_ty`.
  pub fn from_owned_slice(elem_ty: SqlType, item_li: &[OwnedDatum]) -> Result<Self, Error> {
    if item_li.is_empty() {
      return Ok(Self::empty(elem_ty));
    }
    let has_null = item_li.iter().any(OwnedDatum::is_null);
    let mut builder = PgArrayBuilder::with_capacity(elem_ty, item_li.len(), has_null, 0)?;
    for item in item_li {
      builder.push_datum(item.as_datum())?;
    }
    builder.finish()
  }

  /// Wraps an already encoded flat buffer after validating its container layout.
  #[inline]
  pub fn from_raw_bytes(raw: LocalHipByt<'static>) -> Option<Self> {
    PgArrayRef::from_bytes(raw.as_slice())?;
    Some(Self(raw))
  }

  /// Parses PostgreSQL array text literal `{...}` for element type `elem_ty`.
  pub fn parse_pg_text(elem_ty: SqlType, raw: &[u8]) -> Result<Self, Error> {
    let text = from_utf8(raw).map_err(|_| Error::InvalidText("invalid utf-8 array text"))?;
    let trimmed = text.trim_ascii();
    if trimmed == "{}" {
      return Ok(Self::empty(elem_ty));
    }
    let parsed = parse_array_text(trimmed)?;
    if parsed.item_li.is_empty() {
      return Ok(Self::empty(elem_ty));
    }
    let has_null = parsed.item_li.iter().any(Option::is_none);
    let mut builder =
      PgArrayBuilder::with_dim_li(elem_ty, &parsed.dim_li, &parsed.lbound_li, has_null, 0)?;
    for item in parsed.item_li {
      match item {
        None => builder.push_null(),
        Some(elem_str) => builder.push_elem_text(&elem_str)?,
      }
    }
    builder.finish()
  }

  /// Borrows a zero-copy reader over this packed array.
  #[inline]
  pub fn as_ref(&self) -> PgArrayRef<'_> {
    PgArrayRef::from_validated(self.0.as_slice())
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

impl PartialEq for PgArray {
  fn eq(&self, other: &Self) -> bool {
    self.as_ref() == other.as_ref()
  }
}

impl Eq for PgArray {}

impl PartialOrd for PgArray {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for PgArray {
  fn cmp(&self, other: &Self) -> Ordering {
    self.as_ref().cmp(&other.as_ref())
  }
}

impl fmt::Display for PgArray {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Display::fmt(&self.as_ref(), f)
  }
}
