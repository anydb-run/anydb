//! Flat packed PostgreSQL array representation with `O(1)` random indexing.
//!
//! Layout inside a single contiguous [`LocalHipByt`] buffer:
//! - Header (12 bytes):
//!   - `flags: u8` (`FLAG_HAS_NULL = 1`, `FLAG_FIXED = 2`, `FLAG_HAS_DIM = 4`)
//!   - `ndim: u8` (`0..=6`)
//!   - `elem_width: u16_le` (fixed byte width when `FLAG_FIXED`, `0` for varlen)
//!   - `elem_oid: u32_le` (`SqlType::oid`)
//!   - `len: u32_le` (total element count)
//! - Optional dimensions (`FLAG_HAS_DIM`): `ndim * (dim_len: i32_le, lbound: i32_le)`
//! - Optional null bitmap (`FLAG_HAS_NULL`): `len.div_ceil(8)` bytes, LSB-first (`1` = present, `0` = NULL)
//! - Payload:
//!   - `FLAG_FIXED`: `len * elem_width` bytes little-endian (NULL slots zeroed)
//!   - `!FLAG_FIXED`: `(len + 1)` cumulative `u32_le` byte offsets + contiguous varlen blob.

use core::{
  cmp::Ordering,
  fmt,
  iter::repeat_n,
  net::{Ipv4Addr, Ipv6Addr},
  str::from_utf8,
};

use hipstr::{LocalHipByt, LocalHipStr};
use ihash::{HashSet, HashSetExt};
use ipnet::IpNet;
use jiff::{Timestamp, fmt::strtime::BrokenDownTime};
use uuid::Uuid;
use zmij::Buffer as ZmijBuffer;

use crate::{
  datum::{Datum, OwnedDatum, PgInterval, write_date, write_time, write_time_tz},
  error::Error,
  id::Oid,
  json::{JsonbDoc, JsonbRef},
  numeric::PgNumeric,
  sql_type::SqlType,
};

const HEADER_LEN: usize = 12;
const FLAG_HAS_NULL: u8 = 1;
const FLAG_FIXED: u8 = 2;
const FLAG_HAS_DIM: u8 = 4;
const MAX_ARRAY_DIM: usize = 6;

/// Owned flat packed PostgreSQL array stored in one contiguous byte buffer.
#[derive(Debug, Clone)]
pub struct PgArray(LocalHipByt<'static>);

impl PgArray {
  /// Empty zero-dimensional array for element type `elem_ty`.
  pub fn empty(elem_ty: SqlType) -> Self {
    let builder = PgArrayBuilder::with_capacity(elem_ty, 0, false, 0);
    builder.finish_empty()
  }

  /// Packs a slice of `i32` values into a single buffer with zero NULLs.
  pub fn from_i32_slice(val_li: &[i32]) -> Self {
    let mut builder = PgArrayBuilder::with_capacity(SqlType::Int4, val_li.len(), false, 0);
    for &val in val_li {
      builder.push_fixed_bytes(&val.to_le_bytes());
    }
    builder.finish()
  }

  /// Packs a slice of `i64` values into a single buffer with zero NULLs.
  pub fn from_i64_slice(val_li: &[i64]) -> Self {
    let mut builder = PgArrayBuilder::with_capacity(SqlType::Int8, val_li.len(), false, 0);
    for &val in val_li {
      builder.push_fixed_bytes(&val.to_le_bytes());
    }
    builder.finish()
  }

  /// Packs a slice of `f64` values into a single buffer with zero NULLs.
  pub fn from_f64_slice(val_li: &[f64]) -> Self {
    let mut builder = PgArrayBuilder::with_capacity(SqlType::Float8, val_li.len(), false, 0);
    for &val in val_li {
      builder.push_fixed_bytes(&val.to_le_bytes());
    }
    builder.finish()
  }

  /// Packs a slice of `&str` values into a single buffer with an `O(1)` offset table.
  pub fn from_text_slice(val_li: &[&str]) -> Self {
    let total_byte_len: usize = val_li.iter().map(|s| s.len()).sum();
    let mut builder =
      PgArrayBuilder::with_capacity(SqlType::Text, val_li.len(), false, total_byte_len);
    for &val in val_li {
      builder.push_varlen_bytes(val.as_bytes());
    }
    builder.finish()
  }

  /// Packs borrowed [`Datum`] elements for element type `elem_ty`.
  pub fn from_datum_slice(elem_ty: SqlType, item_li: &[Datum<'_>]) -> Result<Self, Error> {
    if item_li.is_empty() {
      return Ok(Self::empty(elem_ty));
    }
    let has_null = item_li.iter().any(|item| item.is_null());
    let mut builder = PgArrayBuilder::with_capacity(elem_ty, item_li.len(), has_null, 0);
    for &item in item_li {
      builder.push_datum(item)?;
    }
    Ok(builder.finish())
  }

  /// Packs owned [`OwnedDatum`] elements for element type `elem_ty`.
  pub fn from_owned_slice(elem_ty: SqlType, item_li: &[OwnedDatum]) -> Result<Self, Error> {
    if item_li.is_empty() {
      return Ok(Self::empty(elem_ty));
    }
    let has_null = item_li.iter().any(OwnedDatum::is_null);
    let mut builder = PgArrayBuilder::with_capacity(elem_ty, item_li.len(), has_null, 0);
    for item in item_li {
      builder.push_datum(item.as_datum())?;
    }
    Ok(builder.finish())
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
    Ok(builder.finish())
  }

  /// Borrows a zero-copy reader over this packed array.
  #[inline]
  pub fn as_ref(&self) -> PgArrayRef<'_> {
    PgArrayRef(self.0.as_slice())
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

/// Zero-copy reader over a flat packed PostgreSQL array buffer.
#[derive(Debug, Clone, Copy)]
pub struct PgArrayRef<'a>(&'a [u8]);

impl<'a> PgArrayRef<'a> {
  /// Validates the flat array header, dimensions, null bitmap, and payload bounds in `O(1)`.
  pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
    if raw.len() < HEADER_LEN {
      return None;
    }
    let flags = raw[0];
    let ndim = raw[1] as usize;
    if ndim > MAX_ARRAY_DIM {
      return None;
    }
    let elem_width = u16::from_le_bytes([raw[2], raw[3]]) as usize;
    let elem_oid = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let len = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]) as usize;
    let mut cursor = HEADER_LEN;

    if (flags & FLAG_HAS_DIM) != 0 {
      let dim_byte_len = ndim.checked_mul(8)?;
      let end = cursor.checked_add(dim_byte_len)?;
      if raw.len() < end {
        return None;
      }
      if ndim > 0 {
        let mut prod: usize = 1;
        for d in 0..ndim {
          let off = cursor + d * 8;
          let dim_len = i32::from_le_bytes([raw[off], raw[off + 1], raw[off + 2], raw[off + 3]]);
          if dim_len < 0 {
            return None;
          }
          prod = prod.checked_mul(dim_len as usize)?;
        }
        if prod != len {
          return None;
        }
      }
      cursor = end;
    } else if !((len == 0 && ndim == 0) || (len > 0 && ndim == 1)) {
      // Without explicit dimensions only an empty zero-dimensional array or a
      // non-empty one-dimensional array is valid.
      return None;
    }

    if (flags & FLAG_HAS_NULL) != 0 {
      let bitmap_byte_len = len.div_ceil(8);
      cursor = cursor.checked_add(bitmap_byte_len)?;
      if raw.len() < cursor {
        return None;
      }
    }

    let is_fixed = (flags & FLAG_FIXED) != 0;
    if is_fixed {
      if let Some(ty) = SqlType::from_oid(Oid(elem_oid))
        && let Some(expected) = fixed_elem_width(ty)
        && elem_width != expected
      {
        return None;
      }
      if elem_width == 0 {
        return None;
      }
      let payload_byte_len = len.checked_mul(elem_width)?;
      if raw.len() < cursor.checked_add(payload_byte_len)? {
        return None;
      }
    } else {
      if elem_width != 0 {
        return None;
      }
      let offset_byte_len = len.checked_add(1)?.checked_mul(4)?;
      let blob_start = cursor.checked_add(offset_byte_len)?;
      if raw.len() < blob_start {
        return None;
      }
      let last_off_pos = cursor + len * 4;
      let total_blob = u32::from_le_bytes([
        raw[last_off_pos],
        raw[last_off_pos + 1],
        raw[last_off_pos + 2],
        raw[last_off_pos + 3],
      ]) as usize;
      if raw.len() < blob_start.checked_add(total_blob)? {
        return None;
      }
    }
    Some(Self(raw))
  }

  /// Underlying flat binary buffer.
  #[inline]
  pub const fn as_bytes(&self) -> &'a [u8] {
    self.0
  }

  /// Element PostgreSQL type OID.
  #[inline]
  pub fn elem_oid(&self) -> u32 {
    u32::from_le_bytes([self.0[4], self.0[5], self.0[6], self.0[7]])
  }

  /// Resolved [`SqlType`] of array elements.
  #[inline]
  pub fn elem_type(&self) -> SqlType {
    SqlType::from_oid(Oid(self.elem_oid())).unwrap_or(SqlType::Unknown)
  }

  /// Number of dimensions (`0` for empty array).
  #[inline]
  pub const fn ndim(&self) -> usize {
    self.0[1] as usize
  }

  /// Total element count across all dimensions.
  #[inline]
  pub fn len(&self) -> usize {
    u32::from_le_bytes([self.0[8], self.0[9], self.0[10], self.0[11]]) as usize
  }

  /// Whether the array contains zero elements.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// Whether the array may contain SQL `NULL` elements.
  #[inline]
  pub const fn has_null(&self) -> bool {
    (self.0[0] & FLAG_HAS_NULL) != 0
  }

  /// Whether elements are stored at fixed byte stride.
  #[inline]
  pub const fn is_fixed(&self) -> bool {
    (self.0[0] & FLAG_FIXED) != 0
  }

  /// Fixed element byte width, or `0` for varlen elements.
  #[inline]
  pub fn elem_width(&self) -> usize {
    u16::from_le_bytes([self.0[2], self.0[3]]) as usize
  }

  /// Length of 0-based dimension `dim_idx`.
  #[inline]
  pub fn dim_len(&self, dim_idx: usize) -> Option<i32> {
    let ndim = self.ndim();
    if dim_idx >= ndim {
      return None;
    }
    if (self.0[0] & FLAG_HAS_DIM) != 0 {
      let off = HEADER_LEN + dim_idx * 8;
      Some(i32::from_le_bytes([
        self.0[off],
        self.0[off + 1],
        self.0[off + 2],
        self.0[off + 3],
      ]))
    } else if dim_idx == 0 {
      i32::try_from(self.len()).ok()
    } else {
      None
    }
  }

  /// Lower bound (1-based default) of 0-based dimension `dim_idx`.
  #[inline]
  pub fn lbound(&self, dim_idx: usize) -> Option<i32> {
    let ndim = self.ndim();
    if dim_idx >= ndim {
      return None;
    }
    if (self.0[0] & FLAG_HAS_DIM) != 0 {
      let off = HEADER_LEN + dim_idx * 8 + 4;
      Some(i32::from_le_bytes([
        self.0[off],
        self.0[off + 1],
        self.0[off + 2],
        self.0[off + 3],
      ]))
    } else if dim_idx == 0 {
      Some(1)
    } else {
      None
    }
  }

  #[inline]
  fn dim_end(&self) -> usize {
    if (self.0[0] & FLAG_HAS_DIM) != 0 {
      HEADER_LEN + self.ndim() * 8
    } else {
      HEADER_LEN
    }
  }

  #[inline]
  fn payload_start(&self) -> usize {
    let bitmap = if self.has_null() {
      self.len().div_ceil(8)
    } else {
      0
    };
    self.dim_end() + bitmap
  }

  /// Whether element at 0-based flat index `idx` is SQL `NULL` (`O(1)`).
  #[inline]
  pub fn is_null(&self, idx: usize) -> bool {
    if idx >= self.len() {
      return true;
    }
    if !self.has_null() {
      return false;
    }
    let byte_pos = self.dim_end() + (idx >> 3);
    let bit = (self.0[byte_pos] >> (idx & 7)) & 1;
    bit == 0
  }

  /// Borrows raw element bytes at 0-based flat index `idx` (`O(1)`), returning `None` for NULL.
  #[inline]
  pub fn raw_elem_slice(&self, idx: usize) -> Option<&'a [u8]> {
    let len = self.len();
    if idx >= len || self.is_null(idx) {
      return None;
    }
    let start_off = self.payload_start();
    if self.is_fixed() {
      let width = self.elem_width();
      let off = start_off + idx * width;
      self.0.get(off..off + width)
    } else {
      let off_pos = start_off + idx * 4;
      let s = u32::from_le_bytes([
        self.0[off_pos],
        self.0[off_pos + 1],
        self.0[off_pos + 2],
        self.0[off_pos + 3],
      ]) as usize;
      let e = u32::from_le_bytes([
        self.0[off_pos + 4],
        self.0[off_pos + 5],
        self.0[off_pos + 6],
        self.0[off_pos + 7],
      ]) as usize;
      let blob_start = start_off + (len + 1) * 4;
      let blob = self.0.get(blob_start..)?;
      blob.get(s..e)
    }
  }

  /// Borrows the whole fixed-width payload slice (only valid when `!has_null() && is_fixed()`).
  #[inline]
  pub fn fixed_payload_slice(&self) -> Option<&'a [u8]> {
    if !self.is_fixed() {
      return None;
    }
    let start = self.payload_start();
    let end = start + self.len() * self.elem_width();
    self.0.get(start..end)
  }

  /// `O(1)` typed getter for `int4[]` elements.
  #[inline]
  pub fn get_i32(&self, idx: usize) -> Option<i32> {
    if self.elem_oid() != SqlType::Int4.oid().0 {
      return None;
    }
    let raw: [u8; 4] = self.raw_elem_slice(idx)?.try_into().ok()?;
    Some(i32::from_le_bytes(raw))
  }

  /// `O(1)` typed getter for `int8[]` elements.
  #[inline]
  pub fn get_i64(&self, idx: usize) -> Option<i64> {
    if self.elem_oid() != SqlType::Int8.oid().0 {
      return None;
    }
    let raw: [u8; 8] = self.raw_elem_slice(idx)?.try_into().ok()?;
    Some(i64::from_le_bytes(raw))
  }

  /// `O(1)` typed getter for `float8[]` elements.
  #[inline]
  pub fn get_f64(&self, idx: usize) -> Option<f64> {
    if self.elem_oid() != SqlType::Float8.oid().0 {
      return None;
    }
    let raw: [u8; 8] = self.raw_elem_slice(idx)?.try_into().ok()?;
    Some(f64::from_le_bytes(raw))
  }

  /// `O(1)` zero-copy getter for text-like array elements (`text[]`, `varchar[]`, etc.).
  #[inline]
  pub fn get_str(&self, idx: usize) -> Option<&'a str> {
    if !is_text_like_elem(self.elem_type()) {
      return None;
    }
    let slice = self.raw_elem_slice(idx)?;
    from_utf8(slice).ok()
  }

  /// `O(1)` zero-copy getter returning `Datum<'a>` for non-owned scalar types.
  ///
  /// Returns `Datum::Null` if element is `NULL` or `idx` is out of bounds.
  /// Types requiring owned parsing (e.g. `numeric`, `inet`, `vector` copy) fall back
  /// via `get_owned`.
  pub fn get_datum(&self, idx: usize) -> Option<Datum<'a>> {
    if idx >= self.len() {
      return None;
    }
    if self.is_null(idx) {
      return Some(Datum::Null);
    }
    let slice = self.raw_elem_slice(idx)?;
    let ty = self.elem_type();
    decode_zero_copy_elem(ty, slice)
  }

  /// `O(1)` getter returning [`OwnedDatum`] for any element type.
  pub fn get_owned(&self, idx: usize) -> Option<OwnedDatum> {
    if idx >= self.len() {
      return None;
    }
    if self.is_null(idx) {
      return Some(OwnedDatum::Null);
    }
    let slice = self.raw_elem_slice(idx)?;
    let ty = self.elem_type();
    if let Some(borrowed) = decode_zero_copy_elem(ty, slice) {
      return Some(borrowed.into_owned());
    }
    decode_owned_varlen_elem(ty, slice)
  }

  /// Random subscript using PostgreSQL's lower bound (`1` by default) for 1D arrays.
  ///
  /// Returns `OwnedDatum::Null` when out of bounds or element is `NULL`, matching PostgreSQL.
  #[inline]
  pub fn get_1based_owned(&self, pg_idx: i64) -> OwnedDatum {
    if self.ndim() != 1 {
      return OwnedDatum::Null;
    }
    let lbound = self.lbound(0).unwrap_or(1) as i64;
    let Some(rel) = pg_idx.checked_sub(lbound) else {
      return OwnedDatum::Null;
    };
    if rel < 0 || rel as usize >= self.len() {
      return OwnedDatum::Null;
    }
    self.get_owned(rel as usize).unwrap_or(OwnedDatum::Null)
  }

  /// PostgreSQL `@>` containment: every element in `other` matches a non-null element in `self`.
  ///
  /// Per PostgreSQL `array_contain_compare`, a SQL `NULL` in `other` never matches anything.
  pub fn contains(&self, other: Self) -> bool {
    if other.elem_oid() != self.elem_oid() && !self.is_empty() && !other.is_empty() {
      return false;
    }
    if other.is_empty() {
      return true;
    }
    if other.has_null() {
      for idx in 0..other.len() {
        if other.is_null(idx) {
          return false;
        }
      }
    }
    let left_len = self.len();
    let right_len = other.len();
    if left_len == 0 {
      return false;
    }
    if left_len.saturating_mul(right_len) <= 256 && is_byte_comparable(self.elem_type()) {
      for r_idx in 0..right_len {
        let Some(r_raw) = other.raw_elem_slice(r_idx) else {
          return false;
        };
        let mut found = false;
        for l_idx in 0..left_len {
          if let Some(l_raw) = self.raw_elem_slice(l_idx)
            && l_raw == r_raw
          {
            found = true;
            break;
          }
        }
        if !found {
          return false;
        }
      }
      return true;
    }
    if is_byte_comparable(self.elem_type()) {
      let mut set: HashSet<&'a [u8]> = HashSet::with_capacity(left_len);
      for l_idx in 0..left_len {
        if let Some(l_raw) = self.raw_elem_slice(l_idx) {
          set.insert(l_raw);
        }
      }
      for r_idx in 0..right_len {
        let Some(r_raw) = other.raw_elem_slice(r_idx) else {
          return false;
        };
        if !set.contains(r_raw) {
          return false;
        }
      }
      return true;
    }
    let left_li: Vec<OwnedDatum> = (0..left_len)
      .map(|idx| self.get_owned(idx).unwrap_or(OwnedDatum::Null))
      .collect();
    for r_idx in 0..right_len {
      let Some(r_val) = other.get_owned(r_idx) else {
        return false;
      };
      if r_val.is_null() {
        return false;
      }
      let found = left_li
        .iter()
        .any(|l_val| !l_val.is_null() && owned_array_elem_eq(l_val, &r_val));
      if !found {
        return false;
      }
    }
    true
  }

  /// PostgreSQL `<@` contained-by test.
  #[inline]
  pub fn contained_by(&self, other: Self) -> bool {
    other.contains(*self)
  }

  /// PostgreSQL `&&` overlap test: at least one non-null element is shared.
  pub fn overlaps(&self, other: Self) -> bool {
    if self.is_empty() || other.is_empty() {
      return false;
    }
    if other.elem_oid() != self.elem_oid() {
      return false;
    }
    let left_len = self.len();
    let right_len = other.len();
    if is_byte_comparable(self.elem_type()) && left_len.saturating_mul(right_len) > 256 {
      let mut set: HashSet<&'a [u8]> = HashSet::with_capacity(left_len);
      for l_idx in 0..left_len {
        if let Some(l_raw) = self.raw_elem_slice(l_idx) {
          set.insert(l_raw);
        }
      }
      for r_idx in 0..right_len {
        if let Some(r_raw) = other.raw_elem_slice(r_idx)
          && set.contains(r_raw)
        {
          return true;
        }
      }
      return false;
    }
    if is_byte_comparable(self.elem_type()) {
      for l_idx in 0..left_len {
        let Some(l_raw) = self.raw_elem_slice(l_idx) else {
          continue;
        };
        for r_idx in 0..right_len {
          if let Some(r_raw) = other.raw_elem_slice(r_idx)
            && l_raw == r_raw
          {
            return true;
          }
        }
      }
      return false;
    }
    let left_li: Vec<OwnedDatum> = (0..left_len)
      .map(|idx| self.get_owned(idx).unwrap_or(OwnedDatum::Null))
      .collect();
    for r_idx in 0..right_len {
      let Some(r_val) = other.get_owned(r_idx) else {
        continue;
      };
      if r_val.is_null() {
        continue;
      }
      if left_li
        .iter()
        .any(|l_val| !l_val.is_null() && owned_array_elem_eq(l_val, &r_val))
      {
        return true;
      }
    }
    false
  }

  /// PostgreSQL `needle = ANY(self)` with exact SQL three-valued NULL logic.
  pub fn any_eq(&self, needle: Datum<'_>) -> Option<bool> {
    if self.is_empty() {
      return Some(false);
    }
    if needle.is_null() {
      return None;
    }
    let ty = self.elem_type();
    let mut saw_null = false;
    let mut needle_owned = None;
    for idx in 0..self.len() {
      if self.is_null(idx) {
        saw_null = true;
        continue;
      }
      let Some(raw) = self.raw_elem_slice(idx) else {
        continue;
      };
      match raw_matches_datum(ty, raw, needle) {
        Some(true) => return Some(true),
        Some(false) => {}
        None => {
          let needle_owned = needle_owned.get_or_insert_with(|| needle.into_owned());
          if let Some(item) = self.get_owned(idx)
            && owned_array_elem_eq(&item, needle_owned)
          {
            return Some(true);
          }
        }
      }
    }
    if saw_null { None } else { Some(false) }
  }

  /// PostgreSQL `array_position(self, needle [, start_1based])` (1-based index of first match).
  ///
  /// Matches `NULL` elements via `IS NOT DISTINCT FROM`, matching PostgreSQL semantics.
  pub fn position(&self, needle: Datum<'_>, start_1based: i32) -> Option<i32> {
    if self.ndim() != 1 || self.is_empty() {
      return None;
    }
    let lbound = self.lbound(0).unwrap_or(1);
    // PostgreSQL clamps a start below the lower bound to the first element.
    let start_idx = start_1based.saturating_sub(lbound).max(0) as usize;
    if start_idx >= self.len() {
      return None;
    }
    if needle.is_null() {
      if !self.has_null() {
        return None;
      }
      for idx in start_idx..self.len() {
        if self.is_null(idx) {
          return lbound.checked_add(i32::try_from(idx).ok()?);
        }
      }
      return None;
    }
    let ty = self.elem_type();
    let mut needle_owned = None;
    for idx in start_idx..self.len() {
      if self.is_null(idx) {
        continue;
      }
      let Some(raw) = self.raw_elem_slice(idx) else {
        continue;
      };
      let matched = match raw_matches_datum(ty, raw, needle) {
        Some(value) => value,
        None => {
          let needle_owned = needle_owned.get_or_insert_with(|| needle.into_owned());
          self
            .get_owned(idx)
            .is_some_and(|item| owned_array_elem_eq(&item, needle_owned))
        }
      };
      if matched {
        return lbound.checked_add(i32::try_from(idx).ok()?);
      }
    }
    None
  }

  /// PostgreSQL `||` concatenation for 1D arrays.
  pub fn concat(&self, other: Self) -> Result<PgArray, Error> {
    // The element type must agree even when one side is empty.
    if other.elem_oid() != self.elem_oid() {
      return Err(Error::DatumType);
    }
    if self.is_empty() {
      return Ok(PgArray(LocalHipByt::from(other.0)));
    }
    if other.is_empty() {
      return Ok(PgArray(LocalHipByt::from(self.0)));
    }
    if self.ndim() > 1 || other.ndim() > 1 {
      // Flattening a multidimensional array would silently drop its shape.
      return Err(Error::InvalidParameter(
        "cannot concatenate multidimensional arrays",
      ));
    }
    let ty = self.elem_type();
    let has_null = self.has_null() || other.has_null();
    let total_len = self.len() + other.len();
    let lbound = self.lbound(0).unwrap_or(1);
    let mut builder = if lbound == 1 {
      PgArrayBuilder::with_capacity(ty, total_len, has_null, 0)
    } else {
      let total_i32 = i32::try_from(total_len)
        .map_err(|_| Error::LimitExceeded("array element count overflow"))?;
      PgArrayBuilder::with_dim_li(ty, &[total_i32], &[lbound], has_null, 0)?
    };
    for idx in 0..self.len() {
      if self.is_null(idx) {
        builder.push_null();
      } else if self.is_fixed() {
        builder.push_fixed_bytes(self.raw_elem_slice(idx).unwrap_or(&[]));
      } else {
        builder.push_varlen_bytes(self.raw_elem_slice(idx).unwrap_or(&[]));
      }
    }
    for idx in 0..other.len() {
      if other.is_null(idx) {
        builder.push_null();
      } else if other.is_fixed() {
        builder.push_fixed_bytes(other.raw_elem_slice(idx).unwrap_or(&[]));
      } else {
        builder.push_varlen_bytes(other.raw_elem_slice(idx).unwrap_or(&[]));
      }
    }
    Ok(builder.finish())
  }

  /// Renders the array as PostgreSQL array literal text into `out`.
  pub fn write_pg_text(&self, out: &mut Vec<u8>) {
    let ndim = self.ndim();
    let total = self.len();
    if ndim == 0 || total == 0 {
      out.extend_from_slice(b"{}");
      return;
    }
    let mut dim_li = [0_usize; MAX_ARRAY_DIM];
    for (idx, slot) in dim_li[..ndim].iter_mut().enumerate() {
      let dim_val = self.dim_len(idx).unwrap_or(0);
      *slot = usize::try_from(dim_val).unwrap_or(0);
    }
    let mut flat_idx = 0_usize;
    self.write_dim_text(&dim_li[..ndim], &mut flat_idx, out);
  }

  fn write_dim_text(&self, dim_li: &[usize], flat_idx: &mut usize, out: &mut Vec<u8>) {
    out.push(b'{');
    let count = dim_li[0];
    if dim_li.len() == 1 {
      for idx in 0..count {
        if idx != 0 {
          out.push(b',');
        }
        self.write_elem_text(*flat_idx, out);
        *flat_idx += 1;
      }
    } else {
      for idx in 0..count {
        if idx != 0 {
          out.push(b',');
        }
        self.write_dim_text(&dim_li[1..], flat_idx, out);
      }
    }
    out.push(b'}');
  }

  fn write_elem_text(&self, idx: usize, out: &mut Vec<u8>) {
    if self.is_null(idx) {
      out.extend_from_slice(b"NULL");
      return;
    }
    let Some(raw) = self.raw_elem_slice(idx) else {
      out.extend_from_slice(b"NULL");
      return;
    };
    let ty = self.elem_type();
    if is_text_like_elem(ty) {
      write_pg_quoted_raw(raw, out);
      return;
    }
    if write_fixed_elem_text(ty, raw, out) {
      return;
    }
    let Some(owned) = self.get_owned(idx) else {
      out.extend_from_slice(b"NULL");
      return;
    };
    let rendered = format_owned_elem_text(&owned);
    write_pg_quoted_elem(&rendered, out);
  }
}

impl PartialEq for PgArrayRef<'_> {
  fn eq(&self, other: &Self) -> bool {
    self.cmp(other) == Ordering::Equal
  }
}

impl Eq for PgArrayRef<'_> {}

impl PartialOrd for PgArrayRef<'_> {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for PgArrayRef<'_> {
  /// PostgreSQL `array_cmp`: element-wise dictionary order first, then total
  /// length, dimension count, dimension lengths and lower bounds.
  fn cmp(&self, other: &Self) -> Ordering {
    if self.0 == other.0 {
      return Ordering::Equal;
    }
    let l_oid = self.elem_oid();
    let r_oid = other.elem_oid();
    if l_oid != r_oid {
      return l_oid.cmp(&r_oid);
    }
    let elem_ty = self.elem_type();
    let common = self.len().min(other.len());
    for idx in 0..common {
      match (self.is_null(idx), other.is_null(idx)) {
        (true, true) => {}
        (true, false) => return Ordering::Greater,
        (false, true) => return Ordering::Less,
        (false, false) => {
          if let (Some(l_slice), Some(r_slice)) =
            (self.raw_elem_slice(idx), other.raw_elem_slice(idx))
          {
            let ordering = cmp_elem_slice(elem_ty, l_slice, r_slice);
            if ordering != Ordering::Equal {
              return ordering;
            }
          }
        }
      }
    }
    let len_cmp = self.len().cmp(&other.len());
    if len_cmp != Ordering::Equal {
      return len_cmp;
    }
    let ndim_cmp = self.ndim().cmp(&other.ndim());
    if ndim_cmp != Ordering::Equal {
      return ndim_cmp;
    }
    for dim_idx in 0..self.ndim() {
      let dim_cmp = self.dim_len(dim_idx).cmp(&other.dim_len(dim_idx));
      if dim_cmp != Ordering::Equal {
        return dim_cmp;
      }
      let lbound_cmp = self.lbound(dim_idx).cmp(&other.lbound(dim_idx));
      if lbound_cmp != Ordering::Equal {
        return lbound_cmp;
      }
    }
    Ordering::Equal
  }
}

impl fmt::Display for PgArrayRef<'_> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let mut buf = Vec::with_capacity(self.len().saturating_mul(8).saturating_add(4));
    self.write_pg_text(&mut buf);
    let text = from_utf8(&buf).map_err(|_| fmt::Error)?;
    f.write_str(text)
  }
}

/// Builder constructing a single-allocation flat [`PgArray`].
pub struct PgArrayBuilder {
  elem_ty: SqlType,
  elem_width: usize,
  is_fixed: bool,
  has_null: bool,
  ndim: u8,
  dim_end: usize,
  len: usize,
  count: usize,
  buf: Vec<u8>,
  offset_pos: usize,
  blob: Vec<u8>,
}

impl PgArrayBuilder {
  /// Starts a 1D array builder with known element capacity `len`.
  pub fn with_capacity(elem_ty: SqlType, len: usize, has_null: bool, blob_hint: usize) -> Self {
    let elem_width = fixed_elem_width(elem_ty).unwrap_or(0);
    let is_fixed = elem_width > 0;
    let ndim = u8::from(len > 0);
    let bitmap_byte_len = if has_null { len.div_ceil(8) } else { 0 };
    let payload_prefix = if is_fixed {
      len * elem_width
    } else {
      (len + 1) * 4
    };
    let mut buf = Vec::with_capacity(HEADER_LEN + bitmap_byte_len + payload_prefix);
    let flags = (u8::from(has_null) * FLAG_HAS_NULL) | (u8::from(is_fixed) * FLAG_FIXED);
    buf.push(flags);
    buf.push(ndim);
    let width_u16 = u16::try_from(elem_width).unwrap_or(0);
    let len_u32 = u32::try_from(len).unwrap_or(u32::MAX);
    buf.extend_from_slice(&width_u16.to_le_bytes());
    buf.extend_from_slice(&elem_ty.oid().0.to_le_bytes());
    buf.extend_from_slice(&len_u32.to_le_bytes());
    if has_null {
      buf.resize(HEADER_LEN + bitmap_byte_len, 0);
    }
    if is_fixed {
      buf.resize(HEADER_LEN + bitmap_byte_len + len * elem_width, 0);
    } else {
      buf.resize(HEADER_LEN + bitmap_byte_len + (len + 1) * 4, 0);
    }
    Self {
      elem_ty,
      elem_width,
      is_fixed,
      has_null,
      ndim,
      dim_end: HEADER_LEN,
      len,
      count: 0,
      buf,
      offset_pos: 0,
      blob: if is_fixed {
        Vec::new()
      } else {
        Vec::with_capacity(blob_hint)
      },
    }
  }

  /// Starts a multi-dimensional array builder with explicit dimensions and lower bounds.
  pub fn with_dim_li(
    elem_ty: SqlType,
    dim_li: &[i32],
    lbound_li: &[i32],
    has_null: bool,
    blob_hint: usize,
  ) -> Result<Self, Error> {
    if dim_li.len() > MAX_ARRAY_DIM || dim_li.len() != lbound_li.len() {
      return Err(Error::LimitExceeded("array exceeds 6 dimensions"));
    }
    if dim_li.is_empty() {
      return Ok(Self::with_capacity(elem_ty, 0, false, 0));
    }
    let mut total_len: usize = 1;
    for &d in dim_li {
      if d < 0 {
        return Err(Error::InvalidParameter("negative array dimension"));
      }
      total_len = total_len
        .checked_mul(d as usize)
        .ok_or(Error::LimitExceeded("array element count overflow"))?;
    }
    let total_len_u32 =
      u32::try_from(total_len).map_err(|_| Error::LimitExceeded("array element count overflow"))?;
    if dim_li.len() == 1 && lbound_li[0] == 1 {
      return Ok(Self::with_capacity(elem_ty, total_len, has_null, blob_hint));
    }
    let elem_width = fixed_elem_width(elem_ty).unwrap_or(0);
    let is_fixed = elem_width > 0;
    let ndim = dim_li.len() as u8;
    let dim_byte_len = dim_li.len() * 8;
    let dim_end = HEADER_LEN + dim_byte_len;
    let bitmap_byte_len = if has_null { total_len.div_ceil(8) } else { 0 };
    let payload_prefix = if is_fixed {
      total_len * elem_width
    } else {
      (total_len + 1) * 4
    };
    let mut buf = Vec::with_capacity(dim_end + bitmap_byte_len + payload_prefix);
    let flags =
      (u8::from(has_null) * FLAG_HAS_NULL) | (u8::from(is_fixed) * FLAG_FIXED) | FLAG_HAS_DIM;
    buf.push(flags);
    buf.push(ndim);
    let width_u16 = u16::try_from(elem_width).unwrap_or(0);
    buf.extend_from_slice(&width_u16.to_le_bytes());
    buf.extend_from_slice(&elem_ty.oid().0.to_le_bytes());
    buf.extend_from_slice(&total_len_u32.to_le_bytes());
    for (&dim_len, &lbound) in dim_li.iter().zip(lbound_li.iter()) {
      buf.extend_from_slice(&dim_len.to_le_bytes());
      buf.extend_from_slice(&lbound.to_le_bytes());
    }
    buf.resize(dim_end + bitmap_byte_len + payload_prefix, 0);
    Ok(Self {
      elem_ty,
      elem_width,
      is_fixed,
      has_null,
      ndim,
      dim_end,
      len: total_len,
      count: 0,
      buf,
      offset_pos: 0,
      blob: if is_fixed {
        Vec::new()
      } else {
        Vec::with_capacity(blob_hint)
      },
    })
  }

  /// Appends SQL `NULL` for the next element.
  ///
  /// When the builder started without a null bitmap it gains one on demand by
  /// inserting the bitmap region ahead of the payload. That preserves the
  /// existing fixed slots and varlen offset table instead of silently writing a
  /// non-NULL zero value.
  pub fn push_null(&mut self) {
    if self.count >= self.len {
      return;
    }
    self.enable_null_map();
    if !self.is_fixed {
      self.write_next_varlen_offset();
    }
    // Present bits are set only for non-NULL elements, so `NULL` stays zero.
    self.count += 1;
  }

  /// Inserts a zeroed null bitmap when the builder had none.
  fn enable_null_map(&mut self) {
    if self.has_null {
      return;
    }
    let bitmap_byte_len = self.len.div_ceil(8);
    let insert_at = self.dim_end;
    self
      .buf
      .splice(insert_at..insert_at, repeat_n(0_u8, bitmap_byte_len));
    self.has_null = true;
    self.buf[0] |= FLAG_HAS_NULL;
    // Every element already written was non-NULL.
    for idx in 0..self.count {
      let byte_pos = self.dim_end + (idx >> 3);
      self.buf[byte_pos] |= 1_u8 << (idx & 7);
    }
  }

  /// Appends exact pre-encoded fixed-width little-endian element bytes.
  pub fn push_fixed_bytes(&mut self, raw: &[u8]) {
    if self.count >= self.len || !self.is_fixed {
      return;
    }
    self.mark_present(self.count);
    let base = self.payload_start() + self.count * self.elem_width;
    let copy_len = raw.len().min(self.elem_width);
    self.buf[base..base + copy_len].copy_from_slice(&raw[..copy_len]);
    self.count += 1;
  }

  /// Appends raw varlen element bytes.
  pub fn push_varlen_bytes(&mut self, raw: &[u8]) {
    if self.count >= self.len || self.is_fixed {
      return;
    }
    self.mark_present(self.count);
    self.blob.extend_from_slice(raw);
    self.write_next_varlen_offset();
    self.count += 1;
  }

  /// Encodes and appends one [`Datum`].
  pub fn push_datum(&mut self, datum: Datum<'_>) -> Result<(), Error> {
    if datum.is_null() {
      self.push_null();
      return Ok(());
    }
    if self.is_fixed {
      let mut stack = [0_u8; 16];
      encode_fixed_datum(self.elem_ty, datum, &mut stack[..self.elem_width])?;
      self.push_fixed_bytes(&stack[..self.elem_width]);
      return Ok(());
    }
    match datum {
      Datum::Text(text) => self.push_varlen_bytes(text.as_bytes()),
      Datum::Bytea(raw) | Datum::Jsonb(raw) => self.push_varlen_bytes(raw),
      Datum::Numeric(num) => {
        let mut stack = Vec::with_capacity(32);
        num.write_text_bytes(&mut stack);
        self.push_varlen_bytes(&stack);
      }
      Datum::Inet(net) => {
        let mut stack = Vec::with_capacity(18);
        encode_inet_bytes(net, &mut stack);
        self.push_varlen_bytes(&stack);
      }
      Datum::Vector(vec) => {
        let mut raw = Vec::with_capacity(vec.len() * 4);
        for &val in vec {
          raw.extend_from_slice(&val.to_le_bytes());
        }
        self.push_varlen_bytes(&raw);
      }
      _ => return Err(Error::DatumType),
    }
    Ok(())
  }

  /// Parses and appends one element from its text form.
  pub fn push_elem_text(&mut self, raw: &str) -> Result<(), Error> {
    match self.elem_ty {
      SqlType::Bool => {
        let trimmed = raw.trim();
        let truthy = ["t", "true", "1", "y", "yes", "on"]
          .iter()
          .any(|word| trimmed.eq_ignore_ascii_case(word));
        let falsy = ["f", "false", "0", "n", "no", "off"]
          .iter()
          .any(|word| trimmed.eq_ignore_ascii_case(word));
        let val = if truthy {
          true
        } else if falsy {
          false
        } else {
          return Err(Error::InvalidText("invalid bool array element"));
        };
        self.push_fixed_bytes(&[u8::from(val)]);
      }
      SqlType::Int1 => {
        let val: i8 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid int1"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Uint1 => {
        let val: u8 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid uint1"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Int2 => {
        let val: i16 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid int2"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Uint2 => {
        let val: u16 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid uint2"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Int4 => {
        let val: i32 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid int4"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Uint4 | SqlType::Oid => {
        let val: u32 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid uint4"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Int8 => {
        let val: i64 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid int8"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Uint8 | SqlType::PgLsn => {
        let val: u64 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid uint8"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Int128 => {
        let val: i128 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid int128"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Uint128 => {
        let val: u128 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid uint128"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Float4 => {
        let val: f32 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid float4"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Float8 => {
        let val: f64 = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid float8"))?;
        self.push_fixed_bytes(&val.to_le_bytes());
      }
      SqlType::Uuid => {
        let val = Uuid::parse_str(raw.trim()).map_err(|_| Error::InvalidText("invalid uuid"))?;
        self.push_fixed_bytes(val.as_bytes());
      }
      SqlType::Date => {
        let day =
          parse_date_day(raw.trim()).ok_or(Error::InvalidText("invalid date array element"))?;
        self.push_fixed_bytes(&day.to_le_bytes());
      }
      SqlType::Time => {
        let micro =
          parse_time_micro(raw.trim()).ok_or(Error::InvalidText("invalid time array element"))?;
        self.push_fixed_bytes(&micro.to_le_bytes());
      }
      SqlType::TimeTz => {
        let (micro, offset) =
          parse_time_tz(raw.trim()).ok_or(Error::InvalidText("invalid timetz array element"))?;
        let mut tmp = [0_u8; 12];
        tmp[..8].copy_from_slice(&micro.to_le_bytes());
        tmp[8..].copy_from_slice(&offset.to_le_bytes());
        self.push_fixed_bytes(&tmp);
      }
      SqlType::Timestamp | SqlType::TimestampTz => {
        let micro = parse_timestamp_micro(raw.trim())
          .and_then(|value| Timestamp::from_microsecond(value).ok())
          .ok_or(Error::InvalidText("invalid timestamp array element"))?;
        self.push_fixed_bytes(&micro.as_microsecond().to_le_bytes());
      }
      SqlType::Interval => {
        let interval =
          parse_interval(raw.trim()).ok_or(Error::InvalidText("invalid interval array element"))?;
        let mut tmp = [0_u8; 16];
        tmp[..4].copy_from_slice(&interval.month.to_le_bytes());
        tmp[4..8].copy_from_slice(&interval.day.to_le_bytes());
        tmp[8..].copy_from_slice(&interval.micro.to_le_bytes());
        self.push_fixed_bytes(&tmp);
      }
      SqlType::Vector => {
        let val_li =
          parse_vector(raw.trim()).ok_or(Error::InvalidText("invalid vector array element"))?;
        let mut tmp = Vec::with_capacity(val_li.len() * 4);
        for value in val_li {
          tmp.extend_from_slice(&value.to_le_bytes());
        }
        self.push_varlen_bytes(&tmp);
      }
      SqlType::Numeric => {
        let num = raw.trim().parse::<PgNumeric>()?;
        let mut tmp = Vec::with_capacity(32);
        num.write_text_bytes(&mut tmp);
        self.push_varlen_bytes(&tmp);
      }
      SqlType::Inet | SqlType::Cidr => {
        let net: IpNet = raw
          .trim()
          .parse()
          .map_err(|_| Error::InvalidText("invalid inet"))?;
        let mut tmp = Vec::with_capacity(18);
        encode_inet_bytes(net, &mut tmp);
        self.push_varlen_bytes(&tmp);
      }
      SqlType::Jsonb => {
        let doc = JsonbDoc::from_json_str(raw)?;
        self.push_varlen_bytes(doc.as_bytes());
      }
      SqlType::Bytea => {
        let trimmed = raw.trim();
        let raw_byte = parse_hex_bytea(trimmed)?;
        self.push_varlen_bytes(&raw_byte);
      }
      _ if is_text_like_elem(self.elem_ty) => self.push_varlen_bytes(raw.as_bytes()),
      _ => return Err(Error::DatumType),
    }
    Ok(())
  }

  /// Finalizes into an owned [`PgArray`].
  pub fn finish(mut self) -> PgArray {
    if self.len == 0 {
      return self.finish_empty();
    }
    if !self.is_fixed {
      self.buf.extend_from_slice(&self.blob);
    }
    let _ = self.ndim;
    PgArray(LocalHipByt::from(self.buf))
  }

  fn finish_empty(mut self) -> PgArray {
    self.buf.truncate(HEADER_LEN);
    self.buf[0] &= !FLAG_HAS_NULL & !FLAG_HAS_DIM;
    self.buf[1] = 0;
    self.buf[8..12].copy_from_slice(&0_u32.to_le_bytes());
    if !self.is_fixed {
      self.buf.extend_from_slice(&0_u32.to_le_bytes());
    }
    PgArray(LocalHipByt::from(self.buf))
  }

  #[inline]
  fn payload_start(&self) -> usize {
    let bitmap = if self.has_null {
      self.len.div_ceil(8)
    } else {
      0
    };
    self.dim_end + bitmap
  }

  #[inline]
  fn mark_present(&mut self, idx: usize) {
    if self.has_null {
      let byte_pos = self.dim_end + (idx >> 3);
      self.buf[byte_pos] |= 1_u8 << (idx & 7);
    }
  }

  #[inline]
  fn write_next_varlen_offset(&mut self) {
    self.offset_pos += 1;
    let off = u32::try_from(self.blob.len()).unwrap_or(u32::MAX);
    let pos = self.payload_start() + self.offset_pos * 4;
    self.buf[pos..pos + 4].copy_from_slice(&off.to_le_bytes());
  }
}

/// Tokenized PostgreSQL array literal representation `{...}`.
pub struct ParsedArrayText {
  /// Dimension sizes outer-to-inner.
  pub dim_li: Vec<i32>,
  /// Dimension lower bounds (default `1`).
  pub lbound_li: Vec<i32>,
  /// Flattened elements in row-major order (`None` = SQL `NULL`).
  pub item_li: Vec<Option<LocalHipStr<'static>>>,
}

/// Parses a PostgreSQL array literal string `{...}` into tokens and dimensions.
///
/// The scan works directly on `&str` with a byte cursor: ASCII delimiters never
/// occur inside a multi-byte UTF-8 sequence, so no per-element UTF-8
/// revalidation is needed and a literal of length `N` is scanned in `O(N)`.
pub fn parse_array_text(raw: &str) -> Result<ParsedArrayText, Error> {
  let trimmed = raw.trim();
  let mut rest = trimmed;
  let mut bound_li: Vec<(i32, i32)> = Vec::new();
  if rest.starts_with('[') {
    while rest.starts_with('[') {
      let close = rest
        .find(']')
        .ok_or(Error::InvalidText("unterminated array dimension prefix"))?;
      let bound = &rest[1..close];
      let (lo, hi) = bound
        .split_once(':')
        .ok_or(Error::InvalidText("invalid array bound syntax"))?;
      let lo_val: i32 = lo
        .trim()
        .parse()
        .map_err(|_| Error::InvalidText("invalid array lower bound"))?;
      let hi_val: i32 = hi
        .trim()
        .parse()
        .map_err(|_| Error::InvalidText("invalid array upper bound"))?;
      bound_li.push((lo_val, hi_val));
      rest = &rest[close + 1..];
    }
    rest = rest
      .strip_prefix('=')
      .ok_or(Error::InvalidText("missing '=' after array bounds"))?
      .trim_start();
  }
  if rest == "{}" {
    return Ok(ParsedArrayText {
      dim_li: Vec::new(),
      lbound_li: Vec::new(),
      item_li: Vec::new(),
    });
  }
  let raw_buf = rest.as_bytes();
  let mut cursor = 0_usize;
  let mut dim_li: Vec<Option<usize>> = Vec::new();
  let mut item_li = Vec::new();
  parse_group(rest, &mut cursor, 0, &mut dim_li, &mut item_li)?;
  while cursor < raw_buf.len() && raw_buf[cursor].is_ascii_whitespace() {
    cursor += 1;
  }
  if cursor != raw_buf.len() {
    return Err(Error::InvalidText("trailing bytes after array literal"));
  }
  let dim_li: Vec<i32> = dim_li
    .into_iter()
    .map(|opt| opt.and_then(|value| i32::try_from(value).ok()))
    .collect::<Option<Vec<i32>>>()
    .ok_or(Error::LimitExceeded("array dimension size overflow"))?;
  let lbound_li = if bound_li.is_empty() {
    vec![1; dim_li.len()]
  } else {
    if bound_li.len() != dim_li.len() {
      return Err(Error::InvalidText("array dimension prefix mismatch"));
    }
    let mut lbound_li = Vec::with_capacity(dim_li.len());
    for (&(lo, hi), &dim_len) in bound_li.iter().zip(dim_li.iter()) {
      // PostgreSQL requires `hi = lo + dim_len - 1`; using `i64` keeps an
      // extreme bound from overflowing.
      if i64::from(hi) != i64::from(lo) + i64::from(dim_len) - 1 {
        return Err(Error::InvalidText(
          "array dimensions do not match the declared bounds",
        ));
      }
      lbound_li.push(lo);
    }
    lbound_li
  };
  Ok(ParsedArrayText {
    dim_li,
    lbound_li,
    item_li,
  })
}

/// Compatibility alias for [`parse_array_text`].
#[inline]
pub fn parse_array_text_tokens(raw: &str) -> Result<ParsedArrayText, Error> {
  parse_array_text(raw)
}

fn parse_group(
  text: &str,
  cursor: &mut usize,
  depth: usize,
  dim_li: &mut Vec<Option<usize>>,
  out: &mut Vec<Option<LocalHipStr<'static>>>,
) -> Result<(), Error> {
  if depth >= MAX_ARRAY_DIM {
    return Err(Error::LimitExceeded("array exceeds maximum dimensionality"));
  }
  let raw = text.as_bytes();
  if raw.get(*cursor).copied() != Some(b'{') {
    return Err(Error::InvalidText("expected '{' in array literal"));
  }
  *cursor += 1;
  if dim_li.len() == depth {
    dim_li.push(None);
  }
  let mut count = 0_usize;
  let mut expect_subarray: Option<bool> = None;

  loop {
    while *cursor < raw.len() && raw[*cursor].is_ascii_whitespace() {
      *cursor += 1;
    }
    let ch = raw
      .get(*cursor)
      .copied()
      .ok_or(Error::InvalidText("unterminated array literal"))?;
    if ch == b'}' {
      if count == 0 {
        // A top-level `{}` is handled before parsing; an empty nested group
        // such as `{{}}` is not a valid multidimensional array.
        if depth > 0 {
          return Err(Error::InvalidText(
            "empty nested array dimension is not allowed",
          ));
        }
        *cursor += 1;
        break;
      }
      return Err(Error::InvalidText("unexpected '}' in array literal"));
    }
    count += 1;
    if ch == b'{' {
      if expect_subarray == Some(false) {
        return Err(Error::InvalidText(
          "mixed subarray and element in array literal",
        ));
      }
      expect_subarray = Some(true);
      parse_group(text, cursor, depth + 1, dim_li, out)?;
    } else {
      if expect_subarray == Some(true) {
        return Err(Error::InvalidText(
          "mixed subarray and element in array literal",
        ));
      }
      expect_subarray = Some(false);
      out.push(parse_elem_token(text, cursor)?);
    }
    while *cursor < raw.len() && raw[*cursor].is_ascii_whitespace() {
      *cursor += 1;
    }
    match raw.get(*cursor).copied() {
      Some(b',') => *cursor += 1,
      Some(b'}') => {
        *cursor += 1;
        break;
      }
      _ => {
        return Err(Error::InvalidText("expected ',' or '}' in array literal"));
      }
    }
  }

  match dim_li[depth] {
    None => dim_li[depth] = Some(count),
    Some(prev) if prev == count => {}
    Some(_) => return Err(Error::InvalidText("ragged multidimensional array")),
  }
  Ok(())
}

fn parse_elem_token(text: &str, cursor: &mut usize) -> Result<Option<LocalHipStr<'static>>, Error> {
  let raw = text.as_bytes();
  if raw.get(*cursor).copied() == Some(b'"') {
    *cursor += 1;
    let mut out = String::new();
    loop {
      let ch = text[*cursor..]
        .chars()
        .next()
        .ok_or(Error::InvalidText("unterminated quoted array element"))?;
      *cursor += ch.len_utf8();
      match ch {
        '"' => return Ok(Some(LocalHipStr::from(out))),
        '\\' => {
          let escaped = text[*cursor..]
            .chars()
            .next()
            .ok_or(Error::InvalidText("unterminated escape in array literal"))?;
          *cursor += escaped.len_utf8();
          out.push(escaped);
        }
        _ => out.push(ch),
      }
    }
  }
  let start = *cursor;
  let mut had_escape = false;
  let mut out = String::new();
  while *cursor < raw.len() {
    match raw[*cursor] {
      b',' | b'}' => break,
      b'\\' => {
        if !had_escape {
          out.push_str(&text[start..*cursor]);
          had_escape = true;
        }
        *cursor += 1;
        let escaped = text[*cursor..]
          .chars()
          .next()
          .ok_or(Error::InvalidText("unterminated escape in array literal"))?;
        *cursor += escaped.len_utf8();
        out.push(escaped);
      }
      b'{' | b'"' => {
        return Err(Error::InvalidText("malformed unquoted array element"));
      }
      _ => {
        let ch = text[*cursor..]
          .chars()
          .next()
          .ok_or(Error::InvalidText("invalid array element"))?;
        *cursor += ch.len_utf8();
        if had_escape {
          out.push(ch);
        }
      }
    }
  }
  if !had_escape {
    let value = text[start..*cursor].trim_end();
    if value.is_empty() {
      return Err(Error::InvalidText("empty unquoted array element"));
    }
    return Ok(if value.eq_ignore_ascii_case("NULL") {
      None
    } else {
      Some(LocalHipStr::from(value))
    });
  }
  // An escaped token is always a literal, never SQL `NULL`, and its trailing
  // whitespace was escaped so it must not be trimmed.
  if out.is_empty() {
    return Err(Error::InvalidText("empty unquoted array element"));
  }
  Ok(Some(LocalHipStr::from(out)))
}

/// Fixed byte width of `ty` when stored directly in a packed [`PgArray`].
#[inline]
pub const fn fixed_elem_width(ty: SqlType) -> Option<usize> {
  match ty {
    SqlType::Bool | SqlType::Int1 | SqlType::Uint1 => Some(1),
    SqlType::Int2 | SqlType::Uint2 => Some(2),
    SqlType::Int4 | SqlType::Uint4 | SqlType::Float4 | SqlType::Date | SqlType::Oid => Some(4),
    SqlType::Int8
    | SqlType::Uint8
    | SqlType::PgLsn
    | SqlType::Float8
    | SqlType::Timestamp
    | SqlType::TimestampTz
    | SqlType::Time => Some(8),
    SqlType::TimeTz => Some(12),
    SqlType::Int128 | SqlType::Uint128 | SqlType::Uuid | SqlType::Interval => Some(16),
    _ => None,
  }
}

#[inline]
const fn is_text_like_elem(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Name
      | SqlType::Char
      | SqlType::Cstring
      | SqlType::Unknown
      | SqlType::VarBit
      | SqlType::Bit
  )
}

#[inline]
const fn is_byte_comparable(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Oid
      | SqlType::PgLsn
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Uuid
      | SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Bytea
      | SqlType::Name
      | SqlType::Char
  )
}

fn encode_fixed_datum(ty: SqlType, datum: Datum<'_>, dst: &mut [u8]) -> Result<(), Error> {
  match (ty, datum) {
    (SqlType::Bool, Datum::Bool(v)) => dst[0] = u8::from(v),
    (SqlType::Int1, Datum::Int1(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Uint1, Datum::Uint1(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Int2, Datum::Int2(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Uint2, Datum::Uint2(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Int4, Datum::Int4(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Uint4, Datum::Uint4(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Oid, Datum::Oid(v) | Datum::Uint4(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Float4, Datum::Float4(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Date, Datum::Date(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Int8, Datum::Int8(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Uint8 | SqlType::PgLsn, Datum::Uint8(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Float8, Datum::Float8(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Time, Datum::Time(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Timestamp | SqlType::TimestampTz, Datum::Timestamp(v)) => {
      dst.copy_from_slice(&v.as_microsecond().to_le_bytes());
    }
    (SqlType::TimeTz, Datum::TimeTz(micro, offset)) => {
      dst[..8].copy_from_slice(&micro.to_le_bytes());
      dst[8..12].copy_from_slice(&offset.to_le_bytes());
    }
    (SqlType::Int128, Datum::Int128(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Uint128, Datum::Uint128(v)) => dst.copy_from_slice(&v.to_le_bytes()),
    (SqlType::Uuid, Datum::Uuid(v)) => dst.copy_from_slice(v.as_bytes()),
    (SqlType::Interval, Datum::Interval(v)) => {
      dst[..4].copy_from_slice(&v.month.to_le_bytes());
      dst[4..8].copy_from_slice(&v.day.to_le_bytes());
      dst[8..16].copy_from_slice(&v.micro.to_le_bytes());
    }
    _ => return Err(Error::DatumType),
  }
  Ok(())
}

fn decode_zero_copy_elem<'a>(ty: SqlType, slice: &'a [u8]) -> Option<Datum<'a>> {
  match ty {
    SqlType::Bool => slice.first().map(|&b| Datum::Bool(b != 0)),
    SqlType::Int1 => slice.first().map(|&b| Datum::Int1(b as i8)),
    SqlType::Uint1 => slice.first().map(|&b| Datum::Uint1(b)),
    SqlType::Int2 => Some(Datum::Int2(i16::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Uint2 => Some(Datum::Uint2(u16::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Int4 => Some(Datum::Int4(i32::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Uint4 => Some(Datum::Uint4(u32::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Oid => Some(Datum::Oid(u32::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Float4 => Some(Datum::Float4(f32::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Date => Some(Datum::Date(i32::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Int8 => Some(Datum::Int8(i64::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Uint8 | SqlType::PgLsn => {
      Some(Datum::Uint8(u64::from_le_bytes(slice.try_into().ok()?)))
    }
    SqlType::Float8 => Some(Datum::Float8(f64::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Time => Some(Datum::Time(i64::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Timestamp | SqlType::TimestampTz => {
      let micro = i64::from_le_bytes(slice.try_into().ok()?);
      Timestamp::from_microsecond(micro)
        .ok()
        .map(Datum::Timestamp)
    }
    SqlType::TimeTz => {
      let micro = i64::from_le_bytes(slice.get(..8)?.try_into().ok()?);
      let offset = i32::from_le_bytes(slice.get(8..12)?.try_into().ok()?);
      Some(Datum::TimeTz(micro, offset))
    }
    SqlType::Int128 => Some(Datum::Int128(i128::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Uint128 => Some(Datum::Uint128(u128::from_le_bytes(slice.try_into().ok()?))),
    SqlType::Uuid => Some(Datum::Uuid(Uuid::from_slice(slice).ok()?)),
    SqlType::Interval => {
      let month = i32::from_le_bytes(slice.get(..4)?.try_into().ok()?);
      let day = i32::from_le_bytes(slice.get(4..8)?.try_into().ok()?);
      let micro = i64::from_le_bytes(slice.get(8..16)?.try_into().ok()?);
      Some(Datum::Interval(PgInterval { month, day, micro }))
    }
    SqlType::Bytea => Some(Datum::Bytea(slice)),
    SqlType::Jsonb => Some(Datum::Jsonb(slice)),
    _ if is_text_like_elem(ty) => from_utf8(slice).ok().map(Datum::Text),
    _ => None,
  }
}

fn decode_owned_varlen_elem(ty: SqlType, slice: &[u8]) -> Option<OwnedDatum> {
  match ty {
    SqlType::Numeric => {
      let text = from_utf8(slice).ok()?;
      text.parse::<PgNumeric>().ok().map(OwnedDatum::Numeric)
    }
    SqlType::Inet | SqlType::Cidr => decode_inet_bytes(slice).map(OwnedDatum::Inet),
    SqlType::Vector => {
      if !slice.len().is_multiple_of(4) {
        return None;
      }
      let mut out = Vec::with_capacity(slice.len() / 4);
      for chunk in slice.as_chunks::<4>().0 {
        out.push(f32::from_le_bytes(*chunk));
      }
      Some(OwnedDatum::Vector(out))
    }
    _ => Some(OwnedDatum::Bytea(LocalHipByt::from(slice))),
  }
}

fn encode_inet_bytes(net: IpNet, out: &mut Vec<u8>) {
  match net {
    IpNet::V4(v4) => {
      out.push(4);
      out.push(v4.prefix_len());
      out.extend_from_slice(&v4.addr().octets());
    }
    IpNet::V6(v6) => {
      out.push(6);
      out.push(v6.prefix_len());
      out.extend_from_slice(&v6.addr().octets());
    }
  }
}

fn decode_inet_bytes(slice: &[u8]) -> Option<IpNet> {
  match *slice.first()? {
    4 => {
      let prefix = *slice.get(1)?;
      let octet: [u8; 4] = slice.get(2..6)?.try_into().ok()?;
      IpNet::new(Ipv4Addr::from(octet).into(), prefix).ok()
    }
    6 => {
      let prefix = *slice.get(1)?;
      let octet: [u8; 16] = slice.get(2..18)?.try_into().ok()?;
      IpNet::new(Ipv6Addr::from(octet).into(), prefix).ok()
    }
    _ => None,
  }
}

/// Compares a raw element slice against a borrowed datum without decoding.
///
/// Returns `None` for a type whose semantics need the owned comparison path.
fn raw_matches_datum(ty: SqlType, raw: &[u8], needle: Datum<'_>) -> Option<bool> {
  let matched = match (ty, needle) {
    (_, Datum::Null) => return Some(false),
    (SqlType::Bool, Datum::Bool(value)) => raw.first().is_some_and(|byte| (*byte != 0) == value),
    (SqlType::Int1, Datum::Int1(value)) => raw.first().is_some_and(|byte| *byte as i8 == value),
    (SqlType::Uint1, Datum::Uint1(value)) => raw.first().is_some_and(|byte| *byte == value),
    (SqlType::Int2, Datum::Int2(value)) => read_le(raw)
      .map(i16::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Uint2, Datum::Uint2(value)) => read_le(raw)
      .map(u16::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Int4 | SqlType::Date, Datum::Int4(value) | Datum::Date(value)) => read_le(raw)
      .map(i32::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Uint4, Datum::Uint4(value)) => read_le(raw)
      .map(u32::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Oid, Datum::Oid(value) | Datum::Uint4(value)) => read_le(raw)
      .map(u32::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Int8, Datum::Int8(value)) => read_le(raw)
      .map(i64::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Uint8 | SqlType::PgLsn, Datum::Uint8(value)) => read_le(raw)
      .map(u64::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Int128, Datum::Int128(value)) => read_le(raw)
      .map(i128::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Uint128, Datum::Uint128(value)) => read_le(raw)
      .map(u128::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Float4, Datum::Float4(value)) => read_le(raw)
      .map(f32::from_le_bytes)
      .is_some_and(|actual| float_eq_pg(f64::from(actual), f64::from(value))),
    (SqlType::Float8, Datum::Float8(value)) => read_le(raw)
      .map(f64::from_le_bytes)
      .is_some_and(|actual| float_eq_pg(actual, value)),
    (SqlType::Time, Datum::Time(value)) => read_le(raw)
      .map(i64::from_le_bytes)
      .is_some_and(|actual| actual == value),
    (SqlType::Timestamp | SqlType::TimestampTz, Datum::Timestamp(value)) => read_le(raw)
      .map(i64::from_le_bytes)
      .is_some_and(|actual| actual == value.as_microsecond()),
    (SqlType::Uuid, Datum::Uuid(value)) => raw == value.as_bytes(),
    _ if is_text_like_elem(ty) => match needle {
      Datum::Text(text) => raw == text.as_bytes(),
      _ => return None,
    },
    _ => return None,
  };
  Some(matched)
}

/// Reads a little-endian fixed-width element.
#[inline]
fn read_le<const N: usize>(raw: &[u8]) -> Option<[u8; N]> {
  raw.get(..N)?.try_into().ok()
}

/// PostgreSQL float equality: every `NaN` equals every `NaN`, `-0.0 == 0.0`.
#[inline]
fn float_eq_pg(left: f64, right: f64) -> bool {
  (left.is_nan() && right.is_nan()) || left == right
}

fn owned_array_elem_eq(left: &OwnedDatum, right: &OwnedDatum) -> bool {
  match (left, right) {
    (OwnedDatum::Float4(a), OwnedDatum::Float4(b)) => (a.is_nan() && b.is_nan()) || a == b,
    (OwnedDatum::Float8(a), OwnedDatum::Float8(b)) => (a.is_nan() && b.is_nan()) || a == b,
    (OwnedDatum::Float4(a), OwnedDatum::Float8(b)) => {
      (a.is_nan() && b.is_nan()) || f64::from(*a) == *b
    }
    (OwnedDatum::Float8(a), OwnedDatum::Float4(b)) => {
      (a.is_nan() && b.is_nan()) || *a == f64::from(*b)
    }
    _ => match (owned_signed_i128(left), owned_signed_i128(right)) {
      (Some(a), Some(b)) => a == b,
      _ => match (owned_unsigned_u128(left), owned_unsigned_u128(right)) {
        (Some(a), Some(b)) => a == b,
        _ => match (owned_signed_i128(left), owned_unsigned_u128(right)) {
          (Some(a), Some(b)) => u128::try_from(a).ok() == Some(b),
          _ => match (owned_unsigned_u128(left), owned_signed_i128(right)) {
            (Some(a), Some(b)) => u128::try_from(b).ok() == Some(a),
            _ => left == right,
          },
        },
      },
    },
  }
}

const fn owned_signed_i128(val: &OwnedDatum) -> Option<i128> {
  match val {
    OwnedDatum::Int1(v) => Some(*v as i128),
    OwnedDatum::Int2(v) => Some(*v as i128),
    OwnedDatum::Int4(v) => Some(*v as i128),
    OwnedDatum::Int8(v) => Some(*v as i128),
    OwnedDatum::Int128(v) => Some(*v),
    _ => None,
  }
}

const fn owned_unsigned_u128(val: &OwnedDatum) -> Option<u128> {
  match val {
    OwnedDatum::Uint1(v) => Some(*v as u128),
    OwnedDatum::Uint2(v) => Some(*v as u128),
    OwnedDatum::Uint4(v) | OwnedDatum::Oid(v) => Some(*v as u128),
    OwnedDatum::Uint8(v) => Some(*v as u128),
    OwnedDatum::Uint128(v) => Some(*v),
    _ => None,
  }
}

fn cmp_elem_slice(ty: SqlType, l: &[u8], r: &[u8]) -> Ordering {
  match ty {
    SqlType::Bool => l.first().cmp(&r.first()),
    SqlType::Int1 => {
      (l.first().copied().map(|b| b as i8)).cmp(&r.first().copied().map(|b| b as i8))
    }
    SqlType::Uint1 => l.first().cmp(&r.first()),
    SqlType::Int2 => {
      let lv = l.try_into().ok().map(i16::from_le_bytes);
      let rv = r.try_into().ok().map(i16::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Uint2 => {
      let lv = l.try_into().ok().map(u16::from_le_bytes);
      let rv = r.try_into().ok().map(u16::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Int4 | SqlType::Date => {
      let lv = l.try_into().ok().map(i32::from_le_bytes);
      let rv = r.try_into().ok().map(i32::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Uint4 | SqlType::Oid => {
      let lv = l.try_into().ok().map(u32::from_le_bytes);
      let rv = r.try_into().ok().map(u32::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Int8 | SqlType::Timestamp | SqlType::TimestampTz | SqlType::Time => {
      let lv = l.try_into().ok().map(i64::from_le_bytes);
      let rv = r.try_into().ok().map(i64::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Uint8 | SqlType::PgLsn => {
      let lv = l.try_into().ok().map(u64::from_le_bytes);
      let rv = r.try_into().ok().map(u64::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Int128 => {
      let lv = l.try_into().ok().map(i128::from_le_bytes);
      let rv = r.try_into().ok().map(i128::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Uint128 => {
      let lv = l.try_into().ok().map(u128::from_le_bytes);
      let rv = r.try_into().ok().map(u128::from_le_bytes);
      lv.cmp(&rv)
    }
    SqlType::Float4 => {
      let lv = l.try_into().ok().map(f32::from_le_bytes).unwrap_or(0.0);
      let rv = r.try_into().ok().map(f32::from_le_bytes).unwrap_or(0.0);
      cmp_float_pg(lv.into(), rv.into())
    }
    SqlType::Float8 => {
      let lv = l.try_into().ok().map(f64::from_le_bytes).unwrap_or(0.0);
      let rv = r.try_into().ok().map(f64::from_le_bytes).unwrap_or(0.0);
      cmp_float_pg(lv, rv)
    }
    SqlType::Numeric => {
      let lv = from_utf8(l).ok().and_then(|s| s.parse::<PgNumeric>().ok());
      let rv = from_utf8(r).ok().and_then(|s| s.parse::<PgNumeric>().ok());
      lv.cmp(&rv)
    }
    SqlType::TimeTz => {
      let lv = time_tz_utc_micro(l);
      let rv = time_tz_utc_micro(r);
      lv.cmp(&rv)
    }
    SqlType::Interval => interval_cmp_micro(l).cmp(&interval_cmp_micro(r)),
    SqlType::Inet | SqlType::Cidr => match (decode_inet_bytes(l), decode_inet_bytes(r)) {
      (Some(lv), Some(rv)) => lv.cmp(&rv),
      _ => l.cmp(r),
    },
    SqlType::Vector => cmp_vector(l, r),
    SqlType::Jsonb => match (JsonbRef::from_bytes(l), JsonbRef::from_bytes(r)) {
      (Some(lv), Some(rv)) => lv.cmp(&rv),
      _ => l.cmp(r),
    },
    _ => l.cmp(r),
  }
}

/// PostgreSQL float ordering: `-Infinity < finite < +Infinity < NaN`, and
/// `-0.0` compares equal to `0.0`.
#[inline]
fn cmp_float_pg(left: f64, right: f64) -> Ordering {
  if left.is_nan() {
    return if right.is_nan() {
      Ordering::Equal
    } else {
      Ordering::Greater
    };
  }
  if right.is_nan() {
    return Ordering::Less;
  }
  left.partial_cmp(&right).unwrap_or(Ordering::Equal)
}

/// Decodes `timetz` bytes into microseconds after UTC midnight.
#[inline]
fn time_tz_utc_micro(raw: &[u8]) -> Option<i128> {
  let micro = i64::from_le_bytes(raw.get(..8)?.try_into().ok()?);
  let offset = i32::from_le_bytes(raw.get(8..12)?.try_into().ok()?);
  Some(i128::from(micro) - i128::from(offset) * 1_000_000)
}

/// Decodes `interval` bytes into PostgreSQL's comparable microsecond span.
#[inline]
fn interval_cmp_micro(raw: &[u8]) -> Option<i128> {
  let month = i32::from_le_bytes(raw.get(..4)?.try_into().ok()?);
  let day = i32::from_le_bytes(raw.get(4..8)?.try_into().ok()?);
  let micro = i64::from_le_bytes(raw.get(8..16)?.try_into().ok()?);
  let day_micro = 86_400_i128 * 1_000_000;
  Some(i128::from(month) * 30 * day_micro + i128::from(day) * day_micro + i128::from(micro))
}

/// pgvector element-wise ordering followed by the vector length.
fn cmp_vector(left: &[u8], right: &[u8]) -> Ordering {
  let parse = |raw: &[u8]| -> Vec<f32> {
    raw
      .as_chunks::<4>()
      .0
      .iter()
      .map(|chunk| f32::from_le_bytes(*chunk))
      .collect()
  };
  if !left.len().is_multiple_of(4) || !right.len().is_multiple_of(4) {
    return left.cmp(right);
  }
  let l_li = parse(left);
  let r_li = parse(right);
  let common = l_li.len().min(r_li.len());
  for idx in 0..common {
    let ordering = cmp_float_pg(f64::from(l_li[idx]), f64::from(r_li[idx]));
    if ordering != Ordering::Equal {
      return ordering;
    }
  }
  l_li.len().cmp(&r_li.len())
}

/// Formats a floating-point element with PostgreSQL's special-value spelling.
macro_rules! float_elem_text {
  ($value:expr) => {{
    let value = $value;
    if value.is_nan() {
      String::from("NaN")
    } else if value.is_infinite() {
      String::from(if value.is_sign_negative() {
        "-Infinity"
      } else {
        "Infinity"
      })
    } else {
      ZmijBuffer::new().format_finite(value).to_owned()
    }
  }};
}

/// Formats a UTC timestamp as PostgreSQL `timestamp` text.
fn format_timestamp(stamp: Timestamp) -> String {
  let mut out = String::new();
  if BrokenDownTime::from(stamp)
    .format("%Y-%m-%d %H:%M:%S%.6f", &mut out)
    .is_err()
  {
    return out;
  }
  if let Some(dot) = out.find('.') {
    while out.len() > dot + 1 && out.ends_with('0') {
      out.pop();
    }
    if out.len() == dot + 1 {
      out.truncate(dot);
    }
  }
  out
}

fn format_owned_elem_text(datum: &OwnedDatum) -> String {
  match datum {
    OwnedDatum::Null => String::from("NULL"),
    OwnedDatum::Bool(v) => String::from(if *v { "t" } else { "f" }),
    OwnedDatum::Int1(v) => v.to_string(),
    OwnedDatum::Uint1(v) => v.to_string(),
    OwnedDatum::Int2(v) => v.to_string(),
    OwnedDatum::Uint2(v) => v.to_string(),
    OwnedDatum::Int4(v) => v.to_string(),
    OwnedDatum::Uint4(v) => v.to_string(),
    OwnedDatum::Int8(v) => v.to_string(),
    OwnedDatum::Uint8(v) => v.to_string(),
    OwnedDatum::Int128(v) => v.to_string(),
    OwnedDatum::Uint128(v) => v.to_string(),
    OwnedDatum::Float4(v) => float_elem_text!(*v),
    OwnedDatum::Float8(v) => float_elem_text!(*v),
    OwnedDatum::Text(v) => v.to_string(),
    OwnedDatum::Bytea(raw) => {
      const HEX: &[u8; 16] = b"0123456789abcdef";
      let mut out = String::with_capacity(2 + raw.len() * 2);
      out.push_str("\\x");
      for &byte in raw.as_slice() {
        out.push(char::from(HEX[(byte >> 4) as usize]));
        out.push(char::from(HEX[(byte & 0x0f) as usize]));
      }
      out
    }
    OwnedDatum::Uuid(v) => v.to_string(),
    OwnedDatum::Date(day) => {
      let mut out = String::new();
      let _ = write_date(&mut out, *day);
      out
    }
    OwnedDatum::Time(micro) => {
      let mut out = String::new();
      let _ = write_time(&mut out, *micro);
      out
    }
    OwnedDatum::TimeTz(micro, offset) => {
      let mut out = String::new();
      let _ = write_time_tz(&mut out, *micro, *offset);
      out
    }
    OwnedDatum::Timestamp(ts) => format_timestamp(*ts),
    OwnedDatum::Interval(interval) => interval.to_string(),
    OwnedDatum::Oid(v) => v.to_string(),
    OwnedDatum::Jsonb(raw) => {
      if let Some(jb) = JsonbRef::from_bytes(raw.as_slice()) {
        let mut out = Vec::with_capacity(raw.len());
        jb.write_json(&mut out);
        String::from_utf8(out).unwrap_or_default()
      } else {
        from_utf8(raw.as_slice()).unwrap_or_default().to_owned()
      }
    }
    OwnedDatum::Inet(net) => net.to_string(),
    OwnedDatum::Numeric(num) => num.to_string(),
    OwnedDatum::Vector(vec) => {
      let mut out = String::from("[");
      for (idx, val) in vec.iter().enumerate() {
        if idx != 0 {
          out.push(',');
        }
        out.push_str(&val.to_string());
      }
      out.push(']');
      out
    }
    OwnedDatum::Array(arr) => arr.to_string(),
  }
}

/// Days from the Unix epoch for a proleptic Gregorian date.
fn unix_day_from_civil(year: i64, month: u32, day: u32) -> Option<i64> {
  if !(1..=12).contains(&month) || day == 0 || day > month_day_len(year, month) {
    return None;
  }
  let year = if month <= 2 { year - 1 } else { year };
  let era = if year >= 0 { year } else { year - 399 } / 400;
  let year_of_era = year - era * 400;
  let month_prime = if month > 2 {
    i64::from(month - 3)
  } else {
    i64::from(month) + 9
  };
  let day_of_year = (153 * month_prime + 2) / 5 + i64::from(day) - 1;
  let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
  Some(era * 146_097 + day_of_era - 719_468)
}

fn month_day_len(year: i64, month: u32) -> u32 {
  match month {
    1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
    4 | 6 | 9 | 11 => 30,
    2 if (year % 4 == 0 && year % 100 != 0) || year % 400 == 0 => 29,
    2 => 28,
    _ => 0,
  }
}

/// Parses a PostgreSQL `date` literal into days from the Unix epoch.
fn parse_date_day(text: &str) -> Option<i32> {
  if text.eq_ignore_ascii_case("infinity") {
    return Some(i32::MAX);
  }
  if text.eq_ignore_ascii_case("-infinity") {
    return Some(i32::MIN);
  }
  let (body, bc) = match text.rsplit_once(' ') {
    Some((body, suffix)) if suffix.eq_ignore_ascii_case("BC") => (body, true),
    _ => (text, false),
  };
  let mut parts = body.split('-');
  let year: i64 = parts.next()?.parse().ok()?;
  let month: u32 = parts.next()?.parse().ok()?;
  let day: u32 = parts.next()?.parse().ok()?;
  if parts.next().is_some() {
    return None;
  }
  let year = if bc { 1 - year } else { year };
  i32::try_from(unix_day_from_civil(year, month, day)?).ok()
}

/// Parses `HH:MM[:SS[.ffffff]]` into microseconds since midnight.
fn parse_time_micro(text: &str) -> Option<i64> {
  let text = text.trim();
  let (body, negative) = match text.strip_prefix('-') {
    Some(rest) => (rest, true),
    None => (text.strip_prefix('+').unwrap_or(text), false),
  };
  let mut parts = body.split(':');
  let hour: i64 = parts.next()?.parse().ok()?;
  let minute: i64 = parts.next()?.parse().ok()?;
  let second_part = parts.next()?;
  if parts.next().is_some() {
    return None;
  }
  let (second_text, fraction) = second_part
    .split_once('.')
    .map_or((second_part, ""), |(second, fraction)| (second, fraction));
  let second: i64 = second_text.parse().ok()?;
  let mut micro = 0_i64;
  let mut scale = 100_000_i64;
  for byte in fraction.bytes() {
    if !byte.is_ascii_digit() {
      return None;
    }
    if scale > 0 {
      micro += i64::from(byte - b'0') * scale;
      scale /= 10;
    }
  }
  let total = hour
    .checked_mul(3_600_000_000)?
    .checked_add(minute.checked_mul(60_000_000)?)?
    .checked_add(second.checked_mul(1_000_000)?)?
    .checked_add(micro)?;
  Some(if negative { -total } else { total })
}

/// Splits a trailing numeric timezone offset in seconds east of UTC.
fn split_offset(text: &str) -> Option<(&str, i32)> {
  let bytes = text.as_bytes();
  let offset_pos = bytes
    .iter()
    .skip(1)
    .position(|&byte| byte == b'+' || byte == b'-')?
    + 1;
  let (body, offset) = text.split_at(offset_pos);
  let negative = offset.starts_with('-');
  let mut parts = offset[1..].split(':');
  let hour: i32 = parts.next()?.parse().ok()?;
  let minute: i32 = parts.next().unwrap_or("0").parse().ok()?;
  let second: i32 = parts.next().unwrap_or("0").parse().ok()?;
  let magnitude = hour
    .checked_mul(3_600)?
    .checked_add(minute.checked_mul(60)?)?
    .checked_add(second)?;
  Some((body, if negative { -magnitude } else { magnitude }))
}

/// Parses `HH:MM:SS[.ffffff][+HH[:MM[:SS]]]` into time and offset.
fn parse_time_tz(text: &str) -> Option<(i64, i32)> {
  match split_offset(text) {
    Some((body, offset)) => Some((parse_time_micro(body)?, offset)),
    None => Some((parse_time_micro(text)?, 0)),
  }
}

/// Parses a PostgreSQL `timestamp` literal into Unix-epoch microseconds.
fn parse_timestamp_micro(text: &str) -> Option<i64> {
  let split = text.find(['T', ' '])?;
  let day = i64::from(parse_date_day(&text[..split])?);
  if day == i64::from(i32::MAX) || day == i64::from(i32::MIN) {
    return None;
  }
  let rest = text[split + 1..].trim();
  let (body, offset) = split_offset(rest).unwrap_or((rest, 0));
  let time = parse_time_micro(body)?;
  day
    .checked_mul(86_400_000_000)?
    .checked_add(time)?
    .checked_sub(i64::from(offset).checked_mul(1_000_000)?)
}

/// Parses the interval text produced by [`PgInterval`] display.
fn parse_interval(text: &str) -> Option<PgInterval> {
  let mut token_iter = text.split_ascii_whitespace();
  let mut month = 0_i32;
  let mut day = 0_i32;
  let mut micro = 0_i64;
  let mut saw_token = false;
  while let Some(token) = token_iter.next() {
    saw_token = true;
    if token.contains(':') {
      micro = micro.checked_add(parse_time_micro(token)?)?;
      continue;
    }
    let value: i32 = token.parse().ok()?;
    let unit = token_iter.next()?.to_ascii_lowercase();
    if unit.starts_with("year") {
      month = month.checked_add(value.checked_mul(12)?)?;
    } else if unit.starts_with("mon") {
      month = month.checked_add(value)?;
    } else if unit.starts_with("day") {
      day = day.checked_add(value)?;
    } else if unit.starts_with("hour") {
      micro = micro.checked_add(i64::from(value).checked_mul(3_600_000_000)?)?;
    } else if unit.starts_with("min") {
      micro = micro.checked_add(i64::from(value).checked_mul(60_000_000)?)?;
    } else if unit.starts_with("sec") {
      micro = micro.checked_add(i64::from(value).checked_mul(1_000_000)?)?;
    } else {
      return None;
    }
  }
  saw_token.then_some(PgInterval { month, day, micro })
}

/// Parses a `[1.0,2.0]` vector literal.
fn parse_vector(text: &str) -> Option<Vec<f32>> {
  let inner = text.strip_prefix('[')?.strip_suffix(']')?.trim();
  if inner.is_empty() {
    return Some(Vec::new());
  }
  inner
    .split(',')
    .map(|item| item.trim().parse::<f32>().ok())
    .collect()
}

/// Writes a fixed-width element directly from its encoded bytes.
///
/// Returns `false` for a type that needs the generic owned formatter.
fn write_fixed_elem_text(ty: SqlType, raw: &[u8], out: &mut Vec<u8>) -> bool {
  macro_rules! push_int {
    ($value:expr) => {{
      let mut buffer = itoa::Buffer::new();
      out.extend_from_slice(buffer.format($value).as_bytes());
    }};
  }
  macro_rules! read_le {
    ($size:literal, $conv:path) => {
      raw
        .get(..$size)
        .and_then(|slice| slice.try_into().ok())
        .map($conv)
    };
  }
  match ty {
    SqlType::Bool => {
      out.push(if raw.first() == Some(&0) { b'f' } else { b't' });
    }
    SqlType::Int1 => match read_le!(1, i8::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Uint1 => match read_le!(1, u8::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Int2 => match read_le!(2, i16::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Uint2 => match read_le!(2, u16::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Int4 => match read_le!(4, i32::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Uint4 | SqlType::Oid => match read_le!(4, u32::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Int8 => match read_le!(8, i64::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Uint8 | SqlType::PgLsn => match read_le!(8, u64::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Int128 => match read_le!(16, i128::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Uint128 => match read_le!(16, u128::from_le_bytes) {
      Some(value) => push_int!(value),
      None => return false,
    },
    SqlType::Float4 => match read_le!(4, f32::from_le_bytes) {
      Some(value) => write_float_text(f64::from(value), out),
      None => return false,
    },
    SqlType::Float8 => match read_le!(8, f64::from_le_bytes) {
      Some(value) => write_float_text(value, out),
      None => return false,
    },
    _ => return false,
  }
  true
}

/// Writes one float with PostgreSQL's special-value spelling.
fn write_float_text(value: f64, out: &mut Vec<u8>) {
  if value.is_nan() {
    out.extend_from_slice(b"NaN");
  } else if value.is_infinite() {
    out.extend_from_slice(if value.is_sign_negative() {
      b"-Infinity"
    } else {
      b"Infinity"
    });
  } else {
    let mut buffer = ZmijBuffer::new();
    out.extend_from_slice(buffer.format_finite(value).as_bytes());
  }
}

/// Writes a raw text element with PostgreSQL quoting and escaping.
fn write_pg_quoted_raw(elem: &[u8], out: &mut Vec<u8>) {
  let needs_quote = elem.is_empty()
    || elem.eq_ignore_ascii_case(b"NULL")
    || elem.iter().any(|&byte| {
      byte == b'{'
        || byte == b'}'
        || byte == b','
        || byte == b'"'
        || byte == b'\\'
        || byte.is_ascii_whitespace()
    });
  if !needs_quote {
    out.extend_from_slice(elem);
    return;
  }
  out.push(b'"');
  for &byte in elem {
    if byte == b'"' || byte == b'\\' {
      out.push(b'\\');
    }
    out.push(byte);
  }
  out.push(b'"');
}

fn write_pg_quoted_elem(elem: &str, out: &mut Vec<u8>) {
  let needs_quote = elem.is_empty()
    || elem.eq_ignore_ascii_case("NULL")
    || elem.bytes().any(|b| {
      b == b'{' || b == b'}' || b == b',' || b == b'"' || b == b'\\' || b.is_ascii_whitespace()
    });
  if !needs_quote {
    out.extend_from_slice(elem.as_bytes());
    return;
  }
  out.push(b'"');
  for byte in elem.bytes() {
    if byte == b'"' || byte == b'\\' {
      out.push(b'\\');
    }
    out.push(byte);
  }
  out.push(b'"');
}

fn parse_hex_bytea(raw: &str) -> Result<Vec<u8>, Error> {
  let Some(hex) = raw.strip_prefix("\\x").or_else(|| raw.strip_prefix("\\X")) else {
    return Ok(raw.as_bytes().to_vec());
  };
  if !hex.len().is_multiple_of(2) {
    return Err(Error::InvalidText("invalid hex bytea array element"));
  }
  let mut out = Vec::with_capacity(hex.len() / 2);
  let raw_byte = hex.as_bytes();
  for chunk in raw_byte.as_chunks::<2>().0 {
    let hi = hex_nibble(chunk[0]).ok_or(Error::InvalidText("invalid hex byte"))?;
    let lo = hex_nibble(chunk[1]).ok_or(Error::InvalidText("invalid hex byte"))?;
    out.push((hi << 4) | lo);
  }
  Ok(out)
}

#[inline]
const fn hex_nibble(ch: u8) -> Option<u8> {
  match ch {
    b'0'..=b'9' => Some(ch - b'0'),
    b'a'..=b'f' => Some(ch - b'a' + 10),
    b'A'..=b'F' => Some(ch - b'A' + 10),
    _ => None,
  }
}
