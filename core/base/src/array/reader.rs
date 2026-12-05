//! Zero-copy reader over a validated flat packed PostgreSQL array.

use core::{cmp::Ordering, fmt, str::from_utf8};

use hipstr::LocalHipByt;
use ihash::{HashSet, HashSetExt};

use super::{
  FLAG_FIXED, FLAG_HAS_DIM, FLAG_HAS_NULL, FLAG_KNOWN, HEADER_LEN, MAX_ARRAY_DIM, PgArray,
  PgArrayBuilder,
  elem::{
    cmp_elem_slice, decode_owned_varlen_elem, decode_zero_copy_elem, fixed_elem_width,
    is_byte_comparable, is_text_like_elem, owned_array_elem_eq, raw_matches_datum, set_key_of_elem,
  },
  text::write_pg_text,
};
use crate::{
  datum::{Datum, OwnedDatum},
  error::Error,
  id::Oid,
  sql_type::SqlType,
};

/// Zero-copy reader over a flat packed PostgreSQL array buffer.
#[derive(Debug, Clone, Copy)]
pub struct PgArrayRef<'a>(&'a [u8]);

impl<'a> PgArrayRef<'a> {
  /// Validates the flat array header, dimensions, null bitmap, and payload bounds.
  ///
  /// Validation is strict: unknown flag bits, a non-positive declared
  /// dimension, a mismatched fixed width, non-monotonic or non-zero-based
  /// varlen offsets, and trailing payload bytes are all rejected.
  pub fn from_bytes(raw: &'a [u8]) -> Option<Self> {
    if raw.len() < HEADER_LEN {
      return None;
    }
    let flag = raw[0];
    if flag & !FLAG_KNOWN != 0 {
      return None;
    }
    let ndim = raw[1] as usize;
    if ndim > MAX_ARRAY_DIM {
      return None;
    }
    let elem_width = u16::from_le_bytes([raw[2], raw[3]]) as usize;
    let elem_oid = u32::from_le_bytes([raw[4], raw[5], raw[6], raw[7]]);
    let elem_cnt = u32::from_le_bytes([raw[8], raw[9], raw[10], raw[11]]) as usize;
    let mut cursor = HEADER_LEN;

    if (flag & FLAG_HAS_DIM) != 0 {
      if ndim == 0 {
        return None;
      }
      let dim_byte_len = ndim.checked_mul(8)?;
      let end = cursor.checked_add(dim_byte_len)?;
      if raw.len() < end {
        return None;
      }
      let mut prod: usize = 1;
      for d in 0..ndim {
        let off = cursor + d * 8;
        let dim_len = i32::from_le_bytes([raw[off], raw[off + 1], raw[off + 2], raw[off + 3]]);
        let dim_usize = usize::try_from(dim_len).ok()?;
        if dim_usize == 0 {
          return None;
        }
        prod = prod.checked_mul(dim_usize)?;
      }
      if prod != elem_cnt {
        return None;
      }
      cursor = end;
    } else if !((elem_cnt == 0 && ndim == 0) || (elem_cnt > 0 && ndim == 1)) {
      // Without explicit dimensions only an empty zero-dimensional array or a
      // non-empty one-dimensional array is valid.
      return None;
    }

    if (flag & FLAG_HAS_NULL) != 0 {
      let bitmap_byte_len = elem_cnt.div_ceil(8);
      cursor = cursor.checked_add(bitmap_byte_len)?;
      if raw.len() < cursor {
        return None;
      }
    }

    if (flag & FLAG_FIXED) != 0 {
      let ty = SqlType::from_oid(Oid(elem_oid))?;
      let expected = fixed_elem_width(ty)?;
      if elem_width != expected || elem_width == 0 {
        return None;
      }
      let payload_byte_len = elem_cnt.checked_mul(elem_width)?;
      let end = cursor.checked_add(payload_byte_len)?;
      if raw.len() != end {
        return None;
      }
    } else {
      if elem_width != 0 {
        return None;
      }
      let offset_byte_len = elem_cnt.checked_add(1)?.checked_mul(4)?;
      let blob_start = cursor.checked_add(offset_byte_len)?;
      if raw.len() < blob_start {
        return None;
      }
      let mut prev: u32 = 0;
      for idx in 0..=elem_cnt {
        let pos = cursor + idx * 4;
        let off = u32::from_le_bytes([raw[pos], raw[pos + 1], raw[pos + 2], raw[pos + 3]]);
        if idx == 0 && off != 0 {
          return None;
        }
        if off < prev {
          return None;
        }
        prev = off;
      }
      // The final offset must land exactly at the buffer end; trailing garbage
      // can never hide behind the last element.
      let blob_len = raw.len() - blob_start;
      if usize::try_from(prev).ok()? != blob_len {
        return None;
      }
    }
    Some(Self(raw))
  }

  /// Wraps a buffer whose invariants were validated by the owning [`PgArray`].
  #[inline]
  pub(super) fn from_validated(raw: &'a [u8]) -> Self {
    debug_assert!(Self::from_bytes(raw).is_some());
    Self(raw)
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
    if let (Some(left_set), Some(right_set)) = (self.normalized_set(), other.normalized_set()) {
      return right_set.iter().all(|key| left_set.contains(key));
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
    if let (Some(left_set), Some(right_set)) = (self.normalized_set(), other.normalized_set()) {
      let (small, large) = if left_set.len() <= right_set.len() {
        (&left_set, &right_set)
      } else {
        (&right_set, &left_set)
      };
      return small.iter().any(|key| large.contains(key));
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

  /// Normalizes every non-null varlen element to an equality key, or `None`
  /// when the element type has no canonical key.
  fn normalized_set(&self) -> Option<HashSet<Vec<u8>>> {
    let ty = self.elem_type();
    let mut set = HashSet::with_capacity(self.len());
    for idx in 0..self.len() {
      if self.is_null(idx) {
        continue;
      }
      let item = self.get_owned(idx)?;
      set.insert(set_key_of_elem(ty, &item)?);
    }
    Some(set)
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
      return Ok(
        PgArray::from_raw_bytes(LocalHipByt::from(other.0))
          .unwrap_or_else(|| PgArray::empty(other.elem_type())),
      );
    }
    if other.is_empty() {
      return Ok(
        PgArray::from_raw_bytes(LocalHipByt::from(self.0))
          .unwrap_or_else(|| PgArray::empty(self.elem_type())),
      );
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
      PgArrayBuilder::with_capacity(ty, total_len, has_null, 0)?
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
    builder.finish()
  }

  /// Renders the array as PostgreSQL array literal text into `out`.
  pub fn write_pg_text(&self, out: &mut Vec<u8>) {
    write_pg_text(self, out);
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
    write_pg_text(self, &mut buf);
    let text = from_utf8(&buf).map_err(|_| fmt::Error)?;
    f.write_str(text)
  }
}
