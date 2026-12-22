//! Columnar batch hashing fast paths over [`DataChunk`] typed lanes.
//!
//! Computes single-column and multi-column hashes directly from contiguous
//! column slices without per-row `DataChunk::datum` dispatch or `SmallVec`
//! byte encoding, skipping null-bitmap checks on all-valid lanes.

use anydb_base::SqlType;
use smallvec::SmallVec;

use xor_filter::{DEFAULT_BITS_PER_KEY, FastLocalBloom, FastLocalBloomBuilder};

use super::{
  FilterBody, FilterBuildCfg, MAX_BLOOM_KEY_CNT, NumericHash, RuntimeFilter, bf8_from_hash_li,
  build_budget::{filter_build_peak_byte, vec_growth_capacity},
  canonical_hash_datum, canonical_hash_datum_exact,
  direct_hash::{
    active_null_words, append_fixed_lane_non_null, combine_int_hash, direct_date_hash,
    direct_i64_hash, direct_i128_hash, direct_int_hash_datum, direct_time_hash,
    direct_timestamp_hash, direct_u64_hash, direct_u128_hash, direct_unified_f64_hash,
    hash_fixed_lane, is_null_bit,
  },
};
use crate::{
  chunk::{ColumnVec, DataChunk},
  error::{Error, Result},
};

/// Computes single-column exact integer hashes directly from the typed lane.
pub(crate) fn hash_exact_int_col_batch(chunk: &DataChunk, col: usize) -> Result<Vec<Option<u64>>> {
  let row_len = chunk.row_len();
  let sel_li = chunk.sel_row_li();
  let lane = chunk.lane(col).ok_or(Error::RowWidth)?;
  let null_words = active_null_words(lane);
  let mut out = Vec::with_capacity(row_len);
  macro_rules! go {
    ($buf:expr, $f:expr) => {
      hash_fixed_lane(&$buf.value_li, null_words, sel_li, row_len, &mut out, $f)?
    };
  }
  match lane {
    ColumnVec::Bool(buf) => {
      let mut push_bool = |phys: usize| -> Result<()> {
        if null_words.is_some_and(|words| is_null_bit(words, phys)) {
          out.push(None);
        } else {
          let val = buf.bool_at(phys).ok_or(Error::RowWidth)?;
          out.push(Some(direct_u64_hash(u64::from(val))));
        }
        Ok(())
      };
      if let Some(sel) = sel_li {
        for &phys in sel {
          push_bool(phys as usize)?;
        }
      } else {
        for phys in 0..row_len {
          push_bool(phys)?;
        }
      }
    }
    ColumnVec::Int1(buf) => go!(buf, |v| direct_i64_hash(i64::from(v))),
    ColumnVec::Int2(buf) => go!(buf, |v| direct_i64_hash(i64::from(v))),
    ColumnVec::Int4(buf) => go!(buf, |v| direct_i64_hash(i64::from(v))),
    ColumnVec::Int8(buf) => go!(buf, direct_i64_hash),
    ColumnVec::Uint1(buf) => go!(buf, |v| direct_u64_hash(u64::from(v))),
    ColumnVec::Uint2(buf) => go!(buf, |v| direct_u64_hash(u64::from(v))),
    ColumnVec::Uint4(buf) | ColumnVec::Oid(buf) => go!(buf, |v| direct_u64_hash(u64::from(v))),
    ColumnVec::Uint8(buf) => go!(buf, direct_u64_hash),
    ColumnVec::Int128(buf) => go!(buf, direct_i128_hash),
    ColumnVec::Uint128(buf) => go!(buf, direct_u128_hash),
    _ => {
      for row in 0..row_len {
        let value = chunk.datum(row, col).ok_or(Error::RowWidth)?;
        out.push(direct_int_hash_datum(value));
      }
    }
  }
  Ok(out)
}

/// Computes single-column unified-domain hashes directly from typed lanes.
pub(crate) fn hash_unified_col_batch(
  chunk: &DataChunk,
  col: usize,
  key_ty: SqlType,
) -> Result<Vec<Option<u64>>> {
  let row_len = chunk.row_len();
  let sel_li = chunk.sel_row_li();
  let lane = chunk.lane(col).ok_or(Error::RowWidth)?;
  let null_words = active_null_words(lane);
  let mut out = Vec::with_capacity(row_len);
  macro_rules! go {
    ($buf:expr, $f:expr) => {
      hash_fixed_lane(&$buf.value_li, null_words, sel_li, row_len, &mut out, $f)?
    };
  }
  match lane {
    ColumnVec::Int1(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Int2(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Int4(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Int8(buf) => go!(buf, |v| direct_unified_f64_hash(v as f64)),
    ColumnVec::Uint1(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Uint2(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Uint4(buf) | ColumnVec::Oid(buf) => {
      go!(buf, |v| direct_unified_f64_hash(f64::from(v)))
    }
    ColumnVec::Uint8(buf) => go!(buf, |v| direct_unified_f64_hash(v as f64)),
    ColumnVec::Int128(buf) => go!(buf, |v| direct_unified_f64_hash(v as f64)),
    ColumnVec::Uint128(buf) => go!(buf, |v| direct_unified_f64_hash(v as f64)),
    ColumnVec::Float4(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Float8(buf) => go!(buf, direct_unified_f64_hash),
    ColumnVec::Date(buf) => go!(buf, direct_date_hash),
    ColumnVec::Time(buf) => go!(buf, direct_time_hash),
    ColumnVec::Timestamp(buf) => go!(buf, direct_timestamp_hash),
    _ => {
      for row in 0..row_len {
        let value = chunk.datum(row, col).ok_or(Error::RowWidth)?;
        out.push(canonical_hash_datum(value, key_ty));
      }
    }
  }
  Ok(out)
}

/// Borrowed exact integer value for zero-`Datum` equality comparison.
#[derive(Clone, Copy)]
pub(crate) enum IntVal {
  Signed(i64),
  Unsigned(u64),
}

impl IntVal {
  /// Exact numeric equality across signed and unsigned widths.
  #[inline]
  pub(crate) const fn eq_val(self, other: Self) -> bool {
    match (self, other) {
      (Self::Signed(left), Self::Signed(right)) => left == right,
      (Self::Unsigned(left), Self::Unsigned(right)) => left == right,
      (Self::Signed(left), Self::Unsigned(right)) => left >= 0 && (left as u64) == right,
      (Self::Unsigned(left), Self::Signed(right)) => right >= 0 && left == (right as u64),
    }
  }
}

/// Borrowed fixed-width integer lane plus its optional active null bitmap.
#[derive(Clone, Copy)]
pub(crate) enum IntSlice<'a> {
  Int1(&'a [i8], Option<&'a [u64]>),
  Int2(&'a [i16], Option<&'a [u64]>),
  Int4(&'a [i32], Option<&'a [u64]>),
  Int8(&'a [i64], Option<&'a [u64]>),
  Uint1(&'a [u8], Option<&'a [u64]>),
  Uint2(&'a [u16], Option<&'a [u64]>),
  Uint4(&'a [u32], Option<&'a [u64]>),
  Uint8(&'a [u64], Option<&'a [u64]>),
}

impl<'a> IntSlice<'a> {
  pub(crate) fn from_lane(lane: &'a ColumnVec) -> Option<Self> {
    let null_words = active_null_words(lane);
    Some(match lane {
      ColumnVec::Int1(buf) => Self::Int1(&buf.value_li, null_words),
      ColumnVec::Int2(buf) => Self::Int2(&buf.value_li, null_words),
      ColumnVec::Int4(buf) => Self::Int4(&buf.value_li, null_words),
      ColumnVec::Int8(buf) => Self::Int8(&buf.value_li, null_words),
      ColumnVec::Uint1(buf) => Self::Uint1(&buf.value_li, null_words),
      ColumnVec::Uint2(buf) => Self::Uint2(&buf.value_li, null_words),
      ColumnVec::Uint4(buf) | ColumnVec::Oid(buf) => Self::Uint4(&buf.value_li, null_words),
      ColumnVec::Uint8(buf) => Self::Uint8(&buf.value_li, null_words),
      _ => return None,
    })
  }

  #[inline]
  fn read_val(self, phys: usize) -> Result<Option<IntVal>> {
    macro_rules! read_one {
      ($slice:expr, $words:expr, $ctor:expr) => {{
        if $words.is_some_and(|w| is_null_bit(w, phys)) {
          return Ok(None);
        }
        let &val = $slice.get(phys).ok_or(Error::RowWidth)?;
        Ok(Some($ctor(val)))
      }};
    }
    match self {
      Self::Int1(slice, words) => read_one!(slice, words, |v| IntVal::Signed(i64::from(v))),
      Self::Int2(slice, words) => read_one!(slice, words, |v| IntVal::Signed(i64::from(v))),
      Self::Int4(slice, words) => read_one!(slice, words, |v| IntVal::Signed(i64::from(v))),
      Self::Int8(slice, words) => read_one!(slice, words, IntVal::Signed),
      Self::Uint1(slice, words) => read_one!(slice, words, |v| IntVal::Unsigned(u64::from(v))),
      Self::Uint2(slice, words) => read_one!(slice, words, |v| IntVal::Unsigned(u64::from(v))),
      Self::Uint4(slice, words) => read_one!(slice, words, |v| IntVal::Unsigned(u64::from(v))),
      Self::Uint8(slice, words) => read_one!(slice, words, IntVal::Unsigned),
    }
  }

  /// Exact SQL equality between two physical integer cells without boxing `Datum`.
  #[inline]
  pub(crate) fn eq_at(self, left_phys: usize, right: Self, right_phys: usize) -> Result<bool> {
    match (self, right) {
      (Self::Int4(left, None), Self::Int4(right, None)) => Ok(
        *left.get(left_phys).ok_or(Error::RowWidth)?
          == *right.get(right_phys).ok_or(Error::RowWidth)?,
      ),
      (Self::Int8(left, None), Self::Int8(right, None)) => Ok(
        *left.get(left_phys).ok_or(Error::RowWidth)?
          == *right.get(right_phys).ok_or(Error::RowWidth)?,
      ),
      (Self::Uint4(left, None), Self::Uint4(right, None)) => Ok(
        *left.get(left_phys).ok_or(Error::RowWidth)?
          == *right.get(right_phys).ok_or(Error::RowWidth)?,
      ),
      (Self::Uint8(left, None), Self::Uint8(right, None)) => Ok(
        *left.get(left_phys).ok_or(Error::RowWidth)?
          == *right.get(right_phys).ok_or(Error::RowWidth)?,
      ),
      _ => {
        let Some(left) = self.read_val(left_phys)? else {
          return Ok(false);
        };
        let Some(right) = right.read_val(right_phys)? else {
          return Ok(false);
        };
        Ok(left.eq_val(right))
      }
    }
  }

  #[inline]
  fn hash_at(self, phys: usize) -> Result<Option<u64>> {
    macro_rules! read_hash {
      ($slice:expr, $words:expr, $f:expr) => {{
        if $words.is_some_and(|w| is_null_bit(w, phys)) {
          return Ok(None);
        }
        let &val = $slice.get(phys).ok_or(Error::RowWidth)?;
        Ok(Some($f(val)))
      }};
    }
    match self {
      Self::Int1(slice, words) => read_hash!(slice, words, |v| direct_i64_hash(i64::from(v))),
      Self::Int2(slice, words) => read_hash!(slice, words, |v| direct_i64_hash(i64::from(v))),
      Self::Int4(slice, words) => read_hash!(slice, words, |v| direct_i64_hash(i64::from(v))),
      Self::Int8(slice, words) => read_hash!(slice, words, direct_i64_hash),
      Self::Uint1(slice, words) => read_hash!(slice, words, |v| direct_u64_hash(u64::from(v))),
      Self::Uint2(slice, words) => read_hash!(slice, words, |v| direct_u64_hash(u64::from(v))),
      Self::Uint4(slice, words) => read_hash!(slice, words, |v| direct_u64_hash(u64::from(v))),
      Self::Uint8(slice, words) => read_hash!(slice, words, direct_u64_hash),
    }
  }
}

/// Computes multi-column exact integer tuple hashes with zero byte encoding.
pub(crate) fn hash_exact_int_multi_batch(
  chunk: &DataChunk,
  col_li: &[usize],
) -> Result<Vec<Option<u64>>> {
  let row_len = chunk.row_len();
  let sel_li = chunk.sel_row_li();
  let mut out = Vec::with_capacity(row_len);

  if let [c0, c1] = col_li {
    let lane0 = chunk.lane(*c0).ok_or(Error::RowWidth)?;
    let lane1 = chunk.lane(*c1).ok_or(Error::RowWidth)?;
    if let (Some(s0), Some(s1)) = (IntSlice::from_lane(lane0), IntSlice::from_lane(lane1)) {
      if sel_li.is_none() && hash_dense_pair(s0, s1, row_len, &mut out)? {
        return Ok(out);
      }
      if let Some(sel) = sel_li {
        for &phys in sel {
          let phys = phys as usize;
          let (Some(h0), Some(h1)) = (s0.hash_at(phys)?, s1.hash_at(phys)?) else {
            out.push(None);
            continue;
          };
          out.push(Some(combine_int_hash(combine_int_hash(0, h0), h1)));
        }
      } else {
        for phys in 0..row_len {
          let (Some(h0), Some(h1)) = (s0.hash_at(phys)?, s1.hash_at(phys)?) else {
            out.push(None);
            continue;
          };
          out.push(Some(combine_int_hash(combine_int_hash(0, h0), h1)));
        }
      }
      return Ok(out);
    }
  }

  let mut slice_li: SmallVec<[IntSlice<'_>; 8]> = SmallVec::with_capacity(col_li.len());
  let mut all_typed = true;
  for &col in col_li {
    let lane = chunk.lane(col).ok_or(Error::RowWidth)?;
    match IntSlice::from_lane(lane) {
      Some(slice) => slice_li.push(slice),
      None => {
        all_typed = false;
        break;
      }
    }
  }
  if all_typed {
    if let Some(sel) = sel_li {
      for &phys in sel {
        out.push(hash_int_slice_row(&slice_li, phys as usize)?);
      }
    } else {
      for phys in 0..row_len {
        out.push(hash_int_slice_row(&slice_li, phys)?);
      }
    }
    return Ok(out);
  }

  for row in 0..row_len {
    let mut acc = 0_u64;
    let mut is_null = false;
    for &col in col_li {
      let value = chunk.datum(row, col).ok_or(Error::RowWidth)?;
      let Some(elem_hash) = direct_int_hash_datum(value) else {
        is_null = true;
        break;
      };
      acc = combine_int_hash(acc, elem_hash);
    }
    out.push((!is_null).then_some(acc));
  }
  Ok(out)
}

fn hash_dense_pair(
  s0: IntSlice<'_>,
  s1: IntSlice<'_>,
  row_len: usize,
  out: &mut Vec<Option<u64>>,
) -> Result<bool> {
  macro_rules! pair_loop {
    ($a:expr, $b:expr, $fa:expr, $fb:expr) => {{
      let a = $a.get(..row_len).ok_or(Error::RowWidth)?;
      let b = $b.get(..row_len).ok_or(Error::RowWidth)?;
      for (&v0, &v1) in a.iter().zip(b.iter()) {
        out.push(Some(combine_int_hash(
          combine_int_hash(0, $fa(v0)),
          $fb(v1),
        )));
      }
      return Ok(true);
    }};
  }
  match (s0, s1) {
    (IntSlice::Int4(a, None), IntSlice::Int4(b, None)) => {
      pair_loop!(
        a,
        b,
        |v| direct_i64_hash(i64::from(v)),
        |v| direct_i64_hash(i64::from(v))
      );
    }
    (IntSlice::Int8(a, None), IntSlice::Int8(b, None)) => {
      pair_loop!(a, b, direct_i64_hash, direct_i64_hash);
    }
    (IntSlice::Int4(a, None), IntSlice::Int8(b, None)) => {
      pair_loop!(a, b, |v| direct_i64_hash(i64::from(v)), direct_i64_hash);
    }
    (IntSlice::Int8(a, None), IntSlice::Int4(b, None)) => {
      pair_loop!(a, b, direct_i64_hash, |v| direct_i64_hash(i64::from(v)));
    }
    _ => Ok(false),
  }
}

/// Computes multi-column exact integer hashes only for rows passing `rf_pass`.
///
/// Reuses precomputed `key0_hashes` so rejected rows never read or hash `key1..`.
pub(crate) fn hash_exact_int_multi_batch_filtered(
  chunk: &DataChunk,
  col_li: &[usize],
  key0_hashes: &[Option<u64>],
  rf_pass: &[bool],
) -> Result<Vec<Option<u64>>> {
  let row_len = chunk.row_len();
  let sel_li = chunk.sel_row_li();
  let tail_col_li = col_li.get(1..).unwrap_or(&[]);
  let mut out = Vec::with_capacity(row_len);
  let mut tail_slice_li: SmallVec<[IntSlice<'_>; 7]> = SmallVec::with_capacity(tail_col_li.len());
  let mut all_typed = true;
  for &col in tail_col_li {
    let lane = chunk.lane(col).ok_or(Error::RowWidth)?;
    match IntSlice::from_lane(lane) {
      Some(slice) => tail_slice_li.push(slice),
      None => {
        all_typed = false;
        break;
      }
    }
  }
  if all_typed {
    if let Some(sel) = sel_li {
      for (row, &phys) in sel.iter().enumerate() {
        if !rf_pass.get(row).copied().unwrap_or(true) {
          out.push(None);
          continue;
        }
        let Some(h0) = key0_hashes.get(row).copied().flatten() else {
          out.push(None);
          continue;
        };
        let mut acc = combine_int_hash(0, h0);
        let phys = phys as usize;
        let mut is_null = false;
        for &slice in &tail_slice_li {
          let Some(elem_hash) = slice.hash_at(phys)? else {
            is_null = true;
            break;
          };
          acc = combine_int_hash(acc, elem_hash);
        }
        out.push((!is_null).then_some(acc));
      }
    } else {
      for row in 0..row_len {
        if !rf_pass.get(row).copied().unwrap_or(true) {
          out.push(None);
          continue;
        }
        let Some(h0) = key0_hashes.get(row).copied().flatten() else {
          out.push(None);
          continue;
        };
        let mut acc = combine_int_hash(0, h0);
        let mut is_null = false;
        for &slice in &tail_slice_li {
          let Some(elem_hash) = slice.hash_at(row)? else {
            is_null = true;
            break;
          };
          acc = combine_int_hash(acc, elem_hash);
        }
        out.push((!is_null).then_some(acc));
      }
    }
    return Ok(out);
  }
  for row in 0..row_len {
    if !rf_pass.get(row).copied().unwrap_or(true) {
      out.push(None);
      continue;
    }
    let Some(h0) = key0_hashes.get(row).copied().flatten() else {
      out.push(None);
      continue;
    };
    let mut acc = combine_int_hash(0, h0);
    let mut is_null = false;
    for &col in tail_col_li {
      let value = chunk.datum(row, col).ok_or(Error::RowWidth)?;
      let Some(elem_hash) = direct_int_hash_datum(value) else {
        is_null = true;
        break;
      };
      acc = combine_int_hash(acc, elem_hash);
    }
    out.push((!is_null).then_some(acc));
  }
  Ok(out)
}

#[inline]
fn hash_int_slice_row(slice_li: &[IntSlice<'_>], phys: usize) -> Result<Option<u64>> {
  let mut acc = 0_u64;
  for &slice in slice_li {
    let Some(elem_hash) = slice.hash_at(phys)? else {
      return Ok(None);
    };
    acc = combine_int_hash(acc, elem_hash);
  }
  Ok(Some(acc))
}

fn append_col_hashes_exact(
  chunk: &DataChunk,
  col: usize,
  key_ty: SqlType,
  out: &mut impl FnMut(u64),
) {
  let row_len = chunk.row_len();
  let sel_li = chunk.sel_row_li();
  let Some(lane) = chunk.lane(col) else {
    return;
  };
  let null_words = active_null_words(lane);
  macro_rules! go {
    ($buf:expr, $f:expr) => {
      append_fixed_lane_non_null(&$buf.value_li, null_words, sel_li, row_len, out, $f)
    };
  }
  match lane {
    ColumnVec::Int1(buf) => go!(buf, |v| direct_i64_hash(i64::from(v))),
    ColumnVec::Int2(buf) => go!(buf, |v| direct_i64_hash(i64::from(v))),
    ColumnVec::Int4(buf) => go!(buf, |v| direct_i64_hash(i64::from(v))),
    ColumnVec::Int8(buf) => go!(buf, direct_i64_hash),
    ColumnVec::Uint1(buf) => go!(buf, |v| direct_u64_hash(u64::from(v))),
    ColumnVec::Uint2(buf) => go!(buf, |v| direct_u64_hash(u64::from(v))),
    ColumnVec::Uint4(buf) | ColumnVec::Oid(buf) => go!(buf, |v| direct_u64_hash(u64::from(v))),
    ColumnVec::Uint8(buf) => go!(buf, direct_u64_hash),
    ColumnVec::Int128(buf) => go!(buf, direct_i128_hash),
    ColumnVec::Uint128(buf) => go!(buf, direct_u128_hash),
    ColumnVec::Date(buf) => go!(buf, direct_date_hash),
    ColumnVec::Time(buf) => go!(buf, direct_time_hash),
    ColumnVec::Timestamp(buf) => go!(buf, direct_timestamp_hash),
    _ => {
      for row in 0..row_len {
        if let Some(value) = chunk.datum(row, col)
          && let Some(hash) = canonical_hash_datum_exact(value, key_ty)
        {
          out(hash);
        }
      }
    }
  }
}

fn append_col_hashes_unified(
  chunk: &DataChunk,
  col: usize,
  key_ty: SqlType,
  out: &mut impl FnMut(u64),
) {
  let row_len = chunk.row_len();
  let sel_li = chunk.sel_row_li();
  let Some(lane) = chunk.lane(col) else {
    return;
  };
  let null_words = active_null_words(lane);
  macro_rules! go {
    ($buf:expr, $f:expr) => {
      append_fixed_lane_non_null(&$buf.value_li, null_words, sel_li, row_len, out, $f)
    };
  }
  match lane {
    ColumnVec::Int1(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Int2(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Int4(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Int8(buf) => go!(buf, |v| direct_unified_f64_hash(v as f64)),
    ColumnVec::Uint1(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Uint2(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Uint4(buf) | ColumnVec::Oid(buf) => {
      go!(buf, |v| direct_unified_f64_hash(f64::from(v)))
    }
    ColumnVec::Uint8(buf) => go!(buf, |v| direct_unified_f64_hash(v as f64)),
    ColumnVec::Int128(buf) => go!(buf, |v| direct_unified_f64_hash(v as f64)),
    ColumnVec::Uint128(buf) => go!(buf, |v| direct_unified_f64_hash(v as f64)),
    ColumnVec::Float4(buf) => go!(buf, |v| direct_unified_f64_hash(f64::from(v))),
    ColumnVec::Float8(buf) => go!(buf, direct_unified_f64_hash),
    ColumnVec::Date(buf) => go!(buf, direct_date_hash),
    ColumnVec::Time(buf) => go!(buf, direct_time_hash),
    ColumnVec::Timestamp(buf) => go!(buf, direct_timestamp_hash),
    _ => {
      for row in 0..row_len {
        if let Some(value) = chunk.datum(row, col)
          && let Some(hash) = canonical_hash_datum(value, key_ty)
        {
          out(hash);
        }
      }
    }
  }
}

impl RuntimeFilter {
  /// Builds a filter directly from typed column chunks without per-row `Datum` dispatch.
  ///
  /// Bloom construction streams hashes into a raw byte filter; exceeding the
  /// temporary memory budget disables the optimization instead of failing.
  #[doc(hidden)]
  pub fn build_from_col_chunks(
    chunk_li: &[DataChunk],
    col: usize,
    cfg: FilterBuildCfg,
  ) -> Result<Self> {
    let mode = if cfg.exact_int_hash {
      NumericHash::ExactInt
    } else {
      NumericHash::Unified
    };
    let disabled = || Self {
      body: None,
      build_has_null: cfg.build_has_null,
      mode,
    };
    if !cfg.exact_int_hash && !cfg.collation_is_binary {
      return Ok(disabled());
    }
    let total_rows: usize = chunk_li.iter().map(DataChunk::row_len).sum();
    if total_rows == 0 {
      return Ok(disabled());
    }
    if total_rows <= MAX_BLOOM_KEY_CNT {
      let bloom_byte =
        FastLocalBloomBuilder::byte_len_for_keys(total_rows, DEFAULT_BITS_PER_KEY)
          .unwrap_or(usize::MAX);
      if bloom_byte > cfg.budget_byte {
        return Ok(disabled());
      }
      let Ok(mut builder) = FastLocalBloomBuilder::with_key_count(total_rows) else {
        return Ok(disabled());
      };
      let mut push = |hash: u64| builder.push_hash(hash);
      for chunk in chunk_li {
        if cfg.exact_int_hash {
          append_col_hashes_exact(chunk, col, cfg.ty, &mut push);
        } else {
          append_col_hashes_unified(chunk, col, cfg.ty, &mut push);
        }
      }
      drop(push);
      let Some(filter) = builder.finish() else {
        return Ok(disabled());
      };
      return Ok(Self {
        body: Some(FilterBody::Bloom(filter)),
        build_has_null: cfg.build_has_null,
        mode,
      });
    }
    let hash_cap = vec_growth_capacity(total_rows);
    if filter_build_peak_byte(total_rows, hash_cap).is_none_or(|peak| peak > cfg.budget_byte) {
      return Ok(disabled());
    }
    let mut hash_li = Vec::new();
    let mut push = |hash: u64| hash_li.push(hash);
    for chunk in chunk_li {
      if cfg.exact_int_hash {
        append_col_hashes_exact(chunk, col, cfg.ty, &mut push);
      } else {
        append_col_hashes_unified(chunk, col, cfg.ty, &mut push);
      }
    }
    drop(push);
    if hash_li.is_empty() {
      return Ok(disabled());
    }
    Self::from_hash_li(hash_li, cfg.build_has_null, mode)
  }

  /// Batch probes optional canonical hashes into `out`, returning `false`
  /// when the filter is disabled so the caller can skip checking `out`.
  ///
  /// Hoists the `Bloom`/`Bf8` body dispatch outside the loop; `None` entries
  /// are marked `true` so NULL-key handling stays in the caller, and `Bf8`
  /// packs non-null hashes into stack chunks for 4-way interleaved probing.
  pub(crate) fn may_contain_opt_slice(&self, hash_li: &[Option<u64>], out: &mut [bool]) -> bool {
    let Some(body) = &self.body else {
      return false;
    };
    let len = hash_li.len().min(out.len());
    let src = &hash_li[..len];
    let dst = &mut out[..len];
    match body {
      FilterBody::Bloom(filter) => {
        const CHUNK: usize = 64;
        let mut raw_hash_li = [0_u64; CHUNK];
        let mut pos_li = [0_usize; CHUNK];
        let mut res_li = [false; CHUNK];
        let mut packed = 0_usize;
        for (pos, opt) in src.iter().enumerate() {
          match opt {
            Some(hash) => {
              raw_hash_li[packed] = *hash;
              pos_li[packed] = pos;
              packed += 1;
              if packed == CHUNK {
                filter.contains_batch(&raw_hash_li, &mut res_li);
                for i in 0..CHUNK {
                  if let Some(slot) = dst.get_mut(pos_li[i]) {
                    *slot = res_li[i];
                  }
                }
                packed = 0;
              }
            }
            None => {
              if let Some(slot) = dst.get_mut(pos) {
                *slot = true;
              }
            }
          }
        }
        if packed > 0 {
          filter.contains_batch(&raw_hash_li[..packed], &mut res_li[..packed]);
          for i in 0..packed {
            if let Some(slot) = dst.get_mut(pos_li[i]) {
              *slot = res_li[i];
            }
          }
        }
      }
      FilterBody::Bf8(filter) => {
        const CHUNK: usize = 64;
        let mut raw_hash_li = [0_u64; CHUNK];
        let mut pos_li = [0_usize; CHUNK];
        let mut res_li = [false; CHUNK];
        let mut packed = 0_usize;
        for (pos, opt) in src.iter().enumerate() {
          match opt {
            Some(hash) => {
              raw_hash_li[packed] = *hash;
              pos_li[packed] = pos;
              packed += 1;
              if packed == CHUNK {
                filter.contains_batch(&raw_hash_li, &mut res_li);
                for i in 0..CHUNK {
                  if let Some(slot) = dst.get_mut(pos_li[i]) {
                    *slot = res_li[i];
                  }
                }
                packed = 0;
              }
            }
            None => {
              if let Some(slot) = dst.get_mut(pos) {
                *slot = true;
              }
            }
          }
        }
        if packed > 0 {
          filter.contains_batch(&raw_hash_li[..packed], &mut res_li[..packed]);
          for i in 0..packed {
            if let Some(slot) = dst.get_mut(pos_li[i]) {
              *slot = res_li[i];
            }
          }
        }
      }
    }
    true
  }

  /// Constructs a filter body from already hashed non-null keys.
  pub(super) fn from_hash_li(
    hash_li: Vec<u64>,
    build_has_null: bool,
    mode: NumericHash,
  ) -> Result<Self> {
    if hash_li.is_empty() {
      return Ok(Self {
        body: None,
        build_has_null,
        mode,
      });
    }
    let body = if hash_li.len() <= MAX_BLOOM_KEY_CNT {
      FilterBody::Bloom(
        FastLocalBloom::from_hashes(&hash_li)
          .map_err(|_| Error::Invalid("runtime filter construction failed"))?,
      )
    } else {
      FilterBody::Bf8(
        bf8_from_hash_li(hash_li).ok_or(Error::Invalid("runtime filter construction failed"))?,
      )
    };
    Ok(Self {
      body: Some(body),
      build_has_null,
      mode,
    })
  }
}

