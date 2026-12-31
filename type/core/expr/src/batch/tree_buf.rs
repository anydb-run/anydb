//! Columnar expression buffer pool, value variants, and bitmap helpers.

use core::cmp::Ordering;

use anydb_base::{ColumnView, Datum, MAX_SMALL_SCALE, SqlDecimal};

use super::{WORD_BIT, word_len};

pub(super) const POW10: [i128; 39] = build_pow10();

const fn build_pow10() -> [i128; 39] {
  let mut table = [1_i128; 39];
  let mut idx = 1;
  while idx < 39 {
    table[idx] = table[idx - 1] * 10;
    idx += 1;
  }
  table
}

/// Scales `value` by `10^diff`, returning `None` on overflow or out-of-range
/// exponent.
#[inline]
pub(super) fn scale_i128(value: i128, diff: i16) -> Option<i128> {
  if diff == 0 {
    return Some(value);
  }
  let &mult = POW10.get(usize::try_from(diff).ok()?)?;
  value.checked_mul(mult)
}

/// Compares two inline decimals exactly without overflowing `i128`.
#[inline]
pub(super) fn cmp_small_exact(lc: i128, ls: i16, rc: i128, rs: i16) -> Ordering {
  if ls == rs {
    return lc.cmp(&rc);
  }
  if ls > rs {
    let Some(&divisor) = POW10.get((ls - rs) as usize) else {
      return 0_i128.cmp(&rc).then_with(|| lc.cmp(&0));
    };
    match (lc / divisor).cmp(&rc) {
      Ordering::Equal => (lc % divisor).cmp(&0),
      ord => ord,
    }
  } else {
    let Some(&divisor) = POW10.get((rs - ls) as usize) else {
      return lc.cmp(&0).then_with(|| 0_i128.cmp(&rc));
    };
    match lc.cmp(&(rc / divisor)) {
      Ordering::Equal => 0.cmp(&(rc % divisor)),
      ord => ord,
    }
  }
}

/// Materialized columnar result produced by [`crate::eval_batch_tree`].
///
/// `null_li` uses bit `1` = SQL `NULL` and bit `0` = valid; an empty `null_li`
/// means every logical row is valid.
#[derive(Debug, Clone)]
pub enum BatchCol {
  /// Contiguous `int4` column.
  Int4 {
    /// Values indexed by logical row.
    val_li: Vec<i32>,
    /// Null bitmap (`1` = NULL); empty when all valid.
    null_li: Vec<u64>,
  },
  /// Contiguous `int8` column.
  Int8 {
    /// Values indexed by logical row.
    val_li: Vec<i64>,
    /// Null bitmap (`1` = NULL); empty when all valid.
    null_li: Vec<u64>,
  },
  /// Contiguous `float4` column.
  Float4 {
    /// Values indexed by logical row.
    val_li: Vec<f32>,
    /// Null bitmap (`1` = NULL); empty when all valid.
    null_li: Vec<u64>,
  },
  /// Contiguous `float8` column.
  Float8 {
    /// Values indexed by logical row.
    val_li: Vec<f64>,
    /// Null bitmap (`1` = NULL); empty when all valid.
    null_li: Vec<u64>,
  },
  /// Contiguous 64-bit scaled decimal column (`coef * 10^(-scale)`).
  Dec64 {
    /// Signed unscaled coefficients indexed by logical row.
    val_li: Vec<i64>,
    /// Non-negative fractional scale in `0..=38`.
    scale: i16,
    /// Null bitmap (`1` = NULL); empty when all valid.
    null_li: Vec<u64>,
  },
  /// Contiguous 128-bit scaled decimal column (`coef * 10^(-scale)`).
  Dec128 {
    /// Signed unscaled coefficients indexed by logical row.
    val_li: Vec<i128>,
    /// Non-negative fractional scale in `0..=38`.
    scale: i16,
    /// Null bitmap (`1` = NULL); empty when all valid.
    null_li: Vec<u64>,
  },
  /// Contiguous `date` column (days since Unix epoch).
  Date {
    /// Epoch day values indexed by logical row.
    val_li: Vec<i32>,
    /// Null bitmap (`1` = NULL); empty when all valid.
    null_li: Vec<u64>,
  },
  /// Bit-packed three-valued `bool` column.
  Bool {
    /// Packed truth bits (`1` = true).
    bit_li: Vec<u64>,
    /// Null bitmap (`1` = NULL); empty when all valid.
    null_li: Vec<u64>,
    /// Logical row count.
    len: usize,
  },
}

impl BatchCol {
  /// Converts a boolean result column into a filter mask (`true` and not NULL).
  pub(super) fn into_filter_mask(self) -> Option<Vec<u64>> {
    let Self::Bool {
      mut bit_li,
      null_li,
      len,
    } = self
    else {
      return None;
    };
    let words = word_len(len);
    bit_li.truncate(words);
    if !null_li.is_empty() {
      for (w, &null_word) in bit_li.iter_mut().zip(&null_li) {
        *w &= !null_word;
      }
    }
    let tail = len % WORD_BIT;
    if tail != 0
      && let Some(last) = bit_li.last_mut()
    {
      *last &= (1_u64 << tail) - 1;
    }
    Some(bit_li)
  }

  /// Recycles owned backing vectors into `scratch`.
  pub fn recycle(self, scratch: &mut BatchScratch) {
    match self {
      Self::Int4 { val_li, null_li } | Self::Date { val_li, null_li } => {
        scratch.put_i32(val_li);
        scratch.put_u64(null_li);
      }
      Self::Int8 { val_li, null_li }
      | Self::Dec64 {
        val_li, null_li, ..
      } => {
        scratch.put_i64(val_li);
        scratch.put_u64(null_li);
      }
      Self::Float4 { val_li, null_li } => {
        scratch.put_f32(val_li);
        scratch.put_u64(null_li);
      }
      Self::Float8 { val_li, null_li } => {
        scratch.put_f64(val_li);
        scratch.put_u64(null_li);
      }
      Self::Dec128 {
        val_li, null_li, ..
      } => {
        scratch.put_i128(val_li);
        scratch.put_u64(null_li);
      }
      Self::Bool {
        bit_li, null_li, ..
      } => {
        scratch.put_u64(bit_li);
        scratch.put_u64(null_li);
      }
    }
  }
}

/// Reusable buffer pool for intermediate columnar expression vectors.
#[derive(Debug, Default)]
pub struct BatchScratch {
  i32_pool: Vec<Vec<i32>>,
  i64_pool: Vec<Vec<i64>>,
  i128_pool: Vec<Vec<i128>>,
  f32_pool: Vec<Vec<f32>>,
  f64_pool: Vec<Vec<f64>>,
  u64_pool: Vec<Vec<u64>>,
}

impl BatchScratch {
  /// Creates an empty scratch pool.
  pub fn new() -> Self {
    Self::default()
  }

  pub(super) fn take_i32(&mut self, cap: usize) -> Vec<i32> {
    let mut v = self.i32_pool.pop().unwrap_or_default();
    v.clear();
    v.reserve(cap.saturating_sub(v.capacity()));
    v
  }

  pub(super) fn put_i32(&mut self, mut v: Vec<i32>) {
    if v.capacity() > 0 && self.i32_pool.len() < 16 {
      v.clear();
      self.i32_pool.push(v);
    }
  }

  pub(super) fn take_i64(&mut self, cap: usize) -> Vec<i64> {
    let mut v = self.i64_pool.pop().unwrap_or_default();
    v.clear();
    v.reserve(cap.saturating_sub(v.capacity()));
    v
  }

  pub(super) fn put_i64(&mut self, mut v: Vec<i64>) {
    if v.capacity() > 0 && self.i64_pool.len() < 16 {
      v.clear();
      self.i64_pool.push(v);
    }
  }

  pub(super) fn take_i128(&mut self, cap: usize) -> Vec<i128> {
    let mut v = self.i128_pool.pop().unwrap_or_default();
    v.clear();
    v.reserve(cap.saturating_sub(v.capacity()));
    v
  }

  pub(super) fn put_i128(&mut self, mut v: Vec<i128>) {
    if v.capacity() > 0 && self.i128_pool.len() < 16 {
      v.clear();
      self.i128_pool.push(v);
    }
  }

  pub(super) fn take_f32(&mut self, cap: usize) -> Vec<f32> {
    let mut v = self.f32_pool.pop().unwrap_or_default();
    v.clear();
    v.reserve(cap.saturating_sub(v.capacity()));
    v
  }

  pub(super) fn put_f32(&mut self, mut v: Vec<f32>) {
    if v.capacity() > 0 && self.f32_pool.len() < 16 {
      v.clear();
      self.f32_pool.push(v);
    }
  }

  pub(super) fn take_f64(&mut self, cap: usize) -> Vec<f64> {
    let mut v = self.f64_pool.pop().unwrap_or_default();
    v.clear();
    v.reserve(cap.saturating_sub(v.capacity()));
    v
  }

  pub(super) fn put_f64(&mut self, mut v: Vec<f64>) {
    if v.capacity() > 0 && self.f64_pool.len() < 16 {
      v.clear();
      self.f64_pool.push(v);
    }
  }

  pub(super) fn take_u64(&mut self, cap: usize) -> Vec<u64> {
    let mut v = self.u64_pool.pop().unwrap_or_default();
    v.clear();
    v.reserve(cap.saturating_sub(v.capacity()));
    v
  }

  pub(super) fn put_u64(&mut self, mut v: Vec<u64>) {
    if v.capacity() > 0 && self.u64_pool.len() < 16 {
      v.clear();
      self.u64_pool.push(v);
    }
  }
}

/// Scalar constant operand inside the tree evaluator.
#[derive(Debug, Clone, Copy)]
pub(super) enum ScalarVal<'a> {
  Null,
  Bool(bool),
  Int4(i32),
  Int8(i64),
  Float4(f32),
  Float8(f64),
  Dec(i128, i16),
  Date(i32),
  Text(&'a str),
}

impl<'a> ScalarVal<'a> {
  pub(super) fn from_datum(datum: Datum<'a>) -> Option<Self> {
    Some(match datum {
      Datum::Null => Self::Null,
      Datum::Bool(v) => Self::Bool(v),
      Datum::Int1(v) => Self::Int4(i32::from(v)),
      Datum::Int2(v) => Self::Int4(i32::from(v)),
      Datum::Int4(v) => Self::Int4(v),
      Datum::Int8(v) => Self::Int8(v),
      Datum::Float4(v) => Self::Float4(v),
      Datum::Float8(v) => Self::Float8(v),
      Datum::Numeric(SqlDecimal::Small(small)) => Self::Dec(small.coef(), small.scale()),
      Datum::Date(v) => Self::Date(v),
      Datum::Text(v) => Self::Text(v),
      _ => return None,
    })
  }
}

/// Internal evaluation value avoiding copies for dense columns and scalars.
pub(super) enum EvalVal<'a> {
  Owned(BatchCol),
  I32Ref(&'a [i32], Option<&'a [u64]>),
  I64Ref(&'a [i64], Option<&'a [u64]>),
  F32Ref(&'a [f32], Option<&'a [u64]>),
  F64Ref(&'a [f64], Option<&'a [u64]>),
  Dec64Ref(&'a [i64], i16, Option<&'a [u64]>),
  Dec128Ref(&'a [i128], i16, Option<&'a [u64]>),
  DateRef(&'a [i32], Option<&'a [u64]>),
  TextCol(usize),
  Scalar(ScalarVal<'a>),
}

impl EvalVal<'_> {
  pub(super) fn recycle(self, scratch: &mut BatchScratch) {
    if let Self::Owned(col) = self {
      col.recycle(scratch);
    }
  }

  /// Borrowed null bitmap words (`1` = NULL); `None` when all valid or scalar.
  pub(super) fn null_slice(&self) -> Option<&[u64]> {
    let slice = match self {
      Self::Owned(col) => match col {
        BatchCol::Int4 { null_li, .. }
        | BatchCol::Int8 { null_li, .. }
        | BatchCol::Float4 { null_li, .. }
        | BatchCol::Float8 { null_li, .. }
        | BatchCol::Dec64 { null_li, .. }
        | BatchCol::Dec128 { null_li, .. }
        | BatchCol::Date { null_li, .. }
        | BatchCol::Bool { null_li, .. } => null_li.as_slice(),
      },
      Self::I32Ref(_, n)
      | Self::I64Ref(_, n)
      | Self::F32Ref(_, n)
      | Self::F64Ref(_, n)
      | Self::Dec64Ref(_, _, n)
      | Self::Dec128Ref(_, _, n)
      | Self::DateRef(_, n) => (*n)?,
      Self::TextCol(_) | Self::Scalar(_) => return None,
    };
    (!slice.is_empty()).then_some(slice)
  }

  /// Materializes this value into an owned [`BatchCol`] of length `row_len`.
  pub(super) fn into_batch_col<V: ColumnView>(
    self,
    row_len: usize,
    view: &V,
    scratch: &mut BatchScratch,
  ) -> Option<BatchCol> {
    match self {
      Self::Owned(col) => Some(col),
      Self::I32Ref(slice, null) => {
        let mut val_li = scratch.take_i32(row_len);
        val_li.extend_from_slice(&slice[..row_len]);
        let null_li = copy_null_words(null, row_len, scratch);
        Some(BatchCol::Int4 { val_li, null_li })
      }
      Self::I64Ref(slice, null) => {
        let mut val_li = scratch.take_i64(row_len);
        val_li.extend_from_slice(&slice[..row_len]);
        let null_li = copy_null_words(null, row_len, scratch);
        Some(BatchCol::Int8 { val_li, null_li })
      }
      Self::F32Ref(slice, null) => {
        let mut val_li = scratch.take_f32(row_len);
        val_li.extend_from_slice(&slice[..row_len]);
        let null_li = copy_null_words(null, row_len, scratch);
        Some(BatchCol::Float4 { val_li, null_li })
      }
      Self::F64Ref(slice, null) => {
        let mut val_li = scratch.take_f64(row_len);
        val_li.extend_from_slice(&slice[..row_len]);
        let null_li = copy_null_words(null, row_len, scratch);
        Some(BatchCol::Float8 { val_li, null_li })
      }
      Self::Dec64Ref(slice, scale, null) => {
        let mut val_li = scratch.take_i64(row_len);
        val_li.extend_from_slice(&slice[..row_len]);
        let null_li = copy_null_words(null, row_len, scratch);
        Some(BatchCol::Dec64 {
          val_li,
          scale,
          null_li,
        })
      }
      Self::Dec128Ref(slice, scale, null) => {
        let mut val_li = scratch.take_i128(row_len);
        val_li.extend_from_slice(&slice[..row_len]);
        let null_li = copy_null_words(null, row_len, scratch);
        Some(BatchCol::Dec128 {
          val_li,
          scale,
          null_li,
        })
      }
      Self::DateRef(slice, null) => {
        let mut val_li = scratch.take_i32(row_len);
        val_li.extend_from_slice(&slice[..row_len]);
        let null_li = copy_null_words(null, row_len, scratch);
        Some(BatchCol::Date { val_li, null_li })
      }
      Self::TextCol(_) => None,
      Self::Scalar(scalar) => {
        let _ = view;
        scalar_to_batch_col(scalar, row_len, scratch)
      }
    }
  }
}

fn scalar_to_batch_col(
  scalar: ScalarVal<'_>,
  row_len: usize,
  scratch: &mut BatchScratch,
) -> Option<BatchCol> {
  match scalar {
    ScalarVal::Int4(v) => {
      let mut val_li = scratch.take_i32(row_len);
      val_li.resize(row_len, v);
      Some(BatchCol::Int4 {
        val_li,
        null_li: Vec::new(),
      })
    }
    ScalarVal::Int8(v) => {
      let mut val_li = scratch.take_i64(row_len);
      val_li.resize(row_len, v);
      Some(BatchCol::Int8 {
        val_li,
        null_li: Vec::new(),
      })
    }
    ScalarVal::Float4(v) => {
      let mut val_li = scratch.take_f32(row_len);
      val_li.resize(row_len, v);
      Some(BatchCol::Float4 {
        val_li,
        null_li: Vec::new(),
      })
    }
    ScalarVal::Float8(v) => {
      let mut val_li = scratch.take_f64(row_len);
      val_li.resize(row_len, v);
      Some(BatchCol::Float8 {
        val_li,
        null_li: Vec::new(),
      })
    }
    ScalarVal::Dec(coef, scale) if (0..=MAX_SMALL_SCALE).contains(&scale) => {
      if let Ok(c64) = i64::try_from(coef) {
        let mut val_li = scratch.take_i64(row_len);
        val_li.resize(row_len, c64);
        Some(BatchCol::Dec64 {
          val_li,
          scale,
          null_li: Vec::new(),
        })
      } else {
        let mut val_li = scratch.take_i128(row_len);
        val_li.resize(row_len, coef);
        Some(BatchCol::Dec128 {
          val_li,
          scale,
          null_li: Vec::new(),
        })
      }
    }
    ScalarVal::Date(v) => {
      let mut val_li = scratch.take_i32(row_len);
      val_li.resize(row_len, v);
      Some(BatchCol::Date {
        val_li,
        null_li: Vec::new(),
      })
    }
    ScalarVal::Bool(flag) => {
      let words = word_len(row_len);
      let mut bit_li = scratch.take_u64(words);
      bit_li.resize(words, if flag { u64::MAX } else { 0 });
      trim_tail_bits(&mut bit_li, row_len);
      Some(BatchCol::Bool {
        bit_li,
        null_li: Vec::new(),
        len: row_len,
      })
    }
    ScalarVal::Null | ScalarVal::Text(_) | ScalarVal::Dec(..) => None,
  }
}

/// Checks whether bit `row` is set (`1`) in a packed bitmap.
#[inline]
pub(super) fn is_bit_set(words: &[u64], row: usize) -> bool {
  words
    .get(row / WORD_BIT)
    .is_some_and(|w| w & (1_u64 << (row % WORD_BIT)) != 0)
}

/// Sets bit `row` (`1`) in a packed bitmap.
#[inline]
pub(super) fn set_bit_idx(words: &mut [u64], row: usize) {
  if let Some(w) = words.get_mut(row / WORD_BIT) {
    *w |= 1_u64 << (row % WORD_BIT);
  }
}

/// Clears padding bits past `row_len`.
#[inline]
pub(super) fn trim_tail_bits(words: &mut [u64], row_len: usize) {
  let tail = row_len % WORD_BIT;
  if tail != 0
    && let Some(last) = words.last_mut()
  {
    *last &= (1_u64 << tail) - 1;
  }
}

/// Copies null words for `0..row_len`, returning an empty vec when all valid.
pub(super) fn copy_null_words(
  null: Option<&[u64]>,
  row_len: usize,
  scratch: &mut BatchScratch,
) -> Vec<u64> {
  let Some(src) = null else {
    return Vec::new();
  };
  if src.is_empty() || src.iter().all(|&w| w == 0) {
    return Vec::new();
  }
  let words = word_len(row_len);
  let mut out = scratch.take_u64(words);
  let copy_len = words.min(src.len());
  out.extend_from_slice(&src[..copy_len]);
  out.resize(words, 0);
  trim_tail_bits(&mut out, row_len);
  if out.iter().all(|&w| w == 0) {
    scratch.put_u64(out);
    return Vec::new();
  }
  out
}

/// Bitwise-ORs two optional null bitmaps for `0..row_len`.
pub(super) fn combine_null_words(
  left: Option<&[u64]>,
  right: Option<&[u64]>,
  row_len: usize,
  scratch: &mut BatchScratch,
) -> Vec<u64> {
  match (left, right) {
    (None, None) => Vec::new(),
    (Some(l), None) => copy_null_words(Some(l), row_len, scratch),
    (None, Some(r)) => copy_null_words(Some(r), row_len, scratch),
    (Some(l), Some(r)) => {
      let words = word_len(row_len);
      let mut out = scratch.take_u64(words);
      let mut any = false;
      for i in 0..words {
        let w = l.get(i).copied().unwrap_or(0) | r.get(i).copied().unwrap_or(0);
        any |= w != 0;
        out.push(w);
      }
      trim_tail_bits(&mut out, row_len);
      if !any || out.iter().all(|&w| w == 0) {
        scratch.put_u64(out);
        return Vec::new();
      }
      out
    }
  }
}
