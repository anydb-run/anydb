//! Raw column storage buffers shared by the typed lanes.
//!
//! Every buffer keeps one contiguous value array plus a compact null bitmap.

use core::{
  cell::OnceCell,
  mem::{replace, size_of},
};

use anydb_base::{OwnedDatum, SqlDecimal};
use anydb_spi_type::SqlType;

use super::{ColumnVec, WORD_BIT};
use crate::error::{Error, Result};

/// Compact validity bitmap shared by every typed lane.
///
/// A lane only allocates words after its first null, so an all-valid column
/// pays no bitmap branch beyond one predictable `Option` check.
#[derive(Debug, Clone, Default)]
struct ValidityBitmap {
  word_li: Vec<u64>,
}

impl ValidityBitmap {
  /// Whether `row` is null.
  #[inline]
  fn is_null(&self, row: usize) -> bool {
    self
      .word_li
      .get(row / WORD_BIT)
      .is_some_and(|word| word & (1_u64 << (row % WORD_BIT)) != 0)
  }

  /// Marks `row` as null, growing the bitmap if needed.
  fn set(&mut self, row: usize) {
    let word = row / WORD_BIT;
    if self.word_li.len() <= word {
      self.word_li.resize(word + 1, 0);
    }
    if let Some(slot) = self.word_li.get_mut(word) {
      *slot |= 1_u64 << (row % WORD_BIT);
    }
  }

  /// Drops bits at or past `len`.
  fn truncate(&mut self, len: usize) {
    let word = len.div_ceil(WORD_BIT);
    self.word_li.truncate(word);
    let tail = len % WORD_BIT;
    if tail != 0
      && let Some(last) = word
        .checked_sub(1)
        .and_then(|index| self.word_li.get_mut(index))
    {
      *last &= (1_u64 << tail) - 1;
    }
  }

  /// Splits the first `at` bits into a fresh map and shifts the rest down.
  fn take_front(&mut self, at: usize) -> Self {
    let head = Self {
      word_li: self.word_range(at),
    };
    self.shift_right(at);
    head
  }

  /// Copies the first `len` bits into a fresh map.
  fn word_range(&self, len: usize) -> Vec<u64> {
    let word = len.div_ceil(WORD_BIT);
    let mut out = Vec::with_capacity(word);
    for index in 0..word {
      let base = index * WORD_BIT;
      let bit = len.saturating_sub(base).min(WORD_BIT);
      let mask = if bit == WORD_BIT {
        u64::MAX
      } else if bit == 0 {
        0
      } else {
        (1_u64 << bit) - 1
      };
      out.push(self.word_li.get(index).copied().unwrap_or(0) & mask);
    }
    out
  }

  /// Removes the first `at` bits, moving bit `at` to bit zero.
  fn shift_right(&mut self, at: usize) {
    let word_shift = at / WORD_BIT;
    let bit_shift = at % WORD_BIT;
    if word_shift >= self.word_li.len() {
      self.word_li.clear();
      return;
    }
    if bit_shift == 0 {
      self.word_li.drain(..word_shift);
      return;
    }
    let mut out = Vec::with_capacity(self.word_li.len() - word_shift);
    for index in word_shift..self.word_li.len() {
      let low = self.word_li[index] >> bit_shift;
      let high = self
        .word_li
        .get(index + 1)
        .map_or(0, |next| next << (WORD_BIT - bit_shift));
      out.push(low | high);
    }
    self.word_li = out;
  }

  /// Heap bytes held by the bitmap.
  #[inline]
  fn byte_len(&self) -> usize {
    self.word_li.len().saturating_mul(size_of::<u64>())
  }

  /// Borrows the bitmap words.
  #[inline]
  fn word_li(&self) -> &[u64] {
    &self.word_li
  }
}

/// One contiguous fixed-width lane.
#[derive(Debug, Clone)]
pub(crate) struct FixedBuf<T> {
  pub(crate) ty: SqlType,
  pub(crate) value_li: Vec<T>,
  null: Option<ValidityBitmap>,
}

impl<T> FixedBuf<T> {
  pub(crate) fn with_capacity(ty: SqlType, cap: usize) -> Self {
    Self {
      ty,
      value_li: Vec::with_capacity(cap),
      null: None,
    }
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.value_li.len()
  }

  #[inline]
  pub(crate) fn is_null(&self, row: usize) -> bool {
    self.null.as_ref().is_some_and(|null| null.is_null(row))
  }

  pub(crate) fn push(&mut self, value: T) {
    self.value_li.push(value);
  }

  pub(crate) fn truncate(&mut self, len: usize) {
    self.value_li.truncate(len);
    if let Some(null) = self.null.as_mut() {
      null.truncate(len);
    }
  }

  pub(crate) fn take_front(&mut self, at: usize) -> Self {
    let at = at.min(self.value_li.len());
    let tail = self.value_li.split_off(at);
    let head = replace(&mut self.value_li, tail);
    Self {
      ty: self.ty,
      value_li: head,
      null: self.null.as_mut().map(|null| null.take_front(at)),
    }
  }

  #[inline]
  pub(crate) fn byte_len(&self) -> usize {
    self
      .value_li
      .len()
      .saturating_mul(size_of::<T>())
      .saturating_add(self.null.as_ref().map_or(0, ValidityBitmap::byte_len))
  }

  #[inline]
  pub(crate) fn null_word_li(&self) -> Option<&[u64]> {
    self.null.as_ref().map(ValidityBitmap::word_li)
  }

  /// Builds a fixed-width buffer directly from materialized values and optional
  /// null bitmap words (bit `1` = NULL).
  pub(crate) fn from_parts(ty: SqlType, value_li: Vec<T>, null_word_li: Vec<u64>) -> Self {
    let null = (!null_word_li.is_empty() && null_word_li.iter().any(|&w| w != 0)).then_some(
      ValidityBitmap {
        word_li: null_word_li,
      },
    );
    Self { ty, value_li, null }
  }
}

/// One contiguous variable-width lane.
#[derive(Debug, Clone)]
pub(crate) struct ByteBuf {
  pub(crate) ty: SqlType,
  pub(crate) buf_li: Vec<u8>,
  pub(crate) off_li: Vec<u32>,
  null: Option<ValidityBitmap>,
}

impl ByteBuf {
  pub(crate) fn with_capacity(ty: SqlType, cap: usize) -> Self {
    let mut off_li = Vec::with_capacity(cap.saturating_add(1));
    off_li.push(0);
    Self {
      ty,
      buf_li: Vec::new(),
      off_li,
      null: None,
    }
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.off_li.len().saturating_sub(1)
  }

  #[inline]
  pub(crate) fn is_null(&self, row: usize) -> bool {
    self.null.as_ref().is_some_and(|null| null.is_null(row))
  }

  /// Checks that one more payload fits the `u32` offset space.
  pub(crate) fn check_push(&self, extra: usize) -> Result<()> {
    self
      .buf_li
      .len()
      .checked_add(extra)
      .and_then(|end| u32::try_from(end).ok())
      .map(|_| ())
      .ok_or(Error::ChunkOverflow)
  }

  pub(crate) fn push(&mut self, value: &[u8]) -> Result<()> {
    let end = self
      .buf_li
      .len()
      .checked_add(value.len())
      .and_then(|end| u32::try_from(end).ok())
      .ok_or(Error::ChunkOverflow)?;
    self.buf_li.extend_from_slice(value);
    self.off_li.push(end);
    Ok(())
  }

  pub(crate) fn push_null(&mut self) -> Result<()> {
    self.check_push(0)?;
    let row = self.len();
    self
      .null
      .get_or_insert_with(ValidityBitmap::default)
      .set(row);
    self.push(&[])
  }

  pub(crate) fn slice(&self, row: usize) -> &[u8] {
    let start = self.off_li.get(row).copied().unwrap_or(0) as usize;
    let end = self.off_li.get(row + 1).copied().unwrap_or(0) as usize;
    self.buf_li.get(start..end).unwrap_or(&[])
  }

  pub(crate) fn truncate(&mut self, len: usize) {
    let keep = len.saturating_add(1).min(self.off_li.len());
    self.off_li.truncate(keep);
    let byte = self.off_li.last().copied().unwrap_or(0) as usize;
    self.buf_li.truncate(byte);
    if let Some(null) = self.null.as_mut() {
      null.truncate(len);
    }
  }

  pub(crate) fn take_front(&mut self, at: usize) -> Result<Self> {
    let at = at.min(self.len());
    let byte = self.off_li.get(at).copied().unwrap_or(0) as usize;
    let byte_u32 = u32::try_from(byte).map_err(|_| Error::ChunkOverflow)?;
    let head_off_li = self.off_li.get(..=at).ok_or(Error::ChunkOverflow)?.to_vec();
    let mut rest_off_li = Vec::with_capacity(self.off_li.len().saturating_sub(at));
    // Validate every shifted offset before mutating the buffer, so a rejected
    // split leaves the lane unchanged for the caller to recover.
    for value in self.off_li.get(at..).unwrap_or(&[]) {
      rest_off_li.push(value.checked_sub(byte_u32).ok_or(Error::ChunkOverflow)?);
    }
    let tail_buf = self.buf_li.split_off(byte);
    let head_buf = replace(&mut self.buf_li, tail_buf);
    self.off_li = rest_off_li;
    let null = self.null.as_mut().map(|null| null.take_front(at));
    Ok(Self {
      ty: self.ty,
      buf_li: head_buf,
      off_li: head_off_li,
      null,
    })
  }

  #[inline]
  pub(crate) fn byte_len(&self) -> usize {
    self
      .buf_li
      .len()
      .saturating_add(self.off_li.len().saturating_mul(size_of::<u32>()))
      .saturating_add(self.null.as_ref().map_or(0, ValidityBitmap::byte_len))
  }

  #[inline]
  pub(crate) fn null_word_li(&self) -> Option<&[u64]> {
    self.null.as_ref().map(ValidityBitmap::word_li)
  }

  /// Whether `self` and `other` share the same `ColumnVec::Bytea` datum family.
  #[inline]
  pub(crate) const fn same_family(&self, other: &Self) -> bool {
    matches!(
      (self.ty, other.ty),
      (SqlType::Hash16, SqlType::Hash16) | (SqlType::Hash32, SqlType::Hash32)
    ) || (!matches!(self.ty, SqlType::Hash16 | SqlType::Hash32)
      && !matches!(other.ty, SqlType::Hash16 | SqlType::Hash32))
  }
}

/// Bit-packed `bool` lane.
///
/// Values occupy one bit each so a `bool` column costs the same as a validity
/// bitmap instead of one byte per row.
#[derive(Debug, Clone)]
pub(crate) struct BitBuf {
  pub(crate) ty: SqlType,
  bit_li: Vec<u64>,
  len: usize,
  null: Option<ValidityBitmap>,
}

impl BitBuf {
  pub(crate) fn with_capacity(ty: SqlType, cap: usize) -> Self {
    Self {
      ty,
      bit_li: Vec::with_capacity(cap.div_ceil(WORD_BIT)),
      len: 0,
      null: None,
    }
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.len
  }

  #[inline]
  pub(crate) fn is_null(&self, row: usize) -> bool {
    self.null.as_ref().is_some_and(|null| null.is_null(row))
  }

  #[inline]
  pub(crate) fn bool_at(&self, row: usize) -> Option<bool> {
    if row >= self.len {
      return None;
    }
    let word = self.bit_li.get(row / WORD_BIT).copied().unwrap_or(0);
    Some(word & (1_u64 << (row % WORD_BIT)) != 0)
  }

  pub(crate) fn push(&mut self, value: bool) {
    if self.len.is_multiple_of(WORD_BIT) {
      self.bit_li.push(0);
    }
    if value && let Some(word) = self.bit_li.get_mut(self.len / WORD_BIT) {
      *word |= 1_u64 << (self.len % WORD_BIT);
    }
    self.len = self.len.saturating_add(1);
  }

  pub(crate) fn push_null(&mut self) {
    let row = self.len;
    self
      .null
      .get_or_insert_with(ValidityBitmap::default)
      .set(row);
    self.push(false);
  }

  pub(crate) fn truncate(&mut self, len: usize) {
    let len = len.min(self.len);
    self.len = len;
    let word_len = len.div_ceil(WORD_BIT);
    self.bit_li.truncate(word_len);
    let tail = len % WORD_BIT;
    if tail != 0
      && let Some(last) = self.bit_li.last_mut()
    {
      *last &= (1_u64 << tail) - 1;
    }
    if let Some(null) = self.null.as_mut() {
      null.truncate(len);
    }
  }

  pub(crate) fn take_front(&mut self, at: usize) -> Self {
    let at = at.min(self.len);
    let mut head = Self::with_capacity(self.ty, at);
    let mut tail = Self::with_capacity(self.ty, self.len.saturating_sub(at));
    for row in 0..at {
      head.push(self.bool_at(row).unwrap_or(false));
      if self.is_null(row) {
        let last = head.len - 1;
        head
          .null
          .get_or_insert_with(ValidityBitmap::default)
          .set(last);
      }
    }
    for row in at..self.len {
      tail.push(self.bool_at(row).unwrap_or(false));
      if self.is_null(row) {
        let last = tail.len - 1;
        tail
          .null
          .get_or_insert_with(ValidityBitmap::default)
          .set(last);
      }
    }
    *self = tail;
    head
  }

  #[inline]
  pub(crate) fn byte_len(&self) -> usize {
    self
      .bit_li
      .len()
      .saturating_mul(size_of::<u64>())
      .saturating_add(self.null.as_ref().map_or(0, ValidityBitmap::byte_len))
  }

  #[inline]
  pub(crate) fn null_word_li(&self) -> Option<&[u64]> {
    self.null.as_ref().map(ValidityBitmap::word_li)
  }

  /// Builds a bit-packed bool buffer directly from packed value and null words.
  pub(crate) fn from_parts(
    ty: SqlType,
    bit_li: Vec<u64>,
    len: usize,
    null_word_li: Vec<u64>,
  ) -> Self {
    let null = (!null_word_li.is_empty() && null_word_li.iter().any(|&w| w != 0)).then_some(
      ValidityBitmap {
        word_li: null_word_li,
      },
    );
    Self {
      ty,
      bit_li,
      len,
      null,
    }
  }
}

/// Fallback lane for scalar types without a compact buffer.
#[derive(Debug, Clone)]
pub(crate) struct OwnedBuf {
  pub(crate) ty: SqlType,
  pub(crate) value_li: Vec<OwnedDatum>,
}

impl OwnedBuf {
  pub(crate) fn with_capacity(ty: SqlType, cap: usize) -> Self {
    Self {
      ty,
      value_li: Vec::with_capacity(cap),
    }
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.value_li.len()
  }

  pub(crate) fn push(&mut self, value: OwnedDatum) {
    self.value_li.push(value);
  }

  pub(crate) fn truncate(&mut self, len: usize) {
    self.value_li.truncate(len);
  }

  pub(crate) fn take_front(&mut self, at: usize) -> Self {
    let at = at.min(self.value_li.len());
    let tail = self.value_li.split_off(at);
    let head = replace(&mut self.value_li, tail);
    Self {
      ty: self.ty,
      value_li: head,
    }
  }

  pub(crate) fn byte_len(&self) -> usize {
    let slot = self.value_li.len().saturating_mul(size_of::<OwnedDatum>());
    self
      .value_li
      .iter()
      .map(owned_heap_byte)
      .fold(slot, usize::saturating_add)
  }
}

/// Heap bytes retained by one owning datum beyond its inline slot.
fn owned_heap_byte(value: &OwnedDatum) -> usize {
  match value {
    OwnedDatum::Text(text) => text.len(),
    OwnedDatum::Bytea(raw) => raw.len(),
    OwnedDatum::Jsonb(doc) => doc.as_bytes().len(),
    OwnedDatum::Array(array) => array.as_bytes().len(),
    OwnedDatum::Vector(item_li) => item_li.len().saturating_mul(size_of::<f32>()),
    OwnedDatum::Bit(bits) => bits.as_bytes().len(),
    OwnedDatum::TsVector(lexeme) => lexeme.as_bytes().len(),
    OwnedDatum::TsQuery(query) => query.as_bytes().len(),
    OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
    _ => 0,
  }
}

/// Appends a null placeholder to a fixed-width lane.
pub(crate) fn push_fixed_null<T>(buf: &mut FixedBuf<T>, value: T) {
  let row = buf.value_li.len();
  buf
    .null
    .get_or_insert_with(ValidityBitmap::default)
    .set(row);
  buf.value_li.push(value);
}

impl ColumnVec {
  /// Borrows the contiguous `date` lane (days since Unix epoch).
  pub fn date_lane(&self) -> Option<&[i32]> {
    match self {
      Self::Date(buf) => Some(&buf.value_li),
      _ => None,
    }
  }

  /// Borrows the contiguous UTF-8 text payload and offset table.
  pub fn text_lane(&self) -> Option<anydb_base::TextLane<'_>> {
    match self {
      Self::Text(buf) => Some((&buf.buf_li, &buf.off_li)),
      _ => None,
    }
  }

  /// Builds an `int4` lane directly from materialized values and null words.
  pub fn from_i32_parts(ty: SqlType, val_li: Vec<i32>, null_li: Vec<u64>) -> Self {
    Self::Int4(FixedBuf::from_parts(ty, val_li, null_li))
  }

  /// Builds an `int8` lane directly from materialized values and null words.
  pub fn from_i64_parts(ty: SqlType, val_li: Vec<i64>, null_li: Vec<u64>) -> Self {
    Self::Int8(FixedBuf::from_parts(ty, val_li, null_li))
  }

  /// Builds a `float4` lane directly from materialized values and null words.
  pub fn from_f32_parts(ty: SqlType, val_li: Vec<f32>, null_li: Vec<u64>) -> Self {
    Self::Float4(FixedBuf::from_parts(ty, val_li, null_li))
  }

  /// Builds a `float8` lane directly from materialized values and null words.
  pub fn from_f64_parts(ty: SqlType, val_li: Vec<f64>, null_li: Vec<u64>) -> Self {
    Self::Float8(FixedBuf::from_parts(ty, val_li, null_li))
  }

  /// Builds a `date` lane directly from materialized values and null words.
  pub fn from_date_parts(ty: SqlType, val_li: Vec<i32>, null_li: Vec<u64>) -> Self {
    Self::Date(FixedBuf::from_parts(ty, val_li, null_li))
  }

  /// Builds a 64-bit decimal lane directly from materialized values and null words.
  pub fn from_dec64_parts(ty: SqlType, val_li: Vec<i64>, scale: i16, null_li: Vec<u64>) -> Self {
    Self::Decimal64 {
      buf: FixedBuf::from_parts(ty, val_li, null_li),
      scale,
      cache: OnceCell::new(),
    }
  }

  /// Builds a 128-bit decimal lane directly from materialized values and null words.
  pub fn from_dec128_parts(ty: SqlType, val_li: Vec<i128>, scale: i16, null_li: Vec<u64>) -> Self {
    Self::Decimal128 {
      buf: FixedBuf::from_parts(ty, val_li, null_li),
      scale,
      cache: OnceCell::new(),
    }
  }

  /// Builds a `bool` lane directly from bit-packed values and null words.
  pub fn from_bool_parts(ty: SqlType, bit_li: Vec<u64>, len: usize, null_li: Vec<u64>) -> Self {
    Self::Bool(BitBuf::from_parts(ty, bit_li, len, null_li))
  }
}
