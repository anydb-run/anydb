//! Raw column storage buffers shared by the typed lanes.
//!
//! Every buffer keeps one contiguous value array plus a compact null bitmap.

use core::mem::{replace, size_of};

use anydb_base::{OwnedDatum, SqlDecimal, SqlType};

use super::WORD_BIT;
use crate::error::{Error, Result};

/// Compact null bitmap shared by every typed lane.
#[derive(Debug, Clone, Default)]
struct NullMap {
  word_li: Vec<u64>,
}

impl NullMap {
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
  null: NullMap,
}

impl<T> FixedBuf<T> {
  pub(crate) fn with_capacity(ty: SqlType, cap: usize) -> Self {
    Self {
      ty,
      value_li: Vec::with_capacity(cap),
      null: NullMap::default(),
    }
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.value_li.len()
  }

  #[inline]
  pub(crate) fn is_null(&self, row: usize) -> bool {
    self.null.is_null(row)
  }

  pub(crate) fn push(&mut self, value: T) {
    self.value_li.push(value);
  }

  pub(crate) fn truncate(&mut self, len: usize) {
    self.value_li.truncate(len);
    self.null.truncate(len);
  }

  pub(crate) fn take_front(&mut self, at: usize) -> Self {
    let at = at.min(self.value_li.len());
    let tail = self.value_li.split_off(at);
    let head = replace(&mut self.value_li, tail);
    Self {
      ty: self.ty,
      value_li: head,
      null: self.null.take_front(at),
    }
  }

  #[inline]
  pub(crate) fn byte_len(&self) -> usize {
    self
      .value_li
      .len()
      .saturating_mul(size_of::<T>())
      .saturating_add(self.null.byte_len())
  }

  #[inline]
  pub(crate) fn null_word_li(&self) -> &[u64] {
    self.null.word_li()
  }
}

/// One contiguous variable-width lane.
#[derive(Debug, Clone)]
pub(crate) struct ByteBuf {
  pub(crate) ty: SqlType,
  pub(crate) buf_li: Vec<u8>,
  pub(crate) off_li: Vec<u32>,
  null: NullMap,
}

impl ByteBuf {
  pub(crate) fn with_capacity(ty: SqlType, cap: usize) -> Self {
    let mut off_li = Vec::with_capacity(cap.saturating_add(1));
    off_li.push(0);
    Self {
      ty,
      buf_li: Vec::new(),
      off_li,
      null: NullMap::default(),
    }
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.off_li.len().saturating_sub(1)
  }

  #[inline]
  pub(crate) fn is_null(&self, row: usize) -> bool {
    self.null.is_null(row)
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
    self.null.set(self.len());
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
    self.null.truncate(len);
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
    let null = self.null.take_front(at);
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
      .saturating_add(self.null.byte_len())
  }

  #[inline]
  pub(crate) fn null_word_li(&self) -> &[u64] {
    self.null.word_li()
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
    OwnedDatum::Numeric(SqlDecimal::Big(_)) => 64,
    _ => 0,
  }
}

/// Appends a null placeholder to a fixed-width lane.
pub(crate) fn push_fixed_null<T>(buf: &mut FixedBuf<T>, value: T) {
  buf.null.set(buf.value_li.len());
  buf.value_li.push(value);
}
