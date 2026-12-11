//! Typed column lanes for [`DataChunk`](super::DataChunk).
//!
//! Fixed-width scalars keep one contiguous native array, variable-width values
//! keep one byte buffer plus a `u32` offset table, and every lane carries a
//! compact null bitmap.

use core::{
  mem::{replace, take},
  str::from_utf8,
};

use anydb_base::{Datum, JsonbDoc, JsonbRef, OwnedDatum, SqlInterval, SqlType};
use hipstr::LocalHipStr;
use jiff::Timestamp;

use crate::error::Result;

/// Bits in one null-map word.
pub(super) const WORD_BIT: usize = 64;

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
}

/// One contiguous fixed-width lane.
#[derive(Debug, Clone)]
pub(crate) struct FixedBuf<T> {
  ty: SqlType,
  value_li: Vec<T>,
  null: NullMap,
}

impl<T> FixedBuf<T> {
  fn new(ty: SqlType) -> Self {
    Self {
      ty,
      value_li: Vec::new(),
      null: NullMap::default(),
    }
  }

  #[inline]
  fn len(&self) -> usize {
    self.value_li.len()
  }

  #[inline]
  fn is_null(&self, row: usize) -> bool {
    self.null.is_null(row)
  }

  fn push(&mut self, value: T) {
    self.value_li.push(value);
  }

  fn truncate(&mut self, len: usize) {
    self.value_li.truncate(len);
    self.null.truncate(len);
  }

  fn take_front(&mut self, at: usize) -> Self {
    let tail = self.value_li.split_off(at);
    let head = replace(&mut self.value_li, tail);
    Self {
      ty: self.ty,
      value_li: head,
      null: self.null.take_front(at),
    }
  }
}

/// One contiguous variable-width lane.
#[derive(Debug, Clone)]
pub(crate) struct ByteBuf {
  ty: SqlType,
  buf_li: Vec<u8>,
  off_li: Vec<u32>,
  null: NullMap,
}

impl ByteBuf {
  fn new(ty: SqlType) -> Self {
    Self {
      ty,
      buf_li: Vec::new(),
      off_li: vec![0],
      null: NullMap::default(),
    }
  }

  #[inline]
  fn len(&self) -> usize {
    self.off_li.len().saturating_sub(1)
  }

  #[inline]
  fn is_null(&self, row: usize) -> bool {
    self.null.is_null(row)
  }

  fn push(&mut self, value: &[u8]) {
    self.buf_li.extend_from_slice(value);
    self.off_li.push(self.buf_li.len() as u32);
  }

  fn push_null(&mut self) {
    self.null.set(self.len());
    self.push(&[]);
  }

  fn slice(&self, row: usize) -> &[u8] {
    let start = self.off_li.get(row).copied().unwrap_or(0) as usize;
    let end = self.off_li.get(row + 1).copied().unwrap_or(0) as usize;
    self.buf_li.get(start..end).unwrap_or(&[])
  }

  fn truncate(&mut self, len: usize) {
    let keep = len.saturating_add(1).min(self.off_li.len());
    self.off_li.truncate(keep);
    let byte = self.off_li.last().copied().unwrap_or(0) as usize;
    self.buf_li.truncate(byte);
    self.null.truncate(len);
  }

  fn take_front(&mut self, at: usize) -> Self {
    let at = at.min(self.len());
    let byte = self.off_li.get(at).copied().unwrap_or(0) as usize;
    let tail_buf = self.buf_li.split_off(byte);
    let head_buf = replace(&mut self.buf_li, tail_buf);
    let old_off = take(&mut self.off_li);
    let head_off = old_off[..=at].to_vec();
    self.off_li = old_off[at..]
      .iter()
      .map(|value| value.saturating_sub(byte as u32))
      .collect();
    Self {
      ty: self.ty,
      buf_li: head_buf,
      off_li: head_off,
      null: self.null.take_front(at),
    }
  }
}

/// Fallback lane for scalar types without a compact buffer.
#[derive(Debug, Clone)]
pub(crate) struct OwnedBuf {
  ty: SqlType,
  value_li: Vec<OwnedDatum>,
}

impl OwnedBuf {
  fn new(ty: SqlType) -> Self {
    Self {
      ty,
      value_li: Vec::new(),
    }
  }

  #[inline]
  fn len(&self) -> usize {
    self.value_li.len()
  }

  fn push(&mut self, value: OwnedDatum) {
    self.value_li.push(value);
  }

  fn truncate(&mut self, len: usize) {
    self.value_li.truncate(len);
  }

  fn take_front(&mut self, at: usize) -> Self {
    let tail = self.value_li.split_off(at);
    let head = replace(&mut self.value_li, tail);
    Self {
      ty: self.ty,
      value_li: head,
    }
  }
}

/// One strongly typed column lane.
///
/// Fixed-width scalars use a contiguous native array, text-like values use one
/// byte buffer plus a `u32` offset table, and every lane keeps a compact null
/// bitmap beside its values.
#[derive(Debug, Clone)]
pub(crate) enum ColumnVec {
  /// `bool`.
  Bool(FixedBuf<bool>),
  /// `int2`.
  Int2(FixedBuf<i16>),
  /// `int4`.
  Int4(FixedBuf<i32>),
  /// `int8`.
  Int8(FixedBuf<i64>),
  /// `float4`.
  Float4(FixedBuf<f32>),
  /// `float8`.
  Float8(FixedBuf<f64>),
  /// `date` as days since the Unix epoch.
  Date(FixedBuf<i32>),
  /// `timestamp` as microseconds since the Unix epoch.
  Timestamp(FixedBuf<Timestamp>),
  /// `interval` in PostgreSQL's three fields.
  Interval(FixedBuf<SqlInterval>),
  /// `text` and the other UTF-8 string types.
  Text(ByteBuf),
  /// `bytea`.
  Bytea(ByteBuf),
  /// `jsonb`.
  Jsonb(ByteBuf),
  /// Any scalar without a compact buffer.
  Owned(OwnedBuf),
}

impl ColumnVec {
  /// Creates an empty lane for `ty`.
  pub fn new(ty: SqlType) -> Self {
    match ty {
      SqlType::Bool => Self::Bool(FixedBuf::new(ty)),
      SqlType::Int2 => Self::Int2(FixedBuf::new(ty)),
      SqlType::Int4 => Self::Int4(FixedBuf::new(ty)),
      SqlType::Int8 => Self::Int8(FixedBuf::new(ty)),
      SqlType::Float4 => Self::Float4(FixedBuf::new(ty)),
      SqlType::Float8 => Self::Float8(FixedBuf::new(ty)),
      SqlType::Date => Self::Date(FixedBuf::new(ty)),
      SqlType::Timestamp | SqlType::TimestampTz => Self::Timestamp(FixedBuf::new(ty)),
      SqlType::Interval => Self::Interval(FixedBuf::new(ty)),
      SqlType::Text
      | SqlType::Char
      | SqlType::Name
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Cstring
      | SqlType::Unknown => Self::Text(ByteBuf::new(ty)),
      SqlType::Bytea | SqlType::Raw | SqlType::Blob => Self::Bytea(ByteBuf::new(ty)),
      SqlType::Jsonb => Self::Jsonb(ByteBuf::new(ty)),
      _ => Self::Owned(OwnedBuf::new(ty)),
    }
  }

  /// Declared SQL type.
  #[inline]
  pub const fn ty(&self) -> SqlType {
    match self {
      Self::Bool(buf) => buf.ty,
      Self::Int2(buf) => buf.ty,
      Self::Int4(buf) => buf.ty,
      Self::Int8(buf) => buf.ty,
      Self::Float4(buf) => buf.ty,
      Self::Float8(buf) => buf.ty,
      Self::Date(buf) => buf.ty,
      Self::Timestamp(buf) => buf.ty,
      Self::Interval(buf) => buf.ty,
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.ty,
      Self::Owned(buf) => buf.ty,
    }
  }

  /// Number of stored values.
  #[inline]
  pub fn len(&self) -> usize {
    match self {
      Self::Bool(buf) => buf.len(),
      Self::Int2(buf) => buf.len(),
      Self::Int4(buf) => buf.len(),
      Self::Int8(buf) => buf.len(),
      Self::Float4(buf) => buf.len(),
      Self::Float8(buf) => buf.len(),
      Self::Date(buf) => buf.len(),
      Self::Timestamp(buf) => buf.len(),
      Self::Interval(buf) => buf.len(),
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.len(),
      Self::Owned(buf) => buf.len(),
    }
  }

  /// Whether `row` is null.
  #[inline]
  pub fn is_null(&self, row: usize) -> bool {
    match self {
      Self::Bool(buf) => buf.is_null(row),
      Self::Int2(buf) => buf.is_null(row),
      Self::Int4(buf) => buf.is_null(row),
      Self::Int8(buf) => buf.is_null(row),
      Self::Float4(buf) => buf.is_null(row),
      Self::Float8(buf) => buf.is_null(row),
      Self::Date(buf) => buf.is_null(row),
      Self::Timestamp(buf) => buf.is_null(row),
      Self::Interval(buf) => buf.is_null(row),
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.is_null(row),
      Self::Owned(buf) => buf.value_li.get(row).is_none_or(OwnedDatum::is_null),
    }
  }

  /// Appends one value, encoding SQL `NULL` in the null bitmap.
  pub fn push_datum(&mut self, value: Datum<'_>) -> Result<()> {
    if value.is_null() {
      self.push_null();
      return Ok(());
    }
    if self.try_push(value) {
      return Ok(());
    }
    // The declared type expected a compact lane but the value carries another
    // type; keep every stored value rather than rejecting the batch.
    self.coerce_owned();
    self.try_push(value);
    Ok(())
  }

  /// Appends one null slot.
  pub fn push_null(&mut self) {
    match self {
      Self::Bool(buf) => push_fixed_null(buf, false),
      Self::Int2(buf) => push_fixed_null(buf, 0),
      Self::Int4(buf) => push_fixed_null(buf, 0),
      Self::Int8(buf) => push_fixed_null(buf, 0),
      Self::Float4(buf) => push_fixed_null(buf, 0.0),
      Self::Float8(buf) => push_fixed_null(buf, 0.0),
      Self::Date(buf) => push_fixed_null(buf, 0),
      Self::Timestamp(buf) => push_fixed_null(buf, Timestamp::default()),
      Self::Interval(buf) => push_fixed_null(buf, SqlInterval::default()),
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.push_null(),
      Self::Owned(buf) => buf.push(OwnedDatum::Null),
    }
  }

  /// Appends a value that matches the lane's compact family.
  fn try_push(&mut self, value: Datum<'_>) -> bool {
    match (self, value) {
      (Self::Bool(buf), Datum::Bool(value)) => buf.push(value),
      (Self::Int2(buf), Datum::Int2(value)) => buf.push(value),
      (Self::Int4(buf), Datum::Int4(value)) => buf.push(value),
      (Self::Int8(buf), Datum::Int8(value)) => buf.push(value),
      (Self::Float4(buf), Datum::Float4(value)) => buf.push(value),
      (Self::Float8(buf), Datum::Float8(value)) => buf.push(value),
      (Self::Date(buf), Datum::Date(value)) => buf.push(value),
      (Self::Timestamp(buf), Datum::Timestamp(value)) => buf.push(value),
      (Self::Interval(buf), Datum::Interval(value)) => buf.push(value),
      (Self::Text(buf), Datum::Text(value)) => buf.push(value.as_bytes()),
      (Self::Bytea(buf), Datum::Bytea(value)) => buf.push(value),
      (Self::Jsonb(buf), Datum::Jsonb(value)) => buf.push(value.as_bytes()),
      (Self::Owned(buf), value) => buf.push(value.into_owned()),
      _ => return false,
    }
    true
  }

  /// Converts the lane into the owning fallback so another type can be stored.
  fn coerce_owned(&mut self) {
    let ty = self.ty();
    let mut out = OwnedBuf::new(ty);
    for row in 0..self.len() {
      out.push(self.owned(row).unwrap_or(OwnedDatum::Null));
    }
    *self = Self::Owned(out);
  }

  /// Borrows one value.
  pub fn datum(&self, row: usize) -> Option<Datum<'_>> {
    if row >= self.len() {
      return None;
    }
    if self.is_null(row) {
      return Some(Datum::Null);
    }
    Some(match self {
      Self::Bool(buf) => Datum::Bool(*buf.value_li.get(row)?),
      Self::Int2(buf) => Datum::Int2(*buf.value_li.get(row)?),
      Self::Int4(buf) => Datum::Int4(*buf.value_li.get(row)?),
      Self::Int8(buf) => Datum::Int8(*buf.value_li.get(row)?),
      Self::Float4(buf) => Datum::Float4(*buf.value_li.get(row)?),
      Self::Float8(buf) => Datum::Float8(*buf.value_li.get(row)?),
      Self::Date(buf) => Datum::Date(*buf.value_li.get(row)?),
      Self::Timestamp(buf) => Datum::Timestamp(*buf.value_li.get(row)?),
      Self::Interval(buf) => Datum::Interval(*buf.value_li.get(row)?),
      Self::Text(buf) => Datum::Text(from_utf8(buf.slice(row)).ok()?),
      Self::Bytea(buf) => Datum::Bytea(buf.slice(row)),
      Self::Jsonb(buf) => Datum::Jsonb(JsonbRef::from_bytes(buf.slice(row))?),
      Self::Owned(buf) => buf.value_li.get(row)?.as_datum(),
    })
  }

  /// Copies one value into its owning representation.
  pub fn owned(&self, row: usize) -> Option<OwnedDatum> {
    if row >= self.len() {
      return None;
    }
    if self.is_null(row) {
      return Some(OwnedDatum::Null);
    }
    Some(match self {
      Self::Bool(buf) => OwnedDatum::Bool(*buf.value_li.get(row)?),
      Self::Int2(buf) => OwnedDatum::Int2(*buf.value_li.get(row)?),
      Self::Int4(buf) => OwnedDatum::Int4(*buf.value_li.get(row)?),
      Self::Int8(buf) => OwnedDatum::Int8(*buf.value_li.get(row)?),
      Self::Float4(buf) => OwnedDatum::Float4(*buf.value_li.get(row)?),
      Self::Float8(buf) => OwnedDatum::Float8(*buf.value_li.get(row)?),
      Self::Date(buf) => OwnedDatum::Date(*buf.value_li.get(row)?),
      Self::Timestamp(buf) => OwnedDatum::Timestamp(*buf.value_li.get(row)?),
      Self::Interval(buf) => OwnedDatum::Interval(*buf.value_li.get(row)?),
      Self::Text(buf) => OwnedDatum::Text(text_owned(buf.slice(row))?),
      Self::Bytea(buf) => OwnedDatum::Bytea(buf.slice(row).to_vec().into()),
      Self::Jsonb(buf) => OwnedDatum::Jsonb(JsonbDoc::from_vec(buf.slice(row).to_vec())?),
      Self::Owned(buf) => buf.value_li.get(row)?.clone(),
    })
  }

  /// Keeps the first `len` values.
  pub fn truncate(&mut self, len: usize) {
    match self {
      Self::Bool(buf) => buf.truncate(len),
      Self::Int2(buf) => buf.truncate(len),
      Self::Int4(buf) => buf.truncate(len),
      Self::Int8(buf) => buf.truncate(len),
      Self::Float4(buf) => buf.truncate(len),
      Self::Float8(buf) => buf.truncate(len),
      Self::Date(buf) => buf.truncate(len),
      Self::Timestamp(buf) => buf.truncate(len),
      Self::Interval(buf) => buf.truncate(len),
      Self::Text(buf) | Self::Bytea(buf) | Self::Jsonb(buf) => buf.truncate(len),
      Self::Owned(buf) => buf.truncate(len),
    }
  }

  /// Splits off the first `at` values, leaving the tail in place.
  pub fn split_off_front(&mut self, at: usize) -> Self {
    match self {
      Self::Bool(buf) => Self::Bool(buf.take_front(at)),
      Self::Int2(buf) => Self::Int2(buf.take_front(at)),
      Self::Int4(buf) => Self::Int4(buf.take_front(at)),
      Self::Int8(buf) => Self::Int8(buf.take_front(at)),
      Self::Float4(buf) => Self::Float4(buf.take_front(at)),
      Self::Float8(buf) => Self::Float8(buf.take_front(at)),
      Self::Date(buf) => Self::Date(buf.take_front(at)),
      Self::Timestamp(buf) => Self::Timestamp(buf.take_front(at)),
      Self::Interval(buf) => Self::Interval(buf.take_front(at)),
      Self::Text(buf) => Self::Text(buf.take_front(at)),
      Self::Bytea(buf) => Self::Bytea(buf.take_front(at)),
      Self::Jsonb(buf) => Self::Jsonb(buf.take_front(at)),
      Self::Owned(buf) => Self::Owned(buf.take_front(at)),
    }
  }
}

/// Owns a `String` copy of one UTF-8 text value.
fn text_owned(raw: &[u8]) -> Option<LocalHipStr<'static>> {
  let text = from_utf8(raw).ok()?;
  Some(text.to_owned().into())
}

/// Appends a null placeholder to a fixed-width lane.
fn push_fixed_null<T>(buf: &mut FixedBuf<T>, value: T) {
  buf.null.set(buf.value_li.len());
  buf.value_li.push(value);
}
