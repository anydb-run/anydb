//! Row buffers, contiguous zero-copy scan batches, keys, and builders.

use core::ops::Deref;

use anydb_spi_type::{ColId, Datum, KeyBuf};

use crate::{
  codec::{SPI_ROW_MAGIC, write_datum},
  error::{RelErr, RelResult},
};

/// Owned colocation shard prefix bytes for a table row or index key.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct ShardKey(Vec<u8>);

impl ShardKey {
  /// Creates an empty shard key (non-colocated table domain).
  #[inline]
  pub const fn empty() -> Self {
    Self(Vec::new())
  }

  /// Wraps raw shard prefix bytes.
  #[inline]
  pub fn new(raw: impl Into<Vec<u8>>) -> Self {
    Self(raw.into())
  }

  /// Encodes a single `u64` shard identifier (such as `TenantId`) in big-endian order.
  #[inline]
  pub fn from_u64(raw: u64) -> Self {
    Self(raw.to_be_bytes().to_vec())
  }

  /// Borrows raw shard bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    &self.0
  }

  /// Byte length.
  #[inline]
  pub fn len(&self) -> usize {
    self.0.len()
  }

  /// Whether this represents an empty (non-colocated) shard key.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.0.is_empty()
  }
}

impl Deref for ShardKey {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl AsRef<[u8]> for ShardKey {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    &self.0
  }
}

impl From<Vec<u8>> for ShardKey {
  #[inline]
  fn from(raw: Vec<u8>) -> Self {
    Self(raw)
  }
}

impl From<&[u8]> for ShardKey {
  #[inline]
  fn from(raw: &[u8]) -> Self {
    Self(raw.to_vec())
  }
}

/// Owned encoded primary row handle bytes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
#[repr(transparent)]
pub struct Handle(Vec<u8>);

impl Handle {
  /// Wraps raw handle bytes.
  #[inline]
  pub fn new(raw: impl Into<Vec<u8>>) -> Self {
    Self(raw.into())
  }

  /// Encodes a signed 64-bit integer handle in order-preserving big-endian form.
  #[inline]
  pub fn from_i64(id: i64) -> Self {
    let ord = (id as u64) ^ (1u64 << 63);
    Self(ord.to_be_bytes().to_vec())
  }

  /// Decodes a handle created by [`Self::from_i64`].
  #[inline]
  pub fn as_i64(&self) -> Option<i64> {
    let arr: [u8; 8] = self.0.as_slice().try_into().ok()?;
    let ord = u64::from_be_bytes(arr);
    Some((ord ^ (1u64 << 63)) as i64)
  }

  /// Borrows raw handle bytes.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    &self.0
  }

  /// Byte length.
  #[inline]
  pub fn len(&self) -> usize {
    self.0.len()
  }

  /// Whether the handle is empty.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.0.is_empty()
  }

  /// Unwraps the backing byte vector.
  #[inline]
  pub fn into_vec(self) -> Vec<u8> {
    self.0
  }
}

impl Deref for Handle {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    &self.0
  }
}

impl AsRef<[u8]> for Handle {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    &self.0
  }
}

impl From<Vec<u8>> for Handle {
  #[inline]
  fn from(raw: Vec<u8>) -> Self {
    Self(raw)
  }
}

impl From<&[u8]> for Handle {
  #[inline]
  fn from(raw: &[u8]) -> Self {
    Self(raw.to_vec())
  }
}

/// Borrowed handle and encoded value payload passed to relational write calls.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct RowBytes<'a> {
  /// Encoded row handle bytes.
  pub handle: &'a [u8],
  /// Encoded row value bytes produced by `anydb_spi_type::RowCodec`.
  pub val: &'a [u8],
}

impl<'a> RowBytes<'a> {
  /// Builds a borrowed row write payload from handle and encoded value slices.
  #[inline]
  pub const fn new(handle: &'a [u8], val: &'a [u8]) -> Self {
    Self { handle, val }
  }
}

/// Bounded half-open handle scan range within one shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowRange {
  /// Target shard prefix (empty for non-colocated tables).
  pub shard: ShardKey,
  /// Inclusive lower handle bound (empty means start of shard/table).
  pub start: Vec<u8>,
  /// Exclusive upper handle bound (empty means unbounded).
  pub end: Vec<u8>,
  /// Whether to scan in descending handle order.
  pub reverse: bool,
  /// Maximum number of rows requested (`0` means no rows).
  pub limit: usize,
}

impl RowRange {
  /// Creates a forward scan covering all rows in `shard`.
  pub fn all_in_shard(shard: ShardKey, limit: usize) -> Self {
    Self {
      shard,
      start: Vec::new(),
      end: Vec::new(),
      reverse: false,
      limit,
    }
  }

  /// Creates a forward bounded scan range.
  pub fn forward(
    shard: ShardKey,
    start: impl Into<Vec<u8>>,
    end: impl Into<Vec<u8>>,
    limit: usize,
  ) -> Self {
    Self {
      shard,
      start: start.into(),
      end: end.into(),
      reverse: false,
      limit,
    }
  }

  /// Creates a reverse bounded scan range.
  pub fn reverse(
    shard: ShardKey,
    start: impl Into<Vec<u8>>,
    end: impl Into<Vec<u8>>,
    limit: usize,
  ) -> Self {
    Self {
      shard,
      start: start.into(),
      end: end.into(),
      reverse: true,
      limit,
    }
  }
}

/// Bounded half-open range over encoded secondary index keys within one shard.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexRange {
  /// Target shard prefix (empty for non-colocated tables).
  pub shard: ShardKey,
  /// Inclusive lower encoded index key bound.
  pub start: Vec<u8>,
  /// Exclusive upper encoded index key bound (empty means unbounded).
  pub end: Vec<u8>,
  /// Whether to scan in descending index key order.
  pub reverse: bool,
  /// Maximum number of handles to return.
  pub limit: usize,
}

impl IndexRange {
  /// Creates a forward bounded index scan range.
  pub fn forward(
    shard: ShardKey,
    start: impl Into<Vec<u8>>,
    end: impl Into<Vec<u8>>,
    limit: usize,
  ) -> Self {
    Self {
      shard,
      start: start.into(),
      end: end.into(),
      reverse: false,
      limit,
    }
  }

  /// Creates a reverse bounded index scan range.
  pub fn reverse(
    shard: ShardKey,
    start: impl Into<Vec<u8>>,
    end: impl Into<Vec<u8>>,
    limit: usize,
  ) -> Self {
    Self {
      shard,
      start: start.into(),
      end: end.into(),
      reverse: true,
      limit,
    }
  }
}

/// Zero-copy borrowed row view backed by [`RowBuf`] or [`RowBatch`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawRow<'a> {
  /// Borrowed shard prefix bytes.
  pub shard: &'a [u8],
  /// Borrowed handle bytes.
  pub handle: &'a [u8],
  /// Borrowed encoded row value bytes.
  pub val: &'a [u8],
}

/// Owned single-row buffer packing shard, handle, and value in one contiguous allocation.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct RowBuf {
  buf: Vec<u8>,
  shard_end: u32,
  handle_end: u32,
}

impl RowBuf {
  /// Creates an empty row buffer without allocating.
  #[inline]
  pub const fn new() -> Self {
    Self {
      buf: Vec::new(),
      shard_end: 0,
      handle_end: 0,
    }
  }

  /// Copies `shard`, `handle`, and `val` into a single contiguous buffer.
  pub fn from_part(shard: &[u8], handle: &[u8], val: &[u8]) -> RelResult<Self> {
    let mut out = Self::new();
    out.reset(shard, handle, val)?;
    Ok(out)
  }

  /// Replaces buffer contents while retaining heap capacity.
  pub fn reset(&mut self, shard: &[u8], handle: &[u8], val: &[u8]) -> RelResult<()> {
    let shard_end =
      u32::try_from(shard.len()).map_err(|_| RelErr::Internal("shard overflow".into()))?;
    let handle_end = shard_end
      .checked_add(
        u32::try_from(handle.len()).map_err(|_| RelErr::Internal("handle overflow".into()))?,
      )
      .ok_or_else(|| RelErr::Internal("row buffer offset overflow".into()))?;
    let total = shard
      .len()
      .checked_add(handle.len())
      .and_then(|n| n.checked_add(val.len()))
      .ok_or_else(|| RelErr::Internal("row buffer length overflow".into()))?;
    self.buf.clear();
    self.buf.reserve(total);
    self.buf.extend_from_slice(shard);
    self.buf.extend_from_slice(handle);
    self.buf.extend_from_slice(val);
    self.shard_end = shard_end;
    self.handle_end = handle_end;
    Ok(())
  }

  /// Clears stored bytes while retaining capacity.
  #[inline]
  pub fn clear(&mut self) {
    self.buf.clear();
    self.shard_end = 0;
    self.handle_end = 0;
  }

  /// Borrowed shard prefix bytes.
  #[inline]
  pub fn shard(&self) -> &[u8] {
    &self.buf[..self.shard_end as usize]
  }

  /// Borrowed row handle bytes.
  #[inline]
  pub fn handle(&self) -> &[u8] {
    &self.buf[self.shard_end as usize..self.handle_end as usize]
  }

  /// Borrowed encoded row value bytes.
  #[inline]
  pub fn val(&self) -> &[u8] {
    &self.buf[self.handle_end as usize..]
  }

  /// Borrows this row as a [`RawRow`] view.
  #[inline]
  pub fn as_raw(&self) -> RawRow<'_> {
    RawRow {
      shard: self.shard(),
      handle: self.handle(),
      val: self.val(),
    }
  }

  /// Retained byte capacity.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.buf.capacity()
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RowSpan {
  shard_off: u32,
  shard_len: u32,
  handle_off: u32,
  handle_len: u32,
  val_off: u32,
  val_len: u32,
}

/// Failure returned by [`RowBatch::try_push_row`] when appending would exceed byte bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RowBatchPushErr {
  /// Non-empty batch has insufficient remaining byte capacity for this row.
  BatchFull,
  /// Single row exceeds the configured `max_byte` limit even when empty.
  RowTooLarge,
}

impl From<RowBatchPushErr> for RelErr {
  #[inline]
  fn from(err: RowBatchPushErr) -> Self {
    match err {
      RowBatchPushErr::BatchFull => Self::BatchFull,
      RowBatchPushErr::RowTooLarge => Self::RowTooLarge,
    }
  }
}

/// Reusable contiguous scan batch eliminating per-row heap allocations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowBatch {
  arena: Vec<u8>,
  entry_li: Vec<RowSpan>,
  max_byte: usize,
}

impl Default for RowBatch {
  #[inline]
  fn default() -> Self {
    Self::new()
  }
}

impl RowBatch {
  /// Creates an empty batch with no allocation and the default `u32::MAX` byte ceiling.
  #[inline]
  pub const fn new() -> Self {
    Self {
      arena: Vec::new(),
      entry_li: Vec::new(),
      max_byte: u32::MAX as usize,
    }
  }

  /// Creates an empty batch enforcing a caller-supplied arena `max_byte` budget.
  #[inline]
  pub const fn with_max_byte(max_byte: usize) -> Self {
    Self {
      arena: Vec::new(),
      entry_li: Vec::new(),
      max_byte,
    }
  }

  /// Pre-allocates byte arena and row entry capacities.
  #[inline]
  pub fn with_capacity(byte_cap: usize, row_cap: usize) -> Self {
    Self {
      arena: Vec::with_capacity(byte_cap),
      entry_li: Vec::with_capacity(row_cap),
      max_byte: u32::MAX as usize,
    }
  }

  /// Pre-allocates capacities while enforcing an arena `max_byte` budget.
  #[inline]
  pub fn with_capacity_and_max_byte(byte_cap: usize, row_cap: usize, max_byte: usize) -> Self {
    Self {
      arena: Vec::with_capacity(byte_cap),
      entry_li: Vec::with_capacity(row_cap),
      max_byte,
    }
  }

  /// Configured arena byte ceiling.
  #[inline]
  pub const fn max_byte(&self) -> usize {
    self.max_byte
  }

  /// Updates the arena byte ceiling for subsequent [`Self::try_push_row`] calls.
  #[inline]
  pub fn set_max_byte(&mut self, max_byte: usize) {
    self.max_byte = max_byte;
  }

  /// Total payload bytes currently stored in this batch arena.
  #[inline]
  pub fn byte_len(&self) -> usize {
    self.arena.len()
  }

  /// Clears all rows while retaining arena and entry capacities.
  #[inline]
  pub fn clear(&mut self) {
    self.arena.clear();
    self.entry_li.clear();
  }

  /// Number of rows stored in this batch.
  #[inline]
  pub fn len(&self) -> usize {
    self.entry_li.len()
  }

  /// Whether this batch contains no rows.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.entry_li.is_empty()
  }

  /// Retained capacities `(arena_byte_cap, entry_cap)`.
  #[inline]
  pub fn capacity(&self) -> (usize, usize) {
    (self.arena.capacity(), self.entry_li.capacity())
  }

  /// Appends one row into the contiguous arena if `max_byte` and `u32` span bounds permit.
  ///
  /// Never mutates `self` on error so callers can preserve partial batches cleanly.
  pub fn try_push_row(
    &mut self,
    shard: &[u8],
    handle: &[u8],
    val: &[u8],
  ) -> Result<(), RowBatchPushErr> {
    if u32::try_from(shard.len()).is_err()
      || u32::try_from(handle.len()).is_err()
      || u32::try_from(val.len()).is_err()
    {
      return Err(RowBatchPushErr::RowTooLarge);
    }
    let Some(total) = shard
      .len()
      .checked_add(handle.len())
      .and_then(|n| n.checked_add(val.len()))
    else {
      return Err(RowBatchPushErr::RowTooLarge);
    };
    if total > self.max_byte {
      return Err(RowBatchPushErr::RowTooLarge);
    }
    let Some(end) = self.arena.len().checked_add(total) else {
      return Err(if self.entry_li.is_empty() {
        RowBatchPushErr::RowTooLarge
      } else {
        RowBatchPushErr::BatchFull
      });
    };
    if end > self.max_byte || u32::try_from(end).is_err() {
      return Err(if self.entry_li.is_empty() {
        RowBatchPushErr::RowTooLarge
      } else {
        RowBatchPushErr::BatchFull
      });
    }
    let shard_off = self.arena.len() as u32;
    let shard_len = shard.len() as u32;
    let handle_off = shard_off + shard_len;
    let handle_len = handle.len() as u32;
    let val_off = handle_off + handle_len;
    let val_len = val.len() as u32;
    self.arena.reserve(total);
    self.arena.extend_from_slice(shard);
    self.arena.extend_from_slice(handle);
    self.arena.extend_from_slice(val);
    self.entry_li.push(RowSpan {
      shard_off,
      shard_len,
      handle_off,
      handle_len,
      val_off,
      val_len,
    });
    Ok(())
  }

  /// Borrows the row at `idx`, if in bounds.
  #[inline]
  pub fn get(&self, idx: usize) -> Option<RawRow<'_>> {
    let span = *self.entry_li.get(idx)?;
    Some(read_row_span(&self.arena, span))
  }

  /// Iterates zero-copy [`RawRow`] views in insertion order.
  #[inline]
  pub fn iter(&self) -> impl Iterator<Item = RawRow<'_>> {
    let arena = self.arena.as_slice();
    self
      .entry_li
      .iter()
      .copied()
      .map(move |span| read_row_span(arena, span))
  }
}

#[inline]
fn read_row_span(arena: &[u8], span: RowSpan) -> RawRow<'_> {
  let shard_start = span.shard_off as usize;
  let shard_end = shard_start + span.shard_len as usize;
  let handle_start = span.handle_off as usize;
  let handle_end = handle_start + span.handle_len as usize;
  let val_start = span.val_off as usize;
  let val_end = val_start + span.val_len as usize;
  RawRow {
    shard: &arena[shard_start..shard_end],
    handle: &arena[handle_start..handle_end],
    val: &arena[val_start..val_end],
  }
}

/// Reusable encoder target for [`crate::RelKey`].
pub struct KeyBuilder<'a> {
  buf: &'a mut KeyBuf,
}

impl<'a> KeyBuilder<'a> {
  /// Wraps a mutable [`KeyBuf`].
  #[inline]
  pub fn new(buf: &'a mut KeyBuf) -> Self {
    Self { buf }
  }

  /// Appends one raw byte.
  #[inline]
  pub fn push_byte(&mut self, byte: u8) {
    self.buf.as_mut_vec().push(byte);
  }

  /// Appends raw bytes.
  #[inline]
  pub fn push_bytes(&mut self, raw: &[u8]) {
    self.buf.as_mut_vec().extend_from_slice(raw);
  }

  /// Appends an order-preserving big-endian `u64`.
  #[inline]
  pub fn push_u64_be(&mut self, val: u64) {
    self.buf.as_mut_vec().extend_from_slice(&val.to_be_bytes());
  }

  /// Appends an order-preserving sign-flipped big-endian `i64`.
  #[inline]
  pub fn push_i64_be(&mut self, val: i64) {
    let ord = (val as u64) ^ (1u64 << 63);
    self.push_u64_be(ord);
  }

  /// Borrows the encoded prefix built so far.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    self.buf.as_slice()
  }

  /// Current byte length.
  #[inline]
  pub fn len(&self) -> usize {
    self.buf.len()
  }

  /// Whether no bytes have been written.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }

  /// Mutable access to the underlying [`Vec<u8>`].
  #[inline]
  pub fn as_mut_vec(&mut self) -> &mut Vec<u8> {
    self.buf.as_mut_vec()
  }
}

/// Reusable encoder target for [`crate::RelRow`].
pub struct RowBuilder<'a> {
  buf: &'a mut Vec<u8>,
}

impl<'a> RowBuilder<'a> {
  /// Wraps a mutable byte buffer.
  #[inline]
  pub fn new(buf: &'a mut Vec<u8>) -> Self {
    Self { buf }
  }

  /// Appends one byte.
  #[inline]
  pub fn push_byte(&mut self, byte: u8) {
    self.buf.push(byte);
  }

  /// Appends raw bytes.
  #[inline]
  pub fn push_bytes(&mut self, raw: &[u8]) {
    self.buf.extend_from_slice(raw);
  }

  /// Appends a little-endian `u32`.
  #[inline]
  pub fn push_u32_le(&mut self, val: u32) {
    self.buf.extend_from_slice(&val.to_le_bytes());
  }

  /// Appends a little-endian `i64`.
  #[inline]
  pub fn push_i64_le(&mut self, val: i64) {
    self.buf.extend_from_slice(&val.to_le_bytes());
  }

  /// Writes the canonical `SROW` header and column count before [`Self::push_col`] calls.
  #[inline]
  pub fn start_row(&mut self, col_count: u32) {
    self.buf.reserve(8 + (col_count as usize) * 12);
    self.buf.extend_from_slice(&SPI_ROW_MAGIC);
    self.buf.extend_from_slice(&col_count.to_be_bytes());
  }

  /// Appends one tagged `(ColId, Datum)` pair in canonical `SROW` format.
  ///
  /// Rolls back any bytes written for this column if encoding fails.
  #[inline]
  pub fn push_col(&mut self, col_id: ColId, datum: Datum<'_>) -> RelResult<()> {
    let mark = self.buf.len();
    self.buf.extend_from_slice(&col_id.get().to_be_bytes());
    if let Err(err) = write_datum(self.buf, datum) {
      self.buf.truncate(mark);
      return Err(err.into());
    }
    Ok(())
  }

  /// Truncates the backing byte buffer to `len` (used to discard partial rows on failure).
  #[inline]
  pub fn truncate(&mut self, len: usize) {
    self.buf.truncate(len);
  }

  /// Mutable access to the backing byte buffer.
  #[inline]
  pub fn as_mut_vec(&mut self) -> &mut Vec<u8> {
    self.buf
  }

  /// Borrows the encoded bytes built so far.
  #[inline]
  pub fn as_slice(&self) -> &[u8] {
    self.buf.as_slice()
  }

  /// Current byte length.
  #[inline]
  pub fn len(&self) -> usize {
    self.buf.len()
  }

  /// Whether no bytes have been written.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.buf.is_empty()
  }
}
