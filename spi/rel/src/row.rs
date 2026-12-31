//! Row buffers, contiguous zero-copy scan batches, keys, and builders.

use core::{mem::size_of, ops::Deref};

use anydb_spi_type::{
  ColId, ColSchema, Datum, KeyBuf, RowKeyAad, SpanPlanErr, plan_spans, slice_spans,
};

use crate::{
  codec::{PendingSelfCol, SelfRowFinalizeSpec, finalize_self_contained_row},
  codec_wire::{
    FLAG_DENSE_IDS, ROW_VERSION, TAG_NULL, append_row_trailer, default_row_aad, write_compact_datum,
  },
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

  /// Retained byte capacity.
  #[inline]
  pub fn capacity(&self) -> usize {
    self.buf.capacity()
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RowSpan {
  base_off: u32,
  shard_len: u32,
  handle_len: u32,
  val_len: u32,
}

const _: () = assert!(size_of::<RowSpan>() == 16);

/// Failure returned by [`RowBatch::try_push_row`] when appending would exceed byte bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RowBatchPushErr {
  /// Non-empty batch has insufficient remaining byte capacity for this row.
  BatchFull,
  /// Single row exceeds the configured `max_byte` limit even when empty.
  RowTooLarge,
}

impl From<SpanPlanErr> for RowBatchPushErr {
  #[inline]
  fn from(err: SpanPlanErr) -> Self {
    match err {
      SpanPlanErr::BatchFull => Self::BatchFull,
      SpanPlanErr::RowTooLarge => Self::RowTooLarge,
    }
  }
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

  /// Updates the arena byte ceiling for subsequent [`Self::try_push_row`] calls.
  #[inline]
  pub fn set_max_byte(&mut self, max_byte: usize) {
    self.max_byte = max_byte;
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
    let plan = plan_spans(
      self.arena.len(),
      self.max_byte,
      self.entry_li.is_empty(),
      [shard.len(), handle.len(), val.len()],
    )?;
    let [shard_len, handle_len, val_len] = plan.len_li;
    self.arena.reserve(plan.add_byte);
    self.arena.extend_from_slice(shard);
    self.arena.extend_from_slice(handle);
    self.arena.extend_from_slice(val);
    self.entry_li.push(RowSpan {
      base_off: plan.base_off,
      shard_len,
      handle_len,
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
  let [shard, handle, val] = slice_spans(
    arena,
    span.base_off,
    [span.shard_len, span.handle_len, span.val_len],
  );
  RawRow { shard, handle, val }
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
  start_off: usize,
  expected: usize,
  schema: &'static [ColSchema],
  cols: Vec<PendingSelfCol>,
  has_null: bool,
  dense_ids: bool,
  max_id: u32,
  aad: RowKeyAad<'a>,
}

impl<'a> RowBuilder<'a> {
  /// Wraps a mutable byte buffer.
  #[inline]
  pub fn new(buf: &'a mut Vec<u8>) -> Self {
    Self::new_with_aad(buf, default_row_aad())
  }

  /// Wraps a mutable byte buffer with an explicit AAD bound by the checksum trailer.
  #[inline]
  pub fn new_with_aad(buf: &'a mut Vec<u8>, aad: RowKeyAad<'a>) -> Self {
    Self {
      buf,
      start_off: 0,
      expected: 0,
      schema: &[],
      cols: Vec::new(),
      has_null: false,
      dense_ids: true,
      max_id: 0,
      aad,
    }
  }

  /// Starts one compact O(1) self-contained row with `col_count` columns.
  #[inline]
  pub fn start_row(&mut self, col_count: u32) {
    self.begin(col_count as usize, &[]);
  }

  /// Starts a static row with validation driven by the column declarations.
  #[inline]
  pub fn start_schema(&mut self, schema: &'static [ColSchema]) {
    self.begin(schema.len(), schema);
  }

  fn begin(&mut self, col_count: usize, schema: &'static [ColSchema]) {
    self.start_off = self.buf.len();
    self.schema = schema;
    self.expected = col_count;
    self.cols.clear();
    self.cols.reserve(self.expected);
    self.has_null = false;
    self.dense_ids = true;
    self.max_id = 0;
    if col_count == 0 {
      self.buf.push(ROW_VERSION | FLAG_DENSE_IDS);
      self.buf.push(0);
      if append_row_trailer(self.buf, self.start_off, self.aad).is_err() {
        self.buf.truncate(self.start_off);
      }
    } else {
      self.buf.reserve(4 + self.expected * 12);
    }
  }

  /// Appends one `(ColId, Datum)` pair in compact O(1) row format.
  ///
  /// Rolls back any bytes written for this column if encoding fails.
  #[inline]
  pub fn push_col(&mut self, col_id: ColId, datum: Datum<'_>) -> RelResult<()> {
    if !self.schema.is_empty() {
      let col = self
        .schema
        .get(self.cols.len())
        .filter(|col| col.col_id == col_id)
        .ok_or_else(|| RelErr::TypeMismatch("static row column order mismatch".into()))?;
      col.validate_value(datum)?;
    }
    let val_start = self.buf.len();
    let tag = match write_compact_datum(self.buf, datum) {
      Ok(tag) => tag,
      Err(err) => {
        self.buf.truncate(val_start);
        return Err(err.into());
      }
    };
    let raw_id = col_id.get();
    if raw_id as usize != self.cols.len() + 1 {
      self.dense_ids = false;
    }
    self.max_id = self.max_id.max(raw_id);
    if tag == TAG_NULL {
      self.has_null = true;
    }
    self.cols.push(PendingSelfCol {
      col_id: raw_id,
      tag,
      end_off: self.buf.len() - self.start_off,
    });
    if self.cols.len() == self.expected
      && let Err(err) = finalize_self_contained_row(
        self.buf,
        SelfRowFinalizeSpec::new(
          self.start_off,
          &self.cols,
          self.has_null,
          self.dense_ids,
          self.max_id,
          self.aad,
        ),
      )
    {
      self.buf.truncate(self.start_off);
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
