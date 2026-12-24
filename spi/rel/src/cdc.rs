//! Change-data-capture arena buffers and change views.

use anydb_spi_kv::CdcCursor;
use anydb_spi_type::{CommitTs, IndexId, TableId};

use crate::error::{RelErr, RelResult};

/// Mutation operation emitted by a row or index change event.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowOp<'a> {
  /// Row or index entry inserted or updated with payload bytes.
  Put(&'a [u8]),
  /// Row or index entry deleted.
  Delete,
}

/// Borrowed row-level CDC event backed by [`CdcBuf`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RowChange<'a> {
  /// Target table identifier.
  pub table: TableId,
  /// Borrowed shard prefix bytes.
  pub shard: &'a [u8],
  /// Borrowed row handle bytes.
  pub handle: &'a [u8],
  /// Put payload or delete marker.
  pub op: RowOp<'a>,
}

/// Borrowed index-level CDC event backed by [`CdcBuf`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexChange<'a> {
  /// Target table identifier.
  pub table: TableId,
  /// Target index identifier.
  pub index: IndexId,
  /// Borrowed encoded index key bytes.
  pub key: &'a [u8],
  /// Borrowed row handle bytes.
  pub handle: &'a [u8],
  /// Put payload or delete marker.
  pub op: RowOp<'a>,
}

/// Borrowed batch view exposing row and index changes tied to a [`CdcBuf`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcBatch<'a> {
  /// Highest commit timestamp represented by this batch.
  pub commit_ts: CommitTs,
  /// Exclusive resume cursor after this polled page.
  pub next_cursor: CdcCursor,
  /// Whether additional backend CDC entries exist beyond [`Self::next_cursor`].
  pub has_more: bool,
  /// Decoded row mutations in commit order.
  pub row_li: Vec<RowChange<'a>>,
  /// Decoded index mutations in commit order.
  pub index_li: Vec<IndexChange<'a>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RowChangeSpan {
  table: TableId,
  shard_off: u32,
  shard_len: u32,
  handle_off: u32,
  handle_len: u32,
  val_off: u32,
  val_len: u32,
  is_put: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct IndexChangeSpan {
  table: TableId,
  index: IndexId,
  key_off: u32,
  key_len: u32,
  handle_off: u32,
  handle_len: u32,
  val_off: u32,
  val_len: u32,
  is_put: bool,
}

/// Planned `(offset, len)` spans and total byte addition returned by [`CdcBuf::plan_spans`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CdcSpanPlan<const N: usize> {
  /// Planned `(offset, len)` pairs inside the CDC arena.
  pub span_li: [(u32, u32); N],
  /// Total bytes to be appended for this change.
  pub add_byte: usize,
}

/// Owned contiguous CDC arena eliminating per-event allocations and dangling lifetimes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdcBuf {
  commit_ts: CommitTs,
  next_cursor: CdcCursor,
  has_more: bool,
  arena: Vec<u8>,
  row_span_li: Vec<RowChangeSpan>,
  index_span_li: Vec<IndexChangeSpan>,
}

impl Default for CdcBuf {
  fn default() -> Self {
    Self::new()
  }
}

impl CdcBuf {
  /// Creates an empty CDC buffer with no allocation.
  #[inline]
  pub const fn new() -> Self {
    Self {
      commit_ts: CommitTs::from_part(0, 0),
      next_cursor: CdcCursor::ZERO,
      has_more: false,
      arena: Vec::new(),
      row_span_li: Vec::new(),
      index_span_li: Vec::new(),
    }
  }

  /// Pre-allocates arena and span vector capacities.
  #[inline]
  pub fn with_capacity(byte_cap: usize, row_cap: usize, index_cap: usize) -> Self {
    Self {
      commit_ts: CommitTs::from_part(0, 0),
      next_cursor: CdcCursor::ZERO,
      has_more: false,
      arena: Vec::with_capacity(byte_cap),
      row_span_li: Vec::with_capacity(row_cap),
      index_span_li: Vec::with_capacity(index_cap),
    }
  }

  /// Clears all buffered events while retaining allocated capacities.
  #[inline]
  pub fn clear(&mut self) {
    self.commit_ts = CommitTs::from_part(0, 0);
    self.next_cursor = CdcCursor::ZERO;
    self.has_more = false;
    self.arena.clear();
    self.row_span_li.clear();
    self.index_span_li.clear();
  }

  /// Highest commit timestamp recorded in this buffer.
  #[inline]
  pub const fn commit_ts(&self) -> CommitTs {
    self.commit_ts
  }

  /// Updates the highest commit timestamp recorded in this buffer.
  #[inline]
  pub fn set_commit_ts(&mut self, ts: CommitTs) {
    self.commit_ts = ts;
  }

  /// Exclusive resume cursor recorded by the last [`crate::RelCdc::poll_into`] call.
  #[inline]
  pub const fn next_cursor(&self) -> CdcCursor {
    self.next_cursor
  }

  /// Updates the resume cursor recorded in this buffer.
  #[inline]
  pub fn set_next_cursor(&mut self, cursor: CdcCursor) {
    self.next_cursor = cursor;
  }

  /// Whether the backend reported additional CDC events beyond [`Self::next_cursor`].
  #[inline]
  pub const fn has_more(&self) -> bool {
    self.has_more
  }

  /// Updates whether additional backend CDC events remain beyond [`Self::next_cursor`].
  #[inline]
  pub fn set_has_more(&mut self, has_more: bool) {
    self.has_more = has_more;
  }

  /// Number of row change events.
  #[inline]
  pub fn row_len(&self) -> usize {
    self.row_span_li.len()
  }

  /// Number of index change events.
  #[inline]
  pub fn index_len(&self) -> usize {
    self.index_span_li.len()
  }

  /// Total number of buffered row and index events.
  #[inline]
  pub fn len(&self) -> usize {
    self.row_span_li.len().saturating_add(self.index_span_li.len())
  }

  /// Whether no events are buffered.
  #[inline]
  pub fn is_empty(&self) -> bool {
    self.row_span_li.is_empty() && self.index_span_li.is_empty()
  }

  /// Retained capacities `(arena_byte_cap, row_span_cap, index_span_cap)`.
  #[inline]
  pub fn capacity(&self) -> (usize, usize, usize) {
    (
      self.arena.capacity(),
      self.row_span_li.capacity(),
      self.index_span_li.capacity(),
    )
  }

  /// Computes `(offset, len)` spans and total byte addition for `seg_len_li` from `base`.
  ///
  /// Performs pure bounds arithmetic without mutating any arena.
  pub fn plan_spans<const N: usize>(
    base: usize,
    seg_len_li: [usize; N],
  ) -> RelResult<CdcSpanPlan<N>> {
    let mut cursor = u32::try_from(base)
      .map_err(|_| RelErr::Internal("cdc arena offset overflow".into()))?;
    let mut span_li = [(0u32, 0u32); N];
    let mut add_byte = 0usize;
    for (slot, seg_len) in span_li.iter_mut().zip(seg_len_li) {
      let len = u32::try_from(seg_len)
        .map_err(|_| RelErr::Internal("cdc arena length overflow".into()))?;
      let next = cursor
        .checked_add(len)
        .ok_or_else(|| RelErr::Internal("cdc arena offset overflow".into()))?;
      *slot = (cursor, len);
      cursor = next;
      add_byte += len as usize;
    }
    Ok(CdcSpanPlan { span_li, add_byte })
  }

  /// Appends a row put mutation into the arena without mutating `self` on failure.
  pub fn push_row_put(
    &mut self,
    table: TableId,
    shard: &[u8],
    handle: &[u8],
    val: &[u8],
  ) -> RelResult<()> {
    let plan = Self::plan_spans(self.arena.len(), [shard.len(), handle.len(), val.len()])?;
    let [(shard_off, shard_len), (handle_off, handle_len), (val_off, val_len)] = plan.span_li;
    self.arena.reserve(plan.add_byte);
    self.arena.extend_from_slice(shard);
    self.arena.extend_from_slice(handle);
    self.arena.extend_from_slice(val);
    self.row_span_li.push(RowChangeSpan {
      table,
      shard_off,
      shard_len,
      handle_off,
      handle_len,
      val_off,
      val_len,
      is_put: true,
    });
    Ok(())
  }

  /// Appends a row delete mutation into the arena without mutating `self` on failure.
  pub fn push_row_delete(&mut self, table: TableId, shard: &[u8], handle: &[u8]) -> RelResult<()> {
    let plan = Self::plan_spans(self.arena.len(), [shard.len(), handle.len()])?;
    let [(shard_off, shard_len), (handle_off, handle_len)] = plan.span_li;
    self.arena.reserve(plan.add_byte);
    self.arena.extend_from_slice(shard);
    self.arena.extend_from_slice(handle);
    self.row_span_li.push(RowChangeSpan {
      table,
      shard_off,
      shard_len,
      handle_off,
      handle_len,
      val_off: 0,
      val_len: 0,
      is_put: false,
    });
    Ok(())
  }

  /// Appends an index put mutation into the arena without mutating `self` on failure.
  pub fn push_index_put(
    &mut self,
    table: TableId,
    index: IndexId,
    key: &[u8],
    handle: &[u8],
    val: &[u8],
  ) -> RelResult<()> {
    let plan = Self::plan_spans(self.arena.len(), [key.len(), handle.len(), val.len()])?;
    let [(key_off, key_len), (handle_off, handle_len), (val_off, val_len)] = plan.span_li;
    self.arena.reserve(plan.add_byte);
    self.arena.extend_from_slice(key);
    self.arena.extend_from_slice(handle);
    self.arena.extend_from_slice(val);
    self.index_span_li.push(IndexChangeSpan {
      table,
      index,
      key_off,
      key_len,
      handle_off,
      handle_len,
      val_off,
      val_len,
      is_put: true,
    });
    Ok(())
  }

  /// Appends an index delete mutation into the arena without mutating `self` on failure.
  pub fn push_index_delete(
    &mut self,
    table: TableId,
    index: IndexId,
    key: &[u8],
    handle: &[u8],
  ) -> RelResult<()> {
    let plan = Self::plan_spans(self.arena.len(), [key.len(), handle.len()])?;
    let [(key_off, key_len), (handle_off, handle_len)] = plan.span_li;
    self.arena.reserve(plan.add_byte);
    self.arena.extend_from_slice(key);
    self.arena.extend_from_slice(handle);
    self.index_span_li.push(IndexChangeSpan {
      table,
      index,
      key_off,
      key_len,
      handle_off,
      handle_len,
      val_off: 0,
      val_len: 0,
      is_put: false,
    });
    Ok(())
  }

  /// Iterates zero-copy row change views borrowed from this arena.
  #[inline]
  pub fn row_iter(&self) -> impl Iterator<Item = RowChange<'_>> {
    let arena = self.arena.as_slice();
    self.row_span_li.iter().copied().map(move |span| {
      let shard = read_span(arena, span.shard_off, span.shard_len);
      let handle = read_span(arena, span.handle_off, span.handle_len);
      let op = if span.is_put {
        RowOp::Put(read_span(arena, span.val_off, span.val_len))
      } else {
        RowOp::Delete
      };
      RowChange {
        table: span.table,
        shard,
        handle,
        op,
      }
    })
  }

  /// Iterates zero-copy index change views borrowed from this arena.
  #[inline]
  pub fn index_iter(&self) -> impl Iterator<Item = IndexChange<'_>> {
    let arena = self.arena.as_slice();
    self.index_span_li.iter().copied().map(move |span| {
      let key = read_span(arena, span.key_off, span.key_len);
      let handle = read_span(arena, span.handle_off, span.handle_len);
      let op = if span.is_put {
        RowOp::Put(read_span(arena, span.val_off, span.val_len))
      } else {
        RowOp::Delete
      };
      IndexChange {
        table: span.table,
        index: span.index,
        key,
        handle,
        op,
      }
    })
  }

  /// Materializes a borrowed [`CdcBatch`] view backed by this arena.
  pub fn as_batch(&self) -> CdcBatch<'_> {
    CdcBatch {
      commit_ts: self.commit_ts,
      next_cursor: self.next_cursor,
      has_more: self.has_more,
      row_li: self.row_iter().collect(),
      index_li: self.index_iter().collect(),
    }
  }
}

#[inline]
fn read_span(arena: &[u8], off: u32, len: u32) -> &[u8] {
  let start = off as usize;
  let end = start + len as usize;
  &arena[start..end]
}
