//! Coprocessor batch supporting both compact columnar storage and row-major flat views.

use core::{
  cell::OnceCell,
  mem::{size_of, take},
};

use anydb_base::SqlDecimal;
use anydb_kv_proto::coprocessor;
use hipstr::{LocalHipByt, LocalHipStr};

use super::{CoprCacheStat, columnar::CoprColumnChunk};
use crate::{
  error::{KvError, KvResult},
  usage::RpcUsage,
};

mod col;

/// One typed value produced or consumed by the mock coprocessor.
#[derive(Debug, Clone, PartialEq)]
pub enum CoprValue {
  /// SQL `NULL`.
  Null,
  /// Signed integer.
  Int(i64),
  /// Unsigned 64-bit integer.
  Uint(u64),
  /// Floating point number.
  Float(f64),
  /// Binary byte array (`bytea`).
  Bytea(LocalHipByt<'static>),
  /// UTF-8 text.
  Text(LocalHipStr<'static>),
  /// `VectorFloat32` elements.
  Vector(Vec<f32>),
  /// Decoded `numeric` value.
  Decimal(SqlDecimal),
}

/// One borrowed row view of a [`CoprBatch`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct CoprRowRef<'a> {
  /// Row handle bytes.
  pub handle: &'a [u8],
  /// Column values in projection order.
  pub col_li: &'a [CoprValue],
}

/// Result of one coprocessor execution.
///
/// Production `TypeChunk` responses decode directly into `col_chunk` (compact
/// columnar buffers with zero per-cell enum boxing and zero row/column
/// transpose). Callers that explicitly build rows or invoke the legacy
/// row-major helpers (`push_row`, `row`, `row_li_iter`) continue to work:
/// row-major batches live in `value_li`, while columnar batches materialize
/// into the single-core lazy `row_cache` only if a legacy row view is requested.
#[derive(Debug, Clone, Default)]
pub struct CoprBatch {
  /// Output column count shared by every row.
  pub col_cnt: usize,
  /// Row-major column values, `col_cnt` entries per row (legacy/row-major path).
  pub value_li: Vec<CoprValue>,
  /// Concatenated row handles.
  pub handle_buf: Vec<u8>,
  /// Start offset of every row handle plus one trailing sentinel.
  pub handle_off: Vec<u32>,
  /// Raw response payloads retained for non-DAG calls (`REQ_TYPE_ANALYZE`).
  pub raw_li: Vec<Vec<u8>>,
  /// Number of regions the request was split across.
  pub region_cnt: usize,
  /// Whether any part was served from the TiKV coprocessor cache.
  pub is_cache_hit: bool,
  /// Highest coprocessor cache version returned by TiKV.
  pub cache_last_version: u64,
  /// Page size attached to the request.
  pub paging_size: u64,
  /// TiKV slow score reported by the response, one when healthy.
  pub slow_score: i32,
  /// Round-trip time measured from the response details, in microseconds.
  pub rtt_us: u64,
  /// Billing counters folded from every response of this batch.
  pub usage: RpcUsage,
  /// Remaining range the next single-page request must cover.
  pub next_range: Option<coprocessor::KeyRange>,
  /// Client-side coprocessor cache counters of this batch.
  pub cache_stat: CoprCacheStat,
  /// Compact columnar storage decoded straight from TiKV `TypeChunk` blocks.
  #[doc(hidden)]
  pub col_chunk: Option<CoprColumnChunk>,
  /// Single-core lazy row-major cache materialized only for `row()` / `row_li_iter()`.
  #[doc(hidden)]
  pub row_cache: OnceCell<Vec<CoprValue>>,
}

impl PartialEq for CoprBatch {
  fn eq(&self, other: &Self) -> bool {
    self.col_cnt == other.col_cnt
      && self.value_li == other.value_li
      && self.handle_buf == other.handle_buf
      && self.handle_off == other.handle_off
      && self.raw_li == other.raw_li
      && self.region_cnt == other.region_cnt
      && self.is_cache_hit == other.is_cache_hit
      && self.cache_last_version == other.cache_last_version
      && self.paging_size == other.paging_size
      && self.slow_score == other.slow_score
      && self.rtt_us == other.rtt_us
      && self.usage == other.usage
      && self.next_range == other.next_range
      && self.cache_stat == other.cache_stat
      && self.col_chunk == other.col_chunk
  }
}

impl CoprBatch {
  /// Builds an empty batch with a fixed output width.
  #[inline]
  pub fn with_col_cnt(col_cnt: usize) -> Self {
    Self {
      col_cnt,
      ..Self::default()
    }
  }

  /// Number of rows in this batch.
  #[inline]
  pub fn row_cnt(&self) -> usize {
    if let Some(chunk) = self.col_chunk.as_ref() {
      chunk.row_cnt()
    } else {
      self.handle_off.len().saturating_sub(1)
    }
  }

  /// Handle of one row.
  #[inline]
  pub fn handle_at(&self, index: usize) -> Option<&[u8]> {
    if self.handle_off.is_empty() {
      return (index < self.row_cnt()).then_some(&[][..]);
    }
    let start = usize::try_from(*self.handle_off.get(index)?).ok()?;
    let end = usize::try_from(*self.handle_off.get(index.checked_add(1)?)?).ok()?;
    self.handle_buf.get(start..end)
  }

  /// Borrowed view of one row.
  pub fn row(&self, index: usize) -> Option<CoprRowRef<'_>> {
    let handle = self.handle_at(index)?;
    let start = index.checked_mul(self.col_cnt)?;
    let end = start.checked_add(self.col_cnt)?;
    let values = if let Some(chunk) = self.col_chunk.as_ref() {
      self.row_cache.get_or_init(|| chunk.materialize_row_major())
    } else {
      &self.value_li
    };
    let col_li = values.get(start..end)?;
    Some(CoprRowRef { handle, col_li })
  }

  /// Iterates every row in storage order.
  pub fn row_li_iter(&self) -> impl Iterator<Item = CoprRowRef<'_>> + '_ {
    (0..self.row_cnt()).filter_map(|index| self.row(index))
  }

  /// Reserves room for `row_cnt` rows and `handle_byte_cnt` handle bytes.
  #[inline]
  pub fn reserve_row_li(&mut self, row_cnt: usize, handle_byte_cnt: usize) {
    self.value_li.reserve(row_cnt.saturating_mul(self.col_cnt));
    self.handle_buf.reserve(handle_byte_cnt);
    // The first row also pushes the leading zero sentinel.
    self
      .handle_off
      .reserve(if self.handle_off.is_empty() && row_cnt > 0 {
        row_cnt.saturating_add(1)
      } else {
        row_cnt
      });
  }

  /// Declares the output width of a batch that does not hold rows with a
  /// conflicting width.
  pub fn set_col_cnt(&mut self, col_cnt: usize) -> KvResult<()> {
    if self.col_cnt != col_cnt && (self.col_cnt != 0 || self.row_cnt() != 0) {
      return Err(KvError::Coprocessor(
        "batch column count does not match the output schema",
      ));
    }
    self.col_cnt = col_cnt;
    Ok(())
  }

  /// Checks that the flat layout is self-consistent.
  pub fn check_layout(&self) -> KvResult<()> {
    let row_cnt = self.row_cnt();
    if let Some(first) = self.handle_off.first()
      && *first != 0
    {
      return Err(KvError::Coprocessor(
        "batch handle offsets must start at zero",
      ));
    }
    if self.handle_off.windows(2).any(|pair| pair[0] > pair[1]) {
      return Err(KvError::Coprocessor(
        "batch handle offsets must be non-decreasing",
      ));
    }
    if let Some(chunk) = self.col_chunk.as_ref() {
      if chunk.col_cnt() != self.col_cnt && (chunk.col_cnt() != 0 || row_cnt != 0) {
        return Err(KvError::Coprocessor(
          "batch column count does not match the columnar chunk",
        ));
      }
      if !self.handle_off.is_empty() && self.handle_off.len() != row_cnt.saturating_add(1) {
        return Err(KvError::Coprocessor(
          "batch handle offsets do not match the columnar row count",
        ));
      }
      if let Some(last) = self.handle_off.last()
        && usize::try_from(*last).ok() != Some(self.handle_buf.len())
      {
        return Err(KvError::Coprocessor(
          "batch handle offsets do not cover the handle buffer",
        ));
      }
      return Ok(());
    }
    if self.handle_off.is_empty() && (!self.value_li.is_empty() || !self.handle_buf.is_empty()) {
      return Err(KvError::Coprocessor(
        "batch rows are missing their handle offsets",
      ));
    }
    if row_cnt.saturating_mul(self.col_cnt) != self.value_li.len() {
      return Err(KvError::Coprocessor(
        "batch value count does not match the column count",
      ));
    }
    if let Some(last) = self.handle_off.last()
      && usize::try_from(*last).ok() != Some(self.handle_buf.len())
    {
      return Err(KvError::Coprocessor(
        "batch handle offsets do not cover the handle buffer",
      ));
    }
    Ok(())
  }

  /// Appends one row from a borrowed handle and its column values.
  pub fn push_row(
    &mut self,
    handle: &[u8],
    col_li: impl IntoIterator<Item = CoprValue>,
  ) -> KvResult<()> {
    self.ensure_row_major()?;
    let before = self.value_li.len();
    self.value_li.extend(col_li);
    let width = self.value_li.len() - before;
    let end = match self.handle_end(handle.len()) {
      Ok(end) => end,
      Err(err) => {
        self.value_li.truncate(before);
        return Err(err);
      }
    };
    if let Err(err) = self.accept_width(width) {
      self.value_li.truncate(before);
      return Err(err);
    }
    if self.handle_off.is_empty() {
      self.handle_off.push(0);
    }
    self.handle_buf.extend_from_slice(handle);
    self.handle_off.push(end);
    Ok(())
  }

  /// Appends one owned row.
  #[inline]
  pub fn push_row_owned(&mut self, handle: Vec<u8>, col_li: Vec<CoprValue>) -> KvResult<()> {
    self.ensure_row_major()?;
    let width = col_li.len();
    let end = self.handle_end(handle.len())?;
    self.accept_width(width)?;
    if self.handle_off.is_empty() {
      self.handle_off.push(0);
    }
    self.value_li.extend(col_li);
    self.handle_buf.extend_from_slice(&handle);
    self.handle_off.push(end);
    Ok(())
  }

  /// Appends every row of another batch in O(1) for the first non-empty batch.
  pub fn append(&mut self, mut batch: Self) -> KvResult<()> {
    if batch.row_cnt() == 0 {
      if self.row_cnt() == 0 && self.col_cnt == 0 {
        self.col_cnt = batch.col_cnt;
      }
      return Ok(());
    }
    batch.check_layout()?;
    if self.row_cnt() == 0 {
      if self.col_cnt != 0 && self.col_cnt != batch.col_cnt {
        return Err(KvError::Coprocessor(
          "appended batch has a different column count",
        ));
      }
      self.col_cnt = batch.col_cnt;
      self.value_li = batch.value_li;
      self.handle_buf = batch.handle_buf;
      self.handle_off = batch.handle_off;
      self.col_chunk = batch.col_chunk;
      self.row_cache.take();
      return Ok(());
    }
    if batch.col_cnt != self.col_cnt {
      return Err(KvError::Coprocessor(
        "appended batch has a different column count",
      ));
    }
    if self.col_chunk.is_some()
      && let Some(other_chunk) = batch.col_chunk.take()
    {
      let left_rows = self.row_cnt();
      let right_rows = other_chunk.row_cnt();
      if !self.handle_off.is_empty() || !batch.handle_off.is_empty() {
        self.merge_handles_for_append(
          left_rows,
          right_rows,
          &batch.handle_buf,
          &batch.handle_off,
        )?;
      }
      if let Some(dst) = self.col_chunk.as_mut() {
        dst.append(other_chunk)?;
      }
      self.row_cache.take();
      return Ok(());
    }
    self.ensure_row_major()?;
    batch.ensure_row_major()?;
    let base = u32::try_from(self.handle_buf.len())
      .map_err(|_| KvError::Coprocessor("batch handle buffer exceeds u32::MAX"))?;
    let total = self
      .handle_buf
      .len()
      .checked_add(batch.handle_buf.len())
      .ok_or(KvError::Coprocessor("batch handle buffer overflow"))?;
    u32::try_from(total)
      .map_err(|_| KvError::Coprocessor("batch handle buffer exceeds u32::MAX"))?;
    if batch
      .handle_off
      .iter()
      .skip(1)
      .any(|offset| offset.checked_add(base).is_none())
    {
      return Err(KvError::Coprocessor("batch handle offset overflow"));
    }
    self.value_li.extend(batch.value_li);
    self.handle_buf.extend_from_slice(&batch.handle_buf);
    self
      .handle_off
      .reserve(batch.handle_off.len().saturating_sub(1));
    for offset in batch.handle_off.iter().skip(1) {
      self.handle_off.push(offset.saturating_add(base));
    }
    Ok(())
  }

  /// Merges rows plus every response-level counter of another batch.
  pub fn merge(&mut self, batch: Self) -> KvResult<()> {
    let Self {
      col_cnt,
      value_li,
      handle_buf,
      handle_off,
      raw_li,
      region_cnt: _,
      is_cache_hit,
      cache_last_version,
      paging_size: _,
      slow_score,
      rtt_us,
      usage,
      next_range,
      cache_stat,
      col_chunk,
      row_cache: _,
    } = batch;
    self.append(Self {
      col_cnt,
      value_li,
      handle_buf,
      handle_off,
      col_chunk,
      ..Self::default()
    })?;
    self.raw_li.extend(raw_li);
    self.is_cache_hit |= is_cache_hit;
    self.cache_last_version = self.cache_last_version.max(cache_last_version);
    self.slow_score = self.slow_score.max(slow_score);
    self.rtt_us = self.rtt_us.max(rtt_us);
    self.usage.add(usage);
    self.cache_stat.add(cache_stat);
    if next_range.is_some() {
      self.next_range = next_range;
    }
    Ok(())
  }

  /// Estimated bytes retained by rows, handles and raw payloads.
  ///
  /// Columnar batches report the compact column buffer footprint rather than
  /// the 32-byte-per-cell `CoprValue` representation. An empty page still
  /// consumes a deterministic prefetch budget unit (`size_of::<Self>()`).
  pub fn retained_byte(&self) -> usize {
    let data_byte = if let Some(chunk) = self.col_chunk.as_ref() {
      chunk.retained_byte()
    } else {
      self.value_li.iter().fold(0_usize, |acc, value| {
        acc
          .saturating_add(size_of::<CoprValue>())
          .saturating_add(value.heap_byte())
      })
    };
    let raw_byte = self
      .raw_li
      .iter()
      .fold(0_usize, |acc, raw| acc.saturating_add(raw.len()));
    size_of::<Self>()
      .saturating_add(self.handle_buf.len())
      .saturating_add(self.handle_off.len().saturating_mul(size_of::<u32>()))
      .saturating_add(raw_byte)
      .saturating_add(data_byte)
  }

  /// Truncates the batch to the first `len` rows.
  pub fn truncate_row_li(&mut self, len: usize) {
    if len >= self.row_cnt() {
      return;
    }
    self.row_cache.take();
    if let Some(chunk) = self.col_chunk.as_mut() {
      chunk.truncate(len);
      if !self.handle_off.is_empty() {
        let handle_end = self
          .handle_off
          .get(len)
          .copied()
          .and_then(|off| usize::try_from(off).ok())
          .unwrap_or(self.handle_buf.len());
        self.handle_off.truncate(len.saturating_add(1));
        self.handle_buf.truncate(handle_end);
        if len == 0 {
          self.handle_off.clear();
        }
      }
      return;
    }
    let handle_end = usize::try_from(self.handle_off[len]).unwrap_or(self.handle_buf.len());
    self.handle_off.truncate(len + 1);
    self.handle_buf.truncate(handle_end);
    self.value_li.truncate(len.saturating_mul(self.col_cnt));
    if len == 0 {
      self.handle_off.clear();
    }
  }

  /// Drops the first `len` rows.
  pub fn drain_prefix_row_li(&mut self, len: usize) {
    if len == 0 {
      return;
    }
    self.row_cache.take();
    if let Some(chunk) = self.col_chunk.as_mut() {
      let old_rows = chunk.row_cnt();
      if len >= old_rows {
        chunk.drain_prefix(old_rows);
        self.handle_buf.clear();
        self.handle_off.clear();
        return;
      }
      chunk.drain_prefix(len);
      if !self.handle_off.is_empty() {
        let handle_start = self
          .handle_off
          .get(len)
          .copied()
          .and_then(|off| usize::try_from(off).ok())
          .unwrap_or(self.handle_buf.len());
        self.handle_buf.drain(..handle_start);
        let base = self.handle_off.get(len).copied().unwrap_or(0);
        self.handle_off.drain(..len);
        for offset in &mut self.handle_off {
          *offset = offset.saturating_sub(base);
        }
      }
      return;
    }
    if len >= self.row_cnt() {
      self.value_li.clear();
      self.handle_buf.clear();
      self.handle_off.clear();
      return;
    }
    let handle_start = usize::try_from(self.handle_off[len]).unwrap_or(self.handle_buf.len());
    self.handle_buf.drain(..handle_start);
    self
      .value_li
      .drain(..len.saturating_mul(self.col_cnt).min(self.value_li.len()));
    let base = self.handle_off[len];
    self.handle_off.drain(..len);
    for offset in &mut self.handle_off {
      *offset = offset.saturating_sub(base);
    }
  }

  /// Retains the rows accepted by `keep` by compacting the flat buffers in
  /// place.
  pub fn retain_row_li(&mut self, keep: impl FnMut(CoprRowRef<'_>) -> bool) -> KvResult<()> {
    self.ensure_row_major()?;
    self.check_layout()?;
    let row_cnt = self.row_cnt();
    if row_cnt == 0 {
      return Ok(());
    }
    let mut keep_li = Vec::with_capacity(row_cnt);
    keep_li.extend(self.row_li_iter().map(keep));
    let kept_cnt = keep_li.iter().filter(|keep| **keep).count();
    if kept_cnt == row_cnt {
      return Ok(());
    }
    if kept_cnt == 0 {
      // Match `truncate_row_li(0)` byte for byte: no sentinel remains.
      self.value_li.clear();
      self.handle_buf.clear();
      self.handle_off.clear();
      return Ok(());
    }
    let col_cnt = self.col_cnt;
    let mut value_pos = 0;
    let mut handle_pos = 0;
    let mut row_pos = 0;
    for (index, keep) in keep_li.iter().copied().enumerate() {
      if !keep {
        continue;
      }
      let start = self.handle_off[index] as usize;
      let end = self.handle_off[index + 1] as usize;
      let src = index * col_cnt;
      for col in 0..col_cnt {
        self.value_li.swap(value_pos, src + col);
        value_pos += 1;
      }
      self.handle_buf.copy_within(start..end, handle_pos);
      handle_pos += end - start;
      row_pos += 1;
      // Reading and writing the same slot is safe because the write cursor
      // never overtakes the row cursor.
      self.handle_off[row_pos] = u32::try_from(handle_pos)
        .map_err(|_| KvError::Coprocessor("batch handle buffer exceeds u32::MAX"))?;
    }
    self.value_li.truncate(value_pos);
    self.handle_buf.truncate(handle_pos);
    self.handle_off.truncate(row_pos + 1);
    Ok(())
  }

  /// Reverses the row order by swapping values and rebuilding handles.
  pub fn reverse_row_li(&mut self) -> KvResult<()> {
    self.check_layout()?;
    let row_cnt = self.row_cnt();
    if row_cnt < 2 {
      return Ok(());
    }
    self.row_cache.take();
    if let Some(chunk) = self.col_chunk.as_mut() {
      chunk.reverse()?;
      if !self.handle_off.is_empty() {
        self.reverse_handles(row_cnt)?;
      }
      return Ok(());
    }
    let col_cnt = self.col_cnt;
    for left in 0..row_cnt / 2 {
      let right = row_cnt - 1 - left;
      for col in 0..col_cnt {
        self
          .value_li
          .swap(left * col_cnt + col, right * col_cnt + col);
      }
    }
    self.reverse_handles(row_cnt)
  }

  /// Rebuilds `handle_buf` and `handle_off` in reversed row order.
  fn reverse_handles(&mut self, row_cnt: usize) -> KvResult<()> {
    let handle_buf = take(&mut self.handle_buf);
    let handle_off = take(&mut self.handle_off);
    self.handle_buf.reserve(handle_buf.len());
    self.handle_off = Vec::with_capacity(handle_off.len());
    self.handle_off.push(0);
    for index in (0..row_cnt).rev() {
      let start = usize::try_from(*handle_off.get(index).unwrap_or(&0)).unwrap_or(0);
      let end = usize::try_from(*handle_off.get(index.saturating_add(1)).unwrap_or(&0))
        .unwrap_or(start);
      if let Some(slice) = handle_buf.get(start..end) {
        self.handle_buf.extend_from_slice(slice);
      }
      self.handle_off.push(self.handle_end(0)?);
    }
    Ok(())
  }

  /// Width of the row being appended, rejecting a mixed-width batch.
  fn accept_width(&mut self, width: usize) -> KvResult<()> {
    if self.col_cnt == 0 && self.row_cnt() == 0 {
      self.col_cnt = width;
      return Ok(());
    }
    if width == self.col_cnt {
      return Ok(());
    }
    Err(KvError::Coprocessor(
      "row width does not match the batch column count",
    ))
  }

  /// End offset of one appended handle, rejecting a buffer past `u32::MAX`.
  fn handle_end(&self, handle_len: usize) -> KvResult<u32> {
    let total = self
      .handle_buf
      .len()
      .checked_add(handle_len)
      .ok_or(KvError::Coprocessor("batch handle buffer overflow"))?;
    u32::try_from(total).map_err(|_| KvError::Coprocessor("batch handle buffer exceeds u32::MAX"))
  }
}

impl CoprValue {
  /// Heap bytes owned by this value outside its inline enum storage.
  fn heap_byte(&self) -> usize {
    match self {
      Self::Bytea(raw) => raw.len(),
      Self::Text(text) => text.len(),
      Self::Vector(item_li) => item_li.len().saturating_mul(size_of::<f32>()),
      Self::Decimal(decimal) => size_of_val(decimal),
      Self::Null | Self::Int(_) | Self::Uint(_) | Self::Float(_) => 0,
    }
  }

  /// Interprets the value as an integer.
  pub fn as_i64(&self) -> Option<i64> {
    match self {
      Self::Int(value) => Some(*value),
      Self::Uint(value) => i64::try_from(*value).ok(),
      Self::Float(value) => Some(*value as i64),
      Self::Null | Self::Bytea(_) | Self::Text(_) | Self::Vector(_) | Self::Decimal(_) => None,
    }
  }

  /// Interprets the value as a float.
  pub fn as_f64(&self) -> Option<f64> {
    match self {
      Self::Int(value) => Some(*value as f64),
      Self::Uint(value) => Some(*value as f64),
      Self::Float(value) => Some(*value),
      Self::Null | Self::Bytea(_) | Self::Text(_) | Self::Vector(_) | Self::Decimal(_) => None,
    }
  }

  /// Whether the value is a boolean truth.
  pub fn is_true(&self) -> bool {
    match self {
      Self::Int(value) => *value != 0,
      Self::Uint(value) => *value != 0,
      Self::Float(value) => *value != 0.0,
      Self::Null | Self::Bytea(_) | Self::Text(_) | Self::Vector(_) | Self::Decimal(_) => false,
    }
  }
}
