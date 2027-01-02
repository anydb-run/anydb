//! Scrollable cursor backing buffer, spill segment encoding/decoding, and range arithmetic.

use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;
use anydb_trigger::{HostFailure, SpillHandle, TransitionSpill};

use super::FetchDir;
use crate::{sql::*, tier2::HioSpill};

/// Header size of one sealed flat scroll segment (`row_cnt`, `span_cnt`, `buf_len`).
const SCROLL_SEG_HEADER_BYTES: usize = 12;

/// Contiguous flat segment store and `HioSpill` backing for `SCROLL` cursors.
pub(in crate::sql) struct CursorScrollState {
  /// Disk-backed spill device activated once buffered segments exceed `work_mem`.
  pub(super) spill: HioSpill,
  /// Resident tail byte budget before sealing a segment to `spill`.
  work_mem: usize,
  /// Sealed spill segments `(start_row, row_cnt, handle)`.
  pub(super) seg_li: Vec<(usize, usize, SpillHandle)>,
  /// First row index held in `tail_buf` / `tail_span_li`.
  pub(super) tail_start_row: usize,
  /// Number of rows currently held in the resident tail.
  pub(super) tail_row_cnt: usize,
  /// Resident contiguous non-null cell bytes.
  pub(super) tail_buf: Vec<u8>,
  /// Resident cell `(offset, len)` spans (`FLAT_NULL_START` for NULL).
  pub(super) tail_span_li: Vec<(u32, u32)>,
}

impl CursorScrollState {
  /// Allocates a new scroll buffer bounded by `work_mem` for `tenant_id`.
  pub(super) fn new(work_mem: usize, tenant_id: u64) -> Self {
    Self {
      spill: HioSpill::default().with_tenant_id(tenant_id),
      work_mem: work_mem.max(1),
      seg_li: Vec::new(),
      tail_start_row: 0,
      tail_row_cnt: 0,
      tail_buf: Vec::new(),
      tail_span_li: Vec::new(),
    }
  }

  /// Current resident byte footprint of the unspilled tail.
  fn tail_bytes(&self) -> usize {
    self.tail_buf.len().saturating_add(
      self
        .tail_span_li
        .len()
        .saturating_mul(size_of::<(u32, u32)>()),
    )
  }

  /// Seals the resident tail into `HioSpill` when non-empty.
  async fn seal_tail(&mut self) -> PgResult<()> {
    if self.tail_row_cnt == 0 {
      return Ok(());
    }
    let row_cnt = u32::try_from(self.tail_row_cnt)
      .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor segment row count overflow"))?;
    let span_cnt = u32::try_from(self.tail_span_li.len()).map_err(|_| {
      pg_error(
        SQLSTATE_INTERNAL_ERROR,
        "cursor segment span count overflow",
      )
    })?;
    let buf_len = u32::try_from(self.tail_buf.len())
      .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor segment buffer overflow"))?;
    let total_bytes = SCROLL_SEG_HEADER_BYTES
      .saturating_add(self.tail_span_li.len().saturating_mul(8))
      .saturating_add(self.tail_buf.len());
    let mut raw = Vec::with_capacity(total_bytes);
    raw.extend_from_slice(&row_cnt.to_le_bytes());
    raw.extend_from_slice(&span_cnt.to_le_bytes());
    raw.extend_from_slice(&buf_len.to_le_bytes());
    for &(pos, len) in &self.tail_span_li {
      raw.extend_from_slice(&pos.to_le_bytes());
      raw.extend_from_slice(&len.to_le_bytes());
    }
    raw.extend_from_slice(&self.tail_buf);
    let handle = self
      .spill
      .write(raw)
      .await
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    let start_row = self.tail_start_row;
    let sealed_rows = self.tail_row_cnt;
    self.seg_li.push((start_row, sealed_rows, handle));
    self.tail_start_row = start_row.saturating_add(sealed_rows);
    self.tail_row_cnt = 0;
    output::shrink_flat_buf(&mut self.tail_buf);
    output::shrink_flat_span_li(&mut self.tail_span_li);
    Ok(())
  }

  /// Appends one flat output batch from `output`, spilling sealed segments as needed.
  pub(super) async fn append_batch<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    &mut self,
    output: &OutputPlane<B, P>,
    pulled_rows: usize,
  ) -> PgResult<()> {
    if pulled_rows == 0 {
      return Ok(());
    }
    let batch_bytes = output.out_flat_buf.len().saturating_add(
      output
        .out_flat_span_li
        .len()
        .saturating_mul(size_of::<(u32, u32)>()),
    );
    if self.tail_row_cnt > 0 && self.tail_bytes().saturating_add(batch_bytes) > self.work_mem {
      self.seal_tail().await?;
    }
    let base = u32::try_from(self.tail_buf.len())
      .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor buffer offset overflow"))?;
    self.tail_buf.extend_from_slice(&output.out_flat_buf);
    self.tail_span_li.reserve(output.out_flat_span_li.len());
    for &(pos, len) in &output.out_flat_span_li {
      if pos == FLAT_NULL_START {
        self.tail_span_li.push((FLAT_NULL_START, 0));
      } else {
        let rebased = base
          .checked_add(pos)
          .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor span offset overflow"))?;
        self.tail_span_li.push((rebased, len));
      }
    }
    self.tail_row_cnt = self.tail_row_cnt.saturating_add(pulled_rows);
    if self.tail_bytes() >= self.work_mem {
      self.seal_tail().await?;
    }
    Ok(())
  }
}

/// Reads one little-endian `u32` at `off` from a scroll segment buffer.
fn read_u32_le(raw: &[u8], off: usize) -> PgResult<u32> {
  let end = off
    .checked_add(4)
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "corrupt cursor scroll segment"))?;
  let bytes: [u8; 4] = raw
    .get(off..end)
    .and_then(|slice| slice.try_into().ok())
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "corrupt cursor scroll segment"))?;
  Ok(u32::from_le_bytes(bytes))
}

pub(super) type ScrollSegView<'a> = (Vec<(u32, u32)>, &'a [u8]);

/// Decodes and validates one spilled scroll segment against its expected row and column counts.
pub(super) fn decode_scroll_segment(
  raw: &[u8],
  expected_rows: usize,
  col_cnt: usize,
) -> PgResult<ScrollSegView<'_>> {
  if raw.len() < SCROLL_SEG_HEADER_BYTES {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "corrupt cursor scroll segment header",
    ));
  }
  let row_cnt = read_u32_le(raw, 0)? as usize;
  let span_cnt = read_u32_le(raw, 4)? as usize;
  let buf_len = read_u32_le(raw, 8)? as usize;
  if row_cnt != expected_rows {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "corrupt cursor scroll segment row count",
    ));
  }
  let expected_spans = expected_rows.checked_mul(col_cnt).ok_or_else(|| {
    pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "cursor segment span count overflow",
    )
  })?;
  if span_cnt != expected_spans {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "corrupt cursor scroll segment span count",
    ));
  }
  let span_bytes = span_cnt
    .checked_mul(8)
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor segment size overflow"))?;
  let buf_start = SCROLL_SEG_HEADER_BYTES
    .checked_add(span_bytes)
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor segment offset overflow"))?;
  let buf_end = buf_start
    .checked_add(buf_len)
    .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor segment offset overflow"))?;
  if buf_end != raw.len() {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "corrupt cursor scroll segment payload",
    ));
  }
  let buf = raw.get(buf_start..buf_end).ok_or_else(|| {
    pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "corrupt cursor scroll segment payload",
    )
  })?;
  let mut span_li = Vec::with_capacity(span_cnt);
  for i in 0..span_cnt {
    let off = SCROLL_SEG_HEADER_BYTES + i * 8;
    span_li.push((read_u32_le(raw, off)?, read_u32_le(raw, off + 4)?));
  }
  Ok((span_li, buf))
}

/// Copies `[local_start, local_end)` flat rows directly into session `out_flat_buf`.
pub(super) fn append_flat_row_slice<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  output: &mut OutputPlane<B, P>,
  src_buf: &[u8],
  src_span_li: &[(u32, u32)],
  col_cnt: usize,
  local_start: usize,
  local_end: usize,
) -> PgResult<()> {
  if local_start > local_end {
    return Err(pg_error(
      SQLSTATE_INTERNAL_ERROR,
      "corrupt cursor flat row range",
    ));
  }
  for row in local_start..local_end {
    let base = row
      .checked_mul(col_cnt)
      .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor flat row offset overflow"))?;
    let end = base
      .checked_add(col_cnt)
      .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor flat row offset overflow"))?;
    let row_spans = src_span_li
      .get(base..end)
      .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "corrupt cursor flat span slice"))?;
    for &(pos, len) in row_spans {
      if pos == FLAT_NULL_START {
        output.out_flat_span_li.push((FLAT_NULL_START, 0));
      } else {
        let dst_pos = u32::try_from(output.out_flat_buf.len())
          .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "cursor output buffer overflow"))?;
        let s = pos as usize;
        let e = s
          .checked_add(len as usize)
          .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "corrupt cursor flat span bounds"))?;
        let cell = src_buf
          .get(s..e)
          .ok_or_else(|| pg_error(SQLSTATE_INTERNAL_ERROR, "corrupt cursor flat span bounds"))?;
        output.out_flat_buf.extend_from_slice(cell);
        output.out_flat_span_li.push((dst_pos, len));
      }
    }
    output.out_flat_row_cnt = output.out_flat_row_cnt.saturating_add(1);
  }
  Ok(())
}

/// Returns the minimum buffered row count needed before executing `dir` (`None` = EOF).
pub(super) fn scroll_target_rows(pos: usize, dir: FetchDir) -> Option<usize> {
  match dir {
    FetchDir::Next | FetchDir::Forward(None) => Some(pos.saturating_add(1)),
    FetchDir::Forward(Some(count)) => Some(pos.saturating_add(count)),
    FetchDir::First => Some(1),
    FetchDir::Prior | FetchDir::Backward(_) => Some(0),
    FetchDir::Absolute(count) => {
      if count == 0 {
        Some(0)
      } else if count > 0 {
        Some(usize::try_from(count).unwrap_or(usize::MAX))
      } else {
        None
      }
    }
    FetchDir::Last | FetchDir::All => None,
  }
}

/// Advances `pos` over `total` materialized rows and returns `[start, end)`.
pub(super) fn cursor_range_of(pos: &mut usize, total: usize, dir: FetchDir) -> (usize, usize) {
  match dir {
    FetchDir::Next | FetchDir::Forward(None) => {
      let start = (*pos).min(total);
      let end = (start + 1).min(total);
      *pos = end;
      (start, end)
    }
    FetchDir::Prior | FetchDir::Backward(None) => step_back(pos, 1),
    FetchDir::First => {
      if total == 0 {
        *pos = 0;
        (0, 0)
      } else {
        *pos = 1;
        (0, 1)
      }
    }
    FetchDir::Last => {
      if total == 0 {
        (0, 0)
      } else {
        *pos = total;
        (total - 1, total)
      }
    }
    FetchDir::All => {
      let start = (*pos).min(total);
      *pos = total;
      (start, total)
    }
    FetchDir::Forward(Some(count)) => {
      let start = (*pos).min(total);
      let end = start.saturating_add(count).min(total);
      *pos = end;
      (start, end)
    }
    FetchDir::Backward(Some(count)) => step_back(pos, count),
    FetchDir::Absolute(count) => {
      if count == 0 || total == 0 {
        *pos = if count > 0 { total } else { 0 };
        (0, 0)
      } else if count > 0 {
        let idx = usize::try_from(count - 1).unwrap_or(usize::MAX);
        if idx >= total {
          *pos = total;
          (0, 0)
        } else {
          *pos = idx + 1;
          (idx, idx + 1)
        }
      } else {
        let back = usize::try_from(count.unsigned_abs()).unwrap_or(usize::MAX);
        if back > total {
          *pos = 0;
          (0, 0)
        } else {
          let idx = total - back;
          *pos = idx + 1;
          (idx, idx + 1)
        }
      }
    }
  }
}

/// Moves `pos` backward by up to `count` rows and returns the crossed slice.
fn step_back(pos: &mut usize, count: usize) -> (usize, usize) {
  let end = *pos;
  let start = end.saturating_sub(count);
  *pos = start;
  (start, end)
}
