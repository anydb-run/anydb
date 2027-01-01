//! Row-batch payloads shared across the SQL session boundary.

use super::*;

/// Null cell marker inside [`FlatRowBatch::flat_span_li`].
pub const FLAT_NULL_START: u32 = u32::MAX;

/// One row set plus its completion tag.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowBatch<'a> {
  /// Column descriptions in result order.
  pub col_li: Vec<crate::FieldDescription<'a>>,
  /// Rows in record order; each field is `None` for SQL NULL.
  pub row_li: Vec<crate::DataRowFieldList<'a>>,
  /// Completion tag, for example `SELECT 3`.
  pub cmd_tag: Cow<'a, str>,
  /// Whether a portal still holds unread rows.
  pub suspended: bool,
}

/// Zero-copy flat-encoded row set borrowed straight from session flat buffers.
///
/// Each `(pos, len)` entry in `flat_span_li` indexes into `flat_buf`, with
/// `pos == FLAT_NULL_START` denoting SQL `NULL`. Rows are stored densely as
/// `row_cnt` contiguous slices of `col_cnt` spans, eliminating per-row
/// `Vec<Option<&[u8]>>` heap allocations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlatRowBatch<'a> {
  /// Column descriptions in result order.
  pub col_li: Vec<crate::FieldDescription<'a>>,
  /// Contiguous wire-encoded cell payloads.
  pub flat_buf: &'a [u8],
  /// Cell `(offset, len)` spans in row-major order (`row_cnt * col_cnt` entries).
  pub flat_span_li: &'a [(u32, u32)],
  /// Number of rows in this batch.
  pub row_cnt: usize,
  /// Number of columns per row.
  pub col_cnt: usize,
  /// Completion tag, for example `SELECT 3`.
  pub cmd_tag: Cow<'a, str>,
  /// Whether a portal still holds unread rows.
  pub suspended: bool,
}

#[inline]
fn decode_cell_span<'a>(flat_buf: &'a [u8], pos: u32, len: u32) -> crate::Result<Option<&'a [u8]>> {
  if pos == FLAT_NULL_START {
    return Ok(None);
  }
  let start = pos as usize;
  let end = start
    .checked_add(len as usize)
    .ok_or(crate::ProtoError::TooLarge)?;
  let cell = flat_buf
    .get(start..end)
    .ok_or(crate::ProtoError::BadValue("flat row span"))?;
  Ok(Some(cell))
}

impl<'a> FlatRowBatch<'a> {
  /// Returns the `(offset, len)` spans for `row_idx`, or `None` when out of bounds.
  #[inline]
  #[must_use]
  pub fn row_spans(&self, row_idx: usize) -> Option<&'a [(u32, u32)]> {
    if row_idx >= self.row_cnt {
      return None;
    }
    let base = row_idx.checked_mul(self.col_cnt)?;
    let end = base.checked_add(self.col_cnt)?;
    self.flat_span_li.get(base..end)
  }

  /// Validates that column metadata, span count, and every cell span in `flat_buf` are in bounds.
  pub fn validate_spans(&self) -> crate::Result<()> {
    if !self.col_li.is_empty() && self.col_li.len() != self.col_cnt {
      return Err(crate::ProtoError::BadValue("flat row column count"));
    }
    let expected = self
      .row_cnt
      .checked_mul(self.col_cnt)
      .ok_or(crate::ProtoError::TooLarge)?;
    if self.flat_span_li.len() != expected {
      return Err(crate::ProtoError::BadValue("flat row span count"));
    }
    for &(pos, len) in self.flat_span_li {
      decode_cell_span(self.flat_buf, pos, len)?;
    }
    Ok(())
  }

  /// Returns the validated `(offset, len)` spans for `row_idx`, failing closed on mismatch or out-of-bounds spans.
  pub fn try_row_spans(&self, row_idx: usize) -> crate::Result<&'a [(u32, u32)]> {
    if !self.col_li.is_empty() && self.col_li.len() != self.col_cnt {
      return Err(crate::ProtoError::BadValue("flat row column count"));
    }
    if row_idx >= self.row_cnt {
      return Err(crate::ProtoError::BadValue("flat row index"));
    }
    let expected = self
      .row_cnt
      .checked_mul(self.col_cnt)
      .ok_or(crate::ProtoError::TooLarge)?;
    if self.flat_span_li.len() != expected {
      return Err(crate::ProtoError::BadValue("flat row span count"));
    }
    let base = row_idx
      .checked_mul(self.col_cnt)
      .ok_or(crate::ProtoError::TooLarge)?;
    let end = base
      .checked_add(self.col_cnt)
      .ok_or(crate::ProtoError::TooLarge)?;
    let spans = self
      .flat_span_li
      .get(base..end)
      .ok_or(crate::ProtoError::BadValue("flat row span count"))?;
    for &(pos, len) in spans {
      decode_cell_span(self.flat_buf, pos, len)?;
    }
    Ok(spans)
  }

  /// Materializes this flat batch into an owned-row [`RowBatch`], failing closed on any invalid span or shape mismatch.
  pub fn try_to_row_batch(&self) -> crate::Result<RowBatch<'a>> {
    self.validate_spans()?;
    let mut row_li = Vec::with_capacity(self.row_cnt);
    for row_idx in 0..self.row_cnt {
      let base = row_idx
        .checked_mul(self.col_cnt)
        .ok_or(crate::ProtoError::TooLarge)?;
      let end = base
        .checked_add(self.col_cnt)
        .ok_or(crate::ProtoError::TooLarge)?;
      let spans = self
        .flat_span_li
        .get(base..end)
        .ok_or(crate::ProtoError::BadValue("flat row span count"))?;
      let mut field_li = Vec::with_capacity(self.col_cnt);
      for &(pos, len) in spans {
        field_li.push(decode_cell_span(self.flat_buf, pos, len)?);
      }
      row_li.push(Cow::Owned(field_li));
    }
    Ok(RowBatch {
      col_li: self.col_li.clone(),
      row_li,
      cmd_tag: self.cmd_tag.clone(),
      suspended: self.suspended,
    })
  }

  /// Materializes this flat batch into an owned-row [`RowBatch`].
  #[must_use]
  pub fn to_row_batch(&self) -> RowBatch<'a> {
    let mut row_li = Vec::with_capacity(self.row_cnt);
    for row_idx in 0..self.row_cnt {
      let Some(spans) = self.row_spans(row_idx) else {
        break;
      };
      let field_li: Vec<Option<&'a [u8]>> = spans
        .iter()
        .map(|&(pos, len)| {
          if pos == FLAT_NULL_START {
            None
          } else {
            let start = pos as usize;
            start
              .checked_add(len as usize)
              .and_then(|end| self.flat_buf.get(start..end))
          }
        })
        .collect();
      row_li.push(Cow::Owned(field_li));
    }
    RowBatch {
      col_li: self.col_li.clone(),
      row_li,
      cmd_tag: self.cmd_tag.clone(),
      suspended: self.suspended,
    }
  }
}
