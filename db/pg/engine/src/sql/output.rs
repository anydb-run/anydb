//! Statement output buffers and portal row limits.

use core::mem::size_of;

use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::{prelude::*, *};

/// High-water mark for retaining session output buffer capacity (64 KiB).
pub const OUTPUT_HIGH_WATER_BYTES: usize = 64 * 1024;

/// Mutable list of pre-rendered text rows accepted by [`set_flat_text_rows`].
type FlatTextRowLi = Vec<Vec<Option<Vec<u8>>>>;

/// Materialized output of one portal or multi-statement execution.
#[derive(Debug, Clone, Default)]
pub(super) struct PortalCache {
  pub(super) col_name_li: Option<Rc<Vec<String>>>,
  pub(super) col_ty_li: Option<Rc<Vec<SqlType>>>,
  pub(super) col_tymod_li: Option<Rc<Vec<i32>>>,
  pub(super) col_fmt_li: Vec<FormatCode>,
  pub(super) flat_buf: Vec<u8>,
  pub(super) flat_span_li: Vec<(u32, u32)>,
  pub(super) flat_row_cnt: usize,
  pub(super) flat_col_cnt: usize,
  pub(super) tag: String,
  pub(super) copy_out: Option<CopyOutPayload>,
  pub(super) copy_in: Option<CopyInPayload>,
}

/// Slice rendering options for [`render_output_slice`].
#[derive(Clone, Copy)]
struct OutputSliceSpec {
  start: usize,
  end: usize,
  suspended: bool,
  include_col_desc: bool,
  flat: bool,
}

impl PortalCache {
  #[inline]
  pub(super) fn row_cnt(&self) -> usize {
    self.flat_row_cnt
  }

  pub(super) fn clear_keep_cap(&mut self) {
    self.col_name_li = None;
    self.col_ty_li = None;
    self.col_tymod_li = None;
    self.col_fmt_li.clear();
    shrink_flat_buf(&mut self.flat_buf);
    shrink_flat_span_li(&mut self.flat_span_li);
    self.flat_row_cnt = 0;
    self.flat_col_cnt = 0;
    self.tag.clear();
    self.copy_out = None;
    self.copy_in = None;
  }

  pub(super) fn to_output<'a>(
    &'a self,
    start: usize,
    end: usize,
    suspended: bool,
  ) -> ExecOutput<'a> {
    render_output_slice(
      self,
      OutputSliceSpec {
        start,
        end,
        suspended,
        include_col_desc: true,
        flat: false,
      },
    )
  }

  pub(super) fn to_output_no_col_desc<'a>(
    &'a self,
    start: usize,
    end: usize,
    suspended: bool,
  ) -> ExecOutput<'a> {
    render_output_slice(
      self,
      OutputSliceSpec {
        start,
        end,
        suspended,
        include_col_desc: false,
        flat: false,
      },
    )
  }

  pub(super) fn to_flat_output<'a>(
    &'a self,
    start: usize,
    end: usize,
    suspended: bool,
  ) -> ExecOutput<'a> {
    render_output_slice(
      self,
      OutputSliceSpec {
        start,
        end,
        suspended,
        include_col_desc: true,
        flat: true,
      },
    )
  }

  pub(super) fn to_flat_output_no_col_desc<'a>(
    &'a self,
    start: usize,
    end: usize,
    suspended: bool,
  ) -> ExecOutput<'a> {
    render_output_slice(
      self,
      OutputSliceSpec {
        start,
        end,
        suspended,
        include_col_desc: false,
        flat: true,
      },
    )
  }
}

/// Shared row-batch renderer used by [`PortalCache`] and [`MultiOut`].
fn render_output_slice<'a>(out: &'a PortalCache, spec: OutputSliceSpec) -> ExecOutput<'a> {
  if let Some(copy) = &out.copy_out {
    return ExecOutput::CopyOut(CopyOutStart {
      binary: copy.binary,
      col_format_li: Cow::Borrowed(copy.col_format_li.as_slice()),
    });
  }
  if let Some(copy) = &out.copy_in {
    let col_format_li = vec![
      if copy.binary {
        FormatCode::Binary
      } else {
        FormatCode::Text
      };
      copy.col_cnt
    ];
    return ExecOutput::CopyIn {
      binary: copy.binary,
      col_format_li: Cow::Owned(col_format_li),
    };
  }
  let total = out.row_cnt();
  let col_name_li = out.col_name_li.as_deref().map_or(&[][..], Vec::as_slice);
  let col_ty_li = out.col_ty_li.as_deref().map_or(&[][..], Vec::as_slice);
  let col_tymod_li = out.col_tymod_li.as_deref().map_or(&[][..], Vec::as_slice);
  if col_name_li.is_empty() && total == 0 {
    return ExecOutput::Command {
      cmd_tag: Cow::Borrowed(out.tag.as_str()),
    };
  }
  let col_li = if spec.include_col_desc {
    col_name_li
      .iter()
      .zip(col_ty_li)
      .enumerate()
      .map(|(i, (name, ty))| {
        let fmt = out.col_fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
        FieldDescription::new(name, *ty, fmt)
          .with_type_mod(col_tymod_li.get(i).copied().unwrap_or(-1))
      })
      .collect()
  } else {
    Vec::new()
  };
  let start = spec.start.min(total);
  let end = spec.end.min(total).max(start);
  let col_cnt = out.flat_col_cnt;
  let buf = out.flat_buf.as_slice();
  if spec.flat {
    let row_cnt = end - start;
    let base = start.saturating_mul(col_cnt);
    let tail = end.saturating_mul(col_cnt);
    let flat_span_li = out.flat_span_li.get(base..tail).unwrap_or(&[]);
    return ExecOutput::FlatRowSet(FlatRowBatch {
      col_li,
      flat_buf: buf,
      flat_span_li,
      row_cnt,
      col_cnt,
      cmd_tag: Cow::Borrowed(out.tag.as_str()),
      suspended: spec.suspended,
    });
  }
  let row_li = (start..end)
    .map(|row_idx| {
      let base = row_idx.saturating_mul(col_cnt);
      let field_li: Vec<Option<&[u8]>> = out
        .flat_span_li
        .get(base..base.saturating_add(col_cnt))
        .unwrap_or(&[])
        .iter()
        .map(|&(pos, len)| {
          if pos == FLAT_NULL_START {
            None
          } else {
            let start = pos as usize;
            buf.get(start..start.saturating_add(len as usize))
          }
        })
        .collect();
      Cow::Owned(field_li)
    })
    .collect();
  ExecOutput::RowSet(RowBatch {
    col_li,
    row_li,
    cmd_tag: Cow::Borrowed(out.tag.as_str()),
    suspended: spec.suspended,
  })
}

/// Shrinks `buf` down to [`OUTPUT_HIGH_WATER_BYTES`] when its capacity exceeds it.
#[inline]
pub fn shrink_flat_buf(buf: &mut Vec<u8>) {
  buf.clear();
  if buf.capacity() > OUTPUT_HIGH_WATER_BYTES {
    buf.shrink_to(OUTPUT_HIGH_WATER_BYTES);
  }
}

/// Shrinks `span_li` down to the span count fitting in [`OUTPUT_HIGH_WATER_BYTES`].
#[inline]
pub fn shrink_flat_span_li(span_li: &mut Vec<(u32, u32)>) {
  span_li.clear();
  let cap = OUTPUT_HIGH_WATER_BYTES / size_of::<(u32, u32)>();
  if span_li.capacity() > cap {
    span_li.shrink_to(cap);
  }
}

/// Appends one pre-rendered text cell and records SQL NULL as a sentinel span.
pub(super) fn push_flat_text_cell(
  buf: &mut Vec<u8>,
  span_li: &mut Vec<(u32, u32)>,
  raw: Option<&[u8]>,
) -> PgResult<()> {
  let Some(raw) = raw else {
    span_li.push((FLAT_NULL_START, 0));
    return Ok(());
  };
  let start = buf.len();
  buf.extend_from_slice(raw);
  let len = buf.len() - start;
  let start = u32::try_from(start)
    .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat result exceeds 4 GiB"))?;
  let len =
    u32::try_from(len).map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat cell exceeds 4 GiB"))?;
  span_li.push((start, len));
  Ok(())
}

/// Whether a single column type may depend on the session `TimeZone` when formatted as text.
#[inline]
fn col_ty_needs_time_zone(ty: SqlType) -> bool {
  const fn is_calendar_or_unknown(candidate: SqlType) -> bool {
    matches!(
      candidate,
      SqlType::Date
        | SqlType::Time
        | SqlType::TimeTz
        | SqlType::Timestamp
        | SqlType::TimestampTz
        | SqlType::Unknown
    )
  }
  is_calendar_or_unknown(ty) || ty.array_element().is_some_and(is_calendar_or_unknown)
}

/// Whether any output column requires parsing the session `TimeZone`.
#[inline]
pub(super) fn result_needs_time_zone(col_ty_li: &[SqlType], col_fmt_li: &[FormatCode]) -> bool {
  col_ty_li
    .iter()
    .zip(col_fmt_li)
    .any(|(&ty, &fmt)| fmt == FormatCode::Text && col_ty_needs_time_zone(ty))
}

impl<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static> EmbedSqlSession<B, P> {
  /// Returns the parsed `TimeZoneSpec` for the active session time zone,
  /// reusing the cached spec when the setting has not changed.
  pub(super) fn effective_time_zone_spec(&mut self) -> TimeZoneSpec {
    let tz = self.effective_time_zone_str();
    if let Some((cached_name, cached_spec)) = &self.guc.tz_cache
      && cached_name == tz
    {
      return cached_spec.clone();
    }
    let spec = TimeZoneSpec::parse(tz);
    self.guc.tz_cache = Some((tz.to_owned(), spec.clone()));
    spec
  }

  /// Flat-encodes statement rows into the output buffers.
  ///
  /// Shared by the generic execution tail and the zero-transaction point
  /// select, so both produce the same wire-facing buffers.
  pub(super) fn encode_flat_row_li(
    &mut self,
    row_li: &mut Vec<Vec<OwnedDatum>>,
    name_li: Rc<Vec<String>>,
    col_ty_li: Rc<Vec<SqlType>>,
    col_tymod_li: Rc<Vec<i32>>,
    result_fmt_li: &[FormatCode],
  ) -> PgResult<()> {
    let out_col_cnt = col_ty_li.len();
    let mut col_fmt_li = take(&mut self.output.col_fmt_li);
    resolve_col_fmt_li_into(&col_ty_li, result_fmt_li, &mut col_fmt_li);
    let time_zone =
      result_needs_time_zone(&col_ty_li, &col_fmt_li).then(|| self.effective_time_zone_spec());
    self.output.col_name_li = Some(name_li);
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
    self
      .output
      .out_flat_span_li
      .reserve(row_li.len().saturating_mul(out_col_cnt));
    for row in row_li.drain(..) {
      for i in 0..out_col_cnt {
        let Some(val) = row.get(i).filter(|value| !value.is_null()) else {
          self.output.out_flat_span_li.push((FLAT_NULL_START, 0));
          continue;
        };
        let ty = col_ty_li.get(i).copied().unwrap_or(SqlType::Unknown);
        let fmt = col_fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
        let start = self.output.out_flat_buf.len();
        encode_row_cell_into(
          &mut self.output.out_flat_buf,
          val.as_datum(),
          ty,
          fmt,
          time_zone.as_ref(),
        )?;
        let len = self.output.out_flat_buf.len() - start;
        let start = u32::try_from(start)
          .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat result exceeds 4 GiB"))?;
        let len = u32::try_from(len)
          .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat cell exceeds 4 GiB"))?;
        self.output.out_flat_span_li.push((start, len));
      }
      self.output.out_flat_row_cnt += 1;
    }
    self.output.out_flat_col_cnt = out_col_cnt;
    self.output.col_ty_li = Some(col_ty_li);
    self.output.col_tymod_li = Some(col_tymod_li);
    self.output.col_fmt_li = col_fmt_li;
    Ok(())
  }

  /// Initializes the session flat output buffer for streaming chunk encoding.
  pub(super) fn begin_flat_encode(
    &mut self,
    name_li: Rc<Vec<String>>,
    col_ty_li: Rc<Vec<SqlType>>,
    col_tymod_li: Rc<Vec<i32>>,
    result_fmt_li: &[FormatCode],
  ) -> (Vec<FormatCode>, Option<TimeZoneSpec>) {
    let out_col_cnt = col_ty_li.len();
    let mut col_fmt_li = take(&mut self.output.col_fmt_li);
    resolve_col_fmt_li_into(&col_ty_li, result_fmt_li, &mut col_fmt_li);
    let time_zone =
      result_needs_time_zone(&col_ty_li, &col_fmt_li).then(|| self.effective_time_zone_spec());
    self.output.col_name_li = Some(name_li);
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
    self.output.out_flat_row_cnt = 0;
    self.output.out_flat_col_cnt = out_col_cnt;
    self.output.col_ty_li = Some(col_ty_li);
    self.output.col_tymod_li = Some(col_tymod_li);
    self.output.col_fmt_li = col_fmt_li.clone();
    (col_fmt_li, time_zone)
  }

  /// Appends one [`DataChunk`] into the flat output buffer and returns encoded bytes added.
  pub(super) fn append_flat_chunk(
    &mut self,
    chunk: &DataChunk,
    col_ty_li: &[SqlType],
    col_fmt_li: &[FormatCode],
    time_zone: Option<&TimeZoneSpec>,
  ) -> PgResult<usize> {
    let out_col_cnt = col_ty_li.len();
    let row_cnt = chunk.row_len();
    self
      .output
      .out_flat_span_li
      .reserve(row_cnt.saturating_mul(out_col_cnt));
    let before_buf = self.output.out_flat_buf.len();
    let before_span = self.output.out_flat_span_li.len();
    for row in 0..row_cnt {
      for i in 0..out_col_cnt {
        let Some(val) = chunk.datum(row, i).filter(|value| !value.is_null()) else {
          self.output.out_flat_span_li.push((FLAT_NULL_START, 0));
          continue;
        };
        let ty = col_ty_li.get(i).copied().unwrap_or(SqlType::Unknown);
        let fmt = col_fmt_li.get(i).copied().unwrap_or(FormatCode::Text);
        let start = self.output.out_flat_buf.len();
        encode_row_cell_into(&mut self.output.out_flat_buf, val, ty, fmt, time_zone)?;
        let len = self.output.out_flat_buf.len() - start;
        let start = u32::try_from(start)
          .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat result exceeds 4 GiB"))?;
        let len = u32::try_from(len)
          .map_err(|_| pg_error(SQLSTATE_INTERNAL_ERROR, "flat cell exceeds 4 GiB"))?;
        self.output.out_flat_span_li.push((start, len));
      }
      self.output.out_flat_row_cnt += 1;
    }
    let buf_added = self.output.out_flat_buf.len().saturating_sub(before_buf);
    let span_added = self
      .output
      .out_flat_span_li
      .len()
      .saturating_sub(before_span)
      .saturating_mul(size_of::<(u32, u32)>());
    Ok(buf_added.saturating_add(span_added))
  }

  /// Flat-encodes column batches without materializing owning rows.
  ///
  /// The protocol exit walks each selected row and column directly through
  /// [`DataChunk::datum`], so a streamed result never builds a second
  /// row-major copy before it reaches the wire buffers.
  pub(super) fn encode_flat_chunk_li(
    &mut self,
    chunk_li: &mut Vec<DataChunk>,
    name_li: Rc<Vec<String>>,
    col_ty_li: Rc<Vec<SqlType>>,
    col_tymod_li: Rc<Vec<i32>>,
    result_fmt_li: &[FormatCode],
  ) -> PgResult<()> {
    let (col_fmt_li, time_zone) =
      self.begin_flat_encode(name_li, Rc::clone(&col_ty_li), col_tymod_li, result_fmt_li);
    let row_cnt: usize = chunk_li.iter().map(DataChunk::row_len).sum();
    self
      .output
      .out_flat_span_li
      .reserve(row_cnt.saturating_mul(col_ty_li.len()));
    for chunk in chunk_li.drain(..) {
      self.append_flat_chunk(&chunk, &col_ty_li, &col_fmt_li, time_zone.as_ref())?;
    }
    Ok(())
  }

  pub(super) fn reset_output(&mut self) {
    self.output.col_name_li = None;
    self.output.col_ty_li = None;
    self.output.col_tymod_li = None;
    self.output.col_fmt_li.clear();
    shrink_flat_buf(&mut self.output.out_flat_buf);
    shrink_flat_span_li(&mut self.output.out_flat_span_li);
    self.output.out_flat_row_cnt = 0;
    self.output.out_flat_col_cnt = 0;
    self.output.out_suspended = false;
    self.output.out_tag.clear();
    self.output.out_copy = None;
    self.output.out_copy_in = None;
    // The live `COPY TO STDOUT` cursor itself is reaped at the next statement
    // entry, where its autocommit rollback can be awaited.
  }

  pub(super) fn apply_portal_limit(&mut self, max_row: usize) {
    if max_row == 0 || self.output.out_flat_row_cnt <= max_row {
      return;
    }
    self.output.out_flat_row_cnt = max_row;
    self
      .output
      .out_flat_span_li
      .truncate(max_row.saturating_mul(self.output.out_flat_col_cnt));
    self.output.out_suspended = true;
  }

  /// Drops any materialized result rows while keeping the surrounding statement state.
  pub(super) fn clear_flat_rows(&mut self) {
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
    self.output.out_flat_row_cnt = 0;
    self.output.out_flat_col_cnt = 0;
  }

  /// Replaces the session output with one text-format column.
  ///
  /// Each item of `row_li` becomes one row holding that cell, so `EXPLAIN`,
  /// `COPY` and single-value statements share the flat layout used by the
  /// streaming encoder.
  pub(super) fn set_single_column_flat(
    &mut self,
    name: &str,
    ty: SqlType,
    row_li: impl IntoIterator<Item = impl AsRef<[u8]>>,
  ) -> PgResult<()> {
    self.output.col_name_li = Some(Rc::new(vec![name.to_owned()]));
    self.output.col_ty_li = Some(Rc::new(vec![ty]));
    self.output.col_tymod_li = Some(Rc::new(vec![-1]));
    self.output.col_fmt_li = vec![FormatCode::Text];
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
    self.output.out_flat_row_cnt = 0;
    self.output.out_flat_col_cnt = 1;
    for row in row_li {
      push_flat_text_cell(
        &mut self.output.out_flat_buf,
        &mut self.output.out_flat_span_li,
        Some(row.as_ref()),
      )?;
      self.output.out_flat_row_cnt += 1;
    }
    Ok(())
  }

  /// Replaces the session output rows with pre-rendered text cells.
  ///
  /// Used by the replication publisher responder, whose catalog rows are
  /// already rendered in wire text format.
  pub(super) fn set_flat_text_rows(
    &mut self,
    col_cnt: usize,
    row_li: &mut FlatTextRowLi,
  ) -> PgResult<()> {
    self.output.out_flat_buf.clear();
    self.output.out_flat_span_li.clear();
    self.output.out_flat_row_cnt = 0;
    self.output.out_flat_col_cnt = col_cnt;
    for row in row_li.drain(..) {
      for idx in 0..col_cnt {
        let cell = row.get(idx).and_then(|value| value.as_deref());
        push_flat_text_cell(
          &mut self.output.out_flat_buf,
          &mut self.output.out_flat_span_li,
          cell,
        )?;
      }
      self.output.out_flat_row_cnt += 1;
    }
    Ok(())
  }

  pub(super) fn set_single_text_column(&mut self, name: &str, value: &str) -> PgResult<()> {
    self.set_single_column_flat(name, SqlType::Text, [value.as_bytes()])
  }
}
