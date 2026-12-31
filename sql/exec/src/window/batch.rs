// Columnar batch store and zero-DataRow cell accessors for `WindowExec`.

/// Columnar batch container preserving `(chunk_idx, row_idx)` handles so window
/// operators never materialize `Vec<DataRow>` across input, sort, or output.
pub(super) struct WindowBatch {
  chunk_li: Vec<DataChunk>,
  handles: Vec<(u32, u32)>,
  total_byte: usize,
}

impl WindowBatch {
  pub(super) fn from_chunks(chunk_li: Vec<DataChunk>) -> Result<Self> {
    let mut row_cnt = 0usize;
    let mut total_byte = 0usize;
    for chunk in &chunk_li {
      row_cnt = row_cnt.saturating_add(chunk.row_len());
      total_byte = total_byte
        .saturating_add(chunk.byte_len())
        .saturating_add(size_of::<DataChunk>());
    }
    let mut handles = Vec::with_capacity(row_cnt);
    for (chunk_idx, chunk) in chunk_li.iter().enumerate() {
      let c_idx = u32::try_from(chunk_idx).map_err(|_| Error::WorkMemExceeded)?;
      for row_idx in 0..chunk.row_len() {
        let r_idx = u32::try_from(row_idx).map_err(|_| Error::WorkMemExceeded)?;
        handles.push((c_idx, r_idx));
      }
    }
    Ok(Self {
      chunk_li,
      handles,
      total_byte,
    })
  }

  #[inline]
  pub(super) fn row_len(&self) -> usize {
    self.handles.len()
  }

  #[inline]
  pub(super) fn col_len(&self) -> usize {
    self.chunk_li.first().map_or(0, DataChunk::col_len)
  }

  #[inline]
  pub(super) const fn byte(&self) -> usize {
    self.total_byte
  }

  #[inline]
  pub(super) fn datum(&self, row: usize, col: usize) -> Option<Datum<'_>> {
    let &(chunk_idx, row_idx) = self.handles.get(row)?;
    self
      .chunk_li
      .get(chunk_idx as usize)?
      .datum(row_idx as usize, col)
  }

  #[inline]
  pub(super) fn owned(&self, row: usize, col: usize) -> Option<OwnedDatum> {
    let &(chunk_idx, row_idx) = self.handles.get(row)?;
    self
      .chunk_li
      .get(chunk_idx as usize)?
      .owned(row_idx as usize, col)
  }

  #[inline]
  pub(super) fn datum_li_into<'a>(&'a self, row: usize, out: &mut Vec<Datum<'a>>) -> Result<()> {
    let &(chunk_idx, row_idx) = self.handles.get(row).ok_or(Error::RowWidth)?;
    let chunk = self
      .chunk_li
      .get(chunk_idx as usize)
      .ok_or(Error::RowWidth)?;
    chunk.datum_li_into(row_idx as usize, out)
  }

  pub(super) fn fill_row(&self, row: usize, out: &mut DataRow) {
    let Some(&(chunk_idx, row_idx)) = self.handles.get(row) else {
      out.clear();
      return;
    };
    if let Some(chunk) = self.chunk_li.get(chunk_idx as usize) {
      chunk.fill_row(row_idx as usize, out);
    } else {
      out.clear();
    }
  }

  #[inline]
  pub(super) fn cmp_rows(&self, left: usize, right: usize, key_li: &[SortKeySpec]) -> Ordering {
    for key in key_li {
      let left_val = self.datum(left, key.col).unwrap_or(Datum::Null);
      let right_val = self.datum(right, key.col).unwrap_or(Datum::Null);
      let order = cmp_borrowed_key(left_val, right_val, key);
      if order != Ordering::Equal {
        return order;
      }
    }
    Ordering::Equal
  }

  pub(super) fn eval_expr<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &self,
    row: usize,
    expr: &ScalarExpr,
    scratch: &mut WindowEvalBuf<'_>,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<OwnedDatum> {
    if expr.needs_row() {
      self.fill_row(row, &mut scratch.row_buf);
      expr.eval_in(&scratch.row_buf, ctx)
    } else {
      // Drop any previous borrows before reusing `col_buf` with `'self` lifetime.
      let mut col_buf = Vec::new();
      self.datum_li_into(row, &mut col_buf)?;
      expr.eval_with_col_li_in(&[], &col_buf, ctx)
    }
  }

  pub(super) fn eval_pred<D: SqlDialect, P: SysViewHostSpi, B: KvStore>(
    &self,
    row: usize,
    pred: &Predicate,
    scratch: &mut WindowEvalBuf<'_>,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<bool> {
    if pred.needs_row() {
      self.fill_row(row, &mut scratch.row_buf);
      pred.matches_in(&scratch.row_buf, ctx)
    } else {
      let mut col_buf = Vec::new();
      self.datum_li_into(row, &mut col_buf)?;
      pred.holds_with_col_li_in(&[], &col_buf, ctx)
    }
  }

  pub(super) fn emit_page(
    &self,
    order_slice: &[usize],
    computed_cols: &[Vec<OwnedDatum>],
    out_ty: &[SqlType],
  ) -> Result<DataChunk> {
    let row_cnt = order_slice.len();
    let mut out = DataChunk::with_lane_capacity(out_ty.to_vec(), row_cnt);
    let kept_input_cols = out_ty.len().min(self.col_len());
    for &orig_row in order_slice {
      for col in 0..kept_input_cols {
        let value = self.datum(orig_row, col).unwrap_or(Datum::Null);
        out.push_cell(col, value)?;
      }
      for (spec_idx, out_col) in (kept_input_cols..out_ty.len()).enumerate() {
        let value = computed_cols
          .get(spec_idx)
          .and_then(|col| col.get(orig_row))
          .map_or(Datum::Null, OwnedDatum::as_datum);
        out.push_cell(out_col, value)?;
      }
    }
    out.finish_row_cnt(row_cnt);
    Ok(out)
  }
}

/// Reusable scratch buffers for window expression/filter evaluation.
pub(super) struct WindowEvalBuf<'a> {
  pub(super) row_buf: DataRow,
  _phantom: PhantomData<&'a ()>,
}

impl WindowEvalBuf<'_> {
  pub(super) fn new() -> Self {
    Self {
      row_buf: Vec::new(),
      _phantom: PhantomData,
    }
  }
}

#[inline]
fn cmp_borrowed_key(left: Datum<'_>, right: Datum<'_>, key: &SortKeySpec) -> Ordering {
  match (left.is_null(), right.is_null()) {
    (true, true) => Ordering::Equal,
    (true, false) => match key.null_order {
      NullOrder::First => Ordering::Less,
      NullOrder::Last => Ordering::Greater,
      NullOrder::Default => match key.dir {
        SortDir::Desc => Ordering::Less,
        SortDir::Asc | SortDir::Default => Ordering::Greater,
      },
    },
    (false, true) => match key.null_order {
      NullOrder::First => Ordering::Greater,
      NullOrder::Last => Ordering::Less,
      NullOrder::Default => match key.dir {
        SortDir::Desc => Ordering::Greater,
        SortDir::Asc | SortDir::Default => Ordering::Less,
      },
    },
    (false, false) => {
      let order = cmp_borrowed_datum(left, right);
      if key.dir == SortDir::Desc {
        order.reverse()
      } else {
        order
      }
    }
  }
}

#[inline]
fn cmp_borrowed_datum(left: Datum<'_>, right: Datum<'_>) -> Ordering {
  match (left, right) {
    (Datum::Bool(a), Datum::Bool(b)) => a.cmp(&b),
    (Datum::Int1(a), Datum::Int1(b)) => a.cmp(&b),
    (Datum::Int2(a), Datum::Int2(b)) => a.cmp(&b),
    (Datum::Int4(a), Datum::Int4(b)) => a.cmp(&b),
    (Datum::Int8(a), Datum::Int8(b)) => a.cmp(&b),
    (Datum::Uint1(a), Datum::Uint1(b)) => a.cmp(&b),
    (Datum::Uint2(a), Datum::Uint2(b)) => a.cmp(&b),
    (Datum::Uint4(a), Datum::Uint4(b)) => a.cmp(&b),
    (Datum::Uint8(a), Datum::Uint8(b)) => a.cmp(&b),
    (Datum::Int128(a), Datum::Int128(b)) => a.cmp(&b),
    (Datum::Uint128(a), Datum::Uint128(b)) => a.cmp(&b),
    (Datum::Text(a), Datum::Text(b)) => a.cmp(b),
    (Datum::Bytea(a), Datum::Bytea(b)) => a.cmp(b),
    (Datum::Uuid(a), Datum::Uuid(b)) => a.cmp(&b),
    (Datum::Date(a), Datum::Date(b)) => a.cmp(&b),
    (Datum::Time(a), Datum::Time(b)) => a.cmp(&b),
    (Datum::Timestamp(a), Datum::Timestamp(b)) => a.cmp(&b),
    (Datum::Oid(a), Datum::Oid(b)) => a.cmp(&b),
    (Datum::Numeric(a), Datum::Numeric(b)) => a.cmp(b),
    _ => cmp_datum(&left.into_owned(), &right.into_owned()),
  }
}

/// Collects input chunks up to `work_mem` without unpacking rows into `DataRow`.
pub(super) async fn collect_window_chunks<
  D: SqlDialect,
  P: SysViewHostSpi,
  B: ExecBackend + KvStore,
>(
  input: &mut Box<PhysExec<B>>,
  ctx: &mut ExecContext<D, P, B>,
  budget: usize,
) -> Result<WindowBatch> {
  let mut chunk_li = Vec::new();
  let mut used = 0usize;
  let mut mem_guard = ctx.reserve_mem(0)?;
  while let Some(chunk) = next_boxed(input, ctx).await? {
    ctx.checkpoint().await?;
    if chunk.is_empty() {
      continue;
    }
    let chunk_byte = chunk.byte_len().saturating_add(size_of::<DataChunk>());
    used = used.saturating_add(chunk_byte);
    ensure_work_mem(used, budget)?;
    mem_guard.grow(chunk_byte)?;
    chunk_li.push(chunk);
  }
  drop(mem_guard);
  WindowBatch::from_chunks(chunk_li)
}
