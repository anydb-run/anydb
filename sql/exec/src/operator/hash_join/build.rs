impl<B: ExecBackend> HashJoinExec<B> {
  /// Emits the unmatched build rows of a `RIGHT`/`FULL` tail in bounded
  /// batches, resuming from the scan cursor instead of materializing one
  /// chunk the size of the whole build side.
  fn next_unmatched_build<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    let mut handle_li = Vec::with_capacity(DEFAULT_CHUNK_ROW_CNT.min(self.build_handle_li.len()));
    while self.unmatched_emit_idx < self.build_handle_li.len() {
      ctx.tick(self.unmatched_emit_idx)?;
      let index = self.unmatched_emit_idx;
      self.unmatched_emit_idx = self.unmatched_emit_idx.saturating_add(1);
      let matched = bitmap_get(&self.matched, index);
      let emit = match self.kind {
        JoinKind::RightSemi => matched,
        JoinKind::Right | JoinKind::Full | JoinKind::RightAnti => !matched,
        _ => false,
      };
      if !emit {
        continue;
      }
      let handle = self
        .build_handle_li
        .get(index)
        .copied()
        .ok_or(Error::RowWidth)?;
      handle_li.push(handle);
      if handle_li.len() >= DEFAULT_CHUNK_ROW_CNT {
        return Ok(Some(self.emit_build_tail_chunk(&handle_li)?));
      }
    }
    self.emitted_unmatched = true;
    if handle_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(self.emit_build_tail_chunk(&handle_li)?))
  }

  /// Emits one build tail batch, either build-only or NULL-padded join rows.
  fn emit_build_tail_chunk(&self, handle_li: &[RowHandle]) -> Result<DataChunk> {
    if self.kind.emits_build_only() {
      self.emit_build_only_chunk(handle_li)
    } else {
      self.emit_unmatched_build_chunk(handle_li)
    }
  }

  /// Gathers build-only output rows for `RightSemi`/`RightAnti` tail batches.
  fn emit_build_only_chunk(&self, handle_li: &[RowHandle]) -> Result<DataChunk> {
    let row_cnt = handle_li.len();
    if self.out_ty.len() != self.build_width {
      return Err(Error::RowWidth);
    }
    let mut hit_li = Vec::with_capacity(row_cnt);
    for handle in handle_li {
      let chunk = self
        .build_chunk_li
        .get(handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let phys = chunk_phys_row_u32(chunk, handle.row)?;
      hit_li.push(Some((handle.chunk, phys)));
    }
    let mut col_li = Vec::with_capacity(self.build_width);
    for (col, &ty) in self.out_ty.iter().enumerate() {
      let mut dst = ColumnVec::with_capacity(ty, row_cnt);
      self.gather_build_lane(&mut dst, col, &hit_li)?;
      col_li.push(dst);
    }
    DataChunk::from_lane_li(self.out_ty.clone(), col_li, row_cnt, None)
  }

  /// Materializes one `probe || build` row only for a residual predicate.
  fn joined_row(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    build_chunk: &DataChunk,
    build_row: usize,
  ) -> Result<DataRow> {
    let mut out = Vec::with_capacity(self.probe_width.saturating_add(self.build_width));
    for col in 0..self.probe_width {
      out.push(probe_chunk.owned(probe_row, col).ok_or(Error::RowWidth)?);
    }
    // Only intentionally projected-out columns are null placeholders.
    for &slot in &self.build_col_map {
      out.push(match slot {
        Some(col) => build_chunk.owned(build_row, col).ok_or(Error::RowWidth)?,
        None => OwnedDatum::Null,
      });
    }
    Ok(out)
  }

  /// Whether two join keys read from their lanes are exactly equal.
  ///
  /// The hash is a lossy bucket selector, so equality compares the evaluated
  /// values instead of their canonical hash encoding.
  async fn key_eq_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    build_chunk: &DataChunk,
    build_row: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    if key_li_is_col(&self.probe_key_li) && key_li_is_col(&self.build_key_li) {
      for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
        let (ScalarExpr::Col(probe_col), ScalarExpr::Col(build_col)) = (probe_key, build_key)
        else {
          return Err(Error::RowWidth);
        };
        let left = probe_chunk
          .datum(probe_row, *probe_col)
          .ok_or(Error::RowWidth)?;
        let right = build_chunk
          .datum(build_row, *build_col)
          .ok_or(Error::RowWidth)?;
        if !datum_eq(left, right) {
          return Ok(false);
        }
      }
      return Ok(true);
    }
    for (index, (probe_key, build_key)) in
      self.probe_key_li.iter().zip(&self.build_key_li).enumerate()
    {
      ctx.tick(index)?;
      let left = eval_join_key_of(probe_chunk, probe_row, probe_key, ctx).await?;
      let right = eval_join_key_of(build_chunk, build_row, build_key, ctx).await?;
      if left.is_null() || right.is_null() || cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    Ok(true)
  }

  /// Whether a `NOT IN` probe is UNKNOWN against one build row.
  ///
  /// A row comparison is `NULL` when some column pair is `NULL` and no column
  /// pair is unequal, so a multi-column build row containing `NULL` only
  /// constrains probes that equal every non-null column.
  async fn null_unknown<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_row: &[OwnedDatum],
    build_row: &[OwnedDatum],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    for (index, (probe_key, build_key)) in
      self.probe_key_li.iter().zip(&self.build_key_li).enumerate()
    {
      ctx.tick(index)?;
      let left = eval_row_async(ctx, |ctx| probe_key.eval_in(probe_row, ctx)).await?;
      let right = eval_row_async(ctx, |ctx| build_key.eval_in(build_row, ctx)).await?;
      if left.is_null() || right.is_null() {
        continue;
      }
      if cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    if let Some(residual) = &self.residual {
      let combined = self.join_row(probe_row, Some(build_row))?;
      let verdict = eval_row_async(ctx, |ctx| residual.test_in(&combined, ctx)).await?;
      if verdict == Some(false) {
        return Ok(false);
      }
    }
    Ok(true)
  }

  /// Whether a `NULL`-key probe is excluded by a multi-column `NOT IN`.
  ///
  /// A probe passes only when every build row has at least one non-null
  /// column pair that differs; any row comparison that is TRUE or UNKNOWN
  /// excludes it.
  async fn anti_probe_excluded_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    let probe = owned_row(probe_chunk, probe_row)?;
    for (index, handle) in self.build_handle_li.iter().enumerate() {
      ctx.tick(index)?;
      let build_chunk = self
        .build_chunk_li
        .get(handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let build = owned_row(build_chunk, handle.row as usize)?;
      if self.null_unknown(&probe, &build, ctx).await? {
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Whether any resident `NULL`-key build row makes the probe UNKNOWN.
  async fn null_conflict_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_chunk: &DataChunk,
    probe_row: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    if self.null_build_idx_li.is_empty() {
      return Ok(false);
    }
    let probe = owned_row(probe_chunk, probe_row)?;
    for (step, index) in self.null_build_idx_li.iter().enumerate() {
      ctx.tick(step)?;
      let Some(handle) = self.build_handle_li.get(*index as usize) else {
        continue;
      };
      let build_chunk = self
        .build_chunk_li
        .get(handle.chunk as usize)
        .ok_or(Error::RowWidth)?;
      let build = owned_row(build_chunk, handle.row as usize)?;
      if self.null_unknown(&probe, &build, ctx).await? {
        return Ok(true);
      }
    }
    Ok(false)
  }

  /// Materializes one joined row for the row-based Grace spill path.
  fn join_row(
    &self,
    probe_row: &[OwnedDatum],
    build_row: Option<&[OwnedDatum]>,
  ) -> Result<DataRow> {
    let mut out = Vec::with_capacity(probe_row.len().saturating_add(self.build_width));
    out.extend_from_slice(probe_row);
    match build_row {
      Some(row) => self.extend_build_row(&mut out, row)?,
      None => out.extend(repeat_n(OwnedDatum::Null, self.build_width)),
    }
    Ok(out)
  }

  async fn key_eq<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    probe_row: &[OwnedDatum],
    build_row: &[OwnedDatum],
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<bool> {
    if key_li_is_col(&self.probe_key_li) && key_li_is_col(&self.build_key_li) {
      for (probe_key, build_key) in self.probe_key_li.iter().zip(&self.build_key_li) {
        let (ScalarExpr::Col(probe_col), ScalarExpr::Col(build_col)) = (probe_key, build_key)
        else {
          return Err(Error::RowWidth);
        };
        let left = probe_row.get(*probe_col).ok_or(Error::RowWidth)?.as_datum();
        let right = build_row.get(*build_col).ok_or(Error::RowWidth)?.as_datum();
        if !datum_eq(left, right) {
          return Ok(false);
        }
      }
      return Ok(true);
    }
    for (index, (probe_key, build_key)) in
      self.probe_key_li.iter().zip(&self.build_key_li).enumerate()
    {
      ctx.tick(index)?;
      let left = eval_row_async(ctx, |ctx| probe_key.eval_in(probe_row, ctx)).await?;
      let right = eval_row_async(ctx, |ctx| build_key.eval_in(build_row, ctx)).await?;
      if left.is_null() || right.is_null() || cmp_datum(&left, &right) != Ordering::Equal {
        return Ok(false);
      }
    }
    Ok(true)
  }
}
