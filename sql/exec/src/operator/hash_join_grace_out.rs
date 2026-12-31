// Grace output batch helpers shared by the resident and block-wise join paths.

/// Mutable borrows of the pending resident-path Grace output batch.
struct GraceOutBuf<'a> {
  /// Rows accumulated in the current output batch.
  li: &'a mut Vec<DataRow>,
  /// Estimated logical byte size of `li`.
  byte: &'a mut usize,
  /// Byte budget for one output batch.
  budget: usize,
}

impl<'a> GraceOutBuf<'a> {
  fn new(li: &'a mut Vec<DataRow>, byte: &'a mut usize, budget: usize) -> Self {
    Self { li, byte, budget }
  }
}

/// Result of appending one row to the pending block-mode Grace output batch.
enum GraceOutPush {
  /// The row joined the current batch and more rows may follow.
  More,
  /// The batch reached its row or byte boundary.
  Full,
  /// A non-empty batch must be flushed before this overwide row, which is
  /// held for a standalone single-row batch.
  Split,
}

/// Whether a Grace output batch has reached its row or byte boundary.
#[inline]
fn grace_batch_full(row_cnt: usize, out_byte: usize, budget: usize) -> bool {
  row_cnt >= DEFAULT_CHUNK_ROW_CNT || out_byte >= budget
}

/// Whether appending a row of `row_byte` to a batch holding `row_cnt` rows
/// must first flush that batch so the overwide row is delivered alone.
#[inline]
fn grace_row_splits_batch(row_cnt: usize, row_byte: usize, budget: usize) -> bool {
  row_cnt > 0 && row_byte > budget
}

impl<B: ExecBackend> HashJoinExec<B> {
  /// Builds an unmatched probe output row for the active join kind.
  fn grace_unmatched_probe_row(&self, probe_row: &DataRow, hit: bool) -> Result<Option<DataRow>> {
    match self.kind {
      JoinKind::Semi if hit => Ok(Some(probe_row.clone())),
      JoinKind::Anti | JoinKind::AntiNullAware if !hit => Ok(Some(probe_row.clone())),
      JoinKind::Left | JoinKind::Full if !hit => Ok(Some(self.join_row(probe_row, None)?)),
      _ => Ok(None),
    }
  }

  /// Appends an unmatched probe row to a resident-path output batch.
  async fn grace_push_unmatched_probe<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    probe_row: &DataRow,
    found: bool,
    probe_has_null: bool,
    out: &mut GraceOutBuf<'_>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let hit = if self.kind == JoinKind::AntiNullAware && !found {
      self
        .anti_probe_excluded_spilled(probe_row, probe_has_null, ctx)
        .await?
    } else {
      found
    };
    if let Some(row) = self.grace_unmatched_probe_row(probe_row, hit)? {
      let row_byte = row_work_mem_byte(&row);
      if grace_row_splits_batch(out.li.len(), row_byte, out.budget) {
        self.grace_state.grace_out_hold = Some(row);
        return Ok(());
      }
      *out.byte = out.byte.saturating_add(row_byte);
      out.li.push(row);
    }
    Ok(())
  }

  /// Emits a held overwide row as a standalone batch, if one is pending.
  fn grace_take_held_row(&mut self) -> Result<Option<DataChunk>> {
    let Some(row) = self.grace_state.grace_out_hold.take() else {
      return Ok(None);
    };
    DataChunk::from_owned_row_li(self.out_ty.clone(), vec![row]).map(Some)
  }

  /// Appends one row to the pending block-mode Grace output batch.
  ///
  /// An overwide row is never mixed into a non-empty batch: the current batch
  /// is emitted first and the row is held for an independent single-row batch.
  fn grace_out_push_row(&mut self, row: DataRow) -> GraceOutPush {
    let budget = self.work_mem.max(1);
    let row_byte = row_work_mem_byte(&row);
    if grace_row_splits_batch(self.grace_state.grace_out_li.len(), row_byte, budget) {
      self.grace_state.grace_out_hold = Some(row);
      return GraceOutPush::Split;
    }
    self.grace_state.grace_out_byte = self.grace_state.grace_out_byte.saturating_add(row_byte);
    self.grace_state.grace_out_li.push(row);
    if grace_batch_full(
      self.grace_state.grace_out_li.len(),
      self.grace_state.grace_out_byte,
      budget,
    ) {
      GraceOutPush::Full
    } else {
      GraceOutPush::More
    }
  }

  fn grace_take_out(&mut self) -> Result<Option<DataChunk>> {
    if self.grace_state.grace_out_li.is_empty() {
      self.grace_state.grace_out_byte = 0;
      return self.grace_take_held_row();
    }
    self.grace_state.grace_out_byte = 0;
    let row_li = take(&mut self.grace_state.grace_out_li);
    DataChunk::from_owned_row_li(self.out_ty.clone(), row_li).map(Some)
  }
}
