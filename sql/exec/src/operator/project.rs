/// One materialized projection column.
enum ProjectColumn {
  /// A scalar value repeated across every expanded row.
  Scalar(OwnedDatum),
  /// Elements of a set-returning expression.
  Spread(Vec<OwnedDatum>),
}

/// Decomposes one unnested array datum into its elements.
///
/// SQL `NULL` and non-array values produce no rows, matching PostgreSQL's
/// `unnest` on a null array.
pub fn unnest_item_li(value: OwnedDatum) -> Vec<OwnedDatum> {
  match value {
    OwnedDatum::Array(arr) => {
      let view = arr.as_ref();
      (0..view.len())
        .map(|idx| view.get_owned(idx).unwrap_or(OwnedDatum::Null))
        .collect()
    }
    _ => Vec::new(),
  }
}

/// Projection.
pub struct ProjectExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec<B>>,
  item_li: Vec<ScalarExpr>,
  has_unnest: bool,
}

impl<B: KvClient> ProjectExec<B> {
  /// Creates the operator.
  pub fn new(input: Box<PhysExec<B>>, item_li: Vec<ScalarExpr>, out_ty: Vec<SqlType>) -> Self {
    let has_unnest = item_li.iter().any(|item| item.unnest_arg().is_some());
    Self {
      out_ty,
      input,
      item_li,
      has_unnest,
    }
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<DataChunk>> {
    ctx.checkpoint().await?;
    let Some(chunk) = next_boxed(&mut self.input, ctx).await? else {
      return Ok(None);
    };
    if self.item_li.len() != self.out_ty.len() {
      return Err(Error::RowWidth);
    }
    if !self.has_unnest && self.all_identity_lane(&chunk) {
      return Ok(Some(self.project_identity(chunk)?));
    }
    if self.has_unnest {
      return self.project_unnest(chunk, ctx).await.map(Some);
    }
    self.project_sparse(chunk, ctx).await.map(Some)
  }

  /// Projects expressions while preserving a sparse selection over the input.
  ///
  /// Identity columns move their input lane unchanged, while an expression
  /// column is evaluated only for selected physical rows and padded with `NULL`
  /// elsewhere so the output selection keeps pointing at the same physical
  /// indices.
  async fn project_sparse<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<DataChunk> {
    let physical_row_cnt = chunk.physical_row_len();
    let active_li = match chunk.sel_row_li() {
      None => vec![true; physical_row_cnt],
      Some(sel_row_li) => {
        let mut active_li = vec![false; physical_row_cnt];
        for &row in sel_row_li {
          if let Some(active) = active_li.get_mut(row as usize) {
            *active = true;
          }
        }
        active_li
      }
    };
    let mut out_slot_li: Vec<Option<ColumnVec>> = Vec::with_capacity(self.item_li.len());
    let mut datum_li = Vec::with_capacity(chunk.col_len());
    let mut value_li = vec![OwnedDatum::Null; chunk.col_len()];
    for (out_col, item) in self.item_li.iter().enumerate() {
      let ty = self.out_ty.get(out_col).copied().ok_or(Error::RowWidth)?;
      if let ScalarExpr::Col(col) = item
        && chunk.lane(*col).is_some_and(|lane| lane.ty() == ty)
      {
        out_slot_li.push(None);
        continue;
      }
      let needs_row = item.needs_row();
      let mut lane = ColumnVec::with_capacity(ty, physical_row_cnt);
      for (physical, active) in active_li.iter().copied().enumerate() {
        if !active {
          lane.push_null()?;
          continue;
        }
        let value = if needs_row {
          value_li.fill(OwnedDatum::Null);
          for col in 0..value_li.len() {
            if let Some(value) = chunk.physical_owned(physical, col)
              && let Some(slot) = value_li.get_mut(col)
            {
              *slot = value;
            }
          }
          eval_row_async(ctx, |ctx| item.eval_in(&value_li, ctx)).await?
        } else {
          chunk.physical_datum_li_into(physical, &mut datum_li)?;
          eval_row_async(ctx, |ctx| item.eval_with_col_li_in(&[], &datum_li, ctx)).await?
        };
        lane.push_datum(value.as_datum())?;
      }
      out_slot_li.push(Some(lane));
    }
    let (lane_li, row_cnt, sel_row_li) = chunk.take_lane_li();
    let mut input_slot_li: Vec<Option<ColumnVec>> = lane_li.into_iter().map(Some).collect();
    let mut last_use = vec![0usize; input_slot_li.len()];
    for (index, item) in self.item_li.iter().enumerate() {
      if let ScalarExpr::Col(col) = item
        && let Some(slot) = last_use.get_mut(*col)
      {
        *slot = index;
      }
    }
    let mut out_lane_li = Vec::with_capacity(self.out_ty.len());
    for (out_col, item) in self.item_li.iter().enumerate() {
      if let Some(lane) = out_slot_li.get_mut(out_col).and_then(Option::take) {
        out_lane_li.push(lane);
        continue;
      }
      let ScalarExpr::Col(col) = item else {
        return Err(Error::Invalid("projection slot is missing its lane"));
      };
      let slot = input_slot_li.get_mut(*col).ok_or(Error::RowWidth)?;
      let lane = if last_use.get(*col).copied() == Some(out_col) {
        slot.take().ok_or(Error::RowWidth)?
      } else {
        slot.as_ref().ok_or(Error::RowWidth)?.clone()
      };
      out_lane_li.push(lane);
    }
    DataChunk::from_lane_li(self.out_ty.clone(), out_lane_li, row_cnt, sel_row_li)
  }

  /// Expands set-returning items row by row into a dense output batch.
  async fn project_unnest<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    chunk: DataChunk,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<DataChunk> {
    let row_cnt = chunk.row_len();
    let needs_row = self.item_li.iter().any(ScalarExpr::needs_row);
    let mut datum_li = Vec::with_capacity(chunk.col_len());
    let mut value_li = vec![OwnedDatum::Null; chunk.col_len()];
    let mut out_row = vec![OwnedDatum::Null; self.out_ty.len()];
    let mut out = DataChunk::with_lane_capacity(self.out_ty.clone(), row_cnt);
    let mut emitted = 0usize;
    for row in 0..row_cnt {
      chunk.datum_li_into(row, &mut datum_li)?;
      if needs_row {
        value_li.fill(OwnedDatum::Null);
        for col in 0..value_li.len() {
          if let Some(value) = chunk.owned(row, col)
            && let Some(slot) = value_li.get_mut(col)
          {
            *slot = value;
          }
        }
      }
      let mut column_li = Vec::with_capacity(self.item_li.len());
      let mut spread_cnt = 0usize;
      for item in &self.item_li {
        let target = item.unnest_arg().unwrap_or(item);
        let value = if needs_row {
          eval_row_async(ctx, |ctx| target.eval_in(&value_li, ctx)).await?
        } else {
          eval_row_async(ctx, |ctx| target.eval_with_col_li_in(&[], &datum_li, ctx)).await?
        };
        if item.unnest_arg().is_some() {
          let item_li = unnest_item_li(value);
          spread_cnt = spread_cnt.max(item_li.len());
          column_li.push(ProjectColumn::Spread(item_li));
        } else {
          column_li.push(ProjectColumn::Scalar(value));
        }
      }
      for index in 0..spread_cnt {
        out_row.fill(OwnedDatum::Null);
        for (slot, column) in out_row.iter_mut().zip(&column_li) {
          *slot = match column {
            ProjectColumn::Scalar(value) => value.clone(),
            ProjectColumn::Spread(item_li) => {
              item_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
            }
          };
        }
        out.push_owned_li(&out_row)?;
        emitted = emitted.saturating_add(1);
      }
    }
    // A zero-width batch has no lane to publish through `push_owned_li`, so it
    // reports the rows actually spread above; a NULL or empty array spreads
    // zero rows. Every wider batch already tracks its exact row count.
    if self.out_ty.is_empty() {
      return DataChunk::with_row_cnt(Vec::new(), emitted);
    }
    Ok(out)
  }

  /// Whether every projection item is a column reference whose lane already
  /// carries the declared output type.
  fn all_identity_lane(&self, chunk: &DataChunk) -> bool {
    self
      .item_li
      .iter()
      .zip(&self.out_ty)
      .all(|(item, ty)| match item {
        ScalarExpr::Col(col) => chunk.lane(*col).is_some_and(|lane| lane.ty() == *ty),
        _ => false,
      })
  }

  /// Reuses the input lanes for an identity projection without copying values.
  fn project_identity(&self, chunk: DataChunk) -> Result<DataChunk> {
    let (lane_li, row_cnt, sel_row_li) = chunk.take_lane_li();
    let mut slot_li: Vec<Option<ColumnVec>> = lane_li.into_iter().map(Some).collect();
    let mut last_use = vec![0usize; slot_li.len()];
    for (index, item) in self.item_li.iter().enumerate() {
      if let ScalarExpr::Col(col) = item
        && let Some(slot) = last_use.get_mut(*col)
      {
        *slot = index;
      }
    }
    let mut out_lane_li = Vec::with_capacity(self.out_ty.len());
    for (index, item) in self.item_li.iter().enumerate() {
      let ScalarExpr::Col(col) = item else {
        return Err(Error::Invalid("identity projection requires column items"));
      };
      if *col >= slot_li.len() {
        return Err(Error::RowWidth);
      }
      let slot = slot_li.get_mut(*col).ok_or(Error::RowWidth)?;
      let lane = if last_use.get(*col).copied() == Some(index) {
        slot.take().ok_or(Error::RowWidth)?
      } else {
        slot.as_ref().ok_or(Error::RowWidth)?.clone()
      };
      out_lane_li.push(lane);
    }
    DataChunk::from_lane_li(self.out_ty.clone(), out_lane_li, row_cnt, sel_row_li)
  }

  /// Restarts the input scan.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()
  }
}

impl<B: KvClient> ExecutorMeta for ProjectExec<B> {
  fn name(&self) -> &'static str {
    "Project"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
