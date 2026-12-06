/// Static target of one row replacement.
struct ReplaceSpec<'a> {
  store: &'a TableStore,
  projection: &'a [ColId],
  handle_slot: usize,
  handle_col: ColId,
}

/// Replaces one row, moving it when the assignments changed the handle.
///
/// Returns `false` when the row no longer exists. A projection narrower than
/// the table is merged over the stored row first, so columns the statement did
/// not write keep their value instead of falling back to the catalog default.
async fn replace_row<D: SqlDialect, P: SysViewHostSpi>(
  spec: &ReplaceSpec<'_>,
  probe_li: &[UniqueProbe],
  txn: &mut SqlTxn,
  old_handle: &Handle,
  new_row: &[OwnedDatum],
  ctx: &mut ExecContext<D, P>,
) -> Result<bool> {
  let full = spec.store.full_projection();
  // Lock the current row before reading it so a pessimistic or READ COMMITTED
  // transaction re-reads the latest committed payload instead of a stale
  // snapshot. The fresh payload also feeds the index diff.
  let fresh_raw = if txn.can_pipeline() {
    None
  } else {
    let key = spec.store.row_key(old_handle);
    ctx
      .race(txn.get_for_update(&key, LockStrength::Update, LockWait::Block))
      .await?
      .map_err(Error::Store)?
  };
  if !txn.can_pipeline() && fresh_raw.is_none() {
    return Ok(false);
  }
  let (value_li, probe_row) = if spec.projection == full.as_slice() {
    (value_li_of(spec.projection, new_row), new_row.to_vec())
  } else {
    let Some(mut merged) = ctx
      .race(spec.store.get(txn, old_handle, &full))
      .await?
      .map_err(Error::Store)?
    else {
      return Ok(false);
    };
    for (col, value) in spec.projection.iter().zip(new_row) {
      if let Some(slot) = merged.iter_mut().find(|(id, _)| id == col) {
        slot.1 = value.clone();
      }
    }
    let row = merged.iter().map(|(_, value)| value.clone()).collect();
    (merged, row)
  };
  let probe_projection = full.as_slice();
  // A secondary unique key may collide even when the primary key did not
  // change, so both paths probe every maintained unique index once.
  if let Some((conflict, _)) = unique_conflict(
    spec.store,
    txn,
    probe_li,
    Some(old_handle),
    (&probe_row, probe_projection),
    ctx,
  )
  .await?
    && &conflict != old_handle
  {
    return Err(Error::DuplicateKey);
  }
  let new_handle = handle_of_row(spec.store, new_row, spec.handle_slot, spec.handle_col)?;
  if &new_handle == old_handle {
    return ctx
      .race(
        spec
          .store
          .update_with_old(txn, old_handle, &value_li, fresh_raw.as_deref()),
      )
      .await?
      .map_err(Error::Store);
  }
  if !txn.can_pipeline() {
    let key = spec.store.row_key(&new_handle);
    ctx
      .race(txn.lock_key_li(from_ref(&key), LockStrength::Update, LockWait::Block))
      .await?
      .map_err(Error::Store)?;
  }
  if ctx
    .race(spec.store.get(txn, &new_handle, &full))
    .await?
    .map_err(Error::Store)?
    .is_some()
  {
    return Err(Error::DuplicateKey);
  }
  let deleted = ctx
    .race(
      spec
        .store
        .delete_with_old(txn, old_handle, fresh_raw.as_deref()),
    )
    .await?
    .map_err(Error::Store)?;
  if !deleted {
    return Ok(false);
  }
  spec
    .store
    .insert(txn, &new_handle, &value_li)
    .map_err(Error::Store)?;
  Ok(true)
}

/// Static schema of one `UPDATE` target.
#[derive(Clone, Debug)]
pub struct UpdateCfg {
  /// Projected columns in row order; must cover every written column.
  pub projection: Vec<ColId>,
  /// Primary-key columns in key order (composite keys included).
  pub pk_col_li: Vec<ColId>,
  /// Single handle column; the first primary-key column.
  pub handle_col: ColId,
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
  /// Predicate re-evaluated against the freshly locked row (EPQ).
  pub where_pred: Option<Predicate>,
}

impl UpdateCfg {
  /// Builds a configuration over the full table projection.
  pub fn full(store: &TableStore, handle_col: ColId, out_ty: Vec<SqlType>) -> Self {
    Self {
      projection: store.full_projection(),
      pk_col_li: vec![handle_col],
      handle_col,
      out_ty,
      where_pred: None,
    }
  }
}

/// `UPDATE` executor.
pub struct UpdateExec {
  out_ty: Vec<SqlType>,
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  input: Box<PhysExec>,
  cfg: UpdateCfg,
  set_li: Vec<(usize, ScalarExpr)>,
  returning: Option<Box<ReturningSpec>>,
  check: Option<Predicate>,
  probe_li: Vec<UniqueProbe>,
  touched: HashSet<Vec<u8>>,
  done: bool,
}

impl UpdateExec {
  /// Creates the update operator.
  ///
  /// Unique index expressions are compiled once here, so a per-row
  /// replacement never parses the catalog bytes again.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    input: Box<PhysExec>,
    cfg: UpdateCfg,
  ) -> Result<Self> {
    let probe_li = compile_probe_li(&store, &store.full_projection())?;
    Ok(Self {
      out_ty: cfg.out_ty.clone(),
      store: Box::new(store),
      txn,
      input,
      cfg,
      set_li: Vec::new(),
      returning: None,
      check: None,
      probe_li,
      touched: HashSet::default(),
      done: false,
    })
  }

  /// Attaches the assignments as `(row slot, expression)` pairs.
  pub fn with_assignment_li(mut self, set_li: Vec<(usize, ScalarExpr)>) -> Self {
    self.set_li = set_li;
    self
  }

  /// Attaches the row-security `WITH CHECK` predicate of the target table.
  pub fn with_check(mut self, check: Predicate) -> Self {
    self.check = Some(check);
    self
  }

  /// Attaches a `RETURNING` projection.
  pub fn with_returning(mut self, returning: ReturningSpec) -> Self {
    self.returning = Some(Box::new(returning));
    self
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    ensure_writable(&self.store)?;
    let handle_slot = handle_slot(&self.cfg.projection, self.cfg.handle_col)?;
    // Snapshot the source rows before mutating so `UPDATE t SET pk = pk + 1`
    // cannot revisit rows it already rewrote.
    let input_row_li = collect_all_async(&mut self.input, ctx).await?;
    let mut out = Vec::new();
    for old_row in input_row_li {
      ctx.checkpoint().await?;
      let mut new_row = old_row.clone();
      for (slot, expr) in &self.set_li {
        let value = expr.eval_in(&old_row, ctx)?;
        if let Some(dst) = new_row.get_mut(*slot) {
          *dst = value;
        }
      }
      let old_handle = handle_of_row(&self.store, &old_row, handle_slot, self.cfg.handle_col)?;
      if !self.touched.insert(old_handle.encode_handle()) {
        return Err(Error::MultipleUpdateMatch);
      }
      {
        let full = self.store.full_projection();
        let check_row = if self.cfg.projection == full {
          new_row.clone()
        } else {
          let mut merged = {
            let mut txn = ctx.race(self.txn.lock()).await?;
            ctx
              .race(self.store.get(&mut txn, &old_handle, &full))
              .await?
              .map_err(Error::Store)?
              .map(|value_li| project_row(&value_li, &full))
              .unwrap_or_else(|| vec![OwnedDatum::Null; full.len()])
          };
          for (slot, col) in self.cfg.projection.iter().enumerate() {
            if let Some(position) = full.iter().position(|item| item == col)
              && let Some(value) = new_row.get(slot).cloned()
              && let Some(dst) = merged.get_mut(position)
            {
              *dst = value;
            }
          }
          merged
        };
        validate_not_null(&self.store, &check_row)?;
        if let Some(check) = &self.check
          && !check.matches_in(&check_row, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
      }
      let updated = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        replace_row(
          &ReplaceSpec {
            store: &self.store,
            projection: &self.cfg.projection,
            handle_slot,
            handle_col: self.cfg.handle_col,
          },
          &self.probe_li,
          &mut txn,
          &old_handle,
          &new_row,
          ctx,
        )
        .await?
      };
      if !updated {
        continue;
      }
      push_returning_row(
        &mut out,
        self.returning.as_deref(),
        &old_row,
        &new_row,
        BareSide::New,
        ctx,
      )?;
    }
    self.finish(out)
  }

  fn finish(&self, row_li: Vec<DataRow>) -> Result<Option<DataChunk>> {
    if row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

impl ExecutorMeta for UpdateExec {
  fn name(&self) -> &'static str {
    "Update"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Static schema of one `DELETE` target.
#[derive(Clone, Debug)]
pub struct DeleteCfg {
  /// Projected columns in row order.
  pub projection: Vec<ColId>,
  /// Primary-key columns in key order (composite keys included).
  pub pk_col_li: Vec<ColId>,
  /// Single handle column; the first primary-key column.
  pub handle_col: ColId,
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
  /// Predicate re-evaluated against the freshly locked row (EPQ).
  pub where_pred: Option<Predicate>,
}

impl DeleteCfg {
  /// Builds a configuration over the full table projection.
  pub fn full(store: &TableStore, handle_col: ColId, out_ty: Vec<SqlType>) -> Self {
    Self {
      projection: store.full_projection(),
      pk_col_li: vec![handle_col],
      handle_col,
      out_ty,
      where_pred: None,
    }
  }
}

/// `DELETE` executor.
pub struct DeleteExec {
  out_ty: Vec<SqlType>,
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  input: Box<PhysExec>,
  cfg: DeleteCfg,
  returning: Option<Box<ReturningSpec>>,
  done: bool,
}

impl DeleteExec {
  /// Creates the delete operator.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    input: Box<PhysExec>,
    cfg: DeleteCfg,
  ) -> Self {
    Self {
      out_ty: cfg.out_ty.clone(),
      store: Box::new(store),
      txn,
      input,
      cfg,
      returning: None,
      done: false,
    }
  }

  /// Attaches a `RETURNING` projection.
  pub fn with_returning(mut self, returning: ReturningSpec) -> Self {
    self.returning = Some(Box::new(returning));
    self
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    ensure_writable(&self.store)?;
    let handle_slot = handle_slot(&self.cfg.projection, self.cfg.handle_col)?;
    let row_li = collect_all_async(&mut self.input, ctx).await?;
    let mut out = Vec::new();
    for old_row in row_li {
      ctx.checkpoint().await?;
      let handle = handle_of_row(&self.store, &old_row, handle_slot, self.cfg.handle_col)?;
      let deleted = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        let fresh_raw = if txn.can_pipeline() {
          None
        } else {
          let key = self.store.row_key(&handle);
          ctx
            .race(txn.get_for_update(&key, LockStrength::Update, LockWait::Block))
            .await?
            .map_err(Error::Store)?
        };
        if !txn.can_pipeline() && fresh_raw.is_none() {
          false
        } else {
          ctx
            .race(
              self
                .store
                .delete_with_old(&mut txn, &handle, fresh_raw.as_deref()),
            )
            .await?
            .map_err(Error::Store)?
        }
      };
      if !deleted {
        continue;
      }
      let new_row = vec![OwnedDatum::Null; old_row.len()];
      push_returning_row(
        &mut out,
        self.returning.as_deref(),
        &old_row,
        &new_row,
        BareSide::Old,
        ctx,
      )?;
    }
    if out.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?))
  }
}

impl ExecutorMeta for DeleteExec {
  fn name(&self) -> &'static str {
    "Delete"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// One `MERGE` action.
#[derive(Clone, Debug)]
pub enum MergeActionSpec {
  /// `DO NOTHING`.
  Nothing,
  /// `UPDATE SET ...` over target row slots.
  Update {
    /// Target slot and replacement expression evaluated over target ++ source.
    set_li: Vec<(usize, ScalarExpr)>,
  },
  /// `INSERT (columns) VALUES (...)`.
  Insert {
    /// Target slots receiving a value.
    col_li: Vec<usize>,
    /// Expressions evaluated over the source row.
    value_li: Vec<ScalarExpr>,
  },
  /// `DELETE`.
  Delete,
}

/// Selected `MERGE` action, per-branch `USING` filter, and `WITH CHECK` predicate.
type PickedAction = (MergeActionSpec, Option<Predicate>, Option<Predicate>);

/// One bound `MERGE` `WHEN` clause.
#[derive(Clone, Debug)]
pub struct MergeWhen {
  /// Match side of the clause.
  pub matched: MergeMatch,
  /// Optional `AND` condition.
  pub condition: Option<Predicate>,
  /// Per-branch row-security `USING` predicate evaluated over the target row.
  pub using_filter: Option<Predicate>,
  /// Row-security `WITH CHECK` over the rewritten target row.
  pub check: Option<Predicate>,
  /// Action taken when the clause is selected.
  pub action: MergeActionSpec,
}

/// Static schema of one `MERGE` target.
#[derive(Clone, Debug)]
pub struct MergeCfg {
  /// Projected target columns in row order.
  pub target_projection: Vec<ColId>,
  /// Target primary-key columns in key order (composite keys included).
  pub pk_col_li: Vec<ColId>,
  /// Single handle column; the first primary-key column.
  pub target_handle_col: ColId,
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
  /// Predicate re-evaluated against the freshly locked row (EPQ).
  pub where_pred: Option<Predicate>,
}

impl MergeCfg {
  /// Builds a configuration over the full target projection.
  pub fn full(store: &TableStore, handle_col: ColId, out_ty: Vec<SqlType>) -> Self {
    Self {
      target_projection: store.full_projection(),
      pk_col_li: vec![handle_col],
      target_handle_col: handle_col,
      out_ty,
      where_pred: None,
    }
  }
}

/// Rows visible to one `MERGE` action.
struct MergeRow<'a> {
  target: Option<&'a DataRow>,
  source: Option<&'a DataRow>,
  combined: &'a [OwnedDatum],
  using_filter: Option<&'a Predicate>,
  check: Option<&'a Predicate>,
}

/// PG 19 `MERGE` executor.
pub struct MergeExec {
  out_ty: Vec<SqlType>,
  store: Box<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  target: Box<PhysExec>,
  source: Box<PhysExec>,
  on: Predicate,
  when_li: Vec<MergeWhen>,
  cfg: MergeCfg,
  returning: Option<Box<ReturningSpec>>,
  using_filter: Option<Predicate>,
  branch_using_update: Option<Predicate>,
  branch_using_delete: Option<Predicate>,
  probe_li: Vec<UniqueProbe>,
  done: bool,
}
