/// Primary-key columns of a store, falling back to its handle column.
pub(crate) fn declared_pk_col_li(store: &TableStore) -> Vec<ColId> {
  pk_col_li(store.meta()).map_or_else(|| vec![store.handle_col()], <[ColId]>::to_vec)
}

/// Static target of one row replacement.
struct ReplaceSpec<'a> {
  store: &'a TableStore,
  projection: &'a [ColId],
  /// Primary-key columns in key order.
  pk_col_li: &'a [ColId],
  /// Unique indexes maintained for the target.
  probe_li: &'a [UniqueProbe],
}

/// Replaces one row, moving it when the assignments changed the handle.
///
/// `fresh` is the latest committed payload read under the write lock, decoded
/// against the full table projection. The replacement merges the assigned
/// columns over that payload, so a projection narrower than the table never
/// falls back to the catalog default for an untouched column. Returns `false`
/// when the row no longer exists.
async fn replace_row<D: SqlDialect, P: SysViewHostSpi>(
  spec: &ReplaceSpec<'_>,
  txn: &mut SqlTxn,
  old_handle: &Handle,
  new_row: &[OwnedDatum],
  fresh: &FreshRow,
  ctx: &mut ExecContext<D, P>,
) -> Result<bool> {
  let full = spec.store.full_projection();
  let (value_li, probe_row) = if spec.projection == full.as_slice() {
    (value_li_of(spec.projection, new_row), new_row.to_vec())
  } else {
    let mut merged = fresh.value_li.clone();
    for (col, value) in spec.projection.iter().zip(new_row) {
      if let Some(slot) = merged.iter_mut().find(|(id, _)| id == col) {
        slot.1 = value.clone();
      }
    }
    let row = merged.iter().map(|(_, value)| value.clone()).collect();
    (merged, row)
  };
  // A secondary unique key may collide even when the primary key did not
  // change, so both paths probe every maintained unique index once. The probe
  // keys are locked unless the transaction is optimistic and lock-free.
  if let Some((conflict, _)) = unique_conflict(
    spec.store,
    txn,
    ConflictProbe {
      probe_li: spec.probe_li,
      own_handle: Some(old_handle),
      row: (&probe_row, &full),
      locked: false,
    },
    ctx,
  )
  .await?
    && &conflict != old_handle
  {
    return Err(Error::DuplicateKey);
  }
  let new_handle = handle_of_row(spec.store, spec.projection, new_row, spec.pk_col_li)?;
  if &new_handle == old_handle {
    return ctx
      .race(
        spec
          .store
          .update_with_old(txn, old_handle, &value_li, Some(&fresh.raw)),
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
  if fresh_row(spec.store, txn, &new_handle, &full, ctx)
    .await?
    .is_some()
  {
    return Err(Error::DuplicateKey);
  }
  let deleted = ctx
    .race(
      spec
        .store
        .delete_with_old(txn, old_handle, Some(&fresh.raw)),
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
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
  /// Predicate re-evaluated against the freshly locked row (EPQ).
  pub where_pred: Option<Predicate>,
}

impl UpdateCfg {
  /// Builds a configuration over the full table projection.
  pub fn full(store: &TableStore, out_ty: Vec<SqlType>) -> Self {
    Self {
      projection: store.full_projection(),
      pk_col_li: declared_pk_col_li(store),
      out_ty,
      where_pred: None,
    }
  }
}

/// `UPDATE` executor.
pub struct UpdateExec {
  out_ty: Vec<SqlType>,
  store: Rc<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  input: Box<PhysExec>,
  cfg: Box<UpdateCfg>,
  set_li: Vec<(usize, ScalarExpr)>,
  returning: Option<Box<ReturningSpec>>,
  check: Option<Box<Predicate>>,
  probe_li: Vec<UniqueProbe>,
  touched: HashSet<Vec<u8>>,
  /// `ROWNUM` cap on the scanned rows, applied before any row is written.
  row_limit: Option<u64>,
  /// Rows this statement replaced.
  affected_cnt: usize,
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
      store: Rc::new(store),
      txn,
      input,
      cfg: Box::new(cfg),
      set_li: Vec::new(),
      returning: None,
      check: None,
      probe_li,
      touched: HashSet::default(),
      row_limit: None,
      affected_cnt: 0,
      done: false,
    })
  }

  /// Rows this statement replaced.
  #[inline]
  pub const fn affected_cnt(&self) -> usize {
    self.affected_cnt
  }

  /// Limits the statement to the first `limit` scanned rows (`ROWNUM`).
  pub const fn with_row_limit(mut self, limit: u64) -> Self {
    self.row_limit = Some(limit);
    self
  }

  /// Attaches the assignments as `(row slot, expression)` pairs.
  pub fn with_assignment_li(mut self, set_li: Vec<(usize, ScalarExpr)>) -> Self {
    self.set_li = set_li;
    self
  }

  /// Attaches the row-security `WITH CHECK` predicate of the target table.
  pub fn with_check(mut self, check: Predicate) -> Self {
    self.check = Some(Box::new(check));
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
    let store = Rc::clone(&self.store);
    let mut host = DmlHost::new(store.as_ref());
    self.next_chunk_with_host(ctx, &mut host).await
  }

  /// Pulls the next batch through an explicit host implementation.
  pub async fn next_chunk_with_host<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    host: &mut H,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    ensure_writable(&self.store)?;
    host.before_stmt(DmlEvent::Update).await?;
    let full = self.store.full_projection();
    // Snapshot the source rows before mutating so `UPDATE t SET pk = pk + 1`
    // cannot revisit rows it already rewrote.
    let mut input_row_li = collect_all_async(&mut self.input, ctx).await?;
    if let Some(limit) = self.row_limit {
      input_row_li.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    }
    let mut out = Vec::new();
    for old_row in input_row_li {
      ctx.checkpoint().await?;
      let old_handle = handle_of_row(
        &self.store,
        &self.cfg.projection,
        &old_row,
        &self.cfg.pk_col_li,
      )?;
      if !self.touched.insert(old_handle.encode_handle()) {
        return Err(Error::MultipleUpdateMatch);
      }
      // Lock first, then rebuild every clause over the latest committed row.
      // A concurrent writer that committed after the scan is therefore either
      // excluded by `WHERE` or updated from its new value, never overwritten
      // from a stale snapshot.
      let fresh = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        fresh_row(&self.store, &mut txn, &old_handle, &full, ctx).await?
      };
      let Some(fresh) = fresh else {
        continue;
      };
      let old_proj = project_row(&fresh.value_li, &self.cfg.projection);
      if let Some(where_pred) = &self.cfg.where_pred
        && !where_pred.matches_in(&old_proj, ctx)?
      {
        continue;
      }
      let mut new_row = old_proj.clone();
      for (slot, expr) in &self.set_li {
        let value = expr.eval_in(&old_proj, ctx)?;
        if let Some(dst) = new_row.get_mut(*slot) {
          *dst = value;
        }
      }
      let mut check_row: Vec<OwnedDatum> = fresh
        .value_li
        .iter()
        .map(|(_, value)| value.clone())
        .collect();
      for (col, value) in self.cfg.projection.iter().zip(&new_row) {
        if let Some(position) = full.iter().position(|item| item == col)
          && let Some(dst) = check_row.get_mut(position)
        {
          *dst = value.clone();
        }
      }
      if matches!(
        host.before_row(DmlEvent::Update, &mut check_row).await?,
        BeforeOutcome::Skip
      ) {
        continue;
      }
      host
        .compute_generated_col_li(DmlEvent::Update, &mut check_row)
        .await?;
      if !host
        .validate_check_constraint_li(DmlEvent::Update, &check_row)
        .await?
      {
        return Err(Error::Invalid("check constraint violated"));
      }
      host.validate_row(&full, &check_row)?;
      if let Some(check) = &self.check
        && !check.matches_in(&check_row, ctx)?
      {
        return Err(Error::PolicyViolation);
      }
      // A `BEFORE` rewrite or generated column must reach the assignment row.
      for (col, value) in self.cfg.projection.iter().zip(new_row.iter_mut()) {
        if let Some(position) = full.iter().position(|item| item == col)
          && let Some(source) = check_row.get(position)
        {
          *value = source.clone();
        }
      }
      let target_store = host.route_partition(DmlEvent::Update, &check_row)?;
      let default_store: &TableStore = &self.store;
      let store = target_store.as_ref().unwrap_or(default_store);
      let crossing = target_store
        .as_ref()
        .is_some_and(|target| target.meta().phys_table_id != self.store.meta().phys_table_id);
      host
        .validate_fk(DmlEvent::Update, Some(&fresh.row), &check_row)
        .await?;
      let updated = if crossing {
        // A partition change is a delete from the old child followed by an
        // insert into the new one. Replacing through the new store would leave
        // the old partition row behind.
        let new_handle = handle_of_row(
          store,
          &self.cfg.projection,
          &new_row,
          &self.cfg.pk_col_li,
        )?;
        let target_full = store.full_projection();
        let value_li =
          moved_value_li(&fresh, &self.cfg.projection, &new_row, &target_full);
        let probe_row: Vec<OwnedDatum> = value_li
          .iter()
          .map(|(_, value)| value.clone())
          .collect();
        let target_probe_li = compile_probe_li(store, &target_full)?;
        let mut txn = ctx.race(self.txn.lock()).await?;
        if fresh_row(store, &mut txn, &new_handle, &target_full, ctx)
          .await?
          .is_some()
        {
          return Err(Error::DuplicateKey);
        }
        // The destination partition maintains its own unique indexes, so the
        // moved row must not collide with an existing secondary key there.
        if unique_conflict(
          store,
          &mut txn,
          ConflictProbe {
            probe_li: &target_probe_li,
            own_handle: Some(&new_handle),
            row: (&probe_row, &target_full),
            locked: false,
          },
          ctx,
        )
        .await?
        .is_some()
        {
          return Err(Error::DuplicateKey);
        }
        let deleted = ctx
          .race(
            self
              .store
              .delete_with_old(&mut txn, &old_handle, Some(&fresh.raw)),
          )
          .await?
          .map_err(Error::Store)?;
        if !deleted {
          false
        } else {
          store
            .insert(&mut txn, &new_handle, &value_li)
            .map_err(Error::Store)?;
          true
        }
      } else {
        let mut txn = ctx.race(self.txn.lock()).await?;
        replace_row(
          &ReplaceSpec {
            store,
            projection: &self.cfg.projection,
            pk_col_li: &self.cfg.pk_col_li,
            probe_li: &self.probe_li,
          },
          &mut txn,
          &old_handle,
          &new_row,
          &fresh,
          ctx,
        )
        .await?
      };
      if !updated {
        continue;
      }
      // The storage write succeeded, so index maintenance now observes a
      // durable row instead of a rejected proposal.
      host
        .maintain_custom_index(DmlEvent::Update, Some(&fresh.row), &check_row)
        .await?;
      self.affected_cnt = self.affected_cnt.saturating_add(1);
      host
        .after_row(DmlEvent::Update, Some(&fresh.row), &check_row)
        .await?;
      push_returning_row(
        &mut out,
        self.returning.as_deref(),
        &old_proj,
        &new_row,
        BareSide::New,
        ctx,
      )?;
    }
    host.after_stmt(DmlEvent::Update).await?;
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
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
  /// Predicate re-evaluated against the freshly locked row (EPQ).
  pub where_pred: Option<Predicate>,
}

impl DeleteCfg {
  /// Builds a configuration over the full table projection.
  pub fn full(store: &TableStore, out_ty: Vec<SqlType>) -> Self {
    Self {
      projection: store.full_projection(),
      pk_col_li: declared_pk_col_li(store),
      out_ty,
      where_pred: None,
    }
  }
}

/// `DELETE` executor.
pub struct DeleteExec {
  out_ty: Vec<SqlType>,
  store: Rc<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  input: Box<PhysExec>,
  cfg: Box<DeleteCfg>,
  returning: Option<Box<ReturningSpec>>,
  /// `ROWNUM` cap on the scanned rows, applied before any row is deleted.
  row_limit: Option<u64>,
  /// Rows this statement deleted.
  affected_cnt: usize,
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
      store: Rc::new(store),
      txn,
      input,
      cfg: Box::new(cfg),
      returning: None,
      row_limit: None,
      affected_cnt: 0,
      done: false,
    }
  }

  /// Rows this statement deleted.
  #[inline]
  pub const fn affected_cnt(&self) -> usize {
    self.affected_cnt
  }

  /// Limits the statement to the first `limit` scanned rows (`ROWNUM`).
  pub const fn with_row_limit(mut self, limit: u64) -> Self {
    self.row_limit = Some(limit);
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
    let store = Rc::clone(&self.store);
    let mut host = DmlHost::new(store.as_ref());
    self.next_chunk_with_host(ctx, &mut host).await
  }

  /// Pulls the next batch through an explicit host implementation.
  pub async fn next_chunk_with_host<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    host: &mut H,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    ensure_writable(&self.store)?;
    host.before_stmt(DmlEvent::Delete).await?;
    let full = self.store.full_projection();
    let mut row_li = collect_all_async(&mut self.input, ctx).await?;
    if let Some(limit) = self.row_limit {
      row_li.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    }
    let mut out = Vec::new();
    for old_row in row_li {
      ctx.checkpoint().await?;
      let handle = handle_of_row(
        &self.store,
        &self.cfg.projection,
        &old_row,
        &self.cfg.pk_col_li,
      )?;
      let fresh = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        fresh_row(&self.store, &mut txn, &handle, &full, ctx).await?
      };
      let Some(fresh) = fresh else {
        continue;
      };
      let old_proj = project_row(&fresh.value_li, &self.cfg.projection);
      if let Some(where_pred) = &self.cfg.where_pred
        && !where_pred.matches_in(&old_proj, ctx)?
      {
        continue;
      }
      let mut old_full = fresh.row.clone();
      if matches!(
        host.before_row(DmlEvent::Delete, &mut old_full).await?,
        BeforeOutcome::Skip
      ) {
        continue;
      }
      host
        .compute_generated_col_li(DmlEvent::Delete, &mut old_full)
        .await?;
      if !host
        .validate_check_constraint_li(DmlEvent::Delete, &old_full)
        .await?
      {
        return Err(Error::Invalid("check constraint violated"));
      }
      let target_store = host.route_partition(DmlEvent::Delete, &old_full)?;
      let default_store: &TableStore = &self.store;
      let store = target_store.as_ref().unwrap_or(default_store);
      host
        .validate_fk(DmlEvent::Delete, Some(&fresh.row), &old_full)
        .await?;
      let deleted = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        ctx
          .race(store.delete_with_old(&mut txn, &handle, Some(&fresh.raw)))
          .await?
          .map_err(Error::Store)?
      };
      if !deleted {
        continue;
      }
      // Index maintenance observes a durable deletion only.
      host
        .maintain_custom_index(DmlEvent::Delete, Some(&fresh.row), &old_full)
        .await?;
      self.affected_cnt = self.affected_cnt.saturating_add(1);
      host
        .after_row(DmlEvent::Delete, Some(&fresh.row), &old_full)
        .await?;
      let new_row = vec![OwnedDatum::Null; old_proj.len()];
      push_returning_row(
        &mut out,
        self.returning.as_deref(),
        &old_proj,
        &new_row,
        BareSide::Old,
        ctx,
      )?;
    }
    host.after_stmt(DmlEvent::Delete).await?;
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

/// Selected `MERGE` action, per-branch `USING` filter, `WITH CHECK` predicate
/// and the clause condition that selected it.
type PickedAction = (
  MergeActionSpec,
  Option<Predicate>,
  Option<Predicate>,
  Option<Predicate>,
  Option<Predicate>,
);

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
  /// Oracle post-update `DELETE WHERE` predicate over `updated target ++ source`.
  ///
  /// The row is deleted only when the predicate is `TRUE`; `FALSE` and `NULL`
  /// both keep the update.
  pub delete_where: Option<Predicate>,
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
  /// `RETURNING` output types.
  pub out_ty: Vec<SqlType>,
  /// Predicate re-evaluated against the freshly locked row (EPQ).
  pub where_pred: Option<Predicate>,
}

impl MergeCfg {
  /// Builds a configuration over the full target projection.
  pub fn full(store: &TableStore, out_ty: Vec<SqlType>) -> Self {
    Self {
      target_projection: store.full_projection(),
      pk_col_li: declared_pk_col_li(store),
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
  condition: Option<&'a Predicate>,
  /// Post-update `DELETE WHERE` predicate of an Oracle `MERGE`.
  delete_where: Option<&'a Predicate>,
}

/// PG 19 `MERGE` executor.
pub struct MergeExec {
  out_ty: Vec<SqlType>,
  store: Rc<TableStore>,
  txn: Rc<Mutex<SqlTxn>>,
  target: Box<PhysExec>,
  source: Box<PhysExec>,
  on: Predicate,
  when_li: Vec<MergeWhen>,
  cfg: Box<MergeCfg>,
  returning: Option<Box<ReturningSpec>>,
  using_filter: Option<Predicate>,
  branch_using_update: Option<Predicate>,
  branch_using_delete: Option<Predicate>,
  probe_li: Vec<UniqueProbe>,
  done: bool,
}
