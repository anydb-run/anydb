/// Primary-key columns of a store, falling back to its handle column.
pub(crate) fn declared_pk_col_li(store: &TableStore) -> Vec<ColId> {
  pk_col_li(store.meta()).map_or_else(|| vec![store.handle_col()], <[ColId]>::to_vec)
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
pub struct UpdateExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  store: Rc<TableStore>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  input: Box<PhysExec<B>>,
  cfg: Box<UpdateCfg>,
  /// Position in the full projection of each `cfg.projection` slot.
  proj_to_full: Box<[Option<usize>]>,
  set_li: Vec<(usize, ScalarExpr)>,
  returning: Option<Box<ReturningSpec>>,
  check: Option<Box<Predicate>>,
  probe_li: Vec<UniqueProbe>,
  correlated: Option<Box<DmlCorrelatedSubquery<B>>>,
  touched: HashSet<Vec<u8>>,
  /// `ROWNUM` cap on the scanned rows, applied before any row is written.
  row_limit: Option<u64>,
  /// Rows this statement replaced.
  affected_cnt: usize,
  /// Materialized source rows, drained one row per pull window.
  source_li: Option<Vec<DataRow>>,
  source_cursor: usize,
  /// `RETURNING` rows waiting for a bounded batch.
  returning_row_li: Vec<DataRow>,
  returning_cursor: usize,
  /// Transaction xid fixed at statement begin.
  cur_xid: u32,
  begun: bool,
  flushed: bool,
  done: bool,
}

impl<B: KvClient> UpdateExec<B> {
  /// Creates the update operator.
  ///
  /// Unique index expressions are compiled once here, so a per-row
  /// replacement never parses the catalog bytes again.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    input: Box<PhysExec<B>>,
    cfg: UpdateCfg,
  ) -> Result<Self> {
    let full = store.full_projection();
    let probe_li = compile_probe_li(&store, &full)?;
    let proj_to_full = cfg
      .projection
      .iter()
      .map(|col| full.iter().position(|item| item == col))
      .collect::<Vec<_>>()
      .into_boxed_slice();
    Ok(Self {
      out_ty: cfg.out_ty.clone(),
      store: Rc::new(store),
      txn,
      input,
      cfg: Box::new(cfg),
      proj_to_full,
      set_li: Vec::new(),
      returning: None,
      check: None,
      probe_li,
      correlated: None,
      touched: HashSet::default(),
      row_limit: None,
      affected_cnt: 0,
      source_li: None,
      source_cursor: 0,
      returning_row_li: Vec::new(),
      returning_cursor: 0,
      cur_xid: 0,
      begun: false,
      flushed: false,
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

  /// Attaches the correlated subqueries re-evaluated against every locked row.
  #[must_use]
  pub fn with_correlated(mut self, corr: DmlCorrelatedSubquery<B>) -> Self {
    self.correlated = Some(Box::new(corr));
    self
  }

  /// Restarts the input scan and the statement counters.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.touched.clear();
    self.affected_cnt = 0;
    self.source_li = None;
    self.source_cursor = 0;
    self.returning_row_li.clear();
    self.returning_cursor = 0;
    self.cur_xid = 0;
    self.begun = false;
    self.flushed = false;
    self.done = false;
    Ok(())
  }

  /// Store handle the statement writes through.
  pub fn store_handle(&self) -> Rc<TableStore> {
    Rc::clone(&self.store)
  }

  /// Pulls the next batch through an explicit host implementation.
  ///
  /// The source snapshot materializes once under `work_mem`, rows stream
  /// through the write path one at a time, and `RETURNING` output drains in
  /// bounded batches.
  pub async fn next_chunk_with_host<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    if !self.begun {
      self.begun = true;
      ensure_writable(&self.store)?;
      host.before_stmt(DmlEvent::Update).await?;
      self.cur_xid = {
        let txn = ctx.race(self.txn.lock()).await?;
        txn_xid(&txn)
      };
      // Snapshot the source rows before mutating so `UPDATE t SET pk = pk + 1`
      // cannot revisit rows it already rewrote. The snapshot charges each row
      // against `work_mem` while collecting instead of after the fact.
      let mut source_li = collect_work_mem_async(&mut self.input, ctx, ctx.work_mem).await?;
      if let Some(limit) = self.row_limit {
        source_li.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
      }
      self.source_li = Some(source_li);
    }
    let cur_xid = self.cur_xid;
    let source_len = self.source_li.as_ref().map_or(0, Vec::len);
    let mut out = Vec::new();
    while self.source_cursor < source_len {
      ctx.checkpoint().await?;
      let source_li = self
        .source_li
        .as_mut()
        .ok_or(Error::Invalid("update source is missing"))?;
      let old_row = take(&mut source_li[self.source_cursor]);
      self.source_cursor = self.source_cursor.saturating_add(1);
      let has_handle_slot = self.cfg.pk_col_li.is_empty();
      let scanned = old_row
        .get(..self.cfg.projection.len())
        .unwrap_or(old_row.as_slice());
      let extra = from_extra(&old_row, self.cfg.projection.len(), has_handle_slot);
      // The scanned row carries the partition key, so routing resolves the
      // physical child before any lock is taken on a parent without rows. A
      // scan that already came from `self.store` falls back to it when the
      // routed child does not own the row.
      let scan_view = (self.store.as_ref(), self.cfg.projection.as_slice());
      let route_in = host.route_partition(DmlEvent::Update, scanned, scan_view)?;
      let mut located = None;
      if let Some(target) = route_in.as_ref() {
        let store = &target.store;
        let proj = target.projection.as_slice();
        let pk = remap_pk_col_li(
          &self.cfg.projection,
          &target.projection,
          &self.cfg.pk_col_li,
        );
        let full = store.full_projection();
        let handle = row_handle_of(store, proj, &old_row, &pk)?;
        let fresh = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          txn.set_schema_fence(target.fence);
          fresh_row(store, &mut txn, &handle, &full, ctx).await?
        };
        if let Some(fresh) = fresh {
          located = Some((store, proj, pk, handle, fresh));
        }
      }
      if located.is_none() {
        let store = self.store.as_ref();
        let proj = self.cfg.projection.as_slice();
        let pk = self.cfg.pk_col_li.clone();
        let full = store.full_projection();
        let handle = row_handle_of(store, proj, &old_row, &pk)?;
        let fresh = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          fresh_row(store, &mut txn, &handle, &full, ctx).await?
        };
        if let Some(fresh) = fresh {
          located = Some((store, proj, pk, handle, fresh));
        }
      }
      // Lock first, then rebuild every clause over the latest committed row.
      // A concurrent writer that committed after the scan is therefore either
      // excluded by `WHERE` or updated from its new value, never overwritten
      // from a stale snapshot.
      let Some((src_store, src_proj, src_pk, old_handle, fresh)) = located else {
        continue;
      };
      let full = src_store.full_projection();
      let row_view = (src_store, full.as_slice());
      let old_proj = project_row(&fresh.value_li, src_proj);
      let mut eval_row = old_proj.clone();
      eval_row.extend_from_slice(extra);
      if let Some(corr) = &mut self.correlated {
        corr.refresh(ctx, &eval_row).await?;
      }
      if let Some(where_pred) = &self.cfg.where_pred
        && !eval_pred_row(ctx, where_pred, &eval_row).await?
      {
        continue;
      }
      let mut new_row = old_proj.clone();
      for (slot, expr) in &self.set_li {
        let value = eval_expr_row(ctx, expr, &eval_row).await?;
        let value = match self.cfg.projection.get(*slot) {
          Some(col_id) => host.coerce_value(self.store.as_ref(), *col_id, value)?,
          None => value,
        };
        if let Some(dst) = new_row.get_mut(*slot) {
          *dst = value;
        }
      }
      let mut check_row: Vec<OwnedDatum> = fresh
        .value_li
        .iter()
        .map(|(_, value)| value.clone())
        .collect();
      if src_proj == self.cfg.projection.as_slice() {
        for (slot, value) in new_row.iter().enumerate() {
          if let Some(position) = self.proj_to_full[slot]
            && let Some(dst) = check_row.get_mut(position)
          {
            *dst = value.clone();
          }
        }
      } else {
        for (col, value) in src_proj.iter().zip(&new_row) {
          if let Some(position) = full.iter().position(|item| item == col)
            && let Some(dst) = check_row.get_mut(position)
          {
            *dst = value.clone();
          }
        }
      }
      if matches!(
        host
          .before_row(DmlEvent::Update, &mut check_row, Some(&fresh.row), row_view,)
          .await?,
        BeforeOutcome::Skip
      ) {
        continue;
      }
      // Only a row that survived the lock, `WHERE` and the `BEFORE` hook may
      // mark its handle. A later join match then skips it, following
      // PostgreSQL `UPDATE ... FROM` semantics.
      // The row key includes the physical table prefix, so two partitions of a
      // primary-key-less table never conflate their local `Handle::Int(1)`.
      if !self.touched.insert(src_store.row_key(&old_handle)) {
        continue;
      }
      host
        .compute_generated_col_li(DmlEvent::Update, &mut check_row, row_view)
        .await?;
      // A routed child renames or reorders its columns, so every clause bound
      // against the parent order observes the row projected back first.
      let parent_check_row = (src_proj != self.cfg.projection.as_slice())
        .then(|| parent_order_row(&full, src_proj, &check_row));
      let check_view: &[OwnedDatum] = parent_check_row.as_deref().unwrap_or(&check_row);
      if let Some(corr) = &mut self.correlated {
        corr.refresh(ctx, check_view).await?;
      }
      if !host
        .validate_check_constraint_li(DmlEvent::Update, &check_row, row_view)
        .await?
      {
        return Err(Error::Invalid("check constraint violated"));
      }
      match parent_check_row.as_deref() {
        // The plain target store already uses the parent column order.
        None => host.validate_row(&full, &check_row)?,
        Some(row) => host.validate_row(&self.cfg.projection, row)?,
      }
      if let Some(check) = &self.check
        && !eval_pred_row(ctx, check, check_view).await?
      {
        return Err(Error::PolicyViolation);
      }
      // A `BEFORE` rewrite or generated column must reach the assignment row.
      for (col, value) in src_proj.iter().zip(new_row.iter_mut()) {
        if let Some(position) = full.iter().position(|item| item == col)
          && let Some(source) = check_row.get(position)
        {
          *value = source.clone();
        }
      }
      let route = host.route_partition(DmlEvent::Update, &check_row, row_view)?;
      let source_phys = src_store.meta().phys_table_id;
      let crossing = route
        .as_ref()
        .is_some_and(|target| target.store.meta().phys_table_id != source_phys);
      let default_store: &TableStore = src_store;
      let store = route.as_ref().map_or(default_store, |target| &target.store);
      host
        .validate_fk(DmlEvent::Update, Some(&fresh.row), &check_row, row_view)
        .await?;
      let stored_handle;
      let mut moved_cross = false;
      if crossing {
        // A partition change is a delete from the old child followed by an
        // insert into the new one. Replacing through the new store would leave
        // the old partition row behind.
        let Some(target) = route.as_ref() else {
          return Err(Error::Invalid("partition route is missing"));
        };
        let dest_full = target.store.full_projection();
        let dest_row = project_into(&dest_full, &target.projection, &check_row, &target.store);
        let dest_pk = remap_pk_col_li(src_proj, &target.projection, &src_pk);
        let new_handle = if dest_pk.is_empty() {
          host.resolve_handle(&target.store, &dest_full, &dest_row, &dest_pk)?
        } else {
          handle_of_row(&target.store, &dest_full, &dest_row, &dest_pk)?
        };
        let value_li: Vec<(ColId, OwnedDatum)> = dest_full
          .iter()
          .copied()
          .zip(dest_row.iter().cloned())
          .collect();
        let target_probe_li = compile_probe_li(&target.store, &dest_full)?;
        let mut txn = ctx.race(self.txn.lock()).await?;
        txn.set_schema_fence(target.fence);
        if host
          .find_partial_unique(
            &mut txn,
            (
              &target.store,
              dest_full.as_slice(),
              dest_row.as_slice(),
              None,
              None,
              &[],
            ),
          )
          .await?
          .is_some()
        {
          return Err(Error::DuplicateKey);
        }
        if fresh_row(&target.store, &mut txn, &new_handle, &dest_full, ctx)
          .await?
          .is_some()
        {
          return Err(Error::DuplicateKey);
        }
        // The destination partition maintains its own unique indexes, so the
        // moved row must not collide with an existing secondary key there.
        if unique_conflict(
          &target.store,
          &mut txn,
          ConflictProbe {
            probe_li: &target_probe_li,
            own_handle: Some(&new_handle),
            row: (&dest_row, &dest_full),
            locked: false,
            prefetch: None,
            arbiter: ArbiterFilter::All,
          },
          ctx,
        )
        .await?
        .is_some()
        {
          return Err(Error::DuplicateKey);
        }
        let deleted = ctx
          .race(src_store.delete_with_old(&mut txn, &old_handle, Some(&fresh.raw)))
          .await?
          .map_err(Error::from)?;
        if !deleted {
          // A concurrent transaction removed the row after the lock read. The
          // move affects nothing, so no index, transition, trigger or
          // `RETURNING` hook may observe it.
          continue;
        }
        target
          .store
          .insert(&mut txn, &new_handle, &value_li)
          .map_err(Error::from)?;
        stored_handle = new_handle;
        moved_cross = true;
        // The source partition drops its secondary and custom entries.
        host
          .maintain_custom_index(
            DmlEvent::Delete,
            IndexHandle::new(&old_handle),
            src_store,
            Some(&fresh.row),
            &check_row,
          )
          .await?;
        host
          .maintain_custom_index(
            DmlEvent::Insert,
            IndexHandle::new(&stored_handle),
            &target.store,
            None,
            &dest_row,
          )
          .await?;
      } else {
        let mut txn = ctx.race(self.txn.lock()).await?;
        if let Some(target) = &route {
          txn.set_schema_fence(target.fence);
        }
        // A routed child maintains its own unique indexes, compiled against
        // the child's full projection rather than the parent column order.
        let child_probe;
        let probe_li = if route.is_some() {
          child_probe = compile_probe_li(src_store, full.as_slice())?;
          child_probe.as_slice()
        } else {
          self.probe_li.as_slice()
        };
        if host
          .find_partial_unique(
            &mut txn,
            (
              store,
              full.as_slice(),
              check_row.as_slice(),
              Some(&old_handle),
              None,
              &[],
            ),
          )
          .await?
          .is_some()
        {
          return Err(Error::DuplicateKey);
        }
        let updated = replace_row(
          &ReplaceSpec {
            store,
            projection: src_proj,
            pk_col_li: &src_pk,
            probe_li,
          },
          &mut txn,
          &old_handle,
          &new_row,
          &fresh,
          ctx,
        )
        .await?;
        let Some(updated) = updated else {
          continue;
        };
        // `replace_row` already moved a changed primary key and reports the
        // handle the row is stored under.
        stored_handle = updated;
      }
      if !moved_cross {
        // The storage write succeeded, so index maintenance now observes a
        // durable row instead of a rejected proposal.
        host
          .maintain_custom_index(
            DmlEvent::Update,
            IndexHandle::moved(&stored_handle, &old_handle),
            store,
            Some(&fresh.row),
            &check_row,
          )
          .await?;
      }
      host
        .capture_transition_row(DmlEvent::Update, Some(&fresh.row), &check_row, row_view)
        .await?;
      self.affected_cnt = self.affected_cnt.saturating_add(1);
      host
        .after_row(DmlEvent::Update, Some(&fresh.row), &check_row, row_view)
        .await?;
      if let Some(corr) = &mut self.correlated {
        // A correlated `RETURNING` subquery reads the same target plus `FROM`
        // row scope as the `WHERE` and assignment clauses.
        let mut refresh_row = new_row.clone();
        refresh_row.extend_from_slice(extra);
        corr.refresh(ctx, &refresh_row).await?;
      }
      push_returning_row(
        &mut out,
        self.returning.as_deref(),
        &old_proj,
        &new_row,
        ReturningTail::new(
          BareSide::New,
          ReturningSys {
            table_oid: store.meta().pg_oid,
            xmin: cur_xid,
            xmax: cur_xid,
          },
        )
        .with_extra(extra),
        ctx,
      )
      .await?;
      self.returning_row_li.append(&mut out);
      if self.pending_returning_row() >= DEFAULT_CHUNK_ROW_CNT {
        return self.take_returning_batch();
      }
    }
    if !self.flushed {
      self.flushed = true;
      host.after_stmt(DmlEvent::Update).await?;
      return self.take_returning_batch();
    }
    self.done = true;
    self.take_returning_batch()
  }

  /// Rows produced but not yet exposed by a `RETURNING` batch.
  fn pending_returning_row(&self) -> usize {
    self
      .returning_row_li
      .len()
      .saturating_sub(self.returning_cursor)
  }

  /// Moves the next bounded `RETURNING` batch out, or ends the statement.
  fn take_returning_batch(&mut self) -> Result<Option<DataChunk>> {
    match take_row_slice(&mut self.returning_row_li, &mut self.returning_cursor) {
      Some(row_li) => Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), row_li)?)),
      None => {
        self.done = true;
        Ok(None)
      }
    }
  }
}

impl<B: KvClient> ExecutorMeta for UpdateExec<B> {
  fn name(&self) -> &'static str {
    "Update"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
