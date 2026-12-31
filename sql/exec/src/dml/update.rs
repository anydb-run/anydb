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

/// Catalog defaults may be volatile and cannot participate in speculative FK prefetch.
enum UpdateSet {
  Expr(Vec<(usize, ScalarExpr)>),
  Default(Vec<usize>),
}

/// `UPDATE` executor.
pub struct UpdateExec<B: KvStore> {
  out_ty: Vec<SqlType>,
  store: Rc<TableStore>,
  txn: SqlTxnHandle<B>,
  input: Box<PhysExec<B>>,
  cfg: Box<UpdateCfg>,
  /// Position in the full projection of each `cfg.projection` slot.
  proj_to_full: Box<[Option<usize>]>,
  assignment: UpdateSet,
  returning: Option<Box<ReturningSpec>>,
  check: Option<Box<Predicate>>,
  probe_li: Vec<UniqueProbe>,
  correlated: Option<Box<DmlCorrelatedSubquery<B>>>,
  touched: HashSet<Vec<u8>>,
  /// Rows this statement replaced.
  affected_cnt: usize,
  /// Streaming source rows drained one bounded batch at a time.
  source: DmlSourceState,
  /// Located rows of the active batch, drained one row at a time.
  batch_row_li: Vec<Option<LockedDmlRow>>,
  batch_cursor: usize,
  /// Destination keys produced by a primary-key or partition move; a later
  /// scan page must not revisit a row this statement already rewrote.
  moved_key: HashSet<Vec<u8>>,
  /// `RETURNING` rows waiting for a bounded batch.
  returning_row_li: Vec<DataRow>,
  returning_cursor: usize,
  /// Transaction xid fixed at statement begin.
  cur_xid: u64,
  begun: bool,
  flushed: bool,
  done: bool,
}

impl<B: KvStore> UpdateExec<B> {
  /// Creates the update operator.
  ///
  /// Unique index expressions are compiled once here, so a per-row
  /// replacement never parses the catalog bytes again.
  pub fn new(
    store: TableStore,
    txn: SqlTxnHandle<B>,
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
      assignment: UpdateSet::Expr(Vec::new()),
      returning: None,
      check: None,
      probe_li,
      correlated: None,
      touched: HashSet::default(),
      affected_cnt: 0,
      source: DmlSourceState::new(),
      batch_row_li: Vec::new(),
      batch_cursor: 0,
      moved_key: HashSet::default(),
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

  /// Attaches the assignments as `(row slot, expression)` pairs.
  pub fn with_assignment_li(mut self, set_li: Vec<(usize, ScalarExpr)>) -> Self {
    self.assignment = UpdateSet::Expr(set_li);
    self
  }

  /// Assigns catalog defaults only to rows that pass the locked predicate.
  pub fn with_default_assignment_li(mut self, slot_li: Vec<usize>) -> Self {
    self.assignment = UpdateSet::Default(slot_li);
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
    self.source.reset();
    self.batch_row_li.clear();
    self.batch_cursor = 0;
    self.moved_key.clear();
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

  /// Pulls and locks the next bounded batch of source rows.
  async fn fill_batch<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<bool> {
    let mut row_li = Vec::new();
    loop {
      while row_li.len() < DML_LOCK_BATCH_ROW_CNT {
        let Some(row) = self.source.next_row(&mut self.input, ctx).await? else {
          break;
        };
        row_li.push(row);
      }
      if row_li.is_empty() {
        return Ok(false);
      }
      let source_li = take(&mut row_li);
      let locked_li = {
        let store = self.store.as_ref();
        let cfg = self.cfg.as_ref();
        lock_dml_batch(
          host,
          DmlLockBatchReq {
            event: DmlEvent::Update,
            store,
            projection: &cfg.projection,
            pk_col_li: &cfg.pk_col_li,
            skip_key: Some(&self.moved_key),
          },
          source_li,
          &self.txn,
          ctx,
        )
        .await?
      };
      if !locked_li.is_empty() {
        self.batch_row_li = locked_li.into_iter().map(Some).collect();
        self.batch_cursor = 0;
        self.prefetch_batch_fk(ctx, host).await?;
        return Ok(true);
      }
    }
  }

  /// Pre-locks distinct uncached parent FK keys across the active batch when
  /// assignments and predicates are pure and no `BEFORE UPDATE` trigger runs.
  async fn prefetch_batch_fk<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &self,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<()> {
    let UpdateSet::Expr(set_li) = &self.assignment else {
      return Ok(());
    };
    if !host.fk_enabled()
      || self.correlated.is_some()
      || host.has_before_update_trigger()
      || set_li.is_empty()
      || self.batch_row_li.len() <= 1
    {
      return Ok(());
    }
    if !set_li.iter().all(|(_, expr)| scalar_is_pure(expr))
      || self
        .cfg
        .where_pred
        .as_ref()
        .is_some_and(|pred| !pred_is_pure(pred))
    {
      return Ok(());
    }
    let has_handle_slot = self.cfg.pk_col_li.is_empty();
    let mut cand_li = Vec::with_capacity(self.batch_row_li.len());
    for entry in &self.batch_row_li {
      let Some(locked) = entry.as_ref() else {
        continue;
      };
      let src_proj: &[ColId] = match locked.target.as_ref() {
        Some(target) => target.projection.as_slice(),
        None => self.cfg.projection.as_slice(),
      };
      let old_proj = project_row(&locked.fresh.row.value_li, src_proj);
      let extra = from_extra(&locked.old_row, self.cfg.projection.len(), has_handle_slot);
      let mut eval_row = old_proj.clone();
      eval_row.extend_from_slice(extra);
      if let Some(where_pred) = &self.cfg.where_pred
        && !eval_pred_row(ctx, where_pred, &eval_row).await?
      {
        continue;
      }
      let mut new_row = old_proj;
      for (slot, expr) in set_li {
        let value = eval_expr_row(ctx, expr, &eval_row).await?;
        let value = match self.cfg.projection.get(*slot) {
          Some(col_id) => host.coerce_value(self.store.as_ref(), *col_id, value)?,
          None => value,
        };
        if let Some(dst) = new_row.get_mut(*slot) {
          *dst = value;
        }
      }
      cand_li.push(new_row);
    }
    if !cand_li.is_empty() {
      let row_ref_li: Vec<&[OwnedDatum]> = cand_li.iter().map(Vec::as_slice).collect();
      let view = (self.store.as_ref(), self.cfg.projection.as_slice());
      host
        .prefetch_fk_batch(DmlEvent::Update, &row_ref_li, view)
        .await?;
    }
    Ok(())
  }

  /// Pulls the next batch through an explicit host implementation.
  ///
  /// The source streams in bounded chunks, each chunk locks its rows in one
  /// batched round, rows then pass through the write path one at a time, and
  /// `RETURNING` output drains in bounded batches.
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
        ctx.checkpoint().await?;
        let mut txn = self.txn.lease().map_err(Error::from)?;
        ensure_txn_xid(&mut txn).await?
      };
    }
    let cur_xid = self.cur_xid;
    let mut out = Vec::new();
    loop {
      if self.batch_cursor >= self.batch_row_li.len() && !self.fill_batch(ctx, host).await? {
        if !self.flushed {
          self.flushed = true;
          host.after_stmt(DmlEvent::Update).await?;
          return take_returning_batch(
            &mut self.returning_row_li,
            &mut self.returning_cursor,
            &self.out_ty,
            &mut self.done,
          );
        }
        self.done = true;
        return take_returning_batch(
          &mut self.returning_row_li,
          &mut self.returning_cursor,
          &self.out_ty,
          &mut self.done,
        );
      }
      while self.batch_cursor < self.batch_row_li.len() {
        ctx.checkpoint().await?;
        let index = self.batch_cursor;
        self.batch_cursor = self.batch_cursor.saturating_add(1);
        let Some(LockedDmlRow {
          old_row,
          target,
          routed_pk,
          handle: old_handle,
          fresh,
        }) = self.batch_row_li.get_mut(index).and_then(Option::take)
        else {
          continue;
        };
        let has_handle_slot = self.cfg.pk_col_li.is_empty();
        let extra = from_extra(&old_row, self.cfg.projection.len(), has_handle_slot);
        let (src_store, src_proj, src_pk): (&TableStore, &[ColId], &[ColId]) = match target.as_ref()
        {
          Some(route_target) => (
            &route_target.store,
            route_target.projection.as_slice(),
            routed_pk
              .as_deref()
              .unwrap_or(self.cfg.pk_col_li.as_slice()),
          ),
          None => (
            self.store.as_ref(),
            self.cfg.projection.as_slice(),
            self.cfg.pk_col_li.as_slice(),
          ),
        };
        let full = src_store.full_projection();
        let old_key = src_store.row_key(&old_handle);
        // A later join match for a row this statement already updated must
        // not re-read it, re-evaluate `WHERE`/`SET`, or fire row hooks again.
        if self.touched.contains(old_key.as_slice()) {
          continue;
        }
        let fresh = if host.cascade_mutated_table(src_store.meta().phys_table_id) {
          let Some(latest) =
            after_cascade(&self.txn, src_store, &old_key, &full, fresh, ctx).await?
          else {
            continue;
          };
          latest
        } else {
          fresh.row
        };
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
        match &self.assignment {
          UpdateSet::Expr(set_li) => {
            for (slot, expr) in set_li {
              let value = eval_expr_row(ctx, expr, &eval_row).await?;
              let value = match self.cfg.projection.get(*slot) {
                Some(col_id) => host.coerce_value(self.store.as_ref(), *col_id, value)?,
                None => value,
              };
              if let Some(dst) = new_row.get_mut(*slot) {
                *dst = value;
              }
            }
          }
          UpdateSet::Default(slot_li) => {
            let store = self.store.as_ref();
            for &slot in slot_li {
              let Some((&id, dst)) = self.cfg.projection.get(slot).zip(new_row.get_mut(slot))
              else {
                return Err(Error::Invalid("default assignment is not projected"));
              };
              let col = store
                .meta()
                .column(id)
                .ok_or(Error::Invalid("default column is missing"))?;
              *dst = eval_default_cell(host, store, id, col.default_val.as_ref()).await?;
            }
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
        if !self.touched.insert(old_key) {
          continue;
        }
        host
          .compute_generated_col_li(DmlEvent::Update, &mut check_row, row_view)
          .await?;
        // A routed child renames or reorders its columns, so every clause bound
        // against the parent order observes the row projected back first.
        let parent_check_row = (full != src_proj || src_proj != self.cfg.projection.as_slice())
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
        if host.fk_enabled() {
          host
            .validate_fk(
              DmlEvent::Update,
              Some((&old_handle, &fresh.row)),
              &check_row,
              row_view,
            )
            .await?;
        }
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
          let dest_row = project_into(&dest_full, &target.projection, check_view, &target.store);
          let dest_pk = remap_pk_col_li(src_proj, &target.projection, src_pk);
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
          ctx.checkpoint().await?;
          let mut txn = self.txn.lease().map_err(Error::from)?;
          txn.set_schema_fence(target.fence);
          host.track_predicate_epoch(&mut txn, &target.store).await?;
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
          ensure_txn_xid(&mut txn).await?;
          target
            .store
            .insert(&mut txn, &new_handle, &value_li)
            .map_err(Error::from)?;
          drop(txn);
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
          ctx.checkpoint().await?;
          let mut txn = self.txn.lease().map_err(Error::from)?;
          if let Some(target) = &route {
            txn.set_schema_fence(target.fence);
          }
          host.track_predicate_epoch(&mut txn, store).await?;
          // A routed child maintains its own unique indexes, compiled against
          // the child's full projection rather than the parent column order.
          let child_probe;
          let probe_li = if route.is_some() {
            child_probe = compile_probe_li(src_store, full.as_slice())?;
            child_probe.as_slice()
          } else {
            self.probe_li.as_slice()
          };
          let updated = replace_row(
            &ReplaceSpec {
              store,
              projection: src_proj,
              pk_col_li: src_pk,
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
        if moved_cross || stored_handle != old_handle {
          let new_key = store.row_key(&stored_handle);
          let old_key = src_store.row_key(&old_handle);
          if new_key != old_key {
            self.moved_key.insert(new_key);
          }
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
        if host.fk_enabled() {
          host
            .apply_fk_cascade(DmlEvent::Update, Some(&fresh.row), &check_row, row_view)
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
            Some(ReturningSys {
              table_oid: src_store.meta().pg_oid,
              xmin: fresh.xmin,
              xmax: cur_xid,
            }),
            Some(ReturningSys {
              table_oid: store.meta().pg_oid,
              xmin: cur_xid,
              xmax: cur_xid,
            }),
          )
          .with_extra(extra),
          ctx,
        )
        .await?;
        self.returning_row_li.append(&mut out);
        if pending_returning_row(&self.returning_row_li, self.returning_cursor)
          >= DEFAULT_CHUNK_ROW_CNT
        {
          return take_returning_batch(
            &mut self.returning_row_li,
            &mut self.returning_cursor,
            &self.out_ty,
            &mut self.done,
          );
        }
      }
      self.batch_row_li.clear();
      self.batch_cursor = 0;
    }
  }
}

impl<B: KvStore> ExecutorMeta for UpdateExec<B> {
  fn name(&self) -> &'static str {
    "Update"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

fn scalar_is_pure(expr: &ScalarExpr) -> bool {
  match expr {
    ScalarExpr::Const(_) | ScalarExpr::Col(_) => true,
    ScalarExpr::Bound(bound) => expr_is_pure(&PlanIr::as_ref(&bound.plan), bound.expr),
    ScalarExpr::ColOffset { inner, .. } => scalar_is_pure(inner),
    ScalarExpr::LaneBound(lane) => scalar_is_pure(&lane.inner),
    ScalarExpr::Unnest(inner) => scalar_is_pure(inner),
  }
}

fn pred_is_pure(pred: &Predicate) -> bool {
  match pred {
    Predicate::Always(_) => true,
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) | Predicate::Bound(expr) => {
      scalar_is_pure(expr)
    }
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => scalar_is_pure(left) && scalar_is_pure(right),
    Predicate::In { expr, value_li, .. } => {
      scalar_is_pure(expr) && value_li.iter().all(scalar_is_pure)
    }
    Predicate::And(pred_li) | Predicate::Or(pred_li) => pred_li.iter().all(pred_is_pure),
    Predicate::Not(inner) => pred_is_pure(inner),
  }
}
