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
pub struct DeleteExec<B: KvClient = TiKvClient> {
  out_ty: Vec<SqlType>,
  store: Rc<TableStore>,
  txn: Rc<Mutex<SqlTxn<B>>>,
  input: Box<PhysExec<B>>,
  cfg: Box<DeleteCfg>,
  returning: Option<Box<ReturningSpec>>,
  correlated: Option<Box<DmlCorrelatedSubquery<B>>>,
  /// `ROWNUM` cap on the scanned rows, applied before any row is deleted.
  row_limit: Option<u64>,
  /// Rows this statement deleted.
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

impl<B: KvClient> DeleteExec<B> {
  /// Creates the delete operator.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    input: Box<PhysExec<B>>,
    cfg: DeleteCfg,
  ) -> Self {
    Self {
      out_ty: cfg.out_ty.clone(),
      store: Rc::new(store),
      txn,
      input,
      cfg: Box::new(cfg),
      returning: None,
      correlated: None,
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

  /// Attaches the correlated subqueries re-evaluated against every locked row.
  #[must_use]
  pub fn with_correlated(mut self, corr: DmlCorrelatedSubquery<B>) -> Self {
    self.correlated = Some(Box::new(corr));
    self
  }

  /// Restarts the input scan and the statement counters.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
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
  /// The source materializes once under `work_mem`, rows stream through the
  /// delete path one at a time, and `RETURNING` output drains in bounded
  /// batches.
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
      host.before_stmt(DmlEvent::Delete).await?;
      self.cur_xid = {
        let txn = ctx.race(self.txn.lock()).await?;
        txn_xid(&txn)
      };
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
        .ok_or(Error::Invalid("delete source is missing"))?;
      let old_row = take(&mut source_li[self.source_cursor]);
      self.source_cursor = self.source_cursor.saturating_add(1);
      let has_handle_slot = self.cfg.pk_col_li.is_empty();
      let scanned = old_row
        .get(..self.cfg.projection.len())
        .unwrap_or(old_row.as_slice());
      let extra = from_extra(&old_row, self.cfg.projection.len(), has_handle_slot);
      // The scanned row carries the partition key, so the physical child is
      // known before the parent (which owns no rows) is locked. A scan taken
      // directly from `self.store` falls back to it when the child lacks the
      // row.
      let scan_view = (self.store.as_ref(), self.cfg.projection.as_slice());
      let route_in = host.route_partition(DmlEvent::Delete, scanned, scan_view)?;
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
      let Some((src_store, src_proj, _src_pk, handle, fresh)) = located else {
        continue;
      };
      let stored_full = src_store.full_projection();
      let row_view = (src_store, stored_full.as_slice());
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
      let mut old_full = fresh.row.clone();
      if matches!(
        host
          .before_row(DmlEvent::Delete, &mut old_full, Some(&fresh.row), row_view,)
          .await?,
        BeforeOutcome::Skip
      ) {
        continue;
      }
      host
        .compute_generated_col_li(DmlEvent::Delete, &mut old_full, row_view)
        .await?;
      if !host
        .validate_check_constraint_li(DmlEvent::Delete, &old_full, row_view)
        .await?
      {
        return Err(Error::Invalid("check constraint violated"));
      }
      let route = host.route_partition(DmlEvent::Delete, &old_full, row_view)?;
      let default_store: &TableStore = src_store;
      let store = route.as_ref().map_or(default_store, |target| &target.store);
      host
        .validate_fk(DmlEvent::Delete, Some(&fresh.row), &old_full, row_view)
        .await?;
      let deleted = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        if let Some(target) = &route {
          txn.set_schema_fence(target.fence);
        }
        ctx
          .race(store.delete_with_old(&mut txn, &handle, Some(&fresh.raw)))
          .await?
          .map_err(Error::from)?
      };
      if !deleted {
        continue;
      }
      // Index maintenance observes a durable deletion only.
      host
        .maintain_custom_index(
          DmlEvent::Delete,
          IndexHandle::new(&handle),
          store,
          Some(&fresh.row),
          &old_full,
        )
        .await?;
      host
        .capture_transition_row(DmlEvent::Delete, Some(&fresh.row), &old_full, row_view)
        .await?;
      self.affected_cnt = self.affected_cnt.saturating_add(1);
      host
        .after_row(DmlEvent::Delete, Some(&fresh.row), &old_full, row_view)
        .await?;
      let new_row = vec![OwnedDatum::Null; old_proj.len()];
      push_returning_row(
        &mut out,
        self.returning.as_deref(),
        &old_proj,
        &new_row,
        ReturningTail::new(
          BareSide::Old,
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
      host.after_stmt(DmlEvent::Delete).await?;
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

impl<B: KvClient> ExecutorMeta for DeleteExec<B> {
  fn name(&self) -> &'static str {
    "Delete"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
