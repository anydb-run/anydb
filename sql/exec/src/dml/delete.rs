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
    self.done = false;
    Ok(())
  }

  /// Store handle the statement writes through.
  pub fn store_handle(&self) -> Rc<TableStore> {
    Rc::clone(&self.store)
  }

  /// Pulls the next batch through an explicit host implementation.
  pub async fn next_chunk_with_host<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<Option<DataChunk>> {
    if self.done {
      return Ok(None);
    }
    self.done = true;
    ensure_writable(&self.store)?;
    host.before_stmt(DmlEvent::Delete).await?;
    let cur_xid = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn_xid(&txn)
    };
    let mut row_li = collect_all_async(&mut self.input, ctx).await?;
    if let Some(limit) = self.row_limit {
      row_li.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
    }
    let mut out = Vec::new();
    for old_row in row_li {
      ctx.checkpoint().await?;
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
          .before_row(
            DmlEvent::Delete,
            &mut old_full,
            Some(&fresh.row),
            row_view,
          )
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
      let store = route
        .as_ref()
        .map_or(default_store, |target| &target.store);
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
          .map_err(Error::Store)?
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
    }
    host.after_stmt(DmlEvent::Delete).await?;
    if out.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_iter(self.out_ty.clone(), out)?))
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
