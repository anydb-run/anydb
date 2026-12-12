impl<B: KvClient> InsertExec<B> {
  /// Creates the insert operator.
  ///
  /// Unique index expressions are compiled here so a later conflict probe
  /// never recompiles catalog bytes per row.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn<B>>>,
    input: Box<PhysExec<B>>,
    cfg: InsertCfg,
  ) -> Result<Self> {
    let probe_li = compile_probe_li(&store, &store.full_projection())?;
    let uncompiled_unique = has_uncompiled_unique(&store);
    Ok(Self {
      out_ty: cfg.out_ty.clone(),
      store: Rc::new(store),
      txn,
      input,
      cfg: Box::new(cfg),
      conflict: None,
      conflict_target: None,
      arbiter_index_li: Vec::new(),
      returning: None,
      auto_id: None,
      check: None,
      probe_li,
      uncompiled_unique,
      touched: HashSet::default(),
      written: HashSet::default(),
      correlated: None,
      inserted_cnt: 0,
      updated_cnt: 0,
      selected_cnt: 0,
      first_inserted_auto: None,
      done: false,
    })
  }

  /// Attaches an `ON CONFLICT` clause.
  pub fn with_conflict(mut self, conflict: ConflictSpec) -> Self {
    self.conflict = Some(Box::new(conflict));
    self
  }

  /// Restricts `ON CONFLICT` interception to collisions matching `target_col_li`.
  ///
  /// When non-empty, any collision on a different unique index raises `23505`.
  pub fn with_conflict_target(mut self, mut target_col_li: Vec<ColId>) -> Self {
    target_col_li.sort_unstable();
    target_col_li.dedup();
    self.conflict_target = Some(target_col_li);
    self
  }

  /// Attaches a `RETURNING` projection.
  pub fn with_returning(mut self, returning: ReturningSpec) -> Self {
    self.returning = Some(Box::new(returning));
    self
  }

  /// Attaches the row-security `WITH CHECK` predicate of the target table.
  pub fn with_check(mut self, check: Predicate) -> Self {
    self.check = Some(Box::new(check));
    self
  }

  /// Attaches a deferred identity column.
  pub fn with_auto_id(mut self, auto_id: DeferredAutoId<B>) -> Self {
    self.auto_id = Some(Box::new(auto_id));
    self
  }

  /// Number of durable AutoID reservations issued so far.
  pub fn auto_id_fetch_cnt(&self) -> u64 {
    self.auto_id.as_ref().map_or(0, |auto| auto.fetch_cnt())
  }

  /// Rows this statement inserted.
  #[inline]
  pub const fn inserted_cnt(&self) -> usize {
    self.inserted_cnt
  }

  /// Rows this statement replaced through its conflict action.
  #[inline]
  pub const fn updated_cnt(&self) -> usize {
    self.updated_cnt
  }

  /// Rows this statement selected through `ON CONFLICT DO SELECT`.
  #[inline]
  pub const fn selected_cnt(&self) -> usize {
    self.selected_cnt
  }

  /// First generated identifier that was actually inserted as a new row.
  #[inline]
  pub const fn first_inserted_auto_id(&self) -> Option<i64> {
    self.first_inserted_auto
  }

  /// Restarts the input scan and the statement counters.
  pub fn reset(&mut self) -> Result<()> {
    self.input.reset()?;
    self.touched.clear();
    self.written.clear();
    self.inserted_cnt = 0;
    self.updated_cnt = 0;
    self.selected_cnt = 0;
    self.first_inserted_auto = None;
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
    host.before_stmt(DmlEvent::Insert).await?;
    let cur_xid = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn_xid(&txn)
    };
    // Materialize the source before mutating the target so a self-referencing
    // `INSERT INTO t SELECT ... FROM t` never observes its own writes.
    let input_row_li = collect_all_async(&mut self.input, ctx).await?;
    ensure_work_mem(
      input_row_li
        .len()
        .saturating_mul(self.cfg.table_col_li.len().max(1))
        .saturating_mul(size_of::<OwnedDatum>()),
      ctx.work_mem,
    )?;
    let mut returning_row_li = Vec::new();
    // A multi-row statement may repeat a constrained value within one command,
    // so it keeps the batched remote probe that reports the first collision.
    let multi_insert = input_row_li.len() > 1;
    for input_row in input_row_li {
      ctx.checkpoint().await?;
      let mut value_li = self.supplied_li(&input_row);
      // The streaming `INSERT ... SELECT` path skips the embedding host's
      // materialization loop, so the executor coerces every supplied value
      // here. `VALUES` rows are already coerced and re-coercion is idempotent.
      for (col_id, value) in &mut value_li {
        *value = host.coerce_value(self.store.as_ref(), *col_id, value.clone())?;
      }
      let mut full_row = self.full_row(&value_li);
      let default_nextval_li = self.default_nextval_li(&value_li);
      let auto_missing = self.auto_id.as_ref().is_some_and(|auto| {
        let auto_col = self.cfg.table_col_li.get(auto.col).copied();
        auto_col.is_none_or(|auto_col| {
          value_li
            .iter()
            .all(|(col, value)| *col != auto_col || value.is_null())
        })
      });
      let defer = self.auto_id.as_ref().is_some_and(|auto| {
        host.defer_auto_id(
          auto,
          self.conflict.as_deref(),
          self.conflict_target.as_deref(),
          &self.cfg.table_col_li,
          &self.cfg.pk_col_li,
        )
      });
      let auto_defer = auto_missing && defer;
      // Defaults that may wait for the arbiter probe keep a `NULL` placeholder
      // while the probe runs; every other nextval default is evaluated before
      // the first probe.
      let mut deferred_default_li = Vec::new();
      let mut eager_default_li = Vec::new();
      for entry in default_nextval_li {
        if host.defer_default(
          self.conflict.as_deref(),
          self.conflict_target.as_deref(),
          &self.cfg.table_col_li,
          &self.cfg.pk_col_li,
          entry.1,
        ) {
          if let Some(slot) = full_row.get_mut(entry.0) {
            *slot = OwnedDatum::Null;
          }
          deferred_default_li.push(entry);
        } else {
          eager_default_li.push(entry);
        }
      }
      // A table with only deferrable defaults must also probe before it
      // consumes a sequence value, even when no identity column is deferred.
      let delayed = auto_defer || !deferred_default_li.is_empty();
      let mut allocated = None;
      let mut routed;
      let mut conflict;
      if !delayed {
        allocated = self
          .allocate_auto_id(&mut value_li, &mut full_row, ctx)
          .await?;
        eval_default_nextval_li(&mut eager_default_li, &mut full_row, host, self.store.as_ref()).await?;
        let view = (self.store.as_ref(), self.cfg.table_col_li.as_slice());
        if matches!(
          host
            .before_row(DmlEvent::Insert, &mut full_row, None, view)
            .await?,
          BeforeOutcome::Skip
        ) {
          if let Some(id) = allocated
            && let Some(auto_id) = &self.auto_id
          {
            auto_id.cache.try_rollback_last(auto_id.key, id);
          }
          continue;
        }
        host
          .compute_generated_col_li(DmlEvent::Insert, &mut full_row, view)
          .await?;
        // Routing precedes the probe so the arbiter is read from the child
        // partition the row is actually written to.
        routed = host.route_partition(DmlEvent::Insert, &full_row, view)?;
        // A plain single-row insert skips the remote probe: the local overlay
        // catches an in-transaction duplicate and `Assertion::NotExist` catches
        // a committed one. A routed child keeps the probe because its own
        // partial-unique descriptors may differ from the parent's.
        let probe_remote =
          multi_insert || routed.is_some() || self.conflict.is_some() || self.uncompiled_unique;
        conflict = self
          .find_conflict(host, &full_row, routed.as_ref(), probe_remote, ctx)
          .await?;
      } else {
        // Every default that may not wait is evaluated before the first probe,
        // so `nextval(...)` text never reaches conflict detection or storage.
        if !auto_defer {
          allocated = self
            .allocate_auto_id(&mut value_li, &mut full_row, ctx)
            .await?;
        }
        eval_default_nextval_li(&mut eager_default_li, &mut full_row, host, self.store.as_ref()).await?;
        routed = host.route_partition(
          DmlEvent::Insert,
          &full_row,
          (self.store.as_ref(), self.cfg.table_col_li.as_slice()),
        )?;
        // The arbiter probe runs before the identity and deferred defaults are
        // consumed, so a conflicting row never burns a sequence value.
        conflict = self
          .find_conflict(host, &full_row, routed.as_ref(), true, ctx)
          .await?;
        if conflict.is_none() {
          if auto_defer {
            allocated = self
              .allocate_auto_id(&mut value_li, &mut full_row, ctx)
              .await?;
          }
          eval_default_nextval_li(&mut deferred_default_li, &mut full_row, host, self.store.as_ref()).await?;
          let view = (self.store.as_ref(), self.cfg.table_col_li.as_slice());
          if matches!(
            host
              .before_row(DmlEvent::Insert, &mut full_row, None, view)
              .await?,
            BeforeOutcome::Skip
          ) {
            if let Some(id) = allocated
              && let Some(auto_id) = &self.auto_id
            {
              auto_id.cache.try_rollback_last(auto_id.key, id);
            }
            continue;
          }
          host
            .compute_generated_col_li(DmlEvent::Insert, &mut full_row, view)
            .await?;
          // The allocated identity changes the primary key and may change a
          // unique index key, so the arbiter probes must run again on the
          // final row before the insert.
          routed = host.route_partition(DmlEvent::Insert, &full_row, view)?;
          conflict = self
            .find_conflict(host, &full_row, routed.as_ref(), true, ctx)
            .await?;
        }
      }
      if let Some((existing_handle, fresh)) = conflict {
        if let Some(id) = allocated
          && let Some(auto_id) = &self.auto_id
        {
          auto_id.cache.try_rollback_last(auto_id.key, id);
        }
        let Some(conflict_spec) = self.conflict.clone() else {
          return Err(Error::DuplicateKey);
        };
        self
          .apply_conflict(
            host,
            ConflictApply {
              hit: ConflictHit {
                spec: &conflict_spec,
                handle: &existing_handle,
                fresh: &fresh,
              },
              proposed_row: &full_row,
              routed: routed.as_ref(),
            },
            &mut returning_row_li,
            ctx,
          )
          .await?;
        continue;
      }
      if let Some(corr) = &mut self.correlated {
        corr.refresh(ctx, &full_row).await?;
      }
      let view = (self.store.as_ref(), self.cfg.table_col_li.as_slice());
      if !host
        .validate_check_constraint_li(DmlEvent::Insert, &full_row, view)
        .await?
      {
        return Err(Error::Invalid("check constraint violated"));
      }
      host.validate_row(&self.cfg.table_col_li, &full_row)?;
      if let Some(check) = &self.check
        && !eval_pred_row(ctx, check, &full_row).await?
      {
        return Err(Error::PolicyViolation);
      }
      let (store, target_proj, target_pk) = match &routed {
        Some(target) => (
          &target.store,
          target.projection.as_slice(),
          remap_pk_col_li(
            &self.cfg.table_col_li,
            &target.projection,
            &self.cfg.pk_col_li,
          ),
        ),
        None => (
          self.store.as_ref(),
          self.cfg.table_col_li.as_slice(),
          self.cfg.pk_col_li.clone(),
        ),
      };
      // A `BEFORE` rewrite, generated column or deferred default must reach
      // the store payload, and a routed child receives its own column ids.
      value_li = target_proj
        .iter()
        .copied()
        .zip(full_row.iter().cloned())
        .collect();
      host
        .validate_fk(DmlEvent::Insert, None, &full_row, view)
        .await?;
      let handle = host.resolve_handle(store, target_proj, &full_row, &target_pk)?;
      let inserted = {
        let mut txn = ctx.race(self.txn.lock()).await?;
        if let Some(target) = &routed {
          txn.set_schema_fence(target.fence);
        }
        store.insert(&mut txn, &handle, &value_li)
      };
      if let Err(err) = inserted {
        if let Some(id) = allocated
          && let Some(auto_id) = &self.auto_id
        {
          auto_id.cache.try_rollback_last(auto_id.key, id);
        }
        return Err(Error::Store(err));
      }
      self.written.insert(store.row_key(&handle));
      // Secondary indexes are maintained only after the storage write
      // succeeds, so a rejected insert never pollutes index state. A routed
      // child observes its physical full-projection order.
      let index_row;
      let hook_row: &[OwnedDatum] = if routed.is_some() {
        index_row = project_into(&store.full_projection(), target_proj, &full_row, store);
        &index_row
      } else {
        &full_row
      };
      host
        .maintain_custom_index(
          DmlEvent::Insert,
          IndexHandle::new(&handle),
          store,
          None,
          hook_row,
        )
        .await?;
      host
        .capture_transition_row(DmlEvent::Insert, None, &full_row, view)
        .await?;
      self.inserted_cnt = self.inserted_cnt.saturating_add(1);
      if self.first_inserted_auto.is_none() {
        self.first_inserted_auto = allocated;
      }
      host
        .after_row(DmlEvent::Insert, None, &full_row, view)
        .await?;
      if self.returning.is_some() {
        // The inserted row is exactly `full_row`; re-reading it would add a
        // round trip without observing any other value.
        let old_row = vec![OwnedDatum::Null; full_row.len()];
        self.push_returning(
          &mut returning_row_li,
          &old_row,
          &full_row,
          ReturningSys {
            table_oid: store.meta().pg_oid,
            xmin: cur_xid,
            xmax: 0,
          },
          ctx,
        )
        .await?;
      }
    }
    host.after_stmt(DmlEvent::Insert).await?;
    if returning_row_li.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_iter(
      self.out_ty.clone(),
      returning_row_li,
    )?))
  }

  /// Pairs the input row with the columns the statement actually supplied.
  fn supplied_li(&self, input_row: &[OwnedDatum]) -> Vec<(ColId, OwnedDatum)> {
    self
      .cfg
      .col_li
      .iter()
      .copied()
      .zip(input_row.iter().cloned())
      .collect()
  }

  /// Materializes the table row, filling omitted columns from the catalog.
  fn full_row(&self, value_li: &[(ColId, OwnedDatum)]) -> DataRow {
    self
      .cfg
      .table_col_li
      .iter()
      .map(|col| {
        value_li
          .iter()
          .rev()
          .find(|(supplied, _)| supplied == col)
          .map(|(_, value)| value.clone())
          .or_else(|| {
            self
              .store
              .meta()
              .column(*col)
              .and_then(|meta| meta.default_val.clone())
          })
          .unwrap_or(OwnedDatum::Null)
      })
      .collect()
  }

  /// Omitted columns whose catalog default calls `nextval`.
  ///
  /// The returned slot is the row position, the column identity and the
  /// expression text evaluated by the host.
  fn default_nextval_li(
    &self,
    value_li: &[(ColId, OwnedDatum)],
  ) -> Vec<DefaultNextvalSlot> {
    let mut out = Vec::new();
    for (slot, col) in self.cfg.table_col_li.iter().enumerate() {
      if value_li.iter().any(|(supplied, _)| supplied == col) {
        continue;
      }
      let Some(column) = self.store.meta().column(*col) else {
        continue;
      };
      if column.attgenerated != GeneratedKind::None {
        continue;
      }
      let Some(OwnedDatum::Text(expr)) = &column.default_val else {
        continue;
      };
      if !is_nextval_default(expr.as_str()) {
        continue;
      }
      out.push((slot, *col, expr.to_string()));
    }
    out
  }

  async fn allocate_auto_id<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    value_li: &mut Vec<(ColId, OwnedDatum)>,
    full_row: &mut DataRow,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<Option<i64>> {
    let Some(auto_id) = &mut self.auto_id else {
      return Ok(None);
    };
    let col_id = self
      .cfg
      .table_col_li
      .get(auto_id.col)
      .copied()
      .ok_or(Error::Invalid(
        "identity column is outside the table projection",
      ))?;
    let supplied = value_li
      .iter()
      .rev()
      .find(|(col, _)| *col == col_id)
      .map(|(_, value)| value.clone());
    let explicit = supplied
      .filter(|value| !value.is_null())
      .filter(|value| !(auto_id.zero_is_auto && is_zero_integer(value)));
    if let Some(value) = explicit {
      if let Some(id) = datum_to_i64(&value) {
        // `rebase` already advances the slot to `watermark + 1`, so the
        // explicit identifier is the watermark and not one past it.
        ctx
          .race(
            auto_id
              .cache
              .rebase(auto_id.key, auto_id.kind, id, now_ms()),
          )
          .await??;
      }
      return Ok(None);
    }
    let id = ctx
      .race(auto_id.cache.alloc_one(auto_id.key, auto_id.kind, now_ms()))
      .await??;
    auto_id
      .fetch_cnt
      .set(auto_id.fetch_cnt.get().saturating_add(1));
    let datum = auto_datum(auto_id.sql_type, id);
    if let Some(slot) = value_li.iter_mut().find(|(col, _)| *col == col_id) {
      slot.1 = datum.clone();
    } else {
      value_li.push((col_id, datum.clone()));
    }
    if let Some(slot) = full_row.get_mut(auto_id.col) {
      *slot = datum;
    }
    Ok(Some(id))
  }

  async fn push_returning<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    out: &mut Vec<DataRow>,
    old_row: &[OwnedDatum],
    new_row: &[OwnedDatum],
    sys: ReturningSys,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    push_returning_row(
      out,
      self.returning.as_deref(),
      old_row,
      new_row,
      ReturningTail::new(BareSide::New, sys),
      ctx,
    )
    .await
  }
}

impl<B: KvClient> ExecutorMeta for InsertExec<B> {
  fn name(&self) -> &'static str {
    "Insert"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
