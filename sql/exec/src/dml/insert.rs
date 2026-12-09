impl InsertExec {
  /// Creates the insert operator.
  ///
  /// Unique index expressions are compiled here so a later conflict probe
  /// never recompiles catalog bytes per row.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    input: Box<PhysExec>,
    cfg: InsertCfg,
  ) -> Result<Self> {
    let probe_li = compile_probe_li(&store, &store.full_projection())?;
    Ok(Self {
      out_ty: cfg.out_ty.clone(),
      store: Rc::new(store),
      txn,
      input,
      cfg: Box::new(cfg),
      conflict: None,
      conflict_target: None,
      returning: None,
      auto_id: None,
      check: None,
      probe_li,
      touched: HashSet::default(),
      inserted_cnt: 0,
      updated_cnt: 0,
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
  pub fn with_auto_id(mut self, auto_id: DeferredAutoId) -> Self {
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

  /// First generated identifier that was actually inserted as a new row.
  #[inline]
  pub const fn first_inserted_auto_id(&self) -> Option<i64> {
    self.first_inserted_auto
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
    for input_row in input_row_li {
      ctx.checkpoint().await?;
      let mut value_li = self.supplied_li(&input_row);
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
      let mut routed = None;
      let mut conflict;
      if !delayed {
        allocated = self
          .allocate_auto_id(&mut value_li, &mut full_row, ctx)
          .await?;
        eval_default_nextval_li(&mut eager_default_li, &mut full_row, host).await?;
        if matches!(
          host.before_row(DmlEvent::Insert, &mut full_row).await?,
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
          .compute_generated_col_li(DmlEvent::Insert, &mut full_row)
          .await?;
        routed = host.route_partition(DmlEvent::Insert, &full_row)?;
        conflict = self.find_conflict(host, &full_row, ctx).await?;
      } else {
        // Every default that may not wait is evaluated before the first probe,
        // so `nextval(...)` text never reaches conflict detection or storage.
        if !auto_defer {
          allocated = self
            .allocate_auto_id(&mut value_li, &mut full_row, ctx)
            .await?;
        }
        eval_default_nextval_li(&mut eager_default_li, &mut full_row, host).await?;
        // The arbiter probe runs before the identity and deferred defaults are
        // consumed, so a conflicting row never burns a sequence value.
        conflict = self.find_conflict(host, &full_row, ctx).await?;
        if conflict.is_none() {
          if auto_defer {
            allocated = self
              .allocate_auto_id(&mut value_li, &mut full_row, ctx)
              .await?;
          }
          eval_default_nextval_li(&mut deferred_default_li, &mut full_row, host).await?;
          if matches!(
            host.before_row(DmlEvent::Insert, &mut full_row).await?,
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
            .compute_generated_col_li(DmlEvent::Insert, &mut full_row)
            .await?;
          routed = host.route_partition(DmlEvent::Insert, &full_row)?;
          // The allocated identity changes the primary key and may change a
          // unique index key, so the arbiter probes must run again on the
          // final row before the insert.
          conflict = self.find_conflict(host, &full_row, ctx).await?;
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
            ConflictHit {
              spec: &conflict_spec,
              handle: &existing_handle,
              fresh: &fresh,
            },
            &full_row,
            &mut returning_row_li,
            ctx,
          )
          .await?;
        continue;
      }
      if !host
        .validate_check_constraint_li(DmlEvent::Insert, &full_row)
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
      host.validate_fk(DmlEvent::Insert, None, &full_row).await?;
      let handle = host.resolve_handle(target_proj, &full_row, &target_pk)?;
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
      // Secondary indexes are maintained only after the storage write
      // succeeds, so a rejected insert never pollutes index state.
      host
        .maintain_custom_index(DmlEvent::Insert, &handle, store, None, &full_row)
        .await?;
      host
        .capture_transition_row(DmlEvent::Insert, None, &full_row)
        .await?;
      self.inserted_cnt = self.inserted_cnt.saturating_add(1);
      if self.first_inserted_auto.is_none() {
        self.first_inserted_auto = allocated;
      }
      host
        .after_row(DmlEvent::Insert, None, &full_row)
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
    Ok(Some(DataChunk::from_row_li(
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
  /// The returned slot is the row position, the column identity, the
  /// expression text and the stored expression datum used when the host
  /// cannot evaluate it.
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
      out.push((
        slot,
        *col,
        expr.to_string(),
        OwnedDatum::Text(expr.clone()),
      ));
    }
    out
  }

  async fn allocate_auto_id<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    value_li: &mut Vec<(ColId, OwnedDatum)>,
    full_row: &mut DataRow,
    ctx: &mut ExecContext<D, P>,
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

  /// Builds the storage handle through the active host.
  ///
  /// A primary-key table encodes its declared key, while the embedding host
  /// allocates a synthetic row id for a table without one.
  fn handle_of<H: DmlHostSpi>(&self, host: &H, full_row: &[OwnedDatum]) -> Result<Handle> {
    host.resolve_handle(&self.cfg.table_col_li, full_row, &self.cfg.pk_col_li)
  }

  /// Locks the primary key and every maintained unique index key of the
  /// proposed row, then re-probes them for a concurrent insert.
  ///
  /// Locking before the probe closes the race between an optimistic probe and
  /// a concurrent committer: the lock either waits for that transaction or
  /// returns its committed index entry.
  async fn find_conflict<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi>(
    &self,
    host: &H,
    full_row: &DataRow,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<(Handle, FreshRow)>> {
    let projection = self.store.full_projection();
    // A primary-key-less table gets its handle when the row is finally
    // written, so the probe never allocates a synthetic row id it may discard.
    let handle = if self.cfg.pk_col_li.is_empty() {
      None
    } else {
      self.handle_of(host, full_row).ok()
    };
    let unique_key_li = unique_probe_key_li(&self.probe_li, &projection, full_row)?;
    let mut key_li = Vec::with_capacity(1usize.saturating_add(unique_key_li.len()));
    if let Some(handle) = &handle {
      key_li.push(self.store.row_key(handle));
    }
    key_li.extend(unique_key_li.iter().cloned());
    let mut txn = ctx.race(self.txn.lock()).await?;
    // One batched lock-and-fetch closes the optimistic-probe race and returns
    // the committed payload of every candidate at once.
    let raw_li = if key_li.is_empty() {
      Vec::new()
    } else if txn.can_pipeline() {
      ctx
        .race(txn.batch_get(&key_li))
        .await?
        .map_err(Error::Store)?
    } else {
      ctx
        .race(txn.batch_get_for_update(&key_li, LockStrength::Update, LockWait::Block))
        .await?
        .map_err(Error::Store)?
    };
    let pk_raw = handle
      .as_ref()
      .and_then(|_| raw_li.first().cloned().flatten());
    let pk_key_cnt = usize::from(handle.is_some());
    let unique_raw_li = raw_li.get(pk_key_cnt..).unwrap_or(&[]);
    let prefetch = PrefetchedKeyLi {
      key_li: &unique_key_li,
      raw_li: unique_raw_li,
    };
    let arbiter_target = self
      .conflict_target
      .as_deref()
      .filter(|col_li| !col_li.is_empty());
    if let Some(handle) = &handle
      && let Some(raw) = pk_raw
    {
      let fresh = fresh_from_raw(&self.store, raw, &projection)?;
      if let Some(target_li) = arbiter_target {
        let mut pk_target = self.cfg.pk_col_li.clone();
        pk_target.sort_unstable();
        pk_target.dedup();
        if target_li != pk_target.as_slice() {
          return Err(Error::DuplicateKey);
        }
      }
      return Ok(Some((handle.clone(), fresh)));
    }
    let Some((found_handle, fresh, mut key_col_li)) = unique_conflict_detail(
      &self.store,
      &mut txn,
      ConflictProbe {
        probe_li: &self.probe_li,
        own_handle: None,
        row: (full_row, &projection),
        locked: true,
        prefetch: Some(&prefetch),
      },
      ctx,
    )
    .await?
    else {
      return Ok(None);
    };
    if let Some(target_li) = arbiter_target {
      key_col_li.sort_unstable();
      key_col_li.dedup();
      if key_col_li.as_slice() != target_li {
        return Err(Error::DuplicateKey);
      }
    }
    Ok(Some((found_handle, fresh)))
  }

  async fn apply_conflict<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi>(
    &mut self,
    host: &mut H,
    hit: ConflictHit<'_>,
    proposed_row: &[OwnedDatum],
    out: &mut Vec<DataRow>,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let ConflictHit {
      spec: conflict,
      handle,
      fresh,
    } = hit;
    // The lock returned the latest committed payload, so the conflict action
    // is re-evaluated against that row rather than an earlier snapshot read.
    let existing_row = fresh.row.as_slice();
    let mut combined = Vec::with_capacity(existing_row.len() + proposed_row.len());
    combined.extend_from_slice(existing_row);
    combined.extend_from_slice(proposed_row);
    if let Some(filter) = &conflict.using_filter
      && !eval_pred_row(ctx, filter, &combined).await?
    {
      return Err(Error::PolicyViolation);
    }
    let cur_xid = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn_xid(&txn)
    };
    match &conflict.action {
      ConflictActionSpec::Nothing => Ok(()),
      ConflictActionSpec::Update {
        set_li,
        where_clause,
      } => {
        if let Some(where_clause) = where_clause
          && !eval_pred_row(ctx, where_clause, &combined).await?
        {
          return Ok(());
        }
        let key = self.store.row_key(handle);
        if !conflict.allow_repeat_update && !self.touched.insert(key) {
          return Err(Error::DuplicateConflictRow);
        }
        let mut updated = existing_row.to_vec();
        for (col, expr) in set_li {
          let value = eval_expr_row(ctx, expr, &combined).await?;
          if let Some(slot) = updated.get_mut(*col) {
            *slot = value;
          }
        }
        if conflict.skip_unchanged_update && updated.as_slice() == existing_row {
          return Ok(());
        }
        if matches!(
          host.before_row(DmlEvent::Update, &mut updated).await?,
          BeforeOutcome::Skip
        ) {
          return Ok(());
        }
        host
          .compute_generated_col_li(DmlEvent::Update, &mut updated)
          .await?;
        if !host
          .validate_check_constraint_li(DmlEvent::Update, &updated)
          .await?
        {
          return Err(Error::Invalid("check constraint violated"));
        }
        let projection = self.store.full_projection();
        host.validate_row(&projection, &updated)?;
        if let Some(check) = &conflict.check
          && !eval_pred_row(ctx, check, &updated).await?
        {
          return Err(Error::PolicyViolation);
        }
        host
          .validate_fk(DmlEvent::Update, Some(existing_row), &updated)
          .await?;
        let replaced = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          replace_row(
            &ReplaceSpec {
              store: &self.store,
              projection: &projection,
              pk_col_li: &self.cfg.pk_col_li,
              probe_li: &self.probe_li,
            },
            &mut txn,
            handle,
            &updated,
            fresh,
            ctx,
          )
          .await?
        };
        if !replaced {
          return Ok(());
        }
        // The replacement succeeded, so the index now reflects a stored row.
        host
          .maintain_custom_index(
            DmlEvent::Update,
            handle,
            &self.store,
            Some(existing_row),
            &updated,
          )
          .await?;
        host
          .capture_transition_row(DmlEvent::Update, Some(existing_row), &updated)
          .await?;
        self.updated_cnt = self.updated_cnt.saturating_add(1);
        host
          .after_row(DmlEvent::Update, Some(existing_row), &updated)
          .await?;
        self.push_returning(
          out,
          existing_row,
          &updated,
          ReturningSys {
            table_oid: self.store.meta().pg_oid,
            xmin: cur_xid,
            xmax: cur_xid,
          },
          ctx,
        )
        .await
      }
      ConflictActionSpec::Select { lock, where_clause } => {
        let key = self.store.row_key(handle);
        if let Some(strength) = lock {
          let key_li = from_ref(&key);
          let mut txn = ctx.race(self.txn.lock()).await?;
          ctx
            .race(txn.lock_key_li(key_li, *strength, LockWait::Block))
            .await?
            .map_err(Error::Store)?;
        }
        if !self.touched.insert(key) {
          return Err(Error::DuplicateConflictRow);
        }
        // `DO SELECT WHERE` filters the returned row but never releases the
        // lock acquired above.
        if let Some(where_clause) = where_clause
          && !eval_pred_row(ctx, where_clause, &combined).await?
        {
          return Ok(());
        }
        self.push_returning(
          out,
          existing_row,
          existing_row,
          ReturningSys {
            table_oid: self.store.meta().pg_oid,
            xmin: cur_xid,
            xmax: 0,
          },
          ctx,
        )
        .await
      }
    }
  }

  async fn push_returning<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    out: &mut Vec<DataRow>,
    old_row: &[OwnedDatum],
    new_row: &[OwnedDatum],
    sys: ReturningSys,
    ctx: &mut ExecContext<D, P>,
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

impl ExecutorMeta for InsertExec {
  fn name(&self) -> &'static str {
    "Insert"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}
