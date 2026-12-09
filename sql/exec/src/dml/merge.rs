impl MergeExec {
  /// Creates the merge operator.
  pub fn new(
    store: TableStore,
    txn: Rc<Mutex<SqlTxn>>,
    target: Box<PhysExec>,
    source: Box<PhysExec>,
    on: Predicate,
    cfg: MergeCfg,
  ) -> Self {
    Self {
      out_ty: cfg.out_ty.clone(),
      store: Rc::new(store),
      txn,
      target,
      source,
      on,
      when_li: Vec::new(),
      cfg: Box::new(cfg),
      returning: None,
      using_filter: None,
      branch_using_update: None,
      branch_using_delete: None,
      probe_li: Vec::new(),
      done: false,
    }
  }

  /// Attaches the ordered `WHEN` clauses.
  pub fn with_when_li(mut self, when_li: Vec<MergeWhen>) -> Self {
    self.when_li = when_li;
    self
  }

  /// Attaches the row-security `USING` predicate over target rows.
  pub fn with_using_filter(mut self, pred: Predicate) -> Self {
    self.using_filter = Some(pred);
    self
  }

  /// Attaches per-branch `UPDATE`/`DELETE` row-security `USING` predicates.
  pub fn with_branch_using(
    mut self,
    update_using: Option<Predicate>,
    delete_using: Option<Predicate>,
  ) -> Self {
    self.branch_using_update = update_using;
    self.branch_using_delete = delete_using;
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
    if self.probe_li.is_empty() {
      self.probe_li = compile_probe_li(&self.store, &self.store.full_projection())?;
    }
    let target_row_li = collect_all_async(&mut self.target, ctx).await?;
    let target_row_li = match &self.using_filter {
      Some(pred) => {
        let mut visible = Vec::with_capacity(target_row_li.len());
        for row in target_row_li {
          if pred.matches_in(&row, ctx)? {
            visible.push(row);
          }
        }
        visible
      }
      None => target_row_li,
    };
    let source_row_li = collect_all_async(&mut self.source, ctx).await?;
    let mut matched_li = vec![false; target_row_li.len()];
    let mut touched_li = vec![false; target_row_li.len()];
    let mut out = Vec::new();
    let equi = equi_col(&self.on, self.cfg.target_projection.len());
    let mut index: HashMap<Vec<u8>, Vec<usize>> = HashMap::default();
    if let Some((target_col, _)) = equi {
      for (position, row) in target_row_li.iter().enumerate() {
        if let Some(key) = row.get(target_col).and_then(canonical_key) {
          index.entry(key).or_default().push(position);
        }
      }
    }
    for source_row in &source_row_li {
      ctx.checkpoint().await?;
      let mut any_match = false;
      let candidate_li: Vec<usize> = match equi {
        Some((_, source_col)) => source_row
          .get(source_col)
          .and_then(canonical_key)
          .and_then(|key| index.get(&key).cloned())
          .unwrap_or_default(),
        None => (0..target_row_li.len()).collect(),
      };
      for index in candidate_li {
        let Some(target_row) = target_row_li.get(index) else {
          continue;
        };
        let mut combined = target_row.clone();
        combined.extend(source_row.iter().cloned());
        if !self.on.matches_in(&combined, ctx)? {
          continue;
        }
        any_match = true;
        matched_li[index] = true;
        let Some((action, using_filter, check, condition, delete_where)) =
          self.pick_action(MergeMatch::Matched, &combined, ctx)?
        else {
          continue;
        };
        if matches!(
          action,
          MergeActionSpec::Update { .. } | MergeActionSpec::Delete
        ) {
          if touched_li[index] {
            return Err(Error::MultipleMergeMatch);
          }
          touched_li[index] = true;
        }
        self
          .apply_action(
            action,
            MergeRow {
              target: Some(target_row),
              source: Some(source_row),
              combined: &combined,
              using_filter: using_filter.as_ref(),
              check: check.as_ref(),
              condition: condition.as_ref(),
              delete_where: delete_where.as_ref(),
            },
            &mut out,
            ctx,
            host,
          )
          .await?;
      }
      if !any_match {
        // `WHEN NOT MATCHED` predicates and `INSERT` values bind against the
        // same `target ++ source` layout as every other arm, so an absent
        // target contributes NULLs instead of shifting the source columns.
        let mut padded = vec![OwnedDatum::Null; self.cfg.target_projection.len()];
        padded.extend(source_row.iter().cloned());
        if let Some((action, using_filter, check, condition, delete_where)) =
          self.pick_action(MergeMatch::NotMatchedByTarget, &padded, ctx)?
        {
          self
            .apply_action(
              action,
              MergeRow {
                target: None,
                source: Some(source_row),
                combined: &padded,
                using_filter: using_filter.as_ref(),
                check: check.as_ref(),
                condition: condition.as_ref(),
                delete_where: delete_where.as_ref(),
              },
              &mut out,
              ctx,
              host,
            )
            .await?;
        }
      }
    }
    for (index, target_row) in target_row_li.iter().enumerate() {
      if matched_li[index] {
        continue;
      }
      let Some((action, using_filter, check, condition, delete_where)) =
        self.pick_action(MergeMatch::NotMatchedBySource, target_row, ctx)?
      else {
        continue;
      };
      ctx.checkpoint().await?;
      self
        .apply_action(
          action,
          MergeRow {
            target: Some(target_row),
            source: None,
            combined: target_row,
            using_filter: using_filter.as_ref(),
            check: check.as_ref(),
            condition: condition.as_ref(),
            delete_where: delete_where.as_ref(),
          },
          &mut out,
          ctx,
          host,
        )
        .await?;
    }
    host.after_stmt(DmlEvent::Update).await?;
    if out.is_empty() {
      return Ok(None);
    }
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), out)?))
  }

  fn pick_action<D: SqlDialect, P: SysViewHostSpi>(
    &self,
    matched: MergeMatch,
    row: &[OwnedDatum],
    ctx: &ExecContext<D, P>,
  ) -> Result<Option<PickedAction>> {
    for when in &self.when_li {
      if when.matched != matched {
        continue;
      }
      if let Some(condition) = &when.condition
        && !condition.matches_in(row, ctx)?
      {
        continue;
      }
      return Ok(Some((
        when.action.clone(),
        when.using_filter.clone(),
        when.check.clone(),
        when.condition.clone(),
        when.delete_where.clone(),
      )));
    }
    Ok(None)
  }

  async fn apply_action<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi>(
    &self,
    action: MergeActionSpec,
    row: MergeRow<'_>,
    out: &mut Vec<DataRow>,
    ctx: &mut ExecContext<D, P>,
    host: &mut H,
  ) -> Result<()> {
    let check = row.check;
    let cur_xid = {
      let txn = ctx.race(self.txn.lock()).await?;
      txn_xid(&txn)
    };
    match action {
      MergeActionSpec::Nothing => {}
      MergeActionSpec::Update { set_li } => {
        let Some(old_row) = row.target else {
          return Ok(());
        };
        let old_handle = handle_of_row(
          &self.store,
          &self.cfg.target_projection,
          old_row,
          &self.cfg.pk_col_li,
        )?;
        let full = self.store.full_projection();
        // Re-read under the lock and re-evaluate the join and clause condition
        // on the latest row: `MERGE` must never overwrite a concurrent update
        // from a stale snapshot.
        let fresh = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          fresh_row(&self.store, &mut txn, &old_handle, &full, ctx).await?
        };
        let Some(fresh) = fresh else {
          return Ok(());
        };
        let fresh_target = project_row(&fresh.value_li, &self.cfg.target_projection);
        if let Some(where_pred) = &self.cfg.where_pred
          && !where_pred.matches_in(&fresh_target, ctx)?
        {
          return Ok(());
        }
        if let Some(when_using) = row.using_filter
          && !when_using.matches_in(&fresh_target, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        if let Some(using_pred) = &self.branch_using_update
          && !using_pred.matches_in(&fresh_target, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        let mut fresh_combined = fresh_target.clone();
        if let Some(source) = row.source {
          fresh_combined.extend(source.iter().cloned());
          if !self.on.matches_in(&fresh_combined, ctx)? {
            return Ok(());
          }
        }
        if let Some(condition) = row.condition
          && !condition.matches_in(&fresh_combined, ctx)?
        {
          return Ok(());
        }
        let mut new_row = fresh_target.clone();
        for (slot, expr) in &set_li {
          let value = expr.eval_in(&fresh_combined, ctx)?;
          if let Some(dst) = new_row.get_mut(*slot) {
            *dst = value;
          }
        }
        if matches!(
          host.before_row(DmlEvent::Update, &mut new_row).await?,
          BeforeOutcome::Skip
        ) {
          return Ok(());
        }
        host
          .compute_generated_col_li(DmlEvent::Update, &mut new_row)
          .await?;
        if !host
          .validate_check_constraint_li(DmlEvent::Update, &new_row)
          .await?
        {
          return Err(Error::Invalid("check constraint violated"));
        }
        host.validate_row(&self.cfg.target_projection, &new_row)?;
        if let Some(check) = check
          && !eval_pred_row(ctx, check, &new_row).await?
        {
          return Err(Error::PolicyViolation);
        }
        let route = host.route_partition(DmlEvent::Update, &new_row)?;
        let default_store: &TableStore = &self.store;
        let store = route.as_ref().map_or(default_store, |target| &target.store);
        host
          .validate_fk(DmlEvent::Update, Some(&fresh_target), &new_row)
          .await?;
        if let Some(delete_where) = row.delete_where {
          // The predicate runs on the updated target row, not the pre-update
          // one. Only `TRUE` deletes; `FALSE` and `NULL` keep the update.
          let mut post = new_row.clone();
          if let Some(source) = row.source {
            post.extend(source.iter().cloned());
          }
          if eval_pred_row(ctx, delete_where, &post).await? {
            let deleted = {
              let mut txn = ctx.race(self.txn.lock()).await?;
              ctx
                .race(store.delete_with_old(&mut txn, &old_handle, Some(&fresh.raw)))
                .await?
                .map_err(Error::Store)?
            };
            if deleted {
              host
                .maintain_custom_index(
                  DmlEvent::Delete,
                  &old_handle,
                  store,
                  Some(&fresh_target),
                  &new_row,
                )
                .await?;
              host
                .capture_transition_row(DmlEvent::Delete, Some(&fresh_target), &new_row)
                .await?;
              let null_row = vec![OwnedDatum::Null; new_row.len()];
              push_returning_row(
                out,
                self.returning.as_deref(),
                &fresh_target,
                &null_row,
                ReturningTail::new(
                  BareSide::Old,
                  ReturningSys {
                    table_oid: store.meta().pg_oid,
                    xmin: cur_xid,
                    xmax: cur_xid,
                  },
                ),
                ctx,
              )
              .await?;
            }
            return Ok(());
          }
        }
        let updated = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          replace_row(
            &ReplaceSpec {
              store,
              projection: &self.cfg.target_projection,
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
          return Ok(());
        }
        let stored_handle = if self.cfg.pk_col_li.is_empty() {
          old_handle.clone()
        } else {
          handle_of_row(
            &self.store,
            &self.cfg.target_projection,
            &new_row,
            &self.cfg.pk_col_li,
          )?
        };
        host
          .maintain_custom_index(
            DmlEvent::Update,
            &stored_handle,
            store,
            Some(&fresh_target),
            &new_row,
          )
          .await?;
        host
          .capture_transition_row(DmlEvent::Update, Some(&fresh_target), &new_row)
          .await?;
        host
          .after_row(DmlEvent::Update, Some(&fresh_target), &new_row)
          .await?;
        push_returning_row(
          out,
          self.returning.as_deref(),
          &fresh_target,
          &new_row,
          ReturningTail::new(
            BareSide::New,
            ReturningSys {
              table_oid: store.meta().pg_oid,
              xmin: cur_xid,
              xmax: cur_xid,
            },
          ),
          ctx,
        )
        .await?;
      }
      MergeActionSpec::Delete => {
        let Some(old_row) = row.target else {
          return Ok(());
        };
        let handle = handle_of_row(
          &self.store,
          &self.cfg.target_projection,
          old_row,
          &self.cfg.pk_col_li,
        )?;
        let full = self.store.full_projection();
        let fresh = {
          let mut txn = ctx.race(self.txn.lock()).await?;
          fresh_row(&self.store, &mut txn, &handle, &full, ctx).await?
        };
        let Some(fresh) = fresh else {
          return Ok(());
        };
        let fresh_target = project_row(&fresh.value_li, &self.cfg.target_projection);
        if let Some(where_pred) = &self.cfg.where_pred
          && !where_pred.matches_in(&fresh_target, ctx)?
        {
          return Ok(());
        }
        if let Some(when_using) = row.using_filter
          && !when_using.matches_in(&fresh_target, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        if let Some(using_pred) = &self.branch_using_delete
          && !using_pred.matches_in(&fresh_target, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        let mut fresh_combined = fresh_target.clone();
        if let Some(source) = row.source {
          fresh_combined.extend(source.iter().cloned());
          if !self.on.matches_in(&fresh_combined, ctx)? {
            return Ok(());
          }
        }
        if let Some(condition) = row.condition
          && !condition.matches_in(&fresh_combined, ctx)?
        {
          return Ok(());
        }
        let mut delete_row = fresh_target.clone();
        if matches!(
          host.before_row(DmlEvent::Delete, &mut delete_row).await?,
          BeforeOutcome::Skip
        ) {
          return Ok(());
        }
        host
          .compute_generated_col_li(DmlEvent::Delete, &mut delete_row)
          .await?;
        if !host
          .validate_check_constraint_li(DmlEvent::Delete, &delete_row)
          .await?
        {
          return Err(Error::Invalid("check constraint violated"));
        }
        let route = host.route_partition(DmlEvent::Delete, &delete_row)?;
        let default_store: &TableStore = &self.store;
        let store = route.as_ref().map_or(default_store, |target| &target.store);
        host
          .validate_fk(DmlEvent::Delete, Some(&fresh_target), &delete_row)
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
        if deleted {
          host
            .maintain_custom_index(
              DmlEvent::Delete,
              &handle,
              store,
              Some(&fresh_target),
              &delete_row,
            )
            .await?;
          host
            .capture_transition_row(DmlEvent::Delete, Some(&fresh_target), &delete_row)
            .await?;
        }
        host
          .after_row(DmlEvent::Delete, Some(&fresh_target), &delete_row)
          .await?;
        let new_row = vec![OwnedDatum::Null; fresh_target.len()];
        push_returning_row(
          out,
          self.returning.as_deref(),
          &fresh_target,
          &new_row,
          ReturningTail::new(
            BareSide::Old,
            ReturningSys {
              table_oid: store.meta().pg_oid,
              xmin: cur_xid,
              xmax: cur_xid,
            },
          ),
          ctx,
        )
        .await?;
      }
      MergeActionSpec::Insert { col_li, value_li } => {
        // Values were bound against `target ++ source`; for an absent target
        // the executor supplied a NULL-padded combined row.
        let value_row = row.combined;
        let mut new_row = vec![OwnedDatum::Null; self.cfg.target_projection.len()];
        let mut store_value_li = Vec::with_capacity(col_li.len());
        for (slot, expr) in col_li.iter().zip(&value_li) {
          let value = expr.eval_in(value_row, ctx)?;
          if let Some(dst) = new_row.get_mut(*slot) {
            *dst = value.clone();
          }
          if let Some(col) = self.cfg.target_projection.get(*slot) {
            store_value_li.push((*col, value));
          }
        }
        // Omitted columns take their catalog default, which is what the
        // store writes and what the unique-index probe must see.
        for (slot, col) in self.cfg.target_projection.iter().enumerate() {
          if col_li.contains(&slot) {
            continue;
          }
          if let Some(default) = self
            .store
            .meta()
            .column(*col)
            .and_then(|column| column.default_val.clone())
            && let Some(dst) = new_row.get_mut(slot)
          {
            *dst = default;
          }
        }
        if matches!(
          host.before_row(DmlEvent::Insert, &mut new_row).await?,
          BeforeOutcome::Skip
        ) {
          return Ok(());
        }
        host
          .compute_generated_col_li(DmlEvent::Insert, &mut new_row)
          .await?;
        if !host
          .validate_check_constraint_li(DmlEvent::Insert, &new_row)
          .await?
        {
          return Err(Error::Invalid("check constraint violated"));
        }
        host.validate_row(&self.cfg.target_projection, &new_row)?;
        if let Some(check) = check
          && !check.matches_in(&new_row, ctx)?
        {
          return Err(Error::PolicyViolation);
        }
        // A `BEFORE` rewrite or generated column must reach the store payload.
        store_value_li = self
          .cfg
          .target_projection
          .iter()
          .copied()
          .zip(new_row.iter().cloned())
          .collect();
        let route = host.route_partition(DmlEvent::Insert, &new_row)?;
        let default_store: &TableStore = &self.store;
        let store = route.as_ref().map_or(default_store, |target| &target.store);
        host.validate_fk(DmlEvent::Insert, None, &new_row).await?;
        let handle = handle_of_row(
          store,
          &self.cfg.target_projection,
          &new_row,
          &self.cfg.pk_col_li,
        )?;
        {
          let mut txn = ctx.race(self.txn.lock()).await?;
          let full = store.full_projection();
          if !txn.can_pipeline() {
            let mut key_li = vec![store.row_key(&handle)];
            key_li.extend(unique_probe_key_li(
              &self.probe_li,
              &self.cfg.target_projection,
              &new_row,
            )?);
            ctx
              .race(txn.lock_key_li(&key_li, LockStrength::Update, LockWait::Block))
              .await?
              .map_err(Error::Store)?;
          }
          if fresh_row(store, &mut txn, &handle, &full, ctx)
            .await?
            .is_some()
          {
            return Err(Error::DuplicateKey);
          }
          if unique_conflict(
            store,
            &mut txn,
            ConflictProbe {
              probe_li: &self.probe_li,
              own_handle: None,
              row: (&new_row, &self.cfg.target_projection),
              locked: false,
              prefetch: None,
            },
            ctx,
          )
          .await?
          .is_some()
          {
            return Err(Error::DuplicateKey);
          }
          store
            .insert(&mut txn, &handle, &store_value_li)
            .map_err(Error::Store)?;
        }
        host
          .maintain_custom_index(DmlEvent::Insert, &handle, store, None, &new_row)
          .await?;
        host
          .capture_transition_row(DmlEvent::Insert, None, &new_row)
          .await?;
        host.after_row(DmlEvent::Insert, None, &new_row).await?;
        let old_row = vec![OwnedDatum::Null; new_row.len()];
        push_returning_row(
          out,
          self.returning.as_deref(),
          &old_row,
          &new_row,
          ReturningTail::new(
            BareSide::New,
            ReturningSys {
              table_oid: store.meta().pg_oid,
              xmin: cur_xid,
              xmax: 0,
            },
          ),
          ctx,
        )
        .await?;
      }
    }
    Ok(())
  }
}

impl ExecutorMeta for MergeExec {
  fn name(&self) -> &'static str {
    "Merge"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Extracts one equi-join column pair from `target = source`.
fn equi_col(pred: &Predicate, target_width: usize) -> Option<(usize, usize)> {
  let Predicate::Eq(left, right) = pred else {
    return None;
  };
  let (ScalarExpr::Col(left), ScalarExpr::Col(right)) = (left, right) else {
    return None;
  };
  if *left < target_width && *right >= target_width {
    Some((*left, right.saturating_sub(target_width)))
  } else if *right < target_width && *left >= target_width {
    Some((*right, left.saturating_sub(target_width)))
  } else {
    None
  }
}

fn canonical_key(value: &OwnedDatum) -> Option<Vec<u8>> {
  if value.is_null() {
    return None;
  }
  canonical_encode(value, SqlType::Unknown)
}
