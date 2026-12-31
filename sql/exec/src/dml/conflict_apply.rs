impl<B: KvStore> InsertExec<B> {
  async fn apply_conflict<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    host: &mut H,
    apply: ConflictApply<'_>,
    out: &mut Vec<DataRow>,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<()> {
    let ConflictApply {
      hit,
      proposed_row,
      routed,
    } = apply;
    let ConflictHit {
      spec: conflict,
      handle,
      fresh,
    } = hit;
    let (store, projection, pk_col_li): (&TableStore, &[ColId], Vec<ColId>) = match routed {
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
    // Keep the probe list owned so later `self` mutations never overlap a
    // borrow of the executor's cached probes.
    let probe_li = if routed.is_some() {
      compile_probe_li(store, &store.full_projection())?
    } else {
      self.probe_li.clone()
    };
    // The lock returned the latest committed payload, so the conflict action
    // is re-evaluated against that row rather than an earlier snapshot read.
    // A routed probe decodes the child's full projection, but every conflict
    // expression is bound against the parent column order.
    let full = store.full_projection();
    let existing_full = fresh.row.as_slice();
    let existing_parent;
    let existing_row: &[OwnedDatum] = if routed.is_some() {
      existing_parent = parent_order_row(&full, projection, existing_full);
      existing_parent.as_slice()
    } else {
      existing_full
    };
    let mut combined = Vec::with_capacity(existing_row.len() + proposed_row.len());
    combined.extend_from_slice(existing_row);
    combined.extend_from_slice(proposed_row);
    if let Some(corr) = &mut self.correlated {
      corr.refresh(ctx, &combined).await?;
    }
    if let Some(filter) = &conflict.using_filter
      && !eval_pred_row(ctx, filter, &combined).await?
    {
      return Err(Error::PolicyViolation);
    }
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
        let cur_xid = {
          ctx.checkpoint().await?;
          let mut txn = self.txn.lease().map_err(Error::from)?;
          ensure_txn_xid(&mut txn).await?
        };
        let key = store.row_key(handle);
        // A row inserted earlier by this same statement cannot be replaced by
        // a later conflicting input; PostgreSQL reports it as a second update.
        // MariaDB's `ON DUPLICATE KEY UPDATE` explicitly allows that repeat.
        if !conflict.allow_repeat_update && self.written.contains(&key) {
          return Err(Error::ConflictUpdateTwice);
        }
        if !conflict.allow_repeat_update && !self.touched.insert(key.clone()) {
          return Err(Error::ConflictUpdateTwice);
        }
        let view = (self.store.as_ref(), self.cfg.table_col_li.as_slice());
        let mut updated = existing_row.to_vec();
        for (col, expr) in set_li {
          let value = eval_expr_row(ctx, expr, &combined).await?;
          let value = match self.cfg.table_col_li.get(*col) {
            Some(col_id) => host.coerce_value(self.store.as_ref(), *col_id, value)?,
            None => value,
          };
          if let Some(slot) = updated.get_mut(*col) {
            *slot = value;
          }
        }
        if conflict.skip_unchanged_update && updated.as_slice() == existing_row {
          return Ok(());
        }
        if matches!(
          host
            .before_row(DmlEvent::Update, &mut updated, Some(existing_row), view)
            .await?,
          BeforeOutcome::Skip
        ) {
          return Ok(());
        }
        host
          .compute_generated_col_li(DmlEvent::Update, &mut updated, view)
          .await?;
        if !host
          .validate_check_constraint_li(DmlEvent::Update, &updated, view)
          .await?
        {
          return Err(Error::Invalid("check constraint violated"));
        }
        host.validate_row(&self.cfg.table_col_li, &updated)?;
        if let Some(corr) = &mut self.correlated {
          corr.refresh(ctx, &updated).await?;
        }
        if let Some(check) = &conflict.check
          && !eval_pred_row(ctx, check, &updated).await?
        {
          return Err(Error::PolicyViolation);
        }
        if host.fk_enabled() {
          host
            .validate_fk(
              DmlEvent::Update,
              Some((handle, existing_row)),
              &updated,
              (store, projection),
            )
            .await?;
        }
        {
          ctx.checkpoint().await?;
          let mut txn = self.txn.lease().map_err(Error::from)?;
          host.track_predicate_epoch(&mut txn, store).await?;
        }
        // Custom index maintenance observes rows aligned with the physical
        // store's full projection, so a routed child gets a remapped row.
        let updated_full;
        let hook_new_row: &[OwnedDatum] = if routed.is_some() {
          updated_full = project_into(&full, projection, &updated, store);
          &updated_full
        } else {
          &updated
        };
        let dest = host.route_partition(DmlEvent::Update, &updated, view)?;
        let source_phys = store.meta().phys_table_id;
        let crossing = dest
          .as_ref()
          .is_some_and(|dest| dest.store.meta().phys_table_id != source_phys);
        let dest_store = if crossing {
          let dest = dest
            .as_ref()
            .ok_or(Error::Invalid("partition route is missing"))?;
          let dest_full = dest.store.full_projection();
          let dest_row = project_into(&dest_full, &dest.projection, &updated, &dest.store);
          let dest_pk = remap_pk_col_li(projection, &dest.projection, &pk_col_li);
          let dest_probe_li = compile_probe_li(&dest.store, &dest_full)?;
          let new_handle = if dest_pk.is_empty() {
            host.resolve_handle(&dest.store, &dest_full, &dest_row, &dest_pk)?
          } else {
            handle_of_row(&dest.store, &dest_full, &dest_row, &dest_pk)?
          };
          let new_key = dest.store.row_key(&new_handle);
          if !conflict.allow_repeat_update && new_key != key && self.touched.contains(&new_key) {
            return Err(Error::ConflictUpdateTwice);
          }
          let value_li: Vec<(ColId, OwnedDatum)> = dest_full
            .iter()
            .copied()
            .zip(dest_row.iter().cloned())
            .collect();
          ctx.checkpoint().await?;
          let mut txn = self.txn.lease().map_err(Error::from)?;
          txn.set_schema_fence(dest.fence);
          host.track_predicate_epoch(&mut txn, &dest.store).await?;
          if fresh_row(&dest.store, &mut txn, &new_handle, &dest_full, ctx)
            .await?
            .is_some()
          {
            return Err(Error::DuplicateKey);
          }
          if unique_conflict(
            &dest.store,
            &mut txn,
            ConflictProbe {
              probe_li: &dest_probe_li,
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
            .race(store.delete_with_old(&mut txn, handle, Some(&fresh.raw)))
            .await?
            .map_err(Error::from)?;
          if !deleted {
            return Ok(());
          }
          ensure_txn_xid(&mut txn).await?;
          dest
            .store
            .insert(&mut txn, &new_handle, &value_li)
            .map_err(Error::from)?;
          drop(txn);
          if new_key != key {
            self.touched.insert(new_key);
          }
          host
            .maintain_custom_index(
              DmlEvent::Delete,
              IndexHandle::new(handle),
              store,
              Some(&fresh.row),
              hook_new_row,
            )
            .await?;
          host
            .maintain_custom_index(
              DmlEvent::Insert,
              IndexHandle::new(&new_handle),
              &dest.store,
              None,
              &dest_row,
            )
            .await?;
          &dest.store
        } else {
          let updated_key = if pk_col_li.is_empty() {
            None
          } else {
            let new_handle = handle_of_row(store, projection, &updated, &pk_col_li)?;
            let new_key = store.row_key(&new_handle);
            (new_key != key).then_some(new_key)
          };
          if let Some(new_key) = &updated_key
            && !conflict.allow_repeat_update
            && self.touched.contains(new_key)
          {
            return Err(Error::ConflictUpdateTwice);
          }
          let updated_handle = {
            ctx.checkpoint().await?;
            let mut txn = self.txn.lease().map_err(Error::from)?;
            replace_row(
              &ReplaceSpec {
                store,
                projection,
                pk_col_li: &pk_col_li,
                probe_li: &probe_li,
              },
              &mut txn,
              handle,
              &updated,
              fresh,
              ctx,
            )
            .await?
          };
          let Some(updated_handle) = updated_handle else {
            return Ok(());
          };
          if let Some(new_key) = updated_key {
            self.touched.insert(new_key);
          }
          host
            .maintain_custom_index(
              DmlEvent::Update,
              IndexHandle::moved(&updated_handle, handle),
              store,
              Some(existing_full),
              hook_new_row,
            )
            .await?;
          store
        };
        // The replacement succeeded, so the index now reflects a stored row.
        if host.fk_enabled() {
          host
            .apply_fk_cascade(DmlEvent::Update, Some(existing_row), &updated, view)
            .await?;
        }
        host
          .capture_transition_row(DmlEvent::Update, Some(existing_row), &updated, view)
          .await?;
        self.updated_cnt = self.updated_cnt.saturating_add(1);
        host
          .after_row(DmlEvent::Update, Some(existing_row), &updated, view)
          .await?;
        self
          .push_returning(
            out,
            existing_row,
            &updated,
            ReturningTail::new(
              BareSide::New,
              Some(ReturningSys {
                table_oid: store.meta().pg_oid,
                xmin: fresh.xmin,
                xmax: cur_xid,
              }),
              Some(ReturningSys {
                table_oid: dest_store.meta().pg_oid,
                xmin: cur_xid,
                xmax: cur_xid,
              }),
            ),
            ctx,
          )
          .await
      }
      ConflictActionSpec::Select { lock, where_clause } => {
        let key = store.row_key(handle);
        // A locked `DO SELECT` that reaches a row this statement already
        // inserted affects it twice, exactly like `DO UPDATE`.
        if lock.is_some() && !conflict.allow_repeat_update && self.written.contains(&key) {
          return Err(Error::DuplicateConflictRow);
        }
        if let Some(strength) = lock {
          let key_li = from_ref(&key);
          ctx.checkpoint().await?;
          let mut txn = self.txn.lease().map_err(Error::from)?;
          ctx
            .race(txn.lock_key_li(key_li, *strength, LockWait::Block))
            .await?
            .map_err(Error::from)?;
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
        self
          .push_returning(
            out,
            existing_row,
            existing_row,
            ReturningTail::new(
              BareSide::Old,
              Some(ReturningSys {
                table_oid: store.meta().pg_oid,
                xmin: fresh.xmin,
                xmax: 0,
              }),
              None,
            ),
            ctx,
          )
          .await?;
        self.selected_cnt = self.selected_cnt.saturating_add(1);
        Ok(())
      }
    }
  }
}
