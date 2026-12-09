impl MergeExec {
  async fn apply_action<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi>(
    &mut self,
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
        let old_handle = row_handle_of(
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
        let mut fresh_combined = fresh_target.clone();
        if let Some(source) = row.source {
          fresh_combined.extend(source.iter().cloned());
        }
        if let Some(corr) = &mut self.correlated {
          corr.refresh(ctx, &fresh_combined).await?;
        }
        if let Some(where_pred) = &self.cfg.where_pred
          && !eval_pred_row(ctx, where_pred, &fresh_target).await?
        {
          return Ok(());
        }
        if let Some(when_using) = row.using_filter
          && !eval_pred_row(ctx, when_using, &fresh_target).await?
        {
          return Err(Error::PolicyViolation);
        }
        if let Some(using_pred) = &self.branch_using_update
          && !eval_pred_row(ctx, using_pred, &fresh_target).await?
        {
          return Err(Error::PolicyViolation);
        }
        if row.source.is_some() && !eval_pred_row(ctx, &self.on, &fresh_combined).await? {
          return Ok(());
        }
        if let Some(condition) = row.condition
          && !eval_pred_row(ctx, condition, &fresh_combined).await?
        {
          return Ok(());
        }
        let mut new_row = fresh_target.clone();
        for (slot, expr) in &set_li {
          let value = eval_expr_row(ctx, expr, &fresh_combined).await?;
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
        if let Some(corr) = &mut self.correlated {
          corr.refresh(ctx, &new_row).await?;
        }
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
        let source_phys = self.store.meta().phys_table_id;
        let crossing = route
          .as_ref()
          .is_some_and(|target| target.store.meta().phys_table_id != source_phys);
        let default_store: &TableStore = &self.store;
        let store = route
          .as_ref()
          .map_or(default_store, |target| &target.store);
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
          if let Some(corr) = &mut self.correlated {
            corr.refresh(ctx, &post).await?;
          }
          if eval_pred_row(ctx, delete_where, &post).await? {
            let source_store: &TableStore = &self.store;
            let deleted = {
              let mut txn = ctx.race(self.txn.lock()).await?;
              ctx
                .race(source_store.delete_with_old(&mut txn, &old_handle, Some(&fresh.raw)))
                .await?
                .map_err(Error::Store)?
            };
            if deleted {
              host
                .maintain_custom_index(
                  DmlEvent::Delete,
                  &old_handle,
                  source_store,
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
                    table_oid: source_store.meta().pg_oid,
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
        if crossing {
          let Some(target) = route.as_ref() else {
            return Err(Error::Invalid("partition route is missing"));
          };
          let dest_full = target.store.full_projection();
          let dest_row = project_into(
            &dest_full,
            &target.projection,
            &new_row,
            &target.store,
          );
          let dest_pk = remap_pk_col_li(
            &self.cfg.target_projection,
            &target.projection,
            &self.cfg.pk_col_li,
          );
          let new_handle = if dest_pk.is_empty() {
            host.resolve_handle(&dest_full, &dest_row, &dest_pk)?
          } else {
            handle_of_row(&target.store, &dest_full, &dest_row, &dest_pk)?
          };
          let value_li: Vec<(ColId, OwnedDatum)> = dest_full
            .iter()
            .copied()
            .zip(dest_row.iter().cloned())
            .collect();
          let dest_probe_li = compile_probe_li(&target.store, &dest_full)?;
          let mut txn = ctx.race(self.txn.lock()).await?;
          txn.set_schema_fence(target.fence);
          if fresh_row(&target.store, &mut txn, &new_handle, &dest_full, ctx)
            .await?
            .is_some()
          {
            return Err(Error::DuplicateKey);
          }
          if unique_conflict(
            &target.store,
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
            .race(self.store.delete_with_old(&mut txn, &old_handle, Some(&fresh.raw)))
            .await?
            .map_err(Error::Store)?;
          if !deleted {
            return Ok(());
          }
          target
            .store
            .insert(&mut txn, &new_handle, &value_li)
            .map_err(Error::Store)?;
          host
            .maintain_custom_index(
              DmlEvent::Delete,
              &old_handle,
              &self.store,
              Some(&fresh_target),
              &new_row,
            )
            .await?;
          host
            .maintain_custom_index(
              DmlEvent::Insert,
              &new_handle,
              &target.store,
              None,
              &dest_row,
            )
            .await?;
        } else {
          // A routed child receives its own column identifiers, so remap the
          // replacement row into the child projection before probing/writing.
          let (replace_proj, stored_row, replace_pk) = match route.as_ref() {
            Some(target) => {
              let child_full = store.full_projection();
              let child_row = project_into(&child_full, &target.projection, &new_row, store);
              let child_pk = remap_pk_col_li(
                &self.cfg.target_projection,
                &target.projection,
                &self.cfg.pk_col_li,
              );
              (child_full, child_row, child_pk)
            }
            None => (
              self.cfg.target_projection.clone(),
              new_row.clone(),
              self.cfg.pk_col_li.clone(),
            ),
          };
          let child_probe;
          let probe_li = if route.is_some() {
            child_probe = compile_probe_li(store, &replace_proj)?;
            child_probe.as_slice()
          } else {
            self.probe_li.as_slice()
          };
          let updated = {
            let mut txn = ctx.race(self.txn.lock()).await?;
            if let Some(target) = &route {
              txn.set_schema_fence(target.fence);
            }
            replace_row(
              &ReplaceSpec {
                store,
                projection: &replace_proj,
                pk_col_li: &replace_pk,
                probe_li,
              },
              &mut txn,
              &old_handle,
              &stored_row,
              &fresh,
              ctx,
            )
            .await?
          };
          let Some(updated) = updated else {
            return Ok(());
          };
          host
            .maintain_custom_index(
              DmlEvent::Update,
              &updated,
              store,
              Some(&fresh_target),
              &stored_row,
            )
            .await?;
        }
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
        let handle = row_handle_of(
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
        let mut fresh_combined = fresh_target.clone();
        if let Some(source) = row.source {
          fresh_combined.extend(source.iter().cloned());
        }
        if let Some(corr) = &mut self.correlated {
          corr.refresh(ctx, &fresh_combined).await?;
        }
        if let Some(where_pred) = &self.cfg.where_pred
          && !eval_pred_row(ctx, where_pred, &fresh_target).await?
        {
          return Ok(());
        }
        if let Some(when_using) = row.using_filter
          && !eval_pred_row(ctx, when_using, &fresh_target).await?
        {
          return Err(Error::PolicyViolation);
        }
        if let Some(using_pred) = &self.branch_using_delete
          && !eval_pred_row(ctx, using_pred, &fresh_target).await?
        {
          return Err(Error::PolicyViolation);
        }
        if row.source.is_some() && !eval_pred_row(ctx, &self.on, &fresh_combined).await? {
          return Ok(());
        }
        if let Some(condition) = row.condition
          && !eval_pred_row(ctx, condition, &fresh_combined).await?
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
        let store = route
          .as_ref()
          .map_or(default_store, |target| &target.store);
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
        if !deleted {
          return Ok(());
        }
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
        for (slot, expr) in col_li.iter().zip(&value_li) {
          let value = eval_expr_row(ctx, expr, value_row).await?;
          if let Some(dst) = new_row.get_mut(*slot) {
            *dst = value;
          }
        }
        // Omitted columns take their catalog default. A volatile default must
        // be evaluated through the host so `nextval` allocates a real value.
        for (slot, col) in self.cfg.target_projection.iter().enumerate() {
          if col_li.contains(&slot) {
            continue;
          }
          let Some(column) = self.store.meta().column(*col) else {
            continue;
          };
          let value = match &column.default_val {
            Some(OwnedDatum::Text(expr)) if is_nextval_default(expr.as_str()) => host
              .eval_default(expr.as_str())
              .await?
              .unwrap_or_else(|| column.default_val.clone().unwrap_or(OwnedDatum::Null)),
            Some(default) => default.clone(),
            None => OwnedDatum::Null,
          };
          if let Some(dst) = new_row.get_mut(slot) {
            *dst = value;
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
        if let Some(corr) = &mut self.correlated {
          corr.refresh(ctx, &new_row).await?;
        }
        if !host
          .validate_check_constraint_li(DmlEvent::Insert, &new_row)
          .await?
        {
          return Err(Error::Invalid("check constraint violated"));
        }
        if let Some(check) = check
          && !eval_pred_row(ctx, check, &new_row).await?
        {
          return Err(Error::PolicyViolation);
        }
        let route = host.route_partition(DmlEvent::Insert, &new_row)?;
        let default_store: &TableStore = &self.store;
        let store = route
          .as_ref()
          .map_or(default_store, |target| &target.store);
        let dest_full = store.full_projection();
        let source_proj = self.cfg.target_projection.as_slice();
        let (store_proj_owned, store_row): (Vec<ColId>, DataRow) = match route.as_ref() {
          Some(target) => (
            dest_full.clone(),
            project_into(&dest_full, &target.projection, &new_row, store),
          ),
          None => (self.cfg.target_projection.clone(), new_row.clone()),
        };
        let store_proj = store_proj_owned.as_slice();
        host.validate_row(store_proj, &store_row)?;
        host.validate_fk(DmlEvent::Insert, None, &store_row).await?;
        let store_pk = remap_pk_col_li(source_proj, store_proj, &self.cfg.pk_col_li);
        let handle = if store_pk.is_empty() {
          host.resolve_handle(store_proj, &store_row, &store_pk)?
        } else {
          handle_of_row(store, store_proj, &store_row, &store_pk)?
        };
        let store_value_li: Vec<(ColId, OwnedDatum)> = store_proj
          .iter()
          .copied()
          .zip(store_row.iter().cloned())
          .collect();
        let store_probe_li = compile_probe_li(store, store_proj)?;
        {
          let mut txn = ctx.race(self.txn.lock()).await?;
          if let Some(target) = &route {
            txn.set_schema_fence(target.fence);
          }
          if !txn.can_pipeline() {
            let mut key_li = vec![store.row_key(&handle)];
            key_li.extend(unique_probe_key_li(
              &store_probe_li,
              store_proj,
              &store_row,
            )?);
            ctx
              .race(txn.lock_key_li(&key_li, LockStrength::Update, LockWait::Block))
              .await?
              .map_err(Error::Store)?;
          }
          if fresh_row(store, &mut txn, &handle, &dest_full, ctx)
            .await?
            .is_some()
          {
            return Err(Error::DuplicateKey);
          }
          if unique_conflict(
            store,
            &mut txn,
            ConflictProbe {
              probe_li: &store_probe_li,
              own_handle: None,
              row: (&store_row, store_proj),
              locked: true,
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
          store
            .insert(&mut txn, &handle, &store_value_li)
            .map_err(Error::Store)?;
        }
        host
          .maintain_custom_index(DmlEvent::Insert, &handle, store, None, &store_row)
          .await?;
        host
          .capture_transition_row(DmlEvent::Insert, None, &store_row)
          .await?;
        host.after_row(DmlEvent::Insert, None, &store_row).await?;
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
