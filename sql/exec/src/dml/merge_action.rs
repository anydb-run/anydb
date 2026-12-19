impl<B: KvClient> MergeExec<B> {
  async fn apply_action<D: SqlDialect, P: SysViewHostSpi, H: DmlHostSpi<B>>(
    &mut self,
    action: MergeActionSpec,
    row: MergeRow<'_>,
    out: &mut Vec<DataRow>,
    ctx: &mut ExecContext<D, P, B>,
    host: &mut H,
  ) -> Result<()> {
    let check = row.check;
    let cur_xid = if matches!(action, MergeActionSpec::Nothing) {
      0
    } else {
      let mut txn = ctx.race(self.txn.lock()).await?;
      ensure_txn_xid(&mut txn).await?
    };
    match action {
      MergeActionSpec::Nothing => {}
      MergeActionSpec::Update { set_li } => {
        let Some(old_row) = row.target else {
          return Ok(());
        };
        // Route the scanned row to its physical leaf before locking: a
        // partitioned parent owns no rows, so locking `self.store` would miss
        // the row entirely.
        let target_width = self.cfg.target_projection.len();
        let scanned = old_row.get(..target_width).unwrap_or(old_row.as_slice());
        let row_view = (self.store.as_ref(), self.cfg.target_projection.as_slice());
        let route_in = host.route_partition(DmlEvent::Update, scanned, row_view)?;
        let mut located = None;
        if let Some(target) = route_in.as_ref() {
          let store = &target.store;
          let proj = target.projection.as_slice();
          let pk = remap_pk_col_li(
            &self.cfg.target_projection,
            &target.projection,
            &self.cfg.pk_col_li,
          );
          let full = store.full_projection();
          let handle = row_handle_of(store, proj, old_row, &pk)?;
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
          let proj = self.cfg.target_projection.as_slice();
          let pk = self.cfg.pk_col_li.clone();
          let full = store.full_projection();
          let handle = row_handle_of(store, proj, old_row, &pk)?;
          let fresh = {
            let mut txn = ctx.race(self.txn.lock()).await?;
            fresh_row(store, &mut txn, &handle, &full, ctx).await?
          };
          if let Some(fresh) = fresh {
            located = Some((store, proj, pk, handle, fresh));
          }
        }
        // Re-read under the lock and re-evaluate the join and clause condition
        // on the latest row: `MERGE` must never overwrite a concurrent update
        // from a stale snapshot.
        let Some((src_store, src_proj, src_pk, old_handle, fresh)) = located else {
          return Ok(());
        };
        let fresh_target = project_row(&fresh.value_li, src_proj);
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
          let value = match self.cfg.target_projection.get(*slot) {
            Some(col_id) => host.coerce_value(self.store.as_ref(), *col_id, value)?,
            None => value,
          };
          if let Some(dst) = new_row.get_mut(*slot) {
            *dst = value;
          }
        }
        if matches!(
          host
            .before_row(
              DmlEvent::Update,
              &mut new_row,
              Some(&fresh_target),
              row_view,
            )
            .await?,
          BeforeOutcome::Skip
        ) {
          return Ok(());
        }
        host
          .compute_generated_col_li(DmlEvent::Update, &mut new_row, row_view)
          .await?;
        if let Some(corr) = &mut self.correlated {
          corr.refresh(ctx, &new_row).await?;
        }
        if !host
          .validate_check_constraint_li(DmlEvent::Update, &new_row, row_view)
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
        let route = host.route_partition(DmlEvent::Update, &new_row, row_view)?;
        let source_phys = src_store.meta().phys_table_id;
        let crossing = route
          .as_ref()
          .is_some_and(|target| target.store.meta().phys_table_id != source_phys);
        let store = route.as_ref().map_or(src_store, |target| &target.store);
        host
          .validate_fk(DmlEvent::Update, Some(&fresh_target), &new_row, row_view)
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
            let source_store: &TableStore = src_store;
            let deleted = {
              let mut txn = ctx.race(self.txn.lock()).await?;
              ctx
                .race(source_store.delete_with_old(&mut txn, &old_handle, Some(&fresh.raw)))
                .await?
                .map_err(Error::from)?
            };
            if deleted {
              let old_full;
              let new_full;
              let (old_hook_row, new_hook_row): (&[OwnedDatum], &[OwnedDatum]) =
                if route.is_some()
                  || src_store.meta().phys_table_id != self.store.meta().phys_table_id
                {
                  let full = source_store.full_projection();
                  old_full = if src_proj == full.as_slice() {
                    fresh_target.clone()
                  } else {
                    project_into(&full, src_proj, &fresh_target, source_store)
                  };
                  new_full = if src_proj == full.as_slice() {
                    new_row.clone()
                  } else {
                    project_into(&full, src_proj, &new_row, source_store)
                  };
                  (&old_full, &new_full)
                } else {
                  (fresh_target.as_slice(), new_row.as_slice())
                };
              host
                .maintain_custom_index(
                  DmlEvent::Delete,
                  IndexHandle::new(&old_handle),
                  source_store,
                  Some(old_hook_row),
                  new_hook_row,
                )
                .await?;
              host
                .apply_fk_cascade(DmlEvent::Delete, Some(&fresh_target), &new_row, row_view)
                .await?;
              host
                .capture_transition_row(
                  DmlEvent::Delete,
                  Some(&fresh_target),
                  &new_row,
                  row_view,
                )
                .await?;
              let null_row = vec![OwnedDatum::Null; new_row.len()];
              let old_sys = ReturningSys {
                table_oid: source_store.meta().pg_oid,
                xmin: fresh.xmin,
                xmax: cur_xid,
              };
              let tail = ReturningTail::new(BareSide::Old, Some(old_sys), None);
              push_returning_row(
                out,
                self.returning.as_deref(),
                &fresh_target,
                &null_row,
                tail,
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
            host.resolve_handle(&target.store, &dest_full, &dest_row, &dest_pk)?
          } else {
            handle_of_row(&target.store, &dest_full, &dest_row, &dest_pk)?
          };
          let value_li: Vec<(ColId, OwnedDatum)> =
            dest_full.iter().cloned().zip(dest_row.iter().cloned()).collect();
          let dest_probe_li = compile_probe_li(&target.store, &dest_full)?;
          let mut txn = ctx.race(self.txn.lock()).await?;
          txn.set_schema_fence(target.fence);
          host
            .track_predicate_epoch(&mut txn, &target.store)
            .await?;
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
            .race(src_store.delete_with_old(&mut txn, &old_handle, Some(&fresh.raw)))
            .await?
            .map_err(Error::from)?;
          if !deleted {
            return Ok(());
          }
          target
            .store
            .insert(&mut txn, &new_handle, &value_li)
            .map_err(Error::from)?;
          let full = src_store.full_projection();
          let old_full = if src_proj == full.as_slice() {
            fresh_target.clone()
          } else {
            project_into(&full, src_proj, &fresh_target, src_store)
          };
          let new_full = if src_proj == full.as_slice() {
            new_row.clone()
          } else {
            project_into(&full, src_proj, &new_row, src_store)
          };
          host
            .maintain_custom_index(
              DmlEvent::Delete,
              IndexHandle::new(&old_handle),
              src_store,
              Some(&old_full),
              &new_full,
            )
            .await?;
          host
            .maintain_custom_index(
              DmlEvent::Insert,
              IndexHandle::new(&new_handle),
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
            None => (src_proj.to_vec(), new_row.clone(), src_pk.clone()),
          };
          // A routed source or destination compiles its own unique probes
          // against the physical leaf's full projection.
          let child_probe;
          let probe_li = if route.is_none()
            && src_store.meta().phys_table_id == self.store.meta().phys_table_id
          {
            self.probe_li.as_slice()
          } else {
            child_probe = compile_probe_li(store, &store.full_projection())?;
            child_probe.as_slice()
          };
          let updated = {
            let mut txn = ctx.race(self.txn.lock()).await?;
            if let Some(target) = &route {
              txn.set_schema_fence(target.fence);
            }
            host.track_predicate_epoch(&mut txn, store).await?;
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
          // Custom indexes read rows aligned with the physical store's full
          // projection, so a partitioned target is remapped before the hook.
          let old_full;
          let new_full;
          let (old_hook_row, new_hook_row): (&[OwnedDatum], &[OwnedDatum]) =
            if route.is_some()
              || src_store.meta().phys_table_id != self.store.meta().phys_table_id
            {
              let full = store.full_projection();
              old_full = if src_proj == full.as_slice() {
                fresh_target.clone()
              } else {
                project_into(&full, src_proj, &fresh_target, store)
              };
              new_full = if replace_proj.as_slice() == full.as_slice() {
                stored_row.clone()
              } else {
                project_into(&full, &replace_proj, &stored_row, store)
              };
              (&old_full, &new_full)
            } else {
              (fresh_target.as_slice(), stored_row.as_slice())
            };
          host
            .maintain_custom_index(
              DmlEvent::Update,
              IndexHandle::moved(&updated, &old_handle),
              store,
              Some(old_hook_row),
              new_hook_row,
            )
            .await?;
        }
        host
          .apply_fk_cascade(DmlEvent::Update, Some(&fresh_target), &new_row, row_view)
          .await?;
        host
          .capture_transition_row(
            DmlEvent::Update,
            Some(&fresh_target),
            &new_row,
            row_view,
          )
          .await?;
        host
          .after_row(DmlEvent::Update, Some(&fresh_target), &new_row, row_view)
          .await?;
        let old_sys = ReturningSys {
          table_oid: src_store.meta().pg_oid,
          xmin: fresh.xmin,
          xmax: cur_xid,
        };
        let new_sys = ReturningSys {
          table_oid: store.meta().pg_oid,
          xmin: cur_xid,
          xmax: cur_xid,
        };
        let tail = ReturningTail::new(BareSide::New, Some(old_sys), Some(new_sys));
        push_returning_row(
          out,
          self.returning.as_deref(),
          &fresh_target,
          &new_row,
          tail,
          ctx,
        )
        .await?;
      }
      MergeActionSpec::Delete => {
        let Some(old_row) = row.target else {
          return Ok(());
        };
        // The scanned row must resolve to its physical partition before the
        // lock: the parent store of a partitioned table owns no rows.
        let target_width = self.cfg.target_projection.len();
        let scanned = old_row.get(..target_width).unwrap_or(old_row.as_slice());
        let row_view = (self.store.as_ref(), self.cfg.target_projection.as_slice());
        let route_in = host.route_partition(DmlEvent::Delete, scanned, row_view)?;
        let mut located = None;
        if let Some(target) = route_in.as_ref() {
          let store = &target.store;
          let proj = target.projection.as_slice();
          let pk = remap_pk_col_li(
            &self.cfg.target_projection,
            &target.projection,
            &self.cfg.pk_col_li,
          );
          let full = store.full_projection();
          let handle = row_handle_of(store, proj, old_row, &pk)?;
          let fresh = {
            let mut txn = ctx.race(self.txn.lock()).await?;
            txn.set_schema_fence(target.fence);
            fresh_row(store, &mut txn, &handle, &full, ctx).await?
          };
          if let Some(fresh) = fresh {
            located = Some((store, proj, handle, fresh));
          }
        }
        if located.is_none() {
          let store = self.store.as_ref();
          let proj = self.cfg.target_projection.as_slice();
          let pk = self.cfg.pk_col_li.clone();
          let full = store.full_projection();
          let handle = row_handle_of(store, proj, old_row, &pk)?;
          let fresh = {
            let mut txn = ctx.race(self.txn.lock()).await?;
            fresh_row(store, &mut txn, &handle, &full, ctx).await?
          };
          if let Some(fresh) = fresh {
            located = Some((store, proj, handle, fresh));
          }
        }
        let Some((src_store, src_proj, handle, fresh)) = located else {
          return Ok(());
        };
        let fresh_target = project_row(&fresh.value_li, src_proj);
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
          host
            .before_row(
              DmlEvent::Delete,
              &mut delete_row,
              Some(&fresh_target),
              row_view,
            )
            .await?,
          BeforeOutcome::Skip
        ) {
          return Ok(());
        }
        host
          .compute_generated_col_li(DmlEvent::Delete, &mut delete_row, row_view)
          .await?;
        if !host
          .validate_check_constraint_li(DmlEvent::Delete, &delete_row, row_view)
          .await?
        {
          return Err(Error::Invalid("check constraint violated"));
        }
        let route = host.route_partition(DmlEvent::Delete, &delete_row, row_view)?;
        let store = route.as_ref().map_or(src_store, |target| &target.store);
        host
          .validate_fk(DmlEvent::Delete, Some(&fresh_target), &delete_row, row_view)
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
          return Ok(());
        }
        let old_full;
        let new_full;
        let (old_hook_row, new_hook_row): (&[OwnedDatum], &[OwnedDatum]) = if route.is_some()
          || src_store.meta().phys_table_id != self.store.meta().phys_table_id
        {
          let full = store.full_projection();
          old_full = if src_proj == full.as_slice() {
            fresh_target.clone()
          } else {
            project_into(&full, src_proj, &fresh_target, store)
          };
          new_full = if src_proj == full.as_slice() {
            delete_row.clone()
          } else {
            project_into(&full, src_proj, &delete_row, store)
          };
          (&old_full, &new_full)
        } else {
          (fresh_target.as_slice(), delete_row.as_slice())
        };
        host
          .maintain_custom_index(
            DmlEvent::Delete,
            IndexHandle::new(&handle),
            store,
            Some(old_hook_row),
            new_hook_row,
          )
          .await?;
        host
          .apply_fk_cascade(DmlEvent::Delete, Some(&fresh_target), &delete_row, row_view)
          .await?;
        host
          .capture_transition_row(
            DmlEvent::Delete,
            Some(&fresh_target),
            &delete_row,
            row_view,
          )
          .await?;
        host
          .after_row(DmlEvent::Delete, Some(&fresh_target), &delete_row, row_view)
          .await?;
        let new_row = vec![OwnedDatum::Null; fresh_target.len()];
        let old_sys = ReturningSys {
          table_oid: store.meta().pg_oid,
          xmin: fresh.xmin,
          xmax: cur_xid,
        };
        let tail = ReturningTail::new(BareSide::Old, Some(old_sys), None);
        push_returning_row(
          out,
          self.returning.as_deref(),
          &fresh_target,
          &new_row,
          tail,
          ctx,
        )
        .await?;
      }
      MergeActionSpec::Insert { col_li, value_li } => {
        // Values were bound against `target ++ source`; for an absent target
        // the executor supplied a NULL-padded combined row.
        let value_row = row.combined;
        let row_view = (self.store.as_ref(), self.cfg.target_projection.as_slice());
        let mut new_row = vec![OwnedDatum::Null; self.cfg.target_projection.len()];
        for (slot, expr) in col_li.iter().zip(&value_li) {
          let value = eval_expr_row(ctx, expr, value_row).await?;
          let value = match self.cfg.target_projection.get(*slot) {
            Some(col_id) => host.coerce_value(self.store.as_ref(), *col_id, value)?,
            None => value,
          };
          if let Some(dst) = new_row.get_mut(*slot) {
            *dst = value;
          }
        }
        // Every omitted column takes its catalog default. A textual default is
        // opaque SQL, so it must be evaluated through the host; a host without
        // that capability rejects the statement instead of storing the
        // expression text or inventing a NULL.
        for (slot, col) in self.cfg.target_projection.iter().enumerate() {
          if col_li.contains(&slot) {
            continue;
          }
          let Some(column) = self.store.meta().column(*col) else {
            continue;
          };
          // Generated columns are derived by the refresh below, not here.
          if column.attgenerated != GeneratedKind::None {
            continue;
          }
          let value = match &column.default_val {
            Some(OwnedDatum::Text(expr)) => host
              .eval_default(*col, expr.as_str(), false)
              .await?
              .ok_or(Error::Invalid("column default cannot be evaluated"))?,
            Some(default) => default.clone(),
            None => OwnedDatum::Null,
          };
          let value = host.coerce_value(self.store.as_ref(), *col, value)?;
          if let Some(dst) = new_row.get_mut(slot) {
            *dst = value;
          }
        }
        if matches!(
          host
            .before_row(DmlEvent::Insert, &mut new_row, None, row_view)
            .await?,
          BeforeOutcome::Skip
        ) {
          return Ok(());
        }
        host
          .compute_generated_col_li(DmlEvent::Insert, &mut new_row, row_view)
          .await?;
        if let Some(corr) = &mut self.correlated {
          corr.refresh(ctx, &new_row).await?;
        }
        if !host
          .validate_check_constraint_li(DmlEvent::Insert, &new_row, row_view)
          .await?
        {
          return Err(Error::Invalid("check constraint violated"));
        }
        if let Some(check) = check
          && !eval_pred_row(ctx, check, &new_row).await?
        {
          return Err(Error::PolicyViolation);
        }
        let route = host.route_partition(DmlEvent::Insert, &new_row, row_view)?;
        let store = route
          .as_ref()
          .map_or(self.store.as_ref(), |target| &target.store);
        let dest_full = store.full_projection();
        let source_proj = self.cfg.target_projection.as_slice();
        // `route_proj` maps each parent slot to its child column identifier,
        // while `store_row` follows the child's physical projection order.
        let (route_proj, store_row): (&[ColId], DataRow) = match route.as_ref() {
          Some(target) => (
            target.projection.as_slice(),
            project_into(&dest_full, &target.projection, &new_row, store),
          ),
          None => (source_proj, new_row.clone()),
        };
        let store_proj = if route.is_some() {
          dest_full.as_slice()
        } else {
          source_proj
        };
        // Constraints live on the parent `TableMeta`, so validation always
        // sees the parent column identifiers and row order.
        host.validate_row(&self.cfg.target_projection, &new_row)?;
        host
          .validate_fk(DmlEvent::Insert, None, &new_row, row_view)
          .await?;
        let store_pk = remap_pk_col_li(source_proj, route_proj, &self.cfg.pk_col_li);
        let handle = if store_pk.is_empty() {
          host.resolve_handle(store, store_proj, &store_row, &store_pk)?
        } else {
          handle_of_row(store, store_proj, &store_row, &store_pk)?
        };
        let store_value_li: Vec<(ColId, OwnedDatum)> =
          store_proj.iter().cloned().zip(store_row.iter().cloned()).collect();
        let store_probe_li = compile_probe_li(store, store_proj)?;
        {
          let mut txn = ctx.race(self.txn.lock()).await?;
          if let Some(target) = &route {
            txn.set_schema_fence(target.fence);
          }
          host.track_predicate_epoch(&mut txn, store).await?;
          if !txn.can_pipeline() {
            let mut key_li = vec![store.row_key(&handle)];
            key_li.extend(unique_probe_key_li(&store_probe_li, store_proj, &store_row)?);
            ctx
              .race(txn.lock_key_li(&key_li, LockStrength::Update, LockWait::Block))
              .await?
              .map_err(Error::from)?;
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
            .map_err(Error::from)?;
        }
        let index_handle = IndexHandle::new(&handle);
        host
          .maintain_custom_index(DmlEvent::Insert, index_handle, store, None, &store_row)
          .await?;
        host
          .capture_transition_row(DmlEvent::Insert, None, &new_row, row_view)
          .await?;
        host
          .after_row(DmlEvent::Insert, None, &new_row, row_view)
          .await?;
        let old_row = vec![OwnedDatum::Null; new_row.len()];
        let new_sys = ReturningSys {
          table_oid: store.meta().pg_oid,
          xmin: cur_xid,
          xmax: 0,
        };
        let tail = ReturningTail::new(BareSide::New, None, Some(new_sys));
        push_returning_row(
          out,
          self.returning.as_deref(),
          &old_row,
          &new_row,
          tail,
          ctx,
        )
        .await?;
      }
    }
    Ok(())
  }
}
