//! `INSERT ... [ON CONFLICT ...] [RETURNING ...]` execution.

use super::*;
use crate::partition_move::{PartitionMoveReq, move_partitioned_row};

/// Inputs of one `INSERT` execution.
pub(super) struct InsertReq<'a> {
  pub(super) ctx: DmlExecCtx<'a>,
  pub(super) insert: &'a InsertNode,
  pub(super) defer_autoid: bool,
}

pub(super) async fn run_insert(req: InsertReq<'_>) -> PgResult<DmlOut> {
  let InsertReq {
    ctx,
    insert,
    defer_autoid,
  } = req;
  let DmlExecCtx {
    bridge,
    plan,
    plan_ref,
    slot,
    sys_host,
    param_li,
    cte_state,
  } = ctx;
  let table = bridge.table_meta(insert.table_id)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_diag)?;
  let returning_slot = slot_with_range_subquery_li(&ctx, insert.returning_li.clone()).await?;
  let target_col_li = col_ref_li(plan_ref, insert.col_li.clone())?;
  reject_generated_insert(&table, &target_col_li)?;
  let source_row_li = if let Some(source) = insert.source_plan {
    pinned(|| {
      execute_query_plan_with_cte(
        bridge,
        plan,
        param_li.to_vec(),
        Some(source),
        None,
        Some(cte_state),
      )
    })
    .await?
  } else {
    value_row_li(&ctx, (insert.source_li.clone(), insert.row_len)).await?
  };

  let mut txn = bridge.txn.lock().await;
  let cur_xid = txn_xid(&txn);
  let has_trigger = needs_pl_host(bridge.engine, &table);
  let has_check = table
    .constraint_li
    .iter()
    .any(|c| c.kind == ConstraintKind::Check);
  let has_generated = table
    .column_li
    .iter()
    .any(|c| c.attgenerated != GeneratedKind::None);
  let has_default = table.column_li.iter().any(|c| {
    c.attgenerated == GeneratedKind::None && matches!(c.default_val, Some(OwnedDatum::Text(_)))
  });
  let has_gin = bridge.engine.tier2.has_gin(table.table_id.get());
  let has_partial_unique = has_partial_unique(&table);
  let need_pl_session =
    has_trigger || has_check || has_generated || has_default || has_partial_unique;
  let mut pl_host = if need_pl_session {
    bridge.routine_host()
  } else {
    None
  };
  let mut capture = if has_trigger {
    TransitionCapture::new(true, true, bridge.engine.exec.work_mem)
  } else {
    TransitionCapture::new(false, false, 0)
  };
  // One spill device owns every sealed transition segment for this statement,
  // so the trigger replay reads exactly what the capture wrote.
  let mut spill = HioSpill::default();

  if has_trigger && let Some(host) = pl_host.as_mut() {
    drop(txn);
    let trigger_res = bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: table.table_id.get(),
        meta: &table,
        event: Event::Insert,
        timing: Timing::Before,
        host,
        capture: None,
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await;
    txn = bridge.txn.lock().await;
    trigger_res.map_err(tier2_diag)?;
  }

  let mut out = Vec::new();
  let mut after_row_li: Vec<AfterRowPending> = Vec::new();
  let mut affected_cnt = 0_usize;
  let mut auto_id_fetch_cnt = 0_u64;
  let mut touched: HashSet<Vec<u8>> = HashSet::default();
  let mut written: HashSet<Vec<u8>> = HashSet::default();
  let full_projection = store.full_projection();
  let identity = table_identity(bridge.engine, bridge.auth, insert.table_id);
  let is_partitioned =
    bridge
      .engine
      .tier2
      .is_partitioned(table.tenant_id, table.db_id, table.name.as_str());
  let fk_li = table_fk_li(bridge.engine, bridge.auth, insert.table_id);
  let need_validate = !fk_li.is_empty()
    || has_check
    || table.column_li.iter().any(|c| !c.dropped && c.not_null)
    || table
      .constraint_li
      .iter()
      .any(|c| c.kind == ConstraintKind::NotNull)
    || table.column_li.iter().any(|c| c.enum_type_oid.is_some());
  let col_pos_li = if has_gin {
    col_pos_map(&table)
  } else {
    Vec::new()
  };
  let empty_row_val_li: Vec<(ColId, OwnedDatum)> = if insert.returning_li.is_empty() {
    Vec::new()
  } else {
    full_projection
      .iter()
      .map(|cid| (*cid, OwnedDatum::Null))
      .collect()
  };
  // The arbiter decides which unique index absorbs the conflict; any other
  // index stays a unique violation. An expression arbiter names exact ids.
  let (arbiter_col_li, arbiter_index_li) = match &insert.on_conflict {
    Some(conflict) => (
      Some(col_ref_li(plan_ref, conflict.target_li.clone())?),
      conflict.arbiter_index_li.as_slice(),
    ),
    None => (None, &[][..]),
  };

  for source_row in source_row_li {
    check_abort(bridge.abort)?;
    let mut supplied: Vec<(ColId, OwnedDatum)> =
      target_col_li.iter().copied().zip(source_row).collect();
    let identity_missing = identity.is_some_and(|col| {
      supplied
        .iter()
        .all(|(id, value)| *id != col || value.is_null())
    });
    let mut allocated = None;
    if identity_missing
      && !defer_autoid
      && let Some(col) = identity
    {
      let alloc = pinned(|| alloc_auto_id(bridge, &table, col)).await?;
      auto_id_fetch_cnt = auto_id_fetch_cnt.saturating_add(1);
      supplied.retain(|(id, _)| *id != col);
      supplied.push((col, value_of_kind(alloc.kind, alloc.value)));
      allocated = Some(alloc);
    }

    let mut row = full_row(&table, &full_projection, &supplied)?;
    if has_default && let Some(host) = pl_host.as_mut() {
      apply_default_li(bridge, &table, &supplied, &mut row, host).await?;
    }
    let mut row_image = if has_trigger || has_gin {
      Some(to_row_image(&table, &row))
    } else {
      None
    };
    if has_trigger
      && let Some(host) = pl_host.as_mut()
      && let Some(img) = row_image.take()
    {
      drop(txn);
      let before_res = bridge
        .engine
        .tier2
        .fire_before_row(BeforeRowReq {
          table_id: table.table_id.get(),
          meta: &table,
          event: Event::Insert,
          old: None,
          new: img.clone(),
          target_col_li: &target_col_li,
          host,
          engine: bridge.engine,
          budget: bridge.budget,
          abort: bridge.abort,
        })
        .await;
      txn = bridge.txn.lock().await;
      let before_act = before_res.map_err(tier2_diag)?;
      match before_act.action {
        Action::Skip => continue,
        Action::Proceed(rewritten) => {
          from_row_image(&table, &rewritten, &mut row);
          row_image = Some(rewritten);
        }
        Action::Continue => {
          row_image = Some(img);
        }
      }
    }

    // Generated columns are computed after BEFORE triggers and before any
    // constraint, index or handle uses the row.
    if has_generated && let Some(host) = pl_host.as_mut() {
      let mut img = to_row_image(&table, &row);
      recompute_generated_with_host(&table, &mut img, host).map_err(tier2_diag)?;
      from_row_image(&table, &img, &mut row);
      if has_trigger || has_gin {
        row_image = Some(img);
      }
    }

    let resolved_part = if is_partitioned {
      Some(resolve_target_partition(bridge, &table, &row)?)
    } else {
      None
    };
    let (target_meta, target_store) = match &resolved_part {
      Some((m, s)) => (m, s),
      None => (&table, &store),
    };
    // A plan is bound against the parent descriptor, but the row lands in a
    // child whose own version can change independently. Fencing the child
    // makes the commit conflict with a concurrent partition DDL instead of
    // writing through a stale child schema.
    if resolved_part.is_some() {
      txn.set_schema_fence(SchemaFence::from_meta(target_meta));
    }
    let mut target_row = remap_row_if_needed(&table, target_meta, &row);
    let mut target_row_image = if has_trigger || has_check {
      Some(to_row_image(target_meta, &target_row))
    } else {
      None
    };
    let target_proj = if is_partitioned {
      target_store.full_projection()
    } else {
      full_projection.clone()
    };

    let handle_opt = encode_pk_handle(target_meta, &target_row);
    // A partition child may order its columns differently from the parent the
    // statement was bound against, so the arbiter target is remapped by name.
    let target_arbiter_li = arbiter_col_li
      .as_ref()
      .map(|col_li| remap_col_li(&table, target_meta, col_li));
    let conflict = pinned(|| {
      find_conflict(
        ConflictProbe {
          store: target_store,
          table: target_meta,
          projection: &target_proj,
          row: &target_row,
          handle: handle_opt.as_ref(),
          arbiter: target_arbiter_li.as_deref(),
          arbiter_index_li,
          pl_host: pl_host.as_mut(),
        },
        &mut txn,
      )
    })
    .await?;

    if let Some((existing_handle, existing, constraint)) = conflict {
      if let Some(alloc) = allocated.take() {
        let _ = rollback_auto_id(bridge.engine, &alloc);
      }
      let Some(conflict) = &insert.on_conflict else {
        let diag = PgDiag::new(
          SQLSTATE_UNIQUE_VIOLATION,
          "duplicate key value violates unique constraint",
        )
        .with_table(table.name.as_str());
        let diag = if constraint.is_empty() {
          diag
        } else {
          diag.with_constraint(constraint.as_str())
        };
        return Err(diag.into());
      };
      let existing_parent = remap_row_if_needed(target_meta, &table, &existing);
      let existing_value = row_value_li(&existing_parent);
      let mut combined = existing_value.clone();
      combined.extend(row_value_li(&row));
      if !matches!(conflict.action, ConflictAction::Nothing)
        && let Some(filter) = conflict.using_filter
        && !predicate_holds_env(
          plan_ref,
          filter,
          &combined,
          slot,
          dml_eval_env(sys_host, bridge.stmt_now_micro),
        )
        .map_err(exec_diag)?
      {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "new row violates row security policy",
        ));
      }
      match &conflict.action {
        ConflictAction::Nothing => continue,
        ConflictAction::Select {
          lock_mode,
          where_clause,
        } => {
          let conflict_key = target_store.row_key(&existing_handle);
          if (lock_mode.is_some() && written.contains(&conflict_key))
            || !touched.insert(conflict_key)
          {
            return Err(Box::new(PgErr::on_conflict_select_affects_row_twice()));
          }
          if let Some(where_clause) = where_clause
            && !predicate_holds_env(
              plan_ref,
              *where_clause,
              &combined,
              slot,
              dml_eval_env(sys_host, bridge.stmt_now_micro),
            )
            .map_err(exec_diag)?
          {
            continue;
          }
          if let Some(strength) = lock_mode {
            let key_li = [target_store.row_key(&existing_handle)];
            txn
              .lock_key_li(&key_li, store_lock_strength(*strength), LockWait::Block)
              .await
              .map_err(store_diag)?;
          }
          if !insert.returning_li.is_empty() {
            out.push(returning_row(ReturningReq {
              plan_ref,
              slot: &returning_slot,
              sys_host,
              now_micro: bridge.stmt_now_micro,
              range: insert.returning_li.clone(),
              returning_old_new: insert.returning_old_new.as_ref(),
              old_row: Some(&existing_parent),
              new_row: &existing_parent,
              sys_col_li: &insert.sys_col_li,
              extra_row: &[],
              table_oid: table.pg_oid,
              xmin: cur_xid,
              xmax: 0,
              default_to_old: false,
            })?);
          }
          affected_cnt = affected_cnt.saturating_add(1);
          continue;
        }
        ConflictAction::Update {
          set_li,
          where_clause,
        } => {
          if let Some(where_clause) = where_clause
            && !predicate_holds_env(
              plan_ref,
              *where_clause,
              &combined,
              slot,
              dml_eval_env(sys_host, bridge.stmt_now_micro),
            )
            .map_err(exec_diag)?
          {
            continue;
          }
          let conflict_key = target_store.row_key(&existing_handle);
          if written.contains(&conflict_key) || !touched.insert(conflict_key.clone()) {
            return Err(
              Box::new(
                PgDiag::new(
                  SQLSTATE_CARDINALITY_VIOLATION,
                  "ON CONFLICT DO UPDATE command cannot affect row a second time",
                )
                .with_hint(
                  "Ensure that no rows proposed for insertion within the same command have duplicate constrained values.",
                ),
              ),
            );
          }
          txn
            .lock_key_li(&[conflict_key], StoreLockStrength::Update, LockWait::Block)
            .await
            .map_err(store_diag)?;
          let upd_assign_li = assignment_li(plan_ref, set_li.clone())?;
          let upd_col_li: Vec<ColId> = upd_assign_li.iter().map(|a| a.col_id).collect();
          let mut updated_parent = existing_parent.clone();
          for assignment in &upd_assign_li {
            reject_generated_update_col(&table, assignment.col_id)?;
            let value = eval_expr_env(
              plan_ref,
              assignment.value,
              &combined,
              slot,
              dml_eval_env(sys_host, bridge.stmt_now_micro),
            )
            .map_err(exec_diag)?;
            let coerced = if let Some(col_meta) = table.column(assignment.col_id) {
              coerce_for_column(col_meta, value)?
            } else {
              value
            };
            if let Some(pos) = full_projection
              .iter()
              .position(|col| *col == assignment.col_id)
            {
              updated_parent[pos].1 = coerced;
            }
          }
          let mut upd_img = if has_trigger || has_gin || has_check {
            Some(to_row_image(&table, &updated_parent))
          } else {
            None
          };
          if has_trigger
            && let Some(host) = pl_host.as_mut()
            && let Some(img) = upd_img.take()
          {
            let old_parent_img = to_row_image(&table, &existing_parent);
            drop(txn);
            let before_res = bridge
              .engine
              .tier2
              .fire_before_row(BeforeRowReq {
                table_id: table.table_id.get(),
                meta: &table,
                event: Event::Update,
                old: Some(&old_parent_img),
                new: img.clone(),
                target_col_li: &upd_col_li,
                host,
                engine: bridge.engine,
                budget: bridge.budget,
                abort: bridge.abort,
              })
              .await;
            txn = bridge.txn.lock().await;
            let before_upd = before_res.map_err(tier2_diag)?;
            match before_upd.action {
              Action::Skip => continue,
              Action::Proceed(rewritten) => {
                from_row_image(&table, &rewritten, &mut updated_parent);
                upd_img = Some(rewritten);
              }
              Action::Continue => {
                upd_img = Some(img);
              }
            }
          }
          if has_generated && let Some(host) = pl_host.as_mut() {
            recompute_generated_row_li(
              &table,
              &mut updated_parent,
              &mut upd_img,
              has_trigger || has_gin || has_check,
              host,
            )?;
          }
          if let Some(check) = insert.check {
            let updated_val_li = row_value_li(&updated_parent);
            if !predicate_holds_env(
              plan_ref,
              check,
              &updated_val_li,
              slot,
              dml_eval_env(sys_host, bridge.stmt_now_micro),
            )
            .map_err(exec_diag)?
            {
              return Err(pg_error(
                SQLSTATE_INSUFFICIENT_PRIVILEGE,
                "new row violates row security policy",
              ));
            }
          }
          let resolved_dest = if is_partitioned {
            Some(resolve_target_partition(bridge, &table, &updated_parent)?)
          } else {
            None
          };
          let (dest_meta, dest_store) = match &resolved_dest {
            Some((m, s)) => (m, s),
            None => (target_meta, target_store),
          };
          let target_updated = remap_row_if_needed(&table, dest_meta, &updated_parent);
          let target_upd_img = has_check.then(|| to_row_image(dest_meta, &target_updated));
          if need_validate {
            validate_row_constraint(ValidateReq {
              bridge,
              table: dest_meta,
              fk_li: &fk_li,
              row: &target_updated,
              row_img: target_upd_img.as_ref(),
              pl_host: pl_host.as_mut(),
              txn: &mut txn,
            })
            .await?;
          }
          let moved = dest_meta.name.as_str() != target_meta.name.as_str();
          let updated_key = match encode_pk_handle(dest_meta, &target_updated) {
            Some(handle) => handle,
            None if moved => Handle::Int(
              bridge
                .engine
                .alloc_row_id(dest_meta.tenant_id, dest_meta.db_id, bridge.budget)
                .await
                .map_err(store_diag)?,
            ),
            None => existing_handle.clone(),
          };
          // The arbiter probe only inspected its own index, so the rewritten
          // row must still be checked against every partial unique index.
          let exclude = (!moved).then_some(&existing_handle);
          if has_partial_unique && let Some(host) = pl_host.as_mut() {
            pinned(|| {
              check_update_partial_unique(dest_store, &target_updated, exclude, host, &mut txn)
            })
            .await?;
          }
          if moved && is_partitioned {
            move_partitioned_row(PartitionMoveReq {
              engine: bridge.engine,
              auth: bridge.auth,
              budget: bridge.budget,
              txn: &mut txn,
              parent_meta: &table,
              old_store: target_store,
              old_handle: &existing_handle,
              old_val_li: &existing_parent,
              old_raw_opt: None,
              dest_store,
              new_handle: &updated_key,
              dest_row: &target_updated,
              new_val_li: &updated_parent,
            })
            .await?;
          } else if moved || updated_key != existing_handle {
            target_store
              .delete(&mut txn, &existing_handle)
              .await
              .map_err(store_diag)?;
            dest_store
              .insert(&mut txn, &updated_key, &target_updated)
              .map_err(store_diag)?;
          } else {
            dest_store
              .update(&mut txn, &existing_handle, &target_updated)
              .await
              .map_err(store_diag)?;
          }
          if has_gin && let Some(img) = upd_img.as_ref() {
            let mut pending = bridge.gin_pending.borrow_mut();
            pending.stage_delete(&bridge.engine.tier2, table.table_id.get(), &existing_handle);
            pending.stage_upsert(
              &bridge.engine.tier2,
              table.table_id.get(),
              &updated_key,
              &img.val_li,
              &col_pos_li,
            );
          }
          if has_trigger && let Some(img) = upd_img {
            let old_parent_img = to_row_image(&table, &existing_parent);
            Tier2State::capture_transition_row(
              &mut capture,
              &mut spill,
              Some(old_parent_img.clone()),
              Some(img.clone()),
            )
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
            after_row_li.push(AfterRowPending {
              event: Event::Update,
              old: Some(old_parent_img),
              new: Some(img),
              target_col_li: upd_col_li,
            });
          }
          if !insert.returning_li.is_empty() {
            out.push(returning_row(ReturningReq {
              plan_ref,
              slot: &returning_slot,
              sys_host,
              now_micro: bridge.stmt_now_micro,
              range: insert.returning_li.clone(),
              returning_old_new: insert.returning_old_new.as_ref(),
              old_row: Some(&existing_parent),
              new_row: &updated_parent,
              sys_col_li: &insert.sys_col_li,
              extra_row: &[],
              table_oid: table.pg_oid,
              xmin: cur_xid,
              xmax: cur_xid,
              default_to_old: false,
            })?);
          }
          affected_cnt = affected_cnt.saturating_add(1);
          continue;
        }
      }
    }

    if identity_missing
      && defer_autoid
      && let Some(col) = identity
    {
      let alloc = pinned(|| alloc_auto_id(bridge, &table, col)).await?;
      auto_id_fetch_cnt = auto_id_fetch_cnt.saturating_add(1);
      supplied.retain(|(id, _)| *id != col);
      supplied.push((col, value_of_kind(alloc.kind, alloc.value)));
      row = full_row(&table, &full_projection, &supplied)?;
      if has_default && let Some(host) = pl_host.as_mut() {
        apply_default_li(bridge, &table, &supplied, &mut row, host).await?;
      }
      if has_generated && let Some(host) = pl_host.as_mut() {
        let mut img = to_row_image(&table, &row);
        recompute_generated_with_host(&table, &mut img, host).map_err(tier2_diag)?;
        from_row_image(&table, &img, &mut row);
        if has_trigger || has_gin {
          row_image = Some(img);
        }
      } else if has_trigger || has_gin {
        row_image = Some(to_row_image(&table, &row));
      }
      target_row = remap_row_if_needed(&table, target_meta, &row);
      if has_trigger || has_check {
        target_row_image = Some(to_row_image(target_meta, &target_row));
      }
      allocated = Some(alloc);
    }

    if need_validate {
      validate_row_constraint(ValidateReq {
        bridge,
        table: target_meta,
        fk_li: &fk_li,
        row: &target_row,
        row_img: target_row_image.as_ref(),
        pl_host: pl_host.as_mut(),
        txn: &mut txn,
      })
      .await?;
    }
    if let Some(check) = insert.check {
      let row_val_li = row_value_li(&row);
      if !predicate_holds_env(
        plan_ref,
        check,
        &row_val_li,
        slot,
        dml_eval_env(sys_host, bridge.stmt_now_micro),
      )
      .map_err(exec_diag)?
      {
        return Err(pg_error(
          SQLSTATE_INSUFFICIENT_PRIVILEGE,
          "new row violates row security policy",
        ));
      }
    }

    // Every partial unique index the arbiter did not cover still needs a probe.
    let check_all_partial = arbiter_index_li.is_empty();
    let partial_skip = check_all_partial
      .then_some(target_arbiter_li.as_deref())
      .flatten();
    if has_partial_unique && let Some(host) = pl_host.as_mut() {
      pinned(|| {
        check_insert_partial_unique(target_store, &target_row, partial_skip, host, &mut txn)
      })
      .await?;
    }
    let key = match handle_opt {
      Some(handle) => handle,
      None => row_handle_for_insert(bridge.engine, target_meta, &target_row, bridge.budget).await?,
    };
    let row_key_byte_li = target_store.row_key(&key);
    txn
      .lock_key_li(
        from_ref(&row_key_byte_li),
        StoreLockStrength::Update,
        LockWait::Block,
      )
      .await
      .map_err(store_diag)?;
    if let Err(diag) = target_store
      .insert(&mut txn, &key, &target_row)
      .map_err(store_diag)
    {
      if let Some(alloc) = allocated.take() {
        let _ = rollback_auto_id(bridge.engine, &alloc);
      }
      return Err(diag);
    }
    written.insert(row_key_byte_li);
    if has_gin && let Some(img) = row_image.as_ref() {
      bridge.gin_pending.borrow_mut().stage_upsert(
        &bridge.engine.tier2,
        table.table_id.get(),
        &key,
        &img.val_li,
        &col_pos_li,
      );
    }
    if has_trigger && let Some(img) = row_image {
      Tier2State::capture_transition_row(&mut capture, &mut spill, None, Some(img.clone()))
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
      after_row_li.push(AfterRowPending {
        event: Event::Insert,
        old: None,
        new: Some(img),
        target_col_li: target_col_li.clone(),
      });
    }

    if !insert.returning_li.is_empty() {
      out.push(returning_row(ReturningReq {
        plan_ref,
        slot: &returning_slot,
        sys_host,
        now_micro: bridge.stmt_now_micro,
        range: insert.returning_li.clone(),
        returning_old_new: insert.returning_old_new.as_ref(),
        old_row: Some(&empty_row_val_li),
        new_row: &row,
        sys_col_li: &insert.sys_col_li,
        extra_row: &[],
        table_oid: table.pg_oid,
        xmin: cur_xid,
        xmax: 0,
        default_to_old: false,
      })?);
    }
    affected_cnt = affected_cnt.saturating_add(1);
    check_abort(bridge.abort)?;
  }

  if has_trigger && let Some(host) = pl_host.as_mut() {
    drop(txn);
    let after_res = async {
      flush_after_row_li(
        bridge,
        &table,
        &after_row_li,
        host,
        &mut capture,
        &mut spill,
      )
      .await?;
      bridge
        .engine
        .tier2
        .fire_statement_with_host(StmtTriggerReq {
          table_id: table.table_id.get(),
          meta: &table,
          event: Event::Insert,
          timing: Timing::After,
          host,
          capture: Some(&mut capture),
          spill: &mut spill,
          engine: bridge.engine,
          budget: bridge.budget,
          abort: bridge.abort,
        })
        .await
        .map_err(tier2_diag)?;
      Ok::<(), Box<PgDiag>>(())
    }
    .await;
    after_res?;
    capture
      .clear(&mut spill)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  }

  Ok(DmlOut {
    row_li: out,
    affected_cnt,
    tag: String::from("INSERT"),
    auto_id_fetch_cnt,
    copy_out: None,
    copy_in: None,
  })
}
