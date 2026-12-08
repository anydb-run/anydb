//! `UPDATE` execution.

use core::mem::take;

use super::*;

struct UpdateRow {
  part_name: String,
  old_store: TableStore,
  old_key: Handle,
  val_li: Vec<(ColId, OwnedDatum)>,
  /// Old row image already fetched by the single-key pessimistic lock.
  locked_raw: Option<Vec<u8>>,
}

pub(super) async fn run_update(ctx: DmlExecCtx<'_>, update: &UpdateNode) -> PgResult<DmlOut> {
  let DmlExecCtx {
    bridge,
    plan,
    plan_ref,
    slot,
    sys_host,
    param_li,
  } = ctx;
  let table = bridge.table_meta(update.table_id)?;
  let handle = handle_col(&table);
  let from_plan_id_li = plan_ref
    .plan_ref_li
    .get(update.from_plan_li.start as usize..update.from_plan_li.end as usize)
    .map(<[PlanId]>::to_vec)
    .unwrap_or_default();
  let mut from_row_li: Vec<Vec<DataRow>> = Vec::with_capacity(from_plan_id_li.len());
  for pid in from_plan_id_li {
    from_row_li.push(execute_query_plan(bridge, plan, param_li.to_vec(), Some(pid), None).await?);
  }

  let filter_expr_li: Vec<ExprId> = update.filter.into_iter().collect();
  let filter_correlated = subquery_uses_outer(plan_ref, &filter_expr_li);
  let filter_slot = if filter_correlated {
    slot.clone()
  } else {
    slot_with_subquery_li(bridge, plan, plan_ref, slot, update.filter, param_li).await?
  };
  let returning_slot = slot_with_range_subquery_li(
    bridge,
    plan,
    plan_ref,
    slot,
    update.returning_li.clone(),
    param_li,
  )
  .await?;
  let assignment_li = assignment_li(plan_ref, update.assignment_li.clone())?;
  let assignment_expr_li: Vec<_> = assignment_li.iter().map(|item| item.value).collect();
  let assignment_correlated = subquery_uses_outer(plan_ref, &assignment_expr_li);
  let assignment_subquery_li = if assignment_correlated {
    Vec::new()
  } else {
    subquery_value_li(bridge, plan, plan_ref, &assignment_expr_li, param_li, None).await?
  };
  let mut assignment_slot = slot.clone();
  assignment_slot.subquery_li = assignment_subquery_li;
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
  let has_gin = bridge.engine.tier2.has_gin(table.table_id.get());
  let has_partial_unique = has_partial_unique(&table);
  // A plain single-key point update has no row-level rewrite that needs the
  // snapshot image, so the lock and the current row can be fetched together.
  let lock_point = txn.isolation().is_read_committed()
    && !has_trigger
    && !has_check
    && !has_generated
    && !has_partial_unique;
  let need_pl_session = has_trigger || has_check || has_generated || has_partial_unique;
  let store_li = collect_target_store_li(bridge, &table, handle)?;
  let loaded_name_li = if has_trigger {
    store_li
      .iter()
      .map(|(name, ..)| name.to_ascii_lowercase())
      .collect()
  } else {
    Vec::new()
  };
  let (mut pl_host, pl_base) = if need_pl_session {
    let (host, baseline) = build_pl_host_scoped(PlHostBuildReq {
      engine: bridge.engine,
      auth: bridge.auth,
      bypass_rls: bridge.bypass_rls,
      txn: &mut txn,
      budget: bridge.budget,
      guc: bridge.guc,
      now_micro: bridge.stmt_now_micro,
      loaded_name_li: &loaded_name_li,
      all_table_meta: has_trigger,
      trigger_table_id: has_trigger.then(|| table.table_id.get()),
    })
    .await?;
    (Some(host), baseline)
  } else {
    (None, PlHostBaseline::default())
  };
  let mut capture = if has_trigger {
    TransitionCapture::new(true, true, bridge.engine.exec.work_mem)
  } else {
    TransitionCapture::new(false, false, 0)
  };
  let mut spill = HioSpill::default();

  if has_trigger && let Some(host) = pl_host.as_mut() {
    bridge
      .engine
      .tier2
      .fire_statement_with_host(StmtTriggerReq {
        table_id: table.table_id.get(),
        meta: &table,
        event: Event::Update,
        timing: Timing::Before,
        host,
        capture: None,
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
  }

  let target_col_li: Vec<ColId> = assignment_li.iter().map(|a| a.col_id).collect();
  for (_, meta, _) in &store_li {
    if meta.table_id != table.table_id {
      txn.set_schema_fence(SchemaFence::from_meta(meta));
    }
  }
  let fk_li = table_fk_li(bridge.engine, bridge.auth, update.table_id);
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
  let is_partitioned =
    bridge
      .engine
      .tier2
      .is_partitioned(table.tenant_id, table.db_id, table.name.as_str());
  let dest_base_store = if !is_partitioned {
    Some(TableStore::new(table.clone(), handle).map_err(store_diag)?)
  } else {
    None
  };

  let raw_target_li = load_dml_target_row_li(
    &mut txn,
    TargetFetchReq {
      table: &table,
      plan_ref,
      slot: &filter_slot,
      filter_opt: update.filter,
      allow_point_get: from_row_li.is_empty() && !is_partitioned,
      lock_point: lock_point && from_row_li.is_empty(),
      store_li,
      now_micro: bridge.stmt_now_micro,
    },
  )
  .await?;
  let scanned: Vec<UpdateRow> = raw_target_li
    .into_iter()
    .map(|row| UpdateRow {
      part_name: row.part_name,
      old_store: row.store,
      old_key: row.handle,
      val_li: row.val_li,
      locked_raw: row.locked_raw,
    })
    .collect();

  let joined_row_li = combine_extra_row_li(&from_row_li);
  let mut out = Vec::new();
  let mut after_row_li: Vec<AfterRowPending> = Vec::new();
  let mut affected_cnt = 0_usize;
  let mut updated_key_set: HashSet<Vec<u8>> = HashSet::default();

  for UpdateRow {
    part_name: old_part,
    old_store,
    old_key,
    val_li: mut value_li,
    mut locked_raw,
  } in scanned
  {
    check_abort(bridge.abort)?;
    let old_row_val_li = row_value_li(&value_li);
    let row_uid = old_store.row_key(&old_key);

    for extra in &joined_row_li {
      if updated_key_set.contains(&row_uid) {
        break;
      }
      let mut eval_row = old_row_val_li.clone();
      eval_row.extend(extra.iter().cloned());
      // A correlated filter subquery reads the candidate row, so its slot is
      // evaluated per row instead of once before the scan.
      let filter_slot_row;
      let filter_slot_ref = if filter_correlated {
        drop(txn);
        filter_slot_row = slot_with_outer_row(
          bridge,
          plan,
          plan_ref,
          OuterSlotReq {
            base: &filter_slot,
            expr_li: &filter_expr_li,
            outer_row: &eval_row,
          },
          param_li,
        )
        .await?;
        txn = bridge.txn.lock().await;
        &filter_slot_row
      } else {
        &filter_slot
      };
      let eval_env = EvalEnv {
        host: sys_host,
        policy: dialect_policy::<PgDialect>(),
        now_micro: Some(bridge.stmt_now_micro),
        effect: sys_host.and_then(|host| host.effect()),
      };
      if let Some(filter) = update.filter
        && !predicate_holds_env(plan_ref, filter, &eval_row, filter_slot_ref, eval_env)
          .map_err(exec_diag)?
      {
        continue;
      }
      let refreshed = match locked_raw.take() {
        // The point target already locked and fetched the current row, so the
        // assignment path reuses it instead of issuing a second lock RPC.
        Some(raw) => Some((Some(raw), take(&mut value_li), eval_row)),
        None => {
          lock_and_refresh_dml_row(
            &mut txn,
            LockRefreshReq {
              table: &table,
              store: &old_store,
              row_uid: &row_uid,
              plan_ref,
              slot: &filter_slot,
              sys_host,
              // A correlated filter is re-checked below against the fresh row
              // with a freshly evaluated slot.
              filter_opt: if filter_correlated {
                None
              } else {
                update.filter
              },
              extra,
              snap_val_li: &value_li,
              snap_eval_row: eval_row,
              now_micro: bridge.stmt_now_micro,
            },
          )
          .await?
        }
      };
      let Some((fresh_raw_opt, value_li, eval_row)) = refreshed else {
        continue;
      };
      if filter_correlated {
        drop(txn);
        let fresh_filter_slot = slot_with_outer_row(
          bridge,
          plan,
          plan_ref,
          OuterSlotReq {
            base: &filter_slot,
            expr_li: &filter_expr_li,
            outer_row: &eval_row,
          },
          param_li,
        )
        .await?;
        txn = bridge.txn.lock().await;
        let fresh_env = EvalEnv {
          host: sys_host,
          policy: dialect_policy::<PgDialect>(),
          now_micro: Some(bridge.stmt_now_micro),
          effect: sys_host.and_then(|host| host.effect()),
        };
        if let Some(filter) = update.filter
          && !predicate_holds_env(plan_ref, filter, &eval_row, &fresh_filter_slot, fresh_env)
            .map_err(exec_diag)?
        {
          continue;
        }
      }
      updated_key_set.insert(row_uid.clone());

      if assignment_correlated {
        let base_slot = assignment_slot.clone();
        drop(txn);
        assignment_slot = slot_with_outer_row(
          bridge,
          plan,
          plan_ref,
          OuterSlotReq {
            base: &base_slot,
            expr_li: &assignment_expr_li,
            outer_row: &eval_row,
          },
          param_li,
        )
        .await?;
        txn = bridge.txn.lock().await;
      }

      let mut new_value_li = value_li.clone();
      for assignment in &assignment_li {
        if let Some(col_meta) = table.column(assignment.col_id)
          && col_meta.attgenerated != GeneratedKind::None
        {
          return Err(pg_error(
            "428C9",
            format!(
              "column \"{}\" can only be updated to DEFAULT",
              col_meta.name.as_str()
            ),
          ));
        }
        let value = eval_expr_with_refill(bridge.engine, bridge.budget, || {
          eval_expr_env(
            plan_ref,
            assignment.value,
            &eval_row,
            &assignment_slot,
            eval_env,
          )
        })
        .await
        .map_err(exec_diag)?;
        let coerced = if let Some(col_meta) = table.column(assignment.col_id) {
          coerce_for_column(col_meta, value)?
        } else {
          value
        };
        if let Some((_, existing)) = new_value_li
          .iter_mut()
          .find(|(col, _)| *col == assignment.col_id)
        {
          *existing = coerced;
        }
      }

      let mut new_img = if has_trigger || has_gin || has_check {
        Some(to_row_image(&table, &new_value_li))
      } else {
        None
      };
      if has_trigger
        && let Some(host) = pl_host.as_mut()
        && let Some(img) = new_img.take()
      {
        let old_img = to_row_image(&table, &value_li);
        let before_act = bridge
          .engine
          .tier2
          .fire_before_row(BeforeRowReq {
            table_id: table.table_id.get(),
            meta: &table,
            event: Event::Update,
            old: Some(&old_img),
            new: img.clone(),
            target_col_li: &target_col_li,
            host,
            engine: bridge.engine,
            budget: bridge.budget,
            abort: bridge.abort,
          })
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
        match before_act.action {
          Action::Skip => continue,
          Action::Proceed(rewritten) => {
            from_row_image(&table, &rewritten, &mut new_value_li);
            new_img = Some(rewritten);
          }
          Action::Continue => {
            new_img = Some(img);
          }
        }
      }

      if has_generated && let Some(host) = pl_host.as_mut() {
        let mut img = to_row_image(&table, &new_value_li);
        recompute_generated_with_host(&table, &mut img, host)
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        from_row_image(&table, &img, &mut new_value_li);
        if has_trigger || has_gin || has_check {
          new_img = Some(img);
        }
      }

      if let Some(check) = update.check {
        let new_val_li = row_value_li(&new_value_li);
        if !predicate_holds_env(
          plan_ref,
          check,
          &new_val_li,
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
        Some(resolve_target_partition(bridge, &table, &new_value_li)?)
      } else {
        None
      };
      let (dest_meta, dest_store) = match &resolved_dest {
        Some((m, s)) => (m, s),
        None => (
          &table,
          dest_base_store
            .as_ref()
            .ok_or_else(|| internal("base store missing"))?,
        ),
      };
      if resolved_dest.is_some() {
        txn.set_schema_fence(SchemaFence::from_meta(dest_meta));
      }
      let dest_row = remap_row_if_needed(&table, dest_meta, &new_value_li);
      let dest_img = has_check.then(|| to_row_image(dest_meta, &dest_row));
      if need_validate {
        validate_row_constraint(ValidateReq {
          bridge,
          table: dest_meta,
          fk_li: &fk_li,
          row: &dest_row,
          row_img: dest_img.as_ref(),
          pl_host: pl_host.as_mut(),
          txn: &mut txn,
        })
        .await?;
      }

      let moved = dest_meta.name.as_str() != old_part.as_str();
      let new_key = match encode_pk_handle(dest_meta, &dest_row) {
        Some(handle) => handle,
        None if moved => Handle::Int(
          bridge
            .engine
            .alloc_row_id(dest_meta.tenant_id, dest_meta.db_id, bridge.budget)
            .await
            .map_err(store_diag)?,
        ),
        None => old_key.clone(),
      };
      // A partial unique index is not encoded by the store, so a rewritten row
      // must be probed before it is written.
      if has_partial_unique && let Some(host) = pl_host.as_mut() {
        let dest_proj = dest_store.full_projection();
        let conflict = pinned(|| {
          find_update_conflict(
            UpdateProbe {
              store: dest_store,
              table: dest_meta,
              projection: &dest_proj,
              row: &dest_row,
              exclude: if moved { None } else { Some(&old_key) },
              skip_col_li: None,
            },
            host,
            &mut txn,
          )
        })
        .await?;
        if let Some(name) = conflict {
          return Err(Box::new(
            PgDiag::new(
              SQLSTATE_UNIQUE_VIOLATION,
              "duplicate key value violates unique constraint",
            )
            .with_table(dest_meta.name.as_str())
            .with_constraint(name.as_str()),
          ));
        }
      }
      if moved || new_key != old_key {
        old_store
          .delete_with_old(&mut txn, &old_key, fresh_raw_opt.as_deref())
          .await
          .map_err(store_diag)?;
        dest_store
          .insert(&mut txn, &new_key, &dest_row)
          .map_err(store_diag)?;
      } else {
        dest_store
          .update_with_old(&mut txn, &old_key, &dest_row, fresh_raw_opt.as_deref())
          .await
          .map_err(store_diag)?;
      }

      if has_gin && let Some(img) = new_img.as_ref() {
        let mut pending = bridge.gin_pending.borrow_mut();
        pending.stage_delete(&bridge.engine.tier2, table.table_id.get(), &old_key);
        pending.stage_upsert(
          &bridge.engine.tier2,
          table.table_id.get(),
          &new_key,
          &img.val_li,
          &col_pos_li,
        );
      }
      if has_trigger && let Some(img) = new_img {
        let old_img = to_row_image(&table, &value_li);
        Tier2State::capture_transition_row(
          &mut capture,
          &mut spill,
          Some(old_img.clone()),
          Some(img.clone()),
        )
        .await
        .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
        after_row_li.push(AfterRowPending {
          event: Event::Update,
          old: Some(old_img),
          new: Some(img),
          target_col_li: target_col_li.clone(),
        });
      }

      if !update.returning_li.is_empty() {
        out.push(returning_row(ReturningReq {
          plan_ref,
          slot: &returning_slot,
          sys_host,
          now_micro: bridge.stmt_now_micro,
          range: update.returning_li.clone(),
          returning_old_new: update.returning_old_new.as_ref(),
          old_row: Some(&value_li),
          new_row: &new_value_li,
          sys_col_li: &update.sys_col_li,
          extra_row: extra,
          table_oid: table.pg_oid,
          xmin: cur_xid,
          xmax: cur_xid,
          default_to_old: false,
        })?);
      }
      affected_cnt = affected_cnt.saturating_add(1);
    }
  }

  if has_trigger && let Some(host) = pl_host.as_mut() {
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
        event: Event::Update,
        timing: Timing::After,
        host,
        capture: Some(&mut capture),
        spill: &mut spill,
        engine: bridge.engine,
        budget: bridge.budget,
        abort: bridge.abort,
      })
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
    capture
      .clear(&mut spill)
      .await
      .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
  }
  if let Some(host) = pl_host.as_mut() {
    flush_pl_host_scoped(
      bridge.engine,
      host,
      &mut txn,
      &bridge.gin_pending,
      bridge.budget,
      &pl_base,
    )
    .await?;
  }

  Ok(DmlOut {
    row_li: out,
    affected_cnt,
    tag: String::from("UPDATE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}
