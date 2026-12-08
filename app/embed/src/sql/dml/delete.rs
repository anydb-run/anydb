//! `DELETE` execution.

use super::*;

struct DeleteRow {
  src_store: TableStore,
  key: Handle,
  val_li: Vec<(ColId, OwnedDatum)>,
}

pub(super) async fn run_delete(ctx: DmlExecCtx<'_>, delete: &DeleteNode) -> PgResult<DmlOut> {
  let DmlExecCtx {
    bridge,
    plan,
    plan_ref,
    slot,
    sys_host,
    param_li,
  } = ctx;
  let table = bridge.table_meta(delete.table_id)?;
  let handle = handle_col(&table);
  let using_plan_id_li = plan_ref
    .plan_ref_li
    .get(delete.using_plan_li.start as usize..delete.using_plan_li.end as usize)
    .map(<[PlanId]>::to_vec)
    .unwrap_or_default();
  let mut using_row_li: Vec<Vec<DataRow>> = Vec::with_capacity(using_plan_id_li.len());
  for pid in using_plan_id_li {
    using_row_li.push(execute_query_plan(bridge, plan, param_li.to_vec(), Some(pid), None).await?);
  }

  let filter_expr_li: Vec<ExprId> = delete.filter.into_iter().collect();
  let filter_correlated = subquery_uses_outer(plan_ref, &filter_expr_li);
  let filter_slot = if filter_correlated {
    slot.clone()
  } else {
    slot_with_subquery_li(bridge, plan, plan_ref, slot, delete.filter, param_li).await?
  };
  let returning_slot = slot_with_range_subquery_li(
    bridge,
    plan,
    plan_ref,
    slot,
    delete.returning_li.clone(),
    param_li,
  )
  .await?;
  let mut txn = bridge.txn.lock().await;
  let cur_xid = txn_xid(&txn);
  let has_trigger = needs_pl_host(bridge.engine, &table);
  let has_gin = bridge.engine.tier2.has_gin(table.table_id.get());
  let store_li = collect_target_store_li(bridge, &table, handle)?;
  let loaded_name_li = if has_trigger {
    store_li
      .iter()
      .map(|(name, ..)| name.to_ascii_lowercase())
      .collect()
  } else {
    Vec::new()
  };
  let (mut pl_host, pl_base) = if has_trigger {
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
        event: Event::Delete,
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

  for (_, meta, _) in &store_li {
    if meta.table_id != table.table_id {
      txn.set_schema_fence(SchemaFence::from_meta(meta));
    }
  }
  let is_partitioned =
    bridge
      .engine
      .tier2
      .is_partitioned(table.tenant_id, table.db_id, table.name.as_str());
  let raw_target_li = load_dml_target_row_li(
    &mut txn,
    TargetFetchReq {
      table: &table,
      plan_ref,
      slot: &filter_slot,
      filter_opt: delete.filter,
      allow_point_get: using_row_li.is_empty() && !is_partitioned,
      lock_point: false,
      store_li,
      now_micro: bridge.stmt_now_micro,
    },
  )
  .await?;
  let scanned: Vec<DeleteRow> = raw_target_li
    .into_iter()
    .map(|row| DeleteRow {
      src_store: row.store,
      key: row.handle,
      val_li: row.val_li,
    })
    .collect();

  let joined_row_li = combine_extra_row_li(&using_row_li);
  let empty_new: Vec<(ColId, OwnedDatum)> = table
    .column_li
    .iter()
    .filter(|c| !c.dropped)
    .map(|c| (c.col_id, OwnedDatum::Null))
    .collect();
  let mut out = Vec::new();
  let mut after_row_li: Vec<AfterRowPending> = Vec::new();
  let mut affected_cnt = 0_usize;
  let mut deleted_key_set: HashSet<Vec<u8>> = HashSet::default();

  for DeleteRow {
    src_store,
    key,
    val_li: value_li,
  } in scanned
  {
    check_abort(bridge.abort)?;
    let row_val_li = row_value_li(&value_li);
    let row_uid = src_store.row_key(&key);

    for extra in &joined_row_li {
      if deleted_key_set.contains(&row_uid) {
        break;
      }
      let mut eval_row = row_val_li.clone();
      eval_row.extend(extra.iter().cloned());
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
      if let Some(filter) = delete.filter
        && !predicate_holds_env(plan_ref, filter, &eval_row, filter_slot_ref, eval_env)
          .map_err(exec_diag)?
      {
        continue;
      }
      let Some((fresh_raw_opt, value_li, eval_row)) = lock_and_refresh_dml_row(
        &mut txn,
        LockRefreshReq {
          table: &table,
          store: &src_store,
          row_uid: &row_uid,
          plan_ref,
          slot: &filter_slot,
          sys_host,
          filter_opt: if filter_correlated {
            None
          } else {
            delete.filter
          },
          extra,
          snap_val_li: &value_li,
          snap_eval_row: eval_row,
          now_micro: bridge.stmt_now_micro,
        },
      )
      .await?
      else {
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
        if let Some(filter) = delete.filter
          && !predicate_holds_env(plan_ref, filter, &eval_row, &fresh_filter_slot, fresh_env)
            .map_err(exec_diag)?
        {
          continue;
        }
      }
      deleted_key_set.insert(row_uid.clone());
      let old_img = if has_trigger {
        let img = to_row_image(&table, &value_li);
        if let Some(host) = pl_host.as_mut() {
          let before_act = bridge
            .engine
            .tier2
            .fire_before_row(BeforeRowReq {
              table_id: table.table_id.get(),
              meta: &table,
              event: Event::Delete,
              old: Some(&img),
              new: img.clone(),
              target_col_li: &[],
              host,
              engine: bridge.engine,
              budget: bridge.budget,
              abort: bridge.abort,
            })
            .await
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
          if matches!(before_act.action, Action::Skip) {
            continue;
          }
        }
        Some(img)
      } else {
        None
      };
      src_store
        .delete_with_old(&mut txn, &key, fresh_raw_opt.as_deref())
        .await
        .map_err(store_diag)?;
      if has_gin {
        bridge.gin_pending.borrow_mut().stage_delete(
          &bridge.engine.tier2,
          table.table_id.get(),
          &key,
        );
      }
      if let Some(img) = old_img {
        Tier2State::capture_transition_row(&mut capture, &mut spill, Some(img.clone()), None)
          .await
          .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err))?;
        after_row_li.push(AfterRowPending {
          event: Event::Delete,
          old: Some(img),
          new: None,
          target_col_li: Vec::new(),
        });
      }

      if !delete.returning_li.is_empty() {
        out.push(returning_row(ReturningReq {
          plan_ref,
          slot: &returning_slot,
          sys_host,
          now_micro: bridge.stmt_now_micro,
          range: delete.returning_li.clone(),
          returning_old_new: delete.returning_old_new.as_ref(),
          old_row: Some(&value_li),
          new_row: &empty_new,
          sys_col_li: &delete.sys_col_li,
          extra_row: extra,
          table_oid: table.pg_oid,
          xmin: cur_xid,
          xmax: cur_xid,
          default_to_old: true,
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
        event: Event::Delete,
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
    tag: String::from("DELETE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}
