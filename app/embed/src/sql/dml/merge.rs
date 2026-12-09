//! `MERGE` execution and its `WHEN` action helpers.

use super::*;

/// Slot and statement timestamp shared by MERGE action evaluation.
#[derive(Clone, Copy)]
pub(super) struct MergeEvalCtx<'a> {
  pub(super) slot: &'a SlotValue,
  pub(super) now_micro: i64,
}

pub(super) async fn run_merge(ctx: DmlExecCtx<'_>, merge: &MergeNode) -> PgResult<DmlOut> {
  let DmlExecCtx {
    bridge,
    plan,
    plan_ref,
    slot,
    param_li,
    cte_state,
    ..
  } = ctx;
  let now_micro = bridge.stmt_now_micro;
  let eval = MergeEvalCtx { slot, now_micro };
  let table = bridge.table_meta(merge.table_id)?;
  let handle_id = handle_col(&table);
  let store = TableStore::new(table.clone(), handle_id).map_err(store_diag)?;
  let projection = store.full_projection();
  let source_row_li = execute_query_plan_with_cte(
    bridge,
    plan,
    param_li.to_vec(),
    Some(merge.source),
    None,
    Some(cte_state),
  )
  .await?;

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
  let need_pl_session = has_trigger || has_check || has_generated || has_partial_unique(&table);
  let mut pl_host = need_pl_session.then(|| bridge.routine_host()).flatten();
  let target_pair_li = store
    .scan(&mut txn, None, None, SCAN_LIMIT, &projection)
    .await
    .map_err(store_diag)?;
  type TargetRowEntry = (Handle, Vec<(ColId, OwnedDatum)>);
  let mut target_row_li: Vec<TargetRowEntry> = Vec::with_capacity(target_pair_li.len());
  for (raw_key, value_li) in target_pair_li {
    if let Some(using_filter) = merge.using_filter {
      let target_val_li = row_value_li(&value_li);
      if !predicate_holds_env(
        plan_ref,
        using_filter,
        &target_val_li,
        slot,
        dml_eval_env(None, now_micro),
      )
      .map_err(exec_diag)?
      {
        continue;
      }
    }
    let key = store.decode_row_handle(&raw_key).map_err(store_diag)?;
    target_row_li.push((key, value_li));
  }
  let when_li = merge_when_li(plan_ref, merge.when_li.clone())?;
  let fk_li = table_fk_li(bridge.engine, bridge.auth, merge.table_id);
  let col_pos_li = col_pos_map(&table);
  let empty_row: Vec<(ColId, OwnedDatum)> = projection
    .iter()
    .map(|cid| (*cid, OwnedDatum::Null))
    .collect();

  let mut matched_li = vec![false; target_row_li.len()];
  let mut touched_li = vec![false; target_row_li.len()];
  let mut out = Vec::new();
  let mut affected_cnt = 0_usize;

  for source_row in &source_row_li {
    check_abort(bridge.abort)?;
    let mut any_match = false;
    for (index, (key, target_row)) in target_row_li.iter().enumerate() {
      let mut combined = row_value_li(target_row);
      combined.extend(source_row.iter().cloned());
      if !predicate_holds_env(
        plan_ref,
        merge.on,
        &combined,
        slot,
        dml_eval_env(None, now_micro),
      )
      .map_err(exec_diag)?
      {
        continue;
      }
      any_match = true;
      matched_li[index] = true;
      let Some(when) = pick_merge_action(plan_ref, eval, &when_li, MergeMatch::Matched, &combined)?
      else {
        continue;
      };
      let action = &when.action;
      if matches!(
        action,
        MergeActionPlan::Update { .. } | MergeActionPlan::Delete
      ) {
        if touched_li[index] {
          return Err(pg_error(
            SQLSTATE_CARDINALITY_VIOLATION,
            "MERGE command cannot affect row a second time",
          ));
        }
        touched_li[index] = true;
      }
      match action {
        MergeActionPlan::Nothing => continue,
        MergeActionPlan::Delete => {
          if let Some(using_filter) = when.using_filter
            && !predicate_holds_env(
              plan_ref,
              using_filter,
              &row_value_li(target_row),
              slot,
              dml_eval_env(None, now_micro),
            )
            .map_err(exec_diag)?
          {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              "new row violates row security policy",
            ));
          }
          txn
            .lock_key_li(
              &[store.row_key(key)],
              StoreLockStrength::Update,
              LockWait::Block,
            )
            .await
            .map_err(store_diag)?;
          store.delete(&mut txn, key).await.map_err(store_diag)?;
          bridge.gin_pending.borrow_mut().stage_delete(
            &bridge.engine.tier2,
            table.table_id.get(),
            key,
          );
          if !merge.returning_li.is_empty() {
            out.push(returning_row(ReturningReq {
              plan_ref,
              slot,
              sys_host: None,
              now_micro: bridge.stmt_now_micro,
              range: merge.returning_li.clone(),
              returning_old_new: merge.returning_old_new.as_ref(),
              old_row: Some(target_row),
              new_row: &empty_row,
              sys_col_li: &merge.sys_col_li,
              extra_row: &[],
              table_oid: table.pg_oid,
              xmin: cur_xid,
              xmax: cur_xid,
              default_to_old: true,
            })?);
          }
          affected_cnt = affected_cnt.saturating_add(1);
        }
        MergeActionPlan::Update { .. } => {
          if let Some(using_filter) = when.using_filter
            && !predicate_holds_env(
              plan_ref,
              using_filter,
              &row_value_li(target_row),
              slot,
              dml_eval_env(None, now_micro),
            )
            .map_err(exec_diag)?
          {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              "new row violates row security policy",
            ));
          }
          let mut updated =
            merge_updated_li(plan_ref, eval, &projection, target_row, action, &combined)?;
          let mut img = to_row_image(&table, &updated);
          if has_generated && let Some(host) = pl_host.as_mut() {
            recompute_generated_with_host(&table, &mut img, host)
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          }
          from_row_image(&table, &img, &mut updated);
          if let Some(check) = when.check
            && !predicate_holds_env(
              plan_ref,
              check,
              &row_value_li(&updated),
              slot,
              dml_eval_env(None, now_micro),
            )
            .map_err(exec_diag)?
          {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              "new row violates row security policy",
            ));
          }
          validate_row_constraint(ValidateReq {
            bridge,
            table: &table,
            fk_li: &fk_li,
            row: &updated,
            row_img: Some(&img),
            pl_host: pl_host.as_mut(),
            txn: &mut txn,
          })
          .await?;
          txn
            .lock_key_li(
              &[store.row_key(key)],
              StoreLockStrength::Update,
              LockWait::Block,
            )
            .await
            .map_err(store_diag)?;
          let new_key = encode_pk_handle(&table, &updated).unwrap_or_else(|| key.clone());
          if new_key != *key {
            store.delete(&mut txn, key).await.map_err(store_diag)?;
            store
              .insert(&mut txn, &new_key, &updated)
              .map_err(store_diag)?;
          } else {
            store
              .update(&mut txn, key, &updated)
              .await
              .map_err(store_diag)?;
          }
          let mut pending = bridge.gin_pending.borrow_mut();
          pending.stage_delete(&bridge.engine.tier2, table.table_id.get(), key);
          pending.stage_upsert(
            &bridge.engine.tier2,
            table.table_id.get(),
            &new_key,
            &img.val_li,
            &col_pos_li,
          );
          drop(pending);
          if !merge.returning_li.is_empty() {
            out.push(returning_row(ReturningReq {
              plan_ref,
              slot,
              sys_host: None,
              now_micro: bridge.stmt_now_micro,
              range: merge.returning_li.clone(),
              returning_old_new: merge.returning_old_new.as_ref(),
              old_row: Some(target_row),
              new_row: &updated,
              sys_col_li: &merge.sys_col_li,
              extra_row: &[],
              table_oid: table.pg_oid,
              xmin: cur_xid,
              xmax: cur_xid,
              default_to_old: false,
            })?);
          }
          affected_cnt = affected_cnt.saturating_add(1);
        }
        MergeActionPlan::Insert { .. } => {
          let mut inserted =
            merge_insert_row(plan_ref, eval, &projection, &table, action, &combined)?;
          let mut img = to_row_image(&table, &inserted);
          if has_generated && let Some(host) = pl_host.as_mut() {
            recompute_generated_with_host(&table, &mut img, host)
              .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
          }
          from_row_image(&table, &img, &mut inserted);
          if let Some(check) = when.check
            && !predicate_holds_env(
              plan_ref,
              check,
              &row_value_li(&inserted),
              slot,
              dml_eval_env(None, now_micro),
            )
            .map_err(exec_diag)?
          {
            return Err(pg_error(
              SQLSTATE_INSUFFICIENT_PRIVILEGE,
              "new row violates row security policy",
            ));
          }
          validate_row_constraint(ValidateReq {
            bridge,
            table: &table,
            fk_li: &fk_li,
            row: &inserted,
            row_img: Some(&img),
            pl_host: pl_host.as_mut(),
            txn: &mut txn,
          })
          .await?;
          let new_key =
            row_handle_for_insert(bridge.engine, &table, &inserted, bridge.budget).await?;
          store
            .insert(&mut txn, &new_key, &inserted)
            .map_err(store_diag)?;
          bridge.gin_pending.borrow_mut().stage_upsert(
            &bridge.engine.tier2,
            table.table_id.get(),
            &new_key,
            &img.val_li,
            &col_pos_li,
          );
          if !merge.returning_li.is_empty() {
            out.push(returning_row(ReturningReq {
              plan_ref,
              slot,
              sys_host: None,
              now_micro: bridge.stmt_now_micro,
              range: merge.returning_li.clone(),
              returning_old_new: merge.returning_old_new.as_ref(),
              old_row: Some(&empty_row),
              new_row: &inserted,
              sys_col_li: &merge.sys_col_li,
              extra_row: &[],
              table_oid: table.pg_oid,
              xmin: cur_xid,
              xmax: 0,
              default_to_old: false,
            })?);
          }
          affected_cnt = affected_cnt.saturating_add(1);
        }
      }
    }
    if !any_match {
      let mut combined = vec![OwnedDatum::Null; projection.len()];
      combined.extend(source_row.iter().cloned());
      if let Some(when) = pick_merge_action(
        plan_ref,
        eval,
        &when_li,
        MergeMatch::NotMatchedByTarget,
        &combined,
      )? && matches!(when.action, MergeActionPlan::Insert { .. })
      {
        let mut inserted =
          merge_insert_row(plan_ref, eval, &projection, &table, &when.action, &combined)?;
        let mut img = to_row_image(&table, &inserted);
        if has_generated && let Some(host) = pl_host.as_mut() {
          recompute_generated_with_host(&table, &mut img, host)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
        from_row_image(&table, &img, &mut inserted);
        if let Some(check) = when.check
          && !predicate_holds_env(
            plan_ref,
            check,
            &row_value_li(&inserted),
            slot,
            dml_eval_env(None, now_micro),
          )
          .map_err(exec_diag)?
        {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "new row violates row security policy",
          ));
        }
        validate_row_constraint(ValidateReq {
          bridge,
          table: &table,
          fk_li: &fk_li,
          row: &inserted,
          row_img: Some(&img),
          pl_host: pl_host.as_mut(),
          txn: &mut txn,
        })
        .await?;
        let new_key =
          row_handle_for_insert(bridge.engine, &table, &inserted, bridge.budget).await?;
        store
          .insert(&mut txn, &new_key, &inserted)
          .map_err(store_diag)?;
        bridge.gin_pending.borrow_mut().stage_upsert(
          &bridge.engine.tier2,
          table.table_id.get(),
          &new_key,
          &img.val_li,
          &col_pos_li,
        );
        if !merge.returning_li.is_empty() {
          out.push(returning_row(ReturningReq {
            plan_ref,
            slot,
            sys_host: None,
            now_micro: bridge.stmt_now_micro,
            range: merge.returning_li.clone(),
            returning_old_new: merge.returning_old_new.as_ref(),
            old_row: Some(&empty_row),
            new_row: &inserted,
            sys_col_li: &merge.sys_col_li,
            extra_row: &[],
            table_oid: table.pg_oid,
            xmin: cur_xid,
            xmax: 0,
            default_to_old: false,
          })?);
        }
        affected_cnt = affected_cnt.saturating_add(1);
      }
    }
  }
  for (index, (key, target_row)) in target_row_li.iter().enumerate() {
    if matched_li[index] {
      continue;
    }
    let combined = row_value_li(target_row);
    let Some(when) = pick_merge_action(
      plan_ref,
      eval,
      &when_li,
      MergeMatch::NotMatchedBySource,
      &combined,
    )?
    else {
      continue;
    };
    let action = &when.action;
    match action {
      MergeActionPlan::Delete => {
        if let Some(using_filter) = when.using_filter
          && !predicate_holds_env(
            plan_ref,
            using_filter,
            &row_value_li(target_row),
            slot,
            dml_eval_env(None, now_micro),
          )
          .map_err(exec_diag)?
        {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "new row violates row security policy",
          ));
        }
        store.delete(&mut txn, key).await.map_err(store_diag)?;
        bridge.gin_pending.borrow_mut().stage_delete(
          &bridge.engine.tier2,
          table.table_id.get(),
          key,
        );
        if !merge.returning_li.is_empty() {
          out.push(returning_row(ReturningReq {
            plan_ref,
            slot,
            sys_host: None,
            now_micro: bridge.stmt_now_micro,
            range: merge.returning_li.clone(),
            returning_old_new: merge.returning_old_new.as_ref(),
            old_row: Some(target_row),
            new_row: &empty_row,
            sys_col_li: &merge.sys_col_li,
            extra_row: &[],
            table_oid: table.pg_oid,
            xmin: cur_xid,
            xmax: cur_xid,
            default_to_old: true,
          })?);
        }
        affected_cnt = affected_cnt.saturating_add(1);
      }
      MergeActionPlan::Update { .. } => {
        if let Some(using_filter) = when.using_filter
          && !predicate_holds_env(
            plan_ref,
            using_filter,
            &row_value_li(target_row),
            slot,
            dml_eval_env(None, now_micro),
          )
          .map_err(exec_diag)?
        {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "new row violates row security policy",
          ));
        }
        let mut updated =
          merge_updated_li(plan_ref, eval, &projection, target_row, action, &combined)?;
        let mut img = to_row_image(&table, &updated);
        if has_generated && let Some(host) = pl_host.as_mut() {
          recompute_generated_with_host(&table, &mut img, host)
            .map_err(|err| pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string()))?;
        }
        from_row_image(&table, &img, &mut updated);
        if let Some(check) = when.check
          && !predicate_holds_env(
            plan_ref,
            check,
            &row_value_li(&updated),
            slot,
            dml_eval_env(None, now_micro),
          )
          .map_err(exec_diag)?
        {
          return Err(pg_error(
            SQLSTATE_INSUFFICIENT_PRIVILEGE,
            "new row violates row security policy",
          ));
        }
        validate_row_constraint(ValidateReq {
          bridge,
          table: &table,
          fk_li: &fk_li,
          row: &updated,
          row_img: Some(&img),
          pl_host: pl_host.as_mut(),
          txn: &mut txn,
        })
        .await?;
        let new_key = encode_pk_handle(&table, &updated).unwrap_or_else(|| key.clone());
        if new_key != *key {
          store.delete(&mut txn, key).await.map_err(store_diag)?;
          store
            .insert(&mut txn, &new_key, &updated)
            .map_err(store_diag)?;
        } else {
          store
            .update(&mut txn, key, &updated)
            .await
            .map_err(store_diag)?;
        }
        if !merge.returning_li.is_empty() {
          out.push(returning_row(ReturningReq {
            plan_ref,
            slot,
            sys_host: None,
            now_micro: bridge.stmt_now_micro,
            range: merge.returning_li.clone(),
            returning_old_new: merge.returning_old_new.as_ref(),
            old_row: Some(target_row),
            new_row: &updated,
            sys_col_li: &merge.sys_col_li,
            extra_row: &[],
            table_oid: table.pg_oid,
            xmin: cur_xid,
            xmax: cur_xid,
            default_to_old: false,
          })?);
        }
        affected_cnt = affected_cnt.saturating_add(1);
      }
      MergeActionPlan::Nothing | MergeActionPlan::Insert { .. } => {}
    }
  }

  let _ = txn;
  Ok(DmlOut {
    row_li: out,
    affected_cnt,
    tag: String::from("MERGE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}

pub(super) fn pick_merge_action<'a>(
  plan_ref: &PlanRef<'_>,
  eval: MergeEvalCtx<'_>,
  when_li: &'a [MergeWhenPlan],
  matched: MergeMatch,
  row: &[OwnedDatum],
) -> PgResult<Option<&'a MergeWhenPlan>> {
  for when in when_li {
    if when.matched != matched {
      continue;
    }
    if let Some(condition) = when.condition
      && !predicate_holds_env(
        plan_ref,
        condition,
        row,
        eval.slot,
        dml_eval_env(None, eval.now_micro),
      )
      .map_err(exec_diag)?
    {
      continue;
    }
    return Ok(Some(when));
  }
  Ok(None)
}

pub(super) fn merge_updated_li(
  plan_ref: &PlanRef<'_>,
  eval: MergeEvalCtx<'_>,
  projection: &[ColId],
  target_row: &[(ColId, OwnedDatum)],
  action: &MergeActionPlan,
  combined: &[OwnedDatum],
) -> PgResult<Vec<(ColId, OwnedDatum)>> {
  let MergeActionPlan::Update {
    assignment_li: range,
  } = action
  else {
    return Ok(target_row.to_vec());
  };
  let mut updated = target_row.to_vec();
  for assignment in assignment_li(plan_ref, range.clone())? {
    let value = eval_expr_env(
      plan_ref,
      assignment.value,
      combined,
      eval.slot,
      dml_eval_env(None, eval.now_micro),
    )
    .map_err(exec_diag)?;
    if let Some(pos) = projection.iter().position(|col| *col == assignment.col_id) {
      updated[pos].1 = value;
    }
  }
  Ok(updated)
}

pub(super) fn merge_insert_row(
  plan_ref: &PlanRef<'_>,
  eval: MergeEvalCtx<'_>,
  projection: &[ColId],
  table: &TableMeta,
  action: &MergeActionPlan,
  combined: &[OwnedDatum],
) -> PgResult<Vec<(ColId, OwnedDatum)>> {
  let MergeActionPlan::Insert { col_li, value_li } = action else {
    return Err(internal("MERGE action is not INSERT"));
  };
  let target_col_li = col_ref_li(plan_ref, col_li.clone())?;
  let expr_li = expr_ref_li(plan_ref, value_li.clone())?;
  let mut supplied = Vec::with_capacity(target_col_li.len());
  for (col, expr) in target_col_li.iter().zip(expr_li) {
    supplied.push((
      *col,
      eval_expr_env(
        plan_ref,
        expr,
        combined,
        eval.slot,
        dml_eval_env(None, eval.now_micro),
      )
      .map_err(exec_diag)?,
    ));
  }
  full_row(table, projection, &supplied)
}

pub(super) fn merge_when_li(
  plan_ref: &PlanRef<'_>,
  range: Range<u32>,
) -> PgResult<Vec<MergeWhenPlan>> {
  plan_ref
    .merge_when_li
    .get(range.start as usize..range.end as usize)
    .map(<[MergeWhenPlan]>::to_vec)
    .ok_or_else(|| internal("MERGE WHEN range is out of bounds"))
}
