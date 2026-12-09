//! `UPDATE`, `DELETE` and `MERGE` through the shared executors.

use anydb_exec::{
  DeleteCfg, DeleteExec, DmlEvent, EvalEnv, MergeActionSpec, MergeCfg, MergeExec, MergeWhen,
  ScalarExpr, UpdateCfg, UpdateExec,
};
use anydb_plan::MergeActionPlan;

use super::*;
use crate::sql::dml_host::{
  host::{EmbedDmlHost, HostCfg, HostKind},
  scan::{TargetFetchReq, load_dml_target_row_li},
};

/// Cartesian product of the extra relation rows feeding one DML statement.
fn combine_extra_row_li(plan_row_li: &[Vec<DataRow>]) -> Vec<DataRow> {
  if plan_row_li.is_empty() {
    return vec![Vec::new()];
  }
  let mut acc = vec![Vec::new()];
  for table_row_li in plan_row_li {
    if table_row_li.is_empty() {
      return Vec::new();
    }
    let mut next = Vec::with_capacity(acc.len().saturating_mul(table_row_li.len()));
    for prefix in &acc {
      for extra in table_row_li {
        let mut combined = prefix.clone();
        combined.extend(extra.iter().cloned());
        next.push(combined);
      }
    }
    acc = next;
  }
  acc
}

/// Converts one storage handle into the raw handle datum carried by a scan.
fn handle_datum(handle: &Handle) -> OwnedDatum {
  match handle {
    Handle::Int(value) => OwnedDatum::Int8(*value),
    Handle::Common(raw) => OwnedDatum::Bytea(raw.clone().into()),
  }
}

/// Materializes the target rows one `UPDATE`/`DELETE`/`MERGE` scans.
async fn target_row_li(
  ctx: &DmlExecCtx<'_>,
  table: &TableMeta,
  handle: ColId,
) -> PgResult<Vec<scan::DmlTargetRow>> {
  let store_li = super::partition::collect_target_store_li(ctx.bridge, table, handle)?;
  let mut txn = ctx.bridge.txn.lock().await;
  load_dml_target_row_li(
    &mut txn,
    TargetFetchReq {
      table,
      plan_ref: ctx.plan_ref,
      slot: ctx.slot,
      filter_opt: None,
      allow_point_get: true,
      store_li,
      now_micro: ctx.bridge.stmt_now_micro,
    },
  )
  .await
}

/// Whether a filter expression reads an enclosing row through a subquery.
fn filter_is_correlated(ctx: &DmlExecCtx<'_>, filter: Option<ExprId>) -> bool {
  filter.is_some_and(|expr| uses_outer(ctx.plan_ref, &[expr]))
}

/// Evaluates one correlated filter against one candidate row.
async fn correlated_filter_holds(
  ctx: &DmlExecCtx<'_>,
  filter: ExprId,
  row: &[OwnedDatum],
) -> PgResult<bool> {
  let slot = outer_slot(ctx, &[filter], row).await?;
  let env = EvalEnv {
    host: ctx.sys_host.as_deref(),
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(ctx.bridge.stmt_now_micro),
    effect: ctx.sys_host.as_deref().and_then(|host| host.effect()),
  };
  predicate_holds_env(ctx.plan_ref, filter, row, &slot, env).map_err(exec_diag)
}

/// Builds the joined input rows of one `UPDATE`/`DELETE`.
fn joined_input_row_li(
  target_li: &[scan::DmlTargetRow],
  extra_li: &[DataRow],
  has_handle_slot: bool,
) -> Vec<DataRow> {
  let mut out = Vec::with_capacity(target_li.len().saturating_mul(extra_li.len().max(1)));
  for target in target_li {
    let mut base: DataRow = target
      .val_li
      .iter()
      .map(|(_, value)| value.clone())
      .collect();
    if has_handle_slot {
      base.push(handle_datum(&target.handle));
    }
    for extra in extra_li {
      let mut row = base.clone();
      row.extend(extra.iter().cloned());
      out.push(row);
    }
  }
  out
}

/// Executes one `UPDATE ... [FROM ...]`.
pub(super) async fn run_update(ctx: DmlExecCtx<'_>, update: &UpdateNode) -> PgResult<DmlOut> {
  let bridge = ctx.bridge;
  let plan_ref = ctx.plan_ref;
  let table = bridge.table_meta(update.table_id)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let full = store.full_projection();
  let pk_col_li = pk_col_li(&table).map_or_else(Vec::new, <[ColId]>::to_vec);
  let assign_li = assignment_li(plan_ref, update.assignment_li.clone())?;
  let target_col_li: Vec<ColId> = assign_li.iter().map(|item| item.col_id).collect();
  for assignment in &assign_li {
    super::default::reject_generated_update_col(&table, assignment.col_id)?;
  }
  let mut host = EmbedDmlHost::new(
    bridge,
    HostCfg {
      table: table.clone(),
      store,
      kind: HostKind::Update,
      target_col_li,
      conflict_update_col_li: Vec::new(),
      row_id_li: Vec::new(),
      defer_autoid: false,
    },
  );
  host.fire_before_stmt(DmlEvent::Update).await?;
  let from_plan_id_li = plan_ref
    .plan_ref_li
    .get(update.from_plan_li.start as usize..update.from_plan_li.end as usize)
    .map(<[PlanId]>::to_vec)
    .unwrap_or_default();
  let mut from_row_li: Vec<Vec<DataRow>> = Vec::with_capacity(from_plan_id_li.len());
  for pid in from_plan_id_li {
    from_row_li.push(
      execute_query_plan_with_cte(
        bridge,
        ctx.plan,
        ctx.param_li.to_vec(),
        Some(pid),
        None,
        Some(ctx.cte_state),
      )
      .await?,
    );
  }
  let extra_li = combine_extra_row_li(&from_row_li);
  let target_li = target_row_li(&ctx, &table, handle).await?;
  let mut expr_li: Vec<ExprId> = assign_li.iter().map(|item| item.value).collect();
  if let Some(filter) = update.filter {
    expr_li.push(filter);
  }
  if let Some(check) = update.check {
    expr_li.push(check);
  }
  expr_li.extend(expr_ref_li(plan_ref, update.returning_li.clone())?);
  let stmt_slot = statement_slot(&ctx, &expr_li).await?;
  let ctx = DmlExecCtx {
    slot: &stmt_slot,
    ..ctx
  };
  let plan_rc = Rc::new(ctx.plan.clone());
  let assign_expr_li: Vec<ExprId> = assign_li.iter().map(|item| item.value).collect();
  let assignment_correlated = uses_outer(plan_ref, &assign_expr_li);
  let mut input_row_li = joined_input_row_li(&target_li, &extra_li, pk_col_li.is_empty());
  if let Some(filter) = update.filter
    && filter_is_correlated(&ctx, update.filter)
  {
    let mut kept = Vec::with_capacity(input_row_li.len());
    for row in input_row_li {
      let eval_row = &row[..full.len()];
      let mut combined = eval_row.to_vec();
      combined.extend_from_slice(&row[full.len() + usize::from(pk_col_li.is_empty())..]);
      if correlated_filter_holds(&ctx, filter, &combined).await? {
        kept.push(row);
      }
    }
    input_row_li = kept;
  }
  let has_handle_slot = pk_col_li.is_empty();
  if assignment_correlated {
    let from_cnt = extra_li.first().map_or(0, Vec::len);
    for row in input_row_li.iter_mut() {
      let mut eval_row = row[..full.len()].to_vec();
      eval_row.extend_from_slice(&row[full.len() + usize::from(has_handle_slot)..]);
      let slot = outer_slot(&ctx, &assign_expr_li, &eval_row).await?;
      let env = EvalEnv {
        host: ctx.sys_host.as_deref(),
        policy: dialect_policy::<PgDialect>(),
        now_micro: Some(bridge.stmt_now_micro),
        effect: ctx.sys_host.as_deref().and_then(|host| host.effect()),
      };
      for assignment in &assign_li {
        let value = super::util_bridge::eval_expr_with_refill(
          bridge.engine,
          &bridge.sequence,
          bridge.budget,
          || eval_expr_env(plan_ref, assignment.value, &eval_row, &slot, env),
        )
        .await
        .map_err(exec_diag)?;
        let value = match table.column(assignment.col_id) {
          Some(column) => coerce_for_column(column, value)?,
          None => value,
        };
        row.push(value);
      }
      let _ = from_cnt;
    }
  }
  let set_li: Vec<(usize, ScalarExpr)> = if assignment_correlated {
    let from_cnt = extra_li.first().map_or(0, Vec::len);
    assign_li
      .iter()
      .enumerate()
      .filter_map(|(index, assignment)| {
        let position = full.iter().position(|col| *col == assignment.col_id)?;
        Some((position, ScalarExpr::Col(full.len() + from_cnt + index)))
      })
      .collect()
  } else {
    assign_li
      .iter()
      .filter_map(|assignment| {
        let position = full.iter().position(|col| *col == assignment.col_id)?;
        Some((position, bound_expr(&plan_rc, assignment.value, ctx.slot)))
      })
      .collect()
  };
  let out_ty = if update.returning_li.is_empty() {
    Vec::new()
  } else {
    returning_out_ty(&ctx, update.returning_li.clone())?
  };
  let cfg = UpdateCfg {
    projection: full.clone(),
    pk_col_li: pk_col_li.clone(),
    out_ty,
    where_pred: if filter_is_correlated(&ctx, update.filter) {
      None
    } else {
      update
        .filter
        .map(|expr| bound_pred(&plan_rc, expr, ctx.slot))
    },
  };
  if pk_col_li.is_empty() {
    let row_id_li = reserve_row_id_li(bridge, &table, input_row_li.len()).await?;
    host.set_row_id_li(row_id_li);
  }
  let input_ty = input_type_li(&table, &full);
  let mut input_ty = input_ty;
  if pk_col_li.is_empty() {
    input_ty.push(SqlType::Int8);
  }
  if let Some(extra) = extra_li.first() {
    input_ty.extend(vec![SqlType::Unknown; extra.len()]);
  }
  if assignment_correlated {
    input_ty.extend(vec![SqlType::Unknown; assign_li.len()]);
  }
  let input = values_exec(input_ty, input_row_li);
  let mut exec = UpdateExec::new(
    TableStore::new(table.clone(), handle).map_err(store_error_diag)?,
    Rc::clone(&bridge.txn),
    input,
    cfg,
  )
  .map_err(exec_diag)?
  .with_assignment_li(set_li);
  if let Some(check) = update.check {
    exec = exec.with_check(bound_pred(&plan_rc, check, ctx.slot));
  }
  if !update.returning_li.is_empty() {
    exec = exec.with_returning(returning_spec(
      &ctx,
      &plan_rc,
      update.returning_li.clone(),
      update.returning_old_new.as_ref(),
      &update.sys_col_li,
      ctx.slot,
    )?);
  }
  let mut exec_ctx = exec_context(bridge, ctx.sys_host.as_ref());
  let row_li = Box::pin(pull_exec(&mut exec, &mut host, &mut exec_ctx)).await?;
  Ok(DmlOut {
    row_li,
    affected_cnt: exec.affected_cnt(),
    tag: String::from("UPDATE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}

/// Executes one `DELETE ... [USING ...]`.
pub(super) async fn run_delete(ctx: DmlExecCtx<'_>, delete: &DeleteNode) -> PgResult<DmlOut> {
  let bridge = ctx.bridge;
  let plan_ref = ctx.plan_ref;
  let table = bridge.table_meta(delete.table_id)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let full = store.full_projection();
  let pk_col_li = pk_col_li(&table).map_or_else(Vec::new, <[ColId]>::to_vec);
  let mut host = EmbedDmlHost::new(
    bridge,
    HostCfg {
      table: table.clone(),
      store,
      kind: HostKind::Delete,
      target_col_li: Vec::new(),
      conflict_update_col_li: Vec::new(),
      row_id_li: Vec::new(),
      defer_autoid: false,
    },
  );
  host.fire_before_stmt(DmlEvent::Delete).await?;
  let using_plan_id_li = plan_ref
    .plan_ref_li
    .get(delete.using_plan_li.start as usize..delete.using_plan_li.end as usize)
    .map(<[PlanId]>::to_vec)
    .unwrap_or_default();
  let mut using_row_li: Vec<Vec<DataRow>> = Vec::with_capacity(using_plan_id_li.len());
  for pid in using_plan_id_li {
    using_row_li.push(
      execute_query_plan_with_cte(
        bridge,
        ctx.plan,
        ctx.param_li.to_vec(),
        Some(pid),
        None,
        Some(ctx.cte_state),
      )
      .await?,
    );
  }
  let extra_li = combine_extra_row_li(&using_row_li);
  let target_li = target_row_li(&ctx, &table, handle).await?;
  let mut expr_li = Vec::new();
  if let Some(filter) = delete.filter {
    expr_li.push(filter);
  }
  expr_li.extend(expr_ref_li(plan_ref, delete.returning_li.clone())?);
  let stmt_slot = statement_slot(&ctx, &expr_li).await?;
  let ctx = DmlExecCtx {
    slot: &stmt_slot,
    ..ctx
  };
  let plan_rc = Rc::new(ctx.plan.clone());
  let mut input_row_li = joined_input_row_li(&target_li, &extra_li, pk_col_li.is_empty());
  if let Some(filter) = delete.filter
    && filter_is_correlated(&ctx, delete.filter)
  {
    let mut kept = Vec::with_capacity(input_row_li.len());
    for row in input_row_li {
      let eval_row = &row[..full.len()];
      let mut combined = eval_row.to_vec();
      combined.extend_from_slice(&row[full.len() + usize::from(pk_col_li.is_empty())..]);
      if correlated_filter_holds(&ctx, filter, &combined).await? {
        kept.push(row);
      }
    }
    input_row_li = kept;
  }
  let out_ty = if delete.returning_li.is_empty() {
    Vec::new()
  } else {
    returning_out_ty(&ctx, delete.returning_li.clone())?
  };
  let cfg = DeleteCfg {
    projection: full.clone(),
    pk_col_li: pk_col_li.clone(),
    out_ty,
    where_pred: if filter_is_correlated(&ctx, delete.filter) {
      None
    } else {
      delete
        .filter
        .map(|expr| bound_pred(&plan_rc, expr, ctx.slot))
    },
  };
  let mut input_ty = input_type_li(&table, &full);
  if pk_col_li.is_empty() {
    input_ty.push(SqlType::Int8);
  }
  if let Some(extra) = extra_li.first() {
    input_ty.extend(vec![SqlType::Unknown; extra.len()]);
  }
  let input = values_exec(input_ty, input_row_li);
  let mut exec = DeleteExec::new(
    TableStore::new(table.clone(), handle).map_err(store_error_diag)?,
    Rc::clone(&bridge.txn),
    input,
    cfg,
  );
  if !delete.returning_li.is_empty() {
    exec = exec.with_returning(returning_spec(
      &ctx,
      &plan_rc,
      delete.returning_li.clone(),
      delete.returning_old_new.as_ref(),
      &delete.sys_col_li,
      ctx.slot,
    )?);
  }
  let mut exec_ctx = exec_context(bridge, ctx.sys_host.as_ref());
  let row_li = Box::pin(pull_exec(&mut exec, &mut host, &mut exec_ctx)).await?;
  Ok(DmlOut {
    row_li,
    affected_cnt: exec.affected_cnt(),
    tag: String::from("DELETE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}

/// Builds the ordered `WHEN` clauses of one merge plan.
fn merge_when_li(
  ctx: &DmlExecCtx<'_>,
  plan: &Rc<PlanIr>,
  range: Range<u32>,
  full: &[ColId],
  slot: &SlotValue,
) -> PgResult<Vec<MergeWhen>> {
  let when_li = ctx
    .plan_ref
    .merge_when_li
    .get(range.start as usize..range.end as usize)
    .ok_or_else(|| internal("MERGE WHEN range is out of bounds"))?;
  let mut out = Vec::with_capacity(when_li.len());
  for when in when_li {
    let action = match &when.action {
      MergeActionPlan::Nothing => MergeActionSpec::Nothing,
      MergeActionPlan::Delete => MergeActionSpec::Delete,
      MergeActionPlan::Update {
        assignment_li: range,
      } => {
        let assign_li = assignment_li(ctx.plan_ref, range.clone())?;
        let set_li = assign_li
          .into_iter()
          .filter_map(|assignment| {
            let position = full.iter().position(|col| *col == assignment.col_id)?;
            Some((position, bound_expr(plan, assignment.value, slot)))
          })
          .collect();
        MergeActionSpec::Update { set_li }
      }
      MergeActionPlan::Insert { col_li, value_li } => {
        let col_li = col_ref_li(ctx.plan_ref, col_li.clone())?;
        let value_li = expr_ref_li(ctx.plan_ref, value_li.clone())?;
        MergeActionSpec::Insert {
          col_li: col_li
            .iter()
            .filter_map(|col| full.iter().position(|item| item == col))
            .collect(),
          value_li: value_li
            .into_iter()
            .map(|expr| bound_expr(plan, expr, slot))
            .collect(),
        }
      }
    };
    out.push(MergeWhen {
      matched: when.matched,
      condition: when.condition.map(|expr| bound_pred(plan, expr, slot)),
      using_filter: when.using_filter.map(|expr| bound_pred(plan, expr, slot)),
      check: when.check.map(|expr| bound_pred(plan, expr, slot)),
      delete_where: None,
      action,
    });
  }
  Ok(out)
}

/// Executes one `MERGE`.
pub(super) async fn run_merge(ctx: DmlExecCtx<'_>, merge: &MergeNode) -> PgResult<DmlOut> {
  let bridge = ctx.bridge;
  let plan_ref = ctx.plan_ref;
  let table = bridge.table_meta(merge.table_id)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_error_diag)?;
  let full = store.full_projection();
  let pk_col_li = pk_col_li(&table).map_or_else(Vec::new, <[ColId]>::to_vec);
  let source_row_li = execute_query_plan_with_cte(
    bridge,
    ctx.plan,
    ctx.param_li.to_vec(),
    Some(merge.source),
    None,
    Some(ctx.cte_state),
  )
  .await?;
  let mut expr_li = vec![merge.on];
  if let Some(expr) = merge.using_filter {
    expr_li.push(expr);
  }
  let when_plan_li = plan_ref
    .merge_when_li
    .get(merge.when_li.start as usize..merge.when_li.end as usize)
    .ok_or_else(|| internal("MERGE WHEN range is out of bounds"))?
    .to_vec();
  for when in &when_plan_li {
    if let Some(expr) = when.condition {
      expr_li.push(expr);
    }
    if let Some(expr) = when.using_filter {
      expr_li.push(expr);
    }
    if let Some(expr) = when.check {
      expr_li.push(expr);
    }
    match &when.action {
      MergeActionPlan::Update {
        assignment_li: range,
      } => {
        for assignment in assignment_li(plan_ref, range.clone())? {
          expr_li.push(assignment.value);
        }
      }
      MergeActionPlan::Insert { value_li, .. } => {
        expr_li.extend(expr_ref_li(plan_ref, value_li.clone())?);
      }
      MergeActionPlan::Nothing | MergeActionPlan::Delete => {}
    }
  }
  expr_li.extend(expr_ref_li(plan_ref, merge.returning_li.clone())?);
  let stmt_slot = statement_slot(&ctx, &expr_li).await?;
  let ctx = DmlExecCtx {
    slot: &stmt_slot,
    ..ctx
  };
  let plan_rc = Rc::new(ctx.plan.clone());
  // A partitioned target keeps no rows in the parent store, so the scan walks
  // every leaf and remaps each child row into the parent column order.
  let scanned_li = target_row_li(&ctx, &table, handle).await?;
  let mut target_pair_li = Vec::with_capacity(scanned_li.len());
  for target in scanned_li {
    target_pair_li.push((target.handle, target.val_li));
  }
  let mut host = EmbedDmlHost::new(
    bridge,
    HostCfg {
      table: table.clone(),
      store,
      kind: HostKind::Merge,
      target_col_li: Vec::new(),
      conflict_update_col_li: Vec::new(),
      row_id_li: Vec::new(),
      defer_autoid: false,
    },
  );
  if pk_col_li.is_empty() {
    // A matched `UPDATE` may move a row into a new partition and reuse a
    // synthetic handle, so the reserve covers both the inserted and the
    // rewritten rows.
    let row_id_li = reserve_row_id_li(
      bridge,
      &table,
      source_row_li.len().saturating_add(target_pair_li.len()),
    )
    .await?;
    host.set_row_id_li(row_id_li);
  }
  let mut target_input = Vec::with_capacity(target_pair_li.len());
  for (key, value_li) in &target_pair_li {
    let mut row: DataRow = value_li.iter().map(|(_, value)| value.clone()).collect();
    if pk_col_li.is_empty() {
      row.push(handle_datum(key));
    }
    target_input.push(row);
  }
  let target_ty = {
    let mut ty = input_type_li(&table, &full);
    if pk_col_li.is_empty() {
      ty.push(SqlType::Int8);
    }
    ty
  };
  let source_cnt = source_row_li.first().map_or(0, Vec::len);
  let source_ty = vec![SqlType::Unknown; source_cnt];
  let target = values_exec(target_ty, target_input);
  let source = values_exec(source_ty, source_row_li);
  let on = bound_pred(&plan_rc, merge.on, ctx.slot);
  let out_ty = if merge.returning_li.is_empty() {
    Vec::new()
  } else {
    returning_out_ty(&ctx, merge.returning_li.clone())?
  };
  let cfg = MergeCfg {
    target_projection: full.clone(),
    pk_col_li,
    out_ty,
    where_pred: None,
  };
  let mut exec = MergeExec::new(
    TableStore::new(table.clone(), handle).map_err(store_error_diag)?,
    Rc::clone(&bridge.txn),
    target,
    source,
    on,
    cfg,
  )
  .with_when_li(merge_when_li(
    &ctx,
    &plan_rc,
    merge.when_li.clone(),
    &full,
    ctx.slot,
  )?);
  if let Some(expr) = merge.using_filter {
    exec = exec.with_using_filter(bound_pred(&plan_rc, expr, ctx.slot));
  }
  if !merge.returning_li.is_empty() {
    exec = exec.with_returning(returning_spec(
      &ctx,
      &plan_rc,
      merge.returning_li.clone(),
      merge.returning_old_new.as_ref(),
      &merge.sys_col_li,
      ctx.slot,
    )?);
  }
  let mut exec_ctx = exec_context(bridge, ctx.sys_host.as_ref());
  let row_li = Box::pin(pull_exec(&mut exec, &mut host, &mut exec_ctx)).await?;
  Ok(DmlOut {
    row_li,
    affected_cnt: host.affected_cnt(),
    tag: String::from("MERGE"),
    auto_id_fetch_cnt: 0,
    copy_out: None,
    copy_in: None,
  })
}
