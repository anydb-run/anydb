// `INSERT ... [ON CONFLICT ...] [RETURNING ...]` through `InsertExec`.

use crate::sql::dml_host::host::{HostCfg, HostKind};

/// Whether a default expression mentions `nextval`.
fn is_nextval_expr(expr: &str) -> bool {
  expr.to_ascii_lowercase().contains("nextval")
}

/// One omitted column whose catalog default is evaluated per row.
struct DefaultColumn {
  /// Target column.
  col_id: ColId,
  /// Stored default expression.
  expr: String,
}

async fn run_insert(
  ctx: DmlExecCtx<'_>,
  insert: &InsertNode,
  defer_autoid: bool,
) -> PgResult<DmlOut> {
  let bridge = ctx.bridge;
  let plan_ref = ctx.plan_ref;
  let table = bridge.table_meta(insert.table_id)?;
  let handle = handle_col(&table);
  let store = TableStore::new(table.clone(), handle).map_err(store_diag)?;
  let full = store.full_projection();
  let target_col_li = col_ref_li(plan_ref, insert.col_li.clone())?;
  super::default::reject_generated_insert(&table, &target_col_li)?;
  if let Some(conflict) = &insert.on_conflict
    && let ConflictAction::Update { set_li, .. } = &conflict.action
  {
    for assignment in assignment_li(plan_ref, set_li.clone())? {
      super::default::reject_generated_update_col(&table, assignment.col_id)?;
    }
  }
  let mut expr_li = Vec::new();
  if insert.source_plan.is_none() {
    expr_li.extend(expr_ref_li(plan_ref, insert.source_li.clone())?);
  }
  if let Some(check) = insert.check {
    expr_li.push(check);
  }
  if let Some(conflict) = &insert.on_conflict {
    if let Some(expr) = conflict.using_filter {
      expr_li.push(expr);
    }
    if let Some(expr) = conflict.check {
      expr_li.push(expr);
    }
    match &conflict.action {
      ConflictAction::Update {
        set_li,
        where_clause,
      } => {
        for assignment in assignment_li(plan_ref, set_li.clone())? {
          expr_li.push(assignment.value);
        }
        if let Some(expr) = where_clause {
          expr_li.push(*expr);
        }
      }
      ConflictAction::Select { where_clause, .. } => {
        if let Some(expr) = where_clause {
          expr_li.push(*expr);
        }
      }
      ConflictAction::Nothing => {}
    }
  }
  expr_li.extend(expr_ref_li(plan_ref, insert.returning_li.clone())?);
  let stmt_slot = statement_slot(&ctx, &expr_li).await?;
  let ctx = DmlExecCtx {
    slot: &stmt_slot,
    ..ctx
  };
  let source_row_li = if let Some(source) = insert.source_plan {
    pinned(|| {
      execute_query_plan_with_cte(
        bridge,
        ctx.plan,
        ctx.param_li.to_vec(),
        Some(source),
        None,
        Some(ctx.cte_state),
      )
    })
    .await?
  } else {
    super::util_bridge::value_row_li(&ctx, (insert.source_li.clone(), insert.row_len)).await?
  };
  let plan_rc = Rc::new(ctx.plan.clone());
  let mut cfg_col_li = target_col_li.clone();
  let mut default_col_li = Vec::new();
  for col in &full {
    if target_col_li.contains(col) || Some(*col) == table.identity_col {
      continue;
    }
    let Some(column) = table.column(*col) else {
      continue;
    };
    if column.attgenerated != GeneratedKind::None {
      continue;
    }
    if let Some(OwnedDatum::Text(expr)) = &column.default_val
      && !is_nextval_expr(expr.as_str())
    {
      cfg_col_li.push(*col);
      default_col_li.push(DefaultColumn {
        col_id: *col,
        expr: expr.to_string(),
      });
    }
  }
  let pk_col_li = pk_col_li(&table).map_or_else(Vec::new, <[ColId]>::to_vec);
  let row_id_cnt = if pk_col_li.is_empty() {
    source_row_li.len()
  } else {
    0
  };
  let row_id_li = reserve_row_id_li(bridge, &table, row_id_cnt).await?;
  let mut host = EmbedDmlHost::new(
    bridge,
    HostCfg {
      table: table.clone(),
      store,
      kind: HostKind::Insert,
      target_col_li: target_col_li.clone(),
      conflict_update_col_li: conflict_update_col_li(&ctx, insert),
      row_id_li,
      defer_autoid,
    },
  );
  host.fire_before_stmt(DmlEvent::Insert).await?;
  let mut default_host = if default_col_li.is_empty() {
    None
  } else {
    bridge.routine_host()
  };
  let mut input_row_li = Vec::with_capacity(source_row_li.len());
  for source_row in source_row_li {
    let mut supplied = Vec::with_capacity(target_col_li.len());
    for (&col, value) in target_col_li.iter().zip(source_row) {
      let value = match table.column(col) {
        Some(column) => coerce_for_column(column, value)?,
        None => value,
      };
      supplied.push((col, value));
    }
    let mut row = Vec::with_capacity(cfg_col_li.len());
    for col in &cfg_col_li {
      if let Some((_, value)) = supplied.iter().rev().find(|(id, _)| id == col) {
        row.push(value.clone());
        continue;
      }
      let Some(default) = default_col_li.iter().find(|entry| entry.col_id == *col) else {
        row.push(OwnedDatum::Null);
        continue;
      };
      let value = match default_host.as_mut() {
        Some(host) => {
          prefetch_default_nextval_li(bridge, &default.expr).await?;
          let raw = host
            .eval_row_expr(&table, default.expr.as_str(), None, None)
            .map_err(pl_diag_err)?;
          coerce_for_column(
            table
              .column(*col)
              .ok_or_else(|| internal("default column is missing"))?,
            raw,
          )?
        }
        None => OwnedDatum::Null,
      };
      row.push(value);
    }
    input_row_li.push(row);
  }
  let out_ty = if insert.returning_li.is_empty() {
    Vec::new()
  } else {
    returning_out_ty(&ctx, insert.returning_li.clone())?
  };
  let conflict_parts = insert
    .on_conflict
    .as_ref()
    .map(|conflict| conflict_spec(&ctx, &plan_rc, &full, conflict, ctx.slot))
    .transpose()?;
  let returning = if insert.returning_li.is_empty() {
    None
  } else {
    Some(returning_spec(
      &ctx,
      &plan_rc,
      insert.returning_li.clone(),
      insert.returning_old_new.as_ref(),
      &insert.sys_col_li,
      ctx.slot,
    )?)
  };
  let (sys_host, _spi_cache) = pinned(|| prepare_exec_host(bridge, plan_ref)).await?;
  let conflict_col_li = conflict_update_col_li(&ctx, insert);
  let (input_row_li, extra_row_li, extra_affected) = if let Some(parts) = &conflict_parts
    && partial_unique::has_partial_unique(&table)
  {
    absorb_partial_conflicts(AbsorbReq {
      ctx: &ctx,
      table: &table,
      full: &full,
      cfg_col_li: &cfg_col_li,
      pk_col_li: &pk_col_li,
      parts,
      returning: returning.as_ref(),
      sys_host: &sys_host,
      row_li: input_row_li,
      conflict_col_li,
    })
    .await?
  } else {
    (input_row_li, Vec::new(), 0)
  };
  let input_ty = input_type_li(&table, &cfg_col_li);
  let input = values_exec(input_ty, input_row_li);
  let cfg = InsertCfg {
    col_li: cfg_col_li,
    table_col_li: full.clone(),
    pk_col_li,
    out_ty,
    where_pred: None,
  };
  let mut exec = InsertExec::new(
    TableStore::new(table.clone(), handle).map_err(store_diag)?,
    Rc::clone(&bridge.txn),
    input,
    cfg,
  )
  .map_err(exec_diag)?;
  if let Some((spec, target_col_li, arbiter_index_li)) = &conflict_parts {
    exec = exec.with_conflict(spec.clone());
    if !target_col_li.is_empty() {
      exec = exec.with_conflict_target(target_col_li.clone());
    }
    if !arbiter_index_li.is_empty() {
      exec = exec.with_arbiter_index_li(arbiter_index_li.clone());
    }
  }
  if let Some(returning) = returning {
    exec = exec.with_returning(returning);
  }
  if let Some(check) = insert.check {
    exec = exec.with_check(bound_pred(&plan_rc, check, ctx.slot));
  }
  if let Some(auto_id) = deferred_identity(bridge, &table, &full, defer_autoid)? {
    exec = exec.with_auto_id(auto_id);
  }
  let mut exec_ctx = exec_context(bridge, sys_host.as_ref());
  let mut row_li = Box::pin(pull_exec(&mut exec, &mut host, &mut exec_ctx)).await?;
  let affected_cnt = exec
    .inserted_cnt()
    .saturating_add(exec.updated_cnt())
    .saturating_add(exec.selected_cnt())
    .saturating_add(extra_affected)
    .max(host.affected_cnt());
  row_li.splice(0..0, extra_row_li);
  Ok(DmlOut {
    row_li,
    affected_cnt,
    tag: String::from("INSERT"),
    auto_id_fetch_cnt: exec.auto_id_fetch_cnt(),
    copy_out: None,
    copy_in: None,
  })
}

/// Builds the full parent-order row of one insert input.
fn proposed_row(
  table: &TableMeta,
  full: &[ColId],
  cfg_col_li: &[ColId],
  row: &[OwnedDatum],
) -> Vec<(ColId, OwnedDatum)> {
  full
    .iter()
    .map(|col| {
      if let Some(slot) = cfg_col_li.iter().position(|item| item == col)
        && let Some(value) = row.get(slot)
      {
        return (*col, value.clone());
      }
      (
        *col,
        table
          .column(*col)
          .and_then(|column| column.default_val.clone())
          .unwrap_or(OwnedDatum::Null),
      )
    })
    .collect()
}

/// Inputs of the text-predicate conflict absorption pass.
struct AbsorbReq<'a, 'b> {
  ctx: &'b DmlExecCtx<'a>,
  table: &'b TableMeta,
  full: &'b [ColId],
  cfg_col_li: &'b [ColId],
  pk_col_li: &'b [ColId],
  parts: &'b ConflictParts,
  returning: Option<&'b ReturningSpec>,
  sys_host: &'b Option<Rc<PgHost>>,
  row_li: Vec<DataRow>,
  conflict_col_li: Vec<ColId>,
}

/// Absorbs rows a shared operator cannot see through a text-predicate unique
/// index.
///
/// The storage layer keeps no entries for a unique index whose predicate could
/// not be compiled, so the shared conflict probe is blind to it. The host
/// probes those indexes row by row and applies `DO NOTHING` / `DO UPDATE`
/// through the shared update operator before the remaining rows are inserted.
async fn absorb_partial_conflicts(req: AbsorbReq<'_, '_>) -> PgResult<(DataRowLi, DataRowLi, usize)> {
  let AbsorbReq {
    ctx,
    table,
    full,
    cfg_col_li,
    pk_col_li,
    parts,
    returning,
    sys_host,
    row_li,
    conflict_col_li,
  } = req;
  let (spec, target_col_li, arbiter_index_li) = parts;
  let mut out = Vec::new();
  for row in row_li {
    let proposed = proposed_row(table, full, cfg_col_li, &row);
    let Some(mut host) = ctx.bridge.routine_host() else {
      out.push(ConflictRow::Keep(row));
      continue;
    };
    let found = {
      let store = TableStore::new(table.clone(), handle_col(table)).map_err(store_diag)?;
      let mut txn = ctx.bridge.txn.lock().await;
      partial_unique::find_partial_conflict(
        &store,
        &proposed,
        Some(target_col_li),
        arbiter_index_li,
        &mut host,
        &mut txn,
      )
      .await?
    };
    let Some((handle, existing)) = found else {
      out.push(ConflictRow::Keep(row));
      continue;
    };
    let mut combined = full
      .iter()
      .map(|col| {
        existing
          .iter()
          .find(|(id, _)| id == col)
          .map_or(OwnedDatum::Null, |(_, value)| value.clone())
      })
      .collect::<Vec<_>>();
    combined.extend(proposed.iter().map(|(_, value)| value.clone()));
    let eval_ctx = exec_context(ctx.bridge, sys_host.as_ref());
    if let Some(filter) = &spec.using_filter
      && !filter
        .matches_in(&combined, &eval_ctx)
        .map_err(exec_diag)?
    {
      return Err(exec_diag(AnyDbExecError::PolicyViolation));
    }
    match &spec.action {
      ConflictActionSpec::Nothing | ConflictActionSpec::Select { .. } => {
        out.push(ConflictRow::Absorbed(Vec::new(), 0));
      }
      ConflictActionSpec::Update { .. } => {
        let proposed_val_li: Vec<OwnedDatum> =
          proposed.iter().map(|(_, value)| value.clone()).collect();
        let rows = run_conflict_update(ConflictUpdateReq {
          ctx,
          table,
          full,
          pk_col_li,
          spec,
          returning,
          sys_host,
          existing: &existing,
          handle: &handle,
          proposed_val_li,
          conflict_col_li: &conflict_col_li,
        })
        .await?;
        out.push(ConflictRow::Absorbed(rows, 1));
      }
    }
  }
  let mut kept = Vec::new();
  let mut extra = Vec::new();
  let mut affected = 0usize;
  for item in out {
    match item {
      ConflictRow::Keep(row) => kept.push(row),
      ConflictRow::Absorbed(row_li, cnt) => {
        extra.extend(row_li);
        affected = affected.saturating_add(cnt);
      }
    }
  }
  Ok((kept, extra, affected))
}

/// Outcome of one absorbed input row.
enum ConflictRow {
  Keep(DataRow),
  Absorbed(DataRowLi, usize),
}

type DataRowLi = Vec<DataRow>;

/// Inputs of one shared conflict update.
struct ConflictUpdateReq<'a, 'b> {
  ctx: &'b DmlExecCtx<'a>,
  table: &'b TableMeta,
  full: &'b [ColId],
  pk_col_li: &'b [ColId],
  spec: &'b ConflictSpec,
  returning: Option<&'b ReturningSpec>,
  sys_host: &'b Option<Rc<PgHost>>,
  existing: &'b [(ColId, OwnedDatum)],
  handle: &'b Handle,
  proposed_val_li: Vec<OwnedDatum>,
  conflict_col_li: &'b [ColId],
}

/// Applies one `ON CONFLICT DO UPDATE` through the shared update operator.
async fn run_conflict_update(req: ConflictUpdateReq<'_, '_>) -> PgResult<DataRowLi> {
  let ConflictUpdateReq {
    ctx,
    table,
    full,
    pk_col_li,
    spec,
    returning,
    sys_host,
    existing,
    handle,
    proposed_val_li,
    conflict_col_li,
  } = req;
  let ConflictActionSpec::Update {
    set_li,
    where_clause,
  } = &spec.action
  else {
    return Ok(Vec::new());
  };
  let existing_val_li: Vec<OwnedDatum> = full
    .iter()
    .map(|col| {
      existing
        .iter()
        .find(|(id, _)| id == col)
        .map_or(OwnedDatum::Null, |(_, value)| value.clone())
    })
    .collect();
  let mut input_row = existing_val_li;
  if pk_col_li.is_empty() {
    input_row.push(match handle {
      Handle::Int(value) => OwnedDatum::Int8(*value),
      Handle::Common(raw) => OwnedDatum::Bytea(raw.clone().into()),
    });
  }
  input_row.extend(proposed_val_li);
  let mut input_ty = input_type_li(table, full);
  if pk_col_li.is_empty() {
    input_ty.push(SqlType::Int8);
  }
  input_ty.extend(vec![SqlType::Unknown; full.len()]);
  let out_ty = returning.map_or_else(Vec::new, |item| {
    vec![SqlType::Unknown; item.item_li.len()]
  });
  let cfg = UpdateCfg {
    projection: full.to_vec(),
    pk_col_li: pk_col_li.to_vec(),
    out_ty,
    where_pred: where_clause.clone(),
  };
  let store = TableStore::new(table.clone(), handle_col(table)).map_err(store_diag)?;
  let mut exec = UpdateExec::new(
    store,
    Rc::clone(&ctx.bridge.txn),
    values_exec(input_ty, vec![input_row]),
    cfg,
  )
  .map_err(exec_diag)?
  .with_assignment_li(set_li.clone());
  if let Some(check) = &spec.check {
    exec = exec.with_check(check.clone());
  }
  if let Some(returning) = returning {
    exec = exec.with_returning(returning.clone());
  }
  let mut host = EmbedDmlHost::new(
    ctx.bridge,
    HostCfg {
      table: table.clone(),
      store: TableStore::new(table.clone(), handle_col(table)).map_err(store_diag)?,
      kind: HostKind::ConflictUpdate,
      target_col_li: conflict_col_li.to_vec(),
      conflict_update_col_li: conflict_col_li.to_vec(),
      row_id_li: Vec::new(),
      defer_autoid: false,
    },
  );
  let mut exec_ctx = exec_context(ctx.bridge, sys_host.as_ref());
  Box::pin(pull_exec(&mut exec, &mut host, &mut exec_ctx)).await
}

/// Columns the conflict `UPDATE` action assigns, used by row triggers.
fn conflict_update_col_li(ctx: &DmlExecCtx<'_>, insert: &InsertNode) -> Vec<ColId> {
  let Some(conflict) = &insert.on_conflict else {
    return Vec::new();
  };
  let ConflictAction::Update { set_li, .. } = &conflict.action else {
    return Vec::new();
  };
  assignment_li(ctx.plan_ref, set_li.clone())
    .map(|assignment_li| assignment_li.into_iter().map(|item| item.col_id).collect())
    .unwrap_or_default()
}
