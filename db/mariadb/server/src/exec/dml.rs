//! `INSERT`, `UPDATE` and `DELETE` execution.
//!
//! Every statement binds through the shared `IrBinder<MariaDbDialect>`, then
//! runs the `anydb_exec` DML operators over `engine/store`. `AUTO_INCREMENT`
//! values are reserved from the shared bounded cache before the insert, so the
//! statement knows the first generated value it must report as
//! `LAST_INSERT_ID()`.

use core::mem::take;
use std::rc::Rc;

use anydb_autoid::{AutoIdKey, AutoIdKind};
use anydb_base::{ColId, OwnedDatum, SchemaId, SqlType, TableId, now_ms};
use anydb_catalog::{DatabaseMeta, TableMeta};
use anydb_exec::{
  AutoIdCache, ConflictActionSpec, ConflictSpec, DataRow, DeleteCfg, DeleteExec, ExecContext,
  InsertCfg, InsertExec, NoSysViewProvider, PhysExec, Predicate, ScalarExpr, SlotValue, UpdateCfg,
  UpdateExec, ValuesExec, collect_all_async, pk_col_li,
};
use anydb_expr::ExprId;
use anydb_plan::{
  BindContext, ConflictAction as PlanConflictAction, InsertNode, IrBinder, OnConflictPlan, PlanIr,
  PlanNode, RoleContext,
};
use anydb_sql_dialect::MariaDbDialect;
use anydb_sql_ir::{
  DeleteStmt, FromItem, Ident, InsertStmt, IrExpr, IrStmt, ObjectName, QueryStmt, SelectCore,
  SelectItem, SetExpr, UpdateStmt,
};
use anydb_store::TableStore;

use crate::{
  engine::{Directory, SqlErr, TenantCatalog},
  error::{Error, Result},
  exec::{QueryCtx, select::materialize, util::plan_err},
};

/// Result of one data-modifying statement.
pub(crate) struct DmlOutcome {
  /// Rows the statement reported as affected.
  pub affected_rows: u64,
  /// First generated `AUTO_INCREMENT` value, or zero when none was generated.
  pub last_insert_id: u64,
}

/// Executes one `INSERT`.
pub(crate) async fn run_insert(ctx: &QueryCtx<'_>, stmt: &InsertStmt) -> Result<DmlOutcome> {
  let plan = bind(ctx, &IrStmt::Insert(Box::new(stmt.clone())))?;
  let plan = Rc::new(plan);
  let Some(PlanNode::Insert(node)) = plan.node(plan.root()).cloned() else {
    return Err(Error::from(SqlErr::internal("insert plan is missing")));
  };
  if node.source_plan.is_some() {
    return Err(Error::from(SqlErr::new(
      1235,
      "42000",
      "INSERT ... SELECT is not supported yet",
    )));
  }
  let meta = table_meta(ctx.dir, node.table_id)?;
  let handle = handle_col(&meta)?;
  let store = TableStore::new(meta.clone(), handle)
    .map_err(|err| Error::from(SqlErr::internal(format!("table store failed: {err}"))))?;
  let full = store.full_projection();
  let pk = pk_col_li(&meta).map_or_else(|| vec![handle], <[ColId]>::to_vec);
  let target = plan
    .col_ref_li
    .get(node.col_li.start as usize..node.col_li.end as usize)
    .ok_or_else(|| Error::from(SqlErr::internal("insert column range is invalid")))?
    .to_vec();
  let auto_col = ctx.dir.auto_col(node.table_id);
  let mut input_row_li = eval_source_li(&plan, &node, ctx).await?;
  let (col_li, first_auto) = apply_auto_id(
    ctx.engine.auto_id(),
    &meta,
    &target,
    auto_col,
    &mut input_row_li,
  )
  .await?;
  let out_ty = input_types(&meta, &col_li);
  let cfg = InsertCfg {
    col_li,
    table_col_li: full.clone(),
    pk_col_li: pk,
    out_ty: Vec::new(),
    where_pred: None,
  };
  let mut exec = InsertExec::new(
    store,
    Rc::clone(ctx.txn),
    Box::new(PhysExec::Values(ValuesExec::new(out_ty, input_row_li))),
    cfg,
  )
  .map_err(|err| Error::from(SqlErr::internal(format!("insert setup failed: {err}"))))?;
  if let Some(conflict) = node
    .on_conflict
    .as_ref()
    .map(|conflict| conflict_spec(&plan, &full, conflict))
  {
    exec = exec.with_conflict(conflict);
  }
  let mut phys = PhysExec::Insert(exec);
  pull(&mut phys, ctx).await?;
  let (inserted, updated) = match &phys {
    PhysExec::Insert(exec) => (exec.inserted_cnt(), exec.updated_cnt()),
    _ => (0, 0),
  };
  let affected = u64::try_from(inserted)
    .unwrap_or(u64::MAX)
    .saturating_add(u64::try_from(updated).unwrap_or(0).saturating_mul(2));
  Ok(DmlOutcome {
    affected_rows: affected,
    last_insert_id: first_auto,
  })
}

/// Executes one `UPDATE`.
pub(crate) async fn run_update(ctx: &QueryCtx<'_>, stmt: &UpdateStmt) -> Result<DmlOutcome> {
  let plan = bind(ctx, &IrStmt::Update(Box::new(stmt.clone())))?;
  let plan = Rc::new(plan);
  let Some(PlanNode::Update(node)) = plan.node(plan.root()).cloned() else {
    return Err(Error::from(SqlErr::internal("update plan is missing")));
  };
  let meta = table_meta(ctx.dir, node.table_id)?;
  let handle = handle_col(&meta)?;
  let store = TableStore::new(meta.clone(), handle)
    .map_err(|err| Error::from(SqlErr::internal(format!("table store failed: {err}"))))?;
  let projection = active_projection(&meta);
  let pk = pk_col_li(&meta).map_or_else(|| vec![handle], <[ColId]>::to_vec);
  let row_li = target_rows(ctx, &stmt.table, stmt.where_clause.as_deref()).await?;
  let out_ty = input_types(&meta, &projection);
  let set_li = plan
    .assignment_li
    .get(node.assignment_li.start as usize..node.assignment_li.end as usize)
    .ok_or_else(|| Error::from(SqlErr::internal("assignment range is invalid")))?
    .iter()
    .filter_map(|assignment| {
      let position = projection
        .iter()
        .position(|col| *col == assignment.col_id)?;
      Some((
        position,
        ScalarExpr::Bound {
          plan: Rc::clone(&plan),
          expr: assignment.value,
          slot: SlotValue::default(),
        },
      ))
    })
    .collect::<Vec<_>>();
  let where_pred = node.filter.map(|expr| bound_predicate(&plan, expr));
  let cfg = UpdateCfg {
    projection,
    pk_col_li: pk,
    out_ty: Vec::new(),
    where_pred,
  };
  let input = Box::new(PhysExec::Values(ValuesExec::new(out_ty, row_li)));
  let exec = UpdateExec::new(store, Rc::clone(ctx.txn), input, cfg)
    .map_err(|err| Error::from(SqlErr::internal(format!("update setup failed: {err}"))))?
    .with_assignment_li(set_li);
  let mut phys = PhysExec::Update(exec);
  pull(&mut phys, ctx).await?;
  let exec = match phys {
    PhysExec::Update(exec) => exec,
    _ => return Err(Error::from(SqlErr::internal("update operator is missing"))),
  };
  Ok(DmlOutcome {
    affected_rows: u64::try_from(exec.affected_cnt()).unwrap_or(u64::MAX),
    last_insert_id: 0,
  })
}

/// Executes one `DELETE`.
pub(crate) async fn run_delete(ctx: &QueryCtx<'_>, stmt: &DeleteStmt) -> Result<DmlOutcome> {
  let plan = bind(ctx, &IrStmt::Delete(Box::new(stmt.clone())))?;
  let plan = Rc::new(plan);
  let Some(PlanNode::Delete(node)) = plan.node(plan.root()).cloned() else {
    return Err(Error::from(SqlErr::internal("delete plan is missing")));
  };
  let meta = table_meta(ctx.dir, node.table_id)?;
  let handle = handle_col(&meta)?;
  let store = TableStore::new(meta.clone(), handle)
    .map_err(|err| Error::from(SqlErr::internal(format!("table store failed: {err}"))))?;
  let projection = active_projection(&meta);
  let pk = pk_col_li(&meta).map_or_else(|| vec![handle], <[ColId]>::to_vec);
  let row_li = target_rows(ctx, &stmt.table, stmt.where_clause.as_deref()).await?;
  let out_ty = input_types(&meta, &projection);
  let where_pred = node.filter.map(|expr| bound_predicate(&plan, expr));
  let cfg = DeleteCfg {
    projection,
    pk_col_li: pk,
    out_ty: Vec::new(),
    where_pred,
  };
  let input = Box::new(PhysExec::Values(ValuesExec::new(out_ty, row_li)));
  let mut phys = PhysExec::Delete(DeleteExec::new(store, Rc::clone(ctx.txn), input, cfg));
  pull(&mut phys, ctx).await?;
  let exec = match phys {
    PhysExec::Delete(exec) => exec,
    _ => return Err(Error::from(SqlErr::internal("delete operator is missing"))),
  };
  Ok(DmlOutcome {
    affected_rows: u64::try_from(exec.affected_cnt()).unwrap_or(u64::MAX),
    last_insert_id: 0,
  })
}

/// Pulls one DML operator to completion.
async fn pull(phys: &mut PhysExec, ctx: &QueryCtx<'_>) -> Result<()> {
  let mut exec_ctx = ExecContext::<MariaDbDialect, NoSysViewProvider>::new_in(ctx.budget);
  exec_ctx.abort = Some(ctx.abort.clone());
  collect_all_async(phys, &mut exec_ctx)
    .await
    .map_err(|err| Error::from(dml_err(&err)))
    .map(|_| ())
}

/// Binds one statement through the shared generic binder.
fn bind(ctx: &QueryCtx<'_>, stmt: &IrStmt) -> Result<PlanIr> {
  let view = TenantCatalog::new(ctx.dir, ctx.tenant_id);
  let bind_ctx =
    BindContext::<MariaDbDialect>::new(ctx.tenant_id, ctx.db.db_id, ctx.db.name.as_str(), ctx.user);
  IrBinder::<_, MariaDbDialect>::new(&view, bind_ctx, RoleContext::role(ctx.role_id))
    .bind(stmt)
    .map_err(|err| Error::from(plan_err(&err)))
}

/// Resolves one table descriptor of the directory.
fn table_meta(dir: &Directory, table_id: TableId) -> Result<TableMeta> {
  dir
    .table_by_id(table_id)
    .map(|snapshot| snapshot.meta.clone())
    .ok_or_else(|| {
      Error::from(SqlErr::new(
        1146,
        "42S02",
        format!("Table '{}' doesn't exist", table_id.get()),
      ))
    })
}

/// Handle column of one table.
fn handle_col(meta: &TableMeta) -> Result<ColId> {
  pk_col_li(meta)
    .and_then(|col_li| col_li.first().copied())
    .or_else(|| meta.column_li.first().map(|column| column.col_id))
    .ok_or_else(|| Error::from(SqlErr::internal("table has no columns")))
}

/// Public columns of one table in declaration order.
fn active_projection(meta: &TableMeta) -> Vec<ColId> {
  meta
    .column_li
    .iter()
    .filter(|column| !column.dropped && column.state.is_public())
    .map(|column| column.col_id)
    .collect()
}

/// Column types aligned with `projection`.
fn input_types(meta: &TableMeta, projection: &[ColId]) -> Vec<SqlType> {
  projection
    .iter()
    .map(|col_id| {
      meta
        .column(*col_id)
        .map_or(SqlType::Unknown, |column| column.pg_type)
    })
    .collect()
}

/// Evaluates the `VALUES` rows of one insert plan.
async fn eval_source_li(
  plan: &Rc<PlanIr>,
  node: &InsertNode,
  ctx: &QueryCtx<'_>,
) -> Result<Vec<DataRow>> {
  let expr_li = plan
    .expr_ref_li
    .get(node.source_li.start as usize..node.source_li.end as usize)
    .ok_or_else(|| Error::from(SqlErr::internal("insert source range is invalid")))?;
  let mut exec_ctx = ExecContext::<MariaDbDialect, NoSysViewProvider>::new_in(ctx.budget);
  exec_ctx.abort = Some(ctx.abort.clone());
  let width = usize::try_from(node.row_len).unwrap_or(0).max(1);
  let mut out = Vec::new();
  let mut row = Vec::with_capacity(width);
  for expr in expr_li {
    let value = ScalarExpr::Bound {
      plan: Rc::clone(plan),
      expr: *expr,
      slot: SlotValue::default(),
    }
    .eval_in(&[], &exec_ctx)
    .map_err(|err| Error::from(SqlErr::internal(format!("value evaluation failed: {err}"))))?;
    row.push(value);
    if row.len() == width {
      out.push(take(&mut row));
    }
  }
  Ok(out)
}

/// Reserves `AUTO_INCREMENT` values for every source row.
async fn apply_auto_id(
  cache: &AutoIdCache,
  meta: &TableMeta,
  target: &[ColId],
  auto_col: Option<ColId>,
  row_li: &mut [DataRow],
) -> Result<(Vec<ColId>, u64)> {
  let Some(auto_col) = auto_col else {
    return Ok((target.to_vec(), 0));
  };
  let Some(column) = meta.column(auto_col) else {
    return Ok((target.to_vec(), 0));
  };
  let kind = if column.pg_type == SqlType::Int4 {
    AutoIdKind::Int4
  } else {
    AutoIdKind::Int8
  };
  let key = AutoIdKey::column(
    meta.tenant_id.get(),
    meta.db_id.get(),
    meta.table_id.get(),
    auto_col.get(),
  )
  .map_err(|err| Error::from(SqlErr::internal(format!("auto id key failed: {err}"))))?;
  let supplied = target.iter().position(|col| *col == auto_col);
  let mut col_li = target.to_vec();
  if supplied.is_none() {
    col_li.push(auto_col);
  }
  let mut first = 0_u64;
  for row in row_li.iter_mut() {
    match supplied {
      Some(position) => {
        if row.get(position).is_some_and(OwnedDatum::is_null) {
          let value = alloc(cache, key, kind).await?;
          row[position] = OwnedDatum::Int8(value);
          if first == 0 {
            first = u64::try_from(value).unwrap_or(0);
          }
        } else if let Some(value) = row.get(position).and_then(int_of) {
          cache
            .rebase(key, kind, value, now_ms())
            .await
            .map_err(|err| {
              Error::from(SqlErr::internal(format!("auto id rebase failed: {err}")))
            })?;
        }
      }
      None => {
        let value = alloc(cache, key, kind).await?;
        row.push(OwnedDatum::Int8(value));
        if first == 0 {
          first = u64::try_from(value).unwrap_or(0);
        }
      }
    }
  }
  Ok((col_li, first))
}

/// Allocates one auto-increment value.
async fn alloc(cache: &AutoIdCache, key: AutoIdKey, kind: AutoIdKind) -> Result<i64> {
  cache
    .alloc_one(key, kind, now_ms())
    .await
    .map_err(|err| Error::from(SqlErr::internal(format!("auto id failed: {err}"))))
}

/// Reads the integer value of one datum.
fn int_of(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(item) => Some(i64::from(*item)),
    OwnedDatum::Int2(item) => Some(i64::from(*item)),
    OwnedDatum::Int4(item) => Some(i64::from(*item)),
    OwnedDatum::Int8(item) => Some(*item),
    OwnedDatum::Uint1(item) => Some(i64::from(*item)),
    OwnedDatum::Uint2(item) => Some(i64::from(*item)),
    OwnedDatum::Uint4(item) => Some(i64::from(*item)),
    OwnedDatum::Uint8(item) => i64::try_from(*item).ok(),
    _ => None,
  }
}

/// Builds the conflict action of one insert plan.
fn conflict_spec(plan: &Rc<PlanIr>, full: &[ColId], conflict: &OnConflictPlan) -> ConflictSpec {
  let action = match &conflict.action {
    PlanConflictAction::Nothing => ConflictActionSpec::Nothing,
    PlanConflictAction::Update {
      set_li,
      where_clause,
    } => {
      let set_li = plan
        .assignment_li
        .get(set_li.start as usize..set_li.end as usize)
        .unwrap_or(&[])
        .iter()
        .filter_map(|assignment| {
          let position = full.iter().position(|col| *col == assignment.col_id)?;
          Some((
            position,
            ScalarExpr::Bound {
              plan: Rc::clone(plan),
              expr: assignment.value,
              slot: SlotValue::default(),
            },
          ))
        })
        .collect::<Vec<_>>();
      let where_clause = where_clause.map(|expr| bound_predicate(plan, expr));
      ConflictActionSpec::Update {
        set_li,
        where_clause,
      }
    }
    PlanConflictAction::Select { .. } => ConflictActionSpec::Nothing,
  };
  ConflictSpec {
    action,
    using_filter: None,
    check: None,
  }
}

/// Builds one bound predicate over a plan arena expression.
fn bound_predicate(plan: &Rc<PlanIr>, expr: ExprId) -> Predicate {
  Predicate::Bound(ScalarExpr::Bound {
    plan: Rc::clone(plan),
    expr,
    slot: SlotValue::default(),
  })
}

/// Materializes the rows one `UPDATE` or `DELETE` targets.
async fn target_rows(
  ctx: &QueryCtx<'_>,
  table: &ObjectName,
  where_clause: Option<&IrExpr>,
) -> Result<Vec<DataRow>> {
  let query = target_query(ctx, table, where_clause)?;
  let (_, _, row_li) = materialize(ctx, &IrStmt::Select(Box::new(query))).await?;
  Ok(row_li)
}

/// Builds the explicit-column `SELECT` over one target table.
fn target_query(
  ctx: &QueryCtx<'_>,
  table: &ObjectName,
  where_clause: Option<&IrExpr>,
) -> Result<QueryStmt> {
  let name = table.part_li.last().map_or("", |ident| ident.as_str());
  let db: &DatabaseMeta = ctx.db;
  let schema_id = SchemaId::new(db.db_id.get());
  let snapshot = ctx.dir.table(schema_id, name).ok_or_else(|| {
    Error::from(SqlErr::new(
      1146,
      "42S02",
      format!("Table '{}.{name}' doesn't exist", db.name.as_str()),
    ))
  })?;
  let item_li = snapshot
    .active_col_li()
    .map(|column| SelectItem {
      expr: IrExpr::Column {
        qualifier_li: Vec::new(),
        name: Ident::new(column.name.as_str()),
      },
      alias: None,
    })
    .collect();
  Ok(QueryStmt {
    body: SetExpr::Select(Box::new(SelectCore {
      item_li,
      from_li: vec![FromItem::Table {
        name: table.clone(),
        alias: None,
      }],
      where_clause: where_clause.cloned().map(Box::new),
      ..SelectCore::default()
    })),
    ..QueryStmt::default()
  })
}

/// Maps one executor failure onto a native diagnostic.
fn dml_err(err: &anydb_exec::Error) -> SqlErr {
  match err {
    anydb_exec::Error::DuplicateKey => SqlErr::new(1062, "23000", "Duplicate entry for key"),
    anydb_exec::Error::Invalid(message) => SqlErr::new(1366, "HY000", *message),
    other => SqlErr::internal(format!("dml execution failed: {other}")),
  }
}
