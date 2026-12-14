//! `INSERT`, `UPDATE` and `DELETE` execution.
//!
//! Every statement binds through the shared `IrBinder<MariaDbDialect>`, then
//! runs the `anydb_exec` DML operators over `engine/store`. `AUTO_INCREMENT`
//! values are reserved from the shared bounded cache before the insert, so the
//! statement knows the first generated value it must report as
//! `LAST_INSERT_ID()`.

use core::{marker::PhantomData, mem::take};
use std::rc::Rc;

use anydb_autoid::{AutoIdKey, AutoIdKind};
use anydb_base::{ColId, OwnedDatum, SchemaId, SqlType, TableId};
use anydb_catalog::TableMeta;
use anydb_exec::{
  BoundScalar, ConflictActionSpec, ConflictSpec, DataRow, DeferredAutoId, DeleteCfg, DeleteExec,
  DmlHostSpi, Error as AnydbExecError, ExecContext, Handle, InsertCfg, InsertExec, PhysExec,
  Predicate, Result as ExecResult, ScalarExpr, SlotValue, UpdateCfg, UpdateExec, ValuesExec,
  collect_all_async, deferred_auto_id, encode_pk_handle_for_col_li, pk_col_li,
};
use anydb_expr::ExprId;
use anydb_kv::KvClient;
use anydb_mariadb_proto::RowsKind;
use anydb_plan::{
  BindContext, ConflictAction as PlanConflictAction, InsertNode, IrBinder, OnConflictPlan, PlanIr,
  PlanNode, RoleContext,
};
use anydb_sql_dialect::{MariaDbDialect, NoSysView};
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
  pub affected_row_cnt: u64,
  /// First generated `AUTO_INCREMENT` value, or zero when none was generated.
  pub last_insert_id: u64,
}

/// Executes one `INSERT`.
pub(crate) async fn run_insert<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  stmt: &InsertStmt,
) -> Result<DmlOutcome> {
  let plan = bind(ctx, &IrStmt::Insert(Box::new(stmt.clone())))?;
  let plan = Rc::new(plan);
  let Some(PlanNode::Insert(node)) = plan.node(plan.root()).cloned() else {
    return Err(Error::from(SqlErr::internal("insert plan is missing")));
  };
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
  let input_row_li = match node.source_plan {
    Some(root) => {
      let scans = super::select::read_scan_li(ctx, &plan).await?;
      let mut exec =
        super::select::compile_subtree(Rc::clone(&plan), root, scans, Rc::clone(ctx.txn))?;
      let mut exec_ctx = ExecContext::<MariaDbDialect, NoSysView, B>::new_in(ctx.budget);
      exec_ctx.abort = Some(ctx.abort.clone());
      collect_all_async(&mut exec, &mut exec_ctx)
        .await
        .map_err(|err| Error::from(SqlErr::internal(format!("insert source failed: {err}"))))?
    }
    None => eval_source_li(&plan, &node, ctx).await?,
  };
  let out_ty = input_type_li(&meta, &target);
  let cfg = InsertCfg {
    col_li: target,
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
  if let Some(auto_col) = auto_col
    && let Some(deferred) = deferred_of(ctx, &meta, &full, auto_col)?
  {
    exec = exec.with_auto_id(deferred);
  }
  let mut phys = PhysExec::Insert(Box::new(exec));
  pull(&mut phys, ctx).await?;
  let (inserted, updated, first_auto) = match &phys {
    PhysExec::Insert(exec) => (
      exec.inserted_cnt(),
      exec.updated_cnt(),
      exec.first_inserted_auto_id(),
    ),
    _ => (0, 0, None),
  };
  let affected = u64::try_from(inserted)
    .unwrap_or(u64::MAX)
    .saturating_add(u64::try_from(updated).unwrap_or(0).saturating_mul(2));
  Ok(DmlOutcome {
    affected_row_cnt: affected,
    last_insert_id: first_auto.map_or(0, |id| u64::try_from(id).unwrap_or(0)),
  })
}

/// Builds the deferred identity descriptor of one `AUTO_INCREMENT` column.
fn deferred_of<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  meta: &TableMeta,
  full: &[ColId],
  auto_col: ColId,
) -> Result<Option<DeferredAutoId<B>>> {
  let Some(column) = meta.column(auto_col) else {
    return Ok(None);
  };
  let Some(position) = full.iter().position(|col| *col == auto_col) else {
    return Ok(None);
  };
  let key = AutoIdKey::column(
    meta.tenant_id.get(),
    meta.db_id.get(),
    meta.table_id.get(),
    auto_col.get(),
  )
  .map_err(|err| Error::from(SqlErr::internal(format!("auto id key failed: {err}"))))?;
  Ok(Some(
    deferred_auto_id(
      ctx.engine.auto_id(),
      key,
      auto_kind(column.pg_type),
      position,
      true,
    )
    .with_sql_type(column.pg_type)
    .with_zero_auto(true),
  ))
}

/// Sequence width of one `AUTO_INCREMENT` column.
fn auto_kind(sql_type: SqlType) -> AutoIdKind {
  match sql_type {
    SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Uint1
    | SqlType::Uint2
    | SqlType::Uint4
    | SqlType::Year => AutoIdKind::Int4,
    _ => AutoIdKind::Int8,
  }
}

/// Executes one `UPDATE`.
pub(crate) async fn run_update<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  stmt: &UpdateStmt,
) -> Result<DmlOutcome> {
  let plan = bind(ctx, &IrStmt::Update(Box::new(stmt.clone())))?;
  let plan = Rc::new(plan);
  let Some(PlanNode::Update(node)) = plan.node(plan.root()).cloned() else {
    return Err(Error::from(SqlErr::internal("update plan is missing")));
  };
  let meta = table_meta(ctx.dir, node.table_id)?;
  let handle = handle_col(&meta)?;
  let store = TableStore::new(meta.clone(), handle)
    .map_err(|err| Error::from(SqlErr::internal(format!("table store failed: {err}"))))?;
  let projection = store.full_projection();
  let pk = pk_col_li(&meta).map_or_else(|| vec![handle], <[ColId]>::to_vec);
  let row_li = target_row_li(
    ctx,
    &stmt.table,
    stmt.where_clause.as_deref(),
    &meta,
    &projection,
  )
  .await?;
  let out_ty = input_type_li(&meta, &projection);
  let set_li = plan
    .assignment_li
    .get(node.assignment_li.start as usize..node.assignment_li.end as usize)
    .ok_or_else(|| Error::from(SqlErr::internal("assignment range is invalid")))?
    .iter()
    .filter_map(|assignment| {
      let position = projection
        .iter()
        .position(|col| *col == assignment.col_id)?;
      Some((position, bound_scalar(&plan, assignment.value)))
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
  let mut phys = PhysExec::Update(Box::new(exec));
  pull(&mut phys, ctx).await?;
  let exec = match phys {
    PhysExec::Update(exec) => exec,
    _ => return Err(Error::from(SqlErr::internal("update operator is missing"))),
  };
  Ok(DmlOutcome {
    affected_row_cnt: u64::try_from(exec.affected_cnt()).unwrap_or(u64::MAX),
    last_insert_id: 0,
  })
}

/// Executes one `DELETE`.
pub(crate) async fn run_delete<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  stmt: &DeleteStmt,
) -> Result<DmlOutcome> {
  let plan = bind(ctx, &IrStmt::Delete(Box::new(stmt.clone())))?;
  let plan = Rc::new(plan);
  let Some(PlanNode::Delete(node)) = plan.node(plan.root()).cloned() else {
    return Err(Error::from(SqlErr::internal("delete plan is missing")));
  };
  let meta = table_meta(ctx.dir, node.table_id)?;
  let handle = handle_col(&meta)?;
  let store = TableStore::new(meta.clone(), handle)
    .map_err(|err| Error::from(SqlErr::internal(format!("table store failed: {err}"))))?;
  let projection = store.full_projection();
  let pk = pk_col_li(&meta).map_or_else(|| vec![handle], <[ColId]>::to_vec);
  let row_li = target_row_li(
    ctx,
    &stmt.table,
    stmt.where_clause.as_deref(),
    &meta,
    &projection,
  )
  .await?;
  let out_ty = input_type_li(&meta, &projection);
  let where_pred = node.filter.map(|expr| bound_predicate(&plan, expr));
  let cfg = DeleteCfg {
    projection,
    pk_col_li: pk,
    out_ty: Vec::new(),
    where_pred,
  };
  let input = Box::new(PhysExec::Values(ValuesExec::new(out_ty, row_li)));
  let mut phys = PhysExec::Delete(Box::new(DeleteExec::new(
    store,
    Rc::clone(ctx.txn),
    input,
    cfg,
  )));
  pull(&mut phys, ctx).await?;
  let exec = match phys {
    PhysExec::Delete(exec) => exec,
    _ => return Err(Error::from(SqlErr::internal("delete operator is missing"))),
  };
  Ok(DmlOutcome {
    affected_row_cnt: u64::try_from(exec.affected_cnt()).unwrap_or(u64::MAX),
    last_insert_id: 0,
  })
}

/// Plain-write host of the MariaDB data-modifying operators.
///
/// MariaDB tables carry no triggers, generated columns, partitions or foreign
/// keys through this executor, so every optional hook is an explicit no-op and
/// the two mandatory hooks mirror the shared plain-write contract.
struct MariaDmlHost<B: KvClient> {
  meta: TableMeta,
  _kv: PhantomData<B>,
}

impl<B: KvClient> MariaDmlHost<B> {
  const fn new(meta: TableMeta) -> Self {
    Self {
      meta,
      _kv: PhantomData,
    }
  }
}

impl<B: KvClient> DmlHostSpi<B> for MariaDmlHost<B> {
  fn validate_row(&self, projection: &[ColId], row: &[OwnedDatum]) -> ExecResult<()> {
    for (col, value) in projection.iter().zip(row) {
      let Some(column) = self.meta.column(*col) else {
        continue;
      };
      if !column.dropped && column.not_null && value.is_null() {
        return Err(AnydbExecError::Invalid(
          "null value in column violates not-null constraint",
        ));
      }
    }
    Ok(())
  }

  fn resolve_handle(
    &self,
    store: &TableStore,
    projection: &[ColId],
    row: &[OwnedDatum],
    pk_col_li: &[ColId],
  ) -> ExecResult<Handle> {
    let mut val_li = Vec::with_capacity(pk_col_li.len());
    for col in pk_col_li {
      let slot = projection
        .iter()
        .position(|item| item == col)
        .ok_or(AnydbExecError::Invalid(
          "primary key column is not projected",
        ))?;
      val_li.push(row.get(slot).ok_or(AnydbExecError::Invalid(
        "primary key column is missing from the row",
      ))?);
    }
    encode_pk_handle_for_col_li(store.meta(), pk_col_li, &val_li)
      .ok_or(AnydbExecError::Invalid("unsupported primary key type"))
  }

  fn coerce_value(
    &self,
    store: &TableStore,
    col_id: ColId,
    value: OwnedDatum,
  ) -> ExecResult<OwnedDatum> {
    match store.meta().column(col_id) {
      Some(column) => super::coerce::coerce_for_column(column, value),
      None => Ok(value),
    }
  }

  fn target_meta(&self) -> Option<&TableMeta> {
    Some(&self.meta)
  }
}

/// Pulls one DML operator to completion through the plain MariaDB host.
async fn pull<B: KvClient>(phys: &mut PhysExec<B>, ctx: &QueryCtx<'_, B>) -> Result<()> {
  let store = phys
    .store_handle()
    .ok_or_else(|| Error::from(SqlErr::internal("DML operator has no target store")))?;
  let mut host = MariaDmlHost::<B>::new(store.meta().clone());
  let mut exec_ctx = ExecContext::<MariaDbDialect, NoSysView, B>::new_in(ctx.budget);
  exec_ctx.abort = Some(ctx.abort.clone());
  while phys
    .next_chunk_with_host(&mut exec_ctx, &mut host)
    .await
    .map_err(|err| Error::from(dml_err(&err)))?
    .is_some()
  {}
  Ok(())
}

/// Binds one statement through the shared generic binder.
fn bind<B: KvClient>(ctx: &QueryCtx<'_, B>, stmt: &IrStmt) -> Result<PlanIr> {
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

/// Column types aligned with `projection`.
fn input_type_li(meta: &TableMeta, projection: &[ColId]) -> Vec<SqlType> {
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
async fn eval_source_li<B: KvClient>(
  plan: &Rc<PlanIr>,
  node: &InsertNode,
  ctx: &QueryCtx<'_, B>,
) -> Result<Vec<DataRow>> {
  let expr_li = plan
    .expr_ref_li
    .get(node.source_li.start as usize..node.source_li.end as usize)
    .ok_or_else(|| Error::from(SqlErr::internal("insert source range is invalid")))?;
  let mut exec_ctx = ExecContext::<MariaDbDialect, NoSysView>::new_in(ctx.budget);
  exec_ctx.abort = Some(ctx.abort.clone());
  let width = usize::try_from(node.row_len).unwrap_or(0).max(1);
  let mut out = Vec::new();
  let mut row = Vec::with_capacity(width);
  for expr in expr_li {
    let value = bound_scalar(plan, *expr)
      .eval_in(&[], &exec_ctx)
      .map_err(|err| Error::from(SqlErr::internal(format!("value evaluation failed: {err}"))))?;
    row.push(value);
    if row.len() == width {
      out.push(take(&mut row));
    }
  }
  Ok(out)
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
          Some((position, bound_scalar(plan, assignment.value)))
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
    skip_unchanged_update: true,
    allow_repeat_update: true,
  }
}

/// Builds one expression bound to a plan arena and an empty runtime slot set.
fn bound_scalar(plan: &Rc<PlanIr>, expr: ExprId) -> ScalarExpr {
  ScalarExpr::Bound(Box::new(BoundScalar {
    plan: Rc::clone(plan),
    expr,
    slot: Rc::new(SlotValue::default()),
  }))
}

/// Builds one bound predicate over a plan arena expression.
fn bound_predicate(plan: &Rc<PlanIr>, expr: ExprId) -> Predicate {
  Predicate::Bound(bound_scalar(plan, expr))
}

/// Materializes the rows one `UPDATE` or `DELETE` targets.
async fn target_row_li<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  table: &ObjectName,
  where_clause: Option<&IrExpr>,
  meta: &TableMeta,
  projection: &[ColId],
) -> Result<Vec<DataRow>> {
  let query = target_query(ctx, table, where_clause, meta, projection)?;
  let (_, _, row_li) = materialize(ctx, &IrStmt::Select(Box::new(query))).await?;
  Ok(row_li)
}

/// Builds the explicit-column `SELECT` over one target table.
///
/// The projection includes the hidden `_rowid` of a table declared without an
/// explicit primary key, so the executor can address each target row.
fn target_query<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  table: &ObjectName,
  where_clause: Option<&IrExpr>,
  meta: &TableMeta,
  projection: &[ColId],
) -> Result<QueryStmt> {
  if table.part_li.len() >= 2
    && let Some(qualifier) = table.part_li.get(table.part_li.len() - 2)
    && ctx
      .dir
      .database(ctx.tenant_id, qualifier.as_str())
      .is_none()
  {
    return Err(Error::from(SqlErr::new(
      1049,
      "42000",
      format!("Unknown database '{}'", qualifier.as_str()),
    )));
  }
  let item_li = projection
    .iter()
    .map(|col_id| {
      let column = meta.column(*col_id)?;
      Some(SelectItem {
        expr: IrExpr::Column {
          qualifier_li: Vec::new(),
          name: Ident::new(column.name.as_str()),
        },
        alias: None,
      })
    })
    .collect::<Option<Vec<_>>>()
    .ok_or_else(|| {
      let name = table.part_li.last().map_or("", |ident| ident.as_str());
      Error::from(SqlErr::new(
        1146,
        "42S02",
        format!("Table '{name}' doesn't exist"),
      ))
    })?;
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
fn dml_err(err: &AnydbExecError) -> SqlErr {
  match err {
    AnydbExecError::DuplicateKey => SqlErr::new(1062, "23000", "Duplicate entry for key"),
    AnydbExecError::Invalid(message) => SqlErr::new(1366, "HY000", *message),
    other => SqlErr::internal(format!("dml execution failed: {other}")),
  }
}

/// Applies one decoded replica row change through the same DML operators as a
/// client statement, so index and constraint maintenance stays identical.
///
/// `before` and `after` are full-table projection values aligned with
/// `store.full_projection()`. Absent or mismatched columns are reported instead
/// of being skipped.
pub(crate) async fn apply_replica_row<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  table: &ObjectName,
  kind: anydb_mariadb_proto::RowsKind,
  before: Option<&[OwnedDatum]>,
  after: &[OwnedDatum],
) -> Result<()> {
  let dir = ctx.dir;
  let db = ctx.db;
  let schema = SchemaId::new(db.db_id.get());
  let name = table.part_li.last().map_or("", |ident| ident.as_str());
  let snapshot = dir
    .table(schema, name)
    .ok_or_else(|| Error::from(SqlErr::new(1146, "42S02", "Table doesn't exist")))?;
  let meta = snapshot.meta.clone();
  let handle = handle_col(&meta)?;
  let store = TableStore::new(meta.clone(), handle)
    .map_err(|err| Error::from(SqlErr::internal(format!("table store failed: {err}"))))?;
  let full = store.full_projection();
  let pk = pk_col_li(&meta).map_or_else(|| vec![handle], <[ColId]>::to_vec);
  if after.len() != full.len() {
    return Err(Error::from(SqlErr::new(
      1136,
      "21S01",
      "replica row does not match the local table column count",
    )));
  }
  match kind {
    RowsKind::Write => {
      let cfg = InsertCfg {
        col_li: full.clone(),
        table_col_li: full.clone(),
        pk_col_li: pk,
        out_ty: Vec::new(),
        where_pred: None,
      };
      let ty_li = input_type_li(&meta, &full);
      let input = Box::new(PhysExec::Values(ValuesExec::new(
        ty_li,
        vec![after.to_vec()],
      )));
      let exec = InsertExec::new(store, Rc::clone(ctx.txn), input, cfg)
        .map_err(|err| Error::from(SqlErr::internal(format!("insert setup failed: {err}"))))?;
      let mut phys = PhysExec::Insert(Box::new(exec));
      pull(&mut phys, ctx).await
    }
    RowsKind::Delete => {
      let value_li = super::util::pk_value_li(&full, &pk, after)?;
      let ty_li = input_type_li(&meta, &pk);
      let cfg = DeleteCfg {
        projection: pk.clone(),
        pk_col_li: pk,
        out_ty: Vec::new(),
        where_pred: None,
      };
      let input = Box::new(PhysExec::Values(ValuesExec::new(ty_li, vec![value_li])));
      let exec = DeleteExec::new(store, Rc::clone(ctx.txn), input, cfg);
      let mut phys = PhysExec::Delete(Box::new(exec));
      pull(&mut phys, ctx).await
    }
    RowsKind::Update => {
      let before = before
        .ok_or_else(|| Error::from(SqlErr::internal("update row event has no before image")))?;
      if before.len() != full.len() {
        return Err(Error::from(SqlErr::new(
          1136,
          "21S01",
          "replica before image does not match the local table column count",
        )));
      }
      let set_li = before
        .iter()
        .zip(after)
        .enumerate()
        .filter_map(|(index, (old, new))| {
          (old != new).then_some((index, ScalarExpr::Const(new.clone())))
        })
        .collect::<Vec<_>>();
      let cfg = UpdateCfg::full(&store, Vec::new());
      let ty_li = input_type_li(&meta, &full);
      let input = Box::new(PhysExec::Values(ValuesExec::new(
        ty_li,
        vec![before.to_vec()],
      )));
      let exec = UpdateExec::new(store, Rc::clone(ctx.txn), input, cfg)
        .map_err(|err| Error::from(SqlErr::internal(format!("update setup failed: {err}"))))?
        .with_assignment_li(set_li);
      let mut phys = PhysExec::Update(Box::new(exec));
      pull(&mut phys, ctx).await
    }
  }
}
