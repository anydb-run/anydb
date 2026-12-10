//! `SELECT` execution: bind the shared IR, read base tables through
//! `engine/store`, and lower the plan with the shared vectorized executor.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{ColId, Error as BaseError, SqlType};
use anydb_catalog::TableMeta;
use anydb_exec::{
  Compiler, DataRow, Error as ExecError, ExecContext, NoSysViewProvider, PhysExec, ValuesExec,
  collect_all_async, pk_col_li,
};
use anydb_expr::Error as ExprError;
use anydb_kv::KvClient;
use anydb_mariadb_err::Error as MariaDbError;
use anydb_plan::{
  BindContext, CatalogView, IrBinder, PlanId, PlanIr, PlanNode, PlanRef, RoleContext,
};
use anydb_sql_dialect::{MariaDbDialect, SqlDialect};
use anydb_sql_ir::IrStmt;
use anydb_store::TableStore;

use crate::{
  engine::{SqlErr, TenantCatalog},
  error::{Error, Result},
  exec::{QueryCtx, util::plan_err},
  sysview::{self, MariaDbSysCatalog},
};

/// One base-table scan materialized before plan compilation.
type ScanRows = (PlanId, Vec<DataRow>, Vec<SqlType>);

/// Materializes one query plan into flat rows, output types and names.
pub(crate) async fn materialize<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  stmt: &IrStmt,
) -> Result<(Vec<String>, Vec<SqlType>, Vec<DataRow>)> {
  let view = TenantCatalog::new(ctx.dir, ctx.tenant_id);
  let bind_ctx =
    BindContext::<MariaDbDialect>::new(ctx.tenant_id, ctx.db.db_id, ctx.db.name.as_str(), ctx.user);
  let plan = IrBinder::<_, MariaDbDialect, MariaDbSysCatalog>::new(
    &view,
    bind_ctx,
    RoleContext::role(ctx.role_id),
  )
  .bind(stmt)
  .map_err(|err| Error::from(plan_err(&err)))?;
  let scan_li = read_scan_li(&view, ctx, &plan).await?;
  let plan_rc = Rc::new(plan);
  let name_li = plan_rc
    .output_li()
    .iter()
    .map(|col| {
      plan_rc
        .name_li
        .get(col.name_id as usize)
        .map_or_else(String::new, |name| name.as_str().to_owned())
    })
    .collect::<Vec<_>>();
  let out_ty = plan_rc
    .output_li()
    .iter()
    .map(|col| col.sql_type)
    .collect::<Vec<_>>();
  let mut exec = compile_plan(Rc::clone(&plan_rc), scan_li)?;
  let mut exec_ctx = ExecContext::<MariaDbDialect, NoSysViewProvider>::new_in(ctx.budget);
  exec_ctx.abort = Some(ctx.abort.clone());
  exec_ctx.tenant_id = ctx.tenant_id;
  exec_ctx.db_id = ctx.db.db_id;
  let row_li = collect_all_async(&mut exec, &mut exec_ctx)
    .await
    .map_err(|err| query_err(&err))?;
  Ok((name_li, out_ty, row_li))
}

/// Maps one executor failure onto its native MariaDB diagnostic.
fn query_err(err: &ExecError) -> Error {
  match err {
    ExecError::Base(base) => native_err(base),
    ExecError::Expr(expr) => native_err(&base_of_expr(expr)),
    ExecError::Canceled => native_err(&BaseError::Canceled),
    ExecError::Timeout(kind) => native_err(&BaseError::Timeout(*kind)),
    other => Error::from(SqlErr::internal(format!("query execution failed: {other}"))),
  }
}

/// Renders one shared failure through the MariaDB dialect policy.
fn native_err(err: &BaseError) -> Error {
  Error::from(MariaDbError::from(MariaDbDialect::map_error(err)))
}

/// Rewrites one expression failure as the shared engine failure it mirrors.
fn base_of_expr(err: &ExprError) -> BaseError {
  match err {
    ExprError::NumericOutOfRange(name) => BaseError::NumericOutOfRange(name),
    ExprError::DivisionByZero => BaseError::DivisionByZero,
    ExprError::NumericInvalid(name) => BaseError::NumericInvalid(name),
    ExprError::InvalidText { ty, .. } => BaseError::InvalidText(ty),
    _ => BaseError::Sql("invalid expression"),
  }
}

/// Compiles one bound plan with its base-table scans backed by literal rows.
fn compile_plan(plan: Rc<PlanIr>, scan_li: Vec<ScanRows>) -> Result<PhysExec> {
  let leaf = move |_plan: &PlanRef<'_>, id: PlanId| {
    let entry = scan_li.iter().find(|(node, ..)| *node == id);
    let Some((_, row_li, out_ty)) = entry else {
      return Ok(None);
    };
    Ok(Some(Box::new(PhysExec::Values(ValuesExec::new(
      out_ty.clone(),
      row_li.clone(),
    )))))
  };
  Compiler::<MariaDbDialect, NoSysViewProvider, _>::new_rc(plan, Rc::new(RefCell::new(leaf)))
    .build_root()
    .map_err(|err| Error::from(SqlErr::internal(format!("plan compile failed: {err}"))))
}

/// Reads every base-table scan of `plan` at one statement snapshot.
async fn read_scan_li<B: KvClient>(
  view: &TenantCatalog<'_>,
  ctx: &QueryCtx<'_, B>,
  plan: &PlanIr,
) -> Result<Vec<ScanRows>> {
  let mut out = Vec::new();
  for (idx, node) in plan.node_li.iter().enumerate() {
    if let PlanNode::SysViewScan(scan) = node {
      let plan_id = PlanId(u32::try_from(idx).unwrap_or(u32::MAX));
      let Some((out_ty, row_li)) = sysview::render_view_id(ctx, scan.view_id) else {
        return Err(Error::from(SqlErr::internal(
          "unknown virtual system relation",
        )));
      };
      out.push((plan_id, row_li, out_ty));
      continue;
    }
    let PlanNode::Scan(scan) = node else {
      continue;
    };
    let Some(snapshot) = view.table_by_id(scan.table_id) else {
      return Err(Error::from(SqlErr::new(
        1146,
        "42S02",
        format!("Table '{}' doesn't exist", scan.table_id.get()),
      )));
    };
    let meta = snapshot.meta.clone();
    let projection = plan
      .col_ref_li
      .get(scan.col_li.start as usize..scan.col_li.end as usize)
      .ok_or_else(|| Error::from(SqlErr::internal("scan column range is invalid")))?
      .to_vec();
    let out_ty = projection
      .iter()
      .map(|col_id| column_type(&meta, *col_id))
      .collect::<Vec<_>>();
    let handle = pk_col_li(&meta)
      .and_then(|col_li| col_li.first().copied())
      .or_else(|| meta.column_li.first().map(|column| column.col_id))
      .ok_or_else(|| Error::from(SqlErr::internal("scanned table has no columns")))?;
    let store = TableStore::new(meta, handle)
      .map_err(|err| Error::from(SqlErr::internal(format!("table store failed: {err}"))))?;
    let row_li = {
      let mut guard = ctx.txn.lock().await;
      store
        .scan_projected_row_li(&mut guard, (None, None), u32::MAX, &projection)
        .await
        .map_err(|err| Error::from(SqlErr::internal(format!("table scan failed: {err}"))))?
    };
    out.push((
      PlanId(u32::try_from(idx).unwrap_or(u32::MAX)),
      row_li,
      out_ty,
    ));
  }
  Ok(out)
}

/// Type of one stored column.
fn column_type(meta: &TableMeta, col_id: ColId) -> SqlType {
  meta
    .column(col_id)
    .map_or(SqlType::Unknown, |column| column.pg_type)
}
