//! `SELECT` execution: bind the shared IR, read base tables through
//! `engine/store`, and lower the plan with the shared vectorized executor.
//!
//! Base tables stream through `TableScanExec`, virtual relations through a
//! bounded chunk source and stored views through an embedded sub-plan, so no
//! scan leaf is compiled from a fully materialized row vector.

use core::cell::RefCell;
use std::rc::Rc;

use anydb_base::{ColId, Error as BaseError, SqlType};
use anydb_catalog::TableMeta;
use anydb_exec::{
  ChunkRowsExec, Compiler, DataRow, Error as ExecError, ExecContext, NestedExec, PhysExec,
  Result as ExecResult, ScanExec, TableScanExec, collect_all_async, pk_col_li,
};
use anydb_expr::Error as ExprError;
use anydb_kv::KvClient;
use anydb_mariadb_err::Error as MariaDbError;
use anydb_plan::{BindContext, IrBinder, PlanId, PlanIr, PlanNode, PlanRef, RoleContext};
use anydb_sql_dialect::{MariaDbDialect, NoSysView, SqlDialect};
use anydb_sql_ir::{DdlAction, IrStmt};
use anydb_store::{SqlTxn, TableStore};
use hio::sync::Mutex;

use crate::{
  engine::{SqlErr, TenantCatalog},
  error::{Error, Result},
  exec::{QueryCtx, util::plan_err},
  sysview::{self, MariaDbSysCatalog, SysViewSource},
};

/// One base-table scan lowered into a streaming executor leaf.
pub(crate) struct ScanSpec {
  /// Physical table store of the leaf.
  store: TableStore,
  /// Projected column identifiers.
  projection: Vec<ColId>,
  /// Output types of the projected columns.
  out_ty: Vec<SqlType>,
}

/// One virtual relation lowered into a chunked executor leaf.
pub(crate) struct SysScanSpec {
  /// Bounded chunk source over the relation.
  source: SysViewSource,
  /// Output types of the relation columns.
  out_ty: Vec<SqlType>,
}

/// One stored-view leaf: its plan node, output types and compiled sub-plan.
type NestedLeaf<B> = (PlanId, Vec<SqlType>, PhysExec<B>);

/// Scans of one plan split into streaming leaves, chunk sources and embedded
/// stored-view sub-plans.
pub(crate) struct PlannedScans<B: KvClient> {
  /// Base-table leaves executed by the shared streaming scanner.
  streams: Vec<(PlanId, ScanSpec)>,
  /// Virtual-relation leaves rendered in bounded chunks.
  sys: Vec<(PlanId, SysScanSpec)>,
  /// Stored-view leaves compiled from the view body.
  nested: Vec<NestedLeaf<B>>,
}

/// Result of building one leaf executor.
type LeafBuild<B> = ExecResult<Option<Box<PhysExec<B>>>>;

/// Maximum nested view expansion depth.
const MAX_VIEW_DEPTH: usize = 16;

/// Materializes one query plan into flat rows, output types and names.
pub(crate) async fn materialize<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  stmt: &IrStmt,
) -> Result<(Vec<String>, Vec<SqlType>, Vec<DataRow>)> {
  materialize_depth(ctx, stmt, 0).await
}

/// Materializes one query plan, tracking nested view depth.
async fn materialize_depth<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  stmt: &IrStmt,
  depth: usize,
) -> Result<(Vec<String>, Vec<SqlType>, Vec<DataRow>)> {
  let (plan_rc, out_ty, mut exec) = build_exec(ctx, stmt, depth).await?;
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
  let mut exec_ctx = ExecContext::<MariaDbDialect, NoSysView, B>::new_in(ctx.budget);
  exec_ctx.abort = Some(ctx.abort.clone());
  exec_ctx.tenant_id = ctx.tenant_id;
  exec_ctx.db_id = ctx.db.db_id;
  let row_li = collect_all_async(&mut exec, &mut exec_ctx)
    .await
    .map_err(|err| query_err(&err))?;
  Ok((name_li, out_ty, row_li))
}

/// Binds one statement and compiles its physical pipeline.
async fn build_exec<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  stmt: &IrStmt,
  depth: usize,
) -> Result<(Rc<PlanIr>, Vec<SqlType>, PhysExec<B>)> {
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
  let plan_rc = Rc::new(plan);
  let out_ty = plan_rc
    .output_li()
    .iter()
    .map(|col| col.sql_type)
    .collect::<Vec<_>>();
  let scans = read_scan_li_depth(ctx, &plan_rc, depth).await?;
  let exec = compile_plan(Rc::clone(&plan_rc), scans, Rc::clone(ctx.txn))?;
  Ok((plan_rc, out_ty, exec))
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
    ExprError::InvalidText(data) => BaseError::InvalidText(data.ty),
    _ => BaseError::Sql("invalid expression"),
  }
}

/// Compiles one bound plan with streaming, chunked and embedded leaves.
pub(crate) fn compile_plan<B: KvClient>(
  plan: Rc<PlanIr>,
  scans: PlannedScans<B>,
  txn: Rc<Mutex<SqlTxn<B>>>,
) -> Result<PhysExec<B>> {
  let PlannedScans {
    mut streams,
    mut sys,
    mut nested,
  } = scans;
  let leaf = move |_plan: &PlanRef<'_>, id: PlanId| -> LeafBuild<B> {
    if let Some(pos) = streams.iter().position(|(node, _)| *node == id) {
      let (_, spec) = streams.swap_remove(pos);
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
        TableScanExec::new(spec.store, Rc::clone(&txn), spec.projection, spec.out_ty),
      ))))));
    }
    if let Some(pos) = sys.iter().position(|(node, _)| *node == id) {
      let (_, spec) = sys.swap_remove(pos);
      let source = Box::new(spec.source);
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
        ChunkRowsExec::new(spec.out_ty, source),
      ))))));
    }
    if let Some(pos) = nested.iter().position(|(node, ..)| *node == id) {
      let (_, out_ty, inner) = nested.swap_remove(pos);
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Nested(
        NestedExec::new(inner, out_ty),
      ))))));
    }
    Ok(None)
  };
  Compiler::<MariaDbDialect, NoSysView, _, B>::new_rc(plan, Rc::new(RefCell::new(leaf)))
    .build_root()
    .map_err(|err| Error::from(SqlErr::internal(format!("plan compile failed: {err}"))))
}

/// Compiles one subtree of `plan` with streaming and chunked leaves.
pub(crate) fn compile_subtree<B: KvClient>(
  plan: Rc<PlanIr>,
  root: PlanId,
  scans: PlannedScans<B>,
  txn: Rc<Mutex<SqlTxn<B>>>,
) -> Result<PhysExec<B>> {
  let PlannedScans {
    mut streams,
    mut sys,
    mut nested,
  } = scans;
  let leaf = move |_plan: &PlanRef<'_>, id: PlanId| -> LeafBuild<B> {
    if let Some(pos) = streams.iter().position(|(node, _)| *node == id) {
      let (_, spec) = streams.swap_remove(pos);
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Table(
        TableScanExec::new(spec.store, Rc::clone(&txn), spec.projection, spec.out_ty),
      ))))));
    }
    if let Some(pos) = sys.iter().position(|(node, _)| *node == id) {
      let (_, spec) = sys.swap_remove(pos);
      let source = Box::new(spec.source);
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Chunk(
        ChunkRowsExec::new(spec.out_ty, source),
      ))))));
    }
    if let Some(pos) = nested.iter().position(|(node, ..)| *node == id) {
      let (_, out_ty, inner) = nested.swap_remove(pos);
      return Ok(Some(Box::new(PhysExec::Scan(Box::new(ScanExec::Nested(
        NestedExec::new(inner, out_ty),
      ))))));
    }
    Ok(None)
  };
  Compiler::<MariaDbDialect, NoSysView, _, B>::new_rc(plan, Rc::new(RefCell::new(leaf)))
    .build_subtree(root)
    .map_err(|err| Error::from(SqlErr::internal(format!("plan compile failed: {err}"))))
}

/// Reads every scan of `plan` at one statement snapshot.
pub(crate) async fn read_scan_li<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  plan: &PlanIr,
) -> Result<PlannedScans<B>> {
  read_scan_li_depth(ctx, plan, 0).await
}

/// Reads every scan of `plan`, expanding nested views within `depth`.
async fn read_scan_li_depth<B: KvClient>(
  ctx: &QueryCtx<'_, B>,
  plan: &PlanIr,
  depth: usize,
) -> Result<PlannedScans<B>> {
  let mut streams = Vec::new();
  let mut sys = Vec::new();
  let mut nested = Vec::new();
  for (idx, node) in plan.node_li.iter().enumerate() {
    let plan_id = PlanId(u32::try_from(idx).unwrap_or(u32::MAX));
    if let PlanNode::SysViewScan(scan) = node {
      let Some(view) = anydb_mariadb_sysview::relation_by_id(scan.view_id) else {
        return Err(Error::from(SqlErr::internal(
          "unknown virtual system relation",
        )));
      };
      let out_ty = view.col_li.iter().map(|column| column.sql_type).collect();
      let (snapshot, session) = sysview::scan_inputs(ctx);
      let source = SysViewSource::new(snapshot, session, scan.view_id);
      sys.push((plan_id, SysScanSpec { source, out_ty }));
      continue;
    }
    if let PlanNode::ViewScan(scan) = node {
      if depth >= MAX_VIEW_DEPTH {
        return Err(Error::from(SqlErr::new(
          1146,
          "42S02",
          "View nesting exceeds the supported depth",
        )));
      }
      let Some(raw) = ctx
        .dir
        .view_by_id(scan.view_id)
        .map(|(_, raw)| raw.to_owned())
      else {
        return Err(Error::from(SqlErr::new(
          1146,
          "42S02",
          format!("View '{}' doesn't exist", scan.view_id),
        )));
      };
      let stmt_li = super::parse_statement(&raw)?;
      let Some(IrStmt::Ddl(ddl)) = stmt_li.into_iter().next() else {
        return Err(Error::from(SqlErr::internal("view definition is not DDL")));
      };
      let DdlAction::CreateView { def, .. } = ddl.action else {
        return Err(Error::from(SqlErr::internal(
          "view definition is not CREATE VIEW",
        )));
      };
      let query = IrStmt::Select(def.query);
      let (_, out_ty, inner) = Box::pin(build_exec(ctx, &query, depth.saturating_add(1))).await?;
      nested.push((plan_id, out_ty, inner));
      continue;
    }
    let PlanNode::Scan(scan) = node else {
      continue;
    };
    let Some(snapshot) = ctx.dir.table_by_id(scan.table_id) else {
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
    streams.push((
      plan_id,
      ScanSpec {
        store,
        projection,
        out_ty,
      },
    ));
  }
  Ok(PlannedScans {
    streams,
    sys,
    nested,
  })
}

/// Type of one stored column.
fn column_type(meta: &TableMeta, col_id: ColId) -> SqlType {
  meta
    .column(col_id)
    .map_or(SqlType::Unknown, |column| column.pg_type)
}
