//! `ANALYZE` execution over table stores.

use super::{prelude::*, *};

/// Rows sampled per range by one embedded `ANALYZE`.
pub(super) const ANALYZE_SAMPLE_ROW_CNT: u64 = 10_000;

/// One relation selected by `ANALYZE`, with its resolved column list.
pub(crate) struct AnalyzeTarget {
  /// Relation descriptor.
  pub meta: TableMeta,
  /// Analyzed columns in table order.
  pub column_id_li: Vec<ColId>,
}

/// Collects statistics for every `ANALYZE` target and publishes them to
/// `SYS_STATS`.
///
/// A real cluster answers through the native `REQ_TYPE_ANALYZE` coprocessor
/// path; the mock backend and any cluster without an encoded plan fall back to
/// the same local sampling over the open transaction.
pub(crate) async fn execute_analyze(
  engine: &EngineCtx,
  txn: Rc<Mutex<SqlTxn>>,
  target_li: &[AnalyzeTarget],
  budget: TimeoutBudget,
  abort: &hio_sync::AbortToken,
) -> PgResult<()> {
  let backend = engine.try_kv_backend().map_err(store_diag)?;
  for target in target_li {
    let handle = handle_col(&target.meta);
    let store = TableStore::new(target.meta.clone(), handle).map_err(store_diag)?;
    let out_field_li = target
      .column_id_li
      .iter()
      .map(|col_id| {
        target
          .meta
          .column(*col_id)
          .map_or(SqlType::Unknown, |col| col.pg_type)
      })
      .collect();
    let plan = AnalyzePlan::column(
      target.meta.phys_table_id,
      target.column_id_li.clone(),
      handle,
      ANALYZE_SAMPLE_ROW_CNT,
      out_field_li,
    );
    let mut exec = PhysExec::Analyze(Box::new(
      AnalyzeExec::new(store, Rc::clone(&txn), plan).with_backend(backend.clone()),
    ));
    let mut exec_ctx =
      ExecContext::<PgDialect, PgSysViewProvider>::new_in(budget).with_abort(abort.clone());
    while exec
      .next_chunk(&mut exec_ctx)
      .await
      .map_err(exec_diag)?
      .is_some()
    {}
  }
  Ok(())
}

/// Enforces AST/plan-based executor privilege guard for billing views.
pub(super) fn check_billing_privilege(plan: &PlanIr, auth: &SessionIdentity) -> PgResult<()> {
  if auth.is_superuser || !matches!(auth.scope, RoleScope::DatabaseScoped) {
    return Ok(());
  }
  for node in PlanIr::as_ref(plan).node_li {
    if let PlanNode::SysViewScan(scan) = node
      && is_billing_view(scan.view_id)
    {
      return Err(pg_error(
        SQLSTATE_INSUFFICIENT_PRIVILEGE,
        "billing views require the billing reader privilege",
      ));
    }
  }
  Ok(())
}
