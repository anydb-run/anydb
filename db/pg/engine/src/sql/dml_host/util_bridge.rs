//! Small bridges between the DML executor and the shared engine helpers.

use core::ops::Range;

use anydb_base::DatabaseId;
use anydb_exec::unnest_item_li;
use anydb_spi_kv::KvStore;
use anydb_spi_tenant::TenantPlaneSpi;

use super::*;
use crate::engine::{IncomingFk, OrgId};

/// Evaluates one expression, reserving distributed sequence values on demand.
pub(super) async fn eval_expr_with_refill<
  B: KvStore + Clone + 'static,
  P: TenantPlaneSpi + 'static,
>(
  engine: &EngineCtx<B, P>,
  sequence: &Rc<RefCell<SequenceState>>,
  budget: TimeoutBudget,
  mut eval_fn: impl FnMut() -> Result<OwnedDatum, AnyDbExecError>,
) -> Result<OwnedDatum, AnyDbExecError> {
  let _eval_guard = engine.eval_guard(sequence);
  loop {
    match eval_fn() {
      Ok(value) => break Ok(value),
      Err(AnyDbExecError::SequenceRefill) => {
        if let Err(err) = engine.refill_sequence_pending_for(sequence, budget).await {
          break Err(AnyDbExecError::SysView(Box::new(
            anydb_exec::SysViewError {
              sqlstate: "XX000",
              message: err.to_string().into(),
            },
          )));
        }
        // The retried expression replays the values already handed out, so
        // `nextval('s') + nextval('s')` consumes one fresh value per call.
        engine.reset_eval_cursor(sequence);
      }
      Err(err) => break Err(err),
    }
  }
}

/// Evaluates one `VALUES` source, expanding set-returning columns.
///
/// Scalar columns repeat across every expanded row while a set-returning
/// column spreads its elements and pads shorter columns with `NULL`.
pub(super) async fn value_row_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  ctx: &DmlExecCtx<'_, B, P>,
  source: (Range<u32>, u32),
) -> PgResult<Vec<DataRow>> {
  let bridge = ctx.bridge;
  let plan_ref = ctx.plan_ref;
  let (source_li, row_len) = source;
  let expr_li = expr_ref_li(plan_ref, source_li)?;
  let width = row_len.max(1) as usize;
  let mut row_li = Vec::with_capacity(expr_li.len() / width);
  let mut scratch = EvalScratch::new(plan_ref);
  let env = EvalEnv {
    host: ctx.sys_host.as_deref(),
    policy: dialect_policy::<PgDialect>(),
    now_micro: Some(bridge.stmt_now_micro),
    effect: Some(bridge.effect.as_ref()),
  };
  for chunk in expr_li.chunks(width) {
    let mut column_li: Vec<InsertColumn> = Vec::with_capacity(chunk.len());
    let mut has_srf = false;
    let mut row_cnt = 0usize;
    for expr in chunk {
      let srf = match plan_ref.expr.node(*expr) {
        Some(ExprNode::FuncCall {
          id: FuncId::Unnest,
          arg_li,
        }) => plan_ref
          .expr
          .arg_slice(arg_li.clone())
          .and_then(|slice| slice.first().copied()),
        Some(ExprNode::FuncCall {
          id: FuncId::JsonbArrayElements | FuncId::JsonbArrayElementsText,
          ..
        }) => Some(*expr),
        _ => None,
      };
      if let Some(inner) = srf {
        has_srf = true;
        let value = eval_expr_with_refill(bridge.engine, &bridge.sequence, bridge.budget, || {
          eval_expr_with_env(plan_ref, inner, &[], ctx.slot, &mut scratch, env)
        })
        .await
        .map_err(exec_diag)?;
        let item_li = unnest_item_li(value);
        row_cnt = row_cnt.max(item_li.len());
        column_li.push(InsertColumn::Spread(item_li));
        continue;
      }
      let value = eval_expr_with_refill(bridge.engine, &bridge.sequence, bridge.budget, || {
        eval_expr_with_env(plan_ref, *expr, &[], ctx.slot, &mut scratch, env)
      })
      .await
      .map_err(exec_diag)?;
      column_li.push(InsertColumn::Scalar(value));
    }
    // A `VALUES` row without a set-returning column produces exactly one row;
    // an empty or NULL SRF expansion produces none.
    if !has_srf {
      row_cnt = 1;
    }
    for index in 0..row_cnt {
      row_li.push(
        column_li
          .iter()
          .map(|column| match column {
            InsertColumn::Scalar(value) => value.clone(),
            InsertColumn::Spread(item_li) => {
              item_li.get(index).cloned().unwrap_or(OwnedDatum::Null)
            }
          })
          .collect(),
      );
    }
  }
  Ok(row_li)
}

/// One `VALUES` column: repeated for every expanded row, or spread across them.
enum InsertColumn {
  Scalar(OwnedDatum),
  Spread(Vec<OwnedDatum>),
}
pub(super) fn table_fk_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  table_id: TableId,
) -> Vec<ForeignKey> {
  engine
    .catalog
    .dir
    .borrow()
    .table_by_id(
      OrgId::new(auth.tenant_id.get()),
      DatabaseId::new(auth.db_id.get()),
      table_id,
    )
    .map(|table| table.fk_li.clone())
    .unwrap_or_default()
}

/// Collects every foreign key that references `parent` inside this database.
///
/// Uses the catalog directory's maintained reverse index (including
/// self-referencing foreign keys) so a parent `DELETE` or `UPDATE` never scans
/// the whole database.
pub(super) fn referencing_fk_li<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
  engine: &EngineCtx<B, P>,
  auth: &SessionIdentity,
  parent: &TableMeta,
) -> Vec<IncomingFk> {
  let dir = engine.catalog.dir.borrow();
  let org = OrgId::new(auth.tenant_id.get());
  let db = DatabaseId::new(auth.db_id.get());
  let mut out = Vec::new();
  for root in engine.tier2.partition_lineage(org, db, parent.table_id) {
    for (child, position) in dir.incoming_edges(org, db, root) {
      let fk = &child.fk_li[position];
      // The inherited edge is covered by its ancestor's leaf scan.
      if child.meta.foreign_key_li[position].parent_oid.is_some() {
        continue;
      }
      out.push(IncomingFk {
        child: child.meta.clone(),
        fk: fk.clone(),
        position,
      });
    }
  }
  out
}
