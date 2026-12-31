//! One bound expression per ALTER, one evaluation per original tuple.

use anydb_exec::{EvalScratch, SlotValue, eval_expr_with};
use anydb_expr::ExprId;
use anydb_pg_binder::Binder;
use anydb_plan::{PlanIr, TableSnapshot};
use anydb_spi_kv::KvStore;

use super::{
  column_has_dependents,
  depend::{dependent_view_message, dependent_view_name},
  volatility::column_bind_context,
};
use crate::sql::{ddl::prelude::*, exec_bridge::exec_diag};

pub(in super::super) struct UsingExpr {
  plan: PlanIr,
  root: ExprId,
  scratch: EvalScratch,
  slot: SlotValue,
}

impl UsingExpr {
  pub(in super::super) fn bind<B: KvStore + Clone + 'static, P: TenantPlaneSpi + 'static>(
    bridge: &BridgeCtx<'_, B, P>,
    table: &TableMeta,
    target: &ColumnMeta,
    arena: &AstArena<'_>,
    expr: ExprAstId,
  ) -> PgResult<Box<Self>> {
    let tier = &bridge.engine.tier2;
    if let Some(view_name) = dependent_view_name(bridge.engine, Some(bridge), table, target) {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        dependent_view_message(target, &view_name),
      ));
    }
    if column_has_dependents(table, target)?
      || target.is_identity(table.identity_col)
      || tier.is_partitioned(table.org_id, table.db_id, table.table_id)
      || tier
        .parent_of_child(table.org_id, table.db_id, table.table_id)
        .is_some()
    {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "ALTER COLUMN TYPE USING would require rebuilding dependent objects",
      ));
    }
    if target.enum_type_oid.is_some()
      || table
        .column_li
        .iter()
        .any(|col| !col.dropped && !col.state.is_public())
    {
      return Err(pg_error(
        SQLSTATE_FEATURE_NOT_SUPPORTED,
        "ALTER COLUMN TYPE USING cannot rewrite enums or a transitional table layout",
      ));
    }
    let catalog = bridge
      .catalog
      .as_deref()
      .ok_or_else(|| internal("missing rewrite catalog"))?;
    let (ctx, role) = column_bind_context(bridge);
    let (plan, root) = Binder::new(catalog, ctx, role)
      .bind_column_rewrite(
        arena,
        expr,
        &TableSnapshot::from_meta(table.clone()),
        target,
      )
      .map_err(|err| pg_error(err.sqlstate(), err.to_string()))?;
    Ok(Box::new(Self {
      scratch: EvalScratch::new(&plan.as_ref()),
      slot: SlotValue::default(),
      plan,
      root,
    }))
  }

  pub(super) fn eval(&mut self, row: &[OwnedDatum]) -> PgResult<OwnedDatum> {
    eval_expr_with(
      &self.plan.as_ref(),
      self.root,
      row,
      &self.slot,
      &mut self.scratch,
    )
    .map_err(exec_diag)
  }
}
