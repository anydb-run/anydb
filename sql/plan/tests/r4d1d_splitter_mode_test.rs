//! Session `sql_mode` must reach the coprocessor pushdown decision.

use anydb_base::{SqlType, TableId, TierPolicy};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  Error, ExprTy, PlanIr, PlanNode, ScanNode,
  opt::{LocalExec, PushdownPlan, SplitterCtx, TiKvExec, TiKvPushdownSplitter},
};
use anydb_sql_dialect::{MariaDbDialect, MariaDbSqlMode, SessionMode};

fn expr(plan: &mut PlanIr, node: ExprNode, sql_type: SqlType) -> Result<ExprId, Error> {
  plan.push_expr(
    node,
    ExprTy {
      sql_type,
      nullable: true,
    },
  )
}

/// Builds `SELECT a || b FROM t` as one concatenation filter.
fn concat_filter_plan() -> Result<PlanIr, Error> {
  let mut plan = PlanIr::new();
  let left = expr(&mut plan, ExprNode::Column(0), SqlType::Text)?;
  let right = expr(&mut plan, ExprNode::Column(1), SqlType::Text)?;
  let filter = expr(
    &mut plan,
    ExprNode::Binary {
      op: BinaryOp::Concat,
      left,
      right,
    },
    SqlType::Bool,
  )?;
  let scan = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..2,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: Some(filter),
    tier_policy: TierPolicy::HOT_ONLY,
  })))?;
  Ok(plan.with_root(scan))
}

fn split_with(mode: SessionMode) -> Result<PushdownPlan, Error> {
  let plan = concat_filter_plan()?;
  let ctx = SplitterCtx {
    sql_mode: mode,
    ..SplitterCtx::default()
  };
  TiKvPushdownSplitter::<MariaDbDialect>::new(plan.as_ref(), ctx).split(plan.root())
}

#[test]
fn the_session_sql_mode_flips_concat_pushdown() {
  // Under the default mode `||` is logical `OR`, so TiKV concatenation is not
  // equivalent and the predicate stays on the coordinator.
  let local = split_with(SessionMode::default()).expect("default split");
  assert!(
    !local.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })),
    "default mode must not lower `||` into TiKV"
  );
  assert!(
    local.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })),
    "default mode keeps the filter local"
  );

  // A session that enables `PIPES_AS_CONCAT` makes TiKV concatenation exact.
  let pipes = SessionMode::from(MariaDbSqlMode::PIPES_AS_CONCAT);
  let pushed = split_with(pipes).expect("pipes split");
  assert!(
    pushed.has_exec(|exec| matches!(exec, TiKvExec::Selection { .. })),
    "PIPES_AS_CONCAT must lower `||` into TiKV"
  );
  assert!(
    !pushed.has_local(|local| matches!(local, LocalExec::LocalFilter { .. })),
    "PIPES_AS_CONCAT leaves no local filter behind"
  );
}
