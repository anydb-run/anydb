//! `TABLESAMPLE` keeps its scan local during pushdown splitting.

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::ExprNode;
use anydb_plan::{
  ExprTy, PlanIr, PlanNode, ScanNode,
  ir::{TableSampleMethod, TableSamplePlan},
  opt::{SplitterCtx, TiKvPushdownSplitter},
};
use anydb_sql_dialect::PgDialect;

use crate::support::build_scan;

#[test]
fn tablesample_scan_is_a_pushdown_barrier() -> Result<(), anydb_plan::Error> {
  let mut plan = PlanIr::new();
  // `build_scan` assigns column slots without the column-reference pool.
  for id in 1..=2 {
    plan.push_col_ref(ColId::new(id))?;
  }
  let scan_id = build_scan(&mut plan, 2, None)?;
  let rate = plan.push_expr(
    ExprNode::Int4(50),
    ExprTy {
      sql_type: SqlType::Int4,
      nullable: false,
    },
  )?;
  plan.push_sample(
    scan_id,
    TableSamplePlan {
      method: TableSampleMethod::Bernoulli,
      rate: Some(rate),
      repeatable: None,
    },
  );
  plan.root = scan_id;
  let pushdown =
    TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default()).split(scan_id)?;
  assert!(!pushdown.has_tikv());
  assert_eq!(pushdown.scan_plan_id, Some(scan_id));
  assert!(plan.sample_of(scan_id).is_some());
  Ok(())
}

#[test]
fn tablesample_scan_node_shape_unchanged() -> Result<(), anydb_plan::Error> {
  let mut plan = PlanIr::new();
  plan.push_col_ref(ColId::new(1))?;
  let scan_id = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 1,
    scope_id: None,
    col_li: 0..1,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })))?;
  plan.push_sample(
    scan_id,
    TableSamplePlan {
      method: TableSampleMethod::Regions,
      rate: None,
      repeatable: None,
    },
  );
  plan.root = scan_id;
  let split =
    TiKvPushdownSplitter::<PgDialect>::new(plan.as_ref(), SplitterCtx::default()).split(scan_id)?;
  assert!(split.exec_li.is_empty());
  assert!(plan.sample_of(scan_id).is_some());
  Ok(())
}
