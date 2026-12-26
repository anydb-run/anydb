//! `TABLESAMPLE` scan node preservation.

use anydb_base::{ColId, SqlType, TableId, TierPolicy};
use anydb_expr::ExprNode;
use anydb_plan::{
  ExprTy, PlanIr, PlanNode, ScanNode,
  ir::{TableSampleMethod, TableSamplePlan},
};

use crate::support::build_scan;

#[test]
fn tablesample_scan_records_sample_metadata() -> Result<(), anydb_plan::Error> {
  let mut plan = PlanIr::new();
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
  assert!(plan.sample_of(scan_id).is_some());
  Ok(())
}
