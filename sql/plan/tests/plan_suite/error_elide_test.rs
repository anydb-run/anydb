//! Error SQLSTATE mapping and residual-elision target validation.

use anydb_base::{SqlType, TableId, TierPolicy};
use anydb_expr::{ExprId, ExprNode};
use anydb_plan::{Error, ExprTy, PlanId, PlanIr, PlanNode, ScanNode, opt::elide_conjunct};
use anydb_sql_ir::Error as IrError;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

fn scan(plan: &mut PlanIr, filter: Option<ExprId>) {
  let _ = plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(1),
    schema_sig: 0,
    scope_id: None,
    col_li: 0..1,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter,
    tier_policy: TierPolicy::HOT_ONLY,
    order_li: Vec::new(),
  })));
}

#[test]
fn shared_ir_failures_use_their_specific_sqlstate() {
  assert_eq!(
    Error::Ir(Box::new(IrError::Unsupported("window frame".into()))).sqlstate(),
    "0A000"
  );
  assert_eq!(
    Error::Ir(Box::new(IrError::DepthLimitExceeded)).sqlstate(),
    "54001"
  );
  assert_eq!(
    Error::Ir(Box::new(IrError::InvalidIdent(String::from("x")))).sqlstate(),
    "42601"
  );
}

#[test]
fn elide_rejects_a_target_without_a_scan_predicate() {
  let mut plan = PlanIr::new();
  let input = plan.push_node(PlanNode::SingleRow).expect("single row");
  let pred = plan
    .push_expr(ExprNode::Bool(true), BOOL_TY)
    .expect("predicate");
  let project = plan
    .push_node(PlanNode::Project {
      input,
      item_li: 0..0,
    })
    .expect("project");
  assert!(matches!(
    elide_conjunct(&mut plan, project, &[pred]),
    Err(Error::InvalidPlan(_))
  ));
  assert!(matches!(
    elide_conjunct(&mut plan, PlanId(99), &[pred]),
    Err(Error::InvalidPlan(_))
  ));
}

#[test]
fn elide_without_a_filter_is_a_noop() {
  let mut plan = PlanIr::new();
  scan(&mut plan, None);
  assert_eq!(elide_conjunct(&mut plan, PlanId(0), &[]).expect("noop"), 0);
}
