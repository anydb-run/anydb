//! r36b19: semi/anti/outer-semi joins must report their real output width
//! when attributing cross-table OR terms to leaf relations.

use std::error;

use anydb_base::{ColId, TableId};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_plan::{
  ExprTy, PlanId, PlanIr, PlanNode,
  ir::{JoinNode, ScanNode},
  opt::factor_or_predicates,
};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

type TestResult = Result<(), Box<dyn error::Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: true,
};

fn scan_table(plan: &mut PlanIr, table_id: u64, col_len: u32) -> Result<PlanId, TestError> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_len {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: Default::default(),
    order_li: Vec::new(),
  })))?)
}

type TestError = Box<dyn error::Error>;

fn slot_cmp_const(plan: &mut PlanIr, slot: u32, value: i64) -> Result<ExprId, TestError> {
  let lhs = plan.push_expr(ExprNode::Column(slot), INT8_TY)?;
  let rhs = plan.push_expr(ExprNode::Int8(value), INT8_TY)?;
  Ok(plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left: lhs,
      right: rhs,
    },
    BOOL_TY,
  )?)
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> Result<ExprId, TestError> {
  Ok(plan.push_expr(ExprNode::And(left, right), BOOL_TY)?)
}

fn or(plan: &mut PlanIr, left: ExprId, right: ExprId) -> Result<ExprId, TestError> {
  Ok(plan.push_expr(ExprNode::Or(left, right), BOOL_TY)?)
}

fn or_count(plan: &PlanIr, id: ExprId) -> usize {
  let Some(node) = plan.expr_ir().node(id) else {
    return 0;
  };
  match node {
    ExprNode::Or(left, right) => 1 + or_count(plan, *left) + or_count(plan, *right),
    ExprNode::And(left, right) => or_count(plan, *left) + or_count(plan, *right),
    _ => 0,
  }
}

fn root_join_on(plan: &PlanIr) -> Result<ExprId, TestError> {
  let Some(PlanNode::Join(join)) = plan.node(plan.root) else {
    return Err("root is not a join".into());
  };
  join.on.ok_or_else(|| "missing join predicate".into())
}

#[test]
fn semi_join_right_table_does_not_shift_upper_or_owners() -> TestResult {
  for kind in [JoinKind::Semi, JoinKind::AntiSemi] {
    let mut plan = PlanIr::new();
    let left = scan_table(&mut plan, 1, 2)?;
    let inner_right = scan_table(&mut plan, 2, 2)?;
    let semi = plan.push_node(PlanNode::Join(JoinNode {
      kind,
      left,
      right: inner_right,
      on: None,
    }))?;
    let c = scan_table(&mut plan, 3, 1)?;
    let d = scan_table(&mut plan, 4, 1)?;
    let right = plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Cross,
      left: c,
      right: d,
      on: None,
    }))?;
    let c_term_0 = slot_cmp_const(&mut plan, 2, 1)?;
    let d_term_0 = slot_cmp_const(&mut plan, 3, 1)?;
    let c_term_1 = slot_cmp_const(&mut plan, 2, 2)?;
    let d_term_1 = slot_cmp_const(&mut plan, 3, 2)?;
    let branch_0 = and(&mut plan, c_term_0, d_term_0)?;
    let branch_1 = and(&mut plan, c_term_1, d_term_1)?;
    let pred = or(&mut plan, branch_0, branch_1)?;
    let root = plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Inner,
      left: semi,
      right,
      on: Some(pred),
    }))?;
    plan.root = root;

    assert!(factor_or_predicates(&mut plan));
    let factored = root_join_on(&plan)?;
    assert_eq!(or_count(&plan, factored), 3);
    assert!(!factor_or_predicates(&mut plan));
  }
  Ok(())
}

#[test]
fn outer_semi_join_flag_slot_is_not_owned_by_right_table() -> TestResult {
  for kind in [JoinKind::LeftOuterSemi, JoinKind::AntiLeftOuterSemi] {
    let mut plan = PlanIr::new();
    let left = scan_table(&mut plan, 1, 1)?;
    let inner_right = scan_table(&mut plan, 2, 2)?;
    let semi = plan.push_node(PlanNode::Join(JoinNode {
      kind,
      left,
      right: inner_right,
      on: None,
    }))?;
    let c = scan_table(&mut plan, 3, 1)?;
    let a_term_0 = slot_cmp_const(&mut plan, 0, 1)?;
    let flag_term = slot_cmp_const(&mut plan, 1, 1)?;
    let a_term_1 = slot_cmp_const(&mut plan, 0, 3)?;
    let c_term = slot_cmp_const(&mut plan, 2, 2)?;
    let branch_0 = and(&mut plan, a_term_0, flag_term)?;
    let branch_1 = and(&mut plan, a_term_1, c_term)?;
    let pred = or(&mut plan, branch_0, branch_1)?;
    let root = plan.push_node(PlanNode::Join(JoinNode {
      kind: JoinKind::Inner,
      left: semi,
      right: c,
      on: Some(pred),
    }))?;
    plan.root = root;

    assert!(factor_or_predicates(&mut plan));
    let factored = root_join_on(&plan)?;
    assert_eq!(or_count(&plan, factored), 2);
    assert!(!factor_or_predicates(&mut plan));
  }
  Ok(())
}
