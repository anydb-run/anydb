//! Regression tests for factoring deterministic conjuncts out of `OR`.

use std::error;

use anydb_base::{ColId, SqlType, TableId};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::{
  ExprTy, NoStatsCatalog, PlanId, PlanIr, PlanNode, Slot, StmtKind,
  ir::{BoundValue, JoinNode, ScanNode, SubqueryKind, SubqueryRef},
  opt::{OptimizerPipeline, factor_or_predicates},
};
use anydb_sql_ir::JoinKind;

type TestResult = Result<(), Box<dyn error::Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT4_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int4,
  nullable: true,
};
const INT8_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: true,
};
const TEXT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Text,
  nullable: true,
};
const CHAR_TY: ExprTy = ExprTy {
  sql_type: SqlType::Char,
  nullable: true,
};

fn scan(plan: &mut PlanIr, col_len: u32) -> Result<PlanId, Box<dyn error::Error>> {
  scan_table(plan, 1, col_len)
}

fn scan_table(
  plan: &mut PlanIr,
  table_id: u64,
  col_len: u32,
) -> Result<PlanId, Box<dyn error::Error>> {
  let start = u32::try_from(plan.col_ref_li.len())?;
  for idx in 1..=col_len {
    plan.push_col_ref(ColId::new(idx))?;
  }
  let end = u32::try_from(plan.col_ref_li.len())?;
  Ok(plan.push_node(PlanNode::Scan(Box::new(ScanNode {
    table_id: TableId::new(table_id),
    schema_sig: 1,
    scope_id: None,
    col_li: start..end,
    key_slot: Some(0),
    sys_col_li: Vec::new(),
    filter: None,
    tier_policy: Default::default(),
    order_li: Vec::new(),
  })))?)
}

fn col(plan: &mut PlanIr, slot: u32) -> Result<ExprId, Box<dyn error::Error>> {
  col_ty(plan, slot, INT8_TY)
}

fn col_ty(plan: &mut PlanIr, slot: u32, ty: ExprTy) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Column(slot), ty)?)
}

fn cast(plan: &mut PlanIr, arg: ExprId, to: SqlType) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(
    ExprNode::Cast {
      arg,
      to,
      type_mod: -1,
    },
    ExprTy {
      sql_type: to,
      nullable: true,
    },
  )?)
}

fn text_literal(plan: &mut PlanIr, value: &str) -> Result<ExprId, Box<dyn error::Error>> {
  let slot = plan.push_slot(Slot::Literal(BoundValue::Text(String::from(value))))?;
  Ok(plan.push_expr(ExprNode::Param(slot), TEXT_TY)?)
}

fn not(plan: &mut PlanIr, arg: ExprId) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Not(arg), BOOL_TY)?)
}

fn binary(
  plan: &mut PlanIr,
  op: BinaryOp,
  left: ExprId,
  right: ExprId,
) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Binary { op, left, right }, BOOL_TY)?)
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::And(left, right), BOOL_TY)?)
}

fn or(plan: &mut PlanIr, left: ExprId, right: ExprId) -> Result<ExprId, Box<dyn error::Error>> {
  Ok(plan.push_expr(ExprNode::Or(left, right), BOOL_TY)?)
}

fn slot_eq_slot(plan: &mut PlanIr, left: u32, right: u32) -> Result<ExprId, Box<dyn error::Error>> {
  let l = col(plan, left)?;
  let r = col(plan, right)?;
  binary(plan, BinaryOp::Eq, l, r)
}

fn slot_cmp_const(
  plan: &mut PlanIr,
  op: BinaryOp,
  slot: u32,
  value: i64,
) -> Result<ExprId, Box<dyn error::Error>> {
  let l = col(plan, slot)?;
  let r = plan.push_expr(ExprNode::Int8(value), INT8_TY)?;
  binary(plan, op, l, r)
}

/// Counts column-to-column equalities in a boolean expression.
fn join_eq_cnt(plan: &PlanIr, id: ExprId) -> usize {
  let Some(node) = plan.expr_ir().node(id) else {
    return 0;
  };
  match node {
    ExprNode::Binary {
      op: BinaryOp::Eq,
      left,
      right,
    } if matches!(plan.expr_ir().node(*left), Some(ExprNode::Column(_)))
      && matches!(plan.expr_ir().node(*right), Some(ExprNode::Column(_))) =>
    {
      1
    }
    ExprNode::And(left, right) | ExprNode::Or(left, right) => {
      join_eq_cnt(plan, *left) + join_eq_cnt(plan, *right)
    }
    _ => 0,
  }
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

fn filter_pred(plan: &PlanIr) -> Result<ExprId, Box<dyn error::Error>> {
  let PlanNode::Filter { pred, .. } = plan.node(plan.root).ok_or("root is not a filter")? else {
    return Err("root is not a filter".into());
  };
  Ok(*pred)
}

fn visit_expr(plan: &PlanIr, root: ExprId, visit: &mut impl FnMut(ExprId, &ExprNode)) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr_ir().node(id) else {
      continue;
    };
    visit(id, node);
    match node {
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg);
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::IsDistinct { left, right, .. }
      | ExprNode::NullIf(left, right) => {
        stack.push(*left);
        stack.push(*right);
      }
      ExprNode::Case { when_li, default } => {
        for index in when_li.start as usize..when_li.end as usize {
          if let Some(&arg) = plan.expr_arg_li.get(index) {
            stack.push(arg);
          }
        }
        stack.push(*default);
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        for index in range.start as usize..range.end as usize {
          if let Some(&arg) = plan.expr_arg_li.get(index) {
            stack.push(arg);
          }
        }
      }
      _ => {}
    }
  }
}

fn expr_count(plan: &PlanIr, root: ExprId, pred: impl Fn(&ExprNode) -> bool) -> usize {
  let mut count = 0;
  visit_expr(plan, root, &mut |_, node| {
    if pred(node) {
      count += 1;
    }
  });
  count
}

fn text_literal_li(plan: &PlanIr, root: ExprId) -> Vec<String> {
  let mut out = Vec::new();
  visit_expr(plan, root, &mut |_, node| match node {
    ExprNode::Text(text) => out.push(String::from(*text)),
    ExprNode::Param(slot) => {
      if let Some(Slot::Literal(BoundValue::Text(text))) = plan.slot_li.get(*slot as usize) {
        out.push(text.clone());
      }
    }
    _ => {}
  });
  out
}

fn col_slot_li(plan: &PlanIr, root: ExprId) -> Vec<u32> {
  let mut out = Vec::new();
  visit_expr(plan, root, &mut |_, node| {
    if let ExprNode::Column(slot) = node {
      out.push(*slot);
    }
  });
  out.sort_unstable();
  out.dedup();
  out
}

fn cast_cmp_const(
  plan: &mut PlanIr,
  slot: u32,
  from: SqlType,
  to: SqlType,
  value: i64,
) -> Result<ExprId, Box<dyn error::Error>> {
  let arg = col_ty(
    plan,
    slot,
    ExprTy {
      sql_type: from,
      nullable: true,
    },
  )?;
  let left = cast(plan, arg, to)?;
  let right = plan.push_expr(ExprNode::Int8(value), INT8_TY)?;
  binary(plan, BinaryOp::Eq, left, right)
}

fn in_text_list(plan: &mut PlanIr, slot: u32) -> Result<ExprId, Box<dyn error::Error>> {
  let subject = col_ty(plan, slot, TEXT_TY)?;
  let item0 = text_literal(plan, "AIR")?;
  let item1 = text_literal(plan, "AIR REG")?;
  let eq0 = binary(plan, BinaryOp::Eq, subject, item0)?;
  let eq1 = binary(plan, BinaryOp::Eq, subject, item1)?;
  or(plan, eq0, eq1)
}

fn in_char_list(plan: &mut PlanIr, slot: u32) -> Result<ExprId, Box<dyn error::Error>> {
  let subject = col_ty(plan, slot, CHAR_TY)?;
  let item0 = text_literal(plan, "AIR")?;
  let item0 = cast(plan, item0, SqlType::Char)?;
  let item1 = text_literal(plan, "AIR REG")?;
  let item1 = cast(plan, item1, SqlType::Char)?;
  let eq0 = binary(plan, BinaryOp::Eq, subject, item0)?;
  let eq1 = binary(plan, BinaryOp::Eq, subject, item1)?;
  or(plan, eq0, eq1)
}

fn between_const(plan: &mut PlanIr, slot: u32) -> Result<ExprId, Box<dyn error::Error>> {
  let subject = col(plan, slot)?;
  let low = plan.push_expr(ExprNode::Int8(1), INT8_TY)?;
  let high = plan.push_expr(ExprNode::Int8(10), INT8_TY)?;
  let lower = binary(plan, BinaryOp::Ge, subject, low)?;
  let upper = binary(plan, BinaryOp::Le, subject, high)?;
  and(plan, lower, upper)
}

fn q19_branch(
  plan: &mut PlanIr,
  brand: &str,
  quantity: i64,
) -> Result<ExprId, Box<dyn error::Error>> {
  // `p_partkey` is int4 and `l_partkey` is int8, so the binder inserts a
  // widening cast on the part side of the join equality.
  let partkey = col_ty(plan, 5, INT4_TY)?;
  let partkey = cast(plan, partkey, SqlType::Int8)?;
  let linekey = col(plan, 0)?;
  let join_eq = binary(plan, BinaryOp::Eq, partkey, linekey)?;
  let shipinstruct = col_ty(plan, 1, CHAR_TY)?;
  let shipinstruct_lit = text_literal(plan, "DELIVER IN PERSON")?;
  let shipinstruct_lit = cast(plan, shipinstruct_lit, SqlType::Char)?;
  let shipinstruct = binary(plan, BinaryOp::Eq, shipinstruct, shipinstruct_lit)?;
  let shipmode = in_char_list(plan, 2)?;
  let price = col_ty(plan, 3, INT4_TY)?;
  let price = cast(plan, price, SqlType::Int8)?;
  let zero = plan.push_expr(ExprNode::Int8(0), INT8_TY)?;
  let price = binary(plan, BinaryOp::Gt, price, zero)?;
  let p_brand = col_ty(plan, 6, CHAR_TY)?;
  let p_brand_lit = text_literal(plan, brand)?;
  let p_brand_lit = cast(plan, p_brand_lit, SqlType::Char)?;
  let p_brand = binary(plan, BinaryOp::Eq, p_brand, p_brand_lit)?;
  let quantity_col = col_ty(plan, 4, INT4_TY)?;
  let quantity_col = cast(plan, quantity_col, SqlType::Int8)?;
  let quantity_lit = plan.push_expr(ExprNode::Int8(quantity), INT8_TY)?;
  let quantity = binary(plan, BinaryOp::Gt, quantity_col, quantity_lit)?;
  let branch = and(plan, join_eq, shipinstruct)?;
  let branch = and(plan, branch, shipmode)?;
  let branch = and(plan, branch, price)?;
  let branch = and(plan, branch, p_brand)?;
  and(plan, branch, quantity)
}

fn leaf_filters(plan: &PlanIr, table_id: u64) -> Vec<ExprId> {
  let mut out = Vec::new();
  for index in 0..plan.node_li.len() {
    let id = PlanId(index as u32);
    match plan.node(id) {
      Some(PlanNode::Filter { input, pred }) => {
        if let Some(PlanNode::Scan(scan)) = plan.node(*input)
          && scan.table_id.get() == table_id
        {
          out.push(*pred);
        }
      }
      Some(PlanNode::Scan(scan)) if scan.table_id.get() == table_id => {
        if let Some(pred) = scan.filter {
          out.push(pred);
        }
      }
      _ => {}
    }
  }
  out
}

#[test]
fn nested_or_factors_shared_join_equality_once() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let shared0 = slot_eq_slot(&mut plan, 0, 1)?;
  let shared1 = slot_eq_slot(&mut plan, 0, 1)?;
  let shared2 = slot_eq_slot(&mut plan, 0, 1)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 0, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
  let c = slot_cmp_const(&mut plan, BinaryOp::Ge, 0, 3)?;
  let ba = and(&mut plan, shared0, a)?;
  let bb = and(&mut plan, shared1, b)?;
  let bc = and(&mut plan, shared2, c)?;
  let left = or(&mut plan, ba, bb)?;
  let pred = or(&mut plan, left, bc)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;

  assert_eq!(join_eq_cnt(&plan, pred), 3);
  assert_eq!(or_count(&plan, pred), 2);

  assert!(OptimizerPipeline::factor_or(&mut plan));
  let factored = filter_pred(&plan)?;
  assert!(matches!(
    plan.expr_ir().node(factored),
    Some(ExprNode::And(_, _))
  ));
  assert_eq!(join_eq_cnt(&plan, factored), 1);
  assert!(!factor_or_predicates(&mut plan));
  Ok(())
}

#[test]
fn branch_that_is_only_the_shared_conjunct_collapses_the_or() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let shared = slot_eq_slot(&mut plan, 0, 1)?;
  let other = slot_cmp_const(&mut plan, BinaryOp::Gt, 0, 1)?;
  let branch = and(&mut plan, shared, other)?;
  let pred = or(&mut plan, branch, shared)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;

  assert!(factor_or_predicates(&mut plan));
  let factored = filter_pred(&plan)?;
  assert_eq!(or_count(&plan, factored), 0);
  assert_eq!(join_eq_cnt(&plan, factored), 1);
  Ok(())
}

#[test]
fn disjoint_or_branches_are_untouched() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 0, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
  let pred = or(&mut plan, a, b)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;
  let before = plan.expr_node_li.len();
  assert!(!factor_or_predicates(&mut plan));
  assert_eq!(plan.expr_node_li.len(), before);
  Ok(())
}

#[test]
fn implicit_cast_comparison_is_factored() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let shared0 = cast_cmp_const(&mut plan, 0, SqlType::Int4, SqlType::Int8, 5)?;
  let shared1 = cast_cmp_const(&mut plan, 0, SqlType::Int4, SqlType::Int8, 5)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
  let ba = and(&mut plan, shared0, a)?;
  let bb = and(&mut plan, shared1, b)?;
  let pred = or(&mut plan, ba, bb)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;

  assert_eq!(
    expr_count(&plan, pred, |node| matches!(node, ExprNode::Cast { .. })),
    2
  );
  assert!(factor_or_predicates(&mut plan));
  let factored = filter_pred(&plan)?;
  assert!(matches!(
    plan.expr_ir().node(factored),
    Some(ExprNode::And(_, _))
  ));
  assert_eq!(
    expr_count(&plan, factored, |node| matches!(
      node,
      ExprNode::Cast { .. }
    )),
    1
  );
  assert!(!factor_or_predicates(&mut plan));
  Ok(())
}

#[test]
fn in_list_or_tree_is_factored_by_literal_value() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let shared0 = in_text_list(&mut plan, 0)?;
  let shared1 = in_text_list(&mut plan, 0)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
  let ba = and(&mut plan, shared0, a)?;
  let bb = and(&mut plan, shared1, b)?;
  let pred = or(&mut plan, ba, bb)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;

  assert_eq!(or_count(&plan, pred), 3);
  assert!(factor_or_predicates(&mut plan));
  let factored = filter_pred(&plan)?;
  assert!(matches!(
    plan.expr_ir().node(factored),
    Some(ExprNode::And(_, _))
  ));
  assert_eq!(or_count(&plan, factored), 2);
  let text_li = text_literal_li(&plan, factored);
  assert_eq!(text_li.iter().filter(|text| *text == "AIR").count(), 1);
  assert_eq!(text_li.iter().filter(|text| *text == "AIR REG").count(), 1);
  Ok(())
}

#[test]
fn between_and_tree_is_factored() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let shared0 = between_const(&mut plan, 0)?;
  let shared1 = between_const(&mut plan, 0)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 2)?;
  let ba = and(&mut plan, shared0, a)?;
  let bb = and(&mut plan, shared1, b)?;
  let pred = or(&mut plan, ba, bb)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;

  let ge_count = |plan: &PlanIr, id| {
    expr_count(plan, id, |node| {
      matches!(
        node,
        ExprNode::Binary {
          op: BinaryOp::Ge,
          ..
        }
      )
    })
  };
  assert_eq!(ge_count(&plan, pred), 2);
  assert!(factor_or_predicates(&mut plan));
  let factored = filter_pred(&plan)?;
  assert!(matches!(
    plan.expr_ir().node(factored),
    Some(ExprNode::And(_, _))
  ));
  assert_eq!(ge_count(&plan, factored), 1);
  Ok(())
}

#[test]
fn deterministic_not_is_factored() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let inner0 = slot_cmp_const(&mut plan, BinaryOp::Eq, 0, 5)?;
  let inner1 = slot_cmp_const(&mut plan, BinaryOp::Eq, 0, 5)?;
  let shared0 = not(&mut plan, inner0)?;
  let shared1 = not(&mut plan, inner1)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
  let ba = and(&mut plan, shared0, a)?;
  let bb = and(&mut plan, shared1, b)?;
  let pred = or(&mut plan, ba, bb)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;

  assert_eq!(
    expr_count(&plan, pred, |node| matches!(node, ExprNode::Not(_))),
    2
  );
  assert!(factor_or_predicates(&mut plan));
  let factored = filter_pred(&plan)?;
  assert_eq!(
    expr_count(&plan, factored, |node| matches!(node, ExprNode::Not(_))),
    1
  );
  Ok(())
}

#[test]
fn mixed_cast_targets_are_not_merged() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let shared0 = cast_cmp_const(&mut plan, 0, SqlType::Int4, SqlType::Int8, 5)?;
  let shared1 = cast_cmp_const(&mut plan, 0, SqlType::Int4, SqlType::Numeric, 5)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
  let ba = and(&mut plan, shared0, a)?;
  let bb = and(&mut plan, shared1, b)?;
  let pred = or(&mut plan, ba, bb)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;
  let before = plan.expr_node_li.len();
  assert!(!factor_or_predicates(&mut plan));
  assert_eq!(plan.expr_node_li.len(), before);
  Ok(())
}

#[test]
fn volatile_function_predicate_is_not_factored() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let random0 = volatile_cmp(&mut plan)?;
  let random1 = volatile_cmp(&mut plan)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
  let ba = and(&mut plan, random0, a)?;
  let bb = and(&mut plan, random1, b)?;
  let pred = or(&mut plan, ba, bb)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;
  let before = plan.expr_node_li.len();
  assert!(!factor_or_predicates(&mut plan));
  assert_eq!(plan.expr_node_li.len(), before);
  Ok(())
}

fn volatile_cmp(plan: &mut PlanIr) -> Result<ExprId, Box<dyn error::Error>> {
  let start = plan.mark_expr_arg();
  let arg_li = plan.expr_arg_range_tail(start)?;
  let call = plan.push_expr(
    ExprNode::FuncCall {
      id: FuncId::Random,
      arg_li,
    },
    INT8_TY,
  )?;
  let col = col(plan, 0)?;
  binary(plan, BinaryOp::Gt, call, col)
}

#[test]
fn subquery_and_throwing_predicates_are_not_factored() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let sub_slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: input,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;
  let sub_pred0 = plan.push_expr(ExprNode::Param(sub_slot), BOOL_TY)?;
  let sub_slot1 = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: input,
    kind: SubqueryKind::Scalar,
    left_li: 0..0,
    elem_ty: SqlType::Int8,
  }))?;
  let sub_pred1 = plan.push_expr(ExprNode::Param(sub_slot1), BOOL_TY)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
  let ba = and(&mut plan, sub_pred0, a)?;
  let bb = and(&mut plan, sub_pred1, b)?;
  let pred = or(&mut plan, ba, bb)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;
  let before = plan.expr_node_li.len();
  assert!(!factor_or_predicates(&mut plan));
  assert_eq!(plan.expr_node_li.len(), before);

  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let div0 = div_cmp(&mut plan)?;
  let div1 = div_cmp(&mut plan)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
  let ba = and(&mut plan, div0, a)?;
  let bb = and(&mut plan, div1, b)?;
  let pred = or(&mut plan, ba, bb)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;
  let before = plan.expr_node_li.len();
  assert!(!factor_or_predicates(&mut plan));
  assert_eq!(plan.expr_node_li.len(), before);
  Ok(())
}

fn div_cmp(plan: &mut PlanIr) -> Result<ExprId, Box<dyn error::Error>> {
  let col = col(plan, 0)?;
  let two = plan.push_expr(ExprNode::Int8(2), INT8_TY)?;
  let div = plan.push_expr(
    ExprNode::Binary {
      op: BinaryOp::Div,
      left: col,
      right: two,
    },
    INT8_TY,
  )?;
  let one = plan.push_expr(ExprNode::Int8(1), INT8_TY)?;
  binary(plan, BinaryOp::Gt, div, one)
}

#[test]
fn q19_shape_factors_common_predicates_onto_lineitem_leaf() -> TestResult {
  let mut plan = PlanIr::new();
  plan.stmt_kind = StmtKind::Select;
  let lineitem = scan_table(&mut plan, 1, 5)?;
  let part = scan_table(&mut plan, 2, 3)?;
  let branch0 = q19_branch(&mut plan, "Brand#31", 10)?;
  let branch1 = q19_branch(&mut plan, "Brand#32", 20)?;
  let branch2 = q19_branch(&mut plan, "Brand#33", 30)?;
  let pred = or(&mut plan, branch0, branch1)?;
  let pred = or(&mut plan, pred, branch2)?;
  let join = plan.push_node(PlanNode::Join(JoinNode {
    kind: JoinKind::Cross,
    left: lineitem,
    right: part,
    on: None,
  }))?;
  let root = plan.push_node(PlanNode::Filter { input: join, pred })?;
  plan.root = root;

  assert!(OptimizerPipeline::factor_or(&mut plan));
  let factored = filter_pred(&plan)?;
  let Some(ExprNode::And(common, rest)) = plan.expr_ir().node(factored) else {
    return Err("expected factored conjunction".into());
  };
  let (common, rest) = (*common, *rest);
  let common_text = text_literal_li(&plan, common);
  assert!(common_text.iter().any(|text| text == "DELIVER IN PERSON"));
  assert!(common_text.iter().any(|text| text == "AIR"));
  assert!(common_text.iter().any(|text| text == "AIR REG"));
  assert!(!common_text.iter().any(|text| text.starts_with("Brand#")));
  let common_slots = col_slot_li(&plan, common);
  assert!(common_slots.contains(&1));
  assert!(common_slots.contains(&2));
  assert!(common_slots.contains(&3));
  assert!(!common_slots.contains(&4));
  assert!(!common_slots.contains(&6));
  assert!(
    expr_count(&plan, common, |node| matches!(
      node,
      ExprNode::Cast {
        to: SqlType::Char,
        ..
      }
    )) >= 3
  );
  let rest_text = text_literal_li(&plan, rest);
  for brand in ["Brand#31", "Brand#32", "Brand#33"] {
    assert!(rest_text.iter().any(|text| text == brand));
  }
  let rest_slots = col_slot_li(&plan, rest);
  assert!(rest_slots.contains(&4));
  assert!(rest_slots.contains(&6));

  let _ = OptimizerPipeline::reorder_join(&mut plan, &NoStatsCatalog);
  let leaf_li = leaf_filters(&plan, 1);
  assert!(!leaf_li.is_empty(), "lineitem must receive a leaf filter");
  let leaf = leaf_li[0];
  let leaf_text = text_literal_li(&plan, leaf);
  assert!(leaf_text.iter().any(|text| text == "DELIVER IN PERSON"));
  assert!(leaf_text.iter().any(|text| text == "AIR"));
  assert!(leaf_text.iter().any(|text| text == "AIR REG"));
  assert!(!leaf_text.iter().any(|text| text.starts_with("Brand#")));
  let leaf_slots = col_slot_li(&plan, leaf);
  assert!(leaf_slots.contains(&1));
  assert!(leaf_slots.contains(&2));
  assert!(leaf_slots.contains(&3));
  // r20p6 extracts implied single-relation range disjunctions, so `l_quantity`
  // (slot 4) reaches the `lineitem` leaf while `part`'s slot 6 stays above.
  assert!(leaf_slots.contains(&4));
  assert!(!leaf_slots.contains(&6));
  Ok(())
}

#[test]
fn char_family_cast_is_factored_but_numeric_and_time_cast_are_not() -> TestResult {
  let mut plan = PlanIr::new();
  let input = scan(&mut plan, 2)?;
  let shared0 = cast_cmp_const(&mut plan, 0, SqlType::Varchar, SqlType::Bpchar, 5)?;
  let shared1 = cast_cmp_const(&mut plan, 0, SqlType::Varchar, SqlType::Bpchar, 5)?;
  let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 1)?;
  let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
  let ba = and(&mut plan, shared0, a)?;
  let bb = and(&mut plan, shared1, b)?;
  let pred = or(&mut plan, ba, bb)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;
  assert!(factor_or_predicates(&mut plan));
  let factored = filter_pred(&plan)?;
  assert_eq!(
    expr_count(&plan, factored, |node| matches!(
      node,
      ExprNode::Cast {
        to: SqlType::Bpchar,
        ..
      }
    )),
    1
  );

  for to in [SqlType::Int4, SqlType::Timestamp] {
    let mut plan = PlanIr::new();
    let input = scan(&mut plan, 2)?;
    let shared0 = cast_cmp_const(&mut plan, 0, SqlType::Text, to, 5)?;
    let shared1 = cast_cmp_const(&mut plan, 0, SqlType::Text, to, 5)?;
    let a = slot_cmp_const(&mut plan, BinaryOp::Gt, 1, 1)?;
    let b = slot_cmp_const(&mut plan, BinaryOp::Lt, 1, 2)?;
    let ba = and(&mut plan, shared0, a)?;
    let bb = and(&mut plan, shared1, b)?;
    let pred = or(&mut plan, ba, bb)?;
    let root = plan.push_node(PlanNode::Filter { input, pred })?;
    plan.root = root;
    let before = plan.expr_node_li.len();
    assert!(!factor_or_predicates(&mut plan));
    assert_eq!(plan.expr_node_li.len(), before);
  }
  Ok(())
}
