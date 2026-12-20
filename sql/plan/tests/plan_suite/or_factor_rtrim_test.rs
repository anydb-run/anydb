//! Regression tests for `rtrim` and function-call `OR` factoring.

use core::result::Result as StdResult;
use std::error;

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_plan::{
  ExprTy, PlanIr, PlanNode, Slot, ir::BoundValue, opt::factor_or_predicates,
};

type TestResult<T = ()> = StdResult<T, Box<dyn error::Error>>;

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};
const INT4_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int4,
  nullable: true,
};
const TEXT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Text,
  nullable: true,
};

fn col(plan: &mut PlanIr, slot: u32, ty: ExprTy) -> TestResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Column(slot), ty)?)
}

fn text_literal(plan: &mut PlanIr, value: &str) -> TestResult<ExprId> {
  let slot = plan.push_slot(Slot::Literal(BoundValue::Text(String::from(value))))?;
  Ok(plan.push_expr(ExprNode::Param(slot), TEXT_TY)?)
}

fn call(plan: &mut PlanIr, id: FuncId, arg_li: &[ExprId], ty: ExprTy) -> TestResult<ExprId> {
  let start = plan.mark_expr_arg();
  for &arg in arg_li {
    plan.push_expr_arg(arg)?;
  }
  let arg_li = plan.expr_arg_range_tail(start)?;
  Ok(plan.push_expr(ExprNode::FuncCall { id, arg_li }, ty)?)
}

fn rtrim(plan: &mut PlanIr, arg: ExprId) -> TestResult<ExprId> {
  call(plan, FuncId::Rtrim, &[arg], TEXT_TY)
}

fn binary(plan: &mut PlanIr, op: BinaryOp, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Binary { op, left, right }, BOOL_TY)?)
}

fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(ExprNode::And(left, right), BOOL_TY)?)
}

fn or(plan: &mut PlanIr, left: ExprId, right: ExprId) -> TestResult<ExprId> {
  Ok(plan.push_expr(ExprNode::Or(left, right), BOOL_TY)?)
}

fn rtrim_col_eq(plan: &mut PlanIr, slot: u32, value: &str) -> TestResult<ExprId> {
  let col = col(plan, slot, TEXT_TY)?;
  let col = rtrim(plan, col)?;
  let lit = text_literal(plan, value)?;
  binary(plan, BinaryOp::Eq, col, lit)
}

fn rtrim_in_air(plan: &mut PlanIr, slot: u32) -> TestResult<ExprId> {
  let air = rtrim_col_eq(plan, slot, "AIR")?;
  let air_reg = rtrim_col_eq(plan, slot, "AIR REG")?;
  or(plan, air, air_reg)
}

fn gt(plan: &mut PlanIr, slot: u32, value: i32) -> TestResult<ExprId> {
  let left = col(plan, slot, INT4_TY)?;
  let right = plan.push_expr(ExprNode::Int4(value), INT4_TY)?;
  binary(plan, BinaryOp::Gt, left, right)
}

fn cmp_lt(plan: &mut PlanIr, slot: u32, value: i32) -> TestResult<ExprId> {
  let left = col(plan, slot, INT4_TY)?;
  let right = plan.push_expr(ExprNode::Int4(value), INT4_TY)?;
  binary(plan, BinaryOp::Lt, left, right)
}

fn visit(plan: &PlanIr, root: ExprId, visit: &mut impl FnMut(&ExprNode)) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr_ir().node(id) else {
      continue;
    };
    visit(node);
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
      ExprNode::FuncCall { arg_li, .. } => {
        for index in arg_li.start as usize..arg_li.end as usize {
          if let Some(&arg) = plan.expr_arg_li.get(index) {
            stack.push(arg);
          }
        }
      }
      _ => {}
    }
  }
}

fn count(plan: &PlanIr, root: ExprId, pred: impl Fn(&ExprNode) -> bool) -> usize {
  let mut cnt = 0;
  visit(plan, root, &mut |node| {
    if pred(node) {
      cnt += 1;
    }
  });
  cnt
}

fn root_pred(plan: &PlanIr) -> TestResult<ExprId> {
  let PlanNode::Filter { pred, .. } = plan.node(plan.root).ok_or("root is not a filter")? else {
    return Err("root is not a filter".into());
  };
  Ok(*pred)
}

fn build_root(plan: &mut PlanIr, pred: ExprId) -> TestResult<()> {
  let input = plan.push_node(PlanNode::SingleRow)?;
  let root = plan.push_node(PlanNode::Filter { input, pred })?;
  plan.root = root;
  Ok(())
}

#[test]
fn untyped_literal_cast_bpchar_rtrim_is_factored() -> TestResult {
  const BPCHAR_TY: ExprTy = ExprTy {
    sql_type: SqlType::Bpchar,
    nullable: true,
  };
  const UNKNOWN_TY: ExprTy = ExprTy {
    sql_type: SqlType::Unknown,
    nullable: true,
  };
  let build = |plan: &mut PlanIr, value: &str| -> TestResult<ExprId> {
    let col = col(plan, 0, TEXT_TY)?;
    let col = rtrim(plan, col)?;
    let slot = plan.push_slot(Slot::Literal(BoundValue::Text(String::from(value))))?;
    let lit = plan.push_expr(ExprNode::Param(slot), UNKNOWN_TY)?;
    let lit = plan.push_expr(
      ExprNode::Cast {
        arg: lit,
        to: SqlType::Bpchar,
        type_mod: -1,
      },
      BPCHAR_TY,
    )?;
    let lit = rtrim(plan, lit)?;
    binary(plan, BinaryOp::Eq, col, lit)
  };
  let mut plan = PlanIr::new();
  let shared0 = build(&mut plan, "AIR")?;
  let shared1 = build(&mut plan, "AIR")?;
  let other0 = gt(&mut plan, 1, 1)?;
  let other1 = cmp_lt(&mut plan, 1, 2)?;
  let branch0 = and(&mut plan, shared0, other0)?;
  let branch1 = and(&mut plan, shared1, other1)?;
  let pred = or(&mut plan, branch0, branch1)?;
  build_root(&mut plan, pred)?;
  assert!(factor_or_predicates(&mut plan));
  let factored = root_pred(&plan)?;
  assert!(matches!(
    plan.expr_ir().node(factored),
    Some(ExprNode::And(..))
  ));
  Ok(())
}

#[test]
fn rtrim_wrapped_common_predicates_are_factored_by_literal_value() -> TestResult {
  let mut plan = PlanIr::new();
  let branch0 = {
    let air = rtrim_in_air(&mut plan, 0)?;
    let instruct = rtrim_col_eq(&mut plan, 1, "DELIVER IN PERSON")?;
    let other = gt(&mut plan, 2, 1)?;
    let shared = and(&mut plan, air, instruct)?;
    and(&mut plan, shared, other)?
  };
  let branch1 = {
    let air = rtrim_in_air(&mut plan, 0)?;
    let instruct = rtrim_col_eq(&mut plan, 1, "DELIVER IN PERSON")?;
    let other = cmp_lt(&mut plan, 2, 2)?;
    let shared = and(&mut plan, air, instruct)?;
    and(&mut plan, shared, other)?
  };
  let pred = or(&mut plan, branch0, branch1)?;
  build_root(&mut plan, pred)?;
  assert_eq!(
    count(&plan, pred, |node| matches!(
      node,
      ExprNode::FuncCall {
        id: FuncId::Rtrim,
        ..
      }
    )),
    6
  );

  assert!(factor_or_predicates(&mut plan));
  let factored = root_pred(&plan)?;
  let Some(ExprNode::And(common, rest)) = plan.expr_ir().node(factored) else {
    return Err("expected factored conjunction".into());
  };
  let (common, rest) = (*common, *rest);
  let rtrim_pred = |node: &ExprNode| {
    matches!(
      node,
      ExprNode::FuncCall {
        id: FuncId::Rtrim,
        ..
      }
    )
  };
  assert_eq!(count(&plan, common, rtrim_pred), 3);
  assert_eq!(count(&plan, rest, rtrim_pred), 0);
  assert_eq!(
    count(&plan, common, |node| matches!(
      node,
      ExprNode::Param(slot)
        if matches!(plan.slot_li.get(*slot as usize), Some(Slot::Literal(BoundValue::Text(text))) if text.as_str() == "AIR REG")
    )),
    1
  );
  assert!(!factor_or_predicates(&mut plan));
  Ok(())
}

#[test]
fn rtrim_predicates_with_different_literals_are_not_merged() -> TestResult {
  let mut plan = PlanIr::new();
  let shared0 = rtrim_col_eq(&mut plan, 0, "AIR")?;
  let shared1 = rtrim_col_eq(&mut plan, 0, "AIR REG")?;
  let other0 = gt(&mut plan, 1, 1)?;
  let other1 = cmp_lt(&mut plan, 1, 2)?;
  let branch0 = and(&mut plan, shared0, other0)?;
  let branch1 = and(&mut plan, shared1, other1)?;
  let pred = or(&mut plan, branch0, branch1)?;
  build_root(&mut plan, pred)?;
  let before = plan.expr_node_li.len();
  assert!(!factor_or_predicates(&mut plan));
  assert_eq!(plan.expr_node_li.len(), before);
  Ok(())
}

#[test]
fn volatile_throwing_and_system_functions_are_rejected() -> TestResult {
  for func in [
    FuncId::Random,
    FuncId::Sleep,
    FuncId::Notify,
    FuncId::RegexpReplace,
    FuncId::ExtFunc,
  ] {
    let mut plan = PlanIr::new();
    let lit0 = text_literal(&mut plan, "x")?;
    let lit1 = text_literal(&mut plan, "y")?;
    let call0 = call(&mut plan, func, &[lit0, lit1], BOOL_TY)?;
    let other0 = gt(&mut plan, 1, 1)?;
    let branch0 = and(&mut plan, call0, other0)?;
    let lit2 = text_literal(&mut plan, "x")?;
    let lit3 = text_literal(&mut plan, "y")?;
    let call1 = call(&mut plan, func, &[lit2, lit3], BOOL_TY)?;
    let other1 = cmp_lt(&mut plan, 1, 2)?;
    let branch1 = and(&mut plan, call1, other1)?;
    let pred = or(&mut plan, branch0, branch1)?;
    build_root(&mut plan, pred)?;
    let before = plan.expr_node_li.len();
    assert!(
      !factor_or_predicates(&mut plan),
      "{func} must not be factored"
    );
    assert_eq!(plan.expr_node_li.len(), before);
  }
  Ok(())
}
