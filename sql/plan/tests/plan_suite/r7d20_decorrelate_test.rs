//! r7d20: logical decorrelation rewrites for `ANY` / `ALL` subquery predicates.

use anydb_expr::{ExprNode, FuncId};
use anydb_plan::{
  Error, ExprTy, PlanId, PlanIr, PlanNode, Slot, SubqueryKind, SubqueryRef,
  opt::{OptimizerPipeline, decorrelate_subqueries},
};
use anydb_spi_type::SqlType;

fn build_quantified_plan(
  func: FuncId,
  op_code: i32,
  wrap_cast: bool,
) -> Result<(PlanIr, u32, anydb_expr::ExprId), Error> {
  let mut plan = PlanIr::new();
  let sub_root = plan.push_node(PlanNode::SingleRow)?;
  let main_scan = plan.push_node(PlanNode::SingleRow)?;
  let slot = plan.push_slot(Slot::Subquery(SubqueryRef {
    plan: sub_root,
    kind: SubqueryKind::Array,
    left_li: 0..0,
    elem_ty: SqlType::Int4,
  }))?;
  let left = plan.push_expr(
    ExprNode::Column(0),
    ExprTy {
      sql_type: SqlType::Int8,
      nullable: true,
    },
  )?;
  let param = plan.push_expr(
    ExprNode::Param(slot),
    ExprTy {
      sql_type: SqlType::Int4Array,
      nullable: true,
    },
  )?;
  let arr = if wrap_cast {
    plan.push_expr(
      ExprNode::Cast {
        arg: param,
        to: SqlType::Int8Array,
        type_mod: -1,
      },
      ExprTy {
        sql_type: SqlType::Int8Array,
        nullable: true,
      },
    )?
  } else {
    param
  };
  let code = plan.push_expr(
    ExprNode::Int4(op_code),
    ExprTy {
      sql_type: SqlType::Int4,
      nullable: false,
    },
  )?;
  let start = u32::try_from(plan.expr_arg_li.len()).map_err(|_| Error::Internal("arg overflow"))?;
  plan.expr_arg_li.extend([left, arr, code]);
  let end = u32::try_from(plan.expr_arg_li.len()).map_err(|_| Error::Internal("arg overflow"))?;
  let pred = plan.push_expr(
    ExprNode::FuncCall {
      id: func,
      arg_li: start..end,
    },
    ExprTy {
      sql_type: SqlType::Bool,
      nullable: true,
    },
  )?;
  let root = plan.push_node(PlanNode::Filter {
    input: main_scan,
    pred,
  })?;
  plan.root = root;
  Ok((plan, slot, pred))
}

#[test]
fn any_eq_and_all_ne_rewrite_to_in_and_not_in() -> Result<(), Error> {
  let (mut any_eq, slot, pred) = build_quantified_plan(FuncId::ArrayAnyOp, 0, false)?;
  assert!(OptimizerPipeline::decorrelate(&mut any_eq));
  assert!(!decorrelate_subqueries(&mut any_eq));
  assert!(matches!(
    any_eq.expr_node_li.get(pred.index()),
    Some(ExprNode::Param(s)) if *s == slot
  ));
  assert!(matches!(
    any_eq.slot_li.get(slot as usize),
    Some(Slot::Subquery(r)) if r.kind == SubqueryKind::In && r.left_li.len() == 1
  ));

  let (mut all_ne, slot, pred) = build_quantified_plan(FuncId::ArrayAllOp, 1, false)?;
  assert!(decorrelate_subqueries(&mut all_ne));
  assert!(!decorrelate_subqueries(&mut all_ne));
  assert!(matches!(
    all_ne.expr_node_li.get(pred.index()),
    Some(ExprNode::Not(_))
  ));
  assert!(matches!(
    all_ne.slot_li.get(slot as usize),
    Some(Slot::Subquery(r)) if r.kind == SubqueryKind::In && r.left_li.len() == 1
  ));
  Ok(())
}

#[test]
fn quantified_inequality_and_cast_rewrite_preserving_elem_ty() -> Result<(), Error> {
  let (mut gt_any, slot, pred) = build_quantified_plan(FuncId::ArrayAnyOp, 4, true)?;
  assert!(decorrelate_subqueries(&mut gt_any));
  assert!(matches!(
    gt_any.expr_node_li.get(pred.index()),
    Some(ExprNode::Param(s)) if *s == slot
  ));
  assert!(matches!(
    gt_any.slot_li.get(slot as usize),
    Some(Slot::Subquery(r))
      if r.kind == SubqueryKind::Quantified { op_code: 4, all: false }
        && r.elem_ty == SqlType::Int8
        && r.left_li.len() == 1
  ));

  let (mut le_all, slot, _) = build_quantified_plan(FuncId::ArrayAllOp, 3, false)?;
  assert!(decorrelate_subqueries(&mut le_all));
  assert!(matches!(
    le_all.slot_li.get(slot as usize),
    Some(Slot::Subquery(r))
      if r.kind == SubqueryKind::Quantified { op_code: 3, all: true }
        && r.elem_ty == SqlType::Int4
  ));
  Ok(())
}

#[test]
fn shared_array_slot_is_not_rewritten() -> Result<(), Error> {
  let (mut plan, slot, _) = build_quantified_plan(FuncId::ArrayAnyOp, 4, false)?;
  let _second_use = plan.push_expr(
    ExprNode::Param(slot),
    ExprTy {
      sql_type: SqlType::Int4Array,
      nullable: true,
    },
  )?;
  assert!(!decorrelate_subqueries(&mut plan));
  assert!(matches!(
    plan.slot_li.get(slot as usize),
    Some(Slot::Subquery(SubqueryRef {
      kind: SubqueryKind::Array,
      plan: PlanId(0),
      ..
    }))
  ));
  Ok(())
}
