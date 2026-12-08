//! Failure mapping and plan synthesis helpers.

use super::*;

/// Maps one executor failure into a PL failure.
///
/// Both sequence refills (`SequenceRefill`) and contended advisory locks
/// (`AdvisoryLockWait`) stay distinct so async callers can reserve/wait and retry.
pub(crate) fn pl_host_error(err: anydb_exec::Error) -> PlError {
  match err {
    Error::SequenceRefill => PlError::SequenceRefill,
    Error::AdvisoryLockWait => PlError::raise("XXA01", "advisory lock wait"),
    other => PlError::raise("22000", other.to_string()),
  }
}

pub(crate) fn expr_has_ext_func(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::FuncCall {
        id: FuncId::ExtFunc,
        ..
      } => return true,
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
        stack.extend_from_slice(plan.expr.arg_slice(when_li.clone()).unwrap_or(&[]));
        stack.push(*default);
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        stack.extend_from_slice(plan.expr.arg_slice(range.clone()).unwrap_or(&[]));
      }
      _ => {}
    }
  }
  false
}

/// Whether `root` or any nested sub-expression reads a `Slot::Subquery`.
pub(crate) fn expr_has_subquery(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      continue;
    };
    match node {
      ExprNode::Param(slot) => {
        if matches!(plan.slot_li.get(*slot as usize), Some(Slot::Subquery(_))) {
          return true;
        }
      }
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
        stack.extend_from_slice(plan.expr.arg_slice(when_li.clone()).unwrap_or(&[]));
        stack.push(*default);
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        stack.extend_from_slice(plan.expr.arg_slice(range.clone()).unwrap_or(&[]));
      }
      _ => {}
    }
  }
  false
}

pub(crate) fn expr_ty_of(plan: &PlanRef<'_>, expr: ExprId) -> ExprTy {
  plan
    .expr_ty_li
    .get(expr.index())
    .copied()
    .unwrap_or(ExprTy {
      sql_type: SqlType::Unknown,
      nullable: true,
    })
}

pub(crate) fn eval_synth_plan(
  out_ty: ExprTy,
  param_val_li: Vec<OwnedDatum>,
  now_micro: Option<i64>,
  build_node: impl FnOnce(&mut PlanIr, &[ExprId]) -> ExprNode,
) -> PlResult<OwnedDatum> {
  let mut synth = PlanIr::new();
  let mut param_expr_li = Vec::with_capacity(param_val_li.len());
  for (idx, val) in param_val_li.iter().enumerate() {
    let sql_type = val.as_datum().sql_type().unwrap_or(SqlType::Unknown);
    let slot_idx = u32::try_from(idx).unwrap_or(0);
    let param_slot = synth
      .push_slot(Slot::Param(slot_idx))
      .map_err(|err| PlError::raise("XX000", err.to_string()))?;
    let expr = synth
      .push_expr(
        ExprNode::Param(param_slot),
        ExprTy {
          sql_type,
          nullable: val.is_null(),
        },
      )
      .map_err(|err| PlError::raise("XX000", err.to_string()))?;
    param_expr_li.push(expr);
  }
  let node = build_node(&mut synth, &param_expr_li);
  let root = synth
    .push_expr(node, out_ty)
    .map_err(|err| PlError::raise("XX000", err.to_string()))?;
  let synth_ref = PlanIr::as_ref(&synth);
  let slot = SlotValue {
    param_li: param_val_li,
    ..SlotValue::default()
  };
  eval_expr_at(&synth_ref, root, &[], &slot, now_micro).map_err(pl_host_error)
}

/// Evaluates one expression without a system host under `now_micro`.
pub(crate) fn eval_expr_at(
  plan: &PlanRef<'_>,
  expr: ExprId,
  row: &[OwnedDatum],
  slot: &SlotValue,
  now_micro: Option<i64>,
) -> Result<OwnedDatum, Error> {
  let mut env = EvalEnv::<NoSysViewProvider>::pg();
  env.now_micro = now_micro;
  eval_expr_env(plan, expr, row, slot, env)
}

/// Evaluates one predicate without a system host under `now_micro`.
pub(crate) fn predicate_holds_at(
  plan: &PlanRef<'_>,
  expr: ExprId,
  row: &[OwnedDatum],
  slot: &SlotValue,
  now_micro: Option<i64>,
) -> Result<bool, Error> {
  let mut env = EvalEnv::<NoSysViewProvider>::pg();
  env.now_micro = now_micro;
  predicate_holds_env(plan, expr, row, slot, env)
}
