//! Factoring deterministic conjuncts shared by every branch of an `OR`.
//!
//! Predicates such as `(a AND b) OR (a AND c)` are equivalent to
//! `a AND (b OR c)`. Pulling `a` out exposes join equalities that were buried
//! inside disjuncts, allowing predicate pushdown and join reordering to use
//! them for hash joins instead of falling back to a cross product.

use core::ops::Range;

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId, UnaryOp};

use crate::{
  Result,
  ir::{ExprTy, PlanId, PlanIr, PlanNode, PlanRef, Slot},
  opt::{
    keyrange::{is_lossless_widening_cast, is_text_cast_type},
    splitter::conjunct_li,
  },
};

const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

const MAX_EXPR_DEPTH: u32 = 128;

/// Factors common deterministic conjuncts out of disjunctions in every
/// predicate owned by the plan nodes. Returns whether any expression changed.
pub fn factor_or_predicates(plan: &mut PlanIr) -> bool {
  let mut changed = false;
  for index in 0..plan.node_li.len() {
    let node_id = PlanId(index as u32);
    let pred_opt = match plan.node(node_id) {
      Some(PlanNode::Filter { pred, .. }) => Some(*pred),
      Some(PlanNode::Scan(scan)) => scan.filter,
      Some(PlanNode::IndexScan(scan)) => scan.filter,
      Some(PlanNode::Join(join)) => join.on,
      Some(PlanNode::Aggregate(agg)) => agg.having,
      Some(PlanNode::Window(window)) => window.qualify,
      _ => None,
    };
    let Some(pred) = pred_opt else {
      continue;
    };
    let Ok(rewritten) = rewrite_expr(plan, pred, &mut changed) else {
      continue;
    };
    if rewritten == pred {
      continue;
    }
    match plan.node_mut(node_id) {
      Some(PlanNode::Filter { pred, .. }) => *pred = rewritten,
      Some(PlanNode::Scan(scan)) => scan.filter = Some(rewritten),
      Some(PlanNode::IndexScan(scan)) => scan.filter = Some(rewritten),
      Some(PlanNode::Join(join)) => join.on = Some(rewritten),
      Some(PlanNode::Aggregate(agg)) => agg.having = Some(rewritten),
      Some(PlanNode::Window(window)) => window.qualify = Some(rewritten),
      _ => {}
    }
  }
  changed
}

/// Rewrites a boolean predicate, descending through conjunctions and
/// factoring every disjunction with shared deterministic conjuncts.
fn rewrite_expr(plan: &mut PlanIr, id: ExprId, changed: &mut bool) -> Result<ExprId> {
  let Some(node) = plan.expr_ir().node(id).cloned() else {
    return Ok(id);
  };
  match node {
    ExprNode::And(left, right) => {
      let new_left = rewrite_expr(plan, left, changed)?;
      let new_right = rewrite_expr(plan, right, changed)?;
      if new_left == left && new_right == right {
        Ok(id)
      } else {
        *changed = true;
        plan.push_expr(ExprNode::And(new_left, new_right), BOOL_TY)
      }
    }
    ExprNode::Or(..) => {
      let (factored, did_change) = factor_or_tree(plan, id)?;
      if !did_change {
        return Ok(id);
      }
      *changed = true;
      rewrite_expr(plan, factored, changed)
    }
    _ => Ok(id),
  }
}

/// Flattens an `OR` tree, intersects its branch conjuncts, and rewrites the
/// shared part outside a smaller disjunction.
fn factor_or_tree(plan: &mut PlanIr, root: ExprId) -> Result<(ExprId, bool)> {
  let (common, remaining) = {
    let plan_ref = plan.as_ref();
    let branch_li = flatten_or(&plan_ref, root);
    if branch_li.len() < 2 {
      return Ok((root, false));
    }
    let conj_li: Vec<Vec<ExprId>> = branch_li
      .iter()
      .map(|&branch| conjunct_li(&plan_ref, branch))
      .collect();
    let first = &conj_li[0];
    let mut common = Vec::new();
    for &candidate in first {
      if !is_factor_candidate(&plan_ref, candidate)
        || common
          .iter()
          .any(|&existing| expr_equal(&plan_ref, existing, candidate, 0))
      {
        continue;
      }
      if conj_li[1..].iter().all(|branch| {
        branch
          .iter()
          .any(|&term| expr_equal(&plan_ref, candidate, term, 0))
      }) {
        common.push(candidate);
      }
    }
    if common.is_empty() {
      return Ok((root, false));
    }
    let remaining: Vec<Vec<ExprId>> = conj_li
      .iter()
      .map(|branch| {
        branch
          .iter()
          .copied()
          .filter(|&term| {
            !common
              .iter()
              .any(|&shared| expr_equal(&plan_ref, shared, term, 0))
          })
          .collect()
      })
      .collect();
    (common, remaining)
  };
  let Some(common_expr) = and_li(plan, &common)? else {
    return Ok((root, false));
  };
  if remaining.iter().any(Vec::is_empty) {
    return Ok((common_expr, true));
  }
  let mut rest_or = None;
  for branch in &remaining {
    let Some(branch_expr) = and_li(plan, branch)? else {
      continue;
    };
    rest_or = Some(match rest_or {
      None => branch_expr,
      Some(prev) => plan.push_expr(ExprNode::Or(prev, branch_expr), BOOL_TY)?,
    });
  }
  let Some(rest_or) = rest_or else {
    return Ok((common_expr, true));
  };
  let rewritten = plan.push_expr(ExprNode::And(common_expr, rest_or), BOOL_TY)?;
  Ok((rewritten, true))
}

fn flatten_or(plan: &PlanRef<'_>, root: ExprId) -> Vec<ExprId> {
  let mut out = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::Or(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
  out.reverse();
  out
}

fn and_li(plan: &mut PlanIr, li: &[ExprId]) -> Result<Option<ExprId>> {
  let [first, rest @ ..] = li else {
    return Ok(None);
  };
  let mut acc = *first;
  for &term in rest {
    acc = plan.push_expr(ExprNode::And(acc, term), BOOL_TY)?;
  }
  Ok(Some(acc))
}

/// Only deterministic, non-throwing, side-effect-free expression subtrees are
/// factored, so volatile calls, subqueries and error-prone expressions keep
/// their original evaluation positions.
fn is_factor_candidate(plan: &PlanRef<'_>, id: ExprId) -> bool {
  is_safe_expr(plan, id, 0)
}

fn is_safe_expr(plan: &PlanRef<'_>, id: ExprId, depth: u32) -> bool {
  if depth >= MAX_EXPR_DEPTH || plan.is_set_returning(id) {
    return false;
  }
  let Some(node) = plan.expr.node(id) else {
    return false;
  };
  let child_safe = |child| is_safe_expr(plan, child, depth + 1);
  match node {
    ExprNode::Null
    | ExprNode::Bool(_)
    | ExprNode::Int1(_)
    | ExprNode::Uint1(_)
    | ExprNode::Int2(_)
    | ExprNode::Uint2(_)
    | ExprNode::Int4(_)
    | ExprNode::Uint4(_)
    | ExprNode::Int8(_)
    | ExprNode::Uint8(_)
    | ExprNode::Int128(_)
    | ExprNode::Uint128(_)
    | ExprNode::Float4(_)
    | ExprNode::Float8(_)
    | ExprNode::Text(_)
    | ExprNode::Bytea(_)
    | ExprNode::Uuid(_)
    | ExprNode::Column(_) => true,
    ExprNode::Param(slot) => matches!(
      plan.slot_li.get(*slot as usize),
      Some(
        Slot::Literal(_)
          | Slot::Param(_)
          | Slot::OuterRef(_)
          | Slot::Aggregate(_)
          | Slot::Window(_)
      )
    ),
    ExprNode::Unary { op, arg } => {
      matches!(
        op,
        UnaryOp::Not
          | UnaryOp::IsNull
          | UnaryOp::IsNotNull
          | UnaryOp::IsTrue
          | UnaryOp::IsFalse
          | UnaryOp::IsUnknown
          | UnaryOp::BitNot
      ) && child_safe(*arg)
    }
    ExprNode::Binary { op, left, right } => {
      matches!(
        op,
        BinaryOp::Eq
          | BinaryOp::Ne
          | BinaryOp::Lt
          | BinaryOp::Le
          | BinaryOp::Gt
          | BinaryOp::Ge
          | BinaryOp::Like
          | BinaryOp::LikeInsensitive
          | BinaryOp::BitAnd
          | BinaryOp::BitOr
          | BinaryOp::BitXor
      ) && child_safe(*left)
        && child_safe(*right)
    }
    ExprNode::And(left, right) | ExprNode::Or(left, right) => {
      child_safe(*left) && child_safe(*right)
    }
    ExprNode::Not(arg) => child_safe(*arg),
    ExprNode::IsDistinct { left, right, .. } => child_safe(*left) && child_safe(*right),
    ExprNode::Cast { arg, to, type_mod } => {
      is_safe_cast(plan.expr_ty(*arg).sql_type, *to, *type_mod) && child_safe(*arg)
    }
    ExprNode::FuncCall { id, arg_li } => {
      is_safe_func(*id)
        && plan
          .expr
          .arg_slice(arg_li.clone())
          .is_some_and(|arg_li| arg_li.iter().all(|&arg| child_safe(arg)))
    }
    ExprNode::Case { .. }
    | ExprNode::Coalesce(_)
    | ExprNode::NullIf(..)
    | ExprNode::SqlUdf(_) => false,
  }
}

/// Explicit whitelist of deterministic, non-throwing, side-effect-free scalar
/// functions whose arguments are already safe to factor.
///
/// Volatile functions (`random`, `sleep`, `notify`, clock, uuid generators),
/// error-prone regexp/conversion functions, system functions and set-returning
/// expressions stay rejected so their evaluation positions never move.
const fn is_safe_func(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::Rtrim | FuncId::Ltrim | FuncId::Btrim | FuncId::Trim
  )
}

/// Structural equality over plan expressions. Column slots are compared by
/// position and parameter slots by identity; bound literal slots are compared
/// by value because the binder allocates a fresh slot per occurrence.
fn expr_equal(plan: &PlanRef<'_>, left: ExprId, right: ExprId, depth: u32) -> bool {
  if left == right {
    return true;
  }
  if depth >= MAX_EXPR_DEPTH {
    return false;
  }
  let (Some(ln), Some(rn)) = (plan.expr.node(left), plan.expr.node(right)) else {
    return false;
  };
  match (ln, rn) {
    (ExprNode::Unary { op: lo, arg: la }, ExprNode::Unary { op: ro, arg: ra }) => {
      lo == ro && expr_equal(plan, *la, *ra, depth + 1)
    }
    (
      ExprNode::Binary {
        op: lo,
        left: ll,
        right: lr,
      },
      ExprNode::Binary {
        op: ro,
        left: rl,
        right: rr,
      },
    ) => lo == ro && expr_equal(plan, *ll, *rl, depth + 1) && expr_equal(plan, *lr, *rr, depth + 1),
    (ExprNode::And(ll, lr), ExprNode::And(rl, rr))
    | (ExprNode::Or(ll, lr), ExprNode::Or(rl, rr)) => {
      expr_equal(plan, *ll, *rl, depth + 1) && expr_equal(plan, *lr, *rr, depth + 1)
    }
    (ExprNode::Not(la), ExprNode::Not(ra)) => expr_equal(plan, *la, *ra, depth + 1),
    (
      ExprNode::IsDistinct {
        left: ll,
        right: lr,
        negated: ln,
      },
      ExprNode::IsDistinct {
        left: rl,
        right: rr,
        negated: rn,
      },
    ) => ln == rn && expr_equal(plan, *ll, *rl, depth + 1) && expr_equal(plan, *lr, *rr, depth + 1),
    (
      ExprNode::Case {
        when_li: lw,
        default: ld,
      },
      ExprNode::Case {
        when_li: rw,
        default: rd,
      },
    ) => arg_equal(plan, lw, rw, depth + 1) && expr_equal(plan, *ld, *rd, depth + 1),
    (ExprNode::Coalesce(lr), ExprNode::Coalesce(rr)) => arg_equal(plan, lr, rr, depth + 1),
    (ExprNode::NullIf(ll, lr), ExprNode::NullIf(rl, rr)) => {
      expr_equal(plan, *ll, *rl, depth + 1) && expr_equal(plan, *lr, *rr, depth + 1)
    }
    (
      ExprNode::Cast {
        arg: la,
        to: lt,
        type_mod: lm,
      },
      ExprNode::Cast {
        arg: ra,
        to: rt,
        type_mod: rm,
      },
    ) => lm == rm && lt == rt && expr_equal(plan, *la, *ra, depth + 1),
    (ExprNode::Param(ls), ExprNode::Param(rs)) => param_equal(plan, *ls, *rs),
    (ExprNode::FuncCall { id: lf, arg_li: la }, ExprNode::FuncCall { id: rf, arg_li: ra }) => {
      lf == rf && arg_equal(plan, la, ra, depth + 1)
    }
    _ => ln == rn,
  }
}

fn arg_equal(plan: &PlanRef<'_>, left: &Range<u32>, right: &Range<u32>, depth: u32) -> bool {
  let (Some(la), Some(ra)) = (
    plan.expr.arg_slice(left.clone()),
    plan.expr.arg_slice(right.clone()),
  ) else {
    return left == right;
  };
  la.len() == ra.len()
    && la
      .iter()
      .zip(ra)
      .all(|(&l, &r)| expr_equal(plan, l, r, depth))
}

/// Compares parameter slots by identity, except bound literals that the binder
/// allocates afresh for every occurrence and that must match by value.
fn param_equal(plan: &PlanRef<'_>, left: u32, right: u32) -> bool {
  if left == right {
    return true;
  }
  matches!(
    (
      plan.slot_li.get(left as usize),
      plan.slot_li.get(right as usize)
    ),
    (Some(Slot::Literal(l)), Some(Slot::Literal(r))) if l == r
  )
}

/// Lossless widening casts and deterministic character-family conversions do
/// not raise runtime errors; numeric and temporal conversions may throw.
///
/// An untyped bound literal keeps `Unknown` as its expression type while the
/// binder wraps it in a character cast, so that conversion is safe as long as
/// the target is a character family type.
fn is_safe_cast(from: SqlType, to: SqlType, type_mod: i32) -> bool {
  type_mod < 0
    && (is_lossless_widening_cast(from, to, type_mod)
      || (is_text_cast_type(from) && is_text_cast_type(to))
      || (from == SqlType::Unknown && is_text_cast_type(to)))
}

#[cfg(test)]
mod tests {
  use std::error;

  use anydb_base::SqlType;
  use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};

  use super::*;
  use crate::ir::{BoundValue, PlanIr, PlanNode, Slot};

  type TestResult = std::result::Result<(), Box<dyn error::Error>>;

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

  fn col(plan: &mut PlanIr, slot: u32, ty: ExprTy) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    Ok(plan.push_expr(ExprNode::Column(slot), ty)?)
  }

  fn text_literal(plan: &mut PlanIr, value: &str) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    let slot = plan.push_slot(Slot::Literal(BoundValue::Text(String::from(value))))?;
    Ok(plan.push_expr(ExprNode::Param(slot), TEXT_TY)?)
  }

  fn call(
    plan: &mut PlanIr,
    id: FuncId,
    arg_li: &[ExprId],
    ty: ExprTy,
  ) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    let start = plan.mark_expr_arg();
    for &arg in arg_li {
      plan.push_expr_arg(arg)?;
    }
    let arg_li = plan.expr_arg_range_tail(start)?;
    Ok(plan.push_expr(ExprNode::FuncCall { id, arg_li }, ty)?)
  }

  fn rtrim(plan: &mut PlanIr, arg: ExprId) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    call(plan, FuncId::Rtrim, &[arg], TEXT_TY)
  }

  fn binary(
    plan: &mut PlanIr,
    op: BinaryOp,
    left: ExprId,
    right: ExprId,
  ) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    Ok(plan.push_expr(ExprNode::Binary { op, left, right }, BOOL_TY)?)
  }

  fn and(plan: &mut PlanIr, left: ExprId, right: ExprId) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    Ok(plan.push_expr(ExprNode::And(left, right), BOOL_TY)?)
  }

  fn or(plan: &mut PlanIr, left: ExprId, right: ExprId) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    Ok(plan.push_expr(ExprNode::Or(left, right), BOOL_TY)?)
  }

  fn rtrim_col_eq(
    plan: &mut PlanIr,
    slot: u32,
    value: &str,
  ) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    let col = col(plan, slot, TEXT_TY)?;
    let col = rtrim(plan, col)?;
    let lit = text_literal(plan, value)?;
    binary(plan, BinaryOp::Eq, col, lit)
  }

  fn rtrim_in_air(plan: &mut PlanIr, slot: u32) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    let air = rtrim_col_eq(plan, slot, "AIR")?;
    let air_reg = rtrim_col_eq(plan, slot, "AIR REG")?;
    or(plan, air, air_reg)
  }

  fn gt(plan: &mut PlanIr, slot: u32, value: i32) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    let left = col(plan, slot, INT4_TY)?;
    let right = plan.push_expr(ExprNode::Int4(value), INT4_TY)?;
    binary(plan, BinaryOp::Gt, left, right)
  }

  fn cmp_lt(plan: &mut PlanIr, slot: u32, value: i32) -> std::result::Result<ExprId, Box<dyn error::Error>> {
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
        ExprNode::Unary { arg, .. }
        | ExprNode::Cast { arg, .. }
        | ExprNode::Not(arg) => stack.push(*arg),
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

  fn root_pred(plan: &PlanIr) -> std::result::Result<ExprId, Box<dyn error::Error>> {
    let PlanNode::Filter { pred, .. } = plan.node(plan.root).ok_or("root is not a filter")? else {
      return Err("root is not a filter".into());
    };
    Ok(*pred)
  }

  fn build_root(plan: &mut PlanIr, pred: ExprId) -> std::result::Result<(), Box<dyn error::Error>> {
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
    let build = |plan: &mut PlanIr, value: &str| -> std::result::Result<ExprId, Box<dyn error::Error>> {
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
      assert!(!factor_or_predicates(&mut plan), "{func} must not be factored");
      assert_eq!(plan.expr_node_li.len(), before);
    }
    Ok(())
  }

}
