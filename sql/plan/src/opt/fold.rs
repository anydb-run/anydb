//! Deterministic constant folding over bound plan expressions.
//!
//! The pass evaluates maximal side-effect-free, column-free expression
//! subtrees with the shared scalar kernel and writes the result back in place
//! as a typed plan literal. Keeping the original expression type and leaving
//! any throwing or volatile subtree untouched preserves NULL, three-valued
//! logic and error semantics. Date and timestamp midnight comparisons are
//! normalized so range pruning and scan filters can use a pure date predicate.

use anydb_base::{Datum, MICRO_PER_DAY, OwnedDatum};
use anydb_expr::{BinaryOp, EvalCtx, EvalPolicy, ExprId, ExprNode, FuncId, eval_row};
use anydb_spi_type::SqlType;

use crate::{
  Error, Result,
  ir::{BoundValue, ExprTy, PlanIr, PlanRef, Slot},
};

/// Folds deterministic constant expression subtrees in `plan` under the
/// strict PostgreSQL expression policy, propagating corrupt literal metadata.
pub fn try_fold_constants(plan: &mut PlanIr) -> Result<bool> {
  try_fold_constants_with_policy(plan, EvalPolicy::PG)
}

/// Folds deterministic constant expression subtrees under `policy`, propagating
/// corrupt literal metadata.
pub fn try_fold_constants_with_policy(plan: &mut PlanIr, policy: EvalPolicy) -> Result<bool> {
  if plan.expr_node_li.is_empty() {
    return Ok(false);
  }
  let mut changed = try_apply_folded(plan, policy)?;
  changed |= simplify_temporal_compare(plan);
  Ok(changed)
}

/// Folds deterministic constant expression subtrees in `plan` under the
/// strict PostgreSQL expression policy.
pub fn fold_constants(plan: &mut PlanIr) -> bool {
  fold_constants_with_policy(plan, EvalPolicy::PG)
}

/// Folds deterministic constant expression subtrees under `policy`.
///
/// Returns `true` when at least one expression node was replaced. The pass is
/// idempotent: a second call on the rewritten plan reports no change.
pub fn fold_constants_with_policy(plan: &mut PlanIr, policy: EvalPolicy) -> bool {
  matches!(try_fold_constants_with_policy(plan, policy), Ok(true))
}

/// One folded literal ready to be written back after evaluation finishes.
enum Folded {
  /// A primitive `ExprNode` literal.
  Node(ExprNode),
  /// A literal that lives in the plan slot pool.
  Bound(BoundValue),
}

/// Bind direct predicate operands on an execution-local copy. Leave projections
/// and parameters whose wire type differs from their storage type untouched.
pub fn specialize_params(plan: &mut PlanIr, params: &[OwnedDatum]) {
  if params.is_empty() {
    return;
  }
  for i in 0..plan.expr_node_li.len() {
    let ExprNode::Binary { op, left, right } = plan.expr_node_li[i] else {
      continue;
    };
    if !op.is_predicate() {
      continue;
    }
    for id in [left, right] {
      let node = &mut plan.expr_node_li[id.index()];
      let ExprNode::Param(slot) = *node else {
        continue;
      };
      let entry = &mut plan.slot_li[slot as usize];
      let Slot::Param(index) = *entry else { continue };
      let Some(value) = params.get(index as usize) else {
        continue;
      };
      let declared = plan.param_li[index as usize].sql_type;
      if declared != SqlType::Unknown && value.sql_type() != Some(declared) {
        continue;
      }
      match folded_of(value.as_datum()) {
        Some(Folded::Node(literal)) => *node = literal,
        Some(Folded::Bound(value)) => *entry = Slot::Literal(value),
        None => {}
      }
    }
  }
}

/// Evaluates every foldable node and applies the replacements in place,
/// rejecting corrupt literal bound values instead of coercing them to `NULL`.
fn try_apply_folded(plan: &mut PlanIr, policy: EvalPolicy) -> Result<bool> {
  let node_cnt = plan.expr_node_li.len();
  let foldable = foldable_li(plan);
  let mut owned_slot_li = Vec::with_capacity(plan.slot_li.len());
  for slot in &plan.slot_li {
    match slot {
      Slot::Literal(value) => {
        let datum = value
          .to_datum()
          .ok_or(Error::InvalidPlan("corrupt literal bound value"))?;
        owned_slot_li.push(datum);
      }
      _ => owned_slot_li.push(OwnedDatum::Null),
    }
  }
  let datum_slot_li: Vec<Datum<'_>> = owned_slot_li.iter().map(OwnedDatum::as_datum).collect();
  let mut replace_li: Vec<Option<Folded>> = (0..node_cnt).map(|_| None).collect();
  {
    let ir = plan.expr_ir();
    let ctx = EvalCtx::new(&[], &datum_slot_li).with_policy(policy);
    for (index, slot) in replace_li.iter_mut().enumerate() {
      if !foldable[index] || is_literal_leaf(&plan.expr_node_li[index]) {
        continue;
      }
      let Ok(value) = eval_row(&ir, ExprId(index as u32), &ctx) else {
        continue;
      };
      *slot = folded_of(value);
    }
  }
  let mut changed = false;
  for (index, folded) in replace_li.into_iter().enumerate() {
    let Some(folded) = folded else {
      continue;
    };
    let node = match folded {
      Folded::Node(node) => node,
      Folded::Bound(value) => {
        let Ok(slot) = plan.push_slot(Slot::Literal(value)) else {
          continue;
        };
        if let Some(name_slot) = plan.func_name_index.get_mut(index) {
          *name_slot = None;
        }
        if let Some(flag) = plan.expr_set_returning_li.get_mut(index) {
          *flag = false;
        }
        plan.expr_node_li[index] = ExprNode::Param(slot);
        changed = true;
        continue;
      }
    };
    plan.expr_node_li[index] = node;
    if let Some(slot) = plan.func_name_index.get_mut(index) {
      *slot = None;
    }
    if let Some(flag) = plan.expr_set_returning_li.get_mut(index) {
      *flag = false;
    }
    changed = true;
  }
  Ok(changed)
}

/// Maps one evaluated datum onto a plan literal that preserves its type.
fn folded_of(datum: Datum<'_>) -> Option<Folded> {
  let folded = match datum {
    Datum::Null => Folded::Node(ExprNode::Null),
    Datum::Bool(value) => Folded::Node(ExprNode::Bool(value)),
    Datum::Int1(value) => Folded::Node(ExprNode::Int1(value)),
    Datum::Uint1(value) => Folded::Node(ExprNode::Uint1(value)),
    Datum::Int2(value) => Folded::Node(ExprNode::Int2(value)),
    Datum::Uint2(value) => Folded::Node(ExprNode::Uint2(value)),
    Datum::Int4(value) => Folded::Node(ExprNode::Int4(value)),
    Datum::Uint4(value) => Folded::Node(ExprNode::Uint4(value)),
    Datum::Int8(value) => Folded::Node(ExprNode::Int8(value)),
    Datum::Uint8(value) => Folded::Node(ExprNode::Uint8(value)),
    Datum::Int128(value) => Folded::Node(ExprNode::Int128(value)),
    Datum::Uint128(value) => Folded::Node(ExprNode::Uint128(value)),
    Datum::Float4(value) => Folded::Node(ExprNode::Float4(value)),
    Datum::Float8(value) => Folded::Node(ExprNode::Float8(value)),
    Datum::Text(value) => Folded::Bound(BoundValue::Text(value.to_owned())),
    Datum::Bytea(value) => Folded::Bound(BoundValue::Bytea(value.to_vec())),
    Datum::Numeric(value) => Folded::Bound(BoundValue::Numeric(value.to_string())),
    Datum::Date(value) => Folded::Bound(BoundValue::Date(value)),
    Datum::Timestamp(value) => Folded::Bound(BoundValue::Timestamp(value.as_microsecond())),
    Datum::Interval(value) => Folded::Bound(BoundValue::Interval(value)),
    Datum::Time(_)
    | Datum::TimeTz(..)
    | Datum::Uuid(_)
    | Datum::Hash16(_)
    | Datum::Hash32(_)
    | Datum::Vector(_)
    | Datum::Oid(_)
    | Datum::Jsonb(_)
    | Datum::Inet(_)
    | Datum::Array(_)
    | Datum::MacAddr(_)
    | Datum::MacAddr8(_)
    | Datum::Bit(_)
    | Datum::TsVector(_)
    | Datum::TsQuery(_) => return None,
  };
  Some(folded)
}

/// Whether a node already is a literal leaf that needs no rewrite.
fn is_literal_leaf(node: &ExprNode) -> bool {
  matches!(
    node,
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
      | ExprNode::Param(_)
  )
}

/// Computes foldability for every expression node with iterative memoization.
fn foldable_li(plan: &PlanIr) -> Vec<bool> {
  let node_cnt = plan.expr_node_li.len();
  let mut state = vec![0u8; node_cnt];
  let mut out = vec![false; node_cnt];
  let ir = plan.expr_ir();
  let mut stack: Vec<(ExprId, bool)> = Vec::new();
  for root in 0..node_cnt {
    if state[root] != 0 {
      continue;
    }
    stack.push((ExprId(root as u32), false));
    while let Some((id, expanded)) = stack.pop() {
      let index = id.index();
      if index >= node_cnt || state[index] == 2 {
        continue;
      }
      let Some(node) = ir.node(id) else {
        state[index] = 2;
        out[index] = false;
        continue;
      };
      if expanded {
        out[index] = node_foldable(plan, id, node, &out);
        state[index] = 2;
        continue;
      }
      state[index] = 1;
      stack.push((id, true));
      push_foldable_child(plan, node, &mut stack, &state);
    }
  }
  out
}

/// Schedules child nodes whose state has not been finalized.
fn push_foldable_child(
  plan: &PlanIr,
  node: &ExprNode,
  stack: &mut Vec<(ExprId, bool)>,
  state: &[u8],
) {
  let mut push = |child: ExprId| {
    if let Some(entry) = state.get(child.index())
      && *entry == 0
    {
      stack.push((child, false));
    }
  };
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => push(*arg),
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      push(*left);
      push(*right);
    }
    ExprNode::Case { when_li, default } => {
      if let Some(arg_li) = plan.expr_ir().arg_slice(when_li.clone()) {
        for child in arg_li {
          push(*child);
        }
      }
      push(*default);
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      if let Some(arg_li) = plan.expr_ir().arg_slice(range.clone()) {
        for child in arg_li {
          push(*child);
        }
      }
    }
    _ => {}
  }
}

/// Classifies one expression node after every child has been finalized.
fn node_foldable(plan: &PlanIr, id: ExprId, node: &ExprNode, out: &[bool]) -> bool {
  let ty = plan.expr_ty(id).sql_type;
  if matches!(ty, SqlType::TimestampTz | SqlType::TimeTz) || is_reg_type(ty) {
    return false;
  }
  let child_ok = |child: ExprId| out.get(child.index()).copied().unwrap_or(false);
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
    | ExprNode::Uuid(_) => true,
    ExprNode::Column(_) | ExprNode::SqlUdf(_) => false,
    ExprNode::Param(slot) => matches!(
      plan.slot_li.get(*slot as usize),
      Some(Slot::Literal(value)) if value.to_datum().is_some()
    ),
    ExprNode::Unary { arg, .. } | ExprNode::Not(arg) => child_ok(*arg),
    ExprNode::Cast { arg, to, .. } => {
      !cast_needs_host(plan.expr_ty(*arg).sql_type, *to) && child_ok(*arg)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => child_ok(*left) && child_ok(*right),
    ExprNode::Case { when_li, default } => {
      let Some(arg_li) = plan.expr_ir().arg_slice(when_li.clone()) else {
        return false;
      };
      arg_li.iter().all(|child| child_ok(*child)) && child_ok(*default)
    }
    ExprNode::Coalesce(range) => {
      let Some(arg_li) = plan.expr_ir().arg_slice(range.clone()) else {
        return false;
      };
      arg_li.iter().all(|child| child_ok(*child))
    }
    ExprNode::FuncCall { id: func, arg_li } => {
      if !is_foldable_func(*func) {
        return false;
      }
      plan
        .expr_ir()
        .arg_slice(arg_li.clone())
        .is_some_and(|arg_li| arg_li.iter().all(|child| child_ok(*child)))
    }
  }
}

/// Whether `ty` is a catalog-dependent `reg*` scalar or array type.
const fn is_reg_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Regproc
      | SqlType::Regprocedure
      | SqlType::Regoper
      | SqlType::Regoperator
      | SqlType::Regclass
      | SqlType::Regtype
      | SqlType::Regconfig
      | SqlType::Regdictionary
      | SqlType::Regnamespace
      | SqlType::Regrole
      | SqlType::Regcollation
      | SqlType::RegclassArray
      | SqlType::RegtypeArray
      | SqlType::RegprocArray
      | SqlType::RegnamespaceArray
      | SqlType::RegroleArray
  )
}

/// Whether casting `source` to `to` resolves or renders catalog metadata at runtime.
const fn cast_needs_host(source: SqlType, to: SqlType) -> bool {
  if is_reg_type(source) || is_reg_type(to) {
    return true;
  }
  matches!(source, SqlType::Record)
    && matches!(
      to,
      SqlType::Text | SqlType::Varchar | SqlType::Name | SqlType::Bpchar | SqlType::Char
    )
}

/// Whether a built-in has fixed, side-effect-free results independent of the
/// session clock, time zone, catalog and sequence state.
const fn is_foldable_func(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::Lower
      | FuncId::Upper
      | FuncId::Casefold
      | FuncId::Length
      | FuncId::CharLength
      | FuncId::CharacterLength
      | FuncId::OctetLength
      | FuncId::BitLength
      | FuncId::Substr
      | FuncId::Substring
      | FuncId::Position
      | FuncId::Strpos
      | FuncId::Replace
      | FuncId::SplitPart
      | FuncId::Like
      | FuncId::LikeInsensitive
      | FuncId::Concat
      | FuncId::ConcatWs
      | FuncId::Repeat
      | FuncId::Reverse
      | FuncId::Left
      | FuncId::Right
      | FuncId::Btrim
      | FuncId::Trim
      | FuncId::Ltrim
      | FuncId::Rtrim
      | FuncId::Lpad
      | FuncId::Rpad
      | FuncId::StartsWith
      | FuncId::Ascii
      | FuncId::Chr
      | FuncId::Format
      | FuncId::ToHex
      | FuncId::Decode
      | FuncId::Encode
      | FuncId::ConvertTo
      | FuncId::ConvertFrom
      | FuncId::Md5
      | FuncId::Sha224
      | FuncId::Sha256
      | FuncId::Sha384
      | FuncId::Sha512
      | FuncId::RegexpLike
      | FuncId::RegexpMatch
      | FuncId::RegexpReplace
      | FuncId::RegexpSplitToArray
      | FuncId::PgSubstringRegex
      | FuncId::Abs
      | FuncId::Mod
      | FuncId::Ceil
      | FuncId::Ceiling
      | FuncId::Floor
      | FuncId::Round
      | FuncId::Trunc
      | FuncId::Sqrt
      | FuncId::Power
      | FuncId::Pow
      | FuncId::Exp
      | FuncId::Ln
      | FuncId::Log
      | FuncId::Log10
      | FuncId::Sign
      | FuncId::WidthBucket
      | FuncId::Greatest
      | FuncId::Least
      | FuncId::Nvl
      | FuncId::Nvl2
      | FuncId::MakeInterval
      | FuncId::DateAdd
      | FuncId::DateSub
      | FuncId::BitToInt8
      | FuncId::GetBit
  )
}

/// Rewrites `CAST(date AS timestamp) op midnight_ts` into `date op date`.
///
/// Both sides of the date range in TPC-H comparisons carry that implicit cast
/// because `date + interval` yields a `timestamp` at midnight. Converting the
/// constant timestamp to a date literal removes the time conversion that keeps
/// the predicate on the coordinator while preserving every comparison result.
fn simplify_temporal_compare(plan: &mut PlanIr) -> bool {
  let node_cnt = plan.expr_node_li.len();
  let mut changed = false;
  for index in 0..node_cnt {
    let ExprNode::Binary { op, left, right } = plan.expr_node_li[index].clone() else {
      continue;
    };
    if !matches!(
      op,
      BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
    ) {
      continue;
    }
    let rewrite = {
      let plan_ref = plan.as_ref();
      match (
        date_operand(&plan_ref, left),
        date_operand(&plan_ref, right),
      ) {
        (Some(date_arg), None) => midnight_day(&plan_ref, right).map(|day| (date_arg, day, false)),
        (None, Some(date_arg)) => midnight_day(&plan_ref, left).map(|day| (date_arg, day, true)),
        _ => None,
      }
    };
    let Some((date_arg, day, cast_on_right)) = rewrite else {
      continue;
    };
    let Ok(slot) = plan.push_slot(Slot::Literal(BoundValue::Date(day))) else {
      continue;
    };
    let Ok(date_literal) = plan.push_expr(
      ExprNode::Param(slot),
      ExprTy {
        sql_type: SqlType::Date,
        nullable: false,
      },
    ) else {
      continue;
    };
    let (new_left, new_right) = if cast_on_right {
      (date_literal, date_arg)
    } else {
      (date_arg, date_literal)
    };
    plan.expr_node_li[index] = ExprNode::Binary {
      op,
      left: new_left,
      right: new_right,
    };
    changed = true;
  }
  changed
}

/// Returns the date operand of `CAST(date AS timestamp)` or a non-literal `date` expression.
fn date_operand(plan: &PlanRef<'_>, id: ExprId) -> Option<ExprId> {
  if let Some(arg) = date_cast_arg(plan, id) {
    return Some(arg);
  }
  (plan.expr_ty(id).sql_type == SqlType::Date
    && !matches!(plan.expr.node(id), Some(ExprNode::Param(_))))
  .then_some(id)
}

/// Returns the date operand of `CAST(date AS timestamp)`.
fn date_cast_arg(plan: &PlanRef<'_>, id: ExprId) -> Option<ExprId> {
  let ExprNode::Cast {
    arg,
    to: SqlType::Timestamp,
    ..
  } = plan.expr.node(id)?
  else {
    return None;
  };
  (plan.expr_ty(*arg).sql_type == SqlType::Date).then_some(*arg)
}

/// Day number of a folded timestamp literal exactly at midnight.
fn midnight_day(plan: &PlanRef<'_>, id: ExprId) -> Option<i32> {
  let ExprNode::Param(slot) = plan.expr.node(id)? else {
    return None;
  };
  let Slot::Literal(BoundValue::Timestamp(micro)) = plan.slot_li.get(*slot as usize)? else {
    return None;
  };
  if micro.rem_euclid(MICRO_PER_DAY) != 0 {
    return None;
  }
  i32::try_from(micro.div_euclid(MICRO_PER_DAY)).ok()
}
