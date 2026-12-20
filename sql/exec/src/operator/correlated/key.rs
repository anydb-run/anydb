use anydb_expr::FuncId;

use super::*;
use super::plan::{OuterKeyExpr, ScalarAggKey};

/// Direct column slot read by an expression, if any.
pub(crate) fn direct_col_slot(expr: &ScalarExpr) -> Option<usize> {
  match expr {
    ScalarExpr::Col(col) => Some(*col),
    ScalarExpr::Bound(bound) => {
      if bound.slot.col_map.is_some() {
        return None;
      }
      let plan_ref = PlanIr::as_ref(&bound.plan);
      match plan_ref.expr.node(bound.expr)? {
        ExprNode::Column(col) => Some(*col as usize),
        _ => None,
      }
    }
    _ => None,
  }
}

pub(super) async fn encode_inner_key_into<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  key_li: &[ScalarExpr],
  row: &[OwnedDatum],
  out: &mut Vec<u8>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  out.clear();
  for key in key_li {
    let value = eval_row_async(ctx, |ctx| key.eval_in(row, ctx)).await?;
    if value.is_null() {
      return Ok(false);
    }
    append_canonical_key(&value, out);
  }
  Ok(true)
}

pub(super) async fn encode_outer_key_into<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  key_li: &[OuterKeyExpr],
  row: &[OwnedDatum],
  out: &mut Vec<u8>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  out.clear();
  for key in key_li {
    match key {
      OuterKeyExpr::Col(idx) => {
        let value = row.get(*idx).unwrap_or(&OwnedDatum::Null);
        if value.is_null() {
          return Ok(false);
        }
        append_canonical_key(value, out);
      }
      OuterKeyExpr::Expr(expr) => {
        let value = eval_row_async(ctx, |ctx| expr.eval_in(row, ctx)).await?;
        if value.is_null() {
          return Ok(false);
        }
        append_canonical_key(&value, out);
      }
    }
  }
  Ok(true)
}

/// Maximum expression nesting inspected for host-retryable calls.
const KEY_EXPR_DEPTH_LIMIT: usize = 512;

/// Whether an expression node subtree contains a host-backed call that may
/// return `AdvisoryLockWait` or `SequenceRefill` and therefore requires the
/// replay-capable async evaluation path.
fn expr_node_may_signal(plan: &PlanRef<'_>, id: ExprId, depth: usize) -> bool {
  if depth > KEY_EXPR_DEPTH_LIMIT {
    return false;
  }
  let Some(node) = plan.expr.node(id) else {
    return false;
  };
  if matches!(node, ExprNode::FuncCall { id, .. } if id.is_sys_func()) {
    return true;
  }
  let next = depth.saturating_add(1);
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_node_may_signal(plan, *arg, next)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      expr_node_may_signal(plan, *left, next) || expr_node_may_signal(plan, *right, next)
    }
    ExprNode::Case { when_li, default } => {
      plan.expr.arg_slice(when_li.clone()).is_some_and(|arg_li| {
        arg_li
          .iter()
          .any(|child| expr_node_may_signal(plan, *child, next))
      }) || expr_node_may_signal(plan, *default, next)
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      plan.expr.arg_slice(range.clone()).is_some_and(|arg_li| {
        arg_li
          .iter()
          .any(|child| expr_node_may_signal(plan, *child, next))
      })
    }
    _ => false,
  }
}

/// Whether evaluating `expr` may return a cooperative wait signal.
pub(super) fn scalar_expr_may_signal(expr: &ScalarExpr) -> bool {
  match expr {
    ScalarExpr::Bound(bound) => {
      let plan_ref = PlanIr::as_ref(&bound.plan);
      expr_node_may_signal(&plan_ref, bound.expr, 0)
    }
    ScalarExpr::ColOffset { inner, .. } | ScalarExpr::Unnest(inner) => {
      scalar_expr_may_signal(inner)
    }
    ScalarExpr::LaneBound(lane) => scalar_expr_may_signal(&lane.inner),
    ScalarExpr::Const(_) | ScalarExpr::Col(_) => false,
  }
}

/// Whether evaluating `pred` may return a cooperative wait signal.
pub(super) fn predicate_may_signal(pred: &Predicate) -> bool {
  match pred {
    Predicate::Always(_) => false,
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) | Predicate::Bound(expr) => {
      scalar_expr_may_signal(expr)
    }
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => scalar_expr_may_signal(left) || scalar_expr_may_signal(right),
    Predicate::In { expr, value_li, .. } => {
      scalar_expr_may_signal(expr) || value_li.iter().any(scalar_expr_may_signal)
    }
    Predicate::And(li) | Predicate::Or(li) => li.iter().any(predicate_may_signal),
    Predicate::Not(inner) => predicate_may_signal(inner),
  }
}

/// Whether an expression node subtree reads any enclosing `OuterRef`.
fn expr_node_has_outer(plan: &PlanRef<'_>, id: ExprId, depth: usize) -> bool {
  if depth > KEY_EXPR_DEPTH_LIMIT {
    return true;
  }
  let Some(node) = plan.expr.node(id) else {
    return true;
  };
  let next = depth.saturating_add(1);
  match node {
    ExprNode::Param(slot) => {
      matches!(plan.slot_li.get(*slot as usize), Some(Slot::OuterRef(_)))
    }
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_node_has_outer(plan, *arg, next)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      expr_node_has_outer(plan, *left, next) || expr_node_has_outer(plan, *right, next)
    }
    ExprNode::Case { when_li, default } => {
      plan.expr.arg_slice(when_li.clone()).is_none_or(|arg_li| {
        arg_li
          .iter()
          .any(|child| expr_node_has_outer(plan, *child, next))
      }) || expr_node_has_outer(plan, *default, next)
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      plan.expr.arg_slice(range.clone()).is_none_or(|arg_li| {
        arg_li
          .iter()
          .any(|child| expr_node_has_outer(plan, *child, next))
      })
    }
    _ => false,
  }
}

/// Whether evaluating `expr` reads an enclosing `OuterRef`.
pub(super) fn scalar_expr_has_outer(expr: &ScalarExpr) -> bool {
  match expr {
    ScalarExpr::Bound(bound) => {
      let plan_ref = PlanIr::as_ref(&bound.plan);
      expr_node_has_outer(&plan_ref, bound.expr, 0)
    }
    ScalarExpr::ColOffset { inner, .. } | ScalarExpr::Unnest(inner) => {
      scalar_expr_has_outer(inner)
    }
    ScalarExpr::LaneBound(lane) => scalar_expr_has_outer(&lane.inner),
    ScalarExpr::Const(_) | ScalarExpr::Col(_) => false,
  }
}

/// Whether evaluating `pred` reads an enclosing `OuterRef`.
pub(super) fn predicate_has_outer(pred: &Predicate) -> bool {
  match pred {
    Predicate::Always(_) => false,
    Predicate::IsNull(expr) | Predicate::IsNotNull(expr) | Predicate::Bound(expr) => {
      scalar_expr_has_outer(expr)
    }
    Predicate::Eq(left, right)
    | Predicate::Ne(left, right)
    | Predicate::Lt(left, right)
    | Predicate::Le(left, right)
    | Predicate::Gt(left, right)
    | Predicate::Ge(left, right) => scalar_expr_has_outer(left) || scalar_expr_has_outer(right),
    Predicate::In { expr, value_li, .. } => {
      scalar_expr_has_outer(expr) || value_li.iter().any(scalar_expr_has_outer)
    }
    Predicate::And(li) | Predicate::Or(li) => li.iter().any(predicate_has_outer),
    Predicate::Not(inner) => predicate_has_outer(inner),
  }
}

/// Appends one length-prefixed canonical key segment straight into the
/// reusable key buffer, avoiding the intermediate scratch buffer.
#[inline]
fn append_scalar_key_datum(value: Datum<'_>, out: &mut ScalarAggKey) {
  let len_pos = out.len();
  out.extend_from_slice(&0_u32.to_le_bytes());
  let payload_start = out.len();
  if exact_encode_datum_into(value, out).is_none() {
    out.truncate(payload_start);
  }
  let raw_len = (out.len() - payload_start) as u32;
  out[len_pos..payload_start].copy_from_slice(&raw_len.to_le_bytes());
  out.push(u8::from(value.is_null()));
}

/// Appends one owning key segment.
#[inline]
pub(super) fn append_scalar_key(value: &OwnedDatum, out: &mut ScalarAggKey) {
  append_scalar_key_datum(value.as_datum(), out);
}

/// Encodes one inner correlation key directly from borrowed column lanes.
/// Only called when every key expression is a direct column slot.
pub(super) fn encode_inner_key_col_li(
  key_li: &[ScalarExpr],
  col_li: &[Datum<'_>],
  out: &mut ScalarAggKey,
) -> Result<bool> {
  out.clear();
  for key in key_li {
    let Some(col) = direct_col_slot(key) else {
      return Err(Error::Invalid("inner key is not a direct column"));
    };
    let value = col_li
      .get(col)
      .copied()
      .ok_or(Error::UnresolvedSlot("column"))?;
    if value.is_null() {
      return Ok(false);
    }
    append_scalar_key_datum(value, out);
  }
  Ok(true)
}

/// Encodes one inner key directly from chunk columns without materializing a
/// row or evaluating a plan expression.
pub(super) fn encode_inner_key_slot_li(
  chunk: &DataChunk,
  row_index: usize,
  col_li: &[usize],
  out: &mut ScalarAggKey,
) -> Result<bool> {
  out.clear();
  for &col in col_li {
    let value = chunk
      .datum(row_index, col)
      .ok_or(Error::UnresolvedSlot("column"))?;
    if value.is_null() {
      return Ok(false);
    }
    append_scalar_key_datum(value, out);
  }
  Ok(true)
}

pub(super) fn expr_has_column(plan: &PlanRef<'_>, id: ExprId, depth: usize) -> bool {
  if depth > KEY_EXPR_DEPTH_LIMIT {
    return true;
  }
  let Some(node) = plan.expr.node(id) else {
    return true;
  };
  let next = depth.saturating_add(1);
  match node {
    ExprNode::Column(_) => true,
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_has_column(plan, *arg, next)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      expr_has_column(plan, *left, next) || expr_has_column(plan, *right, next)
    }
    ExprNode::Case { when_li, default } => {
      plan.expr.arg_slice(when_li.clone()).is_none_or(|arg_li| {
        arg_li
          .iter()
          .any(|child| expr_has_column(plan, *child, next))
      }) || expr_has_column(plan, *default, next)
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      plan.expr.arg_slice(range.clone()).is_none_or(|arg_li| {
        arg_li
          .iter()
          .any(|child| expr_has_column(plan, *child, next))
      })
    }
    _ => false,
  }
}

/// Whether an expression is constant for one outer row and safe to compress
/// into a per-key value summary. Volatile functions, system calls, user
/// routines and subqueries must keep their per-candidate evaluation path.
pub(super) fn expr_summary_deterministic(plan: &PlanRef<'_>, id: ExprId, depth: usize) -> bool {
  if depth > KEY_EXPR_DEPTH_LIMIT {
    return false;
  }
  let Some(node) = plan.expr.node(id) else {
    return false;
  };
  let next = depth.saturating_add(1);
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
    ExprNode::Column(_) => false,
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
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      expr_summary_deterministic(plan, *arg, next)
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      expr_summary_deterministic(plan, *left, next)
        && expr_summary_deterministic(plan, *right, next)
    }
    ExprNode::Case { when_li, default } => {
      plan.expr.arg_slice(when_li.clone()).is_some_and(|arg_li| {
        arg_li
          .iter()
          .all(|child| expr_summary_deterministic(plan, *child, next))
      }) && expr_summary_deterministic(plan, *default, next)
    }
    ExprNode::Coalesce(range) => plan.expr.arg_slice(range.clone()).is_some_and(|arg_li| {
      arg_li
        .iter()
        .all(|child| expr_summary_deterministic(plan, *child, next))
    }),
    ExprNode::FuncCall { id: func, arg_li } => {
      !func.is_volatile()
        && !func.is_sys_func()
        && !matches!(func, FuncId::ExtFunc | FuncId::SqlUdf(_))
        && plan.expr.arg_slice(arg_li.clone()).is_some_and(|arg_li| {
          arg_li
            .iter()
            .all(|child| expr_summary_deterministic(plan, *child, next))
        })
    }
    ExprNode::SqlUdf(_) => false,
  }
}

/// Whether an expression is a direct read of the single compact payload column.
pub(super) fn is_inner_payload_col(plan: &PlanRef<'_>, id: ExprId, col_map: &[u32]) -> bool {
  let Some(ExprNode::Column(col)) = plan.expr.node(id) else {
    return false;
  };
  col_map.get(*col as usize).copied() == Some(0)
}

/// Evaluates one correlation key expression synchronously, reading direct
/// column projections without building a full expression evaluation context.
#[inline]
pub(super) fn eval_key_expr_sync<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  expr: &ScalarExpr,
  row: &[OwnedDatum],
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  match expr {
    ScalarExpr::Col(col) => row
      .get(*col)
      .cloned()
      .ok_or(Error::UnresolvedSlot("column")),
    ScalarExpr::Bound(bound) => {
      let plan_ref = PlanIr::as_ref(&bound.plan);
      if let Some(ExprNode::Column(col)) = plan_ref.expr.node(bound.expr) {
        return row
          .get(*col as usize)
          .cloned()
          .ok_or(Error::UnresolvedSlot("column"));
      }
      expr.eval_in(row, ctx)
    }
    _ => expr.eval_in(row, ctx),
  }
}

/// Encodes one inner correlation key synchronously. Only called when none of
/// the key expressions can return a cooperative wait signal.
pub(super) fn encode_inner_key_sync<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  key_li: &[ScalarExpr],
  row: &[OwnedDatum],
  out: &mut ScalarAggKey,
  ctx: &ExecContext<D, P, B>,
) -> Result<bool> {
  out.clear();
  for key in key_li {
    let value = eval_key_expr_sync(key, row, ctx)?;
    if value.is_null() {
      return Ok(false);
    }
    append_scalar_key(&value, out);
  }
  Ok(true)
}

/// Encodes one inner correlation key through the replay-capable async path.
pub(super) async fn encode_inner_key_into_agg<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  key_li: &[ScalarExpr],
  row: &[OwnedDatum],
  out: &mut ScalarAggKey,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<bool> {
  out.clear();
  for key in key_li {
    let value = eval_row_async(ctx, |ctx| key.eval_in(row, ctx)).await?;
    if value.is_null() {
      return Ok(false);
    }
    append_scalar_key(&value, out);
  }
  Ok(true)
}

/// Encodes an outer key made only of direct outer column references.
/// Returns `false` when any key is `NULL`; the caller only uses this for
/// `fast_probe` plans whose keys were verified to be direct columns.
pub(super) fn encode_outer_col_key_into(
  key_li: &[OuterKeyExpr],
  row: &[OwnedDatum],
  out: &mut ScalarAggKey,
) -> bool {
  out.clear();
  for key in key_li {
    let OuterKeyExpr::Col(idx) = key else {
      return false;
    };
    let Some(value) = row.get(*idx) else {
      return false;
    };
    if value.is_null() {
      return false;
    }
    append_scalar_key(value, out);
  }
  true
}
