use anydb_expr::FuncId;

use super::*;
use crate::aggregate::feed_group_row_opt;

async fn encode_inner_key_into<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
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
fn append_scalar_key(value: &OwnedDatum, out: &mut ScalarAggKey) {
  append_scalar_key_datum(value.as_datum(), out);
}

/// Encodes one inner correlation key directly from borrowed column lanes.
/// Only called when every key expression is a direct column slot.
fn encode_inner_key_col_li(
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
fn encode_inner_key_slot_li(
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

/// Copies a reusable key buffer into map-owned inline storage.
#[inline]
fn exists_key_from_buf(key: &ScalarAggKey) -> ExistsKey {
  ExistsKey::from_slice(key.as_slice())
}

/// Memory charged for one new scalar aggregate group entry.
fn scalar_agg_group_byte(key: &ScalarAggKey, group_vals: &[OwnedDatum]) -> usize {
  scalar_agg_key_entry_byte(key.len())
    .saturating_add(row_work_mem_byte(group_vals))
    .saturating_add(size_of::<GroupState>())
}

/// Memory charged for one inline key entry, including the map slot overhead.
pub(super) fn scalar_agg_key_entry_byte(key_len: usize) -> usize {
  key_len
    .saturating_add(size_of::<ScalarAggKey>())
    .saturating_add(32)
}

/// Memory charged for one cached scalar result value.
fn scalar_agg_value_byte(value: &OwnedDatum) -> usize {
  row_work_mem_byte(slice::from_ref(value))
}

/// Memory charged for one cached finalized aggregate row.
fn scalar_agg_row_byte(row: Option<&Vec<OwnedDatum>>) -> usize {
  row.map_or(0, |values| row_work_mem_byte(values))
}

/// Resident bytes held by a scalar aggregate result map.
pub(super) fn scalar_agg_result_map_byte<B: KvClient>(agg: &DecorrelatedScalarAgg<B>) -> usize {
  if let Some(map) = &agg.result_map {
    map.iter().fold(0usize, |used, (key, value)| {
      used
        .saturating_add(scalar_agg_key_entry_byte(key.len()))
        .saturating_add(scalar_agg_value_byte(value))
    })
  } else if let Some(map) = &agg.result_agg_map {
    map.iter().fold(0usize, |used, (key, value)| {
      used
        .saturating_add(scalar_agg_key_entry_byte(key.len()))
        .saturating_add(scalar_agg_row_byte(value.as_ref()))
    })
  } else {
    0
  }
}

/// Resident bytes held by every scalar aggregate result map in a plan list.
pub(super) fn scalar_agg_total_result_byte<B: KvClient>(
  plan_li: &[CorrelatedSubqueryPlan<B>],
) -> usize {
  plan_li.iter().fold(0usize, |used, plan| {
    let CorrelatedExecMode::HashScalarAgg(agg) = &plan.mode else {
      return used;
    };
    used.saturating_add(scalar_agg_result_map_byte(agg))
  })
}

/// Adds a new non-null correlation key to the plain existence set.
fn insert_exists_set(set: &mut HashSet<ExistsKey>, key: &ScalarAggKey) -> usize {
  if !set.contains(key.as_slice()) {
    let owned = exists_key_from_buf(key);
    let byte = owned
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32);
    set.insert(owned);
    return byte;
  }
  0
}

/// Inserts one payload row into the generic flat-arena table, deduplicating
/// only inside the same correlation key.
fn insert_exists_generic(
  table: &mut ExistsGeneric,
  key: &ScalarAggKey,
  payload: &[OwnedDatum],
) -> usize {
  let width = table.width;
  if width == 0 {
    return 0;
  }
  let row_byte = row_work_mem_byte(payload).saturating_add(size_of::<usize>());
  if let Some(group) = table.group_map.get_mut(key.as_slice()) {
    let duplicate = group.row_li.iter().any(|&row| {
      let start = row.saturating_mul(width);
      table
        .payload
        .get(start..start.saturating_add(width))
        .is_some_and(|saved| saved == payload)
    });
    if !duplicate {
      let row = table.payload.len() / width;
      table.payload.extend_from_slice(payload);
      group.row_li.push(row);
      return row_byte;
    }
    0
  } else {
    let row = table.payload.len() / width;
    table.payload.extend_from_slice(payload);
    let mut row_li = SmallVec::new();
    row_li.push(row);
    let byte = key
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32)
      .saturating_add(row_byte);
    table
      .group_map
      .insert(exists_key_from_buf(key), ExistsGroup { row_li });
    byte
  }
}

/// Compares a borrowed lane value with a stored summary value, avoiding a
/// clone for the fixed-width and string types that stay on the fast path.
#[inline]
fn cmp_lane_datum(value: Datum<'_>, stored: &OwnedDatum) -> Ordering {
  match (value, stored) {
    (Datum::Bool(a), OwnedDatum::Bool(b)) => a.cmp(b),
    (Datum::Int1(a), OwnedDatum::Int1(b)) => a.cmp(b),
    (Datum::Uint1(a), OwnedDatum::Uint1(b)) => a.cmp(b),
    (Datum::Int2(a), OwnedDatum::Int2(b)) => a.cmp(b),
    (Datum::Uint2(a), OwnedDatum::Uint2(b)) => a.cmp(b),
    (Datum::Int4(a), OwnedDatum::Int4(b)) => a.cmp(b),
    (Datum::Uint4(a), OwnedDatum::Uint4(b)) => a.cmp(b),
    (Datum::Int8(a), OwnedDatum::Int8(b)) => a.cmp(b),
    (Datum::Uint8(a), OwnedDatum::Uint8(b)) => a.cmp(b),
    (Datum::Int128(a), OwnedDatum::Int128(b)) => a.cmp(b),
    (Datum::Uint128(a), OwnedDatum::Uint128(b)) => a.cmp(b),
    (Datum::Text(a), OwnedDatum::Text(b)) => a.cmp(b.as_str()),
    (Datum::Bytea(a), OwnedDatum::Bytea(b)) => a.cmp(b.as_slice()),
    (Datum::Uuid(a), OwnedDatum::Uuid(b)) => a.cmp(b),
    (Datum::Timestamp(a), OwnedDatum::Timestamp(b)) => a.cmp(b),
    (Datum::Date(a), OwnedDatum::Date(b)) => a.cmp(b),
    (Datum::Time(a), OwnedDatum::Time(b)) => a.cmp(b),
    (Datum::Oid(a), OwnedDatum::Oid(b)) => a.cmp(b),
    _ => cmp_datum(&value.into_owned(), stored),
  }
}

/// Updates a single-column comparison summary from a borrowed lane value.
fn insert_summary_datum(
  group_map: &mut HashMap<ExistsKey, ExistsSummaryGroup>,
  key: &ScalarAggKey,
  kind: ExistsSummaryKind,
  value: Datum<'_>,
) -> usize {
  if value.is_null() {
    return 0;
  }
  if let Some(group) = group_map.get_mut(key.as_slice()) {
    match kind {
      ExistsSummaryKind::Min => {
        if cmp_lane_datum(value, &group.first) == Ordering::Less {
          let owned = value.into_owned();
          let byte = row_work_mem_byte(slice::from_ref(&owned));
          group.first = owned;
          return byte;
        }
      }
      ExistsSummaryKind::Max => {
        if cmp_lane_datum(value, &group.first) == Ordering::Greater {
          let owned = value.into_owned();
          let byte = row_work_mem_byte(slice::from_ref(&owned));
          group.first = owned;
          return byte;
        }
      }
      ExistsSummaryKind::TwoDistinct => {
        if cmp_lane_datum(value, &group.first) == Ordering::Equal {
          return 0;
        }
        if group.second.is_none() {
          let owned = value.into_owned();
          let byte = row_work_mem_byte(slice::from_ref(&owned));
          group.second = Some(owned);
          return byte;
        }
      }
    }
    0
  } else {
    let owned = value.into_owned();
    let byte = key
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32)
      .saturating_add(row_work_mem_byte(slice::from_ref(&owned)));
    group_map.insert(
      exists_key_from_buf(key),
      ExistsSummaryGroup {
        first: owned,
        second: None,
      },
    );
    byte
  }
}

/// Updates a single-column comparison summary from an owned value.
fn insert_summary_owned(
  group_map: &mut HashMap<ExistsKey, ExistsSummaryGroup>,
  key: &ScalarAggKey,
  kind: ExistsSummaryKind,
  value: OwnedDatum,
) -> usize {
  if value.is_null() {
    return 0;
  }
  if let Some(group) = group_map.get_mut(key.as_slice()) {
    let byte = row_work_mem_byte(slice::from_ref(&value));
    match kind {
      ExistsSummaryKind::Min => {
        if cmp_datum(&value, &group.first) == Ordering::Less {
          group.first = value;
          return byte;
        }
      }
      ExistsSummaryKind::Max => {
        if cmp_datum(&value, &group.first) == Ordering::Greater {
          group.first = value;
          return byte;
        }
      }
      ExistsSummaryKind::TwoDistinct => {
        if cmp_datum(&value, &group.first) == Ordering::Equal {
          return 0;
        }
        if group.second.is_none() {
          group.second = Some(value);
          return byte;
        }
      }
    }
    0
  } else {
    let byte = key
      .len()
      .saturating_add(size_of::<ExistsKey>())
      .saturating_add(32)
      .saturating_add(row_work_mem_byte(slice::from_ref(&value)));
    group_map.insert(
      exists_key_from_buf(key),
      ExistsSummaryGroup {
        first: value,
        second: None,
      },
    );
    byte
  }
}

/// Whether an expression subtree reads any inner column.
fn expr_has_column(plan: &PlanRef<'_>, id: ExprId, depth: usize) -> bool {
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
fn expr_summary_deterministic(plan: &PlanRef<'_>, id: ExprId, depth: usize) -> bool {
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
fn is_inner_payload_col(plan: &PlanRef<'_>, id: ExprId, col_map: &[u32]) -> bool {
  let Some(ExprNode::Column(col)) = plan.expr.node(id) else {
    return false;
  };
  col_map.get(*col as usize).copied() == Some(0)
}

/// Recognizes a single-column comparison residual that can be answered from a
/// compact per-key summary instead of retaining every distinct payload row.
fn exists_summary_kind(residual: &Predicate, payload_width: usize) -> Option<ExistsSummaryKind> {
  if payload_width != 1 {
    return None;
  }
  let Predicate::Bound(ScalarExpr::Bound(bound)) = residual else {
    return None;
  };
  let col_map = bound.slot.col_map.as_ref()?;
  let col_map = col_map.as_slice();
  let plan_ref = PlanIr::as_ref(&bound.plan);
  let ExprNode::Binary { op, left, right } = plan_ref.expr.node(bound.expr)? else {
    return None;
  };
  if !matches!(
    op,
    BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge
  ) {
    return None;
  }
  let left_ty = plan_ref.expr_ty(*left).sql_type;
  let right_ty = plan_ref.expr_ty(*right).sql_type;
  if left_ty == SqlType::Unknown || left_ty != right_ty {
    return None;
  }
  let left_inner = is_inner_payload_col(&plan_ref, *left, col_map);
  let right_inner = is_inner_payload_col(&plan_ref, *right, col_map);
  let (inner_left, other) = if left_inner {
    (true, *right)
  } else if right_inner {
    (false, *left)
  } else {
    return None;
  };
  if expr_has_column(&plan_ref, other, 0) || !expr_summary_deterministic(&plan_ref, other, 0) {
    return None;
  }
  Some(match op {
    BinaryOp::Ne => ExistsSummaryKind::TwoDistinct,
    BinaryOp::Lt | BinaryOp::Le if inner_left => ExistsSummaryKind::Min,
    BinaryOp::Gt | BinaryOp::Ge if inner_left => ExistsSummaryKind::Max,
    BinaryOp::Lt | BinaryOp::Le => ExistsSummaryKind::Max,
    BinaryOp::Gt | BinaryOp::Ge => ExistsSummaryKind::Min,
    _ => return None,
  })
}

/// Probes one encoded outer key against a residual `EXISTS` payload table.
pub(super) fn exists_residual_match<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  table: &ExistsTable,
  key: &[u8],
  residual: &Predicate,
  ctx: &ExecContext<D, P, B>,
) -> Result<bool> {
  match table {
    ExistsTable::Generic(generic) => {
      let Some(group) = generic.group_map.get(key) else {
        return Ok(false);
      };
      let width = generic.width;
      if width == 0 {
        return Ok(false);
      }
      for &row in &group.row_li {
        let start = row.saturating_mul(width);
        let Some(candidate) = generic.payload.get(start..start.saturating_add(width)) else {
          return Ok(false);
        };
        ctx.tick(0)?;
        if residual.matches_in(candidate, ctx)? {
          return Ok(true);
        }
      }
      Ok(false)
    }
    ExistsTable::Summary(summary) => {
      let Some(group) = summary.group_map.get(key) else {
        return Ok(false);
      };
      ctx.tick(0)?;
      if residual.matches_in(slice::from_ref(&group.first), ctx)? {
        return Ok(true);
      }
      if let Some(second) = &group.second {
        ctx.tick(0)?;
        if residual.matches_in(slice::from_ref(second), ctx)? {
          return Ok(true);
        }
      }
      Ok(false)
    }
  }
}

/// Copies direct grouping columns from borrowed lanes for a new group.
fn copy_group_col_li(
  expr_li: &[ScalarExpr],
  col_li: &[Datum<'_>],
  out: &mut Vec<OwnedDatum>,
) -> Result<()> {
  out.clear();
  for expr in expr_li {
    let ScalarExpr::Col(col) = expr else {
      return Err(Error::Invalid("grouping expression is not a direct column"));
    };
    let value = col_li
      .get(*col)
      .copied()
      .ok_or(Error::UnresolvedSlot("column"))?;
    out.push(value.into_owned());
  }
  Ok(())
}

/// Evaluates one correlation key expression synchronously, reading direct
/// column projections without building a full expression evaluation context.
#[inline]
fn eval_key_expr_sync<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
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
fn encode_inner_key_sync<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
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
async fn encode_inner_key_into_agg<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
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

/// Whether the scalar aggregate inner scan can evaluate keys and grouping
/// columns synchronously without losing cooperative wait replay semantics.
fn scalar_agg_inner_sync_safe<B: KvClient>(agg: &DecorrelatedScalarAgg<B>) -> bool {
  agg
    .inner_key_li
    .iter()
    .all(|expr| !scalar_expr_may_signal(expr))
    && agg
      .group_expr_li
      .iter()
      .all(|expr| !scalar_expr_may_signal(expr))
}

/// Whether all key and grouping expressions read direct column slots.
fn scalar_agg_inner_lane_safe<B: KvClient>(agg: &DecorrelatedScalarAgg<B>) -> bool {
  agg
    .inner_key_li
    .iter()
    .all(|expr| matches!(expr, ScalarExpr::Col(_)))
    && agg
      .group_expr_li
      .iter()
      .all(|expr| matches!(expr, ScalarExpr::Col(_)))
}

pub(super) async fn init_decorrelated_exists<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  exists: &mut DecorrelatedExists<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  if exists.set.is_some() || exists.row_map.is_some() {
    return Ok(());
  }
  let payload_mode = exists.residual.is_some();
  let payload_width = exists.payload_li.len();
  let summary_kind = exists
    .residual
    .as_ref()
    .and_then(|residual| exists_summary_kind(residual, payload_width));
  let key_col_li = exists
    .inner_key_li
    .iter()
    .map(direct_col_slot)
    .collect::<Option<Vec<_>>>();
  let payload_col_li = if payload_mode {
    exists
      .payload_li
      .iter()
      .map(direct_col_slot)
      .collect::<Option<Vec<_>>>()
  } else {
    Some(Vec::new())
  };
  let sync_inner = exists
    .inner_key_li
    .iter()
    .all(|expr| !scalar_expr_may_signal(expr))
    && exists
      .payload_li
      .iter()
      .all(|expr| !scalar_expr_may_signal(expr));
  let mut set = (!payload_mode).then(HashSet::default);
  let mut generic = (payload_mode && summary_kind.is_none()).then(|| ExistsGeneric {
    width: payload_width,
    group_map: HashMap::default(),
    payload: Vec::new(),
  });
  let mut summary = summary_kind.map(|_| ExistsSummary {
    group_map: HashMap::default(),
  });
  let budget = ctx.work_mem.min(ctx.spill_budget()).max(1);
  let mut used_byte = 0usize;
  let mut key_buf = ScalarAggKey::new();
  let mut payload_buf = Vec::with_capacity(payload_width);
  if let Some(inner) = exists.inner.as_mut() {
    let mut row_buf = DataRow::new();
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      if let Some((key_col_li, payload_col_li)) =
        key_col_li.as_deref().zip(payload_col_li.as_deref())
      {
        for row_index in 0..chunk.row_len() {
          ctx.tick(row_index)?;
          if !encode_inner_key_slot_li(&chunk, row_index, key_col_li, &mut key_buf)? {
            continue;
          }
          if let Some(kind) = summary_kind {
            let col = payload_col_li
              .first()
              .copied()
              .ok_or(Error::UnresolvedSlot("column"))?;
            let value = chunk
              .datum(row_index, col)
              .ok_or(Error::UnresolvedSlot("column"))?;
            let Some(table) = summary.as_mut() else {
              return Err(Error::Invalid("missing exists summary"));
            };
            used_byte = used_byte.saturating_add(insert_summary_datum(
              &mut table.group_map,
              &key_buf,
              kind,
              value,
            ));
            ensure_work_mem(used_byte, budget)?;
          } else if let Some(table) = generic.as_mut() {
            payload_buf.clear();
            for &col in payload_col_li {
              let value = chunk
                .datum(row_index, col)
                .ok_or(Error::UnresolvedSlot("column"))?;
              payload_buf.push(value.into_owned());
            }
            used_byte = used_byte.saturating_add(insert_exists_generic(
              table,
              &key_buf,
              &payload_buf,
            ));
            ensure_work_mem(used_byte, budget)?;
          } else if let Some(set) = set.as_mut() {
            used_byte = used_byte.saturating_add(insert_exists_set(set, &key_buf));
            ensure_work_mem(used_byte, budget)?;
          }
        }
      } else {
        for row_index in 0..chunk.row_len() {
          ctx.tick(row_index)?;
          chunk.fill_row(row_index, &mut row_buf);
          let key_ok = if sync_inner {
            encode_inner_key_sync(&exists.inner_key_li, &row_buf, &mut key_buf, ctx)?
          } else {
            encode_inner_key_into_agg(&exists.inner_key_li, &row_buf, &mut key_buf, ctx).await?
          };
          if !key_ok {
            continue;
          }
          if let Some(kind) = summary_kind {
            let payload_expr = exists
              .payload_li
              .first()
              .ok_or(Error::UnresolvedSlot("column"))?;
            let value = if sync_inner {
              eval_key_expr_sync(payload_expr, &row_buf, ctx)?
            } else {
              eval_row_async(ctx, |ctx| payload_expr.eval_in(&row_buf, ctx)).await?
            };
            let Some(table) = summary.as_mut() else {
              return Err(Error::Invalid("missing exists summary"));
            };
            used_byte = used_byte.saturating_add(insert_summary_owned(
              &mut table.group_map,
              &key_buf,
              kind,
              value,
            ));
            ensure_work_mem(used_byte, budget)?;
          } else if let Some(table) = generic.as_mut() {
            payload_buf.clear();
            if sync_inner {
              for expr in &exists.payload_li {
                payload_buf.push(eval_key_expr_sync(expr, &row_buf, ctx)?);
              }
            } else {
              for expr in &exists.payload_li {
                payload_buf.push(eval_row_async(ctx, |ctx| expr.eval_in(&row_buf, ctx)).await?);
              }
            }
            used_byte = used_byte.saturating_add(insert_exists_generic(
              table,
              &key_buf,
              &payload_buf,
            ));
            ensure_work_mem(used_byte, budget)?;
          } else if let Some(set) = set.as_mut() {
            used_byte = used_byte.saturating_add(insert_exists_set(set, &key_buf));
            ensure_work_mem(used_byte, budget)?;
          }
        }
      }
    }
  }
  if payload_mode {
    exists.row_map = match (generic, summary) {
      (Some(table), _) => Some(ExistsTable::Generic(table)),
      (_, Some(table)) => Some(ExistsTable::Summary(table)),
      _ => None,
    };
  } else {
    exists.set = set;
  }
  Ok(())
}

pub(super) fn eval_agg_scalar<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg_row: &[OwnedDatum],
  top_project: Option<&ScalarExpr>,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  match top_project {
    Some(expr) => expr.eval_in(agg_row, ctx),
    None => Ok(agg_row.first().cloned().unwrap_or(OwnedDatum::Null)),
  }
}

/// Sentinel map key marking a completed full inner scan of a scalar aggregate.
///
/// Canonical correlation keys always contain at least one length-prefixed
/// segment (five bytes), so one-byte sentinels cannot collide with real keys.
const SCALAR_AGG_SCAN_KEY: &[u8] = &[0];
/// Sentinel map key marking on-demand outer-key filtered aggregation.
const SCALAR_AGG_FILTERED_KEY: &[u8] = &[1];

/// Initialization state of the scalar aggregate result cache.
enum ScalarAggInitState {
  /// Empty aggregate values have not been computed yet.
  Uninit,
  /// Empty values are ready but neither scan strategy has run.
  EmptyReady,
  /// One full inner scan cached every group.
  FullDone,
  /// Results are computed only for requested outer correlation keys.
  Filtered,
}

pub(super) fn scalar_agg_map_contains<B: KvClient>(
  agg: &DecorrelatedScalarAgg<B>,
  key: &[u8],
) -> bool {
  agg.result_map.as_ref().is_some_and(|map| map.contains_key(key))
    || agg
      .result_agg_map
      .as_ref()
      .is_some_and(|map| map.contains_key(key))
}

/// Whether the scalar aggregate already cached every inner group.
pub(super) fn scalar_agg_full_done<B: KvClient>(agg: &DecorrelatedScalarAgg<B>) -> bool {
  scalar_agg_map_contains(agg, SCALAR_AGG_SCAN_KEY)
}

fn scalar_agg_init_state<B: KvClient>(agg: &DecorrelatedScalarAgg<B>) -> ScalarAggInitState {
  if agg.result_map.is_none() && agg.result_agg_map.is_none() {
    ScalarAggInitState::Uninit
  } else if scalar_agg_full_done(agg) {
    ScalarAggInitState::FullDone
  } else if scalar_agg_map_contains(agg, SCALAR_AGG_FILTERED_KEY) {
    ScalarAggInitState::Filtered
  } else {
    ScalarAggInitState::EmptyReady
  }
}

fn insert_scalar_agg_sentinel<B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  bytes: &'static [u8],
) -> usize {
  let key_byte = scalar_agg_key_entry_byte(bytes.len());
  let key = ScalarAggKey::from_slice(bytes);
  if let Some(map) = agg.result_map.as_mut() {
    let value = OwnedDatum::Bool(false);
    let value_byte = scalar_agg_value_byte(&value);
    map.insert(key, OwnedDatum::Bool(false));
    key_byte.saturating_add(value_byte)
  } else if let Some(map) = agg.result_agg_map.as_mut() {
    map.insert(key, None);
    key_byte
  } else {
    key_byte
  }
}

fn finalize_scalar_agg_groups<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &DecorrelatedScalarAgg<B>,
  state_map: GroupAggStateMap,
  budget: usize,
  ctx: &ExecContext<D, P, B>,
) -> Result<Option<(ScalarAggFinalized, usize)>> {
  let mut agg_row = Vec::with_capacity(agg.agg_li.len());
  let mut full_row = Vec::with_capacity(agg.group_expr_li.len() + agg.agg_li.len());
  if agg.top_project_uses_outer {
    // Finalize into a flat list first so the source map is freed before the
    // result map allocates, avoiding two full-capacity hash tables at once.
    let mut finalized_li = Vec::with_capacity(state_map.len());
    let mut used_byte = 0usize;
    for (index, (key, (group_vals, state))) in state_map.into_iter().enumerate() {
      ctx.tick(index)?;
      agg_row.clear();
      finalize_group_agg(&agg.agg_li, &agg.agg_out_ty, &state, &mut agg_row, ctx)?;
      full_row.clear();
      full_row.extend_from_slice(&group_vals);
      full_row.extend_from_slice(&agg_row);
      let passes = match &agg.having {
        Some(having) => having.matches_in(&full_row, ctx)?,
        None => true,
      };
      let value = passes.then(|| full_row.clone());
      let entry_byte = scalar_agg_key_entry_byte(key.len())
        .saturating_add(scalar_agg_row_byte(value.as_ref()));
      used_byte = used_byte.saturating_add(entry_byte);
      if used_byte > budget {
        return Ok(None);
      }
      finalized_li.push((key, value));
    }
    Ok(Some((ScalarAggFinalized::AggRow(finalized_li), used_byte)))
  } else {
    let mut finalized_li = Vec::with_capacity(state_map.len());
    let mut used_byte = 0usize;
    for (index, (key, (group_vals, state))) in state_map.into_iter().enumerate() {
      ctx.tick(index)?;
      agg_row.clear();
      finalize_group_agg(&agg.agg_li, &agg.agg_out_ty, &state, &mut agg_row, ctx)?;
      full_row.clear();
      full_row.extend_from_slice(&group_vals);
      full_row.extend_from_slice(&agg_row);
      let passes = match &agg.having {
        Some(having) => having.matches_in(&full_row, ctx)?,
        None => true,
      };
      let value = if passes {
        eval_agg_scalar(&full_row, agg.top_project.as_ref(), ctx)?
      } else {
        OwnedDatum::Null
      };
      let entry_byte = scalar_agg_key_entry_byte(key.len())
        .saturating_add(scalar_agg_value_byte(&value));
      used_byte = used_byte.saturating_add(entry_byte);
      if used_byte > budget {
        return Ok(None);
      }
      finalized_li.push((key, value));
    }
    Ok(Some((ScalarAggFinalized::Value(finalized_li), used_byte)))
  }
}

type FinalizedAggRow = (ScalarAggKey, Option<Vec<OwnedDatum>>);

enum ScalarAggFinalized {
  Value(Vec<(ScalarAggKey, OwnedDatum)>),
  AggRow(Vec<FinalizedAggRow>),
}

fn install_full_scalar_agg<B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  finalized: ScalarAggFinalized,
) -> usize {
  let scan_key = ScalarAggKey::from_slice(SCALAR_AGG_SCAN_KEY);
  let mut used_byte = scalar_agg_key_entry_byte(scan_key.len());
  match finalized {
    ScalarAggFinalized::Value(li) => {
      let mut map: HashMap<ScalarAggKey, OwnedDatum> = HashMap::default();
      for (key, value) in li {
        used_byte = used_byte
          .saturating_add(scalar_agg_key_entry_byte(key.len()))
          .saturating_add(scalar_agg_value_byte(&value));
        map.insert(key, value);
      }
      let sentinel = OwnedDatum::Bool(false);
      used_byte = used_byte.saturating_add(scalar_agg_value_byte(&sentinel));
      map.insert(scan_key, OwnedDatum::Bool(false));
      agg.result_map = Some(map);
      agg.result_agg_map = None;
    }
    ScalarAggFinalized::AggRow(li) => {
      let mut map: ResultAggMap = ResultAggMap::default();
      for (key, value) in li {
        used_byte = used_byte
          .saturating_add(scalar_agg_key_entry_byte(key.len()))
          .saturating_add(scalar_agg_row_byte(value.as_ref()));
        map.insert(key, value);
      }
      map.insert(scan_key, None);
      agg.result_agg_map = Some(map);
      agg.result_map = None;
    }
  }
  used_byte
}

type ResultKeyByteMap<'a> = HashMap<&'a [u8], usize>;

/// Bytes required to commit finalized results plus empty entries for misses.
fn filtered_commit_byte<B: KvClient>(
  agg: &DecorrelatedScalarAgg<B>,
  finalized: &ScalarAggFinalized,
  batch_li: &[ScalarAggKey],
) -> usize {
  let result_byte: ResultKeyByteMap<'_> = match finalized {
    ScalarAggFinalized::Value(li) => li
      .iter()
      .map(|(key, value)| (key.as_slice(), scalar_agg_value_byte(value)))
      .collect(),
    ScalarAggFinalized::AggRow(li) => li
      .iter()
      .map(|(key, value)| (key.as_slice(), scalar_agg_row_byte(value.as_ref())))
      .collect(),
  };
  let empty_byte = match finalized {
    ScalarAggFinalized::Value(_) => scalar_agg_value_byte(&agg.empty_value),
    ScalarAggFinalized::AggRow(_) => scalar_agg_row_byte(agg.empty_agg_row.as_ref()),
  };
  batch_li.iter().fold(0usize, |used, key| {
    used
      .saturating_add(scalar_agg_key_entry_byte(key.len()))
      .saturating_add(
        result_byte
          .get(key.as_slice())
          .copied()
          .unwrap_or(empty_byte),
      )
  })
}

fn commit_filtered_scalar_agg<B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  batch_li: &[ScalarAggKey],
  finalized: ScalarAggFinalized,
) -> Result<usize> {
  let mut used_byte = 0usize;
  match finalized {
    ScalarAggFinalized::Value(li) => {
      let empty_value = agg.empty_value.clone();
      let Some(map) = agg.result_map.as_mut() else {
        return Err(Error::Invalid("missing scalar aggregate result map"));
      };
      for (key, value) in li {
        used_byte = used_byte
          .saturating_add(scalar_agg_key_entry_byte(key.len()))
          .saturating_add(scalar_agg_value_byte(&value));
        map.insert(key, value);
      }
      for key in batch_li {
        if !map.contains_key(key.as_slice()) {
          used_byte = used_byte
            .saturating_add(scalar_agg_key_entry_byte(key.len()))
            .saturating_add(scalar_agg_value_byte(&empty_value));
          map.insert(key.clone(), empty_value.clone());
        }
      }
    }
    ScalarAggFinalized::AggRow(li) => {
      let empty_row = agg.empty_agg_row.clone();
      let Some(map) = agg.result_agg_map.as_mut() else {
        return Err(Error::Invalid("missing scalar aggregate result row map"));
      };
      for (key, value) in li {
        used_byte = used_byte
          .saturating_add(scalar_agg_key_entry_byte(key.len()))
          .saturating_add(scalar_agg_row_byte(value.as_ref()));
        map.insert(key, value);
      }
      for key in batch_li {
        if !map.contains_key(key.as_slice()) {
          let row_byte = scalar_agg_row_byte(empty_row.as_ref());
          used_byte = used_byte
            .saturating_add(scalar_agg_key_entry_byte(key.len()))
            .saturating_add(row_byte);
          map.insert(key.clone(), empty_row.clone());
        }
      }
    }
  }
  Ok(used_byte)
}

fn init_scalar_agg_empty<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let mut agg_row = Vec::with_capacity(agg.agg_li.len());
  if agg.group_expr_li.is_empty() {
    let mut empty_state = new_group_state(&agg.agg_li);
    init_empty_percentile(&agg.agg_li, &mut empty_state, ctx)?;
    finalize_group_agg(
      &agg.agg_li,
      &agg.agg_out_ty,
      &empty_state,
      &mut agg_row,
      ctx,
    )?;
    let empty_passes = match &agg.having {
      Some(having) => having.matches_in(&agg_row, ctx)?,
      None => true,
    };
    if empty_passes {
      if agg.top_project_uses_outer {
        agg.empty_agg_row = Some(agg_row.clone());
      } else {
        agg.empty_value = eval_agg_scalar(&agg_row, agg.top_project.as_ref(), ctx)?;
      }
    } else {
      agg.empty_agg_row = None;
      agg.empty_value = OwnedDatum::Null;
    }
  } else {
    // Explicit `GROUP BY` emits zero rows on an empty group, so a scalar
    // subquery yields `NULL` even for `COUNT(*)`.
    agg.empty_agg_row = None;
    agg.empty_value = OwnedDatum::Null;
  }
  if agg.top_project_uses_outer {
    agg.result_map = None;
    agg.result_agg_map = Some(HashMap::default());
  } else {
    agg.result_map = Some(HashMap::default());
    agg.result_agg_map = None;
  }
  Ok(())
}

/// Scans the inner pipeline once, optionally retaining only keys in `filter`.
///
/// Returns `Ok(None)` when a newly created group state would exceed `budget`,
/// so the caller can switch to bounded outer-key batch aggregation or split
/// the key batch instead of failing on unrelated inner groups.
async fn scan_scalar_agg_groups<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  filter: Option<&HashSet<&[u8]>>,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<Option<(GroupAggStateMap, usize)>> {
  let lane_inner = scalar_agg_inner_lane_safe(agg);
  let sync_inner = scalar_agg_inner_sync_safe(agg);
  let DecorrelatedScalarAgg {
    inner,
    inner_key_li,
    group_expr_li,
    agg_li,
    partial_layout,
    ..
  } = agg;
  let mut state_map: GroupAggStateMap = HashMap::default();
  let mut used_byte = 0usize;
  let mut key_buf = ScalarAggKey::new();
  let mut distinct_key_buf = SmallVec::<[u8; 32]>::new();
  let Some(inner) = inner.as_mut() else {
    return Ok(Some((state_map, 0)));
  };
  if let Some(layout) = partial_layout {
    if layout.agg_state_li.len() != agg_li.len()
      || layout.group_col_li.len() != inner_key_li.len()
    {
      return Err(Error::Invalid(
        "correlated partial aggregate layout does not match the aggregate",
      ));
    }
    let mut group_pos_li = Vec::with_capacity(group_expr_li.len());
    for expr in group_expr_li.iter() {
      let Some(slot) = direct_col_slot(expr) else {
        return Err(Error::Invalid(
          "grouping expression is not a direct column",
        ));
      };
      let Some(pos) = inner_key_li
        .iter()
        .position(|key| direct_col_slot(key) == Some(slot))
      else {
        return Err(Error::Invalid(
          "grouping expression is not a correlation key",
        ));
      };
      let Some(&col) = layout.group_col_li.get(pos) else {
        return Err(Error::Invalid("partial group column is out of range"));
      };
      group_pos_li.push(col);
    }
    let mut partial_agg_li = agg_li.clone();
    for (spec, state) in partial_agg_li
      .iter_mut()
      .zip(layout.agg_state_li.iter().copied())
    {
      spec.partial = Some(state);
    }
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        if !encode_inner_key_slot_li(&chunk, row_index, &layout.group_col_li, &mut key_buf)?
        {
          continue;
        }
        if filter.is_some_and(|set| !set.contains(key_buf.as_slice())) {
          continue;
        }
        chunk.datum_li_into(row_index, &mut col_buf)?;
        if let Some((_, state)) = state_map.get_mut(key_buf.as_slice()) {
          feed_group_row_opt(
            &partial_agg_li,
            &col_buf,
            state,
            &mut distinct_key_buf,
            ctx,
          )?;
        } else {
          let mut group_vals = Vec::with_capacity(group_pos_li.len());
          for &col in &group_pos_li {
            let value = col_buf
              .get(col)
              .copied()
              .ok_or(Error::UnresolvedSlot("column"))?;
            group_vals.push(value.into_owned());
          }
          let mut state = new_group_state(agg_li);
          feed_group_row_opt(
            &partial_agg_li,
            &col_buf,
            &mut state,
            &mut distinct_key_buf,
            ctx,
          )?;
          let add = scalar_agg_group_byte(&key_buf, &group_vals);
          let next_used = used_byte.saturating_add(add);
          if next_used > budget {
            return Ok(None);
          }
          used_byte = next_used;
          state_map.insert(key_buf.clone(), (group_vals, state));
        }
      }
    }
    return Ok(Some((state_map, used_byte)));
  }
  let mut row_buf = DataRow::new();
  while let Some(chunk) = next_boxed(inner, ctx).await? {
    ctx.checkpoint().await?;
    if lane_inner {
      let mut col_buf: Vec<Datum<'_>> = Vec::with_capacity(chunk.col_len());
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        chunk.datum_li_into(row_index, &mut col_buf)?;
        if !encode_inner_key_col_li(inner_key_li, &col_buf, &mut key_buf)? {
          continue;
        }
        if filter.is_some_and(|set| !set.contains(key_buf.as_slice())) {
          continue;
        }
        if let Some((_, state)) = state_map.get_mut(key_buf.as_slice()) {
          feed_group_row_opt(agg_li, &col_buf, state, &mut distinct_key_buf, ctx)?;
        } else {
          let mut group_vals = Vec::with_capacity(group_expr_li.len());
          copy_group_col_li(group_expr_li, &col_buf, &mut group_vals)?;
          let mut state = new_group_state(agg_li);
          feed_group_row_opt(agg_li, &col_buf, &mut state, &mut distinct_key_buf, ctx)?;
          let add = scalar_agg_group_byte(&key_buf, &group_vals);
          let next_used = used_byte.saturating_add(add);
          if next_used > budget {
            return Ok(None);
          }
          used_byte = next_used;
          state_map.insert(key_buf.clone(), (group_vals, state));
        }
      }
    } else if sync_inner {
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        chunk.fill_row(row_index, &mut row_buf);
        if !encode_inner_key_sync(inner_key_li, &row_buf, &mut key_buf, ctx)? {
          continue;
        }
        if filter.is_some_and(|set| !set.contains(key_buf.as_slice())) {
          continue;
        }
        if let Some((_, state)) = state_map.get_mut(key_buf.as_slice()) {
          feed_group_row(agg_li, &row_buf, state, &mut distinct_key_buf, ctx)?;
        } else {
          let mut group_vals = Vec::with_capacity(group_expr_li.len());
          for expr in group_expr_li.iter() {
            group_vals.push(eval_key_expr_sync(expr, &row_buf, ctx)?);
          }
          let mut state = new_group_state(agg_li);
          feed_group_row(agg_li, &row_buf, &mut state, &mut distinct_key_buf, ctx)?;
          let add = scalar_agg_group_byte(&key_buf, &group_vals);
          let next_used = used_byte.saturating_add(add);
          if next_used > budget {
            return Ok(None);
          }
          used_byte = next_used;
          state_map.insert(key_buf.clone(), (group_vals, state));
        }
      }
    } else {
      for row_index in 0..chunk.row_len() {
        ctx.tick(row_index)?;
        chunk.fill_row(row_index, &mut row_buf);
        if !encode_inner_key_into_agg(inner_key_li, &row_buf, &mut key_buf, ctx).await? {
          continue;
        }
        if filter.is_some_and(|set| !set.contains(key_buf.as_slice())) {
          continue;
        }
        if let Some((_, state)) = state_map.get_mut(key_buf.as_slice()) {
          feed_group_row(agg_li, &row_buf, state, &mut distinct_key_buf, ctx)?;
        } else {
          let mut group_vals = Vec::with_capacity(group_expr_li.len());
          for expr in group_expr_li.iter() {
            group_vals.push(eval_row_async(ctx, |ctx| expr.eval_in(&row_buf, ctx)).await?);
          }
          let mut state = new_group_state(agg_li);
          feed_group_row(agg_li, &row_buf, &mut state, &mut distinct_key_buf, ctx)?;
          let add = scalar_agg_group_byte(&key_buf, &group_vals);
          let next_used = used_byte.saturating_add(add);
          if next_used > budget {
            return Ok(None);
          }
          used_byte = next_used;
          state_map.insert(key_buf.clone(), (group_vals, state));
        }
      }
    }
  }
  Ok(Some((state_map, used_byte)))
}

/// Releases cached filtered scalar aggregate results after their outer rows
/// have been consumed, retaining only the mode sentinel.
pub(super) fn release_filtered_scalar_agg<B: KvClient>(agg: &mut DecorrelatedScalarAgg<B>) {
  if !matches!(scalar_agg_init_state(agg), ScalarAggInitState::Filtered) {
    return;
  }
  if let Some(map) = agg.result_map.as_mut() {
    map.retain(|key, _| key.as_slice() == SCALAR_AGG_FILTERED_KEY);
    map.shrink_to_fit();
  } else if let Some(map) = agg.result_agg_map.as_mut() {
    map.retain(|key, _| key.as_slice() == SCALAR_AGG_FILTERED_KEY);
    map.shrink_to_fit();
  }
}

async fn run_filtered_batch_li<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  missing_li: Vec<ScalarAggKey>,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<usize> {
  let mut pending = vec![missing_li];
  let mut remaining = budget;
  let mut added_byte = 0usize;
  while let Some(mut batch_li) = pending.pop() {
    if batch_li.is_empty() {
      continue;
    }
    let finalized = {
      let filter: HashSet<&[u8]> = batch_li.iter().map(|key| key.as_slice()).collect();
      if let Some(inner) = agg.inner.as_mut() {
        inner.reset()?;
      }
      match scan_scalar_agg_groups(agg, Some(&filter), remaining, ctx).await? {
        Some((state_map, state_byte)) => {
          let result_budget = remaining.saturating_sub(state_byte);
          match finalize_scalar_agg_groups(agg, state_map, result_budget, ctx)? {
            Some((item, _)) => {
              let commit_byte = filtered_commit_byte(agg, &item, &batch_li);
              (commit_byte <= result_budget).then_some(item)
            }
            None => None,
          }
        }
        None => None,
      }
    };
    let Some(finalized) = finalized else {
      if batch_li.len() <= 1 {
        return Err(Error::WorkMemExceeded);
      }
      let mid = batch_li.len() / 2;
      let tail = batch_li.split_off(mid);
      pending.push(tail);
      pending.push(batch_li);
      continue;
    };
    let used = commit_filtered_scalar_agg(agg, &batch_li, finalized)?;
    remaining = remaining.saturating_sub(used);
    added_byte = added_byte.saturating_add(used);
  }
  Ok(added_byte)
}

async fn run_filtered_borrowed<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  needed: &[&[u8]],
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<usize> {
  let mut remaining = budget;
  let mut added_byte = 0usize;
  let mut batch_li: Vec<ScalarAggKey> = Vec::new();
  let mut batch_byte = 0usize;
  for key in needed {
    if scalar_agg_map_contains(agg, key) {
      continue;
    }
    let key_byte = scalar_agg_key_entry_byte(key.len()).saturating_add(32);
    if !batch_li.is_empty() && batch_byte.saturating_add(key_byte) > remaining {
      let scan_budget = remaining.saturating_sub(batch_byte);
      let batch = take(&mut batch_li);
      let used = run_filtered_batch_li(agg, batch, scan_budget, ctx).await?;
      remaining = remaining.saturating_sub(used);
      added_byte = added_byte.saturating_add(used);
      batch_byte = 0;
    }
    if key_byte > remaining {
      return Err(Error::WorkMemExceeded);
    }
    batch_li.push(ScalarAggKey::from_slice(key));
    batch_byte = batch_byte.saturating_add(key_byte);
  }
  if !batch_li.is_empty() {
    let scan_budget = remaining.saturating_sub(batch_byte);
    let used = run_filtered_batch_li(agg, batch_li, scan_budget, ctx).await?;
    added_byte = added_byte.saturating_add(used);
  }
  Ok(added_byte)
}

enum ScalarAggNeeded<'a, 'b> {
  Owned(Vec<ScalarAggKey>),
  Borrowed(&'a [&'b [u8]]),
}

impl<'a, 'b> ScalarAggNeeded<'a, 'b> {
  fn is_empty(&self) -> bool {
    match self {
      Self::Owned(keys) => keys.is_empty(),
      Self::Borrowed(keys) => keys.is_empty(),
    }
  }

  fn all_contained<B: KvClient>(&self, agg: &DecorrelatedScalarAgg<B>) -> bool {
    match self {
      Self::Owned(keys) => keys
        .iter()
        .all(|key| scalar_agg_map_contains(agg, key.as_slice())),
      Self::Borrowed(keys) => keys
        .iter()
        .all(|key| scalar_agg_map_contains(agg, key)),
    }
  }

  async fn run<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
    self,
    agg: &mut DecorrelatedScalarAgg<B>,
    budget: usize,
    ctx: &mut ExecContext<D, P, B>,
  ) -> Result<usize> {
    match self {
      Self::Owned(keys) => run_filtered_batch_li(agg, keys, budget, ctx).await,
      Self::Borrowed(keys) => run_filtered_borrowed(agg, keys, budget, ctx).await,
    }
  }
}

async fn ensure_scalar_agg_needed<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  agg: &mut DecorrelatedScalarAgg<B>,
  needed: ScalarAggNeeded<'_, '_>,
  all_outer_known: bool,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<usize> {
  match scalar_agg_init_state(agg) {
    ScalarAggInitState::Uninit => init_scalar_agg_empty(agg, ctx)?,
    ScalarAggInitState::FullDone => return Ok(0),
    ScalarAggInitState::Filtered => {
      if needed.all_contained(agg) {
        return Ok(0);
      }
      return needed.run(agg, budget, ctx).await;
    }
    ScalarAggInitState::EmptyReady => {}
  }
  if needed.is_empty() {
    return Ok(0);
  }
  if !all_outer_known {
    let scan = scan_scalar_agg_groups(agg, None, budget, ctx).await?;
    if let Some((state_map, state_byte)) = scan {
      let result_budget = budget.saturating_sub(state_byte);
      if let Some((finalized, result_byte)) =
        finalize_scalar_agg_groups(agg, state_map, result_budget, ctx)?
      {
        let sentinel = scalar_agg_key_entry_byte(SCALAR_AGG_SCAN_KEY.len())
          .saturating_add(scalar_agg_value_byte(&OwnedDatum::Bool(false)));
        if result_byte.saturating_add(sentinel) <= result_budget {
          let total = install_full_scalar_agg(agg, finalized);
          return Ok(total);
        }
      }
    }
    if let Some(inner) = agg.inner.as_mut() {
      inner.reset()?;
    }
  }
  let sentinel = insert_scalar_agg_sentinel(agg, SCALAR_AGG_FILTERED_KEY);
  if sentinel > budget {
    return Err(Error::WorkMemExceeded);
  }
  let remaining = budget.saturating_sub(sentinel);
  let added = needed.run(agg, remaining, ctx).await?;
  Ok(sentinel.saturating_add(added))
}

/// Ensures scalar aggregate results exist for the requested borrowed outer keys.
///
/// `budget` is the memory available beyond the operator's resident outer
/// blocks and result entries. When `all_outer_known` is false the first
/// request attempts one full inner scan so common cases keep a single pass.
/// If unrelated inner groups exceed the budget, it resets the inner pipeline
/// and retains only the requested outer keys, splitting key batches until
/// each fits. When the caller has already collected every outer key it skips
/// the full scan, which would only waste work before the filtered pass.
pub(super) async fn ensure_decorrelated_scalar_agg_keys<
  D: SqlDialect,
  P: SysViewHostSpi,
  B: KvClient,
>(
  agg: &mut DecorrelatedScalarAgg<B>,
  needed: &[&[u8]],
  all_outer_known: bool,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<usize> {
  ensure_scalar_agg_needed(
    agg,
    ScalarAggNeeded::Borrowed(needed),
    all_outer_known,
    budget,
    ctx,
  )
  .await
}

/// Ensures scalar aggregate results exist for the requested owned outer keys.
///
/// Owned keys are already charged to the shared operator budget by the caller,
/// so they are moved directly into key-filter sets without a second copy.
pub(super) async fn ensure_decorrelated_scalar_agg_keys_owned<
  D: SqlDialect,
  P: SysViewHostSpi,
  B: KvClient,
>(
  agg: &mut DecorrelatedScalarAgg<B>,
  needed: Vec<ScalarAggKey>,
  all_outer_known: bool,
  budget: usize,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<usize> {
  ensure_scalar_agg_needed(
    agg,
    ScalarAggNeeded::Owned(needed),
    all_outer_known,
    budget,
    ctx,
  )
  .await
}

fn quantified_code_to_binary(code: i32) -> Result<(BinaryOp, bool)> {
  Ok(match code {
    0 => (BinaryOp::Eq, false),
    1 => (BinaryOp::Ne, false),
    2 => (BinaryOp::Lt, false),
    3 => (BinaryOp::Le, false),
    4 => (BinaryOp::Gt, false),
    5 => (BinaryOp::Ge, false),
    6 => (BinaryOp::Like, false),
    7 => (BinaryOp::LikeInsensitive, false),
    8 => (BinaryOp::Like, true),
    9 => (BinaryOp::LikeInsensitive, true),
    10 => (BinaryOp::RegexMatch, false),
    11 => (BinaryOp::RegexMatchInsensitive, false),
    12 => (BinaryOp::RegexMatch, true),
    13 => (BinaryOp::RegexMatchInsensitive, true),
    _ => return Err(Error::Invalid("quantified comparison operator")),
  })
}

fn cast_datum_to_elem<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  val: &OwnedDatum,
  elem_ty: SqlType,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  if val.is_null() || elem_ty == SqlType::Unknown {
    return Ok(val.clone());
  }
  let eval_ctx = EvalCtx::new(&[], &[]).with_policy(ctx.policy());
  let casted = cast_datum(val.as_datum(), elem_ty, &eval_ctx).map_err(Error::from)?;
  Ok(OwnedDatum::from(casted))
}

fn eval_quantified_pair<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left: &OwnedDatum,
  right: &OwnedDatum,
  op: BinaryOp,
  negated: bool,
  elem_ty: SqlType,
  ctx: &ExecContext<D, P, B>,
) -> Result<Option<bool>> {
  if left.is_null() || right.is_null() {
    return Ok(None);
  }
  let eval_ctx_cast = EvalCtx::new(&[], &[]).with_policy(ctx.policy());
  let right_datum = if elem_ty == SqlType::Unknown {
    right.as_datum()
  } else {
    cast_datum(right.as_datum(), elem_ty, &eval_ctx_cast).map_err(Error::from)?
  };
  let col_li = [left.as_datum(), right_datum];
  let nodes = [
    ExprNode::Column(0),
    ExprNode::Column(1),
    ExprNode::Binary {
      op,
      left: ExprId(0),
      right: ExprId(1),
    },
  ];
  let ir = ExprIr::new(&nodes, &[]);
  let eval_ctx = EvalCtx::new(&col_li, &[]).with_policy(ctx.policy());
  let outcome = eval_row(&ir, ExprId(2), &eval_ctx).map_err(Error::from)?;
  match outcome {
    Datum::Bool(b) => Ok(Some(if negated { !b } else { b })),
    Datum::Null => Ok(None),
    _ => Err(Error::Invalid("quantified comparison did not return bool")),
  }
}

pub(super) async fn init_decorrelated_quantified<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  q: &mut DecorrelatedQuantified<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<()> {
  if q.state.is_some() {
    return Ok(());
  }
  let budget = q.work_mem.min(ctx.spill_budget()).max(1);
  let mut used_byte = 0usize;
  let mut strategy = match (q.op_code, q.all) {
    (2..=5, _) => QuantifiedStrategy::Extreme(HashMap::default()),
    (0, true) | (1, false) => QuantifiedStrategy::TwoDistinct(HashMap::default()),
    (0, false) | (1, true) | (6..=13, _) => QuantifiedStrategy::Pattern(HashMap::default()),
    _ => return Err(Error::Invalid("quantified comparison operator")),
  };
  let mut key_buf = Vec::new();
  if let Some(inner) = q.inner.as_mut() {
    while let Some(chunk) = next_boxed(inner, ctx).await? {
      ctx.checkpoint().await?;
      for (row_index, row) in chunk.row_iter().enumerate() {
        ctx.tick(row_index)?;
        if !q.inner_corr_key_li.is_empty()
          && !encode_inner_key_into(&q.inner_corr_key_li, &row, &mut key_buf, ctx).await?
        {
          continue;
        }
        let raw_val = eval_row_async(ctx, |ctx| q.inner_val.eval_in(&row, ctx)).await?;
        let val = cast_datum_to_elem(&raw_val, q.elem_ty, ctx)?;
        match &mut strategy {
          QuantifiedStrategy::Extreme(map) => {
            let group = if let Some(existing) = map.get_mut(key_buf.as_slice()) {
              existing
            } else {
              used_byte = used_byte
                .saturating_add(key_buf.len())
                .saturating_add(size_of::<ExtremeGroup>() + 32);
              if used_byte > budget {
                return Err(Error::WorkMemExceeded);
              }
              map.entry(key_buf.clone()).or_default()
            };
            if val.is_null() {
              group.has_null = true;
            } else {
              if group
                .min
                .as_ref()
                .is_none_or(|cur| cmp_datum(&val, cur) == Ordering::Less)
              {
                used_byte = used_byte.saturating_add(row_work_mem_byte(slice::from_ref(&val)));
                group.min = Some(val.clone());
              }
              if group
                .max
                .as_ref()
                .is_none_or(|cur| cmp_datum(&val, cur) == Ordering::Greater)
              {
                used_byte = used_byte.saturating_add(row_work_mem_byte(slice::from_ref(&val)));
                group.max = Some(val);
              }
              if used_byte > budget {
                return Err(Error::WorkMemExceeded);
              }
            }
          }
          QuantifiedStrategy::TwoDistinct(map) => {
            let group = if let Some(existing) = map.get_mut(key_buf.as_slice()) {
              existing
            } else {
              used_byte = used_byte
                .saturating_add(key_buf.len())
                .saturating_add(size_of::<DistinctTwoGroup>() + 32);
              if used_byte > budget {
                return Err(Error::WorkMemExceeded);
              }
              map.entry(key_buf.clone()).or_default()
            };
            if val.is_null() {
              group.has_null = true;
            } else if group.first.is_none() {
              used_byte = used_byte.saturating_add(row_work_mem_byte(slice::from_ref(&val)));
              group.first = Some(val);
            } else if group.second.is_none()
              && group
                .first
                .as_ref()
                .is_some_and(|first| cmp_datum(&val, first) != Ordering::Equal)
            {
              used_byte = used_byte.saturating_add(row_work_mem_byte(slice::from_ref(&val)));
              group.second = Some(val);
            }
            if used_byte > budget {
              return Err(Error::WorkMemExceeded);
            }
          }
          QuantifiedStrategy::Pattern(map) => {
            let group = if let Some(existing) = map.get_mut(key_buf.as_slice()) {
              existing
            } else {
              used_byte = used_byte
                .saturating_add(key_buf.len())
                .saturating_add(size_of::<PatternGroup>() + 32);
              if used_byte > budget {
                return Err(Error::WorkMemExceeded);
              }
              map.entry(key_buf.clone()).or_default()
            };
            if val.is_null() {
              group.has_null = true;
            } else if !group
              .val_li
              .iter()
              .any(|existing| cmp_datum(existing, &val) == Ordering::Equal)
            {
              used_byte = used_byte.saturating_add(row_work_mem_byte(slice::from_ref(&val)));
              if used_byte > budget {
                return Err(Error::WorkMemExceeded);
              }
              group.val_li.push(val);
            }
          }
        }
      }
    }
  }
  q.state = Some(Box::new(DecorrelatedQuantifiedState { strategy }));
  Ok(())
}

pub(super) fn probe_decorrelated_quantified<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  q: &DecorrelatedQuantified<B>,
  key: &[u8],
  left: &OwnedDatum,
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let Some(state) = q.state.as_ref() else {
    return Ok(OwnedDatum::Bool(q.all));
  };
  let (op, negated) = quantified_code_to_binary(q.op_code)?;
  match &state.strategy {
    QuantifiedStrategy::Extreme(map) => {
      let Some(group) = map.get(key) else {
        return Ok(OwnedDatum::Bool(q.all));
      };
      if left.is_null() {
        return Ok(OwnedDatum::Null);
      }
      // For `ANY`: `>`/`>=` check `min`; `<`/`<=` check `max`.
      // For `ALL`: `>`/`>=` check `max`; `<`/`<=` check `min`.
      let target = match (q.op_code, q.all) {
        (4 | 5, false) | (2 | 3, true) => group.min.as_ref(),
        (2 | 3, false) | (4 | 5, true) => group.max.as_ref(),
        _ => None,
      };
      let Some(bound) = target else {
        return Ok(OwnedDatum::Null);
      };
      let matched = eval_quantified_pair(left, bound, op, negated, SqlType::Unknown, ctx)?;
      match matched {
        Some(true) => Ok(if q.all {
          if group.has_null {
            OwnedDatum::Null
          } else {
            OwnedDatum::Bool(true)
          }
        } else {
          OwnedDatum::Bool(true)
        }),
        Some(false) => Ok(if q.all {
          OwnedDatum::Bool(false)
        } else if group.has_null {
          OwnedDatum::Null
        } else {
          OwnedDatum::Bool(false)
        }),
        None => Ok(OwnedDatum::Null),
      }
    }
    QuantifiedStrategy::TwoDistinct(map) => {
      let Some(group) = map.get(key) else {
        return Ok(OwnedDatum::Bool(q.all));
      };
      if left.is_null() {
        return Ok(OwnedDatum::Null);
      }
      let Some(first) = group.first.as_ref() else {
        return Ok(OwnedDatum::Null);
      };
      if group.second.is_some() {
        // With at least two distinct non-null values in S:
        // `= ALL` is always FALSE, `<> ANY` is always TRUE,
        // `= ANY` (if routed here) would need full set, `<> ALL` would need full set;
        // `= ANY` / `<> ALL` normally route to `DecorrelatedIn`.
        return match (q.op_code, q.all) {
          (0, true) => Ok(OwnedDatum::Bool(false)),
          (1, false) => Ok(OwnedDatum::Bool(true)),
          _ => Err(Error::Invalid(
            "unexpected equality quantifier in TwoDistinct",
          )),
        };
      }
      let eq = eval_quantified_pair(left, first, BinaryOp::Eq, false, SqlType::Unknown, ctx)?;
      match (q.op_code, q.all, eq) {
        (0, true, Some(true)) => Ok(if group.has_null {
          OwnedDatum::Null
        } else {
          OwnedDatum::Bool(true)
        }),
        (0, true, Some(false)) => Ok(OwnedDatum::Bool(false)),
        (1, false, Some(true)) => Ok(if group.has_null {
          OwnedDatum::Null
        } else {
          OwnedDatum::Bool(false)
        }),
        (1, false, Some(false)) => Ok(OwnedDatum::Bool(true)),
        _ => Ok(OwnedDatum::Null),
      }
    }
    QuantifiedStrategy::Pattern(map) => {
      let Some(group) = map.get(key) else {
        return Ok(OwnedDatum::Bool(q.all));
      };
      if left.is_null() {
        return Ok(OwnedDatum::Null);
      }
      let mut saw_null = group.has_null;
      for (step, cand) in group.val_li.iter().enumerate() {
        ctx.tick(step)?;
        match eval_quantified_pair(left, cand, op, negated, SqlType::Unknown, ctx)? {
          Some(true) if !q.all => return Ok(OwnedDatum::Bool(true)),
          Some(false) if q.all => return Ok(OwnedDatum::Bool(false)),
          Some(_) => {}
          None => saw_null = true,
        }
      }
      if saw_null {
        Ok(OwnedDatum::Null)
      } else {
        Ok(OwnedDatum::Bool(q.all))
      }
    }
  }
}

/// Evaluates `left <op> ANY/ALL (subquery)` row by row in bounded memory.
pub(crate) async fn quantified_probe_async<D: SqlDialect, P: SysViewHostSpi, B: KvClient>(
  left: &OwnedDatum,
  op_code: i32,
  all: bool,
  elem_ty: SqlType,
  child: &mut PhysExec<B>,
  ctx: &mut ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  let (op, negated) = quantified_code_to_binary(op_code)?;
  let mut saw_null = false;
  while let Some(chunk) = next_boxed(child, ctx).await? {
    ctx.checkpoint().await?;
    for (row_index, row) in chunk.row_iter().enumerate() {
      ctx.tick(row_index)?;
      let cand = row.first().unwrap_or(&OwnedDatum::Null);
      match eval_quantified_pair(left, cand, op, negated, elem_ty, ctx)? {
        Some(true) if !all => return Ok(OwnedDatum::Bool(true)),
        Some(false) if all => return Ok(OwnedDatum::Bool(false)),
        Some(_) => {}
        None => saw_null = true,
      }
    }
  }
  if saw_null {
    Ok(OwnedDatum::Null)
  } else {
    Ok(OwnedDatum::Bool(all))
  }
}
