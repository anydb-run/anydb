//! Pushdown analysis helpers shared by the splitter.

use super::*;
use crate::{
  ir::ScanOrder,
  opt::{
    keyrange::OR_CHAIN_LIMIT,
    order::{SortKeyQuery, collect_eq_fixed, order_satisfies, unwrap_slot},
  },
};

/// Builds the expression policy encoded by a dialect.
pub(crate) const fn dialect_eval_policy<D: SqlDialect>() -> EvalPolicy {
  EvalPolicy {
    empty_str_is_null: D::EMPTY_STR_IS_NULL,
    concat_null_propagates: D::CONCAT_NULL_PROPAGATES,
    concat_fn_null_propagates: D::CONCAT_FN_NULL_PROPAGATES,
    div_by_zero_null: matches!(D::DIV_BY_ZERO, DivByZeroMode::NullWarning),
    overflow_saturate: matches!(D::OVERFLOW_MODE, OverflowMode::SaturateWarning),
  }
}

/// Grouping expressions of one aggregate node.
pub(crate) fn group_expr_li(plan: &PlanRef<'_>, agg: &AggregateNode) -> Vec<ExprId> {
  plan
    .expr_ref_li
    .get(agg.group_li.start as usize..agg.group_li.end as usize)
    .map_or_else(Vec::new, <[ExprId]>::to_vec)
}

/// Null placement a forward or reverse primary-key scan produces.
pub(crate) const fn natural_scan_null(dir: SortDir) -> NullOrder {
  match dir {
    SortDir::Desc => NullOrder::Last,
    SortDir::Default | SortDir::Asc => NullOrder::First,
  }
}

/// Whether `ty` is a binary-order-preserving equi-join key type safe for
/// pushing a runtime filter into a probe-side TiKV `Selection`.
pub const fn supports_probe_runtime_filter(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Int1
      | SqlType::Int2
      | SqlType::Int4
      | SqlType::Int8
      | SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
      | SqlType::Uint8
      | SqlType::Oid
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::TimestampTz
  )
}

/// Whether `ty` is one of the unsigned integer widths.
pub(crate) const fn is_unsigned_type(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8 | SqlType::Uint128
  )
}

/// Whether `D` evaluates every operator in `root` identically inside TiKV.
pub(crate) fn dialect_pushdown_safe<D: SqlDialect>(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint: &SchemaHint<'_>,
  mode: SessionMode,
) -> bool {
  let mut safe = true;
  visit_expr(plan, root, &mut |_, node| match node {
    ExprNode::Binary {
      op: BinaryOp::Div | BinaryOp::Mod,
      ..
    } => safe &= D::tikv_pushdown_safe(PushdownFeature::DivExpr, mode),
    ExprNode::Binary {
      op: BinaryOp::Concat,
      ..
    } => safe &= D::tikv_pushdown_safe(PushdownFeature::ConcatExpr, mode),
    ExprNode::Binary {
      op: BinaryOp::LikeInsensitive,
      ..
    } => safe &= D::tikv_pushdown_safe(PushdownFeature::CaseInsensitiveLike, mode),
    ExprNode::Text("") => safe &= D::tikv_pushdown_safe(PushdownFeature::EmptyStringNull, mode),
    ExprNode::SqlUdf(_) => safe = false,
    ExprNode::Param(slot) => {
      if matches!(
        plan.slot_li.get(*slot as usize),
        Some(Slot::Literal(BoundValue::Text(text))) if text.is_empty()
      ) {
        safe &= D::tikv_pushdown_safe(PushdownFeature::EmptyStringNull, mode);
      }
    }
    ExprNode::Uint1(_)
    | ExprNode::Uint2(_)
    | ExprNode::Uint4(_)
    | ExprNode::Uint8(_)
    | ExprNode::Uint128(_) => safe &= D::tikv_pushdown_safe(PushdownFeature::UnsignedInt, mode),
    ExprNode::Cast { to, .. } if is_unsigned_type(*to) => {
      safe &= D::tikv_pushdown_safe(PushdownFeature::UnsignedInt, mode);
    }
    ExprNode::Column(slot) => {
      if hint
        .column(*slot)
        .is_some_and(|col| is_unsigned_type(col.kind))
      {
        safe &= D::tikv_pushdown_safe(PushdownFeature::UnsignedInt, mode);
      }
    }
    ExprNode::Null
    | ExprNode::Bool(_)
    | ExprNode::Int1(_)
    | ExprNode::Int2(_)
    | ExprNode::Int4(_)
    | ExprNode::Int8(_)
    | ExprNode::Int128(_)
    | ExprNode::Float4(_)
    | ExprNode::Float8(_)
    | ExprNode::Text(_)
    | ExprNode::Bytea(_)
    | ExprNode::Uuid(_)
    | ExprNode::Unary { .. }
    | ExprNode::Cast { .. }
    | ExprNode::And(..)
    | ExprNode::Or(..)
    | ExprNode::Not(_)
    | ExprNode::IsDistinct { .. }
    | ExprNode::Case { .. }
    | ExprNode::Coalesce(_)
    | ExprNode::NullIf(..)
    | ExprNode::FuncCall { .. }
    | ExprNode::Binary { .. } => {}
  });
  safe
}

pub(crate) fn out_col_cnt_of(out_ty_li: &[SqlType], scan_col_cnt: u32) -> usize {
  if out_ty_li.is_empty() {
    scan_col_cnt as usize
  } else {
    out_ty_li.len()
  }
}

/// Splits a conjunctive predicate into its top-level `AND` leaves.
pub fn conjunct_li(plan: &PlanRef<'_>, root: ExprId) -> Vec<ExprId> {
  let mut out = Vec::new();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*left);
        stack.push(*right);
      }
      Some(_) => out.push(id),
      None => {}
    }
  }
  out.reverse();
  out
}

/// Iterative pre-order expression traversal.
pub(crate) fn visit_expr(
  plan: &PlanRef<'_>,
  root: ExprId,
  visit: &mut impl FnMut(ExprId, &ExprNode),
) {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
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
        stack.push(*default);
        push_range(&mut stack, plan, when_li.clone());
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        push_range(&mut stack, plan, range.clone());
      }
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
      | ExprNode::Column(_)
      | ExprNode::Param(_)
      | ExprNode::SqlUdf(_) => {}
    }
  }
}

pub(crate) fn push_range(stack: &mut Vec<ExprId>, plan: &PlanRef<'_>, range: Range<u32>) {
  if let Some(arg_li) = plan.expr.arg_slice(range) {
    stack.extend(arg_li.iter().rev().copied());
  }
}

/// Handle columns of one index scan, taken from the tail of its column range.
pub(crate) fn handle_col_id_li(
  plan: &PlanRef<'_>,
  scan: &IndexScanNode,
  primary_col_id_len: u32,
) -> Vec<ColId> {
  let start = scan.col_li.start as usize;
  let end = scan.col_li.end as usize;
  let Some(col_li) = plan.col_ref_li.get(start..end) else {
    return Vec::new();
  };
  let keep = (primary_col_id_len as usize).min(col_li.len());
  col_li[col_li.len() - keep..].to_vec()
}

/// Handle columns of one table scan, aligned with the primary-key slot.
pub(crate) fn primary_col_id_li(plan: &PlanRef<'_>, scan: &ScanNode) -> Vec<ColId> {
  let Some(slot) = scan.key_slot else {
    return Vec::new();
  };
  let index = scan
    .col_li
    .start
    .checked_add(slot)
    .filter(|index| *index < scan.col_li.end);
  index
    .and_then(|index| plan.col_ref_li.get(index as usize).copied())
    .map_or_else(Vec::new, |col| vec![col])
}

/// Matches `sort_key_li` against any uniform-direction physical scan order in
/// `order_li`, returning `Some(desc)` when matched.
pub(crate) fn scan_sort_match<D: SqlDialect>(
  plan: &PlanRef<'_>,
  col_range: Range<u32>,
  filter: Option<ExprId>,
  order_li: &[ScanOrder],
  sort_key_li: &[SortKey],
  col_hint_li: Option<&[ColumnHint]>,
) -> Option<bool> {
  if sort_key_li.is_empty() || order_li.is_empty() {
    return None;
  }
  let col_slice = plan
    .col_ref_li
    .get(col_range.start as usize..col_range.end as usize)?;
  let map: Vec<Option<ColId>> = col_slice.iter().copied().map(Some).collect();
  let mut fixed_li = Vec::new();
  if let Some(pred) = filter {
    collect_eq_fixed(plan, pred, &map, &mut fixed_li);
  }
  let mut query_li = Vec::with_capacity(sort_key_li.len());
  for key in sort_key_li {
    let slot = unwrap_slot(plan, key.expr)?;
    let col_id = col_slice.get(slot).copied()?;
    let dir = if matches!(key.dir, SortDir::Desc) {
      SortDir::Desc
    } else {
      SortDir::Asc
    };
    let null_order = resolve_null_order::<D>(key.dir, key.null_order);
    let nullable = col_hint_li
      .and_then(|hints| hints.get(slot))
      .map_or_else(|| plan.expr_ty(key.expr).nullable, |hint| !hint.not_null);
    query_li.push(SortKeyQuery {
      col_id,
      dir,
      null_order,
      nullable,
    });
  }
  for order in order_li {
    let Some(first) = order.key_li.first() else {
      continue;
    };
    let dir = first.dir;
    if !order.key_li.iter().all(|k| k.dir == dir) {
      continue;
    }
    if order_satisfies(order, &query_li, &fixed_li) {
      return Some(dir == SortDir::Desc);
    }
  }
  None
}

pub(crate) fn table_sort_ok<D: SqlDialect>(
  plan: &PlanRef<'_>,
  scan: &ScanNode,
  sort_key_li: &[SortKey],
) -> (bool, bool) {
  if !scan.order_li.is_empty() {
    return scan_sort_match::<D>(
      plan,
      scan.col_li.clone(),
      scan.filter,
      &scan.order_li,
      sort_key_li,
      None,
    )
    .map_or((false, false), |desc| (desc, true));
  }
  if sort_key_li.len() != 1 {
    return (false, false);
  }
  let key = sort_key_li[0];
  // The physical scan yields a fixed null placement; a differing requested
  // placement needs the local sort.
  let resolved = resolve_null_order::<D>(key.dir, key.null_order);
  if resolved != natural_scan_null(key.dir) {
    return (false, false);
  }
  let Some(ExprNode::Column(slot)) = plan.expr.node(key.expr) else {
    return (false, false);
  };
  if Some(*slot) != scan.key_slot {
    return (false, false);
  }
  match key.dir {
    SortDir::Asc | SortDir::Default => (false, true),
    SortDir::Desc => (true, true),
  }
}

/// Row-per-range break-even ratio used when comparing discrete key-range seeks
/// against one sequential scan guarded by a static `IN` Bloom filter.
const BLOOM_ROWS_PER_RANGE: u64 = 2;

/// Decides whether a static `IN (...)` predicate should emit a runtime Bloom
/// filter hint instead of relying on discrete key-range pruning.
///
/// Shares [`OR_CHAIN_LIMIT`] with `keyrange::extract`: once the list or range
/// count reaches the ceiling, or when known scan cardinality makes one filtered
/// scan cheaper than `range_cnt` discrete seeks, Bloom pushdown wins.
pub(crate) fn in_list_prefers_bloom(
  key_cnt: usize,
  range_cnt: usize,
  est_row_cnt: Option<u64>,
) -> bool {
  if key_cnt == 0 {
    return false;
  }
  if range_cnt >= OR_CHAIN_LIMIT || key_cnt >= OR_CHAIN_LIMIT {
    return true;
  }
  match est_row_cnt {
    Some(rows) if range_cnt > 1 => {
      rows <= (range_cnt as u64).saturating_mul(BLOOM_ROWS_PER_RANGE)
    }
    _ => false,
  }
}

/// Builds a runtime Bloom hint from a static `IN (...)` list when cost favours
/// Bloom filtering over discrete range pruning.
pub(crate) fn static_in_hint(
  plan: &PlanRef<'_>,
  filter: ExprId,
  range_cnt: usize,
  ctx: &SplitterCtx,
) -> Option<RuntimeFilterHint> {
  if matches!(plan.expr.node(filter), Some(ExprNode::Not(_))) {
    return None;
  }
  let mut slot = None;
  let mut has_null = false;
  let mut key_li = Vec::new();
  if !collect_in_key(plan, filter, &mut slot, &mut has_null, &mut key_li) {
    return None;
  }
  if has_null || !in_list_prefers_bloom(key_li.len(), range_cnt, ctx.est_row_cnt) {
    return None;
  }
  let hint = slot.and_then(|slot| ctx.col_hint_li.get(slot as usize).copied());
  if hint.is_some_and(|item| item.collation == CollationHint::Locale) {
    return None;
  }
  let filter = FastLocalBloom::from_keys(&key_li).ok()?;
  Some(RuntimeFilterHint {
    kind: RuntimeFilterKind::StaticIn,
    sql_type: hint.map_or(SqlType::Int8, |item| item.kind),
    has_null,
    collation_is_binary: true,
    build_row_cnt: key_li.len() as u64,
    filter: Some(filter),
  })
}

pub(crate) fn collect_in_key(
  plan: &PlanRef<'_>,
  root: ExprId,
  slot: &mut Option<u32>,
  has_null: &mut bool,
  key_li: &mut Vec<Vec<u8>>,
) -> bool {
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::Or(left, right)) => {
        stack.push(*left);
        stack.push(*right);
      }
      Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) => {
        let (column_expr, column, value) = match (plan.expr.node(*left), plan.expr.node(*right)) {
          (Some(ExprNode::Column(column)), _) => (*left, *column, *right),
          (_, Some(ExprNode::Column(column))) => (*right, *column, *left),
          _ => return false,
        };
        match slot {
          Some(existing) if *existing != column => return false,
          Some(_) => {}
          None => *slot = Some(column),
        }
        if matches!(plan.expr.node(value), Some(ExprNode::Null)) {
          *has_null = true;
          continue;
        }
        let col_ty = plan.expr_ty(column_expr).sql_type;
        match literal_key_bytes(plan, col_ty, value) {
          Some(raw) => key_li.push(raw),
          None => return false,
        }
      }
      _ => return false,
    }
  }
  true
}

pub(crate) fn literal_u64(plan: &PlanRef<'_>, id: ExprId) -> Option<u64> {
  match plan.expr.node(id)? {
    ExprNode::Int1(value) => u64::try_from(*value).ok(),
    ExprNode::Uint1(value) => Some(u64::from(*value)),
    ExprNode::Int2(value) => u64::try_from(*value).ok(),
    ExprNode::Uint2(value) => Some(u64::from(*value)),
    ExprNode::Int4(value) => u64::try_from(*value).ok(),
    ExprNode::Uint4(value) => Some(u64::from(*value)),
    ExprNode::Int8(value) => u64::try_from(*value).ok(),
    ExprNode::Uint8(value) => Some(*value),
    ExprNode::Int128(value) => u64::try_from(value.get()).ok(),
    ExprNode::Uint128(value) => u64::try_from(value.get()).ok(),
    ExprNode::Cast { arg, .. } => literal_u64(plan, *arg),
    _ => None,
  }
}

/// Resolves a non-negative `u64` constant from a literal expression or bound
/// runtime parameter slot.
pub(crate) fn const_u64(
  plan: &PlanRef<'_>,
  param_value_li: &[OwnedDatum],
  id: ExprId,
) -> Option<u64> {
  if let Some(value) = literal_u64(plan, id) {
    return Some(value);
  }
  match plan.expr.node(id)? {
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize)? {
      Slot::Param(index) => match param_value_li.get(*index as usize)? {
        OwnedDatum::Int1(value) => u64::try_from(*value).ok(),
        OwnedDatum::Uint1(value) => Some(u64::from(*value)),
        OwnedDatum::Int2(value) => u64::try_from(*value).ok(),
        OwnedDatum::Uint2(value) => Some(u64::from(*value)),
        OwnedDatum::Int4(value) => u64::try_from(*value).ok(),
        OwnedDatum::Uint4(value) => Some(u64::from(*value)),
        OwnedDatum::Int8(value) => u64::try_from(*value).ok(),
        OwnedDatum::Uint8(value) => Some(*value),
        _ => None,
      },
      _ => None,
    },
    ExprNode::Cast { arg, .. } => const_u64(plan, param_value_li, *arg),
    _ => None,
  }
}
