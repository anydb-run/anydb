//! Pushdown analysis helpers shared by the splitter.

use super::*;

/// Builds the expression policy encoded by a dialect.
pub(crate) const fn dialect_eval_policy<D: SqlDialect>() -> EvalPolicy {
  EvalPolicy {
    empty_str_is_null: D::EMPTY_STR_IS_NULL,
    concat_null_propagates: D::CONCAT_NULL_PROPAGATES,
    div_by_zero_null: matches!(D::DIV_BY_ZERO, DivByZeroMode::NullWarning),
    overflow_saturate: matches!(D::OVERFLOW_MODE, OverflowMode::SaturateWarning),
  }
}

pub(crate) fn filter_cnt(state: &WalkState) -> u32 {
  u32::try_from(state.filter_li.len())
    .unwrap_or(u32::MAX)
    .saturating_add(state.above_filter_cnt)
}

pub(crate) fn needs_local_limit(state: &WalkState) -> bool {
  state.limit.is_some()
    || state.limit_non_const
    || state.offset_non_const
    || state.offset.unwrap_or(0) > 0
}

/// Null placement a forward or reverse primary-key scan produces.
pub(crate) const fn natural_scan_nulls(dir: SortDir) -> NullOrder {
  match dir {
    SortDir::Desc => NullOrder::Last,
    SortDir::Default | SortDir::Asc => NullOrder::First,
  }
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
) -> bool {
  let mut safe = true;
  visit_expr(plan, root, &mut |_, node| match node {
    ExprNode::Binary {
      op: BinaryOp::Div | BinaryOp::Mod,
      ..
    } => safe &= D::tikv_pushdown_safe(PushdownFeature::DivExpr),
    ExprNode::Binary {
      op: BinaryOp::Concat,
      ..
    } => safe &= D::tikv_pushdown_safe(PushdownFeature::ConcatExpr),
    ExprNode::Binary {
      op: BinaryOp::LikeInsensitive,
      ..
    } => safe &= D::tikv_pushdown_safe(PushdownFeature::CaseInsensitiveLike),
    ExprNode::Text("") => safe &= D::tikv_pushdown_safe(PushdownFeature::EmptyStringNull),
    ExprNode::Param(slot) => {
      if matches!(
        plan.slot_li.get(*slot as usize),
        Some(Slot::Literal(BoundValue::Text(text))) if text.is_empty()
      ) {
        safe &= D::tikv_pushdown_safe(PushdownFeature::EmptyStringNull);
      }
    }
    ExprNode::Uint1(_)
    | ExprNode::Uint2(_)
    | ExprNode::Uint4(_)
    | ExprNode::Uint8(_)
    | ExprNode::Uint128(_) => safe &= D::tikv_pushdown_safe(PushdownFeature::UnsignedInt),
    ExprNode::Cast { to, .. } if is_unsigned_type(*to) => {
      safe &= D::tikv_pushdown_safe(PushdownFeature::UnsignedInt);
    }
    ExprNode::Column(slot) => {
      if hint
        .column(*slot)
        .is_some_and(|col| is_unsigned_type(col.kind))
      {
        safe &= D::tikv_pushdown_safe(PushdownFeature::UnsignedInt);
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

/// Number of columns emitted when no projection sits above the scan.
pub(crate) fn out_col_cnt(state: &WalkState) -> usize {
  if state.out_ty_li.is_empty() {
    state.scan_col_cnt as usize
  } else {
    state.out_ty_li.len()
  }
}

/// Whether one binary operator can be evaluated without raising an error.
///
/// This is the conservative `LEAKPROOF` whitelist used in front of a
/// row-security barrier: arithmetic that can overflow or divide by zero,
/// pattern matching, concatenation and every user function stay out.
pub(crate) const fn binary_leakproof(op: BinaryOp) -> bool {
  matches!(
    op,
    BinaryOp::Eq
      | BinaryOp::Ne
      | BinaryOp::Lt
      | BinaryOp::Le
      | BinaryOp::Gt
      | BinaryOp::Ge
      | BinaryOp::BitAnd
      | BinaryOp::BitOr
      | BinaryOp::BitXor
  )
}

/// Whether `expr` is safe to evaluate before a row-security predicate.
pub(crate) fn is_leakproof(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut safe = true;
  visit_expr(plan, root, &mut |_, node| match node {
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
    | ExprNode::Param(_) => {}
    ExprNode::Unary { op, .. } => {
      if !matches!(
        op,
        UnaryOp::Not
          | UnaryOp::IsNull
          | UnaryOp::IsNotNull
          | UnaryOp::IsTrue
          | UnaryOp::IsFalse
          | UnaryOp::IsUnknown
          | UnaryOp::BitNot
      ) {
        safe = false;
      }
    }
    ExprNode::Binary { op, .. } => safe &= binary_leakproof(*op),
    ExprNode::And(..) | ExprNode::Or(..) => {}
    ExprNode::Not(_) => {}
    ExprNode::IsDistinct { .. } => {}
    // Casts, `CASE`, `COALESCE`, `NULLIF` and every function call may raise.
    ExprNode::Cast { .. }
    | ExprNode::Case { .. }
    | ExprNode::Coalesce(_)
    | ExprNode::NullIf(..)
    | ExprNode::FuncCall { .. } => safe = false,
  });
  safe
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

/// Classifies one logical aggregate for TiKV pushdown.
pub fn analyze_aggregate(
  plan: &PlanRef<'_>,
  agg: &AggregateNode,
  hint_li: &[ColumnHint],
) -> AggAnalysis {
  let reject = |reason: &'static str| AggAnalysis {
    pushable: false,
    partial: None,
    two_stage: true,
    reason: Some(reason),
  };
  if !agg.grouping_set_li.is_empty() {
    return reject("GROUPING SETS, ROLLUP or CUBE");
  }
  for index in agg.group_li.start..agg.group_li.end {
    let Some(expr) = plan.expr_ref_li.get(index as usize) else {
      continue;
    };
    if let Some(reason) = group_key_blacklist(plan, *expr, hint_li) {
      return reject(reason);
    }
  }
  let mut partial: Option<PartialAggKind> = None;
  for index in agg.agg_li.start..agg.agg_li.end {
    let Some(&agg_ref) = plan.agg_ref_li.get(index as usize) else {
      continue;
    };
    let Some(item) = plan.agg_item_li.get(agg_ref as usize) else {
      continue;
    };
    if !pushable_agg(item.func) {
      return reject("aggregate family not pushable");
    }
    if !item.order_li.is_empty() {
      return reject("aggregate ORDER BY");
    }
    if let Some(reason) = blacklist(item, plan, hint_li) {
      return reject(reason);
    }
    let kind = match item.func {
      AggFunc::Avg => Some(PartialAggKind::Avg),
      AggFunc::VarPop => Some(PartialAggKind::VarPop),
      AggFunc::VarSamp => Some(PartialAggKind::VarSamp),
      other => Some(PartialAggKind::Plain(other)),
    };
    partial = match (partial, kind) {
      (Some(existing), Some(next)) if existing != next => {
        return reject("mixed partial aggregate families");
      }
      (Some(existing), _) => Some(existing),
      (None, next) => next,
    };
  }
  AggAnalysis {
    pushable: true,
    partial,
    two_stage: matches!(
      partial,
      Some(PartialAggKind::Avg | PartialAggKind::VarPop | PartialAggKind::VarSamp)
    ),
    reason: None,
  }
}

/// Explicit whitelist of aggregates TiKV can evaluate identically.
pub(crate) const fn pushable_agg(func: AggFunc) -> bool {
  matches!(
    func,
    AggFunc::Count
      | AggFunc::Sum
      | AggFunc::Avg
      | AggFunc::Min
      | AggFunc::Max
      | AggFunc::VarPop
      | AggFunc::VarSamp
  )
}

pub(crate) fn blacklist(
  item: &AggItem,
  plan: &PlanRef<'_>,
  hint_li: &[ColumnHint],
) -> Option<&'static str> {
  if item.distinct && !matches!(item.func, AggFunc::Min | AggFunc::Max) {
    return Some("DISTINCT aggregate");
  }
  if item.filter.is_some() {
    return Some("aggregate FILTER");
  }
  if let Some(arg) = item.arg
    && let Some(reason) = expr_agg_blacklist(plan, arg, hint_li)
  {
    return Some(reason);
  }
  if let Some(delim) = item.delim
    && expr_blacklist(plan, delim, hint_li).is_some()
  {
    return Some("unsafe string delimiter");
  }
  None
}

pub(crate) fn group_key_blacklist(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint_li: &[ColumnHint],
) -> Option<&'static str> {
  let mut reason = None;
  visit_expr(plan, root, &mut |id, node| {
    if reason.is_some() {
      return;
    }
    if let ExprNode::Column(slot) = node {
      match hint_li.get(*slot as usize) {
        Some(hint) => {
          if matches!(hint.kind, SqlType::Float4 | SqlType::Float8) {
            reason = Some("unverified stream aggregation over a float key");
          } else if hint.kind == SqlType::Numeric
            && !matches!(hint.numeric_prec, Some(prec) if prec <= 38)
          {
            reason = Some("numeric precision exceeds TiKV MyDecimal");
          } else if hint.collation == CollationHint::Locale {
            reason = Some("non-binary collation in stream aggregation");
          }
        }
        None if plan.expr_ty(id).sql_type == SqlType::Numeric => {
          reason = Some("numeric precision exceeds TiKV MyDecimal");
        }
        None => {}
      }
    }
    if reason.is_none()
      && matches!(plan.expr_ty(id).sql_type, SqlType::Float4 | SqlType::Float8)
      && !matches!(node, ExprNode::Column(_))
    {
      reason = Some("unverified stream aggregation over a float expression");
    }
  });
  reason
}

pub(crate) fn expr_agg_blacklist(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint_li: &[ColumnHint],
) -> Option<&'static str> {
  expr_blacklist(plan, root, hint_li).map(|_| "unsafe aggregate argument")
}

pub(crate) fn expr_blacklist(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint_li: &[ColumnHint],
) -> Option<()> {
  let mut unsafe_expr = false;
  visit_expr(plan, root, &mut |id, node| {
    if let ExprNode::Column(slot) = node {
      match hint_li.get(*slot as usize) {
        Some(hint) => {
          if hint.kind == SqlType::Numeric && !matches!(hint.numeric_prec, Some(prec) if prec <= 38)
          {
            unsafe_expr = true;
          }
          if hint.collation == CollationHint::Locale {
            unsafe_expr = true;
          }
        }
        None if plan.expr_ty(id).sql_type == SqlType::Numeric => unsafe_expr = true,
        None => {}
      }
    } else if plan.expr_ty(id).sql_type == SqlType::Numeric {
      unsafe_expr = true;
    }
  });
  if unsafe_expr { Some(()) } else { None }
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
      | ExprNode::Param(_) => {}
    }
  }
}

pub(crate) fn push_range(stack: &mut Vec<ExprId>, plan: &PlanRef<'_>, range: Range<u32>) {
  if let Some(args) = plan.expr.arg_slice(range) {
    stack.extend(args.iter().rev().copied());
  }
}

/// Extracts a `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)` top-N.
///
/// `RANK` and `DENSE_RANK` are intentionally excluded: ties can produce more
/// than `k` rows, so a per-partition truncation would drop valid rows.
pub fn detect_partition_top_n(
  plan: &PlanRef<'_>,
  window: &WindowNode,
  k: Option<u64>,
) -> Option<PartitionTopN> {
  let k = k?;
  if k == 0 || window.window_li.end.saturating_sub(window.window_li.start) != 1 {
    return None;
  }
  if let Some(index) = (window.window_li.start..window.window_li.end).next() {
    let window_ref = plan.window_ref_li.get(index as usize)?;
    let item: &WindowItem = plan.window_item_li.get(*window_ref as usize)?;
    if item.func != WindowFunc::RowNumber
      || item.partition_li.end <= item.partition_li.start
      || item.order_li.end <= item.order_li.start
    {
      return None;
    }
    let mut partition_by = Vec::new();
    for expr_index in item.partition_li.start..item.partition_li.end {
      let expr = plan.expr_ref_li.get(expr_index as usize)?;
      match plan.expr.node(*expr) {
        Some(ExprNode::Column(slot)) => partition_by.push(*slot),
        _ => return None,
      }
    }
    let mut order_li = Vec::new();
    for key_index in item.order_li.start..item.order_li.end {
      if let Some(key) = plan.sort_key_li.get(key_index as usize) {
        order_li.push(*key);
      }
    }
    return Some(PartitionTopN {
      partition_by,
      order_li,
      k,
    });
  }
  None
}

/// Resolves a sort key that projects a hidden item back to its expression.
pub(crate) fn resolve_sort_expr(plan: &PlanRef<'_>, input: PlanId, expr: ExprId) -> ExprId {
  let Some(ExprNode::Column(slot)) = plan.expr.node(expr) else {
    return expr;
  };
  let Some(PlanNode::Project { item_li, .. }) = plan.node(input) else {
    return expr;
  };
  let Some(index) = item_li.start.checked_add(*slot) else {
    return expr;
  };
  if index >= item_li.end {
    return expr;
  }
  plan
    .project_item_li
    .get(index as usize)
    .map_or(expr, |item| item.expr)
}

/// Extracts a vector `ORDER BY distance LIMIT k`.
pub fn detect_vector_top_n(
  plan: &PlanRef<'_>,
  sort_key_li: &[SortKey],
  k: Option<u64>,
) -> Option<VectorTopN> {
  let k = k?;
  let key = sort_key_li.first()?;
  if key.dir != SortDir::Asc {
    return None;
  }
  let metric = match plan.expr.node(key.expr)? {
    ExprNode::FuncCall { id, .. } if is_vector_metric(*id) => *id,
    _ => return None,
  };
  Some(VectorTopN { metric, k })
}

pub(crate) fn is_vector_metric(id: FuncId) -> bool {
  matches!(
    id,
    FuncId::VecL1Distance
      | FuncId::VecL2Distance
      | FuncId::VecCosineDistance
      | FuncId::VecNegativeInnerProduct
  )
}

pub(crate) fn window_limit(
  plan: &PlanRef<'_>,
  window: &WindowNode,
  filter_li: &[ExprId],
) -> Option<u64> {
  filter_li
    .iter()
    .find_map(|filter| partition_limit(plan, window, slice::from_ref(filter)))
    .or_else(|| {
      window
        .qualify
        .and_then(|qualify| qualify_limit(plan, qualify))
    })
}

pub(crate) fn qualify_limit(plan: &PlanRef<'_>, qualify: ExprId) -> Option<u64> {
  for conjunct in conjunct_li(plan, qualify) {
    let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(conjunct) else {
      continue;
    };
    if !matches!(op, BinaryOp::Le | BinaryOp::Lt) {
      continue;
    }
    // Only a bound parameter addresses the slot pool; a column slot is a
    // different namespace and must not be looked up here.
    let ExprNode::Param(slot) = plan.expr.node(*left)? else {
      continue;
    };
    if !matches!(plan.slot_li.get(*slot as usize), Some(Slot::Window(_))) {
      continue;
    }
    let Some(value) = literal_u64(plan, *right) else {
      continue;
    };
    return Some(if *op == BinaryOp::Lt {
      value.saturating_sub(1)
    } else {
      value
    });
  }
  None
}

pub(crate) fn partition_limit(
  plan: &PlanRef<'_>,
  window: &WindowNode,
  filter_li: &[ExprId],
) -> Option<u64> {
  for filter in filter_li {
    for conjunct in conjunct_li(plan, *filter) {
      let Some(ExprNode::Binary { op, left, right }) = plan.expr.node(conjunct) else {
        continue;
      };
      if !matches!(op, BinaryOp::Le | BinaryOp::Lt) {
        continue;
      }
      let Some(ExprNode::Column(slot)) = plan.expr.node(*left) else {
        continue;
      };
      if *slot < window.input_col_len {
        continue;
      }
      let Some(value) = literal_u64(plan, *right) else {
        continue;
      };
      return Some(if *op == BinaryOp::Lt {
        value.saturating_sub(1)
      } else {
        value
      });
    }
  }
  None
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
  let slot = scan.key_slot;
  if slot == u32::MAX {
    return Vec::new();
  }
  let index = scan
    .col_li
    .start
    .checked_add(slot)
    .filter(|index| *index < scan.col_li.end);
  index
    .and_then(|index| plan.col_ref_li.get(index as usize).copied())
    .map_or_else(Vec::new, |col| vec![col])
}

pub(crate) fn table_sort_ok<D: SqlDialect>(
  plan: &PlanRef<'_>,
  scan: &ScanNode,
  state: &WalkState,
) -> (bool, bool) {
  if state.sort_key_li.len() != 1 {
    return (false, false);
  }
  let key = state.sort_key_li[0];
  // The physical scan yields a fixed null placement; a differing requested
  // placement needs the local sort.
  let resolved = resolve_null_order::<D>(key.dir, key.null_order);
  if resolved != natural_scan_nulls(key.dir) {
    return (false, false);
  }
  let Some(ExprNode::Column(slot)) = plan.expr.node(key.expr) else {
    return (false, false);
  };
  if *slot != scan.key_slot || scan.key_slot == u32::MAX {
    return (false, false);
  }
  match key.dir {
    SortDir::Asc | SortDir::Default => (false, true),
    SortDir::Desc => (true, true),
  }
}

/// Whether every guard bit is proven by declared types and precisions.
pub(crate) fn guard_satisfied(
  guard: anydb_expr::PushdownGuard,
  plan: &PlanRef<'_>,
  hint: &SchemaHint<'_>,
  root: ExprId,
) -> bool {
  let allowed = PushdownGuard::NON_NAN_FLOAT
    .union(PushdownGuard::SAFE_NUMERIC)
    .union(PushdownGuard::SAFE_INTEGER_ARITH)
    .union(PushdownGuard::SAFE_INTEGER_DIV)
    .union(PushdownGuard::SAFE_FLOAT_ARITH)
    .union(PushdownGuard::SAFE_FLOAT_DIV);
  if !allowed.contains(guard) {
    return false;
  }
  // A subtree folded to an integer constant cannot overflow at run time, so
  // the arithmetic guards only have to constrain column-backed work.
  let constant = plan.expr.fold_i64(root).is_some();
  if guard.contains(PushdownGuard::NON_NAN_FLOAT) && expr_has_float(plan, root, hint) {
    return false;
  }
  if guard.contains(PushdownGuard::SAFE_NUMERIC) && expr_has_unsafe_numeric(plan, root, hint) {
    return false;
  }
  if (guard.contains(PushdownGuard::SAFE_INTEGER_ARITH)
    || guard.contains(PushdownGuard::SAFE_INTEGER_DIV)
    || guard.contains(PushdownGuard::SAFE_FLOAT_ARITH)
    || guard.contains(PushdownGuard::SAFE_FLOAT_DIV))
    && !constant
    && expr_has_arith(plan, root)
  {
    return false;
  }
  true
}

pub(crate) fn expr_has_arith(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut hit = false;
  visit_expr(plan, root, &mut |_id, node| {
    if matches!(
      node,
      ExprNode::Unary {
        op: UnaryOp::Neg | UnaryOp::BitNot | UnaryOp::Abs,
        ..
      } | ExprNode::Binary {
        op: BinaryOp::Add
          | BinaryOp::Sub
          | BinaryOp::Mul
          | BinaryOp::Div
          | BinaryOp::Mod
          | BinaryOp::Shl
          | BinaryOp::Shr,
        ..
      }
    ) {
      hit = true;
    }
  });
  hit
}

pub(crate) fn expr_has_float(plan: &PlanRef<'_>, root: ExprId, hint: &SchemaHint<'_>) -> bool {
  let mut has_float = false;
  visit_expr(plan, root, &mut |_id, node| {
    // Literal floats are already finite (a literal NaN stays local), so only
    // column and parameter operands can introduce a runtime NaN.
    let kind = match node {
      ExprNode::Column(slot) => hint.column(*slot).map(|item| item.kind),
      ExprNode::Param(slot) => hint.param(*slot).map(|item| item.kind),
      _ => None,
    };
    if matches!(kind, Some(SqlType::Float4 | SqlType::Float8)) {
      has_float = true;
    }
  });
  has_float
}

pub(crate) fn expr_has_unsafe_numeric(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint: &SchemaHint<'_>,
) -> bool {
  let mut unsafe_numeric = false;
  visit_expr(plan, root, &mut |id, node| match node {
    ExprNode::Column(slot) => {
      if let Some(item) = hint.column(*slot)
        && item.kind == SqlType::Numeric
        && !matches!(item.numeric_prec, Some(prec) if prec <= 38)
      {
        unsafe_numeric = true;
      }
    }
    ExprNode::Param(slot) => {
      if let Some(item) = hint.param(*slot)
        && item.kind == SqlType::Numeric
        && !matches!(item.numeric_prec, Some(prec) if prec <= 38)
      {
        unsafe_numeric = true;
      }
    }
    _ if plan.expr_ty(id).sql_type == SqlType::Numeric => unsafe_numeric = true,
    _ => {}
  });
  unsafe_numeric
}

/// Builds a runtime Bloom hint from a large static `IN (...)` list.
pub(crate) fn static_in_hint(
  plan: &PlanRef<'_>,
  filter: ExprId,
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
  if has_null || key_li.len() < 128 {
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
          Some(bytes) => key_li.push(bytes),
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
