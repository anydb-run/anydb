//! Aggregate pushdown analysis.

use anydb_expr::FuncId;
use ihash::{HashSet, HashSetExt};

use super::*;
use crate::opt::order::{PhysicalProperty, collect_eq_fixed};

/// Outcome of resolving and optionally reducing grouping expressions onto
/// pushable base column keys.
pub(crate) enum GroupReduce {
  /// Every grouping expression is pushable or functionally dependent on
  /// pushable base column keys.
  Ok {
    /// Deduplicated grouping keys to push into TiKV `PartialAgg`.
    pushed_li: Vec<ExprId>,
  },
  /// At least one grouping expression cannot be pushed or reduced.
  Err(&'static str),
}

/// Classifies one logical aggregate for TiKV pushdown.
pub fn analyze_aggregate(
  plan: &PlanRef<'_>,
  agg: &AggregateNode,
  hint_li: &[ColumnHint],
) -> AggAnalysis {
  analyze_aggregate_inner(plan, agg, hint_li, None)
}

/// Classifies one logical aggregate, optionally resolving `Project` output
/// slots through `proj_li` before checking grouping keys and distinct arguments.
pub(crate) fn analyze_aggregate_inner(
  plan: &PlanRef<'_>,
  agg: &AggregateNode,
  hint_li: &[ColumnHint],
  proj_li: Option<&[ExprId]>,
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
  let raw_group_li = group_expr_li(plan, agg);
  if let GroupReduce::Err(reason) = reduce_group_keys(plan, &raw_group_li, proj_li, |expr| {
    group_key_blacklist(plan, expr, hint_li)
  }) {
    return reject(reason);
  }
  let mut partial: Option<PartialAggKind> = None;
  let mut two_stage = false;
  let mut mixed = false;
  let mut distinct_expr: Option<ExprId> = None;
  for index in agg.agg_li.start..agg.agg_li.end {
    let Some(&agg_ref) = plan.agg_ref_li.get(index as usize) else {
      return reject("aggregate reference is missing");
    };
    let Some(item) = plan.agg_item_li.get(agg_ref as usize) else {
      return reject("aggregate item is missing");
    };
    if !pushable_agg(item.func) {
      return reject("aggregate family not pushable");
    }
    if !item.order_li.is_empty() {
      return reject("aggregate ORDER BY");
    }
    if item.distinct {
      if item.func != AggFunc::Count {
        return reject("DISTINCT aggregate");
      }
      if item.filter.is_some() {
        return reject("aggregate FILTER");
      }
      let Some(raw_arg) = item.arg else {
        return reject("DISTINCT aggregate");
      };
      let arg = match proj_li {
        Some(proj_li) => match resolve_agg_project_expr(plan, raw_arg, proj_li) {
          Some(resolved) => resolved,
          None => return reject("projection above scan cannot be inlined"),
        },
        None => raw_arg,
      };
      if let Some(reason) = group_key_blacklist(plan, arg, hint_li) {
        return reject(reason);
      }
      if let Some(prev) = distinct_expr
        && !expr_eq(plan, prev, arg)
      {
        return reject("multiple DISTINCT expressions");
      }
      distinct_expr = Some(arg);
      two_stage = true;
      continue;
    }
    if item.filter.is_some() {
      return reject("aggregate FILTER");
    }
    let resolved_arg = match (item.arg, proj_li) {
      (Some(raw_arg), Some(proj_li)) => match resolve_agg_operand(plan, raw_arg, proj_li) {
        Some(resolved) => Some(resolved),
        None => return reject("projection above scan cannot be inlined"),
      },
      (Some(raw_arg), None) => Some(ResolvedAggExpr::Existing(raw_arg)),
      (None, _) => None,
    };
    let resolved_delim = match (item.delim, proj_li) {
      (Some(raw_delim), Some(proj_li)) => match resolve_agg_operand(plan, raw_delim, proj_li) {
        Some(resolved) => Some(resolved),
        None => return reject("projection above scan cannot be inlined"),
      },
      (Some(raw_delim), None) => Some(ResolvedAggExpr::Existing(raw_delim)),
      (None, _) => None,
    };
    if let Some(arg) = &resolved_arg {
      let arg_unsafe = match arg {
        ResolvedAggExpr::Existing(id) => expr_blacklist(plan, *id, hint_li).is_some(),
        ResolvedAggExpr::Inlined(inlined) => {
          expr_blacklist(&inlined.as_plan_ref(plan), inlined.root, hint_li).is_some()
        }
      };
      if arg_unsafe {
        return reject("unsafe aggregate argument");
      }
    }
    if let Some(delim) = &resolved_delim {
      let delim_unsafe = match delim {
        ResolvedAggExpr::Existing(id) => expr_blacklist(plan, *id, hint_li).is_some(),
        ResolvedAggExpr::Inlined(inlined) => {
          expr_blacklist(&inlined.as_plan_ref(plan), inlined.root, hint_li).is_some()
        }
      };
      if delim_unsafe {
        return reject("unsafe string delimiter");
      }
    }
    let exact = match &resolved_arg {
      Some(ResolvedAggExpr::Existing(id)) => wire_exact(item.func, Some(*id), plan),
      Some(ResolvedAggExpr::Inlined(inlined)) => {
        wire_exact(item.func, Some(inlined.root), &inlined.as_plan_ref(plan))
      }
      None => wire_exact(item.func, None, plan),
    };
    if !exact {
      return reject("aggregate wire type is not exact");
    }
    let kind = match item.func {
      AggFunc::Avg => PartialAggKind::Avg,
      other => PartialAggKind::Plain(other),
    };
    two_stage |= kind == PartialAggKind::Avg;
    partial = match partial {
      Some(existing) if existing != kind => {
        // Different aggregates can share one partial pass when each family
        // is independently mergeable; the local final aggregate keeps the
        // per-item merge order.
        mixed = true;
        Some(existing)
      }
      Some(existing) => Some(existing),
      None => Some(kind),
    };
  }
  // Mixed aggregate families (including two-stage `AVG` combined with
  // `SUM`/`COUNT`/`MIN`/`MAX`) share one partial hash table; `two_stage`
  // remains `true` whenever `AVG` or `COUNT(DISTINCT)` is present. A pure
  // `COUNT(DISTINCT col)` plan uses `group_by_li` with an empty TiKV
  // `agg_func` list.
  let partial = if distinct_expr.is_some() || mixed {
    Some(PartialAggKind::PlainList)
  } else {
    partial
  };
  AggAnalysis {
    pushable: true,
    partial,
    two_stage,
    reason: None,
  }
}

/// Extracts the single resolved expression used by one or more
/// `COUNT(DISTINCT expr)` items in `agg`.
pub(crate) fn single_distinct_count_expr(
  plan: &PlanRef<'_>,
  agg: &AggregateNode,
  proj_li: Option<&[ExprId]>,
) -> Option<ExprId> {
  let mut found: Option<ExprId> = None;
  for index in agg.agg_li.start..agg.agg_li.end {
    let agg_ref = *plan.agg_ref_li.get(index as usize)?;
    let item = plan.agg_item_li.get(agg_ref as usize)?;
    if !item.distinct {
      continue;
    }
    if item.func != AggFunc::Count || item.filter.is_some() || !item.order_li.is_empty() {
      return None;
    }
    let raw_arg = item.arg?;
    let arg = match proj_li {
      Some(proj_li) => resolve_agg_project_expr(plan, raw_arg, proj_li)?,
      None => raw_arg,
    };
    match found {
      Some(prev) if !expr_eq(plan, prev, arg) => return None,
      Some(_) => {}
      None => found = Some(arg),
    }
  }
  found
}

/// Whether a pushed `PartialAgg` over a base `TableScan` may stream groups
/// instead of materializing a hash table.
///
/// Only the single global group (`group_by_li.is_empty()`) or a grouping key
/// set provably covered by the scan's declared physical prefix order in `desc`
/// direction (with equality-fixed columns skipped and no float/locale keys)
/// qualifies.
pub(crate) fn partial_agg_streamed(
  plan: &PlanRef<'_>,
  scan: Option<&ScanNode>,
  desc: bool,
  group_by_li: &[ExprId],
  filter_li: &[ExprId],
  hint_li: &[ColumnHint],
) -> bool {
  if group_by_li.is_empty() {
    return true;
  }
  let Some(scan) = scan else {
    return false;
  };
  if scan.order_li.is_empty() {
    return false;
  }
  let target_dir = if desc { SortDir::Desc } else { SortDir::Asc };
  let Some(col_slice) = plan
    .col_ref_li
    .get(scan.col_li.start as usize..scan.col_li.end as usize)
  else {
    return false;
  };
  let mut group_col_li = Vec::with_capacity(group_by_li.len());
  for &expr in group_by_li {
    if matches!(
      plan.expr_ty(expr).sql_type,
      SqlType::Float4 | SqlType::Float8
    ) || group_key_blacklist(plan, expr, hint_li).is_some()
    {
      return false;
    }
    let Some(ExprNode::Column(slot)) = plan.expr.node(expr) else {
      return false;
    };
    let Some(&col_id) = col_slice.get(*slot as usize) else {
      return false;
    };
    if !group_col_li.contains(&col_id) {
      group_col_li.push(col_id);
    }
  }
  let map: Vec<Option<ColId>> = col_slice.iter().copied().map(Some).collect();
  let mut fixed_li = Vec::new();
  for &pred in filter_li {
    collect_eq_fixed(plan, pred, &map, &mut fixed_li);
  }
  let req = PhysicalProperty::with_group_prefix(group_col_li, fixed_li);
  scan.order_li.iter().any(|order| {
    order
      .key_li
      .first()
      .is_some_and(|first| first.dir == target_dir)
      && PhysicalProperty::from_scan_order(order).satisfies(&req)
  })
}

/// Resolves grouping expressions (optionally through `proj_li`) and reduces
/// them onto pushable base column keys whenever every blocked expression is a
/// pure deterministic function of those base columns.
pub(crate) fn reduce_group_keys(
  plan: &PlanRef<'_>,
  raw_group_li: &[ExprId],
  proj_li: Option<&[ExprId]>,
  is_key_safe: impl Fn(ExprId) -> Option<&'static str>,
) -> GroupReduce {
  let mut resolved_li = Vec::with_capacity(raw_group_li.len());
  for &raw_expr in raw_group_li {
    let expr = match proj_li {
      Some(proj_li) => match resolve_agg_project_expr(plan, raw_expr, proj_li) {
        Some(resolved) => resolved,
        None => return GroupReduce::Err("projection above scan cannot be inlined"),
      },
      None => raw_expr,
    };
    resolved_li.push(expr);
  }
  let mut base_col_set = HashSet::new();
  let mut safe_li = Vec::with_capacity(resolved_li.len());
  let mut first_err: Option<&'static str> = None;
  for &expr in &resolved_li {
    match is_key_safe(expr) {
      None => {
        if let Some(ExprNode::Column(col)) = plan.expr.node(expr) {
          base_col_set.insert(*col);
        }
        safe_li.push(None);
      }
      Some(reason) => {
        if first_err.is_none() {
          first_err = Some(reason);
        }
        safe_li.push(Some(reason));
      }
    }
  }
  let Some(err_reason) = first_err else {
    return GroupReduce::Ok {
      pushed_li: resolved_li,
    };
  };
  if base_col_set.is_empty() {
    return GroupReduce::Err(err_reason);
  }
  let mut pushed_li: Vec<ExprId> = Vec::with_capacity(base_col_set.len());
  let mut seen_col_set = HashSet::with_capacity(base_col_set.len());
  for (&expr, &err) in resolved_li.iter().zip(safe_li.iter()) {
    if let Some(ExprNode::Column(col)) = plan.expr.node(expr) {
      if let Some(reason) = err {
        return GroupReduce::Err(reason);
      }
      if seen_col_set.insert(*col) {
        pushed_li.push(expr);
      }
    } else if is_func_dep_on_cols(plan, expr, &base_col_set) {
      // Derived expression is uniquely determined by `base_col_set`; omit it
      // from the pushed key and recompute it locally after merging.
    } else if let Some(reason) = err {
      return GroupReduce::Err(reason);
    } else if !pushed_li.iter().any(|&kept| expr_eq(plan, kept, expr)) {
      pushed_li.push(expr);
    }
  }
  GroupReduce::Ok { pushed_li }
}

/// Whether `root` is a pure deterministic scalar expression that references at
/// least one column and whose column references are all contained in
/// `base_col_set`.
pub(crate) fn is_func_dep_on_cols(
  plan: &PlanRef<'_>,
  root: ExprId,
  base_col_set: &HashSet<u32>,
) -> bool {
  let mut ok = true;
  let mut saw_col = false;
  visit_expr(plan, root, &mut |id, node| {
    if !ok {
      return;
    }
    if plan.is_set_returning(id) {
      ok = false;
      return;
    }
    match node {
      ExprNode::Column(slot) => {
        if !base_col_set.contains(slot) {
          ok = false;
          return;
        }
        saw_col = true;
      }
      ExprNode::Param(slot) => {
        if !matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Literal(_) | Slot::Param(_))
        ) {
          ok = false;
        }
      }
      ExprNode::FuncCall { id: func_id, .. } => {
        if func_id.is_volatile()
          || *func_id == FuncId::ExtFunc
          || matches!(func_id, FuncId::SqlUdf(_))
        {
          ok = false;
        }
      }
      ExprNode::SqlUdf(_) => ok = false,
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
      | ExprNode::Unary { .. }
      | ExprNode::Binary { .. }
      | ExprNode::And(..)
      | ExprNode::Or(..)
      | ExprNode::Not(_)
      | ExprNode::IsDistinct { .. }
      | ExprNode::Case { .. }
      | ExprNode::Coalesce(_)
      | ExprNode::NullIf(..)
      | ExprNode::Cast { .. } => {}
    }
  });
  ok && saw_col
}

/// Resolves an expression over a direct `Project`'s output slots into an
/// existing `ExprId` over raw scan slots.
pub(crate) fn resolve_agg_project_expr(
  plan: &PlanRef<'_>,
  expr: ExprId,
  proj_li: &[ExprId],
) -> Option<ExprId> {
  match plan.expr.node(expr)? {
    ExprNode::Column(slot) => proj_li.get(*slot as usize).copied(),
    _ if agg_expr_identity_on_project(plan, expr, proj_li) => Some(expr),
    _ => None,
  }
}

/// Whether every column slot referenced by `expr` maps to itself through
/// `proj_li`, so the expression means the exact same thing over raw scan slots.
pub(crate) fn agg_expr_identity_on_project(
  plan: &PlanRef<'_>,
  expr: ExprId,
  proj_li: &[ExprId],
) -> bool {
  let mut ok = true;
  visit_expr(plan, expr, &mut |_, node| {
    if !ok {
      return;
    }
    if let ExprNode::Column(slot) = node {
      let identity = proj_li
        .get(*slot as usize)
        .and_then(|item| plan.expr.node(*item))
        .is_some_and(|item_node| matches!(item_node, ExprNode::Column(src) if *src == *slot));
      if !identity {
        ok = false;
      }
    }
  });
  ok
}

/// Iterative structural equality check between two expressions in the same plan.
pub fn expr_eq(plan: &PlanRef<'_>, left: ExprId, right: ExprId) -> bool {
  let mut stack = vec![(left, right)];
  while let Some((a, b)) = stack.pop() {
    if a == b {
      continue;
    }
    let (Some(na), Some(nb)) = (plan.expr.node(a), plan.expr.node(b)) else {
      return false;
    };
    match (na, nb) {
      (ExprNode::Null, ExprNode::Null) => {}
      (ExprNode::Bool(x), ExprNode::Bool(y)) if x == y => {}
      (ExprNode::Int1(x), ExprNode::Int1(y)) if x == y => {}
      (ExprNode::Uint1(x), ExprNode::Uint1(y)) if x == y => {}
      (ExprNode::Int2(x), ExprNode::Int2(y)) if x == y => {}
      (ExprNode::Uint2(x), ExprNode::Uint2(y)) if x == y => {}
      (ExprNode::Int4(x), ExprNode::Int4(y)) if x == y => {}
      (ExprNode::Uint4(x), ExprNode::Uint4(y)) if x == y => {}
      (ExprNode::Int8(x), ExprNode::Int8(y)) if x == y => {}
      (ExprNode::Uint8(x), ExprNode::Uint8(y)) if x == y => {}
      (ExprNode::Int128(x), ExprNode::Int128(y)) if x == y => {}
      (ExprNode::Uint128(x), ExprNode::Uint128(y)) if x == y => {}
      (ExprNode::Float4(x), ExprNode::Float4(y)) if x.to_bits() == y.to_bits() => {}
      (ExprNode::Float8(x), ExprNode::Float8(y)) if x.to_bits() == y.to_bits() => {}
      (ExprNode::Text(x), ExprNode::Text(y)) if x == y => {}
      (ExprNode::Bytea(x), ExprNode::Bytea(y)) if x == y => {}
      (ExprNode::Uuid(x), ExprNode::Uuid(y)) if x == y => {}
      (ExprNode::Column(x), ExprNode::Column(y)) if x == y => {}
      (ExprNode::Param(x), ExprNode::Param(y)) if x == y => {}
      (
        ExprNode::Unary {
          op: op_a,
          arg: arg_a,
        },
        ExprNode::Unary {
          op: op_b,
          arg: arg_b,
        },
      ) if op_a == op_b => stack.push((*arg_a, *arg_b)),
      (
        ExprNode::Binary {
          op: op_a,
          left: la,
          right: ra,
        },
        ExprNode::Binary {
          op: op_b,
          left: lb,
          right: rb,
        },
      ) if op_a == op_b => {
        stack.push((*la, *lb));
        stack.push((*ra, *rb));
      }
      (ExprNode::And(la, ra), ExprNode::And(lb, rb))
      | (ExprNode::Or(la, ra), ExprNode::Or(lb, rb)) => {
        stack.push((*la, *lb));
        stack.push((*ra, *rb));
      }
      (ExprNode::Not(xa), ExprNode::Not(xb)) => stack.push((*xa, *xb)),
      (
        ExprNode::IsDistinct {
          left: la,
          right: ra,
          negated: na,
        },
        ExprNode::IsDistinct {
          left: lb,
          right: rb,
          negated: nb,
        },
      ) if na == nb => {
        stack.push((*la, *lb));
        stack.push((*ra, *rb));
      }
      (
        ExprNode::Cast {
          arg: aa,
          to: ta,
          type_mod: ma,
        },
        ExprNode::Cast {
          arg: ab,
          to: tb,
          type_mod: mb,
        },
      ) if ta == tb && ma == mb => stack.push((*aa, *ab)),
      (
        ExprNode::Case {
          when_li: wa,
          default: da,
        },
        ExprNode::Case {
          when_li: wb,
          default: db,
        },
      ) => {
        let (Some(sa), Some(sb)) = (
          plan.expr.arg_slice(wa.clone()),
          plan.expr.arg_slice(wb.clone()),
        ) else {
          return false;
        };
        if sa.len() != sb.len() {
          return false;
        }
        for (&ca, &cb) in sa.iter().zip(sb.iter()) {
          stack.push((ca, cb));
        }
        stack.push((*da, *db));
      }
      (ExprNode::FuncCall { id: fa, arg_li: ra }, ExprNode::FuncCall { id: fb, arg_li: rb })
        if fa == fb =>
      {
        let (Some(sa), Some(sb)) = (
          plan.expr.arg_slice(ra.clone()),
          plan.expr.arg_slice(rb.clone()),
        ) else {
          return false;
        };
        if sa.len() != sb.len() {
          return false;
        }
        for (&ca, &cb) in sa.iter().zip(sb.iter()) {
          stack.push((ca, cb));
        }
      }
      (ExprNode::Coalesce(ra), ExprNode::Coalesce(rb)) => {
        let (Some(sa), Some(sb)) = (
          plan.expr.arg_slice(ra.clone()),
          plan.expr.arg_slice(rb.clone()),
        ) else {
          return false;
        };
        if sa.len() != sb.len() {
          return false;
        }
        for (&ca, &cb) in sa.iter().zip(sb.iter()) {
          stack.push((ca, cb));
        }
      }
      (ExprNode::NullIf(la, ra), ExprNode::NullIf(lb, rb)) => {
        stack.push((*la, *lb));
        stack.push((*ra, *rb));
      }
      _ => return false,
    }
  }
  true
}

/// Explicit whitelist of aggregates TiKV can evaluate identically.
///
/// `var_pop` and `var_samp` are excluded on purpose: the TiKV wire protocol
/// carries a `(count, sum)` partial state only, so the splitter cannot hand a
/// variance partial to the coordinator without changing the encoding.
pub(crate) const fn pushable_agg(func: AggFunc) -> bool {
  matches!(
    func,
    AggFunc::Count | AggFunc::Sum | AggFunc::Avg | AggFunc::Min | AggFunc::Max
  )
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
          } else if !hint.is_numeric_pushable() {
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

pub(crate) fn expr_blacklist(
  plan: &PlanRef<'_>,
  root: ExprId,
  hint_li: &[ColumnHint],
) -> Option<()> {
  let hint = SchemaHint::new(hint_li, &[]);
  if expr_has_float(plan, root, &hint) || expr_has_locale(plan, root, &hint) {
    return Some(());
  }
  // Only leaves carry a declared precision. An arithmetic subtree is vetted
  // by `aggregate_pushdown_safe`, which runs the full pushdown policy and the
  // decimal guard over every slot hint; treating any computed `numeric` node
  // as unsafe here would reject every bounded decimal aggregate as well.
  let mut unsafe_expr = false;
  visit_expr(plan, root, &mut |id, node| {
    let ExprNode::Column(slot) = node else {
      return;
    };
    match hint_li.get(*slot as usize) {
      Some(hint) => {
        if !hint.is_numeric_pushable() {
          unsafe_expr = true;
        }
        if hint.collation == CollationHint::Locale {
          unsafe_expr = true;
        }
      }
      None if plan.expr_ty(id).sql_type == SqlType::Numeric => unsafe_expr = true,
      None => {}
    }
  });
  if unsafe_expr { Some(()) } else { None }
}

/// Whether the DAG encoder carries this aggregate with an exact partial state.
///
/// Floating arguments use the double partial state. Integer and decimal
/// arguments use a `NewDecimal` partial state, which matches the exact
/// accumulator type of `sum` and of the sum half of `avg`. Any other argument
/// type would lose precision or violate the wire type, so it stays local.
fn wire_exact(func: AggFunc, arg: Option<ExprId>, plan: &PlanRef<'_>) -> bool {
  match func {
    AggFunc::Sum | AggFunc::Avg => arg.is_some_and(|arg| {
      matches!(
        plan.expr_ty(arg).sql_type,
        SqlType::Float4
          | SqlType::Float8
          | SqlType::Int1
          | SqlType::Int2
          | SqlType::Int4
          | SqlType::Int8
          | SqlType::Uint1
          | SqlType::Uint2
          | SqlType::Uint4
          | SqlType::Uint8
          | SqlType::Oid
          | SqlType::Numeric
          | SqlType::Money
      )
    }),
    _ => true,
  }
}
