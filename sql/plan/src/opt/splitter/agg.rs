//! Aggregate pushdown analysis.

use super::*;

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
  let mut two_stage = false;
  let mut mixed = false;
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
    if let Some(reason) = blacklist(item, plan, hint_li) {
      return reject(reason);
    }
    if !wire_exact(item.func, item.arg, plan) {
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
  // Mixed plain families share one hash table; two-stage families still merge
  // through their own partial columns.
  let partial = if mixed && !two_stage {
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

pub(crate) fn blacklist(
  item: &AggItem,
  plan: &PlanRef<'_>,
  hint_li: &[ColumnHint],
) -> Option<&'static str> {
  // The wire partial-aggregate encoder rejects every distinct item, so the
  // splitter must not advertise one as pushable.
  if item.distinct {
    return Some("DISTINCT aggregate");
  }
  if item.filter.is_some() {
    return Some("aggregate FILTER");
  }
  if let Some(arg) = item.arg
    && expr_blacklist(plan, arg, hint_li).is_some()
  {
    return Some("unsafe aggregate argument");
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
