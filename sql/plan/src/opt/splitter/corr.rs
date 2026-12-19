//! Correlated scalar aggregate partial pushdown analysis.

use super::*;

/// Rewritten filter list and grouped partial aggregate keys of one
/// correlated scalar aggregate node.
pub(crate) struct CorrAggPushdown {
  pub(crate) group_by_li: Vec<ExprId>,
  pub(crate) filter_li: Vec<ExprId>,
}

fn expr_has_outer(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut found = false;
  visit_expr(plan, root, &mut |_, node| {
    if let ExprNode::Param(slot) = node
      && matches!(plan.slot_li.get(*slot as usize), Some(Slot::OuterRef(_)))
    {
      found = true;
    }
  });
  found
}

fn expr_has_deep_outer(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut found = false;
  visit_expr(plan, root, &mut |_, node| {
    if let ExprNode::Param(slot) = node
      && matches!(plan.slot_li.get(*slot as usize), Some(Slot::OuterRef(reference)) if reference.depth != 1)
    {
      found = true;
    }
  });
  found
}

fn expr_has_subquery(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut found = false;
  visit_expr(plan, root, &mut |_, node| {
    if let ExprNode::Param(slot) = node
      && matches!(plan.slot_li.get(*slot as usize), Some(Slot::Subquery(_)))
    {
      found = true;
    }
  });
  found
}

fn expr_only_outer_depth1(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut has_outer = false;
  let mut bad = false;
  visit_expr(plan, root, &mut |_, node| match node {
    ExprNode::Column(_) => bad = true,
    ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize) {
      Some(Slot::OuterRef(reference)) if reference.depth == 1 => has_outer = true,
      Some(Slot::OuterRef(_) | Slot::Subquery(_)) => bad = true,
      _ => {}
    },
    _ => {}
  });
  !bad && has_outer
}

fn scalar_column(plan: &PlanRef<'_>, root: ExprId) -> Option<usize> {
  match plan.expr.node(root)? {
    ExprNode::Column(slot) => Some(*slot as usize),
    _ => None,
  }
}

/// Returns the aggregate node when `root` is the root of a decorrelated
/// scalar subquery whose top projection and limit/sort wrappers are safe to
/// strip.
pub(crate) fn scalar_agg_target(plan: &PlanRef<'_>, root: PlanId) -> Option<PlanId> {
  let is_scalar_root = plan.slot_li.iter().any(|slot| {
    matches!(
      slot,
      Slot::Subquery(reference)
        if reference.kind == SubqueryKind::Scalar && reference.plan == root
    )
  });
  if !is_scalar_root {
    return None;
  }
  let mut cur = root;
  loop {
    match plan.node(cur)? {
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        if ties.is_some() || offset.is_some() {
          return None;
        }
        if let Some(expr) = limit
          && literal_u64(plan, *expr)? == 0
        {
          return None;
        }
        cur = *input;
      }
      PlanNode::Sort { input, key_li } => {
        let key_slice = plan
          .sort_key_li
          .get(key_li.start as usize..key_li.end as usize)?;
        if !key_slice
          .iter()
          .all(|key| scalar_column(plan, key.expr).is_some())
        {
          return None;
        }
        cur = *input;
      }
      _ => break,
    }
  }
  if let Some(PlanNode::Project { input, item_li }) = plan.node(cur) {
    let item_slice = plan
      .project_item_li
      .get(item_li.start as usize..item_li.end as usize)?;
    let [item] = item_slice else {
      return None;
    };
    if expr_has_subquery(plan, item.expr) {
      return None;
    }
    if expr_has_outer(plan, item.expr) && expr_has_deep_outer(plan, item.expr) {
      return None;
    }
    cur = *input;
  }
  loop {
    match plan.node(cur)? {
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        if ties.is_some() || offset.is_some() {
          return None;
        }
        if let Some(expr) = limit
          && literal_u64(plan, *expr)? == 0
        {
          return None;
        }
        cur = *input;
      }
      PlanNode::Sort { input, .. } => cur = *input,
      _ => break,
    }
  }
  matches!(plan.node(cur), Some(PlanNode::Aggregate(_))).then_some(cur)
}

/// Classifies the filters of one correlated scalar aggregate inner scan,
/// removing correlated equality conjuncts from the pushed filter list and
/// returning their inner scan columns as the partial aggregate group keys.
pub(crate) fn corr_agg_pushdown(
  plan: &PlanRef<'_>,
  agg: &AggregateNode,
  expected_scan: Option<PlanId>,
) -> Option<CorrAggPushdown> {
  if agg.grouping_set_li.iter().any(|set| !set.is_empty()) {
    return None;
  }
  if let Some(having) = agg.having
    && (expr_has_outer(plan, having) || expr_has_subquery(plan, having))
  {
    return None;
  }
  let agg_ref_slice = plan
    .agg_ref_li
    .get(agg.agg_li.start as usize..agg.agg_li.end as usize)?;
  for &agg_ref in agg_ref_slice {
    let item = plan.agg_item_li.get(agg_ref as usize)?;
    for expr in [item.arg, item.delim, item.filter].into_iter().flatten() {
      if expr_has_outer(plan, expr) || expr_has_subquery(plan, expr) {
        return None;
      }
    }
  }
  let mut cur = agg.input;
  let mut filter_pred_li = Vec::new();
  while let Some(PlanNode::Filter { input, pred }) = plan.node(cur) {
    filter_pred_li.push(*pred);
    cur = *input;
  }
  let Some(PlanNode::Scan(_)) = plan.node(cur) else {
    return None;
  };
  if expected_scan != Some(cur) {
    return None;
  }
  let had_filter_nodes = !filter_pred_li.is_empty();
  if !had_filter_nodes {
    let Some(PlanNode::Scan(scan)) = plan.node(cur) else {
      return None;
    };
    let pred = scan.filter?;
    filter_pred_li.push(pred);
  } else if let Some(PlanNode::Scan(scan)) = plan.node(cur)
    && let Some(filter) = scan.filter
    && (expr_has_outer(plan, filter) || expr_has_subquery(plan, filter))
  {
    return None;
  }
  let mut inner_key_expr_li = Vec::new();
  let mut local_pred_li = Vec::new();
  let mut stack = filter_pred_li;
  while let Some(root) = stack.pop() {
    match plan.expr.node(root) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(_) => {
        if expr_has_subquery(plan, root) {
          return None;
        }
        if !expr_has_outer(plan, root) {
          local_pred_li.push(root);
          continue;
        }
        let Some(ExprNode::Binary {
          op: BinaryOp::Eq,
          left,
          right,
        }) = plan.expr.node(root)
        else {
          return None;
        };
        let left_outer = expr_has_outer(plan, *left);
        let right_outer = expr_has_outer(plan, *right);
        let inner_expr = if !left_outer
          && right_outer
          && !expr_has_subquery(plan, *left)
          && expr_only_outer_depth1(plan, *right)
        {
          *left
        } else if left_outer
          && !right_outer
          && !expr_has_subquery(plan, *right)
          && expr_only_outer_depth1(plan, *left)
        {
          *right
        } else {
          return None;
        };
        scalar_column(plan, inner_expr)?;
        inner_key_expr_li.push(inner_expr);
      }
      None => return None,
    }
  }
  if inner_key_expr_li.is_empty() {
    return None;
  }
  let group_slice = plan
    .expr_ref_li
    .get(agg.group_li.start as usize..agg.group_li.end as usize)?;
  for &g_expr in group_slice {
    if expr_has_outer(plan, g_expr) || expr_has_subquery(plan, g_expr) {
      return None;
    }
    let g_col = scalar_column(plan, g_expr)?;
    if !inner_key_expr_li
      .iter()
      .any(|&expr| scalar_column(plan, expr) == Some(g_col))
    {
      return None;
    }
  }
  let filter_li = if had_filter_nodes {
    let Some(PlanNode::Scan(scan)) = plan.node(cur) else {
      return None;
    };
    if scan.filter.is_some() && !local_pred_li.is_empty() {
      return None;
    }
    let mut out = local_pred_li;
    if let Some(filter) = scan.filter {
      out.push(filter);
    }
    out
  } else {
    local_pred_li
  };
  Some(CorrAggPushdown {
    group_by_li: inner_key_expr_li,
    filter_li,
  })
}
