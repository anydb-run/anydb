//! Limit and Top-N pushdown across `UNION ALL` and order-preserving projects.
//!
//! A top-level `Limit` (or `Limit` over `Sort`) injects bounded local operators
//! into `UNION ALL` branches and below simple projections. The global `Sort`
//! and `Limit` stay in place so final ordering and `OFFSET` skipping are never
//! changed. `UNION DISTINCT`, `INTERSECT`, `EXCEPT`, recursive CTEs, `WITH
//! TIES`, non-constant bounds, non-simple projections and order-breaking casts
//! are rejected conservatively.

use core::ops::Range;

use anydb_base::SqlType;
use anydb_expr::{ExprId, ExprNode};
use anydb_sql_ir::{NullOrder, SetOpKind, SortDir};

use super::{reorder::is_lossless_cast, splitter::literal_u64};
use crate::ir::{ExprTy, PlanId, PlanIr, PlanNode, PlanRef, SortKey};

const COUNT_TY: ExprTy = ExprTy {
  sql_type: SqlType::Int8,
  nullable: false,
};

/// Local limit/Top-N requirement propagated into a plan subtree.
#[derive(Clone)]
struct LocalReq {
  budget: u64,
  sort: Option<Vec<SortKey>>,
}

/// Canonical ordering key for idempotency checks.
#[derive(Clone, Copy, PartialEq, Eq)]
struct KeySig {
  slot: u32,
  dir: SortDir,
  null_order: NullOrder,
}

/// Whether any reachable node looks like a `Limit`/`Top-N` pushdown candidate.
///
/// Callers can use this cheap structural check before cloning a shared plan
/// for [`push_limit_down`].
pub fn has_pushdown_candidate(plan: &PlanIr) -> bool {
  let plan_ref = plan.as_ref();
  plan.node_li.iter().any(|node| {
    let PlanNode::Limit {
      input,
      limit: Some(_),
      ties: None,
      ..
    } = node
    else {
      return false;
    };
    match plan_ref.node(*input) {
      Some(PlanNode::Sort {
        input: sort_input, ..
      }) => matches!(
        plan_ref.node(*sort_input),
        Some(
          PlanNode::Project { .. }
            | PlanNode::SetOp {
              op: SetOpKind::Union,
              all: true,
              ..
            }
        )
      ),
      Some(PlanNode::Project { .. })
      | Some(PlanNode::SetOp {
        op: SetOpKind::Union,
        all: true,
        ..
      }) => true,
      _ => false,
    }
  })
}

/// Pushes `Limit` and `Top-N` (`Limit { Sort }`) below `UNION ALL` branches and
/// order-preserving projections.
///
/// Returns `true` when at least one local limit/sort node was injected. The
/// rewrite is idempotent: already bounded branches are left untouched.
pub fn push_limit_down(plan: &mut PlanIr) -> bool {
  if plan.node_li.is_empty() {
    return false;
  }
  let limit_li: Vec<PlanId> = plan
    .node_li
    .iter()
    .enumerate()
    .filter_map(|(idx, node)| {
      if !matches!(node, PlanNode::Limit { .. }) {
        return None;
      }
      u32::try_from(idx).ok().map(PlanId)
    })
    .collect();
  if limit_li.is_empty() {
    return false;
  }
  let parent_cnt = parent_count(plan);
  let mut changed = false;
  for id in limit_li {
    changed |= push_one_limit(plan, id, &parent_cnt);
  }
  changed
}

fn push_one_limit(plan: &mut PlanIr, limit_id: PlanId, parent_cnt: &[u32]) -> bool {
  let Some(PlanNode::Limit {
    input,
    limit,
    offset,
    ties,
  }) = plan.node(limit_id).cloned()
  else {
    return false;
  };
  if ties.is_some() {
    return false;
  }
  let Some(budget) = limit_budget(plan, limit, offset) else {
    return false;
  };
  let Some(input_node) = plan.node(input).cloned() else {
    return false;
  };
  let can_plain_push = matches!(
    input_node,
    PlanNode::Project { .. }
      | PlanNode::SetOp {
        op: SetOpKind::Union,
        all: true,
        ..
      }
  );
  match input_node {
    PlanNode::Sort {
      input: sort_input,
      key_li,
    } => {
      let Some(keys) = sort_keys(plan, key_li) else {
        return false;
      };
      if keys.iter().any(|key| {
        !matches!(
          plan.expr_node_li.get(key.expr.index()),
          Some(ExprNode::Column(_))
        )
      }) {
        return false;
      }
      let req = LocalReq {
        budget,
        sort: Some(keys),
      };
      let Some((new_root, changed)) = inject(plan, sort_input, &req, parent_cnt) else {
        return false;
      };
      if changed
        && new_root != sort_input
        && let Some(PlanNode::Sort { input: slot, .. }) = plan.node_mut(input)
      {
        *slot = new_root;
      }
      changed
    }
    _ if can_plain_push => {
      let req = LocalReq { budget, sort: None };
      let Some((new_root, changed)) = inject(plan, input, &req, parent_cnt) else {
        return false;
      };
      if changed
        && new_root != input
        && let Some(PlanNode::Limit { input: slot, .. }) = plan.node_mut(limit_id)
      {
        *slot = new_root;
      }
      changed
    }
    _ => false,
  }
}

fn limit_budget(plan: &PlanIr, limit: Option<ExprId>, offset: Option<ExprId>) -> Option<u64> {
  let plan_ref = plan.as_ref();
  let limit = literal_u64(&plan_ref, limit?)?;
  let offset = match offset {
    Some(expr) => literal_u64(&plan_ref, expr)?,
    None => 0,
  };
  let budget = limit.saturating_add(offset);
  i64::try_from(budget).ok()?;
  Some(budget)
}

fn sort_keys(plan: &PlanIr, key_li: Range<u32>) -> Option<Vec<SortKey>> {
  let plan_ref = plan.as_ref();
  let slice = plan_ref
    .sort_key_li
    .get(key_li.start as usize..key_li.end as usize)?;
  if slice.is_empty() {
    return None;
  }
  Some(slice.to_vec())
}

fn parent_count(plan: &PlanIr) -> Vec<u32> {
  let mut cnt = vec![0u32; plan.node_li.len()];
  for node in &plan.node_li {
    match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => bump(&mut cnt, *input),
      PlanNode::Aggregate(agg) => bump(&mut cnt, agg.input),
      PlanNode::Window(win) => bump(&mut cnt, win.input),
      PlanNode::Join(join) => {
        bump(&mut cnt, join.left);
        bump(&mut cnt, join.right);
      }
      PlanNode::SetOp { left, right, .. } => {
        bump(&mut cnt, *left);
        bump(&mut cnt, *right);
      }
      PlanNode::Insert(insert) => {
        if let Some(source) = insert.source_plan {
          bump(&mut cnt, source);
        }
      }
      PlanNode::Update(update) => bump_range(plan, update.from_plan_li.clone(), &mut cnt),
      PlanNode::Delete(delete) => bump_range(plan, delete.using_plan_li.clone(), &mut cnt),
      PlanNode::Merge(merge) => bump(&mut cnt, merge.source),
      PlanNode::Copy(copy) => {
        if let Some(query) = copy.query {
          bump(&mut cnt, query);
        }
      }
      PlanNode::Explain(explain) => bump(&mut cnt, explain.input),
      _ => {}
    }
  }
  cnt
}

fn bump(cnt: &mut [u32], id: PlanId) {
  if let Some(slot) = cnt.get_mut(id.index()) {
    *slot = slot.saturating_add(1);
  }
}

fn bump_range(plan: &PlanIr, range: Range<u32>, cnt: &mut [u32]) {
  let Some(slice) = plan
    .plan_ref_li
    .get(range.start as usize..range.end as usize)
  else {
    return;
  };
  for &child in slice {
    bump(cnt, child);
  }
}

fn inject(
  plan: &mut PlanIr,
  id: PlanId,
  req: &LocalReq,
  parent_cnt: &[u32],
) -> Option<(PlanId, bool)> {
  if parent_cnt.get(id.index()).copied().unwrap_or(0) > 1 {
    return None;
  }
  let node = plan.node(id)?.clone();
  match node {
    PlanNode::SetOp {
      op: SetOpKind::Union,
      all: true,
      left,
      right,
    } => {
      if plan.recursive_cte_ref(id).is_some() {
        return None;
      }
      let (new_left, changed_left) = apply_at_target(plan, left, req, parent_cnt);
      let (new_right, changed_right) = apply_at_target(plan, right, req, parent_cnt);
      let changed = changed_left || changed_right;
      if changed && let Some(slot) = plan.node_mut(id) {
        *slot = PlanNode::SetOp {
          op: SetOpKind::Union,
          all: true,
          left: new_left,
          right: new_right,
        };
      }
      Some((id, changed))
    }
    PlanNode::Project { input, item_li } => {
      let col_map = project_col_map(&plan.as_ref(), item_li.clone())?;
      let mapped = map_sort_through_project(plan, req, &col_map)?;
      let (new_input, changed) = apply_at_target(plan, input, &mapped, parent_cnt);
      if changed && let Some(slot) = plan.node_mut(id) {
        *slot = PlanNode::Project {
          input: new_input,
          item_li,
        };
      }
      Some((id, changed))
    }
    _ => None,
  }
}

fn apply_at_target(
  plan: &mut PlanIr,
  id: PlanId,
  req: &LocalReq,
  parent_cnt: &[u32],
) -> (PlanId, bool) {
  if has_local_bound(plan, id, req) {
    return (id, false);
  }
  if let Some(result) = inject(plan, id, req, parent_cnt) {
    return result;
  }
  match wrap_local(plan, id, req) {
    Some(new_id) => (new_id, true),
    None => (id, false),
  }
}

fn wrap_local(plan: &mut PlanIr, input: PlanId, req: &LocalReq) -> Option<PlanId> {
  let input = match &req.sort {
    None => input,
    Some(keys) => {
      let start = plan.mark_sort_key();
      for key in keys {
        plan.push_sort_key(*key).ok()?;
      }
      let key_li = plan.sort_range_tail(start).ok()?;
      plan.push_node(PlanNode::Sort { input, key_li }).ok()?
    }
  };
  let limit = i64::try_from(req.budget).ok()?;
  let limit_expr = plan.push_expr(ExprNode::Int8(limit), COUNT_TY).ok()?;
  plan
    .push_node(PlanNode::Limit {
      input,
      limit: Some(limit_expr),
      offset: None,
      ties: None,
    })
    .ok()
}

fn has_local_bound(plan: &PlanIr, id: PlanId, req: &LocalReq) -> bool {
  let Some(PlanNode::Limit {
    input,
    limit: Some(limit_expr),
    offset,
    ties: None,
  }) = plan.node(id)
  else {
    return false;
  };
  let plan_ref = plan.as_ref();
  if literal_u64(&plan_ref, *limit_expr) != Some(req.budget) {
    return false;
  }
  if let Some(offset_expr) = offset
    && literal_u64(&plan_ref, *offset_expr) != Some(0)
  {
    return false;
  }
  let Some(keys) = req.sort.as_ref() else {
    return true;
  };
  let Some(PlanNode::Sort { key_li, .. }) = plan.node(*input) else {
    return false;
  };
  let Some(existing) = plan_ref
    .sort_key_li
    .get(key_li.start as usize..key_li.end as usize)
  else {
    return false;
  };
  let Some(req_sig_li) = keys
    .iter()
    .map(|key| key_sig(plan, key))
    .collect::<Option<Vec<_>>>()
  else {
    return false;
  };
  let Some(existing_sig_li) = existing
    .iter()
    .map(|key| key_sig(plan, key))
    .collect::<Option<Vec<_>>>()
  else {
    return false;
  };
  existing_sig_li == req_sig_li
}

fn key_sig(plan: &PlanIr, key: &SortKey) -> Option<KeySig> {
  let ExprNode::Column(slot) = plan.expr_node_li.get(key.expr.index())? else {
    return None;
  };
  Some(KeySig {
    slot: *slot,
    dir: key.dir,
    null_order: key.null_order,
  })
}

/// Resolves one project item to its underlying input column when it is a
/// simple column read or a chain of order-preserving casts over one column.
fn passthrough_col(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<(u32, ExprId)> {
  loop {
    match plan.expr.node(expr)? {
      ExprNode::Column(slot) => return Some((*slot, expr)),
      ExprNode::Cast { arg, to, .. } => {
        if !is_lossless_cast(plan.expr_ty(*arg).sql_type, *to) {
          return None;
        }
        expr = *arg;
      }
      _ => return None,
    }
  }
}

fn project_col_map(plan: &PlanRef<'_>, item_li: Range<u32>) -> Option<Vec<(u32, ExprId)>> {
  let items = plan
    .project_item_li
    .get(item_li.start as usize..item_li.end as usize)?;
  let mut out = Vec::with_capacity(items.len());
  for item in items {
    out.push(passthrough_col(plan, item.expr)?);
  }
  Some(out)
}

fn map_sort_through_project(
  plan: &PlanIr,
  req: &LocalReq,
  col_map: &[(u32, ExprId)],
) -> Option<LocalReq> {
  let sort = match &req.sort {
    None => None,
    Some(keys) => {
      let plan_ref = plan.as_ref();
      let mut out = Vec::with_capacity(keys.len());
      for key in keys {
        let Some(ExprNode::Column(slot)) = plan_ref.expr.node(key.expr) else {
          return None;
        };
        let (input_slot, col_expr) = *col_map.get(*slot as usize)?;
        match plan_ref.expr.node(col_expr) {
          Some(ExprNode::Column(actual)) if *actual == input_slot => {}
          _ => return None,
        }
        out.push(SortKey {
          expr: col_expr,
          dir: key.dir,
          null_order: key.null_order,
        });
      }
      Some(out)
    }
  };
  Some(LocalReq {
    budget: req.budget,
    sort,
  })
}
