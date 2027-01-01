//! Logical predicate pushdown through projections, aggregates, windows and
//! `UNION ALL` set operations.
//!
//! Only conjuncts whose evaluation is proven side-effect free and non-throwing
//! leave the upper `Filter`; every undecidable expression stays in place. The
//! rewrite copies changed nodes instead of mutating shared ones, so shared plan
//! subtrees and their side tables remain valid.

use anydb_expr::{ExprId, ExprNode, FuncId};
use anydb_sql_ir::{JoinKind, SetOpKind};
use ihash::{HashMap, HashSet};

use super::{
  expr_util::{binary_leakproof, conjunct_li, unary_leakproof, visit_expr},
  keyrange::is_lossless_widening_cast,
  reorder::remap::{ExprRemapper, and_conjunct_li},
};
use crate::ir::{PlanId, PlanIr, PlanNode, PlanRef, Slot, WindowNode};

/// Result of mapping the pushable conjuncts through one target node.
struct MappedPush {
  /// One `true` entry per original conjunct that was pushed.
  flags: Vec<bool>,
  /// Combined mapped predicate placed below the target.
  pred: ExprId,
}

/// Pushes safe conjunctive filters through `Project`, `Aggregate`, `Window`
/// and `UNION ALL` nodes.
///
/// Returns `true` when at least one filter moved. The rule is idempotent: a
/// second call on the rewritten plan returns `false`.
pub fn push_predicate_down(plan: &mut PlanIr) -> bool {
  if plan.node_li.is_empty() {
    return false;
  }
  let mut changed = false;
  loop {
    let root = plan.root;
    let mut ctx = RewriteCtx::default();
    let Some(new_root) = rewrite_node(plan, root, &mut ctx) else {
      break;
    };
    if new_root == root {
      break;
    }
    plan.root = new_root;
    changed = true;
  }
  changed
}

#[derive(Default)]
struct RewriteCtx {
  memo: HashMap<PlanId, PlanId>,
  active: HashSet<PlanId>,
}

fn rewrite_node(plan: &mut PlanIr, id: PlanId, ctx: &mut RewriteCtx) -> Option<PlanId> {
  if let Some(&new_id) = ctx.memo.get(&id) {
    return Some(new_id);
  }
  if !ctx.active.insert(id) {
    return Some(id);
  }
  if is_side_table_root(plan, id) {
    ctx.active.remove(&id);
    ctx.memo.insert(id, id);
    return Some(id);
  }
  let node = plan.node(id)?.clone();
  let out = match node {
    PlanNode::Filter { input, pred } => rewrite_filter(plan, id, input, pred, ctx)?,
    PlanNode::Project { input, item_li } => {
      let new_input = rewrite_node(plan, input, ctx)?;
      if new_input == input {
        id
      } else {
        plan
          .push_node(PlanNode::Project {
            input: new_input,
            item_li,
          })
          .ok()?
      }
    }
    PlanNode::Aggregate(mut agg) => {
      let new_input = rewrite_node(plan, agg.input, ctx)?;
      if new_input == agg.input {
        id
      } else {
        agg.input = new_input;
        plan.push_node(PlanNode::Aggregate(agg)).ok()?
      }
    }
    PlanNode::Window(mut win) => {
      let new_input = rewrite_node(plan, win.input, ctx)?;
      if new_input == win.input {
        id
      } else {
        win.input = new_input;
        plan.push_node(PlanNode::Window(win)).ok()?
      }
    }
    PlanNode::Sort { input, key_li } => {
      let new_input = rewrite_node(plan, input, ctx)?;
      if new_input == input {
        id
      } else {
        plan
          .push_node(PlanNode::Sort {
            input: new_input,
            key_li,
          })
          .ok()?
      }
    }
    PlanNode::Limit {
      input,
      limit,
      offset,
      ties,
    } => {
      let new_input = rewrite_node(plan, input, ctx)?;
      if new_input == input {
        id
      } else {
        plan
          .push_node(PlanNode::Limit {
            input: new_input,
            limit,
            offset,
            ties,
          })
          .ok()?
      }
    }
    PlanNode::Distinct { input, on_li } => {
      let new_input = rewrite_node(plan, input, ctx)?;
      if new_input == input {
        id
      } else {
        plan
          .push_node(PlanNode::Distinct {
            input: new_input,
            on_li,
          })
          .ok()?
      }
    }
    PlanNode::SetOp {
      op,
      all,
      left,
      right,
    } => {
      let new_left = rewrite_node(plan, left, ctx)?;
      let new_right = rewrite_node(plan, right, ctx)?;
      if new_left == left && new_right == right {
        id
      } else {
        plan
          .push_node(PlanNode::SetOp {
            op,
            all,
            left: new_left,
            right: new_right,
          })
          .ok()?
      }
    }
    PlanNode::Join(mut join) => {
      let new_left = rewrite_node(plan, join.left, ctx)?;
      let new_right = rewrite_node(plan, join.right, ctx)?;
      if new_left == join.left && new_right == join.right {
        id
      } else {
        join.left = new_left;
        join.right = new_right;
        plan.push_node(PlanNode::Join(join)).ok()?
      }
    }
    PlanNode::Lateral { input, depth } => {
      let new_input = rewrite_node(plan, input, ctx)?;
      if new_input == input {
        id
      } else {
        plan
          .push_node(PlanNode::Lateral {
            input: new_input,
            depth,
          })
          .ok()?
      }
    }
    PlanNode::CteRef(input) => {
      let new_input = rewrite_node(plan, input, ctx)?;
      if new_input == input {
        id
      } else {
        plan.push_node(PlanNode::CteRef(new_input)).ok()?
      }
    }
    PlanNode::Explain(mut explain) => {
      let new_input = rewrite_node(plan, explain.input, ctx)?;
      if new_input == explain.input {
        id
      } else {
        explain.input = new_input;
        plan.push_node(PlanNode::Explain(explain)).ok()?
      }
    }
    _ => id,
  };
  ctx.active.remove(&id);
  ctx.memo.insert(id, out);
  Some(out)
}

/// Whether `id` carries side metadata keyed by its node id.
///
/// Recreating such a node would orphan its side table, and recursive CTEs must
/// never be rewritten through their back edge.
pub(super) fn is_side_table_root(plan: &PlanIr, id: PlanId) -> bool {
  plan.recursive_cte_ref(id).is_some()
    || plan.sequence_of(id).is_some()
    || plan.hierarchy_of(id).is_some()
    || plan.cte_of(id).is_some()
    || plan.dml_cte_li.iter().any(|(root, _)| *root == id)
}

fn rewrite_filter(
  plan: &mut PlanIr,
  id: PlanId,
  input: PlanId,
  pred: ExprId,
  ctx: &mut RewriteCtx,
) -> Option<PlanId> {
  let new_input = rewrite_node(plan, input, ctx)?;
  if let Some((pushed_root, flags)) = try_push_through(plan, new_input, pred) {
    let conj_li = conjunct_li(&plan.as_ref(), pred);
    let mut remain_li = Vec::new();
    for (index, &conj) in conj_li.iter().enumerate() {
      if !flags.get(index).copied().unwrap_or(false) {
        remain_li.push(conj);
      }
    }
    if remain_li.is_empty() {
      return Some(pushed_root);
    }
    let remain_pred = and_conjunct_li(plan, &remain_li)?;
    return plan
      .push_node(PlanNode::Filter {
        input: pushed_root,
        pred: remain_pred,
      })
      .ok();
  }
  if new_input == input {
    Some(id)
  } else {
    plan
      .push_node(PlanNode::Filter {
        input: new_input,
        pred,
      })
      .ok()
  }
}

fn try_push_through(
  plan: &mut PlanIr,
  target_id: PlanId,
  pred: ExprId,
) -> Option<(PlanId, Vec<bool>)> {
  let conj_li = conjunct_li(&plan.as_ref(), pred);
  if conj_li.is_empty() {
    return None;
  }
  let safe_li: Vec<bool> = {
    let plan_ref = plan.as_ref();
    conj_li
      .iter()
      .map(|&expr| is_pushdown_safe_expr(&plan_ref, expr))
      .collect()
  };
  if !safe_li.iter().any(|&safe| safe) {
    return None;
  }
  if plan.sequence_of(target_id).is_some()
    || plan.hierarchy_of(target_id).is_some()
    || plan.cte_of(target_id).is_some()
    || plan.dml_cte_li.iter().any(|(root, _)| *root == target_id)
  {
    return None;
  }

  match plan.node(target_id)?.clone() {
    PlanNode::Project { input, item_li } => {
      let items = plan
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)?
        .to_vec();
      let slot_map = {
        let plan_ref = plan.as_ref();
        if items
          .iter()
          .any(|item| project_item_opaque(&plan_ref, item.expr))
        {
          return None;
        }
        let mut map = Vec::with_capacity(items.len());
        for item in &items {
          match plan_ref.expr.node(item.expr) {
            Some(ExprNode::Column(slot)) => map.push(Some(*slot)),
            _ => map.push(None),
          }
        }
        map
      };
      let mapped = map_push(plan, &conj_li, &safe_li, &slot_map, false)?;
      let filter_id = plan
        .push_node(PlanNode::Filter {
          input,
          pred: mapped.pred,
        })
        .ok()?;
      let new_target = plan
        .push_node(PlanNode::Project {
          input: filter_id,
          item_li,
        })
        .ok()?;
      Some((new_target, mapped.flags))
    }
    PlanNode::Aggregate(agg) => {
      if !agg.grouping_set_li.is_empty() || agg.group_li.is_empty() {
        return None;
      }
      let group_len = (agg.group_li.end - agg.group_li.start) as usize;
      let agg_len = (agg.agg_li.end - agg.agg_li.start) as usize;
      let slot_map = {
        let plan_ref = plan.as_ref();
        let group_expr_li = plan_ref
          .expr_ref_li
          .get(agg.group_li.start as usize..agg.group_li.end as usize)?;
        let mut map = vec![None; group_len + agg_len];
        for (index, &expr) in group_expr_li.iter().enumerate() {
          if let Some(ExprNode::Column(slot)) = plan_ref.expr.node(expr) {
            map[index] = Some(*slot);
          }
        }
        map
      };
      let mapped = map_push(plan, &conj_li, &safe_li, &slot_map, true)?;
      let filter_id = plan
        .push_node(PlanNode::Filter {
          input: agg.input,
          pred: mapped.pred,
        })
        .ok()?;
      let mut new_agg = agg;
      new_agg.input = filter_id;
      let new_target = plan.push_node(PlanNode::Aggregate(new_agg)).ok()?;
      Some((new_target, mapped.flags))
    }
    PlanNode::Window(win) => {
      let common_li = common_partition_li(&plan.as_ref(), &win)?;
      if common_li.is_empty() {
        return None;
      }
      let window_cnt = (win.window_li.end - win.window_li.start) as usize;
      let mut slot_map = vec![None; win.input_col_len as usize + window_cnt];
      for slot in common_li {
        if let Some(entry) = slot_map.get_mut(slot as usize) {
          *entry = Some(slot);
        }
      }
      let mapped = map_push(plan, &conj_li, &safe_li, &slot_map, true)?;
      let filter_id = plan
        .push_node(PlanNode::Filter {
          input: win.input,
          pred: mapped.pred,
        })
        .ok()?;
      let mut new_win = win;
      new_win.input = filter_id;
      let new_target = plan.push_node(PlanNode::Window(new_win)).ok()?;
      Some((new_target, mapped.flags))
    }
    PlanNode::SetOp {
      op,
      all,
      left,
      right,
    } => {
      if op != SetOpKind::Union || !all || plan.recursive_cte_ref(target_id).is_some() {
        return None;
      }
      let width = {
        let plan_ref = plan.as_ref();
        let left_width = node_width(&plan_ref, left)?;
        let right_width = node_width(&plan_ref, right)?;
        if left_width != right_width {
          return None;
        }
        u32::try_from(left_width).ok()?
      };
      let slot_map: Vec<Option<u32>> = (0..width).map(Some).collect();
      let mapped = map_push(plan, &conj_li, &safe_li, &slot_map, false)?;
      let left_filter = plan
        .push_node(PlanNode::Filter {
          input: left,
          pred: mapped.pred,
        })
        .ok()?;
      let right_filter = plan
        .push_node(PlanNode::Filter {
          input: right,
          pred: mapped.pred,
        })
        .ok()?;
      let new_target = plan
        .push_node(PlanNode::SetOp {
          op,
          all,
          left: left_filter,
          right: right_filter,
        })
        .ok()?;
      Some((new_target, mapped.flags))
    }
    PlanNode::Join(mut join)
      if matches!(
        join.kind,
        JoinKind::Semi
          | JoinKind::AntiSemi
          | JoinKind::Left
          | JoinKind::LeftOuterSemi
          | JoinKind::AntiLeftOuterSemi
      ) =>
    {
      let left_width = node_width(&plan.as_ref(), join.left)?;
      let width_u32 = u32::try_from(left_width).ok()?;
      let slot_map: Vec<Option<u32>> = (0..width_u32).map(Some).collect();
      let mapped = map_push(plan, &conj_li, &safe_li, &slot_map, false)?;
      let new_left = match plan.node(join.left).cloned() {
        Some(PlanNode::Filter {
          input: inner,
          pred: inner_pred,
        }) => {
          let merged = and_conjunct_li(plan, &[inner_pred, mapped.pred])?;
          plan
            .push_node(PlanNode::Filter {
              input: inner,
              pred: merged,
            })
            .ok()?
        }
        _ => plan
          .push_node(PlanNode::Filter {
            input: join.left,
            pred: mapped.pred,
          })
          .ok()?,
      };
      join.left = new_left;
      Some((plan.push_node(PlanNode::Join(join)).ok()?, mapped.flags))
    }
    _ => None,
  }
}

fn map_push(
  plan: &mut PlanIr,
  conj_li: &[ExprId],
  safe_li: &[bool],
  slot_map: &[Option<u32>],
  require_column: bool,
) -> Option<MappedPush> {
  let mut flags = vec![false; conj_li.len()];
  let empty_map: HashMap<PlanId, PlanId> = HashMap::default();
  let mut remapped_outer = HashSet::default();
  let mut remapper = ExprRemapper::default();
  let mut pushed_li = Vec::new();
  for (index, &conj) in conj_li.iter().enumerate() {
    if !safe_li.get(index).copied().unwrap_or(false) {
      continue;
    }
    let eligible = {
      let plan_ref = plan.as_ref();
      conjunct_columns_mapped(&plan_ref, conj, slot_map, require_column)
    };
    if !eligible {
      continue;
    }
    let Some(mapped) = remapper.remap_opt(plan, conj, slot_map, &empty_map, &mut remapped_outer)
    else {
      continue;
    };
    flags[index] = true;
    pushed_li.push(mapped);
  }
  let pred = and_conjunct_li(plan, &pushed_li)?;
  Some(MappedPush { flags, pred })
}

fn conjunct_columns_mapped(
  plan: &PlanRef<'_>,
  expr: ExprId,
  slot_map: &[Option<u32>],
  require_column: bool,
) -> bool {
  let mut has_column = false;
  let mut stack = vec![expr];
  while let Some(id) = stack.pop() {
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
      ExprNode::Column(slot) => {
        has_column = true;
        if !slot_map.get(*slot as usize).is_some_and(Option::is_some) {
          return false;
        }
      }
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
        let Some(arg_li) = plan.expr.arg_slice(when_li.clone()) else {
          return false;
        };
        stack.extend(arg_li.iter().rev().copied());
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        let Some(arg_li) = plan.expr.arg_slice(range.clone()) else {
          return false;
        };
        stack.extend(arg_li.iter().rev().copied());
      }
      _ => {}
    }
  }
  !require_column || has_column
}

fn common_partition_li(plan: &PlanRef<'_>, win: &WindowNode) -> Option<Vec<u32>> {
  let ref_li = plan
    .window_ref_li
    .get(win.window_li.start as usize..win.window_li.end as usize)?;
  let mut common: Option<Vec<u32>> = None;
  for &item_index in ref_li {
    let item = plan.window_item(item_index)?;
    let partition_expr_li = plan
      .expr_ref_li
      .get(item.partition_li.start as usize..item.partition_li.end as usize)?;
    let mut set = Vec::new();
    for &expr in partition_expr_li {
      let Some(ExprNode::Column(slot)) = plan.expr.node(expr) else {
        return None;
      };
      if *slot >= win.input_col_len {
        return None;
      }
      if !set.contains(slot) {
        set.push(*slot);
      }
    }
    if set.is_empty() {
      return None;
    }
    common = Some(match common {
      None => set,
      Some(mut current) => {
        current.retain(|slot| set.contains(slot));
        current
      }
    });
  }
  let mut common = common?;
  common.sort_unstable();
  Some(common)
}

fn project_item_opaque(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut opaque = false;
  visit_expr(plan, root, &mut |id, node| {
    if opaque {
      return;
    }
    if plan.is_set_returning(id) {
      opaque = true;
      return;
    }
    match node {
      ExprNode::Param(slot) => {
        if matches!(plan.slot_li.get(*slot as usize), Some(Slot::Subquery(_))) {
          opaque = true;
        }
      }
      ExprNode::FuncCall { id, .. }
        if id.is_volatile() || *id == FuncId::ExtFunc || matches!(id, FuncId::SqlUdf(_)) =>
      {
        opaque = true;
      }
      ExprNode::SqlUdf(_) => opaque = true,
      _ => {}
    }
  });
  opaque
}

pub(crate) fn is_pushdown_safe_expr(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut safe = true;
  visit_expr(plan, root, &mut |id, node| {
    if !safe {
      return;
    }
    if plan.is_set_returning(id) {
      safe = false;
      return;
    }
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
      | ExprNode::Column(_)
      | ExprNode::And(..)
      | ExprNode::Or(..)
      | ExprNode::Not(_)
      | ExprNode::IsDistinct { .. }
      | ExprNode::Case { .. }
      | ExprNode::Coalesce(_)
      | ExprNode::NullIf(..) => {}
      ExprNode::Param(slot) => {
        if !matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Literal(_) | Slot::Param(_))
        ) {
          safe = false;
        }
      }
      ExprNode::Unary { op, .. } => {
        if !unary_leakproof(*op) {
          safe = false;
        }
      }
      ExprNode::Binary { op, .. } => {
        if !binary_leakproof(*op) {
          safe = false;
        }
      }
      ExprNode::Cast { arg, to, type_mod } => {
        if !is_lossless_widening_cast(plan.expr_ty(*arg).sql_type, *to, *type_mod) {
          safe = false;
        }
      }
      ExprNode::FuncCall { .. } | ExprNode::SqlUdf(_) => safe = false,
    }
  });
  safe
}

fn node_width(plan: &PlanRef<'_>, id: PlanId) -> Option<usize> {
  let mut active = HashSet::default();
  node_width_inner(plan, id, &mut active)
}

fn node_width_inner(plan: &PlanRef<'_>, id: PlanId, active: &mut HashSet<PlanId>) -> Option<usize> {
  if !active.insert(id) {
    return None;
  }
  let res = match plan.node(id)? {
    PlanNode::SingleRow => Some(0),
    PlanNode::Scan(scan) => {
      Some((scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len())
    }
    PlanNode::IndexScan(scan) => {
      Some((scan.col_li.end - scan.col_li.start) as usize + scan.sys_col_li.len())
    }
    PlanNode::Values(values) => Some(values.col_len as usize),
    PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
    PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => node_width_inner(plan, *input, active),
    PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
    PlanNode::Aggregate(agg) => Some(
      (agg.group_li.end - agg.group_li.start) as usize
        + (agg.agg_li.end - agg.agg_li.start) as usize,
    ),
    PlanNode::Window(win) => {
      Some(win.input_col_len as usize + (win.window_li.end - win.window_li.start) as usize)
    }
    PlanNode::Join(join) => match join.kind {
      JoinKind::Semi | JoinKind::AntiSemi => node_width_inner(plan, join.left, active),
      JoinKind::LeftOuterSemi | JoinKind::AntiLeftOuterSemi => {
        Some(node_width_inner(plan, join.left, active)? + 1)
      }
      _ => Some(
        node_width_inner(plan, join.left, active)? + node_width_inner(plan, join.right, active)?,
      ),
    },
    PlanNode::SetOp { left, .. } => node_width_inner(plan, *left, active),
    _ => None,
  };
  active.remove(&id);
  res
}
