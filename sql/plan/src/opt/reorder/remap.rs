//! Slot and outer-reference remapping for reordered join trees.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode};
use anydb_spi_type::SqlType;
use ihash::{HashMap, HashSet, HashSetExt};

use super::{
  super::expr_remap::{push_expr_copy, remap_arg_range},
  outer_remap::{remap_outer_ref_in_plan, remap_outer_ref_in_plan_opt},
};
use crate::ir::{AggItem, ExprTy, PlanId, PlanIr, Slot, SubqueryRef, WindowItem};

/// Boolean type used when building combined conjunction predicates.
pub(super) const BOOL_TY: ExprTy = ExprTy {
  sql_type: SqlType::Bool,
  nullable: true,
};

/// Remaps an expression tree when column slots shift.
#[derive(Default)]
pub(crate) struct ExprRemapper {
  memo: Vec<Option<ExprId>>,
  touched: Vec<usize>,
}

#[derive(Clone, Copy)]
pub(super) enum RemapColMap<'a> {
  Exact(&'a [u32]),
  Opt(&'a [Option<u32>]),
}

impl RemapColMap<'_> {
  fn is_empty(self) -> bool {
    match self {
      Self::Exact(map) => map.is_empty(),
      Self::Opt(map) => map.is_empty(),
    }
  }

  fn map_slot(self, old: u32) -> Option<u32> {
    match self {
      Self::Exact(map) => map.get(old as usize).copied(),
      Self::Opt(map) => map.get(old as usize).copied().flatten(),
    }
  }
}

impl ExprRemapper {
  /// Rewrites `root` using `col_map` (old slot -> new slot) and `sub_root_map`.
  pub(crate) fn remap(
    &mut self,
    plan: &mut PlanIr,
    root: ExprId,
    col_map: &[u32],
    sub_root_map: &HashMap<PlanId, PlanId>,
    remapped_outer: &mut HashSet<PlanId>,
  ) -> Option<ExprId> {
    self.remap_with_map(
      plan,
      root,
      RemapColMap::Exact(col_map),
      sub_root_map,
      remapped_outer,
    )
  }

  /// Rewrites `root` using an optional slot map, failing closed on any unmapped slot.
  pub(crate) fn remap_opt(
    &mut self,
    plan: &mut PlanIr,
    root: ExprId,
    col_map: &[Option<u32>],
    sub_root_map: &HashMap<PlanId, PlanId>,
    remapped_outer: &mut HashSet<PlanId>,
  ) -> Option<ExprId> {
    self.remap_with_map(
      plan,
      root,
      RemapColMap::Opt(col_map),
      sub_root_map,
      remapped_outer,
    )
  }

  fn remap_with_map(
    &mut self,
    plan: &mut PlanIr,
    root: ExprId,
    col_map: RemapColMap<'_>,
    sub_root_map: &HashMap<PlanId, PlanId>,
    remapped_outer: &mut HashSet<PlanId>,
  ) -> Option<ExprId> {
    if root.index() >= plan.expr_node_li.len() {
      return None;
    }
    if self.memo.len() < plan.expr_node_li.len() {
      self.memo.resize(plan.expr_node_li.len(), None);
    }
    let out = self.remap_inner(plan, root, col_map, sub_root_map, remapped_outer);
    for index in self.touched.drain(..) {
      if let Some(slot) = self.memo.get_mut(index) {
        *slot = None;
      }
    }
    out
  }

  fn remap_inner(
    &mut self,
    plan: &mut PlanIr,
    root: ExprId,
    col_map: RemapColMap<'_>,
    sub_root_map: &HashMap<PlanId, PlanId>,
    remapped_outer: &mut HashSet<PlanId>,
  ) -> Option<ExprId> {
    let mut stack: Vec<(ExprId, bool)> = vec![(root, false)];
    while let Some((id, ready)) = stack.pop() {
      if self.memo.get(id.index()).is_some_and(Option::is_some) {
        continue;
      }
      if ready {
        let node = plan.expr_node_li.get(id.index())?.clone();
        let new_id = remap_expr_node(
          plan,
          id,
          node,
          &mut RemapTarget {
            col_map,
            sub_root_map,
            remapped_outer,
            memo: &self.memo,
          },
        )?;
        if id.index() >= self.memo.len() {
          self.memo.resize(id.index() + 1, None);
        }
        self.memo[id.index()] = Some(new_id);
        self.touched.push(id.index());
        continue;
      }
      self.touched.push(id.index());
      stack.push((id, true));
      let node = plan.expr_node_li.get(id.index())?.clone();
      push_child_expr_li(plan, &node, &mut stack);
    }
    self.memo.get(root.index()).copied().flatten()
  }
}

pub(super) fn push_child_expr_li(plan: &PlanIr, node: &ExprNode, stack: &mut Vec<(ExprId, bool)>) {
  match node {
    ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
      stack.push((*arg, false));
    }
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => {
      stack.push((*left, false));
      stack.push((*right, false));
    }
    ExprNode::Case { when_li, default } => {
      stack.push((*default, false));
      if let Some(arg_li) = plan.expr_arg_li.get(range_usize(when_li.clone())) {
        stack.extend(arg_li.iter().rev().map(|&arg| (arg, false)));
      }
    }
    ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
      if let Some(arg_li) = plan.expr_arg_li.get(range_usize(range.clone())) {
        stack.extend(arg_li.iter().rev().map(|&arg| (arg, false)));
      }
    }
    _ => {}
  }
}

pub(super) struct RemapTarget<'a> {
  pub(super) col_map: RemapColMap<'a>,
  pub(super) sub_root_map: &'a HashMap<PlanId, PlanId>,
  pub(super) remapped_outer: &'a mut HashSet<PlanId>,
  pub(super) memo: &'a [Option<ExprId>],
}

pub(super) fn remap_expr_node(
  plan: &mut PlanIr,
  orig: ExprId,
  node: ExprNode,
  target: &mut RemapTarget<'_>,
) -> Option<ExprId> {
  let child = |id: ExprId| -> Option<ExprId> { target.memo.get(id.index()).copied().flatten() };
  match node {
    ExprNode::Column(old) => {
      if target.col_map.is_empty() {
        return Some(orig);
      }
      let new_slot = target.col_map.map_slot(old)?;
      if new_slot == old {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Column(new_slot))
      }
    }
    ExprNode::Param(slot_idx) => {
      let Some(Slot::Subquery(sub_ref)) = plan.slot_li.get(slot_idx as usize).cloned() else {
        return Some(orig);
      };
      let new_sub = remap_subquery_ref(
        plan,
        sub_ref,
        target.col_map,
        target.sub_root_map,
        target.remapped_outer,
      )?;
      let Some(Slot::Subquery(old_sub)) = plan.slot_li.get(slot_idx as usize) else {
        return Some(orig);
      };
      if &new_sub == old_sub {
        return Some(orig);
      }
      let new_slot = u32::try_from(plan.slot_li.len()).ok()?;
      plan.slot_li.push(Slot::Subquery(new_sub));
      push_expr_copy(plan, orig, ExprNode::Param(new_slot))
    }
    ExprNode::Unary { op, arg } => {
      let new_arg = child(arg)?;
      if new_arg == arg {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Unary { op, arg: new_arg })
      }
    }
    ExprNode::Cast { arg, to, type_mod } => {
      let new_arg = child(arg)?;
      if new_arg == arg {
        Some(orig)
      } else {
        push_expr_copy(
          plan,
          orig,
          ExprNode::Cast {
            arg: new_arg,
            to,
            type_mod,
          },
        )
      }
    }
    ExprNode::Not(arg) => {
      let new_arg = child(arg)?;
      if new_arg == arg {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Not(new_arg))
      }
    }
    ExprNode::Binary { op, left, right } => {
      let new_left = child(left)?;
      let new_right = child(right)?;
      if new_left == left && new_right == right {
        Some(orig)
      } else {
        push_expr_copy(
          plan,
          orig,
          ExprNode::Binary {
            op,
            left: new_left,
            right: new_right,
          },
        )
      }
    }
    ExprNode::And(left, right) => {
      let new_left = child(left)?;
      let new_right = child(right)?;
      if new_left == left && new_right == right {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::And(new_left, new_right))
      }
    }
    ExprNode::Or(left, right) => {
      let new_left = child(left)?;
      let new_right = child(right)?;
      if new_left == left && new_right == right {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Or(new_left, new_right))
      }
    }
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      let new_left = child(left)?;
      let new_right = child(right)?;
      if new_left == left && new_right == right {
        Some(orig)
      } else {
        push_expr_copy(
          plan,
          orig,
          ExprNode::IsDistinct {
            left: new_left,
            right: new_right,
            negated,
          },
        )
      }
    }
    ExprNode::NullIf(left, right) => {
      let new_left = child(left)?;
      let new_right = child(right)?;
      if new_left == left && new_right == right {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::NullIf(new_left, new_right))
      }
    }
    ExprNode::Case { when_li, default } => {
      let new_default = child(default)?;
      let new_range = remap_arg_range(plan, when_li.clone(), target.memo)?;
      if new_default == default && new_range == when_li {
        Some(orig)
      } else {
        push_expr_copy(
          plan,
          orig,
          ExprNode::Case {
            when_li: new_range,
            default: new_default,
          },
        )
      }
    }
    ExprNode::Coalesce(arg_li) => {
      let new_range = remap_arg_range(plan, arg_li.clone(), target.memo)?;
      if new_range == arg_li {
        Some(orig)
      } else {
        push_expr_copy(plan, orig, ExprNode::Coalesce(new_range))
      }
    }
    ExprNode::FuncCall { id, arg_li } => {
      let new_range = remap_arg_range(plan, arg_li.clone(), target.memo)?;
      if new_range == arg_li {
        Some(orig)
      } else {
        push_expr_copy(
          plan,
          orig,
          ExprNode::FuncCall {
            id,
            arg_li: new_range,
          },
        )
      }
    }
    _ => Some(orig),
  }
}

fn remap_subquery_ref(
  plan: &mut PlanIr,
  mut sub_ref: SubqueryRef,
  col_map: RemapColMap<'_>,
  sub_root_map: &HashMap<PlanId, PlanId>,
  remapped_outer: &mut HashSet<PlanId>,
) -> Option<SubqueryRef> {
  if let Some(&new_root) = sub_root_map.get(&sub_ref.plan) {
    sub_ref.plan = new_root;
  }
  if !sub_ref.left_li.is_empty() && !col_map.is_empty() {
    let old_left_li = plan
      .expr_arg_li
      .get(range_usize(sub_ref.left_li.clone()))?
      .to_vec();
    let mut new_left_li = Vec::with_capacity(old_left_li.len());
    let mut changed = false;
    let mut inner = ExprRemapper::default();
    for expr in old_left_li {
      let remapped = inner.remap_with_map(plan, expr, col_map, sub_root_map, remapped_outer)?;
      changed |= remapped != expr;
      new_left_li.push(remapped);
    }
    if changed {
      let start = u32::try_from(plan.expr_arg_li.len()).ok()?;
      plan.expr_arg_li.extend(new_left_li);
      let end = u32::try_from(plan.expr_arg_li.len()).ok()?;
      sub_ref.left_li = start..end;
    }
  }
  if !col_map.is_empty() && remapped_outer.insert(sub_ref.plan) {
    match col_map {
      RemapColMap::Exact(map) => remap_outer_ref_in_plan(plan, sub_ref.plan, 1, map),
      RemapColMap::Opt(map) => remap_outer_ref_in_plan_opt(plan, sub_ref.plan, 1, map),
    }
  }
  Some(sub_ref)
}

/// Remaps `SortKey` ranges against `col_map`.
pub(super) fn remap_sort_range(
  plan: &mut PlanIr,
  range: Range<u32>,
  col_map: &[u32],
  sub_root_map: &HashMap<PlanId, PlanId>,
  remapped_outer: &mut HashSet<PlanId>,
  remapper: &mut ExprRemapper,
) -> Option<Range<u32>> {
  if range.is_empty() {
    return Some(range);
  }
  let old_li = plan.sort_key_li.get(range_usize(range.clone()))?.to_vec();
  let mut new_li = Vec::with_capacity(old_li.len());
  let mut changed = false;
  for mut key in old_li {
    let new_expr = remapper.remap(plan, key.expr, col_map, sub_root_map, remapped_outer)?;
    changed |= new_expr != key.expr;
    key.expr = new_expr;
    new_li.push(key);
  }
  if !changed {
    return Some(range);
  }
  let start = u32::try_from(plan.sort_key_li.len()).ok()?;
  plan.sort_key_li.extend(new_li);
  let end = u32::try_from(plan.sort_key_li.len()).ok()?;
  Some(start..end)
}

/// Remaps `ExprId` ranges against `col_map`.
pub(super) fn remap_expr_ref_range(
  plan: &mut PlanIr,
  range: Range<u32>,
  col_map: &[u32],
  sub_root_map: &HashMap<PlanId, PlanId>,
  remapped_outer: &mut HashSet<PlanId>,
  remapper: &mut ExprRemapper,
) -> Option<Range<u32>> {
  if range.is_empty() {
    return Some(range);
  }
  let old_li = plan.expr_ref_li.get(range_usize(range.clone()))?.to_vec();
  let mut new_li = Vec::with_capacity(old_li.len());
  let mut changed = false;
  for expr in old_li {
    let new_expr = remapper.remap(plan, expr, col_map, sub_root_map, remapped_outer)?;
    changed |= new_expr != expr;
    new_li.push(new_expr);
  }
  if !changed {
    return Some(range);
  }
  let start = u32::try_from(plan.expr_ref_li.len()).ok()?;
  plan.expr_ref_li.extend(new_li);
  let end = u32::try_from(plan.expr_ref_li.len()).ok()?;
  Some(start..end)
}

/// Remaps `AggItem`s in `agg_li` against `col_map`.
pub(super) fn remap_agg_item_li(
  plan: &mut PlanIr,
  range: Range<u32>,
  col_map: &[u32],
  sub_root_map: &HashMap<PlanId, PlanId>,
  remapped_outer: &mut HashSet<PlanId>,
  remapper: &mut ExprRemapper,
) -> Option<()> {
  let ref_li = plan.agg_ref_li.get(range_usize(range))?.to_vec();
  for agg_idx in ref_li {
    let mut item: AggItem = plan.agg_item_li.get(agg_idx as usize)?.clone();
    if let Some(arg) = item.arg {
      item.arg = Some(remapper.remap(plan, arg, col_map, sub_root_map, remapped_outer)?);
    }
    if let Some(delim) = item.delim {
      item.delim = Some(remapper.remap(plan, delim, col_map, sub_root_map, remapped_outer)?);
    }
    if let Some(filter) = item.filter {
      item.filter = Some(remapper.remap(plan, filter, col_map, sub_root_map, remapped_outer)?);
    }
    item.order_li = remap_sort_range(
      plan,
      item.order_li,
      col_map,
      sub_root_map,
      remapped_outer,
      remapper,
    )?;
    if let Some(slot) = plan.agg_item_li.get_mut(agg_idx as usize) {
      *slot = item;
    }
  }
  Some(())
}

/// Remaps `WindowItem`s in `window_li` against `col_map`.
pub(super) fn remap_win_item_li(
  plan: &mut PlanIr,
  range: Range<u32>,
  col_map: &[u32],
  sub_root_map: &HashMap<PlanId, PlanId>,
  remapped_outer: &mut HashSet<PlanId>,
  remapper: &mut ExprRemapper,
) -> Option<()> {
  let ref_li = plan.window_ref_li.get(range_usize(range))?.to_vec();
  for win_idx in ref_li {
    let mut item: WindowItem = plan.window_item_li.get(win_idx as usize)?.clone();
    if let Some(arg) = item.arg {
      item.arg = Some(remapper.remap(plan, arg, col_map, sub_root_map, remapped_outer)?);
    }
    if let Some(offset) = item.offset {
      item.offset = Some(remapper.remap(plan, offset, col_map, sub_root_map, remapped_outer)?);
    }
    if let Some(default) = item.default {
      item.default = Some(remapper.remap(plan, default, col_map, sub_root_map, remapped_outer)?);
    }
    if let Some(filter) = item.filter {
      item.filter = Some(remapper.remap(plan, filter, col_map, sub_root_map, remapped_outer)?);
    }
    item.partition_li = remap_expr_ref_range(
      plan,
      item.partition_li,
      col_map,
      sub_root_map,
      remapped_outer,
      remapper,
    )?;
    item.order_li = remap_sort_range(
      plan,
      item.order_li,
      col_map,
      sub_root_map,
      remapped_outer,
      remapper,
    )?;
    if let Some(slot) = plan.window_item_li.get_mut(win_idx as usize) {
      *slot = item;
    }
  }
  Some(())
}

/// Combines a slice of boolean expressions with `AND`.
pub(crate) fn and_conjunct_li(plan: &mut PlanIr, expr_li: &[ExprId]) -> Option<ExprId> {
  let (&first, rest) = expr_li.split_first()?;
  let mut acc = first;
  for &next in rest {
    acc = plan.push_expr(ExprNode::And(acc, next), BOOL_TY).ok()?;
  }
  Some(acc)
}

/// Substitutes every `ExprNode::Column(slot)` in `root` using `subst_col`.
///
/// Shares memoization and pool allocation helpers with [`ExprRemapper`].
pub(super) fn subst_expr_columns(
  plan: &mut PlanIr,
  root: ExprId,
  subst_col: &impl Fn(u32) -> Option<ExprId>,
) -> Option<ExprId> {
  if root.index() >= plan.expr_node_li.len() {
    return None;
  }
  let mut memo: Vec<Option<ExprId>> = vec![None; plan.expr_node_li.len()];
  let mut stack: Vec<(ExprId, bool)> = vec![(root, false)];
  while let Some((id, ready)) = stack.pop() {
    if memo.get(id.index()).is_some_and(Option::is_some) {
      continue;
    }
    if ready {
      let node = plan.expr_node_li.get(id.index())?.clone();
      let new_id = match node {
        ExprNode::Column(slot) => subst_col(slot)?,
        other => {
          let identity: Vec<u32> = Vec::new();
          let empty_map = HashMap::default();
          let mut dummy = HashSet::new();
          let mut target = RemapTarget {
            col_map: RemapColMap::Exact(&identity),
            sub_root_map: &empty_map,
            remapped_outer: &mut dummy,
            memo: &memo,
          };
          remap_expr_node(plan, id, other, &mut target)?
        }
      };
      if id.index() >= memo.len() {
        memo.resize(id.index() + 1, None);
      }
      memo[id.index()] = Some(new_id);
      continue;
    }
    stack.push((id, true));
    let node = plan.expr_node_li.get(id.index())?.clone();
    push_child_expr_li(plan, &node, &mut stack);
  }
  memo.get(root.index()).copied().flatten()
}

#[inline]
pub(super) fn range_usize(range: Range<u32>) -> Range<usize> {
  range.start as usize..range.end as usize
}
