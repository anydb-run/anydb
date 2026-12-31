//! Column-requirement bitset helpers.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode, FuncId};

use crate::ir::{FrameBoundKind, PlanId, PlanIr, PlanNode, Slot};

pub(super) fn mark_expr_col(plan: &PlanIr, root: ExprId, req: &mut [bool]) -> Option<()> {
  let ir = plan.expr_ir();
  let mut stack = vec![root];
  let mut seen_slot = vec![false; plan.slot_li.len()];
  while let Some(id) = stack.pop() {
    let node = ir.node(id)?;
    match node {
      ExprNode::Column(col) => {
        let slot = req.get_mut(*col as usize)?;
        *slot = true;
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
        stack.extend_from_slice(ir.arg_slice(when_li.clone())?);
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        stack.extend_from_slice(ir.arg_slice(range.clone())?);
      }
      ExprNode::Param(slot) => {
        let index = *slot as usize;
        if !seen_slot.get(index).copied().unwrap_or(true) {
          seen_slot[index] = true;
          if let Some(Slot::Subquery(reference)) = plan.slot_li.get(index) {
            if !reference.left_li.is_empty() {
              let left_li = plan
                .expr_arg_li
                .get(reference.left_li.start as usize..reference.left_li.end as usize)?;
              stack.extend(left_li.iter().copied());
            }
            mark_subquery_outer_cols(plan, reference.plan, req)?;
          }
        }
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
      | ExprNode::SqlUdf(_) => {}
    }
  }
  Some(())
}

/// Collects every subquery plan root referenced by an expression and its
/// `IN`/`ANY` left operands.
pub(super) fn collect_subquery_roots(plan: &PlanIr, root: ExprId, out: &mut Vec<PlanId>) {
  let ir = plan.expr_ir();
  let mut stack = vec![root];
  while let Some(id) = stack.pop() {
    let Some(node) = ir.node(id) else {
      continue;
    };
    match node {
      ExprNode::Param(slot) => {
        if let Some(Slot::Subquery(reference)) = plan.slot_li.get(*slot as usize) {
          if !out.contains(&reference.plan) {
            out.push(reference.plan);
          }
          if !reference.left_li.is_empty()
            && let Some(left_li) = plan
              .expr_arg_li
              .get(reference.left_li.start as usize..reference.left_li.end as usize)
          {
            stack.extend(left_li.iter().copied());
          }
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
        if let Some(args) = ir.arg_slice(when_li.clone()) {
          stack.extend(args.iter().copied());
        }
      }
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(args) = ir.arg_slice(range.clone()) {
          stack.extend(args.iter().copied());
        }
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
      | ExprNode::SqlUdf(_) => {}
    }
  }
}

/// Marks every column of the current outer row read by a subquery plan and
/// its nested subqueries.
///
/// `root` is one directly enclosing subquery scope, so a depth-1 `OuterRef`
/// inside that scope targets `req`; each nested subquery raises the matching
/// depth by one.
fn mark_subquery_outer_cols(plan: &PlanIr, root: PlanId, req: &mut [bool]) -> Option<()> {
  let node_cnt = plan.node_li.len();
  if root.index() >= node_cnt {
    return None;
  }
  let mut visited = vec![false; node_cnt];
  let mut node_stack = vec![(root, 1_u16)];
  let mut expr_stack: Vec<(ExprId, u16)> = Vec::new();
  while let Some((node_id, depth)) = node_stack.pop() {
    let idx = node_id.index();
    if idx >= node_cnt {
      return None;
    }
    if visited[idx] {
      continue;
    }
    visited[idx] = true;
    let node = plan.node(node_id)?;
    match node {
      PlanNode::SingleRow => {}
      PlanNode::Scan(scan) => {
        if let Some(filter) = scan.filter {
          expr_stack.push((filter, depth));
        }
      }
      PlanNode::IndexScan(scan) => {
        if let Some(filter) = scan.filter {
          expr_stack.push((filter, depth));
        }
      }
      PlanNode::ViewScan(scan) => {
        if let Some(filter) = scan.filter {
          expr_stack.push((filter, depth));
        }
      }
      PlanNode::SysViewScan(scan) => {
        if let Some(filter) = scan.filter {
          expr_stack.push((filter, depth));
        }
      }
      PlanNode::Values(values) => {
        push_expr_ref_range(plan, values.item_li.clone(), depth, &mut expr_stack)?;
      }
      PlanNode::TableFunc(func) => {
        push_expr_ref_range(plan, func.arg_li.clone(), depth, &mut expr_stack)?;
      }
      PlanNode::Filter { input, pred } => {
        node_stack.push((*input, depth));
        expr_stack.push((*pred, depth));
      }
      PlanNode::Project { input, item_li } => {
        node_stack.push((*input, depth));
        push_project_range(plan, item_li.clone(), depth, &mut expr_stack)?;
      }
      PlanNode::Join(join) => {
        node_stack.push((join.left, depth));
        node_stack.push((join.right, depth));
        if let Some(on) = join.on {
          expr_stack.push((on, depth));
        }
      }
      PlanNode::Aggregate(agg) => {
        node_stack.push((agg.input, depth));
        push_expr_ref_range(plan, agg.group_li.clone(), depth, &mut expr_stack)?;
        push_agg_range(plan, agg.agg_li.clone(), depth, &mut expr_stack)?;
        if let Some(having) = agg.having {
          expr_stack.push((having, depth));
        }
      }
      PlanNode::Window(window) => {
        node_stack.push((window.input, depth));
        push_window_range(plan, window.window_li.clone(), depth, &mut expr_stack)?;
        if let Some(qualify) = window.qualify {
          expr_stack.push((qualify, depth));
        }
      }
      PlanNode::Sort { input, key_li } => {
        node_stack.push((*input, depth));
        push_sort_range(plan, key_li.clone(), depth, &mut expr_stack)?;
      }
      PlanNode::Limit {
        input,
        limit,
        offset,
        ties,
      } => {
        node_stack.push((*input, depth));
        if let Some(limit) = limit {
          expr_stack.push((*limit, depth));
        }
        if let Some(offset) = offset {
          expr_stack.push((*offset, depth));
        }
        if let Some(ties) = ties {
          push_sort_range(plan, ties.clone(), depth, &mut expr_stack)?;
        }
      }
      PlanNode::Distinct { input, on_li } => {
        node_stack.push((*input, depth));
        push_expr_ref_range(plan, on_li.clone(), depth, &mut expr_stack)?;
      }
      PlanNode::SetOp { left, right, .. } => {
        node_stack.push((*left, depth));
        node_stack.push((*right, depth));
      }
      PlanNode::Lateral {
        input,
        depth: lateral_depth,
      } => {
        node_stack.push((*input, depth.saturating_add(*lateral_depth)));
      }
      _ => return None,
    }
    while let Some((expr_id, expr_depth)) = expr_stack.pop() {
      let ir = plan.expr_ir();
      let node = ir.node(expr_id)?;
      match node {
        ExprNode::Column(_) => {}
        ExprNode::Param(slot) => match plan.slot_li.get(*slot as usize) {
          Some(Slot::OuterRef(outer)) if outer.depth == expr_depth => {
            *req.get_mut(outer.col_slot as usize)? = true;
          }
          Some(Slot::Subquery(reference)) => {
            node_stack.push((reference.plan, expr_depth.saturating_add(1)));
            if !reference.left_li.is_empty() {
              let left_li = plan
                .expr_arg_li
                .get(reference.left_li.start as usize..reference.left_li.end as usize)?;
              expr_stack.extend(left_li.iter().map(|&expr| (expr, expr_depth)));
            }
          }
          _ => {}
        },
        ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
          expr_stack.push((*arg, expr_depth));
        }
        ExprNode::Binary { left, right, .. }
        | ExprNode::And(left, right)
        | ExprNode::Or(left, right)
        | ExprNode::IsDistinct { left, right, .. }
        | ExprNode::NullIf(left, right) => {
          expr_stack.push((*left, expr_depth));
          expr_stack.push((*right, expr_depth));
        }
        ExprNode::Case { when_li, default } => {
          expr_stack.push((*default, expr_depth));
          let args = ir.arg_slice(when_li.clone())?;
          expr_stack.extend(args.iter().map(|&arg| (arg, expr_depth)));
        }
        ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
          let args = ir.arg_slice(range.clone())?;
          expr_stack.extend(args.iter().map(|&arg| (arg, expr_depth)));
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
        | ExprNode::SqlUdf(_) => {}
      }
    }
  }
  Some(())
}

fn push_expr_ref_range(
  plan: &PlanIr,
  range: Range<u32>,
  depth: u16,
  out: &mut Vec<(ExprId, u16)>,
) -> Option<()> {
  let slice = plan
    .expr_ref_li
    .get(range.start as usize..range.end as usize)?;
  out.extend(slice.iter().map(|&expr| (expr, depth)));
  Some(())
}

fn push_project_range(
  plan: &PlanIr,
  range: Range<u32>,
  depth: u16,
  out: &mut Vec<(ExprId, u16)>,
) -> Option<()> {
  let slice = plan
    .project_item_li
    .get(range.start as usize..range.end as usize)?;
  out.extend(slice.iter().map(|item| (item.expr, depth)));
  Some(())
}

fn push_sort_range(
  plan: &PlanIr,
  range: Range<u32>,
  depth: u16,
  out: &mut Vec<(ExprId, u16)>,
) -> Option<()> {
  let slice = plan
    .sort_key_li
    .get(range.start as usize..range.end as usize)?;
  out.extend(slice.iter().map(|key| (key.expr, depth)));
  Some(())
}

fn push_agg_range(
  plan: &PlanIr,
  range: Range<u32>,
  depth: u16,
  out: &mut Vec<(ExprId, u16)>,
) -> Option<()> {
  let ref_li = plan
    .agg_ref_li
    .get(range.start as usize..range.end as usize)?;
  for &agg_idx in ref_li {
    let item = plan.agg_item_li.get(agg_idx as usize)?;
    for expr in [item.arg, item.delim, item.filter].into_iter().flatten() {
      out.push((expr, depth));
    }
    push_sort_range(plan, item.order_li.clone(), depth, out)?;
  }
  Some(())
}

fn push_window_range(
  plan: &PlanIr,
  range: Range<u32>,
  depth: u16,
  out: &mut Vec<(ExprId, u16)>,
) -> Option<()> {
  let ref_li = plan
    .window_ref_li
    .get(range.start as usize..range.end as usize)?;
  for &win_idx in ref_li {
    let item = plan.window_item_li.get(win_idx as usize)?;
    for expr in [item.arg, item.offset, item.default, item.filter]
      .into_iter()
      .flatten()
    {
      out.push((expr, depth));
    }
    push_expr_ref_range(plan, item.partition_li.clone(), depth, out)?;
    push_sort_range(plan, item.order_li.clone(), depth, out)?;
    if let Some(frame) = item.frame {
      for bound in [Some(frame.start), frame.end].into_iter().flatten() {
        let expr = match bound {
          FrameBoundKind::Preceding(expr) | FrameBoundKind::Following(expr) => expr,
          _ => None,
        };
        if let Some(expr) = expr {
          out.push((expr, depth));
        }
      }
    }
  }
  Some(())
}

/// Whether `expr` expands its owning projection into one row per element.
///
/// The executor spreads these expressions, so pruning one away would change the
/// result cardinality even when no parent projection references its slot.
pub(super) fn rows_from_expr(plan: &PlanIr, expr: ExprId) -> bool {
  if plan
    .expr_set_returning_li
    .get(expr.index())
    .copied()
    .unwrap_or(false)
  {
    return true;
  }
  matches!(
    plan.expr_node_li.get(expr.index()),
    Some(ExprNode::FuncCall { id, .. })
      if matches!(
        id,
        FuncId::Unnest
          | FuncId::GenerateSubscripts
          | FuncId::JsonbArrayElements
          | FuncId::JsonbArrayElementsText
          | FuncId::JsonArrayElements
          | FuncId::JsonArrayElementsText
          | FuncId::JsonObjectKeys
          | FuncId::JsonbObjectKeys
      )
  )
}

pub(super) fn or_bit(dst: &mut [bool], src: &[bool]) -> Option<()> {
  if dst.len() != src.len() {
    return None;
  }
  for (d, &s) in dst.iter_mut().zip(src) {
    *d |= s;
  }
  Some(())
}

pub(super) const fn range_len(range: Range<u32>) -> usize {
  range.end.saturating_sub(range.start) as usize
}

pub(super) const fn range_usize(range: Range<u32>) -> Range<usize> {
  range.start as usize..range.end as usize
}
