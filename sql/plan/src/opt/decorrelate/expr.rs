//! Expression rewriting and structural helpers for subquery decorrelation.

use core::ops::Range;

use anydb_expr::{ExprId, ExprNode};
use anydb_spi_type::SqlType;
use anydb_sql_ir::JoinKind;

use super::normalize::visit_children;
use crate::{
  ir::{ExprTy, PlanId, PlanIr, PlanNode, Slot},
  opt::{expr_util::visit_expr, keyrange::is_lossless_widening_cast},
};

pub(super) fn remap_corr_expr(
  plan: &mut PlanIr,
  root: ExprId,
  orig_w: usize,
  cur_w: usize,
  inner_w: usize,
) -> Option<ExprId> {
  let node = plan.expr_node_li.get(root.index())?.clone();
  let ty = plan.expr_ty(root);
  match node {
    ExprNode::Column(c) if (c as usize) < inner_w => plan
      .push_expr(
        ExprNode::Column(u32::try_from(cur_w + c as usize).ok()?),
        ty,
      )
      .ok(),
    ExprNode::Column(_) => None,
    ExprNode::Param(s) => match plan.slot_li.get(s as usize)? {
      Slot::OuterRef(o) if o.depth == 1 && (o.col_slot as usize) < orig_w => {
        plan.push_expr(ExprNode::Column(o.col_slot), ty).ok()
      }
      Slot::Literal(_) | Slot::Param(_) => Some(root),
      _ => None,
    },
    ExprNode::Case { .. } | ExprNode::SqlUdf(_) => None,
    _ => rewrite_expr_children(plan, root, &mut |p, child| {
      remap_corr_expr(p, child, orig_w, cur_w, inner_w)
    }),
  }
}

pub(super) fn rewrite_expr(
  plan: &mut PlanIr,
  root: ExprId,
  leaf: &impl Fn(&mut PlanIr, &ExprNode, ExprId) -> Option<ExprId>,
) -> Option<ExprId> {
  let node = plan.expr_node_li.get(root.index())?.clone();
  if let Some(replaced) = leaf(plan, &node, root) {
    return Some(replaced);
  }
  rewrite_expr_children(plan, root, &mut |p, child| rewrite_expr(p, child, leaf))
}

fn rewrite_expr_children(
  plan: &mut PlanIr,
  root: ExprId,
  f: &mut impl FnMut(&mut PlanIr, ExprId) -> Option<ExprId>,
) -> Option<ExprId> {
  let node = plan.expr_node_li.get(root.index())?.clone();
  let ty = plan.expr_ty(root);
  match node {
    ExprNode::Unary { op, arg } => {
      let na = f(plan, arg)?;
      if na == arg {
        Some(root)
      } else {
        plan.push_expr(ExprNode::Unary { op, arg: na }, ty).ok()
      }
    }
    ExprNode::Not(a) => {
      let na = f(plan, a)?;
      if na == a {
        Some(root)
      } else {
        plan.push_expr(ExprNode::Not(na), ty).ok()
      }
    }
    ExprNode::Cast { arg, to, type_mod } => {
      let na = f(plan, arg)?;
      if na == arg {
        Some(root)
      } else {
        plan
          .push_expr(
            ExprNode::Cast {
              arg: na,
              to,
              type_mod,
            },
            ty,
          )
          .ok()
      }
    }
    ExprNode::Binary { op, left, right } => {
      let (nl, nr) = (f(plan, left)?, f(plan, right)?);
      if nl == left && nr == right {
        Some(root)
      } else {
        plan
          .push_expr(
            ExprNode::Binary {
              op,
              left: nl,
              right: nr,
            },
            ty,
          )
          .ok()
      }
    }
    ExprNode::And(l, r) => {
      let (nl, nr) = (f(plan, l)?, f(plan, r)?);
      if nl == l && nr == r {
        Some(root)
      } else {
        plan.push_expr(ExprNode::And(nl, nr), ty).ok()
      }
    }
    ExprNode::Or(l, r) => {
      let (nl, nr) = (f(plan, l)?, f(plan, r)?);
      if nl == l && nr == r {
        Some(root)
      } else {
        plan.push_expr(ExprNode::Or(nl, nr), ty).ok()
      }
    }
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      let (nl, nr) = (f(plan, left)?, f(plan, right)?);
      if nl == left && nr == right {
        Some(root)
      } else {
        plan
          .push_expr(
            ExprNode::IsDistinct {
              left: nl,
              right: nr,
              negated,
            },
            ty,
          )
          .ok()
      }
    }
    ExprNode::NullIf(l, r) => {
      let (nl, nr) = (f(plan, l)?, f(plan, r)?);
      if nl == l && nr == r {
        Some(root)
      } else {
        plan.push_expr(ExprNode::NullIf(nl, nr), ty).ok()
      }
    }
    ExprNode::Coalesce(r) => rewrite_range(plan, root, r, f, ExprNode::Coalesce, ty),
    ExprNode::Case { when_li, default } => {
      let pairs = plan
        .expr_arg_li
        .get(when_li.start as usize..when_li.end as usize)?
        .to_vec();
      let (mut mapped, mut dirty) = (Vec::with_capacity(pairs.len()), false);
      for a in pairs {
        let na = f(plan, a)?;
        dirty |= na != a;
        mapped.push(na);
      }
      let nd = f(plan, default)?;
      dirty |= nd != default;
      if !dirty {
        return Some(root);
      }
      let start = u32::try_from(plan.expr_arg_li.len()).ok()?;
      plan.expr_arg_li.extend(mapped);
      let end = u32::try_from(plan.expr_arg_li.len()).ok()?;
      plan
        .push_expr(
          ExprNode::Case {
            when_li: start..end,
            default: nd,
          },
          ty,
        )
        .ok()
    }
    ExprNode::FuncCall { id, arg_li } => rewrite_range(
      plan,
      root,
      arg_li,
      f,
      |nr| ExprNode::FuncCall { id, arg_li: nr },
      ty,
    ),
    _ => Some(root),
  }
}

fn rewrite_range(
  plan: &mut PlanIr,
  root: ExprId,
  range: Range<u32>,
  f: &mut impl FnMut(&mut PlanIr, ExprId) -> Option<ExprId>,
  wrap: impl FnOnce(Range<u32>) -> ExprNode,
  ty: ExprTy,
) -> Option<ExprId> {
  let args = plan
    .expr_arg_li
    .get(range.start as usize..range.end as usize)?
    .to_vec();
  let (mut mapped, mut dirty) = (Vec::with_capacity(args.len()), false);
  for a in args {
    let na = f(plan, a)?;
    dirty |= na != a;
    mapped.push(na);
  }
  if !dirty {
    return Some(root);
  }
  let start = u32::try_from(plan.expr_arg_li.len()).ok()?;
  plan.expr_arg_li.extend(mapped);
  let end = u32::try_from(plan.expr_arg_li.len()).ok()?;
  plan.push_expr(wrap(start..end), ty).ok()
}

pub(super) fn inner_subtree_clean(
  plan: &PlanIr,
  root: PlanId,
  skip_root_scan_filter: bool,
) -> bool {
  let (mut stack, mut seen) = (vec![root], vec![false; plan.node_li.len()]);
  while let Some(id) = stack.pop() {
    let Some(flag) = seen.get_mut(id.index()) else {
      return false;
    };
    if *flag {
      continue;
    }
    *flag = true;
    let Some(node) = plan.node(id) else {
      return false;
    };
    if matches!(
      node,
      PlanNode::Lateral { .. }
        | PlanNode::CteRef(_)
        | PlanNode::Insert(_)
        | PlanNode::Update(_)
        | PlanNode::Delete(_)
        | PlanNode::Merge(_)
        | PlanNode::Copy(_)
        | PlanNode::Ddl(_)
        | PlanNode::Explain(_)
    ) {
      return false;
    }
    let skip_filter = skip_root_scan_filter
      && id == root
      && matches!(node, PlanNode::Scan(_) | PlanNode::IndexScan(_));
    if !skip_filter {
      let mut dirty = false;
      visit_node_exprs(plan, node, |e| dirty |= expr_max_outer_depth(plan, e) > 0);
      if dirty {
        return false;
      }
    }
    visit_children(node, |c| stack.push(c));
  }
  true
}

pub(super) fn compute_plan_width(plan: &PlanIr, root: PlanId) -> Option<usize> {
  fn walk(plan: &PlanIr, id: PlanId, depth: &mut usize) -> Option<usize> {
    if *depth > 128 {
      return None;
    }
    *depth += 1;
    let out = match plan.node(id)? {
      PlanNode::SingleRow => Some(0),
      PlanNode::Scan(s) => Some((s.col_li.end - s.col_li.start) as usize + s.sys_col_li.len()),
      PlanNode::IndexScan(s) => Some((s.col_li.end - s.col_li.start) as usize + s.sys_col_li.len()),
      PlanNode::Values(v) => Some(v.col_len as usize),
      PlanNode::TableFunc(t) => Some(t.col_len as usize),
      PlanNode::ViewScan(v) => Some(v.col_len as usize),
      PlanNode::SysViewScan(v) => Some(v.col_len as usize),
      PlanNode::Filter { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. }
      | PlanNode::CteRef(input) => walk(plan, *input, depth),
      PlanNode::Project { item_li, .. } => Some((item_li.end - item_li.start) as usize),
      PlanNode::Aggregate(a) => {
        Some((a.group_li.end - a.group_li.start + a.agg_li.end - a.agg_li.start) as usize)
      }
      PlanNode::Window(w) => {
        Some(w.input_col_len as usize + (w.window_li.end - w.window_li.start) as usize)
      }
      PlanNode::Join(j) => {
        let lw = walk(plan, j.left, depth)?;
        match j.kind {
          JoinKind::Semi | JoinKind::AntiSemi => Some(lw),
          JoinKind::LeftOuterSemi | JoinKind::AntiLeftOuterSemi => Some(lw + 1),
          _ => Some(lw + walk(plan, j.right, depth)?),
        }
      }
      PlanNode::SetOp { left, .. } => walk(plan, *left, depth),
      _ => None,
    };
    *depth -= 1;
    out
  }
  walk(plan, root, &mut 0)
}

pub(super) fn and_expr_li(plan: &mut PlanIr, expr_li: &[ExprId]) -> Option<ExprId> {
  let mut iter = expr_li.iter().copied();
  let mut acc = iter.next()?;
  for expr in iter {
    let ty = ExprTy {
      sql_type: SqlType::Bool,
      nullable: plan.expr_ty(acc).nullable || plan.expr_ty(expr).nullable,
    };
    acc = plan.push_expr(ExprNode::And(acc, expr), ty).ok()?;
  }
  Some(acc)
}

pub(super) fn expr_drop_safe(plan: &PlanIr, root: ExprId) -> bool {
  let mut ok = true;
  visit_expr(&plan.as_ref(), root, &mut |_, node| match node {
    ExprNode::Column(_)
    | ExprNode::Null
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
    | ExprNode::Not(_) => {}
    ExprNode::Cast { arg, to, type_mod }
      if is_lossless_widening_cast(plan.expr_ty(*arg).sql_type, *to, *type_mod) => {}
    ExprNode::Param(s) => {
      ok &= matches!(
        plan.slot_li.get(*s as usize),
        Some(Slot::Literal(_) | Slot::Param(_))
      )
    }
    _ => ok = false,
  });
  ok
}

pub(super) fn expr_max_outer_depth(plan: &PlanIr, root: ExprId) -> u16 {
  let mut depth = 0u16;
  visit_expr(&plan.as_ref(), root, &mut |_, node| {
    if let ExprNode::Param(s) = node
      && let Some(Slot::OuterRef(o)) = plan.slot_li.get(*s as usize)
    {
      depth = depth.max(o.depth);
    }
  });
  depth
}

pub(super) fn expr_has_subquery(plan: &PlanIr, root: ExprId) -> bool {
  let mut found = false;
  visit_expr(&plan.as_ref(), root, &mut |_, node| {
    if let ExprNode::Param(s) = node
      && matches!(plan.slot_li.get(*s as usize), Some(Slot::Subquery(_)))
    {
      found = true;
    }
  });
  found
}

pub(super) fn visit_node_exprs(plan: &PlanIr, node: &PlanNode, mut f: impl FnMut(ExprId)) {
  match node {
    PlanNode::Scan(s) => {
      if let Some(e) = s.filter {
        f(e);
      }
    }
    PlanNode::IndexScan(s) => {
      if let Some(e) = s.filter {
        f(e);
      }
    }
    PlanNode::Filter { pred, .. } => f(*pred),
    PlanNode::Project { item_li, .. } => {
      if let Some(s) = plan
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      {
        for item in s {
          f(item.expr);
        }
      }
    }
    PlanNode::Join(j) => {
      if let Some(on) = j.on {
        f(on);
      }
    }
    PlanNode::Aggregate(a) => {
      if let Some(s) = plan
        .expr_ref_li
        .get(a.group_li.start as usize..a.group_li.end as usize)
      {
        for &e in s {
          f(e);
        }
      }
      if let Some(refs) = plan
        .agg_ref_li
        .get(a.agg_li.start as usize..a.agg_li.end as usize)
      {
        for &idx in refs {
          if let Some(item) = plan.agg_item_li.get(idx as usize) {
            for e in [item.arg, item.delim, item.filter].into_iter().flatten() {
              f(e);
            }
          }
        }
      }
      if let Some(h) = a.having {
        f(h);
      }
    }
    PlanNode::Sort { key_li, .. } => {
      if let Some(s) = plan
        .sort_key_li
        .get(key_li.start as usize..key_li.end as usize)
      {
        for k in s {
          f(k.expr);
        }
      }
    }
    PlanNode::Limit { limit, offset, .. } => {
      for e in [limit, offset].into_iter().flatten() {
        f(*e);
      }
    }
    PlanNode::Distinct { on_li, .. } => {
      if let Some(s) = plan
        .expr_ref_li
        .get(on_li.start as usize..on_li.end as usize)
      {
        for &e in s {
          f(e);
        }
      }
    }
    PlanNode::Window(w) => {
      if let Some(q) = w.qualify {
        f(q);
      }
    }
    _ => {}
  }
}

pub(super) fn extract_int_const(plan: &PlanIr, expr: ExprId) -> Option<i32> {
  match plan.expr_node_li.get(expr.index())? {
    ExprNode::Int4(v) => Some(*v),
    ExprNode::Int1(v) => Some(i32::from(*v)),
    ExprNode::Int2(v) => Some(i32::from(*v)),
    ExprNode::Int8(v) => i32::try_from(*v).ok(),
    _ => None,
  }
}

pub(super) fn unwrap_array_subquery_slot(
  plan: &PlanIr,
  mut expr: ExprId,
) -> Option<(u32, Option<SqlType>)> {
  let mut cast_elem_ty = None;
  loop {
    match plan.expr_node_li.get(expr.index())? {
      ExprNode::Param(slot) => return Some((*slot, cast_elem_ty)),
      ExprNode::Cast { arg, to, .. } => {
        if cast_elem_ty.is_none() {
          cast_elem_ty = to.array_element();
        }
        expr = *arg;
      }
      _ => return None,
    }
  }
}
