//! Shared expression and subquery traversal utilities for optimizer passes.

use core::ops::Range;

use anydb_expr::{BinaryOp, ExprId, ExprNode, UnaryOp};
use anydb_spi_type::SqlType;

use crate::ir::{PlanId, PlanNode, PlanRef, Slot, SubqueryKind};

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

/// Pushes an expression argument range onto `stack` in reverse order for pre-order walk.
pub(crate) fn push_range(stack: &mut Vec<ExprId>, plan: &PlanRef<'_>, range: Range<u32>) {
  if let Some(arg_li) = plan.expr.arg_slice(range) {
    stack.extend(arg_li.iter().rev().copied());
  }
}

/// Whether one unary operator can be evaluated without raising an error.
pub(crate) const fn unary_leakproof(op: UnaryOp) -> bool {
  matches!(
    op,
    UnaryOp::Not
      | UnaryOp::IsNull
      | UnaryOp::IsNotNull
      | UnaryOp::IsTrue
      | UnaryOp::IsFalse
      | UnaryOp::IsUnknown
      | UnaryOp::BitNot
  )
}

/// Whether one binary operator can be evaluated without raising an error.
///
/// Conservative `LEAKPROOF` whitelist: arithmetic that can overflow or divide
/// by zero, pattern matching, concatenation and every user function stay out.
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

/// Extracts a non-negative `u64` integer literal, unwrapping lossless casts.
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

/// Whether `ty` is a binary-order-preserving equi-join key type safe for
/// pushing a runtime filter into a probe-side local scan.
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

/// Appends the structural plan children of `node`.
fn push_child_li(node: &PlanNode, out: &mut Vec<PlanId>) {
  match node {
    PlanNode::Join(join) => {
      out.push(join.left);
      out.push(join.right);
    }
    PlanNode::SetOp { left, right, .. } => {
      out.push(*left);
      out.push(*right);
    }
    PlanNode::Filter { input, .. }
    | PlanNode::Project { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => out.push(*input),
    PlanNode::Aggregate(agg) => out.push(agg.input),
    PlanNode::Window(window) => out.push(window.input),
    _ => {}
  }
}

/// Collects every `Slot::Subquery` `(plan, kind)` referenced directly by `node`'s
/// expressions.
fn push_node_subquery_ref_li(
  plan: &PlanRef<'_>,
  node: &PlanNode,
  out: &mut Vec<(PlanId, SubqueryKind)>,
) {
  let mut expr_li = Vec::new();
  match node {
    PlanNode::Filter { pred, .. } => expr_li.push(*pred),
    PlanNode::Scan(scan) => {
      if let Some(filter) = scan.filter {
        expr_li.push(filter);
      }
    }
    PlanNode::IndexScan(scan) => {
      if let Some(filter) = scan.filter {
        expr_li.push(filter);
      }
    }
    PlanNode::ViewScan(scan) => {
      if let Some(filter) = scan.filter {
        expr_li.push(filter);
      }
    }
    PlanNode::SysViewScan(scan) => {
      if let Some(filter) = scan.filter {
        expr_li.push(filter);
      }
    }
    PlanNode::Project { item_li, .. } => {
      if let Some(slice) = plan
        .project_item_li
        .get(item_li.start as usize..item_li.end as usize)
      {
        expr_li.extend(slice.iter().map(|item| item.expr));
      }
    }
    PlanNode::Join(join) => {
      if let Some(on) = join.on {
        expr_li.push(on);
      }
    }
    PlanNode::Sort { key_li, .. } => {
      if let Some(slice) = plan
        .sort_key_li
        .get(key_li.start as usize..key_li.end as usize)
      {
        expr_li.extend(slice.iter().map(|key| key.expr));
      }
    }
    PlanNode::Limit {
      limit,
      offset,
      ties,
      ..
    } => {
      if let Some(expr) = limit {
        expr_li.push(*expr);
      }
      if let Some(expr) = offset {
        expr_li.push(*expr);
      }
      if let Some(range) = ties
        && let Some(slice) = plan
          .sort_key_li
          .get(range.start as usize..range.end as usize)
      {
        expr_li.extend(slice.iter().map(|key| key.expr));
      }
    }
    PlanNode::Distinct { on_li, .. } => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(on_li.start as usize..on_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
    }
    PlanNode::Aggregate(agg) => {
      if let Some(slice) = plan
        .expr_ref_li
        .get(agg.group_li.start as usize..agg.group_li.end as usize)
      {
        expr_li.extend_from_slice(slice);
      }
      if let Some(slice) = plan
        .agg_ref_li
        .get(agg.agg_li.start as usize..agg.agg_li.end as usize)
      {
        for &agg_ref in slice {
          if let Some(item) = plan.agg_item_li.get(agg_ref as usize) {
            if let Some(arg) = item.arg {
              expr_li.push(arg);
            }
            if let Some(delim) = item.delim {
              expr_li.push(delim);
            }
            if let Some(filter) = item.filter {
              expr_li.push(filter);
            }
            if let Some(order_slice) = plan
              .sort_key_li
              .get(item.order_li.start as usize..item.order_li.end as usize)
            {
              expr_li.extend(order_slice.iter().map(|key| key.expr));
            }
          }
        }
      }
      if let Some(having) = agg.having {
        expr_li.push(having);
      }
    }
    PlanNode::Window(win) => {
      if let Some(qualify) = win.qualify {
        expr_li.push(qualify);
      }
      if let Some(slice) = plan
        .window_ref_li
        .get(win.window_li.start as usize..win.window_li.end as usize)
      {
        for &win_ref in slice {
          if let Some(item) = plan.window_item_li.get(win_ref as usize) {
            if let Some(arg) = item.arg {
              expr_li.push(arg);
            }
            if let Some(filter) = item.filter {
              expr_li.push(filter);
            }
            if let Some(p_slice) = plan
              .expr_ref_li
              .get(item.partition_li.start as usize..item.partition_li.end as usize)
            {
              expr_li.extend_from_slice(p_slice);
            }
            if let Some(order_slice) = plan
              .sort_key_li
              .get(item.order_li.start as usize..item.order_li.end as usize)
            {
              expr_li.extend(order_slice.iter().map(|key| key.expr));
            }
          }
        }
      }
    }
    _ => {}
  }
  for root_expr in expr_li {
    visit_expr(plan, root_expr, &mut |_, expr_node| {
      if let ExprNode::Param(slot) = expr_node
        && let Some(Slot::Subquery(reference)) = plan.slot_li.get(*slot as usize)
        && reference.plan.index() < plan.node_li.len()
      {
        if let Some((_, existing)) = out.iter_mut().find(|(id, _)| *id == reference.plan) {
          if matches!(*existing, SubqueryKind::Exists)
            && !matches!(reference.kind, SubqueryKind::Exists)
          {
            *existing = reference.kind;
          }
        } else {
          out.push((reference.plan, reference.kind));
        }
      }
    });
  }
}

/// Collects every `Slot::Subquery` `(plan, kind)` transitively reachable from
/// `plan.root`, CTE bodies, and DML-CTE roots.
///
/// Dead/retired subquery slots left behind after decorrelation are ignored.
pub(crate) fn collect_reachable_subquery_li(plan: &PlanRef<'_>) -> Vec<(PlanId, SubqueryKind)> {
  let node_cnt = plan.node_li.len();
  let mut root_li = Vec::with_capacity(1 + plan.cte_li.len() + plan.dml_cte_li.len());
  if plan.root.index() < node_cnt {
    root_li.push(plan.root);
  }
  for cte in plan.cte_li {
    if cte.body.index() < node_cnt && !root_li.contains(&cte.body) {
      root_li.push(cte.body);
    }
  }
  for &(dml_root, _) in plan.dml_cte_li {
    if dml_root.index() < node_cnt && !root_li.contains(&dml_root) {
      root_li.push(dml_root);
    }
  }
  let mut seen = vec![false; node_cnt];
  let mut child_li = Vec::new();
  let mut ref_li = Vec::new();
  let mut out: Vec<(PlanId, SubqueryKind)> = Vec::new();
  let mut r_idx = 0usize;
  while r_idx < root_li.len() {
    let root = root_li[r_idx];
    r_idx += 1;
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
      let idx = id.index();
      if idx >= node_cnt || seen[idx] {
        continue;
      }
      seen[idx] = true;
      let Some(node) = plan.node(id) else {
        continue;
      };
      child_li.clear();
      push_child_li(node, &mut child_li);
      for &child in &child_li {
        if child.index() < node_cnt && !seen[child.index()] {
          stack.push(child);
        }
      }
      ref_li.clear();
      push_node_subquery_ref_li(plan, node, &mut ref_li);
      for (sub_plan, kind) in ref_li.drain(..) {
        if let Some((_, existing)) = out.iter_mut().find(|(id, _)| *id == sub_plan) {
          if matches!(*existing, SubqueryKind::Exists) && !matches!(kind, SubqueryKind::Exists) {
            *existing = kind;
          }
        } else {
          out.push((sub_plan, kind));
        }
        if !root_li.contains(&sub_plan) {
          root_li.push(sub_plan);
        }
      }
    }
  }
  out
}
