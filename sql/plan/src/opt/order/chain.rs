//! Physical ordering chain resolution across filters, projections and joins.

use anydb_base::{ColId, SqlType};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_sql_ir::{JoinKind, NullOrder, SortDir};

use crate::{
  ir::{PlanId, PlanNode, PlanRef, Slot},
  opt::{keyrange::strip_lossless_cast, reorder::ReorderReport},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyId {
  Col(ColId),
  Slot(usize),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct KeyItem {
  pub(super) id: KeyId,
  pub(super) dir: SortDir,
  pub(super) null_order: NullOrder,
  pub(super) nullable: bool,
}

pub(super) fn keys_satisfy_sort(
  provided: &[KeyItem],
  required: &[KeyItem],
  fixed_li: &[KeyId],
) -> bool {
  let mut pos = 0usize;
  for query in required {
    if fixed_li.contains(&query.id) {
      continue;
    }
    while pos < provided.len() && fixed_li.contains(&provided[pos].id) {
      pos += 1;
    }
    let Some(key) = provided.get(pos) else {
      return false;
    };
    if key.id != query.id || key.dir != query.dir {
      return false;
    }
    if (query.nullable || key.nullable) && key.null_order != query.null_order {
      return false;
    }
    pos += 1;
  }
  true
}

/// Checks whether a prefix of `provided` covers all non-fixed entries of
/// `required`, regardless of per-column sort directions or permutations.
pub(super) fn prefix_covers_group<K: PartialEq>(
  provided: &[K],
  required: &[K],
  fixed_li: &[K],
) -> bool {
  if required.is_empty() {
    return true;
  }
  if provided.is_empty() {
    return false;
  }
  let mut matched: Vec<bool> = required.iter().map(|id| fixed_li.contains(id)).collect();
  for id in provided {
    if fixed_li.contains(id) {
      continue;
    }
    let mut hit = false;
    for (idx, target) in required.iter().enumerate() {
      if target == id {
        matched[idx] = true;
        hit = true;
      }
    }
    if !hit {
      break;
    }
  }
  matched.iter().all(|&done| done)
}

pub(super) const fn norm_dir(dir: SortDir) -> SortDir {
  if matches!(dir, SortDir::Desc) {
    SortDir::Desc
  } else {
    SortDir::Asc
  }
}

pub(super) const fn default_scan_null(dir: SortDir) -> NullOrder {
  if matches!(dir, SortDir::Desc) {
    NullOrder::Last
  } else {
    NullOrder::First
  }
}

pub(super) const fn stream_agg_col_ty_safe(ty: SqlType) -> bool {
  matches!(
    ty,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::Oid
      | SqlType::Uuid
      | SqlType::Bytea
      | SqlType::Numeric
  )
}

pub(super) fn join_order_preserving(
  report: Option<&ReorderReport>,
  join_id: PlanId,
  kind: JoinKind,
) -> bool {
  // MergeJoin has no physical executor, and an inner/cross PkLookupJoin may
  // swap its output sides. Only the non-swapping outer/semi PkLookupJoin
  // lowers to a real operator that preserves `join.left` row order.
  matches!(kind, JoinKind::Left | JoinKind::Semi | JoinKind::AntiSemi)
    && report.is_some_and(|r| r.index_join_li.contains(&join_id))
}

pub(super) fn node_output_width(plan: &PlanRef<'_>, id: PlanId) -> Option<usize> {
  match plan.node(id)? {
    PlanNode::Scan(s) => Some(s.col_li.end.saturating_sub(s.col_li.start) as usize),
    PlanNode::IndexScan(s) => Some(s.col_li.end.saturating_sub(s.col_li.start) as usize),
    PlanNode::Project { item_li, .. } => Some(item_li.end.saturating_sub(item_li.start) as usize),
    PlanNode::Aggregate(a) => Some(
      a.group_li.end.saturating_sub(a.group_li.start) as usize
        + a.agg_li.end.saturating_sub(a.agg_li.start) as usize,
    ),
    PlanNode::Filter { input, .. }
    | PlanNode::Sort { input, .. }
    | PlanNode::Limit { input, .. }
    | PlanNode::Distinct { input, .. }
    | PlanNode::Lateral { input, .. }
    | PlanNode::CteRef(input) => node_output_width(plan, *input),
    PlanNode::Join(j) => {
      let left = node_output_width(plan, j.left)?;
      if j.kind.emits_left_only() {
        Some(left)
      } else if j.kind.is_outer_semi() {
        Some(left.saturating_add(1))
      } else {
        Some(left.saturating_add(node_output_width(plan, j.right)?))
      }
    }
    PlanNode::Values(v) => Some(v.col_len as usize),
    PlanNode::ViewScan(v) => Some(v.col_len as usize),
    PlanNode::SysViewScan(v) => Some(v.col_len as usize),
    PlanNode::TableFunc(tf) => Some(tf.col_len as usize),
    PlanNode::SingleRow => Some(0),
    PlanNode::Window(w) => {
      Some((w.input_col_len as usize) + w.window_li.end.saturating_sub(w.window_li.start) as usize)
    }
    _ => None,
  }
}

pub(super) struct OrderChain {
  pub(super) leaf: PlanId,
  /// `None` at the bottom means identity slot map (`KeyId::Slot(s)`).
  pub(super) map: Option<Vec<Option<KeyId>>>,
  pub(super) fixed_li: Vec<KeyId>,
  /// Guaranteed items when the chain ends at `PlanNode::Sort`.
  pub(super) sorted_li: Option<Vec<KeyItem>>,
  pub(super) required_group_li: Vec<Vec<ColId>>,
}

impl OrderChain {
  pub(super) fn lookup(&self, slot: usize) -> Option<KeyId> {
    match &self.map {
      None => Some(KeyId::Slot(slot)),
      Some(li) => li.get(slot).copied().flatten(),
    }
  }
  pub(super) fn fixed_cols(&self) -> Vec<ColId> {
    self
      .fixed_li
      .iter()
      .filter_map(|k| match k {
        KeyId::Col(c) => Some(*c),
        KeyId::Slot(_) => None,
      })
      .collect()
  }
}

pub(super) fn lookup_map(map: &Option<Vec<Option<KeyId>>>, slot: usize) -> Option<KeyId> {
  match map {
    None => Some(KeyId::Slot(slot)),
    Some(li) => li.get(slot).copied().flatten(),
  }
}

pub(super) fn resolve_order_chain(
  plan: &PlanRef<'_>,
  input: PlanId,
  report: Option<&ReorderReport>,
  resolve_null: &impl Fn(SortDir) -> NullOrder,
) -> Option<OrderChain> {
  let mut chain = Vec::new();
  let mut cur = input;
  loop {
    chain.push(cur);
    match plan.node(cur)? {
      PlanNode::Project { input, .. }
      | PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. } => cur = *input,
      PlanNode::Aggregate(agg) if agg.grouping_set_li.is_empty() => cur = agg.input,
      PlanNode::Join(join) if join_order_preserving(report, cur, join.kind) => cur = join.left,
      PlanNode::Sort { .. } | PlanNode::Scan(_) | PlanNode::IndexScan(_) => break,
      _ => return None,
    }
    if chain.len() > 256 {
      return None;
    }
  }
  let leaf = *chain.last()?;
  let (mut map, mut cur_width, mut fixed_li, sorted_li) = match plan.node(leaf)? {
    PlanNode::Sort {
      input: sort_in,
      key_li,
    } => {
      let slice = plan
        .sort_key_li
        .get(key_li.start as usize..key_li.end as usize)?;
      let mut items = Vec::with_capacity(slice.len());
      for key in slice {
        let Some(slot) = unwrap_slot(plan, key.expr) else {
          break;
        };
        let dir = norm_dir(key.dir);
        let null_order = if key.null_order == NullOrder::Default {
          resolve_null(dir)
        } else {
          key.null_order
        };
        items.push(KeyItem {
          id: KeyId::Slot(slot),
          dir,
          null_order,
          nullable: plan.expr_ty(key.expr).nullable,
        });
      }
      if items.is_empty() {
        return None;
      }
      (
        None,
        node_output_width(plan, *sort_in),
        Vec::new(),
        Some(items),
      )
    }
    PlanNode::Scan(s) => {
      let init: Vec<Option<KeyId>> = plan
        .col_ref_li
        .get(s.col_li.start as usize..s.col_li.end as usize)?
        .iter()
        .copied()
        .map(|c| Some(KeyId::Col(c)))
        .collect();
      let (w, map, mut fixed) = (Some(init.len()), Some(init), Vec::new());
      if let Some(pred) = s.filter {
        collect_eq_fixed_key(plan, pred, &|sl| lookup_map(&map, sl), &mut fixed);
      }
      (map, w, fixed, None)
    }
    PlanNode::IndexScan(s) => {
      let init: Vec<Option<KeyId>> = plan
        .col_ref_li
        .get(s.col_li.start as usize..s.col_li.end as usize)?
        .iter()
        .copied()
        .map(|c| Some(KeyId::Col(c)))
        .collect();
      let (w, map, mut fixed) = (Some(init.len()), Some(init), Vec::new());
      if let Some(pred) = s.filter {
        collect_eq_fixed_key(plan, pred, &|sl| lookup_map(&map, sl), &mut fixed);
      }
      (map, w, fixed, None)
    }
    _ => return None,
  };
  let mut required_group_li = Vec::new();
  for node_id in chain.iter().rev().skip(1) {
    match plan.node(*node_id)? {
      PlanNode::Filter { pred, .. } => {
        collect_eq_fixed_key(plan, *pred, &|s| lookup_map(&map, s), &mut fixed_li)
      }
      PlanNode::Limit { .. } => {}
      PlanNode::Project { item_li, .. } => {
        let slice = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)?;
        let next: Vec<Option<KeyId>> = slice
          .iter()
          .map(|it| unwrap_slot(plan, it.expr).and_then(|s| lookup_map(&map, s)))
          .collect();
        cur_width = Some(next.len());
        map = Some(next);
      }
      PlanNode::Aggregate(agg) => {
        let slice = plan
          .expr_ref_li
          .get(agg.group_li.start as usize..agg.group_li.end as usize)?;
        if slice.is_empty() {
          return None;
        }
        let agg_cnt = agg.agg_li.end.saturating_sub(agg.agg_li.start) as usize;
        let (mut group_keys, mut next) = (
          Vec::with_capacity(slice.len()),
          Vec::with_capacity(slice.len() + agg_cnt),
        );
        for &expr in slice {
          if !stream_agg_col_ty_safe(plan.expr_ty(expr).sql_type) {
            return None;
          }
          let key = lookup_map(&map, unwrap_slot(plan, expr)?)?;
          if !group_keys.contains(&key) {
            group_keys.push(key);
          }
          next.push(Some(key));
        }
        if let Some(items) = &sorted_li {
          let prov: Vec<KeyId> = items.iter().map(|i| i.id).collect();
          if !prefix_covers_group(&prov, &group_keys, &fixed_li) {
            return None;
          }
        } else {
          required_group_li.push(
            group_keys
              .iter()
              .filter_map(|k| match k {
                KeyId::Col(c) => Some(*c),
                KeyId::Slot(_) => None,
              })
              .collect(),
          );
        }
        next.resize(next.len() + agg_cnt, None);
        cur_width = Some(next.len());
        map = Some(next);
      }
      PlanNode::Join(join) => {
        let extra = if join.kind.emits_left_only() {
          0
        } else if join.kind.is_outer_semi() {
          1
        } else {
          node_output_width(plan, join.right)?
        };
        if extra > 0 {
          let left_w = cur_width.or_else(|| node_output_width(plan, join.left))?;
          let mut next = map.unwrap_or_else(|| (0..left_w).map(|i| Some(KeyId::Slot(i))).collect());
          next.resize(left_w.saturating_add(extra), None);
          cur_width = Some(next.len());
          map = Some(next);
        }
      }
      _ => return None,
    }
  }
  Some(OrderChain {
    leaf,
    map,
    fixed_li,
    sorted_li,
    required_group_li,
  })
}

pub(super) fn collect_eq_fixed_key<K: Copy + Eq>(
  plan: &PlanRef<'_>,
  pred: ExprId,
  resolve: &impl Fn(usize) -> Option<K>,
  out: &mut Vec<K>,
) {
  let mut stack = vec![pred];
  while let Some(id) = stack.pop() {
    match plan.expr.node(id) {
      Some(ExprNode::And(left, right)) => {
        stack.push(*right);
        stack.push(*left);
      }
      Some(ExprNode::Binary {
        op: BinaryOp::Eq,
        left,
        right,
      }) => {
        let key = if expr_is_const(plan, *right) {
          unwrap_slot(plan, *left).and_then(resolve)
        } else if expr_is_const(plan, *left) {
          unwrap_slot(plan, *right).and_then(resolve)
        } else {
          None
        };
        if let Some(k) = key
          && !out.contains(&k)
        {
          out.push(k);
        }
      }
      _ => {}
    }
  }
}

/// Collects base columns equality-constrained to a constant by `pred`.
pub(super) fn expr_is_const(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stack = vec![root];
  let mut steps = 0usize;
  while let Some(id) = stack.pop() {
    steps += 1;
    if steps > 256 || plan.is_set_returning(id) {
      return false;
    }
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
      ExprNode::Column(_) | ExprNode::SqlUdf(_) => return false,
      ExprNode::Param(slot) => {
        if matches!(
          plan.slot_li.get(*slot as usize),
          Some(Slot::Subquery(_) | Slot::OuterRef(_))
        ) {
          return false;
        }
      }
      ExprNode::Unary { arg, .. } | ExprNode::Cast { arg, .. } | ExprNode::Not(arg) => {
        stack.push(*arg)
      }
      ExprNode::Binary { left, right, .. }
      | ExprNode::And(left, right)
      | ExprNode::Or(left, right)
      | ExprNode::NullIf(left, right)
      | ExprNode::IsDistinct { left, right, .. } => {
        stack.push(*right);
        stack.push(*left);
      }
      ExprNode::Case {
        when_li, default, ..
      } => {
        if let Some(arg_li) = plan.expr.arg_slice(when_li.clone()) {
          stack.extend(arg_li.iter().copied());
        }
        stack.push(*default);
      }
      ExprNode::FuncCall { id, arg_li } => {
        if id.is_volatile() || *id == FuncId::ExtFunc || matches!(id, FuncId::SqlUdf(_)) {
          return false;
        }
        if let Some(args) = plan.expr.arg_slice(arg_li.clone()) {
          stack.extend(args.iter().copied());
        }
      }
      ExprNode::Coalesce(range) => {
        if let Some(arg_li) = plan.expr.arg_slice(range.clone()) {
          stack.extend(arg_li.iter().copied());
        }
      }
      _ => {}
    }
  }
  true
}

pub(crate) fn unwrap_slot(plan: &PlanRef<'_>, expr: ExprId) -> Option<usize> {
  let inner = strip_lossless_cast(plan, expr)?;
  match plan.expr.node(inner)? {
    ExprNode::Column(slot) => Some(*slot as usize),
    _ => None,
  }
}
