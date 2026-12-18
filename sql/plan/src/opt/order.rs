//! Scan output-ordering contract and redundant `Sort` elimination.
//!
//! A scan advertises the physical key orders it can emit. This module matches
//! query sort keys against those orders while honoring equality-fixed columns,
//! `ASC`/`DESC`, `NULLS FIRST`/`NULLS LAST`, and `Filter`/`Project` column
//! mappings, so a blocking sort is only removed when the scan really produces
//! the requested order.

use anydb_base::{ColId, SqlType};
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_expr::{BinaryOp, ExprId, ExprNode};
use anydb_sql_ir::{NullOrder, SortDir};

use crate::{
  ir::{PlanId, PlanIr, PlanNode, PlanRef, ScanOrder, ScanOrderKey, SortKey},
  opt::index::{is_plain_btree, primary_key_col_li},
};

/// Available physical orderings of one table scan.
pub fn table_order_li(meta: &TableMeta) -> Vec<ScanOrder> {
  let mut out = Vec::new();
  if let Some(pk_li) = primary_key_col_li(meta)
    && let Some(order) = build_order(meta, pk_li)
  {
    push_order_pair(&mut out, order);
  }
  for index in &meta.index_li {
    if is_plain_btree(index)
      && !index.key_col_li.is_empty()
      && let Some(order) = build_order(meta, &index.key_col_li)
    {
      push_order_pair(&mut out, order);
    }
  }
  out
}

/// Available physical orderings of one secondary index scan.
pub fn index_order_li(meta: &TableMeta, index: &IndexMeta) -> Vec<ScanOrder> {
  let mut out = Vec::new();
  if index.expr_raw.is_none()
    && !index.key_col_li.is_empty()
    && let Some(order) = build_order(meta, &index.key_col_li)
  {
    push_order_pair(&mut out, order);
  }
  out
}

fn build_order(meta: &TableMeta, key_col_li: &[ColId]) -> Option<ScanOrder> {
  let mut key_li = Vec::with_capacity(key_col_li.len());
  for &col_id in key_col_li {
    let col = meta.column(col_id)?;
    if col.pg_type == SqlType::Jsonb {
      return None;
    }
    key_li.push((col_id, !col.not_null));
  }
  Some(ScanOrder {
    key_li: key_li
      .into_iter()
      .map(|(col_id, nullable)| ScanOrderKey {
        col_id,
        dir: SortDir::Asc,
        null_order: NullOrder::First,
        nullable,
      })
      .collect(),
  })
}

fn push_order_pair(out: &mut Vec<ScanOrder>, forward: ScanOrder) {
  let reverse = ScanOrder {
    key_li: forward
      .key_li
      .iter()
      .map(|key| ScanOrderKey {
        dir: SortDir::Desc,
        null_order: NullOrder::Last,
        ..*key
      })
      .collect(),
  };
  out.push(forward);
  out.push(reverse);
}

/// One resolved sort key after default null placement is applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SortKeyQuery {
  /// Base-table column sorted by this key.
  pub col_id: ColId,
  /// Requested sort direction.
  pub dir: SortDir,
  /// Requested null placement.
  pub null_order: NullOrder,
  /// Whether the column may contain `NULL`.
  pub nullable: bool,
}

/// Whether `input` produces rows already ordered by `sort_key_li`.
///
/// The walker only crosses `Filter` and `Project` chains down to a `Scan` or
/// `IndexScan`. Any other operator blocks elimination.
pub fn input_sorted(
  plan: &PlanRef<'_>,
  input: PlanId,
  sort_key_li: &[SortKey],
  resolve_null: &impl Fn(SortDir) -> NullOrder,
) -> bool {
  if sort_key_li.is_empty() {
    return false;
  }
  let Some((orders, fixed_li, query_li)) =
    resolve_sort_contract(plan, input, sort_key_li, resolve_null)
  else {
    return false;
  };
  orders
    .iter()
    .any(|order| order_satisfies(order, &query_li, &fixed_li))
}

type SortContract = (Vec<ScanOrder>, Vec<ColId>, Vec<SortKeyQuery>);

fn resolve_sort_contract(
  plan: &PlanRef<'_>,
  input: PlanId,
  sort_key_li: &[SortKey],
  resolve_null: &impl Fn(SortDir) -> NullOrder,
) -> Option<SortContract> {
  let mut chain = Vec::new();
  let mut cur = input;
  loop {
    chain.push(cur);
    match plan.node(cur)? {
      PlanNode::Project { input, .. } | PlanNode::Filter { input, .. } => cur = *input,
      PlanNode::Scan(_) | PlanNode::IndexScan(_) => break,
      _ => return None,
    }
    if chain.len() > 256 {
      return None;
    }
  }
  let leaf = *chain.last()?;
  let orders = match plan.node(leaf)? {
    PlanNode::Scan(scan) => scan.order_li.clone(),
    PlanNode::IndexScan(scan) => scan.order_li.clone(),
    _ => return None,
  };
  if orders.is_empty() {
    return None;
  }
  let col_range = match plan.node(leaf)? {
    PlanNode::Scan(scan) => scan.col_li.clone(),
    PlanNode::IndexScan(scan) => scan.col_li.clone(),
    _ => return None,
  };
  let mut map: Vec<Option<ColId>> = plan
    .col_ref_li
    .get(col_range.start as usize..col_range.end as usize)
    .map(|slice| slice.iter().copied().map(Some).collect())?;
  let mut fixed_li = Vec::new();
  if let PlanNode::Scan(scan) = plan.node(leaf)?
    && let Some(pred) = scan.filter
  {
    collect_eq_fixed(plan, pred, &map, &mut fixed_li);
  }
  for node_id in chain.iter().rev().skip(1) {
    match plan.node(*node_id)? {
      PlanNode::Filter { pred, .. } => collect_eq_fixed(plan, *pred, &map, &mut fixed_li),
      PlanNode::Project { item_li, .. } => {
        let item_slice = plan
          .project_item_li
          .get(item_li.start as usize..item_li.end as usize)?;
        let mut next = Vec::with_capacity(item_slice.len());
        for item in item_slice {
          let mapped =
            unwrap_slot(plan, item.expr).and_then(|slot| map.get(slot).copied().flatten());
          next.push(mapped);
        }
        map = next;
      }
      _ => return None,
    }
  }
  let mut query_li = Vec::with_capacity(sort_key_li.len());
  for key in sort_key_li {
    let slot = unwrap_slot(plan, key.expr)?;
    let col_id = map.get(slot).copied().flatten()?;
    let dir = if key.dir == SortDir::Desc {
      SortDir::Desc
    } else {
      SortDir::Asc
    };
    let null_order = if key.null_order == NullOrder::Default {
      resolve_null(key.dir)
    } else {
      key.null_order
    };
    let nullable = plan.expr_ty(key.expr).nullable;
    query_li.push(SortKeyQuery {
      col_id,
      dir,
      null_order,
      nullable,
    });
  }
  Some((orders, fixed_li, query_li))
}

fn order_satisfies(order: &ScanOrder, query_li: &[SortKeyQuery], fixed_li: &[ColId]) -> bool {
  let mut pos = 0usize;
  let mut dir_opt: Option<SortDir> = None;
  for query in query_li {
    if fixed_li.contains(&query.col_id) {
      continue;
    }
    while pos < order.key_li.len() && fixed_li.contains(&order.key_li[pos].col_id) {
      pos += 1;
    }
    let Some(key) = order.key_li.get(pos) else {
      return false;
    };
    if key.col_id != query.col_id {
      return false;
    }
    if key.dir != query.dir {
      return false;
    }
    match dir_opt {
      Some(prev) if prev != query.dir => return false,
      Some(_) => {}
      None => dir_opt = Some(query.dir),
    }
    if query.nullable && key.null_order != query.null_order {
      return false;
    }
    pos += 1;
  }
  true
}

fn collect_eq_fixed(plan: &PlanRef<'_>, pred: ExprId, map: &[Option<ColId>], out: &mut Vec<ColId>) {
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
        let col = if expr_is_const(plan, *right) {
          unwrap_slot(plan, *left).and_then(|slot| map.get(slot).copied().flatten())
        } else if expr_is_const(plan, *left) {
          unwrap_slot(plan, *right).and_then(|slot| map.get(slot).copied().flatten())
        } else {
          None
        };
        if let Some(col_id) = col
          && !out.contains(&col_id)
        {
          out.push(col_id);
        }
      }
      _ => {}
    }
  }
}

fn expr_is_const(plan: &PlanRef<'_>, root: ExprId) -> bool {
  let mut stack = vec![root];
  let mut steps = 0usize;
  while let Some(id) = stack.pop() {
    steps += 1;
    if steps > 256 {
      return false;
    }
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
      ExprNode::Column(_) => return false,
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
      ExprNode::Coalesce(range) | ExprNode::FuncCall { arg_li: range, .. } => {
        if let Some(arg_li) = plan.expr.arg_slice(range.clone()) {
          stack.extend(arg_li.iter().copied());
        }
      }
      _ => {}
    }
  }
  true
}

fn unwrap_slot(plan: &PlanRef<'_>, mut expr: ExprId) -> Option<usize> {
  for _ in 0..64 {
    match plan.expr.node(expr)? {
      ExprNode::Column(slot) => return Some(*slot as usize),
      ExprNode::Cast { arg, to, .. } => {
        let from = plan.expr_ty(*arg).sql_type;
        if same_type_family(from, *to) {
          expr = *arg;
        } else {
          return None;
        }
      }
      _ => return None,
    }
  }
  None
}

fn same_type_family(left: SqlType, right: SqlType) -> bool {
  if left == right {
    return true;
  }
  let int_pair = matches!(
    left,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
  ) && matches!(
    right,
    SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8
  );
  let text_pair = matches!(left, SqlType::Text | SqlType::Varchar | SqlType::Char)
    && matches!(right, SqlType::Text | SqlType::Varchar | SqlType::Char);
  int_pair || text_pair
}

/// Rewrites `plan` so every `Sort` whose input already satisfies its key order
/// is bypassed by its consumers and the plan root.
pub fn elide_redundant_sort(plan: &mut PlanIr, resolve_null: impl Fn(SortDir) -> NullOrder) {
  let node_cnt = plan.node_li.len();
  let mut elided = vec![false; node_cnt];
  let mut bypass = vec![None; node_cnt];
  {
    let view = plan.as_ref();
    for idx in 0..node_cnt {
      let Some(PlanNode::Sort { input, key_li }) = view.node(PlanId(idx as u32)) else {
        continue;
      };
      let Some(key_slice) = view
        .sort_key_li
        .get(key_li.start as usize..key_li.end as usize)
      else {
        continue;
      };
      if input_sorted(&view, *input, key_slice, &resolve_null) {
        elided[idx] = true;
        bypass[idx] = Some(*input);
      }
    }
  }
  let canonical = |mut id: PlanId| -> PlanId {
    for _ in 0..node_cnt.max(1) {
      let idx = id.index();
      if !elided.get(idx).copied().unwrap_or(false) {
        break;
      }
      let Some(next) = bypass.get(idx).copied().flatten() else {
        break;
      };
      id = next;
    }
    id
  };
  for node in plan.node_li.iter_mut().take(node_cnt) {
    match node {
      PlanNode::Filter { input, .. }
      | PlanNode::Project { input, .. }
      | PlanNode::Sort { input, .. }
      | PlanNode::Limit { input, .. }
      | PlanNode::Distinct { input, .. }
      | PlanNode::Lateral { input, .. } => *input = canonical(*input),
      PlanNode::CteRef(input) => *input = canonical(*input),
      PlanNode::Aggregate(agg) => agg.input = canonical(agg.input),
      PlanNode::Window(win) => win.input = canonical(win.input),
      PlanNode::Join(join) => {
        join.left = canonical(join.left);
        join.right = canonical(join.right);
      }
      PlanNode::SetOp { left, right, .. } => {
        *left = canonical(*left);
        *right = canonical(*right);
      }
      PlanNode::Explain(exp) => exp.input = canonical(exp.input),
      _ => {}
    }
  }
  plan.node_li.truncate(node_cnt);
  plan.root = canonical(plan.root);
}
