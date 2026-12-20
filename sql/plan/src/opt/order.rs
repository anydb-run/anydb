//! Scan output-ordering contract and redundant `Sort` elimination.
//!
//! A scan advertises the physical key orders it can emit. This module matches
//! query sort keys against those orders while honoring equality-fixed columns,
//! `ASC`/`DESC`, `NULLS FIRST`/`NULLS LAST`, and `Filter`/`Project` column
//! mappings, so a blocking sort is only removed when the scan really produces
//! the requested order.

use anydb_base::ColId;
use anydb_catalog::{IndexMeta, TableMeta};
use anydb_expr::{BinaryOp, ExprId, ExprNode, FuncId};
use anydb_index::index_key_order_preserving;
use anydb_sql_ir::{NullOrder, SortDir};

use crate::{
  ir::{PlanId, PlanIr, PlanNode, PlanRef, ScanOrder, ScanOrderKey, Slot, SortKey},
  opt::{index::primary_key_col_li, keyrange::strip_lossless_cast},
};

/// Available physical orderings of one base-table scan.
///
/// A base-table scan walks the clustered handle, so only the declared primary
/// key order is guaranteed. Secondary indexes are separate physical paths and
/// must not be advertised by the table scan node.
pub fn table_order_li(meta: &TableMeta) -> Vec<ScanOrder> {
  let Some(forward) = pk_scan_order(meta, false) else {
    return Vec::new();
  };
  let reverse = reverse_order(&forward);
  vec![forward, reverse]
}

/// Physical order of a base-table scan in the requested direction.
pub fn pk_scan_order(meta: &TableMeta, reverse: bool) -> Option<ScanOrder> {
  let pk_li = primary_key_col_li(meta)?;
  let order = build_order(meta, pk_li)?;
  Some(orient_order(order, reverse))
}

/// Physical order of one secondary index path in the requested direction.
pub fn index_scan_order(meta: &TableMeta, index: &IndexMeta, reverse: bool) -> Option<ScanOrder> {
  let col_li = index_order_col_li(meta, index)?;
  let order = build_order(meta, &col_li)?;
  Some(orient_order(order, reverse))
}

/// Key columns that define the physical order of one secondary index scan.
///
/// Non-unique index keys append the row handle, which is the primary-key tuple
/// for a keyed table, so the handle columns participate in tie-breaking. A
/// table without a primary key has an opaque synthetic handle and appends
/// nothing.
pub fn index_order_col_li(meta: &TableMeta, index: &IndexMeta) -> Option<Vec<ColId>> {
  if index.expr_raw.is_some() || index.key_col_li.is_empty() {
    return None;
  }
  if !index.key_col_li.iter().all(|col_id| {
    meta
      .column(*col_id)
      .is_some_and(|col| index_key_order_preserving(col.pg_type))
  }) {
    return None;
  }
  let mut col_li = index.key_col_li.clone();
  if let Some(pk_li) = primary_key_col_li(meta)
    && pk_li.iter().all(|col_id| {
      meta
        .column(*col_id)
        .is_some_and(|col| index_key_order_preserving(col.pg_type))
    })
  {
    col_li.extend_from_slice(pk_li);
  }
  Some(col_li)
}

/// Available physical orderings of one secondary index scan.
pub fn index_order_li(meta: &TableMeta, index: &IndexMeta) -> Vec<ScanOrder> {
  let Some(forward) = index_scan_order(meta, index, false) else {
    return Vec::new();
  };
  let reverse = reverse_order(&forward);
  vec![forward, reverse]
}

fn build_order(meta: &TableMeta, key_col_li: &[ColId]) -> Option<ScanOrder> {
  let mut key_li = Vec::with_capacity(key_col_li.len());
  for &col_id in key_col_li {
    let col = meta.column(col_id)?;
    if !index_key_order_preserving(col.pg_type) {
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

fn reverse_order(forward: &ScanOrder) -> ScanOrder {
  ScanOrder {
    key_li: forward
      .key_li
      .iter()
      .map(|key| ScanOrderKey {
        dir: SortDir::Desc,
        null_order: NullOrder::Last,
        ..*key
      })
      .collect(),
  }
}

fn orient_order(forward: ScanOrder, reverse: bool) -> ScanOrder {
  if reverse {
    reverse_order(&forward)
  } else {
    forward
  }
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

/// Resolved sort requirement over one physical scan leaf.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortContract {
  leaf: PlanId,
  fixed_li: Vec<ColId>,
  query_li: Vec<SortKeyQuery>,
}

impl SortContract {
  /// Plan leaf that must produce the ordered rows.
  pub const fn leaf(&self) -> PlanId {
    self.leaf
  }

  /// Whether `order` implies every sort key of this contract.
  pub fn accepts(&self, order: &ScanOrder) -> bool {
    order_satisfies(order, &self.query_li, &self.fixed_li)
  }

  /// Whether any physical order in `orders` implies this contract.
  pub fn accepts_any(&self, orders: &[ScanOrder]) -> bool {
    orders.iter().any(|order| self.accepts(order))
  }
}

/// Resolved grouping requirement over one physical scan leaf for stream aggregation.
///
/// Grouping only needs equal keys to arrive contiguously, so either ascending
/// or descending scan direction and any permutation of the covered key prefix
/// satisfies this contract once equality-fixed columns are skipped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupOrderContract {
  leaf: PlanId,
  fixed_li: Vec<ColId>,
  group_col_li: Vec<ColId>,
}

impl GroupOrderContract {
  /// Plan leaf that must emit grouped rows contiguously.
  pub const fn leaf(&self) -> PlanId {
    self.leaf
  }

  /// Whether `order` guarantees every identical group arrives contiguously.
  pub fn accepts(&self, order: &ScanOrder) -> bool {
    order_satisfies_group(order, &self.group_col_li, &self.fixed_li)
  }
}

/// Whether `order` places every row with equal `group_col_li` values adjacent
/// once `fixed_li` equality-constrained columns are skipped.
pub fn order_satisfies_group(
  order: &ScanOrder,
  group_col_li: &[ColId],
  fixed_li: &[ColId],
) -> bool {
  if group_col_li.is_empty() {
    return true;
  }
  if order.key_li.is_empty() {
    return false;
  }
  let mut dir_opt: Option<SortDir> = None;
  let mut matched = vec![false; group_col_li.len()];
  for key in &order.key_li {
    match dir_opt {
      Some(prev) if prev != key.dir => return false,
      Some(_) => {}
      None => dir_opt = Some(key.dir),
    }
    if fixed_li.contains(&key.col_id) {
      continue;
    }
    let mut hit = false;
    for (idx, &col_id) in group_col_li.iter().enumerate() {
      if col_id == key.col_id {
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

/// Resolves the grouping order requirement of `input` down to one scan leaf.
///
/// Only `Filter`, `Project` and `Limit` chains reaching a `Scan` or
/// `IndexScan` qualify. Every grouping expression must map directly (up to
/// lossless casts) to a base-table column.
pub fn resolve_group_order(
  plan: &PlanRef<'_>,
  input: PlanId,
  group_expr_li: &[ExprId],
) -> Option<GroupOrderContract> {
  if group_expr_li.is_empty() {
    return None;
  }
  let (leaf, map, fixed_li) = resolve_scan_chain(plan, input)?;
  let mut group_col_li = Vec::with_capacity(group_expr_li.len());
  for &expr in group_expr_li {
    let slot = unwrap_slot(plan, expr)?;
    let col_id = map.get(slot).copied().flatten()?;
    if !group_col_li.contains(&col_id) {
      group_col_li.push(col_id);
    }
  }
  Some(GroupOrderContract {
    leaf,
    fixed_li,
    group_col_li,
  })
}

/// Resolved scan leaf, slot-to-base-column map, and equality-fixed columns.
type ScanChain = (PlanId, Vec<Option<ColId>>, Vec<ColId>);

/// Walks `Filter`, `Project` and `Limit` down to one scan leaf, returning the
/// leaf id, slot-to-base-column map, and equality-fixed base columns.
fn resolve_scan_chain(plan: &PlanRef<'_>, input: PlanId) -> Option<ScanChain> {
  let mut chain = Vec::new();
  let mut cur = input;
  loop {
    chain.push(cur);
    match plan.node(cur)? {
      PlanNode::Project { input, .. }
      | PlanNode::Filter { input, .. }
      | PlanNode::Limit { input, .. } => cur = *input,
      PlanNode::Scan(_) | PlanNode::IndexScan(_) => break,
      _ => return None,
    }
    if chain.len() > 256 {
      return None;
    }
  }
  let leaf = *chain.last()?;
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
  match plan.node(leaf)? {
    PlanNode::Scan(scan) => {
      if let Some(pred) = scan.filter {
        collect_eq_fixed(plan, pred, &map, &mut fixed_li);
      }
    }
    PlanNode::IndexScan(scan) => {
      if let Some(pred) = scan.filter {
        collect_eq_fixed(plan, pred, &map, &mut fixed_li);
      }
    }
    _ => return None,
  }
  for node_id in chain.iter().rev().skip(1) {
    match plan.node(*node_id)? {
      PlanNode::Filter { pred, .. } => collect_eq_fixed(plan, *pred, &map, &mut fixed_li),
      PlanNode::Limit { .. } => {}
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
  Some((leaf, map, fixed_li))
}

/// Resolves the sort requirement of `input` down to one scan leaf.
///
/// The walker only crosses `Filter`, `Project` and `Limit` chains down to a
/// `Scan` or `IndexScan`. Any other operator blocks elimination. The returned
/// contract
/// carries the base-column mapping and equality-fixed columns, but not the
/// leaf's order claim: callers bind the actual physical path after selection.
pub fn resolve_sort(
  plan: &PlanRef<'_>,
  input: PlanId,
  sort_key_li: &[SortKey],
  resolve_null: &impl Fn(SortDir) -> NullOrder,
) -> Option<SortContract> {
  if sort_key_li.is_empty() {
    return None;
  }
  let (leaf, map, fixed_li) = resolve_scan_chain(plan, input)?;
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
  Some(SortContract {
    leaf,
    fixed_li,
    query_li,
  })
}

fn leaf_order_li(plan: &PlanRef<'_>, leaf: PlanId) -> Option<Vec<ScanOrder>> {
  match plan.node(leaf)? {
    PlanNode::Scan(scan) => Some(scan.order_li.clone()),
    PlanNode::IndexScan(scan) => Some(scan.order_li.clone()),
    _ => None,
  }
}

/// Whether `input` produces rows already ordered by `sort_key_li`.
///
/// Uses the order declared by the plan leaf. Execution lowering binds the
/// actual built path through [`resolve_sort`] and [`SortContract::accepts`].
pub fn input_sorted(
  plan: &PlanRef<'_>,
  input: PlanId,
  sort_key_li: &[SortKey],
  resolve_null: &impl Fn(SortDir) -> NullOrder,
) -> bool {
  let Some(contract) = resolve_sort(plan, input, sort_key_li, resolve_null) else {
    return false;
  };
  let Some(orders) = leaf_order_li(plan, contract.leaf()) else {
    return false;
  };
  contract.accepts_any(&orders)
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

/// Collects base columns equality-constrained to a constant by `pred`.
pub fn collect_eq_fixed(
  plan: &PlanRef<'_>,
  pred: ExprId,
  map: &[Option<ColId>],
  out: &mut Vec<ColId>,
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
    if plan.is_set_returning(id) {
      return false;
    }
    let Some(node) = plan.expr.node(id) else {
      return false;
    };
    match node {
      ExprNode::Column(_) => return false,
      ExprNode::SqlUdf(_) => return false,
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

fn unwrap_slot(plan: &PlanRef<'_>, expr: ExprId) -> Option<usize> {
  let inner = strip_lossless_cast(plan, expr)?;
  match plan.expr.node(inner)? {
    ExprNode::Column(slot) => Some(*slot as usize),
    _ => None,
  }
}

/// Rewrites `plan` so every `Sort` whose input already satisfies its key order
/// is bypassed by its consumers and the plan root.
pub fn elide_redundant_sort(plan: &mut PlanIr, resolve_null: impl Fn(SortDir) -> NullOrder) {
  let node_cnt = plan.node_li.len();
  let mut elided = vec![false; node_cnt];
  let mut bypass = vec![None; node_cnt];
  loop {
    let mut changed = false;
    {
      let view = plan.as_ref();
      for idx in 0..node_cnt {
        if elided[idx] {
          continue;
        }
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
          changed = true;
        }
      }
    }
    if !changed {
      break;
    }
    apply_sort_bypass(plan, node_cnt, &elided, &bypass);
  }
}

fn canonical_sort_id(mut id: PlanId, elided: &[bool], bypass: &[Option<PlanId>]) -> PlanId {
  for _ in 0..elided.len().max(1) {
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
}

fn apply_sort_bypass(
  plan: &mut PlanIr,
  node_cnt: usize,
  elided: &[bool],
  bypass: &[Option<PlanId>],
) {
  let canonical = |id: PlanId| canonical_sort_id(id, elided, bypass);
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
