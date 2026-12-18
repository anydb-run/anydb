//! Protocol-neutral scan access-path selection.
//!
//! The optimizer owns three decisions that used to live in the embedding
//! executor bridge: which SARGable key ranges a scan can prune, whether a
//! predicate set is a composite primary-key point lookup, and which secondary
//! index is the cheapest candidate. Every input is catalog metadata or a small
//! predicate summary, so a dialect front end can call the same functions
//! without importing a storage or wire crate.

use anydb_base::{ColId, OwnedDatum, ScopeId, SqlType};
use anydb_catalog::{ConstraintKind, IndexKeyAttr, IndexMeta, TableMeta};
use anydb_expr::{BinaryOp, ExprId, ExprIr, UnaryOp};
use anydb_index::ScalarValue;

use crate::ir::{CoveringColSpec, CoveringScanPlan, CoveringSource, SystemColumn};

mod cost;
mod expr;

pub use cost::{
  AccessCost, AccessPath, AccessProbe, IndexMergeBranchChoice, IndexMergeChoice, OrBranchProbe,
  select_access_path, select_index_merge_path,
};
use super::order::index_order_col_li;
pub use expr::index_expression_matches;
use expr::{PlanExprView, compile_index_expr, expr_equal, query_entails_pred};

/// Predicate class one column exposes to index matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredClass {
  /// `column = value`.
  Eq,
  /// `column < value`, `column BETWEEN ...` and similar ranges.
  Range,
}

/// One predicate a scan can evaluate from the index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexPredicate {
  /// Column the predicate constrains.
  pub col_id: ColId,
  /// Predicate class.
  pub class: PredClass,
}

impl IndexPredicate {
  /// Builds one equality predicate.
  pub const fn eq(col_id: ColId) -> Self {
    Self {
      col_id,
      class: PredClass::Eq,
    }
  }

  /// Builds one range predicate.
  pub const fn range(col_id: ColId) -> Self {
    Self {
      col_id,
      class: PredClass::Range,
    }
  }
}

/// One query expression term matched against an index expression or predicate.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ExprProbe<'a> {
  /// Flat expression IR the root lives in.
  pub ir: ExprIr<'a>,
  /// Root node of the expression term.
  pub root: ExprId,
  /// Maps expression column slots to base-table column identifiers.
  pub slot_col_li: &'a [ColId],
  /// Bound literal values for `ExprNode::Param` slots.
  pub param_li: &'a [Option<OwnedDatum>],
}

/// One resolved sort key matched against an index key order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexSortKey {
  /// Sorted column.
  pub col_id: ColId,
  /// Whether the key sorts descending.
  pub desc: bool,
  /// Whether NULLs come first.
  pub nulls_first: bool,
  /// Whether the column may contain `NULL`.
  pub nullable: bool,
}

/// One query comparison over a non-column expression key.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct IndexExprPredicate<'a> {
  /// Expression side of the comparison.
  pub expr: ExprProbe<'a>,
  /// Equality or range comparison class.
  pub class: PredClass,
}

/// Scan facts an index choice depends on.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct IndexProbe<'a> {
  /// Column predicates available to the scan.
  pub pred_li: &'a [IndexPredicate],
  /// Columns the query reads from the scan.
  pub projection_li: &'a [ColId],
  /// Columns the query wants ordered, in sort-key order.
  pub order_col_li: &'a [ColId],
  /// Optional subset of scan slots actually read by enclosing operators.
  pub used_slot_li: Option<&'a [usize]>,
  /// Comparisons over expression keys such as `lower(name) = 'x'`.
  pub expr_pred_li: &'a [IndexExprPredicate<'a>],
  /// Flattened query conjuncts used to prove partial-index predicates.
  pub conj_li: &'a [ExprProbe<'a>],
  /// Sort expressions matched against expression index keys.
  pub order_expr_li: &'a [ExprProbe<'a>],
  /// Resolved sort keys with direction and null placement.
  pub sort_key_li: &'a [IndexSortKey],
}

/// One scored secondary-index candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexChoice<'a> {
  /// Candidate index.
  pub index: &'a IndexMeta,
  /// Number of leading key columns covered by equality predicates.
  pub eq_prefix_len: usize,
  /// Whether the next key column has a range predicate.
  pub range_after_prefix: bool,
  /// Whether the index alone supplies every projected column.
  pub covering: bool,
  /// Whether the index order already satisfies the requested sort.
  pub ordered: bool,
  /// Higher is better.
  pub score: u32,
}

/// Primary-key columns of `meta` in declaration order.
///
/// Returns `None` when the table has no primary key or one of its columns was
/// dropped, because such a handle can no longer address a stored row.
pub fn primary_key_col_li(meta: &TableMeta) -> Option<&[ColId]> {
  meta
    .constraint_li
    .iter()
    .find(|constraint| constraint.kind == ConstraintKind::PrimaryKey)
    .map(|constraint| constraint.col_li.as_slice())
    .filter(|col_li| {
      !col_li.is_empty()
        && col_li
          .iter()
          .all(|col_id| meta.column(*col_id).is_some_and(|column| !column.dropped))
    })
}

/// Whether `pred_li` pins every primary-key column to one equality value.
///
/// A single-column key is the trivial case; a composite key still counts as a
/// point lookup only when every key column has an equality predicate.
pub fn pk_point_col_li<'a>(meta: &'a TableMeta, pred_li: &[IndexPredicate]) -> Option<&'a [ColId]> {
  let key_col_li = primary_key_col_li(meta)?;
  key_col_li
    .iter()
    .all(|col_id| {
      pred_li
        .iter()
        .any(|pred| pred.col_id == *col_id && pred.class == PredClass::Eq)
    })
    .then_some(key_col_li)
}

/// Whether `index` is a physically readable B-tree.
///
/// Expression and partial indexes are readable; their planner matchability is
/// decided separately from their physical layout.
pub fn is_index_usable(index: &IndexMeta) -> bool {
  index.is_btree()
    && index.state.is_public()
    && index.key_attr_li.iter().all(IndexKeyAttr::is_default)
    && (!index.key_col_li.is_empty() || index.expr_raw.is_some())
}

/// Whether `index` is a plain, usable B-tree with no expression or predicate.
pub fn is_plain_btree(index: &IndexMeta) -> bool {
  is_index_usable(index) && index.pred_raw.is_none() && index.expr_raw.is_none()
}

/// Scores every usable secondary index of `meta`.
///
/// Equality prefix length dominates, then range continuation, then covering and
/// ordered matches. The caller picks the best entry with [`select_index`].
pub fn score_index_li<'a>(meta: &'a TableMeta, probe: &IndexProbe<'_>) -> Vec<IndexChoice<'a>> {
  meta
    .index_li
    .iter()
    .filter_map(|index| score_index(meta, index, probe))
    .collect()
}

fn score_index<'a>(
  meta: &'a TableMeta,
  index: &'a IndexMeta,
  probe: &IndexProbe<'_>,
) -> Option<IndexChoice<'a>> {
  if !is_index_usable(index) {
    return None;
  }
  if let Some(pred_raw) = index.pred_raw.as_deref() {
    let pred_plan = compile_index_expr(pred_raw, meta)?;
    if !query_entails_pred(&pred_plan, probe.conj_li) {
      return None;
    }
  }
  let (eq_prefix_len, range_after_prefix, expr_plan) =
    if let Some(expr_raw) = index.expr_raw.as_deref() {
      let plan = compile_index_expr(expr_raw, meta)?;
      let mut eq = false;
      let mut range = false;
      for pred in probe.expr_pred_li {
        if expr_equal(
          &PlanExprView { plan: &plan },
          plan.root(),
          &pred.expr,
          pred.expr.root,
          0,
        ) {
          match pred.class {
            PredClass::Eq => {
              eq = true;
              break;
            }
            PredClass::Range => range = true,
          }
        }
      }
      (usize::from(eq), !eq && range, Some(plan))
    } else {
      let eq = equality_prefix_len(index, probe.pred_li);
      (eq, range_after_prefix(index, probe.pred_li, eq), None)
    };
  let covering = index_covers(meta, index, probe.projection_li, probe.used_slot_li);
  let ordered = match &expr_plan {
    Some(plan) => {
      probe.order_expr_li.len() == 1
        && expr_equal(
          &PlanExprView { plan },
          plan.root(),
          &probe.order_expr_li[0],
          probe.order_expr_li[0].root,
          0,
        )
    }
    None => {
      let order_col_li = index_order_col_li(meta, index)?;
      if probe.sort_key_li.is_empty() {
        index_orders(&order_col_li, probe.order_col_li, eq_prefix_len)
      } else {
        index_orders_rich(&order_col_li, probe.sort_key_li, eq_prefix_len)
      }
    }
  };
  Some(IndexChoice {
    index,
    eq_prefix_len,
    range_after_prefix,
    covering,
    ordered,
    score: index_score(eq_prefix_len, range_after_prefix, covering, ordered),
  })
}

/// Chooses the highest-scoring usable index of `meta`.
///
/// An index that matches no predicate, no projected column and no sort scores
/// zero; it is skipped so a probe with no usable condition returns `None`
/// instead of an unrelated index. Ties break toward fewer key columns and then
/// the lower index id, making the choice deterministic across catalog iteration
/// order.
pub fn select_index<'a>(meta: &'a TableMeta, probe: &IndexProbe<'_>) -> Option<IndexChoice<'a>> {
  let order_requested = !probe.order_col_li.is_empty()
    || !probe.order_expr_li.is_empty()
    || !probe.sort_key_li.is_empty();
  let mut best: Option<IndexChoice<'a>> = None;
  for choice in score_index_li(meta, probe) {
    if choice.score == 0 {
      continue;
    }
    if best.is_none_or(|best| better(choice, best, order_requested)) {
      best = Some(choice);
    }
  }
  best
}

/// Whether `candidate` outranks `current`.
fn better(candidate: IndexChoice<'_>, current: IndexChoice<'_>, order_requested: bool) -> bool {
  if order_requested && candidate.ordered != current.ordered {
    return candidate.ordered;
  }
  candidate.score > current.score
    || (candidate.score == current.score
      && (candidate.index.key_col_li.len() < current.index.key_col_li.len()
        || (candidate.index.key_col_li.len() == current.index.key_col_li.len()
          && index_id(candidate.index) < index_id(current.index))))
}

/// Stable numeric index id for tie-breaking.
fn index_id(index: &IndexMeta) -> u64 {
  index.index_id.get()
}

/// Number of leading key columns covered by equality predicates.
fn equality_prefix_len(index: &IndexMeta, pred_li: &[IndexPredicate]) -> usize {
  index
    .key_col_li
    .iter()
    .take_while(|col_id| {
      pred_li
        .iter()
        .any(|pred| pred.col_id == **col_id && pred.class == PredClass::Eq)
    })
    .count()
}

/// Whether the key column after the equality prefix has a range predicate.
fn range_after_prefix(index: &IndexMeta, pred_li: &[IndexPredicate], prefix: usize) -> bool {
  index.key_col_li.get(prefix).is_some_and(|col_id| {
    pred_li
      .iter()
      .any(|pred| pred.col_id == *col_id && pred.class == PredClass::Range)
  })
}

/// Inputs for deciding whether an index scan can read the index without
/// fetching base-table rows.
#[derive(Debug, Clone, Copy)]
pub struct CoveringCheck<'a> {
  /// Base table catalog metadata.
  pub table: &'a TableMeta,
  /// Candidate secondary index metadata.
  pub index: &'a IndexMeta,
  /// Isolation scope bound on the scan node.
  pub scan_scope_id: Option<ScopeId>,
  /// Columns in scan projection order.
  pub projection_li: &'a [ColId],
  /// Optional subset of scan slots actually read by enclosing operators.
  pub used_slot_li: Option<&'a [usize]>,
  /// Implicit system columns requested by the scan node.
  pub sys_col_li: &'a [SystemColumn],
  /// Whether the scan acquires pessimistic row locks.
  pub has_lock: bool,
}

/// Resolves where one column can be reconstructed losslessly from `index`.
fn covering_source(
  table: &TableMeta,
  index: &IndexMeta,
  col_id: ColId,
) -> Option<(SqlType, usize, bool)> {
  let col = table.column(col_id)?;
  if col.dropped {
    return None;
  }
  if ScalarValue::is_covering_key_type(col.pg_type)
    && let Some(pos) = index.key_col_li.iter().position(|cid| *cid == col_id)
  {
    return Some((col.pg_type, pos, true));
  }
  if ScalarValue::is_covering_include_type(col.pg_type)
    && let Some(pos) = index.include_col_li.iter().position(|cid| *cid == col_id)
  {
    return Some((col.pg_type, pos, false));
  }
  None
}

/// Builds the shared covering-scan descriptor when every required column is
/// losslessly reconstructible from `index` without base-table lookup.
pub fn build_covering_scan_plan(req: &CoveringCheck<'_>) -> Option<CoveringScanPlan> {
  if !is_index_usable(req.index) || req.has_lock || req.scan_scope_id != req.table.scope_id {
    return None;
  }
  let used_slot_li = match req.used_slot_li {
    Some(slot_li) => {
      if slot_li.iter().any(|&slot| slot >= req.projection_li.len()) {
        return None;
      }
      Some(slot_li)
    }
    None => {
      if !req.sys_col_li.is_empty() {
        return None;
      }
      None
    }
  };
  type RawCoveringSlot = (ColId, SqlType, Option<(usize, bool)>);
  let mut raw_li: Vec<RawCoveringSlot> = Vec::with_capacity(req.projection_li.len());
  let mut need_key_pos_li: Vec<usize> = Vec::new();
  let mut need_include_pos_li: Vec<usize> = Vec::new();
  for (slot, &col_id) in req.projection_li.iter().enumerate() {
    if used_slot_li.is_some_and(|slot_li| !slot_li.contains(&slot)) {
      let sql_type = req
        .table
        .column(col_id)
        .map_or(SqlType::Unknown, |col| col.pg_type);
      raw_li.push((col_id, sql_type, None));
      continue;
    }
    let (sql_type, pos, is_key) = covering_source(req.table, req.index, col_id)?;
    if is_key {
      need_key_pos_li.push(pos);
    } else {
      need_include_pos_li.push(pos);
    }
    raw_li.push((col_id, sql_type, Some((pos, is_key))));
  }
  need_key_pos_li.sort_unstable();
  need_key_pos_li.dedup();
  need_include_pos_li.sort_unstable();
  need_include_pos_li.dedup();
  let mut col_li = Vec::with_capacity(raw_li.len());
  for (col_id, sql_type, src_opt) in raw_li {
    let source = src_opt.and_then(|(pos, is_key)| {
      if is_key {
        need_key_pos_li
          .binary_search(&pos)
          .ok()
          .map(|buf_pos| CoveringSource::Key {
            key_pos: pos,
            buf_pos,
          })
      } else {
        need_include_pos_li
          .binary_search(&pos)
          .ok()
          .map(|buf_pos| CoveringSource::Include {
            include_pos: pos,
            buf_pos,
          })
      }
    });
    col_li.push(CoveringColSpec {
      col_id,
      sql_type,
      source,
    });
  }
  let needs_include = !need_include_pos_li.is_empty();
  Some(CoveringScanPlan {
    col_li,
    need_key_pos_li,
    need_include_pos_li,
    needs_include,
  })
}

/// Whether the index alone supplies every projected column losslessly.
///
/// An empty projection such as `COUNT(*)` has no covering demand. Treating it
/// as covered would give every index the covering bonus and let an unrelated
/// index win with no predicate behind it, so an empty projection never covers.
fn index_covers(
  meta: &TableMeta,
  index: &IndexMeta,
  projection_li: &[ColId],
  used_slot_li: Option<&[usize]>,
) -> bool {
  !projection_li.is_empty()
    && is_index_usable(index)
    && used_slot_li.is_none_or(|slot_li| slot_li.iter().all(|&slot| slot < projection_li.len()))
    && projection_li.iter().enumerate().all(|(slot, col_id)| {
      used_slot_li.is_some_and(|slot_li| !slot_li.contains(&slot))
        || covering_source(meta, index, *col_id).is_some()
    })
}

/// Whether the index key order after the equality prefix matches the sort.
fn index_orders(order_key_li: &[ColId], order_col_li: &[ColId], prefix: usize) -> bool {
  if order_col_li.is_empty() {
    return false;
  }
  let fixed_li = &order_key_li[..prefix.min(order_key_li.len())];
  let mut expected = prefix;
  for col_id in order_col_li {
    if fixed_li.contains(col_id) {
      continue;
    }
    if order_key_li.get(expected) != Some(col_id) {
      return false;
    }
    expected = expected.saturating_add(1);
  }
  true
}

/// Matches resolved sort keys, honoring equality prefix, direction and nulls.
fn index_orders_rich(order_key_li: &[ColId], sort_li: &[IndexSortKey], prefix: usize) -> bool {
  if sort_li.is_empty() {
    return false;
  }
  let fixed_li = &order_key_li[..prefix.min(order_key_li.len())];
  let mut expected = prefix;
  let mut dir_opt: Option<bool> = None;
  for key in sort_li {
    if fixed_li.contains(&key.col_id) {
      continue;
    }
    if order_key_li.get(expected) != Some(&key.col_id) {
      return false;
    }
    match dir_opt {
      Some(prev) if prev != key.desc => return false,
      Some(_) => {}
      None => dir_opt = Some(key.desc),
    }
    if key.nullable && key.nulls_first != !key.desc {
      return false;
    }
    expected = expected.saturating_add(1);
  }
  true
}

/// Weighted score of one candidate.
fn index_score(eq_prefix_len: usize, range: bool, covering: bool, ordered: bool) -> u32 {
  let prefix = u32::try_from(eq_prefix_len).unwrap_or(u32::MAX);
  let mut score = prefix.saturating_mul(1_000);
  if range {
    score = score.saturating_add(100);
  }
  if covering {
    score = score.saturating_add(20);
  }
  if ordered {
    score = score.saturating_add(10);
  }
  score
}
