//! Protocol-neutral scan access-path selection.
//!
//! The optimizer owns three decisions that used to live in the embedding
//! executor bridge: which SARGable key ranges a scan can prune, whether a
//! predicate set is a composite primary-key point lookup, and which secondary
//! index is the cheapest candidate. Every input is catalog metadata or a small
//! predicate summary, so a dialect front end can call the same functions
//! without importing a storage or wire crate.

use anydb_base::ColId;
use anydb_catalog::{ConstraintKind, IndexKeyAttr, IndexMeta, TableMeta};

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

/// Scan facts an index choice depends on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct IndexProbe<'a> {
  /// Column predicates available to the scan.
  pub pred_li: &'a [IndexPredicate],
  /// Columns the query reads from the scan.
  pub projection_li: &'a [ColId],
  /// Columns the query wants ordered, in sort-key order.
  pub order_col_li: &'a [ColId],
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

/// Whether `index` is a plain, usable B-tree.
///
/// Expression, partial and non-default operator-class indexes cannot be matched
/// column by column, so the selector skips them instead of guessing a key
/// layout.
pub fn is_plain_btree(index: &IndexMeta) -> bool {
  index.is_btree()
    && index.state.is_public()
    && index.pred_raw.is_none()
    && index.expr_raw.is_none()
    && index.key_attr_li.iter().all(IndexKeyAttr::is_default)
    && !index.key_col_li.is_empty()
}

/// Scores every usable secondary index of `meta`.
///
/// Equality prefix length dominates, then range continuation, then covering and
/// ordered matches. The caller picks the best entry with [`select_index`].
pub fn score_index_li<'a>(meta: &'a TableMeta, probe: &IndexProbe<'_>) -> Vec<IndexChoice<'a>> {
  meta
    .index_li
    .iter()
    .filter(|index| is_plain_btree(index))
    .map(|index| {
      let eq_prefix_len = equality_prefix_len(index, probe.pred_li);
      let range_after_prefix = range_after_prefix(index, probe.pred_li, eq_prefix_len);
      let covering = index_covers(index, probe.projection_li);
      let ordered = index_orders(index, probe.order_col_li, eq_prefix_len);
      IndexChoice {
        index,
        eq_prefix_len,
        range_after_prefix,
        covering,
        ordered,
        score: index_score(eq_prefix_len, range_after_prefix, covering, ordered),
      }
    })
    .collect()
}

/// Chooses the highest-scoring usable index of `meta`.
///
/// An index that matches no predicate, no projected column and no sort scores
/// zero; it is skipped so a probe with no usable condition returns `None`
/// instead of an unrelated index. Ties break toward fewer key columns and then
/// the lower index id, making the choice deterministic across catalog iteration
/// order.
pub fn select_index<'a>(meta: &'a TableMeta, probe: &IndexProbe<'_>) -> Option<IndexChoice<'a>> {
  let mut best: Option<IndexChoice<'a>> = None;
  for choice in score_index_li(meta, probe) {
    if choice.score == 0 {
      continue;
    }
    if best.is_none_or(|best| better(choice, best)) {
      best = Some(choice);
    }
  }
  best
}

/// Whether `candidate` outranks `current`.
fn better(candidate: IndexChoice<'_>, current: IndexChoice<'_>) -> bool {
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

/// Whether the index alone supplies every projected column.
///
/// An empty projection such as `COUNT(*)` has no covering demand. Treating it
/// as covered would give every index the covering bonus and let an unrelated
/// index win with no predicate behind it, so an empty projection never covers.
fn index_covers(index: &IndexMeta, projection_li: &[ColId]) -> bool {
  !projection_li.is_empty()
    && projection_li
      .iter()
      .all(|col_id| index.key_col_li.contains(col_id) || index.include_col_li.contains(col_id))
}

/// Whether the index key order after the equality prefix matches the sort.
fn index_orders(index: &IndexMeta, order_col_li: &[ColId], prefix: usize) -> bool {
  !order_col_li.is_empty()
    && order_col_li
      .iter()
      .enumerate()
      .all(|(offset, col_id)| index.key_col_li.get(prefix.saturating_add(offset)) == Some(col_id))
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
