//! Protocol-neutral scan access-path selection.
//!
//! The optimizer owns three decisions that used to live in the embedding
//! executor bridge: which SARGable key ranges a scan can prune, whether a
//! predicate set is a composite primary-key point lookup, and which secondary
//! index is the cheapest candidate. Every input is catalog metadata or a small
//! predicate summary, so a dialect front end can call the same functions
//! without importing a storage or wire crate.

use core::ops::BitOr;

use anydb_base::{ColId, OwnedDatum};
use anydb_catalog::{IndexKeyAttr, IndexMeta, TableMeta};
use anydb_expr::{BinaryOp, ExprId, ExprIr, UnaryOp};
use anydb_index::{ScalarValue, index_key_order_preserving};
use anydb_spi_type::SqlType;

use crate::{
  Result,
  ir::{CoveringColSpec, CoveringScanPlan, CoveringSource, SystemColumn},
};

mod cost;
mod eval;
mod expr;

pub use cost::{
  AccessCost, AccessPath, AccessProbe, IndexMergeBranchChoice, IndexMergeChoice, OrBranchProbe,
  select_access_path, select_index_merge_path, try_select_access_path, try_select_index_merge_path,
};
use eval::{
  AccessEvalFacts, CandidateSpec, IndexEvalFacts, choose_best_facts, evaluate_candidate,
  evaluate_index_facts, index_orders, index_orders_rich,
};
pub use expr::{index_expression_matches, try_index_expression_matches};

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

/// Worst-case number of operations a path can perform.
///
/// `Unknown` means only an unbounded table-size upper bound is available. It
/// is ordered above every explicit bound so dominance still rejects a path
/// whose proven bound is strictly larger.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Default)]
pub enum BoundCount {
  /// Proven upper bound.
  AtMost(u64),
  /// No proven bound beyond the whole table.
  #[default]
  Unknown,
}

impl BoundCount {
  /// Smaller of two proven upper bounds.
  pub const fn min(self, other: Self) -> Self {
    match (self, other) {
      (Self::AtMost(a), Self::AtMost(b)) => Self::AtMost(if a < b { a } else { b }),
      (Self::AtMost(a), Self::Unknown) | (Self::Unknown, Self::AtMost(a)) => Self::AtMost(a),
      (Self::Unknown, Self::Unknown) => Self::Unknown,
    }
  }
}

/// Proof source of one access-path upper bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BoundSource(u16);

impl BoundSource {
  /// Empty source set.
  pub const NONE: Self = Self(0);
  /// Unique key with every key column pinned by equality.
  pub const UNIQUE_CONSTRAINT: Self = Self(1 << 0);
  /// Leading key columns pinned by equality predicates.
  pub const EQUALITY_KEY_PREFIX: Self = Self(1 << 1);
  /// Exact contiguous range on the key column after the equality prefix.
  pub const EXACT_KEY_RANGE: Self = Self(1 << 2);
  /// Every query conjunct is enforced by the matched key span.
  pub const FULL_PREDICATE_COVERAGE: Self = Self(1 << 3);
  /// The index alone supplies every projected column.
  pub const COVERING_INDEX: Self = Self(1 << 4);
  /// The physical path already emits the requested order.
  pub const ORDERED_PATH: Self = Self(1 << 5);
  /// A resolved limit caps rows when the key span is exact and residual-free.
  pub const LIMIT_CAP: Self = Self(1 << 6);
  /// No ordering was requested from the scan.
  pub const NO_ORDER_REQUESTED: Self = Self(1 << 7);
  /// Primary-key or table scan reads full rows without a secondary lookup.
  pub const PRIMARY_KEY_PATH: Self = Self(1 << 8);

  /// Union of two proof sets.
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Whether every proof in `other` is present.
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Whether no proof is recorded.
  pub const fn is_empty(self) -> bool {
    self.0 == 0
  }

  /// Stable labels for explain output and test diagnostics.
  pub fn label_li(self) -> Vec<&'static str> {
    let table = [
      (Self::UNIQUE_CONSTRAINT, "unique-constraint"),
      (Self::EQUALITY_KEY_PREFIX, "equality-key-prefix"),
      (Self::EXACT_KEY_RANGE, "exact-key-range"),
      (Self::FULL_PREDICATE_COVERAGE, "full-predicate-coverage"),
      (Self::COVERING_INDEX, "covering-index"),
      (Self::ORDERED_PATH, "ordered-path"),
      (Self::LIMIT_CAP, "limit-cap"),
      (Self::NO_ORDER_REQUESTED, "no-order-requested"),
      (Self::PRIMARY_KEY_PATH, "primary-key-path"),
    ];
    table
      .into_iter()
      .filter_map(|(bit, label)| self.contains(bit).then_some(label))
      .collect()
  }
}

impl BitOr for BoundSource {
  type Output = Self;

  fn bitor(self, rhs: Self) -> Self {
    self.union(rhs)
  }
}

/// Evidence the model does not have and therefore cannot turn into a bound.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MissingInfo(u16);

impl MissingInfo {
  /// Empty missing set.
  pub const NONE: Self = Self(0);
  /// No column distribution or table cardinality proves the row upper bound.
  pub const COLUMN_DISTRIBUTION: Self = Self(1 << 0);
  /// Residual predicates may reject rows before a limit is reached.
  pub const RESIDUAL_FILTER: Self = Self(1 << 1);
  /// The sort input cardinality is unbounded because order is not matched.
  pub const SORT_INPUT_CARDINALITY: Self = Self(1 << 2);

  /// Union of two missing-evidence sets.
  pub const fn union(self, other: Self) -> Self {
    Self(self.0 | other.0)
  }

  /// Whether every missing fact in `other` is present.
  pub const fn contains(self, other: Self) -> bool {
    self.0 & other.0 == other.0
  }

  /// Stable labels for explain output and test diagnostics.
  pub fn label_li(self) -> Vec<&'static str> {
    let table = [
      (Self::COLUMN_DISTRIBUTION, "column-distribution"),
      (Self::RESIDUAL_FILTER, "residual-filter"),
      (Self::SORT_INPUT_CARDINALITY, "sort-input-cardinality"),
    ];
    table
      .into_iter()
      .filter_map(|(bit, label)| self.contains(bit).then_some(label))
      .collect()
  }
}

impl BitOr for MissingInfo {
  type Output = Self;

  fn bitor(self, rhs: Self) -> Self {
    self.union(rhs)
  }
}

/// Proven upper bounds of one candidate access path.
///
/// Every count is a worst-case bound over all distributions consistent with the
/// available evidence. Nothing here is an empirical score: `Unknown` keeps the
/// missing evidence explicit, and `serial_rounds` counts the fixed number of
/// sequential request stages the physical path requires.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct AccessBound {
  /// Upper bound on key entries examined.
  pub key_read: BoundCount,
  /// Proof sources for `key_read`.
  pub key_read_source: BoundSource,
  /// Upper bound on additional base-table row lookups.
  pub row_fetch: BoundCount,
  /// Proof sources for `row_fetch`.
  pub row_fetch_source: BoundSource,
  /// Number of sequential request stages (one for covered/table scans, two
  /// for index scan followed by a row lookup).
  pub serial_rounds: u8,
  /// Upper bound on rows held by a blocking sort, zero when order matches.
  pub sort_rows: BoundCount,
  /// Proof sources for `sort_rows`.
  pub sort_source: BoundSource,
  /// Evidence absent from the decision.
  pub missing: MissingInfo,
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

/// One secondary-index candidate with its proven access bounds.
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
  /// Proven worst-case bounds and their sources.
  pub bound: AccessBound,
}

impl IndexChoice<'_> {
  /// Whether this index matches any predicate, projection or order fact.
  pub fn is_match(&self) -> bool {
    self.eq_prefix_len > 0 || self.range_after_prefix || self.covering || self.ordered
  }
}

/// Unified candidate source: the primary-key/table path or one secondary index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessSource<'a> {
  /// Table scan without a primary key order.
  TableScan,
  /// Clustered primary-key scan over the table rows.
  PrimaryKey,
  /// Secondary index scan.
  Index(&'a IndexMeta),
}

/// Unified primary-key and secondary-index candidate with proven bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AccessChoice<'a> {
  /// Candidate source.
  pub source: AccessSource<'a>,
  /// Number of leading key columns covered by equality predicates.
  pub eq_prefix_len: usize,
  /// Whether the next key column has a range predicate.
  pub range_after_prefix: bool,
  /// Whether every projected column is available without an extra lookup.
  pub covering: bool,
  /// Whether the physical path already emits the requested order.
  pub ordered: bool,
  /// Proven worst-case bounds and their sources.
  pub bound: AccessBound,
}

/// Primary-key columns of `meta` in declaration order, propagating malformed
/// primary-key descriptor errors.
pub fn try_primary_key_col_li(meta: &TableMeta) -> Result<Option<&[ColId]>> {
  Ok(meta.pk_col_li()?)
}

/// Primary-key columns of `meta` in declaration order.
///
/// Returns `None` when the table has no primary key or one of its columns was
/// dropped, because such a handle can no longer address a stored row.
pub fn primary_key_col_li(meta: &TableMeta) -> Option<&[ColId]> {
  meta.pk_col_li().ok().flatten()
}

/// Whether `pred_li` pins every primary-key column to one equality value,
/// propagating malformed primary-key descriptor errors.
pub fn try_pk_point_col_li<'a>(
  meta: &'a TableMeta,
  pred_li: &[IndexPredicate],
) -> Result<Option<&'a [ColId]>> {
  let Some(key_col_li) = try_primary_key_col_li(meta)? else {
    return Ok(None);
  };
  Ok(
    key_col_li
      .iter()
      .all(|col_id| {
        pred_li
          .iter()
          .any(|pred| pred.col_id == *col_id && pred.class == PredClass::Eq)
      })
      .then_some(key_col_li),
  )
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

/// Evaluates every usable secondary index of `meta` with proven bounds,
/// propagating corrupt index metadata errors.
pub fn try_index_choice_li<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
) -> Result<Vec<IndexChoice<'a>>> {
  try_index_choice_li_with_limit(meta, probe, None)
}

/// Evaluates every usable secondary index with an explicit scan limit,
/// propagating corrupt index metadata errors.
pub fn try_index_choice_li_with_limit<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
  limit: Option<u64>,
) -> Result<Vec<IndexChoice<'a>>> {
  let mut out = Vec::new();
  for index in &meta.index_li {
    if let Some(facts) = evaluate_index_facts(meta, index, probe, limit)? {
      out.push(facts.into_choice());
    }
  }
  Ok(out)
}

/// Evaluates every usable secondary index of `meta` with proven bounds.
///
/// A candidate is only kept when its partial-index predicate is entailed by the
/// query conjuncts. The caller chooses among the results with [`select_index`].
pub fn index_choice_li<'a>(meta: &'a TableMeta, probe: &IndexProbe<'_>) -> Vec<IndexChoice<'a>> {
  meta
    .index_li
    .iter()
    .filter_map(|index| {
      evaluate_index_facts(meta, index, probe, None)
        .ok()
        .flatten()
    })
    .map(IndexEvalFacts::into_choice)
    .collect()
}

/// Evaluates every usable secondary index with an explicit scan limit.
pub fn index_choice_li_with_limit<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
  limit: Option<u64>,
) -> Vec<IndexChoice<'a>> {
  meta
    .index_li
    .iter()
    .filter_map(|index| {
      evaluate_index_facts(meta, index, probe, limit)
        .ok()
        .flatten()
    })
    .map(IndexEvalFacts::into_choice)
    .collect()
}

/// Selects the best usable secondary index of `meta` by proven dominance,
/// propagating corrupt index metadata errors.
pub fn try_select_index<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
) -> Result<Option<IndexChoice<'a>>> {
  let mut facts_li: Vec<IndexEvalFacts<'a>> = Vec::new();
  for index in &meta.index_li {
    if let Some(facts) = evaluate_index_facts(meta, index, probe, None)?
      && facts.is_match()
    {
      facts_li.push(facts);
    }
  }
  Ok(choose_best_facts(&facts_li).map(IndexEvalFacts::into_choice))
}

/// Selects the best usable secondary index of `meta` by proven dominance.
///
/// An index that matches no predicate, no projected column and no sort is not
/// a candidate. Dominated candidates are discarded; incomparable candidates
/// keep their explicit worst-case bounds and tie-break deterministically on
/// structural facts and then index identity, never on catalog order.
pub fn select_index<'a>(meta: &'a TableMeta, probe: &IndexProbe<'_>) -> Option<IndexChoice<'a>> {
  let facts_li: Vec<IndexEvalFacts<'a>> = meta
    .index_li
    .iter()
    .filter_map(|index| {
      evaluate_index_facts(meta, index, probe, None)
        .ok()
        .flatten()
    })
    .filter(|facts| facts.is_match())
    .collect();
  choose_best_facts(&facts_li).map(IndexEvalFacts::into_choice)
}

/// Selects the best candidate across the primary-key/table path and all usable
/// secondary indexes of `meta`, propagating corrupt metadata errors.
pub fn try_select_scan_access<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
) -> Result<Option<AccessChoice<'a>>> {
  try_select_scan_access_with_limit(meta, probe, None)
}

/// Selects the best candidate across the primary-key/table path and all usable
/// secondary indexes with an explicit limit, propagating corrupt metadata
/// errors.
pub fn try_select_scan_access_with_limit<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
  limit: Option<u64>,
) -> Result<Option<AccessChoice<'a>>> {
  let pk_opt = try_primary_key_col_li(meta)?;
  let mut facts_li: Vec<AccessEvalFacts<'a>> = Vec::new();
  facts_li.push(pk_access_facts(meta, probe, limit, pk_opt));
  for index in &meta.index_li {
    if let Some(facts) = evaluate_index_facts(meta, index, probe, limit)?
      && facts.is_match()
    {
      facts_li.push(facts.into_access_facts());
    }
  }
  Ok(choose_best_facts(&facts_li).map(AccessEvalFacts::into_choice))
}

fn pk_access_facts<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
  limit: Option<u64>,
  pk_opt: Option<&'a [ColId]>,
) -> AccessEvalFacts<'a> {
  let (source, pk_col_li, unique) = match pk_opt {
    Some(pk_col_li) => (AccessSource::PrimaryKey, pk_col_li, true),
    None => (AccessSource::TableScan, &[][..], false),
  };
  let pk_ordered = !pk_col_li.is_empty()
    && pk_col_li.iter().all(|col_id| {
      meta
        .column(*col_id)
        .is_some_and(|col| index_key_order_preserving(col.pg_type))
    })
    && if probe.sort_key_li.is_empty() {
      index_orders(pk_col_li, probe.order_col_li, 0)
    } else {
      index_orders_rich(pk_col_li, probe.sort_key_li, 0)
    };
  AccessEvalFacts::new(
    source,
    evaluate_candidate(
      meta,
      probe,
      limit,
      CandidateSpec {
        no_lookup_source: BoundSource::PRIMARY_KEY_PATH,
        key_col_li: pk_col_li,
        unique,
        is_expr: false,
        expr_class: None,
        expr_match: None,
        covering: true,
        no_lookup: true,
        ordered: pk_ordered,
      },
    ),
  )
}

/// Selects the best candidate across the primary-key/table path and all usable
/// secondary indexes of `meta`.
///
/// The table path is always eligible because it is the fallback access path;
/// secondary indexes must match at least one predicate, projection or order.
pub fn select_scan_access<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
) -> Option<AccessChoice<'a>> {
  select_scan_access_with_limit(meta, probe, None)
}

/// Selects the best candidate across the primary-key/table path and all usable
/// secondary indexes, using an explicit scan limit for upper bounds.
pub fn select_scan_access_with_limit<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
  limit: Option<u64>,
) -> Option<AccessChoice<'a>> {
  let pk_opt = meta.pk_col_li().ok()?;
  let mut facts_li: Vec<AccessEvalFacts<'a>> = Vec::new();
  facts_li.push(pk_access_facts(meta, probe, limit, pk_opt));
  for facts in meta
    .index_li
    .iter()
    .filter_map(|index| {
      evaluate_index_facts(meta, index, probe, limit)
        .ok()
        .flatten()
    })
    .filter(|facts| facts.is_match())
  {
    facts_li.push(facts.into_access_facts());
  }
  choose_best_facts(&facts_li).map(AccessEvalFacts::into_choice)
}

/// Inputs for deciding whether an index scan can read the index without
/// fetching base-table rows.
#[derive(Debug, Clone, Copy)]
pub struct CoveringCheck<'a> {
  /// Base table catalog metadata.
  pub table: &'a TableMeta,
  /// Candidate secondary index metadata.
  pub index: &'a IndexMeta,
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
  if !is_index_usable(req.index) || req.has_lock {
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
      let col = req.table.column(col_id)?;
      if col.dropped {
        return None;
      }
      raw_li.push((col_id, col.pg_type, None));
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
      numeric_scale: req.table.column(col_id).and_then(|col| col.numeric_scale()),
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
