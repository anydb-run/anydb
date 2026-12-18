//! Protocol-neutral scan access-path selection.
//!
//! The optimizer owns three decisions that used to live in the embedding
//! executor bridge: which SARGable key ranges a scan can prune, whether a
//! predicate set is a composite primary-key point lookup, and which secondary
//! index is the cheapest candidate. Every input is catalog metadata or a small
//! predicate summary, so a dialect front end can call the same functions
//! without importing a storage or wire crate.

use core::{cmp::Ordering, ops::BitOr};

use anydb_base::{ColId, OwnedDatum, ScopeId, SqlType};
use anydb_catalog::{IndexKeyAttr, IndexMeta, TableMeta};
use anydb_expr::{BinaryOp, ExprId, ExprIr, ExprNode, UnaryOp};
use anydb_index::{ScalarValue, index_key_order_preserving};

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

/// Primary-key columns of `meta` in declaration order.
///
/// Returns `None` when the table has no primary key or one of its columns was
/// dropped, because such a handle can no longer address a stored row.
pub fn primary_key_col_li(meta: &TableMeta) -> Option<&[ColId]> {
  meta.pk_col_li().ok().flatten()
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

/// Evaluates every usable secondary index of `meta` with proven bounds.
///
/// A candidate is only kept when its partial-index predicate is entailed by the
/// query conjuncts. The caller chooses among the results with [`select_index`].
pub fn index_choice_li<'a>(meta: &'a TableMeta, probe: &IndexProbe<'_>) -> Vec<IndexChoice<'a>> {
  meta
    .index_li
    .iter()
    .filter_map(|index| evaluate_index_facts(meta, index, probe, None))
    .map(facts_to_index_choice)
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
    .filter_map(|index| evaluate_index_facts(meta, index, probe, limit))
    .map(facts_to_index_choice)
    .collect()
}

#[derive(Debug, Clone, Copy)]
struct EvalFacts<'a> {
  source: AccessSource<'a>,
  key_col_li: &'a [ColId],
  eq_prefix_len: usize,
  range_after_prefix: bool,
  covering: bool,
  ordered: bool,
  is_expr: bool,
  expr_class: Option<PredClass>,
  bound: AccessBound,
}

impl EvalFacts<'_> {
  fn key_width(self) -> usize {
    self.key_col_li.len()
  }

  fn source_rank(self) -> u8 {
    match self.source {
      AccessSource::PrimaryKey | AccessSource::TableScan => 0,
      AccessSource::Index(_) => 1,
    }
  }

  fn source_id(self) -> u64 {
    match self.source {
      AccessSource::Index(index) => index.index_id.get(),
      AccessSource::PrimaryKey | AccessSource::TableScan => u64::MAX,
    }
  }
}

fn facts_to_index_choice<'a>(facts: EvalFacts<'a>) -> IndexChoice<'a> {
  let AccessSource::Index(index) = facts.source else {
    unreachable!("secondary-index facts always carry an index")
  };
  IndexChoice {
    index,
    eq_prefix_len: facts.eq_prefix_len,
    range_after_prefix: facts.range_after_prefix,
    covering: facts.covering,
    ordered: facts.ordered,
    bound: facts.bound,
  }
}

fn facts_to_access_choice<'a>(facts: EvalFacts<'a>) -> AccessChoice<'a> {
  AccessChoice {
    source: facts.source,
    eq_prefix_len: facts.eq_prefix_len,
    range_after_prefix: facts.range_after_prefix,
    covering: facts.covering,
    ordered: facts.ordered,
    bound: facts.bound,
  }
}

fn evaluate_index_facts<'a>(
  meta: &'a TableMeta,
  index: &'a IndexMeta,
  probe: &IndexProbe<'_>,
  limit: Option<u64>,
) -> Option<EvalFacts<'a>> {
  if !is_index_usable(index) {
    return None;
  }
  if let Some(pred_raw) = index.pred_raw.as_deref() {
    let pred_plan = compile_index_expr(pred_raw, meta)?;
    if !query_entails_pred(&pred_plan, probe.conj_li) {
      return None;
    }
  }
  let (eq, range, expr_plan) = if let Some(expr_raw) = index.expr_raw.as_deref() {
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
    (eq, !eq && range, Some(plan))
  } else {
    (false, false, None)
  };
  let is_expr = expr_plan.is_some();
  let expr_class = if is_expr {
    if eq {
      Some(PredClass::Eq)
    } else if range {
      Some(PredClass::Range)
    } else {
      None
    }
  } else {
    None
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
    None => index_order_col_li(meta, index).is_some_and(|order_col_li| {
      let eq_prefix_len = equality_prefix_len(&index.key_col_li, probe.pred_li);
      if probe.sort_key_li.is_empty() {
        index_orders(&order_col_li, probe.order_col_li, eq_prefix_len)
      } else {
        index_orders_rich(&order_col_li, probe.sort_key_li, eq_prefix_len)
      }
    }),
  };
  let expr_match = is_expr.then_some((eq, range));
  Some(evaluate_candidate(
    meta,
    probe,
    limit,
    CandidateSpec {
      source: AccessSource::Index(index),
      key_col_li: &index.key_col_li,
      unique: index.unique,
      is_expr,
      expr_class,
      expr_match,
      covering,
      no_lookup: covering,
      ordered,
    },
  ))
}

struct CandidateSpec<'a> {
  source: AccessSource<'a>,
  key_col_li: &'a [ColId],
  unique: bool,
  is_expr: bool,
  expr_class: Option<PredClass>,
  expr_match: Option<(bool, bool)>,
  covering: bool,
  no_lookup: bool,
  ordered: bool,
}

fn evaluate_candidate<'a>(
  meta: &'a TableMeta,
  probe: &IndexProbe<'_>,
  limit: Option<u64>,
  spec: CandidateSpec<'a>,
) -> EvalFacts<'a> {
  let CandidateSpec {
    source,
    key_col_li,
    unique,
    is_expr,
    expr_class,
    expr_match,
    covering,
    no_lookup,
    ordered,
  } = spec;
  let (eq_prefix_len, range_after_prefix, full_equality, range_exact) =
    if let Some((eq, range)) = expr_match {
      (
        usize::from(eq),
        range,
        eq,
        false,
      )
    } else {
      let eq = equality_prefix_len(key_col_li, probe.pred_li);
      let range = range_after_prefix(key_col_li, probe.pred_li, eq);
      let eq_complete = !key_col_li.is_empty() && eq == key_col_li.len();
      let range_bound_exact = range
        && key_col_li
          .get(eq)
          .and_then(|col_id| meta.column(*col_id))
          .is_some_and(|col| index_key_order_preserving(col.pg_type));
      (eq, range, eq_complete, range_bound_exact)
    };
  let key_span_exact = full_equality || range_exact;
  let unique_point = unique && full_equality;
  let covered_len = (eq_prefix_len + usize::from(range_after_prefix)).min(key_col_li.len());
  let all_predicates_covered = if probe.conj_li.is_empty() {
    true
  } else if is_expr {
    false
  } else {
    conjuncts_covered(probe, key_col_li, covered_len)
  };
  let order_requested = !probe.order_col_li.is_empty()
    || !probe.order_expr_li.is_empty()
    || !probe.sort_key_li.is_empty();
  let limit_cap = limit.filter(|_| {
    !is_expr && key_span_exact && all_predicates_covered && (!order_requested || ordered)
  });
  let mut key_source = BoundSource::NONE;
  if eq_prefix_len > 0 {
    key_source = key_source | BoundSource::EQUALITY_KEY_PREFIX;
  }
  if range_after_prefix && range_exact {
    key_source = key_source | BoundSource::EXACT_KEY_RANGE;
  }
  if !probe.conj_li.is_empty() && all_predicates_covered {
    key_source = key_source | BoundSource::FULL_PREDICATE_COVERAGE;
  }
  let mut key_read = if unique_point {
    key_source = key_source | BoundSource::UNIQUE_CONSTRAINT;
    BoundCount::AtMost(1)
  } else {
    BoundCount::Unknown
  };
  if let Some(limit) = limit_cap {
    key_source = key_source | BoundSource::LIMIT_CAP;
    key_read = key_read.min(BoundCount::AtMost(limit));
  }
  let mut row_source = BoundSource::NONE;
  let mut row_fetch = if no_lookup {
    row_source = row_source
      | if matches!(source, AccessSource::Index(_)) {
        BoundSource::COVERING_INDEX
      } else {
        BoundSource::PRIMARY_KEY_PATH
      };
    BoundCount::AtMost(0)
  } else if unique_point {
    row_source = row_source | BoundSource::UNIQUE_CONSTRAINT;
    BoundCount::AtMost(1)
  } else {
    BoundCount::Unknown
  };
  if !no_lookup
    && let Some(limit) = limit_cap
  {
    row_source = row_source | BoundSource::LIMIT_CAP;
    row_fetch = row_fetch.min(BoundCount::AtMost(limit));
  }
  let (sort_rows, sort_source) = if !order_requested {
    (BoundCount::AtMost(0), BoundSource::NO_ORDER_REQUESTED)
  } else if ordered {
    (BoundCount::AtMost(0), BoundSource::ORDERED_PATH)
  } else {
    (BoundCount::Unknown, BoundSource::NONE)
  };
  let mut missing = MissingInfo::NONE;
  if key_read == BoundCount::Unknown {
    missing = missing | MissingInfo::COLUMN_DISTRIBUTION;
  }
  if !all_predicates_covered && !probe.conj_li.is_empty() {
    missing = missing | MissingInfo::RESIDUAL_FILTER;
  }
  if order_requested && !ordered {
    missing = missing | MissingInfo::SORT_INPUT_CARDINALITY;
  }
  EvalFacts {
    source,
    key_col_li,
    eq_prefix_len,
    range_after_prefix,
    covering,
    ordered,
    is_expr,
    expr_class,
    bound: AccessBound {
      key_read,
      key_read_source: key_source,
      row_fetch,
      row_fetch_source: row_source,
      serial_rounds: u8::from(!no_lookup) + 1,
      sort_rows,
      sort_source,
      missing,
    },
  }
}

/// Selects the best usable secondary index of `meta` by proven dominance.
///
/// An index that matches no predicate, no projected column and no sort is not
/// a candidate. Dominated candidates are discarded; incomparable candidates
/// keep their explicit worst-case bounds and tie-break deterministically on
/// structural facts and then index identity, never on catalog order.
pub fn select_index<'a>(meta: &'a TableMeta, probe: &IndexProbe<'_>) -> Option<IndexChoice<'a>> {
  let facts_li: Vec<EvalFacts<'a>> = meta
    .index_li
    .iter()
    .filter_map(|index| evaluate_index_facts(meta, index, probe, None))
    .filter(|facts| {
      facts.eq_prefix_len > 0 || facts.range_after_prefix || facts.covering || facts.ordered
    })
    .collect();
  let best = choose_best_facts(&facts_li)?;
  Some(facts_to_index_choice(best))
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
  let mut facts_li: Vec<EvalFacts<'a>> = Vec::new();
  let (source, pk_col_li, unique) = match primary_key_col_li(meta) {
    Some(pk_col_li) => (AccessSource::PrimaryKey, pk_col_li, true),
    None => (AccessSource::TableScan, &[][..], false),
  };
  let pk_ordered = !pk_col_li.is_empty()
    && pk_col_li
      .iter()
      .all(|col_id| meta.column(*col_id).is_some_and(|col| col.pg_type != SqlType::Jsonb))
    && if probe.sort_key_li.is_empty() {
      index_orders(pk_col_li, probe.order_col_li, 0)
    } else {
      index_orders_rich(pk_col_li, probe.sort_key_li, 0)
    };
  facts_li.push(evaluate_candidate(
    meta,
    probe,
    limit,
    CandidateSpec {
      source,
      key_col_li: pk_col_li,
      unique,
      is_expr: false,
      expr_class: None,
      expr_match: None,
      covering: true,
      no_lookup: true,
      ordered: pk_ordered,
    },
  ));
  for facts in meta
    .index_li
    .iter()
    .filter_map(|index| evaluate_index_facts(meta, index, probe, limit))
  {
    if facts.eq_prefix_len > 0 || facts.range_after_prefix || facts.covering || facts.ordered {
      facts_li.push(facts);
    }
  }
  choose_best_facts(&facts_li).map(facts_to_access_choice)
}

fn choose_best_facts<'a>(facts_li: &[EvalFacts<'a>]) -> Option<EvalFacts<'a>> {
  if facts_li.is_empty() {
    return None;
  }
  let mut survivor_li: Vec<EvalFacts<'a>> = Vec::with_capacity(facts_li.len());
  for (idx, &candidate) in facts_li.iter().enumerate() {
    let dominated = facts_li
      .iter()
      .enumerate()
      .any(|(other_idx, &other)| other_idx != idx && dominates(other, candidate));
    if !dominated {
      survivor_li.push(candidate);
    }
  }
  let pool = if survivor_li.is_empty() {
    facts_li
  } else {
    survivor_li.as_slice()
  };
  let mut best = *pool.first()?;
  for &candidate in pool.iter().skip(1) {
    if tie_break_better(candidate, best) {
      best = candidate;
    }
  }
  Some(best)
}

/// Whether every proven bound of `a` is no worse than `b`, with at least one
/// strict improvement.
fn dominates(a: EvalFacts<'_>, b: EvalFacts<'_>) -> bool {
  let (key_le, key_lt) = key_read_le(a, b);
  let row_le = a.bound.row_fetch <= b.bound.row_fetch;
  let sort_le = a.bound.sort_rows <= b.bound.sort_rows;
  let round_le = a.bound.serial_rounds <= b.bound.serial_rounds;
  let strict = key_lt
    || a.bound.row_fetch < b.bound.row_fetch
    || a.bound.sort_rows < b.bound.sort_rows
    || a.bound.serial_rounds < b.bound.serial_rounds;
  key_le && row_le && sort_le && round_le && strict
}

/// Compares key-read bounds. When both are `Unknown`, the matched predicate
/// set must also be a subset of the other path's scanned rows.
fn key_read_le(a: EvalFacts<'_>, b: EvalFacts<'_>) -> (bool, bool) {
  match a.bound.key_read.cmp(&b.bound.key_read) {
    Ordering::Less => (true, true),
    Ordering::Greater => (false, false),
    Ordering::Equal => {
      if a.bound.key_read != BoundCount::Unknown {
        return (true, false);
      }
      let ab = constraints_imply(a, b);
      let ba = constraints_imply(b, a);
      (ab, ab && !ba)
    }
  }
}

fn constraint_li(facts: EvalFacts<'_>) -> Vec<(ColId, PredClass)> {
  let mut out = Vec::with_capacity(facts.eq_prefix_len + 1);
  for &col_id in facts.key_col_li.iter().take(facts.eq_prefix_len) {
    out.push((col_id, PredClass::Eq));
  }
  if facts.range_after_prefix
    && let Some(&col_id) = facts.key_col_li.get(facts.eq_prefix_len)
    && !out.iter().any(|(existing, _)| *existing == col_id)
  {
    out.push((col_id, PredClass::Range));
  }
  out
}

fn constraint_strength(class: PredClass) -> u8 {
  match class {
    PredClass::Eq => 1,
    PredClass::Range => 0,
  }
}

/// Whether every row matched by `a`'s key span is also inside `b`'s key span.
fn constraints_imply(a: EvalFacts<'_>, b: EvalFacts<'_>) -> bool {
  if a.is_expr || b.is_expr {
    if a.expr_class != b.expr_class {
      return false;
    }
    return match (a.source, b.source) {
      (AccessSource::Index(left), AccessSource::Index(right)) => {
        left.index_id == right.index_id
      }
      (left, right) => left == right,
    };
  }
  let a_li = constraint_li(a);
  let b_li = constraint_li(b);
  b_li.iter().all(|&(col_id, b_class)| {
    a_li.iter().any(|&(a_col, a_class)| {
      a_col == col_id && constraint_strength(a_class) >= constraint_strength(b_class)
    })
  })
}

/// Deterministic tie-break after dominance leaves incomparable or equal bounds.
///
/// This is a structural ordering of proven facts, not an empirical cost: key
/// read bound and predicate narrowing first, then sort memory, row lookups,
/// covering, serial stages, candidate kind, key width and identity.
fn tie_break_better(a: EvalFacts<'_>, b: EvalFacts<'_>) -> bool {
  a.bound
    .key_read
    .cmp(&b.bound.key_read)
    .then_with(|| b.eq_prefix_len.cmp(&a.eq_prefix_len))
    .then_with(|| b.range_after_prefix.cmp(&a.range_after_prefix))
    .then_with(|| a.bound.sort_rows.cmp(&b.bound.sort_rows))
    .then_with(|| a.bound.row_fetch.cmp(&b.bound.row_fetch))
    .then_with(|| b.covering.cmp(&a.covering))
    .then_with(|| b.ordered.cmp(&a.ordered))
    .then_with(|| a.source_rank().cmp(&b.source_rank()))
    .then_with(|| a.key_width().cmp(&b.key_width()))
    .then_with(|| a.source_id().cmp(&b.source_id()))
    == Ordering::Less
}

/// Number of leading key columns covered by equality predicates.
fn equality_prefix_len(key_col_li: &[ColId], pred_li: &[IndexPredicate]) -> usize {
  key_col_li
    .iter()
    .take_while(|col_id| {
      pred_li
        .iter()
        .any(|pred| pred.col_id == **col_id && pred.class == PredClass::Eq)
    })
    .count()
}

/// Whether the key column after the equality prefix has a range predicate.
fn range_after_prefix(
  key_col_li: &[ColId],
  pred_li: &[IndexPredicate],
  prefix: usize,
) -> bool {
  key_col_li.get(prefix).is_some_and(|col_id| {
    pred_li
      .iter()
      .any(|pred| pred.col_id == *col_id && pred.class == PredClass::Range)
  })
}

/// Whether every conjunct is a simple comparison on a column inside the
/// matched key span, so no residual filter can reject emitted rows.
fn conjuncts_covered(probe: &IndexProbe<'_>, key_col_li: &[ColId], covered_len: usize) -> bool {
  let covered_li = &key_col_li[..covered_len.min(key_col_li.len())];
  probe.conj_li.iter().all(|conj| {
    let Some(ExprNode::Binary { op, left, right }) = conj.ir.node(conj.root) else {
      return false;
    };
    if !matches!(
      op,
      BinaryOp::Eq | BinaryOp::Ge | BinaryOp::Gt | BinaryOp::Le | BinaryOp::Lt
    ) {
      return false;
    }
    let col_of = |expr: ExprId| -> Option<ColId> {
      let Some(ExprNode::Column(slot)) = conj.ir.node(expr) else {
        return None;
      };
      conj.slot_col_li.get(*slot as usize).copied()
    };
    let (col_id, value_expr) = if let Some(col_id) = col_of(*left) {
      (col_id, *right)
    } else if let Some(col_id) = col_of(*right) {
      (col_id, *left)
    } else {
      return false;
    };
    if expr_has_column(conj.ir, value_expr, 0) {
      return false;
    }
    covered_li.contains(&col_id)
  })
}

fn expr_has_column(ir: ExprIr<'_>, root: ExprId, depth: u32) -> bool {
  const MAX_DEPTH: u32 = 64;
  if depth >= MAX_DEPTH {
    return true;
  }
  let Some(node) = ir.node(root) else {
    return true;
  };
  let check = |id: ExprId| expr_has_column(ir, id, depth + 1);
  match node {
    ExprNode::Column(_) => true,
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
    | ExprNode::Param(_)
    | ExprNode::SqlUdf(_) => false,
    ExprNode::Unary { arg, .. } | ExprNode::Not(arg) | ExprNode::Cast { arg, .. } => check(*arg),
    ExprNode::Binary { left, right, .. }
    | ExprNode::And(left, right)
    | ExprNode::Or(left, right)
    | ExprNode::IsDistinct { left, right, .. }
    | ExprNode::NullIf(left, right) => check(*left) || check(*right),
    ExprNode::Case { when_li, default } => {
      check(*default)
        || ir
          .arg_slice(when_li.clone())
          .is_some_and(|slice| slice.iter().any(|&id| check(id)))
    }
    ExprNode::Coalesce(range) => ir
      .arg_slice(range.clone())
      .is_none_or(|slice| slice.iter().any(|&id| check(id))),
    ExprNode::FuncCall { arg_li, .. } => ir
      .arg_slice(arg_li.clone())
      .is_none_or(|slice| slice.iter().any(|&id| check(id))),
  }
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

