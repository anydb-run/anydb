//! Protocol-neutral scan access-path selection.
//!
//! The optimizer owns three decisions that used to live in the embedding
//! executor bridge: which SARGable key ranges a scan can prune, whether a
//! predicate set is a composite primary-key point lookup, and which secondary
//! index is the cheapest candidate. Every input is catalog metadata or a small
//! predicate summary, so a dialect front end can call the same functions
//! without importing a storage or wire crate.

use core::mem::size_of;

use anydb_base::{ColId, ScopeId, SqlType};
use anydb_catalog::{ConstraintKind, IndexKeyAttr, IndexMeta, TableMeta};
use anydb_index::ScalarValue;

use crate::ir::{CoveringColSpec, CoveringScanPlan, CoveringSource, SystemColumn};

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
      let covering = index_covers(meta, index, probe.projection_li);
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
  if !is_plain_btree(req.index) || req.has_lock || req.scan_scope_id != req.table.scope_id {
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
fn index_covers(meta: &TableMeta, index: &IndexMeta, projection_li: &[ColId]) -> bool {
  !projection_li.is_empty()
    && is_plain_btree(index)
    && projection_li
      .iter()
      .all(|col_id| covering_source(meta, index, *col_id).is_some())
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

/// Physical access path the executor can build for one scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessPath {
  /// Full table scan over the primary key.
  TableScan,
  /// Index-only scan; the index supplies every projected column.
  IndexOnly,
  /// Index range scan followed by a primary-key row lookup.
  IndexLookUp,
}

/// Estimated cost of one access path.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AccessCost {
  /// Chosen access path.
  pub path: AccessPath,
  /// Estimated output rows.
  pub row_cnt: f64,
  /// Sequential and random page I/O cost.
  pub io_cost: f64,
  /// Row processing cost.
  pub cpu_cost: f64,
  /// `io_cost + cpu_cost`, the value the optimizer minimizes.
  pub total_cost: f64,
}

/// Inputs the cost model needs beyond catalog metadata.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AccessProbe<'a> {
  /// Predicate and projection facts used to match an index.
  pub probe: IndexProbe<'a>,
  /// Estimated rows in the base table.
  pub table_row_cnt: f64,
  /// Fraction of rows surviving the index predicates, in `[0, 1]`.
  pub selectivity: f64,
  /// Column correlation from `ANALYZE`, in `[-1, 1]`.
  pub correlation: f64,
  /// Average row width in bytes.
  pub row_width: f64,
}

/// Cost of one sequential page read.
const SEQ_PAGE_COST: f64 = 1.0;
/// Cost of one random page read relative to a sequential read.
const RANDOM_PAGE_COST: f64 = 4.0;
/// Bytes per storage page.
const PAGE_BYTES: f64 = 16.0 * 1024.0;
/// CPU cost of evaluating one row predicate.
const CPU_ROW_COST: f64 = 0.01;
/// CPU cost of probing one index entry.
const CPU_ENTRY_COST: f64 = 0.02;

impl AccessProbe<'_> {
  /// Selectivity clamped to a usable range.
  fn selectivity(&self) -> f64 {
    if self.selectivity.is_finite() {
      self.selectivity.clamp(0.0, 1.0)
    } else {
      1.0
    }
  }

  /// Rows an index scan of `index` is expected to emit.
  fn index_row_cnt(&self) -> f64 {
    (self.table_row_cnt.max(1.0) * self.selectivity()).max(1.0)
  }

  /// Random-page multiplier for a lookup.
  ///
  /// A column physically ordered like its index (`correlation` near `1`) reads
  /// almost sequential pages; an uncorrelated column pays a random page per
  /// hit, capped by the table size.
  fn lookup_page_cost(&self) -> f64 {
    let correlation = self.correlation.clamp(-1.0, 1.0);
    let random = 1.0 - correlation.abs();
    SEQ_PAGE_COST + RANDOM_PAGE_COST * random
  }
}

/// Costs one candidate index under the current statistics.
fn cost_index(choice: &IndexChoice<'_>, probe: &AccessProbe<'_>) -> (AccessCost, AccessCost) {
  let row_cnt = probe.index_row_cnt();
  let entry_bytes = (choice.index.key_col_li.len() + choice.index.include_col_li.len()).max(1)
    as f64
    * size_of::<u64>() as f64;
  let index_page_cnt = (row_cnt * entry_bytes / PAGE_BYTES).max(1.0);
  // The index range scan itself is sequential inside every index page.
  let index_io = index_page_cnt * SEQ_PAGE_COST;
  let index_cpu = row_cnt * CPU_ENTRY_COST;
  let index_only = AccessCost {
    path: AccessPath::IndexOnly,
    row_cnt,
    io_cost: index_io,
    cpu_cost: index_cpu,
    total_cost: index_io + index_cpu,
  };
  // A lookup fetches one table row per index hit. Correlated columns reuse a
  // page while uncorrelated columns pay random I/O.
  let lookup_page_cnt = (row_cnt * probe.row_width.max(1.0) / PAGE_BYTES).max(1.0);
  let lookup_io = index_io + lookup_page_cnt * probe.lookup_page_cost();
  let lookup_cpu = index_cpu + row_cnt * CPU_ROW_COST;
  let lookup = AccessCost {
    path: AccessPath::IndexLookUp,
    row_cnt,
    io_cost: lookup_io,
    cpu_cost: lookup_cpu,
    total_cost: lookup_io + lookup_cpu,
  };
  (index_only, lookup)
}

/// Costs a full table scan with the same residual predicates.
fn cost_table_scan(probe: &AccessProbe<'_>) -> AccessCost {
  let table_row_cnt = probe.table_row_cnt.max(1.0);
  let page_cnt = (table_row_cnt * probe.row_width.max(1.0) / PAGE_BYTES).max(1.0);
  let io_cost = page_cnt * SEQ_PAGE_COST;
  // Every row is read, but only rows surviving the filter are output.
  let cpu_cost = table_row_cnt * CPU_ROW_COST;
  AccessCost {
    path: AccessPath::TableScan,
    row_cnt: table_row_cnt * probe.selectivity(),
    io_cost,
    cpu_cost,
    total_cost: io_cost + cpu_cost,
  }
}

/// Chooses the cheapest access path from statistics instead of a fixed score.
///
/// The full table scan is always a candidate, so a low-selectivity index on a
/// scattered column no longer wins by its predicate prefix alone. A covering
/// index is costed as [`AccessPath::IndexOnly`]; every other usable index is
/// costed as [`AccessPath::IndexLookUp`].
pub fn select_access_path<'a>(
  meta: &'a TableMeta,
  probe: &AccessProbe<'_>,
) -> (AccessPath, Option<IndexChoice<'a>>, AccessCost) {
  let mut best_path = AccessPath::TableScan;
  let mut best_choice = None;
  let mut best_cost = cost_table_scan(probe);
  for choice in score_index_li(meta, &probe.probe) {
    if choice.score == 0 {
      continue;
    }
    let (index_only, lookup) = cost_index(&choice, probe);
    let (path, cost) = if choice.covering {
      (AccessPath::IndexOnly, index_only)
    } else {
      (AccessPath::IndexLookUp, lookup)
    };
    if cost.total_cost < best_cost.total_cost {
      best_path = path;
      best_choice = Some(choice);
      best_cost = cost;
    }
  }
  (best_path, best_choice, best_cost)
}
