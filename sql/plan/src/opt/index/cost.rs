//! Access-path cost model and disjunctive `IndexMerge` selection.

use core::mem::size_of;

use anydb_base::ColId;
use anydb_catalog::TableMeta;

use super::*;

/// Physical access path the executor can build for one scan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessPath {
  /// Full table scan over the primary key.
  TableScan,
  /// Index-only scan; the index supplies every projected column.
  IndexOnly,
  /// Index range scan followed by a primary-key row lookup.
  IndexLookUp,
  /// Multi-index `OR` union scan followed by handle deduplication and lookup.
  IndexMerge,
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

/// CPU cost factor of sorting and deduplicating row handles in memory.
const CPU_HANDLE_SORT_COST: f64 = 0.001;
/// Maximum disjunctive branches considered for `IndexMerge`.
const MAX_INDEX_MERGE_BRANCH: usize = 32;

/// One disjunctive `OR` branch evaluated for `IndexMerge` planning.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OrBranchProbe<'a> {
  /// Conjunctive column predicates inside this `OR` branch.
  pub pred_li: &'a [IndexPredicate],
  /// Estimated fraction of table rows matching this branch, in `[0, 1]`.
  pub selectivity: f64,
  /// Physical-order correlation of the leading matched column, in `[-1, 1]`.
  pub correlation: f64,
}

/// Access path selected for one disjunctive `IndexMerge` branch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexMergeBranchChoice<'a> {
  /// Secondary index branch.
  Index(IndexChoice<'a>),
  /// Primary-key range/point branch.
  PrimaryKey {
    /// Number of leading primary-key columns covered by equality predicates.
    eq_prefix_len: usize,
    /// Whether the next primary-key column has a range predicate.
    range_after_prefix: bool,
  },
}

/// Costed multi-index `OR` union plan over a table's disjunctive branches.
#[derive(Debug, Clone, PartialEq)]
pub struct IndexMergeChoice<'a> {
  /// Chosen index or primary-key path for every `OR` branch.
  pub branch_li: Vec<IndexMergeBranchChoice<'a>>,
  /// Combined union selectivity assuming branch independence.
  pub combined_selectivity: f64,
  /// Estimated cost breakdown of the `IndexMerge` plan.
  pub cost: AccessCost,
}

fn key_prefix_match(key_col_li: &[ColId], pred_li: &[IndexPredicate]) -> (usize, bool) {
  let eq_prefix_len = key_col_li
    .iter()
    .take_while(|col_id| {
      pred_li
        .iter()
        .any(|pred| pred.col_id == **col_id && pred.class == PredClass::Eq)
    })
    .count();
  let range_after = key_col_li.get(eq_prefix_len).is_some_and(|col_id| {
    pred_li
      .iter()
      .any(|pred| pred.col_id == *col_id && pred.class == PredClass::Range)
  });
  (eq_prefix_len, range_after)
}

fn select_or_branch<'a>(
  meta: &'a TableMeta,
  pred_li: &[IndexPredicate],
) -> Option<(IndexMergeBranchChoice<'a>, usize)> {
  let sec_choice = select_index(
    meta,
    &IndexProbe {
      pred_li,
      projection_li: &[],
      order_col_li: &[],
      ..IndexProbe::default()
    },
  )
  .filter(|choice| choice.eq_prefix_len > 0 || choice.range_after_prefix);

  let pk_match = primary_key_col_li(meta).and_then(|pk_cols| {
    let (eq_prefix_len, range_after_prefix) = key_prefix_match(pk_cols, pred_li);
    (eq_prefix_len > 0 || range_after_prefix).then_some((
      pk_cols.len(),
      eq_prefix_len,
      range_after_prefix,
    ))
  });

  match (sec_choice, pk_match) {
    (Some(sec), Some((pk_len, pk_eq, pk_range))) => {
      let sec_rank = (sec.eq_prefix_len, sec.range_after_prefix);
      let pk_rank = (pk_eq, pk_range);
      if pk_rank >= sec_rank {
        Some((
          IndexMergeBranchChoice::PrimaryKey {
            eq_prefix_len: pk_eq,
            range_after_prefix: pk_range,
          },
          pk_len,
        ))
      } else {
        let width = sec.index.key_col_li.len() + sec.index.include_col_li.len();
        Some((IndexMergeBranchChoice::Index(sec), width))
      }
    }
    (Some(sec), None) => {
      let width = sec.index.key_col_li.len() + sec.index.include_col_li.len();
      Some((IndexMergeBranchChoice::Index(sec), width))
    }
    (None, Some((pk_len, pk_eq, pk_range))) => Some((
      IndexMergeBranchChoice::PrimaryKey {
        eq_prefix_len: pk_eq,
        range_after_prefix: pk_range,
      },
      pk_len,
    )),
    (None, None) => None,
  }
}

/// Evaluates whether an `IndexMerge` union across `branch_li` is feasible and
/// cheaper than a full `TableScan`.
///
/// Every disjunctive branch must match a usable secondary index or primary-key
/// prefix/range. The estimated cost includes per-branch index I/O and CPU,
/// handle sort/deduplication, and sorted `batch_get` base-table lookups.
pub fn select_index_merge_path<'a>(
  meta: &'a TableMeta,
  branch_li: &[OrBranchProbe<'_>],
  table_row_cnt: f64,
  row_width: f64,
) -> Option<IndexMergeChoice<'a>> {
  if branch_li.len() < 2 || branch_li.len() > MAX_INDEX_MERGE_BRANCH {
    return None;
  }

  let table_rows = table_row_cnt.max(1.0);
  let row_bytes = row_width.max(1.0);
  let table_page_cnt = (table_rows * row_bytes / PAGE_BYTES).max(1.0);

  let mut chosen_li = Vec::with_capacity(branch_li.len());
  let mut total_index_io = 0.0_f64;
  let mut total_index_cpu = 0.0_f64;
  let mut total_handle_cnt = 0.0_f64;
  let mut complement_prod = 1.0_f64;
  let mut corr_sum = 0.0_f64;

  for branch in branch_li {
    let (choice, key_width) = select_or_branch(meta, branch.pred_li)?;
    let sel = if branch.selectivity.is_finite() {
      branch.selectivity.clamp(0.0, 1.0)
    } else {
      0.1
    };
    let branch_rows = (table_rows * sel).max(1.0);
    let entry_bytes = key_width.max(1) as f64 * size_of::<u64>() as f64;
    let index_pages = (branch_rows * entry_bytes / PAGE_BYTES).max(1.0);

    total_index_io += index_pages * SEQ_PAGE_COST;
    total_index_cpu += branch_rows * CPU_ENTRY_COST;
    total_handle_cnt += branch_rows;
    complement_prod *= 1.0 - sel;
    corr_sum += branch.correlation.clamp(-1.0, 1.0);
    chosen_li.push(choice);
  }

  let combined_selectivity = (1.0 - complement_prod).clamp(0.0, 1.0);
  let dedup_row_cnt = (table_rows * combined_selectivity).max(1.0);
  let dedup_cpu = total_handle_cnt * total_handle_cnt.max(2.0).log2() * CPU_HANDLE_SORT_COST;

  let avg_corr = corr_sum / branch_li.len() as f64;
  let lookup_page_cnt = (dedup_row_cnt * row_bytes / PAGE_BYTES)
    .max(1.0)
    .min(table_page_cnt);
  let lookup_page_cost = SEQ_PAGE_COST + RANDOM_PAGE_COST * (1.0 - avg_corr.abs());
  let lookup_io = lookup_page_cnt * lookup_page_cost;
  let lookup_cpu = dedup_row_cnt * CPU_ROW_COST;

  let merge_io = total_index_io + lookup_io;
  let merge_cpu = total_index_cpu + dedup_cpu + lookup_cpu;
  let merge_cost = AccessCost {
    path: AccessPath::IndexMerge,
    row_cnt: dedup_row_cnt,
    io_cost: merge_io,
    cpu_cost: merge_cpu,
    total_cost: merge_io + merge_cpu,
  };

  let seq_probe = AccessProbe {
    probe: IndexProbe::default(),
    table_row_cnt: table_rows,
    selectivity: combined_selectivity,
    correlation: 0.0,
    row_width: row_bytes,
  };
  let seq_cost = cost_table_scan(&seq_probe);
  if merge_cost.total_cost >= seq_cost.total_cost {
    return None;
  }

  Some(IndexMergeChoice {
    branch_li: chosen_li,
    combined_selectivity,
    cost: merge_cost,
  })
}
