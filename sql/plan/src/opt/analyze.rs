//! `ANALYZE` request metadata (`REQ_TYPE_ANALYZE`).
//!
//! TiKV serves statistics through request type 104 instead of a DAG, so the
//! planner carries the sampling contract explicitly: which columns or index is
//! sampled, how many rows per range are read, and whether the scan is allowed
//! to populate the block cache. Statistics jobs always run with
//! `not_fill_cache = true` and the `internal_stats` request source so bulk
//! sampling never evicts user data from the TiKV block cache.

use anydb_base::{ColId, SqlType};

/// Request type of a DAG coprocessor call.
pub const REQ_TYPE_DAG: i64 = 103;
/// Request type of an `ANALYZE` call.
pub const REQ_TYPE_ANALYZE: i64 = 104;

/// Statistics kind requested from TiKV.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnalyzeKind {
  /// Index statistics.
  Index,
  /// Column statistics.
  Column,
  /// Mixed column and index statistics.
  Mixed,
  /// Column statistics of a clustered common handle.
  CommonHandle,
  /// Full-table sampling without a histogram.
  FullSampling,
}

impl AnalyzeKind {
  /// `tipb::AnalyzeType` discriminant.
  #[inline]
  pub const fn code(self) -> i32 {
    match self {
      Self::Index => 0,
      Self::Column => 1,
      Self::Mixed => 2,
      Self::CommonHandle => 3,
      Self::FullSampling => 4,
    }
  }
}

/// One pushed `ANALYZE` request.
#[derive(Debug, Clone, PartialEq)]
pub struct AnalyzePlan {
  /// Wire request type, always [`REQ_TYPE_ANALYZE`].
  pub req_type: i64,
  /// Statistics kind.
  pub kind: AnalyzeKind,
  /// Analyzed physical table.
  pub table_id: i64,
  /// Analyzed index, for index and mixed statistics.
  pub index_id: Option<i64>,
  /// Analyzed column identifiers.
  pub column_id_li: Vec<ColId>,
  /// Handle column used to split sampling ranges.
  pub primary_col_id: ColId,
  /// Rows sampled per range.
  pub sample_size: u64,
  /// Fraction of rows sampled from storage, in `0.0..=1.0`.
  pub sample_rate: f64,
  /// Histogram bucket budget.
  pub bucket_cnt: u32,
  /// CMSketch depth.
  pub cmsketch_depth: u32,
  /// CMSketch width.
  pub cmsketch_width: u32,
  /// Whether TiKV may fill the block cache. Always `false` for statistics.
  pub not_fill_cache: bool,
  /// Metrics label of the request source.
  pub request_source: &'static str,
  /// Output column types of the sampled rows.
  pub out_field_li: Vec<SqlType>,
  /// Output offsets forwarded to the coprocessor response decoder.
  pub output_offset_li: Vec<u32>,
}

impl AnalyzePlan {
  /// Builds a column-statistics plan with the statistics resource policy.
  pub fn column(
    table_id: i64,
    column_id_li: Vec<ColId>,
    primary_col_id: ColId,
    sample_size: u64,
    out_field_li: Vec<SqlType>,
  ) -> Self {
    Self {
      req_type: REQ_TYPE_ANALYZE,
      kind: AnalyzeKind::Column,
      table_id,
      index_id: None,
      column_id_li,
      primary_col_id,
      sample_size,
      sample_rate: 1.0,
      bucket_cnt: 256,
      cmsketch_depth: 5,
      cmsketch_width: 2048,
      not_fill_cache: true,
      request_source: "internal_stats",
      output_offset_li: output_offset_li(out_field_li.len()),
      out_field_li,
    }
  }

  /// Builds an index-statistics plan with the statistics resource policy.
  ///
  /// Without a separate primary-key argument, the first index key column
  /// splits the sampling ranges.
  pub fn index(
    table_id: i64,
    index_id: i64,
    column_id_li: Vec<ColId>,
    sample_size: u64,
    out_field_li: Vec<SqlType>,
  ) -> Self {
    Self {
      req_type: REQ_TYPE_ANALYZE,
      kind: AnalyzeKind::Index,
      table_id,
      index_id: Some(index_id),
      primary_col_id: column_id_li.first().copied().unwrap_or(ColId::new(1)),
      column_id_li,
      sample_size,
      sample_rate: 1.0,
      bucket_cnt: 256,
      cmsketch_depth: 5,
      cmsketch_width: 2048,
      not_fill_cache: true,
      request_source: "internal_stats",
      output_offset_li: output_offset_li(out_field_li.len()),
      out_field_li,
    }
  }

  /// Whether the plan targets an index.
  #[inline]
  pub const fn is_index(&self) -> bool {
    matches!(self.kind, AnalyzeKind::Index | AnalyzeKind::Mixed)
  }
}

/// Builds the identity output offset list of `col_cnt` columns.
///
/// A coprocessor response cannot address more than `u32::MAX` columns, so an
/// oversized request yields no offsets instead of a saturated column index.
pub fn output_offset_li(col_cnt: usize) -> Vec<u32> {
  let Ok(col_cnt) = u32::try_from(col_cnt) else {
    return Vec::new();
  };
  (0..col_cnt).collect()
}
