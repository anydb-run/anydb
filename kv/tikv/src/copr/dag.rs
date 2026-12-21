//! Plan, executor, row and batch data structures shared by the coprocessor.

use std::time::Instant;

use anydb_base::{SqlType, TimeoutBudget};
use anydb_kv_proto::tipb::{self, ExecType, ExprType, FieldType};
use prost::Message;

use super::{
  COPR_PREFETCH_BUFFER_BYTE, COPR_PREFETCH_REGION_CNT, DEFAULT_DAG_FLAG,
  DEFAULT_PAGING_BYTE_LIMIT, DEFAULT_PAGING_SIZE, MIN_PAGING_BYTE_LIMIT, REQ_TYPE_DAG,
  field_type, field_type_of_column,
};
use crate::{
  error::{KvError, KvResult},
  txn::ReadMode,
};

mod wire;

use wire::{decode_executor, flatten_node, node_has};

/// Adaptive page-size ramp shared by every continuation of one range.
///
/// Combines geometric row ramping with a per-page byte budget so wide rows do
/// not balloon past 1-2 MiB while narrow rows still converge in `O(log n)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PagingRamp {
  /// Current page size, or zero when paging is disabled.
  size: u64,
  /// Inclusive upper bound on rows per page.
  max: u64,
  /// Soft per-page byte target (`0` disables byte-bounded clamping).
  byte_limit: usize,
}

/// Options of one coprocessor execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CoprOpt {
  /// Whether TiKV may serve a cached single-region result.
  pub is_cache_enabled: bool,
  /// Cached response version guard (`0` disables version checking).
  pub cache_if_match_version: u64,
  /// Requested page size; zero disables paging.
  pub paging_size: u64,
  /// Soft per-page byte limit; zero disables byte-bounded page clamping.
  pub paging_byte_limit: usize,
  /// Read routing mode.
  pub read_mode: ReadMode,
  /// Follower-read busy threshold in milliseconds.
  pub busy_threshold_ms: u32,
  /// Skip filling the TiKV block cache (recommended for stats/scans).
  pub not_fill_cache: bool,
  /// Resource-control / metrics source tag.
  pub request_source: &'static str,
  /// Wire request type (`REQ_TYPE_DAG` or `REQ_TYPE_ANALYZE`).
  pub req_type: i64,
  /// Maximum regions a lazy page stream prefetches concurrently.
  pub prefetch_region_cnt: usize,
  /// Maximum bytes retained by returned prefetched pages before consumption.
  pub prefetch_buffer_byte: usize,
}

/// One `REQ_TYPE_ANALYZE` run request.
#[derive(Debug, Clone)]
pub struct AnalyzeRun<'a> {
  /// Encoded `tipb::AnalyzeReq`.
  pub analyze_data: &'a [u8],
  /// Inclusive logical begin.
  pub begin: &'a [u8],
  /// Exclusive logical end.
  pub end: &'a [u8],
  /// Snapshot timestamp.
  pub start_ts: u64,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
}

/// One coprocessor run request.
#[derive(Debug, Clone)]
pub struct CoprRun<'a> {
  /// Compiled plan.
  pub plan: &'a DagPlan,
  /// Inclusive logical begin.
  pub begin: &'a [u8],
  /// Exclusive logical end.
  pub end: &'a [u8],
  /// Snapshot timestamp.
  pub start_ts: u64,
  /// Execution options.
  pub opt: CoprOpt,
  /// Output column descriptors used to decode chunks and row datums.
  pub out_field_li: Vec<FieldType>,
  /// Remaining statement budget.
  pub budget: TimeoutBudget,
  /// Monotonic reading of the budget.
  pub now: Instant,
}

/// One DAG executor node.
#[derive(Debug, Clone, PartialEq)]
pub enum ExecNode {
  /// Full table scan of `table_id`.
  TableScan {
    /// Physical table identifier.
    table_id: i64,
    /// Output columns.
    column_li: Vec<tipb::ColumnInfo>,
    /// Descending scan.
    desc: bool,
    /// Primary key columns appended to the result.
    primary_col_id_li: Vec<i64>,
    /// Scanned key ranges.
    range_li: Vec<tipb::KeyRange>,
  },
  /// Index scan of `index_id`.
  IndexScan {
    /// Physical table identifier.
    table_id: i64,
    /// Physical index identifier.
    index_id: i64,
    /// Output columns.
    column_li: Vec<tipb::ColumnInfo>,
    /// Descending scan.
    desc: bool,
    /// Whether the index is unique.
    unique: bool,
    /// Primary key columns aligned with a common handle.
    primary_col_id_li: Vec<i64>,
  },
  /// Filter rows.
  Selection {
    /// Conjunctive predicates.
    condition_li: Vec<tipb::Expr>,
    /// Child executor.
    child: Box<ExecNode>,
  },
  /// Evaluate output expressions.
  Projection {
    /// Output expressions.
    expr_li: Vec<tipb::Expr>,
    /// Child executor.
    child: Box<ExecNode>,
  },
  /// Hash or streamed aggregation.
  Aggregation {
    /// Grouping expressions.
    group_by_li: Vec<tipb::Expr>,
    /// Aggregate expressions.
    agg_func_li: Vec<tipb::Expr>,
    /// Whether the aggregation may stream.
    streamed: bool,
    /// Child executor.
    child: Box<ExecNode>,
  },
  /// Global or partitioned top-N.
  TopN {
    /// Ordering keys.
    order_by_li: Vec<tipb::ByItem>,
    /// Maximum rows.
    limit: u64,
    /// Partitioning keys.
    partition_by_li: Vec<tipb::ByItem>,
    /// Child executor.
    child: Box<ExecNode>,
  },
  /// Global or partitioned limit.
  Limit {
    /// Maximum rows.
    limit: u64,
    /// Partitioning keys.
    partition_by_li: Vec<tipb::ByItem>,
    /// Child executor.
    child: Box<ExecNode>,
  },
}

/// One compiled DAG plan.
#[derive(Debug, Clone, PartialEq)]
pub struct DagPlan {
  /// Root executor.
  pub root: ExecNode,
  /// DAG flags sent to TiKV.
  pub flag: u64,
  /// Time zone offset in seconds.
  pub time_zone_offset: i64,
  /// Time zone name.
  pub time_zone_name: String,
  /// Whether per-executor summaries are collected.
  pub collect_execution_summary: bool,
  /// Response encoding requested from TiKV.
  pub encode_type: tipb::EncodeType,
}

impl PagingRamp {
  /// Creates a ramp starting at `size` and capped at `max`.
  #[inline]
  pub const fn new(size: u64, max: u64) -> Self {
    Self {
      size,
      max,
      byte_limit: 0,
    }
  }

  /// Attaches a soft per-page byte limit to this ramp.
  #[inline]
  pub const fn with_byte_limit(mut self, byte_limit: usize) -> Self {
    self.byte_limit = byte_limit;
    self
  }

  /// Current page size.
  #[inline]
  pub const fn size(self) -> u64 {
    self.size
  }

  /// Configured per-page byte limit (`0` when disabled).
  #[inline]
  pub const fn byte_limit(self) -> usize {
    self.byte_limit
  }

  /// Doubles the page size up to `max` after one continuation.
  #[inline]
  pub fn grow(&mut self) -> u64 {
    if self.size != 0 {
      self.size = self.size.saturating_mul(2).min(self.max);
    }
    self.size
  }

  /// Adjusts the next page size using both row count and observed page bytes.
  ///
  /// - When `byte_len >= byte_limit`, shrinks toward the row count that fits
  ///   inside `byte_limit` (never below `1` row so oversized rows still advance).
  /// - When `byte_len < byte_limit / 2`, doubles up to both `max` and the
  ///   estimated row count for `byte_limit`.
  /// - When `byte_limit / 2 <= byte_len < byte_limit`, holds steady capped at
  ///   the estimated byte-bounded row count.
  #[inline]
  pub fn observe_page(&mut self, row_cnt: usize, byte_len: usize) -> u64 {
    if self.size == 0 {
      return 0;
    }
    if self.byte_limit == 0 || row_cnt == 0 || byte_len == 0 {
      return self.grow();
    }
    let avg_row_byte = byte_len.div_ceil(row_cnt).max(1);
    let byte_cap_row = u64::try_from((self.byte_limit / avg_row_byte).max(1)).unwrap_or(u64::MAX);
    let cap = self.max.min(byte_cap_row).max(1);
    if byte_len >= self.byte_limit {
      let halved = (self.size / 2).max(1);
      self.size = halved.min(cap).max(1);
    } else if byte_len < self.byte_limit / 2 {
      self.size = self.size.saturating_mul(2).min(cap).max(1);
    } else {
      self.size = self.size.min(cap).max(1);
    }
    self.size
  }
}

impl CoprOpt {
  /// Default maximum regions a lazy stream prefetches concurrently.
  pub const DEFAULT_PREFETCH_REGION_CNT: usize = COPR_PREFETCH_REGION_CNT;
  /// Default maximum bytes retained by prefetched pages before consumption.
  pub const DEFAULT_PREFETCH_BUFFER_BYTE: usize = COPR_PREFETCH_BUFFER_BYTE;
  /// Default per-page byte limit (2 MiB).
  pub const DEFAULT_PAGING_BYTE_LIMIT: usize = DEFAULT_PAGING_BYTE_LIMIT;
  /// Minimum clamped per-page byte limit (1 MiB).
  pub const MIN_PAGING_BYTE_LIMIT: usize = MIN_PAGING_BYTE_LIMIT;

  /// Default options with paging enabled, leader reads, and DAG type.
  #[inline]
  pub const fn new() -> Self {
    Self {
      is_cache_enabled: false,
      cache_if_match_version: 0,
      paging_size: DEFAULT_PAGING_SIZE,
      paging_byte_limit: DEFAULT_PAGING_BYTE_LIMIT,
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: "external",
      req_type: REQ_TYPE_DAG,
      prefetch_region_cnt: COPR_PREFETCH_REGION_CNT,
      prefetch_buffer_byte: COPR_PREFETCH_BUFFER_BYTE,
    }
  }

  /// Bounds the prefetch buffer and per-page byte limit using query `work_mem`.
  ///
  /// The prefetch buffer is capped at `min(work_mem / 4, 4 MiB)` (with a 1-byte
  /// floor when `work_mem > 0` so single-page anti-livelock always makes
  /// progress). When `work_mem == 0`, defaults remain unchanged.
  #[inline]
  pub const fn with_work_mem(mut self, work_mem: usize) -> Self {
    if work_mem == 0 {
      return self;
    }
    let quarter = work_mem / 4;
    let capped = if quarter < COPR_PREFETCH_BUFFER_BYTE {
      quarter
    } else {
      COPR_PREFETCH_BUFFER_BYTE
    };
    let effective_buf = if capped == 0 { 1 } else { capped };
    self.prefetch_buffer_byte = effective_buf;
    if self.paging_byte_limit > 0 {
      let page_cap = if self.paging_byte_limit < effective_buf {
        self.paging_byte_limit
      } else {
        effective_buf
      };
      self.paging_byte_limit = if page_cap < MIN_PAGING_BYTE_LIMIT && effective_buf >= MIN_PAGING_BYTE_LIMIT {
        MIN_PAGING_BYTE_LIMIT
      } else if page_cap == 0 {
        1
      } else {
        page_cap
      };
    }
    self
  }
}

impl Default for CoprOpt {
  fn default() -> Self {
    Self::new()
  }
}

impl DagPlan {
  /// Decodes one wire `DagRequest` back into its executable plan.
  ///
  /// The wire encoding flattens the executor chain bottom-up, so the decoder
  /// rebuilds the parent links in the same order.
  pub fn from_dag_bytes(data: &[u8]) -> KvResult<Self> {
    let request =
      tipb::DagRequest::decode(data).map_err(|_| KvError::Coprocessor("malformed dag request"))?;
    let mut root: Option<ExecNode> = None;
    for executor in request.executor_li {
      let node = decode_executor(&mut root, executor)?;
      root = Some(node);
    }
    Ok(Self {
      root: root.ok_or(KvError::Coprocessor("dag request has no executor"))?,
      flag: request.flag,
      time_zone_offset: request.time_zone_offset.unwrap_or(0),
      time_zone_name: request.time_zone_name,
      collect_execution_summary: request.collect_execution_summary,
      encode_type: tipb::EncodeType::try_from(request.encode_type)
        .map_err(|_| KvError::Coprocessor("unknown dag request encode type"))?,
    })
  }

  /// Builds a table scan plan.
  pub fn table_scan(table_id: i64, column_li: Vec<tipb::ColumnInfo>) -> Self {
    Self {
      root: ExecNode::TableScan {
        table_id,
        column_li,
        desc: false,
        primary_col_id_li: Vec::new(),
        range_li: Vec::new(),
      },
      flag: DEFAULT_DAG_FLAG,
      time_zone_offset: 0,
      time_zone_name: String::new(),
      collect_execution_summary: false,
      encode_type: tipb::EncodeType::TypeChunk,
    }
  }

  /// Builds an index scan plan.
  pub fn index_scan(
    table_id: i64,
    index_id: i64,
    column_li: Vec<tipb::ColumnInfo>,
    unique: bool,
    primary_col_id_li: Vec<i64>,
  ) -> Self {
    Self {
      root: ExecNode::IndexScan {
        table_id,
        index_id,
        column_li,
        desc: false,
        unique,
        primary_col_id_li,
      },
      flag: DEFAULT_DAG_FLAG,
      time_zone_offset: 0,
      time_zone_name: String::new(),
      collect_execution_summary: false,
      encode_type: tipb::EncodeType::TypeChunk,
    }
  }

  /// Overrides the DAG flags.
  pub fn with_flag(mut self, flag: u64) -> Self {
    self.flag = flag;
    self
  }

  /// Sets the time zone attached to the request.
  pub fn with_time_zone(mut self, offset: i64, name: &str) -> Self {
    self.time_zone_offset = offset;
    self.time_zone_name = name.to_owned();
    self
  }

  /// Enables or disables per-executor execution summaries.
  pub fn with_collect_summary(mut self, collect: bool) -> Self {
    self.collect_execution_summary = collect;
    self
  }

  /// Overrides the response encoding.
  pub fn with_encode_type(mut self, encode_type: tipb::EncodeType) -> Self {
    self.encode_type = encode_type;
    self
  }

  /// Wraps the current plan in a selection.
  pub fn with_selection(mut self, condition_li: Vec<tipb::Expr>) -> Self {
    self.root = ExecNode::Selection {
      condition_li,
      child: Box::new(self.root),
    };
    self
  }

  /// Wraps the current plan in a projection.
  pub fn with_projection(mut self, expr_li: Vec<tipb::Expr>) -> Self {
    self.root = ExecNode::Projection {
      expr_li,
      child: Box::new(self.root),
    };
    self
  }

  /// Wraps the current plan in a streamed or hash aggregation.
  pub fn with_aggregation(
    mut self,
    group_by_li: Vec<tipb::Expr>,
    agg_func_li: Vec<tipb::Expr>,
    streamed: bool,
  ) -> Self {
    self.root = ExecNode::Aggregation {
      group_by_li,
      agg_func_li,
      streamed,
      child: Box::new(self.root),
    };
    self
  }

  /// Wraps the current plan in a top-N.
  pub fn with_top_n(
    mut self,
    order_by_li: Vec<tipb::ByItem>,
    limit: u64,
    partition_by_li: Vec<tipb::ByItem>,
  ) -> Self {
    self.root = ExecNode::TopN {
      order_by_li,
      limit,
      partition_by_li,
      child: Box::new(self.root),
    };
    self
  }

  /// Wraps the current plan in a limit.
  pub fn with_limit(mut self, limit: u64, partition_by_li: Vec<tipb::ByItem>) -> Self {
    self.root = ExecNode::Limit {
      limit,
      partition_by_li,
      child: Box::new(self.root),
    };
    self
  }

  /// Requests a descending scan of the root scan executor.
  ///
  /// A descending table scan had no wire field to travel in, so
  /// `ORDER BY handle DESC LIMIT n` degraded to a full ascending scan plus a
  /// client-side sort. `desc` and the primary column ids live in the same
  /// `tipb.TableScan` / `tipb.IndexScan` message as the ranges, so both scan
  /// kinds travel the same path.
  pub fn with_desc(mut self) -> Self {
    match &mut self.root {
      ExecNode::TableScan { desc, .. } | ExecNode::IndexScan { desc, .. } => *desc = true,
      ExecNode::Selection { .. }
      | ExecNode::Projection { .. }
      | ExecNode::Aggregation { .. }
      | ExecNode::TopN { .. }
      | ExecNode::Limit { .. } => {}
    }
    self
  }

  /// Whether the plan contains a global or partitioned top-N.
  pub fn has_top_n(&self) -> bool {
    node_has(&self.root, &|node| matches!(node, ExecNode::TopN { .. }))
  }

  /// Whether the plan contains a partitioned limit.
  pub fn has_partition_limit(&self) -> bool {
    node_has(
      &self.root,
      &|node| matches!(node, ExecNode::Limit { partition_by_li, .. } if !partition_by_li.is_empty()),
    )
  }

  /// Whether paging must be disabled for this plan.
  ///
  /// Any `TopN` or `Limit` node (global or partitioned) must see the complete
  /// input stream before truncation, so paging cannot be enabled above it.
  #[inline]
  pub fn disables_paging(&self) -> bool {
    node_has(&self.root, &|node| {
      matches!(node, ExecNode::TopN { .. } | ExecNode::Limit { .. })
    })
  }

  /// Whether the plan contains a pushed partial aggregation.
  #[inline]
  pub fn contains_partial_agg(&self) -> bool {
    node_has(&self.root, &|node| {
      matches!(node, ExecNode::Aggregation { .. })
    })
  }

  /// Number of output columns of the root executor.
  #[inline]
  pub fn out_col_cnt(&self) -> usize {
    self.root.out_col_cnt()
  }

  /// Output field descriptors used to decode the response.
  pub fn out_field_li(&self) -> Vec<FieldType> {
    self.root.out_field_li()
  }

  /// Encodes the plan as a `tipb::DagRequest`.
  ///
  /// TiKV's `BatchExecutorsRunner` only reads `executors` (the `executor_li`
  /// field) in bottom-up order and ignores `root_executor`, which is reserved
  /// for TiFlash. The linear chain is therefore flattened scan-first.
  pub fn to_dag_request(&self) -> tipb::DagRequest {
    let mut executor_li = Vec::new();
    flatten_node(&self.root, &mut executor_li);
    let out_col_cnt = u32::try_from(self.out_col_cnt()).unwrap_or(u32::MAX);
    tipb::DagRequest {
      executor_li,
      root_executor: None,
      time_zone_offset: Some(self.time_zone_offset),
      flag: self.flag,
      output_offset_li: (0..out_col_cnt).collect(),
      encode_type: self.encode_type as i32,
      time_zone_name: self.time_zone_name.clone(),
      collect_execution_summary: self.collect_execution_summary,
      ..Default::default()
    }
  }
}

impl ExecNode {
  /// Number of columns produced by this executor.
  pub fn out_col_cnt(&self) -> usize {
    match self {
      Self::TableScan { column_li, .. } | Self::IndexScan { column_li, .. } => column_li.len(),
      Self::Selection { child, .. } | Self::TopN { child, .. } | Self::Limit { child, .. } => {
        child.out_col_cnt()
      }
      Self::Projection { expr_li, .. } => expr_li.len(),
      Self::Aggregation {
        group_by_li,
        agg_func_li,
        ..
      } => {
        let agg_cnt: usize = agg_func_li
          .iter()
          .map(|expr| if is_avg_expr(expr) { 2 } else { 1 })
          .sum();
        agg_cnt + group_by_li.len()
      }
    }
  }

  /// Whether this executor tree scans an index in descending order.
  pub fn is_desc_index_scan(&self) -> bool {
    match self {
      Self::IndexScan { desc, .. } => *desc,
      Self::TableScan { desc, .. } => *desc,
      Self::Selection { child, .. }
      | Self::Projection { child, .. }
      | Self::Aggregation { child, .. }
      | Self::TopN { child, .. }
      | Self::Limit { child, .. } => child.is_desc_index_scan(),
    }
  }

  /// Output field descriptors of this executor.
  pub fn out_field_li(&self) -> Vec<FieldType> {
    match self {
      Self::TableScan { column_li, .. } | Self::IndexScan { column_li, .. } => {
        column_li.iter().map(field_type_of_column).collect()
      }
      Self::Selection { child, .. } | Self::TopN { child, .. } | Self::Limit { child, .. } => {
        child.out_field_li()
      }
      Self::Projection { expr_li, .. } => expr_li
        .iter()
        .map(|expr| {
          expr
            .field_type
            .clone()
            .unwrap_or_else(|| field_type(SqlType::Unknown))
        })
        .collect(),
      Self::Aggregation {
        group_by_li,
        agg_func_li,
        ..
      } => {
        // TiKV emits aggregate outputs first and group-by columns last.
        // `AVG` expands to a `(count, sum)` pair, so it occupies two slots.
        let mut field_li = Vec::new();
        for expr in agg_func_li {
          field_li.extend(agg_out_field_li(expr));
        }
        field_li.extend(group_by_li.iter().map(|expr| {
          expr
            .field_type
            .clone()
            .unwrap_or_else(|| field_type(SqlType::Unknown))
        }));
        field_li
      }
    }
  }
}

/// Whether one aggregate expression is `AVG`.
#[inline]
fn is_avg_expr(expr: &tipb::Expr) -> bool {
  expr.tp == ExprType::Avg as i32
}

/// Output fields of one aggregate expression.
fn agg_out_field_li(expr: &tipb::Expr) -> Vec<FieldType> {
  if is_avg_expr(expr) {
    vec![
      field_type(SqlType::Uint8),
      expr
        .field_type
        .clone()
        .unwrap_or_else(|| field_type(SqlType::Float8)),
    ]
  } else {
    vec![
      expr
        .field_type
        .clone()
        .unwrap_or_else(|| field_type(SqlType::Unknown)),
    ]
  }
}
