//! Plan, executor, row and batch data structures shared by the coprocessor.

use std::time::Instant;

use anydb_base::{SqlDecimal, SqlType, TimeoutBudget};
use anydb_kv_proto::{
  coprocessor,
  tipb::{self, ExecType, ExprType, FieldType},
};
use hipstr::{LocalHipByt, LocalHipStr};
use prost::Message;

use super::{
  DEFAULT_DAG_FLAG, DEFAULT_PAGING_SIZE, REQ_TYPE_DAG, field_type, field_type_of_column,
};
use crate::{
  error::{KvError, KvResult},
  txn::ReadMode,
  usage::RpcUsage,
};

/// Adaptive page-size ramp shared by every continuation of one range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PagingRamp {
  /// Current page size, or zero when paging is disabled.
  size: u64,
  /// Inclusive upper bound.
  max: u64,
}

/// One typed value produced or consumed by the mock coprocessor.
#[derive(Debug, Clone, PartialEq)]
pub enum CoprValue {
  /// SQL `NULL`.
  Null,
  /// Signed integer.
  Int(i64),
  /// Unsigned 64-bit integer.
  Uint(u64),
  /// Floating point number.
  Float(f64),
  /// Binary byte array (`bytea`).
  Bytea(LocalHipByt<'static>),
  /// UTF-8 text.
  Text(LocalHipStr<'static>),
  /// `VectorFloat32` elements.
  Vector(Vec<f32>),
  /// Decoded `numeric` value.
  Decimal(SqlDecimal),
}

/// One borrowed row view of a [`CoprBatch`].
#[derive(Debug, Clone, PartialEq)]
pub struct CoprRowRef<'a> {
  /// Row handle bytes.
  pub handle: &'a [u8],
  /// Column values in projection order.
  pub col_li: &'a [CoprValue],
}

/// One owned row used by the in-memory simulator's seeded tables.
#[derive(Debug, Clone, PartialEq)]
pub struct CoprRow {
  /// Row handle bytes.
  pub handle: Vec<u8>,
  /// Column values in projection order.
  pub col_li: Vec<CoprValue>,
}

/// Result of one coprocessor execution.
///
/// Rows are stored column-major-flat: `value_li` holds `col_cnt` values per
/// row, `handle_buf` concatenates every row handle and `handle_off` stores each
/// row's start offset plus one trailing sentinel. One batch therefore performs
/// a constant number of heap allocations regardless of its row count.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CoprBatch {
  /// Output column count shared by every row.
  pub col_cnt: usize,
  /// Row-major column values, `col_cnt` entries per row.
  pub value_li: Vec<CoprValue>,
  /// Concatenated row handles.
  pub handle_buf: Vec<u8>,
  /// Start offset of every row handle plus one trailing sentinel.
  pub handle_off: Vec<u32>,
  /// Raw response payloads retained for non-DAG calls (`REQ_TYPE_ANALYZE`).
  pub raw_li: Vec<Vec<u8>>,
  /// Number of regions the request was split across.
  pub region_cnt: usize,
  /// Whether any part was served from the TiKV coprocessor cache.
  pub is_cache_hit: bool,
  /// Highest coprocessor cache version returned by TiKV.
  pub cache_last_version: u64,
  /// Page size attached to the request.
  pub paging_size: u64,
  /// TiKV slow score reported by the response, one when healthy.
  pub slow_score: i32,
  /// Round-trip time measured from the response details, in microseconds.
  pub rtt_us: u64,
  /// Billing counters folded from every response of this batch.
  pub usage: RpcUsage,
  /// Remaining range the next single-page request must cover.
  pub next_range: Option<coprocessor::KeyRange>,
}

impl CoprBatch {
  /// Builds an empty batch with a fixed output width.
  #[inline]
  pub fn with_col_cnt(col_cnt: usize) -> Self {
    Self {
      col_cnt,
      ..Self::default()
    }
  }

  /// Number of rows in this batch.
  #[inline]
  pub fn row_cnt(&self) -> usize {
    self.handle_off.len().saturating_sub(1)
  }

  /// Handle of one row.
  #[inline]
  pub fn handle_at(&self, index: usize) -> Option<&[u8]> {
    let start = usize::try_from(*self.handle_off.get(index)?).ok()?;
    let end = usize::try_from(*self.handle_off.get(index.checked_add(1)?)?).ok()?;
    self.handle_buf.get(start..end)
  }

  /// Borrowed view of one row.
  pub fn row(&self, index: usize) -> Option<CoprRowRef<'_>> {
    let handle = self.handle_at(index)?;
    let start = index.checked_mul(self.col_cnt)?;
    let col_li = self.value_li.get(start..start.checked_add(self.col_cnt)?)?;
    Some(CoprRowRef { handle, col_li })
  }

  /// Iterates every row in storage order.
  pub fn row_li_iter(&self) -> impl Iterator<Item = CoprRowRef<'_>> + '_ {
    (0..self.row_cnt()).filter_map(|index| self.row(index))
  }

  /// Appends one row from a borrowed handle and its column values.
  pub fn push_row(&mut self, handle: &[u8], col_li: impl IntoIterator<Item = CoprValue>) {
    if self.handle_off.is_empty() {
      self.handle_off.push(0);
    }
    let before = self.value_li.len();
    self.value_li.extend(col_li);
    if self.col_cnt == 0 {
      self.col_cnt = self.value_li.len() - before;
    }
    self.handle_buf.extend_from_slice(handle);
    self
      .handle_off
      .push(self.handle_buf.len().try_into().unwrap_or(u32::MAX));
  }

  /// Appends one owned row.
  #[inline]
  pub fn push_row_owned(&mut self, handle: Vec<u8>, col_li: Vec<CoprValue>) {
    self.push_row(&handle, col_li);
  }

  /// Appends every row of another batch.
  pub fn append(&mut self, batch: Self) {
    if batch.row_cnt() == 0 {
      if self.row_cnt() == 0 {
        self.col_cnt = batch.col_cnt;
      }
      return;
    }
    if self.handle_off.is_empty() {
      self.col_cnt = batch.col_cnt;
      self.handle_off.push(0);
    }
    let base = self.handle_buf.len();
    self.value_li.extend(batch.value_li);
    self.handle_buf.extend_from_slice(&batch.handle_buf);
    self.handle_off.extend(
      batch
        .handle_off
        .iter()
        .skip(1)
        .map(|offset| offset.saturating_add(base as u32)),
    );
  }

  /// Truncates the batch to the first `len` rows.
  pub fn truncate_rows(&mut self, len: usize) {
    if len >= self.row_cnt() {
      return;
    }
    let handle_end = usize::try_from(self.handle_off[len]).unwrap_or(self.handle_buf.len());
    self.handle_off.truncate(len + 1);
    self.handle_buf.truncate(handle_end);
    self.value_li.truncate(len.saturating_mul(self.col_cnt));
    if len == 0 {
      self.handle_off.clear();
    }
  }

  /// Drops the first `len` rows.
  pub fn drain_prefix_rows(&mut self, len: usize) {
    if len == 0 {
      return;
    }
    if len >= self.row_cnt() {
      self.value_li.clear();
      self.handle_buf.clear();
      self.handle_off.clear();
      return;
    }
    let handle_start = usize::try_from(self.handle_off[len]).unwrap_or(self.handle_buf.len());
    self.handle_buf.drain(..handle_start);
    self
      .value_li
      .drain(..len.saturating_mul(self.col_cnt).min(self.value_li.len()));
    let base = self.handle_off[len];
    self.handle_off.drain(..len);
    for offset in &mut self.handle_off {
      *offset = offset.saturating_sub(base);
    }
  }

  /// Retains the rows accepted by `keep`.
  pub fn retain_rows(&mut self, mut keep: impl FnMut(CoprRowRef<'_>) -> bool) {
    let mut value_li = Vec::new();
    let mut handle_buf = Vec::new();
    let mut handle_off = Vec::new();
    handle_off.push(0);
    for row in self.row_li_iter() {
      if keep(row.clone()) {
        value_li.extend_from_slice(row.col_li);
        handle_buf.extend_from_slice(row.handle);
        handle_off.push(handle_buf.len().try_into().unwrap_or(u32::MAX));
      }
    }
    self.value_li = value_li;
    self.handle_buf = handle_buf;
    self.handle_off = handle_off;
    if self.row_cnt() == 0 {
      self.handle_off.clear();
    }
  }

  /// Reverses the row order.
  pub fn reverse_rows(&mut self) {
    let row_cnt = self.row_cnt();
    if row_cnt < 2 {
      return;
    }
    let mut value_li = Vec::with_capacity(self.value_li.len());
    let mut handle_buf = Vec::with_capacity(self.handle_buf.len());
    let mut handle_off = Vec::with_capacity(self.handle_off.len());
    handle_off.push(0);
    for index in (0..row_cnt).rev() {
      let Some(row) = self.row(index) else {
        continue;
      };
      value_li.extend_from_slice(row.col_li);
      handle_buf.extend_from_slice(row.handle);
      handle_off.push(handle_buf.len().try_into().unwrap_or(u32::MAX));
    }
    self.value_li = value_li;
    self.handle_buf = handle_buf;
    self.handle_off = handle_off;
  }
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
    Self { size, max }
  }

  /// Current page size.
  #[inline]
  pub const fn size(self) -> u64 {
    self.size
  }

  /// Doubles the page size up to `max` after one continuation.
  #[inline]
  pub fn grow(&mut self) -> u64 {
    if self.size != 0 {
      self.size = self.size.saturating_mul(2).min(self.max);
    }
    self.size
  }
}

impl CoprValue {
  /// Interprets the value as an integer.
  pub fn as_i64(&self) -> Option<i64> {
    match self {
      Self::Int(value) => Some(*value),
      Self::Uint(value) => i64::try_from(*value).ok(),
      Self::Float(value) => Some(*value as i64),
      Self::Null | Self::Bytea(_) | Self::Text(_) | Self::Vector(_) | Self::Decimal(_) => None,
    }
  }

  /// Interprets the value as a float.
  pub fn as_f64(&self) -> Option<f64> {
    match self {
      Self::Int(value) => Some(*value as f64),
      Self::Uint(value) => Some(*value as f64),
      Self::Float(value) => Some(*value),
      Self::Null | Self::Bytea(_) | Self::Text(_) | Self::Vector(_) | Self::Decimal(_) => None,
    }
  }

  /// Whether the value is a boolean truth.
  pub fn is_true(&self) -> bool {
    match self {
      Self::Int(value) => *value != 0,
      Self::Uint(value) => *value != 0,
      Self::Float(value) => *value != 0.0,
      Self::Null | Self::Bytea(_) | Self::Text(_) | Self::Vector(_) | Self::Decimal(_) => false,
    }
  }
}

impl CoprRow {
  /// Builds a row from a handle and its columns.
  pub fn new(handle: Vec<u8>, col_li: Vec<CoprValue>) -> Self {
    Self { handle, col_li }
  }
}

impl CoprOpt {
  /// Default options with paging enabled, leader reads, and DAG type.
  #[inline]
  pub const fn new() -> Self {
    Self {
      is_cache_enabled: false,
      cache_if_match_version: 0,
      paging_size: DEFAULT_PAGING_SIZE,
      read_mode: ReadMode::Leader,
      busy_threshold_ms: 0,
      not_fill_cache: false,
      request_source: "external",
      req_type: REQ_TYPE_DAG,
    }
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
        .unwrap_or(tipb::EncodeType::TypeDefault),
    })
  }

  /// Builds a table scan plan.
  pub fn table_scan(table_id: i64, column_li: Vec<tipb::ColumnInfo>) -> Self {
    Self {
      root: ExecNode::TableScan {
        table_id,
        column_li,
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
      Self::TableScan { .. } => false,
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

/// Rebuilds one executor node from the wire encoding.
fn decode_executor(root: &mut Option<ExecNode>, executor: tipb::Executor) -> KvResult<ExecNode> {
  let take_child = |root: &mut Option<ExecNode>| -> KvResult<Box<ExecNode>> {
    root
      .take()
      .map(Box::new)
      .ok_or(KvError::Coprocessor("dag executor chain has no child"))
  };
  match executor.tp {
    value if value == ExecType::TypeTableScan as i32 => {
      let scan = executor
        .tbl_scan
        .ok_or(KvError::Coprocessor("dag table scan payload missing"))?;
      Ok(ExecNode::TableScan {
        table_id: scan.table_id,
        column_li: scan.column_li,
        range_li: scan.range_li,
      })
    }
    value if value == ExecType::TypeIndexScan as i32 => {
      let scan = executor
        .idx_scan
        .ok_or(KvError::Coprocessor("dag index scan payload missing"))?;
      Ok(ExecNode::IndexScan {
        table_id: scan.table_id,
        index_id: scan.index_id,
        column_li: scan.column_li,
        desc: scan.desc,
        unique: scan.unique,
        primary_col_id_li: scan.primary_column_id_li,
      })
    }
    value if value == ExecType::TypeSelection as i32 => {
      let exec = executor
        .selection
        .ok_or(KvError::Coprocessor("dag selection payload missing"))?;
      Ok(ExecNode::Selection {
        condition_li: exec.condition_li,
        child: take_child(root)?,
      })
    }
    value if value == ExecType::TypeProjection as i32 => {
      let exec = executor
        .projection
        .ok_or(KvError::Coprocessor("dag projection payload missing"))?;
      Ok(ExecNode::Projection {
        expr_li: exec.expr_li,
        child: take_child(root)?,
      })
    }
    value
      if value == ExecType::TypeAggregation as i32 || value == ExecType::TypeStreamAgg as i32 =>
    {
      let exec = executor
        .aggregation
        .ok_or(KvError::Coprocessor("dag aggregation payload missing"))?;
      Ok(ExecNode::Aggregation {
        group_by_li: exec.group_by_li,
        agg_func_li: exec.agg_func_li,
        streamed: exec.streamed,
        child: take_child(root)?,
      })
    }
    value if value == ExecType::TypeTopN as i32 => {
      let exec = executor
        .top_n
        .ok_or(KvError::Coprocessor("dag top-n payload missing"))?;
      Ok(ExecNode::TopN {
        order_by_li: exec.order_by_li,
        limit: exec.limit,
        partition_by_li: exec.partition_by_li,
        child: take_child(root)?,
      })
    }
    value if value == ExecType::TypeLimit as i32 => {
      let exec = executor
        .limit
        .ok_or(KvError::Coprocessor("dag limit payload missing"))?;
      Ok(ExecNode::Limit {
        limit: exec.limit,
        partition_by_li: exec.partition_by_li,
        child: take_child(root)?,
      })
    }
    _ => Err(KvError::Coprocessor("unsupported dag executor")),
  }
}

/// Appends the linear chain bottom-up: the scan first, the root last.
fn flatten_node(node: &ExecNode, out: &mut Vec<tipb::Executor>) {
  match node {
    ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => out.push(encode_node(node)),
    ExecNode::Selection { child, .. }
    | ExecNode::Projection { child, .. }
    | ExecNode::Aggregation { child, .. }
    | ExecNode::TopN { child, .. }
    | ExecNode::Limit { child, .. } => {
      flatten_node(child, out);
      out.push(encode_node(node));
    }
  }
}

/// Visits every node of a plan.
fn node_has(node: &ExecNode, pred: &impl Fn(&ExecNode) -> bool) -> bool {
  if pred(node) {
    return true;
  }
  match node {
    ExecNode::TableScan { .. } | ExecNode::IndexScan { .. } => false,
    ExecNode::Selection { child, .. }
    | ExecNode::Projection { child, .. }
    | ExecNode::Aggregation { child, .. }
    | ExecNode::TopN { child, .. }
    | ExecNode::Limit { child, .. } => node_has(child, pred),
  }
}

/// Encodes one executor node.
fn encode_node(node: &ExecNode) -> tipb::Executor {
  match node {
    ExecNode::TableScan {
      table_id,
      column_li,
      range_li,
    } => tipb::Executor {
      tp: ExecType::TypeTableScan as i32,
      tbl_scan: Some(Box::new(tipb::TableScan {
        table_id: *table_id,
        column_li: column_li.clone(),
        range_li: range_li.clone(),
        ..Default::default()
      })),
      ..Default::default()
    },
    ExecNode::IndexScan {
      table_id,
      index_id,
      column_li,
      desc,
      unique,
      primary_col_id_li,
    } => tipb::Executor {
      tp: ExecType::TypeIndexScan as i32,
      idx_scan: Some(Box::new(tipb::IndexScan {
        table_id: *table_id,
        index_id: *index_id,
        column_li: column_li.clone(),
        desc: *desc,
        unique: *unique,
        primary_column_id_li: primary_col_id_li.clone(),
      })),
      ..Default::default()
    },
    ExecNode::Selection { condition_li, .. } => tipb::Executor {
      tp: ExecType::TypeSelection as i32,
      selection: Some(Box::new(tipb::Selection {
        condition_li: condition_li.clone(),
        child: None,
        ..Default::default()
      })),
      ..Default::default()
    },
    ExecNode::Projection { expr_li, .. } => tipb::Executor {
      tp: ExecType::TypeProjection as i32,
      projection: Some(Box::new(tipb::Projection {
        expr_li: expr_li.clone(),
        child: None,
        ..Default::default()
      })),
      ..Default::default()
    },
    ExecNode::Aggregation {
      group_by_li,
      agg_func_li,
      streamed,
      ..
    } => tipb::Executor {
      tp: if *streamed {
        ExecType::TypeStreamAgg as i32
      } else {
        ExecType::TypeAggregation as i32
      },
      aggregation: Some(Box::new(tipb::Aggregation {
        group_by_li: group_by_li.clone(),
        agg_func_li: agg_func_li.clone(),
        streamed: *streamed,
        child: None,
        ..Default::default()
      })),
      ..Default::default()
    },
    ExecNode::TopN {
      order_by_li,
      limit,
      partition_by_li,
      ..
    } => tipb::Executor {
      tp: ExecType::TypeTopN as i32,
      top_n: Some(Box::new(tipb::TopN {
        order_by_li: order_by_li.clone(),
        limit: *limit,
        partition_by_li: partition_by_li.clone(),
        child: None,
      })),
      ..Default::default()
    },
    ExecNode::Limit {
      limit,
      partition_by_li,
      ..
    } => tipb::Executor {
      tp: ExecType::TypeLimit as i32,
      limit: Some(Box::new(tipb::Limit {
        limit: *limit,
        partition_by_li: partition_by_li.clone(),
        child: None,
      })),
      ..Default::default()
    },
  }
}
