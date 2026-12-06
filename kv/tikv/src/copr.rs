//! Unary coprocessor scheduling and `ExprIr` to TiPB compilation.
//!
//! The client never calls `BatchCoprocessor`: cached requests go to a single
//! region through the unary `Coprocessor` RPC, while uncached requests batch
//! same-store regions through `Request.task_li` (`StoreBatchTask`). Requests
//! containing `TopN` or partitioned `Limit` disable paging, because TiKV
//! silently passes rows through when `2 * n > paging_size`.

use core::mem::replace;
use std::{cell::RefCell, collections::BTreeMap, rc::Rc, time::Instant};

use anydb_base::{SqlDecimal, SqlType, TimeoutBudget};
use anydb_expr::{
  BinaryOp, EvalPolicy, ExprId, ExprIr, ExprNode, FuncId, SchemaHint, UnaryOp, is_tikv_pushable,
};
use anydb_flow::AdaptiveWindow;
use anydb_kv_proto::{
  coprocessor,
  tipb::{self, ExecType, ExprType, FieldType, ScalarFuncSig},
};
use anydb_tuple::{
  KeyDatum, MyTime, NANO_PER_MICRO, VectorFloat32Ref, decode_chunk_decimal, decode_numeric,
  encode_i64, encode_value_f64,
};
use hio::try_spawn_local_in;
use hipstr::LocalHipStr;
use prost::Message;

use crate::{
  backend::{CoprReq, CoprTask, KvClient, Route},
  error::{KvError, KvResult},
  sched::copr_class,
  txn::ReadMode,
  usage::RpcUsage,
};

/// TiKV request type of a DAG coprocessor call.
pub const REQ_TYPE_DAG: i64 = coprocessor::REQ_TYPE_DAG;
/// TiKV request type of an `ANALYZE` coprocessor call.
pub const REQ_TYPE_ANALYZE: i64 = coprocessor::REQ_TYPE_ANALYZE;
/// Default page size when the caller does not override it.
pub const DEFAULT_PAGING_SIZE: u64 = 64;
/// Upper bound of the adaptive paging ramp.
pub const MAX_PAGING_SIZE: u64 = 1024;
/// Maximum regions dispatched by one coprocessor round.
const COPR_CHUNK_REGION_CNT: usize = 256;
/// `IN_SELECT_STMT` DAG flag.
pub const FLAG_IN_SELECT_STMT: u64 = 1 << 5;
/// `TRUNCATE_AS_WARNING` DAG flag.
pub const FLAG_TRUNCATE_AS_WARNING: u64 = 1 << 1;
/// `DIVIDED_BY_ZERO_AS_WARNING` DAG flag.
pub const FLAG_DIVIDED_BY_ZERO_AS_WARNING: u64 = 1 << 8;
/// Default DAG flags of a pushed SELECT.
pub const DEFAULT_DAG_FLAG: u64 =
  FLAG_IN_SELECT_STMT | FLAG_TRUNCATE_AS_WARNING | FLAG_DIVIDED_BY_ZERO_AS_WARNING;
/// MySQL `FieldTypeTp::LongLong`.
const TP_LONG_LONG: i32 = 8;
/// MySQL `FieldTypeTp::Double`.
const TP_DOUBLE: i32 = 5;
/// MySQL `FieldTypeTp::Float`.
const TP_FLOAT: i32 = 4;
/// MySQL `FieldTypeTp::NewDecimal`.
const TP_NEW_DECIMAL: i32 = 246;
/// MySQL `FieldTypeTp::VarString`.
const TP_VAR_STRING: i32 = 253;
/// MySQL `FieldTypeTp::Blob`.
pub(crate) const TP_BLOB: i32 = 252;
/// MySQL `FieldTypeTp::TiDbVectorFloat32`.
const TP_VECTOR_FLOAT32: i32 = 225;
/// MySQL `FieldTypeTp::JSON` (TiDB binary JSON).
const TP_JSON: i32 = 245;
/// MySQL `FieldTypeTp::Timestamp`.
const TP_TIMESTAMP: i32 = 7;
/// MySQL `FieldTypeTp::Date`.
const TP_DATE: i32 = 10;
/// MySQL `FieldTypeTp::Duration` (also used for `Time`).
const TP_DURATION: i32 = 11;
/// MySQL `FieldTypeTp::DateTime`.
const TP_DATETIME: i32 = 12;
/// MySQL `UNSIGNED_FLAG`.
const UNSIGNED_FLAG: u32 = 1 << 5;
/// TiPB `UNSPECIFIED_LENGTH`: an unbounded field length or decimal scale.
const UNSPECIFIED_LEN: i32 = -1;
/// MySQL `Utf8Mb40900Bin` collation, compared as exact bytes without padding.
const COLLATE_UTF8MB4_0900_BIN: i32 = -309;
/// MySQL `Binary` collation.
const COLLATE_BINARY: i32 = 63;

/// Memo of inferred result types shared by one compilation.
type KindMemo = RefCell<Vec<Option<SqlType>>>;

/// Adaptive page-size ramp shared by every continuation of one range.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PagingRamp {
  /// Current page size, or zero when paging is disabled.
  size: u64,
  /// Inclusive upper bound.
  max: u64,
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
  Bytea(Vec<u8>),
  /// UTF-8 text.
  Text(String),
  /// `VectorFloat32` elements.
  Vector(Vec<f32>),
  /// Decoded `numeric` value.
  Decimal(SqlDecimal),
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

/// One row returned by the coprocessor.
#[derive(Debug, Clone, PartialEq)]
pub struct CoprRow {
  /// Row handle bytes.
  pub handle: Vec<u8>,
  /// Column values in projection order.
  pub col_li: Vec<CoprValue>,
}

impl CoprRow {
  /// Builds a row from a handle and its columns.
  pub fn new(handle: Vec<u8>, col_li: Vec<CoprValue>) -> Self {
    Self { handle, col_li }
  }
}

/// Result of one coprocessor execution.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct CoprBatch {
  /// Rows produced by the DAG.
  pub row_li: Vec<CoprRow>,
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

impl DagPlan {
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

/// Compiles one `ExprIr` subtree into a pushable TiPB expression.
pub fn compile_expr_ir(
  ir: &ExprIr<'_>,
  root: ExprId,
  schema: &SchemaHint<'_>,
  policy: EvalPolicy,
) -> KvResult<tipb::Expr> {
  if is_tikv_pushable(ir, root, schema, policy).is_local() {
    return Err(KvError::Coprocessor("expression must stay local"));
  }
  let memo = RefCell::new(vec![None; ir.node_li().len()]);
  compile_node(ir, root, schema, &memo)
}

/// Coarse result family used to pick a typed `ScalarFuncSig`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
  /// Signed integer.
  Int,
  /// Unsigned integer.
  Uint,
  /// Floating point.
  Real,
  /// Exact decimal.
  Decimal,
  /// Text or binary string.
  Str,
  /// Date or timestamp.
  Time,
  /// Interval or duration.
  Duration,
  /// JSON document.
  Json,
  /// `VectorFloat32`.
  Vector,
  /// Unknown or untyped.
  Unknown,
}

/// Widens two operand types like the pushdown classifier, so mixed operands
/// pick the same typed signature the optimizer assumed. Incompatible families
/// yield `None` instead of silently keeping the left operand.
pub fn wider_sql_type(left: SqlType, right: SqlType) -> Option<SqlType> {
  if left == right {
    return Some(left);
  }
  if left == SqlType::Unknown {
    return Some(right);
  }
  if right == SqlType::Unknown {
    return Some(left);
  }
  if is_float_type(left) || is_float_type(right) {
    let peers =
      (is_float_type(left) || numeric_peer(left)) && (is_float_type(right) || numeric_peer(right));
    return peers.then_some(SqlType::Float8);
  }
  if left == SqlType::Numeric || right == SqlType::Numeric {
    return (numeric_peer(left) && numeric_peer(right)).then_some(SqlType::Numeric);
  }
  if is_integer_type(left) && is_integer_type(right) {
    if is_unsigned_type(left) != is_unsigned_type(right) {
      return None;
    }
    return Some(if integer_rank(right) > integer_rank(left) {
      right
    } else {
      left
    });
  }
  if is_text_type(left) && is_text_type(right) {
    return Some(SqlType::Text);
  }
  None
}

/// Whether a type is an unsigned integer.
#[inline]
fn is_unsigned_type(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
      | SqlType::Uint8
      | SqlType::Uint128
      | SqlType::Oid
      | SqlType::Set64
      | SqlType::Xid
      | SqlType::Cid
  )
}

/// Whether a type is a character string.
#[inline]
fn is_text_type(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Char
      | SqlType::Name
      | SqlType::Clob
  )
}

/// Whether a type is binary floating point.
#[inline]
fn is_float_type(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Float4 | SqlType::Float8 | SqlType::BinaryFloat | SqlType::BinaryDouble
  )
}

/// Whether a type widens exactly into `numeric`.
#[inline]
fn numeric_peer(kind: SqlType) -> bool {
  kind == SqlType::Numeric || is_integer_type(kind)
}

/// Whether a type is an integer.
#[inline]
fn is_integer_type(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Int128
      | SqlType::Uint128
      | SqlType::Year
      | SqlType::Oid
      | SqlType::Set64
      | SqlType::Xid
      | SqlType::Cid
  )
}

/// Width rank of one integer type.
#[inline]
fn integer_rank(kind: SqlType) -> u8 {
  match kind {
    SqlType::Int1 | SqlType::Uint1 => 1,
    SqlType::Int2 | SqlType::Uint2 | SqlType::Year => 2,
    SqlType::Int4 | SqlType::Uint4 | SqlType::Oid | SqlType::Xid | SqlType::Cid => 4,
    SqlType::Int8 | SqlType::Uint8 | SqlType::Set64 => 8,
    _ => 16,
  }
}

/// Maps one SQL type onto its coarse signature family.
fn kind_of(kind: SqlType) -> Kind {
  match kind {
    SqlType::Bool
    | SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Int8
    | SqlType::Int128
    | SqlType::Year => Kind::Int,
    SqlType::Uint1
    | SqlType::Uint2
    | SqlType::Uint4
    | SqlType::Uint8
    | SqlType::Uint128
    | SqlType::Oid
    | SqlType::Set64
    | SqlType::Xid
    | SqlType::Cid => Kind::Uint,
    SqlType::Float4 | SqlType::Float8 | SqlType::BinaryFloat | SqlType::BinaryDouble => Kind::Real,
    SqlType::Numeric | SqlType::Money => Kind::Decimal,
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Char
    | SqlType::Name
    | SqlType::Bytea
    | SqlType::Uuid
    | SqlType::Clob
    | SqlType::Raw
    | SqlType::Blob => Kind::Str,
    SqlType::Date | SqlType::Time | SqlType::Timestamp | SqlType::TimestampTz => Kind::Time,
    SqlType::Interval => Kind::Duration,
    SqlType::Json | SqlType::Jsonb => Kind::Json,
    SqlType::Vector => Kind::Vector,
    _ => Kind::Unknown,
  }
}

/// Resolves a `Unknown` type to the family TiKV's `*Int` signatures expect.
#[inline]
fn resolve_null_kind(kind: SqlType) -> SqlType {
  if kind == SqlType::Unknown {
    SqlType::Int8
  } else {
    kind
  }
}

/// Coarse family that a value actually carries on the TiDB wire.
///
/// `Unknown` encodes `TP_VAR_STRING` (`Bytes`), `Time`/`Interval` encode
/// `TP_DURATION`, and date/timestamp types encode `TP_TIMESTAMP`/`TP_DATE`.
#[inline]
fn wire_kind(kind: SqlType) -> Kind {
  match kind {
    SqlType::Unknown => Kind::Str,
    SqlType::Time | SqlType::Interval => Kind::Duration,
    SqlType::Date | SqlType::Timestamp | SqlType::TimestampTz => Kind::Time,
    _ => kind_of(kind),
  }
}

/// Whether TiKV needs an explicit `Cast*As*` between the two families.
///
/// Signed and unsigned integers share `EvalType::Int` and are normalized by
/// TiKV's `map_int_sig`, so they never need a cast.
fn needs_cast(from: SqlType, target: SqlType) -> bool {
  let from = wire_kind(from);
  let target = wire_kind(target);
  if from == target {
    return false;
  }
  !matches!(
    (from, target),
    (Kind::Int | Kind::Uint, Kind::Int | Kind::Uint)
  )
}

/// Wraps one already compiled child in a cast when its wire family differs.
fn coerce_compiled(
  ir: &ExprIr<'_>,
  id: ExprId,
  schema: &SchemaHint<'_>,
  target: SqlType,
  child: tipb::Expr,
  memo: &KindMemo,
) -> KvResult<tipb::Expr> {
  let from = resolve_null_kind(infer_kind(ir, id, schema, memo));
  if needs_cast(from, target) {
    Ok(scalar(
      cast_sig(wire_kind(from), wire_kind(target)),
      target,
      vec![child],
    ))
  } else {
    Ok(child)
  }
}

/// Representative SQL type of one coarse wire family.
fn family_type(kind: Kind) -> SqlType {
  match kind {
    Kind::Int | Kind::Uint => SqlType::Int8,
    Kind::Real => SqlType::Float8,
    Kind::Decimal => SqlType::Numeric,
    Kind::Str => SqlType::Text,
    Kind::Time => SqlType::Timestamp,
    Kind::Duration => SqlType::Interval,
    Kind::Json => SqlType::Jsonb,
    Kind::Vector => SqlType::Vector,
    Kind::Unknown => SqlType::Int8,
  }
}

/// Compiles one child and coerces it to the target wire family.
///
/// A `NULL` literal is emitted with the target family's `FieldType` so a TiKV
/// signature validator such as `Eqreal` or `CaseWhenInt` accepts it.
fn coerce_expr_to(
  ir: &ExprIr<'_>,
  id: ExprId,
  schema: &SchemaHint<'_>,
  target: SqlType,
  memo: &KindMemo,
) -> KvResult<tipb::Expr> {
  let target = resolve_null_kind(target);
  if matches!(ir.node(id), Some(ExprNode::Null)) {
    return Ok(null_expr(target));
  }
  let child = compile_node(ir, id, schema, memo)?;
  coerce_compiled(ir, id, schema, target, child, memo)
}

/// Infers the result type of one IR node.
fn infer_kind(ir: &ExprIr<'_>, id: ExprId, schema: &SchemaHint<'_>, memo: &KindMemo) -> SqlType {
  if let Some(kind) = memo.borrow().get(id.index()).copied().flatten() {
    return kind;
  }
  let Some(node) = ir.node(id) else {
    return SqlType::Unknown;
  };
  let kind = match node {
    ExprNode::Null => SqlType::Unknown,
    ExprNode::Bool(_) => SqlType::Bool,
    ExprNode::Int1(_) => SqlType::Int1,
    ExprNode::Int2(_) => SqlType::Int2,
    ExprNode::Int4(_) => SqlType::Int4,
    ExprNode::Int8(_) | ExprNode::Int128(_) => SqlType::Int8,
    ExprNode::Uint1(_) => SqlType::Uint1,
    ExprNode::Uint2(_) => SqlType::Uint2,
    ExprNode::Uint4(_) => SqlType::Uint4,
    ExprNode::Uint8(_) | ExprNode::Uint128(_) => SqlType::Uint8,
    ExprNode::Float4(_) => SqlType::Float4,
    ExprNode::Float8(_) => SqlType::Float8,
    ExprNode::Text(_) => SqlType::Text,
    ExprNode::Bytea(_) => SqlType::Bytea,
    ExprNode::Uuid(_) => SqlType::Uuid,
    ExprNode::Column(slot) => schema
      .column(*slot)
      .map_or(SqlType::Unknown, |hint| hint.kind),
    ExprNode::Param(slot) => schema
      .param(*slot)
      .map_or(SqlType::Unknown, |hint| hint.kind),
    ExprNode::Unary { op, arg } => match op {
      UnaryOp::IsNull
      | UnaryOp::IsNotNull
      | UnaryOp::IsTrue
      | UnaryOp::IsFalse
      | UnaryOp::IsUnknown => SqlType::Bool,
      UnaryOp::Neg | UnaryOp::Abs => infer_kind(ir, *arg, schema, memo),
      UnaryOp::Not => SqlType::Int8,
      UnaryOp::BitNot => infer_kind(ir, *arg, schema, memo),
    },
    ExprNode::Binary { op, left, right } => {
      if op.is_predicate() {
        SqlType::Bool
      } else if matches!(op, BinaryOp::Concat) {
        SqlType::Text
      } else {
        wider_sql_type(
          infer_kind(ir, *left, schema, memo),
          infer_kind(ir, *right, schema, memo),
        )
        .unwrap_or(SqlType::Unknown)
      }
    }
    ExprNode::And(..) | ExprNode::Or(..) | ExprNode::Not(..) | ExprNode::IsDistinct { .. } => {
      SqlType::Bool
    }
    ExprNode::Case { when_li, default } => {
      let mut kind = infer_kind(ir, *default, schema, memo);
      if let Some(arg_li) = ir.arg_slice(when_li.clone()) {
        for pair in arg_li.as_chunks::<2>().0 {
          kind =
            wider_sql_type(kind, infer_kind(ir, pair[1], schema, memo)).unwrap_or(SqlType::Unknown);
        }
      }
      kind
    }
    ExprNode::Coalesce(range) => ir
      .arg_slice(range.clone())
      .map_or(SqlType::Unknown, |arg_li| {
        arg_li.iter().fold(SqlType::Unknown, |kind, arg| {
          wider_sql_type(kind, infer_kind(ir, *arg, schema, memo)).unwrap_or(SqlType::Unknown)
        })
      }),
    ExprNode::NullIf(left, _) => infer_kind(ir, *left, schema, memo),
    ExprNode::Cast { to, .. } => *to,
    ExprNode::FuncCall { id: func, arg_li } => {
      let arg_slice = ir.arg_slice(arg_li.clone());
      // `mod(a, b)` resolves both operands to one result type, so its signature
      // must follow the wider type rather than the first argument.
      let arg_kind = if *func == FuncId::Mod {
        arg_slice.map_or(SqlType::Unknown, |arg_li| {
          arg_li.iter().fold(SqlType::Unknown, |kind, arg| {
            wider_sql_type(kind, infer_kind(ir, *arg, schema, memo)).unwrap_or(SqlType::Unknown)
          })
        })
      } else {
        arg_slice
          .and_then(|arg_li| arg_li.first().copied())
          .map_or(SqlType::Unknown, |first| {
            infer_kind(ir, first, schema, memo)
          })
      };
      func_ret_kind(*func, arg_kind)
    }
  };
  if let Some(slot) = memo.borrow_mut().get_mut(id.index()) {
    *slot = Some(kind);
  }
  kind
}

/// Result type of one built-in function.
fn func_ret_kind(func: FuncId, arg_kind: SqlType) -> SqlType {
  // Only built-ins the pushdown classifier can emit need a special case here.
  match func {
    FuncId::Abs | FuncId::Mod => arg_kind,
    FuncId::Ceil | FuncId::Ceiling | FuncId::Floor | FuncId::Round => SqlType::Float8,
    FuncId::BitLength => SqlType::Int4,
    FuncId::Like => SqlType::Bool,
    FuncId::VecL1Distance
    | FuncId::VecL2Distance
    | FuncId::VecCosineDistance
    | FuncId::VecNegativeInnerProduct
    | FuncId::VecL2Norm => SqlType::Float8,
    _ => func.signature().ret,
  }
}

/// Recursively compiles one node with its inferred result type.
fn compile_node(
  ir: &ExprIr<'_>,
  id: ExprId,
  schema: &SchemaHint<'_>,
  memo: &KindMemo,
) -> KvResult<tipb::Expr> {
  let node = ir
    .node(id)
    .ok_or(KvError::Coprocessor("expression index out of range"))?;
  let kind = infer_kind(ir, id, schema, memo);
  match node {
    ExprNode::Null => Ok(literal(ExprType::Null, Vec::new(), SqlType::Unknown)),
    ExprNode::Bool(value) => Ok(literal(
      ExprType::Int64,
      encode_i64(i64::from(*value)).to_vec(),
      SqlType::Bool,
    )),
    ExprNode::Int1(value) => Ok(int_literal(i64::from(*value))),
    ExprNode::Int2(value) => Ok(int_literal(i64::from(*value))),
    ExprNode::Int4(value) => Ok(int_literal(i64::from(*value))),
    ExprNode::Int8(value) => Ok(int_literal(*value)),
    ExprNode::Uint1(value) => Ok(uint_literal(u64::from(*value))),
    ExprNode::Uint2(value) => Ok(uint_literal(u64::from(*value))),
    ExprNode::Uint4(value) => Ok(uint_literal(u64::from(*value))),
    ExprNode::Uint8(value) => Ok(uint_literal(*value)),
    ExprNode::Float4(value) => Ok(float_literal(f64::from(*value))),
    ExprNode::Float8(value) => Ok(float_literal(*value)),
    ExprNode::Text(value) => Ok(text_literal(value)),
    ExprNode::Bytea(value) => Ok(literal(ExprType::Bytes, value.to_vec(), SqlType::Bytea)),
    ExprNode::Uuid(value) => Ok(literal(ExprType::Bytes, value.to_vec(), SqlType::Uuid)),
    ExprNode::Column(slot) => Ok(column_ref(*slot, kind)),
    ExprNode::Unary { op, arg } => {
      let arg_type = infer_kind(ir, *arg, schema, memo);
      let family = wire_kind(arg_type);
      let expr = match op {
        UnaryOp::Neg | UnaryOp::Abs => {
          let target = resolve_null_kind(arg_type);
          let child = coerce_expr_to(ir, *arg, schema, target, memo)?;
          let sig = if *op == UnaryOp::Neg {
            unary_neg_sig(wire_kind(target))
          } else {
            abs_sig(wire_kind(target))
          };
          scalar(sig, target, vec![child])
        }
        UnaryOp::Not => {
          let child = coerce_expr_to(ir, *arg, schema, SqlType::Int8, memo)?;
          scalar(ScalarFuncSig::UnaryNotInt, SqlType::Int8, vec![child])
        }
        UnaryOp::BitNot => {
          // Only a full unsigned 64-bit complement matches the local kernel;
          // the result keeps that unsigned width instead of widening to a
          // signed int64.
          let target = resolve_null_kind(arg_type);
          let child = coerce_expr_to(ir, *arg, schema, target, memo)?;
          scalar(ScalarFuncSig::BitNegSig, target, vec![child])
        }
        UnaryOp::IsNull | UnaryOp::IsNotNull | UnaryOp::IsUnknown => {
          let target = family_type(wire_kind(resolve_null_kind(arg_type)));
          let child = coerce_expr_to(ir, *arg, schema, target, memo)?;
          let inner = scalar(is_null_sig(wire_kind(target)), SqlType::Bool, vec![child]);
          if *op == UnaryOp::IsNotNull {
            scalar(ScalarFuncSig::UnaryNotInt, SqlType::Int8, vec![inner])
          } else {
            inner
          }
        }
        UnaryOp::IsTrue | UnaryOp::IsFalse => {
          let sig = if *op == UnaryOp::IsTrue {
            is_true_sig(family)
          } else {
            is_false_sig(family)
          };
          let target = match sig {
            ScalarFuncSig::IntIsTrue | ScalarFuncSig::IntIsFalse => SqlType::Int8,
            _ => family_type(family),
          };
          let child = coerce_expr_to(ir, *arg, schema, target, memo)?;
          scalar(sig, SqlType::Bool, vec![child])
        }
      };
      Ok(expr)
    }
    ExprNode::Binary { op, left, right } => {
      let operand_type = match op {
        // String concatenation and pattern matching are textual even when one
        // operand is numeric; coercing to the left operand would emit e.g.
        // `Concat(int, str)` and change the result.
        BinaryOp::Concat | BinaryOp::Like | BinaryOp::LikeInsensitive => SqlType::Text,
        _ => resolve_null_kind(
          wider_sql_type(
            infer_kind(ir, *left, schema, memo),
            infer_kind(ir, *right, schema, memo),
          )
          .ok_or(KvError::Coprocessor(
            "binary operand types are incompatible",
          ))?,
        ),
      };
      let left_expr = coerce_expr_to(ir, *left, schema, operand_type, memo)?;
      let right_expr = coerce_expr_to(ir, *right, schema, operand_type, memo)?;
      let sig = binary_sig(*op, wire_kind(operand_type))?;
      let mut child_li = vec![left_expr, right_expr];
      if matches!(op, BinaryOp::Like | BinaryOp::LikeInsensitive) {
        // `impl_like.rs` takes `(target, pattern, escape: &i64)`.
        child_li.push(int_literal(i64::from(b'\\')));
      }
      Ok(scalar(sig, kind, child_li))
    }
    ExprNode::And(left, right) => Ok(scalar(
      ScalarFuncSig::LogicalAnd,
      SqlType::Bool,
      vec![
        coerce_expr_to(ir, *left, schema, SqlType::Int8, memo)?,
        coerce_expr_to(ir, *right, schema, SqlType::Int8, memo)?,
      ],
    )),
    ExprNode::Or(left, right) => Ok(scalar(
      ScalarFuncSig::LogicalOr,
      SqlType::Bool,
      vec![
        coerce_expr_to(ir, *left, schema, SqlType::Int8, memo)?,
        coerce_expr_to(ir, *right, schema, SqlType::Int8, memo)?,
      ],
    )),
    ExprNode::Not(arg) => Ok(scalar(
      ScalarFuncSig::UnaryNotInt,
      SqlType::Int8,
      vec![coerce_expr_to(ir, *arg, schema, SqlType::Int8, memo)?],
    )),
    ExprNode::IsDistinct {
      left,
      right,
      negated,
    } => {
      let operand_type = resolve_null_kind(
        wider_sql_type(
          infer_kind(ir, *left, schema, memo),
          infer_kind(ir, *right, schema, memo),
        )
        .ok_or(KvError::Coprocessor("operand types are incompatible"))?,
      );
      let left_expr = coerce_expr_to(ir, *left, schema, operand_type, memo)?;
      let right_expr = coerce_expr_to(ir, *right, schema, operand_type, memo)?;
      let eq = scalar(
        null_eq_sig(wire_kind(operand_type)),
        SqlType::Bool,
        vec![left_expr, right_expr],
      );
      // `null_eq_sig` returns 1 for equal, so `IS DISTINCT FROM` negates it
      // while `IS NOT DISTINCT FROM` keeps it.
      Ok(if *negated {
        eq
      } else {
        scalar(ScalarFuncSig::UnaryNotInt, SqlType::Int8, vec![eq])
      })
    }
    ExprNode::Case { when_li, default } => {
      let pair_li = ir
        .arg_slice(when_li.clone())
        .ok_or(KvError::Coprocessor("case argument range is invalid"))?;
      let (pair_li, rest) = pair_li.as_chunks::<2>();
      if !rest.is_empty() {
        return Err(KvError::Coprocessor("case argument range is invalid"));
      }
      let mut case_kind = infer_kind(ir, *default, schema, memo);
      for pair in pair_li {
        case_kind = wider_sql_type(case_kind, infer_kind(ir, pair[1], schema, memo))
          .ok_or(KvError::Coprocessor("case branch types are incompatible"))?;
      }
      let case_kind = resolve_null_kind(case_kind);
      let mut child_li = Vec::with_capacity(pair_li.len() * 2 + 1);
      for pair in pair_li {
        child_li.push(coerce_expr_to(ir, pair[0], schema, SqlType::Int8, memo)?);
        child_li.push(coerce_expr_to(ir, pair[1], schema, case_kind, memo)?);
      }
      child_li.push(coerce_expr_to(ir, *default, schema, case_kind, memo)?);
      Ok(scalar(
        case_when_sig(wire_kind(case_kind)),
        case_kind,
        child_li,
      ))
    }
    ExprNode::Coalesce(arg_li) => {
      let arg_li = ir
        .arg_slice(arg_li.clone())
        .ok_or(KvError::Coprocessor("coalesce argument range is invalid"))?;
      let mut coalesce_kind = SqlType::Unknown;
      for arg in arg_li {
        coalesce_kind = wider_sql_type(coalesce_kind, infer_kind(ir, *arg, schema, memo)).ok_or(
          KvError::Coprocessor("coalesce branch types are incompatible"),
        )?;
      }
      let coalesce_kind = resolve_null_kind(coalesce_kind);
      let child_li = arg_li
        .iter()
        .map(|child| coerce_expr_to(ir, *child, schema, coalesce_kind, memo))
        .collect::<KvResult<Vec<_>>>()?;
      Ok(scalar(
        coalesce_sig(wire_kind(coalesce_kind)),
        coalesce_kind,
        child_li,
      ))
    }
    ExprNode::NullIf(left, right) => {
      let left_kind = resolve_null_kind(infer_kind(ir, *left, schema, memo));
      let cmp_kind = resolve_null_kind(
        wider_sql_type(
          infer_kind(ir, *left, schema, memo),
          infer_kind(ir, *right, schema, memo),
        )
        .ok_or(KvError::Coprocessor(
          "nullif operand types are incompatible",
        ))?,
      );
      let left_cmp = coerce_expr_to(ir, *left, schema, cmp_kind, memo)?;
      let right_cmp = coerce_expr_to(ir, *right, schema, cmp_kind, memo)?;
      let eq = scalar(
        null_eq_sig(wire_kind(cmp_kind)),
        SqlType::Bool,
        vec![left_cmp, right_cmp],
      );
      let left_expr = coerce_expr_to(ir, *left, schema, left_kind, memo)?;
      Ok(scalar(
        case_when_sig(wire_kind(left_kind)),
        left_kind,
        vec![eq, null_expr(left_kind), left_expr],
      ))
    }
    ExprNode::Cast { arg, to } => {
      let child = compile_node(ir, *arg, schema, memo)?;
      let from = wire_kind(infer_kind(ir, *arg, schema, memo));
      Ok(scalar(cast_sig(from, wire_kind(*to)), *to, vec![child]))
    }
    ExprNode::FuncCall { id: func, arg_li } => {
      let arg_id_li = ir
        .arg_slice(arg_li.clone())
        .ok_or(KvError::Coprocessor("function argument range is invalid"))?;
      let arg_expr_li = arg_id_li
        .iter()
        .map(|arg| compile_node(ir, *arg, schema, memo))
        .collect::<KvResult<Vec<_>>>()?;
      func_expr(*func, wire_kind(kind), kind, arg_expr_li)
    }
    ExprNode::Int128(_) | ExprNode::Uint128(_) | ExprNode::Param(_) => {
      Err(KvError::Coprocessor("expression cannot be pushed to tikv"))
    }
  }
}

/// Maps one binary operator to its typed TiPB scalar signature.
fn binary_sig(op: BinaryOp, kind: Kind) -> KvResult<ScalarFuncSig> {
  Ok(match op {
    BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Mod => {
      arith_sig(op, kind)?
    }
    BinaryOp::BitAnd => ScalarFuncSig::BitAndSig,
    BinaryOp::BitOr => ScalarFuncSig::BitOrSig,
    BinaryOp::BitXor => ScalarFuncSig::BitXorSig,
    BinaryOp::Shl => ScalarFuncSig::LeftShift,
    BinaryOp::Shr => ScalarFuncSig::RightShift,
    BinaryOp::Concat => ScalarFuncSig::Concat,
    BinaryOp::Eq => cmp_sig(kind, CmpOp::Eq),
    BinaryOp::Ne => cmp_sig(kind, CmpOp::Ne),
    BinaryOp::Lt => cmp_sig(kind, CmpOp::Lt),
    BinaryOp::Le => cmp_sig(kind, CmpOp::Le),
    BinaryOp::Gt => cmp_sig(kind, CmpOp::Gt),
    BinaryOp::Ge => cmp_sig(kind, CmpOp::Ge),
    BinaryOp::Like => ScalarFuncSig::LikeSig,
    // TiKV 9 implements no case-insensitive `LikeSig`, and `SIMILAR TO` and
    // regex predicates have no coprocessor signature at all.
    BinaryOp::LikeInsensitive
    | BinaryOp::SimilarTo
    | BinaryOp::RegexMatch
    | BinaryOp::RegexMatchInsensitive => {
      return Err(KvError::Coprocessor("regex pushdown is unsupported"));
    }
  })
}

/// Arithmetic signature of one operator family.
fn arith_sig(op: BinaryOp, kind: Kind) -> KvResult<ScalarFuncSig> {
  Ok(match (op, kind) {
    (BinaryOp::Add, Kind::Int | Kind::Uint) => ScalarFuncSig::PlusInt,
    (BinaryOp::Add, Kind::Real) => ScalarFuncSig::PlusReal,
    (BinaryOp::Add, Kind::Decimal) => ScalarFuncSig::PlusDecimal,
    (BinaryOp::Sub, Kind::Int | Kind::Uint) => ScalarFuncSig::MinusInt,
    (BinaryOp::Sub, Kind::Real) => ScalarFuncSig::MinusReal,
    (BinaryOp::Sub, Kind::Decimal) => ScalarFuncSig::MinusDecimal,
    (BinaryOp::Mul, Kind::Int | Kind::Uint) => ScalarFuncSig::MultiplyInt,
    (BinaryOp::Mul, Kind::Real) => ScalarFuncSig::MultiplyReal,
    (BinaryOp::Mul, Kind::Decimal) => ScalarFuncSig::MultiplyDecimal,
    (BinaryOp::Div, Kind::Int | Kind::Uint) => ScalarFuncSig::IntDivideInt,
    (BinaryOp::Div, Kind::Real) => ScalarFuncSig::DivideReal,
    (BinaryOp::Div, Kind::Decimal) => ScalarFuncSig::DivideDecimal,
    (BinaryOp::Mod, Kind::Int | Kind::Uint) => ScalarFuncSig::ModInt,
    (BinaryOp::Mod, Kind::Real) => ScalarFuncSig::ModReal,
    (BinaryOp::Mod, Kind::Decimal) => ScalarFuncSig::ModDecimal,
    _ => return Err(KvError::Coprocessor("unsupported arithmetic operator")),
  })
}

/// Comparison operator family.
#[derive(Clone, Copy)]
enum CmpOp {
  /// Equality.
  Eq,
  /// Inequality.
  Ne,
  /// Less than.
  Lt,
  /// Less than or equal.
  Le,
  /// Greater than.
  Gt,
  /// Greater than or equal.
  Ge,
}

/// Typed comparison signature.
fn cmp_sig(kind: Kind, op: CmpOp) -> ScalarFuncSig {
  match (kind, op) {
    (Kind::Int | Kind::Uint, CmpOp::Eq) => ScalarFuncSig::Eqint,
    (Kind::Int | Kind::Uint, CmpOp::Ne) => ScalarFuncSig::Neint,
    (Kind::Int | Kind::Uint, CmpOp::Lt) => ScalarFuncSig::Ltint,
    (Kind::Int | Kind::Uint, CmpOp::Le) => ScalarFuncSig::Leint,
    (Kind::Int | Kind::Uint, CmpOp::Gt) => ScalarFuncSig::Gtint,
    (Kind::Int | Kind::Uint, CmpOp::Ge) => ScalarFuncSig::Geint,
    (Kind::Real, CmpOp::Eq) => ScalarFuncSig::Eqreal,
    (Kind::Real, CmpOp::Ne) => ScalarFuncSig::Nereal,
    (Kind::Real, CmpOp::Lt) => ScalarFuncSig::Ltreal,
    (Kind::Real, CmpOp::Le) => ScalarFuncSig::Lereal,
    (Kind::Real, CmpOp::Gt) => ScalarFuncSig::Gtreal,
    (Kind::Real, CmpOp::Ge) => ScalarFuncSig::Gereal,
    (Kind::Decimal, CmpOp::Eq) => ScalarFuncSig::Eqdecimal,
    (Kind::Decimal, CmpOp::Ne) => ScalarFuncSig::Nedecimal,
    (Kind::Decimal, CmpOp::Lt) => ScalarFuncSig::Ltdecimal,
    (Kind::Decimal, CmpOp::Le) => ScalarFuncSig::Ledecimal,
    (Kind::Decimal, CmpOp::Gt) => ScalarFuncSig::Gtdecimal,
    (Kind::Decimal, CmpOp::Ge) => ScalarFuncSig::Gedecimal,
    (Kind::Str, CmpOp::Eq) => ScalarFuncSig::Eqstring,
    (Kind::Str, CmpOp::Ne) => ScalarFuncSig::Nestring,
    (Kind::Str, CmpOp::Lt) => ScalarFuncSig::Ltstring,
    (Kind::Str, CmpOp::Le) => ScalarFuncSig::Lestring,
    (Kind::Str, CmpOp::Gt) => ScalarFuncSig::Gtstring,
    (Kind::Str, CmpOp::Ge) => ScalarFuncSig::Gestring,
    (Kind::Time, CmpOp::Eq) => ScalarFuncSig::Eqtime,
    (Kind::Time, CmpOp::Ne) => ScalarFuncSig::Netime,
    (Kind::Time, CmpOp::Lt) => ScalarFuncSig::Lttime,
    (Kind::Time, CmpOp::Le) => ScalarFuncSig::Letime,
    (Kind::Time, CmpOp::Gt) => ScalarFuncSig::Gttime,
    (Kind::Time, CmpOp::Ge) => ScalarFuncSig::Getime,
    (Kind::Duration, CmpOp::Eq) => ScalarFuncSig::Eqduration,
    (Kind::Duration, CmpOp::Ne) => ScalarFuncSig::Neduration,
    (Kind::Duration, CmpOp::Lt) => ScalarFuncSig::Ltduration,
    (Kind::Duration, CmpOp::Le) => ScalarFuncSig::Leduration,
    (Kind::Duration, CmpOp::Gt) => ScalarFuncSig::Gtduration,
    (Kind::Duration, CmpOp::Ge) => ScalarFuncSig::Geduration,
    (Kind::Json, CmpOp::Eq) => ScalarFuncSig::Eqjson,
    (Kind::Json, CmpOp::Ne) => ScalarFuncSig::Nejson,
    (Kind::Json, CmpOp::Lt) => ScalarFuncSig::Ltjson,
    (Kind::Json, CmpOp::Le) => ScalarFuncSig::Lejson,
    (Kind::Json, CmpOp::Gt) => ScalarFuncSig::Gtjson,
    (Kind::Json, CmpOp::Ge) => ScalarFuncSig::Gejson,
    (Kind::Vector, CmpOp::Eq) => ScalarFuncSig::EqvectorFloat32,
    (Kind::Vector, CmpOp::Ne) => ScalarFuncSig::NevectorFloat32,
    (Kind::Vector, CmpOp::Lt) => ScalarFuncSig::LtvectorFloat32,
    (Kind::Vector, CmpOp::Le) => ScalarFuncSig::LevectorFloat32,
    (Kind::Vector, CmpOp::Gt) => ScalarFuncSig::GtvectorFloat32,
    (Kind::Vector, CmpOp::Ge) => ScalarFuncSig::GevectorFloat32,
    _ => ScalarFuncSig::Eqint,
  }
}

/// `NULL`-safe equality signature.
fn null_eq_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::NullEqreal,
    Kind::Decimal => ScalarFuncSig::NullEqdecimal,
    Kind::Str => ScalarFuncSig::NullEqstring,
    Kind::Time => ScalarFuncSig::NullEqtime,
    Kind::Duration => ScalarFuncSig::NullEqduration,
    Kind::Json => ScalarFuncSig::NullEqjson,
    Kind::Vector => ScalarFuncSig::NullEqvectorFloat32,
    _ => ScalarFuncSig::NullEqint,
  }
}

/// Unary negation signature.
fn unary_neg_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::UnaryMinusReal,
    Kind::Decimal => ScalarFuncSig::UnaryMinusDecimal,
    _ => ScalarFuncSig::UnaryMinusInt,
  }
}

/// Absolute value signature.
fn abs_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Uint => ScalarFuncSig::AbsUint,
    Kind::Real => ScalarFuncSig::AbsReal,
    Kind::Decimal => ScalarFuncSig::AbsDecimal,
    _ => ScalarFuncSig::AbsInt,
  }
}

/// `IS NULL` signature.
fn is_null_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::RealIsNull,
    Kind::Decimal => ScalarFuncSig::DecimalIsNull,
    Kind::Str => ScalarFuncSig::StringIsNull,
    Kind::Time => ScalarFuncSig::TimeIsNull,
    Kind::Duration => ScalarFuncSig::DurationIsNull,
    Kind::Json => ScalarFuncSig::JsonIsNull,
    Kind::Vector => ScalarFuncSig::VectorFloat32IsNull,
    _ => ScalarFuncSig::IntIsNull,
  }
}

/// `IS TRUE` signature.
fn is_true_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::RealIsTrue,
    Kind::Decimal => ScalarFuncSig::DecimalIsTrue,
    _ => ScalarFuncSig::IntIsTrue,
  }
}

/// `IS FALSE` signature.
fn is_false_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::RealIsFalse,
    Kind::Decimal => ScalarFuncSig::DecimalIsFalse,
    _ => ScalarFuncSig::IntIsFalse,
  }
}

/// `COALESCE` signature.
fn coalesce_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::CoalesceReal,
    Kind::Decimal => ScalarFuncSig::CoalesceDecimal,
    Kind::Str => ScalarFuncSig::CoalesceString,
    Kind::Time => ScalarFuncSig::CoalesceTime,
    Kind::Duration => ScalarFuncSig::CoalesceDuration,
    Kind::Json => ScalarFuncSig::CoalesceJson,
    Kind::Vector => ScalarFuncSig::CoalesceVectorFloat32,
    _ => ScalarFuncSig::CoalesceInt,
  }
}

/// `CASE WHEN` signature.
fn case_when_sig(kind: Kind) -> ScalarFuncSig {
  match kind {
    Kind::Real => ScalarFuncSig::CaseWhenReal,
    Kind::Decimal => ScalarFuncSig::CaseWhenDecimal,
    Kind::Str => ScalarFuncSig::CaseWhenString,
    Kind::Time => ScalarFuncSig::CaseWhenTime,
    Kind::Duration => ScalarFuncSig::CaseWhenDuration,
    Kind::Json => ScalarFuncSig::CaseWhenJson,
    Kind::Vector => ScalarFuncSig::CaseWhenVectorFloat32,
    _ => ScalarFuncSig::CaseWhenInt,
  }
}

/// Cast signature from one family to another.
fn cast_sig(from: Kind, to: Kind) -> ScalarFuncSig {
  match (from, to) {
    (Kind::Int | Kind::Uint, Kind::Int | Kind::Uint) => ScalarFuncSig::CastIntAsInt,
    (Kind::Int | Kind::Uint, Kind::Real) => ScalarFuncSig::CastIntAsReal,
    (Kind::Int | Kind::Uint, Kind::Str) => ScalarFuncSig::CastIntAsString,
    (Kind::Int | Kind::Uint, Kind::Decimal) => ScalarFuncSig::CastIntAsDecimal,
    (Kind::Int | Kind::Uint, Kind::Time) => ScalarFuncSig::CastIntAsTime,
    (Kind::Int | Kind::Uint, Kind::Duration) => ScalarFuncSig::CastIntAsDuration,
    (Kind::Int | Kind::Uint, Kind::Json) => ScalarFuncSig::CastIntAsJson,
    (Kind::Real, Kind::Int | Kind::Uint) => ScalarFuncSig::CastRealAsInt,
    (Kind::Real, Kind::Real) => ScalarFuncSig::CastRealAsReal,
    (Kind::Real, Kind::Str) => ScalarFuncSig::CastRealAsString,
    (Kind::Real, Kind::Decimal) => ScalarFuncSig::CastRealAsDecimal,
    (Kind::Real, Kind::Time) => ScalarFuncSig::CastRealAsTime,
    (Kind::Real, Kind::Duration) => ScalarFuncSig::CastRealAsDuration,
    (Kind::Real, Kind::Json) => ScalarFuncSig::CastRealAsJson,
    (Kind::Decimal, Kind::Int | Kind::Uint) => ScalarFuncSig::CastDecimalAsInt,
    (Kind::Decimal, Kind::Real) => ScalarFuncSig::CastDecimalAsReal,
    (Kind::Decimal, Kind::Str) => ScalarFuncSig::CastDecimalAsString,
    (Kind::Decimal, Kind::Decimal) => ScalarFuncSig::CastDecimalAsDecimal,
    (Kind::Decimal, Kind::Time) => ScalarFuncSig::CastDecimalAsTime,
    (Kind::Decimal, Kind::Duration) => ScalarFuncSig::CastDecimalAsDuration,
    (Kind::Decimal, Kind::Json) => ScalarFuncSig::CastDecimalAsJson,
    (Kind::Str, Kind::Int | Kind::Uint) => ScalarFuncSig::CastStringAsInt,
    (Kind::Str, Kind::Real) => ScalarFuncSig::CastStringAsReal,
    (Kind::Str, Kind::Str) => ScalarFuncSig::CastStringAsString,
    (Kind::Str, Kind::Decimal) => ScalarFuncSig::CastStringAsDecimal,
    (Kind::Str, Kind::Time) => ScalarFuncSig::CastStringAsTime,
    (Kind::Str, Kind::Duration) => ScalarFuncSig::CastStringAsDuration,
    (Kind::Str, Kind::Json) => ScalarFuncSig::CastStringAsJson,
    (Kind::Str, Kind::Vector) => ScalarFuncSig::CastStringAsVectorFloat32,
    (Kind::Time, Kind::Int | Kind::Uint) => ScalarFuncSig::CastTimeAsInt,
    (Kind::Time, Kind::Real) => ScalarFuncSig::CastTimeAsReal,
    (Kind::Time, Kind::Str) => ScalarFuncSig::CastTimeAsString,
    (Kind::Time, Kind::Decimal) => ScalarFuncSig::CastTimeAsDecimal,
    (Kind::Time, Kind::Time) => ScalarFuncSig::CastTimeAsTime,
    (Kind::Time, Kind::Duration) => ScalarFuncSig::CastTimeAsDuration,
    (Kind::Time, Kind::Json) => ScalarFuncSig::CastTimeAsJson,
    (Kind::Duration, Kind::Int | Kind::Uint) => ScalarFuncSig::CastDurationAsInt,
    (Kind::Duration, Kind::Real) => ScalarFuncSig::CastDurationAsReal,
    (Kind::Duration, Kind::Str) => ScalarFuncSig::CastDurationAsString,
    (Kind::Duration, Kind::Decimal) => ScalarFuncSig::CastDurationAsDecimal,
    (Kind::Duration, Kind::Time) => ScalarFuncSig::CastDurationAsTime,
    (Kind::Duration, Kind::Duration) => ScalarFuncSig::CastDurationAsDuration,
    (Kind::Duration, Kind::Json) => ScalarFuncSig::CastDurationAsJson,
    (Kind::Json, Kind::Int | Kind::Uint) => ScalarFuncSig::CastJsonAsInt,
    (Kind::Json, Kind::Real) => ScalarFuncSig::CastJsonAsReal,
    (Kind::Json, Kind::Str) => ScalarFuncSig::CastJsonAsString,
    (Kind::Json, Kind::Decimal) => ScalarFuncSig::CastJsonAsDecimal,
    (Kind::Json, Kind::Time) => ScalarFuncSig::CastJsonAsTime,
    (Kind::Json, Kind::Duration) => ScalarFuncSig::CastJsonAsDuration,
    (Kind::Json, Kind::Json) => ScalarFuncSig::CastJsonAsJson,
    (Kind::Vector, Kind::Int | Kind::Uint) => ScalarFuncSig::CastVectorFloat32AsInt,
    (Kind::Vector, Kind::Real) => ScalarFuncSig::CastVectorFloat32AsReal,
    (Kind::Vector, Kind::Str) => ScalarFuncSig::CastVectorFloat32AsString,
    (Kind::Vector, Kind::Decimal) => ScalarFuncSig::CastVectorFloat32AsDecimal,
    (Kind::Vector, Kind::Time) => ScalarFuncSig::CastVectorFloat32AsTime,
    (Kind::Vector, Kind::Duration) => ScalarFuncSig::CastVectorFloat32AsDuration,
    (Kind::Vector, Kind::Json) => ScalarFuncSig::CastVectorFloat32AsJson,
    (Kind::Vector, Kind::Vector) => ScalarFuncSig::CastVectorFloat32AsVectorFloat32,
    _ => ScalarFuncSig::CastIntAsInt,
  }
}

/// Maps one built-in function to a typed TiPB expression.
fn func_expr(
  func: FuncId,
  arg_kind: Kind,
  ret_kind: SqlType,
  mut arg_expr_li: Vec<tipb::Expr>,
) -> KvResult<tipb::Expr> {
  match func {
    FuncId::VecL1Distance
    | FuncId::VecL2Distance
    | FuncId::VecCosineDistance
    | FuncId::VecNegativeInnerProduct
    | FuncId::VecL2Norm
    | FuncId::VecDims => {
      let sig = match func {
        FuncId::VecL1Distance => ScalarFuncSig::VecL1DistanceSig,
        FuncId::VecL2Distance => ScalarFuncSig::VecL2DistanceSig,
        FuncId::VecCosineDistance => ScalarFuncSig::VecCosineDistanceSig,
        FuncId::VecNegativeInnerProduct => ScalarFuncSig::VecNegativeInnerProductSig,
        FuncId::VecL2Norm => ScalarFuncSig::VecL2NormSig,
        _ => ScalarFuncSig::VecDimsSig,
      };
      Ok(scalar(sig, ret_kind, arg_expr_li))
    }
    FuncId::Like => {
      // `impl_like.rs` takes `(target, pattern, escape: &i64)`.
      arg_expr_li.push(int_literal(i64::from(b'\\')));
      Ok(scalar(ScalarFuncSig::LikeSig, SqlType::Bool, arg_expr_li))
    }
    FuncId::Abs => Ok(scalar(abs_sig(arg_kind), ret_kind, arg_expr_li)),
    FuncId::Mod => Ok(scalar(
      arith_sig(BinaryOp::Mod, arg_kind)?,
      ret_kind,
      arg_expr_li,
    )),
    FuncId::Ceil | FuncId::Ceiling => Ok(scalar(
      ScalarFuncSig::CeilReal,
      SqlType::Float8,
      arg_expr_li,
    )),
    FuncId::Floor => Ok(scalar(
      ScalarFuncSig::FloorReal,
      SqlType::Float8,
      arg_expr_li,
    )),
    FuncId::Round => Ok(scalar(
      ScalarFuncSig::RoundReal,
      SqlType::Float8,
      arg_expr_li,
    )),
    // `bit_length` counts raw bytes, matching the local UTF-8 byte semantics.
    FuncId::BitLength => Ok(scalar(ScalarFuncSig::BitLength, SqlType::Int4, arg_expr_li)),
    _ => Err(KvError::Coprocessor("unsupported scalar function")),
  }
}

/// Builds an integer literal.
pub fn int_literal(value: i64) -> tipb::Expr {
  literal(ExprType::Int64, encode_i64(value).to_vec(), SqlType::Int8)
}

/// Builds an unsigned integer literal.
pub fn uint_literal(value: u64) -> tipb::Expr {
  literal(
    ExprType::Uint64,
    value.to_be_bytes().to_vec(),
    SqlType::Uint8,
  )
}

/// Builds a float literal.
pub fn float_literal(value: f64) -> tipb::Expr {
  literal(
    ExprType::Float64,
    encode_value_f64(value).to_be_bytes().to_vec(),
    SqlType::Float8,
  )
}

/// Builds a text literal.
pub fn text_literal(value: &str) -> tipb::Expr {
  literal(ExprType::String, value.as_bytes().to_vec(), SqlType::Text)
}

/// Builds a typed `NULL` literal.
fn null_expr(kind: SqlType) -> tipb::Expr {
  literal(ExprType::Null, Vec::new(), kind)
}

/// Builds one typed literal.
fn literal(tp: ExprType, val: Vec<u8>, kind: SqlType) -> tipb::Expr {
  tipb::Expr {
    tp: tp as i32,
    val,
    child_li: Vec::new(),
    sig: 0,
    field_type: Some(field_type(kind)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  }
}

/// Builds one scalar function call with an explicit return type.
fn scalar(sig: ScalarFuncSig, ret_kind: SqlType, child_li: Vec<tipb::Expr>) -> tipb::Expr {
  tipb::Expr {
    tp: ExprType::ScalarFunc as i32,
    val: Vec::new(),
    child_li,
    sig: sig as i32,
    field_type: Some(field_type(ret_kind)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  }
}

/// Maps a SQL type onto the TiPB `FieldType` wire encoding.
pub fn field_type(kind: SqlType) -> FieldType {
  let (tp, flag, collate) = match kind {
    SqlType::Bool
    | SqlType::Int1
    | SqlType::Int2
    | SqlType::Int4
    | SqlType::Int8
    | SqlType::Int128
    | SqlType::Year => (TP_LONG_LONG, 0, COLLATE_BINARY),
    SqlType::Uint1
    | SqlType::Uint2
    | SqlType::Uint4
    | SqlType::Uint8
    | SqlType::Uint128
    | SqlType::Oid
    | SqlType::Set64
    | SqlType::Xid
    | SqlType::Cid => (TP_LONG_LONG, UNSIGNED_FLAG, COLLATE_BINARY),
    SqlType::Float4 | SqlType::BinaryFloat => (TP_FLOAT, 0, COLLATE_BINARY),
    SqlType::Float8 | SqlType::BinaryDouble => (TP_DOUBLE, 0, COLLATE_BINARY),
    SqlType::Numeric | SqlType::Money => (TP_NEW_DECIMAL, 0, COLLATE_BINARY),
    SqlType::Date => (TP_DATE, 0, COLLATE_BINARY),
    SqlType::Time | SqlType::Interval => (TP_DURATION, 0, COLLATE_BINARY),
    SqlType::Timestamp | SqlType::TimestampTz => (TP_TIMESTAMP, 0, COLLATE_BINARY),
    SqlType::Bytea | SqlType::Raw | SqlType::Blob => (TP_BLOB, 0, COLLATE_BINARY),
    SqlType::Vector => (TP_VECTOR_FLOAT32, 0, COLLATE_BINARY),
    SqlType::Json | SqlType::Jsonb => (TP_BLOB, 0, COLLATE_BINARY),
    SqlType::Text
    | SqlType::Varchar
    | SqlType::Bpchar
    | SqlType::Char
    | SqlType::Name
    | SqlType::Clob => (TP_VAR_STRING, 0, COLLATE_UTF8MB4_0900_BIN),
    // The coprocessor compares UUIDs by their opaque sixteen-byte form.
    SqlType::Uuid => (TP_BLOB, 0, COLLATE_BINARY),
    _ => (TP_VAR_STRING, 0, COLLATE_UTF8MB4_0900_BIN),
  };
  FieldType {
    tp,
    flag,
    flen: UNSPECIFIED_LEN,
    decimal: UNSPECIFIED_LEN,
    collate,
    charset: String::new(),
    elem_li: Vec::new(),
    array: false,
  }
}

/// Maps one scan column descriptor onto a response `FieldType`.
pub fn field_type_of_column(info: &tipb::ColumnInfo) -> FieldType {
  FieldType {
    tp: info.tp,
    flag: u32::try_from(info.flag).unwrap_or(0),
    flen: info.column_len,
    decimal: info.decimal,
    collate: info.collation,
    charset: String::new(),
    elem_li: info.elem_li.clone(),
    array: info.array,
  }
}

/// Builds a column reference expression.
pub fn column_ref(slot: u32, kind: SqlType) -> tipb::Expr {
  tipb::Expr {
    tp: ExprType::ColumnRef as i32,
    val: encode_i64(i64::from(slot)).to_vec(),
    child_li: Vec::new(),
    sig: 0,
    field_type: Some(field_type(kind)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  }
}

/// Builds a predicate comparing two expressions.
pub fn compare(op: BinaryOp, left: tipb::Expr, right: tipb::Expr) -> KvResult<tipb::Expr> {
  let kind = wire_kind(expr_sql_type(&left));
  Ok(scalar(
    binary_sig(op, kind)?,
    SqlType::Bool,
    vec![left, right],
  ))
}

/// Recovers a coarse SQL type from one encoded expression.
fn expr_sql_type(expr: &tipb::Expr) -> SqlType {
  let field = expr.field_type.as_ref();
  match field.map(|field| field.tp) {
    Some(TP_LONG_LONG) => {
      if field.is_some_and(|field| field.flag & UNSIGNED_FLAG != 0) {
        SqlType::Uint8
      } else {
        SqlType::Int8
      }
    }
    Some(TP_DATE) => SqlType::Date,
    Some(TP_TIMESTAMP) => SqlType::Timestamp,
    Some(TP_DURATION) => SqlType::Time,
    Some(TP_DATETIME) => SqlType::Timestamp,
    Some(TP_FLOAT) | Some(TP_DOUBLE) => SqlType::Float8,
    Some(TP_NEW_DECIMAL) => SqlType::Numeric,
    Some(TP_VECTOR_FLOAT32) => SqlType::Vector,
    Some(TP_BLOB) => SqlType::Bytea,
    Some(TP_VAR_STRING) => SqlType::Text,
    _ => match ExprType::try_from(expr.tp) {
      Ok(ExprType::Int64) => SqlType::Int8,
      Ok(ExprType::Uint64) => SqlType::Uint8,
      Ok(ExprType::Float64) => SqlType::Float8,
      Ok(ExprType::TiDbvectorFloat32) => SqlType::Vector,
      Ok(ExprType::String) => SqlType::Text,
      Ok(ExprType::Bytes) => SqlType::Bytea,
      _ => SqlType::Unknown,
    },
  }
}

/// Builds a `VectorFloat32` literal from native elements.
pub fn vector_literal(value: &[f32]) -> KvResult<tipb::Expr> {
  let dim = u32::try_from(value.len())
    .map_err(|_| KvError::Coprocessor("vector dimension is too large"))?;
  let mut raw = Vec::with_capacity(4 + value.len() * 4);
  raw.extend_from_slice(&dim.to_le_bytes());
  for element in value {
    if !element.is_finite() {
      return Err(KvError::Coprocessor("vector element is not finite"));
    }
    raw.extend_from_slice(&element.to_le_bytes());
  }
  Ok(tipb::Expr {
    tp: ExprType::TiDbvectorFloat32 as i32,
    val: raw,
    child_li: Vec::new(),
    sig: 0,
    field_type: Some(field_type(SqlType::Vector)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  })
}

/// Builds a predicate calling a vector distance function.
pub fn vector_distance(func: FuncId, left: tipb::Expr, right: tipb::Expr) -> KvResult<tipb::Expr> {
  func_expr(
    func,
    Kind::Vector,
    func_ret_kind(func, SqlType::Vector),
    vec![left, right],
  )
}

/// Builds an aggregate expression such as `count`, `sum`, `avg` or `var`.
pub fn aggregate(tp: ExprType, child: tipb::Expr, distinct: bool) -> tipb::Expr {
  let ret_field = match tp {
    ExprType::Count => field_type(SqlType::Int8),
    ExprType::Avg | ExprType::Sum => field_type(SqlType::Float8),
    // `MIN`/`MAX`/`FIRST`/`LAST` keep the child type; forcing float would
    // misdeclare a string, decimal or timestamp aggregate.
    _ => child
      .field_type
      .clone()
      .unwrap_or_else(|| field_type(SqlType::Float8)),
  };
  tipb::Expr {
    tp: tp as i32,
    val: Vec::new(),
    child_li: vec![child],
    sig: 0,
    field_type: Some(ret_field),
    rpn_arg_len: 0,
    has_distinct: distinct,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  }
}

/// Builds one ordering item.
pub fn order_by(expr: tipb::Expr, desc: bool) -> tipb::ByItem {
  tipb::ByItem {
    expr: Some(expr),
    desc,
    rpn_expr: None,
  }
}

/// Inputs shared by every chunk of one coprocessor dispatch.
struct CoprDispatch<'a> {
  plan: &'a DagPlan,
  opt: CoprOpt,
  dag_data: &'a [u8],
  out_field_li: &'a [FieldType],
  start_ts: u64,
  budget: TimeoutBudget,
  now: Instant,
}

impl CoprDispatch<'_> {
  /// Builds one backend request for the given tasks.
  fn request(&self, task_li: Vec<CoprTask>, paging_size: u64, single_region: bool) -> CoprReq {
    CoprReq {
      dag_data: self.dag_data.to_vec(),
      out_field_li: self.out_field_li.to_vec(),
      task_li,
      plan: self.plan.clone(),
      start_ts: self.start_ts,
      paging_size,
      is_cache_enabled: self.opt.is_cache_enabled,
      cache_if_match_version: self.opt.cache_if_match_version,
      req_type: self.opt.req_type,
      single_region,
      single_page: false,
      read_mode: self.opt.read_mode,
      busy_threshold_ms: self.opt.busy_threshold_ms,
      not_fill_cache: self.opt.not_fill_cache,
      request_source: LocalHipStr::from(self.opt.request_source),
      budget: self.budget,
      now: self.now,
    }
  }
}

/// Coprocessor scheduling client over one backend.
pub struct CoprClient<B> {
  backend: Rc<B>,
}

impl<B: KvClient + 'static> CoprClient<B> {
  /// Wraps one backend.
  pub fn new(backend: B) -> Self {
    Self {
      backend: Rc::new(backend),
    }
  }

  /// Borrows the underlying KV backend.
  #[inline]
  pub fn backend(&self) -> &B {
    &self.backend
  }

  /// Returns the adaptive window shared with the backend's KV path.
  fn window(&self, store_id: u64) -> Rc<AdaptiveWindow> {
    self.backend.window(store_id)
  }

  /// Resolves the page size used for one store.
  fn paging_size(&self, plan: &DagPlan, opt: CoprOpt, store_id: u64) -> u64 {
    if plan.disables_paging() {
      return 0;
    }
    opt
      .paging_size
      .min(self.window(store_id).paging_size() as u64)
  }

  /// Resolves the contiguous covered prefix of `[start, end)`.
  ///
  /// A chunk stays below the region-cache capacity, so a range spanning more
  /// regions than the cache can hold still dispatches instead of failing the
  /// whole-range coverage check.
  async fn covered_route_li(&self, start: &[u8], end: &[u8]) -> KvResult<Vec<Route>> {
    let mut route_li = self.backend.route(start, end);
    if route_li
      .first()
      .is_none_or(|route| route.start.as_slice() != start)
    {
      self.backend.warm_range(start, end).await?;
      route_li = self.backend.route(start, end);
    }
    let mut out = Vec::new();
    let mut cursor = start.to_vec();
    for route in route_li {
      if route.start.as_slice() != cursor.as_slice() {
        break;
      }
      cursor = route.end.clone();
      out.push(route);
      if out.len() >= COPR_CHUNK_REGION_CNT {
        break;
      }
    }
    Ok(out)
  }

  /// Runs one coprocessor request in bounded region chunks.
  pub async fn execute(&self, run: CoprRun<'_>) -> KvResult<CoprBatch> {
    let plan = run.plan;
    let opt = run.opt;
    let start_ts = run.start_ts;
    let budget = run.budget;
    let now = run.now;
    let out_field_li = if run.out_field_li.is_empty() {
      plan.out_field_li()
    } else {
      run.out_field_li.clone()
    };
    let range = self.backend.keyspace().pack_range(run.begin, run.end);
    // The simulator executes the Rust-level plan directly and never reads the
    // encoded bytes, so only a real backend pays for the protobuf encoding.
    let dag_data = if self.backend.uses_encoded_plan() {
      plan.to_dag_request().encode_to_vec()
    } else {
      Vec::new()
    };
    let mut out = CoprBatch {
      row_li: Vec::new(),
      raw_li: Vec::new(),
      region_cnt: 0,
      is_cache_hit: false,
      cache_last_version: 0,
      paging_size: 0,
      slow_score: 1,
      rtt_us: 0,
      usage: RpcUsage::default(),
      next_range: None,
    };
    let mut cursor = range.start.clone();
    while cursor < range.end {
      let route_li = self.covered_route_li(&cursor, &range.end).await?;
      let Some(chunk_end) = route_li.last().map(|route| route.end.clone()) else {
        return Err(KvError::Coprocessor("no region covers the request range"));
      };
      if chunk_end <= cursor {
        break;
      }
      out.region_cnt = out.region_cnt.saturating_add(route_li.len());
      self
        .dispatch_route_li(
          route_li,
          &CoprDispatch {
            plan,
            opt,
            dag_data: &dag_data,
            out_field_li: &out_field_li,
            start_ts,
            budget,
            now,
          },
          &mut out,
        )
        .await?;
      // A paged backend reports how far it advanced; honour it before moving
      // to the next region so no page is dropped.
      match out.next_range.take() {
        Some(next)
          if next.end.as_slice() > cursor.as_slice()
            && next.end.as_slice() <= chunk_end.as_slice() =>
        {
          cursor = next.end;
        }
        _ => cursor = chunk_end,
      }
    }
    Ok(out)
  }

  /// Dispatches one bounded route chunk and merges the results into `out`.
  async fn dispatch_route_li(
    &self,
    route_li: Vec<Route>,
    dispatch: &CoprDispatch<'_>,
    out: &mut CoprBatch,
  ) -> KvResult<()> {
    let plan = dispatch.plan;
    let opt = dispatch.opt;
    if opt.is_cache_enabled {
      for route in route_li {
        let window = self.window(route.store_id);
        let paging_size = self.paging_size(plan, opt, route.store_id);
        let req = dispatch.request(vec![task_from(&route)], paging_size, true);
        let batch = self.backend.coprocessor(req).await?;
        window.record_feedback(
          None,
          u32::try_from(batch.slow_score.max(1)).unwrap_or(1),
          batch.rtt_us,
        );
        out.paging_size = paging_size;
        let has_more = batch.next_range.is_some();
        merge(out, batch);
        // A paged backend stopped inside this region; let the caller resume
        // from the reported range before dispatching another region.
        if has_more {
          return Ok(());
        }
      }
      return Ok(());
    }
    let mut store_map: BTreeMap<u64, Vec<CoprTask>> = BTreeMap::new();
    for route in route_li {
      store_map
        .entry(route.store_id)
        .or_default()
        .push(task_from(&route));
    }
    if store_map.len() <= 1 {
      for (store_id, task_li) in store_map {
        let window = self.window(store_id);
        let paging_size = self.paging_size(plan, opt, store_id);
        let req = dispatch.request(task_li, paging_size, false);
        let batch = self.backend.coprocessor(req).await?;
        window.record_feedback(
          None,
          u32::try_from(batch.slow_score.max(1)).unwrap_or(1),
          batch.rtt_us,
        );
        out.paging_size = paging_size;
        merge(out, batch);
      }
      return Ok(());
    }
    // Different stores are independent, so their batch RPCs run on the same
    // core concurrently and the caller waits for the slowest one only.
    let mut handle_li = Vec::with_capacity(store_map.len());
    for (store_id, task_li) in store_map {
      let window = self.window(store_id);
      let paging_size = self.paging_size(plan, opt, store_id);
      let backend = Rc::clone(&self.backend);
      let spawn_window = Rc::clone(&window);
      let req = dispatch.request(task_li, paging_size, false);
      let spawn_req = req.clone();
      let class = copr_class(opt.req_type, opt.not_fill_cache, opt.request_source);
      match try_spawn_local_in(class.group(), async move {
        let batch = backend.coprocessor(spawn_req).await?;
        spawn_window.record_feedback(
          None,
          u32::try_from(batch.slow_score.max(1)).unwrap_or(1),
          batch.rtt_us,
        );
        Ok::<_, KvError>((batch, paging_size))
      }) {
        Ok(handle) => handle_li.push(handle),
        // No local executor: run this store synchronously instead of panicking.
        Err(_) => {
          let batch = self.backend.coprocessor(req).await?;
          window.record_feedback(
            None,
            u32::try_from(batch.slow_score.max(1)).unwrap_or(1),
            batch.rtt_us,
          );
          out.paging_size = out.paging_size.max(paging_size);
          merge(out, batch);
        }
      }
    }
    for handle in handle_li {
      let (batch, paging_size) = match handle.await {
        Ok(result) => result?,
        Err(_) => {
          return Err(KvError::Coprocessor("coprocessor store task failed"));
        }
      };
      out.paging_size = out.paging_size.max(paging_size);
      merge(out, batch);
    }
    Ok(())
  }

  /// Opens a lazy page stream over `run`'s range.
  ///
  /// Nothing is dispatched until the first [`CoprStream::next_page`] call; the
  /// stream keeps its own [`PagingRamp`] so one page is fetched per demand.
  pub fn open_stream(&self, run: CoprRun<'_>) -> CoprStream<B> {
    let plan = run.plan;
    let opt = run.opt;
    let out_field_li = if run.out_field_li.is_empty() {
      plan.out_field_li()
    } else {
      run.out_field_li.clone()
    };
    let range = self.backend.keyspace().pack_range(run.begin, run.end);
    let dag_data = if self.backend.uses_encoded_plan() {
      plan.to_dag_request().encode_to_vec()
    } else {
      Vec::new()
    };
    let size = if plan.disables_paging() || opt.paging_size == 0 {
      0
    } else {
      opt.paging_size.min(MAX_PAGING_SIZE)
    };
    CoprStream {
      backend: Rc::clone(&self.backend),
      plan: plan.clone(),
      opt,
      dag_data,
      out_field_li,
      start_ts: run.start_ts,
      cursor: range.start.clone(),
      range,
      ramp: PagingRamp::new(size, MAX_PAGING_SIZE),
      done: false,
    }
  }

  /// Dispatches a native `REQ_TYPE_ANALYZE` statistics request across matching regions.
  pub async fn execute_analyze(&self, run: AnalyzeRun<'_>) -> KvResult<CoprBatch> {
    let range = self.backend.keyspace().pack_range(run.begin, run.end);
    let mut out: Option<CoprBatch> = None;
    let mut cursor = range.start.clone();
    while cursor < range.end {
      let route_li = self.covered_route_li(&cursor, &range.end).await?;
      let Some(next) = route_li.last().map(|route| route.end.clone()) else {
        return Err(KvError::Coprocessor("no region covers the analyze range"));
      };
      if next <= cursor {
        break;
      }
      cursor = next;
      let single_region = route_li.len() == 1;
      let task_li: Vec<CoprTask> = route_li.iter().map(task_from).collect();
      let req = CoprReq {
        dag_data: run.analyze_data.to_vec(),
        out_field_li: Vec::new(),
        task_li,
        plan: DagPlan::table_scan(0, Vec::new()),
        start_ts: run.start_ts,
        paging_size: 0,
        is_cache_enabled: false,
        cache_if_match_version: 0,
        req_type: REQ_TYPE_ANALYZE,
        single_region,
        single_page: false,
        read_mode: ReadMode::Leader,
        busy_threshold_ms: 0,
        not_fill_cache: true,
        request_source: LocalHipStr::from("internal_stats"),
        budget: run.budget,
        now: run.now,
      };
      let batch = self.backend.coprocessor(req).await?;
      match out.as_mut() {
        Some(out) => merge(out, batch),
        None => out = Some(batch),
      }
    }
    out.ok_or(KvError::Coprocessor("no region covers the analyze range"))
  }
}

/// Lazy page stream over one logical coprocessor range.
///
/// Each [`Self::next_page`] dispatches at most one backend page and advances
/// the cursor by the covered range reported by the backend, so a caller that
/// stops early never materialises the whole table. The page size grows
/// geometrically through [`PagingRamp`] while the plan allows paging.
pub struct CoprStream<B> {
  backend: Rc<B>,
  plan: DagPlan,
  opt: CoprOpt,
  dag_data: Vec<u8>,
  out_field_li: Vec<FieldType>,
  start_ts: u64,
  range: coprocessor::KeyRange,
  cursor: Vec<u8>,
  ramp: PagingRamp,
  done: bool,
}

impl<B: KvClient + 'static> CoprStream<B> {
  /// Pulls the next page, or `None` once the whole range was consumed.
  pub async fn next_page(
    &mut self,
    budget: TimeoutBudget,
    now: Instant,
  ) -> KvResult<Option<CoprBatch>> {
    if self.done || self.cursor.as_slice() >= self.range.end.as_slice() {
      return Ok(None);
    }
    let route_li = self.route_chunk(&self.cursor, &self.range.end).await?;
    let Some(route) = route_li.first().cloned() else {
      return Err(KvError::Coprocessor("no region covers the request range"));
    };
    let window = self.backend.window(route.store_id);
    let paging_size = if self.plan.disables_paging() || self.opt.paging_size == 0 {
      0
    } else {
      self.ramp.size().max(1).min(window.paging_size() as u64)
    };
    let req = CoprReq {
      dag_data: self.dag_data.clone(),
      out_field_li: self.out_field_li.clone(),
      task_li: vec![task_from(&route)],
      plan: self.plan.clone(),
      start_ts: self.start_ts,
      paging_size,
      is_cache_enabled: self.opt.is_cache_enabled,
      cache_if_match_version: self.opt.cache_if_match_version,
      req_type: self.opt.req_type,
      single_region: true,
      single_page: true,
      read_mode: self.opt.read_mode,
      busy_threshold_ms: self.opt.busy_threshold_ms,
      not_fill_cache: self.opt.not_fill_cache,
      request_source: LocalHipStr::from(self.opt.request_source),
      budget,
      now,
    };
    let batch = self.backend.coprocessor(req).await?;
    window.record_feedback(
      None,
      u32::try_from(batch.slow_score.max(1)).unwrap_or(1),
      batch.rtt_us,
    );
    let route_end = route.end;
    let covered_end = batch
      .next_range
      .as_ref()
      .map(|next| next.end.clone())
      .filter(|end| {
        end.as_slice() > self.cursor.as_slice()
          && (route_end.is_empty() || end.as_slice() < route_end.as_slice())
      });
    match covered_end {
      Some(end) => {
        self.cursor = end;
        if paging_size != 0 {
          let _ = self.ramp.grow();
        }
      }
      None if route_end.as_slice() > self.cursor.as_slice() => self.cursor = route_end,
      None => {
        self.done = true;
        self.cursor = self.range.end.clone();
      }
    }
    if self.cursor.as_slice() >= self.range.end.as_slice() {
      self.done = true;
    }
    Ok(Some(batch))
  }

  /// Resolves the contiguous covered prefix of `[start, end)` in one chunk.
  async fn route_chunk(&self, start: &[u8], end: &[u8]) -> KvResult<Vec<Route>> {
    let mut route_li = self.backend.route(start, end);
    if route_li
      .first()
      .is_none_or(|route| route.start.as_slice() != start)
    {
      self.backend.warm_range(start, end).await?;
      route_li = self.backend.route(start, end);
    }
    let mut out = Vec::new();
    let mut cursor = start.to_vec();
    for route in route_li {
      if route.start.as_slice() != cursor.as_slice() {
        break;
      }
      cursor = route.end.clone();
      out.push(route);
      if out.len() >= COPR_CHUNK_REGION_CNT {
        break;
      }
    }
    Ok(out)
  }
}

/// Builds one batch task from a route.
fn task_from(route: &Route) -> CoprTask {
  CoprTask {
    region_id: route.region_id,
    store_id: route.store_id,
    range: coprocessor::KeyRange {
      start: route.start.clone(),
      end: route.end.clone(),
    },
  }
}

/// Merges one backend batch into the accumulated result.
fn merge(out: &mut CoprBatch, batch: CoprBatch) {
  out.row_li.extend(batch.row_li);
  out.raw_li.extend(batch.raw_li);
  out.is_cache_hit |= batch.is_cache_hit;
  out.cache_last_version = out.cache_last_version.max(batch.cache_last_version);
  out.slow_score = out.slow_score.max(batch.slow_score);
  out.rtt_us = out.rtt_us.max(batch.rtt_us);
  out.usage.add(batch.usage);
  if batch.next_range.is_some() {
    out.next_range = batch.next_range;
  }
}

/// Decodes one `tipb::SelectResponse` into typed rows.
///
/// Both response encodings are supported. `TypeChunk` reads the columnar
/// `Chunk.row_data` layout (null bitmap, fixed-width values or an offset table
/// plus variable-width bytes). `TypeDefault` reads sequential datum rows from
/// `Chunk.row_data`.
pub fn decode_select(out: &mut Vec<CoprRow>, data: &[u8], field_li: &[FieldType]) -> KvResult<()> {
  let resp = tipb::SelectResponse::decode(data)
    .map_err(|_| KvError::Coprocessor("malformed select response"))?;
  if resp.error.is_some() {
    return Err(KvError::Coprocessor(
      "tikv select response reported an error",
    ));
  }
  let encode_type =
    tipb::EncodeType::try_from(resp.encode_type).unwrap_or(tipb::EncodeType::TypeDefault);
  match encode_type {
    tipb::EncodeType::TypeChunk => {
      for chunk in resp.chunk_li {
        decode_chunk(out, &chunk, field_li)?;
      }
    }
    _ => {
      for chunk in resp.chunk_li {
        decode_default_chunk(out, &chunk, field_li)?;
      }
    }
  }
  Ok(())
}

/// Decodes one `TypeDefault` chunk whose `row_data` holds datum rows.
fn decode_default_chunk(
  out: &mut Vec<CoprRow>,
  chunk: &tipb::Chunk,
  field_li: &[FieldType],
) -> KvResult<()> {
  let col_cnt = field_li.len().max(1);
  let mut cursor = chunk.row_data.as_slice();
  let mut value_li = Vec::new();
  while !cursor.is_empty() {
    let datum = anydb_tuple::decode(&mut cursor).map_err(KvError::Tuple)?;
    value_li.push(datum_value(&datum, field_li.get(value_li.len() % col_cnt)));
  }
  if value_li.is_empty() {
    return Ok(());
  }
  if !value_li.len().is_multiple_of(col_cnt) {
    return Err(KvError::Coprocessor(
      "row datum count is not a multiple of the output schema",
    ));
  }
  for (index, row_value_li) in value_li.chunks(col_cnt).enumerate() {
    let handle = chunk
      .row_meta_li
      .get(index)
      .map_or_else(Vec::new, |meta| meta.handle.to_be_bytes().to_vec());
    out.push(CoprRow::new(handle, row_value_li.to_vec()));
  }
  Ok(())
}

/// Converts one decoded datum into a coprocessor value.
///
/// The output field decides whether a byte string is text or binary: TiDB
/// encodes both with the same datum codec, so only the schema separates a
/// `bytea` payload from a UTF-8 string. Temporal columns arrive as packed
/// `Time` values and are placed on the Unix timeline, while durations and
/// decimals keep their native units decoded.
fn datum_value(datum: &anydb_tuple::KeyDatum<'_>, field: Option<&FieldType>) -> CoprValue {
  match datum {
    KeyDatum::Null | KeyDatum::Min | KeyDatum::Max => CoprValue::Null,
    KeyDatum::Int(value) => CoprValue::Int(*value),
    KeyDatum::Uint(value) => match field.map(|field| field.tp) {
      Some(TP_DATE) => MyTime::unpack(*value)
        .to_unix_day()
        .map_or(CoprValue::Null, |day| CoprValue::Int(i64::from(day))),
      Some(TP_TIMESTAMP | TP_DATETIME) => MyTime::unpack(*value)
        .to_unix_micro()
        .map_or(CoprValue::Null, CoprValue::Int),
      _ => CoprValue::Uint(*value),
    },
    KeyDatum::Float(value) => CoprValue::Float(*value),
    KeyDatum::Bytea(value) => match field.map(|field| field.tp) {
      Some(TP_BLOB) => CoprValue::Bytea(value.to_vec()),
      Some(TP_VECTOR_FLOAT32) => CoprValue::Vector(decode_vector_raw(value)),
      _ => CoprValue::Text(String::from_utf8_lossy(value).into_owned()),
    },
    KeyDatum::Vector(vector) => CoprValue::Vector(
      vector
        .as_raw()
        .as_chunks::<4>()
        .0
        .iter()
        .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
        .collect(),
    ),
    KeyDatum::Decimal(value) => decode_numeric(value).map_or(CoprValue::Null, CoprValue::Decimal),
    KeyDatum::Json(value) => CoprValue::Text(String::from_utf8_lossy(value).into_owned()),
    KeyDatum::Duration(value) => CoprValue::Int(*value / NANO_PER_MICRO),
  }
}

/// Decodes one columnar chunk.
///
/// Real TiKV 9 writes only `Chunk.row_data` and leaves `Chunk.row_meta_li`
/// empty, so the row count is taken from the leading `u32_le` length of every
/// column and every column must agree.
fn decode_chunk(
  out: &mut Vec<CoprRow>,
  chunk: &tipb::Chunk,
  field_li: &[FieldType],
) -> KvResult<()> {
  if chunk.row_data.is_empty() {
    for meta in &chunk.row_meta_li {
      out.push(CoprRow::new(meta.handle.to_be_bytes().to_vec(), Vec::new()));
    }
    return Ok(());
  }
  if field_li.is_empty() {
    for meta in &chunk.row_meta_li {
      out.push(CoprRow::new(meta.handle.to_be_bytes().to_vec(), Vec::new()));
    }
    return Ok(());
  }
  let mut cursor = chunk.row_data.as_slice();
  let mut column_li = Vec::with_capacity(field_li.len());
  let mut row_cnt = None;
  for field in field_li {
    let value_li = decode_chunk_column(&mut cursor, field)?;
    match row_cnt {
      Some(expected) if expected != value_li.len() => {
        return Err(KvError::Coprocessor(
          "chunk columns have different row counts",
        ));
      }
      Some(_) => {}
      None => {
        let meta_cnt = chunk.row_meta_li.len();
        if meta_cnt != 0 && meta_cnt != value_li.len() {
          return Err(KvError::Coprocessor("chunk row metadata count mismatch"));
        }
        row_cnt = Some(value_li.len());
      }
    }
    column_li.push(value_li);
  }
  let row_cnt = row_cnt.unwrap_or(0);
  for index in 0..row_cnt {
    let handle = chunk
      .row_meta_li
      .get(index)
      .map_or_else(Vec::new, |meta| meta.handle.to_be_bytes().to_vec());
    let col_li = column_li
      .iter_mut()
      .map(|column| {
        column
          .get_mut(index)
          .map_or(CoprValue::Null, |value| replace(value, CoprValue::Null))
      })
      .collect();
    out.push(CoprRow::new(handle, col_li));
  }
  Ok(())
}

/// Width of one fixed-size chunk element, or `None` for a variable column.
fn chunk_fixed_len(tp: i32) -> Option<usize> {
  match tp {
    TP_FLOAT => Some(4),
    TP_NEW_DECIMAL => Some(40),
    TP_LONG_LONG | TP_DOUBLE | TP_TIMESTAMP | TP_DATE | TP_DURATION | TP_DATETIME => Some(8),
    // TiKV stores Tiny, Short, Long, Int24 and Year as eight-byte chunks.
    1 | 2 | 3 | 9 | 13 => Some(8),
    _ => None,
  }
}

/// Decodes one chunk column into a per-row value list.
fn decode_chunk_column(cursor: &mut &[u8], field: &FieldType) -> KvResult<Vec<CoprValue>> {
  let len = usize::try_from(read_u32_le(cursor)?)
    .map_err(|_| KvError::Coprocessor("chunk column length overflow"))?;
  let null_cnt = read_u32_le(cursor)?;
  let bitmap_len = len.div_ceil(8);
  let bitmap = if null_cnt == 0 {
    None
  } else {
    Some(take_byte_slice(cursor, bitmap_len)?)
  };
  let fixed_len = chunk_fixed_len(field.tp);
  let (offset_li, data_len) = match fixed_len {
    Some(width) => {
      let data_len = width
        .checked_mul(len)
        .ok_or(KvError::Coprocessor("chunk column length overflow"))?;
      (None, data_len)
    }
    None => {
      let required = len.saturating_add(1).saturating_mul(8);
      if cursor.len() < required {
        return Err(KvError::Coprocessor("chunk offset table is truncated"));
      }
      let mut offset_li = Vec::with_capacity(len.saturating_add(1));
      let mut previous = 0_usize;
      for _ in 0..=len {
        let raw = read_i64_le(cursor)?;
        let offset =
          usize::try_from(raw).map_err(|_| KvError::Coprocessor("negative chunk column offset"))?;
        if offset < previous {
          return Err(KvError::Coprocessor(
            "chunk column offsets are not monotonic",
          ));
        }
        previous = offset;
        offset_li.push(offset);
      }
      let end = *offset_li
        .last()
        .ok_or(KvError::Coprocessor("missing chunk column offset"))?;
      (Some(offset_li), end)
    }
  };
  let data = take_byte_slice(cursor, data_len)?;
  let mut value_li = Vec::with_capacity(len);
  for row in 0..len {
    let is_null = bitmap.is_some_and(|bitmap| {
      bitmap
        .get(row >> 3)
        .is_none_or(|byte| byte & (1 << (row & 7)) == 0)
    });
    if is_null {
      value_li.push(CoprValue::Null);
      continue;
    }
    let cell = match (&offset_li, fixed_len) {
      (Some(offset_li), _) => {
        let start = *offset_li
          .get(row)
          .ok_or(KvError::Coprocessor("missing chunk column offset"))?;
        let end = *offset_li
          .get(row + 1)
          .ok_or(KvError::Coprocessor("missing chunk column offset"))?;
        if start > end || end > data.len() {
          return Err(KvError::Coprocessor("chunk column offset out of bounds"));
        }
        &data[start..end]
      }
      (None, Some(width)) => {
        let start = row
          .checked_mul(width)
          .ok_or(KvError::Coprocessor("chunk column offset overflow"))?;
        let end = start
          .checked_add(width)
          .ok_or(KvError::Coprocessor("chunk column offset overflow"))?;
        data
          .get(start..end)
          .ok_or(KvError::Coprocessor("chunk column cell out of bounds"))?
      }
      (None, None) => &[],
    };
    value_li.push(decode_chunk_value(field, cell));
  }
  Ok(value_li)
}

/// Decodes one chunk cell of `field`.
fn decode_chunk_value(field: &FieldType, raw: &[u8]) -> CoprValue {
  match field.tp {
    TP_FLOAT => raw
      .get(..4)
      .and_then(|raw| raw.try_into().ok())
      .map_or(CoprValue::Null, |raw| {
        CoprValue::Float(f64::from(f32::from_le_bytes(raw)))
      }),
    TP_DOUBLE => raw
      .get(..8)
      .and_then(|raw| raw.try_into().ok())
      .map_or(CoprValue::Null, |raw| {
        CoprValue::Float(f64::from_le_bytes(raw))
      }),
    TP_LONG_LONG | 1 | 2 | 3 | 9 | 13 => {
      let Some(raw) = raw.get(..8).and_then(|raw| raw.try_into().ok()) else {
        return CoprValue::Null;
      };
      if field.flag & UNSIGNED_FLAG != 0 {
        CoprValue::Uint(u64::from_le_bytes(raw))
      } else {
        CoprValue::Int(i64::from_le_bytes(raw))
      }
    }
    TP_BLOB => CoprValue::Bytea(raw.to_vec()),
    // TiDB stores JSON in its own binary representation, not UTF-8 text.
    TP_JSON => CoprValue::Bytea(raw.to_vec()),
    TP_DURATION => raw
      .get(..8)
      .and_then(|raw| raw.try_into().ok())
      .map_or(CoprValue::Null, |raw| {
        CoprValue::Int(i64::from_le_bytes(raw) / NANO_PER_MICRO)
      }),
    TP_DATE => raw
      .get(..8)
      .and_then(|raw| raw.try_into().ok())
      .map_or(CoprValue::Null, |raw| {
        MyTime::unpack_chunk_bit(u64::from_le_bytes(raw))
          .to_unix_day()
          .map_or(CoprValue::Null, |day| CoprValue::Int(i64::from(day)))
      }),
    TP_TIMESTAMP | TP_DATETIME => {
      raw
        .get(..8)
        .and_then(|raw| raw.try_into().ok())
        .map_or(CoprValue::Null, |raw| {
          MyTime::unpack_chunk_bit(u64::from_le_bytes(raw))
            .to_unix_micro()
            .map_or(CoprValue::Null, CoprValue::Int)
        })
    }
    TP_NEW_DECIMAL => decode_chunk_decimal(raw).map_or(CoprValue::Null, CoprValue::Decimal),
    TP_VECTOR_FLOAT32 => {
      let mut slice = raw;
      match VectorFloat32Ref::decode(&mut slice) {
        Ok(vector) => CoprValue::Vector(
          vector
            .as_raw()
            .as_chunks::<4>()
            .0
            .iter()
            .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
            .collect(),
        ),
        Err(_) => CoprValue::Null,
      }
    }
    _ => CoprValue::Text(String::from_utf8_lossy(raw).into_owned()),
  }
}

/// Decodes one `u32_le(dim) || f32_le[]` vector payload.
fn decode_vector_raw(raw: &[u8]) -> Vec<f32> {
  let Some(dim) = raw
    .get(..4)
    .and_then(|cell| cell.try_into().ok())
    .map(u32::from_le_bytes)
  else {
    return Vec::new();
  };
  let dim = usize::try_from(dim).unwrap_or(0);
  raw
    .get(4..)
    .unwrap_or(&[])
    .as_chunks::<4>()
    .0
    .iter()
    .take(dim)
    .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
    .collect()
}

/// Reads one little-endian `u32`.
fn read_u32_le(cursor: &mut &[u8]) -> KvResult<u32> {
  let raw = take_byte_slice(cursor, 4)?;
  let cell: [u8; 4] = raw
    .try_into()
    .map_err(|_| KvError::Coprocessor("truncated chunk header"))?;
  Ok(u32::from_le_bytes(cell))
}

/// Reads one little-endian `i64`.
fn read_i64_le(cursor: &mut &[u8]) -> KvResult<i64> {
  let raw = take_byte_slice(cursor, 8)?;
  let cell: [u8; 8] = raw
    .try_into()
    .map_err(|_| KvError::Coprocessor("truncated chunk offset"))?;
  Ok(i64::from_le_bytes(cell))
}

/// Splits `len` bytes off the front of `cursor`.
fn take_byte_slice<'a>(cursor: &mut &'a [u8], len: usize) -> KvResult<&'a [u8]> {
  let (head, tail) = cursor
    .split_at_checked(len)
    .ok_or(KvError::Coprocessor("truncated chunk payload"))?;
  *cursor = tail;
  Ok(head)
}
