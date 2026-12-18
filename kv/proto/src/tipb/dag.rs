//! DAG executors and their select responses.

use prost::Message;

use super::{
  EncodeType, Endian,
  expr::{ByItem, Expr, RpnExpr},
};

/// Column metadata used by scans.
#[derive(Clone, PartialEq, Message)]
pub struct ColumnInfo {
  /// Column identifier.
  #[prost(int64, tag = "1")]
  pub column_id: i64,
  /// MySQL type code.
  #[prost(int32, tag = "2")]
  pub tp: i32,
  /// Collation identifier.
  #[prost(int32, tag = "3")]
  pub collation: i32,
  /// Declared column length.
  #[prost(int32, tag = "4")]
  pub column_len: i32,
  /// Decimal digits.
  #[prost(int32, tag = "5")]
  pub decimal: i32,
  /// Column flags.
  #[prost(int32, tag = "6")]
  pub flag: i32,
  /// Enum or set members.
  #[prost(string, repeated, tag = "7")]
  pub elem_li: Vec<String>,
  /// Encoded default value.
  #[prost(bytes = "vec", tag = "8")]
  pub default_val: Vec<u8>,
  /// Whether this column is the primary key handle.
  #[prost(bool, tag = "21")]
  pub pk_handle: bool,
  /// Whether the column is an array.
  #[prost(bool, tag = "22")]
  pub array: bool,
}

/// Half-open encoded key range inside a scan.
#[derive(Clone, PartialEq, Message)]
pub struct KeyRange {
  /// Inclusive low key.
  #[prost(bytes = "vec", tag = "1")]
  pub low: Vec<u8>,
  /// Exclusive high key.
  #[prost(bytes = "vec", tag = "2")]
  pub high: Vec<u8>,
}

/// Executor kinds of a DAG.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ExecType {
  /// `TypeTableScan` in the upstream enum.
  TypeTableScan = 0,
  /// `TypeIndexScan` in the upstream enum.
  TypeIndexScan = 1,
  /// `TypeSelection` in the upstream enum.
  TypeSelection = 2,
  /// `TypeAggregation` in the upstream enum.
  TypeAggregation = 3,
  /// `TypeTopN` in the upstream enum.
  TypeTopN = 4,
  /// `TypeLimit` in the upstream enum.
  TypeLimit = 5,
  /// `TypeStreamAgg` in the upstream enum.
  TypeStreamAgg = 6,
  /// `TypeJoin` in the upstream enum.
  TypeJoin = 7,
  /// `TypeKill` in the upstream enum.
  TypeKill = 8,
  /// `TypeExchangeSender` in the upstream enum.
  TypeExchangeSender = 9,
  /// `TypeExchangeReceiver` in the upstream enum.
  TypeExchangeReceiver = 10,
  /// `TypeProjection` in the upstream enum.
  TypeProjection = 11,
  /// `TypePartitionTableScan` in the upstream enum.
  TypePartitionTableScan = 12,
  /// `TypeSort` in the upstream enum.
  TypeSort = 13,
  /// `TypeWindow` in the upstream enum.
  TypeWindow = 14,
  /// `TypeExpand` in the upstream enum.
  TypeExpand = 15,
  /// `TypeExpand2` in the upstream enum.
  TypeExpand2 = 16,
}

/// One executor of a DAG.
#[derive(Clone, PartialEq, Message)]
pub struct Executor {
  /// Executor kind.
  #[prost(enumeration = "ExecType", tag = "1")]
  pub tp: i32,
  /// Table scan payload.
  #[prost(message, optional, boxed, tag = "2")]
  pub tbl_scan: Option<Box<TableScan>>,
  /// Index scan payload.
  #[prost(message, optional, boxed, tag = "3")]
  pub idx_scan: Option<Box<IndexScan>>,
  /// Selection payload.
  #[prost(message, optional, boxed, tag = "4")]
  pub selection: Option<Box<Selection>>,
  /// Hash aggregation payload.
  #[prost(message, optional, boxed, tag = "5")]
  pub aggregation: Option<Box<Aggregation>>,
  /// Top-N payload.
  #[prost(message, optional, boxed, tag = "6")]
  pub top_n: Option<Box<TopN>>,
  /// Limit payload.
  #[prost(message, optional, boxed, tag = "7")]
  pub limit: Option<Box<Limit>>,
  /// Identifier correlating the executor with its execution summary.
  #[prost(string, tag = "10")]
  pub executor_id: String,
  /// Projection payload.
  #[prost(message, optional, boxed, tag = "13")]
  pub projection: Option<Box<Projection>>,
}

/// Table scan executor.
#[derive(Clone, PartialEq, Message)]
pub struct TableScan {
  /// Table identifier.
  #[prost(int64, tag = "1")]
  pub table_id: i64,
  /// Columns to read.
  #[prost(message, repeated, tag = "2")]
  pub column_li: Vec<ColumnInfo>,
  /// Descending scan.
  #[prost(bool, tag = "3")]
  pub desc: bool,
  /// Primary key columns appended to the result.
  #[prost(int64, repeated, tag = "4")]
  pub primary_column_id_li: Vec<i64>,
  /// Engine reading the next operator.
  #[prost(int32, tag = "5")]
  pub next_read_engine: i32,
  /// Explicit scan ranges.
  #[prost(message, repeated, tag = "6")]
  pub range_li: Vec<KeyRange>,
  /// Prefix columns of a composite primary key.
  #[prost(int64, repeated, tag = "7")]
  pub primary_prefix_column_id_li: Vec<i64>,
  /// Keep the result ordered by handle.
  #[prost(bool, tag = "8")]
  pub keep_order: bool,
  /// TiFlash fast scan.
  #[prost(bool, tag = "9")]
  pub is_fast_scan: bool,
  /// Filters pushed into storage, TiFlash only.
  #[prost(message, repeated, tag = "10")]
  pub pushed_down_filter_condition_li: Vec<Expr>,
  /// Runtime filters, TiFlash only.
  #[prost(int32, tag = "12")]
  pub max_wait_time_ms: i32,
}

/// Index scan executor.
#[derive(Clone, PartialEq, Message)]
pub struct IndexScan {
  /// Table identifier.
  #[prost(int64, tag = "1")]
  pub table_id: i64,
  /// Index identifier.
  #[prost(int64, tag = "2")]
  pub index_id: i64,
  /// Index columns.
  #[prost(message, repeated, tag = "3")]
  pub column_li: Vec<ColumnInfo>,
  /// Descending scan.
  #[prost(bool, tag = "4")]
  pub desc: bool,
  /// Whether the index is unique.
  #[prost(bool, tag = "5")]
  pub unique: bool,
  /// Primary key columns appended to the result.
  #[prost(int64, repeated, tag = "6")]
  pub primary_column_id_li: Vec<i64>,
}

/// Selection executor.
#[derive(Clone, PartialEq, Message)]
pub struct Selection {
  /// Filter conditions in tree form.
  #[prost(message, repeated, tag = "1")]
  pub condition_li: Vec<Expr>,
  /// Filter conditions in RPN form.
  #[prost(message, repeated, tag = "2")]
  pub rpn_condition_li: Vec<RpnExpr>,
  /// Child executor.
  #[prost(message, optional, boxed, tag = "3")]
  pub child: Option<Box<Executor>>,
}

/// Projection executor.
#[derive(Clone, PartialEq, Message)]
pub struct Projection {
  /// Projection expressions in tree form.
  #[prost(message, repeated, tag = "1")]
  pub expr_li: Vec<Expr>,
  /// Projection expressions in RPN form.
  #[prost(message, repeated, tag = "2")]
  pub rpn_expr_li: Vec<RpnExpr>,
  /// Child executor.
  #[prost(message, optional, boxed, tag = "3")]
  pub child: Option<Box<Executor>>,
}

/// Aggregation executor.
#[derive(Clone, PartialEq, Message)]
pub struct Aggregation {
  /// Group by expressions.
  #[prost(message, repeated, tag = "1")]
  pub group_by_li: Vec<Expr>,
  /// Aggregate expressions.
  #[prost(message, repeated, tag = "2")]
  pub agg_func_li: Vec<Expr>,
  /// Whether the input is already sorted by the group key.
  #[prost(bool, tag = "3")]
  pub streamed: bool,
  /// Group by expressions in RPN form.
  #[prost(message, repeated, tag = "4")]
  pub rpn_group_by_li: Vec<RpnExpr>,
  /// Aggregate expressions in RPN form.
  #[prost(message, repeated, tag = "5")]
  pub rpn_agg_func_li: Vec<RpnExpr>,
  /// Child executor.
  #[prost(message, optional, boxed, tag = "6")]
  pub child: Option<Box<Executor>>,
}

/// Top-N executor.
#[derive(Clone, PartialEq, Message)]
pub struct TopN {
  /// Ordering clause.
  #[prost(message, repeated, tag = "1")]
  pub order_by_li: Vec<ByItem>,
  /// Number of rows to keep.
  #[prost(uint64, tag = "2")]
  pub limit: u64,
  /// Child executor.
  #[prost(message, optional, boxed, tag = "3")]
  pub child: Option<Box<Executor>>,
  /// Partition keys for a per-partition top N.
  #[prost(message, repeated, tag = "4")]
  pub partition_by_li: Vec<ByItem>,
}

/// Limit executor.
#[derive(Clone, PartialEq, Message)]
pub struct Limit {
  /// Number of rows to keep.
  #[prost(uint64, tag = "1")]
  pub limit: u64,
  /// Child executor.
  #[prost(message, optional, boxed, tag = "2")]
  pub child: Option<Box<Executor>>,
  /// Partition keys for a per-partition limit.
  #[prost(message, repeated, tag = "3")]
  pub partition_by_li: Vec<ByItem>,
}

/// Chunk memory layout.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct ChunkMemoryLayout {
  /// Endianness of every chunk.
  #[prost(enumeration = "Endian", tag = "1")]
  pub endian: i32,
}

/// User identity used for privilege checks.
#[derive(Clone, PartialEq, Message)]
pub struct UserIdentity {
  /// User name.
  #[prost(string, tag = "1")]
  pub user_name: String,
  /// Client host.
  #[prost(string, tag = "2")]
  pub user_host: String,
}

/// DAG request executed by TiKV.
#[derive(Clone, PartialEq, Message)]
pub struct DagRequest {
  /// Executors of the DAG.
  #[prost(message, repeated, tag = "2")]
  pub executor_li: Vec<Executor>,
  /// Time zone offset in seconds.
  #[prost(int64, optional, tag = "3")]
  pub time_zone_offset: Option<i64>,
  /// Execution flags.
  #[prost(uint64, tag = "4")]
  pub flag: u64,
  /// Offsets of the output columns.
  #[prost(uint32, repeated, tag = "5")]
  pub output_offset_li: Vec<u32>,
  /// Collect per-range scan counts.
  #[prost(bool, tag = "6")]
  pub collect_range_count: bool,
  /// Maximum number of warnings kept.
  #[prost(uint64, optional, tag = "7")]
  pub max_warning_count: Option<u64>,
  /// Response encoding.
  #[prost(enumeration = "EncodeType", tag = "8")]
  pub encode_type: i32,
  /// SQL mode bitmask.
  #[prost(uint64, optional, tag = "9")]
  pub sql_mode: Option<u64>,
  /// Time zone name.
  #[prost(string, tag = "11")]
  pub time_zone_name: String,
  /// Collect executor execution summaries.
  #[prost(bool, tag = "12")]
  pub collect_execution_summary: bool,
  /// Maximum packet size.
  #[prost(uint64, tag = "13")]
  pub max_allowed_packet: u64,
  /// Chunk memory layout.
  #[prost(message, optional, tag = "14")]
  pub chunk_memory_layout: Option<ChunkMemoryLayout>,
  /// Whether expressions use RPN form.
  #[prost(bool, tag = "15")]
  pub is_rpn_expr: bool,
  /// Identity used by cluster memory tables.
  #[prost(message, optional, tag = "16")]
  pub user: Option<UserIdentity>,
  /// Tree form root executor used by TiFlash.
  #[prost(message, optional, boxed, tag = "17")]
  pub root_executor: Option<Box<Executor>>,
  /// Force the requested response encoding.
  #[prost(bool, tag = "18")]
  pub force_encode_type: bool,
  /// Division scale increment.
  #[prost(uint32, optional, tag = "19")]
  pub div_precision_increment: Option<u32>,
}

/// Error or warning returned by TiKV.
#[derive(Clone, PartialEq, Message)]
pub struct Error {
  /// MySQL error code.
  #[prost(int32, tag = "1")]
  pub code: i32,
  /// Error message.
  #[prost(string, tag = "2")]
  pub msg: String,
}

/// One row inside a chunk.
#[derive(Clone, Copy, PartialEq, Message)]
pub struct RowMeta {
  /// Row handle.
  #[prost(int64, tag = "1")]
  pub handle: i64,
  /// Encoded row length.
  #[prost(int64, tag = "2")]
  pub length: i64,
}

/// Chunk oriented result block.
#[derive(Clone, PartialEq, Message)]
pub struct Chunk {
  /// Encoded rows.
  #[prost(bytes = "vec", tag = "3")]
  pub row_data: Vec<u8>,
  /// Meta of every row.
  #[prost(message, repeated, tag = "4")]
  pub row_meta_li: Vec<RowMeta>,
}

/// Per-executor execution summary.
#[derive(Clone, PartialEq, Message)]
pub struct ExecutorExecutionSummary {
  /// Total time of the executor and its children.
  #[prost(uint64, tag = "1")]
  pub time_processed_ns: u64,
  /// Rows produced.
  #[prost(uint64, tag = "2")]
  pub num_produced_row: u64,
  /// Calls to `next`.
  #[prost(uint64, tag = "3")]
  pub num_iteration: u64,
  /// Executor identifier.
  #[prost(string, tag = "4")]
  pub executor_id: String,
  /// Execution concurrency.
  #[prost(uint64, tag = "5")]
  pub concurrency: u64,
}

/// Result of a DAG request.
#[derive(Clone, PartialEq, Message)]
pub struct SelectResponse {
  /// Request level error.
  #[prost(message, optional, tag = "1")]
  pub error: Option<Error>,
  /// Chunk format results.
  #[prost(message, repeated, tag = "3")]
  pub chunk_li: Vec<Chunk>,
  /// Warnings.
  #[prost(message, repeated, tag = "4")]
  pub warning_li: Vec<Error>,
  /// Output row count of each executor.
  #[prost(int64, repeated, tag = "5")]
  pub output_count_li: Vec<i64>,
  /// Number of warnings.
  #[prost(int64, tag = "6")]
  pub warning_count: i64,
  /// Execution summary of each executor.
  #[prost(message, repeated, tag = "8")]
  pub execution_summary_li: Vec<ExecutorExecutionSummary>,
  /// Encoding of the response.
  #[prost(enumeration = "EncodeType", tag = "9")]
  pub encode_type: i32,
  /// Distinct value estimates per range.
  #[prost(int64, repeated, tag = "10")]
  pub ndv_li: Vec<i64>,
}
