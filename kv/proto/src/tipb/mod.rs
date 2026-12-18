//! TiDB push-down messages mirrored from `tipb` at
//! `cf70966bef25e205cb845c19265301542d1238d1`.
//!
//! Only the messages a TiKV coprocessor client sends or decodes are checked
//! in. Field numbers follow the upstream `proto2` declarations exactly.

mod analyze;
mod dag;
mod expr;
mod sig;

pub use analyze::{
  AnalyzeColumnGroup, AnalyzeColumnsReq, AnalyzeColumnsResp, AnalyzeIndexReq, AnalyzeIndexResp,
  AnalyzeReq, AnalyzeType, Bucket, CmSketch, CmSketchRow, CmSketchTopN, FmSketch, Histogram,
  RowSample, RowSampleCollector, SampleCollector,
};
pub use dag::{
  Aggregation, Chunk, ChunkMemoryLayout, ColumnInfo, DagRequest, Error, ExecType, Executor,
  ExecutorExecutionSummary, IndexScan, KeyRange, Limit, Projection, RowMeta, SelectResponse,
  Selection, TableScan, TopN, UserIdentity,
};
pub use expr::{ByItem, Expr, ExprType, FieldType, RpnExpr};
pub use sig::ScalarFuncSig;

/// Column encoding of a selection response.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum EncodeType {
  /// Row oriented encoding.
  TypeDefault = 0,
  /// Chunk oriented encoding.
  TypeChunk = 1,
  /// Native TiFlash block encoding.
  TypeChblock = 2,
}

/// Byte order of a chunk.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum Endian {
  /// Little endian.
  LittleEndian = 0,
  /// Big endian.
  BigEndian = 1,
}

/// Aggregation execution mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum AggFunctionMode {
  /// Full aggregation.
  CompleteMode = 0,
  /// Final stage of a distributed aggregation.
  FinalMode = 1,
  /// First partial stage.
  Partial1Mode = 2,
  /// Second partial stage.
  Partial2Mode = 3,
  /// Deduplicating stage.
  DedupMode = 4,
}
