//! Unary coprocessor scheduling and TiPB plan types.
//!
//! The client never calls `BatchCoprocessor`: cached requests go to a single
//! region through the unary `Coprocessor` RPC, while uncached requests batch
//! same-store regions through `Request.task_li` (`StoreBatchTask`). Requests
//! containing `TopN` or partitioned `Limit` disable paging, because TiKV
//! silently passes rows through when `2 * n > paging_size`.

mod client;
mod dag;
mod decode;
mod stream;

use anydb_base::SqlType;
use anydb_kv_proto::{
  coprocessor,
  tipb::{self, FieldType},
};
pub use client::CoprClient;
pub use dag::{
  AnalyzeRun, CoprBatch, CoprOpt, CoprRow, CoprRun, CoprValue, DagPlan, ExecNode, PagingRamp,
};
pub use decode::decode_select;
pub use stream::CoprStream;

use crate::{
  backend::{CoprTask, KvClient, Route},
  error::KvResult,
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
    let float_pair =
      (is_float_type(left) || numeric_peer(left)) && (is_float_type(right) || numeric_peer(right));
    return float_pair.then_some(SqlType::Float8);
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
    SqlType::Json | SqlType::Jsonb => (TP_JSON, 0, COLLATE_BINARY),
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
/// Builds one batch task from a route.
pub(super) fn task_from(route: &Route) -> CoprTask {
  CoprTask {
    region_id: route.region_id,
    store_id: route.store_id,
    range: coprocessor::KeyRange {
      start: route.start.clone(),
      end: route.end.clone(),
    },
  }
}

/// Resolves the contiguous covered prefix of `[start, end)` in one chunk.
///
/// Shared by the eager client and the lazy stream so both warm the cache the
/// same way. The backend returns at most `max_region` contiguous regions, so a
/// range spanning more regions than the cache can hold still dispatches.
pub(super) async fn route_chunk_forward<B: KvClient + 'static>(
  backend: &B,
  start: &[u8],
  end: &[u8],
  max_region: usize,
) -> KvResult<Vec<Route>> {
  let mut route_li = backend.route_prefix(start, end, max_region);
  if route_li
    .first()
    .is_none_or(|route| route.start.as_slice() != start)
  {
    backend.warm_prefix(start, end, max_region).await?;
    route_li = backend.route_prefix(start, end, max_region);
  }
  Ok(route_li)
}

/// Resolves the contiguous covered suffix of `[lower, upper)` in descending
/// region order.
pub(super) async fn route_chunk_reverse<B: KvClient + 'static>(
  backend: &B,
  upper: &[u8],
  lower: &[u8],
  max_region: usize,
) -> KvResult<Vec<Route>> {
  let mut route_li = backend.route_suffix(lower, upper, max_region);
  if route_li
    .first()
    .is_none_or(|route| route.end.as_slice() != upper && !route.end.is_empty())
  {
    backend.warm_suffix(lower, upper, max_region).await?;
    route_li = backend.route_suffix(lower, upper, max_region);
  }
  Ok(route_li)
}
