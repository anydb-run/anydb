//! Unary coprocessor scheduling and `ExprIr` to TiPB compilation.
//!
//! The client never calls `BatchCoprocessor`: cached requests go to a single
//! region through the unary `Coprocessor` RPC, while uncached requests batch
//! same-store regions through `Request.task_li` (`StoreBatchTask`). Requests
//! containing `TopN` or partitioned `Limit` disable paging, because TiKV
//! silently passes rows through when `2 * n > paging_size`.

mod client;
mod dag;
mod decode;
mod expr_ir;
mod stream;

use std::cell::RefCell;

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprIr, ExprNode, FuncId, SchemaHint, UnaryOp};
use anydb_kv_proto::{
  coprocessor,
  tipb::{self, ExprType, FieldType, ScalarFuncSig},
};
use anydb_tuple::{encode_i64, encode_value_f64};
pub use client::CoprClient;
pub use dag::{
  AnalyzeRun, CoprBatch, CoprOpt, CoprRow, CoprRun, CoprValue, DagPlan, ExecNode, PagingRamp,
};
pub use decode::decode_select;
pub use expr_ir::compile_expr_ir;
pub use stream::CoprStream;

use self::expr_ir::{binary_sig, func_expr, func_ret_kind};
use crate::{
  backend::{CoprTask, KvClient, Route},
  error::{KvError, KvResult},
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
    Some(TP_JSON) => SqlType::Json,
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
