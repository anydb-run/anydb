//! `ExprIr` to TiPB expression compilation shared by the SQL planner and the
//! TiKV coprocessor.
//!
//! The compiler lowers only expressions the optimizer classified as pushable;
//! everything else must stay local. Keeping this crate separate lets the KV
//! client stay free of the SQL expression and tokenizer stacks.

mod expr_ir;

use core::cell::RefCell;

use anydb_base::SqlType;
use anydb_expr::{BinaryOp, ExprId, ExprIr, ExprNode, FuncId, SchemaHint, UnaryOp};
use anydb_kv::{
  KvError, KvResult,
  field_tp::{
    TP_BLOB, TP_DATE, TP_DATETIME, TP_DOUBLE, TP_DURATION, TP_FLOAT, TP_JSON, TP_LONG_LONG,
    TP_NEW_DECIMAL, TP_TIMESTAMP, TP_VAR_STRING, TP_VECTOR_FLOAT32, UNSIGNED_FLAG,
  },
  field_type, storage_field_type, wider_sql_type,
};
use anydb_kv_proto::tipb::{self, ExprType, ScalarFuncSig};
use anydb_tuple::{encode_i64, encode_value_f64};
pub use expr_ir::compile_expr_ir;
use expr_ir::{binary_sig, func_expr, func_ret_kind};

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
/// `Unknown` encodes `TP_VAR_STRING` (`Bytes`). The row store keeps temporal
/// values as plain integers: Unix days for `date` and microseconds for `time`,
/// `timestamp` and `timestamp with time zone`. Expressions must compare and
/// return those integers instead of declaring `TP_DATE`/`TP_TIMESTAMP`, or
/// TiKV tries to reinterpret the stored integer as a packed temporal scalar.
#[inline]
fn wire_kind(kind: SqlType) -> Kind {
  match kind {
    SqlType::Unknown => Kind::Str,
    SqlType::Date | SqlType::Time | SqlType::Timestamp | SqlType::TimestampTz => Kind::Int,
    SqlType::Interval => Kind::Duration,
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
    // A user routine has no TiKV signature; compilation below rejects it.
    ExprNode::SqlUdf(_) => SqlType::Unknown,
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
    field_type: Some(storage_field_type(kind)),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  }
}

/// Builds one scalar function call with an explicit return type.
fn scalar(sig: ScalarFuncSig, ret_kind: SqlType, child_li: Vec<tipb::Expr>) -> tipb::Expr {
  scalar_with_field(sig, child_li, storage_field_type(ret_kind))
}

/// Builds one scalar function call with an explicit wire field type.
fn scalar_with_field(
  sig: ScalarFuncSig,
  child_li: Vec<tipb::Expr>,
  field: tipb::FieldType,
) -> tipb::Expr {
  tipb::Expr {
    tp: ExprType::ScalarFunc as i32,
    val: Vec::new(),
    child_li,
    sig: sig as i32,
    field_type: Some(field),
    rpn_arg_len: 0,
    has_distinct: false,
    order_by_li: Vec::new(),
    agg_func_mode: 0,
  }
}

/// Maps a SQL type onto the TiPB `FieldType` wire encoding.
pub fn column_ref(slot: u32, kind: SqlType) -> tipb::Expr {
  tipb::Expr {
    tp: ExprType::ColumnRef as i32,
    val: encode_i64(i64::from(slot)).to_vec(),
    child_li: Vec::new(),
    sig: 0,
    field_type: Some(storage_field_type(kind)),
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
