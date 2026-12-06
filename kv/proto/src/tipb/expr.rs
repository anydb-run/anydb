//! Expression trees and their scalar function signatures.

use prost::Message;

use super::{AggFunctionMode, sig::ScalarFuncSig};

/// Runtime type and metadata of an expression.
#[derive(Clone, PartialEq, Message)]
pub struct FieldType {
  /// MySQL type code.
  #[prost(int32, tag = "1")]
  pub tp: i32,
  /// Column flags.
  #[prost(uint32, tag = "2")]
  pub flag: u32,
  /// Display length.
  #[prost(int32, tag = "3")]
  pub flen: i32,
  /// Decimal digits.
  #[prost(int32, tag = "4")]
  pub decimal: i32,
  /// Collation identifier.
  #[prost(int32, tag = "5")]
  pub collate: i32,
  /// Character set name.
  #[prost(string, tag = "6")]
  pub charset: String,
  /// Enum or set members.
  #[prost(string, repeated, tag = "7")]
  pub elem_li: Vec<String>,
  /// Whether the value is an array.
  #[prost(bool, tag = "8")]
  pub array: bool,
}

/// Expression types accepted by [`Expr`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ExprType {
  /// `Null` in the upstream enum.
  Null = 0,
  /// `Int64` in the upstream enum.
  Int64 = 1,
  /// `Uint64` in the upstream enum.
  Uint64 = 2,
  /// `Float32` in the upstream enum.
  Float32 = 3,
  /// `Float64` in the upstream enum.
  Float64 = 4,
  /// `String` in the upstream enum.
  String = 5,
  /// `Bytes` in the upstream enum.
  Bytes = 6,
  /// `MysqlBit` in the upstream enum.
  MysqlBit = 101,
  /// `MysqlDecimal` in the upstream enum.
  MysqlDecimal = 102,
  /// `MysqlDuration` in the upstream enum.
  MysqlDuration = 103,
  /// `MysqlEnum` in the upstream enum.
  MysqlEnum = 104,
  /// `MysqlHex` in the upstream enum.
  MysqlHex = 105,
  /// `MysqlSet` in the upstream enum.
  MysqlSet = 106,
  /// `MysqlTime` in the upstream enum.
  MysqlTime = 107,
  /// `MysqlJson` in the upstream enum.
  MysqlJson = 108,
  /// `TiDBVectorFloat32` in the upstream enum.
  TiDbvectorFloat32 = 121,
  /// `ValueList` in the upstream enum.
  ValueList = 151,
  /// `ColumnRef` in the upstream enum.
  ColumnRef = 201,
  /// `Count` in the upstream enum.
  Count = 3001,
  /// `Sum` in the upstream enum.
  Sum = 3002,
  /// `Avg` in the upstream enum.
  Avg = 3003,
  /// `Min` in the upstream enum.
  Min = 3004,
  /// `Max` in the upstream enum.
  Max = 3005,
  /// `First` in the upstream enum.
  First = 3006,
  /// `GroupConcat` in the upstream enum.
  GroupConcat = 3007,
  /// `AggBitAnd` in the upstream enum.
  AggBitAnd = 3008,
  /// `AggBitOr` in the upstream enum.
  AggBitOr = 3009,
  /// `AggBitXor` in the upstream enum.
  AggBitXor = 3010,
  /// `Std` in the upstream enum.
  Std = 3011,
  /// `Stddev` in the upstream enum.
  Stddev = 3012,
  /// `StddevPop` in the upstream enum.
  StddevPop = 3013,
  /// `StddevSamp` in the upstream enum.
  StddevSamp = 3014,
  /// `VarPop` in the upstream enum.
  VarPop = 3015,
  /// `VarSamp` in the upstream enum.
  VarSamp = 3016,
  /// `Variance` in the upstream enum.
  Variance = 3017,
  /// `JsonArrayAgg` in the upstream enum.
  JsonArrayAgg = 3018,
  /// `JsonObjectAgg` in the upstream enum.
  JsonObjectAgg = 3019,
  /// `ApproxCountDistinct` in the upstream enum.
  ApproxCountDistinct = 3020,
  /// `RowNumber` in the upstream enum.
  RowNumber = 4001,
  /// `Rank` in the upstream enum.
  Rank = 4002,
  /// `DenseRank` in the upstream enum.
  DenseRank = 4003,
  /// `CumeDist` in the upstream enum.
  CumeDist = 4004,
  /// `PercentRank` in the upstream enum.
  PercentRank = 4005,
  /// `Ntile` in the upstream enum.
  Ntile = 4006,
  /// `Lead` in the upstream enum.
  Lead = 4007,
  /// `Lag` in the upstream enum.
  Lag = 4008,
  /// `FirstValue` in the upstream enum.
  FirstValue = 4009,
  /// `LastValue` in the upstream enum.
  LastValue = 4010,
  /// `NthValue` in the upstream enum.
  NthValue = 4011,
  /// `ScalarFunc` in the upstream enum.
  ScalarFunc = 10000,
}

/// One expression tree node.
#[derive(Clone, PartialEq, Message)]
pub struct Expr {
  /// Node type.
  #[prost(enumeration = "ExprType", tag = "1")]
  pub tp: i32,
  /// Encoded literal value.
  #[prost(bytes = "vec", tag = "2")]
  pub val: Vec<u8>,
  /// Child expressions.
  #[prost(message, repeated, tag = "3")]
  pub child_li: Vec<Expr>,
  /// Scalar function signature when `tp` is [`ExprType::ScalarFunc`].
  #[prost(enumeration = "ScalarFuncSig", tag = "4")]
  pub sig: i32,
  /// Result type.
  #[prost(message, optional, tag = "5")]
  pub field_type: Option<FieldType>,
  /// Number of RPN arguments consumed by this node.
  #[prost(uint32, tag = "6")]
  pub rpn_arg_len: u32,
  /// Whether the aggregate is distinct.
  #[prost(bool, tag = "7")]
  pub has_distinct: bool,
  /// Order by clause of an aggregate.
  #[prost(message, repeated, tag = "8")]
  pub order_by_li: Vec<ByItem>,
  /// Aggregation mode.
  #[prost(enumeration = "AggFunctionMode", tag = "9")]
  pub agg_func_mode: i32,
}

/// Expression sequence in reverse polish notation.
#[derive(Clone, PartialEq, Message)]
pub struct RpnExpr {
  /// RPN nodes.
  #[prost(message, repeated, tag = "1")]
  pub expr_li: Vec<Expr>,
}

/// One ordering or grouping item.
#[derive(Clone, PartialEq, Message)]
pub struct ByItem {
  /// Tree form expression.
  #[prost(message, optional, tag = "1")]
  pub expr: Option<Expr>,
  /// Descending order.
  #[prost(bool, tag = "2")]
  pub desc: bool,
  /// RPN form expression.
  #[prost(message, optional, tag = "3")]
  pub rpn_expr: Option<RpnExpr>,
}
