//! TiDB push-down messages mirrored from `tipb` at
//! `cf70966bef25e205cb845c19265301542d1238d1`.
//!
//! Only the messages a TiKV coprocessor client sends or decodes are checked
//! in. Field numbers follow the upstream `proto2` declarations exactly.

use prost::Message;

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

/// Scalar function signatures accepted by [`Expr`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum ScalarFuncSig {
  /// `Unspecified` in `expression.proto`.
  Unspecified = 0,
  /// `CastIntAsInt` in `expression.proto`.
  CastIntAsInt = 1,
  /// `CastIntAsReal` in `expression.proto`.
  CastIntAsReal = 2,
  /// `CastIntAsString` in `expression.proto`.
  CastIntAsString = 3,
  /// `CastIntAsDecimal` in `expression.proto`.
  CastIntAsDecimal = 4,
  /// `CastIntAsTime` in `expression.proto`.
  CastIntAsTime = 5,
  /// `CastIntAsDuration` in `expression.proto`.
  CastIntAsDuration = 6,
  /// `CastIntAsJson` in `expression.proto`.
  CastIntAsJson = 7,
  /// `CastRealAsInt` in `expression.proto`.
  CastRealAsInt = 10,
  /// `CastRealAsReal` in `expression.proto`.
  CastRealAsReal = 11,
  /// `CastRealAsString` in `expression.proto`.
  CastRealAsString = 12,
  /// `CastRealAsDecimal` in `expression.proto`.
  CastRealAsDecimal = 13,
  /// `CastRealAsTime` in `expression.proto`.
  CastRealAsTime = 14,
  /// `CastRealAsDuration` in `expression.proto`.
  CastRealAsDuration = 15,
  /// `CastRealAsJson` in `expression.proto`.
  CastRealAsJson = 16,
  /// `CastDecimalAsInt` in `expression.proto`.
  CastDecimalAsInt = 20,
  /// `CastDecimalAsReal` in `expression.proto`.
  CastDecimalAsReal = 21,
  /// `CastDecimalAsString` in `expression.proto`.
  CastDecimalAsString = 22,
  /// `CastDecimalAsDecimal` in `expression.proto`.
  CastDecimalAsDecimal = 23,
  /// `CastDecimalAsTime` in `expression.proto`.
  CastDecimalAsTime = 24,
  /// `CastDecimalAsDuration` in `expression.proto`.
  CastDecimalAsDuration = 25,
  /// `CastDecimalAsJson` in `expression.proto`.
  CastDecimalAsJson = 26,
  /// `CastStringAsInt` in `expression.proto`.
  CastStringAsInt = 30,
  /// `CastStringAsReal` in `expression.proto`.
  CastStringAsReal = 31,
  /// `CastStringAsString` in `expression.proto`.
  CastStringAsString = 32,
  /// `CastStringAsDecimal` in `expression.proto`.
  CastStringAsDecimal = 33,
  /// `CastStringAsTime` in `expression.proto`.
  CastStringAsTime = 34,
  /// `CastStringAsDuration` in `expression.proto`.
  CastStringAsDuration = 35,
  /// `CastStringAsJson` in `expression.proto`.
  CastStringAsJson = 36,
  /// `CastTimeAsInt` in `expression.proto`.
  CastTimeAsInt = 40,
  /// `CastTimeAsReal` in `expression.proto`.
  CastTimeAsReal = 41,
  /// `CastTimeAsString` in `expression.proto`.
  CastTimeAsString = 42,
  /// `CastTimeAsDecimal` in `expression.proto`.
  CastTimeAsDecimal = 43,
  /// `CastTimeAsTime` in `expression.proto`.
  CastTimeAsTime = 44,
  /// `CastTimeAsDuration` in `expression.proto`.
  CastTimeAsDuration = 45,
  /// `CastTimeAsJson` in `expression.proto`.
  CastTimeAsJson = 46,
  /// `CastDurationAsInt` in `expression.proto`.
  CastDurationAsInt = 50,
  /// `CastDurationAsReal` in `expression.proto`.
  CastDurationAsReal = 51,
  /// `CastDurationAsString` in `expression.proto`.
  CastDurationAsString = 52,
  /// `CastDurationAsDecimal` in `expression.proto`.
  CastDurationAsDecimal = 53,
  /// `CastDurationAsTime` in `expression.proto`.
  CastDurationAsTime = 54,
  /// `CastDurationAsDuration` in `expression.proto`.
  CastDurationAsDuration = 55,
  /// `CastDurationAsJson` in `expression.proto`.
  CastDurationAsJson = 56,
  /// `CastJsonAsInt` in `expression.proto`.
  CastJsonAsInt = 60,
  /// `CastJsonAsReal` in `expression.proto`.
  CastJsonAsReal = 61,
  /// `CastJsonAsString` in `expression.proto`.
  CastJsonAsString = 62,
  /// `CastJsonAsDecimal` in `expression.proto`.
  CastJsonAsDecimal = 63,
  /// `CastJsonAsTime` in `expression.proto`.
  CastJsonAsTime = 64,
  /// `CastJsonAsDuration` in `expression.proto`.
  CastJsonAsDuration = 65,
  /// `CastJsonAsJson` in `expression.proto`.
  CastJsonAsJson = 66,
  /// `CoalesceInt` in `expression.proto`.
  CoalesceInt = 4201,
  /// `CoalesceReal` in `expression.proto`.
  CoalesceReal = 4202,
  /// `CoalesceDecimal` in `expression.proto`.
  CoalesceDecimal = 4203,
  /// `CoalesceString` in `expression.proto`.
  CoalesceString = 4204,
  /// `CoalesceTime` in `expression.proto`.
  CoalesceTime = 4205,
  /// `CoalesceDuration` in `expression.proto`.
  CoalesceDuration = 4206,
  /// `CoalesceJson` in `expression.proto`.
  CoalesceJson = 4207,
  /// `LTInt` in `expression.proto`.
  Ltint = 100,
  /// `LTReal` in `expression.proto`.
  Ltreal = 101,
  /// `LTDecimal` in `expression.proto`.
  Ltdecimal = 102,
  /// `LTString` in `expression.proto`.
  Ltstring = 103,
  /// `LTTime` in `expression.proto`.
  Lttime = 104,
  /// `LTDuration` in `expression.proto`.
  Ltduration = 105,
  /// `LTJson` in `expression.proto`.
  Ltjson = 106,
  /// `LEInt` in `expression.proto`.
  Leint = 110,
  /// `LEReal` in `expression.proto`.
  Lereal = 111,
  /// `LEDecimal` in `expression.proto`.
  Ledecimal = 112,
  /// `LEString` in `expression.proto`.
  Lestring = 113,
  /// `LETime` in `expression.proto`.
  Letime = 114,
  /// `LEDuration` in `expression.proto`.
  Leduration = 115,
  /// `LEJson` in `expression.proto`.
  Lejson = 116,
  /// `GTInt` in `expression.proto`.
  Gtint = 120,
  /// `GTReal` in `expression.proto`.
  Gtreal = 121,
  /// `GTDecimal` in `expression.proto`.
  Gtdecimal = 122,
  /// `GTString` in `expression.proto`.
  Gtstring = 123,
  /// `GTTime` in `expression.proto`.
  Gttime = 124,
  /// `GTDuration` in `expression.proto`.
  Gtduration = 125,
  /// `GTJson` in `expression.proto`.
  Gtjson = 126,
  /// `GreatestInt` in `expression.proto`.
  GreatestInt = 4215,
  /// `GreatestReal` in `expression.proto`.
  GreatestReal = 4216,
  /// `GreatestDecimal` in `expression.proto`.
  GreatestDecimal = 4217,
  /// `GreatestString` in `expression.proto`.
  GreatestString = 4218,
  /// `GreatestTime` in `expression.proto`.
  GreatestTime = 4219,
  /// `LeastInt` in `expression.proto`.
  LeastInt = 4220,
  /// `LeastReal` in `expression.proto`.
  LeastReal = 4221,
  /// `LeastDecimal` in `expression.proto`.
  LeastDecimal = 4222,
  /// `LeastString` in `expression.proto`.
  LeastString = 4223,
  /// `LeastTime` in `expression.proto`.
  LeastTime = 4224,
  /// `IntervalInt` in `expression.proto`.
  IntervalInt = 4225,
  /// `IntervalReal` in `expression.proto`.
  IntervalReal = 4226,
  /// `GEInt` in `expression.proto`.
  Geint = 130,
  /// `GEReal` in `expression.proto`.
  Gereal = 131,
  /// `GEDecimal` in `expression.proto`.
  Gedecimal = 132,
  /// `GEString` in `expression.proto`.
  Gestring = 133,
  /// `GETime` in `expression.proto`.
  Getime = 134,
  /// `GEDuration` in `expression.proto`.
  Geduration = 135,
  /// `GEJson` in `expression.proto`.
  Gejson = 136,
  /// `EQInt` in `expression.proto`.
  Eqint = 140,
  /// `EQReal` in `expression.proto`.
  Eqreal = 141,
  /// `EQDecimal` in `expression.proto`.
  Eqdecimal = 142,
  /// `EQString` in `expression.proto`.
  Eqstring = 143,
  /// `EQTime` in `expression.proto`.
  Eqtime = 144,
  /// `EQDuration` in `expression.proto`.
  Eqduration = 145,
  /// `EQJson` in `expression.proto`.
  Eqjson = 146,
  /// `NEInt` in `expression.proto`.
  Neint = 150,
  /// `NEReal` in `expression.proto`.
  Nereal = 151,
  /// `NEDecimal` in `expression.proto`.
  Nedecimal = 152,
  /// `NEString` in `expression.proto`.
  Nestring = 153,
  /// `NETime` in `expression.proto`.
  Netime = 154,
  /// `NEDuration` in `expression.proto`.
  Neduration = 155,
  /// `NEJson` in `expression.proto`.
  Nejson = 156,
  /// `NullEQInt` in `expression.proto`.
  NullEqint = 160,
  /// `NullEQReal` in `expression.proto`.
  NullEqreal = 161,
  /// `NullEQDecimal` in `expression.proto`.
  NullEqdecimal = 162,
  /// `NullEQString` in `expression.proto`.
  NullEqstring = 163,
  /// `NullEQTime` in `expression.proto`.
  NullEqtime = 164,
  /// `NullEQDuration` in `expression.proto`.
  NullEqduration = 165,
  /// `NullEQJson` in `expression.proto`.
  NullEqjson = 166,
  /// `PlusReal` in `expression.proto`.
  PlusReal = 200,
  /// `PlusDecimal` in `expression.proto`.
  PlusDecimal = 201,
  /// `PlusInt` in `expression.proto`.
  PlusInt = 203,
  /// `MinusReal` in `expression.proto`.
  MinusReal = 204,
  /// `MinusDecimal` in `expression.proto`.
  MinusDecimal = 205,
  /// `MinusInt` in `expression.proto`.
  MinusInt = 207,
  /// `MultiplyReal` in `expression.proto`.
  MultiplyReal = 208,
  /// `MultiplyDecimal` in `expression.proto`.
  MultiplyDecimal = 209,
  /// `MultiplyInt` in `expression.proto`.
  MultiplyInt = 210,
  /// `DivideReal` in `expression.proto`.
  DivideReal = 211,
  /// `DivideDecimal` in `expression.proto`.
  DivideDecimal = 212,
  /// `IntDivideInt` in `expression.proto`.
  IntDivideInt = 213,
  /// `IntDivideDecimal` in `expression.proto`.
  IntDivideDecimal = 214,
  /// `ModReal` in `expression.proto`.
  ModReal = 215,
  /// `ModDecimal` in `expression.proto`.
  ModDecimal = 216,
  /// `ModInt` in `expression.proto`.
  ModInt = 217,
  /// `MultiplyIntUnsigned` in `expression.proto`.
  MultiplyIntUnsigned = 218,
  /// `PlusIntUnsignedUnsigned` in `expression.proto`.
  PlusIntUnsignedUnsigned = 219,
  /// `PlusIntUnsignedSigned` in `expression.proto`.
  PlusIntUnsignedSigned = 220,
  /// `PlusIntSignedUnsigned` in `expression.proto`.
  PlusIntSignedUnsigned = 221,
  /// `PlusIntSignedSigned` in `expression.proto`.
  PlusIntSignedSigned = 222,
  /// `ModIntUnsignedUnsigned` in `expression.proto`.
  ModIntUnsignedUnsigned = 223,
  /// `ModIntUnsignedSigned` in `expression.proto`.
  ModIntUnsignedSigned = 224,
  /// `ModIntSignedUnsigned` in `expression.proto`.
  ModIntSignedUnsigned = 225,
  /// `ModIntSignedSigned` in `expression.proto`.
  ModIntSignedSigned = 226,
  /// `MinusIntUnsignedUnsigned` in `expression.proto`.
  MinusIntUnsignedUnsigned = 227,
  /// `MinusIntUnsignedSigned` in `expression.proto`.
  MinusIntUnsignedSigned = 228,
  /// `MinusIntSignedUnsigned` in `expression.proto`.
  MinusIntSignedUnsigned = 229,
  /// `MinusIntSignedSigned` in `expression.proto`.
  MinusIntSignedSigned = 230,
  /// `MinusIntForcedUnsignedUnsigned` in `expression.proto`.
  MinusIntForcedUnsignedUnsigned = 231,
  /// `MinusIntForcedUnsignedSigned` in `expression.proto`.
  MinusIntForcedUnsignedSigned = 232,
  /// `MinusIntForcedSignedUnsigned` in `expression.proto`.
  MinusIntForcedSignedUnsigned = 233,
  /// `IntDivideIntUnsignedUnsigned` in `expression.proto`.
  IntDivideIntUnsignedUnsigned = 234,
  /// `IntDivideIntUnsignedSigned` in `expression.proto`.
  IntDivideIntUnsignedSigned = 235,
  /// `IntDivideIntSignedSigned` in `expression.proto`.
  IntDivideIntSignedSigned = 236,
  /// `IntDivideIntSignedUnsigned` in `expression.proto`.
  IntDivideIntSignedUnsigned = 237,
  /// `AbsInt` in `expression.proto`.
  AbsInt = 2101,
  /// `AbsUInt` in `expression.proto`.
  AbsUint = 2102,
  /// `AbsReal` in `expression.proto`.
  AbsReal = 2103,
  /// `AbsDecimal` in `expression.proto`.
  AbsDecimal = 2104,
  /// `CeilIntToDec` in `expression.proto`.
  CeilIntToDec = 2105,
  /// `CeilIntToInt` in `expression.proto`.
  CeilIntToInt = 2106,
  /// `CeilDecToInt` in `expression.proto`.
  CeilDecToInt = 2107,
  /// `CeilDecToDec` in `expression.proto`.
  CeilDecToDec = 2108,
  /// `CeilReal` in `expression.proto`.
  CeilReal = 2109,
  /// `FloorIntToDec` in `expression.proto`.
  FloorIntToDec = 2110,
  /// `FloorIntToInt` in `expression.proto`.
  FloorIntToInt = 2111,
  /// `FloorDecToInt` in `expression.proto`.
  FloorDecToInt = 2112,
  /// `FloorDecToDec` in `expression.proto`.
  FloorDecToDec = 2113,
  /// `FloorReal` in `expression.proto`.
  FloorReal = 2114,
  /// `RoundReal` in `expression.proto`.
  RoundReal = 2121,
  /// `RoundInt` in `expression.proto`.
  RoundInt = 2122,
  /// `RoundDec` in `expression.proto`.
  RoundDec = 2123,
  /// `RoundWithFracReal` in `expression.proto`.
  RoundWithFracReal = 2124,
  /// `RoundWithFracInt` in `expression.proto`.
  RoundWithFracInt = 2125,
  /// `RoundWithFracDec` in `expression.proto`.
  RoundWithFracDec = 2126,
  /// `Log1Arg` in `expression.proto`.
  Log1Arg = 2131,
  /// `Log2Args` in `expression.proto`.
  Log2Args = 2132,
  /// `Log2` in `expression.proto`.
  Log2 = 2133,
  /// `Log10` in `expression.proto`.
  Log10 = 2134,
  /// `Rand` in `expression.proto`.
  Rand = 2135,
  /// `RandWithSeedFirstGen` in `expression.proto`.
  RandWithSeedFirstGen = 2136,
  /// `Pow` in `expression.proto`.
  Pow = 2137,
  /// `Conv` in `expression.proto`.
  Conv = 2138,
  /// `CRC32` in `expression.proto`.
  Crc32 = 2139,
  /// `Sign` in `expression.proto`.
  Sign = 2140,
  /// `Sqrt` in `expression.proto`.
  Sqrt = 2141,
  /// `Acos` in `expression.proto`.
  Acos = 2142,
  /// `Asin` in `expression.proto`.
  Asin = 2143,
  /// `Atan1Arg` in `expression.proto`.
  Atan1Arg = 2144,
  /// `Atan2Args` in `expression.proto`.
  Atan2Args = 2145,
  /// `Cos` in `expression.proto`.
  Cos = 2146,
  /// `Cot` in `expression.proto`.
  Cot = 2147,
  /// `Degrees` in `expression.proto`.
  Degrees = 2148,
  /// `Exp` in `expression.proto`.
  Exp = 2149,
  /// `PI` in `expression.proto`.
  Pi = 2150,
  /// `Radians` in `expression.proto`.
  Radians = 2151,
  /// `Sin` in `expression.proto`.
  Sin = 2152,
  /// `Tan` in `expression.proto`.
  Tan = 2153,
  /// `TruncateInt` in `expression.proto`.
  TruncateInt = 2154,
  /// `TruncateReal` in `expression.proto`.
  TruncateReal = 2155,
  /// `TruncateDecimal` in `expression.proto`.
  TruncateDecimal = 2156,
  /// `TruncateUint` in `expression.proto`.
  TruncateUint = 2157,
  /// `LogicalAnd` in `expression.proto`.
  LogicalAnd = 3101,
  /// `LogicalOr` in `expression.proto`.
  LogicalOr = 3102,
  /// `LogicalXor` in `expression.proto`.
  LogicalXor = 3103,
  /// `UnaryNotInt` in `expression.proto`.
  UnaryNotInt = 3104,
  /// `UnaryNotDecimal` in `expression.proto`.
  UnaryNotDecimal = 3105,
  /// `UnaryNotReal` in `expression.proto`.
  UnaryNotReal = 3106,
  /// `UnaryNotJSON` in `expression.proto`.
  UnaryNotJson = 3107,
  /// `UnaryMinusInt` in `expression.proto`.
  UnaryMinusInt = 3108,
  /// `UnaryMinusReal` in `expression.proto`.
  UnaryMinusReal = 3109,
  /// `UnaryMinusDecimal` in `expression.proto`.
  UnaryMinusDecimal = 3110,
  /// `DecimalIsNull` in `expression.proto`.
  DecimalIsNull = 3111,
  /// `DurationIsNull` in `expression.proto`.
  DurationIsNull = 3112,
  /// `RealIsNull` in `expression.proto`.
  RealIsNull = 3113,
  /// `StringIsNull` in `expression.proto`.
  StringIsNull = 3114,
  /// `TimeIsNull` in `expression.proto`.
  TimeIsNull = 3115,
  /// `IntIsNull` in `expression.proto`.
  IntIsNull = 3116,
  /// `JsonIsNull` in `expression.proto`.
  JsonIsNull = 3117,
  /// `BitAndSig` in `expression.proto`.
  BitAndSig = 3118,
  /// `BitOrSig` in `expression.proto`.
  BitOrSig = 3119,
  /// `BitXorSig` in `expression.proto`.
  BitXorSig = 3120,
  /// `BitNegSig` in `expression.proto`.
  BitNegSig = 3121,
  /// `IntIsTrue` in `expression.proto`.
  IntIsTrue = 3122,
  /// `RealIsTrue` in `expression.proto`.
  RealIsTrue = 3123,
  /// `DecimalIsTrue` in `expression.proto`.
  DecimalIsTrue = 3124,
  /// `IntIsFalse` in `expression.proto`.
  IntIsFalse = 3125,
  /// `RealIsFalse` in `expression.proto`.
  RealIsFalse = 3126,
  /// `DecimalIsFalse` in `expression.proto`.
  DecimalIsFalse = 3127,
  /// `LeftShift` in `expression.proto`.
  LeftShift = 3129,
  /// `RightShift` in `expression.proto`.
  RightShift = 3130,
  /// `IntIsTrueWithNull` in `expression.proto`.
  IntIsTrueWithNull = 3142,
  /// `RealIsTrueWithNull` in `expression.proto`.
  RealIsTrueWithNull = 3143,
  /// `DecimalIsTrueWithNull` in `expression.proto`.
  DecimalIsTrueWithNull = 3144,
  /// `IntIsFalseWithNull` in `expression.proto`.
  IntIsFalseWithNull = 3145,
  /// `RealIsFalseWithNull` in `expression.proto`.
  RealIsFalseWithNull = 3146,
  /// `DecimalIsFalseWithNull` in `expression.proto`.
  DecimalIsFalseWithNull = 3147,
  /// `BitCount` in `expression.proto`.
  BitCount = 3128,
  /// `GetParamString` in `expression.proto`.
  GetParamString = 3131,
  /// `GetVar` in `expression.proto`.
  GetVar = 3132,
  /// `RowSig` in `expression.proto`.
  RowSig = 3133,
  /// `SetVar` in `expression.proto`.
  SetVar = 3134,
  /// `ValuesDecimal` in `expression.proto`.
  ValuesDecimal = 3135,
  /// `ValuesDuration` in `expression.proto`.
  ValuesDuration = 3136,
  /// `ValuesInt` in `expression.proto`.
  ValuesInt = 3137,
  /// `ValuesJSON` in `expression.proto`.
  ValuesJson = 3138,
  /// `ValuesReal` in `expression.proto`.
  ValuesReal = 3139,
  /// `ValuesString` in `expression.proto`.
  ValuesString = 3140,
  /// `ValuesTime` in `expression.proto`.
  ValuesTime = 3141,
  /// `InInt` in `expression.proto`.
  InInt = 4001,
  /// `InReal` in `expression.proto`.
  InReal = 4002,
  /// `InDecimal` in `expression.proto`.
  InDecimal = 4003,
  /// `InString` in `expression.proto`.
  InString = 4004,
  /// `InTime` in `expression.proto`.
  InTime = 4005,
  /// `InDuration` in `expression.proto`.
  InDuration = 4006,
  /// `InJson` in `expression.proto`.
  InJson = 4007,
  /// `IfNullInt` in `expression.proto`.
  IfNullInt = 4101,
  /// `IfNullReal` in `expression.proto`.
  IfNullReal = 4102,
  /// `IfNullDecimal` in `expression.proto`.
  IfNullDecimal = 4103,
  /// `IfNullString` in `expression.proto`.
  IfNullString = 4104,
  /// `IfNullTime` in `expression.proto`.
  IfNullTime = 4105,
  /// `IfNullDuration` in `expression.proto`.
  IfNullDuration = 4106,
  /// `IfInt` in `expression.proto`.
  IfInt = 4107,
  /// `IfReal` in `expression.proto`.
  IfReal = 4108,
  /// `IfDecimal` in `expression.proto`.
  IfDecimal = 4109,
  /// `IfString` in `expression.proto`.
  IfString = 4110,
  /// `IfTime` in `expression.proto`.
  IfTime = 4111,
  /// `IfDuration` in `expression.proto`.
  IfDuration = 4112,
  /// `IfNullJson` in `expression.proto`.
  IfNullJson = 4113,
  /// `IfJson` in `expression.proto`.
  IfJson = 4114,
  /// `CaseWhenInt` in `expression.proto`.
  CaseWhenInt = 4208,
  /// `CaseWhenReal` in `expression.proto`.
  CaseWhenReal = 4209,
  /// `CaseWhenDecimal` in `expression.proto`.
  CaseWhenDecimal = 4210,
  /// `CaseWhenString` in `expression.proto`.
  CaseWhenString = 4211,
  /// `CaseWhenTime` in `expression.proto`.
  CaseWhenTime = 4212,
  /// `CaseWhenDuration` in `expression.proto`.
  CaseWhenDuration = 4213,
  /// `CaseWhenJson` in `expression.proto`.
  CaseWhenJson = 4214,
  /// `AesDecrypt` in `expression.proto`.
  AesDecrypt = 4501,
  /// `AesEncrypt` in `expression.proto`.
  AesEncrypt = 4502,
  /// `Compress` in `expression.proto`.
  Compress = 4503,
  /// `MD5` in `expression.proto`.
  Md5 = 4504,
  /// `Password` in `expression.proto`.
  Password = 4505,
  /// `RandomBytes` in `expression.proto`.
  RandomBytes = 4506,
  /// `SHA1` in `expression.proto`.
  Sha1 = 4507,
  /// `SHA2` in `expression.proto`.
  Sha2 = 4508,
  /// `Uncompress` in `expression.proto`.
  Uncompress = 4509,
  /// `UncompressedLength` in `expression.proto`.
  UncompressedLength = 4510,
  /// `AesDecryptIV` in `expression.proto`.
  AesDecryptIv = 4511,
  /// `AesEncryptIV` in `expression.proto`.
  AesEncryptIv = 4512,
  /// `Encode` in `expression.proto`.
  Encode = 4513,
  /// `Decode` in `expression.proto`.
  Decode = 4514,
  /// `SM3` in `expression.proto`.
  Sm3 = 4515,
  /// `Database` in `expression.proto`.
  Database = 4521,
  /// `FoundRows` in `expression.proto`.
  FoundRows = 4522,
  /// `CurrentUser` in `expression.proto`.
  CurrentUser = 4523,
  /// `User` in `expression.proto`.
  User = 4524,
  /// `ConnectionID` in `expression.proto`.
  ConnectionId = 4525,
  /// `LastInsertID` in `expression.proto`.
  LastInsertId = 4526,
  /// `LastInsertIDWithID` in `expression.proto`.
  LastInsertIdwithId = 4527,
  /// `Version` in `expression.proto`.
  Version = 4528,
  /// `TiDBVersion` in `expression.proto`.
  TiDbversion = 4529,
  /// `RowCount` in `expression.proto`.
  RowCount = 4530,
  /// `Sleep` in `expression.proto`.
  Sleep = 4551,
  /// `Lock` in `expression.proto`.
  Lock = 4552,
  /// `ReleaseLock` in `expression.proto`.
  ReleaseLock = 4553,
  /// `DecimalAnyValue` in `expression.proto`.
  DecimalAnyValue = 4554,
  /// `DurationAnyValue` in `expression.proto`.
  DurationAnyValue = 4555,
  /// `IntAnyValue` in `expression.proto`.
  IntAnyValue = 4556,
  /// `JSONAnyValue` in `expression.proto`.
  JsonanyValue = 4557,
  /// `RealAnyValue` in `expression.proto`.
  RealAnyValue = 4558,
  /// `StringAnyValue` in `expression.proto`.
  StringAnyValue = 4559,
  /// `TimeAnyValue` in `expression.proto`.
  TimeAnyValue = 4560,
  /// `InetAton` in `expression.proto`.
  InetAton = 4561,
  /// `InetNtoa` in `expression.proto`.
  InetNtoa = 4562,
  /// `Inet6Aton` in `expression.proto`.
  Inet6Aton = 4563,
  /// `Inet6Ntoa` in `expression.proto`.
  Inet6Ntoa = 4564,
  /// `IsIPv4` in `expression.proto`.
  IsIpv4 = 4565,
  /// `IsIPv4Compat` in `expression.proto`.
  IsIpv4Compat = 4566,
  /// `IsIPv4Mapped` in `expression.proto`.
  IsIpv4Mapped = 4567,
  /// `IsIPv6` in `expression.proto`.
  IsIpv6 = 4568,
  /// `UUID` in `expression.proto`.
  Uuid = 4569,
  /// `VitessHash` in `expression.proto`.
  VitessHash = 4570,
  /// `IsUUID` in `expression.proto`.
  IsUuid = 4571,
  /// `TiDBShard` in `expression.proto`.
  TiDbshard = 4572,
  /// `GroupingSig` in `expression.proto`.
  GroupingSig = 4573,
  /// `IlikeSig` in `expression.proto`.
  IlikeSig = 4309,
  /// `LikeSig` in `expression.proto`.
  LikeSig = 4310,
  /// `RegexpSig` in `expression.proto`.
  RegexpSig = 4311,
  /// `RegexpUTF8Sig` in `expression.proto`.
  RegexpUtf8Sig = 4312,
  /// `RegexpLikeSig` in `expression.proto`.
  RegexpLikeSig = 4313,
  /// `RegexpLikeUTF8Sig` in `expression.proto`.
  RegexpLikeUtf8Sig = 4314,
  /// `RegexpInStrSig` in `expression.proto`.
  RegexpInStrSig = 4315,
  /// `RegexpInStrUTF8Sig` in `expression.proto`.
  RegexpInStrUtf8Sig = 4316,
  /// `RegexpReplaceSig` in `expression.proto`.
  RegexpReplaceSig = 4317,
  /// `RegexpReplaceUTF8Sig` in `expression.proto`.
  RegexpReplaceUtf8Sig = 4318,
  /// `RegexpSubstrSig` in `expression.proto`.
  RegexpSubstrSig = 4319,
  /// `RegexpSubstrUTF8Sig` in `expression.proto`.
  RegexpSubstrUtf8Sig = 4320,
  /// `JsonExtractSig` in `expression.proto`.
  JsonExtractSig = 5001,
  /// `JsonUnquoteSig` in `expression.proto`.
  JsonUnquoteSig = 5002,
  /// `JsonTypeSig` in `expression.proto`.
  JsonTypeSig = 5003,
  /// `JsonSetSig` in `expression.proto`.
  JsonSetSig = 5004,
  /// `JsonInsertSig` in `expression.proto`.
  JsonInsertSig = 5005,
  /// `JsonReplaceSig` in `expression.proto`.
  JsonReplaceSig = 5006,
  /// `JsonRemoveSig` in `expression.proto`.
  JsonRemoveSig = 5007,
  /// `JsonMergeSig` in `expression.proto`.
  JsonMergeSig = 5008,
  /// `JsonObjectSig` in `expression.proto`.
  JsonObjectSig = 5009,
  /// `JsonArraySig` in `expression.proto`.
  JsonArraySig = 5010,
  /// `JsonValidJsonSig` in `expression.proto`.
  JsonValidJsonSig = 5011,
  /// `JsonContainsSig` in `expression.proto`.
  JsonContainsSig = 5012,
  /// `JsonArrayAppendSig` in `expression.proto`.
  JsonArrayAppendSig = 5013,
  /// `JsonArrayInsertSig` in `expression.proto`.
  JsonArrayInsertSig = 5014,
  /// `JsonMergePatchSig` in `expression.proto`.
  JsonMergePatchSig = 5015,
  /// `JsonMergePreserveSig` in `expression.proto`.
  JsonMergePreserveSig = 5016,
  /// `JsonContainsPathSig` in `expression.proto`.
  JsonContainsPathSig = 5017,
  /// `JsonPrettySig` in `expression.proto`.
  JsonPrettySig = 5018,
  /// `JsonQuoteSig` in `expression.proto`.
  JsonQuoteSig = 5019,
  /// `JsonSearchSig` in `expression.proto`.
  JsonSearchSig = 5020,
  /// `JsonStorageSizeSig` in `expression.proto`.
  JsonStorageSizeSig = 5021,
  /// `JsonDepthSig` in `expression.proto`.
  JsonDepthSig = 5022,
  /// `JsonKeysSig` in `expression.proto`.
  JsonKeysSig = 5023,
  /// `JsonLengthSig` in `expression.proto`.
  JsonLengthSig = 5024,
  /// `JsonKeys2ArgsSig` in `expression.proto`.
  JsonKeys2ArgsSig = 5025,
  /// `JsonValidStringSig` in `expression.proto`.
  JsonValidStringSig = 5026,
  /// `JsonValidOthersSig` in `expression.proto`.
  JsonValidOthersSig = 5027,
  /// `JsonStorageFreeSig` in `expression.proto`.
  JsonStorageFreeSig = 5028,
  /// `JsonMemberOfSig` in `expression.proto`.
  JsonMemberOfSig = 5029,
  /// `VecAsTextSig` in `expression.proto`.
  VecAsTextSig = 5110,
  /// `VecFromTextSig` in `expression.proto`.
  VecFromTextSig = 5111,
  /// `VecDimsSig` in `expression.proto`.
  VecDimsSig = 5112,
  /// `VecL1DistanceSig` in `expression.proto`.
  VecL1DistanceSig = 5113,
  /// `VecL2DistanceSig` in `expression.proto`.
  VecL2DistanceSig = 5114,
  /// `VecNegativeInnerProductSig` in `expression.proto`.
  VecNegativeInnerProductSig = 5115,
  /// `VecCosineDistanceSig` in `expression.proto`.
  VecCosineDistanceSig = 5116,
  /// `VecL2NormSig` in `expression.proto`.
  VecL2NormSig = 5117,
  /// `CastStringAsVectorFloat32` in `expression.proto`.
  CastStringAsVectorFloat32 = 5180,
  /// `CastVectorFloat32AsInt` in `expression.proto`.
  CastVectorFloat32AsInt = 5181,
  /// `CastVectorFloat32AsReal` in `expression.proto`.
  CastVectorFloat32AsReal = 5182,
  /// `CastVectorFloat32AsString` in `expression.proto`.
  CastVectorFloat32AsString = 5183,
  /// `CastVectorFloat32AsDecimal` in `expression.proto`.
  CastVectorFloat32AsDecimal = 5184,
  /// `CastVectorFloat32AsTime` in `expression.proto`.
  CastVectorFloat32AsTime = 5185,
  /// `CastVectorFloat32AsDuration` in `expression.proto`.
  CastVectorFloat32AsDuration = 5186,
  /// `CastVectorFloat32AsJson` in `expression.proto`.
  CastVectorFloat32AsJson = 5187,
  /// `CastVectorFloat32AsVectorFloat32` in `expression.proto`.
  CastVectorFloat32AsVectorFloat32 = 5188,
  /// `PlusVectorFloat32` in `expression.proto`.
  PlusVectorFloat32 = 5141,
  /// `MinusVectorFloat32` in `expression.proto`.
  MinusVectorFloat32 = 5142,
  /// `MultiplyVectorFloat32` in `expression.proto`.
  MultiplyVectorFloat32 = 5143,
  /// `VectorFloat32AnyValue` in `expression.proto`.
  VectorFloat32AnyValue = 5144,
  /// `CoalesceVectorFloat32` in `expression.proto`.
  CoalesceVectorFloat32 = 5145,
  /// `LTVectorFloat32` in `expression.proto`.
  LtvectorFloat32 = 5146,
  /// `LEVectorFloat32` in `expression.proto`.
  LevectorFloat32 = 5147,
  /// `GTVectorFloat32` in `expression.proto`.
  GtvectorFloat32 = 5148,
  /// `GreatestVectorFloat32` in `expression.proto`.
  GreatestVectorFloat32 = 5149,
  /// `LeastVectorFloat32` in `expression.proto`.
  LeastVectorFloat32 = 5150,
  /// `GEVectorFloat32` in `expression.proto`.
  GevectorFloat32 = 5151,
  /// `EQVectorFloat32` in `expression.proto`.
  EqvectorFloat32 = 5152,
  /// `NEVectorFloat32` in `expression.proto`.
  NevectorFloat32 = 5153,
  /// `NullEQVectorFloat32` in `expression.proto`.
  NullEqvectorFloat32 = 5154,
  /// `VectorFloat32IsNull` in `expression.proto`.
  VectorFloat32IsNull = 5155,
  /// `VectorFloat32IsTrue` in `expression.proto`.
  VectorFloat32IsTrue = 5156,
  /// `VectorFloat32IsFalse` in `expression.proto`.
  VectorFloat32IsFalse = 5157,
  /// `VectorFloat32IsTrueWithNull` in `expression.proto`.
  VectorFloat32IsTrueWithNull = 5158,
  /// `VectorFloat32IsFalseWithNull` in `expression.proto`.
  VectorFloat32IsFalseWithNull = 5159,
  /// `IfNullVectorFloat32` in `expression.proto`.
  IfNullVectorFloat32 = 5160,
  /// `IfVectorFloat32` in `expression.proto`.
  IfVectorFloat32 = 5161,
  /// `CaseWhenVectorFloat32` in `expression.proto`.
  CaseWhenVectorFloat32 = 5162,
  /// `DateFormatSig` in `expression.proto`.
  DateFormatSig = 6001,
  /// `DateLiteral` in `expression.proto`.
  DateLiteral = 6002,
  /// `DateDiff` in `expression.proto`.
  DateDiff = 6003,
  /// `NullTimeDiff` in `expression.proto`.
  NullTimeDiff = 6004,
  /// `TimeStringTimeDiff` in `expression.proto`.
  TimeStringTimeDiff = 6005,
  /// `DurationStringTimeDiff` in `expression.proto`.
  DurationStringTimeDiff = 6006,
  /// `DurationDurationTimeDiff` in `expression.proto`.
  DurationDurationTimeDiff = 6007,
  /// `StringTimeTimeDiff` in `expression.proto`.
  StringTimeTimeDiff = 6008,
  /// `StringDurationTimeDiff` in `expression.proto`.
  StringDurationTimeDiff = 6009,
  /// `StringStringTimeDiff` in `expression.proto`.
  StringStringTimeDiff = 6010,
  /// `TimeTimeTimeDiff` in `expression.proto`.
  TimeTimeTimeDiff = 6011,
  /// `Date` in `expression.proto`.
  Date = 6012,
  /// `Hour` in `expression.proto`.
  Hour = 6013,
  /// `Minute` in `expression.proto`.
  Minute = 6014,
  /// `Second` in `expression.proto`.
  Second = 6015,
  /// `MicroSecond` in `expression.proto`.
  MicroSecond = 6016,
  /// `Month` in `expression.proto`.
  Month = 6017,
  /// `MonthName` in `expression.proto`.
  MonthName = 6018,
  /// `NowWithArg` in `expression.proto`.
  NowWithArg = 6019,
  /// `NowWithoutArg` in `expression.proto`.
  NowWithoutArg = 6020,
  /// `DayName` in `expression.proto`.
  DayName = 6021,
  /// `DayOfMonth` in `expression.proto`.
  DayOfMonth = 6022,
  /// `DayOfWeek` in `expression.proto`.
  DayOfWeek = 6023,
  /// `DayOfYear` in `expression.proto`.
  DayOfYear = 6024,
  /// `WeekWithMode` in `expression.proto`.
  WeekWithMode = 6025,
  /// `WeekWithoutMode` in `expression.proto`.
  WeekWithoutMode = 6026,
  /// `WeekDay` in `expression.proto`.
  WeekDay = 6027,
  /// `WeekOfYear` in `expression.proto`.
  WeekOfYear = 6028,
  /// `Year` in `expression.proto`.
  Year = 6029,
  /// `YearWeekWithMode` in `expression.proto`.
  YearWeekWithMode = 6030,
  /// `YearWeekWithoutMode` in `expression.proto`.
  YearWeekWithoutMode = 6031,
  /// `GetFormat` in `expression.proto`.
  GetFormat = 6032,
  /// `SysDateWithFsp` in `expression.proto`.
  SysDateWithFsp = 6033,
  /// `SysDateWithoutFsp` in `expression.proto`.
  SysDateWithoutFsp = 6034,
  /// `CurrentDate` in `expression.proto`.
  CurrentDate = 6035,
  /// `CurrentTime0Arg` in `expression.proto`.
  CurrentTime0Arg = 6036,
  /// `CurrentTime1Arg` in `expression.proto`.
  CurrentTime1Arg = 6037,
  /// `Time` in `expression.proto`.
  Time = 6038,
  /// `TimeLiteral` in `expression.proto`.
  TimeLiteral = 6039,
  /// `UTCDate` in `expression.proto`.
  Utcdate = 6040,
  /// `UTCTimestampWithArg` in `expression.proto`.
  UtctimestampWithArg = 6041,
  /// `UTCTimestampWithoutArg` in `expression.proto`.
  UtctimestampWithoutArg = 6042,
  /// `AddDatetimeAndDuration` in `expression.proto`.
  AddDatetimeAndDuration = 6043,
  /// `AddDatetimeAndString` in `expression.proto`.
  AddDatetimeAndString = 6044,
  /// `AddTimeDateTimeNull` in `expression.proto`.
  AddTimeDateTimeNull = 6045,
  /// `AddStringAndDuration` in `expression.proto`.
  AddStringAndDuration = 6046,
  /// `AddStringAndString` in `expression.proto`.
  AddStringAndString = 6047,
  /// `AddTimeStringNull` in `expression.proto`.
  AddTimeStringNull = 6048,
  /// `AddDurationAndDuration` in `expression.proto`.
  AddDurationAndDuration = 6049,
  /// `AddDurationAndString` in `expression.proto`.
  AddDurationAndString = 6050,
  /// `AddTimeDurationNull` in `expression.proto`.
  AddTimeDurationNull = 6051,
  /// `AddDateAndDuration` in `expression.proto`.
  AddDateAndDuration = 6052,
  /// `AddDateAndString` in `expression.proto`.
  AddDateAndString = 6053,
  /// `SubDatetimeAndDuration` in `expression.proto`.
  SubDatetimeAndDuration = 6054,
  /// `SubDatetimeAndString` in `expression.proto`.
  SubDatetimeAndString = 6055,
  /// `SubTimeDateTimeNull` in `expression.proto`.
  SubTimeDateTimeNull = 6056,
  /// `SubStringAndDuration` in `expression.proto`.
  SubStringAndDuration = 6057,
  /// `SubStringAndString` in `expression.proto`.
  SubStringAndString = 6058,
  /// `SubTimeStringNull` in `expression.proto`.
  SubTimeStringNull = 6059,
  /// `SubDurationAndDuration` in `expression.proto`.
  SubDurationAndDuration = 6060,
  /// `SubDurationAndString` in `expression.proto`.
  SubDurationAndString = 6061,
  /// `SubTimeDurationNull` in `expression.proto`.
  SubTimeDurationNull = 6062,
  /// `SubDateAndDuration` in `expression.proto`.
  SubDateAndDuration = 6063,
  /// `SubDateAndString` in `expression.proto`.
  SubDateAndString = 6064,
  /// `UnixTimestampCurrent` in `expression.proto`.
  UnixTimestampCurrent = 6065,
  /// `UnixTimestampInt` in `expression.proto`.
  UnixTimestampInt = 6066,
  /// `UnixTimestampDec` in `expression.proto`.
  UnixTimestampDec = 6067,
  /// `ConvertTz` in `expression.proto`.
  ConvertTz = 6068,
  /// `MakeDate` in `expression.proto`.
  MakeDate = 6069,
  /// `MakeTime` in `expression.proto`.
  MakeTime = 6070,
  /// `PeriodAdd` in `expression.proto`.
  PeriodAdd = 6071,
  /// `PeriodDiff` in `expression.proto`.
  PeriodDiff = 6072,
  /// `Quarter` in `expression.proto`.
  Quarter = 6073,
  /// `SecToTime` in `expression.proto`.
  SecToTime = 6074,
  /// `TimeToSec` in `expression.proto`.
  TimeToSec = 6075,
  /// `TimestampAdd` in `expression.proto`.
  TimestampAdd = 6076,
  /// `ToDays` in `expression.proto`.
  ToDays = 6077,
  /// `ToSeconds` in `expression.proto`.
  ToSeconds = 6078,
  /// `UTCTimeWithArg` in `expression.proto`.
  UtctimeWithArg = 6079,
  /// `UTCTimeWithoutArg` in `expression.proto`.
  UtctimeWithoutArg = 6080,
  /// `Timestamp1Arg` in `expression.proto`.
  Timestamp1Arg = 6081,
  /// `Timestamp2Args` in `expression.proto`.
  Timestamp2Args = 6082,
  /// `TimestampLiteral` in `expression.proto`.
  TimestampLiteral = 6083,
  /// `LastDay` in `expression.proto`.
  LastDay = 6084,
  /// `StrToDateDate` in `expression.proto`.
  StrToDateDate = 6085,
  /// `StrToDateDatetime` in `expression.proto`.
  StrToDateDatetime = 6086,
  /// `StrToDateDuration` in `expression.proto`.
  StrToDateDuration = 6087,
  /// `FromUnixTime1Arg` in `expression.proto`.
  FromUnixTime1Arg = 6088,
  /// `FromUnixTime2Arg` in `expression.proto`.
  FromUnixTime2Arg = 6089,
  /// `ExtractDatetime` in `expression.proto`.
  ExtractDatetime = 6090,
  /// `ExtractDuration` in `expression.proto`.
  ExtractDuration = 6091,
  /// `AddDateStringString` in `expression.proto`.
  AddDateStringString = 6092,
  /// `AddDateStringInt` in `expression.proto`.
  AddDateStringInt = 6093,
  /// `AddDateStringDecimal` in `expression.proto`.
  AddDateStringDecimal = 6094,
  /// `AddDateIntString` in `expression.proto`.
  AddDateIntString = 6095,
  /// `AddDateIntInt` in `expression.proto`.
  AddDateIntInt = 6096,
  /// `AddDateDatetimeString` in `expression.proto`.
  AddDateDatetimeString = 6097,
  /// `AddDateDatetimeInt` in `expression.proto`.
  AddDateDatetimeInt = 6098,
  /// `SubDateStringString` in `expression.proto`.
  SubDateStringString = 6099,
  /// `SubDateStringInt` in `expression.proto`.
  SubDateStringInt = 6100,
  /// `SubDateStringDecimal` in `expression.proto`.
  SubDateStringDecimal = 6101,
  /// `SubDateIntString` in `expression.proto`.
  SubDateIntString = 6102,
  /// `SubDateIntInt` in `expression.proto`.
  SubDateIntInt = 6103,
  /// `SubDateDatetimeString` in `expression.proto`.
  SubDateDatetimeString = 6104,
  /// `SubDateDatetimeInt` in `expression.proto`.
  SubDateDatetimeInt = 6105,
  /// `FromDays` in `expression.proto`.
  FromDays = 6106,
  /// `TimeFormat` in `expression.proto`.
  TimeFormat = 6107,
  /// `TimestampDiff` in `expression.proto`.
  TimestampDiff = 6108,
  /// `SubDateStringReal` in `expression.proto`.
  SubDateStringReal = 6109,
  /// `SubDateIntReal` in `expression.proto`.
  SubDateIntReal = 6110,
  /// `SubDateIntDecimal` in `expression.proto`.
  SubDateIntDecimal = 6111,
  /// `SubDateDatetimeReal` in `expression.proto`.
  SubDateDatetimeReal = 6112,
  /// `SubDateDatetimeDecimal` in `expression.proto`.
  SubDateDatetimeDecimal = 6113,
  /// `SubDateDurationString` in `expression.proto`.
  SubDateDurationString = 6114,
  /// `SubDateDurationInt` in `expression.proto`.
  SubDateDurationInt = 6115,
  /// `SubDateDurationReal` in `expression.proto`.
  SubDateDurationReal = 6116,
  /// `SubDateDurationDecimal` in `expression.proto`.
  SubDateDurationDecimal = 6117,
  /// `AddDateStringReal` in `expression.proto`.
  AddDateStringReal = 6118,
  /// `AddDateIntReal` in `expression.proto`.
  AddDateIntReal = 6119,
  /// `AddDateIntDecimal` in `expression.proto`.
  AddDateIntDecimal = 6120,
  /// `AddDateDatetimeReal` in `expression.proto`.
  AddDateDatetimeReal = 6121,
  /// `AddDateDatetimeDecimal` in `expression.proto`.
  AddDateDatetimeDecimal = 6122,
  /// `AddDateDurationString` in `expression.proto`.
  AddDateDurationString = 6123,
  /// `AddDateDurationInt` in `expression.proto`.
  AddDateDurationInt = 6124,
  /// `AddDateDurationReal` in `expression.proto`.
  AddDateDurationReal = 6125,
  /// `AddDateDurationDecimal` in `expression.proto`.
  AddDateDurationDecimal = 6126,
  /// `ExtractDatetimeFromString` in `expression.proto`.
  ExtractDatetimeFromString = 6127,
  /// `AddDateRealString` in `expression.proto`.
  AddDateRealString = 6128,
  /// `AddDateRealInt` in `expression.proto`.
  AddDateRealInt = 6129,
  /// `AddDateRealReal` in `expression.proto`.
  AddDateRealReal = 6130,
  /// `AddDateRealDecimal` in `expression.proto`.
  AddDateRealDecimal = 6131,
  /// `AddDateDecimalString` in `expression.proto`.
  AddDateDecimalString = 6132,
  /// `AddDateDecimalInt` in `expression.proto`.
  AddDateDecimalInt = 6133,
  /// `AddDateDecimalReal` in `expression.proto`.
  AddDateDecimalReal = 6134,
  /// `AddDateDecimalDecimal` in `expression.proto`.
  AddDateDecimalDecimal = 6135,
  /// `SubDateRealString` in `expression.proto`.
  SubDateRealString = 6136,
  /// `SubDateRealInt` in `expression.proto`.
  SubDateRealInt = 6137,
  /// `SubDateRealReal` in `expression.proto`.
  SubDateRealReal = 6138,
  /// `SubDateRealDecimal` in `expression.proto`.
  SubDateRealDecimal = 6139,
  /// `SubDateDecimalString` in `expression.proto`.
  SubDateDecimalString = 6140,
  /// `SubDateDecimalInt` in `expression.proto`.
  SubDateDecimalInt = 6141,
  /// `SubDateDecimalReal` in `expression.proto`.
  SubDateDecimalReal = 6142,
  /// `SubDateDecimalDecimal` in `expression.proto`.
  SubDateDecimalDecimal = 6143,
  /// `AddDateDurationStringDatetime` in `expression.proto`.
  AddDateDurationStringDatetime = 6144,
  /// `AddDateDurationIntDatetime` in `expression.proto`.
  AddDateDurationIntDatetime = 6145,
  /// `AddDateDurationRealDatetime` in `expression.proto`.
  AddDateDurationRealDatetime = 6146,
  /// `AddDateDurationDecimalDatetime` in `expression.proto`.
  AddDateDurationDecimalDatetime = 6147,
  /// `SubDateDurationStringDatetime` in `expression.proto`.
  SubDateDurationStringDatetime = 6148,
  /// `SubDateDurationIntDatetime` in `expression.proto`.
  SubDateDurationIntDatetime = 6149,
  /// `SubDateDurationRealDatetime` in `expression.proto`.
  SubDateDurationRealDatetime = 6150,
  /// `SubDateDurationDecimalDatetime` in `expression.proto`.
  SubDateDurationDecimalDatetime = 6151,
  /// `BitLength` in `expression.proto`.
  BitLength = 7001,
  /// `Bin` in `expression.proto`.
  Bin = 7002,
  /// `ASCII` in `expression.proto`.
  Ascii = 7003,
  /// `Char` in `expression.proto`.
  Char = 7004,
  /// `CharLengthUTF8` in `expression.proto`.
  CharLengthUtf8 = 7005,
  /// `Concat` in `expression.proto`.
  Concat = 7006,
  /// `ConcatWS` in `expression.proto`.
  ConcatWs = 7007,
  /// `Convert` in `expression.proto`.
  Convert = 7008,
  /// `Elt` in `expression.proto`.
  Elt = 7009,
  /// `ExportSet3Arg` in `expression.proto`.
  ExportSet3Arg = 7010,
  /// `ExportSet4Arg` in `expression.proto`.
  ExportSet4Arg = 7011,
  /// `ExportSet5Arg` in `expression.proto`.
  ExportSet5Arg = 7012,
  /// `FieldInt` in `expression.proto`.
  FieldInt = 7013,
  /// `FieldReal` in `expression.proto`.
  FieldReal = 7014,
  /// `FieldString` in `expression.proto`.
  FieldString = 7015,
  /// `FindInSet` in `expression.proto`.
  FindInSet = 7016,
  /// `Format` in `expression.proto`.
  Format = 7017,
  /// `FormatWithLocale` in `expression.proto`.
  FormatWithLocale = 7018,
  /// `FromBase64` in `expression.proto`.
  FromBase64 = 7019,
  /// `HexIntArg` in `expression.proto`.
  HexIntArg = 7020,
  /// `HexStrArg` in `expression.proto`.
  HexStrArg = 7021,
  /// `InsertUTF8` in `expression.proto`.
  InsertUtf8 = 7022,
  /// `Insert` in `expression.proto`.
  Insert = 7023,
  /// `InstrUTF8` in `expression.proto`.
  InstrUtf8 = 7024,
  /// `Instr` in `expression.proto`.
  Instr = 7025,
  /// `LTrim` in `expression.proto`.
  Ltrim = 7026,
  /// `LeftUTF8` in `expression.proto`.
  LeftUtf8 = 7027,
  /// `Left` in `expression.proto`.
  Left = 7028,
  /// `Length` in `expression.proto`.
  Length = 7029,
  /// `Locate2ArgsUTF8` in `expression.proto`.
  Locate2ArgsUtf8 = 7030,
  /// `Locate3ArgsUTF8` in `expression.proto`.
  Locate3ArgsUtf8 = 7031,
  /// `Locate2Args` in `expression.proto`.
  Locate2Args = 7032,
  /// `Locate3Args` in `expression.proto`.
  Locate3Args = 7033,
  /// `Lower` in `expression.proto`.
  Lower = 7034,
  /// `LpadUTF8` in `expression.proto`.
  LpadUtf8 = 7035,
  /// `Lpad` in `expression.proto`.
  Lpad = 7036,
  /// `MakeSet` in `expression.proto`.
  MakeSet = 7037,
  /// `OctInt` in `expression.proto`.
  OctInt = 7038,
  /// `OctString` in `expression.proto`.
  OctString = 7039,
  /// `Ord` in `expression.proto`.
  Ord = 7040,
  /// `Quote` in `expression.proto`.
  Quote = 7041,
  /// `RTrim` in `expression.proto`.
  Rtrim = 7042,
  /// `Repeat` in `expression.proto`.
  Repeat = 7043,
  /// `Replace` in `expression.proto`.
  Replace = 7044,
  /// `ReverseUTF8` in `expression.proto`.
  ReverseUtf8 = 7045,
  /// `Reverse` in `expression.proto`.
  Reverse = 7046,
  /// `RightUTF8` in `expression.proto`.
  RightUtf8 = 7047,
  /// `Right` in `expression.proto`.
  Right = 7048,
  /// `RpadUTF8` in `expression.proto`.
  RpadUtf8 = 7049,
  /// `Rpad` in `expression.proto`.
  Rpad = 7050,
  /// `Space` in `expression.proto`.
  Space = 7051,
  /// `Strcmp` in `expression.proto`.
  Strcmp = 7052,
  /// `Substring2ArgsUTF8` in `expression.proto`.
  Substring2ArgsUtf8 = 7053,
  /// `Substring3ArgsUTF8` in `expression.proto`.
  Substring3ArgsUtf8 = 7054,
  /// `Substring2Args` in `expression.proto`.
  Substring2Args = 7055,
  /// `Substring3Args` in `expression.proto`.
  Substring3Args = 7056,
  /// `SubstringIndex` in `expression.proto`.
  SubstringIndex = 7057,
  /// `ToBase64` in `expression.proto`.
  ToBase64 = 7058,
  /// `Trim1Arg` in `expression.proto`.
  Trim1Arg = 7059,
  /// `Trim2Args` in `expression.proto`.
  Trim2Args = 7060,
  /// `Trim3Args` in `expression.proto`.
  Trim3Args = 7061,
  /// `UnHex` in `expression.proto`.
  UnHex = 7062,
  /// `UpperUTF8` in `expression.proto`.
  UpperUtf8 = 7063,
  /// `Upper` in `expression.proto`.
  Upper = 7064,
  /// `CharLength` in `expression.proto`.
  CharLength = 7065,
  /// `LowerUTF8` in `expression.proto`.
  LowerUtf8 = 7066,
  /// `GreatestDuration` in `expression.proto`.
  GreatestDuration = 7067,
  /// `GreatestCmpStringAsTime` in `expression.proto`.
  GreatestCmpStringAsTime = 7068,
  /// `LeastDuration` in `expression.proto`.
  LeastDuration = 7069,
  /// `LeastCmpStringAsTime` in `expression.proto`.
  LeastCmpStringAsTime = 7070,
  /// `ToBinary` in `expression.proto`.
  ToBinary = 7071,
  /// `FromBinary` in `expression.proto`.
  FromBinary = 7072,
  /// `GreatestCmpStringAsDate` in `expression.proto`.
  GreatestCmpStringAsDate = 7073,
  /// `LeastCmpStringAsDate` in `expression.proto`.
  LeastCmpStringAsDate = 7074,
  /// `GreatestDate` in `expression.proto`.
  GreatestDate = 7075,
  /// `LeastDate` in `expression.proto`.
  LeastDate = 7076,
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
  /// Deprecated start timestamp, now carried by the coprocessor request.
  #[prost(uint64, tag = "1")]
  pub start_ts_fallback: u64,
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

/// One row in the legacy row format.
#[derive(Clone, PartialEq, Message)]
pub struct Row {
  /// Encoded handle.
  #[prost(bytes = "vec", tag = "1")]
  pub handle: Vec<u8>,
  /// Encoded row data.
  #[prost(bytes = "vec", tag = "2")]
  pub data: Vec<u8>,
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
  /// Legacy row format results.
  #[prost(message, repeated, tag = "2")]
  pub row_li: Vec<Row>,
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

/// Kind of an `AnalyzeReq`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, prost::Enumeration)]
#[repr(i32)]
pub enum AnalyzeType {
  /// Index statistics.
  TypeIndex = 0,
  /// Column statistics.
  TypeColumn = 1,
  /// Column statistics of a clustered common handle.
  TypeCommonHandle = 2,
  /// Index statistics sampled from storage.
  TypeSampleIndex = 3,
  /// Mixed column and index statistics.
  TypeMixed = 4,
  /// Full-table sampling without a histogram.
  TypeFullSampling = 5,
}

/// One group of columns analyzed together.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeColumnGroup {
  /// Offsets of the analyzed columns inside the request column list.
  #[prost(int64, repeated, tag = "1")]
  pub column_offset_li: Vec<i64>,
  /// Prefix lengths of a composite index.
  #[prost(int64, repeated, tag = "2")]
  pub prefix_length_li: Vec<i64>,
}

/// Column statistics request.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeColumnsReq {
  /// Maximum histogram buckets.
  #[prost(int64, tag = "1")]
  pub bucket_size: i64,
  /// Rows sampled per range.
  #[prost(int64, tag = "2")]
  pub sample_size: i64,
  /// Sketch capacity in bytes.
  #[prost(int64, tag = "3")]
  pub sketch_size: i64,
  /// Metadata of the analyzed columns.
  #[prost(message, repeated, tag = "4")]
  pub column_info_li: Vec<ColumnInfo>,
  /// CMSketch depth.
  #[prost(int32, optional, tag = "5")]
  pub cmsketch_depth: Option<i32>,
  /// CMSketch width.
  #[prost(int32, optional, tag = "6")]
  pub cmsketch_width: Option<i32>,
  /// Primary key column identifiers.
  #[prost(int64, repeated, tag = "7")]
  pub primary_column_id_li: Vec<i64>,
  /// Statistics version.
  #[prost(int32, optional, tag = "8")]
  pub version: Option<i32>,
  /// Prefix columns of a composite primary key.
  #[prost(int64, repeated, tag = "9")]
  pub primary_prefix_column_id_li: Vec<i64>,
  /// Column groups analyzed together.
  #[prost(message, repeated, tag = "10")]
  pub column_group_li: Vec<AnalyzeColumnGroup>,
  /// Fraction of rows sampled from storage.
  #[prost(double, optional, tag = "11")]
  pub sample_rate: Option<f64>,
}

/// Index statistics request.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeIndexReq {
  /// Maximum histogram buckets.
  #[prost(int64, tag = "1")]
  pub bucket_size: i64,
  /// Number of columns in the index.
  #[prost(int32, tag = "2")]
  pub num_column: i32,
  /// CMSketch depth.
  #[prost(int32, optional, tag = "3")]
  pub cmsketch_depth: Option<i32>,
  /// CMSketch width.
  #[prost(int32, optional, tag = "4")]
  pub cmsketch_width: Option<i32>,
  /// Rows sampled per range.
  #[prost(int64, tag = "5")]
  pub sample_size: i64,
  /// Sketch capacity in bytes.
  #[prost(int64, tag = "6")]
  pub sketch_size: i64,
  /// Maximum top-N entries.
  #[prost(int32, optional, tag = "7")]
  pub top_n_size: Option<i32>,
  /// Statistics version.
  #[prost(int32, optional, tag = "8")]
  pub version: Option<i32>,
}

/// Request of one `REQ_TYPE_ANALYZE` call.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeReq {
  /// Statistics kind.
  #[prost(enumeration = "AnalyzeType", tag = "1")]
  pub tp: i32,
  /// Snapshot timestamp.
  #[prost(uint64, tag = "2")]
  pub start_ts_fallback: u64,
  /// Execution flags.
  #[prost(uint64, tag = "3")]
  pub flag: u64,
  /// Time zone offset in seconds.
  #[prost(int64, tag = "4")]
  pub time_zone_offset: i64,
  /// Index statistics payload.
  #[prost(message, optional, boxed, tag = "5")]
  pub idx_req: Option<Box<AnalyzeIndexReq>>,
  /// Column statistics payload.
  #[prost(message, optional, boxed, tag = "6")]
  pub col_req: Option<Box<AnalyzeColumnsReq>>,
}

/// One histogram bucket.
#[derive(Clone, PartialEq, Message)]
pub struct Bucket {
  /// Number of rows in the bucket.
  #[prost(int64, tag = "1")]
  pub count: i64,
  /// Inclusive lower bound.
  #[prost(bytes = "vec", tag = "2")]
  pub lower_bound: Vec<u8>,
  /// Inclusive upper bound.
  #[prost(bytes = "vec", tag = "3")]
  pub upper_bound: Vec<u8>,
  /// Repeated occurrences of the upper bound.
  #[prost(int64, tag = "4")]
  pub repeat: i64,
  /// Distinct values in the bucket.
  #[prost(int64, optional, tag = "5")]
  pub ndv: Option<i64>,
}

/// Equi-depth histogram of one column.
#[derive(Clone, PartialEq, Message)]
pub struct Histogram {
  /// Number of distinct values.
  #[prost(int64, tag = "1")]
  pub ndv: i64,
  /// Histogram buckets.
  #[prost(message, repeated, tag = "2")]
  pub bucket_li: Vec<Bucket>,
}

/// Flajolet-Martin sketch used to estimate distinct values.
#[derive(Clone, PartialEq, Message)]
pub struct FmSketch {
  /// Bit mask of the sketch.
  #[prost(uint64, tag = "1")]
  pub mask: u64,
  /// Hashed values.
  #[prost(uint64, repeated, tag = "2")]
  pub hashset: Vec<u64>,
}

/// One row of a count-min sketch.
#[derive(Clone, PartialEq, Message)]
pub struct CmSketchRow {
  /// Counters of the row.
  #[prost(uint32, repeated, tag = "1")]
  pub counter_li: Vec<u32>,
}

/// One heavy hitter tracked by a count-min sketch.
#[derive(Clone, PartialEq, Message)]
pub struct CmSketchTopN {
  /// Encoded value.
  #[prost(bytes = "vec", tag = "1")]
  pub data: Vec<u8>,
  /// Observed count.
  #[prost(uint64, tag = "2")]
  pub count: u64,
}

/// Count-min sketch of one column.
#[derive(Clone, PartialEq, Message)]
pub struct CmSketch {
  /// Sketch rows.
  #[prost(message, repeated, tag = "1")]
  pub row_li: Vec<CmSketchRow>,
  /// Heavy hitters.
  #[prost(message, repeated, tag = "2")]
  pub top_n_li: Vec<CmSketchTopN>,
  /// Value returned for absent entries.
  #[prost(uint64, tag = "3")]
  pub default_value: u64,
}

/// Samples collected for one column.
#[derive(Clone, PartialEq, Message)]
pub struct SampleCollector {
  /// Collected samples.
  #[prost(bytes = "vec", repeated, tag = "1")]
  pub sample_li: Vec<Vec<u8>>,
  /// Number of null values.
  #[prost(int64, tag = "2")]
  pub null_count: i64,
  /// Number of rows.
  #[prost(int64, tag = "3")]
  pub count: i64,
  /// Distinct value sketch.
  #[prost(message, optional, boxed, tag = "4")]
  pub fm_sketch: Option<Box<FmSketch>>,
  /// Frequency sketch.
  #[prost(message, optional, boxed, tag = "5")]
  pub cm_sketch: Option<Box<CmSketch>>,
  /// Total encoded size of the samples.
  #[prost(int64, optional, tag = "6")]
  pub total_size: Option<i64>,
}

/// One sampled row.
#[derive(Clone, PartialEq, Message)]
pub struct RowSample {
  /// Encoded column values.
  #[prost(bytes = "vec", repeated, tag = "1")]
  pub row: Vec<Vec<u8>>,
  /// Sampling weight.
  #[prost(int64, tag = "2")]
  pub weight: i64,
}

/// Row samples collected for a table.
#[derive(Clone, PartialEq, Message)]
pub struct RowSampleCollector {
  /// Collected rows.
  #[prost(message, repeated, tag = "1")]
  pub sample_li: Vec<RowSample>,
  /// Null counts per column.
  #[prost(int64, repeated, tag = "2")]
  pub null_count_li: Vec<i64>,
  /// Number of sampled rows.
  #[prost(int64, tag = "3")]
  pub count: i64,
  /// Distinct value sketches per column.
  #[prost(message, repeated, tag = "4")]
  pub fm_sketch_li: Vec<FmSketch>,
  /// Total encoded size per column.
  #[prost(int64, repeated, tag = "5")]
  pub total_size_li: Vec<i64>,
}

/// Result of column statistics collection.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeColumnsResp {
  /// Sample collectors per column.
  #[prost(message, repeated, tag = "1")]
  pub collector_li: Vec<SampleCollector>,
  /// Histogram of the primary key when it is the handle.
  #[prost(message, optional, boxed, tag = "2")]
  pub pk_hist: Option<Box<Histogram>>,
  /// Row sample collector.
  #[prost(message, optional, boxed, tag = "3")]
  pub row_collector: Option<Box<RowSampleCollector>>,
}

/// Result of index statistics collection.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeIndexResp {
  /// Index histogram.
  #[prost(message, optional, boxed, tag = "1")]
  pub hist: Option<Box<Histogram>>,
  /// Index count-min sketch.
  #[prost(message, optional, boxed, tag = "2")]
  pub cms: Option<Box<CmSketch>>,
  /// Index sample collector.
  #[prost(message, optional, boxed, tag = "3")]
  pub collector: Option<Box<SampleCollector>>,
}

/// Result of mixed column and index statistics collection.
#[derive(Clone, PartialEq, Message)]
pub struct AnalyzeMixedResp {
  /// Column statistics.
  #[prost(message, optional, boxed, tag = "1")]
  pub columns_resp: Option<Box<AnalyzeColumnsResp>>,
  /// Index statistics.
  #[prost(message, optional, boxed, tag = "2")]
  pub index_resp: Option<Box<AnalyzeIndexResp>>,
}

/// One chunk of a streaming coprocessor response.
#[derive(Clone, PartialEq, Message)]
pub struct StreamResponse {
  /// Request level error.
  #[prost(message, optional, tag = "1")]
  pub error: Option<Error>,
  /// Encoded rows.
  #[prost(bytes = "vec", tag = "3")]
  pub data: Vec<u8>,
  /// Warnings.
  #[prost(message, repeated, tag = "4")]
  pub warning_li: Vec<Error>,
  /// Output row count of each executor.
  #[prost(int64, repeated, tag = "5")]
  pub output_count_li: Vec<i64>,
  /// Number of warnings.
  #[prost(int64, tag = "6")]
  pub warning_count: i64,
  /// Distinct value estimates per range.
  #[prost(int64, repeated, tag = "7")]
  pub ndv_li: Vec<i64>,
}
