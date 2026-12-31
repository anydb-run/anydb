//! Compile-time cast matrix.
//!
//! PostgreSQL distinguishes implicit, assignment and explicit casts. The
//! matrix below classifies every [`SqlType`] into a small type class and
//! stores the strongest cast context allowed between each pair. The table is
//! built by a `const fn` and lives in read-only memory.

use anydb_spi_type::SqlType;

use self::{
  CastKind::{Assignment, Explicit, Forbidden, Implicit},
  TypeClass::*,
};

/// Cast context required by a syntactic position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub enum CastContext {
  /// Implicit coercion chosen during operator resolution.
  Implicit = 1,
  /// Coercion allowed in assignment and `INSERT` positions.
  Assignment = 2,
  /// Coercion requiring an explicit `CAST`.
  Explicit = 3,
}

impl CastContext {
  /// Strongest cast kind this context accepts.
  #[inline]
  pub(crate) const fn required(self) -> CastKind {
    match self {
      Self::Implicit => CastKind::Implicit,
      Self::Assignment => CastKind::Assignment,
      Self::Explicit => CastKind::Explicit,
    }
  }
}

/// How two types may be connected by a cast.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
#[repr(u8)]
pub(crate) enum CastKind {
  /// No cast is allowed.
  Forbidden = 0,
  /// Coercion chosen automatically by the binder.
  Implicit = 1,
  /// Coercion allowed in assignment positions.
  Assignment = 2,
  /// Coercion requiring an explicit `CAST`.
  Explicit = 3,
}

impl CastKind {
  /// Whether a cast of this kind is accepted in `context`.
  #[inline]
  pub(crate) const fn allows(self, context: CastContext) -> bool {
    (self as u8) != 0 && (self as u8) <= (context.required() as u8)
  }
}

/// Coarse type class used by the cast matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum TypeClass {
  /// `bool`.
  Bool,
  /// Signed 8-bit integer.
  Int1,
  /// `int2`.
  Int2,
  /// `int4`.
  Int4,
  /// `int8`.
  Int8,
  /// Signed 128-bit integer.
  Int128,
  /// Unsigned 8-bit integer.
  Uint1,
  /// Unsigned 16-bit integer.
  Uint2,
  /// Unsigned 32-bit integer.
  Uint4,
  /// Unsigned 64-bit integer.
  Uint8,
  /// Unsigned 128-bit integer.
  Uint128,
  /// `float4`.
  Float4,
  /// `float8`.
  Float8,
  /// `numeric`.
  Numeric,
  /// Character types and `unknown`.
  Text,
  /// `bytea`.
  Bytea,
  /// `uuid`.
  Uuid,
  /// `json`.
  Json,
  /// `date`.
  Date,
  /// `time` and `timetz`.
  Time,
  /// `timestamp`.
  Timestamp,
  /// `timestamptz`.
  TimestampTz,
  /// `interval`.
  Interval,
  /// `inet` and `cidr`.
  Inet,
  /// `vector`.
  Vector,
  /// `tsvector` and `tsquery`.
  Fts,
  /// PostgreSQL object identifier and `reg*` alias types.
  Oid,
  /// `bit` and `varbit`.
  Bit,
  /// `jsonb`.
  Jsonb,
  /// `macaddr` and `macaddr8`.
  MacAddr,
  /// `hash16`.
  Hash16,
  /// `hash32`.
  Hash32,
  /// Anything without a dedicated class.
  Other,
}

/// Number of type classes.
const CLASS_LEN: usize = 33;

/// Maps a SQL type to its cast class.
pub const fn type_class(kind: SqlType) -> TypeClass {
  match kind {
    SqlType::Bool => TypeClass::Bool,
    SqlType::Int1 => TypeClass::Int1,
    SqlType::Int2 => TypeClass::Int2,
    SqlType::Int4 => TypeClass::Int4,
    SqlType::Int8 => TypeClass::Int8,
    SqlType::Int128 => TypeClass::Int128,
    SqlType::Uint1 => TypeClass::Uint1,
    SqlType::Uint2 => TypeClass::Uint2,
    SqlType::Uint4 => TypeClass::Uint4,
    SqlType::Uint8 => TypeClass::Uint8,
    SqlType::Uint128 => TypeClass::Uint128,
    SqlType::Float4 => TypeClass::Float4,
    SqlType::Float8 => TypeClass::Float8,
    SqlType::Numeric => TypeClass::Numeric,
    // `money` is stored as a fixed-scale numeric value, so it shares the
    // numeric cast rules for text, integer, float and numeric conversions.
    SqlType::Money => TypeClass::Numeric,
    SqlType::Text
    | SqlType::Char
    | SqlType::Name
    | SqlType::Bpchar
    | SqlType::Varchar
    | SqlType::Unknown
    | SqlType::Cstring
    | SqlType::Clob
    | SqlType::Citext
    | SqlType::Hstore => TypeClass::Text,
    SqlType::Bytea => TypeClass::Bytea,
    SqlType::Uuid => TypeClass::Uuid,
    SqlType::Json => TypeClass::Json,
    SqlType::Jsonb => TypeClass::Jsonb,
    SqlType::BinaryFloat => TypeClass::Float4,
    SqlType::BinaryDouble => TypeClass::Float8,
    SqlType::Raw | SqlType::Blob => TypeClass::Bytea,
    SqlType::Year => TypeClass::Int2,
    SqlType::Set64 => TypeClass::Uint8,
    SqlType::Date => TypeClass::Date,
    SqlType::Time | SqlType::TimeTz => TypeClass::Time,
    SqlType::Timestamp => TypeClass::Timestamp,
    SqlType::TimestampTz => TypeClass::TimestampTz,
    SqlType::Interval => TypeClass::Interval,
    SqlType::Inet | SqlType::Cidr => TypeClass::Inet,
    SqlType::Vector => TypeClass::Vector,
    SqlType::TsVector | SqlType::TsQuery => TypeClass::Fts,
    // A writing transaction id is a 32-bit unsigned number on the wire, so it
    // compares and converts like `uint4` against integer literals.
    SqlType::Xid | SqlType::Cid => TypeClass::Uint4,
    SqlType::Oid
    | SqlType::Regclass
    | SqlType::Regproc
    | SqlType::Regprocedure
    | SqlType::Regtype
    | SqlType::Regnamespace
    | SqlType::Regrole
    | SqlType::Regconfig => TypeClass::Oid,
    SqlType::Bit | SqlType::VarBit => TypeClass::Bit,
    SqlType::MacAddr | SqlType::MacAddr8 => TypeClass::MacAddr,
    SqlType::Hash16 => TypeClass::Hash16,
    SqlType::Hash32 => TypeClass::Hash32,
    _ => TypeClass::Other,
  }
}

const fn class_index(class: TypeClass) -> usize {
  class as usize
}

const fn signed_rank(class: TypeClass) -> Option<u8> {
  match class {
    TypeClass::Int1 => Some(8),
    TypeClass::Int2 => Some(16),
    TypeClass::Int4 => Some(32),
    TypeClass::Int8 => Some(64),
    TypeClass::Int128 => Some(128),
    _ => None,
  }
}

const fn unsigned_rank(class: TypeClass) -> Option<u8> {
  match class {
    TypeClass::Uint1 => Some(8),
    TypeClass::Uint2 => Some(16),
    TypeClass::Uint4 => Some(32),
    TypeClass::Uint8 => Some(64),
    TypeClass::Uint128 => Some(128),
    _ => None,
  }
}

const fn is_integer(class: TypeClass) -> bool {
  signed_rank(class).is_some() || unsigned_rank(class).is_some()
}

const fn is_float(class: TypeClass) -> bool {
  matches!(class, TypeClass::Float4 | TypeClass::Float8)
}

/// One pair of the cast matrix.
const fn pair_rule(from: TypeClass, to: TypeClass) -> CastKind {
  if matches!((from, to), (Vector, Vector)) {
    return Implicit;
  }
  if matches!((from, to), (Text, Vector) | (Vector, Text)) {
    return Assignment;
  }
  if matches!(from, Hash16 | Hash32) || matches!(to, Hash16 | Hash32) {
    return match (from, to) {
      (Hash16, Hash16) | (Hash32, Hash32) => Implicit,
      (Hash16, Bytea | Text | Uuid)
      | (Bytea | Text | Uuid, Hash16)
      | (Hash32, Bytea | Text)
      | (Bytea | Text, Hash32) => Assignment,
      _ => Forbidden,
    };
  }
  // PostgreSQL keeps `json` as stored text and `jsonb` as its indexed binary
  // form; only an assignment may convert between the two representations.
  if matches!((from, to), (Json, Jsonb) | (Jsonb, Json)) {
    return Assignment;
  }
  if matches!(from, Fts) || matches!(to, Fts) {
    return match (from, to) {
      (Fts, Fts) | (Fts, Text) => Implicit,
      (Text, Fts) => Assignment,
      _ => Forbidden,
    };
  }
  if matches!(from, Oid) || matches!(to, Oid) {
    return match (from, to) {
      (Oid, Oid) => Implicit,
      (Oid, Int4 | Int8 | Uint4 | Uint8) | (Int4 | Int8 | Uint4 | Uint8, Oid) => Implicit,
      (Oid, Int1 | Int2 | Uint1 | Uint2 | Int128 | Uint128)
      | (Int1 | Int2 | Uint1 | Uint2 | Int128 | Uint128, Oid) => Assignment,
      (Oid, Text) => Assignment,
      (Text, Oid) => Explicit,
      _ => Forbidden,
    };
  }
  if matches!(from, Bit) || matches!(to, Bit) {
    // Bit strings exchange with text and integers only; a float, boolean or
    // date has no textual bit pattern to render, so those pairs stay invalid.
    return match (from, to) {
      (Bit, Bit) => Implicit,
      (Bit, Text) => Assignment,
      (Text, Bit) => Explicit,
      _ if is_integer(from) && matches!(to, Bit) => Explicit,
      _ if matches!(from, Bit) && is_integer(to) => Explicit,
      _ => Forbidden,
    };
  }
  if matches!(from, Other) || matches!(to, Other) {
    // Two different `Other` types (a point and an array, say) have no shared
    // representation. Same-type identity is resolved by `cast_kind` before the
    // matrix lookup, so this branch never needs an identity shortcut.
    return match (from, to) {
      (Other, Text) => Assignment,
      (Text, Other) => Explicit,
      _ => Forbidden,
    };
  }
  if from as u8 == to as u8 {
    return Implicit;
  }
  if matches!(from, Date) && matches!(to, Timestamp | TimestampTz) {
    return Implicit;
  }
  if matches!((from, to), (Timestamp, TimestampTz)) {
    return Implicit;
  }
  if matches!((from, to), (TimestampTz, Timestamp)) {
    return Assignment;
  }
  if matches!(from, Timestamp | TimestampTz) && matches!(to, Date | Time) {
    return Assignment;
  }
  if matches!(
    (from, to),
    (Date, Time) | (Time, Date | Timestamp | TimestampTz)
  ) {
    return Forbidden;
  }
  if let (Some(left), Some(right)) = (signed_rank(from), signed_rank(to)) {
    return if left < right { Implicit } else { Assignment };
  }
  if let (Some(left), Some(right)) = (unsigned_rank(from), unsigned_rank(to)) {
    return if left < right { Implicit } else { Assignment };
  }
  if signed_rank(from).is_some() && unsigned_rank(to).is_some() {
    return Assignment;
  }
  if let (Some(left), Some(right)) = (unsigned_rank(from), signed_rank(to)) {
    return if left < right { Implicit } else { Assignment };
  }
  if is_integer(from) && matches!(to, Float4 | Float8 | Numeric) {
    return Implicit;
  }
  if is_integer(to) && (is_float(from) || matches!(from, Numeric)) {
    return Assignment;
  }
  if matches!(from, Numeric) && is_float(to) {
    return Implicit;
  }
  if is_float(from) && matches!(to, Numeric) {
    return Assignment;
  }
  if matches!((from, to), (Float4, Float8)) {
    return Implicit;
  }
  if matches!((from, to), (Float8, Float4)) {
    return Assignment;
  }
  if matches!(to, Text) {
    return Assignment;
  }
  if matches!(from, Text) {
    return Explicit;
  }
  if matches!(from, Bool) && is_integer(to) {
    return Explicit;
  }
  if is_integer(from) && matches!(to, Bool) {
    return Explicit;
  }
  if matches!(
    (from, to),
    (Bool, Numeric) | (Numeric, Bool) | (Uuid, Bytea) | (Bytea, Uuid)
  ) {
    return Explicit;
  }
  Forbidden
}

const fn build_matrix() -> [[CastKind; CLASS_LEN]; CLASS_LEN] {
  let mut matrix = [[CastKind::Forbidden; CLASS_LEN]; CLASS_LEN];
  let mut row = 0;
  while row < CLASS_LEN {
    let mut col = 0;
    while col < CLASS_LEN {
      matrix[row][col] = pair_rule(class_at(row), class_at(col));
      col += 1;
    }
    row += 1;
  }
  matrix
}

const fn class_at(index: usize) -> TypeClass {
  match index {
    0 => TypeClass::Bool,
    1 => TypeClass::Int1,
    2 => TypeClass::Int2,
    3 => TypeClass::Int4,
    4 => TypeClass::Int8,
    5 => TypeClass::Int128,
    6 => TypeClass::Uint1,
    7 => TypeClass::Uint2,
    8 => TypeClass::Uint4,
    9 => TypeClass::Uint8,
    10 => TypeClass::Uint128,
    11 => TypeClass::Float4,
    12 => TypeClass::Float8,
    13 => TypeClass::Numeric,
    14 => TypeClass::Text,
    15 => TypeClass::Bytea,
    16 => TypeClass::Uuid,
    17 => TypeClass::Json,
    18 => TypeClass::Date,
    19 => TypeClass::Time,
    20 => TypeClass::Timestamp,
    21 => TypeClass::TimestampTz,
    22 => TypeClass::Interval,
    23 => TypeClass::Inet,
    24 => TypeClass::Vector,
    25 => TypeClass::Fts,
    26 => TypeClass::Oid,
    27 => TypeClass::Bit,
    28 => TypeClass::Jsonb,
    29 => TypeClass::MacAddr,
    30 => TypeClass::Hash16,
    31 => TypeClass::Hash32,
    _ => TypeClass::Other,
  }
}

/// Cast matrix indexed by [`type_class`] order.
static CAST_MATRIX: [[CastKind; CLASS_LEN]; CLASS_LEN] = build_matrix();

/// Cast kind available from `from` to `to`.
///
/// Identity and array element pairing are resolved on the concrete [`SqlType`]
/// first, because every array type collapses into a single coarse class. Two
/// unrelated array types would otherwise look mutually castable.
#[inline]
pub(crate) const fn cast_kind(from: SqlType, to: SqlType) -> CastKind {
  if from as u32 == to as u32 {
    return CastKind::Implicit;
  }
  if let (Some(from_elem), Some(to_elem)) = (from.array_element(), to.array_element()) {
    return cast_kind(from_elem, to_elem);
  }
  let from_poly_array = matches!(from, SqlType::AnyArray | SqlType::AnyCompatibleArray);
  let to_poly_array = matches!(to, SqlType::AnyArray | SqlType::AnyCompatibleArray);
  // A concrete array satisfies a polymorphic array parameter and a polymorphic
  // array adopts the concrete array type. A scalar never satisfies an array.
  if to_poly_array {
    return if from.is_array() || from_poly_array {
      CastKind::Implicit
    } else {
      CastKind::Forbidden
    };
  }
  if from_poly_array && to.is_array() {
    return CastKind::Implicit;
  }
  CAST_MATRIX[class_index(type_class(from))][class_index(type_class(to))]
}

/// Whether `from` may be coerced to `to` in `context`.
#[inline]
pub const fn can_cast(from: SqlType, to: SqlType, context: CastContext) -> bool {
  cast_kind(from, to).allows(context)
}
