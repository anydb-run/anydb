//! Type classification shared by the TiKV pushdown safety matrix.
//!
//! A comparison can be pushed only when both operands land in the same
//! exactness class: TiKV widens operands to its own families, so mixing signed
//! and unsigned integers, integers and floats, or the three temporal kinds
//! would change the result.

use anydb_base::SqlType;

/// Largest decimal precision `MyDecimal` represents in TiKV 9.
pub(super) const MAX_TIKV_NUMERIC_PREC: u16 = 38;
/// Largest decimal scale `MyDecimal` represents in TiKV 9.
pub(super) const MAX_TIKV_NUMERIC_SCALE: u16 = 30;

/// Whether known decimal bounds fit the TiKV 9 `MyDecimal` domain.
///
/// Both bounds must be known; an unbounded side cannot be proven safe.
pub(super) const fn numeric_bounds_safe(prec: Option<u16>, scale: Option<u16>) -> bool {
  match (prec, scale) {
    (Some(prec), Some(scale)) => prec <= MAX_TIKV_NUMERIC_PREC && scale <= MAX_TIKV_NUMERIC_SCALE,
    _ => false,
  }
}

/// Signed integers of at most 64 bits.
pub(super) const COMPARE_SINT: u8 = 1;
/// Unsigned integers of at most 64 bits.
pub(super) const COMPARE_UINT: u8 = 2;
/// Exact decimal.
pub(super) const COMPARE_DECIMAL: u8 = 3;
/// Binary floating point.
pub(super) const COMPARE_REAL: u8 = 4;
/// Character strings.
pub(super) const COMPARE_TEXT: u8 = 5;
/// Boolean.
pub(super) const COMPARE_BOOL: u8 = 6;
/// Binary strings.
pub(super) const COMPARE_BYTEA: u8 = 7;
/// UUID bytes.
pub(super) const COMPARE_UUID: u8 = 8;
/// Time of day.
pub(super) const COMPARE_TIME: u8 = 9;
/// Calendar date.
pub(super) const COMPARE_DATE: u8 = 10;
/// Timestamp without a zone.
pub(super) const COMPARE_TIMESTAMP: u8 = 11;
/// Timestamp with a zone.
pub(super) const COMPARE_TIMESTAMPTZ: u8 = 12;

/// Exactness class of a type for comparison pushdown, or `None` when TiKV
/// cannot reproduce the comparison.
pub(super) fn comparison_class(kind: Option<SqlType>) -> Option<u8> {
  match kind {
    Some(SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8) => Some(COMPARE_SINT),
    Some(SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8) => Some(COMPARE_UINT),
    Some(SqlType::Numeric | SqlType::Money) => Some(COMPARE_DECIMAL),
    Some(SqlType::Float4 | SqlType::Float8) => Some(COMPARE_REAL),
    Some(SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Char | SqlType::Name) => {
      Some(COMPARE_TEXT)
    }
    Some(SqlType::Bool) => Some(COMPARE_BOOL),
    Some(SqlType::Bytea) => Some(COMPARE_BYTEA),
    Some(SqlType::Uuid) => Some(COMPARE_UUID),
    Some(SqlType::Time) => Some(COMPARE_TIME),
    Some(SqlType::Date) => Some(COMPARE_DATE),
    Some(SqlType::Timestamp) => Some(COMPARE_TIMESTAMP),
    Some(SqlType::TimestampTz) => Some(COMPARE_TIMESTAMPTZ),
    _ => None,
  }
}

/// Whether two classes compare exactly without losing precision or sign.
pub(super) fn class_compatible(left: Option<u8>, right: Option<u8>) -> bool {
  match (left, right) {
    (Some(left), Some(right)) if left == right => true,
    // A bounded decimal holds every 64-bit integer exactly.
    (Some(COMPARE_DECIMAL), Some(COMPARE_SINT | COMPARE_UINT))
    | (Some(COMPARE_SINT | COMPARE_UINT), Some(COMPARE_DECIMAL)) => true,
    _ => false,
  }
}

/// Whether an expression of this type can be evaluated by TiKV at all.
pub(super) fn scalar_supported(kind: SqlType) -> bool {
  // TiKV has no `CoalesceVectorFloat32`/`CaseWhenVectorFloat32`, so vector
  // values stay local in `CASE`/`COALESCE`/`NULLIF`; vector distance calls and
  // `IS NULL` still go through their dedicated signatures.
  comparison_class(Some(kind)).is_some()
}

/// Whether a column type has a native TiKV coprocessor representation.
pub(super) fn column_supported(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Bool
      | SqlType::Int1
      | SqlType::Uint1
      | SqlType::Int2
      | SqlType::Uint2
      | SqlType::Int4
      | SqlType::Uint4
      | SqlType::Int8
      | SqlType::Uint8
      | SqlType::Float4
      | SqlType::Float8
      | SqlType::Numeric
      | SqlType::Text
      | SqlType::Varchar
      | SqlType::Bpchar
      | SqlType::Char
      | SqlType::Name
      | SqlType::Bytea
      | SqlType::Uuid
      | SqlType::Date
      | SqlType::Time
      | SqlType::Timestamp
      | SqlType::TimestampTz
      | SqlType::Vector
  )
}

/// Whether a type is a binary floating point type.
#[inline]
pub(super) fn is_float(kind: Option<SqlType>) -> bool {
  matches!(kind, Some(SqlType::Float4) | Some(SqlType::Float8))
}

/// Whether a type is a signed integer of at most 64 bits.
#[inline]
pub(super) fn is_signed_integer(kind: Option<SqlType>) -> bool {
  matches!(
    kind,
    Some(SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8)
  )
}

/// Whether a type is an unsigned integer of at most 64 bits.
#[inline]
pub(super) fn is_unsigned_integer(kind: Option<SqlType>) -> bool {
  matches!(
    kind,
    Some(SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8)
  )
}

/// Whether a type is an integer of at most 64 bits.
#[inline]
pub(super) fn is_integer(kind: Option<SqlType>) -> bool {
  is_signed_integer(kind) || is_unsigned_integer(kind)
}

/// Whether two integer operands share a signedness.
#[inline]
pub(super) fn same_integer_sign(left: Option<SqlType>, right: Option<SqlType>) -> bool {
  (is_signed_integer(left) && is_signed_integer(right))
    || (is_unsigned_integer(left) && is_unsigned_integer(right))
}

/// Whether a type is a character string.
#[inline]
pub(super) fn is_text(kind: Option<SqlType>) -> bool {
  comparison_class(kind) == Some(COMPARE_TEXT)
}

/// Combines two inferred result types.
pub(super) fn merge_kind(left: Option<SqlType>, right: Option<SqlType>) -> Option<SqlType> {
  match (left, right) {
    (None, other) | (other, None) => other,
    (Some(left), Some(right)) if left == right => Some(left),
    (Some(left), Some(right)) => {
      if is_float(Some(left)) || is_float(Some(right)) {
        Some(SqlType::Float8)
      } else if left == SqlType::Numeric || right == SqlType::Numeric {
        Some(SqlType::Numeric)
      } else if is_integer(Some(left)) && is_integer(Some(right)) {
        if same_integer_sign(Some(left), Some(right)) {
          Some(wider_integer(left, right))
        } else {
          // The wider type that holds every value of both integer operands.
          Some(SqlType::Numeric)
        }
      } else {
        None
      }
    }
  }
}

/// Whether an integer type is exactly representable in `f64`.
pub(super) fn integer_fits_f64(kind: SqlType) -> bool {
  matches!(
    kind,
    SqlType::Int1
      | SqlType::Int2
      | SqlType::Int4
      | SqlType::Uint1
      | SqlType::Uint2
      | SqlType::Uint4
  )
}

/// Chooses the wider integer type for arithmetic result inference.
///
/// Mixed signedness has no integer type that holds both operands, so the
/// result widens to `numeric` instead of silently choosing one sign.
pub(super) fn wider_integer(left: SqlType, right: SqlType) -> SqlType {
  if is_signed_integer(Some(left)) != is_signed_integer(Some(right)) {
    return SqlType::Numeric;
  }
  if integer_rank(right) > integer_rank(left) {
    right
  } else {
    left
  }
}

/// Rank of an integer type by width.
pub(super) fn integer_rank(kind: SqlType) -> u8 {
  match kind {
    SqlType::Int1 | SqlType::Uint1 => 1,
    SqlType::Int2 | SqlType::Uint2 => 2,
    SqlType::Int4 | SqlType::Uint4 => 4,
    SqlType::Int8 | SqlType::Uint8 => 8,
    _ => 16,
  }
}

/// Combines two collation classes, keeping the more restrictive one.
#[inline]
pub(super) fn merge_collation(
  left: super::CollationHint,
  right: super::CollationHint,
) -> super::CollationHint {
  if left == super::CollationHint::Locale || right == super::CollationHint::Locale {
    super::CollationHint::Locale
  } else {
    super::CollationHint::C
  }
}

/// Merges one more branch bound into an accumulator.
///
/// Used for both precision and scale. A non-numeric branch is neutral and
/// must not erase a bound already proven by another branch; `None` on a
/// numeric branch means unbounded.
pub(super) fn merge_bound(
  acc: Option<u16>,
  value: Option<u16>,
  kind: Option<SqlType>,
  seen: &mut bool,
) -> Option<u16> {
  if kind != Some(SqlType::Numeric) {
    return acc;
  }
  if !*seen {
    *seen = true;
    return value;
  }
  match (acc, value) {
    (Some(left), Some(right)) => Some(left.max(right)),
    _ => None,
  }
}
