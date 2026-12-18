//! Type classification shared by the TiKV pushdown safety matrix.
//!
//! A comparison can be pushed only when both operands land in the same
//! exactness class: TiKV widens operands to its own families, so mixing signed
//! and unsigned integers, integers and floats, or the three temporal kinds
//! would change the result.

use anydb_base::SqlType;

/// Largest decimal precision accepted for pushed column and parameter hints.
pub(super) const MAX_TIKV_NUMERIC_PREC: u16 = 38;
/// Largest decimal scale `MyDecimal` represents in TiKV 9.
pub(super) const MAX_TIKV_NUMERIC_SCALE: u16 = 30;
/// Decimal digits stored in one TiKV `MyDecimal` word.
const TIKV_DECIMAL_WORD_DIGITS: u16 = 9;
/// Words available in one TiKV `MyDecimal`.
const TIKV_DECIMAL_WORD_CNT: u16 = 9;

/// Whether known decimal bounds fit the TiKV 9 `MyDecimal` domain.
///
/// Both bounds must be known; an unbounded side cannot be proven safe.
pub(super) const fn numeric_bound_safe(prec: Option<u16>, scale: Option<u16>) -> bool {
  match (prec, scale) {
    (Some(prec), Some(scale)) => prec <= MAX_TIKV_NUMERIC_PREC && scale <= MAX_TIKV_NUMERIC_SCALE,
    _ => false,
  }
}

/// Whether an arithmetic result fits TiKV's fixed decimal word buffer.
///
/// TiKV stores a decimal as at most nine words of nine digits, split between
/// the integer and fractional parts. Both the digit count and the word split
/// have to fit, because `fix_word_cnt_err` truncates a value whose word counts
/// exceed the buffer even when the digit total looks small.
pub(super) const fn numeric_result_safe(prec: u16, scale: u16) -> bool {
  if scale > MAX_TIKV_NUMERIC_SCALE {
    return false;
  }
  let int = prec.saturating_sub(scale);
  let int_word = int.div_ceil(TIKV_DECIMAL_WORD_DIGITS);
  let frac_word = scale.div_ceil(TIKV_DECIMAL_WORD_DIGITS);
  prec <= TIKV_DECIMAL_WORD_DIGITS * TIKV_DECIMAL_WORD_CNT
    && int_word + frac_word <= TIKV_DECIMAL_WORD_CNT
}

/// Exactness class of one comparison operand.
///
/// Two operands may be pushed only when their classes are compatible under
/// [`class_compatible`]. The [`Self::code`] values are frozen and mirror the
/// TiKV coprocessor family tags, so external crates can persist them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum CompareClass {
  /// Signed integers of at most 64 bits.
  SignedInt = 1,
  /// Unsigned integers of at most 64 bits.
  UnsignedInt = 2,
  /// Exact decimal.
  Decimal = 3,
  /// Binary floating point.
  Real = 4,
  /// Character strings.
  Text = 5,
  /// Boolean.
  Bool = 6,
  /// Binary strings.
  Bytea = 7,
  /// UUID bytes.
  Uuid = 8,
  /// Time of day.
  Time = 9,
  /// Calendar date.
  Date = 10,
  /// Timestamp without a zone.
  Timestamp = 11,
  /// Timestamp with a zone.
  TimestampTz = 12,
}

impl CompareClass {
  /// Frozen stable code assigned to this class.
  #[inline]
  pub const fn code(self) -> u8 {
    self as u8
  }

  /// Decodes a frozen stable code.
  #[inline]
  pub const fn from_code(code: u8) -> Option<Self> {
    match code {
      1 => Some(Self::SignedInt),
      2 => Some(Self::UnsignedInt),
      3 => Some(Self::Decimal),
      4 => Some(Self::Real),
      5 => Some(Self::Text),
      6 => Some(Self::Bool),
      7 => Some(Self::Bytea),
      8 => Some(Self::Uuid),
      9 => Some(Self::Time),
      10 => Some(Self::Date),
      11 => Some(Self::Timestamp),
      12 => Some(Self::TimestampTz),
      _ => None,
    }
  }
}

/// Exactness class of a type for comparison pushdown, or `None` when TiKV
/// cannot reproduce the comparison.
pub fn comparison_class(kind: Option<SqlType>) -> Option<CompareClass> {
  match kind {
    Some(SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8) => {
      Some(CompareClass::SignedInt)
    }
    Some(SqlType::Uint1 | SqlType::Uint2 | SqlType::Uint4 | SqlType::Uint8) => {
      Some(CompareClass::UnsignedInt)
    }
    Some(SqlType::Numeric | SqlType::Money) => Some(CompareClass::Decimal),
    Some(SqlType::Float4 | SqlType::Float8) => Some(CompareClass::Real),
    Some(SqlType::Text | SqlType::Varchar | SqlType::Bpchar | SqlType::Char | SqlType::Name) => {
      Some(CompareClass::Text)
    }
    Some(SqlType::Bool) => Some(CompareClass::Bool),
    Some(SqlType::Bytea) => Some(CompareClass::Bytea),
    Some(SqlType::Uuid) => Some(CompareClass::Uuid),
    Some(SqlType::Time) => Some(CompareClass::Time),
    Some(SqlType::Date) => Some(CompareClass::Date),
    Some(SqlType::Timestamp) => Some(CompareClass::Timestamp),
    Some(SqlType::TimestampTz) => Some(CompareClass::TimestampTz),
    _ => None,
  }
}

/// Whether two classes compare exactly without losing precision or sign.
pub fn class_compatible(left: Option<CompareClass>, right: Option<CompareClass>) -> bool {
  match (left, right) {
    (Some(left), Some(right)) if left == right => true,
    // A bounded decimal holds every 64-bit integer exactly.
    (Some(CompareClass::Decimal), Some(CompareClass::SignedInt | CompareClass::UnsignedInt))
    | (Some(CompareClass::SignedInt | CompareClass::UnsignedInt), Some(CompareClass::Decimal)) => {
      true
    }
    _ => false,
  }
}

/// Whether an expression of this type can be evaluated by TiKV at all.
pub fn scalar_supported(kind: SqlType) -> bool {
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

/// Maximum decimal digits an integer type can carry.
pub(super) const fn integer_digits(kind: SqlType) -> Option<u16> {
  match kind {
    SqlType::Int1 | SqlType::Uint1 => Some(3),
    SqlType::Int2 | SqlType::Uint2 => Some(5),
    SqlType::Int4 | SqlType::Uint4 => Some(10),
    SqlType::Int8 => Some(19),
    SqlType::Uint8 => Some(20),
    _ => None,
  }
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
  comparison_class(kind) == Some(CompareClass::Text)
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
