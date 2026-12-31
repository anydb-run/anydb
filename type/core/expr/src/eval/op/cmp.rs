//! One slice of the scalar operator kernel.

use core::cmp::Ordering;

use anydb_base::Datum;

use super::{
  super::{CompiledRegex, EvalCtx, normalize},
  *,
};
use crate::{
  error::{Error, Result, TypeMismatchData},
  ir::BinaryOp,
  text,
};

/// Whether two values compare equal, treating two `NULL`s as equal.
pub(crate) fn value_equal<'a>(
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<bool> {
  // Oracle folds `''` into `NULL` before equality, including inside
  // `IS DISTINCT FROM` and `NULLIF`.
  match (normalize(ctx, left), normalize(ctx, right)) {
    (Datum::Null, Datum::Null) => Ok(true),
    (Datum::Null, _) | (_, Datum::Null) => Ok(false),
    (left, right) => Ok(compare_datum(left, right)? == Ordering::Equal),
  }
}

/// Compares one column pair of a lexicographic row comparison.
///
/// Returns `None` while both values are equal and the caller must continue
/// with the next column, `Some(NULL)` when this column decides the comparison
/// as unknown, or `Some(Bool)` when the column decides the whole comparison.
/// Callers evaluate one pair at a time so a volatile operand runs at most
/// once and later columns are skipped once an earlier column differs.
pub fn row_cmp_step<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
) -> Result<Option<Datum<'a>>> {
  if left.is_null() || right.is_null() {
    return Ok(Some(Datum::Null));
  }
  match compare_datum(left, right)? {
    Ordering::Equal => Ok(None),
    Ordering::Less => Ok(Some(Datum::Bool(matches!(op, BinaryOp::Lt | BinaryOp::Le)))),
    Ordering::Greater => Ok(Some(Datum::Bool(matches!(op, BinaryOp::Gt | BinaryOp::Ge)))),
  }
}

/// Result of a row comparison whose columns all compared equal.
#[inline]
pub const fn row_cmp_equal(op: BinaryOp) -> bool {
  matches!(op, BinaryOp::Le | BinaryOp::Ge)
}

/// Compares two non-null values.
pub(crate) fn compare_datum(left: Datum<'_>, right: Datum<'_>) -> Result<Ordering> {
  // Two already-decoded decimals compare in place; no coefficient is cloned.
  if let (Datum::Numeric(left), Datum::Numeric(right)) = (left, right) {
    return Ok(left.cmp(right));
  }
  if is_numeric(left) && is_numeric(right) {
    return compare_numeric(left, right);
  }
  let ordering = match (left, right) {
    (Datum::Bool(a), Datum::Bool(b)) => a.cmp(&b),
    (Datum::Oid(a), Datum::Oid(b)) => a.cmp(&b),
    (Datum::Oid(a), other) if is_integer(other) => {
      compare_integer(Datum::Uint8(u64::from(a)), other).ok_or_else(|| {
        Error::TypeMismatch(Box::new(TypeMismatchData {
          expected: "oid",
          actual: type_name(other),
        }))
      })?
    }
    (other, Datum::Oid(b)) if is_integer(other) => {
      compare_integer(other, Datum::Uint8(u64::from(b))).ok_or_else(|| {
        Error::TypeMismatch(Box::new(TypeMismatchData {
          expected: type_name(other),
          actual: "oid",
        }))
      })?
    }
    (Datum::Text(a), Datum::Text(b)) => a.cmp(b),
    (Datum::Bytea(a), Datum::Bytea(b)) => a.cmp(b),
    (Datum::Uuid(a), Datum::Uuid(b)) => a.cmp(&b),
    (Datum::Hash16(a), Datum::Hash16(b)) => a.cmp(&b),
    (Datum::Hash32(a), Datum::Hash32(b)) => a.cmp(b),
    (Datum::Timestamp(a), Datum::Timestamp(b)) => a.cmp(&b),
    (Datum::Date(a), Datum::Date(b)) => a.cmp(&b),
    (Datum::Time(a), Datum::Time(b)) => a.cmp(&b),
    (Datum::TimeTz(a_micro, a_off), Datum::TimeTz(b_micro, b_off)) => {
      anydb_base::timetz_cmp(a_micro, a_off, b_micro, b_off)
    }
    (Datum::Interval(a), Datum::Interval(b)) => a.cmp_micro().cmp(&b.cmp_micro()),
    (Datum::Vector(a), Datum::Vector(b)) => compare_vector(a, b),
    (Datum::Date(day_cnt), Datum::Timestamp(b)) => date_to_timestamp(day_cnt)?.cmp(&b),
    (Datum::Timestamp(a), Datum::Date(day_cnt)) => a.cmp(&date_to_timestamp(day_cnt)?),
    (Datum::Inet(a), Datum::Inet(b)) => anydb_base::inet_cmp(&a, &b),
    (Datum::MacAddr(a), Datum::MacAddr(b)) => a.cmp(&b),
    (Datum::MacAddr8(a), Datum::MacAddr8(b)) => a.cmp(&b),
    (Datum::Bit(a), Datum::Bit(b)) => anydb_base::bit_cmp(a, b),
    (Datum::TsVector(a), Datum::TsVector(b)) => a.cmp(&b),
    (Datum::TsQuery(a), Datum::TsQuery(b)) => a.cmp(&b),
    (Datum::Numeric(a), Datum::Numeric(b)) => a.cmp(b),
    (Datum::Array(a), Datum::Array(b)) => a.cmp(&b),
    (Datum::Jsonb(a), Datum::Jsonb(b)) => a.cmp(&b),
    _ => {
      return Err(Error::TypeMismatch(Box::new(TypeMismatchData {
        expected: type_name(left),
        actual: type_name(right),
      })));
    }
  };
  Ok(ordering)
}

/// Lexicographic vector order with `NaN` sorting above every finite value.
pub(crate) fn compare_vector(left: &[f32], right: &[f32]) -> Ordering {
  for (a, b) in left.iter().zip(right) {
    let ordering = float_ordering(f64::from(*a), f64::from(*b));
    if ordering != Ordering::Equal {
      return ordering;
    }
  }
  left.len().cmp(&right.len())
}

/// Compares two integer datums without going through `numeric`.
pub(crate) fn compare_integer(left: Datum<'_>, right: Datum<'_>) -> Option<Ordering> {
  match (
    signed_value(left),
    unsigned_value(left),
    signed_value(right),
    unsigned_value(right),
  ) {
    (Some(left), _, Some(right), _) => Some(left.cmp(&right)),
    (_, Some(left), _, Some(right)) => Some(left.cmp(&right)),
    (Some(left), _, _, Some(right)) => Some(if left < 0 {
      Ordering::Less
    } else {
      (left as u128).cmp(&right)
    }),
    (_, Some(left), Some(right), _) => Some(if right < 0 {
      Ordering::Greater
    } else {
      left.cmp(&(right as u128))
    }),
    _ => None,
  }
}

/// Compares two numeric values, including special floats and `numeric`.
pub(crate) fn compare_numeric(left: Datum<'_>, right: Datum<'_>) -> Result<Ordering> {
  // Only a binary float needs the `f64` path; `numeric` special values compare
  // exactly through `SqlDecimal::cmp`, so a huge finite value never collapses
  // into an infinity.
  if matches!(left, Datum::Float4(_) | Datum::Float8(_))
    || matches!(right, Datum::Float4(_) | Datum::Float8(_))
  {
    return Ok(float_ordering(
      numeric_as_f64(left)?,
      numeric_as_f64(right)?,
    ));
  }
  if let Some(ordering) = compare_integer(left, right) {
    return Ok(ordering);
  }
  Ok(to_numeric(left)?.as_ref().cmp(to_numeric(right)?.as_ref()))
}

/// Orders floats with PostgreSQL query semantics.
///
/// Every `NaN` compares equal to every other `NaN` whatever its sign or
/// payload, `NaN` sorts above `+Infinity`, and `+0.0` compares equal to
/// `-0.0`. Callers share this single implementation so the scalar evaluator,
/// the columnar tree evaluator and the executor sorts never disagree.
#[inline]
pub fn float_ordering(left: f64, right: f64) -> Ordering {
  match (left.is_nan(), right.is_nan()) {
    (true, true) => Ordering::Equal,
    (true, false) => Ordering::Greater,
    (false, true) => Ordering::Less,
    // Only a non-`NaN` pair reaches this arm, so `partial_cmp` is total.
    (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
  }
}

/// Evaluates a predicate operator.
pub(crate) fn predicate<'a>(
  op: BinaryOp,
  left: Datum<'a>,
  right: Datum<'a>,
  ctx: &'a EvalCtx<'a>,
) -> Result<Datum<'a>> {
  match op {
    BinaryOp::Like | BinaryOp::LikeInsensitive => {
      let text_value = as_text(left)?;
      let pattern = as_text(right)?;
      let matched = if matches!(op, BinaryOp::Like) {
        text::like_match(text_value, pattern)?
      } else {
        text::like_match_insensitive(text_value, pattern)?
      };
      Ok(Datum::Bool(matched))
    }
    BinaryOp::SimilarTo => {
      let text_value = as_text(left)?;
      let pattern = as_text(right)?;
      let regex = text::similar_to_regex(pattern);
      // SQL `SIMILAR TO` matches newlines, which needs the `s` dotall flag.
      let matched = ctx.with_compiled_regex(&regex, "s", |compiled| match compiled {
        CompiledRegex::Fast(regex) => Ok(regex.is_match(text_value)),
        CompiledRegex::Fancy(regex) => Ok(regex.is_match(text_value)?),
      })?;
      Ok(Datum::Bool(matched))
    }
    BinaryOp::RegexMatch | BinaryOp::RegexMatchInsensitive => {
      let text_value = as_text(left)?;
      let pattern = as_text(right)?;
      let flag = if matches!(op, BinaryOp::RegexMatchInsensitive) {
        "i"
      } else {
        ""
      };
      let matched = ctx.with_compiled_regex(pattern, flag, |compiled| match compiled {
        CompiledRegex::Fast(regex) => Ok(regex.is_match(text_value)),
        CompiledRegex::Fancy(regex) => Ok(regex.is_match(text_value)?),
      })?;
      Ok(Datum::Bool(matched))
    }
    BinaryOp::Eq | BinaryOp::Ne | BinaryOp::Lt | BinaryOp::Le | BinaryOp::Gt | BinaryOp::Ge => {
      let ordering = compare_datum(left, right)?;
      let result = match op {
        BinaryOp::Eq => ordering == Ordering::Equal,
        BinaryOp::Ne => ordering != Ordering::Equal,
        BinaryOp::Lt => ordering == Ordering::Less,
        BinaryOp::Le => ordering != Ordering::Greater,
        BinaryOp::Gt => ordering == Ordering::Greater,
        BinaryOp::Ge => ordering != Ordering::Less,
        _ => return Err(Error::InvalidArgument("unknown predicate")),
      };
      Ok(Datum::Bool(result))
    }
    _ => Err(Error::InvalidArgument("unknown predicate")),
  }
}
