use core::cmp::Ordering;

use anydb_base::OwnedDatum;

use super::{
  EvalPolicy,
  arith::{float_of, numeric_of, signed_int, unsigned_int},
};
use crate::{Error, Result};

/// Comparison operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompareOp {
  /// Equality.
  Eq,
  /// Inequality.
  Ne,
  /// Less than.
  Lt,
  /// Less than or equal.
  Le,
  /// Greater than.
  Gt,
  /// Greater than or equal.
  Ge,
}

fn cmp_signed_unsigned(signed: i128, unsigned: u128) -> Ordering {
  if signed < 0 {
    Ordering::Less
  } else {
    (signed as u128).cmp(&unsigned)
  }
}

fn float_order(left: f64, right: f64) -> Ordering {
  match left.partial_cmp(&right) {
    Some(order) => order,
    None if left.is_nan() && right.is_nan() => Ordering::Equal,
    None if left.is_nan() => Ordering::Greater,
    None => Ordering::Less,
  }
}

fn ordering_matches(op: CompareOp, ordering: Ordering) -> bool {
  match op {
    CompareOp::Eq => ordering == Ordering::Equal,
    CompareOp::Ne => ordering != Ordering::Equal,
    CompareOp::Lt => ordering == Ordering::Less,
    CompareOp::Le => ordering != Ordering::Greater,
    CompareOp::Gt => ordering == Ordering::Greater,
    CompareOp::Ge => ordering != Ordering::Less,
  }
}

pub(crate) fn compare(
  op: CompareOp,
  left: &OwnedDatum,
  right: &OwnedDatum,
  policy: EvalPolicy,
) -> Result<OwnedDatum> {
  if policy.is_null(left) || policy.is_null(right) {
    return Ok(OwnedDatum::Null);
  }
  let ordering = if let (Some(a), Some(b)) = (signed_int(left), signed_int(right)) {
    a.cmp(&b)
  } else if let (Some(a), Some(b)) = (unsigned_int(left), unsigned_int(right)) {
    a.cmp(&b)
  } else if let (Some(a), Some(b)) = (signed_int(left), unsigned_int(right)) {
    cmp_signed_unsigned(a, b)
  } else if let (Some(a), Some(b)) = (unsigned_int(left), signed_int(right)) {
    cmp_signed_unsigned(b, a).reverse()
  } else if matches!(left, OwnedDatum::Float4(_) | OwnedDatum::Float8(_))
    || matches!(right, OwnedDatum::Float4(_) | OwnedDatum::Float8(_))
  {
    // A binary float widens every numeric operand, including `numeric`.
    let (Some(a), Some(b)) = (float_of(left), float_of(right)) else {
      return Err(Error::TypeMismatch);
    };
    float_order(a, b)
  } else if matches!(left, OwnedDatum::Numeric(_)) || matches!(right, OwnedDatum::Numeric(_)) {
    let (Some(a), Some(b)) = (numeric_of(left), numeric_of(right)) else {
      return Err(Error::TypeMismatch);
    };
    a.cmp(&b)
  } else {
    match (left, right) {
      (OwnedDatum::Text(a), OwnedDatum::Text(b)) => a.as_str().cmp(b.as_str()),
      (OwnedDatum::Bytea(a), OwnedDatum::Bytea(b)) => a.as_ref().cmp(b.as_ref()),
      (OwnedDatum::Bool(a), OwnedDatum::Bool(b)) => a.cmp(b),
      (OwnedDatum::Date(a), OwnedDatum::Date(b)) => a.cmp(b),
      (OwnedDatum::Time(a), OwnedDatum::Time(b)) => a.cmp(b),
      (OwnedDatum::Timestamp(a), OwnedDatum::Timestamp(b)) => a.cmp(b),
      (OwnedDatum::Uuid(a), OwnedDatum::Uuid(b)) => a.cmp(b),
      (OwnedDatum::Oid(a), OwnedDatum::Oid(b)) => a.cmp(b),
      (OwnedDatum::TimeTz(ah, ao), OwnedDatum::TimeTz(bh, bo)) => {
        let utc = |micro: i64, offset: i32| i128::from(micro) - i128::from(offset) * 1_000_000;
        utc(*ah, *ao).cmp(&utc(*bh, *bo)).then(ao.cmp(bo))
      }
      (OwnedDatum::Interval(a), OwnedDatum::Interval(b)) => a.cmp_micro().cmp(&b.cmp_micro()),
      (OwnedDatum::Inet(a), OwnedDatum::Inet(b)) => anydb_base::inet_cmp(a, b),
      (OwnedDatum::MacAddr(a), OwnedDatum::MacAddr(b)) => a.cmp(b),
      (OwnedDatum::MacAddr8(a), OwnedDatum::MacAddr8(b)) => a.cmp(b),
      (OwnedDatum::Hash16(a), OwnedDatum::Hash16(b)) => a.cmp(b),
      (OwnedDatum::Hash32(a), OwnedDatum::Hash32(b)) => a.cmp(b),
      (OwnedDatum::Bit(a), OwnedDatum::Bit(b)) => anydb_base::bit_cmp(a.as_view(), b.as_view()),
      (OwnedDatum::TsVector(a), OwnedDatum::TsVector(b)) => a.cmp(b),
      (OwnedDatum::TsQuery(a), OwnedDatum::TsQuery(b)) => a.cmp(b),
      (OwnedDatum::Jsonb(a), OwnedDatum::Jsonb(b)) => a.cmp(b),
      (OwnedDatum::Array(a), OwnedDatum::Array(b)) => a.cmp(b),
      _ => return Err(Error::TypeMismatch),
    }
  };
  Ok(OwnedDatum::Bool(ordering_matches(op, ordering)))
}
