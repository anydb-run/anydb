use anydb_base::{OwnedDatum, SqlDecimal};

use super::EvalPolicy;
use crate::{Error, Result};

/// Arithmetic operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ArithOp {
  /// Addition.
  Add,
  /// Subtraction.
  Sub,
  /// Multiplication.
  Mul,
  /// Division.
  Div,
  /// Remainder.
  Rem,
}

fn signed_width(value: &OwnedDatum) -> Option<u8> {
  match value {
    OwnedDatum::Int1(_) => Some(1),
    OwnedDatum::Int2(_) => Some(2),
    OwnedDatum::Int4(_) => Some(4),
    OwnedDatum::Int8(_) => Some(8),
    OwnedDatum::Int128(_) => Some(16),
    _ => None,
  }
}

fn unsigned_width(value: &OwnedDatum) -> Option<u8> {
  match value {
    OwnedDatum::Uint1(_) => Some(1),
    OwnedDatum::Uint2(_) => Some(2),
    OwnedDatum::Uint4(_) => Some(4),
    OwnedDatum::Uint8(_) => Some(8),
    OwnedDatum::Uint128(_) => Some(16),
    _ => None,
  }
}

pub(super) fn signed_int(value: &OwnedDatum) -> Option<i128> {
  match value {
    OwnedDatum::Int1(inner) => Some(i128::from(*inner)),
    OwnedDatum::Int2(inner) => Some(i128::from(*inner)),
    OwnedDatum::Int4(inner) => Some(i128::from(*inner)),
    OwnedDatum::Int8(inner) => Some(i128::from(*inner)),
    OwnedDatum::Int128(inner) => Some(inner.get()),
    _ => None,
  }
}

pub(super) fn unsigned_int(value: &OwnedDatum) -> Option<u128> {
  match value {
    OwnedDatum::Uint1(inner) => Some(u128::from(*inner)),
    OwnedDatum::Uint2(inner) => Some(u128::from(*inner)),
    OwnedDatum::Uint4(inner) => Some(u128::from(*inner)),
    OwnedDatum::Uint8(inner) => Some(u128::from(*inner)),
    OwnedDatum::Uint128(inner) => Some(inner.get()),
    _ => None,
  }
}

fn signed_checked(op: ArithOp, left: i128, right: i128) -> Option<i128> {
  match op {
    ArithOp::Add => left.checked_add(right),
    ArithOp::Sub => left.checked_sub(right),
    ArithOp::Mul => left.checked_mul(right),
    ArithOp::Div => left.checked_div(right),
    // `i128::MIN % -1` overflows the hardware operation but is zero.
    ArithOp::Rem if left == i128::MIN && right == -1 => Some(0),
    ArithOp::Rem => left.checked_rem(right),
  }
}

fn signed_saturating(op: ArithOp, left: i128, right: i128) -> i128 {
  match op {
    ArithOp::Add => left.saturating_add(right),
    ArithOp::Sub => left.saturating_sub(right),
    ArithOp::Mul => left.saturating_mul(right),
    // The only overflowing division is `i128::MIN / -1`.
    ArithOp::Div => i128::MAX,
    ArithOp::Rem => 0,
  }
}

fn unsigned_checked(op: ArithOp, left: u128, right: u128) -> Option<u128> {
  match op {
    ArithOp::Add => left.checked_add(right),
    ArithOp::Sub => left.checked_sub(right),
    ArithOp::Mul => left.checked_mul(right),
    ArithOp::Div => left.checked_div(right),
    ArithOp::Rem => left.checked_rem(right),
  }
}

fn unsigned_saturating(op: ArithOp, left: u128, right: u128) -> u128 {
  match op {
    ArithOp::Add => left.saturating_add(right),
    ArithOp::Sub => 0,
    ArithOp::Mul => left.saturating_mul(right),
    ArithOp::Div => u128::MAX,
    ArithOp::Rem => 0,
  }
}

fn signed_datum(width: u8, value: i128, saturate: bool) -> Result<OwnedDatum> {
  let (min, max) = match width {
    1 => (i128::from(i8::MIN), i128::from(i8::MAX)),
    2 => (i128::from(i16::MIN), i128::from(i16::MAX)),
    4 => (i128::from(i32::MIN), i128::from(i32::MAX)),
    8 => (i128::from(i64::MIN), i128::from(i64::MAX)),
    _ => return Ok(OwnedDatum::Int128(value.into())),
  };
  if value < min || value > max {
    if !saturate {
      return Err(Error::Overflow);
    }
    let clamped = value.clamp(min, max);
    return Ok(match width {
      1 => OwnedDatum::Int1(clamped as i8),
      2 => OwnedDatum::Int2(clamped as i16),
      4 => OwnedDatum::Int4(clamped as i32),
      _ => OwnedDatum::Int8(clamped as i64),
    });
  }
  Ok(match width {
    1 => OwnedDatum::Int1(value as i8),
    2 => OwnedDatum::Int2(value as i16),
    4 => OwnedDatum::Int4(value as i32),
    _ => OwnedDatum::Int8(value as i64),
  })
}

fn unsigned_datum(width: u8, value: u128, saturate: bool) -> Result<OwnedDatum> {
  let max = match width {
    1 => u128::from(u8::MAX),
    2 => u128::from(u16::MAX),
    4 => u128::from(u32::MAX),
    8 => u128::from(u64::MAX),
    _ => return Ok(OwnedDatum::Uint128(value.into())),
  };
  if value > max {
    if !saturate {
      return Err(Error::Overflow);
    }
    return Ok(match width {
      1 => OwnedDatum::Uint1(u8::MAX),
      2 => OwnedDatum::Uint2(u16::MAX),
      4 => OwnedDatum::Uint4(u32::MAX),
      _ => OwnedDatum::Uint8(u64::MAX),
    });
  }
  Ok(match width {
    1 => OwnedDatum::Uint1(value as u8),
    2 => OwnedDatum::Uint2(value as u16),
    4 => OwnedDatum::Uint4(value as u32),
    _ => OwnedDatum::Uint8(value as u64),
  })
}

fn signed_arith(
  op: ArithOp,
  left: i128,
  right: i128,
  width: u8,
  saturate: bool,
  div_null: bool,
) -> Result<OwnedDatum> {
  if matches!(op, ArithOp::Div | ArithOp::Rem) && right == 0 {
    return if div_null {
      Ok(OwnedDatum::Null)
    } else {
      Err(Error::DivisionByZero)
    };
  }
  let value = match signed_checked(op, left, right) {
    Some(value) => value,
    None if saturate => signed_saturating(op, left, right),
    None => return Err(Error::Overflow),
  };
  signed_datum(width, value, saturate)
}

fn unsigned_arith(
  op: ArithOp,
  left: u128,
  right: u128,
  width: u8,
  saturate: bool,
  div_null: bool,
) -> Result<OwnedDatum> {
  if matches!(op, ArithOp::Div | ArithOp::Rem) && right == 0 {
    return if div_null {
      Ok(OwnedDatum::Null)
    } else {
      Err(Error::DivisionByZero)
    };
  }
  let value = match unsigned_checked(op, left, right) {
    Some(value) => value,
    None if saturate => unsigned_saturating(op, left, right),
    None => return Err(Error::Overflow),
  };
  unsigned_datum(width, value, saturate)
}

pub(super) fn numeric_of(value: &OwnedDatum) -> Option<SqlDecimal> {
  match value {
    OwnedDatum::Int1(v) => Some(SqlDecimal::from(i128::from(*v))),
    OwnedDatum::Int2(v) => Some(SqlDecimal::from(i128::from(*v))),
    OwnedDatum::Int4(v) => Some(SqlDecimal::from(i128::from(*v))),
    OwnedDatum::Int8(v) => Some(SqlDecimal::from(i128::from(*v))),
    OwnedDatum::Int128(v) => Some(SqlDecimal::from(v.get())),
    OwnedDatum::Uint1(v) => Some(SqlDecimal::from(u128::from(*v))),
    OwnedDatum::Uint2(v) => Some(SqlDecimal::from(u128::from(*v))),
    OwnedDatum::Uint4(v) => Some(SqlDecimal::from(u128::from(*v))),
    OwnedDatum::Uint8(v) => Some(SqlDecimal::from(u128::from(*v))),
    OwnedDatum::Uint128(v) => Some(SqlDecimal::from(v.get())),
    OwnedDatum::Numeric(v) => Some(v.clone()),
    _ => None,
  }
}

fn numeric_arith(
  op: ArithOp,
  left: &OwnedDatum,
  right: &OwnedDatum,
  div_null: bool,
) -> Result<OwnedDatum> {
  let (Some(left), Some(right)) = (numeric_of(left), numeric_of(right)) else {
    return Err(Error::TypeMismatch);
  };
  let value = match op {
    ArithOp::Add => left.add_ref(&right),
    ArithOp::Sub => left.sub_ref(&right),
    ArithOp::Mul => left.mul_ref(&right),
    ArithOp::Div => match left.div_ref(&right) {
      Some(value) => value,
      None if div_null => return Ok(OwnedDatum::Null),
      None => return Err(Error::DivisionByZero),
    },
    ArithOp::Rem => match left.rem_ref(&right) {
      Some(value) => value,
      None if div_null => return Ok(OwnedDatum::Null),
      None => return Err(Error::DivisionByZero),
    },
  };
  Ok(OwnedDatum::Numeric(value))
}

fn arith_f64(op: ArithOp, left: f64, right: f64, div_null: bool) -> Result<OwnedDatum> {
  let value = match op {
    ArithOp::Add => left + right,
    ArithOp::Sub => left - right,
    ArithOp::Mul => left * right,
    ArithOp::Div | ArithOp::Rem if right == 0.0 => {
      return if div_null {
        Ok(OwnedDatum::Null)
      } else {
        Err(Error::DivisionByZero)
      };
    }
    ArithOp::Div => left / right,
    ArithOp::Rem => left % right,
  };
  Ok(OwnedDatum::Float8(value))
}

fn arith_f32(op: ArithOp, left: f32, right: f32, div_null: bool) -> Result<OwnedDatum> {
  let value = match op {
    ArithOp::Add => left + right,
    ArithOp::Sub => left - right,
    ArithOp::Mul => left * right,
    ArithOp::Div | ArithOp::Rem if right == 0.0 => {
      return if div_null {
        Ok(OwnedDatum::Null)
      } else {
        Err(Error::DivisionByZero)
      };
    }
    ArithOp::Div => left / right,
    ArithOp::Rem => left % right,
  };
  Ok(OwnedDatum::Float4(value))
}

fn float_arith(
  op: ArithOp,
  left: &OwnedDatum,
  right: &OwnedDatum,
  div_null: bool,
) -> Result<OwnedDatum> {
  if let (OwnedDatum::Float4(a), OwnedDatum::Float4(b)) = (left, right) {
    return arith_f32(op, *a, *b, div_null);
  }
  let (Some(a), Some(b)) = (float_of(left), float_of(right)) else {
    return Err(Error::TypeMismatch);
  };
  arith_f64(op, a, b, div_null)
}

pub(crate) fn arithmetic(
  op: ArithOp,
  left: OwnedDatum,
  right: OwnedDatum,
  policy: EvalPolicy,
) -> Result<OwnedDatum> {
  if policy.is_null(&left) || policy.is_null(&right) {
    return Ok(OwnedDatum::Null);
  }
  let div_null = policy.div_by_zero_null;
  let saturate = policy.overflow_saturate;
  if let (Some(a), Some(b)) = (signed_int(&left), signed_int(&right)) {
    let width = signed_width(&left)
      .unwrap_or(16)
      .max(signed_width(&right).unwrap_or(16));
    return signed_arith(op, a, b, width, saturate, div_null);
  }
  if let (Some(a), Some(b)) = (unsigned_int(&left), unsigned_int(&right)) {
    let width = unsigned_width(&left)
      .unwrap_or(16)
      .max(unsigned_width(&right).unwrap_or(16));
    return unsigned_arith(op, a, b, width, saturate, div_null);
  }
  if let (Some(signed), Some(unsigned)) = (signed_int(&left), unsigned_int(&right)) {
    return if signed < 0 {
      let unsigned = i128::try_from(unsigned).map_err(|_| Error::ValueOutOfRange)?;
      signed_arith(op, signed, unsigned, 16, saturate, div_null)
    } else {
      unsigned_arith(op, signed as u128, unsigned, 16, saturate, div_null)
    };
  }
  if let (Some(unsigned), Some(signed)) = (unsigned_int(&left), signed_int(&right)) {
    return if signed < 0 {
      let unsigned = i128::try_from(unsigned).map_err(|_| Error::ValueOutOfRange)?;
      signed_arith(op, unsigned, signed, 16, saturate, div_null)
    } else {
      unsigned_arith(op, unsigned, signed as u128, 16, saturate, div_null)
    };
  }
  if matches!(left, OwnedDatum::Float4(_) | OwnedDatum::Float8(_))
    || matches!(right, OwnedDatum::Float4(_) | OwnedDatum::Float8(_))
  {
    return float_arith(op, &left, &right, div_null);
  }
  if matches!(left, OwnedDatum::Numeric(_)) || matches!(right, OwnedDatum::Numeric(_)) {
    return numeric_arith(op, &left, &right, div_null);
  }
  Err(Error::TypeMismatch)
}

pub(super) fn float_of(value: &OwnedDatum) -> Option<f64> {
  match value {
    OwnedDatum::Float4(v) => Some(f64::from(*v)),
    OwnedDatum::Float8(v) => Some(*v),
    OwnedDatum::Numeric(v) => v.to_f64_lossy(),
    _ => signed_int(value)
      .map(|v| v as f64)
      .or_else(|| unsigned_int(value).map(|v| v as f64)),
  }
}

pub(crate) fn negate(value: &OwnedDatum, policy: EvalPolicy) -> Result<OwnedDatum> {
  if policy.is_null(value) {
    return Ok(OwnedDatum::Null);
  }
  let saturate = policy.overflow_saturate;
  let out = match value {
    OwnedDatum::Int1(inner) => signed_datum(1, -i128::from(*inner), saturate)?,
    OwnedDatum::Int2(inner) => signed_datum(2, -i128::from(*inner), saturate)?,
    OwnedDatum::Int4(inner) => signed_datum(4, -i128::from(*inner), saturate)?,
    OwnedDatum::Int8(inner) => signed_datum(8, -i128::from(*inner), saturate)?,
    OwnedDatum::Int128(inner) => match inner.get().checked_neg() {
      Some(value) => OwnedDatum::Int128(value.into()),
      None if saturate => OwnedDatum::Int128(i128::MAX.into()),
      None => return Err(Error::Overflow),
    },
    OwnedDatum::Numeric(inner) => OwnedDatum::Numeric(inner.neg_val()),
    OwnedDatum::Float4(inner) => OwnedDatum::Float4(-inner),
    OwnedDatum::Float8(inner) => OwnedDatum::Float8(-inner),
    _ => return Err(Error::TypeMismatch),
  };
  Ok(out)
}
