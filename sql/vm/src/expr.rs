use std::cmp::Ordering;

use anydb_base::OwnedDatum;

use crate::{Error, Result, scope::VarScope};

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

/// Boolean operator with SQL three-valued semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LogicalOp {
  /// Conjunction.
  And,
  /// Disjunction.
  Or,
}

/// Scalar expression evaluated inside a routine.
///
/// Dialect front ends compile their full expression grammar into these forms
/// or hand a whole SQL expression back to the host through a statement. The VM
/// only needs enough arithmetic and comparison to drive control flow.
#[derive(Debug, Clone, PartialEq)]
pub enum RoutineExpr {
  /// Constant value.
  Constant(OwnedDatum),
  /// Variable read from the active scope.
  Variable(String),
  /// Arithmetic negation.
  Negate(Box<RoutineExpr>),
  /// Boolean negation.
  Not(Box<RoutineExpr>),
  /// Arithmetic operation.
  Arithmetic {
    /// Operator.
    op: ArithOp,
    /// Left operand.
    left: Box<RoutineExpr>,
    /// Right operand.
    right: Box<RoutineExpr>,
  },
  /// Comparison.
  Compare {
    /// Operator.
    op: CompareOp,
    /// Left operand.
    left: Box<RoutineExpr>,
    /// Right operand.
    right: Box<RoutineExpr>,
  },
  /// Boolean conjunction or disjunction.
  Logical {
    /// Operator.
    op: LogicalOp,
    /// Left operand.
    left: Box<RoutineExpr>,
    /// Right operand.
    right: Box<RoutineExpr>,
  },
}

impl RoutineExpr {
  /// Evaluates the expression against the current scope.
  pub fn eval(&self, scope: &VarScope) -> Result<OwnedDatum> {
    match self {
      Self::Constant(value) => Ok(value.clone()),
      Self::Variable(name) => scope
        .lookup(name)
        .cloned()
        .ok_or_else(|| Error::UndefinedVar(name.clone())),
      Self::Negate(value) => negate(&value.eval(scope)?),
      Self::Not(value) => match value.eval(scope)? {
        OwnedDatum::Bool(flag) => Ok(OwnedDatum::Bool(!flag)),
        OwnedDatum::Null => Ok(OwnedDatum::Null),
        _ => Err(Error::NotBoolean),
      },
      Self::Arithmetic { op, left, right } => {
        arithmetic(*op, left.eval(scope)?, right.eval(scope)?)
      }
      Self::Compare { op, left, right } => compare(*op, &left.eval(scope)?, &right.eval(scope)?),
      Self::Logical { op, left, right } => logical(*op, &left.eval(scope)?, &right.eval(scope)?),
    }
  }
}

fn arith_i128(op: ArithOp, left: i128, right: i128) -> Result<i128> {
  let value = match op {
    ArithOp::Add => left.checked_add(right),
    ArithOp::Sub => left.checked_sub(right),
    ArithOp::Mul => left.checked_mul(right),
    ArithOp::Div => {
      if right == 0 {
        return Err(Error::DivisionByZero);
      }
      left.checked_div(right)
    }
    ArithOp::Rem => {
      if right == 0 {
        return Err(Error::DivisionByZero);
      }
      left.checked_rem(right)
    }
  };
  value.ok_or(Error::Overflow)
}

fn arith_u128(op: ArithOp, left: u128, right: u128) -> Result<u128> {
  let value = match op {
    ArithOp::Add => left.checked_add(right),
    ArithOp::Sub => left.checked_sub(right),
    ArithOp::Mul => left.checked_mul(right),
    ArithOp::Div => {
      if right == 0 {
        return Err(Error::DivisionByZero);
      }
      left.checked_div(right)
    }
    ArithOp::Rem => {
      if right == 0 {
        return Err(Error::DivisionByZero);
      }
      left.checked_rem(right)
    }
  };
  value.ok_or(Error::Overflow)
}

macro_rules! signed_arith_arms {
  ($op:expr, $left:expr, $right:expr) => {
    match ($left, $right) {
      (OwnedDatum::Int1(a), OwnedDatum::Int1(b)) => arith_i128($op, i128::from(*a), i128::from(*b))
        .and_then(|value| {
          i8::try_from(value)
            .map(OwnedDatum::Int1)
            .map_err(|_| Error::Overflow)
        }),
      (OwnedDatum::Int2(a), OwnedDatum::Int2(b)) => arith_i128($op, i128::from(*a), i128::from(*b))
        .and_then(|value| {
          i16::try_from(value)
            .map(OwnedDatum::Int2)
            .map_err(|_| Error::Overflow)
        }),
      (OwnedDatum::Int4(a), OwnedDatum::Int4(b)) => arith_i128($op, i128::from(*a), i128::from(*b))
        .and_then(|value| {
          i32::try_from(value)
            .map(OwnedDatum::Int4)
            .map_err(|_| Error::Overflow)
        }),
      (OwnedDatum::Int8(a), OwnedDatum::Int8(b)) => arith_i128($op, i128::from(*a), i128::from(*b))
        .and_then(|value| {
          i64::try_from(value)
            .map(OwnedDatum::Int8)
            .map_err(|_| Error::Overflow)
        }),
      (OwnedDatum::Int128(a), OwnedDatum::Int128(b)) => {
        arith_i128($op, *a, *b).map(OwnedDatum::Int128)
      }
      _ => return Err(Error::TypeMismatch),
    }
  };
}

macro_rules! unsigned_arith_arms {
  ($op:expr, $left:expr, $right:expr) => {
    match ($left, $right) {
      (OwnedDatum::Uint1(a), OwnedDatum::Uint1(b)) => {
        arith_u128($op, u128::from(*a), u128::from(*b)).and_then(|value| {
          u8::try_from(value)
            .map(OwnedDatum::Uint1)
            .map_err(|_| Error::Overflow)
        })
      }
      (OwnedDatum::Uint2(a), OwnedDatum::Uint2(b)) => {
        arith_u128($op, u128::from(*a), u128::from(*b)).and_then(|value| {
          u16::try_from(value)
            .map(OwnedDatum::Uint2)
            .map_err(|_| Error::Overflow)
        })
      }
      (OwnedDatum::Uint4(a), OwnedDatum::Uint4(b)) => {
        arith_u128($op, u128::from(*a), u128::from(*b)).and_then(|value| {
          u32::try_from(value)
            .map(OwnedDatum::Uint4)
            .map_err(|_| Error::Overflow)
        })
      }
      (OwnedDatum::Uint8(a), OwnedDatum::Uint8(b)) => {
        arith_u128($op, u128::from(*a), u128::from(*b)).and_then(|value| {
          u64::try_from(value)
            .map(OwnedDatum::Uint8)
            .map_err(|_| Error::Overflow)
        })
      }
      (OwnedDatum::Uint128(a), OwnedDatum::Uint128(b)) => {
        arith_u128($op, *a, *b).map(OwnedDatum::Uint128)
      }
      _ => return Err(Error::TypeMismatch),
    }
  };
}

fn arith_f32(op: ArithOp, left: f32, right: f32) -> Result<f32> {
  match op {
    ArithOp::Add => Ok(left + right),
    ArithOp::Sub => Ok(left - right),
    ArithOp::Mul => Ok(left * right),
    ArithOp::Div | ArithOp::Rem if right == 0.0 => Err(Error::DivisionByZero),
    ArithOp::Div => Ok(left / right),
    ArithOp::Rem => Ok(left % right),
  }
}

fn arith_f64(op: ArithOp, left: f64, right: f64) -> Result<f64> {
  match op {
    ArithOp::Add => Ok(left + right),
    ArithOp::Sub => Ok(left - right),
    ArithOp::Mul => Ok(left * right),
    ArithOp::Div | ArithOp::Rem if right == 0.0 => Err(Error::DivisionByZero),
    ArithOp::Div => Ok(left / right),
    ArithOp::Rem => Ok(left % right),
  }
}

fn arithmetic(op: ArithOp, left: OwnedDatum, right: OwnedDatum) -> Result<OwnedDatum> {
  if matches!(
    (&left, &right),
    (
      OwnedDatum::Int1(_)
        | OwnedDatum::Int2(_)
        | OwnedDatum::Int4(_)
        | OwnedDatum::Int8(_)
        | OwnedDatum::Int128(_),
      OwnedDatum::Int1(_)
        | OwnedDatum::Int2(_)
        | OwnedDatum::Int4(_)
        | OwnedDatum::Int8(_)
        | OwnedDatum::Int128(_)
    )
  ) {
    return signed_arith_arms!(op, &left, &right);
  }
  if matches!(
    (&left, &right),
    (
      OwnedDatum::Uint1(_)
        | OwnedDatum::Uint2(_)
        | OwnedDatum::Uint4(_)
        | OwnedDatum::Uint8(_)
        | OwnedDatum::Uint128(_),
      OwnedDatum::Uint1(_)
        | OwnedDatum::Uint2(_)
        | OwnedDatum::Uint4(_)
        | OwnedDatum::Uint8(_)
        | OwnedDatum::Uint128(_)
    )
  ) {
    return unsigned_arith_arms!(op, &left, &right);
  }
  match (&left, &right) {
    (OwnedDatum::Float4(a), OwnedDatum::Float4(b)) => {
      Ok(OwnedDatum::Float4(arith_f32(op, *a, *b)?))
    }
    (OwnedDatum::Float8(a), OwnedDatum::Float8(b)) => {
      Ok(OwnedDatum::Float8(arith_f64(op, *a, *b)?))
    }
    _ => Err(Error::TypeMismatch),
  }
}

fn negate(value: &OwnedDatum) -> Result<OwnedDatum> {
  let out = match value {
    OwnedDatum::Int1(inner) => OwnedDatum::Int1(inner.checked_neg().ok_or(Error::Overflow)?),
    OwnedDatum::Int2(inner) => OwnedDatum::Int2(inner.checked_neg().ok_or(Error::Overflow)?),
    OwnedDatum::Int4(inner) => OwnedDatum::Int4(inner.checked_neg().ok_or(Error::Overflow)?),
    OwnedDatum::Int8(inner) => OwnedDatum::Int8(inner.checked_neg().ok_or(Error::Overflow)?),
    OwnedDatum::Int128(inner) => OwnedDatum::Int128(inner.checked_neg().ok_or(Error::Overflow)?),
    OwnedDatum::Float4(inner) => OwnedDatum::Float4(-inner),
    OwnedDatum::Float8(inner) => OwnedDatum::Float8(-inner),
    _ => return Err(Error::TypeMismatch),
  };
  Ok(out)
}

fn signed_int(value: &OwnedDatum) -> Option<i128> {
  match value {
    OwnedDatum::Int1(inner) => Some(i128::from(*inner)),
    OwnedDatum::Int2(inner) => Some(i128::from(*inner)),
    OwnedDatum::Int4(inner) => Some(i128::from(*inner)),
    OwnedDatum::Int8(inner) => Some(i128::from(*inner)),
    OwnedDatum::Int128(inner) => Some(*inner),
    _ => None,
  }
}

fn unsigned_int(value: &OwnedDatum) -> Option<u128> {
  match value {
    OwnedDatum::Uint1(inner) => Some(u128::from(*inner)),
    OwnedDatum::Uint2(inner) => Some(u128::from(*inner)),
    OwnedDatum::Uint4(inner) => Some(u128::from(*inner)),
    OwnedDatum::Uint8(inner) => Some(u128::from(*inner)),
    OwnedDatum::Uint128(inner) => Some(*inner),
    _ => None,
  }
}

/// Converts a scalar to the loop counter type.
pub(crate) fn as_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int2(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int4(inner) => Some(i64::from(*inner)),
    OwnedDatum::Int8(inner) => Some(*inner),
    OwnedDatum::Uint1(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint2(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint4(inner) => Some(i64::from(*inner)),
    OwnedDatum::Uint8(inner) => i64::try_from(*inner).ok(),
    OwnedDatum::Int128(inner) => i64::try_from(*inner).ok(),
    OwnedDatum::Uint128(inner) => i64::try_from(*inner).ok(),
    _ => None,
  }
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

fn compare(op: CompareOp, left: &OwnedDatum, right: &OwnedDatum) -> Result<OwnedDatum> {
  if matches!(left, OwnedDatum::Null) || matches!(right, OwnedDatum::Null) {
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
  } else {
    match (left, right) {
      (OwnedDatum::Float4(a), OwnedDatum::Float4(b)) => float_order(f64::from(*a), f64::from(*b)),
      (OwnedDatum::Float8(a), OwnedDatum::Float8(b)) => float_order(*a, *b),
      (OwnedDatum::Text(a), OwnedDatum::Text(b)) => a.as_str().cmp(b.as_str()),
      (OwnedDatum::Bytea(a), OwnedDatum::Bytea(b)) => a.as_ref().cmp(b.as_ref()),
      (OwnedDatum::Bool(a), OwnedDatum::Bool(b)) => a.cmp(b),
      _ => return Err(Error::TypeMismatch),
    }
  };
  Ok(OwnedDatum::Bool(ordering_matches(op, ordering)))
}

fn bool_operand(value: &OwnedDatum) -> Result<Option<bool>> {
  match value {
    OwnedDatum::Bool(flag) => Ok(Some(*flag)),
    OwnedDatum::Null => Ok(None),
    _ => Err(Error::NotBoolean),
  }
}

fn logical(op: LogicalOp, left: &OwnedDatum, right: &OwnedDatum) -> Result<OwnedDatum> {
  let left = bool_operand(left)?;
  let right = bool_operand(right)?;
  let out = match op {
    LogicalOp::And => match (left, right) {
      (Some(false), _) | (_, Some(false)) => OwnedDatum::Bool(false),
      (Some(true), Some(true)) => OwnedDatum::Bool(true),
      _ => OwnedDatum::Null,
    },
    LogicalOp::Or => match (left, right) {
      (Some(true), _) | (_, Some(true)) => OwnedDatum::Bool(true),
      (Some(false), Some(false)) => OwnedDatum::Bool(false),
      _ => OwnedDatum::Null,
    },
  };
  Ok(out)
}
