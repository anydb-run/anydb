use core::cmp::Ordering;

use anydb_base::{OwnedDatum, SqlDecimal};
use anydb_sql_dialect::{DivByZeroMode, OverflowMode, SqlDialect};
use hipstr::LocalHipStr;

use crate::{
  Error, Result,
  scope::{VarScope, VarValue},
};

/// Maximum native recursion depth for one scalar expression tree.
const MAX_EXPR_DEPTH: u16 = 64;

/// Compile-time dialect policy projected into the interpreter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvalPolicy {
  /// Division by zero yields `NULL` instead of an error.
  pub div_by_zero_null: bool,
  /// Integer overflow saturates instead of raising.
  pub overflow_saturate: bool,
  /// Empty string is SQL `NULL` (Oracle).
  pub empty_str_is_null: bool,
}

impl EvalPolicy {
  /// Strict PostgreSQL semantics.
  pub const PG: Self = Self {
    div_by_zero_null: false,
    overflow_saturate: false,
    empty_str_is_null: false,
  };

  /// Projects a compile-time [`SqlDialect`] into the interpreter policy.
  pub fn for_dialect<D: SqlDialect>() -> Self {
    Self {
      div_by_zero_null: matches!(D::DIV_BY_ZERO, DivByZeroMode::NullWarning),
      overflow_saturate: matches!(D::OVERFLOW_MODE, OverflowMode::SaturateWarning),
      empty_str_is_null: D::EMPTY_STR_IS_NULL,
    }
  }

  /// Whether `value` is SQL `NULL` under this policy.
  fn is_null(self, value: &OwnedDatum) -> bool {
    match value {
      OwnedDatum::Null => true,
      OwnedDatum::Text(text) => self.empty_str_is_null && text.is_empty(),
      _ => false,
    }
  }
}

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

/// One expression evaluated by the host instead of the VM.
#[derive(Debug, Clone, PartialEq)]
pub struct HostExpr {
  /// SQL text or registered expression name.
  pub sql: LocalHipStr<'static>,
  /// Bound arguments.
  pub arg_li: Vec<RoutineExpr>,
}

/// One `CASE WHEN ... THEN ...` arm.
#[derive(Debug, Clone, PartialEq)]
pub struct CaseWhen {
  /// Arm predicate or compared value.
  pub when: RoutineExpr,
  /// Arm result.
  pub then: RoutineExpr,
}

/// Expression form of `IS TRUE/FALSE/UNKNOWN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TruthValue {
  /// `IS TRUE`.
  True,
  /// `IS FALSE`.
  False,
  /// `IS UNKNOWN`.
  Unknown,
}

/// Scalar expression evaluated inside a routine.
#[derive(Debug, Clone, PartialEq)]
pub enum RoutineExpr {
  /// Constant value.
  Constant(OwnedDatum),
  /// Variable read from the active scope.
  Variable(LocalHipStr<'static>),
  /// Expression evaluated by the host.
  HostExpr(Box<HostExpr>),
  /// Named field of a composite value.
  Field {
    /// Addressed composite.
    base: Box<RoutineExpr>,
    /// Field name.
    field: LocalHipStr<'static>,
  },
  /// Positional element of a composite or array value.
  Index {
    /// Addressed composite.
    base: Box<RoutineExpr>,
    /// Zero-based element expression.
    index: Box<RoutineExpr>,
  },
  /// `expr IS [NOT] NULL`.
  IsNull {
    /// Tested value.
    expr: Box<RoutineExpr>,
    /// Whether the test is negated.
    negated: bool,
  },
  /// `expr IS [NOT] TRUE/FALSE/UNKNOWN`.
  IsTruth {
    /// Tested value.
    expr: Box<RoutineExpr>,
    /// Expected truth value.
    expected: TruthValue,
    /// Whether the test is negated.
    negated: bool,
  },
  /// String concatenation.
  Concat {
    /// Left operand.
    left: Box<RoutineExpr>,
    /// Right operand.
    right: Box<RoutineExpr>,
  },
  /// Simple or searched `CASE`.
  Case {
    /// Optional operand compared with every arm.
    operand: Option<Box<RoutineExpr>>,
    /// `WHEN ... THEN ...` arms.
    when_li: Vec<CaseWhen>,
    /// Optional `ELSE` result.
    else_expr: Option<Box<RoutineExpr>>,
  },
  /// `FOUND` of the last `SELECT INTO` or DML statement.
  Found,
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
  /// Boolean conjunction or disjunction with short-circuit evaluation.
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
  /// Evaluates with strict PostgreSQL semantics.
  pub fn eval(&self, scope: &VarScope) -> Result<OwnedDatum> {
    self.eval_with(scope, EvalPolicy::PG, 0)
  }

  /// Evaluates against `scope` under `policy` with a bounded native depth.
  pub fn eval_with(&self, scope: &VarScope, policy: EvalPolicy, depth: u16) -> Result<OwnedDatum> {
    if depth > MAX_EXPR_DEPTH {
      return Err(Error::DepthLimit);
    }
    let next = depth + 1;
    match self {
      Self::Constant(value) => Ok(value.clone()),
      Self::Variable(name) => scope
        .lookup(name)
        .and_then(VarValue::as_scalar)
        .cloned()
        .ok_or_else(|| Error::UndefinedVar(name.clone())),
      Self::HostExpr(_) | Self::Found => Err(Error::HostExprNeedsHost),
      Self::Field { base, field } => field_of(scope, base, field),
      Self::Index { base, index } => {
        let position = as_i64(&index.eval_with(scope, policy, next)?)?;
        index_of(scope, base, position)
      }
      Self::IsNull { expr, negated } => {
        let value = expr.eval_with(scope, policy, next)?;
        Ok(OwnedDatum::Bool(policy.is_null(&value) != *negated))
      }
      Self::IsTruth {
        expr,
        expected,
        negated,
      } => {
        let value = expr.eval_with(scope, policy, next)?;
        let actual = match value {
          OwnedDatum::Null => TruthValue::Unknown,
          OwnedDatum::Bool(flag) => {
            if flag {
              TruthValue::True
            } else {
              TruthValue::False
            }
          }
          _ => return Err(Error::NotBoolean),
        };
        Ok(OwnedDatum::Bool((actual == *expected) != *negated))
      }
      Self::Concat { left, right } => {
        let left = left.eval_with(scope, policy, next)?;
        let right = right.eval_with(scope, policy, next)?;
        if policy.is_null(&left) || policy.is_null(&right) {
          return Ok(OwnedDatum::Null);
        }
        let (Some(left), Some(right)) = (text_of(&left), text_of(&right)) else {
          return Err(Error::TypeMismatch);
        };
        let mut out = left;
        out.push_str(right.as_str());
        Ok(OwnedDatum::Text(out))
      }
      Self::Case {
        operand,
        when_li,
        else_expr,
      } => {
        let operand = match operand {
          Some(operand) => Some(operand.eval_with(scope, policy, next)?),
          None => None,
        };
        for arm in when_li {
          let matched = match &operand {
            Some(operand) => {
              let when = arm.when.eval_with(scope, policy, next)?;
              compare(CompareOp::Eq, operand, &when, policy)? == OwnedDatum::Bool(true)
            }
            None => matches!(
              arm.when.eval_with(scope, policy, next)?,
              OwnedDatum::Bool(true)
            ),
          };
          if matched {
            return arm.then.eval_with(scope, policy, next);
          }
        }
        match else_expr {
          Some(expr) => expr.eval_with(scope, policy, next),
          None => Ok(OwnedDatum::Null),
        }
      }
      Self::Negate(value) => negate(&value.eval_with(scope, policy, next)?, policy),
      Self::Not(value) => match value.eval_with(scope, policy, next)? {
        OwnedDatum::Bool(flag) => Ok(OwnedDatum::Bool(!flag)),
        OwnedDatum::Null => Ok(OwnedDatum::Null),
        _ => Err(Error::NotBoolean),
      },
      Self::Arithmetic { op, left, right } => arithmetic(
        *op,
        left.eval_with(scope, policy, next)?,
        right.eval_with(scope, policy, next)?,
        policy,
      ),
      Self::Compare { op, left, right } => compare(
        *op,
        &left.eval_with(scope, policy, next)?,
        &right.eval_with(scope, policy, next)?,
        policy,
      ),
      Self::Logical { op, left, right } => {
        let left = left.eval_with(scope, policy, next)?;
        let left = bool_operand(&left)?;
        match (op, left) {
          (LogicalOp::And, Some(false)) => Ok(OwnedDatum::Bool(false)),
          (LogicalOp::Or, Some(true)) => Ok(OwnedDatum::Bool(true)),
          (LogicalOp::And, Some(true)) => {
            let right = right.eval_with(scope, policy, next)?;
            match bool_operand(&right)? {
              Some(flag) => Ok(OwnedDatum::Bool(flag)),
              None => Ok(OwnedDatum::Null),
            }
          }
          (LogicalOp::Or, Some(false)) => {
            let right = right.eval_with(scope, policy, next)?;
            match bool_operand(&right)? {
              Some(flag) => Ok(OwnedDatum::Bool(flag)),
              None => Ok(OwnedDatum::Null),
            }
          }
          (LogicalOp::And, None) => {
            let right = right.eval_with(scope, policy, next)?;
            match bool_operand(&right)? {
              Some(false) => Ok(OwnedDatum::Bool(false)),
              _ => Ok(OwnedDatum::Null),
            }
          }
          (LogicalOp::Or, None) => {
            let right = right.eval_with(scope, policy, next)?;
            match bool_operand(&right)? {
              Some(true) => Ok(OwnedDatum::Bool(true)),
              _ => Ok(OwnedDatum::Null),
            }
          }
        }
      }
    }
  }
}

fn text_of(value: &OwnedDatum) -> Option<LocalHipStr<'static>> {
  match value {
    OwnedDatum::Text(text) => Some(text.clone()),
    _ => None,
  }
}

fn field_of(scope: &VarScope, base: &RoutineExpr, field: &str) -> Result<OwnedDatum> {
  let RoutineExpr::Variable(name) = base else {
    return Err(Error::BadPlace);
  };
  let Some(VarValue::Record(field_li)) = scope.lookup(name) else {
    return Err(Error::BadPlace);
  };
  let Some(position) = field
    .parse::<usize>()
    .ok()
    .and_then(|pos| pos.checked_sub(1))
  else {
    return Err(Error::BadPlace);
  };
  field_li.get(position).cloned().ok_or(Error::BadPlace)
}

fn index_of(scope: &VarScope, base: &RoutineExpr, position: i64) -> Result<OwnedDatum> {
  let RoutineExpr::Variable(name) = base else {
    return Err(Error::BadPlace);
  };
  let position = usize::try_from(position).map_err(|_| Error::BadPlace)?;
  match scope.lookup(name) {
    Some(VarValue::Record(item_li) | VarValue::Array(item_li)) => {
      item_li.get(position).cloned().ok_or(Error::BadPlace)
    }
    Some(VarValue::Scalar(_)) | None => Err(Error::BadPlace),
  }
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

fn i128_arith(op: ArithOp, left: i128, right: i128, div_null: bool) -> Result<Option<i128>> {
  let value = match op {
    ArithOp::Add => left.checked_add(right),
    ArithOp::Sub => left.checked_sub(right),
    ArithOp::Mul => left.checked_mul(right),
    ArithOp::Div => {
      if right == 0 {
        return Ok(if div_null {
          None
        } else {
          return Err(Error::DivisionByZero);
        });
      }
      left.checked_div(right)
    }
    ArithOp::Rem => {
      if right == 0 {
        return Ok(if div_null {
          None
        } else {
          return Err(Error::DivisionByZero);
        });
      }
      // `i128::MIN % -1` overflows the hardware operation but is zero.
      if left == i128::MIN && right == -1 {
        Some(0)
      } else {
        left.checked_rem(right)
      }
    }
  };
  Ok(value)
}

fn u128_arith(op: ArithOp, left: u128, right: u128, div_null: bool) -> Result<Option<u128>> {
  let value = match op {
    ArithOp::Add => left.checked_add(right),
    ArithOp::Sub => left.checked_sub(right),
    ArithOp::Mul => left.checked_mul(right),
    ArithOp::Div => {
      if right == 0 {
        return Ok(if div_null {
          None
        } else {
          return Err(Error::DivisionByZero);
        });
      }
      left.checked_div(right)
    }
    ArithOp::Rem => {
      if right == 0 {
        return Ok(if div_null {
          None
        } else {
          return Err(Error::DivisionByZero);
        });
      }
      left.checked_rem(right)
    }
  };
  Ok(value)
}

fn signed_datum(width: u8, value: i128, saturate: bool) -> Result<OwnedDatum> {
  let (min, max) = match width {
    1 => (i128::from(i8::MIN), i128::from(i8::MAX)),
    2 => (i128::from(i16::MIN), i128::from(i16::MAX)),
    4 => (i128::from(i32::MIN), i128::from(i32::MAX)),
    8 => (i128::from(i64::MIN), i128::from(i64::MAX)),
    _ => {
      return Ok(OwnedDatum::Int128(value));
    }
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
    _ => return Ok(OwnedDatum::Uint128(value)),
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

fn numeric_of(value: &OwnedDatum) -> Option<SqlDecimal> {
  match value {
    OwnedDatum::Int1(v) => Some(SqlDecimal::from(i128::from(*v))),
    OwnedDatum::Int2(v) => Some(SqlDecimal::from(i128::from(*v))),
    OwnedDatum::Int4(v) => Some(SqlDecimal::from(i128::from(*v))),
    OwnedDatum::Int8(v) => Some(SqlDecimal::from(i128::from(*v))),
    OwnedDatum::Int128(v) => Some(SqlDecimal::from(*v)),
    OwnedDatum::Uint1(v) => Some(SqlDecimal::from(u128::from(*v))),
    OwnedDatum::Uint2(v) => Some(SqlDecimal::from(u128::from(*v))),
    OwnedDatum::Uint4(v) => Some(SqlDecimal::from(u128::from(*v))),
    OwnedDatum::Uint8(v) => Some(SqlDecimal::from(u128::from(*v))),
    OwnedDatum::Uint128(v) => Some(SqlDecimal::from(*v)),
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
    ArithOp::Rem => return Err(Error::TypeMismatch),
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

fn arithmetic(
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
    return match i128_arith(op, a, b, div_null)? {
      Some(value) => signed_datum(width, value, saturate),
      None => Ok(OwnedDatum::Null),
    };
  }
  if let (Some(a), Some(b)) = (unsigned_int(&left), unsigned_int(&right)) {
    let width = unsigned_width(&left)
      .unwrap_or(16)
      .max(unsigned_width(&right).unwrap_or(16));
    return match u128_arith(op, a, b, div_null)? {
      Some(value) => unsigned_datum(width, value, saturate),
      None => Ok(OwnedDatum::Null),
    };
  }
  if let (Some(signed), Some(unsigned)) = (signed_int(&left), unsigned_int(&right)) {
    return if signed < 0 {
      let unsigned = i128::try_from(unsigned).map_err(|_| Error::ValueOutOfRange)?;
      match i128_arith(op, signed, unsigned, div_null)? {
        Some(value) => signed_datum(16, value, saturate),
        None => Ok(OwnedDatum::Null),
      }
    } else {
      match u128_arith(op, signed as u128, unsigned, div_null)? {
        Some(value) => unsigned_datum(16, value, saturate),
        None => Ok(OwnedDatum::Null),
      }
    };
  }
  if let (Some(unsigned), Some(signed)) = (unsigned_int(&left), signed_int(&right)) {
    return if signed < 0 {
      let unsigned = i128::try_from(unsigned).map_err(|_| Error::ValueOutOfRange)?;
      match i128_arith(op, unsigned, signed, div_null)? {
        Some(value) => signed_datum(16, value, saturate),
        None => Ok(OwnedDatum::Null),
      }
    } else {
      match u128_arith(op, unsigned, signed as u128, div_null)? {
        Some(value) => unsigned_datum(16, value, saturate),
        None => Ok(OwnedDatum::Null),
      }
    };
  }
  if matches!(left, OwnedDatum::Numeric(_)) || matches!(right, OwnedDatum::Numeric(_)) {
    return numeric_arith(op, &left, &right, div_null);
  }
  match (&left, &right) {
    (OwnedDatum::Float4(a), OwnedDatum::Float4(b)) => {
      arith_f64(op, f64::from(*a), f64::from(*b), div_null)
    }
    (OwnedDatum::Float4(a), OwnedDatum::Float8(b)) => arith_f64(op, f64::from(*a), *b, div_null),
    (OwnedDatum::Float8(a), OwnedDatum::Float4(b)) => arith_f64(op, *a, f64::from(*b), div_null),
    (OwnedDatum::Float8(a), OwnedDatum::Float8(b)) => arith_f64(op, *a, *b, div_null),
    _ if matches!(left, OwnedDatum::Float4(_) | OwnedDatum::Float8(_))
      || matches!(right, OwnedDatum::Float4(_) | OwnedDatum::Float8(_)) =>
    {
      let a = float_of(&left).ok_or(Error::TypeMismatch)?;
      let b = float_of(&right).ok_or(Error::TypeMismatch)?;
      arith_f64(op, a, b, div_null)
    }
    _ => Err(Error::TypeMismatch),
  }
}

fn float_of(value: &OwnedDatum) -> Option<f64> {
  match value {
    OwnedDatum::Float4(v) => Some(f64::from(*v)),
    OwnedDatum::Float8(v) => Some(*v),
    _ => signed_int(value)
      .map(|v| v as f64)
      .or_else(|| unsigned_int(value).map(|v| v as f64)),
  }
}

fn negate(value: &OwnedDatum, policy: EvalPolicy) -> Result<OwnedDatum> {
  if policy.is_null(value) {
    return Ok(OwnedDatum::Null);
  }
  let out = match value {
    OwnedDatum::Int1(inner) => signed_datum(1, -i128::from(*inner), policy.overflow_saturate)?,
    OwnedDatum::Int2(inner) => signed_datum(2, -i128::from(*inner), policy.overflow_saturate)?,
    OwnedDatum::Int4(inner) => signed_datum(4, -i128::from(*inner), policy.overflow_saturate)?,
    OwnedDatum::Int8(inner) => signed_datum(8, -i128::from(*inner), policy.overflow_saturate)?,
    OwnedDatum::Int128(inner) => OwnedDatum::Int128(inner.checked_neg().ok_or(Error::Overflow)?),
    OwnedDatum::Numeric(inner) => OwnedDatum::Numeric(inner.neg_val()),
    OwnedDatum::Float4(inner) => OwnedDatum::Float4(-inner),
    OwnedDatum::Float8(inner) => OwnedDatum::Float8(-inner),
    _ => return Err(Error::TypeMismatch),
  };
  Ok(out)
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

fn compare(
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
  } else if matches!(left, OwnedDatum::Numeric(_)) || matches!(right, OwnedDatum::Numeric(_)) {
    let (Some(a), Some(b)) = (numeric_of(left), numeric_of(right)) else {
      return Err(Error::TypeMismatch);
    };
    a.cmp(&b)
  } else if matches!(left, OwnedDatum::Float4(_) | OwnedDatum::Float8(_))
    || matches!(right, OwnedDatum::Float4(_) | OwnedDatum::Float8(_))
  {
    let (Some(a), Some(b)) = (float_of(left), float_of(right)) else {
      return Err(Error::TypeMismatch);
    };
    float_order(a, b)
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
      (OwnedDatum::TimeTz(ah, ao), OwnedDatum::TimeTz(bh, bo)) => (ah, ao).cmp(&(bh, bo)),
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

/// Converts a scalar to the loop counter type.
///
/// `NULL` is reported as [`Error::NullBound`], a non-integer as
/// [`Error::TypeMismatch`] and an out-of-range integer as
/// [`Error::ValueOutOfRange`].
pub(crate) fn as_i64(value: &OwnedDatum) -> Result<i64> {
  match value {
    OwnedDatum::Null => Err(Error::NullBound),
    OwnedDatum::Int1(inner) => Ok(i64::from(*inner)),
    OwnedDatum::Int2(inner) => Ok(i64::from(*inner)),
    OwnedDatum::Int4(inner) => Ok(i64::from(*inner)),
    OwnedDatum::Int8(inner) => Ok(*inner),
    OwnedDatum::Uint1(inner) => Ok(i64::from(*inner)),
    OwnedDatum::Uint2(inner) => Ok(i64::from(*inner)),
    OwnedDatum::Uint4(inner) => Ok(i64::from(*inner)),
    OwnedDatum::Uint8(inner) => i64::try_from(*inner).map_err(|_| Error::ValueOutOfRange),
    OwnedDatum::Int128(inner) => i64::try_from(*inner).map_err(|_| Error::ValueOutOfRange),
    OwnedDatum::Uint128(inner) => i64::try_from(*inner).map_err(|_| Error::ValueOutOfRange),
    _ => Err(Error::TypeMismatch),
  }
}
