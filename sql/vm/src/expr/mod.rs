use anydb_base::OwnedDatum;
use anydb_sql_dialect::{DivByZeroMode, OverflowMode, SqlDialect};
use hipstr::LocalHipStr;

mod arith;
mod cmp;
mod host_op;
mod interp;

pub use arith::ArithOp;
pub(crate) use arith::{arithmetic, negate};
pub use cmp::CompareOp;
pub(crate) use cmp::compare;
pub use host_op::{HostOp, TriggerEventKind};
pub(crate) use interp::{ExprInterp, Step};

use crate::{
  Error, Result,
  scope::{VarScope, VarValue},
};

/// Maximum native recursion depth for one scalar expression tree.
pub(crate) const MAX_EXPR_DEPTH: u16 = 64;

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
  pub(crate) fn is_null(self, value: &OwnedDatum) -> bool {
    match value {
      OwnedDatum::Null => true,
      OwnedDatum::Text(text) => self.empty_str_is_null && text.is_empty(),
      _ => false,
    }
  }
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
  /// Typed operation delegated to the host.
  pub op: HostOp,
  /// Arguments evaluated by the VM before the operation runs.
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
    /// One-based element expression.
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
  ///
  /// This is the pure driver of the crate's single evaluation path: the
  /// task-stack engine in [`ExprInterp`] drains every task in one call,
  /// because a host-free expression never reports [`Step::HostNeeded`].
  pub fn eval_with(&self, scope: &VarScope, policy: EvalPolicy, depth: u16) -> Result<OwnedDatum> {
    let mut interp = ExprInterp::pure(self, scope, policy, depth);
    match interp.step()? {
      Step::Done(value) => Ok(value),
      Step::HostNeeded { .. } => Err(Error::HostExprNeedsHost),
    }
  }
}

pub(crate) fn text_of(value: &OwnedDatum) -> Option<LocalHipStr<'static>> {
  match value {
    OwnedDatum::Text(text) => Some(text.clone()),
    _ => None,
  }
}

pub(crate) fn field_of(scope: &VarScope, base: &RoutineExpr, field: &str) -> Result<OwnedDatum> {
  let RoutineExpr::Variable(name) = base else {
    return Err(Error::BadPlace);
  };
  let Some(VarValue::Record(record)) = scope.lookup(name) else {
    return Err(Error::BadPlace);
  };
  record.field(field).cloned().ok_or(Error::BadPlace)
}

/// Resolves one array or record element; subscripts are one-based.
pub(crate) fn index_of(scope: &VarScope, base: &RoutineExpr, position: i64) -> Result<OwnedDatum> {
  let RoutineExpr::Variable(name) = base else {
    return Err(Error::BadPlace);
  };
  let position = one_based_index(position)?;
  match scope.lookup(name) {
    Some(VarValue::Record(record)) => record.item_li.get(position).cloned().ok_or(Error::BadPlace),
    Some(VarValue::Array(item_li)) => item_li.get(position).cloned().ok_or(Error::BadPlace),
    Some(VarValue::Null | VarValue::Scalar(_)) | None => Err(Error::BadPlace),
  }
}

/// Converts one one-based SQL subscript into a zero-based vector position.
pub(crate) fn one_based_index(position: i64) -> Result<usize> {
  let position = usize::try_from(position).map_err(|_| Error::BadPlace)?;
  position.checked_sub(1).ok_or(Error::BadPlace)
}

pub(crate) fn bool_operand(value: &OwnedDatum, policy: EvalPolicy) -> Result<Option<bool>> {
  if policy.is_null(value) {
    return Ok(None);
  }
  match value {
    OwnedDatum::Bool(flag) => Ok(Some(*flag)),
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
    OwnedDatum::Int128(inner) => i64::try_from(inner.get()).map_err(|_| Error::ValueOutOfRange),
    OwnedDatum::Uint128(inner) => i64::try_from(inner.get()).map_err(|_| Error::ValueOutOfRange),
    _ => Err(Error::TypeMismatch),
  }
}
