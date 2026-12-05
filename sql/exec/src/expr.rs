//! Executor-local scalar expressions and predicates.
//!
//! A bound plan expression is wrapped by [`ScalarExpr::Bound`], while simple
//! column, constant and comparison trees stay allocation-light for tests and
//! for operators that build predicates programmatically.

use core::{cell::RefCell, cmp::Ordering, fmt, mem::take};
use std::rc::Rc;

use anydb_base::{Datum, JsonbRef, OwnedDatum, SqlType};
use anydb_expr::ExprId;
use anydb_plan::PlanIr;
use anydb_sql_dialect::{NoopSysViewProvider, SqlDialect};
use bigdecimal::BigDecimal;
use jiff::Timestamp;

use crate::{
  context::ExecContext,
  error::{Error, Result},
  eval::{
    EvalEnv, EvalInput, EvalScratch, LaneOverride, SlotValue, SysViewHostSpi, eval_expr_offset_env,
    eval_expr_with_cols_env, eval_expr_with_lane, eval_expr_with_offset_env,
  },
  runtime_filter::canonical_encode,
};

/// Result lane an expression reads from a materialized operator row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotLane {
  /// Aggregate results appended after the grouping columns.
  Aggregate,
  /// Window results appended after the input columns.
  Window,
}

/// One scalar expression evaluated against a row.
#[derive(Clone)]
pub enum ScalarExpr {
  /// Constant value.
  Const(OwnedDatum),
  /// Column by slot.
  Col(usize),
  /// Expression bound into a plan arena.
  Bound {
    /// Plan owning the expression.
    plan: Rc<PlanIr>,
    /// Expression identifier.
    expr: ExprId,
    /// Runtime slot values, typically parameters.
    slot: SlotValue,
  },
  /// Bound expression evaluated with a right-side column slot offset subtracted.
  ColOffset {
    /// Inner scalar expression.
    inner: Box<Self>,
    /// Number of leading left-side columns absent from `row`.
    offset: usize,
  },
  /// Bound expression whose aggregate or window slots are read from row
  /// columns appended by the producing operator.
  LaneBound {
    /// Inner bound expression.
    inner: Box<Self>,
    /// Lane populated from the row.
    lane: SlotLane,
    /// First row column holding a lane value.
    base: usize,
    /// Aggregate or window item index per lane position.
    index_li: Vec<u32>,
  },
  /// Set-returning function expanded by the projection executor.
  Unnest(Box<Self>),
}

impl fmt::Debug for ScalarExpr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Const(value) => f.debug_tuple("Const").field(value).finish(),
      Self::Col(col) => f.debug_tuple("Col").field(col).finish(),
      Self::Bound { expr, .. } => f.debug_tuple("Bound").field(expr).finish(),
      Self::ColOffset { inner, offset } => f
        .debug_struct("ColOffset")
        .field("inner", inner)
        .field("offset", offset)
        .finish(),
      Self::LaneBound { lane, .. } => f.debug_tuple("LaneBound").field(lane).finish(),
      Self::Unnest(inner) => f.debug_tuple("Unnest").field(inner).finish(),
    }
  }
}

impl ScalarExpr {
  /// Column accessor.
  pub const fn col(col: usize) -> Self {
    Self::Col(col)
  }

  /// Constant accessor.
  pub fn value<T: Into<OwnedDatum>>(value: T) -> Self {
    Self::Const(value.into())
  }

  /// Wraps `inner` so column indices subtract `offset` at evaluation time.
  pub fn col_offset(inner: Self, offset: usize) -> Self {
    if offset == 0 {
      return inner;
    }
    Self::ColOffset {
      inner: Box::new(inner),
      offset,
    }
  }

  /// Returns the array argument when this expression unnests one.
  pub fn unnest_arg(&self) -> Option<&Self> {
    match self {
      Self::Unnest(inner) => Some(inner),
      _ => None,
    }
  }

  /// Reads aggregate or window results from the appended row columns.
  pub fn lane_bound(inner: Self, lane: SlotLane, base: usize, index_li: Vec<u32>) -> Self {
    Self::LaneBound {
      inner: Box::new(inner),
      lane,
      base,
      index_li,
    }
  }

  /// Evaluates the expression against one row under PostgreSQL semantics.
  pub fn eval(&self, row: &[OwnedDatum]) -> Result<OwnedDatum> {
    self.eval_at_offset(row, 0, EvalEnv::<NoopSysViewProvider>::pg())
  }

  /// Evaluates the expression against one row using the statement context.
  pub fn eval_in<'a, D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    ctx: &'a ExecContext<D, P>,
  ) -> Result<OwnedDatum> {
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: ctx.policy(),
      now_micros: Some(ctx.now_micros),
      effect: ctx
        .effect()
        .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect())),
    };
    self.eval_at_offset(row, 0, env)
  }

  /// Evaluates the expression against `row` reusing a pre-built `col_li` datum slice.
  pub fn eval_with_cols<'a>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
  ) -> Result<OwnedDatum> {
    self.eval_with_cols_env(row, col_li, EvalEnv::<NoopSysViewProvider>::pg())
  }

  /// Evaluates reusing a column view under an explicit environment.
  pub fn eval_with_cols_env<'a, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
    env: EvalEnv<'a, P>,
  ) -> Result<OwnedDatum> {
    match self {
      Self::Bound { plan, expr, slot } => {
        if let Some(scratch) = &slot.scratch {
          let plan_ref = PlanIr::as_ref(plan);
          let mut scratch = scratch.borrow_mut();
          return eval_expr_with_cols_env(
            &plan_ref,
            *expr,
            row,
            col_li,
            &mut scratch,
            EvalInput::new(slot, env),
          );
        }
        self.eval_at_offset(row, 0, env)
      }
      _ => self.eval_at_offset(row, 0, env),
    }
  }

  /// Evaluates against `ctx`'s dialect policy and system-view host.
  pub fn eval_with_cols_in<'a, D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
    ctx: &'a ExecContext<D, P>,
  ) -> Result<OwnedDatum> {
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: ctx.policy(),
      now_micros: Some(ctx.now_micros),
      effect: ctx
        .effect()
        .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect())),
    };
    self.eval_with_cols_env(row, col_li, env)
  }

  fn eval_at_offset<'a, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    col_offset: usize,
    env: EvalEnv<'a, P>,
  ) -> Result<OwnedDatum> {
    match self {
      Self::Const(value) => Ok(value.clone()),
      Self::Col(col) => (*col)
        .checked_sub(col_offset)
        .and_then(|idx| row.get(idx))
        .cloned()
        .ok_or(Error::UnresolvedSlot("column")),
      Self::Bound { plan, expr, slot } => {
        let plan_ref = PlanIr::as_ref(plan);
        match &slot.scratch {
          Some(scratch) => {
            let mut scratch = scratch.borrow_mut();
            eval_expr_with_offset_env(
              &plan_ref,
              *expr,
              row,
              col_offset,
              &mut scratch,
              EvalInput::new(slot, env),
            )
          }
          None => eval_expr_offset_env(&plan_ref, *expr, row, col_offset, slot, env),
        }
      }
      Self::ColOffset { inner, offset } => {
        inner.eval_at_offset(row, col_offset.saturating_add(*offset), env)
      }
      Self::Unnest(_) => Err(Error::Unsupported(
        "set-returning function used as a scalar value",
      )),
      Self::LaneBound {
        inner,
        lane,
        base,
        index_li,
      } => {
        let Self::Bound { plan, expr, slot } = inner.as_ref() else {
          return inner.eval_at_offset(row, col_offset, env);
        };
        let width = index_li
          .iter()
          .map(|index| *index as usize)
          .max()
          .map_or(0, |index| index.saturating_add(1));
        let plan_ref = PlanIr::as_ref(plan);
        let local_scratch;
        let scratch = match &slot.scratch {
          Some(scratch) => scratch,
          None => {
            local_scratch = RefCell::new(EvalScratch::new(&plan_ref));
            &local_scratch
          }
        };
        let mut scratch = scratch.borrow_mut();
        let mut lane_li = take(scratch.lane_buf_mut());
        lane_li.clear();
        lane_li.resize(width, OwnedDatum::Null);
        for (offset, index) in index_li.iter().enumerate() {
          let item = row
            .get(base.saturating_add(offset))
            .cloned()
            .ok_or(Error::UnresolvedSlot("lane column"))?;
          if let Some(target) = lane_li.get_mut(*index as usize) {
            *target = item;
          }
        }
        let ov = match lane {
          SlotLane::Aggregate => LaneOverride::Agg(&lane_li),
          SlotLane::Window => LaneOverride::Window(&lane_li),
        };
        let res = eval_expr_with_lane(
          &plan_ref,
          *expr,
          row,
          ov,
          &mut scratch,
          EvalInput::new(slot, env),
        );
        *scratch.lane_buf_mut() = lane_li;
        res
      }
    }
  }

  /// Evaluates the expression as a boolean value.
  pub fn eval_bool(&self, row: &[OwnedDatum]) -> Result<Option<bool>> {
    Ok(as_bool(&self.eval(row)?))
  }

  /// Evaluates the expression as a boolean under `ctx`.
  pub fn eval_bool_in<'a, D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    ctx: &'a ExecContext<D, P>,
  ) -> Result<Option<bool>> {
    Ok(as_bool(&self.eval_in(row, ctx)?))
  }
}

/// Converts one datum to a SQL boolean.
pub fn as_bool(value: &OwnedDatum) -> Option<bool> {
  match value {
    OwnedDatum::Null => None,
    OwnedDatum::Bool(value) => Some(*value),
    OwnedDatum::Int1(value) => Some(*value != 0),
    OwnedDatum::Int2(value) => Some(*value != 0),
    OwnedDatum::Int4(value) => Some(*value != 0),
    OwnedDatum::Int8(value) => Some(*value != 0),
    OwnedDatum::Uint1(value) => Some(*value != 0),
    OwnedDatum::Uint2(value) => Some(*value != 0),
    OwnedDatum::Uint4(value) => Some(*value != 0),
    OwnedDatum::Uint8(value) => Some(*value != 0),
    _ => None,
  }
}

/// One three-valued predicate.
#[derive(Clone, Debug)]
pub enum Predicate {
  /// Constant true or false.
  Always(bool),
  /// `expr IS NULL`.
  IsNull(ScalarExpr),
  /// `expr IS NOT NULL`.
  IsNotNull(ScalarExpr),
  /// `left = right`.
  Eq(ScalarExpr, ScalarExpr),
  /// `left <> right`.
  Ne(ScalarExpr, ScalarExpr),
  /// `left < right`.
  Lt(ScalarExpr, ScalarExpr),
  /// `left <= right`.
  Le(ScalarExpr, ScalarExpr),
  /// `left > right`.
  Gt(ScalarExpr, ScalarExpr),
  /// `left >= right`.
  Ge(ScalarExpr, ScalarExpr),
  /// `expr [NOT] IN (list)`.
  In {
    /// Left operand.
    expr: ScalarExpr,
    /// Candidate list.
    value_li: Vec<ScalarExpr>,
    /// Whether the test is negated.
    negated: bool,
  },
  /// Conjunction.
  And(Vec<Predicate>),
  /// Disjunction.
  Or(Vec<Predicate>),
  /// Negation.
  Not(Box<Predicate>),
  /// Arbitrary bound boolean expression.
  Bound(ScalarExpr),
}

impl Predicate {
  /// A predicate that always yields `value`.
  pub const fn always(value: bool) -> Self {
    Self::Always(value)
  }

  /// Wraps a bound scalar expression with a right-side column offset.
  pub fn col_offset(expr: ScalarExpr, offset: usize) -> Self {
    Self::Bound(ScalarExpr::col_offset(expr, offset))
  }

  /// `col = value` against a column slot.
  pub fn eq_col(col: usize, value: impl Into<OwnedDatum>) -> Self {
    Self::Eq(ScalarExpr::Col(col), ScalarExpr::Const(value.into()))
  }

  /// Evaluates the predicate with SQL three-valued logic.
  pub fn test(&self, row: &[OwnedDatum]) -> Result<Option<bool>> {
    self.test_env(row, EvalEnv::<NoopSysViewProvider>::pg())
  }

  /// Evaluates the predicate under `ctx`.
  pub fn matches_in<'a, D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    ctx: &'a ExecContext<D, P>,
  ) -> Result<bool> {
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: ctx.policy(),
      now_micros: Some(ctx.now_micros),
      effect: ctx
        .effect()
        .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect())),
    };
    Ok(self.test_env(row, env)?.unwrap_or(false))
  }

  fn test_env<'a, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    env: EvalEnv<'a, P>,
  ) -> Result<Option<bool>> {
    match self {
      Self::Always(value) => Ok(Some(*value)),
      Self::IsNull(expr) => Ok(Some(expr.eval_at_offset(row, 0, env)?.is_null())),
      Self::IsNotNull(expr) => Ok(Some(!expr.eval_at_offset(row, 0, env)?.is_null())),
      Self::Eq(left, right) => compare(left, right, row, |order| order.is_eq(), env),
      Self::Ne(left, right) => compare(left, right, row, |order| !order.is_eq(), env),
      Self::Lt(left, right) => compare(left, right, row, Ordering::is_lt, env),
      Self::Le(left, right) => compare(left, right, row, Ordering::is_le, env),
      Self::Gt(left, right) => compare(left, right, row, Ordering::is_gt, env),
      Self::Ge(left, right) => compare(left, right, row, Ordering::is_ge, env),
      Self::In {
        expr,
        value_li,
        negated,
      } => {
        let left = expr.eval_at_offset(row, 0, env)?;
        if left.is_null() {
          return Ok(None);
        }
        let mut saw_null = false;
        for candidate in value_li {
          let right = candidate.eval_at_offset(row, 0, env)?;
          if right.is_null() {
            saw_null = true;
            continue;
          }
          if cmp_value(&left, &right) == Some(Ordering::Equal) {
            return Ok(Some(!negated));
          }
        }
        if saw_null {
          Ok(None)
        } else {
          Ok(Some(*negated))
        }
      }
      Self::And(pred_li) => {
        let mut saw_null = false;
        for predicate in pred_li {
          match predicate.test_env(row, env)? {
            Some(false) => return Ok(Some(false)),
            Some(true) => {}
            None => saw_null = true,
          }
        }
        Ok(if saw_null { None } else { Some(true) })
      }
      Self::Or(pred_li) => {
        let mut saw_null = false;
        for predicate in pred_li {
          match predicate.test_env(row, env)? {
            Some(true) => return Ok(Some(true)),
            Some(false) => {}
            None => saw_null = true,
          }
        }
        Ok(if saw_null { None } else { Some(false) })
      }
      Self::Not(inner) => Ok(inner.test_env(row, env)?.map(|value| !value)),
      Self::Bound(expr) => Ok(as_bool(&expr.eval_at_offset(row, 0, env)?)),
    }
  }

  /// Whether only `TRUE` passes, as in a `WHERE` or `ON` clause.
  pub fn holds(&self, row: &[OwnedDatum]) -> Result<bool> {
    Ok(self.test(row)?.unwrap_or(false))
  }

  /// Whether only `TRUE` passes, reusing a pre-built `col_li` datum slice.
  pub fn holds_with_cols<'a>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
  ) -> Result<bool> {
    match self {
      Self::Bound(expr) => Ok(as_bool(&expr.eval_with_cols(row, col_li)?).unwrap_or(false)),
      _ => self.holds(row),
    }
  }

  /// Whether only `TRUE` passes, reusing a column view under `ctx`.
  pub fn holds_with_cols_in<'a, D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
    ctx: &'a ExecContext<D, P>,
  ) -> Result<bool> {
    match self {
      Self::Bound(expr) => Ok(as_bool(&expr.eval_with_cols_in(row, col_li, ctx)?).unwrap_or(false)),
      _ => self.matches_in(row, ctx),
    }
  }
}

fn compare<'a, F: Fn(Ordering) -> bool, P: SysViewHostSpi>(
  left: &ScalarExpr,
  right: &ScalarExpr,
  row: &'a [OwnedDatum],
  check: F,
  env: EvalEnv<'a, P>,
) -> Result<Option<bool>> {
  let left = left.eval_at_offset(row, 0, env)?;
  let right = right.eval_at_offset(row, 0, env)?;
  Ok(cmp_value(&left, &right).map(check))
}

/// Three-valued comparison; `None` means either side is SQL `NULL`.
pub fn cmp_value(left: &OwnedDatum, right: &OwnedDatum) -> Option<Ordering> {
  if left.is_null() || right.is_null() {
    return None;
  }
  Some(cmp_datum(left, right))
}

/// Total order used by joins and sorts.
///
/// SQL `NULL` compares last for ascending order; callers that need
/// `NULLS FIRST` invert the result for null operands. Integers of different
/// widths and signedness are normalized into one `i128`/`u128` domain before
/// comparison, so `int2 -1 < uint4 1` holds without falling back to bytes.
pub fn cmp_datum(left: &OwnedDatum, right: &OwnedDatum) -> Ordering {
  match (left, right) {
    (OwnedDatum::Null, OwnedDatum::Null) => Ordering::Equal,
    (OwnedDatum::Null, _) => Ordering::Greater,
    (_, OwnedDatum::Null) => Ordering::Less,
    (OwnedDatum::Bool(a), OwnedDatum::Bool(b)) => a.cmp(b),
    (OwnedDatum::Int1(a), OwnedDatum::Int1(b)) => a.cmp(b),
    (OwnedDatum::Int2(a), OwnedDatum::Int2(b)) => a.cmp(b),
    (OwnedDatum::Int4(a), OwnedDatum::Int4(b)) => a.cmp(b),
    (OwnedDatum::Int8(a), OwnedDatum::Int8(b)) => a.cmp(b),
    (OwnedDatum::Uint1(a), OwnedDatum::Uint1(b)) => a.cmp(b),
    (OwnedDatum::Uint2(a), OwnedDatum::Uint2(b)) => a.cmp(b),
    (OwnedDatum::Uint4(a), OwnedDatum::Uint4(b)) => a.cmp(b),
    (OwnedDatum::Uint8(a), OwnedDatum::Uint8(b)) => a.cmp(b),
    (OwnedDatum::Int128(a), OwnedDatum::Int128(b)) => a.cmp(b),
    (OwnedDatum::Uint128(a), OwnedDatum::Uint128(b)) => a.cmp(b),
    (OwnedDatum::Float4(a), OwnedDatum::Float4(b)) => cmp_f64(f64::from(*a), f64::from(*b)),
    (OwnedDatum::Float8(a), OwnedDatum::Float8(b)) => cmp_f64(*a, *b),
    (OwnedDatum::Float4(a), OwnedDatum::Float8(b)) => cmp_f64(f64::from(*a), *b),
    (OwnedDatum::Float8(a), OwnedDatum::Float4(b)) => cmp_f64(*a, f64::from(*b)),
    (OwnedDatum::Text(a), OwnedDatum::Text(b)) => a.as_str().cmp(b.as_str()),
    (OwnedDatum::Bytea(a), OwnedDatum::Bytea(b)) => a.as_ref().cmp(b.as_ref()),
    (OwnedDatum::Uuid(a), OwnedDatum::Uuid(b)) => a.cmp(b),
    (OwnedDatum::Date(a), OwnedDatum::Date(b)) => a.cmp(b),
    (OwnedDatum::Time(a), OwnedDatum::Time(b)) => a.cmp(b),
    (OwnedDatum::Timestamp(a), OwnedDatum::Timestamp(b)) => a.cmp(b),
    (OwnedDatum::Oid(a), OwnedDatum::Oid(b)) => a.cmp(b),
    (OwnedDatum::Numeric(a), OwnedDatum::Numeric(b)) => a.cmp(b),
    (OwnedDatum::Array(a), OwnedDatum::Array(b)) => a.cmp(b),
    _ => match (int_key(left), int_key(right)) {
      (Some(left), Some(right)) => cmp_int_key(left, right),
      _ => {
        if let Some(ordering) = cmp_numeric_mixed(left, right) {
          return ordering;
        }
        let left = canonical_encode(left, SqlType::Unknown).unwrap_or_default();
        let right = canonical_encode(right, SqlType::Unknown).unwrap_or_default();
        left.cmp(&right)
      }
    },
  }
}

/// Compares a `numeric` value against an integer or floating datum.
///
/// `IN (subquery)`, joins and sorts may leave the two sides at different
/// numeric widths after a common type was chosen at bind time; comparing the
/// canonical byte encodings would order them by tag instead of value.
fn cmp_numeric_mixed(left: &OwnedDatum, right: &OwnedDatum) -> Option<Ordering> {
  match (left, right) {
    (OwnedDatum::Numeric(left), OwnedDatum::Numeric(right)) => Some(left.cmp(right)),
    (OwnedDatum::Numeric(numeric), datum) => {
      if let Some(decimal) = decimal_of(datum) {
        return numeric.to_big_decimal().map(|left| left.cmp(&decimal));
      }
      let float = float_of(datum)?;
      Some(cmp_f64(numeric.to_f64_lossy()?, float))
    }
    (datum, OwnedDatum::Numeric(numeric)) => {
      if let Some(decimal) = decimal_of(datum) {
        return numeric.to_big_decimal().map(|right| decimal.cmp(&right));
      }
      let float = float_of(datum)?;
      Some(cmp_f64(float, numeric.to_f64_lossy()?))
    }
    (OwnedDatum::Float4(left), right) => Some(cmp_f64(f64::from(*left), integer_as_f64(right)?)),
    (OwnedDatum::Float8(left), right) => Some(cmp_f64(*left, integer_as_f64(right)?)),
    (left, OwnedDatum::Float4(right)) => Some(cmp_f64(integer_as_f64(left)?, f64::from(*right))),
    (left, OwnedDatum::Float8(right)) => Some(cmp_f64(integer_as_f64(left)?, *right)),
    _ => None,
  }
}

/// Exact decimal form of an integer datum.
fn decimal_of(value: &OwnedDatum) -> Option<BigDecimal> {
  let number = match value {
    OwnedDatum::Int1(value) => i128::from(*value),
    OwnedDatum::Int2(value) => i128::from(*value),
    OwnedDatum::Int4(value) => i128::from(*value),
    OwnedDatum::Int8(value) => i128::from(*value),
    OwnedDatum::Int128(value) => *value,
    OwnedDatum::Uint1(value) => i128::from(*value),
    OwnedDatum::Uint2(value) => i128::from(*value),
    OwnedDatum::Uint4(value) => i128::from(*value),
    OwnedDatum::Uint8(value) => i128::from(*value),
    OwnedDatum::Uint128(value) => i128::try_from(*value).ok()?,
    _ => return None,
  };
  Some(BigDecimal::from(number))
}

/// Floating value of a floating datum.
fn float_of(value: &OwnedDatum) -> Option<f64> {
  match value {
    OwnedDatum::Float4(value) => Some(f64::from(*value)),
    OwnedDatum::Float8(value) => Some(*value),
    _ => None,
  }
}

/// Floating value of an integer datum that fits exactly enough for comparison.
fn integer_as_f64(value: &OwnedDatum) -> Option<f64> {
  Some(match value {
    OwnedDatum::Int1(value) => f64::from(*value),
    OwnedDatum::Int2(value) => f64::from(*value),
    OwnedDatum::Int4(value) => f64::from(*value),
    OwnedDatum::Int8(value) => *value as f64,
    OwnedDatum::Int128(value) => *value as f64,
    OwnedDatum::Uint1(value) => f64::from(*value),
    OwnedDatum::Uint2(value) => f64::from(*value),
    OwnedDatum::Uint4(value) => f64::from(*value),
    OwnedDatum::Uint8(value) => *value as f64,
    OwnedDatum::Uint128(value) => *value as f64,
    _ => return None,
  })
}

/// Normalized integer domain shared by every signed and unsigned width.
#[derive(Clone, Copy)]
enum IntKey {
  Signed(i128),
  Unsigned(u128),
}

fn int_key(value: &OwnedDatum) -> Option<IntKey> {
  Some(match value {
    OwnedDatum::Int1(value) => IntKey::Signed(i128::from(*value)),
    OwnedDatum::Int2(value) => IntKey::Signed(i128::from(*value)),
    OwnedDatum::Int4(value) => IntKey::Signed(i128::from(*value)),
    OwnedDatum::Int8(value) => IntKey::Signed(i128::from(*value)),
    OwnedDatum::Int128(value) => IntKey::Signed(*value),
    OwnedDatum::Uint1(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint2(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint4(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint8(value) => IntKey::Unsigned(u128::from(*value)),
    OwnedDatum::Uint128(value) => IntKey::Unsigned(*value),
    _ => return None,
  })
}

fn cmp_int_key(left: IntKey, right: IntKey) -> Ordering {
  match (left, right) {
    (IntKey::Signed(left), IntKey::Signed(right)) => left.cmp(&right),
    (IntKey::Unsigned(left), IntKey::Unsigned(right)) => left.cmp(&right),
    (IntKey::Signed(left), IntKey::Unsigned(right)) => {
      if left < 0 {
        Ordering::Less
      } else {
        (left as u128).cmp(&right)
      }
    }
    (IntKey::Unsigned(left), IntKey::Signed(right)) => {
      if right < 0 {
        Ordering::Greater
      } else {
        left.cmp(&(right as u128))
      }
    }
  }
}

/// Orders floats with `NaN` after every number, as PostgreSQL does.
fn cmp_f64(left: f64, right: f64) -> Ordering {
  match (left.is_nan(), right.is_nan()) {
    (true, true) => Ordering::Equal,
    (true, false) => Ordering::Greater,
    (false, true) => Ordering::Less,
    (false, false) => left.partial_cmp(&right).unwrap_or(Ordering::Equal),
  }
}

/// Borrows one datum from a row or returns SQL `NULL`.
pub fn row_value(row: &[OwnedDatum], col: usize) -> Datum<'_> {
  row.get(col).map_or(Datum::Null, OwnedDatum::as_datum)
}

/// PostgreSQL text output of one non-`NULL` datum.
///
/// `COPY TO`, `array_agg` and diagnostics share this conversion so a value
/// never leaks its Rust debug representation.
pub fn datum_text(value: &OwnedDatum) -> String {
  match value {
    OwnedDatum::Null => "NULL".to_owned(),
    OwnedDatum::Bool(value) => (if *value { "t" } else { "f" }).to_owned(),
    OwnedDatum::Int1(value) => value.to_string(),
    OwnedDatum::Int2(value) => value.to_string(),
    OwnedDatum::Int4(value) => value.to_string(),
    OwnedDatum::Int8(value) => value.to_string(),
    OwnedDatum::Uint1(value) => value.to_string(),
    OwnedDatum::Uint2(value) => value.to_string(),
    OwnedDatum::Uint4(value) => value.to_string(),
    OwnedDatum::Uint8(value) => value.to_string(),
    OwnedDatum::Int128(value) => value.to_string(),
    OwnedDatum::Uint128(value) => value.to_string(),
    OwnedDatum::Float4(value) => value.to_string(),
    OwnedDatum::Float8(value) => value.to_string(),
    OwnedDatum::Text(value) => value.to_string(),
    OwnedDatum::Bytea(value) => bytea_text(value),
    OwnedDatum::Uuid(value) => value.to_string(),
    OwnedDatum::Timestamp(value) => timestamp_text(*value),
    OwnedDatum::Date(value) => date_text(*value),
    OwnedDatum::Time(value) => time_text(*value),
    OwnedDatum::TimeTz(value, offset) => format!("{}{}", time_text(*value), zone_text(*offset)),
    OwnedDatum::Interval(value) => value.to_string(),
    OwnedDatum::Vector(value) => {
      let mut out = String::from("[");
      for (index, element) in value.iter().enumerate() {
        if index != 0 {
          out.push(',');
        }
        out.push_str(&element.to_string());
      }
      out.push(']');
      out
    }
    OwnedDatum::Oid(value) => value.to_string(),
    OwnedDatum::Jsonb(value) => {
      if let Some(jb) = JsonbRef::from_bytes(value.as_slice()) {
        let mut raw = Vec::with_capacity(value.len());
        jb.write_json(&mut raw);
        String::from_utf8(raw).unwrap_or_default()
      } else {
        String::from_utf8_lossy(value).into_owned()
      }
    }
    OwnedDatum::Inet(value) => value.to_string(),
    OwnedDatum::Numeric(value) => value.to_string(),
    OwnedDatum::Array(value) => value.to_string(),
  }
}

/// `bytea` hexadecimal output, matching `SET bytea_output = 'hex'`.
fn bytea_text(raw: &[u8]) -> String {
  const HEX: &[u8; 16] = b"0123456789abcdef";
  let mut out = String::with_capacity(2 + raw.len().saturating_mul(2));
  out.push_str("\\x");
  for byte in raw {
    out.push(char::from(HEX[usize::from(byte >> 4)]));
    out.push(char::from(HEX[usize::from(byte & 0x0f)]));
  }
  out
}

/// `timestamp` output as `YYYY-MM-DD HH:MM:SS[.ffffff]`.
fn timestamp_text(value: Timestamp) -> String {
  let micro = value.as_microsecond();
  let day = micro.div_euclid(86_400_000_000);
  let rem = micro.rem_euclid(86_400_000_000);
  let day = i32::try_from(day).unwrap_or_default();
  format!("{} {}", date_text(day), time_text(rem))
}

/// `date` output as `YYYY-MM-DD`.
fn date_text(epoch_day: i32) -> String {
  let (year, month, day) = civil_from_day(epoch_day);
  format!("{year:04}-{month:02}-{day:02}")
}

/// Civil date of one day offset from the Unix epoch.
fn civil_from_day(epoch_day: i32) -> (i32, u32, u32) {
  let z = epoch_day + 719_468;
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let day_of_era = z - era * 146_097;
  let year_of_era =
    (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
  let year = year_of_era + era * 400;
  let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
  let month_prime = (5 * day_of_year + 2) / 153;
  let day = day_of_year - (153 * month_prime + 2) / 5 + 1;
  let month = if month_prime < 10 {
    month_prime + 3
  } else {
    month_prime - 9
  };
  (
    year + i32::from(month <= 2),
    u32::try_from(month).unwrap_or(1),
    u32::try_from(day).unwrap_or(1),
  )
}

/// `time` output as `HH:MM:SS[.ffffff]`.
fn time_text(micro: i64) -> String {
  let micro = micro.rem_euclid(86_400_000_000);
  let second = micro / 1_000_000;
  let fraction = micro % 1_000_000;
  let mut out = format!(
    "{:02}:{:02}:{:02}",
    second / 3_600,
    (second / 60) % 60,
    second % 60
  );
  if fraction != 0 {
    let mut tail = format!(".{fraction:06}");
    while tail.ends_with('0') {
      tail.pop();
    }
    out.push_str(&tail);
  }
  out
}

/// UTC offset of `timetz` as `+HH:MM`.
fn zone_text(offset: i32) -> String {
  let sign = if offset < 0 { '-' } else { '+' };
  let offset = offset.abs();
  format!("{sign}{:02}:{:02}", offset / 3_600, (offset / 60) % 60)
}
