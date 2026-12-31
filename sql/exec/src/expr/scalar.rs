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
  Bound(Box<BoundScalar>),
  /// Bound expression evaluated with a right-side column slot offset subtracted.
  ColOffset {
    /// Inner scalar expression.
    inner: Box<Self>,
    /// Number of leading left-side columns absent from `row`.
    offset: usize,
  },
  /// Bound expression whose aggregate or window slots are read from row
  /// columns appended by the producing operator.
  LaneBound(Box<LaneBoundScalar>),
  /// Set-returning function expanded by the projection executor.
  Unnest(Box<Self>),
}

/// Plan-bound payload of [`ScalarExpr::Bound`].
#[derive(Clone)]
pub struct BoundScalar {
  /// Plan owning the expression.
  pub plan: Rc<PlanIr>,
  /// Expression identifier.
  pub expr: ExprId,
  /// Runtime slot values, typically parameters.
  pub slot: Rc<SlotValue>,
}

/// Payload of [`ScalarExpr::LaneBound`].
#[derive(Clone)]
pub struct LaneBoundScalar {
  /// Inner bound expression.
  pub inner: Box<ScalarExpr>,
  /// Lane populated from the row.
  pub lane: SlotLane,
  /// First row column holding a lane value.
  pub base: usize,
  /// Aggregate or window item index per lane position.
  pub index_li: Vec<u32>,
}

impl fmt::Debug for ScalarExpr {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Const(value) => f.debug_tuple("Const").field(value).finish(),
      Self::Col(col) => f.debug_tuple("Col").field(col).finish(),
      Self::Bound(bound) => f.debug_tuple("Bound").field(&bound.expr).finish(),
      Self::ColOffset { inner, offset } => f
        .debug_struct("ColOffset")
        .field("inner", inner)
        .field("offset", offset)
        .finish(),
      Self::LaneBound(lane) => f.debug_tuple("LaneBound").field(&lane.lane).finish(),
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
    Self::LaneBound(Box::new(LaneBoundScalar {
      inner: Box::new(inner),
      lane,
      base,
      index_li,
    }))
  }

  /// Evaluates the expression against one row under PostgreSQL semantics.
  pub fn eval(&self, row: &[OwnedDatum]) -> Result<OwnedDatum> {
    self.eval_at_offset(row, 0, EvalEnv::<NoSysView>::pg())
  }

  /// Evaluates the expression against one row using the statement context.
  pub fn eval_in<'a, D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &self,
    row: &'a [OwnedDatum],
    ctx: &'a ExecContext<D, P, B>,
  ) -> Result<OwnedDatum> {
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: ctx.policy(),
      now_micro: Some(ctx.now_micro),
      effect: ctx
        .effect()
        .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect())),
    };
    self.eval_at_offset(row, 0, env)
  }

  /// Evaluates reusing a column view under an explicit environment.
  ///
  /// `col_li` borrows one column lane per input slot, so a columnar operator
  /// evaluates a whole expression without materializing an owning row.
  pub fn eval_with_col_li_env<'a, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
    env: EvalEnv<'a, P>,
  ) -> Result<OwnedDatum> {
    match self {
      Self::Const(value) => Ok(value.clone()),
      Self::Col(col) => col_li
        .get(*col)
        .copied()
        .map(Datum::into_owned)
        .ok_or(Error::UnresolvedSlot("column")),
      Self::Bound(bound) => {
        let BoundScalar { plan, expr, slot } = &**bound;
        let Some(scratch) = &slot.scratch else {
          return self.eval_at_offset(row, 0, env);
        };
        let plan_ref = PlanIr::as_ref(plan);
        let mut scratch = scratch.borrow_mut();
        eval_expr_with_col_li_env(
          &plan_ref,
          *expr,
          row,
          col_li,
          &mut scratch,
          EvalInput::new(slot, env),
        )
      }
      // An offset expression is bound against the joined schema, so it must
      // read the owning row through the subtracting path; slicing the borrowed
      // lane view forward would resolve every column against shifted slots.
      Self::ColOffset { inner, offset } => inner.eval_at_offset(row, *offset, env),
      Self::LaneBound(_) | Self::Unnest(_) => self.eval_at_offset(row, 0, env),
    }
  }

  /// Whether the expression reads row slots outside the borrowed column view.
  ///
  /// Only aggregate/window lane bindings still need an owning row; every plain
  /// column and bound expression evaluates directly from `col_li`.
  pub fn needs_row(&self) -> bool {
    match self {
      Self::LaneBound(_) => true,
      // A plan bound expression indexes columns against the whole joined
      // schema, so a right-side offset cannot be rebuilt from a sliced lane
      // view; that shape keeps the owning row.
      Self::ColOffset { inner, .. } => match inner.as_ref() {
        Self::Bound(_) => true,
        _ => inner.needs_row(),
      },
      Self::Unnest(inner) => inner.needs_row(),
      Self::Const(_) | Self::Col(_) => false,
      // A bound plan expression with a scratch owner reads its columns from
      // the borrowed lane view. Only an unowned plan still needs an owning row
      // because it has no reusable buffers to decode pseudo-columns into.
      Self::Bound(bound) => bound.slot.scratch.is_none(),
    }
  }

  /// Column slot when the expression is a plain column reference.
  pub fn direct_column(&self) -> Option<usize> {
    match self {
      Self::Col(col) => Some(*col),
      Self::Bound(bound) => match bound.plan.expr_node_li.get(bound.expr.index()) {
        Some(ExprNode::Column(slot)) => usize::try_from(*slot).ok(),
        _ => None,
      },
      Self::Const(_) | Self::ColOffset { .. } | Self::LaneBound(_) | Self::Unnest(_) => None,
    }
  }

  /// Evaluates against `ctx`'s dialect policy and system-view host.
  pub fn eval_with_col_li_in<'a, D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
    ctx: &'a ExecContext<D, P, B>,
  ) -> Result<OwnedDatum> {
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: ctx.policy(),
      now_micro: Some(ctx.now_micro),
      effect: ctx
        .effect()
        .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect())),
    };
    self.eval_with_col_li_env(row, col_li, env)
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
      Self::Bound(bound) => {
        let BoundScalar { plan, expr, slot } = &**bound;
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
      Self::LaneBound(lane_bound) => {
        let LaneBoundScalar {
          inner,
          lane,
          base,
          index_li,
        } = &**lane_bound;
        let Self::Bound(bound) = inner.as_ref() else {
          return inner.eval_at_offset(row, col_offset, env);
        };
        let BoundScalar { plan, expr, slot } = &**bound;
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
    self.test_env(row, EvalEnv::<NoSysView>::pg(), &mut |_| Ok(()))
  }

  /// Evaluates the predicate under `ctx`, preserving SQL `NULL` (`None`).
  pub(crate) fn test_in<'a, D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &self,
    row: &'a [OwnedDatum],
    ctx: &'a ExecContext<D, P, B>,
  ) -> Result<Option<bool>> {
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: ctx.policy(),
      now_micro: Some(ctx.now_micro),
      effect: ctx
        .effect()
        .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect())),
    };
    let mut tick = |step: usize| ctx.tick(step);
    self.test_env(row, env, &mut tick)
  }

  /// Evaluates the predicate under `ctx`.
  pub fn matches_in<'a, D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &self,
    row: &'a [OwnedDatum],
    ctx: &'a ExecContext<D, P, B>,
  ) -> Result<bool> {
    Ok(self.test_in(row, ctx)?.unwrap_or(false))
  }

  fn test_env<'a, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    env: EvalEnv<'a, P>,
    tick: &mut impl FnMut(usize) -> Result<()>,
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
        // SQL 3VL: `NULL IN ()` is FALSE and `NULL NOT IN ()` is TRUE.
        if value_li.is_empty() {
          return Ok(Some(*negated));
        }
        if left.is_null() {
          return Ok(None);
        }
        let mut saw_null = false;
        for (index, candidate) in value_li.iter().enumerate() {
          tick(index)?;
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
        for (index, predicate) in pred_li.iter().enumerate() {
          tick(index)?;
          match predicate.test_env(row, env, tick)? {
            Some(false) => return Ok(Some(false)),
            Some(true) => {}
            None => saw_null = true,
          }
        }
        Ok(if saw_null { None } else { Some(true) })
      }
      Self::Or(pred_li) => {
        let mut saw_null = false;
        for (index, predicate) in pred_li.iter().enumerate() {
          tick(index)?;
          match predicate.test_env(row, env, tick)? {
            Some(true) => return Ok(Some(true)),
            Some(false) => {}
            None => saw_null = true,
          }
        }
        Ok(if saw_null { None } else { Some(false) })
      }
      Self::Not(inner) => Ok(inner.test_env(row, env, tick)?.map(|value| !value)),
      Self::Bound(expr) => Ok(as_bool(&expr.eval_at_offset(row, 0, env)?)),
    }
  }

  /// Whether only `TRUE` passes, as in a `WHERE` or `ON` clause.
  pub fn holds(&self, row: &[OwnedDatum]) -> Result<bool> {
    Ok(self.test(row)?.unwrap_or(false))
  }

  /// Whether only `TRUE` passes, reusing a pre-built `col_li` datum slice.
  pub fn holds_with_col_li<'a>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
  ) -> Result<bool> {
    Ok(
      self
        .test_with_col_li_env(row, col_li, EvalEnv::<NoSysView>::pg(), &mut |_| Ok(()))?
        .unwrap_or(false),
    )
  }

  /// Evaluates the predicate against borrowed column lanes.
  ///
  /// A row stays available for aggregate/window lane bindings, while every
  /// plain comparison reads the lanes instead of an owning row.
  fn test_with_col_li_env<'a, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
    env: EvalEnv<'a, P>,
    tick: &mut impl FnMut(usize) -> Result<()>,
  ) -> Result<Option<bool>> {
    match self {
      Self::Always(value) => Ok(Some(*value)),
      Self::IsNull(expr) => Ok(Some(expr.eval_with_col_li_env(row, col_li, env)?.is_null())),
      Self::IsNotNull(expr) => Ok(Some(
        !expr.eval_with_col_li_env(row, col_li, env)?.is_null(),
      )),
      Self::Eq(left, right) => {
        compare_with_col_li(left, right, row, col_li, |order| order.is_eq(), env)
      }
      Self::Ne(left, right) => {
        compare_with_col_li(left, right, row, col_li, |order| !order.is_eq(), env)
      }
      Self::Lt(left, right) => compare_with_col_li(left, right, row, col_li, Ordering::is_lt, env),
      Self::Le(left, right) => compare_with_col_li(left, right, row, col_li, Ordering::is_le, env),
      Self::Gt(left, right) => compare_with_col_li(left, right, row, col_li, Ordering::is_gt, env),
      Self::Ge(left, right) => compare_with_col_li(left, right, row, col_li, Ordering::is_ge, env),
      Self::In {
        expr,
        value_li,
        negated,
      } => {
        let left = expr.eval_with_col_li_env(row, col_li, env)?;
        if value_li.is_empty() {
          return Ok(Some(*negated));
        }
        if left.is_null() {
          return Ok(None);
        }
        let mut saw_null = false;
        for (index, candidate) in value_li.iter().enumerate() {
          tick(index)?;
          let right = candidate.eval_with_col_li_env(row, col_li, env)?;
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
        for (index, predicate) in pred_li.iter().enumerate() {
          tick(index)?;
          match predicate.test_with_col_li_env(row, col_li, env, tick)? {
            Some(false) => return Ok(Some(false)),
            Some(true) => {}
            None => saw_null = true,
          }
        }
        Ok(if saw_null { None } else { Some(true) })
      }
      Self::Or(pred_li) => {
        let mut saw_null = false;
        for (index, predicate) in pred_li.iter().enumerate() {
          tick(index)?;
          match predicate.test_with_col_li_env(row, col_li, env, tick)? {
            Some(true) => return Ok(Some(true)),
            Some(false) => {}
            None => saw_null = true,
          }
        }
        Ok(if saw_null { None } else { Some(false) })
      }
      Self::Not(inner) => Ok(
        inner
          .test_with_col_li_env(row, col_li, env, tick)?
          .map(|value| !value),
      ),
      Self::Bound(expr) => Ok(as_bool(&expr.eval_with_col_li_env(row, col_li, env)?)),
    }
  }

  /// Whether the predicate needs an owning row for lane-bound evaluation.
  pub fn needs_row(&self) -> bool {
    match self {
      Self::Always(_) => false,
      Self::IsNull(expr) | Self::IsNotNull(expr) => expr.needs_row(),
      Self::Eq(left, right)
      | Self::Ne(left, right)
      | Self::Lt(left, right)
      | Self::Le(left, right)
      | Self::Gt(left, right)
      | Self::Ge(left, right) => left.needs_row() || right.needs_row(),
      Self::In { expr, value_li, .. } => {
        expr.needs_row() || value_li.iter().any(ScalarExpr::needs_row)
      }
      Self::And(pred_li) | Self::Or(pred_li) => pred_li.iter().any(Self::needs_row),
      Self::Not(inner) => inner.needs_row(),
      Self::Bound(expr) => expr.needs_row(),
    }
  }

  /// Whether only `TRUE` passes, reusing a column view under `ctx`.
  pub fn holds_with_col_li_in<'a, D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
    ctx: &'a ExecContext<D, P, B>,
  ) -> Result<bool> {
    let env = EvalEnv {
      host: ctx.sys_host.as_deref(),
      policy: ctx.policy(),
      now_micro: Some(ctx.now_micro),
      effect: ctx
        .effect()
        .or_else(|| ctx.sys_host.as_ref().and_then(|host| host.effect())),
    };
    let mut tick = |step: usize| ctx.tick(step);
    Ok(
      self
        .test_with_col_li_env(row, col_li, env, &mut tick)?
        .unwrap_or(false),
    )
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

fn compare_with_col_li<'a, F: Fn(Ordering) -> bool, P: SysViewHostSpi>(
  left: &ScalarExpr,
  right: &ScalarExpr,
  row: &'a [OwnedDatum],
  col_li: &'a [Datum<'a>],
  check: F,
  env: EvalEnv<'a, P>,
) -> Result<Option<bool>> {
  let left = left.eval_with_col_li_env(row, col_li, env)?;
  let right = right.eval_with_col_li_env(row, col_li, env)?;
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
    (OwnedDatum::Float4(a), OwnedDatum::Float4(b)) => float_ordering(f64::from(*a), f64::from(*b)),
    (OwnedDatum::Float8(a), OwnedDatum::Float8(b)) => float_ordering(*a, *b),
    (OwnedDatum::Float4(a), OwnedDatum::Float8(b)) => float_ordering(f64::from(*a), *b),
    (OwnedDatum::Float8(a), OwnedDatum::Float4(b)) => float_ordering(*a, f64::from(*b)),
    (OwnedDatum::Text(a), OwnedDatum::Text(b)) => a.as_str().cmp(b.as_str()),
    (OwnedDatum::Bytea(a), OwnedDatum::Bytea(b)) => a.as_ref().cmp(b.as_ref()),
    (OwnedDatum::Uuid(a), OwnedDatum::Uuid(b)) => a.cmp(b),
    (OwnedDatum::Date(a), OwnedDatum::Date(b)) => a.cmp(b),
    (OwnedDatum::Time(a), OwnedDatum::Time(b)) => a.cmp(b),
    (OwnedDatum::TimeTz(a_micro, a_offset), OwnedDatum::TimeTz(b_micro, b_offset)) => {
      anydb_base::timetz_cmp(*a_micro, *a_offset, *b_micro, *b_offset)
    }
    (OwnedDatum::Timestamp(a), OwnedDatum::Timestamp(b)) => a.cmp(b),
    (OwnedDatum::Interval(a), OwnedDatum::Interval(b)) => {
      interval_micro(*a).cmp(&interval_micro(*b))
    }
    (OwnedDatum::Vector(a), OwnedDatum::Vector(b)) => cmp_vector(a, b),
    (OwnedDatum::Inet(a), OwnedDatum::Inet(b)) => anydb_base::inet_cmp(a, b),
    (OwnedDatum::Jsonb(a), OwnedDatum::Jsonb(b)) => a.cmp(b),
    (OwnedDatum::Oid(a), OwnedDatum::Oid(b)) => a.cmp(b),
    (OwnedDatum::Numeric(a), OwnedDatum::Numeric(b)) => a.cmp(b),
    (OwnedDatum::Array(a), OwnedDatum::Array(b)) => a.cmp(b),
    (OwnedDatum::MacAddr(a), OwnedDatum::MacAddr(b)) => a.cmp(b),
    (OwnedDatum::MacAddr8(a), OwnedDatum::MacAddr8(b)) => a.cmp(b),
    (OwnedDatum::Hash16(a), OwnedDatum::Hash16(b)) => a.cmp(b),
    (OwnedDatum::Hash32(a), OwnedDatum::Hash32(b)) => a.cmp(b),
    (OwnedDatum::Bit(a), OwnedDatum::Bit(b)) => bit_cmp(a.as_view(), b.as_view()),
    (OwnedDatum::TsVector(a), OwnedDatum::TsVector(b)) => a.cmp(b),
    (OwnedDatum::TsQuery(a), OwnedDatum::TsQuery(b)) => a.cmp(b),
    _ => match (int_key(left), int_key(right)) {
      (Some(left), Some(right)) => cmp_int_key(left, right),
      _ => {
        if let Some(ordering) = cmp_numeric_mixed(left, right) {
          return ordering;
        }
        let left = canonical_encode_unified(left, SqlType::Unknown);
        let right = canonical_encode_unified(right, SqlType::Unknown);
        left.cmp(&right)
      }
    },
  }
}

/// PostgreSQL interval comparison on a 30-day month basis.
fn interval_micro(value: anydb_base::SqlInterval) -> i128 {
  i128::from(value.month)
    .saturating_mul(30 * 86_400_000_000)
    .saturating_add(i128::from(value.day).saturating_mul(86_400_000_000))
    .saturating_add(i128::from(value.micro))
}

/// Element-wise vector order, then length order.
fn cmp_vector(left: &[f32], right: &[f32]) -> Ordering {
  for (left, right) in left.iter().zip(right) {
    match float_ordering(f64::from(*left), f64::from(*right)) {
      Ordering::Equal => {}
      order => return order,
    }
  }
  left.len().cmp(&right.len())
}
