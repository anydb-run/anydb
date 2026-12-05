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
    self.eval_at_offset(row, 0, EvalEnv::<NoSysViewProvider>::pg())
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
  pub fn eval_with_col_li<'a>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
  ) -> Result<OwnedDatum> {
    self.eval_with_col_li_env(row, col_li, EvalEnv::<NoSysViewProvider>::pg())
  }

  /// Evaluates reusing a column view under an explicit environment.
  pub fn eval_with_col_li_env<'a, P: SysViewHostSpi>(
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
          return eval_expr_with_col_li_env(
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
  pub fn eval_with_col_li_in<'a, D: SqlDialect, P: SysViewHostSpi>(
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
    self.test_env(row, EvalEnv::<NoSysViewProvider>::pg())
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
        // SQL 3VL: `NULL IN ()` is FALSE and `NULL NOT IN ()` is TRUE.
        if value_li.is_empty() {
          return Ok(Some(*negated));
        }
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
  pub fn holds_with_col_li<'a>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
  ) -> Result<bool> {
    match self {
      Self::Bound(expr) => Ok(as_bool(&expr.eval_with_col_li(row, col_li)?).unwrap_or(false)),
      _ => self.holds(row),
    }
  }

  /// Whether only `TRUE` passes, reusing a column view under `ctx`.
  pub fn holds_with_col_li_in<'a, D: SqlDialect, P: SysViewHostSpi>(
    &self,
    row: &'a [OwnedDatum],
    col_li: &'a [Datum<'a>],
    ctx: &'a ExecContext<D, P>,
  ) -> Result<bool> {
    match self {
      Self::Bound(expr) => {
        Ok(as_bool(&expr.eval_with_col_li_in(row, col_li, ctx)?).unwrap_or(false))
      }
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
    (OwnedDatum::TimeTz(a_micro, a_offset), OwnedDatum::TimeTz(b_micro, b_offset)) => {
      utc_micro(*a_micro, *a_offset).cmp(&utc_micro(*b_micro, *b_offset))
    }
    (OwnedDatum::Timestamp(a), OwnedDatum::Timestamp(b)) => a.cmp(b),
    (OwnedDatum::Interval(a), OwnedDatum::Interval(b)) => {
      interval_micro(*a).cmp(&interval_micro(*b))
    }
    (OwnedDatum::Vector(a), OwnedDatum::Vector(b)) => cmp_vector(a, b),
    (OwnedDatum::Inet(a), OwnedDatum::Inet(b)) => a.cmp(b),
    (OwnedDatum::Jsonb(a), OwnedDatum::Jsonb(b)) => cmp_jsonb_bytes(a.as_slice(), b.as_slice()),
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

/// `timetz` microseconds normalized to UTC.
fn utc_micro(micro: i64, offset: i32) -> i64 {
  micro.saturating_sub(i64::from(offset).saturating_mul(1_000_000))
}

/// PostgreSQL interval comparison on a 30-day month basis.
fn interval_micro(value: anydb_base::PgInterval) -> i128 {
  i128::from(value.month)
    .saturating_mul(30 * 86_400_000_000)
    .saturating_add(i128::from(value.day).saturating_mul(86_400_000_000))
    .saturating_add(i128::from(value.micro))
}

/// Element-wise vector order, then length order.
fn cmp_vector(left: &[f32], right: &[f32]) -> Ordering {
  for (left, right) in left.iter().zip(right) {
    match cmp_f64(f64::from(*left), f64::from(*right)) {
      Ordering::Equal => {}
      order => return order,
    }
  }
  left.len().cmp(&right.len())
}

fn cmp_jsonb_bytes(left: &[u8], right: &[u8]) -> Ordering {
  match (JsonbRef::from_bytes(left), JsonbRef::from_bytes(right)) {
    (Some(left), Some(right)) => cmp_jsonb_ref(&left, &right),
    (None, None) => left.cmp(right),
    (Some(_), None) => Ordering::Greater,
    (None, Some(_)) => Ordering::Less,
  }
}

const fn jsonb_rank(kind: anydb_base::JsonbKind) -> u8 {
  match kind {
    anydb_base::JsonbKind::Null => 0,
    anydb_base::JsonbKind::String => 1,
    anydb_base::JsonbKind::Number => 2,
    anydb_base::JsonbKind::Bool => 3,
    anydb_base::JsonbKind::Array => 4,
    anydb_base::JsonbKind::Object => 5,
  }
}

fn cmp_jsonb_ref(left: &JsonbRef<'_>, right: &JsonbRef<'_>) -> Ordering {
  match (left.kind(), right.kind()) {
    (anydb_base::JsonbKind::Object, anydb_base::JsonbKind::Object) => {
      let left_cnt = left.object_len().unwrap_or(0);
      let right_cnt = right.object_len().unwrap_or(0);
      match left_cnt.cmp(&right_cnt) {
        Ordering::Equal => {}
        order => return order,
      }
      for index in 0..left_cnt {
        let (Some((left_key, left_value)), Some((right_key, right_value))) =
          (left.object_pair(index), right.object_pair(index))
        else {
          break;
        };
        match left_key.cmp(right_key) {
          Ordering::Equal => {}
          order => return order,
        }
        match cmp_jsonb_val(&left_value, &right_value) {
          Ordering::Equal => {}
          order => return order,
        }
      }
      Ordering::Equal
    }
    (anydb_base::JsonbKind::Array, anydb_base::JsonbKind::Array) => {
      let left_cnt = left.array_len().unwrap_or(0);
      let right_cnt = right.array_len().unwrap_or(0);
      match left_cnt.cmp(&right_cnt) {
        Ordering::Equal => {}
        order => return order,
      }
      for index in 0..left_cnt {
        let (Some(left_value), Some(right_value)) =
          (left.get_index_usize(index), right.get_index_usize(index))
        else {
          break;
        };
        match cmp_jsonb_val(&left_value, &right_value) {
          Ordering::Equal => {}
          order => return order,
        }
      }
      Ordering::Equal
    }
    (left_kind, right_kind) => jsonb_rank(left_kind).cmp(&jsonb_rank(right_kind)),
  }
}

fn cmp_jsonb_val(
  left: &anydb_base::JsonbValRef<'_>,
  right: &anydb_base::JsonbValRef<'_>,
) -> Ordering {
  match (left.kind(), right.kind()) {
    (anydb_base::JsonbKind::Object, anydb_base::JsonbKind::Object)
    | (anydb_base::JsonbKind::Array, anydb_base::JsonbKind::Array) => {
      match (left.as_container(), right.as_container()) {
        (Some(left), Some(right)) => cmp_jsonb_ref(&left, &right),
        (Some(_), None) => Ordering::Greater,
        (None, Some(_)) => Ordering::Less,
        (None, None) => Ordering::Equal,
      }
    }
    (anydb_base::JsonbKind::Number, anydb_base::JsonbKind::Number) => {
      cmp_f64(jsonb_number(left), jsonb_number(right))
    }
    (anydb_base::JsonbKind::String, anydb_base::JsonbKind::String) => left
      .as_str()
      .unwrap_or_default()
      .cmp(right.as_str().unwrap_or_default()),
    (anydb_base::JsonbKind::Bool, anydb_base::JsonbKind::Bool) => left
      .as_bool()
      .unwrap_or(false)
      .cmp(&right.as_bool().unwrap_or(false)),
    (left_kind, right_kind) => jsonb_rank(left_kind).cmp(&jsonb_rank(right_kind)),
  }
}

fn jsonb_number(value: &anydb_base::JsonbValRef<'_>) -> f64 {
  if let Some(integer) = value.as_i64() {
    return integer as f64;
  }
  let mut raw = Vec::with_capacity(24);
  if value.write_text(&mut raw) {
    return from_utf8(&raw)
      .ok()
      .and_then(|text| text.parse().ok())
      .unwrap_or(0.0);
  }
  0.0
}
