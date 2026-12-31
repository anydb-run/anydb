#[derive(Clone, Debug)]
pub struct AggOrderKey {
  /// Key expression evaluated against each input row.
  pub expr: ScalarExpr,
  /// Sort direction.
  pub dir: SortDir,
  /// Null placement, already resolved from the dialect default.
  pub null_order: NullOrder,
}

/// One aggregate invocation.
#[derive(Clone, Debug)]
pub struct AggSpec {
  /// Aggregate identity.
  pub func: AggFunc,
  /// Argument column, `None` for `count(*)`.
  pub arg: Option<ScalarExpr>,
  /// Separator of `string_agg` or value expression of `jsonb_object_agg`.
  pub delim: Option<ScalarExpr>,
  /// Aggregate-local `ORDER BY` keys, applied to order-sensitive aggregates.
  pub order_li: Vec<AggOrderKey>,
  /// Whether `DISTINCT` was present.
  pub distinct: bool,
  /// `FILTER (WHERE ...)`.
  pub filter: Option<Predicate>,
  /// Direction of the `WITHIN GROUP (ORDER BY ...)` key of an ordered-set
  /// aggregate.
  pub within_group_dir: Option<SortDir>,
  /// Pre-aggregated partial state when an upstream stage already aggregated the input.
  pub partial: Option<PartialStateCol>,
}

impl AggSpec {
  /// Builds a simple aggregate.
  pub const fn new(func: AggFunc, arg: Option<ScalarExpr>) -> Self {
    Self {
      func,
      arg,
      delim: None,
      order_li: Vec::new(),
      distinct: false,
      filter: None,
      within_group_dir: None,
      partial: None,
    }
  }

  /// Builds a `count(*)` aggregate.
  pub const fn count_star() -> Self {
    Self::new(AggFunc::Count, None)
  }

  /// Merges a pushed-down partial state instead of raw input values.
  pub const fn with_partial_state(mut self, partial: PartialStateCol) -> Self {
    self.partial = Some(partial);
    self
  }
}

/// Widest input a running `SUM` has seen.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SumMode {
  /// Only integer inputs so far; the exact total fits in `i128`.
  Int,
  /// A `numeric` input was seen; the total is kept in decimal.
  Numeric,
  /// A floating input was seen; the total is kept in `f64`.
  Float,
}

/// Running decimal total for `SUM` and `AVG`.
///
/// Common bounded decimals accumulate inline in a scaled `i128`, so OLAP
/// scans do not allocate a `BigDecimal` per input row. Mixed scales or
/// overflow spill to arbitrary precision without changing exactness.
#[derive(Debug, Clone)]
pub(crate) enum SumDecimal {
  /// Exact inline value `coef * 10^(-scale)`.
  Inline {
    /// Signed unscaled coefficient.
    coef: i128,
    /// Non-negative fractional scale.
    scale: i16,
  },
  /// Arbitrary-precision total that no longer fits inline.
  Big(BigDecimal),
}

impl SumDecimal {
  /// Builds an inline decimal or spills out-of-range scales to `BigDecimal`.
  fn from_small(coef: i128, scale: i16) -> Self {
    if (0..=MAX_SMALL_SCALE).contains(&scale) {
      Self::Inline { coef, scale }
    } else {
      Self::Big(BigDecimal::new(BigInt::from(coef), i64::from(scale)))
    }
  }

  /// Collapses a finite `BigDecimal` back inline when its scale and
  /// coefficient fit.
  pub(crate) fn from_big(value: BigDecimal) -> Self {
    let (bigint, exp) = value.as_bigint_and_exponent();
    if let Ok(coef) = i128::try_from(&bigint)
      && (0..=i64::from(MAX_SMALL_SCALE)).contains(&exp)
    {
      Self::Inline {
        coef,
        scale: exp as i16,
      }
    } else {
      Self::Big(value)
    }
  }

  /// Converts to a `BigDecimal` for finalization and rare spill paths.
  pub(crate) fn to_big_decimal(&self) -> BigDecimal {
    match self {
      Self::Inline { coef, scale } => BigDecimal::new(BigInt::from(*coef), i64::from(*scale)),
      Self::Big(value) => value.clone(),
    }
  }

  /// Converts to floating point when a mixed float aggregate needs it.
  fn to_f64(&self) -> Option<f64> {
    self.to_big_decimal().to_f64()
  }

  /// Builds the exact `numeric` result preserving trailing scale.
  fn to_sql_decimal(&self) -> SqlDecimal {
    match self {
      Self::Inline { coef, scale } => SqlDecimal::small(*coef, *scale),
      Self::Big(value) => SqlDecimal::finite(value.clone()),
    }
  }

  /// Divides the inline total by `count` and rounds half away from zero to
  /// `scale`, avoiding a `BigDecimal` allocation for bounded decimal sums.
  fn avg_scaled(&self, count: u64, scale: i16) -> Option<SqlDecimal> {
    let Self::Inline {
      coef,
      scale: current,
    } = self
    else {
      return None;
    };
    let denominator = i128::from(count);
    let target = i32::from(scale);
    let source = i32::from(*current);
    let (numerator, denominator) = if target >= source {
      (coef.checked_mul(pow10_i128(target - source)?)?, denominator)
    } else {
      (
        *coef,
        denominator.checked_mul(pow10_i128(source - target)?)?,
      )
    };
    let rounded = div_round_half_away(numerator, denominator)?;
    Some(SqlDecimal::small(rounded, scale))
  }

  /// Heap bytes retained by a spilled total.
  const fn heap_byte(&self) -> usize {
    match self {
      Self::Inline { .. } => 0,
      Self::Big(_) => 64,
    }
  }

  /// Adds one decimal with an arbitrary fractional scale.
  fn push_small(&mut self, coef: i128, scale: i16) {
    if let Self::Inline {
      coef: current,
      scale: current_scale,
    } = self
    {
      let target_scale = (*current_scale).max(scale);
      if let (Some(cur_scaled), Some(add_scaled)) = (
        scale_i128(*current, target_scale - *current_scale),
        scale_i128(coef, target_scale - scale),
      ) && let Some(total) = cur_scaled.checked_add(add_scaled)
      {
        *current = total;
        *current_scale = target_scale;
        return;
      }
    }
    self.push_big(Self::from_small(coef, scale).to_big_decimal());
  }

  /// Adds one integer value.
  fn push_int(&mut self, raw: i128) {
    self.push_small(raw, 0);
  }

  /// Adds one arbitrary-precision decimal total.
  fn push_big(&mut self, add: BigDecimal) {
    match self {
      Self::Inline { .. } => {
        let mut big = self.to_big_decimal();
        big += add;
        *self = Self::from_big(big);
      }
      Self::Big(value) => *value += add,
    }
  }
}

/// Adds one integer contribution to a running `SUM`/`AVG` state.
///
/// Returns the heap byte delta when an inline decimal spills to `BigDecimal`.
#[inline]
fn sum_add_int(
  int: &mut i128,
  dec: &mut Option<SumDecimal>,
  float: &mut f64,
  mode: &mut SumMode,
  raw: i128,
) -> usize {
  let before = dec.as_ref().map_or(0, SumDecimal::heap_byte);
  match mode {
    SumMode::Float => *float += raw as f64,
    SumMode::Numeric => match dec.as_mut() {
      Some(d) => d.push_int(raw),
      None => *dec = Some(SumDecimal::from_small(raw, 0)),
    },
    SumMode::Int => match int.checked_add(raw) {
      Some(total) => *int = total,
      None => {
        let mut d = SumDecimal::from_small(*int, 0);
        d.push_int(raw);
        *dec = Some(d);
        *mode = SumMode::Numeric;
      }
    },
  }
  let after = dec.as_ref().map_or(0, SumDecimal::heap_byte);
  after.saturating_sub(before)
}

/// Adds one floating-point contribution to a running `SUM`/`AVG` state.
#[inline]
fn sum_add_f64(
  int: &mut i128,
  dec: Option<&SumDecimal>,
  float: &mut f64,
  mode: &mut SumMode,
  raw: f64,
) {
  if *mode != SumMode::Float {
    *float = sum_f64(*int, dec, *float, *mode);
    *mode = SumMode::Float;
  }
  *float += raw;
}

/// Adds one inline decimal contribution to a running `SUM`/`AVG` state.
///
/// Returns the heap byte delta when an inline decimal spills to `BigDecimal`.
#[inline]
fn sum_add_small(
  int: &mut i128,
  dec: &mut Option<SumDecimal>,
  float: &mut f64,
  mode: &mut SumMode,
  coef: i128,
  scale: i16,
) -> usize {
  let before = dec.as_ref().map_or(0, SumDecimal::heap_byte);
  match mode {
    SumMode::Float => {
      *float += SumDecimal::from_small(coef, scale).to_f64().unwrap_or(0.0);
    }
    SumMode::Numeric => match dec.as_mut() {
      Some(d) => d.push_small(coef, scale),
      None => *dec = Some(SumDecimal::from_small(coef, scale)),
    },
    SumMode::Int => {
      let mut d = SumDecimal::from_small(*int, 0);
      d.push_small(coef, scale);
      *dec = Some(d);
      *mode = SumMode::Numeric;
    }
  }
  let after = dec.as_ref().map_or(0, SumDecimal::heap_byte);
  after.saturating_sub(before)
}

/// Adds one arbitrary-precision decimal contribution to a running `SUM`/`AVG`
/// state.
#[inline]
fn sum_add_big(
  int: &mut i128,
  dec: &mut Option<SumDecimal>,
  float: &mut f64,
  mode: &mut SumMode,
  exact: BigDecimal,
) {
  match mode {
    SumMode::Float => *float += exact.to_f64().unwrap_or(0.0),
    SumMode::Numeric => match dec.as_mut() {
      Some(d) => d.push_big(exact),
      None => *dec = Some(SumDecimal::from_big(exact)),
    },
    SumMode::Int => {
      let mut d = SumDecimal::from_small(*int, 0);
      d.push_big(exact);
      *dec = Some(d);
      *mode = SumMode::Numeric;
    }
  }
}

/// Floating value of a running `SUM`/`AVG` state before adding a float input.
fn sum_f64(int: i128, dec: Option<&SumDecimal>, float: f64, mode: SumMode) -> f64 {
  match mode {
    SumMode::Int => int as f64,
    SumMode::Numeric => dec.and_then(SumDecimal::to_f64).unwrap_or(0.0),
    SumMode::Float => float,
  }
}

/// Exact power of ten that fits in `i128`.
fn pow10_i128(exp: i32) -> Option<i128> {
  let mut factor = 1_i128;
  for _ in 0..exp {
    factor = factor.checked_mul(10)?;
  }
  Some(factor)
}

/// Rounds `numerator / denominator` to the nearest integer, breaking ties
/// away from zero, or returns `None` on overflow.
fn div_round_half_away(numerator: i128, denominator: i128) -> Option<i128> {
  if denominator <= 0 {
    return None;
  }
  let half = denominator / 2;
  if numerator >= 0 {
    numerator.checked_add(half)?.checked_div(denominator)
  } else {
    Some(
      -(numerator
        .checked_neg()?
        .checked_add(half)?
        .checked_div(denominator)?),
    )
  }
}

/// Scales a coefficient by `10^exp`, returning `None` when it leaves `i128`.
fn scale_i128(value: i128, exp: i16) -> Option<i128> {
  if exp <= 0 {
    return Some(value);
  }
  let mut factor = 1_i128;
  for _ in 0..exp {
    factor = factor.checked_mul(10)?;
  }
  value.checked_mul(factor)
}
