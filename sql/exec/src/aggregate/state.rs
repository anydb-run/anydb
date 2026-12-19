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
  /// Pushed-down partial state, when TiKV already aggregated the input.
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
  fn from_big(value: BigDecimal) -> Self {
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
  fn to_big_decimal(&self) -> BigDecimal {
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

/// One accumulated datum together with its aggregate-local sort key.
type OrderedDatum = (OwnedDatum, Vec<OwnedDatum>);
/// One accumulated text item with its aggregate-local sort key and delimiter.
///
/// `string_agg` evaluates its delimiter per input row, so the separator before
/// an item belongs to that item instead of a single aggregate-wide value.
type OrderedText = (String, Vec<OwnedDatum>, Option<String>);
/// One accumulated `jsonb_object_agg` pair together with its sort key.
type OrderedPair = ((String, OwnedDatum), Vec<OwnedDatum>);

#[derive(Debug, Clone)]
pub(crate) enum AggState {
  Count(u64),
  Sum {
    /// Exact signed total of the integer inputs.
    int: i128,
    /// Lazy decimal total allocated only when a `numeric` or overflowing input appears.
    dec: Option<SumDecimal>,
    /// Floating total.
    float: f64,
    /// Widest input so far.
    mode: SumMode,
    cnt: u64,
  },
  Min(Option<OwnedDatum>),
  Max(Option<OwnedDatum>),
  BoolAnd {
    true_cnt: u64,
    false_cnt: u64,
  },
  BoolOr {
    true_cnt: u64,
    false_cnt: u64,
  },
  BitAnd(Option<i128>),
  BitOr(Option<i128>),
  BitXor(Option<i128>),
  StringAgg {
    item_li: VecDeque<OrderedText>,
  },
  ArrayAgg {
    item_li: VecDeque<OrderedDatum>,
  },
  JsonbAgg {
    item_li: VecDeque<OrderedDatum>,
  },
  JsonbObjectAgg {
    pair_li: VecDeque<OrderedPair>,
  },
  Avg {
    /// Exact signed integer sum (for exact `AVG(bigint)` without `f64` 53-bit truncation).
    int: i128,
    /// Lazy decimal total for `numeric`/overflowing inputs.
    dec: Option<SumDecimal>,
    /// Floating total for `float4`/`float8` inputs.
    float: f64,
    /// Widest input so far.
    mode: SumMode,
    cnt: u64,
  },
  Var(PartialVar),
  Percentile {
    /// Direct-argument fraction in `[0, 1]`, or `None` when it is SQL `NULL`.
    fraction: Option<f64>,
    /// Non-null ordered values collected from the input.
    item_li: Vec<OwnedDatum>,
  },
}
impl AggState {
  pub(crate) fn new(func: AggFunc) -> Self {
    match func {
      AggFunc::Count => Self::Count(0),
      AggFunc::Sum => Self::Sum {
        int: 0,
        dec: None,
        float: 0.0,
        mode: SumMode::Int,
        cnt: 0,
      },
      AggFunc::Avg => Self::Avg {
        int: 0,
        dec: None,
        float: 0.0,
        mode: SumMode::Int,
        cnt: 0,
      },
      AggFunc::VarPop | AggFunc::VarSamp => Self::Var(PartialVar::default()),
      AggFunc::Min => Self::Min(None),
      AggFunc::Max => Self::Max(None),
      AggFunc::BoolAnd | AggFunc::Every => Self::BoolAnd {
        true_cnt: 0,
        false_cnt: 0,
      },
      AggFunc::BoolOr => Self::BoolOr {
        true_cnt: 0,
        false_cnt: 0,
      },
      AggFunc::BitAnd => Self::BitAnd(None),
      AggFunc::BitOr => Self::BitOr(None),
      AggFunc::BitXor => Self::BitXor(None),
      AggFunc::StringAgg => Self::StringAgg {
        item_li: VecDeque::new(),
      },
      AggFunc::ArrayAgg => Self::ArrayAgg {
        item_li: VecDeque::new(),
      },
      AggFunc::JsonbAgg | AggFunc::JsonAgg => Self::JsonbAgg {
        item_li: VecDeque::new(),
      },
      AggFunc::JsonbObjectAgg | AggFunc::JsonObjectAgg => Self::JsonbObjectAgg {
        pair_li: VecDeque::new(),
      },
      AggFunc::PercentileCont | AggFunc::PercentileDisc => Self::Percentile {
        fraction: None,
        item_li: Vec::new(),
      },
    }
  }

  /// Whether one contribution can be withdrawn from the running state.
  ///
  /// A sliding window uses this to keep one aggregate instance per frame
  /// boundary; `min`/`max` need a monotonic deque instead.
  pub(crate) const fn is_removable(&self) -> bool {
    match self {
      // Floating subtraction suffers catastrophic cancellation and `Inf - Inf`
      // permanently poisons the state, so sliding frames rescan those modes.
      Self::Sum {
        mode: SumMode::Float,
        ..
      }
      | Self::Avg {
        mode: SumMode::Float,
        ..
      }
      | Self::Var(_) => false,
      Self::Avg { .. }
      | Self::Count(_)
      | Self::Sum { .. }
      | Self::BoolAnd { .. }
      | Self::BoolOr { .. }
      | Self::StringAgg { .. }
      | Self::ArrayAgg { .. }
      | Self::JsonbAgg { .. } => true,
      _ => false,
    }
  }

  pub(crate) fn feed(&mut self, value: Option<&OwnedDatum>) -> Result<()> {
    self.feed_ordered(value, &[])
  }

  /// Counts one borrowed non-null contribution.
  pub(crate) fn feed_count_borrowed(&mut self, is_null: bool) {
    if !is_null
      && let Self::Count(count) = self
    {
      *count = count.saturating_add(1);
    }
  }

  /// Feeds one contribution together with the aggregate-local sort key.
  pub(crate) fn feed_ordered(
    &mut self,
    value: Option<&OwnedDatum>,
    key_li: &[OwnedDatum],
  ) -> Result<()> {
    match self {
      Self::Count(count) => {
        // `None` is `count(*)`; `Some(Null)` is `count(col)` over a `NULL`.
        if value.is_none_or(|value| !value.is_null()) {
          *count = count.saturating_add(1);
        }
      }
      Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      }
      | Self::Avg {
        int,
        dec,
        float,
        mode,
        cnt,
      } => {
        if let Some(value) = non_null(value) {
          sum_feed(int, dec, float, mode, value)?;
          *cnt = cnt.saturating_add(1);
        }
      }
      Self::Var(partial) => {
        if let Some(value) = non_null(value) {
          partial.push(to_f64(value)?);
        }
      }
      Self::Min(current) => {
        if let Some(value) = non_null(value)
          && current
            .as_ref()
            .is_none_or(|current| cmp_datum(value, current) == Ordering::Less)
        {
          *current = Some(value.clone());
        }
      }
      Self::Max(current) => {
        if let Some(value) = non_null(value)
          && current
            .as_ref()
            .is_none_or(|current| cmp_datum(value, current) == Ordering::Greater)
        {
          *current = Some(value.clone());
        }
      }
      Self::BoolAnd {
        true_cnt,
        false_cnt,
      } => {
        if let Some(value) = non_null(value)
          && let Some(flag) = as_bool(value)
        {
          if flag {
            *true_cnt = true_cnt.saturating_add(1);
          } else {
            *false_cnt = false_cnt.saturating_add(1);
          }
        }
      }
      Self::BoolOr {
        true_cnt,
        false_cnt,
      } => {
        if let Some(value) = non_null(value)
          && let Some(flag) = as_bool(value)
        {
          if flag {
            *true_cnt = true_cnt.saturating_add(1);
          } else {
            *false_cnt = false_cnt.saturating_add(1);
          }
        }
      }
      Self::BitAnd(current) => {
        if let Some(value) = non_null(value) {
          let raw = int_of(value).ok_or(Error::Invalid("bit_and expects an integer argument"))?;
          *current = Some(current.map_or(raw, |current| current & raw));
        }
      }
      Self::BitOr(current) => {
        if let Some(value) = non_null(value) {
          let raw = int_of(value).ok_or(Error::Invalid("bit_or expects an integer argument"))?;
          *current = Some(current.map_or(raw, |current| current | raw));
        }
      }
      Self::BitXor(current) => {
        if let Some(value) = non_null(value) {
          let raw = int_of(value).ok_or(Error::Invalid("bit_xor expects an integer argument"))?;
          *current = Some(current.map_or(raw, |current| current ^ raw));
        }
      }
      Self::StringAgg { .. } => {
        return Err(Error::Invalid("string_agg requires a delimiter argument"));
      }
      Self::ArrayAgg { item_li } => {
        // `array_agg` keeps SQL `NULL` elements.
        if let Some(value) = value {
          item_li.push_back((value.clone(), key_li.to_vec()));
        }
      }
      Self::JsonbAgg { item_li } => {
        // `jsonb_agg` renders SQL `NULL` as JSON `null`.
        if let Some(value) = value {
          item_li.push_back((value.clone(), key_li.to_vec()));
        }
      }
      Self::JsonbObjectAgg { .. } | Self::Percentile { .. } => {}
    }
    Ok(())
  }

  /// Feeds one ordered-set percentile input and its direct fraction argument.
  ///
  /// A `NULL` fraction selects a `NULL` result instead of failing the type
  /// conversion; a non-null fraction must be within `[0, 1]` and not `NaN`.
  pub(crate) fn feed_percentile(
    &mut self,
    value: Option<&OwnedDatum>,
    fraction: Option<f64>,
  ) -> Result<()> {
    if let Some(fraction) = fraction
      && !(0.0..=1.0).contains(&fraction)
    {
      return Err(Error::Invalid("percentile value is not between 0 and 1"));
    }
    if let Self::Percentile {
      fraction: current,
      item_li,
    } = self
    {
      *current = fraction;
      if let Some(value) = non_null(value) {
        item_li.push(value.clone());
      }
    }
    Ok(())
  }

  /// Whether a percentile group holds neither a recorded fraction nor a
  /// collected value, which happens when `FILTER` removed every input row.
  pub(crate) fn percentile_sample_absent(&self) -> bool {
    matches!(
      self,
      Self::Percentile {
        fraction: None,
        item_li,
      } if item_li.is_empty()
    )
  }

  /// Records the direct fraction of an empty ordered-set percentile group.
  ///
  /// The fraction is a group-level constant, so an input with no rows still
  /// validates it instead of silently returning `NULL`.
  pub(crate) fn set_percentile_fraction(&mut self, fraction: Option<f64>) -> Result<()> {
    if let Some(fraction) = fraction
      && !(0.0..=1.0).contains(&fraction)
    {
      return Err(Error::Invalid("percentile value is not between 0 and 1"));
    }
    if let Self::Percentile {
      fraction: current, ..
    } = self
    {
      *current = fraction;
    }
    Ok(())
  }

  /// Feeds one `string_agg` item with the delimiter evaluated on its row.
  ///
  /// A `None` delimiter appends no separator, matching PostgreSQL's handling
  /// of a per-row `NULL` separator.
  pub(crate) fn feed_string(
    &mut self,
    value: Option<&OwnedDatum>,
    key_li: &[OwnedDatum],
    delim: Option<String>,
  ) {
    if let Self::StringAgg { item_li } = self
      && let Some(value) = non_null(value)
    {
      item_li.push_back((datum_text(value), key_li.to_vec(), delim));
    }
  }

  /// Feeds one `(key, value)` pair into `jsonb_object_agg`.
  pub(crate) fn feed_pair(&mut self, key: String, value: OwnedDatum) {
    self.feed_pair_ordered(key, value, &[]);
  }

  /// Feeds one `(key, value)` pair together with the aggregate-local sort key.
  pub(crate) fn feed_pair_ordered(
    &mut self,
    key: String,
    value: OwnedDatum,
    key_li: &[OwnedDatum],
  ) {
    if let Self::JsonbObjectAgg { pair_li } = self {
      pair_li.push_back(((key, value), key_li.to_vec()));
    }
  }

  /// Withdraws one previously fed contribution from a sliding frame.
  pub(crate) fn unfeed(&mut self, value: Option<&OwnedDatum>) -> Result<()> {
    match self {
      Self::Count(count) => {
        if value.is_none_or(|value| !value.is_null()) {
          *count = count.saturating_sub(1);
        }
      }
      Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      }
      | Self::Avg {
        int,
        dec,
        float,
        mode,
        cnt,
      } => {
        if let Some(value) = non_null(value) {
          if *mode == SumMode::Float {
            *float -= to_f64(value)?;
          } else if *mode == SumMode::Numeric {
            let cur = dec
              .take()
              .map_or_else(|| BigDecimal::from(*int), |d| d.to_big_decimal());
            *dec = Some(SumDecimal::from_big(cur - numeric_of(value)?));
          } else if let Some(raw) = int_of(value) {
            // Mirroring `sum_feed`, an integer underflow switches the total
            // to the exact decimal domain instead of saturating.
            match int.checked_sub(raw) {
              Some(total) => *int = total,
              None => {
                *dec = Some(SumDecimal::from_big(
                  BigDecimal::from(*int) - BigDecimal::from(raw),
                ));
                *mode = SumMode::Numeric;
              }
            }
          } else {
            *dec = Some(SumDecimal::from_big(
              BigDecimal::from(*int) - numeric_of(value)?,
            ));
            *mode = SumMode::Numeric;
          }
          *cnt = cnt.saturating_sub(1);
        }
      }
      Self::Var(partial) => {
        if let Some(value) = non_null(value) {
          partial.withdraw(to_f64(value)?);
        }
      }
      Self::BoolAnd {
        true_cnt,
        false_cnt,
      }
      | Self::BoolOr {
        true_cnt,
        false_cnt,
      } => {
        if let Some(value) = non_null(value)
          && let Some(flag) = as_bool(value)
        {
          if flag {
            *true_cnt = true_cnt.saturating_sub(1);
          } else {
            *false_cnt = false_cnt.saturating_sub(1);
          }
        }
      }
      // Bitwise aggregates cannot withdraw one contribution; a sliding frame
      // rescans them instead of calling this path.
      Self::BitAnd(_) | Self::BitOr(_) | Self::BitXor(_) => {}
      Self::StringAgg { item_li, .. } => {
        if non_null(value).is_some() {
          item_li.pop_front();
        }
      }
      Self::ArrayAgg { item_li } => {
        if value.is_some() {
          item_li.pop_front();
        }
      }
      Self::JsonbAgg { item_li } => {
        if value.is_some() {
          item_li.pop_front();
        }
      }
      Self::JsonbObjectAgg { pair_li } => {
        if non_null(value).is_some() {
          pair_li.pop_front();
        }
      }
      Self::Min(_) | Self::Max(_) | Self::Percentile { .. } => {}
    }
    Ok(())
  }

  /// Merges one pushed-down partial `sum` value.
  pub(crate) fn merge_partial_sum(&mut self, value: &OwnedDatum) -> Result<()> {
    if let Self::Sum {
      int,
      dec,
      float,
      mode,
      cnt,
    } = self
      && !value.is_null()
    {
      sum_feed(int, dec, float, mode, value)?;
      *cnt = cnt.saturating_add(1);
    }
    Ok(())
  }

  /// Merges one pushed-down partial `min`/`max` value.
  pub(crate) fn merge_partial_extreme(&mut self, value: &OwnedDatum, min: bool) {
    if value.is_null() {
      return;
    }
    let current = match self {
      Self::Min(current) | Self::Max(current) => current,
      _ => return,
    };
    let replace = current.as_ref().is_none_or(|current| {
      let order = cmp_datum(value, current);
      if min {
        order == Ordering::Less
      } else {
        order == Ordering::Greater
      }
    });
    if replace {
      *current = Some(value.clone());
    }
  }

  /// Merges one pushed-down partial `bit_and`/`bit_or` value.
  pub(crate) fn merge_partial_bit(&mut self, value: &OwnedDatum, func: AggFunc) -> Result<()> {
    if value.is_null() {
      return Ok(());
    }
    let raw = int_of(value).ok_or(Error::Invalid("bit aggregate expects an integer argument"))?;
    match (func, self) {
      (AggFunc::BitAnd, Self::BitAnd(current)) => {
        *current = Some(current.map_or(raw, |current| current & raw));
      }
      (AggFunc::BitOr, Self::BitOr(current)) => {
        *current = Some(current.map_or(raw, |current| current | raw));
      }
      (AggFunc::BitXor, Self::BitXor(current)) => {
        *current = Some(current.map_or(raw, |current| current ^ raw));
      }
      _ => {}
    }
    Ok(())
  }

  /// Merges one pushed-down partial `avg` state.
  ///
  /// The partial sum keeps TiKV's exact integer or decimal value instead of
  /// being widened through `f64`, so `avg` over `numeric` and `bigint` stays
  /// exact after the merge.
  pub(crate) fn merge_partial_avg(&mut self, count: u64, sum: &OwnedDatum) -> Result<()> {
    if count == 0 {
      return Ok(());
    }
    if let Self::Avg {
      int,
      dec,
      float,
      mode,
      cnt,
    } = self
    {
      if !sum.is_null() {
        sum_feed(int, dec, float, mode, sum)?;
      }
      *cnt = cnt.saturating_add(count);
    }
    Ok(())
  }

  /// Merges one pushed-down partial `var_pop`/`var_samp` state.
  pub(crate) fn merge_var(&mut self, other: PartialVar) {
    if let Self::Var(partial) = self {
      partial.merge(other);
    }
  }
}
