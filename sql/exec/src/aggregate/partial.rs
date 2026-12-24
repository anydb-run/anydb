/// Columns carrying one pushed-down partial aggregate state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartialStateCol {
  /// `COUNT` column.
  pub count: usize,
  /// `SUM` column, also the value column of `MIN`/`MAX`/`BIT_AND`/`BIT_OR`.
  pub sum: usize,
  /// Running `VARIANCE` column, required by `var_pop`/`var_samp`.
  pub variance: Option<usize>,
}

/// Column layout of one pushed partial aggregate result.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartialAggLayout {
  /// Wire output types: every `avg` occupies a `(count, sum)` pair before the
  /// group columns.
  pub out_ty: Vec<SqlType>,
  /// Per-aggregate input columns in the original aggregate item order.
  pub agg_state_li: Vec<PartialStateCol>,
  /// Positions of the group columns in the wire row.
  pub group_col_li: Vec<usize>,
  /// Pushed grouping expressions aligned with `group_col_li`, in wire order.
  ///
  /// Populated directly by the DAG compiler so final aggregate lowering never
  /// has to reconstruct functional-dependency key reduction. Empty for
  /// synthetic layouts constructed without expression ids.
  pub group_expr_li: Vec<anydb_expr::ExprId>,
  /// Whether the upstream partial aggregate emits groups in sorted key order.
  pub streamed: bool,
}

/// Partial variance state following the parallel Chan/Welford formulation.
///
/// `(count, mean, m2)` avoids the catastrophic cancellation of a naive
/// `(count, sum, sum_sq)` accumulator when inputs share a large offset.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PartialVar {
  /// Input row count.
  pub count: u64,
  /// Running mean of the inputs.
  pub mean: f64,
  /// Sum of squared deviations from the running mean.
  pub m2: f64,
}

impl PartialVar {
  /// `VAR_SAMP`, returning `NULL` when fewer than two rows contributed.
  pub fn var_samp(self) -> Option<f64> {
    if self.count <= 1 {
      return None;
    }
    let n = self.count as f64;
    Some((self.m2 / (n - 1.0)).max(0.0))
  }

  /// `VAR_POP`, returning `NULL` for an empty input.
  pub fn var_pop(self) -> Option<f64> {
    if self.count == 0 {
      return None;
    }
    let n = self.count as f64;
    Some((self.m2 / n).max(0.0))
  }

  /// Adds one input value using Welford's incremental update.
  pub fn push(&mut self, number: f64) {
    self.count = self.count.saturating_add(1);
    let new_cnt = self.count as f64;
    let delta = number - self.mean;
    self.mean += delta / new_cnt;
    self.m2 += delta * (number - self.mean);
  }

  /// Removes one previously added input value.
  ///
  /// A window frame can withdraw the row that leaves the frame; the reverse
  /// Welford update keeps the same `(mean, m2)` representation without
  /// rebuilding the frame.
  pub fn withdraw(&mut self, number: f64) {
    if self.count <= 1 {
      *self = Self::default();
      return;
    }
    let old_cnt = self.count as f64;
    let new_cnt = old_cnt - 1.0;
    let old_mean = self.mean;
    self.mean = (old_cnt * old_mean - number) / new_cnt;
    self.m2 -= (number - old_mean) * (number - self.mean);
    self.count = self.count.saturating_sub(1);
    if self.m2 < 0.0 {
      self.m2 = 0.0;
    }
  }

  /// Rebuilds the state from a pushed-down `(count, sum, variance)` triple.
  ///
  /// `variance` is the running `var_samp` for `VarSamp` and `var_pop` for
  /// `VarPop`, so the second moment is recovered exactly.
  pub fn from_variance(count: u64, sum: f64, variance: f64, sample: bool) -> Self {
    if count == 0 {
      return Self::default();
    }
    let n = count as f64;
    let mean = sum / n;
    let m2 = if sample && count > 1 {
      variance * (n - 1.0)
    } else {
      variance * n
    };
    Self { count, mean, m2 }
  }

  /// Merges another partial state with the parallel Chan update.
  pub fn merge(&mut self, other: Self) {
    if other.count == 0 {
      return;
    }
    if self.count == 0 {
      *self = other;
      return;
    }
    let na = self.count as f64;
    let nb = other.count as f64;
    let n = na + nb;
    let delta = other.mean - self.mean;
    self.mean += delta * nb / n;
    self.m2 += other.m2 + delta * delta * na * nb / n;
    self.count = self.count.saturating_add(other.count);
  }
}

pub(crate) fn feed_group_row<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  agg_li: &[AggSpec],
  row: &[OwnedDatum],
  state: &mut GroupState,
  distinct_key_buf: &mut SmallVec<[u8; 32]>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let col_li: SmallVec<[Datum<'_>; 32]> = row.iter().map(OwnedDatum::as_datum).collect();
  feed_group_row_opt(agg_li, &col_li, state, distinct_key_buf, ctx)
}

/// Folds one row read as borrowed column lanes into the group state.
pub(crate) fn feed_group_row_opt<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  agg_li: &[AggSpec],
  col_li: &[Datum<'_>],
  state: &mut GroupState,
  distinct_key_buf: &mut SmallVec<[u8; 32]>,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let needs_row = agg_li.iter().any(|agg| {
    agg.arg.as_ref().is_some_and(spec_needs_row)
      || agg.delim.as_ref().is_some_and(spec_needs_row)
      || agg.order_li.iter().any(|key| spec_needs_row(&key.expr))
      || agg.filter.as_ref().is_some_and(Predicate::needs_row)
  });
  let row_li: Vec<OwnedDatum> = if needs_row {
    col_li.iter().copied().map(Datum::into_owned).collect()
  } else {
    Vec::new()
  };
  for (agg_index, agg) in agg_li.iter().enumerate() {
    if let Some(filter) = &agg.filter {
      let pass = if filter.needs_row() {
        filter.matches_in(&row_li, ctx)?
      } else {
        filter.holds_with_col_li_in(&[], col_li, ctx)?
      };
      if !pass {
        continue;
      }
    }
    if let Some(partial) = agg.partial {
      let partial_row: Vec<OwnedDatum> = col_li.iter().copied().map(Datum::into_owned).collect();
      feed_partial(state, agg_index, agg.func, &partial_row, partial)?;
      continue;
    }
    if agg.func == AggFunc::Count
      && agg.order_li.is_empty()
      && let Some(slot) = agg.arg.as_ref().and_then(ScalarExpr::direct_column)
    {
      let value = col_li.get(slot).copied().unwrap_or(Datum::Null);
      if let Some(distinct) = state
        .distinct_li
        .as_deref_mut()
        .and_then(|li| li.get_mut(agg_index))
        .and_then(Option::as_mut)
        && !distinct.insert_datum(&value, distinct_key_buf)?
      {
        continue;
      }
      if let Some(state_slot) = state.state_li.get_mut(agg_index) {
        state_slot.feed_count_borrowed(value.is_null());
      }
      continue;
    }
    let is_object = matches!(agg.func, AggFunc::JsonbObjectAgg | AggFunc::JsonObjectAgg);
    let pair_value = if is_object {
      match &agg.delim {
        Some(expr) => Some(eval_spec(expr, &row_li, col_li, ctx)?),
        None => None,
      }
    } else {
      None
    };
    let value = match &agg.arg {
      Some(expr) => Some(eval_spec(expr, &row_li, col_li, ctx)?),
      None => None,
    };
    if is_object && value.as_ref().is_none_or(OwnedDatum::is_null) {
      return Err(Error::NullValueNotAllowed("field name must not be null"));
    }
    let order_value_li = if agg.order_li.is_empty() {
      Vec::new()
    } else {
      let mut key_li = Vec::with_capacity(agg.order_li.len());
      for key in &agg.order_li {
        key_li.push(eval_spec(&key.expr, &row_li, col_li, ctx)?);
      }
      key_li
    };
    if let Some(distinct) = state
      .distinct_li
      .as_deref_mut()
      .and_then(|li| li.get_mut(agg_index))
      .and_then(Option::as_mut)
    {
      let inserted = if is_object {
        match (&value, &pair_value) {
          (Some(key), Some(value)) => distinct.insert_pair(key, value, distinct_key_buf)?,
          _ => false,
        }
      } else {
        match &value {
          Some(value) => distinct.insert(value, distinct_key_buf)?,
          None => false,
        }
      };
      if !inserted {
        continue;
      }
    }
    if is_object {
      let Some(key) = value.as_ref() else {
        continue;
      };
      if let Some(slot) = state.state_li.get_mut(agg_index) {
        slot.feed_pair_ordered(
          datum_text(key),
          pair_value.unwrap_or(OwnedDatum::Null),
          &order_value_li,
        );
      }
      continue;
    }
    if let Some(slot) = state.state_li.get_mut(agg_index) {
      if matches!(agg.func, AggFunc::PercentileCont | AggFunc::PercentileDisc) {
        let Some(fraction_expr) = &agg.delim else {
          return Err(Error::Invalid("percentile requires a fraction argument"));
        };
        let fraction = eval_spec(fraction_expr, &row_li, col_li, ctx)?;
        // A SQL `NULL` fraction yields a `NULL` result, not a type error.
        let fraction = if fraction.is_null() {
          None
        } else {
          Some(to_f64(&fraction)?)
        };
        slot.feed_percentile(value.as_ref(), fraction)?;
      } else if agg.func == AggFunc::StringAgg {
        let delim = match &agg.delim {
          Some(delim_expr) => {
            let delim_val = eval_spec(delim_expr, &row_li, col_li, ctx)?;
            (!delim_val.is_null()).then(|| datum_text(&delim_val))
          }
          None => return Err(Error::Invalid("string_agg requires a delimiter argument")),
        };
        slot.feed_string(value.as_ref(), &order_value_li, delim);
      } else {
        slot.feed_ordered(value.as_ref(), &order_value_li)?;
      }
    }
  }
  Ok(())
}

/// Evaluates one aggregate expression from lanes, or from a row when the bound
/// expression has no reusable scratch.
fn eval_spec<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  expr: &ScalarExpr,
  row: &[OwnedDatum],
  col_li: &[Datum<'_>],
  ctx: &ExecContext<D, P, B>,
) -> Result<OwnedDatum> {
  if spec_needs_row(expr) {
    expr.eval_in(row, ctx)
  } else {
    expr.eval_with_col_li_in(&[], col_li, ctx)
  }
}

/// Whether an aggregate expression must be evaluated against an owning row.
fn spec_needs_row(expr: &ScalarExpr) -> bool {
  expr.needs_row()
}

/// Folds one `(count, sum[, variance])` row into the local merge state.
fn feed_partial(
  state: &mut GroupState,
  agg_index: usize,
  func: AggFunc,
  row: &[OwnedDatum],
  partial: PartialStateCol,
) -> Result<()> {
  match func {
    AggFunc::Count => {
      let count = partial_count(row, partial)?;
      if let AggState::Count(total) = partial_slot(state, agg_index)? {
        *total = total.saturating_add(count);
      }
    }
    AggFunc::Sum => {
      let sum_value = partial_sum_value(row, partial)?;
      partial_slot(state, agg_index)?.merge_partial_sum(sum_value)?;
    }
    AggFunc::Min | AggFunc::Max => {
      let sum_value = partial_sum_value(row, partial)?;
      partial_slot(state, agg_index)?.merge_partial_extreme(sum_value, func == AggFunc::Min);
    }
    AggFunc::BitAnd | AggFunc::BitOr | AggFunc::BitXor => {
      let sum_value = partial_sum_value(row, partial)?;
      partial_slot(state, agg_index)?.merge_partial_bit(sum_value, func)?;
    }
    AggFunc::Avg => {
      let count = partial_count(row, partial)?;
      let sum_value = partial_sum_value(row, partial)?;
      partial_slot(state, agg_index)?.merge_partial_avg(count, sum_value)?;
    }
    AggFunc::VarPop | AggFunc::VarSamp => {
      let count = partial_count(row, partial)?;
      let sum_value = partial_sum_value(row, partial)?;
      let sum = if sum_value.is_null() {
        0.0
      } else {
        to_f64(sum_value)?
      };
      let variance_col = partial.variance.ok_or(Error::Invalid(
        "partial variance state requires a variance column",
      ))?;
      let variance_value = row.get(variance_col).ok_or(Error::Invalid(
        "partial state is missing its variance column",
      ))?;
      let variance = if variance_value.is_null() {
        0.0
      } else {
        to_f64(variance_value)?
      };
      partial_slot(state, agg_index)?.merge_var(PartialVar::from_variance(
        count,
        sum,
        variance,
        func == AggFunc::VarSamp,
      ));
    }
    _ => return Err(Error::Invalid("partial state on a non-two-stage aggregate")),
  }
  Ok(())
}

fn partial_slot(state: &mut GroupState, agg_index: usize) -> Result<&mut AggState> {
  state
    .state_li
    .get_mut(agg_index)
    .ok_or(Error::Invalid("partial state slot is out of range"))
}

fn partial_count(row: &[OwnedDatum], partial: PartialStateCol) -> Result<u64> {
  let count_value = row
    .get(partial.count)
    .ok_or(Error::Invalid("partial state is missing its count column"))?;
  as_u64(count_value).ok_or(Error::Invalid(
    "partial state count column is not an integer",
  ))
}

fn partial_sum_value(row: &[OwnedDatum], partial: PartialStateCol) -> Result<&OwnedDatum> {
  row
    .get(partial.sum)
    .ok_or(Error::Invalid("partial state is missing its sum column"))
}

fn as_u64(value: &OwnedDatum) -> Option<u64> {
  match value {
    OwnedDatum::Int1(value) => u64::try_from(*value).ok(),
    OwnedDatum::Int2(value) => u64::try_from(*value).ok(),
    OwnedDatum::Int4(value) => u64::try_from(*value).ok(),
    OwnedDatum::Int8(value) => u64::try_from(*value).ok(),
    OwnedDatum::Uint1(value) => Some(u64::from(*value)),
    OwnedDatum::Uint2(value) => Some(u64::from(*value)),
    OwnedDatum::Uint4(value) => Some(u64::from(*value)),
    OwnedDatum::Uint8(value) => Some(*value),
    OwnedDatum::Text(text) => text.parse().ok(),
    _ => None,
  }
}

/// Evaluates a percentile direct argument that does not read the group row.
///
/// A correlated fraction is rewritten to a column reference and cannot be
/// evaluated against an empty row; the per-row path already records it, so
/// `None` means "not evaluable here" rather than an error.
fn absent_fraction<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  expr: &ScalarExpr,
  ctx: &ExecContext<D, P, B>,
) -> Result<Option<Option<f64>>> {
  let value = match expr.eval_in(&[], ctx) {
    Ok(value) => value,
    Err(Error::UnresolvedSlot(_)) => return Ok(None),
    Err(error) => return Err(error),
  };
  Ok(Some(if value.is_null() {
    None
  } else {
    Some(to_f64(&value)?)
  }))
}

/// Validates the direct fraction of an empty ordered-set percentile group.
///
/// The direct argument is a group-level constant, so a global aggregate over
/// zero rows still reports an out-of-range or `NaN` fraction. A fraction that
/// references a group column is skipped because only the per-row path can
/// evaluate it.
pub(crate) fn init_empty_percentile<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  agg_li: &[AggSpec],
  state: &mut GroupState,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  for (index, agg) in agg_li.iter().enumerate() {
    if !matches!(agg.func, AggFunc::PercentileCont | AggFunc::PercentileDisc) {
      continue;
    }
    let Some(expr) = &agg.delim else {
      continue;
    };
    let Some(fraction) = absent_fraction(expr, ctx)? else {
      continue;
    };
    if let Some(slot) = state.state_li.get_mut(index) {
      slot.set_percentile_fraction(fraction)?;
    }
  }
  Ok(())
}

/// Validates the direct fraction of a percentile group whose `FILTER` clause
/// removed every input row.
///
/// PostgreSQL checks the direct argument range even when no row reaches the
/// aggregate. A fraction that references a group column is skipped because
/// only the per-row path can evaluate it; the empty result stays `NULL`.
pub(crate) fn check_filtered_percentile<D: SqlDialect, P: SysViewHostSpi, B: ExecBackend>(
  agg: &AggSpec,
  ctx: &ExecContext<D, P, B>,
) -> Result<()> {
  let Some(expr) = &agg.delim else {
    return Ok(());
  };
  let Some(Some(fraction)) = absent_fraction(expr, ctx)? else {
    return Ok(());
  };
  if !(0.0..=1.0).contains(&fraction) {
    return Err(Error::Invalid("percentile value is not between 0 and 1"));
  }
  Ok(())
}

fn to_f64(value: &OwnedDatum) -> Result<f64> {
  Ok(match value {
    OwnedDatum::Int1(value) => f64::from(*value),
    OwnedDatum::Int2(value) => f64::from(*value),
    OwnedDatum::Int4(value) => f64::from(*value),
    OwnedDatum::Int8(value) => *value as f64,
    OwnedDatum::Uint1(value) => f64::from(*value),
    OwnedDatum::Uint2(value) => f64::from(*value),
    OwnedDatum::Uint4(value) => f64::from(*value),
    OwnedDatum::Uint8(value) => *value as f64,
    OwnedDatum::Int128(value) => value.get() as f64,
    OwnedDatum::Uint128(value) => value.get() as f64,
    OwnedDatum::Oid(value) => f64::from(*value),
    OwnedDatum::Float4(value) => f64::from(*value),
    OwnedDatum::Float8(value) => *value,
    OwnedDatum::Numeric(value) => match value {
      SqlDecimal::NaN => f64::NAN,
      SqlDecimal::Infinity => f64::INFINITY,
      SqlDecimal::NegInfinity => f64::NEG_INFINITY,
      // A decimal that leaves the `f64` range fails the fold instead of
      // silently collapsing into `0.0`.
      SqlDecimal::Small(_) | SqlDecimal::Big(_) => value
        .to_f64_lossy()
        .ok_or_else(|| Error::Invalid("decimal aggregate argument exceeds the float range"))?,
    },
    _ => return Err(Error::Invalid("aggregate argument is not numeric")),
  })
}

pub fn rollup_set_li(col_cnt: usize) -> Vec<Vec<usize>> {
  (0..=col_cnt).rev().map(|len| (0..len).collect()).collect()
}

/// Grouping sets of `CUBE(a, b, c)`, in bit-mask order.
pub fn cube_set_li(col_cnt: usize) -> Vec<Vec<usize>> {
  let mut out = Vec::with_capacity(1usize << col_cnt.min(16));
  for mask in 0..(1usize << col_cnt.min(16)) {
    let mut set = Vec::new();
    for col in 0..col_cnt.min(16) {
      if mask & (1 << col) != 0 {
        set.push(col);
      }
    }
    out.push(set);
  }
  out
}
