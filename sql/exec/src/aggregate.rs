//! Hash and streamed aggregation, two-stage finalization and grouping sets.

use core::{cmp::Ordering, mem::take, slice::from_ref};
use std::collections::VecDeque;

use anydb_base::{
  Datum, OwnedDatum, PgArray, PgNumeric, SqlType, jsonb_build_array, jsonb_build_object,
};
use anydb_plan::AggFunc;
use anydb_sql_dialect::SqlDialect;
use bigdecimal::{BigDecimal, RoundingMode};
use hipstr::LocalHipStr;
use ihash::{HashMap, HashMapExt, HashSet};
use smallvec::SmallVec;

use crate::{
  chunk::{DEFAULT_CHUNK_ROW_CNT, DataChunk, DataRow},
  context::ExecContext,
  error::{Error, Result},
  eval::SysViewHostSpi,
  expr::{Predicate, ScalarExpr, as_bool, cmp_datum, datum_text},
  operator::{ExecutorMeta, PhysExec, collect_all_async, encode_row_key_into_small, next_boxed},
};

/// Columns carrying one pushed-down partial aggregate state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PartialStateCol {
  /// `COUNT` column.
  pub count: usize,
  /// `SUM` column.
  pub sum: usize,
  /// Running `VARIANCE` column, required by `var_pop`/`var_samp`.
  pub variance: Option<usize>,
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
  /// Whether aggregate-local `ORDER BY` was specified.
  pub order_by: bool,
  /// Whether `DISTINCT` was present.
  pub distinct: bool,
  /// `FILTER (WHERE ...)`.
  pub filter: Option<Predicate>,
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
      order_by: false,
      distinct: false,
      filter: None,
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

/// Partial `avg` state pushed down by TiKV.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PartialAvg {
  /// Input row count.
  pub count: u64,
  /// Sum of the inputs.
  pub sum: f64,
}

impl PartialAvg {
  /// Final SQL value: `NULL` for an empty input.
  pub fn finalize(self) -> Option<f64> {
    if self.count == 0 {
      None
    } else {
      Some(self.sum / self.count as f64)
    }
  }

  /// Merges another partial state.
  pub fn merge(&mut self, other: Self) {
    self.count = self.count.saturating_add(other.count);
    self.sum += other.sum;
  }
}

/// Partial variance state following the sum/sum-of-squares formulation.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PartialVar {
  /// Input row count.
  pub count: u64,
  /// Sum of the inputs.
  pub sum: f64,
  /// Sum of squared inputs.
  pub sum_sq: f64,
}

impl PartialVar {
  /// `VAR_SAMP`, returning `NULL` when fewer than two rows contributed.
  pub fn var_samp(self) -> Option<f64> {
    if self.count <= 1 {
      return None;
    }
    let n = self.count as f64;
    let numerator = self.sum_sq - self.sum * self.sum / n;
    Some((numerator / (n - 1.0)).max(0.0))
  }

  /// `VAR_POP`, returning `NULL` for an empty input.
  pub fn var_pop(self) -> Option<f64> {
    if self.count == 0 {
      return None;
    }
    let n = self.count as f64;
    let numerator = self.sum_sq - self.sum * self.sum / n;
    Some((numerator / n).max(0.0))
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
    let correction = sum * sum / n;
    let sum_sq = if sample && count > 1 {
      variance * (n - 1.0) + correction
    } else {
      variance * n + correction
    };
    Self { count, sum, sum_sq }
  }

  /// Merges another partial state.
  pub fn merge(&mut self, other: Self) {
    self.count = self.count.saturating_add(other.count);
    self.sum += other.sum;
    self.sum_sq += other.sum_sq;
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

#[derive(Debug, Clone)]
pub(crate) enum AggState {
  Count(u64),
  Sum {
    /// Exact signed total of the integer inputs.
    int: i128,
    /// Lazy decimal total allocated only when a `numeric` or overflowing input appears.
    dec: Option<BigDecimal>,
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
  StringAgg {
    item_li: VecDeque<String>,
    delim: Option<String>,
  },
  ArrayAgg {
    item_li: VecDeque<OwnedDatum>,
  },
  JsonbAgg {
    item_li: VecDeque<OwnedDatum>,
  },
  JsonbObjectAgg {
    pair_li: VecDeque<(String, OwnedDatum)>,
  },
  Avg {
    /// Exact signed integer sum (for exact `AVG(bigint)` without `f64` 53-bit truncation).
    int: i128,
    /// Lazy decimal total for `numeric`/overflowing inputs.
    dec: Option<BigDecimal>,
    /// Floating total for `float4`/`float8` or merged partial states.
    float: f64,
    /// Widest input so far.
    mode: SumMode,
    cnt: u64,
  },
  Var(PartialVar),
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
      AggFunc::StringAgg => Self::StringAgg {
        item_li: VecDeque::new(),
        delim: None,
      },
      AggFunc::ArrayAgg => Self::ArrayAgg {
        item_li: VecDeque::new(),
      },
      AggFunc::JsonbAgg => Self::JsonbAgg {
        item_li: VecDeque::new(),
      },
      AggFunc::JsonbObjectAgg => Self::JsonbObjectAgg {
        pair_li: VecDeque::new(),
      },
    }
  }

  /// Whether one contribution can be withdrawn from the running state.
  ///
  /// A sliding window uses this to keep one aggregate instance per frame
  /// boundary; `min`/`max` need a monotonic deque instead.
  pub(crate) const fn is_removable(&self) -> bool {
    matches!(
      self,
      Self::Avg { .. }
        | Self::Count(_)
        | Self::Sum { .. }
        | Self::BoolAnd { .. }
        | Self::BoolOr { .. }
        | Self::StringAgg { .. }
        | Self::ArrayAgg { .. }
        | Self::JsonbAgg { .. }
        | Self::Var(_)
    )
  }

  pub(crate) fn feed(&mut self, value: Option<&OwnedDatum>) -> Result<()> {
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
          let number = to_f64(value)?;
          partial.sum += number;
          partial.sum_sq += number * number;
          partial.count = partial.count.saturating_add(1);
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
      Self::StringAgg { item_li, .. } => {
        if let Some(value) = non_null(value) {
          item_li.push_back(datum_text(value));
        }
      }
      Self::ArrayAgg { item_li } => {
        // `array_agg` keeps SQL `NULL` elements.
        if let Some(value) = value {
          item_li.push_back(value.clone());
        }
      }
      Self::JsonbAgg { item_li } => {
        // `jsonb_agg` renders SQL `NULL` as JSON `null`.
        if let Some(value) = value {
          item_li.push_back(value.clone());
        }
      }
      Self::JsonbObjectAgg { .. } => {}
    }
    Ok(())
  }

  /// Feeds one `(key, value)` pair into `jsonb_object_agg`.
  pub(crate) fn feed_pair(&mut self, key: String, value: OwnedDatum) {
    if let Self::JsonbObjectAgg { pair_li } = self {
      pair_li.push_back((key, value));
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
            let cur = dec.take().unwrap_or_else(|| BigDecimal::from(*int));
            *dec = Some(cur - numeric_of(value)?);
          } else if let Some(raw) = int_of(value) {
            // Mirroring `sum_feed`, an integer underflow switches the total
            // to the exact decimal domain instead of saturating.
            match int.checked_sub(raw) {
              Some(total) => *int = total,
              None => {
                *dec = Some(BigDecimal::from(*int) - BigDecimal::from(raw));
                *mode = SumMode::Numeric;
              }
            }
          } else {
            *dec = Some(BigDecimal::from(*int) - numeric_of(value)?);
            *mode = SumMode::Numeric;
          }
          *cnt = cnt.saturating_sub(1);
        }
      }
      Self::Var(partial) => {
        if let Some(value) = non_null(value) {
          let number = to_f64(value)?;
          partial.sum -= number;
          partial.sum_sq -= number * number;
          partial.count = partial.count.saturating_sub(1);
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
      Self::BitAnd(_) | Self::BitOr(_) => {}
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
      Self::Min(_) | Self::Max(_) => {}
    }
    Ok(())
  }

  /// Merges one pushed-down partial `avg` state.
  pub(crate) fn merge_avg(&mut self, other: PartialAvg) {
    if other.count == 0 {
      return;
    }
    if let Self::Avg {
      int,
      dec,
      float,
      mode,
      cnt,
    } = self
    {
      if *mode != SumMode::Float {
        *float = sum_f64(*int, dec.as_ref(), *float, *mode);
        *mode = SumMode::Float;
      }
      *float += other.sum;
      *cnt = cnt.saturating_add(other.count);
    }
  }

  /// Merges one pushed-down partial `var_pop`/`var_samp` state.
  pub(crate) fn merge_var(&mut self, other: PartialVar) {
    if let Self::Var(partial) = self {
      partial.merge(other);
    }
  }

  /// Finalizes an aggregate against its declared output type.
  ///
  /// `SUM` keeps an exact integer or decimal total and only narrows to the
  /// declared column type, so `int8` sums never lose precision through `f64`.
  pub(crate) fn finalize_typed(&self, func: AggFunc, ty: SqlType) -> Result<OwnedDatum> {
    if matches!(func, AggFunc::BitAnd | AggFunc::BitOr) {
      let value = match self {
        Self::BitAnd(value) | Self::BitOr(value) => *value,
        _ => None,
      };
      return Ok(value.map_or(OwnedDatum::Null, |value| bit_datum(value, ty)));
    }
    if func == AggFunc::Sum
      && let Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      } = self
    {
      if *cnt == 0 {
        return Ok(OwnedDatum::Null);
      }
      return Ok(match mode {
        SumMode::Float => match ty {
          SqlType::Float4 => OwnedDatum::Float4(*float as f32),
          _ => OwnedDatum::Float8(*float),
        },
        SumMode::Numeric => {
          let total = dec.as_ref();
          match ty {
            SqlType::Float4 => OwnedDatum::Float4(
              total
                .and_then(|d| d.to_string().parse().ok())
                .unwrap_or(0.0),
            ),
            SqlType::Float8 => OwnedDatum::Float8(
              total
                .and_then(|d| d.to_string().parse().ok())
                .unwrap_or(0.0),
            ),
            _ => OwnedDatum::Numeric(
              total.map_or_else(|| PgNumeric::from(0), |d| PgNumeric::finite(d.clone())),
            ),
          }
        }
        SumMode::Int => match ty {
          // PostgreSQL widens every integer `SUM` below `int8` to `int8`.
          SqlType::Int2
          | SqlType::Int4
          | SqlType::Int8
          | SqlType::Uint1
          | SqlType::Uint2
          | SqlType::Uint4 => OwnedDatum::Int8(
            i64::try_from(*int).map_err(|_| Error::Invalid("bigint out of range"))?,
          ),
          SqlType::Float4 => OwnedDatum::Float4(*int as f32),
          SqlType::Float8 => OwnedDatum::Float8(*int as f64),
          // `sum(int8)`, `sum(uint8)`, `sum(int128)` and `sum(uint128)`
          // return `numeric`, which holds the exact total.
          _ => OwnedDatum::Numeric(PgNumeric::from(*int)),
        },
      });
    }
    if func == AggFunc::ArrayAgg
      && ty == SqlType::AnyArray
      && let Self::ArrayAgg { item_li } = self
    {
      if item_li.is_empty() {
        return Ok(OwnedDatum::Null);
      }
      let slice: Vec<OwnedDatum> = item_li.iter().cloned().collect();
      let elem_ty = slice
        .iter()
        .find_map(OwnedDatum::sql_type)
        .unwrap_or(SqlType::Text);
      return Ok(OwnedDatum::Array(PgArray::from_owned_slice(
        elem_ty, &slice,
      )?));
    }
    if ty == SqlType::Numeric {
      match (func, self) {
        (
          AggFunc::Avg,
          Self::Avg {
            int,
            dec,
            float,
            mode,
            cnt,
          },
        ) => {
          if *cnt == 0 {
            return Ok(OwnedDatum::Null);
          }
          return Ok(match mode {
            SumMode::Int => {
              let den_i128 = i128::from(*cnt);
              if *int % den_i128 == 0 {
                let exact = BigDecimal::from(*int / den_i128).with_scale(16);
                OwnedDatum::Numeric(PgNumeric::finite(exact))
              } else {
                let num = PgNumeric::from(*int);
                let den = PgNumeric::from(den_i128);
                // PostgreSQL reports `avg(int)` with a scale of 16.
                let exact = num.div_ref(&den).map_or_else(
                  || {
                    let d = BigDecimal::from(*int) / BigDecimal::from(*cnt);
                    PgNumeric::finite(d.with_scale_round(16, RoundingMode::HalfUp))
                  },
                  |value| value.round(16),
                );
                OwnedDatum::Numeric(exact)
              }
            }
            SumMode::Numeric => {
              let total = dec.clone().unwrap_or_else(|| BigDecimal::from(*int));
              let avg = (total / BigDecimal::from(*cnt)).with_scale_round(16, RoundingMode::HalfUp);
              OwnedDatum::Numeric(PgNumeric::finite(avg))
            }
            SumMode::Float => numeric_from_f64(*float / (*cnt as f64)),
          });
        }
        (AggFunc::VarPop, Self::Var(partial)) => {
          return Ok(partial.var_pop().map_or(OwnedDatum::Null, numeric_from_f64));
        }
        (AggFunc::VarSamp, Self::Var(partial)) => {
          return Ok(
            partial
              .var_samp()
              .map_or(OwnedDatum::Null, numeric_from_f64),
          );
        }
        _ => {}
      }
    }
    self.finalize(func)
  }

  pub(crate) fn finalize(&self, func: AggFunc) -> Result<OwnedDatum> {
    Ok(match self {
      Self::Count(count) => OwnedDatum::Int8(i64::try_from(*count).unwrap_or(i64::MAX)),
      Self::Sum {
        int,
        dec,
        float,
        mode,
        cnt,
      } => {
        if *cnt == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Float8(sum_f64(*int, dec.as_ref(), *float, *mode))
        }
      }
      Self::Min(value) | Self::Max(value) => value.clone().unwrap_or(OwnedDatum::Null),
      Self::BoolAnd {
        true_cnt,
        false_cnt,
      } => {
        if true_cnt.saturating_add(*false_cnt) == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Bool(*false_cnt == 0)
        }
      }
      Self::BoolOr {
        true_cnt,
        false_cnt,
      } => {
        if true_cnt.saturating_add(*false_cnt) == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Bool(*true_cnt > 0)
        }
      }
      Self::BitAnd(value) | Self::BitOr(value) => value.map_or(OwnedDatum::Null, |value| {
        OwnedDatum::Int8(i64::try_from(value).unwrap_or(i64::MAX))
      }),
      Self::StringAgg { item_li, delim } => {
        if item_li.is_empty() {
          OwnedDatum::Null
        } else {
          let sep = delim.as_deref().unwrap_or(",");
          OwnedDatum::Text(
            item_li
              .iter()
              .enumerate()
              .fold(String::new(), |mut out, (index, item)| {
                if index != 0 {
                  out.push_str(sep);
                }
                out.push_str(item);
                out
              })
              .into(),
          )
        }
      }
      Self::ArrayAgg { item_li } => {
        if item_li.is_empty() {
          OwnedDatum::Null
        } else {
          OwnedDatum::Text(array_text(item_li).into())
        }
      }
      Self::Avg {
        int,
        dec,
        float,
        mode,
        cnt,
      } => {
        if *cnt == 0 {
          OwnedDatum::Null
        } else {
          OwnedDatum::Float8(sum_f64(*int, dec.as_ref(), *float, *mode) / (*cnt as f64))
        }
      }
      Self::Var(partial) => match func {
        AggFunc::VarPop => partial
          .var_pop()
          .map_or(OwnedDatum::Null, OwnedDatum::Float8),
        _ => partial
          .var_samp()
          .map_or(OwnedDatum::Null, OwnedDatum::Float8),
      },
      Self::JsonbAgg { item_li } => {
        if item_li.is_empty() {
          OwnedDatum::Null
        } else {
          let value_li: Vec<Datum<'_>> = item_li.iter().map(OwnedDatum::as_datum).collect();
          let doc = jsonb_build_array(&value_li)
            .map_err(|_| Error::Invalid("jsonb_agg could not build a JSON array"))?;
          OwnedDatum::Jsonb(doc.into_bytes())
        }
      }
      Self::JsonbObjectAgg { pair_li } => {
        if pair_li.is_empty() {
          OwnedDatum::Null
        } else {
          let value_li: Vec<(&str, Datum<'_>)> = pair_li
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_datum()))
            .collect();
          let doc = jsonb_build_object(&value_li)
            .map_err(|_| Error::Invalid("jsonb_object_agg could not build a JSON object"))?;
          OwnedDatum::Jsonb(doc.into_bytes())
        }
      }
    })
  }
}

fn non_null(value: Option<&OwnedDatum>) -> Option<&OwnedDatum> {
  value.filter(|value| !value.is_null())
}

/// Narrows a bitwise aggregate result back to the argument width.
fn bit_datum(value: i128, ty: SqlType) -> OwnedDatum {
  match ty {
    SqlType::Int1 => OwnedDatum::Int1(value as i8),
    SqlType::Int2 => OwnedDatum::Int2(value as i16),
    SqlType::Int4 => OwnedDatum::Int4(value as i32),
    SqlType::Int8 => OwnedDatum::Int8(value as i64),
    SqlType::Int128 => OwnedDatum::Int128(value),
    SqlType::Uint1 => OwnedDatum::Uint1(value as u8),
    SqlType::Uint2 => OwnedDatum::Uint2(value as u16),
    SqlType::Uint4 => OwnedDatum::Uint4(value as u32),
    SqlType::Uint8 => OwnedDatum::Uint8(value as u64),
    SqlType::Uint128 => OwnedDatum::Uint128(value as u128),
    _ => OwnedDatum::Int8(value as i64),
  }
}

fn numeric_from_f64(value: f64) -> OwnedDatum {
  if !value.is_finite() {
    return OwnedDatum::Float8(value);
  }
  let mut raw = value.to_string();
  if !raw.contains(['.', 'e', 'E']) {
    raw.push_str(".0");
  }
  raw
    .parse::<BigDecimal>()
    .map_or(OwnedDatum::Float8(value), |dec| {
      OwnedDatum::Numeric(PgNumeric::finite(dec))
    })
}

/// Width of the exact integer value carried by one datum.
fn int_of(value: &OwnedDatum) -> Option<i128> {
  Some(match value {
    OwnedDatum::Int1(value) => i128::from(*value),
    OwnedDatum::Int2(value) => i128::from(*value),
    OwnedDatum::Int4(value) => i128::from(*value),
    OwnedDatum::Int8(value) => i128::from(*value),
    OwnedDatum::Uint1(value) => i128::from(*value),
    OwnedDatum::Uint2(value) => i128::from(*value),
    OwnedDatum::Uint4(value) => i128::from(*value),
    OwnedDatum::Uint8(value) => i128::from(*value),
    OwnedDatum::Int128(value) => *value,
    OwnedDatum::Uint128(value) => i128::try_from(*value).ok()?,
    OwnedDatum::Oid(value) => i128::from(*value),
    _ => return None,
  })
}

/// Exact decimal value of one datum.
fn numeric_of(value: &OwnedDatum) -> Result<BigDecimal> {
  if let Some(raw) = int_of(value) {
    return Ok(BigDecimal::from(raw));
  }
  match value {
    OwnedDatum::Numeric(numeric) => numeric
      .to_big_decimal()
      .ok_or(Error::Invalid("numeric aggregate argument is not finite")),
    OwnedDatum::Float4(value) => value
      .to_string()
      .parse()
      .map_err(|_| Error::Invalid("aggregate argument is not numeric")),
    OwnedDatum::Float8(value) => value
      .to_string()
      .parse()
      .map_err(|_| Error::Invalid("aggregate argument is not numeric")),
    _ => Err(Error::Invalid("aggregate argument is not numeric")),
  }
}

fn sum_feed(
  int: &mut i128,
  dec: &mut Option<BigDecimal>,
  float: &mut f64,
  mode: &mut SumMode,
  value: &OwnedDatum,
) -> Result<()> {
  match value {
    OwnedDatum::Float4(raw) => {
      if *mode != SumMode::Float {
        *float = sum_f64(*int, dec.as_ref(), *float, *mode);
        *mode = SumMode::Float;
      }
      *float += f64::from(*raw);
    }
    OwnedDatum::Float8(raw) => {
      if *mode != SumMode::Float {
        *float = sum_f64(*int, dec.as_ref(), *float, *mode);
        *mode = SumMode::Float;
      }
      *float += *raw;
    }
    _ => {
      let Some(raw) = int_of(value) else {
        let exact = numeric_of(value)?;
        return match mode {
          SumMode::Float => {
            *float += exact.to_string().parse().unwrap_or(0.0);
            Ok(())
          }
          SumMode::Numeric => {
            if let Some(d) = dec.as_mut() {
              *d += exact;
            } else {
              *dec = Some(exact);
            }
            Ok(())
          }
          SumMode::Int => {
            *dec = Some(BigDecimal::from(*int) + exact);
            *mode = SumMode::Numeric;
            Ok(())
          }
        };
      };
      match mode {
        SumMode::Float => *float += raw as f64,
        SumMode::Numeric => {
          if let Some(d) = dec.as_mut() {
            *d += BigDecimal::from(raw);
          } else {
            *dec = Some(BigDecimal::from(raw));
          }
        }
        SumMode::Int => match int.checked_add(raw) {
          Some(total) => *int = total,
          None => {
            *dec = Some(BigDecimal::from(*int) + BigDecimal::from(raw));
            *mode = SumMode::Numeric;
          }
        },
      }
    }
  }
  Ok(())
}

fn sum_f64(int: i128, dec: Option<&BigDecimal>, float: f64, mode: SumMode) -> f64 {
  match mode {
    SumMode::Int => int as f64,
    SumMode::Numeric => dec.and_then(|d| d.to_string().parse().ok()).unwrap_or(0.0),
    SumMode::Float => float,
  }
}

/// Renders one `array_agg` result as a PostgreSQL array literal.
fn array_text(item_li: &VecDeque<OwnedDatum>) -> String {
  let mut out = String::from("{");
  for (index, value) in item_li.iter().enumerate() {
    if index != 0 {
      out.push(',');
    }
    match value {
      OwnedDatum::Null => out.push_str("NULL"),
      OwnedDatum::Text(text) => {
        out.push('"');
        for ch in text.chars() {
          if ch == '"' || ch == '\\' {
            out.push('\\');
          }
          out.push(ch);
        }
        out.push('"');
      }
      other => out.push_str(&datum_text(other)),
    }
  }
  out.push('}');
  out
}

#[derive(Debug, Clone, Default)]
enum DistinctKind {
  #[default]
  Empty,
  Int(HashSet<i64>),
  Text(HashSet<LocalHipStr<'static>>),
  General(HashSet<SmallVec<[u8; 32]>>),
}

/// Type-specialized distinct-value filter for aggregate inputs.
#[derive(Debug, Clone, Default)]
pub(crate) struct DistinctSet {
  has_null: bool,
  kind: DistinctKind,
}

impl DistinctSet {
  fn insert(&mut self, value: &OwnedDatum, key_buf: &mut SmallVec<[u8; 32]>) -> Result<bool> {
    if value.is_null() {
      if self.has_null {
        return Ok(false);
      }
      self.has_null = true;
      return Ok(true);
    }
    if matches!(self.kind, DistinctKind::Empty) {
      self.kind = if exact_i64(value).is_some() {
        DistinctKind::Int(HashSet::default())
      } else if matches!(value, OwnedDatum::Text(_)) {
        DistinctKind::Text(HashSet::default())
      } else {
        DistinctKind::General(HashSet::default())
      };
    }
    match &mut self.kind {
      DistinctKind::Int(set) => {
        if let Some(int_val) = exact_i64(value) {
          return Ok(set.insert(int_val));
        }
      }
      DistinctKind::Text(set) => {
        if let OwnedDatum::Text(text) = value {
          if set.contains(text.as_str()) {
            return Ok(false);
          }
          return Ok(set.insert(text.clone()));
        }
      }
      DistinctKind::General(set) => {
        encode_row_key_into_small(from_ref(value), &[0], key_buf)?;
        if set.contains(key_buf.as_slice()) {
          return Ok(false);
        }
        return Ok(set.insert(key_buf.clone()));
      }
      DistinctKind::Empty => {}
    }
    self.upgrade_to_general(key_buf)?;
    if let DistinctKind::General(set) = &mut self.kind {
      encode_row_key_into_small(from_ref(value), &[0], key_buf)?;
      if set.contains(key_buf.as_slice()) {
        return Ok(false);
      }
      return Ok(set.insert(key_buf.clone()));
    }
    Ok(false)
  }

  fn upgrade_to_general(&mut self, key_buf: &mut SmallVec<[u8; 32]>) -> Result<()> {
    let prev = take(&mut self.kind);
    let mut general = HashSet::default();
    match prev {
      DistinctKind::Int(set) => {
        general.reserve(set.len());
        for val in set {
          let datum = OwnedDatum::Int8(val);
          encode_row_key_into_small(from_ref(&datum), &[0], key_buf)?;
          general.insert(key_buf.clone());
        }
      }
      DistinctKind::Text(set) => {
        general.reserve(set.len());
        for text in set {
          let datum = OwnedDatum::Text(text);
          encode_row_key_into_small(from_ref(&datum), &[0], key_buf)?;
          general.insert(key_buf.clone());
        }
      }
      DistinctKind::General(set) => {
        self.kind = DistinctKind::General(set);
        return Ok(());
      }
      DistinctKind::Empty => {}
    }
    self.kind = DistinctKind::General(general);
    Ok(())
  }
}

#[inline]
fn exact_i64(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(v) => Some(i64::from(*v)),
    OwnedDatum::Int2(v) => Some(i64::from(*v)),
    OwnedDatum::Int4(v) => Some(i64::from(*v)),
    OwnedDatum::Int8(v) => Some(*v),
    _ => None,
  }
}

type CompositeKeyBuf = SmallVec<[u8; 32]>;
type CompositeGroupLi = Vec<(Vec<OwnedDatum>, GroupState)>;
type CompositeGroupState<'a> = (
  &'a mut HashMap<CompositeKeyBuf, usize>,
  &'a mut CompositeGroupLi,
);
type SeededChunkRows<'a> = (&'a mut CompositeGroupLi, &'a [DataRow]);

struct CompositeRowCtx<'a> {
  set: &'a [usize],
  key_buf: &'a mut CompositeKeyBuf,
  distinct_key_buf: &'a mut CompositeKeyBuf,
  has_bound: bool,
}

#[derive(Debug, Clone, Default)]
pub(crate) struct GroupState {
  state_li: Vec<AggState>,
  distinct_li: Vec<Option<DistinctSet>>,
}

pub(crate) fn new_group_state(agg_li: &[AggSpec]) -> GroupState {
  GroupState {
    state_li: agg_li.iter().map(|agg| AggState::new(agg.func)).collect(),
    distinct_li: agg_li
      .iter()
      .map(|agg| agg.distinct.then(DistinctSet::default))
      .collect(),
  }
}

pub(crate) fn finalize_group_agg(
  agg_li: &[AggSpec],
  agg_ty_li: &[SqlType],
  state: &GroupState,
  out: &mut Vec<OwnedDatum>,
) -> Result<()> {
  for (agg_index, agg) in agg_li.iter().enumerate() {
    let ty = agg_ty_li
      .get(agg_index)
      .copied()
      .unwrap_or(SqlType::Numeric);
    let value = state
      .state_li
      .get(agg_index)
      .map_or(Ok(OwnedDatum::Null), |slot| {
        slot.finalize_typed(agg.func, ty)
      })?;
    out.push(value);
  }
  Ok(())
}

/// Hash aggregation with grouping sets and exact `DISTINCT`.
pub struct AggregateExec {
  out_ty: Vec<SqlType>,
  input: Box<PhysExec>,
  group_col_li: Vec<usize>,
  grouping_set_li: Vec<Vec<usize>>,
  agg_li: Vec<AggSpec>,
  initialized: bool,
  output_li: Vec<DataRow>,
  cursor: usize,
}

impl AggregateExec {
  /// Creates the operator.
  pub fn new(
    input: Box<PhysExec>,
    group_col_li: Vec<usize>,
    grouping_set_li: Vec<Vec<usize>>,
    agg_li: Vec<AggSpec>,
    out_ty: Vec<SqlType>,
  ) -> Self {
    Self {
      out_ty,
      input,
      group_col_li,
      grouping_set_li,
      agg_li,
      initialized: false,
      output_li: Vec::new(),
      cursor: 0,
    }
  }

  async fn initialize<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<()> {
    let mut distinct_key_buf = SmallVec::<[u8; 32]>::new();
    let has_bound = any_bound_expr(&self.agg_li);
    let mut out = Vec::new();
    if self.grouping_set_li.len() <= 1 {
      let set = self
        .grouping_set_li
        .first()
        .cloned()
        .unwrap_or_else(|| self.group_col_li.clone());
      if set.is_empty() {
        let mut global = self.new_state();
        while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
          ctx.checkpoint().await?;
          for row in chunk.row_slice() {
            feed_group_row_opt(
              &self.agg_li,
              row,
              &mut global,
              &mut distinct_key_buf,
              has_bound,
            )?;
          }
        }
        out.push(self.build_group_output(&[], Vec::new(), &global)?);
      } else if set.len() == 1 {
        let group_slot = set[0];
        let key_ty = self
          .input
          .out_ty()
          .get(group_slot)
          .copied()
          .unwrap_or(SqlType::Unknown);
        let group_li = match key_ty {
          SqlType::Int1 | SqlType::Int2 | SqlType::Int4 | SqlType::Int8 => {
            self
              .collect_single_int_groups(ctx, group_slot, &mut distinct_key_buf, has_bound)
              .await?
          }
          SqlType::Text | SqlType::Varchar | SqlType::Char | SqlType::Bpchar | SqlType::Name => {
            self
              .collect_single_text_groups(ctx, group_slot, &mut distinct_key_buf, has_bound)
              .await?
          }
          _ => {
            self
              .collect_composite_groups(ctx, &set, &mut distinct_key_buf, has_bound)
              .await?
          }
        };
        out.reserve(group_li.len());
        for (group_value, state) in group_li {
          out.push(self.build_group_output(&set, group_value, &state)?);
        }
      } else {
        let group_li = self
          .collect_composite_groups(ctx, &set, &mut distinct_key_buf, has_bound)
          .await?;
        out.reserve(group_li.len());
        for (group_value, state) in group_li {
          out.push(self.build_group_output(&set, group_value, &state)?);
        }
      }
      self.output_li = out;
      self.initialized = true;
      return Ok(());
    }

    let row_li = collect_all_async(&mut self.input, ctx).await?;
    let set_li = self.grouping_set_li.clone();
    let mut key_buf = SmallVec::<[u8; 32]>::new();
    for set in &set_li {
      ctx.checkpoint().await?;
      let mut group_map: HashMap<SmallVec<[u8; 32]>, usize> = HashMap::default();
      let mut group_li: Vec<(Vec<OwnedDatum>, GroupState)> = Vec::new();
      for row in &row_li {
        encode_row_key_into_small(row, set, &mut key_buf)?;
        let index = match group_map.get(key_buf.as_slice()) {
          Some(&index) => index,
          None => {
            let index = group_li.len();
            group_map.insert(key_buf.clone(), index);
            group_li.push((group_value_li(row, set)?, self.new_state()));
            index
          }
        };
        if let Some((_, state)) = group_li.get_mut(index) {
          feed_group_row_opt(&self.agg_li, row, state, &mut distinct_key_buf, has_bound)?;
        }
      }
      if group_li.is_empty() && set.is_empty() {
        group_li.push((Vec::new(), self.new_state()));
      }
      for (group_value, state) in group_li {
        out.push(self.build_group_output(set, group_value, &state)?);
      }
    }
    self.output_li = out;
    self.initialized = true;
    Ok(())
  }

  async fn collect_single_int_groups<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    group_slot: usize,
    distinct_key_buf: &mut SmallVec<[u8; 32]>,
    has_bound: bool,
  ) -> Result<Vec<(Vec<OwnedDatum>, GroupState)>> {
    let mut int_map: HashMap<Option<i64>, usize> = HashMap::default();
    let mut group_li: Vec<(Vec<OwnedDatum>, GroupState)> = Vec::new();
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      let rows = chunk.row_slice();
      for (row_idx, row) in rows.iter().enumerate() {
        let datum = row.get(group_slot).unwrap_or(&OwnedDatum::Null);
        let key = if datum.is_null() {
          None
        } else if let Some(val) = exact_i64(datum) {
          Some(val)
        } else {
          return self
            .collect_composite_remaining_rows(
              ctx,
              &[group_slot],
              distinct_key_buf,
              has_bound,
              (&mut group_li, &rows[row_idx..]),
            )
            .await;
        };
        let index = match int_map.get(&key) {
          Some(&index) => index,
          None => {
            let index = group_li.len();
            int_map.insert(key, index);
            group_li.push((vec![datum.clone()], self.new_state()));
            index
          }
        };
        if let Some((_, state)) = group_li.get_mut(index) {
          feed_group_row_opt(&self.agg_li, row, state, distinct_key_buf, has_bound)?;
        }
      }
    }
    Ok(group_li)
  }

  async fn collect_single_text_groups<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    group_slot: usize,
    distinct_key_buf: &mut SmallVec<[u8; 32]>,
    has_bound: bool,
  ) -> Result<CompositeGroupLi> {
    let mut text_map: HashMap<LocalHipStr<'static>, usize> = HashMap::default();
    let mut null_idx: Option<usize> = None;
    let mut group_li: CompositeGroupLi = Vec::new();
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      let rows = chunk.row_slice();
      for (row_idx, row) in rows.iter().enumerate() {
        let datum = row.get(group_slot).unwrap_or(&OwnedDatum::Null);
        let index = match datum {
          OwnedDatum::Null => match null_idx {
            Some(idx) => idx,
            None => {
              let idx = group_li.len();
              null_idx = Some(idx);
              group_li.push((vec![OwnedDatum::Null], self.new_state()));
              idx
            }
          },
          OwnedDatum::Text(text) => match text_map.get(text.as_str()) {
            Some(&idx) => idx,
            None => {
              let idx = group_li.len();
              text_map.insert(text.clone(), idx);
              group_li.push((vec![datum.clone()], self.new_state()));
              idx
            }
          },
          _ => {
            return self
              .collect_composite_remaining_rows(
                ctx,
                &[group_slot],
                distinct_key_buf,
                has_bound,
                (&mut group_li, &rows[row_idx..]),
              )
              .await;
          }
        };
        if let Some((_, state)) = group_li.get_mut(index) {
          feed_group_row_opt(&self.agg_li, row, state, distinct_key_buf, has_bound)?;
        }
      }
    }
    Ok(group_li)
  }

  async fn collect_composite_remaining_rows<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    set: &[usize],
    distinct_key_buf: &mut CompositeKeyBuf,
    has_bound: bool,
    seeded: SeededChunkRows<'_>,
  ) -> Result<CompositeGroupLi> {
    let (existing, remaining_rows) = seeded;
    let mut group_map: HashMap<CompositeKeyBuf, usize> =
      HashMap::with_capacity(existing.len().saturating_add(16));
    let mut group_li: CompositeGroupLi = take(existing);
    let mut key_buf = CompositeKeyBuf::new();
    for (idx, (vals, _)) in group_li.iter().enumerate() {
      encode_row_key_into_small(vals, &[0], &mut key_buf)?;
      group_map.insert(key_buf.clone(), idx);
    }
    let mut row_ctx = CompositeRowCtx {
      set,
      key_buf: &mut key_buf,
      distinct_key_buf,
      has_bound,
    };
    for row in remaining_rows {
      self.insert_composite_row(row, (&mut group_map, &mut group_li), &mut row_ctx)?;
    }
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.row_slice() {
        self.insert_composite_row(row, (&mut group_map, &mut group_li), &mut row_ctx)?;
      }
    }
    Ok(group_li)
  }

  async fn collect_composite_groups<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
    set: &[usize],
    distinct_key_buf: &mut CompositeKeyBuf,
    has_bound: bool,
  ) -> Result<CompositeGroupLi> {
    let mut group_map: HashMap<CompositeKeyBuf, usize> = HashMap::default();
    let mut group_li: CompositeGroupLi = Vec::new();
    let mut key_buf = CompositeKeyBuf::with_capacity(set.len().saturating_mul(16));
    let mut row_ctx = CompositeRowCtx {
      set,
      key_buf: &mut key_buf,
      distinct_key_buf,
      has_bound,
    };
    while let Some(chunk) = next_boxed(&mut self.input, ctx).await? {
      ctx.checkpoint().await?;
      for row in chunk.row_slice() {
        self.insert_composite_row(row, (&mut group_map, &mut group_li), &mut row_ctx)?;
      }
    }
    Ok(group_li)
  }

  fn insert_composite_row(
    &self,
    row: &[OwnedDatum],
    groups: CompositeGroupState<'_>,
    row_ctx: &mut CompositeRowCtx<'_>,
  ) -> Result<()> {
    let (group_map, group_li) = groups;
    encode_row_key_into_small(row, row_ctx.set, row_ctx.key_buf)?;
    let index = match group_map.get(row_ctx.key_buf.as_slice()) {
      Some(&index) => index,
      None => {
        let index = group_li.len();
        group_map.insert(row_ctx.key_buf.clone(), index);
        group_li.push((group_value_li(row, row_ctx.set)?, self.new_state()));
        index
      }
    };
    if let Some((_, state)) = group_li.get_mut(index) {
      feed_group_row_opt(
        &self.agg_li,
        row,
        state,
        row_ctx.distinct_key_buf,
        row_ctx.has_bound,
      )?;
    }
    Ok(())
  }

  fn build_group_output(
    &self,
    set: &[usize],
    group_value: Vec<OwnedDatum>,
    state: &GroupState,
  ) -> Result<DataRow> {
    let mut row = Vec::with_capacity(self.out_ty.len());
    for col in &self.group_col_li {
      if set.contains(col) {
        let position = set.iter().position(|item| item == col).unwrap_or(0);
        row.push(
          group_value
            .get(position)
            .cloned()
            .unwrap_or(OwnedDatum::Null),
        );
      } else {
        row.push(OwnedDatum::Null);
      }
    }
    let agg_ty_slice = self.out_ty.get(self.group_col_li.len()..).unwrap_or(&[]);
    finalize_group_agg(&self.agg_li, agg_ty_slice, state, &mut row)?;
    Ok(row)
  }

  fn new_state(&self) -> GroupState {
    new_group_state(&self.agg_li)
  }

  pub(crate) async fn next_chunk<D: SqlDialect, P: SysViewHostSpi>(
    &mut self,
    ctx: &mut ExecContext<D, P>,
  ) -> Result<Option<DataChunk>> {
    if !self.initialized {
      self.initialize(ctx).await?;
    }
    ctx.checkpoint().await?;
    if self.cursor >= self.output_li.len() {
      return Ok(None);
    }
    let end = (self.cursor + DEFAULT_CHUNK_ROW_CNT).min(self.output_li.len());
    let mut row_li = Vec::with_capacity(end - self.cursor);
    for row in &mut self.output_li[self.cursor..end] {
      row_li.push(take(row));
    }
    self.cursor = end;
    Ok(Some(DataChunk::from_row_li(self.out_ty.clone(), row_li)?))
  }
}

fn any_bound_expr(agg_li: &[AggSpec]) -> bool {
  agg_li.iter().any(|agg| {
    matches!(agg.arg, Some(ScalarExpr::Bound { .. }))
      || matches!(agg.delim, Some(ScalarExpr::Bound { .. }))
      || matches!(agg.filter, Some(Predicate::Bound(_)))
  })
}

pub(crate) fn feed_group_row(
  agg_li: &[AggSpec],
  row: &[OwnedDatum],
  state: &mut GroupState,
  distinct_key_buf: &mut SmallVec<[u8; 32]>,
) -> Result<()> {
  feed_group_row_opt(agg_li, row, state, distinct_key_buf, any_bound_expr(agg_li))
}

fn feed_group_row_opt(
  agg_li: &[AggSpec],
  row: &[OwnedDatum],
  state: &mut GroupState,
  distinct_key_buf: &mut SmallVec<[u8; 32]>,
  has_bound: bool,
) -> Result<()> {
  let shared_cols: SmallVec<[Datum<'_>; 32]> = if has_bound {
    row.iter().map(OwnedDatum::as_datum).collect()
  } else {
    SmallVec::new()
  };
  let col_slice = shared_cols.as_slice();
  for (agg_index, agg) in agg_li.iter().enumerate() {
    if let Some(filter) = &agg.filter {
      let pass = if has_bound {
        filter.holds_with_cols(row, col_slice)?
      } else {
        filter.holds(row)?
      };
      if !pass {
        continue;
      }
    }
    if let Some(partial) = agg.partial {
      feed_partial(state, agg_index, agg.func, row, partial)?;
      continue;
    }
    let value = match &agg.arg {
      Some(expr) => Some(if has_bound {
        expr.eval_with_cols(row, col_slice)?
      } else {
        expr.eval(row)?
      }),
      None => None,
    };
    if let Some(distinct) = state
      .distinct_li
      .get_mut(agg_index)
      .and_then(Option::as_mut)
    {
      let Some(value) = &value else {
        continue;
      };
      if !distinct.insert(value, distinct_key_buf)? {
        continue;
      }
    }
    if let Some(slot) = state.state_li.get_mut(agg_index) {
      if agg.func == AggFunc::StringAgg
        && let Some(delim_expr) = &agg.delim
      {
        let delim_val = if has_bound {
          delim_expr.eval_with_cols(row, col_slice)?
        } else {
          delim_expr.eval(row)?
        };
        if delim_val.is_null() {
          continue;
        }
        if let AggState::StringAgg { delim, .. } = slot
          && delim.is_none()
        {
          *delim = Some(datum_text(&delim_val));
        }
      }
      if agg.func == AggFunc::JsonbObjectAgg
        && let Some(value_expr) = &agg.delim
      {
        let pair_value = if has_bound {
          value_expr.eval_with_cols(row, col_slice)?
        } else {
          value_expr.eval(row)?
        };
        let Some(key) = value.as_ref().filter(|key| !key.is_null()) else {
          continue;
        };
        slot.feed_pair(datum_text(key), pair_value);
        continue;
      }
      slot.feed(value.as_ref())?;
    }
  }
  Ok(())
}

impl ExecutorMeta for AggregateExec {
  fn name(&self) -> &'static str {
    "Aggregate"
  }
  fn out_ty(&self) -> &[SqlType] {
    &self.out_ty
  }
}

/// Folds one `(count, sum[, variance])` row into the local merge state.
fn feed_partial(
  state: &mut GroupState,
  agg_index: usize,
  func: AggFunc,
  row: &[OwnedDatum],
  partial: PartialStateCol,
) -> Result<()> {
  let count = row.get(partial.count).and_then(as_u64).unwrap_or_default();
  let sum = row.get(partial.sum).map_or(0.0, |value| {
    if value.is_null() {
      0.0
    } else {
      to_f64(value).unwrap_or(0.0)
    }
  });
  let Some(slot) = state.state_li.get_mut(agg_index) else {
    return Ok(());
  };
  match func {
    AggFunc::Avg => slot.merge_avg(PartialAvg { count, sum }),
    AggFunc::VarPop | AggFunc::VarSamp => {
      let Some(variance_col) = partial.variance else {
        return Err(Error::Invalid(
          "partial variance state requires a variance column",
        ));
      };
      let variance = row.get(variance_col).map_or(0.0, |value| {
        if value.is_null() {
          0.0
        } else {
          to_f64(value).unwrap_or(0.0)
        }
      });
      slot.merge_var(PartialVar::from_variance(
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

fn group_value_li(row: &[OwnedDatum], set: &[usize]) -> Result<Vec<OwnedDatum>> {
  let mut out = Vec::with_capacity(set.len());
  for col in set {
    out.push(row.get(*col).cloned().unwrap_or(OwnedDatum::Null));
  }
  Ok(out)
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
    OwnedDatum::Float4(value) => f64::from(*value),
    OwnedDatum::Float8(value) => *value,
    OwnedDatum::Numeric(value) => value
      .to_f64_lossy()
      .filter(|f| f.is_finite())
      .unwrap_or(0.0),
    _ => return Err(Error::Invalid("aggregate argument is not numeric")),
  })
}

/// Grouping sets of `ROLLUP(a, b, c)`, from all columns to the empty set.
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
