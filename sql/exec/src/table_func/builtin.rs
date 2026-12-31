//! Builtin set-returning value generators and the incremental row source.

use anydb_base::OwnedDatum;

use crate::{
  checkpoint::checkpoint_tick,
  error::{Error, Result},
};

/// Upper bound on rows produced by `generate_series`.
const SERIES_LIMIT: usize = 1_000_000;

/// Incremental row source of one builtin table-function result.
///
/// The `Series` variants produce one value per pull, so metering rejects an
/// oversized series while it is still growing instead of after its whole lane
/// existed. The lane-based functions keep their materialized lanes, which the
/// argument datum bounds, and stream one row per pull out of them.
pub(super) enum FuncRowSrc {
  /// Materialized lanes drained row by row.
  Lane {
    /// One value list per output column.
    col_li: Vec<Vec<OwnedDatum>>,
    /// Next row to read.
    row_idx: usize,
    /// Total row count, the longest lane length.
    row_cnt: usize,
  },
  /// Integer `generate_series` values produced on demand.
  SeriesInt {
    next: i64,
    stop: i64,
    step: i64,
    /// Values already produced.
    emitted: usize,
    /// Whether the integer arithmetic left the series domain.
    done: bool,
  },
  /// Float `generate_series` values produced on demand.
  SeriesFloat {
    next: f64,
    stop: f64,
    step: f64,
    /// Values already produced.
    emitted: usize,
    /// Whether the float arithmetic left the finite domain.
    done: bool,
  },
}

impl FuncRowSrc {
  /// Wraps materialized lanes, bounded by the longest lane.
  pub(super) fn lane(col_li: Vec<Vec<OwnedDatum>>) -> Self {
    let row_cnt = col_li.iter().map(Vec::len).max().unwrap_or(0);
    Self::Lane {
      col_li,
      row_idx: 0,
      row_cnt,
    }
  }

  /// Produces the next base row, or `None` once the function is drained.
  pub(super) fn next_row(&mut self) -> Option<Vec<OwnedDatum>> {
    match self {
      Self::Lane {
        col_li,
        row_idx,
        row_cnt,
      } => {
        if row_idx >= row_cnt {
          return None;
        }
        let row = col_li
          .iter()
          .map(|col| col.get(*row_idx).cloned().unwrap_or(OwnedDatum::Null))
          .collect();
        *row_idx = row_idx.saturating_add(1);
        Some(row)
      }
      Self::SeriesInt {
        next,
        stop,
        step,
        emitted,
        done,
      } => {
        if *done
          || *emitted >= SERIES_LIMIT
          || !((*step > 0 && *next <= *stop) || (*step < 0 && *next >= *stop))
        {
          return None;
        }
        let value = *next;
        *emitted = emitted.saturating_add(1);
        match value.checked_add(*step) {
          Some(value) => *next = value,
          None => *done = true,
        }
        Some(vec![OwnedDatum::Int8(value)])
      }
      Self::SeriesFloat {
        next,
        stop,
        step,
        emitted,
        done,
      } => {
        if *done
          || *emitted >= SERIES_LIMIT
          || !((*step > 0.0 && *next <= *stop) || (*step < 0.0 && *next >= *stop))
        {
          return None;
        }
        let value = *next;
        *emitted = emitted.saturating_add(1);
        let value_next = value + *step;
        if value_next.is_finite() {
          *next = value_next;
        } else {
          *done = true;
        }
        Some(vec![OwnedDatum::Float8(value)])
      }
    }
  }

  /// Column count of one base row before ordinality and padding.
  pub(super) fn base_col_cnt(&self) -> usize {
    match self {
      Self::Lane { col_li, .. } => col_li.len(),
      Self::SeriesInt { .. } | Self::SeriesFloat { .. } => 1,
    }
  }
}

/// Builds the on-demand `generate_series` source.
///
/// Any `NULL` argument yields an empty series, the series runs in the float
/// domain when any argument is a float or decimal, and a zero step is a query
/// error before the first value exists.
pub(super) fn series_row_src(arg_li: &[OwnedDatum]) -> Result<FuncRowSrc> {
  if arg_li.is_empty() || arg_li.iter().any(OwnedDatum::is_null) {
    return Ok(FuncRowSrc::lane(Vec::new()));
  }
  if arg_li.iter().any(series_is_float) {
    let start = series_f64_bound(arg_li.first())?;
    let stop = series_f64_bound(arg_li.get(1))?;
    let step = arg_li
      .get(2)
      .map_or(Ok(1.0), |value| series_f64_bound(Some(value)))?;
    if step == 0.0 {
      return Err(Error::Invalid("step size cannot equal zero"));
    }
    return Ok(FuncRowSrc::SeriesFloat {
      next: start,
      stop,
      step,
      emitted: 0,
      done: false,
    });
  }
  let start = series_int_bound(arg_li.first())?;
  let stop = series_int_bound(arg_li.get(1))?;
  let step = arg_li
    .get(2)
    .map_or(Ok(1), |value| series_int_bound(Some(value)))?;
  if step == 0 {
    return Err(Error::Invalid("step size cannot equal zero"));
  }
  Ok(FuncRowSrc::SeriesInt {
    next: start,
    stop,
    step,
    emitted: 0,
    done: false,
  })
}

/// Evaluates `generate_series(start, stop [, step])`.
///
/// Any `NULL` argument yields an empty series. The series runs in the float
/// domain when any argument is a float or decimal, and integer arithmetic
/// stops at the type boundary instead of saturating into repeated boundary
/// rows. The values come from the same on-demand `FuncRowSrc` the executor
/// drains, so this bulk form and the streamed form never diverge.
pub fn generate_series(arg_li: &[OwnedDatum]) -> Result<Vec<OwnedDatum>> {
  generate_series_tick(arg_li, &mut |step| checkpoint_tick(step))
}

/// Evaluates `generate_series` while polling `tick` on bounded steps.
pub fn generate_series_tick(
  arg_li: &[OwnedDatum],
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<OwnedDatum>> {
  let mut src = series_row_src(arg_li)?;
  let mut out = Vec::new();
  let mut row_idx = 0usize;
  while let Some(row) = src.next_row() {
    tick(row_idx)?;
    out.extend(row);
    row_idx = row_idx.saturating_add(1);
  }
  Ok(out)
}

/// Whether one datum routes the series into the float domain.
fn series_is_float(value: &OwnedDatum) -> bool {
  matches!(
    value,
    OwnedDatum::Float4(_) | OwnedDatum::Float8(_) | OwnedDatum::Numeric(_)
  )
}

/// Integer bound of one `generate_series` argument.
///
/// A missing trailing argument keeps its default, and a non-integer value is
/// a query error instead of a silent zero.
fn series_int_bound(arg: Option<&OwnedDatum>) -> Result<i64> {
  let Some(value) = arg else {
    return Ok(0);
  };
  series_int_of(value).ok_or_else(|| Error::Invalid("generate_series argument is not an integer"))
}

/// Exact integer of one integer datum, or `None` for every other shape.
///
/// An unsigned value beyond `i64::MAX` yields `None` instead of truncating.
fn series_int_of(value: &OwnedDatum) -> Option<i64> {
  match value {
    OwnedDatum::Int1(value) => Some(i64::from(*value)),
    OwnedDatum::Int2(value) => Some(i64::from(*value)),
    OwnedDatum::Int4(value) => Some(i64::from(*value)),
    OwnedDatum::Int8(value) => Some(*value),
    OwnedDatum::Uint1(value) => Some(i64::from(*value)),
    OwnedDatum::Uint2(value) => Some(i64::from(*value)),
    OwnedDatum::Uint4(value) => Some(i64::from(*value)),
    OwnedDatum::Uint8(value) => i64::try_from(*value).ok(),
    _ => None,
  }
}

/// Float bound of one series argument; integers widen into the float
/// series, and non-numbers are query errors.
fn series_f64_bound(arg: Option<&OwnedDatum>) -> Result<f64> {
  let Some(value) = arg else {
    return Ok(0.0);
  };
  if let Some(int_val) = series_int_of(value) {
    return Ok(int_val as f64);
  }
  match value {
    OwnedDatum::Float4(value) => Ok(f64::from(*value)),
    OwnedDatum::Float8(value) => Ok(*value),
    OwnedDatum::Numeric(decimal) => decimal
      .to_f64_lossy()
      .ok_or_else(|| Error::Invalid("generate_series numeric argument exceeds the float range")),
    _ => Err(Error::Invalid("generate_series argument is not numeric")),
  }
}

/// Evaluates `generate_subscripts(array, dimension)` over one array.
///
/// A `NULL` array or `NULL` dimension yields an empty set, and the dimension
/// stays an exact integer instead of folding `NULL` into a bound.
pub fn generate_subscripts(arg_li: &[OwnedDatum]) -> Result<Vec<OwnedDatum>> {
  generate_subscripts_tick(arg_li, &mut |step| checkpoint_tick(step))
}

/// Evaluates `generate_subscripts` while polling `tick` on bounded steps.
pub fn generate_subscripts_tick(
  arg_li: &[OwnedDatum],
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<OwnedDatum>> {
  let dimension = match arg_li.get(1) {
    None => 1,
    Some(OwnedDatum::Null) => return Ok(Vec::new()),
    // A non-integer or out-of-range dimension reads as zero, which the axis
    // check below rejects into an empty set.
    Some(value) => series_int_of(value).unwrap_or(0),
  };
  let Some(value) = arg_li.first() else {
    return Ok(Vec::new());
  };
  let (len, base) = match value {
    OwnedDatum::Null => return Ok(Vec::new()),
    OwnedDatum::Array(array) => {
      let view = array.as_ref();
      if dimension < 1 || dimension > view.ndim() as i64 {
        return Ok(Vec::new());
      }
      let axis = (dimension - 1) as usize;
      (
        view.dim_len(axis).unwrap_or(0) as usize,
        i64::from(view.lbound(axis).unwrap_or(1)),
      )
    }
    _ => {
      if dimension != 1 {
        return Ok(Vec::new());
      }
      (1, 1)
    }
  };
  let mut out = Vec::with_capacity(len);
  for offset in 0..len {
    tick(offset)?;
    let value = i64::try_from(offset)
      .ok()
      .and_then(|offset| base.checked_add(offset))
      .and_then(|index| i32::try_from(index).ok())
      .map(OwnedDatum::Int4)
      .ok_or(Error::Invalid("generate_subscripts result exceeds int4"))?;
    out.push(value);
  }
  Ok(out)
}

/// Reads one integer argument as `i64`.
pub fn datum_i64(value: &OwnedDatum) -> i64 {
  series_int_of(value).unwrap_or(0)
}

/// Expands one `unnest` argument into its elements.
///
/// The element list follows the argument's real shape: an array datum spreads
/// its elements, `NULL` spreads nothing, and every scalar spreads itself once.
/// A text value is a scalar even when it wears array braces, because the
/// function never guesses an array out of a non-array argument.
pub fn datum_element_li(value: &OwnedDatum) -> Result<Vec<OwnedDatum>> {
  datum_element_li_tick(value, &mut |step| checkpoint_tick(step))
}

/// Expands one `unnest` argument while polling `tick` on bounded steps.
pub fn datum_element_li_tick(
  value: &OwnedDatum,
  tick: &mut impl FnMut(usize) -> Result<()>,
) -> Result<Vec<OwnedDatum>> {
  if let OwnedDatum::Array(arr) = value {
    let aref = arr.as_ref();
    let mut out = Vec::with_capacity(aref.len());
    for idx in 0..aref.len() {
      tick(idx)?;
      out.push(aref.get_owned(idx).unwrap_or(OwnedDatum::Null));
    }
    return Ok(out);
  }
  if value.is_null() {
    Ok(Vec::new())
  } else {
    Ok(vec![value.clone()])
  }
}
