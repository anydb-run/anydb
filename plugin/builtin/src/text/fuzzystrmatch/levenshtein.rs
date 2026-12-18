//! PostgreSQL `levenshtein` family with Ukkonen banded pruning.
//!
//! All DP arithmetic runs in `i64`; results are narrowed to `int4` with an
//! explicit `numeric_value_out_of_range` error. Inputs are bounded to 255
//! characters and both the ASCII byte fast path and the `char` slow path use
//! stack buffers, so a call allocates nothing.

use core::mem::swap;

use anydb_base::{OwnedDatum, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_NUMERIC_OUT_OF_RANGE};
use anydb_plugin_spi::{PluginHost, Result, arity_err, datum_i32, datum_str, plugin_err};

/// PostgreSQL's hard input limit for the Levenshtein family.
const MAX_STRLEN: usize = 255;
/// Stack capacity for one DP row (maximum length plus the zero column).
const STACK_LEN: usize = MAX_STRLEN + 1;
/// Sentinel for cells outside the Ukkonen band.
const BAND_INF: i64 = i64::MAX / 4;

fn check_len(left: &str, right: &str) -> Result<()> {
  if left.chars().count() > MAX_STRLEN || right.chars().count() > MAX_STRLEN {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("levenshtein argument exceeds maximum length of {MAX_STRLEN} characters"),
    ));
  }
  Ok(())
}

#[derive(Clone, Copy)]
struct Cost {
  ins: i64,
  del: i64,
  sub: i64,
}

fn check_cost(ins: i32, del: i32, sub: i32) -> Result<Cost> {
  if ins < 0 || del < 0 || sub < 0 {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "levenshtein costs cannot be negative",
    ));
  }
  Ok(Cost {
    ins: i64::from(ins),
    del: i64::from(del),
    sub: i64::from(sub),
  })
}

fn to_char_buf(input: &str, out: &mut [char; STACK_LEN]) -> usize {
  let mut len = 0;
  for (slot, ch) in out.iter_mut().zip(input.chars()) {
    *slot = ch;
    len += 1;
  }
  len
}

/// Full-row DP for unbounded distances.
fn distance_full<T: PartialEq>(left: &[T], right: &[T], cost: Cost) -> i64 {
  let mut prev = [0_i64; STACK_LEN];
  let mut curr = [0_i64; STACK_LEN];
  for (idx, slot) in prev.iter_mut().enumerate().take(right.len() + 1) {
    *slot = idx as i64 * cost.ins;
  }
  for (row, left_item) in left.iter().enumerate() {
    curr[0] = (row as i64 + 1) * cost.del;
    for (col, right_item) in right.iter().enumerate() {
      let substitution = if left_item == right_item { 0 } else { cost.sub };
      let replace = prev[col] + substitution;
      let delete = prev[col + 1] + cost.del;
      let insert = curr[col] + cost.ins;
      curr[col + 1] = replace.min(delete).min(insert);
    }
    swap(&mut prev, &mut curr);
  }
  prev[right.len()]
}

/// Ukkonen banded DP; only cells within `band` edits of the diagonal survive.
fn distance_banded<T: PartialEq>(
  left: &[T],
  right: &[T],
  cost: Cost,
  max_d: i64,
  band: usize,
) -> i64 {
  if (left.len() as i64 - right.len() as i64).abs() > band as i64 {
    return max_d + 1;
  }
  let mut prev = [BAND_INF; STACK_LEN];
  let mut curr = [BAND_INF; STACK_LEN];
  let first_max = band.min(right.len());
  prev[0] = 0;
  for (idx, slot) in prev.iter_mut().enumerate().take(first_max + 1).skip(1) {
    *slot = idx as i64 * cost.ins;
  }
  for (row, left_item) in left.iter().enumerate() {
    let row_no = row + 1;
    let low = row_no.saturating_sub(band).max(1);
    let high = (row_no + band).min(right.len());
    curr[0] = if row_no <= band {
      row_no as i64 * cost.del
    } else {
      BAND_INF
    };
    if low > 1 {
      curr[low - 1] = BAND_INF;
    }
    if high < right.len() {
      curr[high + 1] = BAND_INF;
    }
    for col in low..=high {
      let substitution = if left_item == &right[col - 1] {
        0
      } else {
        cost.sub
      };
      let replace = prev[col - 1].saturating_add(substitution).min(BAND_INF);
      let delete = prev[col].saturating_add(cost.del).min(BAND_INF);
      let insert = curr[col - 1].saturating_add(cost.ins).min(BAND_INF);
      let value = replace.min(delete).min(insert);
      curr[col] = if value > max_d { BAND_INF } else { value };
    }
    swap(&mut prev, &mut curr);
  }
  if prev[right.len()] > max_d {
    max_d + 1
  } else {
    prev[right.len()]
  }
}

fn distance(left: &str, right: &str, cost: Cost, max_d: Option<i64>) -> i64 {
  if let Some(limit) = max_d {
    let min_cost = [cost.ins, cost.del, cost.sub]
      .into_iter()
      .filter(|cost| *cost > 0)
      .min()
      .unwrap_or(0);
    let band = if min_cost == 0 {
      left.chars().count() + right.chars().count()
    } else {
      usize::try_from(limit / min_cost)
        .unwrap_or(usize::MAX)
        .min(MAX_STRLEN * 2)
    };
    if left.is_ascii() && right.is_ascii() {
      distance_banded(left.as_bytes(), right.as_bytes(), cost, limit, band)
    } else {
      let mut left_buf = ['\0'; STACK_LEN];
      let mut right_buf = ['\0'; STACK_LEN];
      let left_len = to_char_buf(left, &mut left_buf);
      let right_len = to_char_buf(right, &mut right_buf);
      distance_banded(
        &left_buf[..left_len],
        &right_buf[..right_len],
        cost,
        limit,
        band,
      )
    }
  } else if left.is_ascii() && right.is_ascii() {
    distance_full(left.as_bytes(), right.as_bytes(), cost)
  } else {
    let mut left_buf = ['\0'; STACK_LEN];
    let mut right_buf = ['\0'; STACK_LEN];
    let left_len = to_char_buf(left, &mut left_buf);
    let right_len = to_char_buf(right, &mut right_buf);
    distance_full(&left_buf[..left_len], &right_buf[..right_len], cost)
  }
}

fn narrow_distance(value: i64) -> Result<OwnedDatum> {
  let distance = i32::try_from(value).map_err(|_| {
    plugin_err(
      SQLSTATE_NUMERIC_OUT_OF_RANGE,
      "levenshtein distance out of range",
    )
  })?;
  Ok(OwnedDatum::Int4(distance))
}

pub fn fn_levenshtein(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("levenshtein", arg_li.len()));
  };
  let left = datum_str(left)?;
  let right = datum_str(right)?;
  check_len(left, right)?;
  narrow_distance(distance(
    left,
    right,
    Cost {
      ins: 1,
      del: 1,
      sub: 1,
    },
    None,
  ))
}

pub fn fn_levenshtein_cost(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  let [left, right, ins, del, sub] = arg_li else {
    return Err(arity_err("levenshtein", arg_li.len()));
  };
  let left = datum_str(left)?;
  let right = datum_str(right)?;
  check_len(left, right)?;
  let cost = check_cost(datum_i32(ins)?, datum_i32(del)?, datum_i32(sub)?)?;
  narrow_distance(distance(left, right, cost, None))
}

pub fn fn_levenshtein_less_equal(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  let [left, right, max_d] = arg_li else {
    return Err(arity_err("levenshtein_less_equal", arg_li.len()));
  };
  let left = datum_str(left)?;
  let right = datum_str(right)?;
  check_len(left, right)?;
  let max_d = datum_i32(max_d)?;
  let limit = (max_d >= 0).then_some(i64::from(max_d));
  narrow_distance(distance(
    left,
    right,
    Cost {
      ins: 1,
      del: 1,
      sub: 1,
    },
    limit,
  ))
}

pub fn fn_levenshtein_less_equal_cost(
  arg_li: &[OwnedDatum],
  _host: &mut dyn PluginHost,
) -> Result<OwnedDatum> {
  let [left, right, ins, del, sub, max_d] = arg_li else {
    return Err(arity_err("levenshtein_less_equal", arg_li.len()));
  };
  let left = datum_str(left)?;
  let right = datum_str(right)?;
  check_len(left, right)?;
  let cost = check_cost(datum_i32(ins)?, datum_i32(del)?, datum_i32(sub)?)?;
  let max_d = datum_i32(max_d)?;
  let limit = (max_d >= 0).then_some(i64::from(max_d));
  let value = distance(left, right, cost, limit);
  if max_d >= 0 {
    let capped = value.min(i64::from(max_d) + 1);
    narrow_distance(capped)
  } else {
    narrow_distance(value)
  }
}
