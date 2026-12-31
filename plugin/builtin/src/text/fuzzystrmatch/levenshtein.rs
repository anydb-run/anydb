//! PostgreSQL `levenshtein` family mirroring `varstr_levenshtein`.
//!
//! Non-negative costs and bounds delegate to the shared `myers_dist` kernel,
//! which matches upstream Myers and Ukkonen banded semantics without building
//! a full character matrix. Negative costs keep the signed two-row
//! Wagner-Fischer fallback so signed arithmetic stays unchanged. Lengths are
//! measured in characters, empty inputs bypass the length limit, and a
//! negative `max_d` requests the exact distance like upstream.
//! `levenshtein_less_equal` clamps any exact distance beyond a non-negative
//! `max_d` to `max_d + 1`.

use std::mem::swap;

use anydb_plugin_core::{
  SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_NUMERIC_OUT_OF_RANGE, args, i32 as arg_i32,
  plugin_err, text,
};
use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use myers_dist::{Cost as KernelCost, try_distance_str, try_distance_str_less_equal};

/// PostgreSQL's hard input limit for the Levenshtein family, in characters.
const MAX_STRLEN: usize = 255;

/// Insertion, deletion and substitution penalties widened to `int64`.
#[derive(Clone, Copy)]
struct Cost {
  ins: i64,
  del: i64,
  sub: i64,
}

impl Cost {
  /// Unit costs of the two-argument `levenshtein`.
  const UNIT: Self = Self {
    ins: 1,
    del: 1,
    sub: 1,
  };

  fn new(ins: i32, del: i32, sub: i32) -> Self {
    Self {
      ins: i64::from(ins),
      del: i64::from(del),
      sub: i64::from(sub),
    }
  }

  /// Returns `true` when any operation weight is negative.
  fn is_negative(self) -> bool {
    self.ins < 0 || self.del < 0 || self.sub < 0
  }

  /// Converts validated non-negative signed weights into the shared kernel
  /// representation.
  fn kernel(self) -> KernelCost {
    // Callers only reach this after `is_negative` returns false, so each
    // `i64` weight is within `0..=i32::MAX` and fits `u32`.
    KernelCost::new(self.ins as u32, self.del as u32, self.sub as u32)
  }
}

/// Builds the upstream out-of-range error for distances that do not fit `int4`.
fn distance_out_of_range() -> PluginErr {
  plugin_err(
    SQLSTATE_NUMERIC_OUT_OF_RANGE,
    "levenshtein distance out of range",
  )
}

/// Narrows the `int64` result into `int4`, reporting the upstream overflow error.
fn distance_datum(value: i64) -> PluginResult<OwnedDatum> {
  let distance = i32::try_from(value).map_err(|_| distance_out_of_range())?;
  Ok(OwnedDatum::Int4(distance))
}

/// Runs the shared non-negative kernel, either exact or with a `max_d` cutoff.
fn kernel_distance(
  source: &str,
  target: &str,
  cost: Cost,
  max_d: Option<i32>,
) -> PluginResult<i64> {
  let cost = cost.kernel();
  let distance = match max_d {
    Some(max_d) if max_d >= 0 => try_distance_str_less_equal(source, target, cost, max_d as u64),
    _ => try_distance_str(source, target, cost),
  }
  .map_err(|_| distance_out_of_range())?;
  i64::try_from(distance).map_err(|_| distance_out_of_range())
}

/// Reports whether a string stays within the upstream character limit without
/// allocating a character vector.
fn within_max_len(value: &str) -> bool {
  value.len() <= MAX_STRLEN || value.chars().count() <= MAX_STRLEN
}

/// Evaluates the distance, applying the `max_d` clamp where upstream does.
fn eval_distance(
  source: &str,
  target: &str,
  cost: Cost,
  max_d: Option<i32>,
) -> PluginResult<OwnedDatum> {
  // An empty source transforms with `n` insertions and an empty target with
  // `m` deletions; both bypass the length limit like `varstr_levenshtein`.
  if source.is_empty() {
    return distance_datum(target.chars().count() as i64 * cost.ins);
  }
  if target.is_empty() {
    return distance_datum(source.chars().count() as i64 * cost.del);
  }
  if !within_max_len(source) || !within_max_len(target) {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("levenshtein argument exceeds maximum length of {MAX_STRLEN} characters"),
    ));
  }

  let distance = if cost.is_negative() {
    let mut distance = signed_edit_distance(source, target, cost);
    if let Some(max_d) = max_d
      && max_d >= 0
      && distance > i64::from(max_d)
    {
      distance = i64::from(max_d) + 1;
    }
    distance
  } else {
    kernel_distance(source, target, cost, max_d)?
  };
  distance_datum(distance)
}

/// Signed two-row Wagner-Fischer over characters, matching the exact
/// `varstr_levenshtein` kernel cell by cell for negative weights: `ins` prices
/// inserting a target character and `del` prices deleting a source character.
fn signed_edit_distance(source: &str, target: &str, cost: Cost) -> i64 {
  let source_li: Vec<char> = source.chars().collect();
  let target_li: Vec<char> = target.chars().collect();
  let mut prev: Vec<i64> = (0..=target_li.len() as i64).map(|j| j * cost.ins).collect();
  let mut curr: Vec<i64> = vec![0; target_li.len() + 1];
  for (i, s_ch) in source_li.iter().enumerate() {
    curr[0] = (i as i64 + 1) * cost.del;
    for (j, t_ch) in target_li.iter().enumerate() {
      let sub = if s_ch == t_ch {
        prev[j]
      } else {
        prev[j] + cost.sub
      };
      curr[j + 1] = (prev[j + 1] + cost.del).min(curr[j] + cost.ins).min(sub);
    }
    swap(&mut prev, &mut curr);
  }
  prev[target_li.len()]
}

pub fn fn_levenshtein(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right] = args::<2>(arg_li)?;
  eval_distance(text(left)?, text(right)?, Cost::UNIT, None)
}

pub fn fn_levenshtein_cost(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right, ins, del, sub] = args::<5>(arg_li)?;
  eval_distance(
    text(left)?,
    text(right)?,
    Cost::new(arg_i32(ins)?, arg_i32(del)?, arg_i32(sub)?),
    None,
  )
}

pub fn fn_levenshtein_less_equal(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right, max_d] = args::<3>(arg_li)?;
  eval_distance(text(left)?, text(right)?, Cost::UNIT, Some(arg_i32(max_d)?))
}

pub fn fn_levenshtein_less_equal_cost(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [left, right, ins, del, sub, max_d] = args::<6>(arg_li)?;
  eval_distance(
    text(left)?,
    text(right)?,
    Cost::new(arg_i32(ins)?, arg_i32(del)?, arg_i32(sub)?),
    Some(arg_i32(max_d)?),
  )
}
