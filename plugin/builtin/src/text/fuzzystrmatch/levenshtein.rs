//! PostgreSQL `levenshtein` family backed by `myers_dist`.
//!
//! Unit-cost `(1, 1, 1)` queries run Myers 1999 bit-parallel kernels with
//! `fearless_simd` prefix/suffix stripping, while custom weights and distance
//! cutoffs delegate to `myers_dist`'s exact Ukkonen banded DP.

use anydb_plugin_core::{
  arity_err, datum_i32, datum_str, plugin_err,
  sqlstate::{SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_NUMERIC_OUT_OF_RANGE},
};
use anydb_spi_plugin::{PluginHost, PluginResult};
use anydb_spi_type::{Datum, OwnedDatum};
use myers_dist::{Cost, Error as DistErr, try_distance_str, try_distance_str_less_equal};

/// PostgreSQL's hard input limit for the Levenshtein family.
const MAX_STRLEN: usize = 255;

fn check_len(left: &str, right: &str) -> PluginResult<()> {
  if left.chars().count() > MAX_STRLEN || right.chars().count() > MAX_STRLEN {
    return Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("levenshtein argument exceeds maximum length of {MAX_STRLEN} characters"),
    ));
  }
  Ok(())
}

fn check_cost(ins: i32, del: i32, sub: i32) -> PluginResult<Cost> {
  Cost::try_new(ins, del, sub).map_err(|_| {
    plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "levenshtein costs cannot be negative",
    )
  })
}

fn narrow_distance(value: u64) -> PluginResult<OwnedDatum> {
  let distance = i32::try_from(value).map_err(|_| {
    plugin_err(
      SQLSTATE_NUMERIC_OUT_OF_RANGE,
      "levenshtein distance out of range",
    )
  })?;
  Ok(OwnedDatum::Int4(distance))
}

fn eval_distance(
  left: &str,
  right: &str,
  cost: Cost,
  max_d: Option<i32>,
) -> PluginResult<OwnedDatum> {
  let res = match max_d {
    Some(limit) if limit >= 0 => try_distance_str_less_equal(left, right, cost, limit as u64),
    _ => try_distance_str(left, right, cost),
  };
  let value = res.map_err(|err| match err {
    DistErr::NegativeCost => plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "levenshtein costs cannot be negative",
    ),
    DistErr::InputTooLong => plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("levenshtein argument exceeds maximum length of {MAX_STRLEN} characters"),
    ),
    DistErr::Overflow => plugin_err(
      SQLSTATE_NUMERIC_OUT_OF_RANGE,
      "levenshtein distance out of range",
    ),
  })?;
  narrow_distance(value)
}

pub fn fn_levenshtein<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right] = arg_li else {
    return Err(arity_err("levenshtein", arg_li.len()));
  };
  let left = datum_str(left)?;
  let right = datum_str(right)?;
  check_len(left, right)?;
  eval_distance(left, right, Cost::UNIT, None)
}

pub fn fn_levenshtein_cost<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right, ins, del, sub] = arg_li else {
    return Err(arity_err("levenshtein", arg_li.len()));
  };
  let left = datum_str(left)?;
  let right = datum_str(right)?;
  check_len(left, right)?;
  let cost = check_cost(datum_i32(ins)?, datum_i32(del)?, datum_i32(sub)?)?;
  eval_distance(left, right, cost, None)
}

pub fn fn_levenshtein_less_equal<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right, max_d] = arg_li else {
    return Err(arity_err("levenshtein_less_equal", arg_li.len()));
  };
  let left = datum_str(left)?;
  let right = datum_str(right)?;
  check_len(left, right)?;
  eval_distance(left, right, Cost::UNIT, Some(datum_i32(max_d)?))
}

pub fn fn_levenshtein_less_equal_cost<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [left, right, ins, del, sub, max_d] = arg_li else {
    return Err(arity_err("levenshtein_less_equal", arg_li.len()));
  };
  let left = datum_str(left)?;
  let right = datum_str(right)?;
  check_len(left, right)?;
  let cost = check_cost(datum_i32(ins)?, datum_i32(del)?, datum_i32(sub)?)?;
  eval_distance(left, right, cost, Some(datum_i32(max_d)?))
}
