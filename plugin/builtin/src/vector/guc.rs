//! GUC validators mirroring pgvector's assignment check hooks.

use anydb_plugin_core::{SQLSTATE_INVALID_PARAMETER_VALUE, plugin_err};
use anydb_spi_plugin::{PluginErr, PluginResult};

/// Validates an integer GUC against its upstream range.
pub(super) fn check_guc_range(raw: &str, name: &str, min: i32, max: i32) -> PluginResult<()> {
  let raw = raw.trim();
  let value: i32 = raw
    .parse()
    .map_err(|_| invalid_guc_value(name, &format!("\"{raw}\"")))?;
  check_int_range(value, name, min, max)
}

/// Validates `ivfflat.probes`: `-1` means sqrt(lists), so zero is invalid.
pub(super) fn check_probes(raw: &str) -> PluginResult<()> {
  let raw = raw.trim();
  let value: i32 = raw
    .parse()
    .map_err(|_| invalid_guc_value("ivfflat.probes", &format!("\"{raw}\"")))?;
  if value == 0 {
    return Err(invalid_guc_value("ivfflat.probes", raw));
  }
  check_int_range(value, "ivfflat.probes", -1, 32_768)
}

/// Validates `hnsw.scan_mem_multiplier`, a real in `1 .. 1000`.
///
/// `NaN` and infinity parse as floats but are not valid GUC values, so they
/// report the invalid-syntax diagnostic rather than a range error.
pub(super) fn check_scan_mem_multiplier(raw: &str) -> PluginResult<()> {
  let raw = raw.trim();
  let value: f64 = raw
    .parse()
    .map_err(|_| invalid_guc_value("hnsw.scan_mem_multiplier", &format!("\"{raw}\"")))?;
  if !value.is_finite() {
    return Err(invalid_guc_value(
      "hnsw.scan_mem_multiplier",
      &format!("\"{raw}\""),
    ));
  }
  (1.0..=1000.0).contains(&value).then_some(()).ok_or_else(|| {
    plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("{value} is outside the valid range for parameter \"hnsw.scan_mem_multiplier\" (1 .. 1000)"),
    )
  })
}

pub(super) fn check_hnsw_iterative_scan(raw: &str) -> PluginResult<()> {
  check_enum_guc(
    raw,
    "hnsw.iterative_scan",
    &["off", "relaxed_order", "strict_order"],
  )
}

pub(super) fn check_ivfflat_iterative_scan(raw: &str) -> PluginResult<()> {
  check_enum_guc(raw, "ivfflat.iterative_scan", &["off", "relaxed_order"])
}

fn check_enum_guc(raw: &str, name: &str, allowed: &[&str]) -> PluginResult<()> {
  let value = raw.trim();
  if allowed.contains(&value) {
    Ok(())
  } else {
    Err(invalid_guc_value(name, &format!("\"{value}\"")))
  }
}

fn check_int_range(value: i32, name: &str, min: i32, max: i32) -> PluginResult<()> {
  (min..=max).contains(&value).then_some(()).ok_or_else(|| {
    plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      format!("{value} is outside the valid range for parameter \"{name}\" ({min} .. {max})"),
    )
  })
}

fn invalid_guc_value(name: &str, detail: &str) -> PluginErr {
  plugin_err(
    SQLSTATE_INVALID_PARAMETER_VALUE,
    format!("invalid value for parameter \"{name}\": {detail}"),
  )
}
