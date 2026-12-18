//! Shared argument conversions for built-in and native plugin handlers.

use core::str::from_utf8;

use anydb_base::{OwnedDatum, SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_engine_spi::{PluginErr, Result, plugin_err};

/// Borrows a UTF-8 string from a `text` or `bytea` datum.
#[inline]
pub fn datum_str(datum: &OwnedDatum) -> Result<&str> {
  match datum {
    OwnedDatum::Text(text) => Ok(text.as_str()),
    OwnedDatum::Bytea(raw) => from_utf8(raw.as_slice())
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "invalid UTF-8 string")),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected text argument",
    )),
  }
}

/// Borrows an `int2`/`int4`/`int8` value as `i32`.
#[inline]
pub fn datum_i32(datum: &OwnedDatum) -> Result<i32> {
  match datum {
    OwnedDatum::Int2(value) => Ok(i32::from(*value)),
    OwnedDatum::Int4(value) => Ok(*value),
    OwnedDatum::Int8(value) => i32::try_from(*value)
      .map_err(|_| plugin_err(SQLSTATE_INVALID_PARAMETER_VALUE, "integer out of range")),
    _ => Err(plugin_err(
      SQLSTATE_INVALID_PARAMETER_VALUE,
      "expected integer argument",
    )),
  }
}

/// Builds the diagnostic returned by a handler whose argument count is wrong.
#[inline]
pub fn arity_err(name: &str, got: usize) -> PluginErr {
  plugin_err(
    SQLSTATE_INVALID_PARAMETER_VALUE,
    format!("function {name} does not accept {got} argument(s)"),
  )
}
