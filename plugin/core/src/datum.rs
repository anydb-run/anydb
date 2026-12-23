//! Shared datum decoding and error-construction helpers for plugin functions.

use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::OwnedDatum;

use crate::sqlstate::{
  SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_FEATURE_NOT_SUPPORTED,
  SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
  SQLSTATE_QUERY_CANCELED, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT,
};

/// Returns the PostgreSQL SQLSTATE code associated with a [`PluginErr`].
#[must_use]
pub fn err_sqlstate(err: &PluginErr) -> &'static str {
  match err {
    PluginErr::Diag(diag) => diag.sqlstate,
    PluginErr::NotFound(_) => SQLSTATE_UNDEFINED_OBJECT,
    PluginErr::AlreadyExists(_) => SQLSTATE_DUPLICATE_OBJECT,
    PluginErr::InvalidDef(_) | PluginErr::Guc(_) => SQLSTATE_INVALID_PARAMETER_VALUE,
    PluginErr::UnsupportedType(_) => SQLSTATE_FEATURE_NOT_SUPPORTED,
    PluginErr::Memory(_) => SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    PluginErr::ArityMismatch { .. } => SQLSTATE_UNDEFINED_FUNCTION,
    PluginErr::Aborted => SQLSTATE_QUERY_CANCELED,
    _ => SQLSTATE_INTERNAL_ERROR,
  }
}

/// Constructs a PostgreSQL-compatible [`PluginErr::Diag`] carrying `sqlstate` and `msg`.
#[inline]
#[must_use]
pub fn plugin_err(sqlstate: &'static str, msg: impl Into<Box<str>>) -> PluginErr {
  PluginErr::diag(sqlstate, msg)
}

/// Extracts a `&str` slice from a text-like datum or reports `datatype_mismatch`.
pub fn datum_str(datum: &OwnedDatum) -> PluginResult<&str> {
  match datum {
    OwnedDatum::Text(value) => Ok(value),
    other => Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      format!("expected text argument, got {other:?}"),
    )),
  }
}

/// Extracts a 32-bit signed integer from an integer datum or reports `datatype_mismatch`.
pub fn datum_i32(datum: &OwnedDatum) -> PluginResult<i32> {
  match datum {
    OwnedDatum::Int4(value) => Ok(*value),
    OwnedDatum::Int2(value) => Ok(i32::from(*value)),
    OwnedDatum::Int8(value) => i32::try_from(*value).map_err(|_| {
      plugin_err(
        SQLSTATE_DATATYPE_MISMATCH,
        format!("int8 value {value} out of int4 range"),
      )
    }),
    other => Err(plugin_err(
      SQLSTATE_DATATYPE_MISMATCH,
      format!("expected integer argument, got {other:?}"),
    )),
  }
}

/// Builds an `undefined_function` arity error for a built-in plugin function.
#[must_use]
pub fn arity_err(name: &str, got: usize) -> PluginErr {
  plugin_err(
    SQLSTATE_UNDEFINED_FUNCTION,
    format!("function {name} does not accept {got} arguments"),
  )
}
