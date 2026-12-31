//! Shared argument binding and error construction for plugin functions.
//!
//! The binder casts every argument to the declared parameter type before a
//! handler runs, so the accessors below accept exactly one datum shape.

use core::cmp::Ordering;

use anydb_spi_plugin::{PluginErr, PluginResult};
use anydb_spi_type::{Datum, UuidBytes};

use crate::{
  array::SqlArrayRef,
  sqlstate::{
    SQLSTATE_DATATYPE_MISMATCH, SQLSTATE_DUPLICATE_OBJECT, SQLSTATE_FEATURE_NOT_SUPPORTED,
    SQLSTATE_INTERNAL_ERROR, SQLSTATE_INVALID_PARAMETER_VALUE, SQLSTATE_PROGRAM_LIMIT_EXCEEDED,
    SQLSTATE_QUERY_CANCELED, SQLSTATE_UNDEFINED_FUNCTION, SQLSTATE_UNDEFINED_OBJECT,
  },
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

/// Binds exactly `N` positional arguments.
#[inline]
pub fn args<'a, 'b, const N: usize>(arg_li: &'a [Datum<'b>]) -> PluginResult<&'a [Datum<'b>; N]> {
  arg_li.try_into().map_err(|_| arity_err(N, arg_li.len()))
}

/// Borrows a `text` argument.
#[inline]
pub fn text<'a>(datum: &Datum<'a>) -> PluginResult<&'a str> {
  match datum {
    Datum::Text(value) => Ok(*value),
    other => Err(type_err("text", other)),
  }
}

/// Borrows a `bytea` argument.
#[inline]
pub fn bytea<'a>(datum: &Datum<'a>) -> PluginResult<&'a [u8]> {
  match datum {
    Datum::Bytea(raw) => Ok(*raw),
    other => Err(type_err("bytea", other)),
  }
}

/// Reads an `int4` argument.
#[inline]
pub fn i32(datum: &Datum<'_>) -> PluginResult<i32> {
  match datum {
    Datum::Int4(value) => Ok(*value),
    other => Err(type_err("int4", other)),
  }
}

/// Reads a `float4` argument.
#[inline]
pub fn f32(datum: &Datum<'_>) -> PluginResult<f32> {
  match datum {
    Datum::Float4(value) => Ok(*value),
    other => Err(type_err("float4", other)),
  }
}

/// Reads an `int8` argument.
#[inline]
pub fn i64(datum: &Datum<'_>) -> PluginResult<i64> {
  match datum {
    Datum::Int8(value) => Ok(*value),
    other => Err(type_err("int8", other)),
  }
}

/// Maps an ordering to PostgreSQL's `-1` / `0` / `1` comparator result.
#[inline]
#[must_use]
pub const fn cmp_ord(ordering: Ordering) -> i32 {
  match ordering {
    Ordering::Less => -1,
    Ordering::Equal => 0,
    Ordering::Greater => 1,
  }
}

/// Views a `text[]` argument; use [`SqlArrayRef::is_null`] to tell SQL `NULL`
/// elements apart.
#[inline]
pub fn text_array<'a>(datum: &'a Datum<'a>) -> PluginResult<SqlArrayRef<'a>> {
  match datum {
    Datum::Array(array) => SqlArrayRef::from_ref(*array).ok_or_else(|| type_err("text[]", datum)),
    other => Err(type_err("text[]", other)),
  }
}

/// Reads a `uuid` argument.
#[inline]
pub fn uuid(datum: &Datum<'_>) -> PluginResult<UuidBytes> {
  match datum {
    Datum::Uuid(value) => Ok(*value),
    other => Err(type_err("uuid", other)),
  }
}

#[cold]
fn arity_err(expected: usize, actual: usize) -> PluginErr {
  plugin_err(
    SQLSTATE_UNDEFINED_FUNCTION,
    format!("function expects {expected} argument(s), got {actual}"),
  )
}

/// Reports a datum that does not have the declared parameter type.
#[cold]
pub fn type_err(expected: &str, datum: &Datum<'_>) -> PluginErr {
  plugin_err(
    SQLSTATE_DATATYPE_MISMATCH,
    format!("expected {expected} argument, got {datum:?}"),
  )
}
