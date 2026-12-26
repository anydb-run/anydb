//! Shared table-driven scalar dispatch helpers for built-in plugins.

use anydb_plugin_core::arity_err;
use anydb_spi_plugin::{
  PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginResult, PluginScalarDispatch,
  ScalarPluginFnPtr,
};
use anydb_spi_type::{Datum, OwnedDatum};

/// Generic zero-allocation scalar function pointer used for static-host `invoke_scalar` dispatch.
#[cfg(any(
  feature = "pg_trgm",
  feature = "pgcrypto",
  feature = "uuid_ossp",
  feature = "citext",
  feature = "unaccent",
  feature = "fuzzystrmatch",
  feature = "pgvector",
  feature = "hstore"
))]
pub(crate) type GenericScalarFnPtr<H> = fn(&[Datum<'_>], &mut H) -> PluginResult<OwnedDatum>;

#[cfg(any(
  feature = "pg_trgm",
  feature = "pgcrypto",
  feature = "uuid_ossp",
  feature = "citext",
  feature = "unaccent",
  feature = "fuzzystrmatch",
  feature = "pgvector"
))]
#[inline]
pub(crate) fn scalar_dispatch_ptr(
  ptr_li: &[ScalarPluginFnPtr],
  func_idx: usize,
) -> Option<PluginScalarDispatch> {
  ptr_li.get(func_idx).copied().map(PluginScalarDispatch::Ptr)
}

#[cfg(feature = "hstore")]
#[inline]
pub(crate) fn scalar_dispatch_opt_ptr(
  ptr_li: &[Option<ScalarPluginFnPtr>],
  func_idx: usize,
) -> Option<PluginScalarDispatch> {
  ptr_li
    .get(func_idx)
    .copied()
    .flatten()
    .map(PluginScalarDispatch::Ptr)
}

#[cfg(any(
  feature = "pg_trgm",
  feature = "pgcrypto",
  feature = "uuid_ossp",
  feature = "citext",
  feature = "unaccent",
  feature = "fuzzystrmatch",
  feature = "pgvector"
))]
pub(crate) fn invoke_scalar_by_table<H: PluginHost + ?Sized>(
  func_li: &[SpiPluginFuncDef],
  ptr_li: &[GenericScalarFnPtr<H>],
  name: &str,
  arg_li: &[Datum<'_>],
  host: &mut H,
) -> PluginResult<OwnedDatum> {
  let mut matched_name: Option<&str> = None;
  for (def, &ptr) in func_li.iter().zip(ptr_li) {
    if def.returns_set || !def.name.eq_ignore_ascii_case(name) {
      continue;
    }
    if matched_name.is_none() {
      matched_name = Some(def.name.as_ref());
    }
    let fixed = def.arg_ty_li.len();
    if arg_li.len() == fixed || (def.variadic && arg_li.len() > fixed) {
      return ptr(arg_li, host);
    }
  }
  match matched_name {
    Some(canonical) => Err(arity_err(canonical, arg_li.len())),
    None => Err(PluginErr::NotFound(name.into())),
  }
}

#[cfg(feature = "hstore")]
pub(crate) fn invoke_scalar_by_opt_table<H: PluginHost + ?Sized>(
  func_li: &[SpiPluginFuncDef],
  ptr_li: &[Option<GenericScalarFnPtr<H>>],
  name: &str,
  arg_li: &[Datum<'_>],
  host: &mut H,
) -> PluginResult<OwnedDatum> {
  let mut matched_name: Option<&str> = None;
  for (def, &ptr) in func_li.iter().zip(ptr_li) {
    if def.returns_set || !def.name.eq_ignore_ascii_case(name) {
      continue;
    }
    let Some(ptr) = ptr else {
      continue;
    };
    if matched_name.is_none() {
      matched_name = Some(def.name.as_ref());
    }
    let fixed = def.arg_ty_li.len();
    if arg_li.len() == fixed || (def.variadic && arg_li.len() > fixed) {
      return ptr(arg_li, host);
    }
  }
  match matched_name {
    Some(canonical) => Err(arity_err(canonical, arg_li.len())),
    None => Err(PluginErr::NotFound(name.into())),
  }
}
