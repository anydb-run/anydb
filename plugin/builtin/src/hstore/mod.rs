//! Built-in PostgreSQL `hstore` key-value extension for `anydb`.
//!
//! Values are stored in the text (`hstore` base type) representation, so every
//! operation parses the canonical pair text with a single-pass byte state
//! machine that mirrors `contrib/hstore/hstore_io.c`.
//!
//! The crate is split into focused modules:
//! - `codec`: the pair parser, canonical formatter and array helpers;
//! - `func`: scalar and set-returning functions;
//! - `json`: `json`/`jsonb` conversion functions;
//! - `op`: operator-backed lookups, slices, containment and concatenation.

mod codec;
mod func;
mod json;
mod op;

use core::marker::PhantomData;
use std::borrow::Cow;

use anydb_plugin_core::ascii_lower;
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginIndexAmDef,
  PluginManifest, PluginOpDef, PluginOutCol, PluginResult, PluginScalarDispatch, PluginSetBuf,
  PluginTypeDef, PluginVolatility, ScalarPluginFnPtr,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

use crate::{
  dispatch::{GenericScalarFnPtr, invoke_scalar_by_opt_table, scalar_dispatch_opt_ptr},
  hstore::{
    func::{
      fn_akeys, fn_avals, fn_each, fn_hstore_arr, fn_hstore_in, fn_hstore_kv, fn_hstore_out,
      fn_hstore_to_array, fn_hstore_to_matrix, fn_skeys, fn_svals,
    },
    json::{
      fn_hstore_to_json, fn_hstore_to_json_loose, fn_hstore_to_jsonb, fn_hstore_to_jsonb_loose,
    },
    op::{
      fn_defined, fn_delete, fn_exist, fn_exists_all, fn_exists_any, fn_fetchval, fn_hs_concat,
      fn_hs_contained, fn_hs_contains, fn_slice, fn_slice_array,
    },
  },
};

/// PostgreSQL `null_value_not_allowed` (`22004`).
pub(crate) const SQLSTATE_NULL_VALUE_NOT_ALLOWED: &str = "22004";
/// PostgreSQL `array_subscript_error` (`2202E`).
pub(crate) const SQLSTATE_ARRAY_SUBSCRIPT_ERROR: &str = "2202E";

/// PostgreSQL `hstore` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct HstorePlugin;

const HSTORE_MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("hstore"),
  default_version: Cow::Borrowed("1.8"),
  comment: Cow::Borrowed("data type for storing sets of (key, value) pairs"),
  relocatable: true,
  superuser: false,
  schema: None,
  require_li: Cow::Borrowed(&[]),
  module_pathname: None,
  feature_name: Some("hstore"),
};

const HSTORE_TYPE_LI: &[PluginTypeDef] = &[PluginTypeDef::static_def(
  "hstore",
  SqlType::Text,
  false,
  Some("hstore_in"),
  Some("hstore_out"),
)];

const HSTORE_EACH_COLS: &[PluginOutCol] = &[
  PluginOutCol::static_def("key", SqlType::Text),
  PluginOutCol::static_def("value", SqlType::Text),
];

const HSTORE_FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar("hstore_in", &[SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar("hstore_out", &[SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar("hstore", &[SqlType::Text, SqlType::Text], SqlType::Text)
    .with_strict(false),
  SpiPluginFuncDef::static_scalar("hstore", &[SqlType::AnyArray], SqlType::Text),
  SpiPluginFuncDef::static_scalar("akeys", &[SqlType::Text], SqlType::AnyArray),
  SpiPluginFuncDef::static_scalar("avals", &[SqlType::Text], SqlType::AnyArray),
  SpiPluginFuncDef::static_set("skeys", &[SqlType::Text], SqlType::Text, &[])
    .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_set("svals", &[SqlType::Text], SqlType::Text, &[])
    .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_set("each", &[SqlType::Text], SqlType::Text, HSTORE_EACH_COLS)
    .with_volatility(PluginVolatility::Volatile),
  SpiPluginFuncDef::static_scalar("hstore_to_json", &[SqlType::Text], SqlType::Json),
  SpiPluginFuncDef::static_scalar("hstore_to_json_loose", &[SqlType::Text], SqlType::Json),
  SpiPluginFuncDef::static_scalar("hstore_to_jsonb", &[SqlType::Text], SqlType::Jsonb),
  SpiPluginFuncDef::static_scalar("hstore_to_jsonb_loose", &[SqlType::Text], SqlType::Jsonb),
  SpiPluginFuncDef::static_scalar("exist", &[SqlType::Text, SqlType::Text], SqlType::Bool),
  SpiPluginFuncDef::static_scalar("defined", &[SqlType::Text, SqlType::Text], SqlType::Bool),
  SpiPluginFuncDef::static_scalar("delete", &[SqlType::Text, SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar("slice", &[SqlType::Text, SqlType::AnyArray], SqlType::Text),
  SpiPluginFuncDef::static_scalar(
    "slice_array",
    &[SqlType::Text, SqlType::AnyArray],
    SqlType::AnyArray,
  ),
  SpiPluginFuncDef::static_scalar("fetchval", &[SqlType::Text, SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar(
    "exists_any",
    &[SqlType::Text, SqlType::AnyArray],
    SqlType::Bool,
  ),
  SpiPluginFuncDef::static_scalar(
    "exists_all",
    &[SqlType::Text, SqlType::AnyArray],
    SqlType::Bool,
  ),
  SpiPluginFuncDef::static_scalar(
    "hs_contains",
    &[SqlType::Text, SqlType::Text],
    SqlType::Bool,
  ),
  SpiPluginFuncDef::static_scalar(
    "hs_contained",
    &[SqlType::Text, SqlType::Text],
    SqlType::Bool,
  ),
  SpiPluginFuncDef::static_scalar("hs_concat", &[SqlType::Text, SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar("hstore_to_array", &[SqlType::Text], SqlType::AnyArray),
  SpiPluginFuncDef::static_scalar("hstore_to_matrix", &[SqlType::Text], SqlType::AnyArray),
];

const HSTORE_OP_LI: &[PluginOpDef] = &[
  bin_op("->", SqlType::Text, SqlType::Text, "fetchval"),
  bin_op("->", SqlType::AnyArray, SqlType::Text, "slice_array"),
  bin_op("?", SqlType::Text, SqlType::Bool, "exist"),
  bin_op("?|", SqlType::AnyArray, SqlType::Bool, "exists_any"),
  bin_op("?&", SqlType::AnyArray, SqlType::Bool, "exists_all"),
  bin_op("@>", SqlType::Text, SqlType::Bool, "hs_contains"),
  bin_op("<@", SqlType::Text, SqlType::Bool, "hs_contained"),
  bin_op("||", SqlType::Text, SqlType::Text, "hs_concat"),
  prefix_op("%%", SqlType::Text, SqlType::AnyArray, "hstore_to_array"),
  prefix_op("%#", SqlType::Text, SqlType::AnyArray, "hstore_to_matrix"),
];

const HSTORE_GIN: &[Cow<'static, str>] = &[Cow::Borrowed("gin_hstore_ops")];
const HSTORE_GIST: &[Cow<'static, str>] = &[Cow::Borrowed("gist_hstore_ops")];
const HSTORE_INDEX_AM_LI: &[PluginIndexAmDef] = &[
  PluginIndexAmDef::static_def("gin", HSTORE_GIN),
  PluginIndexAmDef::static_def("gist", HSTORE_GIST),
];

struct HstoreTable<H: ?Sized>(PhantomData<fn(&mut H)>);

impl<H: PluginHost + ?Sized> HstoreTable<H> {
  const PTR_LI: [Option<GenericScalarFnPtr<H>>; HSTORE_FUNC_LI.len()] = [
    Some(fn_hstore_in::<H>),
    Some(fn_hstore_out::<H>),
    Some(fn_hstore_kv::<H>),
    Some(fn_hstore_arr::<H>),
    Some(fn_akeys::<H>),
    Some(fn_avals::<H>),
    None, // skeys (SRF)
    None, // svals (SRF)
    None, // each (SRF)
    Some(fn_hstore_to_json::<H>),
    Some(fn_hstore_to_json_loose::<H>),
    Some(fn_hstore_to_jsonb::<H>),
    Some(fn_hstore_to_jsonb_loose::<H>),
    Some(fn_exist::<H>),
    Some(fn_defined::<H>),
    Some(fn_delete::<H>),
    Some(fn_slice::<H>),
    Some(fn_slice_array::<H>),
    Some(fn_fetchval::<H>),
    Some(fn_exists_any::<H>),
    Some(fn_exists_all::<H>),
    Some(fn_hs_contains::<H>),
    Some(fn_hs_contained::<H>),
    Some(fn_hs_concat::<H>),
    Some(fn_hstore_to_array::<H>),
    Some(fn_hstore_to_matrix::<H>),
  ];
}

const HSTORE_DYN_PTR_LI: [Option<ScalarPluginFnPtr>; HSTORE_FUNC_LI.len()] = [
  Some(|a, h| fn_hstore_in(a, h)),
  Some(|a, h| fn_hstore_out(a, h)),
  Some(|a, h| fn_hstore_kv(a, h)),
  Some(|a, h| fn_hstore_arr(a, h)),
  Some(|a, h| fn_akeys(a, h)),
  Some(|a, h| fn_avals(a, h)),
  None, // skeys (SRF)
  None, // svals (SRF)
  None, // each (SRF)
  Some(|a, h| fn_hstore_to_json(a, h)),
  Some(|a, h| fn_hstore_to_json_loose(a, h)),
  Some(|a, h| fn_hstore_to_jsonb(a, h)),
  Some(|a, h| fn_hstore_to_jsonb_loose(a, h)),
  Some(|a, h| fn_exist(a, h)),
  Some(|a, h| fn_defined(a, h)),
  Some(|a, h| fn_delete(a, h)),
  Some(|a, h| fn_slice(a, h)),
  Some(|a, h| fn_slice_array(a, h)),
  Some(|a, h| fn_fetchval(a, h)),
  Some(|a, h| fn_exists_any(a, h)),
  Some(|a, h| fn_exists_all(a, h)),
  Some(|a, h| fn_hs_contains(a, h)),
  Some(|a, h| fn_hs_contained(a, h)),
  Some(|a, h| fn_hs_concat(a, h)),
  Some(|a, h| fn_hstore_to_array(a, h)),
  Some(|a, h| fn_hstore_to_matrix(a, h)),
];

impl PgPlugin for HstorePlugin {
  fn manifest(&self) -> &PluginManifest {
    &HSTORE_MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    HSTORE_FUNC_LI
  }

  fn op_li(&self) -> &[PluginOpDef] {
    HSTORE_OP_LI
  }

  fn type_li(&self) -> &[PluginTypeDef] {
    HSTORE_TYPE_LI
  }

  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    HSTORE_INDEX_AM_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    scalar_dispatch_opt_ptr(&HSTORE_DYN_PTR_LI, func_idx)
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    invoke_scalar_by_opt_table(
      HSTORE_FUNC_LI,
      &HstoreTable::<H>::PTR_LI,
      name,
      arg_li,
      host,
    )
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    match ascii_lower(name).as_ref() {
      "skeys" => fn_skeys(arg_li, host, out),
      "svals" => fn_svals(arg_li, host, out),
      "each" => fn_each(arg_li, host, out),
      _ => Err(PluginErr::NotFound(name.into())),
    }
  }
}

const fn bin_op(
  symbol: &'static str,
  right_ty: SqlType,
  ret_ty: SqlType,
  func_name: &'static str,
) -> PluginOpDef {
  PluginOpDef::static_binary(symbol, Some(SqlType::Text), right_ty, ret_ty, func_name)
}

const fn prefix_op(
  symbol: &'static str,
  right_ty: SqlType,
  ret_ty: SqlType,
  func_name: &'static str,
) -> PluginOpDef {
  PluginOpDef::static_binary(symbol, None, right_ty, ret_ty, func_name)
}
