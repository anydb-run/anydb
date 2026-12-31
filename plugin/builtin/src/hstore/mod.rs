//! Built-in PostgreSQL `hstore` key-value extension for `anydb`.
//!
//! Values are stored in the canonical `(length, byte)` ordered text
//! representation produced by `hstore_in`. Read paths scan that text with the
//! zero-allocation `HstoreView` cursor, while value-constructing operations
//! parse and merge ordered pairs in one pass; both rely on a single-pass byte
//! state machine that mirrors `contrib/hstore/hstore_io.c`. The catalog
//! mirrors the upstream `hstore--1.8.sql` surface for everything the engine
//! can bind:
//! binary I/O (`hstore_recv`/`hstore_send`), record conversions
//! (`hstore(record)`, `populate_record`) and the hash opclass support
//! functions need engine hooks and are intentionally absent.
//!
//! The crate is split into focused modules:
//! - `codec`: the pair parser, ordered cursor, canonical formatter and key
//!   helpers;
//! - `func`: constructor, conversion and set-returning functions;
//! - `json`: `json`/`jsonb` conversion functions;
//! - `op`: operator-backed lookups, deletion, slices, containment, concat and
//!   the btree ordering family.

mod codec;
mod func;
mod json;
mod op;

use std::borrow::Cow;

use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginIndexAmDef,
  PluginManifest, PluginOpDef, PluginOutCol, PluginResult, PluginScalarDispatch, PluginSetBuf,
  PluginTypeDef,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

use crate::hstore::{
  func::{
    fn_akeys, fn_avals, fn_each, fn_hstore_arr, fn_hstore_in, fn_hstore_kv, fn_hstore_out,
    fn_hstore_pair_arrays, fn_hstore_to_array, fn_hstore_to_matrix, fn_skeys, fn_svals,
  },
  json::{
    fn_hstore_to_json, fn_hstore_to_json_loose, fn_hstore_to_jsonb, fn_hstore_to_jsonb_loose,
  },
  op::{
    fn_defined, fn_delete, fn_delete_array, fn_delete_hstore, fn_exist, fn_exists_all,
    fn_exists_any, fn_fetchval, fn_hs_concat, fn_hs_contained, fn_hs_contains, fn_hstore_cmp,
    fn_hstore_eq, fn_hstore_ge, fn_hstore_gt, fn_hstore_le, fn_hstore_lt, fn_hstore_ne, fn_slice,
    fn_slice_array,
  },
};

/// PostgreSQL `hstore` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct HstorePlugin;

const MANIFEST: PluginManifest = PluginManifest {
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

const TYPE_LI: &[PluginTypeDef] = &[PluginTypeDef::static_def(
  "hstore",
  SqlType::Hstore,
  false,
  Some("hstore_in"),
  Some("hstore_out"),
)];

const EACH_COL_LI: &[PluginOutCol] = &[
  PluginOutCol::static_def("key", SqlType::Text),
  PluginOutCol::static_def("value", SqlType::Text),
];

/// Frequently reused signatures: `hstore` keeps its own logical type while the
/// payload stays the canonical pair text.
const TEXT_ARG: &[SqlType] = &[SqlType::Text];
const TEXT_TEXT_ARG: &[SqlType] = &[SqlType::Text, SqlType::Text];
const HS_ARG: &[SqlType] = &[SqlType::Hstore];
const HS_TEXT_ARG: &[SqlType] = &[SqlType::Hstore, SqlType::Text];
const HS_KEYS_ARG: &[SqlType] = &[SqlType::Hstore, SqlType::TextArray];
const HS_HS_ARG: &[SqlType] = &[SqlType::Hstore, SqlType::Hstore];
const KEYS_ARG: &[SqlType] = &[SqlType::TextArray];
const KEY_VAL_ARG: &[SqlType] = &[SqlType::TextArray, SqlType::TextArray];

/// Catalog of `hstore--1.8.sql` in upstream declaration order; the three
/// set-returning functions close the list and stream through `invoke_set`.
const FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar("hstore_in", TEXT_ARG, SqlType::Hstore),
  SpiPluginFuncDef::static_scalar("hstore_out", HS_ARG, SqlType::Text),
  SpiPluginFuncDef::static_scalar("fetchval", HS_TEXT_ARG, SqlType::Text),
  SpiPluginFuncDef::static_scalar("slice_array", HS_KEYS_ARG, SqlType::TextArray),
  SpiPluginFuncDef::static_scalar("slice", HS_KEYS_ARG, SqlType::Hstore),
  SpiPluginFuncDef::static_scalar("isexists", HS_TEXT_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("exist", HS_TEXT_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("exists_any", HS_KEYS_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("exists_all", HS_KEYS_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("isdefined", HS_TEXT_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("defined", HS_TEXT_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("delete", HS_TEXT_ARG, SqlType::Hstore),
  SpiPluginFuncDef::static_scalar("delete", HS_KEYS_ARG, SqlType::Hstore),
  SpiPluginFuncDef::static_scalar("delete", HS_HS_ARG, SqlType::Hstore),
  SpiPluginFuncDef::static_scalar("hs_concat", HS_HS_ARG, SqlType::Hstore),
  SpiPluginFuncDef::static_scalar("hs_contains", HS_HS_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("hs_contained", HS_HS_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("tconvert", TEXT_TEXT_ARG, SqlType::Hstore).with_strict(false),
  SpiPluginFuncDef::static_scalar("hstore", TEXT_TEXT_ARG, SqlType::Hstore).with_strict(false),
  SpiPluginFuncDef::static_scalar("hstore", KEY_VAL_ARG, SqlType::Hstore).with_strict(false),
  SpiPluginFuncDef::static_scalar("hstore", KEYS_ARG, SqlType::Hstore),
  SpiPluginFuncDef::static_scalar("hstore_to_json", HS_ARG, SqlType::Json),
  SpiPluginFuncDef::static_scalar("hstore_to_json_loose", HS_ARG, SqlType::Json),
  SpiPluginFuncDef::static_scalar("hstore_to_jsonb", HS_ARG, SqlType::Jsonb),
  SpiPluginFuncDef::static_scalar("hstore_to_jsonb_loose", HS_ARG, SqlType::Jsonb),
  SpiPluginFuncDef::static_scalar("hstore_to_array", HS_ARG, SqlType::TextArray),
  SpiPluginFuncDef::static_scalar("hstore_to_matrix", HS_ARG, SqlType::TextArray),
  SpiPluginFuncDef::static_scalar("akeys", HS_ARG, SqlType::TextArray),
  SpiPluginFuncDef::static_scalar("avals", HS_ARG, SqlType::TextArray),
  SpiPluginFuncDef::static_scalar("hstore_eq", HS_HS_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("hstore_ne", HS_HS_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("hstore_lt", HS_HS_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("hstore_le", HS_HS_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("hstore_gt", HS_HS_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("hstore_ge", HS_HS_ARG, SqlType::Bool),
  SpiPluginFuncDef::static_scalar("hstore_cmp", HS_HS_ARG, SqlType::Int4),
  SpiPluginFuncDef::static_set("skeys", HS_ARG, SqlType::Text, &[]),
  SpiPluginFuncDef::static_set("svals", HS_ARG, SqlType::Text, &[]),
  SpiPluginFuncDef::static_set("each", HS_ARG, SqlType::Record, EACH_COL_LI),
];

/// Dispatch table aligned by index with the scalar prefix of [`FUNC_LI`].
const DISPATCH_LI: [PluginScalarDispatch; FUNC_LI.len() - 3] = [
  PluginScalarDispatch::Ptr(fn_hstore_in),
  PluginScalarDispatch::Ptr(fn_hstore_out),
  PluginScalarDispatch::Ptr(fn_fetchval),
  PluginScalarDispatch::Ptr(fn_slice_array),
  PluginScalarDispatch::Ptr(fn_slice),
  PluginScalarDispatch::Ptr(fn_exist), // isexists
  PluginScalarDispatch::Ptr(fn_exist), // exist
  PluginScalarDispatch::Ptr(fn_exists_any),
  PluginScalarDispatch::Ptr(fn_exists_all),
  PluginScalarDispatch::Ptr(fn_defined), // isdefined
  PluginScalarDispatch::Ptr(fn_defined), // defined
  PluginScalarDispatch::Ptr(fn_delete),
  PluginScalarDispatch::Ptr(fn_delete_array),
  PluginScalarDispatch::Ptr(fn_delete_hstore),
  PluginScalarDispatch::Ptr(fn_hs_concat),
  PluginScalarDispatch::Ptr(fn_hs_contains),
  PluginScalarDispatch::Ptr(fn_hs_contained),
  PluginScalarDispatch::Ptr(fn_hstore_kv), // tconvert
  PluginScalarDispatch::Ptr(fn_hstore_kv), // hstore(text, text)
  PluginScalarDispatch::Ptr(fn_hstore_pair_arrays),
  PluginScalarDispatch::Ptr(fn_hstore_arr),
  PluginScalarDispatch::Ptr(fn_hstore_to_json),
  PluginScalarDispatch::Ptr(fn_hstore_to_json_loose),
  PluginScalarDispatch::Ptr(fn_hstore_to_jsonb),
  PluginScalarDispatch::Ptr(fn_hstore_to_jsonb_loose),
  PluginScalarDispatch::Ptr(fn_hstore_to_array),
  PluginScalarDispatch::Ptr(fn_hstore_to_matrix),
  PluginScalarDispatch::Ptr(fn_akeys),
  PluginScalarDispatch::Ptr(fn_avals),
  PluginScalarDispatch::Ptr(fn_hstore_eq),
  PluginScalarDispatch::Ptr(fn_hstore_ne),
  PluginScalarDispatch::Ptr(fn_hstore_lt),
  PluginScalarDispatch::Ptr(fn_hstore_le),
  PluginScalarDispatch::Ptr(fn_hstore_gt),
  PluginScalarDispatch::Ptr(fn_hstore_ge),
  PluginScalarDispatch::Ptr(fn_hstore_cmp),
];

/// Operators of `hstore--1.8.sql`; `@`/`~` were removed upstream in 1.8.
const OP_LI: &[PluginOpDef] = &[
  bin_op("->", SqlType::Text, SqlType::Text, "fetchval"),
  bin_op("->", SqlType::TextArray, SqlType::TextArray, "slice_array"),
  bin_op("?", SqlType::Bool, SqlType::Text, "exist"),
  bin_op("?|", SqlType::Bool, SqlType::TextArray, "exists_any"),
  bin_op("?&", SqlType::Bool, SqlType::TextArray, "exists_all"),
  bin_op("-", SqlType::Hstore, SqlType::Text, "delete"),
  bin_op("-", SqlType::Hstore, SqlType::TextArray, "delete"),
  bin_op("-", SqlType::Hstore, SqlType::Hstore, "delete"),
  bin_op("||", SqlType::Hstore, SqlType::Hstore, "hs_concat"),
  bin_op("@>", SqlType::Bool, SqlType::Hstore, "hs_contains"),
  bin_op("<@", SqlType::Bool, SqlType::Hstore, "hs_contained"),
  prefix_op("%%", SqlType::TextArray, "hstore_to_array"),
  prefix_op("%#", SqlType::TextArray, "hstore_to_matrix"),
  bin_op("=", SqlType::Bool, SqlType::Hstore, "hstore_eq"),
  bin_op("<>", SqlType::Bool, SqlType::Hstore, "hstore_ne"),
  bin_op("#<#", SqlType::Bool, SqlType::Hstore, "hstore_lt"),
  bin_op("#<=#", SqlType::Bool, SqlType::Hstore, "hstore_le"),
  bin_op("#>#", SqlType::Bool, SqlType::Hstore, "hstore_gt"),
  bin_op("#>=#", SqlType::Bool, SqlType::Hstore, "hstore_ge"),
];

const GIN_OPCLASS_LI: &[Cow<'static, str>] = &[Cow::Borrowed("gin_hstore_ops")];
const GIST_OPCLASS_LI: &[Cow<'static, str>] = &[Cow::Borrowed("gist_hstore_ops")];
const INDEX_AM_LI: &[PluginIndexAmDef] = &[
  PluginIndexAmDef::static_def("gin", GIN_OPCLASS_LI),
  PluginIndexAmDef::static_def("gist", GIST_OPCLASS_LI),
];

impl PgPlugin for HstorePlugin {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    FUNC_LI
  }

  fn op_li(&self) -> &[PluginOpDef] {
    OP_LI
  }

  fn type_li(&self) -> &[PluginTypeDef] {
    TYPE_LI
  }

  fn index_am_li(&self) -> &[PluginIndexAmDef] {
    INDEX_AM_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    DISPATCH_LI.get(func_idx).copied()
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    _arg_li: &[Datum<'_>],
    _host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    Err(PluginErr::NotFound(name.into()))
  }

  fn invoke_set<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    _host: &mut H,
    out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    match name {
      "skeys" => fn_skeys(arg_li, out),
      "svals" => fn_svals(arg_li, out),
      "each" => fn_each(arg_li, out),
      _ => Err(PluginErr::NotFound(name.into())),
    }
  }
}

const fn bin_op(
  symbol: &'static str,
  ret_ty: SqlType,
  right_ty: SqlType,
  func_name: &'static str,
) -> PluginOpDef {
  PluginOpDef::static_binary(symbol, Some(SqlType::Hstore), right_ty, ret_ty, func_name)
}

const fn prefix_op(symbol: &'static str, ret_ty: SqlType, func_name: &'static str) -> PluginOpDef {
  PluginOpDef::static_binary(symbol, None, SqlType::Hstore, ret_ty, func_name)
}
