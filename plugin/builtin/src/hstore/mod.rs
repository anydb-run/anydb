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

use std::borrow::Cow;

use anydb_plugin_core::{
  PgPlugin, PluginFuncDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginOutCol,
  PluginSpec, PluginTypeDef,
};
use anydb_spi_type::SqlType;

use crate::hstore::{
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
};

/// PostgreSQL `null_value_not_allowed` (`22004`).
pub(crate) const SQLSTATE_NULL_VALUE_NOT_ALLOWED: &str = "22004";
/// PostgreSQL `array_subscript_error` (`2202E`).
pub(crate) const SQLSTATE_ARRAY_SUBSCRIPT_ERROR: &str = "2202E";

/// PostgreSQL `hstore` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct HstorePlugin;

impl PgPlugin for HstorePlugin {
  fn spec(&self) -> PluginSpec {
    let manifest = PluginManifest {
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
    let type_li = {
      const LI: &[PluginTypeDef] = &[PluginTypeDef::static_def(
        "hstore",
        SqlType::Text,
        false,
        Some("hstore_in"),
        Some("hstore_out"),
      )];
      LI.to_vec()
    };

    let func_li = {
      const EACH_COLS: &[PluginOutCol] = &[
        PluginOutCol::static_def("key", SqlType::Text),
        PluginOutCol::static_def("value", SqlType::Text),
      ];
      const LI: &[PluginFuncDef] = &[
        PluginFuncDef::static_scalar("hstore_in", &[SqlType::Text], SqlType::Text, fn_hstore_in),
        PluginFuncDef::static_scalar("hstore_out", &[SqlType::Text], SqlType::Text, fn_hstore_out),
        // `hstore(text, text)` is CALLED ON NULL INPUT: a NULL key yields SQL
        // NULL while a NULL value yields `key=>NULL`.
        PluginFuncDef::static_scalar(
          "hstore",
          &[SqlType::Text, SqlType::Text],
          SqlType::Text,
          fn_hstore_kv,
        )
        .with_strict(false),
        PluginFuncDef::static_scalar("hstore", &[SqlType::AnyArray], SqlType::Text, fn_hstore_arr),
        PluginFuncDef::static_scalar("akeys", &[SqlType::Text], SqlType::AnyArray, fn_akeys),
        PluginFuncDef::static_scalar("avals", &[SqlType::Text], SqlType::AnyArray, fn_avals),
        PluginFuncDef::static_set("skeys", &[SqlType::Text], SqlType::Text, fn_skeys),
        PluginFuncDef::static_set("svals", &[SqlType::Text], SqlType::Text, fn_svals),
        PluginFuncDef::static_set_cols(
          "each",
          &[SqlType::Text],
          SqlType::Text,
          EACH_COLS,
          fn_each,
        ),
        PluginFuncDef::static_scalar(
          "hstore_to_json",
          &[SqlType::Text],
          SqlType::Json,
          fn_hstore_to_json,
        ),
        PluginFuncDef::static_scalar(
          "hstore_to_json_loose",
          &[SqlType::Text],
          SqlType::Json,
          fn_hstore_to_json_loose,
        ),
        PluginFuncDef::static_scalar(
          "hstore_to_jsonb",
          &[SqlType::Text],
          SqlType::Jsonb,
          fn_hstore_to_jsonb,
        ),
        PluginFuncDef::static_scalar(
          "hstore_to_jsonb_loose",
          &[SqlType::Text],
          SqlType::Jsonb,
          fn_hstore_to_jsonb_loose,
        ),
        PluginFuncDef::static_scalar(
          "exist",
          &[SqlType::Text, SqlType::Text],
          SqlType::Bool,
          fn_exist,
        ),
        PluginFuncDef::static_scalar(
          "defined",
          &[SqlType::Text, SqlType::Text],
          SqlType::Bool,
          fn_defined,
        ),
        PluginFuncDef::static_scalar(
          "delete",
          &[SqlType::Text, SqlType::Text],
          SqlType::Text,
          fn_delete,
        ),
        PluginFuncDef::static_scalar(
          "slice",
          &[SqlType::Text, SqlType::AnyArray],
          SqlType::Text,
          fn_slice,
        ),
        PluginFuncDef::static_scalar(
          "slice_array",
          &[SqlType::Text, SqlType::AnyArray],
          SqlType::AnyArray,
          fn_slice_array,
        ),
        PluginFuncDef::static_scalar(
          "fetchval",
          &[SqlType::Text, SqlType::Text],
          SqlType::Text,
          fn_fetchval,
        ),
        PluginFuncDef::static_scalar(
          "exists_any",
          &[SqlType::Text, SqlType::AnyArray],
          SqlType::Bool,
          fn_exists_any,
        ),
        PluginFuncDef::static_scalar(
          "exists_all",
          &[SqlType::Text, SqlType::AnyArray],
          SqlType::Bool,
          fn_exists_all,
        ),
        PluginFuncDef::static_scalar(
          "hs_contains",
          &[SqlType::Text, SqlType::Text],
          SqlType::Bool,
          fn_hs_contains,
        ),
        PluginFuncDef::static_scalar(
          "hs_contained",
          &[SqlType::Text, SqlType::Text],
          SqlType::Bool,
          fn_hs_contained,
        ),
        PluginFuncDef::static_scalar(
          "hs_concat",
          &[SqlType::Text, SqlType::Text],
          SqlType::Text,
          fn_hs_concat,
        ),
        PluginFuncDef::static_scalar(
          "hstore_to_array",
          &[SqlType::Text],
          SqlType::AnyArray,
          fn_hstore_to_array,
        ),
        PluginFuncDef::static_scalar(
          "hstore_to_matrix",
          &[SqlType::Text],
          SqlType::AnyArray,
          fn_hstore_to_matrix,
        ),
      ];
      LI.to_vec()
    };

    let op_li = {
      const LI: &[PluginOpDef] = &[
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
      LI.to_vec()
    };

    let index_am_li = {
      const GIN: &[Cow<'static, str>] = &[Cow::Borrowed("gin_hstore_ops")];
      const GIST: &[Cow<'static, str>] = &[Cow::Borrowed("gist_hstore_ops")];
      const LI: &[PluginIndexAmDef] = &[
        PluginIndexAmDef::static_def("gin", GIN),
        PluginIndexAmDef::static_def("gist", GIST),
      ];
      LI.to_vec()
    };

    PluginSpec::new(manifest)
      .with_type_li(type_li)
      .with_func_li(func_li)
      .with_op_li(op_li)
      .with_index_am_li(index_am_li)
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
