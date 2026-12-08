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

use anydb_base::SqlType;
use anydb_plugin_spi::{
  PgPlugin, PluginFuncDef, PluginIndexAmDef, PluginManifest, PluginOpDef, PluginTypeDef,
};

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
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("hstore"),
      default_version: String::from("1.8"),
      comment: String::from("data type for storing sets of (key, value) pairs"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: Some("hstore"),
    }
  }

  fn type_li(&self) -> &'static [PluginTypeDef] {
    thread_local! {
      static LI: &'static [PluginTypeDef] = Box::leak(vec![PluginTypeDef {
      name: String::from("hstore"),
      base_ty: SqlType::Text,
      case_insensitive: false,
      input_func: Some(String::from("hstore_in")),
      output_func: Some(String::from("hstore_out")),
    }].into_boxed_slice());
    }
    LI.with(|li| *li)
  }

  fn func_li(&self) -> &'static [PluginFuncDef] {
    thread_local! {
      static LI: &'static [PluginFuncDef] = Box::leak(vec![
      PluginFuncDef::scalar_fn(
        "hstore_in",
        vec![SqlType::Text],
        SqlType::Text,
        fn_hstore_in,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_out",
        vec![SqlType::Text],
        SqlType::Text,
        fn_hstore_out,
      ),
      // `hstore(text, text)` is CALLED ON NULL INPUT: a NULL key yields SQL
      // NULL while a NULL value yields `key=>NULL`.
      PluginFuncDef::scalar_fn(
        "hstore",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_hstore_kv,
      )
      .with_strict(false),
      PluginFuncDef::scalar_fn(
        "hstore",
        vec![SqlType::AnyArray],
        SqlType::Text,
        fn_hstore_arr,
      ),
      PluginFuncDef::scalar_fn("akeys", vec![SqlType::Text], SqlType::AnyArray, fn_akeys),
      PluginFuncDef::scalar_fn("avals", vec![SqlType::Text], SqlType::AnyArray, fn_avals),
      PluginFuncDef::set_fn("skeys", vec![SqlType::Text], SqlType::Text, fn_skeys),
      PluginFuncDef::set_fn("svals", vec![SqlType::Text], SqlType::Text, fn_svals),
      PluginFuncDef::set_fn("each", vec![SqlType::Text], SqlType::Text, fn_each).with_out_col_li(
        vec![
          (String::from("key"), SqlType::Text),
          (String::from("value"), SqlType::Text),
        ],
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_json",
        vec![SqlType::Text],
        SqlType::Json,
        fn_hstore_to_json,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_json_loose",
        vec![SqlType::Text],
        SqlType::Json,
        fn_hstore_to_json_loose,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_jsonb",
        vec![SqlType::Text],
        SqlType::Jsonb,
        fn_hstore_to_jsonb,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_jsonb_loose",
        vec![SqlType::Text],
        SqlType::Jsonb,
        fn_hstore_to_jsonb_loose,
      ),
      PluginFuncDef::scalar_fn(
        "exist",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_exist,
      ),
      PluginFuncDef::scalar_fn(
        "defined",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_defined,
      ),
      PluginFuncDef::scalar_fn(
        "delete",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_delete,
      ),
      PluginFuncDef::scalar_fn(
        "slice",
        vec![SqlType::Text, SqlType::AnyArray],
        SqlType::Text,
        fn_slice,
      ),
      PluginFuncDef::scalar_fn(
        "slice_array",
        vec![SqlType::Text, SqlType::AnyArray],
        SqlType::AnyArray,
        fn_slice_array,
      ),
      PluginFuncDef::scalar_fn(
        "fetchval",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_fetchval,
      ),
      PluginFuncDef::scalar_fn(
        "exists_any",
        vec![SqlType::Text, SqlType::AnyArray],
        SqlType::Bool,
        fn_exists_any,
      ),
      PluginFuncDef::scalar_fn(
        "exists_all",
        vec![SqlType::Text, SqlType::AnyArray],
        SqlType::Bool,
        fn_exists_all,
      ),
      PluginFuncDef::scalar_fn(
        "hs_contains",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_hs_contains,
      ),
      PluginFuncDef::scalar_fn(
        "hs_contained",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Bool,
        fn_hs_contained,
      ),
      PluginFuncDef::scalar_fn(
        "hs_concat",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_hs_concat,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_array",
        vec![SqlType::Text],
        SqlType::AnyArray,
        fn_hstore_to_array,
      ),
      PluginFuncDef::scalar_fn(
        "hstore_to_matrix",
        vec![SqlType::Text],
        SqlType::AnyArray,
        fn_hstore_to_matrix,
      ),
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
  }

  fn op_li(&self) -> &'static [PluginOpDef] {
    thread_local! {
      static LI: &'static [PluginOpDef] = Box::leak(vec![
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
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
  }

  fn index_am_li(&self) -> &'static [PluginIndexAmDef] {
    thread_local! {
      static LI: &'static [PluginIndexAmDef] = Box::leak(vec![
      PluginIndexAmDef {
        name: String::from("gin"),
        opclass_li: vec![String::from("gin_hstore_ops")],
      },
      PluginIndexAmDef {
        name: String::from("gist"),
        opclass_li: vec![String::from("gist_hstore_ops")],
      },
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
  }
}

fn bin_op(symbol: &str, right_ty: SqlType, ret_ty: SqlType, func_name: &str) -> PluginOpDef {
  PluginOpDef {
    symbol: symbol.to_owned(),
    left_ty: Some(SqlType::Text),
    right_ty,
    ret_ty,
    func_name: func_name.to_owned(),
  }
}

fn prefix_op(symbol: &str, right_ty: SqlType, ret_ty: SqlType, func_name: &str) -> PluginOpDef {
  PluginOpDef {
    symbol: symbol.to_owned(),
    left_ty: None,
    right_ty,
    ret_ty,
    func_name: func_name.to_owned(),
  }
}
