//! PostgreSQL `fuzzystrmatch` 1.2 built-in extension.

mod daitch;
mod dmetaphone;
mod levenshtein;
mod metaphone;
mod soundex;

use std::borrow::Cow;

use anydb_plugin_core::{arity_err, ascii_lower};
use anydb_spi_plugin::{
  PgPlugin,
  PluginErr,
  PluginHost,
  PluginManifest,
  PluginScalarDispatch,
  PluginResult,
  ScalarPluginFnPtr,
  PluginFuncDef as SpiPluginFuncDef,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

/// PostgreSQL `fuzzystrmatch` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct FuzzyStrMatchPlugin;

const FUZZY_MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("fuzzystrmatch"),
  default_version: Cow::Borrowed("1.2"),
  comment: Cow::Borrowed("determine similarities and distance between strings"),
  relocatable: true,
  superuser: false,
  schema: None,
  require_li: Cow::Borrowed(&[]),
  module_pathname: None,
  feature_name: Some("fuzzystrmatch"),
};

const FUZZY_FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar(
    "levenshtein",
    &[SqlType::Text, SqlType::Text],
    SqlType::Int4,
  ),
  SpiPluginFuncDef::static_scalar(
    "levenshtein",
    &[
      SqlType::Text,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Int4,
    ],
    SqlType::Int4,
  ),
  SpiPluginFuncDef::static_scalar(
    "levenshtein_less_equal",
    &[SqlType::Text, SqlType::Text, SqlType::Int4],
    SqlType::Int4,
  ),
  SpiPluginFuncDef::static_scalar(
    "levenshtein_less_equal",
    &[
      SqlType::Text,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Int4,
    ],
    SqlType::Int4,
  ),
  SpiPluginFuncDef::static_scalar("soundex", &[SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar("text_soundex", &[SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar(
    "difference",
    &[SqlType::Text, SqlType::Text],
    SqlType::Int4,
  ),
  SpiPluginFuncDef::static_scalar(
    "metaphone",
    &[SqlType::Text, SqlType::Int4],
    SqlType::Text,
  ),
  SpiPluginFuncDef::static_scalar("dmetaphone", &[SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar("dmetaphone_alt", &[SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar("daitch_mokotoff", &[SqlType::Text], SqlType::TextArray),
];

const FUZZY_PTR_LI: [ScalarPluginFnPtr; FUZZY_FUNC_LI.len()] = [
  levenshtein::fn_levenshtein,
  levenshtein::fn_levenshtein_cost,
  levenshtein::fn_levenshtein_less_equal,
  levenshtein::fn_levenshtein_less_equal_cost,
  soundex::fn_soundex,
  soundex::fn_soundex,
  soundex::fn_difference,
  metaphone::fn_metaphone,
  dmetaphone::fn_dmetaphone,
  dmetaphone::fn_dmetaphone_alt,
  daitch::fn_daitch_mokotoff,
];

impl PgPlugin for FuzzyStrMatchPlugin {
  fn manifest(&self) -> &PluginManifest {
    &FUZZY_MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    FUZZY_FUNC_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    FUZZY_PTR_LI
      .get(func_idx)
      .copied()
      .map(PluginScalarDispatch::Ptr)
  }

  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    match ascii_lower(name).as_ref() {
      "levenshtein" => match arg_li.len() {
        2 => levenshtein::fn_levenshtein(arg_li, host),
        5 => levenshtein::fn_levenshtein_cost(arg_li, host),
        len => Err(arity_err("levenshtein", len)),
      },
      "levenshtein_less_equal" => match arg_li.len() {
        3 => levenshtein::fn_levenshtein_less_equal(arg_li, host),
        6 => levenshtein::fn_levenshtein_less_equal_cost(arg_li, host),
        len => Err(arity_err("levenshtein_less_equal", len)),
      },
      "soundex" | "text_soundex" => soundex::fn_soundex(arg_li, host),
      "difference" => soundex::fn_difference(arg_li, host),
      "metaphone" => metaphone::fn_metaphone(arg_li, host),
      "dmetaphone" => dmetaphone::fn_dmetaphone(arg_li, host),
      "dmetaphone_alt" => dmetaphone::fn_dmetaphone_alt(arg_li, host),
      "daitch_mokotoff" => daitch::fn_daitch_mokotoff(arg_li, host),
      _ => Err(PluginErr::NotFound(name.into())),
    }
  }

  fn invoke_set(
    &self,
    name: &str,
    _arg_li: &[OwnedDatum],
    _host: &mut dyn PluginHost,
  ) -> PluginResult<Vec<Vec<OwnedDatum>>> {
    Err(PluginErr::NotFound(name.into()))
  }
}
