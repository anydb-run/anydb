//! PostgreSQL `fuzzystrmatch` 1.2 built-in extension.

mod daitch;
mod dmetaphone;
mod levenshtein;
mod metaphone;
mod soundex;

use std::borrow::Cow;

use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginScalarDispatch, PluginSetBuf,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

/// PostgreSQL `fuzzystrmatch` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct FuzzyStrMatchPlugin;

const MANIFEST: PluginManifest = PluginManifest {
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

const FUNC_LI: &[SpiPluginFuncDef] = &[
  fn2("levenshtein"),
  fn5("levenshtein"),
  fn3("levenshtein_less_equal"),
  fn6("levenshtein_less_equal"),
  fn1_text("soundex"),
  fn1_text("text_soundex"),
  fn2("difference"),
  fn1_metaphone(),
  fn1_text("dmetaphone"),
  fn1_text("dmetaphone_alt"),
  fn1_daitch(),
];

/// `metaphone(text, int)` takes an `int4` output cap.
const fn fn1_metaphone() -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar("metaphone", &[SqlType::Text, SqlType::Int4], SqlType::Text)
}

/// `daitch_mokotoff(text)` returns a `text[]` code list.
const fn fn1_daitch() -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar("daitch_mokotoff", &[SqlType::Text], SqlType::TextArray)
}

const fn fn1_text(name: &'static str) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, &[SqlType::Text], SqlType::Text)
}

const fn fn2(name: &'static str) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(name, &[SqlType::Text, SqlType::Text], SqlType::Int4)
}

const fn fn3(name: &'static str) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(
    name,
    &[SqlType::Text, SqlType::Text, SqlType::Int4],
    SqlType::Int4,
  )
}

const fn fn5(name: &'static str) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(
    name,
    &[
      SqlType::Text,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Int4,
    ],
    SqlType::Int4,
  )
}

const fn fn6(name: &'static str) -> SpiPluginFuncDef {
  SpiPluginFuncDef::static_scalar(
    name,
    &[
      SqlType::Text,
      SqlType::Text,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Int4,
      SqlType::Int4,
    ],
    SqlType::Int4,
  )
}

/// Dispatch table aligned by index with [`FUNC_LI`].
const DISPATCH_LI: [PluginScalarDispatch; FUNC_LI.len()] = [
  PluginScalarDispatch::Ptr(levenshtein::fn_levenshtein),
  PluginScalarDispatch::Ptr(levenshtein::fn_levenshtein_cost),
  PluginScalarDispatch::Ptr(levenshtein::fn_levenshtein_less_equal),
  PluginScalarDispatch::Ptr(levenshtein::fn_levenshtein_less_equal_cost),
  PluginScalarDispatch::Ptr(soundex::fn_soundex),
  PluginScalarDispatch::Ptr(soundex::fn_soundex),
  PluginScalarDispatch::Ptr(soundex::fn_difference),
  PluginScalarDispatch::Ptr(metaphone::fn_metaphone),
  PluginScalarDispatch::Ptr(dmetaphone::fn_dmetaphone),
  PluginScalarDispatch::Ptr(dmetaphone::fn_dmetaphone_alt),
  PluginScalarDispatch::Ptr(daitch::fn_daitch_mokotoff),
];

impl PgPlugin for FuzzyStrMatchPlugin {
  fn manifest(&self) -> &PluginManifest {
    &MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    FUNC_LI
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
    _arg_li: &[Datum<'_>],
    _host: &mut H,
    _out: &mut PluginSetBuf,
  ) -> PluginResult<()> {
    Err(PluginErr::NotFound(name.into()))
  }
}
