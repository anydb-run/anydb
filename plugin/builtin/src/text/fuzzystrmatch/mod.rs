//! PostgreSQL `fuzzystrmatch` 1.2 built-in extension.

mod daitch;
mod dmetaphone;
mod levenshtein;
mod metaphone;
mod soundex;

use core::marker::PhantomData;
use std::borrow::Cow;

use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginScalarDispatch, PluginSetBuf, ScalarPluginFnPtr,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

use crate::dispatch::{GenericScalarFnPtr, invoke_scalar_by_table, scalar_dispatch_ptr};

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
  SpiPluginFuncDef::static_scalar("difference", &[SqlType::Text, SqlType::Text], SqlType::Int4),
  SpiPluginFuncDef::static_scalar("metaphone", &[SqlType::Text, SqlType::Int4], SqlType::Text),
  SpiPluginFuncDef::static_scalar("dmetaphone", &[SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar("dmetaphone_alt", &[SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar("daitch_mokotoff", &[SqlType::Text], SqlType::TextArray),
];

struct FuzzyTable<H: ?Sized>(PhantomData<fn(&mut H)>);

impl<H: PluginHost + ?Sized> FuzzyTable<H> {
  const PTR_LI: [GenericScalarFnPtr<H>; FUZZY_FUNC_LI.len()] = [
    levenshtein::fn_levenshtein::<H>,
    levenshtein::fn_levenshtein_cost::<H>,
    levenshtein::fn_levenshtein_less_equal::<H>,
    levenshtein::fn_levenshtein_less_equal_cost::<H>,
    soundex::fn_soundex::<H>,
    soundex::fn_soundex::<H>,
    soundex::fn_difference::<H>,
    metaphone::fn_metaphone::<H>,
    dmetaphone::fn_dmetaphone::<H>,
    dmetaphone::fn_dmetaphone_alt::<H>,
    daitch::fn_daitch_mokotoff::<H>,
  ];
}

const FUZZY_DYN_PTR_LI: [ScalarPluginFnPtr; FUZZY_FUNC_LI.len()] = [
  |a, h| levenshtein::fn_levenshtein(a, h),
  |a, h| levenshtein::fn_levenshtein_cost(a, h),
  |a, h| levenshtein::fn_levenshtein_less_equal(a, h),
  |a, h| levenshtein::fn_levenshtein_less_equal_cost(a, h),
  |a, h| soundex::fn_soundex(a, h),
  |a, h| soundex::fn_soundex(a, h),
  |a, h| soundex::fn_difference(a, h),
  |a, h| metaphone::fn_metaphone(a, h),
  |a, h| dmetaphone::fn_dmetaphone(a, h),
  |a, h| dmetaphone::fn_dmetaphone_alt(a, h),
  |a, h| daitch::fn_daitch_mokotoff(a, h),
];

impl PgPlugin for FuzzyStrMatchPlugin {
  fn manifest(&self) -> &PluginManifest {
    &FUZZY_MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    FUZZY_FUNC_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    scalar_dispatch_ptr(&FUZZY_DYN_PTR_LI, func_idx)
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    invoke_scalar_by_table(FUZZY_FUNC_LI, &FuzzyTable::<H>::PTR_LI, name, arg_li, host)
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
