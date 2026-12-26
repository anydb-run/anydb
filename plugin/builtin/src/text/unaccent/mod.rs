//! PostgreSQL `unaccent` text search dictionary extension.
//!
//! Accent removal delegates directly to [`unaccent_rule::strip_accent`], so
//! Hangul, kana, Cyrillic and Indic text is left untouched instead of being
//! decomposed by runtime NFD.

use core::marker::PhantomData;
use std::borrow::Cow;

use anydb_plugin_core::{arity_err, datum_str, plugin_err, sqlstate::SQLSTATE_UNDEFINED_OBJECT};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginScalarDispatch, PluginSetBuf, ScalarPluginFnPtr,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

use crate::dispatch::{GenericScalarFnPtr, invoke_scalar_by_table, scalar_dispatch_ptr};

/// PostgreSQL `unaccent` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnaccentPlugin;

const UNACCENT_MANIFEST: PluginManifest = PluginManifest {
  name: Cow::Borrowed("unaccent"),
  default_version: Cow::Borrowed("1.1"),
  comment: Cow::Borrowed("text search dictionary that removes accents"),
  relocatable: true,
  superuser: false,
  schema: None,
  require_li: Cow::Borrowed(&[]),
  module_pathname: None,
  feature_name: Some("unaccent"),
};

const UNACCENT_FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar("unaccent", &[SqlType::Text], SqlType::Text),
  SpiPluginFuncDef::static_scalar("unaccent", &[SqlType::Text, SqlType::Text], SqlType::Text),
];

struct UnaccentTable<H: ?Sized>(PhantomData<fn(&mut H)>);

impl<H: PluginHost + ?Sized> UnaccentTable<H> {
  const PTR_LI: [GenericScalarFnPtr<H>; UNACCENT_FUNC_LI.len()] =
    [fn_unaccent::<H>, fn_unaccent_dict::<H>];
}

const UNACCENT_DYN_PTR_LI: [ScalarPluginFnPtr; UNACCENT_FUNC_LI.len()] =
  [|a, h| fn_unaccent(a, h), |a, h| fn_unaccent_dict(a, h)];

impl PgPlugin for UnaccentPlugin {
  fn manifest(&self) -> &PluginManifest {
    &UNACCENT_MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    UNACCENT_FUNC_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    scalar_dispatch_ptr(&UNACCENT_DYN_PTR_LI, func_idx)
  }

  fn invoke_scalar<H: PluginHost + ?Sized>(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut H,
  ) -> PluginResult<OwnedDatum> {
    invoke_scalar_by_table(
      UNACCENT_FUNC_LI,
      &UnaccentTable::<H>::PTR_LI,
      name,
      arg_li,
      host,
    )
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

/// Applies accent stripping without copying the input slice before modification.
fn strip_accent_datum(input: &Datum<'_>) -> PluginResult<OwnedDatum> {
  let text = datum_str(input)?;
  match unaccent_rule::strip_accent(text) {
    Cow::Borrowed(borrowed) => Ok(OwnedDatum::Text(borrowed.into())),
    Cow::Owned(value) => Ok(OwnedDatum::Text(value.into())),
  }
}

fn fn_unaccent<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [input] = arg_li else {
    return Err(arity_err("unaccent", arg_li.len()));
  };
  strip_accent_datum(input)
}

fn fn_unaccent_dict<H: PluginHost + ?Sized>(
  arg_li: &[Datum<'_>],
  _host: &mut H,
) -> PluginResult<OwnedDatum> {
  let [dict, input] = arg_li else {
    return Err(arity_err("unaccent", arg_li.len()));
  };
  let Datum::Text(name) = dict else {
    return Err(plugin_err(
      SQLSTATE_UNDEFINED_OBJECT,
      "text search dictionary does not exist",
    ));
  };
  if !name.eq_ignore_ascii_case("unaccent") && !name.eq_ignore_ascii_case("public.unaccent") {
    return Err(plugin_err(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("text search dictionary \"{name}\" does not exist"),
    ));
  }
  strip_accent_datum(input)
}
