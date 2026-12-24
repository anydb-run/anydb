//! PostgreSQL `unaccent` text search dictionary extension.
//!
//! Accent removal is a single static lookup over the full upstream
//! `unaccent.rules` table (see `table.rs`), so Hangul, kana, Cyrillic and Indic
//! text is left untouched instead of being decomposed by runtime NFD.

mod table;

use std::borrow::Cow;

use crate::dispatch::{invoke_scalar_by_table, scalar_dispatch_ptr};
use anydb_plugin_core::{
  arity_err,
  datum_str,
  plugin_err,
  sqlstate::SQLSTATE_UNDEFINED_OBJECT,
};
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

const UNACCENT_PTR_LI: [ScalarPluginFnPtr; UNACCENT_FUNC_LI.len()] =
  [fn_unaccent, fn_unaccent_dict];

impl PgPlugin for UnaccentPlugin {
  fn manifest(&self) -> &PluginManifest {
    &UNACCENT_MANIFEST
  }

  fn func_li(&self) -> &[SpiPluginFuncDef] {
    UNACCENT_FUNC_LI
  }

  fn scalar_dispatch(&self, func_idx: usize) -> Option<PluginScalarDispatch> {
    scalar_dispatch_ptr(&UNACCENT_PTR_LI, func_idx)
  }

  fn invoke_scalar(
    &self,
    name: &str,
    arg_li: &[Datum<'_>],
    host: &mut dyn PluginHost,
  ) -> PluginResult<OwnedDatum> {
    invoke_scalar_by_table(UNACCENT_FUNC_LI, &UNACCENT_PTR_LI, name, arg_li, host)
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

/// Replaces accented characters, borrowing the input when nothing changes.
fn strip_accent(input: &str) -> Cow<'_, str> {
  if input.is_ascii() {
    return Cow::Borrowed(input);
  }
  let mut out: Option<String> = None;
  for (idx, ch) in input.char_indices() {
    match table::lookup(ch) {
      Some(replacement) => {
        let buffer = out.get_or_insert_with(|| {
          let mut buffer = String::with_capacity(input.len());
          buffer.push_str(&input[..idx]);
          buffer
        });
        buffer.push_str(replacement);
      }
      None => {
        if let Some(buffer) = out.as_mut() {
          buffer.push(ch);
        }
      }
    }
  }
  out.map_or(Cow::Borrowed(input), Cow::Owned)
}

/// Applies accent stripping without copying the input slice before modification.
fn strip_accent_datum(input: &Datum<'_>) -> PluginResult<OwnedDatum> {
  let text = datum_str(input)?;
  match strip_accent(text) {
    Cow::Borrowed(borrowed) => Ok(OwnedDatum::Text(borrowed.into())),
    Cow::Owned(value) => Ok(OwnedDatum::Text(value.into())),
  }
}

fn fn_unaccent(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
  let [input] = arg_li else {
    return Err(arity_err("unaccent", arg_li.len()));
  };
  strip_accent_datum(input)
}

fn fn_unaccent_dict(arg_li: &[Datum<'_>], _host: &mut dyn PluginHost) -> PluginResult<OwnedDatum> {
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
