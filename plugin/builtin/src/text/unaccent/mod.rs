//! PostgreSQL `unaccent` text search dictionary extension.
//!
//! Accent removal delegates directly to [`unaccent_rule::strip_accent`], so
//! Hangul, kana, Cyrillic and Indic text is left untouched instead of being
//! decomposed by runtime NFD. Both `unaccent(text)` and
//! `unaccent(regdictionary, text)` ship `STABLE` like `unaccent--1.1.sql`.

use std::borrow::Cow;

use anydb_plugin_core::{SQLSTATE_UNDEFINED_OBJECT, args, plugin_err, text};
use anydb_spi_plugin::{
  PgPlugin, PluginErr, PluginFuncDef as SpiPluginFuncDef, PluginHost, PluginManifest, PluginResult,
  PluginScalarDispatch, PluginSetBuf, PluginVolatility,
};
use anydb_spi_type::{Datum, OwnedDatum, SqlType};

/// PostgreSQL `unaccent` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnaccentPlugin;

const MANIFEST: PluginManifest = PluginManifest {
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

const FUNC_LI: &[SpiPluginFuncDef] = &[
  SpiPluginFuncDef::static_scalar("unaccent", &[SqlType::Text], SqlType::Text)
    .with_volatility(PluginVolatility::Stable),
  SpiPluginFuncDef::static_scalar("unaccent", &[SqlType::Text, SqlType::Text], SqlType::Text)
    .with_volatility(PluginVolatility::Stable),
];

/// Dispatch table aligned by index with [`FUNC_LI`].
const DISPATCH_LI: [PluginScalarDispatch; FUNC_LI.len()] = [
  PluginScalarDispatch::Ptr(fn_unaccent),
  PluginScalarDispatch::Ptr(fn_unaccent_dict),
];

impl PgPlugin for UnaccentPlugin {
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

/// Applies accent stripping without copying the input slice before modification.
fn strip_accent_datum(input: &str) -> OwnedDatum {
  match unaccent_rule::strip_accent(input) {
    Cow::Borrowed(borrowed) => OwnedDatum::Text(borrowed.into()),
    Cow::Owned(value) => OwnedDatum::Text(value.into()),
  }
}

/// `unaccent(text)`: the one-argument wrapper uses the built-in rules.
fn fn_unaccent(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [input] = args::<1>(arg_li)?;
  Ok(strip_accent_datum(text(input)?))
}

/// `unaccent(regdictionary, text)`: only the `unaccent` dictionary is known.
fn fn_unaccent_dict(arg_li: &[Datum<'_>]) -> PluginResult<OwnedDatum> {
  let [dict, input] = args::<2>(arg_li)?;
  let name = text(dict)?;
  if !is_unaccent_dict(name) {
    return Err(plugin_err(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("text search dictionary \"{name}\" does not exist"),
    ));
  }
  Ok(strip_accent_datum(text(input)?))
}

/// Whether `name` identifies the built-in `unaccent` dictionary. The extension
/// is relocatable, so any single schema qualifier is accepted; the engine does
/// not expose the installed schema here, and quoted identifiers are unwrapped
/// before comparison.
fn is_unaccent_dict(name: &str) -> bool {
  let (schema, dict) = match name.rsplit_once('.') {
    Some((schema, dict)) => (Some(schema), dict),
    None => (None, name),
  };
  if schema.is_some_and(|qualifier| unquote_ident(qualifier).is_empty()) {
    return false;
  }
  unquote_ident(dict).eq_ignore_ascii_case("unaccent")
}

/// Strips one pair of surrounding double quotes from a SQL identifier.
fn unquote_ident(raw: &str) -> &str {
  raw
    .strip_prefix('"')
    .and_then(|rest| rest.strip_suffix('"'))
    .unwrap_or(raw)
}
