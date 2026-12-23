//! PostgreSQL `unaccent` text search dictionary extension.
//!
//! Accent removal is a single static lookup over the full upstream
//! `unaccent.rules` table (see `table.rs`), so Hangul, kana, Cyrillic and Indic
//! text is left untouched instead of being decomposed by runtime NFD.

mod table;

use std::borrow::Cow;

use anydb_plugin_core::{
  PgPlugin, PluginFuncDef, PluginHost, PluginManifest, PluginSpec, Result, arity_err, datum_str,
  plugin_err, sqlstate::SQLSTATE_UNDEFINED_OBJECT,
};
use anydb_spi_type::{OwnedDatum, SqlType};

/// PostgreSQL `unaccent` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnaccentPlugin;

impl PgPlugin for UnaccentPlugin {
  fn spec(&self) -> PluginSpec {
    let manifest = PluginManifest {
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
    PluginSpec::new(manifest).with_func_li({
      const LI: &[PluginFuncDef] = &[
        PluginFuncDef::static_scalar("unaccent", &[SqlType::Text], SqlType::Text, fn_unaccent),
        PluginFuncDef::static_scalar(
          "unaccent",
          &[SqlType::Text, SqlType::Text],
          SqlType::Text,
          fn_unaccent_dict,
        ),
      ];
      LI.to_vec()
    })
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

/// Clones the input text datum when the source already owns it.
fn text_datum(input: &OwnedDatum, text: &str) -> OwnedDatum {
  match input {
    OwnedDatum::Text(value) => OwnedDatum::Text(value.clone()),
    _ => OwnedDatum::Text(text.into()),
  }
}

/// Applies accent stripping while borrowing the original datum when possible.
fn strip_accent_datum(input: &OwnedDatum) -> Result<OwnedDatum> {
  let text = datum_str(input)?;
  match strip_accent(text) {
    Cow::Borrowed(_) => Ok(text_datum(input, text)),
    Cow::Owned(value) => Ok(OwnedDatum::Text(value.into())),
  }
}

fn fn_unaccent(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [input] = arg_li else {
    return Err(arity_err("unaccent", arg_li.len()));
  };
  strip_accent_datum(input)
}

fn fn_unaccent_dict(arg_li: &[OwnedDatum], _host: &mut dyn PluginHost) -> Result<OwnedDatum> {
  let [dict, input] = arg_li else {
    return Err(arity_err("unaccent", arg_li.len()));
  };
  let OwnedDatum::Text(dict) = dict else {
    return Err(plugin_err(
      SQLSTATE_UNDEFINED_OBJECT,
      "text search dictionary does not exist",
    ));
  };
  let name = dict.as_ref();
  if !name.eq_ignore_ascii_case("unaccent") && !name.eq_ignore_ascii_case("public.unaccent") {
    return Err(plugin_err(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("text search dictionary \"{name}\" does not exist"),
    ));
  }
  strip_accent_datum(input)
}
