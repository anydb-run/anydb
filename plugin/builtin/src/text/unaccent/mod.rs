//! PostgreSQL `unaccent` text search dictionary extension.
//!
//! Accent removal is a single static lookup over the full upstream
//! `unaccent.rules` table (see `table.rs`), so Hangul, kana, Cyrillic and Indic
//! text is left untouched instead of being decomposed by runtime NFD.

mod table;

use std::borrow::Cow;

use anydb_base::{OwnedDatum, SQLSTATE_UNDEFINED_OBJECT, SqlType};
use anydb_plugin_spi::{
  PgPlugin, PluginFuncDef, PluginHost, PluginManifest, Result, arity_err, datum_str, plugin_err,
};

/// PostgreSQL `unaccent` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct UnaccentPlugin;

impl PgPlugin for UnaccentPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("unaccent"),
      default_version: String::from("1.1"),
      comment: String::from("text search dictionary that removes accents"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: Some("unaccent"),
    }
  }

  fn func_li(&self) -> &'static [PluginFuncDef] {
    thread_local! {
      static LI: &'static [PluginFuncDef] = Box::leak(vec![
      PluginFuncDef::scalar_fn("unaccent", vec![SqlType::Text], SqlType::Text, fn_unaccent),
      PluginFuncDef::scalar_fn(
        "unaccent",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Text,
        fn_unaccent_dict,
      ),
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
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
  let name = dict.as_str();
  if !name.eq_ignore_ascii_case("unaccent") && !name.eq_ignore_ascii_case("public.unaccent") {
    return Err(plugin_err(
      SQLSTATE_UNDEFINED_OBJECT,
      format!("text search dictionary \"{name}\" does not exist"),
    ));
  }
  strip_accent_datum(input)
}
