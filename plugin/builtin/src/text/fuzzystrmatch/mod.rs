//! PostgreSQL `fuzzystrmatch` 1.2 built-in extension.

mod daitch;
mod dmetaphone;
mod levenshtein;
mod metaphone;
mod soundex;

use std::borrow::Cow;

use anydb_plugin_core::{PgPlugin, PluginFuncDef, PluginManifest, PluginSpec};
use anydb_spi_type::SqlType;

/// PostgreSQL `fuzzystrmatch` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct FuzzyStrMatchPlugin;

impl PgPlugin for FuzzyStrMatchPlugin {
  fn spec(&self) -> PluginSpec {
    let manifest = PluginManifest {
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
    PluginSpec::new(manifest).with_func_li({
      const LI: &[PluginFuncDef] = &[
        PluginFuncDef::static_scalar(
          "levenshtein",
          &[SqlType::Text, SqlType::Text],
          SqlType::Int4,
          levenshtein::fn_levenshtein,
        ),
        PluginFuncDef::static_scalar(
          "levenshtein",
          &[
            SqlType::Text,
            SqlType::Text,
            SqlType::Int4,
            SqlType::Int4,
            SqlType::Int4,
          ],
          SqlType::Int4,
          levenshtein::fn_levenshtein_cost,
        ),
        PluginFuncDef::static_scalar(
          "levenshtein_less_equal",
          &[SqlType::Text, SqlType::Text, SqlType::Int4],
          SqlType::Int4,
          levenshtein::fn_levenshtein_less_equal,
        ),
        PluginFuncDef::static_scalar(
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
          levenshtein::fn_levenshtein_less_equal_cost,
        ),
        PluginFuncDef::static_scalar(
          "soundex",
          &[SqlType::Text],
          SqlType::Text,
          soundex::fn_soundex,
        ),
        PluginFuncDef::static_scalar(
          "text_soundex",
          &[SqlType::Text],
          SqlType::Text,
          soundex::fn_soundex,
        ),
        PluginFuncDef::static_scalar(
          "difference",
          &[SqlType::Text, SqlType::Text],
          SqlType::Int4,
          soundex::fn_difference,
        ),
        PluginFuncDef::static_scalar(
          "metaphone",
          &[SqlType::Text, SqlType::Int4],
          SqlType::Text,
          metaphone::fn_metaphone,
        ),
        PluginFuncDef::static_scalar(
          "dmetaphone",
          &[SqlType::Text],
          SqlType::Text,
          dmetaphone::fn_dmetaphone,
        ),
        PluginFuncDef::static_scalar(
          "dmetaphone_alt",
          &[SqlType::Text],
          SqlType::Text,
          dmetaphone::fn_dmetaphone_alt,
        ),
        PluginFuncDef::static_scalar(
          "daitch_mokotoff",
          &[SqlType::Text],
          SqlType::TextArray,
          daitch::fn_daitch_mokotoff,
        ),
      ];
      LI.to_vec()
    })
  }
}
