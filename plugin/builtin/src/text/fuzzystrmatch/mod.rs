//! PostgreSQL `fuzzystrmatch` 1.2 built-in extension.

mod daitch;
mod dmetaphone;
mod levenshtein;
mod metaphone;
mod soundex;

use anydb_base::SqlType;
use anydb_plugin_spi::{PgPlugin, PluginFuncDef, PluginManifest};

/// PostgreSQL `fuzzystrmatch` built-in extension provider.
#[derive(Debug, Clone, Copy, Default)]
pub struct FuzzyStrMatchPlugin;

impl PgPlugin for FuzzyStrMatchPlugin {
  fn manifest(&self) -> PluginManifest {
    PluginManifest {
      name: String::from("fuzzystrmatch"),
      default_version: String::from("1.2"),
      comment: String::from("determine similarities and distance between strings"),
      relocatable: true,
      superuser: false,
      schema: None,
      require_li: Vec::new(),
      module_pathname: None,
      feature_name: Some("fuzzystrmatch"),
    }
  }

  fn func_li(&self) -> &'static [PluginFuncDef] {
    thread_local! {
      static LI: &'static [PluginFuncDef] = Box::leak(vec![
      PluginFuncDef::scalar_fn(
        "levenshtein",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Int4,
        levenshtein::fn_levenshtein,
      ),
      PluginFuncDef::scalar_fn(
        "levenshtein",
        vec![
          SqlType::Text,
          SqlType::Text,
          SqlType::Int4,
          SqlType::Int4,
          SqlType::Int4,
        ],
        SqlType::Int4,
        levenshtein::fn_levenshtein_cost,
      ),
      PluginFuncDef::scalar_fn(
        "levenshtein_less_equal",
        vec![SqlType::Text, SqlType::Text, SqlType::Int4],
        SqlType::Int4,
        levenshtein::fn_levenshtein_less_equal,
      ),
      PluginFuncDef::scalar_fn(
        "levenshtein_less_equal",
        vec![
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
      PluginFuncDef::scalar_fn(
        "soundex",
        vec![SqlType::Text],
        SqlType::Text,
        soundex::fn_soundex,
      ),
      PluginFuncDef::scalar_fn(
        "text_soundex",
        vec![SqlType::Text],
        SqlType::Text,
        soundex::fn_soundex,
      ),
      PluginFuncDef::scalar_fn(
        "difference",
        vec![SqlType::Text, SqlType::Text],
        SqlType::Int4,
        soundex::fn_difference,
      ),
      PluginFuncDef::scalar_fn(
        "metaphone",
        vec![SqlType::Text, SqlType::Int4],
        SqlType::Text,
        metaphone::fn_metaphone,
      ),
      PluginFuncDef::scalar_fn(
        "dmetaphone",
        vec![SqlType::Text],
        SqlType::Text,
        dmetaphone::fn_dmetaphone,
      ),
      PluginFuncDef::scalar_fn(
        "dmetaphone_alt",
        vec![SqlType::Text],
        SqlType::Text,
        dmetaphone::fn_dmetaphone_alt,
      ),
      PluginFuncDef::scalar_fn(
        "daitch_mokotoff",
        vec![SqlType::Text],
        SqlType::TextArray,
        daitch::fn_daitch_mokotoff,
      ),
    ].into_boxed_slice());
    }
    LI.with(|li| *li)
  }
}
