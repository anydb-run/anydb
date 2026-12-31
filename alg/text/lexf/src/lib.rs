#![forbid(unsafe_code)]

//! Zero-unsafe multilingual morphological expander and query normalizer (`lexf`).
//!
//! Designed to pair with `mcut` in `CutMode::Search` for PostgreSQL-compatible
//! full-text indexing and querying: every token expands to its lowercased canonical
//! surface form plus algorithmic morphological roots/variants (for example `"Cuting"`
//! -> `["cuting", "cut", "cute"]`, `"Cutting"` -> `["cutting", "cut"]`,
//! `"數據庫"` -> `["數據庫", "数据库"]`, `"1,000.50"` -> `["1,000.50", "1000.50", "1000.5"]`).

mod expand;
mod lang;
mod norm;
mod num;
mod script;
mod seen;
mod stem;
mod table_gen;

pub use lang::{LangHint, detect_lang};

use crate::{expand::Buf, seen::Seen};

/// Maximum number of morphological variants emitted for a single token by default.
pub const DEFAULT_MAX_FORM: usize = 6;

/// Expansion depth applied to each token.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub enum Mode {
  /// Normalize case, width, digits, numeric variants, CJK Trad->Simp, Katakana->Hiragana,
  /// diacritics, German digraphs, and 2-part hyphen joins without stemming.
  ///
  /// Use for prefix queries (`'cutin':*`) and exact quoted phrases.
  Norm,
  /// Emit normalized forms plus algorithmic stems for cross-inflection recall.
  #[default]
  NormAndStem,
}

/// Morphological expansion configuration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct LexConfig {
  /// Language hint, or [`LangHint::Auto`] to classify by script and word cues.
  pub lang: LangHint,
  /// Maximum distinct forms emitted per token.
  pub max_form: usize,
  /// Normalization only, or normalization plus stemming.
  pub mode: Mode,
}

impl Default for LexConfig {
  fn default() -> Self {
    Self {
      lang: LangHint::Auto,
      max_form: DEFAULT_MAX_FORM,
      mode: Mode::NormAndStem,
    }
  }
}

/// Reusable working buffers eliminating per-token heap churn on hot paths.
#[derive(Debug, Default, Clone)]
pub struct Scratch {
  surface: String,
  buf: Buf,
  seen: Seen,
}

impl Scratch {
  /// Creates empty scratch buffers.
  pub fn new() -> Self {
    Self::default()
  }
}

/// Expands one segmented token into `0..=cfg.max_form` distinct normalized (and stemmed) forms.
///
/// The normalized lowercased surface form is always emitted first when non-empty.
pub fn expand_each(token: &str, cfg: LexConfig, scratch: &mut Scratch, mut emit: impl FnMut(&str)) {
  expand::run(token, cfg, scratch, &mut emit);
}

/// Convenience allocating wrapper around [`expand_each`].
pub fn expand(token: &str, cfg: LexConfig) -> Vec<String> {
  let mut out = Vec::new();
  expand_each(token, cfg, &mut Scratch::new(), |form| {
    out.push(form.to_owned())
  });
  out
}
