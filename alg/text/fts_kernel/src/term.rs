//! Query term expansion into normalized lexeme alternatives.

use lexf::{LexConfig, Mode, Scratch, expand_each};

use crate::{
  TsConfig,
  config::{is_cfg_stopword, normalize_lexeme_with},
  query::TsQuery,
};

/// Outcome of expanding one query term.
pub(crate) enum TermExpand {
  /// The normalized surface is a stop word and contributes no operand.
  Stopword,
  /// The term yielded no normalized form.
  Empty,
  /// The expanded query operand.
  Query(TsQuery),
}

impl TermExpand {
  /// Extracts the query operand, if any.
  pub(crate) fn into_query(self) -> Option<TsQuery> {
    match self {
      Self::Query(query) => Some(query),
      Self::Stopword | Self::Empty => None,
    }
  }
}

/// Expands one raw term into a lexeme, prefix or alternative-form operand.
pub(crate) fn expand_query_term(
  term: &str,
  cfg: TsConfig,
  lex_cfg: LexConfig,
  prefix_only: bool,
  scratch: &mut Scratch,
) -> TermExpand {
  if prefix_only {
    expand_forms(
      term,
      cfg,
      LexConfig {
        mode: Mode::Norm,
        ..lex_cfg
      },
      false,
      TsQuery::Prefix,
      scratch,
    )
  } else {
    expand_forms(
      term,
      cfg,
      LexConfig {
        mode: Mode::NormAndStem,
        ..lex_cfg
      },
      true,
      TsQuery::Lexeme,
      scratch,
    )
  }
}

/// Normalizes and expands `term` under `lex_cfg`, building leaves with `build`.
fn expand_forms(
  term: &str,
  cfg: TsConfig,
  lex_cfg: LexConfig,
  check_stopword: bool,
  build: fn(hipstr::LocalHipStr<'static>) -> TsQuery,
  scratch: &mut Scratch,
) -> TermExpand {
  if cfg == TsConfig::Simple {
    let norm = normalize_lexeme_with(term, scratch);
    return if norm.is_empty() {
      TermExpand::Empty
    } else {
      TermExpand::Query(build(norm))
    };
  }
  let mut single: Option<TsQuery> = None;
  let mut alt_li: Option<Vec<TsQuery>> = None;
  let mut first = true;
  let mut stopword = false;
  expand_each(term, lex_cfg, scratch, |form| {
    if first {
      first = false;
      if check_stopword {
        stopword = is_cfg_stopword(cfg, lex_cfg.lang, form);
      }
    }
    if stopword || form.is_empty() {
      return;
    }
    let query = build(form.into());
    if let Some(alt_li) = &mut alt_li {
      alt_li.push(query);
    } else if let Some(prev) = single.take() {
      // Allocate the alternative list only once a second form appears.
      alt_li = Some(vec![prev, query]);
    } else {
      single = Some(query);
    }
  });
  if stopword {
    TermExpand::Stopword
  } else if let Some(alt_li) = alt_li {
    TermExpand::Query(TsQuery::or_li(alt_li))
  } else if let Some(single) = single {
    TermExpand::Query(single)
  } else {
    TermExpand::Empty
  }
}
