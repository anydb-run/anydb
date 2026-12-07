//! BM25 and TF-IDF scoring over the resident posting statistics.

use anydb_fts_core::{TsQuery, to_tsvector};

use crate::{
  error::Result,
  index::{SearchIndex, TextFieldIndex},
  query::{QueryExpr, TextKind},
  search::matches_doc,
};

/// Text scoring model selected by `SCORER`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ScoringMode {
  /// Okapi BM25 with `k1 = 1.2`, `b = 0.75`.
  #[default]
  Bm25,
  /// Classic term-frequency inverse-document-frequency.
  TfIdf,
}

impl ScoringMode {
  /// Parses one `SCORER` argument.
  pub fn from_name(raw: &str) -> Option<Self> {
    if raw.eq_ignore_ascii_case("BM25") {
      Some(Self::Bm25)
    } else if raw.eq_ignore_ascii_case("TFIDF") || raw.eq_ignore_ascii_case("TF-IDF") {
      Some(Self::TfIdf)
    } else {
      None
    }
  }
}

const K1: f64 = 1.2;
const B: f64 = 0.75;

/// Scores one already matched document.
pub(crate) fn score_doc(
  index: &SearchIndex,
  expr: &QueryExpr,
  doc_id: u64,
  mode: ScoringMode,
) -> Result<f64> {
  match expr {
    QueryExpr::Text { field, kind } => leaf_score(index, field.as_deref(), kind, doc_id, mode),
    QueryExpr::And(item_li) => {
      let mut total = 0.0;
      for item in item_li {
        total += score_doc(index, item, doc_id, mode)?;
      }
      Ok(total)
    }
    QueryExpr::Or(item_li) => {
      let mut total = 0.0;
      for item in item_li {
        if matches_doc(index, item, doc_id)? {
          total += score_doc(index, item, doc_id, mode)?;
        }
      }
      Ok(total)
    }
    QueryExpr::All
    | QueryExpr::NumericRange { .. }
    | QueryExpr::TagAny { .. }
    | QueryExpr::Not(_) => Ok(0.0),
  }
}

fn leaf_score(
  index: &SearchIndex,
  field: Option<&str>,
  kind: &TextKind,
  doc_id: u64,
  mode: ScoringMode,
) -> Result<f64> {
  let field_id_li = index.text_field_id_li(field)?;
  let doc_cnt = index.doc_cnt().max(1);
  let mut total = 0.0;
  for field_id in field_id_li {
    let Some(text_field) = index.text_map.get(&field_id) else {
      continue;
    };
    let doc_len = f64::from(
      text_field
        .doc_len_map
        .get(&doc_id)
        .copied()
        .unwrap_or(1)
        .max(1),
    );
    let avg_len = average_len(text_field);
    match kind {
      TextKind::Term(text) | TextKind::Phrase(text) => {
        for term in text_term_li(index, text) {
          let term_freq = text_field.term_freq(&term, doc_id);
          if term_freq == 0 {
            continue;
          }
          let doc_freq = text_field.doc_freq(&term);
          total += term_score(mode, doc_cnt, doc_freq, term_freq, doc_len, avg_len)
            * f64::from(text_field.weight);
        }
      }
      TextKind::Prefix(prefix) => {
        let prefix = prefix_term(prefix);
        let (doc_freq, term_freq) = text_field.prefix_freq(&prefix, doc_id);
        if term_freq > 0 && doc_freq > 0 {
          total += term_score(mode, doc_cnt, doc_freq, term_freq, doc_len, avg_len)
            * f64::from(text_field.weight);
        }
      }
    }
  }
  Ok(total)
}

fn average_len(field: &TextFieldIndex) -> f64 {
  if field.doc_len_map.is_empty() {
    return 1.0;
  }
  let total: u64 = field.doc_len_map.values().map(|len| u64::from(*len)).sum();
  (total as f64) / (field.doc_len_map.len() as f64)
}

/// Normalizes a prefix exactly as the query filter does: lowercase the
/// surface without stemming or stop-word removal, so ranking aggregates the
/// same posting entries that selected the document.
fn prefix_term(prefix: &str) -> Box<str> {
  match TsQuery::prefix(prefix) {
    TsQuery::Prefix(normalized) => normalized,
    _ => Box::from(prefix),
  }
}

fn text_term_li(index: &SearchIndex, text: &str) -> Vec<Box<str>> {
  to_tsvector(text, index.schema().tokenizer)
    .lexeme_li()
    .iter()
    .map(|lexeme| Box::from(lexeme.text()))
    .collect()
}

fn term_score(
  mode: ScoringMode,
  doc_cnt: usize,
  doc_freq: u32,
  term_freq: u32,
  doc_len: f64,
  avg_len: f64,
) -> f64 {
  let n = doc_cnt as f64;
  let df = f64::from(doc_freq);
  let tf = f64::from(term_freq);
  match mode {
    ScoringMode::Bm25 => {
      let idf = (1.0 + (n - df + 0.5) / (df + 0.5)).ln();
      let norm = K1 * (1.0 - B + B * doc_len / avg_len);
      idf * (tf * (K1 + 1.0)) / (tf + norm)
    }
    ScoringMode::TfIdf => {
      let idf = ((n + 1.0) / (df + 1.0)).ln() + 1.0;
      tf * idf
    }
  }
}
