//! MariaDB `MATCH(col, ...) AGAINST(expr ...)` evaluation.
//!
//! The operator reuses the shared `anydb_fts_core` tokenizer (`mcut` + `lexf`)
//! instead of carrying a second full-text implementation. Boolean mode maps
//! the MariaDB `+`/`-`/`~`/`>`/`<` markers and `"phrase"`/`term*` operators onto
//! the shared [`TsQuery`] tree; natural language mode scores the union of the
//! normalized query tokens.

use anydb_base::Datum;
use anydb_fts_core::{
  TsConfig, TsQuery, TsVector, phraseto_tsquery, plainto_tsquery, to_tsvector, ts_rank,
};

use crate::{
  error::{ArgLenData, Error, Result},
  eval::op::as_text,
  func::FuncId,
};

/// Default natural language mode.
pub const MODE_NATURAL: &str = "natural";
/// `IN BOOLEAN MODE`.
pub const MODE_BOOLEAN: &str = "boolean";
/// `IN NATURAL LANGUAGE MODE WITH QUERY EXPANSION`.
pub const MODE_EXPANSION: &str = "natural_expansion";

/// Maximum nesting depth of parenthesized boolean groups.
const MAX_BOOLEAN_DEPTH: usize = 64;

/// Relevance of one `MATCH ... AGAINST` expression.
///
/// A zero result means the document does not satisfy the query. Natural
/// language query expansion shares the `Auto` stem expansion because a scalar
/// evaluation has no corpus statistics to feed back into the query.
pub fn evaluate(column_li: &[&str], query: &str, mode: &str) -> Result<f64> {
  let mut document = String::new();
  for (index, column) in column_li.iter().enumerate() {
    if index != 0 {
      document.push(' ');
    }
    document.push_str(column);
  }
  let vector = to_tsvector(&document, TsConfig::Auto);
  match mode {
    MODE_BOOLEAN => boolean_score(query, &vector),
    MODE_NATURAL | MODE_EXPANSION => natural_score(query, &vector),
    _ => Err(Error::InvalidArgument("unknown MATCH AGAINST mode")),
  }
}

/// Natural language relevance as an `OR` over the normalized query tokens.
///
/// Tokenization is delegated to [`to_tsvector`] so the query and the document
/// share one `mcut` + `lexf` pipeline. Every token contributes independently,
/// and a document matching more tokens ranks higher through [`ts_rank`].
fn natural_score(query: &str, vector: &TsVector) -> Result<f64> {
  if query.trim().is_empty() {
    return Ok(0.0);
  }
  let query_vector = to_tsvector(query, TsConfig::Auto);
  let mut lexeme_li = Vec::with_capacity(query_vector.lexeme_li().len());
  for lexeme in query_vector.lexeme_li() {
    lexeme_li.push(TsQuery::lexeme(lexeme.text()));
  }
  let Some(query) = combine_or(lexeme_li) else {
    return Ok(0.0);
  };
  if !query.matches(vector) {
    return Ok(0.0);
  }
  Ok(f64::from(ts_rank(&query, vector)))
}

/// Whether one boolean operand is required, optional or excluded.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BooleanKind {
  /// `+term`.
  Required,
  /// Unmarked terms and `~`/`>`/`<` terms.
  Optional,
  /// `-term`.
  Excluded,
}

/// One parsed boolean operand.
struct BooleanItem {
  kind: BooleanKind,
  query: TsQuery,
}

/// Boolean mode relevance.
fn boolean_score(query: &str, vector: &TsVector) -> Result<f64> {
  let item_li = parse_boolean(query)?;
  let mut required_li = Vec::new();
  let mut optional_li = Vec::new();
  let mut excluded_li = Vec::new();
  for item in item_li {
    match item.kind {
      BooleanKind::Required => required_li.push(item.query),
      BooleanKind::Optional => optional_li.push(item.query),
      BooleanKind::Excluded => excluded_li.push(item.query),
    }
  }
  if required_li.is_empty() && optional_li.is_empty() {
    return Ok(0.0);
  }
  if excluded_li.iter().any(|item| item.matches(vector)) {
    return Ok(0.0);
  }
  let matched = if required_li.is_empty() {
    optional_li.iter().any(|item| item.matches(vector))
  } else {
    required_li.iter().all(|item| item.matches(vector))
  };
  if !matched {
    return Ok(0.0);
  }
  // Boolean mode sums the contribution of every positive operand; combining
  // them with `AND` would drop the score of an optional term that matched when
  // another optional term is absent.
  let mut score = 0.0_f32;
  for query in required_li.iter().chain(optional_li.iter()) {
    score += ts_rank(query, vector);
  }
  Ok(f64::from(score))
}

/// Combines operands with `OR`, returning `None` for an empty list.
fn combine_or(item_li: Vec<TsQuery>) -> Option<TsQuery> {
  let mut combined: Option<TsQuery> = None;
  for item in item_li {
    combined = Some(match combined {
      Some(previous) => previous | item,
      None => item,
    });
  }
  combined
}

/// Folds one closed group into a single operand carrying the group modifier.
///
/// Required members gate the group and optional members only affect rank;
/// excluded members must be absent. A group with no positive member still
/// matches nowhere, so it is dropped instead of producing a vacuous `AND`.
fn combine_group(kind: BooleanKind, child_li: Vec<BooleanItem>) -> Option<BooleanItem> {
  let mut required_li = Vec::new();
  let mut optional_li = Vec::new();
  let mut excluded_li = Vec::new();
  for item in child_li {
    match item.kind {
      BooleanKind::Required => required_li.push(item.query),
      BooleanKind::Optional => optional_li.push(item.query),
      BooleanKind::Excluded => excluded_li.push(item.query),
    }
  }
  let mut query_li = if required_li.is_empty() {
    vec![combine_or(optional_li)?]
  } else {
    vec![TsQuery::and_li(required_li)]
  };
  query_li.extend(excluded_li.into_iter().map(|query| !query));
  Some(BooleanItem {
    kind,
    query: TsQuery::and_li(query_li),
  })
}

/// Pushes one operand into the innermost open group.
fn push_item(group_li: &mut [(BooleanKind, Vec<BooleanItem>)], item: BooleanItem) {
  if let Some((_, item_li)) = group_li.last_mut() {
    item_li.push(item);
  }
}

/// Parses the MariaDB boolean-mode query syntax.
///
/// The parser is iterative so arbitrarily nested groups cannot overflow the
/// stack, and the explicit group stack carries each `+`/`-` modifier down to the
/// group it prefixes.
fn parse_boolean(raw: &str) -> Result<Vec<BooleanItem>> {
  let byte_li = raw.as_bytes();
  let mut index = 0_usize;
  let mut group_li: Vec<(BooleanKind, Vec<BooleanItem>)> =
    vec![(BooleanKind::Optional, Vec::new())];
  while index < byte_li.len() {
    while index < byte_li.len() && byte_li[index].is_ascii_whitespace() {
      index += 1;
    }
    if index >= byte_li.len() {
      break;
    }
    let mut kind = BooleanKind::Optional;
    while index < byte_li.len() {
      match byte_li[index] {
        b'+' => {
          kind = BooleanKind::Required;
          index += 1;
        }
        b'-' => {
          kind = BooleanKind::Excluded;
          index += 1;
        }
        // `~` lowers relevance and `>`/`<` tune it; neither changes membership.
        b'~' | b'>' | b'<' => index += 1,
        _ => break,
      }
    }
    if index >= byte_li.len() {
      break;
    }
    match byte_li[index] {
      b'(' => {
        index += 1;
        if group_li.len() >= MAX_BOOLEAN_DEPTH {
          return Err(Error::InvalidArgument("MATCH AGAINST group is too deep"));
        }
        group_li.push((kind, Vec::new()));
      }
      b')' => {
        index += 1;
        if group_li.len() == 1 {
          return Err(Error::InvalidArgument(
            "unmatched MATCH AGAINST closing parenthesis",
          ));
        }
        if let Some((group_kind, child_li)) = group_li.pop()
          && let Some(item) = combine_group(group_kind, child_li)
        {
          push_item(&mut group_li, item);
        }
      }
      b'"' => {
        index += 1;
        let start = index;
        while index < byte_li.len() && byte_li[index] != b'"' {
          index += 1;
        }
        if index >= byte_li.len() {
          return Err(Error::InvalidArgument("unterminated MATCH AGAINST phrase"));
        }
        let phrase = &raw[start..index];
        index += 1;
        let query = phraseto_tsquery(phrase, TsConfig::Auto)?;
        push_item(&mut group_li, BooleanItem { kind, query });
      }
      _ => {
        let start = index;
        while index < byte_li.len()
          && !byte_li[index].is_ascii_whitespace()
          && !matches!(byte_li[index], b'(' | b')')
        {
          index += 1;
        }
        let Some(query) = term_query(&raw[start..index])? else {
          continue;
        };
        push_item(&mut group_li, BooleanItem { kind, query });
      }
    }
  }
  if group_li.len() != 1 {
    return Err(Error::InvalidArgument("unterminated MATCH AGAINST group"));
  }
  Ok(group_li.pop().map_or_else(Vec::new, |(_, item_li)| item_li))
}

/// Builds one term query, stripping punctuation while preserving `term*`.
///
/// Trailing punctuation around a `*` is dropped before the prefix is taken, so
/// `run*,` still parses as the prefix `run:*`. Parse failures such as a
/// `QueryBudget` overflow propagate instead of becoming an empty operand.
fn term_query(term: &str) -> Result<Option<TsQuery>> {
  let trimmed = term.trim_matches(|ch: char| is_term_punctuation(ch) && ch != '*');
  if trimmed.is_empty() {
    return Ok(None);
  }
  let Some(prefix) = trimmed.strip_suffix('*') else {
    return Ok(Some(plainto_tsquery(trimmed, TsConfig::Auto)?));
  };
  let prefix = prefix.trim_end_matches(is_term_punctuation);
  Ok((!prefix.is_empty()).then_some(TsQuery::prefix(prefix)))
}

/// Whether `ch` is punctuation that may surround a boolean-mode term.
fn is_term_punctuation(ch: char) -> bool {
  ch.is_ascii_punctuation()
}

/// Evaluates the MariaDB `match_against` scalar built-in.
///
/// Arguments are `(column..., query, mode)`; the mode literal is appended by
/// the MariaDB parser so the IR stays a plain function call.
pub(crate) fn call<'a>(id: FuncId, arg_li: &[Datum<'a>]) -> Result<Datum<'a>> {
  if id != FuncId::MatchAgainst {
    return Err(Error::InvalidArgument("not MATCH AGAINST"));
  }
  if arg_li.len() < 3 {
    return Err(Error::ArgLen(Box::new(ArgLenData {
      name: id.sql_name(),
      expected: 3,
      actual: arg_li.len(),
    })));
  }
  let Some((mode_datum, rest)) = arg_li.split_last() else {
    return Err(Error::ArgLen(Box::new(ArgLenData {
      name: id.sql_name(),
      expected: 3,
      actual: arg_li.len(),
    })));
  };
  let Some((query_datum, column_datum_li)) = rest.split_last() else {
    return Err(Error::ArgLen(Box::new(ArgLenData {
      name: id.sql_name(),
      expected: 3,
      actual: arg_li.len(),
    })));
  };
  let mode = as_text(*mode_datum)?;
  let query = as_text(*query_datum)?;
  let mut column_li = Vec::with_capacity(column_datum_li.len());
  for datum in column_datum_li {
    column_li.push(as_text(*datum)?);
  }
  Ok(Datum::Float8(evaluate(&column_li, query, mode)?))
}
