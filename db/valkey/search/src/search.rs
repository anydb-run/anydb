//! `FT.SEARCH` evaluation: filtering, KNN, ranking, sorting and projection.

use core::cmp::Ordering;

use anydb_fts_core::{TsQuery, phraseto_tsquery, plainto_tsquery};

use crate::{
  document::FieldValue,
  error::{Error, Result},
  index::{SearchIndex, normalize_tag},
  param::{ParamBag, ParamValue},
  query::{Bound, KnnClause, ParsedQuery, QueryExpr, TextKind},
  rank::{ScoringMode, score_doc},
  schema::FieldKind,
  vector::{VectorMetric, decode_vector, distance, parse_vector_text},
};

/// Field name carrying the relevance score when `WITHSCORES` is set.
pub const SCORE_FIELD: &str = "__score";

/// Resolved KNN field id, metric and validated query vector.
type ResolvedKnn = (u32, VectorMetric, Vec<f32>);

/// Offset and page size of one result window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limit {
  /// Number of matches skipped.
  pub offset: usize,
  /// Maximum number of returned matches.
  pub num: usize,
}

impl Default for Limit {
  fn default() -> Self {
    Self { offset: 0, num: 10 }
  }
}

/// Sort direction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortOrder {
  /// Smallest first.
  Asc,
  /// Largest first.
  Desc,
}

/// One `SORTBY` key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SortSpec {
  /// Stored field name.
  pub field: Box<str>,
  /// Direction.
  pub order: SortOrder,
}

/// One `RETURN` projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReturnSpec {
  /// Stored field name.
  pub field: Box<str>,
  /// Output alias.
  pub alias: Box<str>,
}

/// Parsed `FT.SEARCH` options.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SearchOption {
  /// Explicit sort key.
  pub sort_by: Option<SortSpec>,
  /// Result window.
  pub limit: Limit,
  /// Explicit `RETURN` selection; `None` means every stored field and
  /// `Some(Vec::new())` (`RETURN 0`) means no fields.
  pub return_li: Option<Vec<ReturnSpec>>,
  /// Suppress stored field content.
  pub no_content: bool,
  /// Append the relevance score.
  pub with_score: bool,
  /// Text scoring model.
  pub scoring: ScoringMode,
}

impl Default for SearchOption {
  fn default() -> Self {
    Self {
      sort_by: None,
      limit: Limit::default(),
      return_li: None,
      no_content: false,
      with_score: false,
      scoring: ScoringMode::Bm25,
    }
  }
}

impl SearchOption {
  /// Parses the option tail of `FT.SEARCH`.
  pub fn parse(arg_li: &[&str]) -> Result<Self> {
    let mut opt = Self::default();
    let mut pos = 0_usize;
    while pos < arg_li.len() {
      let arg = arg_li[pos];
      pos += 1;
      if arg.eq_ignore_ascii_case("SORTBY") {
        let field = next_arg(arg_li, &mut pos, "SORTBY field")?;
        let order = match arg_li.get(pos) {
          Some(value) if value.eq_ignore_ascii_case("ASC") => {
            pos += 1;
            SortOrder::Asc
          }
          Some(value) if value.eq_ignore_ascii_case("DESC") => {
            pos += 1;
            SortOrder::Desc
          }
          _ => SortOrder::Asc,
        };
        opt.sort_by = Some(SortSpec {
          field: Box::from(field),
          order,
        });
      } else if arg.eq_ignore_ascii_case("LIMIT") {
        let offset = parse_usize(next_arg(arg_li, &mut pos, "LIMIT offset")?, "LIMIT offset")?;
        let num = parse_usize(next_arg(arg_li, &mut pos, "LIMIT num")?, "LIMIT num")?;
        opt.limit = Limit { offset, num };
      } else if arg.eq_ignore_ascii_case("RETURN") {
        opt.parse_return(arg_li, &mut pos)?;
      } else if arg.eq_ignore_ascii_case("NOCONTENT") {
        opt.no_content = true;
      } else if arg.eq_ignore_ascii_case("WITHSCORES") {
        opt.with_score = true;
      } else if arg.eq_ignore_ascii_case("SCORER") {
        let raw = next_arg(arg_li, &mut pos, "SCORER")?;
        opt.scoring = ScoringMode::from_name(raw)
          .ok_or_else(|| Error::InvalidArg(Box::from("unknown SCORER")))?;
      } else {
        return Err(Error::InvalidArg(Box::from(arg)));
      }
    }
    Ok(opt)
  }

  fn parse_return(&mut self, arg_li: &[&str], pos: &mut usize) -> Result<()> {
    let mut item_li = Vec::new();
    if let Some(raw) = arg_li.get(*pos)
      && let Ok(cnt) = raw.parse::<usize>()
    {
      *pos += 1;
      for _ in 0..cnt {
        item_li.push(parse_return_spec(arg_li, pos)?);
      }
    } else {
      while *pos < arg_li.len() && !is_option(arg_li[*pos]) {
        item_li.push(parse_return_spec(arg_li, pos)?);
      }
    }
    self.return_li.get_or_insert_with(Vec::new).extend(item_li);
    Ok(())
  }
}

fn parse_return_spec(arg_li: &[&str], pos: &mut usize) -> Result<ReturnSpec> {
  let field = next_arg(arg_li, pos, "RETURN field")?;
  let mut alias = Box::from(field);
  if arg_li
    .get(*pos)
    .is_some_and(|value| value.eq_ignore_ascii_case("AS"))
  {
    *pos += 1;
    alias = Box::from(next_arg(arg_li, pos, "RETURN alias")?);
  }
  Ok(ReturnSpec {
    field: Box::from(field),
    alias,
  })
}

/// One returned hit.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchHit {
  /// Document number.
  pub doc_id: u64,
  /// User-facing document key.
  pub key: Box<str>,
  /// Relevance score or KNN distance.
  pub score: f64,
  /// Projected fields.
  pub field_li: Vec<(Box<str>, FieldValue)>,
}

/// One `FT.SEARCH` reply.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchReply {
  /// Number of matches before `LIMIT`.
  pub total: usize,
  /// Returned page.
  pub hit_li: Vec<SearchHit>,
}

/// Validates every field reference before a scan starts, so an empty index
/// still reports the same schema errors as a populated one.
pub(crate) fn validate_expr(index: &SearchIndex, expr: &QueryExpr) -> Result<()> {
  match expr {
    QueryExpr::All => Ok(()),
    QueryExpr::Text { field, .. } => {
      if let Some(name) = field {
        index.text_field_id_li(Some(name))?;
      }
      Ok(())
    }
    QueryExpr::NumericRange { field, .. } => {
      let (_, spec) = index.field(field)?;
      if matches!(spec.kind, FieldKind::Numeric) {
        Ok(())
      } else {
        Err(Error::FieldType {
          field: field.clone(),
          expected: "NUMERIC",
        })
      }
    }
    QueryExpr::TagAny { field, .. } => {
      let (_, spec) = index.field(field)?;
      if spec.kind.tag_cfg().is_some() {
        Ok(())
      } else {
        Err(Error::FieldType {
          field: field.clone(),
          expected: "TAG",
        })
      }
    }
    QueryExpr::And(item_li) | QueryExpr::Or(item_li) => {
      for item in item_li {
        validate_expr(index, item)?;
      }
      Ok(())
    }
    QueryExpr::Not(inner) => validate_expr(index, inner),
  }
}

/// Validates that a sort key exists and carries a comparable type.
pub(crate) fn validate_sort(index: &SearchIndex, spec: &SortSpec) -> Result<()> {
  if let Some((_, field)) = index.schema().field(&spec.field) {
    if matches!(field.kind, FieldKind::Vector { .. }) {
      return Err(Error::SortField(spec.field.clone()));
    }
    return Ok(());
  }
  if index
    .doc_map
    .values()
    .any(|doc| doc.field_map.contains_key(&spec.field))
  {
    Ok(())
  } else {
    Err(Error::SortField(spec.field.clone()))
  }
}

/// Executes one parsed search against an index.
pub fn search(
  index: &SearchIndex,
  raw: &str,
  opt: &SearchOption,
  param_bag: &ParamBag,
) -> Result<SearchReply> {
  let parsed = ParsedQuery::parse(raw)?;
  validate_expr(index, &parsed.filter)?;
  if let Some(spec) = &opt.sort_by {
    validate_sort(index, spec)?;
  }
  let mut alias = None;
  let mut scored_li = Vec::new();
  if let Some(knn) = &parsed.knn {
    alias = knn.alias.clone();
    let (field_id, metric, query_vector) = resolve_knn(index, knn, param_bag)?;
    for &doc_id in index.doc_map.keys() {
      if !matches_doc(index, &parsed.filter, doc_id)? {
        continue;
      }
      let Some(value) = index
        .vector_map
        .get(&field_id)
        .and_then(|value_map| value_map.get(&doc_id))
      else {
        continue;
      };
      scored_li.push((doc_id, distance(metric, &query_vector, value)));
    }
    scored_li.sort_by(|left, right| {
      left
        .1
        .total_cmp(&right.1)
        .then_with(|| left.0.cmp(&right.0))
    });
    scored_li.truncate(knn.k);
  } else {
    for &doc_id in index.doc_map.keys() {
      if matches_doc(index, &parsed.filter, doc_id)? {
        let score = score_doc(index, &parsed.filter, doc_id, opt.scoring)?;
        scored_li.push((doc_id, score));
      }
    }
    scored_li.sort_by(|left, right| {
      right
        .1
        .total_cmp(&left.1)
        .then_with(|| left.0.cmp(&right.0))
    });
  }
  if let Some(spec) = &opt.sort_by {
    sort_by_field(index, &mut scored_li, spec, parsed.knn.is_some());
  }
  let total = scored_li.len();
  let hit_li = scored_li
    .into_iter()
    .skip(opt.limit.offset)
    .take(opt.limit.num)
    .filter_map(|(doc_id, score)| build_hit(index, doc_id, score, opt, alias.as_deref()))
    .collect();
  Ok(SearchReply { total, hit_li })
}

fn resolve_knn(index: &SearchIndex, knn: &KnnClause, param_bag: &ParamBag) -> Result<ResolvedKnn> {
  let (field_id, spec) = index.field(&knn.field)?;
  let (dim, metric) = match &spec.kind {
    FieldKind::Vector { dim, metric, .. } => (*dim, *metric),
    _ => {
      return Err(Error::FieldType {
        field: knn.field.clone(),
        expected: "VECTOR",
      });
    }
  };
  let value = match param_bag.get(&knn.param) {
    Some(ParamValue::Blob(raw)) => decode_vector(raw, dim)?,
    Some(ParamValue::Text(text)) => parse_vector_text(text, dim)?,
    None => return Err(Error::MissingParam(knn.param.clone())),
  };
  Ok((field_id, metric, value))
}

/// Evaluates the boolean filter against one document.
pub(crate) fn matches_doc(index: &SearchIndex, expr: &QueryExpr, doc_id: u64) -> Result<bool> {
  match expr {
    QueryExpr::All => Ok(index.doc_map.contains_key(&doc_id)),
    QueryExpr::Text { field, kind } => {
      let query = build_tsquery(index, kind);
      if is_empty_query(&query) {
        return Ok(false);
      }
      for field_id in index.text_field_id_li(field.as_deref())? {
        let hit = index
          .text_map
          .get(&field_id)
          .and_then(|text_field| text_field.doc_vector_map.get(&doc_id))
          .is_some_and(|vector| query.matches(vector));
        if hit {
          return Ok(true);
        }
      }
      Ok(false)
    }
    QueryExpr::NumericRange { field, min, max } => {
      numeric_matches(index, field, *min, *max, doc_id)
    }
    QueryExpr::TagAny { field, tag_li } => tag_matches(index, field, tag_li, doc_id),
    QueryExpr::And(item_li) => {
      if item_li.is_empty() {
        return Ok(false);
      }
      for item in item_li {
        if !matches_doc(index, item, doc_id)? {
          return Ok(false);
        }
      }
      Ok(true)
    }
    QueryExpr::Or(item_li) => {
      for item in item_li {
        if matches_doc(index, item, doc_id)? {
          return Ok(true);
        }
      }
      Ok(false)
    }
    QueryExpr::Not(inner) => Ok(!matches_doc(index, inner, doc_id)?),
  }
}

fn build_tsquery(index: &SearchIndex, kind: &TextKind) -> TsQuery {
  match kind {
    TextKind::Term(text) => plainto_tsquery(text, index.schema().tokenizer),
    TextKind::Prefix(prefix) => TsQuery::prefix(prefix),
    TextKind::Phrase(text) => phraseto_tsquery(text, index.schema().tokenizer),
  }
}

fn is_empty_query(query: &TsQuery) -> bool {
  matches!(query, TsQuery::And(item_li) if item_li.is_empty())
}

fn numeric_matches(
  index: &SearchIndex,
  field: &str,
  min: Option<Bound>,
  max: Option<Bound>,
  doc_id: u64,
) -> Result<bool> {
  let (_, spec) = index.field(field)?;
  if !matches!(spec.kind, FieldKind::Numeric) {
    return Err(Error::FieldType {
      field: Box::from(field),
      expected: "NUMERIC",
    });
  }
  let Some(FieldValue::Number(value)) = index
    .doc_map
    .get(&doc_id)
    .and_then(|doc| doc.field_map.get(field))
  else {
    return Ok(false);
  };
  let min_ok = min.is_none_or(|bound| {
    if bound.inclusive {
      *value >= bound.value
    } else {
      *value > bound.value
    }
  });
  let max_ok = max.is_none_or(|bound| {
    if bound.inclusive {
      *value <= bound.value
    } else {
      *value < bound.value
    }
  });
  Ok(min_ok && max_ok)
}

fn tag_matches(index: &SearchIndex, field: &str, tag_li: &[Box<str>], doc_id: u64) -> Result<bool> {
  let (field_id, spec) = index.field(field)?;
  let Some((_, case_sensitive)) = spec.kind.tag_cfg() else {
    return Err(Error::FieldType {
      field: Box::from(field),
      expected: "TAG",
    });
  };
  let Some(tag_map) = index.tag_map.get(&field_id) else {
    return Ok(false);
  };
  for tag in tag_li {
    let tag = normalize_tag(tag, case_sensitive);
    if tag_map
      .get(&tag)
      .is_some_and(|doc_set| doc_set.contains(&doc_id))
    {
      return Ok(true);
    }
  }
  Ok(false)
}

fn sort_by_field(
  index: &SearchIndex,
  scored_li: &mut [(u64, f64)],
  spec: &SortSpec,
  score_asc: bool,
) {
  scored_li.sort_by(|left, right| {
    compare_field(index, left.0, right.0, spec)
      .then_with(|| {
        if score_asc {
          left.1.total_cmp(&right.1)
        } else {
          right.1.total_cmp(&left.1)
        }
      })
      .then_with(|| left.0.cmp(&right.0))
  });
}

fn compare_field(index: &SearchIndex, left_id: u64, right_id: u64, spec: &SortSpec) -> Ordering {
  let left = index
    .doc_map
    .get(&left_id)
    .and_then(|doc| doc.field_map.get(&spec.field));
  let right = index
    .doc_map
    .get(&right_id)
    .and_then(|doc| doc.field_map.get(&spec.field));
  let order = match (left, right) {
    (None, None) => Ordering::Equal,
    (None, Some(_)) => Ordering::Greater,
    (Some(_), None) => Ordering::Less,
    (Some(left), Some(right)) => compare_value(left, right),
  };
  if spec.order == SortOrder::Desc && left.is_some() && right.is_some() {
    order.reverse()
  } else {
    order
  }
}

fn compare_value(left: &FieldValue, right: &FieldValue) -> Ordering {
  match (left, right) {
    (FieldValue::Number(left), FieldValue::Number(right)) => left.total_cmp(right),
    (
      FieldValue::Text(left) | FieldValue::Tag(left),
      FieldValue::Text(right) | FieldValue::Tag(right),
    ) => left.cmp(right),
    _ => value_rank(left).cmp(&value_rank(right)),
  }
}

fn value_rank(value: &FieldValue) -> u8 {
  match value {
    FieldValue::Number(_) => 0,
    FieldValue::Text(_) | FieldValue::Tag(_) => 1,
    FieldValue::Vector(_) => 2,
  }
}

fn build_hit(
  index: &SearchIndex,
  doc_id: u64,
  score: f64,
  opt: &SearchOption,
  knn_alias: Option<&str>,
) -> Option<SearchHit> {
  let doc = index.doc_map.get(&doc_id)?;
  let mut field_li = Vec::new();
  if !opt.no_content {
    match &opt.return_li {
      None => {
        for (name, value) in &doc.field_map {
          field_li.push((name.clone(), value.clone()));
        }
      }
      Some(return_li) => {
        for spec in return_li {
          if let Some(value) = doc.field_map.get(&spec.field) {
            field_li.push((spec.alias.clone(), value.clone()));
          }
        }
      }
    }
    if let Some(alias) = knn_alias
      && opt.return_li.as_ref().is_none_or(|return_li| {
        return_li
          .iter()
          .any(|spec| spec.field.as_ref() == alias || spec.alias.as_ref() == alias)
      })
    {
      field_li.push((Box::from(alias), FieldValue::Number(score)));
    }
  }
  if opt.with_score {
    field_li.push((Box::from(SCORE_FIELD), FieldValue::Number(score)));
  }
  Some(SearchHit {
    doc_id,
    key: doc.key.clone(),
    score,
    field_li,
  })
}

fn next_arg<'a>(arg_li: &'a [&str], pos: &mut usize, what: &str) -> Result<&'a str> {
  let value = arg_li
    .get(*pos)
    .copied()
    .ok_or_else(|| Error::InvalidArg(Box::from(format!("missing {what}"))))?;
  *pos += 1;
  Ok(value)
}

fn parse_usize(raw: &str, what: &str) -> Result<usize> {
  raw
    .parse::<usize>()
    .map_err(|_| Error::InvalidArg(Box::from(format!("invalid {what}"))))
}

fn is_option(raw: &str) -> bool {
  [
    "SORTBY",
    "LIMIT",
    "RETURN",
    "NOCONTENT",
    "WITHSCORES",
    "SCORER",
  ]
  .iter()
  .any(|option| raw.eq_ignore_ascii_case(option))
}
