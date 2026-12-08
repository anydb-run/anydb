//! `FT.SEARCH` evaluation: filtering, KNN, ranking, sorting and projection.

use core::{cmp::Ordering, str};
use std::collections::BTreeMap;

use anydb_base::TimeoutBudget;
use anydb_fts::DocSet;
use anydb_fts_core::TsConfig;
use anydb_kv::{KvClient, TiKvTxn};

use crate::{
  document::FieldValue,
  error::{Error, Result},
  index::SearchIndex,
  param::{ParamBag, ParamValue},
  plan::{QueryCtx, resolve_param, text_leaf_li},
  query::{Bound, KnnClause, MAX_KNN_K, ParsedQuery, QueryExpr},
  rank::{ScoringMode, score_node_li},
  record::StoredDoc,
  schema::FieldKind,
};

/// Field name carrying the relevance score when `WITHSCORES` is set.
pub const SCORE_FIELD: &str = "__score";
/// Largest number of KNN candidates requested before filter intersection.
const KNN_OVERFETCH: usize = 8;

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

/// One numeric `FILTER field min max` clause.
#[derive(Debug, Clone, PartialEq)]
pub struct NumericFilter {
  /// Numeric field.
  pub field: Box<str>,
  /// Lower bound.
  pub min: Option<Bound>,
  /// Upper bound.
  pub max: Option<Bound>,
}

/// Parsed `FT.SEARCH` options.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchOption {
  /// Explicit sort key.
  pub sort_by: Option<SortSpec>,
  /// Result window.
  pub limit: Limit,
  /// Explicit `RETURN` selection.
  pub return_li: Option<Vec<ReturnSpec>>,
  /// Fields requested by `LOAD`.
  pub load_li: Vec<Box<str>>,
  /// Suppress stored field content.
  pub no_content: bool,
  /// Append the relevance score.
  pub with_score: bool,
  /// Text scoring model.
  pub scoring: ScoringMode,
  /// `PARAMS` values bound by the command.
  pub param_li: Vec<(Box<str>, ParamValue)>,
  /// Accepted `DIALECT` number, if given.
  pub dialect: Option<u8>,
  /// `INKEYS` restriction.
  pub inkey_li: Vec<Box<[u8]>>,
  /// `INFIELDS` restriction.
  pub infield_li: Vec<Box<str>>,
  /// `NOSTOPWORDS` flag.
  pub no_stopwords: bool,
  /// `VERBATIM` flag.
  pub verbatim: bool,
  /// Numeric post-filters.
  pub filter_li: Vec<NumericFilter>,
  /// Whether a cursor is requested.
  pub with_cursor: bool,
  /// Cursor batch size.
  pub cursor_count: usize,
}

impl Default for SearchOption {
  fn default() -> Self {
    Self {
      sort_by: None,
      limit: Limit::default(),
      return_li: None,
      load_li: Vec::new(),
      no_content: false,
      with_score: false,
      scoring: ScoringMode::Bm25,
      param_li: Vec::new(),
      dialect: None,
      inkey_li: Vec::new(),
      infield_li: Vec::new(),
      no_stopwords: false,
      verbatim: false,
      filter_li: Vec::new(),
      with_cursor: false,
      cursor_count: Limit::default().num,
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
          field: Box::from(field.strip_prefix('@').unwrap_or(field)),
          order,
        });
      } else if arg.eq_ignore_ascii_case("LIMIT") {
        let offset = parse_usize(next_arg(arg_li, &mut pos, "LIMIT offset")?, "LIMIT offset")?;
        let num = parse_usize(next_arg(arg_li, &mut pos, "LIMIT num")?, "LIMIT num")?;
        opt.limit = Limit { offset, num };
      } else if arg.eq_ignore_ascii_case("RETURN") {
        opt.parse_return(arg_li, &mut pos)?;
      } else if arg.eq_ignore_ascii_case("LOAD") {
        opt.parse_load(arg_li, &mut pos)?;
      } else if arg.eq_ignore_ascii_case("NOCONTENT") {
        opt.no_content = true;
      } else if arg.eq_ignore_ascii_case("WITHSCORES") {
        opt.with_score = true;
      } else if arg.eq_ignore_ascii_case("SCORER") {
        let raw = next_arg(arg_li, &mut pos, "SCORER")?;
        opt.scoring = ScoringMode::from_name(raw)
          .ok_or_else(|| Error::InvalidArg(Box::from("unknown SCORER")))?;
      } else if arg.eq_ignore_ascii_case("PARAMS") {
        opt.parse_params(arg_li, &mut pos)?;
      } else if arg.eq_ignore_ascii_case("DIALECT") {
        let raw = next_arg(arg_li, &mut pos, "DIALECT")?;
        let dialect = raw
          .parse::<u8>()
          .map_err(|_| Error::InvalidArg(Box::from("invalid DIALECT")))?;
        if !(2..=4).contains(&dialect) {
          return Err(Error::InvalidArg(Box::from("DIALECT must be 2..4")));
        }
        opt.dialect = Some(dialect);
      } else if arg.eq_ignore_ascii_case("INKEYS") {
        let cnt = parse_usize(next_arg(arg_li, &mut pos, "INKEYS count")?, "INKEYS count")?;
        for _ in 0..cnt {
          let key = next_arg(arg_li, &mut pos, "INKEYS key")?;
          opt.inkey_li.push(Box::from(key.as_bytes()));
        }
      } else if arg.eq_ignore_ascii_case("INFIELDS") {
        let cnt = parse_usize(
          next_arg(arg_li, &mut pos, "INFIELDS count")?,
          "INFIELDS count",
        )?;
        for _ in 0..cnt {
          let field = next_arg(arg_li, &mut pos, "INFIELDS field")?;
          opt.infield_li.push(Box::from(field));
        }
      } else if arg.eq_ignore_ascii_case("NOSTOPWORDS") {
        opt.no_stopwords = true;
      } else if arg.eq_ignore_ascii_case("VERBATIM") {
        opt.verbatim = true;
      } else if arg.eq_ignore_ascii_case("FILTER") {
        let field = next_arg(arg_li, &mut pos, "FILTER field")?;
        let min = next_arg(arg_li, &mut pos, "FILTER min")?;
        let max = next_arg(arg_li, &mut pos, "FILTER max")?;
        opt.filter_li.push(NumericFilter {
          field: Box::from(field),
          min: parse_filter_bound(min),
          max: parse_filter_bound(max),
        });
      } else if arg.eq_ignore_ascii_case("WITHCURSOR") {
        opt.with_cursor = true;
        if arg_li
          .get(pos)
          .is_some_and(|value| value.eq_ignore_ascii_case("COUNT"))
        {
          pos += 1;
          opt.cursor_count = parse_usize(next_arg(arg_li, &mut pos, "COUNT")?, "COUNT")?.max(1);
        }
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

  fn parse_load(&mut self, arg_li: &[&str], pos: &mut usize) -> Result<()> {
    if arg_li
      .get(*pos)
      .is_some_and(|token| token.eq_ignore_ascii_case("*"))
    {
      *pos += 1;
      return Ok(());
    }
    let cnt = parse_usize(next_arg(arg_li, pos, "LOAD count")?, "LOAD count")?;
    for _ in 0..cnt {
      let raw = next_arg(arg_li, pos, "LOAD field")?;
      self
        .load_li
        .push(Box::from(raw.strip_prefix('@').unwrap_or(raw)));
    }
    Ok(())
  }

  fn parse_params(&mut self, arg_li: &[&str], pos: &mut usize) -> Result<()> {
    let cnt = parse_usize(next_arg(arg_li, pos, "PARAMS count")?, "PARAMS count")?;
    if !cnt.is_multiple_of(2) {
      return Err(Error::InvalidArg(Box::from("PARAMS count must be even")));
    }
    for _ in 0..cnt / 2 {
      let name = next_arg(arg_li, pos, "PARAMS name")?;
      let value = next_arg(arg_li, pos, "PARAMS value")?;
      self.param_li.push((
        Box::from(name.trim_start_matches('$')),
        ParamValue::Text(Box::from(value)),
      ));
    }
    Ok(())
  }

  /// Merges the command parameters over an externally bound bag.
  #[must_use]
  pub fn param_bag(&self, base: &ParamBag) -> ParamBag {
    let mut bag = base.clone();
    for (name, value) in &self.param_li {
      bag.insert_param(name, value.clone());
    }
    bag
  }

  /// Query tokenizer selection.
  #[must_use]
  pub const fn query_tokenizer(&self, schema_cfg: TsConfig) -> TsConfig {
    if self.verbatim || self.no_stopwords {
      TsConfig::Simple
    } else {
      schema_cfg
    }
  }
}

fn parse_return_spec(arg_li: &[&str], pos: &mut usize) -> Result<ReturnSpec> {
  let field = next_arg(arg_li, pos, "RETURN field")?;
  let field = field.strip_prefix('@').unwrap_or(field);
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
  /// Stable document number.
  pub doc_id: u64,
  /// Binary-safe user-facing document key.
  pub key: Box<[u8]>,
  /// Relevance score or KNN distance.
  pub score: f64,
  /// Projected fields.
  pub field_li: Vec<(Box<str>, FieldValue)>,
}

impl SearchHit {
  /// UTF-8 view of the key, if it is valid UTF-8.
  #[must_use]
  pub fn key_str(&self) -> Option<&str> {
    str::from_utf8(&self.key).ok()
  }
}

/// One `FT.SEARCH` reply.
#[derive(Debug, Clone, PartialEq)]
pub struct SearchReply {
  /// Number of matches before `LIMIT`.
  pub total: usize,
  /// Returned page.
  pub hit_li: Vec<SearchHit>,
  /// Cursor id when `WITHCURSOR` was requested.
  pub cursor: Option<u64>,
}

/// Validates every field reference before a scan starts.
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
    QueryExpr::VectorRange { field, .. } => {
      let (_, spec) = index.field(field)?;
      if matches!(spec.kind, FieldKind::Vector { .. }) {
        Ok(())
      } else {
        Err(Error::FieldType {
          field: field.clone(),
          expected: "VECTOR",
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
pub(crate) fn validate_sort(
  index: &SearchIndex,
  spec: &SortSpec,
  knn: Option<&KnnClause>,
) -> Result<()> {
  if knn.is_some_and(|knn| spec.field.as_ref() == knn.distance_field.as_ref()) {
    return Ok(());
  }
  if let Some((_, field)) = index.schema().field(&spec.field) {
    if matches!(field.kind, FieldKind::Vector { .. }) {
      return Err(Error::SortField(spec.field.clone()));
    }
    return Ok(());
  }
  Err(Error::SortField(spec.field.clone()))
}

/// Executes one parsed search against an index snapshot.
pub async fn search<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  raw: &str,
  opt: &SearchOption,
  param_bag: &ParamBag,
  budget: TimeoutBudget,
) -> Result<SearchReply> {
  let parsed = ParsedQuery::parse(raw)?;
  validate_expr(index, &parsed.filter)?;
  if let Some(spec) = &opt.sort_by {
    validate_sort(index, spec, parsed.knn.as_ref())?;
  }
  let tokenizer = opt.query_tokenizer(index.schema().tokenizer);
  let bag = opt.param_bag(param_bag);
  let ctx = QueryCtx {
    index,
    tokenizer,
    infield_li: &opt.infield_li,
    param_bag: &bag,
    budget,
  };
  let candidate_set = ctx.eval(txn, &parsed.filter).await?;
  let mut scored = if let Some(knn) = &parsed.knn {
    knn_candidate_li(index, txn, knn, &bag, &candidate_set, budget).await?
  } else {
    let node_li: Vec<u64> = candidate_set.iter().collect();
    let leaf_li = text_leaf_li(index, &parsed.filter, tokenizer, &opt.infield_li)?;
    let score_map = score_node_li(index, txn, &leaf_li, &node_li, opt.scoring, budget).await?;
    node_li
      .into_iter()
      .map(|node_id| (node_id, score_map.get(&node_id).copied().unwrap_or(0.0)))
      .collect::<Vec<_>>()
  };
  let hit_doc_map = load_hit_doc_map(index, txn, &scored).await?;
  scored.retain(|(node_id, _)| hit_doc_map.contains_key(node_id));
  apply_filters(&mut scored, &hit_doc_map, opt, &bag)?;
  if let Some(spec) = &opt.sort_by {
    let distance_sorted = parsed
      .knn
      .as_ref()
      .is_some_and(|knn| spec.field.as_ref() == knn.distance_field.as_ref());
    sort_scored(&mut scored, &hit_doc_map, spec, distance_sorted);
  } else if parsed.knn.is_some() {
    scored.sort_by(|left, right| {
      left
        .1
        .total_cmp(&right.1)
        .then_with(|| left.0.cmp(&right.0))
    });
  } else {
    scored.sort_by(|left, right| {
      right
        .1
        .total_cmp(&left.1)
        .then_with(|| left.0.cmp(&right.0))
    });
  }
  let total = scored.len();
  let knn_alias = parsed
    .knn
    .as_ref()
    .map(|knn| (knn.distance_field.as_ref(), knn.alias.is_some()));
  let hit_li = scored
    .into_iter()
    .skip(opt.limit.offset)
    .take(opt.limit.num)
    .filter_map(|(node_id, score)| build_hit(hit_doc_map.get(&node_id)?, score, opt, knn_alias))
    .collect();
  Ok(SearchReply {
    total,
    hit_li,
    cursor: None,
  })
}

/// Runs the KNN stage and intersects it with the boolean filter.
async fn knn_candidate_li<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  knn: &KnnClause,
  bag: &ParamBag,
  filter_set: &DocSet,
  budget: TimeoutBudget,
) -> Result<Vec<(u64, f64)>> {
  let (field_id, spec) = index.field(&knn.field)?;
  let (dim, _) = match &spec.kind {
    FieldKind::Vector { dim, metric, .. } => (*dim, *metric),
    _ => {
      return Err(Error::FieldType {
        field: knn.field.clone(),
        expected: "VECTOR",
      });
    }
  };
  let value = resolve_param(bag, &knn.param, dim)?;
  let (doc_cnt, _) = index.index_stats(txn).await?;
  let cap = usize::try_from(doc_cnt)
    .unwrap_or(usize::MAX)
    .clamp(1, MAX_KNN_K);
  let filter_all = filter_set.len() == doc_cnt && doc_cnt > 0;
  // A selective filter may exclude every graph neighbor, so ask the graph for
  // every live node and let the filter choose. The cap keeps the candidate set
  // bounded on a large index.
  let k_req = if filter_all {
    knn
      .k
      .saturating_mul(KNN_OVERFETCH)
      .max(knn.k.saturating_add(64))
      .min(cap)
  } else {
    cap
  };
  let ef = knn
    .ef_runtime
    .or_else(|| spec.kind.vector_hnsw().map(|(_, _, ef_runtime)| ef_runtime))
    .unwrap_or(64);
  let hnsw = index.hnsw(field_id, spec, txn.client().clone(), 256)?;
  let hit_li = hnsw
    .search_at(&value, k_req, ef, txn.start_ts(), budget)
    .await?;
  let mut out = Vec::with_capacity(knn.k.min(hit_li.len()));
  for (node_id, distance) in hit_li {
    if filter_all || filter_set.contains(node_id) {
      out.push((node_id, distance));
      if out.len() >= knn.k {
        break;
      }
    }
  }
  Ok(out)
}

async fn load_hit_doc_map<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  scored: &[(u64, f64)],
) -> Result<BTreeMap<u64, StoredDoc>> {
  let key_li: Vec<Vec<u8>> = scored
    .iter()
    .map(|(node_id, _)| index.key().doc_key(index.index_id(), *node_id))
    .collect();
  let raw_li = txn.batch_get(&key_li).await?;
  let mut out = BTreeMap::new();
  for ((node_id, _), raw) in scored.iter().zip(raw_li) {
    if let Some(raw) = raw {
      out.insert(*node_id, StoredDoc::decode(&raw)?);
    }
  }
  Ok(out)
}

fn apply_filters(
  scored: &mut Vec<(u64, f64)>,
  hit_doc_map: &BTreeMap<u64, StoredDoc>,
  opt: &SearchOption,
  bag: &ParamBag,
) -> Result<()> {
  let _ = bag;
  if opt.inkey_li.is_empty() && opt.filter_li.is_empty() {
    return Ok(());
  }
  scored.retain(|(node_id, _)| {
    let Some(doc) = hit_doc_map.get(node_id) else {
      return false;
    };
    if !opt.inkey_li.is_empty()
      && !opt
        .inkey_li
        .iter()
        .any(|key| key.as_ref() == doc.key.as_ref())
    {
      return false;
    }
    opt.filter_li.iter().all(|filter| {
      let Some(FieldValue::Number(value)) = doc.field_map.get(&filter.field) else {
        return false;
      };
      bound_match(filter.min, *value, true) && bound_match(filter.max, *value, false)
    })
  });
  Ok(())
}

fn bound_match(bound: Option<Bound>, value: f64, lower: bool) -> bool {
  match bound {
    None => true,
    Some(bound) if lower => {
      if bound.inclusive {
        value >= bound.value
      } else {
        value > bound.value
      }
    }
    Some(bound) => {
      if bound.inclusive {
        value <= bound.value
      } else {
        value < bound.value
      }
    }
  }
}

fn sort_scored(
  scored: &mut [(u64, f64)],
  hit_doc_map: &BTreeMap<u64, StoredDoc>,
  spec: &SortSpec,
  distance_sorted: bool,
) {
  scored.sort_by(|left, right| {
    if distance_sorted {
      return left
        .1
        .total_cmp(&right.1)
        .then_with(|| left.0.cmp(&right.0));
    }
    compare_field(hit_doc_map, left.0, right.0, spec)
      .then_with(|| right.1.total_cmp(&left.1))
      .then_with(|| left.0.cmp(&right.0))
  });
}

fn compare_field(
  hit_doc_map: &BTreeMap<u64, StoredDoc>,
  left_id: u64,
  right_id: u64,
  spec: &SortSpec,
) -> Ordering {
  let left = hit_doc_map
    .get(&left_id)
    .and_then(|doc| doc.field_map.get(&spec.field));
  let right = hit_doc_map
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
  doc: &StoredDoc,
  score: f64,
  opt: &SearchOption,
  knn_alias: Option<(&str, bool)>,
) -> Option<SearchHit> {
  let mut field_li = Vec::new();
  if !opt.no_content {
    match &opt.return_li {
      None if opt.load_li.is_empty() => {
        for (name, value) in &doc.field_map {
          field_li.push((name.clone(), value.clone()));
        }
      }
      None => {
        for name in &opt.load_li {
          if let Some(value) = doc.field_map.get(name) {
            field_li.push((name.clone(), value.clone()));
          }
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
    if let Some((alias, explicit)) = knn_alias {
      let include = match &opt.return_li {
        None => true,
        Some(return_li) => return_li
          .iter()
          .any(|spec| spec.field.as_ref() == alias || spec.alias.as_ref() == alias),
      };
      if include && (explicit || opt.return_li.is_none()) {
        field_li.push((Box::from(alias), FieldValue::Number(score)));
      }
    }
  }
  if opt.with_score {
    field_li.push((Box::from(SCORE_FIELD), FieldValue::Number(score)));
  }
  Some(SearchHit {
    doc_id: doc.doc_id,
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

fn parse_filter_bound(raw: &str) -> Option<Bound> {
  let (raw, inclusive) = match raw.strip_prefix('(') {
    Some(rest) => (rest, false),
    None => (raw, true),
  };
  let value = match raw {
    "-inf" => f64::NEG_INFINITY,
    "+inf" | "inf" => f64::INFINITY,
    _ => raw.parse::<f64>().ok()?,
  };
  Some(Bound { value, inclusive })
}

fn is_option(raw: &str) -> bool {
  [
    "SORTBY",
    "LIMIT",
    "RETURN",
    "LOAD",
    "NOCONTENT",
    "WITHSCORES",
    "SCORER",
    "PARAMS",
    "DIALECT",
    "INKEYS",
    "INFIELDS",
    "NOSTOPWORDS",
    "VERBATIM",
    "FILTER",
    "WITHCURSOR",
  ]
  .iter()
  .any(|option| raw.eq_ignore_ascii_case(option))
}
