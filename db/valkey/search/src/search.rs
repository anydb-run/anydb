//! `FT.SEARCH` evaluation: filtering, KNN, ranking, sorting and projection.

use core::{cmp::Ordering, str};

use anydb_base::TimeoutBudget;
use anydb_fts::DocSet;
use anydb_kv::{KvClient, TiKvTxn};
use ihash::{HashMap, HashMapExt};

use crate::{
  document::FieldValue,
  error::{Error, Result},
  index::SearchIndex,
  option::{SearchOption, SortOrder, SortSpec},
  param::ParamBag,
  plan::{QueryCtx, resolve_param, text_leaf_li},
  query::{Bound, KnnClause, MAX_KNN_K, ParsedQuery, QueryExpr},
  rank::score_node_li,
  record::StoredDoc,
  schema::{FieldKind, OnKind},
  store::batch_get_chunk,
};

/// Field name carrying the relevance score when `WITHSCORES` is set.
pub const SCORE_FIELD: &str = "__score";
/// Largest number of KNN candidates requested before filter intersection.
const KNN_OVERFETCH: usize = 8;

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
  /// Representation of the source documents, deciding vector reply form.
  pub on: OnKind,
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
  let bag = opt.param_bag(param_bag);
  let ctx = QueryCtx {
    index,
    verbatim: opt.verbatim,
    no_stopwords: opt.no_stopwords,
    infield_li: &opt.infield_li,
    param_bag: &bag,
    budget,
  };
  let mut candidate_set = ctx.eval(txn, &parsed.filter).await?;
  // A non-KNN `INKEYS` restriction intersects the query candidates through one
  // batch lookup, so scoring and document reads stay proportional to the
  // requested keys rather than to every text match.
  if parsed.knn.is_none() && !opt.inkey_li.is_empty() {
    let mut key_set = DocSet::new();
    for node_id in index
      .nodes_of_key_li(txn, &opt.inkey_li)
      .await?
      .into_iter()
      .flatten()
    {
      key_set.insert(node_id);
    }
    candidate_set.and_assign(&key_set);
  }
  let mut scored = if let Some(knn) = &parsed.knn {
    let filter_set = eligible_set(index, txn, &ctx, &candidate_set, opt).await?;
    knn_candidate_li(index, txn, knn, &bag, &filter_set, budget).await?
  } else {
    let node_li: Vec<u64> = candidate_set.iter().collect();
    let leaf_li = text_leaf_li(
      index,
      &parsed.filter,
      opt.verbatim,
      opt.no_stopwords,
      &opt.infield_li,
    )?;
    let score_map = score_node_li(index, txn, &leaf_li, &node_li, opt.scoring, budget).await?;
    node_li
      .into_iter()
      .map(|node_id| (node_id, score_map.get(&node_id).copied().unwrap_or(0.0)))
      .collect::<Vec<_>>()
  };
  // A query without a document post-filter, `INKEYS` restriction or stored
  // field sort only needs the documents of the returned page. Loading them
  // after the page boundary keeps the read amplification proportional to
  // `LIMIT`, not to every match of the query.
  let needs_full_doc = !opt.filter_li.is_empty() || opt.sort_by.is_some();
  if !needs_full_doc {
    sort_score(&mut scored, parsed.knn.is_some());
    let total = scored.len();
    let page = page_of(scored, opt);
    let hit_doc_map = load_hit_doc_map(index, txn, &page).await?;
    let hit_li = build_page(page, &hit_doc_map, opt, parsed.knn.as_ref())?;
    return Ok(SearchReply {
      total,
      hit_li,
      cursor: None,
      on: index.schema().on,
    });
  }
  let hit_doc_map = load_hit_doc_map(index, txn, &scored).await?;
  apply_filter(&mut scored, &hit_doc_map, opt);
  if let Some(spec) = &opt.sort_by {
    let distance_sorted = parsed
      .knn
      .as_ref()
      .is_some_and(|knn| spec.field.as_ref() == knn.distance_field.as_ref());
    sort_scored(&mut scored, &hit_doc_map, spec, distance_sorted);
  } else {
    sort_score(&mut scored, parsed.knn.is_some());
  }
  let total = scored.len();
  let page = page_of(scored, opt);
  let hit_li = build_page(page, &hit_doc_map, opt, parsed.knn.as_ref())?;
  Ok(SearchReply {
    total,
    hit_li,
    cursor: None,
    on: index.schema().on,
  })
}

/// Takes the bounded result window of one score list.
fn page_of(scored: Vec<(u64, f64)>, opt: &SearchOption) -> Vec<(u64, f64)> {
  scored
    .into_iter()
    .skip(opt.limit.offset)
    .take(opt.limit.num)
    .collect()
}

/// Builds the hits of one already bounded page.
fn build_page(
  page: Vec<(u64, f64)>,
  hit_doc_map: &HashMap<u64, StoredDoc>,
  opt: &SearchOption,
  knn: Option<&KnnClause>,
) -> Result<Vec<SearchHit>> {
  let mut hit_li = Vec::with_capacity(page.len());
  for (node_id, score) in page {
    let doc = hit_doc_map
      .get(&node_id)
      .ok_or_else(|| Error::Corrupt(Box::from("document row is missing")))?;
    hit_li.push(build_hit(doc, score, opt, knn));
  }
  Ok(hit_li)
}

/// Sorts a score list without loading document rows.
fn sort_score(scored: &mut [(u64, f64)], knn: bool) {
  if knn {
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
}

/// Applies the boolean, `INKEYS` and numeric `FILTER` restrictions before KNN.
async fn eligible_set<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  ctx: &QueryCtx<'_>,
  base_set: &DocSet,
  opt: &SearchOption,
) -> Result<DocSet> {
  let mut out = base_set.clone();
  if !opt.inkey_li.is_empty() {
    let mut key_set = DocSet::new();
    for node_id in index
      .nodes_of_key_li(txn, &opt.inkey_li)
      .await?
      .into_iter()
      .flatten()
    {
      key_set.insert(node_id);
    }
    out.and_assign(&key_set);
  }
  for filter in &opt.filter_li {
    let expr = QueryExpr::NumericRange {
      field: filter.field.clone(),
      min: filter.min,
      max: filter.max,
    };
    let match_set = ctx.eval(txn, &expr).await?;
    out.and_assign(&match_set);
  }
  Ok(out)
}

/// Runs the KNN stage and intersects it with the eligible document set.
///
/// The eligible set already carries the boolean filter, `INKEYS` and numeric
/// `FILTER`, so truncation to `knn.k` happens only after every restriction.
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
  let (doc_cnt, _) = index.index_stat(txn).await?;
  let cap = usize::try_from(doc_cnt)
    .map_err(|_| Error::Corrupt(Box::from("document count overflow")))?
    .clamp(1, MAX_KNN_K);
  let filter_all = filter_set.len() == doc_cnt && doc_cnt > 0;
  let ef = knn
    .ef_runtime
    .or_else(|| spec.kind.vector_hnsw().map(|(_, _, ef_runtime)| ef_runtime))
    .unwrap_or(64);
  let hnsw = index.hnsw(field_id, spec, txn.client().clone(), 256)?;
  let mut req = if filter_all {
    knn
      .k
      .saturating_mul(KNN_OVERFETCH)
      .max(knn.k.saturating_add(64))
      .min(cap)
  } else {
    cap
  };
  let mut out = Vec::new();
  loop {
    let hit_li = hnsw
      .search_at(&value, req, ef, txn.start_ts(), budget)
      .await?;
    out.clear();
    for (node_id, distance) in &hit_li {
      if filter_all || filter_set.contains(*node_id) {
        out.push((*node_id, *distance));
        if out.len() >= knn.k {
          break;
        }
      }
    }
    // A selective filter can hide every neighbor of the graph. Widen the
    // request until `k` eligible nodes are found or the index is exhausted.
    if out.len() >= knn.k || filter_all || req >= cap || hit_li.len() < req {
      break;
    }
    req = req.saturating_mul(2).min(cap);
  }
  Ok(out)
}

async fn load_hit_doc_map<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  scored: &[(u64, f64)],
) -> Result<HashMap<u64, StoredDoc>> {
  let key_li: Vec<Vec<u8>> = scored
    .iter()
    .map(|(node_id, _)| index.key().doc_key(index.index_id(), *node_id))
    .collect();
  let raw_li = batch_get_chunk(txn, &key_li).await?;
  let mut out = HashMap::with_capacity(scored.len());
  for ((node_id, _), raw) in scored.iter().zip(raw_li) {
    let raw = raw.ok_or_else(|| Error::Corrupt(Box::from("document row is missing")))?;
    out.insert(*node_id, StoredDoc::decode(&raw)?);
  }
  Ok(out)
}

fn apply_filter(
  scored: &mut Vec<(u64, f64)>,
  hit_doc_map: &HashMap<u64, StoredDoc>,
  opt: &SearchOption,
) {
  if opt.inkey_li.is_empty() && opt.filter_li.is_empty() {
    return;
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
  hit_doc_map: &HashMap<u64, StoredDoc>,
  spec: &SortSpec,
  distance_sorted: bool,
) {
  scored.sort_by(|left, right| {
    if distance_sorted {
      let distance = match spec.order {
        SortOrder::Asc => left.1.total_cmp(&right.1),
        SortOrder::Desc => right.1.total_cmp(&left.1),
      };
      return distance.then_with(|| left.0.cmp(&right.0));
    }
    compare_field(hit_doc_map, left.0, right.0, spec)
      .then_with(|| right.1.total_cmp(&left.1))
      .then_with(|| left.0.cmp(&right.0))
  });
}

fn compare_field(
  hit_doc_map: &HashMap<u64, StoredDoc>,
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
  knn: Option<&KnnClause>,
) -> SearchHit {
  let mut field_li = Vec::new();
  if !opt.no_content {
    match &opt.return_li {
      None if opt.load_li.is_empty() => {
        for (name, value) in &doc.field_map {
          field_li.push((name.clone(), value.clone()));
        }
        if let Some(knn) = knn {
          field_li.push((knn.distance_field.clone(), FieldValue::Number(score)));
        }
      }
      None => {
        for name in &opt.load_li {
          if let Some(value) = doc.field_map.get(name) {
            field_li.push((name.clone(), value.clone()));
          }
        }
        if let Some(knn) = knn
          && opt
            .load_li
            .iter()
            .any(|name| name.as_ref() == knn.distance_field.as_ref())
        {
          field_li.push((knn.distance_field.clone(), FieldValue::Number(score)));
        }
      }
      Some(return_li) => {
        for spec in return_li {
          if let Some(value) = doc.field_map.get(&spec.field) {
            field_li.push((spec.alias.clone(), value.clone()));
          } else if let Some(knn) = knn
            && (spec.field.as_ref() == knn.distance_field.as_ref()
              || spec.alias.as_ref() == knn.distance_field.as_ref())
          {
            field_li.push((spec.alias.clone(), FieldValue::Number(score)));
          }
        }
      }
    }
  }
  if opt.with_score {
    field_li.push((Box::from(SCORE_FIELD), FieldValue::Number(score)));
  }
  SearchHit {
    doc_id: doc.doc_id,
    key: doc.key.clone(),
    score,
    field_li,
  }
}
