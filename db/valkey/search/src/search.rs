//! `FT.SEARCH` evaluation: filtering, KNN, ranking, sorting and projection.

use core::{cmp::Ordering, str};
use std::collections::BinaryHeap;

use anydb_base::TimeoutBudget;
use anydb_fts::DocSet;
use anydb_index::VectorMetric;
use anydb_kv::{KvClient, TiKvTxn};
use ihash::{HashMap, HashMapExt};

use crate::{
  codec::SCAN_PAGE,
  document::FieldValue,
  error::{Error, Result},
  index::SearchIndex,
  option::{SearchOption, SortOrder, SortSpec},
  param::ParamBag,
  plan::{QueryCtx, resolve_param, scan_vector_field, text_leaf_li},
  query::{Bound, KnnClause, MAX_KNN_K, ParsedQuery, QueryExpr},
  rank::score_node_li,
  record::StoredDoc,
  schema::{FieldKind, OnKind},
  store::batch_get_chunk,
  vector::{VectorAlgo, distance},
};

/// Field name carrying the relevance score when `WITHSCORES` is set.
pub const SCORE_FIELD: &str = "__score";
/// Largest number of KNN candidates requested before filter intersection.
const KNN_OVERFETCH: usize = 8;
/// Smallest eligible set always served by direct batch vector pre-filtering.
const PREFILTER_SMALL_LEN: usize = 32;
/// Largest eligible set considered for selective batch vector pre-filtering.
const PREFILTER_MAX_LEN: usize = SCAN_PAGE as usize;
/// Selectivity denominator (`1 / 20 = 5%`) triggering exact batch pre-filtering.
const PREFILTER_SELECTIVITY_DENOM: usize = 20;
/// Maximum HNSW expansion request before falling back to exact vector evaluation.
const HNSW_FILTER_CAP: usize = 2_048;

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

/// Parameters of one exact vector KNN evaluation.
struct ExactVectorQuery<'a> {
  field_id: u32,
  dim: usize,
  metric: VectorMetric,
  value: &'a [f32],
  k: usize,
  vec_cnt: usize,
}

/// Bounded max-heap item retaining the `k` smallest `(distance, node_id)` hits.
#[derive(Debug, Clone, Copy)]
struct ExactHit {
  node_id: u64,
  distance: f64,
}

impl ExactHit {
  fn ord_key(self) -> f64 {
    if self.distance.is_nan() {
      f64::INFINITY
    } else {
      self.distance
    }
  }
}

impl PartialEq for ExactHit {
  fn eq(&self, other: &Self) -> bool {
    self.node_id == other.node_id && self.ord_key().total_cmp(&other.ord_key()) == Ordering::Equal
  }
}

impl Eq for ExactHit {}

impl PartialOrd for ExactHit {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for ExactHit {
  fn cmp(&self, other: &Self) -> Ordering {
    self
      .ord_key()
      .total_cmp(&other.ord_key())
      .then_with(|| self.node_id.cmp(&other.node_id))
  }
}

fn push_top_k(heap: &mut BinaryHeap<ExactHit>, k: usize, node_id: u64, distance: f64) {
  if k == 0 {
    return;
  }
  let candidate = ExactHit { node_id, distance };
  if heap.len() < k {
    heap.push(candidate);
  } else if let Some(&worst) = heap.peek()
    && candidate < worst
  {
    heap.pop();
    heap.push(candidate);
  }
}

fn finish_top_k(heap: BinaryHeap<ExactHit>) -> Vec<(u64, f64)> {
  let mut hit_li: Vec<ExactHit> = heap.into_iter().collect();
  hit_li.sort();
  hit_li
    .into_iter()
    .map(|hit| (hit.node_id, hit.distance))
    .collect()
}

async fn score_batch_chunk<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  query: &ExactVectorQuery<'_>,
  node_li: &[u64],
  key_li: &[Vec<u8>],
  heap: &mut BinaryHeap<ExactHit>,
) -> Result<()> {
  let raw_li = txn.batch_get(key_li).await?;
  for (&node_id, raw) in node_li.iter().zip(raw_li) {
    let Some(raw) = raw else {
      continue;
    };
    let vector = anydb_index::decode_vector(&raw)?;
    if vector.len() != query.dim {
      continue;
    }
    let dist = distance(query.metric, query.value, &vector)?;
    push_top_k(heap, query.k, node_id, dist);
  }
  Ok(())
}

/// Evaluates exact KNN by batch-reading persisted vectors of `filter_set`.
async fn exact_batch_knn<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  query: &ExactVectorQuery<'_>,
  filter_set: &DocSet,
) -> Result<Vec<(u64, f64)>> {
  let mut heap = BinaryHeap::with_capacity(query.k.saturating_add(1));
  let mut node_chunk = Vec::with_capacity(SCAN_PAGE as usize);
  let mut key_chunk = Vec::with_capacity(SCAN_PAGE as usize);
  for node_id in filter_set.iter() {
    node_chunk.push(node_id);
    key_chunk.push(index.vector_key(query.field_id, node_id));
    if key_chunk.len() >= SCAN_PAGE as usize {
      score_batch_chunk(txn, query, &node_chunk, &key_chunk, &mut heap).await?;
      node_chunk.clear();
      key_chunk.clear();
    }
  }
  if !key_chunk.is_empty() {
    score_batch_chunk(txn, query, &node_chunk, &key_chunk, &mut heap).await?;
  }
  Ok(finish_top_k(heap))
}

/// Evaluates exact KNN by scanning persisted vectors and keeping `filter_set`.
async fn exact_scan_knn<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  query: &ExactVectorQuery<'_>,
  filter_set: &DocSet,
) -> Result<Vec<(u64, f64)>> {
  let mut heap = BinaryHeap::with_capacity(query.k.saturating_add(1));
  scan_vector_field(index, txn, query.field_id, query.dim, |node_id, vector| {
    if filter_set.contains(node_id) {
      let dist = distance(query.metric, query.value, vector)?;
      push_top_k(&mut heap, query.k, node_id, dist);
    }
    Ok(())
  })
  .await?;
  Ok(finish_top_k(heap))
}

/// Picks the cheaper exact vector evaluation between batch lookup and prefix scan.
async fn exact_knn<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  query: &ExactVectorQuery<'_>,
  filter_set: &DocSet,
) -> Result<Vec<(u64, f64)>> {
  let filter_len = usize::try_from(filter_set.len()).unwrap_or(usize::MAX);
  if filter_len <= query.vec_cnt / 2
    || (filter_len <= PREFILTER_SMALL_LEN && filter_len <= query.vec_cnt)
  {
    exact_batch_knn(index, txn, query, filter_set).await
  } else {
    exact_scan_knn(index, txn, query, filter_set).await
  }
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
  let (algo, dim, metric) = match &spec.kind {
    FieldKind::Vector {
      algo, dim, metric, ..
    } => (*algo, *dim, *metric),
    _ => {
      return Err(Error::FieldType {
        field: knn.field.clone(),
        expected: "VECTOR",
      });
    }
  };
  let value = resolve_param(bag, &knn.param, dim)?;
  if filter_set.is_empty() || knn.k == 0 {
    return Ok(Vec::new());
  }
  let (doc_cnt, _) = index.index_stat(txn).await?;
  if doc_cnt == 0 {
    return Ok(Vec::new());
  }
  let vec_doc_cnt = index.field_stat(txn, field_id).await?.doc_cnt;
  if vec_doc_cnt == 0 {
    return Ok(Vec::new());
  }
  let vec_cnt = usize::try_from(vec_doc_cnt)
    .map_err(|_| Error::Corrupt(Box::from("document count overflow")))?;
  let exact_query = ExactVectorQuery {
    field_id,
    dim,
    metric,
    value: &value,
    k: knn.k,
    vec_cnt,
  };
  if algo == VectorAlgo::Flat {
    return exact_knn(index, txn, &exact_query, filter_set).await;
  }
  let filter_all = filter_set.len() == doc_cnt;
  let filter_len = usize::try_from(filter_set.len()).unwrap_or(usize::MAX);
  let use_prefilter = !filter_all
    && (filter_len <= PREFILTER_SMALL_LEN
      || (filter_len <= PREFILTER_MAX_LEN
        && (filter_len.saturating_mul(PREFILTER_SELECTIVITY_DENOM) <= vec_cnt
          || filter_len <= knn.k.saturating_mul(2))));
  if use_prefilter {
    if filter_len <= vec_cnt {
      return exact_batch_knn(index, txn, &exact_query, filter_set).await;
    }
    return exact_scan_knn(index, txn, &exact_query, filter_set).await;
  }
  let vec_cap = vec_cnt.clamp(1, MAX_KNN_K);
  let hnsw_cap = if filter_all {
    vec_cap
  } else {
    vec_cap
      .min(HNSW_FILTER_CAP)
      .min(filter_len.max(knn.k.saturating_mul(KNN_OVERFETCH)))
      .max(1)
  };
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
      .min(hnsw_cap)
  } else {
    let est_u128 = (knn.k as u128)
      .saturating_mul(vec_cnt as u128)
      .saturating_mul(2)
      / (filter_len.max(1) as u128);
    let est = usize::try_from(est_u128).unwrap_or(hnsw_cap);
    est
      .max(knn.k.saturating_mul(2))
      .max(PREFILTER_SMALL_LEN)
      .min(hnsw_cap)
  };
  let target = knn.k.min(if filter_all { vec_cnt } else { filter_len });
  let mut last_hit_cnt;
  let mut out = Vec::new();
  loop {
    let hit_li = hnsw
      .search_at(&value, req, ef, txn.start_ts(), budget)
      .await?;
    last_hit_cnt = hit_li.len();
    out.clear();
    for (node_id, distance) in &hit_li {
      if filter_all || filter_set.contains(*node_id) {
        out.push((*node_id, *distance));
        if out.len() >= knn.k {
          break;
        }
      }
    }
    // Widen progressively until `target` eligible nodes are found, HNSW reaches
    // its expansion cap, or the graph returns fewer hits than requested.
    if out.len() >= target || req >= hnsw_cap || last_hit_cnt < req {
      break;
    }
    req = req.saturating_mul(2).min(hnsw_cap);
  }
  if out.len() < target && last_hit_cnt < vec_cnt {
    return exact_knn(index, txn, &exact_query, filter_set).await;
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
