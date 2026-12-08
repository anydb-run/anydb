//! Query planning and posting-set evaluation over one TiKV snapshot.
//!
//! A text leaf is tokenized once, before any document is visited, and every
//! posting lookup goes through the shared sharded GIN engine. Numeric and tag
//! leaves scan their own ordered posting rows, so evaluating a filter never
//! touches the document table.

use core::future::Future;

use anydb_base::{TimeoutBudget, strinc};
use anydb_fts::DocSet;
use anydb_fts_core::{TsConfig, TsQuery, phraseto_tsquery, plainto_tsquery, to_tsvector};
use anydb_kv::{KvClient, TiKvTxn};
use anydb_valkey_store::zset_sortable_encode;

use crate::{
  codec::norm_float,
  error::{Error, Result},
  index::{SearchIndex, normalize_tag},
  param::{ParamBag, ParamValue},
  query::{Bound, MAX_KNN_K, QueryExpr, TagAtom, TextKind},
  schema::FieldKind,
  store::TxnGinStore,
  vector::{decode_vector, parse_vector_text},
};

/// Page size of one posting or document scan.
const SCAN_PAGE: u32 = 1_024;

/// One tokenized text leaf used by both matching and scoring.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TextLeaf {
  /// Fields the leaf is scoped to.
  pub field_id_li: Vec<u32>,
  /// Exact lexemes.
  pub term_li: Vec<Box<str>>,
  /// Optional prefix.
  pub prefix: Option<Box<str>>,
  /// Field weights aligned with `field_id_li`.
  pub weight_li: Vec<f64>,
}

/// Tokenizes one query into the leaves scoring needs.
pub(crate) fn text_leaf_li(
  index: &SearchIndex,
  expr: &QueryExpr,
  tokenizer: TsConfig,
  infield_li: &[Box<str>],
) -> Result<Vec<TextLeaf>> {
  let mut out = Vec::new();
  collect_leaf_li(index, expr, tokenizer, infield_li, &mut out)?;
  Ok(out)
}

fn collect_leaf_li(
  index: &SearchIndex,
  expr: &QueryExpr,
  tokenizer: TsConfig,
  infield_li: &[Box<str>],
  out: &mut Vec<TextLeaf>,
) -> Result<()> {
  match expr {
    QueryExpr::Text { field, kind } => {
      let field_id_li = text_field_id_li(index, field.as_deref(), infield_li)?;
      let weight_li = field_id_li
        .iter()
        .map(|field_id| {
          index
            .schema()
            .field_li
            .get(*field_id as usize)
            .and_then(|spec| spec.kind.text_weight())
            .map_or(1.0, f64::from)
        })
        .collect();
      let (term_li, prefix) = match kind {
        TextKind::Term(text) | TextKind::Phrase(text) => (
          to_tsvector(text, tokenizer)
            .lexeme_li()
            .iter()
            .map(|lexeme| Box::from(lexeme.text()))
            .collect(),
          None,
        ),
        TextKind::Prefix(prefix) => (
          Vec::new(),
          Some(match TsQuery::prefix(prefix) {
            TsQuery::Prefix(normalized) => normalized,
            _ => prefix.clone(),
          }),
        ),
      };
      out.push(TextLeaf {
        field_id_li,
        term_li,
        prefix,
        weight_li,
      });
    }
    QueryExpr::And(item_li) | QueryExpr::Or(item_li) => {
      for item in item_li {
        collect_leaf_li(index, item, tokenizer, infield_li, out)?;
      }
    }
    QueryExpr::Not(inner) => collect_leaf_li(index, inner, tokenizer, infield_li, out)?,
    QueryExpr::All
    | QueryExpr::NumericRange { .. }
    | QueryExpr::TagAny { .. }
    | QueryExpr::VectorRange { .. } => {}
  }
  Ok(())
}

/// Resolves the text fields one leaf is scoped to.
pub(crate) fn text_field_id_li(
  index: &SearchIndex,
  field: Option<&str>,
  infield_li: &[Box<str>],
) -> Result<Vec<u32>> {
  if let Some(name) = field {
    return index.text_field_id_li(Some(name));
  }
  if infield_li.is_empty() {
    return index.text_field_id_li(None);
  }
  let mut out = Vec::with_capacity(infield_li.len());
  for name in infield_li {
    let (field_id, spec) = index.field(name)?;
    if !matches!(spec.kind, FieldKind::Text { .. }) {
      return Err(Error::FieldType {
        field: name.clone(),
        expected: "TEXT",
      });
    }
    out.push(field_id);
  }
  Ok(out)
}

/// Builds the shared `TsQuery` of one text leaf.
pub(crate) fn leaf_tsquery(kind: &TextKind, tokenizer: TsConfig) -> TsQuery {
  match kind {
    TextKind::Term(text) => plainto_tsquery(text, tokenizer),
    TextKind::Prefix(prefix) => TsQuery::prefix(prefix),
    TextKind::Phrase(text) => phraseto_tsquery(text, tokenizer),
  }
}

/// Query-wide inputs shared by every recursive evaluation step.
pub(crate) struct QueryCtx<'a> {
  /// Target index.
  pub index: &'a SearchIndex,
  /// Query tokenizer.
  pub tokenizer: TsConfig,
  /// `INFIELDS` restriction.
  pub infield_li: &'a [Box<str>],
  /// Bound parameters.
  pub param_bag: &'a ParamBag,
  /// Statement budget.
  pub budget: TimeoutBudget,
}

impl QueryCtx<'_> {
  /// Evaluates one filter expression into a document set.
  ///
  /// The recursive branches box their child future so one query plan does not
  /// produce an infinitely sized async body.
  pub(crate) fn eval<'a, B: KvClient + Clone + 'static>(
    &'a self,
    txn: &'a mut TiKvTxn<B>,
    expr: &'a QueryExpr,
  ) -> impl Future<Output = Result<DocSet>> + 'a {
    Box::pin(async move {
      let index = self.index;
      let budget = self.budget;
      match expr {
        QueryExpr::All => all_doc_set(index, &mut *txn).await,
        QueryExpr::Text { field, kind } => {
          let field_id_li = text_field_id_li(index, field.as_deref(), self.infield_li)?;
          let query = leaf_tsquery(kind, self.tokenizer);
          if is_empty_query(&query) {
            return Ok(DocSet::new());
          }
          let mut out = DocSet::new();
          for field_id in field_id_li {
            let spec = index
              .schema()
              .field_li
              .get(field_id as usize)
              .ok_or_else(|| Error::Schema(Box::from("field id out of range")))?;
            if spec.no_index {
              continue;
            }
            let (gin, _) = index.gin(field_id, spec)?;
            let mut store = TxnGinStore::new(&mut *txn);
            let doc_id_li = gin.search(&mut store, &query, budget).await?;
            for doc_id in doc_id_li {
              out.insert(doc_id);
            }
          }
          Ok(out)
        }
        QueryExpr::NumericRange { field, min, max } => {
          numeric_set(index, &mut *txn, field, *min, *max).await
        }
        QueryExpr::TagAny { field, atom_li } => tag_set(index, &mut *txn, field, atom_li).await,
        QueryExpr::VectorRange {
          field,
          radius,
          param,
        } => {
          let (field_id, spec) = index.field(field)?;
          let (dim, _) = match &spec.kind {
            FieldKind::Vector { dim, metric, .. } => (*dim, *metric),
            _ => {
              return Err(Error::FieldType {
                field: field.clone(),
                expected: "VECTOR",
              });
            }
          };
          let value = resolve_param(self.param_bag, param, dim)?;
          let hnsw = index.hnsw(field_id, spec, txn.client().clone(), 256)?;
          let ef = spec
            .kind
            .vector_hnsw()
            .map_or(64, |(_, _, ef_runtime)| ef_runtime);
          let hit_li = hnsw
            .search_at(
              &value,
              doc_cnt_cap(index, txn).await?,
              ef,
              txn.start_ts(),
              budget,
            )
            .await?;
          let mut out = DocSet::new();
          for (node_id, distance) in hit_li {
            if distance <= *radius {
              out.insert(node_id);
            }
          }
          Ok(out)
        }
        QueryExpr::And(item_li) => {
          if item_li.is_empty() {
            return Ok(DocSet::new());
          }
          let mut out = self.eval(&mut *txn, &item_li[0]).await?;
          for item in &item_li[1..] {
            if out.is_empty() {
              break;
            }
            let other = self.eval(&mut *txn, item).await?;
            out.and_assign(&other);
          }
          Ok(out)
        }
        QueryExpr::Or(item_li) => {
          let mut out = DocSet::new();
          for item in item_li {
            let other = self.eval(&mut *txn, item).await?;
            out.or_assign(&other);
          }
          Ok(out)
        }
        QueryExpr::Not(inner) => {
          let mut universe = all_doc_set(index, &mut *txn).await?;
          let excluded = self.eval(&mut *txn, inner).await?;
          universe.difference_assign(&excluded);
          Ok(universe)
        }
      }
    })
  }
}

fn is_empty_query(query: &TsQuery) -> bool {
  matches!(query, TsQuery::And(item_li) if item_li.is_empty())
}

/// Resolves one vector parameter.
pub(crate) fn resolve_param(param_bag: &ParamBag, name: &str, dim: usize) -> Result<Vec<f32>> {
  match param_bag.get(name) {
    Some(ParamValue::Blob(raw)) => decode_vector(raw, dim),
    Some(ParamValue::Text(text)) => parse_vector_text(text, dim),
    None => Err(Error::MissingParam(Box::from(name))),
  }
}

/// Every live document of one index.
pub(crate) async fn all_doc_set<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
) -> Result<DocSet> {
  let prefix = index.key().doc_prefix(index.index_id());
  let end = strinc(&prefix).unwrap_or_default();
  let mut cursor = prefix;
  let mut out = DocSet::new();
  loop {
    let page = txn.scan(&cursor, &end, SCAN_PAGE).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_PAGE as usize;
    cursor = after_key(last);
    for (key, _) in page {
      if let Some(node_id) = node_of_doc_key(&key) {
        out.insert(node_id);
      }
    }
    if short {
      break;
    }
  }
  Ok(out)
}

/// Highest document number used as a KNN candidate cap.
async fn doc_cnt_cap<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &TiKvTxn<B>,
) -> Result<usize> {
  let (doc_cnt, _) = index.index_stats(txn).await?;
  Ok(
    usize::try_from(doc_cnt)
      .unwrap_or(usize::MAX)
      .clamp(1, MAX_KNN_K),
  )
}

/// Numeric posting range of one field.
async fn numeric_set<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  field: &str,
  min: Option<Bound>,
  max: Option<Bound>,
) -> Result<DocSet> {
  let (field_id, spec) = index.field(field)?;
  if !matches!(spec.kind, FieldKind::Numeric) {
    return Err(Error::FieldType {
      field: Box::from(field),
      expected: "NUMERIC",
    });
  }
  let base = index.key().numeric_prefix(index.index_id(), field_id);
  let begin = match min {
    Some(bound) => numeric_bound_key(&base, bound, true),
    None => base.clone(),
  };
  let end = match max {
    Some(bound) => numeric_bound_key(&base, bound, false),
    None => strinc(&base).unwrap_or_default(),
  };
  if begin >= end {
    return Ok(DocSet::new());
  }
  let mut cursor = begin;
  let mut out = DocSet::new();
  loop {
    let page = txn.scan(&cursor, &end, SCAN_PAGE).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_PAGE as usize;
    cursor = after_key(last);
    for (key, _) in page {
      if let Some(node_id) = node_of_posting_key(&key) {
        out.insert(node_id);
      }
    }
    if short {
      break;
    }
  }
  Ok(out)
}

/// Builds the lower or upper sortable key of one numeric bound.
fn numeric_bound_key(base: &[u8], bound: Bound, lower: bool) -> Vec<u8> {
  let sortable = zset_sortable_encode(norm_float(bound.value));
  let mut key = base.to_vec();
  let sortable = if lower {
    if bound.inclusive {
      sortable
    } else {
      sortable.saturating_add(1)
    }
  } else if bound.inclusive {
    sortable.saturating_add(1)
  } else {
    sortable
  };
  key.extend_from_slice(&sortable.to_be_bytes());
  key
}

/// Tag posting set of one field.
async fn tag_set<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  field: &str,
  atom_li: &[TagAtom],
) -> Result<DocSet> {
  let (field_id, spec) = index.field(field)?;
  let Some((_, case_sensitive)) = spec.kind.tag_cfg() else {
    return Err(Error::FieldType {
      field: Box::from(field),
      expected: "TAG",
    });
  };
  let mut out = DocSet::new();
  for atom in atom_li {
    let value = normalize_tag(&atom.value, case_sensitive);
    if atom.prefix {
      scan_tag_prefix(index, txn, field_id, value.as_bytes(), &mut out).await?;
    } else {
      let prefix = index
        .key()
        .tag_value_prefix(index.index_id(), field_id, value.as_bytes());
      scan_tag_range(txn, &prefix, &mut out).await?;
    }
  }
  Ok(out)
}

async fn scan_tag_range<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  prefix: &[u8],
  out: &mut DocSet,
) -> Result<()> {
  scan_posting_page(txn, prefix, out).await
}

/// Scans every tag posting of one field and keeps matching prefixes.
async fn scan_tag_prefix<B: KvClient + Clone + 'static>(
  index: &SearchIndex,
  txn: &mut TiKvTxn<B>,
  field_id: u32,
  value_prefix: &[u8],
  out: &mut DocSet,
) -> Result<()> {
  let base = index.key().tag_prefix(index.index_id(), field_id);
  let tag_start = base.len() + 4;
  let end = strinc(&base).unwrap_or_default();
  let mut cursor = base;
  loop {
    let page = txn.scan(&cursor, &end, SCAN_PAGE).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_PAGE as usize;
    cursor = after_key(last);
    for (key, _) in page {
      let Some(node_id) = node_of_posting_key(&key) else {
        continue;
      };
      let Some(tag) = key.get(tag_start..key.len().saturating_sub(8)) else {
        continue;
      };
      if tag.starts_with(value_prefix) {
        out.insert(node_id);
      }
    }
    if short {
      break;
    }
  }
  Ok(())
}

async fn scan_posting_page<B: KvClient + Clone + 'static>(
  txn: &mut TiKvTxn<B>,
  prefix: &[u8],
  out: &mut DocSet,
) -> Result<()> {
  let end = strinc(prefix).unwrap_or_default();
  let mut cursor = prefix.to_vec();
  loop {
    let page = txn.scan(&cursor, &end, SCAN_PAGE).await?;
    let Some((last, _)) = page.last() else {
      break;
    };
    let short = page.len() < SCAN_PAGE as usize;
    cursor = after_key(last);
    for (key, _) in page {
      if let Some(node_id) = node_of_posting_key(&key) {
        out.insert(node_id);
      }
    }
    if short {
      break;
    }
  }
  Ok(())
}

/// Builds the next scan cursor after one key.
pub(crate) fn after_key(key: &[u8]) -> Vec<u8> {
  let mut out = key.to_vec();
  out.push(0);
  out
}

/// Extracts the trailing internal node of one posting key.
fn node_of_posting_key(key: &[u8]) -> Option<u64> {
  key
    .get(key.len().checked_sub(8)?..)
    .and_then(|raw| raw.try_into().ok())
    .map(u64::from_be_bytes)
}

/// Extracts the internal node of one document key.
fn node_of_doc_key(key: &[u8]) -> Option<u64> {
  node_of_posting_key(key)
}
