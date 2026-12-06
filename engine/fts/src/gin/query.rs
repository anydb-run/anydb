//! Boolean posting-set evaluation and handle resolution.

use core::future::Future;
use std::collections::VecDeque;

use anydb_base::{TimeoutBudget, strinc};
use anydb_fts_core::{TsQuery, TsVector};
use anydb_index::Handle;
use roaring::RoaringBitmap;

use super::ShardedGin;
use crate::{
  KvPair,
  doc_set::DocSet,
  error::{Error, Result},
  key::{DELTA_DEAD, DELTA_LIVE, GinKeySpace, after_key, decode_handle, past_end, push_lexeme},
  store::{GinStore, SCAN_PAGE, batch_get_page},
};

impl ShardedGin {
  /// Posting set of one lexeme: compressed shards overlaid with live deltas.
  pub async fn lexeme_doc_set(
    &self,
    store: &mut impl GinStore,
    lexeme: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let mut out = DocSet::new();
    let mut escaped = Vec::with_capacity(lexeme.len());
    push_lexeme(&mut escaped, lexeme);
    let chunk_begin = self.key.chunk_lexeme_prefix(lexeme);
    let chunk_end = strinc(&chunk_begin).unwrap_or_default();
    let mut cursor = chunk_begin;
    loop {
      let page = store.scan(&cursor, &chunk_end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = after_key(last_key);
      for (key, value) in page {
        let Some((found, chunk)) = self.key.parse_chunk_key(&key) else {
          continue;
        };
        if found != escaped.as_slice() {
          continue;
        }
        let bitmap = RoaringBitmap::deserialize_from(value.as_slice())?;
        if !bitmap.is_empty() {
          out.chunk_li.insert(chunk, bitmap);
        }
      }
      if short || past_end(&cursor, &chunk_end) {
        break;
      }
    }
    let delta_begin = self.key.delta_prefix(lexeme);
    let delta_end = strinc(&delta_begin).unwrap_or_default();
    let mut cursor = delta_begin;
    loop {
      let page = store.scan(&cursor, &delta_end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = after_key(last_key);
      for (key, value) in page {
        let Some((found, doc_id)) = self.key.parse_delta(&key) else {
          continue;
        };
        if found != escaped.as_slice() {
          continue;
        }
        apply_delta(&mut out, doc_id, &value)?;
      }
      if short || past_end(&cursor, &delta_end) {
        break;
      }
    }
    Ok(out)
  }

  /// Posting set of every lexeme starting with `prefix`.
  ///
  /// Chunk keys and delta keys are merge-joined by escaped lexeme, so only one
  /// lexeme's shard set is resident while a prefix matches many lexemes.
  pub async fn prefix_doc_set(
    &self,
    store: &mut impl GinStore,
    prefix: &str,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    if prefix.is_empty() {
      return Ok(DocSet::new());
    }
    let chunk_begin = self.key.chunk_prefix_scan(prefix);
    let chunk_end = strinc(&chunk_begin).unwrap_or_default();
    let delta_begin = self.key.delta_prefix_scan(prefix);
    let delta_end = strinc(&delta_begin).unwrap_or_default();
    let mut chunk_cur = PageCursor::new(chunk_begin, chunk_end);
    let mut delta_cur = PageCursor::new(delta_begin, delta_end);
    let mut out = DocSet::new();
    loop {
      chunk_cur.ensure(store, SCAN_PAGE, budget).await?;
      delta_cur.ensure(store, SCAN_PAGE, budget).await?;
      let chunk_lexeme = chunk_cur.peek_escaped_chunk(&self.key);
      let delta_lexeme = delta_cur.peek_escaped_delta(&self.key);
      let Some(lexeme) = min_lexeme(chunk_lexeme, delta_lexeme).map(<[u8]>::to_vec) else {
        break;
      };
      let mut set = DocSet::new();
      while let Some(escaped) = chunk_cur.peek_escaped_chunk(&self.key) {
        if escaped != lexeme.as_slice() {
          break;
        }
        let Some((key, value)) = chunk_cur.pop() else {
          break;
        };
        if let Some((_, chunk)) = self.key.parse_chunk_key(&key) {
          let bitmap = RoaringBitmap::deserialize_from(value.as_slice())?;
          if !bitmap.is_empty() {
            set.chunk_li.insert(chunk, bitmap);
          }
        }
        chunk_cur.ensure(store, SCAN_PAGE, budget).await?;
      }
      while let Some(escaped) = delta_cur.peek_escaped_delta(&self.key) {
        if escaped != lexeme.as_slice() {
          break;
        }
        let Some((key, value)) = delta_cur.pop() else {
          break;
        };
        if let Some((_, doc_id)) = self.key.parse_delta(&key) {
          apply_delta(&mut set, doc_id, &value)?;
        }
        delta_cur.ensure(store, SCAN_PAGE, budget).await?;
      }
      out.or_assign(&set);
    }
    Ok(out)
  }

  /// Resolves document identifiers back to their stored primary-key [`Handle`]s.
  pub async fn resolve_handle_li(
    &self,
    store: &mut impl GinStore,
    doc_id_li: &[u64],
    budget: TimeoutBudget,
  ) -> Result<Vec<Handle>> {
    if doc_id_li.is_empty() {
      return Ok(Vec::new());
    }
    let key_li: Vec<Vec<u8>> = doc_id_li
      .iter()
      .map(|&id| self.key.doc_handle_key(id))
      .collect();
    let raw_li = batch_get_page(store, &key_li, budget).await?;
    let mut handle_li = Vec::with_capacity(raw_li.len());
    for raw in raw_li.into_iter().flatten() {
      handle_li.push(decode_handle(&raw)?);
    }
    Ok(handle_li)
  }

  /// Every live document id of this index.
  pub async fn all_doc_set(
    &self,
    store: &mut impl GinStore,
    budget: TimeoutBudget,
  ) -> Result<DocSet> {
    let begin = self.key.doc_handle_prefix();
    let end = strinc(&begin).unwrap_or_default();
    let mut out = DocSet::new();
    let mut cursor = begin;
    loop {
      let page = store.scan(&cursor, &end, SCAN_PAGE, budget).await?;
      let Some((last_key, _)) = page.last() else {
        break;
      };
      let short = page.len() < SCAN_PAGE as usize;
      cursor = after_key(last_key);
      for (key, _) in page {
        if let Some(doc_id) = self.key.parse_doc_handle(&key) {
          out.insert(doc_id);
        }
      }
      if short || past_end(&cursor, &end) {
        break;
      }
    }
    Ok(out)
  }

  /// Evaluates the boolean bitmap of `query`.
  ///
  /// `Not` inside a phrase or under a weight mask is position- or
  /// weight-sensitive, so those branches degrade to a superset and defer the
  /// exact decision to the recheck pass instead of subtracting documents at
  /// the document level.
  fn eval<'a, S: GinStore>(
    &'a self,
    store: &'a mut S,
    query: &'a TsQuery,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<DocSet>> + 'a {
    Box::pin(async move {
      match query {
        TsQuery::Lexeme(lexeme) => self.lexeme_doc_set(store, lexeme, budget).await,
        TsQuery::Prefix(prefix) => self.prefix_doc_set(store, prefix, budget).await,
        TsQuery::Weighted { query, weight_mask } => {
          if weight_mask.is_empty() {
            return Ok(DocSet::new());
          }
          if contains_not(query) {
            return self.all_doc_set(store, budget).await;
          }
          self.eval(&mut *store, query, budget).await
        }
        TsQuery::And(item_li) => {
          let mut flat = Vec::new();
          collect_and_term_li(item_li, &mut flat);
          let mut positive_li = Vec::new();
          let mut negative_li = Vec::new();
          for item in flat {
            match item {
              TsQuery::Not(inner) => negative_li.push(inner.as_ref()),
              other => positive_li.push(other),
            }
          }
          if positive_li.is_empty() && negative_li.is_empty() {
            return Ok(DocSet::new());
          }
          // Selective terms first so an empty intersection short-circuits before
          // a wide prefix or disjunction scan.
          positive_li.sort_by_key(|item| query_cost_rank(item));
          let mut out = match positive_li.first() {
            Some(first) => self.eval(&mut *store, first, budget).await?,
            None => self.all_doc_set(store, budget).await?,
          };
          for item in positive_li.iter().skip(1) {
            if out.is_empty() {
              return Ok(out);
            }
            let other = self.eval(&mut *store, item, budget).await?;
            out.and_assign(&other);
          }
          if out.is_empty() {
            return Ok(out);
          }
          for inner in negative_li {
            if inner.needs_recheck() {
              continue;
            }
            let excluded = self.eval(&mut *store, inner, budget).await?;
            out.difference_assign(&excluded);
            if out.is_empty() {
              break;
            }
          }
          Ok(out)
        }
        TsQuery::Or(item_li) => {
          let mut out = DocSet::new();
          for item in item_li {
            let other = self.eval(&mut *store, item, budget).await?;
            out.or_assign(&other);
          }
          Ok(out)
        }
        TsQuery::Not(inner) => {
          if inner.needs_recheck() {
            return self.all_doc_set(store, budget).await;
          }
          let mut universe = self.all_doc_set(store, budget).await?;
          let excluded = self.eval(&mut *store, inner, budget).await?;
          universe.difference_assign(&excluded);
          Ok(universe)
        }
        TsQuery::Phrase { left, right, .. } => {
          let left_not = contains_not(left);
          let right_not = contains_not(right);
          match (left_not, right_not) {
            (true, true) => self.all_doc_set(store, budget).await,
            (true, false) => self.eval(&mut *store, right, budget).await,
            (false, true) => self.eval(&mut *store, left, budget).await,
            (false, false) => {
              let mut out = self.eval(&mut *store, left, budget).await?;
              if out.is_empty() {
                return Ok(out);
              }
              let other = self.eval(&mut *store, right, budget).await?;
              out.and_assign(&other);
              Ok(out)
            }
          }
        }
      }
    })
  }

  /// Runs one query, verifying exact phrases against stored `tsvector` rows.
  pub async fn search(
    &self,
    store: &mut impl GinStore,
    query: &TsQuery,
    budget: TimeoutBudget,
  ) -> Result<Vec<u64>> {
    let candidate_set = self.eval(store, query, budget).await?;
    let doc_id_li: Vec<u64> = candidate_set.iter().collect();
    if !query.needs_recheck() || doc_id_li.is_empty() {
      return Ok(doc_id_li);
    }
    let key_li: Vec<Vec<u8>> = doc_id_li
      .iter()
      .map(|&id| self.key.doc_vector_key(id))
      .collect();
    let raw_li = batch_get_page(store, &key_li, budget).await?;
    let mut out = Vec::with_capacity(doc_id_li.len());
    for (doc_id, raw_opt) in doc_id_li.into_iter().zip(raw_li) {
      let Some(raw) = raw_opt else {
        continue;
      };
      let vector = TsVector::decode(&raw)?;
      if query.matches(&vector) {
        out.push(doc_id);
      }
    }
    Ok(out)
  }

  /// Runs one query and returns the matching table primary-key [`Handle`]s.
  pub async fn search_handle_li(
    &self,
    store: &mut impl GinStore,
    query: &TsQuery,
    budget: TimeoutBudget,
  ) -> Result<Vec<Handle>> {
    let candidate_set = self.eval(store, query, budget).await?;
    let doc_id_li: Vec<u64> = candidate_set.iter().collect();
    if doc_id_li.is_empty() {
      return Ok(Vec::new());
    }
    if !query.needs_recheck() {
      let key_li: Vec<Vec<u8>> = doc_id_li
        .iter()
        .map(|&id| self.key.doc_handle_key(id))
        .collect();
      let raw_li = batch_get_page(store, &key_li, budget).await?;
      let mut handle_li = Vec::with_capacity(raw_li.len());
      for raw in raw_li.into_iter().flatten() {
        handle_li.push(decode_handle(&raw)?);
      }
      return Ok(handle_li);
    }
    // Recheck the cheap stored vectors first, then fetch only the handles of
    // documents that survive the exact match.
    let vector_key_li: Vec<Vec<u8>> = doc_id_li
      .iter()
      .map(|&id| self.key.doc_vector_key(id))
      .collect();
    let vector_raw_li = batch_get_page(store, &vector_key_li, budget).await?;
    let mut matched_li = Vec::new();
    for (doc_id, vector_raw) in doc_id_li.iter().zip(vector_raw_li) {
      let Some(raw) = vector_raw else {
        continue;
      };
      let vector = TsVector::decode(&raw)?;
      if query.matches(&vector) {
        matched_li.push(*doc_id);
      }
    }
    if matched_li.is_empty() {
      return Ok(Vec::new());
    }
    let handle_key_li: Vec<Vec<u8>> = matched_li
      .iter()
      .map(|&id| self.key.doc_handle_key(id))
      .collect();
    let handle_raw_li = batch_get_page(store, &handle_key_li, budget).await?;
    let mut handle_li = Vec::with_capacity(handle_raw_li.len());
    for raw in handle_raw_li.into_iter().flatten() {
      handle_li.push(decode_handle(&raw)?);
    }
    Ok(handle_li)
  }
}

/// One paginated scan cursor over a fixed key range.
struct PageCursor {
  begin: Vec<u8>,
  end: Vec<u8>,
  page: VecDeque<KvPair>,
  done: bool,
}

impl PageCursor {
  /// Creates a cursor over `[begin, end)`.
  fn new(begin: Vec<u8>, end: Vec<u8>) -> Self {
    Self {
      begin,
      end,
      page: VecDeque::new(),
      done: false,
    }
  }

  /// Fetches the next page when the buffered one is empty.
  async fn ensure(
    &mut self,
    store: &mut impl GinStore,
    limit: u32,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if !self.page.is_empty() || self.done {
      return Ok(());
    }
    if past_end(&self.begin, &self.end) {
      self.done = true;
      return Ok(());
    }
    let page = store.scan(&self.begin, &self.end, limit, budget).await?;
    if page.is_empty() {
      self.done = true;
      return Ok(());
    }
    // A short page is the last page; marking the cursor done here avoids one
    // extra empty range scan after the final pair is consumed.
    self.done = page.len() < limit as usize;
    self.page.extend(page);
    Ok(())
  }

  /// Pops one pair and advances the page bound once the page drains.
  fn pop(&mut self) -> Option<KvPair> {
    let pair = self.page.pop_front()?;
    if self.page.is_empty() {
      self.begin = after_key(&pair.0);
    }
    Some(pair)
  }

  /// Escaped lexeme of the front chunk key.
  fn peek_escaped_chunk<'a>(&'a self, key: &GinKeySpace) -> Option<&'a [u8]> {
    key
      .parse_chunk_key(&self.page.front()?.0)
      .map(|(esc, _)| esc)
  }

  /// Escaped lexeme of the front delta key.
  fn peek_escaped_delta<'a>(&'a self, key: &GinKeySpace) -> Option<&'a [u8]> {
    key.parse_delta(&self.page.front()?.0).map(|(esc, _)| esc)
  }
}

/// Smaller of two optional escaped lexemes.
fn min_lexeme<'a>(left: Option<&'a [u8]>, right: Option<&'a [u8]>) -> Option<&'a [u8]> {
  match (left, right) {
    (Some(a), Some(b)) => Some(if a <= b { a } else { b }),
    (Some(a), None) => Some(a),
    (None, Some(b)) => Some(b),
    (None, None) => None,
  }
}

fn apply_delta(out: &mut DocSet, doc_id: u64, value: &[u8]) -> Result<()> {
  let op = value.first().copied().unwrap_or(0) as i8;
  match op {
    DELTA_LIVE => {
      out.insert(doc_id);
    }
    DELTA_DEAD => {
      out.remove(doc_id);
    }
    _ => return Err(Error::CorruptRow("unknown delta operation")),
  }
  Ok(())
}

fn collect_and_term_li<'a>(item_li: &'a [TsQuery], out: &mut Vec<&'a TsQuery>) {
  for item in item_li {
    if let TsQuery::And(nested) = item {
      collect_and_term_li(nested, out);
    } else {
      out.push(item);
    }
  }
}

/// Whether a query subtree contains any `Not` node.
fn contains_not(query: &TsQuery) -> bool {
  use TsQuery;
  match query {
    TsQuery::Not(_) => true,
    TsQuery::And(item_li) | TsQuery::Or(item_li) => item_li.iter().any(contains_not),
    TsQuery::Weighted { query, .. } => contains_not(query),
    TsQuery::Phrase { left, right, .. } => contains_not(left) || contains_not(right),
    TsQuery::Lexeme(_) | TsQuery::Prefix(_) => false,
  }
}

fn query_cost_rank(query: &TsQuery) -> u8 {
  use TsQuery;
  match query {
    TsQuery::Lexeme(_) => 0,
    TsQuery::Weighted { query, .. } => query_cost_rank(query),
    TsQuery::Prefix(_) => 1,
    TsQuery::Phrase { .. } => 2,
    TsQuery::Or(_) => 3,
    TsQuery::And(_) => 3,
    TsQuery::Not(_) => 4,
  }
}
